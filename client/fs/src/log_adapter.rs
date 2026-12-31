//! Layer 2 manifest adapter backed by atomic lease-fenced `cnode` KV transactions.
//!
//! Data segments still flow directly to `snode` via [`morze_log::SnodeLogStore`]
//! with zero `lfsnode` RPCs per append or read.

use std::cell::RefCell;

use cnode::map::CnodeCommand;
use cnode::wire::CODE_TXN_FAILED;
use cnode::{KvCompare, KvOp};
use morze_cnode_client::CnodeClientError;
use morze_log::model::{LogError, LogManifest};
use morze_log::traits::LogManifestStore;

use crate::{split_path, FsClient, FsClientError};

const DEFAULT_LOCK_TTL_MS: u64 = 30_000;

/// Control-plane [`LogManifestStore`] storing Cap'n Proto manifests atomically
/// in `cnode` KV under `fs/logs/{log_name}` with lease-epoch fencing via
/// `CnodeCommand::KvTxn` and `KvCompare::LeaseEpochEq`.
pub struct LfsManifestStore {
    fs: RefCell<FsClient>,
    base_dir: String,
    owner_id: u64,
    ttl_ms: u64,
}

impl LfsManifestStore {
    pub fn new(fs: FsClient, base_dir: impl Into<String>, owner_id: u64) -> Self {
        let base_dir = base_dir.into();
        let trimmed = base_dir.trim_end_matches('/');
        let normalized = if trimmed.is_empty() {
            "/".to_owned()
        } else {
            trimmed.to_owned()
        };
        Self {
            fs: RefCell::new(fs),
            base_dir: normalized,
            owner_id,
            ttl_ms: DEFAULT_LOCK_TTL_MS,
        }
    }

    pub fn with_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_ms = ttl_ms;
        self
    }

    pub fn manifest_path(&self, log_name: &str) -> String {
        if self.base_dir == "/" {
            format!("/{log_name}.manifest")
        } else {
            format!("{}/{log_name}.manifest", self.base_dir)
        }
    }

    pub fn manifest_kv_key(&self, log_name: &str) -> String {
        let path = self.manifest_path(log_name);
        match split_path(&path) {
            Ok(parts) => format!("fs/logs/{}", parts.join("/")),
            Err(_) => format!("fs/logs/{log_name}"),
        }
    }

    pub fn lock_key(&self, log_name: &str) -> Result<String, LogError> {
        let path = self.manifest_path(log_name);
        let norm = split_path(&path).map_err(map_fs_err)?.join("/");
        Ok(format!("fs/locks/{norm}"))
    }

    pub fn fs_mut(&mut self) -> &mut FsClient {
        self.fs.get_mut()
    }
}

impl LogManifestStore for LfsManifestStore {
    fn acquire_epoch(
        &mut self,
        log_name: &str,
        owner_id: u64,
        ttl_ms: u64,
        _now_ms: u64,
    ) -> Result<u64, LogError> {
        let path = self.manifest_path(log_name);
        let epoch = self
            .fs
            .borrow_mut()
            .lock_file(&path, owner_id, ttl_ms)
            .map_err(map_fs_err)?;
        self.owner_id = owner_id;
        self.ttl_ms = ttl_ms;
        Ok(epoch)
    }

    fn load_manifest(&self, log_name: &str) -> Result<Option<LogManifest>, LogError> {
        let key = self.manifest_kv_key(log_name);
        let Some(entry) = self
            .fs
            .borrow_mut()
            .cnode
            .kv_get(&key)
            .map_err(|e| LogError::Io(e.to_string()))?
        else {
            return Ok(None);
        };
        let manifest = morze_log::codec::decode_manifest(&entry.value)
            .map_err(|e| LogError::Corrupt(format!("invalid manifest capnp at {key}: {e}")))?;
        Ok(Some(manifest))
    }

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError> {
        let lock_key = self.lock_key(&manifest.log_name)?;
        let manifest_key = self.manifest_kv_key(&manifest.log_name);
        let payload = morze_log::codec::encode_manifest(manifest)
            .map_err(|e| LogError::Corrupt(format!("serialize manifest failed: {e}")))?;

        let mut fs = self.fs.borrow_mut();
        match fs.cnode.propose(&CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lock_key.clone(),
                epoch: expected_epoch,
            }],
            ops: vec![KvOp::Put {
                key: manifest_key,
                value: payload,
                lease_key: Some(lock_key.clone()),
            }],
            now_ms: 0,
        }) {
            Ok(_) => Ok(()),
            Err(CnodeClientError::Rpc { code, .. }) if code == CODE_TXN_FAILED => {
                let actual = fs
                    .cnode
                    .lease_get(&lock_key)
                    .ok()
                    .flatten()
                    .filter(|l| l.owner.is_some())
                    .map(|l| l.lease_epoch)
                    .unwrap_or(0);
                Err(LogError::StaleEpoch {
                    expected: expected_epoch,
                    actual,
                })
            }
            Err(err) => Err(LogError::Io(err.to_string())),
        }
    }
}

fn map_fs_err(err: FsClientError) -> LogError {
    LogError::Io(err.to_string())
}

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;
    use std::path::PathBuf;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use cnode::wire::{Anchor, AnchorPeer};
    use cnode_server::node::{CnodeConfig, CnodeServer};
    use morze_log::model::LogManifest;

    use super::*;

    struct TempDirGuard(PathBuf);

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn temp_dir(prefix: &str) -> TempDirGuard {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        TempDirGuard(path)
    }

    fn sample_manifest(log_name: &str, epoch: u64, next_seg_id: u64) -> LogManifest {
        LogManifest {
            log_name: log_name.to_owned(),
            epoch,
            next_seg_id,
            trimmed_lsn: 0,
            segments: Vec::new(),
        }
    }

    #[test]
    fn manifest_cas_rejects_expired_and_superseded_writers() {
        let sock = UdpSocket::bind("127.0.0.1:0").expect("bind cnode udp port");
        let addr = sock.local_addr().expect("local addr");
        drop(sock);

        let dir = temp_dir("morze-log-adapter-fence");
        let anchor = Anchor {
            cluster_uuid: 0x0102_0304,
            peers: vec![AnchorPeer {
                id: 1,
                addr: addr.to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let mut server = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            dir.0.join("cnode.redb"),
            addr,
        ))
        .expect("spawn cnode server");

        // Wait for single-node Raft leader election before constructing FsClient
        // (SnodeClient::from_anchor fetches the initial ClusterMap from the leader).
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(mut c) = morze_cnode_client::CnodeClient::from_anchor(&anchor) {
                if c.get_map(0).is_ok() {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "cnode leader did not become ready");
            std::thread::sleep(Duration::from_millis(50));
        }

        let fs1 = FsClient::from_anchor(&anchor).expect("fs1 client");
        let mut store1 = LfsManifestStore::new(fs1, "/s3", 101);
        let fs2 = FsClient::from_anchor(&anchor).expect("fs2 client");
        let mut store2 = LfsManifestStore::new(fs2, "/s3", 202);

        let epoch1 = store1
            .acquire_epoch("wal-fence", 101, 1_000, 0)
            .expect("owner 101 acquire");

        let m1 = sample_manifest("wal-fence", epoch1, 1);
        store1
            .cas_manifest(epoch1, &m1)
            .expect("owner 101 initial cas");
        assert_eq!(
            store1
                .load_manifest("wal-fence")
                .unwrap()
                .unwrap()
                .next_seg_id,
            1
        );

        // Let owner 101's short lease expire and verify its zombie write is rejected before takeover.
        let lock_key = store1.lock_key("wal-fence").expect("lock key");
        let exp_deadline = Instant::now() + Duration::from_secs(10);
        while store2
            .fs_mut()
            .cnode
            .lease_get(&lock_key)
            .expect("lease_get")
            .is_some_and(|l| l.owner.is_some())
        {
            assert!(Instant::now() < exp_deadline, "lease did not expire");
            std::thread::sleep(Duration::from_millis(50));
        }

        let zombie_pre = sample_manifest("wal-fence", epoch1, 99);
        let err = store1
            .cas_manifest(epoch1, &zombie_pre)
            .expect_err("expired owner must be fenced");
        assert_eq!(
            err,
            LogError::StaleEpoch {
                expected: epoch1,
                actual: 0,
            }
        );

        // Owner 202 acquires a strictly higher epoch and commits manifest v2.
        let epoch2 = store2
            .acquire_epoch("wal-fence", 202, 30_000, 0)
            .expect("owner 202 acquire");
        assert!(epoch2 > epoch1);

        let m2 = sample_manifest("wal-fence", epoch2, 2);
        store2
            .cas_manifest(epoch2, &m2)
            .expect("owner 202 cas succeeds");

        // Zombie owner 101 attempting CAS with stale epoch1 is rejected without overwriting m2.
        let zombie_post = sample_manifest("wal-fence", epoch1, 777);
        let err = store1
            .cas_manifest(epoch1, &zombie_post)
            .expect_err("superseded owner must be fenced");
        assert_eq!(
            err,
            LogError::StaleEpoch {
                expected: epoch1,
                actual: epoch2,
            }
        );

        let persisted = store2
            .load_manifest("wal-fence")
            .expect("load persisted manifest")
            .expect("manifest present");
        assert_eq!(persisted, m2);

        server.join();
    }
}
