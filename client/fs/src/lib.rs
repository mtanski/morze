//! High-level client library for the `morze` distributed filesystem (`lfsnode` + `snode`).

mod async_helpers;
mod data_io;
mod dir_ops;
pub mod fiber;
mod fiber_client;
mod locks_gc;
pub mod log_adapter;
pub mod pool;
mod rpc;
mod shard_ops;
#[cfg(feature = "tokio")]
pub mod tokio_client;
#[cfg(feature = "tokio")]
mod tokio_driver;

pub use data_io::{AppendHandle, AppendOpts, ReadHandle};
pub use fiber::{FiberFsClient, FiberFsReactor, FsFiberOp, FsFiberOutcome};
pub use locks_gc::{PendingGcEntry, PENDING_GC_PREFIX};
pub use log_adapter::LfsManifestStore;
pub use morze_snode_client::{RdmaClientConfig, RdmaHostMode, RemoteMrSlice};
pub use pool::{CachedFile, FsClientPool, PooledFsClient};
#[cfg(feature = "tokio")]
pub use tokio_client::TokioFsClient;

use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use cnode::map::ProtectionSpec;
use cnode::wire::Anchor;
use cnode::{ChunkId, ChunkIdAllocator, ChunkIdRange, ChunkKind};
use morze_lfs_proto::model::{FsProtectionSpec, FsShardId, InodeId};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_snode_client::{SnodeClient, SnodeClientError};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use thiserror::Error;

pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 5_000;
pub(crate) const DEFAULT_MAX_INFLIGHT: usize = 64;
pub(crate) const DEFAULT_MTU: usize = 65_507;
pub(crate) const FRAME_SIZE: usize = 65_507;
pub(crate) const FS_NODES_PREFIX: &str = "fs/nodes/";
pub(crate) const DEFAULT_MAX_CHUNK_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const ROOT_SHARD_ID: FsShardId = 0;
pub(crate) const ROOT_INODE_ID: InodeId = 1;

static FALLBACK_CLIENT_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Errors returned by [`FsClient`] operations.
#[derive(Debug, Error)]
pub enum FsClientError {
    #[error("cnode client error: {0}")]
    Cnode(#[from] CnodeClientError),
    #[error("snode client error: {0}")]
    Snode(#[from] SnodeClientError),
    #[error("no lfsnode servers discovered under {FS_NODES_PREFIX}")]
    NoNodes,
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("path not found: {0}")]
    NotFound(String),
    #[error("cross-shard rename not supported")]
    CrossShardRename,
    #[error("io/bind error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid node address '{addr}': {source}")]
    InvalidAddr {
        addr: String,
        source: std::net::AddrParseError,
    },
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply: {0}")]
    UnexpectedReply(&'static str),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("fs error: {0}")]
    Fs(String),
}

/// Client for metadata operations on `lfsnode` and direct data I/O on `snode`.
pub struct FsClient {
    pub(crate) anchor: Anchor,
    pub(crate) cnode: CnodeClient,
    pub(crate) snode: SnodeClient,
    pub(crate) nodes: BTreeMap<u64, SocketAddr>,
    pub(crate) node_lanes: BTreeMap<u64, Vec<SocketAddr>>,
    pub(crate) shard_owners: BTreeMap<FsShardId, SocketAddr>,
    pub(crate) sessions: BTreeMap<SocketAddr, Session<BatchIoUring>>,
    pub(crate) timeout_ms: u64,
    pub(crate) chunk_alloc: ChunkIdAllocator,
    pub(crate) client_id: u128,
    pub(crate) next_req_id: u64,
}

fn mint_client_id() -> u128 {
    let mut buf = [0u8; 16];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        if f.read_exact(&mut buf).is_ok() {
            let id = u128::from_le_bytes(buf);
            if id != 0 {
                return id;
            }
        }
    }
    let pid = u128::from(std::process::id());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = u128::from(FALLBACK_CLIENT_ID_COUNTER.fetch_add(1, Ordering::Relaxed));
    let mixed = nanos ^ pid.rotate_left(32) ^ seq.rotate_left(64);
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

fn seed_next_req_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let pid = std::process::id() as u64;
    let id = (nanos << 16) ^ pid;
    if id == 0 {
        1
    } else {
        id
    }
}

impl FsClient {
    /// Create a new `FsClient` from a cluster [`Anchor`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, FsClientError> {
        let cnode = CnodeClient::from_anchor(anchor)?;
        let snode = SnodeClient::from_anchor(anchor)?.with_timeout_ms(1_500);
        let mut client = Self {
            anchor: anchor.clone(),
            cnode,
            snode,
            nodes: BTreeMap::new(),
            node_lanes: BTreeMap::new(),
            shard_owners: BTreeMap::new(),
            sessions: BTreeMap::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            chunk_alloc: ChunkIdAllocator::new(ChunkKind::DataExtent),
            client_id: mint_client_id(),
            next_req_id: seed_next_req_id(),
        };
        let _ = client.discover_nodes();
        Ok(client)
    }

    /// Override the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Enable RDMA on the underlying [`SnodeClient`] (builder form).
    pub fn with_rdma(mut self, cfg: RdmaClientConfig) -> Self {
        self.snode.enable_rdma(cfg);
        self
    }

    /// Enable or replace the RDMA configuration on the underlying [`SnodeClient`].
    pub fn enable_rdma(&mut self, cfg: RdmaClientConfig) {
        self.snode.enable_rdma(cfg);
    }

    /// Disconnect cached QPs and disable RDMA on the underlying [`SnodeClient`].
    pub fn disable_rdma(&mut self) {
        self.snode.disable_rdma();
    }

    /// Return the configured [`RdmaClientConfig`], if RDMA is enabled.
    pub fn rdma_config(&self) -> Option<&RdmaClientConfig> {
        self.snode.rdma_config()
    }

    /// Return `true` when the underlying verbs RDMA device is open and active.
    pub fn rdma_active(&self) -> bool {
        self.snode.rdma_state().is_some()
    }

    /// Return this client's cluster [`Anchor`].
    pub fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    /// Return this client's non-zero idempotency identifier.
    pub fn client_id(&self) -> u128 {
        self.client_id
    }

    /// Mutable access to the underlying `SnodeClient`.
    pub fn snode_mut(&mut self) -> &mut SnodeClient {
        &mut self.snode
    }

    /// Reserve a contiguous bulk batch of [`ChunkId`]s in O(1) time with zero RPCs.
    pub fn alloc_chunk_range(&mut self, count: u64) -> ChunkIdRange {
        self.chunk_alloc.alloc_range(count)
    }

    pub(crate) fn next_chunk_id(&mut self) -> ChunkId {
        self.chunk_alloc.alloc()
    }

    pub(crate) fn next_cold_pack_chunk_id(&mut self) -> ChunkId {
        let id = self.chunk_alloc.alloc();
        cnode::encode_chunk_id(
            ChunkKind::ColdPack,
            cnode::chunk_placement_set_hint(id),
            cnode::chunk_instance_id(id),
            cnode::chunk_seq(id),
        )
    }

    pub(crate) fn next_req_id(&mut self) -> u64 {
        let id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1);
        if self.next_req_id == 0 {
            self.next_req_id = 1;
        }
        id
    }
}

pub(crate) fn fs_prot_to_snode(p: &FsProtectionSpec) -> ProtectionSpec {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionSpec::Replicate { n: *n, w: *w },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => ProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::Compose { tail, .. } => fs_prot_to_snode(tail),
    }
}

pub(crate) fn snode_prot_to_fs(p: &ProtectionSpec) -> FsProtectionSpec {
    match p {
        ProtectionSpec::Replicate { n, w } => FsProtectionSpec::Replicate { n: *n, w: *w },
        ProtectionSpec::Ec { k, m, stripe_unit } => FsProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => FsProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
    }
}

pub(crate) fn is_rollover_on_degraded_err(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::QuorumNotReached { .. } => true,
        SnodeClientError::Rpc { code, .. } => {
            *code == shinkansen::rpc::dispatch::CODE_NOT_FOUND
        }
        _ => false,
    }
}

pub(crate) fn is_not_found_snode_err(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        }
        | SnodeClientError::QuorumNotReached {
            acked: 0,
            last_status_code,
            ..
        } => *last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND),
        SnodeClientError::Rpc { code, .. } => {
            *code == shinkansen::rpc::dispatch::CODE_NOT_FOUND
        }
        _ => false,
    }
}

pub(crate) fn split_path(path: &str) -> Result<Vec<&str>, FsClientError> {
    if !path.starts_with('/') {
        return Err(FsClientError::InvalidPath(format!(
            "path must start with '/': {path}"
        )));
    }
    Ok(path
        .split('/')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>())
}

pub(crate) fn now_ms() -> u64 {
    morze_client_core::unix_now_ms()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::wire::AnchorPeer;
    use cnode_server::node::{CnodeConfig, CnodeServer};
    use std::net::UdpSocket;
    use std::time::Duration;

    #[test]
    fn call_addr_evicts_session_on_timeout() {
        let cnode_sock = UdpSocket::bind("127.0.0.1:0").expect("bind cnode port");
        let cnode_addr = cnode_sock.local_addr().expect("cnode local addr");
        drop(cnode_sock);

        let dead_peer = UdpSocket::bind("127.0.0.1:0").expect("bind dead peer");
        let dead_addr = dead_peer.local_addr().expect("dead peer local addr");

        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_fs_evict_test_{}_{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let anchor = Anchor {
            cluster_uuid: 0x1060_0001_0002_0099,
            peers: vec![AnchorPeer {
                id: 1,
                addr: cnode_addr.to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let mut cnode = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
        ))
        .expect("spawn CnodeServer");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "cnode failed to elect leader"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut fs = FsClient::from_anchor(&anchor)
            .expect("fs client")
            .with_timeout_ms(150);
        let err = fs
            .node_status(dead_addr)
            .expect_err("silent peer should time out");
        assert!(
            matches!(err, FsClientError::Timeout(_)),
            "expected Timeout, got {err:?}"
        );
        assert!(
            !fs.sessions.contains_key(&dead_addr),
            "timed-out session must be evicted from FsClient::sessions"
        );

        cnode.stop();
        cnode.join();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn is_not_found_checks_shinkansen_code_not_found() {
        let code = shinkansen::rpc::dispatch::CODE_NOT_FOUND;
        assert!(is_not_found_snode_err(&SnodeClientError::Rpc {
            code,
            message: String::new(),
        }));
        assert!(is_not_found_snode_err(
            &SnodeClientError::QuorumNotReached {
                acked: 0,
                need: 2,
                last_error: String::new(),
                last_status_code: Some(code),
            }
        ));
        assert!(is_not_found_snode_err(
            &SnodeClientError::AllReplicasFailed {
                chunk_id: 1,
                last_error: String::new(),
                last_status_code: Some(code),
            }
        ));
        assert!(!is_not_found_snode_err(
            &SnodeClientError::QuorumNotReached {
                acked: 1,
                need: 2,
                last_error: String::new(),
                last_status_code: Some(code),
            }
        ));
        assert!(!is_not_found_snode_err(&SnodeClientError::Rpc {
            code: 0x2,
            message: String::new(),
        }));
    }

    #[test]
    fn ulrc_protection_roundtrip_conversion() {
        let snode_spec = ProtectionSpec::UniformLrc {
            k: 24,
            l: 3,
            g: 3,
            stripe_unit: 65536,
        };
        let fs_spec = snode_prot_to_fs(&snode_spec);
        assert_eq!(
            fs_spec,
            FsProtectionSpec::UniformLrc {
                k: 24,
                l: 3,
                g: 3,
                stripe_unit: 65536,
            }
        );
        assert_eq!(fs_prot_to_snode(&fs_spec), snode_spec);
    }

    #[test]
    fn open_append_rejects_ec_and_ulrc_protection() {
        for prot in [
            ProtectionSpec::Ec {
                k: 2,
                m: 1,
                stripe_unit: 4096,
            },
            ProtectionSpec::UniformLrc {
                k: 4,
                l: 2,
                g: 1,
                stripe_unit: 4096,
            },
        ] {
            match data_io::ensure_replicate_for_append(&prot) {
                Err(FsClientError::Fs(msg)) => assert!(
                    msg.contains("open_append only supports replicated protection"),
                    "unexpected error message: {msg}"
                ),
                other => panic!("expected FsClientError::Fs rejection for {prot:?}, got {other:?}"),
            }
        }
        assert!(data_io::ensure_replicate_for_append(&ProtectionSpec::Replicate { n: 3, w: 2 }).is_ok());
    }

    #[test]
    fn fs_client_and_pool_rdma_config_helpers() {
        let anchor = Anchor {
            cluster_uuid: 1,
            peers: vec![cnode::wire::AnchorPeer {
                id: 1,
                addr: "127.0.0.1:9000".to_string(),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let cfg = RdmaClientConfig::new("nonexistent_dev_test")
            .with_host_mode(RdmaHostMode::Auto)
            .with_max_outstanding_ops(4)
            .with_max_outstanding_bytes(4096);
        let pool = FsClientPool::from_anchor(anchor.clone(), 2).with_rdma(cfg.clone());
        assert_eq!(pool.rdma_config(), Some(&cfg));

        let cnode = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let snode =
            SnodeClient::from_map(&anchor, cnode::map::ClusterMap::new(1)).expect("snode client");
        let mut fs = FsClient {
            anchor,
            cnode,
            snode,
            nodes: BTreeMap::new(),
            node_lanes: BTreeMap::new(),
            shard_owners: BTreeMap::new(),
            sessions: BTreeMap::new(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            chunk_alloc: ChunkIdAllocator::new(ChunkKind::DataExtent),
            client_id: 1,
            next_req_id: 1,
        };
        assert!(fs.rdma_config().is_none());
        assert!(!fs.rdma_active());

        fs.enable_rdma(cfg.clone());
        assert_eq!(fs.rdma_config(), Some(&cfg));
        assert!(!fs.rdma_active());
        fs.disable_rdma();
        assert!(fs.rdma_config().is_none());

        let fs2 = fs.with_rdma(cfg.clone());
        assert_eq!(fs2.rdma_config(), Some(&cfg));
    }
}
