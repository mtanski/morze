//! Comprehensive multi-seed deterministic torture harness for `lfsnode`.
//!
//! Covers:
//! 1. `battle_multi_seed_tree_and_settings`
//! 2. `battle_store_failure_rollback`
//! 3. `battle_repeated_split_merge_thrash`
//! 4. `battle_crash_zombie_and_torn_wal`

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId};
use lfsnode::{
    check_cluster, init_fs_root, CompressionMode, CoordClient, CoordError, DirSettings,
    FileExtent, FsError, FsProtectionSpec, InodeId, InodeKind, ResolvedDirSettings, ShardEngine,
    ShardStore, StoreError, WriteMode,
};

const META_POOL: PoolId = 1;
const DATA_POOL: PoolId = 2;

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed })
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

#[derive(Default)]
struct SimShardStore {
    chunks: RefCell<BTreeMap<(PoolId, ChunkId), Vec<u8>>>,
    sealed: RefCell<BTreeSet<(PoolId, ChunkId)>>,
    fail_next_appends: Cell<u32>,
}

impl SimShardStore {
    fn corrupt_tail(&self, pool_id: PoolId, chunk_id: ChunkId, garbage: &[u8]) {
        self.chunks
            .borrow_mut()
            .entry((pool_id, chunk_id))
            .or_default()
            .extend_from_slice(garbage);
    }

    fn set_fail_next_appends(&self, n: u32) {
        self.fail_next_appends.set(n);
    }

    fn inject_uncommitted_tail(&self, pool_id: PoolId, chunk_id: ChunkId, bytes: &[u8]) {
        self.chunks
            .borrow_mut()
            .entry((pool_id, chunk_id))
            .or_default()
            .extend_from_slice(bytes);
    }
}

impl ShardStore for SimShardStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        self.chunks
            .borrow_mut()
            .insert((pool_id, chunk_id), data.to_vec());
        Ok(())
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        let fail = self.fail_next_appends.get();
        if fail > 0 {
            self.fail_next_appends.set(fail - 1);
            return Err(StoreError::Io("injected transient append failure".into()));
        }
        if self.sealed.borrow().contains(&(pool_id, chunk_id)) {
            return Err(StoreError::Io(format!(
                "chunk ({pool_id}, {chunk_id}) is sealed (CODE_SEALED)"
            )));
        }
        let mut map = self.chunks.borrow_mut();
        let buf = map.entry((pool_id, chunk_id)).or_default();
        if buf.len() as u64 != offset {
            return Err(StoreError::OffsetMismatch {
                expected: buf.len() as u64,
                got: offset,
            });
        }
        buf.extend_from_slice(data);
        Ok(buf.len() as u64)
    }

    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .cloned()
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let map = self.chunks.borrow();
        let buf = map
            .get(&(pool_id, chunk_id))
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        let start = offset as usize;
        if start >= buf.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(len).min(buf.len());
        Ok(buf[start..end].to_vec())
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        self.chunks.borrow_mut().remove(&(pool_id, chunk_id));
        self.sealed.borrow_mut().remove(&(pool_id, chunk_id));
        Ok(())
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let map = self.chunks.borrow();
        let len = map
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        self.sealed.borrow_mut().insert((pool_id, chunk_id));
        Ok(len)
    }

    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .map(|b| b.len() as u64)
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        Ok(self
            .chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect())
    }
}

struct SimCoord {
    map: RefCell<cnode::CnodeState>,
}

impl SimCoord {
    fn new() -> Self {
        let coord = Self {
            map: RefCell::new(cnode::CnodeState::new(7)),
        };
        init_fs_root(&coord, META_POOL, 1).unwrap();
        coord
    }
}

impl CoordClient for SimCoord {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        Ok(self.map.borrow().map.clone())
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        self.map.borrow_mut().apply(cmd).map_err(CoordError::Map)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, CoordError> {
        Ok(self.map.borrow().kv.get(key).cloned())
    }

    fn kv_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::KvEntry>, CoordError> {
        Ok(self
            .map
            .borrow()
            .kv
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, CoordError> {
        Ok(self.map.borrow().leases.get(key).cloned())
    }

    fn lease_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::LeaseRecord>, CoordError> {
        Ok(self
            .map
            .borrow()
            .leases
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn read_file_bytes(engine: &ShardEngine, inode: InodeId, store: &SimShardStore) -> Vec<u8> {
    let node = engine.stat(inode).unwrap();
    let mut out = Vec::with_capacity(node.meta.size as usize);
    for ext in &node.extents {
        let chunk = store.get_chunk(ext.pool_id, ext.chunk_id).unwrap();
        let start = ext.chunk_offset as usize;
        let end = start + ext.len as usize;
        out.extend_from_slice(&chunk[start..end]);
    }
    out.truncate(node.meta.size as usize);
    out
}

#[derive(Clone, Debug)]
struct RefNode {
    id: InodeId,
    parent: Option<InodeId>,
    kind: InodeKind,
    uid: u32,
    gid: u32,
    mode: u16,
    settings: Option<DirSettings>,
    data: Vec<u8>,
    sealed: bool,
    children: BTreeMap<String, InodeId>,
}

struct RefFs {
    nodes: BTreeMap<InodeId, RefNode>,
}

impl RefFs {
    fn new(root: InodeId) -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            root,
            RefNode {
                id: root,
                parent: None,
                kind: InodeKind::Dir,
                uid: 0,
                gid: 0,
                mode: 0o755,
                settings: None,
                data: Vec::new(),
                sealed: false,
                children: BTreeMap::new(),
            },
        );
        Self { nodes }
    }

    fn dirs(&self) -> Vec<InodeId> {
        self.nodes
            .values()
            .filter(|n| n.kind == InodeKind::Dir)
            .map(|n| n.id)
            .collect()
    }

    fn files(&self) -> Vec<InodeId> {
        self.nodes
            .values()
            .filter(|n| n.kind == InodeKind::File)
            .map(|n| n.id)
            .collect()
    }

    fn all_inodes(&self) -> Vec<InodeId> {
        self.nodes.keys().copied().collect()
    }

    fn resolve_settings(&self, inode: InodeId) -> ResolvedDirSettings {
        let mut chain = Vec::new();
        let mut cur = Some(inode);
        while let Some(id) = cur {
            let n = &self.nodes[&id];
            if let Some(ref s) = n.settings {
                chain.push(s);
            }
            cur = n.parent;
        }
        let mut resolved = ResolvedDirSettings::default();
        for s in chain.into_iter().rev() {
            resolved.merge_over(s);
        }
        resolved
    }

    #[allow(clippy::too_many_arguments)]
    fn mkdir(
        &mut self,
        parent: InodeId,
        name: &str,
        id: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        settings: Option<DirSettings>,
    ) {
        self.nodes
            .get_mut(&parent)
            .unwrap()
            .children
            .insert(name.to_string(), id);
        self.nodes.insert(
            id,
            RefNode {
                id,
                parent: Some(parent),
                kind: InodeKind::Dir,
                uid,
                gid,
                mode,
                settings,
                data: Vec::new(),
                sealed: false,
                children: BTreeMap::new(),
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn create(
        &mut self,
        parent: InodeId,
        name: &str,
        id: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        settings: Option<DirSettings>,
    ) {
        self.nodes
            .get_mut(&parent)
            .unwrap()
            .children
            .insert(name.to_string(), id);
        self.nodes.insert(
            id,
            RefNode {
                id,
                parent: Some(parent),
                kind: InodeKind::File,
                uid,
                gid,
                mode,
                settings,
                data: Vec::new(),
                sealed: false,
                children: BTreeMap::new(),
            },
        );
    }

    fn unlink(&mut self, parent: InodeId, name: &str) {
        let id = self
            .nodes
            .get_mut(&parent)
            .unwrap()
            .children
            .remove(name)
            .unwrap();
        self.nodes.remove(&id);
    }

    fn rmdir(&mut self, parent: InodeId, name: &str) {
        let id = self
            .nodes
            .get_mut(&parent)
            .unwrap()
            .children
            .remove(name)
            .unwrap();
        self.nodes.remove(&id);
    }

    fn rename(&mut self, src_parent: InodeId, src_name: &str, dst_parent: InodeId, dst_name: &str) {
        let id = self
            .nodes
            .get_mut(&src_parent)
            .unwrap()
            .children
            .remove(src_name)
            .unwrap();
        self.nodes
            .get_mut(&dst_parent)
            .unwrap()
            .children
            .insert(dst_name.to_string(), id);
        self.nodes.get_mut(&id).unwrap().parent = Some(dst_parent);
    }

    fn verify_against(&self, engine: &ShardEngine, store: &SimShardStore, ctx: &str) {
        for (id, rnode) in &self.nodes {
            let enode = engine
                .stat(*id)
                .unwrap_or_else(|e| panic!("{ctx}: missing inode {id}: {e:?}"));
            assert_eq!(enode.kind, rnode.kind, "{ctx}: kind mismatch for {id}");
            assert_eq!(enode.meta.uid, rnode.uid, "{ctx}: uid mismatch for {id}");
            assert_eq!(enode.meta.gid, rnode.gid, "{ctx}: gid mismatch for {id}");
            assert_eq!(enode.meta.mode, rnode.mode, "{ctx}: mode mismatch for {id}");
            assert_eq!(
                engine.get_dir_settings(*id).unwrap(),
                self.resolve_settings(*id),
                "{ctx}: resolved settings mismatch for {id}"
            );
            if rnode.kind == InodeKind::Dir {
                let entries = engine.readdir(*id).unwrap();
                let actual: BTreeMap<String, InodeId> = entries
                    .into_iter()
                    .map(|(k, v)| match v {
                        lfsnode::DirEntry::Inode(id) => (k, id),
                        lfsnode::DirEntry::Delegation {
                            child_root_inode, ..
                        } => (k, child_root_inode),
                    })
                    .collect();
                assert_eq!(actual, rnode.children, "{ctx}: dir entries mismatch for {id}");
            } else {
                let actual = read_file_bytes(engine, *id, store);
                assert_eq!(actual, rnode.data, "{ctx}: file data mismatch for {id}");
                assert_eq!(
                    enode.meta.size,
                    rnode.data.len() as u64,
                    "{ctx}: file size mismatch for {id}"
                );
            }
        }
    }
}

fn random_settings(rng: &mut Rng) -> DirSettings {
    let pool_id = match rng.range(3) {
        0 => None,
        1 => Some(DATA_POOL),
        _ => Some(DATA_POOL + 1),
    };
    let default_protection = match rng.range(3) {
        0 => None,
        1 => Some(FsProtectionSpec::Replicate { n: 3, w: 2 }),
        _ => Some(FsProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 65536,
        }),
    };
    let compression = match rng.range(3) {
        0 => None,
        1 => Some(CompressionMode::None),
        _ => Some(CompressionMode::Lz4),
    };
    let default_write_mode = match rng.range(3) {
        0 => None,
        1 => Some(WriteMode::RollingAppend {
            target_chunk_bytes: 64 * 1024 * 1024,
        }),
        _ => Some(WriteMode::TailAppend {
            max_chunk_bytes: 16 * 1024 * 1024,
        }),
    };
    DirSettings {
        pool_id,
        default_protection,
        compression,
        default_write_mode,
        ..Default::default()
    }
}

#[test]
fn battle_multi_seed_tree_and_settings() {
    let seeds: Vec<u64> = if let Ok(s) = std::env::var("SEED") {
        vec![s.parse().expect("valid SEED u64")]
    } else {
        (0..50u64).map(|i| 0xB477_1E00_0000_0000 + i * 7919).collect()
    };

    for seed in seeds {
        let mut rng = Rng::new(seed);
        let coord = SimCoord::new();
        let store = SimShardStore::default();
        let mut next_chunk: ChunkId = 100;
        let mut engine =
            ShardEngine::open_from_store(0, 1, 50_000, 0, &coord, &store).unwrap();
        next_chunk += 1;

        let mut oracle = RefFs::new(1);
        let mut uncommitted_ext_checked = false;

        for i in 0..150u64 {
            let op = rng.range(10);
            match op {
                0 => {
                    // Nested mkdir
                    let dirs = oracle.dirs();
                    let parent = dirs[rng.range(dirs.len() as u64) as usize];
                    let name = format!("d_{i}");
                    let settings = (rng.range(2) == 0).then(|| random_settings(&mut rng));
                    let uid = rng.range(1000) as u32;
                    let gid = rng.range(1000) as u32;
                    let mode = 0o700 | (rng.range(0o77) as u16);
                    let id = engine
                        .mkdir(parent, &name, uid, gid, mode, settings.clone(), i, &store)
                        .unwrap();
                    oracle.mkdir(parent, &name, id, uid, gid, mode, settings);
                }
                1 => {
                    // Create file
                    let dirs = oracle.dirs();
                    let parent = dirs[rng.range(dirs.len() as u64) as usize];
                    let name = format!("f_{i}");
                    let settings = (rng.range(3) == 0).then(|| random_settings(&mut rng));
                    let uid = rng.range(1000) as u32;
                    let gid = rng.range(1000) as u32;
                    let mode = 0o600 | (rng.range(0o44) as u16);
                    let id = engine
                        .create(parent, &name, uid, gid, mode, settings.clone(), i, &store)
                        .unwrap();
                    oracle.create(parent, &name, id, uid, gid, mode, settings);
                }
                2 => {
                    // Rename a file or empty dir to a new parent
                    let dirs = oracle.dirs();
                    let src_parent = dirs[rng.range(dirs.len() as u64) as usize];
                    let children: Vec<String> =
                        oracle.nodes[&src_parent].children.keys().cloned().collect();
                    if !children.is_empty() {
                        let src_name = children[rng.range(children.len() as u64) as usize].clone();
                        let src_id = oracle.nodes[&src_parent].children[&src_name];
                        let dst_parent = dirs[rng.range(dirs.len() as u64) as usize];
                        let dst_name = format!("r_{i}");
                        let mut creates_cycle = false;
                        if oracle.nodes[&src_id].kind == InodeKind::Dir {
                            let mut cur = Some(dst_parent);
                            while let Some(cid) = cur {
                                if cid == src_id {
                                    creates_cycle = true;
                                    break;
                                }
                                cur = oracle.nodes[&cid].parent;
                            }
                        }
                        if creates_cycle {
                            assert!(matches!(
                                engine.rename(src_parent, &src_name, dst_parent, &dst_name, i, &store),
                                Err(FsError::InvalidState(_))
                            ));
                        } else {
                            let replaced = engine
                                .rename(src_parent, &src_name, dst_parent, &dst_name, i, &store)
                                .unwrap();
                            for ext in replaced {
                                let _ = store.delete_chunk(ext.pool_id, ext.chunk_id);
                            }
                            oracle.rename(src_parent, &src_name, dst_parent, &dst_name);
                        }
                    }
                }
                3 => {
                    // Unlink a file
                    let dirs = oracle.dirs();
                    let parent = dirs[rng.range(dirs.len() as u64) as usize];
                    let files: Vec<String> = oracle.nodes[&parent]
                        .children
                        .iter()
                        .filter(|(_, id)| oracle.nodes[id].kind == InodeKind::File)
                        .map(|(k, _)| k.clone())
                        .collect();
                    if !files.is_empty() {
                        let name = files[rng.range(files.len() as u64) as usize].clone();
                        let exts = engine
                            .lookup(parent, &name)
                            .and_then(|id| engine.stat(id))
                            .map(|n| n.extents.clone())
                            .unwrap_or_default();
                        engine.unlink(parent, &name, store_ref(&store)).unwrap();
                        for ext in exts {
                            let _ = store.delete_chunk(ext.pool_id, ext.chunk_id);
                        }
                        oracle.unlink(parent, &name);
                    }
                }
                4 => {
                    // Rmdir an empty dir
                    let dirs = oracle.dirs();
                    let parent = dirs[rng.range(dirs.len() as u64) as usize];
                    let empty_dirs: Vec<String> = oracle.nodes[&parent]
                        .children
                        .iter()
                        .filter(|(_, id)| {
                            let n = &oracle.nodes[id];
                            n.kind == InodeKind::Dir && n.children.is_empty()
                        })
                        .map(|(k, _)| k.clone())
                        .collect();
                    if !empty_dirs.is_empty() {
                        let name = empty_dirs[rng.range(empty_dirs.len() as u64) as usize].clone();
                        engine.rmdir(parent, &name, &store).unwrap();
                        oracle.rmdir(parent, &name);
                    }
                }
                5 => {
                    // set_perms
                    let all = oracle.all_inodes();
                    let id = all[rng.range(all.len() as u64) as usize];
                    let uid = rng.range(2000) as u32;
                    let gid = rng.range(2000) as u32;
                    let mode = rng.range(0o777) as u16;
                    engine.set_perms(id, uid, gid, mode, i, &store).unwrap();
                    let rn = oracle.nodes.get_mut(&id).unwrap();
                    rn.uid = uid;
                    rn.gid = gid;
                    rn.mode = mode;
                }
                6 => {
                    // set_dir_settings
                    let dirs = oracle.dirs();
                    let id = dirs[rng.range(dirs.len() as u64) as usize];
                    let settings = random_settings(&mut rng);
                    engine
                        .set_dir_settings(id, settings.clone(), i, &store)
                        .unwrap();
                    oracle.nodes.get_mut(&id).unwrap().settings = Some(settings);
                }
                7 => {
                    // Rolling append
                    let files = oracle.files();
                    if !files.is_empty() {
                        let id = files[rng.range(files.len() as u64) as usize];
                        let data = format!("s{seed}-r{i}-").into_bytes();
                        let cid = next_chunk;
                        next_chunk += 1;
                        store.put_chunk(DATA_POOL, cid, &data).unwrap();
                        let off = oracle.nodes[&id].data.len() as u64;
                        let ext = FileExtent {
                            file_offset: off,
                            len: data.len() as u64,
                            pool_id: DATA_POOL,
                            chunk_id: cid,
                            chunk_offset: 0,
                            protection: FsProtectionSpec::default_r3(),
                            sealed: false,
                        };
                        engine.commit_rolling_append(id, ext, i, &store).unwrap();
                        let rn = oracle.nodes.get_mut(&id).unwrap();
                        rn.data.extend_from_slice(&data);
                        rn.sealed = false;

                        // Inject uncommitted tail bytes once per seed and verify readers ignore them.
                        if !uncommitted_ext_checked {
                            uncommitted_ext_checked = true;
                            store.inject_uncommitted_tail(DATA_POOL, cid, b"UNCOMMITTED_GARBAGE");
                            let actual = read_file_bytes(&engine, id, &store);
                            assert_eq!(
                                actual, rn.data,
                                "seed={seed}: reader observed uncommitted tail bytes"
                            );
                        }
                    }
                }
                8 => {
                    // In-place tail append or seal_file
                    let files = oracle.files();
                    if !files.is_empty() {
                        let id = files[rng.range(files.len() as u64) as usize];
                        let enode = engine.stat(id).unwrap().clone();
                        if !enode.extents.is_empty() {
                            if oracle.nodes[&id].sealed {
                                let err = engine
                                    .commit_tail_append(id, enode.meta.size, 4, i, &store)
                                    .unwrap_err();
                                assert!(matches!(err, FsError::TailSealed(_)));
                            } else if rng.range(3) == 0 {
                                engine.seal_file(id, i, &store).unwrap();
                                oracle.nodes.get_mut(&id).unwrap().sealed = true;
                                let err = engine
                                    .commit_tail_append(id, enode.meta.size, 4, i, &store)
                                    .unwrap_err();
                                assert!(matches!(err, FsError::TailSealed(_)));
                            } else {
                                let ext = enode.extents.last().unwrap().clone();
                                let tail_end = ext.chunk_offset + ext.len;
                                let chunk_len =
                                    store.chunk_len(ext.pool_id, ext.chunk_id).unwrap();
                                // Skip if this chunk already has uncommitted garbage injected.
                                if chunk_len == tail_end {
                                    let data = format!("t{i}!").into_bytes();
                                    store
                                        .append_chunk(ext.pool_id, ext.chunk_id, tail_end, &data)
                                        .unwrap();
                                    engine
                                        .commit_tail_append(
                                            id,
                                            enode.meta.size,
                                            data.len() as u64,
                                            i,
                                            &store,
                                        )
                                        .unwrap();
                                    oracle.nodes.get_mut(&id).unwrap().data.extend_from_slice(&data);
                                }
                            }
                        }
                    }
                }
                _ => {
                    // Periodic checkpoint + GC
                    let ckpt = next_chunk;
                    next_chunk += 1;
                    engine.checkpoint_and_gc(ckpt, &coord, &store).unwrap();
                }
            }
        }

        // Cold replay and full oracle verification.
        let ctx = format!("seed={seed}");
        oracle.verify_against(&engine, &store, &ctx);

        coord
            .propose(CnodeCommand::ExpireLeases { now_ms: 60_000 })
            .unwrap();
        let replayed =
            ShardEngine::open_from_store(0, 2, 120_000, 60_000, &coord, &store)
                .unwrap();
        oracle.verify_against(&replayed, &store, &format!("{ctx} (replayed)"));

        let report = check_cluster(&coord, &store);
        assert!(
            report.is_clean(),
            "{ctx}: fsck issues: {:?}",
            report.issues
        );
    }
}

#[inline]
fn store_ref(s: &SimShardStore) -> &dyn ShardStore {
    s
}

#[test]
fn battle_store_failure_rollback() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 50_000, 0, &coord, &store).unwrap();

    let dir = engine.mkdir(1, "d", 0, 0, 0o755, None, 1, &store).unwrap();
    let f1 = engine.create(dir, "f1", 0, 0, 0o644, None, 2, &store).unwrap();
    let lsn_before = engine.applied_lsn;
    let next_inode_before = engine.next_inode;
    let wal_offset_before = engine.active_wal_offset();

    // Inject transient append failures across several mutations.
    store.set_fail_next_appends(3);
    assert!(matches!(
        engine.mkdir(dir, "fail_dir", 0, 0, 0o755, None, 3, &store),
        Err(FsError::Store(StoreError::Io(_)))
    ));
    assert!(matches!(
        engine.create(dir, "fail_file", 0, 0, 0o644, None, 4, &store),
        Err(FsError::Store(StoreError::Io(_)))
    ));
    assert!(matches!(
        engine.unlink(dir, "f1", &store),
        Err(FsError::Store(StoreError::Io(_)))
    ));

    // In-memory state, applied_lsn, next_inode, and wal_offset must be untouched.
    assert_eq!(engine.applied_lsn, lsn_before);
    assert_eq!(engine.next_inode, next_inode_before);
    assert_eq!(engine.active_wal_offset(), wal_offset_before);
    assert_eq!(engine.lookup(dir, "f1").unwrap(), f1);
    assert!(matches!(engine.lookup(dir, "fail_dir"), Err(FsError::NotFound { .. })));
    assert!(matches!(engine.lookup(dir, "fail_file"), Err(FsError::NotFound { .. })));

    // Subsequent ops succeed with zero LSN gaps.
    let f2 = engine.create(dir, "f2", 0, 0, 0o644, None, 5, &store).unwrap();
    assert_eq!(engine.applied_lsn, lsn_before + 1);
    assert_eq!(f2, next_inode_before);

    // Cold replay matches exactly.
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 60_000 })
        .unwrap();
    let replayed =
        ShardEngine::open_from_store(0, 2, 120_000, 60_000, &coord, &store).unwrap();
    assert_eq!(replayed.applied_lsn, lsn_before + 1);
    assert_eq!(replayed.lookup(dir, "f1").unwrap(), f1);
    assert_eq!(replayed.lookup(dir, "f2").unwrap(), f2);

    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck issues: {:?}", report.issues);
}

#[test]
fn battle_repeated_split_merge_thrash() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut next_chunk: ChunkId = 100;
    let mut root =
        ShardEngine::open_from_store(0, 1, 50_000, 0, &coord, &store).unwrap();
    next_chunk += 1;

    let mut oracle = RefFs::new(1);
    let sub = root.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    oracle.mkdir(1, "sub", sub, 0, 0, 0o755, None);

    for cycle in 1..=6u64 {
        let child_shard = cycle;
        let split_wal = next_chunk;
        next_chunk += 1;
        let child_root = root
            .split_subtree(1, "sub", child_shard, split_wal, &coord, &store)
            .unwrap();
        assert_eq!(child_root, sub);

        let mut child = ShardEngine::open_from_store(
            child_shard,
            2,
            50_000,
            cycle * 10,
            &coord,
            &store,
        )
        .unwrap();

        // Mutate inside child shard.
        let fname = format!("c_{cycle}");
        let fid = child
            .create(sub, &fname, 0, 0, 0o644, None, cycle * 10 + 1, &store)
            .unwrap();
        oracle.create(sub, &fname, fid, 0, 0, 0o644, None);

        let data = format!("cycle-{cycle}-payload").into_bytes();
        let data_cid = next_chunk;
        next_chunk += 1;
        store.put_chunk(DATA_POOL, data_cid, &data).unwrap();
        child
            .commit_rolling_append(
                fid,
                FileExtent {
                    file_offset: 0,
                    len: data.len() as u64,
                    pool_id: DATA_POOL,
                    chunk_id: data_cid,
                    chunk_offset: 0,
                    protection: FsProtectionSpec::default_r3(),
                    sealed: false,
                },
                cycle * 10 + 2,
                &store,
            )
            .unwrap();
        oracle.nodes.get_mut(&fid).unwrap().data.extend_from_slice(&data);

        // Checkpoint both parent and child.
        let p_ckpt = next_chunk;
        let c_ckpt = next_chunk + 1;
        next_chunk += 2;
        root.checkpoint_and_gc(p_ckpt, &coord, &store).unwrap();
        child
            .checkpoint_and_gc(c_ckpt, &coord, &store)
            .unwrap();

        // Verify no inode collisions between parent and child.
        let p_ids: BTreeSet<InodeId> = root.inodes.keys().copied().collect();
        let c_ids: BTreeSet<InodeId> = child.inodes.keys().copied().collect();
        let overlap: Vec<InodeId> = p_ids.intersection(&c_ids).copied().collect();
        assert!(
            overlap.is_empty(),
            "cycle {cycle}: overlapping inodes {overlap:?}"
        );

        let mid_report = check_cluster(&coord, &store);
        assert!(
            mid_report.is_clean(),
            "cycle {cycle} mid fsck: {:?}",
            mid_report.issues
        );

        // Merge child back into parent and dissolve.
        let snap = child.prepare_merge(0, &coord).unwrap();
        root.complete_merge(1, "sub", snap, &coord, &store)
            .unwrap();

        oracle.verify_against(&root, &store, &format!("cycle={cycle} post-merge"));

        let post_report = check_cluster(&coord, &store);
        assert!(
            post_report.is_clean(),
            "cycle {cycle} post fsck: {:?}",
            post_report.issues
        );
    }

    // Verify no leaked meta chunks: only root's active checkpoint/wal remain.
    let meta_chunks = store.list_chunks(META_POOL).unwrap();
    assert!(
        meta_chunks.len() <= 2,
        "expected <=2 live meta chunks after all merges, found {}: {:?}",
        meta_chunks.len(),
        meta_chunks
    );
}

#[test]
fn battle_crash_zombie_and_torn_wal() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut now_ms = 0u64;
    let mut next_chunk: ChunkId = 100;

    let mut leader1 =
        ShardEngine::open_from_store(0, 1, now_ms + 1_000, now_ms, &coord, &store)
            .unwrap();
    next_chunk += 1;

    let d = leader1
        .mkdir(1, "sub", 0, 0, 0o755, None, now_ms, &store)
        .unwrap();
    let f = leader1
        .create(1, "alive", 0, 0, 0o644, None, now_ms + 1, &store)
        .unwrap();
    assert_eq!(leader1.lookup(1, "sub").unwrap(), d);
    assert_eq!(leader1.lookup(1, "alive").unwrap(), f);

    // Corrupt WAL tail of leader1 before failover.
    store.corrupt_tail(META_POOL, leader1.active_wal_chunk(), &[0xDE, 0xAD, 0xBE, 0xEF, 0x01]);

    // Expire leader1's lease and let leader2 take over.
    now_ms += 2_000;
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms })
        .unwrap();
    let mut leader2 =
        ShardEngine::open_from_store(0, 2, now_ms + 5_000, now_ms, &coord, &store)
            .unwrap();
    next_chunk += 1;

    assert_eq!(leader2.lease_epoch, 2);
    assert_eq!(leader2.lookup(1, "sub").unwrap(), d);
    assert_eq!(leader2.lookup(1, "alive").unwrap(), f);

    // Zombie leader1 tries checkpoint_and_gc, split_subtree -> all rejected with TxnFailed.
    let zombie_ckpt = next_chunk;
    let err_ckpt = leader1
        .checkpoint_and_gc(zombie_ckpt, &coord, &store)
        .unwrap_err();
    next_chunk += 1;
    assert!(matches!(
        err_ckpt,
        FsError::Coord(CoordError::Map(cnode::MapError::TxnFailed(_)))
    ));

    let err_split = leader1
        .split_subtree(1, "sub", 9, next_chunk, &coord, &store)
        .unwrap_err();
    next_chunk += 1;
    assert!(matches!(
        err_split,
        FsError::Coord(CoordError::Map(cnode::MapError::TxnFailed(_)))
    ));

    // Leader2 writes new state and checkpoints cleanly.
    let f2 = leader2
        .create(d, "after_failover", 0, 0, 0o644, None, now_ms + 10, &store)
        .unwrap();
    leader2
        .checkpoint_and_gc(next_chunk, &coord, &store)
        .unwrap();

    // Another crash + torn WAL tail + failover to leader3.
    store.corrupt_tail(META_POOL, leader2.active_wal_chunk(), &[0xFF, 0x00, 0x11]);
    now_ms += 10_000;
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms })
        .unwrap();
    let leader3 =
        ShardEngine::open_from_store(0, 3, now_ms + 5_000, now_ms, &coord, &store)
            .unwrap();
    assert_eq!(leader3.lease_epoch, 3);
    assert_eq!(leader3.lookup(d, "after_failover").unwrap(), f2);

    let report = check_cluster(&coord, &store);
    // The only unreferenced meta chunk allowed is the checkpoint written by
    // the fenced zombie leader before cnode rejected its stale lease_epoch.
    for issue in &report.issues {
        assert!(
            matches!(
                issue,
                lfsnode::FsckIssue::LeakedMetaChunk { pool_id: META_POOL, chunk_id }
                    if *chunk_id == zombie_ckpt
            ),
            "unexpected fsck issue: {issue:?}"
        );
    }
}

#[test]
fn atomic_file_overwrite_rename_and_cold_replay() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut now_ms = 1_000u64;
    let mut engine =
        ShardEngine::open_from_store(0, 1, now_ms + 60_000, now_ms, &coord, &store).unwrap();
    let root = engine.root_inode;

    let src_id = engine
        .create(root, "src", 0, 0, 0o644, None, now_ms + 1, &store)
        .unwrap();
    let dst_id = engine
        .create(root, "dst", 0, 0, 0o644, None, now_ms + 2, &store)
        .unwrap();
    let dir_id = engine
        .mkdir(root, "sub", 0, 0, 0o755, None, now_ms + 3, &store)
        .unwrap();

    // Put distinct data in src and dst.
    let src_data = b"new-source-content".to_vec();
    let dst_data = b"old-dest-content".to_vec();
    store.put_chunk(DATA_POOL, 1001, &src_data).unwrap();
    store.put_chunk(DATA_POOL, 1002, &dst_data).unwrap();
    engine
        .commit_rolling_append(
            src_id,
            FileExtent {
                file_offset: 0,
                len: src_data.len() as u64,
                pool_id: DATA_POOL,
                chunk_id: 1001,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
            },
            now_ms + 4,
            &store,
        )
        .unwrap();
    engine
        .commit_rolling_append(
            dst_id,
            FileExtent {
                file_offset: 0,
                len: dst_data.len() as u64,
                pool_id: DATA_POOL,
                chunk_id: 1002,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
            },
            now_ms + 5,
            &store,
        )
        .unwrap();

    // Self-rename is a no-op.
    engine
        .rename(root, "src", root, "src", now_ms + 6, &store)
        .unwrap();
    assert_eq!(engine.lookup(root, "src").unwrap(), src_id);

    // Overwriting a directory with a file must still be rejected.
    assert!(matches!(
        engine.rename(root, "src", root, "sub", now_ms + 7, &store),
        Err(FsError::AlreadyExists { .. })
    ));
    // Overwriting a file with a directory must still be rejected.
    assert!(matches!(
        engine.rename(root, "sub", root, "dst", now_ms + 8, &store),
        Err(FsError::AlreadyExists { .. })
    ));
    assert_eq!(engine.lookup(root, "sub").unwrap(), dir_id);

    // Atomic file-over-file rename succeeds and returns the replaced file's extents.
    let replaced = engine
        .rename(root, "src", root, "dst", now_ms + 9, &store)
        .unwrap();
    for ext in replaced {
        let _ = store.delete_chunk(ext.pool_id, ext.chunk_id);
    }
    assert!(matches!(
        engine.lookup(root, "src"),
        Err(FsError::NotFound { .. })
    ));
    assert_eq!(engine.lookup(root, "dst").unwrap(), src_id);
    assert!(matches!(engine.stat(dst_id), Err(FsError::InodeNotFound(_))));
    assert_eq!(read_file_bytes(&engine, src_id, &store), src_data);

    // Cold replay preserves the exact state and fsck is clean.
    now_ms += 70_000;
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms })
        .unwrap();
    let replayed =
        ShardEngine::open_from_store(0, 2, now_ms + 60_000, now_ms, &coord, &store).unwrap();
    assert!(matches!(
        replayed.lookup(root, "src"),
        Err(FsError::NotFound { .. })
    ));
    assert_eq!(replayed.lookup(root, "dst").unwrap(), src_id);
    assert!(matches!(
        replayed.stat(dst_id),
        Err(FsError::InodeNotFound(_))
    ));
    assert_eq!(read_file_bytes(&replayed, src_id, &store), src_data);

    let report = check_cluster(&coord, &store);
    assert!(report.issues.is_empty(), "unexpected fsck issues: {:?}", report.issues);
}

#[test]
fn same_epoch_restart_preserves_acked_writes() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    // First incarnation commits `kept` under lease_epoch = 1.
    let mut engine1 = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let kept = engine1
        .create(1, "kept", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    let epoch1 = engine1.lease_epoch;
    let wal1 = engine1.active_wal_chunk();
    drop(engine1);

    // Same owner restarts within the lease TTL (epoch unchanged).
    // `morze-log` seals the prior segment and opens a fresh active segment.
    let mut engine2 = ShardEngine::open_from_store(0, 1, 15_000, 500, &coord, &store).unwrap();
    assert_eq!(engine2.lease_epoch, epoch1);
    assert_ne!(engine2.active_wal_chunk(), wal1);
    assert_eq!(engine2.active_wal_offset(), 0);
    assert_eq!(engine2.lookup(1, "kept").unwrap(), kept);

    // Appending after same-epoch restart continues cleanly at the valid offset.
    let second = engine2
        .create(1, "second", 0, 0, 0o644, None, 600, &store)
        .unwrap();
    drop(engine2);

    let engine3 = ShardEngine::open_from_store(0, 1, 20_000, 1_000, &coord, &store).unwrap();
    assert_eq!(engine3.lookup(1, "kept").unwrap(), kept);
    assert_eq!(engine3.lookup(1, "second").unwrap(), second);
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn same_epoch_torn_tail_rotates_wal_and_preserves_new_writes() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut engine1 = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let before = engine1
        .create(1, "before", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    let torn_wal = engine1.active_wal_chunk();
    drop(engine1);

    // Inject a torn WAL tail into the active chunk before same-epoch restart.
    store.corrupt_tail(META_POOL, torn_wal, b"MZLG\x20\x00\x00\x00\xDE\xAD\xBE\xEFgarbage");

    let mut engine2 = ShardEngine::open_from_store(0, 1, 15_000, 500, &coord, &store).unwrap();
    assert_eq!(engine2.lease_epoch, 1);
    assert_ne!(
        engine2.active_wal_chunk(), torn_wal,
        "torn tail must rotate to a fresh WAL chunk"
    );
    assert_eq!(engine2.active_wal_offset(), 0);
    assert_eq!(engine2.lookup(1, "before").unwrap(), before);

    // New writes land on the rotated chunk and remain replayable.
    let after = engine2
        .create(1, "after", 0, 0, 0o644, None, 600, &store)
        .unwrap();
    drop(engine2);

    let engine3 = ShardEngine::open_from_store(0, 1, 20_000, 1_000, &coord, &store).unwrap();
    assert_eq!(engine3.lookup(1, "before").unwrap(), before);
    assert_eq!(engine3.lookup(1, "after").unwrap(), after);
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn zombie_wal_commit_fenced_and_cannot_shadow_new_owner() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut leader1 = ShardEngine::open_from_store(0, 1, 1_000, 0, &coord, &store).unwrap();
    let base_id = leader1
        .create(1, "base", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    let leader1_wal = leader1.active_wal_chunk();
    let lsn_before = leader1.applied_lsn;

    // Leader 1 pauses past TTL; leader 2 takes over (epoch 2).
    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 2_000 })
        .unwrap();
    let mut leader2 = ShardEngine::open_from_store(0, 2, 5_000, 2_000, &coord, &store).unwrap();
    assert_eq!(leader2.lease_epoch, 2);

    // 1) Takeover sealed leader1's WAL chunk, so a zombie WAL append is rejected.
    let zombie_err = leader1
        .create(1, "zombie_fenced", 0, 0, 0o644, None, 2_001, &store)
        .unwrap_err();
    assert!(matches!(zombie_err, FsError::StaleLease(_)));

    // Leader 2 commits `owner2` at lsn_before (epoch 2).
    let owner2_id = leader2
        .create(1, "owner2", 0, 0, 0o644, None, 2_002, &store)
        .unwrap();

    // 2) Even if a zombie record at the same lsn (epoch 1) had raced past the
    //    sealed byte_len on leader1's segment, `morze-log` replay stops at the
    //    sealed `byte_len` and never reads zombie entries.
    let mut zombie_buf = Vec::new();
    let zombie_op1 = lfsnode::disk_codec::encode_wal_op_packed(&lfsnode::WalOp::Create {
        parent: 1,
        name: "zombie_shadow".into(),
        inode: 999,
        meta: lfsnode::InodeMeta::new(0, 0, 0o644, 2_001),
        settings: None,
    })
    .unwrap();
    morze_log::encode_into(&mut zombie_buf, 1, lsn_before, &zombie_op1).unwrap();
    let zombie_op2 = lfsnode::disk_codec::encode_wal_op_packed(&lfsnode::WalOp::Create {
        parent: 1,
        name: "zombie_higher_lsn".into(),
        inode: 1000,
        meta: lfsnode::InodeMeta::new(0, 0, 0o644, 2_003),
        settings: None,
    })
    .unwrap();
    morze_log::encode_into(&mut zombie_buf, 1, lsn_before + 1, &zombie_op2).unwrap();
    store.corrupt_tail(META_POOL, leader1_wal, &zombie_buf);

    coord
        .propose(CnodeCommand::ExpireLeases { now_ms: 6_000 })
        .unwrap();
    let replayed = ShardEngine::open_from_store(0, 3, 10_000, 6_000, &coord, &store).unwrap();
    assert_eq!(replayed.lookup(1, "base").unwrap(), base_id);
    assert_eq!(replayed.lookup(1, "owner2").unwrap(), owner2_id);
    assert!(matches!(
        replayed.lookup(1, "zombie_shadow"),
        Err(FsError::NotFound { .. })
    ));
    assert!(matches!(
        replayed.lookup(1, "zombie_higher_lsn"),
        Err(FsError::NotFound { .. })
    ));
}

#[test]
fn replay_propagates_io_error_and_guards_split_merge_and_lease() {
    struct FailGetStore;
    impl ShardStore for FailGetStore {
        fn put_chunk(&self, _: PoolId, _: ChunkId, _: &[u8]) -> Result<(), StoreError> {
            Ok(())
        }
        fn append_chunk(&self, _: PoolId, _: ChunkId, _: u64, _: &[u8]) -> Result<u64, StoreError> {
            Ok(0)
        }
        fn get_chunk(&self, _: PoolId, _: ChunkId) -> Result<Vec<u8>, StoreError> {
            Err(StoreError::Io("transient snode outage".into()))
        }
        fn get_range(&self, _: PoolId, _: ChunkId, _: u64, _: usize) -> Result<Vec<u8>, StoreError> {
            Err(StoreError::Io("transient snode outage".into()))
        }
        fn delete_chunk(&self, _: PoolId, _: ChunkId) -> Result<(), StoreError> {
            Ok(())
        }
        fn seal_chunk(&self, _: PoolId, _: ChunkId) -> Result<u64, StoreError> {
            Ok(0)
        }
        fn chunk_len(&self, _: PoolId, _: ChunkId) -> Result<u64, StoreError> {
            Err(StoreError::Io("transient snode outage".into()))
        }
        fn list_chunks(&self, _: PoolId) -> Result<Vec<ChunkId>, StoreError> {
            Ok(Vec::new())
        }
    }

    // #3: replay_readonly_manifest must propagate StoreError::Io rather than skipping.
    let manifest = morze_log::LogManifest {
        log_name: "fs-shard-0".into(),
        epoch: 1,
        next_seg_id: 1,
        trimmed_lsn: 0,
        segments: vec![morze_log::SegmentMeta {
            seg_id: 0,
            pool_id: META_POOL,
            chunk_id: 42,
            start_lsn: 0,
            end_lsn: None,
            byte_len: 0,
            sealed: false,
        }],
    };
    let err = ShardEngine::replay_readonly_manifest(
        0,
        1,
        META_POOL,
        None,
        Some(&manifest),
        2,
        1 << 32,
        &FailGetStore,
    )
    .err()
    .expect("Io error must propagate");
    assert!(matches!(err, FsError::Store(StoreError::Io(_))));

    let coord = SimCoord::new();
    let store = SimShardStore::default();

    // #19: acquire_shard_lease on nonexistent shard must not leave a junk lease.
    let err = lfsnode::acquire_shard_lease(&coord, 999, 1, 10_000, 0).unwrap_err();
    assert!(matches!(err, FsError::InvalidState(_)));
    assert!(
        coord
            .lease_get(&lfsnode::lease_key(999))
            .unwrap()
            .is_none(),
        "must not mint lease for nonexistent shard"
    );

    // #6: reopening a shard stuck in Splitting aborts split back to Active.
    let mut root = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let sub = root.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    // Child shard ID overflow guard.
    let overflow_err = root
        .split_subtree(1, "sub", (1u64 << 32) - 2, 20, &coord, &store)
        .unwrap_err();
    assert!(matches!(overflow_err, FsError::InvalidState(_)));

    lfsnode::begin_split(&coord, 0, root.lease_epoch, 1, sub).unwrap();
    drop(root);
    let reopened = ShardEngine::open_from_store(0, 1, 15_000, 500, &coord, &store).unwrap();
    let _map = coord.get_map().unwrap();
    let rec = lfsnode::load_shard_table(&coord)[&0].clone();
    assert_eq!(rec.state, lfsnode::ShardState::Active);

    // #7: begin_merge rejects Splitting and Dissolved child shards.
    reopened
        .lookup(1, "sub")
        .expect("sub still present after abort_split");
    let mut root = reopened;
    root.split_subtree(1, "sub", 1, 20, &coord, &store).unwrap();
    let child = ShardEngine::open_from_store(1, 1, 15_000, 500, &coord, &store).unwrap();
    lfsnode::begin_split(&coord, 1, child.lease_epoch, 2, sub).unwrap();
    let merge_err = lfsnode::begin_merge(&coord, 1, child.lease_epoch, 0).unwrap_err();
    assert!(matches!(merge_err, FsError::InvalidState(_)));
}

#[test]
fn split_crash_after_commit_split_self_heals_on_reopen() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut root = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let sub = root.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    let child_file = root.create(sub, "f", 0, 0, 0o644, None, 2, &store).unwrap();

    // Simulate split up through commit_split, crashing before InstallDelegation.
    lfsnode::begin_split(&coord, 0, root.lease_epoch, 1, sub).unwrap();
    let child_ckpt = lfsnode::ShardCheckpoint {
        shard_id: 1,
        root_inode: sub,
        applied_lsn: 0,
        next_inode: (1u64 + 1) << 32,
        inode_hi: (1u64 + 2) << 32,
        inodes: [
            (sub, {
                let mut n = root.stat(sub).unwrap().clone();
                n.parent = None;
                n
            }),
            (child_file, root.stat(child_file).unwrap().clone()),
        ]
        .into_iter()
        .collect(),
        dir_entries: vec![((sub, "f".into()), lfsnode::DirEntry::Inode(child_file))],
    };
    store.put_chunk(META_POOL, 20, &child_ckpt.encode().unwrap()).unwrap();
    lfsnode::commit_split(
        &coord,
        0,
        root.lease_epoch,
        1,
        sub,
        20,
        0,
        (1u64 + 1) << 32,
        (1u64 + 2) << 32,
    )
    .unwrap();
    drop(root);

    // Before reopen, fsck detects the duplicate inodes across parent and child.
    let pre = check_cluster(&coord, &store);
    assert!(pre
        .issues
        .iter()
        .any(|i| matches!(i, lfsnode::FsckIssue::DuplicateInode { .. })));

    // Reopening parent self-heals by installing the delegation and removing subtree inodes.
    let reopened = ShardEngine::open_from_store(0, 1, 20_000, 500, &coord, &store).unwrap();
    assert_eq!(
        reopened.dir_entries.get(&(1, "sub".into())),
        Some(&lfsnode::DirEntry::Delegation {
            child_shard: 1,
            child_root_inode: sub,
        })
    );
    assert!(matches!(
        reopened.stat(child_file),
        Err(FsError::InodeNotFound(_))
    ));
    let child = ShardEngine::open_from_store(1, 1, 20_000, 500, &coord, &store).unwrap();
    assert_eq!(child.lookup(sub, "f").unwrap(), child_file);
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn merge_crash_after_import_self_heals_on_reopen() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();

    let mut root = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();
    let sub = root.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    root.split_subtree(1, "sub", 1, 20, &coord, &store).unwrap();

    let mut child = ShardEngine::open_from_store(1, 1, 10_000, 10, &coord, &store).unwrap();
    let g = child.create(sub, "g", 0, 0, 0o644, None, 11, &store).unwrap();
    let snap = child.prepare_merge(0, &coord).unwrap();
    let child_chunks_to_gc = snap.chunks_to_gc.clone();
    drop(child);

    // Simulate crash right after parent writes RemoveDelegationAndImport WAL record,
    // before commit_merge marks the child Dissolved.
    let mut encoded = Vec::new();
    let op_bytes = lfsnode::disk_codec::encode_wal_op_packed(
        &lfsnode::WalOp::RemoveDelegationAndImport {
            parent: 1,
            name: "sub".into(),
            inodes: snap.inodes,
            dir_entries: snap.dir_entries,
        },
    )
    .unwrap();
    morze_log::encode_into(&mut encoded, root.lease_epoch, root.applied_lsn, &op_bytes).unwrap();
    store
        .append_chunk(
            META_POOL,
            root.active_wal_chunk(),
            root.active_wal_offset(),
            &encoded,
        )
        .unwrap();
    drop(root);

    // Before reopen, fsck reports duplicate inodes because child is still Merging.
    let pre = check_cluster(&coord, &store);
    assert!(pre
        .issues
        .iter()
        .any(|i| matches!(i, lfsnode::FsckIssue::DuplicateInode { .. })));

    // Reopening parent completes commit_merge and GCs child metadata chunks.
    let reopened = ShardEngine::open_from_store(0, 1, 20_000, 500, &coord, &store).unwrap();
    assert_eq!(reopened.lookup(1, "sub").unwrap(), sub);
    assert_eq!(reopened.lookup(sub, "g").unwrap(), g);

    let _map = coord.get_map().unwrap();
    assert_eq!(
        lfsnode::load_shard_table(&coord)[&1].state,
        lfsnode::ShardState::Dissolved
    );
    for c in child_chunks_to_gc {
        assert!(matches!(
            store.chunk_len(META_POOL, c),
            Err(StoreError::NotFound { .. })
        ));
    }
    assert!(check_cluster(&coord, &store).is_clean());
}

#[test]
fn rename_overwrite_returns_replaced_extents_and_fsck_catches_leaked_data() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    let src = engine
        .create(1, "src", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    let dst = engine
        .create(1, "dst", 0, 0, 0o644, None, 2, &store)
        .unwrap();

    let dst_chunk: ChunkId = 777;
    let payload = b"old destination payload";
    store.put_chunk(DATA_POOL, dst_chunk, payload).unwrap();
    let dst_ext = FileExtent {
        file_offset: 0,
        len: payload.len() as u64,
        pool_id: DATA_POOL,
        chunk_id: dst_chunk,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
    };
    engine
        .commit_rolling_append(dst, dst_ext.clone(), 3, &store)
        .unwrap();

    let src_chunk: ChunkId = 778;
    let src_payload = b"new source payload";
    store.put_chunk(DATA_POOL, src_chunk, src_payload).unwrap();
    let src_ext = FileExtent {
        file_offset: 0,
        len: src_payload.len() as u64,
        pool_id: DATA_POOL,
        chunk_id: src_chunk,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
    };
    engine
        .commit_rolling_append(src, src_ext, 4, &store)
        .unwrap();

    let replaced = engine.rename(1, "src", 1, "dst", 5, &store).unwrap();
    assert_eq!(replaced, vec![dst_ext]);

    // Before GC, fsck flags dst_chunk as LeakedDataChunk.
    let report = check_cluster(&coord, &store);
    assert!(
        report.issues.contains(&lfsnode::FsckIssue::LeakedDataChunk {
            pool_id: DATA_POOL,
            chunk_id: dst_chunk,
        }),
        "expected LeakedDataChunk for {dst_chunk}, got {:?}",
        report.issues
    );

    // Deleting the replaced extent clears fsck.
    store.delete_chunk(DATA_POOL, dst_chunk).unwrap();
    let clean = check_cluster(&coord, &store);
    assert!(clean.is_clean(), "unexpected issues: {:?}", clean.issues);
}

#[test]
fn fsck_reports_extent_offset_plus_len_overflow() {
    let coord = SimCoord::new();
    let store = SimShardStore::default();
    let mut engine = ShardEngine::open_from_store(0, 1, 10_000, 0, &coord, &store).unwrap();

    let f = engine
        .create(1, "overflow", 0, 0, 0o644, None, 1, &store)
        .unwrap();
    let bad_ext = FileExtent {
        file_offset: 0,
        len: 16,
        pool_id: DATA_POOL,
        chunk_id: 9001,
        chunk_offset: u64::MAX - 4,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
    };
    engine
        .commit_rolling_append(f, bad_ext, 2, &store)
        .unwrap();

    let report = check_cluster(&coord, &store);
    assert!(
        report.issues.iter().any(|i| matches!(
            i,
            lfsnode::FsckIssue::ExtentOverflow {
                shard_id: 0,
                inode,
                chunk_id: 9001,
                ..
            } if *inode == f
        )),
        "expected ExtentOverflow, got {:?}",
        report.issues
    );
}
