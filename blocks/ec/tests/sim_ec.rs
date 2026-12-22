//! Simulation and regression tests for `morze-ec`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use cnode::ChunkId;
use morze_ec::{
    add_parity_in_place, decode_stripe, encode_stripe, pack_stripe, parse_shard_header,
    reconstruct_missing_shards, transcode_extent, unpack_stripe, EcCodec, EcError, EcScheme,
    EcStripeGroup, ReencodeMeta, ReencodeStore, RsCodec, MZEC_HEADER_LEN, MZEC_MAGIC, MZEC_VERSION,
};

fn make_payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| {
            let x = (i as u32).wrapping_mul(131).wrapping_add(seed as u32);
            ((x ^ (x >> 8)) & 0xff) as u8
        })
        .collect()
}

/// Calls `f` for every non-empty subset of `0..n` with size in `1..=max_k`.
fn for_each_erasure_subset(n: usize, max_k: usize, f: &mut impl FnMut(&[usize])) {
    fn rec(
        n: usize,
        max_k: usize,
        start: usize,
        cur: &mut Vec<usize>,
        f: &mut impl FnMut(&[usize]),
    ) {
        if !cur.is_empty() {
            f(cur);
        }
        if cur.len() == max_k {
            return;
        }
        for i in start..n {
            cur.push(i);
            rec(n, max_k, i + 1, cur, f);
            cur.pop();
        }
    }
    let mut cur = Vec::with_capacity(max_k);
    rec(n, max_k, 0, &mut cur, f);
}

#[test]
fn invalid_rs_params_rejected() {
    assert!(matches!(
        RsCodec::new(0, 2),
        Err(EcError::InvalidParams { k: 0, m: 2 })
    ));
    assert!(matches!(
        RsCodec::new(3, 0),
        Err(EcError::InvalidParams { k: 3, m: 0 })
    ));
    assert!(matches!(
        RsCodec::new(200, 56),
        Err(EcError::InvalidParams { k: 200, m: 56 })
    ));
    // Boundary: k + m == 255 must succeed.
    assert!(RsCodec::new(250, 5).is_ok());
}

#[test]
fn round_trip_and_exhaustive_erasure_recovery() {
    let schemes = [(3u8, 2u8), (5, 2), (8, 2), (10, 3)];
    let lengths = [0usize, 1, 7, 13, 17, 1021, 4096, 16385];

    for &(k, m) in &schemes {
        let codec = RsCodec::new(k, m).unwrap();
        assert_eq!(codec.scheme(), EcScheme::Rs { k, m });
        assert_eq!(codec.data_shards(), k as usize);
        assert_eq!(codec.parity_shards(), m as usize);
        assert_eq!(codec.total_shards(), (k + m) as usize);

        for (len_idx, &len) in lengths.iter().enumerate() {
            let payload = make_payload(len, (k ^ m).wrapping_add(len_idx as u8));
            let framed = encode_stripe(&codec, &payload).unwrap();
            assert_eq!(framed.len(), (k + m) as usize);

            // Pack / unpack round-trip.
            let packed = pack_stripe(&framed);
            let unpacked = unpack_stripe(&packed).unwrap();
            assert_eq!(unpacked, framed);

            // Full stripe decode (no erasures).
            let full: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
            assert_eq!(decode_stripe(&codec, &full).unwrap(), payload);

            // Test every erasure subset of size 1..=m for compact lengths, and
            // representative subsets for larger lengths to keep the test fast.
            let exhaustive = len <= 17 || (k, m) == (3, 2);
            if exhaustive {
                for_each_erasure_subset((k + m) as usize, m as usize, &mut |erased| {
                    let mut shards: Vec<Option<Vec<u8>>> =
                        framed.iter().cloned().map(Some).collect();
                    let mut avail = vec![true; (k + m) as usize];
                    for &idx in erased {
                        shards[idx] = None;
                        avail[idx] = false;
                    }

                    // plan_repair must find k available helpers for each erased shard.
                    for &idx in erased {
                        let plan = codec.plan_repair(idx, &avail).expect("plan_repair");
                        assert_eq!(plan.target_shard, idx);
                        assert_eq!(plan.helper_shards.len(), k as usize);
                        assert!(plan.helper_shards.iter().all(|&h| avail[h] && h != idx));
                    }

                    assert_eq!(decode_stripe(&codec, &shards).unwrap(), payload);

                    let repaired = reconstruct_missing_shards(&codec, &mut shards).unwrap();
                    assert_eq!(repaired, erased);
                    for (i, slot) in shards.iter().enumerate() {
                        assert_eq!(slot.as_ref().unwrap(), &framed[i]);
                    }
                });
            } else {
                // Erase first m data shards, last m parity shards, and a mixed set.
                let total = (k + m) as usize;
                let mixed: Vec<usize> = (0..m as usize)
                    .map(|i| if i % 2 == 0 { i } else { total - 1 - (i / 2) })
                    .collect();
                let sets = [
                    (0..m as usize).collect::<Vec<_>>(),
                    (k as usize..total).collect::<Vec<_>>(),
                    mixed,
                ];
                for erased in sets {
                    let mut shards: Vec<Option<Vec<u8>>> =
                        framed.iter().cloned().map(Some).collect();
                    for &idx in &erased {
                        shards[idx] = None;
                    }
                    assert_eq!(decode_stripe(&codec, &shards).unwrap(), payload);
                    let mut expected = erased.clone();
                    expected.sort_unstable();
                    let repaired = reconstruct_missing_shards(&codec, &mut shards).unwrap();
                    assert_eq!(repaired, expected);
                    for (i, slot) in shards.iter().enumerate() {
                        assert_eq!(slot.as_ref().unwrap(), &framed[i]);
                    }
                }
            }
        }
    }
}

#[test]
fn reject_m_plus_one_erasures() {
    for &(k, m) in &[(3u8, 2u8), (5, 2), (8, 2), (10, 3)] {
        let codec = RsCodec::new(k, m).unwrap();
        let payload = make_payload(257, 42);
        let framed = encode_stripe(&codec, &payload).unwrap();
        let mut shards: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
        for slot in shards.iter_mut().take(m as usize + 1) {
            *slot = None;
        }
        assert!(matches!(
            decode_stripe(&codec, &shards),
            Err(EcError::TooFewShards { required, available })
                if required == k as usize && available == (k as usize - 1)
        ));
        assert!(matches!(
            reconstruct_missing_shards(&codec, &mut shards),
            Err(EcError::TooFewShards { .. })
        ));

        let avail: Vec<bool> = shards.iter().map(|s| s.is_some()).collect();
        assert!(codec.plan_repair(0, &avail).is_none());
    }
}

#[test]
fn reject_corrupt_mzec_headers() {
    // Truncated header.
    assert!(matches!(
        parse_shard_header(&[0u8; MZEC_HEADER_LEN - 1]),
        Err(EcError::BadHeader(_))
    ));

    // Bad magic.
    let mut bad_magic = [0u8; MZEC_HEADER_LEN];
    bad_magic[0..4].copy_from_slice(b"NOPE");
    bad_magic[4] = MZEC_VERSION;
    bad_magic[6] = 3;
    bad_magic[7] = 2;
    assert!(matches!(
        parse_shard_header(&bad_magic),
        Err(EcError::BadHeader("invalid magic"))
    ));

    // Unsupported version.
    let mut bad_ver = [0u8; MZEC_HEADER_LEN];
    bad_ver[0..4].copy_from_slice(&MZEC_MAGIC);
    bad_ver[4] = MZEC_VERSION + 1;
    bad_ver[6] = 3;
    bad_ver[7] = 2;
    assert!(matches!(
        parse_shard_header(&bad_ver),
        Err(EcError::BadHeader("unsupported version"))
    ));

    // shard_idx >= k + m.
    let mut bad_idx = [0u8; MZEC_HEADER_LEN];
    bad_idx[0..4].copy_from_slice(&MZEC_MAGIC);
    bad_idx[4] = MZEC_VERSION;
    bad_idx[5] = 5;
    bad_idx[6] = 3;
    bad_idx[7] = 2;
    assert!(matches!(
        parse_shard_header(&bad_idx),
        Err(EcError::BadHeader("invalid shard geometry"))
    ));

    // k + m overflows u8.
    let mut overflow = [0u8; MZEC_HEADER_LEN];
    overflow[0..4].copy_from_slice(&MZEC_MAGIC);
    overflow[4] = MZEC_VERSION;
    overflow[6] = 200;
    overflow[7] = 100;
    assert!(matches!(
        parse_shard_header(&overflow),
        Err(EcError::BadHeader("k + m overflows u8"))
    ));

    // Mismatched k/m against codec.
    let codec = RsCodec::new(3, 2).unwrap();
    let other_codec = RsCodec::new(4, 2).unwrap();
    let other_framed = encode_stripe(&other_codec, b"hello world").unwrap();
    let mismatched: Vec<Option<Vec<u8>>> = other_framed.into_iter().take(5).map(Some).collect();
    assert!(matches!(
        decode_stripe(&codec, &mismatched),
        Err(EcError::HeaderMismatch { .. })
    ));

    // Swapped shard positions (shard_idx mismatch).
    let mut framed = encode_stripe(&codec, b"hello world").unwrap();
    framed.swap(0, 1);
    let swapped: Vec<Option<Vec<u8>>> = framed.into_iter().map(Some).collect();
    assert!(matches!(
        decode_stripe(&codec, &swapped),
        Err(EcError::HeaderMismatch { .. })
    ));

    // Mismatched orig_len across shards.
    let mut framed = encode_stripe(&codec, b"hello world").unwrap();
    framed[1][8..16].copy_from_slice(&999u64.to_le_bytes());
    let bad_len: Vec<Option<Vec<u8>>> = framed.into_iter().map(Some).collect();
    assert!(matches!(
        decode_stripe(&codec, &bad_len),
        Err(EcError::HeaderMismatch { .. })
    ));

    // Truncated packed stripe.
    let framed = encode_stripe(&codec, b"hello world").unwrap();
    let mut packed = pack_stripe(&framed);
    packed.pop();
    assert!(matches!(
        unpack_stripe(&packed),
        Err(EcError::BadHeader("truncated packed shard"))
    ));
}

#[derive(Clone, Debug)]
struct ChunkEntry {
    data: Vec<u8>,
    replicas: usize,
}

#[derive(Clone, Debug, Default)]
struct SimState {
    chunks: BTreeMap<ChunkId, ChunkEntry>,
    extent_map: BTreeMap<ChunkId, ChunkId>,
    groups: Vec<EcStripeGroup>,
    ops_taken: usize,
    crash_at: Option<usize>,
    crashed: bool,
    dropped_before_swap: bool,
    dropped_before_commit: bool,
}

impl SimState {
    fn tick(&mut self) -> Result<(), EcError> {
        let step = self.ops_taken;
        self.ops_taken += 1;
        if self.crash_at == Some(step) {
            self.crashed = true;
            return Err(EcError::Store(format!("injected crash at op {step}")));
        }
        Ok(())
    }

    fn current_extent(&self, root: ChunkId) -> ChunkId {
        *self.extent_map.get(&root).unwrap_or(&root)
    }
}

struct SimStore(Rc<RefCell<SimState>>);
struct SimMeta(Rc<RefCell<SimState>>);

struct SimEnv {
    state: Rc<RefCell<SimState>>,
    store: SimStore,
    meta: SimMeta,
}

impl SimEnv {
    fn new(crash_at: Option<usize>) -> Self {
        let state = Rc::new(RefCell::new(SimState {
            crash_at,
            ..SimState::default()
        }));
        Self {
            store: SimStore(Rc::clone(&state)),
            meta: SimMeta(Rc::clone(&state)),
            state,
        }
    }

    fn clear_crash(&mut self) {
        let mut st = self.state.borrow_mut();
        st.crash_at = None;
        st.crashed = false;
    }

    fn read_extent(&self, codec: &dyn EcCodec, root: ChunkId) -> Vec<u8> {
        let cid = self.state.borrow().current_extent(root);
        let raw = self.store.read_chunk(cid).expect("extent chunk must exist");
        if cid == root {
            raw
        } else {
            let shards: Vec<Option<Vec<u8>>> = unpack_stripe(&raw)
                .expect("valid packed stripe")
                .into_iter()
                .map(Some)
                .collect();
            decode_stripe(codec, &shards).expect("valid RS stripe")
        }
    }
}

impl ReencodeStore for SimStore {
    fn read_chunk(&self, chunk_id: ChunkId) -> Result<Vec<u8>, EcError> {
        self.0
            .borrow()
            .chunks
            .get(&chunk_id)
            .filter(|e| e.replicas > 0)
            .map(|e| e.data.clone())
            .ok_or_else(|| EcError::NotFound(format!("{chunk_id}")))
    }

    fn write_chunk(&mut self, chunk_id: ChunkId, data: &[u8]) -> Result<(), EcError> {
        let mut st = self.0.borrow_mut();
        st.tick()?;
        st.chunks.insert(
            chunk_id,
            ChunkEntry {
                data: data.to_vec(),
                replicas: 3,
            },
        );
        Ok(())
    }

    fn drop_chunk_replicas(&mut self, chunk_id: ChunkId) -> Result<(), EcError> {
        let mut st = self.0.borrow_mut();
        st.tick()?;
        if !st.extent_map.contains_key(&chunk_id) {
            st.dropped_before_swap = true;
        }
        if let Some(entry) = st.chunks.get_mut(&chunk_id) {
            entry.replicas = 0;
        }
        Ok(())
    }

    fn drop_extra_replicas(
        &mut self,
        chunk_id: ChunkId,
        keep_replicas: usize,
    ) -> Result<(), EcError> {
        let mut st = self.0.borrow_mut();
        st.tick()?;
        if !st.groups.iter().any(|g| g.data_chunks.contains(&chunk_id)) {
            st.dropped_before_commit = true;
        }
        if let Some(entry) = st.chunks.get_mut(&chunk_id) {
            if entry.replicas > keep_replicas {
                entry.replicas = keep_replicas;
            }
        }
        Ok(())
    }
}

impl ReencodeMeta for SimMeta {
    fn extent_swapped(&self, old_chunk_id: ChunkId, new_chunk_id: ChunkId) -> bool {
        self.0.borrow().extent_map.get(&old_chunk_id) == Some(&new_chunk_id)
    }

    fn swap_extent_chunk(
        &mut self,
        old_chunk_id: ChunkId,
        new_chunk_id: ChunkId,
    ) -> Result<(), EcError> {
        let mut st = self.0.borrow_mut();
        st.tick()?;
        st.extent_map.insert(old_chunk_id, new_chunk_id);
        Ok(())
    }

    fn has_stripe_group(&self, data_chunks: &[ChunkId]) -> bool {
        self.0
            .borrow()
            .groups
            .iter()
            .any(|g| g.data_chunks == data_chunks)
    }

    fn commit_stripe_group(&mut self, group: &EcStripeGroup) -> Result<(), EcError> {
        let mut st = self.0.borrow_mut();
        st.tick()?;
        if !st.groups.iter().any(|g| g.data_chunks == group.data_chunks) {
            st.groups.push(group.clone());
        }
        Ok(())
    }
}

#[test]
fn crash_sim_transcode_extent() {
    let codec = RsCodec::new(3, 2).unwrap();
    let old_id: ChunkId = 100;
    let new_id: ChunkId = 200;
    let payload = make_payload(5003, 77);

    // Measure total mutating ops in a clean run.
    let mut clean = SimEnv::new(None);
    clean.state.borrow_mut().chunks.insert(
        old_id,
        ChunkEntry {
            data: payload.clone(),
            replicas: 3,
        },
    );
    transcode_extent(&codec, &mut clean.store, &mut clean.meta, old_id, new_id).unwrap();
    let total_ops = clean.state.borrow().ops_taken;
    assert_eq!(total_ops, 3); // write new, swap meta, drop old
    assert!(!clean.state.borrow().dropped_before_swap);
    assert_eq!(clean.read_extent(&codec, old_id), payload);
    assert_eq!(clean.state.borrow().chunks[&old_id].replicas, 0);

    // Inject a crash at every single mutating op.
    for crash_at in 0..total_ops {
        let mut env = SimEnv::new(Some(crash_at));
        env.state.borrow_mut().chunks.insert(
            old_id,
            ChunkEntry {
                data: payload.clone(),
                replicas: 3,
            },
        );

        let res = transcode_extent(&codec, &mut env.store, &mut env.meta, old_id, new_id);
        assert!(res.is_err(), "expected crash at op {crash_at}");
        assert!(env.state.borrow().crashed);
        assert!(!env.state.borrow().dropped_before_swap);

        // Data must be intact at the crash point with zero data loss.
        assert_eq!(env.read_extent(&codec, old_id), payload);

        // Retry after recovery must converge cleanly.
        env.clear_crash();
        transcode_extent(&codec, &mut env.store, &mut env.meta, old_id, new_id).unwrap();
        assert_eq!(env.state.borrow().current_extent(old_id), new_id);
        assert_eq!(env.read_extent(&codec, old_id), payload);
        assert_eq!(env.state.borrow().chunks[&old_id].replicas, 0);

        // Second retry must be a safe idempotent no-op.
        transcode_extent(&codec, &mut env.store, &mut env.meta, old_id, new_id).unwrap();
        assert_eq!(env.read_extent(&codec, old_id), payload);
        assert_eq!(env.state.borrow().chunks[&old_id].replicas, 0);
    }
}

#[test]
fn crash_sim_add_parity_in_place() {
    let k = 4u8;
    let m = 2u8;
    let codec = RsCodec::new(k, m).unwrap();
    let data_ids: Vec<ChunkId> = (1..=k as ChunkId).collect();
    let parity_ids: Vec<ChunkId> = (101..=100 + m as ChunkId).collect();
    let data_payloads: Vec<Vec<u8>> = (0..k).map(|i| make_payload(1024, i + 10)).collect();

    let init_env = |crash_at: Option<usize>| {
        let env = SimEnv::new(crash_at);
        for (cid, buf) in data_ids.iter().zip(data_payloads.iter()) {
            env.state.borrow_mut().chunks.insert(
                *cid,
                ChunkEntry {
                    data: buf.clone(),
                    replicas: 3,
                },
            );
        }
        env
    };

    // Clean run op count: m parity writes + 1 group commit + k replica trims.
    let mut clean = init_env(None);
    let group = add_parity_in_place(
        &codec,
        &mut clean.store,
        &mut clean.meta,
        &data_ids,
        &parity_ids,
    )
    .unwrap();
    let total_ops = clean.state.borrow().ops_taken;
    assert_eq!(total_ops, (m + 1 + k) as usize);
    assert!(!clean.state.borrow().dropped_before_commit);
    assert_eq!(group.data_chunks, data_ids);
    assert_eq!(group.parity_chunks, parity_ids);
    assert_eq!(group.scheme, EcScheme::Rs { k, m });

    // Crash at every single mutating op.
    for crash_at in 0..total_ops {
        let mut env = init_env(Some(crash_at));

        let res = add_parity_in_place(
            &codec,
            &mut env.store,
            &mut env.meta,
            &data_ids,
            &parity_ids,
        );
        assert!(res.is_err(), "expected crash at op {crash_at}");
        assert!(env.state.borrow().crashed);
        assert!(!env.state.borrow().dropped_before_commit);

        // Every data chunk must still be intact at the crash point.
        for (cid, expected) in data_ids.iter().zip(data_payloads.iter()) {
            assert_eq!(&env.store.read_chunk(*cid).unwrap(), expected);
        }

        // Retry after recovery must converge cleanly.
        env.clear_crash();
        let g = add_parity_in_place(
            &codec,
            &mut env.store,
            &mut env.meta,
            &data_ids,
            &parity_ids,
        )
        .unwrap();
        assert_eq!(g.data_chunks, data_ids);
        assert_eq!(g.parity_chunks, parity_ids);
        assert_eq!(env.state.borrow().groups.len(), 1);
        for &cid in &data_ids {
            assert_eq!(env.state.borrow().chunks[&cid].replicas, 1);
        }

        // Second retry is idempotent.
        add_parity_in_place(
            &codec,
            &mut env.store,
            &mut env.meta,
            &data_ids,
            &parity_ids,
        )
        .unwrap();
        assert_eq!(env.state.borrow().groups.len(), 1);
        for &cid in &data_ids {
            assert_eq!(env.state.borrow().chunks[&cid].replicas, 1);
        }

        // Verify parity protects the stripe group against any 2 chunk losses.
        let mut all_shards: Vec<Option<Vec<u8>>> = data_ids
            .iter()
            .chain(parity_ids.iter())
            .map(|cid| Some(env.store.read_chunk(*cid).unwrap()))
            .collect();
        all_shards[0] = None;
        all_shards[2] = None;
        codec.reconstruct(&mut all_shards).unwrap();
        for (i, expected) in data_payloads.iter().enumerate() {
            assert_eq!(all_shards[i].as_ref().unwrap(), expected);
        }
    }
}
