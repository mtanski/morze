//! Simulation, adversarial, alignment, and seeded fuzz tests for `morze-ec`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use cnode::ChunkId;
use morze_ec::{
    add_parity_in_place, decode_stripe, encode_stripe, pack_stripe, parse_shard_header,
    reconstruct_missing_shards, reconstruct_ulrc_local_shard, reconstruct_ulrc_local_strip,
    stripe_range_shard_spans, transcode_extent, unpack_stripe, EcCodec, EcError, EcScheme,
    EcStripeGroup, ReencodeMeta, ReencodeStore, RsCodec, ShardHeader, UniformCauchyLrcCodec,
    MZEC_HEADER_LEN, MZEC_MAGIC, MZEC_VERSION,
};

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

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
    let schemes = [(3u8, 2u8), (4, 2), (8, 3), (12, 4)];
    let lengths = [0usize, 1, 13, 17, 4097, 65537];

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

            let exhaustive = (k, m) == (3, 2) || (k, m) == (4, 2);
            if exhaustive && len <= 17 {
                for_each_erasure_subset((k + m) as usize, m as usize, &mut |erased| {
                    let mut shards: Vec<Option<Vec<u8>>> =
                        framed.iter().cloned().map(Some).collect();
                    let mut avail = vec![true; (k + m) as usize];
                    for &idx in erased {
                        shards[idx] = None;
                        avail[idx] = false;
                    }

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
fn ulrc_non_multiple_shapes_and_unaligned_buffers() {
    let shapes = [(4u8, 3u8, 1u8), (1, 2, 1), (5, 2, 2), (7, 3, 2)];
    let lengths = [0usize, 1, 13, 17, 4097, 65537];
    let offsets = [1usize, 3, 7, 15];

    for &(k, l, g) in &shapes {
        assert_ne!((k as usize) % (l as usize), 0, "expected k % l != 0");
        let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
        let n = (k + l + g) as usize;

        for (len_idx, &len) in lengths.iter().enumerate() {
            let off = offsets[len_idx % offsets.len()];
            let mut backing = vec![0xA5u8; off + len];
            let data = make_payload(len, (k ^ l ^ g).wrapping_add(len_idx as u8));
            backing[off..off + len].copy_from_slice(&data);
            let payload = &backing[off..off + len];

            let framed = encode_stripe(&codec, payload).unwrap();
            assert_eq!(framed.len(), n);

            // Local single-shard XOR repair via framed MZEC helper API.
            for target in 0..n {
                let helper_idxs = codec.local_helpers_for(target);
                let helpers: Vec<(usize, &[u8])> = helper_idxs
                    .iter()
                    .map(|&idx| (idx, framed[idx].as_slice()))
                    .collect();
                let rebuilt = reconstruct_ulrc_local_shard(&codec, target, &helpers).unwrap();
                assert_eq!(rebuilt, framed[target], "ulrc {k}:{l}:{g} len={len} shard={target}");

                // Missing one helper must fail cleanly.
                if !helpers.is_empty() {
                    assert!(matches!(
                        reconstruct_ulrc_local_shard(&codec, target, &helpers[..helpers.len() - 1]),
                        Err(EcError::TooFewShards { .. })
                    ));
                }
            }

            // Strip-level local XOR repair on unaligned slices.
            if len > 0 {
                let shard_len = framed[0].len() - MZEC_HEADER_LEN;
                let helpers = codec.local_helpers_for(0);
                let strips: Vec<&[u8]> = helpers
                    .iter()
                    .map(|&idx| &framed[idx][MZEC_HEADER_LEN..])
                    .collect();
                let mut out_backing = vec![0x5Au8; off + shard_len];
                reconstruct_ulrc_local_strip(&strips, &mut out_backing[off..off + shard_len])
                    .unwrap();
                assert_eq!(
                    &out_backing[off..off + shard_len],
                    &framed[0][MZEC_HEADER_LEN..]
                );
            }

            // Multi-local erasure recovery (one shard missing from every group).
            let mut multi: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
            for grp in 0..(l as usize) {
                let first_in_grp = (0..n).find(|&s| codec.group_of(s) == grp).unwrap();
                multi[first_in_grp] = None;
            }
            assert_eq!(decode_stripe(&codec, &multi).unwrap(), payload);
            reconstruct_missing_shards(&codec, &mut multi).unwrap();
            for (i, slot) in multi.iter().enumerate() {
                assert_eq!(slot.as_ref().unwrap(), &framed[i]);
            }

            // Global erasure recovery of `g + 1` shards all erased together.
            let mut global: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
            let erase_cnt = ((g as usize) + 1).min(n);
            for slot in global.iter_mut().take(erase_cnt) {
                *slot = None;
            }
            assert_eq!(decode_stripe(&codec, &global).unwrap(), payload);
        }
    }

    // Verify logical byte range span mapping.
    let spans = stripe_range_shard_spans(10, 4, 2, 6);
    assert_eq!(spans, vec![(0, 2, 1), (1, 0, 3), (2, 0, 2)]);
    assert!(stripe_range_shard_spans(10, 4, 10, 4).is_empty());
    assert!(stripe_range_shard_spans(10, 0, 0, 4).is_empty());
}

#[test]
fn rs_and_ulrc_raw_codec_unaligned_slices_and_borrowed_reconstruct() {
    let rs = RsCodec::new(4, 2).unwrap();
    let ulrc = UniformCauchyLrcCodec::new(5, 2, 2).unwrap();
    let lengths = [0usize, 1, 13, 17, 4097, 65537];

    for (i, &len) in lengths.iter().enumerate() {
        let off = (i * 3 + 1) % 16; // guaranteed non-16B-aligned
        for codec in [&rs as &dyn EcCodec, &ulrc as &dyn EcCodec] {
            let k = codec.data_shards();
            let m = codec.parity_shards();
            let data_backings: Vec<Vec<u8>> = (0..k)
                .map(|s| {
                    let mut buf = vec![0xEEu8; off + len];
                    let pat = make_payload(len, (s as u8).wrapping_mul(29));
                    buf[off..off + len].copy_from_slice(&pat);
                    buf
                })
                .collect();
            let mut parity_backings: Vec<Vec<u8>> =
                (0..m).map(|_| vec![0x11u8; off + len]).collect();

            {
                let d_refs: Vec<&[u8]> = data_backings
                    .iter()
                    .map(|b| &b[off..off + len])
                    .collect();
                let mut p_refs: Vec<&mut [u8]> = parity_backings
                    .iter_mut()
                    .map(|b| &mut b[off..off + len])
                    .collect();
                codec.encode(&d_refs, &mut p_refs).unwrap();
            }

            let full: Vec<&[u8]> = data_backings
                .iter()
                .chain(parity_backings.iter())
                .map(|b| &b[off..off + len])
                .collect();
            let mut borrowed: Vec<Option<&[u8]>> = full.iter().copied().map(Some).collect();
            borrowed[0] = None;
            borrowed[k] = None;

            let recovered = codec.reconstruct_missing(&borrowed).unwrap();
            assert_eq!(recovered.len(), 2);
            assert_eq!(recovered[0].0, 0);
            assert_eq!(recovered[0].1.as_slice(), full[0]);
            assert_eq!(recovered[1].0, k);
            assert_eq!(recovered[1].1.as_slice(), full[k]);
        }
    }
}

#[test]
fn reject_m_plus_one_erasures() {
    for &(k, m) in &[(3u8, 2u8), (4, 2), (8, 3), (12, 4)] {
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
        let avail: Vec<bool> = shards.iter().map(Option::is_some).collect();
        assert!(codec.plan_repair(0, &avail).is_none());
    }
}

#[test]
fn reject_corrupt_mzec_headers_and_truncated_shards() {
    // Truncated header at every length below MZEC_HEADER_LEN.
    for len in 0..MZEC_HEADER_LEN {
        assert!(matches!(
            parse_shard_header(&vec![0u8; len]),
            Err(EcError::BadHeader("truncated header"))
        ));
    }

    // Bad magic, bad version, bad shard_idx, k+m overflow, k==0, m==0.
    let mut hdr = [0u8; MZEC_HEADER_LEN];
    hdr[0..4].copy_from_slice(b"NOPE");
    hdr[4] = MZEC_VERSION;
    hdr[6] = 3;
    hdr[7] = 2;
    assert!(matches!(
        parse_shard_header(&hdr),
        Err(EcError::BadHeader("invalid magic"))
    ));

    hdr[0..4].copy_from_slice(&MZEC_MAGIC);
    hdr[4] = MZEC_VERSION + 1;
    assert!(matches!(
        parse_shard_header(&hdr),
        Err(EcError::BadHeader("unsupported version"))
    ));

    hdr[4] = MZEC_VERSION;
    hdr[5] = 5;
    assert!(matches!(
        parse_shard_header(&hdr),
        Err(EcError::BadHeader("invalid shard geometry"))
    ));

    hdr[5] = 0;
    hdr[6] = 200;
    hdr[7] = 100;
    assert!(matches!(
        parse_shard_header(&hdr),
        Err(EcError::BadHeader("k + m overflows u8"))
    ));

    // Bit-flip every byte of a valid header and confirm validation catches it.
    let codec = RsCodec::new(4, 2).unwrap();
    let framed = encode_stripe(&codec, b"corrupt-header-check-payload").unwrap();
    for byte_idx in 0..MZEC_HEADER_LEN {
        let mut bad = framed.clone();
        bad[0][byte_idx] ^= 0xFF;
        let opt: Vec<Option<Vec<u8>>> = bad.into_iter().map(Some).collect();
        assert!(
            decode_stripe(&codec, &opt).is_err(),
            "header flip at byte {byte_idx} should fail decode"
        );
    }

    // Degraded decode must also reject corrupt header / truncated shard / extra trailing byte.
    let mut truncated = framed.clone();
    truncated[1].pop();
    let mut opt: Vec<Option<Vec<u8>>> = truncated.into_iter().map(Some).collect();
    opt[0] = None;
    assert!(matches!(
        decode_stripe(&codec, &opt),
        Err(EcError::ShardLenMismatch { .. })
    ));

    let mut extended = framed.clone();
    extended[1].push(0x42);
    let mut opt: Vec<Option<Vec<u8>>> = extended.into_iter().map(Some).collect();
    opt[0] = None;
    assert!(matches!(
        decode_stripe(&codec, &opt),
        Err(EcError::ShardLenMismatch { .. })
    ));

    // Truncated packed stripe and overflowing orig_len.
    let mut packed = pack_stripe(&framed);
    packed.pop();
    assert!(matches!(
        unpack_stripe(&packed),
        Err(EcError::BadHeader("truncated packed shard"))
    ));

    let overflow_hdr = ShardHeader {
        version: MZEC_VERSION,
        shard_idx: 0,
        k: 4,
        m: 2,
        orig_len: u64::MAX,
    };
    let mut overflow_raw = overflow_hdr.to_bytes().to_vec();
    overflow_raw.extend_from_slice(&[0u8; 4]);
    assert!(unpack_stripe(&overflow_raw).is_err());

    // Swapped shard positions and mismatched orig_len.
    let mut swapped = framed.clone();
    swapped.swap(0, 1);
    let opt: Vec<Option<Vec<u8>>> = swapped.into_iter().map(Some).collect();
    assert!(matches!(
        decode_stripe(&codec, &opt),
        Err(EcError::HeaderMismatch { .. })
    ));

    let mut bad_len = framed.clone();
    bad_len[1][8..16].copy_from_slice(&999u64.to_le_bytes());
    let opt: Vec<Option<Vec<u8>>> = bad_len.into_iter().map(Some).collect();
    assert!(matches!(
        decode_stripe(&codec, &opt),
        Err(EcError::HeaderMismatch { .. })
    ));

    // Degraded decode with all shards None must return TooFewShards.
    let all_none: Vec<Option<Vec<u8>>> = vec![None; codec.total_shards()];
    assert!(matches!(
        decode_stripe(&codec, &all_none),
        Err(EcError::TooFewShards { .. })
    ));
}

#[test]
fn seeded_fuzz_rs_and_ulrc_erasure_patterns() {
    let mut rng = Rng(0xA1B2_C3D4_E5F6_0718);
    let lengths = [0usize, 1, 7, 13, 17, 63, 257, 4097, 65537];

    // Bounded RS fuzz across random (k, m) and erasure subsets.
    for _iter in 0..48 {
        let k = 1 + (rng.next_usize(16) as u8);
        let m = 1 + (rng.next_usize(6) as u8);
        let codec = RsCodec::new(k, m).unwrap();
        let n = (k + m) as usize;
        let len = lengths[rng.next_usize(lengths.len())];
        let payload = make_payload(len, rng.next_u64() as u8);
        let framed = encode_stripe(&codec, &payload).unwrap();

        let erase_cnt = 1 + rng.next_usize(m as usize);
        let mut shards: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
        let mut erased = 0usize;
        while erased < erase_cnt {
            let idx = rng.next_usize(n);
            if shards[idx].is_some() {
                shards[idx] = None;
                erased += 1;
            }
        }
        assert_eq!(decode_stripe(&codec, &shards).unwrap(), payload);
        reconstruct_missing_shards(&codec, &mut shards).unwrap();
        for (i, slot) in shards.iter().enumerate() {
            assert_eq!(slot.as_ref().unwrap(), &framed[i]);
        }
    }

    // Bounded ULRC fuzz across random (k, l, g) and local / multi-local / global erasures.
    for _iter in 0..64 {
        let l = 2 + (rng.next_usize(4) as u8);
        let g = 1 + (rng.next_usize(4) as u8);
        let min_k = (l.saturating_sub(g)).max(1);
        let k = min_k + (rng.next_usize(14) as u8);
        let codec = UniformCauchyLrcCodec::new(k, l, g).unwrap();
        let n = (k + l + g) as usize;
        let len = lengths[rng.next_usize(lengths.len())];
        let payload = make_payload(len, rng.next_u64() as u8);
        let framed = encode_stripe(&codec, &payload).unwrap();

        let mut shards: Vec<Option<Vec<u8>>> = framed.iter().cloned().map(Some).collect();
        match rng.next_usize(3) {
            0 => {
                // Local-only: erase a single shard (data, global parity, or local parity).
                let victim = rng.next_usize(n);
                shards[victim] = None;
            }
            1 => {
                // Multi-local: erase one shard in every local group.
                for grp in 0..(l as usize) {
                    let members: Vec<usize> = (0..n).filter(|&s| codec.group_of(s) == grp).collect();
                    let victim = members[rng.next_usize(members.len())];
                    shards[victim] = None;
                }
            }
            _ => {
                // Global: erase g + 1 arbitrary shards.
                let erase_cnt = ((g as usize) + 1).min(n);
                let mut erased = 0usize;
                while erased < erase_cnt {
                    let idx = rng.next_usize(n);
                    if shards[idx].is_some() {
                        shards[idx] = None;
                        erased += 1;
                    }
                }
            }
        }
        assert_eq!(
            decode_stripe(&codec, &shards).unwrap(),
            payload,
            "ulrc:{k}:{l}:{g} len={len}"
        );
        reconstruct_missing_shards(&codec, &mut shards).unwrap();
        for (i, slot) in shards.iter().enumerate() {
            assert_eq!(
                slot.as_ref().unwrap(),
                &framed[i],
                "ulrc:{k}:{l}:{g} len={len} shard={i}"
            );
        }
    }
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
    assert_eq!(total_ops, 3);
    assert!(!clean.state.borrow().dropped_before_swap);
    assert_eq!(clean.read_extent(&codec, old_id), payload);
    assert_eq!(clean.state.borrow().chunks[&old_id].replicas, 0);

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
        assert_eq!(env.read_extent(&codec, old_id), payload);

        env.clear_crash();
        transcode_extent(&codec, &mut env.store, &mut env.meta, old_id, new_id).unwrap();
        assert_eq!(env.state.borrow().current_extent(old_id), new_id);
        assert_eq!(env.read_extent(&codec, old_id), payload);
        assert_eq!(env.state.borrow().chunks[&old_id].replicas, 0);

        // Second retry is idempotent.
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

        for (cid, expected) in data_ids.iter().zip(data_payloads.iter()) {
            assert_eq!(&env.store.read_chunk(*cid).unwrap(), expected);
        }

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
