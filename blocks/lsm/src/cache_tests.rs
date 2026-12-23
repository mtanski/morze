use super::*;
use crate::sstable::ValueEntry;

fn dummy_block(tag: u64) -> SstBlock {
    let key = format!("k-{tag:06}").into_bytes();
    let entries = [(key, ValueEntry::Put(vec![b'v'; 8]))];
    let mut buf = Vec::new();
    SstBlock::encode_into(&entries, &mut buf);
    SstBlock::decode(&buf).unwrap()
}

#[test]
fn s3fifo_hot_blocks_survive_cold_scan() {
    let cap = 32;
    let mut cache = BlockCache::new(cap);

    for i in 0..4u64 {
        let key = (1, i * 4096);
        cache.insert(key, dummy_block(i));
        assert!(cache.get(key).is_some());
    }

    for i in 100..(100 + (10 * cap) as u64) {
        cache.insert((2, i * 4096), dummy_block(i));
    }

    assert!(cache.len() <= cap);
    assert!(cache.evictions() > 0);
    for i in 0..4u64 {
        assert!(
            cache.peek((1, i * 4096)).is_some(),
            "hot block {i} must survive sequential cold scan"
        );
    }
}

#[test]
fn s3fifo_ghost_readmission_promotes_to_main() {
    let cap = 20;
    let mut cache = BlockCache::new(cap);
    let candidate = (99, 0);

    cache.insert(candidate, dummy_block(99));
    for i in 100..(100 + cap as u64 + 2) {
        cache.insert((2, i * 4096), dummy_block(i));
    }
    assert!(cache.peek(candidate).is_none());

    cache.insert(candidate, dummy_block(99));
    assert!(cache.peek(candidate).is_some());

    for i in 1000..(1000 + (10 * cap) as u64) {
        cache.insert((3, i * 4096), dummy_block(i));
    }
    assert!(
        cache.peek(candidate).is_some(),
        "ghost-readmitted block must survive sequential cold scan"
    );
}

#[test]
fn byte_weighted_shared_cache_and_arc_sharing() {
    let sample = dummy_block(0);
    let block_bytes = sample.estimated_bytes();
    let mut cache = SharedBlockCache::with_byte_limit(block_bytes * 4);

    let k1: SharedBlockKey = (0x1111_2222_3333_4444u128, 0);
    cache.insert(k1, sample);
    let h1 = cache.get_arc(k1).unwrap();
    let h2 = cache.get_arc(k1).unwrap();
    assert!(Arc::ptr_eq(&h1, &h2));

    for i in 1..20u64 {
        cache.insert((i as u128, 0), dummy_block(i));
    }
    assert!(cache.current_bytes() <= cache.max_bytes());
    assert!(cache.evictions() > 0);
    assert!(cache.peek(k1).is_some(), "hot Arc-shared block survives scan");
}

#[test]
fn meta_cache_pins_hot_levels_over_cold_levels() {
    let mut mc = ByteMetaCache::new(300, 1);
    mc.insert(1, 0, 100, "l0_hot");
    mc.insert(2, 1, 100, "l1_hot");
    mc.insert(3, 2, 100, "l2_cold");
    assert_eq!(mc.current_bytes(), 300);

    mc.insert(4, 2, 100, "l2_cold_2");
    assert!(mc.get(1).is_some());
    assert!(mc.get(2).is_some());
    assert!(mc.get(3).is_none());
    assert!(mc.get(4).is_some());
    assert!(mc.current_bytes() <= 300);
}

#[test]
fn block_limit_enforced_with_zero_incoming_bytes() {
    let max_blocks = 4;
    let mut cache = BlockCache::new(max_blocks);
    for i in 0..max_blocks as u64 {
        cache.insert((1, i * 4096), dummy_block(i));
    }
    assert_eq!(cache.len(), max_blocks);
    assert!(cache.needs_eviction(1, 0));
    assert!(!cache.needs_eviction(0, 0));

    cache.insert((1, max_blocks as u64 * 4096), dummy_block(max_blocks as u64));
    assert_eq!(cache.len(), max_blocks);
}

#[test]
fn dual_limits_and_zero_max_blocks_noop() {
    let mut zero = BlockCache::new(0);
    zero.insert((1, 0), dummy_block(1));
    assert!(zero.is_empty());
    assert_eq!(zero.current_bytes(), 0);

    let sample = dummy_block(0);
    let block_bytes = sample.estimated_bytes();
    let mut dual = BlockCache::with_limits(2, block_bytes * 10);
    for i in 0..5u64 {
        dual.insert((1, i * 4096), dummy_block(i));
    }
    assert_eq!(dual.len(), 2);
    assert_eq!(dual.evictions(), 3);
}

#[test]
fn oversized_single_block_retained_then_evicted_on_next_insert() {
    let small = dummy_block(1);
    let small_bytes = small.estimated_bytes();

    let big_entries = [(b"big".to_vec(), ValueEntry::Put(vec![b'z'; small_bytes * 2]))];
    let mut big_buf = Vec::new();
    SstBlock::encode_into(&big_entries, &mut big_buf);
    let big = SstBlock::decode(&big_buf).unwrap();
    let big_bytes = big.estimated_bytes();
    assert!(big_bytes > small_bytes * 2);

    let mut cache = BlockCache::with_byte_limit(small_bytes * 2);
    cache.insert((1, 0), dummy_block(10));
    cache.insert((1, 4096), dummy_block(11));
    assert_eq!(cache.len(), 2);

    cache.insert((2, 0), big);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.current_bytes(), big_bytes);
    assert_eq!(cache.evictions(), 2);
    assert!(cache.get_arc((2, 0)).is_some());
    assert_eq!(cache.hits(), 1);

    cache.insert((3, 0), small);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.current_bytes(), small_bytes);
    assert!(cache.current_bytes() <= cache.max_bytes());
    assert_eq!(cache.evictions(), 3);
    assert!(cache.peek((2, 0)).is_none());
    assert!(cache.get_arc((3, 0)).is_some());
}
