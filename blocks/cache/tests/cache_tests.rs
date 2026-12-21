use morze_cache::S3FifoCache;

#[test]
fn hot_entries_survive_cold_scan() {
    let cap = 32;
    let mut cache = S3FifoCache::new(cap);

    for id in 0..4u32 {
        cache.insert_evictable(id, id * 10, 1);
        assert_eq!(cache.get(&id), Some(&(id * 10)));
    }
    for id in 100..(100 + (10 * cap) as u32) {
        cache.insert_evictable(id, id, 1);
    }

    assert!(cache.len() <= cap);
    for id in 0..4u32 {
        assert!(cache.contains(&id), "hot entry {id} must survive cold scan");
    }
}

#[test]
fn ghost_readmission_promotes_to_main() {
    let cap = 20;
    let mut cache = S3FifoCache::new(cap);

    cache.insert_evictable(42u32, 420u32, 1);
    for id in 100..(100 + cap as u32 + 2) {
        cache.insert_evictable(id, id, 1);
    }
    assert!(!cache.contains(&42));

    cache.insert_evictable(42, 420, 1);
    assert!(cache.contains(&42));

    for id in 1000..(1000 + (10 * cap) as u32) {
        cache.insert_evictable(id, id, 1);
    }
    assert!(cache.contains(&42), "ghost-readmitted entry must survive cold scan");
}

#[test]
fn pinned_and_protected_entries_are_never_evicted() {
    let mut cache = S3FifoCache::new(4);
    let protected = 7u32;
    cache.insert_evictable_except(protected, 70u32, 1, |k, _| *k == protected);
    cache.insert_pinned(99u32, 990u32, 1);

    for id in 200..260u32 {
        cache.insert_evictable_except(id, id, 1, |k, _| *k == protected);
    }

    assert!(cache.contains(&protected));
    assert!(cache.is_pinned(&99));
    assert_eq!(cache.pinned_len(), 1);
    assert_eq!(cache.pinned_weight(), 1);
    assert!(cache.unpin_to_main(&99));
    assert!(!cache.is_pinned(&99));
    assert_eq!(cache.pinned_len(), 0);
}

#[test]
fn byte_weighted_eviction_and_rekey() {
    let mut cache = S3FifoCache::with_capacities(100, 16);
    cache.insert_evictable(1u64, "a", 40);
    cache.insert_evictable(2u64, "b", 40);
    assert_eq!(cache.evictable_weight(), 80);

    cache.rekey(&1, 10);
    assert!(!cache.contains(&1));
    assert_eq!(cache.peek(&10), Some(&"a"));
    assert_eq!(cache.evictable_weight(), 80);

    cache.insert_evictable(3u64, "c", 40);
    assert!(cache.evictable_weight() <= 100);
    assert_eq!(cache.evictable_len(), 2);
}

#[test]
fn deterministic_fuzz_preserves_counts_and_weights() {
    let mut rng = fastrand::Rng::with_seed(0xC4C4_E53F_1F00_0001);
    let mut cache = S3FifoCache::with_capacities(64, 64);

    for step in 0..5_000u32 {
        let key = rng.u32(0..128);
        match rng.u8(0..8) {
            0..=2 => {
                let w = rng.usize(1..=16);
                cache.insert_evictable_except(key, step, w, |k, _| *k == 0);
            }
            3 => {
                let w = rng.usize(1..=8);
                cache.insert_pinned(key, step, w);
            }
            4 => {
                let _ = cache.get(&key);
            }
            5 => {
                let _ = cache.pin(&key);
            }
            6 => {
                let _ = cache.unpin_to_main(&key);
            }
            _ => {
                let _ = cache.remove(&key);
            }
        }
        assert_eq!(cache.len(), cache.evictable_len() + cache.pinned_len());
        let mut iter_count = 0usize;
        let mut iter_pinned = 0usize;
        for (_, _, is_pinned) in cache.iter() {
            iter_count += 1;
            if is_pinned {
                iter_pinned += 1;
            }
        }
        assert_eq!(iter_count, cache.len());
        assert_eq!(iter_pinned, cache.pinned_len());
    }
}

#[test]
fn evictions_count_and_explicit_remove_is_excluded() {
    let mut cache = S3FifoCache::with_capacities(2, 4);
    cache.insert_evictable(1u32, 10u32, 1);
    cache.insert_evictable(2, 20, 1);
    assert_eq!(cache.evictions(), 0);

    // Explicit remove must not increment evictions.
    assert_eq!(cache.remove(&1), Some(10));
    assert_eq!(cache.evictions(), 0);

    // Rekey must not increment evictions even when replacing an occupant.
    cache.insert_evictable(3, 30, 1);
    cache.rekey(&3, 2);
    assert_eq!(cache.evictions(), 0);

    // Weight-driven eviction increments evictions.
    cache.insert_evictable(4, 40, 1);
    cache.insert_evictable(5, 50, 1);
    assert_eq!(cache.evictions(), 1);
}

#[test]
fn insert_without_evict_and_evict_one_unprotected() {
    let mut cache = S3FifoCache::with_capacities(10, 10);
    // Insert beyond max_weight without automatic eviction.
    cache.insert_without_evict(1u32, 1u32, 6);
    cache.insert_without_evict(2, 2, 6);
    assert_eq!(cache.evictable_len(), 2);
    assert_eq!(cache.evictable_weight(), 12);
    assert_eq!(cache.evictions(), 0);

    // Touch key 1 so it is promoted to main and key 2 is evicted first.
    assert_eq!(cache.get(&1), Some(&1));
    assert!(cache.evict_one_unprotected(1));
    assert_eq!(cache.evictions(), 1);
    assert_eq!(cache.len(), 1);
    assert!(cache.contains(&1));
    assert!(!cache.contains(&2));

    // Evict the remaining entry; next call returns false.
    assert!(cache.evict_one_unprotected(1));
    assert_eq!(cache.evictions(), 2);
    assert!(cache.is_empty());
    assert!(!cache.evict_one_unprotected(1));
    assert_eq!(cache.evictions(), 2);

    // Ghost readmission: key 2 was evicted from small, so re-inserting goes to main.
    cache.insert_without_evict(2, 20, 6);
    cache.insert_without_evict(3, 30, 6);
    assert!(cache.evict_one_unprotected(1));
    assert!(cache.contains(&2));
    assert!(!cache.contains(&3));
}
