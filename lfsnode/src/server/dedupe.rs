//! Bounded per-lane FIFO idempotency cache for mutating metadata RPCs.

use std::collections::{HashMap, HashSet, VecDeque};

use shinkansen::rpc::dispatch::{Reply, CODE_OVERLOADED};

use crate::shard_table::FsShardId;
use crate::wire::{CODE_FS_ERR, CODE_NOT_OWNER};

/// Key identifying a client mutation request scoped by shard and client ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DedupeKey {
    pub shard_id: FsShardId,
    pub client_id: u128,
    pub request_id: u64,
}

impl DedupeKey {
    /// Construct a key using `client_id` when non-zero, falling back to
    /// `peer_key` otherwise so distinct clients never collide.
    #[inline]
    pub fn from_request(
        shard_id: FsShardId,
        client_id: u128,
        peer_key: u64,
        request_id: u64,
    ) -> Self {
        let effective_client = if client_id != 0 {
            client_id
        } else {
            peer_key as u128
        };
        Self {
            shard_id,
            client_id: effective_client,
            request_id,
        }
    }
}

/// Returns `true` for transient replies that must never be cached so clients
/// always retry or redirect properly.
#[inline]
pub fn is_transient_reply(reply: &Reply) -> bool {
    matches!(
        reply,
        Reply::Err {
            code: CODE_NOT_OWNER | CODE_OVERLOADED | CODE_FS_ERR,
            ..
        }
    )
}

/// Bounded per-lane FIFO idempotency cache keyed by `(shard_id, client_id, request_id)`.
///
/// Requests with `request_id == 0` are never cached or tracked as in-flight.
/// Concurrent retries of an in-flight key are rejected with `CODE_OVERLOADED`.
pub struct DedupeCache {
    map: HashMap<DedupeKey, Reply>,
    order: VecDeque<DedupeKey>,
    inflight: HashSet<DedupeKey>,
    cap: usize,
}

impl DedupeCache {
    pub fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            inflight: HashSet::new(),
            cap: cap.max(1),
        }
    }

    #[inline]
    pub fn get(&self, key: DedupeKey) -> Option<Reply> {
        if key.request_id == 0 {
            return None;
        }
        self.map.get(&key).cloned()
    }

    #[inline]
    pub fn is_inflight(&self, key: DedupeKey) -> bool {
        key.request_id != 0 && self.inflight.contains(&key)
    }

    #[inline]
    pub fn insert_inflight(&mut self, key: DedupeKey) {
        if key.request_id != 0 {
            self.inflight.insert(key);
        }
    }

    #[inline]
    pub fn remove_inflight(&mut self, key: DedupeKey) {
        if key.request_id != 0 {
            self.inflight.remove(&key);
        }
    }

    pub fn insert(&mut self, key: DedupeKey, reply: Reply) {
        if key.request_id == 0 || is_transient_reply(&reply) {
            return;
        }
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.map.entry(key) {
            e.insert(reply);
            return;
        }
        while self.order.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
        self.order.push_back(key);
        self.map.insert(key, reply);
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedupe_scopes_by_client_and_fallback_peer() {
        let mut cache = DedupeCache::new(16);
        let k1 = DedupeKey::from_request(1, 0xAAAA, 11, 7);
        let k2 = DedupeKey::from_request(1, 0xBBBB, 11, 7);
        let k3 = DedupeKey::from_request(1, 0, 22, 7);
        let k4 = DedupeKey::from_request(1, 0, 33, 7);

        cache.insert(k1, Reply::ok(vec![1]));
        cache.insert(k2, Reply::ok(vec![2]));
        cache.insert(k3, Reply::ok(vec![3]));
        cache.insert(k4, Reply::ok(vec![4]));

        assert_eq!(cache.get(k1), Some(Reply::ok(vec![1])));
        assert_eq!(cache.get(k2), Some(Reply::ok(vec![2])));
        assert_eq!(cache.get(k3), Some(Reply::ok(vec![3])));
        assert_eq!(cache.get(k4), Some(Reply::ok(vec![4])));
    }

    #[test]
    fn dedupe_skips_zero_and_transient_and_evicts_fifo() {
        let mut cache = DedupeCache::new(2);
        let zero = DedupeKey::from_request(1, 10, 1, 0);
        cache.insert(zero, Reply::ok(vec![9]));
        assert!(cache.get(zero).is_none());

        let k1 = DedupeKey::from_request(1, 10, 1, 1);
        cache.insert(k1, Reply::err(CODE_NOT_OWNER, "moved"));
        cache.insert(k1, Reply::err(CODE_OVERLOADED, "busy"));
        cache.insert(k1, Reply::err(CODE_FS_ERR, "io"));
        assert!(cache.is_empty());

        let k2 = DedupeKey::from_request(1, 10, 1, 2);
        let k3 = DedupeKey::from_request(1, 10, 1, 3);
        cache.insert(k1, Reply::ok(vec![1]));
        cache.insert(k2, Reply::ok(vec![2]));
        cache.insert(k3, Reply::ok(vec![3]));
        assert_eq!(cache.len(), 2);
        assert!(cache.get(k1).is_none());
        assert_eq!(cache.get(k2), Some(Reply::ok(vec![2])));
        assert_eq!(cache.get(k3), Some(Reply::ok(vec![3])));
    }
}
