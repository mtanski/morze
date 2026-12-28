//! Lightweight typed tokens, bearer leases, and drain-guarded pinned I/O resources.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::domains::{domain_of, tag, DOMAIN_NETWORK};

/// Low 48 bits available for per-domain token identifiers inside `user_data`.
pub const RING_TOKEN_ID_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

/// Lightweight typed wrapper for an `io_uring` `user_data` value composed of
/// a 16-bit domain tag and a 48-bit domain-local identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RingToken {
    domain: u16,
    id: u64,
}

impl RingToken {
    /// Construct a `RingToken`, masking `id` to the low 48 bits.
    #[inline]
    pub const fn new(domain: u16, id: u64) -> Self {
        Self {
            domain,
            id: id & RING_TOKEN_ID_MASK,
        }
    }

    /// Decode a raw `io_uring` `user_data` value.
    #[inline]
    pub fn from_user_data(user_data: u64) -> Self {
        Self {
            domain: domain_of(user_data),
            id: user_data & RING_TOKEN_ID_MASK,
        }
    }

    /// Encode into a raw `io_uring` `user_data` value.
    #[inline]
    pub const fn to_user_data(self) -> u64 {
        tag(self.domain) | (self.id & RING_TOKEN_ID_MASK)
    }

    /// The 16-bit domain tag.
    #[inline]
    pub const fn domain(self) -> u16 {
        self.domain
    }

    /// The 48-bit domain-local identifier.
    #[inline]
    pub const fn id(self) -> u64 {
        self.id
    }
}

/// Bit positions for `DOMAIN_NETWORK` token identifiers inside the 48-bit
/// payload of [`RingToken`].
const NET_RECV_BIT: u64 = 0x8000_0000;
const NET_CANCEL_BIT: u64 = 0x4000_0000;

/// Lease representing a `(bgid, bearer_id)` pair allocated from a shared
/// [`crate::Ring`], providing typed [`RingToken`] helpers instead of manual
/// bit-packing.
#[derive(Debug, PartialEq, Eq)]
pub struct BearerLease {
    bgid: u16,
    bearer_id: u16,
}

impl BearerLease {
    /// Wrap a `(bgid, bearer_id)` pair allocated from [`crate::Ring`].
    #[inline]
    pub const fn new(bgid: u16, bearer_id: u16) -> Self {
        Self { bgid, bearer_id }
    }

    /// Provided buffer group ID.
    #[inline]
    pub const fn bgid(&self) -> u16 {
        self.bgid
    }

    /// Bearer identifier embedded in bits `32..47` of `DOMAIN_NETWORK` tokens.
    #[inline]
    pub const fn bearer_id(&self) -> u16 {
        self.bearer_id
    }

    #[inline]
    const fn base_id(&self) -> u64 {
        (self.bearer_id as u64) << 32
    }

    /// Token for multishot receive completions.
    #[inline]
    pub const fn recv_token(&self) -> RingToken {
        RingToken::new(DOMAIN_NETWORK, self.base_id() | NET_RECV_BIT)
    }

    /// Token for RX async-cancel completions.
    #[inline]
    pub const fn rx_cancel_token(&self) -> RingToken {
        RingToken::new(DOMAIN_NETWORK, self.base_id() | NET_CANCEL_BIT)
    }

    /// Token for TX async-cancel completions.
    #[inline]
    pub const fn tx_cancel_token(&self) -> RingToken {
        RingToken::new(DOMAIN_NETWORK, self.base_id() | NET_CANCEL_BIT | 1)
    }

    /// Token for a TX slot completion.
    #[inline]
    pub const fn tx_token(&self, slot: u16) -> RingToken {
        RingToken::new(DOMAIN_NETWORK, self.base_id() | (slot as u64))
    }
}

/// Global counter of pinned I/O resources dropped without a [`DrainProof`] and
/// therefore intentionally quarantined (leaked) instead of freed while the
/// kernel could still reference them.
static QUARANTINED_RESOURCES: AtomicUsize = AtomicUsize::new(0);

/// Number of [`PinnedIoResource`] values quarantined (leaked) in this process
/// because they were dropped without a [`DrainProof`].
#[inline]
pub fn quarantined_resource_count() -> usize {
    QUARANTINED_RESOURCES.load(Ordering::Relaxed)
}

/// Token witnessing that all in-flight kernel I/O referencing a
/// [`PinnedIoResource`] has been cancelled/drained and reaped.
pub struct DrainProof {
    _private: (),
}

impl DrainProof {
    /// Construct a `DrainProof` when an in-flight counter has reached zero.
    ///
    /// Returns `None` if `in_flight != 0`.
    #[inline]
    pub fn from_completed_drain(in_flight: usize) -> Option<Self> {
        if in_flight == 0 {
            Some(Self { _private: () })
        } else {
            None
        }
    }

    /// Assert that the caller has cancelled and reaped every kernel SQE
    /// referencing the resource.
    ///
    /// # Safety
    ///
    /// The caller must guarantee no live kernel operation can still read or
    /// write the resource's memory or file descriptor.
    #[inline]
    pub unsafe fn assume_drained() -> Self {
        Self { _private: () }
    }
}

/// RAII wrapper for registered arenas, DMA buffers, or file descriptors that
/// the kernel may still reference while an `io_uring` SQE is in flight.
///
/// Calling [`PinnedIoResource::release`] with a [`DrainProof`] drops/returns
/// `T` cleanly. If dropped *without* calling `release`, the inner value is
/// intentionally leaked (quarantined) and [`quarantined_resource_count`] is
/// incremented rather than risking a use-after-free by the kernel.
pub struct PinnedIoResource<T> {
    inner: Option<T>,
}

impl<T> PinnedIoResource<T> {
    /// Wrap a pinned resource that requires a [`DrainProof`] to be freed.
    #[inline]
    pub const fn new(inner: T) -> Self {
        Self { inner: Some(inner) }
    }

    /// Shared reference to the live resource.
    #[inline]
    pub fn as_ref(&self) -> &T {
        self.inner
            .as_ref()
            .expect("PinnedIoResource accessed after release")
    }

    /// Mutable reference to the live resource.
    #[inline]
    pub fn as_mut(&mut self) -> &mut T {
        self.inner
            .as_mut()
            .expect("PinnedIoResource accessed after release")
    }

    /// Cleanly unwrap and release the resource using proof that all kernel
    /// I/O referencing it has drained.
    #[inline]
    pub fn release(mut self, _proof: DrainProof) -> T {
        self.inner
            .take()
            .expect("PinnedIoResource released more than once")
    }
}

impl<T> Drop for PinnedIoResource<T> {
    fn drop(&mut self) {
        if let Some(val) = self.inner.take() {
            QUARANTINED_RESOURCES.fetch_add(1, Ordering::Relaxed);
            std::mem::forget(val);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    #[test]
    fn ring_token_round_trip_masks_id() {
        let tok = RingToken::new(DOMAIN_NETWORK, 0xFFFF_1234_5678_9ABC);
        assert_eq!(tok.domain(), DOMAIN_NETWORK);
        assert_eq!(tok.id(), 0x0000_1234_5678_9ABC);
        let decoded = RingToken::from_user_data(tok.to_user_data());
        assert_eq!(decoded, tok);
    }

    #[test]
    fn bearer_lease_produces_distinct_domain_network_tokens() {
        let lease = BearerLease::new(2, 7);
        assert_eq!(lease.bgid(), 2);
        assert_eq!(lease.bearer_id(), 7);
        let rx = lease.recv_token();
        let rc = lease.rx_cancel_token();
        let tc = lease.tx_cancel_token();
        let tx = lease.tx_token(5);
        assert_eq!(rx.domain(), DOMAIN_NETWORK);
        assert_eq!(rc.domain(), DOMAIN_NETWORK);
        assert_eq!(tc.domain(), DOMAIN_NETWORK);
        assert_eq!(tx.domain(), DOMAIN_NETWORK);
        assert_ne!(rx.to_user_data(), rc.to_user_data());
        assert_ne!(rc.to_user_data(), tc.to_user_data());
        assert_ne!(rx.to_user_data(), tx.to_user_data());
        assert_ne!(tx.to_user_data(), tc.to_user_data());
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn pinned_io_resource_releases_cleanly_with_proof() {
        assert!(DrainProof::from_completed_drain(1).is_none());
        let proof = DrainProof::from_completed_drain(0).expect("drained");
        let dropped = Arc::new(AtomicBool::new(false));
        let res = PinnedIoResource::new(DropFlag(Arc::clone(&dropped)));
        let before = quarantined_resource_count();
        let inner = res.release(proof);
        drop(inner);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(quarantined_resource_count(), before);
    }

    #[test]
    fn pinned_io_resource_quarantines_when_dropped_without_proof() {
        let dropped = Arc::new(AtomicBool::new(false));
        let before = quarantined_resource_count();
        {
            let _res = PinnedIoResource::new(DropFlag(Arc::clone(&dropped)));
            // Dropped without calling `release(DrainProof)`.
        }
        assert!(
            !dropped.load(Ordering::SeqCst),
            "unproven drop must quarantine instead of freeing"
        );
        assert_eq!(quarantined_resource_count(), before + 1);
    }
}
