//! Lock-free SPSC ring of buffer descriptors (u64 handles).
//!
//! Rings carry buffer descriptors, never buffers: the data already lives
//! in registered pools. Backed by [`rtrb::RingBuffer`]; the SPSC
//! invariant (single producer, single consumer) makes sharing `&SpscRing`
//! across the producer and consumer threads safe.

use std::cell::UnsafeCell;

use rtrb::{Consumer, Producer, RingBuffer};

pub struct SpscRing {
    producer: UnsafeCell<Producer<u64>>,
    consumer: UnsafeCell<Consumer<u64>>,
    capacity: usize,
}

impl SpscRing {
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.next_power_of_two();
        let (producer, consumer) = RingBuffer::new(cap);
        Self {
            producer: UnsafeCell::new(producer),
            consumer: UnsafeCell::new(consumer),
            capacity: cap,
        }
    }

    /// Number of queued descriptors. Call from the consumer side.
    pub fn len(&self) -> usize {
        // SAFETY: SPSC invariant guarantees only the consumer accesses `consumer`.
        unsafe { (*self.consumer.get()).slots() }
    }

    /// Returns true when the ring is empty. Call from the consumer side.
    pub fn is_empty(&self) -> bool {
        // SAFETY: SPSC invariant guarantees only the consumer accesses `consumer`.
        unsafe { (*self.consumer.get()).is_empty() }
    }

    /// Push one descriptor; returns false when the ring is full.
    pub fn push(&self, value: u64) -> bool {
        // SAFETY: SPSC invariant guarantees only the producer accesses `producer`.
        unsafe { (*self.producer.get()).push(value).is_ok() }
    }

    /// Pop one descriptor; returns None when the ring is empty.
    pub fn pop(&self) -> Option<u64> {
        // SAFETY: SPSC invariant guarantees only the consumer accesses `consumer`.
        unsafe { (*self.consumer.get()).pop().ok() }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

// SAFETY: The SPSC invariant ensures at most one producer thread calls `push`
// and at most one consumer thread calls `pop`/`len`/`is_empty` concurrently.
unsafe impl Sync for SpscRing {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_pop() {
        let ring = SpscRing::with_capacity(16);
        for i in 0..16u64 {
            assert!(ring.push(i));
        }
        assert!(!ring.push(100));
        for i in 0..16u64 {
            assert_eq!(ring.pop(), Some(i));
        }
        assert_eq!(ring.pop(), None);
    }

    #[test]
    fn wraps() {
        let ring = SpscRing::with_capacity(4);
        for _ in 0..3u8 {
            for i in 0..4u64 {
                assert!(ring.push(i));
            }
            for i in 0..4u64 {
                assert_eq!(ring.pop(), Some(i));
            }
        }
        assert!(ring.is_empty());
    }

    #[test]
    fn push_twice_wraps() {
        let ring = SpscRing::with_capacity(4);
        for cycle in 0..100u8 {
            assert!(ring.push(cycle as u64));
            assert_eq!(ring.pop(), Some(cycle as u64));
        }
    }
}
