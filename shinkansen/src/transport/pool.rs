//! The frame pool (design.md, N16): fixed-size
//! slots so a frame is copied once. A slot is one contiguous buffer
//! with `HEADROOM` bytes in front of the payload: the datagram
//! header, the frame header and the reply header are stamped into
//! that headroom before the send, so sending a frame is one `send`
//! of the whole buffer -- no header prepend, no second copy.
//!
//! A slot's storage is allocated the first time that slot is
//! acquired, so a pool sized to the default `pool_bytes` budget
//! (1 GiB) holds nothing until the engine actually uses it.
//!
//! The streaming outbox holds the sent fragments' datagrams in pooled
//! slots (design.md, N16): a retransmit re-stamps the slot in place
//! instead of copying, and an ack returns the slot to the pool.

/// Bytes reserved in front of a slot's payload for both network
/// headers (AF_XDP L2+L3+L4: 42 B IPv4 / 62 B IPv6) and shinkansen
/// headers (datagram 36 + frame 17 + reply 11 = 64 B), totaling
/// 126 B on IPv6 rounded up to 8-byte alignment (128 B). This lets
/// AF_XDP stamp L2/L3/L4 directly ahead of shinkansen headers with
/// zero TX copy.
pub const HEADROOM: usize = 128;

/// Maximum bulk slot size (loopback): HEADROOM + FRAME_BYTES_BLK
/// + the reply header, rounded up to 64 KiB. Smaller-MTU bearers
/// size their pool's bulk slots down via
/// `FramePool::with_bulk_slot_bytes`.
pub const SLOT_BYTES_BLK: usize = 64 * 1024;

/// One small slot holds one small (latency) frame: HEADROOM (128) +
/// FRAME_BYTES_LAT (4096) + the reply header (19), rounded up to
/// 64-byte alignment.
pub const SLOT_BYTES_LAT: usize = 4288;

/// One header slot holds a queued gather piece's headers only:
/// HEADROOM (128) + datagram header (36) + DATA frame header (17) +
/// reply header (19) = 200 bytes, rounded up to 256 bytes so queued
/// gather pieces never tie up 64 KiB bulk slots (REVIEW.md R26).
pub const SLOT_BYTES_HDR: usize = 256;

/// Which kind of slot a frame needs: `Bulk` for streaming reply
/// fragments (the blk class), `Small` for requests, small replies
/// and control (the lat class), `Header` for queued gather pieces
/// whose body stays in shared `Bytes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotClass {
    Bulk,
    Small,
    Header,
}

impl SlotClass {
    /// The slot size for this class.
    pub fn slot_bytes(self) -> usize {
        match self {
            SlotClass::Bulk => SLOT_BYTES_BLK,
            SlotClass::Small => SLOT_BYTES_LAT,
            SlotClass::Header => SLOT_BYTES_HDR,
        }
    }
}

/// A borrow-checked reference to one pooled slot. The generation
/// goes stale when the slot is released, so a use after release
/// resolves to `None` instead of another frame's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHandle {
    slot: u32,
    generation: u64,
}

struct Slot {
    /// `None` until the slot is first acquired: storage commits on
    /// first use, not at pool creation.
    storage: Option<Box<[u8]>>,
    generation: u64,
    class: SlotClass,
    in_use: bool,
}

/// A pool of fixed-size frame slots under one byte budget. Acquire
/// gives a handle, the caller writes the payload at `HEADROOM`, the
/// sender stamps the headers in front of it and sends the whole
/// buffer; release returns the slot for reuse.
pub struct FramePool {
    pool_bytes: usize,
    bulk_slot_bytes: usize,
    free_bulk: Vec<u32>,
    free_small: Vec<u32>,
    free_header: Vec<u32>,
    slots: Vec<Slot>,
    in_use_bytes: usize,
    high_water: usize,
    reserved_bytes: usize,
}

impl FramePool {
    /// An empty pool with a byte budget and the maximum (64 KiB) bulk
    /// slot size. No slot exists (and no bytes are reserved) until it
    /// is first acquired.
    pub fn new(pool_bytes: usize) -> Self {
        Self::with_bulk_slot_bytes(pool_bytes, SLOT_BYTES_BLK)
    }

    /// An empty pool with a byte budget and a custom bulk slot size.
    /// `bulk_slot_bytes` is clamped to `[SLOT_BYTES_LAT, SLOT_BYTES_BLK]`
    /// and rounded up to 64-byte alignment so smaller-MTU links do not
    /// waste 64 KiB per bulk slot.
    pub fn with_bulk_slot_bytes(pool_bytes: usize, bulk_slot_bytes: usize) -> Self {
        let bulk_slot_bytes = bulk_slot_bytes
            .clamp(SLOT_BYTES_LAT, SLOT_BYTES_BLK)
            .next_multiple_of(64)
            .clamp(SLOT_BYTES_LAT, SLOT_BYTES_BLK);
        Self {
            pool_bytes,
            bulk_slot_bytes,
            free_bulk: Vec::new(),
            free_small: Vec::new(),
            free_header: Vec::new(),
            slots: Vec::new(),
            in_use_bytes: 0,
            high_water: 0,
            reserved_bytes: 0,
        }
    }

    /// The bulk slot size used by this pool.
    pub fn bulk_slot_bytes(&self) -> usize {
        self.bulk_slot_bytes
    }

    #[inline]
    fn slot_bytes(&self, class: SlotClass) -> usize {
        match class {
            SlotClass::Bulk => self.bulk_slot_bytes,
            SlotClass::Small => SLOT_BYTES_LAT,
            SlotClass::Header => SLOT_BYTES_HDR,
        }
    }

    /// Take one slot of `class`, within the pool's byte budget:
    /// `None` when the budget cannot fund another slot. The first
    /// use of a slot allocates its storage.
    pub fn acquire(&mut self, class: SlotClass) -> Option<FrameHandle> {
        let bytes = self.slot_bytes(class);
        if self.in_use_bytes + bytes > self.pool_bytes {
            return None;
        }
        let index = match class {
            SlotClass::Bulk => self.free_bulk.pop(),
            SlotClass::Small => self.free_small.pop(),
            SlotClass::Header => self.free_header.pop(),
        }
        .unwrap_or_else(|| {
            self.slots.push(Slot {
                storage: None,
                generation: 0,
                class,
                in_use: false,
            });
            (self.slots.len() - 1) as u32
        });
        if self.slots[index as usize].storage.is_none() {
            self.slots[index as usize].storage = Some(vec![0u8; bytes].into_boxed_slice());
            self.reserved_bytes += bytes;
        }
        self.slots[index as usize].in_use = true;
        let generation = self.slots[index as usize].generation;
        self.in_use_bytes += bytes;
        self.high_water = self.high_water.max(self.in_use_bytes);
        Some(FrameHandle {
            slot: index,
            generation,
        })
    }

    /// Return a slot. A stale or unknown handle (already released,
    /// or recycled since) does nothing.
    pub fn release(&mut self, h: FrameHandle) {
        let Some(slot) = self.slots.get_mut(h.slot as usize) else {
            return;
        };
        if !slot.in_use || slot.generation != h.generation {
            return;
        }
        slot.in_use = false;
        slot.generation += 1;
        let bytes = match slot.class {
            SlotClass::Bulk => self.bulk_slot_bytes,
            SlotClass::Small => SLOT_BYTES_LAT,
            SlotClass::Header => SLOT_BYTES_HDR,
        };
        self.in_use_bytes -= bytes;
        match slot.class {
            SlotClass::Bulk => self.free_bulk.push(h.slot),
            SlotClass::Small => self.free_small.push(h.slot),
            SlotClass::Header => self.free_header.push(h.slot),
        }
    }

    /// The slot's WHOLE buffer (`HEADROOM` + payload): the first
    /// `HEADROOM` bytes are the header area -- the datagram header,
    /// the frame header and the reply header are stamped there by
    /// the sender -- and the payload starts at `HEADROOM`. `None`
    /// for a stale or unknown handle.
    pub fn get(&self, h: FrameHandle) -> Option<&[u8]> {
        let slot = self.slots.get(h.slot as usize)?;
        if !slot.in_use || slot.generation != h.generation {
            return None;
        }
        slot.storage.as_deref()
    }

    /// The mutable form of `get`, same validity rule.
    pub fn get_mut(&mut self, h: FrameHandle) -> Option<&mut [u8]> {
        let slot = self.slots.get_mut(h.slot as usize)?;
        if !slot.in_use || slot.generation != h.generation {
            return None;
        }
        slot.storage.as_deref_mut()
    }

    /// The payload bytes a slot of a class offers: the slot size
    /// minus the header headroom.
    pub fn payload_capacity(&self, class: SlotClass) -> usize {
        self.slot_bytes(class) - HEADROOM
    }

    /// Bytes of slots currently in use.
    pub fn in_use_bytes(&self) -> usize {
        self.in_use_bytes
    }

    /// The largest `in_use_bytes` ever reached.
    pub fn high_water(&self) -> usize {
        self.high_water
    }

    /// Bytes actually committed as slot storage (a slot commits on
    /// first use, so this stays 0 until the pool is used).
    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{FRAME_BYTES_BLK, FRAME_BYTES_LAT};
    use crate::rpc::codec::encode_frame;
    use crate::rpc::frame::Frame;
    use crate::rpc::header::HEADER_LEN;

    #[test]
    fn headroom_covers_the_headers() {
        // Measure the DATA frame header instead of trusting the 17:
        // an empty payload makes the encoded body exactly the frame
        // header.
        let frame_header_len = encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 0,
                offset: 0,
                size: 0,
                flags: 0,
            },
            &[],
            &mut Vec::new(),
        );
        assert_eq!(frame_header_len, 17, "the DATA frame header changed size");
        // The reply header is 19 (status + code + request id).
        assert!(
            HEADROOM >= HEADER_LEN + frame_header_len + 19,
            "HEADROOM {HEADROOM} must hold the datagram, frame and reply headers"
        );
    }

    #[test]
    fn a_bulk_slot_holds_a_whole_fragment() {
        // Runtime (not const) bindings so clippy does not see the
        // assertions as constant-valued: the point is that the suite
        // fails if a constant drifts from its doc.
        let slot_blk = SLOT_BYTES_BLK;
        let slot_lat = SLOT_BYTES_LAT;
        let headroom = HEADROOM;
        assert!(
            slot_blk - headroom >= FRAME_BYTES_BLK + 19,
            "a bulk slot must hold a frame header's payload plus the reply header"
        );
        assert!(
            slot_lat - headroom >= FRAME_BYTES_LAT + 19,
            "a small slot must hold a small frame's payload plus the reply header"
        );
        let slot_hdr = SLOT_BYTES_HDR;
        assert!(
            slot_hdr - headroom >= HEADER_LEN + 17 + 19,
            "a header slot must hold the datagram, frame and reply headers"
        );
    }

    #[test]
    fn a_tiny_pool_exhausts_and_recovers() {
        let mut pool = FramePool::new(2 * SLOT_BYTES_BLK);
        let a = pool.acquire(SlotClass::Bulk).expect("first bulk slot");
        assert_eq!(pool.in_use_bytes(), SLOT_BYTES_BLK);
        assert_eq!(pool.high_water(), SLOT_BYTES_BLK);
        let b = pool.acquire(SlotClass::Bulk).expect("second bulk slot");
        assert_eq!(pool.in_use_bytes(), 2 * SLOT_BYTES_BLK);
        assert_eq!(pool.high_water(), 2 * SLOT_BYTES_BLK);
        assert!(pool.acquire(SlotClass::Bulk).is_none(), "budget exhausted");
        assert_eq!(pool.high_water(), 2 * SLOT_BYTES_BLK);
        pool.release(a);
        assert_eq!(pool.in_use_bytes(), SLOT_BYTES_BLK);
        assert_eq!(pool.high_water(), 2 * SLOT_BYTES_BLK);
        let c = pool.acquire(SlotClass::Bulk).expect("recovered slot");
        assert_eq!(pool.in_use_bytes(), 2 * SLOT_BYTES_BLK);
        assert_eq!(pool.high_water(), 2 * SLOT_BYTES_BLK);
        let _ = (b, c);
    }

    #[test]
    fn a_stale_handle_is_none() {
        let mut pool = FramePool::new(SLOT_BYTES_BLK);
        let h = pool.acquire(SlotClass::Bulk).expect("slot");
        pool.release(h);
        assert!(pool.get(h).is_none(), "a released handle reads nothing");
        assert!(pool.get_mut(h).is_none(), "a released handle writes nothing");
        let h2 = pool.acquire(SlotClass::Bulk).expect("recycled slot");
        assert_ne!(
            h2.generation, h.generation,
            "a recycled slot must carry a fresh generation"
        );
    }

    #[test]
    fn storage_is_allocated_on_first_use() {
        let mut pool = FramePool::new(1 << 30);
        assert_eq!(pool.reserved_bytes(), 0, "an unused pool holds nothing");
        let h = pool.acquire(SlotClass::Bulk).expect("slot");
        assert_eq!(pool.reserved_bytes(), SLOT_BYTES_BLK);
        pool.release(h);
        assert_eq!(
            pool.reserved_bytes(),
            SLOT_BYTES_BLK,
            "a release keeps the committed storage for reuse"
        );
    }

    #[test]
    fn small_and_bulk_slots_are_accounted_together() {
        let mut pool = FramePool::new(SLOT_BYTES_BLK + SLOT_BYTES_LAT);
        let b = pool.acquire(SlotClass::Bulk).expect("bulk slot");
        let s = pool.acquire(SlotClass::Small).expect("small slot");
        assert_eq!(pool.in_use_bytes(), SLOT_BYTES_BLK + SLOT_BYTES_LAT);
        assert!(pool.acquire(SlotClass::Bulk).is_none(), "budget spent");
        assert!(pool.acquire(SlotClass::Small).is_none(), "budget spent");
        pool.release(s);
        assert!(
            pool.acquire(SlotClass::Small).is_some(),
            "the freed small slot's bytes fund one small acquire"
        );
        assert!(
            pool.acquire(SlotClass::Bulk).is_none(),
            "a small slot's bytes do not fund a bulk slot"
        );
        let _ = b;
    }

    #[test]
    fn custom_bulk_slot_sizes_round_and_clamp() {
        // 1500 B Ethernet link: HEADROOM + 1500 clamps up to SLOT_BYTES_LAT.
        let p_1500 = FramePool::with_bulk_slot_bytes(1 << 20, HEADROOM + 1500);
        assert_eq!(p_1500.bulk_slot_bytes(), SLOT_BYTES_LAT);
        assert_eq!(
            p_1500.payload_capacity(SlotClass::Bulk),
            SLOT_BYTES_LAT - HEADROOM
        );

        // 9000 B jumbo frame link: HEADROOM + 9000 rounds up to 64-byte alignment.
        let expected_9000 = (HEADROOM + 9000).next_multiple_of(64);
        assert_eq!(expected_9000, 9152);
        let p_9000 = FramePool::with_bulk_slot_bytes(1 << 20, HEADROOM + 9000);
        assert_eq!(p_9000.bulk_slot_bytes(), expected_9000);
        assert_eq!(
            p_9000.payload_capacity(SlotClass::Bulk),
            expected_9000 - HEADROOM
        );

        // 64 KiB loopback (and larger values) clamp to SLOT_BYTES_BLK.
        let p_64k = FramePool::with_bulk_slot_bytes(1 << 20, SLOT_BYTES_BLK);
        assert_eq!(p_64k.bulk_slot_bytes(), SLOT_BYTES_BLK);
        let p_over = FramePool::with_bulk_slot_bytes(1 << 20, usize::MAX);
        assert_eq!(p_over.bulk_slot_bytes(), SLOT_BYTES_BLK);
        let p_under = FramePool::with_bulk_slot_bytes(1 << 20, 0);
        assert_eq!(p_under.bulk_slot_bytes(), SLOT_BYTES_LAT);
    }

    #[test]
    fn custom_bulk_slot_size_enforces_budget_and_storage() {
        // Verify 9000 B bulk slot accounting (exact storage, budget, release).
        let slot_9000 = (HEADROOM + 9000).next_multiple_of(64);
        let mut pool = FramePool::with_bulk_slot_bytes(2 * slot_9000, HEADROOM + 9000);
        assert_eq!(pool.bulk_slot_bytes(), slot_9000);

        let a = pool.acquire(SlotClass::Bulk).expect("first 9000B bulk slot");
        assert_eq!(pool.get(a).unwrap().len(), slot_9000);
        assert_eq!(pool.in_use_bytes(), slot_9000);
        assert_eq!(pool.reserved_bytes(), slot_9000);

        let b = pool.acquire(SlotClass::Bulk).expect("second 9000B bulk slot");
        assert_eq!(pool.in_use_bytes(), 2 * slot_9000);
        assert_eq!(pool.reserved_bytes(), 2 * slot_9000);
        assert!(pool.acquire(SlotClass::Bulk).is_none(), "budget exhausted");

        pool.release(a);
        assert_eq!(pool.in_use_bytes(), slot_9000);
        assert_eq!(pool.high_water(), 2 * slot_9000);
        let c = pool.acquire(SlotClass::Bulk).expect("recycled 9000B slot");
        assert_eq!(pool.in_use_bytes(), 2 * slot_9000);
        assert_eq!(pool.reserved_bytes(), 2 * slot_9000);
        let _ = (b, c);

        // Verify 1500 B bulk slot clamps to SLOT_BYTES_LAT and enforces budget.
        let mut pool_1500 = FramePool::with_bulk_slot_bytes(2 * SLOT_BYTES_LAT, HEADROOM + 1500);
        let x = pool_1500.acquire(SlotClass::Bulk).expect("first 1500B slot");
        assert_eq!(pool_1500.get(x).unwrap().len(), SLOT_BYTES_LAT);
        let y = pool_1500.acquire(SlotClass::Bulk).expect("second 1500B slot");
        assert_eq!(pool_1500.in_use_bytes(), 2 * SLOT_BYTES_LAT);
        assert!(pool_1500.acquire(SlotClass::Bulk).is_none(), "budget exhausted");
        pool_1500.release(x);
        pool_1500.release(y);
        assert_eq!(pool_1500.in_use_bytes(), 0);
    }
}
