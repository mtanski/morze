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

/// One bulk slot holds one bulk fragment: HEADROOM + FRAME_BYTES_BLK
/// + the reply header, rounded up to 64 KiB.
///
/// TODO(R1 follow-up): the slot is sized for the 63 KiB LOOPBACK
/// frame, not for a session's negotiated frame size (a smaller-MTU
/// session sends smaller frames and underuses the slot; a future
/// frame cap above 63 KiB would not fit at all). Resizing slots to
/// the negotiated frame size is the follow-up step -- until then
/// every session shares this slot geometry and `Session::frame_bytes`
/// is bounded by FRAME_BYTES_MAX so a full frame always fits a slot.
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
    free_bulk: Vec<u32>,
    free_small: Vec<u32>,
    free_header: Vec<u32>,
    slots: Vec<Slot>,
    in_use_bytes: usize,
    high_water: usize,
    reserved_bytes: usize,
}

impl FramePool {
    /// An empty pool with a byte budget. No slot exists (and no
    /// bytes are reserved) until it is first acquired.
    pub fn new(pool_bytes: usize) -> Self {
        Self {
            pool_bytes,
            free_bulk: Vec::new(),
            free_small: Vec::new(),
            free_header: Vec::new(),
            slots: Vec::new(),
            in_use_bytes: 0,
            high_water: 0,
            reserved_bytes: 0,
        }
    }

    /// Take one slot of `class`, within the pool's byte budget:
    /// `None` when the budget cannot fund another slot. The first
    /// use of a slot allocates its storage.
    pub fn acquire(&mut self, class: SlotClass) -> Option<FrameHandle> {
        let bytes = class.slot_bytes();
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
        self.in_use_bytes -= slot.class.slot_bytes();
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
        class.slot_bytes() - HEADROOM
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
}
