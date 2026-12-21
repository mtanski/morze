//! The link parameters: one object owning the negotiated frame
//! arithmetic (REVIEW.md R22 steps 8-9; REVIEW.md R1 decision D1 --
//! a frame never exceeds the path MTU).
//!
//! Before this type the formulas were written out at every use: the
//! frame size from the MTU, the unit size from the frame, the bitmap
//! bit from the offset and the frame, the request fragment cut, the
//! single-reply maximum, the grant-unit conversion. Now every one of
//! them is a method here, and the session and the per-peer views
//! (`for_peer`) are values of this type.
//!
//! Three layers of one shape: the path frame size derives from the
//! path MTU alone (`from_mtu`); the negotiated frame size replaces it
//! once HELLO/HELLO_ACK lands (`negotiated`); the per-peer view
//! overrides the frame size with what one server peer negotiated
//! (`for_peer`). The object never reads the bearer: the packet cap
//! (`Bearer::max_packet`) comes in as an argument to the two methods
//! that need it.

use crate::config::{FRAME_BYTES_MAX, GRANT_MIN_UNITS, REPAIR_STEP_BYTES, UNIT_BYTES};
use crate::rpc::header::HEADER_LEN;
use crate::rpc::request::REQUEST_HEADER_LEN;

use super::wire::REPLY_HEADER_LEN;

/// The frame arithmetic of one link view (REVIEW.md R22 step 8;
/// decision D1). `path_mtu` is the assumed path MTU (IPv4, bytes);
/// `frame_bytes` is the frame payload cap in force (bytes after the
/// 36-byte datagram header and the 17-byte DATA header, the reply
/// header included); `negotiated` records whether that frame size
/// was set by the handshake (`negotiated`) as opposed to derived
/// from the MTU (`from_mtu`) -- `Session::negotiated_frame_bytes`
/// reads it, nothing else does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LinkParams {
    path_mtu: u32,
    frame_bytes: usize,
    negotiated: bool,
}

impl LinkParams {
    /// The pre-handshake view: the frame size derived from the path
    /// MTU (REVIEW.md R1, decision D1): MTU less 28 bytes of IP+UDP
    /// headers and 64 bytes of datagram+DATA+reply headers at the
    /// worst shape, capped by the wire constant `FRAME_BYTES_MAX`.
    /// Same MTU range `Session::set_path_mtu` enforces: a bad MTU is
    /// a programmer error, not a runtime event.
    pub(super) fn from_mtu(path_mtu: u32) -> Self {
        assert!(
            (1280..=65536).contains(&path_mtu),
            "path MTU {path_mtu} outside the valid range 1280..=65536"
        );
        Self {
            path_mtu,
            frame_bytes: (path_mtu as usize)
                .saturating_sub(28 + 64)
                .min(FRAME_BYTES_MAX),
            negotiated: false,
        }
    }

    /// The post-handshake view: the frame size the HELLO/HELLO_ACK
    /// negotiated (the min of the two offers, REVIEW.md R1 step 2),
    /// replacing the path-derived value on the same MTU. The frame
    /// range is the codec's `FRAME_SIZE_MIN..=FRAME_SIZE_MAX`; the
    /// negotiation paths validate before they call.
    pub(super) fn negotiated(path_mtu: u32, frame_bytes: usize) -> Self {
        assert!(
            (1280..=65536).contains(&path_mtu),
            "path MTU {path_mtu} outside the valid range 1280..=65536"
        );
        assert!(
            (1024..=64512).contains(&frame_bytes),
            "negotiated frame size {frame_bytes} outside the valid range 1024..=64512"
        );
        Self {
            path_mtu,
            frame_bytes,
            negotiated: true,
        }
    }

    /// A copy with a new path MTU. Today's session behaviour, kept
    /// exactly: BEFORE the handshake `Session::frame_bytes()`
    /// recomputes the path-derived value from the current MTU on
    /// every read, so a `set_path_mtu` moves the frame size with it;
    /// AFTER the handshake the negotiated value survives unchanged
    /// (`Session::set_path_mtu` writes only the MTU and leaves
    /// `negotiated_frame_bytes` alone). Same MTU assertion as
    /// `from_mtu`.
    pub(super) fn with_mtu(&self, path_mtu: u32) -> Self {
        assert!(
            (1280..=65536).contains(&path_mtu),
            "path MTU {path_mtu} outside the valid range 1280..=65536"
        );
        if self.negotiated {
            Self {
                path_mtu,
                frame_bytes: self.frame_bytes,
                negotiated: true,
            }
        } else {
            Self::from_mtu(path_mtu)
        }
    }

    /// The per-peer view (server side): the frame size its HELLO
    /// negotiated when it sent one (`PeerState.frame_bytes`, 0 =
    /// unset -- the peers map only holds entries for peers that sent
    /// datagrams), else this session's own view unchanged.
    pub(super) fn for_peer(&self, peer_frame_bytes: usize) -> Self {
        if peer_frame_bytes > 0 {
            Self {
                path_mtu: self.path_mtu,
                frame_bytes: peer_frame_bytes,
                negotiated: self.negotiated,
            }
        } else {
            *self
        }
    }

    /// The path MTU this view sizes its frames against.
    pub(super) fn path_mtu(&self) -> u32 {
        self.path_mtu
    }

    /// The frame payload cap in bytes: the largest fragment body the
    /// sender cuts at (REVIEW.md R1).
    pub(super) fn frame_bytes(&self) -> usize {
        self.frame_bytes
    }

    /// The negotiated frame size, `None` when this view's frame size
    /// is only the path-derived one (REVIEW.md R1 step 2).
    pub(super) fn negotiated_frame_bytes(&self) -> Option<usize> {
        self.negotiated.then_some(self.frame_bytes)
    }

    /// A streamed message's (one unit's) byte bound: the constant
    /// `UNIT_BYTES` at every MTU (REVIEW.md R1 step 4, decision D6).
    /// The unit no longer depends on the frame size: a unit can span
    /// any number of frames (1 MiB is 17 frames on loopback, 118 at
    /// MTU 9000, 745 at MTU 1500).
    pub(super) fn unit_bytes(&self) -> usize {
        UNIT_BYTES
    }

    /// A streamed request's body bound: one unit plus the request
    /// header (a unit-sized block plus its id prefix must fit -- the
    /// unit bound governs reply bodies; the request message gets the
    /// same bound plus one header).
    pub(super) fn max_request_body(&self) -> usize {
        self.unit_bytes() + REQUEST_HEADER_LEN
    }

    /// Whether a payload fits one frame: the plain statement of the
    /// frame cap (REVIEW.md R1). Callers that mean "one datagram"
    /// combine this with the bearer's datagram limit themselves --
    /// the object never sees the bearer.
    pub(super) fn fits_one_frame(&self, payload_len: usize) -> bool {
        payload_len <= self.frame_bytes
    }

    /// The fragment size one bulk request fragment datagram is cut
    /// at: the bearer's datagram buffer less the first fragment's
    /// full header set (36 + 17 + the 64-byte request header; later
    /// fragments carry an 8-byte prefix and fit inside it), the
    /// frame size, and the path MTU less the same header set plus
    /// the IP/UDP headers (decision D1 -- no IP fragmentation), the
    /// tightest wins, floored at 1024. `None` when the bearer cannot
    /// carry even the floor: the first fragment (request header +
    /// payload) would not fit its datagram bound at all, so
    /// fragmentation cannot make progress -- the caller refuses the
    /// submit (`SubmitError::TooLarge`), exactly as the guard
    /// written next to the old expression did.
    pub(super) fn request_fragment_size(&self, max_packet: usize) -> Option<usize> {
        if max_packet < HEADER_LEN + 17 + REQUEST_HEADER_LEN + 1024 {
            return None;
        }
        Some(
            max_packet
                .saturating_sub(HEADER_LEN + 17 + REQUEST_HEADER_LEN)
                .min(self.frame_bytes)
                .min(
                    (self.path_mtu as usize)
                        .saturating_sub(HEADER_LEN + 17 + REQUEST_HEADER_LEN + 28),
                )
                .max(1024),
        )
    }

    /// The largest body a single-datagram reply can carry: the frame
    /// size (it covers the reply header already; one more body byte
    /// would put the datagram past the path MTU -- REVIEW.md R1),
    /// and the bearer's largest datagram less the datagram, frame
    /// and reply headers. A `Reply` body past this must go out as a
    /// one-message stream, never through `send_reply`.
    pub(super) fn single_reply_body_max(&self, max_packet: usize) -> usize {
        self.frame_bytes.min(
            max_packet.saturating_sub(HEADER_LEN + 17 + REPLY_HEADER_LEN),
        )
    }

    /// Whether a reply body is too large for one datagram and must
    /// be streamed: strictly above `single_reply_body_max`.
    pub(super) fn reply_needs_stream(&self, body_len: usize, max_packet: usize) -> bool {
        body_len > self.single_reply_body_max(max_packet)
    }

    /// The repair steps the byte range `[offset, offset + len)` of a
    /// unit overlaps, as an index range (REVIEW.md R1 step 4,
    /// decision D6): step k of a unit is its bytes
    /// `[k * REPAIR_STEP_BYTES, (k+1) * REPAIR_STEP_BYTES)`, and a
    /// piece (a sent fragment) re-sends whole whenever ANY step it
    /// overlaps is not held by the receiver -- a frame straddling two
    /// steps is re-sent whole (the accepted D6 amplification). Empty
    /// at `len == 0` (no step to hold). The range never passes the
    /// unit's last step: the 64 steps cover the whole 1 MiB unit.
    pub(super) fn steps_of(&self, offset: usize, len: usize) -> std::ops::Range<u8> {
        let first = (offset / REPAIR_STEP_BYTES) as u8;
        let past = (offset.saturating_add(len).div_ceil(REPAIR_STEP_BYTES) as u8)
            .min(self.step_count());
        first..past
    }

    /// How many repair steps a unit has (REVIEW.md R1 step 4,
    /// decision D6): the 1 MiB unit is exactly 64 x 16 KiB steps, the
    /// width of the wire's 64-bit repair bitmaps.
    pub(super) fn step_count(&self) -> u8 {
        (UNIT_BYTES / REPAIR_STEP_BYTES) as u8
    }

    /// The initial grant of a reply stream in whole units
    /// (protocol.md, section 8.3): the byte budget converted at the
    /// unit size, at least `GRANT_MIN_UNITS`, capped at the wire's
    /// u16 field. The server sends only granted units, so the grant
    /// must be on the wire before its outbox can pump. The unit is
    /// `UNIT_BYTES` at every MTU (decision D6), so the same byte
    /// budget names the same number of units whatever the path.
    pub(super) fn initial_grant_units(&self, grant_bytes_max: usize) -> u16 {
        (grant_bytes_max / self.unit_bytes())
            .max(GRANT_MIN_UNITS)
            .min(u16::MAX as usize) as u16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Path MTU -> frame size: the loopback 63 KiB, the jumbo
    /// 8908 (9000 - 92), the Ethernet 1408 (1500 - 92).
    #[test]
    fn frame_size_follows_the_path_mtu() {
        assert_eq!(LinkParams::from_mtu(65536).frame_bytes(), 64512);
        assert_eq!(LinkParams::from_mtu(9000).frame_bytes(), 8908);
        assert_eq!(LinkParams::from_mtu(1500).frame_bytes(), 1408);
    }

    /// Unit size: the 1 MiB constant at every MTU (REVIEW.md R1
    /// step 4, decision D6) -- the unit no longer follows the frame
    /// size, whatever the path or a negotiated frame.
    #[test]
    fn unit_bytes_is_the_constant_at_every_mtu() {
        assert_eq!(LinkParams::from_mtu(65536).unit_bytes(), UNIT_BYTES);
        assert_eq!(LinkParams::from_mtu(9000).unit_bytes(), UNIT_BYTES);
        assert_eq!(LinkParams::from_mtu(1500).unit_bytes(), UNIT_BYTES);
        assert_eq!(LinkParams::negotiated(1500, 1024).unit_bytes(), UNIT_BYTES);
    }

    /// A negotiated frame size survives a later `with_mtu`: the
    /// handshake's value is in force, the MTU change only re-arms
    /// the path. Before the handshake the frame size re-derives
    /// from the new MTU (today's `Session::frame_bytes()`
    /// recomputes it on every read).
    #[test]
    fn with_mtu_keeps_a_negotiated_frame() {
        let link = LinkParams::negotiated(9000, 4096).with_mtu(1500);
        assert_eq!(link.path_mtu(), 1500);
        assert_eq!(link.frame_bytes(), 4096);
        assert_eq!(link.negotiated_frame_bytes(), Some(4096));
        assert_eq!(LinkParams::from_mtu(65536).with_mtu(9000).frame_bytes(), 8908);
    }

    /// The pre-handshake view carries no negotiation; the negotiated
    /// constructor reports the frame it was given.
    #[test]
    fn the_negotiated_fact_is_explicit() {
        assert_eq!(LinkParams::from_mtu(65536).negotiated_frame_bytes(), None);
        assert_eq!(
            LinkParams::negotiated(65536, 4096).negotiated_frame_bytes(),
            Some(4096)
        );
    }

    /// `for_peer`: 0 (no HELLO negotiated yet) falls back to the
    /// session's own view; a peer value overrides the frame size
    /// alone.
    #[test]
    fn for_peer_falls_back_and_overrides() {
        let own = LinkParams::from_mtu(9000);
        assert_eq!(own.for_peer(0), own);
        let peer = own.for_peer(2048);
        assert_eq!(peer.frame_bytes(), 2048);
        assert_eq!(peer.path_mtu(), 9000);
    }

    /// The repair steps a unit has: 64 x 16 KiB is the whole 1 MiB
    /// unit, whatever the frame size (decision D6).
    #[test]
    fn the_unit_has_sixty_four_steps_at_every_frame_size() {
        assert_eq!(LinkParams::from_mtu(65536).step_count(), 64);
        assert_eq!(LinkParams::from_mtu(9000).step_count(), 64);
        assert_eq!(LinkParams::from_mtu(1500).step_count(), 64);
    }

    /// The steps a frame overlaps (decision D6). At the Ethernet
    /// frame (F = 1408, 745 frames per unit) a frame sits in one step
    /// or straddles two: 11 frames (15 488 bytes) fit a step, the
    /// 12th crosses it. At the jumbo (F = 8908) a frame spans one or
    /// two steps; at the loopback frame (F = 64 512) an aligned one
    /// spans four steps. The unit's whole extent is steps 0..64.
    #[test]
    fn steps_of_names_the_steps_a_piece_overlaps() {
        const STEP: usize = REPAIR_STEP_BYTES;
        // F = 1408: 11 frames fill a step, the 12th straddles.
        let eth = LinkParams::from_mtu(1500);
        let f = eth.frame_bytes();
        assert_eq!(f, 1408);
        assert_eq!(eth.steps_of(0, f), 0..1);
        assert_eq!(eth.steps_of(10 * f, f), 0..1);
        assert_eq!(eth.steps_of(11 * f, f), 0..2);
        assert_eq!(eth.steps_of(STEP, f), 1..2);
        // The unit's 745th frame is the 1024-byte tail, ending
        // exactly at the unit's end.
        assert_eq!(eth.steps_of(744 * f, UNIT_BYTES - 744 * f), 63..64);
        // F = 8908: a frame spans one or two steps.
        let jumbo = LinkParams::from_mtu(9000);
        let f = jumbo.frame_bytes();
        assert_eq!(f, 8908);
        assert_eq!(jumbo.steps_of(0, f), 0..1);
        assert_eq!(jumbo.steps_of(STEP - 4096, f), 0..2);
        // F = 64512: an aligned frame spans four steps.
        let loopback = LinkParams::from_mtu(65536);
        let f = loopback.frame_bytes();
        assert_eq!(f, 64512);
        assert_eq!(loopback.steps_of(0, f), 0..4);
        assert_eq!(loopback.steps_of(STEP, f), 1..5);
        // The whole unit, and an empty piece (no step to hold).
        assert_eq!(loopback.steps_of(0, UNIT_BYTES), 0..64);
        assert_eq!(loopback.steps_of(0, 0), 0..0);
    }

    /// The request fragment cut: the bearer bound (65419 at a 64 KiB
    /// packet cap) is slack at the loopback, so the 63 KiB frame cap
    /// binds; at jumbo and Ethernet MTUs the path binds one header
    /// set lower than the frame (8855 = 9000 - 145, 1355 = 1500 -
    /// 145).
    #[test]
    fn request_fragment_cut_binds_at_the_tightest() {
        assert_eq!(
            LinkParams::from_mtu(65536).request_fragment_size(65536),
            Some(64512)
        );
        assert_eq!(
            LinkParams::from_mtu(9000).request_fragment_size(65536),
            Some(8855)
        );
        assert_eq!(
            LinkParams::from_mtu(1500).request_fragment_size(65536),
            Some(1355)
        );
    }

    /// A bearer that cannot carry the 1024-byte floor plus the first
    /// fragment's header set gets `None` (the caller refuses) --
    /// 117 bytes of headers + 1024 is the old guard's bound.
    #[test]
    fn request_fragment_cut_refuses_an_undersized_bearer() {
        assert_eq!(LinkParams::from_mtu(65536).request_fragment_size(117 + 1023), None);
        assert_eq!(
            LinkParams::from_mtu(65536).request_fragment_size(117 + 1024),
            Some(1024)
        );
    }

    /// The single-reply body max at the jumbo frame (F = 8908 binds
    /// below the 64 KiB packet cap less 64 header bytes), and the
    /// stream boundary: exactly the max still fits one datagram,
    /// one byte over must stream.
    #[test]
    fn the_single_reply_boundary_is_strict() {
        let link = LinkParams::from_mtu(9000);
        let max = link.single_reply_body_max(65536);
        assert_eq!(max, 8908);
        assert!(!link.reply_needs_stream(max, 65536));
        assert!(link.reply_needs_stream(max + 1, 65536));
    }

    /// The initial grant: whole units from the byte budget (4 MiB /
    /// 1 MiB = 4), floored at GRANT_MIN_UNITS.
    #[test]
    fn initial_grant_units_converts_the_byte_budget() {
        let link = LinkParams::from_mtu(65536);
        assert_eq!(link.initial_grant_units(4 << 20), 4);
        assert_eq!(link.initial_grant_units(1 << 20), 1);
        assert_eq!(link.initial_grant_units(0), 1);
        // The unit no longer follows the frame size: the same byte
        // budget names the same units at every MTU (decision D6).
        assert_eq!(LinkParams::from_mtu(1500).initial_grant_units(4 << 20), 4);
    }
}
