use super::*;

#[cfg(feature = "iouring")]
use crate::bearer::{BatchIoUring, MULTI_IOVEC_GSO_RUN_MAX_BYTES, MULTI_IOVEC_GSO_SEG_MAX};
use crate::client::session::stream_types::PieceRef;
use crate::rpc::dispatch::STATUS_OK;
use crate::transport::pool::SLOT_BYTES_BLK;
use bytes::Bytes;
/// How the flush reached the wire: `send_batch` calls with their
/// datagram counts (the slot+GSO fold path), and `send_gathers`
/// calls with each item's header and a HELD body `Bytes` plus the
/// body's own pointer -- the pointer is the zero-copy proof (a
/// join/copy in the bearer would move the bytes).
#[derive(Default)]
struct Shared {
    batches: Vec<usize>,
    gathers: Vec<Vec<(Vec<u8>, Bytes, usize)>>,
}

struct CountingBearer {
    shared: std::sync::Arc<std::sync::Mutex<Shared>>,
    /// The multi-iovec GSO capability the session gates the gather
    /// run on (Some(seg_max) = ring bearer, None = no capability).
    cap: Option<usize>,
}

impl CountingBearer {
    fn new(cap: Option<usize>) -> (Self, std::sync::Arc<std::sync::Mutex<Shared>>) {
        let shared = std::sync::Arc::new(std::sync::Mutex::new(Shared::default()));
        (
            Self {
                shared: std::sync::Arc::clone(&shared),
                cap,
            },
            shared,
        )
    }
}

impl Bearer for CountingBearer {
    type Peer = u32;

    fn send(&mut self, _bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
        self.shared.lock().unwrap().batches.push(1);
        Ok(1)
    }

    fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> std::io::Result<usize> {
        self.shared.lock().unwrap().batches.push(batch.len());
        Ok(batch.len())
    }

    fn send_gathers(
        &mut self,
        _peer: &u32,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        let mut shared = self.shared.lock().unwrap();
        shared.gathers.push(
            items
                .iter()
                .map(|(h, b)| (h.to_vec(), b.clone(), b.as_ptr() as usize))
                .collect(),
        );
        Ok(items.len())
    }

    fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        Ok(None)
    }

    fn capabilities(&self) -> crate::bearer::Capabilities {
        crate::bearer::Capabilities {
            max_packet: 65536,
            multi_iovec_gso_seg_max: self.cap,
            ..crate::bearer::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize {
        0
    }

    fn received_packets(&self) -> usize {
        0
    }
}

fn piece(body: Bytes) -> PieceRef {
    PieceRef {
        unit: 1,
        offset: 0,
        flags: 0,
        status: STATUS_OK,
        code: 0,
        body,
    }
}

/// A run of MTU-9000 streamed fragments (the read-reply shape:
/// ~8.4 KiB bodies, 8508-byte datagrams) fits the bearer's
/// multi-iovec GSO segment cap, so it leaves through the gather
/// path as ONE segmented send -- zero body copies (no fold into
/// pool slots, no whole-payload copy into the bearer's TX slot on
/// a deferred submit): the bearer holds the pieces' own `Bytes`
/// (same pointers) until its send CQEs.
#[test]
fn a_run_of_mtu_fragments_gathers_without_copying() {
    const BODY: usize = 8444;
    const DATAGRAM: usize = 64 + BODY;

    let (bearer, shared) = CountingBearer::new(Some(16_384));
    let mut server = Session::server(bearer, Budget::new(256, 65536));
    server.limits.pool_bytes = 2 * SLOT_BYTES_BLK + 2 * DATAGRAM;

    let body_a = Bytes::from(vec![0xaau8; BODY]);
    let body_b = Bytes::from(vec![0xbbu8; BODY]);
    let ptr_a = body_a.as_ptr() as usize;
    let ptr_b = body_b.as_ptr() as usize;

    let (ok, _, _) = server.send_stream_piece(&7u32, 1, 0, &piece(body_a));
    assert!(ok, "the first piece fits the pool");
    let (ok, _, _) = server.send_stream_piece(&7u32, 1, 1, &piece(body_b));
    assert!(ok, "the second piece fits the pool");

    server.flush_outbox();

    let shared = shared.lock().unwrap();
    assert!(
        shared.batches.is_empty(),
        "an under-cap run never folds into send_batch, got {:?}",
        shared.batches
    );
    assert_eq!(
        shared.gathers.len(),
        1,
        "the whole run left as one send_gathers call"
    );
    let items = &shared.gathers[0];
    assert_eq!(items.len(), 2, "both fragments in the run");
    for (header, _, ptr) in items {
        assert_eq!(header.len(), 64, "datagram+frame+reply headers");
        assert!(
            *ptr == ptr_a || *ptr == ptr_b,
            "the bearer held the piece's own Bytes, not a copy"
        );
    }
    assert_ne!(
        items[0].2, items[1].2,
        "the two fragments are distinct buffers"
    );
    assert!(server.tx_outbox.is_empty(), "the run drained");
    assert_eq!(
        server.retained_gather_bytes,
        2 * DATAGRAM,
        "accepted fragments charged their real bytes for retention"
    );
}

/// Fragments past the multi-iovec GSO segment cap keep the fold
/// shape: the bodies are copied contiguously into pool slots and
/// the run leaves as one send_batch of borrowed views (past the
/// bearer's multi-iovec GSO segment cap the pieces keep the
/// fold+GSO shape -- contiguous per segment, one iovec each --
/// and `send_batch` still bounds the run by total bytes).
#[test]
fn a_run_of_oversize_fragments_still_folds_into_one_batch() {
    const BODY: usize = 40_000;
    const DATAGRAM: usize = 64 + BODY;

    let (bearer, shared) = CountingBearer::new(Some(16_384));
    let mut server = Session::server(bearer, Budget::new(256, 65536));
    server.limits.pool_bytes = 2 * SLOT_BYTES_BLK + 2 * DATAGRAM;

    for i in 0..2 {
        let (ok, _, _) =
            server.send_stream_piece(&7u32, 1, i, &piece(Bytes::from(vec![0x5au8; BODY])));
        assert!(ok, "the piece fits the pool");
    }

    server.flush_outbox();

    let shared = shared.lock().unwrap();
    assert!(
        shared.gathers.is_empty(),
        "an over-cap run never takes the gather path"
    );
    assert_eq!(shared.batches.len(), 1, "one send_batch for the run");
    assert_eq!(
        shared.batches[0], 2,
        "both fragments in one (GSO) batch"
    );
    assert!(server.tx_outbox.is_empty(), "the run drained");
}

/// An equal-size run over the bearer's run-bytes bound still leaves
/// through the zero-copy gather path -- as SEVERAL bounded
/// segmented sends. The kernel refuses ONE UDP_SEGMENT sendmsg past
/// the UDP payload maximum with EMSGSIZE at completion (probed
/// 2026-12-18, see `MULTI_IOVEC_GSO_RUN_MAX_BYTES`); an unbounded
/// run was accepted as an SQE, refused there, and re-sent as wire
/// loss until deadline -- the negotiation stalls this fixes. With
/// the bound: a 49-fragment MTU-1500 64 KiB reply (72 128 bytes)
/// and an 8-fragment MTU-9000 reply (68 064 bytes) both arrive in
/// full on a real ring bearer over loopback, no refusal counters
/// moved, and the peer sees every fragment as its own datagram of
/// the expected size (a GSO run delivers SEPARATE datagrams, so a
/// receiver's buffer only ever needs one fragment).
#[cfg(feature = "iouring")]
#[test]
fn a_gather_run_over_the_bytes_bound_leaves_as_bounded_sends_none_refused() {
    use std::time::{Duration, Instant};

    const BODY_MTU1500: usize = 1408;
    const DATAGRAM_MTU1500: usize = 64 + BODY_MTU1500;
    const BODY_MTU9000: usize = 8444;
    const DATAGRAM_MTU9000: usize = 64 + BODY_MTU9000;
    // Both runs are over the bytes bound, so each MUST split, and
    // each piece fits the per-datagram segment cap (compile-time:
    // these are the routing invariants the test exercises).
    const _: () = assert!(
        49 * DATAGRAM_MTU1500 > MULTI_IOVEC_GSO_RUN_MAX_BYTES,
        "the MTU-1500 run must exceed the bytes bound"
    );
    const _: () = assert!(
        8 * DATAGRAM_MTU9000 > MULTI_IOVEC_GSO_RUN_MAX_BYTES,
        "the MTU-9000 run must exceed the bytes bound"
    );
    const _: () = assert!(DATAGRAM_MTU1500 <= MULTI_IOVEC_GSO_SEG_MAX);
    const _: () = assert!(DATAGRAM_MTU9000 <= MULTI_IOVEC_GSO_SEG_MAX);

    // The receiving end: a raw bearer, so the test counts what the
    // wire actually delivered. Its buffers hold one MTU-9000
    // fragment (a receiver buffer smaller than a FRAGMENT would
    // truncate it -- the shape rx_sizing_for_path sizes for).
    let mut peer =
        BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 16 * 1024).unwrap();
    let peer_addr = peer.local_addr();

    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap();
    let mut server = Session::server(server_bearer, Budget::new(256, 65536));
    server.limits.pool_bytes = 8 * 1024 * 1024;

    // The stalled shapes, whole: 49 MTU-1500 fragments and 8
    // MTU-9000 fragments of one streamed reply each.
    for i in 0..49 {
        let body = Bytes::from(vec![0xc3u8; BODY_MTU1500]);
        let (ok, _, _) = server.send_stream_piece(&peer_addr, 1, i, &piece(body));
        assert!(ok, "MTU-1500 fragment {i} fits the pool");
    }

    let started = Instant::now();
    let mut buf = vec![0u8; 16 * 1024];
    let mut recv_sizes: Vec<usize> = Vec::new();
    while recv_sizes.len() < 49 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the bounded MTU-1500 run never drained"
        );
        server.flush_outbox();
        server.bearer.submit_tx().unwrap();
        let _ = server.bearer.wait_for_completion(100_000);
        while let Some((n, _)) = peer.poll_recv(&mut buf).unwrap() {
            recv_sizes.push(n);
        }
    }
    assert!(server.tx_outbox.is_empty(), "the run drained");

    // The MTU-9000 run, second.
    for i in 0..8 {
        let body = Bytes::from(vec![0x7eu8; BODY_MTU9000]);
        let (ok, _, _) = server.send_stream_piece(&peer_addr, 2, i, &piece(body));
        assert!(ok, "MTU-9000 fragment {i} fits the pool");
    }
    while recv_sizes.len() < 49 + 8 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the bounded MTU-9000 run never drained"
        );
        server.flush_outbox();
        server.bearer.submit_tx().unwrap();
        let _ = server.bearer.wait_for_completion(100_000);
        while let Some((n, _)) = peer.poll_recv(&mut buf).unwrap() {
            recv_sizes.push(n);
        }
    }
    assert!(server.tx_outbox.is_empty(), "the run drained");

    // No refusal ever landed: the session never saw a payload-limit
    // error for runs it offered under the caps.
    assert_eq!(
        server.bearer.tx_failed(),
        (0, 0, 0, 0),
        "the kernel refused nothing"
    );
    assert_eq!(server.send_errors, 0, "no bearer errors at the session");

    // Every fragment arrived, each as its own datagram of the
    // expected size.
    let n_1500 = recv_sizes.iter().filter(|&&n| n == DATAGRAM_MTU1500).count();
    let n_9000 = recv_sizes.iter().filter(|&&n| n == DATAGRAM_MTU9000).count();
    assert_eq!(n_1500, 49, "all 49 MTU-1500 fragments arrived");
    assert_eq!(n_9000, 8, "all 8 MTU-9000 fragments arrived");
    assert_eq!(
        recv_sizes.len(),
        57,
        "nothing else on the wire (no coalesced super-packets)"
    );
    assert_eq!(
        server.retained_gather_bytes,
        49 * DATAGRAM_MTU1500 + 8 * DATAGRAM_MTU9000,
        "every accepted fragment charged its real bytes"
    );
}

/// A GET reply's payload buffer is REFERENCED, not copied, from
/// `send_stream_piece` through the TX slot to the send's CQE
/// (REVIEW.md R5; the bearer-level
/// `a_multi_piece_gather_reaps_with_its_bodies_released_once` is
/// the model). Drop-counting owners, one per piece: after the
/// test drops its own handles, the queued gather entries are the
/// only holders; once the flush has drained them, the bearer's
/// TX slots must be the only holders -- a fold into pool slots or
/// a whole-datagram copy into the TX slot would release the
/// owners AT THE FLUSH, so a zero drop count there (and correct
/// bytes on the wire) is the zero-copy proof. Every owner
/// releases exactly once, when the send's CQE is reaped. Both
/// shapes of the MTU-9000 64 KiB reply take the gather path:
/// the 7-piece segmented run (the 8-piece run is cut at
/// `MULTI_IOVEC_GSO_RUN_MAX_BYTES`) and the single tail piece it
/// leaves behind.
#[cfg(feature = "iouring")]
#[test]
fn a_get_reply_payload_is_referenced_not_copied_until_the_cqe() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    /// One piece's payload: counts its own drops, so the test can
    /// tell "the bearer referenced the owner until its CQE" from
    /// "copied the bytes and dropped the owner early".
    struct DropOwner {
        data: Vec<u8>,
        drops: std::sync::Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for DropOwner {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }
    impl Drop for DropOwner {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    const BODY: usize = 8444;
    const DATAGRAM: usize = 64 + BODY;
    const PIECES: usize = 8;
    const _: () = assert!(
        PIECES * DATAGRAM > MULTI_IOVEC_GSO_RUN_MAX_BYTES,
        "the run must split so the tail shape is exercised too"
    );
    const _: () = assert!(
        DATAGRAM <= MULTI_IOVEC_GSO_SEG_MAX,
        "every piece fits the segment cap: the gather path applies"
    );

    // The receiving end: a raw bearer, so the test reads the wire
    // (the peer's buffers hold one MTU-9000 fragment).
    let mut peer =
        BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 16 * 1024).unwrap();
    let peer_addr = peer.local_addr();

    let mut server = Session::server(
        BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap(),
        Budget::new(256, 65536),
    );
    server.limits.pool_bytes = 8 * 1024 * 1024;

    // One owner per piece, distinct fill bytes: the wire shows
    // WHICH owner's bytes each datagram carried.
    let drops: Vec<(std::sync::Arc<AtomicUsize>, u8)> = (0..PIECES)
        .map(|i| (std::sync::Arc::new(AtomicUsize::new(0)), 0xa0 + i as u8))
        .collect();
    let mut pieces = Vec::new();
    for (d, fill) in &drops {
        pieces.push(piece(Bytes::from_owner(DropOwner {
            data: vec![*fill; BODY],
            drops: std::sync::Arc::clone(d),
        })));
    }
    for (i, p) in pieces.iter().enumerate() {
        let (ok, _, _) = server.send_stream_piece(&peer_addr, 10 + i as u64, 0, p);
        assert!(ok, "piece {i} fits the pool");
    }
    drop(pieces);

    server.flush_outbox();
    // The flush drained the gather entries: only the bearer's TX
    // slots hold the owners now. A copied payload would have
    // dropped them here.
    for (i, (d, _)) in drops.iter().enumerate() {
        assert_eq!(
            d.load(Ordering::SeqCst),
            0,
            "piece {i} still held by its TX slot after the flush"
        );
    }
    server.bearer.submit_tx().unwrap();

    let mut buf = vec![0u8; 16 * 1024];
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen: Vec<u8> = Vec::new();
    while seen.len() < PIECES
        || drops
            .iter()
            .any(|(d, _)| d.load(Ordering::SeqCst) < 1)
    {
        assert!(Instant::now() < deadline, "a send CQE never landed");
        let _ = server.bearer.wait_for_completion(100_000);
        // The send CQEs are harvested by the bearer's own reap (the
        // release of each TX slot's `Bytes` hangs off it).
        let mut scratch = [0u8; 64];
        let _ = server.bearer.poll_recv(&mut scratch);
        while let Some((n, _)) = peer.poll_recv(&mut buf).unwrap() {
            assert_eq!(n, DATAGRAM, "one fragment per datagram");
            let first = buf[64];
            assert!(
                (0xa0..0xa0 + PIECES as u8).contains(&first)
                    && seen.iter().all(|&s| s != first),
                "each piece's own bytes reached the wire once, got {first:#x}"
            );
            assert!(
                buf[64..n].iter().all(|&b| b == first),
                "one datagram = one owner's bytes, uniform"
            );
            seen.push(first);
        }
    }
    assert_eq!(seen.len(), PIECES, "every fragment arrived on the wire");
    for (i, (d, _)) in drops.iter().enumerate() {
        assert_eq!(
            d.load(Ordering::SeqCst),
            1,
            "piece {i} released exactly once, at its send's CQE"
        );
    }
    assert!(server.tx_outbox.is_empty(), "the run drained");
    assert_eq!(
        server.retained_gather_bytes,
        PIECES * DATAGRAM,
        "every accepted fragment charged its real bytes"
    );
}
