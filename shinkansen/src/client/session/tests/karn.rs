use super::*;
use super::handshake::hello_ack_datagram;

/// Karn's rule at the sampler (REVIEW.md R2): a retransmitted
/// exchange yields NO RTT sample -- under the R2 loss wedge the
/// recovery of a stalled request completed seconds after the
/// original send, and sampling that whole span ratcheted srtt and
/// the PTO interval until no probe landed inside the peer's
/// assembly-silence window. A stalled-and-retransmitted request
/// leaves srtt unchanged; a clean one updates it.
#[test]
fn a_retransmitted_request_is_no_rtt_sample_a_clean_one_is() {
    let mut client = Session::client(NullBearer, Budget::new(64, 65536), 7u32);
    let mut events = Vec::new();
    let _ = client.poll(0);
    client.handle_datagram(&hello_ack_datagram(41), 7, 0, &mut events, None);
    assert!(client.established());

    // A clean exchange seeds the estimator: submit at t=1000, ack at
    // t=1050 -- one 50 ms sample.
    let a = client
        .submit_small(0x21, 0, 0, b"a", 60_000, 1_000, false)
        .expect("submit a");
    let pa = client.in_flight.packet_number(a).unwrap();
    client.sample_rtt_and_ack(a, pa, 1_050);
    assert_eq!(client.srtt_us(), 50_000, "the clean sample seeded srtt");

    // A stalled-and-retransmitted exchange: submit at t=1100, the
    // PTO re-sends it at t=1150 (the real retransmit path, which
    // swaps the packet number and marks the entry), the reply
    // completes at t=4000. Its ack acks the flow but must NOT feed
    // the estimate: the 2.85 s recovery span is not path RTT.
    let b = client
        .submit_small(0x21, 0, 0, b"b", 60_000, 1_100, false)
        .expect("submit b");
    let before = client.in_flight.packet_number(b).unwrap();
    let snapshot = {
        let e = client.in_flight.get(b).expect("b in flight");
        recovery::RetransmitRequest::of_entry(e)
    };
    assert!(
        client.retransmit_entry(&snapshot, &7u32, 1_150),
        "the retransmit went out"
    );
    assert!(
        client
            .in_flight
            .get(b)
            .expect("b still in flight")
            .retransmitted,
        "the retransmit marked the entry"
    );
    let pb = client.in_flight.packet_number(b).unwrap();
    assert_ne!(pb, before, "a fresh packet number");
    client.sample_rtt_and_ack(b, pb, 4_000);
    assert_eq!(
        client.srtt_us(),
        50_000,
        "the retransmitted exchange left srtt unchanged"
    );

    // A later clean exchange still updates the estimate: submit at
    // t=4100, ack at t=4300 -- 200 ms; srtt += (200 - 50)/8 = 68.75 ms.
    let c = client
        .submit_small(0x21, 0, 0, b"c", 60_000, 4_100, false)
        .expect("submit c");
    let pc = client.in_flight.packet_number(c).unwrap();
    client.sample_rtt_and_ack(c, pc, 4_300);
    assert_eq!(client.srtt_us(), 68_750, "the clean sample updated srtt");
}
