use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

use shinkansen::bearer::reuseport_bpf::{
    attach_reuseport_cbpf, bind_reuseport_udp, SESSION_ID_BYTE_OFFSET,
};
use std::os::unix::io::AsRawFd;

const K: usize = 4;

#[test]
fn reuseport_cbpf_steers_deterministically_by_session_id_low_byte() {
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut sockets: Vec<UdpSocket> = Vec::with_capacity(K);

    let first = bind_reuseport_udp(bind_addr, K).expect("bind first reuseport socket");
    let shared_addr = first.local_addr().unwrap();
    sockets.push(first);

    for _ in 1..K {
        let sock = bind_reuseport_udp(shared_addr, K).expect("bind peer reuseport socket");
        attach_reuseport_cbpf(sock.as_raw_fd(), K).expect("re-attach cbpf");
        sockets.push(sock);
    }

    for sock in &sockets {
        sock.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        sock.set_nonblocking(false).unwrap();
    }

    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let offset = SESSION_ID_BYTE_OFFSET as usize;

    for session_byte in 0u8..32 {
        let mut payload = vec![0u8; 24];
        payload[offset] = session_byte;
        sender.send_to(&payload, shared_addr).unwrap();

        let expected_lane = (session_byte as usize) & (K - 1);
        let mut buf = [0u8; 64];
        match sockets[expected_lane].recv_from(&mut buf) {
            Ok((n, _)) => {
                assert_eq!(n, payload.len());
                assert_eq!(buf[offset], session_byte);
            }
            Err(e) => {
                let mut found = None;
                for (lane, s) in sockets.iter().enumerate() {
                    if lane == expected_lane {
                        continue;
                    }
                    if let Ok((n, _)) = s.recv_from(&mut buf) {
                        found = Some((lane, n));
                        break;
                    }
                }
                panic!(
                    "expected session_byte={session_byte} on lane {expected_lane}, got error: {e}; found on {found:?}"
                );
            }
        }
    }
}
