//! Tokio UDP driver task for `lfsnode` Shinkansen RPC sessions backed by
//! [`LfsRpcCore<QueueBearer>`].

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use morze_client_core::now_ms;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::lfs_core::{LfsCompletion, LfsOpId, LfsRpcCore};
use crate::{FsClientError, DEFAULT_TIMEOUT_MS};

const QUEUE_BEARER_CAP: usize = 1024;
const MAX_UDP_DATAGRAM: usize = 65_507;
const TICK_INTERVAL_MS: u64 = 5;

pub(crate) struct LfsCmd {
    pub(crate) addr: SocketAddr,
    pub(crate) op: u8,
    pub(crate) payload: Vec<u8>,
    pub(crate) reply: oneshot::Sender<Result<Vec<u8>, FsClientError>>,
}

pub(crate) async fn run_lfs_driver(
    socket: UdpSocket,
    auth_token: Option<Vec<u8>>,
    mut cmd_rx: mpsc::Receiver<LfsCmd>,
) {
    let mut core = LfsRpcCore::new_sansio(auth_token, DEFAULT_TIMEOUT_MS, QUEUE_BEARER_CAP);
    let mut pending_replies: HashMap<LfsOpId, oneshot::Sender<Result<Vec<u8>, FsClientError>>> =
        HashMap::new();
    let mut rx_buf = vec![0u8; MAX_UDP_DATAGRAM];
    let mut tx_scratch: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let mut done_scratch: Vec<LfsCompletion> = Vec::new();

    loop {
        done_scratch.clear();
        core.poll_into(now_ms(), &mut done_scratch);
        for comp in done_scratch.drain(..) {
            if let Some(reply) = pending_replies.remove(&comp.op_id) {
                let _ = reply.send(comp.result);
            }
        }
        tx_scratch.clear();
        core.drain_tx(&mut tx_scratch);
        for (dst, pkt) in tx_scratch.drain(..) {
            let _ = socket.send_to(&pkt, dst).await;
        }

        let has_work = core.has_pending();
        let wait_fut = async move {
            if has_work {
                tokio::time::sleep_until(Instant::now() + Duration::from_millis(TICK_INTERVAL_MS))
                    .await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                let op_id = core.submit(cmd.addr, cmd.op, cmd.payload, now_ms());
                pending_replies.insert(op_id, cmd.reply);
            }
            res = socket.recv_from(&mut rx_buf) => {
                if let Ok((n, from)) = res {
                    let _ = core.push_rx(from, rx_buf[..n].to_vec());
                }
            }
            () = wait_fut => {}
        }
    }
}
