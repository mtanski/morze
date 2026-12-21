//! Batched and gather TX submission (including UDP GSO) for [`BatchIoUring`].

use std::io;
use std::net::SocketAddr;

use laneio::enters;

use super::netlink::sockaddr_storage_of;
use super::{
    udp_payload_limit_error, BatchIoUring, IPPROTO_UDP, MULTI_IOVEC_GSO_RUN_MAX_BYTES,
    MULTI_IOVEC_GSO_SEG_MAX, TX_IOVS, UDP_PAYLOAD_MAX, UDP_SEGMENT,
};

/// One in-flight SendMsg: the kernel holds pointers into these until
/// the completion lands.
pub(super) struct TxSlot {
    pub(super) hdr: libc::msghdr,
    pub(super) iovs: Box<[libc::iovec]>,
    pub(super) name: libc::sockaddr_storage,
    pub(super) cmsg: [u64; 4],
    pub(super) iovs_used: usize,
    pub(super) gather_hdrs: Vec<u8>,
    pub(super) bodies: Vec<bytes::Bytes>,
    pub(super) data: Vec<u8>,
    pub(super) last_total: usize,
    pub(super) last_run: usize,
}

impl TxSlot {
    pub(super) fn new() -> Self {
        Self {
            hdr: unsafe { std::mem::zeroed() },
            iovs: (0..TX_IOVS)
                .map(|_| libc::iovec {
                    iov_base: std::ptr::null_mut(),
                    iov_len: 0,
                })
                .collect::<Box<[_]>>(),
            name: unsafe { std::mem::zeroed() },
            cmsg: [0; 4],
            iovs_used: 0,
            last_total: 0,
            last_run: 0,
            gather_hdrs: Vec::with_capacity((TX_IOVS / 2) * 64),
            bodies: Vec::new(),
            data: Vec::new(),
        }
    }
}

impl BatchIoUring {
    pub fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> io::Result<usize> {
        if bytes.len() > self.max_packet {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet exceeds max_packet",
            ));
        }
        if bytes.len() > UDP_PAYLOAD_MAX {
            return Err(udp_payload_limit_error(bytes.len()));
        }
        let batch = [(*peer, bytes)];
        let accepted = self.send_batch(&batch)?;
        Ok(accepted.min(1) * bytes.len())
    }

    /// Batched TX through the ring with same-size same-peer GSO coalescing.
    pub fn send_batch(&mut self, batch: &[(SocketAddr, &[u8])]) -> io::Result<usize> {
        if batch.is_empty() {
            return Ok(0);
        }
        if self.tx_pending == self.tx_slots {
            self.reap()?;
            if self.tx_pending == self.tx_slots {
                return Ok(0);
            }
        }
        if let Some((_, bytes)) = batch.iter().find(|(_, b)| b.len() > UDP_PAYLOAD_MAX) {
            return Err(udp_payload_limit_error(bytes.len()));
        }
        const GSO_PAYLOAD_MAX: usize = UDP_PAYLOAD_MAX;
        let mut accepted = 0usize;
        let mut i = 0usize;
        while i < batch.len() {
            if self.tx_pending == self.tx_slots {
                break;
            }
            let (peer, bytes) = &batch[i];
            let mut run = 1usize;
            while i + run < batch.len()
                && batch[i + run].0 == *peer
                && batch[i + run].1.len() == bytes.len()
                && run < TX_IOVS
                && run * bytes.len() + bytes.len() <= GSO_PAYLOAD_MAX
            {
                run += 1;
            }
            if let Err(e) = self.push_sendmsg(peer, &batch[i..i + run], run >= 2) {
                if accepted == 0 {
                    return Err(e);
                }
                break;
            }
            accepted += run;
            i += run;
        }
        if accepted == 0 {
            return Ok(0);
        }
        if !self.defer_submit {
            let mut res = self.ring.submit_at(enters::SEND_BATCH);
            while let Err(ref e) = res {
                if e.kind() == io::ErrorKind::Interrupted {
                    res = self.ring.submit_at(enters::SEND_BATCH);
                } else {
                    break;
                }
            }
            if res.is_ok() {
                self.tx_unsent = 0;
            } else {
                self.reap_kick_failed += 1;
            }
        }
        self.sent += accepted;
        Ok(accepted)
    }

    /// Queue a run of gather datagrams (header + body iovec per datagram).
    pub fn send_gathers(
        &mut self,
        peer: &SocketAddr,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        let mut n = 0;
        let mut i = 0usize;
        while i < items.len() {
            let total = items[i].0.len() + items[i].1.len();
            let mut run = 1usize;
            let mut run_bytes = total;
            if total <= MULTI_IOVEC_GSO_SEG_MAX {
                while i + run < items.len() && 2 * (run + 1) <= TX_IOVS {
                    let next_total = items[i + run].0.len() + items[i + run].1.len();
                    if next_total > total || run_bytes + next_total > MULTI_IOVEC_GSO_RUN_MAX_BYTES
                    {
                        break;
                    }
                    run += 1;
                    run_bytes += next_total;
                    if next_total < total {
                        break;
                    }
                }
            }
            match self.send_gathers_gso(peer, &items[i..i + run]) {
                Ok(0) => break,
                Ok(k) => {
                    n += k;
                    i += k;
                }
                Err(e) => {
                    if n == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        Ok(n)
    }

    pub(super) fn send_gathers_gso(
        &mut self,
        peer: &SocketAddr,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        if items.is_empty() {
            return Ok(0);
        }
        let total_each = items[0].0.len() + items[0].1.len();
        debug_assert!(
            items[..items.len() - 1]
                .iter()
                .all(|(h, b)| h.len() + b.len() == total_each)
                && items
                    .last()
                    .map(|(h, b)| h.len() + b.len() <= total_each)
                    .unwrap_or(true),
            "gather runs have equal segments with an optional shorter tail"
        );
        if total_each > UDP_PAYLOAD_MAX {
            return Err(udp_payload_limit_error(total_each));
        }
        if self.tx_pending == self.tx_slots {
            self.reap()?;
            if self.tx_pending == self.tx_slots {
                return Ok(0);
            }
        }
        let Some(slot_idx) = self.tx_free.pop() else {
            return Ok(0);
        };
        let slot_idx = slot_idx as usize;
        let run = items.len();
        let gso = run >= 2;
        let slot = &mut self.tx[slot_idx];
        slot.name = sockaddr_storage_of(peer);
        slot.gather_hdrs.clear();
        for (header, _) in items.iter() {
            slot.gather_hdrs.extend_from_slice(header);
        }
        slot.bodies.clear();
        slot.bodies.extend(items.iter().map(|(_, b)| b.clone()));
        let hdrs_base = slot.gather_hdrs.as_ptr();
        let mut off = 0usize;
        for (k, (header, body)) in items.iter().enumerate() {
            slot.iovs[2 * k] = libc::iovec {
                iov_base: unsafe { hdrs_base.add(off) } as *mut libc::c_void,
                iov_len: header.len(),
            };
            slot.iovs[2 * k + 1] = libc::iovec {
                iov_base: body.as_ptr() as *mut libc::c_void,
                iov_len: body.len(),
            };
            off += header.len();
        }
        slot.iovs_used = 2 * run;
        let cmsg_ptr = slot.cmsg.as_mut_ptr() as *mut libc::cmsghdr;
        slot.hdr = libc::msghdr {
            msg_name: &mut slot.name as *mut libc::sockaddr_storage as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: slot.iovs.as_mut_ptr(),
            msg_iovlen: (2 * run) as libc::size_t,
            msg_control: if gso {
                cmsg_ptr as *mut libc::c_void
            } else {
                std::ptr::null_mut()
            },
            msg_controllen: if gso {
                (unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) }) as usize
            } else {
                0
            },
            msg_flags: 0,
        };
        if gso {
            let seg = total_each as u16;
            unsafe {
                (*cmsg_ptr).cmsg_len =
                    libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as usize;
                (*cmsg_ptr).cmsg_level = IPPROTO_UDP;
                (*cmsg_ptr).cmsg_type = UDP_SEGMENT;
                std::ptr::copy_nonoverlapping(
                    seg.to_ne_bytes().as_ptr(),
                    libc::CMSG_DATA(cmsg_ptr),
                    2,
                );
            }
        }
        let entry = io_uring::opcode::SendMsg::new(self.fd, &slot.hdr as *const libc::msghdr)
            .build()
            .user_data(self.send_user_data | slot_idx as u64);
        let run_bytes: usize = items.iter().map(|(h, b)| h.len() + b.len()).sum();
        self.tx[slot_idx].last_total = run_bytes;
        self.tx[slot_idx].last_run = run;
        // SAFETY: `slot.hdr`, `slot.name`, `slot.iovs`, `slot.cmsg`,
        // `slot.gather_hdrs`, and held `slot.bodies` remain alive and unmoved
        // until the SendMsg CQE arrives (or `Drop` drains `tx_pending`).
        if !unsafe { self.ring.push_for(laneio::DOMAIN_NETWORK, entry) } {
            self.tx[slot_idx].bodies.clear();
            self.tx[slot_idx].last_total = 0;
            self.tx_free.push(slot_idx as u32);
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "submission queue full",
            ));
        }
        self.tx_pending += 1;
        self.tx_unsent += 1;
        self.sent += run;
        Ok(run)
    }

    /// Submit queued gather SQEs.
    pub fn submit_tx(&mut self) -> io::Result<()> {
        if self.ring.sq_len() == 0 {
            self.tx_unsent = 0;
            return Ok(());
        }
        if !self.defer_submit && self.tx_pending > 0 {
            if self.coalesce_wait
                && self.tx_unsent > 0
                && self.tx_unsent <= 32
                && self.tx_pending < self.tx_slots
            {
                return Ok(());
            }
            self.ring.submit_at(enters::SUBMIT_TX)?;
            self.tx_unsent = 0;
        }
        Ok(())
    }

    fn push_sendmsg(
        &mut self,
        peer: &SocketAddr,
        batch: &[(SocketAddr, &[u8])],
        gso: bool,
    ) -> io::Result<()> {
        let Some(slot_idx) = self.tx_free.pop() else {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "tx slot pool empty",
            ));
        };
        let slot_idx = slot_idx as usize;
        let slot = &mut self.tx[slot_idx];
        slot.name = sockaddr_storage_of(peer);
        slot.iovs_used = batch.len();
        slot.last_total = batch.iter().map(|(_, b)| b.len()).sum();
        slot.last_run = batch.len();
        let total: usize = batch.iter().map(|(_, b)| b.len()).sum();
        slot.data.clear();
        slot.data.reserve(total);
        let mut off = 0usize;
        for (k, (_, bytes)) in batch.iter().enumerate() {
            slot.data.extend_from_slice(bytes);
            slot.iovs[k].iov_base = unsafe { slot.data.as_ptr().add(off) } as *mut libc::c_void;
            slot.iovs[k].iov_len = bytes.len();
            off += bytes.len();
        }
        let cmsg_ptr = slot.cmsg.as_mut_ptr() as *mut libc::cmsghdr;
        slot.hdr = libc::msghdr {
            msg_name: &mut slot.name as *mut libc::sockaddr_storage as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: slot.iovs.as_mut_ptr(),
            msg_iovlen: batch.len() as libc::size_t,
            msg_control: if gso {
                cmsg_ptr as *mut libc::c_void
            } else {
                std::ptr::null_mut()
            },
            msg_controllen: if gso {
                (unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) }) as usize
            } else {
                0
            },
            msg_flags: 0,
        };
        if gso {
            let seg = batch[0].1.len() as u16;
            unsafe {
                (*cmsg_ptr).cmsg_len =
                    libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as usize;
                (*cmsg_ptr).cmsg_level = IPPROTO_UDP;
                (*cmsg_ptr).cmsg_type = UDP_SEGMENT;
                std::ptr::copy_nonoverlapping(
                    seg.to_ne_bytes().as_ptr(),
                    libc::CMSG_DATA(cmsg_ptr),
                    2,
                );
            }
        }
        let entry = io_uring::opcode::SendMsg::new(self.fd, &slot.hdr as *const libc::msghdr)
            .build()
            .user_data(self.send_user_data | slot_idx as u64);
        // SAFETY: `slot.hdr`, `slot.name`, `slot.iovs`, `slot.cmsg`, and
        // `slot.data` remain alive and unmoved until the SendMsg CQE arrives
        // (or `Drop` drains `tx_pending`).
        if !unsafe { self.ring.push_for(laneio::DOMAIN_NETWORK, entry) } {
            self.tx_free.push(slot_idx as u32);
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "submission queue full",
            ));
        }
        self.tx_pending += 1;
        self.tx_unsent += 1;
        Ok(())
    }
}
