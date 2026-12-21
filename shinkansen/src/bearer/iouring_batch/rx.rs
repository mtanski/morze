//! Multishot receive, buffer-ring publishing/recycling, completion reaping,
//! and timed wait for [`BatchIoUring`].

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;

use laneio::enters;
use reactor_core::buf::BufArena;
use reactor_core::trace;
use reactor_core::trace::Ev;

use super::{parse_sockaddr, BatchIoUring};

/// Fill entry `tail % ring_entries` for `bid` and publish the new
/// tail with release ordering.
pub(super) fn publish(
    arena: &BufArena,
    buf_len: usize,
    bid: u16,
    tail: u16,
    ring_entries: usize,
) {
    let entries = arena.prefix_ptr().cast::<io_uring::types::BufRingEntry>();
    let e = unsafe { &mut *entries.add((tail as usize) % ring_entries) };
    let start = unsafe { arena.prefix_ptr().add(arena.prefix_len() + bid as usize * buf_len) };
    e.set_addr(start as u64);
    e.set_len(buf_len as u32);
    e.set_bid(bid);
    unsafe { io_uring::types::BufRingEntry::publish_tail(entries, tail.wrapping_add(1)) };
}

impl BatchIoUring {
    fn arm_multishot(&mut self) -> io::Result<()> {
        match self.arm_multishot_inner() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.rearm_failed += 1;
                self.rearm_errno = e.raw_os_error().unwrap_or(0);
                Err(e)
            }
        }
    }

    fn arm_multishot_inner(&mut self) -> io::Result<()> {
        if self.multishot_state.is_queued() && self.ring.sq_len() == 0 {
            self.multishot_state = self.multishot_state.on_submit_ok();
            self.tx_unsent = 0;
            return Ok(());
        }
        if !self.multishot_state.is_queued() {
            let entry = io_uring::opcode::RecvMsgMulti::new(
                self.fd,
                self.recv_msghdr.as_ref() as *const libc::msghdr,
                self.bgid,
            )
            .build()
            .user_data(self.recv_user_data);
            // SAFETY: `self.recv_msghdr`, `self.recv_name`, `self.recv_iov`,
            // `self.arena`, and `self.fd` are owned by `self` behind
            // `ManuallyDrop` and are only dropped after RX completion/cancel.
            if !unsafe { self.ring.push_for(laneio::DOMAIN_NETWORK, entry) } {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "submission queue full",
                ));
            }
            self.multishot_state = self.multishot_state.on_push_ok();
        }
        self.ring.submit_at(enters::ARM_MULTISHOT)?;
        self.multishot_state = self.multishot_state.on_submit_ok();
        self.tx_unsent = 0;
        Ok(())
    }

    /// Arm the RX multishot on the thread that owns this bearer.
    pub fn arm_receive_on_owner(&mut self) -> io::Result<()> {
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        Ok(())
    }

    /// Republish released owned-receive slots to the kernel ring.
    fn drain_recycle(&mut self) {
        while let Some(buf) = self.recycle.pop_front() {
            self.return_buf(buf);
        }
        if !self.drop_queue.is_empty() {
            let dq = self.drop_queue.clone();
            dq.drain_with(|buf| self.return_buf(buf));
        }
    }

    /// Return one buffer to the ring: free it and publish it in a single step.
    fn return_buf(&mut self, buf: reactor_core::buf::Buf) {
        let bid = buf.bid();
        drop(buf);
        self.slots.on_return(bid);
        if self.slots.on_publish(bid) {
            publish(&self.arena, self.buf_len, bid, self.tail, self.rx_buffers);
            self.tail = self.tail.wrapping_add(1);
        } else if let Some(t) = &self.trace {
            trace!(t, Ev::Slot, 0, bid as u64, 1);
        }
    }

    /// Same return + gated publish as `return_buf`, for a just-reaped buffer.
    fn republish(&mut self, bid: u16) {
        self.slots.on_return(bid);
        if self.slots.on_publish(bid) {
            publish(&self.arena, self.buf_len, bid, self.tail, self.rx_buffers);
            self.tail = self.tail.wrapping_add(1);
        } else if let Some(t) = &self.trace {
            trace!(t, Ev::Slot, 0, bid as u64, 1);
        }
    }

    /// Reap every pending completion non-blockingly.
    pub(super) fn reap(&mut self) -> io::Result<()> {
        self.cnt_reaps += 1;
        if self.cnt_reaps >= 256 {
            self.flush_counters();
        }
        let has_taskrun_flag = self.ring.has_taskrun_flag();
        let needs_flush = self.ring.with(|io| {
            io.completion().is_empty()
                && (!has_taskrun_flag
                    || io.submission().taskrun()
                    || io.submission().cq_overflow())
        });
        if needs_flush {
            if self.ring.submit_at(enters::REAP_FLUSH).is_err() {
                self.reap_kick_failed += 1;
            } else {
                self.tx_unsent = 0;
            }
        }
        if self.tx_unsent > 0 && self.ring.sq_len() == 0 {
            self.tx_unsent = 0;
        }
        self.drain_recycle();
        self.cqe_scratch.clear();
        self.ring
            .take_with_flags(laneio::DOMAIN_NETWORK, &mut self.cqe_scratch);
        let parked = self.cqe_scratch.len();
        self.ring.with(|io| {
            for cqe in io.completion() {
                self.cqe_scratch
                    .push((cqe.user_data(), cqe.result(), cqe.flags()));
            }
        });
        let newly_reaped = self.cqe_scratch.len() - parked;
        if newly_reaped > 0 {
            self.ring.cqes_add(newly_reaped as u64);
        }
        let mut stopped = false;
        let mut n_cqes = 0u64;
        let mut replays: Vec<u16> = Vec::new();
        let cqes = std::mem::take(&mut self.cqe_scratch);
        for &(user_data, result, flags) in cqes.iter() {
            if user_data & !0xFFFF == self.send_user_data {
                let slot = (user_data & 0xFFFF) as usize;
                if slot < self.tx_slots {
                    if result < 0 {
                        self.tx_failed += 1;
                        self.tx_failed_errno = result.checked_neg().unwrap_or(libc::EIO);
                        let s = &self.tx[slot];
                        self.tx_failed_total = s.last_total;
                        self.tx_failed_run = s.last_run;
                        if let Some(t) = &self.trace {
                            trace!(
                                t,
                                Ev::Tx,
                                0,
                                self.tx_failed_total as u64,
                                self.tx_failed_errno as u64
                            );
                        }
                    }
                    self.tx[slot].bodies.clear();
                    self.tx_free.push(slot as u32);
                } else if result < 0 {
                    self.tx_failed += 1;
                    self.tx_failed_errno = result.checked_neg().unwrap_or(libc::EIO);
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Tx, 0, 0, self.tx_failed_errno as u64);
                    }
                }
                self.tx_pending = self.tx_pending.saturating_sub(1);
                n_cqes += 1;
                continue;
            }
            if user_data != self.recv_user_data {
                self.ring.park_with_flags(user_data, result, flags);
                continue;
            }
            let res = result;
            n_cqes += 1;
            match io_uring::cqueue::buffer_select(flags) {
                Some(bid) if res >= 0 => {
                    let bid = bid as usize;
                    let buf = if bid >= self.rx_buffers {
                        self.slots.unposted_completions += 1;
                        None
                    } else if self.slots.on_completion(bid as u16) {
                        match self.arena.take_bid(bid as u16) {
                            Some(b) => Some(b),
                            None => {
                                self.take_mismatch += 1;
                                None
                            }
                        }
                    } else {
                        None
                    };
                    match buf {
                        Some(mut b) => {
                            b.set_len(res as usize);
                            match io_uring::types::RecvMsgOut::parse(
                                b.as_slice(),
                                &self.recv_msghdr,
                            ) {
                                Ok(out) => {
                                    if out.flags() & (libc::MSG_TRUNC as u32) != 0 {
                                        self.rx_errno = libc::EMSGSIZE;
                                        let bid = b.bid();
                                        drop(b);
                                        replays.push(bid);
                                        if !io_uring::cqueue::more(flags) {
                                            stopped = true;
                                        }
                                        continue;
                                    }
                                    let peer = parse_sockaddr(out.name_data());
                                    let payload_len = out.payload_data().len();
                                    let payload_off = out.payload_data().as_ptr() as usize
                                        - b.as_slice().as_ptr() as usize;
                                    b.set_len(payload_off + payload_len);
                                    match peer {
                                        Some(peer) => {
                                            self.ready.push_back((b, payload_off, payload_len, peer))
                                        }
                                        None => {
                                            let bid = b.bid();
                                            drop(b);
                                            replays.push(bid);
                                        }
                                    }
                                }
                                Err(()) => {
                                    let bid = b.bid();
                                    drop(b);
                                    replays.push(bid);
                                }
                            }
                        }
                        None if bid >= self.rx_buffers => {}
                        None => {}
                    }
                }
                _ => {
                    if res < 0 {
                        let err =
                            io::Error::from_raw_os_error(res.checked_neg().unwrap_or(libc::EIO));
                        if err.raw_os_error() == Some(libc::ENOBUFS) {
                            self.rx_enobufs += 1;
                            if let Some(t) = &self.trace {
                                trace!(t, Ev::Rx, 0, 0, 105);
                            }
                        } else {
                            self.rx_errno = err.raw_os_error().unwrap_or(0);
                        }
                    }
                }
            }
            if !io_uring::cqueue::more(flags) {
                stopped = true;
            }
        }
        self.cqe_scratch = cqes;
        for bid in replays {
            self.republish(bid);
        }
        if n_cqes != 0 {
            self.counters
                .cqes_reaped
                .fetch_add(n_cqes, Ordering::Relaxed);
        }
        if stopped {
            if !self.multishot_state.is_queued() || self.ring.sq_len() == 0 {
                self.multishot_state = self.multishot_state.on_stopped();
            }
            self.arm_multishot()?;
        }
        Ok(())
    }

    pub fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, SocketAddr)>> {
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        self.drain_recycle();
        if self.ready.is_empty() {
            self.reap()?;
        }
        let Some((b, start, len, peer)) = self.ready.pop_front() else {
            self.cnt_empty += 1;
            if self.cnt_empty >= 256 {
                self.flush_counters();
            }
            return Ok(None);
        };
        let bid = b.bid();
        self.slots.on_handout(bid);
        if len > buf.len() {
            self.rx_errno = libc::EMSGSIZE;
            drop(b);
            self.republish(bid);
            self.cnt_empty += 1;
            if self.cnt_empty >= 256 {
                self.flush_counters();
            }
            return Ok(None);
        }
        buf[..len].copy_from_slice(&b.as_slice()[start..start + len]);
        drop(b);
        self.republish(bid);
        self.received += 1;
        self.cnt_served += 1;
        if self.cnt_served >= 256 {
            self.flush_counters();
        }
        Ok(Some((len, peer)))
    }

    /// Zero-copy receive: hand the ring buffer itself to the caller.
    pub fn poll_recv_owned(
        &mut self,
    ) -> io::Result<Option<(crate::bearer::OwnedRecv, SocketAddr)>> {
        if self.multishot_state.needs_arm() {
            self.arm_multishot()?;
        }
        self.drain_recycle();
        if self.ready.is_empty() {
            self.reap()?;
        } else {
            self.since_reap += 1;
            if self.since_reap >= 32 {
                self.since_reap = 0;
                self.reap()?;
            }
        }
        let Some((b, start, _len, peer)) = self.ready.pop_front() else {
            self.cnt_empty += 1;
            if self.cnt_empty >= 256 {
                self.flush_counters();
            }
            return Ok(None);
        };
        self.slots.on_handout(b.bid());
        let mut owned = crate::bearer::OwnedRecv::new_at(b, start);
        owned.set_recycle_queue(self.drop_queue.clone());
        self.received += 1;
        self.cnt_served += 1;
        if self.cnt_served >= 256 {
            self.flush_counters();
        }
        Ok(Some((owned, peer)))
    }

    /// Block until at least one completion lands or `cap_us` expires.
    pub fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.coalesce_wait = true;
        self.tx_unsent = 0;
        let res = self.ring.wait_at(1, cap_us, enters::BEARER_WAIT);
        self.coalesce_wait = false;
        res
    }

    /// Reap the CQ once without serving receives.
    pub fn reap_foreign(&mut self) -> io::Result<()> {
        self.reap()
    }
}
