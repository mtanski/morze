//! A bearer wrapper that drops datagrams on a fixed schedule: the
//! shared loss injector for the recovery and ring-accounting tests.
//!
//! Deterministic, no randomness. RX: every datagram the inner bearer
//! yields counts as seen, and the k-th is swallowed when
//! `k % every_rx == 0`. TX: every datagram the upper layer hands over
//! counts as seen -- on `send`, `send_batch` and `send_gathers` alike,
//! the unit is the datagram, so the loss rate does not depend on how
//! sends are grouped -- and the k-th is reported as sent without
//! reaching the inner bearer. A period of 0 never drops. RX and TX
//! have separate periods and separate counters.
//!
//! Every `Bearer` method is forwarded: a default here would silently
//! turn a ring bearer back into a copying one (`zero_copy_recv`,
//! `poll_recv_owned`), free its slots userspace-side only
//! (`recycle_owned`, `frame_recycle_queue`: the deaf-ring leak), or
//! zero the diagnostics the tests fail on (`ring_buffers`,
//! `rx_errors`, `rearm_failures`, `tx_failed`).

#![allow(dead_code)] // binaries that include support without loss tests

use std::io;

use shinkansen::bearer::{Bearer, OwnedRecv, RecycleQueue};

pub struct Lossy<B: Bearer> {
    inner: B,
    every_rx: usize,
    every_tx: usize,
    rx_seen: u64,
    rx_dropped: u64,
    tx_seen: u64,
    tx_dropped: u64,
}

impl<B: Bearer> Lossy<B> {
    /// Wrap `inner`, swallowing every `every_rx`-th received and every
    /// `every_tx`-th sent datagram; a period of 0 never drops.
    pub fn new(inner: B, every_rx: usize, every_tx: usize) -> Self {
        Self {
            inner,
            every_rx,
            every_tx,
            rx_seen: 0,
            rx_dropped: 0,
            tx_seen: 0,
            tx_dropped: 0,
        }
    }

    pub fn inner(&self) -> &B {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut B {
        &mut self.inner
    }

    /// Datagrams the inner bearer yielded that were swallowed.
    pub fn rx_dropped(&self) -> u64 {
        self.rx_dropped
    }

    /// Datagrams the upper layer handed over that never reached the
    /// inner bearer.
    pub fn tx_dropped(&self) -> u64 {
        self.tx_dropped
    }

    /// Datagrams the inner bearer yielded, swallowed included.
    pub fn rx_seen(&self) -> u64 {
        self.rx_seen
    }

    /// Datagrams the upper layer handed over, swallowed included.
    pub fn tx_seen(&self) -> u64 {
        self.tx_seen
    }

    /// Count one yielded datagram; true (and counted) when it is
    /// swallowed.
    fn drop_rx(&mut self) -> bool {
        self.rx_seen += 1;
        if self.every_rx != 0 && self.rx_seen.is_multiple_of(self.every_rx as u64) {
            self.rx_dropped += 1;
            return true;
        }
        false
    }

    /// Count one handed-over datagram; true (and counted) when it is
    /// swallowed.
    fn drop_tx(&mut self) -> bool {
        self.tx_seen += 1;
        if self.every_tx != 0 && self.tx_seen.is_multiple_of(self.every_tx as u64) {
            self.tx_dropped += 1;
            return true;
        }
        false
    }

    /// Complete a partly swallowed batch as fully sent: the survivors
    /// go to the inner bearer in one call, the swallowed ones count as
    /// accepted (to the sender they left: wire loss).
    fn forward_rest<T>(
        &mut self,
        offered: usize,
        kept: &[T],
        send: impl FnOnce(&mut B, &[T]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if kept.is_empty() {
            return Ok(offered);
        }
        Ok(send(&mut self.inner, kept)? + (offered - kept.len()))
    }
}

impl<B: Bearer> Bearer for Lossy<B> {
    type Peer = B::Peer;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        if self.drop_tx() {
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize> {
        if self.every_tx == 0 {
            self.tx_seen += batch.len() as u64;
            return self.inner.send_batch(batch);
        }
        let mut kept = Vec::with_capacity(batch.len());
        for (peer, bytes) in batch {
            if !self.drop_tx() {
                kept.push((peer.clone(), *bytes));
            }
        }
        self.forward_rest(batch.len(), &kept, |b, k| b.send_batch(k))
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> io::Result<usize> {
        if self.drop_tx() {
            return Ok(1);
        }
        self.inner.send_gather(peer, header, body)
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> io::Result<usize> {
        if self.every_tx == 0 {
            self.tx_seen += items.len() as u64;
            return self.inner.send_gathers(peer, items);
        }
        let mut kept = Vec::with_capacity(items.len());
        for (header, body) in items {
            if !self.drop_tx() {
                kept.push((*header, body.clone()));
            }
        }
        self.forward_rest(items.len(), &kept, |b, k| b.send_gathers(peer, k))
    }

    fn submit_tx(&mut self) -> io::Result<()> {
        self.inner.submit_tx()
    }

    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let Some((n, peer)) = self.inner.poll_recv(buf)? else {
            return Ok(None);
        };
        if self.drop_rx() {
            return Ok(None);
        }
        Ok(Some((n, peer)))
    }

    fn zero_copy_recv(&self) -> bool {
        self.inner.zero_copy_recv()
    }

    fn poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>> {
        let Some((h, peer)) = self.inner.poll_recv_owned()? else {
            return Ok(None);
        };
        if self.drop_rx() {
            // The swallowed handle's slot must go back: a dropped
            // OwnedRecv whose slot is not returned frees it
            // userspace-side only, and with every slot leaked that way
            // the kernel ring has no buffer left (userspace_free=256,
            // kernel_usable=0: deaf).
            self.inner.recycle_owned(h);
            return Ok(None);
        }
        Ok(Some((h, peer)))
    }

    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }

    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        self.inner.capabilities()
    }

    /// What reached the wire: swallowed datagrams are in `tx_dropped`.
    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    /// What the inner bearer yielded, swallowed included (`rx_seen`).
    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }

    fn gso_stats(&self) -> (usize, usize, usize, usize) {
        self.inner.gso_stats()
    }

    fn tx_failed(&self) -> (u64, i32, usize, usize) {
        self.inner.tx_failed()
    }

    fn ring_buffers(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ring_buffers()
    }

    fn rx_errors(&self) -> (u64, i32) {
        self.inner.rx_errors()
    }

    fn rearm_failures(&self) -> (u64, i32) {
        self.inner.rearm_failures()
    }

    fn recycle_lock_missed(&self) -> u64 {
        self.inner.recycle_lock_missed()
    }

    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }

    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }

    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}
