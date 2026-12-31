//! Lane reactor poll task (`LaneTask`), metrics flush, RDMA polling, and quiesce.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::reactor::trace::{Ev, TraceRing};

use super::{SPIN_ROUNDS_AFTER_WORK, STALL_ROUNDS};
use crate::{
    cluster_caps, FsBackend, SNODE_CTR_BYTES_IN, SNODE_CTR_BYTES_OUT, SNODE_CTR_ERRORS,
    SNODE_CTR_GETS, SNODE_CTR_OPS, SNODE_CTR_PUTS, SNODE_CTR_STALLS, SNODE_GAUGE_IN_FLIGHT,
    SNODE_GAUGE_STORAGE_PRESSURE_PCT,
};

pub(crate) struct LaneTask<B: FsBackend + ?Sized, T: Bearer> {
    pub(crate) server: Session<T>,
    pub(crate) fs: Arc<B>,
    pub(crate) fence: Option<Arc<cluster_caps::LaneEpochFence>>,
    pub(crate) shared_epoch: Option<Arc<AtomicU64>>,
    pub(crate) metrics: Option<morze_metrics::LaneMetricsWriter>,
    pub(crate) logger: Option<morze_logging::LaneLogger>,
    // Declared before `rdma_lane` so any pending `PollAdd` is canceled before the CQ fd drops.
    pub(crate) rdma_poll_fd: Option<laneio::ArmedFd>,
    pub(crate) rdma_lane: Option<Arc<crate::rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
    pub(crate) rdma_completions_buf: Vec<crate::rdma_lane::RdmaCompletion>,
    pub(crate) disconnected_peers_buf: Vec<u64>,
    pub(crate) profile: bool,
    pub(crate) lane: usize,
    pub(crate) trace: Option<Arc<TraceRing>>,
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) finished: Arc<AtomicBool>,
    pub(crate) outcome: Arc<OnceLock<Result<(), String>>>,
    pub(crate) census: Arc<OnceLock<String>>,
    pub(crate) stalls: Arc<AtomicU64>,
    pub(crate) busy_ns: Arc<AtomicU64>,
    pub(crate) idle_ns: Arc<AtomicU64>,
    pub(crate) rounds_with_work: Arc<AtomicU64>,
    pub(crate) rounds_idle: Arc<AtomicU64>,
    pub(crate) rx_errors: Arc<AtomicU64>,
    pub(crate) tx_failed: Arc<AtomicU64>,
    pub(crate) busy_acc_ns: u64,
    pub(crate) idle_acc_ns: u64,
    pub(crate) rounds_work_acc: u64,
    pub(crate) rounds_idle_acc: u64,
    pub(crate) stall_rounds: u32,
    pub(crate) stall_reported: bool,
    pub(crate) events_buf: Vec<shinkansen::rpc::dispatch::Event>,
    pub(crate) completions_buf: Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)>,
    pub(crate) spin_rounds: u32,
    pub(crate) lane_rounds: u64,
    pub(crate) prev_served: u64,
    pub(crate) prev_empty: u64,
    pub(crate) prev_claim: u64,
    pub(crate) prev_claimed: u64,
    pub(crate) prev_cqes: u64,
    pub(crate) prev_reaps: u64,
    pub(crate) prev_events: u64,
    pub(crate) prev_handled: u64,
    pub(crate) prev_metrics_handled: u64,
    pub(crate) prev_metrics_puts: u64,
    pub(crate) prev_metrics_put_bytes: u64,
    pub(crate) prev_metrics_gets: u64,
    pub(crate) prev_metrics_get_bytes: u64,
    pub(crate) prev_metrics_errors: u64,
    pub(crate) idle_flush_rounds: u32,
}

impl<B: FsBackend + ?Sized, T: Bearer> shinkansen::reactor::PollTask for LaneTask<B, T> {
    fn poll(&mut self, now: u64) -> shinkansen::reactor::TaskStatus {
        if self.stop.load(Ordering::Relaxed) {
            self.busy_ns.store(self.busy_acc_ns, Ordering::Relaxed);
            self.idle_ns.store(self.idle_acc_ns, Ordering::Relaxed);
            self.rounds_with_work
                .store(self.rounds_work_acc, Ordering::Relaxed);
            self.rounds_idle
                .store(self.rounds_idle_acc, Ordering::Relaxed);
            let result = self.quiesce_and_drain(now).map_err(|e| e.to_string());
            self.update_lane_metrics(true);
            if let Some(log) = self.logger.as_mut() {
                log.flush_dropped();
            }
            self.rx_errors
                .store(self.server.bearer_ref().rx_errors().0, Ordering::Relaxed);
            self.tx_failed
                .store(self.server.bearer_ref().tx_failed().0, Ordering::Relaxed);
            let _ = self.outcome.set(result);
            self.finished.store(true, Ordering::Relaxed);
            return shinkansen::reactor::TaskStatus::Done;
        }

        let round_start = std::time::Instant::now();

        if let (Some(shared), Some(fence)) = (&self.shared_epoch, &self.fence) {
            let ep = shared.load(Ordering::Acquire);
            let installed = fence.installed();
            if ep != cluster_caps::FENCE_UNINITIALIZED
                && (installed == cluster_caps::FENCE_UNINITIALIZED || ep > installed)
            {
                let _ = fence.install(ep);
            }
        }

        self.server
            .set_storage_pressure_pct(self.fs.storage_pressure_pct());
        self.events_buf.clear();
        self.server.poll_into(now, &mut self.events_buf);
        let pumped = self.server.tx_flushed();

        self.fs.drain_completions_into(&mut self.completions_buf);
        let mut disk_tickets_done = self.completions_buf.len() as u64;
        if !self.completions_buf.is_empty() {
            self.server.begin_batched_sends();
            let mut batched = 0u32;
            for (pk, rid, reply) in self.completions_buf.drain(..) {
                if matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                    continue;
                }
                self.server
                    .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                batched += 1;
                if batched >= 32 {
                    self.server.end_batched_sends();
                    self.server.begin_batched_sends();
                    batched = 0;
                }
            }
            self.server.end_batched_sends();
        }

        if let Err(err) = self.fs.flush() {
            self.stalls.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter(SNODE_CTR_STALLS);
                m.inc_counter(SNODE_CTR_ERRORS);
            }
            if let Some(log) = self.logger.as_mut() {
                let errno = err.raw_os_error().unwrap_or(-1) as i64;
                let msg = format!("lane fs.flush failed: {err}");
                log.error(
                    shinkansen::reactor::now_us(),
                    morze_logging::TAG_SYSTEM,
                    0,
                    self.lane as u64,
                    errno,
                    0,
                    &msg,
                );
            }
            if err.kind() != io::ErrorKind::WouldBlock {
                self.fs.fail_parked_on_flush_error(&err);
                self.fs.drain_completions_into(&mut self.completions_buf);
                disk_tickets_done += self.completions_buf.len() as u64;
                if !self.completions_buf.is_empty() {
                    self.server.begin_batched_sends();
                    for (pk, rid, reply) in self.completions_buf.drain(..) {
                        if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                            self.server
                                .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                        }
                    }
                    self.server.end_batched_sends();
                }
            }
        }

        if self.fs.has_completions() {
            self.fs.drain_completions_into(&mut self.completions_buf);
            disk_tickets_done += self.completions_buf.len() as u64;
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
        }
        if let Some(ref rdma) = self.rdma_lane {
            self.server
                .drain_evicted_peers_into(&mut self.disconnected_peers_buf);
            for &peer_key in &self.disconnected_peers_buf {
                rdma.evict_peer_qps(peer_key);
            }
        }
        disk_tickets_done += self.poll_and_complete_rdma(now);

        let productive = !self.events_buf.is_empty();
        if productive || disk_tickets_done > 0 {
            self.stall_rounds = 0;
            self.stall_reported = false;
        } else {
            let (parked, queued) = match self.server.bearer_ref().shared_ring() {
                Some(ring) => (ring.parked(), ring.queued()),
                None => (false, false),
            };
            let tickets = self.fs.tickets_in_flight();
            if parked || queued || tickets > 0 {
                self.stall_rounds += 1;
                if self.stall_rounds >= STALL_ROUNDS && !self.stall_reported {
                    self.stall_reported = true;
                    let bits = (parked as u64)
                        | ((queued as u64) << 1)
                        | (((tickets > 0) as u64) << 2);
                    self.stalls.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter(SNODE_CTR_STALLS);
                    }
                    if let Some(log) = self.logger.as_mut() {
                        log.warn(
                            shinkansen::reactor::now_us(),
                            morze_logging::TAG_SYSTEM,
                            self.stall_rounds as u64,
                            self.lane as u64,
                            bits as i64,
                            0,
                            "lane stall episode detected",
                        );
                    }
                    if let Some(t) = &self.trace {
                        t.rec(Ev::Stall, 0, self.stall_rounds as u64, bits);
                    }
                }
            } else {
                self.stall_rounds = 0;
                self.stall_reported = false;
            }
        }

        if self.profile {
            self.lane_rounds += 1;
            if self.lane_rounds.is_multiple_of(1000) {
                let ns = self.server.stage_ns_drain();
                let m = self.server.bearer_ref().metrics();
                let served = m[0];
                let empty = m[1];
                let (ds, de, dc, dcl, dcs, dr) = (
                    served.saturating_sub(self.prev_served),
                    empty.saturating_sub(self.prev_empty),
                    m[2].saturating_sub(self.prev_claim),
                    m[3].saturating_sub(self.prev_claimed),
                    m[4].saturating_sub(self.prev_cqes),
                    m[5].saturating_sub(self.prev_reaps),
                );
                let poll_calls = ds + de;
                let disk_stats = self.fs.stats_line();
                let extra = if disk_stats.is_empty() {
                    String::new()
                } else {
                    format!(" | {disk_stats}")
                };
                let (tx_failed, tx_failed_errno, tx_failed_total, tx_failed_run) =
                    self.server.bearer_ref().tx_failed();
                let (rb_ready, rb_recycle, rb_dropq, rb_free, rb_kernel) =
                    self.server.bearer_ref().ring_buffers();
                let (rx_enobufs, rx_errno) = self.server.bearer_ref().rx_errors();
                let (rearm_failed, rearm_errno) = self.server.bearer_ref().rearm_failures();
                let lane_ops = self.server.handled();
                let busy_us_op = if lane_ops > 0 {
                    self.busy_acc_ns as f64 / 1000.0 / lane_ops as f64
                } else {
                    0.0
                };
                let acc_total = self.busy_acc_ns + self.idle_acc_ns;
                let idle_pct = if acc_total > 0 {
                    100.0 * self.idle_acc_ns as f64 / acc_total as f64
                } else {
                    0.0
                };
                if let Some(log) = self.logger.as_mut() {
                    let msg = format!(
                        "lane {lane} rounds={rounds} | served={ds} polls={poll_calls} depth={dc} claimed={dcl} cqes={dcs} reaps={dr} events={} handled={} | in_flight={} dedup={} resends={} adv={} | stage: handler={}ns dedup={}ns reply={}ns{extra} | tx: refused={} failed={tx_failed} errno={tx_failed_errno} rej_bytes={tx_failed_total} rej_segs={tx_failed_run} | rxbuf: ready={rb_ready} recycle={rb_recycle} dropq={rb_dropq} free={rb_free} kernel={rb_kernel} | rx: enobufs={rx_enobufs} errno={rx_errno} rearm_failed={rearm_failed} rearm_errno={rearm_errno} | busy={busy_us_op:.2}us/op idle={idle_pct:.1}%",
                        self.server.events_emitted().saturating_sub(self.prev_events),
                        self.server.handled().saturating_sub(self.prev_handled),
                        self.server.small_in_flight(),
                        self.server.dedup_len(),
                        self.server.resends_sent(),
                        self.server.advertised_smalls_min(),
                        ns[3],
                        ns[4],
                        ns[5],
                        self.server.tx_refused,
                        lane = self.lane,
                        rounds = self.lane_rounds,
                    );
                    log.info(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        self.lane_rounds,
                        self.lane as u64,
                        0,
                        0,
                        &msg,
                    );
                }
                self.prev_served = served;
                self.prev_empty = empty;
                self.prev_claim = m[2];
                self.prev_claimed = m[3];
                self.prev_cqes = m[4];
                self.prev_reaps = m[5];
                self.prev_events = self.server.events_emitted();
                self.prev_handled = self.server.handled();
            }
        }

        let mut did_submit = false;
        let mut coalesce_wait = false;
        if let Some(ring) = self.server.bearer_ref().shared_ring() {
            if ring.queued() {
                if (pumped > 0 || disk_tickets_done > 0)
                    && self.fs.tickets_in_flight() == 0
                    && ring.queued_of(laneio::DOMAIN_DEVICE) == 0
                    && !ring.parked()
                    && !self.server.has_tx_backlog()
                {
                    coalesce_wait = true;
                } else {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                    did_submit = true;
                }
            }
        }

        let did_work = productive || disk_tickets_done > 0 || did_submit || pumped > 0;
        self.update_lane_metrics(did_work);
        if let Some(log) = self.logger.as_mut() {
            if did_work || self.idle_flush_rounds == 0 {
                log.flush_dropped();
            }
        }
        let work_end = std::time::Instant::now();
        if did_work {
            self.busy_acc_ns += (work_end - round_start).as_nanos() as u64;
            self.rounds_work_acc += 1;
        } else {
            self.rounds_idle_acc += 1;
        }
        let idle_start = if did_work { work_end } else { round_start };

        if coalesce_wait {
            self.spin_rounds = 0;
            let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
        } else if did_work {
            self.spin_rounds = SPIN_ROUNDS_AFTER_WORK;
        } else if self.spin_rounds > 0 {
            self.spin_rounds -= 1;
        } else {
            let ring = self.server.bearer_ref().shared_ring();
            let owed = self.server.has_tx_backlog()
                || match &ring {
                    Some(ring) => ring.has_pending() || ring.queued(),
                    None => false,
                };
            if !owed {
                debug_assert!(
                    !self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .is_some_and(|r| r.queued()),
                    "wait_only_when_idle violated: blocking wait with SQEs queued on the lane ring"
                );
                let should_park = match self.fs.prepare_park() {
                    Ok(false) => false,
                    Ok(true) => true,
                    Err(_) => true,
                };
                if should_park {
                    let rdma_inflight = self
                        .rdma_lane
                        .as_ref()
                        .is_some_and(|r| r.inflight_count() > 0);
                    let mut skip_wait = false;
                    if rdma_inflight {
                        if let Some(ref rdma) = self.rdma_lane {
                            let _ = rdma.arm_cq_notify();
                        }
                        if let Some(pf) = self.rdma_poll_fd.as_mut() {
                            pf.ensure_armed();
                        }
                        if let Some(r) = self.server.bearer_ref().shared_ring() {
                            if r.queued() {
                                let _ = r.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                            }
                        }
                        if self.poll_and_complete_rdma(now) > 0 {
                            skip_wait = true;
                        }
                    }
                    if !skip_wait {
                        let wait_us = if self.fs.tickets_in_flight() > 0 || rdma_inflight {
                            200
                        } else {
                            1_000
                        };
                        let _ = self.server.bearer_ref_mut().wait_for_completion(wait_us);
                        if let Some(pf) = self.rdma_poll_fd.as_mut() {
                            if pf.drain_cqes() {
                                if let Some(ref rdma) = self.rdma_lane {
                                    let _ = rdma.drain_cq_events();
                                }
                            }
                        }
                    }
                    self.fs.finish_park();
                }
            }
        }

        self.idle_acc_ns += (std::time::Instant::now() - idle_start).as_nanos() as u64;
        shinkansen::reactor::TaskStatus::Ready
    }
}

impl<B: FsBackend + ?Sized, T: Bearer> LaneTask<B, T> {
    fn poll_and_complete_rdma(&mut self, now: u64) -> u64 {
        let Some(ref rdma) = self.rdma_lane else {
            return 0;
        };
        self.rdma_completions_buf.clear();
        match rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
            Ok(n) if n > 0 => {
                self.server.begin_batched_sends();
                for c in self.rdma_completions_buf.drain(..) {
                    let peer_key = c.peer_key;
                    let request_id = c.request_id;
                    let reply = rdma.complete_rdma_op(c, &*self.fs);
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server.complete_by_key(
                            peer_key,
                            request_id,
                            reply,
                            now,
                            &mut self.events_buf,
                        );
                    }
                }
                self.server.end_batched_sends();
                n as u64
            }
            Ok(_) => 0,
            Err(err) => {
                self.stalls.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter(SNODE_CTR_STALLS);
                    m.inc_counter(SNODE_CTR_ERRORS);
                }
                if let Some(log) = self.logger.as_mut() {
                    let msg = format!("lane rdma poll_completions_into failed: {err}");
                    log.error(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        0,
                        self.lane as u64,
                        -1,
                        0,
                        &msg,
                    );
                }
                0
            }
        }
    }

    #[inline]
    fn update_lane_metrics(&mut self, did_work: bool) {
        let should_flush = if did_work {
            self.idle_flush_rounds = 0;
            true
        } else {
            self.idle_flush_rounds = self.idle_flush_rounds.wrapping_add(1);
            if self.idle_flush_rounds >= 64 {
                self.idle_flush_rounds = 0;
                true
            } else {
                false
            }
        };
        let Some(m) = self.metrics.as_mut() else {
            return;
        };
        let handled = self.server.handled();
        let d_handled = handled.saturating_sub(self.prev_metrics_handled);
        if d_handled > 0 {
            m.add_counter(SNODE_CTR_OPS, d_handled);
            self.prev_metrics_handled = handled;
        }
        let (puts, put_bytes, gets, get_bytes) = self.fs.payload_counters();
        let d_puts = puts.saturating_sub(self.prev_metrics_puts);
        let d_put_bytes = put_bytes.saturating_sub(self.prev_metrics_put_bytes);
        let d_gets = gets.saturating_sub(self.prev_metrics_gets);
        let d_get_bytes = get_bytes.saturating_sub(self.prev_metrics_get_bytes);
        if d_puts > 0 {
            m.add_counter(SNODE_CTR_PUTS, d_puts);
            self.prev_metrics_puts = puts;
        }
        if d_put_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_IN, d_put_bytes);
            self.prev_metrics_put_bytes = put_bytes;
        }
        if d_gets > 0 {
            m.add_counter(SNODE_CTR_GETS, d_gets);
            self.prev_metrics_gets = gets;
        }
        if d_get_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_OUT, d_get_bytes);
            self.prev_metrics_get_bytes = get_bytes;
        }
        let errors = self.server.errors() as u64;
        let d_errors = errors.saturating_sub(self.prev_metrics_errors);
        if d_errors > 0 {
            m.add_counter(SNODE_CTR_ERRORS, d_errors);
            self.prev_metrics_errors = errors;
        }
        m.set_gauge(
            SNODE_GAUGE_IN_FLIGHT,
            (self.server.small_in_flight() as u64).saturating_add(self.fs.tickets_in_flight()),
        );
        m.set_gauge(
            SNODE_GAUGE_STORAGE_PRESSURE_PCT,
            self.fs.storage_pressure_pct() as u64,
        );
        if should_flush {
            m.flush_to_shared();
        }
    }

    fn quiesce_and_drain(&mut self, now: u64) -> io::Result<()> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            self.fs.drain_completions_into(&mut self.completions_buf);
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
            self.fs.flush()?;
            if self.server.has_tx_backlog() {
                let _ = self.server.flush_tx();
            }
            let _ = self.server.bearer_ref_mut().reap_foreign();
            if let Some(ring) = self.server.bearer_ref().shared_ring() {
                if ring.queued() {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                }
            }
            if let Some(ref rdma) = self.rdma_lane {
                self.rdma_completions_buf.clear();
                match rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
                    Ok(n) if n > 0 => {
                        self.server.begin_batched_sends();
                        for c in self.rdma_completions_buf.drain(..) {
                            let peer_key = c.peer_key;
                            let request_id = c.request_id;
                            let reply = rdma.complete_rdma_op(c, &*self.fs);
                            if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                                self.server.complete_by_key(
                                    peer_key,
                                    request_id,
                                    reply,
                                    now,
                                    &mut self.events_buf,
                                );
                            }
                        }
                        self.server.end_batched_sends();
                    }
                    Ok(_) => {}
                    Err(err) => {
                        if let Some(m) = self.metrics.as_mut() {
                            m.inc_counter(SNODE_CTR_ERRORS);
                        }
                        if let Some(log) = self.logger.as_mut() {
                            let msg =
                                format!("lane quiesce rdma poll_completions_into failed: {err}");
                            log.error(
                                shinkansen::reactor::now_us(),
                                morze_logging::TAG_SYSTEM,
                                0,
                                self.lane as u64,
                                -1,
                                0,
                                &msg,
                            );
                        }
                        return Err(io::Error::other(format!(
                            "rdma poll_completions_into failed during quiesce: {err}"
                        )));
                    }
                }
            }
            let tx_backlog = self.server.has_tx_backlog();
            let rdma_inflight = self
                .rdma_lane
                .as_ref()
                .is_some_and(|r| r.inflight_count() > 0);
            let quiesced = match self.fs.quiesce() {
                Ok(()) if !tx_backlog && !rdma_inflight => Ok(()),
                Ok(()) if rdma_inflight => Err("rdma ops not drained".to_string()),
                Ok(()) => Err("tx backlog not drained".to_string()),
                Err(what) => Err(what.to_string()),
            };
            match quiesced {
                Ok(()) => {
                    let ring_line = self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .map(|ring| laneio::enters::json(&ring.enters_snapshot()))
                        .unwrap_or_default();
                    let _ = self.census.set(ring_line.clone());
                    if let Some(log) = self.logger.as_mut() {
                        let msg = format!(
                            "lane {} io_enters: {} | {}",
                            self.lane,
                            ring_line,
                            self.fs.stats_line()
                        );
                        log.info(
                            shinkansen::reactor::now_us(),
                            morze_logging::TAG_SYSTEM,
                            0,
                            self.lane as u64,
                            0,
                            0,
                            &msg,
                        );
                    }
                    return Ok(());
                }
                Err(what) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(io::Error::other(format!(
                            "lane did not quiesce within 10 s: {what}"
                        )));
                    }
                }
            }
            let should_park = match self.fs.prepare_park() {
                Ok(false) => false,
                Ok(true) => true,
                Err(_) => true,
            };
            if should_park {
                let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
                self.fs.finish_park();
            }
        }
    }
}
