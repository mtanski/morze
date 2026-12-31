//! Backend setup, bearer wrapping, lane spawning, and shutdown stats for `snode`.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;

use diskio::device::IoCounters;
use diskio::FlushPolicy;
use serde::Serialize;
use shinkansen::bearer::{
    raise_memlock, AfXdpBearer, BatchIoUring, Bearer, Capabilities, OwnedRecv, RecycleQueue,
    UmemConfig,
};
use snode::device_guard::lock_and_validate_extent_device;
use snode::{FsBackend, Lane, LaneConfig, MemFs, TestFs};

use crate::main_cli::{BearerKind, ResolvedConfig, SelectedBackend};
use crate::main_obs::Observability;

pub(crate) struct ConfiguredMtu<B> {
    pub(crate) inner: B,
    pub(crate) mtu: u32,
}

impl<B: Bearer> Bearer for ConfiguredMtu<B> {
    type Peer = B::Peer;
    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        self.inner.send(bytes, peer)
    }
    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        self.inner.send_batch(batch)
    }
    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        self.inner.send_gather(peer, header, body)
    }
    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        self.inner.send_gathers(peer, items)
    }
    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.inner.submit_tx()
    }
    fn deferred_submit(&mut self, on: bool) {
        self.inner.deferred_submit(on)
    }
    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        self.inner.poll_recv(buf)
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            path_mtu: self.mtu,
            ..self.inner.capabilities()
        }
    }
    fn poll_recv_owned(&mut self) -> std::io::Result<Option<(OwnedRecv, Self::Peer)>> {
        self.inner.poll_recv_owned()
    }
    fn recycle_owned(&mut self, h: OwnedRecv) {
        self.inner.recycle_owned(h)
    }
    fn frame_recycle_queue(&self) -> Option<RecycleQueue> {
        self.inner.frame_recycle_queue()
    }
    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }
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
    fn take_mismatch(&self) -> u64 {
        self.inner.take_mismatch()
    }
    fn slot_rejections(&self) -> (u64, u64, u64) {
        self.inner.slot_rejections()
    }
    fn recv_queue_bytes(&self) -> usize {
        self.inner.recv_queue_bytes()
    }
    fn recv_fill_permille(&self) -> u32 {
        self.inner.recv_fill_permille()
    }
    fn shared_ring(&self) -> Option<Arc<laneio::Ring>> {
        self.inner.shared_ring()
    }
    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        self.inner.wait_for_completion(cap_us)
    }
    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.inner.reap_foreign()
    }
    fn metrics(&self) -> [u64; 6] {
        self.inner.metrics()
    }
}

#[derive(Serialize)]
pub(crate) struct ReadyLine<'a> {
    pub(crate) bind: &'a str,
    pub(crate) backend: &'a str,
    pub(crate) flush: &'a str,
    pub(crate) lanes: usize,
    pub(crate) mtu: u32,
    pub(crate) verify_read_crc: bool,
    pub(crate) map_epoch: u64,
    pub(crate) pid: u32,
}

#[derive(Serialize)]
pub(crate) struct StatsLine<'a> {
    pub(crate) backend: &'a str,
    pub(crate) ring: &'a str,
    pub(crate) lanes: usize,
    pub(crate) puts: u64,
    pub(crate) put_bytes: u64,
    pub(crate) gets: u64,
    pub(crate) get_bytes: u64,
    pub(crate) dev_writes: u64,
    pub(crate) dev_write_bytes: u64,
    pub(crate) dev_reads: u64,
    pub(crate) dev_read_bytes: u64,
    pub(crate) dev_syncs: u64,
    pub(crate) attached_refusals: u64,
    pub(crate) stalls: u64,
    pub(crate) uptime_ms: f64,
    pub(crate) lane_busy_us_per_op: f64,
    pub(crate) lane_idle_pct: f64,
    pub(crate) rounds_with_work: u64,
    pub(crate) rounds_idle: u64,
    pub(crate) rx_errors: u64,
    pub(crate) tx_failed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) io_enters: Option<serde_json::Value>,
}

pub(crate) fn shutdown_flush_and_sync(fs: &dyn FsBackend) -> std::io::Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match fs.flush() {
            Ok(()) => return fs.sync_all(),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "shutdown flush timed out draining in-flight IOs after 5s",
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
}

pub(crate) struct BackendSetup {
    pub(crate) name: &'static str,
    pub(crate) _dev_lock: Option<snode::device_guard::DeviceLock>,
    pub(crate) mgr: Option<diskio::UnitManagerHandle>,
    pub(crate) fses: Vec<Arc<dyn FsBackend>>,
    pub(crate) real_caps: Option<(diskio::DeviceClass, u64, u16, u64)>,
}

pub(crate) fn setup_backend(cfg: &ResolvedConfig) -> Result<BackendSetup, (i32, String)> {
    match &cfg.backend {
        SelectedBackend::Mem => {
            let fses = (0..cfg.lanes)
                .map(|_| Arc::new(MemFs::new()) as Arc<dyn FsBackend>)
                .collect();
            Ok(BackendSetup {
                name: "mem",
                _dev_lock: None,
                mgr: None,
                fses,
                real_caps: None,
            })
        }
        SelectedBackend::Dir(dir) => {
            let fs = TestFs::new(dir.clone())
                .map_err(|e| (1, format!("cannot open --dir {}: {e}", dir.display())))?;
            Ok(BackendSetup {
                name: "dir",
                _dev_lock: None,
                mgr: None,
                fses: vec![Arc::new(fs) as Arc<dyn FsBackend>],
                real_caps: None,
            })
        }
        SelectedBackend::Extent(extent_path) => {
            let dev_lock = lock_and_validate_extent_device(extent_path, true).map_err(|e| {
                (
                    1,
                    format!(
                        "cannot lock/validate extent device {}: {e}",
                        extent_path.display()
                    ),
                )
            })?;
            let report = diskio::fsck_extent_store(extent_path)
                .map_err(|e| (1, format!("fsck failed on {}: {e}", extent_path.display())))?;
            let sb = &report.superblock;
            let shard_count = sb.shard_count as usize;
            let real_caps = Some((
                snode::cnode_ctrl::device_class_from_u8(sb.device_class),
                sb.alloc_unit_bytes,
                sb.shard_count,
                sb.alloc_unit_bytes.saturating_mul(sb.unit_count as u64),
            ));
            let (mgr, mut stores) = diskio::open_lanes(extent_path, cfg.lanes).map_err(|e| {
                (
                    1,
                    format!("cannot open extent device {}: {e}", extent_path.display()),
                )
            })?;
            let staging_bytes = cfg.staging_buf_kb.saturating_mul(1024);
            for st in &mut stores {
                st.set_flush_policy(cfg.flush_policy);
                st.set_verify_read_crc(cfg.verify_on_read);
                st.set_staging_buf_bytes(staging_bytes).map_err(|e| {
                    (
                        2,
                        format!("invalid --staging-buf-kb {}: {e}", cfg.staging_buf_kb),
                    )
                })?;
            }
            match cfg.flush_policy {
                FlushPolicy::None => eprintln!(
                    "snode: WARNING: --device-flush none disables crash-durability barriers"
                ),
                FlushPolicy::Delayed { max_ms } => eprintln!(
                    "snode: WARNING: --device-flush delayed may lose up to {max_ms} ms of acknowledged writes on crash"
                ),
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {}
            }
            eprintln!(
                "snode: extent device {} lanes={} flush_policy={:?} verify_read_crc={}",
                extent_path.display(),
                cfg.lanes,
                cfg.flush_policy,
                cfg.verify_on_read
            );
            let fses = stores
                .into_iter()
                .map(|st| {
                    let efs = snode::extent_fs::ExtentFs::new(st, shard_count);
                    efs.set_verify_read_crc(cfg.verify_on_read);
                    Arc::new(efs) as Arc<dyn FsBackend>
                })
                .collect();
            Ok(BackendSetup {
                name: "extent",
                _dev_lock: Some(dev_lock),
                mgr: Some(mgr),
                fses,
                real_caps,
            })
        }
    }
}

pub(crate) fn spawn_all_lanes(
    cfg: &ResolvedConfig,
    fses: Vec<Arc<dyn FsBackend>>,
    obs: &mut Observability,
    stop: &Arc<AtomicBool>,
    shared_epoch: &Arc<AtomicU64>,
) -> Result<(SocketAddr, u32, Vec<Lane>, Option<morze_cnode_proto::RdmaCaps>), String> {
    let k = cfg.lanes;
    let local = SocketAddr::new(cfg.bind_ip, cfg.port);
    let mtu = cfg.mtu.unwrap_or_else(|| match cfg.bearer {
        BearerKind::Udp => {
            if local.ip().is_loopback() {
                65536
            } else {
                shinkansen::bearer::path_mtu_to(local).unwrap_or(9000)
            }
        }
        BearerKind::AfXdp => 1500,
    });
    let limits = shinkansen::config::Limits {
        max_outstanding_smalls: cfg.qd,
        ..Default::default()
    };
    let server_window_bytes = limits
        .peer_max_streams
        .saturating_mul(shinkansen::config::UNIT_BYTES)
        .min(limits.assembly_bytes_per_peer);
    let requested_floor = if mtu <= 9000 { 4096 } else { limits.rx_buffers };
    let (auto_rx_buffers, slot_bytes) =
        BatchIoUring::rx_sizing_for_path(mtu, requested_floor, server_window_bytes);
    let rx_buffers = cfg.rx_buffers.unwrap_or(auto_rx_buffers).max(64);
    let tx_slots = 512usize;
    let rdma_memlock = if cfg.rdma_dev.is_some() {
        let rdma_cfg = snode::rdma_lane::RdmaLaneConfig::default();
        snode::rdma_lane::rdma_lane_memlock_bytes(
            snode::rdma_lane::attached_read_pool_mib(),
            &rdma_cfg,
        )
        .saturating_mul(k as u64)
    } else {
        0
    };
    let mut rdma_caps: Option<morze_cnode_proto::RdmaCaps> = None;

    let (bound, mtu, lanes) = match cfg.bearer {
        BearerKind::Udp => {
            let mut bearers = Vec::with_capacity(k);
            let b0 = if k == 1 {
                BatchIoUring::bind_with_sizing(local, slot_bytes, rx_buffers, tx_slots)
                    .map_err(|e| format!("cannot bind lane 0 on {local}: {e}"))?
            } else {
                BatchIoUring::bind_with_sizing_reuseport(
                    local,
                    slot_bytes,
                    rx_buffers,
                    tx_slots,
                    k,
                )
                .map_err(|e| format!("cannot bind reuseport lane 0 on {local}: {e}"))?
            };
            let bound = b0.local_addr();
            let _ = b0.enable_pmtudisc();
            bearers.push(b0);
            for lane_id in 1..k {
                let b = BatchIoUring::bind_with_sizing_reuseport(
                    bound,
                    slot_bytes,
                    rx_buffers,
                    tx_slots,
                    k,
                )
                .map_err(|e| format!("cannot bind reuseport lane {lane_id} on {bound}: {e}"))?;
                let _ = b.enable_pmtudisc();
                bearers.push(b);
            }
            if rdma_memlock > 0 {
                raise_memlock(rdma_memlock)
                    .map_err(|e| format!("--rdma-dev memlock setup failed: {e}"))?;
            }
            let mut lanes = Vec::with_capacity(k);
            for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate() {
                let rdma_lane = match cfg.rdma_dev.as_deref() {
                    Some(dev) => {
                        let (l, c) = snode::rdma_lane::build_verbs_lane_for_bearer(
                            dev,
                            cfg.rdma_port,
                            cfg.bind_ip,
                            cfg.rdma_gid_index,
                            cfg.rdma_netdev.as_deref(),
                            &bearer,
                        )?;
                        rdma_caps.get_or_insert(c);
                        Some(l)
                    }
                    None => None,
                };
                let lane_cfg = LaneConfig {
                    local: bound,
                    lane: lane_id,
                    lane_count: k,
                    trace: obs.trace_ring(lane_id),
                    limits: limits.clone(),
                    profile: cfg.profile,
                    stop: Arc::clone(stop),
                    initial_map_epoch: cfg.map_epoch,
                    shared_epoch: Some(Arc::clone(shared_epoch)),
                    metrics: Some(obs.lane_writer(lane_id)),
                    logger: obs.take_lane_logger(lane_id),
                    auth_token: cfg.auth_token.as_ref().map(|t| t.as_bytes().to_vec()),
                    rdma_lane,
                };
                let lane = snode::spawn_lane(ConfiguredMtu { inner: bearer, mtu }, fs, lane_cfg)
                    .map_err(|e| format!("failed to spawn lane {lane_id}: {e}"))?;
                lanes.push(lane);
            }
            (bound, mtu, lanes)
        }
        BearerKind::AfXdp => {
            let mut umem_cfg = UmemConfig::default();
            if mtu > 1500 {
                umem_cfg.use_sg = true;
            }
            let fixed_read_bytes = if matches!(cfg.backend, SelectedBackend::Extent(_)) {
                (diskio::device::ATTACHED_FIXED_READ_SLOTS
                    * diskio::device::DEFAULT_FIXED_READ_SLOT_SIZE)
                    .saturating_mul(k) as u64
            } else {
                0
            };
            let required_memlock = (umem_cfg.total_bytes().unwrap_or(0).saturating_mul(k) as u64)
                .saturating_add(fixed_read_bytes)
                .saturating_add(rdma_memlock)
                .saturating_add(16 << 20);
            raise_memlock(required_memlock)
                .map_err(|e| format!("AF_XDP memlock setup failed: {e}"))?;
            let bearers = AfXdpBearer::bind_multilane(local, mtu, k)
                .map_err(|e| format!("cannot bind AF_XDP on {local}: {e}"))?;
            let bound = bearers[0].local_addr();
            let mut lanes = Vec::with_capacity(k);
            for (lane_id, (bearer, fs)) in bearers.into_iter().zip(fses).enumerate() {
                let bearer = ConfiguredMtu { inner: bearer, mtu };
                let rdma_lane = match cfg.rdma_dev.as_deref() {
                    Some(dev) => {
                        let (l, c) = snode::rdma_lane::build_verbs_lane_for_bearer(
                            dev,
                            cfg.rdma_port,
                            cfg.bind_ip,
                            cfg.rdma_gid_index,
                            cfg.rdma_netdev.as_deref(),
                            &bearer,
                        )?;
                        rdma_caps.get_or_insert(c);
                        Some(l)
                    }
                    None => None,
                };
                let lane = snode::spawn_lane(
                    bearer,
                    fs,
                    LaneConfig {
                        local: bound,
                        lane: lane_id,
                        lane_count: k,
                        trace: obs.trace_ring(lane_id),
                        limits: limits.clone(),
                        profile: cfg.profile,
                        stop: Arc::clone(stop),
                        initial_map_epoch: cfg.map_epoch,
                        shared_epoch: Some(Arc::clone(shared_epoch)),
                        metrics: Some(obs.lane_writer(lane_id)),
                        logger: obs.take_lane_logger(lane_id),
                        auth_token: cfg.auth_token.as_ref().map(|t| t.as_bytes().to_vec()),
                        rdma_lane,
                    },
                )
                .map_err(|e| format!("failed to spawn AF_XDP lane {lane_id}: {e}"))?;
                lanes.push(lane);
            }
            (bound, mtu, lanes)
        }
    };

    if let Some(peer) = cfg.peer {
        eprintln!("snode: expected peer {peer}");
    }
    Ok((bound, mtu, lanes, rdma_caps))
}

pub(crate) fn sum_io_counters(fses: &[Arc<dyn FsBackend>]) -> IoCounters {
    let mut total = IoCounters {
        dev_writes: 0,
        dev_write_bytes: 0,
        dev_reads: 0,
        dev_read_bytes: 0,
        dev_syncs: 0,
    };
    for fs in fses {
        let c = fs.io_counters();
        total.dev_writes = total.dev_writes.saturating_add(c.dev_writes);
        total.dev_write_bytes = total.dev_write_bytes.saturating_add(c.dev_write_bytes);
        total.dev_reads = total.dev_reads.saturating_add(c.dev_reads);
        total.dev_read_bytes = total.dev_read_bytes.saturating_add(c.dev_read_bytes);
        total.dev_syncs = total.dev_syncs.saturating_add(c.dev_syncs);
    }
    total
}
