//! Off-lane `cnode` registration, heartbeat, pool PG table sync, and epoch fencing publisher.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use diskio::DeviceClass;
use morze_client_core::unix_now_ms;
use morze_cnode_client::CnodeClient;
use morze_cnode_proto::map::{DeviceRecord, DeviceState, DriveCaps, FailureDomain};
use morze_cnode_proto::wire::Anchor;
use morze_metrics::MetricsRegistry;

use crate::cluster_caps::{SharedPoolPgTable, FENCE_UNINITIALIZED};
use crate::SNODE_GAUGE_READY;

const LEASE_TTL_MS: u64 = 10_000;
const HEARTBEAT_INTERVAL_TICKS: u32 = 20;
const SLEEP_STEP: Duration = Duration::from_millis(100);
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 5_000;

/// Decode on-disk `ExtentSuperblock::device_class` discriminant to [`DeviceClass`].
pub fn device_class_from_u8(v: u8) -> DeviceClass {
    match v {
        1 => DeviceClass::Zns,
        2 => DeviceClass::CmrHdd,
        3 => DeviceClass::HmSmr,
        _ => DeviceClass::Nvme,
    }
}

/// Configuration for the off-lane `cnode` control loop thread.
pub struct CnodeCtrlConfig {
    pub anchor: Anchor,
    pub node_id: u64,
    pub rack: String,
    pub bind_ip: String,
    pub udp_port: u16,
    pub lanes: usize,
    pub real_caps: Option<(DeviceClass, u64, u16, u64)>,
    pub shared_epoch: Arc<AtomicU64>,
    pub shared_pool_pgs: Option<Arc<SharedPoolPgTable>>,
    pub registry: Arc<MetricsRegistry>,
    pub stop: Arc<AtomicBool>,
}

/// Spawn the off-lane `snode-cnode-ctrl` thread.
pub fn spawn_cnode_ctrl(cfg: CnodeCtrlConfig) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("snode-cnode-ctrl".to_string())
        .spawn(move || run_cnode_control_loop(cfg))
}

fn sleep_with_stop(stop: &AtomicBool, total_ms: u64) -> bool {
    let mut waited = 0u64;
    while waited < total_ms {
        if stop.load(Ordering::Relaxed) {
            return false;
        }
        let step_ms = (total_ms - waited).min(100);
        std::thread::sleep(Duration::from_millis(step_ms));
        waited += step_ms;
    }
    !stop.load(Ordering::Relaxed)
}

fn install_shared_epoch(shared_epoch: &AtomicU64, next: u64) {
    if next == FENCE_UNINITIALIZED {
        return;
    }
    let mut cur = shared_epoch.load(Ordering::Acquire);
    loop {
        if cur != FENCE_UNINITIALIZED && next <= cur {
            return;
        }
        match shared_epoch.compare_exchange_weak(cur, next, Ordering::Release, Ordering::Acquire) {
            Ok(_) => return,
            Err(actual) => cur = actual,
        }
    }
}

fn sync_pool_pgs(
    client: &mut CnodeClient,
    shared_pool_pgs: &Option<Arc<SharedPoolPgTable>>,
    ep: u64,
    pgs_synced_epoch: &mut Option<u64>,
) -> bool {
    let Some(pool_pgs) = shared_pool_pgs else {
        return true;
    };
    if *pgs_synced_epoch == Some(ep) {
        return true;
    }
    match client.get_map(0) {
        Ok(map) => {
            let pairs: Vec<(u32, u64)> = map
                .pools
                .iter()
                .map(|(&pool_id, pool)| (pool_id, pool.pg_count))
                .collect();
            pool_pgs.publish_pairs(&pairs);
            *pgs_synced_epoch = Some(ep);
            true
        }
        Err(e) => {
            eprintln!("snode-cnode-ctrl: get_map(0) failed at epoch {ep}: {e}");
            false
        }
    }
}

fn publish_epoch(
    client: &mut CnodeClient,
    cfg: &CnodeCtrlConfig,
    ep: u64,
    last_installed: &mut Option<u64>,
    pgs_synced_epoch: &mut Option<u64>,
) {
    if ep == FENCE_UNINITIALIZED {
        return;
    }
    let target = match *last_installed {
        Some(prev) if ep <= prev => prev,
        _ => ep,
    };
    let pgs_ok = sync_pool_pgs(client, &cfg.shared_pool_pgs, target, pgs_synced_epoch);
    if pgs_ok {
        install_shared_epoch(&cfg.shared_epoch, target);
        *last_installed = Some(target);
        cfg.registry.store_gauge(0, SNODE_GAUGE_READY, 1);
        cfg.registry.set_ready(true);
    }
}

/// Drive node registration, lease heartbeats, pool PG sync, and epoch fencing
/// against `cnode` until `cfg.stop` is set.
pub fn run_cnode_control_loop(cfg: CnodeCtrlConfig) {
    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let mut client = loop {
        match CnodeClient::from_anchor(&cfg.anchor) {
            Ok(c) => break c,
            Err(e) => {
                eprintln!(
                    "snode-cnode-ctrl: failed to connect to cnode: {e}; retrying in {backoff_ms}ms"
                );
                if !sleep_with_stop(&cfg.stop, backoff_ms) {
                    return;
                }
                backoff_ms = backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS);
            }
        }
    };

    let served_lanes = cfg.lanes.clamp(1, u8::MAX as usize);
    let (device_class, alloc_unit_bytes, shard_count, capacity_bytes) = cfg.real_caps.unwrap_or((
        DeviceClass::Nvme,
        16 * 1024 * 1024,
        served_lanes as u16,
        1024 * 1024 * 1024,
    ));
    let device = DeviceRecord {
        device_id: cfg.node_id.saturating_mul(1000).saturating_add(1),
        udp_port: cfg.udp_port,
        caps: DriveCaps {
            device_class,
            alloc_unit_bytes,
            lanes: served_lanes as u8,
        },
        shard_count,
        capacity_bytes,
        used_bytes: 0,
        state: DeviceState::In,
        rdma: None,
    };
    let failure_domain = FailureDomain(vec![
        ("rack".to_string(), cfg.rack.clone()),
        ("host".to_string(), cfg.node_id.to_string()),
    ]);

    if let Some(pool_pgs) = &cfg.shared_pool_pgs {
        pool_pgs.register_ctrl_thread(std::thread::current());
    }

    let current_epoch = cfg.shared_epoch.load(Ordering::Acquire);
    let mut last_installed: Option<u64> = if current_epoch == FENCE_UNINITIALIZED {
        None
    } else {
        Some(current_epoch)
    };
    let mut pgs_synced_epoch: Option<u64> = None;
    let mut registered = false;

    if let Ok(ep) = client.register_node(
        cfg.node_id,
        cfg.bind_ip.clone(),
        failure_domain.clone(),
        vec![device.clone()],
        unix_now_ms().saturating_add(LEASE_TTL_MS),
    ) {
        registered = true;
        publish_epoch(&mut client, &cfg, ep, &mut last_installed, &mut pgs_synced_epoch);
    }

    while !cfg.stop.load(Ordering::Relaxed) {
        let mut urgent_refresh = false;
        for _ in 0..HEARTBEAT_INTERVAL_TICKS {
            if cfg.stop.load(Ordering::Relaxed) {
                return;
            }
            if cfg
                .shared_pool_pgs
                .as_ref()
                .is_some_and(|p| p.take_refresh_requested())
            {
                urgent_refresh = true;
                break;
            }
            std::thread::park_timeout(SLEEP_STEP);
            if cfg
                .shared_pool_pgs
                .as_ref()
                .is_some_and(|p| p.take_refresh_requested())
            {
                urgent_refresh = true;
                break;
            }
        }
        if urgent_refresh {
            pgs_synced_epoch = None;
            if let Ok(map) = client.get_map(0) {
                if let Some(pool_pgs) = &cfg.shared_pool_pgs {
                    let pairs: Vec<(u32, u64)> = map
                        .pools
                        .iter()
                        .map(|(&pool_id, pool)| (pool_id, pool.pg_count))
                        .collect();
                    pool_pgs.publish_pairs(&pairs);
                    pgs_synced_epoch = Some(map.map_epoch);
                }
                if map.map_epoch != FENCE_UNINITIALIZED {
                    install_shared_epoch(&cfg.shared_epoch, map.map_epoch);
                    last_installed = Some(match last_installed {
                        Some(prev) => prev.max(map.map_epoch),
                        None => map.map_epoch,
                    });
                }
            }
            continue;
        }
        let lease_until_ms = unix_now_ms().saturating_add(LEASE_TTL_MS);
        if !registered {
            if let Ok(ep) = client.register_node(
                cfg.node_id,
                cfg.bind_ip.clone(),
                failure_domain.clone(),
                vec![device.clone()],
                lease_until_ms,
            ) {
                registered = true;
                publish_epoch(&mut client, &cfg, ep, &mut last_installed, &mut pgs_synced_epoch);
            }
        } else {
            match client.heartbeat(cfg.node_id, lease_until_ms, Vec::new()) {
                Ok(ep) => {
                    publish_epoch(&mut client, &cfg, ep, &mut last_installed, &mut pgs_synced_epoch);
                }
                Err(_) => {
                    registered = false;
                    if let Ok(ep) = client.register_node(
                        cfg.node_id,
                        cfg.bind_ip.clone(),
                        failure_domain.clone(),
                        vec![device.clone()],
                        lease_until_ms,
                    ) {
                        registered = true;
                        publish_epoch(
                            &mut client,
                            &cfg,
                            ep,
                            &mut last_installed,
                            &mut pgs_synced_epoch,
                        );
                    }
                }
            }
        }
    }
}
