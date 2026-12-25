//! Shared anchor, protection spec, chunk ID, and RDMA config parsing helpers.

use std::os::raw::c_char;

use cnode::map::ProtectionSpec;
use cnode::wire::{Anchor, AnchorPeer};
use cnode::ChunkId;
use morze_gpu_rdma::GpuRdmaMode;
use morze_snode_client::RdmaClientConfig;

use crate::error::{cstr_arg, FfiResult, MORZE_ERR_INVALID_ARG};
use crate::gpu::{MORZE_GPU_RDMA_ALLOW_HOST_STAGING, MORZE_GPU_RDMA_STRICT};

pub(crate) fn chunk_id_from_parts(lo: u64, hi: u64) -> ChunkId {
    (lo as u128) | ((hi as u128) << 64)
}

pub(crate) fn protection_from_rep(rep_n: u8, rep_w: u8) -> FfiResult<ProtectionSpec> {
    if rep_n == 0 || rep_w == 0 || rep_w > rep_n {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("invalid replication spec n={rep_n}, w={rep_w}"),
        ));
    }
    Ok(ProtectionSpec::Replicate { n: rep_n, w: rep_w })
}

pub(crate) fn ec_protection(k: u8, m: u8, stripe_unit: u32) -> FfiResult<ProtectionSpec> {
    if k == 0 || m == 0 || stripe_unit == 0 {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("invalid EC spec k={k}, m={m}, stripe_unit={stripe_unit}"),
        ));
    }
    let spec = ProtectionSpec::Ec { k, m, stripe_unit };
    spec.validate()
        .map_err(|e| (MORZE_ERR_INVALID_ARG, e.to_string()))?;
    Ok(spec)
}

pub(crate) fn ulrc_protection(k: u8, l: u8, g: u8, stripe_unit: u32) -> FfiResult<ProtectionSpec> {
    let spec = ProtectionSpec::UniformLrc {
        k,
        l,
        g,
        stripe_unit,
    };
    spec.validate()
        .map_err(|e| (MORZE_ERR_INVALID_ARG, e.to_string()))?;
    Ok(spec)
}

pub(crate) fn parse_peers_csv(peers_csv: &str) -> Result<Anchor, String> {
    let mut peers = Vec::new();
    let mut next_id = 1u64;
    for raw in peers_csv.split(',') {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        let (id, addr) = if let Some((id_str, addr_str)) = entry.split_once('=') {
            let id: u64 = id_str
                .trim()
                .parse()
                .map_err(|_| format!("invalid peer id in '{entry}'"))?;
            if id == 0 {
                return Err(format!("peer id must be non-zero in '{entry}'"));
            }
            let addr = addr_str.trim();
            if addr.is_empty() {
                return Err(format!("missing peer address in '{entry}'"));
            }
            next_id = next_id.max(id.saturating_add(1));
            (id, addr)
        } else {
            let id = next_id;
            next_id = next_id.saturating_add(1);
            (id, entry)
        };
        peers.push(AnchorPeer {
            id,
            addr: addr.to_string(),
            raft_secret: None,
        });
    }
    if peers.is_empty() {
        return Err("peers_csv contained no valid peers".to_string());
    }
    Ok(Anchor {
        cluster_uuid: 0,
        peers,
        auth_token: None,
        raft_token: None,
    })
}

pub(crate) fn load_anchor_arg(anchor_path: *const c_char) -> Result<Anchor, String> {
    let path = cstr_arg(anchor_path, "anchor_path").map_err(|(_, m)| m)?;
    Anchor::load(path).map_err(|e| format!("failed to load anchor: {e}"))
}

pub(crate) fn parse_anchor_json_arg(anchor_json: *const c_char) -> Result<Anchor, String> {
    let raw = cstr_arg(anchor_json, "anchor_json").map_err(|(_, m)| m)?;
    serde_json::from_str(raw).map_err(|e| format!("failed to parse anchor_json: {e}"))
}

pub(crate) fn parse_rdma_client_config(
    dev_name: *const c_char,
    gid_index: i32,
    threshold_bytes: usize,
) -> FfiResult<RdmaClientConfig> {
    let dev = cstr_arg(dev_name, "dev_name")?;
    if gid_index > u8::MAX as i32 {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("invalid gid_index={gid_index}: expected < 0 or 0..=255"),
        ));
    }
    let mut cfg = RdmaClientConfig::new(dev);
    cfg.gid_index = if gid_index < 0 {
        None
    } else {
        Some(gid_index as u8)
    };
    if threshold_bytes > 0 {
        cfg.threshold_bytes = threshold_bytes;
    }
    Ok(cfg)
}

pub(crate) fn parse_gpu_mode(gpu_mode: u8) -> Result<GpuRdmaMode, String> {
    match gpu_mode {
        MORZE_GPU_RDMA_STRICT => Ok(GpuRdmaMode::Strict),
        MORZE_GPU_RDMA_ALLOW_HOST_STAGING => Ok(GpuRdmaMode::AllowHostStaging),
        other => Err(format!("invalid gpu_mode={other}")),
    }
}
