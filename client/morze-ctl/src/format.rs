//! Shared formatting and parsing helpers for `morze-ctl`.

use std::net::{IpAddr, SocketAddr};
use std::time::{SystemTime, UNIX_EPOCH};

use cnode::{DeviceState, NodeState, ProtectionSpec};

/// Current wall-clock time in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Format a [`ProtectionSpec`] consistently across CLI tables, viz, and TUI.
pub(crate) fn format_protection(spec: &ProtectionSpec) -> String {
    match *spec {
        ProtectionSpec::Replicate { n, w } => format!("rep {n}/{w}"),
        ProtectionSpec::Ec { k, m, stripe_unit } => format!("ec {k}+{m} ({stripe_unit}B)"),
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => format!("ulrc:{k}:{l}:{g}:{stripe_unit}"),
    }
}

/// Format a byte count using binary units (`B`, `KiB`, `MiB`, `GiB`, `TiB`).
pub(crate) fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;
    let b = bytes as f64;
    if b >= TIB {
        format!("{:.1} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.1} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

/// Format a node state label for display.
pub(crate) fn format_node_state(state: NodeState) -> &'static str {
    match state {
        NodeState::Up => "Up",
        NodeState::Draining => "Draining",
        NodeState::Down => "Down",
    }
}

/// Format a device state label for display.
pub(crate) fn format_device_state(state: DeviceState) -> &'static str {
    match state {
        DeviceState::In => "In",
        DeviceState::Out => "Out",
        DeviceState::Degraded => "Degraded",
    }
}

/// Parse a node state CLI argument (`up`, `draining`, `down`).
pub(crate) fn parse_node_state(s: &str) -> Result<NodeState, String> {
    match s.to_ascii_lowercase().as_str() {
        "up" => Ok(NodeState::Up),
        "draining" => Ok(NodeState::Draining),
        "down" => Ok(NodeState::Down),
        _ => Err(format!(
            "invalid node state '{s}': expected up, draining, or down"
        )),
    }
}

/// Parse a device state CLI argument (`in`, `out`, `degraded`).
pub(crate) fn parse_device_state(s: &str) -> Result<DeviceState, String> {
    match s.to_ascii_lowercase().as_str() {
        "in" => Ok(DeviceState::In),
        "out" => Ok(DeviceState::Out),
        "degraded" => Ok(DeviceState::Degraded),
        _ => Err(format!(
            "invalid device state '{s}': expected in, out, or degraded"
        )),
    }
}

/// Parse a replication spec of the form `N/W` (e.g. `3/2`) or `rep:N:W`.
pub(crate) fn parse_protection(s: &str) -> Result<ProtectionSpec, String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err("protection spec must not be empty".to_string());
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("ec:") || lower.contains('+') {
        return Err(format!(
            "erasure-coding spec '{trimmed}' is not supported yet; use replication (e.g. rep:3:2 or 3/2)"
        ));
    }
    if lower.starts_with("ulrc:") {
        return Err(format!(
            "uniform LRC spec '{trimmed}' is not supported yet; use replication (e.g. rep:3:2 or 3/2)"
        ));
    }

    let (n_str, w_str) = if let Some(rest) = lower.strip_prefix("rep:") {
        let mut parts = rest.split(':');
        let n = parts.next().ok_or_else(|| {
            format!("invalid protection spec '{trimmed}': expected rep:<n>:<w>")
        })?;
        let w = parts.next().ok_or_else(|| {
            format!("invalid protection spec '{trimmed}': expected rep:<n>:<w>")
        })?;
        if parts.next().is_some() {
            return Err(format!(
                "invalid protection spec '{trimmed}': expected rep:<n>:<w>"
            ));
        }
        (n, w)
    } else if let Some((n, w)) = lower.split_once('/') {
        (n, w)
    } else {
        return Err(format!(
            "invalid protection spec '{trimmed}': expected rep:<n>:<w> or <n>/<w>"
        ));
    };

    let n: u8 = n_str
        .parse()
        .map_err(|_| format!("invalid replication factor '{n_str}' in '{trimmed}'"))?;
    let w: u8 = w_str
        .parse()
        .map_err(|_| format!("invalid write quorum '{w_str}' in '{trimmed}'"))?;
    let spec = ProtectionSpec::Replicate { n, w };
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

/// Parse an endpoint string (IP or SocketAddr) paired with a UDP port.
pub(crate) fn parse_endpoint(addr: &str, port: u16) -> Result<SocketAddr, String> {
    if let Ok(ip) = addr.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    if let Ok(mut sock) = addr.parse::<SocketAddr>() {
        sock.set_port(port);
        return Ok(sock);
    }
    Err(format!("invalid endpoint '{addr}' (port {port})"))
}

/// Format an IP/host string with a port, bracketing bare IPv6 literals.
pub(crate) fn format_endpoint(addr: &str, port: u16) -> String {
    parse_endpoint(addr, port)
        .map(|s| s.to_string())
        .unwrap_or_else(|_| {
            if addr.contains(':') && !addr.starts_with('[') {
                format!("[{addr}]:{port}")
            } else {
                format!("{addr}:{port}")
            }
        })
}

/// Parse a peer argument of the form `[id=]host:port`.
pub(crate) fn parse_peer_arg(raw: &str) -> Result<SocketAddr, String> {
    let addr_str = match raw.split_once('=') {
        Some((_id, rest)) => rest,
        None => raw,
    };
    addr_str
        .parse()
        .map_err(|e| format!("invalid peer '{raw}': {e}"))
}
