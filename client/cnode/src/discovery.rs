//! Service discovery over `cnode` leases and KV `/addr` entries.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::NodeId;

use crate::{CnodeClient, CnodeClientError};

/// Default clock-skew threshold (5 minutes) for discovery diagnostics.
pub const DEFAULT_MAX_SKEW_MS: u64 = 5 * 60 * 1_000;

/// Direction of detected clock skew relative to the local clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewDirection {
    /// Remote lease expiry is suspiciously far ahead of local `now_ms`.
    AheadOfLocal,
    /// Local `now_ms` is suspiciously far ahead of remote lease expiry.
    BehindLocal,
}

/// Diagnostic recorded when a lease timestamp looks skewed relative to `now_ms`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClockSkewDiagnostic {
    pub key: String,
    pub lease_until_ms: u64,
    pub local_now_ms: u64,
    pub delta_ms: u64,
    pub direction: SkewDirection,
}

/// A live leased service resolved with its `/addr` KV endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedService {
    pub key: String,
    pub owner: NodeId,
    pub lease_epoch: u64,
    pub lease_until_ms: u64,
    pub addr: String,
    pub clock_skew: Option<ClockSkewDiagnostic>,
}

/// Pure service discovery helper operating on pre-fetched lease and KV maps.
///
/// Only leases with `owner.is_some()` and `lease_until_ms > now_ms` and a
/// matching UTF-8 `/addr` KV entry are returned in `services`. Clock-skew
/// diagnostics are returned for any lease (live or expired) whose expiry
/// differs from `now_ms` by more than `max_skew_ms`.
pub fn discover_with_diagnostics(
    prefix: &str,
    leases: &BTreeMap<String, LeaseRecord>,
    kv: &BTreeMap<String, KvEntry>,
    now_ms: u64,
    max_skew_ms: u64,
) -> (Vec<LeasedService>, Vec<ClockSkewDiagnostic>) {
    let mut services = Vec::new();
    let mut diagnostics = Vec::new();

    if prefix.is_empty() {
        return (services, diagnostics);
    }

    for (key, rec) in leases {
        if !key.starts_with(prefix) {
            continue;
        }
        let Some(owner) = rec.owner else {
            continue;
        };

        let skew = check_clock_skew(key, rec.lease_until_ms, now_ms, max_skew_ms);
        if let Some(ref diag) = skew {
            diagnostics.push(diag.clone());
        }

        if rec.lease_until_ms <= now_ms {
            continue;
        }

        let addr_key = if key.ends_with("/addr") {
            key.clone()
        } else {
            format!("{key}/addr")
        };
        let Some(entry) = kv.get(&addr_key) else {
            continue;
        };
        let Ok(addr) = std::str::from_utf8(&entry.value) else {
            continue;
        };
        let addr = addr.trim();
        if addr.is_empty() {
            continue;
        }

        services.push(LeasedService {
            key: key.clone(),
            owner,
            lease_epoch: rec.lease_epoch,
            lease_until_ms: rec.lease_until_ms,
            addr: addr.to_string(),
            clock_skew: skew,
        });
    }

    (services, diagnostics)
}

/// Convenience wrapper returning only live [`LeasedService`] entries.
pub fn discover_leased_services_from_maps(
    prefix: &str,
    leases: &BTreeMap<String, LeaseRecord>,
    kv: &BTreeMap<String, KvEntry>,
    now_ms: u64,
    max_skew_ms: u64,
) -> Vec<LeasedService> {
    discover_with_diagnostics(prefix, leases, kv, now_ms, max_skew_ms).0
}

fn check_clock_skew(
    key: &str,
    lease_until_ms: u64,
    now_ms: u64,
    max_skew_ms: u64,
) -> Option<ClockSkewDiagnostic> {
    if lease_until_ms > now_ms {
        let delta = lease_until_ms.saturating_sub(now_ms);
        if delta > max_skew_ms {
            return Some(ClockSkewDiagnostic {
                key: key.to_string(),
                lease_until_ms,
                local_now_ms: now_ms,
                delta_ms: delta,
                direction: SkewDirection::AheadOfLocal,
            });
        }
    } else if now_ms > lease_until_ms {
        let delta = now_ms.saturating_sub(lease_until_ms);
        if delta > max_skew_ms {
            return Some(ClockSkewDiagnostic {
                key: key.to_string(),
                lease_until_ms,
                local_now_ms: now_ms,
                delta_ms: delta,
                direction: SkewDirection::BehindLocal,
            });
        }
    }
    None
}

fn current_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

impl CnodeClient {
    /// Discover live leased services and their `/addr` KV entries under `prefix`
    /// using the local wall clock and [`DEFAULT_MAX_SKEW_MS`].
    pub fn discover_leased_services(
        &mut self,
        prefix: &str,
    ) -> Result<Vec<LeasedService>, CnodeClientError> {
        self.discover_leased_services_at(prefix, current_wall_ms(), DEFAULT_MAX_SKEW_MS)
    }

    /// Discover live leased services under `prefix` with an explicit `now_ms`
    /// and `max_skew_ms` threshold.
    pub fn discover_leased_services_at(
        &mut self,
        prefix: &str,
        now_ms: u64,
        max_skew_ms: u64,
    ) -> Result<Vec<LeasedService>, CnodeClientError> {
        if prefix.is_empty() {
            return Ok(Vec::new());
        }
        let leases = self.lease_list(prefix)?;
        let kv = self.kv_list(prefix)?;
        Ok(discover_leased_services_from_maps(
            prefix,
            &leases,
            &kv,
            now_ms,
            max_skew_ms,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_lease(key: &str, owner: Option<NodeId>, epoch: u64, until_ms: u64) -> (String, LeaseRecord) {
        (
            key.to_string(),
            LeaseRecord {
                key: key.to_string(),
                owner,
                lease_epoch: epoch,
                lease_until_ms: until_ms,
            },
        )
    }

    fn mk_kv(key: &str, val: &[u8]) -> (String, KvEntry) {
        (
            key.to_string(),
            KvEntry {
                value: val.to_vec(),
                version: 1,
                lease_key: None,
            },
        )
    }

    #[test]
    fn empty_prefix_returns_empty() {
        let leases = BTreeMap::from([mk_lease("svc/1", Some(1), 1, 5_000)]);
        let kv = BTreeMap::from([mk_kv("svc/1/addr", b"127.0.0.1:9001")]);
        let (services, diags) = discover_with_diagnostics("", &leases, &kv, 1_000, 10_000);
        assert!(services.is_empty());
        assert!(diags.is_empty());
    }

    #[test]
    fn live_vs_expired_and_missing_addr() {
        let leases = BTreeMap::from([
            mk_lease("svc/live", Some(10), 3, 2_000),
            mk_lease("svc/expired", Some(11), 2, 1_000),
            mk_lease("svc/unowned", None, 4, 5_000),
            mk_lease("svc/no-addr", Some(12), 1, 2_000),
            mk_lease("svc/bad-utf8", Some(13), 1, 2_000),
            mk_lease("svc/empty-addr", Some(14), 1, 2_000),
            mk_lease("other/live", Some(99), 1, 2_000),
        ]);
        let kv = BTreeMap::from([
            mk_kv("svc/live/addr", b"10.0.0.1:7000"),
            mk_kv("svc/expired/addr", b"10.0.0.2:7000"),
            mk_kv("svc/unowned/addr", b"10.0.0.3:7000"),
            mk_kv("svc/bad-utf8/addr", &[0xff, 0xfe]),
            mk_kv("svc/empty-addr/addr", b"   "),
            mk_kv("other/live/addr", b"10.0.0.99:7000"),
        ]);

        let (services, diags) = discover_with_diagnostics("svc/", &leases, &kv, 1_000, 5_000);
        assert!(diags.is_empty());
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].key, "svc/live");
        assert_eq!(services[0].owner, 10);
        assert_eq!(services[0].lease_epoch, 3);
        assert_eq!(services[0].lease_until_ms, 2_000);
        assert_eq!(services[0].addr, "10.0.0.1:7000");
        assert!(services[0].clock_skew.is_none());
    }

    #[test]
    fn skewed_now_ms_u64_max_reports_diagnostic_and_expires_all() {
        let leases = BTreeMap::from([mk_lease("svc/a", Some(1), 1, 10_000)]);
        let kv = BTreeMap::from([mk_kv("svc/a/addr", b"127.0.0.1:8000")]);

        let (services, diags) =
            discover_with_diagnostics("svc/", &leases, &kv, u64::MAX, DEFAULT_MAX_SKEW_MS);
        assert!(services.is_empty());
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].key, "svc/a");
        assert_eq!(diags[0].local_now_ms, u64::MAX);
        assert_eq!(diags[0].delta_ms, u64::MAX - 10_000);
        assert_eq!(diags[0].direction, SkewDirection::BehindLocal);
    }

    #[test]
    fn far_future_lease_reports_ahead_skew_on_live_service() {
        let leases = BTreeMap::from([mk_lease("svc/future", Some(7), 2, 1_000_000)]);
        let kv = BTreeMap::from([mk_kv("svc/future/addr", b"127.0.0.1:8001")]);

        let (services, diags) = discover_with_diagnostics("svc/", &leases, &kv, 1_000, 60_000);
        assert_eq!(services.len(), 1);
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].direction, SkewDirection::AheadOfLocal);
        assert_eq!(diags[0].delta_ms, 999_000);
        assert_eq!(services[0].clock_skew, Some(diags[0].clone()));
    }
}
