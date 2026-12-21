//! io_uring_enter counters, by call site (decision D3: diagnostics
//! are in-memory counters).
//!
//! Every place in the engine that issues an `io_uring_enter` counts
//! itself here: one named counter per site, split by the kind of
//! enter (submit-only, pure wait, submit-and-wait), plus the number
//! of CQEs harvested off each ring. Two tables:
//!
//! - RING sites are counted PER RING INSTANCE, on the instance the
//!   site drives. The server's hot path is its one shared lane ring,
//!   so `Ring::enters_snapshot` names exactly what that ring paid.
//!   Tests read their own instance: no cross-test interference.
//! - GLOBAL sites cover the plain `io_uring::IoUring` rings that do
//!   not go through `laneio::Ring` (the device's owned ring in
//!   standalone mode, the bench's simple UDP transport). They are
//!   process-wide atomics; none of them is on the attached read
//!   path.
//!
//! Costs on the hot path: two relaxed atomic adds per enter (the
//! enter itself is a syscall, orders of magnitude above that). The
//! JSON form is built only by the shutdown paths (stats line, lane
//! print) -- never per op.

use std::sync::atomic::{AtomicU64, Ordering};

/// Ring-driven sites, in `NAMES` order. A site is a CALL SITE in the
/// engine, not a method: `Ring::submit_at(SITE)` names who is
/// entering, so `laneio::RingState::submit` (one function, many
/// reasons) is counted once per reason, at the reason.
pub const N_SITES: usize = 9;

/// The bearer `reap`'s coop-taskrun flush: a submit with nothing
/// queued, entered so completions post on this thread.
pub const REAP_FLUSH: usize = 0;
/// The RX multishot (re-)arm's submit (arm_multishot_inner).
pub const ARM_MULTISHOT: usize = 1;
/// `send_batch`'s submit when no deferred window is open.
pub const SEND_BATCH: usize = 2;
/// `submit_tx` -- the close of a batched-send window.
pub const SUBMIT_TX: usize = 3;
/// `wait_for_completion`'s blocking enter (submit + min_complete=1).
pub const BEARER_WAIT: usize = 4;
/// The lane loop's end-of-round "flush anything left queued" submit.
pub const LANE_ROUND_SUBMIT: usize = 5;
/// The device's deferred-submit boundary (harvest tail / poll
/// boundary) through the lane source.
pub const DEVICE_SUBMIT: usize = 6;
/// The bearer's drop/shutdown submit.
pub const SHUTDOWN_SUBMIT: usize = 7;
/// Any other `Ring::wait` caller (none on the server today).
pub const OTHER_WAIT: usize = 8;

pub const NAMES: [&str; N_SITES] = [
    "bearer_reap_flush",
    "bearer_arm_multishot",
    "bearer_send_batch",
    "bearer_submit_tx",
    "bearer_wait",
    "lane_round_submit",
    "device_submit",
    "bearer_shutdown_submit",
    "ring_wait_other",
];

/// Global (plain-ring) sites, in `GLOBAL_NAMES` order. Off the
/// attached read path: the device's owned ring is closed when a lane
/// source is attached, and the UDP transport is the bench's.
pub const N_GLOBAL: usize = 3;
/// The device's standalone synchronous `submit_and_wait(1)`
/// (`wait_for` / `harvest_more` -- refused in attached mode).
pub const G_OWNED_SYNC: usize = 0;
/// The device's standalone owned-ring submit (`submit_pending`).
pub const G_OWNED_SUBMIT: usize = 1;
/// The bench UDP transport's rearm/submit.
pub const G_UDP_SUBMIT: usize = 2;

pub const GLOBAL_NAMES: [&str; N_GLOBAL] =
    ["device_owned_sync", "device_owned_submit", "udp_submit"];

/// One site's counters: enters by kind. `wait` (a pure blocking
/// enter with nothing to submit) has no issuer today -- the schema
/// keeps the slot so a future site cannot silently blur kinds.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct SiteSnapshot {
    pub submit_only: u64,
    pub wait: u64,
    pub both: u64,
}

impl SiteSnapshot {
    pub fn total(&self) -> u64 {
        self.submit_only + self.wait + self.both
    }
}

/// One ring's (or the process') full counter table.
#[derive(Clone, Copy)]
pub struct Snapshot {
    pub sites: [SiteSnapshot; N_SITES],
    /// CQEs harvested off this ring (drained out of the kernel CQ).
    pub cqes: u64,
    pub global: [SiteSnapshot; N_GLOBAL],
}

impl Default for Snapshot {
    fn default() -> Self {
        Snapshot {
            sites: [SiteSnapshot::default(); N_SITES],
            cqes: 0,
            global: [SiteSnapshot::default(); N_GLOBAL],
        }
    }
}

impl Snapshot {
    pub fn total_enters(&self) -> u64 {
        self.sites.iter().map(SiteSnapshot::total).sum::<u64>()
            + self.global.iter().map(SiteSnapshot::total).sum::<u64>()
    }
}

/// One counter triple. Atomics: relaxed is right -- these are
/// diagnostics, not synchronization.
pub struct Site {
    submit_only: AtomicU64,
    wait: AtomicU64,
    both: AtomicU64,
}

impl Site {
    pub(crate) const fn new() -> Self {
        Site {
            submit_only: AtomicU64::new(0),
            wait: AtomicU64::new(0),
            both: AtomicU64::new(0),
        }
    }

    pub(crate) fn count(&self, both: bool) {
        if both {
            self.both.fetch_add(1, Ordering::Relaxed);
        } else {
            self.submit_only.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> SiteSnapshot {
        SiteSnapshot {
            submit_only: self.submit_only.load(Ordering::Relaxed),
            wait: self.wait.load(Ordering::Relaxed),
            both: self.both.load(Ordering::Relaxed),
        }
    }
}

impl Default for Site {
    fn default() -> Self {
        Site::new()
    }
}

/// The global (plain-ring) table.
static GLOBAL_SITES: [Site; N_GLOBAL] = [const { Site::new() }; N_GLOBAL];
static GLOBAL_CQES: AtomicU64 = AtomicU64::new(0);

pub fn global_count(site: usize, both: bool) {
    GLOBAL_SITES[site].count(both);
}

pub fn global_cqes_add(n: u64) {
    GLOBAL_CQES.fetch_add(n, Ordering::Relaxed);
}

pub fn global_snapshot() -> [SiteSnapshot; N_GLOBAL] {
    let mut out = [SiteSnapshot::default(); N_GLOBAL];
    for (i, s) in out.iter_mut().enumerate() {
        *s = GLOBAL_SITES[i].snapshot();
    }
    out
}

pub fn global_cqes() -> u64 {
    GLOBAL_CQES.load(Ordering::Relaxed)
}

/// Full snapshot across a ring's per-instance table and the global
/// table. Ring snapshots are exact for their instance; the global
/// table is process-wide (one plain-ring owner in tests -- parallel
/// tests touching two plain rings would interleave there).
pub fn snapshot_for(sites: &[Site; N_SITES], cqes: &AtomicU64) -> Snapshot {
    let mut out = Snapshot::default();
    for (i, s) in out.sites.iter_mut().enumerate() {
        *s = sites[i].snapshot();
    }
    out.cqes = cqes.load(Ordering::Relaxed);
    out.global = global_snapshot();
    out
}

/// Site name (ring table then global table).
pub fn site_name(ring_site: usize) -> &'static str {
    NAMES[ring_site]
}

/// The JSON object for a snapshot, e.g.
/// `{"sites":{"bearer_reap_flush":{"submit":1,"wait":0,"both":0},...},"global":{...},"cqes":N}`.
/// Built only on shutdown paths; allocation there is fine (D3
/// bounds the hot path, not the printout). Ring sites and global
/// sites are separate objects; global sites with zero total are
/// omitted to keep the line short.
pub fn json(snap: &Snapshot) -> String {
    let mut out = String::with_capacity(64 * N_SITES);
    out.push_str("{\"sites\":{");
    for (i, name) in NAMES.iter().enumerate() {
        let s = &snap.sites[i];
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(name);
        out.push('"');
        out.push_str(&format!(
            ":{{\"submit\":{},\"wait\":{},\"both\":{}}}",
            s.submit_only, s.wait, s.both
        ));
    }
    out.push_str("},\"global\":{");
    let mut first = true;
    for (i, name) in GLOBAL_NAMES.iter().enumerate() {
        let s = &snap.global[i];
        if s.total() == 0 {
            continue;
        }
        if !first {
            out.push(',');
        }
        first = false;
        out.push('"');
        out.push_str(name);
        out.push('"');
        out.push_str(&format!(
            ":{{\"submit\":{},\"wait\":{},\"both\":{}}}",
            s.submit_only, s.wait, s.both
        ));
    }
    out.push_str(&format!("}},\"cqes\":{}}}", snap.cqes));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The census rides the server's hand-built `stats` line, and the
    /// harness parses that line as JSON: a dropped quote anywhere makes
    /// the whole line unparseable and silently loses every field on it
    /// (2026-12-18: unquoted site names did exactly that for a day).
    /// The engine builds JSON by hand, so the guard is structural:
    /// outside of string literals only punctuation and digits remain,
    /// and every brace closes.
    #[test]
    fn json_names_are_quoted_and_braces_balance() {
        let mut snap = Snapshot::default();
        snap.sites[DEVICE_SUBMIT].submit_only = 3;
        snap.global[G_OWNED_SYNC].both = 7;
        snap.cqes = 11;
        let out = json(&snap);

        let mut rest = String::new();
        let mut in_str = false;
        for c in out.chars() {
            match c {
                '"' => in_str = !in_str,
                _ if !in_str => rest.push(c),
                _ => {}
            }
        }
        assert!(!in_str, "unterminated string literal: {out}");
        let bare: String = rest
            .chars()
            .filter(|c| c.is_ascii_alphabetic() || *c == '_')
            .collect();
        assert!(
            bare.is_empty(),
            "a name outside a string literal ({bare}): {out}"
        );
        let depth = rest.chars().filter(|c| *c == '{').count()
            - rest.chars().filter(|c| *c == '}').count();
        assert_eq!(depth, 0, "unbalanced braces: {out}");
        assert!(out.contains("\"device_submit\":{\"submit\":3"), "{out}");
        assert!(out.contains("\"device_owned_sync\":{\"submit\":0,\"wait\":0,\"both\":7}"), "{out}");
    }
}
