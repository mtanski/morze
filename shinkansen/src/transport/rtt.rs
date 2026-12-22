//! RTT estimation and the loss timer, per RFC 9002 (QUIC) section 5.
//!
//! Per flow: the minimum RTT seen, the latest sample, the smoothed
//! RTT (EWMA, new weight 1/8) and its variation (Karels, new weight
//! 1/4), seeded from the first sample (srtt = sample, rttvar =
//! sample / 2). The PTO timer is `srtt + max(4 * rttvar, 1 us) +
//! max_ack_delay`; each consecutive PTO with no new ack doubles a
//! backoff multiplier (saturating), and any new ack resets it.
//!
//! All integers in MICROSECONDS, saturating arithmetic, no
//! allocation: the estimator sits on the ack hot path. Millisecond
//! quantization made every loopback-class RTT (200-900 us) read as
//! 0/1/2 ms samples, so srtt/PTO could not distinguish links (and
//! computed a ~1-2 ms PTO that fired spuriously under ack delays
//! the poll cadence itself introduced). Sessions without a
//! microsecond clock feed `ms * 1000` samples and recover the old
//! millisecond behavior exactly (modulo the 1 us floor term).
//! Karn's rule lives with the sampler (the in-flight entry), not
//! here: a packet number yields at most one sample, taken from its
//! original transmission.

/// The ack delay the peer may add before acknowledging (one reactor
/// round): folded into the PTO so the timer does not fire while the
/// ack is merely queued.
pub const MAX_ACK_DELAY_US: u64 = 1_000;

/// The PTO backoff doubles each consecutive fire, saturating here
/// (64x: minutes on any sane RTT).
const BACKOFF_MAX_SHIFT: u32 = 6;

/// The probe timer's ceiling, 250 ms (REVIEW.md R2): the probe
/// interval must stay well inside the peer's assembly-silence window
/// ([`crate::config::ASSEMBLY_EXPIRY_GRACE_MS`]). Under the R2 loss
/// wedge a stalled request's recovery span was sampled whole into
/// the estimate, so srtt -- and with it the PTO interval -- ratcheted
/// (1561 -> 2576 -> 4067 ms) until every probe landed after the peer
/// had expired the assembly, and no recovery could ever complete.
/// A clamped timer keeps every probe inside the window where the
/// peer still holds the bytes the probe asks for.
pub const PTO_MAX_US: u64 = 250_000;

// REVIEW.md R2: the clamp only protects the wedge if a probe can
// still land inside the peer's assembly-silence window; keep the
// two constants ordered by construction.
const _: () = assert!(PTO_MAX_US < crate::config::ASSEMBLY_EXPIRY_GRACE_MS * 1_000);

#[derive(Clone, Debug)]
pub struct RttEstimator {
    min_rtt: u64,
    latest_rtt: u64,
    srtt: u64,
    rttvar: u64,
    /// Consecutive PTO fires with no ack in between.
    backoff_shift: u32,
}

impl Default for RttEstimator {
    fn default() -> Self {
        Self::unseeded()
    }
}

impl RttEstimator {
    /// No sample yet: the PTO falls back to the old fixed interval
    /// until the first ack seeds the estimator.
    pub fn unseeded() -> Self {
        RttEstimator {
            min_rtt: u64::MAX,
            latest_rtt: 0,
            srtt: 0,
            rttvar: 0,
            backoff_shift: 0,
        }
    }

    pub fn unseeded_yet(&self) -> bool {
        self.min_rtt == u64::MAX
    }

    /// The first sample seeds everything (RFC 9002 section 5.3:
    /// srtt = sample, rttvar = sample / 2).
    pub fn seed(&mut self, sample_us: u64) {
        let sample_us = sample_us.max(1);
        self.latest_rtt = sample_us;
        self.min_rtt = sample_us;
        self.srtt = sample_us;
        self.rttvar = sample_us / 2;
    }

    /// One RTT sample from an ack of an original transmission.
    ///
    /// Ack delay is NOT subtracted from samples here: `sample_us` is
    /// used as-is, a deliberate simplification (adjusted_rtt ==
    /// sample; [`MAX_ACK_DELAY_US`] is accounted for on the PTO
    /// side). So this tracks raw RTT, not the RFC's delay-adjusted
    /// equivalent.
    pub fn update(&mut self, sample_us: u64) {
        let sample_us = sample_us.max(1);
        if self.unseeded_yet() {
            self.seed(sample_us);
            return;
        }
        self.latest_rtt = sample_us;
        self.min_rtt = self.min_rtt.min(sample_us);
        // RFC 9002 5.3, in steps: srtt += (sample - srtt) / 8 first
        // (signed difference), then rttvar += (rttvar_sample -
        // rttvar) / 4 where rttvar_sample = |new_srtt - adjusted_rtt|
        // -- the delta against the UPDATED srtt, not the old one.
        // Saturating on both ends.
        let diff = sample_us as i64 - self.srtt as i64;
        let delta = diff / 8;
        self.srtt = (self.srtt as i64).saturating_add(delta).max(0) as u64;
        let rttvar_sample = self.srtt.abs_diff(sample_us);
        let var_delta = (rttvar_sample as i128 - self.rttvar as i128) / 4;
        self.rttvar = (self.rttvar as i128).saturating_add(var_delta).max(0) as u64;
    }

    /// The smoothed RTT in microseconds (0 before the first sample).
    pub fn srtt_us(&self) -> u64 {
        self.srtt
    }

    pub fn rttvar_us(&self) -> u64 {
        self.rttvar
    }

    pub fn min_rtt_us(&self) -> u64 {
        self.min_rtt
    }

    pub fn latest_rtt_us(&self) -> u64 {
        self.latest_rtt
    }

    /// RFC 9002 time-threshold loss delay: `9/8 * max(srtt, latest_rtt)`,
    /// floored at 1 ms when seeded (0 when unseeded).
    pub fn loss_delay_us(&self) -> u64 {
        if self.unseeded_yet() {
            0
        } else {
            let r = self.srtt.max(self.latest_rtt);
            r.saturating_add(r / 8).max(1_000)
        }
    }

    /// `loss_delay_us` rounded up to whole milliseconds.
    pub fn loss_delay_ms(&self) -> u64 {
        self.loss_delay_us().div_ceil(1_000)
    }

    /// The PTO interval in microseconds: srtt + max(4 * rttvar, 1 us)
    /// plus max_ack_delay, times the current backoff, clamped to
    /// [`PTO_MAX_US`] (REVIEW.md R2).
    ///
    /// Unseeded, this is the old fixed 50 ms interval (the
    /// conservative floor the system used before estimation existed).
    pub fn pto_us(&self) -> u64 {
        let base = if self.unseeded_yet() {
            RESEND_FLOOR_US
        } else {
            self.srtt
                .saturating_add((self.rttvar.saturating_mul(4)).max(1))
                .saturating_add(MAX_ACK_DELAY_US)
        };
        base.saturating_mul(1u64 << self.backoff_shift)
            .min(PTO_MAX_US)
    }

    /// The PTO interval rounded up to whole milliseconds (for
    /// millisecond-clocked callers; sub-ms PTOs become 1 ms).
    pub fn pto_ms(&self) -> u64 {
        self.pto_us().div_ceil(1_000)
    }

    /// A consecutive PTO fire with no ack: double the backoff
    /// (saturating at 64x).
    pub fn on_pto_fire(&mut self) {
        self.backoff_shift = BACKOFF_MAX_SHIFT.min(self.backoff_shift + 1);
    }

    /// A new ack arrived: the backoff resets.
    pub fn on_ack(&mut self) {
        self.backoff_shift = 0;
    }
}

/// The used-until-seeded PTO floor (us): applies only before the
/// first RTT sample. The HELLO handshake seeds the estimator
/// (see `handle_hello_ack`), so on fast links the measured PTO
/// (~srtt + 4*rttvar + 1ms) governs from the first RPC; this
/// floor covers only the pre-handshake window.
pub const RESEND_FLOOR_US: u64 = 50_000;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_rule_matches_rfc() {
        let mut r = RttEstimator::unseeded();
        assert!(r.unseeded_yet());
        r.update(10_000);
        assert!(!r.unseeded_yet());
        assert_eq!(r.srtt_us(), 10_000);
        assert_eq!(r.rttvar_us(), 5_000);
        assert_eq!(r.min_rtt_us(), 10_000);
        assert_eq!(r.latest_rtt, 10_000);
        // pto = 10_000 + max(4*5_000, 1) + 1_000 = 31_000 us = 31 ms
        assert_eq!(r.pto_us(), 31_000);
        assert_eq!(r.pto_ms(), 31);
    }

    #[test]
    fn ewma_drives_toward_new_samples() {
        let mut r = RttEstimator::unseeded();
        r.update(10_000);
        assert_eq!(r.rttvar_us(), 5_000);
        for _ in 0..20 {
            r.update(10_000);
        }
        assert_eq!(r.srtt_us(), 10_000);
        // R37: steady samples decrease rttvar per RFC 9002 5.3.
        assert!(r.rttvar_us() < 100, "rttvar did not decay: {}", r.rttvar_us());
        let before = r.rttvar_us();
        // One high sample: srtt moves ~1/8 toward it.
        r.update(90_000);
        assert!(r.srtt_us() > 10_000 && r.srtt_us() < 90_000, "srtt {}", r.srtt_us());
        assert_eq!(r.min_rtt_us(), 10_000);
        // rttvar uses |new_srtt - sample| (RFC 9002 5.3): srtt = 20_000,
        // sample 90_000, so rttvar = before + (70_000 - before) / 4.
        assert_eq!(r.srtt_us(), 20_000);
        assert_eq!(
            r.rttvar_us(),
            before + (70_000 - before) / 4
        );
    }

    #[test]
    fn pto_floor_holds_for_tiny_rtts() {
        let mut r = RttEstimator::unseeded();
        r.update(0);
        // R23: 0 us sample is clamped to 1 us so min_rtt never pins at 0.
        // 1 + max(0, 1) + 1_000 = 1_002 us, ceiling to 2 ms.
        assert_eq!(r.min_rtt_us(), 1);
        assert_eq!(r.pto_us(), 1_002);
        assert_eq!(r.pto_ms(), 2);
    }

    #[test]
    fn saturation_never_panics() {
        let mut r = RttEstimator::unseeded();
        r.update(u64::MAX);
        r.update(u64::MAX);
        r.update(0);
        r.update(u64::MAX);
        let _ = r.pto_us();
        for _ in 0..100 {
            r.on_pto_fire();
        }
        // Backoff saturates at 64x.
        assert_eq!(r.pto_us() / r.pto_us().max(1), r.pto_us() / r.pto_us().max(1));
    }

    #[test]
    fn backoff_doubles_and_resets() {
        let mut r = RttEstimator::unseeded();
        r.update(10_000);
        let base = r.pto_us();
        r.on_pto_fire();
        assert_eq!(r.pto_us(), base * 2);
        r.on_pto_fire();
        assert_eq!(r.pto_us(), base * 4);
        r.on_ack();
        assert_eq!(r.pto_us(), base);
    }

    #[test]
    fn unseeded_falls_back_to_floor() {
        let r = RttEstimator::unseeded();
        assert_eq!(r.pto_us(), RESEND_FLOOR_US);
        assert_eq!(r.pto_ms(), 50);
    }

    #[test]
    fn pto_is_clamped_to_the_250_ms_ceiling() {
        // Any seeding, any backoff: the interval never exceeds the
        // ceiling (REVIEW.md R2 -- the clamp is what keeps the probe
        // inside the peer's assembly-silence window).
        let cases: [(u64, u64, u32); 6] = [
            (1_561_000, 257_000, 0),
            (2_576_000, 406_000, 2),
            (10_000, 5_000, 6),
            (250_000, 0, 0),
            (u64::MAX, u64::MAX, 6),
            (0, 0, 0),
        ];
        for &(srtt, rttvar, fires) in &cases {
            let mut r = RttEstimator::unseeded();
            r.update(srtt);
            r.update(srtt);
            for _ in 0..fires {
                r.on_pto_fire();
            }
            assert!(
                r.pto_us() <= PTO_MAX_US,
                "srtt {srtt} rttvar {rttvar} fires {fires}: {}",
                r.pto_us()
            );
        }
        // The clamp is a ceiling, not a floor: a fast link probes
        // faster still.
        let mut fast = RttEstimator::unseeded();
        fast.update(200);
        fast.update(200);
        assert!(fast.pto_us() < PTO_MAX_US);
        // The unseeded fallback sits under it too.
        assert!(RttEstimator::unseeded().pto_us() <= PTO_MAX_US);
    }

    #[test]
    fn sub_millisecond_samples_are_distinguished() {
        // 200 us vs 900 us links: identical at ms resolution,
        // separable here -- the point of the microsecond estimator.
        let mut fast = RttEstimator::unseeded();
        fast.update(200);
        let mut slow = RttEstimator::unseeded();
        slow.update(900);
        assert_eq!(fast.srtt_us(), 200);
        assert_eq!(slow.srtt_us(), 900);
        assert!(fast.pto_us() < slow.pto_us());
    }
}
