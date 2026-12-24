//! Failure-proximity repair prioritization for replicated and EC pools.

use cnode::ProtectionSpec;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Coarse urgency tier derived from remaining shard failure slack.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepairUrgency {
    /// Zero surviving slack: one more failure causes data loss.
    Critical { slack: u8 },
    /// One shard of slack remaining.
    High { slack: u8 },
    /// Two or more shards of slack remaining.
    Normal { slack: u8 },
}

/// Returned when a job has fewer surviving shards than needed to reconstruct.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error, Serialize, Deserialize)]
#[error("unrecoverable: {surviving} surviving shards < minimum recoverable {min_recoverable}")]
pub struct UnrecoverableError {
    pub surviving: u8,
    pub min_recoverable: u8,
}

/// Total ordering where higher values represent more urgent repairs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RepairPriority {
    /// `u8::MAX - slack` (smaller slack => higher priority).
    pub slack_inv: u8,
    /// `min_recoverable` drives at risk (`k` for EC/ULRC, `1` for Replicate).
    pub hazard_drives: u8,
    /// Failure-domain risk score in basis points (0..=10_000).
    pub domain_risk_bps: u16,
    /// Metadata pools break ties ahead of data pools.
    pub is_meta_pool: bool,
    /// `u64::MAX - created_at_ms` (older jobs => higher priority).
    pub age_inv: u64,
}

impl RepairPriority {
    /// Returns the remaining shard slack (`0` means critical).
    pub fn slack(&self) -> u8 {
        u8::MAX - self.slack_inv
    }

    /// Returns the coarse urgency tier for this priority.
    pub fn urgency(&self) -> RepairUrgency {
        let slack = self.slack();
        match slack {
            0 => RepairUrgency::Critical { slack },
            1 => RepairUrgency::High { slack },
            _ => RepairUrgency::Normal { slack },
        }
    }

    /// Encodes a monotonic inverted 16-bit bucket (`0` = highest urgency,
    /// `65535` = lowest urgency) suitable for ascending lexicographic KV key
    /// scans under `rnode/prio/{inv_prio:05}/{job_id}`.
    ///
    /// Bit layout (MSB to LSB):
    /// - bits 15..=12 (4 bits): `slack.min(15)` (lower slack sorts first)
    /// - bits 11..=6  (6 bits): `63 - hazard_drives.min(63)` (wider stripes first)
    /// - bits 5..=1   (5 bits): `31 - scaled(domain_risk_bps)` (higher risk first)
    /// - bit  0       (1 bit):  `0` if `is_meta_pool`, `1` otherwise
    pub fn inv_prio_bucket(&self) -> u16 {
        let slack_bits = (self.slack().min(15) as u16) << 12;
        let hazard_inv = (63u16.saturating_sub(self.hazard_drives.min(63) as u16)) << 6;
        let risk_scaled = ((self.domain_risk_bps.min(10_000) as u32 * 31) / 10_000) as u16;
        let risk_inv = 31u16.saturating_sub(risk_scaled) << 1;
        let meta_inv = if self.is_meta_pool { 0u16 } else { 1u16 };
        slack_bits | hazard_inv | risk_inv | meta_inv
    }
}

/// Minimum number of surviving shards required to read/reconstruct data.
pub fn min_recoverable_shards(spec: &ProtectionSpec) -> u8 {
    match *spec {
        ProtectionSpec::Replicate { .. } => 1,
        ProtectionSpec::Ec { k, .. } => k,
        ProtectionSpec::UniformLrc { k, .. } => k,
    }
}

/// Computes failure-proximity priority for a degraded PG or chunk.
///
/// Returns `Err(UnrecoverableError)` if `surviving_shards < min_recoverable_shards(spec)`.
pub fn compute_priority(
    spec: &ProtectionSpec,
    surviving_shards: u8,
    domain_risk_bps: u16,
    is_meta_pool: bool,
    created_at_ms: u64,
) -> Result<RepairPriority, UnrecoverableError> {
    let min_recoverable = min_recoverable_shards(spec);
    if surviving_shards < min_recoverable {
        return Err(UnrecoverableError {
            surviving: surviving_shards,
            min_recoverable,
        });
    }
    let slack = match *spec {
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let guaranteed_floor =
                (k as usize + l as usize + g as usize).saturating_sub(g as usize + 1) as u8;
            surviving_shards.saturating_sub(guaranteed_floor)
        }
        _ => surviving_shards - min_recoverable,
    };
    Ok(RepairPriority {
        slack_inv: u8::MAX - slack,
        hazard_drives: min_recoverable,
        domain_risk_bps,
        is_meta_pool,
        age_inv: u64::MAX - created_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ec_and_replicate_priority_ordering() {
        let ec_8_2 = ProtectionSpec::Ec {
            k: 8,
            m: 2,
            stripe_unit: 4096,
        };
        let ec_8_3 = ProtectionSpec::Ec {
            k: 8,
            m: 3,
            stripe_unit: 4096,
        };
        let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

        let p_ec82_8 = compute_priority(&ec_8_2, 8, 0, false, 100).unwrap();
        let p_rep32_1 = compute_priority(&rep_3_2, 1, 0, false, 100).unwrap();
        let p_ec83_9 = compute_priority(&ec_8_3, 9, 0, false, 100).unwrap();
        let p_rep32_2 = compute_priority(&rep_3_2, 2, 0, false, 100).unwrap();
        let p_ec83_10 = compute_priority(&ec_8_3, 10, 0, false, 100).unwrap();

        assert_eq!(p_ec82_8.urgency(), RepairUrgency::Critical { slack: 0 });
        assert_eq!(p_ec82_8.hazard_drives, 8);
        assert_eq!(p_rep32_1.urgency(), RepairUrgency::Critical { slack: 0 });
        assert_eq!(p_rep32_1.hazard_drives, 1);
        assert_eq!(p_ec83_9.urgency(), RepairUrgency::High { slack: 1 });
        assert_eq!(p_rep32_2.urgency(), RepairUrgency::High { slack: 1 });
        assert_eq!(p_ec83_10.urgency(), RepairUrgency::Normal { slack: 2 });

        assert!(p_ec82_8 > p_rep32_1);
        assert!(p_rep32_1 > p_ec83_9);
        assert!(p_ec83_9 > p_rep32_2);
        assert!(p_rep32_2 > p_ec83_10);

        // Inverted buckets preserve descending urgency in ascending numeric order.
        assert!(p_ec82_8.inv_prio_bucket() < p_rep32_1.inv_prio_bucket());
        assert!(p_rep32_1.inv_prio_bucket() < p_ec83_9.inv_prio_bucket());
        assert!(p_ec83_9.inv_prio_bucket() < p_rep32_2.inv_prio_bucket());
        assert!(p_rep32_2.inv_prio_bucket() < p_ec83_10.inv_prio_bucket());
    }

    #[test]
    fn inv_prio_bucket_respects_risk_and_meta_tie_breakers() {
        let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
        let high_risk = compute_priority(&rep, 2, 6666, false, 100).unwrap();
        let low_risk_meta = compute_priority(&rep, 2, 3333, true, 100).unwrap();
        let low_risk_data = compute_priority(&rep, 2, 3333, false, 100).unwrap();
        assert!(high_risk.inv_prio_bucket() < low_risk_meta.inv_prio_bucket());
        assert!(low_risk_meta.inv_prio_bucket() < low_risk_data.inv_prio_bucket());
    }

    #[test]
    fn ec_8_2_with_7_surviving_is_unrecoverable() {
        let ec_8_2 = ProtectionSpec::Ec {
            k: 8,
            m: 2,
            stripe_unit: 4096,
        };
        let err = compute_priority(&ec_8_2, 7, 0, false, 100).unwrap_err();
        assert_eq!(
            err,
            UnrecoverableError {
                surviving: 7,
                min_recoverable: 8,
            }
        );
    }

    #[test]
    fn dynamic_rescoring_escalates_on_second_failure() {
        let ec_8_2 = ProtectionSpec::Ec {
            k: 8,
            m: 2,
            stripe_unit: 4096,
        };
        let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

        let ec_one_lost = compute_priority(&ec_8_2, 9, 0, false, 50).unwrap();
        let rep_two_lost = compute_priority(&rep_3_2, 1, 0, false, 60).unwrap();
        assert!(rep_two_lost > ec_one_lost);

        // Second drive fails on Ec(8,2) -> now 8/10 surviving (slack=0, hazard=8).
        let ec_two_lost = compute_priority(&ec_8_2, 8, 0, false, 50).unwrap();
        assert!(ec_two_lost > rep_two_lost);
        assert!(ec_two_lost.inv_prio_bucket() < rep_two_lost.inv_prio_bucket());
    }

    #[test]
    fn ulrc_priority_ordering_and_slack() {
        // ulrc:6:2:2 => total=10, guaranteed_tolerance=g+1=3, guaranteed_floor=7, hazard_drives=6.
        let ulrc_6_2_2 = ProtectionSpec::UniformLrc {
            k: 6,
            l: 2,
            g: 2,
            stripe_unit: 4096,
        };
        let ec_8_2 = ProtectionSpec::Ec {
            k: 8,
            m: 2,
            stripe_unit: 4096,
        };
        let rep_3_2 = ProtectionSpec::Replicate { n: 3, w: 2 };

        assert_eq!(min_recoverable_shards(&ulrc_6_2_2), 6);

        let p_ulrc_9 = compute_priority(&ulrc_6_2_2, 9, 0, false, 100).unwrap();
        let p_ulrc_8 = compute_priority(&ulrc_6_2_2, 8, 0, false, 100).unwrap();
        let p_ulrc_7 = compute_priority(&ulrc_6_2_2, 7, 0, false, 100).unwrap();
        let p_ulrc_6 = compute_priority(&ulrc_6_2_2, 6, 0, false, 100).unwrap();
        let p_ec82_8 = compute_priority(&ec_8_2, 8, 0, false, 100).unwrap();
        let p_rep32_1 = compute_priority(&rep_3_2, 1, 0, false, 100).unwrap();

        assert_eq!(p_ulrc_9.urgency(), RepairUrgency::Normal { slack: 2 });
        assert_eq!(p_ulrc_9.hazard_drives, 6);
        assert_eq!(p_ulrc_8.urgency(), RepairUrgency::High { slack: 1 });
        assert_eq!(p_ulrc_8.hazard_drives, 6);
        assert_eq!(p_ulrc_7.urgency(), RepairUrgency::Critical { slack: 0 });
        assert_eq!(p_ulrc_7.hazard_drives, 6);
        assert_eq!(p_ulrc_6.urgency(), RepairUrgency::Critical { slack: 0 });
        assert_eq!(p_ulrc_6.hazard_drives, 6);

        assert!(p_ec82_8 > p_ulrc_7);
        assert!(p_ulrc_7 > p_rep32_1);
        assert!(p_rep32_1 > p_ulrc_8);
        assert!(p_ulrc_8 > p_ulrc_9);
    }

    #[test]
    fn ulrc_below_k_surviving_is_unrecoverable() {
        let ulrc_6_2_2 = ProtectionSpec::UniformLrc {
            k: 6,
            l: 2,
            g: 2,
            stripe_unit: 4096,
        };
        let err = compute_priority(&ulrc_6_2_2, 5, 0, false, 100).unwrap_err();
        assert_eq!(
            err,
            UnrecoverableError {
                surviving: 5,
                min_recoverable: 6,
            }
        );
    }
}
