//! Domain tags for the lane ring's completion routing.
//!
//! A `user_data` whose TOP 16 bits equal a known domain constant
//! belongs to that domain; everything else is untagged (0). The
//! network bearer's existing RX/TX `user_data` values start with
//! 0x5348 ("SH") in the top bits... they do NOT: 0x5348_494E_4B53
//! and 0x5348_494E_4B53_0000 carry 0x0000 in the TOP 16 bits, so
//! they are untagged in this namespace and the bearer keeps its own
//! RX/TX matching. "Tagged" here means strictly: the top 16 bits
//! equal one of the constants below.

/// "NS": the network bearer's domain (reserved for bearers that
/// tag their own completions; today's bearer matches RX/TX by its
/// own untagged user_data values).
pub const DOMAIN_NETWORK: u16 = 0x4E53;

/// "DV": the block device's domain (diskio's device stamps this
/// into every SQE it submits through a lane ring it does not own).
pub const DOMAIN_DEVICE: u16 = 0x4456;

/// "TC": the TCP socket domain (`TcpSource` stamps this into every
/// SQE it submits through a lane ring).
pub const DOMAIN_TCP: u16 = 0x5443;

/// "WK": the lane wakeup doorbell domain (`LaneWaker` stamps this
/// into `PollAdd` SQEs for its `eventfd`).
pub const DOMAIN_WAKE: u16 = 0x574B;

/// Stamp `domain` into the TOP 16 bits of a `user_data` value: the
/// low 48 bits stay the domain's own token space.
#[inline]
pub const fn tag(domain: u16) -> u64 {
    (domain as u64) << 48
}

/// The domain of a `user_data` value: the top 16 bits, 0 when they
/// are zero (untagged/legacy -- never a registered domain here).
#[inline]
pub fn domain_of(user_data: u64) -> u16 {
    (user_data >> 48) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_hit_the_top_sixteen_bits() {
        assert_eq!(tag(DOMAIN_DEVICE), 0x4456_0000_0000_0000);
        assert_eq!(tag(0), 0);
        assert_eq!(domain_of(0x0000_FFFF_FFFF_FFFF), 0);
        assert_eq!(domain_of(0xFFFF_0000_0000_0001), 0xFFFF);
    }
}
