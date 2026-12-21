//! Grants and slots: the receive side of a message. The slot rule is the
//! property most worth checking formally (N6).
//!
//! A slot has exactly one owner at any time: the receiver, or the single
//! sender it was granted to. Ownership returns to the receiver only
//! when no slot is outstanding.

/// One explicit slot a receiver hands to a sender: address, rkey, length,
/// and an index the completion carries back.
#[derive(Clone, Debug)]
pub struct ExplicitSlot {
    pub address: u64,
    pub rkey: u32,
    pub length: u32,
    pub index: u32,
}

/// What the receiver grants in a message: either a count of frames
/// (kind 0, UDP) or a list of explicit slots (kind 1, RDMA).
#[derive(Clone, Debug)]
pub enum Grant {
    Count(u32),
    Slots(Vec<ExplicitSlot>),
}

/// Who owns the granted slot right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    Receiver,
    Sender(u64),
}

/// The slot ledger.
pub struct Slots {
    owner: Owner,
    outstanding: usize,
    explicit: Vec<ExplicitSlot>,
}

impl Default for Slots {
    fn default() -> Self {
        Self::new()
    }
}

impl Slots {
    pub fn new() -> Self {
        Self {
            owner: Owner::Receiver,
            outstanding: 0,
            explicit: Vec::new(),
        }
    }

    /// Issue a grant: ownership moves from the receiver to the single
    /// sender it was granted to. Rejects an empty grant: a grant with
    /// nothing outstanding breaks the slot rule.
    pub fn grant(&mut self, grant: Grant) -> bool {
        if self.owner != Owner::Receiver {
            return false;
        }
        match grant {
            Grant::Count(n) if n > 0 => {
                self.outstanding = n as usize;
                self.owner = Owner::Sender(1);
                true
            }
            Grant::Slots(slots) if !slots.is_empty() => {
                self.explicit = slots;
                self.outstanding = self.explicit.len();
                self.owner = Owner::Sender(1);
                true
            }
            _ => false,
        }
    }

    /// Message complete: ownership returns to the receiver when no slot
    /// is outstanding.
    ///
    /// - `None` (a count grant) releases every slot.
    /// - `Some(index)` releases one explicit slot, found by its `index`
    ///   field. If the index is unknown, nothing is released and the
    ///   grant stays outstanding.
    pub fn complete(&mut self, index: Option<u32>) -> Owner {
        match index {
            None => {
                self.explicit.clear();
                self.outstanding = 0;
            }
            Some(i) => {
                if let Some(pos) = self.explicit.iter().position(|s| s.index == i) {
                    self.explicit.remove(pos);
                    self.outstanding = self.explicit.len();
                }
            }
        }
        if self.outstanding == 0 {
            self.owner = Owner::Receiver;
        }
        self.owner
    }

    pub fn is_receiver_owned(&self) -> bool {
        matches!(self.owner, Owner::Receiver)
    }

    pub fn explicit_slots(&self) -> usize {
        self.explicit.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_moves_ownership_to_sender() {
        let mut s = Slots::new();
        assert!(s.is_receiver_owned());
        assert!(s.grant(Grant::Count(1)));
        assert!(!s.is_receiver_owned());
    }

    #[test]
    fn complete_returns_ownership_to_receiver() {
        let mut s = Slots::new();
        s.grant(Grant::Count(2));
        let owner = s.complete(None);
        assert_eq!(owner, Owner::Receiver);
        assert!(s.is_receiver_owned());
    }

    #[test]
    fn explicit_slots_complete_by_index() {
        let mut s = Slots::new();
        s.grant(Grant::Slots(vec![
            ExplicitSlot { address: 0x1000, rkey: 0xdead, length: 4096, index: 0 },
            ExplicitSlot { address: 0x2000, rkey: 0x1234, length: 4096, index: 1 },
        ]));
        let owner = s.complete(Some(0));
        // One explicit slot is still outstanding; ownership stays with the sender.
        assert_eq!(owner, Owner::Sender(1));
        assert_eq!(s.explicit_slots(), 1);
        let owner = s.complete(Some(1));
        assert_eq!(owner, Owner::Receiver);
        assert_eq!(s.explicit_slots(), 0);
    }

    #[test]
    fn grant_is_refused_with_nothing_outstanding() {
        let mut s = Slots::new();
        assert!(!s.grant(Grant::Count(0)));
        assert!(!s.grant(Grant::Slots(vec![])));
        assert!(s.is_receiver_owned());
    }

    #[test]
    fn grant_is_refused_while_owner_is_sender() {
        let mut s = Slots::new();
        s.grant(Grant::Count(1));
        assert!(!s.grant(Grant::Count(1)));
    }

    #[test]
    fn complete_with_unknown_index_does_not_release_anything() {
        let mut s = Slots::new();
        s.grant(Grant::Slots(vec![
            ExplicitSlot { address: 0x1000, rkey: 0xdead, length: 4096, index: 0 },
            ExplicitSlot { address: 0x2000, rkey: 0x1234, length: 4096, index: 1 },
        ]));
        let owner = s.complete(Some(99));
        assert_eq!(owner, Owner::Sender(1));
        assert_eq!(s.explicit_slots(), 2);
    }

    #[test]
    fn grant_is_allowed_after_completion() {
        let mut s = Slots::new();
        assert!(s.grant(Grant::Count(1)));
        s.complete(None);
        assert!(s.is_receiver_owned());
        assert!(s.grant(Grant::Count(1)));
    }
}
