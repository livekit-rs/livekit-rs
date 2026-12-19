//! Port of upstream `pkg/rtc/user_packet_deduper.go`: the room-wide nonce
//! register that decides whether a `UserPacket` was already seen.
//!
//! The structure is an insertion-order chain, not a set and not a clock window.
//! `head` holds the newest nonce and lives outside the map; every admitted
//! nonce files the *previous* head under itself, so `seen` maps each nonce to
//! its successor. Once the chain reaches [`MAX_SIZE`] entries the oldest key is
//! unlinked from `tail`. A nonce recognised as a duplicate returns early and
//! therefore never moves the eviction order.

use std::collections::HashMap;

/// user_packet_deduper.go:25.
const MAX_SIZE: usize = 100;

#[derive(Default)]
pub(super) struct UserPacketDeduper {
    seen: HashMap<[u8; 16], [u8; 16]>,
    head: [u8; 16],
    tail: [u8; 16],
}

impl UserPacketDeduper {
    /// A fresh register: `NewUserPacketDeduper` leaves head and tail at the nil
    /// UUID, which is why an all-zero nonce is a duplicate from the first packet.
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// user_packet_deduper.go:41-66. True means suppress.
    ///
    /// The length check mirrors `uuid.FromBytes`, which fails on anything other
    /// than 16 bytes without inspecting the variant/version bits, so an empty or
    /// non-RFC-4122 nonce is simply not deduplicated. RoomService rejects a
    /// non-16-byte nonce earlier (roomservice.go:392); the participant data
    /// channel has no such rule, so it reaches here.
    pub(super) fn is_duplicate(&mut self, nonce: &[u8]) -> bool {
        let Ok(id) = <[u8; 16]>::try_from(nonce) else {
            return false;
        };
        if self.head == id {
            return true;
        }
        if self.seen.contains_key(&id) {
            return true;
        }
        self.seen.insert(self.head, id);
        self.head = id;
        if self.seen.len() == MAX_SIZE {
            let tail = self.tail;
            if let Some(&next) = self.seen.get(&tail) {
                self.tail = next;
            }
            self.seen.remove(&tail);
        }
        false
    }

    /// Test/observability hook: how many nonces are currently recognisable,
    /// which is the map plus the head that is not in it.
    #[cfg(test)]
    fn retained(&self) -> usize {
        self.seen.len() + 1
    }
}

/// The nonce form the suppression log carries. Upstream hands the raw bytes to
/// zap (`room.go:2340`), which base64s them; this tracer has no byte field.
pub(super) fn hex(nonce: &[u8]) -> String {
    nonce.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(tag: u8) -> [u8; 16] {
        let mut id = [0u8; 16];
        id[0] = tag;
        id
    }

    /// Admits every nonce from `n(from)` to `n(to)` inclusive, which is also how
    /// the other cases reach a given occupancy.
    fn insert(d: &mut UserPacketDeduper, from: u8, to: u8) {
        for k in from..=to {
            assert!(!d.is_duplicate(&n(k)), "nonce {k} must be admitted");
        }
    }

    #[test]
    fn capacity_up_to_a_hundred_inserts_suppresses_without_losing_the_oldest_nonce() {
        // The ladder the measured legs use: the only key evicted by the 100th
        // insert is the nil UUID, so the first real nonce still suppresses.
        for count in [98u8, 99, 100] {
            let mut d = UserPacketDeduper::new();
            insert(&mut d, 1, count);
            assert!(
                d.is_duplicate(&n(1)),
                "{count}: the oldest nonce is retained"
            );
            assert!(d.is_duplicate(&n(count)), "{count}: the head is retained");
            assert!(!d.is_duplicate(&n(200)), "{count}: a new nonce is admitted");
        }
    }

    #[test]
    fn the_hundred_and_first_insert_frees_the_oldest_nonce() {
        let mut d = UserPacketDeduper::new();
        insert(&mut d, 1, 101);
        assert!(d.is_duplicate(&n(2)), "n(2) is still retained");
        assert!(!d.is_duplicate(&n(1)), "n(1) was evicted");
        assert_eq!(d.retained(), MAX_SIZE);
    }

    #[test]
    fn an_admitted_replay_consumes_the_next_eviction_slot() {
        // Re-admitting n(1) at capacity files the old head and immediately
        // evicts, which frees n(2); admitting n(2) then frees n(3).
        let mut d = UserPacketDeduper::new();
        insert(&mut d, 1, 101);
        assert!(!d.is_duplicate(&n(1)));
        assert!(!d.is_duplicate(&n(2)), "re-admitting n(1) evicted n(2)");
        assert!(!d.is_duplicate(&n(3)), "admitting n(2) evicted n(3)");
        assert!(!d.is_duplicate(&n(4)), "admitting n(3) evicted n(4)");
        assert!(!d.is_duplicate(&n(5)), "admitting n(4) evicted n(5)");
        assert!(
            d.is_duplicate(&n(7)),
            "the window behind the cascade is retained"
        );
    }

    #[test]
    fn a_duplicate_returns_early_and_never_refreshes_the_chain() {
        let mut d = UserPacketDeduper::new();
        insert(&mut d, 1, 99);
        for _ in 0..5 {
            assert!(
                d.is_duplicate(&n(1)),
                "a recognised duplicate mutates nothing"
            );
        }
        insert(&mut d, 100, 101);
        // The touches did not move n(1) toward the head, so the 101st insert
        // evicts it exactly as it would have without them.
        assert!(!d.is_duplicate(&n(1)));
        assert!(d.is_duplicate(&n(3)), "n(2) was freed but n(3) is not");
    }

    #[test]
    fn the_nil_head_and_tail_suppress_an_all_zero_nonce_until_the_nil_key_is_evicted() {
        let mut d = UserPacketDeduper::new();
        assert!(
            d.is_duplicate(&[0u8; 16]),
            "the nil UUID is the initial head"
        );
        assert!(d.is_duplicate(&[0u8; 16]), "and stays the head");
        insert(&mut d, 1, 99);
        assert!(d.is_duplicate(&[0u8; 16]), "nil is still a map key");
        insert(&mut d, 100, 100);
        assert!(
            !d.is_duplicate(&[0u8; 16]),
            "the 100th insert evicted the nil key"
        );
        assert!(
            d.is_duplicate(&[0u8; 16]),
            "and zero suppresses again as the head"
        );
    }

    #[test]
    fn non_sixteen_byte_nonces_are_never_deduplicated() {
        // uuid.FromBytes fails on every length except 16, including empty.
        let mut d = UserPacketDeduper::new();
        for len in [0usize, 1, 5, 15, 17, 32] {
            let bytes = vec![0x5au8; len];
            for _ in 0..3 {
                assert!(!d.is_duplicate(&bytes), "length {len} is not deduped");
            }
        }
        assert_eq!(d.retained(), 1, "nothing entered the chain");
    }

    #[test]
    fn bytes_that_are_not_an_rfc4122_uuid_still_dedup() {
        // google/uuid checks the length only.
        let mut d = UserPacketDeduper::new();
        let raw = [7u8; 16];
        assert!(!d.is_duplicate(&raw));
        assert!(d.is_duplicate(&raw));
    }

    #[test]
    fn the_register_has_no_clock_so_a_replay_never_expires() {
        // The divergence this file removes: the previous room cache dropped a
        // nonce two seconds after admitting it. Nothing here can advance time.
        let mut d = UserPacketDeduper::new();
        assert!(!d.is_duplicate(&n(1)));
        assert!(d.is_duplicate(&n(1)));
        insert(&mut d, 2, 50);
        assert!(d.is_duplicate(&n(1)), "still retained after 49 more");
        assert_eq!(d.retained(), 51);
    }
}
