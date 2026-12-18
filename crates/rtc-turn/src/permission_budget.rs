//! Per-source distinct-peer-IP budget (`turn.per_allocation_permission_limit`).
//!
//! Mirrors LiveKit's `turnPermissionBudget` (`pkg/service/turnpermission.go:22-91` at the
//! pinned 1.14.0 oracle): while a client source holds at least one allocation, at most `limit`
//! distinct peer IPs are admitted for it. A peer stays charged until the source's *last*
//! allocation closes — permissions expiring on their own do not give the slot back — because
//! bounding the accounting would otherwise need a timer per charge. The pinned server's
//! permission callback carries no destination, so sources shared across listener addresses
//! conservatively share one budget (`turnpermission.go:26-28`).

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};

use crate::allocation::{ClientAddr, FiveTuple, Transport};
use crate::policy::unmap;

/// Budget key: the client source as the pinned server names it, transport plus address
/// including the port. Go builds the same key in `srcAddrKey` (`pkg/service/turnquota.go:80-87`),
/// `Network() + "|" + String()`, so a UDP and a TCP client behind the same `ip:port` are two
/// sources with two budgets.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SourceKey {
    transport: Transport,
    client: ClientAddr,
}

impl SourceKey {
    fn of(ft: &FiveTuple) -> SourceKey {
        SourceKey {
            transport: ft.transport,
            client: match &ft.client {
                ClientAddr::Inet(addr) => ClientAddr::Inet(normalize(*addr)),
                unix @ ClientAddr::Unix { .. } => unix.clone(),
            },
        }
    }
}

/// A v4-in-v6 spelling of one address is one source: the crate answers XOR-MAPPED-ADDRESS with
/// the unmapped form (`server.rs:345,583`), and Go's `net.IP.String()` renders it the same way.
fn normalize(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(unmap(addr.ip()), addr.port())
}

/// One source's live allocations and the peer IPs charged against them.
#[derive(Debug, Default)]
struct SourceBudget {
    /// Listener address -> live allocations on it, so a source holding allocations on two
    /// listeners releases its peers only once both are gone. Go keys the same counter by
    /// `srcAddrKey(dst)` and increments it (`turnpermission.go:53`); that key's network half is
    /// the transport, which `SourceKey` already partitions on, so the address alone splits the
    /// allocations the same way.
    allocations: HashMap<SocketAddr, usize>,
    peers: HashSet<IpAddr>,
}

pub(crate) struct PermissionBudget {
    limit: usize,
    sources: HashMap<SourceKey, SourceBudget>,
}

impl PermissionBudget {
    /// A budget of `limit` distinct peer IPs per source. Callers hold the disabled case
    /// (`limit <= 0`) as no budget at all, so nothing is accounted for it, as in
    /// (`pkg/service/turn.go:125-143`).
    pub(crate) fn new(limit: u32) -> PermissionBudget {
        PermissionBudget {
            limit: limit as usize,
            sources: HashMap::new(),
        }
    }

    /// One more live allocation for the source (pion's `OnAllocationCreated`).
    pub(crate) fn on_created(&mut self, ft: &FiveTuple) {
        let key = SourceKey::of(ft);
        let destination = normalize(ft.server);
        *self
            .sources
            .entry(key)
            .or_default()
            .allocations
            .entry(destination)
            .or_default() += 1;
    }

    /// One live allocation fewer (pion's `OnAllocationDeleted`). The peer set survives until the
    /// source holds no allocation at all.
    pub(crate) fn on_deleted(&mut self, ft: &FiveTuple) {
        let key = SourceKey::of(ft);
        let Some(source) = self.sources.get_mut(&key) else {
            return;
        };
        let destination = normalize(ft.server);
        // A replacement allocation can be charged before the allocation it replaces is
        // released; keep the reference the survivor still holds (`turnpermission.go:61-68`).
        if source.allocations.get(&destination).copied().unwrap_or(0) > 1 {
            if let Some(count) = source.allocations.get_mut(&destination) {
                *count -= 1;
            }
        } else {
            source.allocations.remove(&destination);
        }
        if source.allocations.is_empty() {
            self.sources.remove(&key);
        }
    }

    /// Admits `peer` for the source, reserving its IP on first sight. Mirrors Go's `Allow`
    /// (`turnpermission.go:75-91`): a source with no live allocation is refused, an already
    /// charged IP costs nothing new, and a fresh IP needs a free slot.
    pub(crate) fn allow(&mut self, ft: &FiveTuple, peer: IpAddr) -> bool {
        let Some(source) = self.sources.get_mut(&SourceKey::of(ft)) else {
            return false;
        };
        let peer = unmap(peer);
        if source.peers.contains(&peer) {
            return true;
        }
        if source.peers.len() >= self.limit {
            return false;
        }
        source.peers.insert(peer);
        true
    }

    /// Drops every source (shutdown, where all allocations disappear together).
    pub(crate) fn reset(&mut self) {
        self.sources.clear();
    }

    #[cfg(test)]
    fn charged(&self, ft: &FiveTuple) -> usize {
        self.sources
            .get(&SourceKey::of(ft))
            .map_or(0, |source| source.peers.len())
    }

    #[cfg(test)]
    fn sources(&self) -> usize {
        self.sources.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{UnixProxyAddress, UnixProxyTransport};
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::Arc;

    fn udp(client: &str, server: u16) -> FiveTuple {
        FiveTuple {
            client: ClientAddr::Inet(client.parse().expect("fixture client")),
            server: format!("127.0.0.1:{server}")
                .parse()
                .expect("fixture server"),
            transport: Transport::Udp,
        }
    }

    fn peer(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(203, 0, 113, last))
    }

    #[test]
    fn charges_distinct_ips_up_to_the_limit() {
        let mut b = PermissionBudget::new(2);
        let ft = udp("127.0.0.1:50000", 3478);
        b.on_created(&ft);
        assert!(b.allow(&ft, peer(1)), "first peer");
        assert!(b.allow(&ft, peer(1)), "the same IP is free");
        assert_eq!(1, b.charged(&ft));
        assert!(b.allow(&ft, peer(2)), "second distinct peer");
        assert!(
            !b.allow(&ft, peer(3)),
            "third distinct peer is over the limit"
        );
        assert_eq!(2, b.charged(&ft), "a refusal charges nothing");
    }

    #[test]
    fn a_source_without_an_allocation_is_refused() {
        let mut b = PermissionBudget::new(2);
        let ft = udp("127.0.0.1:50000", 3478);
        assert!(!b.allow(&ft, peer(1)), "no live allocation, no admission");
        assert_eq!(0, b.sources(), "and nothing is remembered");
    }

    #[test]
    fn the_last_allocation_releases_the_peers_and_the_source() {
        let mut b = PermissionBudget::new(1);
        let one = udp("127.0.0.1:50000", 3478);
        let two = udp("127.0.0.1:50000", 3479);
        b.on_created(&one);
        b.on_created(&two);
        assert!(b.allow(&one, peer(1)));
        // The first allocation closing keeps the charge, because the source is still live.
        b.on_deleted(&one);
        assert_eq!(
            1,
            b.charged(&two),
            "a sibling allocation holds the budget open"
        );
        assert!(!b.allow(&two, peer(2)), "and the slot is still taken");
        b.on_deleted(&two);
        assert_eq!(0, b.sources(), "the last allocation closed");
        b.on_created(&two);
        assert!(
            b.allow(&two, peer(2)),
            "a new source generation starts empty"
        );
    }

    #[test]
    fn a_replacement_allocation_keeps_the_charged_peers() {
        let mut b = PermissionBudget::new(1);
        let ft = udp("127.0.0.1:50000", 3478);
        b.on_created(&ft);
        assert!(b.allow(&ft, peer(1)));
        // `AllocationManager::insert` charges before it releases the predecessor it replaces,
        // so the reference count never reaches zero mid-swap.
        b.on_created(&ft);
        b.on_deleted(&ft);
        assert_eq!(1, b.charged(&ft), "the replacement inherits the budget");
        assert!(!b.allow(&ft, peer(2)));
    }

    #[test]
    fn transports_and_ports_are_separate_sources() {
        let mut b = PermissionBudget::new(1);
        let v4 = udp("127.0.0.1:50000", 3478);
        let tcp = FiveTuple {
            transport: Transport::Tcp,
            ..v4.clone()
        };
        let other_port = udp("127.0.0.1:50001", 3478);
        b.on_created(&v4);
        b.on_created(&tcp);
        b.on_created(&other_port);
        assert!(b.allow(&v4, peer(1)));
        assert!(b.allow(&tcp, peer(1)), "a tcp client is not the udp one");
        assert!(
            b.allow(&other_port, peer(1)),
            "and a new port is a new client"
        );
        assert!(!b.allow(&v4, peer(2)));
        assert_eq!(3, b.sources());
    }

    #[test]
    fn a_v4_in_v6_spelling_shares_one_budget() {
        let mut b = PermissionBudget::new(1);
        let plain = udp("127.0.0.1:50000", 3478);
        let mapped = FiveTuple {
            client: ClientAddr::Inet(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x7f00, 0x0001)),
                50000,
            )),
            ..plain.clone()
        };
        b.on_created(&plain);
        b.on_created(&mapped);
        assert!(b.allow(&plain, peer(1)));
        assert!(!b.allow(&mapped, peer(2)), "one client, one budget");
        assert_eq!(1, b.charged(&mapped));
        b.on_deleted(&plain);
        b.on_deleted(&mapped);
        assert_eq!(0, b.sources(), "and both references were counted");
    }

    #[test]
    fn unix_connections_are_their_own_sources() {
        let address = Arc::new(UnixProxyAddress {
            transport: UnixProxyTransport::Stream,
            source: Box::new([127, 0, 0, 1]),
            destination: Box::new([10, 0, 0, 1]),
        });
        let one = FiveTuple {
            client: ClientAddr::Unix {
                connection_id: 1,
                address: address.clone(),
            },
            server: "127.0.0.1:3478".parse().unwrap(),
            transport: Transport::Tcp,
        };
        let two = FiveTuple {
            client: ClientAddr::Unix {
                connection_id: 2,
                address,
            },
            ..one.clone()
        };
        let mut b = PermissionBudget::new(1);
        b.on_created(&one);
        b.on_created(&two);
        assert!(b.allow(&one, peer(1)));
        assert!(b.allow(&two, peer(1)), "a second stream is a second source");
        assert_eq!(2, b.sources());
    }

    #[test]
    fn reset_drops_everything() {
        let mut b = PermissionBudget::new(1);
        let ft = udp("127.0.0.1:50000", 3478);
        b.on_created(&ft);
        assert!(b.allow(&ft, peer(1)));
        b.reset();
        assert_eq!(0, b.sources());
        b.on_created(&ft);
        assert!(b.allow(&ft, peer(2)));
    }
}
