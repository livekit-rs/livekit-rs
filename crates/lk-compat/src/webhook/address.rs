//! The dial-time address policy behind `webhook.block_private_addresses`.
//!
//! Upstream refuses a webhook destination in the dialer, not in the URL parser: the transport
//! gets a `net.Dialer.Control` that sees the socket address it is about to connect to
//! (`webhook/notifier.go:87-93`, `resource_url_notifier.go:166-175`), so an answer that DNS
//! hands back is classified the same as an address the configuration spelled out. Installing
//! that control also drops the proxy and stops redirect following
//! (`resource_url_notifier.go:176-181`), which is why this module owns all three and why a
//! client built for a guarded notifier behaves differently from the default one.
//!
//! The classification is upstream's, including the ranges a webhook is never allowed to reach
//! that are not private in the RFC 1918 sense: the CGNAT block, the documentation and
//! benchmark ranges, and the transition addresses that embed an IPv4 one (protocol
//! `webhook/dial_guard.go:31-59`, `:157-176`).

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// The prefix of the refusal the baseline formats, so the text that reaches the node log and
/// the recorded `WebhookInfo.SendError` is the one an operator greps for
/// (`webhook/dial_guard.go:109` with `ErrBlockedAddress` at `:29`).
pub const BLOCKED_PREFIX: &str = "blocked destination address";

/// IPv4 ranges `isBlockedIP` refuses on top of the predicates below (protocol
/// `webhook/dial_guard.go:32-51`), as (network, prefix length).
const BLOCKED_V4: &[(Ipv4Addr, u8)] = &[
    (Ipv4Addr::new(100, 64, 0, 0), 10),   // RFC 6598 CGNAT
    (Ipv4Addr::new(0, 0, 0, 0), 8),       // "this network" (RFC 1122)
    (Ipv4Addr::new(240, 0, 0, 0), 4),     // reserved (RFC 1112)
    (Ipv4Addr::new(198, 18, 0, 0), 15),   // benchmarking (RFC 2544)
    (Ipv4Addr::new(192, 0, 0, 0), 24),    // IETF protocol assignments (RFC 6890)
    (Ipv4Addr::new(192, 88, 99, 0), 24),  // 6to4 relay anycast (RFC 3068)
    (Ipv4Addr::new(192, 0, 2, 0), 24),    // TEST-NET-1 (RFC 5737)
    (Ipv4Addr::new(198, 51, 100, 0), 24), // TEST-NET-2 (RFC 5737)
    (Ipv4Addr::new(203, 0, 113, 0), 24),  // TEST-NET-3 (RFC 5737)
];

/// The same for IPv6, where the ranges that embed an IPv4 address are refused as themselves:
/// a NAT64 or 6to4 address of a public host is still refused, because the embedded address is
/// only consulted against a caller's own blocked list (`dial_guard.go:104-108`).
const BLOCKED_V6: &[(Ipv6Addr, u8)] = &[
    (Ipv6Addr::new(0x0064, 0xff9b, 0, 0, 0, 0, 0, 0), 96), // NAT64 well-known (RFC 6052)
    (Ipv6Addr::new(0x0064, 0xff9b, 0x0001, 0, 0, 0, 0, 0), 48), // NAT64 local use (RFC 8215)
    (Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 0), 96),           // IPv4-compatible (RFC 4291)
    (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16),      // 6to4 (RFC 3056)
    (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23),      // IETF assignments, incl. Teredo
    (Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 0), 10),      // site-local (RFC 3879)
    (Ipv6Addr::new(0x0100, 0, 0, 0, 0, 0, 0, 0), 64),      // discard-only (RFC 6666)
    (Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0), 32), // documentation (RFC 3849)
    (Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),      // documentation (RFC 9637)
    (Ipv6Addr::new(0x5f00, 0, 0, 0, 0, 0, 0, 0), 16),      // SRv6 SIDs (RFC 9602)
];

/// Whether a dial target is in a range a webhook must never reach.
///
/// A four-in-six address is classified as its IPv4 one first, which is `netip.Addr.Unmap()`
/// ahead of the predicates (`dial_guard.go:100`).
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        other => other,
    };
    match ip {
        IpAddr::V4(v4) => {
            if v4.is_loopback()
                || v4.is_private()
                || v4.is_unspecified()
                || v4.is_multicast()
                || (v4.octets()[0] == 169 && v4.octets()[1] == 254)
                || (v4.octets()[0] == 224 && v4.octets()[1] == 0 && v4.octets()[2] == 0)
            {
                return true;
            }
            BLOCKED_V4.iter().any(|(net, bits)| in_v4(v4, *net, *bits))
        }
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            if v6.is_loopback()
                || (first & 0xfe00 == 0xfc00) // ULA fc00::/7; `Ipv6Addr` has no `is_private`
                || v6.is_unspecified()
                || v6.is_multicast()
                || (first & 0xffc0 == 0xfe80)
                || (first & 0xff0f == 0xff02)
            {
                return true;
            }
            BLOCKED_V6.iter().any(|(net, bits)| in_v6(v6, *net, *bits))
        }
    }
}

fn in_v4(ip: Ipv4Addr, net: Ipv4Addr, bits: u8) -> bool {
    let shift = 32u32.saturating_sub(u32::from(bits));
    bits == 0 || u32::from(ip) >> shift == u32::from(net) >> shift
}

fn in_v6(ip: Ipv6Addr, net: Ipv6Addr, bits: u8) -> bool {
    let shift = 128u32.saturating_sub(u32::from(bits));
    bits == 0 || u128::from(ip) >> shift == u128::from(net) >> shift
}

/// The refusal the baseline produces for one dial target: the sentinel text plus the address it
/// refused, without the port (`webhook/dial_guard.go:109`).
pub fn blocked_error(addr: SocketAddr) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("{BLOCKED_PREFIX}: {}", addr.ip()),
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Prefix(IpAddr, u8);

impl Prefix {
    fn parse(key: &str, raw: &str) -> Result<Self, String> {
        let invalid = || format!("invalid webhook {key} entry {raw:?}: invalid CIDR prefix");
        let (address, width) = raw.split_once('/').ok_or_else(invalid)?;
        let ip = address.parse::<IpAddr>().map_err(|_| invalid())?;
        let bits = width.parse::<u8>().map_err(|_| invalid())?;
        if bits.to_string() != width || bits > if ip.is_ipv4() { 32 } else { 128 } {
            return Err(invalid());
        }
        if let IpAddr::V6(v6) = ip
            && let Some(v4) = v6.to_ipv4_mapped()
        {
            let bits = bits.checked_sub(96).ok_or_else(|| format!(
                "invalid webhook {key} entry {raw:?}: an IPv4-mapped prefix needs at least 96 bits"
            ))?;
            return Ok(Self(IpAddr::V4(v4), bits));
        }
        Ok(Self(ip, bits))
    }

    fn contains(&self, ip: IpAddr) -> bool {
        match (ip, self.0) {
            (IpAddr::V4(ip), IpAddr::V4(net)) => in_v4(ip, net, self.1),
            (IpAddr::V6(ip), IpAddr::V6(net)) => in_v6(ip, net, self.1),
            _ => false,
        }
    }
}

fn embedded_ipv4(ip: IpAddr) -> Option<IpAddr> {
    let IpAddr::V6(v6) = ip else { return None };
    let bytes = v6.octets();
    let offset =
        if bytes[..12] == [0; 12] || bytes[..12] == [0, 100, 255, 155, 0, 0, 0, 0, 0, 0, 0, 0] {
            12
        } else if bytes[..2] == [0x20, 0x02] {
            2
        } else {
            return None;
        };
    Some(IpAddr::V4(Ipv4Addr::new(
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    )))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DialGuard {
    private: bool,
    blocked: Option<Arc<[Prefix]>>,
    allowed: Option<Arc<[Prefix]>>,
}

impl DialGuard {
    pub(crate) const OFF: Self = Self::new(false);

    pub(crate) const fn new(private: bool) -> Self {
        Self {
            private,
            blocked: None,
            allowed: None,
        }
    }

    pub(crate) fn configured(
        private: bool,
        blocked: &[String],
        allowed: &[String],
    ) -> Result<Self, String> {
        // DefaultNotifier installs no dial control for an allow list alone.
        if !private && blocked.is_empty() {
            return Ok(Self::OFF);
        }
        let parse = |key: &str, entries: &[String]| {
            entries
                .iter()
                .map(|s| Prefix::parse(key, s))
                .collect::<Result<Arc<[_]>, _>>()
        };
        Ok(Self {
            private,
            blocked: Some(parse("blocked_cidrs", blocked)?),
            allowed: Some(parse("allowed_cidrs", allowed)?),
        })
    }

    pub(crate) fn is_active(&self) -> bool {
        self.private || self.blocked.is_some()
    }

    fn check(&self, addr: SocketAddr) -> Result<(), io::Error> {
        if !self.is_active() {
            return Ok(());
        }
        let ip = addr.ip().to_canonical();
        if self
            .allowed
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|net| net.contains(ip))
        {
            return Ok(());
        }
        // Only denials extend to IPv4 embedded in transition addresses.
        let blocked = |ip| {
            self.blocked
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|net| net.contains(ip))
        };
        if matches!(addr, SocketAddr::V6(v6) if v6.scope_id() != 0)
            || (self.private && is_blocked_ip(ip))
            || blocked(ip)
            || embedded_ipv4(ip).is_some_and(blocked)
        {
            return Err(blocked_error(addr));
        }
        Ok(())
    }

    /// The connector policy for the HTTPS-and-plain client the notifier delivers with.
    pub(crate) fn dial_check(&self) -> Option<rtc_tls::http::DialCheck> {
        if !self.is_active() {
            return None;
        }
        let guard = self.clone();
        Some(Arc::new(move |addr: SocketAddr| guard.check(addr)))
    }

    /// Refuse an address literal before a request is built.
    ///
    /// A literal is never handed to a resolver, so on the `reqwest` leg this is where the rule
    /// has to be applied; the connector-side guard in `rtc_tls` carries the same check for the
    /// leg the notifier actually delivers on.
    pub(crate) fn refuse_literal(&self, raw: &str) -> Option<String> {
        if !self.is_active() {
            return None;
        }
        let parsed = reqwest::Url::parse(raw).ok()?;
        // `host_str` reports an IPv6 literal with its brackets, and has already normalized every
        // IPv4 spelling the WHATWG parser accepts into dotted form.
        let host = parsed.host_str()?.trim_matches(|c| c == '[' || c == ']');
        let ip = host.parse::<IpAddr>().ok()?;
        let port = parsed.port_or_known_default().unwrap_or(80);
        match self.check(SocketAddr::new(ip, port)) {
            Ok(()) => None,
            Err(error) => Some(error.to_string()),
        }
    }
}

/// `reqwest`'s resolver with the policy applied to its answers, for the plain-HTTP client.
///
/// Resolution is `getaddrinfo` on a blocking thread, which is what hyper-util's own
/// `GaiResolver` does (`client/legacy/connect/dns.rs`), so the answer set is the one the client
/// would have dialed. Answers the policy refuses are dropped and the rest are dialled in order,
/// which is the baseline's behaviour when a name has both a refused and a permitted address
/// (`net.Dialer` walks them serially and only reports the refusal if none can be reached).
pub(crate) struct GuardedResolver(pub(crate) DialGuard);

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let guard = self.0.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let resolved = tokio::task::spawn_blocking(move || {
                (host.as_str(), 0u16)
                    .to_socket_addrs()
                    .map(|iter| iter.collect::<Vec<SocketAddr>>())
            })
            .await
            .map_err(|e| io::Error::other(e.to_string()))?
            .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> { Box::new(error) })?;
            let mut allowed: Vec<SocketAddr> = Vec::with_capacity(resolved.len());
            let mut refused: Option<io::Error> = None;
            for addr in resolved {
                if let Err(error) = guard.check(addr) {
                    refused.get_or_insert(error);
                } else {
                    allowed.push(addr);
                }
            }
            if allowed.is_empty() {
                let error = refused.unwrap_or_else(|| io::Error::other("no addresses resolved"));
                return Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn ip(text: &str) -> IpAddr {
        text.parse().expect(text)
    }

    /// One address per range `isBlockedIP` refuses (`webhook/dial_guard.go:32-59`), plus the
    /// addresses the Go predicates catch on their own.
    #[test]
    fn every_refused_range_is_refused() {
        let refused = [
            // predicates
            "127.0.0.1",
            "127.255.255.255",
            "10.1.2.3",
            "172.16.5.6",
            "192.168.7.8",
            "0.0.0.0",
            "169.254.169.254",
            "224.0.0.1",
            "239.255.255.255",
            "::1",
            "::ffff:127.0.0.1",
            "::",
            "::ffff:0.0.0.0",
            "fc00::1",
            "fd12:3456::7890",
            "fe80::1",
            "febf::1",
            "ff00::1",
            "ff02::1",
            "ff12::1",
            // `blockedNets`
            "100.64.0.0",
            "100.127.255.255",
            "0.255.255.255",
            "240.0.0.1",
            "255.255.255.255",
            "198.18.0.1",
            "198.19.255.255",
            "192.0.0.1",
            "192.88.99.1",
            "192.0.2.1",
            "198.51.100.1",
            "203.0.113.1",
            "64:ff9b::1.2.3.4",
            "64:ff9b:1::5",
            "::1.2.3.4",
            "2002:7f00:1::",
            "2001::1",
            "2001:1ff::1",
            "fec0::1",
            "100::1",
            "2001:db8::1",
            "3fff::1",
            "5f00::1",
        ];
        for text in refused {
            assert!(is_blocked_ip(ip(text)), "{text} must be refused");
        }
    }

    /// The addresses just outside each rule, which is where an over-wide range would show up.
    /// `::1.2.3.4` and `::ffff:1.2.3.4` fall on opposite sides: `netip.Addr.Unmap` only folds the
    /// IPv4-mapped form, so the IPv4-compatible one stays a v6 address and `::/96` refuses it
    /// while the mapped form is judged as the public `1.2.3.4` it wraps.
    #[test]
    fn a_permitted_address_stays_permitted() {
        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "100.128.0.1",
            "169.252.255.255",
            "169.255.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "192.0.1.1",
            "192.88.98.255",
            "192.89.0.0",
            "192.167.255.255",
            "192.169.0.1",
            "198.17.255.255",
            "198.20.0.0",
            "203.0.112.255",
            "203.0.114.1",
            "223.255.255.255",
            "::ffff:1.2.3.4",
            "fe7f::1",
            "fbff::ffff:ffff",
            "2001:200::1",
            "2001:4860::1",
            "2606:4700:4700::1111",
            "3ffe:ffff::1",
            "64:ff9c::1",
        ];
        for text in allowed {
            assert!(!is_blocked_ip(ip(text)), "{text} must be permitted");
        }
    }

    /// The sentinel text plus the refused address, with no port: the string the node log shows and
    /// the `WebhookInfo.SendError` records upstream (`webhook/dial_guard.go:109`).
    #[test]
    fn a_refusal_names_the_address_alone() {
        let error = blocked_error("127.0.0.1:18080".parse().unwrap());
        assert_eq!(error.to_string(), format!("{BLOCKED_PREFIX}: 127.0.0.1"));
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            blocked_error("[fe80::1]:443".parse().unwrap()).to_string(),
            format!("{BLOCKED_PREFIX}: fe80::1")
        );
    }

    #[test]
    fn cidr_exceptions_match_the_dial_target_and_only_blocks_extend_to_embedded_v4() {
        let guard = DialGuard::configured(
            false,
            &["::ffff:192.0.2.0/120".into(), "2001:db8::/32".into()],
            &["192.0.2.1/32".into()],
        )
        .unwrap();
        for addr in [
            "192.0.2.2:80",
            "[::ffff:192.0.2.2]:80",
            "[2001:db8::1]:80",
            "[64:ff9b::c000:201]:80",
            "[2002:c000:201::]:80",
            "[::c000:201]:80",
        ] {
            assert!(guard.check(addr.parse().unwrap()).is_err(), "{addr}");
        }
        for addr in ["192.0.2.1:80", "[::ffff:192.0.2.1]:80", "127.0.0.1:80"] {
            guard.check(addr.parse().unwrap()).unwrap();
        }
        let all = DialGuard::configured(false, &["0.0.0.0/0".into(), "::/0".into()], &[]).unwrap();
        assert!(all.check("127.0.0.1:80".parse().unwrap()).is_err());
        assert!(all.check("[::1]:80".parse().unwrap()).is_err());
        assert!(DialGuard::configured(false, &["::ffff:192.0.2.1/95".into()], &[]).is_err());
        assert!(DialGuard::configured(true, &[], &["bad".into()]).is_err());
        assert_eq!(
            DialGuard::configured(false, &[], &["bad".into()]).unwrap(),
            DialGuard::OFF
        );
    }

    /// With the leaf unset the guard hands out no connector policy and refuses no literal, so the
    /// notifier builds and uses the clients it had before the leaf existed (`webhook/notifier.go:88`
    /// only builds a dial control for a configured guard).
    #[test]
    fn an_unset_guard_is_inert() {
        assert!(!DialGuard::OFF.is_active());
        assert!(DialGuard::new(false).dial_check().is_none());
        assert!(
            DialGuard::new(false)
                .refuse_literal("http://127.0.0.1:18080/hook")
                .is_none()
        );
        let check = DialGuard::new(true).dial_check().expect("a policy");
        assert!(check("127.0.0.1:18080".parse().unwrap()).is_err());
        assert!(check("8.8.8.8:443".parse().unwrap()).is_ok());
    }

    /// Each literal spelling of a refused destination reaches the rule before a request is built,
    /// which is the only place a literal can be caught. A hostname is left to the resolver, and a
    /// destination that is not a literal at all is not the guard's business here.
    #[test]
    fn a_literal_destination_is_refused_when_the_guard_is_on() {
        let guard = DialGuard::new(true);
        for (url, refused) in [
            ("http://127.0.0.1:18080/hook", "127.0.0.1"),
            ("http://2130706433:18080/hook", "127.0.0.1"),
            ("http://[::1]:18080/hook", "::1"),
            (
                "https://169.254.169.254/latest/meta-data",
                "169.254.169.254",
            ),
        ] {
            let reason = guard
                .refuse_literal(url)
                .expect("{url} must be refused before it is dialed");
            assert_eq!(reason, format!("{BLOCKED_PREFIX}: {refused}"));
        }
        // A four-in-six literal is refused as the loopback address it wraps, and the text carries
        // the spelling the destination had, as `ap.Addr()` does upstream (`dial_guard.go:109`).
        let mapped = guard
            .refuse_literal("http://[0:0:0:0:0:ffff:7f00:1]/hook")
            .expect("a mapped loopback literal must be refused");
        assert!(mapped.starts_with(BLOCKED_PREFIX), "got {mapped}");
        for permitted in [
            "https://8.8.8.8/hook",
            "https://example.com/hook",
            "http://localhost:18080/hook",
            "https://[2001:4860::1]/hook",
            "not a url",
        ] {
            assert!(
                guard.refuse_literal(permitted).is_none(),
                "{permitted} must reach the transport"
            );
        }
    }

    /// A destination that resolves only to refused answers never gets a socket: the resolver fails
    /// with the refusal, which is what a `localhost` webhook costs the guarded notifier upstream.
    #[tokio::test]
    async fn a_name_with_only_refused_answers_is_not_dialled() {
        let name = Name::from_str("localhost").expect("a resolvable name");
        let error = GuardedResolver(DialGuard::new(true))
            .resolve(name)
            .await
            .err()
            .expect("loopback answers must not be handed to the connector");
        assert!(error.to_string().contains(BLOCKED_PREFIX), "got {error}");
    }
}
