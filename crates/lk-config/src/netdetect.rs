//! Node-IP discovery (`MTU/pkg/rtcconfig/ip.go`): local primary address, or the
//! public address via a STUN binding request when `rtc.use_external_ip` is set.
//!
//! Local discovery enumerates interfaces in system order exactly like upstream
//! `GetLocalIPAddresses(false, true, nil, nil)` and prefers the first IPv4.
//!
//! One external-IP lookup opens one socket, queries every resolved address of
//! every server concurrently inside a single STUN window, and prefers the IPv4
//! answer unless the family is pinned. External-IP validation is skipped when no
//! local address is given (`ip.go:241`); with one, the answer must also echo back
//! to the lookup socket.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

/// Default STUN servers (`rtcconfig/config.go:38-42`).
pub const DEFAULT_STUN_SERVERS: [&str; 3] = [
    "global.stun.twilio.com:3478",
    "stun.l.google.com:19302",
    "stun1.l.google.com:19302",
];

const STUN_PING_TIMEOUT: Duration = Duration::from_secs(5);
// First retransmit wait of `query`; the interval doubles, uncapped, until the
// shared STUN window ends (`ip.go:297`).
const STUN_INITIAL_RTO: Duration = Duration::from_millis(500);
// How often the lookup's own threads re-check the windows, so the end of a pass
// is noticed without the tail a coarse poll would add.
const STUN_POLL: Duration = Duration::from_millis(5);
const ATTEMPTS: i64 = 3;
const RETRY_SLEEP: Duration = Duration::from_millis(500);
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(5);

/// Boot budget of `rtc.use_external_ip`, set by the four `rtc.external_ip_*` leaves.
/// Every field falls back to the `rtcconfig` package default when unset or
/// non-positive (`ip.go:51-70`, `ip.go:109-116`), and one lookup may span the
/// validation window as well (`lookupTimeout`, `ip.go:83-90`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExternalIpTiming {
    pub retries: i64,
    pub retry_interval: Duration,
    pub stun_timeout: Duration,
    pub validation_timeout: Duration,
}

impl ExternalIpTiming {
    pub const DEFAULT: Self = Self {
        retries: ATTEMPTS,
        retry_interval: RETRY_SLEEP,
        stun_timeout: STUN_PING_TIMEOUT,
        validation_timeout: VALIDATION_TIMEOUT,
    };

    pub fn new(
        retries: i64,
        retry_interval: Duration,
        stun_timeout: Duration,
        validation_timeout: Duration,
    ) -> Self {
        Self {
            retries: if retries > 0 { retries } else { ATTEMPTS },
            retry_interval: if retry_interval.is_zero() {
                RETRY_SLEEP
            } else {
                retry_interval
            },
            stun_timeout: if stun_timeout.is_zero() {
                STUN_PING_TIMEOUT
            } else {
                stun_timeout
            },
            validation_timeout: if validation_timeout.is_zero() {
                VALIDATION_TIMEOUT
            } else {
                validation_timeout
            },
        }
    }

    /// Schema side of the leaves (`config.RTCConfig`), before normalization.
    pub fn from_official(rtc: &crate::official::RtcConfig) -> Self {
        Self::new(
            rtc.external_ip_retries,
            rtc.external_ip_retry_interval.to_std(),
            rtc.external_ip_stun_timeout.to_std(),
            rtc.external_ip_validation_timeout.to_std(),
        )
    }

    /// Runtime side of the leaves, used by the interface-bound NAT1To1 pass.
    pub fn from_rtc(rtc: &rtc_core::config::RtcConfig) -> Self {
        Self::new(
            rtc.external_ip_retries,
            rtc.external_ip_retry_interval,
            rtc.external_ip_stun_timeout,
            rtc.external_ip_validation_timeout,
        )
    }

    pub fn lookup_timeout(&self, validate: bool) -> Duration {
        if validate {
            self.stun_timeout + self.validation_timeout
        } else {
            self.stun_timeout
        }
    }
}

/// Network access used by the loader; replaceable in tests.
pub trait NetProbe {
    /// Local addresses in upstream `GetLocalIPAddresses` order (non-loopback
    /// first; loopback only if nothing else).
    fn local_addresses(&self) -> Vec<IpAddr>;
    /// One `GetExternalIP` pass over `servers` (first success wins).
    fn external_ip(&self, servers: &[String], ipv4_only: bool) -> Result<IpAddr, String>;
    /// The same pass under a configured boot budget. The default ignores the
    /// timing so stubs keep answering through the untimed entry point.
    fn external_ip_timed(
        &self,
        servers: &[String],
        ipv4_only: bool,
        _timing: &ExternalIpTiming,
    ) -> Result<IpAddr, String> {
        self.external_ip(servers, ipv4_only)
    }
    /// SPEC-0074 C22: `getExternalIP` bound to one specific source address
    /// (`webrtc_config.go:330` per-interface STUN in `getNAT1to1IPsForConf`).
    /// The default rejects, so probes that never advertise an external IP need
    /// not implement it; only the discovery path that has network access does.
    fn external_ip_from(
        &self,
        _local: IpAddr,
        _port: u16,
        _servers: &[String],
        _validate: bool,
    ) -> Result<IpAddr, String> {
        Err("source-bound STUN is not supported by this probe".to_string())
    }
    /// Real per-interface discovery shares the fixed Go cancellation budget.
    fn external_ip_from_context(
        &self,
        local: IpAddr,
        port: u16,
        servers: &[String],
        validate: bool,
        _context: &ProbeContext,
    ) -> Result<IpAddr, String> {
        self.external_ip_from(local, port, servers, validate)
    }
    /// The per-interface pass under the configured STUN and validation windows
    /// (`webrtc_config.go:304-307`). The default keeps the fixed budget.
    fn external_ip_from_timed(
        &self,
        local: IpAddr,
        port: u16,
        servers: &[String],
        validate: bool,
        context: &ProbeContext,
        _timing: &ExternalIpTiming,
    ) -> Result<IpAddr, String> {
        self.external_ip_from_context(local, port, servers, validate, context)
    }
    fn sleep(&self, d: Duration);
}

/// Shared cancellation/deadline of one NAT mapping discovery pass. The first
/// successful mapping shortens the original five-second window to one second,
/// exactly as getNAT1to1IPsForConf; socket polls also observe cancellation.
#[derive(Clone)]
pub struct ProbeContext {
    deadline: std::sync::Arc<std::sync::Mutex<Instant>>,
    canceled: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
impl ProbeContext {
    pub(crate) fn new(timeout: Duration) -> Self {
        Self {
            deadline: std::sync::Arc::new(std::sync::Mutex::new(Instant::now() + timeout)),
            canceled: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
    pub(crate) fn settle_after(&self, timeout: Duration) {
        let mut deadline = self.deadline.lock().unwrap_or_else(|e| e.into_inner());
        *deadline = Instant::now() + timeout;
    }
    pub(crate) fn cancel(&self) {
        self.canceled
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn remaining(&self, individual: Instant) -> Option<Duration> {
        if self.canceled.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        let deadline = (*self.deadline.lock().unwrap_or_else(|e| e.into_inner())).min(individual);
        deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
    }
    pub(crate) fn deadline(&self) -> Instant {
        *self.deadline.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Real network implementation.
pub struct SystemProbe;

/// Go `IP.IsLinkLocalMulticast`: 224.0.0.0/24 and ff02::/16.
fn is_link_local_multicast(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.octets()[..3] == [224, 0, 0],
        IpAddr::V6(v6) => v6.segments()[0] & 0xff0f == 0xff02,
    }
}

fn is_link_local(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80,
    }
}

impl NetProbe for SystemProbe {
    /// mediatransportutil `GetLocalIPAddresses(false, true, nil, nil)`
    /// (rtcconfig/ip.go): every interface in system order (administrative
    /// state is not checked), IPv4 and IPv6, link-local unicast/multicast
    /// skipped; non-loopback addresses win, loopback only as the fallback.
    fn local_addresses(&self) -> Vec<IpAddr> {
        let Ok(interfaces) = getifs::interfaces() else {
            return Vec::new();
        };
        let mut addresses = Vec::new();
        let mut loopbacks = Vec::new();
        for interface in interfaces {
            let Ok(addrs) = interface.addrs() else {
                continue;
            };
            for addr in addrs {
                let ip = match addr.addr() {
                    IpAddr::V6(v6) => v6
                        .to_ipv4_mapped()
                        .map(IpAddr::V4)
                        .unwrap_or(IpAddr::V6(v6)),
                    ip => ip,
                };
                if is_link_local(&ip) || is_link_local_multicast(&ip) {
                    continue;
                }
                if ip.is_loopback() {
                    loopbacks.push(ip);
                } else {
                    addresses.push(ip);
                }
            }
        }
        if addresses.is_empty() {
            loopbacks
        } else {
            addresses
        }
    }

    fn external_ip(&self, servers: &[String], ipv4_only: bool) -> Result<IpAddr, String> {
        self.external_ip_timed(servers, ipv4_only, &ExternalIpTiming::DEFAULT)
    }

    fn external_ip_timed(
        &self,
        servers: &[String],
        ipv4_only: bool,
        timing: &ExternalIpTiming,
    ) -> Result<IpAddr, String> {
        if servers.is_empty() {
            return Err("STUN servers are required but not defined".to_string());
        }
        // `GetExternalIP`/`GetExternalIPv4` with a nil local address
        // (`ip.go:124`): no validation, so exactly one STUN window per try.
        let network = if ipv4_only {
            StunNetwork::V4
        } else {
            StunNetwork::Any
        };
        find_external_ip(
            servers,
            None,
            network,
            false,
            timing,
            &ProbeContext::new(timing.stun_timeout),
        )
    }

    fn sleep(&self, d: Duration) {
        std::thread::sleep(d);
    }

    /// Per-interface STUN with optional public-IP hairpin validation.
    fn external_ip_from(
        &self,
        local: IpAddr,
        port: u16,
        servers: &[String],
        validate: bool,
    ) -> Result<IpAddr, String> {
        self.external_ip_from_context(
            local,
            port,
            servers,
            validate,
            &ProbeContext::new(STUN_PING_TIMEOUT.saturating_mul((servers.len().max(1) * 2) as u32)),
        )
    }
    fn external_ip_from_context(
        &self,
        local: IpAddr,
        port: u16,
        servers: &[String],
        validate: bool,
        context: &ProbeContext,
    ) -> Result<IpAddr, String> {
        self.external_ip_from_timed(
            local,
            port,
            servers,
            validate,
            context,
            &ExternalIpTiming::DEFAULT,
        )
    }
    fn external_ip_from_timed(
        &self,
        local: IpAddr,
        port: u16,
        servers: &[String],
        validate: bool,
        context: &ProbeContext,
        timing: &ExternalIpTiming,
    ) -> Result<IpAddr, String> {
        if servers.is_empty() {
            return Err("STUN servers are required but not defined".into());
        }
        // The source address pins the family, as `ipNetwork` does once a local
        // address is given (`ip.go:249-255`).
        let network = if local.is_ipv4() {
            StunNetwork::V4
        } else {
            StunNetwork::V6
        };
        find_external_ip(
            servers,
            Some(SocketAddr::new(local, port)),
            network,
            validate,
            timing,
            context,
        )
    }
}

/// `determineIP` (`ip.go:35-77`). Returns the address text (`net.IP.String()`).
pub(crate) fn determine_ip(
    probe: &dyn NetProbe,
    use_external_ip: bool,
    require_ipv4: bool,
    stun_servers: &[String],
    timing: &ExternalIpTiming,
) -> Result<String, String> {
    if use_external_ip {
        let servers: Vec<String> = if stun_servers.is_empty() {
            DEFAULT_STUN_SERVERS.iter().map(|s| s.to_string()).collect()
        } else {
            stun_servers.to_vec()
        };
        let mut err = String::new();
        // Upstream sleeps `retry_interval` after the final failure too
        // (`ip.go:122-130`), so the failing budget is `tries * (window + interval)`.
        for _ in 0..timing.retries {
            match probe.external_ip_timed(&servers, require_ipv4, timing) {
                Ok(ip) => return Ok(ip.to_string()),
                Err(e) => {
                    err = e;
                    probe.sleep(timing.retry_interval);
                }
            }
        }
        return Err(format!("could not resolve external IP: {err}"));
    }

    let addresses = probe.local_addresses();
    if let Some(v4) = addresses.iter().find(|a| a.is_ipv4()) {
        return Ok(v4.to_string());
    }
    if require_ipv4 {
        return Err("no IPv4 address available".to_string());
    }
    match addresses.first() {
        Some(a) => Ok(a.to_string()),
        None => Err("could not find local IP address".to_string()),
    }
}

// ---------------------------------------------------------------------------
// Minimal STUN (RFC 5389) binding client
// ---------------------------------------------------------------------------

const MAGIC_COOKIE: u32 = 0x2112_A442;
const BINDING_REQUEST: u16 = 0x0001;
const BINDING_SUCCESS: u16 = 0x0101;
const BINDING_ERROR: u16 = 0x0111;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;

fn build_binding_request(tid: &[u8; 12]) -> [u8; 20] {
    let mut m = [0u8; 20];
    m[0..2].copy_from_slice(&BINDING_REQUEST.to_be_bytes());
    // length 0
    m[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
    m[8..20].copy_from_slice(tid);
    m
}

/// One decoded datagram: its transaction id and the mapped address it carries,
/// or why the binding failed. `None` is a frame to ignore, as a decode error is
/// in `findExternalIP` (`ip.go:382-388`).
fn parse_binding(buf: &[u8]) -> Option<([u8; 12], Result<IpAddr, String>)> {
    if buf.len() < 20 {
        return None;
    }
    let msg_type = u16::from_be_bytes([buf[0], buf[1]]);
    let msg_len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
    let cookie = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if cookie != MAGIC_COOKIE {
        return None;
    }
    let mut tid = [0u8; 12];
    tid.copy_from_slice(&buf[8..20]);
    let mut attributes = buf.get(20..20 + msg_len)?;
    // Pion decodes the entire frame before delivering it to the transaction.
    let mut mapped = None;
    while !attributes.is_empty() {
        let [type_hi, type_lo, len_hi, len_lo, rest @ ..] = attributes else {
            return None;
        };
        let attr_type = u16::from_be_bytes([*type_hi, *type_lo]);
        let len = usize::from(u16::from_be_bytes([*len_hi, *len_lo]));
        let (padded, remaining) = rest.split_at_checked(len.div_ceil(4) * 4)?;
        if attr_type == ATTR_XOR_MAPPED_ADDRESS && len >= 8 && mapped.is_none() {
            mapped = Some(&padded[..len]);
        }
        attributes = remaining;
    }
    if msg_type == BINDING_ERROR {
        return Some((tid, Err("STUN binding error response".to_string())));
    }
    if msg_type != BINDING_SUCCESS {
        return None;
    }
    let Some(v) = mapped else {
        return Some((tid, Err("attribute not found".to_string())));
    };
    let cookie_b = MAGIC_COOKIE.to_be_bytes();
    let mapped = match v[1] {
        0x01 => {
            let mut ip = [0u8; 4];
            for i in 0..4 {
                ip[i] = v[4 + i] ^ cookie_b[i];
            }
            Ok(IpAddr::from(ip))
        }
        0x02 if v.len() >= 20 => {
            let mut key = [0u8; 16];
            key[..4].copy_from_slice(&cookie_b);
            key[4..].copy_from_slice(&tid);
            let mut ip = [0u8; 16];
            for i in 0..16 {
                ip[i] = v[4 + i] ^ key[i];
            }
            Ok(IpAddr::from(ip))
        }
        _ => Err("invalid XOR-MAPPED-ADDRESS family".to_string()),
    };
    Some((tid, mapped))
}

#[derive(Clone, Copy)]
enum StunNetwork {
    Any,
    V4,
    V6,
}

impl StunNetwork {
    fn name(self) -> &'static str {
        match self {
            Self::Any => "udp",
            Self::V4 => "udp4",
            Self::V6 => "udp6",
        }
    }

    fn accepts(self, address: SocketAddr) -> bool {
        match self {
            Self::Any => true,
            Self::V4 => address.is_ipv4(),
            Self::V6 => address.is_ipv6(),
        }
    }
}

/// `resolveSTUNServer` (`ip.go:432-453`): the first IPv4 and the first IPv6
/// address the server has, each family only when the lookup allows it.
fn resolve_addresses(server: &str, network: StunNetwork) -> Result<Vec<SocketAddr>, String> {
    let name = network.name();
    let addresses: Vec<SocketAddr> = server
        .to_socket_addrs()
        .map_err(|error| format!("dial {name}: lookup {server}: {error}"))?
        .map(unmap)
        .filter(|address| network.accepts(*address))
        .collect();
    let mut selected = Vec::new();
    for ipv4 in [true, false] {
        if let Some(found) = addresses.iter().find(|address| address.is_ipv4() == ipv4) {
            selected.push(*found);
        }
    }
    if selected.is_empty() {
        return Err(if let Ok(literal) = server.parse::<SocketAddr>() {
            format!(
                "dial {name}: address {}: no suitable address found",
                literal.ip()
            )
        } else {
            format!("dial {name}: lookup {server}: no suitable address found")
        });
    }
    Ok(selected)
}

/// Go compares resolved addresses with `Unmap` applied, so a v4-mapped answer is
/// an IPv4 server.
fn unmap(address: SocketAddr) -> SocketAddr {
    match address {
        SocketAddr::V6(v6) => v6
            .ip()
            .to_ipv4_mapped()
            .map(|ip| SocketAddr::new(ip.into(), v6.port()))
            .unwrap_or(address),
        address => address,
    }
}

/// What one request is still waiting for.
enum Wait {
    Answered,
    /// The request's window, the shared pass or cancellation ended.
    Ended,
    /// Retransmit point reached.
    Retry,
}

/// A transaction still waiting for its answer: the server it went to, and the
/// channel the read loop wakes it on (`ip.go:269` `pending`).
type Pending = HashMap<[u8; 12], (String, Sender<()>)>;

/// One binding transaction: where it goes, and what is sent there.
struct Request {
    server: String,
    address: SocketAddr,
    tid: [u8; 12],
    packet: [u8; 20],
}

/// Everything one `findExternalIP` pass shares: the single unconnected socket
/// every request goes out on and every answer, validation echo included, comes
/// back on, the transactions still waiting, and the windows of the pass.
struct Lookup {
    socket: UdpSocket,
    pending: Mutex<Pending>,
    errors: Mutex<Vec<String>>,
    finished: AtomicBool,
    outstanding: AtomicUsize,
    network: StunNetwork,
    validate: bool,
    timing: ExternalIpTiming,
    context: ProbeContext,
    /// `ctx1`: a late answer still gets its whole validation window.
    outer_end: Instant,
    /// `stunCtx`: how long a binding request may keep retransmitting.
    stun_end: Instant,
    /// The port every validation probe has to come back to.
    port: u16,
}

impl Lookup {
    fn done(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    /// Registers a unit of work, the `wg.Add(1)` the read loop waits on to know
    /// that nothing can answer anymore (`ip.go:346-349`).
    fn begin(&self) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
    }

    fn end(&self) {
        self.outstanding.fetch_sub(1, Ordering::AcqRel);
    }

    fn errors(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.errors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn requests(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// `addErr` (`ip.go:270-274`). Tier 3 keeps the last failure instead of Go's
    /// joined text.
    fn record(&self, error: String) {
        self.errors().push(error);
    }

    fn last_error(&self) -> Option<String> {
        self.errors().last().cloned()
    }

    /// Resolve a server inside the shared window, then query every family it has
    /// an address for at the same time (`ip.go:330-344`).
    fn resolve_and_query<'scope, 'env: 'scope>(
        &'scope self,
        server: &'scope str,
        scope: &'scope std::thread::Scope<'scope, 'env>,
    ) {
        let addresses = match resolve_addresses(server, self.network) {
            Ok(addresses) => addresses,
            Err(error) => {
                self.record(error);
                return;
            }
        };
        for address in addresses {
            let mut tid = [0u8; 12];
            if let Err(error) = getrandom::fill(&mut tid) {
                self.record(format!("stun transaction id: {error}"));
                continue;
            }
            let request = Request {
                server: server.to_string(),
                address,
                tid,
                packet: build_binding_request(&tid),
            };
            let (sender, answered) = channel();
            self.requests()
                .insert(tid, (request.server.clone(), sender));
            self.begin();
            scope.spawn(move || {
                self.query(request, answered);
                self.end();
            });
        }
    }

    /// `query` (`ip.go:279-310`): send, wait one RTO, resend with the RTO
    /// doubling without a cap, until an answer or the end of the request's life.
    fn query(&self, request: Request, answered: Receiver<()>) {
        let Request {
            server,
            address,
            tid,
            packet,
        } = request;
        let mut rto = STUN_INITIAL_RTO;
        loop {
            if let Err(error) = self.socket.send_to(&packet, address) {
                self.record(format!("{server}: write udp {address}: {error}"));
                break;
            }
            match self.wait_for_answer(&answered, Instant::now() + rto) {
                Wait::Retry => rto *= 2,
                Wait::Answered | Wait::Ended => break,
            }
        }
        // A query removes its entry before its count drops, so a pending entry
        // always means the request is still running (`ip.go:290-295`).
        self.requests().remove(&tid);
    }

    /// Waits for the read loop to answer this transaction, for the retransmit
    /// point, or for the end of the request's life.
    fn wait_for_answer(&self, answered: &Receiver<()>, resend_at: Instant) -> Wait {
        loop {
            let now = Instant::now();
            if self.done()
                || now >= self.stun_end
                || self.context.remaining(self.stun_end).is_none()
            {
                return Wait::Ended;
            }
            if now >= resend_at {
                return Wait::Retry;
            }
            let step = STUN_POLL.min(resend_at.duration_since(now));
            match answered.recv_timeout(step) {
                Ok(()) => return Wait::Answered,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                // The read loop took the answer, or the pass is over.
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Wait::Ended,
            }
        }
    }

    /// The read side of `findExternalIP` (`ip.go:351-429`): the first usable
    /// answer wins, and with a source address only one whose probe packet came
    /// back does. Otherwise the pass ends once every request and probe is over.
    fn read<'scope, 'env: 'scope>(
        &'scope self,
        scope: &'scope std::thread::Scope<'scope, 'env>,
    ) -> Result<IpAddr, String> {
        let mut probed: HashSet<IpAddr> = HashSet::new();
        let mut fallback: Option<IpAddr> = None;
        let mut read_error = String::new();
        let mut buf = [0u8; 1500];
        while let Some(remaining) = self.context.remaining(self.outer_end) {
            if self
                .socket
                .set_read_timeout(Some(remaining.min(STUN_POLL)))
                .is_err()
            {
                break;
            }
            match self.socket.recv_from(&mut buf) {
                Ok((size, _)) => {
                    let packet = &buf[..size];
                    if let Some(external) = parse_probe(packet) {
                        if probed.contains(&external) {
                            return Ok(external);
                        }
                        continue;
                    }
                    let Some((tid, reply)) = parse_binding(packet) else {
                        continue;
                    };
                    let Some((server, sender)) = self.requests().remove(&tid) else {
                        continue;
                    };
                    // The probe is registered under the lock that guards the
                    // pending requests, before the request is woken, so its
                    // count is never missing from the wait (`ip.go:390-401`).
                    let validated = match &reply {
                        Ok(external) if self.validate => Some(*external),
                        _ => None,
                    };
                    let _ = sender.send(());
                    if let Some(external) = validated.filter(|external| probed.insert(*external)) {
                        self.begin();
                        scope.spawn(move || {
                            self.probe(external);
                            self.end();
                        });
                    }
                    let external = match reply {
                        Ok(external) => external,
                        Err(error) => {
                            self.record(format!("{server}: {error}"));
                            continue;
                        }
                    };
                    if self.validate {
                        continue;
                    }
                    // An IPv4 answer is preferred only while the family is
                    // unpinned; an IPv6 one is kept in case nothing else arrives
                    // (`ip.go:422`).
                    if matches!(self.network, StunNetwork::Any) && external.is_ipv6() {
                        if fallback.is_none() {
                            fallback = Some(external);
                        }
                        continue;
                    }
                    return Ok(external);
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.outstanding.load(Ordering::Acquire) == 0 {
                        break;
                    }
                }
                Err(error) => {
                    read_error = format!("read udp: {error}");
                    break;
                }
            }
        }
        if let Some(external) = fallback {
            return Ok(external);
        }
        // Go's switch on why the read stopped, in the same order (`ip.go:363-371`).
        if Instant::now() >= self.outer_end || self.context.remaining(self.outer_end).is_none() {
            return Err("context deadline exceeded".to_string());
        }
        if !read_error.is_empty() {
            return Err(read_error);
        }
        Err(self
            .last_error()
            .unwrap_or_else(|| "no STUN server answered".to_string()))
    }

    /// `probe` and `sendProbe` (`ip.go:311-329,478-489`): the packet leaves from
    /// a separate dialled socket and only counts when the lookup socket receives
    /// it back, which is what shows the address routes to this node.
    fn probe(&self, external: IpAddr) {
        let destination = SocketAddr::new(external, self.port);
        let wildcard = if external.is_ipv4() {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        } else {
            IpAddr::V6(Ipv6Addr::UNSPECIFIED)
        };
        let now = Instant::now();
        let ends_at = now
            + self
                .timing
                .validation_timeout
                .min(self.outer_end.duration_since(now));
        let sent = UdpSocket::bind(SocketAddr::new(wildcard, 0)).and_then(|client| {
            client.connect(destination)?;
            client.send(format!("{PROBE_MAGIC}{external}").as_bytes())
        });
        if let Err(error) = sent {
            self.record(format!("{external}: {error}"));
            return;
        }
        // `<-pctx.Done()`: the read loop handles the echo, this thread only
        // learns that the validation window ran out.
        while Instant::now() < ends_at && !self.done() && self.context.remaining(ends_at).is_some()
        {
            std::thread::sleep(STUN_POLL);
        }
        if self.done() || self.context.remaining(ends_at).is_none() {
            return;
        }
        self.record(format!("{external}: validation timed out"));
    }
}

/// `findExternalIP` (`ip.go:231-430`). `bind` is the per-interface source
/// address of `getNAT1to1IPsForConf`; `determineIP` passes none, and without one
/// there is nothing to validate against (`ip.go:241`), so the STUN slice is the
/// whole pass.
fn find_external_ip(
    servers: &[String],
    bind: Option<SocketAddr>,
    network: StunNetwork,
    validate: bool,
    timing: &ExternalIpTiming,
    context: &ProbeContext,
) -> Result<IpAddr, String> {
    let lookup_timeout = timing.lookup_timeout(validate);
    let opened = Instant::now();
    let source = match bind {
        Some(address) => address,
        None => SocketAddr::new(
            if matches!(network, StunNetwork::V6) {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            } else {
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            },
            0,
        ),
    };
    // A taken port has to fail the whole lookup, which is how the caller moves on
    // to its next candidate source port.
    let socket = match UdpSocket::bind(source) {
        Ok(socket) => socket,
        Err(error) => return Err(format!("listen udp {source}: {error}")),
    };
    let port = match socket.local_addr() {
        Ok(address) => address.port(),
        Err(error) => return Err(error.to_string()),
    };
    let lookup = Lookup {
        socket,
        pending: Mutex::new(HashMap::new()),
        errors: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
        outstanding: AtomicUsize::new(0),
        network,
        validate,
        timing: *timing,
        context: context.clone(),
        outer_end: opened + lookup_timeout,
        stun_end: opened + timing.stun_timeout.min(lookup_timeout),
        port,
    };
    std::thread::scope(|scope| {
        let shared = &lookup;
        for server in servers {
            shared.begin();
            scope.spawn(move || {
                shared.resolve_and_query(server, scope);
                shared.end();
            });
        }
        let answer = shared.read(scope);
        // The deferred `cancel1` plus `conn.Close`: the workers stop on this
        // flag, and the socket goes with the pass.
        shared.finished.store(true, Ordering::Release);
        answer
    })
}

/// `probeMagic` (`ip.go:476`), the validation packet's fixed prefix.
const PROBE_MAGIC: &str = "9#B8D2Nvg2xg5P$ZRwJ+f)*^Nne6*W3WamGY";

/// `parseProbe` (`ip.go:491-496`): the packet names the address it was sent to,
/// because the source it arrives from does not say which probe it is.
fn parse_probe(packet: &[u8]) -> Option<IpAddr> {
    let named = packet.strip_prefix(PROBE_MAGIC.as_bytes())?;
    std::str::from_utf8(named).ok()?.parse().ok()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Deterministic probe for loader tests.
    pub(crate) struct FakeProbe {
        pub local: Vec<IpAddr>,
        pub external: Result<IpAddr, String>,
        pub calls: RefCell<usize>,
        pub slept: RefCell<Vec<Duration>>,
    }

    impl FakeProbe {
        pub(crate) fn local(ip: &str) -> FakeProbe {
            FakeProbe {
                local: vec![ip.parse().unwrap()],
                external: Err("no network in tests".into()),
                calls: RefCell::new(0),
                slept: RefCell::new(Vec::new()),
            }
        }
    }

    impl NetProbe for FakeProbe {
        fn local_addresses(&self) -> Vec<IpAddr> {
            self.local.clone()
        }
        fn external_ip(&self, _servers: &[String], _v4: bool) -> Result<IpAddr, String> {
            *self.calls.borrow_mut() += 1;
            self.external.clone()
        }
        fn sleep(&self, d: Duration) {
            self.slept.borrow_mut().push(d);
        }
    }

    #[test]
    fn external_retries_three_times() {
        let p = FakeProbe::local("10.0.0.1");
        let err = determine_ip(&p, true, false, &[], &ExternalIpTiming::DEFAULT).unwrap_err();
        assert_eq!(err, "could not resolve external IP: no network in tests");
        assert_eq!(*p.calls.borrow(), 3);
        assert_eq!(
            *p.slept.borrow(),
            vec![Duration::from_millis(500); 3],
            "the interval is slept after the final failure too"
        );
    }

    #[test]
    fn external_retries_follow_the_timing() {
        let p = FakeProbe::local("10.0.0.1");
        let timing = ExternalIpTiming::new(
            1,
            Duration::from_millis(100),
            Duration::from_millis(300),
            Duration::from_secs(1),
        );
        let err = determine_ip(&p, true, false, &[], &timing).unwrap_err();
        assert_eq!(err, "could not resolve external IP: no network in tests");
        assert_eq!(*p.calls.borrow(), 1);
        assert_eq!(*p.slept.borrow(), vec![Duration::from_millis(100)]);
    }

    #[test]
    fn external_ip_timing_keeps_defaults_and_windows() {
        assert_eq!(
            ExternalIpTiming::DEFAULT,
            ExternalIpTiming::new(0, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        );
        assert_eq!(
            ExternalIpTiming::DEFAULT,
            ExternalIpTiming::new(-5, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        );
        let wide = ExternalIpTiming::new(
            2,
            Duration::from_millis(50),
            Duration::from_secs(8),
            Duration::from_secs(3),
        );
        assert_eq!(wide.lookup_timeout(false), Duration::from_secs(8));
        assert_eq!(wide.lookup_timeout(true), Duration::from_secs(11));
    }

    #[test]
    fn local_prefers_v4() {
        let p = FakeProbe {
            local: vec!["2001:db8::1".parse().unwrap(), "10.1.2.3".parse().unwrap()],
            external: Err(String::new()),
            calls: RefCell::new(0),
            slept: RefCell::new(Vec::new()),
        };
        let timing = ExternalIpTiming::DEFAULT;
        assert_eq!(
            determine_ip(&p, false, false, &[], &timing).unwrap(),
            "10.1.2.3"
        );
        let p6 = FakeProbe::local("2001:db8::1");
        assert_eq!(
            determine_ip(&p6, false, false, &[], &timing).unwrap(),
            "2001:db8::1"
        );
        assert_eq!(
            determine_ip(&p6, false, true, &[], &timing).unwrap_err(),
            "no IPv4 address available"
        );
    }

    #[test]
    fn stun_response_parsing() {
        let tid = [7u8; 12];
        let mut resp = vec![0x01, 0x01, 0x00, 0x0c];
        resp.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        resp.extend_from_slice(&tid);
        // XOR-MAPPED-ADDRESS, len 8, family v4, port ^ 0x2112, 192.0.2.1 ^ cookie
        resp.extend_from_slice(&[0x00, 0x20, 0x00, 0x08, 0x00, 0x01, 0x21, 0x13]);
        let c = MAGIC_COOKIE.to_be_bytes();
        resp.extend_from_slice(&[192 ^ c[0], c[1], 2 ^ c[2], 1 ^ c[3]]);
        // The read loop demuxes on the transaction id alone, so a reply to a
        // foreign id is parsed and then dropped for want of a pending request.
        assert_eq!(
            parse_binding(&resp),
            Some((tid, Ok("192.0.2.1".parse().unwrap())))
        );
        let mut foreign = resp.clone();
        foreign[8..20].copy_from_slice(&[9u8; 12]);
        assert_eq!(
            parse_binding(&foreign).map(|(found, _)| found),
            Some([9u8; 12])
        );
        assert_eq!(parse_binding(&resp[..19]), None);
        assert_eq!(parse_binding(b"not a stun frame"), None);
        assert_eq!(build_binding_request(&tid)[0..2], [0x00, 0x01]);
    }
}

#[cfg(test)]
mod bound_validation_tests {
    use super::*;
    use std::sync::Arc;
    fn stun_fixture(mapped: std::net::Ipv4Addr) -> (String, std::thread::JoinHandle<()>) {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let task = std::thread::spawn(move || {
            let mut request = [0; 1500];
            let (size, peer) = socket.recv_from(&mut request).unwrap();
            assert_eq!(size, 20);
            let mut response = vec![0x01, 0x01, 0x00, 0x0c];
            response.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
            response.extend_from_slice(&request[8..20]);
            response.extend_from_slice(&[0x00, 0x20, 0x00, 0x08, 0x00, 0x01, 0x21, 0x12]);
            for (octet, mask) in mapped.octets().into_iter().zip(MAGIC_COOKIE.to_be_bytes()) {
                response.push(octet ^ mask);
            }
            socket.send_to(&response, peer).unwrap();
        });
        (address, task)
    }
    fn owned_port() -> u16 {
        UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }
    #[test]
    fn actual_bound_stun_then_public_ip_hairpin_receipt_succeeds_and_releases_port() {
        let (server, fixture) = stun_fixture(std::net::Ipv4Addr::LOCALHOST);
        let port = owned_port();
        let result = SystemProbe
            .external_ip_from("127.0.0.1".parse().unwrap(), port, &[server], true)
            .unwrap();
        assert_eq!(result, "127.0.0.1".parse::<IpAddr>().unwrap());
        fixture.join().unwrap();
        let _released = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, port))
            .expect("both STUN and validation socket released");
    }
    #[test]
    fn unreachable_external_address_rejected_but_explicit_skip_admits_same_stun_result() {
        let mapped = "127.0.0.2".parse().unwrap();
        let local = "127.0.0.1".parse().unwrap();
        let port = owned_port();
        let (server, fixture) = stun_fixture(mapped);
        let start = Instant::now();
        let error = SystemProbe
            .external_ip_from_context(
                local,
                port,
                &[server],
                true,
                &ProbeContext::new(Duration::from_millis(120)),
            )
            .unwrap_err();
        assert_eq!(error, "context deadline exceeded");
        assert!(start.elapsed() >= Duration::from_millis(100));
        fixture.join().unwrap();
        {
            let _released = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, port))
                .expect("failed validation released source socket");
        }
        let (server, fixture) = stun_fixture(mapped);
        let result = SystemProbe
            .external_ip_from_context(
                local,
                port,
                &[server],
                false,
                &ProbeContext::new(Duration::from_millis(120)),
            )
            .unwrap();
        assert_eq!(result, IpAddr::V4(mapped));
        fixture.join().unwrap();
        let _released = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, port))
            .expect("skip path released STUN source socket");
    }
    #[test]
    fn shared_discovery_cancellation_releases_active_validation_without_waiting_individual_timeout()
    {
        let (server, fixture) = stun_fixture("127.0.0.2".parse().unwrap());
        let local = "127.0.0.1".parse().unwrap();
        let port = owned_port();
        let context = ProbeContext::new(Duration::from_secs(5));
        let cancel = context.clone();
        let task = std::thread::spawn(move || {
            SystemProbe.external_ip_from_context(local, port, &[server], true, &context)
        });
        fixture.join().unwrap();
        cancel.cancel();
        assert_eq!(
            task.join().unwrap().unwrap_err(),
            "context deadline exceeded"
        );
        let _released = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, port)).unwrap();
    }

    /// A STUN mock that never answers, recording when each request arrived and
    /// which source address it came from.
    fn silent_fixture(
        arrivals: Arc<Mutex<Vec<(Instant, SocketAddr)>>>,
        stop: Arc<AtomicBool>,
    ) -> (String, std::thread::JoinHandle<()>) {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let task = std::thread::spawn(move || {
            let mut request = [0; 1500];
            while !stop.load(Ordering::Acquire) {
                match socket.recv_from(&mut request) {
                    Ok((size, peer)) if size >= 20 => {
                        arrivals.lock().unwrap().push((Instant::now(), peer))
                    }
                    _ => {}
                }
            }
        });
        (address, task)
    }

    /// A STUN mock that answers, once, after `delay`.
    fn delayed_fixture(
        mapped: std::net::Ipv4Addr,
        delay: Duration,
    ) -> (String, std::thread::JoinHandle<()>) {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let task = std::thread::spawn(move || {
            let mut request = [0; 1500];
            let (_, peer) = socket.recv_from(&mut request).unwrap();
            std::thread::sleep(delay);
            socket
                .send_to(&binding_success(&request[8..20], mapped), peer)
                .unwrap();
        });
        (address, task)
    }

    /// A STUN mock that answers every request twice: first for a transaction
    /// nobody asked about, then for the real one.
    fn crossed_fixture(mapped: std::net::Ipv4Addr) -> (String, std::thread::JoinHandle<()>) {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let task = std::thread::spawn(move || {
            let mut request = [0; 1500];
            let mut answered = false;
            while !answered {
                let Ok((size, peer)) = socket.recv_from(&mut request) else {
                    continue;
                };
                if size < 20 {
                    continue;
                }
                let mut foreign = [0u8; 12];
                foreign.copy_from_slice(&request[8..20]);
                foreign[0] ^= 0xff;
                socket
                    .send_to(
                        &binding_success(&foreign, std::net::Ipv4Addr::LOCALHOST),
                        peer,
                    )
                    .unwrap();
                socket
                    .send_to(&binding_success(&request[8..20], mapped), peer)
                    .unwrap();
                answered = true;
            }
        });
        (address, task)
    }

    /// A binding success naming `mapped` as the reflexive address of `tid`.
    fn binding_success(tid: &[u8], mapped: std::net::Ipv4Addr) -> Vec<u8> {
        let mut response = vec![0x01, 0x01, 0x00, 0x0c];
        response.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        response.extend_from_slice(tid);
        response.extend_from_slice(&[0x00, 0x20, 0x00, 0x08, 0x00, 0x01, 0x21, 0x12]);
        for (octet, mask) in mapped.octets().into_iter().zip(MAGIC_COOKIE.to_be_bytes()) {
            response.push(octet ^ mask);
        }
        response
    }

    /// `query` retransmits at 0/0.5/1.5/3.5 s, and every server is queried
    /// inside that one window over the one socket `ListenUDP` opened
    /// (`ip.go:257,297,330-344`).
    #[test]
    fn silent_servers_share_one_socket_and_one_doubling_window() {
        let stop = Arc::new(AtomicBool::new(false));
        let first = Arc::new(Mutex::new(Vec::new()));
        let second = Arc::new(Mutex::new(Vec::new()));
        let (one, first_task) = silent_fixture(first.clone(), stop.clone());
        let (two, second_task) = silent_fixture(second.clone(), stop.clone());
        let timing = ExternalIpTiming {
            retries: 1,
            ..ExternalIpTiming::DEFAULT
        };
        let started = Instant::now();
        let error = SystemProbe
            .external_ip_timed(&[one, two], false, &timing)
            .unwrap_err();
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Release);
        first_task.join().unwrap();
        second_task.join().unwrap();
        assert_eq!(error, "context deadline exceeded");
        // Two servers cost one STUN window, not two.
        assert!(
            elapsed >= Duration::from_secs(5) && elapsed < Duration::from_millis(5400),
            "shared window took {elapsed:?}"
        );
        let mut sources = Vec::new();
        for arrivals in [
            first.lock().unwrap().clone(),
            second.lock().unwrap().clone(),
        ] {
            let offsets: Vec<f64> = arrivals
                .iter()
                .map(|(at, source)| {
                    sources.push(*source);
                    at.duration_since(arrivals[0].0).as_secs_f64()
                })
                .collect();
            // The interval doubles from 500 ms without a cap, so four sends fit
            // the default window and the fifth would be at 7.5 s.
            assert_eq!(offsets.len(), 4, "sends at {offsets:?}");
            for (got, want) in offsets.iter().zip([0.0, 0.5, 1.5, 3.5]) {
                assert!(
                    (got - want).abs() < 0.2,
                    "retransmit at {got}s, want {want}s"
                );
            }
        }
        let ports: HashSet<u16> = sources.iter().map(|source| source.port()).collect();
        assert_eq!(ports.len(), 1, "one socket for every server: {sources:?}");
    }

    /// A live server behind a silent one is reached in the same pass, so the
    /// lookup costs the answer rather than the silent server's window.
    #[test]
    fn answers_from_any_server_share_the_window_of_a_silent_one() {
        let stop = Arc::new(AtomicBool::new(false));
        let (silent, silent_task) = silent_fixture(Arc::new(Mutex::new(Vec::new())), stop.clone());
        let (live, live_task) =
            delayed_fixture("198.51.100.7".parse().unwrap(), Duration::from_millis(1200));
        let timing = ExternalIpTiming {
            retries: 1,
            ..ExternalIpTiming::DEFAULT
        };
        let started = Instant::now();
        let answer = SystemProbe
            .external_ip_timed(&[silent, live], false, &timing)
            .unwrap();
        stop.store(true, Ordering::Release);
        silent_task.join().unwrap();
        live_task.join().unwrap();
        assert_eq!(answer, "198.51.100.7".parse::<IpAddr>().unwrap());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "waited on the silent server for {:?}",
            started.elapsed()
        );
    }

    /// Answers are matched to their transaction, so a reply to a request nobody
    /// made is not a mapping (`ip.go:390-404`).
    #[test]
    fn ignores_a_response_to_another_transaction() {
        let (server, task) = crossed_fixture("203.0.113.5".parse().unwrap());
        let timing = ExternalIpTiming {
            retries: 1,
            ..ExternalIpTiming::DEFAULT
        };
        let answer = SystemProbe
            .external_ip_timed(&[server], false, &timing)
            .unwrap();
        task.join().unwrap();
        assert_eq!(answer, "203.0.113.5".parse::<IpAddr>().unwrap());
    }
}
