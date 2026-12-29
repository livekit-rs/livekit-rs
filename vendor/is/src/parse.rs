use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

use crate::{Candidate, CandidateKind, IceError};
use str0m_proto::TcpType;

/// Parse a candidate string into a [Candidate].
///
/// Expects the format defined in RFC 5245 section 15.1, starting with `candidate:`.
/// Does not parse an `a=` prefix or trailing newline.
pub fn parse_candidate(s: &str) -> Result<Candidate, IceError> {
    parse_candidate_inner(s, false)
        .and_then(|c| c.ok_or_else(|| "unsupported candidate".to_owned()))
        .map_err(|e| IceError::BadCandidate(format!("{}: {}", s, e)))
}

// Pion checks the wire width as well as the target integer range.
fn decimal<T: FromStr>(token: &str, width: usize, field: &str) -> Result<T, String> {
    if token.len() > width || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid {field}"));
    }
    token.parse().map_err(|_| format!("invalid {field}"))
}

pub(crate) fn parse_trickle(s: &str) -> Result<Option<Candidate>, IceError> {
    parse_candidate_inner(s, true).map_err(IceError::BadCandidate)
}

fn parse_candidate_inner(s: &str, trickle: bool) -> Result<Option<Candidate>, String> {
    let s = s
        .strip_prefix("candidate:")
        .ok_or("missing 'candidate:' prefix")?;

    // Keep an empty foundation in its own slot, as Pion does for legacy peers.
    let (foundation, rest) = s.split_once(' ').ok_or("missing component-id")?;
    if foundation.len() > 32
        || !foundation
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
    {
        return Err("invalid foundation".into());
    }
    let foundation = foundation.to_owned();
    let mut iter = rest.split_ascii_whitespace();
    let component_id: u16 = decimal(
        iter.next().ok_or("missing component-id")?,
        5,
        "component-id",
    )?;
    let proto_str = iter.next().ok_or("missing protocol")?;
    let proto = match proto_str.try_into() {
        Ok(proto) => proto,
        Err(_) if trickle => return Ok(None),
        Err(_) => return Err(format!("invalid protocol: {proto_str}")),
    };
    let prio: u32 = decimal(iter.next().ok_or("missing priority")?, 10, "priority")?;
    // Zone identifiers refer to the sender's interfaces, never local ones.
    let address = iter.next().ok_or("missing address")?;
    let address = address.split_once('%').map_or(address, |(ip, _)| ip);
    let addr: IpAddr = match address.parse() {
        Ok(addr) => addr,
        Err(_) if trickle => return Ok(None),
        Err(e) => return Err(format!("bad address: {e}")),
    };
    let port: u16 = decimal(iter.next().ok_or("missing port")?, 5, "port")?;

    // expect "typ"
    match iter.next() {
        Some("typ") => {}
        other => return Err(format!("expected 'typ', got: {:?}", other)),
    }

    let kind_str = iter.next().ok_or("missing candidate type")?;
    let kind = match kind_str {
        "host" => CandidateKind::Host,
        "prflx" => CandidateKind::PeerReflexive,
        "srflx" => CandidateKind::ServerReflexive,
        "relay" => CandidateKind::Relayed,
        _ if trickle => return Ok(None),
        other => return Err(format!("unknown candidate type: {other}")),
    };

    // Parse optional key-value extensions
    let mut raddr = None;
    let mut rport = None;
    let mut tcptype = None;
    let mut ufrag = None;

    while let Some(key) = iter.next() {
        match key {
            "raddr" => {
                let v = iter.next().ok_or("missing raddr value")?;
                raddr = Some(v.parse::<IpAddr>().map_err(|e| format!("bad raddr: {e}"))?);
            }
            "rport" => {
                let v = iter.next().ok_or("missing rport value")?;
                rport = Some(decimal::<u16>(v, 5, "rport")?);
            }
            "tcptype" => {
                let v = iter.next().ok_or("missing tcptype value")?;
                tcptype = Some(TcpType::from_str(v).map_err(|e| format!("bad tcptype: {e}"))?);
            }
            "ufrag" => {
                let v = iter.next().ok_or("missing ufrag value")?;
                ufrag = Some(v.to_string());
            }
            // Ignore unknown extensions (generation, network-id, network-cost, etc.)
            _ => {
                // consume the value
                let _ = iter.next();
            }
        }
    }

    let raddr_sock = match (raddr, rport) {
        (Some(ip), Some(port)) => Some(SocketAddr::from((ip, port))),
        _ => None,
    };

    Ok(Some(Candidate::from_parts(
        foundation,
        component_id,
        proto,
        prio,
        SocketAddr::from((addr, port)),
        kind,
        raddr_sock,
        tcptype,
        ufrag,
    )))
}
