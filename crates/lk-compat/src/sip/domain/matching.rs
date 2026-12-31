// Copyright 2023 LiveKit, Inc. Licensed under Apache-2.0.
// Fixed protocol/sip/sip.go conflict buckets and network matching.
use lk_protocol::livekit as pb;
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

pub fn normalize_number(number: &str) -> String {
    normalized(number).into_owned()
}

fn normalized(number: &str) -> std::borrow::Cow<'_, str> {
    let tail = number.strip_prefix('+').unwrap_or(number);
    if tail.is_empty() || (number.starts_with('+') && tail.bytes().all(|b| b.is_ascii_digit())) {
        return number.into();
    }
    if !tail
        .bytes()
        .all(|b| b.is_ascii_digit() || b"- ()".contains(&b))
    {
        return number.into();
    }
    let mut digits = String::with_capacity(1 + tail.len());
    digits.push('+');
    digits.extend(tail.chars().filter(char::is_ascii_digit));
    digits.into()
}

pub fn match_numbers(number: &str, allowed: &[String]) -> bool {
    if allowed.is_empty() || allowed.iter().any(|a| a == number) {
        return true;
    }
    let number = normalized(number);
    allowed.iter().any(|a| normalized(a) == number)
}
fn valid_mask(mask: &str) -> bool {
    !mask.contains(['(', ')', '+', '*', ';', ',', ' ', '\t', '\n', '\r']) && !mask.contains("://")
}
pub(super) fn parsed_ip(value: &str) -> Option<(IpAddr, Option<&str>)> {
    if let Some((ip, zone)) = value.split_once('%') {
        let ip = ip.parse::<std::net::Ipv6Addr>().ok()?;
        if zone.is_empty() {
            return None;
        }
        Some((ip.into(), Some(zone)))
    } else {
        Some((value.parse().ok()?, None))
    }
}
/// The bits field of a CIDR, checked the way Go's `netip.ParsePrefix` does it (stdlib
/// net/netip/netip.go): plain ASCII digits, no leading zero once the field is longer than one
/// character, and no wider than the family it follows.
pub(super) fn prefix_bits(bits: &str, ip: IpAddr) -> Option<u8> {
    if bits.is_empty()
        || (bits.len() > 1 && bits.starts_with('0'))
        || !bits.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let bits = bits.parse::<u8>().ok()?;
    (bits <= if ip.is_ipv4() { 32 } else { 128 }).then_some(bits)
}

// An IP rule is authoritative even when the source does not match. Only
// non-IP entries may match the caller-supplied From host.
fn parse_ip_mask(mask: &str) -> Option<(IpAddr, u8)> {
    let (addr, bits) = mask
        .split_once('/')
        .map_or((mask, None), |(a, b)| (a, Some(b)));
    let addr = addr
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(addr);
    let (base, zone) = parsed_ip(addr)?;
    let width = match bits {
        Some(_) if zone.is_some() => return None,
        Some(bits) => prefix_bits(bits, base)?,
        None if base.is_ipv4() => 32,
        None => 128,
    };
    Some((base, width))
}

fn prefix_contains(base: IpAddr, width: u8, ip: IpAddr) -> bool {
    match (base, ip) {
        (IpAddr::V4(a), IpAddr::V4(b)) => {
            (u32::from(a) ^ u32::from(b)).leading_zeros() >= u32::from(width)
        }
        (IpAddr::V6(a), IpAddr::V6(b)) => {
            (u128::from(a) ^ u128::from(b)).leading_zeros() >= u32::from(width)
        }
        _ => false,
    }
}

pub fn match_address_masks(address: &str, host: &str, masks: &[String]) -> bool {
    let Some((ip, zone)) = parsed_ip(address) else {
        return true;
    };
    let mut valid = masks.iter().filter(|m| valid_mask(m)).peekable();
    valid.peek().is_none()
        || valid.any(|mask| match parse_ip_mask(mask) {
            // netip.Prefix.Contains never accepts a zoned source.
            Some((base, width)) => zone.is_none() && prefix_contains(base, width, ip),
            None => mask == host,
        })
}
fn id(value: &str) -> &str {
    if value.is_empty() { "<new>" } else { value }
}
fn name(value: &str) -> &str {
    if value.is_empty() {
        "<blank name>"
    } else {
        value
    }
}
pub(super) fn quote(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{b}' => out.push_str("\\v"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 32 || c == '\u{7f}' => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if super::go_print::is_print(c) => out.push(c),
            c if (c as u32) < 0x10000 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    out.push('"');
    out
}
fn numbers(values: &[String]) -> String {
    if values.is_empty() {
        "<any>".into()
    } else {
        format!(
            "[{}]",
            values
                .iter()
                .map(|v| quote(v))
                .collect::<Vec<_>>()
                .join(" ")
        )
    }
}
/// Exact fixed conflict validation, separate from runtime best-match selection.
pub fn validate_inbound_conflicts(trunks: &[pb::SipInboundTrunkInfo]) -> Result<(), String> {
    let mut buckets: HashMap<String, HashMap<String, &pb::SipInboundTrunkInfo>> = HashMap::new();
    for trunk in trunks {
        let called: Vec<String> = if trunk.numbers.is_empty() {
            vec![String::new()]
        } else {
            trunk.numbers.iter().map(|n| normalize_number(n)).collect()
        };
        let mut seen = HashSet::new();
        for called in called {
            if !seen.insert(called.clone()) {
                continue;
            }
            let bucket = buckets.entry(called).or_default();
            if trunk.allowed_numbers.is_empty() {
                if let Some(other) = bucket
                    .get("")
                    .filter(|other| other.sip_trunk_id != trunk.sip_trunk_id)
                {
                    return Err(format!(
                        "Conflicting inbound SIP Trunks: {} and {}, using the same number(s) {} without AllowedNumbers set",
                        quote(id(&trunk.sip_trunk_id)),
                        quote(id(&other.sip_trunk_id)),
                        numbers(&trunk.numbers)
                    ));
                }
                bucket.insert(String::new(), trunk);
            } else {
                let mut seen = HashSet::new();
                for n in &trunk.allowed_numbers {
                    let normalized = normalize_number(n);
                    if !seen.insert(normalized.clone()) {
                        continue;
                    }
                    if let Some(other) = bucket
                        .get(&normalized)
                        .filter(|other| other.sip_trunk_id != trunk.sip_trunk_id)
                    {
                        return Err(format!(
                            "Conflicting inbound SIP Trunks: {} and {}, using the same number(s) {} and AllowedNumber {}",
                            quote(id(&trunk.sip_trunk_id)),
                            quote(id(&other.sip_trunk_id)),
                            numbers(&trunk.numbers),
                            quote(n)
                        ));
                    }
                    bucket.insert(normalized, trunk);
                }
            }
        }
    }
    Ok(())
}
fn rule_pin_room(info: &pb::SipDispatchRuleInfo) -> Result<(&str, &str), String> {
    match info.rule.as_ref().and_then(|r| r.rule.as_ref()) {
        Some(pb::sip_dispatch_rule::Rule::DispatchRuleDirect(r)) => Ok((&r.pin, &r.room_name)),
        Some(pb::sip_dispatch_rule::Rule::DispatchRuleIndividual(r)) => {
            Ok((&r.pin, &r.room_prefix))
        }
        Some(pb::sip_dispatch_rule::Rule::DispatchRuleCallee(r)) => Ok((&r.pin, &r.room_prefix)),
        None => Err("unsupported SIP Dispatch Rule: <nil>".into()),
    }
}
pub fn dispatch_priority(info: &pb::SipDispatchRuleInfo) -> i32 {
    let Some(rule) = info.rule.as_ref().and_then(|r| r.rule.as_ref()) else {
        return i32::MAX;
    };
    let (base, pin) = match rule {
        pb::sip_dispatch_rule::Rule::DispatchRuleDirect(r) => (0, &r.pin),
        pb::sip_dispatch_rule::Rule::DispatchRuleIndividual(r) => (1, &r.pin),
        pb::sip_dispatch_rule::Rule::DispatchRuleCallee(r) => (2, &r.pin),
    };
    base + if pin.is_empty() { 100 } else { 0 }
        + if info.inbound_numbers.is_empty() {
            1000
        } else {
            0
        }
        + if info.numbers.is_empty() { 1000 } else { 0 }
}
pub fn validate_dispatch_conflicts(rules: &[pb::SipDispatchRuleInfo]) -> Result<(), String> {
    validate_dispatch_refs(rules)
}

pub(crate) fn validate_dispatch_refs<'a>(
    rules: impl IntoIterator<Item = &'a pb::SipDispatchRuleInfo>,
) -> Result<(), String> {
    // The Go validator visits (trunk, caller, callee) in that order.
    // Store independent axes so a large rule never needs a Cartesian product.
    type Axis = HashMap<usize, usize>;
    let mut values = HashMap::<std::borrow::Cow<'a, str>, usize>::new();
    let mut postings: [HashMap<(&str, usize), Vec<usize>>; 3] = Default::default();
    let mut previous: Vec<(&pb::SipDispatchRuleInfo, [Axis; 3])> = Vec::new();
    for rule in rules {
        let (pin, _) = rule_pin_room(rule)?;
        let mut first: Option<([usize; 3], &pb::SipDispatchRuleInfo)> = None;
        let fields = [&rule.trunk_ids, &rule.inbound_numbers, &rule.numbers];
        let axes: [Axis; 3] = std::array::from_fn(|axis| {
            let mut positions = Axis::new();
            if fields[axis].is_empty() {
                positions.insert(0, 0);
            }
            for (position, raw) in fields[axis].iter().enumerate() {
                let key = if axis == 0 {
                    raw.as_str().into()
                } else {
                    normalized(raw)
                };
                let next = values.len() + 1;
                let key = if key.is_empty() {
                    0
                } else {
                    *values.entry(key).or_insert(next)
                };
                if let std::collections::hash_map::Entry::Vacant(entry) = positions.entry(key) {
                    entry.insert(position);
                } else {
                    // A repeated value collides with this rule at the first
                    // combination using its second occurrence.
                    let mut at = [0; 3];
                    at[axis] = position;
                    if first.is_none_or(|(best, _)| at < best) {
                        first = Some((at, rule));
                    }
                }
            }
            positions
        });

        // Start with the least common axis for this PIN. A previous rule
        // conflicts iff it intersects the current rule on all three axes.
        let rarest = (0..3)
            .min_by_key(|&axis| {
                axes[axis]
                    .keys()
                    .filter_map(|key| postings[axis].get(&(pin, *key)))
                    .map(Vec::len)
                    .sum::<usize>()
            })
            .unwrap();
        let mut visited = HashSet::new();
        for &index in axes[rarest]
            .keys()
            .filter_map(|key| postings[rarest].get(&(pin, *key)))
            .flatten()
        {
            if !visited.insert(index) {
                continue;
            }
            let (other, prior) = &previous[index];
            let overlap = |axis: usize| {
                let current = &axes[axis];
                let old = &prior[axis];
                if old.len() < current.len() {
                    old.keys().filter_map(|key| current.get(key).copied()).min()
                } else {
                    current
                        .iter()
                        .filter_map(|(key, &i)| old.contains_key(key).then_some(i))
                        .min()
                }
            };
            if let (Some(t), Some(a), Some(b)) = (overlap(0), overlap(1), overlap(2))
                && first.is_none_or(|(best, _)| [t, a, b] < best)
            {
                first = Some(([t, a, b], *other));
            }
        }
        if let Some((_, other)) = first {
            return Err(format!(
                "Dispatch rule for the same trunk, inbound number, number, and PIN combination already exists in dispatch rule {} {}",
                quote(id(&other.sip_dispatch_rule_id)),
                quote(name(&other.name))
            ));
        }
        for (axis, positions) in axes.iter().enumerate() {
            for &key in positions.keys() {
                postings[axis]
                    .entry((pin, key))
                    .or_default()
                    .push(previous.len());
            }
        }
        previous.push((rule, axes));
    }
    Ok(())
}
