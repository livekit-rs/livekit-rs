//! Text-level SDP helpers. str0m owns SDP generation; these helpers only read
//! attributes str0m does not expose and apply the few rewrites LiveKit clients
//! depend on (opus fmtp §9.1, `sprop-stereo` §9.2, msid §10, idle sections).
//!
//! Everything works on whole lines and preserves each line's own ending (CRLF from
//! str0m, but LF-only input is tolerated). Sections start at a line beginning with
//! `m=`; everything before the first one is the session part.

/// Split into (session part, media sections). Each slice keeps its line endings, so
/// concatenating the parts reproduces the input exactly.
pub(crate) fn split_sections(sdp: &str) -> (&str, Vec<&str>) {
    let mut starts = Vec::new();
    let mut pos = 0;
    for line in sdp.split_inclusive('\n') {
        if line.starts_with("m=") {
            starts.push(pos);
        }
        pos += line.len();
    }
    let Some(&first) = starts.first() else {
        return (sdp, Vec::new());
    };
    let mut sections = Vec::with_capacity(starts.len());
    for (i, &s) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(sdp.len());
        sections.push(&sdp[s..end]);
    }
    (&sdp[..first], sections)
}

/// Line ending used by a chunk of SDP ("\r\n" unless the text is LF-only).
fn eol(text: &str) -> &'static str {
    if text.contains("\r\n") || !text.contains('\n') {
        "\r\n"
    } else {
        "\n"
    }
}

fn strip_eol(line: &str) -> &str {
    line.trim_end_matches(['\r', '\n'])
}

/// Pion includes both component numbers for each candidate it embeds in an
/// SDP answer. The second line shares the first candidate's address and priority.
pub(crate) fn pair_inline_ice_components(sdp: &str) -> String {
    let mut answer = String::with_capacity(sdp.len());
    for line in sdp.split_inclusive('\n') {
        answer.push_str(line);
        let Some((foundation, rest)) = line.split_once(' ') else {
            continue;
        };
        if foundation.starts_with("a=candidate:")
            && let Some(rest) = rest.strip_prefix("1 ")
        {
            if !line.ends_with('\n') {
                answer.push_str(eol(sdp));
            }
            answer.push_str(foundation);
            answer.push_str(" 2 ");
            answer.push_str(rest);
        }
    }
    answer
}

/// Value of the first `a=<name>:` attribute in a section.
pub(crate) fn attr<'a>(section: &'a str, name: &str) -> Option<&'a str> {
    section.split_inclusive('\n').find_map(|l| {
        let l = strip_eol(l);
        l.strip_prefix("a=")?.strip_prefix(name)?.strip_prefix(':')
    })
}

/// `a=mid:` of a section.
pub(crate) fn section_mid(section: &str) -> Option<&str> {
    attr(section, "mid").map(str::trim)
}

/// Media type of a section ("audio", "video", "application").
pub(crate) fn section_kind(section: &str) -> Option<&str> {
    let first = strip_eol(section.split_inclusive('\n').next()?);
    first.strip_prefix("m=")?.split(' ').next()
}

/// `(stream id, track id)` from `a=msid:`; falls back to the first `a=ssrc:<n> msid:`.
pub(crate) fn section_msid(section: &str) -> Option<(String, String)> {
    let parse = |v: &str| {
        let mut it = v.split_whitespace();
        let s = it.next()?.to_string();
        let t = it.next().unwrap_or("").to_string();
        Some((s, t))
    };
    if let Some(v) = attr(section, "msid") {
        return parse(v);
    }
    section.split_inclusive('\n').find_map(|l| {
        let v = strip_eol(l).strip_prefix("a=ssrc:")?;
        let (_, rest) = v.split_once(' ')?;
        parse(rest.strip_prefix("msid:")?)
    })
}

/// Rids of the `send` direction of `a=simulcast` (offer order, `~` stripped, every
/// alternative of a group kept in order).
pub(crate) fn simulcast_send_rids(section: &str) -> Vec<String> {
    let Some(v) = attr(section, "simulcast") else {
        return Vec::new();
    };
    let mut tokens = v.split_whitespace();
    while let Some(t) = tokens.next() {
        let Some(list) = tokens.next() else { break };
        if t == "send" {
            return list
                .split([';', ','])
                .map(|r| r.trim_start_matches('~').to_string())
                .filter(|r| !r.is_empty())
                .collect();
        }
    }
    Vec::new()
}

/// Session-level (or first media-level) `a=ice-ufrag`.
pub(crate) fn ice_ufrag(sdp: &str) -> Option<&str> {
    attr(sdp, "ice-ufrag").map(str::trim)
}

/// Payload types whose `a=rtpmap` encoding name matches `codec` (case-insensitive).
fn payload_types_for(section: &str, codec: &str) -> Vec<String> {
    section
        .split_inclusive('\n')
        .filter_map(|l| {
            let v = strip_eol(l).strip_prefix("a=rtpmap:")?;
            let (pt, enc) = v.split_once(' ')?;
            let name = enc.split('/').next()?;
            name.eq_ignore_ascii_case(codec).then(|| pt.to_string())
        })
        .collect()
}

/// `(a=mid, payload type)` for every audio m-line's RFC 2198 `red` mapping.
///
/// str0m folds a `red` mapping onto the codec it protects while parsing, so
/// `Media::remote_pts` can never name the chain type a peer accepts. A `red` type
/// is only usable when its `a=fmtp` names the codec it protects, which the stacks
/// write in one of two forms: the RFC 2198 redundancy block list (`111/111`, what
/// str0m, Chrome and pion emit) or the `apt=` binding.
pub(crate) fn audio_red_pts(sdp: &str) -> Vec<(String, u8)> {
    let mut out = Vec::new();
    for section in split_sections(sdp).1 {
        if section_kind(section) != Some("audio") {
            continue;
        }
        let Some(mid) = section_mid(section) else {
            continue;
        };
        let mut red = Vec::new();
        let mut codecs = Vec::new();
        for (pt, name) in rtpmap_payload_types(section) {
            if name.eq_ignore_ascii_case("red") {
                red.push(pt);
            } else {
                codecs.push(pt);
            }
        }
        for (pt, params) in section
            .split_inclusive('\n')
            .filter_map(|l| strip_eol(l).strip_prefix("a=fmtp:"))
            .filter_map(|v| v.split_once(' '))
        {
            let Ok(pt) = pt.parse::<u8>() else {
                continue;
            };
            if red.contains(&pt)
                && chain_protects(params, &codecs, &red)
                && !out.iter().any(|(m, seen)| m == mid && *seen == pt)
            {
                out.push((mid.to_string(), pt));
            }
        }
    }
    out
}

/// Payload types an `a=rtpmap` maps, with the encoding name.
fn rtpmap_payload_types(section: &str) -> Vec<(u8, &str)> {
    section
        .split_inclusive('\n')
        .filter_map(|l| strip_eol(l).strip_prefix("a=rtpmap:"))
        .filter_map(|v| {
            let (pt, enc) = v.split_once(' ')?;
            Some((pt.parse().ok()?, enc.split('/').next()?))
        })
        .collect()
}

/// Test whether a chain type's `a=fmtp` body names a payload type this section maps
/// to a non-`red` codec. An RFC 2198 block list heads with the primary codec
/// (`111/111` protects the codec at 111); `apt=` is the same claim in the other
/// spelling. A body naming nothing, or only a type the section never maps, is not a
/// usable chain.
fn chain_protects(params: &str, codecs: &[u8], red: &[u8]) -> bool {
    params
        .split(';')
        .map(str::trim)
        .filter_map(|part| match part.split_once('=') {
            Some(("apt", value)) => Some(value),
            Some((_, _)) => None,
            None => Some(part),
        })
        .filter_map(|value| value.split('/').next()?.trim().parse::<u8>().ok())
        .any(|primary| codecs.contains(&primary) && !red.contains(&primary))
}

/// Rebuild a section line by line; `f` returns `None` to drop a line or the
/// replacement text without line ending.
fn map_lines(section: &str, mut f: impl FnMut(&str) -> Option<String>) -> String {
    let mut out = String::with_capacity(section.len() + 64);
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        let ending = &line[body.len()..];
        if let Some(new) = f(body) {
            out.push_str(&new);
            out.push_str(ending);
        }
    }
    out
}

/// Publisher answer opus fmtp munging (participant_sdp.go:325-405, §9.1):
/// `;usedtx=1` unless DTX is disabled (else removed), `;stereo=1;maxaveragebitrate=510000`
/// when stereo (else `;stereo=1` removed).
pub(crate) fn munge_opus_answer(section: &str, stereo: bool, disable_dtx: bool) -> String {
    let pts = payload_types_for(section, "opus");
    if pts.is_empty() {
        return section.to_string();
    }
    let mut seen = false;
    let out = map_lines(section, |l| {
        let Some(v) = l.strip_prefix("a=fmtp:") else {
            return Some(l.to_string());
        };
        let Some((pt, params)) = v.split_once(' ') else {
            return Some(l.to_string());
        };
        if !pts.iter().any(|p| p == pt) {
            return Some(l.to_string());
        }
        seen = true;
        let mut p = params.to_string();
        if !disable_dtx {
            if !has_param(&p, "usedtx", "1") {
                p.push_str(";usedtx=1");
            }
        } else {
            p = remove_param(&p, "usedtx");
        }
        if stereo {
            if !has_param(&p, "stereo", "1") {
                p.push_str(";stereo=1");
            }
            if !has_key(&p, "maxaveragebitrate") {
                p.push_str(";maxaveragebitrate=510000");
            }
        } else {
            p = remove_param(&p, "stereo");
        }
        Some(format!("a=fmtp:{pt} {}", p.trim_start_matches(';')))
    });
    if seen {
        return out;
    }
    // No fmtp line for opus: add one after the rtpmap (only if there is something to
    // say).
    let mut params = Vec::new();
    if !disable_dtx {
        params.push("usedtx=1");
    }
    if stereo {
        params.push("stereo=1;maxaveragebitrate=510000");
    }
    if params.is_empty() {
        return out;
    }
    insert_after_rtpmap(
        &out,
        &pts[0],
        &format!("a=fmtp:{} {}", pts[0], params.join(";")),
    )
}

const VIDEO_BITRATE_HINTS: [&str; 3] = [
    "x-google-start-bitrate",
    "x-google-min-bitrate",
    "x-google-max-bitrate",
];

/// Preserve browser encoder bitrate hints on the same negotiated video section.
/// str0m's typed FormatParams drops these extension parameters.
pub(crate) fn preserve_video_bitrate_hints(answer: &str, offer: &str) -> String {
    merge_video_bitrate_hints(answer, offer, false)
}

/// Keep only negotiated codec attributes and the MID, never the prior SDP's
/// credentials, candidates, media identifiers or transport data.
pub(crate) fn capture_video_bitrate_hints(answer: &str) -> Option<String> {
    let mid = section_mid(answer)?;
    let mut fragment = format!("m=video 9 X\r\na=mid:{mid}\r\n");
    for line in answer.lines().filter(|line| line.starts_with("a=fmtp:")) {
        let (pt, parameters) = line.strip_prefix("a=fmtp:")?.split_once(' ')?;
        if !split_params(parameters).any(|(name, _)| VIDEO_BITRATE_HINTS.contains(&name)) {
            continue;
        }
        let mapping = answer.lines().find(|line| {
            line.strip_prefix("a=rtpmap:")
                .and_then(|mapping| mapping.split_once(' '))
                .is_some_and(|(number, _)| number == pt)
        });
        if let Some(mapping) = mapping {
            fragment.push_str(mapping);
            fragment.push_str("\r\n");
            fragment.push_str(line);
            fragment.push_str("\r\n");
        }
    }
    fragment.contains("a=rtpmap:").then_some(fragment)
}

pub(crate) fn restore_inactive_video_bitrate_hints(answer: &str, previous: &str) -> String {
    merge_video_bitrate_hints(answer, previous, true)
}

fn merge_video_bitrate_hints(answer: &str, offer: &str, require_same_profile: bool) -> String {
    if section_kind(answer) != Some("video")
        || section_kind(offer) != Some("video")
        || section_mid(answer) != section_mid(offer)
        || section_mid(answer).is_none()
    {
        return answer.to_string();
    }
    let mut out = answer.to_string();
    for line in answer.lines() {
        let Some(mapping) = line.strip_prefix("a=rtpmap:") else {
            continue;
        };
        let Some((pt, encoding)) = mapping.split_once(' ') else {
            continue;
        };
        // A payload number alone is insufficient: codec remapping may have
        // selected a different encoding for this m-line.
        let same_codec = offer.lines().any(|line| {
            line.strip_prefix("a=rtpmap:")
                .and_then(|v| v.split_once(' '))
                .is_some_and(|(offered_pt, offered_encoding)| {
                    pt == offered_pt
                        && encoding
                            .trim()
                            .eq_ignore_ascii_case(offered_encoding.trim())
                })
        });
        if !same_codec {
            continue;
        }
        let offered = offer
            .lines()
            .filter_map(|line| line.strip_prefix("a=fmtp:")?.split_once(' '))
            .filter(|(offered_pt, _)| *offered_pt == pt)
            .flat_map(|(_, params)| split_params(params))
            .collect::<Vec<_>>();
        if require_same_profile {
            let mut previous = offered
                .iter()
                .copied()
                .filter(|(name, _)| !VIDEO_BITRATE_HINTS.contains(name))
                .collect::<Vec<_>>();
            let mut current = answer
                .lines()
                .filter_map(|line| line.strip_prefix("a=fmtp:")?.split_once(' '))
                .filter(|(answer_pt, _)| *answer_pt == pt)
                .flat_map(|(_, params)| split_params(params))
                .filter(|(name, _)| !VIDEO_BITRATE_HINTS.contains(name))
                .collect::<Vec<_>>();
            previous.sort_unstable();
            current.sort_unstable();
            if current != previous {
                continue;
            }
        }
        let mut additions = Vec::new();
        for key in VIDEO_BITRATE_HINTS {
            if let Some((_, value)) = offered.iter().find(|(name, value)| {
                *name == key
                    && !value.is_empty()
                    && value.bytes().all(|c| c.is_ascii_digit())
                    && value.parse::<u32>().is_ok()
            }) {
                additions.push((key, *value));
            }
        }
        if additions.is_empty() {
            continue;
        }
        let mut seen = false;
        out = map_lines(&out, |line| {
            let Some((answer_pt, params)) =
                line.strip_prefix("a=fmtp:").and_then(|v| v.split_once(' '))
            else {
                return Some(line.to_string());
            };
            if answer_pt != pt {
                return Some(line.to_string());
            }
            seen = true;
            let mut config = params.to_string();
            for (key, value) in &additions {
                if !has_key(&config, key) {
                    if !config.is_empty() {
                        config.push(';');
                    }
                    config.push_str(key);
                    config.push('=');
                    config.push_str(value);
                }
            }
            Some(format!("a=fmtp:{pt} {config}"))
        });
        if !seen {
            let params = additions
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join(";");
            out = insert_after_rtpmap(&out, pt, &format!("a=fmtp:{pt} {params}"));
        }
    }
    out
}

/// Subscriber offer: `;sprop-stereo=1` on opus fmtp for stereo sources (§9.2).
pub(crate) fn add_opus_sprop_stereo(section: &str) -> String {
    let pts = payload_types_for(section, "opus");
    if pts.is_empty() {
        return section.to_string();
    }
    let mut seen = false;
    let out = map_lines(section, |l| {
        if let Some(v) = l.strip_prefix("a=fmtp:")
            && let Some((pt, params)) = v.split_once(' ')
            && pts.iter().any(|p| p == pt)
        {
            seen = true;
            if !has_key(params, "sprop-stereo") {
                return Some(format!("{l};sprop-stereo=1"));
            }
        }
        Some(l.to_string())
    });
    if seen {
        out
    } else {
        insert_after_rtpmap(&out, &pts[0], &format!("a=fmtp:{} sprop-stereo=1", pts[0]))
    }
}

fn insert_after_rtpmap(section: &str, pt: &str, new_line: &str) -> String {
    let nl = eol(section);
    let prefix = format!("a=rtpmap:{pt} ");
    let mut done = false;
    let mut out = String::with_capacity(section.len() + new_line.len() + 2);
    for line in section.split_inclusive('\n') {
        out.push_str(line);
        if !done && strip_eol(line).starts_with(&prefix) {
            if !line.ends_with('\n') {
                out.push_str(nl);
            }
            out.push_str(new_line);
            out.push_str(nl);
            done = true;
        }
    }
    out
}

fn split_params(params: &str) -> impl Iterator<Item = (&str, &str)> {
    params
        .split(';')
        .filter(|s| !s.trim().is_empty())
        .map(|kv| {
            let kv = kv.trim();
            kv.split_once('=').unwrap_or((kv, ""))
        })
}

fn has_param(params: &str, key: &str, value: &str) -> bool {
    split_params(params).any(|(k, v)| k == key && v == value)
}

fn has_key(params: &str, key: &str) -> bool {
    split_params(params).any(|(k, _)| k == key)
}

fn remove_param(params: &str, key: &str) -> String {
    params
        .split(';')
        .filter(|kv| {
            let kv = kv.trim();
            !kv.is_empty() && kv.split_once('=').map(|(k, _)| k).unwrap_or(kv) != key
        })
        .collect::<Vec<_>>()
        .join(";")
}

/// Rewrite the identity of a send section: `a=msid:<stream> <track>` (inserted after
/// the direction attribute when absent) and every `a=ssrc:<n> msid:` line.
pub(crate) fn rewrite_msid(section: &str, stream_id: &str, track_id: &str) -> String {
    let msid = format!("{stream_id} {track_id}");
    let mut had_msid = false;
    let out = map_lines(section, |l| {
        if l.starts_with("a=msid:") {
            had_msid = true;
            return Some(format!("a=msid:{msid}"));
        }
        if let Some(v) = l.strip_prefix("a=ssrc:")
            && let Some((ssrc, rest)) = v.split_once(' ')
            && rest.starts_with("msid:")
        {
            return Some(format!("a=ssrc:{ssrc} msid:{msid}"));
        }
        Some(l.to_string())
    });
    if had_msid {
        return out;
    }
    let nl = eol(section);
    let mut inserted = false;
    let mut res = String::with_capacity(out.len() + msid.len() + 10);
    for line in out.split_inclusive('\n') {
        res.push_str(line);
        let body = strip_eol(line);
        if !inserted
            && matches!(
                body,
                "a=sendonly" | "a=sendrecv" | "a=recvonly" | "a=inactive"
            )
        {
            if !line.ends_with('\n') {
                res.push_str(nl);
            }
            res.push_str("a=msid:");
            res.push_str(&msid);
            res.push_str(nl);
            inserted = true;
        }
    }
    res
}

/// Preserve an unassigned single-PC section's negotiated send direction, as the
/// official server does, while withholding a track identity until one is bound.
pub(crate) fn unassigned_send_section(section: &str) -> String {
    map_lines(section, |line| {
        if line.starts_with("a=msid:")
            || line.starts_with("a=ssrc:")
            || line.starts_with("a=ssrc-group:")
        {
            None
        } else {
            Some(line.to_string())
        }
    })
}

/// Retire a send section: direction `a=inactive`, no msid or SSRC lines.
pub(crate) fn make_inactive(section: &str) -> String {
    map_lines(section, |l| match l {
        "a=sendonly" | "a=sendrecv" => Some("a=inactive".to_string()),
        _ if l.starts_with("a=msid:")
            || l.starts_with("a=ssrc:")
            || l.starts_with("a=ssrc-group:") =>
        {
            None
        }
        _ => Some(l.to_string()),
    })
}

/// Direction attribute of a section, if any.
pub(crate) fn section_direction(section: &str) -> Option<&str> {
    section
        .split_inclusive('\n')
        .map(strip_eol)
        .find_map(|l| match l {
            "a=sendonly" => Some("sendonly"),
            "a=recvonly" => Some("recvonly"),
            "a=sendrecv" => Some("sendrecv"),
            "a=inactive" => Some("inactive"),
            _ => None,
        })
}

/// Apply `f(mid, section)` to every media section; `None` keeps the section.
pub(crate) fn map_sections(
    sdp: &str,
    mut f: impl FnMut(Option<&str>, &str) -> Option<String>,
) -> String {
    let (head, sections) = split_sections(sdp);
    let mut out = String::with_capacity(sdp.len() + 256);
    out.push_str(head);
    for s in sections {
        match f(section_mid(s), s) {
            Some(new) => out.push_str(&new),
            None => out.push_str(s),
        }
    }
    out
}

/// `(mid, kind)` of every media section in order.
pub(crate) fn mids(sdp: &str) -> Vec<(String, String)> {
    split_sections(sdp)
        .1
        .into_iter()
        .filter_map(|s| Some((section_mid(s)?.to_string(), section_kind(s)?.to_string())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ANSWER: &str = "v=0\r\n\
o=str0m-0.24.1 1 2 IN IP4 0.0.0.0\r\n\
s=-\r\n\
t=0 0\r\n\
a=group:BUNDLE 0 1\r\n\
a=ice-ufrag:abcd\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
c=IN IP4 0.0.0.0\r\n\
a=mid:0\r\n\
a=recvonly\r\n\
a=msid:x y\r\n\
a=rtpmap:111 opus/48000/2\r\n\
a=fmtp:111 minptime=10;useinbandfec=1\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
c=IN IP4 0.0.0.0\r\n\
a=mid:1\r\n\
a=sendonly\r\n\
a=msid:rnd1 rnd2\r\n\
a=rtpmap:96 VP8/90000\r\n\
a=ssrc:1234 cname:foo\r\n\
a=ssrc:1234 msid:rnd1 rnd2\r\n\
a=ssrc-group:FID 1234 5678\r\n";

    #[test]
    fn video_answer_preserves_same_mid_negotiated_numeric_bitrate_hints() {
        let offered = "m=video 9 X 96 97\r\na=mid:8\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=fmtp:96 x-google-start-bitrate=549;x-google-min-bitrate=30;x-google-max-bitrate=1000;unnegotiated=1\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n";
        let answer = "m=video 9 X 96 97\r\na=mid:8\r\na=recvonly\r\na=rtpmap:96 VP8/90000\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n";
        let result = preserve_video_bitrate_hints(answer, offered);
        assert!(result.contains("a=fmtp:96 x-google-start-bitrate=549;x-google-min-bitrate=30;x-google-max-bitrate=1000\r\n"));
        assert!(result.contains("a=fmtp:97 apt=96\r\n"));
        assert!(!result.contains("unnegotiated"));
        assert_eq!(preserve_video_bitrate_hints(&result, offered), result);
        assert_eq!(
            preserve_video_bitrate_hints(&answer.replace("a=mid:8", "a=mid:3"), offered),
            answer.replace("a=mid:8", "a=mid:3")
        );
        assert_eq!(
            preserve_video_bitrate_hints(&answer.replace("VP8/90000", "VP9/90000"), offered),
            answer.replace("VP8/90000", "VP9/90000")
        );
        assert_eq!(
            preserve_video_bitrate_hints(&answer.replace("96", "98"), offered),
            answer.replace("96", "98")
        );
    }

    #[test]
    fn inactive_hint_restore_requires_same_negotiated_av1_profile() {
        let active = "m=video 9 X 45\r\na=mid:7\r\na=recvonly\r\na=ice-pwd:must-not-copy\r\na=rtpmap:45 AV1/90000\r\na=fmtp:45 profile=0;tier=0;level-idx=5;x-google-start-bitrate=1000\r\n";
        let stored = capture_video_bitrate_hints(active).unwrap();
        assert!(!stored.contains("must-not-copy"));
        let inactive = "m=video 9 X 45\r\na=mid:7\r\na=inactive\r\na=rtpmap:45 AV1/90000\r\na=fmtp:45 level-idx=5;profile=0;tier=0\r\n";
        assert!(
            restore_inactive_video_bitrate_hints(inactive, &stored)
                .contains("x-google-start-bitrate=1000")
        );
        let different_profile = inactive.replace("profile=0", "profile=1");
        assert_eq!(
            restore_inactive_video_bitrate_hints(&different_profile, &stored),
            different_profile
        );
        let different_mid = inactive.replace("a=mid:7", "a=mid:8");
        assert_eq!(
            restore_inactive_video_bitrate_hints(&different_mid, &stored),
            different_mid
        );
    }

    #[test]
    fn video_hint_echo_rejects_invalid_numbers_and_retains_negotiated_fmtp() {
        let offer = "m=video 9 X 96\na=mid:8\na=rtpmap:96 VP8/90000\na=fmtp:96 x-google-start-bitrate=bogus;x-google-min-bitrate=-1;x-google-max-bitrate=4294967296\n";
        let answer = "m=video 9 X 96\na=mid:8\na=rtpmap:96 VP8/90000\na=fmtp:96 negotiated=1;x-google-start-bitrate=300\n";
        assert_eq!(preserve_video_bitrate_hints(answer, offer), answer);
        let valid = offer
            .replace("bogus", "549")
            .replace("-1", "30")
            .replace("4294967296", "1000");
        let result = preserve_video_bitrate_hints(answer, &valid);
        assert!(result.contains("negotiated=1;x-google-start-bitrate=300;x-google-min-bitrate=30;x-google-max-bitrate=1000"));
    }

    #[test]
    fn unassigned_send_sections_keep_direction_without_phantom_track_identity() {
        let input = "m=video 9 X 96\r\na=mid:3\r\na=sendonly\r\na=msid:random random\r\na=ssrc:1 cname:random\r\na=ssrc-group:FID 1 2\r\na=rtpmap:96 VP8/90000\r\n";
        let result = unassigned_send_section(input);
        assert!(result.contains("a=sendonly\r\n"));
        assert!(!result.contains("a=msid:"));
        assert!(!result.contains("a=ssrc"));
        assert!(make_inactive(&result).contains("a=inactive\r\n"));
    }

    #[test]
    fn split_round_trips() {
        let (head, secs) = split_sections(ANSWER);
        assert!(head.starts_with("v=0\r\n"));
        assert_eq!(secs.len(), 2);
        let joined: String = std::iter::once(head).chain(secs.iter().copied()).collect();
        assert_eq!(joined, ANSWER);
        assert_eq!(section_mid(secs[0]), Some("0"));
        assert_eq!(section_kind(secs[1]), Some("video"));
        assert_eq!(
            mids(ANSWER),
            vec![
                ("0".to_string(), "audio".to_string()),
                ("1".to_string(), "video".to_string())
            ]
        );
        assert_eq!(ice_ufrag(ANSWER), Some("abcd"));
        assert_eq!(section_direction(secs[1]), Some("sendonly"));
    }

    #[test]
    fn opus_munging_dtx_and_stereo() {
        let (_, secs) = split_sections(ANSWER);
        let m = munge_opus_answer(secs[0], true, false);
        assert!(m.contains(
            "a=fmtp:111 minptime=10;useinbandfec=1;usedtx=1;stereo=1;maxaveragebitrate=510000\r\n"
        ));
        let m2 = munge_opus_answer(&m, false, true);
        assert!(m2.contains("a=fmtp:111 minptime=10;useinbandfec=1;maxaveragebitrate=510000\r\n"));
        // idempotent
        assert_eq!(munge_opus_answer(&m, true, false), m);
        // video sections are untouched
        assert_eq!(munge_opus_answer(secs[1], true, false), secs[1]);
    }

    #[test]
    fn opus_munging_adds_missing_fmtp() {
        let s = "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=rtpmap:111 opus/48000/2\r\na=rtcp-fb:111 nack\r\n";
        let m = munge_opus_answer(s, false, false);
        assert_eq!(
            m,
            "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=rtpmap:111 opus/48000/2\r\na=fmtp:111 usedtx=1\r\na=rtcp-fb:111 nack\r\n"
        );
    }

    #[test]
    fn sprop_stereo() {
        let (_, secs) = split_sections(ANSWER);
        let m = add_opus_sprop_stereo(secs[0]);
        assert!(m.contains("a=fmtp:111 minptime=10;useinbandfec=1;sprop-stereo=1\r\n"));
        assert_eq!(add_opus_sprop_stereo(&m), m);
    }

    #[test]
    fn msid_rewrite_covers_ssrc_lines() {
        let out = map_sections(ANSWER, |mid, s| {
            (mid == Some("1")).then(|| rewrite_msid(s, "PA_a|TR_b", "TR_b"))
        });
        assert!(out.contains("a=msid:PA_a|TR_b TR_b\r\n"));
        assert!(out.contains("a=ssrc:1234 msid:PA_a|TR_b TR_b\r\n"));
        assert!(out.contains("a=ssrc:1234 cname:foo\r\n"));
        assert!(!out.contains("rnd1"));
        // audio section untouched
        assert!(out.contains("a=msid:x y\r\n"));
    }

    #[test]
    fn msid_inserted_when_absent() {
        let s = "m=video 9 X 96\r\na=mid:1\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\n";
        assert_eq!(
            rewrite_msid(s, "S", "T"),
            "m=video 9 X 96\r\na=mid:1\r\na=sendonly\r\na=msid:S T\r\na=rtpmap:96 VP8/90000\r\n"
        );
    }

    #[test]
    fn inactive_strips_identity() {
        let (_, secs) = split_sections(ANSWER);
        let m = make_inactive(secs[1]);
        assert!(m.contains("a=inactive\r\n"));
        assert!(!m.contains("a=sendonly"));
        assert!(!m.contains("msid"));
        assert!(!m.contains("a=ssrc"));
        assert!(m.contains("a=rtpmap:96 VP8/90000\r\n"));
    }

    #[test]
    fn simulcast_and_msid_parsing() {
        let s = "m=video 9 X 96\r\na=mid:2\r\na=msid:stream track-1\r\na=rid:q send\r\na=rid:h send\r\na=rid:f send\r\na=simulcast:send q;~h;f\r\n";
        assert_eq!(
            simulcast_send_rids(s),
            vec!["q".to_string(), "h".into(), "f".into()]
        );
        assert_eq!(section_msid(s), Some(("stream".into(), "track-1".into())));
        let r = "m=video 9 X 96\r\na=simulcast:recv a;b send c\r\n";
        assert_eq!(simulcast_send_rids(r), vec!["c".to_string()]);
        let ssrc_only = "m=audio 9 X 111\r\na=ssrc:1 msid:- abc\r\n";
        assert_eq!(section_msid(ssrc_only), Some(("-".into(), "abc".into())));
    }

    #[test]
    fn lf_only_input_is_preserved() {
        let s = "v=0\nm=audio 9 X 111\na=mid:0\na=rtpmap:111 opus/48000/2\n";
        let out = map_sections(s, |_, sec| Some(munge_opus_answer(sec, false, false)));
        assert_eq!(
            out,
            "v=0\nm=audio 9 X 111\na=mid:0\na=rtpmap:111 opus/48000/2\na=fmtp:111 usedtx=1\n"
        );
    }
}

/// The LiveKit SDK selects its encoder from the server's answer, using the
/// primary codec agreed through AddTrack (its offer itself can still list VP8
/// first). Reorder only negotiated payload types; their attributes stay intact.
pub(crate) fn prioritize_publisher_codec(answer: &str, mime: &str) -> String {
    let Some((kind, codec)) = mime.split_once('/') else {
        return answer.to_string();
    };
    if !section_kind(answer).is_some_and(|section| section.eq_ignore_ascii_case(kind)) {
        return answer.to_string();
    }
    let preferred: Vec<&str> = answer
        .lines()
        .filter_map(|line| {
            let value = line.strip_prefix("a=rtpmap:")?;
            let (pt, encoding) = value.split_once(' ')?;
            encoding
                .split('/')
                .next()?
                .eq_ignore_ascii_case(codec)
                .then_some(pt)
        })
        .collect();
    if preferred.is_empty() {
        return answer.to_string();
    }
    let repairs: Vec<&str> = answer
        .lines()
        .filter_map(|line| {
            let (pt, params) = line.strip_prefix("a=fmtp:")?.split_once(' ')?;
            params
                .split(';')
                .any(|param| {
                    param
                        .trim()
                        .strip_prefix("apt=")
                        .is_some_and(|apt| preferred.contains(&apt))
                })
                .then_some(pt)
        })
        .collect();
    let Some((answer_line, tail)) = answer.split_once('\n') else {
        return answer.to_string();
    };
    let parts: Vec<_> = answer_line.split_whitespace().collect();
    if parts.len() < 4 {
        return answer.to_string();
    }
    let mut payloads = parts[3..].to_vec();
    payloads.sort_by_key(|pt| {
        if preferred.contains(pt) {
            0
        } else if repairs.contains(pt) {
            1
        } else {
            2
        }
    });
    let mut result = parts[..3].join(" ");
    for pt in payloads {
        result.push(' ');
        result.push_str(pt);
    }
    result.push_str(eol(answer));
    result.push_str(tail);
    result
}

#[cfg(test)]
mod codec_order_tests {
    use super::*;
    #[test]
    fn prefer_negotiated_audio_red_without_changing_its_opus_association() {
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 109 112 0\r\na=mid:4\r\na=recvonly\r\na=rtpmap:109 opus/48000/2\r\na=rtpmap:112 red/48000/2\r\na=fmtp:112 109/109\r\n";
        let preferred = prioritize_publisher_codec(audio, "audio/red");
        assert!(preferred.starts_with("m=audio 9 UDP/TLS/RTP/SAVPF 112 109 0\r\n"));
        assert_eq!(
            preferred.split_once('\n').unwrap().1,
            audio.split_once('\n').unwrap().1
        );
        assert_eq!(prioritize_publisher_codec(audio, "video/red"), audio);
        let plain = "m=audio 9 UDP/TLS/RTP/SAVPF 109\r\na=rtpmap:109 opus/48000/2\r\n";
        assert_eq!(prioritize_publisher_codec(plain, "audio/red"), plain);
    }

    #[test]
    fn add_track_primary_codec_wins_without_adding_codecs_or_changing_parameters() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98 99\r\na=mid:8\r\na=recvonly\r\na=rtpmap:96 VP8/90000\r\na=rtpmap:98 VP9/90000\r\na=fmtp:99 apt=98\r\n";
        let out = prioritize_publisher_codec(answer, "video/vp9");
        assert!(out.starts_with("m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 97\r\n"));
        assert_eq!(
            out.split_once('\n').unwrap().1,
            answer.split_once('\n').unwrap().1
        );
        assert_eq!(prioritize_publisher_codec(&out, "video/VP9"), out);
        assert_eq!(prioritize_publisher_codec(answer, "video/av1"), answer);
        assert_eq!(prioritize_publisher_codec(answer, "audio/opus"), answer);
    }

    #[test]
    fn audio_red_pts_names_only_chain_types_bound_to_an_audio_codec() {
        // Two spellings of the same claim: the RFC 2198 block list str0m, Chrome and
        // pion write, and the `apt=` binding. Both name opus at 111.
        let answer = "m=audio 9 UDP/TLS/RTP/SAVPF 111 63 64 65 66 67\r\na=mid:0\r\n\
a=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=10;useinbandfec=1\r\n\
a=rtpmap:63 red/48000/2\r\na=fmtp:63 111/111\r\n\
a=rtpmap:64 red/48000/2\r\n\
a=rtpmap:65 red/48000/2\r\na=fmtp:65 apt=112\r\n\
a=rtpmap:66 red/48000/2\r\na=fmtp:66 64/64\r\n\
a=rtpmap:67 red/48000/2\r\na=fmtp:67 interleaved=111\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96 98\r\na=mid:1\r\n\
a=rtpmap:96 VP8/90000\r\na=rtpmap:98 red/90000\r\na=fmtp:98 96/96\r\n";
        // PT 64 has no parameters at all, 65 names a payload type the section never
        // maps, 66 protects a chain rather than a codec, 67 only uses 111 as the value
        // of an unrelated key, and the video line's chain is not an audio one.
        assert_eq!(audio_red_pts(answer), vec![("0".to_string(), 63u8)]);
        // Nothing is hardcoded to a PT number or to the first m-line.
        let renamed = answer
            .replace("a=mid:0", "a=mid:vgh")
            .replace("63", "122")
            .replace("a=fmtp:122 111/111", "a=fmtp:122 apt=111");
        assert_eq!(audio_red_pts(&renamed), vec![("vgh".to_string(), 122u8)]);
        assert_eq!(audio_red_pts("v=0\r\n"), Vec::new());
    }

    #[test]
    fn audio_red_pts_reports_each_audio_line_that_advertises_a_chain() {
        let sdp = "m=audio 9 UDP/TLS/RTP/SAVPF 111 63\r\na=mid:a\r\n\
a=rtpmap:111 opus/48000/2\r\na=fmtp:63 111/111\r\na=rtpmap:63 red/48000/2\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111 122\r\na=mid:b\r\n\
a=rtpmap:111 opus/48000/2\r\na=rtpmap:122 red/48000/2\r\na=fmtp:122 apt=111\r\n";
        // Two subscriber audio lines, each naming its own chain type on its own mid:
        // the record must stay per-line, and the same PT number on both is not merged.
        assert_eq!(
            audio_red_pts(sdp),
            vec![("a".to_string(), 63u8), ("b".to_string(), 122u8)]
        );
    }
}

// ---------------------------------------------------------------------------
// FlexFEC-03 answer negotiation (SPEC-0079 U1d)
// ---------------------------------------------------------------------------

/// `protoCodecs.FlexFEC03CodecParameters` (protocol `codecs/codecs.go:177-187`), the only
/// repair codec Go registers for a publisher (`pkg/rtc/mediaengine.go:140-147`). pion writes
/// the answer's `a=rtpmap` from this entry, not from the offer, while the payload type stays
/// the offerer's (measured: Chrome's 53 answers as `53`, not the registry's 115).
const FLEXFEC03_RTPMAP: &str = "flexfec-03/90000";

/// `SDPFmtpLine` of the same registry entry. Go never parses or enforces `repair-window`
/// (`pkg/sfu/flexfec/decoder.go` fixes the window), so it only participates in the match.
const FLEXFEC03_PARAMS: [(&str, &str); 1] = [("repair-window", "10000000")];

/// An offered repair codec that survives the match, with the attribute text Go echoes.
pub(crate) struct FlexFecOffer {
    pt: String,
    fmtp: Option<String>,
    fb: Vec<String>,
}

/// One `a=rtpmap` body as `(encoding name, clock rate, channel count)`.
fn rtpmap_body(line: &str) -> Option<(&str, &str, u32, u32)> {
    let (pt, enc) = line.strip_prefix("a=rtpmap:")?.split_once(' ')?;
    let mut parts = enc.split('/');
    let name = parts.next()?;
    let clock = parts.next().unwrap_or("0").parse().unwrap_or(0);
    let channels = parts.next().unwrap_or("0").parse().unwrap_or(0);
    Some((pt, name, clock, channels))
}

/// pion `internal/fmtp/fmtp.go:91-105 paramsEqual`, reached through
/// `codecParametersFuzzySearchParsed` (`rtpcodec.go:161-192`): a parameter conflicts only when
/// the same key is present on both sides with a different value (compared with
/// `strings.EqualFold`). Measured against Go v1.14.1: a missing `repair-window` and an extra
/// `apt=98` both match, `repair-window=1000` does not.
fn flexfec_params_conflict(params: &str) -> bool {
    split_params(params).any(|(k, v)| {
        FLEXFEC03_PARAMS
            .iter()
            .any(|(key, want)| k.eq_ignore_ascii_case(key) && !v.eq_ignore_ascii_case(want))
    })
}

/// The video payload types an offer maps to flexfec-03 and the registry would accept, in
/// m-line order. Clock-rate and channel equality follow pion's "zero matches anything"
/// `ClockRateEqual`/`ChannelsEqual`; an unparsable rate is not a zero.
fn offered_flexfec(section: &str) -> Vec<FlexFecOffer> {
    let lines: Vec<&str> = section
        .lines()
        .map(|l| l.trim_end_matches(['\r', '\n']))
        .collect();
    let Some(m_line) = lines.iter().find(|l| l.starts_with("m=video")) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for pt in m_line.split_whitespace().skip(3) {
        let mapped = lines.iter().any(|l| {
            rtpmap_body(l).is_some_and(|(cand, name, clock, channels)| {
                cand == pt
                    && name.eq_ignore_ascii_case("flexfec-03")
                    && (clock == 0 || clock == 90000)
                    && channels == 0
            })
        });
        if !mapped {
            continue;
        }
        let conflicting = lines.iter().any(|l| {
            l.strip_prefix(&format!("a=fmtp:{pt} "))
                .is_some_and(|p| !p.trim().is_empty() && flexfec_params_conflict(p))
        });
        if conflicting {
            continue;
        }
        let fmtp = lines
            .iter()
            .find_map(|l| l.strip_prefix(&format!("a=fmtp:{pt} ")))
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string);
        let fb = lines
            .iter()
            .filter_map(|l| l.strip_prefix(&format!("a=rtcp-fb:{pt} ")))
            .map(str::to_string)
            .collect();
        out.push(FlexFecOffer {
            pt: pt.to_string(),
            fmtp,
            fb,
        });
    }
    out
}

/// Add the offered repair codecs to a receiving video answer section the way pion orders them:
/// the payload type follows the last non-`rtx` type of the m-line and its block
/// (`a=rtpmap`, then `a=fmtp`, then each `a=rtcp-fb`) follows that codec's block
/// (measured Go answer `98 96 53 97 99`, with the block between VP8 and the rtx types).
/// Returns `None` when there is nothing to add or the section already negotiated flexfec-03.
pub(crate) fn negotiate_flexfec(section: &str, offer: &str) -> Option<String> {
    if section_kind(section) != Some("video") {
        return None;
    }
    let accepted = offered_flexfec(offer);
    if accepted.is_empty() {
        return None;
    }
    // Keep each line with its own ending so the munged section cannot grow or lose a
    // trailing newline relative to str0m's answer.
    let mut lines: Vec<(String, &str)> = Vec::new();
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        lines.push((body.to_string(), &line[body.len()..]));
    }
    let mimes: std::collections::HashMap<String, String> = lines
        .iter()
        .filter_map(|(l, _)| rtpmap_body(l))
        .map(|(pt, name, _, _)| (pt.to_string(), name.to_string()))
        .collect();
    if mimes.values().any(|n| n.eq_ignore_ascii_case("flexfec-03")) {
        return None;
    }
    let first = lines.iter().position(|(l, _)| l.starts_with("m=video"))?;
    let m_line = lines[first].0.clone();
    let parts: Vec<&str> = m_line.split_whitespace().collect();
    if parts.len() < 4 {
        return None;
    }
    // Anchor on the last non-repair payload type: the repair codec Go registers follows the
    // real video codecs, never the RTX types listed after them.
    let anchor = parts
        .iter()
        .enumerate()
        .skip(3)
        .filter(|(_, pt)| {
            !mimes
                .get(**pt)
                .is_some_and(|n| n.eq_ignore_ascii_case("rtx"))
        })
        .map(|(i, _)| i)
        .next_back()?;
    let anchor_pt = parts[anchor].to_string();
    let mut rebuilt: Vec<&str> = parts[..=anchor].to_vec();
    rebuilt.extend(accepted.iter().map(|a| a.pt.as_str()));
    rebuilt.extend(parts[anchor + 1..].iter().copied());
    lines[first].0 = rebuilt.join(" ");

    // The block goes after the anchor codec's last own attribute line.
    let owns = |line: &str| {
        line.starts_with(&format!("a=rtpmap:{anchor_pt} "))
            || line.starts_with(&format!("a=fmtp:{anchor_pt} "))
            || line.starts_with(&format!("a=rtcp-fb:{anchor_pt} "))
    };
    let block_end = lines
        .iter()
        .enumerate()
        .skip(first + 1)
        .filter(|(_, (l, _))| owns(l))
        .map(|(i, _)| i)
        .next_back();
    let at = block_end.map_or(first + 1, |i| i + 1);
    let nl = eol(section);
    let mut out = String::with_capacity(section.len() + 64);
    for (i, (line, ending)) in lines.iter().enumerate() {
        out.push_str(line);
        out.push_str(if ending.is_empty() { nl } else { ending });
        if i == at - 1 {
            for a in &accepted {
                out.push_str(&format!("a=rtpmap:{} {}", a.pt, FLEXFEC03_RTPMAP));
                out.push_str(nl);
                if let Some(fmtp) = &a.fmtp {
                    out.push_str(&format!("a=fmtp:{} {}", a.pt, fmtp));
                    out.push_str(nl);
                }
                for fb in &a.fb {
                    out.push_str(&format!("a=rtcp-fb:{} {}", a.pt, fb));
                    out.push_str(nl);
                }
            }
        }
    }
    Some(out)
}

#[cfg(test)]
mod flexfec_answer_tests {
    use super::*;

    fn video_offer(extra: &str) -> String {
        format!(
            "m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 97 53\r\na=mid:1\r\na=sendonly\r\n\
             a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=0\r\na=rtpmap:99 rtx/90000\r\n\
             a=fmtp:99 apt=98\r\na=rtpmap:96 VP8/90000\r\na=rtpmap:97 rtx/90000\r\n\
             a=fmtp:97 apt=96\r\n{extra}"
        )
    }

    fn answer() -> String {
        "m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 97\r\na=mid:1\r\na=recvonly\r\n\
         a=rtpmap:98 VP9/90000\r\na=rtcp-fb:98 nack\r\na=fmtp:98 profile-id=0\r\n\
         a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\na=rtpmap:96 VP8/90000\r\n\
         a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n"
            .to_string()
    }

    fn mline(text: &str) -> &str {
        text.lines().next().unwrap()
    }

    #[test]
    fn offered_pt_is_reused_and_the_block_follows_the_last_non_rtx_codec() {
        let offer = video_offer(
            "a=rtpmap:53 flexfec-03/90000\r\na=rtcp-fb:53 transport-cc\r\n\
             a=fmtp:53 repair-window=10000000\r\n",
        );
        let out = negotiate_flexfec(&answer(), &offer).expect("negotiated");
        assert_eq!(mline(&out), "m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 53 97");
        let lines: Vec<&str> = out.lines().map(|l| l.trim_end()).collect();
        let at = lines.iter().position(|l| *l == "a=rtpmap:53 flexfec-03/90000").unwrap();
        // rtpmap, then the echoed fmtp, then the echoed feedback, before the first rtx block.
        assert_eq!(lines[at - 1], "a=rtpmap:96 VP8/90000");
        assert_eq!(lines[at + 1], "a=fmtp:53 repair-window=10000000");
        assert_eq!(lines[at + 2], "a=rtcp-fb:53 transport-cc");
        assert_eq!(lines[at + 3], "a=rtpmap:97 rtx/90000");
        // Only the m-line changes and three lines appear: nothing else of str0m's answer moves.
        let added = [
            "a=rtpmap:53 flexfec-03/90000",
            "a=fmtp:53 repair-window=10000000",
            "a=rtcp-fb:53 transport-cc",
        ];
        let base = answer();
        let kept: Vec<&str> = out
            .lines()
            .map(str::trim_end)
            .filter(|l| !added.contains(l) && !l.starts_with("m=video"))
            .collect();
        let want: Vec<&str> = base
            .lines()
            .map(str::trim_end)
            .filter(|l| !l.starts_with("m=video"))
            .collect();
        assert_eq!(kept, want);
        assert_eq!(out.lines().count(), base.lines().count() + added.len());
    }

    #[test]
    fn fmtp_and_feedback_are_echoed_verbatim_or_omitted() {
        // Measured `flexfec-nofmtp`: no parameters of its own means no a=fmtp line at all,
        // and the registry's transport-cc feedback is never injected.
        let out = negotiate_flexfec(&answer(), &video_offer("a=rtpmap:53 flexfec-03/90000\r\n"))
            .expect("negotiated");
        assert!(out.contains("a=rtpmap:53 flexfec-03/90000"));
        assert!(!out.contains("a=fmtp:53"));
        assert!(!out.contains("a=rtcp-fb:53"));
        // Measured `flexfec-unknown-apt`: an extra apt= is the offerer's text, kept as written.
        let out = negotiate_flexfec(
            &answer(),
            &video_offer("a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 apt=98;repair-window=10000000\r\n"),
        )
        .expect("negotiated");
        assert!(out.contains("a=fmtp:53 apt=98;repair-window=10000000"));
    }

    #[test]
    fn a_conflicting_shared_parameter_rejects_the_codec() {
        // Measured `flexfec-small-window`: repair-window exists on both sides with a
        // different value, so pion's match fails and the answer never carries the codec.
        let offer = video_offer("a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 repair-window=1000\r\n");
        assert_eq!(negotiate_flexfec(&answer(), &offer), None);
        // Case-folded comparison, so the registry value spelled differently still matches.
        let offer = video_offer("a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 REPAIR-WINDOW=10000000\r\n");
        assert!(negotiate_flexfec(&answer(), &offer).is_some());
    }

    #[test]
    fn other_repair_codecs_and_clock_mismatches_are_not_negotiated() {
        // Measured `ulpfec-only`: RFC 5109 ulpfec is not the flexfec-03 clause.
        let offer = video_offer("a=rtpmap:53 ulpfec/90000\r\n");
        assert_eq!(negotiate_flexfec(&answer(), &offer), None);
        // pion's mime+clock match has no fuzziness for a different clock rate.
        let offer = video_offer("a=rtpmap:53 flexfec-03/45000\r\n");
        assert_eq!(negotiate_flexfec(&answer(), &offer), None);
        // Channels make it a different codec too (pion ChannelsEqual).
        let offer = video_offer("a=rtpmap:53 flexfec-03/90000/2\r\n");
        assert_eq!(negotiate_flexfec(&answer(), &offer), None);
        // A payload type listed in the m-line but never mapped is not a codec.
        assert_eq!(negotiate_flexfec(&answer(), &video_offer("")), None);
    }

    #[test]
    fn registration_is_idempotent_and_repairs_only_video() {
        let offer = video_offer("a=rtpmap:53 flexfec-03/90000\r\n");
        let once = negotiate_flexfec(&answer(), &offer).expect("negotiated");
        assert_eq!(negotiate_flexfec(&once, &offer), None);
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\n";
        assert_eq!(negotiate_flexfec(audio, &offer), None);
        // A section with only repair types has nothing to anchor on.
        let rtx_only = "m=video 9 UDP/TLS/RTP/SAVPF 99\r\na=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n";
        assert_eq!(negotiate_flexfec(rtx_only, &offer), None);
    }

    #[test]
    fn multiple_offered_repair_types_all_survive_in_offer_order() {
        let offer = video_offer(
            "a=rtpmap:115 flexfec-03/90000\r\na=rtpmap:53 flexfec-03/90000\r\n",
        );
        let offer = offer.replace("98 99 96 97 53", "98 99 96 97 53 115");
        let out = negotiate_flexfec(&answer(), &offer).expect("negotiated");
        assert_eq!(
            mline(&out),
            "m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 53 115 97"
        );
    }
}

/// Go `fecPairsFromSDP` (`pkg/rtc/transport.go:3716-3742`): every
/// `a=ssrc-group:FEC-FR <media ssrc> <fec ssrc>` of a remote description, as
/// `(fec, protected media)` pairs in document order. The semantic token is compared exactly,
/// a group must have precisely three whitespace-separated fields, and an unparsable SSRC is
/// warned about and skipped rather than failing the description.
pub(crate) fn fec_fr_pairs(sdp: &str) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    for line in sdp.lines() {
        let Some(value) = line.trim_end_matches(['\r', '\n']).strip_prefix("a=ssrc-group:") else {
            continue;
        };
        let fields: Vec<&str> = value.split_whitespace().collect();
        if fields.len() != 3 || fields[0] != "FEC-FR" {
            continue;
        }
        // `strconv.ParseUint(fields[1], 10, 32)` then `fields[2]`, each `continue`-ing on error.
        let Ok(base) = fields[1].parse::<u32>() else {
            tracing::warn!(ssrc = fields[1], "failed to parse SSRC");
            continue;
        };
        let Ok(fec) = fields[2].parse::<u32>() else {
            tracing::warn!(ssrc = fields[2], "failed to parse SSRC");
            continue;
        };
        out.push((fec, base));
    }
    out
}

/// pion `sdp.TransportCCURI` (`pion/sdp/v3@v3.0.20/extmap.go:21`).
const TRANSPORT_CC_URI: &str =
    "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01";
/// pion `sdp.ABSSendTimeURI` (`pion/sdp/v3@v3.0.20/extmap.go:20`).
const ABS_SEND_TIME_URI: &str = "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time";

/// One FlexFEC-03 repair flow, resolved with the per-section facts a decoder needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FecFlowDecl {
    /// The repair SSRC (`a=ssrc-group:FEC-FR <media> <fec>`, third field).
    pub repair: u32,
    /// The protected media SSRC (second field).
    pub media: u32,
    /// The negotiated flexfec-03 payload type of the section, which Go gates every repair on
    /// (`pkg/sfu/buffer/buffer_base.go:359-365`, `:1155-1160`).
    pub payload_type: u8,
    /// The extension ids the sender writes after generating FEC, in section order
    /// (`pkg/sfu/buffer/buffer_base.go:392-393`).
    pub mutable_ext_ids: Vec<u8>,
}

/// The repair flows of a remote description, in document order.
///
/// Go pairs streams from the SDP text alone (`pkg/rtc/transport.go:3716-3742`) but resolves the
/// payload type and the mutable extension ids per receiving track from the negotiated
/// `RTPParameters` (`pkg/sfu/buffer/buffer_base.go:359-365`, `:381-394`). Those parameters come
/// from the media section the track belongs to, so both are read from the section that carries
/// the `a=ssrc-group:FEC-FR` line here. A section without an accepted flexfec-03 codec yields no
/// flow: Go leaves `fecPayloadType` at 0, `maybeCreateFECDecoderLocked` never builds a decoder
/// and the repair stream stays undecoded (`pkg/sfu/buffer/buffer_base.go:1063-1070`).
///
/// `consolidated` is the single-peer-connection publisher leg (Go's `getPublisherConfig(true)`,
/// `pkg/rtc/config.go:150-172`): only that registration list carries `abs-send-time`, so on a WHIP
/// or dual-PC publisher leg the mutable set is transport-wide congestion control alone.
pub(crate) fn fec_flows(sdp: &str, consolidated: bool) -> Vec<FecFlowDecl> {
    let mut out = Vec::new();
    for section in split_sections(sdp).1 {
        if section_kind(section) != Some("video") {
            continue;
        }
        let groups: Vec<(u32, u32)> = section
            .lines()
            .filter_map(|l| l.trim_end_matches(['\r', '\n']).strip_prefix("a=ssrc-group:"))
            .filter_map(|value| {
                let fields: Vec<&str> = value.split_whitespace().collect();
                if fields.len() != 3 || fields[0] != "FEC-FR" {
                    return None;
                }
                let media = fields[1].parse::<u32>().ok()?;
                let repair = fields[2].parse::<u32>().ok()?;
                Some((media, repair))
            })
            .collect();
        if groups.is_empty() {
            continue;
        }
        let Some(payload_type) = offered_flexfec(section)
            .first()
            .and_then(|o| o.pt.parse::<u8>().ok())
        else {
            continue;
        };
        let mutable_ext_ids = fec_mutable_ids(section, consolidated);
        for (media, repair) in groups {
            out.push(FecFlowDecl {
                repair,
                media,
                payload_type,
                mutable_ext_ids: mutable_ext_ids.clone(),
            });
        }
    }
    out
}

/// The `a=extmap:` ids of a section for the two URIs Go collects as mutable, in listing order.
/// The URI comparison is exact because Go's `switch ext.URI` matches the pion constants verbatim,
/// and the ids are only ever a set for the decoder (`SetMutableExtensionIDs` stores the list it
/// zeroes with), so Go's randomized map iteration order is not observable.
fn fec_mutable_ids(section: &str, consolidated: bool) -> Vec<u8> {
    let mut ids = Vec::new();
    for line in section.lines() {
        // `a=extmap:<id>[/<direction>] <uri>`; pion ignores the direction suffix.
        let Some(rest) = line.trim_end_matches(['\r', '\n']).strip_prefix("a=extmap:") else {
            continue;
        };
        let Some((id, rest)) = rest.split_once(' ') else {
            continue;
        };
        let id = id.split('/').next().unwrap_or(id);
        let Some(uri) = rest.split_whitespace().next() else {
            continue;
        };
        let keep = uri == TRANSPORT_CC_URI || (consolidated && uri == ABS_SEND_TIME_URI);
        if keep && let Ok(id) = id.parse::<u8>() {
            ids.push(id);
        }
    }
    ids
}

#[cfg(test)]
mod fec_pair_tests {
    use super::*;

    #[test]
    fn only_a_three_field_fec_fr_group_declares_a_pair() {
        let sdp = "m=video 9 UDP/TLS/RTP/SAVPF 96 53\r\n\
a=ssrc-group:FEC-FR 3056252050 1229968511\r\n\
a=ssrc-group:FID 3056252050 4269592041\r\n\
a=ssrc-group:FEC-FR 3056252050\r\n\
a=ssrc-group:FEC-FR 3056252050 1229968511 999\r\n\
a=ssrc-group:fid 1 2\r\n\
a=ssrc-group:FEC-FR 1 2\r\n";
        // The FID carrier of the same pair of SSRCs is a different semantic token, a short or a
        // long group is not the clause, and the token comparison is case-sensitive.
        assert_eq!(
            fec_fr_pairs(sdp),
            vec![(1229968511, 3056252050), (2, 1)]
        );
    }

    #[test]
    fn an_unparsable_ssrc_skips_the_group_like_go_warns() {
        // Measured `flexfec-unparseable`: negotiation still happens, the binding does not.
        assert_eq!(
            fec_fr_pairs("a=ssrc-group:FEC-FR 3056252050 notanumber\r\n"),
            Vec::new()
        );
        assert_eq!(fec_fr_pairs("a=ssrc-group:FEC-FR x 1\r\n"), Vec::new());
        // Outside u32 range is a parse failure for `ParseUint(.., 10, 32)` too.
        assert_eq!(fec_fr_pairs("a=ssrc-group:FEC-FR 4294967296 1\r\n"), Vec::new());
        // Whitespace-separated, so a tab or trailing spaces are not a fourth field.
        assert_eq!(fec_fr_pairs("a=ssrc-group:FEC-FR\t7\t8 \r\n"), vec![(8, 7)]);
    }

    const TWCC: &str =
        "a=extmap:3 http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01\r\n";
    const ABS: &str = "a=extmap:4 http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time\r\n";
    const FLEXFEC: &str = "a=rtpmap:119 flexfec-03/90000\r\n";

    /// A session part plus an audio and a video section, where only the video one is offered a
    /// repair codec. `extra` supplies the video section's remaining attribute lines.
    fn publisher_section(extra: &str) -> String {
        let mut s = String::from("v=0\r\n");
        s.push_str("m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n");
        s.push_str(TWCC);
        s.push_str("a=ssrc-group:FEC-FR 1001 2001\r\n");
        s.push_str("m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 119\r\n");
        s.push_str("a=mid:1\r\n");
        s.push_str("a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=0\r\n");
        s.push_str("a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n");
        s.push_str("a=rtpmap:96 VP8/90000\r\n");
        s.push_str(extra);
        s
    }

    #[test]
    fn a_flow_takes_its_payload_type_and_mutable_ids_from_its_own_section() {
        let sdp = publisher_section(&format!(
            "{TWCC}{ABS}{FLEXFEC}a=ssrc-group:FEC-FR 3056252050 1229968511\r\n"
        ));
        // The audio section's group is not a repair flow, and the video group resolves against the
        // video section's attributes rather than the session or the audio extmap ids.
        assert_eq!(
            fec_flows(&sdp, true),
            vec![FecFlowDecl {
                repair: 1229968511,
                media: 3056252050,
                payload_type: 119,
                mutable_ext_ids: vec![3, 4],
            }]
        );
    }

    #[test]
    fn flexfec_pt_follows_m_line_order_and_abs_send_time_is_consolidated_only() {
        // pion builds `RTPParameters.Codecs` in `MediaName.Formats` order (`sdp.go:1131`) and Go
        // takes the first flexfec-03 of that list, so 119 wins although 120 is declared first.
        let mut sdp = String::from("m=video 9 UDP/TLS/RTP/SAVPF 98 119 120\r\na=mid:0\r\n");
        sdp.push_str("a=rtpmap:120 flexfec-03/90000\r\n");
        sdp.push_str("a=rtpmap:119 flexfec-03/90000\r\n");
        sdp.push_str("a=rtpmap:98 VP9/90000\r\n");
        sdp.push_str(TWCC);
        sdp.push_str(ABS);
        sdp.push_str("a=ssrc-group:FEC-FR 5 6\r\n");
        assert_eq!(
            fec_flows(&sdp, true)[0].payload_type,
            119,
            "the first offered type in m-line order is the negotiated one"
        );
        // A WHIP or dual-PC publisher leg never registers abs-send-time
        // (`pkg/rtc/config.go:192-201`), so only the transport-wide sequence number is zeroed.
        assert_eq!(fec_flows(&sdp, false)[0].mutable_ext_ids, vec![3]);
    }

    #[test]
    fn no_flow_without_an_accepted_repair_codec() {
        // A mapping the registry rejects (wrong clock rate) leaves Go with `fecPayloadType == 0`:
        // the pair is recorded by `SetFECPair` but no decoder is ever created.
        let wrong_rate = publisher_section(&format!(
            "{TWCC}a=rtpmap:119 flexfec-03/45000\r\na=ssrc-group:FEC-FR 5 6\r\n"
        ));
        assert_eq!(fec_flows(&wrong_rate, true), Vec::new());
        // A group with no flexfec mapping in its section at all is equally inert.
        let bare = publisher_section(&format!("{TWCC}a=ssrc-group:FEC-FR 5 6\r\n"));
        assert_eq!(fec_flows(&bare, true), Vec::new());
        // A repair type outside the m-line format list is not negotiated either.
        let unlisted = publisher_section(&format!(
            "{TWCC}a=rtpmap:60 flexfec-03/90000\r\na=ssrc-group:FEC-FR 5 6\r\n"
        ));
        assert_eq!(fec_flows(&unlisted, true), Vec::new());
        // Only the exact pion URI counts: an `https` scheme is a different extension for Go.
        let odd = publisher_section(
            "a=rtpmap:119 flexfec-03/90000\r\n\
             a=extmap:3 https://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01\r\n\
             a=extmap:4 urn:ietf:params:rtp-hdrext:sdes:mid\r\n\
             a=ssrc-group:FEC-FR 5 6\r\n",
        );
        assert_eq!(fec_flows(&odd, true)[0].mutable_ext_ids, Vec::<u8>::new());
    }
}
