//! Text-level SDP helpers. str0m owns SDP generation; these helpers only read
//! attributes str0m does not expose and apply the few rewrites LiveKit clients
//! depend on (opus fmtp §9.1, `sprop-stereo` §9.2, msid §10, idle sections).
//!
//! Everything works on whole lines and preserves each line's own ending (CRLF from
//! str0m, but LF-only input is tolerated). Sections start at a line beginning with
//! `m=`; everything before the first one is the session part.

use str0m::format::{Codec, CodecConfig, CodecSpec, FormatParams, PayloadParams};
use str0m::media::{Frequency, Pt};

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

/// Go resolves an `actpass` offer against its configured answering role, and that role is a
/// client-info policy: `transport.go:465-467` pins pion to `DTLSRoleServer` only when
/// `ClientInfo.SupportsAnswerDTLSRoleServer()` (`clientinfo.go:128-131`), so an UNKNOWN or ESP32
/// publisher is answered `a=setup:active` (`transport_test.go:1369-1413`). str0m always takes
/// Passive for `actpass` (`vendor/str0m/src/change/sdp.rs:770-788`) and has no answering-role knob,
/// so for those clients the attribute the engine reads is flipped: inverting `passive` yields
/// `Active`, which is what the answer then renders. An explicit peer role is left alone because
/// pion mirrors it regardless of the configured answering role.
pub(crate) fn flip_actpass_for_active_answer(sdp: &str) -> String {
    let mut out = String::with_capacity(sdp.len());
    for line in sdp.split_inclusive('\n') {
        let body = strip_eol(line);
        match body.split_once(':') {
            Some((name, value))
                if name.eq_ignore_ascii_case("a=setup")
                    && value.eq_ignore_ascii_case("actpass") =>
            {
                out.push_str(name);
                out.push_str(":passive");
                out.push_str(&line[body.len()..]);
            }
            _ => out.push_str(line),
        }
    }
    out
}

/// Aligns an answer with the attributes pion writes, session part and sections.
///
/// * `a=ice-options` never appears: pion writes it only when
///   `OfferAnswerOptions.ICETricklingSupported` is set (`peerconnection.go:993-995`) or the engine's
///   renomination setting is on (`:996-998`), and LiveKit passes `nil` options at every answer site
///   (`pkg/rtc/transport.go:1858`, `:2094`, `:3012`) and never enables renomination.
/// * `a=msid` survives only where the answer sends: pion writes it inside the loop over the
///   section's send parameters, after skipping a nil sender or a sender without a track
///   (`sdp.go:455-514`). str0m instead echoes the offerer's identity onto a receiving section, which
///   has no Go counterpart. An assigned send section keeps the identity `rewrite_msid` wrote.
/// * `a=rtcp-rsize` follows `a=rtcp-mux`: `addTransceiverSDP` writes the two back to back for every
///   audio/video section (`sdp.go:560-561`) while `addDataMediaSection` (`:388-391`) writes neither.
/// * `a=msid-semantic` names `WMS *`, not the stream: `generateMatchedSDP` appends the attribute
///   after building the session description (`peerconnection.go:3280`, the offer path is `:3156`), so
///   the offerer's own value is never carried over. str0m echoes it.
/// * `a=extmap-allow-mixed` is an echo of the *session part* of the offer:
///   `peerconnection.go:3297` reads it through `isExtMapAllowMixedSet` (`sdp.go:1223-1231`), which
///   only walks `desc.Attributes`, and `populateSDP` re-emits it at session level (`sdp.go:809-811`).
///   A media-level attribute in the offer therefore does not survive, and str0m's unconditional
///   answer line is wrong for the offers that omit it at session level. `offer` is the SDP being
///   answered.
/// * `o=` uses the dash username: `sdp.NewJSEPSessionDescription` fixes
///   `Origin.Username = "-"` and the unicast address to `0.0.0.0`
///   (`pion/sdp/v3@v3.0.20/jsep.go:69-90`), while str0m identifies itself there. The session id and
///   version are left alone: pion takes them from `updateSDPOrigin` (`sdp.go:1199-1212`), which is a
///   per-connection counter this text pass has no state for.
///
/// * `a=fingerprint` is a session attribute: `populateSDP` writes it in the session part
///   (`sdp.go:720-724`, `:799-802`) while a section only gets one through `addTransceiverSDP`'s loop
///   over `dtlsFingerprints` (`sdp.go:654-656`), which is empty unless the engine enabled media-level
///   fingerprints. LiveKit never calls `SetSDPMediaLevelFingerprints`, so every pion answer carries
///   exactly one session-level line. str0m writes one per m-line
///   (`change/sdp.rs` `media_attributes`) from the single local DTLS certificate, so the first line is
///   hoisted and the rest dropped. Without a session part to receive it the sections are left alone,
///   rather than emitting an answer that names no fingerprint at all.
/// * `a=end-of-candidates` closes the section that owns the candidates: `populateLocalCandidates`
///   only ever touches `MediaDescriptions[0]` (`sdp.go:428-433`) and
///   `addCandidatesToMediaDescriptions` writes the attribute once
///   `iceGatheringState == ICEGatheringStateComplete` (`sdp.go:347-356`). The Go WHIP answer comes
///   from `CurrentLocalDescription()` after `<-webrtc.GatheringCompletePromise(t.pc)`
///   (`pkg/rtc/transport.go:1868`), so it always closes the list; the WS answer site (`:3012`) does
///   not wait, so its answer is still gathering. `gathering_complete` is the caller's equivalent.
/// * `a=group:BUNDLE` and the m-line ports follow the *offer's* group attribute:
///   `generateMatchedSDP` reads it with `groupValue, _ := remoteDescription.parsed.Attribute(
///   sdp.AttrKeyGroup)` (`peerconnection.go:3457-3461`) and hands the tag list to
///   `bundleMatchFromRemote` (`sdp.go:685-695`), which treats a *missing* attribute as a non-nil empty
///   list. Every section then fails `bundleMatch`, so `populateSDP` zeroes its port (`sdp.go:781-786`)
///   and `bundleCount` stays 0, which suppresses the answer's own group line (`sdp.go:818-820`).
///   str0m handles explicit subsets. For a missing group we undo the shared
///   transport group added to the parser copy by bundle_group_for_parser.
///   A group line that ends up naming no mid — every bundled section rejected — is dropped for the same
///   `bundleCount == 0` reason.
/// * A media section the engine cannot match anything in is **rejected**, not answered with an empty
///   format list: `addTransceiverSDP` returns before writing any attribute when `getCodecs` yields
///   nothing (`sdp.go:577-604`), so the section pion emits is `m=<kind> 0 UDP/TLS/RTP/SAVPF 0` plus
///   `c=IN IP4 0.0.0.0` and nothing else — no mid, no setup, no ICE credentials, no direction — unless
///   it is `MediaDescriptions[0]`, which still gets the gathered candidates (`sdp.go:428-433`). Because
///   the credentials go with it, an answer whose *only* media sections were rejected names no
///   `a=ice-ufrag` anywhere, and Go's WHIP route then fails its own ETag lookup
///   (`lksdp.ExtractICECredential` → `SetRemoteDescription called with no ice-ufrag` → 503).
/// * An `application` section always names `a=sendrecv`: `addDataMediaSection` chains
///   `.WithPropertyAttribute(RTPTransceiverDirectionSendrecv.String())` (`sdp.go:390`, right after the
///   mid at `:389`, in `addDataMediaSection` at `:361`), independently of the offer's direction and of
///   whether the port was zeroed; the audio/video path takes the direction from the transceiver
///   (`sdp.go:652`). str0m writes no
///   direction line for its data section at all, so any one it does write is replaced in pion's slot
///   (right after `a=mid`) rather than kept.
///
/// * The answered `m=` format list, `a=rtpmap` and `a=rtcp-fb` lines are narrowed to what the offerer
///   listed and asked for, in the offerer's feedback order — `align_answer_codecs`.
///
/// The session part is only rewritten when it is non-empty, so a bare media-section chunk passes
/// through untouched apart from the section rules.
pub(crate) fn align_answer_attributes(sdp: &str, offer: &str, gathering_complete: bool) -> String {
    let (head, sections) = split_sections(sdp);
    let fingerprint = if head.is_empty() {
        None
    } else {
        answer_fingerprint(head, &sections)
    };
    let (offer_head, offer_sections) = split_sections(offer);
    // An offer with nothing to read is not an unbundled offer: without at least one m-line there is no
    // section list whose absence could be expressed as port 0, so the caller keeps the answer as built.
    let unbundled = !offer_sections.is_empty() && !session_names_group(offer_head);
    let mut out = String::with_capacity(sdp.len() + 64);
    if !head.is_empty() {
        out.push_str(&align_session_head(
            head,
            offer_head,
            fingerprint.as_deref(),
            unbundled,
        ));
    }
    for (i, raw) in sections.iter().enumerate() {
        let raw = *raw;
        // The codec list and feedback lines are answered against the offerer's own section, which pion
        // matches by mid; the index is only a fallback for a section that names no mid.
        let offer_section = offer_sections
            .iter()
            .copied()
            .find(|s| matches!(section_mid(raw), Some(m) if section_mid(s) == Some(m)))
            .or_else(|| offer_sections.get(i).copied());
        let narrowed = match offer_section {
            Some(o) => align_answer_codecs(raw, o),
            None => raw.to_string(),
        };
        // Nothing left to answer with is a rejection, not an empty section: pion's no-codec arm hands
        // the session a bare media description (`sdp.go:577-604`) and reports it as unbundled, so it
        // keeps only the `m=` line, the connection info and whatever candidates
        // `populateLocalCandidates` wrote into `MediaDescriptions[0]` (`sdp.go:428-433`).
        let refused = matches!(section_kind(&narrowed), Some("audio") | Some("video"))
            && mline_formats(&narrowed).is_empty();
        let narrowed = if refused {
            reject_mline(&narrowed)
        } else {
            narrowed
        };
        let section = narrowed.as_str();
        let sending = matches!(
            section_direction(section),
            Some("sendonly") | Some("sendrecv")
        );
        let has = |name: &str| section.split_inclusive('\n').any(|l| strip_eol(l) == name);
        let names_mid = section
            .split_inclusive('\n')
            .any(|l| strip_eol(l).starts_with("a=mid"));
        let add_rsize = has("a=rtcp-mux")
            && !has("a=rtcp-rsize")
            && matches!(section_kind(section), Some("audio") | Some("video"));
        // `addDataMediaSection` names the direction unconditionally, whatever the offer said
        // (`sdp.go:390`), and str0m omits the line for its data section.
        let force_sendrecv = section_kind(section) == Some("application");
        let nl = eol(section);
        for line in section.split_inclusive('\n') {
            let body = strip_eol(line);
            if body.starts_with("a=ice-options")
                || (fingerprint.is_some() && body.starts_with("a=fingerprint"))
                || (!sending && (body == "a=msid" || body.starts_with("a=msid:")))
                || (force_sendrecv && is_direction_line(body))
                || (refused && !rejected_keeps(body))
            {
                continue;
            }
            if unbundled && body.starts_with("m=") {
                out.push_str(&zero_mline_port(line));
                continue;
            }
            out.push_str(line);
            if force_sendrecv && body.starts_with("a=mid") {
                if !line.ends_with('\n') {
                    out.push_str(nl);
                }
                out.push_str("a=sendrecv");
                out.push_str(nl);
            }
            if add_rsize && body == "a=rtcp-mux" {
                if !line.ends_with('\n') {
                    out.push_str(nl);
                }
                out.push_str("a=rtcp-rsize");
                out.push_str(nl);
            }
        }
        if force_sendrecv && !names_mid {
            if !out.ends_with('\n') {
                out.push_str(nl);
            }
            out.push_str("a=sendrecv");
            out.push_str(nl);
        }
        if gathering_complete && i == 0 && !has("a=end-of-candidates") {
            if !out.ends_with('\n') {
                out.push_str(nl);
            }
            out.push_str("a=end-of-candidates");
            out.push_str(nl);
        }
    }
    out
}

/// One of the four `a=` direction attributes (RFC 4566 `media_direction`).
fn is_direction_line(body: &str) -> bool {
    matches!(
        body,
        "a=sendonly" | "a=sendrecv" | "a=recvonly" | "a=inactive"
    )
}

/// Rewrites a section str0m refused into the shape pion rejects with: port 0 and a single
/// pseudo-format `0`, i.e. `sdp.MediaName{Port: 0, Formats: ["0"]}` (`sdp.go:590-596`). The protocol
/// list is left as the engine wrote it; pion hardcodes `UDP/TLS/RTP/SAVPF` there (`:594`), which is the
/// same value this engine writes for every SRTP media section, and no row measures a section offered
/// under another profile.
fn reject_mline(section: &str) -> String {
    let mut out = String::with_capacity(section.len() + 4);
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        let Some(proto) = body
            .strip_prefix("m=")
            .and_then(|rest| rest.split_once(' '))
            .and_then(|(_, tail)| tail.split_whitespace().nth(1))
        else {
            out.push_str(line);
            continue;
        };
        let kind = body
            .strip_prefix("m=")
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap_or_default();
        out.push_str("m=");
        out.push_str(kind);
        out.push_str(" 0 ");
        out.push_str(proto);
        out.push_str(" 0");
        out.push_str(&line[body.len()..]);
    }
    out
}

/// What a rejected section keeps: the `m=` line, the connection info that pion always includes
/// (`sdp.go:597-603`) and the candidate lines of the section that owns them (`sdp.go:428-433`).
fn rejected_keeps(body: &str) -> bool {
    body.starts_with("m=")
        || body.starts_with("c=")
        || body.starts_with("a=candidate")
        || body == "a=end-of-candidates"
}

/// The payload types named by an `m=` line's format list.
fn mline_formats(section: &str) -> Vec<String> {
    let mline = section.split(['\r', '\n']).next().unwrap_or_default();
    mline
        .split_whitespace()
        .skip(3)
        .map(str::to_string)
        .collect()
}

/// `a=rtcp-fb` values declared for one payload type, in the order written.
fn feedback_for(section: &str, pt: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut wildcard = Vec::new();
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        let Some(rest) = body.strip_prefix("a=rtcp-fb:") else {
            continue;
        };
        let (line_pt, value) = match rest.split_once(' ') {
            Some((p, v)) => (p, v),
            None => (rest, ""),
        };
        if line_pt == pt || line_pt == "*" {
            let value = value.split_whitespace().collect::<Vec<_>>().join(" ");
            if line_pt == "*" {
                wildcard.push(value);
            } else {
                out.push(value);
            }
        }
    }
    // pion/sdp buildCodecMap appends wildcard entries after explicit feedback.
    // Only the wildcard pass deduplicates, including against explicit entries.
    for value in wildcard {
        if !out.contains(&value) {
            out.push(value);
        }
    }
    out
}

/// `a=fmtp` value declared for one payload type, verbatim, and whether any line names it at all.
///
/// pion keeps the offered text untouched here: `parseFmtp` stores everything after the payload type
/// as `Codec.Fmtp` (`pion/sdp/v3@v3.0.20/util.go:148-176`), `codecsFromMediaDescription` copies that
/// into `SdpFmtpLine` (`webrtc-pion sdp.go:1163-1172`) and `filterByMatchType` appends the *remote*
/// codec with only its `PayloadType` replaced (`rtptransceiver.go:131-138`), so the answerer never
/// re-serialises or re-orders the parameters.
fn fmtp_for(section: &str, pt: &str) -> (bool, Option<String>) {
    let mut named = false;
    let mut value = None;
    for line in section.split_inclusive('\n') {
        let Some(rest) = strip_eol(line).strip_prefix("a=fmtp:") else {
            continue;
        };
        let (line_pt, text) = match rest.split_once(' ') {
            Some((p, v)) => (p, Some(v.to_string())),
            None => (rest, None),
        };
        if line_pt == pt {
            named = true;
            if value.is_none() {
                value = text;
            }
        }
    }
    (named, value)
}

/// pion answers with *only* payload types the offerer listed, and each answered codec carries the
/// feedback the offerer asked for that the engine also supports, in the offerer's order:
/// `setCodecPreferencesFromRemoteDescription` builds the transceiver's codec list from
/// `codecsFromMediaDescription`, which walks the `m=` format list, and pairs an RTX through
/// `findRTXPayloadType` from that same list (`rtptransceiver.go:106-183`), then `getCodecs` narrows
/// every codec's feedback with `rtcpFeedbackIntersection` (`rtptransceiver.go:96`, `rtpcodec.go:264-276`)
/// and `addTransceiverSDP` writes the result (`sdp.go:637`). str0m filters only the *primary* payload
/// types by the remote list (`change/sdp.rs:1556`) and appends the negotiated `resend`/`red` types
/// whether or not the offerer listed them (`:1560-1570`), and its remote-side flags keep
/// `PayloadParams::new`'s video defaults (`sdp/data.rs:317-437`), which makes that intersection vacuous
/// for everything but transport-cc (`format/payload_params.rs:641-650`).
///
/// The answer's `a=fmtp` text is the offerer's verbatim, and only for video: the matched codec *is* the
/// remote one (`rtptransceiver.go:131-138` replaces only its payload type), `addTransceiverSDP` hands
/// `codec.SDPFmtpLine` to `WithCodec` (`sdp.go:567`), and `WithCodec` emits the line only for a non-empty
/// value (`jsep.go:227`) — so the offer wins in both directions, adding our answer lacks it and deleting
/// a line str0m filled in from its own `FormatParams`. Two exclusions, both from Go's pipeline order:
/// `rewriteOpusFmtp` (`participant_sdp.go:320-404`) runs *after* that echo while our `munge_opus_answer`
/// runs before this munge, so the audio line keeps the usedtx/stereo decision; and an `inactive` section
/// describes an existing transceiver, whose preferences pion does not re-read
/// (`peerconnection.go:1326-1342`), so it keeps the text `restore_inactive_video_bitrate_hints` restored.
/// That call site has no negotiation-round input, so a *live* section renegotiated against an existing
/// transceiver is re-read here too; Go would answer its stored list. Measured scope: one-shot answers.
///
/// `own_feedback` is the answer's own list for a payload type, i.e. the engine table as this transport
/// configured it, so the rewrite never hardcodes a second copy of it. An offer section that names no
/// format list, or whose list shares nothing with the answer, leaves the section alone rather than
/// emitting an `m=` line without formats.
fn align_answer_codecs(section: &str, offer_section: &str) -> String {
    if section_kind(section) != Some("audio") && section_kind(section) != Some("video") {
        return section.to_string();
    }
    let offered = mline_formats(offer_section);
    if offered.is_empty() {
        return section.to_string();
    }
    let answer_formats = mline_formats(section);
    let kept: Vec<String> = answer_formats
        .iter()
        .filter(|pt| offered.iter().any(|o| o == *pt))
        .cloned()
        .collect();
    if kept.is_empty() {
        return section.to_string();
    }
    let kept_fb: Vec<(String, Vec<String>)> = kept
        .iter()
        .map(|pt| {
            let own = feedback_for(section, pt);
            let wanted = feedback_for(offer_section, pt);
            let list = wanted
                .into_iter()
                .filter(|v| own.iter().any(|o| o == v))
                .collect();
            (pt.clone(), list)
        })
        .collect();
    let nl = eol(section);
    let ends_with_eol = section.ends_with('\n');
    let mut out = String::with_capacity(section.len());
    let mut fb_done: Vec<&str> = Vec::new();
    let wants: Vec<(&str, Option<String>)> = if section_kind(section) == Some("video")
        && section_direction(section) != Some("inactive")
    {
        kept.iter()
            .map(|pt| {
                (
                    pt.as_str(),
                    fmtp_for(offer_section, pt).1.filter(|v| !v.is_empty()),
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    let mut fmtp_done: Vec<&str> = Vec::new();
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        if let Some(rest) = body.strip_prefix("a=rtcp-fb:") {
            let (pt, _) = rest.split_once(' ').unwrap_or((rest, ""));
            let Some((_, values)) = kept_fb.iter().find(|(k, _)| k == pt) else {
                continue;
            };
            if fb_done.iter().any(|d| *d == pt) {
                continue;
            }
            fb_done.push(pt);
            for value in values {
                out.push_str("a=rtcp-fb:");
                out.push_str(pt);
                out.push(' ');
                out.push_str(value);
                out.push_str(nl);
            }
            continue;
        }
        if let Some(rest) = body.strip_prefix("a=rtpmap:") {
            let pt = rest.split([' ', ':']).next().unwrap_or_default();
            if !kept.iter().any(|k| k == pt) {
                continue;
            }
            out.push_str(line);
            // `WithCodec` writes rtpmap then fmtp then that codec's feedback (`jsep.go:214-232`), so an
            // echoed line belongs right after the rtpmap, not at the end of the section.
            if let Some((_, Some(value))) = wants.iter().find(|(k, _)| *k == pt)
                && !fmtp_done.iter().any(|d| *d == pt)
                && !fmtp_for(section, pt).0
            {
                fmtp_done.push(pt);
                out.push_str("a=fmtp:");
                out.push_str(pt);
                out.push(' ');
                out.push_str(value);
                out.push_str(nl);
            }
            continue;
        }
        if let Some(pt) = body
            .strip_prefix("a=fmtp:")
            .map(|rest| rest.split([' ', ':']).next().unwrap_or_default())
        {
            if !kept.iter().any(|k| k == pt) || fmtp_done.iter().any(|d| *d == pt) {
                continue;
            }
            fmtp_done.push(pt);
            match wants.iter().find(|(k, _)| *k == pt) {
                Some((_, Some(value))) => {
                    out.push_str("a=fmtp:");
                    out.push_str(pt);
                    out.push(' ');
                    out.push_str(value);
                    out.push_str(nl);
                }
                Some((_, None)) => {}
                None => out.push_str(line),
            }
            continue;
        }
        if let Some(mline) = body.strip_prefix("m=") {
            let mut fields = mline.split_whitespace();
            let kind = fields.next().unwrap_or_default();
            let port = fields.next().unwrap_or_default();
            let proto = fields.next().unwrap_or_default();
            out.push_str("m=");
            out.push_str(kind);
            out.push(' ');
            out.push_str(port);
            out.push(' ');
            out.push_str(proto);
            for pt in &kept {
                out.push(' ');
                out.push_str(pt);
            }
            out.push_str(nl);
            continue;
        }
        out.push_str(line);
    }
    if !ends_with_eol && out.ends_with(nl) {
        out.truncate(out.len() - nl.len());
    }
    out
}

/// Whether the session part carries an `a=group` attribute.
fn session_names_group(head: &str) -> bool {
    head.split_inclusive('\n').any(|l| {
        let body = strip_eol(l);
        match body.split_once(':') {
            Some((name, _)) => name == "a=group",
            None => body == "a=group",
        }
    })
}

/// Rewrites an `m=` line to port 0, keeping the protocol and format lists.
fn zero_mline_port(line: &str) -> String {
    let body = strip_eol(line);
    let rest = match body.strip_prefix("m=").and_then(|r| r.split_once(' ')) {
        Some((media, tail)) => match tail.split_once(' ') {
            Some((_port, formats)) => (media, formats),
            None => return line.to_string(),
        },
        None => return line.to_string(),
    };
    let mut out = String::with_capacity(line.len());
    out.push_str("m=");
    out.push_str(rest.0);
    out.push_str(" 0 ");
    out.push_str(rest.1);
    out.push_str(&line[body.len()..]);
    out
}

/// Prepare group membership for str0m without changing the remote offer used
/// for the answer. An explicit BUNDLE can already describe a subset of MIDs.
pub(crate) fn bundle_group_for_parser(sdp: &str) -> Option<String> {
    let (head, sections) = split_sections(sdp);
    if head.is_empty() || sections.is_empty() {
        return None;
    }
    // generateMatchedSDP trims the BUNDLE cutset from the first group value,
    // then matches MID tokens even for another semantic such as LS. str0m
    // only recognises BUNDLE. Keep the original offer for answer attributes.
    if let Some(value) = head.lines().find_map(|line| line.strip_prefix("a=group:")) {
        if value.split_whitespace().next()?.eq_ignore_ascii_case("BUNDLE") {
            return None;
        }
        let tags = value.trim_start_matches(['B', 'U', 'N', 'D', 'L', 'E']);
        let mids: Vec<_> = sections.iter().filter_map(|section| section_mid(section))
            .filter(|mid| tags.split(' ').any(|tag| *mid == tag))
            .collect();
        if mids.is_empty() {
            return None;
        }
        return Some(sdp.replacen(
            &format!("a=group:{value}"),
            &format!("a=group:BUNDLE {}", mids.join(" ")),
            1,
        ));
    }
    let mut names = Vec::with_capacity(sections.len());
    for section in &sections {
        // Inventing membership for a rejected m-line would reactivate it.
        if section.split_whitespace().nth(1) == Some("0") {
            return None;
        }
        names.push(section_mid(section)?);
    }
    let nl = eol(head);
    let mut out = String::with_capacity(sdp.len() + 32 + names.len() * 3);
    out.push_str(head);
    if !out.ends_with('\n') {
        out.push_str(nl);
    }
    out.push_str("a=group:BUNDLE ");
    out.push_str(&names.join(" "));
    out.push_str(nl);
    for section in &sections {
        out.push_str(section);
    }
    Some(out)
}

/// pion buckets every format of an offered section against its registered media engine and answers the
/// section from the *exact* bucket when it has one, "otherwise fall back to partial"
/// (`webrtc-pion mediaengine.go:661-703`) — a bucket that compares mime, clock and channels only and
/// ignores `a=fmtp` completely (`rtpcodec.go:108-145`), holding the *remote* parameters, so the answer
/// keeps the offerer's payload type and its own `a=fmtp` text (`mediaengine.go:694-699`). str0m scores
/// those parameters per mime and refuses the section when nothing scores
/// (`format/payload_params.rs:393-475`), so a section whose only formats
/// are, say, H264 `profile-level-id=42001f` or VP9 `profile-id=2` is answered by the reference and
/// refused here, which on the one-shot route is u21o's rejection shape and, for a single-section
/// session, the 503 that follows it.
///
/// This rewrite hands the parser the parameters the *reference* treated as matchable, so str0m adopts
/// the offerer's payload type instead of refusing the section. Only a parser copy of the offer sees it:
/// `align_answer_codecs` re-echoes the offered `a=fmtp` verbatim (`fmtp_for`), so the answer keeps the
/// client's own text, and `match_params` is asked with the offered text first — a format the client
/// spelled in a way str0m already accepts is left exactly as it was offered.
///
/// Formats are only aligned when the reference *answers* them, so a partial format in a Chrome-shaped
/// section, which has an exactly matchable format beside it, stays out of both answers. The repair
/// codec is never aligned on its own: pion re-derives its bucket from the `apt` codec
/// (`mediaengine.go:478-528`) and the answer re-echoes its `apt=` text. `fmtp.Parse` dispatches a
/// dedicated comparison to H264, H265, VP9 and AV1 only (`internal/fmtp/fmtp.go:122-158`); every other
/// mime reaches `genericFMTP.Match`, whose `paramsEqual` ignores a key one side omits
/// (`fmtp.go:91-105`, `fmtp.go:173-183`), so it strands nothing str0m negotiates.
pub(crate) fn partial_bucket_for_parser(sdp: &str, table: &CodecConfig) -> Option<String> {
    let (head, sections) = split_sections(sdp);
    if head.is_empty() || sections.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sdp.len());
    out.push_str(head);
    let mut changed = false;
    for section in &sections {
        match align_partial_formats(section, table) {
            Some(rewritten) => {
                changed = true;
                out.push_str(&rewritten);
            }
            None => out.push_str(section),
        }
    }
    changed.then_some(out)
}

/// One offered format of a section, as pion's bucketing pass sees it.
struct OfferedFormat<'a> {
    pt: &'a str,
    codec: Codec,
    clock: u32,
    channels: u32,
    needle: FormatParams,
    exact: Option<usize>,
    mime_clock: Option<usize>,
}

/// One section's parser copy, or `None` when every format it offers is either refused by the reference
/// too or already negotiable here.
fn align_partial_formats(section: &str, table: &CodecConfig) -> Option<String> {
    if section_kind(section) != Some("video") {
        return None;
    }
    // pion walks the `m=` format list (`rtptransceiver.go:106-183`), so a format that is described but
    // not named is neither bucketed nor answered.
    let formats = mline_formats(section);
    let mut exact = false;
    let mut rows: Vec<OfferedFormat> = Vec::new();
    for pt in &formats {
        let Some((_, name, clock, channels)) = section.split_inclusive('\n').find_map(|l| {
            let m = rtpmap_body(strip_eol(l))?;
            (m.0 == pt.as_str()).then_some(m)
        }) else {
            continue;
        };
        let codec = Codec::from(name);
        if codec == Codec::Rtx {
            continue;
        }
        let (_, text) = fmtp_for(section, pt);
        let needle = FormatParams::parse_line(text.as_deref().unwrap_or(""));
        let (hit, mime_clock) = fuzzy_search(codec, &needle, clock, channels, table);
        exact |= hit.is_some();
        rows.push(OfferedFormat {
            pt,
            codec,
            clock,
            channels,
            needle,
            exact: hit,
            mime_clock,
        });
    }
    let mut ops: Vec<FmtpOp> = Vec::new();
    // Mapping two partial H264 formats to the same local codec would let
    // str0m discard one payload type together with its RTX apt mapping.
    let mut assigned = vec![false; table.params().len()];
    // Pion consumes remote formats from the end of the list, reserving a
    // local match before considering the preceding payload.
    for row in rows.into_iter().rev() {
        let target = match (row.exact, row.mime_clock) {
            // In the exact bucket: the reference answers it whether or not the section has others.
            (Some(i), _) => Some(i),
            // Partial, and nothing in the section is exact: the reference falls back to this bucket.
            (None, Some(_)) if !exact => partial_target(&row, table, &assigned),
            // Partial with an exact beside it: the reference drops it, so the refusal is parity.
            _ => None,
        };
        let Some(index) = target else { continue };
        let Ok(value) = row.pt.parse::<u8>() else {
            continue;
        };
        // Ask str0m's own scorer with the client's text before rewriting anything.
        let offered = CodecSpec {
            codec: row.codec,
            clock_rate: Frequency::new(row.clock)
                .unwrap_or_else(|| table.params()[index].spec().clock_rate),
            channels: (row.channels != 0).then_some(row.channels as u8),
            format: row.needle,
        };
        if table
            .match_params(PayloadParams::new(Pt::new_with_value(value), None, offered))
            .is_some()
        {
            continue;
        }
        assigned[index] = true;
        let text = table.params()[index].spec().format.to_string();
        ops.push(FmtpOp {
            pt: row.pt.to_string(),
            named: fmtp_for(section, row.pt).0,
            text: (!text.is_empty()).then_some(text),
        });
    }
    if ops.is_empty() {
        return None;
    }
    let rewritten = apply_fmtp_ops(section, &ops);
    if exact || ops.len() < 2 {
        return Some(rewritten);
    }
    // For equivalent partial formats the last offered PT claims the first
    // match. str0m reads rtpmap order, so order those declarations by the
    // reverse matching pass. Keep the PT on each fmtp, feedback and RTX apt.
    let mut lines: Vec<_> = rewritten.split_inclusive('\n').collect();
    let mut groups = std::collections::BTreeMap::new();
    for op in &ops {
        let Some((index, mapping)) = lines.iter().enumerate().find_map(|(i, line)| {
            let (pt, mapping) = strip_eol(line).strip_prefix("a=rtpmap:")?.split_once(' ')?;
            (pt == op.pt).then_some((i, mapping))
        }) else { continue };
        let key = (mapping, fmtp_for(section, &op.pt).1);
        groups.entry(key).or_insert_with(Vec::new).push(index);
    }
    for indices in groups.values().filter(|group| group.len() > 1) {
        let declarations: Vec<_> = indices.iter().map(|&i| lines[i]).collect();
        let mut slots = indices.clone();
        slots.sort_unstable();
        for (slot, line) in slots.into_iter().zip(declarations) {
            lines[slot] = line;
        }
    }
    Some(lines.concat())
}

/// One format's rewrite in the parser copy: `None` text means the entry states no parameters, so the
/// line is dropped and both sides infer the defaults.
struct FmtpOp {
    pt: String,
    named: bool,
    text: Option<String>,
}

fn apply_fmtp_ops(section: &str, ops: &[FmtpOp]) -> String {
    let mut out = String::with_capacity(section.len() + 32);
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        out.push_str(line);
        if let Some(rest) = body.strip_prefix("a=fmtp:") {
            let pt = rest.split_once(' ').map(|(p, _)| p).unwrap_or(rest);
            let Some(op) = ops.iter().find(|o| o.pt == pt) else {
                continue;
            };
            out.truncate(out.len() - line.len());
            if let Some(text) = &op.text {
                out.push_str("a=fmtp:");
                out.push_str(pt);
                out.push(' ');
                out.push_str(text);
                out.push_str(&line[body.len()..]);
            }
            continue;
        }
        // A format the offer describes without an `a=fmtp` line gets one under its mapping.
        if let Some((pt, ..)) = rtpmap_body(body)
            && let Some(op) = ops.iter().find(|o| o.pt == pt && !o.named)
            && let Some(text) = &op.text
        {
            out.push_str("a=fmtp:");
            out.push_str(pt);
            out.push(' ');
            out.push_str(text);
            out.push_str(&line[body.len()..]);
        }
    }
    out
}

/// `codecParametersFuzzySearch` (`rtpcodec.go:108-145`): the first entry whose mime, clock and channels
/// agree *and* whose `internal/fmtp` match accepts the parameters, then — independently — the first
/// that only agrees on mime, clock and channels.
fn fuzzy_search(
    codec: Codec,
    needle: &FormatParams,
    clock: u32,
    channels: u32,
    table: &CodecConfig,
) -> (Option<usize>, Option<usize>) {
    let mut exact = None;
    let mut mime_clock = None;
    for (i, p) in table.params().iter().enumerate() {
        let spec = p.spec();
        if spec.codec != codec {
            continue;
        }
        // `ClockRateEqual`/`ChannelsEqual` substitute the mime's default for an unstated value
        // (`internal/fmtp/fmtp.go:53-89`), which is what `rtpmap_body` reports as a zero.
        if clock != 0 && spec.clock_rate.get() != clock {
            continue;
        }
        if channels != 0 && spec.channels.unwrap_or(0) as u32 != channels {
            continue;
        }
        if mime_clock.is_none() {
            mime_clock = Some(i);
        }
        if pion_fmtp_match(codec, needle, &spec.format) {
            exact = Some(i);
            break;
        }
    }
    (exact, mime_clock)
}

/// The per-mime half of `codecParametersFuzzySearch`'s exact arm.
fn pion_fmtp_match(codec: Codec, needle: &FormatParams, entry: &FormatParams) -> bool {
    match codec {
        // `h264.go:44-79`: both sides must *state* both keys — an unstated one is pion's `!ok`, which
        // `parse_line` likewise leaves as `None` — and only the first two bytes of the profile level
        // count (`h264.go:10-21`), so a level-only difference (`64001f` against `640032`) is one format
        // for pion while str0m negotiates it by the profile byte alone (`payload_params.rs:456-474`).
        Codec::H264 => matches!(
            (
                needle.packetization_mode,
                entry.packetization_mode,
                needle.profile_level_id,
                entry.profile_level_id
            ),
            (Some(npm), Some(epm), Some(n), Some(e)) if npm == epm && n >> 8 == e >> 8
        ),
        // `vp9.go:14-34` and `av1.go:14-34` compare one key with an inferred default; AV1's level and
        // tier, which str0m also requires (`payload_params.rs:406-434`), are not compared at all.
        Codec::Vp9 => needle.profile_id.unwrap_or(0) == entry.profile_id.unwrap_or(0),
        Codec::Av1 => needle.profile.unwrap_or(0) == entry.profile.unwrap_or(0),
        _ => true,
    }
}

/// The entry the reference would have used for a format whose parameters it ignored. Any entry of the
/// bucket negotiates once its own parameters are written into the copy, so the one that changes the
/// offer least is preferred: the same packetization mode the offer stated, else the first registration.
fn partial_target(row: &OfferedFormat, table: &CodecConfig, assigned: &[bool]) -> Option<usize> {
    let mut first = None;
    for (i, p) in table.params().iter().enumerate() {
        let spec = p.spec();
        if assigned[i] || spec.codec != row.codec {
            continue;
        }
        if row.clock != 0 && spec.clock_rate.get() != row.clock {
            continue;
        }
        if first.is_none() {
            first = Some(i);
        }
        if row.codec == Codec::H264
            && spec.format.packetization_mode == Some(row.needle.packetization_mode.unwrap_or(0))
        {
            return Some(i);
        }
    }
    first
}

/// The answer's DTLS fingerprint line, session part first, as pion would place it.
fn answer_fingerprint(head: &str, sections: &[&str]) -> Option<String> {
    head.split_inclusive('\n')
        .chain(sections.iter().flat_map(|s| s.split_inclusive('\n')))
        .map(strip_eol)
        .find(|l| l.starts_with("a=fingerprint"))
        .map(str::to_owned)
}

fn align_session_head(
    head: &str,
    offer_head: &str,
    fingerprint: Option<&str>,
    unbundled: bool,
) -> String {
    const PION_MSID_SEMANTIC: &str = "a=msid-semantic:WMS *";
    let allow_mixed = offer_head.split_inclusive('\n').any(|l| {
        let l = strip_eol(l);
        l == "a=extmap-allow-mixed" || l.starts_with("a=extmap-allow-mixed:")
    });
    let mut named_semantic = false;
    let mut named_fingerprint = false;
    let mut out = map_lines(head, |line| {
        if line.starts_with("a=ice-options") {
            return None;
        }
        if unbundled {
            match line.split_once(':') {
                Some((name, _)) => {
                    if name == "a=group" {
                        return None;
                    }
                }
                None => {
                    if line == "a=group" {
                        return None;
                    }
                }
            }
        }
        if let Some((name, value)) = line.split_once(':')
            && name == "a=group"
            && value.split_whitespace().count() < 2
        {
            // Every bundled section was rejected, so pion's `bundleCount` is 0 and `populateSDP`
            // writes no group line at all (`sdp.go:818-820`), rather than one naming no mid.
            return None;
        }
        if line.starts_with("a=fingerprint") {
            return if named_fingerprint {
                None
            } else {
                named_fingerprint = true;
                Some(line.to_string())
            };
        }
        if line.starts_with("a=msid-semantic") {
            return if named_semantic {
                None
            } else {
                named_semantic = true;
                Some(PION_MSID_SEMANTIC.to_string())
            };
        }
        if !allow_mixed
            && (line == "a=extmap-allow-mixed" || line.starts_with("a=extmap-allow-mixed:"))
        {
            return None;
        }
        if let Some(rest) = line.strip_prefix("o=") {
            let tail = rest.split(' ').skip(1).collect::<Vec<_>>().join(" ");
            return Some(if tail.is_empty() {
                "o=-".to_string()
            } else {
                format!("o=- {tail}")
            });
        }
        Some(line.to_string())
    });
    if !named_semantic {
        append_head_line(&mut out, head, PION_MSID_SEMANTIC);
    }
    if let Some(fp) = fingerprint
        && !named_fingerprint
    {
        append_head_line(&mut out, head, fp);
    }
    out
}

/// Appends one session-part line, matching the chunk's own end-of-line style.
fn append_head_line(out: &mut String, head: &str, line: &str) {
    if !out.is_empty() && !out.ends_with('\n') {
        out.push_str(eol(head));
    }
    out.push_str(line);
    out.push_str(eol(head));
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

/// LiveKit GetSimulcastRids counts semicolon slots. Comma alternatives
/// share a slot, and an empty slot still affects the next spatial index.
pub(crate) fn simulcast_layer_rids(section: &str) -> Vec<String> {
    let Some(list) = attr(section, "simulcast").and_then(|v| v.strip_prefix("send ")) else {
        return Vec::new();
    };
    if list.contains(' ') {
        return Vec::new();
    }
    list.split(';')
        .take(3)
        .map(|slot| slot.strip_prefix('~').unwrap_or(slot).to_owned())
        .collect()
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
        let formats = mline_formats(section);
        for (pt, name) in rtpmap_payload_types(section) {
            if !formats.contains(&pt.to_string()) {
                continue;
            }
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

/// A single PC registers High Profile for publishing, but Go's configureSender
/// excludes it from subscriptions. Drop the paired RTX using the negotiated apt.
fn subscriber_video_formats(section: &str) -> Option<String> {
    let high: Vec<_> = payload_types_for(section, "h264")
        .into_iter()
        .filter(|pt| {
            fmtp_for(section, pt).1.is_some_and(|params| {
                split_params(&params)
                    .any(|(key, value)| key == "profile-level-id" && value.starts_with("64"))
            })
        })
        .collect();
    if high.is_empty() {
        return None;
    }
    let kept: Vec<_> = mline_formats(section)
        .into_iter()
        .filter(|pt| {
            if high.contains(pt) {
                return false;
            }
            if !rtpmap_codec(section, pt).is_some_and(|c| c.eq_ignore_ascii_case("rtx")) {
                return true;
            }
            fmtp_for(section, pt).1.is_none_or(|params| {
                !high
                    .iter()
                    .any(|primary| has_param(&params, "apt", primary))
            })
        })
        .collect();
    // An empty preference list falls back to the engine's negotiated codecs.
    kept.iter()
        .any(|pt| {
            rtpmap_codec(section, pt).is_some_and(|c| {
                !c.eq_ignore_ascii_case("rtx") && !c.eq_ignore_ascii_case("flexfec-03")
            })
        })
        .then(|| rewrite_formats(section, &kept, true))
}

/// Go's filterCodecs applies subscriber feedback to assigned single-PC senders.
/// Keep the shared header extensions and repair codecs intact.
pub(crate) fn subscriber_video_feedback(section: &str, twcc: bool) -> String {
    let filtered = subscriber_video_formats(section);
    let section = filtered.as_deref().unwrap_or(section);
    let excluded = if twcc { "goog-remb" } else { "transport-cc" };
    section
        .split_inclusive('\n')
        .filter(|line| {
            let Some((pt, feedback)) = strip_eol(line)
                .strip_prefix("a=rtcp-fb:")
                .and_then(|v| v.split_once(' '))
            else {
                return true;
            };
            feedback.trim() != excluded
                || rtpmap_codec(section, pt).is_none_or(|codec| {
                    codec.eq_ignore_ascii_case("rtx") || codec.eq_ignore_ascii_case("flexfec-03")
                })
        })
        .collect()
}

#[test]
fn subscriber_video_drops_only_high_profile_and_its_repair() {
    let input = "m=video 9 UDP/TLS/RTP/SAVPF 108 109 118 119 96\r\n\
                 a=rtpmap:108 H264/90000\r\na=fmtp:108 profile-level-id=42e01f\r\n\
                 a=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\n\
                 a=rtpmap:118 H264/90000\r\na=fmtp:118 packetization-mode=1;profile-level-id=640032\r\n\
                 a=rtcp-fb:118 nack\r\na=rtpmap:119 rtx/90000\r\na=fmtp:119 apt=118\r\n\
                 a=rtpmap:96 VP8/90000\r\na=rtcp-fb:* nack\r\n";
    let out = subscriber_video_feedback(input, false);
    assert!(out.starts_with("m=video 9 UDP/TLS/RTP/SAVPF 108 109 96\r\n"));
    assert!(!out.contains("118") && !out.contains("119"));
    assert!(out.contains("apt=108") && out.contains("a=rtcp-fb:* nack"));
}

#[test]
fn subscriber_video_feedback_preserves_repairs_and_extensions() {
    let common = "a=rtpmap:96 VP8/90000\r\na=extmap:3 urn:test\r\na=rtcp-fb:96 nack pli\r\n\
                  a=rtpmap:97 rtx/90000\r\na=rtcp-fb:97 transport-cc\r\n\
                  a=rtpmap:98 flexfec-03/90000\r\na=rtcp-fb:98 goog-remb\r\n";
    let remb = "a=rtcp-fb:96 goog-remb\r\n";
    let twcc = "a=rtcp-fb:96 transport-cc\r\n";
    let input = format!("{common}{remb}{twcc}");
    assert_eq!(subscriber_video_feedback(&input, true), format!("{common}{twcc}"));
    assert_eq!(subscriber_video_feedback(&input, false), format!("{common}{remb}"));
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

/// Match participant_sdp.go rewriteOpusFmtp. Only rewrite an existing
/// Opus attribute. A bare fmtp line is rejected by libwebrtc.
pub(crate) fn munge_opus_answer(section: &str, stereo: bool, disable_dtx: bool) -> String {
    let pts = payload_types_for(section, "opus");
    if pts.is_empty() {
        return section.to_string();
    }
    map_lines(section, |line| {
        let Some(value) = line.strip_prefix("a=fmtp:") else {
            return Some(line.to_string());
        };
        let (pt, params) = value.split_once(' ').unwrap_or((value, ""));
        if !pts.iter().any(|p| p == pt) {
            return Some(line.to_string());
        }
        let mut kept: Vec<_> = params
            .split(';')
            .filter(|param| {
                let key = param.split_once('=').map_or(*param, |(k, _)| k).trim();
                !key.is_empty()
                    && !key.eq_ignore_ascii_case("usedtx")
                    && !key.eq_ignore_ascii_case("stereo")
                    && !(stereo && key.eq_ignore_ascii_case("maxaveragebitrate"))
            })
            .collect();
        if !disable_dtx {
            kept.push("usedtx=1");
        }
        if stereo {
            kept.extend(["stereo=1", "maxaveragebitrate=510000"]);
        }
        (!kept.is_empty()).then(|| format!("a=fmtp:{pt} {}", kept.join(";")))
    })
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

/// Rewrite the identity of a send section: `a=msid:<stream> <track>` (inserted after
/// the direction attribute when absent) and Pion WithMediaSource fields for
/// primary and RTX. FlexFEC copies the primary source after this rewrite.
pub(crate) fn rewrite_msid(section: &str, stream_id: &str, track_id: &str) -> String {
    let msid = format!("{stream_id} {track_id}");
    let nl = eol(section);
    let mut sources = Vec::new();
    let mut had_msid = false;
    let out = map_lines(section, |l| {
        if l.starts_with("a=msid:") {
            had_msid = true;
            return Some(format!("a=msid:{msid}"));
        }
        if let Some(v) = l.strip_prefix("a=ssrc:")
            && let Some((ssrc, rest)) = v.split_once(' ')
            && matches!(rest.split(':').next().unwrap_or_default(), "cname" | "msid" | "mslabel" | "label")
            && let Ok(id) = ssrc.parse::<u32>()
        {
            if sources.contains(&id) {
                return None;
            }
            sources.push(id);
            return Some(format!(
                "a=ssrc:{id} cname:{stream_id}{nl}a=ssrc:{id} msid:{msid}{nl}a=ssrc:{id} mslabel:{stream_id}{nl}a=ssrc:{id} label:{track_id}"
            ));
        }
        Some(l.to_string())
    });
    if had_msid {
        return out;
    }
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

/// An unbound Pion transceiver has no sender identity, even when it
/// reserves a sending slot for a future subscription.
pub(crate) fn unassigned_send_section(section: &str, direction: str0m::media::Direction) -> String {
    map_lines(section, |line| {
        if matches!(line, "a=sendrecv" | "a=sendonly" | "a=recvonly" | "a=inactive") {
            return Some(format!("a={direction}"));
        }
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
    fn actpass_is_flipped_wherever_it_appears_and_no_explicit_role_moves() {
        let offer = "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\na=setup:actpass\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=setup:actpass\r\na=mid:0\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=setup:ACTPASS\r\na=mid:1\r\n";
        let flipped = flip_actpass_for_active_answer(offer);
        assert_eq!(
            flipped,
            "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\na=setup:passive\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=setup:passive\r\na=mid:0\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=setup:passive\r\na=mid:1\r\n"
        );
        // An explicit peer role is pion's mirror case, untouched in either direction.
        for sdp in [
            "m=audio 9 X 111\r\na=setup:active\r\n",
            "m=audio 9 X 111\r\na=setup:passive\r\n",
            "a=fmtp:111 setup:actpass\r\n",
        ] {
            assert_eq!(flip_actpass_for_active_answer(sdp), sdp);
        }
        // LF-only input keeps LF-only output.
        assert_eq!(
            flip_actpass_for_active_answer("a=setup:actpass\n"),
            "a=setup:passive\n"
        );
    }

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
        let result = unassigned_send_section(input, str0m::media::Direction::SendOnly);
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
    fn opus_answer_replaces_conflicting_keys_and_preserves_red() {
        let head = "m=audio 9 X 11 111\r\na=mid:0\r\na=rtpmap:11 opus/48000/2\r\n";
        let red = "a=rtpmap:111 red/48000/2\r\na=fmtp:111 11/11\r\n";
        let input = format!("{head}a=fmtp:11 STEREO=1;maxaveragebitrate=64000; usedtx =0;;useinbandfec=1;stereo=0\r\n{red}");
        assert_eq!(
            munge_opus_answer(&input, true, false),
            format!("{head}a=fmtp:11 useinbandfec=1;usedtx=1;stereo=1;maxaveragebitrate=510000\r\n{red}")
        );
        let only_flags = format!("{head}a=fmtp:11 UsedTx=1;stereo=1\r\n{red}");
        assert_eq!(munge_opus_answer(&only_flags, false, true), format!("{head}{red}"));
        assert_eq!(munge_opus_answer(head, true, false), head);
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
        assert!(out.contains("a=ssrc:1234 cname:PA_a|TR_b\r\n"));
        assert!(out.contains("a=ssrc:1234 mslabel:PA_a|TR_b\r\n"));
        assert!(out.contains("a=ssrc:1234 label:TR_b\r\n"));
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
    fn simulcast_spatial_slots_are_distinct_from_transport_rids() {
        let s = "a=simulcast:send q,alt;~h;f\r\n";
        assert_eq!(simulcast_layer_rids(s), ["q,alt", "h", "f"]);
        assert_eq!(simulcast_send_rids(s), ["q", "alt", "h", "f"]);
        assert_eq!(simulcast_layer_rids("a=simulcast:send h;;f"), ["h", "", "f"]);
        assert!(simulcast_layer_rids("a=simulcast:recv a;b send c").is_empty());
        assert!(simulcast_layer_rids("a=simulcast:send  q;h").is_empty());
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
        let s = "v=0\nm=audio 9 X 111\na=mid:0\na=rtpmap:111 opus/48000/2\na=fmtp:111 stereo=0\n";
        let out = map_sections(s, |_, sec| Some(munge_opus_answer(sec, false, false)));
        assert_eq!(
            out,
            "v=0\nm=audio 9 X 111\na=mid:0\na=rtpmap:111 opus/48000/2\na=fmtp:111 usedtx=1\n"
        );
    }
}

/// `mime.NormalizeMimeTypeCodec`: `strings.EqualFold` over the closed codec table, so an unrecognized
/// name is `MimeTypeCodecUnknown` and two unrecognized names compare *equal* — which is why the table is
/// walked instead of comparing strings.
fn normalize_mime_codec(name: &str) -> &'static str {
    const KNOWN: [&str; 14] = [
        "H264",
        "H265",
        "opus",
        "red",
        "VP8",
        "VP9",
        "AV1",
        "G722",
        "PCMU",
        "PCMA",
        "rtx",
        "flexfec",
        "ulpfec",
        "flexfec-03",
    ];
    KNOWN
        .into_iter()
        .find(|known| known.eq_ignore_ascii_case(name))
        .unwrap_or(MIME_CODEC_UNKNOWN)
}

/// `mime.GetMimeTypeCodec`: the codec identity of a full mime, i.e. whatever follows the **first** `/`.
/// A value with no `/` at all is unknown, so a slash-less declaration never reaches the table.
fn get_mime_codec(value: &str) -> &'static str {
    match value.split_once('/') {
        Some((_, name)) => normalize_mime_codec(name),
        None => MIME_CODEC_UNKNOWN,
    }
}

const MIME_CODEC_UNKNOWN: &str = "MimeTypeCodecUnknown";

/// Codec name of `a=rtpmap:<pt> <name>/<clock>`. The receiver's parameters carry the media engine's
/// full mime (`codecsFromMediaDescription`), whose subtype is what this text line names.
fn rtpmap_codec<'a>(section: &'a str, pt: &str) -> Option<&'a str> {
    section.split_inclusive('\n').find_map(|line| {
        let (line_pt, value) = strip_eol(line).strip_prefix("a=rtpmap:")?.split_once(' ')?;
        (line_pt == pt).then(|| value.split('/').next())?
    })
}

fn payload_names(section: &str) -> [Option<&str>; 256] {
    let mut names = [None; 256];
    // Pion registers these static payloads even without an rtpmap.
    for (pt, name) in [(0, "PCMU"), (8, "PCMA"), (9, "G722")] {
        names[pt] = Some(name);
    }
    for (pt, name) in rtpmap_payload_types(section) {
        names[usize::from(pt)].get_or_insert(name);
    }
    names
}

/// Codec subtypes in offer order for Go populateSdpCid. Do not infer
/// aliases from an incomplete payload mapping.
pub(crate) fn offered_codec_names(section: &str) -> Option<Vec<&str>> {
    let names = payload_names(section);
    section.lines().next()?.split_whitespace().skip(3)
        .map(|pt| names[usize::from(pt.parse::<u8>().ok()?)])
        .collect()
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct OpusFec {
    pub ingress: bool,
    pub sender: bool,
}

/// Preserve the publisher's fmtp before local codec normalization. Go's
/// WebRTCReceiver uses a substring, while DownTrack checks a whole parameter.
pub(crate) fn opus_fec(section: &str) -> OpusFec {
    let names = payload_names(section);
    let Some(pt) = section.lines().next().unwrap_or_default()
        .split_whitespace().skip(3).find(|pt| {
            pt.parse::<u8>().ok().and_then(|n| names[n as usize])
                .is_some_and(|name| name.eq_ignore_ascii_case("opus"))
        }) else {
        return OpusFec::default();
    };
    let fmtp = fmtp_for(section, pt).1.unwrap_or_default().to_ascii_lowercase();
    OpusFec {
        ingress: fmtp.contains("useinbandfec=1"),
        sender: fmtp.split(';').any(|param| {
            param.split_once('=').is_some_and(|(k, v)| k.trim() == "useinbandfec" && v.trim() == "1")
        }),
    }
}

/// Go setCodecPreferencesOpusRedForPublisher reads the first Opus PT in
/// m-line order and searches the RED fmtp text for its decimal spelling.
/// Other RED chains remain available to the normal codec negotiation.
pub(crate) fn offers_opus_red(section: &str) -> bool {
    let names = payload_names(section);
    let mut opus = None;
    let mut red = Vec::new();
    for pt in section.lines().next().unwrap_or_default().split_whitespace().skip(3) {
        let Ok(pt) = pt.parse::<u8>() else {
            return false;
        };
        let Some(name) = names[usize::from(pt)] else {
            return false;
        };
        if name.eq_ignore_ascii_case("opus") && opus.is_none() {
            opus = Some(pt);
        } else if name.eq_ignore_ascii_case("red") && !red.contains(&pt) {
            red.push(pt);
        }
    }
    let Some(opus) = opus.filter(|&pt| pt != 0) else {
        return false;
    };
    let opus = opus.to_string();
    red.into_iter().any(|pt| {
        fmtp_for(section, &pt.to_string())
            .1
            .is_some_and(|params| params.contains(&opus))
    })
}

/// Go midOffersAnyCodec compares encoding names on this MID, including
/// backup receivers. A missing mapping is inconclusive, not a rejection.
pub(crate) fn offers_sender_codec(
    section: &str,
    mime: &str,
    spec: &rtc_core::media_api::PublishedTrackSpec,
) -> bool {
    for pt in section
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .skip(3)
    {
        let name = match rtpmap_codec(section, pt) {
            Some(name) => normalize_mime_codec(name),
            None => match pt {
                "0" => "PCMU",
                "8" => "PCMA",
                "9" => "G722",
                _ => return true,
            },
        };
        if sender_codec_matches(mime, spec, name) {
            return true;
        }
    }
    false
}

/// WrappedReceiver.BindableCodecs includes explicit backup codecs, but
/// encrypted publications cannot add synthetic Opus/RED alternatives.
pub(crate) fn sender_codec_matches(
    mime: &str,
    spec: &rtc_core::media_api::PublishedTrackSpec,
    encoding: &str,
) -> bool {
    let name = normalize_mime_codec(encoding);
    let primary = get_mime_codec(mime);
    if primary == MIME_CODEC_UNKNOWN {
        return true;
    }
    let can_translate = !spec.encrypted
        && spec
            .codecs
            .iter()
            .all(|c| c.mime_type.is_empty() || get_mime_codec(&c.mime_type) == primary);
    name == primary
        || (name != MIME_CODEC_UNKNOWN
            && spec.codecs.iter().any(|c| get_mime_codec(&c.mime_type) == name))
        || (can_translate
            && ((primary == "red" && name == "opus")
                || (primary == "opus" && name == "red" && !spec.disable_red)))
}

/// The LiveKit SDK selects its encoder from the server's answer, using the
/// primary codec agreed through AddTrack (its offer itself can still list VP8
/// first). Reorder only negotiated payload types; their attributes stay intact.
///
/// `configureReceiverCodecs` (`transport.go:3607-3671`) partitions the receiver's codecs — which are
/// the offerer's own list, so `a=fmtp` is read from `offered` — into the declared codec and everything
/// else, and answers `[declared…] + [rest in offer order]`: no separate tier for the repair streams.
/// A build that ignores the answer's order (`clientinfo.go:110-112`, carried as `trims`) gets the
/// video-only arm at `transport.go:3648-3666` instead: each declared payload type's RTX *only* when its
/// `a=fmtp` text is exactly `apt=<pt>` (so `APT=96`, `apt=96;maxrun=10` and `" apt=96"` are dropped),
/// plus every flexfec-03. pion then writes only those codecs, so the trimmed payload types lose their
/// `a=rtpmap`/`a=fmtp`/`a=rtcp-fb` lines — including a flexfec-03 whose `apt` names a trimmed primary,
/// which keeps its dangling parameter line because pion emits the offerer's text verbatim.
pub(crate) fn prioritize_publisher_codec(
    answer: &str,
    mime: &str,
    offered: Option<&str>,
    trims: bool,
) -> String {
    let want = get_mime_codec(mime);
    let formats = mline_formats(answer);
    let codec_of =
        |pt: &str| -> Option<&'static str> { rtpmap_codec(answer, pt).map(normalize_mime_codec) };
    let mut preferred: Vec<String> = Vec::new();
    let mut left: Vec<String> = Vec::new();
    for pt in &formats {
        if codec_of(pt) == Some(want) {
            preferred.push(pt.clone());
        } else {
            left.push(pt.clone());
        }
    }
    if preferred.is_empty() {
        return answer.to_string();
    }
    let mut kept: Vec<String> = preferred.clone();
    // `tr.Kind() == webrtc.RTPCodecTypeAudio` appends the rest unconditionally (`:3667-3669`), and the
    // audio-red call site hardcodes `compliesWithCodecOrderInSDPAnswer = true` (`participant_sdp.go:309`).
    let trim = trims && section_kind(answer) == Some("video");
    if !trim {
        kept.extend(left.into_iter());
    } else {
        let apts: Vec<String> = preferred.iter().map(|pt| format!("apt={pt}")).collect();
        let fmtp_of = |pt: &str| -> Option<String> {
            let (named, value) = fmtp_for(offered.unwrap_or(answer), pt);
            named.then(|| value.unwrap_or_default())
        };
        for pt in &left {
            if codec_of(pt) != Some("rtx") {
                continue;
            }
            if let Some(text) = fmtp_of(pt)
                && apts.iter().any(|apt| *apt == text)
            {
                kept.push(pt.clone());
            }
        }
        for pt in &left {
            if codec_of(pt) == Some("flexfec-03") {
                kept.push(pt.clone());
            }
        }
    }
    if kept == formats {
        return answer.to_string();
    }
    rewrite_formats(answer, &kept, trim)
}

/// The engine can retain RED from a sibling m-line. Echo only the
/// chain payload types offered on this audio section.
pub(crate) fn restrict_audio_red(section: &str, allowed: &[u8]) -> Option<String> {
    let red = payload_types_for(section, "red");
    if red.is_empty() {
        return None;
    }
    let mut formats = mline_formats(section);
    let count = formats.len();
    formats.retain(|pt| !red.contains(pt) || pt.parse::<u8>().is_ok_and(|p| allowed.contains(&p)));
    (!formats.is_empty() && formats.len() != count)
        .then(|| rewrite_formats(section, &formats, true))
}

fn rewrite_formats(answer: &str, kept: &[String], trim: bool) -> String {
    let nl = eol(answer);
    let mut out = String::with_capacity(answer.len());
    for (i, line) in answer.split_inclusive('\n').enumerate() {
        if i == 0 {
            let body = strip_eol(line);
            let head: Vec<&str> = body.split_whitespace().take(3).collect();
            out.push_str(&head.join(" "));
            for pt in kept {
                out.push(' ');
                out.push_str(pt);
            }
            out.push_str(nl);
            continue;
        }
        if trim {
            let body = strip_eol(line);
            let pt_keyed = body
                .strip_prefix("a=rtpmap:")
                .or_else(|| body.strip_prefix("a=fmtp:"))
                .or_else(|| body.strip_prefix("a=rtcp-fb:"));
            if let Some(rest) = pt_keyed {
                let pt = rest.split([' ', ':']).next().unwrap_or_default();
                // `a=rtcp-fb:*` is not a payload type, so no codec trim removes it.
                if pt != "*" && !kept.iter().any(|k| k == pt) {
                    continue;
                }
            }
        }
        out.push_str(line);
    }
    out
}

#[cfg(test)]
mod codec_order_tests {
    use super::*;
    #[test]
    fn red_preference_uses_the_first_offered_opus_on_each_mid() {
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 109 111 63 0 8 9\r\na=mid:a\r\n\
a=rtpmap:111 opus/48000/2\r\na=rtpmap:109 OPUS/48000/2\r\n\
a=rtpmap:63 red/48000/2\r\na=fmtp:63 109/109\r\n";
        assert!(offers_opus_red(audio));
        assert!(!offers_opus_red(&audio.replace("109 111", "111 109")));
        assert!(!offers_opus_red(&audio.replace("109/109", "8/8")));
        assert!(!offers_opus_red(&audio.replace("63 0", "0")));
    }

    #[test]
    fn prefer_negotiated_audio_red_without_changing_its_opus_association() {
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 109 112 0\r\na=mid:4\r\na=recvonly\r\na=rtpmap:109 opus/48000/2\r\na=rtpmap:112 red/48000/2\r\na=fmtp:112 109/109\r\n";
        let preferred = prioritize_publisher_codec(audio, "audio/red", None, false);
        assert!(preferred.starts_with("m=audio 9 UDP/TLS/RTP/SAVPF 112 109 0\r\n"));
        assert_eq!(
            preferred.split_once('\n').unwrap().1,
            audio.split_once('\n').unwrap().1
        );
        // `GetMimeTypeCodec` cuts at the *first* `/`, so the prefix of a declaration is invisible: an
        // `audio/red` and a `video/red` declaration partition the same receiver list (`transport.go:3633`).
        assert_eq!(
            prioritize_publisher_codec(audio, "video/red", None, false),
            preferred
        );
        // The audio-red call site is the one site that hardcodes compliance (`participant_sdp.go:309`),
        // and the arm is video-only anyway, so a chain type is never trimmed out of an audio answer.
        assert_eq!(
            prioritize_publisher_codec(audio, "audio/red", None, true),
            preferred
        );
        let plain = "m=audio 9 UDP/TLS/RTP/SAVPF 109\r\na=rtpmap:109 opus/48000/2\r\n";
        assert_eq!(
            prioritize_publisher_codec(plain, "audio/red", None, false),
            plain
        );
    }

    #[test]
    fn add_track_primary_codec_wins_without_adding_codecs_or_changing_parameters() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98 99\r\na=mid:8\r\na=recvonly\r\na=rtpmap:96 VP8/90000\r\na=rtpmap:98 VP9/90000\r\na=fmtp:99 apt=98\r\n";
        let out = prioritize_publisher_codec(answer, "video/vp9", None, false);
        // A stable partition, not a grouping: the reference appends the untouched codecs in their own
        // order (`transport.go:3643-3647`), so a repair stream stays where the offerer put it.
        assert!(out.starts_with("m=video 9 UDP/TLS/RTP/SAVPF 98 96 97 99\r\n"));
        assert_eq!(
            out.split_once('\n').unwrap().1,
            answer.split_once('\n').unwrap().1
        );
        assert_eq!(
            prioritize_publisher_codec(&out, "video/VP9", None, false),
            out
        );
        assert_eq!(
            prioritize_publisher_codec(answer, "video/av1", None, false),
            answer
        );
        assert_eq!(
            prioritize_publisher_codec(answer, "audio/opus", None, false),
            answer
        );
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

/// The `configureReceiverCodecs` answer shape, sealed by batch `s5-u22q-codec-order-answer-*/out`: leg A
/// (the predicate, 187 rows identical at both pins), leg B (`receiver.GetParameters().Codecs` before and
/// after the call, 8 codecs per fixture) and leg C (the real answer's `m=`/`a=rtpmap`/`a=fmtp` lists).
/// The 13 pin-drifting rows are all `comply=false` video legs, and the ablated v1.14.1 build reproduces
/// v1.13.10 row-for-row, so the retention arm is the whole delta.
#[cfg(test)]
mod codec_order_answer_tests {
    use super::*;

    /// leg C's offer as the pre-munge answer section: the declared codec's own RTX (124), a second media
    /// codec with its RTX (126/127), flexfec-03 (116) and a plain-flexfec twin (117). pion never answers
    /// 117 because the publisher engine registers only `flexfec-03` (`mediaengine.go:138-147`); it is kept
    /// here so the name test is visible in the text rather than only through leg B's params rows.
    const VIDEO: &str = "m=video 9 UDP/TLS/RTP/SAVPF 120 124 126 127 116 117\r\na=mid:1\r\na=recvonly\r\n\
a=rtpmap:120 VP8/90000\r\na=rtcp-fb:120 nack\r\na=rtcp-fb:120 transport-cc\r\n\
a=rtpmap:124 rtx/90000\r\na=fmtp:124 apt=120\r\n\
a=rtpmap:126 H264/90000\r\na=fmtp:126 profile-level-id=42e01f\r\na=rtcp-fb:126 nack pli\r\n\
a=rtpmap:127 rtx/90000\r\na=fmtp:127 apt=126\r\n\
a=rtpmap:116 flexfec-03/90000\r\na=fmtp:116 apt=120\r\n\
a=rtpmap:117 flexfec/90000\r\na=fmtp:117 apt=120\r\n";

    fn formats(section: &str) -> String {
        mline_formats(section).join(" ")
    }

    /// `C|comply=true|trim=true|prefer="video/H264"`: `[declared] + [rest in offer order]`, so the VP8
    /// repair stream at 124 keeps its slot ahead of 127 instead of being grouped behind its own primary.
    #[test]
    fn a_complying_build_gets_the_partition_and_the_whole_offered_list() {
        let out = prioritize_publisher_codec(VIDEO, "video/H264", None, false);
        assert_eq!(formats(&out), "126 120 124 127 116 117");
        assert_eq!(
            out.split_once('\n').unwrap().1,
            VIDEO.split_once('\n').unwrap().1,
            "reordering the list never touches an attribute line"
        );
    }

    /// `C|comply=false|trim=true|prefer="video/VP8"` => `m=[120 124 116]`,
    /// `rtpmaps=[116 flexfec-03/90000 120 VP8/90000 124 rtx/90000]`, `fmtps=[116 apt=120 124 apt=120]`.
    #[test]
    fn a_non_complying_build_answers_with_the_declared_codec_its_rtx_and_flexfec_03() {
        let out = prioritize_publisher_codec(VIDEO, "video/VP8", None, true);
        assert_eq!(formats(&out), "120 124 116");
        for gone in [
            "a=rtpmap:126",
            "a=fmtp:127",
            "a=rtcp-fb:126 nack pli",
            "a=rtpmap:117",
        ] {
            assert!(!out.contains(gone), "{gone} survived the trim");
        }
        for kept in [
            "a=rtpmap:120 VP8/90000",
            "a=rtcp-fb:120 transport-cc",
            "a=rtpmap:124 rtx/90000",
            "a=fmtp:124 apt=120",
            "a=rtpmap:116 flexfec-03/90000",
        ] {
            assert!(out.contains(kept), "{kept} was dropped");
        }
        // Trimming twice is the same trim, and the complying partition is idempotent too.
        assert_eq!(
            prioritize_publisher_codec(&out, "video/VP8", None, true),
            out
        );
        assert_eq!(
            prioritize_publisher_codec(VIDEO, "video/VP8", None, false),
            VIDEO,
            "120 already leads the offered list, so compliance is invisible on this fixture"
        );
    }

    /// `C|comply=false|trim=true|prefer="video/H264"` => `m=[126 127 116]` with `fmtps` still naming
    /// `116 apt=120`: pion answers an RTX/flexfec stream with the offerer's verbatim parameters, so the
    /// retained repair keeps pointing at a payload type the answer no longer lists.
    #[test]
    fn a_retained_flexfec_stream_keeps_its_dangling_apt() {
        let out = prioritize_publisher_codec(VIDEO, "video/H264", None, true);
        assert_eq!(formats(&out), "126 127 116");
        assert!(out.contains("a=fmtp:116 apt=120\r\n"));
        assert!(!out.contains("a=rtpmap:120"));
        // The 127 RTX survives because its apt names the declared 126, and nothing else does.
        assert!(out.contains("a=fmtp:127 apt=126\r\n"));
        assert!(!out.contains("a=fmtp:124 apt=120\r\n"));
    }

    /// `B|apt_not_exact_false` (102 `" apt=96"`, 103 `"APT=96"`, 99 `"apt=96;maxrun=10"`) plus the
    /// no-parameter and absent-line RTX of `B|sloppy`: the gate is a whole-string map lookup.
    #[test]
    fn only_an_apt_line_that_is_exactly_the_declared_binding_is_retained() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98 99 102 103 104\r\na=mid:2\r\n\
a=rtpmap:96 VP8/90000\r\n\
a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n\
a=rtpmap:98 VP9/90000\r\n\
a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=96;maxrun=10\r\n\
a=rtpmap:102 rtx/90000\r\na=fmtp:102  apt=96\r\n\
a=rtpmap:103 rtx/90000\r\na=fmtp:103 APT=96\r\n\
a=rtpmap:104 rtx/90000\r\n";
        let out = prioritize_publisher_codec(answer, "video/VP8", None, true);
        assert_eq!(formats(&out), "96 97");
        assert_eq!(out.matches("a=rtpmap:").count(), 2);
        assert_eq!(out.matches("a=fmtp:").count(), 1);
        // None of those variants is a second declared codec either: 98 stays trimmed.
        assert!(!out.contains("a=rtpmap:98"));
    }

    /// `B|orphan_rtx_false` and `B|fec_pair_false`: an RTX bound to a *trimmed* primary is dropped even
    /// though its apt names a real payload type, and an RTX bound to the retained flexfec-03 is dropped
    /// too because flexfec-03 is not a declared codec.
    #[test]
    fn a_repair_of_a_trimmed_stream_is_not_a_repair_of_a_kept_one() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 98 99 112 113\r\na=mid:3\r\n\
a=rtpmap:96 VP8/90000\r\na=rtpmap:98 H264/90000\r\na=fmtp:99 apt=98\r\n\
a=rtpmap:99 rtx/90000\r\na=rtpmap:112 flexfec-03/90000\r\na=fmtp:112 apt=98\r\n\
a=rtpmap:113 rtx/90000\r\na=fmtp:113 apt=112\r\n";
        let out = prioritize_publisher_codec(answer, "video/VP8", None, true);
        assert_eq!(formats(&out), "96 112");
        assert!(!out.contains("a=fmtp:99 apt=98"));
        assert!(!out.contains("a=fmtp:113 apt=112"));
        assert!(out.contains("a=fmtp:112 apt=98\r\n"));
    }

    /// `C|comply=false|trim=true|prefer="video/H265"` => the answer is byte-identical: no receiver codec
    /// is H265, so the reference returns before it reorders and never trims on a declaration the client
    /// did not offer.
    #[test]
    fn a_declaration_the_offered_list_does_not_carry_neither_trims_nor_reorders() {
        for (mime, trims) in [
            ("video/H265", true),
            ("video/AV1", true),
            ("VP8", true),
            ("", true),
        ] {
            assert_eq!(
                prioritize_publisher_codec(VIDEO, mime, None, trims),
                VIDEO,
                "{mime:?}"
            );
        }
    }

    /// `B|prefer_no_slash_false` is inert only because every codec in that fixture is a *known* name:
    /// `GetMimeTypeCodec` yields `MimeTypeCodecUnknown` for a slash-less declaration and for an unknown
    /// name alike, and two unknown values compare equal.
    #[test]
    fn two_unrecognized_codec_names_match_each_other_through_the_unknown_identity() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98\r\na=mid:4\r\n\
a=rtpmap:96 bogus/90000\r\na=rtpmap:97 VP8/90000\r\na=fmtp:97 apt=96\r\n\
a=rtpmap:98 rtx/90000\r\na=fmtp:98 apt=96\r\n";
        let out = prioritize_publisher_codec(answer, "VP8", None, true);
        assert_eq!(formats(&out), "96 98");
        assert!(!out.contains("a=rtpmap:97"));
        assert_eq!(
            formats(&prioritize_publisher_codec(
                answer,
                "video/bogus",
                None,
                true
            )),
            "96 98",
            "a known-prefix/unknown-name declaration is the same identity"
        );
        assert_eq!(
            formats(&prioritize_publisher_codec(answer, "video/VP9", None, true)),
            "96 97 98",
            "the slash-less form never reaches the table, so VP9 does not name 97"
        );
    }

    /// The `a=fmtp` that pion compares is the *receiver's*, i.e. the offerer's verbatim text
    /// (`codecsFromMediaDescription`), not whatever the answerer rendered locally.
    #[test]
    fn the_apt_compare_reads_the_offered_text_and_not_the_answer_s_own() {
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\na=mid:5\r\n\
a=rtpmap:96 VP8/90000\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\n";
        let offered = "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\na=mid:5\r\n\
a=rtpmap:96 VP8/90000\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97  apt=96\r\n";
        assert_eq!(
            formats(&prioritize_publisher_codec(
                answer,
                "video/VP8",
                Some(offered),
                true
            )),
            "96",
            "the offer's leading space is part of the string the reference looks up"
        );
        assert_eq!(
            formats(&prioritize_publisher_codec(answer, "video/VP8", None, true)),
            "96 97",
            "with no peer description to read, the answer's own line stands in"
        );
        assert_eq!(
            formats(&prioritize_publisher_codec(
                answer,
                "video/VP8",
                Some(offered),
                false
            )),
            "96 97",
            "a complying build never consults it"
        );
    }

    /// A payload-type-keyed delete must not eat a wildcard feedback line, and an LF-only section keeps
    /// its line endings.
    #[test]
    fn a_trim_keeps_the_wildcard_feedback_and_the_line_ending_style() {
        let lf = "m=video 9 UDP/TLS/RTP/SAVPF 96 97 98\na=mid:6\na=rtcp-fb:* transport-cc\n\
a=rtcp-fb:* nack\na=rtpmap:96 VP8/90000\na=rtpmap:98 H264/90000\n";
        let out = prioritize_publisher_codec(lf, "video/VP8", None, true);
        assert_eq!(
            out,
            "m=video 9 UDP/TLS/RTP/SAVPF 96\na=mid:6\na=rtcp-fb:* transport-cc\n\
a=rtcp-fb:* nack\na=rtpmap:96 VP8/90000\n"
        );
    }
    /// The cut is at the **first** `/` and the prefix is never inspected, so a declaration no media engine
    /// would write still selects the same identity (`transport.go:3633`).
    #[test]
    fn an_unrecognized_media_prefix_still_names_the_codec() {
        for mime in ["webrtc/H264", "H264/h264", "/H264"] {
            assert_eq!(
                prioritize_publisher_codec(VIDEO, mime, None, true),
                prioritize_publisher_codec(VIDEO, "video/H264", None, true),
                "{mime:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// FlexFEC-03 answer negotiation (SPEC-0079 U1d)
// ---------------------------------------------------------------------------

/// Local offer mapping from protoCodecs.FlexFEC03CodecParameters.
/// Answers use the remote codec's negotiated name, rate and channels.
const FLEXFEC03_RTPMAP: &str = "flexfec-03/90000";

/// `SDPFmtpLine` of the same registry entry. Go never parses or enforces `repair-window`
/// (`pkg/sfu/flexfec/decoder.go` fixes the window), so it only participates in the match.
const FLEXFEC03_PARAMS: [(&str, &str); 1] = [("repair-window", "10000000")];

/// An offered repair codec that survives the match, with the attribute text Go echoes.
pub(crate) struct FlexFecOffer {
    pt: String,
    mapping: String,
    fmtp: Option<String>,
    transport_cc_count: usize,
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
    // Pion lowercases keys and overwrites earlier entries in the same line.
    FLEXFEC03_PARAMS.iter().any(|(key, want)| {
        split_params(params)
            .filter(|(k, _)| k.eq_ignore_ascii_case(key))
            .last()
            .is_some_and(|(_, value)| !value.eq_ignore_ascii_case(want))
    })
}

fn flexfec_mapping(encoding: &str) -> Option<String> {
    if encoding.contains(' ') {
        return None;
    }
    let mut fields = encoding.split('/');
    let name = fields.next()?;
    if !name.eq_ignore_ascii_case("flexfec-03") {
        return None;
    }
    // Pion defaults an omitted or zero clock for comparison only.
    // A malformed rate fails SDP codec parsing before that comparison.
    let rate = fields.next().unwrap_or("0");
    if !rate.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let clock = rate.parse::<u32>().ok()?;
    if !matches!(clock, 0 | 90000) {
        return None;
    }
    // codecsFromMediaDescription ignores invalid uint16 channel counts.
    let channels = fields.next()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    match channels {
        0 => Some(format!("{name}/{clock}")),
        1 => Some(format!("{name}/{clock}/1")),
        _ => None,
    }
}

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
        // RTP has a seven-bit PT. A zero repair PT leaves the peer's
        // LiveKit decoder unconfigured even if the rtpmap names FlexFEC.
        if !matches!(pt.parse::<u8>(), Ok(1..=127)) {
            continue;
        }
        let prefix = format!("a=rtpmap:{pt} ");
        let Some(mapping) = lines.iter()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(flexfec_mapping)
        else {
            continue;
        };
        // Pion keeps the first nonempty fmtp line for a payload.
        let prefix = format!("a=fmtp:{pt} ");
        let fmtp = lines.iter()
            .filter_map(|l| l.strip_prefix(&prefix))
            .map(str::trim)
            .find(|p| !p.is_empty());
        if fmtp.is_some_and(flexfec_params_conflict) {
            continue;
        }
        // FlexFEC03CodecParameters only registers transport-cc. Pion
        // preserves explicit duplicates but adds wildcard feedback only
        // when the payload has no matching explicit entry.
        let mut transport_cc_count = 0usize;
        let mut wildcard = false;
        for line in &lines {
            let Some((target, feedback)) = line
                .strip_prefix("a=rtcp-fb:")
                .and_then(|value| value.split_once(' '))
            else {
                continue;
            };
            if feedback != "transport-cc" {
                continue;
            }
            if target == pt {
                transport_cc_count += 1;
            } else if target == "*" {
                wildcard = true;
            }
        }
        out.push(FlexFecOffer {
            pt: pt.to_string(),
            mapping,
            fmtp: fmtp.map(str::to_owned),
            transport_cc_count: transport_cc_count.max(usize::from(wildcard)),
        });
    }
    out
}

/// `(a=mid, flexfec-03 payload type)` for every video section that names the codec, in document
/// order. Go gates `bindFEC` on the negotiated codec list (`pkg/sfu/downtrack_fec.go:38-40`) and
/// keeps the first match, so only the leading type of a section is reported.
pub(crate) fn video_flexfec_pts(sdp: &str) -> Vec<(String, u8)> {
    let mut out = Vec::new();
    for section in split_sections(sdp).1 {
        if section_kind(section) != Some("video") {
            continue;
        }
        let Some(mid) = section_mid(section) else {
            continue;
        };
        if let Some(pt) = section_flexfec_pt(section) {
            out.push((mid.to_string(), pt));
        }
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
                out.push_str(&format!("a=rtpmap:{} {}", a.pt, a.mapping));
                out.push_str(nl);
                if let Some(fmtp) = &a.fmtp {
                    out.push_str(&format!("a=fmtp:{} {}", a.pt, fmtp));
                    out.push_str(nl);
                }
                for _ in 0..a.transport_cc_count {
                    out.push_str(&format!("a=rtcp-fb:{} transport-cc", a.pt));
                    out.push_str(nl);
                }
            }
        }
    }
    Some(out)
}

/// Go's fixed flexfec-03 payload type (`protoCodecs.FlexFEC03CodecParameters`, registered into
/// the media engine at `pkg/rtc/mediaengine.go:139-147`), which is what a Go server offers on
/// every video sender it protects.
pub(crate) const FLEXFEC03_OFFER_PT: u8 = 115;

/// Offer a downstream FlexFEC-03 repair stream on a sending video section the way pion's
/// `addSenderSDP` does (`pion/webrtc sdp.go:465-512`): the repair payload type joins the m-line,
/// `a=ssrc-group:FEC-FR <media> <repair>` pairs the two streams and the repair SSRC gets the same
/// `cname`/`msid` as the media it protects. Registering the codec is what makes pion allocate the
/// FEC SSRC at all (`pkg/rtc/mediaengine.go:139-147`, "makes pion allocate FEC SSRCs for video
/// senders and emit a=ssrc-group:FEC-FR in offers").
///
/// str0m has no codec slot for flexfec-03, so this is a text munge of the offer str0m built,
/// appended at the section tail: every `a=ssrc:<media>` line of the section is cloned onto the
/// repair SSRC verbatim, so the mirror is syntax-agnostic and stays canonical whichever spelling the
/// section uses. The lines str0m already wrote keep their exact order and ending, which is what
/// makes the result diffable against an unmunged offer.
/// Returns `None` when the section is not a video sender that has source attributes for `media`,
/// when the payload type or the repair SSRC is already used there, or when flexfec-03 is offered.
pub(crate) fn offer_flexfec(section: &str, media: u32, repair: u32, pt: u8) -> Option<String> {
    if section_kind(section) != Some("video") {
        return None;
    }
    let repair_lines = repair_source_lines(section, media, repair)?;
    if section_pt_taken(section, pt)
        || section.lines().any(|l| {
            rtpmap_body(l).is_some_and(|(_, name, _, _)| name.eq_ignore_ascii_case("flexfec-03"))
        })
    {
        return None;
    }
    // Keep each line with its own ending so the munged section cannot grow or lose a trailing
    // newline relative to str0m's offer.
    let pt_text = pt.to_string();
    let mut lines: Vec<(String, &str)> = Vec::new();
    for line in section.split_inclusive('\n') {
        let body = strip_eol(line);
        lines.push((body.to_string(), &line[body.len()..]));
    }
    let first = lines.iter().position(|(l, _)| l.starts_with("m=video"))?;
    lines[first].0 = format!("{} {}", lines[first].0, pt_text);

    let nl = eol(section);
    let mut tail: Vec<String> = vec![
        format!("a=rtpmap:{pt} {FLEXFEC03_RTPMAP}"),
        format!("a=fmtp:{pt} repair-window=10000000"),
        format!("a=rtcp-fb:{pt} transport-cc"),
    ];
    tail.extend(repair_lines);

    let mut out = String::with_capacity(section.len() + 128);
    for (line, ending) in &lines {
        out.push_str(line);
        out.push_str(if ending.is_empty() { nl } else { ending });
    }
    for line in tail {
        out.push_str(&line);
        out.push_str(nl);
    }
    Some(out)
}

/// Whether a video section already uses a payload type, in its m-line or in an `a=rtpmap`.
/// This is the same collision rule `offer_flexfec` refuses on, so a type this says is free can
/// always be offered there.
fn section_pt_taken(section: &str, pt: u8) -> bool {
    let pt_text = pt.to_string();
    section.lines().any(|l| {
        l.strip_prefix("m=video")
            .is_some_and(|f| f.split_whitespace().any(|p| p == pt_text))
            || rtpmap_body(l).is_some_and(|(cand, _, _, _)| cand == pt_text)
    })
}

/// The media stream a sending section protects: the primary of its `a=ssrc-group:FID` when the
/// sender has an RTX pair, else the first `a=ssrc:` attribute it carries. pion writes the repair
/// group against `encodings[0].SSRC` (`pion/webrtc sdp.go:465-512`), which is the same stream.
pub(crate) fn send_section_ssrc(section: &str) -> Option<u32> {
    let mut first = None;
    for line in section.lines() {
        let line = line.trim_end_matches(['\r', '\n']);
        if let Some(rest) = line.strip_prefix("a=ssrc-group:FID")
            && let Some(primary) = rest.split_whitespace().next()
            && let Ok(id) = primary.parse::<u32>()
        {
            return Some(id);
        }
        if first.is_none()
            && let Some(rest) = line.strip_prefix("a=ssrc:")
            && let Some(id) = rest.split([' ', '\t']).next()
        {
            first = id.parse::<u32>().ok();
        }
    }
    first
}

/// Every SSRC a section names, from `a=ssrc:` attributes and from the members of
/// `a=ssrc-group:` lines (whose first field is the group semantics, not an SSRC).
pub(crate) fn section_ssrcs(section: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for line in section.lines() {
        let line = line.trim_end_matches(['\r', '\n']);
        let ids: Box<dyn Iterator<Item = &str>> = if let Some(rest) = line.strip_prefix("a=ssrc:") {
            Box::new(rest.split([' ', '\t']).take(1))
        } else if let Some(rest) = line.strip_prefix("a=ssrc-group:") {
            Box::new(rest.split_whitespace().skip(1))
        } else {
            continue;
        };
        for id in ids {
            if let Ok(id) = id.parse::<u32>()
                && !out.contains(&id)
            {
                out.push(id);
            }
        }
    }
    out
}

/// The payload type to offer flexfec-03 on for a video section: Go's fixed 115
/// (`protoCodecs.FlexFEC03CodecParameters`), else the first free dynamic type. `offer_flexfec`
/// refuses a taken type, so this is what keeps an offer that deviates from Go's constant able to
/// declare a repair stream at all.
pub(crate) fn flexfec_send_pt(section: &str) -> Option<u8> {
    std::iter::once(FLEXFEC03_OFFER_PT)
        .chain(96..=127)
        .find(|pt| !section_pt_taken(section, *pt))
}

/// Every SSRC an entire description names, so a minted repair SSRC cannot collide with a stream in
/// another section of the same peer connection.
pub(crate) fn sdp_ssrcs(sdp: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for section in split_sections(sdp).1 {
        for id in section_ssrcs(section) {
            if !out.contains(&id) {
                out.push(id);
            }
        }
    }
    out
}

/// The repair stream one offer section declares, i.e. what pion allocates for
/// `RTPEncodingParameters.FEC.SSRC` once the flexfec-03 codec is registered
/// (`pkg/rtc/mediaengine.go:139-147`) and `addSenderSDP` writes into the section
/// (`pion/webrtc sdp.go:465-512`). str0m has no flexfec-03 codec slot, so the numbers are minted
/// here from the section text instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FecSendDecl {
    /// The protected media SSRC, i.e. the first member of `a=ssrc-group:FEC-FR`.
    pub media: u32,
    /// The repair SSRC, i.e. its second member and Go's `t.SSRCForwardErrorCorrection()`.
    pub repair: u32,
    /// The flexfec-03 payload type appended to the m-line.
    pub pt: u8,
}

/// Offer a repair stream on a sending video section, or `None` when the section cannot carry one
/// (not a sendonly video sender, no source attributes, or no payload type left to use). `mint`
/// hands out a candidate repair SSRC and is asked again while it names a stream the section already
/// has.
pub(crate) fn offer_fec_send(
    section: &str,
    mut mint: impl FnMut() -> u32,
) -> Option<(String, FecSendDecl)> {
    if section_kind(section) != Some("video") || section_direction(section) != Some("sendonly") {
        return None;
    }
    let media = send_section_ssrc(section)?;
    let pt = flexfec_send_pt(section)?;
    let used = section_ssrcs(section);
    let repair = (0..8).find_map(|_| {
        let candidate = mint();
        (candidate != 0 && !used.contains(&candidate)).then_some(candidate)
    })?;
    let munged = offer_flexfec(section, media, repair, pt)?;
    Some((munged, FecSendDecl { media, repair, pt }))
}

/// The repair stream's own section lines, exactly as pion's `addSenderSDP` writes them
/// (`pion/webrtc sdp.go:465-512`): the media stream's source attributes mirrored onto the repair
/// SSRC, then `a=ssrc-group:FEC-FR <media> <repair>`. The mirror is syntax-agnostic so whichever
/// spelling the section uses (`cname`, `msid`, `mslabel`, `label`) is copied verbatim, which also
/// means a caller that rewrote the media's `a=msid` first hands the same identity to the repair.
///
/// `None` when the section has no attribute for `media` to mirror, or when it already names a
/// repair stream, so a second pass of the same munge is a no-op.
fn repair_source_lines(section: &str, media: u32, repair: u32) -> Option<Vec<String>> {
    let prefix = format!("a=ssrc:{media} ");
    let repair_prefix = format!("a=ssrc:{repair} ");
    let mut lines: Vec<String> = section
        .lines()
        .filter(|l| l.starts_with(&prefix))
        .map(|l| format!("a=ssrc:{repair} {}", &l[prefix.len()..]))
        .collect();
    if lines.is_empty()
        || section
            .lines()
            .any(|l| l.starts_with(&repair_prefix) || l.starts_with("a=ssrc-group:FEC-FR"))
    {
        return None;
    }
    lines.push(format!("a=ssrc-group:FEC-FR {media} {repair}"));
    Some(lines)
}

/// The flexfec-03 payload type a section already names. Go reports the negotiated type off the same
/// `a=rtpmap` list (`pkg/sfu/downtrack_fec.go:33-41`), so this is the answer's own fact rather than
/// a re-read of the offer.
fn section_flexfec_pt(section: &str) -> Option<u8> {
    offered_flexfec(section).first()?.pt.parse().ok()
}

/// Declare a repair stream on a **single-PC answer** section, i.e. what pion does for a server-side
/// sender on a send-side peer connection. Registering flexfec-03 in that media engine
/// (`pkg/rtc/config.go:128-133` unioned at `pkg/rtc/transport.go:366-372` for
/// `IsSendSide`, which is one-shot and single-PC `pkg/rtc/transportmanager.go:168`) makes every
/// video sender allocate `encoding.FEC.SSRC` (`pion/webrtc rtpsender.go:210-212`), and
/// `addSenderSDP` writes that into the *answer* too, not only an offer (`sdp.go:477-487`).
///
/// Unlike the offer route, the payload type is not ours to choose: pion answers with the type the
/// offerer used (`filterCodecs`, so a client that never offered flexfec-03 gets no repair stream
/// and no codec line at all), so the block comes from `negotiate_flexfec` and the minted number is
/// only the SSRC. `declared` is the section's existing declaration, which keeps a renegotiation
/// from moving the repair sequence space out from under a live encoder.
pub(crate) fn answer_fec_send(
    section: &str,
    offered: &str,
    declared: Option<FecSendDecl>,
    mut mint: impl FnMut() -> u32,
) -> Option<(String, FecSendDecl)> {
    if section_kind(section) != Some("video") || section_direction(section) != Some("sendonly") {
        return None;
    }
    // A retained answer mapping is not proof of a current negotiation.
    // Go binds the first negotiated repair codec on this transceiver.
    let pt = section_flexfec_pt(offered)?;
    let with_codec = match section_flexfec_pt(section) {
        Some(existing) if existing == pt => section.to_owned(),
        Some(_) => return None,
        None => negotiate_flexfec(section, offered)?,
    };
    let media = send_section_ssrc(&with_codec)?;
    let used = section_ssrcs(&with_codec);
    let repair = match declared {
        Some(d) if d.media == media && d.pt == pt && !used.contains(&d.repair) => d.repair,
        _ => (0..8).find_map(|_| {
            let candidate = mint();
            (candidate != 0 && !used.contains(&candidate)).then_some(candidate)
        })?,
    };
    let repair_lines = repair_source_lines(&with_codec, media, repair)?;
    let nl = eol(&with_codec);
    let mut out = with_codec;
    if !out.ends_with('\n') {
        out.push_str(nl);
    }
    for line in repair_lines {
        out.push_str(&line);
        out.push_str(nl);
    }
    Some((out, FecSendDecl { media, repair, pt }))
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
        let at = lines
            .iter()
            .position(|l| *l == "a=rtpmap:53 flexfec-03/90000")
            .unwrap();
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
    fn repair_feedback_intersects_the_registered_codec_and_expands_wildcards() {
        for (feedback, count) in [
            ("* transport-cc", 1),
            ("53 nack", 0),
            ("53 goog-remb", 0),
            ("96 transport-cc", 0),
            ("53 transport-cc", 1),
            ("53 transport-cc\r\na=rtcp-fb:* transport-cc", 1),
            ("53 transport-cc\r\na=rtcp-fb:53 transport-cc", 2),
        ] {
            let offer = video_offer(&format!(
                "a=rtpmap:53 flexfec-03/90000\r\na=rtcp-fb:{feedback}\r\n"
            ));
            let out = negotiate_flexfec(&answer(), &offer).unwrap();
            let actual: Vec<_> = out.lines().filter(|l| l.starts_with("a=rtcp-fb:53 ")).collect();
            assert_eq!(actual, vec!["a=rtcp-fb:53 transport-cc"; count], "{feedback}");
        }
    }

    #[test]
    fn fmtp_is_preserved_and_absent_feedback_is_omitted() {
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
            &video_offer(
                "a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 apt=98;repair-window=10000000\r\n",
            ),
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
        let offer =
            video_offer("a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 REPAIR-WINDOW=10000000\r\n");
        assert!(negotiate_flexfec(&answer(), &offer).is_some());
    }

    #[test]
    fn flexfec_matches_pion_channel_clock_and_window_rules() {
        for (rate, normalized) in [
            ("90000/01", "90000/1"),
            ("90000/0", "90000"),
            ("90000/65536", "90000"),
            ("0", "0"),
        ] {
            let offer = video_offer(&format!("a=rtpmap:53 FLEXFEC-03/{rate}\r\n"));
            let out = negotiate_flexfec(&answer(), &offer).unwrap();
            assert!(out.contains(&format!("a=rtpmap:53 FLEXFEC-03/{normalized}\r\n")));
            assert_eq!(section_flexfec_pt(&offer), Some(53));
        }
        for rate in ["bad", "4294967296", "90000/2"] {
            let offer = video_offer(&format!("a=rtpmap:53 flexfec-03/{rate}\r\n"));
            assert_eq!(section_flexfec_pt(&offer), None);
            assert!(negotiate_flexfec(&answer(), &offer).is_none());
        }
        for (params, accepted) in [
            ("repair-window=1;REPAIR-WINDOW=10000000", true),
            ("repair-window=10000000;repair-window=1", false),
            ("repair-window=1\r\na=fmtp:53 repair-window=10000000", false),
            ("repair-window=10000000\r\na=fmtp:53 repair-window=1", true),
        ] {
            let offer = video_offer(&format!(
                "a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 {params}\r\n"
            ));
            assert_eq!(negotiate_flexfec(&answer(), &offer).is_some(), accepted);
        }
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
        let rtx_only =
            "m=video 9 UDP/TLS/RTP/SAVPF 99\r\na=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n";
        assert_eq!(negotiate_flexfec(rtx_only, &offer), None);
    }

    #[test]
    fn multiple_offered_repair_types_all_survive_in_offer_order() {
        let offer =
            video_offer("a=rtpmap:115 flexfec-03/90000\r\na=rtpmap:53 flexfec-03/90000\r\n");
        let offer = offer.replace("98 99 96 97 53", "98 99 96 97 53 115");
        let out = negotiate_flexfec(&answer(), &offer).expect("negotiated");
        assert_eq!(
            mline(&out),
            "m=video 9 UDP/TLS/RTP/SAVPF 98 99 96 53 115 97"
        );
    }
}

#[cfg(test)]
mod fec_answer_send_tests {
    use super::*;

    /// A str0m-shaped single-PC answer section for a down track: the client offered the section
    /// `recvonly`, so the server answers `sendonly` and owns the source attributes.
    fn send_answer() -> String {
        "m=video 9 UDP/TLS/RTP/SAVPF 98 99\r\na=mid:2\r\na=sendonly\r\n\
         a=rtpmap:98 VP8/90000\r\na=rtcp-fb:98 nack\r\na=rtpmap:99 rtx/90000\r\n\
         a=fmtp:99 apt=98\r\na=ssrc:3001 cname:c1\r\na=ssrc:3001 msid:s2 t2\r\n\
         a=ssrc-group:FID 3001 3002\r\n"
            .to_string()
    }

    /// The client's own section for it, naming flexfec-03 as a receiver on its own type.
    fn recv_offer(codec: &str) -> String {
        format!(
            "m=video 9 UDP/TLS/RTP/SAVPF 98 99 53\r\na=mid:2\r\na=recvonly\r\n\
             a=rtpmap:98 VP8/90000\r\na=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n{codec}"
        )
    }

    const FLEXFEC_IN_OFFER: &str =
        "a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 repair-window=10000000\r\n";

    #[test]
    fn retained_flexfec_mapping_requires_a_matching_current_offer() {
        let offer = recv_offer(FLEXFEC_IN_OFFER);
        let retained = negotiate_flexfec(&send_answer(), &offer).unwrap();
        assert!(answer_fec_send(&retained, &offer, None, || 7000).is_some());
        for changed in [
            recv_offer(""),
            offer.replace("53", "54"),
            offer.replace("flexfec-03/90000", "flexfec-03/45000"),
        ] {
            assert!(answer_fec_send(&retained, &changed, None, || 7000).is_none());
        }
        let unlisted = retained.replace(" 53 ", " ");
        assert!(answer_fec_send(&unlisted, &offer, None, || 7000).is_none());
        for pt in ["0", "128", "255"] {
            let invalid = offer.replace("53", pt);
            assert!(video_flexfec_pts(&invalid).is_empty());
            assert!(answer_fec_send(&send_answer(), &invalid, None, || 7000).is_none());
        }
    }

    #[test]
    fn a_single_pc_answer_declares_a_repair_stream_on_the_offered_type() {
        let offer = recv_offer(FLEXFEC_IN_OFFER);
        let base = send_answer();
        let (out, decl) = answer_fec_send(&base, &offer, None, || 7_000).expect("declared");
        // pion keeps the offerer's payload type, so the answer differs from the offer route,
        // which is free to choose Go's 115.
        assert_eq!(
            decl,
            FecSendDecl {
                media: 3001,
                repair: 7_000,
                pt: 53
            }
        );
        let lines: Vec<&str> = out.lines().map(str::trim_end).collect();
        assert_eq!(lines[0], "m=video 9 UDP/TLS/RTP/SAVPF 98 53 99");
        let added = [
            "a=rtpmap:53 flexfec-03/90000",
            "a=fmtp:53 repair-window=10000000",
            "a=ssrc:7000 cname:c1",
            "a=ssrc:7000 msid:s2 t2",
            "a=ssrc-group:FEC-FR 3001 7000",
        ];
        let kept: Vec<&str> = lines
            .iter()
            .skip(1)
            .copied()
            .filter(|l| !added.contains(l))
            .collect();
        let want: Vec<&str> = base
            .lines()
            .map(str::trim_end)
            .skip(1)
            .filter(|l| !l.starts_with("m=video"))
            .collect();
        assert_eq!(
            kept, want,
            "only the codec echo and the repair stream are written"
        );
        assert_eq!(lines.len(), want.len() + 1 + added.len());
        assert!(out.ends_with("\r\n"));
        // The block is the client's text, not the registry's invention: no 115 anywhere.
        assert!(!out.contains("115"));
        // And the section now states both facts the bind needs, read back the same way.
        assert_eq!(fec_fr_pairs(&out), vec![(7_000, 3001)]);
        assert_eq!(section_flexfec_pt(&out), Some(53));
        assert_eq!(video_flexfec_pts(&out), vec![("2".to_string(), 53u8)]);
    }

    #[test]
    fn a_section_the_client_did_not_offer_flexfec_for_gets_no_repair_stream() {
        // Go still allocates the FEC SSRC (the media engine has the codec), but nothing is
        // negotiated, so `bindFEC` never protects the track; inventing a type here would send
        // repairs the peer has no decoder keyed for.
        let offer = recv_offer("");
        assert_eq!(
            answer_fec_send(&send_answer(), &offer, None, || 7_000),
            None
        );
        // A conflicting shared parameter is refused the same way the receive-side munge refuses.
        let offer = recv_offer("a=rtpmap:53 flexfec-03/90000\r\na=fmtp:53 repair-window=1000\r\n");
        assert_eq!(
            answer_fec_send(&send_answer(), &offer, None, || 7_000),
            None
        );
    }

    #[test]
    fn only_a_sending_video_section_is_protected() {
        let offer = recv_offer(FLEXFEC_IN_OFFER);
        // The publisher leg of the same session is answered recvonly: it receives, so it gets no
        // repair stream of ours (its upstream FlexFEC is declared by the client instead).
        let recvonly = send_answer().replace("a=sendonly", "a=recvonly");
        assert_eq!(answer_fec_send(&recvonly, &offer, None, || 7_000), None);
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:2\r\na=sendonly\r\n\
                     a=rtpmap:111 opus/48000/2\r\na=ssrc:9 cname:c1\r\n";
        assert_eq!(answer_fec_send(audio, &offer, None, || 7_000), None);
        // No source attributes means nothing to mirror, so no section to protect.
        let bare = "m=video 9 UDP/TLS/RTP/SAVPF 98\r\na=mid:2\r\na=sendonly\r\n\
                    a=rtpmap:98 VP8/90000\r\n";
        assert_eq!(answer_fec_send(bare, &offer, None, || 7_000), None);
    }

    #[test]
    fn a_renegotiation_keeps_the_stream_it_already_announced() {
        let offer = recv_offer(FLEXFEC_IN_OFFER);
        let (once, decl) = answer_fec_send(&send_answer(), &offer, None, || 7_000).unwrap();
        // The section carries its own declaration now, so a second pass adds nothing: neither the
        // payload type nor the repair sequence space moves under a live encoder.
        assert_eq!(answer_fec_send(&once, &offer, Some(decl), || 8_000), None);
        assert_eq!(
            answer_fec_send(&send_answer(), &offer, Some(decl), || 8_000).unwrap(),
            (once.clone(), decl),
            "the declared repair SSRC is reused rather than minted afresh"
        );
        // A declaration that names a stream the section no longer has must not protect it either;
        // the sender moved, so the pair is minted again against the section's own primary.
        let moved = FecSendDecl {
            media: 4001,
            repair: 7_000,
            pt: 53,
        };
        let candidates = [3_002, 9_500];
        let mut asked = 0;
        let (out, decl) = answer_fec_send(&send_answer(), &offer, Some(moved), || {
            let v = candidates[asked.min(1)];
            asked += 1;
            v
        })
        .unwrap();
        assert_eq!(decl.media, 3001, "the FID primary of the section itself");
        assert_eq!(
            decl.repair, 9_500,
            "3002 is the section's rtx stream, so the next candidate wins"
        );
        assert!(out.contains("a=ssrc-group:FEC-FR 3001 9500"));
    }
}

#[cfg(test)]
mod flexfec_offer_tests {
    use super::*;

    /// A str0m-shaped sendonly video section: codec block, extension map, then the SSRC
    /// attributes and the FID group last.
    fn send_section() -> String {
        "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\n\
         c=IN IP4 0.0.0.0\r\n\
         a=mid:1\r\n\
         a=sendonly\r\n\
         a=rtpmap:96 VP8/90000\r\n\
         a=rtcp-fb:96 nack\r\n\
         a=rtpmap:97 rtx/90000\r\n\
         a=fmtp:97 apt=96\r\n\
         a=extmap:3 http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01\r\n\
         a=ssrc:1001 cname:stream-1\r\n\
         a=ssrc:1001 msid:stream-1 track-1\r\n\
         a=ssrc:2001 cname:stream-1\r\n\
         a=ssrc:2001 msid:stream-1 track-1\r\n\
         a=ssrc-group:FID 1001 2001\r\n"
            .to_string()
    }

    #[test]
    fn a_repair_stream_is_added_at_the_section_tail() {
        let base = send_section();
        let out = offer_flexfec(&base, 1001, 5_000, FLEXFEC03_OFFER_PT).expect("offered");
        let lines: Vec<&str> = out.lines().map(str::trim_end).collect();
        assert_eq!(lines[0], "m=video 9 UDP/TLS/RTP/SAVPF 96 97 115");
        // Nothing of str0m's own section moved: every original line keeps its place and text.
        let added = [
            "a=rtpmap:115 flexfec-03/90000",
            "a=fmtp:115 repair-window=10000000",
            "a=rtcp-fb:115 transport-cc",
            "a=ssrc:5000 cname:stream-1",
            "a=ssrc:5000 msid:stream-1 track-1",
            "a=ssrc-group:FEC-FR 1001 5000",
        ];
        let kept: Vec<&str> = lines
            .iter()
            .skip(1)
            .copied()
            .filter(|l| !added.contains(l))
            .collect();
        let want: Vec<&str> = base
            .lines()
            .map(str::trim_end)
            .skip(1)
            .filter(|l| !l.starts_with("m=video"))
            .collect();
        assert_eq!(kept, want);
        assert_eq!(lines.len(), want.len() + 1 + added.len());
        // The repair stream mirrors the media it protects, so a peer binds it to the same track.
        assert!(out.contains("a=ssrc:5000 cname:stream-1"));
        assert!(out.contains("a=ssrc-group:FEC-FR 1001 5000"));
        // Exactly one newline is added per line, including the last one.
        assert_eq!(out.split_inclusive('\n').count(), lines.len());
        assert!(out.ends_with("\r\n"));
        // The pairs of the munged section are what the receive-side reader reports.
        assert_eq!(fec_fr_pairs(&out), vec![(5_000, 1001)]);
        // ... and it is a section the answer-side munge can negotiate from.
        assert_eq!(offered_flexfec(&out).len(), 1);
    }

    #[test]
    fn offering_refuses_a_second_repair_stream_and_a_taken_payload_type() {
        let once = offer_flexfec(&send_section(), 1001, 5_000, FLEXFEC03_OFFER_PT).unwrap();
        assert_eq!(
            offer_flexfec(&once, 1001, 5_001, FLEXFEC03_OFFER_PT),
            None,
            "an offer already carrying flexfec-03 is left alone"
        );
        assert_eq!(
            offer_flexfec(&send_section(), 1001, 2001, FLEXFEC03_OFFER_PT),
            None,
            "2001 is the rtx SSRC of the same section"
        );
        for pt in [96, 97] {
            assert_eq!(
                offer_flexfec(&send_section(), 1001, 5_000, pt),
                None,
                "{pt} is already offered by the section"
            );
        }
        let other = offer_flexfec(&send_section(), 1001, 5_000, 116).unwrap();
        assert!(other.contains("a=ssrc-group:FEC-FR 1001 5000"));
        assert!(other.contains("m=video 9 UDP/TLS/RTP/SAVPF 96 97 116"));
    }

    #[test]
    fn only_a_video_sender_of_the_protected_stream_is_offered() {
        let base = send_section();
        assert_eq!(offer_flexfec(&base, 9_999, 5_000, FLEXFEC03_OFFER_PT), None);
        let audio = "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=ssrc:7 cname:x\r\n";
        assert_eq!(offer_flexfec(audio, 7, 5_000, FLEXFEC03_OFFER_PT), None);
        // A section with no source attributes for the media SSRC cannot be mirrored.
        let bare = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:1\r\na=sendonly\r\n\
                    a=rtpmap:96 VP8/90000\r\n";
        assert_eq!(offer_flexfec(bare, 1001, 5_000, FLEXFEC03_OFFER_PT), None);
        // Whatever attributes the media stream has are mirrored, in order and verbatim.
        let no_msid = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=ssrc:1001 cname:x\r\n";
        let out = offer_flexfec(no_msid, 1001, 5_000, FLEXFEC03_OFFER_PT).unwrap();
        assert!(out.contains("a=ssrc:5000 cname:x"));
        assert!(!out.contains("a=ssrc:5000 msid"));
        let full = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=ssrc:1001 cname:x\r\n\
                    a=ssrc:1001 msid:s t\r\na=ssrc:1001 mslabel:s\r\na=ssrc:1001 label:t\r\n";
        let out = offer_flexfec(full, 1001, 5_000, FLEXFEC03_OFFER_PT).unwrap();
        let mirrored: Vec<&str> = out
            .lines()
            .map(str::trim_end)
            .filter(|l| l.starts_with("a=ssrc:5000 "))
            .collect();
        assert_eq!(
            mirrored,
            [
                "a=ssrc:5000 cname:x",
                "a=ssrc:5000 msid:s t",
                "a=ssrc:5000 mslabel:s",
                "a=ssrc:5000 label:t"
            ]
        );
    }

    #[test]
    fn the_protected_stream_is_the_fid_primary_then_the_first_source_attribute() {
        // str0m writes media then rtx, joined by FID: the repair protects the first member.
        assert_eq!(send_section_ssrc(&send_section()), Some(1001));
        let reordered = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=ssrc-group:FID 7 8\r\n\
                         a=ssrc:1 cname:x\r\n";
        assert_eq!(send_section_ssrc(reordered), Some(7));
        let no_group =
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=ssrc:9 cname:x\r\na=ssrc:11 cname:x\r\n";
        assert_eq!(send_section_ssrc(no_group), Some(9));
        assert_eq!(
            send_section_ssrc("m=video 9 UDP/TLS/RTP/SAVPF 96\r\n"),
            None
        );
        // A group whose primary is not a number falls through to the attributes.
        assert_eq!(
            send_section_ssrc("a=ssrc-group:FID x 8\r\na=ssrc:12 cname:x\r\n"),
            Some(12)
        );
    }

    #[test]
    fn section_ssrcs_cover_attributes_and_group_members() {
        assert_eq!(section_ssrcs(&send_section()), vec![1001, 2001]);
        // FEC-FR members count as used, so a renegotiation never re-mints an announced repair SSRC.
        let offered = offer_flexfec(&send_section(), 1001, 5_000, FLEXFEC03_OFFER_PT).unwrap();
        assert_eq!(section_ssrcs(&offered), vec![1001, 2001, 5_000]);
        assert_eq!(
            section_ssrcs("a=ssrc-group:FID not a-number\r\n"),
            Vec::<u32>::new()
        );
    }

    #[test]
    fn the_offered_type_prefers_go_115_and_otherwise_walks_the_dynamic_range() {
        assert_eq!(flexfec_send_pt(&send_section()), Some(FLEXFEC03_OFFER_PT));
        // 115 in the m-line (a peer could not have taken our own offer's m-line, but a static type
        // mapping could) pushes the choice to the first free dynamic payload type.
        let taken = "m=video 9 UDP/TLS/RTP/SAVPF 96 115\r\n\
                     a=rtpmap:96 VP8/90000\r\na=rtpmap:97 rtx/90000\r\n";
        assert_eq!(flexfec_send_pt(taken), Some(98));
        // Every offered type agrees with what `offer_flexfec` accepts.
        let pt = flexfec_send_pt(&send_section()).unwrap();
        assert!(offer_flexfec(&send_section(), 1001, 5_000, pt).is_some());
    }

    #[test]
    fn offering_a_repair_stream_mints_from_the_section_it_writes() {
        let mut next = 5_000u32;
        let (out, decl) = offer_fec_send(&send_section(), || {
            next += 1;
            next - 1
        })
        .expect("offered");
        // The protected stream is the section's own primary, the type is Go's 115.
        assert_eq!(
            decl,
            FecSendDecl {
                media: 1001,
                repair: 5_000,
                pt: 115
            }
        );
        assert_eq!(fec_fr_pairs(&out), vec![(decl.repair, decl.media)]);
        assert_eq!(offered_flexfec(&out).len(), 1);
        // A minted SSRC that names an existing stream is refused, and the next candidate wins.
        let mut cands = [1001, 2001, 7_777].into_iter();
        let (_, decl) = offer_fec_send(&send_section(), || cands.next().unwrap_or(0)).unwrap();
        assert_eq!(decl.repair, 7_777);
        // Out of candidates, or on a section with nothing to protect, there is no offer.
        assert!(offer_fec_send(&send_section(), || 1001).is_none());
        assert!(offer_fec_send(&send_section(), || 0).is_none());
        assert!(offer_fec_send("m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n", || 1).is_none());
    }

    #[test]
    fn ssrc_across_sections_covers_every_group_member() {
        let sdp = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=ssrc:1 cname:x\r\n\
                   a=ssrc-group:FID 1 2\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
                   a=ssrc:3 cname:x\r\n";
        assert_eq!(sdp_ssrcs(sdp), vec![1, 2, 3]);
        assert_eq!(
            sdp_ssrcs("m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n"),
            Vec::<u32>::new()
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
        let Some(value) = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix("a=ssrc-group:")
        else {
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
            .filter_map(|l| {
                l.trim_end_matches(['\r', '\n'])
                    .strip_prefix("a=ssrc-group:")
            })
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
        let Some(payload_type) = section_flexfec_pt(section) else {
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

/// Factory.SetFECPair can precede BufferBase.Bind. A later media section
/// supplies the codec and mutable extensions even if it omits FEC-FR.
pub(crate) fn retained_fec_flows(
    sdp: &str,
    consolidated: bool,
    bindings: &std::collections::HashMap<u32, u32>,
    pairs: &mut Vec<(u32, u32)>,
) -> Vec<FecFlowDecl> {
    let mut pending = std::collections::HashMap::new();
    for (&repair, &media) in bindings {
        // Never choose between multiple repair sources by hash iteration order.
        pending.entry(media).and_modify(|id| *id = None).or_insert(Some(repair));
    }
    for &(_, media) in pairs.iter() {
        pending.remove(&media);
    }
    let mut flows = Vec::new();
    if pending.is_empty() {
        return flows;
    }
    for section in split_sections(sdp).1 {
        if section_kind(section) != Some("video")
            || matches!(section_direction(section), Some("recvonly" | "inactive"))
            || section.split_whitespace().nth(1) == Some("0")
        {
            continue;
        }
        for media in section_ssrcs(section) {
            let Some(Some(repair)) = pending.remove(&media) else { continue };
            // Include rejected codecs in the caller's normal retirement pass.
            pairs.push((repair, media));
            if let Some(payload_type) = section_flexfec_pt(section) {
                flows.push(FecFlowDecl {
                    media,
                    repair,
                    payload_type,
                    mutable_ext_ids: fec_mutable_ids(section, consolidated),
                });
            }
        }
    }
    flows
}

/// The `a=extmap:` ids of a section for the two URIs Go collects as mutable, in listing order.
/// The URI comparison is exact because Go's `switch ext.URI` matches the pion constants verbatim,
/// and the ids are only ever a set for the decoder (`SetMutableExtensionIDs` stores the list it
/// zeroes with), so Go's randomized map iteration order is not observable.
fn fec_mutable_ids(section: &str, consolidated: bool) -> Vec<u8> {
    let mut ids = Vec::new();
    for line in section.lines() {
        // `a=extmap:<id>[/<direction>] <uri>`; pion ignores the direction suffix.
        let Some(rest) = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix("a=extmap:")
        else {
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
    // Go zeroExtensions checks membership. Equivalent SDP offers must not
    // replace the decoder and discard repairs waiting for more media.
    ids.sort_unstable();
    ids.dedup();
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
        assert_eq!(fec_fr_pairs(sdp), vec![(1229968511, 3056252050), (2, 1)]);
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
        assert_eq!(
            fec_fr_pairs("a=ssrc-group:FEC-FR 4294967296 1\r\n"),
            Vec::new()
        );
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
        // Go uses zero as the unconfigured decoder payload type.
        let zero = publisher_section("a=rtpmap:119 flexfec-03/90000\r\na=ssrc-group:FEC-FR 5 6\r\n")
            .replace("119", "0");
        assert!(fec_flows(&zero, true).is_empty());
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

    #[test]
    fn an_answer_writes_ice_options_and_a_track_identity_only_where_pion_does() {
        let answer = "v=0\r\n\
o=str0m-0.24.1 1 2 IN IP4 0.0.0.0\r\n\
a=ice-options:trickle\r\n\
a=group:BUNDLE 0 1 2\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=ice-options:trickle\r\na=mid:0\r\na=recvonly\r\na=msid:x y\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtcp-mux\r\na=ice-options:trickle\r\na=sendonly\r\na=msid:s t\r\n\
m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:2\r\na=ice-options:renomination\r\na=sctp-port:5000\r\n";
        assert_eq!(
            align_answer_attributes(answer, "", false),
            "v=0\r\n\
o=- 1 2 IN IP4 0.0.0.0\r\n\
a=group:BUNDLE 0 1 2\r\n\
a=msid-semantic:WMS *\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=mid:0\r\na=recvonly\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=sendonly\r\na=msid:s t\r\n\
m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:2\r\na=sendrecv\r\na=sctp-port:5000\r\n",
            "pion answers with neither attribute at the session level, never writes `ice-options` \
             for a nil `CreateAnswer` option set, and only names a track on a section it sends; \
             `addTransceiverSDP` pairs `rtcp-mux` with `rtcp-rsize` (`sdp.go:560-561`) while \
             `addDataMediaSection` (`:388-391`) writes neither but does name `a=sendrecv` (`:390`), \
             and `NewJSEPSessionDescription` \
             (`jsep.go:69-90`) fixes the `o=` username"
        );
    }

    #[test]
    fn the_answer_rule_is_inert_once_the_text_matches_pion() {
        // Aligned input, including a sendrecv section that legitimately names its track.
        let aligned =
            "m=audio 9 X 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=sendrecv\r\na=msid:s t\r\n";
        assert_eq!(align_answer_attributes(aligned, "", false), aligned);
        // A valueless `a=msid` on a receiving section is the same attribute.
        assert_eq!(
            align_answer_attributes("m=audio 9 X 111\r\na=recvonly\r\na=msid\r\n", "", false),
            "m=audio 9 X 111\r\na=recvonly\r\n"
        );
        // `make_inactive` retires a send section; it no longer sends, so its identity goes too.
        assert_eq!(
            align_answer_attributes(
                "m=video 9 X 96\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=inactive\r\na=msid:s t\r\n",
                "",
                false
            ),
            "m=video 9 X 96\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=inactive\r\n"
        );
        // No `a=rtcp-mux` means nothing to pair, and a data section never gains one.
        assert_eq!(
            align_answer_attributes("m=audio 9 X 111\r\na=sendonly\r\n", "", false),
            "m=audio 9 X 111\r\na=sendonly\r\n"
        );
        // A data section never gains the rtcp pairing, and pion's `addDataMediaSection` names the
        // direction (`sdp.go:390`), so the aligned data shape carries it.
        assert_eq!(
            align_answer_attributes(
                "m=application 9 X webrtc-datachannel\r\na=rtcp-mux\r\na=mid:0\r\na=sendrecv\r\n",
                "",
                false
            ),
            "m=application 9 X webrtc-datachannel\r\na=rtcp-mux\r\na=mid:0\r\na=sendrecv\r\n"
        );
        // A chunk with no media section still loses the session-level advertisement, and pion's
        // session part always names the stream semantic.
        assert_eq!(
            align_answer_attributes("a=ice-options:trickle\r\n", "", false),
            "a=msid-semantic:WMS *\r\n"
        );
        // LF-only input keeps LF-only output, insertion included.
        assert_eq!(
            align_answer_attributes(
                "m=audio 9 X 111\na=rtcp-mux\na=recvonly\na=msid:x y\n",
                "",
                false
            ),
            "m=audio 9 X 111\na=rtcp-mux\na=rtcp-rsize\na=recvonly\n"
        );
        // A truncated final line still ends.
        assert_eq!(
            align_answer_attributes("m=audio 9 X 111\r\na=rtcp-mux", "", false),
            "m=audio 9 X 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\n"
        );
        // A session part that already matches pion is left byte-for-byte alone. The offer names the
        // bundle group, because an offer that does not is answered without one (see
        // `an_unbundled_offer_is_answered_on_one_transport_at_port_zero`).
        let aligned_head = "v=0\r\no=- 7 3 IN IP4 0.0.0.0\r\na=msid-semantic:WMS *\r\n\
                            a=extmap-allow-mixed\r\na=group:BUNDLE 0\r\n";
        assert_eq!(
            align_answer_attributes(
                aligned_head,
                "v=0\r\na=extmap-allow-mixed\r\na=group:BUNDLE 0\r\nm=audio 9 X 111\r\n",
                false
            ),
            aligned_head
        );
    }

    #[test]
    fn the_answer_session_lines_follow_pion_and_the_offer_session_part() {
        // What str0m writes when it echoes the client: its own `o=` username, the offerer's
        // `a=msid-semantic` value verbatim (space after the colon included), and an
        // `a=extmap-allow-mixed` line regardless of where the offer put it.
        let answer = "v=0\r\n\
o=str0m-0.24.1 2326208615662714505 2 IN IP4 0.0.0.0\r\n\
s=-\r\nt=0 0\r\n\
a=group:BUNDLE 0\r\n\
a=extmap-allow-mixed\r\n\
a=msid-semantic: WMS off\r\n\
a=msid-semantic: WMS again\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=recvonly\r\n";
        let expect_head = "v=0\r\no=- 2326208615662714505 2 IN IP4 0.0.0.0\r\n\
                           s=-\r\nt=0 0\r\na=group:BUNDLE 0\r\n";
        // Session-level in the offer: the answer keeps one allow-mixed line, next to pion's own
        // `WMS *` and with the duplicate semantic line collapsed. Both offers bundle their one
        // section, which is what keeps the answer's `a=group` line and port.
        assert_eq!(
            align_answer_attributes(
                answer,
                "v=0\r\na=extmap-allow-mixed\r\na=group:BUNDLE 0\r\nm=audio 9 X 111\r\n",
                false
            ),
            format!(
                "{expect_head}a=extmap-allow-mixed\r\na=msid-semantic:WMS *\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=recvonly\r\n"
            ),
            "`peerconnection.go:3280` appends `WMS *` and `populateSDP` (`sdp.go:809-811`) re-emits \
             the allow-mixed flag it read out of the offer's session attributes"
        );
        // Only media-level in the offer: `isExtMapAllowMixedSet` (`sdp.go:1223-1231`) walks
        // `desc.Attributes`, so the flag does not survive into the answer.
        assert_eq!(
            align_answer_attributes(
                answer,
                "v=0\r\na=group:BUNDLE 0\r\nm=audio 9 X 111\r\na=extmap-allow-mixed\r\n",
                false
            ),
            format!(
                "{expect_head}a=msid-semantic:WMS *\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=recvonly\r\n"
            )
        );
        // A valueless `o=` line still gets the dash username, and a session part with nothing else
        // left in it is still given the semantic line pion appends.
        assert_eq!(
            align_answer_attributes("o=\r\n", "", false),
            "o=-\r\na=msid-semantic:WMS *\r\n"
        );
        assert_eq!(
            align_answer_attributes("v=0", "v=0\r\na:extmap-allow-mixed\r\n", false),
            "v=0\r\na=msid-semantic:WMS *\r\n"
        );
    }

    #[test]
    fn the_answer_pass_leaves_a_rewritten_send_identity_alone() {
        // `rewrite_msid` runs earlier in the same munge, so the pair must compose.
        let section = "m=audio 9 X 111\r\na=rtcp-mux\r\na=sendonly\r\n";
        let sent = rewrite_msid(section, "PA_test|TR_loopback", "TR_loopback");
        let aligned = align_answer_attributes(&sent, "", false);
        assert_eq!(
            aligned,
            "m=audio 9 X 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=sendonly\r\n\
             a=msid:PA_test|TR_loopback TR_loopback\r\n",
            "the LiveKit subscription identity of a sending section survives: {sent}"
        );
    }

    #[test]
    fn the_answer_hoists_one_fingerprint_and_closes_only_the_first_section() {
        let answer = "v=0\r\n\
o=- 1 2 IN IP4 0.0.0.0\r\n\
a=group:BUNDLE 0 1\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n\
a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\n\
m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=fingerprint:sha-256 AA:BB\r\n\
a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\na=sctp-port:5000\r\n";
        assert_eq!(
            align_answer_attributes(answer, "", true),
            "v=0\r\n\
o=- 1 2 IN IP4 0.0.0.0\r\n\
a=group:BUNDLE 0 1\r\n\
a=msid-semantic:WMS *\r\n\
a=fingerprint:sha-256 AA:BB\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=recvonly\r\n\
a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\na=end-of-candidates\r\n\
m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n\
a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\na=sctp-port:5000\r\na=sendrecv\r\n",
            "`populateSDP` names the fingerprint once in the session part (`sdp.go:720-724`, \
             `:799-802`) and `populateLocalCandidates` closes only `MediaDescriptions[0]` \
             (`sdp.go:428-433`); the data section gains pion's `a=sendrecv` (`:390`)"
        );
        // A head that already names a fingerprint keeps its own and simply loses the sections'.
        let with_head_fp = "v=0\r\na=fingerprint:sha-256 CC:DD\r\nm=audio 9 X 111\r\n\
                            a=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n";
        assert_eq!(
            align_answer_attributes(with_head_fp, "", false),
            "v=0\r\na=fingerprint:sha-256 CC:DD\r\na=msid-semantic:WMS *\r\n\
             m=audio 9 X 111\r\na=recvonly\r\n"
        );
        // Idempotence: the aligned text is already what pion writes.
        let aligned = align_answer_attributes(answer, "", true);
        assert_eq!(align_answer_attributes(&aligned, "", true), aligned);
        // A chunk with no session part keeps its fingerprint rather than answering without one.
        let bare = "m=audio 9 X 111\r\na=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n";
        assert_eq!(
            align_answer_attributes(bare, "", true),
            "m=audio 9 X 111\r\na=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n\
             a=end-of-candidates\r\n"
        );
        // An answer whose first section already closes the list is not closed twice.
        let closed = "v=0\r\na=fingerprint:sha-256 AA:BB\r\n\
                      m=audio 9 X 111\r\na=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\n\
                      a=end-of-candidates\r\n";
        assert_eq!(
            align_answer_attributes(closed, "", true)
                .matches("a=end-of-candidates")
                .count(),
            1
        );
    }

    #[test]
    fn non_bundle_group_matches_only_the_mids_named_by_the_offer() {
        let offer = "v=0\r\na=group:LS 0 2\r\nm=audio 9 X 111\r\na=mid:0\r\nm=video 9 X 96\r\na=mid:1\r\nm=video 9 X 97\r\na=mid:2\r\n";
        assert_eq!(
            bundle_group_for_parser(offer),
            Some(offer.replace("group:LS", "group:BUNDLE"))
        );
    }

    #[test]
    fn wildcard_feedback_appends_only_missing_entries_after_explicit_feedback() {
        let offer = "a=rtcp-fb:* nack\na=rtcp-fb:96 transport-cc\na=rtcp-fb:* transport-cc\na=rtcp-fb:96 transport-cc\na=rtcp-fb:* nack\n";
        assert_eq!(feedback_for(offer, "96"), ["transport-cc", "transport-cc", "nack"]);
        assert_eq!(feedback_for(offer, "97"), ["nack", "transport-cc"]);
    }

    #[test]
    fn an_unbundled_offer_is_answered_on_one_transport_at_port_zero() {
        let offer = "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                     m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=sendonly\r\n\
                     m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:1\r\na=sendonly\r\n";
        // List the shared transport MIDs in section order.
        assert_eq!(
            bundle_group_for_parser(offer).as_deref(),
            Some(
                "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
                 a=group:BUNDLE 0 1\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=sendonly\r\n\
                 m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:1\r\na=sendonly\r\n"
            ),
            "the parser copy names both MIDs in section order"
        );
        assert_eq!(
            bundle_group_for_parser(&bundle_group_for_parser(offer).unwrap()),
            None,
            "once the line is there the offer is left alone"
        );
        // A section str0m could not match by mid keeps the client's text untouched.
        assert_eq!(
            bundle_group_for_parser(
                "v=0\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=sendonly\r\n"
            ),
            None
        );
        assert_eq!(
            bundle_group_for_parser(&offer.replace("m=audio 9", "m=audio 0")),
            None,
            "a rejected section cannot be promoted to bundle-only"
        );
        // And a bundled offer is never rewritten.
        assert_eq!(
            bundle_group_for_parser(
                "v=0\r\nt=0 0\r\na=group:BUNDLE 0\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=sendonly\r\n"
            ),
            None
        );

        let answer = "v=0\r\no=str0m-0.24.1 1 2 IN IP4 127.0.0.1\r\na=group:BUNDLE 0 1\r\n\
                      m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\n\
                      a=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n\
                      a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\n\
                      m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtcp-mux\r\n\
                      a=fingerprint:sha-256 AA:BB\r\na=recvonly\r\n";
        assert_eq!(
            align_answer_attributes(answer, offer, true),
            "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\na=msid-semantic:WMS *\r\n\
             a=fingerprint:sha-256 AA:BB\r\n\
             m=audio 0 UDP/TLS/RTP/SAVPF 111\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=recvonly\r\n\
             a=candidate:1 1 udp 1 10.0.0.1 5000 typ host\r\na=end-of-candidates\r\n\
             m=video 0 UDP/TLS/RTP/SAVPF 96\r\na=rtcp-mux\r\na=rtcp-rsize\r\na=recvonly\r\n",
            "`bundleMatch` misses every section, so `populateSDP` zeroes each port (`sdp.go:781-786`) \
             and `bundleCount == 0` drops the group line (`sdp.go:818-820`)"
        );
        // The answer keeps its ports when the offer does bundle, and when there is no offer to read.
        let bundled_offer = bundle_group_for_parser(offer).unwrap();
        assert_eq!(
            align_answer_attributes(answer, &bundled_offer, false)
                .matches(" 9 UDP")
                .count(),
            2
        );
        assert_eq!(
            align_answer_attributes(answer, "", false)
                .matches(" 9 UDP")
                .count(),
            2,
            "an empty offer text is not an unbundled offer"
        );
        // Zeroing is idempotent and leaves the protocol and format lists alone.
        let aligned = align_answer_attributes(answer, offer, true);
        assert_eq!(align_answer_attributes(&aligned, offer, true), aligned);
        assert_eq!(
            zero_mline_port("m=audio 9"),
            "m=audio 9",
            "no format list to preserve means no rewrite"
        );
    }

    #[test]
    fn an_application_section_is_answered_sendrecv_in_pions_slot() {
        // str0m writes no direction line for its data section, so the line is missing entirely.
        let answer = "v=0\r\no=- 1 2 IN IP4 0.0.0.0\r\na=group:BUNDLE 2\r\n\
                      m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n\
                      a=mid:2\r\na=sctp-port:5000\r\n";
        assert_eq!(
            align_answer_attributes(answer, "", false),
            "v=0\r\no=- 1 2 IN IP4 0.0.0.0\r\na=group:BUNDLE 2\r\na=msid-semantic:WMS *\r\n\
             m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n\
             a=mid:2\r\na=sendrecv\r\na=sctp-port:5000\r\n",
            "`addDataMediaSection` names `a=sendrecv` right after the mid (`sdp.go:389-390`)"
        );
        // A direction the engine did write is replaced in pion's slot, never kept alongside it.
        for wrong in ["a=recvonly", "a=inactive", "a=sendonly"] {
            let section = format!("m=application 9 X webrtc-datachannel\r\n{wrong}\r\na=mid:2\r\n");
            assert_eq!(
                align_answer_attributes(&section, "", false),
                "m=application 9 X webrtc-datachannel\r\na=mid:2\r\na=sendrecv\r\n",
                "the offer's direction does not reach the data section: {section}"
            );
            assert_eq!(
                align_answer_attributes(&section, "", false)
                    .split_inclusive('\n')
                    .filter(|l| is_direction_line(strip_eol(l)))
                    .count(),
                1,
                "exactly one direction line per section"
            );
        }
        // Only the data section is affected: a media section answers with the transceiver's own
        // direction (`sdp.go:652`) and one that names none keeps it that way.
        let av = "m=audio 9 X 111\r\na=recvonly\r\nm=video 9 X 96\r\na=sendonly\r\n\
                  m=application 9 X webrtc-datachannel\r\n";
        assert_eq!(
            align_answer_attributes(av, "", false),
            "m=audio 9 X 111\r\na=recvonly\r\nm=video 9 X 96\r\na=sendonly\r\n\
             m=application 9 X webrtc-datachannel\r\na=sendrecv\r\n",
            "a data section without an `a=mid` still gains the line, appended at its tail"
        );
        // Idempotence, and the section's own end-of-line style.
        let once = align_answer_attributes(answer, "", false);
        assert_eq!(align_answer_attributes(&once, "", false), once);
        assert_eq!(
            align_answer_attributes("m=application 9 X webrtc-datachannel\na=mid:2\n", "", false),
            "m=application 9 X webrtc-datachannel\na=mid:2\na=sendrecv\n"
        );
    }

    /// pion answers the *offerer's* payload types and only the feedback they declared, in their own
    /// order: `setCodecPreferencesFromRemoteDescription` builds the transceiver's list by walking the
    /// `m=` format list and pairs an RTX via `findRTXPayloadType` from that same list
    /// (`rtptransceiver.go:106-183`), `getCodecs` then narrows each codec with
    /// `rtcpFeedbackIntersection` (`:96`, `rtpcodec.go:264-276`), and `addTransceiverSDP` writes the
    /// result (`sdp.go:637`). str0m filters only the primary payload types by the remote list and
    /// appends the negotiated `resend`/`red` types regardless (`change/sdp.rs:1556-1570`), and its
    /// remote-side feedback flags keep `PayloadParams::new`'s video defaults (`sdp/data.rs:317-437`),
    /// which makes that intersection vacuous for everything but transport-cc.
    #[test]
    fn the_answered_codec_list_and_feedback_follow_the_offered_format_list() {
        // u21l's port rule reads the offer's session group, so these offers are bundled.
        const HEAD: &str = "v=0\r\no=- 1 2 IN IP4 0.0.0.0\r\na=group:BUNDLE 0 1\r\n";
        let offer = |s: &str| format!("{HEAD}{s}");
        // The engine table this answer was built from: transport-cc, goog-remb, ccm fir, nack, nack pli.
        let answer = "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\n\
                      a=rtpmap:96 VP8/90000\r\n\
                      a=rtcp-fb:96 transport-cc\r\na=rtcp-fb:96 goog-remb\r\na=rtcp-fb:96 ccm fir\r\n\
                      a=rtcp-fb:96 nack\r\na=rtcp-fb:96 nack pli\r\n\
                      a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n";
        // u21m's residual: the RTX codec is described, but the format line names only 96.
        let unlisted = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
                        a=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack\r\na=rtcp-fb:96 nack pli\r\n\
                        a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(answer, &offer(unlisted), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
             a=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack\r\na=rtcp-fb:96 nack pli\r\na=mid:1\r\n",
            "an RTX outside the offered format list is not answered, nor are its rtpmap and fmtp"
        );
        // Declared feedback survives in the *offerer's* order, and an undeclared one never appears.
        let reordered = "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\n\
                         a=rtpmap:96 VP8/90000\r\n\
                         a=rtcp-fb:96 nack\r\na=rtcp-fb:96 ccm fir\r\na=rtcp-fb:96 goog-remb\r\n\
                         a=rtcp-fb:96 transport-cc\r\n\
                         a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(answer, &offer(reordered), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\n\
             a=rtpmap:96 VP8/90000\r\n\
             a=rtcp-fb:96 nack\r\na=rtcp-fb:96 ccm fir\r\na=rtcp-fb:96 goog-remb\r\n\
             a=rtcp-fb:96 transport-cc\r\n\
             a=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n",
            "the answered feedback lines are the offered ones, in offered order"
        );
        // A codec offered with no feedback at all is answered with none (`v-fb-none`), and one the
        // offerer never listed loses its whole group.
        let bare = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 VP8/90000\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(answer, &offer(bare), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 VP8/90000\r\na=mid:1\r\n"
        );
        // Nothing to intersect against, or nothing in common: the section keeps the shape it was built
        // with, because an `m=` line without formats is not valid SDP.
        for offer_str in [
            "m=video 9 UDP/TLS/RTP/SAVPF\r\na=mid:1\r\n",
            "m=video 9 UDP/TLS/RTP/SAVPF 100\r\na=rtpmap:100 VP9/90000\r\na=mid:1\r\n",
        ] {
            assert_eq!(
                align_answer_attributes(answer, &offer(offer_str), false),
                answer
            );
        }
        // Sections pair by mid, not by position: an audio section offered first is not the video
        // answer's counterpart.
        let two = "m=audio 9 X 111\r\na=rtpmap:111 opus/48000/2\r\na=rtcp-fb:111 nack\r\na=mid:0\r\n\
                   m=video 9 X 96 97\r\na=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 transport-cc\r\n\
                   a=rtcp-fb:96 nack\r\na=rtcp-fb:96 nack pli\r\na=rtpmap:97 rtx/90000\r\n\
                   a=fmtp:97 apt=96\r\na=mid:1\r\n";
        let two_offer = "m=video 9 X 96 97\r\na=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack pli\r\n\
                         a=rtcp-fb:96 nack\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n\
                         m=audio 9 X 111\r\na=rtpmap:111 opus/48000/2\r\na=mid:0\r\n";
        assert_eq!(
            align_answer_attributes(two, &offer(two_offer), false),
            "m=audio 9 X 111\r\na=rtpmap:111 opus/48000/2\r\na=mid:0\r\n\
             m=video 9 X 96 97\r\na=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack pli\r\n\
             a=rtcp-fb:96 nack\r\na=rtpmap:97 rtx/90000\r\na=fmtp:97 apt=96\r\na=mid:1\r\n",
            "the audio answer loses nack, the video answer keeps the offered pair in offered order"
        );
        // u21n's live residual (`v-chrome-pts`): a codec our engine registers *without* parameters is
        // still answered with the offerer's text, right after its rtpmap and before its feedback.
        let av1 = "m=video 9 UDP/TLS/RTP/SAVPF 102 45 46\r\n\
                   a=rtpmap:102 VP9/90000\r\na=fmtp:102 profile-id=0\r\na=rtcp-fb:102 nack\r\n\
                   a=rtpmap:45 AV1/90000\r\na=rtcp-fb:45 nack\r\n\
                   a=rtpmap:46 rtx/90000\r\na=fmtp:46 apt=45\r\na=mid:1\r\n";
        let av1_offer = "m=video 9 UDP/TLS/RTP/SAVPF 102 45 46 100\r\n\
                         a=rtpmap:102 VP9/90000\r\na=fmtp:102 profile-id=0\r\na=rtcp-fb:102 nack\r\n\
                         a=rtpmap:45 AV1/90000\r\na=fmtp:45 x-seq-tile=1\r\n\
                         a=rtcp-fb:45 nack\r\na=rtcp-fb:45 ccm fir\r\n\
                         a=rtpmap:46 rtx/90000\r\na=fmtp:46 apt=45\r\n\
                         a=rtpmap:100 VP9/90000\r\na=fmtp:100 profile-id=1\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(av1, &offer(av1_offer), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 102 45 46\r\n\
             a=rtpmap:102 VP9/90000\r\na=fmtp:102 profile-id=0\r\na=rtcp-fb:102 nack\r\n\
             a=rtpmap:45 AV1/90000\r\na=fmtp:45 x-seq-tile=1\r\na=rtcp-fb:45 nack\r\n\
             a=rtpmap:46 rtx/90000\r\na=fmtp:46 apt=45\r\na=mid:1\r\n",
            "the offerer's parameters are echoed for a codec the engine registers without any"
        );
        // The offer wins verbatim in both directions, which is the live residual (`v-h264-permuted`:
        // Go answers the offerer's parameter *order*; `v-h264-nolaa`: Go omits the
        // `level-asymmetry-allowed` our registration adds; `v-av1-hint-pub`: Go answers the whole offered
        // AV1 line where our hint seam kept only `x-google-start-bitrate`).
        let differing = "m=video 9 UDP/TLS/RTP/SAVPF 102\r\n\
                         a=rtpmap:102 VP9/90000\r\na=fmtp:102 profile-id=1\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(differing, &offer(av1_offer), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 102\r\n\
             a=rtpmap:102 VP9/90000\r\na=fmtp:102 profile-id=0\r\na=mid:1\r\n",
            "an answered payload type carries the offerer's text, not the one str0m registered"
        );
        // And no line at all when the offerer declared none: `WithCodec` writes `a=fmtp` only for a
        // non-empty value (`jsep.go:227`), so a codec answered without parameters loses our own line.
        let unparameterised = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
                               a=rtpmap:96 VP8/90000\r\na=fmtp:96 max-fr=30;max-fs=8192\r\n\
                               a=rtcp-fb:96 nack\r\na=mid:1\r\n";
        let fb_only = "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
                       a=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(unparameterised, &offer(fb_only), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 VP8/90000\r\n\
             a=rtcp-fb:96 nack\r\na=mid:1\r\n",
            "an offered format list with no fmtp line is answered with no fmtp line"
        );
        // A bare offered line parses to an empty value (`parseFmtp` requires `"<pt> <params>"`), which is
        // the same "no parameters" answer.
        assert_eq!(
            align_answer_attributes(
                unparameterised,
                &offer(
                    "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 VP8/90000\r\na=fmtp:96 \r\na=rtcp-fb:96 nack\r\na=mid:1\r\n"
                ),
                false
            ),
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 VP8/90000\r\n\
             a=rtcp-fb:96 nack\r\na=mid:1\r\n"
        );
        // Audio keeps its own text: Go rewrites the opus fmtp *after* pion's echo
        // (`participant_sdp.go:320-404`), and `munge_opus_answer` already ran here, so the usedtx/stereo
        // decision is the last word.
        let opus = "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
                    a=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=10;usedtx=1\r\n\
                    a=rtcp-fb:111 nack\r\na=mid:0\r\n";
        assert_eq!(
            align_answer_attributes(
                opus,
                &offer(
                    "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\n\
                     a=fmtp:111 minptime=10;useinbandfec=1;stereo=1\r\na=rtcp-fb:111 nack\r\na=mid:0\r\n"
                ),
                false
            ),
            opus,
            "the opus answer keeps the munge's parameters rather than the offerer's"
        );
        // An `inactive` section keeps what it was answered with: pion only reads the offered codec list
        // when it creates a transceiver (`peerconnection.go:1326-1342`), so a retired mid answers from the
        // previously negotiated parameters — which is how Go keeps the original bitrate hint there.
        let retired = "m=video 0 UDP/TLS/RTP/SAVPF 45\r\n\
                       a=rtpmap:45 AV1/90000\r\na=fmtp:45 level-idx=5;profile=0;tier=0;x-google-start-bitrate=1000\r\n\
                       a=inactive\r\na=mid:1\r\n";
        assert_eq!(
            align_answer_attributes(
                retired,
                &offer(
                    "m=video 0 UDP/TLS/RTP/SAVPF 45\r\na=rtpmap:45 AV1/90000\r\n\
                     a=fmtp:45 level-idx=5;profile=0;tier=0\r\na=inactive\r\na=mid:1\r\n"
                ),
                false
            ),
            retired,
            "a retired mid is not re-read from the new offer"
        );
        // Idempotence and LF-only input.
        let once = align_answer_attributes(av1, &offer(av1_offer), false);
        assert_eq!(
            align_answer_attributes(&once, &offer(av1_offer), false),
            once
        );
        let once = align_answer_attributes(answer, &offer(reordered), false);
        assert_eq!(
            align_answer_attributes(&once, &offer(reordered), false),
            once
        );
        let lf = answer.replace("\r\n", "\n");
        assert_eq!(
            align_answer_attributes(&lf, &offer(unlisted).replace("\r\n", "\n"), false),
            "m=video 9 UDP/TLS/RTP/SAVPF 96\n\
             a=rtpmap:96 VP8/90000\na=rtcp-fb:96 nack\na=rtcp-fb:96 nack pli\na=mid:1\n"
        );
        // A section whose last line carries no end-of-line keeps it that way.
        assert_eq!(
            align_answer_attributes(
                "m=video 9 X 96\r\na=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack\r\na=mid:1",
                &offer(unlisted),
                false
            ),
            "m=video 9 X 96\r\na=rtpmap:96 VP8/90000\r\na=rtcp-fb:96 nack\r\na=mid:1"
        );
    }

    #[test]
    fn a_section_with_nothing_to_answer_is_rejected_rather_than_left_empty() {
        // str0m refuses an unmatched section by answering it with no formats at all, but pion *rejects*
        // it (`sdp.go:577-604`): one pseudo-format `0`, the connection info and no attribute whatsoever,
        // so the mid leaves the group line and only `MediaDescriptions[0]` still gets candidates
        // (`sdp.go:428-433`).
        let offer = "v=0\r\na=group:BUNDLE 0 1\r\n\
                     m=audio 9 UDP/TLS/RTP/SAVPF 120\r\nc=IN IP4 0.0.0.0\r\na=mid:0\r\n\
                     a=rtpmap:120 BARD/8000\r\na=recvonly\r\n\
                     m=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\na=mid:1\r\n\
                     a=rtpmap:96 VP8/90000\r\na=recvonly\r\n";
        let answer = "v=0\r\na=group:BUNDLE 1\r\n\
                      m=audio 0 UDP/TLS/RTP/SAVPF \r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:abcd\r\n\
                      a=ice-pwd:0123456789abcdef0123456789abcdef\r\na=setup:passive\r\na=mid:0\r\n\
                      a=extmap:3 urn:ietf:params:rtp-hdrext:sdes:mid\r\na=recvonly\r\na=rtcp-mux\r\n\
                      a=rtcp-rsize\r\n\
                      m=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:abcd\r\n\
                      a=setup:passive\r\na=mid:1\r\na=recvonly\r\na=rtcp-mux\r\na=rtcp-rsize\r\n\
                      a=rtpmap:96 VP8/90000\r\n";
        let aligned = align_answer_attributes(answer, offer, true);
        assert_eq!(
            aligned,
            "v=0\r\na=group:BUNDLE 1\r\na=msid-semantic:WMS *\r\n\
             m=audio 0 UDP/TLS/RTP/SAVPF 0\r\nc=IN IP4 0.0.0.0\r\na=end-of-candidates\r\n\
             m=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:abcd\r\n\
             a=setup:passive\r\na=mid:1\r\na=recvonly\r\na=rtcp-mux\r\na=rtcp-rsize\r\n\
             a=rtpmap:96 VP8/90000\r\n",
            "the rejected section keeps only the m-line, the connection info and the candidate lines \
             of the section that owns them; the answered section is untouched"
        );
        assert_eq!(
            align_answer_attributes(&aligned, offer, true),
            aligned,
            "the rejected shape is already what pion writes"
        );

        // Every section rejected: `bundleCount == 0` drops the group line entirely (`sdp.go:818-820`)
        // and no section is left naming an ICE credential, which is why Go's WHIP route fails its own
        // ETag lookup instead of answering 201.
        assert_eq!(
            align_answer_attributes(
                "v=0\r\na=group:BUNDLE \r\nm=video 0 X \r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:abcd\r\n\
                 a=mid:0\r\na=recvonly\r\n",
                "v=0\r\na=group:BUNDLE 0\r\nm=video 9 X 100\r\na=mid:0\r\na=rtpmap:100 FOOC/90000\r\n",
                false
            ),
            "v=0\r\na=msid-semantic:WMS *\r\nm=video 0 X 0\r\nc=IN IP4 0.0.0.0\r\n"
        );

        // An `application` section is never rejected for having no codec: it names its format, and
        // pion's data path writes the whole section unconditionally (`sdp.go:361-395`).
        assert_eq!(
            align_answer_attributes(
                "v=0\r\na=group:BUNDLE 2\r\n\
                 m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:2\r\na=sctp-port:5000\r\n",
                "v=0\r\na=group:BUNDLE 2\r\n\
                 m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:2\r\n",
                false
            ),
            "v=0\r\na=group:BUNDLE 2\r\na=msid-semantic:WMS *\r\n\
             m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:2\r\na=sendrecv\r\n\
             a=sctp-port:5000\r\n"
        );
    }

    /// pion buckets every offered format by mime, clock and channels plus the per-mime `internal/fmtp`
    /// comparison, and answers a section from its exact bucket, "otherwise fall back to partial"
    /// (`mediaengine.go:662-700`) — a bucket that ignores `a=fmtp` completely (`rtpcodec.go:108-145`) and
    /// keeps the offerer's payload type. str0m scores those parameters per mime
    /// (`payload_params.rs:393-475`) and refuses the section when nothing scores, so VP9 `profile-id=2`,
    /// H264 `42001f` or a parameter-less H264 are answered by the reference and rejected here, which on
    /// the one-shot route is u21o's rejection shape and, for a single-section session, its 503.
    #[test]
    fn a_partially_matching_video_section_is_negotiable_for_the_parser() {
        // `codecs.rs::configure_codecs` for the WHIP publisher under Go's default `enabled_codecs`:
        // every mime is listed with an empty fmtp, so the strict-fmtp H264 entries (102/104/39/106) are
        // absent — which is why the reference puts a `42001f` offer in its *partial* bucket.
        fn table() -> CodecConfig {
            let pt = |v: u8| Pt::new_with_value(v);
            let mut c = CodecConfig::empty();
            c.add_config(
                pt(96),
                Some(pt(97)),
                Codec::Vp8,
                Frequency::NINETY_KHZ,
                None,
                FormatParams::default(),
            );
            for (p, profile) in [(98, 0), (100, 1)] {
                c.add_config(
                    pt(p),
                    Some(pt(p + 1)),
                    Codec::Vp9,
                    Frequency::NINETY_KHZ,
                    None,
                    FormatParams {
                        profile_id: Some(profile),
                        ..Default::default()
                    },
                );
            }
            c.add_h264(pt(125), Some(pt(126)), false, 0x42e01f);
            c.add_h264(pt(108), Some(pt(109)), true, 0x42e01f);
            c.add_h264(pt(123), Some(pt(124)), true, 0x640032);
            c.add_config(
                pt(35),
                Some(pt(36)),
                Codec::Av1,
                Frequency::NINETY_KHZ,
                None,
                FormatParams::default(),
            );
            c.add_h265(pt(116), Some(pt(117)), 1, 0, 180);
            c
        }
        let head = "v=0\r\no=- 1 2 IN IP4 0.0.0.0\r\na=group:BUNDLE 0 1\r\n";
        let offer = |formats: &str, lines: &str| {
            format!(
                "{head}m=audio 9 UDP/TLS/RTP/SAVPF 111\r\nc=IN IP4 0.0.0.0\r\na=mid:0\r\n\
                 a=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=10;useinbandfec=1\r\n\
                 m=video 9 UDP/TLS/RTP/SAVPF {formats}\r\nc=IN IP4 0.0.0.0\r\na=mid:1\r\n{lines}"
            )
        };
        let t = table();
        let twins = offer(
            "108 112 109 113",
            "a=rtpmap:108 H264/90000\r\na=rtpmap:112 H264/90000\r\na=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\na=rtpmap:113 rtx/90000\r\na=fmtp:113 apt=112\r\n",
        );
        let parsed = partial_bucket_for_parser(&twins, &t).unwrap();
        let first = fmtp_for(&parsed, "108").1.unwrap();
        let second = fmtp_for(&parsed, "112").1.unwrap();
        assert_ne!(first, second);
        assert!(parsed.find("a=rtpmap:112 ").unwrap() < parsed.find("a=rtpmap:108 ").unwrap());
        assert_eq!(fmtp_for(&parsed, "109").1.as_deref(), Some("apt=108"));
        assert_eq!(fmtp_for(&parsed, "113").1.as_deref(), Some("apt=112"));
        // str0m's own scorer on the client's spelling: the divergence this rewrite removes. The payload
        // type is irrelevant here (`PayloadParams::match_score` compares specs, not PTs).
        let refused = |codec: Codec, text: &str| {
            t.match_params(PayloadParams::new(
                Pt::new_with_value(200),
                None,
                CodecSpec {
                    codec,
                    clock_rate: Frequency::NINETY_KHZ,
                    channels: None,
                    format: FormatParams::parse_line(text),
                },
            ))
            .is_none()
        };

        // H264 `42001f` with `packetization-mode=1` (measured `p-h264-baseline-pm1`): pion compares two
        // bytes of the profile level (`h264.go:10-21`), so it is partial, and the answer keeps the
        // offered `102 113`.
        let baseline = offer(
            "102 113",
            "a=rtpmap:102 H264/90000\r\n\
             a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f\r\n\
             a=rtpmap:113 rtx/90000\r\na=fmtp:113 apt=102\r\n",
        );
        assert!(refused(
            Codec::H264,
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f"
        ));
        let aligned =
            partial_bucket_for_parser(&baseline, &t).expect("the partial bucket is aligned");
        assert_eq!(
            aligned,
            offer(
                "102 113",
                "a=rtpmap:102 H264/90000\r\n\
                 a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n\
                 a=rtpmap:113 rtx/90000\r\na=fmtp:113 apt=102\r\n",
            ),
            "the parser copy gets the constrained-baseline entry the reference negotiated against, \
             and the repair codec keeps its apt"
        );
        assert_eq!(
            partial_bucket_for_parser(&aligned, &t),
            None,
            "the copy is already what the table registers"
        );

        // A H264 format offered without any `a=fmtp` line (`p-h264-nofmtp`): pion has nothing to compare,
        // so it is partial, and str0m falls back to its own default profile. The copy gains a parameter
        // line under the mapping, with the packetization mode the offer *implies*.
        assert!(refused(Codec::H264, ""));
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "108 109",
                    "a=rtpmap:108 H264/90000\r\na=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\n",
                ),
                &t,
            ),
            Some(offer(
                "108 109",
                "a=rtpmap:108 H264/90000\r\n\
                 a=fmtp:108 level-asymmetry-allowed=1;packetization-mode=0;profile-level-id=42e01f\r\n\
                 a=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\n",
            )),
            "an unstated packetization mode is pion's default 0, i.e. the baseline entry"
        );

        // `packetization-mode` alone (`p-h264-noplid-pm1`) still needs both keys stated on both sides to
        // be exact, so the copy supplies the registered profile for the same mode.
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "108 109",
                    "a=rtpmap:108 H264/90000\r\na=fmtp:108 level-asymmetry-allowed=1;packetization-mode=1\r\n\
                     a=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\n",
                ),
                &t,
            ),
            Some(offer(
                "108 109",
                "a=rtpmap:108 H264/90000\r\n\
                 a=fmtp:108 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n\
                 a=rtpmap:109 rtx/90000\r\na=fmtp:109 apt=108\r\n",
            )),
            "the offered mode 1 selects the mode-1 registration, not the default-mode one"
        );

        // VP9 `profile-id=2` and `profile-id=3` are beyond the two profiles either engine registers
        // (`p-vp9-profile-2/3`).
        for profile in [2, 3] {
            assert!(refused(Codec::Vp9, &format!("profile-id={profile}")));
            assert_eq!(
                partial_bucket_for_parser(
                    &offer(
                        "98 99",
                        &format!(
                            "a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id={profile}\r\n\
                             a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n"
                        ),
                    ),
                    &t,
                ),
                Some(offer(
                    "98 99",
                    "a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=0\r\n\
                     a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n",
                )),
                "the first VP9 registration carries the section"
            );
        }

        // AV1 is the pion-*exact* half of the residual: `internal/fmtp/av1.go:23-33` compares `profile`
        // only, so `level-idx=6` is in the exact bucket while str0m requires all three keys
        // (`payload_params.rs:421-431`). The entry states no parameters, so the copy loses the line
        // rather than gaining one — and `align_answer_codecs` puts the offerer's text back.
        assert!(refused(Codec::Av1, "level-idx=6;profile=0;tier=0"));
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "35 36",
                    "a=rtpmap:35 AV1/90000\r\na=fmtp:35 level-idx=6;profile=0;tier=0\r\n\
                     a=rtpmap:36 rtx/90000\r\na=fmtp:36 apt=35\r\n",
                ),
                &t,
            ),
            Some(offer(
                "35 36",
                "a=rtpmap:35 AV1/90000\r\na=rtpmap:36 rtx/90000\r\na=fmtp:36 apt=35\r\n",
            )),
            "an entry with no parameters drops the line instead of writing an empty value"
        );
        // AV1 `profile=1` is partial for pion as well and lands in the same bucket.
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "35 36",
                    "a=rtpmap:35 AV1/90000\r\na=fmtp:35 profile=1;level-idx=5;tier=0\r\n\
                     a=rtpmap:36 rtx/90000\r\na=fmtp:36 apt=35\r\n",
                ),
                &t,
            ),
            Some(offer(
                "35 36",
                "a=rtpmap:35 AV1/90000\r\na=rtpmap:36 rtx/90000\r\na=fmtp:36 apt=35\r\n",
            )),
        );

        // ---- the negative side: what the reference does not answer stays refused ----

        // A partial format with an exactly matchable one beside it is dropped by the reference
        // (`mediaengine.go:662-671`), so refusing it here is the parity answer (`p-mix-exact-plus-partial`).
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "100 101 98 99",
                    "a=rtpmap:100 VP9/90000\r\na=fmtp:100 profile-id=1\r\n\
                     a=rtpmap:101 rtx/90000\r\na=fmtp:101 apt=100\r\n\
                     a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=2\r\n\
                     a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n",
                ),
                &t,
            ),
            None,
            "the section has an exact format, so the out-of-range profile is refused on both engines"
        );
        // A level-only H264 difference is pion-exact and negotiable here alike (`p-h264-high-lowlevel`).
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "107 117",
                    "a=rtpmap:107 H264/90000\r\n\
                     a=fmtp:107 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64001f\r\n\
                     a=rtpmap:117 rtx/90000\r\na=fmtp:117 apt=107\r\n",
                ),
                &t,
            ),
            None
        );
        // And a client spelling str0m already accepts is left verbatim even though pion would have
        // called it partial: str0m defaults `packetization-mode`, pion requires it to be stated.
        assert!(!refused(Codec::H264, "profile-level-id=42e01f"));
        assert_eq!(
            partial_bucket_for_parser(
                &offer(
                    "125 126",
                    "a=rtpmap:125 H264/90000\r\na=fmtp:125 profile-level-id=42e01f\r\n\
                     a=rtpmap:126 rtx/90000\r\na=fmtp:126 apt=125\r\n",
                ),
                &t,
            ),
            None,
            "no repair is invented for a format that already negotiates"
        );
        // A mime the media engine does not know is refused by both, an audio section is out of scope
        // (Go's opus rewrite owns those parameters, `participant_sdp.go:320-404`), and a format named in
        // the `m=` line but never described is not bucketed at all.
        for skipped in [
            offer(
                "100 101",
                "a=rtpmap:100 FOOC/90000\r\na=fmtp:100 profile-id=2\r\n\
                 a=rtpmap:101 rtx/90000\r\na=fmtp:101 apt=100\r\n",
            ),
            "v=0\r\na=group:BUNDLE 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
             a=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=60;stereo=1\r\n"
                .to_string(),
            offer("98 99", "a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n"),
        ] {
            assert_eq!(partial_bucket_for_parser(&skipped, &t), None, "{skipped}");
        }

        // The section's own end-of-line survives, and only the video section changes: the audio one is
        // copied byte-for-byte.
        let lf = offer(
            "98 99",
            "a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=2\r\n\
             a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n",
        )
        .replace("\r\n", "\n");
        assert_eq!(
            partial_bucket_for_parser(&lf, &t),
            Some(
                offer(
                    "98 99",
                    "a=rtpmap:98 VP9/90000\r\na=fmtp:98 profile-id=0\r\n\
                     a=rtpmap:99 rtx/90000\r\na=fmtp:99 apt=98\r\n",
                )
                .replace("\r\n", "\n")
            )
        );
        assert!(
            partial_bucket_for_parser(&baseline, &t)
                .unwrap()
                .contains("a=fmtp:111 minptime=10;useinbandfec=1\r\n"),
            "the audio section keeps its own parameters"
        );
    }
}
