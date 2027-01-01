//! Signaling side of the engine: client offers (publisher / single PC), server offers
//! (dual-PC subscriber), trickle candidates, single-PC section assignment, track
//! binding and data channels (signaling.md §3, §7; sfu-media.md §9, §10).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Instant;

use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
use rtc_core::media_api::{
    DataKind, MediaEvent, PcRole, PublishedTrackSpec, RemoteMedia, TransportSpec,
};
use rtc_core::model::{TrackKind, TrackSource};
use rtc_core::session::{CandidateInit, SdpType, SubscriptionError};
use str0m::Rtc;
use str0m::change::{SdpAnswer, SdpOffer};
use str0m::channel::{ChannelConfig, ChannelData, ChannelId, Reliability};
use str0m::media::{Direction, Media, MediaKind, Mid, Rids};
use str0m::{Candidate, CandidateKind};

use crate::codecs;
use crate::downtrack::DownTrack;
use crate::engine::MediaEngine;
use crate::fec_flow::FecFlow;
use crate::sdp_munge;
use crate::slab::Slab;
use crate::transport::{
    ANSWER_TIMEOUT, ChannelEntry, LABEL_DATA_TRACK, LABEL_LOSSY, LABEL_RELIABLE, NEGOTIATE_LONG,
    NEGOTIATE_SHORT, NegState, RemoteInfo, Transport,
};
use crate::uptrack::UpTrack;

// During expected resume Go keeps the transceiver on the peer connection.
// A fresh SDP must still identify that sender without reactivating media.
struct SenderDescription<'a> {
    stream: &'a str,
    track: &'a str,
    video: bool,
    stereo: bool,
}

fn sender_description<'a>(
    transport: &'a Transport,
    mid: Mid,
    active: Option<&'a DownTrack>,
) -> Option<SenderDescription<'a>> {
    if let Some(d) = active {
        return Some(SenderDescription {
            stream: &d.spec.stream_id,
            track: d.spec.track_sid.as_str(),
            video: d.is_video(),
            stereo: d.sender_stereo,
        });
    }
    let (sid, sender) = transport.cached_senders.iter().find(|(_, sender)| sender.mid == mid)?;
    Some(SenderDescription {
        stream: &sender.stream_id,
        track: sid.as_str(),
        video: sender.kind == TrackKind::Video,
        stereo: sender.sender_stereo,
    })
}

// Go DownTrack.Bind starts connection stats with the subscriber's codec.
// A RED source can feed an Opus-only leg, and active RED can wrap plain Opus.
// Update just the loss weight so renegotiation preserves the score history.
fn configure_audio_sender(t: &Transport, mid: Mid, d: &mut DownTrack, up: &UpTrack) -> bool {
    let accepts_red = t.any_negotiated_codec(mid, |mime| mime == "audio/red");
    let wrap = accepts_red && !d.red_disabled;
    let source_red = up.mime.eq_ignore_ascii_case("audio/red");
    if source_red || up.mime.eq_ignore_ascii_case("audio/opus") {
        // Pass-through of an existing chain is independent of synthesis.
        let red = wrap || (accepts_red && source_red);
        d.scorer.set_codec(
            if red { "audio/red" } else { "audio/opus" },
            up.sender_opus_fec,
        );
    }
    wrap
}

fn sender_can_bind(t: &Transport, mid: Mid, up: &UpTrack) -> bool {
    t.any_negotiated_codec(mid, |mime| {
        mime.split_once('/').is_some_and(|(_, name)| {
            sdp_munge::sender_codec_matches(&up.mime, &up.spec, name)
        })
    })
}

const MAX_ICE_CANDIDATES: usize = 256;

/// Go validates each description independently of the trickle counter.
/// Count the original attributes before filtering candidates or rewriting SDP.
pub fn remote_sdp_within_limits(sdp: &str) -> bool {
    if sdp.len() > 2 * 1024 * 1024 {
        return false;
    }
    let mut sections = 0;
    let mut attributes = 0;
    let mut candidates = 0;
    for line in sdp.lines() {
        if let Some(media) = line.strip_prefix("m=") {
            sections += 1;
            attributes = 0;
            if sections > 1028 || media.split_ascii_whitespace().skip(3).count() > 128 {
                return false;
            }
        } else if let Some(attr) = line.strip_prefix("a=") {
            attributes += 1;
            if attr.starts_with("candidate:") || attr == "candidate" {
                candidates += 1;
            }
            if attributes > 1024 || candidates > MAX_ICE_CANDIDATES {
                return false;
            }
        }
    }
    true
}

/// One audio/video section of a client offer (text-level info str0m does not expose).
struct OfferSection<'a> {
    raw: &'a str,
    preference_id: Option<String>,
    offers_opus_red: bool,
    mid: Mid,
    mid_str: String,
    sdp_registration: bool,
    primary_ssrcs: Option<Vec<u32>>,
    msid_track: Option<String>,
    rids: Vec<String>,
}

fn offer_sections(sdp: &str) -> Vec<OfferSection<'_>> {
    sdp_munge::split_sections(sdp)
        .1
        .into_iter()
        .filter_map(|s| {
            let kind = sdp_munge::section_kind(s)?;
            if kind != "audio" && kind != "video" {
                return None;
            }
            let mid_str = sdp_munge::section_mid(s)?.to_string();
            let (sources, uses_rids) = sdp_receiver_sources(s);
            Some(OfferSection {
                raw: s,
                // Go ExtractStreamID requires media-level msid for codec selection.
                // SSRC msid remains valid for receiver registration below.
                preference_id: sdp_munge::attr(s, "msid")
                    .map(|v| v.split(' ').nth(1).unwrap_or(v).to_owned()),
                offers_opus_red: kind == "audio" && sdp_munge::offers_opus_red(s),
                mid: Mid::from(mid_str.as_str()),
                mid_str,
                sdp_registration: receiver_registration_eligible(&sources, uses_rids),
                primary_ssrcs: (!uses_rids && sources.iter().any(|ssrc| *ssrc != 0))
                    .then_some(sources),
                msid_track: sdp_munge::section_msid(s)
                    .map(|(_, t)| t)
                    .filter(|t| !t.is_empty()),
                rids: sdp_munge::simulcast_send_rids(s),
            })
        })
        .collect()
}

// Copyright (c) 2026 The Pion community. Source-derived MIT code; see
// LICENSES/webrtc-pion-receiver-MIT.txt.
/// Source-derived Pion sdp.go trackDetailsFromSDP/getRids callback eligibility.
/// Repair SSRCs are removed even when FID/FEC-FR appears after their attributes.
#[cfg(test)]
fn sdp_registration_eligible(section: &str) -> bool {
    let (streams, uses_rids) = sdp_receiver_sources(section);
    receiver_registration_eligible(&streams, uses_rids)
}

fn receiver_registration_eligible(streams: &[u32], uses_rids: bool) -> bool {
    !uses_rids && streams.first().is_some_and(|ssrc| *ssrc != 0)
}

fn repair_group_ssrc<'a>(mut fields: impl Iterator<Item = &'a str>) -> Option<u32> {
    if !matches!(fields.next()?, "FID" | "FEC-FR") {
        return None;
    }
    fields.next()?.parse::<u32>().ok()?;
    let repair = fields.next()?.parse::<u32>().ok()?;
    fields.next().is_none().then_some(repair)
}

fn sdp_receiver_sources(section: &str) -> (Vec<u32>, bool) {
    let mut streams = Vec::<u32>::new();
    let mut repair = std::collections::HashSet::<u32>::new();
    let (mut stream_id, mut track_id) = ("", "");
    let mut has_rid = false;
    for line in section.lines().map(|v| v.trim_end_matches('\r')) {
        if let Some(value) = line.strip_prefix("a=ssrc-group:") {
            if let Some(ssrc) = repair_group_ssrc(value.split(' ')) {
                repair.insert(ssrc);
                streams.retain(|v| *v != ssrc);
            }
        } else if let Some(value) = line.strip_prefix("a=msid:") {
            let parts: Vec<_> = value.split(' ').collect();
            if parts.len() == 2 {
                stream_id = parts[0];
                track_id = parts[1];
            }
        } else if let Some(value) = line.strip_prefix("a=ssrc:") {
            let parts: Vec<_> = value.split(' ').collect();
            if let Ok(ssrc) = parts[0].parse::<u32>() {
                if repair.contains(&ssrc) {
                    continue;
                }
                if parts.len() == 3
                    && let Some(id) = parts[1].strip_prefix("msid:")
                {
                    stream_id = id;
                    track_id = parts[2];
                }
                if !streams.contains(&ssrc) {
                    streams.push(ssrc);
                }
            }
        } else if line.starts_with("a=rid:") {
            has_rid = true;
        }
    }
    // getRids includes every RID attribute; a simulcast line alone creates none.
    let uses_rids = has_rid && !stream_id.is_empty() && !track_id.is_empty();
    (streams, uses_rids)
}

// Copyright (c) 2026 The Pion community. Source-derived MIT code; see
// LICENSES/webrtc-pion-receiver-MIT.txt.
/// Source-derived Pion sdp.go getPeerDirection: the first direction attribute of the media
/// section, then of the session, otherwise sendrecv.
fn sdp_direction(section: &str, session: &str) -> Direction {
    for text in [section, session] {
        for line in text.lines() {
            match line.strip_prefix("a=").unwrap_or("") {
                "sendrecv" => return Direction::SendRecv,
                "sendonly" => return Direction::SendOnly,
                "recvonly" => return Direction::RecvOnly,
                "inactive" => return Direction::Inactive,
                _ => {}
            }
        }
    }
    Direction::SendRecv
}

/// `descriptionIsPlanB` (sdp.go:836-852): the offer is Plan B once two tracks share a mid.
/// `trackDetailsFromSDP` yields one track per distinct `a=ssrc:` value of a sending audio/video
/// section that carries a mid, minus the repair flows of a well-formed `FID`/`FEC-FR` group,
/// collapsed to a single simulcast track once `a=rid:` and `a=msid:` are both present.
fn description_is_plan_b(sdp: &str) -> bool {
    let (session, sections) = sdp_munge::split_sections(sdp);
    let mut mids = std::collections::HashSet::<String>::new();
    for section in sections {
        let kind = sdp_munge::section_kind(section);
        if !matches!(kind, Some("audio") | Some("video")) {
            continue;
        }
        let mid = sdp_munge::section_mid(section).unwrap_or("");
        let direction = sdp_direction(section, session);
        if mid.is_empty() || matches!(direction, Direction::RecvOnly | Direction::Inactive) {
            continue;
        }
        let (streams, uses_rids) = sdp_receiver_sources(section);
        // One entry per track, in section order: the collision the reference looks for is a
        // second track on a mid that already has one, whether from the same section or another.
        for _ in 0..if uses_rids { 1 } else { streams.len() } {
            if !mids.insert(mid.to_owned()) {
                return true;
            }
        }
    }
    false
}

/// pion peerconnection.go:3388-3396 for `SDPSemanticsUnifiedPlan`, which is what the reference
/// configures (`pkg/rtc/transport.go:2313`). The WHIP front-end relays it verbatim as
/// `{"error": "…"}` with status 503 (`pkg/service/whipservice.go:265-268,540-550`).
pub(crate) const PLAN_B_SEMANTICS_ERROR: &str = "TypeError: remote SessionDescription semantics \
                                                 does not match configuration: Expected \
                                                 UnifiedPlan, but RemoteDescription is PlanB";

/// Negotiated mime of a media: first remote PT (remote preference order) known to
/// the session codec config.
pub(crate) fn mime_of_media(rtc: &Rtc, m: &Media) -> &'static str {
    m.remote_pts()
        .iter()
        .find_map(|pt| rtc.codec_config().params().iter().find(|p| p.pt() == *pt))
        .map(|p| codecs::mime_of(p.spec().codec))
        .unwrap_or("")
}

fn rids_of(r: &Rids) -> Vec<String> {
    match r {
        Rids::Specific(v) => v.iter().map(|r| r.to_string()).collect(),
        _ => Vec::new(),
    }
}

fn media_kind(k: TrackKind) -> MediaKind {
    match k {
        TrackKind::Video => MediaKind::Video,
        _ => MediaKind::Audio,
    }
}

/// Match an announced publication to an offered section (participant.go:3829-3873):
/// exact cid → codec cid / sdp cid → first unclaimed pending track of the same kind.
fn match_expected<'a>(
    expected: &'a [PublishedTrackSpec],
    kind: TrackKind,
    msid_track: &str,
    claimed: &[TrackSid],
) -> Option<&'a PublishedTrackSpec> {
    let free = |e: &&PublishedTrackSpec| e.kind == kind && !claimed.contains(&e.sid);
    // getPendingTrack checks kind after resolving the ID. Filtering
    // first lets an unrelated section consume another sender's settings.
    if !msid_track.is_empty() {
        let identified = expected.iter().find(|e| e.cid == msid_track).or_else(|| {
            expected.iter().find(|e| {
                e.codecs
                    .iter()
                    .any(|c| c.cid == msid_track || c.sdp_cid == msid_track)
            })
        });
        if identified.is_some() {
            // Each codec of one publication can have a separate m-line.
            // Reserve the SID for fallback matching, never its explicit codec IDs.
            return identified.filter(|e| {
                free(e) || (e.kind == kind && e.codecs.iter().any(|c| {
                    c.cid == msid_track || c.sdp_cid == msid_track
                }))
            });
        }
    }
    expected.iter().find(free)
}

/// `mid → track sid` for every mid of `tid` carrying a down track.
fn mid_to_track_id(
    down_by_mid: &std::collections::HashMap<(TransportId, Mid), usize>,
    downs: &Slab<DownTrack>,
    tid: TransportId,
) -> BTreeMap<String, String> {
    down_by_mid
        .iter()
        .filter(|((t, _), _)| *t == tid)
        .filter_map(|((_, mid), di)| {
            downs
                .get(*di)
                .map(|d| (mid.to_string(), d.spec.track_sid.to_string()))
        })
        .collect()
}

/// Emit candidates only after the local description. While STUN gathering
/// continues, retain the newest eligible candidate so the final flag is
/// carried by a real candidate even if every STUN probe fails.
fn flush_candidates(t: &mut Transport, events: &mut Vec<MediaEvent>) {
    if !t.local_description_sent || t.spec.one_shot {
        return;
    }
    let prefer_tcp = crate::ice_fallback::prefer_tcp(t.spec.ice_preference);
    let mut candidates = t
        .candidates
        .iter()
        .enumerate()
        .skip(t.candidate_cursor)
        .filter(|(_, candidate)| !prefer_tcp || candidate.proto() == str0m::net::Protocol::Tcp)
        .peekable();
    while let Some((index, candidate)) = candidates.next() {
        let last = candidates.peek().is_none();
        if last && t.srflx_pending {
            t.candidate_cursor = index;
            return;
        }
        events.push(local_candidate_event(t, candidate, last));
    }
    t.candidate_cursor = t.candidates.len();
}

fn local_candidate_event(t: &Transport, c: &Candidate, last: bool) -> MediaEvent {
    MediaEvent::LocalCandidate {
        participant: t.spec.participant.clone(),
        target: t.spec.role.target(),
        candidate: CandidateInit {
            candidate: c.to_sdp_string(),
            sdp_mid: t.last_local_first_mid.clone(),
            sdp_mline_index: Some(0),
            username_fragment: None,
        },
        last,
    }
}

/// Local ufrag changed (ICE restart either side): report it and re-trickle.
fn adopt_ufrag(t: &mut Transport, ufrag: &str, changes: &mut Vec<(TransportId, String)>) {
    if t.ufrag == ufrag {
        return;
    }
    t.ufrag = ufrag.to_string();
    t.candidates.retain_mut(|candidate| {
        if candidate.kind() == CandidateKind::ServerReflexive {
            t.rtc.direct_api().invalidate_candidate(candidate);
            return false;
        }
        candidate.set_ufrag(ufrag);
        true
    });
    t.candidate_cursor = 0;
    t.srflx_pending = t.gather_srflx;
    changes.push((t.spec.id, t.ufrag.clone()));
}

impl MediaEngine {
    /// Replace the UDP host choices for the new ICE credentials
    /// before this generation's trickle leaves the room.
    pub fn replace_restarted_udp_host_candidates(
        &mut self,
        tid: TransportId,
        candidates: Vec<crate::LocalCandidate>,
    ) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let is_udp_host = |candidate: &Candidate| {
            candidate.kind() == CandidateKind::Host
                && candidate.proto() == str0m::net::Protocol::Udp
        };
        t.candidates.retain(|candidate| {
            if is_udp_host(candidate)
                && !candidates
                    .iter()
                    .any(|new| new.addr == candidate.addr() && new.base == candidate.local())
            {
                t.rtc.direct_api().invalidate_candidate(candidate);
                return false;
            }
            true
        });
        for candidate in candidates {
            if t.candidates.iter().any(|existing| {
                is_udp_host(existing)
                    && existing.addr() == candidate.addr
                    && existing.local() == candidate.base
            }) {
                continue;
            }
            let Ok(candidate) = Candidate::builder()
                .udp()
                .mapped_host(candidate.addr, candidate.base)
                .build()
            else {
                continue;
            };
            if let Some(accepted) = t.rtc.add_local_candidate(candidate) {
                t.candidates.push(accepted.clone());
            }
        }
        self.events.retain(|event| {
            !matches!(
                event,
                MediaEvent::LocalCandidate { participant, target, candidate, .. }
                    if *participant == t.spec.participant
                    && *target == t.spec.role.target()
                    && candidate.candidate.split_ascii_whitespace().last() == Some(t.ufrag.as_str())
            )
        });
        t.candidate_cursor = 0;
        flush_candidates(t, &mut self.events);
        self.mark_dirty(tid);
    }

    /// The socket layer will replace the host candidates before an
    /// answer carrying the new one-shot ICE credentials can be published.
    pub fn enable_one_shot_host_refresh(&mut self, tid: TransportId) {
        if let Some(t) = self.transports.get_mut(&tid).filter(|t| t.spec.one_shot) {
            t.refresh_one_shot_host = true;
        }
    }

    /// Install the dedicated UDP candidates discovered when the socket layer
    /// adopts the restart credentials, before the room delivers the trickle.
    pub fn add_restarted_udp_candidates(
        &mut self,
        tid: TransportId,
        candidates: impl IntoIterator<Item = crate::LocalCandidate>,
    ) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let start = t.candidates.len();
        for candidate in candidates {
            let Ok(candidate) = Candidate::builder()
                .udp()
                .mapped_host(candidate.addr, candidate.base)
                .build()
            else {
                continue;
            };
            if let Some(accepted) = t.rtc.add_local_candidate(candidate) {
                t.candidates.push(accepted.clone());
            }
        }
        if start == t.candidates.len() {
            return;
        }
        if t.candidate_cursor == start
            && !t.srflx_pending
            && !crate::ice_fallback::prefer_tcp(t.spec.ice_preference)
        {
            // Restart host candidates may have been discovered after the
            // generation was flushed, but before its events leave the room.
            for event in self.events.iter_mut().rev() {
                if let MediaEvent::LocalCandidate {
                    participant,
                    target,
                    candidate,
                    last,
                } = event
                    && *participant == t.spec.participant
                    && *target == t.spec.role.target()
                    && candidate.candidate.split_ascii_whitespace().last() == Some(t.ufrag.as_str())
                {
                    *last = false;
                    break;
                }
            }
        }
        flush_candidates(t, &mut self.events);
        self.mark_dirty(tid);
    }

    /// Complete server-side STUN gathering on the current transport generation.
    /// The socket layer has already installed each candidate's physical route.
    pub fn complete_srflx(
        &mut self,
        tid: TransportId,
        ufrag: &str,
        candidates: impl IntoIterator<Item = (SocketAddr, SocketAddr)>,
        now: Instant,
    ) {
        let Some(t) = self
            .transports
            .get_mut(&tid)
            .filter(|t| t.ufrag == ufrag && t.srflx_pending)
        else {
            return;
        };
        for (mapped, base) in candidates {
            let Ok(candidate) = Candidate::builder()
                .udp()
                .server_reflexive(mapped, base)
                .related_address(base)
                .build()
            else {
                continue;
            };
            if let Some(accepted) = t.rtc.add_local_candidate(candidate) {
                t.candidates.push(accepted.clone());
            }
        }
        t.srflx_pending = false;
        flush_candidates(t, &mut self.events);
        self.complete_one_shot_answer(tid, ufrag, now);
        self.mark_dirty(tid);
    }

    pub fn complete_one_shot_answer(&mut self, tid: TransportId, ufrag: &str, now: Instant) {
        let waiting = self
            .transports
            .get_mut(&tid)
            .filter(|t| t.ufrag == ufrag && !t.srflx_pending)
            .and_then(|t| t.one_shot_answer_waiting.take());
        if let Some((id, sdp)) = waiting {
            // Regenerate the native answer with the newly installed sockets.
            self.handle_offer(tid, &sdp, id, now);
        }
    }

    // ------------------------------------------------------------------
    // remote descriptions
    // ------------------------------------------------------------------

    pub(crate) fn on_remote_description(
        &mut self,
        tid: TransportId,
        kind: SdpType,
        sdp: String,
        id: u32,
        now: Instant,
    ) {
        let Some(t) = self.transports.get(&tid) else {
            tracing::debug!(transport = %tid, "remote description for unknown transport");
            return;
        };
        match (kind, t.role()) {
            (SdpType::Offer, PcRole::Publisher | PcRole::Single) => {
                self.handle_offer(tid, &sdp, id, now)
            }
            (SdpType::Answer, PcRole::Subscriber) => self.handle_answer(tid, &sdp, id, now),
            (k, r) => {
                tracing::warn!(transport = %tid, kind = ?k, role = ?r, "unexpected remote description ignored")
            }
        }
    }

    /// Go populateSdpCid scans new sections backwards. An exact signal
    /// ID wins, otherwise the last offered matching codec gets the alias.
    fn learn_publisher_alias(&mut self, tid: TransportId, section: &OfferSection<'_>, now: Instant) {
        let Some(id) = section.preference_id.as_deref().filter(|id| !id.is_empty()) else {
            return;
        };
        let t = &self.transports[&tid];
        let Some(media) = t.rtc.media(section.mid) else { return };
        let kind = codecs::track_kind(media.kind());
        if media.disabled() || !media.direction().is_receiving()
            || t.publisher_codec_preferences.contains_key(&section.mid)
            || t.released_track_cids.contains(id)
            || t.expected.iter().any(|e| {
                e.codecs.iter().any(|c| c.cid == id || c.sdp_cid == id)
            })
        {
            return;
        }
        let Some(names) = sdp_munge::offered_codec_names(section.raw) else { return };
        // populateSdpCid runs before the first receiver consumes AddTrack.
        // A browser may rename the primary while a sibling keeps its signal ID.
        let pending = t.expected.iter().filter(|e| {
            e.kind == kind && !self.up_by_sid.contains_key(&e.sid)
        });
        if let Some(spec) = pending.min_by_key(|e| e.cid != id) {
            let Some(primary) = spec.codecs.first() else { return };
            let offered = primary.mime_type.split_once('/').is_some_and(|(_, subtype)| {
                names.iter().any(|name| subtype.eq_ignore_ascii_case(name))
            });
            if !primary.sdp_cid.is_empty() || (!offered && spec.codecs.len() > 1) {
                return;
            }
            self.events.push(MediaEvent::PublisherCodecAlias {
                participant: t.spec.participant.clone(),
                transport: tid,
                track_sid: spec.sid.clone(),
                cid: primary.cid.clone(),
                sdp_cid: id.to_owned(),
            });
            let mut spec = spec.clone();
            spec.codecs[0].sdp_cid = id.to_owned();
            self.update_published(spec, now);
            return;
        }
        let mut candidate = None;
        for name in names {
            for mid in &t.remote_mids {
                let Some(up) = self.up_by_mid.get(&(tid, *mid)).and_then(|ui| self.ups.get(*ui))
                else { continue };
                if up.kind != kind || up.stopped_reported {
                    continue;
                }
                for (index, codec) in up.spec.codecs.iter().enumerate() {
                    if codec.cid == id || codec.sdp_cid == id {
                        return;
                    }
                    if !codec.cid.is_empty() && codec.sdp_cid.is_empty()
                        && codec.mime_type.split_once('/').is_some_and(|(_, sub)| sub.eq_ignore_ascii_case(name))
                    {
                        candidate = Some((&up.spec, index));
                    }
                }
            }
        }
        if let Some((spec, index)) = candidate {
            let mut spec = spec.clone();
            spec.codecs[index].sdp_cid = id.to_owned();
            self.events.push(MediaEvent::PublisherCodecAlias {
                participant: t.spec.participant.clone(),
                transport: tid,
                track_sid: spec.sid.clone(),
                cid: spec.codecs[index].cid.clone(),
                sdp_cid: id.to_owned(),
            });
            self.update_published(spec, now);
        }
    }

    fn handle_offer(&mut self, tid: TransportId, sdp: &str, id: u32, now: Instant) {
        let Some(t) = self.transports.get(&tid) else {
            return;
        };
        if t.negotiation_failed && !t.spec.one_shot {
            return;
        }
        // HandleRemoteDescription rejects limits before queuing negotiation.
        // Only one-shot signalling returns the rejection to the HTTP caller.
        if !remote_sdp_within_limits(sdp) {
            if t.spec.one_shot {
                self.reject_remote_offer(
                    tid,
                    id,
                    "remote description exceeds transport limits".into(),
                );
            }
            return;
        }
        let filtered = self
            .transports
            .get(&tid)
            .map(|t| {
                let offered =
                    crate::ice_fallback::filter_sdp_candidates(sdp, t.spec.ice_preference);
                if t.spec.answer_dtls_role_server {
                    offered
                } else {
                    crate::sdp_munge::flip_actpass_for_active_answer(&offered)
                }
            })
            .unwrap_or_else(|| sdp.to_owned());
        let sdp = filtered.as_str();
        // Normalise group membership for the parser only. The answer pass
        // needs the original group to reproduce Pion's per-section ports.
        let bundled = sdp_munge::bundle_group_for_parser(sdp);
        let parser_offer = bundled.as_deref().unwrap_or(sdp);
        // pion then negotiates a video section from the formats its media engine matches exactly,
        // falling back to the bucket that ignores `a=fmtp` altogether (`mediaengine.go:661-703`), while
        // str0m scores those parameters per mime and refuses the section when nothing scores
        // (`payload_params.rs:393-475`). The client's own text is untouched: the answer re-echoes the
        // offered `a=fmtp` verbatim (`fmtp_for`), so only the parser sees the aligned parameters.
        // Measured scope: the one-shot route.
        let aligned = self
            .transports
            .get(&tid)
            .filter(|t| t.spec.one_shot)
            .and_then(|t| sdp_munge::partial_bucket_for_parser(parser_offer, t.rtc.codec_config()));
        let offer = match SdpOffer::from_sdp_string(aligned.as_deref().unwrap_or(parser_offer)) {
            Ok(o) => o,
            Err(e) => {
                tracing::warn!(transport = %tid, error = %e, "unparseable client offer");
                self.reject_remote_offer(tid, id, e.to_string());
                return;
            }
        };
        // The reference asks this inside `SetRemoteDescription` (peerconnection.go:3316), after its
        // own SDP parse and before any transceiver is created, so a Plan B publisher offer never
        // reaches the SFU.
        if description_is_plan_b(sdp) {
            tracing::warn!(transport = %tid, "client offer is Plan B for UnifiedPlan semantics");
            self.reject_remote_offer(tid, id, PLAN_B_SEMANTICS_ERROR.to_string());
            return;
        }
        // Use the transport's credential selection for restart accounting.
        // A non-tagged section can change without restarting bundled ICE.
        let offer_ice = offer.ice_creds().map(|c| (c.ufrag, c.pass));
        let sections = offer_sections(sdp);
        if let Some(t) = self.transports.get_mut(&tid)
            && t.first_remote_offer_has_data.is_none()
        {
            // Input has passed the actual SDP parser; preserve the fixed source's
            // first-offer application-media test, independent of later offers.
            t.first_remote_offer_has_data = Some(
                sdp.lines()
                    .filter_map(|line| line.strip_prefix("m="))
                    .any(|line| {
                        line.split_whitespace()
                            .next()
                            .is_some_and(|kind| kind.eq_ignore_ascii_case("application"))
                    }),
            );
        }

        let answer = {
            let Some(t) = self.transports.get_mut(&tid) else {
                return;
            };
            let actual_restart = offer_ice
                .as_ref()
                .is_some_and(|ice| t.remote_offer_ice.as_ref().is_some_and(|old| old != ice));
            if !t.rtc.is_alive() || (t.failed && !actual_restart) {
                return;
            }
            // WHIP PATCH resets the trickle budget after SetRemoteDescription,
            // even for unchanged credentials. Preparing and finalizing the
            // initial one-shot offer are both part of the same exchange.
            let whip_patch =
                t.spec.one_shot && t.remote_description_applied && t.one_shot_offer.is_none();
            if actual_restart {
                if !t.spec.one_shot {
                    t.reset_candidate_budget();
                }
                t.reset_ice_history_if_armed(&mut self.events);
            }
            let ufrags = offer.trickle_ufrags();
            match t.rtc.sdp_api().accept_offer(offer) {
                Ok(a) => {
                    if whip_patch || (t.spec.one_shot && actual_restart) {
                        t.reset_candidate_budget();
                    }
                    t.remote_trickle_ufrags = ufrags;
                    t.record_connection_start();
                    t.pc_start_pending = true;
                    if actual_restart {
                        t.report_ice_path(
                            rtc_core::transport_fallback::IceConnection::Unknown,
                            &mut self.events,
                        );
                        if let Some(pending) = t.recovery_pending.as_mut() {
                            pending.sdp_applied = true;
                        }
                        t.failed = false;
                        t.disconnected_since = None;
                        t.selected_ice_last_receive = None;
                    }
                    t.remote_offer_ice = offer_ice;
                    a
                }
                Err(e) => {
                    tracing::warn!(transport = %tid, error = %e, "client offer rejected");
                    self.record_service_operation(crate::ServiceOperation::OfferRejected);
                    self.reject_remote_offer(tid, id, e.to_string());
                    self.mark_dirty(tid);
                    return;
                }
            }
        };
        let mut text = answer.to_sdp_string();
        let restart = {
            let t = self.transports.get_mut(&tid).expect("transport exists");
            let ufrag = sdp_munge::ice_ufrag(&text);
            let changed = ufrag.is_some_and(|ufrag| ufrag != t.ufrag);
            if t.gather_srflx
                && let Some(ufrag) = ufrag
            {
                adopt_ufrag(t, ufrag, &mut self.ufrag_changes);
            }
            changed
        };
        self.drive_now(tid, now);
        if !self.apply_queued_candidates(tid, now) {
            return;
        }
        self.note_remote_red_pts(tid, sdp);

        let role = self.transports[&tid].role();

        for section in sections.iter().rev() {
            self.learn_publisher_alias(tid, section, now);
        }

        // ---- remote (published) media in this offer ----
        let mut added = Vec::new();
        let mut not_receiving = Vec::new();
        let mut remapped = Vec::new();
        let mut opus_options = std::collections::HashMap::new();
        {
            let t = self.transports.get_mut(&tid).expect("transport exists");
            let participant = t.spec.participant.clone();
            let mut send_sections = Vec::new();
            let mut receive_epoch_resets = Vec::new();
            let mut claimed_audio = Vec::new();
            for s in &sections {
                let Some(m) = t.rtc.media(s.mid) else {
                    continue;
                };
                let direction = m.direction();
                let disabled = m.disabled();
                let kind = m.kind();
                let receiving = direction.is_receiving() && !disabled;
                if receiving {
                    let msid_track_id = s
                        .msid_track
                        .clone()
                        .unwrap_or_else(|| m.track_id().to_string());
                    // Go resolves explicit preferences by SDP CID before the
                    // Opus RED fallback, including synthesized WHIP tracks.
                    let previous = t.publisher_codec_preferences.get(&s.mid);
                    let mut preferred = previous.copied().flatten();
                    if (previous.is_none() || kind == MediaKind::Audio)
                        && let Some(id) = s.preference_id.as_deref()
                    {
                        let track_kind = codecs::track_kind(kind);
                        let published = t.remote_mids.iter().find_map(|mid| {
                            let ui = self.up_by_mid.get(&(tid, *mid))?;
                            let up = self.ups.get(*ui)?;
                            (!id.is_empty() && up.kind == track_kind
                                && up.spec.codecs.iter().any(|codec| {
                                    codec.cid == id || codec.sdp_cid == id
                                }))
                            .then_some(&up.spec)
                        });
                        let spec = published.or_else(|| {
                            // A delayed offer for a cancelled CID must not borrow
                            // another pending publication's codec or Opus settings.
                            if t.released_track_cids.contains(id) {
                                return None;
                            }
                            match_expected(&t.expected, track_kind, id, &claimed_audio)
                        });
                        if let Some(spec) = spec {
                            if kind == MediaKind::Audio {
                                opus_options.insert(s.mid, (spec.stereo, spec.disable_dtx));
                                if published.is_none() {
                                    claimed_audio.push(spec.sid.clone());
                                }
                            }
                            if previous.is_none() {
                                preferred = publisher_codec_preference(
                                    spec, id, published.is_none() && s.offers_opus_red,
                                );
                            }
                        }
                    }
                    let preferred_mime = preferred.and_then(|mime| {
                        t.find_negotiated_codec(s.mid, |actual| actual.eq_ignore_ascii_case(mime))
                    });
                    t.publisher_codec_preferences.entry(s.mid).or_insert(preferred_mime);
                    let info = RemoteInfo {
                        opus_fec: if sdp_munge::section_kind(s.raw) == Some("audio") {
                            sdp_munge::opus_fec(s.raw)
                        } else {
                            Default::default()
                        },
                        primary_ssrcs: s.primary_ssrcs.clone(),
                        msid_track_id,
                        preferred_mime,
                        layer_rids: sdp_munge::simulcast_layer_rids(s.raw),
                        rids: if s.rids.is_empty() {
                            rids_of(m.rids_rx())
                        } else {
                            s.rids.clone()
                        },
                    };
                    // A different CID may take over the cancelled section
                    // while the old CID is still in the room's release list.
                    let replaces_cancelled = t.remote_info.get(&s.mid).is_some_and(|old| {
                        old.msid_track_id != info.msid_track_id
                            && t.released_track_cids.contains(&old.msid_track_id)
                            && !self.up_by_mid.contains_key(&(tid, s.mid))
                    });
                    let announce = t.remote_mids.insert(s.mid) || replaces_cancelled;
                    let refresh = !announce && !self.up_by_mid.contains_key(&(tid, s.mid))
                        && t.remote_info.get(&s.mid).is_some_and(|old| {
                            old.primary_ssrcs != info.primary_ssrcs || old.layer_rids != info.layer_rids
                                || old.msid_track_id != info.msid_track_id
                                || old.preferred_mime != info.preferred_mime
                        });
                    let added_mime = (announce || refresh)
                        .then(|| preferred_mime.unwrap_or_else(|| mime_of_media(&t.rtc, m)).to_string());
                    // Resolve the SDP receiver against this offer's sources.
                    t.rtc.direct_api().set_depayload_sources(
                        s.mid,
                        info.primary_ssrcs.as_deref().unwrap_or_default(),
                    );
                    if let Some(mime_type) = added_mime {
                        let receiver_ssrc = if s.sdp_registration {
                            t.rtc
                                .direct_api()
                                .stream_rx_by_mid(s.mid, None)
                                .map(|stream| *stream.ssrc())
                        } else {
                            None
                        };
                        let media = RemoteMedia {
                            registration: if s.sdp_registration {
                                rtc_core::media_api::PublicationRegistration::SdpReceiver
                            } else {
                                rtc_core::media_api::PublicationRegistration::Pending
                            },
                            receiver_ssrc,
                            participant: participant.clone(),
                            transport: tid,
                            mid: s.mid_str.clone(),
                            kind: codecs::track_kind(kind),
                            msid_track_id: info.msid_track_id.clone(),
                            rids: info.layer_rids.clone(),
                            mime_type,
                        };
                        added.push(if refresh {
                            MediaEvent::RemoteMediaRefreshed(media)
                        } else {
                            MediaEvent::RemoteMediaAdded(media)
                        });
                    }
                    let previous = t.remote_info.get(&s.mid);
                    let replaced = previous.is_some_and(|old| {
                        crate::transport::removes_rid(&old.rids, &info.rids)
                            || old.primary_ssrcs.iter().flatten().any(|ssrc| {
                                !info.primary_ssrcs.as_ref().is_some_and(|next| next.contains(ssrc))
                            })
                    });
                    // Pion updates track IDs in place when the negotiated RIDs
                    // survive. A label-only reoffer must not split an in-flight
                    // frame on the bound receiver. A removed RID still retires it.
                    let retained_rids = previous.is_some_and(|old| !old.rids.is_empty())
                        && self.up_by_mid.contains_key(&(tid, s.mid));
                    if replaced || previous.is_none_or(|old| {
                        old.msid_track_id != info.msid_track_id && !retained_rids
                    }) {
                        receive_epoch_resets.push(s.mid);
                    }
                    // A packet from a surviving RID still belongs to the retired
                    // receiver, even if the removed layer never sent a packet.
                    if replaced || t.publication_rtp.get(&s.mid)
                        .is_some_and(|proof| !proof.matches_receiver(&info))
                    {
                        t.publication_rtp.remove(&s.mid);
                    }
                    let rid_change = kind == MediaKind::Video
                        && previous.is_some_and(|old| old.layer_rids != info.layer_rids);
                    if (replaced || rid_change)
                        && previous.is_some_and(|old| old.msid_track_id == info.msid_track_id)
                        && let Some(&ui) = self.up_by_mid.get(&(tid, s.mid))
                        && let Some(up) = self.ups.get_mut(ui).filter(|up| !up.stopped_reported)
                    {
                        let previous_score = up.scorer.score();
                        up.renegotiate_receiver(info.layer_rids.clone(), replaced, now);
                        if replaced && self.up_by_sid.get(&up.sid) == Some(&ui) {
                            up.emit_microphone_change(&mut self.events, now);
                            if previous_score != up.scorer.score() {
                                self.events.push(up.publisher_quality_event());
                            }
                        }
                        remapped.push((ui, replaced, info.opus_fec));
                        if rid_change {
                            self.events.push(MediaEvent::PublisherRidsChanged {
                                participant: participant.clone(),
                                transport: tid,
                                track_sid: up.sid.clone(),
                                mid: s.mid.to_string(),
                                rids: info.layer_rids.clone(),
                            });
                        }
                    }
                    t.remote_info.insert(s.mid, info);
                } else {
                    t.publisher_codec_preferences.entry(s.mid).or_insert(None);
                    not_receiving.push(s.mid);
                }
                // A native one-shot client can publish and receive on the same
                // offered m-line. Keep ordinary SDK section allocation unchanged.
                let send_slot = direction == Direction::SendOnly
                    || (t.spec.one_shot && direction == Direction::SendRecv);
                if send_slot && !disabled {
                    send_sections.push((s.mid, kind));
                }
            }
            for mid in receive_epoch_resets {
                t.rtc.direct_api().restart_receive_traffic(mid);
            }
            if role == PcRole::Single {
                t.send_sections = send_sections;
            }
        }

        for (ui, replaced, opus_fec) in remapped {
            // A retained MID can now carry a different receiver. Discard old
            // reference clocks and retransmissions before selecting a layer.
            if replaced {
                self.restart_receiver_subscribers(ui, false);
                self.refresh_audio_receiver(ui, opus_fec, now);
            }
            self.refresh_down_layers(ui, now);
        }

        // ---- single PC: assign waiting down tracks to free send sections ----
        let mut bound_now = Vec::new();
        if role == PcRole::Single {
            // Pion stops the transceiver on an inactive re-offer. Retire
            // its sender before assigning subscriptions to any new MIDs in
            // this same offer, leaving the publisher and subscription intact.
            let t = self.transports.get_mut(&tid).unwrap();
            let expired: Vec<_> = t.cached_senders.iter().filter_map(|(sid, sender)| {
                let media = t.rtc.media(sender.mid)?;
                (media.disabled() || media.direction() == Direction::Inactive)
                    .then(|| (sid.clone(), sender.mid))
            }).collect();
            for (sid, mid) in expired {
                t.cached_senders.remove(&sid);
                t.retire_fec_send(mid);
                t.retired.insert(mid);
            }
            let stopped: Vec<_> = t.assigned.iter().filter_map(|&(mid, di)| {
                let media = t.rtc.media(mid)?;
                (media.direction() == Direction::Inactive).then_some(di)
            }).collect();
            for di in stopped {
                if self.downs.get(di).is_some_and(|d| d.close_deadline.is_some()) {
                    self.remove_down(di, now);
                    continue;
                }
                self.retire_receiver_report_source(di);
                self.detach_down(di, now);
                if let Some(d) = self.downs.get_mut(di) {
                    d.reset_detached_sender();
                    let t = self.transports.get_mut(&tid).expect("transport exists");
                    t.pending_single.push_back(di);
                }
            }
            let Self {
                transports,
                downs,
                down_by_mid,
                ..
            } = self;
            let t = transports.get_mut(&tid).expect("transport exists");
            let mut free: Vec<(Mid, MediaKind)> = t
                .send_sections
                .iter()
                .filter(|(m, _)| !t.used_mids.contains(m) && !t.retired.contains(m))
                .copied()
                .collect();
            let waiting: Vec<usize> = t.pending_single.drain(..).collect();
            for di in waiting {
                let Some(d) = downs.get_mut(di) else { continue };
                let kind = media_kind(d.kind);
                match free.iter().position(|(_, k)| *k == kind) {
                    Some(pos) => {
                        let (mid, _) = free.remove(pos);
                        d.mid = Some(mid);
                        d.negotiated = true;
                        down_by_mid.insert((tid, mid), di);
                        t.used_mids.insert(mid);
                        t.assigned.push((mid, di));
                        bound_now.push(di);
                    }
                    None => t.pending_single.push_back(di),
                }
            }
            // What the client added in response to earlier requests is consumed.
            t.requested = (0, 0);
            t.requirement_dirty = true;
        }

        // ---- answer munging ----
        let subscriber_twcc = self.cfg.rtc.congestion_control.effective_feedback_mode()
            != rtc_core::config::FeedbackMode::ReceiverEstimate;
        let offered_sections = sdp_munge::split_sections(sdp).1;
        // Park incompatible single-PC senders before publishing MSID, MID
        // mappings or a Bound event, including on subsequent client offers.
        if role == PcRole::Single {
            let by_mid: std::collections::HashMap<_, _> = offered_sections
                .iter()
                .filter_map(|&sec| Some((Mid::from(sdp_munge::section_mid(sec)?), sec)))
                .collect();
            let failed: Vec<_> = self.transports[&tid]
                .assigned
                .iter()
                .filter_map(|&(mid, di)| {
                    let down = self.downs.get(di)?;
                    let up = self.ups.get(down.up)?;
                    (!sdp_munge::offers_sender_codec(by_mid.get(&mid)?, &up.mime, &up.spec))
                        .then_some(di)
                })
                .collect();
            for di in failed {
                self.detach_down(di, now);
                bound_now.retain(|&bound| bound != di);
                if let Some(d) = self.downs.get_mut(di) {
                    d.mid = None;
                    d.negotiated = false;
                    if !d.codec_failed {
                        d.codec_failed = true;
                        self.events.push(MediaEvent::SubscriptionFailed {
                            subscriber: d.spec.subscriber.clone(),
                            track_sid: d.spec.track_sid.clone(),
                            error: SubscriptionError::CodecUnsupported,
                        });
                    }
                }
            }
        }
        let flexfec_negotiate = self.flexfec_gate(&self.transports[&tid].spec);
        self.note_fec_pairs(tid, sdp, flexfec_negotiate);
        {
            let Self {
                transports,
                downs,
                ..
            } = self;
            let t = transports.get_mut(&tid).expect("transport exists");
            let trims_answer_codecs = t.spec.trims_publisher_answer_codecs;
            let mut used_ssrcs: std::collections::HashSet<u32> =
                sdp_munge::sdp_ssrcs(&text).into_iter().collect();
            let mut fec_declared: Vec<(Mid, sdp_munge::FecSendDecl)> = Vec::new();
            let previous_idle = std::mem::take(&mut t.idle_directions);
            text = sdp_munge::map_sections(&text, |mid_str, sec| {
                let mid = Mid::from(mid_str?);
                let mut out: Option<String> = None;
                let receiving = matches!(
                    sdp_munge::section_direction(sec),
                    Some("recvonly") | Some("sendrecv")
                );
                if sdp_munge::section_kind(sec) == Some("audio") && receiving {
                    if let Some(&(stereo, no_dtx)) = opus_options.get(&mid) {
                        out = Some(sdp_munge::munge_opus_answer(sec, stereo, no_dtx));
                    }
                    // Advertise the same codec order as the receiver selected for this MID.
                    if let Some(mime) = t.remote_info.get(&mid).and_then(|info| info.preferred_mime)
                    {
                        out = Some(sdp_munge::prioritize_publisher_codec(
                            out.as_deref().unwrap_or(sec),
                            mime,
                            None,
                            false,
                        ));
                    }
                }
                if sdp_munge::section_kind(sec) == Some("video")
                    && receiving
                    && let Some(offered) = offered_sections
                        .iter()
                        .copied()
                        .find(|section| sdp_munge::section_mid(section) == mid_str)
                {
                    let primary = t.remote_info.get(&mid).and_then(|info| info.preferred_mime);
                    let ordered = primary.map_or_else(
                        || sec.to_string(),
                        |mime| {
                            sdp_munge::prioritize_publisher_codec(
                                sec,
                                mime,
                                Some(offered),
                                trims_answer_codecs,
                            )
                        },
                    );
                    let hinted = sdp_munge::preserve_video_bitrate_hints(&ordered, offered);
                    // Go registers flexfec-03 in the publisher media engine only while its
                    // direction gate is open (`pkg/rtc/mediaengine.go:140-147`), and pion then
                    // keeps the payload type the offerer used (`filterCodecs`, `:215-235`).
                    let hinted = if flexfec_negotiate {
                        sdp_munge::negotiate_flexfec(&hinted, offered).unwrap_or(hinted)
                    } else {
                        hinted
                    };
                    if let Some(hints) = sdp_munge::capture_video_bitrate_hints(&hinted) {
                        t.publisher_bitrate_hints.insert(mid, hints);
                    } else {
                        t.publisher_bitrate_hints.remove(&mid);
                    }
                    out = Some(hinted);
                } else if sdp_munge::section_kind(sec) == Some("video") {
                    match sdp_munge::section_direction(sec) {
                        Some("inactive") if sec.split_whitespace().nth(1) != Some("0") => {
                            if let Some(previous) = t.publisher_bitrate_hints.get(&mid) {
                                out = Some(sdp_munge::restore_inactive_video_bitrate_hints(
                                    sec, previous,
                                ));
                            }
                        }
                        _ => {
                            // A rejected or send-only section no longer owns
                            // the old receiving transceiver's encoder hints.
                            t.publisher_bitrate_hints.remove(&mid);
                        }
                    }
                }
                if matches!(sdp_munge::section_kind(sec), Some("audio" | "video")) {
                    let cur = out.as_deref().unwrap_or(sec);
                    let assigned = t
                        .assigned
                        .iter()
                        .find(|(m, _)| *m == mid)
                        .and_then(|(_, di)| downs.get(*di));
                    if let Some(d) = sender_description(t, mid, assigned) {
                        let rewritten = sdp_munge::rewrite_msid(
                            cur,
                            d.stream,
                            d.track,
                        );
                        let rewritten = if d.video {
                            sdp_munge::subscriber_video_feedback(&rewritten, subscriber_twcc)
                        } else if d.stereo {
                            sdp_munge::add_opus_sprop_stereo(&rewritten)
                        } else {
                            rewritten
                        };
                        // A single-PC down track is a sender on a send-side peer connection, so
                        // pion allocates it a repair stream and writes the group into the *answer*
                        // (`rtpsender.go:210-212`, `sdp.go:477-487`); `create_offer`, which does the
                        // same for the dual-PC subscriber, is never reached for this role.
                        out = Some(if d.video && flexfec_negotiate {
                            let offered_section = offered_sections
                                .iter()
                                .copied()
                                .find(|s| sdp_munge::section_mid(s) == mid_str)
                                .unwrap_or("");
                            sdp_munge::answer_fec_send(
                                &rewritten,
                                offered_section,
                                t.fec_send_offers
                                    .get(&mid)
                                    .copied()
                                    .filter(|old| used_ssrcs.insert(old.repair)),
                                || loop {
                                    let mut b = [0u8; 4];
                                    rtc_core::util::fill_random(&mut b);
                                    let ssrc = u32::from_be_bytes(b);
                                    if ssrc != 0 && used_ssrcs.insert(ssrc) {
                                        break ssrc;
                                    }
                                },
                            )
                            .map(|(munged, decl)| {
                                fec_declared.push((mid, decl));
                                munged
                            })
                            .unwrap_or(rewritten)
                        } else {
                            rewritten
                        });
                    } else if let Some(raw) = sdp_munge::section_direction(cur) {
                        use Direction::*;
                        // str0m inverts the offer. Pion SetRemoteDescription
                        // instead updates the previous local transceiver direction.
                        let previous = previous_idle.get(&mid).copied();
                        let direction = match (Direction::from(raw), previous) {
                            (Inactive, _) => Inactive,
                            (SendOnly, _) if t.retired.contains(&mid) => Inactive,
                            (SendOnly, Some(RecvOnly | Inactive)) => Inactive,
                            (SendOnly, _) => SendOnly,
                            (SendRecv, Some(SendOnly | SendRecv)) => SendRecv,
                            (SendRecv, _) => RecvOnly,
                            (RecvOnly, Some(old)) if old.is_sending() => old,
                            (RecvOnly, _) => RecvOnly,
                        };
                        t.idle_directions.insert(mid, direction);
                        out = Some(if direction == Inactive && raw == "sendonly" {
                            sdp_munge::make_inactive(cur)
                        } else {
                            sdp_munge::unassigned_send_section(cur, direction)
                        });
                    }
                }
                if sdp_munge::section_kind(sec) == Some("audio")
                    && let Some(trimmed) = sdp_munge::restrict_audio_red(
                        out.as_deref().unwrap_or(sec),
                        t.remote_red_pts.get(&mid).map_or(&[], Vec::as_slice),
                    )
                {
                    return Some(trimmed);
                }
                out
            });
            // BufferBase.Bind resolves the repair codec without requiring
            // FEC-FR. A send-side offer can negotiate it for downlink only.
            if flexfec_negotiate && role != PcRole::Subscriber {
                let upstream = self.cfg.rtc.flexfec.upstream_enabled;
                t.rtc.set_fec_receive_mids(
                    sdp_munge::video_flexfec_pts(&text)
                        .into_iter()
                        .filter(|(_, pt)| upstream && *pt != 0)
                        .map(|(mid, _)| Mid::from(mid.as_str())),
                );
            }
            if role == PcRole::Single {
                // A new answer supersedes the previous negotiated pairs, including
                // sections where the peer has stopped offering repair packets.
                let retired: Vec<_> = t
                    .fec_send_offers
                    .iter()
                    .filter(|(mid, old)| !fec_declared.iter().any(|(m, d)| m == *mid && d == *old))
                    .map(|(mid, _)| *mid)
                    .collect();
                for mid in retired {
                    t.close_fec_send(mid);
                    t.fec_send_offers.remove(&mid);
                    t.fec_send_answered.remove(&mid);
                }
            }
            for (mid, decl) in fec_declared {
                t.fec_send_offers.insert(mid, decl);
                // On the route where the server answers, its own section list *is* the negotiated
                // one, so the type pion would have kept from the offer is recorded here rather than
                // by `handle_answer` reading a peer's answer.
                t.fec_send_answered.insert(mid, decl.pt);
            }
            // pion closes the candidate list only once gathering is complete. `GetAnswer` waits for
            // that on the one-shot route (`transport.go:1868`) and the engine defers the answer
            // while a server-reflexive candidate is still outstanding; the WS site (`:3012`) answers
            // mid-gathering, so it stays open like Go's.
            text =
                sdp_munge::align_answer_attributes(&text, sdp, t.spec.one_shot && !t.srflx_pending);
        }

        // A previously bound down track does not emit another Bound event when
        // the peer adds FlexFEC or changes its payload type on a later offer.
        if role == PcRole::Single && flexfec_negotiate {
            let t = &self.transports[&tid];
            let rebind: Vec<_> = t
                .assigned
                .iter()
                .filter_map(|&(_, di)| {
                    let down = self.downs.get(di)?;
                    (down.bound_emitted && down.is_video()).then_some(di)
                })
                .collect();
            for di in rebind {
                self.bind_fec_send_track(di);
            }
        }

        // ---- RED policy for new audio down tracks ----
        for &di in &bound_now {
            self.configure_red(di, now);
            self.notify_audio_codec_negotiated(di);
        }

        // ---- events ----
        self.events.extend(added);
        for mid in not_receiving {
            self.report_remote_stopped(tid, mid);
        }
        let mid_map = if role == PcRole::Single {
            mid_to_track_id(&self.down_by_mid, &self.downs, tid)
        } else {
            BTreeMap::new()
        };
        {
            let Self {
                transports,
                events,
                ufrag_changes,
                ..
            } = self;
            let t = transports.get_mut(&tid).expect("transport exists");
            let first_answer = !t.local_description_sent;
            if !t.gather_srflx
                && let Some(ufrag) = sdp_munge::ice_ufrag(&text)
            {
                adopt_ufrag(t, ufrag, ufrag_changes);
            }
            t.last_local_first_mid = sdp_munge::mids(&text).first().map(|(m, _)| m.clone());
            if t.spec.one_shot
                && !t.defer_one_shot_answer
                && (t.srflx_pending || (t.refresh_one_shot_host && restart))
            {
                t.one_shot_answer_waiting = Some((id, sdp.to_owned()));
            } else if !t.defer_one_shot_answer {
                let mut sdp =
                    crate::ice_fallback::filter_sdp_candidates(&text, t.spec.ice_preference);
                if role == PcRole::Single && (first_answer || t.spec.one_shot) {
                    sdp = sdp_munge::pair_inline_ice_components(&sdp);
                }
                events.push(MediaEvent::LocalDescription {
                    participant: t.spec.participant.clone(),
                    transport: tid,
                    target: t.spec.role.target(),
                    kind: SdpType::Answer,
                    sdp,
                    trickle_only: !t.spec.one_shot
                        && if first_answer {
                            role == PcRole::Publisher
                        } else {
                            restart
                        },
                    id,
                    mid_to_track_id: mid_map,
                });
            }
            t.local_description_sent = true;
            flush_candidates(t, events);
        }
        for &di in &bound_now {
            self.emit_bound(di, now);
        }
        if !bound_now.is_empty() {
            self.on_downtracks_bound(tid, &bound_now, now);
        }
        self.mark_dirty(tid);
    }

    fn fail_sdp_negotiation(&mut self, tid: TransportId) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if t.negotiation_failed {
            return;
        }
        // Go propagates remote SDP errors immediately to OnNegotiationFailed.
        // Keep old ICE credentials fenced until the room replaces this PC.
        t.negotiation_failed = true;
        t.pending_offer = None;
        t.answer_deadline = None;
        t.debounce_at = None;
        self.events.push(MediaEvent::NegotiationFailed {
            participant: t.spec.participant.clone(),
            recovery_epoch: t.recovery_epoch,
        });
    }

    fn handle_answer(&mut self, tid: TransportId, sdp: &str, id: u32, now: Instant) {
        let Some(t) = self.transports.get(&tid) else {
            return;
        };
        if t.negotiation_failed || !remote_sdp_within_limits(sdp) {
            return;
        }
        let filtered = crate::ice_fallback::filter_sdp_candidates(sdp, t.spec.ice_preference);
        let sdp = filtered.as_str();
        let answer = match SdpAnswer::from_sdp_string(sdp) {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(transport = %tid, error = %e, "unparseable subscriber answer");
                self.fail_sdp_negotiation(tid);
                return;
            }
        };
        // Pion rejects SetRemoteDescription(answer) in Stable. A mismatched
        // ID alone is only diagnostic while a local offer is outstanding.
        if t.pending_offer.is_none() {
            self.record_service_operation(crate::ServiceOperation::AnswerRejected);
            self.fail_sdp_negotiation(tid);
            return;
        }
        let prev = {
            let Self {
                transports,
                ufrag_changes,
                ..
            } = self;
            let Some(t) = transports.get_mut(&tid) else {
                return;
            };
            let Some(pending) = t.pending_offer.take() else {
                return;
            };
            if id != 0 && id != t.offer_seq {
                tracing::debug!(transport = %tid, got = id, expected = t.offer_seq, "answer id mismatch");
            }
            let prev = t.neg;
            t.neg = NegState::Idle;
            t.answer_deadline = None;
            let ufrags = answer.trickle_ufrags();
            if let Err(e) = t.rtc.sdp_api().accept_answer(pending, answer) {
                tracing::warn!(transport = %tid, error = %e, "subscriber answer rejected");
                self.record_service_operation(crate::ServiceOperation::AnswerRejected);
                self.fail_sdp_negotiation(tid);
                (prev, false)
            } else {
                t.pc_start_pending = true;
                t.remote_trickle_ufrags = ufrags;
                if let Some(u) = t.pending_restart_ufrag.take() {
                    if let Some(pending) = t.recovery_pending.as_mut() {
                        pending.sdp_applied = true;
                    }
                    t.failed = false;
                    t.disconnected_since = None;
                    adopt_ufrag(t, &u, ufrag_changes);
                }
                (prev, true)
            }
        };
        let (prev, accepted) = prev;
        self.drive_now(tid, now);
        if !accepted {
            // Release provisional m-line bindings before full reconnect.
            let offered: Vec<Mid> = self
                .transports
                .get_mut(&tid)
                .map(|t| std::mem::take(&mut t.offered))
                .unwrap_or_default();
            for mid in offered {
                if let Some(di) = self.down_by_mid.remove(&(tid, mid)) {
                    if let Some(d) = self.downs.get_mut(di) {
                        d.mid = None;
                        d.negotiated = false;
                    }
                    if let Some(t) = self.transports.get_mut(&tid) {
                        t.pending_adds.push(di);
                    }
                }
            }
            return;
        }
        if !self.apply_queued_candidates(tid, now) {
            return;
        }
        self.note_remote_red_pts(tid, sdp);
        self.note_fec_answered(tid, sdp);

        // Down tracks of the answered offer are now negotiated.
        let offered: Vec<Mid> = self
            .transports
            .get_mut(&tid)
            .map(|t| std::mem::take(&mut t.offered))
            .unwrap_or_default();
        let mut bound = Vec::new();
        let mut failed = Vec::new();
        for mid in offered {
            let Some(&di) = self.down_by_mid.get(&(tid, mid)) else {
                continue;
            };
            // DownTrack.Bind matches against this sender's negotiated codecs.
            // An accepted m-line alone does not imply a compatible receiver.
            let ok = self.downs.get(di).and_then(|d| self.ups.get(d.up))
                .is_some_and(|up| sender_can_bind(&self.transports[&tid], mid, up));
            if ok {
                if let Some(d) = self.downs.get_mut(di) {
                    d.negotiated = true;
                }
                bound.push(di);
            } else {
                failed.push(di);
            }
        }
        for &di in &bound {
            self.configure_red(di, now);
            self.notify_audio_codec_negotiated(di);
            self.emit_bound(di, now);
        }
        if !bound.is_empty() {
            self.on_downtracks_bound(tid, &bound, now);
        }
        for di in failed {
            if let Some(d) = self.downs.get_mut(di)
                && !d.codec_failed
            {
                d.codec_failed = true;
                self.events.push(MediaEvent::SubscriptionFailed {
                    subscriber: d.spec.subscriber.clone(),
                    track_sid: d.spec.track_sid.clone(),
                    error: SubscriptionError::CodecUnsupported,
                });
            }
        }
        if let Some(t) = self.transports.get_mut(&tid) {
            flush_candidates(t, &mut self.events);
        }
        self.mark_dirty(tid);

        let more = self.transports.get(&tid).is_some_and(|t| {
            !t.pending_adds.is_empty() || !t.pending_stops.is_empty() || t.ice_restart_pending
        });
        if prev == NegState::Retry {
            self.create_offer(tid, now);
        } else if more {
            self.negotiate(tid, false, now);
        }
    }

    fn emit_bound(&mut self, di: usize, now: Instant) {
        let Some(d) = self.downs.get_mut(di) else {
            return;
        };
        let (Some(mid), true) = (d.mid, d.negotiated) else {
            return;
        };
        if d.bound_emitted {
            return;
        }
        if let Some(transport) = d.transport.and_then(|tid| self.transports.get_mut(&tid))
            && let Some(stream) = transport.rtc.direct_api().stream_tx_by_mid(mid, None)
        {
            // Fixed Go limits retransmission history by packet count. Apply the
            // policy at bind so it also covers original VP9/AV1 packet writers.
            let size = if d.is_video() {
                self.cfg.rtc.packet_buffer_size_video
            } else {
                self.cfg.rtc.packet_buffer_size_audio
            };
            stream.set_rtx_cache(size.max(1), std::time::Duration::MAX, None);
            stream.bind_nack_clock(now);
            // Go builds the retransmit budget once per down track, keyed by media kind
            // (`pkg/sfu/downtrack.go:414`); a non-positive `max_ratio` leaves it unbounded.
            let budget = if d.is_video() {
                self.cfg.rtc.rtx_budget.video
            } else {
                self.cfg.rtc.rtx_budget.audio
            };
            stream.set_rtx_budget(budget.max_ratio, budget.burst_bytes);
        }
        // SubscribedTrack.Bound uses the latest video settings, including a
        // request still in debounce. Adaptive clients need a visible first
        // frame to trigger their next viewport update.
        // Rates and dimensions may have arrived since subscription.
        // Go Bound reapplies every video setting, even without a pending edit.
        let refresh = d.is_video();
        if refresh {
            d.apply_pending_settings();
            if d.spec.adaptive_stream {
                d.settings.disabled = false;
            }
        }
        if refresh {
            d.allocator_unmanaged = self.ups.get(d.up).map(|up| up.unmanaged_screenshare());
        }
        d.bound_emitted = true;
        let up = d.up;
        self.subscribed_kinds.observe(d.kind);
        self.events.push(MediaEvent::SubscriptionBound {
            subscriber: d.spec.subscriber.clone(),
            track_sid: d.spec.track_sid.clone(),
            mid: mid.to_string(),
        });
        // SubscribedTrack.OnCodecNegotiated wakes a matching video receiver
        // at HIGH. Bound then applies the actual subscriber limit, so the
        // ordinary dynacast pause delay governs any immediate downgrade.
        if d.is_video()
            && self.receiver_codec_supported(di, up)
            && let Some(source) = self.ups.get_mut(up)
        {
            let high = rtc_core::model::VideoQuality::High;
            let spatial = crate::layers::spatial_for_quality(&source.layers, high);
            let quality = source.quality_for_spatial(spatial);
            if source.dynacast.as_mut().is_some_and(|dc| dc.set_demand(quality)) {
                self.commit_dynacast(up, false, now);
            }
        }
        self.bind_receiver_report_source(di);
        self.bind_fec_send_track(di);
        if refresh {
            self.apply_subscription_settings(di, now, true);
        } else {
            self.update_dynacast(up, now);
        }
    }

    /// Go: `bindFEC` for the track's transceiver (`pkg/sfu/downtrack_fec.go:29-52`), which runs on
    /// every bind and replaces any encoder the previous one left. A flow only appears where this
    /// server offered a repair stream and the peer answered with the codec; the protection is the one
    /// the subscriber last asked for, which is normally disabled until it says otherwise.
    fn bind_fec_send_track(&mut self, di: usize) {
        let Some(d) = self.downs.get(di) else {
            return;
        };
        if !d.is_video() {
            return;
        }
        let (Some(tid), Some(mid)) = (d.transport, d.mid) else {
            return;
        };
        // Skip report tracking on transports that cannot negotiate repairs.
        if !self.transports.get(&tid).is_some_and(|t| self.flexfec_gate(&t.spec)) {
            return;
        }
        let (protection, layer) = (d.fec_protection, d.current);
        let mode = self.cfg.rtc.congestion_control.effective_feedback_mode();
        if let Some(t) = self.transports.get_mut(&tid) {
            t.bind_fec_send(mid, mode, protection, layer);
        }
    }

    /// Keep negotiated RED available for a RED source. Active encoding of
    /// plain Opus also requires the publication to permit RED.
    ///
    /// This switch only governs the writer's own chain synthesis. A publication that already
    /// sent an RFC 2198 chain keeps forwarding it verbatim (forward.rs), which is what Go's
    /// wrapped receiver does: `DisableRed`/`active_red_encoding` never strip a published chain.
    /// See SPEC-0077 C109-a and
    /// `regression::red_publication_forwards_the_published_chain_verbatim_instead_of_resynthesizing`.
    pub(crate) fn configure_red(&mut self, di: usize, now: Instant) {
        let active_red = self.cfg.audio.active_red_encoding;
        let Some(d) = self.downs.get_mut(di) else { return };
        if d.is_video() {
            return;
        }
        let (Some(tid), Some(mid)) = (d.transport, d.mid) else {
            return;
        };
        let Some(up) = self.ups.get(d.up) else { return };
        let publisher_red = red_enabled(&up.spec)
            && (active_red || up.mime.eq_ignore_ascii_case("audio/red"));
        d.red_disabled = d.encrypted || !publisher_red;
        if let Some(t) = self.transports.get_mut(&tid) {
            let enabled = configure_audio_sender(t, mid, d, up);
            if t.rtc.direct_api().set_red_send(mid, enabled) {
                self.drive_now(tid, now);
            }
        }
    }

    /// Record the RFC 2198 chain types the peer advertises on each audio m-line of a
    /// remote description that was just applied. A published chain is only forwarded to a
    /// peer that named a type for it, so this is the negotiation half of the pass-through
    /// (the other half is the local codec config binding a RED type to the frame's PT).
    /// Withdrawal must also stop the writer synthesizing new RED packets.
    fn note_remote_red_pts(&mut self, tid: TransportId, sdp: &str) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let mut advertised: std::collections::HashMap<Mid, Vec<u8>> = Default::default();
        for (mid, pt) in sdp_munge::audio_red_pts(sdp) {
            advertised
                .entry(Mid::from(mid.as_str()))
                .or_default()
                .push(pt);
        }
        t.remote_red_pts = advertised;
        for (id, kind) in sdp_munge::mids(sdp) {
            if kind != "audio" {
                continue;
            }
            let mid = Mid::from(id.as_str());
            let enabled = if let Some(&di) = self.down_by_mid.get(&(tid, mid))
                && let Some(d) = self.downs.get_mut(di)
                && let Some(up) = self.ups.get(d.up)
            {
                configure_audio_sender(t, mid, d, up)
            } else {
                t.any_negotiated_codec(mid, |mime| mime == "audio/red")
            };
            t.rtc.direct_api().set_red_send(mid, enabled);
        }
    }

    /// Record the flexfec-03 payload types a peer accepted per video m-line. Go reads the same
    /// facts out of the transceiver's negotiated codec list when it binds a track
    /// (`pkg/sfu/downtrack_fec.go:33-41`), and a subscriber that answers without the type never gets
    /// a repair stream. A later description replaces the type, since that is what pion renegotiates.
    fn note_fec_answered(&mut self, tid: TransportId, sdp: &str) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        // An answer is a complete snapshot, including refusals by omission.
        t.fec_send_answered.clear();
        for (mid, pt) in sdp_munge::video_flexfec_pts(sdp) {
            let mid = Mid::from(mid.as_str());
            if t.rtc
                .media(mid)
                .is_some_and(|m| !m.disabled() && m.direction().is_sending())
            {
                t.fec_send_answered.insert(mid, pt);
            }
        }
        let mut rebind = Vec::new();
        let mut close = Vec::new();
        for (&mid, decl) in &t.fec_send_offers {
            if t.fec_send_answered.get(&mid) != Some(&decl.pt) {
                close.push(mid);
            } else if let Some(&di) = self.down_by_mid.get(&(tid, mid))
                && self.downs.get(di).is_some_and(|d| d.bound_emitted)
            {
                // Existing down tracks do not emit another Bound on an ICE restart.
                rebind.push(di);
            }
        }
        for mid in close {
            t.close_fec_send(mid);
        }
        for di in rebind {
            self.bind_fec_send_track(di);
        }
    }

    /// The FlexFEC-03 negotiation gate of one peer connection.
    ///
    /// Go computes it per direction (`pkg/rtc/config.go:150-152,225`) and then, for a send-side
    /// PC, unions the subscriber leg into it (`pkg/rtc/transport.go:364-372`) because
    /// `IsSendSide` is set for one-shot and single-PC signalling
    /// (`pkg/rtc/transportmanager.go:168`). Measured on Go v1.14.1 WHIP: `upstream_enabled`
    /// alone, `downstream_enabled` alone and both negotiate identically, while recovery stays
    /// gated on `upstream_enabled` alone (`pkg/rtc/config.go:134,146`).
    pub(crate) fn flexfec_gate(&self, spec: &TransportSpec) -> bool {
        let f = self.cfg.rtc.flexfec;
        match spec.role {
            PcRole::Subscriber => f.downstream_enabled,
            PcRole::Publisher if spec.one_shot => f.upstream_enabled || f.downstream_enabled,
            PcRole::Publisher => f.upstream_enabled,
            PcRole::Single => f.upstream_enabled || f.downstream_enabled,
        }
    }

    /// Record the offer's `a=ssrc-group:FEC-FR` pairs, exactly where Go calls
    /// `BufferFactory.SetFECPair` (`pkg/rtc/transport.go:3142-3149`): inside the negotiation
    /// gate, one entry per repair SSRC, a later declaration of the same repair SSRC winning.
    ///
    /// A pair whose section negotiated a flexfec-03 codec also becomes a live decoder: Go creates
    /// one in `maybeCreateFECDecoderLocked` once the buffer is bound and knows the repair SSRC plus
    /// the negotiated payload type (`pkg/sfu/buffer/buffer_base.go:1063-1071`). The payload type and
    /// the mutable extension ids come from the protected track's negotiated `RTPParameters`, i.e.
    /// the offer's own media section (`:359-365`, `:392-393`), and only a single-peer-connection
    /// publisher leg registers `abs-send-time` at all (`pkg/rtc/config.go:150-201`).
    pub(crate) fn note_fec_pairs(&mut self, tid: TransportId, sdp: &str, gate: bool) {
        if !gate {
            return;
        }
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let mut pairs = sdp_munge::fec_fr_pairs(sdp);
        // BufferBase.maybeCreateFECDecoderLocked treats zero as unbound.
        // Don't retain it as a competing route on subsequent offers.
        pairs.retain(|&(repair, _)| repair != 0);
        // A primary or RTX source can reclaim a repair SSRC. Retire both
        // queued packets and decoder history before the old pair can return.
        // An omitted section alone does not reassign any source.
        if !t.fec_pairs.is_empty() {
            let repairs: std::collections::HashSet<_> =
                pairs.iter().map(|&(repair, _)| repair).collect();
            let mut reassigned = std::collections::HashSet::new();
            let mut non_primary = std::collections::HashSet::new();
            for section in sdp_munge::split_sections(sdp).1 {
                if !matches!(sdp_munge::section_kind(section), Some("audio" | "video"))
                    || matches!(sdp_munge::section_direction(section), Some("recvonly" | "inactive"))
                    || section.split_whitespace().nth(1) == Some("0")
                {
                    continue;
                }
                let ids = sdp_munge::section_ssrcs(section);
                // A former protected video source can become an RTX or
                // FEC sender. Its old decoder cannot follow that SSRC.
                if sdp_munge::section_kind(section) == Some("audio") {
                    non_primary.extend(ids.iter().copied());
                } else {
                    non_primary.extend(section.lines().filter_map(|line| {
                        repair_group_ssrc(line.strip_prefix("a=ssrc-group:")?.split_whitespace())
                    }));
                }
                reassigned.extend(ids.into_iter().filter(|id| !repairs.contains(id)));
            }
            t.fec_pairs.retain(|&repair, media| {
                if !reassigned.contains(&repair) && !non_primary.contains(media) {
                    return true;
                }
                t.rtc.clear_fec_pair(repair.into());
                if t.fec_flows.get(media).is_some_and(|flow| flow.cfg().repair == repair) {
                    t.fec_flows.remove(media);
                }
                false
            });
        }
        for &(fec, base) in &pairs {
            // A repair SSRC moving away ends its decoder's recovery window.
            // Moving back must not resurrect packets from before the move.
            if let Some(old) = t.fec_pairs.insert(fec, base)
                && old != base
                && t.fec_flows.get(&old).is_some_and(|flow| flow.cfg().repair == fec)
            {
                t.fec_flows.remove(&old);
            }
        }
        if t.role() != PcRole::Subscriber {
            let consolidated = t.role() == PcRole::Single;
            let mut flows = sdp_munge::fec_flows(sdp, consolidated);
            flows.extend(sdp_munge::retained_fec_flows(
                sdp, consolidated, &t.fec_pairs, &mut pairs,
            ));
            let accepted: std::collections::HashSet<_> =
                flows.iter().map(|flow| (flow.repair, flow.media)).collect();
            // An explicit pair without a usable repair codec is recorded but
            // cannot inherit a previously negotiated decoder or packet route.
            for (repair, media) in pairs {
                if t.fec_pairs.get(&repair) != Some(&media) || accepted.contains(&(repair, media)) {
                    continue;
                }
                t.rtc.clear_fec_pair(repair.into());
                if t.fec_flows.get(&media).is_some_and(|flow| flow.cfg().repair == repair) {
                    t.fec_flows.remove(&media);
                }
            }
            for flow in flows {
                if t.fec_pairs.get(&flow.repair) != Some(&flow.media) {
                    continue;
                }
                let cfg = crate::fec_flow::FecFlowCfg {
                    repair: flow.repair,
                    media: flow.media,
                    payload_type: flow.payload_type,
                    mutable_ext_ids: flow.mutable_ext_ids,
                };
                t.rtc
                    .set_fec_pair(cfg.repair.into(), cfg.media.into(), cfg.payload_type.into());
                // Keep the repair SSRC for authenticated TWCC on send-side
                // sessions, but the buffer factory gates decoding on upstream.
                if !self.cfg.rtc.flexfec.upstream_enabled {
                    t.fec_flows.remove(&cfg.media);
                    continue;
                }
                // Like maybeCreateFECDecoderLocked, keep the current recovery window
                // across offers that repeat the same negotiated repair parameters.
                if t.fec_flows.get(&cfg.media).is_none_or(|flow| flow.cfg() != &cfg) {
                    t.fec_flows.insert(cfg.media, FecFlow::new(cfg));
                }
            }
        }
    }

    /// Drain one transport right after a mutation (events are queued, not handled).
    pub(crate) fn drive_now(&mut self, tid: TransportId, now: Instant) {
        let Self {
            transports,
            out,
            io,
            queue,
            ..
        } = self;
        if let Some(t) = transports.get_mut(&tid) {
            t.drive(now, self.allocator_estimate_clock, &**out, io, queue);
        }
    }

    fn apply_queued_candidates(&mut self, tid: TransportId, now: Instant) -> bool {
        if self.transports.get(&tid).is_some_and(|t| t.queued_candidate_error) {
            self.fail_sdp_negotiation(tid);
            return false;
        }
        let queued = match self.transports.get_mut(&tid) {
            Some(t) => {
                t.remote_description_applied = true;
                if t.ice_first_connected_at.is_none() && t.ice_checking_since.is_none() {
                    t.ice_checking_since = Some(now);
                    t.ice_next_check_at =
                        Some(now + crate::ice_fallback::SOURCE_ICE_CHECK_INTERVAL);
                }
                std::mem::take(&mut t.queued_remote_candidates)
            }
            None => return false,
        };
        for c in queued {
            if let Some(t) = self.transports.get_mut(&tid) {
                t.apply_trickle(c);
            }
            self.drive_now(tid, now);
        }
        true
    }

    // ------------------------------------------------------------------
    // server offers (dual-PC subscriber)
    // ------------------------------------------------------------------

    /// `Negotiate(force)`: debounced 10 ms (150 ms if the last negotiation was within
    /// 150 ms); `force` offers now.
    pub(crate) fn negotiate(&mut self, tid: TransportId, force: bool, now: Instant) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if t.role() != PcRole::Subscriber
            || t.negotiation_failed
            || !t.rtc.is_alive()
            || (t.failed && !t.ice_restart_requested)
        {
            return;
        }
        if force {
            t.debounce_at = None;
            t.last_negotiation = Some(now);
            self.create_offer(tid, now);
            return;
        }
        if t.debounce_at.is_none() {
            let recent = t
                .last_negotiation
                .is_some_and(|l| now.saturating_duration_since(l) <= NEGOTIATE_LONG);
            t.debounce_at = Some(
                now + if recent {
                    NEGOTIATE_LONG
                } else {
                    NEGOTIATE_SHORT
                },
            );
        }
    }

    /// `createAndSendOffer` with the None/Remote/Retry serialization.
    pub(crate) fn create_offer(&mut self, tid: TransportId, now: Instant) {
        let Self {
            transports,
            downs,
            down_by_mid,
            events,
            dirty,
            cfg,
            ..
        } = self;
        let Some(t) = transports.get_mut(&tid) else {
            return;
        };
        if t.role() != PcRole::Subscriber
            || t.negotiation_failed
            || !t.rtc.is_alive()
            || (t.failed && !t.ice_restart_requested)
        {
            return;
        }
        // No local negotiation has started: Go GatheringStateNew skips the
        // request, preserving the armed reset for a later actual restart.
        if t.ice_restart_requested && !t.local_host_gathering_complete {
            t.ice_restart_pending = false;
            t.ice_restart_requested = false;
            return;
        }
        // Go doICERestart consumes reset after gathering, before inspecting
        // negotiation/remote-description state. Native local candidates are a
        // completed input to create_transport, not an asynchronous gather task.
        let mut interrupted_offer = None;
        if t.ice_restart_requested && t.local_host_gathering_complete {
            t.ice_restart_requested = false;
            t.reset_ice_history_if_armed(events);
            if !t.remote_description_applied
                && t.neg != NegState::Idle
                && let Some(sdp) = t.last_local_offer_sdp.clone()
            {
                t.neg = NegState::Retry;
                t.offer_seq = t.offer_seq.wrapping_add(1).max(1);
                events.push(MediaEvent::LocalDescription {
                    participant: t.spec.participant.clone(),
                    transport: tid,
                    target: t.spec.role.target(),
                    kind: SdpType::Offer,
                    trickle_only: !t.spec.one_shot,
                    sdp: crate::ice_fallback::filter_sdp_candidates(&sdp, t.spec.ice_preference),
                    id: t.offer_seq,
                    mid_to_track_id: mid_to_track_id(down_by_mid, downs, tid),
                });
                // Keep the original pending offer and answer deadline. The
                // requested credential restart occurs after its real answer.
                return;
            }
            // Go doICERestart re-applies the last answer when a later
            // negotiation stalls. str0m still holds the committed session,
            // so carry its outstanding changes into a fresh restart offer.
            if t.remote_description_applied && t.neg != NegState::Idle {
                interrupted_offer = t.pending_offer.take();
                t.neg = NegState::Idle;
            }
        }
        match t.neg {
            NegState::Remote => {
                t.neg = NegState::Retry;
                return;
            }
            NegState::Retry => return,
            NegState::Idle => {}
        }

        // Stops apply to negotiated, still active m-lines only.
        let stops: Vec<Mid> = t
            .pending_stops
            .drain(..)
            .filter(|m| t.rtc.media(*m).is_some_and(|me| !me.disabled()))
            .collect();
        let adds: Vec<usize> = std::mem::take(&mut t.pending_adds);

        if t.ice_restart_pending {
            t.reset_candidate_budget();
        }
        let mut api = t.rtc.sdp_api();
        let mut offered = Vec::new();
        if let Some(pending) = interrupted_offer {
            api.merge(pending);
            offered = std::mem::take(&mut t.offered);
        }
        if t.spec.server_data_channels && !t.channels_created {
            let id = api.add_channel_with_config(ChannelConfig {
                label: LABEL_RELIABLE.to_string(),
                ordered: true,
                reliability: Reliability::Reliable,
                ..Default::default()
            });
            t.local_channel_ids.push(id);
            let id = api.add_channel_with_config(ChannelConfig {
                label: LABEL_LOSSY.to_string(),
                ordered: false,
                reliability: Reliability::MaxRetransmits { retransmits: 0 },
                ..Default::default()
            });
            t.local_channel_ids.push(id);
            if t.spec.enable_data_tracks {
                let id = api.add_channel_with_config(ChannelConfig {
                    label: LABEL_DATA_TRACK.to_string(),
                    ordered: false,
                    reliability: Reliability::MaxRetransmits { retransmits: 0 },
                    ..Default::default()
                });
                t.local_channel_ids.push(id);
            }
            t.channels_created = true;
        }
        for di in adds {
            let Some(d) = downs.get_mut(di) else { continue };
            if d.mid.is_some() || d.transport != Some(tid) {
                continue;
            }
            let mid = api.add_media(
                media_kind(d.kind),
                Direction::SendOnly,
                Some(d.spec.stream_id.clone()),
                Some(d.spec.track_sid.to_string()),
                None,
            );
            d.mid = Some(mid);
            d.negotiated = false;
            down_by_mid.insert((tid, mid), di);
            offered.push(mid);
        }
        for m in &stops {
            api.stop_media(*m);
        }
        let mut restart_ufrag = None;
        if t.ice_restart_pending {
            t.ice_restart_pending = false;
            restart_ufrag = Some(api.ice_restart(true).ufrag);
            t.selected_ice_last_receive = None;
            t.disconnected_since = None;
        }
        if !api.has_changes() {
            return;
        }
        let Some((offer, pending)) = api.apply() else {
            // Applied without negotiation (e.g. extra data channels).
            if !dirty.contains(&tid) {
                dirty.push(tid);
            }
            return;
        };

        // Registering flexfec-03 in the subscriber media engine is what makes pion allocate a
        // repair SSRC per video sender and write `a=ssrc-group:FEC-FR` into the offer
        // (`pkg/rtc/mediaengine.go:139-147`, `pkg/rtc/transport.go:364-372`). str0m has no codec
        // slot for the type, so the group is munged here and the numbers are remembered for the
        // bind; an existing declaration for the mid survives so a renegotiation does not move the
        // repair sequence space out from under a live encoder.
        let protect_video = cfg.rtc.flexfec.downstream_enabled;
        let offer_text = offer.to_sdp_string();
        let mut used_ssrcs: std::collections::HashSet<u32> =
            sdp_munge::sdp_ssrcs(&offer_text).into_iter().collect();
        let mut fec_declared: Vec<(Mid, sdp_munge::FecSendDecl)> = Vec::new();
        let sdp = sdp_munge::map_sections(&offer_text, |mid_str, sec| {
            let mid = Mid::from(mid_str?);
            let active = down_by_mid.get(&(tid, mid)).and_then(|&di| downs.get(di));
            let d = sender_description(t, mid, active)?;
            if !matches!(sdp_munge::section_direction(sec), Some("sendonly" | "sendrecv")) {
                return None;
            }
            let identity = sdp_munge::rewrite_msid(sec, d.stream, d.track);
            let sec = identity.as_str();
            if d.video && protect_video {
                let mut previous = t
                    .fec_send_offers
                    .get(&mid)
                    .filter(|decl| Some(decl.media) == sdp_munge::send_section_ssrc(sec))
                    .map(|decl| decl.repair);
                let mint = || loop {
                    if let Some(repair) = previous.take()
                        && used_ssrcs.insert(repair)
                    {
                        break repair;
                    }
                    let mut b = [0u8; 4];
                    rtc_core::util::fill_random(&mut b);
                    let ssrc = u32::from_be_bytes(b);
                    if ssrc != 0 && used_ssrcs.insert(ssrc) {
                        break ssrc;
                    }
                };
                if let Some((munged, decl)) = sdp_munge::offer_fec_send(sec, mint) {
                    fec_declared.push((mid, decl));
                    return Some(munged);
                }
            }
            let stereo = !d.video && d.stereo;
            Some(if stereo { sdp_munge::add_opus_sprop_stereo(sec) } else { identity })
        });
        for (mid, decl) in fec_declared {
            if t.fec_send_offers.get(&mid).is_some_and(|old| *old != decl) {
                t.close_fec_send(mid);
            }
            t.fec_send_offers.insert(mid, decl);
        }
        let trickle_only =
            !t.spec.one_shot && (!t.local_description_sent || restart_ufrag.is_some());

        t.local_host_gathering_complete = true;
        t.last_local_offer_sdp = Some(sdp.clone());
        t.pending_offer = Some(pending);
        t.neg = NegState::Remote;
        t.offer_seq = t.offer_seq.wrapping_add(1).max(1);
        t.answer_deadline = Some(now + ANSWER_TIMEOUT);
        t.offered = offered;
        if restart_ufrag.is_some() {
            t.pending_restart_ufrag = restart_ufrag;
            t.report_ice_path(rtc_core::transport_fallback::IceConnection::Unknown, events);
        }
        t.last_local_first_mid = sdp_munge::mids(&sdp).first().map(|(m, _)| m.clone());
        events.push(MediaEvent::LocalDescription {
            participant: t.spec.participant.clone(),
            transport: tid,
            target: t.spec.role.target(),
            kind: SdpType::Offer,
            trickle_only,
            sdp: crate::ice_fallback::filter_sdp_candidates(&sdp, t.spec.ice_preference),
            id: t.offer_seq,
            mid_to_track_id: mid_to_track_id(down_by_mid, downs, tid),
        });
        t.record_connection_start();
        t.local_description_sent = true;
        flush_candidates(t, events);
        if !dirty.contains(&tid) {
            dirty.push(tid);
        }
    }

    // ------------------------------------------------------------------
    // candidates
    // ------------------------------------------------------------------

    pub(crate) fn on_remote_candidate(&mut self, tid: TransportId, init: CandidateInit) {
        if let Some(epoch) = self.admit_trickle(tid, &init.candidate) {
            self.insert_candidate(tid, init, Some((tid, epoch)));
        }
    }

    /// Charge before filtering or starting asynchronous name resolution.
    pub fn admit_trickle(&mut self, tid: TransportId, line: &str) -> Option<u64> {
        let t = self.transports.get_mut(&tid)?;
        if t.negotiation_failed || t.trickled_candidates >= MAX_ICE_CANDIDATES {
            return None;
        }
        t.trickled_candidates += 1;
        if crate::ice_fallback::prefer_tcp(t.spec.ice_preference)
            && !line.to_lowercase().contains("tcp")
        {
            return None;
        }
        Some(t.trickle_epoch)
    }

    /// SDP candidates already counted against the description have no trickle ticket.
    pub fn apply_resolved_candidate(
        &mut self,
        tid: TransportId,
        init: CandidateInit,
        ticket: Option<(TransportId, u64)>,
        now: Instant,
    ) {
        self.insert_candidate(tid, init, ticket);
        self.run(now);
    }

    fn insert_candidate(
        &mut self,
        tid: TransportId,
        init: CandidateInit,
        ticket: Option<(TransportId, u64)>,
    ) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if t.negotiation_failed || ticket.is_some_and(|key| key != (tid, t.trickle_epoch)) {
            return;
        }
        if ticket.is_none()
            && crate::ice_fallback::prefer_tcp(t.spec.ice_preference)
            && !init.candidate.to_lowercase().contains("tcp")
        {
            return;
        }
        let raw = init.candidate.trim();
        if raw.is_empty() {
            // End of candidates: nothing to do (str0m never ends trickle).
            return;
        }
        let raw = raw.strip_prefix("a=").unwrap_or(raw);
        let line = if raw.starts_with("candidate:") {
            raw.to_string()
        } else {
            format!("candidate:{raw}")
        };
        if line == "candidate:" {
            return;
        }
        let c = match Candidate::from_trickle_string(&line) {
            Ok(Some(c)) => c,
            Ok(None) => return,
            Err(e) => {
                tracing::debug!(transport = %tid, error = %e, "unparseable remote candidate");
                if !t.spec.one_shot {
                    if t.remote_description_applied {
                        self.fail_sdp_negotiation(tid);
                    } else {
                        // Go queues raw trickle until SetRemoteDescription.
                        t.queued_candidate_error = true;
                    }
                }
                return;
            }
        };
        // Pion reads the inline ufrag only, never ICECandidateInit.usernameFragment.
        if t.remote_description_applied {
            t.apply_trickle(c);
            self.mark_dirty(tid);
        } else {
            t.queued_remote_candidates.push(c);
        }
    }

    // ------------------------------------------------------------------
    // published media binding
    // ------------------------------------------------------------------

    /// Fallback for str0m's MediaAdded (offers are scanned when accepted).
    pub(crate) fn on_media_added(&mut self, tid: TransportId, mid: Mid) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if !t.receives_media() || t.remote_mids.contains(&mid) {
            return;
        }
        let Some(m) = t.rtc.media(mid) else { return };
        if !m.direction().is_receiving() || m.disabled() {
            return;
        }
        let info = RemoteInfo {
            opus_fec: Default::default(),
            preferred_mime: None,
            primary_ssrcs: None,
            msid_track_id: m.track_id().to_string(),
            layer_rids: rids_of(m.rids_rx()),
            rids: rids_of(m.rids_rx()),
        };
        let ev = RemoteMedia {
            // Event::MediaAdded carries no raw SDP SSRC eligibility proof.
            registration: rtc_core::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: t.spec.participant.clone(),
            transport: tid,
            mid: mid.to_string(),
            kind: codecs::track_kind(m.kind()),
            msid_track_id: info.msid_track_id.clone(),
            rids: info.layer_rids.clone(),
            mime_type: mime_of_media(&t.rtc, m).to_string(),
        };
        t.remote_mids.insert(mid);
        t.remote_info.insert(mid, info);
        self.events.push(MediaEvent::RemoteMediaAdded(ev));
    }

    pub(crate) fn report_remote_stopped(&mut self, tid: TransportId, mid: Mid) {
        // An inactive section can resume later without a new str0m MediaAdded
        // event. Let the next receiving offer discover it again.
        if let Some(t) = self.transports.get_mut(&tid) {
            if t.remote_mids.remove(&mid) {
                // RemoteMediaAdded may be parked in the room before a SID exists.
                self.events.push(MediaEvent::RemoteSectionInactive {
                    participant: t.spec.participant.clone(),
                    transport: tid,
                    mid: mid.to_string(),
                });
            }
            t.remote_info.remove(&mid);
            t.publication_rtp.remove(&mid);
        }
        let Some(&ui) = self.up_by_mid.get(&(tid, mid)) else {
            return;
        };
        let Some(u) = self.ups.get_mut(ui) else {
            return;
        };
        if u.stopped_reported {
            return;
        }
        u.stopped_reported = true;
        let publisher = u.publisher.clone();
        let sid = u.sid.clone();
        if self.codec_receivers.get(&sid).is_some_and(|group| {
            group.receivers.iter().any(|r| {
                self.ups
                    .get(r.up)
                    .is_some_and(|receiver| !receiver.stopped_reported)
            })
        }) {
            return;
        }
        self.events.push(MediaEvent::RemoteMediaStopped {
            transport: tid,
            participant: publisher,
            track_sid: sid,
        });
    }

    fn refresh_audio_receiver(&mut self, ui: usize, fec: sdp_munge::OpusFec, now: Instant) {
        let Some(up) = self.ups.get_mut(ui).filter(|up| up.kind == TrackKind::Audio) else {
            return;
        };
        // Go always treats inbound RED as protected. Outbound RED uses
        // the associated upstream Opus parameters, even for pass-through.
        up.sender_opus_fec = fec.sender;
        up.scorer.set_codec(&up.mime, up.mime.eq_ignore_ascii_case("audio/red") || fec.ingress);
        // Existing senders keep their own score and negotiated codec. Reapply
        // the new source's RED policy and FEC weight without a subscriber offer.
        for di in up.subscribers.clone() {
            self.configure_red(di, now);
        }
    }

    fn restart_receiver_subscribers(&mut self, ui: usize, codec_changed: bool) {
        let Some(u) = self.ups.get(ui) else { return };
        for di in &u.subscribers {
            if let Some(down) = self.downs.get_mut(*di) {
                down.restart_receiver();
                if codec_changed {
                    down.sender_pt = None;
                }
                down.av1 = Default::default();
                down.av1_packet_selector.restart();
                down.av1_packet_sequences = Default::default();
                down.dd_fallback = Default::default();
                crate::receiver_traffic::flush_receiver_history(&mut self.transports, down);
            }
        }
    }

    pub(crate) fn bind_track(
        &mut self,
        tid: TransportId,
        mid_str: &str,
        track_sid: TrackSid,
        now: Instant,
    ) {
        let mid = Mid::from(mid_str);
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let Some(m) = t.rtc.media(mid) else {
            tracing::warn!(transport = %tid, mid = mid_str, "BindTrack for unknown mid");
            return;
        };
        let kind = codecs::track_kind(m.kind());
        // Go reads the published identity as `rtpReceiver.GetParameters().Codecs[0]`
        // (`participant.go:2405-2415`, `fromSdp = true` for every audio track). The receiver order is
        // the payload order the publisher offered, except where LiveKit promoted the chain type onto
        // it using the pending track, including a synthesized WHIP track.
        let opus_fec = t.remote_info.get(&mid).map(|i| i.opus_fec).unwrap_or_default();
        let mime = match t.audio_receiver_codec(mid) {
            Some(identity) => identity,
            None => mime_of_media(&t.rtc, m),
        }
        .to_string();
        let rids = t
            .remote_info
            .get(&mid)
            .map(|i| i.layer_rids.clone())
            .unwrap_or_default();
        let participant = t.spec.participant.clone();
        let spec = match t.expected.iter().position(|e| e.sid == track_sid) {
            Some(p) => t.expected.remove(p),
            None => self
                .published
                .get(&track_sid)
                .cloned()
                .unwrap_or_else(|| minimal_spec(&track_sid, kind)),
        };
        // Packet-driven video publication follows the observed payload. SDP
        // registration uses the same transceiver preference as the answer.
        let mime = if kind == TrackKind::Video {
            let selected = t.publication_rtp.get(&mid)
                .map(|proof| proof.mime.as_str())
                .or_else(|| t.remote_info.get(&mid)?.preferred_mime)
                .unwrap_or(&mime);
            spec.codecs.iter()
                .find(|codec| codec.mime_type.eq_ignore_ascii_case(selected))
                .map_or_else(|| selected.to_owned(), |codec| codec.mime_type.clone())
        } else {
            mime
        };

        if let Some(&old) = self.up_by_mid.get(&(tid, mid)) {
            // Another track was bound on this mid before; its mapping is replaced below.
            if self.ups.get(old).is_some_and(|u| u.sid != track_sid) {
                tracing::warn!(transport = %tid, mid = mid_str, "rebinding mid to a different track");
            }
        }
        if spec.codecs.len() > 1 && codecs::receiver_priority(&spec.codecs, &mime).is_none() {
            tracing::warn!(track=%track_sid, %mime, "receiver codec absent from published codec set");
            return;
        }
        // Separate actual receivers per codec; rebinding one codec preserves
        // every other codec's MID/SSRC and its own subscriber list.
        let existing = self
            .codec_receivers
            .get(&track_sid)
            .and_then(|group| group.find(&mime))
            .or_else(|| {
                self.up_by_sid.get(&track_sid).copied().filter(|ui| {
                    self.ups.get(*ui).is_some_and(|up| {
                        up.mime.eq_ignore_ascii_case(&mime) || spec.codecs.len() < 2
                    })
                })
            });
        let ui = match existing {
            Some(ui) => {
                let u = self.ups.get(ui).expect("indexed up track");
                let old_key = (u.transport, u.mid);
                if old_key != (tid, mid) {
                    // Drain before reusing the slot. Late source snapshots must
                    // not restart the replacement or invalidate its codec.
                    self.retire_receiver_traffic(ui, now);
                }
                let u = self.ups.get_mut(ui).expect("indexed up track");
                let codec_changed = !u.mime.eq_ignore_ascii_case(&mime);
                let receiver_changed = old_key != (tid, mid) || codec_changed;
                let previous_score = u.scorer.score();
                u.rebind_source(tid, mid, rids, &mime, spec, now);
                if receiver_changed {
                    if self.up_by_sid.get(&track_sid) == Some(&ui) {
                        u.emit_microphone_change(&mut self.events, now);
                        if previous_score != u.scorer.score() {
                            self.events.push(u.publisher_quality_event());
                        }
                    }
                    self.restart_receiver_subscribers(ui, codec_changed);
                }
                if old_key != (tid, mid) && self.up_by_mid.get(&old_key) == Some(&ui) {
                    self.up_by_mid.remove(&old_key);
                    // Go MediaTrack.rttFromXR survives receiver replacement.
                    // Only the precedence flag follows the SID. The old
                    // receiver's loss history and measured RTT stay retired.
                    let had_xr = self.transports.get_mut(&old_key.0).is_some_and(|old| {
                        // A still-negotiated MID can be bound again. Require
                        // fresh RTP and count only traffic after this detach.
                        old.publication_rtp.remove(&old_key.1);
                        old.rtc.direct_api().restart_receive_traffic(old_key.1);
                        let measured = old.rtc.has_publisher_xr(old_key.1);
                        old.rtc.clear_publisher_rtt(old_key.1);
                        measured
                    });
                    if had_xr && let Some(current) = self.transports.get_mut(&tid) {
                        current.rtc.inherit_publisher_xr(mid);
                    }
                }
                ui
            }
            None => {
                let mut up = UpTrack::new(
                    spec,
                    participant,
                    tid,
                    mid,
                    kind,
                    mime.clone(),
                    rids,
                    &self.audio_params,
                    self.cfg.video.dynacast_pause_delay,
                    now,
                );
                up.configure_bitrate_reports(self.cfg.video.bitrate_report);
                up.configure_stream_trackers(self.cfg.video.stream_trackers);
                let ui = self.ups.insert(up);
                self.up_by_sid.entry(track_sid.clone()).or_insert(ui);
                ui
            }
        };
        self.codec_receivers
            .entry(track_sid.clone())
            .or_default()
            .bind(&mime, ui);
        self.up_by_mid.insert((tid, mid), ui);
        self.refresh_audio_receiver(ui, opus_fec, now);
        // A negotiated backup-only subscriber already holds codec demand.
        // Move it to the receiver on bind, before the first packet. Waiting
        // for RTP here can publish an OFF update that stops the backup sender
        // before it produces that packet. Regression and forwarding still
        // require actual authenticated media and the backup keyframe.
        self.select_codec_receivers(ui, now);
        // A first packet can arrive in the same native event drain before core
        // handles RemoteMediaAdded/BindTrack. Replay only its current CID proof.
        if let Some(t) = self.transports.get_mut(&tid)
            && let Some(proof) = t.publication_rtp.get_mut(&mid)
            && t.remote_info
                .get(&mid)
                .is_some_and(|info| info.msid_track_id == proof.cid)
        {
            let up = self.ups.get_mut(ui).expect("bound publication exists");
            // Reconstruct the complete snapshot before the single publish notification.
            let mut receiver_layers = up.publication_receiver_layers(&proof.mime, proof.receiver, proof.ssrc);
            for &layer in &proof.siblings {
                receiver_layers = up.publication_receiver_layers(&proof.mime, Some(layer), layer.1);
            }
            self.events.push(MediaEvent::PublicationRtpRegistered {
                participant: t.spec.participant.clone(),
                transport: tid,
                track_sid: up.sid.clone(),
                mime_type: proof.mime.clone(),
                payload_type: proof.payload_type,
                receiver_layers,
            });
        }
        self.poll_receiver_traffic(now);
        self.refresh_down_layers(ui, now);
        // Go builds the audio dynacast manager in NewMediaTrack, before any
        // receiver exists, and only for a track declaring more than one codec
        // (mediatrack.go:161-167). A subscription negotiated first must still
        // reach a manager, so the manager is created with the publication.
        self.ensure_audio_dynacast(ui);
    }

    // ------------------------------------------------------------------
    // down track placement on subscriber transports
    // ------------------------------------------------------------------

    // Equivalent to replacing a cached sender on the same subscriber PC.
    fn try_resume_sender(&mut self, tid: TransportId, di: usize, now: Instant) -> bool {
        let Some(t) = self.transports.get_mut(&tid) else { return false };
        let Some(d) = self.downs.get_mut(di) else { return false };
        let Some(mut sender) = t.cached_senders.remove(&d.spec.track_sid) else { return false };
        let mid = sender.mid;
        if self.down_by_mid.contains_key(&(tid, mid)) || t.retired.contains(&mid)
            || t.pending_stops.contains(&mid)
        {
            return false;
        }
        if sender.kind != d.kind
            || !t.rtc.media(mid).is_some_and(|m| !m.disabled() && m.direction().is_sending())
            || !self.ups.get(d.up).is_some_and(|up| sender_can_bind(t, mid, up))
        {
            t.retire_fec_send(mid);
            match t.role() {
                PcRole::Subscriber => {
                    t.pending_stops.push(mid);
                    t.offered.retain(|m| *m != mid);
                }
                PcRole::Single => { t.retired.insert(mid); }
                PcRole::Publisher => {}
            }
            return false;
        }
        d.mid = Some(mid);
        d.negotiated = true;
        let reports = sender.reports.take();
        d.seed_sender(sender);
        if t.role() == PcRole::Single {
            t.assigned.push((mid, di));
        }
        self.down_by_mid.insert((tid, mid), di);
        self.configure_red(di, now);
        self.notify_audio_codec_negotiated(di);
        self.emit_bound(di, now);
        if let Some(reports) = reports
            && let Some(t) = self.transports.get_mut(&tid)
            && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
        {
            stream.seed_sender_resume_state(reports);
        }
        self.on_downtracks_bound(tid, &[di], now);
        true
    }

    /// Put a down track on its subscriber's sending transport (if one exists).
    pub(crate) fn attach_down(&mut self, di: usize, now: Instant) {
        let Some(d) = self.downs.get(di) else { return };
        let subscriber = d.spec.subscriber.clone();
        let Some(tid) = self.sending_transport(&subscriber) else {
            return;
        };
        if let Some(d) = self.downs.get_mut(di) {
            d.transport = Some(tid);
        }
        if self.try_resume_sender(tid, di, now) {
            return;
        }
        let disable_opus_nack = self.downs.get(di).is_some_and(|down| {
            !down.is_video()
                && self.ups.get(down.up).is_some_and(|up| {
                    // WrappedReceiver adds RED to plain Opus only when the track
                    // permits it, active RED encoding is enabled, and unencrypted.
                    // A RED publisher already exposes RED plus primary Opus.
                    red_enabled(&up.spec)
                        && (up.mime.eq_ignore_ascii_case("audio/red")
                            || up.spec.codecs.first().is_some_and(|codec| {
                                codec.mime_type.eq_ignore_ascii_case("audio/red")
                            })
                            || (!up.spec.encrypted && self.cfg.audio.active_red_encoding))
                })
        });
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if disable_opus_nack && t.spec.client_supports_red {
            // Go configureSenderAudio removes the Opus NACK default for
            // later senders. Existing plain transceivers keep their NACK.
            t.rtc.direct_api().disable_opus_nack();
        }
        match t.role() {
            PcRole::Subscriber => {
                t.pending_adds.push(di);
                self.negotiate(tid, false, now);
            }
            PcRole::Single => {
                t.pending_single.push_back(di);
                t.requirement_dirty = true;
                // Even with a free section the client must re-offer (§3.2).
                t.requirement_force = true;
            }
            PcRole::Publisher => {}
        }
    }

    pub(crate) fn sending_transport(&self, p: &ParticipantSid) -> Option<TransportId> {
        let list = self.participants.get(p)?;
        list.iter().copied().rfind(|tid| {
            self.transports
                .get(tid)
                .is_some_and(|t| t.sends_media() && !t.failed)
        })
    }

    /// Remove a down track from its transport (stop / retire the m-line).
    pub(crate) fn detach_down(&mut self, di: usize, now: Instant) {
        self.detach_sender(di, now, None);
    }

    pub(crate) fn detach_sender(
        &mut self,
        di: usize,
        now: Instant,
        cached: Option<crate::downtrack::CachedSender>,
    ) {
        let Some(d) = self.downs.get(di) else { return };
        let (tid, mid) = (d.transport, d.mid);
        let Some(tid) = tid else { return };
        if let Some(mid) = mid {
            self.down_by_mid.remove(&(tid, mid));
        }
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        t.pending_adds.retain(|x| *x != di);
        t.pending_single.retain(|x| *x != di);
        if let Some(sender) = cached {
            t.assigned.retain(|(_, index)| *index != di);
            t.suspend_fec_send(sender.mid);
            t.cached_senders.insert(d.spec.track_sid.clone(), sender);
            return;
        }
        // Retire before negotiation can replace the sender. Codec fallback
        // detaches the old MID without calling remove_down.
        if let Some(mid) = mid {
            t.retire_fec_send(mid);
        }
        match (t.role(), mid) {
            (PcRole::Subscriber, Some(mid)) => {
                t.pending_stops.push(mid);
                t.offered.retain(|m| *m != mid);
                self.negotiate(tid, false, now);
            }
            (PcRole::Single, Some(mid)) => {
                t.assigned.retain(|(m, _)| *m != mid);
                t.retired.insert(mid);
                t.requirement_dirty = true;
                t.requirement_force = true;
            }
            (PcRole::Single, None) => {
                t.requirement_dirty = true;
            }
            _ => {}
        }
    }

    /// Single PC: ask the client for the missing sections (signaling.md §3.2).
    pub(crate) fn flush_requirements(&mut self) {
        let Self {
            transports,
            downs,
            events,
            ..
        } = self;
        for t in transports.values_mut() {
            if t.spec.one_shot || t.role() != PcRole::Single || !t.requirement_dirty {
                continue;
            }
            t.requirement_dirty = false;
            let (mut pa, mut pv) = (0u32, 0u32);
            for di in &t.pending_single {
                match downs.get(*di).map(|d| d.kind) {
                    Some(TrackKind::Video) => pv += 1,
                    Some(_) => pa += 1,
                    None => {}
                }
            }
            let (mut fa, mut fv) = (0u32, 0u32);
            for (m, k) in &t.send_sections {
                if t.used_mids.contains(m) || t.retired.contains(m) {
                    continue;
                }
                match k {
                    MediaKind::Video => fv += 1,
                    MediaKind::Audio => fa += 1,
                }
            }
            let need_a = pa.saturating_sub(fa);
            let need_v = pv.saturating_sub(fv);
            let da = need_a.saturating_sub(t.requested.0);
            let dv = need_v.saturating_sub(t.requested.1);
            if da > 0 || dv > 0 || t.requirement_force {
                t.requested.0 += da;
                t.requested.1 += dv;
                events.push(MediaEvent::MediaSectionsRequirement {
                    participant: t.spec.participant.clone(),
                    audios: da,
                    videos: dv,
                });
            }
            t.requirement_force = false;
        }
    }

    // ------------------------------------------------------------------
    // data channels
    // ------------------------------------------------------------------

    #[cfg(test)]
    pub(crate) fn on_channel_open(&mut self, tid: TransportId, id: ChannelId, label: String) {
        self.on_channel_open_at(tid, id, label, Instant::now());
    }
    pub(crate) fn on_channel_open_at(
        &mut self,
        tid: TransportId,
        id: ChannelId,
        label: String,
        now: Instant,
    ) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        // Go PCTransport.onDataChannel limits concurrent remote channels per
        // peer connection. Labels are peer-controlled and cannot identify origin.
        const MAX_REMOTE_DATA_CHANNELS: usize = 32;
        let remote = !t.local_channel_ids.contains(&id);
        if remote
            && !t.remote_channel_ids.contains(&id)
            && t.remote_channel_ids.len() >= MAX_REMOTE_DATA_CHANNELS
        {
            t.rtc.direct_api().close_data_channel(id);
            if !t.negotiation_failed {
                t.negotiation_failed = true;
                self.events.push(MediaEvent::NegotiationFailed {
                    participant: t.spec.participant.clone(),
                    recovery_epoch: t.recovery_epoch,
                });
            }
            self.mark_dirty(tid);
            return;
        }
        if label == LABEL_DATA_TRACK && !t.spec.enable_data_tracks {
            t.rtc.direct_api().close_data_channel(id);
            self.mark_dirty(tid);
            return;
        }
        if remote {
            t.remote_channel_ids.insert(id);
        }
        let kind = match label.as_str() {
            LABEL_RELIABLE => Some(DataKind::Reliable),
            LABEL_LOSSY => Some(DataKind::Lossy),
            _ => None,
        };
        // Go's onDataChannel closes the previous writer when a new ordinary
        // or data-track channel opens. Keep retirement tied to the old ID.
        let mut replaced_writer = false;
        if kind.is_some() || label == LABEL_DATA_TRACK {
            let replaced: Vec<_> = t
                .channels
                .iter()
                .filter(|c| c.label == label && c.id != id)
                .map(|c| c.id)
                .collect();
            replaced_writer = !replaced.is_empty();
            for old in replaced {
                t.rtc.direct_api().close_data_channel(old);
                t.ordinary_data_writers.remove(&old);
            }
            t.channels.retain(|c| c.label != label);
        }
        if label == LABEL_DATA_TRACK {
            t.data_track_writer = Some((
                id,
                crate::data_track_writer::DataTrackWriter::new(
                    self.cfg.rtc.data_track_target_latency.as_nanos_i64(),
                    now,
                ),
            ));
        }
        t.channels.retain(|c| c.id != id);
        let raw = t.spec.one_shot && kind.is_none() && label != LABEL_DATA_TRACK;
        t.channels.push(ChannelEntry { id, label, kind });
        if let Some(kind) = kind.or_else(|| raw.then_some(DataKind::Reliable)) {
            t.ordinary_data_writers.insert(
                id,
                crate::ordinary_data_writer::Writer::new(
                    kind == DataKind::Reliable,
                    self.cfg.rtc.data_channel_slow_threshold,
                    self.cfg.rtc.data_channel_max_buffered_amount,
                    self.cfg
                        .rtc
                        .data_channel_lossy_target_latency
                        .as_nanos_i64(),
                    now,
                ),
            );
        }
        if let Some(kind) = kind {
            t.closed_data_kinds[crate::transport::Transport::data_kind_index(kind)] = false;
            t.opened_data_kinds[crate::transport::Transport::data_kind_index(kind)] = true;
        }
        if replaced_writer {
            self.mark_dirty(tid);
        }
        self.maybe_report_fully_established(tid);
    }

    pub(crate) fn maybe_report_fully_established(&mut self, tid: TransportId) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if !t.fully_established_reported && t.fully_established() {
            t.record_stage(crate::engine::ConnectionStage::FullyEstablished);
            t.fully_established_reported = true;
            self.events.push(MediaEvent::PrimaryTransportEstablished {
                participant: t.spec.participant.clone(),
                transport: tid,
            });
        }
    }

    pub(crate) fn on_channel_data(&mut self, tid: TransportId, d: ChannelData) {
        // Fixed transport.go reads a complete detached message into 65535 bytes;
        // io.ErrShortBuffer ends that reader and closes only this data channel.
        // This is independent of the peer's negotiated outbound message limit.
        if d.data.len() > 65535 {
            if let Some(t) = self.transports.get_mut(&tid) {
                t.rtc.direct_api().close_data_channel(d.id);
            }
            self.mark_dirty(tid);
            return;
        }
        let Some(t) = self.transports.get(&tid) else {
            return;
        };
        let Some((label, kind)) = t
            .channels
            .iter()
            .find(|c| c.id == d.id)
            .map(|c| (c.label.clone(), c.kind.unwrap_or(DataKind::Reliable)))
        else {
            return;
        };
        if label == LABEL_DATA_TRACK && !t.spec.enable_data_tracks {
            return;
        }
        self.events.push(MediaEvent::DataReceived {
            participant: t.spec.participant.clone(),
            kind,
            label,
            payload: d.data,
        });
    }

    /// Data tracks have their own unordered, zero-retransmit SCTP channel.
    /// They never fall back to the protobuf data-packet channels.
    #[cfg(test)]
    pub(crate) fn send_data_track(&mut self, to: &ParticipantSid, payload: &[u8]) {
        self.send_data_track_at(to, payload, Instant::now());
    }
    pub(crate) fn send_data_track_at(&mut self, to: &ParticipantSid, payload: &[u8], now: Instant) {
        let Some((tid, cid)) = self.data_track_channel(to) else {
            return;
        };
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let Some((writer_id, writer)) = &mut t.data_track_writer else {
            return;
        };
        if *writer_id != cid {
            return;
        }
        let Some(mut ch) = t.rtc.channel(cid) else {
            return;
        };
        match writer.admit(ch.buffered_amount()) {
            crate::data_track_writer::Admission::Write => {}
            crate::data_track_writer::Admission::HighBuffered => return,
            crate::data_track_writer::Admission::InvalidNegativeTarget => {
                tracing::warn!(participant=%to,"negative DataTrack target latency has no valid source writer");
                return;
            }
        }
        // Source default SCTP writes are nonblocking and have no native 128KiB
        // aggregate budget; build_rtc raises the session budget so the DataTrackWriter
        // admission above is the only queue gate.
        let result = ch.write(true, payload);
        match result {
            Ok(true) => {
                writer.record(payload.len(), ch.buffered_amount(), now);
                self.accepted_data_out.0 = self
                    .accepted_data_out
                    .0
                    .saturating_add(payload.len() as u64);
                self.accepted_data_out.1 = self.accepted_data_out.1.saturating_add(1);
            }
            Ok(false) => writer.record(0, ch.buffered_amount(), now),
            Err(error) => {
                writer.record(0, ch.buffered_amount(), now);
                tracing::debug!(participant=%to,%error,"data track write failed");
            }
        }
        self.mark_dirty(tid);
    }

    pub(crate) fn data_track_channel(
        &self,
        to: &ParticipantSid,
    ) -> Option<(TransportId, ChannelId)> {
        let list = self.participants.get(to)?;
        list.iter().find_map(|tid| {
            let t = self.transports.get(tid)?;
            if !t.usable() || !t.spec.primary || !t.spec.enable_data_tracks {
                return None;
            }
            let channel = t.channels.iter().find(|c| c.label == LABEL_DATA_TRACK)?;
            Some((*tid, channel.id))
        })
    }
}

fn publisher_codec_preference<'a>(
    spec: &'a PublishedTrackSpec,
    stream_id: &str,
    offers_opus_red: bool,
) -> Option<&'a str> {
    spec.codecs
        .iter()
        .find(|c| c.cid == stream_id || c.sdp_cid == stream_id)
        .filter(|c| !c.mime_type.is_empty())
        .or_else(|| spec.codecs.first())
        .map(|c| c.mime_type.as_str())
        .filter(|mime| !mime.is_empty())
        .or_else(|| (offers_opus_red && !spec.disable_red).then_some("audio/red"))
}

/// `IsRedEnabled(ti)` (utils.go:201-207): primary codec is `audio/red`, or RED not
/// disabled when no codec info is present.
fn red_enabled(spec: &PublishedTrackSpec) -> bool {
    match spec
        .codecs
        .first()
        .map(|c| c.mime_type.as_str())
        .filter(|m| !m.is_empty())
    {
        Some(m) => m.eq_ignore_ascii_case("audio/red"),
        None => !spec.disable_red,
    }
}

fn minimal_spec(sid: &TrackSid, kind: TrackKind) -> PublishedTrackSpec {
    PublishedTrackSpec {
        dimensions: (0, 0),
        backup_codec_policy: Default::default(),
        sid: sid.clone(),
        kind,
        source: TrackSource::Unknown,
        cid: String::new(),
        layers: Vec::new(),
        codecs: Vec::new(),
        stereo: false,
        disable_dtx: false,
        disable_red: false,
        encrypted: false,
        muted: false,
    }
}

impl MediaEngine {
    fn reject_remote_offer(&mut self, tid: TransportId, id: u32, message: String) {
        if let Some(t) = self.transports.get_mut(&tid).filter(|t| t.spec.one_shot) {
            t.one_shot_offer = None;
            t.one_shot_answer_waiting = None;
            t.defer_one_shot_answer = false;
            self.events.push(MediaEvent::RemoteDescriptionRejected {
                participant: t.spec.participant.clone(),
                id,
                message,
            });
        } else {
            self.fail_sdp_negotiation(tid);
        }
    }
    pub(crate) fn prepare_one_shot_offer(
        &mut self,
        tid: TransportId,
        sdp: String,
        id: u32,
        now: Instant,
    ) {
        let Some(t) = self
            .transports
            .get_mut(&tid)
            .filter(|t| t.spec.one_shot && t.role() == PcRole::Single)
        else {
            return;
        };
        t.defer_one_shot_answer = true;
        t.one_shot_offer = Some((id, sdp.clone()));
        self.handle_offer(tid, &sdp, id, now);
    }
    pub(crate) fn finalize_one_shot_answer(&mut self, tid: TransportId, id: u32, now: Instant) {
        let Some(t) = self.transports.get_mut(&tid).filter(|t| t.spec.one_shot) else {
            return;
        };
        let Some((pending_id, sdp)) = t.one_shot_offer.as_ref() else {
            return;
        };
        if *pending_id != id {
            return;
        }
        let sdp = sdp.clone();
        t.defer_one_shot_answer = false;
        // Re-apply the same actually accepted remote offer against the current real
        // DownTrack graph. Native accept_offer produces the final genuine answer.
        self.handle_offer(tid, &sdp, id, now);
        if let Some(t) = self.transports.get_mut(&tid) {
            t.one_shot_offer = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::model::TrackCodec;

    fn spec(sid: &str, kind: TrackKind, cid: &str) -> PublishedTrackSpec {
        let mut s = minimal_spec(&TrackSid::from(sid), kind);
        s.cid = cid.into();
        s
    }

    #[test]
    fn expected_track_matching_order() {
        let mut with_codec = spec("TR_c", TrackKind::Audio, "x");
        with_codec.codecs.push(TrackCodec {
            cid: "codec-cid".into(),
            sdp_cid: "sdp-cid".into(),
            ..Default::default()
        });
        let list = vec![
            spec("TR_a", TrackKind::Audio, "cid-a"),
            spec("TR_v", TrackKind::Video, "cid-v"),
            with_codec,
        ];
        assert_eq!(
            match_expected(&list, TrackKind::Audio, "cid-a", &[])
                .unwrap()
                .sid
                .as_str(),
            "TR_a"
        );
        assert_eq!(
            match_expected(&list, TrackKind::Audio, "sdp-cid", &[])
                .unwrap()
                .sid
                .as_str(),
            "TR_c"
        );
        // An identified section cannot inherit another track's Opus or video settings.
        for id in ["cid-a", "codec-cid", "sdp-cid"] {
            assert!(match_expected(&list, TrackKind::Video, id, &[]).is_none());
        }
        assert!(match_expected(&list, TrackKind::Audio, "cid-v", &[]).is_none());
        assert!(match_expected(&list, TrackKind::Audio, "cid-a", &[TrackSid::from("TR_a")]).is_none());
        // unknown msid → first pending of that kind
        assert_eq!(
            match_expected(&list, TrackKind::Audio, "zzz", &[])
                .unwrap()
                .sid
                .as_str(),
            "TR_a"
        );
        assert_eq!(
            match_expected(&list, TrackKind::Audio, "zzz", &[TrackSid::from("TR_a")])
                .unwrap()
                .sid
                .as_str(),
            "TR_c"
        );
        assert!(
            match_expected(&list, TrackKind::Video, "cid-a", &[TrackSid::from("TR_v")]).is_none()
        );
    }

    #[test]
    fn remote_sdp_limits_apply_per_section_and_across_candidate_lists() {
        let media = "m=audio 9 RTP/AVP 0\r\n";
        let attr = "a=sendrecv\r\n";
        let candidate = "a=candidate:1 1 udp 1 192.0.2.1 5000 typ host\r\n";
        for (line, limit) in [(media, 1028), (attr, 1024), (candidate, 256)] {
            assert!(remote_sdp_within_limits(&line.repeat(limit)));
            assert!(!remote_sdp_within_limits(&line.repeat(limit + 1)));
        }
        assert!(remote_sdp_within_limits(&format!(
            "{}{media}{attr}",
            attr.repeat(1024)
        )));
        assert!(!remote_sdp_within_limits(&format!(
            "{}{media}{candidate}",
            candidate.repeat(256)
        )));
        for n in [128, 129] {
            let sdp = format!("m=audio 9 RTP/AVP{}\r\n", " 0".repeat(n));
            assert_eq!(remote_sdp_within_limits(&sdp), n == 128);
        }
        assert!(!remote_sdp_within_limits(&"x".repeat(2 * 1024 * 1024 + 1)));
    }

    #[test]
    fn offer_sections_extracts_text_info() {
        let sdp = "v=0\r\nm=audio 9 X 111\r\na=mid:0\r\na=msid:s t-audio\r\nm=video 9 X 96\r\na=mid:1\r\na=simulcast:send q;h;f\r\nm=application 9 X webrtc-datachannel\r\na=mid:2\r\n";
        let s = offer_sections(sdp);
        assert_eq!(s.len(), 2);
        assert_eq!(s[0].mid_str, "0");
        assert_eq!(s[0].msid_track.as_deref(), Some("t-audio"));
        assert_eq!(s[1].rids, vec!["q".to_string(), "h".into(), "f".into()]);
    }

    #[test]
    fn plan_b_detection_follows_the_pion_track_predicate() {
        const DUP: [&str; 2] = ["a=ssrc:7 cname:c", "a=ssrc:7 msid:s t"];
        const TWO: [&str; 2] = ["a=ssrc:7 cname:c", "a=ssrc:8 cname:c"];
        fn offer(sess: &[&str], specs: &[(&str, &str, &[&str])]) -> String {
            let mut out = String::from("v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n");
            for a in sess {
                out.push_str(a);
                out.push_str("\r\n");
            }
            for (kind, mid, attrs) in specs {
                let head = format!("m={kind} 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:{mid}\r\n");
                out.push_str(&head);
                for a in *attrs {
                    out.push_str(a);
                    out.push_str("\r\n");
                }
            }
            out
        }
        /// One section: optional direction attribute, then extra attributes, then the SSRC pair.
        fn video(dir: &str, extra: &[&str], ssrcs: &[&str], sess: &[&str]) -> String {
            let mut attrs: Vec<&str> = Vec::new();
            if !dir.is_empty() {
                attrs.push(dir);
            }
            attrs.extend_from_slice(extra);
            attrs.extend_from_slice(ssrcs);
            offer(sess, &[("video", "0", &attrs)])
        }
        let mut table: Vec<(String, bool, &str)> = vec![
            (
                video("a=sendonly", &[], &DUP, &[]),
                false,
                "one SSRC named twice is one track",
            ),
            (
                video("a=sendonly", &[], &TWO, &[]),
                true,
                "a second distinct SSRC collides on mid 0",
            ),
            (
                video("", &[], &TWO, &[]),
                true,
                "no direction attribute defaults to sendrecv",
            ),
            (
                video("a=recvonly", &[], &TWO, &[]),
                false,
                "recvonly sections yield no track at all",
            ),
            (
                video("a=inactive", &[], &TWO, &[]),
                false,
                "inactive sections yield no track at all",
            ),
            (
                video("a=sendonly", &[], &TWO, &["a=recvonly"]),
                true,
                "the media direction wins over the session one",
            ),
            (
                video("", &[], &TWO, &["a=recvonly"]),
                false,
                "the session direction is the fallback",
            ),
            (
                video("a=sendonly", &["a=ssrc-group:FID 7 8"], &TWO, &[]),
                false,
                "a three-token FID group blacklists the repair flow",
            ),
            (
                video("a=sendonly", &["a=ssrc-group:FEC-FR 7 8"], &TWO, &[]),
                false,
                "a three-token FEC-FR group blacklists the repair flow",
            ),
            (
                offer(
                    &[],
                    &[(
                        "video",
                        "0",
                        &[&TWO[..], &["a=ssrc-group:FID 7 8"][..]].concat(),
                    )],
                ),
                false,
                "the blacklist also applies to attributes seen before the group line",
            ),
            (
                video(
                    "a=sendonly",
                    &["a=msid:s t", "a=rid:h send", "a=rid:q send"],
                    &TWO,
                    &[],
                ),
                false,
                "rid negotiation collapses the section to the simulcast track",
            ),
            (
                video("a=sendonly", &["a=rid:h send"], &TWO, &[]),
                true,
                "a rid without a msid does not collapse",
            ),
            (
                video(
                    "a=sendonly",
                    &[],
                    &["a=ssrc:7 cname:c", "a=ssrc:9999999999 cname:c"],
                    &[],
                ),
                false,
                "an SSRC over uint32 is a warning, not a track",
            ),
            (
                offer(
                    &[],
                    &[
                        ("video", "0", &[&["a=sendonly"][..], &DUP[..]].concat()),
                        (
                            "video",
                            "0",
                            &[&["a=sendonly"][..], &["a=ssrc:8 cname:c"]].concat(),
                        ),
                    ],
                ),
                true,
                "one track per section still collides when both sections carry mid 0",
            ),
            (
                offer(
                    &[],
                    &[
                        ("audio", "0", &[&["a=sendonly"][..], &DUP[..]].concat()),
                        ("video", "1", &[&["a=sendonly"][..], &DUP[..]].concat()),
                    ],
                ),
                false,
                "distinct mids never collide",
            ),
            (
                video("a=sendonly", &[], &TWO, &[]),
                true,
                "control for the two rows below",
            ),
            (
                offer(&[], &[("", "0", &[&["a=sendonly"][..], &TWO[..]].concat())]),
                false,
                "a section without a kind yields no track",
            ),
            (
                offer(
                    &[],
                    &[(
                        "application",
                        "0",
                        &[&["a=sendonly"][..], &TWO[..]].concat(),
                    )],
                ),
                false,
                "a data section is not a track source",
            ),
        ];
        table.extend(
            [
                "a=ssrc-group:FEC-FR 7",
                "a=ssrc-group:FEC-FR 7 notanumber",
                "a=ssrc-group:FEC-FR 9999999999 8",
                "a=ssrc-group:SIM 7 8",
                "a=ssrc-group:FID 7 8 9",
                "a=ssrc-group:FID 7",
            ]
            .iter()
            .map(|g| (video("a=sendonly", &[*g], &TWO, &[]), true, *g)),
        );
        // A mid-less section is skipped by trackDetailsFromSDP, so it cannot collide either.
        table.push((
            offer(
                &[],
                &[("video", "", &[&["a=sendonly"][..], &TWO[..]].concat())],
            ),
            false,
            "a section without a mid yields no track",
        ));
        for (sdp, want, why) in table {
            assert_eq!(description_is_plan_b(&sdp), want, "{why}: {sdp}");
        }
    }
}

#[cfg(test)]
mod publication_sdp_registration_tests {
    use super::*;
    #[test]
    fn source_receiver_callback_requires_nonzero_ssrc_and_no_send_rid() {
        let audio = "m=audio 9 X 111\r\na=mid:0\r\na=ssrc:7 cname:x\r\n";
        assert!(sdp_registration_eligible(audio));
        let video = "m=video 9 X 96\r\na=mid:0\r\na=ssrc:7 cname:x\r\na=ssrc:8 cname:repair\r\n";
        assert!(sdp_registration_eligible(video));
        assert!(!sdp_registration_eligible("m=video 9 X 96\r\na=mid:0\r\n"));
        assert!(!sdp_registration_eligible(
            &video.replace("a=ssrc:7", "a=ssrc:0")
        ));
        assert!(!sdp_registration_eligible(&format!(
            "{video}a=msid:s t\r\na=rid:f send\r\n"
        )));
        assert!(!sdp_registration_eligible(&format!(
            "{video}a=msid:s t\r\na=rid:f recv\r\n"
        )));
        assert!(sdp_registration_eligible(&format!(
            "{video}a=simulcast:send q;h;f\r\n"
        )));
        assert!(sdp_registration_eligible(
            "m=video 9 X 96\r\na=ssrc:8 cname:repair\r\na=ssrc:7 cname:main\r\na=ssrc-group:FID 7 8\r\n"
        ));
    }
}

#[cfg(test)]
mod actual_receiver_source_oracle {
    use super::*;
    #[test]
    #[ignore = "actual pinned Pion private receiver eligibility oracle, normalized TSV"]
    fn fixed_pion_receiver_callback_vectors() {
        let cases: &[(&str, &str)] = &[
            (
                "audio-primary",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=sendonly\r\na=rtpmap:111 opus/48000/2\r\na=msid:s t\r\na=ssrc:7 cname:x\r\n",
            ),
            (
                "video-primary",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:7 cname:x\r\n",
            ),
            (
                "video-zero",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:0 cname:x\r\n",
            ),
            (
                "video-absent",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\n",
            ),
            (
                "rid-send",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:7 cname:x\r\na=rid:f send\r\n",
            ),
            (
                "rid-recv-source-guard",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:7 cname:x\r\na=rid:f recv\r\n",
            ),
            (
                "rid-without-msid",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=ssrc:7 cname:x\r\na=rid:f send\r\n",
            ),
            (
                "simulcast-without-rid",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:7 cname:x\r\na=simulcast:send q;h;f\r\n",
            ),
            (
                "repair-before-fid",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:8 cname:r\r\na=ssrc:7 cname:x\r\na=ssrc-group:FID 7 8\r\n",
            ),
            (
                "repair-before-fec",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc:8 cname:r\r\na=ssrc:7 cname:x\r\na=ssrc-group:FEC-FR 7 8\r\n",
            ),
            (
                "only-repair-declared",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=msid:s t\r\na=ssrc-group:FID 7 8\r\na=ssrc:8 cname:r\r\n",
            ),
            (
                "legacy-ssrc-msid-rid",
                "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\na=ssrc:7 msid:s t\r\na=rid:f send\r\n",
            ),
        ];
        let output = std::fs::read_to_string(
            std::env::var("RECONNECT_RECEIVER_GO_RESULTS")
                .expect("actual Pion receiver TSV output"),
        )
        .unwrap();
        let rows: Vec<_> = output
            .lines()
            .map(|line| line.split('\t').collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), cases.len());
        assert_eq!(rows.len(), 12);
        for ((name, sdp), row) in cases.iter().zip(rows) {
            assert_eq!(row.len(), 3);
            assert_eq!(row[0], *name);
            let section = sdp_munge::split_sections(sdp).1[0];
            assert_eq!(
                sdp_registration_eligible(section),
                row[1].parse::<bool>().unwrap(),
                "{name}"
            );
            let _: usize = row[2].parse().unwrap();
        }
    }
}
