//! u22q：不遵守 SDP 答案 codec 顺序的客户端（Linux/Android 上的 Firefox，
//! `clientinfo.go:110-112`）在发布端答案里只被保留声明的 codec、它精确 `apt=` 绑定的 RTX 与
//! flexfec-03（v1.14.1 `transport.go:3648-3666`；v1.13.10 无此分支）。
//!
//! 真参照端是 Go v1.14.1 在同一批 offer 上写出的答案，证据批次
//! `s5-u22q-codec-order-answer-20261227T083347Z-44035`（leg C `m=[126 127 116]`、
//! `m=[120 124 116]`，以及 comply=true 的 `m=[126 120 124 127 116]`）。本模块只走真实
//! offer/answer 路径，断言引擎实际写出的答案文本；纯文本单元在 `sdp_munge::codec_order_answer_tests`。

use super::*;
use crate::sdp_munge::{section_kind, split_sections};
use rtc_core::media_api::{MediaCommand, PublishedTrackSpec};
use rtc_core::model::{TrackCodec, TrackKind, TrackSource};

const DECLARED: &str = "video/h264";

/// A publisher PC that answers with both declared H264 legs and an undeclared VP8 leg, plus their RTX.
fn publisher(now: Instant, trims: bool) -> (MediaEngine, TransportId) {
    let mut engine = engine(now);
    for mime in [DECLARED, "video/vp8", "video/rtx"] {
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: mime.into(),
            fmtp_line: String::new(),
        });
    }
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Publisher);
    spec.trims_publisher_answer_codecs = trims;
    engine.create_transport(spec, IceCredentials::random(), vec![], now);
    let sid = TrackSid::from("TR_codec_order");
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                sid,
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "codec-order".into(),
                layers: vec![],
                codecs: vec![TrackCodec {
                    mime_type: DECLARED.into(),
                    cid: "codec-order".into(),
                    ..Default::default()
                }],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
                backup_codec_policy: Default::default(),
            },
        },
        now,
    );
    (engine, tid)
}

/// The video section of the client's real offer and of the answer the engine writes for it.
fn answered_video_sections(trims: bool, now: Instant) -> (String, String) {
    video_with_msid(trims, now, true)
}

#[test]
fn missing_media_msid_keeps_video_alternatives_even_for_trimming_clients() {
    let (offered, answer) = video_with_msid(true, Instant::now(), false);
    assert!(!offered.contains("a=msid:"));
    assert!(!named(&answer, "h264").is_empty());
    assert!(!named(&answer, "vp8").is_empty());
}

fn video_with_msid(trims: bool, now: Instant, msid: bool) -> (String, String) {
    let (mut engine, tid) = publisher(now, trims);
    let mut client = client(now);
    let mut change = client.sdp_api();
    change.add_media(
        MediaKind::Video,
        Direction::SendOnly,
        None,
        Some("codec-order".into()),
        None,
    );
    let (offered, _) = change.apply().expect("the client builds an offer");
    let mut offered = offered.to_sdp_string();
    if !msid {
        offered = offered.split_inclusive('\n')
            .filter(|line| !line.starts_with("a=msid:"))
            .collect();
    }
    engine.on_remote_description(tid, SdpType::Offer, offered.clone(), 1, now);
    let mut events = vec![];
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp.clone()),
            _ => None,
        })
        .expect("the publisher leg is answered");
    let video = |sdp: &str| {
        split_sections(sdp)
            .1
            .into_iter()
            .find(|s| section_kind(s) == Some("video"))
            .expect("one video section is written")
            .to_string()
    };
    (video(&offered), video(&answer))
}

/// `pt -> a=rtpmap` encoding name of one section, in line order.
fn rtpmaps(section: &str) -> Vec<(String, String)> {
    section
        .split_inclusive('\n')
        .filter_map(|line| {
            let (pt, value) = line
                .trim_end_matches(['\r', '\n'])
                .strip_prefix("a=rtpmap:")?
                .split_once(' ')?;
            Some((pt.to_string(), value.split('/').next()?.to_string()))
        })
        .collect()
}

/// The `a=rtpmap` encoding name of one payload type of a section.
fn codec_of(section: &str, pt: &str) -> Option<String> {
    rtpmaps(section)
        .into_iter()
        .find(|(line_pt, _)| line_pt == pt)
        .map(|(_, name)| name)
}

fn named(section: &str, name: &str) -> Vec<String> {
    rtpmaps(section)
        .into_iter()
        .filter(|(_, n)| n.eq_ignore_ascii_case(name))
        .map(|(pt, _)| pt)
        .collect()
}

fn formats(section: &str) -> Vec<String> {
    section
        .split(['\r', '\n'])
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .skip(3)
        .map(str::to_string)
        .collect()
}

fn fmtp_of(section: &str, pt: &str) -> Option<String> {
    section.split_inclusive('\n').find_map(|line| {
        let (line_pt, value) = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix("a=fmtp:")?
            .split_once(' ')?;
        (line_pt == pt).then(|| value.to_string())
    })
}

/// Payload types of a section whose `a=fmtp` is exactly `apt=<media>`.
fn repairs(section: &str, media: &str) -> Vec<String> {
    let bound = format!("apt={media}");
    named(section, "rtx")
        .into_iter()
        .filter(|pt| fmtp_of(section, pt).as_deref() == Some(bound.as_str()))
        .collect()
}

/// `C|comply=false|trim=true`: the answer keeps the declared codecs, the repair legs bound to them and
/// flexfec-03, so the client cannot fall back to the VP8 leg it offered first.
#[test]
fn a_build_that_ignores_the_answer_order_answers_the_declared_codec_only() {
    let now = Instant::now();
    let (offered, section) = answered_video_sections(true, now);
    let maps = rtpmaps(&section);
    let fmts = formats(&section);
    let declared = named(&section, "h264");
    let other_media: Vec<&String> = maps
        .iter()
        .filter(|(_, name)| {
            !name.eq_ignore_ascii_case("h264")
                && !name.eq_ignore_ascii_case("rtx")
                && !name.eq_ignore_ascii_case("flexfec-03")
        })
        .map(|(pt, _)| pt)
        .collect();
    assert!(
        !declared.is_empty(),
        "the declared codec must survive: {maps:?}"
    );
    assert_eq!(
        other_media,
        Vec::<&String>::new(),
        "a non-complying build leaves an undeclared media codec in the answer: {maps:?}"
    );
    assert_eq!(
        fmts.first().expect("formats"),
        &declared[0],
        "the declared payload type leads the answer: {section}"
    );
    // Every retained RTX is bound by exactly `apt=<declared>` — the whole reference gate — and each
    // declared leg keeps its own repair stream instead of sharing one.
    let kept_rtx = named(&section, "rtx");
    assert!(!kept_rtx.is_empty(), "the repair legs were trimmed too");
    for pt in &kept_rtx {
        let binding = fmtp_of(&section, pt).unwrap_or_default();
        assert!(
            declared.iter().any(|d| binding == format!("apt={d}")),
            "rtx {pt} binds {binding}, not a declared codec: {maps:?}"
        );
    }
    for d in &declared {
        assert!(
            !repairs(&section, d).is_empty(),
            "declared codec {d} lost its repair stream: {maps:?}"
        );
    }
    // The witness that the trim is not simply the offer's own shape: the offer carries VP8 with a repair
    // stream of its own, and both are gone from the answer.
    let vp8 = named(&offered, "vp8")
        .into_iter()
        .next()
        .expect("the client offers an undeclared VP8 leg");
    let vp8_rtx = repairs(&offered, &vp8)
        .into_iter()
        .next()
        .expect("the offered VP8 leg has a repair stream");
    assert!(
        fmts.iter().all(|pt| pt != &vp8),
        "the undeclared codec survived the trim: {fmts:?}"
    );
    assert!(
        kept_rtx.iter().all(|pt| pt != &vp8_rtx),
        "the repair stream of a trimmed codec survived: {kept_rtx:?}"
    );
}

/// `C|comply=true|trim=true|prefer="video/H264"` => `m=[126 120 124 127 116]`: the same declared codec
/// leads, yet nothing is removed and a repair stream keeps the offerer's slot instead of being grouped
/// behind its own primary.
#[test]
fn a_complying_build_keeps_the_whole_list_and_the_offerer_s_repair_slots() {
    let now = Instant::now();
    let (offered, section) = answered_video_sections(false, now);
    let maps = rtpmaps(&section);
    let fmts = formats(&section);
    let h264 = named(&section, "h264")
        .into_iter()
        .next()
        .expect("h264 is enabled");
    let vp8 = named(&section, "vp8")
        .into_iter()
        .next()
        .expect("the complying answer keeps the undeclared codec");
    assert_eq!(fmts.first().expect("non-empty"), &h264);
    assert!(fmts.contains(&vp8), "{fmts:?} lost {vp8}");
    let vp8_rtx = repairs(&section, &vp8)
        .into_iter()
        .next()
        .expect("the VP8 repair leg is answered");
    let h264_rtx = repairs(&section, &h264)
        .into_iter()
        .next()
        .expect("the declared codec's repair leg is answered");
    let index = |pt: &String| fmts.iter().position(|f| f == pt).unwrap_or(usize::MAX);
    assert!(
        index(&vp8) < index(&h264_rtx),
        "a repair stream must stay in the offerer's slot, not follow its primary: {fmts:?}"
    );
    assert!(index(&vp8_rtx) < index(&h264_rtx), "{fmts:?}");
    // Only the trim removes legs, so the offered VP8 payload types survive a complying answer, and every
    // format the answer lists is described by it.
    let offered_vp8 = named(&offered, "vp8")
        .into_iter()
        .next()
        .expect("the client offers an undeclared VP8 leg");
    assert_eq!(offered_vp8, vp8, "the answer re-numbered the offered codec");
    for pt in repairs(&offered, &offered_vp8) {
        assert!(fmts.contains(&pt), "{fmts:?} dropped {pt}");
    }
    for pt in &fmts {
        assert!(
            codec_of(&section, pt).is_some(),
            "the answer lists {pt} without describing it: {maps:?}"
        );
    }
}

#[test]
fn late_backup_mid_uses_the_published_tracks_sdp_cid_before_unrelated_pending_video() {
    backup_offer(true);
}

#[test]
fn late_backup_mid_learns_a_browser_generated_sdp_cid() {
    backup_offer(false);
}

fn backup_offer(known: bool) {
    let now = Instant::now();
    let (mut engine, tid) = publisher(now, true);
    let mut peer = client(now);
    let mut spec = engine.transports[&tid].expected[0].clone();
    let mut primary = None;
    offer(&mut engine, &mut peer, tid, now, |change| {
        primary = Some(change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("codec-order".into()),
            None,
        ));
    });
    engine.bind_track(tid, &primary.unwrap().to_string(), spec.sid.clone(), now);
    let mut pending = spec.clone();
    pending.sid = TrackSid::from("TR_other");
    pending.cid = "other".into();
    pending.codecs[0].cid = "other".into();
    if known {
        engine.handle_command(MediaCommand::ExpectTrack { transport: tid, track: pending }, now);
    } else {
        spec.codecs[0].sdp_cid = "primary-sdp".into();
    }
    spec.codecs.push(TrackCodec {
        cid: "backup".into(),
        sdp_cid: if known { "backup-sdp".into() } else { String::new() },
        mime_type: "video/vp8".into(),
        ..Default::default()
    });
    let sid = spec.sid.clone();
    engine.update_published(spec, now);
    let events = offer(&mut engine, &mut peer, tid, now, |change| {
        change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("backup-sdp".into()),
            None,
        );
    });
    assert_eq!(engine.published[&sid].codecs[1].sdp_cid, "backup-sdp");
    let alias = events.iter().position(|e| matches!(
        e, MediaEvent::PublisherCodecAlias { track_sid, cid, sdp_cid, .. }
        if *track_sid == sid && cid == "backup" && sdp_cid == "backup-sdp"
    ));
    let added = events.iter().position(|e| matches!(
        e, MediaEvent::RemoteMediaAdded(m) if m.msid_track_id == "backup-sdp"
    )).unwrap();
    if known {
        assert!(alias.is_none());
    } else {
        assert!(alias.unwrap() < added);
    }
    let answer = events.iter().find_map(|event| match event {
        MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. } => Some(sdp),
        _ => None,
    }).unwrap();
    let videos: Vec<_> = split_sections(answer).1.into_iter()
        .filter(|s| section_kind(s) == Some("video"))
        .collect();
    assert_eq!(videos.len(), 2);
    assert!(!named(videos[0], "h264").is_empty());
    assert!(!named(videos[1], "vp8").is_empty());
    assert!(named(videos[1], "h264").is_empty());
}

#[test]
fn initial_backup_before_renamed_primary_reports_alias_before_either_receiver() {
    let now = Instant::now();
    let (mut engine, tid) = publisher(now, true);
    let mut spec = engine.transports[&tid].expected[0].clone();
    spec.codecs.push(TrackCodec {
        cid: "backup".into(),
        mime_type: "video/vp8".into(),
        ..Default::default()
    });
    engine.update_published(spec, now);
    let mut peer = client(now);
    let events = offer(&mut engine, &mut peer, tid, now, |change| {
        for cid in ["backup", "browser-primary"] {
            change.add_media(
                MediaKind::Video,
                Direction::SendOnly,
                None,
                Some(cid.into()),
                None,
            );
        }
    });
    let aliases: Vec<_> = events.iter().enumerate().filter_map(|(i, event)| match event {
        MediaEvent::PublisherCodecAlias { cid, sdp_cid, .. } => Some((i, cid, sdp_cid)),
        _ => None,
    }).collect();
    assert_eq!(aliases.len(), 1);
    assert_eq!(aliases[0].1, "codec-order");
    assert_eq!(aliases[0].2, "browser-primary");
    let first = events.iter().position(|e| matches!(e, MediaEvent::RemoteMediaAdded(_))).unwrap();
    assert!(aliases[0].0 < first);
}
