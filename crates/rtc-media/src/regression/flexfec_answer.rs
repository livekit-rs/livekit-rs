//! FlexFEC-03 上游协商走真实 offer/answer 路径（SPEC-0079 U1d 阶段一）。
//!
//! 真参照端是 Go v1.14.1（源提交 `8a74bad9`）在同一批 WHIP offer 上的实测答案，证据批次
//! `s1-flexfec-20261222T111500Z`：答案复用 offered payload type（Chrome 的 53，不是注册表的
//! 115）、逐字回显该 PT 的 `a=fmtp:` 与 `a=rtcp-fb:`、`repair-window` 值冲突即整体不协商
//! （pion `paramsEqual`）、以及一次性信令下 `upstream_enabled` 与 `downstream_enabled` 任一都
//! 放行协商（`pkg/rtc/transport.go:364-372` 的 `IsSendSide` 并集），普通双 PC 发布端只认
//! upstream。这些向量断言引擎实际写出的答案文本，直接调用 `sdp_munge::negotiate_flexfec`
//! 的单元测试挡不住门算错或门根本没接上。

use super::*;
use crate::sdp_munge::{section_mid, split_sections};

const FEC_PT: &str = "53";
const ULPFEC_PT: &str = "112";
const MEDIA_SSRC: &str = "3056252050";
const FEC_SSRC: &str = "1229968511";

/// A publisher PC with one flexfec leg configured, mirroring the shape
/// `rtc_core::config::FlexFec` is projected from.
fn publisher(
    now: Instant,
    one_shot: bool,
    flexfec: FlexFec,
) -> (MediaEngine, TransportId) {
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    engine.cfg.rtc.flexfec = flexfec;
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Publisher);
    spec.one_shot = one_shot;
    engine.create_transport(spec, IceCredentials::random(), vec![], now);
    (engine, tid)
}

/// A real str0m publisher offer whose video section additionally declares flexfec-03.
/// Everything else (ICE, DTLS, the real VP8 payload types) is str0m's own text, so the
/// answer under test is produced by the production negotiation path.
struct FecOffer {
    text: String,
    mid: String,
}

fn fec_offer(
    client: &mut Rtc,
    pt: &str,
    encoding: &str,
    fmtp: Option<&str>,
    fb: Option<&str>,
    group: bool,
) -> FecOffer {
    let mut change = client.sdp_api();
    let mid = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, _) = change.apply().unwrap();
    let want = mid.to_string();
    let text = crate::sdp_munge::map_sections(&offer.to_sdp_string(), |m, sec| {
        (m == Some(want.as_str())).then(|| {
            let head = sec.find("\r\n").expect("m-line is CRLF terminated");
            let mut out = String::with_capacity(sec.len() + 160);
            out.push_str(&sec[..head]);
            out.push(' ');
            out.push_str(pt);
            out.push_str(&sec[head..]);
            out.push_str(&format!("a=rtpmap:{pt} {encoding}\r\n"));
            if let Some(fmtp) = fmtp {
                out.push_str(&format!("a=fmtp:{pt} {fmtp}\r\n"));
            }
            if let Some(fb) = fb {
                out.push_str(&format!("a=rtcp-fb:{pt} {fb}\r\n"));
            }
            if group {
                out.push_str(&format!(
                    "a=ssrc-group:FEC-FR {MEDIA_SSRC} {FEC_SSRC}\r\n"
                ));
            }
            out
        })
    });
    FecOffer {
        text,
        mid: want,
    }
}

/// The answer section the server wrote for one m-line.
fn answer_section(events: &[MediaEvent], mid: &str) -> String {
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
        .expect("server answers a real publisher offer");
    split_sections(&answer)
        .1
        .into_iter()
        .find(|s| section_mid(s) == Some(mid))
        .expect("answer keeps the offered section")
        .to_string()
}

fn answer_for(
    engine: &mut MediaEngine,
    tid: TransportId,
    offer: &FecOffer,
    now: Instant,
) -> String {
    engine.on_remote_description(tid, SdpType::Offer, offer.text.clone(), 1, now);
    let mut events = vec![];
    engine.drain_events(&mut events);
    answer_section(&events, &offer.mid)
}
#[test]
fn gate_open_echoes_the_offered_repair_codec_and_gate_closed_does_not() {
    let now = Instant::now();
    let mut client = client(now);
    let offer = fec_offer(
        &mut client,
        FEC_PT,
        "flexfec-03/90000",
        Some("repair-window=10000000"),
        Some("transport-cc"),
        true,
    );
    // The mid str0m assigns to the only section it added is not always "0"; take it from
    // the offer itself so the lookup follows the real text.
    let mid = offer.mid.clone();
    let take = |engine: &mut MediaEngine, tid: TransportId| {
        engine.on_remote_description(tid, SdpType::Offer, offer.text.clone(), 1, now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        answer_section(&events, &mid)
    };

    let (mut engine, tid) = publisher(
        now,
        true,
        FlexFec {
            upstream_enabled: true,
            downstream_enabled: false,
        },
    );
    let up = take(&mut engine, tid);
    assert!(
        up.contains(&format!("a=rtpmap:{FEC_PT} flexfec-03/90000\r\n")),
        "measured Go answer reuses the offerer's PT: {up}"
    );
    assert!(up.contains(&format!(
        "a=fmtp:{FEC_PT} repair-window=10000000\r\n"
    )));
    assert!(up.contains(&format!("a=rtcp-fb:{FEC_PT} transport-cc\r\n")));
    let m_line = up.lines().next().unwrap().to_string();
    assert!(
        m_line.split_whitespace().any(|p| p == FEC_PT),
        "the repair type must be listed in the m-line: {m_line}"
    );
    // It is not a second registry number: the answer says 53 because the offer said 53.
    assert!(!up.contains("115"));

    let (mut engine, tid) = publisher(now, true, FlexFec::default());
    let off = take(&mut engine, tid);
    assert!(
        !off.contains("flexfec"),
        "both legs off must leave the answer untouched: {off}"
    );
}

#[test]
fn one_shot_unions_both_legs_while_a_plain_publisher_follows_upstream_only() {
    let now = Instant::now();
    let mut client = client(now);
    let offer = fec_offer(
        &mut client,
        FEC_PT,
        "flexfec-03/90000",
        Some("repair-window=10000000"),
        None,
        false,
    );
    let mid = offer.mid.clone();
    let negotiated = |one_shot: bool, flexfec: FlexFec| {
        let (mut engine, tid) = publisher(now, one_shot, flexfec);
        engine.on_remote_description(tid, SdpType::Offer, offer.text.clone(), 1, now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        answer_section(&events, &mid).contains("flexfec-03")
    };
    let down_only = FlexFec {
        upstream_enabled: false,
        downstream_enabled: true,
    };
    let up_only = FlexFec {
        upstream_enabled: true,
        downstream_enabled: false,
    };
    // Measured: on WHIP, down == up == both. `transportmanager.go:168` marks the one-shot PC
    // as the sending side and `transport.go:364-372` unions the subscriber leg into it.
    assert!(negotiated(true, down_only));
    assert!(negotiated(true, up_only));
    assert!(negotiated(true, FlexFec {
        upstream_enabled: true,
        downstream_enabled: true,
    }));
    // A dual-PC publisher is not a send-side PC, so its gate stays upstream-only.
    assert!(!negotiated(false, down_only));
    assert!(negotiated(false, up_only));
}

#[test]
fn a_conflicting_shared_parameter_and_an_unrelated_repair_codec_are_rejected() {
    let now = Instant::now();
    let mut client = client(now);
    let gate = FlexFec {
        upstream_enabled: true,
        downstream_enabled: false,
    };
    // Measured `flexfec-small-window`: repair-window exists on both sides with different
    // values, pion's match fails and the codec never reaches the answer.
    let offer = fec_offer(
        &mut client,
        FEC_PT,
        "flexfec-03/90000",
        Some("repair-window=1000"),
        Some("transport-cc"),
        false,
    );
    let (mut engine, tid) = publisher(now, true, gate);
    let mid = offer.mid.clone();
    engine.on_remote_description(tid, SdpType::Offer, offer.text.clone(), 1, now);
    let mut events = vec![];
    engine.drain_events(&mut events);
    let section = answer_section(&events, &mid);
    assert!(!section.contains("flexfec"), "{section}");
    // A DTLS fingerprint can also start with " 53:". Check the entire negotiated
    // payload list and reject orphan attributes even without a codec name.
    let media = section.lines().next().expect("video media line");
    assert_eq!(media, "m=video 9 UDP/TLS/RTP/SAVPF 96 97", "{section}");
    for attr in ["rtpmap", "fmtp"] {
        assert!(
            !section.contains(&format!("a={attr}:{FEC_PT}")),
            "{section}"
        );
    }
    assert!(
        !section.contains(&format!("a=rtcp-fb:{FEC_PT}")),
        "no half-negotiated attribute block either"
    );

    // Measured `ulpfec-only`: RFC 5109 ulpfec (its registered payload type 112) is not the
    // flexfec-03 clause. 112 is outside str0m's own video types, so the offer stays parsable.
    let mut other = super::client(now);
    let offer = fec_offer(&mut other, ULPFEC_PT, "ulpfec/90000", None, None, false);
    let (mut engine, tid) = publisher(now, true, gate);
    let section = answer_for(&mut engine, tid, &offer, now);
    assert!(!section.contains("ulpfec"), "{section}");
    assert!(!section.contains("flexfec"), "{section}");
}

#[test]
fn fec_fr_pairs_are_recorded_only_behind_the_same_gate_go_binds_them() {
    let now = Instant::now();
    let mut client = client(now);
    let offer = fec_offer(
        &mut client,
        FEC_PT,
        "flexfec-03/90000",
        Some("repair-window=10000000"),
        None,
        true,
    );
    let pairs = |gate: FlexFec| {
        let (mut engine, tid) = publisher(now, true, gate);
        engine.on_remote_description(tid, SdpType::Offer, offer.text.clone(), 1, now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        let transport = &engine.transports[&tid];
        assert_eq!(transport.fec_flows.contains_key(&3056252050), gate.upstream_enabled);
        transport.fec_pairs.clone()
    };
    // Go's `fecPairsFromSDP` output, handed to `BufferFactory.SetFECPair` inside the
    // negotiation gate (`pkg/rtc/transport.go:3142-3149`): repair ssrc -> media ssrc.
    assert_eq!(
        pairs(FlexFec {
            upstream_enabled: true,
            downstream_enabled: false,
        }),
        [(1229968511u32, 3056252050u32)].into_iter().collect::<std::collections::HashMap<_, _>>()
    );
    // A send-side PC can negotiate the pair for downlink alone. The
    // upstream buffer must not recover packets in that configuration.
    let down_only = pairs(FlexFec {
        upstream_enabled: false,
        downstream_enabled: true,
    });
    assert_eq!(down_only.get(&1229968511), Some(&3056252050));
    assert!(pairs(FlexFec::default()).is_empty());
}

#[test]
fn zero_repair_ssrc_defers_decoder_until_a_real_pair_arrives() {
    let now = Instant::now();
    let gate = FlexFec { upstream_enabled: true, downstream_enabled: false };
    let video = "v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96 53\r\na=mid:v\r\na=sendonly\r\n\
                 a=rtpmap:96 VP8/90000\r\na=rtpmap:53 flexfec-03/90000\r\n";
    let (mut engine, tid) = publisher(now, false, gate);
    let primary = format!("{video}a=ssrc:101 cname:base\r\n");
    let unset = format!("{primary}a=ssrc-group:FEC-FR 101 0\r\n");
    engine.note_fec_pairs(tid, &unset, true);
    assert!(engine.transports[&tid].fec_flows.is_empty());
    engine.note_fec_pairs(tid, &primary, true);
    assert!(engine.transports[&tid].fec_flows.is_empty());
    let valid = format!("{primary}a=ssrc-group:FEC-FR 101 202\r\n");
    engine.note_fec_pairs(tid, &valid, true);
    assert_eq!(engine.transports[&tid].fec_flows[&101].cfg().repair, 202);
}

#[test]
fn former_primary_cannot_keep_its_decoder_when_reassigned_to_a_repair_role() {
    let now = Instant::now();
    let gate = FlexFec { upstream_enabled: true, downstream_enabled: false };
    let video = "v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96 53\r\na=mid:v\r\na=sendonly\r\n\
                 a=rtpmap:96 VP8/90000\r\na=rtpmap:53 flexfec-03/90000\r\n";
    for group in ["FID", "FEC-FR", "audio"] {
        let (mut engine, tid) = publisher(now, false, gate);
        let initial = format!("{video}a=ssrc-group:FEC-FR 101 201\r\na=ssrc-group:FEC-FR 102 202\r\n");
        engine.note_fec_pairs(tid, &initial, true);
        assert_eq!(engine.transports[&tid].fec_flows.len(), 2);
        let switched = if group == "audio" {
            "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=sendonly\r\na=ssrc:101 cname:new\r\n".to_owned()
        } else {
            format!("{video}a=ssrc:101 cname:old\r\na=ssrc-group:{group} 103 101\r\n")
        };
        engine.note_fec_pairs(tid, &switched, true);
        let transport = &engine.transports[&tid];
        assert!(!transport.fec_pairs.contains_key(&201), "{group}");
        assert!(!transport.fec_flows.contains_key(&101));
        assert_eq!(transport.fec_flows[&102].cfg().repair, 202);
        if group == "FEC-FR" {
            assert_eq!(transport.fec_flows[&103].cfg().repair, 101);
        }
        // Returning as a primary without a fresh pair must not revive 201.
        engine.note_fec_pairs(tid, &format!("{video}a=ssrc:101 cname:new\r\n"), true);
        assert!(!engine.transports[&tid].fec_flows.contains_key(&101));
    }
}

#[test]
fn reordered_extmaps_preserve_pending_flexfec_recovery() {
    use crate::flexfec::tests::{build_fec_payload, mask0_for};
    use str0m::FecInput;

    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.cfg.rtc.flexfec.upstream_enabled = true;
    let video = "v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96 53\r\na=mid:v\r\na=sendonly\r\n\
                 a=rtpmap:96 VP8/90000\r\na=rtpmap:53 flexfec-03/90000\r\na=ssrc:101 cname:v\r\n";
    let twcc = "a=extmap:3 http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01\r\n";
    let abs = "a=extmap:4 http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time\r\n";
    let pair = "a=ssrc-group:FEC-FR 101 202\r\n";
    engine.note_fec_pairs(tid, &format!("{video}{twcc}{abs}{pair}"), true);
    let first = vec![0x80, 96, 0, 10, 0, 0, 0, 1, 0, 0, 0, 101, 42];
    let lost = vec![0x80, 96, 0, 11, 0, 0, 0, 2, 0, 0, 0, 101, 77];
    let mut wire = vec![0x80, 53, 0, 1, 0, 0, 0, 2, 0, 0, 0, 202];
    wire.extend(build_fec_payload(&[&first, &lost], 10, mask0_for(2), 0, 0, 101));
    let ssrc = 101u32.into();
    let mut totals = crate::flexfec::FecStats::default();
    let t = engine.transports.get_mut(&tid).unwrap();
    let flow = t.fec_flows.get_mut(&101).unwrap();
    assert!(flow.ingest(&FecInput::Repair { ssrc, wire }, &mut totals).is_empty());

    engine.note_fec_pairs(tid, &format!("{video}{abs}{twcc}"), true);
    let t = engine.transports.get_mut(&tid).unwrap();
    let flow = t.fec_flows.get_mut(&101).unwrap();
    assert_eq!(flow.ingest(&FecInput::Media { ssrc, wire: first }, &mut totals), vec![lost]);
}
