//! FlexFEC-03 下行编码走真实 DTLS/SRTP 的双 PC 回环（SPEC-0079 U1d 阶段二·发送侧）。
//!
//! 上游那一半（`flexfec_receive.rs`）证明发布端送来的 repair 能被本引擎解回完整帧。这一半证明的是
//! 订阅下行：服务器**自己**保护下行媒体、repair 作为独立数据包**真的离开了**订阅传输、并且被
//! 保护的就是那条丢掉的媒体。三件事分别只能这样证明：
//!
//! 1. 协商：`PcRole::Subscriber` 的服务器 offer 文本里必须出现 `a=ssrc-group:FEC-FR`。发送侧 munge
//!    只在 `create_offer` 的角色门后跑（非订阅 PC 直接早退），所以只能用真 offer 文本判定，手写
//!    section 的单元测试挡不住 munge 根本没接上。参照 Go `pkg/rtc/mediaengine.go:139-147` 与
//!    addSenderSDP 写回的 FEC SSRC。
//! 2. 发包：`engine.out` 收到的下行数据报，其 RTP 头是线路明文（SRTP 只加密负载；str0m 复原受保护
//!    线路用的正是 `&buf[..header.header_len]`）。repair 数据报的 SSRC/PT 必须等于 offer 声明的那对，
//!    时间戳等于它保护的那一帧，SN 连续，并且同组媒体之后还有后续媒体——这就是 Go pacer
//!    `pkg/sfu/pacer/base.go:84-136` 的写出次序。
//! 3. 恢复：故意扣掉一个下行媒体数据报，再用订阅端**真实解密**出来的媒体与 repair 明文跑本仓库的
//!    pion 端口解码器（`crate::flexfec::FlexFecDecoder`）。恢复包头必须与被扣数据报的明文头逐字节
//!    相同（可变扩展按发送侧清零口径），包长必须等于被扣数据报去掉 SRTP 认证标签后的长度。
//!
//! 与 pion 的字节一致性由封存 Go 语料判定（`regression/flexfec_encode.rs` 的 `-mode=verify` 腿）；
//! 本文件在 `FecSendFlow` 层次提供同形状的写入器，覆盖 pacer 的扩展清零/预留那一段。

use std::collections::{HashMap, HashSet};

use super::*;
use crate::fec_send_flow::{FecSendCfg, FecSendFlow, FecSendStats, protection_from_proto};
use crate::flexfec::{FlexFecDecoder, zero_extensions};
use crate::net::Datagram;
use crate::sdp_munge::{FecSendDecl, map_sections};
use rtc_core::media_api::{DownTrackSpec, MediaCommand, PublishedTrackSpec};
use rtc_core::model::{
    FecProtection, TrackKind, TrackSettings, TrackSource, VideoLayer, VideoQuality,
};
use str0m::format::{Codec, FormatParams};
use str0m::media::Frequency;
use str0m::net::{Protocol, Receive};
use str0m::rtp::{RawPacket, RtpWrite};
use str0m::{Candidate, Event, Input, Output};

/// `livekit.FECProtection`: FIXED + HIGH is 35 % (`pkg/sfu/downtrack_fec.go:171-190`), so the
/// repairs of one frame cover a single loss anywhere inside it.
const PROTECTION: FecProtection = FecProtection { mode: 2, level: 3 };
/// The forwarding pass hands each completed source frame to the subscriber's `Writer`, and str0m
/// re-payloads that sample at the path MTU (`media/mod.rs:do_payload` ->
/// `Payloader::push_sample(.., aligned_mtu, ..)`), so a downlink FlexFEC group is a run of media
/// packets ending at the RTP marker — one packet for `SMALL_FRAME`, several for `BIG_FRAME`. Six
/// frames gives the plan a group before and after the hole, which is what makes the write order an
/// assertion rather than a tautology.
const FRAMES: usize = 6;
/// Index of the downlink frame whose packet is withheld from the subscriber.
const DROPPED: usize = 3;
const MEDIA_TS: u32 = 3000;
/// A frame that fits one MTU, i.e. what the subscriber sees as one media packet per group.
const SMALL_FRAME: usize = 310;
/// A frame that the downlink payloader has to split, which is what puts a group boundary inside a
/// frame rather than at a frame edge.
const BIG_FRAME: usize = 4096;
/// The publisher itself fragments: a real client never puts a 4 KiB payload in one RTP packet.
const PUBLISH_PART: usize = 1000;
/// Go's Q8 factor for the HIGH preset: 35 % truncates to 35 * 255 / 100
/// (`pkg/sfu/flexfec/protection.go:63-67`), and a group of `count` media packets gets
/// `max(1, (count * 89 + 128) >> 8)` repairs (`encoder.go:212-214`).
const FACTOR: u32 = 89;
/// The sequence number the first downlink frame starts at.
const FIRST_SEQ: u16 = 1000;
/// The repair payload type the server offers, i.e. Go's `protoCodecs.FlexFEC03CodecParameters`.
const OFFERED_PT: u8 = crate::sdp_munge::FLEXFEC03_OFFER_PT;

/// A VP8 key frame the way a publisher sends one: descriptor with S=1, then the 0x9d,1,0x2a
/// signature the engine reads to recognise a resync point (`video_dimensions.rs`), then body bytes
/// that differ per frame so a recovered packet cannot match by accident.
fn keyframe_payload(frame: usize, len: usize) -> Vec<u8> {
    let mut payload = vec![0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x80, 0x02, 0x68, 0x01];
    payload.extend((10..len as u32).map(|b| (b + frame as u32 * 7) as u8));
    payload
}

/// The same sample the way a publisher sends it when it does not fit one packet: `S=1` on the first
/// packet, `S=0` on every continuation (`rfc7741 §4.2`, mirrored by
/// `str0m::packet::Vp8Packetizer::packetize`), so the receiver's depacketizer concatenates them.
fn keyframe_packets(frame: usize, len: usize, part: usize) -> Vec<Vec<u8>> {
    let whole = keyframe_payload(frame, len);
    let (descriptor, sample) = whole
        .split_first()
        .expect("a frame carries a descriptor byte");
    if sample.len() <= part {
        return vec![whole];
    }
    sample
        .chunks(part)
        .enumerate()
        .map(|(idx, chunk)| {
            let mut packet = Vec::with_capacity(chunk.len() + 1);
            packet.push(if idx == 0 { *descriptor } else { 0x00 });
            packet.extend_from_slice(chunk);
            packet
        })
        .collect()
}

/// Where the payload starts in a wire packet, at pion's header walk — the same split the decoder
/// takes (`decode_fec(header, payload, …)`).
fn payload_at(raw: &[u8]) -> usize {
    crate::flexfec_tx::RtpHeader::unmarshal(raw)
        .expect("a datagram the server wrote carries a parseable RTP header")
        .consumed
}

fn assert_sender_identity(section: &str) {
    let (stream, track) = section.lines()
        .find_map(|line| line.strip_prefix("a=msid:"))
        .unwrap().split_once(' ').unwrap();
    let sources = crate::sdp_munge::section_ssrcs(section);
    assert!(sources.len() >= 2);
    for id in sources {
        for field in [
            format!("cname:{stream}"),
            format!("msid:{stream} {track}"),
            format!("mslabel:{stream}"),
            format!("label:{track}"),
        ] {
            let expected = format!("a=ssrc:{id} {field}");
            assert_eq!(section.lines().filter(|line| *line == expected).count(), 1, "{expected}");
        }
    }
}

/// Answer a subscriber offer the way a WebRTC client that accepted the offered repair codec does.
/// str0m has no flexfec-03 codec slot, so it drops the type from its own answer; the payload type
/// goes back onto the m-line with its `a=rtpmap:` line, which is what
/// `sdp_munge::video_flexfec_pts` reads out of an applied answer (`pkg/sfu/downtrack_fec.go:38-40`).
fn answer_with_fec_mapping(
    engine: &mut MediaEngine,
    client: &mut Rtc,
    tid: TransportId,
    mid: &Mid,
    pt: u8,
    rate: &str,
    timing: bool,
    now: Instant,
) {
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    let position = events.iter().position(|event| matches!(event, MediaEvent::LocalDescription{transport, kind: SdpType::Offer, ..} if *transport == tid))
        .expect("subscriber transport emits a serialized server offer");
    let MediaEvent::LocalDescription { sdp, id, .. } = events.remove(position) else {
        unreachable!()
    };
    engine.events.extend(events);
    assert_sender_identity(&answer_section(&sdp, *mid).unwrap());
    let answer = client
        .sdp_api()
        .accept_offer(str0m::change::SdpOffer::from_sdp_string(&sdp).unwrap())
        .unwrap();
    let text = map_sections(&answer.to_sdp_string(), |section_mid, section| {
        (section_mid == Some(&mid.to_string())).then(|| {
            let head = section.find("\r\n").expect("m-line is CRLF terminated");
            let mut out = String::with_capacity(section.len() + 120);
            out.push_str(&section[..head]);
            if !section[..head]
                .split_whitespace()
                .any(|token| token == pt.to_string())
            {
                out.push(' ');
                out.push_str(&pt.to_string());
            }
            out.push_str(&section[head..]);
            out.push_str(&format!("a=rtpmap:{pt} flexfec-03/{rate}\r\n"));
            out
        })
    });
    let text = if timing {
        text
    } else {
        text.split_inclusive('\n')
            .filter(|line| !line.starts_with("a=extmap:")
                || !(line.contains("abs-send-time") || line.contains("transport-wide-cc")))
            .collect()
    };
    engine.on_remote_description(tid, SdpType::Answer, text, id, now);
    engine.run(now);
}

/// What one real loopback put on the wire.
struct Loopback {
    /// The pair the offer declared.
    decl: FecSendDecl,
    /// The extension ids the flow protects as zeros, i.e. what a receiver must erase too.
    mutable: Vec<u8>,
    /// The mutable ids the sender negotiated, whether or not the flow clears them.
    negotiated_mutable: Vec<u8>,
    /// Every RTP header extension id that appeared on a forwarded media packet.
    stamped: HashSet<u8>,
    /// Outbound datagram order of the two protected frames.
    order: Vec<(&'static str, u16)>,
    /// Headers of the repair datagrams that left for the subscriber.
    repairs: Vec<crate::flexfec_tx::RtpHeader>,
    /// `(header bytes, datagram bytes)` of every repair datagram that left, for the payload caliber.
    repair_frames: Vec<(usize, usize)>,
    /// Timestamps keyed by sequence number for every media datagram that left, withheld one included.
    media_ts: HashMap<u16, u32>,
    /// Media datagrams per downlink frame timestamp, in the order the frames first appeared.
    group_media: Vec<(u32, usize)>,
    /// Repairs per downlink frame timestamp, in the same order.
    group_repairs: Vec<(u32, usize)>,
    /// Cleartext wire of the media the subscriber authenticated, keyed by sequence number.
    media_wire: HashMap<u16, Vec<u8>>,
    /// Cleartext wire of the repairs the subscriber authenticated.
    repair_wire: HashMap<u16, Vec<u8>>,
    /// The withheld datagram, exactly as it left the server.
    withheld: Vec<u8>,
    /// Media datagrams the subscriber never saw in a periodic-loss leg.
    dropped: usize,
    /// SRTP authentication tag length, measured from a delivered media packet.
    tag: usize,
    /// The repair overhead the flow reported.
    overhead_percent: u32,
    /// `(tick, delta factor, key factor, layer percent)` sampled once per tick from the live flow, so
    /// an adaptive leg can show *when* a receiver report moved the estimate.
    factors: Vec<(u64, u8, u8, u32)>,
    /// Tick at which the harness injected the subscriber's changed request, `None` when it never
    /// changed one. `factors` rows are read against this to tell a carried history from a live one.
    flip_tick: Option<u64>,
    /// `(tick, whether str0m had the pair declared)`, sampled once per tick, i.e. when media could
    /// reach the encoder at all, as opposed to the repair stream merely being negotiated.
    declared: Vec<(u64, bool)>,
    /// What the allocator was told to reserve per spatial layer.
    percents: [u32; 3],
    /// Whether str0m still has the pair declared, i.e. media reaches the encoder.
    pair_declared: bool,
    /// Frames the subscriber assembled.
    frames: usize,
    /// Every distinct `(ssrc, payload type)` the server wrote to the subscriber.
    egress: Vec<(u32, u8)>,
    /// Datagrams written to the subscriber.
    datagrams_out: usize,
    /// The subscriber transport's FEC telemetry after the run, i.e. what `livekit_fec_*` exports.
    fec_sent: crate::engine::FecCounters,
    /// Whether each peer finished its DTLS handshake.
    connected: (bool, bool),
}

/// Everything one loopback run varies. The grouping legs keep the shape they had before the adaptive
/// leg existed: `protection: Some(PROTECTION)`, one withheld packet, six frames.
struct LoopbackOpts {
    /// The subscriber's own request, which is the gate Go's `getActiveFECEncoder` reads.
    protection: Option<FecProtection>,
    frame_bytes: usize,
    /// Which outbound media datagram the subscriber never sees; `0` disables the withhold.
    drop_at: usize,
    /// When set, every Nth media datagram is withheld instead of one, which is what puts a real
    /// loss fraction on the reception reports the subscriber sends back.
    drop_every: Option<usize>,
    frames: usize,
    ticks: u64,
    min_groups: usize,
    /// Run the whole tick budget instead of stopping at the first evidence, which an adaptive leg
    /// needs: the estimate only moves once the peer has sent enough reception reports.
    full_run: bool,
    /// Wall-clock milliseconds to sleep after each published frame. The encoder's rate window and
    /// loss history run on the process clock (`encoder.nowFn` is `time.Now` in Go), while this harness
    /// advances its media clock a millisecond per tick, so a leg that wants `bitRateTooLowForFec` to
    /// clear has to spend the `minRateWindow` of *real* time too.
    frame_pace_real_ms: u64,
    /// After how many published frames the subscriber changes its own mind, sent as the real
    /// `UpdateTrackSettings` an SDK sends. This is the only way to ask whether protection reads a
    /// loss history that was gathered while it was switched off.
    flip_after: Option<usize>,
    /// The request that replaces `protection` at `flip_after`, i.e. `None` flips protection off.
    flip_to: Option<FecProtection>,
    /// Keep withholding packets until this many have been dropped, then stop; `None` drops for the
    /// whole run. A flip leg needs a loss phase that ends before the flip, otherwise the post-flip
    /// protection could be credited to loss the subscriber is still seeing.
    drop_until: Option<usize>,
}

/// One real DTLS/SRTP round trip over the production downlink. `protect` is the subscriber's own
/// request, which is the gate Go's `getActiveFECEncoder` reads. `frame_bytes` is the published
/// sample size, so it decides how many RTP packets the downlink makes of each frame, and `drop_at`
/// is which outbound media datagram the subscriber never sees. `min_groups` keeps the loop running
/// until that many frames have egressed, which is what makes a per-frame repair ratio measurable.
fn loopback_at(protect: bool, frame_bytes: usize, drop_at: usize, min_groups: usize) -> Loopback {
    loopback_opts(&LoopbackOpts {
        protection: protect.then_some(PROTECTION),
        frame_bytes,
        drop_at,
        drop_every: None,
        frames: FRAMES,
        ticks: 1500,
        min_groups,
        full_run: false,
        frame_pace_real_ms: 0,
        flip_after: None,
        flip_to: None,
        drop_until: None,
    })
}

fn loopback_opts(o: &LoopbackOpts) -> Loopback {
    let protect = o.protection.is_some();
    let frame_bytes = o.frame_bytes;
    let drop_at = o.drop_at;
    let min_groups = o.min_groups;
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    engine.cfg.rtc.flexfec = FlexFec {
        upstream_enabled: false,
        downstream_enabled: true,
    };
    // The claim here is the repair path, not the estimator: with the send-side budget cold the
    // downlink stops after its first packets, exactly as in `svc_forward_timing.rs`.
    engine.cfg.rtc.congestion_control.enabled = false;
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());

    let server_addr: std::net::SocketAddr = "127.0.0.1:9741".parse().unwrap();
    let pub_addr: std::net::SocketAddr = "127.0.0.1:9742".parse().unwrap();
    let sub_addr: std::net::SocketAddr = "127.0.0.1:9743".parse().unwrap();

    // The publishing leg: a real VP8 publisher on its own PC.
    let pub_tid = transport(&mut engine, PcRole::Publisher, start);
    let track = TrackSid::from("TR_flexfec_send");
    {
        let t = engine.transports.get_mut(&pub_tid).unwrap();
        t.spec.primary = false;
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
    }
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: pub_tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                sid: track.clone(),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "flexfec-source".into(),
                layers: vec![VideoLayer {
                    quality: VideoQuality::High,
                    width: 1280,
                    height: 720,
                    bitrate: 1_200_000,
                    ssrc: 0,
                    spatial_layer: 0,
                    rid: String::new(),
                    repair_ssrc: 0,
                }],
                codecs: vec![],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
                backup_codec_policy: Default::default(),
            },
        },
        start,
    );
    let mut publisher = client(start);
    publisher.add_local_candidate(Candidate::host(pub_addr, "udp").unwrap());
    let pub_mid = published_mid(&offer(
        &mut engine,
        &mut publisher,
        pub_tid,
        start,
        |change| {
            change.add_media(
                MediaKind::Video,
                Direction::SendOnly,
                None,
                Some("flexfec-source".into()),
                None,
            );
        },
    ));
    engine.bind_track(pub_tid, &pub_mid.to_string(), track.clone(), start);
    let publisher_pt = publisher
        .writer(pub_mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Vp8)
        .unwrap()
        .pt();

    // The subscribing leg: the server offers, the client answers.
    let sub_tid = TransportId::next();
    let sink = ParticipantSid::from("PA_sink");
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: false,
            id: sub_tid,
            participant: sink.clone(),
            role: PcRole::Subscriber,
            ice_lite: true,
            server_data_channels: true,
            enable_data_tracks: true,
            primary: true,
            client_supports_red: false,
            fire_track_by_rtp: false,
            codec_restrictions: Default::default(),
            answer_dtls_role_server: true,
            trims_publisher_answer_codecs: false,
            codec_switch_requires_renegotiation: false,
            disable_playout_delay: false,
            allow_pause: true,
        },
        IceCredentials::random(),
        vec![crate::net::LocalCandidate {
            proto: Proto::Udp,
            addr: server_addr,
            base: server_addr,
        }],
        start,
    );
    let mut subscriber = {
        let mut config = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_raw_packets(true);
        // The receiving stack has to know the repair type the way a browser's media engine does;
        // str0m has no flexfec-03 codec, so an unknown video type stands in for that entry.
        config.codec_config().add_config(
            str0m::media::Pt::from(OFFERED_PT),
            None,
            Codec::Unknown,
            Frequency::NINETY_KHZ,
            None,
            FormatParams::default(),
        );
        config.build(start)
    };
    subscriber.add_local_candidate(Candidate::host(sub_addr, "udp").unwrap());
    answer_server_offer(&mut engine, &mut subscriber, sub_tid, start);
    engine.handle_command(
        MediaCommand::Subscribe(DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: sink.clone(),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: format!("PA_test|{track}"),
            settings: TrackSettings {
                quality: VideoQuality::High,
                fec: o.protection,
                ..Default::default()
            },
            adaptive_stream: false,
        }),
        start,
    );
    let negotiated = start + Duration::from_millis(160);
    engine.handle_timeout(negotiated);
    let di = engine.down_by_key[&(sink.clone(), track.clone())];
    let sub_mid = engine
        .downs
        .get(di)
        .expect("the subscription exists")
        .mid
        .expect("the subscriber offer assigns a mid");
    let decl = *engine.transports[&sub_tid]
        .fec_send_offers
        .get(&sub_mid)
        .expect("a subscriber video section declares a repair stream");
    assert_eq!(
        decl.pt, OFFERED_PT,
        "Go offers the type its media engine registered"
    );
    answer_with_fec_mapping(
        &mut engine,
        &mut subscriber,
        sub_tid,
        &sub_mid,
        decl.pt,
        "90000/1",
        true,
        negotiated,
    );

    // A FlexFEC repair carries no `mid` extension (the encoder copies the media's timestamp and
    // nothing else), and str0m maps inbound sources from that extension, so the test names the
    // second source the way a stack that read `a=ssrc-group:FEC-FR` would.
    subscriber.direct_api().expect_stream_rx(
        str0m::rtp::Ssrc::from(decl.repair),
        None,
        sub_mid,
        None,
    );

    let (mutable_negotiated, declared_ssrc) = {
        let t = engine.transports.get_mut(&sub_tid).unwrap();
        t.rtc.direct_api().set_remote_feedback_meter(true);
        let exts = t
            .rtc
            .media(sub_mid)
            .map(|m| m.remote_extmap().clone())
            .unwrap_or_else(str0m::rtp::ExtensionMap::empty);
        let ids = [
            exts.id_of(str0m::rtp::Extension::AbsoluteSendTime)
                .unwrap_or(0),
            exts.id_of(str0m::rtp::Extension::TransportSequenceNumber)
                .unwrap_or(0),
        ];
        let ssrc = t
            .rtc
            .direct_api()
            .stream_tx_by_mid(sub_mid, None)
            .map(|s| *s.ssrc());
        (
            ids.into_iter().filter(|id| *id != 0).collect::<Vec<u8>>(),
            ssrc,
        )
    };
    assert_eq!(
        declared_ssrc,
        Some(decl.media),
        "the offer named the sender's own media SSRC, as pion's FEC allocation does"
    );

    let mut out = Loopback {
        decl,
        mutable: Vec::new(),
        negotiated_mutable: mutable_negotiated,
        stamped: HashSet::new(),
        order: Vec::new(),
        repairs: Vec::new(),
        repair_frames: Vec::new(),
        media_ts: HashMap::new(),
        group_media: Vec::new(),
        group_repairs: Vec::new(),
        media_wire: HashMap::new(),
        repair_wire: HashMap::new(),
        withheld: Vec::new(),
        dropped: 0,
        tag: 0,
        overhead_percent: 0,
        factors: Vec::new(),
        flip_tick: None,
        declared: Vec::new(),
        percents: [0; 3],
        pair_declared: false,
        frames: 0,
        egress: Vec::new(),
        datagrams_out: 0,
        fec_sent: crate::engine::FecCounters::default(),
        connected: (false, false),
    };
    let mut datagrams: HashMap<(u32, u16), Vec<u8>> = HashMap::new();
    let mut seen_media = 0usize;
    // This fixture sends fewer than 2^16 packets. Without RTX the sender
    // retransmits on the original SSRC and sequence number. Go's pacer
    // excludes retransmissions from FEC (pacer/base.go), so count each
    // original exactly once and keep the same loss decision for its retries.
    let mut losses = std::collections::HashSet::new();
    let mut frames_sent = 0usize;
    let mut flipped = false;
    let mut pub_seq = 0u64;
    let mut pub_sent: Vec<u16> = Vec::new();

    // Short loopbacks advance the pacer in virtual milliseconds. Host scheduling
    // must not age a five-packet frame past Go's 200 ms group lifetime.
    // Adaptive full runs keep their real rate and receiver-report clocks.
    let pacer_start = crate::flexfec_tx::now_ns();
    for tick in 0..o.ticks {
        if !o.full_run {
            engine.transports.get_mut(&sub_tid).unwrap().fec_pacer_time_ns =
                Some(pacer_start + tick as i64 * 1_000_000);
        }
        let now = negotiated + Duration::from_millis(tick);
        publisher.handle_input(Input::Timeout(now)).unwrap();
        subscriber.handle_input(Input::Timeout(now)).unwrap();
        if publisher.is_connected()
            && subscriber.is_connected()
            && frames_sent < o.frames
            && (frames_sent == 0 || tick % 40 == 0)
        {
            let parts = keyframe_packets(frames_sent, frame_bytes, PUBLISH_PART);
            let mut api = publisher.direct_api();
            for (idx, part) in parts.iter().enumerate() {
                let last = idx + 1 == parts.len();
                api.stream_tx_by_mid(pub_mid, None)
                    .expect("the negotiated publisher stream")
                    .write_rtp(
                        RtpWrite::new(
                            publisher_pt,
                            (u64::from(FIRST_SEQ) + pub_seq).into(),
                            MEDIA_TS * (frames_sent as u32 + 1),
                            now,
                            part.clone(),
                        )
                        .marker(last),
                    );
                pub_seq += 1;
            }
            frames_sent += 1;
            if o.frame_pace_real_ms > 0 {
                std::thread::sleep(Duration::from_millis(o.frame_pace_real_ms));
            }
        }
        // The subscriber's request is not fixed at subscribe time: an SDK raises or drops protection
        // with `UpdateTrackSettings`, which Go applies to the live encoder without renegotiating
        // (`pkg/sfu/downtrack_fec.go:216-244`).
        if !flipped && o.flip_after.is_some_and(|n| n > 0 && frames_sent >= n) {
            if let Some(limit) = o.drop_until {
                assert_eq!(out.dropped, limit, "all loss must precede the settings change");
            }
            flipped = true;
            out.flip_tick = Some(tick);
            engine.handle_command(
                MediaCommand::UpdateTrackSettings {
                    subscriber: sink.clone(),
                    track_sid: track.clone(),
                    settings: TrackSettings {
                        quality: VideoQuality::High,
                        fec: o.flip_to,
                        ..Default::default()
                    },
                },
                now,
            );
        }
        for idx in 0..2 {
            let (peer, tid, addr) = if idx == 0 {
                (&mut publisher, pub_tid, pub_addr)
            } else {
                (&mut subscriber, sub_tid, sub_addr)
            };
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(p) => {
                        if tid == pub_tid {
                            let parsed = crate::flexfec_tx::RtpHeader::unmarshal(&p.contents);
                            if let Some(h) = parsed {
                                if h.payload_type == *publisher_pt {
                                    pub_sent.push(h.sequence_number);
                                }
                            }
                        }
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: now,
                        })
                    }
                    Output::Event(Event::RawPacket(packet)) if tid == sub_tid => match &*packet {
                        RawPacket::RtpRx(header, payload) => {
                            if header.has_padding {
                                continue;
                            }
                            let Some(raw) = datagrams.get(&(*header.ssrc, header.sequence_number))
                            else {
                                continue;
                            };
                            let wire = [&raw[..header.header_len], &payload[..]].concat();
                            if *header.ssrc == decl.repair {
                                out.repair_wire.insert(header.sequence_number, wire);
                            } else if *header.ssrc == decl.media {
                                out.media_wire.insert(header.sequence_number, wire);
                                out.tag =
                                    raw.len().saturating_sub(header.header_len + payload.len());
                            }
                        }
                        _ => {}
                    },
                    Output::Event(Event::MediaData(data))
                        if tid == sub_tid && data.mid == sub_mid =>
                    {
                        out.frames += 1;
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        engine.handle_timeout(now);
        let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for (destination, bytes) in outbound {
            if destination == pub_addr {
                publisher
                    .handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server_addr, pub_addr, &bytes).unwrap(),
                    ))
                    .unwrap();
                continue;
            }
            assert_eq!(destination, sub_addr, "only the two test peers are served");
            out.datagrams_out += 1;
            let Some(header) = crate::flexfec_tx::RtpHeader::unmarshal(&bytes) else {
                deliver(&mut subscriber, server_addr, sub_addr, &bytes, now);
                continue;
            };
            if !out
                .egress
                .iter()
                .any(|(ssrc, pt)| *ssrc == header.ssrc && *pt == header.payload_type)
            {
                out.egress.push((header.ssrc, header.payload_type));
            }
            let source = (header.ssrc, header.sequence_number);
            if o.full_run && header.ssrc == decl.media
                && let Some(previous) = out.media_ts.get(&header.sequence_number)
            {
                assert_eq!(*previous, header.timestamp);
                if !losses.contains(&header.sequence_number) {
                    deliver(&mut subscriber, server_addr, sub_addr, &bytes, now);
                }
                continue;
            }
            let delivered = if header.ssrc == decl.repair && header.payload_type == decl.pt {
                out.order.push(("repair", header.sequence_number));
                out.repair_frames.push((header.consumed, bytes.len()));
                if out
                    .group_repairs
                    .last()
                    .is_some_and(|(ts, _)| *ts == header.timestamp)
                {
                    out.group_repairs.last_mut().unwrap().1 += 1;
                } else {
                    out.group_repairs.push((header.timestamp, 1));
                }
                out.repairs.push(header);
                false
            } else if header.ssrc == decl.media {
                out.order.push(("media", header.sequence_number));
                out.stamped
                    .extend(header.extensions.iter().map(|(id, _)| *id));
                if out
                    .group_media
                    .last()
                    .is_some_and(|(ts, _)| *ts == header.timestamp)
                {
                    out.group_media.last_mut().unwrap().1 += 1;
                } else {
                    out.group_media.push((header.timestamp, 1));
                }
                out.media_ts
                    .insert(header.sequence_number, header.timestamp);
                seen_media += 1;
                let once = drop_at != 0 && seen_media == drop_at && out.withheld.is_empty();
                if once {
                    out.withheld = bytes.clone();
                    true
                } else if o.drop_every.is_some_and(|n| {
                    seen_media % n == 0 && out.dropped < o.drop_until.unwrap_or(usize::MAX)
                }) {
                    assert!(losses.insert(header.sequence_number));
                    out.dropped += 1;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            datagrams.insert(source, bytes.clone());
            if delivered {
                continue;
            }
            deliver(&mut subscriber, server_addr, sub_addr, &bytes, now);
        }
        if let Some(flow) = engine
            .transports
            .get(&sub_tid)
            .and_then(|t| t.fec_send.get(&decl.media))
        {
            let (delta, key) = flow.adaptive_factors();
            let overhead = flow.overhead();
            let percent = overhead.layer_percent.max(overhead.configured_percent);
            if out
                .factors
                .last()
                .is_none_or(|(_, d, k, p)| (*d, *k, *p) != (delta, key, percent))
            {
                out.factors.push((tick, delta, key, percent));
            }
        }
        let declared_now = engine.transports[&sub_tid]
            .rtc
            .fec_send_pair(decl.media.into())
            .is_some();
        if out
            .declared
            .last()
            .is_none_or(|&(_, was)| was != declared_now)
        {
            out.declared.push((tick, declared_now));
        }
        let done = if o.full_run {
            frames_sent == o.frames && tick + 400 >= o.ticks
        } else if protect {
            !out.withheld.is_empty()
                && out.repair_wire.len() >= 2
                && out.media_wire.len() > DROPPED
                && out.group_media.len() >= min_groups
        } else {
            frames_sent == o.frames && tick > 400
        };
        if done {
            break;
        }
    }

    if let Some(flow) = engine
        .transports
        .get(&sub_tid)
        .unwrap()
        .fec_send
        .get(&decl.media)
    {
        let cfg = *flow.cfg();
        out.mutable = [
            cfg.abs_send_time_ext_id,
            cfg.twcc_ext_id,
            cfg.fec_twcc_ext_id,
        ]
        .into_iter()
        .filter(|id| *id != 0)
        .collect::<Vec<u8>>();
        out.mutable.sort_unstable();
        out.mutable.dedup();
        let overhead = flow.overhead();
        if !out.repairs.is_empty() {
            assert!(flow.encoding_key_frame(), "VP8 key flag must reach the pacer");
        }
        out.overhead_percent = overhead.layer_percent.max(overhead.configured_percent);
        out.pair_declared = engine.transports[&sub_tid]
            .rtc
            .fec_send_pair(decl.media.into())
            .is_some();
    }
    out.connected = (publisher.is_connected(), subscriber.is_connected());
    out.fec_sent = engine.transports[&sub_tid].fec_counters();
    let stats = engine.transports.get_mut(&sub_tid).unwrap().rtc
        .direct_api().remote_feedback_stats();
    let sender = stats.iter().find(|s| s.ssrc == decl.media).unwrap();
    assert_eq!(sender.packets_fec, out.repair_frames.len() as u64);
    let tag = subscriber.receive_srtp_auth_tag_len().unwrap();
    let rtp_bytes: u64 = out.repair_frames.iter().map(|(_, len)| (len - tag) as u64).sum();
    assert_eq!(sender.bytes_fec, rtp_bytes);
    let down = engine.downs.get(di).unwrap();
    if std::env::var_os("FLEXFEC_SEND_DEBUG").is_some() {
        eprintln!(
            "flexfec_send[{protect}] connected={:?} egress={:?} datagrams={} order={:?} media={} repairs={} wire={} withheld={} decl={:?} negotiated={:?} frames_sent={frames_sent} seen_media={seen_media} pub_sent={pub_sent:?}",
            out.connected,
            out.egress,
            out.datagrams_out,
            out.order,
            out.media_wire.len(),
            out.repairs.len(),
            out.repair_wire.len(),
            out.withheld.len(),
            decl,
            out.negotiated_mutable,
        );
        eprintln!(
            "  groups: frame_bytes={frame_bytes} drop_at={drop_at} min_groups={min_groups} \
             media_per_ts={:?} repairs_per_ts={:?} factors={:?} dropped={} frames_sent={} \
             flip={:?} declared={:?}",
            out.group_media,
            out.group_repairs,
            out.factors,
            out.dropped,
            frames_sent,
            out.flip_tick,
            out.declared,
        );
        eprintln!(
            "  down: negotiated={} bw_paused={} alloc_cap={} temporal={:?} max_spatial={} current={} mid={:?} pair={:?} egress_packets={} pub_in={} sub_out={}",
            down.negotiated,
            down.bw_paused,
            down.alloc_cap,
            down.forwarded_temporal_cap(),
            down.max_spatial,
            down.current,
            down.mid,
            engine.transports[&sub_tid]
                .rtc
                .fec_send_pair(decl.media.into())
                .map(|p| (*p.media, *p.repair, *p.payload_type, p.twcc_ext_id))
                .is_some(),
            down.egress_packets,
            engine.io.packets_in,
            engine.io.packets_out,
        );
        let up = engine
            .ups
            .get(*engine.up_by_sid.get(&track).unwrap())
            .unwrap();
        eprintln!(
            "  up: started={} svc={} mime={} ingress={:?} seen={} subs={:?}",
            up.started,
            up.svc,
            up.mime,
            up.ingress_packets.clone(),
            up.stats[0].last_seen.is_some(),
            up.subscribers,
        );
    }
    out.percents = engine
        .transports
        .get_mut(&sub_tid)
        .unwrap()
        .fec_overhead_percents(sub_mid);
    // Repeat negotiation on the live dual-PC leg. A plain str0m answer
    // omits FlexFEC, then the next answer accepts it again.
    if out.pair_declared {
        for (seconds, mapping, accept, timing) in [
            (15, Some("90000"), true, true),
            (16, Some("90000/1"), true, false),
            (17, None, false, false),
            (18, Some("90000"), true, false),
            (19, Some("90000/2"), false, false),
            (20, Some("90000/1"), true, false),
        ] {
            let at = negotiated + Duration::from_secs(seconds);
            engine.handle_command(MediaCommand::IceRestart { transport: sub_tid }, at);
            engine.run(at);
            assert_eq!(engine.transports[&sub_tid].fec_send_offers[&sub_mid], decl);
            if let Some(rate) = mapping {
                answer_with_fec_mapping(
                    &mut engine, &mut subscriber, sub_tid, &sub_mid, decl.pt, rate, timing, at,
                );
            } else {
                answer_server_offer(&mut engine, &mut subscriber, sub_tid, at);
            }
            let t = &engine.transports[&sub_tid];
            if accept {
                let cfg = t.fec_send[&decl.media].cfg();
                let ids = flow_mutable_ids(cfg);
                let exts = t.rtc.media(sub_mid).unwrap().remote_extmap();
                let mut expected = [
                    str0m::rtp::Extension::AbsoluteSendTime,
                    str0m::rtp::Extension::TransportSequenceNumber,
                ].into_iter().filter_map(|ext| exts.id_of(ext)).collect::<Vec<_>>();
                expected.sort_unstable();
                assert_eq!(expected.is_empty(), !timing);
                assert_eq!(ids, expected, "repair timing at {seconds}s");
            }
            assert_eq!(t.fec_send_answered.contains_key(&sub_mid), accept);
            assert_eq!(t.fec_send.contains_key(&decl.media), accept);
            assert_eq!(t.rtc.fec_send_pair(decl.media.into()).is_some(), accept);
        }
    }
    if out.pair_declared {
        // The subscriber renegotiates twice while the publisher is away.
        // Its old reports must not enter the new DownTrack's loss window.
        // Re-subscribe with the current subscriber settings. The initial spec
        // predates any UpdateTrackSettings applied during this loopback.
        let down = engine.downs.get(di).unwrap();
        let mut spec = down.spec.clone();
        spec.settings = down.settings.clone();
        let seed = engine.transports[&sub_tid].fec_send[&decl.media].state();
        let at = negotiated + Duration::from_secs(21);
        let counts = engine.transports.get_mut(&sub_tid).unwrap().rtc.direct_api()
            .stream_tx_by_mid(sub_mid, None).unwrap().sender_report_counts();
        assert!(counts.0 > 0 && counts.1 > 0);
        engine.retire_publication(&track, false, at);
        engine.handle_command(MediaCommand::IceRestart { transport: sub_tid }, at);
        engine.run(at);
        answer_server_offer(&mut engine, &mut subscriber, sub_tid, at);
        let t = engine.transports.get_mut(&sub_tid).unwrap();
        assert!(!t.fec_send_answered.contains_key(&sub_mid));
        let report = |extended_highest, cumulative_lost| str0m::ReceiverReportCounters {
            mid: sub_mid, ssrc: decl.media.into(), extended_highest, cumulative_lost,
            rtt_ms: 40, received_at: at,
        };
        t.apply_fec_reports(&[report(100, 0), report(110, 2)], |_| unreachable!());
        let at = at + Duration::from_secs(1);
        engine.handle_command(MediaCommand::IceRestart { transport: sub_tid }, at);
        engine.run(at);
        answer_with_fec_mapping(
            &mut engine, &mut subscriber, sub_tid, &sub_mid, decl.pt, "90000", true, at,
        );
        assert!(engine.transports[&sub_tid].fec_send.is_empty());
        engine.bind_track(pub_tid, &pub_mid.to_string(), track.clone(), at);
        engine.subscribe(spec, at);
        let resumed = engine.down_by_key[&(sink.clone(), track.clone())];
        assert_eq!(engine.downs.get(resumed).unwrap().mid, Some(sub_mid));
        let flow = &engine.transports[&sub_tid].fec_send[&decl.media];
        assert_eq!(flow.state(), seed);
        assert_eq!(flow.loss().update(120, 3), None);
        let mut direct = engine.transports.get_mut(&sub_tid).unwrap().rtc.direct_api();
        let stream = direct.stream_tx_by_mid(sub_mid, None).unwrap();
        assert_eq!(stream.sender_report_counts(), counts);
    }
    let di = engine.down_by_key[&(sink.clone(), track.clone())];
    if out.pair_declared {
        // A negotiated MID may outlive its sender during renegotiation.
        let mode = engine.cfg.rtc.congestion_control.effective_feedback_mode();
        let t = engine.transports.get_mut(&sub_tid).unwrap();
        let protection = t.fec_send[&decl.media].protection();
        let state = t.fec_send[&decl.media].state();
        let moved = decl.media.wrapping_add(1);
        for replacement in [None, Some(moved)] {
            assert!(t.rtc.direct_api().remove_stream_tx(decl.media.into()));
            assert!(t.rtc.fec_send_pair(decl.media.into()).is_none());
            if let Some(ssrc) = replacement {
                t.rtc.direct_api().declare_stream_tx(ssrc.into(), None, sub_mid, None);
            }
            // During the gap before bind, no sender owns the offered pair.
            assert_eq!(t.fec_overhead_percents(sub_mid), [0; 3]);
            assert!(!t.set_fec_protection(sub_mid, Default::default()));
            let layer = t.fec_send[&decl.media].overhead().layer;
            t.note_fec_layer(sub_mid, 2);
            assert_eq!(t.fec_send[&decl.media].overhead().layer, layer);
            assert_eq!(t.bind_fec_send(sub_mid, mode, protection, 0), None);
            assert!(!t.fec_send.contains_key(&decl.media));
            assert!(t.rtc.fec_send_pair(decl.media.into()).is_none());
            assert_eq!(t.fec_overhead_percents(sub_mid), [0; 3]);
            if let Some(ssrc) = replacement {
                assert!(t.rtc.direct_api().remove_stream_tx(ssrc.into()));
            }
            t.rtc.direct_api().declare_stream_tx(decl.media.into(), None, sub_mid, None);
            assert_eq!(t.bind_fec_send(sub_mid, mode, protection, 0), Some(decl.media));
            assert!(t.rtc.fec_send_pair(decl.media.into()).is_some());
            assert_eq!(t.fec_send[&decl.media].state(), state);
            // A second bind can carry newer subscriber settings without
            // changing any negotiated payload type or extension ID.
            let off = Default::default();
            assert_eq!(t.bind_fec_send(sub_mid, mode, off, 1), Some(decl.media));
            assert!(t.rtc.fec_send_pair(decl.media.into()).is_none());
            assert_eq!(t.fec_send[&decl.media].protection(), off);
            assert_eq!(t.bind_fec_send(sub_mid, mode, protection, 2), Some(decl.media));
            assert_eq!(t.fec_send[&decl.media].overhead().layer, 2);
            assert!(t.rtc.fec_send_pair(decl.media.into()).is_some());
            assert_eq!(t.fec_send[&decl.media].state(), state);
        }
        // Recreating a sender under the same SSRC without an intermediate
        // bind must restore its repair pair, but not any queued old packets.
        assert!(t.rtc.direct_api().remove_stream_tx(decl.media.into()));
        t.rtc.direct_api().declare_stream_tx(decl.media.into(), None, sub_mid, None);
        assert_eq!(t.bind_fec_send(sub_mid, mode, protection, 0), Some(decl.media));
        assert!(t.rtc.fec_send_pair(decl.media.into()).is_some());
        assert_eq!(t.fec_send[&decl.media].state(), state);
        t.rtc.direct_api().remove_media(sub_mid);
        assert!(t.rtc.fec_send_pair(decl.media.into()).is_none());
    }
    // Unlike a temporary answer downgrade, removing the downtrack ends
    // the lifetime of its loss history and negotiated repair pair.
    engine.remove_down(di, negotiated + Duration::from_secs(60));
    let t = &engine.transports[&sub_tid];
    assert!(!t.fec_send_offers.contains_key(&sub_mid));
    assert!(!t.fec_send_answered.contains_key(&sub_mid));
    assert!(!t.fec_send.contains_key(&decl.media));
    assert!(t.rtc.fec_send_pair(decl.media.into()).is_none());
    out
}

/// The single-packet-frame shape: one media datagram per group, which is what a small key frame
/// produces on a real link too.
fn loopback(protect: bool) -> Loopback {
    loopback_at(protect, SMALL_FRAME, DROPPED + 1, 1)
}

/// Hand a datagram to the subscriber, which is how every packet the test does not deliberately
/// lose reaches its SRTP context.
fn deliver(
    subscriber: &mut Rtc,
    server_addr: std::net::SocketAddr,
    sub_addr: std::net::SocketAddr,
    bytes: &[u8],
    now: Instant,
) {
    subscriber
        .handle_input(Input::Receive(
            now,
            Receive::new(Protocol::Udp, server_addr, sub_addr, bytes).unwrap(),
        ))
        .unwrap();
}

/// The repair must actually leave the server on its own SSRC, in its own sequence space, after the
/// group it protects — and the subscriber must be able to rebuild the withheld packet from the
/// bytes it authenticated.
#[test]
fn protected_downlink_frames_put_repair_on_the_wire_and_recover_the_loss() {
    let hit = loopback(true);
    assert!(
        !hit.withheld.is_empty(),
        "the plan must withhold exactly one downlink media packet"
    );
    assert!(
        !hit.repairs.is_empty(),
        "a protected frame must put repairs on the subscriber wire"
    );
    let dropped = crate::flexfec_tx::RtpHeader::unmarshal(&hit.withheld).unwrap();
    for repair in &hit.repairs {
        assert_eq!(repair.ssrc, hit.decl.repair, "the pair's repair SSRC");
        assert_eq!(
            repair.payload_type, hit.decl.pt,
            "the negotiated flexfec-03 type"
        );
        assert_eq!(repair.version, 2);
        assert!(!repair.marker, "a repair is not a frame end");
        assert!(!repair.padding, "the pacer does not pad a repair");
    }
    // The sender writes a repair from inside the pacer call of the media packet that closed its
    // group, so a repair shares the timestamp of the media packet directly before it on the wire.
    let mut last_media: Option<u32> = None;
    let mut groups = 0usize;
    for (kind, seq) in &hit.order {
        if *kind == "media" {
            last_media = hit.media_ts.get(seq).copied();
        } else {
            let repair = hit
                .repairs
                .iter()
                .find(|r| r.sequence_number == *seq)
                .expect("the repair in the order list");
            assert_eq!(
                Some(repair.timestamp),
                last_media,
                "repair {seq} does not carry the timestamp of the media packet it follows"
            );
            groups += 1;
        }
    }
    assert_eq!(
        groups,
        hit.repairs.len(),
        "every repair on the wire follows a media packet"
    );
    assert!(
        hit.repairs.iter().any(|r| r.timestamp == dropped.timestamp),
        "the withheld packet's own group is protected"
    );
    let seqs: Vec<u16> = hit.repairs.iter().map(|r| r.sequence_number).collect();
    for pair in seqs.windows(2) {
        assert_eq!(
            pair[1],
            pair[0].wrapping_add(1),
            "one continuous repair sequence space: {seqs:?}"
        );
    }
    // Go writes a repair from inside the pacer call of the media that completed its group, so the
    // first group's repairs precede the second group's media rather than trailing the whole burst.
    let first_repair = hit
        .order
        .iter()
        .position(|(kind, _)| *kind == "repair")
        .expect("a repair was written");
    let media_after = hit
        .order
        .iter()
        .skip(first_repair + 1)
        .filter(|(kind, _)| *kind == "media")
        .count();
    assert!(
        media_after > 0,
        "repairs interleave with their groups: {:?}",
        hit.order
    );
    assert!(
        hit.overhead_percent > 0,
        "the repairs that left are measured as overhead"
    );
    assert!(
        hit.percents.iter().any(|p| *p > 0),
        "the allocator reserves the overhead of the forwarded layer: {:?}",
        hit.percents
    );
    assert!(
        hit.pair_declared,
        "a live protected flow keeps its str0m pair declared"
    );
    let leaked: Vec<u8> = hit
        .stamped
        .iter()
        .copied()
        .filter(|id| hit.negotiated_mutable.contains(id) && !hit.mutable.contains(id))
        .collect();
    assert!(
        leaked.is_empty(),
        "the sender stamps {leaked:?}, which the flow protects as-is instead of as zeros (cleared {:?}, negotiated {:?})",
        hit.mutable,
        hit.negotiated_mutable
    );
    // Go freezes the negotiated transport-cc id whatever writes it, and each other id under its own
    // bandwidth-estimation gate (`pkg/sfu/downtrack.go:876-930`, `pkg/sfu/pacer/base.go:100-104`).
    // Here the writer is str0m, so the flow must cover exactly the ids this transport's send path
    // stamps: abs-send-time for an estimated stream, and the negotiated transport-cc id.
    assert_eq!(
        hit.mutable, hit.negotiated_mutable,
        "the flow protects every mutable id the sender's writer touches"
    );
    // The media packet went out before anything was cleared, as in Go's "the media is already
    // written", so the wire keeps real values and only the encoder input is zeros.
    let real = crate::flexfec_tx::RtpHeader::unmarshal(&hit.withheld).unwrap();
    let mut stamped = 0usize;
    for (id, value) in &real.extensions {
        if hit.negotiated_mutable.contains(id) {
            assert!(
                value.iter().any(|b| *b != 0),
                "extension id {id} must keep a real value on the wire, got {value:?}"
            );
            stamped += 1;
        }
    }
    assert!(
        stamped > 0,
        "the injected loss must carry a mutable extension for the zeroing to be observable: {:?}",
        real.extensions
    );

    // Recovery of the injected loss, from the bytes the subscriber really authenticated.
    assert!(
        !hit.repair_wire.is_empty(),
        "the subscriber authenticates the repair stream, so its cleartext reaches the test"
    );
    let max_media = hit.media_wire.keys().copied().max().unwrap_or(0);
    assert!(
        max_media > dropped.sequence_number,
        "media after the hole still decrypts, so the SRTP index survived the injection"
    );
    let mut store = hit.media_wire.clone();
    let mut decoder = FlexFecDecoder::new(hit.decl.repair, hit.decl.media, hit.mutable.clone());
    let mut media: Vec<u16> = store.keys().copied().collect();
    media.sort_unstable();
    let mut recovered = Vec::new();
    for seq in media {
        let wire = store[&seq].clone();
        let at = payload_at(&wire);
        recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
    }
    let mut repairs: Vec<u16> = hit.repair_wire.keys().copied().collect();
    repairs.sort_unstable();
    for seq in repairs {
        let wire = hit.repair_wire[&seq].clone();
        let at = payload_at(&wire);
        recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
    }
    let stats = decoder.stats();
    assert_eq!(
        stats.fec_packets_received as usize,
        hit.repair_wire.len(),
        "every repair on the wire reached the decoder"
    );
    assert_eq!(
        recovered.len(),
        1,
        "the withheld packet is the only loss this plan can repair (mutable {:?}, stats {stats:?})",
        hit.mutable
    );
    let want = {
        let mut raw = hit.withheld.clone();
        zero_extensions(&mut raw, &hit.mutable);
        raw
    };
    let at = payload_at(&want);
    let got = recovered[0].wire();
    assert_eq!(
        &got[..at],
        &want[..at],
        "the recovered header is the withheld header byte for byte"
    );
    assert_eq!(
        got.len(),
        hit.withheld.len() - hit.tag,
        "the recovered packet is as long as the one that was lost (tag {})",
        hit.tag
    );
    assert_eq!(recovered[0].seq, dropped.sequence_number);
    assert_eq!(stats.packets_recovered, 1);

    // The same run must feed the outgoing telemetry leg: `livekit_fec_total{direction="outgoing",
    // type="sent"}` counts the repairs that left, and `livekit_fec_bytes` their RTP payload bytes
    // (`pkg/telemetry/prometheus/packets.go:292-301`, `pkg/sfu/pacer/base.go:129-136`).
    assert_eq!(
        hit.fec_sent.packets_sent,
        hit.repair_frames.len() as u64,
        "each repair datagram that left the server is booked once"
    );
    let payload: u64 = hit
        .repair_frames
        .iter()
        .map(|(header, len)| (len - header - hit.tag) as u64)
        .sum();
    assert_eq!(
        hit.fec_sent.bytes_sent, payload,
        "the byte leg counts the payload between the header and the SRTP tag, not the datagram \
         (repairs {:?}, tag {})",
        hit.repair_frames, hit.tag
    );
}

/// A frame larger than the downlink MTU leaves the subscriber as several media packets, so Go's
/// group boundary — the RTP marker (`pkg/sfu/flexfec/encoder.go:206`) — sits inside a frame rather
/// than at a frame edge, and the repair count follows the group rounding instead of one repair per
/// packet. The withheld datagram here is a mid-frame packet, which is the loss the single-packet
/// shape cannot reach.
#[test]
fn a_multi_packet_downlink_frame_is_protected_as_one_group() {
    let hit = loopback_at(true, BIG_FRAME, 2, 4);
    assert!(
        !hit.withheld.is_empty(),
        "the mid-frame packet was injected out of the egress stream"
    );
    assert!(
        hit.group_media.len() >= 4,
        "several frames must egress: {:?}",
        hit.group_media
    );
    let dropped = crate::flexfec_tx::RtpHeader::unmarshal(&hit.withheld).unwrap();
    let hole = hit
        .group_media
        .iter()
        .position(|(ts, _)| *ts == dropped.timestamp)
        .expect("the withheld packet belongs to a frame that egressed");
    assert!(
        hit.group_media[hole].1 > 2,
        "the loss is inside the frame, not at its end: {:?}",
        hit.group_media
    );

    // Go closes a group at the marker and writes its repairs from inside that same pacer call, so
    // the outbound order is an exact alternation of `count` media packets and their repairs, frame
    // by frame (`pkg/sfu/flexfec/encoder.go:206-221`, `pkg/sfu/pacer/base.go:84-136`).
    let mut runs: Vec<(&'static str, usize)> = Vec::new();
    for (kind, _) in &hit.order {
        match runs.last_mut() {
            Some((prev, n)) if prev == kind => *n += 1,
            _ => runs.push((*kind, 1)),
        }
    }
    let media_runs: Vec<usize> = runs
        .iter()
        .filter(|(kind, _)| *kind == "media")
        .map(|(_, n)| *n)
        .collect();
    let repair_runs: Vec<usize> = runs
        .iter()
        .filter(|(kind, _)| *kind == "repair")
        .map(|(_, n)| *n)
        .collect();
    assert_eq!(
        media_runs,
        hit.group_media.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
        "each run of media packets on the wire is exactly one frame: {:?} vs {:?}",
        hit.group_media,
        hit.order
    );
    assert_eq!(
        repair_runs.len(),
        hit.group_repairs.len(),
        "every repair run follows a media run: {:?}",
        hit.order
    );
    let mut paired = 0usize;
    for (idx, (ts, count)) in hit.group_media.iter().enumerate() {
        let Some((repair_ts, repairs)) = hit.group_repairs.get(idx).copied() else {
            continue;
        };
        assert_eq!(
            repair_ts, *ts,
            "repairs are grouped in frame order: {:?} vs {:?}",
            hit.group_media, hit.group_repairs
        );
        paired += 1;
        // The last group in the list can still be open on the wire, which is exactly the case Go
        // leaves unflushed until the marker arrives (`encoder.go:206`).
        assert!(
            *count >= 3,
            "a 4 KiB sample leaves as several MTU packets per frame: {:?}",
            hit.group_media
        );
        let want = 1usize.max((count * FACTOR as usize + 128) >> 8);
        assert_eq!(
            repairs, want,
            "a {count} packet group at the HIGH preset takes {want} repairs"
        );
    }
    assert!(
        paired >= 3,
        "at least three frames must have closed their group: {:?}",
        (hit.group_media, hit.group_repairs)
    );
    let counted: usize = hit.group_media[..paired].iter().map(|(_, n)| n).sum();
    let repairs_total: usize = hit.group_repairs.iter().map(|(_, n)| n).sum();
    assert!(
        repairs_total * 2 < counted,
        "the repairs amortize over the group rather than doubling the media: \
         {repairs_total} repairs for {counted} media packets"
    );
    assert_eq!(
        hit.repairs.len(),
        repairs_total,
        "every repair counted by group is a datagram that left"
    );

    // Recovery of the mid-frame loss from the bytes the subscriber authenticated.
    let mut store = hit.media_wire.clone();
    let mut decoder = FlexFecDecoder::new(hit.decl.repair, hit.decl.media, hit.mutable.clone());
    let mut media: Vec<u16> = store.keys().copied().collect();
    media.sort_unstable();
    let mut recovered = Vec::new();
    for seq in media {
        let wire = store[&seq].clone();
        let at = payload_at(&wire);
        recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
    }
    let mut repair_seqs: Vec<u16> = hit.repair_wire.keys().copied().collect();
    repair_seqs.sort_unstable();
    for seq in repair_seqs {
        let wire = hit.repair_wire[&seq].clone();
        let at = payload_at(&wire);
        recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
    }
    assert_eq!(
        recovered.len(),
        1,
        "the single injected mid-frame loss is the only repair the subscriber needs: {:?}",
        decoder.stats()
    );
    let want = {
        let mut raw = hit.withheld.clone();
        zero_extensions(&mut raw, &hit.mutable);
        raw
    };
    let at = payload_at(&want);
    let got = recovered[0].wire();
    assert_eq!(
        &got[..at],
        &want[..at],
        "the recovered mid-frame header is the withheld header byte for byte"
    );
    assert_eq!(recovered[0].seq, dropped.sequence_number);
    assert_eq!(
        got.len(),
        hit.withheld.len() - hit.tag,
        "the recovered packet is as long as the one that was lost (tag {})",
        hit.tag
    );
}

/// `FEC_MODE_ADAPTIVE` (`pkg/sfu/downtrack_fec.go:204`) protects nothing until the peer's own
/// reception reports say there is loss: `protectionFactor` answers `(0, 0)` at zero loss
/// (`protection.go:148-152`), `adaptiveProtectionFactors` zeroes the delta factor below `lowRttNackMs`
/// (`protection.go:133-144`, and a loopback RTT is far below 20 ms), and the aggregator withholds a
/// sample until it covers `minLossSamplePackets = 20` expected packets (`loss_aggregator.go:48-75`).
/// The point graded here is the *wiring* — an authenticated RTCP block arriving on the subscriber
/// socket reaching `FecSendFlow::on_receiver_report` through `engine.drain_fec_feedback`
/// (`pkg/sfu/downtrack.go:2192-2205`, `downtrack_fec.go:249-262`) and moving both the repairs on the
/// wire and the reservation the allocator is given (`getLayeredBitrateWithFEC`,
/// `downtrack_fec.go:162-180`). The arithmetic itself is pinned by the sealed corpus in
/// `flexfec_encode.rs`, so the tail groups are graded against the factor the estimate settled on.
#[test]
fn adaptive_protection_follows_real_receiver_reports() {
    let adaptive = FecProtection { mode: 1, level: 3 };
    let opts = |drop_every: Option<usize>| LoopbackOpts {
        protection: Some(adaptive),
        frame_bytes: BIG_FRAME,
        drop_at: 0,
        drop_every,
        frames: 60,
        ticks: 12_000,
        min_groups: 0,
        full_run: true,
        frame_pace_real_ms: 20,
        flip_after: None,
        flip_to: None,
        drop_until: None,
    };
    let lossy = loopback_opts(&opts(Some(4)));
    let clean = loopback_opts(&opts(None));

    assert!(
        lossy.dropped >= 20 && clean.dropped == 0,
        "the lossy leg lost {:?} of {:?} media datagrams, the control {:?}",
        lossy.dropped,
        lossy.group_media.iter().map(|(_, n)| n).sum::<usize>(),
        clean.dropped
    );
    assert!(
        lossy.group_media.len() >= 20 && clean.group_media.len() >= 20,
        "both legs must run long enough for the aggregator: {:?} vs {:?}",
        lossy.group_media.len(),
        clean.group_media.len()
    );

    // Control: with no loss there is no sample, so no protection and nothing reserved. This is the
    // half that makes the lossy leg's repairs an effect of the reports rather than of the bind.
    assert!(
        clean
            .factors
            .iter()
            .all(|&(_, d, k, p)| (d, k, p) == (0, 0, 0)),
        "an adaptive subscriber that loses nothing stays unprotected: {:?}",
        clean.factors
    );
    assert!(
        clean.repairs.is_empty() && clean.percents == [0; 3],
        "no estimate means no repair datagram and no reservation: {:?}",
        (clean.repairs.len(), clean.percents)
    );

    // The axis fired: a real report moved the estimate off its initial zero.
    assert_eq!(
        lossy.factors.first().copied().map(|(_, d, k, p)| (d, k, p)),
        Some((0, 0, 0)),
        "the flow starts unprotected, before any report can have arrived: {:?}",
        lossy.factors
    );
    let moved = lossy
        .factors
        .iter()
        .find(|(_, _, key, _)| *key > 0)
        .expect("a lossy reception report must raise the key-frame factor");
    let (_, delta, key, percent) = *moved;
    let (last_key, last_percent) = lossy
        .factors
        .last()
        .copied()
        .map(|(_, _, k, p)| (k, p))
        .unwrap();
    assert!(
        last_key >= key && last_percent >= percent,
        "sustained loss does not lower the protection it already asked for: {:?}",
        lossy.factors
    );
    assert!(
        lossy.percents.iter().any(|p| *p > 0),
        "the allocator is told to reserve the measured adaptive overhead: {:?}",
        lossy.percents
    );

    // Every group that closed after the estimate settled carries Go's rounding of that factor, and no
    // group carries repairs before it. Frames here are all key frames, so the key factor applies.
    // `group_repairs` is keyed by timestamp and only names a group that actually egressed repairs, so
    // the unprotected prefix is read off the media groups.
    let repairs_at = |ts: u32| {
        lossy
            .group_repairs
            .iter()
            .find(|(r, _)| *r == ts)
            .map(|(_, n)| *n)
            .unwrap_or(0)
    };
    let settled = lossy
        .group_media
        .iter()
        .filter(|(ts, _)| repairs_at(*ts) > 0)
        .count();
    assert!(
        settled > 0,
        "repairs have to reach the wire once the estimate moves: {:?}",
        lossy.group_repairs
    );
    let head_unprotected = lossy
        .group_media
        .iter()
        .take_while(|(ts, _)| repairs_at(*ts) == 0)
        .count();
    assert!(
        head_unprotected > 0,
        "the first groups egress before any report is due, so they are unprotected: {:?}",
        lossy.group_repairs
    );
    assert_eq!(
        settled + head_unprotected,
        lossy.group_media.len(),
        "the estimate moves once and stays moved, so protection runs from one boundary: {:?}",
        lossy.group_repairs
    );
    let tail: Vec<(u32, usize)> = lossy
        .group_media
        .iter()
        .rev()
        .take(5)
        .rev()
        .copied()
        .collect();
    for (ts, count) in &tail {
        let want = 1usize.max((count * usize::from(last_key) + 128) >> 8);
        assert_eq!(
            repairs_at(*ts),
            want,
            "a {count} packet group at the settled key factor {last_key} takes {want} repairs"
        );
    }
    if delta > 0 {
        // Not a loopback expectation: a report whose RTT sample exceeded `lowRttNackMs` would put
        // delta protection on the wire too, so the delta factor is recorded rather than asserted.
        eprintln!("adaptive delta factor {delta} at key {last_key}");
    }
    if std::env::var_os("FLEXFEC_SEND_DEBUG").is_some() {
        eprintln!(
            "adaptive: factors={:?} dropped={} groups={:?} repairs={:?} percents={:?} clean={:?}",
            lossy.factors,
            lossy.dropped,
            lossy.group_media,
            lossy.group_repairs,
            lossy.percents,
            clean.factors
        );
    }
}

/// Enabling protection mid-stream has to read the loss the subscriber already suffered: Go aggregates
/// reception reports on the down track with no protection gate (`pkg/sfu/downtrack.go:2203`) and keeps
/// the adaptive state current in every mode so that "switching to adaptive or minimum protection starts
/// from the current loss history" (`pkg/sfu/flexfec/encoder.go:75-81`), while its `bindFEC` replaces the
/// encoder but never the aggregator (`pkg/sfu/downtrack_fec.go:31-51`, `:71-79`). A disabled subscriber
/// therefore has to be *watched* even though its repair pair is undeclared, which is the half of the
/// chain a per-piece vector corpus cannot show: raw counters, then the aggregator, then the filter, then
/// the factor, over one real DTLS session with a real `UpdateTrackSettings` between.
#[test]
fn a_disabled_flow_accumulates_the_loss_history_a_later_request_reads() {
    let adaptive = FecProtection { mode: 1, level: 3 };
    let opts = |drop_every: Option<usize>| LoopbackOpts {
        protection: None,
        frame_bytes: BIG_FRAME,
        drop_at: 0,
        drop_every,
        frames: 150,
        ticks: 9_000,
        min_groups: 0,
        full_run: true,
        frame_pace_real_ms: 20,
        flip_after: Some(90),
        flip_to: Some(adaptive),
        drop_until: Some(if drop_every.is_some() { 40 } else { 0 }),
    };
    let carried = loopback_opts(&opts(Some(4)));
    let clean = loopback_opts(&opts(None));

    let flip = carried
        .flip_tick
        .expect("the harness injected the changed request");
    assert_eq!(
        carried.flip_tick, clean.flip_tick,
        "both legs flip at the same tick, so only the earlier loss differs"
    );
    assert!(
        carried.dropped >= 20 && clean.dropped == 0,
        "the loss phase has to end before the flip: {:?} dropped vs {:?}",
        carried.dropped,
        clean.dropped
    );
    assert!(
        carried.frames > 0 && clean.frames > 0,
        "both legs keep forwarding media while unprotected: {:?} vs {:?}",
        carried.frames,
        clean.frames
    );

    // The disabled half really was disabled: no pair, so no media reached any encoder, and no repair
    // datagram left. That is what makes the counters below a *watched* stream rather than a protected
    // one, which is the whole of Go's `encoder.go:78-81` guarantee.
    assert!(
        carried
            .declared
            .iter()
            .all(|(tick, on)| *tick >= flip || !*on),
        "an unrequested flow never declares its pair: {:?}",
        carried.declared
    );
    assert!(
        carried
            .declared
            .iter()
            .any(|(tick, on)| *tick >= flip && *on),
        "the request declares the pair without renegotiating: {:?}",
        carried.declared
    );
    assert!(
        carried
            .factors
            .iter()
            .all(|(tick, d, k, p)| *tick >= flip || (*d, *k, *p) == (0, 0, 0))
            && carried.factors.iter().all(|(_, d, ..)| *d == 0),
        "no protection is asked for before the request, and a loopback RTT never earns delta protection: {:?}",
        carried.factors
    );

    // The axis fired: after the flip, the estimate the earlier reports fed shows up as protection on
    // the wire, while the same schedule with no earlier loss stays flat to the end.
    let post = |leg: &Loopback| {
        leg.factors
            .iter()
            .filter(|(tick, ..)| *tick >= flip)
            .map(|(_, _, k, p)| (*k, *p))
            .max()
            .unwrap_or((0, 0))
    };
    let (key, percent) = post(&carried);
    assert!(
        key > 0,
        "a request after a lossy phase inherits that loss: {:?}",
        carried.factors
    );
    assert_eq!(
        post(&clean),
        (0, 0),
        "the same request with no loss behind it protects nothing: {:?}",
        clean.factors
    );
    assert!(
        percent > 0 && carried.percents.iter().any(|p| *p > 0),
        "the reservation follows the inherited estimate: {:?} / {:?}",
        percent,
        carried.percents
    );
    assert!(
        !carried.repairs.is_empty(),
        "repairs reach the wire for a stream that was only losing, not yet asking: {:?}",
        carried.order.len()
    );
    assert!(
        clean.repairs.is_empty(),
        "the control leg's request protects nothing without a loss history: {:?}",
        clean.order
    );
    if std::env::var_os("FLEXFEC_SEND_DEBUG").is_some() {
        eprintln!(
            "flip@{flip}: carried={:?} declared={:?} dropped={} repairs={} percents={:?} | clean={:?}",
            carried.factors,
            carried.declared,
            carried.dropped,
            carried.repairs.len(),
            carried.percents,
            clean.factors,
        );
    }
}

/// A subscriber that never asked for protection gets no encoder traffic at all: the same plan must
/// forward media, produce zero repairs and reserve nothing
/// (`pkg/sfu/downtrack.go:1139` -> `downtrack_fec.go:59-66`).
#[test]
fn an_unprotected_subscriber_gets_media_and_no_repair_packets() {
    let hit = loopback(false);
    assert!(!hit.withheld.is_empty(), "the same loss was injected");
    assert!(
        !hit.media_wire.is_empty(),
        "the leg really forwarded media: {:?}",
        hit.order
    );
    assert!(
        hit.repairs.is_empty(),
        "nothing may be protected while the subscriber asked for none: {:?}",
        hit.order
    );
    assert_eq!(hit.overhead_percent, 0, "no repairs, no measured overhead");
    assert_eq!(
        (hit.fec_sent.packets_sent, hit.fec_sent.bytes_sent),
        (0, 0),
        "the outgoing FEC telemetry stays empty while the gate refuses protection"
    );
    assert_eq!(hit.percents, [0; 3], "the ladder reserves nothing");
    assert!(
        !hit.pair_declared,
        "an inactive flow undeclares its pair so media never reaches an encoder"
    );
    assert!(
        hit.frames > 0,
        "the unprotected leg still assembles frames, so the empty repair set is a gate and not a stall"
    );
}

/// The payload type the client of the single-PC leg names flexfec-03 on. Deliberately *not* Go's offer
/// constant: on the route where the server answers, pion keeps the offerer's type (`filterCodecs`), so
/// this is the number every repair datagram of the leg has to carry.
const CLIENT_FEC_PT: u8 = 53;

#[test]
fn fec_loss_before_first_repair_offer_seeds_the_first_encoder() {
    let now = Instant::now();
    let mut e = engine(now);
    e.cfg.rtc.flexfec.downstream_enabled = true;
    let (mut e, tid, active, mut peer, _) =
        video_bind_with_engine(e, now, false, |_, _| {}, |_, _| {});
    let mid = e.downs.get(active).unwrap().mid.unwrap();
    let t = e.transports.get_mut(&tid).unwrap();
    let ssrc = t.rtc.direct_api().stream_tx_by_mid(mid, None).unwrap().ssrc();
    let media = *ssrc;
    let report = |extended_highest, cumulative_lost| str0m::ReceiverReportCounters {
        mid, ssrc, extended_highest, cumulative_lost, rtt_ms: 40, received_at: now,
    };
    assert!(!t.fec_send_offers.contains_key(&mid));
    t.apply_fec_reports(&[report(100, 0), report(110, 2)], |_| unreachable!());
    assert!(t.fec_send.is_empty());
    assert!(t.rtc.fec_send_pair(ssrc).is_none());
    let mut change = peer.sdp_api();
    change.ice_restart(true);
    let (offer, _) = change.apply().unwrap();
    let offered = map_sections(&offer.to_sdp_string(), |id, section| {
        (id == Some(mid.to_string().as_str())).then(|| offer_names_flexfec(section, CLIENT_FEC_PT))
    });
    e.on_remote_description(tid, SdpType::Offer, offered, 2, now + Duration::from_secs(1));
    let t = &e.transports[&tid];
    assert_eq!(t.fec_send_offers[&mid].media, media);
    assert_eq!(t.fec_send[&media].loss().update(120, 3), Some(38));
}

#[test]
fn simulated_resume_keeps_negotiated_fec_sequence_until_final_detach() {
    resume_fec_sender(None);
}

#[test]
fn simulated_resume_preserves_sender_in_intervening_answer() {
    resume_fec_sender(Some(Direction::RecvOnly));
}

#[test]
fn simulated_resume_retires_cached_sender_on_inactive_offer() {
    resume_fec_sender(Some(Direction::Inactive));
}

fn resume_fec_sender(reoffer: Option<Direction>) {
    let now = Instant::now();
    let mut e = engine(now);
    e.cfg.rtc.flexfec.downstream_enabled = true;
    let (mut e, tid, active, mut peer, _) =
        video_bind_with_engine(e, now, false, |_, _| {}, |_, _| {});
    let down = e.downs.get(active).unwrap();
    let mid = down.mid.unwrap();
    let source = e.ups.get(down.up).unwrap().mid;
    let spec = down.spec.clone();
    let mut change = peer.sdp_api();
    change.ice_restart(true);
    let (offer, _) = change.apply().unwrap();
    let offered = map_sections(&offer.to_sdp_string(), |id, section| {
        (id == Some(mid.to_string().as_str())).then(|| offer_names_flexfec(section, CLIENT_FEC_PT))
    });
    e.on_remote_description(tid, SdpType::Offer, offered.clone(), 2, now);
    let t = &e.transports[&tid];
    let decl = t.fec_send_offers[&mid];
    let seed = t.fec_send[&decl.media].state();
    e.retire_publication(&spec.track_sid, false, now);
    let t = &e.transports[&tid];
    assert!(!t.fec_send.contains_key(&decl.media));
    assert_eq!(t.fec_send_offers.get(&mid), Some(&decl));
    let at = now + Duration::from_millis(100);
    if let Some(direction) = reoffer {
        let offered = map_sections(&offered, |id, section| {
            (id == Some(mid.to_string().as_str()) && direction == Direction::Inactive)
                .then(|| section.replace("a=recvonly", "a=inactive"))
        });
        let mut events = Vec::new();
        e.drain_events(&mut events);
        events.clear();
        e.on_remote_description(tid, SdpType::Offer, offered, 3, at);
        e.drain_events(&mut events);
        let section = events.iter().find_map(|event| match event {
            MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. } => answer_section(sdp, mid),
            _ => None,
        }).expect("answer for cached sender");
        if direction == Direction::Inactive {
            let t = &e.transports[&tid];
            assert!(section.contains("a=inactive"));
            assert!(!t.cached_senders.contains_key(&spec.track_sid));
            assert!(t.retired.contains(&mid));
            assert!(!t.fec_send_offers.contains_key(&mid));
            return;
        }
        assert!(section.contains(&format!("a=msid:{} {}", spec.stream_id, spec.track_sid.as_str())));
        assert!(section.contains(&format!("a=ssrc-group:FEC-FR {} {}", decl.media, decl.repair)));
        assert!(!e.transports[&tid].fec_send.contains_key(&decl.media));
    }
    e.bind_track(tid, &source.to_string(), spec.track_sid.clone(), at);
    e.subscribe(spec.clone(), at);
    assert_eq!(e.transports[&tid].fec_send[&decl.media].state(), seed);
    let di = e.down_by_key[&(spec.subscriber, spec.track_sid)];
    e.remove_down(di, at);
    let t = &e.transports[&tid];
    assert!(!t.fec_send.contains_key(&decl.media));
    assert!(!t.fec_send_offers.contains_key(&mid));
    assert!(!t.fec_send_answered.contains_key(&mid));
}

/// Rewrite a receiving video section of a client offer so it names flexfec-03, which is what a browser
/// does and what str0m cannot do for itself (it has no slot for the codec). Any line already on that
/// payload type goes first, so the section states the type once.
fn offer_names_flexfec(section: &str, pt: u8) -> String {
    let owned = |line: &str| {
        line.starts_with(&format!("a=rtpmap:{pt}"))
            || line.starts_with(&format!("a=fmtp:{pt}"))
            || line.starts_with(&format!("a=rtcp-fb:{pt}"))
    };
    let nl = if section.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    let mut lines: Vec<String> = section
        .lines()
        .filter(|line| !owned(line))
        .map(str::to_string)
        .collect();
    let head = lines
        .iter()
        .position(|line| line.starts_with("m=video"))
        .expect("a video section has an m-line");
    if !lines[head]
        .split_whitespace()
        .skip(3)
        .any(|token| token == pt.to_string())
    {
        lines[head].push(' ');
        lines[head].push_str(&pt.to_string());
    }
    lines.push(format!("a=rtpmap:{pt} flexfec-03/90000"));
    lines.push(format!("a=fmtp:{pt} repair-window=10000000"));
    let mut out = lines.join(nl);
    out.push_str(nl);
    out
}

/// The section of an SDP document that carries `mid`, as `(whole document, section)`.
fn answer_section(sdp: &str, mid: Mid) -> Option<String> {
    crate::sdp_munge::split_sections(sdp)
        .1
        .into_iter()
        .find(|section| crate::sdp_munge::section_mid(section) == Some(mid.to_string().as_str()))
        .map(str::to_string)
}

/// The single-PC (= fast-start `join_request`) downlink, where the server **answers** instead of
/// offering. `create_offer` — the only place the offer route ran — is behind a role gate that this
/// role never reaches, so the repair stream has to come out of the answer: Go registers flexfec-03 in
/// a send-side media engine (`pkg/rtc/config.go:128-133`, unioned at `pkg/rtc/transport.go:366-372`
/// because `IsSendSide` covers single-PC per `pkg/rtc/transportmanager.go:168`), pion then allocates
/// `encoding.FEC.SSRC` per video sender (`rtpsender.go:210-212`) and `addSenderSDP` writes the group
/// into an answer too (`sdp.go:477-487`). A negotiation-level assertion would not separate the answer
/// munge from the sender, so this leg watches the wire: the repair datagrams must leave on the pair the
/// *answer* named, on the client's own payload type.
#[test]
fn a_single_pc_subscriber_gets_repairs_from_the_answer_it_declared() {
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    // Downstream only, so the only reason either peer connection may negotiate the codec is the
    // send-side union this leg is about.
    engine.cfg.rtc.flexfec = FlexFec {
        upstream_enabled: false,
        downstream_enabled: true,
    };
    engine.cfg.rtc.congestion_control.enabled = false;
    engine.cfg.rtc.congestion_control.use_send_side_bwe = false;
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());

    let server_addr: std::net::SocketAddr = "127.0.0.1:9751".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9752".parse().unwrap();
    let tid = transport(&mut engine, PcRole::Single, start);
    {
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
    }

    let track = TrackSid::from("TR_single_fec");
    let subscriber = ParticipantSid::from("PA_test");
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                sid: track.clone(),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "single-src".into(),
                layers: vec![VideoLayer {
                    quality: VideoQuality::High,
                    width: 1280,
                    height: 720,
                    bitrate: 1_200_000,
                    ssrc: 0,
                    spatial_layer: 0,
                    rid: String::new(),
                    repair_ssrc: 0,
                }],
                codecs: vec![],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
                backup_codec_policy: Default::default(),
            },
        },
        start,
    );
    let mut peer = client(start);
    peer.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let pub_mid = published_mid(&offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("single-src".into()),
            None,
        );
    }));
    engine.bind_track(tid, &pub_mid.to_string(), track.clone(), start);
    let peer_pt = peer
        .writer(pub_mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Vp8)
        .unwrap()
        .pt();
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: subscriber.clone(),
            publisher: subscriber.clone(),
            track_sid: track.clone(),
            stream_id: format!("{subscriber}|{track}"),
            settings: TrackSettings {
                quality: VideoQuality::High,
                fec: Some(PROTECTION),
                ..Default::default()
            },
            adaptive_stream: false,
        },
        start,
    );

    // The subscription needs a section: the client renegotiates with a receiving video m-line that names
    // the repair codec, which is the shape a browser's offer has.
    let negotiated = start + Duration::from_millis(160);
    let mut change = peer.sdp_api();
    let requested = change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    let (pending_offer, pending) = change.apply().unwrap();
    let offered = map_sections(&pending_offer.to_sdp_string(), |mid, section| {
        (mid == Some(requested.to_string().as_str()))
            .then(|| offer_names_flexfec(section, CLIENT_FEC_PT))
    });
    engine.on_remote_description(tid, SdpType::Offer, offered.clone(), 2, negotiated);
    let mut events = Vec::new();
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
        .expect("the single PC answers its subscriber offer");
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(&answer).unwrap())
        .expect("the client takes an answer that kept its offered repair type");
    let down_mid = engine
        .downs
        .get(engine.down_by_key[&(subscriber.clone(), track.clone())])
        .unwrap()
        .mid
        .expect("the offer assigns the subscription a section");
    let section =
        answer_section(&answer, down_mid).expect("the answer keeps the subscribed section");

    assert_sender_identity(&section);
    let vp8 = section
        .lines()
        .find_map(|line| {
            let (pt, codec) = line.strip_prefix("a=rtpmap:")?.split_once(' ')?;
            codec.eq_ignore_ascii_case("VP8/90000").then_some(pt)
        })
        .unwrap();
    assert!(section.contains(&format!("a=rtcp-fb:{vp8} goog-remb")));
    assert!(!section.contains(&format!("a=rtcp-fb:{vp8} transport-cc")));
    assert!(section.contains(&format!("a=rtcp-fb:{vp8} nack")));

    // ---- the negotiation-level shape ----
    let decl = *engine.transports[&tid]
        .fec_send_offers
        .get(&down_mid)
        .expect("the answer declares a repair stream for the single-PC down track");
    assert_eq!(
        decl.pt, CLIENT_FEC_PT,
        "pion answers with the type the offerer used: {section}"
    );
    assert_eq!(
        engine.transports[&tid]
            .fec_send_answered
            .get(&down_mid)
            .copied(),
        Some(decl.pt),
        "where the server answers, its own section list is the negotiated one"
    );
    assert!(
        section.contains(&format!(
            "a=ssrc-group:FEC-FR {} {}\r\n",
            decl.media, decl.repair
        )),
        "the group must be written into the answer, not only an offer: {section}"
    );
    assert!(
        section
            .lines()
            .next()
            .expect("a section has an m-line")
            .starts_with("m=video ")
            && section
                .lines()
                .next()
                .unwrap()
                .split_whitespace()
                .any(|token| token == CLIENT_FEC_PT.to_string()),
        "the repair type joins the answered m-line: {section}"
    );
    assert!(
        section.contains(&format!("a=rtpmap:{CLIENT_FEC_PT} flexfec-03/90000")),
        "and the answered section states what it is: {section}"
    );
    let repair_lines = section
        .lines()
        .filter(|l| l.starts_with(&format!("a=ssrc:{} ", decl.repair)))
        .count();
    assert_eq!(
        repair_lines,
        section
            .lines()
            .filter(|l| l.starts_with(&format!("a=ssrc:{} ", decl.media)))
            .count(),
        "the repair stream mirrors the media's cname/msid, as pion's addSenderSDP does: {section}"
    );
    for mid in [pub_mid, requested] {
        if mid == down_mid {
            continue;
        }
        let other = answer_section(&answer, mid).unwrap_or_default();
        assert!(
            !other.contains("a=ssrc-group:FEC-FR"),
            "only a section the server sends on gets a repair stream: {other}"
        );
    }
    // str0m cannot depayload a codec it has no slot for, so this leg watches the server's wire rather
    // than the client's reconstruction; no receive-side expectation is made for the repair stream.
    assert_eq!(
        engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .rtc
            .direct_api()
            .stream_tx_by_mid(down_mid, None)
            .map(|s| *s.ssrc()),
        Some(decl.media),
        "the answer named the sender's own media SSRC"
    );

    // ---- the wire ----
    let mut egress: Vec<(u32, u8)> = Vec::new();
    let mut media_ts: Vec<u32> = Vec::new();
    let mut repair_ts: Vec<u32> = Vec::new();
    let mut repairs = 0usize;
    let mut media_count = 0usize;
    let mut frames_rx = 0usize;
    let mut frames_sent = 0usize;
    let mut pub_seq = 0u64;
    let mut declared = false;
    let mut connected = (false, false);
    for tick in 0..1500u64 {
        let now = negotiated + Duration::from_millis(tick);
        peer.handle_input(Input::Timeout(now)).unwrap();
        if peer.is_connected() && frames_sent < FRAMES && (frames_sent == 0 || tick % 40 == 0) {
            let parts = keyframe_packets(frames_sent, SMALL_FRAME, PUBLISH_PART);
            let mut api = peer.direct_api();
            for (idx, part) in parts.iter().enumerate() {
                api.stream_tx_by_mid(pub_mid, None)
                    .expect("the negotiated publisher stream")
                    .write_rtp(
                        RtpWrite::new(
                            peer_pt,
                            (u64::from(FIRST_SEQ) + pub_seq).into(),
                            MEDIA_TS * (frames_sent as u32 + 1),
                            now,
                            part.clone(),
                        )
                        .marker(idx + 1 == parts.len()),
                    );
                pub_seq += 1;
            }
            frames_sent += 1;
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(p) => engine.handle_datagram(Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: client_addr,
                    destination: server_addr,
                    data: &p.contents,
                    received_at: now,
                }),
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        for bytes in packets.0.lock().unwrap().drain(..) {
            let header = crate::flexfec_tx::RtpHeader::unmarshal(&bytes)
                .filter(|h| !(200..=215).contains(&h.payload_type));
            if let Some(header) = header {
                if !egress
                    .iter()
                    .any(|(ssrc, pt)| *ssrc == header.ssrc && *pt == header.payload_type)
                {
                    egress.push((header.ssrc, header.payload_type));
                }
                if header.ssrc == decl.repair {
                    assert_eq!(
                        header.payload_type, decl.pt,
                        "the repair stream leaves on the type the answer named"
                    );
                    repairs += 1;
                    repair_ts.push(header.timestamp);
                    // Counted, not handed over: str0m refuses to build a depacketizer for a codec it has
                    // no slot for (`vendor/str0m/src/packet/mod.rs:404`), and what this leg proves is the
                    // server's egress. The receiver-side walk lives in the dual-PC legs above.
                    continue;
                } else if header.ssrc == decl.media {
                    media_ts.push(header.timestamp);
                    media_count += 1;
                }
            }
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
            ))
            .unwrap();
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Event(Event::MediaData(data)) if data.mid == down_mid => frames_rx += 1,
                Output::Transmit(p) => engine.handle_datagram(Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: client_addr,
                    destination: server_addr,
                    data: &p.contents,
                    received_at: now,
                }),
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        declared = engine.transports[&tid]
            .rtc
            .fec_send_pair(decl.media.into())
            .is_some();
        connected = (
            peer.is_connected(),
            engine.transports[&tid].rtc.is_connected(),
        );
        if frames_sent == FRAMES && media_count >= FRAMES && repairs >= FRAMES {
            break;
        }
    }
    assert_eq!(connected, (true, true), "both sides finished the handshake");
    assert!(
        media_count >= FRAMES,
        "the downlink forwarded every frame: egress={egress:?} decl={decl:?} \
         media={media_count} repairs={repairs} sent={frames_sent} rx={frames_rx}"
    );
    assert_eq!(
        repairs, media_count,
        "a single-packet frame is one group, and Go's HIGH preset (35 %) puts exactly one repair \
         on it (max(1, (count * 89 + 128) >> 8)): {repair_ts:?} vs {media_ts:?}"
    );
    assert!(
        egress.contains(&(decl.repair, decl.pt)),
        "a single-PC subscriber that asked for protection must get repairs on the pair its \
         answer declared: egress={egress:?} decl={decl:?}"
    );
    assert!(
        frames_rx > 0,
        "the answer-declared repair stream did not stall the media path it protects"
    );
    assert!(
        repair_ts.iter().all(|ts| media_ts.contains(ts)),
        "every repair carries the timestamp of a group that left: {repair_ts:?} vs {media_ts:?}"
    );
    assert!(declared, "the answer-declared pair is what str0m holds");
    let counters = engine.transports[&tid].fec_counters();
    assert!(
        counters.packets_sent >= repairs as u64 && counters.bytes_sent > 0,
        "the repair traffic is booked by the same telemetry the exporter reads: {counters:?}"
    );
    let percents = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .fec_overhead_percents(down_mid);
    assert!(
        percents.iter().any(|p| *p > 0),
        "the protected downlink reserves overhead on the ladder: {percents:?}"
    );

    // ---- renegotiation keeps the stream it already announced ----
    // The peer does not have to take the third answer: what is under test is that the answer route
    // re-announces the pair it minted in round two instead of seeding a new sequence space.
    engine.on_remote_description(
        tid,
        SdpType::Offer,
        offered,
        3,
        negotiated + Duration::from_millis(200),
    );
    let mut again = Vec::new();
    engine.drain_events(&mut again);
    let repeated = again
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp.clone()),
            _ => None,
        })
        .expect("a renegotiation answers again");
    assert_eq!(
        engine.transports[&tid]
            .fec_send_offers
            .get(&down_mid)
            .copied(),
        Some(decl),
        "a renegotiation must not move the repair sequence space out from under the live encoder"
    );
    assert!(
        answer_section(&repeated, down_mid)
            .unwrap_or_default()
            .contains(&format!(
                "a=ssrc-group:FEC-FR {} {}\r\n",
                decl.media, decl.repair
            )),
        "and it re-announces the same pair: {repeated}"
    );

    // Renegotiate the existing track without repairs and then re-enable them.
    let plain = pending_offer.to_sdp_string();
    for (id, enabled) in [(4, false), (5, true)] {
        let offer = if enabled {
            map_sections(&plain, |mid, section| {
                (mid == Some(requested.to_string().as_str()))
                    .then(|| offer_names_flexfec(section, CLIENT_FEC_PT))
            })
        } else {
            plain.clone()
        };
        engine.on_remote_description(
            tid,
            SdpType::Offer,
            offer,
            id,
            negotiated + Duration::from_millis(300 + id as u64 * 50),
        );
        let t = &engine.transports[&tid];
        assert_eq!(t.fec_send_offers.contains_key(&down_mid), enabled);
        assert_eq!(t.fec_send_answered.contains_key(&down_mid), enabled);
        assert_eq!(t.fec_send.contains_key(&decl.media), enabled);
    }

    // The Go blank-frame pacer writes carry no FEC encoder, even while the
    // subscribed sender is still bound and configured for HIGH protection.
    let decl = engine.transports[&tid].fec_send_offers[&down_mid];
    let close_at = negotiated + Duration::from_secs(2);
    engine.handle_timeout(close_at);
    packets.0.lock().unwrap().clear();
    let before = engine.transports[&tid].fec_counters().packets_sent;
    engine.handle_command(
        MediaCommand::Unsubscribe {
            subscriber,
            track_sid: track,
            disable_blank_video: false,
        },
        close_at,
    );
    let mut blank = 0;
    let mut extra_repairs = 0;
    for tick in 0..250 {
        engine.handle_timeout(close_at + Duration::from_millis(tick));
        for bytes in packets.0.lock().unwrap().drain(..) {
            if let Some(header) = crate::flexfec_tx::RtpHeader::unmarshal(&bytes) {
                blank += usize::from(header.ssrc == decl.media);
                extra_repairs += usize::from(header.ssrc == decl.repair);
            }
        }
    }
    assert_eq!(blank, 6);
    assert_eq!(extra_repairs, 0);
    assert_eq!(engine.transports[&tid].fec_counters().packets_sent, before);
}

/// A media packet shaped like str0m's outbound write: one-byte extension block with the
/// transport-wide counter then abs-send-time, both with live values the sender stamps after
/// protection (`pkg/sfu/pacer/base.go:92-105`).
fn rtp_sample(
    ssrc: u32,
    seq: u16,
    ts: u32,
    marker: bool,
    payload: &[u8],
    abs_id: u8,
    twcc_id: u8,
) -> Vec<u8> {
    let mut wire = vec![
        0b1001_0000,
        if marker { 0x80 | 98 } else { 98 },
        (seq >> 8) as u8,
        seq as u8,
        (ts >> 24) as u8,
        (ts >> 16) as u8,
        (ts >> 8) as u8,
        ts as u8,
        (ssrc >> 24) as u8,
        (ssrc >> 16) as u8,
        (ssrc >> 8) as u8,
        ssrc as u8,
        0xbe,
        0xde,
        0,
        2,
        ((twcc_id - 1) << 4) | 1,
        0x11,
        0x22,
        ((abs_id - 1) << 4) | 2,
        0xaa,
        0xbb,
        0xcc,
        0,
    ];
    wire.extend_from_slice(payload);
    wire
}

/// Frame shape for the flow-level leg: `(name, packet count, protection level, dropped sequence)`.
const FLOW_CASES: [(&str, usize, i32, u16); 3] = [
    ("flow-keyframe", 6, 3, 102),
    ("flow-small-frame", 3, 1, 102),
    ("flow-long-frame", 12, 2, 105),
];

/// The pacer path: real flow bytes, with the cleartext of the dropped member available because
/// nothing was ever encrypted. Synthetic media is deliberate — a receiver cannot supply the bytes
/// of the packet it never got, which is what the sealed Go verify leg compares against.
fn flow_rows() -> Vec<(
    &'static str,
    FecSendCfg,
    Vec<Vec<u8>>,
    Vec<u16>,
    Vec<Vec<u8>>,
)> {
    let mut rows = Vec::new();
    for (name, packets, level, dropped) in FLOW_CASES {
        let cfg = FecSendCfg {
            media: 4_200_001,
            repair: 4_200_002,
            payload_type: OFFERED_PT,
            abs_send_time_ext_id: 4,
            twcc_ext_id: 3,
            fec_twcc_ext_id: 3,
        };
        let mut flow = FecSendFlow::new(
            cfg,
            None,
            crate::flexfec_tx::LossAggregator::default(),
            protection_from_proto(2, level),
            0,
            0,
        );
        let mut media = Vec::new();
        let mut repairs = Vec::new();
        for i in 0..packets {
            let seq = 100 + i as u16;
            let wire = rtp_sample(
                cfg.media,
                seq,
                MEDIA_TS,
                i == packets - 1,
                &(0..200u8)
                    .map(|b| b.wrapping_add(i as u8))
                    .collect::<Vec<u8>>(),
                cfg.abs_send_time_ext_id,
                cfg.twcc_ext_id,
            );
            media.push(wire.clone());
            let sample = str0m::FecSendSample {
                key_frame: i == 0,
                ssrc: cfg.media.into(),
                seq,
                wire,
            };
            repairs.extend(flow.protect(&[sample], 0, &mut FecSendStats::default()));
        }
        assert!(
            !repairs.is_empty(),
            "{name}: a protected frame must generate repairs"
        );
        assert!(
            media.iter().any(|w| payload_at(w) == 24),
            "{name}: the sample header must be the shape the flow was written for"
        );
        rows.push((name, cfg, media, vec![dropped], repairs));
    }
    rows
}

/// The flow-level half of the stage, graded by this repo's port of Go's decoder: the repairs the
/// pacer path produces rebuild the withheld member byte for byte, with the sender's mutable
/// extension values erased the way the sender protected them.
#[test]
fn flow_repairs_rebuild_the_member_the_sender_protected_as_zeros() {
    for (name, cfg, media, drops, repairs) in flow_rows() {
        let mut store: HashMap<u16, Vec<u8>> = HashMap::new();
        for wire in &media {
            store.insert(u16::from_be_bytes([wire[2], wire[3]]), wire.clone());
        }
        let dropped = drops[0];
        let mutable = vec![cfg.abs_send_time_ext_id, cfg.twcc_ext_id];
        let mut want = store[&dropped].clone();
        // A receiver erases the mutable values before comparing, which is what makes a recovered
        // packet usable rather than merely similar.
        zero_extensions(&mut want, &mutable);
        store.remove(&dropped);
        let mut decoder = FlexFecDecoder::new(cfg.repair, cfg.media, mutable);
        let mut recovered = Vec::new();
        let mut seqs: Vec<u16> = store.keys().copied().collect();
        seqs.sort_unstable();
        for seq in seqs {
            let wire = store[&seq].clone();
            let at = payload_at(&wire);
            recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
        }
        for wire in &repairs {
            let at = payload_at(wire);
            recovered.extend(decoder.decode_fec(&wire[..at], &wire[at..], &mut store));
        }
        assert_eq!(
            recovered.len(),
            1,
            "{name}: exactly the withheld member is recoverable (stats {:?})",
            decoder.stats()
        );
        assert_eq!(
            recovered[0].seq, dropped,
            "{name}: the repair describes the lost sequence number"
        );
        assert_eq!(
            recovered[0].wire(),
            want,
            "{name}: a recovered packet carries the wire of the one that was lost"
        );
    }
}

/// The pacer half of the stage, graded by the sealed Go decoder.
///
/// `media_wire` carries the bytes the *encoder* was handed, i.e. after the flow cleared the
/// mutable extensions, exactly as the pacer hands them in `pkg/sfu/pacer/base.go:100-104`. That is
/// the contract `-mode=verify` can grade: its unmasked pass demands a recovery that equals the
/// stored media byte for byte, which holds only for the group the sender actually XORed. The
/// real-value variant is the encoder corpus's job — `regression/flexfec_encode.rs` drives 59 rows
/// whose media carry live abs-send-time and transport-cc values, and the sealed encoder protects
/// them unchanged. Here the Rust-side tests pin the clearing instead:
/// `flow_repairs_rebuild_the_member_the_sender_protected_as_zeros` and the loopback's byte-exact
/// recovery of a packet whose wire values were live.
#[test]
#[ignore = "writes FLEXFEC_SEND_VERIFY_OUT for the sealed Go decoder leg"]
fn rust_send_flow_rows_for_the_go_verify_leg() {
    use std::io::Write;
    let path = std::env::var_os("FLEXFEC_SEND_VERIFY_OUT").expect("FLEXFEC_SEND_VERIFY_OUT");
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let tohex = |raw: &[u8]| raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let mut rows = 0;
    for (name, cfg, media, drops, repairs) in flow_rows() {
        let cleared: Vec<String> = media
            .iter()
            .map(|w| {
                let mut raw = w.clone();
                zero_extensions(&mut raw, &flow_mutable_ids(&cfg));
                tohex(&raw)
            })
            .collect();
        writeln!(
            out,
            "{}",
            serde_json::json!({
                "name": name,
                "media_ssrc": cfg.media,
                "fec_ssrc": cfg.repair,
                "fec_pt": cfg.payload_type,
                "mutable_ext_ids": [],
                "media_wire": cleared,
                "drops": drops,
                "repair_wire": repairs.iter().map(|w| tohex(w)).collect::<Vec<_>>(),
            })
        )
        .unwrap();
        rows += 1;
    }
    assert_eq!(rows, FLOW_CASES.len());

    // Also grade actual downlink output. Each small key frame occupies one
    // protected packet. Pick a group with both packets authenticated by the
    // subscriber so the decoder never supplies its own expected payload.
    let hit = loopback(true);
    let (seq, media, repair) = hit.order.windows(2).find_map(|pair| {
        let [("media", seq), ("repair", fec)] = pair else { return None };
        Some((*seq, hit.media_wire.get(seq)?, hit.repair_wire.get(fec)?))
    }).expect("an authenticated media and repair pair");
    let mut original = media.clone();
    zero_extensions(&mut original, &hit.mutable);
    writeln!(
        out,
        "{}",
        serde_json::json!({
            "name": "srtp-downlink-single-frame",
            "media_ssrc": hit.decl.media,
            "fec_ssrc": hit.decl.repair,
            "fec_pt": hit.decl.pt,
            "mutable_ext_ids": [],
            "media_wire": [tohex(&original)],
            "drops": [seq],
            "repair_wire": [tohex(repair)],
        })
    )
    .unwrap();
    out.sync_all().unwrap();
}

/// The extension ids the flow protects as zeros for this configuration.
fn flow_mutable_ids(cfg: &FecSendCfg) -> Vec<u8> {
    let mut ids = std::collections::BTreeSet::new();
    for id in [
        cfg.abs_send_time_ext_id,
        cfg.twcc_ext_id,
        cfg.fec_twcc_ext_id,
    ] {
        if id != 0 {
            ids.insert(id);
        }
    }
    ids.into_iter().collect()
}
