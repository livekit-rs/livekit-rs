//! FlexFEC-03 收流恢复走真实 DTLS/SRTP 管线（SPEC-0079 U1d 阶段二端到端部分）。
//!
//! 门（`rtc_core::config::FlexFec::upstream_enabled`）、协商（`sdp_munge::fec_flows`）、
//! 声明（`signaling::note_fec_pairs`）、认证旁路（str0m `handle_fec_repair_rtp`）、解码
//! （`crate::fec_flow`）和回灌（`Transport::drain_fec` → `inject_fec_recovered`）在真实传输上
//! 串起来，只有一件事能证明它们真的接上了：丢一个媒体包、送一个 repair，然后发布腿仍然组装出
//! 完整帧。同样的媒体计划在门关闭时必须完不成帧并发出 NACK——这正是 Go 的
//! `buffer_base.go:1208-1221`（恢复包以 `isRTX=true` 重新入线，`updateNACKState` 里 `nacker.Remove`）
//! 与 `:1162-1165`（PT 相等才准入）两条条款在同一条件下的可观测差别。
//!
//! repair 包由本文件按 pion `FlexEncoder03`（`interceptor@v0.1.51`
//! `pkg/flexfec/flexfec_encoder_03.go:150-241`）的线路规则从真实明文构造：XOR 的输入是
//! 发布端 `RawPacket::RtpTx` 报出的逐字节明文（含发布端自己盖的扩展），并且先按该流协商到的
//! `fecMutableExtIDs`（`buffer_base.go:392-393`，在 `:368-395` 的扩展协商循环里累积）把这些扩展的值
//! 清零——Go 的解码器要求收发两侧
//! 对可变扩展集合一致，否则恢复出来的字节不可比。恢复包逐字节的正确性由封存 Go 语料
//! （`regression/flexfec_decode.rs`，repair 输入是 pion 真编码器产出的）判定，这里断言的是管线
//! 的准入、计数、NACK 抑制与帧完整性。
//!
//! 计数口径要分清，两个引擎都是分层的：repair 在 Go 里由 `buffer.go:210-221` 转手给主缓冲的
//! `writeFEC` 后直接返回，从不进媒体 `rtpStats`；恢复包在 `buffer_base.go:1220` 以 `isRTX=true`
//! 重新入线，因此**媒体 rtpStats 会把它算作一次到达**（`:888-896`），并按 `:919-925` 记一次
//! `UpdateRepaired`。Rust 侧对应关系是：str0m 的 `packets_in` 是节点遥测，只数线路上真实到达的
//! 包（`session.rs:795` 的注入不走 `handle_rtp`，恢复包不是线路到达），而每轨的收流寄存器在
//! `inject_fec_recovered` 里经 `update_register`/`handle_rtp` 更新——这才是丢包率与帧完整性读的那
//! 一层。所以下面断言 `packets_in == MEDIA_COUNT - 1`：它证明 repair 没有被误当媒体计入线路，同时
//! 帧完整与 NACK 抑制证明寄存器确实前进了。
//!
//! 还有一个只有发布端能看见的口径：同一个丢失的序号，若由 SFU 侧 repair 恢复，Go 在
//! `buffer_base.go:919-925` 记一次 `UpdateRepaired`，回给发布者的 Receiver Report 仍然把它算作丢失；
//! 若是媒体流上晚到的真实包，`:441-456` 直接把 `packetsLost--` 补上。第三个测试用同一份协商、同一份
//! 丢包、两种到达把这条差固定住。这条充电只允许影响线路上的 RR，不能渗进
//! `MediaIngressStats::loss`（质量分读那一层），该不变式由 str0m 侧的
//! `the_charged_reception_report_does_not_reach_the_ingress_telemetry` 守住。

use super::*;
use crate::flexfec::tests::{build_fec_payload, mask0_for};
use crate::flexfec::zero_extensions;
use crate::net::Datagram;
use crate::sdp_munge::{map_sections, section_mid, split_sections};
use str0m::format::{Codec, FormatParams};
use str0m::media::Frequency;
use str0m::net::{Protocol, Receive};
use str0m::rtp::rtcp::Rtcp;
use str0m::rtp::{RawPacket, RtpWrite, SeqNo};
use str0m::{Candidate, Event, Input, Output};

/// The repair payload type of the munged offer. Deliberately not the registry number 119:
/// measured Go reuses whatever type the offerer advertised (`flexfec_answer.rs`).
const FEC_PT: u8 = 53;
const FIRST_SEQ: u16 = 10;
const REPAIR_SEQ: u16 = 40;
const MEDIA_COUNT: usize = 4;
/// The one media packet withheld from the engine, i.e. the loss under test.
const DROPPED_SEQ: u16 = FIRST_SEQ + 1;
const MEDIA_TS: u32 = 90_000;

/// One VP8 keyframe split over [`MEDIA_COUNT`] packets. Packet 1 carries the descriptor with
/// S=1/PID=0 and a payload header whose P bit is clear, so the frame is a keyframe like a real
/// publisher's; the rest are plain continuation partitions.
fn media_payloads() -> Vec<Vec<u8>> {
    (0..MEDIA_COUNT)
        .map(|i| {
            let mut payload = if i == 0 {
                vec![0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a]
            } else {
                vec![0x00]
            };
            payload.extend((0..40u8).map(|b| b.wrapping_add(i as u8 * 7)));
            payload
        })
        .collect()
}

/// The SSRC str0m wrote into a sendonly section. The pair in the group has to name the SSRC the
/// publisher really transmits with — Go's `fecPairsFromSDP` resolves the pair from the same text,
/// and the SFU routes repairs by it.
fn section_ssrc(section: &str, mid: &str) -> u32 {
    section
        .lines()
        .find_map(|line| line.strip_prefix("a=ssrc:"))
        .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("{mid} must be answered with its own ssrc"))
}

/// The real publisher offer, with the flexfec-03 declaration Go reads out of a Chrome offer.
fn munge_fec_offer(offer: &str, media_mid: &str, repair_mid: &str) -> (String, u32, u32) {
    let (_, sections) = split_sections(offer);
    let ssrc_of = |mid: &str| -> u32 {
        sections
            .iter()
            .find(|s| section_mid(s) == Some(mid))
            .map(|s| section_ssrc(s, mid))
            .unwrap_or_else(|| panic!("{mid} must be one of the offered m-lines"))
    };
    let media_ssrc = ssrc_of(media_mid);
    let repair_ssrc = ssrc_of(repair_mid);
    let text = map_sections(offer, |m, sec| {
        if m != Some(media_mid) {
            return None;
        }
        let head = sec.find("\r\n").expect("m-line is CRLF terminated");
        let mut out = String::with_capacity(sec.len() + 200);
        out.push_str(&sec[..head]);
        out.push(' ');
        out.push_str(&FEC_PT.to_string());
        out.push_str(&sec[head..]);
        out.push_str(&format!("a=rtpmap:{FEC_PT} flexfec-03/90000\r\n"));
        out.push_str(&format!("a=fmtp:{FEC_PT} repair-window=10000000\r\n"));
        out.push_str("a=rtcp-fb:* transport-cc\r\n");
        out.push_str(&format!("a=rtcp-fb:{FEC_PT} nack\r\n"));
        out.push_str(&format!(
            "a=ssrc-group:FEC-FR {media_ssrc} {repair_ssrc}\r\n"
        ));
        Some(out)
    });
    (text, media_ssrc, repair_ssrc)
}

/// How the withheld packet is filled back in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fill {
    /// The publisher's FlexFEC repair rebuilds it inside the SFU, which is the arrival the
    /// reference marks `isRTX=true` on its way into the media buffer (`buffer_base.go:1220`).
    Repair,
    OverlappingRepairs,
    ReassignedRepair,
    RepairReusedAsRtx,
    QueuedBeforeReassign,
    QueuedBeforeRepeat,
    QueuedBeforePtChange,
    FreshAfterReassign,
    RetainedPair,
    RestartedMedia,
    ReplacedReceiver,
    RejectedCodec,
    /// The packet reaches the SFU late on the media stream itself. Same wire loss, same fill, and
    /// in the reference the only case that clears the loss in the publisher's reception report.
    LateMedia,
}

/// What the same loss produces with and without the negotiation gate.
#[derive(Debug)]
struct Outcome {
    /// `FecInput::Repair` arrivals the transport decoder actually saw.
    repairs_fed: u64,
    recovered: u64,
    /// Complete publisher frames that reached the media engine.
    frames: u64,
    /// NACKs the engine sent for the publication.
    nacks: u64,
    flows_declared: usize,
    media_packets_in: u64,
    mutable_ids: Vec<u8>,
    repair_pt: u8,
    /// The pair the offer declared, and the repair SSRC the flow resolved it to.
    repair_ssrc: u32,
    flow_repair: Option<u32>,
    /// Reception reports the publisher received for its own media SSRC, and the last one's
    /// `(fraction_lost, packets_lost)`.
    rr_seen: u64,
    rr_final: Option<(u8, u32)>,
}

fn recovery_case(gate: bool, fill: Fill) -> Outcome {
    run_recovery(gate, fill, false)
}

fn run_recovery(gate: bool, fill: Fill, request_report: bool) -> Outcome {
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    engine.cfg.rtc.flexfec = FlexFec {
        upstream_enabled: gate,
        downstream_enabled: false,
    };
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9611".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9612".parse().unwrap();

    let mut client = {
        let mut config = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_raw_packets(true);
        // The publisher stack has to know the repair type it sends. pion gets it from the
        // flexfec-03 registration in the media engine; str0m has no such codec, so the test
        // registers the type the way a publisher's own codec table would.
        config.codec_config().add_config(
            str0m::media::Pt::from(FEC_PT),
            None,
            Codec::Unknown,
            Frequency::NINETY_KHZ,
            None,
            FormatParams::default(),
        );
        config.build(start)
    };
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());

    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);

    let mut change = client.sdp_api();
    let mid_media = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    // The repair rides its own m-line because str0m keeps one tx stream per (mid, rid):
    // `stream_tx_by_midrid` is a `find` over the stream map, so a second SSRC on the media m-line
    // — the shape a bundled Chrome publisher uses — cannot be polled reliably. Routing at the SFU
    // is SSRC-keyed in both engines, so the declared pair still resolves. See the stage-3 note in
    // the round report.
    let mid_repair = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, pending) = change.apply().unwrap();
    let (text, media_ssrc, repair_ssrc) = munge_fec_offer(
        &offer.to_sdp_string(),
        &mid_media.to_string(),
        &mid_repair.to_string(),
    );
    assert_ne!(media_ssrc, repair_ssrc, "a pair needs two distinct sources");

    engine.on_remote_description(tid, SdpType::Offer, text.clone(), 1, start);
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
        .expect("the server answers the publisher offer");
    if gate {
        let media = mid_media.to_string();
        let sections = split_sections(&answer).1;
        let section = sections.iter().find(|s| section_mid(s) == Some(media.as_str())).unwrap();
        let prefix = format!("a=rtcp-fb:{FEC_PT} ");
        let feedback: Vec<_> = section.lines().filter_map(|l| l.strip_prefix(&prefix)).collect();
        assert_eq!(feedback, ["transport-cc"]);
    }
    client
        .sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(&answer).unwrap())
        .unwrap();
    let reassign = |engine: &mut MediaEngine| {
        let other = (1u32..).find(|id| *id != media_ssrc && *id != repair_ssrc).unwrap();
        let moved = text.replace(
            &format!("FEC-FR {media_ssrc} {repair_ssrc}"),
            &format!("FEC-FR {other} {repair_ssrc}"),
        );
        engine.note_fec_pairs(tid, &moved, gate);
        assert_eq!(engine.transports[&tid].fec_pairs[&repair_ssrc], other);
    };
    if fill == Fill::FreshAfterReassign {
        reassign(&mut engine);
        engine.note_fec_pairs(tid, &text, gate);
        assert_eq!(engine.transports[&tid].fec_flows.len(), 1);
    }
    if fill == Fill::RetainedPair {
        // The factory still knows the pair when the media receiver binds later.
        let rejected = text.replace("flexfec-03/90000", "flexfec-03/45000");
        engine.note_fec_pairs(tid, &rejected, gate);
        assert!(engine.transports[&tid].fec_flows.is_empty());
        let section = split_sections(&text).1.into_iter()
            .find(|s| section_mid(s) == Some(mid_media.to_string().as_str()))
            .unwrap()
            .replace(&format!("a=ssrc-group:FEC-FR {media_ssrc} {repair_ssrc}\r\n"), "");
        assert!(!section.contains("FEC-FR"));
        engine.note_fec_pairs(tid, &format!("v=0\r\n{section}"), gate);
    }
    let flows_declared = engine.transports[&tid].fec_flows.len();
    let flow = engine.transports[&tid].fec_flows.get(&media_ssrc);
    let mutable_ids: Vec<u8> = flow
        .map(|f| f.cfg().mutable_ext_ids.clone())
        .unwrap_or_default();
    let repair_pt = flow.map(|f| f.cfg().payload_type).unwrap_or(0);
    let flow_repair = flow.map(|f| f.cfg().repair);
    let sid = TrackSid::from("TR_fec");
    engine.bind_track(tid, &mid_media.to_string(), sid.clone(), start);

    let payloads = media_payloads();
    let pt = client
        .writer(mid_media)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Vp8)
        .unwrap()
        .pt();

    // Plaintext of every media packet the publisher put on the wire, in send order. This is the
    // same byte string Go's packet bucket holds (`buffer_base.go:1086-1101` reads it back for
    // the XOR), which is why the withheld packet can still take part in the repair.
    let mut media_wire: Vec<Vec<u8>> = Vec::new();
    let mut frames = 0u64;
    let mut registered = false;
    let mut sent = false;
    let mut repair_sent = false;
    let mut dropped = 0usize;
    let mut late: Option<Vec<u8>> = None;
    let mut late_delivered = false;
    let mut rr_seen = 0u64;
    let mut rr_final: Option<(u8, u32)> = None;

    for tick in 0..800u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected() && !sent {
            client.direct_api().set_send_transport_cc(true);
            {
                let mut api = client.direct_api();
                let stream = api
                    .stream_tx_by_mid(mid_media, None)
                    .expect("the negotiated publisher stream");
                for (i, payload) in payloads.iter().enumerate() {
                    let seq = SeqNo::from(u64::from(FIRST_SEQ) + i as u64);
                    stream.write_rtp(
                        RtpWrite::new(pt, seq, MEDIA_TS, now, payload.clone())
                            .marker(i == payloads.len() - 1),
                    );
                }
            }
            sent = true;
        }
        // Go checks the one-second RR deadline on packet arrival. Start the
        // next frame after recovery so both legs take a non-empty snapshot.
        if request_report && tick == 300 {
            assert!(repair_sent || late_delivered);
            let seq = SeqNo::from(u64::from(FIRST_SEQ) + MEDIA_COUNT as u64);
            client.direct_api().stream_tx_by_mid(mid_media, None).unwrap().write_rtp(
                RtpWrite::new(pt, seq, MEDIA_TS + 270_000, now, payloads[0].clone()),
            );
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(packet) => {
                    let wire = &packet.contents;
                    let is_media = wire.len() > 12
                        && wire[0] >> 6 == 2
                        && u32::from_be_bytes(wire[8..12].try_into().unwrap()) == media_ssrc;
                    let seq = is_media.then(|| u16::from_be_bytes(wire[2..4].try_into().unwrap()));
                    if seq == Some(DROPPED_SEQ)
                        || (fill == Fill::OverlappingRepairs && seq == Some(DROPPED_SEQ + 1))
                    {
                        dropped += 1;
                        if matches!(fill, Fill::LateMedia) {
                            // Withheld on this pass, re-offered once the tail is in.
                            late = Some(wire.to_vec());
                        }
                        continue; // The single loss under test.
                    }
                    if seq == Some(FIRST_SEQ)
                        && matches!(fill, Fill::QueuedBeforeReassign | Fill::QueuedBeforeRepeat | Fill::QueuedBeforePtChange)
                    {
                        // Renegotiate after authentication but before the engine
                        // consumes the primary packet from the old decoder epoch.
                        let t = engine.transports.get_mut(&tid).unwrap();
                        t.rtc.handle_input(Input::Receive(
                            now,
                            Receive::new(Protocol::Udp, client_addr, server_addr, wire).unwrap(),
                        )).unwrap();
                        if fill == Fill::QueuedBeforeReassign {
                            reassign(&mut engine);
                        } else if fill == Fill::QueuedBeforePtChange {
                            t.rtc.set_fec_pair(repair_ssrc.into(), media_ssrc.into(), (FEC_PT + 1).into());
                        }
                        engine.note_fec_pairs(tid, &text, gate);
                        engine.transports.get_mut(&tid).unwrap().drain_fec(now);
                        continue;
                    }
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: wire,
                        received_at: now,
                    });
                }
                Output::Event(Event::RawPacket(packet)) => match &*packet {
                    RawPacket::RtpTx(header, raw) => {
                        if *header.ssrc == media_ssrc
                            && u16::from(header.sequence_number) >= FIRST_SEQ
                        {
                            media_wire.push(raw.clone());
                        }
                    }
                    // The reception report the SFU puts on the wire back to this publisher, read
                    // exactly as the publisher's own stack reads it.
                    RawPacket::RtcpRx(Rtcp::ReceiverReport(report)) => {
                        for block in report.reports.iter() {
                            if *block.ssrc == media_ssrc {
                                rr_seen += 1;
                                rr_final = Some((block.fraction_lost, block.packets_lost));
                            }
                        }
                    }
                    _ => {}
                },
                Output::Timeout(_) => break,
                _ => {}
            }
        }

        if fill != Fill::LateMedia && sent && !repair_sent && media_wire.len() == MEDIA_COUNT {
            // Only an uninterrupted pair may use the earlier media.
            if fill == Fill::ReassignedRepair {
                reassign(&mut engine);
            } else if fill == Fill::RepairReusedAsRtx {
                let reused = text.replace(
                    &format!("FEC-FR {media_ssrc} {repair_ssrc}"),
                    &format!("FID {media_ssrc} {repair_ssrc}"),
                );
                engine.note_fec_pairs(tid, &reused, gate);
            } else if fill == Fill::ReplacedReceiver {
                let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
                assert!(rtc.direct_api().remove_stream_rx(media_ssrc.into()));
                rtc.direct_api().expect_stream_rx(media_ssrc.into(), None, mid_media, None);
            } else if fill == Fill::RestartedMedia {
                engine.transports.get_mut(&tid).unwrap().rtc.direct_api()
                    .restart_receive_traffic(mid_media);
            }
            if fill == Fill::RejectedCodec {
                let rejected = text.replace("flexfec-03/90000", "flexfec-03/45000");
                engine.note_fec_pairs(tid, &rejected, gate);
                assert_eq!(engine.transports[&tid].fec_pairs[&repair_ssrc], media_ssrc);
            } else if fill != Fill::RetainedPair {
                engine.note_fec_pairs(tid, &text, gate);
            }
            let mut members: Vec<Vec<u8>> = media_wire
                .iter()
                .map(|raw| {
                    let mut cleared = raw.clone();
                    zero_extensions(&mut cleared, &mutable_ids);
                    cleared
                })
                .collect();
            members.sort_by_key(|raw| u16::from_be_bytes([raw[2], raw[3]]));
            let refs: Vec<&[u8]> = members.iter().map(Vec::as_slice).collect();
            // The second repair can only fill packet 12 if the first restored 11.
            let groups: &[usize] = if fill == Fill::OverlappingRepairs {
                &[2, MEDIA_COUNT]
            } else {
                &[MEDIA_COUNT]
            };
            for (index, &count) in groups.iter().enumerate() {
                let fec = build_fec_payload(&refs[..count], FIRST_SEQ, mask0_for(count), 0, 0, media_ssrc);
                client
                    .direct_api()
                    .stream_tx_by_mid(mid_repair, None)
                    .expect("the negotiated repair stream")
                    .write_rtp(RtpWrite::new(
                        str0m::media::Pt::from(FEC_PT),
                        SeqNo::from(u64::from(REPAIR_SEQ) + index as u64),
                        MEDIA_TS,
                        now,
                        fec,
                    ));
            }
            repair_sent = true;
        }

        // The late media arrival is offered once the frame is known-incomplete, so the reception
        // reports bracket it the way the repair leg's bracket the recovery.
        if matches!(fill, Fill::LateMedia)
            && sent
            && media_wire.len() == MEDIA_COUNT
            && let Some(data) = late.take()
        {
            engine.handle_datagram(Datagram {
                transport: tid,
                proto: Proto::Udp,
                source: client_addr,
                destination: server_addr,
                data: &data,
                received_at: now,
            });
            late_delivered = true;
        }

        engine.handle_timeout(now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        for event in events {
            match event {
                MediaEvent::PublicationRtpRegistered { track_sid, .. } => {
                    assert_eq!(track_sid, sid, "the bound publication registers itself");
                    registered = true;
                }
                MediaEvent::TrackMediaStarted { .. } => frames += 1,
                _ => {}
            }
        }

        let outgoing: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for (destination, bytes) in outgoing {
            assert_eq!(destination, client_addr);
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
    }

    let t = &engine.transports[&tid];
    assert!(registered, "the publication must register its RTP");
    match fill {
        Fill::Repair | Fill::RetainedPair | Fill::OverlappingRepairs | Fill::ReassignedRepair | Fill::RepairReusedAsRtx
        | Fill::QueuedBeforeReassign | Fill::QueuedBeforeRepeat | Fill::QueuedBeforePtChange
        | Fill::FreshAfterReassign | Fill::RestartedMedia | Fill::ReplacedReceiver | Fill::RejectedCodec => {
            assert!(repair_sent, "the publisher must have queued its repair");
        }
        Fill::LateMedia => {
            assert!(
                late_delivered,
                "the withheld packet must reach the SFU late"
            )
        }
    }
    assert_eq!(
        dropped,
        if fill == Fill::OverlappingRepairs { 2 } else { 1 },
        "unexpected number of withheld packets"
    );
    assert_eq!(
        media_wire.len(),
        MEDIA_COUNT + usize::from(request_report),
        "the publisher must report every media packet it sent"
    );
    Outcome {
        repairs_fed: t.fec_stats.fec_packets_received,
        recovered: t.fec_stats.packets_recovered,
        frames,
        nacks: engine.stats().nacks_incoming,
        flows_declared,
        media_packets_in: t.rtc.media_traffic_stats().packets_in,
        mutable_ids,
        repair_pt,
        repair_ssrc,
        flow_repair,
        rr_seen,
        rr_final,
    }
}

#[test]
fn retained_pair_resolves_the_codec_when_the_receiver_binds_later() {
    let hit = recovery_case(true, Fill::RetainedPair);
    assert_eq!(hit.flows_declared, 1);
    assert_eq!(hit.flow_repair, Some(hit.repair_ssrc));
    assert_eq!(hit.recovered, 1);
}

#[test]
fn fec_rebind_rejects_repairs_when_the_redeclared_codec_is_not_accepted() {
    let hit = recovery_case(true, Fill::RejectedCodec);
    assert_eq!(hit.flows_declared, 1);
    assert_eq!(hit.repairs_fed, 0);
    assert_eq!(hit.recovered, 0);
}

#[test]
fn fec_rebind_does_not_recover_from_retired_media() {
    for fill in [
        Fill::RestartedMedia,
        Fill::ReplacedReceiver,
        Fill::ReassignedRepair,
        Fill::RepairReusedAsRtx,
        Fill::QueuedBeforeReassign,
        Fill::QueuedBeforePtChange,
    ] {
        let hit = recovery_case(true, fill);
        assert_eq!(hit.repairs_fed, 1, "{fill:?}");
        assert_eq!(hit.recovered, 0, "{fill:?}");
    }
    assert_eq!(recovery_case(true, Fill::QueuedBeforeRepeat).recovered, 1);
    let fresh = recovery_case(true, Fill::FreshAfterReassign);
    assert_eq!(fresh.repairs_fed, 1);
    assert_eq!(fresh.recovered, 1);
}

#[test]
fn a_declared_pair_recovers_the_lost_packet_on_the_real_transport() {
    let hit = recovery_case(true, Fill::Repair);
    // Negotiation: the pair became a live flow whose mutable-id list came out of the offer.
    assert_eq!(
        hit.flows_declared, 1,
        "one declared pair must become one flow"
    );
    assert_eq!(
        hit.mutable_ids,
        vec![3],
        "the flow takes its mutable ids from the negotiated extension map"
    );
    assert_eq!(
        hit.repair_pt, FEC_PT,
        "the flow admits the advertised repair type"
    );
    assert_eq!(
        hit.flow_repair,
        Some(hit.repair_ssrc),
        "the flow keyed by the media SSRC must name the repair SSRC the pair declared"
    );
    // Recovery: the repair was authenticated, admitted by payload type, and rebuilt a packet.
    assert_eq!(
        hit.repairs_fed, 1,
        "the repair stream must reach the decoder"
    );
    assert_eq!(
        hit.recovered, 1,
        "the repair must recover the withheld packet"
    );
    // Media: without the recovery the frame is incomplete, so this is the clause under test.
    assert_eq!(
        hit.frames, 1,
        "the recovered packet must complete the frame"
    );
    assert_eq!(
        hit.nacks, 0,
        "a sequence number recovered before the RTCP build never enters the NACK list"
    );
    assert_eq!(
        hit.media_packets_in,
        MEDIA_COUNT as u64 - 1,
        "only real arrivals are ingress media: neither the repair nor the recovery is one"
    );
}

#[test]
fn without_the_gate_the_same_loss_is_nacked_and_the_repair_is_not_admitted() {
    let miss = recovery_case(false, Fill::Repair);
    assert_eq!(
        miss.flows_declared, 0,
        "a closed gate must not create a decoder"
    );
    assert_eq!(
        miss.repairs_fed, 0,
        "an undeclared repair stream must not feed anything"
    );
    assert_eq!(miss.recovered, 0);
    assert_eq!(
        miss.flow_repair, None,
        "a closed gate has no pair to resolve"
    );
    assert_eq!(
        miss.media_packets_in,
        MEDIA_COUNT as u64 - 1,
        "the undeclared repair must not reach media accounting either"
    );
    assert_eq!(
        miss.frames, 0,
        "the hole is only closable by the repair the gate refuses to admit"
    );
    assert!(
        miss.nacks >= 1,
        "the hole must drive an upstream NACK, which the recovery removes"
    );
}

#[test]
fn the_publishers_reception_report_keeps_the_recovered_packet_lost() {
    // The reference charges a repair-filled hole to `packetsRepaired` and keeps it lost in the
    // reception report it sends back to the publisher (`buffer_base.go:919-925`), while the same
    // sequence number arriving late on the media stream clears the loss (`:441-456`). Both legs
    // below negotiate flexfec-03, lose packet 11 and get it back, so the arrival kind is the only
    // difference and the publisher-side report is the observable.
    let repaired = run_recovery(true, Fill::Repair, true);
    let late = run_recovery(true, Fill::LateMedia, true);

    assert!(
        repaired.rr_seen >= 1 && late.rr_seen >= 1,
        "the SFU must answer the publisher with a reception report: {:?} vs {:?}",
        repaired.rr_seen,
        late.rr_seen
    );
    assert_eq!(
        repaired.recovered, 1,
        "the graded leg is only meaningful if the recovery happened"
    );
    assert_eq!(
        late.recovered, 0,
        "the late leg sends no repair, so there is nothing to recover"
    );
    assert_eq!(late.frames, 1, "the late arrival still completes the frame");
    assert_eq!(
        late.rr_final.map(|r| r.1),
        Some(0),
        "a media arrival fills the loss the report had counted"
    );
    assert_eq!(
        repaired.rr_final.map(|r| r.1),
        Some(1),
        "an SFU-side recovery stays lost to the publisher, which is the caliber that keeps its \
         own loss view ahead of the repair"
    );
}

#[test]
fn a_later_repair_can_use_an_earlier_recovered_media_packet() {
    let hit = recovery_case(true, Fill::OverlappingRepairs);
    assert_eq!(hit.repairs_fed, 2);
    assert_eq!(hit.recovered, 2);
    assert_eq!(hit.frames, 1);
    assert_eq!(hit.nacks, 0);
    assert_eq!(hit.media_packets_in, MEDIA_COUNT as u64 - 2);
}

#[test]
fn fec_receiver_retirement_resets_only_the_retired_decoder() {
    let mut rtc = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .build(Instant::now());
    let mid = str0m::media::Mid::from("video");
    rtc.direct_api().declare_media(mid, str0m::media::MediaKind::Video);
    let attach = |rtc: &mut Rtc, id: u32| {
        rtc.direct_api().expect_stream_rx(id.into(), None, mid, None);
        rtc.set_fec_pair((id + 100).into(), id.into(), FEC_PT.into());
    };
    attach(&mut rtc, 101);
    assert!(!rtc.direct_api().remove_stream_rx(102.into()));
    assert!(rtc.take_fec_inputs().is_empty());
    assert!(rtc.direct_api().remove_stream_rx(101.into()));
    assert!(matches!(rtc.take_fec_inputs().as_slice(),
        [str0m::FecInput::Reset { ssrc }] if **ssrc == 101));
    attach(&mut rtc, 101);
    rtc.direct_api().restart_receive_traffic(mid);
    rtc.direct_api().remove_media(mid);
    assert!(matches!(rtc.take_fec_inputs().as_slice(),
        [str0m::FecInput::Reset { ssrc }] if **ssrc == 101));
}
