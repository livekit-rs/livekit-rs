//! Executable state-machine regressions using real str0m offer/answer objects.
use std::time::{Duration, Instant};

use rtc_core::config::{
    AudioConfig, CongestionControl, Filter, FlexFec, NodeIp, PliThrottle, RtcConfig, UdpMode,
    VideoConfig,
};
use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
use rtc_core::media_api::{DataKind, MediaEvent, PcRole, TransportSpec};
use rtc_core::model::CodecSpec;
use rtc_core::session::SdpType;
use str0m::Rtc;
use str0m::change::SdpAnswer;
use str0m::media::{Direction, MediaKind, Mid};

use crate::engine::{MediaEngine, MediaEngineConfig};
use crate::net::{IceCredentials, PacketOut, Proto};
use crate::transport::ChannelEntry;

struct Discard;
impl PacketOut for Discard {
    fn send(&self, _: Proto, _: std::net::SocketAddr, _: std::net::SocketAddr, _: &[u8]) {}
}

fn engine(now: Instant) -> MediaEngine {
    engine_with_audio_interval(now, Duration::from_millis(500))
}

#[test]
fn max_layer_change_filters_backup_until_regression() {
    use rtc_core::model::TrackCodec;
    let now = Instant::now();
    let mut engine = engine(now);
    let mut up = crate::uptrack::svc_tests::track(now);
    up.spec.codecs = ["video/VP8", "video/VP9"].map(|mime| TrackCodec {
        mime_type: mime.into(),
        mid: String::new(),
        cid: String::new(),
        sdp_cid: String::new(),
        layers: vec![],
        layer_mode: Default::default(),
    }).to_vec();
    let sid = up.sid.clone();
    up.observe_frame(0, None, now);
    let index = engine.ups.insert(up);
    engine.poll_stream_trackers(now);
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(events.is_empty());
    engine.codec_receivers.entry(sid.clone()).or_default().target_received = true;
    let later = now + Duration::from_secs(30);
    engine.poll_stream_trackers(later);
    engine.ups.get_mut(index).unwrap().observe_frame(0, None, later);
    engine.poll_stream_trackers(later);
    engine.poll_stream_trackers(later);
    engine.drain_events(&mut events);
    assert!(matches!(
        events.as_slice(),
        [MediaEvent::MaxAvailableLayerChanged { spatial: -1, .. },
         MediaEvent::MaxAvailableLayerChanged { spatial: 0, track_sid, .. }]
            if track_sid == &sid
    ));
}

fn engine_with_audio_interval(now: Instant, interval: Duration) -> MediaEngine {
    MediaEngine::new(
        MediaEngineConfig {
            rtc: RtcConfig {
                ice_acceptance_min_waits: [
                    Duration::ZERO,
                    Duration::from_millis(500),
                    Duration::from_secs(1),
                    Duration::from_secs(2),
                ],
                forward_stats: None,
                udp: UdpMode::Disabled,
                tcp_port: None,
                node_ip: NodeIp::default(),
                use_node_ip_mapping: false,
                advertise_internal_ip: false,
                stun_servers: vec![],
                turn_servers: vec![],
                use_ice_lite: true,
                force_tcp: false,
                use_stun_port_as_ice: false,
                use_external_ip: false,
                skip_external_ip_validation: false,
                external_ip_retries: 0,
                external_ip_retry_interval: Duration::ZERO,
                external_ip_stun_timeout: Duration::ZERO,
                external_ip_validation_timeout: Duration::ZERO,
                external_ip_only: false,
                batch_write_size: 0,
                batch_write_interval: Duration::ZERO,
                media_batch_io_enabled: false,
                interfaces: Filter::default(),
                ips: Filter::default(),
                enable_loopback_candidate: false,
                use_mdns: false,
                enable_warp: false,
                enable_rtp_stream_restart_detection: false,
                data_channel_slow_threshold: 0,
                data_channel_max_buffered_amount: 0,
                data_channel_lossy_target_latency: rtc_core::config::PolicyDuration::from_nanos(0),
                data_track_target_latency: rtc_core::config::PolicyDuration::from_millis(100),
                sctp: Default::default(),
                packet_buffer_size_video: 500,
                packet_buffer_size_audio: 200,
                rtx_budget: rtc_core::config::RtxBudget::default(),
                pli_throttle: PliThrottle {
                    low: Duration::from_millis(500),
                    mid: Duration::from_millis(500),
                    high: Duration::from_millis(500),
                },
                congestion_control: CongestionControl {
                    enabled: true,
                    // Upstream production default (`pkg/config/config.go:584 AllowPause: false`).
                    // With the Go allocation authority a cold transport has committed nothing,
                    // so `allow_pause: true` would pause every managed track until a probe
                    // cluster commits capacity; the pause branch has its own vector.
                    allow_pause: false,
                    use_send_side_bwe: true,
                    ..CongestionControl::default()
                },
                flexfec: FlexFec::default(),
                allow_tcp_fallback: true,
                tcp_fallback_rtt_threshold: 0,
                allow_udp_unstable_fallback: false,
                reconnect_on_publication_error: false,
                reconnect_on_subscription_error: false,
                reconnect_on_data_channel_error: false,
            },
            audio: AudioConfig {
                active_level: 35,
                min_percentile: 40,
                update_interval: interval,
                smooth_intervals: 2,
                active_red_encoding: false,
            },
            video: VideoConfig {
                codec_regression_threshold: 5,
                dynacast_pause_delay: Duration::from_secs(5),
                bitrate_report: Default::default(),
                stream_trackers: Default::default(),
            },
            enabled_codecs: vec![CodecSpec {
                mime: "audio/opus".into(),
                fmtp_line: String::new(),
            }],
            playout_delay: None,
            sif_trailer: vec![],
        },
        Box::new(Discard),
        now,
    )
    .unwrap()
}

fn transport_spec(tid: TransportId, role: PcRole) -> TransportSpec {
    TransportSpec {
        ice_preference: Default::default(),
        one_shot: false,
        id: tid,
        participant: ParticipantSid::from("PA_test"),
        role,
        ice_lite: true,
        server_data_channels: false,
        enable_data_tracks: true,
        primary: true,
        client_supports_red: false,
        fire_track_by_rtp: false,
        codec_restrictions: Default::default(),
        answer_dtls_role_server: true,
        trims_publisher_answer_codecs: false,
        codec_switch_requires_renegotiation: false,
        disable_playout_delay: false,
        // `pkg/config/config.go: AllowPause` defaults to false, and the
        // production path builds this spec from that config
        // (`rtc_core::config::RoomPolicy::from`); pause has its own vectors.
        allow_pause: false,
    }
}

fn transport(engine: &mut MediaEngine, role: PcRole, now: Instant) -> TransportId {
    let tid = TransportId::next();
    engine.create_transport(
        transport_spec(tid, role),
        IceCredentials::random(),
        vec![],
        now,
    );
    tid
}

fn client(now: Instant) -> Rtc {
    Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .build(now)
}

fn offer(
    engine: &mut MediaEngine,
    client: &mut Rtc,
    tid: TransportId,
    now: Instant,
    edit: impl FnOnce(&mut str0m::change::SdpApi<'_>),
) -> Vec<MediaEvent> {
    offer_with_sdp(engine, client, tid, now, edit, |sdp| sdp)
}

fn offer_with_sdp(
    engine: &mut MediaEngine,
    client: &mut Rtc,
    tid: TransportId,
    now: Instant,
    edit: impl FnOnce(&mut str0m::change::SdpApi<'_>),
    rewrite: impl FnOnce(String) -> String,
) -> Vec<MediaEvent> {
    let mut change = client.sdp_api();
    edit(&mut change);
    let (offer, pending) = change.apply().unwrap();
    engine.on_remote_description(tid, SdpType::Offer, rewrite(offer.to_sdp_string()), 1, now);
    let mut events = vec![];
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp),
            _ => None,
        })
        .expect("server answers a real client offer");
    client
        .sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
    events
}

#[test]
fn server_reflexive_trickle_finishes_only_the_current_generation() {
    fn candidates(events: &[MediaEvent]) -> Vec<(&str, bool)> {
        events
            .iter()
            .filter_map(|event| match event {
                MediaEvent::LocalCandidate {
                    candidate, last, ..
                } => Some((candidate.candidate.as_str(), *last)),
                _ => None,
            })
            .collect()
    }

    let now = Instant::now();
    let mut engine = engine(now);
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Single);
    spec.ice_lite = false;
    let creds = IceCredentials::random();
    let old_ufrag = creds.ufrag.clone();
    let hosts = ["127.0.0.1:9001", "127.0.0.1:9002"].map(|address| {
        let address = address.parse().unwrap();
        crate::LocalCandidate {
            proto: Proto::Udp,
            addr: address,
            base: address,
        }
    });
    engine.create_transport_with_srflx(spec, creds, Vec::from(hosts), true, now);
    let mut peer = client(now);
    let initial = offer(&mut engine, &mut peer, tid, now, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });
    let hosts = candidates(&initial);
    assert_eq!(hosts.len(), 1);
    assert!(hosts[0].0.contains("9001 typ host") && !hosts[0].1);

    let mapped = "203.0.113.2:9004".parse().unwrap();
    let base = "127.0.0.1:9003".parse().unwrap();
    engine.complete_srflx(tid, &old_ufrag, [(mapped, base)], now);
    let mut completion = vec![];
    engine.drain_events(&mut completion);
    let completed = candidates(&completion);
    assert_eq!(completed.len(), 2);
    assert!(completed[0].0.contains("9002 typ host") && !completed[0].1);
    assert!(
        completed[1]
            .0
            .contains("1694498815 203.0.113.2 9004 typ srflx raddr 127.0.0.1 rport 9003")
    );
    assert!(completed[1].1);

    let restart = offer(&mut engine, &mut peer, tid, now, |change| {
        change.ice_restart(true);
    });
    let new_ufrag = engine.transports[&tid].ufrag.clone();
    assert_ne!(old_ufrag, new_ufrag);
    let restarting = candidates(&restart);
    assert_eq!(restarting.len(), 1);
    assert!(restarting[0].0.contains("9001 typ host") && !restarting[0].1);
    assert!(restarting[0].0.ends_with(&new_ufrag));

    engine.complete_srflx(tid, &old_ufrag, [(mapped, base)], now);
    completion.clear();
    engine.drain_events(&mut completion);
    assert!(candidates(&completion).is_empty());
    engine.complete_srflx(tid, &new_ufrag, [], now);
    engine.drain_events(&mut completion);
    let failed_gather = candidates(&completion);
    assert_eq!(failed_gather.len(), 1);
    assert!(failed_gather[0].0.contains("9002 typ host") && failed_gather[0].1);
    assert!(failed_gather[0].0.ends_with(&new_ufrag));
}

fn published_mid(events: &[MediaEvent]) -> Mid {
    events
        .iter()
        .find_map(|e| match e {
            MediaEvent::RemoteMediaAdded(m) => Some(Mid::from(m.mid.as_str())),
            _ => None,
        })
        .expect("remote publication discovered")
}

#[test]
fn mute_wire_pcmu() {
    check_mute_wire("audio/PCMU", 0, &[0xff; 160]);
}
#[test]
fn mute_wire_pcma() {
    check_mute_wire("audio/PCMA", 8, &[0xd5; 160]);
}
#[test]
fn mute_wire_red() {
    let mut expected = [0; 81];
    expected[..4].copy_from_slice(&[111, 0xf8, 0xff, 0xfe]);
    check_mute_wire("audio/red", 63, &expected);
}
#[test]
fn mute_wire_opus() {
    let mut expected = [0; 80];
    expected[..3].copy_from_slice(&[0xf8, 0xff, 0xfe]);
    check_mute_wire("audio/opus", 111, &expected);
}

#[derive(Clone, Copy, PartialEq)]
enum CloseAction {
    None,
    Unsubscribe,
    Unpublish,
    MidFrame,
}

#[test]
fn close_wire_mid_frame() {
    for (mime, pt, blank) in [
        ("video/VP8", 96, crate::blank::VP8),
        ("video/H264", 108, crate::blank::H264_STAP_A),
    ] {
        check_mute_packets(mime, pt, blank, true, 7, false, CloseAction::MidFrame);
    }
}

#[test]
fn close_wire_vp8() {
    check_mute_packets("video/VP8", 96, crate::blank::VP8, true, 6, false, CloseAction::Unsubscribe);
    check_mute_packets("video/VP8", 96, crate::blank::VP8, true, 6, false, CloseAction::Unpublish);
}

#[test]
fn close_wire_go_egress_skips_video() {
    check_mute_packets("video/VP8", 96, &[], true, 0, false, CloseAction::Unsubscribe);
}

#[test]
fn close_wire_h264() {
    check_mute_packets("video/H264", 108, crate::blank::H264_STAP_A, true, 6, false, CloseAction::Unsubscribe);
    check_mute_packets("video/H264", 108, crate::blank::H264_STAP_A, true, 6, false, CloseAction::Unpublish);
}

#[test]
fn go_startup_video_padding_wire() {
    check_mute_packets("video/VP8", 96, &[], false, 50, true, CloseAction::None);
}

fn check_mute_wire(mime: &str, output: u8, silence: &[u8]) {
    check_mute_packets(mime, output, silence, false, 50, false, CloseAction::None);
    check_mute_packets(mime, output, silence, false, 250, true, CloseAction::None);
    check_mute_packets(mime, output, silence, true, 50, false, CloseAction::None);
    check_mute_packets(mime, output, silence, true, 5, false, CloseAction::None);
    check_mute_packets(mime, output, silence, true, 10, false, CloseAction::Unsubscribe);
    check_mute_packets(mime, output, silence, true, 10, false, CloseAction::Unpublish);
}

fn check_mute_packets(
    mime: &str,
    output: u8,
    silence: &[u8],
    subscriber_mute: bool,
    expected_frames: usize,
    startup: bool,
    close: CloseAction,
) {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let unsubscribe = close != CloseAction::None;
    let start = Instant::now();
    let mut engine = engine(start);

    let video = mime.starts_with("video/");
    let kind = if video {
        MediaKind::Video
    } else {
        MediaKind::Audio
    };
    let red = output == 63;
    engine.cfg.audio.active_red_encoding = red;
    if !red {
        engine.cfg.enabled_codecs.clear();
    }
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: mime.into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9011".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9012".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    if startup {
        t.rtc.direct_api().set_remote_feedback_meter(true);
    }
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .clear_codecs()
        .enable_vp8(video && output == 96)
        .enable_h264(output == 108)
        .enable_opus(output == 111 || red, red)
        .enable_pcmu(output == 0, false)
        .enable_pcma(output == 8, false)
        .enable_raw_packets(true)
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(kind, Direction::SendOnly, None, None, None);
    }));

    client.direct_api().set_red_send(tx_mid, false);
    let track = TrackSid::from("TR_red");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_red".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );

    offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(kind, Direction::RecvOnly, None, None, None);
    });
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .spec
        .fire_track_by_rtp = startup || subscriber_mute;
    let mut fragment: Option<(u16, u32)> = None;
    let mut removed = 0;
    let mut sent = 0;
    let mut muted = false;
    let mut reenabled = false;
    let mut resumed = false;
    let mut last_audio = None;
    let audio_end = !video && !startup;
    let expected_frames = expected_frames + usize::from(!video);
    let mut timestamps = vec![];
    let step = if video { 3000 } else if output < 10 { 160 } else { 960 };
    for tick in 0..620u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if !startup && client.is_connected() && (!muted || subscriber_mute) && tick % 2 == 0 {
            let writer = client.writer(tx_mid).unwrap();
            let pt = writer.payload_params().find(|p| output != 108 || *p.pt() == 108).unwrap().pt();
            let payload = if output == 108 {
                // Publish SPS, PPS and IDR so the receiver can lock onto this layer.
                let stap = crate::blank::H264_STAP_A;
                let mut frame = Vec::new();
                for unit in [&stap[3..27], &stap[29..35], &stap[37..]] {
                    frame.extend_from_slice(&[0, 0, 0, 1]);
                    frame.extend_from_slice(unit);
                    frame.push(17);
                }
                frame
            } else if video {
                let mut frame = crate::blank::VP8.to_vec();
                frame.push(17);
                frame
            } else if output < 10 {
                vec![17u8; 160]
            } else {
                opus_frame(17).to_vec()
            };
            writer
                .write(
                    pt,
                    now,
                    MediaTime::new(
                        tick * step / 2,
                        if video {
                            Frequency::NINETY_KHZ
                        } else if output < 10 {
                            Frequency::EIGHT_KHZ
                        } else {
                            Frequency::FORTY_EIGHT_KHZ
                        },
                    ),
                    payload,
                )
                .unwrap();
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    });
                }

                Output::Event(Event::RawPacket(packet)) => {
                    if let str0m::rtp::RawPacket::RtpRx(header, payload) = &*packet {
                        if video && matches!(*header.payload_type, 97 | 109 | 120) {
                            // Independently scheduled RTX probes are not the VP8 startup SSRC.
                            assert!(header.has_padding);
                            continue;
                        }
                        assert_eq!(*header.payload_type, output);
                        if startup && timestamps.is_empty() {
                            assert!((0x8000_0000..0xc000_0000).contains(&header.timestamp));
                            assert!((0x8001..=0xc000).contains(&header.sequence_number));
                        }
                        if video && startup {
                            assert!(header.has_padding && !header.marker);
                            timestamps.push(header.timestamp);
                        } else if payload.last() != Some(&17) {
                            assert!(header.marker && !header.has_padding);
                            if video {
                                if let Some((seq, ts)) = fragment {
                                    assert_eq!(
                                        header.sequence_number,
                                        seq.wrapping_add(1 + timestamps.len() as u16)
                                    );
                                    assert_eq!(
                                        header.timestamp,
                                        ts.wrapping_add(timestamps.len() as u32 * 3001)
                                    );
                                }
                                assert!(payload.ends_with(silence));
                                assert_eq!(payload[0] & 0x1f, if output == 108 { 0x18 } else { 0x10 });
                            } else {
                                assert_eq!(payload.as_slice(), silence);
                                if audio_end && timestamps.is_empty() {
                                    assert_eq!(Some(header.timestamp), last_audio);
                                }
                            }
                            timestamps.push(header.timestamp);
                        } else {
                            assert!(
                                timestamps.is_empty() || reenabled,
                                "audio escaped after the mute took effect"
                            );
                            last_audio = Some(header.timestamp);
                            resumed |= reenabled;
                            if output == 108 && fragment.is_none() {
                                // Publisher sends one SPS/PPS STAP-A followed by one IDR.
                                assert_eq!(payload[0] & 31, if header.marker { 5 } else { 24 });
                            }
                            sent += usize::from(!video || header.marker);
                        }
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }

        if subscriber_mute && sent == 1 {
            // A receiver restart clears the PT cache, but it must never
            // resurrect synthetic startup packets after real RTP.
            let di = engine.down_by_key[&("PA_test".into(), track.clone())];
            let down = engine.downs.get_mut(di).unwrap();
            down.restart_receiver();
            assert!(down.startup_next.is_none());
        }
        if sent >= 4 && !muted {
            if close == CloseAction::Unpublish || (!video && !subscriber_mute) {
                // The upstream restarted but has not delivered a new frame.
                // The existing subscriber decoder still needs its flush.
                let di = engine.down_by_key[&("PA_test".into(), track.clone())];
                let down = engine.downs.get_mut(di).unwrap();
                down.restart_receiver();
                assert!(down.last_pt.is_none());
            }
            if close == CloseAction::MidFrame {
                // Interrupt the outgoing sender between two fragments.
                let di = engine.down_by_key[&("PA_test".into(), track.clone())];
                let down = engine.downs.get_mut(di).unwrap();
                let mid = down.mid.unwrap();
                let pt = down.last_pt.unwrap().1;
                let ts = down.out_time(MediaTime::new(90_000, Frequency::NINETY_KHZ), now);
                let mut direct = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
                let stream = direct.stream_tx_by_mid(mid, None).unwrap();
                let seq = stream.next_seq_no();
                let payload = if output == 108 {
                    vec![0x7c, 0x85, 17]
                } else {
                    vec![0x10, 1, 17]
                };
                stream.write_rtp(
                    str0m::rtp::RtpWrite::new(pt, seq, ts.numer() as u32, now, payload)
                        .marker(false),
                );
                fragment = Some((*seq as u16, ts.numer() as u32));
            }
            if close == CloseAction::Unpublish {
                let old = engine.up_by_sid[&track];
                engine.handle_command(
                    rtc_core::media_api::MediaCommand::UnpublishTrack {
                        track_sid: track.clone(),
                    },
                    now,
                );
                assert!(!engine.up_by_sid.contains_key(&track));
                let replacement = TrackSid::from("TR_replacement");
                engine.bind_track(tid, &tx_mid.to_string(), replacement.clone(), now);
                assert_eq!(engine.up_by_sid[&replacement], old);
                let di = engine.down_by_key[&("PA_test".into(), track.clone())];
                assert_ne!(engine.downs.get(di).unwrap().up, old);
            } else if unsubscribe {
                engine.handle_command(
                    rtc_core::media_api::MediaCommand::Unsubscribe {
                        disable_blank_video: video && expected_frames == 0,
                        subscriber: "PA_test".into(),
                        track_sid: track.clone(),
                    },
                    now,
                );
            } else if subscriber_mute {
                engine.handle_command(
                    rtc_core::media_api::MediaCommand::UpdateTrackSettings {
                        subscriber: ParticipantSid::from("PA_test"),
                        track_sid: track.clone(),
                        settings: TrackSettings {
                            disabled: true,
                            ..Default::default()
                        },
                    },
                    now,
                );
            } else {
                engine.set_publisher_muted(&track, true, now);
            }
            muted = true;
        }
        if !startup && !unsubscribe && expected_frames < 50 && !reenabled
            && timestamps.len() == expected_frames
        {
            engine.handle_command(
                rtc_core::media_api::MediaCommand::UpdateTrackSettings {
                    subscriber: ParticipantSid::from("PA_test"),
                    track_sid: track.clone(),
                    settings: TrackSettings::default(),
                },
                now,
            );
            reenabled = true;
        }
        engine.handle_timeout(now);
        let mut engine_events = vec![];
        engine.drain_events(&mut engine_events);
        removed += engine_events.iter().filter(|event| matches!(
            event, MediaEvent::SubscriptionRemoved { track_sid, .. } if track_sid == &track
        )).count();
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
    }
    if startup {
        assert_eq!(timestamps.len(), expected_frames, "Go SDK startup packets");
        let di = engine.down_by_key[&("PA_test".into(), track.clone())];
        let mid = engine.downs.get(di).unwrap().mid.unwrap();
        let mut direct = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
        if !video {
            let stats = direct.remote_feedback_stats();
            let audio = stats.iter().find(|s| s.mid == mid).unwrap();
            assert!(audio.is_audio);
            assert_eq!(audio.packets_padding, expected_frames as u64);
        }
        let tx = direct.stream_tx_by_mid(mid, None).unwrap();
        assert_eq!(
            tx.debug_primary_packets(),
            (None, None),
            "startup is padding"
        );
        let advance = if video { 9000 } else { step as u32 + 1 };
        assert!(
            timestamps
                .windows(2)
                .all(|p| p[1].wrapping_sub(p[0]) == advance)
        );
        return;
    }
    assert!(muted);
    assert_eq!(removed, usize::from(unsubscribe));
    assert_eq!(timestamps.len(), expected_frames);
    assert_eq!(resumed, !unsubscribe && expected_frames < 50);
    if unsubscribe {
        assert!(!engine.down_by_key.contains_key(&("PA_test".into(), track)));
    }
    if audio_end {
        timestamps.remove(0);
    }
    let gaps: Vec<_> = timestamps.windows(2).map(|p| p[1].wrapping_sub(p[0])).collect();
    if video && fragment.is_none() && expected_frames > 0 {
        // The 33 ms ticker sampled every 10 ms fires at 40/70/100/140/170.
        // Only the first gap catches up to the expected sender timestamp.
        // With STAP-A and IDR paced as two packets the H.264 clock
        // is already ahead at close, so the minimum increment wins.
        let first = if output == 108 { 3001 } else { 3299 };
        assert_eq!(gaps, [first, 3001, 3001, 3001, 3001]);
    } else {
        assert_eq!(gaps, vec![step as u32 + 1; timestamps.len().saturating_sub(1)]);
    }
}

#[test]
fn simulcast_alternatives_share_one_publication_slot() {
    use str0m::media::{Simulcast, SimulcastLayer};
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let events = offer_with_sdp(
        &mut engine,
        &mut peer,
        tid,
        now,
        |api| {
            api.add_media(
                MediaKind::Video,
                Direction::SendOnly,
                None,
                Some("sim".into()),
                Some(Simulcast {
                    send: ["q", "alt", "f"].map(SimulcastLayer::new).to_vec(),
                    recv: vec![],
                }),
            );
        },
        |sdp| sdp.replace("send q;alt;f", "send q,alt;f"),
    );
    let mid = published_mid(&events);
    let info = &engine.transports[&tid].remote_info[&mid];
    assert_eq!(info.rids, ["q", "alt", "f"]);
    assert!(events.iter().any(|event| matches!(
        event, MediaEvent::RemoteMediaAdded(media) if media.rids == ["q,alt", "f"]
    )));
}

#[test]
fn publication_reoffer_retires_removed_simulcast_rid() {
    check_rid_reoffer(&[("q", 101)], false);
}

#[test]
fn publication_reoffer_requires_fresh_simulcast_packets_in_either_order() {
    check_rid_reoffer(&[("q", 101), ("f", 103)], false);
    check_rid_reoffer(&[("f", 103), ("q", 101)], false);
}

#[test]
fn publication_reoffer_to_single_stream_drops_cached_and_late_rids() {
    check_rid_reoffer(&[("q", 101), ("f", 103)], true);
}

#[test]
fn publication_reoffer_cannot_publish_from_a_retired_receiver_before_bind() {
    check_rid_reoffer(&[("f", 103)], false);
}

fn check_rid_reoffer(initial: &[(&str, u32)], single: bool) {
    use str0m::media::{Simulcast, SimulcastLayer};
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("sim".into()),
            Some(Simulcast {
                send: vec![SimulcastLayer::new("q"), SimulcastLayer::new("f")],
                recv: vec![],
            }),
        );
    }));
    let pt = peer
        .writer(mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == str0m::format::Codec::Vp8)
        .unwrap()
        .pt();
    let receive = |engine: &mut MediaEngine, rid: &str, ssrc: u32| {
        engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .rtc
            .direct_api()
            .expect_stream_rx(ssrc.into(), None, mid, (!rid.is_empty()).then(|| rid.into()));
        let header = str0m::rtp::RtpHeader {
            ssrc: ssrc.into(),
            payload_type: pt,
            ..Default::default()
        };
        engine.handle_event(
            tid,
            str0m::Event::RawPacket(Box::new(str0m::rtp::RawPacket::RtpRx(header, vec![1]))),
            now,
        );
    };
    for &(rid, ssrc) in initial {
        receive(&mut engine, rid, ssrc);
    }
    assert!(engine.transports[&tid].publication_rtp.contains_key(&mid));
    let bound = initial.len() == 2;
    if bound {
        engine.bind_track(tid, &mid.to_string(), TrackSid::from("TR_sim"), now);
        let up = engine.ups.get(engine.up_by_mid[&(tid, mid)]).unwrap();
        assert_eq!(up.sdp_rids, ["q", "f"]);
        engine.ups.get_mut(engine.up_by_mid[&(tid, mid)]).unwrap().started = true;
    }
    let events = offer_with_sdp(
        &mut engine,
        &mut peer,
        tid,
        now,
        |api| {
            api.add_channel("reoffer".into());
        },
        |sdp| {
            if single {
                return sdp
                    .split_inclusive('\n')
                    .filter(|line| {
                        !line.starts_with("a=rid:")
                            && !line.starts_with("a=simulcast:")
                            && !line.starts_with("a=ssrc:")
                            && !line.starts_with("a=ssrc-group:")
                    })
                    .collect();
            }
            // LiveKit answers with all send RIDs active, including paused
            // encodings and alternatives. Dynacast restores demand afterward.
            let layers = match initial.first() {
                Some(("f", _)) => "send h,f",
                _ if initial.len() == 2 => "send ~h;~f",
                _ => "send h;f",
            };
            sdp.replace("a=rid:q ", "a=rid:h ")
                .replace("send q;f", layers)
        },
    );
    if bound {
        let up = engine.ups.get(engine.up_by_mid[&(tid, mid)]).unwrap();
        let current = &engine.transports[&tid].remote_info[&mid].rids;
        if !single && matches!(initial.first(), Some(("f", _))) {
            assert_eq!(current, &["h", "f"]);
            assert_eq!(up.sdp_rids, ["h,f"]);
        } else {
            assert_eq!(&up.sdp_rids, current);
        }
        assert!(up.layers.iter().all(|layer| layer.rid != "q"));
        assert!(!up.started, "a re-offer is not a media frame");
        use str0m::format::{Codec, CodecExtra, Vp8CodecExtra};
        use str0m::media::{Frequency, MediaData, MediaTime};
        let params = engine.transports[&tid]
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|p| p.spec().codec == Codec::Vp8)
            .copied()
            .unwrap();
        let frame = |rid| str0m::Event::MediaData(MediaData {
            mid,
            pt: params.pt(),
            rid,
            params,
            time: MediaTime::new(0, Frequency::NINETY_KHZ),
            network_time: now,
            seq_range: 1u64.into()..=1u64.into(),
            contiguous: true,
            data: vec![0, 0, 0, 0x9d, 1, 0x2a, 192, 3, 28, 2].into(),
            ext_vals: Default::default(),
            codec_extra: CodecExtra::Vp8(Vp8CodecExtra {
                discardable: false,
                sync: false,
                layer_index: 0,
                picture_id: None,
                tl0_picture_id: None,
                is_keyframe: true,
            }),
            last_sender_info: None,
            audio_start_of_talk_spurt: false,
        });
        let ui = engine.up_by_mid[&(tid, mid)];
        engine.handle_event(tid, frame(Some("q".into())), now);
        assert!(!engine.ups.get(ui).unwrap().started, "retired RID started media");
        engine.handle_event(tid, frame((!single).then(|| "h".into())), now);
        assert!(engine.ups.get(ui).unwrap().started, "current receiver must recover");
    }
    let answer = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. } => Some(sdp),
            _ => None,
        })
        .unwrap();
    let layers: Vec<_> = answer
        .lines()
        .filter(|line| line.starts_with("a=rid:") || line.starts_with("a=simulcast:"))
        .collect();
    if single {
        assert!(layers.is_empty(), "{layers:?}");
    } else {
        assert_eq!(layers, ["a=rid:h recv", "a=rid:f recv", "a=simulcast:recv h;f"]);
    }
    if single {
        let info = &engine.transports[&tid].remote_info[&mid];
        assert!(info.rids.is_empty(), "{info:?}");
        assert!(info.primary_ssrcs.is_none());
        assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
        receive(&mut engine, "q", 101);
        assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
        receive(&mut engine, "", 104);
        assert_eq!(engine.transports[&tid].publication_rtp[&mid].ssrc, 104);
        return;
    }
    assert_eq!(engine.transports[&tid].remote_info[&mid].rids, ["h", "f"]);
    if !bound {
        engine.bind_track(tid, &mid.to_string(), TrackSid::from("TR_late"), now);
        let mut replay = vec![];
        engine.drain_events(&mut replay);
        assert!(!replay.iter().any(|e| matches!(e, MediaEvent::PublicationRtpRegistered { .. })));
    }
    assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
    receive(&mut engine, "q", 101);
    assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
    // The unchanged RID can register immediately, but needs a fresh packet.
    receive(&mut engine, "f", 103);
    let proof = &engine.transports[&tid].publication_rtp[&mid];
    assert_eq!(proof.ssrc, 103);
    assert!(proof.siblings.is_empty());
    receive(&mut engine, "h", 102);
    assert_eq!(engine.transports[&tid].publication_rtp[&mid].siblings, [("h".into(), 102, 0)]);
}

#[test]
fn publication_reoffer_retires_only_replaced_source_before_bind() {
    check_primary_reoffer(false);
}

#[test]
fn publication_reoffer_resets_bound_receiver_only_on_ssrc_replacement() {
    check_primary_reoffer(true);
}

fn check_primary_reoffer(bound: bool) {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("same-cid".into()),
            None,
        );
    }));
    let old = peer
        .direct_api()
        .stream_tx_by_mid(mid, None)
        .unwrap()
        .ssrc();
    let pt = peer
        .writer(mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == str0m::format::Codec::Vp8)
        .unwrap()
        .pt();
    let packet = |ssrc| {
        str0m::Event::RawPacket(Box::new(str0m::rtp::RawPacket::RtpRx(
            str0m::rtp::RtpHeader {
                ssrc,
                payload_type: pt,
                ..Default::default()
            },
            vec![1],
        )))
    };
    engine.handle_event(tid, packet(old), now);
    assert!(engine.transports[&tid].publication_rtp.contains_key(&mid));
    let throttle = PliThrottle {
        low: Duration::from_secs(1),
        mid: Duration::from_secs(1),
        high: Duration::from_secs(1),
    };
    let receiver = bound.then(|| {
        engine.bind_track(tid, &mid.to_string(), TrackSid::from("TR_source"), now);
        use rtc_core::{media_api::{DownTrackSpec, MediaCommand}, model::TrackSettings};
        let sid = TrackSid::from("TR_source");
        engine.handle_command(
            MediaCommand::Subscribe(DownTrackSpec {
                strip_packet_trailer: false,
                subscriber: "PA_test".into(),
                publisher: "PA_test".into(),
                track_sid: sid.clone(),
                stream_id: "primary".into(),
                settings: TrackSettings::default(),
                adaptive_stream: false,
            }),
            now,
        );
        let di = engine.down_by_key[&("PA_test".into(), sid)];
        let down = engine.downs.get_mut(di).unwrap();
        down.observe_reference_layer(0);
        down.observe_reference_report(0);
        down.current = 0;
        let ui = engine.up_by_mid[&(tid, mid)];
        let up = engine.ups.get_mut(ui).unwrap();
        up.started = true;
        assert!(up.pli_allowed(0, &throttle, now).is_some());
        (ui, di, up.bitrate_observation().generation)
    });
    offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_channel("unchanged".into());
    });
    assert!(engine.transports[&tid].publication_rtp.contains_key(&mid));
    if let Some((ui, di, generation)) = receiver {
        let up = engine.ups.get_mut(ui).unwrap();
        assert_eq!(
            engine.downs.get(di).unwrap().reference_state(),
            (Some(0), [true, false, false])
        );
        assert!(up.started);
        assert!(up.pli_allowed(0, &throttle, now).is_none());
        assert_eq!(up.bitrate_observation().generation, generation);
    }
    let new = peer.direct_api().new_ssrc();
    {
        // The old receiver can outlive its negotiated source. Do not send
        // feedback to it while waiting for the replacement to be declared.
        let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
        api.set_depayload_sources(mid, &[*new]);
        assert!(api.stream_rx(&old).is_some());
        assert!(api.stream_rx_by_mid(mid, None).is_none());
        api.set_depayload_sources(mid, &[*old]);
    }
    peer.direct_api()
        .reset_stream_tx(mid, None, new, None)
        .unwrap();
    let events = offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });
    assert_eq!(events.iter().any(|event| matches!(
        event, MediaEvent::RemoteMediaRefreshed(m)
            if m.mid == mid.to_string() && m.receiver_ssrc == Some(*new)
    )), !bound);
    let info = &engine.transports[&tid].remote_info[&mid];
    assert_eq!(info.msid_track_id, "same-cid");
    assert_eq!(info.primary_ssrcs.as_deref(), Some(&[*new][..]));
    assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
    let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
    assert_eq!(api.stream_rx_by_mid(mid, None).unwrap().ssrc(), new);
    if let Some((ui, di, generation)) = receiver {
        let up = engine.ups.get_mut(ui).unwrap();
        let down = engine.downs.get(di).unwrap();
        assert_eq!(down.reference_state(), (None, [false; 3]));
        assert_eq!(down.current, -1);
        assert!(!up.started);
        assert!(up.pli_allowed(0, &throttle, now).is_some());
        assert_ne!(up.bitrate_observation().generation, generation);
    }
    engine.handle_event(tid, packet(old), now);
    assert!(!engine.transports[&tid].publication_rtp.contains_key(&mid));
    engine.handle_event(tid, packet(new), now);
    assert!(engine.transports[&tid].publication_rtp.contains_key(&mid));
}

#[test]
fn publication_ignores_foreign_payload_before_first_video_packet() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let events = offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });
    let mid = published_mid(&events);
    let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
    assert_eq!(rtc.media(mid).unwrap().kind(), MediaKind::Video);
    let pt = |codec| {
        rtc.codec_config()
            .params()
            .iter()
            .find(|p| p.spec().codec == codec)
            .unwrap()
            .pt()
    };
    let opus = pt(str0m::format::Codec::Opus);
    let vp8 = pt(str0m::format::Codec::Vp8);
    let ssrc = rtc.direct_api().stream_rx_by_mid(mid, None).unwrap().ssrc();
    for payload_type in [opus, vp8] {
        let header = str0m::rtp::RtpHeader {
            ssrc,
            payload_type,
            ..Default::default()
        };
        engine.handle_event(
            tid,
            str0m::Event::RawPacket(Box::new(str0m::rtp::RawPacket::RtpRx(header, vec![1]))),
            now,
        );
        let cache = &engine.transports[&tid].publication_rtp;
        if payload_type == opus {
            assert!(!cache.contains_key(&mid));
        } else {
            assert_eq!(cache[&mid].mime, "video/VP8");
        }
    }
}

#[test]
fn unpublish_then_republish_on_same_mid_is_discovered_and_bound() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut client = client(now);
    let mid = published_mid(&offer(&mut engine, &mut client, tid, now, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    engine.bind_track(tid, &mid.to_string(), TrackSid::from("TR_first"), now);
    assert_eq!(engine.stats().uptracks, 1);
    engine.unpublish(&TrackSid::from("TR_first"), now);
    assert_eq!(engine.stats().uptracks, 0);
    // A new logical publication can retain the browser transceiver and MID.
    offer(&mut engine, &mut client, tid, now, |change| {
        change.set_direction(mid, Direction::Inactive);
    });
    assert_eq!(
        published_mid(&offer(&mut engine, &mut client, tid, now, |change| {
            change.set_direction(mid, Direction::SendOnly);
        })),
        mid
    );
    engine.bind_track(tid, &mid.to_string(), TrackSid::from("TR_second"), now);
    assert!(engine.up_by_sid.contains_key(&TrackSid::from("TR_second")));
    assert!(!engine.up_by_sid.contains_key(&TrackSid::from("TR_first")));
}

#[test]
fn inactive_unbound_section_is_rediscovered_when_resumed() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let mut client = client(now);
    let mid = published_mid(&offer(&mut engine, &mut client, tid, now, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let stopped = offer(&mut engine, &mut client, tid, now, |change| {
        change.set_direction(mid, Direction::Inactive);
    });
    assert!(stopped.iter().any(|e| matches!(e,
        MediaEvent::RemoteSectionInactive { transport, mid: id, .. }
            if *transport == tid && *id == mid.to_string()
    )));
    assert_eq!(
        published_mid(&offer(&mut engine, &mut client, tid, now, |change| {
            change.set_direction(mid, Direction::SendOnly);
        })),
        mid
    );
}

#[test]
fn reliable_and_lossy_data_channels_do_not_substitute_for_each_other() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let t = engine.transports.get_mut(&tid).unwrap();
    let lossy = t.rtc.sdp_api().add_channel("_lossy".into());
    t.channels.push(ChannelEntry {
        id: lossy,
        label: "_lossy".into(),
        kind: Some(DataKind::Lossy),
    });
    assert_eq!(t.channel_for(DataKind::Reliable), None);
    assert_eq!(
        t.channel_for(DataKind::Lossy),
        Some((lossy, DataKind::Lossy))
    );
    let reliable = t.rtc.sdp_api().add_channel("_reliable".into());
    t.channels.push(ChannelEntry {
        id: reliable,
        label: "_reliable".into(),
        kind: Some(DataKind::Reliable),
    });
    assert_eq!(
        t.channel_for(DataKind::Reliable),
        Some((reliable, DataKind::Reliable))
    );
    t.channels.retain(|c| c.kind != Some(DataKind::Lossy));
    assert_eq!(t.channel_for(DataKind::Lossy), None);
}

#[test]
fn remote_channel_admission_releases_closed_slots_and_fails_once_on_overflow() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let open = |engine: &mut MediaEngine, n: usize| {
        let label = format!("custom-{n}");
        let t = engine.transports.get_mut(&tid).unwrap();
        let id = t.rtc.sdp_api().add_channel(label.clone());
        engine.on_channel_open(tid, id, label);
        id
    };
    for n in 0..32 {
        open(&mut engine, n);
    }
    let first = engine.transports[&tid].channels[0].id;
    engine.handle_event(tid, str0m::Event::ChannelClose(first), now);
    open(&mut engine, 32);
    assert_eq!(engine.transports[&tid].channels.len(), 32);
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::NegotiationFailed { .. }))
    );
    for n in 33..36 {
        open(&mut engine, n);
    }
    assert_eq!(engine.transports[&tid].channels.len(), 32);
    engine.drain_events(&mut events);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, MediaEvent::NegotiationFailed { .. }))
            .count(),
        1
    );
}

#[test]
fn disabled_remote_data_track_channel_is_not_registered_or_delivered() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.spec.enable_data_tracks = false;
    let id = t.rtc.sdp_api().add_channel("_data_track".into());
    engine.on_channel_open(tid, id, "_data_track".into());
    engine.on_channel_data(
        tid,
        str0m::channel::ChannelData {
            id,
            binary: true,
            data: vec![0; 12],
        },
    );
    assert!(engine.transports[&tid].channels.is_empty());
    assert!(engine.transports[&tid].remote_channel_ids.is_empty());
    assert!(
        !engine
            .events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataReceived { .. }))
    );
}

#[test]
fn data_track_never_falls_back_to_secondary_or_packet_channels() {
    let now = Instant::now();
    let mut engine = engine(now);
    let primary = transport(&mut engine, PcRole::Subscriber, now);
    let secondary = transport(&mut engine, PcRole::Publisher, now);
    engine.transports.get_mut(&secondary).unwrap().spec.primary = false;
    let id = engine
        .transports
        .get_mut(&secondary)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_data_track".into());
    engine.on_channel_open(secondary, id, "_data_track".into());
    let packet = engine
        .transports
        .get_mut(&primary)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_reliable".into());
    engine.on_channel_open(primary, packet, "_reliable".into());
    assert_eq!(engine.data_track_channel(&"PA_test".into()), None);
    let id = engine
        .transports
        .get_mut(&primary)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_data_track".into());
    engine.on_channel_open(primary, id, "_data_track".into());
    assert_eq!(
        engine.data_track_channel(&"PA_test".into()),
        Some((primary, id))
    );
    engine
        .transports
        .get_mut(&primary)
        .unwrap()
        .spec
        .enable_data_tracks = false;
    assert_eq!(engine.data_track_channel(&"PA_test".into()), None);
}

#[test]
fn reopened_data_track_channel_replaces_old_writer_and_ignores_stale_data() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let old = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_data_track".into());
    engine.on_channel_open(tid, old, "_data_track".into());
    let new = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_data_track".into());
    engine.on_channel_open(tid, new, "_data_track".into());
    assert_eq!(engine.transports[&tid].channels.len(), 1);
    assert_eq!(
        engine.data_track_channel(&"PA_test".into()),
        Some((tid, new))
    );
    engine.on_channel_data(
        tid,
        str0m::channel::ChannelData {
            id: old,
            binary: true,
            data: vec![0; 12],
        },
    );
    assert!(
        !engine
            .events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataReceived { .. }))
    );
}

#[derive(Clone, Default)]
struct PacketQueue(std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<Vec<u8>>>>);
impl PacketOut for PacketQueue {
    fn send(&self, _: Proto, _: std::net::SocketAddr, _: std::net::SocketAddr, data: &[u8]) {
        self.0.lock().unwrap().push_back(data.to_vec());
    }
}

/// Exercises the real ICE/DTLS/SRTP/SCTP path, without opening network sockets.
/// It deliberately uses two m-lines on one peer: client publishes, then adds a
/// receiving m-line after the engine requests space for a subscription.
#[test]
fn single_pc_dynamic_subscription_forwards_opus_and_reliable_data() {
    single_pc_opus_and_data_channel(false, false);
}

#[test]
fn single_pc_data_track_uses_independent_unreliable_sctp_channel() {
    single_pc_opus_and_data_channel(true, false);
}

#[test]
fn single_pc_plain_opus_recovers_dropped_srtp_with_real_audio_nack() {
    single_pc_opus_and_data_channel(false, true);
}

fn single_pc_opus_and_data_channel(data_track: bool, nack_loss: bool) {
    single_pc_audio_and_data(data_track, nack_loss, 111);
}

#[test]
fn single_pc_opus_offer_pt_109_survives_answer_forwarding_and_nack() {
    single_pc_audio_and_data(false, true, 109);
}

#[test]
fn single_pc_g711_recovers_dropped_srtp_on_primary_ssrc() {
    for pt in [0, 8] {
        single_pc_audio_and_data(false, true, pt);
    }
}

fn single_pc_audio_and_data(data_track: bool, nack_loss: bool, audio_pt: u8) {
    single_pc_channel_mode(data_track, nack_loss, audio_pt, None, false);
}

#[test]
fn single_pc_negotiated_channels_exchange_encrypted_data_without_dcep() {
    for id in [100, 101, 102] {
        single_pc_channel_mode(id == 102, false, 111, Some(id), false);
    }
}

#[test]
fn single_pc_wildcard_audio_nack_recovers_encrypted_loss() {
    single_pc_channel_mode(false, true, 109, None, true);
}

fn single_pc_channel_mode(
    data_track: bool,
    nack_loss: bool,
    audio_pt: u8,
    negotiated: Option<u16>,
    wildcard_nack: bool,
) {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    let (codec, frequency, payload) = match audio_pt {
        0 => (
            str0m::format::Codec::PCMU,
            Frequency::EIGHT_KHZ,
            vec![0xff; 160],
        ),
        8 => (
            str0m::format::Codec::PCMA,
            Frequency::EIGHT_KHZ,
            vec![0xd5; 160],
        ),
        _ => (
            str0m::format::Codec::Opus,
            Frequency::FORTY_EIGHT_KHZ,
            vec![0xf8, 0xff, 0xfe],
        ),
    };
    if codec != str0m::format::Codec::Opus {
        engine.cfg.enabled_codecs = vec![CodecSpec {
            mime: format!("audio/{codec}"),
            fmtp_line: String::new(),
        }];
    }
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Single);
    spec.server_data_channels = negotiated.is_some();
    let lossy = negotiated == Some(101);
    let packet_kind = if lossy {
        DataKind::Lossy
    } else {
        DataKind::Reliable
    };
    let expected_label = if data_track {
        "_data_track"
    } else if lossy {
        "_lossy"
    } else {
        "_reliable"
    };
    engine.create_transport(spec, IceCredentials::random(), vec![], start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9001".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9002".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = if nack_loss {
        let mut config = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_raw_packets(true);
        if codec != str0m::format::Codec::Opus {
            config = config
                .clear_codecs()
                .enable_pcmu(audio_pt == 0, false)
                .enable_pcma(audio_pt == 8, false);
        }
        if audio_pt == 109 {
            config = config.clear_codecs();
            config.codec_config().add_config(
                audio_pt.into(),
                None,
                codec,
                frequency,
                Some(2),
                str0m::format::FormatParams {
                    min_p_time: Some(10),
                    use_inband_fec: Some(true),
                    ..Default::default()
                },
            );
        }
        for param in config.codec_config().iter_mut() {
            if param.spec().codec == codec {
                param.set_fb_nack(true);
            }
        }
        config.build(start)
    } else {
        client(start)
    };
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let mut channel_id = None;
    let tx_mid = published_mid(&offer_with_sdp(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        channel_id = Some(
            change.add_channel_with_config(str0m::channel::ChannelConfig {
                label: expected_label.into(),
                negotiated,
                ordered: !data_track && !lossy,
                reliability: if data_track || lossy {
                    str0m::channel::Reliability::MaxRetransmits { retransmits: 0 }
                } else {
                    str0m::channel::Reliability::Reliable
                },
                ..Default::default()
            }),
        );
    }, |sdp| {
        if wildcard_nack {
            let line = format!("a=rtcp-fb:{audio_pt} nack\r\n");
            assert!(sdp.contains(&line));
            sdp.replace(&line, "a=rtcp-fb:* nack\r\n")
        } else {
            sdp
        }
    }));
    let track = TrackSid::from("TR_loopback");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    // Exercise both mono and stereo subscriptions on the same single-PC path.
    let stereo = codec == str0m::format::Codec::Opus && !nack_loss;
    engine.ups.iter_mut().next().unwrap().1.spec.stereo = stereo;
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_loopback".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    // Go configures the subscriber sender when added. A later publisher
    // update must not rewrite this sender during a client re-offer.
    if codec == str0m::format::Codec::Opus {
        engine.handle_command(
            rtc_core::media_api::MediaCommand::UpdateOpusOptions {
                track_sid: track.clone(),
                stereo: !stereo,
                disable_dtx: false,
            },
            start,
        );
        assert_eq!(engine.ups.iter().next().unwrap().1.spec.stereo, !stereo);
    }
    let mut rx_mid = None;
    let answer_events = offer(&mut engine, &mut client, tid, start, |change| {
        rx_mid = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    assert!(answer_events.iter().any(|e| matches!(e,
        MediaEvent::LocalDescription { sdp, .. } if sdp.contains("a=msid:PA_test|TR_loopback TR_loopback")
    )), "single-PC answer advertises the LiveKit subscription identity");
    let answer = answer_events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription { sdp, .. } => Some(sdp),
            _ => None,
        })
        .unwrap();
    for section in crate::sdp_munge::split_sections(answer).1 {
        let subscribed = section.contains("a=msid:PA_test|TR_loopback TR_loopback");
        assert_eq!(section.contains("sprop-stereo=1"), stereo && subscribed);
    }
    let channel_id = channel_id.unwrap();
    let rx_mid = rx_mid.unwrap();
    if nack_loss {
        assert!(answer_events.iter().any(|e| matches!(e,
            MediaEvent::LocalDescription { sdp, .. } if sdp.contains(&format!("a=rtcp-fb:{audio_pt} nack"))
        )), "missing {codec} NACK");
    }
    let mut received_audio = false;
    let mut received_echo = false;
    let mut sent_data = false;
    let mut got_server_data = false;
    let mut dropped_audio = None;
    let mut recovered_audio = false;
    let mut nack_sent = false;
    let mut authenticated_duplicate = None;
    let mut upstream_loss = None;
    let mut upstream_recovered = false;
    let mut lost_bytes = 0;
    for tick in 0..3000u64 {
        let now = start + Duration::from_millis(tick * 10);
        if nack_loss && let Some(rx) = client.direct_api().stream_rx_by_mid(rx_mid, None) {
            rx.suppress_nack(false);
        }
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected() {
            if !sent_data && let Some(mut channel) = client.channel(channel_id) {
                sent_data = channel.write(true, b"reliable-upstream").unwrap();
            }
            if tick % 2 == 0 {
                let writer = client.writer(tx_mid).unwrap();
                let pt = writer
                    .payload_params()
                    .find(|p| p.spec().codec == codec)
                    .unwrap()
                    .pt();
                writer
                    .write(
                        pt,
                        now,
                        MediaTime::new(tick * if codec == str0m::format::Codec::Opus { 480 } else { 80 }, frequency),
                        payload.clone(),
                    )
                    .unwrap();
            }
        }
        // Every str0m mutation is followed by a complete output drain before
        // the next mutation, matching the production engine's invariant.
        loop {
            let sent_before = client.media_traffic_stats().bytes_out;
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    let is_rtp = p.contents.len() >= 22
                        && p.contents[0] >> 6 == 2
                        && p.contents[1] & 0x7f == audio_pt;
                    if is_rtp && nack_loss && tick >= 25 {
                        let identity = (
                            u16::from_be_bytes(p.contents[2..4].try_into().unwrap()),
                            u32::from_be_bytes(p.contents[8..12].try_into().unwrap()),
                        );
                        if upstream_loss.is_none() {
                            upstream_loss = Some(identity);
                            lost_bytes = client.media_traffic_stats().bytes_out - sent_before;
                            continue;
                        }
                        upstream_recovered |= upstream_loss.as_ref() == Some(&identity);
                    }
                    if is_rtp && authenticated_duplicate.is_none() {
                        let before = engine.transports[&tid].rtc.media_traffic_stats();
                        let mut corrupt = p.contents.to_vec();
                        *corrupt.last_mut().unwrap() ^= 0x80;
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: &corrupt,
                            received_at: now,
                        });
                        assert_eq!(
                            engine.transports[&tid].rtc.media_traffic_stats().bytes_in,
                            before.bytes_in,
                            "bad SRTP tag must never increment media NodeStats"
                        );
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: now,
                        });
                        let first = engine.transports[&tid].rtc.media_traffic_stats();
                        assert!(first.bytes_in > before.bytes_in);
                        let tag = engine.transports[&tid]
                            .rtc
                            .receive_srtp_auth_tag_len()
                            .unwrap();
                        assert_eq!(
                            first.bytes_in - before.bytes_in,
                            (p.contents.len() - tag) as u64,
                            "real RTP header/payload only, no SRTP authentication tag"
                        );
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: now,
                        });
                        let repeated = engine.transports[&tid].rtc.media_traffic_stats();
                        assert_eq!(
                            repeated.bytes_in - first.bytes_in,
                            first.bytes_in - before.bytes_in,
                            "authenticated duplicate bytes follow fixed Go accounting, without delivering the frame twice"
                        );
                        authenticated_duplicate = Some(first.bytes_in - before.bytes_in);
                    } else {
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: now,
                        });
                    }
                }
                Output::Event(Event::MediaData(d)) if d.mid == rx_mid => {
                    assert_eq!(d.data.as_ref(), payload.as_slice());
                    received_audio = true;
                }
                Output::Event(Event::RawPacket(packet)) if nack_loss => match *packet {
                    str0m::rtp::RawPacket::RtcpTx(str0m::rtp::rtcp::Rtcp::Nack(_)) => {
                        nack_sent = true
                    }
                    str0m::rtp::RawPacket::RtpRx(header, repaired)
                        if dropped_audio == Some((*header.ssrc, header.sequence_number)) =>
                    {
                        assert_eq!(header.payload_type, str0m::media::Pt::from(audio_pt));
                        assert_eq!(&repaired[..], payload.as_slice());
                        recovered_audio = true;
                    }
                    _ => {}
                },
                Output::Event(Event::ChannelData(d)) => {
                    assert_eq!(d.data, b"reliable-downstream");
                    received_echo = true;
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        for ev in events {
            if let MediaEvent::DataReceived {
                kind,
                label,
                payload,
                ..
            } = ev
            {
                assert_eq!(kind, packet_kind);
                assert_eq!(label, expected_label);
                assert_eq!(payload.as_slice(), b"reliable-upstream");
                got_server_data = true;
            }
        }
        if got_server_data && !received_echo {
            if data_track {
                engine.send_data_track(&ParticipantSid::from("PA_test"), b"reliable-downstream");
            } else {
                engine.send_data(
                    &ParticipantSid::from("PA_test"),
                    packet_kind,
                    b"reliable-downstream",
                );
            }
            engine.run(now);
        }
        let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for bytes in outbound {
            if nack_loss
                && dropped_audio.is_none()
                && tick >= 50
                && bytes.len() >= 12
                && bytes[0] >> 6 == 2
                && bytes[1] & 0x7f == audio_pt
            {
                dropped_audio = Some((
                    u32::from_be_bytes(bytes[8..12].try_into().unwrap()),
                    u16::from_be_bytes(bytes[2..4].try_into().unwrap()),
                ));
                continue; // Drop exactly one actual encrypted primary RTP packet.
            }
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if received_audio
            && received_echo
            && got_server_data
            && (!nack_loss
                || (dropped_audio.is_some() && nack_sent && recovered_audio && upstream_recovered))
        {
            let stats = engine.stats();
            let client_media = client.media_traffic_stats();
            let server_media = engine.transports[&tid].rtc.media_traffic_stats();
            assert_eq!(
                server_media.bytes_in,
                client_media.bytes_out + authenticated_duplicate.unwrap() - lost_bytes,
                "RTP logical header+payload totals exclude ICE/DTLS/SRTCP/data and include the one authenticated duplicate"
            );
            assert_eq!(
                server_media.packets_in,
                client_media.packets_out + 1 - u64::from(nack_loss)
            );
            if nack_loss {
                assert!(server_media.nacks_sent > 0 && client_media.nacks_received > 0);
            }
            assert!(
                stats.raw_bytes_in > server_media.bytes_in
                    && stats.raw_packets_in > server_media.packets_in
            );
            assert!(stats.data_packets_out > 0);
            assert_eq!(
                stats.data_bytes_out,
                stats.data_packets_out * b"reliable-downstream".len() as u64,
                "one accepted application message is counted once regardless of SCTP fragmentation/retry"
            );
            if nack_loss {
                assert!(
                    stats.retransmit_packets_out > 0 && stats.retransmit_bytes_out > 0,
                    "actual same-SSRC audio NACK retry enters the subset, without a fake RTX prefix"
                );
                assert!(server_media.nacks_received > 0);
                assert_eq!(server_media.nacks_received, client_media.nacks_sent);
            }
            engine.handle_command(rtc_core::media_api::MediaCommand::CloseTransport(tid), now);
            let terminal = engine.stats();
            assert_eq!(terminal.transports, 0);
            assert_eq!(
                terminal.bytes_in, server_media.bytes_in,
                "source's terminal 5s-delta flush must include all authenticated primary traffic exactly once"
            );
            assert_eq!(terminal.packets_in, server_media.packets_in);
            assert_eq!(
                terminal.nacks_incoming + terminal.nacks_outgoing,
                server_media.nacks_received + server_media.nacks_sent,
                "the split directions together still count each NACK event exactly once"
            );
            assert_eq!(
                terminal.nacks_outgoing, server_media.nacks_received,
                "subscriber NACKs are held only by the `outgoing` counter"
            );
            assert!(terminal.bytes_out >= stats.bytes_out);
            assert_eq!(
                engine.stats().bytes_in,
                terminal.bytes_in,
                "terminal sampling must not double count retained transport traffic"
            );
            return;
        }
    }
    panic!(
        "media path did not converge: connected={}, audio={received_audio}, upstream_data={got_server_data}, downstream_data={received_echo}, dropped={dropped_audio:?}, nack={nack_sent}, recovered={recovered_audio}, upstream_recovered={upstream_recovered}",
        client.is_connected()
    );
}

type RoutedPackets = std::collections::VecDeque<(std::net::SocketAddr, Vec<u8>)>;

#[derive(Clone, Default)]
struct RoutedPacketQueue(std::sync::Arc<std::sync::Mutex<RoutedPackets>>);
impl PacketOut for RoutedPacketQueue {
    fn send(
        &self,
        _: Proto,
        _: std::net::SocketAddr,
        destination: std::net::SocketAddr,
        data: &[u8],
    ) {
        self.0
            .lock()
            .unwrap()
            .push_back((destination, data.to_vec()));
    }
}

fn answer_server_offer(engine: &mut MediaEngine, client: &mut Rtc, tid: TransportId, now: Instant) {
    let _ = answer_server_offer_events(engine, client, tid, now);
}

// Preserve setup events for harnesses that assert the complete dynacast sequence.
fn answer_server_offer_events(
    engine: &mut MediaEngine,
    client: &mut Rtc,
    tid: TransportId,
    now: Instant,
) -> Vec<MediaEvent> {
    let mut events = vec![];
    engine.drain_events(&mut events);
    let (sdp, id) = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                transport,
                kind: SdpType::Offer,
                sdp,
                id,
                ..
            } if *transport == tid => Some((sdp, *id)),
            _ => None,
        })
        .expect("subscriber transport emits a serialized server offer");
    let answer = client
        .sdp_api()
        .accept_offer(str0m::change::SdpOffer::from_sdp_string(sdp).unwrap())
        .unwrap();
    engine.on_remote_description(tid, SdpType::Answer, answer.to_sdp_string(), id, now);
    engine.run(now);
    events
}

#[test]
fn dual_pc_publisher_and_subscriber_exchange_opus_and_reliable_data() {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());
    let pub_tid = transport(&mut engine, PcRole::Publisher, start);
    engine.transports.get_mut(&pub_tid).unwrap().spec.primary = false;
    let server_addr: std::net::SocketAddr = "127.0.0.1:9101".parse().unwrap();
    let pub_addr: std::net::SocketAddr = "127.0.0.1:9102".parse().unwrap();
    let sub_addr: std::net::SocketAddr = "127.0.0.1:9103".parse().unwrap();
    let t = engine.transports.get_mut(&pub_tid).unwrap();
    let c = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(c);
    let mut publisher = client(start);
    publisher.add_local_candidate(Candidate::host(pub_addr, "udp").unwrap());
    let mut upstream_channel = None;
    let tx_mid = published_mid(&offer(
        &mut engine,
        &mut publisher,
        pub_tid,
        start,
        |change| {
            change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
            upstream_channel = Some(change.add_channel("_reliable".into()));
        },
    ));
    let track = TrackSid::from("TR_dual");
    engine.bind_track(pub_tid, &tx_mid.to_string(), track.clone(), start);

    let sub_tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: false,
            id: sub_tid,
            participant: ParticipantSid::from("PA_test"),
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
    let mut subscriber = client(start);
    subscriber.add_local_candidate(Candidate::host(sub_addr, "udp").unwrap());
    answer_server_offer(&mut engine, &mut subscriber, sub_tid, start);
    let options = |stereo| rtc_core::media_api::MediaCommand::UpdateOpusOptions {
        track_sid: track.clone(),
        stereo,
        disable_dtx: false,
    };
    engine.handle_command(options(true), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_dual".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    engine.handle_command(options(false), start);
    let negotiation_at = start + Duration::from_millis(160);
    engine.handle_timeout(negotiation_at);
    let offer = engine.transports[&sub_tid].last_local_offer_sdp.as_deref().unwrap();
    assert!(offer.contains("sprop-stereo=1"), "{offer}");
    answer_server_offer(&mut engine, &mut subscriber, sub_tid, negotiation_at);
    let expected_mid = engine.downs.iter().next().unwrap().1.mid.unwrap();
    let opus = vec![0xf8, 0xff, 0xfe];
    let mut received_audio = false;
    let mut sent_data = false;
    let mut received_upstream = false;
    let mut received_downstream = false;
    let upstream_channel = upstream_channel.unwrap();
    for tick in 0..3000u64 {
        let now = negotiation_at + Duration::from_millis(tick * 10);
        publisher.handle_input(Input::Timeout(now)).unwrap();
        subscriber.handle_input(Input::Timeout(now)).unwrap();
        if publisher.is_connected() {
            if !sent_data && let Some(mut c) = publisher.channel(upstream_channel) {
                sent_data = c.write(true, b"dual-upstream").unwrap();
            }
            if tick % 2 == 0 {
                let writer = publisher.writer(tx_mid).unwrap();
                let pt = writer
                    .payload_params()
                    .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                    .unwrap()
                    .pt();
                writer
                    .write(
                        pt,
                        now,
                        MediaTime::new(tick * 480, Frequency::FORTY_EIGHT_KHZ),
                        opus.clone(),
                    )
                    .unwrap();
            }
        }
        for (peer, tid, addr, receiving) in [
            (&mut publisher, pub_tid, pub_addr, false),
            (&mut subscriber, sub_tid, sub_addr, true),
        ] {
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(p) => engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    }),
                    Output::Event(Event::MediaData(d)) if receiving && d.mid == expected_mid => {
                        assert_eq!(d.data.as_ref(), opus.as_slice());
                        received_audio = true;
                    }
                    Output::Event(Event::ChannelData(d)) if receiving => {
                        assert_eq!(d.data, b"dual-downstream");
                        received_downstream = true;
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        engine.handle_timeout(now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        for event in events {
            if let MediaEvent::DataReceived { kind, payload, .. } = event {
                assert_eq!(kind, DataKind::Reliable);
                assert_eq!(payload, b"dual-upstream");
                received_upstream = true;
            }
        }
        if received_upstream && !received_downstream {
            engine.send_data(
                &ParticipantSid::from("PA_test"),
                DataKind::Reliable,
                b"dual-downstream",
            );
            engine.run(now);
        }
        let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for (destination, bytes) in outbound {
            let peer = if destination == pub_addr {
                &mut publisher
            } else {
                assert_eq!(destination, sub_addr);
                &mut subscriber
            };
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server_addr, destination, &bytes).unwrap(),
            ))
            .unwrap();
        }
        if received_audio && received_upstream && received_downstream {
            return;
        }
    }
    panic!(
        "dual-PC path stalled: publisher={}, subscriber={}, opus={received_audio}, upstream={received_upstream}, downstream={received_downstream}",
        publisher.is_connected(),
        subscriber.is_connected()
    );
}

#[test]
fn inactive_offer_retires_bound_sender_without_reusing_its_mid() {
    use rtc_core::media_api::DownTrackSpec;
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let mut client = client(now);
    let tx = published_mid(&offer(&mut engine, &mut client, tid, now, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let track = TrackSid::from("TR_pause");
    engine.bind_track(tid, &tx.to_string(), track.clone(), now);
    engine.subscribe(DownTrackSpec {
        strip_packet_trailer: false,
        subscriber: ParticipantSid::from("PA_test"),
        publisher: ParticipantSid::from("PA_test"),
        track_sid: track,
        stream_id: "PA_test|TR_pause".into(),
        settings: Default::default(),
        adaptive_stream: false,
    }, now);
    let mut rx = None;
    offer(&mut engine, &mut client, tid, now, |change| {
        rx = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    let rx = rx.unwrap();
    let di = engine.down_by_mid[&(tid, rx)];
    assert!(engine.downs.get(di).unwrap().negotiated);
    for direction in [Direction::Inactive, Direction::RecvOnly] {
        let events = offer(&mut engine, &mut client, tid, now, |change| {
            change.set_direction(rx, direction);
        });
        let answer = events.iter().find_map(|event| match event {
            MediaEvent::LocalDescription { sdp, .. } => Some(sdp),
            _ => None,
        }).unwrap();
        assert!(!answer.contains("TR_pause"));
        assert!(!engine.down_by_mid.contains_key(&(tid, rx)));
        assert!(!engine.downs.get(di).unwrap().negotiated);
        assert!(engine.transports[&tid].retired.contains(&rx));
        assert!(engine.up_by_mid.contains_key(&(tid, tx)));
    }
    let mut fresh = None;
    let events = offer(&mut engine, &mut client, tid, now, |change| {
        fresh = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    let fresh = fresh.unwrap();
    assert_ne!(rx, fresh);
    assert_eq!(engine.down_by_mid.get(&(tid, fresh)), Some(&di));
    assert!(engine.downs.get(di).unwrap().negotiated);
    assert!(events.iter().any(|e| matches!(e,
        MediaEvent::LocalDescription { sdp, .. } if sdp.matches("a=msid:PA_test|TR_pause TR_pause").count() == 1
    )));
}

#[test]
fn unassigned_rtp_answer_matches_pion_without_phantom_senders() {
    use crate::sdp_munge::{section_direction, split_sections};
    let now = Instant::now();
    for role in [PcRole::Publisher, PcRole::Single] {
        let mut engine = engine(now);
        let tid = transport(&mut engine, role, now);
        let mut client = client(now);
        let mut change = client.sdp_api();
        for dir in [Direction::SendRecv, Direction::RecvOnly, Direction::SendOnly] {
            change.add_media(MediaKind::Audio, dir, None, None, None);
        }
        let offer = change.apply().unwrap().0.to_sdp_string();
        for (id, first, second, expected) in [
            (1, "sendrecv", "recvonly", ["recvonly", "sendonly", "recvonly"]),
            (2, "sendrecv", "recvonly", ["recvonly", "sendonly", "recvonly"]),
            (3, "recvonly", "sendrecv", ["inactive", "sendrecv", "recvonly"]),
            (4, "sendrecv", "inactive", ["recvonly", "inactive", "recvonly"]),
        ] {
            let sdp = offer
                .replacen("a=recvonly", &format!("a={second}"), 1)
                .replacen("a=sendrecv", &format!("a={first}"), 1);
            engine.on_remote_description(tid, SdpType::Offer, sdp, id, now);
            let mut events = vec![];
            engine.drain_events(&mut events);
            let answer = events.iter().find_map(|event| match event {
                MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. } => Some(sdp),
                _ => None,
            }).expect("local answer");
            let sections = split_sections(answer).1;
            assert_eq!(sections.len(), 3);
            for (sec, expected) in sections.iter().zip(expected) {
                assert_eq!(section_direction(sec), Some(expected), "{role:?} {sec}");
                assert!(!sec.contains("a=msid:") && !sec.contains("a=ssrc"), "{role:?} {sec}");
            }
        }
    }
}

#[test]
fn single_pc_video_answer_preserves_publish_bitrate_hint_and_idle_send_sections() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Single, now);
    let mut client = client(now);
    let mut change = client.sdp_api();
    let placeholder = change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    let published = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, _) = change.apply().unwrap();
    let offered = crate::sdp_munge::map_sections(&offer.to_sdp_string(), |mid, section| {
        (mid == Some(published.to_string().as_str())).then(|| {
            section.replace(
                "a=rtpmap:96 VP8/90000\r\n",
                "a=rtpmap:96 VP8/90000\r\na=fmtp:96 x-google-start-bitrate=549\r\n",
            )
        })
    });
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
            } => Some(sdp),
            _ => None,
        })
        .unwrap();
    for section in crate::sdp_munge::split_sections(answer).1 {
        if crate::sdp_munge::section_mid(section) == Some(published.to_string().as_str()) {
            assert!(section.contains("a=fmtp:96 x-google-start-bitrate=549\r\n"));
            assert!(section.contains("a=recvonly\r\n"));
        } else if crate::sdp_munge::section_mid(section) == Some(placeholder.to_string().as_str()) {
            assert!(section.contains("a=sendonly\r\n"));
            assert!(!section.contains("a=fmtp:96 "));
            assert!(!section.contains("a=msid:"));
            assert!(!section.contains("a=ssrc:"));
        }
    }
    // Repeated offers must keep the same per-m-line hint, not leak it to the
    // recvonly placeholder (which has the same PT but the opposite direction).
    engine.on_remote_description(tid, SdpType::Offer, offered, 2, now);
    events.clear();
    engine.drain_events(&mut events);
    let repeated = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp),
            _ => None,
        })
        .unwrap();
    assert_eq!(repeated.matches("x-google-start-bitrate=549").count(), 1);
}

#[test]
fn a_one_shot_whip_answer_carries_only_the_attributes_pion_writes() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Publisher, now);
    engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
    let mut client = client(now);
    let events = offer(&mut engine, &mut client, tid, now, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });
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
        .unwrap();
    assert!(
        !answer.contains("a=ice-options"),
        "pion writes `ice-options` only for `ICETricklingSupported` or an enabled renomination \
         setting, and LiveKit passes nil options to every CreateAnswer: {answer}"
    );
    let sections = crate::sdp_munge::split_sections(&answer).1;
    assert_eq!(
        sections.len(),
        1,
        "the WHIP offer has one section: {answer}"
    );
    assert_eq!(
        crate::sdp_munge::section_direction(&sections[0]),
        Some("recvonly")
    );
    assert!(
        !sections[0].contains("a=msid"),
        "a receiving section names no track: pion writes `a=msid` inside the send-parameter loop \
         after skipping a nil sender or an unbound track (`sdp.go:455-514`): {}",
        sections[0]
    );
    assert!(
        sections[0].contains("a=rtcp-mux\r\na=rtcp-rsize\r\n"),
        "`addTransceiverSDP` writes the two attributes back to back (`sdp.go:560-561`): {}",
        sections[0]
    );
}

#[test]
fn a_one_shot_whip_answer_writes_the_session_lines_pion_writes() {
    let now = Instant::now();
    let drive = |peer: &mut Rtc, edit: &dyn Fn(String) -> String| -> (String, String) {
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
        let mut change = peer.sdp_api();
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        let (offer, pending) = change.apply().unwrap();
        let raw = offer.to_sdp_string();
        engine.on_remote_description(tid, SdpType::Offer, edit(raw.clone()), 1, now);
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
            .expect("a one-shot publisher answers its offer");
        peer.sdp_api()
            .accept_answer(pending, SdpAnswer::from_sdp_string(&answer).unwrap())
            .expect("the aligned answer is still negotiable");
        (raw, answer)
    };
    let head_of = |sdp: &str| crate::sdp_munge::split_sections(sdp).0.to_string();

    // The offer str0m itself writes, which names the mixed flag at session level.
    let mut peer = client(now);
    let (raw, answer) = drive(&mut peer, &|s| s);
    assert!(
        head_of(&raw).contains("a=extmap-allow-mixed"),
        "the fixture only grades the echo rule while str0m offers the flag at session level: {raw}"
    );
    let aligned = head_of(&answer);
    assert!(
        aligned.contains("a=extmap-allow-mixed"),
        "a session-level flag in the offer is re-emitted (`peerconnection.go:3297` -> \
         `sdp.go:809-811`): {aligned}"
    );
    assert_eq!(
        aligned.matches("a=msid-semantic").count(),
        1,
        "pion appends its own `WMS *` once (`peerconnection.go:3280`): {aligned}"
    );
    assert!(
        aligned.contains("a=msid-semantic:WMS *\r\n"),
        "the answer names the semantic pion writes, not the offerer's stream: {aligned}"
    );
    let origin = aligned
        .lines()
        .find(|l| l.starts_with("o="))
        .expect("an answer has an origin line");
    assert!(
        origin.starts_with("o=- "),
        "`NewJSEPSessionDescription` fixes the username to a dash (`jsep.go:69-90`): {origin}"
    );

    // The same offer with the flag moved inside the m-line: `isExtMapAllowMixedSet`
    // (`sdp.go:1223-1231`) walks the session attributes only, so the answer loses it.
    let mut peer = client(now);
    let (_, answer) = drive(&mut peer, &|raw| {
        let (head, secs) = crate::sdp_munge::split_sections(&raw);
        let nl = if raw.contains("\r\n") { "\r\n" } else { "\n" };
        let session: String = head
            .split_inclusive('\n')
            .filter(|l| !l.starts_with("a=extmap-allow-mixed"))
            .collect();
        assert!(
            session.len() < head.len(),
            "the offer has a session-level flag to move: {head}"
        );
        format!(
            "{}{}a=extmap-allow-mixed{}{}",
            session,
            secs[0],
            nl,
            secs[1..].concat()
        )
    });
    assert!(
        !head_of(&answer).contains("a=extmap-allow-mixed"),
        "a media-level flag in the offer never reaches the answer, and str0m's unconditional \
         session line has no Go counterpart: {}",
        head_of(&answer)
    );
}

#[test]
fn a_whip_answer_names_the_fingerprint_once_at_session_level_and_closes_its_candidates() {
    let now = Instant::now();
    let drive = |one_shot: bool| -> String {
        let mut peer = client(now);
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.transports.get_mut(&tid).unwrap().spec.one_shot = one_shot;
        let mut change = peer.sdp_api();
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        let (offer, pending) = change.apply().unwrap();
        engine.on_remote_description(tid, SdpType::Offer, offer.to_sdp_string(), 1, now);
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
            .expect("a publisher answers its offer");
        peer.sdp_api()
            .accept_answer(pending, SdpAnswer::from_sdp_string(&answer).unwrap())
            .expect("an answer with only a session fingerprint is still negotiable");
        answer
    };

    // `GetAnswer` waits for gathering on the one-shot route, the WS site answers mid-gathering.
    for (one_shot, closes) in [(true, true), (false, false)] {
        let answer = drive(one_shot);
        let (head, sections) = crate::sdp_munge::split_sections(&answer);
        assert!(
            !sections.is_empty(),
            "the offer has a media section to answer: {answer}"
        );
        assert_eq!(
            head.matches("a=fingerprint").count(),
            1,
            "one_shot={one_shot}: pion writes the fingerprint in the session part, so an answer \
             that lost it during the hoist names none and an unaligned one names none here either"
        );
        assert!(
            head.contains("a=fingerprint:sha-256 "),
            "the hoisted line keeps its hash function: {head}"
        );
        assert!(
            sections.iter().all(|s| !s.contains("a=fingerprint")),
            "`addTransceiverSDP` only writes a section fingerprint in media-level mode \
             (`sdp.go:654-656`), which LiveKit never enables: {answer}"
        );
        let ends_closed = |s: &str| {
            s.trim_end_matches(['\r', '\n'])
                .ends_with("a=end-of-candidates")
        };
        assert_eq!(
            ends_closed(sections[0]),
            closes,
            "one_shot={one_shot}: `addCandidatesToMediaDescriptions` closes the list once \
             gathering is complete (`sdp.go:347-356`)"
        );
        assert!(
            sections
                .iter()
                .skip(1)
                .all(|s| !s.contains("a=end-of-candidates")),
            "`populateLocalCandidates` only ever touches `MediaDescriptions[0]` \
             (`sdp.go:428-433`): {answer}"
        );
    }
}

#[test]
fn an_unbundled_publisher_offer_is_answered_on_one_transport_at_port_zero() {
    let now = Instant::now();
    let drive = |strip_group: bool, one_shot: bool| -> (String, Option<String>) {
        let mut peer = client(now);
        let mut engine = engine(now);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/vp8".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.transports.get_mut(&tid).unwrap().spec.one_shot = one_shot;
        let mut change = peer.sdp_api();
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let (offer, _) = change.apply().expect("a two-section client offer");
        let text = offer.to_sdp_string();
        assert!(
            text.contains("a=group:BUNDLE "),
            "str0m bundles what it builds, so the unbundled shape has to be made: {text}"
        );
        let sent = if strip_group {
            text.lines()
                .filter(|l| !l.starts_with("a=group"))
                .collect::<Vec<_>>()
                .join("\r\n")
                + "\r\n"
        } else {
            text
        };
        engine.on_remote_description(tid, SdpType::Offer, sent, 1, now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        let answer = events.iter().find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp.clone()),
            _ => None,
        });
        let rejected = events.iter().find_map(|e| match e {
            MediaEvent::RemoteDescriptionRejected { message, .. } => Some(message.clone()),
            _ => None,
        });
        (answer.unwrap_or_default(), rejected)
    };
    let port = |section: &str| {
        section
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .map(str::to_owned)
    };

    // The bundled control shows the port rule is driven by the offer, not by the section count.
    let (bundled, rejected) = drive(false, true);
    assert_eq!(
        rejected, None,
        "a bundled two-section offer answers: {bundled}"
    );
    let (head, sections) = crate::sdp_munge::split_sections(&bundled);
    assert_eq!(
        sections.len(),
        2,
        "the control answers both sections: {bundled}"
    );
    assert!(
        head.lines().any(|l| l.starts_with("a=group:BUNDLE ")),
        "a bundled answer names its group: {head}"
    );
    assert!(
        sections.iter().all(|s| port(s).as_deref() == Some("9")),
        "and keeps the ports: {bundled}"
    );

    let (answer, rejected) = drive(true, true);
    assert_eq!(
        rejected, None,
        "pion answers an offer whose session part has no `a=group` with 201, so the engine must not \
         reject it (`peerconnection.go:3457-3461`)"
    );
    let (head, sections) = crate::sdp_munge::split_sections(&answer);
    assert!(
        !head.lines().any(|l| l.starts_with("a=group")),
        "`bundleCount` is 0, so `populateSDP` writes no group line (`sdp.go:818-820`): {head}"
    );
    assert_eq!(sections.len(), 2, "both sections are answered: {answer}");
    for section in &sections {
        assert_eq!(
            port(section).as_deref(),
            Some("0"),
            "`bundleMatch` misses the section, so its port is zeroed (`sdp.go:781-786`)"
        );
    }
    let ufrag = |s: &str| {
        s.lines()
            .find(|l| l.starts_with("a=ice-ufrag:"))
            .map(|l| l.to_owned())
    };
    assert_eq!(
        ufrag(sections[0]),
        ufrag(sections[1]),
        "the sections still share one ICE transport, like Go's answer: {answer}"
    );
    assert_eq!(
        head.matches("a=fingerprint").count(),
        1,
        "the answer pass still runs on this shape: {head}"
    );

    // The same seam serves the WebSocket-shaped transport, which answers mid-gathering
    // (`transport.go:3012`): the group/port rule belongs to `populateSDP`, not to the one-shot wait,
    // so the shape is unchanged when `one_shot` is false.
    let (ws, rejected) = drive(true, false);
    assert_eq!(
        rejected, None,
        "the WS-shaped transport answers an unbundled offer too: {ws}"
    );
    let (ws_head, ws_sections) = crate::sdp_munge::split_sections(&ws);
    assert_eq!(ws_sections.len(), 2, "both sections are answered: {ws}");
    assert!(
        !ws_head.lines().any(|l| l.starts_with("a=group")),
        "and the group line stays absent: {ws_head}"
    );
    assert!(
        ws_sections.iter().all(|s| port(s).as_deref() == Some("0")),
        "with every port zeroed: {ws}"
    );
}

#[test]
fn actual_av1_answer_retains_hint_on_retired_mid_without_leaking_to_new_mid() {
    use crate::sdp_munge::{map_sections, section_direction, section_mid, split_sections};

    let mut missing_inactive_hints = Vec::new();
    for (role, hint_subscriber) in [
        (PcRole::Single, false),
        (PcRole::Single, true),
        (PcRole::Publisher, false),
    ] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/av1".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, role, now);
        let mut peer = client(now);
        let mut change = peer.sdp_api();
        let subscriber = (role == PcRole::Single)
            .then(|| change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None));
        let original = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let (initial_offer, pending) = change.apply().expect("actual AV1 offer");
        let bitrate = if role == PcRole::Single { 1000 } else { 987 };
        let hint = format!("x-google-start-bitrate={bitrate}");
        let chrome_fmtp = |sdp: &str, initial: bool| {
            map_sections(sdp, |mid, section| {
                let rtpmap = section
                    .lines()
                    .find(|line| line.eq_ignore_ascii_case("a=rtpmap:45 AV1/90000"))?;
                let mut fmtp = "a=fmtp:45 level-idx=5;profile=0;tier=0".to_owned();
                // The recorded Chromium single-PC offer contains the same hint
                // on its receive-only placeholder and on its actual publisher.
                if initial
                    && (mid == Some(original.to_string().as_str())
                        || (hint_subscriber && subscriber.is_some_and(|id| mid == Some(id.to_string().as_str()))))
                {
                    fmtp.push(';');
                    fmtp.push_str(&hint);
                }
                Some(
                    if let Some(previous) =
                        section.lines().find(|line| line.starts_with("a=fmtp:45 "))
                    {
                        section.replace(previous, &fmtp)
                    } else {
                        section.replace(rtpmap, &format!("{rtpmap}\r\n{fmtp}"))
                    },
                )
            })
        };
        let initial_offer = chrome_fmtp(&initial_offer.to_sdp_string(), true);

        let answer = |engine: &mut MediaEngine, sdp: String, sequence| {
            engine.on_remote_description(tid, SdpType::Offer, sdp, sequence, now);
            let mut events = vec![];
            engine.drain_events(&mut events);
            events
                .into_iter()
                .find_map(|event| match event {
                    MediaEvent::LocalDescription {
                        kind: SdpType::Answer,
                        sdp,
                        ..
                    } => Some(sdp),
                    _ => None,
                })
                .expect("server emitted its real local SDP answer")
        };
        let fmtp = |phase: &str, sdp: &str, mid: Mid, direction: &str| {
            let section = split_sections(sdp)
                .1
                .into_iter()
                .find(|section| section_mid(section) == Some(mid.to_string().as_str()))
                .unwrap_or_else(|| panic!("{role:?} {phase}: actual answer is missing MID {mid}"));
            assert_eq!(
                section_direction(section),
                Some(direction),
                "{role:?} {phase} MID {mid} actual direction",
            );
            assert!(
                section
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("a=rtpmap:45 AV1/90000")),
                "{role:?} {phase} MID {mid} must advertise actual AV1 PT45",
            );
            let mut parameters = section
                .lines()
                .filter_map(|line| line.strip_prefix("a=fmtp:45 "));
            let fmtp = parameters.next().map(str::to_owned);
            assert!(
                parameters.next().is_none(),
                "{role:?} {phase} MID {mid} duplicate fmtp"
            );
            println!(
                "AV1_SDP role={role:?} phase={phase} mid={mid} direction={direction} pt=45 fmtp={fmtp:?}"
            );
            fmtp
        };
        let has_expected_hint = |params: Option<&str>| {
            params.is_some_and(|params| params.split(';').any(|value| value.trim() == hint))
        };
        let assert_unhinted = |phase, params: Option<String>| {
            assert!(
                params.is_none_or(|params| !params.contains("x-google-start-bitrate")),
                "{role:?} {phase} must not inherit the original publishing hint",
            );
        };

        let initial = answer(&mut engine, initial_offer, 1);
        let initial_fmtp = fmtp("initial_publisher", &initial, original, "recvonly");
        assert!(
            has_expected_hint(initial_fmtp.as_deref()),
            "{role:?} initial published MID must carry the exact supplied hint",
        );
        if let Some(subscriber) = subscriber {
            let actual = fmtp("initial_subscriber", &initial, subscriber, "sendonly");
            if hint_subscriber {
                // Pion echoes the fmtp offered on this MID, independently of the publisher.
                assert_eq!(actual, Some(format!("level-idx=5;profile=0;tier=0;{hint}")));
            } else {
                assert_unhinted("initial_subscriber", actual);
            }
        }
        peer.sdp_api()
            .accept_answer(pending, SdpAnswer::from_sdp_string(&initial).unwrap())
            .unwrap();
        let original_track = TrackSid::from("TR_av1_original_bitrate");
        engine.bind_track(tid, &original.to_string(), original_track.clone(), now);
        engine.unpublish(&original_track, now);
        let mut change = peer.sdp_api();
        change.set_direction(original, Direction::Inactive);
        let replacement = change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        assert_ne!(original, replacement);
        let (replacement_offer, pending) = change.apply().expect("actual replacement offer");
        let replacement_offer = chrome_fmtp(&replacement_offer.to_sdp_string(), false);
        assert!(!replacement_offer.contains("x-google-start-bitrate"));
        let replacement_answer = answer(&mut engine, replacement_offer, 2);
        assert_unhinted(
            "replacement_publisher",
            fmtp(
                "replacement_publisher",
                &replacement_answer,
                replacement,
                "recvonly",
            ),
        );
        if let Some(subscriber) = subscriber {
            assert_unhinted(
                "replacement_subscriber",
                fmtp(
                    "replacement_subscriber",
                    &replacement_answer,
                    subscriber,
                    "sendonly",
                ),
            );
        }
        let inactive_fmtp = fmtp(
            "retired_publisher",
            &replacement_answer,
            original,
            "inactive",
        );
        if !has_expected_hint(inactive_fmtp.as_deref()) {
            missing_inactive_hints.push((role, original, inactive_fmtp));
        }
        peer.sdp_api()
            .accept_answer(
                pending,
                SdpAnswer::from_sdp_string(&replacement_answer).unwrap(),
            )
            .unwrap();
    }
    assert!(
        missing_inactive_hints.is_empty(),
        "fixed Go retains the exact original negotiated hint on both inactive MIDs: {missing_inactive_hints:?}",
    );
}

/// Real ICE/DTLS/SRTP/TWCC endpoints over a deterministic bounded packet link.
/// No fake capacity override is used: the subscriber's feedback drives BWE.
#[test]
fn bandwidth_limited_webrtc_link_pauses_and_recovers_video() {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use std::collections::VecDeque;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.playout_delay = Some((30, 90));
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());
    let pub_tid = transport(&mut engine, PcRole::Publisher, start);
    let server_addr = "127.0.0.1:9301".parse().unwrap();
    let pub_addr = "127.0.0.1:9302".parse().unwrap();
    let sub_addr = "127.0.0.1:9303".parse().unwrap();
    let t = engine.transports.get_mut(&pub_tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    t.spec.primary = false;
    let mut publisher = client(start);
    publisher.add_local_candidate(Candidate::host(pub_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(
        &mut engine,
        &mut publisher,
        pub_tid,
        start,
        |change| {
            change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        },
    ));
    let track = TrackSid::from("TR_congestion");
    engine.bind_track(pub_tid, &tx_mid.to_string(), track.clone(), start);
    let sub_tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: false,
            id: sub_tid,
            participant: "PA_test".into(),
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
    let mut subscriber = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_raw_packets(true)
        .set_extension(6, str0m::rtp::Extension::PlayoutDelay)
        .build(start);
    subscriber.add_local_candidate(Candidate::host(sub_addr, "udp").unwrap());
    answer_server_offer(&mut engine, &mut subscriber, sub_tid, start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_test".into(),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_congestion".into(),
            settings: TrackSettings::default(),
            adaptive_stream: true,
        },
        start,
    );
    let negotiated = start + Duration::from_millis(160);
    engine.handle_timeout(negotiated);
    answer_server_offer(&mut engine, &mut subscriber, sub_tid, negotiated);

    let mut queue = VecDeque::<Vec<u8>>::new();
    let mut queued = 0usize;
    let mut tokens = 0u64;
    let mut delay_changes = Vec::new();
    let mut primary = None;
    let mut frames_before = 0;
    let mut frames_recovered = 0;
    let mut paused_at = None;
    let mut resumed_at = None;
    let mut events = Vec::new();
    let mut dropped = 0;
    let mut throttled_ticks = 0;

    // Synthetic VP8 keyframe body. Endpoints validate RTP framing/feedback, not
    // video pixels; decoded browser video has its separate official-SDK gate.
    let mut keyframe = vec![0u8; 2200];
    keyframe[..10].copy_from_slice(&[0x10, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]);
    for tick in 0..70000u64 {
        let now = negotiated + Duration::from_millis(tick);
        publisher.handle_input(Input::Timeout(now)).unwrap();
        subscriber.handle_input(Input::Timeout(now)).unwrap();
        if publisher.is_connected() && tick.is_multiple_of(30) {
            let writer = publisher.writer(tx_mid).unwrap();
            let pt = writer
                .payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Vp8)
                .unwrap()
                .pt();
            writer
                .write(
                    pt,
                    now,
                    MediaTime::new(tick * 90, Frequency::NINETY_KHZ),
                    keyframe.clone(),
                )
                .unwrap();
        }
        for (peer, tid, addr, receiving) in [
            (&mut publisher, pub_tid, pub_addr, false),
            (&mut subscriber, sub_tid, sub_addr, true),
        ] {
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(p) => engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    }),
                    Output::Event(Event::RawPacket(packet)) if receiving => {
                        // Receiver reports acknowledge RTP even when a missing
                        // fragment prevents delivery of the complete frame.
                        if let str0m::rtp::RawPacket::RtpRx(header, _) = *packet {
                            let min = header.ext_vals.play_delay_min;
                            if !header.has_padding && primary.is_none() {
                                primary.get_or_insert(header.ssrc);
                            }
                            if primary == Some(header.ssrc) && !header.has_padding {
                                assert_eq!(
                                    header.ext_vals.play_delay_max,
                                    min.map(|_| MediaTime::from_millis(90))
                                );
                                if delay_changes.last() != Some(&min) {
                                    delay_changes.push(min);
                                }
                            }
                        }
                    }
                    Output::Event(Event::MediaData(_)) if receiving => {
                        if tick < 5000 {
                            frames_before += 1;
                        }
                        if tick >= 45000 {
                            frames_recovered += 1;
                        }
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        engine.handle_timeout(now);
        engine.drain_events(&mut events);
        let transport = &engine.transports[&sub_tid];
        for event in events.drain(..) {
            if let MediaEvent::StreamState { track_sid, state, .. } = event
                && track_sid == track
            {
                match state {
                    rtc_core::model::StreamState::Paused => {
                        assert_eq!(transport.paused_video_tracks, 1);
                        if paused_at.is_none() {
                            assert!(transport.estimator_congested());
                            assert!(matches!(transport.capacity(), Some(1..500_000)));
                            paused_at = Some(tick);
                        }
                    }
                    rtc_core::model::StreamState::Active if paused_at.is_some() => {
                        assert_eq!(transport.paused_video_tracks, 0);
                        resumed_at.get_or_insert(tick);
                    }
                    _ => {}
                }
            }
        }
        let capacity: u64 = if (5000..25000).contains(&tick) {
            100_000
        } else {
            3_000_000
        };
        tokens = tokens
            .saturating_add(capacity / 8000)
            .min((capacity / 32).max(1500));
        for (destination, bytes) in packets.0.lock().unwrap().drain(..) {
            if destination == pub_addr {
                publisher
                    .handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server_addr, destination, &bytes).unwrap(),
                    ))
                    .unwrap();
            } else {
                assert_eq!(destination, sub_addr);
                if queued + bytes.len() > (capacity / 32).max(1500) as usize {
                    dropped += 1;
                } else {
                    queued += bytes.len();
                    queue.push_back(bytes);
                }
            }
        }
        if queue
            .front()
            .is_some_and(|packet| packet.len() as u64 > tokens)
        {
            throttled_ticks += 1;
        }
        while queue
            .front()
            .is_some_and(|packet| packet.len() as u64 <= tokens)
        {
            let packet = queue.pop_front().unwrap();
            queued -= packet.len();
            tokens -= packet.len() as u64;
            subscriber
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, sub_addr, &packet).unwrap(),
                ))
                .unwrap();
        }
        // A cold zero is not a capacity measurement. Go can enter
        // Congested on the last queued feedback after the link opens.
        // Demand an immediate pause on the first constrained estimate.
        if paused_at.is_none() && transport.estimator_congested()
            && transport.capacity().is_some_and(|bps| bps < 500_000)
        {
            panic!("low capacity without a pause notification at {tick}ms");
        }
    }
    let stats = engine.stats();
    eprintln!(
        "bounded-link frames before={frames_before}, recovered={frames_recovered}, throttled={throttled_ticks}, drops={dropped}, paused={paused_at:?}, resumed={resumed_at:?}, final_capacity={:?}, probes={}/{}/{}",
        engine.transports[&sub_tid].capacity(),
        stats.probe_attempts,
        stats.probe_successes,
        stats.probe_failures
    );
    let send_side = engine.transports[&sub_tid]
        .send_side
        .as_ref()
        .expect("native mode owns the send-side estimator")
        .stats();
    eprintln!("probe padding stats: {send_side:?}");
    // Feedback timing may yield intermediate steps during recovery.
    // Require acknowledged limits before loss, under loss and after recovery.
    let low = MediaTime::from_millis(30);
    let high = MediaTime::from_millis(90);
    assert!(delay_changes.starts_with(&[Some(low), None]), "{delay_changes:?}");
    assert!(delay_changes.windows(2).any(|w| w == [Some(high), None]), "{delay_changes:?}");
    assert!(delay_changes.ends_with(&[Some(low), None]), "{delay_changes:?}");
    assert!(delay_changes.iter().flatten().all(|v| (low..=high).contains(v)));
    assert!(
        frames_before > 30,
        "initial media did not flow: {frames_before}"
    );
    assert!(throttled_ticks > 0 && dropped > 0);
    // Queue budget is capacity / 32 bytes (250 ms at capacity), plus
    // one 50 ms TWCC interval for its final loss indications.
    let pause = paused_at.expect("no bandwidth pause on the bounded link");
    assert!((5000..=25_300).contains(&pause), "pause at {pause}ms");
    let resume = resumed_at.expect("no active notification after pause");
    assert!(resume > pause && resume < 45_000, "resume at {resume}ms");
    assert!(
        stats.probe_attempts > 0,
        "no real TWCC probe demand was issued"
    );
    assert!(
        stats.probe_successes > 0,
        "no probe confirmed capacity through TWCC feedback"
    );
    assert!(
        frames_recovered > 30,
        "video failed to recover: frames={frames_recovered}, budget={:?}, probes={}/{}/{}",
        engine.transports[&sub_tid].capacity(),
        stats.probe_attempts,
        stats.probe_successes,
        stats.probe_failures
    );
    // Upstream `handleSignalSendProbe` charges the prober with what
    // `WriteProbePackets` actually returned, so a bucket that advances is
    // evidence of bytes on the wire, not of a request. Here the producer of
    // those bytes is the vendor probe window opened by the cluster switch, and
    // the meter is the authenticated send-side boundary, so the same claim is
    // checkable only against emitted padding datagrams.
    assert!(
        send_side.padding_packets > 0 && send_side.padding_bytes > 0,
        "the probe window opened but never emitted a padding datagram: {send_side:?}"
    );
    assert!(
        send_side.probe_bucket_bytes > 0,
        "padding was emitted but nothing reached the prober bucket, so the cluster \
         goal was never charged and cannot have been met by traffic: {send_side:?}"
    );
    assert_eq!(
        send_side.probe_bucket_bytes + send_side.uncharged_padding_bytes,
        send_side.padding_bytes,
        "every emitted padding octet must be accounted exactly once, either charged \
         to the open cluster or recorded as uncharged: {send_side:?}"
    );
    // The charge is gated on the cluster stamp that the switch installs, which
    // is Go's per-track `SetProbeClusterId` in `handleSignalProbeClusterSwitch`.
    // Without an accepted cluster there is nothing to charge, so a bucket that
    // advanced while no cluster started would mean padding was billed to a
    // cluster that never existed.
    assert!(
        send_side.cluster_starts > 0,
        "a charged bucket requires an accepted cluster start: {send_side:?}"
    );
}

#[test]
fn add_track_vp9_primary_selects_vp9_even_when_browser_offers_vp8_first() {
    use rtc_core::media_api::{MediaCommand, PublishedTrackSpec};
    use rtc_core::model::{TrackCodec, TrackKind, TrackSource};
    let now = Instant::now();
    let mut engine = engine(now);
    for mime in ["video/vp8", "video/vp9", "video/rtx"] {
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: mime.into(),
            fmtp_line: String::new(),
        });
    }
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                backup_codec_policy: Default::default(),
                sid: TrackSid::from("TR_vp9"),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "vp9-camera".into(),
                layers: vec![],
                codecs: vec![TrackCodec {
                    mime_type: "video/vp9".into(),
                    cid: "vp9-camera".into(),
                    ..Default::default()
                }],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
            },
        },
        now,
    );
    let mut client = client(now);
    let mut change = client.sdp_api();
    let mid = change.add_media(
        MediaKind::Video,
        Direction::SendOnly,
        None,
        Some("vp9-camera".into()),
        None,
    );
    let (offer, pending) = change.apply().unwrap();
    let offered = offer.to_sdp_string();
    let offered_section = crate::sdp_munge::split_sections(&offered).1[0];
    let offered_first = offered_section
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(3)
        .unwrap();
    assert!(
        offered_section.contains(&format!("a=rtpmap:{offered_first} VP8/90000")),
        "fixture must reproduce the browser's VP8-first offer"
    );
    engine.on_remote_description(tid, SdpType::Offer, offered, 1, now);
    let mut events = vec![];
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp),
            _ => None,
        })
        .unwrap();
    let section = crate::sdp_munge::split_sections(answer)
        .1
        .into_iter()
        .find(|section| crate::sdp_munge::section_mid(section) == Some(mid.to_string().as_str()))
        .unwrap();
    let pt = section
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(3)
        .unwrap();
    assert!(
        section.contains(&format!("a=rtpmap:{pt} VP9/90000")),
        "AddTrack codec must lead the answer: {section}"
    );
    client
        .sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
}

/// Exercises vendor metadata preservation and output fragment flags through
/// real public str0m APIs, ICE/DTLS/SRTP, and the engine's AV1 forwarding path.
/// The AV1 bytes are syntactically valid OBUs, not a pixel-decoding fixture;
/// real Chrome decoder acceptance is a separate interoperability gate.
#[test]
fn av1_fragmented_dd_metadata_survives_public_webrtc_frame_pipeline() {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use std::sync::{Arc, Mutex};
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::rtp::{Extension, ExtensionValues, FrameUserExtensions, UserExtensionValues};
    use str0m::{Candidate, Event, Input, Output};
    #[derive(Debug)]
    struct RecordedDd(Arc<Mutex<Vec<Vec<u8>>>>);
    impl str0m::rtp::ExtensionSerializer for RecordedDd {
        fn write_to(&self, out: &mut [u8], values: &ExtensionValues) -> usize {
            let n = str0m::rtp::ExtensionSerializer::write_to(&crate::av1::Serializer, out, values);
            if n > 0 {
                self.0.lock().unwrap().push(out[..n].to_vec());
            }
            n
        }
        fn parse_value(&self, input: &[u8], values: &mut ExtensionValues) -> bool {
            str0m::rtp::ExtensionSerializer::parse_value(&crate::av1::Serializer, input, values)
        }
        fn is_video(&self) -> bool {
            true
        }
        fn is_audio(&self) -> bool {
            false
        }
        fn requires_two_byte_form(&self, _: &ExtensionValues) -> bool {
            true
        }
    }
    let source_dd = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/av1".into(),
        fmtp_line: String::new(),
    });
    engine.cfg.rtc.congestion_control.enabled = false;
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr = "127.0.0.1:9401".parse().unwrap();
    let client_addr = "127.0.0.1:9402".parse().unwrap();
    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .set_extension(
            13,
            Extension::with_serializer(crate::av1::URI, RecordedDd(source_dd.clone())),
        )
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        change.add_channel("_reliable".into());
    }));
    let track = TrackSid::from("TR_dd_pipeline");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_test".into(),
            track_sid: track,
            stream_id: "PA_test|TR_dd_pipeline".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    let mut rx_mid = None;
    offer(&mut engine, &mut client, tid, start, |change| {
        rx_mid = Some(change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None));
    });
    let rx_mid = rx_mid.unwrap();
    // One complete independent frame, with an attached S0T0 structure.
    let raw: Arc<[u8]> = Arc::from([192, 0, 0, 128, 0, 59, 64, 128, 119, 128, 67, 128]);
    let mut raw_values = UserExtensionValues::default();
    raw_values.set(crate::av1::RawDescriptor(raw));
    let mut values = ExtensionValues::default();
    values
        .user_values
        .set(FrameUserExtensions(vec![raw_values]));
    let mut data = vec![0x0a, 1, 0, 0x36, 0, 0x80, 0x20]; // sequence OBU + frame OBU, payload length 4096
    data.extend(vec![0; 4096]);
    let picture = crate::av1::Receiver::default()
        .picture(&data, &values, true)
        .unwrap();
    let prepared = crate::av1::Forwarder::default()
        .prepare(&picture, &data, 0)
        .unwrap();
    let mut stage = 0;
    let mut deadline = 0;
    let mut drop_next_media_packet = false;
    let mut dropped_packets = 0;
    let mut blocked_packet = None;
    let mut loss_timestamp = None;
    let mut media_pt = None;
    let mut repair_pt = None;
    let mut saw_initial_dd = false;
    let mut recovery_source_dd_start = None;
    for tick in 0..3000u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if (stage == 2 || stage == 4) && tick >= deadline {
            stage += 1;
        }
        if client.is_connected() && tick.is_multiple_of(20) && matches!(stage, 0 | 1 | 3 | 5) {
            let writer = client.writer(tx_mid).unwrap();
            let pt = writer
                .payload_params()
                .find(|params| params.spec().codec == str0m::format::Codec::Av1)
                .unwrap()
                .pt();
            media_pt = Some(*pt);
            repair_pt = writer
                .payload_params()
                .find(|params| params.pt() == pt)
                .and_then(|params| params.resend())
                .map(|pt| *pt);
            let mut body = data.clone();
            let writer = match stage {
                1 => {
                    *body.last_mut().unwrap() = 1;
                    stage = 2;
                    deadline = tick + 40;
                    writer
                }
                3 => {
                    *body.last_mut().unwrap() = 2;
                    stage = 4;
                    deadline = tick + 60;
                    drop_next_media_packet = true;
                    loss_timestamp = Some((tick * 900) as u32);
                    writer.user_extension_value(prepared.descriptor.clone())
                }
                5 => {
                    recovery_source_dd_start = Some(source_dd.lock().unwrap().len());
                    *body.last_mut().unwrap() = 3;
                    stage = 6;
                    writer.user_extension_value(prepared.descriptor.clone())
                }
                _ => writer.user_extension_value(prepared.descriptor.clone()),
            };
            writer
                .write(
                    pt,
                    now,
                    MediaTime::new(tick * 900, Frequency::NINETY_KHZ),
                    body,
                )
                .unwrap();
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(packet) => {
                    let bytes = &packet.contents;
                    let media_header = if bytes.len() >= 12
                        && bytes[0] & 0xc0 == 0x80
                        && Some(bytes[1] & 0x7f) == media_pt
                    {
                        Some((
                            u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
                            u16::from_be_bytes(bytes[2..4].try_into().unwrap()),
                        ))
                    } else {
                        None
                    };
                    let blocked_repair = bytes.len() >= 12
                        && bytes[0] & 0xc0 == 0x80
                        && Some(bytes[1] & 0x7f) == repair_pt
                        && Some(u32::from_be_bytes(bytes[4..8].try_into().unwrap()))
                            == loss_timestamp;
                    if blocked_repair
                        || (media_header.is_some()
                            && ((drop_next_media_packet
                                && media_header.map(|header| header.0) == loss_timestamp)
                                || blocked_packet == media_header))
                    {
                        drop_next_media_packet = false;
                        if media_header.is_some() {
                            blocked_packet = media_header;
                        }
                        dropped_packets += 1;
                    } else {
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: bytes,
                            received_at: now,
                        });
                    }
                }
                Output::Event(Event::MediaData(received)) if received.mid == rx_mid => {
                    let marker = *received.data.last().unwrap();
                    assert!(
                        !matches!(marker, 1 | 2),
                        "frame with missing DD or missing RTP fragment was forwarded: marker={marker}, dropped={dropped_packets}, len={}",
                        received.data.len()
                    );
                    let mut expected = data.clone();
                    *expected.last_mut().unwrap() = marker;
                    assert_eq!(received.data.as_ref(), expected.as_slice());
                    if marker == 0 {
                        let packets = &received
                            .ext_vals
                            .user_values
                            .get::<FrameUserExtensions>()
                            .unwrap()
                            .0;
                        let descriptors: Vec<_> = packets
                            .iter()
                            .filter_map(|values| values.get::<crate::av1::RawDescriptor>())
                            .collect();
                        assert!(descriptors.len() >= 3, "actual fragmented frame required");
                        assert_ne!(descriptors[0].0[0] & 0x80, 0);
                        assert_eq!(descriptors[0].0[0] & 0x40, 0);
                        assert!(
                            descriptors[0].0.len() > 3,
                            "attached template must survive the first packet"
                        );
                        for descriptor in &descriptors[1..descriptors.len() - 1] {
                            assert_eq!(descriptor.0[0] & 0xc0, 0);
                        }
                        assert_eq!(descriptors.last().unwrap().0[0] & 0xc0, 0x40);
                        let source_wire = source_dd.lock().unwrap().clone();
                        assert!(
                            source_wire.iter().any(|raw| raw[0] & 0x80 != 0
                                && raw.len() > 3
                                && raw[3] & 0x80 != 0),
                            "source FrameWriter actually wrote an attached first descriptor"
                        );
                        let following_source: Vec<_> = source_wire
                            .iter()
                            .filter(|raw| raw[0] & 0x80 == 0)
                            .collect();
                        assert!(
                            following_source.len() >= 2
                                && following_source.iter().all(|raw| raw.len() == 3),
                            "actual source continuations are bare three-byte DDs, not repeated attached structures"
                        );
                        // Original DD selector publishes the selected active mask on
                        // every non-attached packet. One target adds one extension
                        // byte, while the attached structure must not be repeated.
                        assert!(
                            descriptors[1..]
                                .iter()
                                .all(|descriptor| descriptor.0.len() == 4
                                    && descriptor.0[3] & 0x80 == 0
                                    && descriptor.0[3] & 0x40 != 0)
                        );
                        saw_initial_dd = true;
                    } else {
                        assert_eq!(
                            marker, 3,
                            "only the complete recovery frame may follow the initial DD frame"
                        );
                        assert!(
                            saw_initial_dd,
                            "initial marker0 must first pass all original fragmented DD metadata assertions"
                        );
                        let records = source_dd.lock().unwrap();
                        let start=recovery_source_dd_start.expect("recovery source frame was actually serialized with its valid descriptor");
                        assert!(
                            records[start..].iter().any(|raw| raw.len() > 3
                                && raw[0] & 0x80 != 0
                                && raw[3] & 0x80 != 0),
                            "recovery source really sent an attached first DD, not an absent source extension"
                        );
                        assert!(
                            received
                                .ext_vals
                                .user_values
                                .get::<crate::av1::RawDescriptor>()
                                .is_none()
                        );
                        assert!(
                            received
                                .ext_vals
                                .user_values
                                .get::<FrameUserExtensions>()
                                .is_none_or(|packets| packets.0.iter().all(|values| values
                                    .get::<crate::av1::RawDescriptor>()
                                    .is_none())),
                            "fixed Go selector remains unfiltered after missingDD: source DD reappearance must not produce receiver DD"
                        );
                    }
                    if marker == 3 {
                        assert!(dropped_packets >= 1);
                        // Same-owner diagnostics must come from this actual
                        // encrypted media exchange, including fragmented RTP.
                        let snapshot = engine.debug_snapshot(now);
                        let published = &snapshot.published[&TrackSid::from("TR_dd_pipeline")];
                        assert_eq!(published.publisher, ParticipantSid::from("PA_test"));
                        assert!(
                            published
                                .receivers
                                .iter()
                                .any(|receiver| receiver.mime == "video/AV1"
                                    && !receiver.up_tracks.is_empty())
                        );
                        let down = &published.down_tracks[0];
                        assert_eq!(down.bind_state, rtc_core::media_debug::BindDebug::Bound);
                        assert!(down.ssrc.is_some());
                        let last = down.last_packet.expect("emitted primary packet");
                        let previous = down.second_last_packet.expect("fragmented primary history");
                        assert!(last.sequence > previous.sequence);
                        assert!(last.marker);
                        if let Some(report) = down.sender_report {
                            assert!(report.packet_count > 0);
                        }
                        return;
                    }
                    if stage == 0 {
                        stage = 1;
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for bytes in outbound {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
    }
    panic!("AV1/DD public API metadata path did not converge");
}

fn peer_stats_allocation_fixture(start: Instant) -> (MediaEngine, TransportId, usize) {
    let (engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    (engine, tid, di)
}

fn peer_stats_connected_fixture(
    start: Instant,
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    video_bind_fixture(start, false, |_, _| {})
}

#[test]
fn subscriber_refresh_uses_the_latest_settings_before_debounce() {
    let now = Instant::now();
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(now);
    let d = engine.downs.get_mut(di).unwrap();
    let ui = d.up;
    let mut requested = d.settings.clone();
    requested.disabled = true;
    requested.fec = Some(rtc_core::model::FecProtection { mode: 2, level: 2 });
    assert!(!d.update_settings(requested, now));
    assert!(!d.sub_muted);
    engine.refresh_down_layers(ui, now);
    let d = engine.downs.get(di).unwrap();
    assert!(d.sub_muted);
    assert_eq!(
        d.fec_protection,
        crate::fec_send_flow::protection_from_proto(2, 2)
    );
    assert!(d.settings_deadline().is_none());
}

#[test]
fn subscriber_refresh_restore_supersedes_a_pending_disable() {
    let now = Instant::now();
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(now);
    let d = engine.downs.get_mut(di).unwrap();
    let mut restored = d.spec.clone();
    restored.settings = d.settings.clone();
    let mut hidden = d.settings.clone();
    hidden.disabled = true;
    assert!(!d.update_settings(hidden, now));
    let due = d.settings_deadline().unwrap();
    engine.subscribe(restored, now);
    engine.down_timers(due);
    let d = engine.downs.get(di).unwrap();
    assert!(!d.sub_muted);
    assert!(!d.settings.disabled);
}

#[test]
fn unmute_defers_pli_until_subscriber_is_writable() {
    let start = Instant::now();
    let (engine, _, di, _, _) = video_bind_fixture(start, false, |engine, di| {
        let sid = engine.downs.get(di).unwrap().spec.track_sid.clone();
        engine.set_publisher_muted(&sid, true, start);
        engine.set_publisher_muted(&sid, false, start);
        assert_eq!(engine.io.plis, 0);
        assert!(
            engine
                .downs
                .get(di)
                .unwrap()
                .layer_lock_deadline()
                .is_none()
        );
    });
    assert_eq!(engine.io.plis, 1);
    assert!(
        engine
            .downs
            .get(di)
            .unwrap()
            .layer_lock_deadline()
            .is_some()
    );
}

#[test]
fn early_video_frame_cannot_lock_an_unconnected_subscriber() {
    use str0m::format::{Codec, CodecExtra, Vp8CodecExtra};
    use str0m::media::{Frequency, MediaData, MediaTime};
    let start = Instant::now();
    let (engine, _, di, _, _) = video_bind_fixture(start, false, |engine, di| {
        let down = engine.downs.get(di).unwrap();
        let tid = down.transport.unwrap();
        let mid = engine.ups.get(down.up).unwrap().mid;
        let params = engine.transports[&tid]
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|p| p.spec().codec == Codec::Vp8)
            .copied()
            .unwrap();
        let frame = MediaData {
            mid,
            pt: params.pt(),
            rid: None,
            params,
            time: MediaTime::new(0, Frequency::NINETY_KHZ),
            network_time: start,
            seq_range: 1u64.into()..=1u64.into(),
            contiguous: true,
            data: vec![0, 0, 0, 0x9d, 1, 0x2a, 192, 3, 28, 2].into(),
            ext_vals: Default::default(),
            codec_extra: CodecExtra::Vp8(Vp8CodecExtra {
                discardable: false,
                sync: false,
                layer_index: 0,
                picture_id: None,
                tl0_picture_id: None,
                is_keyframe: true,
            }),
            last_sender_info: None,
            audio_start_of_talk_spurt: false,
        };
        engine.on_media_data(tid, frame, start);
        let down = engine.downs.get(di).unwrap();
        assert_eq!(down.current, -1);
        assert_eq!(down.egress_packets, 0);
    });
    assert_eq!(engine.io.plis, 1);
    assert!(engine.downs.get(di).unwrap().wants_keyframe());
}

#[test]
fn go_startup_window_belongs_to_the_subscriber_transport() {
    let now = Instant::now();
    let (mut engine, tid, di, _, _) = video_bind_fixture(now, false, |engine, di| {
        let tid = engine.downs.get(di).unwrap().transport.unwrap();
        engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .spec
            .fire_track_by_rtp = true;
    });
    let first = now + Duration::from_millis(100);
    assert_eq!(engine.downs.get(di).unwrap().startup_next, Some(first));
    engine.down_timers(first);
    engine.on_downtracks_writable(tid, first);
    assert_eq!(engine.downs.get(di).unwrap().startup_left, Some(49));
    // A temporary unbind consumes one video padding slot, not the window.
    let second = first + Duration::from_millis(100);
    engine.downs.get_mut(di).unwrap().negotiated = false;
    engine.down_timers(second);
    let third = second + Duration::from_millis(100);
    assert_eq!(engine.downs.get(di).unwrap().startup_next, Some(third));
    engine.downs.get_mut(di).unwrap().negotiated = true;
    engine.on_downtracks_writable(tid, second);
    engine.down_timers(third);
    assert_eq!(engine.downs.get(di).unwrap().startup_left, Some(47));
    engine.handle_command(
        rtc_core::media_api::MediaCommand::CloseTransport(tid),
        third,
    );
    let d = engine.downs.get(di).unwrap();
    assert_eq!(d.startup_next, None);
    assert_eq!(d.startup_left, None);
}

#[test]
fn first_writable_video_requests_a_keyframe_in_either_bind_order() {
    for connected_first in [false, true] {
        let start = Instant::now();
        let (engine, _, di, _, _) = video_bind_fixture(start, connected_first, |_, _| {});
        assert_eq!(engine.io.plis, 1);
        assert!(engine.downs.get(di).unwrap().layer_lock_deadline().is_some());
    }
}

fn video_bind_fixture(
    start: Instant,
    connected_first: bool,
    after_bind: impl FnOnce(&mut MediaEngine, usize),
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    video_bind_with_settings(start, connected_first, |_, _| {}, after_bind)
}

#[test]
fn allocator_ping_starts_before_subscription_and_keeps_transport_phase() {
    let start = Instant::now();
    let mut e = engine(start);
    let tid = transport(&mut e, PcRole::Single, start);
    let due = start + Duration::from_secs(15);
    assert!(!e.allocator_ping_due(due - Duration::from_millis(1)));
    assert!(e.allocator_ping_due(due));
    let late = due + Duration::from_millis(200);
    e.probe_ping(late);
    assert_eq!(e.transports[&tid].last_rtt_pull, late);
    assert_eq!(e.transports[&tid].allocator_ping_at, Some(due + Duration::from_secs(15)));
}

#[test]
fn pending_video_layer_report_preserves_allocator_ping_deadline() {
    let start = Instant::now();
    let (engine, tid, _, _, _) = video_bind_with_settings(
        start,
        true,
        |engine, di| {
            let d = engine.downs.get(di).unwrap();
            let tid = d.transport.unwrap();
            assert!(!d.negotiated);
            let ui = d.up;
            let up = engine.ups.get_mut(ui).unwrap();
            up.configure_bitrate_reports(Default::default());
            up.record_bitrate_bytes(0, 0, 250_000, start - Duration::from_secs(4));
            engine.bitrate_report_timers(start);
            assert!(engine.ups.get(ui).unwrap().bitrate_observation().has_report_at(start));
            assert_eq!(engine.transports[&tid].allocator_ping_at, Some(start + Duration::from_secs(15)));
        },
        |_, _| {},
    );
    assert_eq!(engine.transports[&tid].allocator_ping_at, Some(start + Duration::from_secs(15)));
}

#[test]
fn adaptive_video_bind_applies_latest_settings_and_restores_visibility() {
    let now = Instant::now();
    video_bind_with_settings(
        now,
        false,
        |engine, di| {
            let down = engine.downs.get_mut(di).unwrap();
            let source = engine.ups.get(down.up).unwrap();
            assert!(source.dynacast.as_ref().unwrap().committed_message().is_none());
            down.spec.adaptive_stream = true;
            let mut settings = down.settings.clone();
            settings.disabled = true;
            settings.fps = 15;
            assert!(!down.update_settings(settings, now));
        },
        |engine, di| {
            let down = engine.downs.get(di).unwrap();
            let source = engine.ups.get(down.up).unwrap();
            assert_eq!(
                source.dynacast.as_ref().unwrap().committed_message(),
                Some(crate::dynacast::message("vp8", rtc_core::model::VideoQuality::High))
            );
            assert_eq!(down.settings.fps, 15);
            assert!(!down.settings.disabled && !down.sub_muted);
            assert!(down.settings_deadline().is_none());
        },
    );
}

fn video_bind_with_settings(
    start: Instant,
    connected_first: bool,
    before_bind: impl FnOnce(&mut MediaEngine, usize),
    after_bind: impl FnOnce(&mut MediaEngine, usize),
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    video_bind_with_engine(engine(start), start, connected_first, before_bind, after_bind)
}

fn video_bind_with_engine(
    mut engine: MediaEngine,
    start: Instant,
    connected_first: bool,
    before_bind: impl FnOnce(&mut MediaEngine, usize),
    after_bind: impl FnOnce(&mut MediaEngine, usize),
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::{TrackSettings, VideoLayer, VideoQuality};
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Single, start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(
            str0m::Candidate::host("127.0.0.1:9401".parse().unwrap(), "udp").unwrap(),
        )
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);
    let mut peer = client(start);
    peer.add_local_candidate(
        str0m::Candidate::host("127.0.0.1:9402".parse().unwrap(), "udp").unwrap(),
    );
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    }));
    let sid = TrackSid::from("TR_peer_stats_allocation");
    engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
    let ui = engine.up_by_sid[&sid];
    engine.ups.get_mut(ui).unwrap().layers = vec![VideoLayer {
        quality: VideoQuality::High,
        width: 960,
        height: 540,
        bitrate: 500_000,
        ssrc: 1,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 0,
    }];
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_test".into(),
            track_sid: sid.clone(),
            stream_id: "PA_test|TR_peer_stats_allocation".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    let di = engine.down_by_key[&("PA_test".into(), sid)];
    before_bind(&mut engine, di);
    if connected_first {
        engine.handle_event(tid, str0m::Event::Connected, start);
        assert_eq!(engine.io.plis, 0);
    }
    offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    });
    assert!(
        engine.downs.get(di).unwrap().negotiated,
        "real SDP negotiated downtrack"
    );
    after_bind(&mut engine, di);
    if !connected_first {
        assert_eq!(engine.io.plis, 0);
        engine.handle_event(tid, str0m::Event::Connected, start);
    }
    assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    (engine, tid, di, peer, packets)
}

#[test]
fn subscriber_pli_follows_requested_layer_during_switch_and_ignores_pause() {
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    let down = engine.downs.get(di).unwrap();
    let mid = down.mid.unwrap();
    let ui = down.up;
    for (current, target) in [(0, 2), (2, 0), (1, 1), (0, -1)] {
        let down = engine.downs.get_mut(di).unwrap();
        down.current = current;
        down.target = target;
        for stat in &mut engine.ups.get_mut(ui).unwrap().stats {
            stat.clear_last_pli();
        }
        let now = start + Duration::from_secs(2);
        let mut tx = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
        tx.stream_tx_by_mid(mid, None)
            .unwrap()
            .set_nack_throttled(false);
        engine.on_keyframe_request(tid, mid, now);
        let mut tx = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
        assert_eq!(
            tx.stream_tx_by_mid(mid, None).unwrap().nack_throttled(),
            target >= 0
        );
        for (layer, stat) in engine.ups.get(ui).unwrap().stats.iter().enumerate() {
            assert_eq!(
                stat.last_pli(),
                (layer as i32 == target).then_some(now),
                "switch {current} -> {target}, layer {layer}"
            );
        }
    }
}

#[test]
fn pending_layer_lock_wakes_on_repeat_allocation_but_respects_pli_throttle() {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    engine.cfg.rtc.pli_throttle.low = Duration::from_millis(50);
    let d = engine.downs.get(di).unwrap();
    assert_eq!(d.target, 0);
    let first = d.layer_lock_deadline().unwrap();
    let before = engine.io.plis;
    let at = start + Duration::from_millis(75);
    assert!(at < first);
    engine.allocate_changed_tracks(tid, &[di], at, false);
    assert_eq!(engine.io.plis, before + 1);
    let again = at + Duration::from_millis(10);
    engine.allocate_changed_tracks(tid, &[di], again, false);
    assert_eq!(engine.io.plis, before + 1);
    assert_eq!(
        engine.downs.get(di).unwrap().layer_lock_deadline(),
        Some(again + Duration::from_millis(200)),
    );
    engine.down_timers(first);
    assert_eq!(engine.io.plis, before + 1);
}

#[test]
fn layer_lock_retries_ignore_peer_rtt_without_a_track_report() {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    engine.transports.get_mut(&tid).unwrap().rtt = Some(Duration::from_millis(450));
    let first = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    engine.down_timers(first);
    let second = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    assert_eq!(second - first, Duration::from_millis(200));
    let d = engine.downs.get_mut(di).unwrap();
    assert!(d.observe_report_rtt(2, 310));
    assert!(!d.observe_report_rtt(1, 450));
    engine.down_timers(second);
    let third = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    assert_eq!(third - second, Duration::from_millis(620));
    let d = engine.downs.get_mut(di).unwrap();
    assert!(!d.observe_report_rtt(3, 0));
    assert!(!d.observe_report_rtt(2, 310));
    engine.down_timers(third);
    let fourth = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    assert_eq!(fourth - third, Duration::from_millis(200));
    assert!(engine.downs.get_mut(di).unwrap().observe_report_rtt(4, 310));
    engine.retire_receiver_report_source(di);
    engine.down_timers(fourth);
    let fifth = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    assert_eq!(fifth - fourth, Duration::from_millis(200));
}

#[test]
fn idle_layer_lock_retries_without_rtp_and_sleeps_after_lock() {
    let start = Instant::now();
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(start);
    engine.on_settings_applied(di, start);
    let d = engine.downs.get(di).unwrap();
    let first = d.next_pli_at.expect("initial acquisition");
    assert_eq!(d.next_deadline(), Some(first));
    let before = engine.io.plis;
    // No incoming media. The receiver throttle outlasts the first retry.
    engine.down_timers(first);
    let second = engine.downs.get(di).unwrap().next_pli_at.unwrap();
    assert!(second > first);
    assert_eq!(engine.io.plis, before);
    engine.down_timers(second + Duration::from_secs(1));
    assert_eq!(engine.io.plis, before + 1);
    let d = engine.downs.get_mut(di).unwrap();
    let retry = d.next_pli_at.unwrap();
    d.current = d.target;
    assert_eq!(d.next_deadline(), None);
    engine.down_timers(retry + Duration::from_secs(1));
    assert_eq!(engine.io.plis, before + 1);
}

#[test]
fn publisher_mute_reallocates_without_a_new_estimate_and_respects_subscriber_mute() {
    let now = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(now);
    let sid = engine.downs.get(di).unwrap().spec.track_sid.clone();
    let mid = engine.downs.get(di).unwrap().mid.unwrap();
    assert_eq!(engine.downs.get(di).unwrap().target, 0);
    engine.set_publisher_muted(&sid, true, now);
    assert_eq!(engine.transports[&tid].allocated_bps, 0);
    // A late subscriber PLI must not throttle retransmissions on a muted grant.
    engine.on_keyframe_request(tid, mid, now);
    let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
    assert!(!api.stream_tx_by_mid(mid, None).unwrap().nack_throttled());
    let down = engine.downs.get(di).unwrap();
    assert_eq!(down.target, -1);
    assert!(down.layer_lock_deadline().is_none());
    engine.set_publisher_muted(&sid, false, now);
    assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    assert_eq!(engine.downs.get(di).unwrap().target, 0);
    engine.on_keyframe_request(tid, mid, now);
    let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
    assert!(api.stream_tx_by_mid(mid, None).unwrap().nack_throttled());
    engine.set_publisher_muted(&sid, true, now);
    engine.downs.get_mut(di).unwrap().settings.disabled = true;
    engine.on_settings_applied(di, now);
    engine.set_publisher_muted(&sid, false, now);
    assert_eq!(engine.transports[&tid].allocated_bps, 0);
}

#[test]
fn subscription_limits_reallocate_without_waiting_for_another_bandwidth_sample() {
    let now = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(now);
    for (disabled, expected) in [(true, 0), (false, 500_000)] {
        engine.downs.get_mut(di).unwrap().settings.disabled = disabled;
        engine.on_settings_applied(di, now);
        assert_eq!(engine.transports[&tid].allocated_bps, expected);
    }
}

fn peer_stats_observation(at: Instant, raw: u64) -> str0m::bwe::BweSnapshot {
    use str0m::bwe::{Bitrate, BweEstimateCause, BweFeedbackObservation, BweSnapshot};
    BweSnapshot {
        raw_estimate: Some(Bitrate::bps(raw)),
        acknowledged_bitrate: Some(Bitrate::bps(raw)),
        cause: BweEstimateCause::Normal,
        last_twcc_feedback_at: Some(at),
        latest_feedback: Some(BweFeedbackObservation {
            at,
            received_packets: 10,
            lost_packets: 0,
            max_rtt: Some(Duration::from_millis(20)),
            min_propagation_rtt: Some(Duration::from_millis(20)),
        }),
        last_successful_probe: None,
        last_validation: None,
        latest_scheduled_probe: None,
        application_limited: false,
        ack_fast_rate_changes: 0,
    }
}

fn peer_stats_event(at: Instant, loss: f32) -> str0m::stats::PeerStats {
    str0m::stats::PeerStats {
        peer_bytes_rx: 0,
        peer_bytes_tx: 0,
        bytes_rx: 0,
        bytes_tx: 0,
        timestamp: at,
        bwe_tx: None,
        egress_loss_fraction: Some(loss),
        ingress_loss_fraction: None,
        rtt: Some(Duration::from_millis(20)),
        selected_candidate_pair: None,
    }
}

fn peer_stats_start_request(engine: &mut MediaEngine, tid: TransportId, start: Instant) -> Instant {
    peer_stats_admitted_request(engine, tid, start, 1_000_000)
}

/// Open a real sustained native validation and leave it active: the controller
/// holds a pending request, but no proof has been delivered, so no capacity is
/// admitted.
fn peer_stats_requested_only(
    engine: &mut MediaEngine,
    tid: TransportId,
    start: Instant,
    measured: u64,
) -> Instant {
    let t = engine.transports.get_mut(&tid).unwrap();
    t.probes.set_upgrade_goal(Some(measured));
    let requested = start + Duration::from_secs(3);
    // str0m owns both permissions this request needs and the engine gets
    // them from the network, not from the controller: the estimate callback
    // carries the vendor's `can_probe()` answer (`forward.rs:1776-1777`,
    // `vendor/str0m/src/bwe/probe/control.rs:680`) and only a real TWCC
    // report opens the validation gate (`probe_controller.rs:755-758`).
    // A transport that has been publishing for 3 s has both, so the fixture
    // delivers them instead of granting discovery from inside the budget.
    t.probes
        .observe_native(peer_stats_observation(requested, measured), requested);
    t.probes.on_estimate(measured, true, requested);
    let action = t
        .probes
        .tick(requested, measured, 0, None, true, measured < 500_000);
    assert_eq!(action.start_validation_bps, Some(measured));
    t.probes.validation_started(Some(77), requested);
    requested
}

/// Arm a real sustained native validation and let it prove its target, so the
/// controller admits `measured` bps and the allocation pass commits it as the
/// one channel capacity (`streamallocator.go:748-764` is a probe-cluster
/// finalization, one of the only two writers of `committedChannelCapacity`).
///
/// The proof is delivered through `MediaEngine::on_peer_stats`, the same
/// callback production uses, so the pass that follows publishes the commit and
/// re-reads the mirror: no fixture hands the budget to one surface only.
fn peer_stats_admitted_request(
    engine: &mut MediaEngine,
    tid: TransportId,
    start: Instant,
    measured: u64,
) -> Instant {
    let requested = peer_stats_requested_only(engine, tid, start, measured);
    let proven_at = requested + crate::probe_controller::VALIDATION_SPAN;
    let mut proven = peer_stats_observation(proven_at, measured);
    proven.last_validation = Some(whole_request_proof(proven_at, requested, measured));
    engine.on_peer_stats(
        tid,
        peer_stats_event(proven_at, 0.0),
        Some(proven),
        proven_at,
    );
    requested
}

/// A whole-request native proof of `measured` bps for the request made at
/// `requested_at`, shaped exactly as the vendor stamps a sustained validation
/// that met its floor over a full measurement span.
fn whole_request_proof(
    at: Instant,
    requested_at: Instant,
    measured: u64,
) -> str0m::bwe::BweValidationObservation {
    use str0m::bwe::{
        Bitrate, BweValidationObservation, BweValidationProof, BweValidationProofScope,
        BweValidationStatus,
    };
    let bytes_per_span = measured / 8;
    BweValidationObservation {
        id: 77,
        at,
        requested_at,
        started_at: Some(requested_at),
        target_bitrate: Bitrate::bps(measured),
        pacing_bitrate: Bitrate::bps(measured * 12 / 10),
        selected_proof: Some(BweValidationProof {
            scope: BweValidationProofScope::WholeRequest,
            started_at: requested_at,
            send_span: Duration::from_secs(1),
            recv_span: Duration::from_secs(1),
            send_bytes: bytes_per_span,
            recv_bytes: bytes_per_span,
            received_packets: 101,
            measured_bitrate: Bitrate::bps(measured),
            measured_payload_bitrate: Bitrate::bps(measured * 9 / 10),
        }),
        status: BweValidationStatus::Passed,
        send_span: crate::probe_controller::VALIDATION_SPAN,
        recv_span: crate::probe_controller::VALIDATION_SPAN,
        send_bytes: bytes_per_span,
        recv_bytes: bytes_per_span,
        received_packets: 101,
        lost_packets: 0,
        measured_bitrate: Some(Bitrate::bps(measured)),
        request_totals: Default::default(),
        measurement_started_at: Some(at - crate::probe_controller::VALIDATION_SPAN),
        measurement_segments: 3,
        cancelled_local_credit: Duration::ZERO,
        last_credit_discard_at: None,
    }
}

const SEND_SIDE_SSRC: u32 = 600;

#[test]
fn native_twcc_queued_report_uses_dispatch_time_but_keeps_packet_departure() {
    let start = Instant::now() - Duration::from_secs(1);
    let (engine, tid, _) = peer_stats_allocation_fixture(start);
    let mut engine = engine.with_allocator_estimate_clock(Instant::now);
    bind_replay_ssrc(&mut engine, tid);
    let sent = start + Duration::from_millis(10);
    engine.on_send_side_input(tid, send_side_sent(sent, 1));
    let observed = |e: &MediaEngine| e.transports[&tid].send_side_observed.as_ref().unwrap().at;
    assert_eq!(observed(&engine), sent);

    let queued = start + Duration::from_millis(50);
    let before = Instant::now();
    engine.on_send_side_input(tid, send_side_report(queued, 1, 1000, &[250]));
    assert!((before..=Instant::now()).contains(&observed(&engine)));
    let stats = engine.transports[&tid].send_side.as_ref().unwrap().stats();
    assert_eq!(stats.twcc_reports, 1);
    assert_eq!(stats.twcc_unknown_ssrc, 0);
}

#[test]
fn interceptor_twcc_only_reaches_bound_downtracks() {
    let now = Instant::now();
    let mut e = engine(now);
    let cfg = &mut e.cfg.rtc.congestion_control;
    cfg.use_send_side_bwe = false;
    cfg.use_send_side_bwe_interceptor = true;
    let (mut e, tid, di, _, _) = video_bind_with_engine(e, now, false, |_, _| {}, |_, _| {});
    let mid = e.downs.get(di).unwrap().mid.unwrap();
    let mut api = e.transports.get_mut(&tid).unwrap().rtc.direct_api();
    let tx = api.stream_tx_by_mid(mid, None).unwrap();
    let primary = *tx.ssrc();
    let repair = tx.rtx().map(|s| *s);
    let count = |e: &MediaEngine| {
        e.transports[&tid].remote_feedback.as_ref().unwrap()
            .interceptor_stats().unwrap().feedback_packets
    };
    let report = |ssrc: u32| {
        let mut packet = send_side_twcc(1, 1000, &[0, 250]);
        packet[8..12].copy_from_slice(&ssrc.to_be_bytes());
        packet
    };
    let mut compound = report(0);
    compound.extend(report(primary));
    if let Some(ssrc) = repair {
        compound.extend(report(ssrc));
    }
    let before = count(&e);
    e.on_send_side_input(tid, str0m::SendSideFeedback::Report { at: now, packet: compound.clone() });
    assert_eq!(count(&e), before + 1 + u64::from(repair.is_some()));
    e.remove_down(di, now);
    let retired = count(&e);
    e.on_send_side_input(tid, str0m::SendSideFeedback::Report { at: now, packet: compound });
    assert_eq!(count(&e), retired);
}

#[test]
fn native_twcc_dispatch_retires_primary_and_repair_with_downtrack() {
    let now = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(now);
    let mid = engine.downs.get(di).unwrap().mid.unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let mut api = t.rtc.direct_api();
    let tx = api.stream_tx_by_mid(mid, None).unwrap();
    let primary = *tx.ssrc();
    let repair = tx.rtx().map(|ssrc| *ssrc);
    let report = |ssrc: u32| {
        let mut packet = send_side_twcc(1, 1000, &[0, 250]);
        packet[8..12].copy_from_slice(&ssrc.to_be_bytes());
        str0m::SendSideFeedback::Report { at: now, packet }
    };
    let unknown = |e: &MediaEngine| {
        e.transports[&tid].send_side.as_ref().unwrap().stats().twcc_unknown_ssrc
    };
    let mut sources = vec![primary];
    sources.extend(repair);
    for &ssrc in &sources {
        let str0m::SendSideFeedback::Sent(mut sent) = send_side_sent(now, 1) else { unreachable!() };
        sent.ssrc = ssrc;
        engine.on_native_input(tid, str0m::SendSideFeedback::Sent(sent));
        engine.on_native_input(tid, report(ssrc));
    }
    assert_eq!(unknown(&engine), 0);
    engine.remove_down(di, now);
    for &ssrc in &sources {
        engine.on_native_input(tid, report(ssrc));
    }
    assert_eq!(unknown(&engine), sources.len() as u64);
}

fn bind_replay_ssrc(engine: &mut MediaEngine, tid: TransportId) {
    let t = engine.transports.get_mut(&tid).unwrap();
    t.send_side.as_mut().unwrap().bind_feedback("replay".into(), SEND_SIDE_SSRC, None);
}

fn send_side_sent(at: Instant, sequence: u16) -> str0m::SendSideFeedback {
    str0m::SendSideFeedback::Sent(str0m::SendSidePacket {
        at,
        sequence,
        ssrc: SEND_SIDE_SSRC,
        header_bytes: 20,
        payload_bytes: 1_180,
        binding_bytes: 0,
        packet_bytes: 1_200,
        is_audio: false,
        is_padding: false,
        is_rtx: false,
        is_probe_rtx: false,
        twcc_negotiated: true,
        transport_sequence: Some(sequence),
    })
}

fn send_side_report(
    at: Instant,
    base: u16,
    reference_time: u32,
    deltas_us: &[i64],
) -> str0m::SendSideFeedback {
    str0m::SendSideFeedback::Report {
        at,
        packet: send_side_twcc(base, reference_time, deltas_us),
    }
}

/// Encode one TWCC feedback block exactly as the oracle's `report()` does: a
/// two-bit status vector of `ReceivedLargeOrNegativeDelta` symbols followed by
/// one 250 us-unit delta per received symbol, with the 24-bit reference time and
/// the feedback packet count taken from the row.
fn send_side_twcc(base: u16, reference_time: u32, deltas_us: &[i64]) -> Vec<u8> {
    let mut raw = vec![0x8f, 205, 0, 0];
    raw.extend_from_slice(&7u32.to_be_bytes());
    raw.extend_from_slice(&SEND_SIDE_SSRC.to_be_bytes());
    raw.extend_from_slice(&base.to_be_bytes());
    raw.extend_from_slice(&(deltas_us.len() as u16).to_be_bytes());
    raw.extend_from_slice(&[
        (reference_time >> 16) as u8,
        (reference_time >> 8) as u8,
        reference_time as u8,
    ]);
    raw.push(0); // feedback packet count
    for group in deltas_us.chunks(7) {
        let mut chunk = 0xC000u16; // vector chunk with 16-bit deltas
        for index in 0..group.len() {
            chunk |= 2u16 << (12 - 2 * index); // symbol 2 = received, large delta
        }
        raw.extend_from_slice(&chunk.to_be_bytes());
    }
    for delta in deltas_us {
        raw.extend_from_slice(&((*delta / 250) as i16).to_be_bytes());
    }
    while raw.len() % 4 != 0 {
        raw.push(0);
    }
    let words = (raw.len() / 4 - 1) as u16;
    raw[2..4].copy_from_slice(&words.to_be_bytes());
    raw
}

/// One oracle `states=` list: `symbol 2` with the first delta then `count-1`
/// copies of `drift_us`.
fn esmj30x_deltas(first: i64, drift_us: i64, count: usize) -> Vec<i64> {
    let mut deltas = vec![first];
    deltas.extend(std::iter::repeat_n(drift_us, count - 1));
    deltas
}

/// Feed one group of the oracle's `esmj30x` stimulus through the real
/// send-side TWCC inputs and return the instant of its report. Group 0
/// escalates the detector to EarlyWarning, group 1 to Congested, and only the
/// congested one commits capacity (`streamallocator.go:874-895`), which is what
/// makes the pair a discriminator rather than one repeated event.
///
/// The oracle's clock origin is `time.Unix(1000, 0)` and this detector counts
/// from `start`, so every event is offset by the same 1000 s. Without that
/// offset the TWCC reference time would not sit at the same distance from the
/// send clock as it does in the fixed Go run.
fn drive_esmj30x_group(
    engine: &mut MediaEngine,
    tid: TransportId,
    start: Instant,
    group: u16,
) -> Instant {
    bind_replay_ssrc(engine, tid);
    let at = |us: u64| start + Duration::from_micros(1_000_000_000 + us);
    // (first send time, report time, TWCC start sequence, reference time, per-packet delta)
    let (first_us, report_us, base, reference_time, drift_us) = if group == 0 {
        (100_000u64, 3_100_000u64, 1u16, 1_000u32, 115_000i64)
    } else {
        (3_200_000, 6_300_000, 31, 1_048, 135_000)
    };
    for step in 0..30u16 {
        engine.on_send_side_input(
            tid,
            send_side_sent(
                at(first_us + u64::from(step) * 100_000),
                group * 30 + step + 1,
            ),
        );
    }
    let report_at = at(report_us);
    engine.on_send_side_input(
        tid,
        send_side_report(
            report_at,
            base,
            reference_time,
            &esmj30x_deltas(0, drift_us, 30),
        ),
    );
    report_at
}

/// Run the whole oracle replay through the real send-side inputs and leave the
/// transport on Go's congested commit (`streamallocator.go:892`). The two groups
/// are one replay rather than two interchangeable stimuli: the second group's
/// 71_111 bps capacity only exists once the first group's acknowledged-rate
/// history is there, so anything that needs a committed channel has to drive
/// both.
fn commit_congested_capacity(
    engine: &mut MediaEngine,
    tid: TransportId,
    start: Instant,
) -> Instant {
    drive_esmj30x_group(engine, tid, start, 0);
    let at = drive_esmj30x_group(engine, tid, start, 1);
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(71_111),
        "the congested transition of the replayed stimulus is the commit"
    );
    at
}

/// The send-side estimator owner's own cluster accounting.
fn estimator_stats(engine: &MediaEngine, tid: TransportId) -> crate::send_side_bwe::Stats {
    engine.transports[&tid]
        .send_side
        .as_ref()
        .expect("native send-side mode installs the application-owned Go-parity estimator")
        .stats()
}

/// The Go-parity estimator's own channel capacity, read straight off the
/// estimator. In native mode this is an observed value: Go lowers it only when
/// a probe cluster finalizes or a congestion estimate is committed, never on an
/// RTT or a receiver estimate.
fn estimator_capacity(engine: &MediaEngine, tid: TransportId) -> i64 {
    engine.transports[&tid]
        .send_side
        .as_ref()
        .expect("native send-side mode installs the application-owned Go-parity estimator")
        .capacity()
}

fn probe_counters(
    engine: &MediaEngine,
    tid: rtc_core::ids::TransportId,
) -> crate::probe_controller::ProbeCounters {
    engine.transports[&tid].probes.counters
}

/// The application-owned Go-parity send-side estimator's last recorded
/// diagnostic view. In native mode this component is the allocation authority:
/// its congestion transition is what commits channel capacity, and its probe
/// finalization is what raises it again.
fn go_parities_estimate(engine: &MediaEngine, tid: rtc_core::ids::TransportId) -> Option<i64> {
    engine.transports[&tid]
        .send_side_observed
        .map(|obs| obs.estimate_bps)
}

#[test]
fn managed_discovery_uses_recoverable_ice_state_without_clearing_handshake_latch() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Subscriber, now);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.connected = true;
    let transport_capacity = t.capacity();
    // The gate this test is about is a comparison against the controller's own
    // committed capacity, which is what `tick` reports as `discovery_needed`
    // (`probe_controller.rs:761` reads `capacity()`, `probe_controller.rs:600`).
    // Deriving the demand from `Transport::capacity()` instead measured a cold
    // zero here, so the demand landed under the threshold and every leg of the
    // gate could only ever be vacuously closed.
    let capacity = t.probes.capacity(None).expect("committed capacity");
    let demand = capacity + 100_000;
    let connected = t.probe_path_connected();
    let action = t.probes.tick(now, demand, 150_000, None, connected, false);
    assert!(action.discovery_needed);
    t.disconnected_since = Some(now);
    assert!(
        t.connected,
        "recoverable ICE loss preserves the handshake latch"
    );
    let connected = t.probe_path_connected();
    let action = t.probes.tick(now, demand, 150_000, None, connected, false);
    assert!(!action.discovery_needed);
    t.disconnected_since = None;
    assert!(t.connected);
    let connected = t.probe_path_connected();
    let action = t.probes.tick(now, demand, 150_000, None, connected, false);
    assert!(action.discovery_needed);
    assert_eq!(
        t.capacity(),
        transport_capacity,
        "discovery is a schedule decision, not a capacity write"
    );
    assert_eq!(t.probes.counters.successes, 0);
}
/// Publish, bind and subscribe one more managed camera track on an existing
/// transport, and return its downtrack index.
fn add_managed_track(
    engine: &mut MediaEngine,
    peer: &mut Rtc,
    tid: TransportId,
    now: Instant,
    sid: TrackSid,
    bitrate: u32,
) -> usize {
    add_managed_track_with_source(engine, peer, tid, now, sid, bitrate, |_| {})
}

fn add_managed_track_with_source(
    engine: &mut MediaEngine,
    peer: &mut Rtc,
    tid: TransportId,
    now: Instant,
    sid: TrackSid,
    bitrate: u32,
    prepare: impl FnOnce(&mut crate::uptrack::UpTrack),
) -> usize {
    let mid = published_mid(&offer(engine, peer, tid, now, |api| {
        api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    }));
    engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
    let ui = engine.up_by_sid[&sid];
    let up = engine.ups.get_mut(ui).unwrap();
    up.spec.source = rtc_core::model::TrackSource::Camera;
    up.layers = vec![rtc_core::model::VideoLayer {
        quality: rtc_core::model::VideoQuality::High,
        width: 960,
        height: 540,
        bitrate,
        ssrc: 1,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 0,
    }];
    prepare(up);
    engine.subscribe(
        rtc_core::media_api::DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_test".into(),
            track_sid: sid.clone(),
            stream_id: format!("PA_test|{sid}"),
            settings: rtc_core::model::TrackSettings::default(),
            adaptive_stream: false,
        },
        now,
    );
    offer(engine, peer, tid, now, |api| {
        api.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    });
    let index = engine.down_by_key[&("PA_test".into(), sid)];
    assert!(engine.downs.get(index).unwrap().negotiated);
    index
}

/// Go's congestion-transition handler committed against this port's allocator.
///
/// `streamallocator.go:856-897` has exactly one writer of
/// `committedChannelCapacity` in this path: the congested arm at `:892`, which
/// takes the estimator's own `estimatedAvailableChannelCapacity` and then runs
/// `allocateAllTracks()` at `:894`. The early-warning arm above it only stops a
/// probe. Nothing in that handler reads a receiver estimate or a vendor BWE
/// snapshot, so those are exercised here as the negative controls they are, and
/// the allocation outcome is decided by the committed field alone: the fixture's
/// 500 kbps track does not fit the 71_111 bps commit and the 50 kbps track does,
/// which is a difference in `committedChannelCapacity` and nothing else.
///
/// The zero commit is not itself a withheld allocation. A transport starts
/// `streamAllocatorStateStable` (`streamallocator.go:266`, zero value of the
/// iota at `:66`) and the estimator's congestion state starts
/// `CongestionStateNone` (`pkg/sfu/bwe/bwe.go:60`), so the free pass at
/// `:935-943` (`state == Stable && !isDeficientCongestionState(...)`, and
/// `isDeficientCongestionState` is `state == Congested` at `:1470-1472`) sends
/// every managed track to `AllocateOptimal` (`:939`). The constrained pass only
/// runs from `allocateAllTracks` inside the congested arm (`:894`) or while
/// Deficient (`:690-698`), so the arms before the commit must show optimal
/// allocation and the arms after it must show the withholding.
fn congested_commit_drives_the_paired_allocator_tracks(lossy_stats: bool) {
    use crate::downtrack::Forward;
    use str0m::bwe::BweEstimateCause;
    let start = Instant::now();
    let (mut engine, tid, starved, mut peer, _) = peer_stats_connected_fixture(start);
    let served = add_managed_track(
        &mut engine,
        &mut peer,
        tid,
        start,
        TrackSid::from("TR_congested_commit_small"),
        50_000,
    );
    // A starved managed track is only withheld when the allocator may pause
    // (`streamallocator.go:1193`, `Pause()` there, and the grant rule at `:1217`
    // taking the first measured layer over budget when it may not). Go's
    // production default is off (`pkg/config/config.go:584`), so this raises the
    // toggle the same way `SetAllowPause` does (`:375`,
    // `handleSignalSetAllowPause` at `:842`) to make the commit observable.
    engine.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
    engine.allocate_transport(tid, start);
    // Go's `committedChannelCapacity` has no initializer (`:234`) and
    // `MinChannelCapacity` defaults to 0 (`:203`), so a transport that never
    // committed is a zero-capacity transport. That authority is cold but the
    // allocation is not withheld: the free pass at `:935-943` runs
    // `AllocateOptimal` for every managed track while the state is Stable and
    // the estimator is not Congested, so both tracks hold their full rate here.
    let cold = engine.transports[&tid].capacity();
    assert_eq!(cold, Some(0), "a transport that committed nothing");
    assert_eq!(
        engine.transports[&tid].allocated_bps, 550_000,
        "a cold commit is not a constrained allocation"
    );
    assert!(
        !engine.downs.get(starved).unwrap().bw_paused
            && !engine.downs.get(served).unwrap().bw_paused,
        "the free pass allocates both tracks optimally before any commit"
    );

    // The early-warning escalation of the oracle stimulus reports a capacity, but
    // Go's handler for that state does not commit it (`:863-872` only releases an
    // early-warning hold), so the authority must stay cold while the estimator is
    // already observing 83_478 bps. Both legs together are what makes the next
    // one a decision rather than an absence of data.
    let warned_at = drive_esmj30x_group(&mut engine, tid, start, 0);
    assert_eq!(
        estimator_capacity(&engine, tid),
        83_478,
        "the fixed Go estimator observes this capacity on the early-warning report"
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        cold,
        "an early-warning escalation must not commit channel capacity"
    );
    assert_eq!(
        engine.transports[&tid].allocated_bps, 550_000,
        "and the escalation must not withhold anything either: Go's early-warning arm \
         only releases a hold (`streamallocator.go:868-872`), it never reallocates \
         against a capacity it did not commit"
    );

    // A vendor estimate carrying a congestion cause is not this allocator's
    // signal: in send-side mode Go's REMB path is a null controller, and nothing
    // in the congestion-state handler reads a BWE snapshot.
    let mut snapshot = peer_stats_observation(warned_at, 100_000);
    snapshot.cause = BweEstimateCause::DelayOveruse;
    snapshot.latest_feedback.as_mut().unwrap().lost_packets = lossy_stats as u64;
    let loss = if lossy_stats { 0.2 } else { 0.0 };
    engine.on_peer_stats(
        tid,
        peer_stats_event(warned_at, loss),
        Some(snapshot),
        warned_at,
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        cold,
        "a vendor estimate is not a capacity commit, whether the receiver reported loss or not"
    );
    assert_eq!(
        t.allocated_bps, 550_000,
        "and it cannot withhold either, so the only arm in this test that changes the \
         allocation is the congested commit below"
    );

    // The congested escalation is the commit, and Go reallocates inside the same
    // handler (`:894`) rather than waiting for a periodic ping.
    let congested_at = drive_esmj30x_group(&mut engine, tid, start, 1);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(71_111),
        "the congested transition commits the estimator's own channel capacity"
    );
    assert_eq!(
        estimator_stats(&engine, tid).state_changes,
        2,
        "Go records exactly the two escalations of this stimulus"
    );
    assert_eq!(
        t.bw_override_bps, 0,
        "no other capacity input exists, so the allocation below is attributable to the commit"
    );
    assert_eq!(
        t.allocated_bps, 50_000,
        "the committed capacity only fits the 50 kbps track"
    );
    let starved = engine.downs.get_mut(starved).unwrap();
    assert!(
        starved.bw_paused,
        "a track that does not fit the commit stays withheld"
    );
    assert_eq!(
        starved.on_frame(0, true, congested_at),
        Forward::Drop,
        "actual forwarding state must stop"
    );
    let served = engine.downs.get(served).unwrap();
    assert!(
        !served.bw_paused,
        "the same commit serves the track that does fit"
    );
}

#[test]
fn peer_stats_native_cut_applies_allocation_before_the_next_periodic_tick() {
    congested_commit_drives_the_paired_allocator_tracks(true);
}

#[test]
fn peer_stats_native_cut_with_clean_stats_still_applies_allocation_immediately() {
    congested_commit_drives_the_paired_allocator_tracks(false);
}

fn measured_fps_limit(engine: &mut MediaEngine, di: usize) {
    let d = engine.downs.get_mut(di).unwrap();
    d.settings.fps = 15;
    let up = engine.ups.get_mut(d.up).unwrap();
    assert_eq!(d.subscriber_temporal_limit(up), 3);
    // T0/T1/T2 yield 7.5/15/30 fps after the initial settings were applied.
    for frame in 0u16..120 {
        let temporal = [0, 2, 1, 2][frame as usize % 4];
        up.source_rates.observe_vp9_test_source(0, frame, temporal, u32::from(frame) * 3000);
    }
    assert_eq!(up.svc_temporal_cap_for_spatial(d.max_spatial, 15), 1);
}

#[test]
fn video_bind_recomputes_fps_limit_after_source_measurements_arrive() {
    video_bind_with_settings(Instant::now(), false, measured_fps_limit, |engine, di| {
        assert_eq!(engine.downs.get(di).unwrap().subscriber_temporal_limit, 1);
    });
}

#[test]
fn returning_to_original_fps_limit_during_debounce_recomputes_the_layer() {
    let now = Instant::now();
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(now);
    measured_fps_limit(&mut engine, di);
    let down = engine.downs.get_mut(di).unwrap();
    let original = down.settings.clone();
    let mut changed = original.clone();
    changed.fps = 30;
    assert!(!down.update_settings(changed, now));
    assert!(!down.update_settings(original, now));
    let due = down.settings_deadline().unwrap();
    engine.down_timers(due);
    let down = engine.downs.get(di).unwrap();
    assert_eq!(down.subscriber_temporal_limit, 1);
    assert_eq!(down.forwarded_temporal_limit(engine.ups.get(down.up).unwrap()), 1);
}

#[test]
fn packet_keeps_subscriber_fps_limit_until_layer_refresh() {
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(Instant::now());
    let down = engine.downs.get_mut(di).unwrap();
    let up = engine.ups.get(down.up).unwrap();
    // The replacement codec has no rate samples yet. Until UpdateVideoLayer,
    // keep the previously granted subscriber limit even if bandwidth allows more.
    down.settings.fps = 20;
    down.subscriber_temporal_limit = 1;
    down.alloc_temporal_cap = 3;
    assert_eq!(down.forwarded_temporal_limit(up), 1);
    assert_eq!(down.subscriber_temporal_limit, 1);
    assert_eq!(down.subscriber_temporal_limit(up), 3);
}

#[test]
fn sparse_grant_keeps_its_temporal_target_below_requested_spatial() {
    let (mut engine, _, di, _, _) = peer_stats_connected_fixture(Instant::now());
    let d = engine.downs.get_mut(di).unwrap();
    let up = engine.ups.get_mut(d.up).unwrap();
    up.mime = "video/VP8".into();
    d.max_spatial = 1;
    d.subscriber_temporal_limit = 0;
    let camera = crate::allocator::AllocTrack {
        priority: 1,
        max_spatial: d.max_spatial,
        max_temporal: d.allocation_temporal_limit(up) as i32,
        recovery: None,
        bitrates: [[0, 0, 300, 0], [0, 0, 400, 0], [0; 4]],
        exempt: false,
    };
    d.last_grant = crate::allocator::plan(Some(300), &[camera], 0, true).grant(0);
    d.alloc_cap = d.last_grant.spatial;
    d.alloc_temporal_cap = 3;
    assert_eq!(d.alloc_cap, 0);
    assert_eq!(d.forwarded_temporal_limit(up), 2);
    up.mime = "video/H264".into();
    assert_eq!(d.forwarded_temporal_limit(up), 0);
    up.mime = "video/VP8".into();
    d.max_spatial = 0;
    assert_eq!(d.forwarded_temporal_limit(up), 0);
}

#[test]
fn h264_target_is_base_only_without_rewriting_subscriber_fps_limits() {
    let now = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = engine.downs.get_mut(di).unwrap();
    d.subscriber_temporal_limit = 2;
    let ui = d.up;
    // Isolate the allocator from SDP. The same unmeasured 500 kbps
    // spatial encoding must retain its cost across codec changes.
    for (mime, temporal) in [("video/H264", 0), ("video/vp8", 2)] {
        engine.ups.get_mut(ui).unwrap().mime = mime.to_owned();
        engine.allocate_transport(tid, now);
        let d = engine.downs.get_mut(di).unwrap();
        assert_eq!(d.last_grant.temporal, temporal);
        assert_eq!(d.subscriber_temporal_limit, 2);
        assert_eq!(d.forwarded_temporal_limit(engine.ups.get(ui).unwrap()), temporal as u8);
        assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    }
}

#[test]
fn early_warning_prices_a_locked_target_from_the_remaining_live_layer() {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    let at = drive_esmj30x_group(&mut engine, tid, start, 0);
    let d = engine.downs.get_mut(di).unwrap();
    d.current = 0;
    d.target = 0;
    let up = engine.ups.get_mut(d.up).unwrap();
    up.configure_bitrate_reports(Default::default());
    let first = at - Duration::from_secs(2);
    for temporal in 0..=2 {
        up.record_bitrate_bytes(0, temporal, 25_000, first);
    }
    let second = first + Duration::from_secs(1);
    up.advance_bitrate_reports(second);
    up.record_bitrate_bytes(0, 0, 15_000, second);
    up.advance_bitrate_reports(at);
    assert_eq!(up.max_seen_temporal, Some(2));
    assert_eq!(up.bitrate_observation().bitrates[0], [120_000, 0, 0, 0]);

    engine.allocate_transport(tid, at);
    let d = engine.downs.get(di).unwrap();
    assert_eq!(d.last_grant.temporal, 2);
    assert_eq!(d.last_requested_bps, 120_000);
    assert_eq!(engine.transports[&tid].allocated_bps, 120_000);
    assert!(!engine.transports[&tid].allocator_deficient);
}

#[test]
fn early_warning_holds_new_unmanaged_share_while_camera_is_deficient() {
    let start = Instant::now();
    let (mut engine, tid, camera, mut peer, _) = peer_stats_connected_fixture(start);
    let share = add_managed_track_with_source(
        &mut engine, &mut peer, tid, start, "TR_share".into(), 300_000,
        |up| up.spec.source = rtc_core::model::TrackSource::ScreenShare,
    );
    let at = drive_esmj30x_group(&mut engine, tid, start, 0);
    let d = engine.downs.get_mut(camera).unwrap();
    d.allocation_deficient = true;
    d.last_grant = crate::allocator::LayerGrant::PAUSED;
    d.last_requested_bps = 0;
    engine.transports.get_mut(&tid).unwrap().allocator_deficient = true;
    engine.allocate_changed_tracks(tid, &[share], at, false);
    let d = engine.downs.get(share).unwrap();
    assert!(!d.bw_paused);
    assert_eq!(d.alloc_temporal_cap, 0);
    assert!(engine.downs.get(camera).unwrap().allocation_deficient);
}

#[test]
fn early_warning_release_restores_temporal_layers_despite_override() {
    use crate::send_side_bwe::CongestionState;
    let start = Instant::now();
    let (mut engine, tid, di, _peer, _) = peer_stats_connected_fixture(start);
    let at = drive_esmj30x_group(&mut engine, tid, start, 0);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..=2 {
        up.record_bitrate_bytes(0, temporal, 25_000, at - Duration::from_secs(1));
    }
    up.advance_bitrate_reports(at);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.bw_override_bps = 300_000;
    t.spec.allow_pause = true;
    engine.allocate_changed_tracks(tid, &[di], at, false);
    assert_eq!(engine.downs.get(di).unwrap().last_grant.temporal, 0);
    assert!(!engine.transports[&tid].allocator_deficient);

    // Drain the queue with packets arriving closer together than their sends.
    for i in 1..=60u16 {
        let sent = at + Duration::from_millis(u64::from(i) * 100);
        engine.on_send_side_input(tid, send_side_sent(sent, 30 + i));
    }
    let clear = at + Duration::from_secs(6);
    engine.on_send_side_input(tid, send_side_report(clear, 31, 1054, &esmj30x_deltas(0, 75_000, 60)));
    let t = &engine.transports[&tid];
    assert_eq!(t.send_side.as_ref().unwrap().congestion_state(), CongestionState::None);
    assert_eq!(t.bw_override_bps, 300_000);
    assert_eq!(engine.downs.get(di).unwrap().last_grant.temporal, 2);
}

#[test]
fn early_warning_starts_unlocked_video_at_base_without_committing_capacity() {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    let at = drive_esmj30x_group(&mut engine, tid, start, 0);
    engine.allocate_transport(tid, at);
    let d = engine.downs.get(di).unwrap();
    assert_eq!(d.alloc_temporal_cap, 0);
    assert!(!d.bw_paused);
    assert!(!engine.transports[&tid].allocator_deficient);
    assert_eq!(engine.transports[&tid].capacity(), Some(0));
    let clear = at + Duration::from_millis(1);
    engine.transports.get_mut(&tid).unwrap().send_side.as_mut().unwrap().reset(clear);
    engine.allocate_transport(tid, clear);
    assert_eq!(engine.downs.get(di).unwrap().alloc_temporal_cap, crate::layers::MAX_TEMPORAL as u8);
    assert_eq!(engine.transports[&tid].capacity(), Some(0));
}

#[test]
fn svc_probe_waits_for_the_selected_temporal_layer_before_first_rate_sample() {
    let now = Instant::now();
    let high = crate::allocator::LayerGrant { spatial: 0, temporal: 2 };
    let low = crate::allocator::LayerGrant { spatial: 0, temporal: 0 };
    for (mime, svc) in [("video/VP9", true), ("video/AV1", true), ("video/AV1", false)] {
        let (mut engine, _, di) = peer_stats_allocation_fixture(now);
        let d = engine.downs.get_mut(di).unwrap();
        let up = engine.ups.get_mut(d.up).unwrap();
        up.mime = mime.into();
        up.svc = svc;
        assert_eq!(up.max_seen_temporal, None);
        d.target = 0;
        if mime == "video/VP9" {
            d.on_vp9_frame(0, 0, true, 2, false, true);
            d.on_vp9_frame(0, 2, false, 2, false, true);
        } else {
            d.commit_av1_packet_selection(0, 0, 2);
        }
        assert!(d.grant_locked(low, up));
        assert!(!d.grant_locked(high, up), "{mime} svc={svc}");
        if mime == "video/VP9" {
            d.on_vp9_frame(0, 2, false, 2, true, true);
        } else {
            d.commit_av1_packet_selection(0, 2, 2);
        }
        assert!(d.grant_locked(high, up));
        assert!(!d.grant_locked(low, up));
    }
}

#[test]
fn vp8_probe_waits_for_temporal_sync_before_first_rate_sample() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let d = engine.downs.get_mut(di).unwrap();
    let up = engine.ups.get(d.up).unwrap();
    assert!(up.mime.eq_ignore_ascii_case("video/vp8"));
    assert_eq!(up.max_seen_temporal, None);
    d.target = 0;
    let high = crate::allocator::LayerGrant { spatial: 0, temporal: 2 };
    for (id, tid, sync, target, locked) in [
        (1, 0, false, 0, false),
        (2, 2, true, 2, false),
        (3, 1, true, 2, false),
        (4, 2, true, 2, true),
    ] {
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: Some(id),
            tl0_picture_id: Some(1),
            layer_index: tid,
            sync,
            discardable: false,
            is_keyframe: id == 1,
        };
        d.on_vp8_frame(0, frame, Some(42), false, target, now);
        assert_eq!(d.grant_locked(high, up), locked, "picture {id}");
    }
}

#[test]
fn one_dd_probe_lock_uses_the_next_temporal_layer_after_the_marker() {
    use crate::allocator::LayerGrant;
    let now = Instant::now();
    for mime in ["video/VP9", "video/AV1"] {
        let (mut engine, _, di) = peer_stats_allocation_fixture(now);
        let d = engine.downs.get_mut(di).unwrap();
        let up = engine.ups.get_mut(d.up).unwrap();
        up.mime = mime.into();
        up.svc = false;
        up.max_seen_temporal = Some(2);
        d.one_dd.start_source(1, 0);
        let mut rx = crate::av1::PacketReceiver::default();
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(crate::av1::RawDescriptor(std::sync::Arc::from(
            [0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20],
        )));
        let packet = rx.parse(&ext, 1, now, false).unwrap();
        let high = LayerGrant {
            spatial: 0,
            temporal: 2,
        };
        let low = LayerGrant {
            spatial: 0,
            temporal: 0,
        };
        for (cap, marker, expected) in [(2, false, high), (0, false, high), (0, true, low)] {
            let output = d
                .one_dd
                .select(&packet, cap, cap == 2, false, marker)
                .unwrap();
            assert_eq!(output, 2, "finish the packet at the old temporal layer");
            d.commit_one_dd_selection(0, cap, now);
            assert_eq!(d.current_layer(up), expected, "{mime} marker={marker}");
            // A fresh DD target can precede the next one-second ceiling
            // sample. The old T0 sample must not make T0 and T2 equivalent.
            for sampled in [None, Some(0), Some(2)] {
                up.max_seen_temporal = sampled;
                assert_eq!(d.grant_locked(low, up), marker);
                assert_eq!(d.grant_locked(high, up), !marker);
            }
        }
        // On missing DD the simulcast selector follows the target directly.
        d.one_dd.disabled = true;
        d.commit_one_dd_selection(0, 2, now);
        assert_eq!(d.current_layer(up), high, "{mime} without DD");
        assert!(d.grant_locked(high, up));
        assert!(!d.grant_locked(low, up));
    }
}

#[test]
fn probe_ping_refreshes_the_upgrade_after_spatial_lock_without_regranting() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = e.downs.get_mut(di).unwrap();
    d.max_spatial = 1;
    let up = e.ups.get_mut(d.up).unwrap();
    let mut high = up.layers[0].clone();
    high.spatial_layer = 1;
    high.bitrate = 1_500_000;
    high.ssrc = 2;
    up.layers[0].quality = rtc_core::model::VideoQuality::Low;
    up.layers.push(high);
    let t = e.transports.get_mut(&tid).unwrap();
    t.bw_override_bps = 550_000;
    assert_eq!(t.recovery_capacity(), Some(0));
    e.allocate_transport(tid, now);
    e.transports.get_mut(&tid).unwrap().bw_override_bps = 0;
    let t = &e.transports[&tid];
    assert_eq!(t.probe_locks, [(di, false)]);
    assert!(t.probes.awaiting_layer);
    let due = t.allocator_ping_at.unwrap();
    let before = t.allocated_bps;
    e.downs.get_mut(di).unwrap().current = 0;
    e.probe_ping(due);
    let t = &e.transports[&tid];
    assert_eq!(t.probe_locks, [(di, true)]);
    assert!(!t.probes.awaiting_layer);
    assert_eq!(t.allocated_bps, before);
    assert_eq!(e.downs.get(di).unwrap().last_grant.spatial, 0);
}

#[test]
fn receiver_ping_reprobes_after_settlement_without_an_extra_tick() {
    check_receiver_reprobe(false);
}

#[test]
fn receiver_catch_up_prices_live_usage_without_recommitting_an_unchanged_layer() {
    check_receiver_reprobe(true);
}

fn check_receiver_reprobe(keep_base: bool) {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let mut cfg = e.cfg.rtc.congestion_control.clone();
    cfg.use_send_side_bwe = false;
    cfg.use_send_side_bwe_interceptor = false;
    // The cold allocator has no committed estimate. Give the retained
    // base enough headroom through the configured floor.
    if keep_base {
        cfg.stream_allocator.min_channel_capacity = 500_000;
    }
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    if keep_base {
        let down = e.downs.get_mut(di).unwrap();
        down.max_spatial = 1;
        down.current = 0;
        let mut high = up.layers[0].clone();
        high.spatial_layer = 1;
        high.ssrc = 2;
        up.layers[0].quality = rtc_core::model::VideoQuality::Low;
        up.layers.push(high);
        up.configure_bitrate_reports(Default::default());
        up.record_bitrate_bytes(0, 0, 62_500, now);
        up.record_bitrate_bytes(1, 0, 18_750_000, now);
        up.advance_bitrate_reports(now + Duration::from_secs(1));
        assert!(up.take_bitrate_price_change());
    } else {
        up.configure_bitrate_reports(Default::default());
        up.record_bitrate_bytes(0, 0, 18_750_000, now);
        up.advance_bitrate_reports(now + Duration::from_secs(1));
    }
    let t = e.transports.get_mut(&tid).unwrap();
    t.send_side = None;
    t.remote_feedback = Some(crate::feedback::Feedback::new(&cfg, now));
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.allocator_ping_at = None;
    e.allocate_transport(tid, now + Duration::from_secs(1));
    if keep_base {
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 500_000);
    }
    let first = now + Duration::from_secs(4);
    if keep_base {
        // A new price without a layer change must reach the next probe
        // before a periodic stats pass or the previous probe's settlement.
        let up = e.ups.get_mut(ui).unwrap();
        let at = now + Duration::from_secs(1);
        up.record_bitrate_bytes(0, 0, 225_000, at);
        up.record_bitrate_bytes(1, 0, 56_250_000, at);
        e.bitrate_report_timers(first);
        assert_eq!(e.transports[&tid].allocated_bps, 600_000);
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 500_000);
    }
    e.probe_ping(first);
    let t = e.transports.get_mut(&tid).unwrap();
    assert_eq!(t.probe_counters().0, 1);
    // A long-running probe has already waited out the start-based interval.
    let end = first + Duration::from_secs(5);
    t.remote_feedback.as_mut().unwrap().finish(&mut t.rtc, &[], false, end);
    let settled = end + Duration::from_secs(1);
    if keep_base {
        // Six seconds since the last sample. The base now costs 700 kbps
        // and the upgrade is still above the available capacity.
        let up = e.ups.get_mut(ui).unwrap();
        up.record_bitrate_bytes(0, 0, 525_000, first);
        up.record_bitrate_bytes(1, 0, 112_500_000, first);
        up.advance_bitrate_reports(settled);
    }
    e.probe_ping(settled);
    if keep_base {
        assert_eq!(e.transports[&tid].allocated_bps, 700_000);
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 500_000);
    }
    let t = &e.transports[&tid];
    assert!(t.allocator_deficient);
    assert_eq!(t.probe_counters().0, 2, "next attempt on the settlement ping");
    assert_eq!(t.allocator_ping_at, Some(settled + Duration::from_millis(100)));
}

#[test]
fn native_probe_prices_the_latest_completed_window() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 125_000, now);
    let at = now + Duration::from_secs(1);
    up.advance_bitrate_reports(at);
    let due = now + Duration::from_secs(4);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.allocator_ping_at = Some(due);
    e.allocate_transport(tid, at);
    let grant = e.downs.get(di).unwrap().last_grant;
    // A complete new window can precede the allocator's price notification.
    let up = e.ups.get_mut(ui).unwrap();
    up.record_bitrate_bytes(0, 0, 225_000, at);
    up.advance_bitrate_reports(due);
    e.probe_ping(due);
    assert_eq!(e.downs.get(di).unwrap().last_grant, grant);
    let t = e.transports.get_mut(&tid).unwrap();
    let probe = t.send_side.as_mut().unwrap().stop_probe_cluster(due).unwrap();
    assert_eq!(probe.goal.desired_bps, 720_000);
}

#[test]
fn receiver_ping_wakes_idle_padding_only_when_due() {
    let now = Instant::now();
    let mut receiver = engine(now);
    let cfg = &mut receiver.cfg.rtc.congestion_control;
    cfg.use_send_side_bwe = false;
    cfg.use_send_side_bwe_interceptor = false;
    let (mut e, tid, di, _, _) =
        video_bind_with_engine(receiver, now, false, |_, _| {}, |_, _| {});
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 125_000, now);
    let at = now + Duration::from_secs(1);
    up.advance_bitrate_reports(at);
    let due = now + Duration::from_secs(4);
    let t = e.transports.get_mut(&tid).unwrap();
    assert!(t.remote_feedback.is_some());
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.allocator_ping_at = Some(due);
    e.allocate_transport(tid, at);
    let probe_rate = |e: &MediaEngine| {
        e.transports[&tid].remote_feedback.as_ref().unwrap().active_probe_rate()
    };
    assert_eq!(probe_rate(&e), None);
    // A complete new window can precede the allocator's price notification.
    let up = e.ups.get_mut(ui).unwrap();
    up.record_bitrate_bytes(0, 0, 225_000, at);
    up.advance_bitrate_reports(due);
    e.dirty.clear();
    e.probe_ping(due - Duration::from_millis(1));
    assert!(e.dirty.is_empty());
    assert_eq!(probe_rate(&e), None);
    assert_eq!(e.next_probe_deadline(), None);
    assert_eq!(e.next_probe_wakeup(), Some(due));
    assert!(!e.allocator_ping_due(due - Duration::from_millis(1)));
    assert!(e.allocator_ping_due(due));
    e.probe_ping(due);
    assert!(!e.allocator_ping_due(due));
    assert_eq!(probe_rate(&e), Some(720_000)); // 600 kbps plus 20% overage
    assert!(!e.downs.get(di).unwrap().last_grant.valid());
    assert!(e.dirty.contains(&tid));
    let t = &e.transports[&tid];
    assert_eq!(t.probe_counters().0, 1);
    assert_eq!(t.allocator_ping_at, Some(due + Duration::from_millis(100)));

    // A queued packet retains its arrival time even though the probe is due now.
    let deadline = |e: &MediaEngine| {
        e.transports[&tid].remote_feedback.as_ref().unwrap().deadline()
    };
    assert_eq!(deadline(&e), Some(due));
    // A queued notification can outlive its binding. Go looks up the
    // track in this allocator before deciding to stop its current probe.
    e.downs.get_mut(di).unwrap().transport = Some(TransportId::next());
    e.allocate_changed_tracks(tid, &[di], due, false);
    assert_eq!(deadline(&e), Some(due));
    e.downs.get_mut(di).unwrap().transport = Some(tid);
    e.downs.get_mut(di).unwrap().codec_failed = true;
    e.allocate_changed_tracks(tid, &[di], due, false);
    assert_eq!(deadline(&e), Some(due));
    e.downs.get_mut(di).unwrap().codec_failed = false;
    static DISPATCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let dispatch = due + Duration::from_millis(45);
    DISPATCH.set(dispatch).unwrap();
    e.allocator_estimate_clock = Some(|| *DISPATCH.get().unwrap());
    e.drive_now(tid, due - Duration::from_millis(5));
    // A burst can fail without a ready sender, but must not remain overdue.
    assert!(deadline(&e).is_none_or(|at| at == dispatch + Duration::from_millis(10)));
    assert_eq!(e.transports[&tid].rtc_clock, dispatch);

    // A late engine wake skips missed ticks but preserves the ticker phase.
    e.probe_ping(due + Duration::from_millis(337));
    let t = &e.transports[&tid];
    assert_eq!(t.allocator_ping_at, Some(due + Duration::from_millis(400)));
    assert_eq!(t.probe_counters().0, 1);
}

#[test]
fn media_probe_waits_for_the_first_bitrate_report() {
    let now = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(now);
    let mut cfg = engine.cfg.rtc.congestion_control.clone();
    cfg.stream_allocator.probe_mode = "media".into();
    let t = engine.transports.get_mut(&tid).unwrap();
    t.send_side = Some(crate::send_side_bwe::SendSideBwe::new(&cfg, now));
    t.spec.allow_pause = true;
    t.committed_channel_capacity_bps = 71_111;
    t.allocator_ping_at = None;
    t.allocator_deficient = true;
    engine.allocate_transport(tid, now);
    assert!(engine.downs.get(di).unwrap().bw_paused);
    engine.probe_ping(now + Duration::from_millis(100));
    assert!(engine.downs.get(di).unwrap().bw_paused);
    assert_eq!(engine.transports[&tid].allocated_bps, 0);

    // Without a new capacity estimate, the first measured layer now
    // permits a real media probe at its own rate, not the declared rate.
    let up = engine.ups.get_mut(engine.downs.get(di).unwrap().up).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 37_500, now);
    let at = now + Duration::from_secs(1);
    engine.bitrate_report_timers(at);
    assert!(engine.downs.get(di).unwrap().bw_paused);
    engine.probe_ping(at);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    assert_eq!(engine.transports[&tid].allocated_bps, 300_000);
    assert_eq!(engine.transports[&tid].committed_channel_capacity_bps, 71_111);
}

#[test]
fn media_probe_resumes_a_paused_sender_without_a_capacity_commit() {
    check_paused_media_probe(false);
}

#[test]
fn media_probe_resumes_a_paused_sender_after_visibility_mute() {
    check_paused_media_probe(true);
}

fn check_paused_media_probe(hide: bool) {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    let now = start + Duration::from_secs(1);
    let up = engine.ups.get_mut(engine.downs.get(di).unwrap().up).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 62_500, start);
    up.advance_bitrate_reports(now);
    let mut cfg = engine.cfg.rtc.congestion_control.clone();
    cfg.stream_allocator.probe_mode = "media".into();
    let t = engine.transports.get_mut(&tid).unwrap();
    t.send_side = Some(crate::send_side_bwe::SendSideBwe::new(&cfg, now));
    t.spec.allow_pause = true;
    t.committed_channel_capacity_bps = 71_111;
    // Replace the old estimator's stable timer along with the estimator.
    t.allocator_ping_at = None;
    t.allocator_deficient = true;
    engine.allocate_transport(tid, now);
    assert!(engine.downs.get(di).unwrap().bw_paused);
    let due = now + Duration::from_millis(100);
    assert_eq!(engine.transports[&tid].allocator_ping_at, Some(due));
    let down = engine.downs.get(di).unwrap();
    let limits = (down.max_spatial, down.subscriber_temporal_limit);
    if hide {
        engine.handle_command(
            rtc_core::media_api::MediaCommand::UpdateTrackSettings {
                subscriber: down.spec.subscriber.clone(),
                track_sid: down.spec.track_sid.clone(),
                settings: rtc_core::model::TrackSettings {
                    disabled: true,
                    fps: 1,
                    ..Default::default()
                },
            },
            now,
        );
        assert_eq!(engine.downs.get(di).unwrap().settings_deadline(), Some(due));
    }
    engine.probe_ping(due - Duration::from_millis(1));
    assert!(engine.downs.get(di).unwrap().bw_paused);
    if hide {
        engine.down_timers(due);
        let down = engine.downs.get(di).unwrap();
        assert!(down.settings.disabled);
        assert!(!down.sub_muted);
        assert_eq!((down.max_spatial, down.subscriber_temporal_limit), limits);
        assert!(down.bw_paused);
    }
    engine.probe_ping(due);
    assert_eq!(
        engine.transports[&tid].allocator_ping_at,
        Some(due + Duration::from_secs(15))
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    let t = &engine.transports[&tid];
    assert_eq!(t.allocated_bps, 500_000);
    assert_eq!(t.committed_channel_capacity_bps, 71_111);
    assert!(!t.allocator_deficient);
}

#[test]
fn cooperative_upgrade_before_first_report_uses_the_locked_vp9_layer() {
    use crate::allocator::LayerGrant;
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = e.downs.get_mut(di).unwrap();
    let up = e.ups.get_mut(d.up).unwrap();
    up.mime = "video/VP9".into();
    up.svc = true;
    d.target = 0;
    d.on_vp9_frame(0, 0, true, 2, false, true);
    d.on_vp9_frame(0, 2, false, 2, true, true);
    let locked = LayerGrant { spatial: 0, temporal: 2 };
    assert_eq!(d.current_layer(up), locked);
    assert!(!up.bitrate_observation().has_report_at(now));
    // A requested downgrade has not taken effect on the wire yet.
    d.last_grant = LayerGrant { spatial: 0, temporal: 0 };
    d.last_requested_bps = 500_000;
    d.subscriber_temporal_limit = 3;
    let t = e.transports.get_mut(&tid).unwrap();
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_changed_tracks(tid, &[di], now, false);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant, locked);
    assert_eq!(d.last_requested_bps, 0);
    assert!(!d.bw_paused);
    e.periodic_tick(now);
    assert_eq!(e.transports[&tid].allocated_bps, 0);

    // The first real window must replace the zero cost without waiting
    // for another subscription change or congestion notification.
    let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
    for temporal in 0..=2 {
        up.on_frame(0, None, temporal, 12_500, now);
    }
    e.periodic_tick(now + Duration::from_secs(1));
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant, locked);
    assert_eq!(d.last_requested_bps, 300_000);
    assert_eq!(e.transports[&tid].allocated_bps, 300_000);
}

#[test]
fn cooperative_layer_change_before_first_report_follows_the_forwarded_layer() {
    use crate::allocator::LayerGrant;
    for (locked, pending) in [(false, true), (true, true), (true, false)] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_waiting".into(), 600_000);
        let at = now + Duration::from_secs(1);
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let d = e.downs.get_mut(b).unwrap();
        d.last_grant = base;
        d.last_requested_bps = 300_000;
        d.allocation_deficient = true;
        let up = e.ups.get_mut(d.up).unwrap();
        up.configure_bitrate_reports(Default::default());
        for temporal in 0..=1 {
            up.record_bitrate_bytes(0, temporal, 37_500, now);
        }
        up.advance_bitrate_reports(at);
        let d = e.downs.get_mut(a).unwrap();
        d.last_grant = LayerGrant { temporal: i32::from(pending), ..base };
        d.last_requested_bps = 500_000;
        d.current = if locked { 0 } else { -1 };
        d.subscriber_temporal_limit = 1;
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 800_000;
        e.allocate_changed_tracks(tid, &[a], at, false);
        let cold = e.downs.get(a).unwrap();
        assert_eq!(cold.last_grant, if locked { base } else { LayerGrant::PAUSED });
        // A committed change is priced from the empty report. Only an
        // unchanged lock retains the previous bandwidth request.
        let retained = locked && !pending;
        assert_eq!(cold.last_requested_bps, if retained { 500_000 } else { 0 });
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, i32::from(!retained));
        e.periodic_tick(at);
        assert_eq!(e.transports[&tid].allocated_bps, if retained { 800_000 } else { 600_000 });
    }
}

#[test]
fn cooperative_dry_feed_only_releases_a_pending_target() {
    check_cooperative_dry_feed(Duration::from_secs(1), 37_500);
}

#[test]
fn cooperative_dry_feed_before_first_temporal_sample() {
    check_cooperative_dry_feed(Duration::from_millis(250), 9_375);
}

fn check_cooperative_dry_feed(interval: Duration, bytes: usize) {
    for locked in [true, false] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_waiting".into(), 600_000);
        let first = now + interval;
        for di in [a, b] {
            let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
            up.configure_bitrate_reports(rtc_core::config::VideoBitrateReport {
                video: [Some(interval); 3],
                ..Default::default()
            });
            up.record_bitrate_bytes(0, 0, bytes, now);
            if di == b {
                up.record_bitrate_bytes(0, 1, bytes, now);
            }
            up.advance_bitrate_reports(first);
            if di == b {
                for temporal in 0..=1 {
                    up.record_bitrate_bytes(0, temporal, bytes, first);
                }
            }
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 600_000;
        e.allocate_transport(tid, first);
        assert_eq!(e.downs.get(a).unwrap().last_grant.temporal, 0);
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, 0);
        e.downs.get_mut(a).unwrap().current = if locked { 0 } else { -1 };
        e.bitrate_report_timers(first + interval);
        let dry = e.downs.get(a).unwrap();
        assert_eq!(dry.last_requested_bps, if locked { 300_000 } else { 0 });
        assert_eq!(dry.last_grant.valid(), locked);
        if !locked {
            assert_eq!(dry.last_grant, crate::allocator::LayerGrant::PAUSED);
        }
        assert_eq!(e.transports[&tid].allocated_bps, 600_000);
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, i32::from(!locked));
    }
}

#[test]
fn svc_spatial_upgrade_updates_both_initial_selection_and_keyframe_target() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = e.downs.get_mut(di).unwrap();
    let up = e.ups.get_mut(d.up).unwrap();
    up.svc = true;
    up.mime = "video/VP9".into();
    up.on_frame(0, None, 0, 25_000, now);
    up.on_frame(1, None, 0, 50_000, now);
    let at = now + Duration::from_secs(1);
    up.roll_bitrate_window(at);
    d.max_spatial = 0;
    e.transports.get_mut(&tid).unwrap().bw_override_bps = 600_000;
    e.allocate_transport(tid, at);

    let d = e.downs.get_mut(di).unwrap();
    assert_eq!(d.last_grant.spatial, 0);
    assert_eq!(d.alloc_cap, crate::layers::MAX_SPATIAL);
    // A higher preference arrives before the first dependency descriptor.
    d.max_spatial = 1;
    d.refresh_source_target([true, true, false], [true; 3], true);
    assert_eq!(d.target, 0);
    assert_eq!(d.effective_max(), 0);
    d.current = 0;
    e.allocate_transport(tid, at);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant.spatial, 1);
    assert_eq!(d.effective_max(), 1);
    assert_eq!(d.target, 1);
    assert!(d.wants_keyframe());
}

#[test]
fn cooperative_fps_increase_waits_for_a_new_temporal_grant() {
    let now = Instant::now();
    let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
    let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_other_camera".into(), 800_000);
    measured_fps_limit(&mut e, a);
    e.downs.get_mut(a).unwrap().settings.fps = 8;
    e.on_settings_applied(a, now);
    let at = now + Duration::from_secs(1);
    for di in [a, b] {
        let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
        up.configure_bitrate_reports(Default::default());
        for temporal in 0..3 {
            up.record_bitrate_bytes(0, temporal, 25_000, now);
        }
        up.advance_bitrate_reports(at);
    }
    let t = e.transports.get_mut(&tid).unwrap();
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_transport(tid, at);
    assert!(e.transports[&tid].allocator_deficient);
    let down = e.downs.get_mut(a).unwrap();
    assert_eq!(down.subscriber_temporal_limit, 0);
    down.settings.fps = 15;
    e.on_settings_applied(a, at);
    let down = e.downs.get(a).unwrap();
    assert_eq!(down.subscriber_temporal_limit, 1);
    assert_eq!(down.last_grant.temporal, 0);
    assert_eq!(down.forwarded_temporal_limit(e.ups.get(down.up).unwrap()), 0);

    e.transports.get_mut(&tid).unwrap().committed_channel_capacity_bps = 1_000_000;
    e.allocate_transport(tid, at);
    let down = e.downs.get(a).unwrap();
    assert_eq!(down.last_grant.temporal, 1);
    assert_eq!(down.forwarded_temporal_limit(e.ups.get(down.up).unwrap()), 1);
}

#[test]
fn unmanaged_share_forwarding_follows_the_sampled_temporal_target() {
    check_optimal_temporal_target(rtc_core::model::TrackSource::ScreenShare);
}

#[test]
fn optimal_early_bitrate_does_not_set_the_temporal_ceiling() {
    let start = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(start);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.spec.source = rtc_core::model::TrackSource::Camera;
    up.configure_bitrate_reports(rtc_core::config::VideoBitrateReport {
        video: [Some(Duration::from_millis(250)); 3],
        ..Default::default()
    });
    up.record_bitrate_bytes(0, 0, 12_500, start);
    let first = start + Duration::from_millis(250);
    up.advance_bitrate_reports(first);
    assert_eq!(up.max_seen_temporal, None);
    e.allocate_transport(tid, first);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_requested_bps, 400_000);
    assert_eq!(d.last_grant.temporal, 3);

    let up = e.ups.get_mut(ui).unwrap();
    up.record_bitrate_bytes(0, 0, 37_500, first);
    let sampled = start + Duration::from_secs(1);
    up.advance_bitrate_reports(sampled);
    assert_eq!(up.max_seen_temporal, Some(0));
    e.allocate_transport(tid, sampled);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant.temporal, 0);
    assert_eq!(d.last_requested_bps, 400_000);
}

#[test]
fn camera_forwarding_follows_the_sampled_temporal_target() {
    check_optimal_temporal_target(rtc_core::model::TrackSource::Camera);
}

fn check_optimal_temporal_target(source: rtc_core::model::TrackSource) {
    let start = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(start);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.spec.source = source;
    up.configure_bitrate_reports(Default::default());
    assert_eq!(up.unmanaged_screenshare(), source == rtc_core::model::TrackSource::ScreenShare);
    let mut now = start;
    for (highest, target) in [(0, 0), (2, 2), (3, 3), (0, 3)] {
        let up = e.ups.get_mut(ui).unwrap();
        for temporal in 0..=highest {
            up.record_bitrate_bytes(0, temporal, 50_000, now);
        }
        now += Duration::from_secs(4);
        up.advance_bitrate_reports(now);
        e.allocate_transport(tid, now);
        let d = e.downs.get(di).unwrap();
        assert!(d.allow_opportunistic_start);
        assert_eq!(d.last_grant.temporal, target);
        assert_eq!(d.forwarded_temporal_limit(e.ups.get(ui).unwrap()), target as u8);
        assert_eq!(d.subscriber_temporal_limit, 3);
        assert_eq!(d.last_requested_bps, (highest as u64 + 1) * 100_000);
        assert!(!d.allocation_deficient);
        assert!(!e.transports[&tid].allocator_deficient);
    }
}

#[test]
fn unmanaged_share_only_consumes_headroom_after_its_notification() {
    for share_first in [false, true] {
        for batch in [false, true] {
            let now = Instant::now();
            let (mut e, tid, camera, mut peer, _) = peer_stats_connected_fixture(now);
            let share = add_managed_track_with_source(
                &mut e, &mut peer, tid, now, "TR_share".into(), 300_000,
                |up| up.spec.source = rtc_core::model::TrackSource::ScreenShare,
            );
            let at = now + Duration::from_secs(1);
            for (di, bytes) in [(camera, 50_000), (share, 37_500)] {
                let d = e.downs.get_mut(di).unwrap();
                d.last_grant = crate::allocator::LayerGrant::PAUSED;
                d.last_requested_bps = 0;
                d.allocation_deficient = di == camera;
                let up = e.ups.get_mut(d.up).unwrap();
                let mut config = rtc_core::config::VideoBitrateReport::default();
                config.screenshare = config.video;
                up.configure_bitrate_reports(config);
                up.record_bitrate_bytes(0, 0, bytes, now);
                up.advance_bitrate_reports(at);
            }
            let t = e.transports.get_mut(&tid).unwrap();
            t.spec.allow_pause = true;
            t.allocator_deficient = true;
            t.committed_channel_capacity_bps = 600_000;
            let order = if share_first { [share, camera] } else { [camera, share] };
            for group in order.chunks(if batch { 2 } else { 1 }) {
                e.allocate_changed_tracks(tid, group, at, false);
            }
            // An exempt share always starts. Its own allocation does not
            // displace a camera that already resumed on the same connection.
            assert_eq!(e.downs.get(share).unwrap().last_requested_bps, 300_000);
            assert_eq!(
                e.downs.get(camera).unwrap().last_requested_bps,
                if share_first { 0 } else { 400_000 },
                "share_first={share_first}, batch={batch}"
            );
        }
    }
}

#[test]
fn unmanaged_share_bind_keeps_the_deficient_camera_grant_until_measured() {
    let now = Instant::now();
    let (mut e, tid, camera, mut peer, _) = peer_stats_connected_fixture(now);
    let first = now + Duration::from_secs(1);
    let up = e.ups.get_mut(e.downs.get(camera).unwrap().up).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..4 {
        up.record_bitrate_bytes(0, temporal, 25_000, now);
    }
    up.advance_bitrate_reports(first);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_transport(tid, first);
    assert_eq!(e.downs.get(camera).unwrap().last_grant.temporal, 2);
    let share = add_managed_track_with_source(
        &mut e, &mut peer, tid, first, "TR_share".into(), 200_000,
        |up| {
            up.spec.source = rtc_core::model::TrackSource::ScreenShare;
            up.configure_bitrate_reports(Default::default());
            up.record_bitrate_bytes(0, 0, 25_000, now);
            up.advance_bitrate_reports(first);
        },
    );
    assert!(e.ups.get(e.downs.get(share).unwrap().up).unwrap().unmanaged_screenshare());
    assert!(e.downs.get(share).unwrap().last_grant.valid());
    assert_eq!(e.downs.get(camera).unwrap().last_grant.temporal, 2);
    // Go AllocateOptimal starts the share but requests zero until the
    // first tracker report. Even a channel rebuild must leave T2 intact.
    assert_eq!(e.downs.get(share).unwrap().last_requested_bps, 0);
    assert_eq!(e.transports[&tid].allocated_bps, 600_000);
    e.allocate_transport(tid, first);
    assert_eq!(e.downs.get(camera).unwrap().last_grant.temporal, 2);
    assert_eq!(e.transports[&tid].allocated_bps, 600_000);

    // The first four-second report prices the existing T3 target.
    let original = e.downs.get(share).unwrap().last_grant;
    assert_eq!(original.temporal, 3);
    let up = e.ups.get_mut(e.downs.get(share).unwrap().up).unwrap();
    for temporal in 1..4 {
        up.record_bitrate_bytes(0, temporal, 50_000, first);
    }
    let up = e.ups.get_mut(e.downs.get(camera).unwrap().up).unwrap();
    for temporal in 0..4 {
        up.record_bitrate_bytes(0, temporal, 75_000, first);
    }
    e.bitrate_report_timers(now + Duration::from_secs(4));
    let share_di = share;
    let share = e.downs.get(share_di).unwrap();
    assert_eq!(share.last_grant, original);
    assert_eq!(e.transports[&tid].allocated_bps, 950_000);
    assert_eq!(share.last_requested_bps, 350_000);

    // A static screen can lose all enhancement samples, then go silent.
    // Preserve the selected temporal ceiling but reserve only live bytes.
    let (share_ui, camera_ui) = (share.up, e.downs.get(camera).unwrap().up);
    let mut at = now + Duration::from_secs(4);
    // With the measured share now consuming 350 kbps, the next rebuild
    // can afford only the 200 kbps camera base on this 600 kbps channel.
    e.allocate_transport(tid, at);
    assert_eq!(e.downs.get(camera).unwrap().last_grant.temporal, 0);
    assert_eq!(e.transports[&tid].allocated_bps, 550_000);
    e.ups.get_mut(share_ui).unwrap().record_bitrate_bytes(0, 0, 50_000, at);
    for expected in [100_000, 0] {
        let up = e.ups.get_mut(camera_ui).unwrap();
        for temporal in 0..4 {
            up.record_bitrate_bytes(0, temporal, 100_000, at);
        }
        at += Duration::from_secs(4);
        e.bitrate_report_timers(at);
        let screen = e.downs.get(share_di).unwrap();
        assert_eq!(screen.last_grant, original);
        assert_eq!(screen.last_requested_bps, expected);
        assert_eq!(e.transports[&tid].allocated_bps, 200_000 + expected);
    }
}

#[test]
fn stable_bind_preserves_other_tracks_committed_temporal_target() {
    check_stable_track_update(false);
}

#[test]
fn fec_loss_when_declined_survives_rebind_but_not_retirement() {
    let now = Instant::now();
    let (mut e, tid, active, _peer, _) = peer_stats_connected_fixture(now);
    let mid = e.downs.get(active).unwrap().mid.unwrap();
    let t = e.transports.get_mut(&tid).unwrap();
    let ssrc = t.rtc.direct_api().stream_tx_by_mid(mid, None).unwrap().ssrc();
    let media = *ssrc;
    let decl = crate::sdp_munge::FecSendDecl { media, repair: media ^ 1, pt: 118 };
    let bind = |t: &mut crate::transport::Transport| {
        t.fec_send_offers.insert(mid, decl);
        t.fec_send_answered.insert(mid, decl.pt);
        assert_eq!(t.bind_fec_send(mid, Default::default(), Default::default(), 0), Some(media));
    };
    let report = |extended_highest, cumulative_lost| str0m::ReceiverReportCounters {
        mid, ssrc, extended_highest, cumulative_lost, rtt_ms: 40, received_at: now,
    };
    bind(t);
    t.apply_fec_reports(&[report(100, 0)], |_| (640, 360));
    t.fec_send_answered.remove(&mid);
    t.close_fec_send(mid);
    // Finish one window without an encoder, then start a fresh one.
    let mut other = report(180, 60);
    other.ssrc = decl.repair.into();
    t.apply_fec_reports(&[report(120, 10), report(130, 11), other], |_| unreachable!());
    assert!(t.rtc.fec_send_pair(ssrc).is_none());
    bind(t);
    assert_eq!(t.fec_send[&media].loss().update(140, 12), Some(25));
    t.close_fec_send(mid);
    t.retire_fec_send(mid);
    bind(t);
    assert_eq!(t.fec_send[&media].loss().update(160, 20), None);
}

#[test]
fn flexfec_send_overhead_only_reallocates_the_protected_track() {
    check_stable_track_update(true);
}

fn check_stable_track_update(fec: bool) {
    let now = Instant::now();
    let (mut e, tid, active, mut peer, _) = peer_stats_connected_fixture(now);
    let added = add_managed_track(&mut e, &mut peer, tid, now, "TR_new".into(), 600_000);
    let first = now + Duration::from_secs(1);
    let ui = e.downs.get(active).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 25_000, now);
    up.advance_bitrate_reports(first);
    e.allocate_transport(tid, first);
    assert!(!e.transports[&tid].allocator_deficient);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 0);

    // The receiver has a fresh sample but hasn't posted its own layer change yet.
    let second = first + Duration::from_secs(1);
    let up = e.ups.get_mut(ui).unwrap();
    for temporal in 0..=1 {
        up.record_bitrate_bytes(0, temporal, 50_000, first);
    }
    up.advance_bitrate_reports(second);
    let notify = |e: &mut MediaEngine, di, media| {
        if fec {
            let mid = e.downs.get(di).unwrap().mid.unwrap();
            let t = e.transports.get_mut(&tid).unwrap();
            t.fec_send_offers.insert(mid, crate::sdp_munge::FecSendDecl {
                media, repair: media + 1, pt: 118,
            });
            t.fec_alloc_due.insert(media);
            e.mark_dirty(tid);
            e.run(second);
            assert!(e.transports[&tid].fec_alloc_due.is_empty());
        } else {
            e.on_downtracks_bound(tid, &[di], second);
        }
    };
    notify(&mut e, added, 42);
    let d = e.downs.get(active).unwrap();
    assert_eq!(d.last_grant.temporal, 0);
    assert_eq!(d.last_requested_bps, 200_000);
    notify(&mut e, active, 44);
    let d = e.downs.get(active).unwrap();
    assert_eq!(d.last_grant.temporal, 1);
    assert_eq!(d.last_requested_bps, 800_000);
}

#[test]
fn cooperative_bind_waits_for_media_before_charging_a_declared_rate() {
    let now = Instant::now();
    let (mut e, tid, active, mut peer, _) = peer_stats_connected_fixture(now);
    let first = now + Duration::from_secs(1);
    let up = e.ups.get_mut(e.downs.get(active).unwrap().up).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..4 {
        up.record_bitrate_bytes(0, temporal, 25_000, now);
    }
    up.advance_bitrate_reports(first);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_transport(tid, first);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 2);

    let added = add_managed_track_with_source(
        &mut e, &mut peer, tid, first, "TR_cold".into(), 200_000,
        |up| up.configure_bitrate_reports(Default::default()),
    );
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 2);
    let cold = e.downs.get(added).unwrap();
    assert!(!cold.last_grant.valid());
    assert!(!cold.bw_paused);
    assert_eq!(cold.last_requested_bps, 0);
    assert!(cold.target < 0);
    let ui = cold.up;
    // A transport-wide allocation between bind and the first sample must
    // not start charging the announced rate or signal a bandwidth pause.
    let retry = first + Duration::from_millis(100);
    e.allocate_transport(tid, retry);
    let waiting = e.downs.get(added).unwrap();
    assert!(waiting.awaiting_initial_rate);
    assert!(!waiting.bw_paused);
    assert!(!waiting.allocation_deficient);
    assert!(!waiting.last_grant.valid());
    assert_eq!(waiting.last_requested_bps, 0);
    assert!(waiting.target < 0);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 2);
    let up = e.ups.get_mut(ui).unwrap();
    up.record_bitrate_bytes(0, 0, 25_000, first);
    let second = first + Duration::from_secs(1);
    let active_up = e.ups.get_mut(e.downs.get(active).unwrap().up).unwrap();
    for temporal in 0..4 {
        active_up.record_bitrate_bytes(0, temporal, 25_000, first);
    }
    e.bitrate_report_timers(second);
    assert!(!e.downs.get(added).unwrap().awaiting_initial_rate);
    assert_eq!(e.downs.get(added).unwrap().last_requested_bps, 200_000);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 0);
}

#[test]
fn cooperative_bind_uses_weighted_offer_on_connected_transport() {
    check_cooperative_bind(false);
}

#[test]
fn cooperative_bind_when_estimator_is_congested_but_no_track_is_deficient() {
    check_cooperative_bind(true);
}

fn check_cooperative_bind(congested: bool) {
    let now = Instant::now();
    let (mut e, tid, active, mut peer, _) = peer_stats_connected_fixture(now);
    let first = now + Duration::from_secs(1);
    let up = e.ups.get_mut(e.downs.get(active).unwrap().up).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..if congested { 3 } else { 4 } {
        up.record_bitrate_bytes(0, temporal, 25_000, now);
    }
    up.advance_bitrate_reports(first);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    if congested {
        let mut config = rtc_core::config::CongestionControl::default();
        config.stream_allocator.min_channel_capacity = 600_000;
        let estimate = &mut config.remote_bwe.channel_observer_non_probe.estimate;
        estimate.required_samples = 3;
        estimate.required_samples_min = 3;
        estimate.collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut feedback = crate::feedback::Feedback::new(&config, now);
        feedback.update_tracks(vec![Mid::new()], 1_000_000);
        for (ms, rate) in [(10, 800_000), (20, 600_000), (30, 400_000)] {
            feedback.estimate(rate, &[], &mut t.rtc, now + Duration::from_millis(ms));
        }
        assert!(feedback.is_congested());
        assert_eq!(feedback.capacity(), 600_000);
        t.remote_feedback = Some(feedback);
    }
    t.allocator_deficient = !congested;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_transport(tid, first);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 2);
    assert_eq!(e.transports[&tid].allocator_deficient, !congested);
    let added = add_managed_track_with_source(
        &mut e, &mut peer, tid, first, "TR_added".into(), 200_000,
        |up| {
            up.configure_bitrate_reports(Default::default());
            up.record_bitrate_bytes(0, 0, 25_000, now);
            up.advance_bitrate_reports(first);
        },
    );
    assert_eq!(e.downs.get(added).unwrap().last_grant.temporal, 0);
    // Both lower layers offer equal saving per step. Go takes the larger
    // contribution and does not immediately re-spend its surplus.
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 0);
    assert_eq!(e.transports[&tid].allocated_bps, 400_000);

    // Adding only audio must not redistribute the unused video budget.
    let mid = published_mid(&offer(&mut e, &mut peer, tid, first, |api| {
        api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let sid = TrackSid::from("TR_audio_added");
    e.bind_track(tid, &mid.to_string(), sid.clone(), first);
    let mut spec = e.downs.get(added).unwrap().spec.clone();
    spec.track_sid = sid.clone();
    spec.stream_id = format!("PA_test|{sid}");
    e.subscribe(spec, first);
    offer(&mut e, &mut peer, tid, first, |api| {
        api.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
    });
    let audio = e.down_by_key[&("PA_test".into(), sid)];
    assert!(e.downs.get(audio).unwrap().negotiated);
    assert_eq!(e.downs.get(active).unwrap().last_grant.temporal, 0);
    assert_eq!(e.downs.get(added).unwrap().last_grant.temporal, 0);

    // A newly measured 15 fps ceiling permits T1, but the current T0
    // remains viable. Refreshing layer metadata is not a bandwidth boost.
    measured_fps_limit(&mut e, active);
    let ui = e.downs.get(active).unwrap().up;
    let changes = MediaEngine::observe_video_sizes(
        e.ups.get_mut(ui).unwrap(),
        &mut e.downs,
        &mut e.events,
        0,
        false,
        &[(640, 360)],
        false,
        first,
    );
    changes.apply(&mut e, ui, first, false);
    let down = e.downs.get(active).unwrap();
    assert_eq!(down.subscriber_temporal_limit, 1);
    assert_eq!(down.last_grant.temporal, 0);
    assert_eq!(e.downs.get(added).unwrap().last_grant.temporal, 0);
}

#[test]
fn cooperative_unmute_does_not_displace_an_active_subscription() {
    check_cooperative_unmute(true);
}

#[test]
fn cooperative_mute_before_first_sample_does_not_rebuild_a_busy_peer() {
    for publisher in [false, true] {
        let now = Instant::now();
        let (mut e, tid, cold, mut peer, _) = peer_stats_connected_fixture(now);
        let active = add_managed_track(&mut e, &mut peer, tid, now, "TR_active".into(), 800_000);
        let d = e.downs.get_mut(active).unwrap();
        d.last_grant = crate::allocator::LayerGrant { spatial: 0, temporal: 2 };
        d.last_requested_bps = 600_000;
        d.allocation_deficient = true;
        // The live price has risen since the last allocation. A mute on a
        // different track may boost this one, but cannot force a downshift.
        let up = e.ups.get_mut(d.up).unwrap();
        up.configure_bitrate_reports(Default::default());
        for temporal in 0..4 {
            up.record_bitrate_bytes(0, temporal, 37_500, now);
        }
        let at = now + Duration::from_secs(1);
        up.advance_bitrate_reports(at);
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 600_000;
        let d = e.downs.get_mut(cold).unwrap();
        assert!(d.last_grant.valid());
        let sid = d.spec.track_sid.clone();
        if publisher {
            e.set_publisher_muted(&sid, true, at);
        } else {
            d.settings.disabled = true;
            e.on_settings_applied(cold, at);
        }
        assert!(!e.downs.get(cold).unwrap().last_grant.valid());
        let active = e.downs.get(active).unwrap();
        assert_eq!(active.last_grant.temporal, 2, "publisher={publisher}");
        assert_eq!(active.last_requested_bps, 600_000);
        assert_eq!(e.transports[&tid].allocated_bps, 900_000);
    }
}

#[test]
fn cooperative_unmute_before_the_first_sample_preserves_peer_grants() {
    check_cooperative_unmute(false);
}

fn check_cooperative_unmute(sampled: bool) {
    for publisher in [false, true] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_active".into(), 800_000);
        let sid = e.downs.get(a).unwrap().spec.track_sid.clone();
        let mute = |e: &mut MediaEngine, muted, at| {
            if publisher {
                e.set_publisher_muted(&sid, muted, at);
            } else {
                e.downs.get_mut(a).unwrap().settings.disabled = muted;
                e.on_settings_applied(a, at);
            }
        };
        mute(&mut e, true, now);
        let first = now + Duration::from_secs(1);
        for di in [a, b] {
            let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
            up.configure_bitrate_reports(Default::default());
            if di == a {
                if !sampled {
                    continue;
                }
                up.record_bitrate_bytes(0, 0, 62_500, now);
            } else {
                for temporal in 0..4 {
                    up.record_bitrate_bytes(0, temporal, 25_000, now);
                }
            }
            up.advance_bitrate_reports(first);
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 600_000;
        e.allocate_transport(tid, first);
        assert!(e.transports[&tid].allocator_deficient);
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, 2);
        e.events.clear();
        mute(&mut e, false, first);
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, 2, "publisher={publisher}");
        // StreamTracker.SetPaused(false) clears publisher measurements.
        // Subscriber mute alone leaves a completed window available.
        if !sampled || publisher {
            let cold = e.downs.get(a).unwrap();
            assert_eq!(cold.last_requested_bps, 0);
            assert!(!cold.last_grant.valid());
            assert!(!cold.bw_paused);
            assert!(cold.awaiting_initial_rate);
            assert!(!e.events.iter().any(|event| matches!(event,
                MediaEvent::StreamState { track_sid, state: rtc_core::model::StreamState::Paused, .. }
                    if track_sid == &sid
            )));
            let up = e.ups.get_mut(cold.up).unwrap();
            up.record_bitrate_bytes(0, 0, 62_500, first);
            let active = e.ups.get_mut(e.downs.get(b).unwrap().up).unwrap();
            for temporal in 0..4 {
                active.record_bitrate_bytes(0, temporal, 25_000, first);
            }
            e.bitrate_report_timers(first + Duration::from_secs(1));
            assert!(!e.downs.get(a).unwrap().awaiting_initial_rate);
            assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, 2);
        }
        assert!(e.events.iter().any(|event| matches!(
            event,
            MediaEvent::StreamState {
                track_sid, state: rtc_core::model::StreamState::Paused, ..
            } if track_sid == &sid
        )));
        assert!(e.downs.get(a).unwrap().bw_paused);
    }
}

#[test]
fn simulated_resume_retires_sender_without_decoder_flush() {
    use str0m::media::{Frequency, MediaTime};
    let now = Instant::now();
    let (mut engine, tid, first, mut peer, _) = peer_stats_connected_fixture(now);
    let live = add_managed_track(&mut engine, &mut peer, tid, now, "TR_live".into(), 400_000);
    let down = engine.downs.get_mut(first).unwrap();
    down.out_time(MediaTime::new(90_000, Frequency::NINETY_KHZ), now);
    down.media_sent(96.into(), 96.into());
    let track_sid = down.spec.track_sid.clone();
    engine.handle_command(
        rtc_core::media_api::MediaCommand::UnpublishTrackForResume { track_sid: track_sid.clone() },
        now,
    );
    assert!(engine.downs.get(first).is_none());
    assert!(engine.downs.get(live).unwrap().last_grant.valid());
    assert!(engine.events.iter().any(|event| matches!(
        event, MediaEvent::SubscriptionRemoved { track_sid: removed, .. } if removed == &track_sid
    )));
}

#[test]
fn flush_after_unpublish_does_not_block_a_surviving_video_grant() {
    use str0m::media::{Frequency, MediaTime};
    let now = Instant::now();
    let (mut engine, tid, first, mut peer, _) = peer_stats_connected_fixture(now);
    let live = add_managed_track(&mut engine, &mut peer, tid, now, "TR_live".into(), 400_000);
    let down = engine.downs.get_mut(first).unwrap();
    down.out_time(MediaTime::new(90_000, Frequency::NINETY_KHZ), now);
    down.media_sent(96.into(), 96.into());
    let sid = down.spec.track_sid.clone();
    engine.unpublish(&sid, now);
    let closing = engine.downs.get(first).unwrap();
    assert!(closing.close_deadline.is_some());
    assert!(engine.downs.get(live).unwrap().last_grant.valid());

    let t = engine.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.bw_override_bps = 1;
    engine.allocate_transport(tid, now);
    assert!(engine.downs.get(live).unwrap().bw_paused);
    assert_eq!(engine.transports[&tid].paused_video_tracks, 1);
    engine.transports.get_mut(&tid).unwrap().bw_override_bps = 800_000;
    engine.allocate_transport(tid, now);
    assert!(engine.downs.get(live).unwrap().last_grant.valid());
    assert!(engine.downs.get(first).unwrap().close_deadline.is_some());
}

#[test]
fn cooperative_resume_and_downgrade_follow_the_same_order_as_separate_events() {
    for lower_first in [false, true] {
        for batch in [false, true] {
            let now = Instant::now();
            let (mut e, tid, waiting, mut peer, _) = peer_stats_connected_fixture(now);
            let donor = add_managed_track(&mut e, &mut peer, tid, now, "TR_lower".into(), 600_000);
            let at = now + Duration::from_secs(1);
            for (di, base, enhancement) in [(waiting, 300_000, 400_000), (donor, 100_000, 500_000)] {
                let d = e.downs.get_mut(di).unwrap();
                let up = e.ups.get_mut(d.up).unwrap();
                up.configure_bitrate_reports(Default::default());
                up.record_bitrate_bytes(0, 0, base / 8, now);
                up.record_bitrate_bytes(0, 1, enhancement / 8, now);
                up.advance_bitrate_reports(at);
                if di == donor {
                    d.last_grant = crate::allocator::LayerGrant { spatial: 0, temporal: 1 };
                    d.last_requested_bps = 600_000;
                    d.subscriber_temporal_limit = 0;
                } else {
                    d.last_grant = crate::allocator::LayerGrant::PAUSED;
                    d.last_requested_bps = 0;
                    d.allocation_deficient = true;
                }
            }
            let t = e.transports.get_mut(&tid).unwrap();
            t.spec.allow_pause = true;
            t.allocator_deficient = true;
            t.committed_channel_capacity_bps = 800_000;
            let order = if lower_first { [donor, waiting] } else { [waiting, donor] };
            for group in order.chunks(if batch { 2 } else { 1 }) {
                e.allocate_changed_tracks(tid, group, at, false);
            }
            // A resume with only 200 kbps spare borrows for the base layer.
            // Lowering first instead opens 700 kbps for a catch-up.
            assert_eq!(e.downs.get(donor).unwrap().last_requested_bps, 100_000);
            assert_eq!(
                e.downs.get(waiting).unwrap().last_requested_bps,
                if lower_first { 700_000 } else { 300_000 },
                "lower_first={lower_first}, batch={batch}"
            );
        }
    }
}

#[test]
fn mixed_codec_allocation_orders_by_subscription_before_clamping_h264() {
    let now = Instant::now();
    let (mut e, tid, vp8, mut peer, _) = peer_stats_connected_fixture(now);
    let h264 = add_managed_track(&mut e, &mut peer, tid, now, "TR_h264".into(), 400_000);
    let at = now + Duration::from_secs(1);
    for di in [vp8, h264] {
        let d = e.downs.get_mut(di).unwrap();
        d.max_spatial = 0;
        d.subscriber_temporal_limit = if di == vp8 { 1 } else { 3 };
        let up = e.ups.get_mut(d.up).unwrap();
        up.mime = if di == vp8 { "video/VP8" } else { "video/H264" }.into();
        up.configure_bitrate_reports(Default::default());
        up.record_bitrate_bytes(0, 0, 50_000, now);
        up.advance_bitrate_reports(at);
    }
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    e.allocate_transport(tid, at);
    // Only one 400 kbps base layer fits. The H264 subscriber requested T3,
    // even though the actual forwarder target must stay at T0.
    assert_eq!(e.downs.get(h264).unwrap().last_grant.temporal, 0);
    assert!(e.downs.get(vp8).unwrap().bw_paused);
}

#[test]
fn cooperative_resume_respects_notification_order_across_slab_slots() {
    for batch in [false, true] {
        let now = Instant::now();
        let (mut e, tid, older, mut peer, _) = peer_stats_connected_fixture(now);
        let newer = add_managed_track(&mut e, &mut peer, tid, now, "TR_newer".into(), 400_000);
        let at = now + Duration::from_secs(1);
        for di in [older, newer] {
            let d = e.downs.get_mut(di).unwrap();
            d.last_grant = crate::allocator::LayerGrant::PAUSED;
            d.last_requested_bps = 0;
            d.allocation_deficient = true;
            let up = e.ups.get_mut(d.up).unwrap();
            up.configure_bitrate_reports(Default::default());
            up.record_bitrate_bytes(0, 0, 50_000, now);
            up.advance_bitrate_reports(at);
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 600_000;
        // Only one base layer fits. The later subscription signaled first.
        if batch {
            e.allocate_changed_tracks(tid, &[newer, older], at, false);
        } else {
            e.allocate_changed_tracks(tid, &[newer], at, false);
            e.allocate_changed_tracks(tid, &[older], at, false);
        }
        assert_eq!(e.downs.get(newer).unwrap().last_requested_bps, 400_000, "batch={batch}");
        assert!(!e.downs.get(older).unwrap().last_grant.valid());
    }
}

#[test]
fn cooperative_donor_keeps_locked_rid_while_subscribed_layers_are_dry() {
    check_dry_donor(false, false);
}

#[test]
fn cooperative_batch_prices_released_donor_before_second_resume() {
    check_dry_donor(true, false);
    check_dry_donor(true, true);
}

fn check_dry_donor(second: bool, batch: bool) {
    let now = Instant::now();
    let (mut e, tid, waiting, mut peer, _) = peer_stats_connected_fixture(now);
    let donor = add_managed_track(&mut e, &mut peer, tid, now, "TR_switching".into(), 600_000);
    let other = second.then(|| {
        add_managed_track(&mut e, &mut peer, tid, now, "TR_second".into(), 500_000)
    });
    let at = now + Duration::from_secs(1);
    for di in [waiting, donor].into_iter().chain(other) {
        let d = e.downs.get_mut(di).unwrap();
        let up = e.ups.get_mut(d.up).unwrap();
        up.configure_bitrate_reports(Default::default());
        up.max_seen_temporal = Some(0);
        if di == donor {
            let mut high = up.layers[0].clone();
            high.spatial_layer = 1;
            high.ssrc = 2;
            up.layers[0].quality = rtc_core::model::VideoQuality::Low;
            up.layers.push(high);
            // A downgrade to S0 is pending. Only S1 is still sending.
            d.max_spatial = 0;
            d.current = 1;
            d.target = 0;
            d.last_grant = crate::allocator::LayerGrant { spatial: 0, temporal: 0 };
            d.last_requested_bps = 600_000;
            up.stats[1].last_seen = Some(at);
            up.record_bitrate_bytes(1, 0, 50_000, now);
        } else {
            d.last_grant = crate::allocator::LayerGrant::PAUSED;
            d.last_requested_bps = 0;
            d.allocation_deficient = true;
            let bytes = if Some(di) == other { 62_500 } else if second { 12_500 } else { 37_500 };
            up.record_bitrate_bytes(0, 0, bytes, now);
        }
        up.advance_bitrate_reports(at);
    }
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 600_000;
    let changes: Vec<_> = std::iter::once(waiting).chain(other).collect();
    if batch {
        e.allocate_changed_tracks(tid, &changes, at, false);
    } else {
        for di in changes {
            e.allocate_changed_tracks(tid, &[di], at, false);
        }
    }
    assert_eq!(e.downs.get(waiting).unwrap().last_requested_bps, if second { 100_000 } else { 300_000 });
    if let Some(di) = other {
        // The 400 kbps locked stream cannot fund a 500 kbps second resume.
        assert!(!e.downs.get(di).unwrap().last_grant.valid(), "batch={batch}");
    }
    let d = e.downs.get(donor).unwrap();
    assert_eq!(d.last_grant.spatial, 1);
    assert_eq!(d.target, 1);
    assert_eq!(d.last_requested_bps, 400_000);
    assert!(!d.bw_paused);

    // The first measured S0 can now replace the temporary S1 grant.
    let up = e.ups.get_mut(d.up).unwrap();
    up.record_bitrate_bytes(0, 0, 25_000, at);
    up.record_bitrate_bytes(1, 0, 50_000, at);
    let next = at + Duration::from_secs(1);
    up.stats[0].last_seen = Some(next);
    up.stats[1].last_seen = Some(next);
    up.advance_bitrate_reports(next);
    e.allocate_changed_tracks(tid, &[donor], next, false);
    let d = e.downs.get(donor).unwrap();
    assert_eq!(d.last_grant.spatial, 0);
    assert_eq!(d.last_requested_bps, 200_000);
    assert!(!d.bw_paused);
}

#[test]
fn cooperative_resume_commits_peer_offers_only_when_sufficient() {
    for (requested, expected) in [(500_000, (-1, 2)), (300_000, (0, 0))] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_donor".into(), 600_000);
        let first = now + Duration::from_secs(1);
        for di in [a, b] {
            let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
            up.configure_bitrate_reports(Default::default());
            if di == a {
                up.record_bitrate_bytes(0, 0, 112_500, now);
                up.record_bitrate_bytes(0, 1, 25_000, now);
            } else {
                for temporal in 0..3 {
                    up.record_bitrate_bytes(0, temporal, 25_000, now);
                }
            }
            up.advance_bitrate_reports(first);
            if di == a {
                up.record_bitrate_bytes(0, 0, requested / 8, first);
            } else {
                for temporal in 0..3 {
                    up.record_bitrate_bytes(0, temporal, 25_000, first);
                }
            }
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 600_000;
        e.allocate_transport(tid, first);
        let grants = |e: &MediaEngine| {
            (e.downs.get(a).unwrap().last_grant.temporal,
             e.downs.get(b).unwrap().last_grant.temporal)
        };
        assert_eq!(grants(&e), (-1, 2));
        e.bitrate_report_timers(first + Duration::from_secs(1));
        assert_eq!(grants(&e), expected);
    }
}

#[test]
fn cooperative_downgrades_boost_waiting_tracks_after_each_release() {
    for batch in [false, true] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_b".into(), 400_000);
        let large = add_managed_track(&mut e, &mut peer, tid, now, "TR_large".into(), 700_000);
        let small = add_managed_track(&mut e, &mut peer, tid, now, "TR_small".into(), 200_000);
        let at = now + Duration::from_secs(1);
        for (di, base, enhancement) in [
            (a, 100_000, 300_000),
            (b, 100_000, 300_000),
            (large, 500_000, 200_000),
            (small, 200_000, 0),
        ] {
            let d = e.downs.get_mut(di).unwrap();
            let up = e.ups.get_mut(d.up).unwrap();
            up.configure_bitrate_reports(Default::default());
            up.record_bitrate_bytes(0, 0, base / 8, now);
            if enhancement > 0 {
                up.record_bitrate_bytes(0, 1, enhancement / 8, now);
            }
            up.advance_bitrate_reports(at);
            d.allocation_deficient = di == large || di == small;
            if d.allocation_deficient {
                d.last_grant = crate::allocator::LayerGrant::PAUSED;
                d.last_requested_bps = 0;
            } else {
                d.last_grant = crate::allocator::LayerGrant { spatial: 0, temporal: 1 };
                d.last_requested_bps = 400_000;
                d.subscriber_temporal_limit = 0;
            }
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 800_000;
        for group in [a, b].chunks(if batch { 2 } else { 1 }) {
            e.allocate_changed_tracks(tid, group, at, false);
        }
        // The first 300 kbps release can only fit the smaller video.
        // The next release leaves 400 kbps, still short of the larger base.
        let price = |di| e.downs.get(di).unwrap().last_requested_bps;
        assert_eq!([price(a), price(b)], [100_000, 100_000]);
        assert_eq!([price(large), price(small)], [0, 200_000], "batch={batch}");
    }
}

#[test]
fn cooperative_downgrade_only_spends_real_headroom_on_other_tracks() {
    for (new_base, peer_temporal) in [(500_000, 1), (200_000, 2)] {
        let now = Instant::now();
        let (mut e, tid, a, mut peer, _) = peer_stats_connected_fixture(now);
        let b = add_managed_track(&mut e, &mut peer, tid, now, "TR_other".into(), 600_000);
        let first = now + Duration::from_secs(1);
        for (di, count) in [(a, 2), (b, 3)] {
            let up = e.ups.get_mut(e.downs.get(di).unwrap().up).unwrap();
            up.configure_bitrate_reports(Default::default());
            for temporal in 0..count {
                up.record_bitrate_bytes(0, temporal, 25_000, now);
            }
            up.advance_bitrate_reports(first);
            for temporal in 0..if di == a { 1 } else { count } {
                let bytes = if di == a { new_base / 8 } else { 25_000 };
                up.record_bitrate_bytes(0, temporal, bytes, first);
            }
        }
        let t = e.transports.get_mut(&tid).unwrap();
        t.spec.allow_pause = true;
        t.allocator_deficient = true;
        t.committed_channel_capacity_bps = 800_000;
        e.allocate_transport(tid, first);
        for di in [a, b] {
            assert_eq!(e.downs.get(di).unwrap().last_grant.temporal, 1);
        }
        e.bitrate_report_timers(first + Duration::from_secs(1));
        assert_eq!(e.downs.get(a).unwrap().last_grant.temporal, 0);
        assert_eq!(e.downs.get(b).unwrap().last_grant.temporal, peer_temporal);
    }
}

#[test]
fn allocation_refresh_masks_stopped_tracker_until_same_epoch_resume() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 62_500, now);
    let at = now + Duration::from_secs(1);
    up.observe_layer_count(0, 1, now + Duration::from_millis(700));
    assert!(up.layer_available(0, at));
    let t = e.transports.get_mut(&tid).unwrap();
    t.bw_override_bps = 700_000;
    e.bitrate_report_timers(at);
    assert_eq!(e.transports[&tid].allocated_bps, 500_000);

    let check = at + Duration::from_millis(200);
    assert_eq!(e.ups.get(ui).unwrap().next_layer_change(), Some(check));
    e.bitrate_report_timers(check);
    let up = e.ups.get(ui).unwrap();
    // Two packet cycles elapsed, but the second bitrate report is not due.
    let stop = at + Duration::from_millis(700);
    assert_eq!(up.next_layer_change(), Some(stop));
    assert!(!up.layer_available(0, stop));
    e.bitrate_report_timers(stop);
    assert_eq!(e.transports[&tid].allocated_bps, 0);

    assert_eq!(e.ups.get(ui).unwrap().next_layer_change(), None);
    e.ups.get_mut(ui).unwrap().reset_stream_trackers();
    let resume = stop + Duration::from_millis(10);
    e.ups.get_mut(ui).unwrap().observe_layer_count(0, 2, resume);
    assert_eq!(e.ups.get(ui).unwrap().next_layer_change(), Some(resume));
    e.bitrate_report_timers(resume);
    assert_eq!(e.transports[&tid].allocated_bps, 500_000);
}

#[test]
fn allocation_refresh_rebuilds_paused_grant_when_capacity_returns() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..=1 {
        up.record_bitrate_bytes(0, temporal, 62_500, now);
    }
    let first = now + Duration::from_secs(1);
    up.advance_bitrate_reports(first);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 10_000;
    e.allocate_transport(tid, first);
    assert!(!e.downs.get(di).unwrap().last_grant.valid());
    e.transports.get_mut(&tid).unwrap().committed_channel_capacity_bps = 700_000;
    e.ups.get_mut(ui).unwrap().record_bitrate_bytes(0, 0, 62_500, first);
    e.bitrate_report_timers(first + Duration::from_secs(1));
    let down = e.downs.get(di).unwrap();
    assert_eq!((down.last_grant.spatial, down.last_grant.temporal), (0, 0));
    assert!(!down.bw_paused);
}

#[test]
fn allocation_refresh_keeps_temporal_deficit_when_top_sample_disappears() {
    check_temporal_deficit(false);
}

#[test]
fn track_resume_uses_committed_headroom_between_bandwidth_overrides() {
    let now = Instant::now();
    let (mut engine, tid, di, _peer, _) = peer_stats_connected_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 50_000, now);
    let at = now + Duration::from_secs(1);
    engine.bitrate_report_timers(at);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.committed_channel_capacity_bps = 600_000;
    let constrain = || rtc_core::media_api::MediaCommand::SetBandwidthOverride {
        participant: ParticipantSid::from("PA_test"),
        bps: 300_000,
    };
    engine.handle_command(constrain(), at);
    assert!(engine.downs.get(di).unwrap().bw_paused);
    engine.allocate_changed_tracks(tid, &[di], at, false);
    assert_eq!(engine.downs.get(di).unwrap().last_requested_bps, 400_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    assert_eq!(engine.transports[&tid].bw_override_bps, 300_000);
    // A stable subscription change still takes AllocateOptimal.
    engine.allocate_changed_tracks(tid, &[di], at, false);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    engine.handle_command(constrain(), at);
    assert!(engine.downs.get(di).unwrap().bw_paused);
}

#[test]
fn periodic_repricing_does_not_reapply_a_bandwidth_override() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    e.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 25_000, now);
    let first = now + Duration::from_secs(1);
    e.bitrate_report_timers(first);
    let set_capacity = || rtc_core::media_api::MediaCommand::SetBandwidthOverride {
        participant: ParticipantSid::from("PA_test"),
        bps: 300_000,
    };
    e.handle_command(set_capacity(), first);
    assert_eq!(e.transports[&tid].bw_override_bps, 300_000);
    let grant = e.downs.get(di).unwrap().last_grant;
    assert!(grant.valid());

    // Same active layer, new rate. No allocation event until the next command.
    e.ups.get_mut(ui).unwrap().record_bitrate_bytes(0, 0, 50_000, first);
    let second = first + Duration::from_secs(1);
    e.bitrate_report_timers(second);
    e.periodic_tick(second);
    assert_eq!(e.downs.get(di).unwrap().last_grant, grant);
    assert_eq!(e.transports[&tid].allocated_bps, 400_000);
    e.handle_command(set_capacity(), second);
    assert!(e.downs.get(di).unwrap().bw_paused);
}

#[test]
fn stable_statistics_reprice_without_replacing_the_committed_request() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    e.ups.get_mut(ui).unwrap().configure_bitrate_reports(Default::default());
    for (second, bytes) in [(0, 25_000), (1, 50_000)] {
        let start = now + Duration::from_secs(second);
        let end = start + Duration::from_secs(1);
        e.ups.get_mut(ui).unwrap().record_bitrate_bytes(0, 0, bytes, start);
        e.bitrate_report_timers(end);
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 200_000);
        e.periodic_tick(end);
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 200_000);
        assert_eq!(e.transports[&tid].allocated_bps, bytes as u64 * 8);
    }
}

#[test]
fn simulcast_first_grant_follows_published_rids_before_bitrate_feedback() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = e.downs.get_mut(di).unwrap();
    d.max_spatial = 2;
    let ui = d.up;
    let up = e.ups.get_mut(ui).unwrap();
    let template = up.layers[0].clone();
    up.layers = ["q", "h", "f"].into_iter().enumerate().map(|(i, rid)| {
        let mut layer = template.clone();
        layer.spatial_layer = i as i32;
        layer.rid = rid.into();
        layer.bitrate = [160_000, 450_000, 1_800_000][i];
        layer
    }).collect();
    up.configure_bitrate_reports(Default::default());
    for (spatial, rid) in [(1, "h"), (2, "f")] {
        e.ups.get_mut(ui).unwrap().on_frame(spatial, Some(str0m::media::Rid::from(rid)), 0, 50_000, now);
        e.allocate_changed_tracks(tid, &[di], now, false);
        let d = e.downs.get(di).unwrap();
        assert_eq!(d.last_grant.spatial, spatial);
        assert_eq!(d.last_requested_bps, 0);
        let t = e.transports.get_mut(&tid).unwrap();
        assert_eq!(crate::forward::feedback_video_usage(t, &e.downs, &e.ups, now), 0);
    }
    let at = now + Duration::from_secs(1);
    e.bitrate_report_timers(at);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant.spatial, 2);
    assert_eq!(d.last_requested_bps, 400_000);

    // After locking high, only the low RID remains active. The transport
    // is still unconstrained, so the bandwidth ceiling does not change.
    let d = e.downs.get_mut(di).unwrap();
    d.current = 2;
    d.target = 2;
    d.next_pli_at = None;
    let later = at + Duration::from_secs(10);
    let up = e.ups.get_mut(ui).unwrap();
    up.on_frame(0, Some(str0m::media::Rid::from("q")), 0, 20_000, later);
    assert_eq!(up.available(later), [true, false, false]);
    e.allocate_changed_tracks(tid, &[di], later, false);
    let d = e.downs.get(di).unwrap();
    assert_eq!(d.last_grant.spatial, 0);
    assert_eq!(d.target, 0);
    assert!(d.layer_lock_deadline().is_some());
}

#[test]
fn bitrate_feedback_reprices_the_live_target_between_allocations() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let d = e.downs.get_mut(di).unwrap();
    d.last_grant = crate::allocator::LayerGrant { spatial: 0, temporal: 1 };
    d.last_requested_bps = 900_000;
    let ui = d.up;
    e.ups.get_mut(ui).unwrap().configure_bitrate_reports(Default::default());
    for (second, extra, expected) in [(0, 25_000, 700_000), (1, 0, 900_000)] {
        let start = now + Duration::from_secs(second);
        let up = e.ups.get_mut(ui).unwrap();
        up.record_bitrate_bytes(0, 0, 62_500, start);
        if extra > 0 {
            up.record_bitrate_bytes(0, 1, extra, start);
        }
        let end = start + Duration::from_secs(1);
        up.advance_bitrate_reports(end);
        let t = e.transports.get_mut(&tid).unwrap();
        assert_eq!(crate::forward::feedback_video_usage(t, &e.downs, &e.ups, end), expected);
        assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 900_000);
    }
}

#[test]
fn failed_video_codec_releases_feedback_usage_and_allocator_budget() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    e.allocate_transport(tid, now);
    let d = e.downs.get_mut(di).unwrap();
    assert!(d.negotiated);
    d.last_requested_bps = 900_000;
    // A payload mismatch can fail a bound subscription before teardown.
    d.codec_failed = true;
    let t = e.transports.get_mut(&tid).unwrap();
    assert_eq!(crate::forward::feedback_video_usage(t, &e.downs, &e.ups, now), 0);
    e.allocate_transport(tid, now);
    let t = &e.transports[&tid];
    assert_eq!(t.allocated_bps, 0);
    assert_eq!(t.paused_video_tracks, 0);
    assert!(!t.allocator_deficient);
}

#[test]
fn allocation_refresh_keeps_measured_target_on_bitrate_availability_change() {
    check_temporal_deficit(true);
}

fn check_temporal_deficit(notify: bool) {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let ui = e.downs.get(di).unwrap().up;
    let up = e.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    for temporal in 0..=2 {
        up.record_bitrate_bytes(0, temporal, 62_500, now);
    }
    let first = now + Duration::from_secs(1);
    up.advance_bitrate_reports(first);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 1_200_000;
    e.allocate_transport(tid, first);
    assert_eq!(e.downs.get(di).unwrap().last_grant.temporal, 1);
    assert!(e.transports[&tid].allocator_deficient);
    let up = e.ups.get_mut(ui).unwrap();
    for temporal in 0..=1 {
        up.record_bitrate_bytes(0, temporal, 62_500, first);
    }
    let second = first + Duration::from_secs(1);
    if notify {
        e.bitrate_report_timers(second);
    } else {
        up.advance_bitrate_reports(second);
        e.periodic_tick(second);
    }
    assert!(e.transports[&tid].allocator_deficient);
    assert_eq!(e.downs.get(di).unwrap().last_grant.temporal, 1);
    if notify {
        // Losing the granted cell itself must still force a new allocation.
        e.ups.get_mut(ui).unwrap().record_bitrate_bytes(0, 0, 62_500, second);
        e.bitrate_report_timers(second + Duration::from_secs(1));
        assert_eq!(e.downs.get(di).unwrap().last_grant.temporal, 0);
    } else {
        e.allocate_transport(tid, second);
    }
    assert!(!e.transports[&tid].allocator_deficient);
}

#[test]
fn allocation_refresh_keeps_committed_deficit_until_reallocation() {
    let now = Instant::now();
    let (mut e, tid, di, _, _) = peer_stats_connected_fixture(now);
    let t = e.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.allocator_deficient = true;
    t.committed_channel_capacity_bps = 100_000;
    e.allocate_transport(tid, now);
    let d = e.downs.get(di).unwrap();
    assert!(d.bw_paused && d.allocation_deficient);
    // A dry sample changes live demand without changing the committed grant.
    let up = e.ups.get_mut(d.up).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 62_500, now);
    up.advance_bitrate_reports(now + Duration::from_secs(1));
    let dry = now + Duration::from_secs(2);
    up.advance_bitrate_reports(dry);
    e.periodic_tick(dry);
    assert!(e.transports[&tid].allocator_deficient);
    assert!(e.downs.get(di).unwrap().bw_paused);
    e.allocate_transport(tid, dry);
    assert!(!e.transports[&tid].allocator_deficient);
}

#[test]
fn removing_video_updates_deficiency_and_usage_without_regranting() {
    let now = Instant::now();
    let (mut engine, tid, large, mut peer, _) = peer_stats_connected_fixture(now);
    let small = add_managed_track(
        &mut engine,
        &mut peer,
        tid,
        now,
        TrackSid::from("TR_remove_small"),
        50_000,
    );
    let t = engine.transports.get_mut(&tid).unwrap();
    t.spec.allow_pause = true;
    t.bw_override_bps = 100_000;
    engine.allocate_transport(tid, now);
    assert!(engine.downs.get(large).unwrap().bw_paused);
    assert!(engine.transports[&tid].allocator_deficient);
    assert_eq!(engine.transports[&tid].allocated_bps, 50_000);

    engine.remove_down(large, now);
    let t = &engine.transports[&tid];
    assert!(!t.allocator_deficient);
    assert_eq!(t.paused_video_tracks, 0);
    assert_eq!(t.allocated_bps, 50_000);
    engine.remove_down(small, now);
    assert_eq!(engine.transports[&tid].allocated_bps, 0);
    assert_eq!(engine.transports[&tid].bw_override_bps, 100_000);
}

#[test]
fn simulated_bandwidth_replaces_native_allocation_without_rewriting_the_estimate() {
    let start = Instant::now();
    let (mut engine, tid, di, _, _) = peer_stats_connected_fixture(start);
    let participant = ParticipantSid::from("PA_test");
    let t = engine.transports.get_mut(&tid).unwrap();
    assert!(
        t.has_bwe && t.remote_feedback.is_none(),
        "native send-side BWE"
    );
    t.spec.allow_pause = true;
    // Go's receiver-estimate path is a null controller in send-side mode, so a
    // REMB can become neither the authority nor a diagnostic estimate here. The
    // only writer of the authority in this window is the congested transition at
    // `streamallocator.go:892`, which is what the rest of this test overrides and
    // then hands back.
    t.probes.on_remb(100_000, start);
    engine.allocate_transport(tid, start);
    let cold = engine.transports[&tid].capacity();
    assert_eq!(cold, Some(0), "a receiver estimate is not the authority");
    commit_congested_capacity(&mut engine, tid, start);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(71_111),
        "the congested transition is the authority"
    );
    assert_eq!(t.allocated_bps, 0);
    assert!(engine.downs.get(di).unwrap().bw_paused);

    let scheduled_tick = engine.next_tick_at;
    let now = start + Duration::from_millis(100);
    engine.handle_command(
        rtc_core::media_api::MediaCommand::SetBandwidthOverride {
            participant: participant.clone(),
            bps: 5_000_000,
        },
        now,
    );
    assert_eq!(engine.next_tick_at, scheduled_tick);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    engine.handle_timeout(now);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(5_000_000),
        "explicit allocation capacity replaces the commit (`streamallocator.go:1267`)"
    );
    assert_eq!(
        t.committed_channel_capacity_bps, 71_111,
        "`handleSignalSetChannelCapacity` (`:846-854`) writes only the override"
    );
    assert_eq!(t.allocated_bps, 500_000);
    let resumed = engine.downs.get(di).unwrap();
    assert!(resumed.target >= 0, "restore the grant before the next RTP packet");
    assert!(resumed.next_pli_at.is_some(), "request a keyframe on resume");
    assert!(!engine.downs.get(di).unwrap().bw_paused);

    let now = now + Duration::from_millis(100);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.probes.on_remb(125_000, now);
    engine.allocate_transport(tid, now);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(5_000_000),
        "a receiver estimate cannot displace an active override"
    );
    assert_eq!(t.recovery_capacity(), Some(71_111));
    assert_eq!(
        t.committed_channel_capacity_bps, 71_111,
        "nor rewrite the committed capacity underneath it"
    );

    let now = now + Duration::from_millis(100);
    engine.handle_command(
        rtc_core::media_api::MediaCommand::SetBandwidthOverride {
            participant,
            bps: 0,
        },
        now,
    );
    engine.handle_timeout(now);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(71_111),
        "clearing the override hands the estimator's commit back, which is only \
         observable because the override never rewrote it"
    );
    // Clearing the override does not itself schedule a new allocation.
    assert_eq!(t.allocated_bps, 500_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);

    let now = now + Duration::from_secs(1);
    commit_congested_capacity(&mut engine, tid, now);
    let t = &engine.transports[&tid];
    assert_eq!(t.allocated_bps, 0);
    assert!(engine.downs.get(di).unwrap().bw_paused);
}

#[test]
fn a_passed_status_without_a_native_proof_never_becomes_the_capacity_authority() {
    use str0m::bwe::{Bitrate, BweValidationObservation, BweValidationStatus};
    let start = Instant::now();
    let (mut engine, tid, _) = peer_stats_allocation_fixture(start);
    // The receipt under test claims a passed status while a request is still
    // open, so the fixture arms the request without letting it prove: the
    // request-only arm is what keeps an active validation for this leg.
    let requested = peer_stats_requested_only(&mut engine, tid, start, 1_000_000);
    let before = engine.transports[&tid].probes.counters;

    // A receiver-side description of the same train claims it held 2 Mbps. It
    // carries no native proof, so it cannot be the throughput measurement the
    // commit reads (`probe_controller.rs:393-450`).
    let now = requested + Duration::from_millis(1_100);
    let mut snapshot = peer_stats_observation(now, 2_000_000);
    snapshot.last_validation = Some(BweValidationObservation {
        id: 77,
        at: now,
        requested_at: requested,
        started_at: Some(requested),
        target_bitrate: Bitrate::bps(1_000_000),
        pacing_bitrate: Bitrate::bps(1_100_000),
        selected_proof: None,
        status: BweValidationStatus::Passed,
        send_span: Duration::from_millis(100),
        recv_span: Duration::from_millis(100),
        send_bytes: 25_000,
        recv_bytes: 25_000,
        received_packets: 2_000,
        lost_packets: 0,
        measured_bitrate: None,
        request_totals: Default::default(),
        measurement_started_at: Some(now - Duration::from_millis(100)),
        measurement_segments: 3,
        cancelled_local_credit: Duration::ZERO,
        last_credit_discard_at: None,
    });
    engine.on_peer_stats(tid, peer_stats_event(now, 0.0), Some(snapshot), now);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(0),
        "a claim without an id-scoped native proof writes no channel capacity, so the \
         transport stays at the cold commit (`transport.rs:463-495`)"
    );
    assert_eq!(
        t.probes.capacity(None),
        Some(0),
        "and it does not become the controller's budget either: the mirrored \
         authority is the estimator's commit, which this rejected receipt never touched"
    );
    assert_eq!(
        t.probes.counters.successes, before.successes,
        "the pass status alone is not a completed attempt"
    );
    assert_eq!(t.probes.counters.failures, before.failures + 1);

    assert_eq!(
        t.probes.counters.failures,
        before.failures + 1,
        "the attempt is retired as a failure, which is what re-opens admission for the \
         proof-gated request instead"
    );
}

#[test]
fn peer_stats_native_pass_applies_resume_before_the_next_periodic_tick() {
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    // Production ships `AllowPause: false` (`pkg/config/config.go:591-596`), so
    // raise the toggle the way `SetAllowPause` does (`streamallocator.go:375`,
    // `handleSignalSetAllowPause` at `:842`) before anything can be withheld.
    // The cold transport cannot supply that withheld state on its own: it is
    // Stable with a clear estimator, so the free pass at `:935-943` allocates
    // this track optimally even though Go's `committedChannelCapacity` is still
    // the uninitialized 0 (`:234`, min capacity 0 at `:203`). The pause comes
    // from the real congested commit (`:892`, which reallocates inside the same
    // handler at `:894`), so the release below is a change of allocation state
    // rather than the first allocation of the run.
    engine.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
    engine.allocate_transport(tid, start);
    assert_eq!(engine.transports[&tid].capacity(), Some(0));
    assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    commit_congested_capacity(&mut engine, tid, start);
    assert_eq!(
        engine.transports[&tid].allocated_bps, 0,
        "the 71_111 bps commit does not fit this 500 kbps track"
    );
    assert!(engine.downs.get(di).unwrap().bw_paused);
    let requested = peer_stats_start_request(&mut engine, tid, start);
    let now = requested + Duration::from_millis(1100);
    let mut snapshot = peer_stats_observation(now, 1_000_000);
    snapshot.last_validation = Some(whole_request_proof(now, requested, 1_000_000));
    engine.on_peer_stats(tid, peer_stats_event(now, 0.0), Some(snapshot), now);
    assert_eq!(
        engine.transports[&tid].probes.capacity(None),
        Some(1_000_000),
        "the vendor proof commit is what releases the paused allocation"
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(1_000_000),
        "and it is the same number the allocation authority returns: a finalized \
         probe cluster raises `committedChannelCapacity` \
         (`streamallocator.go:758-761`) and `getAvailableChannelCapacity` (`:1257-1277`) \
         reads that field, so the controller and the transport cannot report two \
         capacities"
    );
    assert_eq!(engine.transports[&tid].probes.counters.successes, 1);
    assert_eq!(
        engine.transports[&tid].allocated_bps, 500_000,
        "same callback must apply proven budget"
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    assert_eq!(
        engine.downs.get(di).unwrap().current,
        crate::layers::INVALID_SPATIAL,
        "resume still needs original keyframe acquisition, not an invented decoded layer"
    );

    // The other half of the parity claim: in the pinned server a *measured*
    // capacity reaches the allocator through the probe observer, and only
    // upward (`streamallocator.go:758-761`), after which the same ping boosts
    // deficient tracks (`:763`). Drive that real chain — allocator ping, prober
    // bucket clock, cluster switch, padding back through the send-side boundary
    // — until a cluster finalizes non-congesting.
    let mut finalized_capacity = None;
    for step in 0..600u32 {
        let at = now + Duration::from_millis(u64::from(step) * 10);
        engine.handle_timeout(at);
        let t = &engine.transports[&tid];
        if t.committed_channel_capacity_bps > 0 {
            finalized_capacity = Some(t.committed_channel_capacity_bps);
            break;
        }
    }
    let committed = finalized_capacity.expect(
        "a deficient transport must run a probe cluster to completion through \
         handleSignalPeriodicPing; streamallocator.go:748-764 commits its capacity",
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(u64::try_from(committed).expect("a finalized capacity commit is positive")),
        "`getAvailableChannelCapacity` (`streamallocator.go:1257-1277`) returns the commit"
    );
}

#[test]
fn a_lower_probe_measurement_cannot_replace_the_committed_channel_capacity() {
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    engine.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
    engine.allocate_transport(tid, start);
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(0),
        "the authority starts at Go's uninitialized `committedChannelCapacity` \
         (`streamallocator.go:234`)"
    );

    // One finalized cluster raises the authority to 1 Mbps.
    peer_stats_admitted_request(&mut engine, tid, start, 1_000_000);
    assert_eq!(engine.transports[&tid].capacity(), Some(1_000_000));

    // A receiver estimate is not a writer of the authority, but it does retire
    // the controller's own gating view, so the two values now disagree and the
    // stale one is the lower.
    let at = start + Duration::from_secs(5);
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .probes
        .on_remb(100_000, at);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.probes.capacity(None),
        Some(100_000),
        "the controller gates on the newest receiver observation"
    );
    assert_eq!(
        t.capacity(),
        Some(1_000_000),
        "and that observation never reaches the channel capacity \
         (`streamallocator.go:846-854` keeps an explicit override in its own field)"
    );

    // A second cluster that proves 500 kbps is a legitimate measurement, but
    // Go's probe writer only ever raises (`:758-761`); only the congested
    // transition replaces the field (`:892`). So the pass must keep 1 Mbps.
    let second = at + Duration::from_secs(1);
    peer_stats_admitted_request(&mut engine, tid, second, 500_000);
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(1_000_000),
        "a probe cluster that measures below the committed capacity does not lower it"
    );
    assert_eq!(
        t.probes.capacity(None),
        Some(1_000_000),
        "`getAvailableChannelCapacity` (`:1257-1277`) reads the field both surfaces report"
    );
    assert!(
        !engine.downs.get(di).unwrap().bw_paused,
        "and the allocation that the higher authority already served stays served"
    );
}

#[test]
fn peer_stats_native_cancel_is_consumed_even_without_a_capacity_change() {
    use str0m::bwe::BweEstimateCause;
    let start = Instant::now();
    let (mut engine, tid, _) = peer_stats_allocation_fixture(start);
    // The budget has to be above this fixture's 500 kbps layer for the pass to
    // actually release it, and the cut below has to land under it.
    let requested = peer_stats_admitted_request(&mut engine, tid, start, 2_000_000);
    let admitted = engine.transports[&tid]
        .capacity()
        .expect("the arming pass published a capacity");
    assert!(
        admitted > 0,
        "the arm must actually publish a budget, or the assertions below are vacuous"
    );
    assert_eq!(
        engine.transports[&tid].probes.capacity(None),
        Some(admitted),
        "the allocation pass that published the commit also re-read the controller's \
         mirror, so both surfaces start this leg on one number"
    );
    let now = requested + Duration::from_millis(100);
    let mut snapshot = peer_stats_observation(now, 100_000);
    snapshot.cause = BweEstimateCause::DelayOveruse;
    engine.on_peer_stats(tid, peer_stats_event(now, 0.0), Some(snapshot), now);
    let t = engine.transports.get_mut(&tid).unwrap();
    assert_eq!(
        t.probes.capacity(None),
        Some(admitted),
        "a vendor delay-overuse receipt is not a channel-capacity write \
         (`streamallocator.go:748-764` and `:856-897` are the only writers), so it \
         must neither raise nor decay the capacity the arm published"
    );
    assert_eq!(
        t.capacity(),
        Some(admitted),
        "and the native allocation authority is the same number: the transport mirrors \
         the estimator's commit, so the two surfaces cannot disagree after the receipt"
    );
    let next = t.probes.tick(now, 1_000_000, 0, None, true, true);
    assert!(
        !next.cancel_validation,
        "same engine callback must already forward pending native cancellation"
    );
    assert!(
        next.start_validation_bps.is_none(),
        "cancellation cannot authorize a same-tick replacement"
    );
}

#[test]
fn publisher_video_nack_without_rtx_follows_negotiated_feedback() {
    use crate::net::Datagram;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Input, Output};

    for (enabled, wildcard, pli) in [
        (false, false, false),
        (false, false, true),
        (true, false, true),
        (false, true, true),
        (true, true, true),
    ] {
        let start = Instant::now();
        let mut e = engine(start);
        e.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/vp8".into(),
            fmtp_line: String::new(),
        });
        e.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/vp9".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut e, PcRole::Single, start);
        let packets = PacketQueue::default();
        e.out = Box::new(packets.clone());
        let server = "127.0.0.1:9401".parse().unwrap();
        let client = "127.0.0.1:9402".parse().unwrap();
        let t = e.transports.get_mut(&tid).unwrap();
        let candidate = t.rtc.add_local_candidate(Candidate::host(server, "udp").unwrap())
            .unwrap().clone();
        t.candidates.push(candidate);
        let mut builder = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_raw_packets(true)
            .clear_codecs();
        builder.codec_config().add_config(
            96.into(), None, str0m::format::Codec::Vp8,
            Frequency::NINETY_KHZ, None, Default::default(),
        );
        builder.codec_config().add_config(
            98.into(), None, str0m::format::Codec::Vp9,
            Frequency::NINETY_KHZ, None, Default::default(),
        );
        for param in builder.codec_config().iter_mut() {
            let vp8 = param.pt() == 96.into();
            param.set_fb_nack(if vp8 { enabled } else { !enabled });
            param.set_fb_pli(vp8 && pli);
            param.set_fb_fir(!vp8);
            param.set_fb_transport_cc(vp8);
            param.set_fb_remb(!vp8);
        }
        let mut peer = builder.build(start);
        peer.add_local_candidate(Candidate::host(client, "udp").unwrap());
        let events = offer_with_sdp(&mut e, &mut peer, tid, start, |change| {
            change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        }, |sdp| {
            let sdp = if enabled { sdp } else {
                sdp.replace("a=rtcp-fb:96 transport-cc\r\n", "")
            };
            if wildcard {
                sdp.replace("a=rtcp-fb:96 nack", "a=rtcp-fb:* nack")
                    .replace("a=rtcp-fb:96 transport-cc", "a=rtcp-fb:* transport-cc")
            } else {
                sdp
            }
        });
        let mid = published_mid(&events);
        let answer = events.iter().find_map(|event| match event {
            MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. } => Some(sdp),
            _ => None,
        }).unwrap();
        assert_eq!(answer.lines().any(|line| line == "a=rtcp-fb:96 nack"), enabled,
            "answer should match negotiated NACK, wildcard={wildcard}");
        assert_eq!(answer.lines().any(|line| line == "a=rtcp-fb:96 nack pli"), pli);
        let has = |fb: &str| answer.lines().any(|line| line == fb);
        assert!(has("a=rtpmap:98 VP9/90000"), "{answer}");
        assert_eq!(has("a=rtcp-fb:98 nack"), !enabled || wildcard);
        assert_eq!(has("a=rtcp-fb:98 nack pli"), wildcard);
        assert!(!has("a=rtcp-fb:96 ccm fir"));
        assert!(has("a=rtcp-fb:98 ccm fir"));
        assert_eq!(has("a=rtcp-fb:98 transport-cc"), enabled && wildcard);
        assert!(!has("a=rtcp-fb:96 goog-remb"));
        e.bind_track(tid, &mid.to_string(), TrackSid::from("TR_vp8_nack"), start);
        let mut dropped = None;
        assert_eq!(has("a=rtcp-fb:96 transport-cc"), enabled);
        // Keep the RTP extension but withdraw feedback on the same MID.
        let withdraw = enabled && !wildcard;
        if withdraw {
            let events = offer_with_sdp(&mut e, &mut peer, tid, start, |change| {
                change.add_channel("renegotiate".into());
            }, |sdp| sdp.replace("a=rtcp-fb:96 transport-cc\r\n", ""));
            assert!(events.iter().any(|event| matches!(event,
                MediaEvent::LocalDescription { kind: SdpType::Answer, sdp, .. }
                    if !sdp.contains("a=rtcp-fb:96 transport-cc")
            )));
        }
        let mut twcc = false;
        let mut requested = false;
        let mut recovered = false;
        for tick in 0..800u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
            if peer.is_connected() && tick % 20 == 0 {
                let mut frame = vec![0u8; 64];
                frame[..10].copy_from_slice(&[0x10, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]);
                peer.writer(mid).unwrap().write(
                    96.into(), now, MediaTime::new(tick * 90, Frequency::NINETY_KHZ), frame,
                ).unwrap();
            }
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(packet) => {
                        let data = &packet.contents;
                        if tick >= 400 && data.len() >= 12 && data[0] >> 6 == 2 && data[1] & 127 == 96 {
                            let seq = u16::from_be_bytes([data[2], data[3]]);
                            if dropped.is_none() {
                                dropped = Some(seq);
                                continue;
                            }
                            recovered |= dropped == Some(seq);
                        }
                        e.handle_datagram(Datagram {
                            transport: tid, proto: Proto::Udp, source: client,
                            destination: server, data, received_at: now,
                        });
                    }
                    Output::Event(str0m::Event::RawPacket(packet)) => {
                        if let str0m::rtp::RawPacket::RtcpRx(
                            str0m::rtp::rtcp::Rtcp::Nack(ref nack)
                        ) = *packet {
                            requested |= nack.reports.iter().any(|entry| Some(entry.pid) == dropped);
                        }
                        twcc |= matches!(*packet, str0m::rtp::RawPacket::RtcpRx(
                            str0m::rtp::rtcp::Rtcp::Twcc(_)
                        ));
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            e.handle_timeout(now);
            for bytes in packets.0.lock().unwrap().drain(..) {
                peer.handle_input(Input::Receive(
                    now, Receive::new(Protocol::Udp, server, client, &bytes).unwrap(),
                )).unwrap();
            }
        }
        assert!(dropped.is_some());
        assert_eq!(e.transports[&tid].rtc.media_traffic_stats().nacks_sent > 0, enabled || pli);
        assert_eq!(requested, enabled || pli);
        // This peer only caches packets when generic NACK is negotiated.
        assert_eq!(recovered, enabled);
        assert_eq!(twcc, enabled && !withdraw, "publisher feedback must follow negotiated transport-cc");
    }
}

fn encrypted_probe_fixture(start: Instant) -> (MediaEngine, TransportId, Rtc) {
    use crate::net::Datagram;
    use str0m::net::{Protocol, Receive};
    use str0m::{Input, Output};
    let (mut engine, tid, _, mut peer, packets) = peer_stats_connected_fixture(start);
    let server_addr = "127.0.0.1:9401".parse().unwrap();
    let peer_addr = "127.0.0.1:9402".parse().unwrap();
    for tick in 0..300u64 {
        let now = start + Duration::from_millis(tick);
        peer.handle_input(Input::Timeout(now)).unwrap();
        while let Output::Transmit(packet) = peer.poll_output().unwrap() {
            engine.handle_datagram(Datagram {
                transport: tid,
                proto: Proto::Udp,
                source: peer_addr,
                destination: server_addr,
                data: &packet.contents,
                received_at: now,
            });
        }
        engine.handle_timeout(now);
        let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
        for bytes in outbound {
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
            ))
            .unwrap();
        }
    }
    assert!(
        peer.is_connected(),
        "real ICE/DTLS handshake required before native request"
    );
    (engine, tid, peer)
}

// Give the real allocator a measured, paused layer to probe on the next tick.
fn seed_probe_layer(engine: &mut MediaEngine, di: usize, due: Instant, bytes: usize) {
    let d = engine.downs.get_mut(di).unwrap();
    let tid = d.transport.unwrap();
    let up = engine.ups.get_mut(d.up).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, bytes, due - Duration::from_secs(1));
    up.advance_bitrate_reports(due);
    engine.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
    engine.allocate_transport(tid, due);
}

#[test]
fn expired_padding_window_releases_the_probe_without_feedback() {
    let start = Instant::now();
    let (mut engine, tid, _peer) = encrypted_probe_fixture(start);
    let due = start + Duration::from_secs(5);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.allocator_deficient = true;
    t.allocator_ping_at = Some(due);
    let di = engine.downs.iter().next().unwrap().0;
    seed_probe_layer(&mut engine, di, due, 62_500);
    engine.probe_ping(due);
    let t = engine.transports.get_mut(&tid).unwrap();
    let cluster = t.send_side.as_ref().unwrap().probe_cluster_id();
    assert_ne!(cluster, crate::send_side_bwe::PROBE_CLUSTER_ID_INVALID);
    let expired = due + Duration::from_secs(3);
    t.rtc.handle_input(str0m::Input::Timeout(expired)).unwrap();
    assert!(t.native_probe_expiry.unwrap() <= expired);
    assert!(t.rtc.bwe().snapshot().unwrap().last_validation.is_none());
    engine.probe_ping(expired);
    let t = &engine.transports[&tid];
    assert!(t.prober_deadline.is_none());
    assert_eq!(t.send_side.as_ref().unwrap().probe_cluster_id(), cluster);
    engine.probe_ping(expired + Duration::from_secs(1));
    let t = &engine.transports[&tid];
    assert_ne!(t.send_side.as_ref().unwrap().probe_cluster_id(), cluster);
    // Zero delay and loss classify as NotCongesting in Go. The
    // padding producer's timeout is not a detector congestion signal.
    assert_eq!(t.native_probes.confirmed, 1);
    assert!(t.native_padding_id.is_none());
}

#[test]
fn native_warning_cancels_the_active_padding_window_before_finalization() {
    let start = Instant::now();
    let (mut engine, tid, _peer) = encrypted_probe_fixture(start);
    let due = start + Duration::from_secs(5);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.allocator_deficient = true;
    t.allocator_ping_at = Some(due);
    // Keep the probe byte goal above the 36 KB feedback replay.
    let di = engine.downs.iter().next().unwrap().0;
    seed_probe_layer(&mut engine, di, due, 1_250_000);
    engine.probe_ping(due);
    let t = engine.transports.get_mut(&tid).unwrap();
    assert!(t.native_probe_expiry.is_some());
    assert!(t.rtc.bwe().snapshot().unwrap().last_validation.is_none());
    let cluster = t.send_side.as_ref().unwrap().probe_cluster_id();
    assert_ne!(cluster, crate::send_side_bwe::PROBE_CLUSTER_ID_INVALID);
    drive_esmj30x_group(&mut engine, tid, start, 0);
    let t = engine.transports.get_mut(&tid).unwrap();
    assert!(t.native_probe_expiry.is_none());
    assert!(t.native_padding_id.is_none());
    assert!(t.prober_deadline.is_none());
    assert_eq!(t.send_side.as_ref().unwrap().probe_cluster_id(), cluster);
}

#[test]
fn peer_stats_native_cancel_reaches_actual_rtc_validation_without_capacity_change() {
    use str0m::bwe::{Bitrate, BweEstimateCause, BweValidationStatus};
    let start = Instant::now();
    let (mut engine, tid, _peer) = encrypted_probe_fixture(start);
    // A cancellation only exists while a request is outstanding, so arm the
    // request without letting it prove. The budget therefore stays cold, which
    // is what makes the vendor estimate in the receipt below a discriminator:
    // if that number became the authority, the surfaces would move to 100 kbps.
    let requested = peer_stats_requested_only(&mut engine, tid, start, 1_000_000);
    let cold = engine.transports[&tid]
        .capacity()
        .expect("a cold commit still reads as a capacity");
    assert_eq!(cold, 0, "the fixture starts at Go's uninitialized commit");
    let t = engine.transports.get_mut(&tid).unwrap();
    let id = t
        .rtc
        .bwe()
        .start_validation(Bitrate::bps(1_000_000), requested)
        .expect("real encrypted transport must accept native validation");
    t.probes.validation_started(Some(id), requested);
    let active = t.rtc.bwe().snapshot().unwrap().last_validation.unwrap();
    assert_eq!(active.id, id);
    assert_eq!(active.status, BweValidationStatus::Pending);
    let now = requested + Duration::from_millis(100);
    let mut observed = peer_stats_observation(now, 100_000);
    observed.cause = BweEstimateCause::DelayOveruse;
    // Explicit synthetic detector input isolates the consumer; the request and
    // its native cancellation below are actual RTC state, not a fake snapshot.
    // The transport-level loss is what makes the controller back off, so the
    // cancellation has to reach the real padding scheduler in the same callback.
    engine.on_peer_stats(tid, peer_stats_event(now, 0.2), Some(observed), now);
    let t = engine.transports.get_mut(&tid).unwrap();
    assert_eq!(
        t.probes.capacity(None),
        Some(0),
        "the pinned server has no vendor-snapshot capacity write at all: only a \
         detector congested transition commits (`streamallocator.go:874-895`), so the \
         estimate this receipt carries neither commits the request it cancels nor \
         invents a budget"
    );
    assert_eq!(
        t.capacity(),
        Some(0),
        "and the native allocation authority does not move either, because both \
         surfaces read the one commit"
    );
    let terminal = t.rtc.bwe().snapshot().unwrap().last_validation.unwrap();
    assert_eq!(terminal.id, id);
    // This fixture owns probing in the Go-parity estimator, so the pending
    // cancellation the receipt raised is consumed on the estimator's own probe
    // cluster (`streamallocator.go:856-897`, wired at `forward.rs:1670-1676`) and
    // `forward.rs:2081-2082` deliberately leaves the vendor scheduler alone:
    // `forward.rs:2081` cancels native padding only when no estimator owns it.
    // What is falsifiable here is the level plus the capacity, both above.
    assert!(
        !t.probes.has_pending_control(),
        "the same callback must consume the cancellation it raised"
    );
    assert_eq!(
        terminal.status,
        BweValidationStatus::Pending,
        "and the vendor request stays open in estimator-owned mode rather than being \
         cancelled twice"
    );
}

#[test]
fn peer_stats_native_cached_receipt_does_not_repeat_allocation_or_congestion() {
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    // A vendor snapshot carries no channel-capacity authority in the pinned
    // server (`streamallocator.go:748-764` and `:856-897` are the only writers),
    // so what has to move here is the budget the controller owns: admit 1 Mbps
    // through a real native proof, then cut it with the controller's own
    // transport-level loss observation. That is the stimulus which genuinely
    // schedules an allocation pass, and it is what makes the cached replay below
    // a discriminator rather than a no-op on both sides.
    let requested = peer_stats_start_request(&mut engine, tid, start);
    let proven_at = requested + Duration::from_millis(1100);
    let mut passed = peer_stats_observation(proven_at, 1_000_000);
    passed.last_validation = Some(whole_request_proof(proven_at, requested, 1_000_000));
    engine.on_peer_stats(
        tid,
        peer_stats_event(proven_at, 0.0),
        Some(passed),
        proven_at,
    );
    assert_eq!(
        engine.transports[&tid].probes.capacity(None),
        Some(1_000_000)
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);

    let now = proven_at + Duration::from_millis(20);
    use str0m::bwe::BweEstimateCause;
    let mut snapshot = peer_stats_observation(now, 100_000);
    snapshot.cause = BweEstimateCause::DelayOveruse;
    let observed_before = engine.transports[&tid].probes.counters;
    engine.on_peer_stats(tid, peer_stats_event(now, 0.2), Some(snapshot), now);
    let observed = engine.transports[&tid].probes.counters;
    assert_ne!(
        observed, observed_before,
        "the first receipt has to be observed, or the cached replay below proves nothing"
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(1_000_000),
        "a vendor delay-overuse receipt with transport loss is not one of the two \
         channel-capacity writers (`streamallocator.go:748-764`, `:874-895`), so the \
         commit the probe finalized stays the authority"
    );
    assert_eq!(
        engine.transports[&tid].probes.capacity(None),
        Some(100_000),
        "the controller does back its own probe gate off to what the transport-level \
         loss observation supports, but that number is a gate, not the authority"
    );
    engine.allocate_transport(tid, now);
    assert_eq!(
        engine.transports[&tid].probes.capacity(None),
        Some(1_000_000),
        "and the next allocation pass re-reads the one channel capacity, so no \
         second, independently owned budget can survive a receipt"
    );
    assert_eq!(
        engine.transports[&tid].allocated_bps, 500_000,
        "with the commit unmoved the layer stays granted: pausing here would be the \
         second-authority behaviour this leg exists to reject"
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    let before = observed;
    engine.dirty.clear();
    let mut emitted = Vec::new();
    engine.drain_events(&mut emitted);
    let later = now + Duration::from_millis(1);
    engine.on_peer_stats(tid, peer_stats_event(later, 0.2), Some(snapshot), later);
    assert!(
        engine.dirty.is_empty(),
        "cached receipt cannot schedule another allocation/drive"
    );
    let mut repeated = Vec::new();
    engine.drain_events(&mut repeated);
    assert!(repeated.is_empty());
    let after = engine.transports[&tid].probes.counters;
    assert_eq!(after.congestion_events, before.congestion_events);
    assert_eq!(after.successes, before.successes);
    assert_eq!(after.failures, before.failures);
}

#[test]
fn peer_stats_native_existing_pending_cancel_survives_cached_snapshot_early_return() {
    use str0m::bwe::BweEstimateCause;
    let start = Instant::now();
    let (mut engine, tid, _) = peer_stats_allocation_fixture(start);
    // A cancellation level only exists if a request is outstanding, so this leg
    // arms the request and leaves it unproven.
    let requested = peer_stats_requested_only(&mut engine, tid, start, 1_000_000);
    let now = requested + Duration::from_millis(100);
    let mut snapshot = peer_stats_observation(now, 100_000);
    snapshot.cause = BweEstimateCause::DelayOveruse;
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .probes
        .observe_native(snapshot, now);
    assert!(engine.transports[&tid].probes.has_pending_control());
    // The real consumer receives an already observed identity. A false->true
    // edge detector would lose this outstanding cancellation level.
    engine.on_peer_stats(tid, peer_stats_event(now, 0.0), Some(snapshot), now);
    assert!(!engine.transports[&tid].probes.has_pending_control());
}

#[test]
fn send_side_twcc_reports_are_the_allocation_authority_for_the_stream_allocator() {
    use crate::send_side_bwe::CongestionState;
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    assert!(
        engine.transports[&tid].remote_feedback.is_none(),
        "native mode keeps HEAD's rule: no receiver-estimate Feedback owner"
    );
    // Replay of `operations.tsv` case `esmj30x` at the shipped group
    // configuration (30 acked packets or a 500 ms span finalizes a group). The
    // oracle's clock origin is `time.Unix(1000, 0)`, and this detector counts
    // from `start`, so every event is offset by the same 1000 s. Without that
    // offset the TWCC reference time would not sit at the same distance from the
    // send clock as it does in the fixed Go run.
    bind_replay_ssrc(&mut engine, tid);
    let at = |us: u64| start + Duration::from_micros(1_000_000_000 + us);
    // The authority starts cold: Go gives `committedChannelCapacity` no
    // initializer (`streamallocator.go:234`) and `MinChannelCapacity` defaults to
    // 0 (`:203`), so `getAvailableChannelCapacity` (`:1257-1277`) returns 0.
    let capacity_before = engine.transports[&tid].capacity();
    assert_eq!(capacity_before, Some(0));
    let down = engine.downs.get(di).unwrap();
    let forwarding_before = (
        down.bw_paused,
        down.alloc_cap,
        down.alloc_temporal_cap,
        down.target,
        down.current,
    );
    let mut sequence = 0u16;
    for step in 0..30u16 {
        sequence += 1;
        engine.on_send_side_input(
            tid,
            send_side_sent(at(u64::from(100_000 + u32::from(step) * 100_000)), sequence),
        );
    }
    engine.on_send_side_input(
        tid,
        send_side_report(at(3_100_000), 1, 1_000, &esmj30x_deltas(0, 115_000, 30)),
    );
    assert_eq!(
        go_parities_estimate(&engine, tid),
        Some(83_478),
        "the fixed Go detector commits 83_478 bps on the early-warning \
         escalation of this exact stimulus"
    );
    assert_eq!(
        engine.transports[&tid]
            .send_side
            .as_ref()
            .unwrap()
            .congestion_state(),
        CongestionState::EarlyWarning,
        "Go escalates None -> EarlyWarning with reason QueuingDelay here"
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        capacity_before,
        "`handleSignalCongestionStateChange` commits only when `toState == Congested` \
         (`streamallocator.go:874`); an early-warning escalation stops a probe and \
         releases a hold, it never writes the channel capacity"
    );
    assert_ne!(
        capacity_before,
        Some(83_478),
        "the equality above would be vacuous if the channel capacity were the detector estimate"
    );
    assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    assert_eq!(probe_counters(&engine, tid).congestion_events, 0);

    for step in 0..30u16 {
        sequence += 1;
        engine.on_send_side_input(
            tid,
            send_side_sent(at(3_200_000 + u64::from(step) * 100_000), sequence),
        );
    }
    engine.on_send_side_input(
        tid,
        send_side_report(at(6_300_000), 31, 1_048, &esmj30x_deltas(0, 135_000, 30)),
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        go_parities_estimate(&engine, tid),
        Some(71_111),
        "the congested escalation commits the Go estimator's own 71_111 bps"
    );
    assert_eq!(
        t.send_side.as_ref().unwrap().congestion_state(),
        CongestionState::Congested,
        "the second leg seals the congested gate of the same run"
    );
    assert_eq!(
        estimator_stats(&engine, tid).state_changes,
        2,
        "Go records exactly the two escalations of this stimulus"
    );
    // No probe cluster is active here, so the congested arm takes the commit and
    // reallocates inside the same handler (`streamallocator.go:885-895`).
    assert_eq!(
        t.capacity(),
        Some(71_111),
        "with no active probe cluster the congested transition writes \
         `committedChannelCapacity = estimatedAvailableChannelCapacity` \
         (`streamallocator.go:892`) and `capacity()` returns it (`:1257-1277`)"
    );
    assert_eq!(
        t.committed_channel_capacity_bps, 71_111,
        "the commit lives on the allocator's field, not on any vendor surface"
    );
    assert_eq!(
        t.probes.capacity(None),
        Some(71_111),
        "the vendor-facing controller mirrors the one authority instead of \
         keeping a second, independently seeded budget"
    );
    assert_eq!(
        t.allocated_bps, 500_000,
        "the commit reallocates immediately, and the reallocation still grants the \
         first measured layer: production ships `AllowPause: false` \
         (`pkg/config/config.go:591`), so `allocateAllTracks` caps a starved managed \
         track to `layers[0]` over budget instead of pausing it \
         (`streamallocator.go:1185-1202`). What the 71_111 bps commit changes is the \
         authority itself, asserted above through both surfaces; the allocation \
         outcome is the same as the cold-budget pass at the top of this test."
    );
    let down = engine.downs.get(di).unwrap();
    assert_eq!(
        (
            down.bw_paused,
            down.alloc_cap,
            down.alloc_temporal_cap,
            down.target,
            down.current,
        ),
        forwarding_before,
        "the frame-forwarding state is untouched because production ships \
         `AllowPause: false` (`pkg/config/config.go:591`): a starved managed track \
         is capped to its first measured layer over budget, not paused \
         (`streamallocator.go:1185-1202`)"
    );
    let counters = probe_counters(&engine, tid);
    assert_eq!(
        (
            counters.attempts,
            counters.successes,
            counters.failures,
            counters.congestion_events
        ),
        (0, 0, 0, 0),
        "the native policy owner saw neither a probe nor a congestion event: TWCC \
         feedback is the estimator's input, not the vendor controller's"
    );
    // Negative control for the equalities above: the same fixture must move the
    // very same fields when a capacity is actually committed, otherwise comparing
    // them before and after the send-side stimulus would prove nothing. A vendor
    // snapshot is not that capacity — in the pinned server only the estimator's
    // congested transition (`streamallocator.go:892`) or a probe finalization
    // (`:748-764`) writes it — so the control drives the real commit again.
    use str0m::bwe::BweEstimateCause;
    let control_at = at(6_400_000);
    let mut snapshot = peer_stats_observation(control_at, 100_000);
    snapshot.cause = BweEstimateCause::DelayOveruse;
    snapshot.latest_feedback.as_mut().unwrap().lost_packets = 1;
    engine.on_peer_stats(
        tid,
        peer_stats_event(control_at, 0.2),
        Some(snapshot),
        control_at,
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(71_111),
        "a vendor delay-overuse receipt with loss is not a channel-capacity write"
    );
    assert_eq!(
        (t.probes.capacity(None), t.allocated_bps),
        (Some(71_111), 500_000),
        "nor does it re-cut the controller's mirrored budget, and the allocation the \
         unchanged commit produces is unchanged too: with `AllowPause: false` \
         (`pkg/config/config.go:591`) the 71_111 bps commit keeps granting the first \
         measured layer (`streamallocator.go:1185-1202`)"
    );

    // Now the real authority moves: a fresh congested transition of the same
    // estimator commits a lower capacity and reallocates inside the handler.
    let committed_next = at(30_000_000);
    for step in 0..30u16 {
        sequence += 1;
        engine.on_send_side_input(
            tid,
            send_side_sent(
                committed_next + Duration::from_micros(u64::from(step) * 100_000),
                sequence,
            ),
        );
    }
    engine.on_send_side_input(
        tid,
        send_side_report(
            committed_next + Duration::from_micros(3_100_000),
            sequence - 29,
            121_000,
            &esmj30x_deltas(0, 135_000, 30),
        ),
    );
    let down = engine.downs.get(di).unwrap();
    let forwarding_after_cut = (
        down.bw_paused,
        down.alloc_cap,
        down.alloc_temporal_cap,
        down.target,
        down.current,
    );
    assert_eq!(
        forwarding_after_cut, forwarding_before,
        "the forwarding state is not what this stimulus moves: with `AllowPause: false` \
         a starved managed track is capped to its first measured layer at any budget \
         (`streamallocator.go:1185-1202`), so the discriminator below has to be the \
         authority itself"
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(71_111),
        "a further congested report from an already-congested detector is not a \
         writer: `handleSignalCongestionStateChange` commits on a transition \
         (`streamallocator.go:874-895`), and this stimulus records no third one"
    );
    assert_eq!(
        estimator_stats(&engine, tid).state_changes,
        2,
        "which is what makes the equalities above non-vacuous: the authority moved \
         only on the two escalations, the first of which took it off Go's cold \
         commit to 71_111 bps"
    );
}

#[test]
fn allocator_ping_never_feeds_peer_report_delay_into_ice_rtt() {
    let start = Instant::now();
    let (mut engine, tid, _) = peer_stats_allocation_fixture(start);
    let at = start + Duration::from_secs(31);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.rtt = Some(Duration::from_secs(90));
    t.allocator_ping_at = Some(at);
    engine.probe_ping(at);
    let t = engine.transports.get_mut(&tid).unwrap();
    assert_eq!(t.last_rtt_pull, at);
    assert!(t.send_side.as_ref().unwrap().rtt() < 1.0);

    t.send_side.as_mut().unwrap().update_rtt(0.5);
    let before = t.send_side.as_ref().unwrap().rtt();
    let deadline = at + Duration::from_secs(30);
    t.poll_allocator_rtt(deadline);
    assert_eq!(t.last_rtt_pull, at);
    let next = deadline + Duration::from_nanos(1);
    t.poll_allocator_rtt(next);
    assert_eq!(t.last_rtt_pull, next);
    let expected = match t.rtc.selected_ice_rtt() {
        None => before,
        Some(Duration::ZERO) => 0.070,
        Some(sample) => (before + sample.as_secs_f64()) / 2.0,
    };
    assert_eq!(t.send_side.as_ref().unwrap().rtt(), expected);
}

#[test]
fn peer_stats_rtt_latches_the_selected_pair_without_moving_the_allocation() {
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    let at = start + Duration::from_secs(2);
    // The real handshake already pushed genuine observations into the
    // Go-parity estimator, so its channel capacity is whatever its own state
    // machine committed. What an RTT must never do is move it: capture the
    // identity of both surfaces first and compare after the stimulus.
    let observed_before = (
        estimator_capacity(&engine, tid),
        estimator_stats(&engine, tid).state_changes,
    );
    engine.on_peer_stats(tid, peer_stats_event(at, 0.0), None, at);
    assert_eq!(
        engine.transports[&tid].rtt,
        Some(Duration::from_millis(20)),
        "the report's own RTT is latched"
    );

    let mut pair = peer_stats_event(at, 0.0);
    pair.rtt = None;
    pair.selected_candidate_pair = Some(str0m::stats::CandidatePairStats {
        protocol: str0m::net::Protocol::Udp,
        local: str0m::stats::CandidateStats {
            addr: "127.0.0.1:9401".parse().unwrap(),
        },
        remote: str0m::stats::CandidateStats {
            addr: "127.0.0.1:9402".parse().unwrap(),
        },
        current_round_trip_time: Some(Duration::from_millis(30)),
        total_round_trip_time: Duration::from_millis(30),
        responses_received: 1,
    });
    engine.on_peer_stats(tid, pair, None, at);
    assert_eq!(
        engine.transports[&tid].rtt,
        Some(Duration::from_millis(30)),
        "the selected candidate pair is the ICE liveness source"
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(0),
        "an RTT is never a capacity: `getAvailableChannelCapacity` returns the \
         allocator's commit (`streamallocator.go:1257-1277`), which nothing has \
         committed here, and the vendor estimate is not that field"
    );
    assert_eq!(
        t.probes.capacity(None),
        Some(0),
        "the vendor-facing controller mirrors the same cold authority"
    );
    assert_eq!(
        (
            estimator_capacity(&engine, tid),
            estimator_stats(&engine, tid).state_changes
        ),
        observed_before,
        "Go moves `estimatedAvailableChannelCapacity` only on a probe-cluster \
         finalization or a congestion-state transition, so an RTT — which is only \
         fed through `UpdateRTT` — can move neither the capacity nor the state machine"
    );
    assert_eq!(
        t.allocated_bps, 500_000,
        "the fixture's committed allocation is unchanged by an RTT"
    );
    let counters = probe_counters(&engine, tid);
    assert_eq!(
        (
            counters.attempts,
            counters.successes,
            counters.failures,
            counters.congestion_events
        ),
        (0, 0, 0, 0),
        "an RTT is not a probe and not a congestion event"
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);
}

#[test]
fn receiver_estimate_is_a_null_bwe_noop_in_send_side_mode_and_an_override_allocates() {
    use str0m::bwe::{Bitrate, BweKind};
    let start = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(start);
    let participant = ParticipantSid::from("PA_test");
    // The handshake already pushed real vendor observations into the Go-parity
    // estimator, so its channel capacity is traffic dependent. The invariant is
    // that neither a receiver estimate nor an override can move it.
    let observed_before = (
        estimator_capacity(&engine, tid),
        estimator_stats(&engine, tid).state_changes,
    );
    engine.on_bwe(
        tid,
        BweKind::ReceiverEstimate {
            estimate: Bitrate::bps(100_000),
            ssrcs: vec![1],
        },
        start,
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        t.estimate_bps,
        Some(crate::allocator::INITIAL_CAPACITY_BPS),
        "in send-side mode REMB reaches NullBWE, so it cannot even become a diagnostic estimate"
    );
    assert_eq!(
        t.capacity(),
        Some(0),
        "the estimator's own commit is the allocation authority and nothing has \
         committed it (`streamallocator.go:1257-1277`, field at `:234`); a \
         receiver estimate cannot displace it"
    );
    assert_eq!(
        t.probes.capacity(None),
        Some(0),
        "nor can it move the vendor-facing controller once that mirrors the same \
         authority: in send-side mode REMB reaches Go's null BWE, whose REMB \
         handler is a no-op (`pkg/sfu/bwe/null_bwe.go`)"
    );
    assert_eq!(
        (
            estimator_capacity(&engine, tid),
            estimator_stats(&engine, tid).state_changes
        ),
        observed_before,
        "Go's send-side path has no REMB handler at all: a receiver estimate \
         cannot move the estimator's capacity or its state machine"
    );
    let counters = probe_counters(&engine, tid);
    assert_eq!(
        (
            counters.attempts,
            counters.successes,
            counters.failures,
            counters.congestion_events
        ),
        (0, 0, 0, 0),
        "a receiver estimate is not a probe and not a congestion event"
    );

    let at = start + Duration::from_millis(100);
    engine.handle_command(
        rtc_core::media_api::MediaCommand::SetBandwidthOverride {
            participant: participant.clone(),
            bps: 5_000_000,
        },
        at,
    );
    let t = &engine.transports[&tid];
    assert_eq!(
        t.capacity(),
        Some(5_000_000),
        "explicit allocation capacity"
    );
    assert_eq!(
        t.allocated_bps, 500_000,
        "the override immediately reprices this subscriber's grant"
    );
    assert_eq!(
        (
            estimator_capacity(&engine, tid),
            estimator_stats(&engine, tid).state_changes
        ),
        observed_before,
        "the override never rewrites the estimator"
    );
    assert_eq!(
        probe_counters(&engine, tid).attempts,
        0,
        "an overridden transport cannot start a probe"
    );
    assert!(!engine.downs.get(di).unwrap().bw_paused);

    let at = at + Duration::from_millis(100);
    engine.handle_command(
        rtc_core::media_api::MediaCommand::SetBandwidthOverride {
            participant,
            bps: 0,
        },
        at,
    );
    assert_eq!(
        engine.transports[&tid].capacity(),
        Some(0),
        "clearing the override returns to the estimator's commit, not to the \
         vendor estimate or to any receiver number (`streamallocator.go:1267` \
         only replaces while the override is positive)"
    );
    assert_eq!(
        (
            estimator_capacity(&engine, tid),
            estimator_stats(&engine, tid).state_changes
        ),
        observed_before,
        "the estimator's own capacity is unchanged across the override window, in \
         which the engine was driven twice"
    );
}

#[test]
fn audio_interval_controls_real_engine_levels_and_timer_without_minimum_clamp() {
    use rtc_core::media_api::PublishedTrackSpec;
    use rtc_core::model::{TrackKind, TrackSource};
    for interval_ms in [0_u64, 1, 10, 400] {
        let now = Instant::now();
        let mut engine = engine_with_audio_interval(now, Duration::from_millis(interval_ms));
        let tid = transport(&mut engine, PcRole::Publisher, now);
        let track = crate::uptrack::UpTrack::new(
            PublishedTrackSpec {
                dimensions: (0, 0),
                backup_codec_policy: Default::default(),
                sid: TrackSid::from("TR_audio_interval"),
                kind: TrackKind::Audio,
                source: TrackSource::Microphone,
                cid: "audio-interval".into(),
                layers: vec![],
                codecs: vec![],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
            },
            ParticipantSid::from("PA_audio_interval"),
            tid,
            Mid::from("0"),
            TrackKind::Audio,
            "audio/opus".into(),
            vec![],
            &engine.audio_params,
            Duration::ZERO,
            now,
        );
        let sid = track.sid.clone();
        let backup = crate::uptrack::UpTrack::new(
            track.spec.clone(),
            track.publisher.clone(),
            tid,
            Mid::from("1"),
            TrackKind::Audio,
            "audio/red".into(),
            vec![],
            &engine.audio_params,
            Duration::ZERO,
            now,
        );
        let backup_ui = engine.ups.insert(backup);
        let ui = engine.ups.insert(track);
        engine.up_by_sid.insert(sid.clone(), ui);
        engine
            .ups
            .get_mut(ui)
            .unwrap()
            .audio_level
            .as_mut()
            .unwrap()
            .observe(20, interval_ms.max(1), now);
        // Isolate this timer from independent transport/quality/tick deadlines.
        let future = now + Duration::from_secs(10);
        engine.transports.get_mut(&tid).unwrap().next_timeout = future;
        engine.next_tick_at = future;
        engine.next_quality_at = future;
        engine.events.clear();
        if interval_ms == 0 {
            assert_eq!(engine.poll_timeout(), Some(future));
            for at in [
                now,
                now + Duration::from_millis(1),
                now + Duration::from_secs(1),
            ] {
                engine.handle_timeout(at);
                assert!(
                    !engine
                        .events
                        .iter()
                        .any(|event| matches!(event, MediaEvent::AudioLevels(_)))
                );
                assert_eq!(engine.poll_timeout(), Some(future));
            }
        } else {
            let deadline = now + Duration::from_millis(interval_ms);
            assert_eq!(engine.poll_timeout(), Some(deadline));
            engine.handle_timeout(deadline - Duration::from_micros(1));
            assert!(
                !engine
                    .events
                    .iter()
                    .any(|event| matches!(event, MediaEvent::AudioLevels(_)))
            );
            engine.handle_timeout(deadline);
            assert!(engine.events.iter().any(|event| matches!(event, MediaEvent::AudioLevels(levels) if levels.len() == 1 && levels[0].active)));
            // Selecting a silent backup must immediately hide the old level.
            engine.up_by_sid.insert(sid, backup_ui);
            engine.events.clear();
            engine.emit_audio_levels(deadline);
            assert!(engine.events.iter().any(|event| matches!(event,
                MediaEvent::AudioLevels(levels) if levels.len() == 1 && !levels[0].active
            )));
            assert_eq!(
                engine.next_level_at,
                deadline + Duration::from_millis(interval_ms)
            );
        }
    }
}

#[test]
fn one_shot_final_answer_contains_a_real_late_subscription_and_ordinary_offer_is_unchanged() {
    for kind in [MediaKind::Audio, MediaKind::Video] {
        one_shot_late_subscription(kind);
    }
}

fn one_shot_late_subscription(kind: MediaKind) {
    use rtc_core::media_api::{DownTrackSpec, MediaCommand};
    use rtc_core::model::TrackSettings;
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let publisher_tid = transport(&mut engine, PcRole::Publisher, now);
    let mut publisher = client(now);
    let upstream_mid = published_mid(&offer(
        &mut engine,
        &mut publisher,
        publisher_tid,
        now,
        |api| {
            api.add_media(kind, Direction::SendOnly, None, None, None);
        },
    ));
    let track = TrackSid::from("TR_whip_late");
    engine.bind_track(publisher_tid, &upstream_mid.to_string(), track.clone(), now);
    let receiver_tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: true,
            id: receiver_tid,
            participant: ParticipantSid::from("PA_whip"),
            role: PcRole::Single,
            ice_lite: false,
            server_data_channels: false,
            enable_data_tracks: false,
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
        vec![],
        now,
    );
    let mut receiver = client(now);
    let mut api = receiver.sdp_api();
    api.add_media(kind, Direction::RecvOnly, None, None, None);
    let (initial, pending) = api.apply().unwrap();
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: receiver_tid,
            sdp: initial.to_sdp_string(),
            id: 41,
        },
        now,
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events.iter().any(
            |e| matches!(e,MediaEvent::LocalDescription{transport,..} if *transport==receiver_tid)
        ),
        "prepare must not publish a stale answer before the late DownTrack exists"
    );
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_whip"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_whip_late".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(events.iter().any(|e|matches!(e,MediaEvent::SubscriptionPrepared{subscriber,track_sid} if subscriber.as_str()=="PA_whip"&&track_sid==&track)),"prepared means a real media DownTrack, not a queued intent");
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: receiver_tid,
            id: 40,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(
        !events.iter().any(
            |e| matches!(e,MediaEvent::LocalDescription{transport,..} if *transport==receiver_tid)
        ),
        "wrong transaction cannot finalize current offer"
    );
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: receiver_tid,
            id: 41,
        },
        now,
    );
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                transport,
                sdp,
                id: 41,
                ..
            } if *transport == receiver_tid => Some(sdp),
            _ => None,
        })
        .expect("actual native final answer");
    assert!(answer.contains("PA_test|TR_whip_late"));
    assert!(answer.contains("TR_whip_late"));
    receiver
        .sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
    assert!(
        engine
            .downs
            .iter()
            .any(|(_, d)| d.spec.track_sid == track && d.negotiated && d.mid.is_some())
    );
    assert!(events.iter().any(|e|matches!(e,MediaEvent::SubscriptionBound{subscriber,track_sid,..} if subscriber.as_str()=="PA_whip"&&track_sid==&track)));
    assert!(!events.iter().any(|e|matches!(e,MediaEvent::MediaSectionsRequirement{participant,..} if participant.as_str()=="PA_whip")));
    let di = engine.downs.iter().find(|(_, d)| d.spec.track_sid == track).unwrap().0;
    engine.transports.get_mut(&receiver_tid).unwrap().connected = true;
    engine.on_downtracks_bound(receiver_tid, &[di], now);
    engine.allocate_changed_tracks(receiver_tid, &[di], now, false);
    engine.allocate_transport(receiver_tid, now);
    assert!(!engine.downs.get(di).unwrap().last_grant.valid());
    assert_eq!(engine.transports[&receiver_tid].allocated_bps, 0);
    assert!(engine.transports[&receiver_tid].allocator_ping_at.is_none());
}

#[test]
fn rejected_offer_reconnects_sdk_but_returns_matching_error_to_one_shot() {
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut engine = engine(now);
    let ordinary = transport(&mut engine, PcRole::Single, now);
    engine.on_remote_description(ordinary, SdpType::Offer, "not an SDP offer".into(), 71, now);
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::RemoteDescriptionRejected { .. })),
        "SDK negotiation errors must not produce WHIP receipts"
    );
    assert!(events.iter().any(|e| matches!(e, MediaEvent::NegotiationFailed { .. })));
    events.clear();
    let ordinary = transport(&mut engine, PcRole::Single, now);
    engine.transports.get_mut(&ordinary).unwrap().spec.one_shot = true;
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: ordinary,
            sdp: "not an SDP offer".into(),
            id: 72,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(!events.iter().any(|e| matches!(e, MediaEvent::NegotiationFailed { .. })));
    assert_eq!(events.iter().filter(|e|matches!(e,MediaEvent::RemoteDescriptionRejected{id:72,message,..} if !message.is_empty())).count(),1);
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: ordinary,
            id: 72,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::LocalDescription { .. })),
        "rejected operation never creates a fake answer"
    );
    assert!(engine.transports[&ordinary].one_shot_offer.is_none());
}

#[test]
fn plan_b_publisher_offer_is_refused_like_the_reference_and_never_applied() {
    use crate::signaling::PLAN_B_SEMANTICS_ERROR;
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut engine = engine(now);
    // pion's predicate fires on the second SSRC of one mid, so the control differs by exactly
    // that attribute line: the same offer with a single track must still be applied.
    let offer = |extra: &str| {
        format!(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\n\
             m=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\na=ice-ufrag:abcd\r\n\
             a=ice-pwd:{}\r\na=fingerprint:sha-256 {}\r\na=setup:actpass\r\na=mid:0\r\n\
             a=sendonly\r\na=rtcp-mux\r\na=rtpmap:96 VP8/90000\r\na=ssrc:7 cname:c{}\r\n",
            "a".repeat(32),
            (0..32)
                .map(|i| format!("{i:02X}"))
                .collect::<Vec<_>>()
                .join(":"),
            extra
        )
    };
    let unified = transport(&mut engine, PcRole::Single, now);
    engine.on_remote_description(unified, SdpType::Offer, offer(""), 20, now);
    assert!(
        engine.transports[&unified].pc_start_pending,
        "control: a single-track offer is applied"
    );
    let plan_b = transport(&mut engine, PcRole::Single, now);
    let mut events = Vec::new();
    engine.on_remote_description(
        plan_b,
        SdpType::Offer,
        offer("\r\na=ssrc:8 cname:c"),
        21,
        now,
    );
    engine.drain_events(&mut events);
    assert!(
        !engine.transports[&plan_b].pc_start_pending,
        "the Plan B offer must not reach accept_offer"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::RemoteDescriptionRejected { .. })),
        "an ordinary SDK publisher keeps its existing error behaviour"
    );
    engine.transports.get_mut(&plan_b).unwrap().spec.one_shot = true;
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: plan_b,
            sdp: offer("\r\na=ssrc:8 cname:c"),
            id: 22,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e,MediaEvent::RemoteDescriptionRejected{id:22,message,..} if message==PLAN_B_SEMANTICS_ERROR))
            .count(),
        1,
        "the WHIP receipt carries the reference error text verbatim"
    );
}

#[test]
fn one_shot_real_ice_restart_reuses_transport_and_adopts_native_ufrag() {
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
    let mut peer = client(now);
    let mut api = peer.sdp_api();
    api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    let (initial, pending) = api.apply().unwrap();
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: tid,
            sdp: initial.to_sdp_string(),
            id: 1,
        },
        now,
    );
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: tid,
            id: 1,
        },
        now,
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription { sdp, id: 1, .. } => Some(sdp),
            _ => None,
        })
        .unwrap();
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
    let old = engine.transports[&tid].ufrag.clone();
    // WHIP PATCH may replace only candidates. A rejected description must
    // leave the trickle budget intact, an accepted one starts a fresh budget.
    let candidate = rtc_core::session::CandidateInit {
        candidate: "candidate:1 1 udp 1 192.0.2.1 5000 typ host".into(),
        ..Default::default()
    };
    for _ in 0..256 {
        engine.on_remote_candidate(tid, candidate.clone());
    }
    engine.on_remote_description(tid, SdpType::Offer, "invalid".into(), 10, now);
    assert_eq!(engine.transports[&tid].trickled_candidates, 256);
    engine.on_remote_description(tid, SdpType::Offer, initial.to_sdp_string(), 11, now);
    events.clear();
    engine.drain_events(&mut events);
    assert!(events.iter().any(|e| matches!(e, MediaEvent::LocalDescription { id: 11, .. })));
    assert_eq!(engine.transports[&tid].ufrag, old);
    engine.on_remote_candidate(tid, candidate);
    assert_eq!(engine.transports[&tid].trickled_candidates, 1);
    let count = engine.transports.len();
    let mut api = peer.sdp_api();
    api.ice_restart(true);
    let (restart, pending) = api.apply().unwrap();
    engine.on_remote_description(tid, SdpType::Offer, restart.to_sdp_string(), 2, now);
    events.clear();
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription { sdp, id: 2, .. } => Some(sdp),
            _ => None,
        })
        .unwrap();
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
    let new = engine.transports[&tid].ufrag.clone();
    assert_ne!(new, old);
    assert_eq!(engine.transports.len(), count);
    assert!(
        engine
            .ufrag_changes
            .iter()
            .any(|(t, u)| *t == tid && *u == new)
    );
}
#[test]
fn one_shot_answers_wait_for_the_current_stun_gather() {
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Single);
    spec.one_shot = true;
    spec.ice_lite = false;
    let host = "127.0.0.1:9001".parse().unwrap();
    let creds = IceCredentials::random();
    let old = creds.ufrag.clone();
    engine.create_transport_with_srflx(
        spec,
        creds,
        vec![crate::LocalCandidate {
            proto: Proto::Udp,
            addr: host,
            base: host,
        }],
        true,
        now,
    );

    let mut peer = client(now);
    let mut api = peer.sdp_api();
    api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    let (initial, pending) = api.apply().unwrap();
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: tid,
            sdp: initial.to_sdp_string(),
            id: 1,
        },
        now,
    );
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: tid,
            id: 1,
        },
        now,
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::LocalDescription { .. }))
    );

    let mapped = "203.0.113.2:9004".parse().unwrap();
    let base = "127.0.0.1:9003".parse().unwrap();
    engine.complete_srflx(tid, &old, [(mapped, base)], now);
    events.clear();
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription { sdp, id: 1, .. } => Some(sdp),
            _ => None,
        })
        .expect("completed initial answer");
    assert!(answer.contains("203.0.113.2 9004 typ srflx raddr 127.0.0.1 rport 9003"));
    assert!(answer.lines().any(|line| {
        line.starts_with("a=candidate:")
            && line.contains(" 2 udp ")
            && line.contains("203.0.113.2 9004 typ srflx")
    }));
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();

    let mut api = peer.sdp_api();
    api.ice_restart(true);
    let (restart, pending) = api.apply().unwrap();
    engine.on_remote_description(tid, SdpType::Offer, restart.to_sdp_string(), 2, now);
    let new = engine.transports[&tid].ufrag.clone();
    assert_ne!(new, old);
    engine.complete_srflx(tid, &old, [(mapped, base)], now);
    events.clear();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::LocalDescription { .. }))
    );

    engine.complete_srflx(tid, &new, [], now);
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription { sdp, id: 2, .. } => Some(sdp),
            _ => None,
        })
        .expect("completed restart answer after unsuccessful STUN");
    assert!(answer.contains("127.0.0.1 9001 typ host") && !answer.contains("typ srflx"));
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::LocalCandidate { .. }))
    );
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
}

#[test]
fn one_shot_h26x_dimensions_follow_received_sps_before_subscription() {
    use str0m::format::{Codec, CodecExtra};
    use str0m::media::{Frequency, MediaData, MediaTime};
    // Annex B SPS from the upstream codec size vectors, including HEVC escaping.
    for (codec, sps, size) in [
        (Codec::H264, "6742c0168c680a02f79601e1108d40", (640, 360)),
        (
            Codec::H265,
            "420103016000000300b0000003000003003c0000a00a080c1f3e2033b914862e7e13d0bea1bd50feaa08f55413eaaa0af555417eaaaa0cf55554a6a02020207f080410",
            (320, 180),
        ),
    ] {
        let now = Instant::now();
        let mut engine = engine(now);
        let mime = crate::codecs::mime_of(codec);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: mime.into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, PcRole::Single, now);
        engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
        let mut peer = client(now);
        let events = offer(&mut engine, &mut peer, tid, now, |api| {
            api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        });
        let mid = published_mid(&events);
        let sid = TrackSid::from("TR_sps");
        engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
        let params = *engine.transports[&tid]
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|p| p.spec().codec == codec)
            .unwrap();
        let mut bytes = vec![0, 0, 0, 1];
        bytes.extend(
            (0..sps.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&sps[i..i + 2], 16).unwrap()),
        );
        let frame = |data: Vec<u8>| MediaData {
            mid,
            rid: None,
            pt: params.pt(),
            params,
            time: MediaTime::new(0, Frequency::NINETY_KHZ),
            network_time: now,
            seq_range: 1u64.into()..=1u64.into(),
            contiguous: true,
            data: data.into(),
            ext_vals: Default::default(),
            codec_extra: CodecExtra::None,
            last_sender_info: None,
            audio_start_of_talk_spurt: false,
        };
        engine.drain_events(&mut Vec::new());
        for input in [bytes[..7].to_vec(), bytes.clone(), bytes] {
            engine.on_media_data(tid, frame(input), now);
        }
        let mut events = Vec::new();
        engine.drain_events(&mut events);
        let observed: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                MediaEvent::TrackVideoSizeChanged {
                    track_sid, sizes, ..
                } if track_sid == &sid => Some(sizes.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(observed, vec![vec![size]], "{mime}");
    }
}

#[test]
fn one_shot_vp8_dimensions_are_observed_from_the_actual_bound_native_media_frame_before_any_subscriber()
 {
    use str0m::format::{Codec, CodecExtra, Vp8CodecExtra};
    use str0m::media::{Frequency, MediaData, MediaTime};
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/VP8".into(),
        fmtp_line: String::new(),
    });
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
    let mut peer = client(now);
    let events = offer(&mut engine, &mut peer, tid, now, |api| {
        api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    });
    let mid = published_mid(&events);
    let sid = TrackSid::from("TR_whip_video");
    engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
    let params = engine.transports[&tid]
        .rtc
        .codec_config()
        .params()
        .iter()
        .find(|p| p.spec().codec == Codec::Vp8)
        .copied()
        .unwrap();
    let mut data = vec![0; 10];
    data[3..6].copy_from_slice(&[0x9d, 1, 0x2a]);
    data[6..8].copy_from_slice(&640u16.to_le_bytes());
    data[8..10].copy_from_slice(&360u16.to_le_bytes());
    let frame = |data: Vec<u8>| MediaData {
        mid,
        pt: params.pt(),
        rid: None,
        params,
        time: MediaTime::new(0, Frequency::NINETY_KHZ),
        network_time: now,
        seq_range: 1u64.into()..=1u64.into(),
        contiguous: true,
        data: data.into(),
        ext_vals: Default::default(),
        codec_extra: CodecExtra::Vp8(Vp8CodecExtra {
            discardable: false,
            sync: false,
            layer_index: 0,
            picture_id: None,
            tl0_picture_id: None,
            is_keyframe: true,
        }),
        last_sender_info: None,
        audio_start_of_talk_spurt: false,
    };
    engine.drain_events(&mut Vec::new());
    engine.on_media_data(tid, frame(data.clone()), now);
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(events.iter().any(|e| matches!(
        e, MediaEvent::TrackVideoSizeChanged { participant, transport, track_sid, sizes, .. }
            if participant == &engine.transports[&tid].spec.participant
                && *transport == tid && track_sid == &sid && sizes == &[(640, 360)]
    )));
    data[6..8].copy_from_slice(&960u16.to_le_bytes());
    data[8..10].copy_from_slice(&540u16.to_le_bytes());
    engine.on_media_data(tid, frame(data.clone()), now);
    engine.drain_events(&mut events);
    assert!(events.iter().any(
        |e| matches!(e,MediaEvent::TrackVideoSizeChanged{sizes,..} if sizes==&vec![(960,540)])
    ));
    engine.transports.get_mut(&tid).unwrap().spec.one_shot = false;
    events.clear();
    data[6..8].copy_from_slice(&1280u16.to_le_bytes());
    engine.on_media_data(tid, frame(data.clone()), now);
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::TrackVideoSizeChanged { .. })),
        "ordinary SDK metadata path must remain unchanged"
    );
    let ui = engine.up_by_sid[&sid];
    engine.ups.get_mut(ui).unwrap().spec.source = rtc_core::model::TrackSource::ScreenShare;
    events.clear();
    data[6..8].copy_from_slice(&1920u16.to_le_bytes());
    data[8..10].copy_from_slice(&1080u16.to_le_bytes());
    engine.on_media_data(tid, frame(data), now);
    engine.drain_events(&mut events);
    assert!(events.iter().any(|e| matches!(
        e, MediaEvent::TrackVideoSizeChanged { track_sid, sizes, .. }
        if track_sid == &sid && sizes == &[(1920, 1080)]
    )));
}

#[test]
fn one_shot_sendrecv_offer_binds_real_publication_and_subscription_on_same_mid() {
    use rtc_core::media_api::{DownTrackSpec, MediaCommand};
    use rtc_core::model::TrackSettings;
    let now = Instant::now();
    let mut engine = engine(now);
    let publisher_tid = transport(&mut engine, PcRole::Publisher, now);
    let mut publisher = client(now);
    let upstream_mid = published_mid(&offer(
        &mut engine,
        &mut publisher,
        publisher_tid,
        now,
        |api| {
            api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        },
    ));
    let track = TrackSid::from("TR_whip_late");
    engine.bind_track(publisher_tid, &upstream_mid.to_string(), track.clone(), now);
    let receiver_tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: true,
            id: receiver_tid,
            participant: ParticipantSid::from("PA_whip"),
            role: PcRole::Single,
            ice_lite: false,
            server_data_channels: false,
            enable_data_tracks: false,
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
        vec![],
        now,
    );
    let mut receiver = client(now);
    let mut api = receiver.sdp_api();
    let shared_mid = api.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
    let (initial, pending) = api.apply().unwrap();
    engine.handle_command(
        MediaCommand::PrepareOneShotOffer {
            transport: receiver_tid,
            sdp: initial.to_sdp_string(),
            id: 41,
        },
        now,
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events.iter().any(
            |e| matches!(e,MediaEvent::LocalDescription{transport,..} if *transport==receiver_tid)
        ),
        "prepare must not publish a stale answer before the late DownTrack exists"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MediaEvent::RemoteMediaAdded(m)
        if m.transport == receiver_tid && m.mid == shared_mid.to_string())),
        "real sendrecv offer also publishes on the shared MID"
    );
    let native_track = TrackSid::from("TR_whip_native_shared");
    engine.bind_track(
        receiver_tid,
        &shared_mid.to_string(),
        native_track.clone(),
        now,
    );
    assert!(engine.up_by_mid.contains_key(&(receiver_tid, shared_mid)));
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_whip"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_whip_late".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(events.iter().any(|e|matches!(e,MediaEvent::SubscriptionPrepared{subscriber,track_sid} if subscriber.as_str()=="PA_whip"&&track_sid==&track)),"prepared means a real media DownTrack, not a queued intent");
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: receiver_tid,
            id: 40,
        },
        now,
    );
    engine.drain_events(&mut events);
    assert!(
        !events.iter().any(
            |e| matches!(e,MediaEvent::LocalDescription{transport,..} if *transport==receiver_tid)
        ),
        "wrong transaction cannot finalize current offer"
    );
    engine.handle_command(
        MediaCommand::FinalizeOneShotAnswer {
            transport: receiver_tid,
            id: 41,
        },
        now,
    );
    engine.drain_events(&mut events);
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                transport,
                sdp,
                id: 41,
                ..
            } if *transport == receiver_tid => Some(sdp),
            _ => None,
        })
        .expect("actual native final answer");
    assert!(answer.contains("PA_test|TR_whip_late"));
    assert!(answer.contains("TR_whip_late"));
    receiver
        .sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
        .unwrap();
    assert!(
        engine
            .downs
            .iter()
            .any(|(_, d)| d.spec.track_sid == track && d.negotiated && d.mid.is_some())
    );
    assert!(events.iter().any(|e|matches!(e,MediaEvent::SubscriptionBound{subscriber,track_sid,..} if subscriber.as_str()=="PA_whip"&&track_sid==&track)));
    assert!(!events.iter().any(|e|matches!(e,MediaEvent::MediaSectionsRequirement{participant,..} if participant.as_str()=="PA_whip")));

    // Independent directional indexes must coexist on the actual negotiated MID.
    assert!(engine.up_by_mid.contains_key(&(receiver_tid, shared_mid)));
    let di = engine
        .down_by_mid
        .get(&(receiver_tid, shared_mid))
        .copied()
        .expect("sendrecv MID must carry the real prepared DownTrack");
    let down = engine.downs.get(di).unwrap();
    assert_eq!(down.spec.track_sid, track);
    assert!(down.negotiated);
    assert!(engine.transports[&receiver_tid].pending_single.is_empty());
}

/// Accepted native SDP exposes receiver identity without any ICE/DTLS/RTP input.
#[test]
fn publication_sdp_receiver_identity_is_available_before_rtp() {
    use rtc_core::media_api::PublicationRegistration;
    use str0m::media::{Rid, Simulcast, SimulcastLayer};

    for case in ["declared", "primary-only", "rid", "simulcast", "undeclared"] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/VP8".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, PcRole::Publisher, now);
        let mut peer = client(now);
        let mut change = peer.sdp_api();
        let mid = change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            Some("c63-stream".into()),
            Some("c63-video".into()),
            (case == "simulcast").then(|| {
                let mut simulcast = Simulcast::new();
                simulcast.add_send_layer(SimulcastLayer::new("f"));
                simulcast
            }),
        );
        let (offer, pending) = change.apply().unwrap();
        let original = offer.to_sdp_string();
        let fid: Vec<u32> = original
            .lines()
            .find_map(|line| line.strip_prefix("a=ssrc-group:FID "))
            .expect("native video offer declares primary and repair SSRCs")
            .split_whitespace()
            .map(|value| value.parse().unwrap())
            .collect();
        assert_eq!(fid.len(), 2);
        let (primary, repair) = (fid[0], fid[1]);
        assert_ne!(primary, 0);
        assert_ne!(repair, 0);
        assert_ne!(primary, repair);
        let repair_prefix = format!("a=ssrc:{repair} ");
        let mut sdp = original
            .lines()
            .filter(|line| match case {
                "primary-only" => {
                    !line.starts_with("a=ssrc-group:") && !line.starts_with(&repair_prefix)
                }
                "undeclared" => !line.starts_with("a=ssrc-group:") && !line.starts_with("a=ssrc:"),
                _ => true,
            })
            .map(|line| format!("{line}\r\n"))
            .collect::<String>();
        if case == "rid" {
            // A RID attribute alone disqualifies SDP registration, even when
            // native str0m still has a no-RID receiver from the declared SSRCs.
            sdp.push_str("a=rid:f send\r\n");
        }
        engine.on_remote_description(tid, SdpType::Offer, sdp, 1, now);
        let mut events = vec![];
        engine.drain_events(&mut events);
        let answer = events
            .iter()
            .find_map(|event| match event {
                MediaEvent::LocalDescription {
                    kind: SdpType::Answer,
                    sdp,
                    ..
                } => Some(sdp),
                _ => None,
            })
            .expect("native receiver accepts the real offer");
        peer.sdp_api()
            .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
            .unwrap();
        let mut direct = peer.direct_api();
        let rid = (case == "simulcast").then(|| Rid::from("f"));
        // The RID-only answer can add a sender on this MID. Check the
        // exact FID pair advertised by the offer, independent of map order.
        let sender = direct.stream_tx(&primary.into()).unwrap();
        assert_eq!((sender.mid(), sender.rid()), (mid, rid), "{case}");
        assert_eq!((*sender.ssrc(), *sender.rtx().unwrap()), (primary, repair));
        let announced: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                MediaEvent::RemoteMediaAdded(media) => Some(media),
                _ => None,
            })
            .collect();
        assert_eq!(announced.len(), 1, "{case}");
        let media = announced[0];
        assert_eq!(media.mid, mid.to_string());
        assert_eq!(media.msid_track_id, "c63-video");
        assert_eq!(media.mime_type, "video/VP8");
        let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
        // The SSRC/FID pair can exist even though a send RID excludes
        // that unnamed stream from the negotiated MID lookup.
        let native = api.stream_rx(&primary.into()).map(|stream| {
            assert_eq!(stream.mid(), mid);
            (*stream.ssrc(), stream.rtx().map(|ssrc| *ssrc).unwrap_or(0))
        });
        let selected = api.stream_rx_by_mid(mid, None).map(|stream| *stream.ssrc());
        assert_eq!(selected, matches!(case, "declared" | "primary-only").then_some(primary));
        let expected_native = match case {
            "simulcast" | "undeclared" => None,
            "primary-only" => Some((primary, 0)),
            _ => Some((primary, repair)),
        };
        assert_eq!(native, expected_native, "{case}");
        if matches!(case, "declared" | "primary-only") {
            assert_eq!(media.registration, PublicationRegistration::SdpReceiver);
            // `native` proves the FID partner really exists on the receiver; only the
            // primary is handed to core, because Go records no repair SSRC from SDP.
            assert_eq!(
                media.receiver_ssrc,
                native.map(|(primary, _)| primary),
                "{case}"
            );
            assert!(media.rids.is_empty());
        } else {
            assert_eq!(media.registration, PublicationRegistration::Pending);
            assert_eq!(media.receiver_ssrc, None, "{case}");
        }
        eprintln!(
            "witness receiver_identity: case={case} native_primary={:?} native_repair={:?} \
             core_receiver_ssrc={:?} registration={:?} mime={} partner_reached_core={}",
            native.map(|(primary, _)| primary),
            native.map(|(_, repair)| repair),
            media.receiver_ssrc,
            media.registration,
            media.mime_type,
            native
                .is_some_and(|(_, repair)| { repair != 0 && media.receiver_ssrc == Some(repair) }),
        );
        assert!(engine.transports[&tid].publication_rtp.is_empty());
        assert!(!events.iter().any(|event| matches!(
            event,
            MediaEvent::PublicationRtpRegistered { .. } | MediaEvent::TrackMediaStarted { .. }
        )));
    }
}

/// Both synthesized WHIP and signalled AddTrack requests precede codec
/// selection. The answer, initial publication and bound receiver must agree.
#[test]
fn audio_publication_identity_is_the_negotiated_codec_not_the_red_answer_preference() {
    use rtc_core::media_api::{MediaCommand, PublishedTrackSpec};
    use rtc_core::model::{TrackCodec, TrackKind, TrackSource};

    for (one_shot, entry, disable_red, pcmu_red, declared, want) in [
        (false, "released-replace", false, false, "audio/PCMU", "audio/opus"),
        (false, "released-cid", false, false, "audio/PCMU", "audio/opus"),
        (true, "whip-no-msid", false, false, "", "audio/opus"),
        (false, "signal-ssrc-only", false, false, "audio/PCMU", "audio/opus"),
        (true, "whip", false, false, "", "audio/red"),
        (true, "whip-disabled", true, false, "", "audio/opus"),
        (false, "signal", false, false, "", "audio/red"),
        (false, "signal-disabled", true, false, "", "audio/opus"),
        (true, "whip-pcmu-red", false, true, "", "audio/opus"),
        (false, "explicit-pcmu", false, false, "audio/pcmu", "audio/PCMU"),
        (false, "missing-pcma", false, false, "audio/PCMA", "audio/opus"),
        (false, "pcmu-no-red", true, false, "audio/PCMU", "audio/PCMU"),
    ] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "audio/red".into(),
            fmtp_line: String::new(),
        });
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "audio/PCMU".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.transports.get_mut(&tid).unwrap().spec.one_shot = one_shot;
        engine.handle_command(
            MediaCommand::ExpectTrack {
                transport: tid,
                track: PublishedTrackSpec {
                    dimensions: (0, 0),
                    backup_codec_policy: Default::default(),
                    sid: TrackSid::from("TR_whip_audio"),
                    kind: TrackKind::Audio,
                    source: TrackSource::Microphone,
                    cid: "c63-audio".into(),
                    layers: vec![],
                    codecs: vec![TrackCodec {
                        mime_type: declared.into(),
                        cid: "c63-audio".into(),
                        ..Default::default()
                    }],
                    stereo: false,
                    disable_dtx: true,
                    disable_red,
                    encrypted: false,
                    muted: false,
                },
            },
            now,
        );
        if entry.starts_with("released-") {
            engine.handle_command(
                MediaCommand::SetReleasedTrackCids {
                    transport: tid,
                    cids: vec!["cancelled".into()],
                },
                now,
            );
        }
        let offer_red = !(disable_red && !declared.is_empty());
        let mut peer = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_opus(true, offer_red && !pcmu_red)
            .enable_pcmu(true, pcmu_red)
            .build(now);
        let mut replacement = String::new();
        let events = offer_with_sdp(
            &mut engine,
            &mut peer,
            tid,
            now,
            |change| {
                change.add_media(
                    MediaKind::Audio,
                    Direction::SendOnly,
                    Some("c63-stream".into()),
                    Some("c63-audio".into()),
                    None,
                );
            },
            |sdp| match entry {
                "released-cid" | "released-replace" => {
                    replacement = sdp.replace("c63-audio", "cancelled");
                    replacement.clone()
                }
                "whip-no-msid" | "signal-ssrc-only" => sdp
                    .split_inclusive('\n')
                    .filter(|line| !line.starts_with("a=msid:"))
                    .filter(|line| {
                        entry == "signal-ssrc-only"
                            || !(line.starts_with("a=ssrc:") && line.contains(" msid:"))
                    })
                    .collect(),
                "signal" => {
                    replacement = sdp.replace("c63-audio", "replacement-audio");
                    assert_ne!(replacement, sdp);
                    sdp
                }
                _ => sdp,
            },
        );
        let media = events
            .iter()
            .find_map(|event| match event {
                MediaEvent::RemoteMediaAdded(media) => Some(media),
                _ => None,
            })
            .expect("the accepted audio section announces a publication");
        let mid = Mid::from(media.mid.as_str());
        let expected_red = if pcmu_red { 61 } else { 63 };
        assert_eq!(
            engine.transports[&tid].remote_red_pts.get(&mid).cloned(),
            offer_red.then(|| vec![expected_red]),
            "{entry}: verify the offered RED mapping independently of preference"
        );
        assert_eq!(
            media.mime_type, want,
            "{entry}: the identity the engine announces is the identity the receiver keeps, because Go \
             stamps both mime fields before the track is visible at all (participant.go:3525-3529 -> \
             :3541 -> :3730) - announcing the m-line's primary codec and renaming later shows a reader \
             a value the oracle never lists"
        );
        let answer = events
            .iter()
            .find_map(|event| match event {
                MediaEvent::LocalDescription {
                    kind: SdpType::Answer,
                    sdp,
                    ..
                } => Some(sdp.clone()),
                _ => None,
            })
            .expect("server answers a real client offer");
        let section = answer
            .split("m=audio")
            .nth(1)
            .expect("answer keeps the audio section");
        let first_pt = section
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(2))
            .expect("audio section lists its payload types");
        let advertised: Vec<&str> = section
            .lines()
            .filter_map(|line| line.strip_prefix("a=rtpmap:"))
            .collect();
        let encoding = advertised
            .iter()
            .filter_map(|value| value.split_once(' '))
            .find(|(pt, _)| *pt == first_pt)
            .map_or("", |(_, encoding)| encoding);
        let (pt, codec) = match want {
            "audio/PCMU" => ("0", "PCMU/8000"),
            "audio/red" => ("63", "red/48000/2"),
            _ => ("111", "opus/48000/2"),
        };
        assert_eq!(first_pt, pt, "{entry}: {advertised:?}");
        assert_eq!(encoding, codec, "{entry}: {advertised:?}");
        if entry.starts_with("released-") {
            assert_eq!(engine.transports[&tid].expected[0].cid, "c63-audio");
            // The room discarded the first event while the CID was cancelled.
            let expected_cid = if entry == "released-replace" {
                replacement = replacement.replace("cancelled", "c63-audio");
                "c63-audio"
            } else {
                engine.handle_command(
                    MediaCommand::SetReleasedTrackCids { transport: tid, cids: vec![] },
                    now,
                );
                let mut retry = engine.transports[&tid].expected[0].clone();
                retry.sid = TrackSid::from("TR_retry");
                retry.cid = "cancelled".into();
                retry.codecs[0].cid = retry.cid.clone();
                engine.handle_command(
                    MediaCommand::ExpectTrack { transport: tid, track: retry },
                    now,
                );
                "cancelled"
            };
            for (id, count) in [(2, 1), (3, 0)] {
                engine.on_remote_description(tid, SdpType::Offer, replacement.clone(), id, now);
                let mut events = vec![];
                engine.drain_events(&mut events);
                assert_eq!(
                    events.iter().filter(|event| matches!(
                        event, MediaEvent::RemoteMediaAdded(m)
                            if m.mid == media.mid && m.msid_track_id == expected_cid
                    )).count(),
                    count,
                    "{entry}: offer {id} after MID reuse"
                );
            }
            continue;
        }
        let sid = TrackSid::from("TR_whip_audio");
        engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
        let bound = engine
            .up_by_mid
            .get(&(tid, mid))
            .and_then(|ui| engine.ups.get(*ui))
            .map(|up| up.mime.clone());
        assert_eq!(
            bound.as_deref(),
            Some(want),
            "{entry}: the receiver keeps its negotiated identity through bind"
        );
        assert_eq!(
            bound.as_deref(),
            Some(media.mime_type.as_str()),
            "{entry}: the row is stamped once - whatever RTP registration decides, it renames nothing \
             a reader could have seen in between"
        );
        if entry == "signal" {
            // A replacement track on the answered transceiver inherits its
            // codec order even after the old publication has gone away.
            engine.report_remote_stopped(tid, mid);
            engine.on_remote_description(tid, SdpType::Offer, replacement, 2, now);
            let info = &engine.transports[&tid].remote_info[&mid];
            assert_eq!(info.msid_track_id, "replacement-audio");
            assert_eq!(info.preferred_mime, Some("audio/red"));
        }
        eprintln!(
            "witness audio_identity: entry={entry} one_shot={one_shot} published_mime={} \
             red_pts={:?} answer_first_pt={first_pt} first_encoding={encoding} bound_mime={bound:?}",
            media.mime_type,
            engine.transports[&tid].remote_red_pts.get(&mid),
        );
    }
}

/// A published audio track's identity is the codec its receiver prefers, never the payload type of
/// the packet that announced it. `onMediaTrack` reads `rtpReceiver.GetParameters().Codecs[0]` for
/// every audio section (`participant.go:2405-2415`, `fromSdp = true`) and hands that codec to
/// `sfu.NewTrackRemoteFromSdp` (`participant.go:2425`), whose `Codec()` answers with the wrapper's
/// codec rather than the one the packet carried (`pkg/sfu/track_remote.go:46-48`) - and that is what
/// `ti.MimeType` and the empty-only codec backfill are stamped from (`participant.go:3525-3529`).
/// `GetParameters()` follows the transceiver's own list (`webrtc-pion rtpreceiver.go:126`,
/// `rtptransceiver.go:74-98`), so the `SetCodecPreferences` write at the end of
/// `configureReceiverCodecs` (`transport.go:3377`) is the only thing that moves an audio identity, and
/// the receiver's order is reflected in the publisher answer.
///
/// SPEC-0077 C368-i read the same oracle figures the other way and stamped the audio identity from the
/// authenticated payload type, which is why the paired C368-k run reported `audio/opus` on the
/// livekit-client legs where the oracle reported `audio/red`: a browser protects its first audio packet
/// at the primary payload type, so the promotion is invisible on the wire. The arms below separate the
/// two figures - only the receiver's preference moves the identity, only the packet moves the reported
/// payload type - and each arm is the case the other would let pass on a guess.
#[test]
fn published_audio_identity_is_the_receivers_first_codec_not_the_arriving_payload_type() {
    use crate::net::Datagram;
    use rtc_core::media_api::{MediaCommand, PublicationRegistration, PublishedTrackSpec};
    use rtc_core::model::{TrackCodec, TrackKind, TrackSource};
    use str0m::format::Codec;
    use str0m::net::{Protocol, Receive};
    use str0m::rtp::RtpWrite;
    use str0m::{Candidate, Input, Output};

    for (promoted, wire_red) in [(true, false), (false, true)] {
        let start = Instant::now();
        let mut engine = engine(start);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "audio/red".into(),
            fmtp_line: String::new(),
        });
        let packets = PacketQueue::default();
        engine.out = Box::new(packets.clone());
        let tid = transport(&mut engine, PcRole::Publisher, start);
        let server_addr: std::net::SocketAddr = "127.0.0.1:9491".parse().unwrap();
        let peer_addr: std::net::SocketAddr = "127.0.0.1:9492".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        // Both paths know the track before negotiation. Explicitly disable
        // promotion for the Opus receiver that gets a RED packet.
        t.spec.one_shot = !promoted;
        let sid = TrackSid::from("TR_receiver_codec_identity");
        engine.handle_command(
            MediaCommand::ExpectTrack {
                transport: tid,
                track: PublishedTrackSpec {
                    dimensions: (0, 0),
                    backup_codec_policy: Default::default(),
                    sid: sid.clone(),
                    kind: TrackKind::Audio,
                    source: TrackSource::Microphone,
                    cid: "wire-audio".into(),
                    layers: vec![],
                    codecs: vec![TrackCodec {
                        cid: "wire-audio".into(),
                        ..Default::default()
                    }],
                    stereo: false,
                    disable_dtx: true,
                    disable_red: !promoted,
                    encrypted: false,
                    muted: false,
                },
            },
            start,
        );
        let mut peer = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_opus(true, true)
            .build(start);
        peer.add_local_candidate(Candidate::host(peer_addr, "udp").unwrap());
        let announced = offer(&mut engine, &mut peer, tid, start, |change| {
            change.add_media(
                MediaKind::Audio,
                Direction::SendOnly,
                Some("wire-stream".into()),
                Some("wire-audio".into()),
                None,
            );
        });
        let first_pt = announced.iter().find_map(|event| match event {
            MediaEvent::LocalDescription { sdp, .. } => sdp
                .lines()
                .find(|line| line.starts_with("m=audio "))?
                .split_whitespace()
                .nth(3),
            _ => None,
        });
        assert_eq!(first_pt, Some(if promoted { "63" } else { "111" }));
        let mid = published_mid(&announced);
        assert!(
            announced.iter().any(|e| matches!(
                e,
                MediaEvent::RemoteMediaAdded(m) if m.registration == PublicationRegistration::SdpReceiver
            )),
            "the declared audio section announces an SDP receiver"
        );
        engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
        // Both arms negotiate the chain type, so the two cases differ only in what the receiver was
        // told to prefer and what the peer puts on the wire. Without these sightings a vacuous session
        // would let either arm pass.
        assert_eq!(
            engine.transports[&tid].remote_red_pts.get(&mid),
            Some(&vec![63]),
            "promoted={promoted}: the peer named an RFC 2198 type on this m-line"
        );
        let folded = engine.transports[&tid]
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|p| p.spec().codec == Codec::Opus)
            .and_then(|p| p.red())
            .is_some_and(|pt| *pt == 63);
        assert!(
            folded,
            "promoted={promoted}: the negotiated Opus payload params carry the chain type str0m folds \
             onto them"
        );
        assert_eq!(
            engine.transports[&tid]
                .remote_info
                .get(&mid)
                .map(|info| info.preferred_mime == Some("audio/red")),
            Some(promoted),
            "promoted={promoted}: the figure the identity is read from is the receiver's preference"
        );
        let bound = engine
            .up_by_mid
            .get(&(tid, mid))
            .and_then(|ui| engine.ups.get(*ui))
            .map(|up| up.mime.clone());
        assert_eq!(
            bound.as_deref(),
            Some(if promoted { "audio/red" } else { "audio/opus" }),
            "promoted={promoted}: bind names the publication by its receiver, which is the figure a \
             later packet must not revise"
        );

        let mut sent = false;
        let mut registered: Vec<(String, u8)> = vec![];
        let mut started = None;
        for tick in 0..2000u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
            if peer.is_connected() && !sent {
                let mut opus_pt = None;
                let mut red_pt = None;
                for p in peer.writer(mid).unwrap().payload_params() {
                    if p.spec().codec == Codec::Opus {
                        opus_pt = Some(p.pt());
                        red_pt = p.red();
                    }
                }
                let opus_pt = opus_pt.expect("the answer negotiates Opus");
                let red_pt =
                    red_pt.expect("the answer folds the chain type onto the published codec");
                let mut direct = peer.direct_api();
                let stream = direct
                    .stream_tx_by_mid(mid, None)
                    .expect("the published audio m-line has a sender stream");
                let seq = stream.next_seq_no();
                // The chain arm writes a genuine RFC 2198 block; the primary arm writes a bare Opus
                // frame, which is what a browser's first audio packet is on either entry.
                let (pt, payload) = if wire_red {
                    (red_pt, published_red_chain(0))
                } else {
                    (opus_pt, opus_frame(0))
                };
                stream.write_rtp(RtpWrite::new(pt, seq, 960, now, payload));
                sent = true;
            }
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(packet) => engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: peer_addr,
                        destination: server_addr,
                        data: &packet.contents,
                        received_at: now,
                    }),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            engine.handle_timeout(now);
            for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
                peer.handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
                ))
                .unwrap();
            }
            let mut events = vec![];
            engine.drain_events(&mut events);
            for event in events {
                if let MediaEvent::TrackMediaStarted {
                    track_sid,
                    mime_type,
                    ..
                } = &event
                {
                    assert_eq!(track_sid, &sid);
                    started = Some(mime_type.clone());
                }
                if let MediaEvent::PublicationRtpRegistered {
                    track_sid,
                    mime_type,
                    payload_type,
                    receiver_layers,
                    ..
                } = event
                {
                    assert_eq!(track_sid, sid);
                    assert!(
                        receiver_layers.is_none(),
                        "an audio publication has no observed-RID layer snapshot"
                    );
                    registered.push((mime_type, payload_type));
                }
            }
            if sent && !registered.is_empty() && started.is_some() {
                break;
            }
        }
        assert!(sent, "the peer must connect and protect a first packet");
        assert_eq!(
            started, bound,
            "first decoded audio must keep the negotiated receiver identity"
        );
        let ui = engine.up_by_mid[&(tid, mid)];
        assert_eq!(
            engine.codec_receivers[&sid].find(bound.as_deref().unwrap()),
            Some(ui)
        );
        let want = (
            if promoted { "audio/red" } else { "audio/opus" }.to_string(),
            if wire_red { 63u8 } else { 111u8 },
        );
        assert_eq!(
            registered,
            vec![want.clone()],
            "promoted={promoted}, wire_red={wire_red}: the identity comes from the receiver and the \
             payload type from the packet, so neither arm may borrow the other's figure"
        );
        let proof = engine.transports[&tid]
            .publication_rtp
            .get(&mid)
            .map(|p| (p.mime.clone(), p.payload_type));
        assert_eq!(
            proof,
            Some(want.clone()),
            "promoted={promoted}, wire_red={wire_red}: the stored proof must agree with the event it \
             replays on bind"
        );
        eprintln!(
            "witness receiver_codec_identity: promoted={promoted} wire_red={wire_red} \
             registered={:?} stored_proof={:?} bound_mime={bound:?} red_pts={:?} folded_chain_type={}",
            registered,
            proof,
            engine.transports[&tid].remote_red_pts.get(&mid),
            folded,
        );
    }
}

/// Actual ICE/DTLS/SRTP first-packet producer: a video fragment with no marker
/// cannot complete a MediaData frame, but must establish the negotiated codec.
#[test]
fn publication_first_authenticated_primary_rtp_proof_does_not_require_complete_frame() {
    use crate::net::Datagram;
    use rtc_core::media_api::PublicationRegistration;
    use str0m::format::Codec;
    use str0m::net::{Protocol, Receive};
    use str0m::rtp::RtpWrite;
    use str0m::{Candidate, Input, Output};
    for bind_before_packet in [true, false] {
        let start = Instant::now();
        let mut engine = engine(start);
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/VP8".into(),
            fmtp_line: String::new(),
        });
        let packets = RoutedPacketQueue::default();
        engine.out = Box::new(packets.clone());
        let tid = transport(&mut engine, PcRole::Publisher, start);
        let server_addr = "127.0.0.1:9481".parse().unwrap();
        let peer_addr = "127.0.0.1:9482".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        let mut peer = client(start);
        peer.add_local_candidate(Candidate::host(peer_addr, "udp").unwrap());
        let announced = offer(&mut engine, &mut peer, tid, start, |api| {
            api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        });
        let mid = published_mid(&announced);
        assert!(announced.iter().any(|e|matches!(e,MediaEvent::RemoteMediaAdded(m)if m.registration==PublicationRegistration::SdpReceiver)));
        let sid = TrackSid::from("TR_first_primary_packet");
        if bind_before_packet {
            engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
        }
        let mut bound = bind_before_packet;
        let mut sent = false;
        let mut registration = 0;
        let mut complete_frames = 0;
        for tick in 0..2000u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
            if peer.is_connected() && !sent {
                let pt = peer
                    .writer(mid)
                    .unwrap()
                    .payload_params()
                    .find(|p| p.spec().codec == Codec::Vp8)
                    .unwrap()
                    .pt();
                // Valid start fragment, deliberately missing marker/end of frame.
                peer.direct_api()
                    .stream_tx_by_mid(mid, None)
                    .unwrap()
                    .write_rtp(
                        RtpWrite::new(pt, 1.into(), 90_000, now, vec![0x10, 0, 0, 0x9d, 1, 0x2a])
                            .marker(false),
                    );
                sent = true;
            }
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(packet) => engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: peer_addr,
                        destination: server_addr,
                        data: &packet.contents,
                        received_at: now,
                    }),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            engine.handle_timeout(now);
            let outgoing: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
            for (destination, bytes) in outgoing {
                assert_eq!(destination, peer_addr);
                peer.handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
                ))
                .unwrap();
            }
            if !bound && !engine.transports[&tid].publication_rtp.is_empty() {
                engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
                bound = true;
            }
            let mut events = vec![];
            engine.drain_events(&mut events);
            for event in events {
                match event {
                    MediaEvent::PublicationRtpRegistered {
                        participant,
                        transport,
                        track_sid,
                        mime_type,
                        payload_type,
                        receiver_layers,
                    } => {
                        let primary = *peer.direct_api().stream_tx_by_mid(mid, None).unwrap().ssrc();
                        let layers = receiver_layers.expect("first packet must identify layer zero");
                        let base = layers.iter().find(|l| l.spatial_layer == 0).unwrap();
                        assert_eq!(base.ssrc, primary);
                        assert_eq!(base.repair_ssrc, 0);
                        assert_eq!(participant.as_str(), "PA_test");
                        assert_eq!(transport, tid);
                        assert_eq!(track_sid, sid);
                        assert_eq!(mime_type, "video/VP8");
                        assert_ne!(payload_type, 0);
                        registration += 1;
                    }
                    MediaEvent::TrackMediaStarted { .. } => complete_frames += 1,
                    _ => {}
                }
            }
        }
        assert!(
            sent,
            "actual native peers must connect and send protected RTP"
        );
        assert!(
            bound,
            "packet-before-BindTrack must replay its same-CID proof"
        );
        assert_eq!(registration, 1, "first packet registers exactly once");
        assert_eq!(
            complete_frames, 0,
            "registration cannot depend on a complete frame"
        );
        assert_eq!(engine.transports[&tid].publication_rtp.len(), 1);
        engine.unpublish(&sid, start + Duration::from_secs(2));
        assert!(
            engine.transports[&tid].publication_rtp.is_empty(),
            "unpublish must remove prior generation proof"
        );
    }
}

/// Actual encrypted old primary RTP held in the network across a same-MID,
/// new-CID/new-SSRC publication. The held sequence is never delivered before
/// rebind, so anti-replay cannot accidentally make the negative case pass.
fn publication_generation_case(deliver_old: bool, complete: bool) {
    use crate::net::Datagram;
    use str0m::format::Codec;
    use str0m::net::{Protocol, Receive};
    use str0m::rtp::{RtpWrite, Ssrc};
    use str0m::{Candidate, Input, Output};
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/VP8".into(),
        fmtp_line: String::new(),
    });
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let server_addr = "127.0.0.1:9581".parse().unwrap();
    let peer_addr = "127.0.0.1:9582".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut peer = client(start);
    peer.add_local_candidate(Candidate::host(peer_addr, "udp").unwrap());
    let announced = offer(&mut engine, &mut peer, tid, start, |api| {
        api.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("CID_old_generation".into()),
            None,
        );
    });
    let mid = published_mid(&announced);
    let old_sid = TrackSid::from("TR_old_generation");
    engine.bind_track(tid, &mid.to_string(), old_sid.clone(), start);
    let pt = peer
        .writer(mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Vp8)
        .unwrap()
        .pt();
    let old_ssrc = peer
        .direct_api()
        .stream_tx_by_mid(mid, None)
        .unwrap()
        .ssrc();
    let mut held_old = None;
    let mut sent = false;
    let mut now = start;
    for tick in 0..10000u64 {
        now = start + Duration::from_millis(tick);
        peer.handle_input(Input::Timeout(now)).unwrap();
        if peer.is_connected() && !sent {
            peer.direct_api()
                .stream_tx_by_mid(mid, None)
                .unwrap()
                .write_rtp(
                    RtpWrite::new(pt, 1.into(), 90_000, now, vec![0x10, 0, 0, 0, 0x9d, 1, 0x2a, 192, 3, 28, 2])
                        .marker(complete),
                );
            sent = true;
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(packet) => {
                    let bytes = packet.contents.to_vec();
                    let is_held = bytes.len() >= 12
                        && (128..192).contains(&bytes[0])
                        && bytes[1] & 127 == *pt
                        && u32::from_be_bytes(bytes[8..12].try_into().unwrap()) == *old_ssrc
                        && u16::from_be_bytes(bytes[2..4].try_into().unwrap()) == 1;
                    if is_held {
                        assert!(held_old.is_none());
                        held_old = Some(bytes);
                    } else {
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: peer_addr,
                            destination: server_addr,
                            data: &bytes,
                            received_at: now,
                        });
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        for (destination, bytes) in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            assert_eq!(destination, peer_addr);
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
            ))
            .unwrap();
        }
        if held_old.is_some() && peer.is_connected() && engine.transports[&tid].rtc.is_connected() {
            break;
        }
    }
    assert!(
        sent && held_old.is_some(),
        "real ICE/DTLS pair must produce held SRTP"
    );
    assert!(
        peer.is_connected(),
        "publisher native peer connected before rebind"
    );
    assert!(
        engine.transports[&tid].rtc.is_connected(),
        "receiver native peer connected before rebind"
    );
    assert!(
        engine.transports[&tid].publication_rtp.is_empty(),
        "held packet was never delivered"
    );
    engine.unpublish(&old_sid, now);
    engine.run(now);
    // An actual inactive offer does not remove native old stream state today.
    offer(&mut engine, &mut peer, tid, now, |api| {
        api.set_direction(mid, Direction::Inactive)
    });
    engine.run(now);
    peer.direct_api().remove_stream_tx(old_ssrc);
    let new_ssrc = Ssrc::from(if *old_ssrc == 0x5566_7788 {
        0x5566_7789u32
    } else {
        0x5566_7788u32
    });
    peer.direct_api()
        .declare_stream_tx(new_ssrc, None, mid, None);
    let mut change = peer.sdp_api();
    change.set_direction(mid, Direction::SendOnly);
    let (new_offer, pending) = change.apply().expect("actual new-source SDP offer");
    // Track IDs exist in signaling, not SRTP. The peer's real new transmit SSRC
    // is declared above; only its logical MSID label is changed in test SDP.
    let sdp = new_offer
        .to_sdp_string()
        .replace("CID_old_generation", "CID_new_generation");
    assert!(sdp.contains("CID_new_generation"));
    assert!(
        sdp.lines()
            .any(|line| line.starts_with(&format!("a=ssrc:{} ", *new_ssrc))),
        "new primary SSRC must be advertised in actual offer"
    );
    engine.on_remote_description(tid, SdpType::Offer, sdp, 2, now);
    engine.run(now);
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
        .expect("actual rebound answer");
    peer.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(&answer).unwrap())
        .unwrap();
    assert_eq!(
        engine.transports[&tid].remote_info[&mid].msid_track_id,
        "CID_new_generation"
    );
    assert_eq!(
        peer.media(mid).unwrap().direction(),
        Direction::SendOnly,
        "publisher direction after actual answer"
    );
    assert_eq!(
        engine.transports[&tid].rtc.media(mid).unwrap().direction(),
        Direction::RecvOnly,
        "receiver direction after actual offer"
    );
    assert!(
        peer.is_connected() && engine.transports[&tid].rtc.is_connected(),
        "renegotiation preserves actual connected pair"
    );
    let current_pt = peer
        .writer(mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Vp8)
        .unwrap()
        .pt();
    let selected_ssrc = peer
        .direct_api()
        .stream_tx_by_mid(mid, None)
        .unwrap()
        .ssrc();
    assert_eq!(
        selected_ssrc, new_ssrc,
        "MID lookup must select exact new sender"
    );
    assert!(
        engine.transports[&tid]
            .rtc
            .codec_config()
            .params()
            .iter()
            .any(|p| p.pt() == current_pt && p.spec().codec == Codec::Vp8),
        "receiver recognizes newly negotiated VP8 PT"
    );
    assert_eq!(
        engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .rtc
            .direct_api()
            .stream_rx(&new_ssrc)
            .unwrap()
            .mid(),
        mid,
        "new advertised primary RX maps to current MID before RTP"
    );
    eprintln!(
        "generation preflight: peer_connected={} receiver_connected={} old_pt={} current_pt={} exact_sender_selected=true new_rx_mapped=true",
        peer.is_connected(),
        engine.transports[&tid].rtc.is_connected(),
        *pt,
        *current_pt
    );
    let new_sid = TrackSid::from("TR_new_generation");
    engine.bind_track(tid, &mid.to_string(), new_sid.clone(), now);
    engine.run(now);
    let mut discard = Vec::new();
    engine.drain_events(&mut discard);
    let stale = held_old.unwrap();
    let before = engine.transports[&tid].rtc.media_traffic_stats().packets_in;
    assert_eq!(u32::from_be_bytes(stale[8..12].try_into().unwrap()), *old_ssrc);
    let old_timestamp = u32::from_be_bytes(stale[4..8].try_into().unwrap());
    assert_eq!(old_timestamp, 90_000);
    now += Duration::from_millis(1);
    if deliver_old {
        engine.handle_datagram(Datagram {
            transport: tid,
            proto: Proto::Udp,
            source: peer_addr,
            destination: server_addr,
            data: &stale,
            received_at: now,
        });
    }
    engine.handle_timeout(now);
    let mut stale_events = Vec::new();
    engine.drain_events(&mut stale_events);
    // Transport counts authenticated packets before source admission. Reading
    // StreamRx::last_time as proof would require a retired source to update
    // the media clock of the replacement publication.
    let after = engine.transports[&tid].rtc.media_traffic_stats().packets_in;
    assert_eq!(after - before, u64::from(deliver_old));
    assert_eq!(
        engine.transports.get_mut(&tid).unwrap().rtc.direct_api()
            .stream_rx(&old_ssrc).and_then(|stream| stream.last_time()),
        None,
        "a stale authenticated packet must not advance the retired media clock"
    );
    assert!(
        !stale_events.iter().any(
            |e| matches!(e,MediaEvent::PublicationRtpRegistered{track_sid,..}if track_sid==&new_sid)
        ),
        "old generation's first-delivery authenticated SSRC must not prove new CID/TrackSID"
    );
    assert!(
        engine.transports[&tid].publication_rtp.is_empty(),
        "old authenticated packet must not be cached under new CID"
    );
    let ui = engine.up_by_mid[&(tid, mid)];
    assert!(!engine.ups.get(ui).unwrap().started, "stale frame started the new track");
    // A fix cannot suppress all same-MID publications: actual new-source SRTP
    // must still produce the one current-generation proof without full frame.
    let mut registered = 0;
    let mut new_sent = false;
    let mut new_protected_output = 0;
    let mut other_output = 0;
    for tick in 1..3201u64 {
        let at = now + Duration::from_millis(tick);
        peer.handle_input(Input::Timeout(at)).unwrap();
        // Let the one-second stats poll run with only the retired SSRC.
        if tick == 1200 {
            assert_eq!(engine.receiver_traffic.test_bound_sources(), (0, None),
                "retired SSRC must not start accounting against the new receiver");
            assert!(engine.ups.get(ui).unwrap().ingress_packets.is_empty(),
                "a late packet from the retired source seeded the new quality window");
        }
        if !new_sent && tick >= 1200 {
            peer.direct_api().stream_tx(&new_ssrc).unwrap().write_rtp(
                RtpWrite::new(
                    current_pt,
                    1.into(),
                    180_000,
                    at,
                    vec![0x10, 0, 0, 0, 0x9d, 1, 0x2a, 192, 3, 28, 2],
                )
                .marker(complete),
            );
            new_sent = true;
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(packet) => {
                    let bytes = &packet.contents;
                    let is_new = bytes.len() >= 12
                        && (128..192).contains(&bytes[0])
                        && bytes[1] & 127 == *current_pt
                        && u32::from_be_bytes(bytes[8..12].try_into().unwrap()) == *new_ssrc
                        && u16::from_be_bytes(bytes[2..4].try_into().unwrap()) == 1;
                    if is_new {
                        new_protected_output += 1;
                    } else {
                        other_output += 1;
                    }
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: peer_addr,
                        destination: server_addr,
                        data: bytes,
                        received_at: at,
                    });
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(at);
        for (destination, bytes) in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            assert_eq!(destination, peer_addr);
            peer.handle_input(Input::Receive(
                at,
                Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
            ))
            .unwrap();
        }
        let mut events = Vec::new();
        engine.drain_events(&mut events);
        registered+=events.iter().filter(|e|matches!(e,MediaEvent::PublicationRtpRegistered{track_sid,..}if track_sid==&new_sid)).count();
        if registered > 0 && !engine.ups.get(ui).unwrap().ingress_packets.is_empty() {
            break;
        }
    }
    let source = engine.transports.get_mut(&tid).unwrap().rtc.direct_api()
        .stream_rx(&new_ssrc).unwrap().receive_source_id();
    let windows = &engine.ups.get(ui).unwrap().ingress_packets;
    assert_eq!(windows.len(), 1);
    assert_eq!(windows[0].source_and_span(), (source, 1));
    assert_eq!(engine.receiver_traffic.test_bound_sources(), (1, Some(source)));
    eprintln!(
        "generation completion: write_queued={} new_protected_output={} other_output={} peer_connected={} receiver_connected={} current_proof_cached={}",
        new_sent,
        new_protected_output,
        other_output,
        peer.is_connected(),
        engine.transports[&tid].rtc.is_connected(),
        !engine.transports[&tid].publication_rtp.is_empty()
    );
    assert_eq!(engine.ups.get(ui).unwrap().started, complete);
    assert!(new_sent, "positive test queued actual new-source packet");
    assert!(
        new_protected_output > 0,
        "positive control must actually emit new-source SRTP, not merely enqueue write_rtp"
    );
    assert_eq!(
        registered, 1,
        "new native primary source must still register exactly once"
    );
}

#[test]
fn publication_generation_delayed_source_does_not_register_rebound_track() {
    publication_generation_case(true, false);
}
#[test]
fn publication_generation_new_source_registers_without_delayed_packet() {
    publication_generation_case(false, false);
}

#[test]
fn publication_generation_delayed_complete_frame_cannot_start_rebound_track() {
    publication_generation_case(true, true);
}

// Physical protocol tests plus the real Room consumer. No fabricated fatal events.
mod f93_closed_write {
    use super::*;
    use rtc_core::config::RoomPolicy;
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::ids::*;
    use rtc_core::media_api::MediaCommand;
    use rtc_core::model::*;
    use rtc_core::permission::{Grants, VideoGrant};
    use rtc_core::room::{Effect as RoomEffect, Room};
    use rtc_core::session::*;
    use std::collections::BTreeMap;
    pub(super) struct F93Drop;
    impl DataHandler for F93Drop {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            DataVerdict::Drop
        }
    }
    pub(super) fn f93_policy() -> RoomPolicy {
        RoomPolicy {
            dynacast_pause_delay: Duration::from_secs(5),
            transport_fallback: Default::default(),
            enabled_codecs: vec![
                CodecSpec {
                    mime: "audio/opus".into(),
                    fmtp_line: String::new(),
                },
                CodecSpec {
                    mime: "video/VP8".into(),
                    fmtp_line: String::new(),
                },
                CodecSpec {
                    mime: "video/rtx".into(),
                    fmtp_line: String::new(),
                },
            ],
            max_participants: 0,
            empty_timeout: Duration::from_secs(300),
            departure_timeout: Duration::from_secs(20),
            enable_remote_unmute: false,
            playout_delay: None,
            enable_data_tracks: true,
            enable_participant_data_blob: false,
            max_data_track_custom_encoding_length: 32,
            max_data_tracks_per_participant: 20,
            max_data_blob_key_length: 256,
            max_data_blob_size: 64000,
            sync_streams: false,
            enable_full_room_in_webhooks: false,
            update_batch_target_size: 128 << 10,
            subscription_limit_video: None,
            subscription_limit_audio: None,
            max_participant_name_length: 256,
            max_metadata_size: Some(512 << 10),
            max_attributes_size: Some(64 << 10),
            max_lk_attributes_size: Some(2 << 10),
            use_ice_lite: false,
            enable_warp: false,
            allow_pause: false,
            reconnect_on_publication_error: false,
            reconnect_on_subscription_error: false,
            reconnect_on_data_channel_error: false,
            region: String::new(),
        }
    }

    pub(super) fn f93_params(identity: &str, protocol: i32, single_pc: bool) -> JoinParams {
        JoinParams {
            room: RoomKey::new(ProjectId::local(), "r1"),
            grants: Grants {
                identity: identity.into(),
                video: VideoGrant {
                    room_join: true,
                    room: "r1".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            identity: identity.into(),
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::new(),
            client: ClientMeta {
                sdk: SdkKind::Js,
                protocol,
                ..Default::default()
            },
            capabilities: ClientCapabilities {
                video_publication_requires_rtp: false,
                codec_switch_requires_renegotiation: false,
                incomplete_rtcp_sender_reports: false,
                ice_tcp: true,
                one_shot: false,
                subscriber_primary: true,
                speaker_changed: true,
                connection_quality: true,
                ice_lite: true,
                unpublish: true,
                fast_start: true,
                disconnected_update: true,
                sync_stream_id: true,
                disable_playout_delay_for_sync: false,
                connection_quality_lost: true,
                identity_based_reconnection: true,
                regions_in_leave: true,
                non_error_signal_response: true,
                request_response: true,
                audio_red: true,
                suppress_reconnect_response: false,
                ignores_answer_codec_order: false,
            },
            auto_subscribe: true,
            auto_subscribe_data_track: false,
            adaptive_stream: false,
            single_pc,
            disable_ice_lite: false,
            subscriber_allow_pause: None,
            reconnect: false,
            reconnect_reason: 0,
            candidate_protocol: Default::default(),
            last_pong_timestamp: 0,
            participant_sid: None,
            add_tracks: vec![],
            publisher_offer: None,
        }
    }

    #[test]
    fn public_joining_reliable_messages_replay_only_after_real_ice_dtls_both_channels() {
        use crate::net::Datagram;
        use str0m::net::{Protocol, Receive};
        use str0m::{Candidate, Event, Input, Output};
        let start = Instant::now();
        let mut room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            std::sync::Arc::new(f93_policy()),
            std::sync::Arc::new(F93Drop),
            &Default::default(),
            start,
        );
        room.take_effects();
        let joined = room
            .join(f93_params("joining-wire", 17, true), start)
            .unwrap();
        let spec = room
            .take_effects()
            .into_iter()
            .find_map(|e| match e {
                RoomEffect::Media(MediaCommand::CreateTransport(s)) => Some(s),
                _ => None,
            })
            .unwrap();
        let tid = spec.id;
        let mut engine = engine(start);
        let packets = PacketQueue::default();
        engine.out = Box::new(packets.clone());
        engine.create_transport(spec, IceCredentials::random(), vec![], start);
        // Original public API, invoked before any transport/channel exists. Two
        // encoded-byte-equivalent messages exactly fill source100000 budget.
        room.api_send_data(DataKind::Reliable, vec![1; 50_000], &[], &[]);
        room.api_send_data(DataKind::Reliable, vec![2; 50_000], &[], &[]);
        room.api_send_data(DataKind::Reliable, vec![3], &[], &[]);
        room.api_send_data(DataKind::Lossy, vec![9], &[], &[]);
        assert!(
            room.take_effects().is_empty(),
            "joining data is not prematurely written or signalled"
        );
        let server_addr = "127.0.0.1:9171".parse().unwrap();
        let client_addr = "127.0.0.1:9172".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        let mut peer = client(start);
        peer.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
        let mut reliable = None;
        offer(&mut engine, &mut peer, tid, start, |change| {
            reliable = Some(change.add_channel("_reliable".into()));
        });
        let reliable = reliable.unwrap();
        let mut delivered = Vec::new();
        let mut lossy = None;
        for tick in 0..10000_u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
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
                    Output::Event(Event::ChannelData(d)) => {
                        assert_eq!(d.id, reliable);
                        delivered.push(d.data);
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            engine.handle_timeout(now);
            engine.run(now);
            if lossy.is_none()
                && tick >= 1000
                && engine.transports[&tid].connected
                && engine.transports[&tid]
                    .channel_for(DataKind::Reliable)
                    .is_some()
            {
                assert!(
                    delivered.is_empty(),
                    "ACTIVE plus one actual reliable writer is not source fully-established"
                );
                lossy = Some(peer.direct_api().create_data_channel(
                    str0m::channel::ChannelConfig {
                        label: "_lossy".into(),
                        ordered: false,
                        reliability: str0m::channel::Reliability::MaxRetransmits { retransmits: 0 },
                        ..Default::default()
                    },
                ));
            }
            let mut events = Vec::new();
            engine.drain_events(&mut events);
            // Only actual engine events cross the owner seam. No fabricated
            // TransportConnected/DataChannelReady event makes this test pass.
            for event in events {
                room.handle_media_event(event, now);
            }
            for effect in room.take_effects() {
                if let RoomEffect::Media(command) = effect {
                    engine.handle_command(command, now);
                }
            }
            // Own the datagrams before returning traffic to engine/PacketQueue.
            // A100k source burst must not fill the peer DTLS receive queue while
            // the fixture refuses to poll its real decrypted application/ACK output.
            let server_packets = {
                let mut q = packets.0.lock().unwrap();
                q.drain(..).collect::<Vec<_>>()
            };
            for bytes in server_packets {
                peer.handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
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
                        Output::Event(Event::ChannelData(d)) => {
                            assert_eq!(d.id, reliable);
                            delivered.push(d.data);
                        }
                        Output::Timeout(_) => break,
                        _ => {}
                    }
                }
            }
            if delivered.len() >= 2 {
                assert_eq!(delivered, vec![vec![1; 50_000], vec![2; 50_000]]);
                // Another actual second of pumping must not produce overflow,
                // joining lossy, or a second replay. Continue to the original bound.
                if tick > 3000 {
                    assert!(lossy.is_some());
                    assert_eq!(joined.sid, engine.transports[&tid].spec.participant);
                    return;
                }
            }
        }
        panic!(
            "public joining replay missing: received={} (no timeout relaxation)",
            delivered.len()
        );
    }

    fn half_ready_failed_resume_case(reason: i32) {
        use crate::net::Datagram;
        use str0m::net::{Protocol, Receive};
        use str0m::{Candidate, Event, Input, Output};
        let start = Instant::now();
        // This link has only UDP sockets. Advertising a TCP listener would
        // cause a failed resume to filter out the only available candidate.
        let mut policy = f93_policy();
        policy.transport_fallback.node_tcp = false;
        let mut room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            std::sync::Arc::new(policy),
            std::sync::Arc::new(F93Drop),
            &Default::default(),
            start,
        );
        room.take_effects();
        let joined = room
            .join(f93_params("joining-wire", 17, true), start)
            .unwrap();
        let spec = room
            .take_effects()
            .into_iter()
            .find_map(|e| match e {
                RoomEffect::Media(MediaCommand::CreateTransport(s)) => Some(s),
                _ => None,
            })
            .unwrap();
        let tid = spec.id;
        let mut engine = engine(start);
        let packets = PacketQueue::default();
        engine.out = Box::new(packets.clone());
        engine.create_transport(spec, IceCredentials::random(), vec![], start);
        // Original public API, invoked before any transport/channel exists. Two
        // encoded-byte-equivalent messages exactly fill source100000 budget.
        room.api_send_data(DataKind::Reliable, vec![1; 50_000], &[], &[]);
        room.api_send_data(DataKind::Reliable, vec![2; 50_000], &[], &[]);
        room.api_send_data(DataKind::Reliable, vec![3], &[], &[]);
        room.api_send_data(DataKind::Lossy, vec![9], &[], &[]);
        assert!(
            room.take_effects().is_empty(),
            "joining data is not prematurely written or signalled"
        );
        let server_addr = "127.0.0.1:9171".parse().unwrap();
        let client_addr = "127.0.0.1:9172".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        let mut peer = client(start);
        peer.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
        let mut reliable = None;
        offer(&mut engine, &mut peer, tid, start, |change| {
            reliable = Some(change.add_channel("_reliable".into()));
        });
        let reliable = reliable.unwrap();
        let mut delivered = Vec::new();
        let mut lossy = None;
        let mut restarted = false;
        let mut late_writer_proved = false;
        for tick in 0..10000_u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(p) => {
                        let stun = p.contents.len() >= 20
                            && p.contents[0] < 4
                            && p.contents[4..8] == [0x21, 0x12, 0xa4, 0x42];
                        if !(restarted && tick < 2500 && stun) {
                            engine.handle_datagram(Datagram {
                                transport: tid,
                                proto: Proto::Udp,
                                source: client_addr,
                                destination: server_addr,
                                data: &p.contents,
                                received_at: now,
                            });
                        }
                    }
                    Output::Event(Event::ChannelData(d)) => {
                        assert_eq!(d.id, reliable);
                        delivered.push(d.data);
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            engine.handle_timeout(now);
            engine.run(now);
            if !restarted
                && tick >= 1000
                && engine.transports[&tid].connected
                && engine.transports[&tid]
                    .channel_for(DataKind::Reliable)
                    .is_some()
            {
                assert!(delivered.is_empty(), "half-ready queue has not replayed");
                let mut resumed = f93_params("joining-wire", 17, true);
                resumed.reconnect = true;
                resumed.reconnect_reason = reason;
                resumed.participant_sid = Some(joined.sid.clone());
                assert_eq!(room.join(resumed, now).unwrap().sid, joined.sid);
                for effect in room.take_effects() {
                    if let RoomEffect::Media(command) = effect {
                        engine.handle_command(command, now);
                    }
                }
                let restart = offer(&mut engine, &mut peer, tid, now, |change| {
                    change.ice_restart(true);
                });
                // The restart answer can omit candidates. Deliver the server's
                // new-generation trickle before withholding STUN on the link.
                for event in restart {
                    if let MediaEvent::LocalCandidate { candidate, .. } = event {
                        peer.add_remote_candidate(
                            Candidate::from_sdp_string(&candidate.candidate).unwrap(),
                        );
                    }
                }
                assert!(peer.remote_candidates().any(|c| c.addr() == server_addr));
                restarted = true;
                lossy = Some(peer.direct_api().create_data_channel(
                    str0m::channel::ChannelConfig {
                        label: "_lossy".into(),
                        ordered: false,
                        reliability: str0m::channel::Reliability::MaxRetransmits { retransmits: 0 },
                        ..Default::default()
                    },
                ));
            }
            if restarted && tick == 2400 {
                assert!(
                    engine.transports[&tid]
                        .channel_for(DataKind::Lossy)
                        .is_some(),
                    "real late DCEP must actually open before releasing restart STUN; otherwise fixture premise failed"
                );
                assert!(
                    !engine.transports[&tid].rtc.is_connected(),
                    "genuine restart must still lack a nominated connected pair while its STUN is withheld"
                );
                late_writer_proved = true;
                if reason == 2 {
                    assert!(
                        delivered.is_empty(),
                        "failed-reconnect reset must prevent historical Connected from authorizing late writer replay"
                    );
                }
            }
            if reason == 2 && tick == 3200 {
                assert!(
                    engine.transports[&tid].rtc.is_connected(),
                    "actual resumed ICE/DTLS connection must recover"
                );
                assert!(
                    delivered.is_empty(),
                    "source subsequent PC Connected alone does not invoke fully-established callback"
                );
                // Source invokes maybeNotifyFullyEstablished after every handled
                // actual channel OnOpen, including a permitted unlabeled channel.
                peer.direct_api()
                    .create_data_channel(str0m::channel::ChannelConfig {
                        label: "_source_readiness_observer".into(),
                        ..Default::default()
                    });
            }
            let mut events = Vec::new();
            engine.drain_events(&mut events);
            // Only actual engine events cross the owner seam. No fabricated
            // TransportConnected/DataChannelReady event makes this test pass.
            for event in events {
                room.handle_media_event(event, now);
            }
            for effect in room.take_effects() {
                if let RoomEffect::Media(command) = effect {
                    engine.handle_command(command, now);
                }
            }
            let server_packets = {
                let mut q = packets.0.lock().unwrap();
                q.drain(..).collect::<Vec<_>>()
            };
            for bytes in server_packets {
                let stun =
                    bytes.len() >= 20 && bytes[0] < 4 && bytes[4..8] == [0x21, 0x12, 0xa4, 0x42];
                if !(restarted && tick < 2500 && stun) {
                    peer.handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                    ))
                    .unwrap();
                    loop {
                        match peer.poll_output().unwrap() {
                            Output::Transmit(p) => {
                                let stun = p.contents.len() >= 20
                                    && p.contents[0] < 4
                                    && p.contents[4..8] == [0x21, 0x12, 0xa4, 0x42];
                                if !(restarted && tick < 2500 && stun) {
                                    engine.handle_datagram(Datagram {
                                        transport: tid,
                                        proto: Proto::Udp,
                                        source: client_addr,
                                        destination: server_addr,
                                        data: &p.contents,
                                        received_at: now,
                                    });
                                }
                            }
                            Output::Event(Event::ChannelData(d)) => {
                                assert_eq!(d.id, reliable);
                                delivered.push(d.data);
                            }
                            Output::Timeout(_) => break,
                            _ => {}
                        }
                    }
                }
            }
            if delivered.len() >= 2 {
                assert_eq!(delivered, vec![vec![1; 50_000], vec![2; 50_000]]);
                // Another actual second of pumping must not produce overflow,
                // joining lossy, or a second replay. Continue to the original bound.
                if tick > 3000 {
                    assert!(late_writer_proved);
                    assert!(lossy.is_some());
                    assert_eq!(joined.sid, engine.transports[&tid].spec.participant);
                    return;
                }
            }
        }
        panic!(
            "public joining replay missing: received={} (no timeout relaxation)",
            delivered.len()
        );
    }

    #[test]
    fn public_failed_resume_real_restart_late_writer_requires_new_connection() {
        half_ready_failed_resume_case(2);
    }
    #[test]
    fn public_nonfailure_resume_real_restart_does_not_reset_source_connection_history() {
        half_ready_failed_resume_case(0);
    }

    // Append to existing rtc-media/src/regression.rs in an isolated test tree only.
    // Real ICE/DTLS/SCTP engine/client exchange; no injected fatal actor event.
    fn f93_physical_remote_close(
        kind: DataKind,
        attempt_closed_write: bool,
        reopen: bool,
        reconnect: Option<bool>,
        replace_open: bool,
    ) -> (usize, usize, Option<bool>) {
        use crate::net::Datagram;
        use str0m::net::{Protocol, Receive};
        use str0m::{Candidate, Event, Input, Output};
        let start = Instant::now();
        let mut engine = engine(start);
        let packets = PacketQueue::default();
        engine.out = Box::new(packets.clone());
        let (mut actual_room, tid, participant) = if let Some(enabled) = reconnect {
            let mut policy = f93_policy();
            policy.reconnect_on_data_channel_error = enabled;
            let mut room = Room::new(
                RoomKey::new(ProjectId::local(), "r1"),
                std::sync::Arc::new(policy),
                std::sync::Arc::new(F93Drop),
                &Default::default(),
                start,
            );
            room.take_effects();
            let joined = room
                .join(f93_params("physical-owner", 17, true), start)
                .unwrap();
            let effects = room.take_effects();
            let spec = effects
                .into_iter()
                .find_map(|e| match e {
                    RoomEffect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
                    _ => None,
                })
                .expect("actual owner created a transport");
            let tid = spec.id;
            assert_eq!(spec.participant, joined.sid);
            engine.create_transport(spec, IceCredentials::random(), vec![], start);
            (Some(room), tid, joined.sid)
        } else {
            (
                None,
                transport(&mut engine, PcRole::Single, start),
                ParticipantSid::from("PA_test"),
            )
        };
        let label = match kind {
            DataKind::Reliable => "_reliable",
            DataKind::Lossy | DataKind::Unrecognized(_) => "_lossy",
        };
        let channel_config = str0m::channel::ChannelConfig {
            label: label.into(),
            ordered: kind == DataKind::Reliable,
            reliability: if kind == DataKind::Reliable {
                str0m::channel::Reliability::Reliable
            } else {
                str0m::channel::Reliability::MaxRetransmits { retransmits: 0 }
            },
            ..Default::default()
        };
        let mut room_reconnected = false;
        let server_addr = "127.0.0.1:9101".parse().unwrap();
        let client_addr = "127.0.0.1:9102".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        let mut client = client(start);
        client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
        let mut cid = None;
        offer(&mut engine, &mut client, tid, start, |change| {
            cid = Some(change.add_channel_with_config(channel_config.clone()));
            // Source ordinary primary readiness uses both labeled channels;
            // keep original closed-writer and reconnect assertions unchanged.
            change.add_channel_with_config(str0m::channel::ChannelConfig {
                label: if kind == DataKind::Reliable {
                    "_lossy"
                } else {
                    "_reliable"
                }
                .into(),
                ordered: kind != DataKind::Reliable,
                reliability: if kind == DataKind::Reliable {
                    str0m::channel::Reliability::MaxRetransmits { retransmits: 0 }
                } else {
                    str0m::channel::Reliability::Reliable
                },
                ..Default::default()
            });
        });
        let cid = cid.unwrap();
        engine.send_data(&participant, kind, b"before-established");
        let mut pre = Vec::new();
        engine.drain_events(&mut pre);
        assert!(
            !pre.iter()
                .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
            "never-open is not closed-write"
        );
        let mut delivered = false;
        let mut close_requested = false;
        let mut peer_closed = false;
        let mut server_had_channel = false;
        let mut closed_at = None;
        let mut sent_after_close = false;
        let mut fatal = 0usize;
        let mut sent_preclose = false;
        let mut actual_server_channel = None;
        let mut new_channel = None;
        let mut sent_new = false;
        let mut received_new = false;
        // Upstream Pion has no aggregate SCTP queue cap for ordinary writes, so
        // the oversized (> str0m default buffered amount, < negotiated
        // max-message-size) API message is really transmitted and delivered.
        let mut oversized_delivered = false;
        let oversized_len = Rtc::builder().sctp_max_buffered_amount() + 1;
        // Fixture fairness: the peer's decrypted output/ACKs are drained after
        // each datagram so a large burst cannot overflow its DTLS receive queue.
        macro_rules! pump_client {
            ($now:expr) => {
                loop {
                    match client.poll_output().unwrap() {
                        Output::Transmit(p) => engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: client_addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: $now,
                        }),
                        Output::Event(Event::ChannelData(d)) => {
                            if d.id == cid && d.data.len() == oversized_len {
                                assert!(d.data.iter().all(|b| *b == 0));
                                if kind == DataKind::Reliable {
                                    assert!(
                                        !delivered,
                                        "ordered: oversized precedes the open write"
                                    );
                                }
                                oversized_delivered = true;
                            } else if d.id == cid {
                                assert_eq!(d.data, b"actual-open-write");
                                delivered = true;
                            } else {
                                assert_eq!(Some(d.id), new_channel);
                                assert_eq!(d.data, b"actual-new-writer");
                                received_new = true;
                            }
                        }
                        Output::Event(Event::ChannelClose(id)) if id == cid => peer_closed = true,
                        Output::Timeout(_) => break,
                        _ => {}
                    }
                }
            };
        }
        for tick in 0..10000u64 {
            let now = start + Duration::from_millis(tick);
            client.handle_input(Input::Timeout(now)).unwrap();
            pump_client!(now);
            engine.handle_timeout(now);
            engine.run(now);
            let mut events = Vec::new();
            engine.drain_events(&mut events);
            let count = events.iter().filter(|e| matches!(e, MediaEvent::DataSendError { participant, transport } if *participant == engine.transports[&tid].spec.participant && *transport == tid)).count();
            assert!(
                sent_after_close || count == 0,
                "neither close alone nor pressure/never-open may issue fatal callback"
            );
            fatal += count;
            if let Some(room) = actual_room.as_mut() {
                // Only actual engine-produced events cross the real consumer seam.
                // Never synthesize a DataSendError to make the flag test pass.
                for event in events {
                    room.handle_media_event(event, now);
                }
                let reconnect_effect = room.take_effects().into_iter().any(|e| matches!(e,
                RoomEffect::Signal { to, event: SignalEvent::Leave { action: LeaveAction::Reconnect, .. } }
                    if to == participant));
                assert!(
                    sent_after_close || !reconnect_effect,
                    "close alone is not a reconnect"
                );
                room_reconnected |= reconnect_effect;
            }
            let open = engine.transports[&tid].channel_for(kind).is_some();
            server_had_channel |= open;
            if open && !sent_preclose {
                if let Some(room) = actual_room.as_mut() {
                    assert_eq!(
                        room.get_participant(&"physical-owner".into())
                            .unwrap()
                            .state,
                        ParticipantState::Active,
                        "actual engine connection activated the real owner"
                    );
                }
                // oversized_len is by construction one byte above a fresh str0m
                // builder's session budget (128 KiB default), so the delivery
                // asserted below can only hold because build_rtc raises that
                // budget. The refusal side is pinned by the C111-b mutant arm,
                // not by a vendor test: str0m's own tests/data-channel.rs
                // exercises the same public lever but cannot build here, since
                // its tests/data/*.pcap fixtures are not committed.
                let oversized = vec![0u8; oversized_len];
                let server_cid = engine.transports[&tid].channel_for(kind).unwrap().0;
                actual_server_channel = Some(server_cid);
                engine.send_data(&participant, kind, &oversized);
                engine.run(now);
                let mut pressure = Vec::new();
                engine.drain_events(&mut pressure);
                assert!(
                    !pressure
                        .iter()
                        .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
                    "oversized ordinary write is nonfatal"
                );
                engine.send_data(&participant, kind, b"actual-open-write");
                engine.run(now);
                sent_preclose = true;
            }
            if delivered && replace_open && new_channel.is_none() {
                assert!(!peer_closed, "old peer channel must still be open");
                let new = client
                    .direct_api()
                    .create_data_channel(channel_config.clone());
                assert_ne!(new, cid, "replacement label has a fresh ChannelId");
                new_channel = Some(new);
                close_requested = true;
            }
            if delivered && !close_requested {
                client.direct_api().close_data_channel(cid);
                close_requested = true;
            }
            let old_open = engine.transports[&tid]
                .channel_for(kind)
                .is_some_and(|(id, _)| Some(id) == actual_server_channel);
            if close_requested && server_had_channel && !old_open && closed_at.is_none() {
                closed_at = Some(tick);
            }
            if let Some(at) = closed_at {
                // Keep a real no-send interval after observed reset; an immediate
                // callback-on-Close bug cannot hide behind the later write result.
                if tick > at + 20 && attempt_closed_write && !sent_after_close {
                    assert!(
                        engine
                            .transports
                            .get_mut(&tid)
                            .unwrap()
                            .rtc
                            .channel(actual_server_channel.expect("actual open writer ID"))
                            .is_none(),
                        "native lookup no longer yields a write handle after actual reset"
                    );
                    engine.send_data(&participant, kind, b"actual-post-reset-write");
                    engine.run(now);
                    sent_after_close = true;
                }
                if reopen
                    && !replace_open
                    && peer_closed
                    && tick > at + 50
                    && (!attempt_closed_write || sent_after_close)
                    && new_channel.is_none()
                {
                    let new = client
                        .direct_api()
                        .create_data_channel(channel_config.clone());
                    assert_ne!(new, cid, "reopened label has a fresh ChannelId");
                    new_channel = Some(new);
                }
            }
            if new_channel.is_some()
                && !sent_new
                && engine.transports[&tid]
                    .channel_for(kind)
                    .is_some_and(|(id, _)| Some(id) != actual_server_channel)
            {
                engine.send_data(&participant, kind, b"actual-new-writer");
                engine.run(now);
                sent_new = true;
            }
            let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
            for bytes in outbound {
                client
                    .handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                    ))
                    .unwrap();
                pump_client!(now);
            }
            if peer_closed
                && closed_at.is_some()
                && (!attempt_closed_write || sent_after_close)
                && (!reopen || received_new)
                && tick > 1500
            {
                assert!(delivered && server_had_channel);
                assert!(
                    oversized_delivered,
                    "upstream-uncapped ordinary write is delivered"
                );
                return (fatal, tick as usize, reconnect.map(|_| room_reconnected));
            }
        }
        panic!(
            "physical close did not converge: delivered={delivered}, peer_closed={peer_closed}, closed_at={closed_at:?}, new_delivered={received_new}"
        );
    }

    #[test]
    fn physical_sctp_closed_write_mechanism_observation() {
        for kind in [DataKind::Reliable, DataKind::Lossy] {
            let (fatal, elapsed_ms, _) = f93_physical_remote_close(kind, true, false, None, false);
            eprintln!(
                "F93_PHYSICAL kind={kind:?} closed_write_fatal_events={fatal} elapsed_ms={elapsed_ms}"
            );
            assert!(fatal <= 1, "one attempted write cannot duplicate callbacks");
        }
    }
    #[test]
    fn physical_sctp_close_without_send_is_nonfatal_and_same_label_reopen_delivers() {
        for kind in [DataKind::Reliable, DataKind::Lossy] {
            let (fatal, _, _) = f93_physical_remote_close(kind, false, true, None, false);
            assert_eq!(fatal, 0, "Close alone/reopened writer is not a failed send");
        }
    }
    #[test]
    fn physical_sctp_same_label_replaces_open_writer_and_delivers() {
        for kind in [DataKind::Reliable, DataKind::Lossy] {
            let (fatal, _, _) = f93_physical_remote_close(kind, false, true, None, true);
            assert_eq!(fatal, 0, "retiring an old writer is not a failed send");
        }
    }
    fn actual_go_results() -> Vec<(DataKind, bool)> {
        let text =
            std::fs::read_to_string(std::env::var("F93_GO_ORACLE_RESULTS").expect("actual Go TSV"))
                .unwrap();
        let rows: Vec<_> = text.lines().collect();
        assert_eq!(rows.len(), 2);
        [DataKind::Reliable, DataKind::Lossy]
            .into_iter()
            .zip(rows)
            .map(|(kind, row)| {
                let fields: Vec<_> = row.split('\t').collect();
                assert_eq!(fields.len(), 5);
                assert_eq!(fields[0], "real-peer-stream-reset");
                assert_eq!(
                    fields[1],
                    if kind == DataKind::Reliable {
                        "reliable"
                    } else {
                        "lossy"
                    }
                );
                assert_eq!(fields[2], "true");
                let fatal = match fields[4] {
                    "true" => true,
                    "false" => false,
                    _ => panic!("actual Go predicate"),
                };
                assert_eq!(
                    fatal,
                    matches!(fields[3], "sctp.ErrStreamClosed" | "io.ErrClosedPipe")
                );
                (kind, fatal)
            })
            .collect()
    }
    #[test]
    #[ignore = "actual pinned Pion + fixed LiveKit writer TSV F93_GO_ORACLE_RESULTS"]
    fn physical_sctp_closed_write_matches_actual_go_oracle() {
        for (kind, fatal) in actual_go_results() {
            for reopen in [false, true] {
                let (actual, _, _) = f93_physical_remote_close(kind, true, reopen, None, false);
                assert_eq!(
                    actual,
                    usize::from(fatal),
                    "actual Go result is the authority"
                );
            }
        }
    }
    #[test]
    #[ignore = "actual engine events -> real Room; actual Go F93_GO_ORACLE_RESULTS required"]
    fn physical_closed_write_drives_real_owner_flag_consumer() {
        for (kind, fatal) in actual_go_results() {
            for enabled in [false, true] {
                let (actual, _, reconnected) =
                    f93_physical_remote_close(kind, true, false, Some(enabled), false);
                assert_eq!(
                    actual,
                    usize::from(fatal),
                    "physical compatibility must precede flag assertion"
                );
                assert_eq!(reconnected, Some(fatal && enabled));
            }
        }
    }
}

// Candidate-only bounded adapter-state controls. These deliberately seed the
// terminal slot to test selection/lifetime, not to claim physical error proof.
#[test]
fn terminal_data_slot_is_two_bits_and_send_selects_terminal_primary_before_secondary() {
    let now = Instant::now();
    let mut engine = engine(now);
    let primary = transport(&mut engine, PcRole::Single, now);
    let secondary = transport(&mut engine, PcRole::Publisher, now);
    engine.transports.get_mut(&secondary).unwrap().spec.primary = false;
    let t = engine.transports.get_mut(&secondary).unwrap();
    let cid = t.rtc.sdp_api().add_channel("_reliable".into());
    t.channels.push(ChannelEntry {
        id: cid,
        label: "_reliable".into(),
        kind: Some(DataKind::Reliable),
    });
    engine
        .transports
        .get_mut(&primary)
        .unwrap()
        .closed_data_kinds = [true, false];
    assert_eq!(
        std::mem::size_of_val(&engine.transports[&primary].closed_data_kinds),
        2,
        "constant two bools, no per-channel tombstone collection"
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
        "terminal state alone is not a write callback"
    );
    engine.send_data(
        &"PA_test".into(),
        DataKind::Lossy,
        b"unrelated-missing-kind",
    );
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
        "reliable terminal slot cannot authorize lossy fatal"
    );
    events.clear();
    engine.send_data(
        &"PA_test".into(),
        DataKind::Reliable,
        b"actual-selection-command",
    );
    engine.drain_events(&mut events);
    let matching: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            MediaEvent::DataSendError { transport, .. } => Some(*transport),
            _ => None,
        })
        .collect();
    assert_eq!(
        matching,
        vec![primary],
        "closed primary retained writer must not fall back to a secondary label"
    );
}

#[test]
fn whip_data_close_selects_next_raw_writer_without_labeled_reconnect() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.transports.get_mut(&tid).unwrap().spec.one_shot = true;
    let mut open = |label: &str| {
        let t = engine.transports.get_mut(&tid).unwrap();
        let id = t.rtc.sdp_api().add_channel(label.into());
        engine.on_channel_open(tid, id, label.into());
        id
    };
    let reliable = open("_reliable");
    let first = open("");
    let second = open("custom");
    let lossy = open("_lossy");
    assert_eq!(
        engine.transports[&tid].channel_for(DataKind::Reliable),
        Some((first, DataKind::Reliable))
    );
    engine.handle_event(tid, str0m::Event::ChannelClose(first), now);
    assert_eq!(
        engine.transports[&tid].channel_for(DataKind::Lossy),
        Some((second, DataKind::Reliable))
    );
    for id in [second, reliable, lossy] {
        engine.handle_event(tid, str0m::Event::ChannelClose(id), now);
    }
    for kind in [DataKind::Reliable, DataKind::Lossy] {
        assert!(engine.transports[&tid].channel_for(kind).is_none());
        engine.send_data(&"PA_test".into(), kind, b"missing raw writer");
    }
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(!events.iter().any(|e| matches!(e, MediaEvent::DataSendError { .. })));
}

#[test]
fn terminal_data_slot_new_open_and_transport_removal_do_not_replay_old_rights() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    engine.transports.get_mut(&tid).unwrap().closed_data_kinds = [true, true];
    let cid = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .sdp_api()
        .add_channel("_reliable".into());
    engine.on_channel_open(tid, cid, "_reliable".into());
    assert_eq!(
        engine.transports[&tid].closed_data_kinds,
        [false, true],
        "new reliable writer clears only its own kind"
    );
    engine.send_data(
        &"PA_test".into(),
        DataKind::Reliable,
        b"not-yet-established-new-writer",
    );
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
        "public native channel None before establishment is nonfatal"
    );
    engine.handle_command(rtc_core::media_api::MediaCommand::CloseTransport(tid), now);
    assert!(!engine.transports.contains_key(&tid));
    let fresh = transport(&mut engine, PcRole::Single, now);
    assert_ne!(fresh, tid);
    assert_eq!(
        engine.transports[&fresh].closed_data_kinds,
        [false, false],
        "new transport generation has no old terminal state"
    );
}

#[test]
fn terminal_data_slot_unusable_transport_is_not_closed_writer_delivery_authority() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Single, now);
    let t = engine.transports.get_mut(&tid).unwrap();
    t.closed_data_kinds = [true, true];
    t.failed = true;
    engine.send_data(&"PA_test".into(), DataKind::Reliable, b"failed-transport");
    let mut events = Vec::new();
    engine.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MediaEvent::DataSendError { .. })),
        "failed PC is a different source class, not retained live writer failure"
    );
}

#[test]
fn real_feedback_mode_factory_selects_source_direction_without_native_fallback() {
    use rtc_core::config::FeedbackMode;
    let now = Instant::now();
    for (send_side, interceptor, mode) in [
        (false, false, FeedbackMode::ReceiverEstimate),
        (false, true, FeedbackMode::InterceptorEstimate),
        (true, false, FeedbackMode::NativeSendSide),
        (true, true, FeedbackMode::NativeSendSide),
    ] {
        let mut e = engine(now);
        e.cfg.playout_delay = Some((30, 90));
        e.cfg.rtc.congestion_control.use_send_side_bwe = send_side;
        e.cfg.rtc.congestion_control.use_send_side_bwe_interceptor = interceptor;
        e.cfg.enabled_codecs.extend([
            CodecSpec {
                mime: "video/VP8".into(),
                fmtp_line: String::new(),
            },
            CodecSpec {
                mime: "video/rtx".into(),
                fmtp_line: String::new(),
            },
        ]);
        for role in [PcRole::Publisher, PcRole::Subscriber, PcRole::Single] {
            let tid = transport(&mut e, role, now);
            let t = e.transports.get_mut(&tid).unwrap();
            assert_eq!(
                t.remote_feedback.is_some(),
                role != PcRole::Publisher && mode != FeedbackMode::NativeSendSide,
                "the application-owned feedback driver exists only in the modes \
                 where it owns the allocation"
            );
            assert_eq!(
                t.rtc.bwe().snapshot().is_some(),
                role != PcRole::Publisher && mode == FeedbackMode::NativeSendSide,
                "native send-side mode keeps str0m's vendor estimator as the \
                 allocation authority; the application-owned modes do not enable it"
            );
            if role != PcRole::Publisher && mode == FeedbackMode::InterceptorEstimate {
                assert_eq!(
                    t.remote_feedback.as_ref().unwrap().interceptor_target(),
                    Some(1_000_000)
                );
                assert_eq!(
                    t.rtc.bwe().configured_pacing_rate(),
                    None,
                    "interceptor owns no normal GCC pacer"
                );
            }
            let mut change = t.rtc.sdp_api();
            change.add_media(
                MediaKind::Video,
                if role == PcRole::Publisher {
                    Direction::RecvOnly
                } else {
                    Direction::SendOnly
                },
                None,
                None,
                None,
            );
            change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            let (offer, _) = change.apply().unwrap();
            let sdp = offer.to_sdp_string();
            let audio = sdp
                .split("m=audio")
                .nth(1)
                .unwrap()
                .split("m=")
                .next()
                .unwrap();
            let video = sdp
                .split("m=video")
                .nth(1)
                .unwrap()
                .split("m=")
                .next()
                .unwrap();
            for field in [
                "transport-wide-cc-extensions",
                "abs-send-time",
                "transport-cc",
                "goog-remb",
                "repaired-rtp-stream-id",
                "playout-delay",
            ] {
                assert!(
                    !audio.contains(field),
                    "{role:?} {mode:?} audio advertised {field}"
                );
            }
            let twcc = role != PcRole::Subscriber || mode != FeedbackMode::ReceiverEstimate;
            let remb = role == PcRole::Single || (role == PcRole::Subscriber && !twcc);
            assert_eq!(video.contains("transport-wide-cc-extensions"), twcc);
            assert_eq!(video.contains("transport-cc"), twcc);
            assert_eq!(video.contains("abs-send-time"), remb);
            assert_eq!(video.contains("goog-remb"), remb);
            assert_eq!(video.contains("playout-delay"), role != PcRole::Publisher);
            assert_eq!(
                video.contains("repaired-rtp-stream-id"),
                role != PcRole::Subscriber
            );
        }
    }
}

#[test]
fn disabled_allocator_does_not_gain_a_limit_when_remote_receiver_reports_arrive() {
    let now = Instant::now();
    let mut e = engine(now);
    e.cfg.rtc.congestion_control = CongestionControl {
        enabled: false,
        ..CongestionControl::default()
    };
    let tid = transport(&mut e, PcRole::Single, now);
    let t = e.transports.get_mut(&tid).unwrap();
    assert!(t.remote_feedback.is_some());
    assert!(!t.has_bwe);
    t.estimate_bps = Some(100_000); // diagnostic value is not an enabled allocation limit.
    assert_eq!(t.capacity(), None);
    assert!(t.rtc.bwe().snapshot().is_none());
}

#[test]
fn receiver_estimate_probe_report_reads_the_owner_that_requested_the_validation() {
    use crate::probe_controller::ProbeCounters;
    let now = Instant::now();
    let mut e = engine(now);
    e.cfg.rtc.congestion_control.use_send_side_bwe = false;
    e.cfg.rtc.congestion_control.use_send_side_bwe_interceptor = false;
    let tid = transport(&mut e, PcRole::Single, now);
    let t = e.transports.get_mut(&tid).unwrap();
    assert!(t.remote_feedback.is_some() && t.send_side.is_none());
    // Plant distinct non-zero ledgers: whichever source the report reads is visible.
    t.probes.counters = crate::probe_controller::ProbeCounters {
        attempts: 3,
        successes: 2,
        failures: 1,
        congestion_events: 4,
        ..ProbeCounters::default()
    };
    assert_eq!(
        (t.probe_counters(), t.congestion_counter()),
        ((0, 0, 0), 0),
        "the vendor prober is idle in receiver-estimate mode, so its ledger must \
         not be what `/metrics` and the node stats publish"
    );
    let remote = t.remote_feedback.as_mut().unwrap();
    remote.counters = crate::probe_controller::ProbeCounters {
        attempts: 5,
        successes: 3,
        failures: 2,
        congestion_events: 7,
        paused_resets: 1,
        ..ProbeCounters::default()
    };
    assert_eq!(
        (t.probe_counters(), t.congestion_counter()),
        ((5, 3, 2), 7),
        "`Feedback` owns the receiver probe lifecycle here, so its ledger is the \
         reporting authority"
    );
    let stats = e.stats();
    assert_eq!(
        (
            stats.probe_attempts,
            stats.probe_successes,
            stats.probe_failures,
            stats.congestion_events
        ),
        (5, 3, 2, 7),
        "the aggregated node stats carry the same authority"
    );
}

#[test]
fn pion_target_changes_sample_dispatch_time_once_per_distinct_callback() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let now = Instant::now();
    let mut e = engine(now).with_allocator_estimate_clock(|| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        Instant::now()
    });
    e.cfg.rtc.congestion_control.use_send_side_bwe = false;
    e.cfg.rtc.congestion_control.use_send_side_bwe_interceptor = true;
    let tid = transport(&mut e, PcRole::Single, now);
    e.dispatch_estimates(tid, [700_000, 700_000, 600_000], &[], now);
    assert_eq!(CALLS.load(Ordering::Relaxed), 2);
    assert_eq!(e.transports[&tid].estimate_bps, Some(600_000));
}

#[test]
fn pion_feedback_owner_generation_is_retired_on_transport_failure() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.rtc.congestion_control.use_send_side_bwe = false;
    engine
        .cfg
        .rtc
        .congestion_control
        .use_send_side_bwe_interceptor = true;
    let tid = transport(&mut engine, PcRole::Single, now);
    let sent = str0m::SendSidePacket {
        at: now,
        sequence: 1,
        ssrc: 44,
        header_bytes: 20,
        payload_bytes: 100,
        // The interceptor path sizes an ack from header plus payload; the
        // padding fields only matter to the native send-side owner.
        binding_bytes: 0,
        packet_bytes: 120,
        is_audio: false,
        is_padding: false,
        is_rtx: false,
        is_probe_rtx: false,
        twcc_negotiated: true,
        transport_sequence: Some(1),
    };
    engine.on_send_side_input(tid, str0m::SendSideFeedback::Sent(sent));
    assert_eq!(
        engine.transports[&tid]
            .remote_feedback
            .as_ref()
            .unwrap()
            .interceptor_stats()
            .unwrap()
            .sent_packets,
        1
    );
    engine.fail_transport(tid, "test");
    engine.on_send_side_input(
        tid,
        str0m::SendSideFeedback::Sent(str0m::SendSidePacket {
            sequence: 2,
            transport_sequence: Some(2),
            ..sent
        }),
    );
    assert_eq!(
        engine.transports[&tid]
            .remote_feedback
            .as_ref()
            .unwrap()
            .interceptor_stats()
            .unwrap()
            .sent_packets,
        1,
        "late old transport observation cannot mutate retired owner"
    );
    let fresh = transport(&mut engine, PcRole::Single, now);
    assert_ne!(fresh, tid);
    assert_eq!(
        engine.transports[&fresh]
            .remote_feedback
            .as_ref()
            .unwrap()
            .interceptor_stats()
            .unwrap()
            .sent_packets,
        0
    );
    assert!(
        engine
            .transports
            .get_mut(&fresh)
            .unwrap()
            .rtc
            .bwe()
            .snapshot()
            .is_none(),
        "fresh Pion owner has no native estimator fallback"
    );
}

#[test]
#[ignore = "requires genuine fixed Go stateful raw-wire/history callback output"]
fn actual_source_owner_dispatches_prefix_before_later_admitted_error() {
    let input = std::fs::read_to_string(std::env::var("PION_PREFIX_INPUT").unwrap()).unwrap();
    let output = std::fs::read_to_string(std::env::var("PION_PREFIX_OUTPUT").unwrap()).unwrap();
    let rows: Vec<serde_json::Value> = output
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let now = Instant::now();
    let mut cursor = 0;
    let mut cases = 0;
    let mut challenged = 0;
    for line in input.lines() {
        let case: serde_json::Value = serde_json::from_str(line).unwrap();
        let mut e = engine(now);
        e.cfg.rtc.congestion_control.use_send_side_bwe = false;
        e.cfg.rtc.congestion_control.use_send_side_bwe_interceptor = true;
        let tid = transport(&mut e, PcRole::Single, now);
        // Existing allocation bootstrap is independent of source callback initialization.
        let mut last_callback = e.transports[&tid].estimate_bps;
        let challenge = case["challenge_index"].as_u64().unwrap() as usize;
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let row = &rows[cursor];
            cursor += 1;
            assert_eq!(row["case"], case["name"]);
            assert_eq!(row["index"].as_u64().unwrap(), index as u64);
            let at = now + Duration::from_nanos(step["at_ns"].as_u64().unwrap());
            let event = if step["kind"] == "sent" {
                let header_bytes = step["header_bytes"].as_u64().unwrap() as usize;
                let payload_bytes = step["payload_bytes"].as_u64().unwrap() as usize;
                str0m::SendSideFeedback::Sent(str0m::SendSidePacket {
                    at,
                    sequence: step["sequence"].as_u64().unwrap() as u16,
                    ssrc: step["ssrc"].as_u64().unwrap() as u32,
                    header_bytes,
                    payload_bytes,
                    binding_bytes: 0,
                    packet_bytes: header_bytes + payload_bytes,
                    is_audio: false,
                    is_padding: false,
                    is_rtx: false,
                    is_probe_rtx: false,
                    twcc_negotiated: true,
                    transport_sequence: Some(step["transport_sequence"].as_u64().unwrap() as u16),
                })
            } else {
                let packet = step["wire_hex"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                    .collect();
                str0m::SendSideFeedback::Report { at, packet }
            };
            // This fixture feeds Pion WriteRTCP directly, outside DownTrack routing.
            e.on_interceptor_input(tid, crate::feedback::InterceptorInput::DirectPion(event));
            let changes = row["changes"].as_array().unwrap();
            for value in changes {
                last_callback = Some(value.as_u64().unwrap());
            }
            assert_eq!(
                e.transports[&tid].estimate_bps, last_callback,
                "real owner callback delivery: case {} step {index}",
                case["name"]
            );
            assert_eq!(
                e.transports[&tid]
                    .remote_feedback
                    .as_ref()
                    .unwrap()
                    .interceptor_target(),
                Some(row["target"].as_u64().unwrap())
            );
            if index == challenge && case["name"] == "good-bad-good" {
                // Pion accepts symbol 3 without consuming a receive delta.
                assert_eq!(row["process_error"], "");
                assert!(
                    !changes.is_empty(),
                    "actual source prefix must change target"
                );
                challenged += 1;
            }
        }
        cases += 1;
    }
    assert_eq!(cases, 4);
    assert_eq!(cursor, rows.len());
    assert_eq!(challenged, 1);
}

mod data_track_latency;

#[test]
fn open_data_kind_actual_encrypted_channels_preserve_payload_and_nonzero_uses_lossy() {
    encrypted_data_delivery(false);
}

#[test]
fn whip_data_uses_first_raw_channel_and_strips_the_envelope_once() {
    encrypted_data_delivery(true);
}

fn encrypted_data_delivery(one_shot: bool) {
    use crate::net::Datagram;
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Single);
    spec.one_shot = one_shot;
    if one_shot {
        engine = engine.with_user_payload_decoder(|data| data.strip_prefix(b"user:").map(Vec::from));
    }
    engine.create_transport(spec, IceCredentials::random(), vec![], start);
    let server_addr = "127.0.0.1:9161".parse().unwrap();
    let client_addr = "127.0.0.1:9162".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = client(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let mut ids = Vec::new();
    offer(&mut engine, &mut client, tid, start, |change| {
        if one_shot {
            ids.push(change.add_channel(String::new()));
            ids.push(change.add_channel("custom".into()));
        }
        for (label, ordered, reliability) in [
            ("_reliable", true, str0m::channel::Reliability::Reliable),
            (
                "_lossy",
                false,
                str0m::channel::Reliability::MaxRetransmits { retransmits: 0 },
            ),
        ] {
            ids.push(
                change.add_channel_with_config(str0m::channel::ChannelConfig {
                    label: label.into(),
                    ordered,
                    reliability,
                    ..Default::default()
                }),
            );
        }
    });
    let values = [0_i32, 1, 99, -1, i32::MIN, i32::MAX];
    let mut sent = false;
    let mut received = std::collections::BTreeMap::new();
    for tick in 0..10000_u64 {
        let now = start + Duration::from_millis(tick);
        client.handle_input(Input::Timeout(now)).unwrap();
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => engine.handle_datagram(Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: client_addr,
                    destination: server_addr,
                    data: &p.contents,
                    received_at: now,
                }),
                Output::Event(Event::ChannelData(d)) => {
                    let raw = i32::from_le_bytes(
                        d.data
                            .as_slice()
                            .try_into()
                            .expect("exact unchanged signed-i32 marker"),
                    );
                    assert!(values.contains(&raw));
                    assert!(received.insert(raw, d.id).is_none(), "duplicate delivery");
                    assert_eq!(
                        d.id,
                        ids[usize::from(!one_shot && raw != 0)],
                        "actual receiver channel, not packet metadata"
                    );
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        engine.run(now);
        if !sent
            && engine.transports[&tid]
                .channel_for(DataKind::Reliable)
                .is_some()
            && engine.transports[&tid]
                .channel_for(DataKind::Lossy)
                .is_some()
        {
            if one_shot {
                engine.send_data(&ParticipantSid::from("PA_test"), DataKind::Reliable, b"reject");
            }
            for raw in values {
                if one_shot && raw == 0 {
                    engine.forward_data(
                        ParticipantSid::from("PA_publisher"),
                        vec![rtc_core::media_api::DataWrite {
                            raw: true,
                            to: ParticipantSid::from("PA_test"),
                            kind: DataKind::Reliable,
                            payload: raw.to_le_bytes().to_vec().into(),
                            expected_transport: Some(tid),
                        }],
                    );
                    continue;
                }
                let mut payload = Vec::new();
                if one_shot {
                    payload.extend_from_slice(b"user:");
                }
                payload.extend_from_slice(&raw.to_le_bytes());
                engine.send_data(
                    &ParticipantSid::from("PA_test"),
                    DataKind::from_i32(raw),
                    &payload,
                );
            }
            engine.run(now);
            sent = true;
        }
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if received.len() == values.len() {
            assert!(sent);
            // The peer received four bytes per message. Go accounts for
            // each accepted envelope before conversion, except raw relays.
            let packets = values.len() as u64;
            let overhead = if one_shot { (packets - 1) * 5 } else { 0 };
            assert_eq!(engine.accepted_data_out, (packets * 4 + overhead, packets));
            return;
        }
    }
    panic!("real authenticated SCTP delivery incomplete: sent={sent}, received={received:?}");
}

#[test]
fn actual_transport_offer_keeps_enabled_red_for_false_client_red_capability() {
    for role in [PcRole::Publisher, PcRole::Subscriber, PcRole::Single] {
        let now = Instant::now();
        let mut e = engine(now);
        e.cfg.enabled_codecs.push(CodecSpec {
            mime: "audio/red".into(),
            fmtp_line: String::new(),
        });
        // Existing transport helper explicitly supplies client_supports_red=false.
        let tid = transport(&mut e, role, now);
        let t = e.transports.get_mut(&tid).unwrap();
        assert!(!t.spec.client_supports_red);
        let mut change = t.rtc.sdp_api();
        change.add_media(
            MediaKind::Audio,
            if role == PcRole::Publisher {
                Direction::RecvOnly
            } else {
                Direction::SendOnly
            },
            None,
            None,
            None,
        );
        let (offer, _) = change.apply().unwrap();
        let sdp = offer.to_sdp_string();
        assert!(
            sdp.lines().any(|line| line.starts_with("a=rtpmap:")
                && line.to_ascii_lowercase().contains(" red/48000/2")),
            "{role:?}: actual configured native SDP lacks enabled RED"
        );
        assert!(sdp.lines().any(|line| line.starts_with("a=rtpmap:")
            && line.to_ascii_lowercase().contains(" opus/48000/2")));
    }
}

/// One forwarded audio frame: a plausible Opus packet (the upstream silence TOC) plus a per-frame
/// marker so the redundancy chain can be attributed to the exact frames it must carry.
fn opus_frame(marker: u8) -> Vec<u8> {
    vec![0xf8, 0xff, 0xfe, marker]
}

/// The marker byte of a payload that must be exactly one forwarded Opus frame.
fn opus_frame_marker(payload: &[u8]) -> u8 {
    assert_eq!(
        payload,
        opus_frame(*payload.last().unwrap_or(&0xFF)).as_slice(),
        "every forwarded block must be one whole marker-carrying Opus frame, got {payload:02x?}"
    );
    payload[3]
}

/// The RFC 2198 chain of a real egress payload as `(block PT, timestamp offset, block marker)`,
/// oldest block first with the primary last.
fn red_chain(payload: &[u8]) -> Vec<(u8, u32, u8)> {
    let blocks = str0m::rtp::RedDecoder::decode(payload)
        .expect("the SFU must emit a decodable RFC 2198 payload on the RED PT");
    blocks
        .iter()
        .map(|b| (b.pt, b.timestamp_offset, opus_frame_marker(b.payload)))
        .collect()
}

/// One depayloaded RED frame: `(payload type, primary marker, RED chain)`, where
/// a chain entry is `(block payload type, timestamp offset, block marker)`.
type RedChain = Vec<(u8, u32, u8)>;
type RedFrame = (u8, u8, RedChain);

struct RedWire {
    /// Payload type of every authenticated audio packet the subscriber received.
    all_pts: Vec<u8>,
    /// The last `RED_WINDOW` frames the subscriber depayloaded.
    window: Vec<RedFrame>,
}

const RED_WINDOW: usize = 8;

/// Real ICE/DTLS/SRTP one-PC audio forwarding with `room.enabled_codecs = [audio/opus, audio/red]`,
/// a plain Opus up leg and a subscriber that negotiates RED PT 63, driven only by
/// `audio.active_red_encoding`.
///
/// Go computes `DisableRed = !IsRedEnabled(ti) || !ActiveREDEncoding`
/// (`pkg/rtc/mediatrackreceiver.go:578`); that one flag both adds `audio/red` to the codec set
/// offered to the subscriber (`pkg/rtc/wrappedreceiver.go:70-74`) and selects the encoding
/// `RedReceiver` (`pkg/sfu/receiver_base.go:1056`) which prepends Go's `maxRedCount = 2` previous
/// frames (`pkg/sfu/redreceiver.go:176`). The SDP therefore looks identical either way, and the
/// only observable difference may be the egress payload type and its redundancy chain.
fn single_pc_active_red_encoding(active_red: bool, withdraw: bool) -> RedWire {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.audio.active_red_encoding = active_red;
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "audio/red".into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9011".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9012".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_opus(true, true)
        .enable_raw_packets(true)
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    // The up leg must be a plain Opus publication: RED stays negotiated on the session, but the
    // publisher's writer does not wrap, so the server owns the redundancy. That is Go's
    // `GetRedReceiver` leg; a publisher that wraps itself takes the raw-receiver pass-through leg
    // instead (`wrappedreceiver.go:DetermineReceiver`), which `single_pc_source_red` covers.
    assert!(
        client.direct_api().set_red_send(tx_mid, false),
        "the publisher writer must stop wrapping into RED"
    );
    let track = TrackSid::from("TR_red");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_red".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    let mut rx_mid = None;
    let events = offer(&mut engine, &mut client, tid, start, |change| {
        rx_mid = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    let rx_mid = rx_mid.unwrap();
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
        .expect("server answers the subscription");
    assert!(
        answer
            .lines()
            .any(|line| line.starts_with("a=rtpmap:63 red")),
        "RED must stay negotiated on the subscription m-line for active_red={active_red}: {answer}"
    );

    if withdraw {
        let mid = rx_mid.to_string();
        let events = offer_with_sdp(
            &mut engine,
            &mut client,
            tid,
            start,
            |change| {
                change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
            },
            |sdp| crate::sdp_munge::map_sections(&sdp, |id, sec| {
                if id != Some(mid.as_str()) {
                    return None;
                }
                assert!(sec.contains("a=rtpmap:63 red"));
                crate::sdp_munge::restrict_audio_red(sec, &[])
            }),
        );
        let answer = events.iter().find_map(|event| match event {
            MediaEvent::LocalDescription { sdp, .. } => Some(sdp),
            _ => None,
        }).unwrap();
        let chains = crate::sdp_munge::audio_red_pts(answer);
        assert!(!chains.contains(&(mid, 63)));
        assert!(chains.contains(&(tx_mid.to_string(), 63)));
    }
    let di = engine.down_by_mid[&(tid, rx_mid)];
    let scorer = &mut engine.downs.get_mut(di).unwrap().scorer;
    scorer.add_sample(1000, Some(0.05), start);
    let expected = if active_red && !withdraw { 89.333333 } else { 78.666667 };
    assert!((scorer.update(start) - expected).abs() < 0.0001);

    let mut all_pts = vec![];
    let mut observed: Vec<RedFrame> = vec![];
    let mut delivered = vec![];
    let mut marker: u8 = 0;
    for tick in 0..3000u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected() && observed.len() < RED_WINDOW + 2 {
            let writer = client.writer(tx_mid).unwrap();
            let pt = writer
                .payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                .unwrap()
                .pt();
            writer
                .write(
                    pt,
                    now,
                    MediaTime::new(tick * 480, Frequency::FORTY_EIGHT_KHZ),
                    opus_frame(marker),
                )
                .unwrap();
            marker = marker.wrapping_add(1);
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    });
                }
                Output::Event(Event::MediaData(d)) if d.mid == rx_mid => {
                    let primary: &[u8] = d.data.as_ref();
                    delivered.push(opus_frame_marker(primary));
                }
                Output::Event(Event::RawPacket(packet)) => {
                    if let str0m::rtp::RawPacket::RtpRx(header, payload) = &*packet {
                        let pt = *header.payload_type;
                        if pt == 63 || pt == 111 {
                            all_pts.push(pt);
                            let chain = if pt == 63 {
                                red_chain(payload)
                            } else {
                                vec![(111, 0, opus_frame_marker(payload))]
                            };
                            let primary = chain.last().expect("a RED payload has a primary block");
                            assert_eq!(
                                (primary.0, primary.1),
                                (111, 0),
                                "the primary block is last, unoffset and Opus: {chain:?}"
                            );
                            observed.push((pt, primary.2, chain));
                        }
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let mut engine_events = vec![];
        engine.drain_events(&mut engine_events);
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if observed.len() >= RED_WINDOW + 2 {
            break;
        }
    }
    assert!(
        observed.len() >= RED_WINDOW,
        "audio forwarding did not converge: pts={all_pts:?}, delivered={delivered:?}"
    );
    let window: Vec<_> = observed.drain(observed.len() - RED_WINDOW..).collect();
    for pair in window.windows(2) {
        assert_eq!(
            pair[1].1,
            pair[0].1.wrapping_add(1),
            "the window must be consecutive forwarded frames: {:?}",
            window.iter().map(|w| w.1).collect::<Vec<_>>()
        );
    }
    let markers: Vec<u8> = window.iter().map(|w| w.1).collect();
    assert!(
        delivered.len() >= RED_WINDOW,
        "the subscriber must depayload {RED_WINDOW} Opus frames, got {delivered:?}"
    );
    assert_eq!(
        &delivered[delivered.len() - RED_WINDOW..],
        markers.as_slice(),
        "the subscriber's RED decode yields the primary frames in order"
    );
    RedWire { all_pts, window }
}

#[test]
fn active_red_encoding_forwards_two_redundant_opus_levels_on_the_red_payload_type() {
    let wire = single_pc_active_red_encoding(true, false);
    assert!(
        wire.all_pts.iter().all(|pt| *pt == 63),
        "active encoding must wrap every forwarded audio packet in RED: {:?}",
        wire.all_pts
    );
    for (pt, marker, chain) in &wire.window {
        assert_eq!(
            (pt, chain),
            (
                &63,
                &vec![
                    (111, 960, marker.wrapping_sub(2)),
                    (111, 480, marker.wrapping_sub(1)),
                    (111, 0, *marker),
                ],
            ),
            "Go's maxRedCount=2 window must carry the two previous frames, oldest first at \
             20 ms and 10 ms of timestamp offset, for frame {marker}"
        );
    }
}

#[test]
fn red_withdrawal_on_subscriber_mid_stops_wrapping_plain_opus() {
    let wire = single_pc_active_red_encoding(true, true);
    assert!(wire.all_pts.iter().all(|pt| *pt == 111), "{:?}", wire.all_pts);
}

#[test]
fn inactive_red_encoding_forwards_plain_opus_and_never_wraps() {
    let wire = single_pc_active_red_encoding(false, false);
    assert!(
        wire.all_pts.iter().all(|pt| *pt == 111),
        "the disabled gate must forward the original Opus payload type: {:?}",
        wire.all_pts
    );
    for (pt, marker, chain) in &wire.window {
        assert_eq!(
            (pt, chain),
            (&111, &vec![(111, 0, *marker)]),
            "no redundancy may be added while active_red_encoding is off, frame {marker}"
        );
    }
}

/// What a RED-enabled publisher actually sends at PT 63: one redundant block (the previous frame,
/// 10 ms = 480 ticks back) plus the primary. Unique per marker, so an egress payload is attributable
/// to the exact published frame whose chain it must be.
fn published_red_chain(marker: u8) -> Vec<u8> {
    let chain = str0m::rtp::RedEncoder::encode(
        111,
        &opus_frame(marker),
        &[str0m::rtp::RedundantBlock {
            pt: 111,
            timestamp_offset: 480,
            payload: opus_frame(marker.wrapping_sub(1)),
        }],
    );
    // Guard the fixture itself: a 2-block chain is what Go's publisher-side RED sends, and it must
    // not silently become a plain payload (which would make the pass-through assertion vacuous).
    assert_eq!(
        str0m::rtp::RedDecoder::decode(&chain)
            .expect("fixture is a valid RFC 2198 payload")
            .len(),
        2,
        "the published chain must carry one redundant block plus the primary"
    );
    chain
}

struct SourceRedWire {
    /// Payload type of every authenticated audio packet the subscriber received.
    all_pts: Vec<u8>,
    /// `(egress PT, full RFC 2198 payload bytes, primary marker)` per received egress packet.
    frames: Vec<(u8, Vec<u8>, u8)>,
}

/// Real ICE/DTLS/SRTP one-PC audio forwarding where the publisher publishes genuine `audio/red`
/// chains at PT 63 and the subscriber negotiates PT 63.
///
/// Go selects the receiver in `wrappedreceiver.go:DetermineReceiver`. A RED publication with a RED
/// consumer keeps the received-packet path: `forwardPacket` hands the subscriber the packet that
/// arrived, so the redundancy published on the up leg is exactly the redundancy charged to the down
/// leg. Only a RED publication with a plain-Opus consumer takes `GetPrimaryReceiverForRed`
/// (`receiver_base.go`), which strips to the primary. The three-block `maxRedCount = 2`
/// re-synthesis belongs to the *Opus* publication case (`GetRedReceiver`), not this one.
///
/// `active_red` is `audio.active_red_encoding`, the Rust mirror of the server-side RED switch in
/// Go's `DisableRed`, and it governs only the writer's own chain synthesis.
///
/// `peer_advertises_chain` models the subscriber's description naming `audio/red`. Clearing the
/// recorded type (after asserting it was negotiated) is what a peer whose SDP lists only Opus
/// produces, and the forwarder must then fall back to the primary payload.
fn single_pc_source_red(active_red: bool, peer_advertises_chain: bool) -> SourceRedWire {
    source_red_wire(active_red, peer_advertises_chain, None)
}

fn source_red_wire(
    active_red: bool,
    peer_advertises_chain: bool,
    oldest_offset: Option<u32>,
) -> SourceRedWire {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.audio.active_red_encoding = active_red;
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "audio/red".into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9021".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9022".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_opus(true, true)
        .enable_raw_packets(true)
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let track = TrackSid::from("TR_source_red");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_source_red".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    let mut rx_mid = None;
    offer(&mut engine, &mut client, tid, start, |change| {
        rx_mid = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    let rx_mid = rx_mid.unwrap();
    if !peer_advertises_chain {
        // The subscriber's description did name a chain type here, so this removal is the
        // "peer never offered audio/red" state rather than an unset map the gate never consults.
        let t = engine.transports.get_mut(&tid).unwrap();
        assert_eq!(
            t.remote_red_pts.remove(&rx_mid),
            Some(vec![63]),
            "the subscriber offer must negotiate the RED payload type on its own m-line before the \
             refusal arm can withdraw it"
        );
    }

    let mut all_pts = vec![];
    let mut frames: Vec<(u8, Vec<u8>, u8)> = vec![];
    let mut delivered = vec![];
    let mut marker: u8 = 0;
    let burst_loss = oldest_offset.is_some();
    // Drop packets 4 and 5 across the sequence rollover in burst cases.
    let first_seq: u16 = if burst_loss { 65_531 } else { 1000 };
    // The generic peer waits up to 15 packets for reordering after loss.
    // Check steady-state decoding after that window and inspect the gap on wire.
    let mut before_gap: Option<u16> = None;
    let target = SOURCE_RED_WINDOW + if burst_loss { 24 } else { 2 };
    for tick in 0..3000u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected() && frames.len() < target {
            let writer = client.writer(tx_mid).unwrap();
            let opus_pt = writer
                .payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                .unwrap()
                .pt();
            // The publisher writes the RFC 2198 block itself, at the negotiated RED PT, exactly as
            // a browser with RED enabled does. This is the input the forwarder must not re-do. The
            // chain type is the one the local codec config folds onto the negotiated Opus param.
            let red_pt = writer
                .payload_params()
                .find(|p| p.pt() == opus_pt)
                .and_then(|p| p.red())
                .expect(
                    "the server answer advertises the RED payload type for the published codec",
                );
            assert_eq!(*red_pt, 63, "the negotiated RED payload type");
            drop(writer);
            let mut direct = client.direct_api();
            let stream = direct
                .stream_tx_by_mid(tx_mid, None)
                .expect("the published audio m-line has a sender stream");
            let seq_no = (u64::from(first_seq) + u64::from(marker)).into();
            let payload = if let Some(offset) = oldest_offset.filter(|_| marker == 6) {
                str0m::rtp::RedEncoder::encode(
                    111,
                    &opus_frame(marker),
                    &[
                        str0m::rtp::RedundantBlock {
                            pt: 111,
                            timestamp_offset: offset,
                            payload: opus_frame(4),
                        },
                        str0m::rtp::RedundantBlock {
                            pt: 111,
                            timestamp_offset: 480,
                            payload: opus_frame(5),
                        },
                    ],
                )
            } else {
                published_red_chain(marker)
            };
            if !burst_loss || !matches!(marker, 4 | 5) {
                stream.write_rtp(str0m::rtp::RtpWrite::new(
                    red_pt,
                    seq_no,
                    (tick * 480) as u32,
                    now,
                    payload,
                ));
            }
            marker = marker.wrapping_add(1);
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    });
                }
                Output::Event(Event::MediaData(d)) if d.mid == rx_mid => {
                    delivered.push(opus_frame_marker(d.data.as_ref()));
                }
                Output::Event(Event::RawPacket(packet)) => {
                    if let str0m::rtp::RawPacket::RtpRx(header, payload) = &*packet {
                        let pt = *header.payload_type;
                        if pt == 63 || pt == 111 {
                            all_pts.push(pt);
                            let marker = if pt == 63 {
                                let chain = str0m::rtp::RedDecoder::decode(payload)
                                    .expect("a RED-forwarded audio payload is decodable");
                                let primary = chain.last().expect("a chain has a primary block");
                                assert_eq!(
                                    (primary.pt, primary.timestamp_offset),
                                    (111, 0),
                                    "the primary block is last, unoffset and Opus: {chain:?}"
                                );
                                opus_frame_marker(primary.payload)
                            } else {
                                opus_frame_marker(payload)
                            };
                            if frames.is_empty() {
                                assert_eq!(
                                    header.sequence_number,
                                    first_seq.wrapping_add(u16::from(marker)),
                                    "first forwarded audio sequence at PT {pt}"
                                );
                            }
                            if burst_loss && peer_advertises_chain {
                                match marker {
                                    3 => before_gap = Some(header.sequence_number),
                                    6 => assert_eq!(
                                        header.sequence_number,
                                        before_gap.unwrap().wrapping_add(3)
                                    ),
                                    _ => {}
                                }
                            }
                            frames.push((pt, payload.to_vec(), marker));
                        }
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let mut engine_events = vec![];
        engine.drain_events(&mut engine_events);
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if frames.len() >= target {
            break;
        }
    }
    assert!(
        frames.len() >= SOURCE_RED_WINDOW,
        "audio forwarding did not converge: pts={all_pts:?}, delivered={delivered:?}"
    );
    let window = &frames[frames.len() - SOURCE_RED_WINDOW..];
    for pair in window.windows(2) {
        assert_eq!(
            pair[1].2,
            pair[0].2.wrapping_add(1),
            "the window must be consecutive forwarded frames: {:?}",
            window.iter().map(|w| w.2).collect::<Vec<_>>()
        );
    }
    let markers: Vec<u8> = window.iter().map(|w| w.2).collect();
    assert!(
        delivered.len() >= SOURCE_RED_WINDOW,
        "the subscriber must depayload {SOURCE_RED_WINDOW} Opus frames, got {delivered:?}"
    );
    assert_eq!(
        &delivered[delivered.len() - SOURCE_RED_WINDOW..],
        markers.as_slice(),
        "the subscriber's RED decode yields the primary frames in order"
    );
    SourceRedWire { all_pts, frames }
}

const SOURCE_RED_WINDOW: usize = 8;

#[test]
fn red_publication_forwards_the_published_chain_verbatim_instead_of_resynthesizing() {
    let wire = single_pc_source_red(true, true);
    assert!(
        wire.all_pts.iter().all(|pt| *pt == 63),
        "a RED publication to a RED subscriber must stay on the RED payload type: {:?}",
        wire.all_pts
    );
    for (pt, payload, marker) in &wire.frames {
        let chain = str0m::rtp::RedDecoder::decode(payload)
            .expect("the egress payload is an RFC 2198 block");
        let published = published_red_chain(*marker);
        assert_eq!(
            (pt, payload.as_slice(), chain.len()),
            (&63, published.as_slice(), 2),
            "frame {marker}: the subscriber must receive the publisher's own 2-block chain byte for \
             byte. Go forwards the received packet; re-synthesizing maxRedCount=2 would add a third \
             block and charge the down budget for a frame that was never published on this leg."
        );
        assert_eq!(
            chain
                .iter()
                .map(|b| (b.pt, b.timestamp_offset, opus_frame_marker(b.payload)))
                .collect::<Vec<(u8, u32, u8)>>(),
            vec![(111, 480, marker.wrapping_sub(1)), (111, 0, *marker)],
            "frame {marker}: the redundant block is the publisher's single previous frame"
        );
    }
}

#[test]
fn red_publication_forwards_the_published_chain_with_active_red_encoding_off() {
    // Go derives the receiver from the wire codec (`receiver.Mime()` in
    // `wrappedreceiver.go:DetermineReceiver`) and `DisableRed` only governs the `len(codecs) == 1 &&
    // opus` branch that *appends* RED (`NewWrappedReceiver`), so a chain that was published survives
    // the switch. The Rust gate matches: `active_red_encoding` reaches the writer's synthesis
    // (`configure_red` -> `set_red_send`) and the verbatim path does not consult it. The pinned Go
    // side is SPEC-0077 C109-a; the stripped chain here would also re-charge a redundant block the
    // publisher already paid for on the up leg.
    let wire = single_pc_source_red(false, true);
    assert!(
        wire.all_pts.iter().all(|pt| *pt == 63),
        "a published chain must survive active_red_encoding = false: {:?}",
        wire.all_pts
    );
    for (pt, payload, marker) in &wire.frames {
        assert_eq!(
            (pt, payload.as_slice()),
            (&63, published_red_chain(*marker).as_slice()),
            "frame {marker}: the synthesis switch may not strip or re-wrap the published chain"
        );
    }
}

#[test]
fn red_passthrough_does_not_send_recovered_frames_as_extra_opus_packets() {
    let wire = source_red_wire(false, true, Some(1200));
    let markers: Vec<_> = wire.frames.iter().map(|f| f.2).collect();
    assert!(markers.windows(2).any(|w| w == [3, 6]), "{markers:?}");
    assert!(wire.all_pts.iter().all(|pt| *pt == 63));
    let carrier = wire.frames.iter().find(|f| f.2 == 6).unwrap();
    let blocks = str0m::rtp::RedDecoder::decode(&carrier.1).unwrap();
    assert_eq!(
        blocks
            .iter()
            .map(|b| opus_frame_marker(b.payload))
            .collect::<Vec<_>>(),
        [4, 5, 6]
    );
}

#[test]
fn red_primary_discards_inverted_recovery_without_losing_the_next_block() {
    // Marker 4 predates marker 3 by 160 ticks despite its higher sequence.
    let wire = source_red_wire(false, false, Some(1600));
    let markers: Vec<_> = wire.frames.iter().map(|f| f.2).collect();
    assert!(markers.windows(3).any(|w| w == [3, 5, 6]), "{markers:?}");
    assert!(!markers.contains(&4));
}

#[test]
fn variable_duration_red_burst_recovers_both_missing_opus_packets() {
    let wire = source_red_wire(false, false, Some(1200));
    let markers: Vec<_> = wire.frames.iter().map(|f| f.2).collect();
    assert!(markers.windows(4).any(|w| w == [3, 4, 5, 6]), "{markers:?}");
}

#[test]
fn red_publication_falls_back_to_the_primary_for_a_subscriber_without_red() {
    // Go's `GetPrimaryReceiverForRed` is the plain-Opus-consumer leg: a subscriber that never named
    // a chain type gets the unwrapped frame, because writing it at a payload type its own answer
    // does not list makes its stack drop every audio packet.
    let wire = single_pc_source_red(false, false);
    assert!(
        wire.all_pts.iter().all(|pt| *pt == 111),
        "the pass-through gate is the subscriber's negotiated payload types: {:?}",
        wire.all_pts
    );
    for (pt, payload, marker) in &wire.frames {
        assert_eq!(
            (pt, payload.as_slice()),
            (&111, opus_frame(*marker).as_slice()),
            "frame {marker}: the refusal arm must forward the unwrapped primary, not a chain"
        );
    }
}

/// A marker no legitimate frame uses. Its appearance on the egress names a chain the forwarder
/// invented for a frame the publisher never sent as a chain.
const POISON_MARKER: u8 = 0xFE;

/// A structurally valid RFC 2198 block whose *primary* carries a foreign payload type. str0m parses
/// the headers and then drops the packet (`un_red` refuses a foreign primary PT), so no frame is
/// formed from it, while the raw packet tap has already seen the authenticated bytes.
fn refused_red_chain(previous: u8) -> Vec<u8> {
    let chain = str0m::rtp::RedEncoder::encode(
        0,
        &opus_frame(POISON_MARKER),
        &[str0m::rtp::RedundantBlock {
            pt: 111,
            timestamp_offset: 480,
            payload: opus_frame(previous),
        }],
    );
    let blocks = str0m::rtp::RedDecoder::decode(&chain)
        .expect("the block is structurally valid, only its primary PT is foreign");
    assert_eq!(
        blocks
            .iter()
            .map(|b| (b.pt, b.is_primary))
            .collect::<Vec<(u8, bool)>>(),
        vec![(111, false), (0, true)],
        "the stimulus must be a chain the depacketizer drops, not one it truncates"
    );
    chain
}

/// Which up-leg collision to create for one RTP timestamp.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum AttributionCase {
    /// A chain the depacketizer refuses shares its timestamp with a legitimate plain Opus packet.
    RefusedChainBesidePlain,
    /// The published chain is retransmitted under a fresh sequence number (NACK shape).
    RetransmitNewSeq,
    /// Two different published chains share one timestamp, so only the sequence number tells
    /// which frame each block belongs to.
    TwoChainsOneTimestamp,
}

struct AttributionWire {
    /// `(egress PT, egress sequence number, payload)` per authenticated audio packet the subscriber
    /// received, in arrival order.
    egress: Vec<(u8, u16, Vec<u8>)>,
    /// `(egress PT, egress sequence number, length)` for every other authenticated packet, which
    /// must stay empty: an audio m-line has nothing else to send.
    other: Vec<(u8, u16, usize)>,
    /// The primary markers the subscriber's own depayloader produced.
    delivered: Vec<u8>,
    /// The RTP timestamp the stimulus packets shared.
    timestamp: u32,
    /// `(up PT, up sequence number, frame marker, bytes)` per packet the publisher wrote at that
    /// timestamp, in write order.
    stimulus: Vec<(u8, u16, u8, Vec<u8>)>,
    /// The bytes of the chain the depacketizer refused (empty for the other cases).
    refused: Vec<u8>,
    /// The marker of the first frame the stimulus timestamp carried.
    frame: u8,
}

/// How many ordinary published chains to send before and after the collision, so the assertions can
/// tell a local mis-binding apart from a broken pass-through.
const ATTRIBUTION_WARMUP: u64 = 6;
const ATTRIBUTION_TAIL: u64 = 4;

/// One publisher write on the negotiated audio stream, at a chosen sequence number.
fn write_up_audio(
    client: &mut Rtc,
    tx_mid: Mid,
    pt: str0m::media::Pt,
    seq: str0m::rtp::SeqNo,
    timestamp: u32,
    now: Instant,
    payload: &[u8],
) {
    let mut direct = client.direct_api();
    let stream = direct
        .stream_tx_by_mid(tx_mid, None)
        .expect("the published audio m-line has a sender stream");
    stream.write_rtp(str0m::rtp::RtpWrite::new(
        pt,
        seq,
        timestamp,
        now,
        payload.to_vec(),
    ));
}

#[test]
fn red_chain_does_not_cross_an_audio_source_restart() {
    let start = Instant::now();
    let mut engine = engine(start);
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let mut client = client(start);
    let mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let track = TrackSid::from("TR_red_restart");
    engine.bind_track(tid, &mid.to_string(), track.clone(), start);
    let up = engine.ups.get_mut(engine.up_by_sid[&track]).unwrap();
    up.note_red_chain(4800, 7, &published_red_chain(1));
    assert!(up.red_chain(4800, 7, 7).is_some());
    up.detected_source_restart(None, &engine.audio_params, start + Duration::from_secs(1));
    assert!(up.red_chain(4800, 7, 7).is_none());
    let current = published_red_chain(2);
    up.note_red_chain(4800, 7, &current);
    assert_eq!(&**up.red_chain(4800, 7, 7).unwrap(), current.as_slice());
}

/// Real ICE/DTLS/SRTP one-PC audio forwarding in which several inbound packets collide on one RTP
/// timestamp. This is the only situation where naming a retained chain by timestamp alone could bind
/// it to the wrong frame, so the publisher's own writes are recorded and returned with the egress.
fn single_pc_red_attribution(case: AttributionCase) -> AttributionWire {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.audio.active_red_encoding = true;
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "audio/red".into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9031".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9032".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_opus(true, true)
        .enable_raw_packets(true)
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let track = TrackSid::from("TR_red_attribution");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);
    engine.subscribe(
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_test"),
            publisher: ParticipantSid::from("PA_test"),
            track_sid: track.clone(),
            stream_id: "PA_test|TR_red_attribution".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        },
        start,
    );
    let mut rx_mid = None;
    offer(&mut engine, &mut client, tid, start, |change| {
        rx_mid = Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
    });
    let rx_mid = rx_mid.unwrap();

    let mut egress: Vec<(u8, u16, Vec<u8>)> = vec![];
    let mut all_egress: Vec<(u8, u16, usize)> = vec![];
    let mut delivered = vec![];
    let mut marker: u8 = 0;
    let mut warm = 0u64;
    let mut tail = 0u64;
    let mut stimulus: Vec<(u8, u16, u8, Vec<u8>)> = vec![];
    let mut stimulus_timestamp = 0u32;
    let mut refused = vec![];
    let mut stimulus_done = false;
    let mut frame_marker = 0u8;
    let mut previous_marker = 0u8;
    let mut ticks_since_write = 0u64;
    let mut last_writes = 0usize;

    for tick in 0..1200u64 {
        if last_writes == warm as usize + tail as usize + stimulus.len() {
            ticks_since_write += 1;
        } else {
            ticks_since_write = 0;
            last_writes = warm as usize + tail as usize + stimulus.len();
        }
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected() && !(warm >= ATTRIBUTION_WARMUP && tail >= ATTRIBUTION_TAIL) {
            let writer = client.writer(tx_mid).unwrap();
            let opus_pt = writer
                .payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                .unwrap()
                .pt();
            let red_pt = writer
                .payload_params()
                .find(|p| p.pt() == opus_pt)
                .and_then(|p| p.red())
                .expect("the answer advertises the RED payload type for the published codec");
            assert_eq!(*red_pt, 63, "the negotiated RED payload type");
            drop(writer);
            let timestamp = (tick * 480) as u32;
            let next_seq = {
                let mut direct = client.direct_api();
                direct
                    .stream_tx_by_mid(tx_mid, None)
                    .expect("the published audio m-line has a sender stream")
                    .next_seq_no()
            };
            if warm < ATTRIBUTION_WARMUP {
                write_up_audio(
                    &mut client,
                    tx_mid,
                    red_pt,
                    next_seq,
                    timestamp,
                    now,
                    &published_red_chain(marker),
                );
                marker = marker.wrapping_add(1);
                warm += 1;
            } else if !stimulus_done {
                stimulus_done = true;
                stimulus_timestamp = timestamp;
                previous_marker = marker.wrapping_sub(1);
                frame_marker = marker;
                match case {
                    // The refused chain is recorded by the raw tap but forms no frame; the frame at
                    // this timestamp comes from the plain Opus packet written right after it.
                    AttributionCase::RefusedChainBesidePlain => {
                        refused = refused_red_chain(previous_marker);
                        write_up_audio(
                            &mut client,
                            tx_mid,
                            red_pt,
                            next_seq,
                            timestamp,
                            now,
                            &refused,
                        );
                        stimulus.push((*red_pt, *next_seq as u16, POISON_MARKER, refused.clone()));
                        let plain = opus_frame(marker);
                        let plain_seq = {
                            let mut direct = client.direct_api();
                            direct
                                .stream_tx_by_mid(tx_mid, None)
                                .expect("sender stream")
                                .next_seq_no()
                        };
                        write_up_audio(
                            &mut client,
                            tx_mid,
                            opus_pt,
                            plain_seq,
                            timestamp,
                            now,
                            &plain,
                        );
                        stimulus.push((*opus_pt, *plain_seq as u16, marker, plain.clone()));
                        marker = marker.wrapping_add(1);
                    }
                    AttributionCase::RetransmitNewSeq => {
                        let chain = published_red_chain(marker);
                        write_up_audio(
                            &mut client,
                            tx_mid,
                            red_pt,
                            next_seq,
                            timestamp,
                            now,
                            &chain,
                        );
                        stimulus.push((*red_pt, *next_seq as u16, marker, chain.clone()));
                        let retry = {
                            let mut direct = client.direct_api();
                            direct
                                .stream_tx_by_mid(tx_mid, None)
                                .expect("sender stream")
                                .next_seq_no()
                        };
                        write_up_audio(&mut client, tx_mid, red_pt, retry, timestamp, now, &chain);
                        stimulus.push((*red_pt, *retry as u16, marker, chain));
                        marker = marker.wrapping_add(1);
                    }
                    AttributionCase::TwoChainsOneTimestamp => {
                        let first = published_red_chain(marker);
                        write_up_audio(
                            &mut client,
                            tx_mid,
                            red_pt,
                            next_seq,
                            timestamp,
                            now,
                            &first,
                        );
                        stimulus.push((*red_pt, *next_seq as u16, marker, first));
                        let second = published_red_chain(marker.wrapping_add(1));
                        let second_seq = {
                            let mut direct = client.direct_api();
                            direct
                                .stream_tx_by_mid(tx_mid, None)
                                .expect("sender stream")
                                .next_seq_no()
                        };
                        write_up_audio(
                            &mut client,
                            tx_mid,
                            red_pt,
                            second_seq,
                            timestamp,
                            now,
                            &second,
                        );
                        stimulus.push((*red_pt, *second_seq as u16, marker + 1, second));
                        marker = marker.wrapping_add(2);
                    }
                }
            } else {
                write_up_audio(
                    &mut client,
                    tx_mid,
                    red_pt,
                    next_seq,
                    timestamp,
                    now,
                    &published_red_chain(marker),
                );
                marker = marker.wrapping_add(1);
                tail += 1;
            }
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    });
                }
                Output::Event(Event::MediaData(d)) if d.mid == rx_mid => {
                    delivered.push(opus_frame_marker(d.data.as_ref()));
                }
                Output::Event(Event::RawPacket(packet)) => {
                    if let str0m::rtp::RawPacket::RtpRx(header, payload) = &*packet {
                        let pt = *header.payload_type;
                        if pt == 63 || pt == 111 {
                            egress.push((pt, header.sequence_number, payload.to_vec()));
                        } else {
                            all_egress.push((pt, header.sequence_number, payload.len()));
                        }
                    }
                }
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let mut engine_events = vec![];
        engine.drain_events(&mut engine_events);
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if warm >= ATTRIBUTION_WARMUP
            && stimulus_done
            && tail >= ATTRIBUTION_TAIL
            && ticks_since_write > FLUSH_TICKS
        {
            break;
        }
    }
    assert!(
        stimulus_done,
        "the attribution stimulus never ran: egress={egress:?}, delivered={delivered:?}"
    );
    assert_eq!(
        (warm, tail),
        (ATTRIBUTION_WARMUP, ATTRIBUTION_TAIL),
        "the fixture must complete its warm-up and tail writes for the assertions to compare them"
    );
    let _ = previous_marker;
    AttributionWire {
        egress,
        other: all_egress,
        delivered,
        timestamp: stimulus_timestamp,
        stimulus,
        refused,
        frame: frame_marker,
    }
}

/// Silent ticks after the last publisher write, long enough for the subscriber's own jitter buffer
/// to release frames held behind a mirrored source gap.
const FLUSH_TICKS: u64 = 260;

/// The measured egress shape per packet: payload type, sequence number, RFC 2198 block count and the
/// primary block's marker. Used in assertion messages so a failure names the wire, not a guess.
fn egress_shape(egress: &[(u8, u16, Vec<u8>)]) -> Vec<(u8, u16, usize, Option<u8>)> {
    egress
        .iter()
        .map(|(pt, seq, payload)| {
            let blocks = str0m::rtp::RedDecoder::decode(payload).ok();
            let primary = blocks
                .as_ref()
                .and_then(|b| b.last())
                .map(|b| *b.payload.last().unwrap_or(&0xFF));
            (*pt, *seq, blocks.map(|b| b.len()).unwrap_or(1), primary)
        })
        .collect()
}

/// The down leg must advance one sequence position per forwarded frame. `refused` is how many
/// inbound packets at the stimulus timestamp were authenticated but formed no frame; those keep a
/// gap downstream, the same way a source packet that never arrived does. A verbatim chain write must
/// never consume a second position, and two frames must never share one.
fn assert_egress_positions(wire: &AttributionWire, refused: usize) {
    let skipped: Vec<u16> = wire
        .egress
        .windows(2)
        .filter(|pair| pair[1].1 != pair[0].1.wrapping_add(1))
        .map(|pair| pair[0].1.wrapping_add(1))
        .collect();
    let duplicates: Vec<u16> = wire
        .egress
        .windows(2)
        .filter(|pair| pair[1].1 <= pair[0].1)
        .map(|pair| pair[1].1)
        .collect();
    assert!(
        duplicates.is_empty(),
        "the forwarded audio sequence went backwards or reused a position: {duplicates:?},          egress={:?}",
        egress_shape(&wire.egress)
    );
    assert_eq!(
        skipped.len(),
        refused,
        "only the {refused} inbound packet(s) that formed no frame may leave a downstream gap;          measured skips={skipped:?}, egress={:?}",
        egress_shape(&wire.egress)
    );
    assert!(
        wire.other.is_empty(),
        "the audio m-line sent packets outside the negotiated audio payload types: {:?}",
        wire.other
    );
}

/// Every egress packet whose primary block carries `marker` must be exactly `expected`: the
/// publisher's own bytes, not a chain this server rebuilt.
fn assert_frame_carries_the_published_chain(wire: &AttributionWire, marker: u8, expected: &[u8]) {
    let primary_marker = |payload: &[u8]| -> Option<u8> {
        str0m::rtp::RedDecoder::decode(payload)
            .ok()
            .and_then(|blocks| blocks.last().map(|p| *p.payload.last().unwrap_or(&0xFF)))
    };
    let for_frame: Vec<(u16, &Vec<u8>)> = wire
        .egress
        .iter()
        .filter(|(_, _, payload)| primary_marker(payload) == Some(marker))
        .map(|(_, seq, payload)| (*seq, payload))
        .collect();
    assert!(
        !for_frame.is_empty(),
        "frame {marker} never reached the wire: egress={:?}",
        egress_shape(&wire.egress)
    );
    for (seq, payload) in &for_frame {
        assert_eq!(
            payload.as_slice(),
            expected,
            "sequence {seq} carries frame {marker} as a {}-block chain instead of the {expected:?} \
             the publisher sent: egress={:?}",
            str0m::rtp::RedDecoder::decode(payload)
                .ok()
                .map(|b| b.len())
                .unwrap_or(1),
            egress_shape(&wire.egress)
        );
    }
}

/// How many egress packets carry `marker` as their primary block.
fn egress_copies_of(wire: &AttributionWire, marker: u8) -> usize {
    wire.egress
        .iter()
        .filter(|(_, _, payload)| {
            str0m::rtp::RedDecoder::decode(payload)
                .ok()
                .and_then(|blocks| blocks.last().map(|p| *p.payload.last().unwrap_or(&0xFF)))
                == Some(marker)
        })
        .count()
}

#[test]
fn wire_red_attribution_refuses_a_block_from_a_packet_that_formed_no_frame() {
    let wire = single_pc_red_attribution(AttributionCase::RefusedChainBesidePlain);
    let leaked: Vec<(u8, u16)> = wire
        .egress
        .iter()
        .filter(|(_, _, payload)| {
            *payload == wire.refused
                || str0m::rtp::RedDecoder::decode(payload).is_ok_and(|blocks| {
                    blocks.iter().any(|b| {
                        b.payload
                            .last()
                            .is_some_and(|marker| *marker == POISON_MARKER)
                    })
                })
        })
        .map(|(pt, seq, _)| (*pt, *seq))
        .collect();
    assert!(
        leaked.is_empty(),
        "a chain recorded from a packet that formed no frame was forwarded at timestamp {}: \
         {leaked:?}. A retained block has to be attributable to the packets of the delivered \
         frame, not to its RTP timestamp alone.",
        wire.timestamp
    );
    assert!(
        wire.delivered.contains(&wire.frame),
        "the plain Opus frame that shared the refused chain's timestamp must still reach the \
         subscriber: delivered={:?}, egress={:?}",
        wire.delivered,
        egress_shape(&wire.egress)
    );
    // The refused packet is authenticated and then dropped by the depacketizer, so the munger keeps
    // its source position as one downstream gap; the frame itself is forwarded from its own packet.
    assert_egress_positions(&wire, 1);
}

#[test]
fn wire_red_attribution_forwards_a_retransmitted_chain_verbatim() {
    let wire = single_pc_red_attribution(AttributionCase::RetransmitNewSeq);
    let published = published_red_chain(wire.frame);
    assert_eq!(
        wire.stimulus.len(),
        2,
        "the retransmit stimulus must write the same chain twice: {:?}",
        wire.stimulus
    );
    assert_eq!(
        wire.stimulus[0].3, wire.stimulus[1].3,
        "both stimulus writes must be the identical published chain"
    );
    assert_eq!(
        egress_copies_of(&wire, wire.frame),
        2,
        "the retransmission forms two frames, and Go's wrapped receiver forwards both as received: \
         egress={:?}",
        egress_shape(&wire.egress)
    );
    assert_frame_carries_the_published_chain(&wire, wire.frame, &published);
    assert!(
        wire.delivered.iter().filter(|m| **m == wire.frame).count() >= 2,
        "both copies of the retransmitted frame must be audible: delivered={:?}",
        wire.delivered
    );
    assert_egress_positions(&wire, 0);
}

#[test]
fn wire_red_attribution_binds_a_chain_to_the_frame_that_carried_it() {
    let wire = single_pc_red_attribution(AttributionCase::TwoChainsOneTimestamp);
    assert_eq!(
        wire.stimulus.len(),
        2,
        "the stimulus must publish two distinct chains on one timestamp: {:?}",
        wire.stimulus
    );
    assert_ne!(
        wire.stimulus[0].3, wire.stimulus[1].3,
        "the two chains have to differ for the binding to be observable"
    );
    for (pt, seq, marker, chain) in &wire.stimulus {
        assert_eq!(
            *pt, 63,
            "sequence {seq} must publish a chain, not a plain payload"
        );
        assert_frame_carries_the_published_chain(&wire, *marker, chain);
    }
    assert_egress_positions(&wire, 0);
}

/// The chain types this server may write to a peer are the ones the peer's own description named.
/// This is the negotiation half of the pass-through gate: the offer applied through the real
/// signalling path must land in `Transport::remote_red_pts`, which is what forward.rs consults. The
/// wire consequence is
/// [`red_publication_falls_back_to_the_primary_for_a_subscriber_without_red`].
#[test]
fn remote_red_payload_types_come_from_the_peer_description() {
    for advertises_red in [true, false] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.audio.active_red_encoding = true;
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "audio/red".into(),
            fmtp_line: String::new(),
        });
        let tid = transport(&mut engine, PcRole::Single, now);
        engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .spec
            .client_supports_red = true;
        let mut subscriber = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .enable_opus(true, advertises_red)
            .build(now);
        let mut rx_mid = None;
        let events = offer(&mut engine, &mut subscriber, tid, now, |change| {
            rx_mid =
                Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
        });
        let rx_mid = rx_mid.unwrap();
        let answer = events
            .iter()
            .find_map(|e| match e {
                MediaEvent::LocalDescription {
                    kind: SdpType::Answer,
                    sdp,
                    ..
                } => Some(sdp.as_str()),
                _ => None,
            })
            .expect("server answers a real client offer");
        let advertised = advertises_red.then(|| vec![(rx_mid.to_string(), 63u8)]);
        // The answer offers a chain type only to a peer that asked for one, so the two arms differ
        // in the SDP text itself and not merely in what the record happens to hold.
        let mut answered = crate::sdp_munge::audio_red_pts(answer);
        answered.sort_by_key(|(_, pt)| *pt);
        assert_eq!(
            answered,
            advertised.clone().unwrap_or_default(),
            "arm advertises_red={advertises_red}: chain types the server answer offers"
        );
        assert_eq!(
            engine
                .transports
                .get(&tid)
                .unwrap()
                .remote_red_pts
                .get(&rx_mid)
                .cloned(),
            advertised.map(|pairs| pairs.into_iter().map(|(_, pt)| pt).collect()),
            "arm advertises_red={advertises_red}: only a peer that lists audio/red authorizes \
             writing a chain to it"
        );
    }
}

/// [`red_chain`] with the wire leg and sequence number in the failure message: a PT 63 payload that
/// is not an RFC 2198 block, or a block that is not one whole marker-carrying Opus frame, is a
/// finding about that leg's egress rather than a fixture artifact.
fn wire_chain(leg: &str, payload: &[u8]) -> RedChain {
    let blocks = str0m::rtp::RedDecoder::decode(payload).unwrap_or_else(|error| {
        panic!(
            "{leg}: a RED payload type packet is not an RFC 2198 block ({error:?}), len={}, bytes={payload:02x?}",
            payload.len()
        )
    });
    blocks
        .iter()
        .map(|b| {
            (
                b.pt,
                b.timestamp_offset,
                opus_frame_marker_checked(leg, b.payload),
            )
        })
        .collect()
}

/// [`opus_frame_marker`] attributed to the wire leg it was read from.
fn opus_frame_marker_checked(leg: &str, payload: &[u8]) -> u8 {
    assert_eq!(
        payload,
        opus_frame(*payload.last().unwrap_or(&0xFF)).as_slice(),
        "{leg}: every RED block must be one whole marker-carrying Opus frame, got {payload:02x?}"
    );
    payload[3]
}

/// Frames the publisher sends before the subscriber track exists, so the SFU's own RED sender starts
/// the down leg with an empty frame history while the up leg already carries full chains.
const WIRE_RED_PRE_ROLL: usize = 6;
/// Frames collected after the join; the first ones are the discriminator.
const WIRE_RED_WINDOW: usize = 4;

struct WireRedJoin {
    /// `(primary marker, blocks)` per authenticated RFC 2198 payload the publisher put on the wire.
    published: Vec<(u8, RedChain)>,
    /// `(primary marker, egress PT, blocks)` per authenticated audio payload the subscriber received.
    received: Vec<(u8, u8, RedChain)>,
    /// Primary markers the subscriber's own depayload path accepted, in arrival order.
    delivered: Vec<u8>,
}

/// One-PC audio forwarding where a subscriber joins mid-stream and the publisher's redundancy is
/// authored entirely by upstream API: plain Opus at the negotiated Opus PT, the redundancy pattern
/// from [`str0m::RtcConfig::set_red_distances`], and str0m's own send-side wrapper (enabled by
/// default). No vendored surface appears on the input side, so the identical source runs against the
/// patched and the unpatched vendor, and the only difference measured is what the SFU emits.
///
/// Go hands the down leg the packet that arrived (`wrappedreceiver.go:DetermineReceiver` selects the
/// received-packet path for a RED publication with a RED consumer, and `forwardPacket` writes it), so
/// the redundancy a mid-session subscriber sees is the redundancy the publisher published. Deriving
/// it again from the SFU's own history cannot name frames it never forwarded.
fn single_pc_wire_red_join() -> WireRedJoin {
    use crate::net::Datagram;
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    use str0m::media::{Frequency, MediaTime};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.audio.active_red_encoding = true;
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "audio/red".into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Single, start);
    let server_addr: std::net::SocketAddr = "127.0.0.1:9021".parse().unwrap();
    let client_addr: std::net::SocketAddr = "127.0.0.1:9022".parse().unwrap();
    let t = engine.transports.get_mut(&tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    let mut client = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_opus(true, true)
        .set_red_distances(&[1, 2])
        .enable_raw_packets(true)
        .build(start);
    client.add_local_candidate(Candidate::host(client_addr, "udp").unwrap());
    let tx_mid = published_mid(&offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    }));
    let track = TrackSid::from("TR_wire_red");
    engine.bind_track(tid, &tx_mid.to_string(), track.clone(), start);

    let mut published: Vec<(u8, RedChain)> = vec![];
    let mut received: Vec<(u8, u8, RedChain)> = vec![];
    let mut delivered: Vec<u8> = vec![];
    let mut joined = false;
    let mut rx_mid = None;
    let mut marker: u8 = 0;
    for tick in 0..6000u64 {
        let now = start + Duration::from_millis(tick * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        if client.is_connected()
            && (!joined && published.len() < WIRE_RED_PRE_ROLL
                || joined && received.len() < WIRE_RED_WINDOW + 2)
        {
            let writer = client.writer(tx_mid).unwrap();
            let opus_pt = writer
                .payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                .unwrap()
                .pt();
            writer
                .write(
                    opus_pt,
                    now,
                    MediaTime::new(tick * 480, Frequency::FORTY_EIGHT_KHZ),
                    opus_frame(marker),
                )
                .unwrap();
            marker = marker.wrapping_add(1);
        }
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(p) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: client_addr,
                        destination: server_addr,
                        data: &p.contents,
                        received_at: now,
                    });
                }
                Output::Event(Event::MediaData(d)) if rx_mid.is_some_and(|m| d.mid == m) => {
                    delivered.push(opus_frame_marker(d.data.as_ref()));
                }
                Output::Event(Event::RawPacket(packet)) => match &*packet {
                    str0m::rtp::RawPacket::RtpTx(header, packet) if *header.payload_type == 63 => {
                        // Upstream emits the transmit leg as the whole serialized packet, while the
                        // receive leg is already just the payload; `header_len` is public, so the
                        // published chain is reachable without any vendored surface.
                        let mut payload = &packet[header.header_len..];
                        if header.has_padding {
                            payload = &payload[..payload.len() - *payload.last().unwrap() as usize];
                        }
                        let chain = wire_chain(
                            &format!("publisher egress seq={}", header.sequence_number),
                            payload,
                        );
                        published
                            .push((chain.last().expect("a chain has a primary block").2, chain));
                    }
                    str0m::rtp::RawPacket::RtpRx(header, payload) if *header.payload_type == 63 => {
                        let chain = wire_chain(
                            &format!("subscriber ingress seq={}", header.sequence_number),
                            payload,
                        );
                        received.push((
                            chain.last().expect("a chain has a primary block").2,
                            63,
                            chain,
                        ));
                    }
                    _ => {}
                },
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let mut engine_events = vec![];
        engine.drain_events(&mut engine_events);
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            client
                .handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, client_addr, &bytes).unwrap(),
                ))
                .unwrap();
        }
        if !joined && published.len() >= WIRE_RED_PRE_ROLL {
            engine.subscribe(
                DownTrackSpec {
                    strip_packet_trailer: false,
                    subscriber: ParticipantSid::from("PA_test"),
                    publisher: ParticipantSid::from("PA_test"),
                    track_sid: track.clone(),
                    stream_id: "PA_test|TR_wire_red".into(),
                    settings: TrackSettings::default(),
                    adaptive_stream: false,
                },
                now,
            );
            let events = offer(&mut engine, &mut client, tid, now, |change| {
                rx_mid =
                    Some(change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None));
            });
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
                .expect("server answers the mid-session subscription");
            assert!(
                answer
                    .lines()
                    .any(|line| line.starts_with("a=rtpmap:63 red")),
                "the subscriber must negotiate the RED payload type it will receive: {answer}"
            );
            joined = true;
        }
        if joined && received.len() >= WIRE_RED_WINDOW {
            break;
        }
    }
    assert!(
        joined && received.len() >= WIRE_RED_WINDOW,
        "the mid-session subscriber never received {WIRE_RED_WINDOW} RED frames: \
         published={published:?}, received={received:?}"
    );
    WireRedJoin {
        published,
        received,
        delivered,
    }
}

#[test]
fn wire_red_join_forwards_the_published_chain_from_the_first_frame() {
    let wire = single_pc_wire_red_join();
    let full = wire
        .published
        .iter()
        .filter(|(_, chain)| chain.len() == 3)
        .count();
    assert!(
        full >= WIRE_RED_PRE_ROLL,
        "the publisher must reach the 3-block redundancy pattern it negotiated; the first frames \
         ramp only while its own frame history fills: {:?}",
        wire.published
    );
    assert!(
        wire.received.iter().all(|(_, pt, _)| *pt == 63),
        "a RED consumer of a RED publication stays on the RED payload type: {:?}",
        wire.received
            .iter()
            .map(|(_, pt, _)| *pt)
            .collect::<Vec<u8>>()
    );
    let first = wire
        .received
        .first()
        .expect("a subscribed RED track must deliver a frame");
    assert_eq!(
        first.2.len(),
        3,
        "the first frame after a mid-session join must already carry the publisher's full chain. \
         A shorter chain means the SFU re-derives redundancy from its own history, which was empty \
         when this subscriber arrived, and frames it never forwarded. Received: {:?}",
        wire.received
    );
    for (marker, _, chain) in &wire.received {
        let published = wire
            .published
            .iter()
            .find(|(m, _)| m == marker)
            .unwrap_or_else(|| panic!("frame {marker} was forwarded but never published"))
            .1
            .clone();
        assert_eq!(
            chain.as_slice(),
            published.as_slice(),
            "frame {marker}: the subscriber must receive the publisher's own redundant blocks, not a \
             chain re-derived from the frames this SFU happened to forward on this track. Go writes \
             the packet that arrived."
        );
        assert!(
            wire.delivered.contains(marker),
            "frame {marker} must depayload cleanly at the subscriber: {:?}",
            wire.delivered
        );
    }
}

#[test]
#[ignore = "requires original fixed Go callback sequence via JOINING_CALLBACK_GO_RESULTS"]
fn actual_go_joining_connection_callback_sequence_all_eighteen_stages() {
    use serde_json::Value;
    let rows: Vec<Value> = std::fs::read_to_string(
        std::env::var("JOINING_CALLBACK_GO_RESULTS").expect("actual original source output"),
    )
    .unwrap()
    .lines()
    .map(|l| serde_json::from_str(l).unwrap())
    .collect();
    let sequences = [
        (
            "initial-ready",
            vec!["constructor", "first-connected", "repeat-connected"],
        ),
        (
            "reset-late-before-connected",
            vec![
                "constructor",
                "first-connected",
                "reset",
                "late-channel-open",
                "again-connected",
                "next-channel-open",
            ],
        ),
        (
            "normal-late-before-connected",
            vec![
                "constructor",
                "first-connected",
                "late-channel-open",
                "again-connected",
            ],
        ),
        (
            "reset-connected-before-late",
            vec![
                "constructor",
                "first-connected",
                "reset",
                "again-connected",
                "late-channel-open",
            ],
        ),
    ];
    assert_eq!(
        rows.len(),
        18,
        "all ordered original observer rows required"
    );
    let mut index = 0;
    for (id, stages) in sequences {
        let now = Instant::now();
        let mut e = engine(now);
        let tid = transport(&mut e, PcRole::Subscriber, now);
        let mut initial_callbacks = 0usize;
        let mut fully_callbacks = 0usize;
        for stage in stages {
            assert_eq!(rows[index]["id"], id);
            assert_eq!(rows[index]["stage"], stage);
            match stage {
                "constructor" => {}
                "first-connected" => {
                    let t = e.transports.get_mut(&tid).unwrap();
                    t.opened_data_kinds = [true, id == "initial-ready"];
                    if t.record_data_connection_proof() {
                        initial_callbacks += 1;
                        e.maybe_report_fully_established(tid);
                    }
                }
                "reset" => {
                    let t = e.transports.get_mut(&tid).unwrap();
                    t.reset_established_on_ice_restart = true;
                    assert!(t.consume_short_connection_reset());
                }
                "late-channel-open" => {
                    e.transports.get_mut(&tid).unwrap().opened_data_kinds[1] = true;
                    e.maybe_report_fully_established(tid);
                }
                "next-channel-open" => e.maybe_report_fully_established(tid),
                "again-connected" | "repeat-connected" => {
                    // This is the production connection proof helper. Native callers
                    // supply real DTLS/ICE readiness; the source observer also controls
                    // the original PC callback directly, without a wire claim.
                    if e.transports
                        .get_mut(&tid)
                        .unwrap()
                        .record_data_connection_proof()
                    {
                        initial_callbacks += 1;
                        e.maybe_report_fully_established(tid);
                    }
                }
                _ => unreachable!(),
            }
            let mut events = vec![];
            e.drain_events(&mut events);
            fully_callbacks += events
                .iter()
                .filter(|event| matches!(event, MediaEvent::PrimaryTransportEstablished { .. }))
                .count();
            let t = &e.transports[&tid];
            let row = &rows[index];
            assert_eq!(row["first"].as_bool(), Some(t.data_connection_seen));
            assert_eq!(row["last"].as_bool(), Some(t.fully_established_connected));
            assert_eq!(
                row["reliable_opened"].as_bool(),
                Some(t.opened_data_kinds[0])
            );
            assert_eq!(row["lossy_opened"].as_bool(), Some(t.opened_data_kinds[1]));
            assert_eq!(
                row["initial_callbacks"].as_u64(),
                Some(initial_callbacks as u64)
            );
            assert_eq!(
                row["fully_callbacks"].as_u64(),
                Some(fully_callbacks as u64)
            );
            assert_eq!(
                row["eligible"].as_bool(),
                Some(t.fully_established_connected && t.opened_data_kinds == [true, true])
            );
            index += 1;
        }
    }
    assert_eq!(index, 18);
}

// Old-public command/control regression: real native SDP offer, no answer and no
// injected connection callback. This proves resend/pending recovery, not SRTP.
#[test]
fn negotiation_debounce_counts_requests_while_waiting_for_an_answer() {
    let now = Instant::now();
    let mut e = engine(now);
    let tid = transport(&mut e, PcRole::Subscriber, now);
    e.transports.get_mut(&tid).unwrap().spec.server_data_channels = true;
    e.negotiate(tid, true, now);
    let at = now + Duration::from_millis(200);
    e.negotiate(tid, false, at);
    let due = at + Duration::from_millis(10);
    assert_eq!(e.transports[&tid].debounce_at, Some(due));
    e.handle_timeout(due);
    assert_eq!(e.transports[&tid].neg, crate::transport::NegState::Retry);
    e.negotiate(tid, false, due);
    assert_eq!(e.transports[&tid].debounce_at, Some(due + Duration::from_millis(150)));
}

#[test]
fn local_restart_before_first_answer_resends_same_offer_then_restarts_credentials() {
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut e = engine(now);
    let tid = transport(&mut e, PcRole::Subscriber, now);
    e.transports
        .get_mut(&tid)
        .unwrap()
        .spec
        .server_data_channels = true;
    e.negotiate(tid, true, now);
    let mut events = Vec::new();
    e.drain_events(&mut events);
    let (original, id) = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription {
                kind: SdpType::Offer,
                sdp,
                id,
                ..
            } => Some((sdp.clone(), *id)),
            _ => None,
        })
        .expect("real first local offer");
    assert!(!e.transports[&tid].remote_description_applied);
    e.handle_command(
        MediaCommand::ArmShortConnectionReset {
            participant: ParticipantSid::from("PA_test"),
        },
        now,
    );
    e.handle_command(MediaCommand::IceRestart { transport: tid }, now);
    events.clear();
    e.drain_events(&mut events);
    let (resent, next_id) = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription {
                kind: SdpType::Offer,
                sdp,
                id,
                ..
            } => Some((sdp.clone(), *id)),
            _ => None,
        })
        .expect("restart without an answer resends the pending local offer");
    assert_eq!(resent, original);
    assert_eq!(next_id, id + 1);
    e.negotiate(tid, true, now);
    events.clear();
    e.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, MediaEvent::LocalDescription { .. })),
        "ordinary negotiation must not repeat an already handled explicit restart"
    );
    e.handle_command(MediaCommand::IceRestart { transport: tid }, now);
    events.clear();
    e.drain_events(&mut events);
    let (repeated, repeated_id) = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription {
                kind: SdpType::Offer,
                sdp,
                id,
                ..
            } => Some((sdp.clone(), *id)),
            _ => None,
        })
        .expect("a second explicit restart really resends");
    assert_eq!(repeated, resent);
    assert_eq!(repeated_id, next_id + 1);

    assert!(!e.transports[&tid].reset_established_on_ice_restart);
    let mut peer = client(now);
    let answer = peer
        .sdp_api()
        .accept_offer(str0m::change::SdpOffer::from_sdp_string(&resent).unwrap())
        .unwrap();
    e.handle_command(
        MediaCommand::RemoteDescription {
            transport: tid,
            kind: SdpType::Answer,
            sdp: answer.to_sdp_string(),
            id: repeated_id,
        },
        now,
    );
    events.clear();
    e.drain_events(&mut events);
    let restart = events
        .iter()
        .find_map(|event| match event {
            MediaEvent::LocalDescription {
                kind: SdpType::Offer,
                sdp,
                ..
            } => Some(sdp),
            _ => None,
        })
        .expect("real pending answer causes deferred ICE restart offer");
    let ufrag = |s: &str| {
        s.lines()
            .find_map(|line| line.strip_prefix("a=ice-ufrag:"))
            .unwrap()
            .to_owned()
    };
    assert_ne!(ufrag(&original), ufrag(restart));
}

#[test]
fn local_restart_before_any_local_offer_keeps_reset_armed_without_offer() {
    use rtc_core::media_api::MediaCommand;
    let now = Instant::now();
    let mut e = engine(now);
    let tid = transport(&mut e, PcRole::Subscriber, now);
    let mut discarded = Vec::new();
    e.drain_events(&mut discarded);
    e.handle_command(
        MediaCommand::ArmShortConnectionReset {
            participant: ParticipantSid::from("PA_test"),
        },
        now,
    );
    e.handle_command(MediaCommand::IceRestart { transport: tid }, now);
    let mut events = Vec::new();
    e.drain_events(&mut events);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, MediaEvent::LocalDescription { .. }))
    );
    assert!(e.transports[&tid].reset_established_on_ice_restart);
    assert!(!e.transports[&tid].ice_restart_pending);
}

#[test]
#[ignore = "actual original Go fanout3 source observations required; admission scheduling component, not wire proof"]
fn actual_go_fanout_worker_count_and_synchronous_completion() {
    use rtc_core::media_api::{DataWrite, MediaCommand};
    use serde_json::Value;
    let text = std::fs::read_to_string(std::env::var("ORDINARY_FANOUT_RESULTS").unwrap()).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    for row in rows {
        let n = row["participants"].as_u64().unwrap() as usize;
        assert_eq!(
            row["runtime_cpus"].as_u64().unwrap() as usize,
            crate::data_fanout_cpu::count()
        );
        assert_eq!(row["returned_while_blocked"], false);
        let calls = row["calls"].as_object().unwrap();
        assert_eq!(calls.len(), n);
        let mut writes = Vec::new();
        for (sid, observed) in calls {
            assert_eq!(observed["kind"], 0);
            assert_eq!(observed["sender"], "");
            assert_eq!(observed["sequence"], 0);
            let hex = observed["wire_hex"].as_str().unwrap();
            assert_eq!(hex.len() % 2, 0);
            let raw = (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect::<Vec<_>>();
            writes.push(DataWrite {
                raw: false,
                to: ParticipantSid::from(sid.as_str()),
                kind: DataKind::Reliable,
                payload: raw.into(),
                expected_transport: None,
            });
        }
        let now = Instant::now();
        let mut e = engine(now);
        e.handle_command(MediaCommand::SendDataFanout { id: 42, writes }, now);
        let mut events = Vec::new();
        e.drain_events(&mut events);
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, MediaEvent::DataFanoutCompleted { .. }))
        );
        let mut pending = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut collect = |events: &[MediaEvent], pending: &mut Vec<u64>| {
            for event in events {
                if let MediaEvent::DataWriteAdmission {
                    request,
                    to,
                    kind,
                    payload,
                    ..
                } = event
                {
                    let observed = &calls[to.as_str()];
                    assert_eq!(*kind, DataKind::Reliable);
                    let hex = payload
                        .iter()
                        .map(|v| format!("{v:02x}"))
                        .collect::<String>();
                    assert_eq!(observed["wire_hex"], hex);
                    assert!(seen.insert(to.to_string()));
                    pending.push(*request);
                }
            }
        };
        collect(&events, &mut pending);
        assert_eq!(
            pending.len(),
            row["maximum_active"].as_u64().unwrap() as usize
        );
        let mut completed = 0;
        while let Some(request) = pending.pop() {
            // Explicit admission-component outcome. No fake native write is
            // claimed: public encrypted runtime tests exercise that separately.
            e.handle_command(
                MediaCommand::DataWriteAdmitted {
                    request,
                    write: false,
                },
                now,
            );
            events.clear();
            e.drain_events(&mut events);
            collect(&events, &mut pending);
            for event in &events {
                if let MediaEvent::DataFanoutCompleted { id } = event {
                    assert_eq!(*id, 42);
                    completed += 1;
                    assert!(pending.is_empty())
                }
            }
        }
        drop(collect);
        assert_eq!(seen.len(), n);
        assert_eq!(completed, 1);
    }
}

/// Real attach_down -> native codec feedback -> SDP production, with the
/// fixed Go configureSenderAudio sticky session-wide behavior.
#[test]
fn red_sender_disables_opus_nack_stickily_for_single_and_dual_pc_only() {
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::TrackSettings;
    for role in [PcRole::Single, PcRole::Subscriber] {
        for supports_red in [false, true] {
            let now = Instant::now();
            let mut engine = engine(now);
            engine.cfg.audio.active_red_encoding = true;
            engine.cfg.enabled_codecs.push(CodecSpec {
                mime: "audio/red".into(),
                fmtp_line: String::new(),
            });
            engine.cfg.enabled_codecs.push(CodecSpec {
                mime: "video/VP8".into(),
                fmtp_line: String::new(),
            });
            let pub_tid = transport(&mut engine, PcRole::Publisher, now);
            let mut publisher = client(now);
            let mid = published_mid(&offer(&mut engine, &mut publisher, pub_tid, now, |api| {
                api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
            }));
            let track = TrackSid::from("TR_audio_nack");
            engine.bind_track(pub_tid, &mid.to_string(), track.clone(), now);
            let sub_tid = transport(&mut engine, role, now);
            engine
                .transports
                .get_mut(&sub_tid)
                .unwrap()
                .spec
                .client_supports_red = supports_red;
            let mut subscriber_config = Rtc::builder()
                .set_crypto_provider(rtc_crypto::provider().into())
                .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
                .enable_opus(true, true);
            for payload in subscriber_config.codec_config().iter_mut() {
                if payload.spec().codec == str0m::format::Codec::Opus {
                    payload.set_fb_nack(true);
                }
            }
            let mut subscriber = subscriber_config.build(now);
            let independent = transport(&mut engine, PcRole::Subscriber, now);
            engine
                .transports
                .get_mut(&independent)
                .unwrap()
                .spec
                .participant = ParticipantSid::from("PA_isolated");
            // The participant index chooses the newest sending transport: make
            // its ownership match the isolated spec before subscribing PA_test.
            engine
                .participants
                .get_mut(&ParticipantSid::from("PA_test"))
                .unwrap()
                .retain(|id| *id != independent);
            engine
                .participants
                .insert(ParticipantSid::from("PA_isolated"), vec![independent]);
            let nack = |engine: &MediaEngine, tid| {
                engine.transports[&tid]
                    .rtc
                    .codec_config()
                    .iter()
                    .find(|p| p.spec().codec == str0m::format::Codec::Opus)
                    .unwrap()
                    .fb_nack()
            };
            assert!(nack(&engine, sub_tid));
            engine.subscribe(
                DownTrackSpec {
                    strip_packet_trailer: false,
                    subscriber: ParticipantSid::from("PA_test"),
                    publisher: ParticipantSid::from("PA_test"),
                    track_sid: track.clone(),
                    stream_id: "PA_test|TR_audio_nack".into(),
                    settings: TrackSettings::default(),
                    adaptive_stream: false,
                },
                now,
            );
            assert_eq!(nack(&engine, sub_tid), !supports_red);
            assert!(
                nack(&engine, independent),
                "NACK policy must not leak across peer connections"
            );
            assert!(
                engine.transports[&sub_tid]
                    .rtc
                    .codec_config()
                    .iter()
                    .any(|p| p.spec().codec.is_video() && p.fb_nack()),
                "video feedback is independent"
            );
            if role == PcRole::Subscriber {
                engine.handle_timeout(now + Duration::from_millis(160));
            }
            let descriptions = if role == PcRole::Single {
                offer(&mut engine, &mut subscriber, sub_tid, now, |api| {
                    api.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
                })
            } else {
                let mut events = vec![];
                engine.drain_events(&mut events);
                events
            };
            let sdp = descriptions
                .iter()
                .find_map(|event| match event {
                    MediaEvent::LocalDescription { transport, sdp, .. }
                        if *transport == sub_tid =>
                    {
                        Some(sdp)
                    }
                    _ => None,
                })
                .expect("actual sender description");
            assert_eq!(
                sdp.lines().any(|line| line.trim() == "a=rtcp-fb:111 nack"),
                !supports_red
            );
            // Detach and reattach to the same transport with a plain-Opus-only
            // source. A subsequent sender must never restore previously removed
            // feedback, including across a new/retired m-line negotiation.
            let di = engine.down_by_key[&(ParticipantSid::from("PA_test"), track.clone())];
            engine.detach_down(di, now);
            let ui = engine.up_by_sid[&track];
            engine.ups.get_mut(ui).unwrap().spec.disable_red = true;
            engine.attach_down(di, now);
            assert_eq!(nack(&engine, sub_tid), !supports_red);
            assert!(nack(&engine, independent));
        }
    }
}

/// Real ICE/DTLS/SRTP three-RID publication. Unsupported UpdateTrackSettings
/// quality must pause forwarding instead of silently selecting LOW; resuming
/// known HIGH must still wait for that RID's real VP8 keyframe.
#[test]
fn open_quality_settings_reach_three_layer_srtp_forwarding_and_keyframe_resume() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::Vp8, false, false, false, false);
}

#[test]
fn subscriber_interceptor_twcc_alone_rejects_rtx_padding_after_receiver_report() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::Vp8, true, false, false, false);
}

#[test]
fn reference_layer_dynacast_waits_for_real_sender_report_over_three_layer_srtp() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::Vp8, false, true, false, false);
}

#[test]
fn authenticated_source_restart_clears_reference_reports_before_new_layer_forwarding() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::Vp8, false, true, true, false);
}

#[test]
fn primary_padding_without_rtx_preserves_encrypted_video() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::Vp8, true, false, false, true);
}

#[test]
fn sender_clock_order_rejects_old_feedback_and_stale_frame_snapshots() {
    use str0m::media::{Frequency, MediaTime};
    use str0m::rtp::rtcp::SenderInfo;
    let report = |ssrc: u32, seconds: u64, ticks: u64| SenderInfo {
        ssrc: ssrc.into(),
        ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(seconds),
        rtp_time: MediaTime::new(ticks, Frequency::NINETY_KHZ),
        sender_packet_count: 1,
        sender_octet_count: 100,
    };
    let mut sources = crate::one_dd_forward::Sources::default();
    let first = report(42, 20, 0xffff_f000);
    // An RTCP callback can arrive while the first frame is still assembling.
    sources.report(0, first);
    assert_eq!(sources.get_report(0), Some(first));
    sources.observe_frame_source(0, 42, None);
    assert_eq!(sources.get_report(0), Some(first));
    sources.report(0, report(42, 19, 0xffff_f100));
    assert_eq!(sources.get_report(0), Some(first));
    sources.observe_frame_source(0, 42, Some(report(42, 21, 0xffff_e000)));
    assert_eq!(sources.get_report(0), Some(first));
    let wrapped = report(42, 22, 0x1_0000_0100);
    sources.report(0, wrapped);
    sources.observe_frame_source(0, 42, Some(first));
    assert_eq!(sources.get_report(0), Some(wrapped));
    let replacement = report(43, 1, 100);
    sources.observe_frame_source(0, 43, Some(replacement));
    assert_eq!(sources.get_report(0), Some(replacement));
}

#[test]
fn zero_ntp_cannot_unlock_a_simulcast_switch() {
    use str0m::rtp::rtcp::SenderInfo;
    let report = |ntp: u64| {
        let mut raw = [0u8; 24];
        raw[..4].copy_from_slice(&42u32.to_be_bytes());
        raw[4..12].copy_from_slice(&ntp.to_be_bytes());
        SenderInfo::try_from(raw.as_slice()).unwrap()
    };
    let mut sources = crate::one_dd_forward::Sources::default();
    sources.observe_frame_source(0, 42, Some(report(0)));
    assert!(sources.get_report(0).is_none());
    // A relative NTP clock and the exact Unix epoch are both nonzero on the wire.
    for ntp in [1u64 << 32, 2_208_988_800u64 << 32, 3_900_000_000u64 << 32] {
        sources.report(0, report(ntp));
        assert!(sources.get_report(0).is_some());
        sources.report(0, report(0));
        assert_eq!(
            sources.get_report(0),
            Some(report(ntp)),
            "zero cannot replace a valid clock"
        );
    }
    sources = crate::one_dd_forward::Sources::default();
    sources.observe_frame_source(0, 42, Some(report(3u64 << 32)));
    let earlier = report(1u64 << 32);
    assert_eq!(
        sources
            .get_report(0)
            .unwrap()
            .ntp_time
            .duration_since(earlier.ntp_time)
            .unwrap(),
        Duration::from_secs(2)
    );
}

#[test]
fn h264_rid_switch_waits_for_sender_reports() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::H264, false, true, true, false);
}

#[test]
fn h265_rid_switch_waits_for_sender_reports() {
    three_layer_srtp_quality_and_padding(str0m::format::Codec::H265, false, true, true, false);
}

fn three_layer_srtp_quality_and_padding(
    codec: str0m::format::Codec,
    independent_padding: bool,
    reference_sr: bool,
    source_restart: bool,
    primary_padding: bool,
) {
    run_quality_and_padding(codec, independent_padding, reference_sr, source_restart, primary_padding, true);
}

#[test]
fn node_padding_telemetry_matches_real_remote_feedback_rtx_srtp_output() {
    run_quality_and_padding(str0m::format::Codec::Vp8, true, false, false, false, false);
}

fn run_quality_and_padding(
    codec: str0m::format::Codec,
    independent_padding: bool,
    reference_sr: bool,
    source_restart: bool,
    primary_padding: bool,
    interceptor: bool,
) {
    use crate::net::Datagram;
    use rtc_core::media_api::{DownTrackSpec, MediaCommand, PublishedTrackSpec};
    use rtc_core::model::{TrackKind, TrackSettings, TrackSource, VideoLayer, VideoQuality};
    use str0m::media::{Frequency, MediaTime, Simulcast, SimulcastLayer};
    use str0m::net::{Protocol, Receive};
    use str0m::{Candidate, Event, Input, Output};
    let codec_name = &crate::codecs::dynacast_codec_name(crate::codecs::mime_of(codec));
    let h26x = matches!(codec, str0m::format::Codec::H264 | str0m::format::Codec::H265);
    let rid_frame = |layer: usize, delta: bool, tick: u64| {
        use str0m::format::Codec;
        let mut frame = vec![0x55; 64];
        match codec {
            Codec::Vp8 => {
                frame.fill(0);
                frame[..10].copy_from_slice(&[
                    0x10 | u8::from(delta),
                    0,
                    0,
                    0x9d,
                    1,
                    0x2a,
                    0x80,
                    2,
                    0x68,
                    1,
                ]);
            }
            Codec::H264 => frame[0] = if delta { 0x41 } else { 0x65 },
            Codec::H265 => frame[..3].copy_from_slice(&[if delta { 2 } else { 38 }, 1, 0x80]),
            _ => unreachable!(),
        }
        // Start with bare IDRs. Then alternate standalone SPS and IDR so
        // the receiver must acquire on a parameter set after each switch.
        if h26x && !delta && tick >= 600 && tick.is_multiple_of(60) {
            frame[0] = if codec == Codec::H264 { 0x67 } else { 0x42 };
        }
        frame[63] = layer as u8;
        frame
    };
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.rtc.congestion_control.enabled = independent_padding;
    engine.cfg.rtc.enable_rtp_stream_restart_detection = source_restart;
    if reference_sr {
        engine.cfg.video.dynacast_pause_delay = Duration::ZERO;
    }
    if independent_padding {
        // Real remote feedback / Pion interceptor mode owns explicit padding;
        // native GCC is intentionally a different producer, not switched off at runtime.
        engine.cfg.rtc.congestion_control.use_send_side_bwe = false;
        engine
            .cfg
            .rtc
            .congestion_control
            .use_send_side_bwe_interceptor = interceptor;
    }
    if independent_padding {
        // Fixed mediaengine only registers VP8 repair when video/rtx is enabled.
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/rtx".into(),
            fmtp_line: String::new(),
        });
    }
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: crate::codecs::mime_of(codec).into(),
        fmtp_line: String::new(),
    });
    let packets = RoutedPacketQueue::default();
    engine.out = Box::new(packets.clone());
    let server_addr = "127.0.0.1:9501".parse().unwrap();
    let pub_addr = "127.0.0.1:9502".parse().unwrap();
    let sub_addr = "127.0.0.1:9503".parse().unwrap();
    let pub_tid = transport(&mut engine, PcRole::Publisher, start);
    let t = engine.transports.get_mut(&pub_tid).unwrap();
    let candidate = t
        .rtc
        .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
        .unwrap()
        .clone();
    t.candidates.push(candidate);
    t.spec.primary = false;
    let sid = TrackSid::from("TR_open_quality_wire");
    let layers = [
        (VideoQuality::Low, 180),
        (VideoQuality::Medium, 360),
        (VideoQuality::High, 720),
    ]
    .map(|(quality, height)| VideoLayer {
        quality,
        width: height * 16 / 9,
        height,
        bitrate: 10_000,
        ssrc: 0,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 0,
    })
    .to_vec();
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: pub_tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                backup_codec_policy: Default::default(),
                sid: sid.clone(),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "open-quality".into(),
                layers,
                codecs: vec![],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
            },
        },
        start,
    );
    let mut publisher = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_raw_packets(true)
        .build(start);
    publisher.add_local_candidate(Candidate::host(pub_addr, "udp").unwrap());
    let publish_events = offer(&mut engine, &mut publisher, pub_tid, start, |change| {
        let mut simulcast = Simulcast::new();
        for rid in ["q", "h", "f"] {
            simulcast.add_send_layer(SimulcastLayer::new(rid));
        }
        change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("open-quality".into()),
            Some(simulcast),
        );
    });
    let tx_mid = published_mid(&publish_events);
    let mut reference_events = if reference_sr {
        publish_events
    } else {
        Vec::new()
    };
    engine.bind_track(pub_tid, &tx_mid.to_string(), sid.clone(), start);
    let sub_tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            ice_preference: Default::default(),
            one_shot: false,
            id: sub_tid,
            participant: "PA_test".into(),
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
            allow_pause: false,
        },
        IceCredentials::random(),
        vec![crate::net::LocalCandidate {
            proto: Proto::Udp,
            addr: server_addr,
            base: server_addr,
        }],
        start,
    );
    let mut subscriber = Rtc::builder()
        .set_extension(13, str0m::rtp::Extension::with_serializer(crate::av1::URI, crate::av1::Serializer))
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .enable_raw_packets(true)
        .build(start);
    subscriber.add_local_candidate(Candidate::host(sub_addr, "udp").unwrap());
    if reference_sr {
        reference_events.extend(answer_server_offer_events(
            &mut engine,
            &mut subscriber,
            sub_tid,
            start,
        ));
    } else {
        answer_server_offer(&mut engine, &mut subscriber, sub_tid, start);
    }
    engine.handle_command(
        MediaCommand::Subscribe(DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_test".into(),
            track_sid: sid.clone(),
            stream_id: "PA_test|TR_open_quality_wire".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        }),
        start,
    );
    let negotiated = start + Duration::from_millis(160);
    engine.handle_timeout(negotiated);
    if reference_sr {
        reference_events.extend(answer_server_offer_events(
            &mut engine,
            &mut subscriber,
            sub_tid,
            negotiated,
        ));
    } else {
        if primary_padding {
            let mut events = Vec::new();
            engine.drain_events(&mut events);
            let (sdp, id) = events.iter().find_map(|event| match event {
                MediaEvent::LocalDescription { transport, kind: SdpType::Offer, sdp, id, .. }
                    if *transport == sub_tid => Some((sdp, *id)),
                _ => None,
            }).unwrap();
            let answer = subscriber.sdp_api()
                .accept_offer(str0m::change::SdpOffer::from_sdp_string(sdp).unwrap())
                .unwrap().to_sdp_string();
            assert!(answer.contains("a=rtpmap:97 rtx/90000"));
            let answer = answer.lines().filter(|line| {
                !line.starts_with("a=rtpmap:97 ") && !line.starts_with("a=fmtp:97 ")
            }).map(|line| {
                if line.starts_with("m=video ") { line.replace(" 97", "") } else { line.to_owned() }
            }).collect::<Vec<_>>().join("\r\n") + "\r\n";
            engine.on_remote_description(sub_tid, SdpType::Answer, answer, id, negotiated);
            engine.run(negotiated);
        } else {
            answer_server_offer(&mut engine, &mut subscriber, sub_tid, negotiated);
        }
    }
    let di = engine.down_by_key[&("PA_test".into(), sid.clone())];
    let mut quality_events = Vec::new();
    let mut dropped_srtcp = 0usize;
    let mut delivered_srtcp = 0usize;
    let mut first_reference_report = None;
    let mut counts = [0usize; 4];
    let mut hevc_received = Vec::new();
    let mut received_before_high_keyframe = 0usize;
    // A subscriber-only interceptor PC negotiates TWCC without AST.
    // Only primary padding can bypass the RTX pacer timestamp requirement.
    let can_probe = independent_padding && (!interceptor || primary_padding);
    let mut wire_padding = (0u64, 0u64);
    let mut last_primary = None;
    let mut media_after_padding = false;
    let mut paused_probe_packets = 0;
    let mut lost_up_ssrc = None;
    let mut lost_down_ssrc = None;
    let mut lost_up = 0;
    let mut lost_down = 0;
    let mut missing_primary = std::collections::HashSet::new();
    let mut recovered_primary = 0;
    let mut peer_nack_sent = 0u64;
    let mut peer_nack_received = 0u64;
    let mut multi_sn_nack = false;
    for tick in 0..6500u64 {
        let now = negotiated + Duration::from_millis(tick);
        publisher.handle_input(Input::Timeout(now)).unwrap();
        subscriber.handle_input(Input::Timeout(now)).unwrap();
        if h26x && tick == 599 {
            assert_eq!(engine.downs.get(di).unwrap().current, -1, "bare IDR acquired a layer");
        }
        if let Some(quality) = match tick {
            2000 => Some(VideoQuality::from_i32(77)),
            3000 => Some(VideoQuality::Low),
            4000 if !reference_sr => Some(VideoQuality::High),
            4700 if reference_sr => Some(VideoQuality::from_i32(77)),
            _ => None,
        } {
            engine.handle_command(
                MediaCommand::UpdateTrackSettings {
                    subscriber: "PA_test".into(),
                    track_sid: sid.clone(),
                    settings: if primary_padding && tick == 3000 {
                        // The publication declares layer heights but no overall
                        // dimensions. Once media arrives, a small viewport
                        // must pick LOW even if the explicit quality is HIGH.
                        TrackSettings {
                            width: 240,
                            height: 160,
                            quality: VideoQuality::High,
                            ..Default::default()
                        }
                    } else {
                        TrackSettings {
                            quality,
                            ..Default::default()
                        }
                    },
                },
                now,
            );
        }
        if codec == str0m::format::Codec::H265 && matches!(tick, 1619 | 1649 | 1679) {
            // Go's unfiltered selector commits the temporal target on the
            // next selected packet, even if its payload carries a different TID.
            let down = engine.downs.get_mut(di).unwrap();
            let up = engine.ups.get(down.up).unwrap();
            let high = crate::allocator::LayerGrant { spatial: 2, temporal: 2 };
            let low = crate::allocator::LayerGrant { spatial: 2, temporal: 0 };
            if tick != 1619 {
                let expected = if tick == 1649 { high } else { low };
                assert_eq!(down.current_layer(up), expected);
                assert!(down.grant_locked(expected, up));
            }
            if tick != 1679 {
                let next = if tick == 1619 { high } else { low };
                down.subscriber_temporal_limit = 2;
                down.alloc_temporal_cap = next.temporal as u8;
                down.last_grant = next;
                if tick == 1649 {
                    assert!(!down.grant_locked(low, up));
                }
            }
        }
        if independent_padding && tick == 1700 {
            let mid = engine.downs.get(di).unwrap().mid.unwrap();
            assert!(
                engine
                    .transports
                    .get_mut(&sub_tid)
                    .unwrap()
                    .rtc
                    .writer(mid)
                    .unwrap()
                    .payload_params()
                    .any(|payload| payload.spec().codec == codec
                        && (primary_padding || payload.resend().is_some())),
                "subscriber must negotiate the requested VP8 retransmission mode"
            );
            // WriteProbePackets falls back to WritePaddingRTP before
            // checking timing extensions when RTX was not negotiated.
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            rtc.direct_api()
                .stream_tx_by_mid(mid, None)
                .unwrap()
                .set_bwe_participating(false);
            let request = rtc.direct_api().request_receiver_probe(
                826, Duration::from_millis(100), now, Some(mid),
            );
            if primary_padding {
                request.expect("primary padding without timing extensions");
            } else {
                assert_eq!(request, Err(str0m::PaddingRequestError::NoSource));
                rtc.direct_api()
                    .stream_tx_by_mid(mid, None)
                    .unwrap()
                    .set_bwe_participating(true);
                let burst = rtc.direct_api()
                    .request_padding_burst(2048, Duration::from_millis(100), now, None);
                if interceptor {
                    assert_eq!(burst, Err(str0m::PaddingRequestError::NoSource));
                } else {
                    burst.expect("actual negotiated RTX padding source");
                }
            }
        }
        if primary_padding && tick == 1709 {
            let mid = engine.downs.get(di).unwrap().mid.unwrap();
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let burst = rtc.direct_api().padding_status().unwrap();
            assert_eq!(burst.status, str0m::PaddingStatus::Completed);
            assert_eq!(burst.sent_packets, 4);
            rtc.direct_api()
                .stream_tx_by_mid(mid, None)
                .unwrap()
                .set_bwe_participating(true);
        }
        if primary_padding && tick == 1717 {
            let mid = engine.downs.get(di).unwrap().mid.unwrap();
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let mut api = rtc.direct_api();
            let stream = api.stream_tx_by_mid(mid, None).unwrap();
            let seq = stream.next_seq_no();
            stream.write_rtp(
                str0m::rtp::RtpWrite::padding_only(96.into(), seq, 120_456, now).marker(true),
            );
            engine.dirty.push(sub_tid);
        }
        if primary_padding && tick == 1718 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let mut api = rtc.direct_api();
            let probe = api.request_receiver_probe(275, Duration::from_millis(100), now, None)
                .expect("a filtered frame end permits primary probing without pause");
            assert!(api.cancel_padding(probe));
        }
        if primary_padding && tick == 1719 {
            let mid = engine.downs.get(di).unwrap().mid.unwrap();
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let mut api = rtc.direct_api();
            let stream = api.stream_tx_by_mid(mid, None).unwrap();
            let seq = stream.next_seq_no();
            stream.write_rtp(
                str0m::rtp::RtpWrite::new(96.into(), seq, 123_456, now, vec![0x10, 1, 0, 0])
                    .marker(false),
            );
            // A dropped slot advances the RTP clock without ending the frame.
            // Only a paused track can continue probing from this timestamp.
            let dropped = stream.next_seq_no();
            stream.write_rtp(str0m::rtp::RtpWrite::padding_only(
                96.into(), dropped, 126_456, now,
            ));
            engine.dirty.push(sub_tid);
        }
        if primary_padding && tick == 1720 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            assert_eq!(
                rtc.direct_api().request_receiver_probe(826, Duration::from_millis(100), now, None),
                Err(str0m::PaddingRequestError::NoSource),
                "an active sender must not interrupt an unfinished frame",
            );
            // Go WritePaddingRTP checks subscriber mute only. The publisher
            // can stop sending while this established stream carries probes.
            engine.downs.get_mut(di).unwrap().sub_muted = true;
            engine.allocate_transport(sub_tid, now);
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            assert_eq!(
                rtc.direct_api().request_receiver_probe(
                    826,
                    Duration::from_millis(100),
                    now,
                    None,
                ),
                Err(str0m::PaddingRequestError::NoSource)
            );
            let down = engine.downs.get_mut(di).unwrap();
            down.sub_muted = false;
            down.pub_muted = true;
            engine.allocate_transport(sub_tid, now);
        }
        if primary_padding && tick == 1721 {
            engine.downs.get_mut(di).unwrap().pub_muted = false;
            engine.allocate_transport(sub_tid, now);
        }
        if can_probe && tick == 1720 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            // One byte above three estimated 275-byte padding packets.
            let bytes = if primary_padding { 826 } else { 1100 };
            rtc.direct_api()
                .request_receiver_probe(bytes, Duration::from_millis(100), now, None)
                .expect("recent media probe");
        }
        if can_probe && !primary_padding && tick == 1710 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            rtc.direct_api()
                .request_receiver_probe(1, Duration::from_millis(100), now, None)
                .unwrap();
        }
        if can_probe && !primary_padding && tick == 1719 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let burst = rtc.direct_api().padding_status().unwrap();
            assert_eq!(burst.status, str0m::PaddingStatus::Completed);
            assert_eq!(burst.sent_packets, 1);
        }
        if can_probe && tick == 1749 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let burst = rtc.direct_api().padding_status().unwrap();
            assert_eq!(burst.status, str0m::PaddingStatus::Completed);
            let stats = rtc.direct_api().remote_feedback_stats();
            let replayed: u64 = stats.iter().map(|s| s.packets_probe_rtx).sum();
            if primary_padding {
                assert_eq!(replayed, 0);
                assert_eq!(burst.sent_packets, 4);
            } else {
                assert!((1..=6).contains(&burst.sent_packets));
                assert_eq!(burst.sent_packets + 1, replayed);
                assert!(stats.iter().all(|s| s.bytes_probe_rtx <= s.bytes_rtx));
            }
        }
        if can_probe && tick == 1750 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            rtc.direct_api()
                .request_probe_packets(
                    4,
                    Duration::from_millis(100),
                    now,
                    None,
                )
                .expect("packet-counted probe after byte-limited burst");
        }
        if can_probe && !primary_padding && tick == 1770 {
            let mid = engine.downs.get(di).unwrap().mid.unwrap();
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let previous = rtc.direct_api().padding_status().unwrap();
            assert_eq!(previous.status, str0m::PaddingStatus::Completed);
            assert_eq!(previous.sent_packets, 4);
            rtc.direct_api()
                .request_receiver_probe(826, Duration::from_millis(100), now, Some(mid))
                .unwrap();
            // Restart between probe selection and the first SRTP write.
            rtc.direct_api()
                .stream_tx_by_mid(mid, None)
                .unwrap()
                .flush_receiver_restart_history();
        }
        // Direct requests bypass the allocator, which normally wakes the
        // transport. Do not depend on an unrelated feedback timer to send.
        if can_probe && matches!(tick, 1700 | 1710 | 1721 | 1750 | 1770)
            && !engine.dirty.contains(&sub_tid)
        {
            engine.dirty.push(sub_tid);
        }
        if can_probe && !primary_padding && tick == 1799 {
            let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
            let burst = rtc.direct_api().padding_status().unwrap();
            assert_eq!(burst.status, str0m::PaddingStatus::Completed);
            assert_eq!(burst.sent_packets, 4, "lost replay history must fall back to padding");
        }
        if publisher.is_connected() && tick.is_multiple_of(30) {
            for (index, rid) in ["q", "h", "f"].iter().enumerate() {
                // Establish HIGH from real media before introducing lower encodings.
                if reference_sr && tick < 900 && index != 2 {
                    continue;
                }
                let writer = publisher.writer(tx_mid).unwrap().rid((*rid).into());
                let writer = if h26x {
                    writer.user_extension_value(str0m::media::H26xForwarding)
                } else {
                    writer
                };
                let pt = writer
                    .payload_params()
                    .find(|p| p.spec().codec == codec)
                    .unwrap()
                    .pt();
                // On resume Go accepts the first available keyframe. Keep all
                // RIDs sending, with the high RID providing the resume keyframe.
                let delta = (index == 2 && (4000..4350).contains(&tick))
                    || (primary_padding && tick == 1740 && index < 2);
                let mut frame = rid_frame(index, delta, tick);
                if codec == str0m::format::Codec::H265
                    && index == 2
                    && (1500..=1560).contains(&tick)
                {
                    // Invalid zero, unsupported T6, then the highest supported T3.
                    frame[1] = match tick {
                        1500 => 0,
                        1530 => 7,
                        _ => 4,
                    };
                    frame[62] = frame[1];
                }
                writer
                    .write(
                        pt,
                        now,
                        MediaTime::new(tick * 90, Frequency::NINETY_KHZ),
                        frame,
                    )
                    .unwrap();
            }
        }
        for (peer, tid, addr, receiving) in [
            (&mut publisher, pub_tid, pub_addr, false),
            (&mut subscriber, sub_tid, sub_addr, true),
        ] {
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(p) => {
                        // SRTCP leaves its version/type header unencrypted.
                        if reference_sr
                            && !receiving
                            && p.contents.len() >= 2
                            && p.contents[0] >> 6 == 2
                            && (192..=223).contains(&p.contents[1])
                        {
                            if tick < 3500 {
                                dropped_srtcp += 1;
                                continue;
                            }
                            delivered_srtcp += 1;
                        }
                        if independent_padding
                            && !receiving
                            && tick >= 750
                            && lost_up < 3
                            && p.contents.len() >= 12
                            && p.contents[0] >> 6 == 2
                            && p.contents[1] & 0x7f == 96
                        {
                            let ssrc = u32::from_be_bytes(p.contents[8..12].try_into().unwrap());
                            if lost_up_ssrc.is_none() {
                                lost_up_ssrc = Some(ssrc);
                            }
                            if lost_up_ssrc == Some(ssrc) {
                                lost_up += 1;
                                continue;
                            }
                        }
                        engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: addr,
                            destination: server_addr,
                            data: &p.contents,
                            received_at: now,
                        });
                    }
                    Output::Event(Event::RawPacket(packet)) => {
                        use str0m::rtp::{RawPacket, rtcp::Rtcp};
                        match *packet {
                            RawPacket::RtcpTx(Rtcp::Nack(ref report)) if receiving => {
                                let count = report
                                    .reports
                                    .iter()
                                    .map(|e| 1 + e.blp.count_ones() as u64)
                                    .sum::<u64>();
                                peer_nack_sent += count;
                                multi_sn_nack |= count > 1;
                            }
                            RawPacket::RtcpRx(Rtcp::Nack(ref report)) if !receiving => {
                                let count = report
                                    .reports
                                    .iter()
                                    .map(|e| 1 + e.blp.count_ones() as u64)
                                    .sum::<u64>();
                                peer_nack_received += count;
                                multi_sn_nack |= count > 1;
                            }
                            _ => {}
                        }
                    }
                    Output::Event(Event::MediaData(data)) if receiving => {
                        let layer = *data.data.last().unwrap();
                        if codec == str0m::format::Codec::H265
                            && data.data[data.data.len() - 2] != 0x55
                        {
                            hevc_received.push(data.data[data.data.len() - 2]);
                        }
                        if reference_sr {
                            match tick {
                                1000..1900 => {
                                    assert_eq!(layer, 2);
                                    counts[0] += 1;
                                }
                                2250..3000 => counts[1] += 1,
                                3300..3500 => assert_eq!(layer, 2, "only reference RID is usable"),
                                3500..4700 => {
                                    if layer == 0 {
                                        let reports =
                                            engine.downs.get(di).unwrap().reference_state().1;
                                        assert!(reports[0] && reports[2]);
                                        counts[2] += 1;
                                    } else {
                                        assert_eq!(counts[2], 0, "must stay LOW after lock");
                                    }
                                }
                                5000..6500 => counts[3] += 1,
                                _ => {}
                            }
                            continue;
                        }
                        // Allow the first pair of sender reports to arrive before
                        // expecting the requested HIGH layer on every packet.
                        if (1400..1900).contains(&tick) {
                            assert_eq!(layer, 2);
                            counts[0] += 1;
                        }
                        if (2250..2950).contains(&tick) {
                            counts[1] += 1;
                        }
                        if (3300..3900).contains(&tick) {
                            assert_eq!(layer, 0);
                            counts[2] += 1;
                        }
                        if (4200..4320).contains(&tick) && layer == 2 {
                            received_before_high_keyframe += 1;
                        }
                        if tick > 4600 {
                            assert_eq!(layer, 2);
                            counts[3] += 1;
                        }
                    }
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        engine.handle_timeout(now);
        if reference_sr {
            engine.drain_events(&mut reference_events);
            for event in reference_events.drain(..) {
                if let MediaEvent::SubscribedQuality {
                    publisher,
                    track_sid,
                    codecs,
                } = event
                {
                    assert_eq!(publisher, ParticipantSid::from("PA_test"));
                    assert_eq!(track_sid, sid);
                    println!("reference_sr tick={tick} SubscribedQuality={codecs:?}");
                    quality_events.push((tick, codecs));
                }
            }
        } else {
            engine.drain_events(&mut Vec::new());
        }
        for (destination, bytes) in packets.0.lock().unwrap().drain(..) {
            if primary_padding && destination == sub_addr && bytes.len() >= 12
                && bytes[0] >> 6 == 2 && bytes[1] & 0x7f == 96
            {
                let seq = u16::from_be_bytes([bytes[2], bytes[3]]);
                let padding = bytes[0] & 0x20 != 0;
                let ssrc = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
                let timestamp = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
                if padding && timestamp == 120_456 {
                    assert_eq!(bytes[1] & 0x80, 0, "gap padding has no wire marker");
                }
                if padding && (1720..1750).contains(&tick) {
                    paused_probe_packets += 1;
                    assert_eq!(timestamp, 126_456);
                }
                if !padding && missing_primary.remove(&(ssrc, seq, timestamp, bytes.len())) {
                    recovered_primary += 1;
                }
                if let Some((prior, was_padding)) = last_primary {
                    if padding || was_padding {
                        assert_eq!(seq, u16::wrapping_add(prior, 1));
                        media_after_padding |= !padding;
                    }
                }
                last_primary = Some((seq, padding));
            }
            if independent_padding
                && destination == sub_addr
                && tick >= 1250
                && lost_down < 3
                && bytes.len() >= 12
                && bytes[0] >> 6 == 2
                && bytes[1] & 0x7f == 96
            {
                let ssrc = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
                if lost_down_ssrc.is_none() {
                    lost_down_ssrc = Some(ssrc);
                }
                if lost_down_ssrc == Some(ssrc) {
                    let seq = u16::from_be_bytes(bytes[2..4].try_into().unwrap());
                    let timestamp = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
                    missing_primary.insert((ssrc, seq, timestamp, bytes.len()));
                    lost_down += 1;
                    continue;
                }
            }
            if destination == sub_addr
                && bytes.len() >= 12
                && bytes[0] >> 6 == 2
                && bytes[0] & 0x20 != 0
                && !(192..=223).contains(&bytes[1])
            {
                if primary_padding {
                    assert_eq!(bytes[1] & 0x7f, 96);
                    assert_eq!(u32::from_be_bytes(bytes[8..12].try_into().unwrap()), lost_down_ssrc.unwrap());
                }
                let auth_tag = subscriber.receive_srtp_auth_tag_len().unwrap();
                if primary_padding && (1700..1709).contains(&tick) {
                    // No negotiated timing value is emitted for this sender.
                    assert_eq!(bytes[0] & 0x10, 0);
                    assert_eq!(bytes.len() - auth_tag, 12 + 255);
                }
                if tick >= 1750 {
                    let mut header = 12 + 4 * usize::from(bytes[0] & 0x0f);
                    if bytes[0] & 0x10 != 0 {
                        let words = u16::from_be_bytes([bytes[header + 2], bytes[header + 3]]);
                        header += 4 + 4 * usize::from(words);
                    }
                    assert_eq!(bytes.len() - auth_tag - header, 255);
                    // Negotiating DD must not inflate a timing-only padding packet.
                    assert_eq!(&bytes[12..14], &[0xbe, 0xde]);
                    assert_eq!(header, 20);
                }
                wire_padding.0 += (bytes.len() - auth_tag) as u64;
                wire_padding.1 += 1;
            }
            let peer = if destination == pub_addr {
                &mut publisher
            } else {
                assert_eq!(destination, sub_addr);
                &mut subscriber
            };
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server_addr, destination, &bytes).unwrap(),
            ))
            .unwrap();
        }
        if tick == 1900 && codec == str0m::format::Codec::H265 {
            assert_eq!(hevc_received, [4]);
        }
        if tick == 2250 {
            assert_eq!(engine.downs.get(di).unwrap().max_spatial, -1);
            assert_eq!(engine.downs.get(di).unwrap().settings.quality.as_i32(), 77);
        }
        if reference_sr {
            let down = engine.downs.get(di).unwrap();
            let (reference, reports) = down.reference_state();
            if tick < 3500 {
                assert_eq!(
                    reports, [false; 3],
                    "tick={tick}: elapsed time and real RTP must not fabricate sender reports"
                );
                if tick >= 3200 {
                    assert_eq!(
                        down.current, 2,
                        "resume on reference HIGH until both RID reports at {tick}"
                    );
                }
            }
            if tick >= 1800 {
                assert_eq!(reference, Some(2), "reference survives OFF/LOW at {tick}");
            }
            if reports[2] && first_reference_report.is_none() {
                println!(
                    "reference_sr first real reference SR tick={tick} reference={reference:?} reports={reports:?} droppedSRTCP={dropped_srtcp} deliveredSRTCP={delivered_srtcp}"
                );
                assert!(tick >= 3500 && delivered_srtcp > 0);
                first_reference_report = Some(tick);
            }
            if [1800, 2250, 3300, 4600, 5000].contains(&tick) {
                let committed = engine
                    .ups
                    .get(down.up)
                    .unwrap()
                    .dynacast
                    .as_ref()
                    .unwrap()
                    .committed_message()
                    .unwrap();
                println!(
                    "reference_sr tick={tick} reference={reference:?} reports={reports:?} current={} max={} demand={} committed={committed:?} droppedSRTCP={dropped_srtcp} deliveredSRTCP={delivered_srtcp} media={counts:?}",
                    down.current,
                    down.max_spatial,
                    down.demand_spatial()
                );
                let expected = match tick {
                    1800 => (2, 2, 2),
                    2250 => (-1, -1, 2),
                    3300 => (2, 0, 2),
                    4600 => (0, 0, 0),
                    5000 => (-1, -1, -1),
                    _ => unreachable!(),
                };
                if tick >= 4600 {
                    assert!(
                        reports[2],
                        "real reference SR must arrive by 4600ms after SRTCP resumes at 3500ms"
                    );
                } else {
                    assert_eq!(reports, [false; 3]);
                }
                assert_eq!(
                    (down.current, down.max_spatial, down.demand_spatial()),
                    expected
                );
                assert_eq!(
                    committed,
                    crate::dynacast::message(
                        codec_name,
                        if tick == 5000 {
                            VideoQuality::Off
                        } else if tick == 4600 {
                            VideoQuality::Low
                        } else {
                            VideoQuality::High
                        }
                    ),
                    "commit LOW on the actual layer switch after SR recovery"
                );
                let mut expected_events = vec![
                    crate::dynacast::message(codec_name, VideoQuality::High),
                ];
                if tick >= 4600 {
                    expected_events.push(crate::dynacast::message(codec_name, VideoQuality::Low));
                }
                if tick == 5000 {
                    expected_events.push(crate::dynacast::message(codec_name, VideoQuality::Off));
                }
                assert_eq!(
                    quality_events
                        .iter()
                        .map(|(_, codecs)| codecs.clone())
                        .collect::<Vec<_>>(),
                    expected_events,
                    "complete quality sequence includes the delayed switch to LOW"
                );
            }
        }
    }
    assert!(
        publisher.is_connected() && subscriber.is_connected(),
        "same ICE/DTLS connections survive unsupported settings"
    );
    if reference_sr {
        println!(
            "reference_sr final droppedSRTCP={dropped_srtcp} deliveredSRTCP={delivered_srtcp} firstReferenceSR={first_reference_report:?} quality_events={quality_events:?} media[HIGH,OFF,LOW,OFF]={counts:?} connected=({}, {}) reference={:?}",
            publisher.is_connected(),
            subscriber.is_connected(),
            engine.downs.get(di).unwrap().reference_state()
        );
        assert!(engine.transports[&pub_tid].rtc.is_connected());
        assert!(engine.transports[&sub_tid].rtc.is_connected());
        assert!(dropped_srtcp > 0 && delivered_srtcp > 0);
        assert!(first_reference_report.is_some_and(|tick| (3500..=4600).contains(&tick)));
        assert!(
            counts[0] > 10 && counts[2] > 10,
            "real HIGH/LOW MediaData: {counts:?}"
        );
        assert_eq!(
            (counts[1], counts[3]),
            (0, 0),
            "both unsupported phases must be silent"
        );
        assert_eq!(
            quality_events
                .iter()
                .map(|(_, codecs)| codecs.clone())
                .collect::<Vec<_>>(),
            vec![
                crate::dynacast::message(codec_name, VideoQuality::High),
                crate::dynacast::message(codec_name, VideoQuality::Low),
                crate::dynacast::message(codec_name, VideoQuality::Off),
            ],
            "preserve every quality event through the final tick"
        );
        assert!((4700..=5000).contains(&quality_events.last().unwrap().0));
        if source_restart {
            let original_up = engine.downs.get(di).unwrap().up;
            let original_mid = engine.downs.get(di).unwrap().mid;
            let mut restarted = false;
            let mut rebuilt = false;
            let mut received_after_restart = 0;
            engine.handle_command(
                MediaCommand::UpdateTrackSettings {
                    subscriber: "PA_test".into(),
                    track_sid: sid.clone(),
                    settings: TrackSettings {
                        quality: VideoQuality::Low,
                        ..Default::default()
                    },
                },
                negotiated + Duration::from_millis(6500),
            );
            for tick in 6500..9700u64 {
                let now = negotiated + Duration::from_millis(tick);
                publisher.handle_input(Input::Timeout(now)).unwrap();
                subscriber.handle_input(Input::Timeout(now)).unwrap();
                if tick == 7000 {
                    let down = engine.downs.get_mut(di).unwrap();
                    let (reference, reports) = down.reference_state();
                    assert_eq!(reference, Some(2), "real HIGH reference survives LOW");
                    assert!(reports[2], "the old receiver has a real reference SR");
                    assert!(reports[0], "the future LOW reference also has an old SR");
                    assert_eq!((down.current, down.target), (0, 0));
                    assert!(down.last_pt.is_some(), "LOW was actually forwarded");
                    // Pause admission to observe the real restart before its keyframe rebuilds state.
                    down.negotiated = false;
                }
                if tick >= 7000 && tick <= 8200 && (tick - 7000) % 300 == 0 {
                    let pt = publisher
                        .writer(tx_mid)
                        .unwrap()
                        .payload_params()
                        .find(|p| p.spec().codec == codec)
                        .unwrap()
                        .pt();
                    let mut direct = publisher.direct_api();
                    let stream = direct.stream_tx_by_mid(tx_mid, Some("q".into())).unwrap();
                    // Spread the five rejected packets over more than one second.
                    {
                        let index = ((tick - 7000) / 300 + 1) as u32;
                        let sequence = stream.next_seq_no();
                        stream.write_rtp(
                            str0m::rtp::RtpWrite::new(
                                pt,
                                sequence,
                                index * 1000,
                                now,
                                if codec == str0m::format::Codec::Vp8 {
                                    vec![0x10, 0, 0, 0x9d, 1, 0x2a]
                                } else {
                                    rid_frame(0, false, tick)
                                },
                            )
                            .marker(true),
                        );
                    }
                }
                if tick == 8300 {
                    let down = engine.downs.get_mut(di).unwrap();
                    assert!(restarted);
                    assert_eq!(down.reference_state(), (None, [false; 3]));
                    assert!(down.last_pt.is_none());
                    down.negotiated = true;
                }
                if tick.is_multiple_of(30) && !(7000..8300).contains(&tick) {
                    for (index, rid) in ["q", "h", "f"].iter().enumerate() {
                        let writer = publisher.writer(tx_mid).unwrap().rid((*rid).into());
                        let writer = if h26x {
                            writer.user_extension_value(str0m::media::H26xForwarding)
                        } else {
                            writer
                        };
                        let pt = writer
                            .payload_params()
                            .find(|p| p.spec().codec == codec)
                            .unwrap()
                            .pt();
                        let frame = rid_frame(index, false, tick);
                        writer
                            .write(
                                pt,
                                now,
                                MediaTime::new(tick * 90, Frequency::NINETY_KHZ),
                                frame,
                            )
                            .unwrap();
                    }
                }
                for (peer, tid, addr, receiving) in [
                    (&mut publisher, pub_tid, pub_addr, false),
                    (&mut subscriber, sub_tid, sub_addr, true),
                ] {
                    loop {
                        match peer.poll_output().unwrap() {
                            Output::Transmit(packet) => {
                                // No fresh publisher SR may hide inherited report
                                // flags or release the new reference after restart.
                                if !receiving
                                    && packet.contents.len() >= 2
                                    && packet.contents[0] >> 6 == 2
                                    && (192..=223).contains(&packet.contents[1])
                                {
                                    continue;
                                }
                                engine.handle_datagram(Datagram {
                                    transport: tid,
                                    proto: Proto::Udp,
                                    source: addr,
                                    destination: server_addr,
                                    data: &packet.contents,
                                    received_at: now,
                                });
                                if !receiving && (7000..8300).contains(&tick) {
                                    let down = engine.downs.get(di).unwrap();
                                    if !restarted && down.reference_state().0.is_none() {
                                        assert_eq!(down.reference_state(), (None, [false; 3]));
                                        assert_eq!((down.current, down.target), (-1, -1));
                                        assert!(down.last_pt.is_none());
                                        let sources = &engine.ups.get(original_up).unwrap().one_dd;
                                        assert!(
                                            sources.get_report(0).is_none(),
                                            "restarted LOW retained its clock"
                                        );
                                        assert!(
                                            sources.get_report(2).is_some(),
                                            "unaffected HIGH lost its clock"
                                        );
                                        restarted = true;
                                    }
                                }
                                if !receiving && tick >= 8300 {
                                    let down = engine.downs.get(di).unwrap();
                                    if down.reference_state().0.is_some() {
                                        assert_eq!(down.reference_state(), (Some(0), [false; 3]));
                                        assert_eq!(down.current, 0);
                                        assert!(down.last_pt.is_some());
                                        rebuilt = true;
                                    }
                                }
                            }
                            Output::Event(Event::MediaData(data)) if receiving && tick >= 8400 => {
                                assert_eq!(data.data.last(), Some(&0));
                                received_after_restart += 1;
                            }
                            Output::Timeout(_) => break,
                            _ => {}
                        }
                    }
                }
                if tick == 8299 {
                    assert!(
                        restarted,
                        "paced authenticated RTP must trigger restart before admission resumes"
                    );
                }
                engine.handle_timeout(now);
                engine.drain_events(&mut Vec::new());
                for (destination, bytes) in packets.0.lock().unwrap().drain(..) {
                    let peer = if destination == pub_addr {
                        &mut publisher
                    } else {
                        assert_eq!(destination, sub_addr);
                        &mut subscriber
                    };
                    peer.handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server_addr, destination, &bytes).unwrap(),
                    ))
                    .unwrap();
                }
            }
            let down = engine.downs.get(di).unwrap();
            assert!(restarted && rebuilt && received_after_restart > 10);
            assert_eq!(down.reference_state(), (Some(0), [false; 3]));
            assert_eq!((down.current, down.target), (0, 0));
            assert_eq!(down.up, original_up);
            assert_eq!(down.mid, original_mid);
            assert_eq!(engine.up_by_mid[&(pub_tid, tx_mid)], original_up);
            assert!(publisher.is_connected() && subscriber.is_connected());
            assert!(engine.transports[&pub_tid].rtc.is_connected());
            assert!(engine.transports[&sub_tid].rtc.is_connected());
        }
        return;
    }
    assert!(
        counts[0] > 10 && counts[2] > 10 && counts[3] > 10,
        "actual authenticated selected-layer packets must arrive: {counts:?}"
    );
    assert_eq!(counts[1], 0, "unknown quality must never alias LOW");
    if independent_padding {
        assert_eq!(
            (lost_up, lost_down),
            (3, 3),
            "real authenticated RTP gaps in both directions"
        );
        assert!(
            peer_nack_sent > 0 && peer_nack_received > 0 && multi_sn_nack,
            "real multi-sequence-number NACK feedback must traverse both encrypted directions"
        );
        let up = engine.transports[&pub_tid].rtc.media_traffic_stats();
        let down = engine.transports[&sub_tid].rtc.media_traffic_stats();
        assert_eq!(up.nacks_sent, peer_nack_received);
        assert_eq!(down.nacks_received, peer_nack_sent);
        assert_eq!(
            engine.stats().nacks_incoming + engine.stats().nacks_outgoing,
            up.nacks_sent + up.nacks_received + down.nacks_sent + down.nacks_received,
            "the split directions together still count each NACK event exactly once"
        );
        assert_eq!(
            engine.stats().nacks_outgoing,
            up.nacks_received + down.nacks_received,
            "NACKs arriving on either transport are attributed to `outgoing` alone"
        );
    }
    if primary_padding {
        assert_eq!(
            recovered_primary, lost_down,
            "all dropped packets must return on the original primary stream"
        );
        assert_eq!(paused_probe_packets, 4);
        assert!(media_after_padding, "primary video must resume after padding");
    }
    let actual_padding = engine.transports[&sub_tid].rtc.media_traffic_stats();
    if independent_padding && !can_probe {
        assert_eq!(actual_padding.padding_packets_out, 0);
    } else if can_probe {
        assert!(
            actual_padding.padding_packets_out > 4 && actual_padding.padding_bytes_out > 0,
            "bounded real SRTP padding must enter its own media accounting subset"
        );
        let rtc = &mut engine.transports.get_mut(&sub_tid).unwrap().rtc;
        let probe = rtc.direct_api().padding_status().unwrap();
        assert_eq!(probe.sent_packets, 4);
        assert_eq!(probe.status, str0m::PaddingStatus::Completed);
    }
    assert_eq!(
        actual_padding.padding_bytes_out, wire_padding.0,
        "actual emitted padding RTP bytes exclude the negotiated SRTP tag"
    );
    assert_eq!(
        actual_padding.padding_packets_out, wire_padding.1,
        "one native produced padding packet is counted exactly once"
    );
    assert_eq!(
        actual_padding.bytes_out,
        actual_padding.primary_bytes_out
            + actual_padding.padding_bytes_out
            + actual_padding.retransmit_bytes_out
    );
    assert_eq!(
        received_before_high_keyframe, 0,
        "high delta frames cannot bypass keyframe gate"
    );
}

#[test]
fn node_subscribed_track_gauge_uses_actual_sdp_bound_lifecycle_not_pending_graph_size() {
    use rtc_core::media_api::{DownTrackSpec, MediaCommand};
    use rtc_core::model::TrackSettings;
    let start = Instant::now();
    let mut engine = engine(start);
    let publisher_tid = transport(&mut engine, PcRole::Publisher, start);
    engine
        .transports
        .get_mut(&publisher_tid)
        .unwrap()
        .spec
        .primary = false;
    let mut publisher = client(start);
    let events = offer(
        &mut engine,
        &mut publisher,
        publisher_tid,
        start,
        |change| {
            change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        },
    );
    let mid = published_mid(&events);
    let sid = TrackSid::from("TR_actual_subscription_gauge");
    engine.bind_track(publisher_tid, &mid.to_string(), sid.clone(), start);
    let spec = DownTrackSpec {
        strip_packet_trailer: false,
        subscriber: "PA_test".into(),
        publisher: "PA_test".into(),
        track_sid: sid.clone(),
        stream_id: "PA_test|TR_actual_subscription_gauge".into(),
        settings: TrackSettings::default(),
        adaptive_stream: false,
    };
    engine.handle_command(MediaCommand::Subscribe(spec.clone()), start);
    assert_eq!(engine.stats().downtracks, 1);
    assert_eq!(
        engine.stats().subscribed_tracks,
        0,
        "pending without transport is not a completed subscribe"
    );
    let subscriber_tid = transport(&mut engine, PcRole::Subscriber, start);
    engine.handle_timeout(start + Duration::from_millis(200));
    assert_eq!(
        engine.stats().subscribed_tracks,
        0,
        "creating/offering a real m-line still has no accepted answer"
    );
    let mut subscriber = client(start);
    answer_server_offer(
        &mut engine,
        &mut subscriber,
        subscriber_tid,
        start + Duration::from_millis(200),
    );
    assert_eq!(
        engine.stats().subscribed_tracks,
        1,
        "real accepted SDP emits SubscriptionBound"
    );
    let kinds = engine.subscribed_track_kinds();
    assert_eq!(
        kinds.sorted(),
        vec![("AUDIO".to_owned(), 1)],
        "the bound audio downtrack is the child Go's RecordTrackSubscribeSuccess adds"
    );
    assert_eq!(
        kinds.total() as usize,
        engine.stats().subscribed_tracks,
        "the kind children must partition the total the snapshot reports"
    );
    engine.handle_command(
        MediaCommand::UpdateTrackSettings {
            subscriber: "PA_test".into(),
            track_sid: sid.clone(),
            settings: TrackSettings {
                disabled: true,
                ..Default::default()
            },
        },
        start + Duration::from_millis(210),
    );
    engine.handle_timeout(start + Duration::from_millis(400));
    assert_eq!(
        engine.stats().subscribed_tracks,
        1,
        "pause must not cancel an existing subscription"
    );
    engine.handle_command(
        MediaCommand::SetPublisherMuted {
            track_sid: sid.clone(),
            muted: true,
        },
        start + Duration::from_millis(400),
    );
    assert_eq!(
        engine.stats().subscribed_tracks,
        1,
        "publisher mute is not unsubscribe"
    );
    engine.handle_command(
        MediaCommand::Unsubscribe {
            disable_blank_video: false,
            subscriber: "PA_test".into(),
            track_sid: sid.clone(),
        },
        start + Duration::from_millis(410),
    );
    assert_eq!(engine.stats().subscribed_tracks, 0);
    assert_eq!(engine.stats().downtracks, 0);
    assert_eq!(
        engine.subscribed_track_kinds().sorted(),
        vec![("AUDIO".to_owned(), 0)],
        "the child outlives the downtrack, so a scrape after unsubscribe still exports its zero"
    );
    engine.handle_command(
        MediaCommand::Subscribe(spec),
        start + Duration::from_millis(420),
    );
    engine.handle_timeout(start + Duration::from_millis(650));
    assert_eq!(
        engine.stats().subscribed_tracks,
        0,
        "new subscription requires its own real answer"
    );
    answer_server_offer(
        &mut engine,
        &mut subscriber,
        subscriber_tid,
        start + Duration::from_millis(650),
    );
    assert_eq!(engine.stats().subscribed_tracks, 1);
    engine.handle_command(
        MediaCommand::CloseTransport(subscriber_tid),
        start + Duration::from_millis(700),
    );
    assert_eq!(
        engine.stats().subscribed_tracks,
        0,
        "retired transport cannot retain the active bound gauge"
    );
    assert_eq!(
        engine.stats().downtracks,
        1,
        "pending graph is retained for reconnect but not counted active"
    );
    let kinds = engine.subscribed_track_kinds();
    assert_eq!(
        kinds.sorted(),
        vec![("AUDIO".to_owned(), 0)],
        "a rebinding never duplicates the child, and a closed transport leaves it at zero"
    );
    assert_eq!(kinds.total() as usize, engine.stats().subscribed_tracks);
}

#[path = "regression/audio_dynacast_notify.rs"]
mod audio_dynacast_notify;
#[path = "regression/audio_dynacast_sdp.rs"]
mod audio_dynacast_sdp;
#[path = "codec_regression_tests.rs"]
mod codec_regression_tests;
#[path = "regression/dynacast_notify.rs"]
mod dynacast_notify;

#[path = "receiver_traffic_tests.rs"]
mod receiver_traffic_tests;

#[test]
fn authenticated_source_restart_config_discards_only_old_partial_window_and_keeps_transport() {
    use crate::net::Datagram;
    use str0m::format::Codec;
    use str0m::net::{Protocol, Receive};
    use str0m::rtp::RtpWrite;
    use str0m::{Candidate, Input, Output};
    for enabled in [false, true] {
        let start = Instant::now();
        let mut engine = engine(start);
        let forward_stats = rtc_core::forward_stats::ForwardStats::new(
            100_000_000,
            100_000_000,
            1_000_000_000,
            start,
        )
        .unwrap();
        engine.cfg.rtc.forward_stats = Some(forward_stats.clone());
        engine.cfg.rtc.enable_rtp_stream_restart_detection = enabled;
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/VP8".into(),
            fmtp_line: String::new(),
        });
        let packets = RoutedPacketQueue::default();
        engine.out = Box::new(packets.clone());
        let tid = transport(&mut engine, PcRole::Publisher, start);
        let server_addr = "127.0.0.1:9671".parse().unwrap();
        let peer_addr = "127.0.0.1:9672".parse().unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let candidate = t
            .rtc
            .add_local_candidate(Candidate::host(server_addr, "udp").unwrap())
            .unwrap()
            .clone();
        t.candidates.push(candidate);
        t.spec.primary = false;
        let mut peer = client(start);
        peer.add_local_candidate(Candidate::host(peer_addr, "udp").unwrap());
        let announced = offer(&mut engine, &mut peer, tid, start, |api| {
            api.add_media(
                MediaKind::Video,
                Direction::SendOnly,
                None,
                Some("CID_restart".into()),
                None,
            );
        });
        let mid = published_mid(&announced);
        let sid = TrackSid::from("TR_restart");
        engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
        let original_up = engine.up_by_sid[&sid];
        let pt = peer
            .writer(mid)
            .unwrap()
            .payload_params()
            .find(|p| p.spec().codec == Codec::Vp8)
            .unwrap()
            .pt();
        let mut sent = 0u16;
        let mut first = None;
        let mut last_source = None;
        for tick in 0..7000u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
            if peer.is_connected() {
                let at = *first.get_or_insert(tick);
                if sent < 7 && tick >= at + u64::from(sent) * 260 {
                    let ts = if sent == 0 {
                        90000
                    } else if sent == 6 {
                        if enabled { 8000 } else { 93000 }
                    } else {
                        u32::from(sent) * 1000
                    };
                    peer.direct_api()
                        .stream_tx_by_mid(mid, None)
                        .unwrap()
                        .write_rtp(
                            RtpWrite::new(
                                pt,
                                (1000 + u64::from(sent)).into(),
                                ts,
                                now,
                                vec![0x10, 0, 0, 0x9d, 1, 0x2a],
                            )
                            .marker(true),
                        );
                    sent += 1;
                }
            }
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(packet) => engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: peer_addr,
                        destination: server_addr,
                        data: &packet.contents,
                        received_at: now,
                    }),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            engine.handle_timeout(now);
            for (destination, bytes) in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
                assert_eq!(destination, peer_addr);
                peer.handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
                ))
                .unwrap();
            }
            if tick == 2000 {
                assert_eq!(sent, 7, "real authenticated sender must emit all packets");
                assert!(peer.is_connected() && engine.transports[&tid].rtc.is_connected());
                let (sources, source) = engine.receiver_traffic.test_bound_sources();
                assert_eq!(
                    sources, 1,
                    "restart replaces source, never logical track/transport"
                );
                last_source = source;
            }
        }
        forward_stats.tick(start + Duration::from_secs(7));
        assert_eq!(
            forward_stats.snapshot().histogram_count,
            0,
            "actual incoming SRTP without any subscriber admission must not invent samples"
        );
        assert_eq!(engine.transports.len(), 1);
        assert_eq!(engine.up_by_sid.len(), 1);
        assert_eq!(engine.ups.len(), 1);
        assert_eq!(
            engine.up_by_sid[&sid], original_up,
            "restart must preserve exact logical track allocation"
        );
        assert_eq!(
            engine.up_by_mid[&(tid, mid)],
            original_up,
            "source must remain attached to its original transport/MID"
        );
        let windows = &engine.ups.get(original_up).unwrap().ingress_packets;
        assert_eq!(windows.len(), 1);
        assert_eq!(
            windows[0].source_and_span(),
            (last_source.unwrap(), if enabled { 2 } else { 7 }),
            "quality must use the same authenticated source generation as traffic accounting"
        );
        let traffic = engine.receiver_traffic.accepted;
        assert_eq!(
            traffic.packets_in,
            if enabled { 2 } else { 7 },
            "old unreported source must be discarded only on enabled restart; disabled sees original plus final legal packet"
        );
        if enabled {
            let now = start + Duration::from_secs(7);
            let added = offer(&mut engine, &mut peer, tid, now, |api| {
                api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
            });
            let replacement = published_mid(&added);
            assert_ne!(replacement, mid);
            assert!(engine.transports[&tid].publication_rtp.contains_key(&mid));
            engine.bind_track(tid, &replacement.to_string(), sid.clone(), now);
            assert_eq!(engine.up_by_mid[&(tid, replacement)], original_up);
            assert_eq!(engine.receiver_traffic.test_bound_sources().0, 0);
            engine.events.clear();
            engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
            assert!(
                !engine.events.iter().any(|event| matches!(
                    event,
                    MediaEvent::PublicationRtpRegistered { .. }
                )),
                "returning to a MID needs fresh authenticated RTP"
            );
            assert_eq!(engine.receiver_traffic.test_bound_sources().0, 0);
        }
        engine.unpublish(&sid, start + Duration::from_secs(8));
        assert!(engine.up_by_mid.is_empty());
        assert!(engine.up_by_sid.is_empty());
        assert_eq!(engine.ups.len(), 0);
        assert!(
            engine.receiver_traffic.test_bound_sources().0 == 0,
            "unpublish releases all bound source consumers"
        );
        engine.handle_command(
            rtc_core::media_api::MediaCommand::CloseTransport(tid),
            start + Duration::from_secs(8),
        );
        assert!(engine.transports.is_empty());
    }
}
#[path = "regression/unmanaged_bwe.rs"]
mod unmanaged_bwe;

#[test]
fn forwarding_packet_cohort_filters_buffered_and_out_of_order_without_replacing_arrivals() {
    use str0m::media::ForwardingPacket;
    let now = Instant::now();
    let mut engine = engine(now);
    let stats =
        rtc_core::forward_stats::ForwardStats::new(100_000_000, 100_000_000, 1_000_000_000, now)
            .unwrap();
    engine.cfg.rtc.forward_stats = Some(stats.clone());
    let packets = [
        ForwardingPacket {
            sequence: 0,
            spatial: None,
            temporal: None,
            extension_index: 0,
            received: now,
            out_of_order: false,
            buffered: false,
        },
        ForwardingPacket {
            sequence: 0,
            spatial: None,
            temporal: None,
            extension_index: 0,
            received: now + Duration::from_millis(4),
            out_of_order: false,
            buffered: false,
        },
        ForwardingPacket {
            sequence: 0,
            spatial: None,
            temporal: None,
            extension_index: 0,
            received: now + Duration::from_millis(3),
            out_of_order: true,
            buffered: false,
        },
        ForwardingPacket {
            sequence: 0,
            spatial: None,
            temporal: None,
            extension_index: 0,
            received: now + Duration::from_millis(2),
            out_of_order: false,
            buffered: true,
        },
    ];
    let mut admissions = crate::forward_timing::ForwardingAdmissions::new(&packets);
    admissions.accepted(0, 2, 0);
    admissions.accepted(0, 2, 0);
    engine.record_forwarding_cohort(
        &admissions,
        now + Duration::from_millis(5),
        now + Duration::from_millis(1),
    );
    stats.tick(now + Duration::from_millis(100));
    assert_eq!(stats.snapshot().histogram_count, 2);
    assert_eq!(stats.snapshot().histogram_sum_ns, 6_000_000.0);
    // Both eligible packets were written to two subscribers, so the cohort performed four
    // writes inside the 4 ms fan-out span. Each admitted packet reports that cohort's per-write
    // share, and the two filtered packets contribute neither a transit nor a processing sample.
    let output = stats.snapshot();
    assert_eq!(output.processing_count, 2);
    assert_eq!(output.processing_sum_ns, 2_000_000.0);
    assert_eq!(output.processing_per_write_ns, 1_000_000);
}

#[path = "regression/svc_forward_timing.rs"]
mod svc_forward_timing;

mod av1_target_timing;

mod av1_chain_timing;

#[path = "regression/audio_level_source.rs"]
mod audio_level_source;

mod ice_fallback_source;

#[path = "regression/pc_started_public_api.rs"]
mod pc_started_public_api;
#[path = "regression/publisher_established.rs"]
mod publisher_established;

mod selected_ice_liveness;
mod dtls_answer_role;

mod av1_original_packets;

mod rate_receiver_domains;

mod vp9_dd_original_packets;

mod dd_disappearance;

mod dd_padding;

mod playout_firefox;

#[path = "regression/dd_one_rid_counterexample.rs"]
mod dd_one_rid_counterexample;

mod video_bitrate_windows;

mod video_dd_bitrate_windows;

#[path = "regression/gap_pli.rs"]
mod gap_pli;

#[path = "regression/remote_close.rs"]
mod remote_close;

#[path = "regression/seq_gap_wire.rs"]
mod seq_gap_wire;

mod rid_publication;

mod media_counting_boundary;

#[path = "regression/batch_io_lb_threshold.rs"]
mod batch_io_lb_threshold;

#[path = "regression/allocator_probe_gate.rs"]
mod allocator_probe_gate;

#[path = "regression/flexfec_answer.rs"]
mod flexfec_answer;

#[path = "regression/flexfec_encode.rs"]
mod flexfec_encode;

#[path = "regression/flexfec_decode.rs"]
mod flexfec_decode;

#[path = "regression/flexfec_receive.rs"]
mod flexfec_receive;

#[path = "regression/flexfec_send.rs"]
mod flexfec_send;

mod publisher_codec_order;

#[test]
fn simulated_resume_reuses_negotiated_sender_and_continues_clock() {
    use str0m::media::{Frequency, MediaTime};
    let now = Instant::now();
    let (mut engine, tid, first, _peer, _) = peer_stats_connected_fixture(now);
    let down = engine.downs.get_mut(first).unwrap();
    let descriptor_number = |d: &mut crate::downtrack::DownTrack, source, frame: u16| {
        let mut ext = str0m::rtp::ExtensionValues::default();
        let [hi, lo] = frame.to_be_bytes();
        ext.user_values.set(crate::av1::RawDescriptor(std::sync::Arc::from([
            0xc0, hi, lo, 0x80, 0x01, 0xba, 0x20,
        ])));
        let mut rx = crate::av1::PacketReceiver::default();
        let parsed = rx.parse(&ext, 1, now, false).unwrap();
        let out = d.one_dd.descriptor(source, &parsed, 0).unwrap();
        u16::from_be_bytes([out.0[1], out.0[2]])
    };
    assert_eq!(descriptor_number(down, 1, u16::MAX), u16::MAX);
    let spec = down.spec.clone();
    let mid = down.mid.unwrap();
    let source = engine.ups.get(down.up).unwrap().mid;
    let last = down.out_time(MediaTime::new(90_000, Frequency::NINETY_KHZ), now);
    down.media_sent(96.into(), 96.into());
    engine.handle_command(
        rtc_core::media_api::MediaCommand::UnpublishTrackForResume {
            track_sid: spec.track_sid.clone(),
        },
        now,
    );
    assert!(!engine.down_by_mid.contains_key(&(tid, mid)));
    let at = now + Duration::from_millis(100);
    engine.bind_track(tid, &source.to_string(), spec.track_sid.clone(), at);
    engine.subscribe(spec.clone(), at);
    let next = engine.down_by_key[&(spec.subscriber, spec.track_sid)];
    let down = engine.downs.get_mut(next).unwrap();
    assert_eq!(down.mid, Some(mid));
    assert!(down.negotiated && down.bound_emitted);
    assert_eq!(engine.down_by_mid[&(tid, mid)], next);
    let resumed = down.out_time(MediaTime::new(100, Frequency::NINETY_KHZ), at);
    assert!(resumed.numer() > last.numer());
    // A new source starts at frame 7, but the subscriber saw 65535.
    assert_eq!(descriptor_number(down, 2, 7), 0);
    assert_eq!(descriptor_number(down, 2, 8), 1);
    assert!(engine.transports[&tid].pending_single.is_empty());
}

#[test]
fn simulated_resume_maps_a_new_rid_using_the_previous_sender_reports() {
    use str0m::media::{Frequency, MediaTime};
    let now = Instant::now();
    let (mut engine, tid, first, _peer, _) = peer_stats_connected_fixture(now);
    let down = engine.downs.get_mut(first).unwrap();
    let spec = down.spec.clone();
    let up = engine.ups.get_mut(down.up).unwrap();
    let source = up.mid;
    let time = |ticks| MediaTime::new(ticks, Frequency::NINETY_KHZ);
    down.observe_reference_layer(0);
    down.one_dd.start_source(1, 0);
    down.out_time(time(30_000), now);
    down.media_sent(96.into(), 96.into());
    for (layer, ticks) in [(0, 30_000), (2, 90_000)] {
        let ssrc = layer as u32 + 1;
        let report = str0m::rtp::rtcp::SenderInfo {
            ssrc: ssrc.into(),
            ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(10),
            rtp_time: time(ticks),
            sender_packet_count: 1,
            sender_octet_count: 100,
        };
        down.record_reference_source(layer as i32, ssrc);
        up.one_dd.observe_frame_source(layer, ssrc, Some(report));
    }
    engine.retire_publication(&spec.track_sid, false, now);
    let at = now + Duration::from_millis(100);
    engine.bind_track(tid, &source.to_string(), spec.track_sid.clone(), at);
    engine.subscribe(spec.clone(), at);
    let next = engine.down_by_key[&(spec.subscriber, spec.track_sid)];
    let down = engine.downs.get_mut(next).unwrap();
    let sources = &mut engine.ups.get_mut(down.up).unwrap().one_dd;
    let mapped = down.map_layer_timestamp(sources, 93_000, 0, 2);
    assert_eq!(mapped, Some(33_000));
    assert_eq!(down.one_dd.reference, Some(0));
    down.resume_packet_clock(time(93_000), mapped, at);
    assert_eq!(down.out_time(time(93_000), at).numer(), 33_000);
    // RTP from a replacement source can precede its first RTCP report.
    sources.observe_frame_source(2, 99, None);
    assert_eq!(down.map_layer_timestamp(sources, 93_000, 0, 2), None);
    down.record_reference_source(2, 99);
    assert_eq!(down.map_layer_timestamp(sources, 93_000, 0, 2), None);
}
