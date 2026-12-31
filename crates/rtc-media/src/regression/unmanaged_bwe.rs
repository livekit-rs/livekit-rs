//! Config → real engine allocation/stream → actual ICE/DTLS/SRTP RTP consumer.
//! Declared layer costs isolate the exact unmanaged accounting decision, not a
//! claimed measurement of end-to-end network capacity or decoded video pixels.
use super::*;
use crate::net::Datagram;
use rtc_core::media_api::DownTrackSpec;
use rtc_core::model::{TrackSettings, VideoLayer, VideoQuality};
use str0m::net::{Protocol, Receive};
use str0m::{Event, Input, Output};
use rtc_core::config::FeedbackMode;

fn fixture(
    start: Instant,
    mode: FeedbackMode,
    disable: bool,
    probe: bool,
    offer_ast: bool,
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    fixture_with_share(start, mode, disable, probe, offer_ast, |_| {})
}

fn fixture_with_share(
    start: Instant,
    mode: FeedbackMode,
    disable: bool,
    probe: bool,
    offer_ast: bool,
    prepare: impl FnOnce(&mut crate::uptrack::UpTrack),
) -> (MediaEngine, TransportId, usize, Rtc, PacketQueue) {
    use rtc_core::media_api::DownTrackSpec;
    use rtc_core::model::{TrackSettings, VideoLayer, VideoQuality};
    let mut engine = engine(start);
    let native = mode == FeedbackMode::NativeSendSide;
    if native && !probe && !disable {
        // Simulate a room draining old inputs well after their receive timestamps.
        engine = engine.with_allocator_estimate_clock(|| Instant::now() + Duration::from_secs(5));
    }
    engine.cfg.rtc.congestion_control.use_send_side_bwe = native;
    engine
        .cfg
        .rtc
        .congestion_control
        .use_send_side_bwe_interceptor = mode == FeedbackMode::InterceptorEstimate;
    engine
        .cfg
        .rtc
        .congestion_control
        .stream_allocator
        .disable_estimation_unmanaged_tracks = disable;
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    if probe {
        engine.cfg.enabled_codecs.push(CodecSpec {
            mime: "video/rtx".into(),
            fmtp_line: String::new(),
        });
    }
    let tid = transport(&mut engine, PcRole::Single, start);
    // Whether an unmanaged track is charged against the channel decides which
    // track is starved, and a starved track is only withheld when the allocator
    // is allowed to pause (`streamallocator.go:1185-1202`, `Pause()` at
    // `:1200`). Go's production default leaves `AllowPause` off
    // (`pkg/config/config.go:584`), so the exemption has no allocation effect
    // there at all; this fixture opts in to make the charged-versus-uncharged
    // difference observable on the managed side.
    engine.transports.get_mut(&tid).unwrap().spec.allow_pause = true;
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
    let mut builder = Rtc::builder();
    if !offer_ast {
        let mut exts = str0m::rtp::ExtensionMap::empty();
        for (id, ext) in builder.extension_map().iter() {
            if *ext != str0m::rtp::Extension::AbsoluteSendTime {
                exts.set(id, ext.clone());
            }
        }
        builder = builder.set_extension_map(exts);
    }
    let mut peer = builder
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .set_rtp_mode(true)
        .build(start);
    peer.add_local_candidate(
        str0m::Candidate::host("127.0.0.1:9402".parse().unwrap(), "udp").unwrap(),
    );
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    }));
    let sid = TrackSid::from("TR_peer_stats_allocation");
    engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
    let ui = engine.up_by_sid[&sid];
    engine.ups.get_mut(ui).unwrap().spec.source = rtc_core::model::TrackSource::ScreenShare;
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
    // Exercise the exemption with a measured 500 kbps share. The
    // advertised bitrate alone does not consume the camera budget.
    let up = engine.ups.get_mut(ui).unwrap();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 250_000, start - Duration::from_secs(4));
    up.advance_bitrate_reports(start);
    prepare(up);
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
    offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    });
    let di = engine.down_by_key[&("PA_test".into(), sid)];
    assert!(
        engine.downs.get(di).unwrap().negotiated,
        "real SDP negotiated downtrack"
    );
    engine.transports.get_mut(&tid).unwrap().connected = true;
    engine.allocate_transport(tid, start);
    assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
    assert!(!engine.downs.get(di).unwrap().bw_paused);
    (engine, tid, di, peer, packets)
}

fn add_managed_camera(
    engine: &mut MediaEngine,
    peer: &mut Rtc,
    tid: TransportId,
    now: Instant,
) -> usize {
    let mid = published_mid(&offer(engine, peer, tid, now, |api| {
        api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    }));
    let sid = TrackSid::from("TR_managed_bwe_camera");
    engine.bind_track(tid, &mid.to_string(), sid.clone(), now);
    let ui = engine.up_by_sid[&sid];
    let up = engine.ups.get_mut(ui).unwrap();
    up.spec.source = rtc_core::model::TrackSource::Camera;
    up.layers = vec![VideoLayer {
        quality: VideoQuality::High,
        width: 960,
        height: 540,
        bitrate: 200_000,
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
            stream_id: "PA_test|TR_managed_bwe_camera".into(),
            settings: TrackSettings::default(),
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

fn controlled_consumer(mode: FeedbackMode, probe: bool) {
    controlled_consumer_with_extensions(mode, probe, true);
}

fn controlled_consumer_with_extensions(mode: FeedbackMode, probe: bool, offer_ast: bool) {
    let native = mode == FeedbackMode::NativeSendSide;
    for variant in [false, true] {
        let disable = !probe && variant;
        let empty_history = probe && variant;
        let start = Instant::now();
        let (mut engine, tid, share, mut peer, packets) = fixture(start, mode, disable, probe, offer_ast);
        let camera = add_managed_camera(&mut engine, &mut peer, tid, start);
        engine.transports.get_mut(&tid).unwrap().bw_override_bps = 500_000;
        engine.allocate_transport(tid, start);
        assert!(
            !engine.downs.get(share).unwrap().bw_paused,
            "unmanaged optimal share is never withheld"
        );
        assert_eq!(
            engine.downs.get(camera).unwrap().bw_paused,
            !disable,
            "actual managed downtrack must receive restored capacity only when configured"
        );
        assert_eq!(
            engine.transports[&tid].allocated_bps,
            if disable { 700_000 } else { 500_000 },
            "statistics retain all actual configured output allocation"
        );
        let share_mid = engine.downs.get(share).unwrap().mid.unwrap();
        let camera_mid = engine.downs.get(camera).unwrap().mid.unwrap();
        let t = engine.transports.get_mut(&tid).unwrap();
        let share_ssrc = {
            let mut api = t.rtc.direct_api();
            let stream = api.stream_tx_by_mid(share_mid, None).unwrap();
            assert_eq!(stream.bwe_participating(), !disable);
            stream.ssrc()
        };
        let camera_ssrc = {
            let mut api = t.rtc.direct_api();
            let stream = api.stream_tx_by_mid(camera_mid, None).unwrap();
            assert!(
                stream.bwe_participating(),
                "managed stream keeps estimation on same transport"
            );
            stream.ssrc()
        };
        assert_eq!(
            t.remote_feedback.is_none(),
            native,
            "both actual native and Feedback owners covered"
        );
        let server_addr = "127.0.0.1:9401".parse().unwrap();
        let peer_addr = "127.0.0.1:9402".parse().unwrap();
        let mut sent = false;
        let mut received = Vec::new();
        let mut feedback = crate::feedback::Feedback::new(
            &rtc_core::config::CongestionControl::default(),
            start - Duration::from_secs(4),
        );
        feedback.update_tracks(vec![share_mid, camera_mid], 100_000);
        let mut probing = false;
        let mut owner_disabled = false;
        if probe {
            engine.transports.get_mut(&tid).unwrap().bw_override_bps = 1_000_000;
            engine.allocate_transport(tid, start);
        }
        let mut startup_headers = Vec::new();
        for tick in 0..3000u64 {
            let now = start + Duration::from_millis(tick);
            peer.handle_input(Input::Timeout(now)).unwrap();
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
                    Output::Event(Event::RtpPacket(packet)) => received.push(packet),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
            if peer.is_connected() && !sent {
                let t = engine.transports.get_mut(&tid).unwrap();
                for mid in std::iter::once(share_mid).chain((disable || probe).then_some(camera_mid)) {
                    let pt = t
                        .rtc
                        .writer(mid)
                        .unwrap()
                        .payload_params()
                        .find(|p| p.spec().codec == str0m::format::Codec::Vp8)
                        .unwrap()
                        .pt();
                    let mut exts = str0m::rtp::ExtensionValues::default();
                    if probe && mid == camera_mid {
                        let window = t.rtc.direct_api()
                            .expect_stream_rx(901234.into(), None, mid, None)
                            .video_source_window(500, 0, 0);
                        exts.user_values.set(window);
                    }
                    t.rtc
                        .direct_api()
                        .stream_tx_by_mid(mid, None)
                        .unwrap()
                        .write_rtp(
                            str0m::rtp::RtpWrite::new(
                                pt,
                                (if probe { 6_u64 } else { 1 }).into(),
                                90_000,
                                now,
                                vec![0x10, 0, 0, 0x9d, 1, 0x2a],
                            )
                            .ext_vals(exts)
                            .nackable(probe)
                            .marker(probe),
                        );
                    if probe {
                        // End above sequence five so Go can replay its six-position window.
                        // Occupy a dropped frame slot without contributing probe bytes.
                        t.rtc.direct_api()
                            .stream_tx_by_mid(mid, None)
                            .unwrap()
                            .write_rtp(str0m::rtp::RtpWrite::padding_only(
                                pt, 7.into(), 93_000, now,
                            ));
                    }
                }
                engine.dirty.push(tid);
                sent = true;
            }
            engine.handle_timeout(now);
            let outbound: Vec<_> = packets.0.lock().unwrap().drain(..).collect();
            for bytes in outbound {
                // Startup padding may already consume RTX sequence numbers.
                // Keep the headers before draining the handshake traffic.
                if native && probe && bytes.len() >= 12 && bytes[0] >> 6 == 2 {
                    startup_headers.push((u32::from_be_bytes(bytes[8..12].try_into().unwrap()), u16::from_be_bytes([bytes[2], bytes[3]])));
                }
                peer.handle_input(Input::Receive(
                    now,
                    Receive::new(Protocol::Udp, server_addr, peer_addr, &bytes).unwrap(),
                ))
                .unwrap();
                // Sans-I/O contract: drain after EACH input. RTP mode owns one
                // pending packet; a same-tick unpaced burst must not overwrite
                // its earlier authenticated share packet with the camera packet.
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
                        Output::Event(Event::RtpPacket(packet)) => received.push(packet),
                        Output::Timeout(_) => break,
                        _ => {}
                    }
                }
            }
            if probe {
                let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
                if tick == 1500 {
                    // str0m merges report blocks into SR on duplex peers.
                    // Like DownTrack.handleRTCP, wait for a standalone RR.
                    if native {
                        assert_eq!(rtc.direct_api().request_allocator_probe(1, now),
                            Err(str0m::PaddingRequestError::NoSource));
                    } else {
                        assert_eq!(
                            rtc.direct_api()
                                .request_receiver_probe(1, Duration::from_millis(100), now, Some(share_mid)),
                            Err(str0m::PaddingRequestError::NoSource)
                        );
                        assert!(feedback.maybe_start(Some(200_000), true, false, rtc, now));
                        feedback.service(rtc, true, now);
                        assert!(feedback.deadline().is_some_and(|at| at > now));
                    }
                    let mut api = peer.direct_api();
                    for (_, up) in engine.ups.iter() {
                        let ssrc = api.stream_tx_by_mid(up.mid, None).unwrap().ssrc();
                        assert!(api.remove_stream_tx(ssrc));
                    }
                    for mid in [share_mid, camera_mid] {
                        if let Some(stream) = api.stream_tx_by_mid(mid, None) {
                            let ssrc = stream.ssrc();
                            assert!(api.remove_stream_tx(ssrc));
                        }
                    }
                }
                if native || mode == FeedbackMode::InterceptorEstimate {
                    if tick == 2600 {
                        break;
                    }
                    continue;
                }
                if !probing && tick >= 2600 {
                    // The same cluster can now emit on both video senders.
                    let transport = engine.transports.get_mut(&tid).unwrap();
                    // Discover the first eligible sender without emitting, then
                    // put REMB on the other track. Tracking feedback must not
                    // reorder the senders for the real burst below.
                    let first = {
                        let mut api = transport.rtc.direct_api();
                        let id = api.request_receiver_probe(
                            1, Duration::from_millis(100), now, None,
                        ).unwrap();
                        let mid = api.padding_status().unwrap().bound.unwrap();
                        assert!(api.cancel_padding(id));
                        let other = if mid == camera_mid { share_mid } else { camera_mid };
                        let stats = api.remote_feedback_stats();
                        let reporter = stats.iter().find(|s| s.mid == other).unwrap();
                        assert!(feedback.accept_remb(&[reporter.ssrc], &stats));
                        assert_eq!(feedback.remb_mid(), Some(other));
                        mid
                    };
                    // Separate the receiver's packet clock from serialization.
                    fn delayed_send() -> Instant {
                        Instant::now() + Duration::from_secs(5)
                    }
                    transport.rtc.direct_api().set_abs_send_time_clock(Some(delayed_send));
                    let before = delayed_send();
                    let owner = transport.remote_feedback.replace(feedback).unwrap();
                    let due = engine.next_probe_deadline().expect("active receiver probe");
                    assert!(due <= now);
                    let room_tick = engine.next_tick_at;
                    engine.service_due_probes(now);
                    assert_eq!(engine.next_tick_at, room_tick);
                    assert!(engine.next_probe_deadline().is_some_and(|next| next > now));
                    let transport = engine.transports.get_mut(&tid).unwrap();
                    feedback = transport.remote_feedback.replace(owner).unwrap();
                    let mut api = transport.rtc.direct_api();
                    let last = api.last_bwe_output().unwrap();
                    assert!((before..=delayed_send()).contains(&last));
                    let stats = api.remote_feedback_stats();
                    for mid in [share_mid, camera_mid] {
                        let track = stats.iter().find(|s| s.mid == mid).unwrap();
                        assert!((before..=last).contains(&track.last_output_at.unwrap()));
                        assert_eq!(track.last_padding_at, track.last_output_at);
                    }
                    api.set_abs_send_time_clock(None);
                    let burst = transport.rtc.direct_api().padding_status().unwrap();
                    assert_eq!(burst.status, str0m::PaddingStatus::Completed);
                    assert_eq!(burst.bound, Some(first));
                    assert_eq!(burst.sent_packets, 2);
                    probing = true;
                } else if probing {
                    let status = rtc.direct_api().padding_status().unwrap();
                    if status.status == str0m::PaddingStatus::Completed {
                        if owner_disabled {
                            break;
                        }
                        assert_eq!(status.sent_packets, 2);
                        // A policy change after selection must not strand the
                        // probe or allow another repair on the exempt share.
                        if empty_history {
                            rtc.direct_api()
                                .stream_tx_by_mid(share_mid, None)
                                .unwrap()
                                .flush_receiver_restart_history();
                        }
                        rtc.direct_api()
                            .request_receiver_probe(1, Duration::from_millis(100), now, Some(share_mid))
                            .unwrap();
                        rtc.direct_api()
                            .stream_tx_by_mid(share_mid, None)
                            .unwrap()
                            .set_bwe_participating(false);
                        owner_disabled = true;
                        engine.dirty.push(tid);
                    }
                }
                continue;
            }
            if received.iter().any(|p| p.header.ssrc == share_ssrc)
                && (!disable || received.iter().any(|p| p.header.ssrc == camera_ssrc))
            {
                break;
            }
        }
        assert!(
            peer.is_connected() && sent,
            "actual ICE/DTLS handshake and RTP write required"
        );
        if mode == FeedbackMode::InterceptorEstimate && probe {
            let packet = received.iter().find(|p| p.header.ssrc == camera_ssrc).unwrap();
            assert!(packet.header.ext_vals.transport_cc.is_some());
            assert_eq!(packet.header.ext_vals.abs_send_time.is_some(), offer_ast);
            let t = engine.transports.get_mut(&tid).unwrap();
            // Go charges the 12-byte header, six payload bytes and, if
            // negotiated, the eight-byte AST block before Pion adds TWCC.
            let stats = t.rtc.direct_api().remote_feedback_stats();
            let camera = stats.iter().find(|s| s.mid == camera_mid).unwrap();
            assert_eq!(camera.bytes_primary, if offer_ast { 26 } else { 18 });
            let mut api = t.rtc.direct_api();
            assert!(api.stream_tx_by_mid(camera_mid, None).unwrap().rtx().is_some());
            let at = start + Duration::from_millis(2600);
            let burst = api.request_receiver_probe(1100, Duration::from_millis(100), at, None);
            if offer_ast {
                assert!(api.cancel_padding(burst.unwrap()));
            } else {
                assert_eq!(burst, Err(str0m::PaddingRequestError::NoSource));
            }
            break;
        }
        if native && probe {
            let due = start + Duration::from_secs(5);
            let t = engine.transports.get_mut(&tid).unwrap();
            if empty_history {
                for mid in [share_mid, camera_mid] {
                    t.rtc.direct_api().stream_tx_by_mid(mid, None).unwrap()
                        .flush_receiver_restart_history();
                }
            }
            // Exclude video startup padding emitted before this cluster.
            let before = t.rtc.direct_api().remote_feedback_stats();
            let base_padding = before.iter().map(|s| s.bytes_padding).sum::<u64>();
            let base_replay = before.iter().map(|s| s.bytes_probe_rtx).sum::<u64>();
            let base_charge = t.send_side.as_ref().unwrap().stats().probe_bucket_bytes;
            t.bw_override_bps = 0;
            t.allocator_deficient = true;
            t.allocator_ping_at = Some(due);
            // Keep the share active through the second four-second window.
            let up = engine.ups.get_mut(engine.downs.get(share).unwrap().up).unwrap();
            up.record_bitrate_bytes(0, 0, 250_000, start + Duration::from_secs(3));
            up.advance_bitrate_reports(start + Duration::from_secs(4));
            seed_probe_layer(&mut engine, camera, due, 62_500);
            engine.probe_ping(due);
            for ms in 0..100 {
                engine.handle_timeout(due + Duration::from_millis(ms));
                if engine.transports[&tid].send_side.as_ref().unwrap().stats().probe_bucket_bytes > base_charge {
                    break;
                }
            }
            let t = engine.transports.get_mut(&tid).unwrap();
            assert!(t.rtc.bwe().snapshot().unwrap().last_validation.is_none());
            let stats = t.rtc.direct_api().remote_feedback_stats();
            let replay = stats.iter().map(|s| s.bytes_probe_rtx).sum::<u64>() - base_replay;
            let padding = stats.iter().map(|s| s.bytes_padding).sum::<u64>() - base_padding;
            let charged = t.send_side.as_ref().unwrap().stats().probe_bucket_bytes - base_charge;
            assert!(charged > 0, "no native bucket emitted: {stats:?}");
            assert_eq!(charged, replay + padding, "replay={replay}, padding={padding}, before={before:?}, after={stats:?}");
            assert_eq!(replay == 0, empty_history);
            // Both cached replay and blank RTX padding use the downtrack's
            // own sequence counter. SRTP leaves SSRC and sequence visible.
            let wire = packets.0.lock().unwrap();
            let mut saw_rtx = false;
            for mid in [share_mid, camera_mid] {
                let mut api = t.rtc.direct_api();
                let Some(ssrc) = api.stream_tx_by_mid(mid, None).unwrap().rtx() else {
                    continue;
                };
                let mut burst = wire.iter()
                    .filter(|p| p.get(8..12) == Some(ssrc.to_be_bytes().as_slice()))
                    .map(|p| u16::from_be_bytes([p[2], p[3]]));
                if let Some(start) = burst.next() {
                    let mut seqs = startup_headers.iter()
                        .filter(|(source, _)| *source == *ssrc)
                        .map(|(_, seq)| *seq)
                        .chain(std::iter::once(start))
                        .chain(burst);
                    let first = seqs.next().unwrap();
                    saw_rtx = true;
                    assert!((0x8001..=0xc000).contains(&first), "initial RTX sequence {first}");
                    for (offset, seq) in seqs.enumerate() {
                        assert_eq!(seq, first.wrapping_add(offset as u16 + 1));
                    }
                }
            }
            assert!(saw_rtx);
            continue;
        }
        if probe {
            let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
            let status = rtc.direct_api().padding_status().unwrap();
            assert_eq!(status.status, str0m::PaddingStatus::Completed);
            assert!(owner_disabled);
            assert_eq!(status.sent_packets, 1);
            assert_eq!(status.mid, Some(camera_mid));
            assert!(rtc.media_traffic_stats().padding_packets_out >= 2);
            let stats = rtc.direct_api().remote_feedback_stats();
            for mid in [share_mid, camera_mid] {
                let track = stats.iter().find(|s| s.mid == mid).unwrap();
                assert_eq!(track.packets_probe_rtx, if mid == camera_mid { 2 } else { 1 });
                assert_eq!(track.packets_padding, 0);
            }
            // Invalidate the publisher after selecting its still-cached RTX
            // packet. The subscriber survives and emits blank padding instead.
            let probe_at = status.last_output_at.unwrap() + Duration::from_millis(1);
            rtc.direct_api()
                .request_receiver_probe(826, Duration::from_millis(100), probe_at, Some(camera_mid))
                .unwrap();
            assert!(rtc.direct_api().remove_stream_rx(901234.into()));
            packets.0.lock().unwrap().clear();
            for step in 0..5 {
                engine.dirty.push(tid);
                engine.handle_timeout(probe_at + Duration::from_millis(step));
            }
            let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
            let status = rtc.direct_api().padding_status().unwrap();
            assert_eq!(status.status, str0m::PaddingStatus::Completed);
            assert_eq!(status.sent_packets, 4);
            let stats = rtc.direct_api().remote_feedback_stats();
            let after = stats.iter().find(|s| s.mid == camera_mid).unwrap();
            assert_eq!(after.packets_probe_rtx, 2);
            assert_eq!(after.packets_padding, 4);
            // Go's blank RTX probe carries only the negotiated timing stamp.
            // SRTP leaves the RTP extension header visible on the wire.
            let wire = packets.0.lock().unwrap();
            let mut blanks = 0;
            for packet in wire.iter().filter(|p| p.len() >= 20 && p[0] & 0xf0 == 0xb0) {
                assert_eq!(&packet[4..8], &[0; 4]);
                assert_eq!(&packet[12..16], &[0xbe, 0xde, 0, 1]);
                assert_eq!(packet[16], 0x22, "absolute send time only");
                blanks += 1;
            }
            assert_eq!(blanks, 4);
            drop(wire);
            // A busy input batch must resume a yielded burst without a room timeout.
            let at = probe_at + Duration::from_millis(6);
            rtc.direct_api()
                .request_probe_packets(17, Duration::from_millis(100), at, Some(camera_mid))
                .unwrap();
            engine.drive_now(tid, at);
            let sent = |engine: &mut MediaEngine| {
                engine.transports.get_mut(&tid).unwrap().rtc.direct_api().padding_status().unwrap()
            };
            assert_eq!(sent(&mut engine).sent_packets, 16);
            let resume = at + Duration::from_millis(1);
            assert_eq!(engine.next_probe_deadline(), Some(resume));
            engine.service_due_probes(resume - Duration::from_nanos(1));
            assert_eq!(sent(&mut engine).sent_packets, 16);
            engine.service_due_probes(resume);
            let status = sent(&mut engine);
            assert_eq!(status.sent_packets, 17);
            assert_eq!(status.status, str0m::PaddingStatus::Completed);
            let rtc = &mut engine.transports.get_mut(&tid).unwrap().rtc;
            // The share is exempt. Rebinding the camera must not authorize
            // another probe using the previous subscription's RR.
            rtc.direct_api()
                .stream_tx_by_mid(camera_mid, None)
                .unwrap()
                .reset_receiver_report_source();
            let now = status.last_output_at.unwrap();
            assert_eq!(
                rtc.direct_api()
                    .request_receiver_probe(1, Duration::from_millis(100), now, Some(camera_mid)),
                Err(str0m::PaddingRequestError::NoSource)
            );
        }
        if probe {
            let t = engine.transports.get_mut(&tid).unwrap();
            let feedback = t.remote_feedback.as_mut().unwrap();
            let stats = t.rtc.direct_api().remote_feedback_stats();
            assert!(feedback.accept_remb(&[*camera_ssrc], &stats));
            t.rtc.direct_api().stream_tx_by_mid(camera_mid, None).unwrap()
                .set_nack_throttled(true);
            let now = t.rtc.direct_api().padding_status().unwrap().last_output_at.unwrap()
                + Duration::from_millis(100);
            let pt = t.rtc.writer(camera_mid).unwrap().payload_params()
                .find(|p| p.spec().codec == str0m::format::Codec::Vp8).unwrap().pt();
            let frame = |seq: u64| str0m::rtp::RtpWrite::new(
                pt, seq.into(), 96_000, now, vec![0x10, 0, 0, 0x9d, 1, 0x2a],
            ).marker(true);
            t.rtc.direct_api().stream_tx_by_mid(camera_mid, None).unwrap().write_rtp(frame(8).marker(false));
            engine.retire_receiver_report_source(camera);
            let t = engine.transports.get_mut(&tid).unwrap();
            let stats = t.rtc.direct_api().remote_feedback_stats();
            assert!(stats.iter().any(|s| s.mid == share_mid && s.packets_primary > 0));
            assert!(!stats.iter().any(|s| s.mid == camera_mid));
            assert_eq!(t.remote_feedback.as_ref().unwrap().remb_mid(), None);
            let mut api = t.rtc.direct_api();
            let stream = api.stream_tx_by_mid(camera_mid, None).unwrap();
            assert_eq!(stream.ssrc(), camera_ssrc);
            assert!(!stream.nack_throttled());
            assert_eq!(stream.unfinished_frame_timestamp(), None);
            // The old paced frame and the new one share an SSRC, but only the
            // latter belongs to the replacement subscription's feedback meter.
            stream.write_rtp(frame(9));
            for tick in 0..10 {
                engine.dirty.push(tid);
                engine.handle_timeout(now + Duration::from_millis(tick * 10));
            }
            let t = engine.transports.get_mut(&tid).unwrap();
            let stats = t.rtc.direct_api().remote_feedback_stats();
            let camera = stats.iter().find(|s| s.mid == camera_mid).unwrap();
            assert_eq!(camera.packets_primary, 1);
            let mut api = t.rtc.direct_api();
            let stream = api.stream_tx_by_mid(camera_mid, None).unwrap();
            let (last, previous) = stream.debug_primary_packets();
            assert_eq!(last.unwrap().1, 96_000);
            assert_eq!(previous, None);
        }
        if !probe && !disable {
            let first = received.iter().find_map(|p| p.header.ext_vals.transport_cc);
            match mode {
                FeedbackMode::NativeSendSide => assert!(matches!(first, Some(0x8000..=0xbfff))),
                FeedbackMode::InterceptorEstimate => assert_eq!(first, Some(0)),
                FeedbackMode::ReceiverEstimate => assert_eq!(first, None),
            }
        }
        let share = received
            .iter()
            .find(|p| p.header.ssrc == share_ssrc)
            .expect("actual authenticated SRTP share received");
        assert_eq!(share.payload.as_ref(), &[0x10, 0, 0, 0x9d, 1, 0x2a]);
        if disable {
            assert!(share.header.ext_vals.abs_send_time.is_none());
            assert!(share.header.ext_vals.transport_cc.is_none());
        } else if native {
            assert!(share.header.ext_vals.abs_send_time.is_none());
            assert!(share.header.ext_vals.transport_cc.is_some());
            if !probe {
                let mut api = engine.transports.get_mut(&tid).unwrap().rtc.direct_api();
                let last = api.last_bwe_output().unwrap();
                assert!(last >= start + Duration::from_secs(5));
                let stats = api.remote_feedback_stats();
                let share_stats = stats.iter().find(|s| s.mid == share_mid).unwrap();
                assert_eq!(share_stats.last_output_at, Some(last));
            }
        } else {
            assert_eq!(share.header.ext_vals.abs_send_time.is_some(), offer_ast);
            assert_eq!(share.header.ext_vals.transport_cc.is_some(), mode == FeedbackMode::InterceptorEstimate);
        }
        if disable {
            let camera = received
                .iter()
                .find(|p| p.header.ssrc == camera_ssrc)
                .expect("actual managed RTP after share exemption");
            if native {
                assert!(camera.header.ext_vals.transport_cc.is_some());
            } else {
                assert_eq!(camera.header.ext_vals.abs_send_time.is_some(), offer_ast);
            }
        }
        if mode == FeedbackMode::InterceptorEstimate && !disable {
            let t = engine.transports.get_mut(&tid).unwrap();
            let last = t.rtc.direct_api().last_bwe_output().unwrap();
            let mut cfg = engine.cfg.rtc.congestion_control.clone();
            let trend = &mut cfg.remote_bwe.channel_observer_non_probe.estimate;
            trend.required_samples = 3;
            trend.required_samples_min = 3;
            trend.collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
            let mut owner = crate::feedback::Feedback::new(&cfg, start);
            owner.update_tracks(vec![share_mid], 500_000);
            for (ms, rate) in [(1, 300_000), (2, 200_000), (3, 100_000)] {
                owner.estimate(rate, &[], &mut t.rtc, last + Duration::from_millis(ms));
            }
            assert!(owner.is_congested());
            owner.maybe_reset_paused(&mut t.rtc, true, last + Duration::from_millis(4));
            assert_eq!(owner.is_congested(), offer_ast);
            assert_eq!(owner.capacity(), 100_000);
        }
        if mode == FeedbackMode::ReceiverEstimate && !probe && !disable {
            // Three queued reports arrive outside one observation window but
            // are dispatched together, forming a single downward trend.
            let mut config = rtc_core::config::CongestionControl::default();
            let trend = &mut config.remote_bwe.channel_observer_non_probe.estimate;
            trend.required_samples = 3;
            trend.required_samples_min = 3;
            trend.collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
            trend.validity_window = rtc_core::config::PolicyDuration::from_secs(1);
            let mut feedback = crate::feedback::Feedback::new(&config, start);
            feedback.update_tracks(vec![share_mid], 500_000);
            engine.transports.get_mut(&tid).unwrap().remote_feedback = Some(feedback);
            engine = engine.with_receiver_estimate_clock(Instant::now);
            for (age, value) in [(2400, 300_000), (1200, 200_000), (0, 100_000)] {
                engine.on_bwe(
                    tid,
                    str0m::bwe::BweKind::ReceiverEstimate {
                        estimate: str0m::bwe::Bitrate::bps(value),
                        ssrcs: vec![*share_ssrc],
                    },
                    start - Duration::from_millis(age),
                );
            }
            let transport = &engine.transports[&tid];
            assert_eq!(transport.estimate_bps, Some(100_000));
            assert_eq!(transport.remote_feedback.as_ref().unwrap().capacity(), 100_000);
        }
        engine.handle_command(
            rtc_core::media_api::MediaCommand::CloseTransport(tid),
            start + Duration::from_secs(2),
        );
        assert_eq!(
            engine.stats().transports,
            0,
            "actual public close releases the transport"
        );
    }
}
#[test]
fn configured_unmanaged_exemption_drives_native_bwe_real_downtrack_and_srtp_packets() {
    controlled_consumer(FeedbackMode::NativeSendSide, false);
}
#[test]
fn configured_unmanaged_exemption_drives_feedback_owner_real_downtrack_and_srtp_packets() {
    controlled_consumer(FeedbackMode::ReceiverEstimate, false);
}

#[test]
fn interceptor_estimate_keeps_pacer_abs_send_time_and_pion_twcc_on_single_pc() {
    controlled_consumer(FeedbackMode::InterceptorEstimate, false);
}

#[test]
fn interceptor_twcc_alone_does_not_delay_paused_reset() {
    controlled_consumer_with_extensions(FeedbackMode::InterceptorEstimate, false, false);
}

#[test]
fn interceptor_rtx_probe_requires_a_pacer_stamp_after_rr() {
    for ast in [true, false] {
        controlled_consumer_with_extensions(FeedbackMode::InterceptorEstimate, true, ast);
    }
}

#[test]
fn native_probe_buckets_meter_real_rtx_and_empty_history_padding() {
    controlled_consumer(FeedbackMode::NativeSendSide, true);
}

#[test]
fn receiver_probe_uses_remaining_bytes_on_second_video_track() {
    controlled_consumer(FeedbackMode::ReceiverEstimate, true);
}

#[test]
fn single_layer_svc_share_uses_negotiated_codec_layers_for_exemption() {
    use rtc_core::model::TrackCodec;
    let now = Instant::now();
    for managed in [false, true] {
        let (mut engine, tid, share, _, _) = fixture_with_share(
            now, FeedbackMode::NativeSendSide, true, false, true, |up| {
                up.svc = true;
                up.mime = "video/vp9".into();
                up.spec.layers = vec![up.layers[0].clone(); 2];
                up.spec.codecs = vec![TrackCodec {
                    mime_type: "video/VP9".into(),
                    cid: "share".into(),
                    mid: "0".into(),
                    sdp_cid: String::new(),
                    // An empty matching codec falls back to the two track-level layers.
                    layers: if managed { vec![] } else { up.layers.clone() },
                    layer_mode: Default::default(),
                }];
            },
        );
        let mid = engine.downs.get(share).unwrap().mid.unwrap();
        engine.transports.get_mut(&tid).unwrap().bw_override_bps = 1;
        // A later metadata update changes eligibility only for new bindings.
        let ui = engine.downs.get(share).unwrap().up;
        let up = engine.ups.get_mut(ui).unwrap();
        assert_eq!(up.unmanaged_screenshare(), !managed);
        up.spec.codecs[0].layers = if managed { up.layers.clone() } else { vec![] };
        assert_eq!(up.unmanaged_screenshare(), managed);
        engine.allocate_transport(tid, now);
        assert_eq!(engine.downs.get(share).unwrap().bw_paused, managed);
        if !managed {
            assert_eq!(engine.transports[&tid].allocated_bps, 500_000);
        }
        let t = engine.transports.get_mut(&tid).unwrap();
        let mut api = t.rtc.direct_api();
        assert_eq!(
            api.stream_tx_by_mid(mid, None).unwrap().bwe_participating(),
            managed
        );
    }
}

#[test]
fn only_registered_unmanaged_shares_skip_bandwidth_estimation() {
    let now = Instant::now();
    let (mut engine, tid, share, _, _) =
        fixture(now, FeedbackMode::NativeSendSide, true, false, true);
    let mid = engine.downs.get(share).unwrap().mid.unwrap();
    for (negotiated, failed, participating) in [
        (false, false, true),
        (true, false, false),
        (true, true, true),
    ] {
        let down = engine.downs.get_mut(share).unwrap();
        down.negotiated = negotiated;
        down.codec_failed = failed;
        engine.allocate_transport(tid, now);
        let t = engine.transports.get_mut(&tid).unwrap();
        let mut api = t.rtc.direct_api();
        assert_eq!(
            api.stream_tx_by_mid(mid, None).unwrap().bwe_participating(),
            participating,
            "negotiated={negotiated}, failed={failed}"
        );
    }
}

#[test]
fn bandwidth_pause_updates_subscriber_quality_once_before_next_tick() {
    use rtc_core::media_api::{MediaEvent, QualityTrack};
    use rtc_core::model::ConnectionQuality;

    let now = Instant::now();
    let (mut engine, tid, _, mut peer, _) =
        fixture(now, FeedbackMode::NativeSendSide, false, false, true);
    let camera = add_managed_camera(&mut engine, &mut peer, tid, now);
    let spec = &engine.downs.get(camera).unwrap().spec;
    let track = QualityTrack::Subscribed(spec.track_sid.clone());
    let subscriber = spec.subscriber.clone();
    engine.events.clear();
    engine.transports.get_mut(&tid).unwrap().bw_override_bps = 500_000;
    engine.allocate_transport(tid, now);
    engine.allocate_transport(tid, now + Duration::from_millis(10));
    assert!(engine.downs.get(camera).unwrap().bw_paused);
    let updates: Vec<_> = engine.events.iter().filter_map(|event| match event {
        MediaEvent::TrackQualityChanged(sample) => Some(sample),
        _ => None,
    }).collect();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].participant, subscriber);
    assert_eq!(updates[0].track, track);
    assert_eq!(updates[0].quality, ConnectionQuality::Poor);
    assert_eq!(updates[0].score, crate::quality::mos(30.0));
}

#[test]
fn bandwidth_pause_reapplies_after_publisher_mute_under_continued_congestion() {
    use rtc_core::model::ConnectionQuality;

    let now = Instant::now();
    let (mut engine, tid, _, mut peer, _) =
        fixture(now, FeedbackMode::NativeSendSide, false, false, true);
    let camera = add_managed_camera(&mut engine, &mut peer, tid, now);
    let sid = engine.downs.get(camera).unwrap().spec.track_sid.clone();
    let quality = |engine: &MediaEngine| {
        crate::quality::quality_of(engine.downs.get(camera).unwrap().scorer.score())
    };
    engine.transports.get_mut(&tid).unwrap().bw_override_bps = 500_000;
    engine.allocate_transport(tid, now);
    assert_eq!(quality(&engine), ConnectionQuality::Poor);

    let muted = now + Duration::from_millis(100);
    engine.set_publisher_muted(&sid, true, muted);
    engine.allocate_transport(tid, muted);
    assert_eq!(quality(&engine), ConnectionQuality::Excellent);
    assert!(!engine.downs.get(camera).unwrap().bw_paused);

    let resumed = muted + Duration::from_millis(100);
    engine.set_publisher_muted(&sid, false, resumed);
    engine.allocate_transport(tid, resumed);
    assert!(engine.downs.get(camera).unwrap().bw_paused);
    assert_eq!(quality(&engine), ConnectionQuality::Poor);
}
