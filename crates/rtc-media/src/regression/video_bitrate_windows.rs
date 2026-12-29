//! Authenticated VP8 publication through the production engine and rate observer.
use super::*;
use rtc_core::media_api::{MediaCommand, PublishedTrackSpec};
use rtc_core::model::{TrackKind, TrackSource};
use str0m::format::Codec;
use str0m::media::{Frequency, MediaTime};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Input, Output};

fn report_after(mut engine: MediaEngine, source: TrackSource, start: Instant) -> Option<Duration> {
    engine.cfg.enabled_codecs = vec![CodecSpec {
        mime: "video/VP8".into(),
        fmtp_line: String::new(),
    }];
    let queue = RoutedPacketQueue::default();
    engine.out = Box::new(queue.clone());
    let server = "127.0.0.1:9721".parse().unwrap();
    let remote = "127.0.0.1:9722".parse().unwrap();
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let transport = engine.transports.get_mut(&tid).unwrap();
    let candidate = transport
        .rtc
        .add_local_candidate(Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    transport.candidates.push(candidate);
    let sid = TrackSid::from("TR_configured_bitrate");
    engine.handle_command(
        MediaCommand::ExpectTrack {
            transport: tid,
            track: PublishedTrackSpec {
                dimensions: (0, 0),
                sid: sid.clone(),
                kind: TrackKind::Video,
                source,
                cid: "bitrate-window".into(),
                layers: vec![],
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
    let mut peer = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .clear_codecs()
        .enable_vp8(true)
        .build(start);
    peer.add_local_candidate(Candidate::host(remote, "udp").unwrap());
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(
            MediaKind::Video,
            Direction::SendOnly,
            None,
            Some("bitrate-window".into()),
            None,
        );
    }));
    engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
    let ui = engine.up_by_sid[&sid];
    assert_eq!(engine.ups.get(ui).unwrap().spec.source, source);
    let mut first_frame = None;
    let mut first_bitrate = None;
    let mut release_at = start;
    for tick in 0..1800u64 {
        let now = start + Duration::from_millis(tick);
        release_at = now;
        peer.handle_input(Input::Timeout(now)).unwrap();
        if peer.is_connected() && tick.is_multiple_of(15) {
            let writer = peer.writer(mid).unwrap();
            let pt = writer
                .payload_params()
                .find(|p| p.spec().codec == Codec::Vp8)
                .unwrap()
                .pt();
            let mut frame = vec![0; 80];
            frame[..10].copy_from_slice(&[0x10, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]);
            writer
                .write(
                    pt,
                    now,
                    MediaTime::new(tick * 90, Frequency::NINETY_KHZ),
                    frame,
                )
                .unwrap();
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(packet) => engine.handle_datagram(crate::net::Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: remote,
                    destination: server,
                    data: &packet.contents,
                    received_at: now,
                }),
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let outbound = { queue.0.lock().unwrap().drain(..).collect::<Vec<_>>() };
        for (destination, data) in outbound {
            assert_eq!(destination, remote);
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server, remote, &data).unwrap(),
            ))
            .unwrap();
            loop {
                match peer.poll_output().unwrap() {
                    Output::Transmit(packet) => engine.handle_datagram(crate::net::Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: remote,
                        destination: server,
                        data: &packet.contents,
                        received_at: now,
                    }),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        let up = engine.ups.get(ui).unwrap();
        if let Some(received) = up.stats[0].last_seen {
            let first = *first_frame.get_or_insert(received);
            let bps = up.bitrates()[0];
            if bps > 0 {
                first_bitrate = Some(now.duration_since(first));
                eprintln!("actual source {source:?} first_report={first_bitrate:?} bps={bps}");
                break;
            }
        }
    }
    assert!(
        peer.is_connected() && first_frame.is_some(),
        "real ICE/DTLS/SRTP did not produce a VP8 frame"
    );
    engine.handle_command(
        MediaCommand::UnpublishTrack {
            track_sid: sid.clone(),
        },
        release_at,
    );
    engine.handle_command(MediaCommand::CloseTransport(tid), release_at);
    assert!(!engine.transports.contains_key(&tid));
    assert!(!engine.up_by_sid.contains_key(&sid));
    first_bitrate
}

#[test]
fn source_specific_windows_report_real_authenticated_video() {
    for (source, interval_ms) in [(TrackSource::Camera, 125), (TrackSource::ScreenShare, 450)] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.video.bitrate_report.video[0] = Some(Duration::from_millis(125));
        engine.cfg.video.bitrate_report.screenshare[0] = Some(Duration::from_millis(450));
        let actual = report_after(engine, source, now).expect("real VP8 report");
        assert!(
            (Duration::from_millis(interval_ms)..=Duration::from_millis(interval_ms + 8))
                .contains(&actual),
            "{source:?}: {actual:?}"
        );
    }
}

#[test]
fn absent_report_window_still_accepts_real_screen_video() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.screenshare = [None; 3];
    assert!(report_after(engine, TrackSource::ScreenShare, now).is_none());
}

#[test]
fn frame_tracker_uses_authenticated_vp8_markers_before_depacketization() {
    use rtc_core::config::StreamTrackerSpec;
    use str0m::rtp::RtpWrite;

    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs = vec![CodecSpec {
        mime: "video/VP8".into(),
        fmtp_line: String::new(),
    }];
    engine.cfg.video.stream_trackers.video =
        [Some(StreamTrackerSpec::Frame { min_fps: 5.0 }), None, None];
    let queue = RoutedPacketQueue::default();
    engine.out = Box::new(queue.clone());
    let server = "127.0.0.1:9731".parse().unwrap();
    let remote = "127.0.0.1:9732".parse().unwrap();
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let transport = engine.transports.get_mut(&tid).unwrap();
    let candidate = transport
        .rtc
        .add_local_candidate(Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    transport.candidates.push(candidate);
    let mut peer = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .clear_codecs()
        .enable_vp8(true)
        .set_rtp_mode(true)
        .build(start);
    peer.add_local_candidate(Candidate::host(remote, "udp").unwrap());
    let mid = published_mid(&offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    }));
    let sid = TrackSid::from("TR_frame_tracker");
    engine.bind_track(tid, &mid.to_string(), sid.clone(), start);
    let ui = engine.up_by_sid[&sid];
    engine.subscribe(
        rtc_core::media_api::DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: rtc_core::ids::ParticipantSid::from("PA_early"),
            publisher: engine.ups.get(ui).unwrap().publisher.clone(),
            track_sid: sid.clone(),
            stream_id: "early".into(),
            settings: rtc_core::model::TrackSettings {
                fps: 20,
                ..Default::default()
            },
            adaptive_stream: false,
        },
        start,
    );
    let di = engine.ups.get(ui).unwrap().subscribers[0];
    assert_eq!(engine.downs.get(di).unwrap().subscriber_temporal_limit, 3);
    let mut first = None;
    let mut seq = 0u64;
    for tick in 0..2000u32 {
        let now = start + Duration::from_millis(u64::from(tick));
        peer.handle_input(Input::Timeout(now)).unwrap();
        if peer.is_connected() && tick.is_multiple_of(25) {
            let origin = *first.get_or_insert(tick);
            let elapsed = tick - origin;
            seq += 1;
            // Every RTP payload is a continuation fragment. No complete VP8
            // frame can be assembled, even when the marker bit is set.
            peer.direct_api()
                .stream_tx_by_mid(mid, None)
                .unwrap()
                .write_rtp(
                    RtpWrite::new(
                        96.into(),
                        seq.into(),
                        elapsed * 90,
                        now,
                        vec![0x80, 0xa0, seq as u8, ((seq - 1) % 2) as u8 * 64, 0x55],
                    )
                    .marker(matches!(elapsed, 700 | 800)),
                );
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(packet) => engine.handle_datagram(crate::net::Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: remote,
                    destination: server,
                    data: &packet.contents,
                    received_at: now,
                }),
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        let outbound = { queue.0.lock().unwrap().drain(..).collect::<Vec<_>>() };
        for (destination, data) in outbound {
            assert_eq!(destination, remote);
            peer.handle_input(Input::Receive(
                now,
                Receive::new(Protocol::Udp, server, remote, &data).unwrap(),
            ))
            .unwrap();
        }
        if let Some(origin) = first {
            let up = engine.ups.get(ui).unwrap();
            match tick - origin {
                100 | 1050 => assert!(up.layer_available(0, now)),
                600 | 1550 => assert!(!up.layer_available(0, now)),
                _ => {}
            }
            assert!(
                up.stats[0].last_seen.is_none(),
                "unexpected assembled VP8 frame"
            );
            assert!(
                !up.layer_available(1, now),
                "unconfigured layer was exposed"
            );
        }
    }
    // Even without an assembled frame, alternating T0/T1 at 25 ms per
    // picture yields 20 and 40 fps on the authenticated packet path.
    let up = engine.ups.get(ui).unwrap();
    assert_eq!(engine.downs.get(di).unwrap().subscriber_temporal_limit, 0);
    assert_eq!(up.svc_temporal_cap_for_spatial(0, 20), 0);
    assert_eq!(up.svc_temporal_cap_for_spatial(0, 40), 1);
    // While waiting for an upgrade, a packet from S0 must not replace
    // the requested S2 FPS ceiling with the rate measured on S0.
    let down = engine.downs.get_mut(di).unwrap();
    down.max_spatial = 2;
    down.subscriber_temporal_limit(up);
    assert_eq!(down.subscriber_temporal_limit, 3);
    down.forwarded_temporal_limit(up);
    assert_eq!(down.subscriber_temporal_limit, 3);
    // OFF has no spatial FPS samples. Re-enabling with fps=0 leaves the
    // preceding temporal maximum in place, so it must not inherit T0.
    use rtc_core::model::{TrackSettings, VideoQuality};
    let mut now = start + Duration::from_secs(4);
    for (quality, fps) in [(VideoQuality::Off, 20), (VideoQuality::High, 0)] {
        engine.handle_command(
            MediaCommand::UpdateTrackSettings {
                subscriber: "PA_early".into(),
                track_sid: sid.clone(),
                settings: TrackSettings {
                    quality,
                    fps,
                    ..Default::default()
                },
            },
            now,
        );
        now += crate::downtrack::SETTINGS_DEBOUNCE;
        assert!(engine.downs.get_mut(di).unwrap().poll_settings(now));
        engine.on_settings_applied(di, now);
        let down = engine.downs.get(di).unwrap();
        assert_eq!(down.max_spatial < 0, quality == VideoQuality::Off);
        assert_eq!(down.subscriber_temporal_limit, 3);
    }
    assert!(
        first.is_some_and(|origin| origin < 450),
        "test did not exercise every timing window"
    );
}

#[test]
fn publisher_mute_stops_video_bitrate_ticks_and_resume_waits_for_new_rtp() {
    let start = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(start);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    let sid = up.sid.clone();
    up.configure_bitrate_reports(Default::default());
    up.record_bitrate_bytes(0, 0, 100, start);
    let first = start + Duration::from_secs(1);
    up.advance_bitrate_reports(first);
    up.take_bitrate_price_change();
    assert_eq!(up.bitrate_observation().bitrates[0][0], 800);
    up.record_bitrate_bytes(0, 0, 300, first);

    engine.set_publisher_muted(&sid, true, first + Duration::from_millis(50));
    let up = engine.ups.get_mut(ui).unwrap();
    up.record_bitrate_bytes(0, 0, 500, first + Duration::from_millis(100));
    assert_eq!(up.next_bitrate_report(), None);
    let resume = first + Duration::from_millis(250);
    engine.set_publisher_muted(&sid, false, resume);
    let up = engine.ups.get_mut(ui).unwrap();
    assert_eq!(up.bitrate_observation().completed_at, [None; 3]);
    assert_eq!(up.bitrate_observation().bitrates[0], [0; 4]);
    let packet = resume + Duration::from_millis(50);
    up.record_bitrate_bytes(0, 0, 50, packet);
    let report = packet + Duration::from_secs(1);
    assert_eq!(up.next_bitrate_report(), Some(report));
    assert!(up.advance_bitrate_reports(report));
    assert_eq!(up.bitrate_observation().bitrates[0][0], 400);
}
