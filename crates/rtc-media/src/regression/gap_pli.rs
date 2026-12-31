//! Go v1.13.10 never requests an upstream keyframe merely because an upstream
//! frame arrived with missing packets. Upstream PLIs come only from the buffer's
//! key-frame seeder, the down track's layer-lock requester and subscriber PLI/FIR
//! forwarding (`buffer_base.go:672`, `downtrack.go:978`, `downtrack.go:2079`).
use super::*;
use rtc_core::media_api::{DownTrackSpec, MediaCommand};
use rtc_core::model::TrackSettings;
use str0m::format::{Codec, CodecExtra, Vp8CodecExtra};
use str0m::media::{Frequency, MediaData, MediaTime};

fn vp8_frames(
    engine: &MediaEngine,
    publisher_tid: TransportId,
    mid: Mid,
) -> impl Fn(u64, bool, bool, Instant) -> MediaData + use<> {
    let params = engine.transports[&publisher_tid]
        .rtc
        .codec_config()
        .params()
        .iter()
        .find(|p| p.spec().codec == Codec::Vp8)
        .copied()
        .unwrap();
    move |seq: u64, keyframe: bool, contiguous: bool, now: Instant| MediaData {
        mid,
        pt: params.pt(),
        rid: None,
        params,
        time: MediaTime::new(seq * 3000, Frequency::NINETY_KHZ),
        network_time: now,
        seq_range: seq.into()..=seq.into(),
        contiguous,
        data: if keyframe {
            vec![0x10, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1].into()
        } else {
            vec![0x11, 0, 0, 0, 0, 0, 0, 0, 0, 0].into()
        },
        ext_vals: Default::default(),
        codec_extra: CodecExtra::Vp8(Vp8CodecExtra {
            discardable: false,
            sync: false,
            layer_index: 0,
            picture_id: None,
            tl0_picture_id: None,
            is_keyframe: keyframe,
        }),
        last_sender_info: None,
        audio_start_of_talk_spurt: false,
    }
}

#[test]
fn missing_publisher_rid_does_not_throttle_the_next_valid_pli() {
    let now = Instant::now();
    let (mut engine, tid, di) = peer_stats_allocation_fixture(now);
    let down = engine.downs.get_mut(di).unwrap();
    down.target = 0;
    let mid = down.mid.unwrap();
    let ui = down.up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.stats[0].clear_last_pli();
    up.stats[0].rid = Some(str0m::media::Rid::from("missing"));
    let sent = engine.io.plis;
    engine.on_keyframe_request(tid, mid, now);
    assert_eq!(engine.io.plis, sent);
    assert_eq!(engine.ups.get(ui).unwrap().stats[0].last_pli(), None);

    engine.ups.get_mut(ui).unwrap().stats[0].rid = None;
    engine.on_keyframe_request(tid, mid, now);
    assert_eq!(engine.io.plis, sent + 1);
    engine.on_keyframe_request(tid, mid, now);
    assert_eq!(engine.io.plis, sent + 1);
}

#[test]
fn keyframe_request_keeps_the_packet_rid_before_a_frame_and_across_restart() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.layers.clear();
    up.stats[0].clear_last_pli();
    let rid = Some(str0m::media::Rid::from("cam"));
    let throttle = rtc_core::config::PliThrottle {
        low: Duration::from_secs(1),
        mid: Duration::from_secs(1),
        high: Duration::from_secs(1),
    };
    up.observe_seed_frame(rid, false, now);
    assert_eq!(up.pli_allowed(0, &throttle, now), Some(rid));
    let restart = now + Duration::from_secs(2);
    up.detected_source_restart(rid, &engine.audio_params, restart);
    assert_eq!(up.pli_allowed(0, &throttle, restart), Some(rid));
    assert_eq!(up.tracker_rid(0), Some(rid));
}

#[test]
fn paused_buffer_keeps_seeding_until_dynacast_stops_the_layer() {
    let start = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(start);
    let ui = engine.downs.get(di).unwrap().up;
    engine.remove_down(di, start);
    let up = engine.ups.get_mut(ui).unwrap();
    up.set_expected_at(0, start);
    up.bind_video_source(None, start);
    let sid = up.sid.clone();
    engine.set_publisher_muted(&sid, true, start);
    let initial = engine.io.plis;
    engine.down_timers(start + Duration::from_secs(1));
    assert_eq!(engine.io.plis, initial + 1);
    engine.ups.get_mut(ui).unwrap().set_expected_at(-1, start + Duration::from_secs(1));
    engine.down_timers(start + Duration::from_secs(2));
    assert_eq!(engine.io.plis, initial + 1);
}

#[test]
fn receiver_seeds_keyframes_without_a_subscriber_and_stops_on_keyframe() {
    let start = Instant::now();
    let (mut engine, publisher_tid, di) = peer_stats_allocation_fixture(start);
    let ui = engine.downs.get(di).unwrap().up;
    let mid = engine.ups.get(ui).unwrap().mid;
    engine.remove_down(di, start);
    engine.ups.get_mut(ui).unwrap().stats[0].clear_last_pli();
    let frame = vp8_frames(&engine, publisher_tid, mid);
    engine.on_media_data(publisher_tid, frame(1, false, true, start), start);
    let initial = engine.io.plis;
    engine.down_timers(start + Duration::from_millis(999));
    assert_eq!(engine.io.plis, initial);
    engine.down_timers(start + Duration::from_secs(1));
    assert_eq!(engine.io.plis, initial + 1);
    let key = start + Duration::from_millis(1100);
    engine.on_media_data(publisher_tid, frame(2, true, true, key), key);
    engine.down_timers(start + Duration::from_secs(2));
    assert_eq!(engine.io.plis, initial + 1);
    let restart = start + Duration::from_secs(3);
    engine.ups.get_mut(ui).unwrap().detected_source_restart(None, &engine.audio_params, restart);
    engine.down_timers(restart + Duration::from_secs(1));
    assert_eq!(engine.io.plis, initial + 2);

    let up = engine.ups.get_mut(ui).unwrap();
    up.set_expected_at(-1, restart + Duration::from_secs(2));
    assert!(up.seed_deadline().is_none());
    let enabled = restart + Duration::from_secs(3);
    up.set_expected_at(0, enabled);
    engine.down_timers(enabled + Duration::from_secs(29));
    assert_eq!(engine.io.plis, initial + 3);
    engine.down_timers(enabled + Duration::from_secs(30));
    assert!(engine.ups.get(ui).unwrap().seed_deadline().is_none());
    assert_eq!(engine.io.plis, initial + 3);
}

#[test]
fn non_contiguous_upstream_frame_does_not_request_a_publisher_keyframe() {
    let start = Instant::now();
    let mut engine = engine(start);
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/VP8".into(),
        fmtp_line: String::new(),
    });
    let publisher_tid = transport(&mut engine, PcRole::Publisher, start);
    engine
        .transports
        .get_mut(&publisher_tid)
        .unwrap()
        .spec
        .primary = false;
    let mut publisher = client(start);
    let events = offer(&mut engine, &mut publisher, publisher_tid, start, |api| {
        api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    });
    let mid = published_mid(&events);
    let sid = TrackSid::from("TR_gap_pli");
    engine.bind_track(publisher_tid, &mid.to_string(), sid.clone(), start);
    engine.handle_command(
        MediaCommand::Subscribe(DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: "PA_test".into(),
            publisher: "PA_pub".into(),
            track_sid: sid.clone(),
            stream_id: "PA_pub|TR_gap_pli".into(),
            settings: TrackSettings::default(),
            adaptive_stream: false,
        }),
        start,
    );
    let subscriber_tid = transport(&mut engine, PcRole::Subscriber, start);
    let negotiated = start + Duration::from_millis(200);
    engine.handle_timeout(negotiated);
    let mut subscriber = client(start);
    answer_server_offer(&mut engine, &mut subscriber, subscriber_tid, negotiated);
    // SDP alone cannot make a subscriber writable. Deliver the connection
    // event before expecting the first keyframe to lock the layer.
    engine.handle_event(subscriber_tid, str0m::Event::Connected, negotiated);
    let frame = vp8_frames(&engine, publisher_tid, mid);
    let ui = engine.up_by_sid[&sid];
    // Lock the down track on a keyframe first; layer acquisition may ask for one.
    let t0 = negotiated + Duration::from_millis(1100);
    engine.on_media_data(publisher_tid, frame(1, true, true, t0), t0);
    let di = engine.ups.get(ui).unwrap().subscribers[0];
    engine.downs.get_mut(di).unwrap().alloc_temporal_cap = 0;
    let t1 = t0 + Duration::from_millis(33);
    engine.on_media_data(publisher_tid, frame(2, false, true, t1), t1);
    engine.ups.get_mut(ui).unwrap().stats[0].clear_last_pli();
    // A filtered enhancement must advance the input sequence without
    // spending the gap reserved for the next outgoing frame.
    assert_eq!(engine.downs.get(di).unwrap().current, 0);
    engine.downs.get_mut(di).unwrap().pending_seq_gap = 1;
    let mut enhancement = frame(3, false, true, t1 + Duration::from_millis(33));
    if let CodecExtra::Vp8(extra) = &mut enhancement.codec_extra {
        extra.layer_index = 1;
    }
    engine.on_media_data(publisher_tid, enhancement, t1 + Duration::from_millis(33));
    assert_eq!(engine.downs.get(di).unwrap().pending_seq_gap, 1);
    assert_eq!(engine.downs.get(di).unwrap().seq_source.unwrap().1, 3);
    // A later inter frame that str0m reports with missing packets.
    let t2 = t1 + Duration::from_secs(3);
    let mut after_gap = frame(5, false, false, t2);
    if let CodecExtra::Vp8(extra) = &mut after_gap.codec_extra {
        extra.layer_index = 1;
    }
    engine.on_media_data(publisher_tid, after_gap, t2);
    assert_eq!(engine.downs.get(di).unwrap().pending_seq_gap, 0);
    assert_eq!(
        engine.ups.get(ui).unwrap().stats[0].last_pli(),
        None,
        "an upstream sequence gap alone must not trigger a publisher PLI"
    );
}

#[test]
fn restart_requires_new_media_before_readvertising_a_simulcast_layer() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.observe_layer_count(0, 10, now);
    up.observe_layer_count(1, 20, now);
    assert!(up.advance_layer_activity(now));
    assert!(up.wants_packet_tracking(now));
    assert!(up.layer_available(0, now) && up.layer_available(1, now));
    let restart = now + Duration::from_millis(5);
    up.detected_source_restart(None, &engine.audio_params, restart);
    assert!(!up.layer_available(0, restart) && !up.layer_available(1, restart));
    assert!(up.advance_layer_activity(restart));
    assert!(up.wants_packet_tracking(restart));
    // StreamRx packet counts survive a detected RTP timestamp restart.
    up.observe_layer_count(0, 11, restart);
    up.observe_layer_count(1, 20, restart);
    assert!(up.layer_available(0, restart));
    assert!(!up.layer_available(1, restart));

    up.configure_stream_trackers(rtc_core::config::VideoStreamTrackers {
        video: [Some(rtc_core::config::StreamTrackerSpec::Frame { min_fps: 1.0 }); 3],
        ..Default::default()
    });
    up.observe_layer_frame(1, true, 3000, restart);
    assert!(up.layer_available(1, restart));
    let next = restart + Duration::from_millis(10);
    up.detected_source_restart(None, &engine.audio_params, next);
    assert!(!up.layer_available(1, next));
    up.observe_layer_frame(1, true, 3000, next);
    assert!(up.layer_available(1, next));
}

#[test]
fn track_info_can_lower_expectation_but_restart_restores_the_codec_ceiling() {
    use rtc_core::model::{TrackCodec, VideoQuality};
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    let mut spec = up.spec.clone();
    let mut low = up.layers[0].clone();
    low.quality = VideoQuality::Low;
    let mut high = low.clone();
    high.quality = VideoQuality::High;
    spec.codecs = vec![TrackCodec {
        mime_type: up.mime.clone(),
        layers: vec![low.clone()],
        ..Default::default()
    }];
    spec.layers = vec![low.clone(), high.clone()];
    up.set_expected_at(2, now);
    up.update_spec(spec.clone(), now);
    assert_eq!(up.max_expected_spatial(), 0);
    spec.codecs[0].layers.push(high);
    up.update_spec(spec, now);
    assert_eq!(up.max_expected_spatial(), 0);
    up.set_expected_at(-1, now);
    let restart = now + Duration::from_secs(1);
    up.detected_source_restart(None, &engine.audio_params, restart);
    assert_eq!(up.max_expected_spatial(), 1);
    assert_eq!(up.available(restart), [false; 3]);
}

#[test]
fn detected_restart_preserves_sibling_pli_throttle_and_sender_clock() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    let mut low = up.layers[0].clone();
    low.rid = "q".into();
    low.spatial_layer = 0;
    let mut high = low.clone();
    high.rid = "f".into();
    high.spatial_layer = 1;
    high.quality = rtc_core::model::VideoQuality::High;
    up.layers = vec![low, high];
    let throttle = rtc_core::config::PliThrottle {
        low: Duration::from_secs(1),
        mid: Duration::from_secs(1),
        high: Duration::from_secs(1),
    };
    for (i, name) in ["q", "f"].into_iter().enumerate() {
        let rid = Some(str0m::media::Rid::from(name));
        up.observe_seed_frame(rid, true, now);
        up.stats[i].clear_last_pli();
        assert_eq!(up.pli_allowed(i as i32, &throttle, now), Some(rid));
        let report = str0m::rtp::rtcp::SenderInfo {
            ssrc: (42 + i as u32).into(),
            ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(10),
            rtp_time: str0m::media::MediaTime::from_90khz(9000),
            sender_packet_count: 1,
            sender_octet_count: 100,
        };
        up.publisher_reports[i] = Some((report, now));
        up.one_dd.observe_frame_source(i, *report.ssrc, Some(report));
    }
    up.observe_frame(1, Some(str0m::media::Rid::from("f")), now);
    assert_eq!(up.highest_published_rid(), Some(1));
    let restart = now + Duration::from_millis(10);
    let high = Some(str0m::media::Rid::from("f"));
    let mut replacement = up.publisher_report(43).unwrap().0;
    // An existing buffer losing its DD structure keeps its PLI throttle.
    up.update_video_seeding(high, false, true, restart);
    assert_eq!(up.pli_allowed(1, &throttle, restart), None);
    assert!(up.publisher_report(43).is_some());
    // A late-bound receiver can already have a pending DD request when
    // its first traffic snapshot is claimed by the publication.
    up.update_video_seeding(high, true, true, restart);
    assert!(up.publisher_report(42).is_some());
    assert!(up.publisher_report(43).is_none());
    assert!(up.one_dd.get_report(0).is_some());
    assert!(up.one_dd.get_report(1).is_none());
    assert_eq!(up.pli_allowed(0, &throttle, restart), None);
    assert_eq!(up.pli_allowed(1, &throttle, restart), Some(high));
    assert_eq!(up.seed_deadline(), Some(restart + Duration::from_secs(1)));
    up.observe_seed_frame(high, true, restart);
    assert!(up.seed_deadline().is_none());
    replacement.rtp_time = str0m::media::MediaTime::from_90khz(100);
    up.one_dd.report(1, replacement);
    assert_eq!(up.one_dd.get_report(1), Some(replacement));
    up.publisher_reports[1] = Some((replacement, restart));
    up.detected_source_restart(high, &engine.audio_params, restart);
    assert_eq!(up.available(restart), [false; 3]);
    assert_eq!(up.highest_published_rid(), Some(1));
    let down = engine.downs.get_mut(di).unwrap();
    down.current = -1;
    down.max_spatial = 2;
    down.alloc_cap = 2;
    down.allow_opportunistic_start = true;
    down.allocation_deficient = false;
    down.refresh_up_target(up.available(restart), [true; 3], up);
    assert_eq!(down.target, 1);
    up.observe_frame(0, Some(str0m::media::Rid::from("q")), restart);
    assert_eq!(up.highest_published_rid(), Some(1));
    assert!(up.one_dd.get_report(0).is_some());
    assert!(up.one_dd.get_report(1).is_none());
    assert!(up.publisher_report(42).is_some());
    assert!(up.publisher_report(43).is_none());
    assert_eq!(up.pli_allowed(0, &throttle, restart), None);
    assert_eq!(up.pli_allowed(1, &throttle, restart), Some(high));
    let due = restart + Duration::from_secs(1);
    assert!(!up.seed_due(0, due));
    assert!(up.seed_due(1, due));
}

#[test]
fn dd_restart_without_structure_seeds_the_receiving_rid_until_a_keyframe() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    let rid = Some(str0m::media::Rid::from("camera"));
    up.layers.clear();
    up.set_expected_at(-1, now);
    up.observe_seed_frame(rid, false, now);
    assert_eq!(up.seed_deadline(), Some(now + Duration::from_secs(1)));
    up.observe_seed_frame(rid, true, now);
    assert!(up.seed_deadline().is_none());
    // A DD discontinuity can arrive before a complete frame or while
    // dynacast still reports OFF. The receiver must reacquire the structure.
    up.seed_after_dd_restart(rid, now);
    up.set_expected_at(-1, now + Duration::from_millis(500));
    assert_eq!(up.seed_deadline(), Some(now + Duration::from_secs(1)));
    assert_eq!(up.tracker_rid(0), Some(rid));
    assert!(up.seed_due(0, now + Duration::from_secs(1)));
    up.observe_seed_frame(rid, true, now + Duration::from_secs(2));
    assert!(up.seed_deadline().is_none());
    up.set_expected_at(0, now + Duration::from_secs(3));
    up.set_expected_at(-1, now + Duration::from_secs(4));
    assert!(up.seed_deadline().is_none());
}

#[test]
fn detected_restart_starts_a_new_descriptor_frame_clock() {
    let now = Instant::now();
    let (mut engine, _, di) = peer_stats_allocation_fixture(now);
    let ui = engine.downs.get(di).unwrap().up;
    let up = engine.ups.get_mut(ui).unwrap();
    up.set_mime("video/av1", now);
    for (delay, frame) in [(0, 65000u16), (1, 3)] {
        let at = now + Duration::from_secs(delay);
        if delay != 0 {
            up.detected_source_restart(None, &engine.audio_params, at);
        }
        let [hi, lo] = frame.to_be_bytes();
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(crate::av1::RawDescriptor(
            [0xc0, hi, lo, 0x80, 1, 0xba, 0x20].into(),
        ));
        let parsed = up.av1_packets.parse(&ext, frame.into(), at, true).unwrap();
        assert_eq!(parsed.frame, u64::from(frame));
        assert_eq!(parsed.keyframe, u64::from(frame));
        assert_eq!(parsed.generation, 0);
    }
}
