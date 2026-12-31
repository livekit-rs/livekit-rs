//! Authenticated video packet accounting through the production engine and rate observer.
use super::vp9_dd_original_packets::SourceDd;
use super::*;
use rtc_core::media_api::{MediaCommand, PublishedTrackSpec};
use rtc_core::model::{TrackKind, TrackSource};
use str0m::format::Codec;
use str0m::net::{Protocol, Receive};
use str0m::rtp::RtpWrite;
use str0m::{Candidate, Input, Output};

#[derive(Clone, Copy, Debug, PartialEq)]
enum ReportProfile {
    Spatial,
    SparseAv1,
    OneEncoding,
    Vp8Dd,
    Vp8PictureDd,
    AssembledVp9,
    LayeredVp9,
    UnassembledVp9 { registered: bool },
    PartialVp9Key,
    UnassembledVp8,
    AssembledVp8,
    InvalidHevc,
    InvalidVp8,
    InvalidVp9(u8),
    InvalidDd(Codec, &'static [u8]),
    H26x { codec: Codec, complete: bool },
    MissingDd,
    MissingAv1Dd,
    LateAv1Dd,
    IndependentFallback,
    PauseResume,
    MixedRepair,
    Temporal { send_enhancement: bool },
}

fn report_after(
    mut engine: MediaEngine,
    source: TrackSource,
    start: Instant,
    profile: ReportProfile,
) -> [Option<Duration>; 3] {
    let layered = profile == ReportProfile::LayeredVp9;
    let invalid_hevc = profile == ReportProfile::InvalidHevc;
    let invalid_vp8 = profile == ReportProfile::InvalidVp8;
    let short_dd = matches!(profile, ReportProfile::InvalidDd(..));
    let invalid = short_dd || invalid_hevc || invalid_vp8 || matches!(profile, ReportProfile::InvalidVp9(_));
    let h26x = invalid_hevc || matches!(profile, ReportProfile::H26x { .. });
    let unassembled = matches!(profile, ReportProfile::H26x { complete: false, .. }) || matches!(profile, ReportProfile::UnassembledVp9 { .. } | ReportProfile::PartialVp9Key | ReportProfile::UnassembledVp8);
    let assembled = invalid || h26x || unassembled || matches!(profile, ReportProfile::AssembledVp9 | ReportProfile::AssembledVp8);
    let late_av1 = profile == ReportProfile::LateAv1Dd;
    let missing_av1 = late_av1 || profile == ReportProfile::MissingAv1Dd;
    let missing_dd = missing_av1 || profile == ReportProfile::MissingDd;
    let two_fragments = assembled || missing_dd;
    let vp8 = invalid_vp8 || matches!(profile, ReportProfile::InvalidDd(Codec::Vp8, _) | ReportProfile::Vp8Dd | ReportProfile::Vp8PictureDd
        | ReportProfile::UnassembledVp8 | ReportProfile::AssembledVp8);
    let selected = match profile {
        ReportProfile::InvalidHevc => Codec::H265,
        ReportProfile::H26x { codec, .. } | ReportProfile::InvalidDd(codec, _) => codec,
        ReportProfile::SparseAv1 => Codec::Av1,
        _ if missing_av1 => Codec::Av1,
        _ if vp8 => Codec::Vp8,
        _ => Codec::Vp9,
    };
    let mime = crate::codecs::mime_of(selected);
    let independent = profile == ReportProfile::IndependentFallback;
    let one = independent || assembled || profile == ReportProfile::OneEncoding || vp8;
    let pause_resume = profile == ReportProfile::PauseResume;
    let mixed = profile == ReportProfile::MixedRepair;
    let temporal = match profile {
        ReportProfile::Temporal { send_enhancement } => Some(send_enhancement),
        ReportProfile::MixedRepair => Some(true),
        _ => None,
    };
    engine.cfg.enabled_codecs = vec![CodecSpec {
        mime: mime.into(),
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
                layers: [
                    rtc_core::model::VideoQuality::Low,
                    rtc_core::model::VideoQuality::Medium,
                ]
                .into_iter()
                .take(if invalid { 1 } else { 2 })
                .enumerate()
                .map(|(i, quality)| rtc_core::model::VideoLayer {
                    quality,
                    width: 320 * (i as u32 + 1),
                    height: 180 * (i as u32 + 1),
                    bitrate: 10000,
                    ssrc: 0,
                    spatial_layer: i as i32,
                    rid: String::new(),
                    repair_ssrc: 0,
                })
                .collect(),
                codecs: vec![rtc_core::model::TrackCodec {
                    mime_type: mime.into(),
                    layer_mode: if one {
                        rtc_core::model::VideoLayerMode::OneSpatialLayerPerStream
                    } else {
                        rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream
                    },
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
        start,
    );
    let builder = Rtc::builder()
        .set_crypto_provider(rtc_crypto::provider().into())
        .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        .clear_codecs()
        .set_rtp_mode(true)
        .enable_vp8(vp8)
        .enable_av1(selected == Codec::Av1)
        .enable_vp9(selected == Codec::Vp9);
    let builder = if h26x {
        crate::codecs::configure_codecs(
            builder, &engine.cfg.enabled_codecs, PcRole::Publisher, false, false,
        )
    } else {
        builder
    };
    let mut peer = if (assembled && !short_dd) || layered {
        builder
    } else {
        builder.set_extension(
            13,
            str0m::rtp::Extension::with_serializer(crate::av1::URI, SourceDd),
        )
    }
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
    if matches!(profile, ReportProfile::InvalidVp9(0x80)) {
        // A previous source on this layer delivered its keyframe. The new
        // authenticated source must start its own recovery window.
        let up = engine.ups.get_mut(ui).unwrap();
        up.observe_seed_frame(None, true, start);
        engine.cfg.rtc.pli_throttle.low = Duration::from_secs(5);
        assert!(up.pli_allowed(0, &engine.cfg.rtc.pli_throttle, start).is_some());
        assert!(up.seed_deadline().is_none());
    }
    assert_eq!(engine.ups.get(ui).unwrap().spec.source, source);
    if matches!(profile, ReportProfile::UnassembledVp9 { .. }) {
        // A receiver already registered from traffic can still have a stale
        // codec hint when its first incomplete VP9 packet is dispatched.
        if matches!(profile, ReportProfile::UnassembledVp9 { registered: true }) {
            assert!(engine.codec_receiver_started(ui, mime, start));
        }
        engine.ups.get_mut(ui).unwrap().set_mime("video/VP8", start);
    }
    let mut first_frame = None;
    let mut first_bitrate = [None; 3];
    let codec = peer
        .codec_config()
        .params()
        .iter()
        .find(|p| p.spec().codec == selected)
        .unwrap();
    let pt = codec.pt();
    let rtx = codec.resend();
    let mut wire_packets = Vec::new();
    let mut withheld = None;
    let mut repaired = None;
    let mut observed_padding = false;
    let mut deliver = |engine: &mut MediaEngine, now, contents: &[u8]| {
        // The network observer reads clear RTP header fields and the actual
        // authenticated datagram length. Neither the engine payload counter
        // nor its decoded header length determines the expected result.
        let mut duplicate = None;
        let mut first_fragment = false;
        if contents.len() >= 12 && contents[0] >> 6 == 2 {
            let observed_pt = contents[1] & 0x7f;
            let seq = u16::from_be_bytes([contents[2], contents[3]]);
            if observed_pt == *pt {
                let padding = contents[0] & 0x20 != 0;
                if mixed && seq == 2 {
                    assert!(withheld.replace(contents.to_vec()).is_none());
                    return;
                }
                if padding {
                    assert!(mixed);
                    observed_padding = true;
                } else {
                    first_fragment = unassembled && wire_packets.is_empty();
                    wire_packets.push((now, seq, contents.len()));
                }
            } else if mixed && rtx.is_some_and(|pt| *pt == observed_pt) {
                let timestamp = u32::from_be_bytes(contents[4..8].try_into().unwrap());
                if timestamp == 6000 {
                    assert!(repaired.replace(contents.len()).is_none());
                    // The original had not reached the receiver. Its distinct
                    // SRTP primary SSRC/sequence must still be deduplicated at
                    // the logical RTP boundary after authenticated RTX fills it.
                    duplicate = withheld.clone();
                }
            }
        }
        // Queue an incomplete video packet for 40 ms before the tracker
        // sees it. The report period starts at dispatch, not socket ingress.
        let queued = first_fragment && profile == ReportProfile::UnassembledVp8;
        let received_at = if queued {
            thread_local! { static DISPATCH: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) }; }
            // The first VP8 fragment also replaces a stale codec hint. Its
            // new temporal sampling clock starts when the receiver binds.
            engine.ups.get_mut(ui).unwrap().set_mime("video/VP9", now - Duration::from_millis(40));
            DISPATCH.set(Some(now));
            engine.allocator_estimate_clock = Some(|| DISPATCH.get().unwrap());
            now - Duration::from_millis(40)
        } else {
            now
        };
        engine.handle_datagram(crate::net::Datagram {
            transport: tid,
            proto: Proto::Udp,
            source: remote,
            destination: server,
            data: contents,
            received_at,
        });
        if queued {
            engine.allocator_estimate_clock = None;
            let up = engine.ups.get(ui).unwrap();
            assert_eq!(up.next_bitrate_report(), Some(now + Duration::from_millis(125)));
            assert_eq!(up.next_temporal_sample(), Some(now + Duration::from_secs(1)));
            assert!(up.layer_available(0, now + Duration::from_millis(980)));
        }
        if first_fragment {
            let up = engine.ups.get(ui).unwrap();
            if up.packet_tracking_eligible() {
                assert!(up.layer_available(0, now), "{profile:?}: first fragment before timeout");
            }
        }
        if let Some(bytes) = duplicate {
            engine.handle_datagram(crate::net::Datagram {
                transport: tid,
                proto: Proto::Udp,
                source: remote,
                destination: server,
                data: &bytes,
                received_at: now,
            });
        }
    };
    let mut seq = 0u16;
    let mut release_at = start;
    let mut epochs = Vec::new();
    let mut resumed_reports = Vec::new();
    let mut fresh_seq = None;
    let mut unassembled_bitrate = None;
    for tick in 0..1800u64 {
        let now = start + Duration::from_millis(tick);
        release_at = now;
        if pause_resume && matches!(tick, 320 | 680) {
            engine.handle_command(
                MediaCommand::SetPublisherMuted {
                    track_sid: sid.clone(),
                    muted: tick == 320,
                },
                now,
            );
        }
        peer.handle_input(Input::Timeout(now)).unwrap();
        if peer.is_connected()
            && tick.is_multiple_of(15)
            && if mixed {
                seq < 4
            } else {
                (!(one || two_fragments || layered) || seq == 0)
                    && temporal.is_none_or(|send_enhancement| seq < 1 + u16::from(send_enhancement))
            }
        {
            seq += 1;
            if layered {
                let mut api = peer.direct_api();
                let writer = api.stream_tx_by_mid(mid, None).unwrap();
                for (id, layer) in [(1u64, 0), (2, 3)] {
                    let mut payload = vec![0xac, 1, layer, 0, 0x82];
                    payload.resize(90, 0);
                    writer.write_rtp(RtpWrite::new(pt, id.into(), 3000, now, payload).marker(id == 2));
                }
            } else if independent {
                let mut api = peer.direct_api();
                let writer = api.stream_tx_by_mid(mid, None).unwrap();
                for (id, tid) in [(1u64, 0), (2, 1)] {
                    let mut payload = vec![0xac, id as u8, tid << 5, 0, 0x82];
                    payload.resize(90, 0);
                    writer.write_rtp(
                        RtpWrite::new(pt, id.into(), id as u32 * 3000, now, payload).marker(true),
                    );
                }
            } else if late_av1 {
                let mut api = peer.direct_api();
                let writer = api.stream_tx_by_mid(mid, None).unwrap();
                for id in 1..=3u64 {
                    let mut values = str0m::rtp::ExtensionValues::default();
                    if id >= 2 {
                        let raw = if id == 2 {
                            vec![0xc0, 0, 2, 0x80, 0x01, 0xba, 0x20]
                        } else {
                            vec![0xc1, 0, 3, 0x44]
                        };
                        values.user_values.set(crate::av1::RawDescriptor(raw.into()));
                    }
                    let mut payload = vec![0x28, 1, 8, 0x18, 0];
                    payload.resize(90, 0);
                    writer.write_rtp(
                        RtpWrite::new(pt, id.into(), id as u32 * 3000, now, payload)
                            .marker(true)
                            .ext_vals(values),
                    );
                }
            } else if two_fragments {
                let mut api = peer.direct_api();
                let writer = api.stream_tx_by_mid(mid, None).unwrap();
                let mut start_payload = if missing_av1 {
                    vec![0x58, 0x08]
                } else if selected == Codec::H264 {
                    // 320x180 SPS samples from mediatransportutil TestExtractH26xVideoSize.
                    if unassembled {
                        vec![
                            0x7c, 0x87, 0x42, 0xc0, 0xc, 0x8c, 0x68, 0x14, 0x19, 0x79, 0xe0,
                            0x1e, 0x11, 0x8, 0xd4,
                        ]
                    } else {
                        vec![0x7c, 0x85]
                    }
                } else if selected == Codec::H265 {
                    if unassembled {
                        vec![
                            0x42, 0x1, 0x3, 0x1, 0x60, 0x0, 0x0, 0x3, 0x0, 0xb0, 0x0, 0x0, 0x3,
                            0x0, 0x0, 0x3, 0x0, 0x3c, 0x0, 0x0, 0xa0, 0xa, 0x8, 0xc, 0x1f, 0x3e,
                            0x20, 0x33, 0xb9, 0x14, 0x86, 0x2e, 0x7e, 0x13, 0xd0, 0xbe, 0xa1,
                            0xbd, 0x50, 0xfe, 0xaa, 0x8, 0xf5, 0x54, 0x13, 0xea, 0xaa, 0xa,
                            0xf5, 0x55, 0x41, 0x7e, 0xaa, 0xaa, 0xc, 0xf5, 0x55, 0x54, 0xa6,
                            0xa0, 0x20, 0x20, 0x20, 0x7f, 0x8, 0x4, 0x10,
                        ]
                    } else {
                        vec![0x62, 1, 0x93]
                    }
                } else if vp8 {
                    vec![0x10, 0, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]
                } else {
                    if matches!(profile, ReportProfile::UnassembledVp9 { .. }) {
                        vec![0x48, 0x86] // predicted frame start, no end packet
                    } else if missing_dd || profile == ReportProfile::PartialVp9Key {
                        // B + V, one SS resolution, 640 x 360, keyframe.
                        vec![0x0a, 0x10, 2, 128, 1, 104, 0x82]
                    } else {
                        vec![0x08, 0x82]
                    }
                };
                start_payload.resize(90, 0);
                let mut end_payload = match selected {
                    Codec::Av1 => vec![0x90, 0],
                    Codec::H264 => vec![0x7c, 0x45],
                    Codec::H265 => vec![0x62, 1, 0x53],
                    Codec::Vp8 => vec![0],
                    _ => vec![0x04],
                };
                end_payload.resize(90, 0);
                if let ReportProfile::InvalidVp9(layer) = profile {
                    start_payload[..4].copy_from_slice(&[0x28, layer, 0, 0x80]);
                    end_payload[..4].copy_from_slice(&[0x24, layer, 0, 1]);
                }
                if invalid_vp8 {
                    // TL0PICIDX without TID is rejected by codec.VP8.Unmarshal.
                    start_payload[..3].copy_from_slice(&[0x90, 0x40, 0]);
                    end_payload[..3].copy_from_slice(&[0x80, 0x40, 0]);
                }
                if invalid_hevc {
                    // TID+1 of five exceeds the four supported temporal layers.
                    start_payload[0] = 0x42; // SPS cannot stop recovery on a rejected layer.
                    start_payload[1] = 5;
                    end_payload[1] = 5;
                }
                if let ReportProfile::InvalidDd(_, raw) = profile {
                    for id in 1..=2u64 {
                        let mut values = str0m::rtp::ExtensionValues::default();
                        values.user_values.set(crate::av1::RawDescriptor(raw.into()));
                        // A recognizable keyframe cannot repair an invalid DD.
                        let mut payload = match selected {
                            Codec::Vp8 => vec![0x10, 0, 0, 1],
                            Codec::Vp9 => vec![0x08, 0x80],
                            Codec::Av1 => vec![0x28, 1, 8, 0x18, 0],
                            _ => unreachable!(),
                        };
                        payload.resize(90, 0);
                        writer.write_rtp(
                            RtpWrite::new(pt, id.into(), 3000, now, payload)
                                .marker(id == 2)
                                .ext_vals(values),
                        );
                    }
                } else {
                    writer.write_rtp(RtpWrite::new(pt, 1.into(), 3000, now, start_payload));
                    if !unassembled {
                        writer.write_rtp(
                            RtpWrite::new(pt, 2.into(), 3000, now, end_payload).marker(true),
                        );
                    }
                }
            } else if mixed && seq == 4 {
                peer.direct_api()
                    .stream_tx_by_mid(mid, None)
                    .unwrap()
                    .write_rtp(RtpWrite::padding_only(
                        pt,
                        u64::from(seq).into(),
                        u32::from(seq) * 3000,
                        now,
                    ));
            } else {
                // Fixed Go DD serialization: two S0T0/S1T0 targets with different DTIs.
                let [hi, lo] = seq.to_be_bytes();
                if pause_resume && tick == 990 {
                    fresh_seq = Some(seq);
                }
                let attached = seq == 1 || fresh_seq == Some(seq);
                let high = !attached && seq.is_multiple_of(2);
                let mut raw = vec![0xc0 | u8::from(high), hi, lo];
                if attached {
                    raw.extend(if temporal.is_some() {
                        // Original Go serializer: two S0T0 decode targets, one isolated S0T1.
                        [0x80, 0x02, 0x7a, 0x02, 0x00].as_slice()
                    } else {
                        [0x80, 0x01, 0xba, 0x20].as_slice()
                    });
                }
                let mut ext = str0m::rtp::ExtensionValues::default();
                ext.user_values.set(crate::av1::RawDescriptor(raw.into()));
                let mut payload = if profile == ReportProfile::SparseAv1 {
                    vec![0x28, 1, 8, 0x18, 0]
                } else if profile == ReportProfile::Vp8PictureDd {
                    vec![0x90, 0xf0, 0x81, 2, 9, 0x21, 0, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]
                } else if vp8 {
                    vec![0x10, 0, 0, 0, 0x9d, 1, 0x2a, 0x80, 2, 0x68, 1]
                } else {
                    vec![0x9c, 0x81, seq as u8, 0x00, 0x34, 0x00]
                };
                payload.resize(
                    if temporal.is_some() && seq == 2 {
                        140
                    } else {
                        90
                    },
                    0,
                );
                peer.direct_api()
                    .stream_tx_by_mid(mid, None)
                    .unwrap()
                    .write_rtp(
                        RtpWrite::new(
                            pt,
                            u64::from(seq).into(),
                            u32::from(seq) * 3000,
                            now,
                            payload,
                        )
                        .marker(true)
                        .nackable(mixed)
                        .ext_vals(ext),
                    );
            }
        }
        loop {
            match peer.poll_output().unwrap() {
                Output::Transmit(packet) => deliver(&mut engine, now, &packet.contents),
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
                    Output::Transmit(packet) => deliver(&mut engine, now, &packet.contents),
                    Output::Timeout(_) => break,
                    _ => {}
                }
            }
        }
        let up = engine.ups.get(ui).unwrap();
        if invalid && tick == 400 {
            engine.poll_stream_trackers(now);
            let up = engine.ups.get(ui).unwrap();
            drop(deliver);
            assert_eq!(wire_packets.len(), 2);
            let due = up.seed_deadline().expect("rejected first packets need keyframe recovery");
            assert!(up.packet_tracking_eligible());
            assert!(!up.layer_available(0, now), "{profile:?}");
            assert_eq!(up.next_bitrate_report(), None);
            let initial = engine.io.plis;
            engine.down_timers(due - Duration::from_millis(1));
            assert_eq!(engine.io.plis, initial);
            engine.down_timers(due);
            assert_eq!(engine.io.plis, initial + 1, "{profile:?}");
            return first_bitrate;
        }
        if unassembled && up.bitrates()[0] > 0 {
            unassembled_bitrate = Some(up.bitrates()[0]);
            break;
        }
        if pause_resume && matches!(tick, 319 | 670 | 680 | 989) {
            let observed = up.bitrate_observation();
            epochs.push((tick, observed.bitrates, observed.generation));
        }
        if pause_resume && (1100..=1150).contains(&tick) {
            resumed_reports.push((now, up.bitrates()));
            if tick == 1150 {
                break;
            }
        }
        if let Some(received) = up.stats[0].last_seen {
            let first = *first_frame.get_or_insert(received);
            for (layer, bps) in up.bitrates().into_iter().enumerate() {
                if bps > 0 && first_bitrate[layer].is_none() {
                    first_bitrate[layer] = Some(now.duration_since(first));
                    eprintln!(
                        "actual source {source:?} layer={layer} first_report={:?} bps={bps}",
                        first_bitrate[layer]
                    );
                }
            }
            if !pause_resume
                && first_bitrate[0].is_some()
                && (one || two_fragments || temporal.is_some() || first_bitrate[1].is_some())
            {
                break;
            }
        }
    }
    if let ReportProfile::H26x { codec, complete } = profile {
        if !complete {
            assert_eq!(engine.ups.get(ui).unwrap().media_sizes.available(), &[(320, 180)], "{codec:?}");
        }
        // Parameter sets satisfy Go's seeder before a complete frame arrives.
        // The complete variant carries only IDR slices, without parameter sets.
        assert_eq!(engine.ups.get(ui).unwrap().seed_deadline().is_some(), complete, "{codec:?}");
    }
    if unassembled {
        let up = engine.ups.get(ui).unwrap();
        assert!(peer.is_connected() && !up.started);
        if matches!(profile, ReportProfile::PartialVp9Key | ReportProfile::UnassembledVp8) {
            assert_eq!(up.media_sizes.available(), &[(640, 360)]);
            assert!(up.seed_deadline().is_none());
        }
        if matches!(profile, ReportProfile::UnassembledVp9 { .. }) {
            assert!(up.mime.eq_ignore_ascii_case("video/VP9"));
            assert!(up.seed_deadline().is_some(), "partial delta needs a keyframe request");
        }
        assert!(!up.dd_source.engaged() && !up.one_dd.engaged(0));
        assert!(first_frame.is_none());
        assert_eq!(first_bitrate, [None; 3]);
        assert_eq!(up.stats[0].last_seen, None);
        assert_eq!(up.bitrates(), [7_296, 0, 0], "{profile:?} {wire_packets:?}");
        let &[(received, sequence, size)] = wire_packets.as_slice() else {
            panic!("expected exactly one authenticated original fragment")
        };
        let auth_tag = engine.transports[&tid]
            .rtc
            .receive_srtp_auth_tag_len()
            .unwrap();
        assert_eq!(sequence, 1);
        assert_eq!(size - auth_tag, 114);
        let accepted_packets = engine
            .transports
            .get_mut(&tid)
            .unwrap()
            .rtc
            .direct_api()
            .stream_rx_by_mid(mid, None)
            .unwrap()
            .media_packets_received();
        assert_eq!(accepted_packets, 1);
        let elapsed = release_at.duration_since(received);
        assert_eq!(elapsed, Duration::from_millis(125));
        eprintln!(
            "INCOMPLETE_RUST accepted_packets={accepted_packets} logical_rtp_bytes=114 complete_frames=0 reported_bps={} elapsed_ms={}",
            unassembled_bitrate.unwrap(),
            elapsed.as_millis()
        );
        let release_at = if matches!(profile, ReportProfile::UnassembledVp9 { .. }) {
            let deadline = engine.ups.get(ui).unwrap().seed_deadline().unwrap();
            let before = engine.io.plis;
            engine.down_timers(deadline);
            assert_eq!(engine.io.plis, before + 1);
            deadline
        } else {
            release_at
        };
        engine.handle_command(
            MediaCommand::UnpublishTrack {
                track_sid: sid.clone(),
            },
            release_at,
        );
        engine.handle_command(MediaCommand::CloseTransport(tid), release_at);
        assert!(!engine.transports.contains_key(&tid) && !engine.up_by_sid.contains_key(&sid));
        return first_bitrate;
    }
    assert!(
        peer.is_connected() && first_frame.is_some(),
        "real ICE/DTLS/SRTP did not produce a parsed {mime} DD packet"
    );
    let up = engine.ups.get(ui).unwrap();
    if two_fragments {
        assert_eq!(up.svc, late_av1 || (missing_dd && !missing_av1));
        assert_eq!(up.dd_source.engaged(), missing_dd);
        if profile == ReportProfile::MissingDd {
            assert_eq!(up.media_sizes.available(), &[(640, 360)]);
        }
        assert!(!up.one_dd.engaged(0));
        assert_eq!(up.av1_packets.is_active(), late_av1);
        assert_eq!(
            wire_packets
                .iter()
                .map(|(_, seq, _)| *seq)
                .collect::<Vec<_>>(),
            if late_av1 { vec![1, 2, 3] } else { vec![1, 2] }
        );
    } else if layered {
        assert!(up.svc && !up.dd_source.engaged());
        assert_eq!(wire_packets.len(), 2);
        // One authenticated packet per spatial layer on a shared SSRC.
        // The first 500 ms cycle requires one base and five enhancement packets.
        let start = first_frame.unwrap();
        assert_eq!(up.available(start + Duration::from_millis(125)), [true, true, false]);
        assert_eq!(up.available(start + Duration::from_millis(500)), [true, false, false]);
    } else if one {
        assert!(
            !up.svc && up.one_dd.engaged(0),
            "physical independent encoding"
        );
        assert_eq!(wire_packets.len(), if independent { 2 } else { 1 });
    } else {
        assert!(up.svc, "actual source entered aggregate DD path");
    }
    let measured = engine.ups.get(ui).unwrap().bitrates();
    if mixed {
        assert!(rtx.is_some() && withheld.is_some() && observed_padding);
        let elapsed = first_bitrate[0].expect("aggregate DD must report actual repaired media");
        let auth_tag = engine.transports[&tid]
            .rtc
            .receive_srtp_auth_tag_len()
            .expect("real publisher SRTP profile");
        assert_eq!(
            wire_packets
                .iter()
                .map(|(_, seq, _)| *seq)
                .collect::<Vec<_>>(),
            [1, 3]
        );
        let base = wire_packets
            .iter()
            .map(|(_, _, size)| size - auth_tag)
            .sum::<usize>();
        let rtx = repaired.expect("actual network loss should elicit authenticated RTX") - auth_tag;
        let to_bps = |bytes: usize| (bytes as f64 * 8.0 / elapsed.as_secs_f64()) as u64;
        let actual_base = engine.ups.get(ui).unwrap().bitrate_observation().bitrates[0][0];
        eprintln!(
            "actual padded/RTX SRTP: base={base} repair_outer={rtx} repair_logical={} rates={actual_base}/{}",
            rtx - 2,
            measured[0]
        );
        assert_eq!(actual_base, to_bps(base));
        assert_eq!(measured, [to_bps(rtx - 2), 0, 0]);
    }
    let expected = first_bitrate[0].filter(|_| !pause_resume && !mixed).map(|elapsed| {
        let auth_tag_len = engine.transports[&tid]
            .rtc
            .receive_srtp_auth_tag_len()
            .expect("authenticated SRTP protection profile");
        if independent {
            let rates = up.bitrate_observation().bitrates[0];
            let base = wire_packets[0].2 - auth_tag_len;
            let base_bps = (base as f64 * 8.0 / elapsed.as_secs_f64()) as u64;
            assert_eq!(rates, [base_bps, measured[0], 0, 0]);
        }
        let first = first_frame.unwrap();
        let mut rtp_bytes = [0usize; 3];
        for &(sent, seq, size) in &wire_packets {
            if sent >= first && sent < first + elapsed {
                let packet_size = size - auth_tag_len;
                assert!(packet_size > 90, "RTP header is present");
                match temporal {
                    Some(true) if seq == 2 => rtp_bytes[0] += packet_size,
                    // Both present decode targets resolve to S0T0, which v1.14.1 charges once per packet.
                    Some(false) if seq == 1 => rtp_bytes[0] += packet_size,
                    Some(_) => {}
                    None if late_av1 && seq == 3 => rtp_bytes[1] += packet_size,
                    None if one || two_fragments => rtp_bytes[0] += packet_size,
                    None => {
                        if !seq.is_multiple_of(2) {
                            rtp_bytes[0] += packet_size;
                        }
                        rtp_bytes[1] += packet_size;
                    }
                }
            }
        }
        eprintln!("source={source:?} profile={profile:?} expected_rtp_bytes={rtp_bytes:?} measured_bps={measured:?}");
        rtp_bytes.map(|size| (size as f64 * 8.0 / elapsed.as_secs_f64()) as u64)
    });
    if late_av1 {
        // S0 was registered before DD appeared. Only S1 shares the DD worker.
        let up = engine.ups.get_mut(ui).unwrap();
        assert_eq!(up.configured_layers(), [true, true, false]);
        assert_eq!(up.svc_published, Some(1));
        let before = up.bitrate_observation();
        assert!(before.completed_at[0].is_some() && before.completed_at[1].is_some());
        assert!(up.layer_available(0, release_at));
        up.set_expected_at(-1, release_at);
        up.set_expected_at(1, release_at);
        let after = up.bitrate_observation();
        assert_eq!(after.completed_at[0], None);
        assert_eq!(after.bitrates[0], [0; 4]);
        assert_eq!(after.completed_at[1], before.completed_at[1]);
        assert_eq!(after.bitrates[1], before.bitrates[1]);
        // The DD mask still includes S0, but the ordinary tracker must wait
        // for a new packet after a dynacast reset.
        assert!(!up.layer_available(0, release_at));
        assert!(up.layer_available(1, release_at));
    }
    engine.handle_command(
        MediaCommand::UnpublishTrack {
            track_sid: sid.clone(),
        },
        release_at,
    );
    engine.handle_command(MediaCommand::CloseTransport(tid), release_at);
    assert!(!engine.transports.contains_key(&tid));
    assert!(!engine.up_by_sid.contains_key(&sid));
    if temporal.is_some() {
        assert!(
            first_bitrate[0].is_some(),
            "authenticated temporal source must report"
        );
    }
    if let Some(expected) = expected {
        assert_eq!(
            measured, expected,
            "video tracker must charge complete logical RTP"
        );
    }
    if pause_resume {
        let transmitted_while_muted = wire_packets.iter().any(|(sent, _, _)| {
            let tick = sent.duration_since(start).as_millis();
            (320..680).contains(&tick)
        });
        assert!(transmitted_while_muted, "muted phase received actual SRTP");
        eprintln!("encrypted DD mute/resume epochs (ms, bps, generation): {epochs:?}");
        assert_eq!(epochs.len(), 4);
        let epoch_costs = |epoch: usize| crate::allocator::spatial_costs(&epochs[epoch].1);
        assert!(
            epoch_costs(0)[0] > 0 && epoch_costs(0)[1] > 0,
            "original epoch"
        );
        assert_eq!(epoch_costs(1), [0; 3], "mute drains despite incoming RTP");
        assert_eq!(epoch_costs(2), [0; 3], "unmute clears the measured sample");
        assert_ne!(
            epochs[2].2, epochs[0].2,
            "unmute retires the old cost generation"
        );
        assert_eq!(
            epoch_costs(3),
            [0; 3],
            "bare continuations cannot start the new clock"
        );
        let fresh = fresh_seq.expect("fresh attached packet was written");
        let arrival = wire_packets
            .iter()
            .find(|(_, seq, _)| *seq == fresh)
            .expect("fresh attached packet was delivered over SRTP")
            .0;
        let due = arrival + Duration::from_millis(125);
        assert!(resumed_reports.iter().any(|(at, _)| *at < due));
        assert!(
            resumed_reports
                .iter()
                .filter(|(at, _)| *at < due)
                .all(|(_, rates)| *rates == [0; 3])
        );
        let (reported, rates) = resumed_reports
            .into_iter()
            .find(|(_, rates)| rates[0] > 0 && rates[1] > 0)
            .expect("fresh attached DD restarts both layers");
        assert_eq!(reported, due);
        eprintln!(
            "fresh DD arrival {:?}, first rates {rates:?} after {:?}",
            arrival.duration_since(start),
            reported.duration_since(arrival)
        );
    }
    first_bitrate
}

#[test]
fn actual_dd_bitrate_windows() {
    for (source, expected) in [(TrackSource::Camera, 125), (TrackSource::ScreenShare, 450)] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.video.bitrate_report.video = [
            Some(Duration::from_millis(125)),
            Some(Duration::from_millis(900)),
            None,
        ];
        engine.cfg.video.bitrate_report.screenshare = [
            Some(Duration::from_millis(450)),
            Some(Duration::from_millis(900)),
            None,
        ];
        let [low, high, absent] = report_after(engine, source, now, ReportProfile::Spatial);
        let low = low.expect("authenticated DD low report");
        assert_eq!(high, Some(low));
        assert_eq!(low, Duration::from_millis(expected), "{source:?}");
        assert_eq!(absent, None);
    }
}

#[test]
fn absent_base_interval_keeps_independently_configured_upper_layer() {
    for profile in [ReportProfile::Spatial, ReportProfile::SparseAv1] {
        for upper in [None, Some(Duration::from_millis(50))] {
            let now = Instant::now();
            let mut engine = engine(now);
            engine.cfg.video.bitrate_report.screenshare = [None, upper, None];
            // S1 starts on the second packet, 15 ms after the first S0 packet.
            assert_eq!(
                report_after(engine, TrackSource::ScreenShare, now, profile),
                [None, upper.map(|interval| interval + Duration::from_millis(15)), None],
                "{profile:?}"
            );
        }
    }
}

#[test]
fn authenticated_dd_mute_drains_and_resume_waits_for_fresh_target_epoch() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [
        Some(Duration::from_millis(125)),
        Some(Duration::from_millis(900)),
        None,
    ];
    report_after(engine, TrackSource::Camera, now, ReportProfile::PauseResume);
}

fn assert_actual_temporal_cost(send_enhancement: bool) {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(
            engine,
            TrackSource::Camera,
            now,
            ReportProfile::Temporal { send_enhancement },
        ),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn actual_dd_temporal_targets_keep_separate_complete_wire_costs() {
    assert_actual_temporal_cost(true);
}

#[test]
fn actual_dd_duplicate_base_targets_book_one_temporal_cell_per_packet() {
    assert_actual_temporal_cost(false);
}

#[test]
fn actual_dd_mixed_padding_and_rtx_charge_only_logical_packets() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(500)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::MixedRepair),
        [Some(Duration::from_millis(500)), None, None],
    );
}

#[test]
fn vp8_picture_id_still_uses_negotiated_dd_for_temporal_selection() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::Vp8PictureDd),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn vp8_stripped_payload_uses_authenticated_dd_packet_once() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::Vp8Dd),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn actual_independent_dd_encoding_charges_complete_logical_rtp() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::OneEncoding),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn actual_frame_assembled_vp9_charges_both_logical_packets() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(
            engine,
            TrackSource::Camera,
            now,
            ReportProfile::AssembledVp9
        ),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn independent_vp9_missing_dd_prices_the_payload_temporal_layers() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::IndependentFallback),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn late_av1_descriptor_preserves_the_base_tracker_window() {
    for frame_mode in [false, true] {
        let now = Instant::now();
        let mut engine = engine(now);
        if frame_mode {
            engine.cfg.video.stream_trackers.video =
                [Some(rtc_core::config::StreamTrackerSpec::Frame { min_fps: 5.0 }); 3];
        }
        let interval = Some(Duration::from_millis(125));
        engine.cfg.video.bitrate_report.video = [interval, interval, None];
        assert_eq!(
            report_after(engine, TrackSource::Camera, now, ReportProfile::LateAv1Dd),
            [interval, interval, None],
        );
    }
}

#[test]
fn missing_dd_av1_charges_logical_rtp_at_the_configured_interval() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::MissingAv1Dd),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn actual_missing_dd_vp9_charges_fallback_packets_once() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::MissingDd),
        [Some(Duration::from_millis(125)), None, None],
    );
}

#[test]
fn actual_vp9_incomplete_keyframe_reports_scalability_dimensions() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
    report_after(engine, TrackSource::Camera, now, ReportProfile::PartialVp9Key);
}

#[test]
fn actual_vp9_incomplete_picture_counts_at_packet_arrival() {
    for registered in [false, true] {
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)), None, None];
        assert_eq!(
            report_after(engine, TrackSource::Camera, now, ReportProfile::UnassembledVp9 { registered }),
            [None; 3],
        );
    }
}

#[test]
fn actual_vp9_svc_without_dd_charges_all_required_rtp_layers() {
    let now = Instant::now();
    let mut engine = engine(now);
    let interval = Some(Duration::from_millis(125));
    engine.cfg.video.bitrate_report.video = [interval, interval, None];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::LayeredVp9),
        [interval, interval, None],
    );
}

#[test]
fn vp8_packet_cost_does_not_depend_on_frame_completion() {
    for profile in [ReportProfile::UnassembledVp8, ReportProfile::AssembledVp8] {
        let now = Instant::now();
        let mut engine = engine(now);
        let interval = Some(Duration::from_millis(125));
        engine.cfg.video.bitrate_report.video = [interval, None, None];
        let expected = if profile == ReportProfile::AssembledVp8 { interval } else { None };
        assert_eq!(report_after(engine, TrackSource::Camera, now, profile), [expected, None, None]);
    }
}

#[test]
fn h26x_fragment_costs_use_rtp_before_reassembly() {
    for codec in [Codec::H264, Codec::H265] {
        for complete in [false, true] {
            let now = Instant::now();
            let mut engine = engine(now);
            let interval = Some(Duration::from_millis(125));
            engine.cfg.video.bitrate_report.video = [interval, None, None];
            let profile = ReportProfile::H26x { codec, complete };
            assert_eq!(
                report_after(engine, TrackSource::Camera, now, profile),
                [if complete { interval } else { None }, None, None],
                "{profile:?}",
            );
        }
    }
}

#[test]
fn invalid_hevc_temporal_layer_cannot_activate_a_polled_tracker() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)); 3];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::InvalidHevc),
        [None; 3],
    );
}

#[test]
fn invalid_vp8_descriptor_cannot_activate_a_polled_tracker() {
    let now = Instant::now();
    let mut engine = engine(now);
    engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)); 3];
    assert_eq!(
        report_after(engine, TrackSource::Camera, now, ReportProfile::InvalidVp8),
        [None; 3],
    );
}

#[test]
fn out_of_range_vp9_layers_cannot_activate_a_polled_tracker() {
    for layer in [0x80, 0x06] { // T4 or S3
        let now = Instant::now();
        let mut engine = engine(now);
        engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)); 3];
        assert_eq!(
            report_after(engine, TrackSource::Camera, now, ReportProfile::InvalidVp9(layer)),
            [None; 3],
        );
    }
}

#[test]
fn invalid_dd_cannot_activate_a_polled_tracker() {
    for codec in [Codec::Av1, Codec::Vp8, Codec::Vp9] {
        for raw in [&[0xc0, 0][..], &[0xc0, 0, 1], &[0xc0, 0, 1, 0x80]] {
            let now = Instant::now();
            let mut engine = engine(now);
            engine.cfg.video.bitrate_report.video = [Some(Duration::from_millis(125)); 3];
            assert_eq!(
                report_after(engine, TrackSource::Camera, now, ReportProfile::InvalidDd(codec, raw)),
                [None; 3],
            );
        }
    }
}

#[test]
fn independent_av1_upper_layers_include_lower_cost_in_allocator() {
    use rtc_core::model::{TrackCodec, VideoLayerMode};
    let now = Instant::now();
    let (mut e, tid, di, _peer, _) = peer_stats_connected_fixture(now);
    let down = e.downs.get_mut(di).unwrap();
    down.max_spatial = 2;
    let up = e.ups.get_mut(down.up).unwrap();
    up.mime = "video/AV1".into();
    up.svc = true;
    up.spec.codecs = vec![TrackCodec {
        mime_type: up.mime.clone(),
        layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        ..Default::default()
    }];
    let mut ext = str0m::rtp::ExtensionValues::default();
    ext.user_values.set(crate::av1::RawDescriptor(
        vec![0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20].into(),
    ));
    up.av1_packets.parse(&ext, 1, now, false).unwrap();
    let interval = Duration::from_millis(500);
    let mut config = rtc_core::config::VideoBitrateReport::default();
    config.video = [None, Some(interval / 2), Some(interval)];
    up.configure_bitrate_reports(config);
    assert!(up.independent_dd_trackers());
    up.max_seen_temporal = Some(0);
    up.svc_published = Some(2);
    for (layer, bytes) in [(1, 12_500), (2, 25_000)] {
        up.stats[layer].last_seen = Some(now);
        up.record_bitrate_bytes(layer as i32, 0, bytes, now);
    }
    let at = now + interval;
    up.advance_bitrate_reports(at);
    let rates = up.active_bitrates(up.bitrate_observation().bitrates, up.available(at));
    assert_eq!(rates[2][0], 600_000);
    e.allocate_transport(tid, at);
    let down = e.downs.get(di).unwrap();
    assert_eq!(down.last_grant.spatial, 2);
    assert_eq!(down.last_requested_bps, 600_000);

    // Only S1 closes another window. Its fresh cost must reach S2 even
    // though S2's own cached report has not changed.
    let up = e.ups.get_mut(down.up).unwrap();
    up.record_bitrate_bytes(1, 0, 9_375, at);
    let next = at + interval / 2;
    up.advance_bitrate_reports(next);
    e.allocate_transport(tid, next);
    assert_eq!(e.downs.get(di).unwrap().last_requested_bps, 700_000);
}
