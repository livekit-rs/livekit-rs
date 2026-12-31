use super::*;
use rtc_core::{
    config::VideoBitrateReport,
    model::{TrackCodec, VideoLayerMode},
};
use std::sync::Arc;
use str0m::{media::Frequency, rtp::ExtensionValues};

/// The subscriber-side cost read: a temporal cap of `MAX_TEMPORAL` is the shape a
/// subscriber with no fps ceiling gets, which keeps the whole ladder on offer.
fn resolve(
    up: &UpTrack,
    cache: &mut crate::allocator::LayerBitrateCache,
    declared: [u64; 3],
    at: Instant,
) -> crate::allocator::CostMatrix {
    cache.resolve(
        &up.sid,
        up.bitrate_observation(),
        declared,
        crate::layers::MAX_TEMPORAL,
        at,
    )
}

#[test]
fn active_vp9_dd_mask_controls_layer_availability_and_reported_cost() {
    check_dd_mask("video/VP9");
}

#[test]
fn active_av1_dd_mask_controls_layer_availability_and_reported_cost() {
    check_dd_mask("video/AV1");
}

fn check_dd_mask(mime: &str) {
    let start = Instant::now();
    let interval = Duration::from_millis(125);
    let mut up = svc_tests::track(start);
    up.mime = mime.into();
    up.spec.codecs.push(TrackCodec {
        mime_type: mime.into(),
        layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        ..Default::default()
    });
    up.configure_bitrate_reports(VideoBitrateReport {
        video: [Some(interval), Some(interval), None],
        ..Default::default()
    });
    let mut parser = crate::av1::PacketReceiver::default();
    let mut observe = |up: &mut UpTrack, sequence: u64, descriptor: &[u8], now: Instant| {
        let mut ext = ExtensionValues::default();
        ext.user_values
            .set(crate::av1::RawDescriptor(Arc::from(descriptor)));
        let parsed = parser.parse(&ext, sequence, now, false).unwrap();
        up.on_av1_packet(
            &parsed,
            MediaTime::new(sequence * 3000, Frequency::NINETY_KHZ),
            100,
            128,
            now,
        );
    };

    observe(&mut up, 1, &[0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20], start);
    let report = start + interval;
    assert!(up.advance_bitrate_reports(report));
    assert_eq!(up.available(report), [true, true, false]);
    let upper_rate = up.bitrates()[1];
    assert_eq!(upper_rate, 8192);
    let declared = [100_000, 200_000, 300_000];
    let mut warm = crate::allocator::LayerBitrateCache::default();
    let mut cold = crate::allocator::LayerBitrateCache::default();
    let check_plan = |phase, bitrates, cap| {
        let tracks = [crate::allocator::AllocTrack {
            priority: crate::allocator::PRIORITY_DEFAULT,
            max_spatial: 2,
            max_temporal: crate::layers::MAX_TEMPORAL,
            recovery: None,
            bitrates,
            exempt: false,
        }];
        let plan = crate::allocator::plan(Some(100_000), &tracks, 0, true);
        assert_eq!(plan.caps, [cap]);
        assert_eq!(plan.allocated_bps, 8192);
        assert_eq!(crate::allocator::next_probe_budget(&tracks, &plan), None);
        eprintln!(
            "ACTIVE_DD_ALLOC_RUST phase={phase} cap={cap} bps={}",
            plan.allocated_bps
        );
    };
    let active = resolve(&up, &mut warm, declared, report);
    assert_eq!(crate::allocator::spatial_costs(&active), [8192, 8192, 0]);
    check_plan("attached", active, 1);

    let shrunk = report + Duration::from_millis(1);
    observe(&mut up, 2, &[0xc0, 0, 2, 0x42], shrunk);
    assert_eq!(up.available(shrunk), [true, false, false], "mask shrank");
    assert_eq!(up.bitrates()[1], 0, "inactive upper cost must be hidden");
    for cache in [&mut warm, &mut cold] {
        let bitrates = resolve(&up, cache, declared, shrunk);
        assert_eq!(crate::allocator::spatial_costs(&bitrates), [8192, 0, 0]);
        check_plan("shrunk", bitrates, 0);
    }

    let restored = shrunk + Duration::from_millis(1);
    observe(&mut up, 3, &[0xc0, 0, 3, 0x46], restored);
    assert_eq!(up.available(restored), [true, true, false], "mask restored");
    assert_eq!(up.bitrates()[1], upper_rate, "restore the completed cost");
    for cache in [&mut warm, &mut cold] {
        let bitrates = resolve(&up, cache, declared, restored);
        assert_eq!(
            bitrates, active,
            "a completed window remains eligible after the layer is reactivated"
        );
        check_plan("restored", bitrates, 1);
    }

    let idle = restored + Duration::from_secs(2);
    assert_eq!(
        up.available(idle),
        [true, true, false],
        "DD has no idle timeout"
    );
}

#[test]
fn unregistered_dd_source_layer_cannot_restart_base_after_resume() {
    let start = Instant::now();
    let interval = Duration::from_millis(125);
    let mut up = svc_tests::track(start);
    up.mime = "video/AV1".into();
    up.spec.codecs.push(TrackCodec {
        mime_type: up.mime.clone(),
        layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        ..Default::default()
    });
    up.configure_bitrate_reports(VideoBitrateReport {
        video: [Some(interval), None, None],
        ..Default::default()
    });
    let mut parser = crate::av1::PacketReceiver::default();
    let mut observe = |up: &mut UpTrack, seq: u64, raw: &[u8], now| {
        let mut ext = ExtensionValues::default();
        ext.user_values
            .set(crate::av1::RawDescriptor(Arc::from(raw)));
        let parsed = parser.parse(&ext, seq, now, false).unwrap();
        assert!(parsed.active_targets_updated);
        up.on_av1_packet(
            &parsed,
            MediaTime::new(seq * 3000, Frequency::NINETY_KHZ),
            100,
            128,
            now,
        );
        parsed.spatial()
    };
    observe(&mut up, 1, &[0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20], start);
    assert!(up.layer_available(0, start));
    up.set_bitrate_muted(true, start);
    let resume = start + interval;
    up.set_bitrate_muted(false, resume);
    // S1 has no reporting interval. Its mask update reaches the parser,
    // but ReceiverBase cannot dispatch it to a tracker.
    assert_eq!(observe(&mut up, 2, &[0xc1, 0, 2, 0x44], resume), 1);
    assert!(!up.layer_available(0, resume));
    assert_eq!(up.next_bitrate_report(), None);
    let base = resume + interval;
    assert_eq!(observe(&mut up, 3, &[0xc0, 0, 3, 0x46], base), 0);
    assert!(up.layer_available(0, base));
    assert_eq!(up.next_bitrate_report(), Some(base + interval));
    up.advance_bitrate_reports(base + interval);
    assert_eq!(up.bitrates(), [8192, 0, 0]);
}
