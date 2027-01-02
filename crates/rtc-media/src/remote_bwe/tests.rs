use super::*;
use rtc_core::config::{PolicyDuration, RemoteBweConfig};
use std::time::{Duration, Instant};

fn config(preset: &str) -> RemoteBweConfig {
    let mut c = RemoteBweConfig::default();
    if preset == "fast" {
        c.channel_observer_non_probe.estimate.required_samples = 3;
        c.channel_observer_non_probe.estimate.required_samples_min = 3;
        c.channel_observer_non_probe.estimate.collapse_threshold = PolicyDuration::ZERO;
    }
    if preset == "negative" {
        c.channel_observer_non_probe.nack.window_min_duration = PolicyDuration::from_nanos(-1);
        c.channel_observer_non_probe.nack.window_max_duration = PolicyDuration::from_nanos(-1);
        c.channel_observer_probe.estimate.collapse_threshold = PolicyDuration::from_nanos(-1);
        c.channel_observer_probe.estimate.validity_window = PolicyDuration::from_nanos(-1);
        c.probe_controller.settle_wait_min = PolicyDuration::from_millis(-2);
        c.probe_controller.settle_wait_max = PolicyDuration::from_millis(-1);
        c.probe_controller.probe_regulator.base_interval = PolicyDuration::from_millis(-3);
        c.probe_controller.probe_regulator.min_duration = PolicyDuration::from_millis(-200);
    }
    // C71 single-leaf overrides; each arm must mirror the Go harness preset of the same
    // name in golden.py, because golden.tsv rows are produced from that Go preset.
    match preset {
        "att0" => c.nack_ratio_attenuator = 0.0,
        "eut05" => c.expected_usage_threshold = 0.5,
        "npTh0" => {
            c.channel_observer_non_probe
                .estimate
                .downward_trend_threshold = 0.0
        }
        "npMw0" => {
            c.channel_observer_non_probe
                .estimate
                .downward_trend_max_wait = PolicyDuration::ZERO
        }
        "npVw0" => c.channel_observer_non_probe.estimate.validity_window = PolicyDuration::ZERO,
        "npNrt09" => c.channel_observer_non_probe.nack.ratio_threshold = 0.9,
        "prbRs5" => c.channel_observer_probe.estimate.required_samples = 5,
        "prbRsm4" => c.channel_observer_probe.estimate.required_samples_min = 4,
        "prbThM1" => c.channel_observer_probe.estimate.downward_trend_threshold = -1.0,
        "prbCt10s" => {
            c.channel_observer_probe.estimate.collapse_threshold = PolicyDuration::from_secs(10)
        }
        "prbVw0" => c.channel_observer_probe.estimate.validity_window = PolicyDuration::ZERO,
        "prbRs5Mw5" => {
            c.channel_observer_probe.estimate.required_samples = 5;
            c.channel_observer_probe.estimate.downward_trend_max_wait =
                PolicyDuration::from_secs(5);
        }
        "prbRs5Mw0" => {
            c.channel_observer_probe.estimate.required_samples = 5;
            c.channel_observer_probe.estimate.downward_trend_max_wait = PolicyDuration::ZERO;
        }
        "prbNm0" => c.channel_observer_probe.nack.window_min_duration = PolicyDuration::ZERO,
        "prbNx0" => c.channel_observer_probe.nack.window_max_duration = PolicyDuration::ZERO,
        "prbNrt09" => c.channel_observer_probe.nack.ratio_threshold = 0.9,
        "npRs9" => c.channel_observer_non_probe.estimate.required_samples = 9,
        "npRsm6" => c.channel_observer_non_probe.estimate.required_samples_min = 6,
        "npCt0" => c.channel_observer_non_probe.estimate.collapse_threshold = PolicyDuration::ZERO,
        "npNm0" => c.channel_observer_non_probe.nack.window_min_duration = PolicyDuration::ZERO,
        "npX0" => c.channel_observer_non_probe.nack.window_max_duration = PolicyDuration::ZERO,
        "swNr0" => c.probe_controller.settle_wait_num_rtt = 0,
        "swMin1" => c.probe_controller.settle_wait_min = PolicyDuration::from_secs(1),
        "swMax100ms" => c.probe_controller.settle_wait_max = PolicyDuration::from_millis(100),
        "bi1" => c.probe_controller.probe_regulator.base_interval = PolicyDuration::from_secs(1),
        "mind1" => c.probe_controller.probe_regulator.min_duration = PolicyDuration::from_secs(1),
        "bf3" => c.probe_controller.probe_regulator.backoff_factor = 3.0,
        "mi4" => c.probe_controller.probe_regulator.max_interval = PolicyDuration::from_secs(4),
        "md1" => c.probe_controller.probe_regulator.max_duration = PolicyDuration::from_secs(1),
        "dif3" => c.probe_controller.probe_regulator.duration_increase_factor = 3.0,
        _ => {}
    }
    c
}
fn signal_code(value: ProbeSignal) -> i32 {
    match value {
        ProbeSignal::Inconclusive => 0,
        ProbeSignal::Congesting => 1,
        ProbeSignal::NotCongesting => 2,
    }
}
fn state_code(value: CongestionState) -> i32 {
    match value {
        CongestionState::None => 0,
        CongestionState::Congested => 2,
    }
}

#[test]
fn fixed_actual_go_source_golden_matches_each_policy_transition() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/remote_bwe/golden.tsv");
    let golden = std::fs::read_to_string(path).expect(
        "coordinator must generate golden.tsv by running the pinned actual-Go-source harness first",
    );
    let mut expected = golden.lines().filter(|line| !line.starts_with('#'));
    let start = Instant::now();
    let mut case = "";
    let mut controller = RemoteController::new(RemoteBweConfig::default(), start);
    for line in include_str!("operations.csv")
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
    {
        let f: Vec<_> = line.split(',').collect();
        if f[0] != case {
            case = f[0];
            controller = RemoteController::new(config(f[1]), start);
        }
        let at: u64 = f[2].parse().unwrap();
        let now = start + Duration::from_nanos(at);
        let a: i64 = f[4].parse().unwrap();
        let b: i64 = f[5].parse().unwrap();
        let c: i64 = f[6].parse().unwrap();
        let d: i64 = f[7].parse().unwrap();
        let mut changed = false;
        let mut finalized = false;
        let mut signal = -1;
        let mut result_bytes = 0;
        match f[3] {
            "remb" => changed = controller.on_remb(a, b, c as u32, d as u32, now).is_some(),
            "start" => controller.start_probe(
                a as u32,
                ProbeGoal {
                    desired_bps: b,
                    expected_usage_bps: c,
                    duration: controller.probe_duration(),
                    ..Default::default()
                },
                now,
            ),
            "done" => controller.finish_probe(
                a as u32,
                ProbeResult {
                    bytes_probe: b,
                    is_completed: true,
                    ..Default::default()
                },
                now,
            ),
            "rtt" => controller.update_rtt(a as f64 / 1_000_000_000.0),
            "reset" => controller.reset(now),
            "finalize" => {
                if let Some(out) = controller.finalize(now) {
                    finalized = true;
                    signal = signal_code(out.signal);
                    result_bytes = out.result.bytes_probe;
                }
            }
            "poll" => {}
            other => panic!("unknown operation {other}"),
        }
        let actual = format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            case,
            at,
            controller.capacity(),
            state_code(controller.state()),
            controller.goal_reached(),
            controller.can_probe(now),
            controller.probe_duration().as_nanos_i64(),
            changed,
            finalized,
            signal,
            result_bytes
        );
        assert_eq!(
            actual,
            expected.next().expect("missing Go output row"),
            "operation {line}"
        );
    }
    assert!(expected.next().is_none(), "unexpected additional Go output");
}

#[test]
fn optimistic_initial_is_not_a_received_estimate_and_thresholds_remain_strict() {
    let now = Instant::now();
    let mut c = RemoteController::new(config("fast"), now);
    assert_eq!(c.capacity(), 100_000_000);
    assert!(!c.can_probe(now));
    assert!(c.can_probe(now + Duration::from_nanos(1)));
    assert!(c.on_remb(1_000_000, 500_000, 100, 0, now).is_none());
    assert!(c.on_remb(900_000, 500_000, 100, 0, now).is_none());
    assert!(c.on_remb(800_000, 500_000, 100, 0, now).is_none());
    assert_eq!(
        c.capacity(),
        100_000_000,
        "above expected usage threshold must not commit"
    );
}
#[test]
fn measured_go_loss_window_vector_commits_the_logged_capacity() {
    let start = Instant::now();
    let mut c = RemoteController::new(RemoteBweConfig::default(), start);
    assert!(c.on_remb(2_847_232, 1_601_638, 786, 124, start).is_none());
    let change = c
        .on_remb(
            2_847_232,
            1_601_638,
            0,
            0,
            start + Duration::from_secs(2) + Duration::from_nanos(1),
        )
        .expect("124/786 must cross the 0.08 gate once the window is old enough");
    assert_eq!(change.to, CongestionState::Congested);
    assert_eq!(change.capacity, 1_500_567);
    assert_eq!(c.capacity(), 1_500_567);
}

#[test]
fn measured_starved_nack_cadence_leaves_optimistic_capacity() {
    let start = Instant::now();
    let mut c = RemoteController::new(RemoteBweConfig::default(), start);
    assert!(c.on_remb(633_844, 1_603_724, 255, 0, start).is_none());
    assert!(
        c.on_remb(
            633_844,
            1_603_724,
            255,
            12,
            start + Duration::from_millis(500)
        )
        .is_none()
    );
    assert!(
        c.on_remb(
            633_844,
            1_603_724,
            267,
            0,
            start + Duration::from_millis(2_500) + Duration::from_nanos(1)
        )
        .is_none()
    );
    assert_eq!(c.state(), CongestionState::None);
    assert_eq!(c.capacity(), 100_000_000);
}
#[test]
fn repeated_nacks_start_window_and_exact_minimum_is_not_triggered() {
    let now = Instant::now();
    let mut c = RemoteController::new(RemoteBweConfig::default(), now);
    c.on_remb(2_000_000, 1_000_000, 100, 100, now);
    assert!(
        c.on_remb(2_000_000, 1_000_000, 100, 0, now + Duration::from_secs(2))
            .is_none()
    );
    let changed = c
        .on_remb(
            2_000_000,
            1_000_000,
            100,
            0,
            now + Duration::from_secs(2) + Duration::from_nanos(1),
        )
        .unwrap();
    assert_eq!(changed.to, CongestionState::Congested);
    assert_eq!(c.capacity(), 866_666);
}

#[test]
fn paused_loss_window_commits_zero_despite_positive_remb() {
    let start = Instant::now();
    let mut c = RemoteController::new(RemoteBweConfig::default(), start);
    assert!(c.on_remb(29_301, 1_876_245, 70, 415, start).is_none());
    let mature = start + Duration::from_millis(2_001);
    let initial = c.on_remb(29_301, 1_876_245, 0, 0, mature).unwrap();
    assert_eq!(initial.capacity, 29_301);
    // Pausing removes expected usage while the previous NACK window is still live.
    let paused = mature + Duration::from_millis(650);
    let update = c.on_remb(29_301, 0, 0, 0, paused).unwrap();
    assert_eq!(update.from, CongestionState::Congested);
    assert_eq!(update.to, CongestionState::Congested);
    assert_eq!(update.capacity, 0);
    assert_eq!(c.capacity(), 0);
}

// Dual-client TURN trace, checked against Go RemoteBWE (8a74bad9) with
// a 10 ms RTT. Times are relative microseconds. Rounding to milliseconds
// can move a start across the regulator's strict three-second deadline.
#[test]
fn paused_video_recovers_only_after_enough_probe_feedback() {
    use Step::*;
    enum Step {
        Feedback(i64, i64, u32, u32, i64),
        Start(u32, i64),
        Done(u32, i64),
        Settle(ProbeSignal, i64),
    }
    let start = Instant::now();
    let mut c = RemoteController::new(RemoteBweConfig::default(), start);
    c.update_rtt(0.010);
    let trace = [
        (89_020, Feedback(205_725, 1_911_346, 65, 36, 100_000_000)),
        (635_015, Feedback(17_902, 1_755_936, 86, 182, 100_000_000)),
        (1_021_012, Feedback(17_902, 1_755_936, 61, 0, 100_000_000)),
        (1_490_008, Feedback(17_902, 1_437_683, 53, 149, 100_000_000)),
        (1_729_006, Feedback(17_902, 1_437_683, 35, 0, 100_000_000)),
        (2_380_001, Feedback(17_902, 1_101_289, 66, 120, 17_902)),
        (2_500_000, Feedback(17_902, 0, 0, 0, 0)),
        (2_628_998, Feedback(17_902, 0, 10, 0, 0)),
        (2_668_998, Feedback(17_902, 0, 0, 0, 0)),
        (3_361_992, Feedback(17_902, 0, 0, 0, 0)),
        (3_381_992, Start(1, 200)),
        (3_592_022, Done(1, 7_553)),
        (3_880_063, Settle(ProbeSignal::Inconclusive, 0)),
        (4_520_154, Feedback(17_902, 0, 0, 0, 0)),
        (5_186_119, Feedback(17_902, 0, 0, 0, 0)),
        (6_248_000, Feedback(17_902, 0, 0, 0, 0)),
        (6_480_974, Start(2, 300)),
        (6_766_994, Feedback(17_902, 0, 0, 0, 0)),
        (6_787_995, Done(2, 7_975)),
        (7_081_016, Settle(ProbeSignal::Inconclusive, 0)),
        (7_436_040, Feedback(17_902, 0, 0, 0, 0)),
        (8_648_285, Feedback(17_902, 0, 0, 0, 0)),
        (9_436_484, Feedback(17_902, 0, 0, 0, 0)),
        (9_481_496, Start(3, 450)),
        (9_727_468, Feedback(18_902, 0, 0, 0, 0)),
        (9_937_444, Done(3, 11_275)),
        (10_280_405, Settle(ProbeSignal::Inconclusive, 0)),
        (10_615_368, Feedback(18_902, 0, 0, 0, 0)),
        (11_247_250, Feedback(18_902, 0, 0, 0, 0)),
        (11_811_117, Feedback(18_902, 0, 0, 0, 0)),
        (12_580_936, Start(4, 675)),
        (12_860_998, Feedback(20_414, 0, 0, 0, 0)),
        (13_264_088, Done(4, 17_050)),
        (13_580_158, Settle(ProbeSignal::Inconclusive, 0)),
        (13_837_215, Feedback(20_414, 0, 0, 0, 0)),
        (15_217_263, Feedback(20_414, 0, 0, 0, 0)),
        (15_581_268, Start(5, 1_012)),
        (15_781_181, Feedback(22_047, 0, 0, 0, 0)),
        (16_396_915, Feedback(23_116, 0, 0, 0, 0)),
        (16_601_827, Done(5, 25_575)),
        (16_879_707, Settle(ProbeSignal::Inconclusive, 0)),
        (17_185_673, Feedback(23_116, 0, 0, 0, 0)),
        (18_628_279, Feedback(23_116, 0, 0, 0, 0)),
        (18_681_301, Start(6, 1_518)),
        (18_685_300, Feedback(24_965, 0, 0, 0, 0)),
        (19_205_172, Feedback(25_984, 0, 0, 0, 0)),
        (19_709_047, Feedback(27_008, 0, 0, 0, 0)),
        (20_204_945, Done(6, 38_225)),
        (20_227_953, Feedback(28_069, 0, 0, 0, 0)),
        (20_482_041, Settle(ProbeSignal::NotCongesting, 28_069)),
    ];
    for (us, step) in trace {
        let now = start + Duration::from_micros(us);
        match step {
            Feedback(estimate, usage, sent, repeated, expected) => {
                c.on_remb(estimate, usage, sent, repeated, now);
                assert_eq!(c.capacity(), expected, "feedback at {us}");
            }
            Start(id, ms) => {
                assert!(c.can_probe(now), "probe {id}");
                assert_eq!(c.probe_duration(), PolicyDuration::from_millis(ms));
                let goal = ProbeGoal {
                    desired_bps: 200_000,
                    duration: c.probe_duration(),
                    ..Default::default()
                };
                c.start_probe(id, goal, now);
            }
            Done(id, bytes) => {
                let result = ProbeResult {
                    bytes_probe: bytes,
                    is_completed: true,
                    ..Default::default()
                };
                c.finish_probe(id, result, now);
                assert!(c.finalize(now).is_none());
            }
            Settle(signal, capacity) => {
                let outcome = c.finalize(now).expect("probe should settle");
                assert_eq!(outcome.signal, signal);
                assert_eq!(outcome.capacity, capacity);
                assert_eq!(c.capacity(), capacity);
            }
        }
    }
}
