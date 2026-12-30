// Exercise the same authenticated tracker that supplies WHIP and traffic snapshots.
#![allow(dead_code)]
use std::time::Instant;
use str0m::{format, media, rtp};
#[path = "../../../vendor/str0m/src/receive_policy.rs"]
mod receive_policy;
#[path = "../../../vendor/str0m/src/receive_traffic.rs"]
mod receive_traffic;
use receive_traffic::{Registry, Tracker};

fn tracker() -> Tracker {
    Tracker::new(media::Mid::from("0"), 1, Registry::default())
}

#[test]
fn repair_needs_primary_and_only_fills_a_gap_once() {
    let mut m = tracker();
    let at = Instant::now();
    for (seq, repair, payload, padding) in [
        (0, true, 100, 0),
        (1, false, 100, 20),
        (3, false, 0, 32),
        (2, true, 100, 20),
        (2, true, 100, 20),
    ] {
        m.receive(
            12 + payload + padding,
            format::Codec::Vp9,
            media::Pt::from(98),
            repair,
            false,
            seq,
            repair.then_some(seq as u16),
            payload > 0,
            100,
            90000,
            false,
            at,
        );
    }
    let snapshot = m.registry.take().pop().unwrap();
    assert_eq!(snapshot.media_bytes, 264);
    assert_eq!(snapshot.bytes, 440);
}
#[test]
#[ignore = "requires coordinator-run fixed RTPStatsReceiver byte oracle"]
fn actual_go_receiver_bytes() {
    let cases = std::fs::read_to_string(std::env::var("WHIP_METRICS_GO_CASES").expect("TSV cases"))
        .unwrap();
    let results =
        std::fs::read_to_string(std::env::var("WHIP_METRICS_GO_RESULTS").expect("actual Go TSV"))
            .unwrap();
    let cases: Vec<_> = cases.lines().collect();
    let rows: Vec<_> = results.lines().collect();
    assert_eq!(cases.len(), 6);
    assert_eq!(rows.len(), 6);
    let at = Instant::now();
    for (case, row) in cases.iter().zip(rows.iter()) {
        let (id, packets) = case.split_once('\t').unwrap();
        let (actual_id, expected) = row.split_once('\t').unwrap();
        assert_eq!(id, actual_id);
        let mut m = tracker();
        for packet in packets.split(';') {
            let p: Vec<u64> = packet.split(',').map(|s| s.parse().unwrap()).collect();
            assert_eq!(p.len(), 5);
            m.receive(
                (p[2] + p[3] + p[4]) as usize,
                format::Codec::Vp9,
                media::Pt::from(98),
                false,
                false,
                p[0],
                None,
                p[3] > 0,
                p[1] as u32,
                90000,
                false,
                at,
            );
        }
        assert_eq!(
            m.registry.take().pop().map_or(0, |v| v.media_bytes),
            expected.parse::<u64>().unwrap(),
            "{id}"
        );
    }
}

#[test]
fn go_prestart_rejection_and_history_boundary() {
    // Captured from RTPStatsReceiver.Update and ToProto with 13-byte packets.
    for (packets, expected) in [
        (&[(20, 100), (19, 100)][..], 13),
        (&[(1, 100), (9000, 200), (1, 100)][..], 39),
    ] {
        let mut m = tracker();
        let now = Instant::now();
        for &(seq, timestamp) in packets {
            m.receive(
                13,
                format::Codec::Vp9,
                media::Pt::from(98),
                false,
                false,
                seq,
                None,
                true,
                timestamp,
                90000,
                false,
                now,
            );
        }
        assert_eq!(m.registry.take().pop().unwrap().media_bytes, expected);
    }
}
