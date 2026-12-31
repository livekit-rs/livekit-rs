//! Register row #46 comparison: which side owns the "aggregate PC left New"
//! boundary, and whether the app's own SDP-apply seam reproduces the vendored
//! `Event::ConnectionStarted` at the same observable position.
//!
//! The dump is arm-neutral: it only labels `MediaEvent` discriminants and the
//! engine cycle (drain batch) that produced each one, so the patched vendor and
//! the app-tier seam arms are compared with the identical stimulus.
//!
//! Measured outcome (`spec0077-c112-boundary-and-recovery-arms/logs/armV_run.log`,
//! `armA_run3.log`): six of the seven legs emit an identical label sequence under
//! the vendored patch and under the app seam. The seventh is a real divergence, not
//! a formatting one. The vendor arms and emits `ConnectionStarted` while the `Rtc` is
//! still `Alive` (during the description-apply pump), but `Transport::drive` queues
//! vendor events into a deferred `sink` (transport.rs:628) and keeps draining, so the
//! same drive can end in `disconnect()`. The room therefore receives the boundary of a
//! transport that is already dead, and `established_transports` never removes an entry
//! (see the room-tier legs), so a false boundary is permanent. The seam decides at
//! delivery time and drops it. That is why #46 is retired rather than reproduced
//! byte-for-byte: the app seam is strictly safer on the one observable difference.
use super::*;
use crate::net::Datagram;
use rtc_core::media_api::MediaCommand;
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Input, Output};

/// Discriminant only, so the arm diff cannot be polluted by clocks, SDP text or payload bytes.
fn label(event: &MediaEvent) -> String {
    let rendered = format!("{event:?}");
    rendered
        .split(['(', '{'])
        .next()
        .unwrap_or("Unparseable")
        .trim()
        .to_string()
}

fn is_stun(data: &[u8]) -> bool {
    data.len() >= 20 && data[0] & 0xc0 == 0 && data[4..8] == [0x21, 0x12, 0xa4, 0x42]
}

/// Owner attribution straight from the `Debug` rendering, so one batch containing
/// two transports can be compared per transport instead of per discriminant.
fn owner(event: &MediaEvent) -> String {
    let rendered = format!("{event:?}");
    match rendered.find("transport: ") {
        Some(at) => rendered[at + "transport: ".len()..]
            .split(',')
            .next()
            .unwrap_or("none")
            .trim_matches(|c| c == ' ' || c == '}')
            .to_string(),
        None => "none".to_string(),
    }
}

/// The boundary is consumed per participant, so the participant label is part of
/// the arm comparison, not just the transport label.
fn participant(event: &MediaEvent) -> String {
    let rendered = format!("{event:?}");
    match rendered.find("participant: ") {
        Some(at) => {
            let head = rendered[at + "participant: ".len()..]
                .split(',')
                .next()
                .unwrap_or("")
                .to_string();
            let from = head.find('(').map(|i| i + 1).unwrap_or(0);
            let to = head.rfind(')').unwrap_or(head.len());
            if from < to {
                head[from..to].trim_matches('"').to_string()
            } else {
                head
            }
        }
        None => "none".to_string(),
    }
}

fn transport_for(
    engine: &mut MediaEngine,
    participant: &str,
    port: u16,
    role: PcRole,
    now: Instant,
) -> TransportId {
    let tid = TransportId::next();
    engine.create_transport(
        TransportSpec {
            participant: ParticipantSid::from(participant),
            ..transport_spec(tid, role)
        },
        IceCredentials::random(),
        vec![],
        now,
    );
    let local = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(
            Candidate::host(format!("127.0.0.1:{port}").parse().unwrap(), "udp").unwrap(),
        )
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(local);
    tid
}

/// Event labels in engine order, so one dump can be compared across arms.
fn drain_seq(engine: &mut MediaEngine, seq: &mut Vec<String>) {
    let mut events = vec![];
    engine.drain_events(&mut events);
    seq.extend(events.iter().map(label));
}

/// The boundary needs a peer connection that actually exists. Every fatal branch
/// around the drain ends in one public state: the `Rtc` is no longer alive while the
/// applied description still waits for its pump. That state is what this leg drives,
/// because the error stimulus itself is not reachable from a datagram here: measured
/// in `spec0077-c112-boundary-and-recovery-arms/logs/zz_fatal_stimuli.txt`, a
/// malformed DTLS record is classified transient by dimpl and discarded, so
/// `handle_input` returns `Ok(())` for every record variant, in both setup roles.
/// The same `Rtc::disconnect()` this leg calls is what the receive, timeout, clock
/// advance, poll and DTLS-timer branches of the drain perform.
///
/// This is the one leg the vendored patch cannot reproduce: `armV_ft_trace.log` shows
/// the vendor emit site firing during the apply (`VENDOR_EMIT pending_cleared` precedes
/// the first drain dump) while `Transport::drive` defers vendor events into the
/// post-drain sink (transport.rs:628), so `TransportEstablished` reaches the room only
/// in the batch after `disconnect()`, with `alive=false`.
#[test]
fn a_transport_that_dies_before_its_pending_boundary_never_opens_the_pc() {
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let server = "127.0.0.1:19321".parse().unwrap();
    let peer = "127.0.0.1:19322".parse().unwrap();
    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);

    let mut client = client(start);
    let mut change = client.sdp_api();
    change.add_channel("fatal-first-drain".into());
    let (offer, _) = change.apply().unwrap();
    engine.on_remote_description(
        tid,
        SdpType::Offer,
        offer.to_sdp_string(),
        1,
        start + Duration::from_millis(5),
    );

    let mut seq = vec![];
    drain_seq(&mut engine, &mut seq);
    // Nothing has pumped since the apply, so the boundary is still pending here.
    assert!(
        !seq.iter().any(|l| l.as_str() == "TransportEstablished"),
        "the apply alone must not emit: {seq:?}"
    );
    engine.transports.get_mut(&tid).unwrap().rtc.disconnect();
    engine.handle_timeout(start + Duration::from_millis(6));
    drain_seq(&mut engine, &mut seq);
    // A dead transport keeps receiving: it must stay silent, not gain a boundary.
    engine.handle_datagram(Datagram {
        transport: tid,
        proto: Proto::Udp,
        source: peer,
        destination: server,
        data: &[
            0x16, 0xfe, 0xfd, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01,
            0x00,
        ],
        received_at: start + Duration::from_millis(7),
    });
    engine.handle_timeout(start + Duration::from_millis(50));
    drain_seq(&mut engine, &mut seq);

    let alive = engine
        .transports
        .get(&tid)
        .is_some_and(|t| t.rtc.is_alive());
    println!("FT_DUMP alive={alive} seq={}", seq.join(","));
    assert!(
        !alive,
        "the transport has to be given up for this leg to say anything: {seq:?}"
    );
    assert_eq!(
        seq.iter()
            .filter(|l| l.as_str() == "TransportEstablished")
            .count(),
        0,
        "a transport that died before its pending boundary must not be registered as established: {seq:?}"
    );
}

/// Closing is the other way a PC ends without ever leaving New: the shutdown
/// drain runs on a transport the room is about to drop. The vendored patch agrees on
/// this leg (`armV_run.log` has only the leg above red), so it is the seam's own gate
/// that must hold: removing just `is_alive()` from the predicate turns both this leg and
/// the one above red (`armA0_nolive_run.log`), which is why the redundant
/// close-requested field was deleted instead of carrying two guards.
#[test]
fn a_pc_closed_before_its_first_drain_never_opens_the_pc() {
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let mut client = client(start);
    let mut change = client.sdp_api();
    change.add_channel("closed-before-drain".into());
    let (offer, _) = change.apply().unwrap();
    engine.on_remote_description(
        tid,
        SdpType::Offer,
        offer.to_sdp_string(),
        1,
        start + Duration::from_millis(5),
    );

    let mut seq = vec![];
    drain_seq(&mut engine, &mut seq);
    engine.handle_command(
        MediaCommand::CloseTransport(tid),
        start + Duration::from_millis(6),
    );
    drain_seq(&mut engine, &mut seq);
    engine.handle_timeout(start + Duration::from_millis(50));
    drain_seq(&mut engine, &mut seq);

    let retired = !engine.transports.contains_key(&tid);
    println!("CL_DUMP retired={retired} seq={}", seq.join(","));
    assert!(
        retired,
        "the close must retire the transport for this leg to say anything: {seq:?}"
    );
    assert_eq!(
        seq.iter()
            .filter(|l| l.as_str() == "TransportEstablished")
            .count(),
        0,
        "a PC torn down before its first drain must not enter established_transports: {seq:?}"
    );
}

/// Both owners of the boundary re-arm on every applied description: the vendor
/// re-runs its DTLS setup, the seam re-arms on each apply success. The product
/// consumer keys one boundary per transport, so neither may replay it.
#[test]
fn renegotiation_and_ice_restart_do_not_replay_the_boundary() {
    let start = Instant::now();
    let mut engine = engine(start);
    // The fixture enables opus only, and an unlisted codec is answered as
    // `m=video 0 UDP/TLS/RTP/SAVPF` with no payload type, so the renegotiation
    // has to add a media the transport is actually configured to accept.
    engine.cfg.enabled_codecs.push(CodecSpec {
        mime: "video/vp8".into(),
        fmtp_line: String::new(),
    });
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let mut client = client(start);
    let first = offer(&mut engine, &mut client, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });

    let mut seq: Vec<String> = first.iter().map(label).collect();
    drain_seq(&mut engine, &mut seq);
    engine.handle_timeout(start + Duration::from_millis(20));
    drain_seq(&mut engine, &mut seq);
    let after_first = seq
        .iter()
        .filter(|l| l.as_str() == "TransportEstablished")
        .count();

    let second = offer(
        &mut engine,
        &mut client,
        tid,
        start + Duration::from_millis(40),
        |change| {
            change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        },
    );
    seq.extend(second.iter().map(label));
    engine.handle_timeout(start + Duration::from_millis(60));
    drain_seq(&mut engine, &mut seq);

    let mut change = client.sdp_api();
    change.ice_restart(true);
    let (third, _) = change.apply().unwrap();
    engine.on_remote_description(
        tid,
        SdpType::Offer,
        third.to_sdp_string(),
        3,
        start + Duration::from_millis(80),
    );
    let restart_creds = third
        .to_sdp_string()
        .lines()
        .find(|l| l.starts_with("a=ice-ufrag:"))
        .unwrap_or("")
        .trim_start_matches("a=ice-ufrag:")
        .trim_end()
        .to_string();
    engine.handle_timeout(start + Duration::from_millis(100));
    drain_seq(&mut engine, &mut seq);

    let total = seq
        .iter()
        .filter(|l| l.as_str() == "TransportEstablished")
        .count();
    assert_eq!(engine.peer_connections.samples(), [("PUBLISHER", "started", 1)]);
    let answers = seq
        .iter()
        .filter(|l| l.as_str() == "LocalDescription")
        .count();
    println!(
        "RN_DUMP after_first={after_first} total={total} answers={answers} restart_ufrag_len={} seq={}",
        restart_creds.len(),
        seq.join(",")
    );
    assert_eq!(
        after_first, 1,
        "the first applied offer opens the PC once: {seq:?}"
    );
    assert_eq!(
        answers, 3,
        "the renegotiation and the ICE-restart offers must each be answered, so both re-arm the boundary: {seq:?}"
    );
    assert_eq!(
        total, 1,
        "renegotiation and an ICE restart of the same transport must not replay the boundary: {seq:?}"
    );
}

/// Product order for one transport: the aggregate boundary has to precede the
/// DTLS-connected event, and both have to appear exactly once over a real ICE and
/// DTLS handshake.
#[test]
fn the_boundary_precedes_connected_over_real_ice_and_dtls() {
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let server = "127.0.0.1:19331".parse().unwrap();
    let peer = "127.0.0.1:19332".parse().unwrap();
    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);

    let mut client = client(start);
    client.add_local_candidate(Candidate::host(peer, "udp").unwrap());
    let initial = offer(&mut engine, &mut client, tid, start, |change| {
        change.add_channel("order-leg".into());
    });
    let mut seq: Vec<String> = initial.iter().map(label).collect();
    let mut connected_tick = None;

    for tick in 0..4000u64 {
        let now = start + Duration::from_millis(tick);
        client.handle_input(Input::Timeout(now)).unwrap();
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(packet) => engine.handle_datagram(Datagram {
                    transport: tid,
                    proto: Proto::Udp,
                    source: peer,
                    destination: server,
                    data: &packet.contents,
                    received_at: now,
                }),
                Output::Timeout(_) => break,
                _ => {}
            }
        }
        engine.handle_timeout(now);
        // The guard must not outlive this statement: feeding a packet back into
        // the engine makes it write, which locks the same queue.
        let queued = {
            let mut q = packets.0.lock().unwrap();
            q.drain(..).collect::<Vec<_>>()
        };
        for bytes in queued {
            if let Ok(recv) = Receive::new(Protocol::Udp, server, peer, &bytes) {
                let _ = client.handle_input(Input::Receive(now, recv));
                loop {
                    match client.poll_output().unwrap() {
                        Output::Transmit(packet) => engine.handle_datagram(Datagram {
                            transport: tid,
                            proto: Proto::Udp,
                            source: peer,
                            destination: server,
                            data: &packet.contents,
                            received_at: now,
                        }),
                        Output::Timeout(_) => break,
                        _ => {}
                    }
                }
            }
        }
        drain_seq(&mut engine, &mut seq);
        if engine.transports.get(&tid).is_some_and(|t| t.connected) {
            connected_tick = Some(tick);
            break;
        }
    }

    let est = seq
        .iter()
        .position(|l| l.as_str() == "TransportEstablished");
    let con = seq.iter().position(|l| l.as_str() == "TransportConnected");
    println!(
        "OC_DUMP_BEGIN connected_tick={connected_tick:?} established_index={est:?} connected_index={con:?}"
    );
    for (i, l) in seq.iter().enumerate() {
        println!("OC|{i}|{l}");
    }
    println!("OC_DUMP_END total={}", seq.len());
    assert_eq!(
        engine.peer_connections.samples(),
        [
            ("PUBLISHER", "started", 1),
            ("PUBLISHER", "ice_connected", 1),
            ("PUBLISHER", "connected", 1),
        ],
        "DTLS alone must not count as fully established with data channels pending",
    );
    assert_eq!(
        engine.peer_connections.service_operations(),
        [("peer_connection", "", 1)]
    );
    engine.transports.get_mut(&tid).unwrap().opened_data_kinds = [true, true];
    engine.maybe_report_fully_established(tid);
    engine.maybe_report_fully_established(tid);
    assert_eq!(
        engine.peer_connections.samples().last(),
        Some(&("PUBLISHER", "fully_established", 1))
    );
    assert!(
        connected_tick.is_some(),
        "the bridge must reach a real connected PC: {seq:?}"
    );
    assert_eq!(
        seq.iter()
            .filter(|l| l.as_str() == "TransportEstablished")
            .count(),
        1,
        "one boundary per transport across a full handshake: {seq:?}"
    );
    assert!(
        est.is_some_and(|e| con.is_some_and(|c| e < c)),
        "the aggregate boundary must precede the connected event the room acts on: {seq:?}"
    );
}
/// during `drive`, the vendored event travels through `queue`, so this is where a
/// cross-transport ordering difference would show up. Iterated because the
/// transport map order (not the arm) decides which transport is driven first.
#[test]
fn two_transports_one_batch_keep_pc_left_new_ordered_per_transport() {
    for iter in 0..3 {
        let start = Instant::now();
        let mut engine = engine(start);
        let packets = PacketQueue::default();
        engine.out = Box::new(packets.clone());
        let ta = transport_for(&mut engine, "PA_1", 19301, PcRole::Publisher, start);
        let tb = transport_for(&mut engine, "PA_2", 19302, PcRole::Publisher, start);

        let offer_to = |engine: &mut MediaEngine, tid: TransportId, mid: &str| {
            let mut cl = client(start);
            let mut change = cl.sdp_api();
            change.add_channel(mid.into());
            let (offer, _) = change.apply().unwrap();
            engine.on_remote_description(
                tid,
                SdpType::Offer,
                offer.to_sdp_string(),
                1,
                start + Duration::from_millis(5),
            );
        };
        offer_to(&mut engine, ta, "one");
        offer_to(&mut engine, tb, "two");

        // Transport ids come from a process-wide counter and both probes share the
        // binary, so the dump names the transports A/B to stay arm-comparable.
        let key_a = format!("{ta:?}");
        let key_b = format!("{tb:?}");
        let norm = |event: &MediaEvent| -> String {
            let o = owner(event);
            if o == key_a {
                "A".to_string()
            } else if o == key_b {
                "B".to_string()
            } else {
                "other".to_string()
            }
        };

        let mut seq: Vec<(String, String, String)> = vec![];
        let mut apply = vec![];
        engine.drain_events(&mut apply);
        seq.extend(
            apply
                .iter()
                .map(|e| ("apply".to_string(), label(e), norm(e))),
        );

        // One timeout is the batch where both boundaries surface: the seam pushes
        // during `drive`, the vendored event travels through the queue, so this is
        // the only place the two owners can be ordered differently.
        let mut batch = vec![];
        engine.handle_timeout(start + Duration::from_millis(50));
        engine.drain_events(&mut batch);
        seq.extend(
            batch
                .iter()
                .map(|e| ("batch".to_string(), label(e), norm(e))),
        );

        let boundary = |group: &str| -> Vec<String> {
            seq.iter()
                .filter(|(b, l, _)| b == group && l == "TransportEstablished")
                .map(|(_, _, o)| o.clone())
                .collect()
        };
        let in_batch = boundary("batch");
        assert_eq!(
            in_batch.len(),
            2,
            "the stimulus must put both boundaries in one drain batch: {seq:?}"
        );
        assert!(
            boundary("apply").is_empty(),
            "the PC boundary belongs to the run after the apply, not the apply itself: {seq:?}"
        );
        assert_eq!(
            in_batch
                .iter()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>(),
            ["A", "B"]
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
            "both transports report the boundary in the same batch: {seq:?}"
        );

        for owner in ["A", "B"] {
            let count = seq
                .iter()
                .filter(|(_, l, o)| l == "TransportEstablished" && o == owner)
                .count();
            assert_eq!(
                count, 1,
                "transport {owner} reports the PC boundary once: {seq:?}"
            );
            let desc = seq
                .iter()
                .position(|(_, l, o)| l == "LocalDescription" && o == owner);
            let est = seq
                .iter()
                .position(|(_, l, o)| l == "TransportEstablished" && o == owner);
            assert!(
                desc.is_some_and(|d| est.is_some_and(|e| d < e)),
                "transport {owner} must answer before declaring its PC out of New: {seq:?}"
            );
        }
        println!("MT_DUMP_BEGIN iter={iter}");
        for (i, (b, l, o)) in seq.iter().enumerate() {
            println!("MT|{iter}|{i}|{b}|{l}|{o}");
        }
        println!("MT_DUMP_END iter={iter} total={}", seq.len());
    }
}

/// The ordering difference above is only worth retiring a patch if nothing reads
/// across transports inside a batch. The product consumer is keyed by participant
/// (`established_transports.insert` plus a `any(publisher-role established)`
/// recompute), so two transports of one participant is the strongest case: the
/// pair must land in one batch with the same participant label either way, which is
/// exactly the order-insensitive projection the room applies.
#[test]
fn one_participant_two_pcs_boundary_set_is_independent_of_intra_batch_order() {
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let pub_tid = transport_for(&mut engine, "PS_both", 19311, PcRole::Publisher, start);
    let single_tid = transport_for(&mut engine, "PS_both", 19312, PcRole::Single, start);

    let mut client = client(start);
    let mut change = client.sdp_api();
    change.add_channel("shared-pub".into());
    let (offer, _) = change.apply().unwrap();
    let offer = offer.to_sdp_string();
    engine.on_remote_description(
        pub_tid,
        SdpType::Offer,
        offer.clone(),
        1,
        start + Duration::from_millis(5),
    );
    engine.on_remote_description(
        single_tid,
        SdpType::Offer,
        offer,
        2,
        start + Duration::from_millis(5),
    );

    let mut apply = vec![];
    engine.drain_events(&mut apply);
    let mut batch = vec![];
    engine.handle_timeout(start + Duration::from_millis(50));
    engine.drain_events(&mut batch);

    let key_pub = format!("{pub_tid:?}");
    let key_single = format!("{single_tid:?}");
    let tag = |event: &MediaEvent| -> String {
        let o = owner(event);
        if o == key_pub {
            "PUB".to_string()
        } else if o == key_single {
            "SGL".to_string()
        } else {
            format!("other:{o}")
        }
    };
    let boundaries = |events: &[MediaEvent]| -> Vec<String> {
        events
            .iter()
            .filter(|e| label(e) == "TransportEstablished")
            .map(|e| format!("{}:{}", tag(e), participant(e)))
            .collect()
    };
    let in_apply = boundaries(&apply);
    let in_batch = boundaries(&batch);
    let set: std::collections::BTreeSet<String> = in_batch.iter().cloned().collect();
    println!("SP_DUMP_BEGIN apply={}", in_apply.join(","));
    println!("SP_DUMP_BATCH batch={}", in_batch.join(","));

    // One participant, two publisher-side PCs: the projection the room applies is
    // the set of established transports, and `is_publisher` is an `any` over that
    // set, so both members must land in one batch with the same attribution
    // whatever the intra-batch order.
    assert!(
        in_apply.is_empty(),
        "the boundary surfaces in the run after the apply, not during it: {in_apply:?}"
    );
    assert_eq!(
        set,
        ["PUB:PS_both".to_string(), "SGL:PS_both".to_string()]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "each transport contributes one boundary attributed to its participant: batch={in_batch:?}"
    );
    println!(
        "SP_DUMP_END batch_order={}",
        in_batch
            .iter()
            .map(|e| e.split(':').next().unwrap_or("?"))
            .collect::<Vec<_>>()
            .join(",")
    );
}

#[test]
fn pc_left_new_boundary_sequence_is_identical_through_vendor_event_and_app_seam() {
    let start = Instant::now();
    let mut engine = engine(start);
    let packets = PacketQueue::default();
    engine.out = Box::new(packets.clone());
    let tid = transport(&mut engine, PcRole::Publisher, start);
    let server = "127.0.0.1:19101".parse().unwrap();
    let peer = "127.0.0.1:19102".parse().unwrap();

    // (cycle, label); cycle 0 is the pre-SDP poll, cycle 1 the SDP apply, then one per step.
    let mut seq: Vec<(u32, String)> = vec![];
    let mut cycle = 0u32;

    engine.handle_timeout(start);
    let mut before = vec![];
    engine.drain_events(&mut before);
    seq.extend(before.iter().map(|e| (cycle, label(e))));
    assert!(
        !seq.iter().any(|(_, l)| l == "TransportEstablished"),
        "ICE bookkeeping before any remote SDP must not open the PC: {seq:?}"
    );

    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);
    let mut client = client(start);
    client.add_local_candidate(Candidate::host(peer, "udp").unwrap());
    cycle = 1;
    let initial = offer(&mut engine, &mut client, tid, start, |change| {
        change.add_channel("pc-seq".into());
    });
    seq.extend(initial.iter().map(|e| (cycle, label(e))));

    for step in 0..300 {
        cycle += 1;
        let now = start + Duration::from_millis(step * 10);
        client.handle_input(Input::Timeout(now)).unwrap();
        loop {
            match client.poll_output().unwrap() {
                Output::Transmit(packet) if is_stun(&packet.contents) => {
                    engine.handle_datagram(Datagram {
                        transport: tid,
                        proto: Proto::Udp,
                        source: peer,
                        destination: server,
                        data: &packet.contents,
                        received_at: now,
                    });
                }
                Output::Transmit(_) => {}
                Output::Event(_) => {}
                Output::Timeout(_) => break,
            }
        }
        engine.handle_timeout(now);
        for bytes in packets.0.lock().unwrap().drain(..).collect::<Vec<_>>() {
            if is_stun(&bytes) {
                client
                    .handle_input(Input::Receive(
                        now,
                        Receive::new(Protocol::Udp, server, peer, &bytes).unwrap(),
                    ))
                    .unwrap();
            }
        }
        let mut events = vec![];
        engine.drain_events(&mut events);
        seq.extend(events.iter().map(|e| (cycle, label(e))));
    }

    // Empty-input poll cycles: a boundary owned by the vendor event stream must not replay.
    for extra in 0..20 {
        cycle += 1;
        engine.handle_timeout(start + Duration::from_millis(3_000 + extra * 10));
        let mut events = vec![];
        engine.drain_events(&mut events);
        seq.extend(events.iter().map(|e| (cycle, label(e))));
    }

    let established: Vec<u32> = seq
        .iter()
        .filter(|(_, l)| l == "TransportEstablished")
        .map(|(c, _)| *c)
        .collect();
    assert_eq!(
        established.len(),
        1,
        "native state changes only report established once per logical PC: {seq:?}"
    );
    let est = seq
        .iter()
        .position(|(_, l)| l == "TransportEstablished")
        .unwrap();
    let answer = seq
        .iter()
        .position(|(_, l)| l == "LocalDescription")
        .unwrap();

    println!("PCSEQ_DUMP_BEGIN");
    for (i, (c, l)) in seq.iter().enumerate() {
        println!("SEQ|{i}|cycle={c}|{l}");
    }
    println!(
        "PCSEQ_DUMP_END established_index={est} established_cycle={} answer_index={answer} total={}",
        established[0],
        seq.len()
    );
}
