//! Parsed native offer/answer and real candidate event consumers; no socket claim.
use super::*;
use crate::net::LocalCandidate;
use rtc_core::media_api::MediaCommand;
use rtc_core::session::CandidateInit;
use rtc_core::transport_fallback::IcePreference;
use str0m::Candidate;

#[test]
fn source_ice_preference_filters_actual_both_pc_sdp_and_trickle_and_remote_admission() {
    for preference in [IcePreference::Any, IcePreference::Tcp, IcePreference::Tls] {
        for role in [PcRole::Publisher, PcRole::Subscriber] {
            let now = Instant::now();
            let mut engine = engine(now);
            let tid = TransportId::next();
            let udp = "192.0.2.10:9000".parse().unwrap();
            let tcp = "192.0.2.10:9001".parse().unwrap();
            engine.create_transport(
                TransportSpec {
                    ice_preference: preference,
                    one_shot: false,
                    id: tid,
                    participant: ParticipantSid::from("PA_wire_fallback"),
                    role,
                    ice_lite: true,
                    server_data_channels: role == PcRole::Subscriber,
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
                vec![
                    LocalCandidate {
                        proto: Proto::Udp,
                        addr: udp,
                        base: udp,
                    },
                    LocalCandidate {
                        proto: Proto::Tcp,
                        addr: tcp,
                        base: tcp,
                    },
                ],
                now,
            );
            let mut peer = client(now);
            peer.add_local_candidate(
                Candidate::host("192.0.2.11:10000".parse().unwrap(), "udp").unwrap(),
            );
            let mut events = Vec::new();
            if role == PcRole::Publisher {
                events = offer(&mut engine, &mut peer, tid, now, |api| {
                    api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
                });
            } else {
                engine.drain_events(&mut events);
                let (id, sdp) = events
                    .iter()
                    .find_map(|event| match event {
                        MediaEvent::LocalDescription {
                            kind: SdpType::Offer,
                            id,
                            sdp,
                            ..
                        } => Some((*id, sdp.clone())),
                        _ => None,
                    })
                    .expect("actual initial subscriber offer");
                let answer = peer
                    .sdp_api()
                    .accept_offer(str0m::change::SdpOffer::from_sdp_string(&sdp).unwrap())
                    .unwrap();
                engine.on_remote_description(tid, SdpType::Answer, answer.to_sdp_string(), id, now);
            }
            let sdp = events
                .iter()
                .find_map(|event| match event {
                    MediaEvent::LocalDescription { sdp, .. } => Some(sdp),
                    _ => None,
                })
                .unwrap();
            let candidates = sdp
                .lines()
                .filter(|line| line.starts_with("a=candidate:"))
                .collect::<Vec<_>>();
            assert!(
                !candidates.is_empty(),
                "validate actual SDP, not an empty-filter helper"
            );
            let wire = events
                .iter()
                .filter_map(|event| match event {
                    MediaEvent::LocalCandidate {
                        candidate, last, ..
                    } => Some((&candidate.candidate, *last)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert!(!wire.is_empty());
            assert!(wire.last().unwrap().1);
            if preference == IcePreference::Tcp {
                assert!(candidates.iter().all(|line| {
                    line.split_whitespace()
                        .nth(2)
                        .unwrap()
                        .eq_ignore_ascii_case("tcp")
                }));
                assert!(wire.iter().all(|(line, _)| {
                    line.split_whitespace()
                        .nth(2)
                        .unwrap()
                        .eq_ignore_ascii_case("tcp")
                }));
            } else {
                assert!(candidates.iter().any(|line| {
                    line.split_whitespace()
                        .nth(2)
                        .unwrap()
                        .eq_ignore_ascii_case("udp")
                }));
                assert!(wire.iter().any(|(line, _)| {
                    line.split_whitespace()
                        .nth(2)
                        .unwrap()
                        .eq_ignore_ascii_case("udp")
                }));
            }
            engine.handle_command(MediaCommand::CloseTransport(tid), now);
            assert!(engine.transports.is_empty());
        }
        let now = Instant::now();
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.handle_command(
            MediaCommand::SetIcePreference {
                transport: tid,
                preference,
            },
            now,
        );
        for raw in [
            "candidate:udp 1 udp 123 192.0.2.11 5000 typ host",
            "candidate:tcp 1 tcp 122 192.0.2.11 5001 typ host tcptype active",
        ] {
            engine.on_remote_candidate(
                tid,
                CandidateInit {
                    candidate: raw.into(),
                    sdp_mid: None,
                    sdp_mline_index: None,
                    username_fragment: None,
                },
            );
        }
        let queued = &engine.transports[&tid].queued_remote_candidates;
        assert_eq!(
            queued.len(),
            if preference == IcePreference::Tcp {
                1
            } else {
                2
            }
        );
        if preference == IcePreference::Tcp {
            assert_eq!(queued[0].proto(), str0m::net::Protocol::Tcp);
        }
        engine.handle_command(MediaCommand::CloseTransport(tid), now);
        assert!(engine.transports.is_empty());
    }
}

#[test]
fn post_ice_timeout_bounds_handshake_and_waits_for_both_data_channels() {
    for (ice_secs, timeout) in [(1, 10), (5, 15), (9, 20)] {
        let now = Instant::now();
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        let t = engine.transports.get_mut(&tid).unwrap();
        t.ice_started_at = Some(now - Duration::from_secs(ice_secs));
        t.fully_established_connected = ice_secs != 1;
        t.opened_data_kinds = [true, false];
        engine.observe_ice_path(tid, true, now);
        let deadline = now + Duration::from_secs(timeout);
        engine.observe_ice_path(tid, true, now + Duration::from_secs(1));
        assert_eq!(engine.transports[&tid].post_ice_deadline, Some(deadline));
        engine.handle_timeout(deadline - Duration::from_millis(1));
        assert!(!engine.transports[&tid].failed);
        engine.handle_timeout(deadline);
        assert!(engine.transports[&tid].failed);
        assert_eq!(engine.transports[&tid].post_ice_deadline, None);
    }
}

#[test]
fn post_ice_timeout_skips_established_and_reset_transports() {
    for mode in 0..4 {
        let now = Instant::now();
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        engine.observe_ice_path(tid, true, now);
        let t = engine.transports.get_mut(&tid).unwrap();
        t.fully_established_connected = true;
        match mode {
            0 => t.spec.one_shot = true,
            1 => t.first_remote_offer_has_data = Some(false),
            2 => t.opened_data_kinds = [true, true],
            _ => {
                t.reset_established_on_ice_restart = true;
                assert!(t.consume_short_connection_reset());
            }
        }
        engine.handle_timeout(now + Duration::from_secs(21));
        assert!(!engine.transports[&tid].failed);
    }
}

#[test]
fn candidate_zone_ids_and_numeric_tokens_match_pion() {
    let empty = "candidate: 1 udp 500 192.0.2.1 80 typ host";
    assert_eq!(
        Candidate::from_sdp_string(empty).unwrap().to_sdp_string(),
        empty
    );
    for zone in ["%eth0", "%eth0%eth1"] {
        let row = format!("candidate:750 1 udp 500 2001:db8::42{zone} 53987 typ host");
        let expected = "[2001:db8::42]:53987".parse().unwrap();
        assert_eq!(Candidate::from_sdp_string(&row).unwrap().addr(), expected);
        let text = format!(
            "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\n\
             m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=sendonly\r\n\
             a=rtpmap:111 opus/48000/2\r\na={row}\r\n"
        );
        let offer = str0m::change::SdpOffer::from_sdp_string(&text).unwrap();
        assert_eq!(offer.ice_candidates().next().unwrap().addr(), expected);
    }
    for row in [
        "invalid_1 1 udp 123 192.0.2.1 80 typ host",
        "123456789012345678901234567890123 1 udp 123 192.0.2.1 80 typ host",
        "1 000001 udp 123 192.0.2.1 80 typ host",
        "1 1 udp +123 192.0.2.1 80 typ host",
        "1 1 udp 00000000001 192.0.2.1 80 typ host",
        "1 1 udp 123 192.0.2.1 000080 typ host",
        "1 1 udp 123 192.0.2.1 80 typ srflx raddr 192.0.2.2 rport 000081",
    ] {
        assert!(
            Candidate::from_sdp_string(&format!("candidate:{row}")).is_err(),
            "{row}"
        );
    }
}

#[test]
fn candidate_extensions_and_malformed_rows_follow_pion_admission() {
    let now = Instant::now();
    let mut sender = client(now);
    let mut api = sender.sdp_api();
    api.add_channel("_reliable".into());
    let (offer, _) = api.apply().unwrap();
    let base = offer.to_sdp_string();
    let bad = "a=candidate:1 1 udp not-a-priority 192.0.2.1 5000 typ host\r\n";
    let valid = "a=candidate:2 1 udp 123 192.0.2.2 5001 typ host network-cost 4 generation 0 x-extra value network-id 1\r\n";
    let unknown = "a=candidate:3 1 udp 123 192.0.2.3 5002 typ future\r\n";
    let filtered =
        crate::ice_fallback::filter_sdp_candidates(&format!("{bad}{valid}"), IcePreference::Tcp);
    assert_eq!(filtered, bad);
    for (rows, count, accepted) in [
        (format!("{bad}{valid}"), 1, true),
        (format!("{valid}{bad}"), 1, true),
        (bad.to_owned(), 0, false),
        (unknown.to_owned(), 0, true),
        (String::new(), 0, true),
    ] {
        let sdp = str0m::change::SdpOffer::from_sdp_string(&format!("{base}{rows}")).unwrap();
        assert_eq!(sdp.ice_candidates().count(), count, "{rows}");
        let mut receiver = client(now);
        assert_eq!(
            receiver.sdp_api().accept_offer(sdp).is_ok(),
            accepted,
            "{rows}"
        );
    }
}

#[test]
fn bundled_ice_candidates_come_only_from_the_selected_media_in_wire_order() {
    let header = "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n";
    let candidate = |port| format!("a=candidate:1 1 udp 123 192.0.2.1 {port} typ host\r\n");
    let first =
        "m=audio 0 UDP/TLS/RTP/SAVPF 111\r\na=mid:0\r\na=inactive\r\na=rtpmap:111 opus/48000/2\r\n";
    let second =
        "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:1\r\na=sendonly\r\na=rtpmap:96 VP8/90000\r\n";
    for (group, ports) in [
        ("a=group:BUNDLE 1\r\n", vec![5002, 5003]),
        ("a=group:BUNDLE 1 0\r\n", vec![5002, 5003]),
        ("", vec![5001]),
        ("a=group:BUNDLE 2\r\n", vec![]),
    ] {
        let sdp = format!(
            "{header}{group}a=ice-ufrag:session\r\na=ice-pwd:sessionpasswordsession\r\n{}{first}{}{second}{}{}",
            candidate(5000),
            candidate(5001),
            candidate(5002),
            candidate(5003)
        );
        let offer = str0m::change::SdpOffer::from_sdp_string(&sdp).unwrap();
        let actual: Vec<_> = offer.ice_candidates().map(|c| c.addr().port()).collect();
        assert_eq!(actual, ports, "{group}");
    }
}

#[test]
fn bundle_tag_drives_native_and_room_ice_restart_detection() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let mut api = peer.sdp_api();
    let first = api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    let tag = api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, _) = api.apply().unwrap();
    let text = offer.to_sdp_string();
    let submit = |engine: &mut MediaEngine, other: &str, selected: &str| {
        let mut section = 0;
        let mut sdp = String::new();
        for line in text.lines() {
            if line.starts_with("m=") {
                section += 1;
            }
            if line.starts_with("a=group:") {
                sdp.push_str(&format!("a=group:BUNDLE {tag} {first}"));
            } else if line.starts_with("a=ice-ufrag:") {
                sdp.push_str("a=ice-ufrag:");
                sdp.push_str(if section == 1 { other } else { selected });
            } else {
                sdp.push_str(line);
            }
            sdp.push_str("\r\n");
        }
        engine.on_remote_description(tid, SdpType::Offer, sdp, 1, now);
        let t = engine.transports.get_mut(&tid).unwrap();
        assert_eq!(t.remote_offer_ice.as_ref().unwrap().0, selected);
        t.rtc.direct_api().local_ice_credentials()
    };
    let initial = submit(&mut engine, "other1", "tagged1");
    engine.transports.get_mut(&tid).unwrap().trickled_candidates = 7;
    assert_eq!(submit(&mut engine, "other2", "tagged1"), initial);
    assert_eq!(engine.transports[&tid].trickled_candidates, 7);
    assert_ne!(submit(&mut engine, "other2", "tagged2"), initial);
    assert_eq!(engine.transports[&tid].trickled_candidates, 0);
}

#[test]
fn trickled_ice_candidates_share_a_per_transport_budget_before_filtering() {
    let now = Instant::now();
    let mut engine = engine(now);
    for filtered in [false, true] {
        let tid = transport(&mut engine, PcRole::Publisher, now);
        for i in 0..257 {
            let t = engine.transports.get_mut(&tid).unwrap();
            t.spec.ice_preference = if filtered && i < 250 {
                IcePreference::Tcp
            } else {
                IcePreference::Any
            };
            engine.on_remote_candidate(
                tid,
                CandidateInit {
                    candidate: format!("candidate:{i} 1 udp 1 192.0.2.1 {} typ host", 10000 + i),
                    sdp_mid: None,
                    sdp_mline_index: None,
                    username_fragment: None,
                },
            );
        }
        let t = &engine.transports[&tid];
        assert_eq!(
            t.queued_remote_candidates.len(),
            if filtered { 6 } else { 256 }
        );
        assert!(!t.failed && !t.negotiation_failed);
    }
}

#[test]
fn trickle_uses_inline_ufrag_across_current_sdp_sections_only() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let mut peer = client(now);
    let mut api = peer.sdp_api();
    api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    api.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (offer, _) = api.apply().unwrap();
    let mut n = 0;
    let mut text = String::new();
    for line in offer.to_sdp_string().split_inclusive('\n') {
        if line.starts_with("a=ice-ufrag:") {
            n += 1;
            text.push_str(&format!("a=ice-ufrag:media{n}\r\n"));
        } else {
            text.push_str(line);
        }
    }
    assert_eq!(n, 2);
    let send = |engine: &mut MediaEngine, port: u16, suffix: &str| {
        engine.on_remote_candidate(
            tid,
            CandidateInit {
                candidate: format!("candidate:1 1 udp 100 192.0.2.10 {port} typ host{suffix}"),
                sdp_mid: None,
                sdp_mline_index: None,
                username_fragment: Some("stale".into()),
            },
        );
    };
    send(&mut engine, 5000, "");
    send(&mut engine, 5001, " ufrag media2");
    engine.on_remote_description(tid, SdpType::Offer, text.clone(), 1, now);
    send(&mut engine, 5002, " ufrag stale");
    send(&mut engine, 5003, " ufrag media1");
    let ports = |engine: &MediaEngine| {
        let mut ports: Vec<_> = engine.transports[&tid]
            .rtc
            .remote_candidates()
            .map(|c| c.addr().port())
            .collect();
        ports.sort_unstable();
        ports
    };
    assert_eq!(ports(&engine), [5000, 5001, 5003]);
    engine.on_remote_description(tid, SdpType::Offer, text.replace("media", "fresh"), 2, now);
    send(&mut engine, 5004, " ufrag media2");
    send(&mut engine, 5005, " ufrag fresh2");
    assert_eq!(ports(&engine), [5005]);
}

#[test]
fn malformed_trickle_fails_when_remote_description_is_available() {
    for early in [false, true] {
        let now = Instant::now();
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        let send = |engine: &mut MediaEngine, raw: &str| {
            engine.on_remote_candidate(
                tid,
                CandidateInit {
                    candidate: raw.into(),
                    sdp_mid: None,
                    sdp_mline_index: None,
                    username_fragment: None,
                },
            );
        };
        let bad = "candidate:1 1 udp x 192.0.2.10 5000 typ host";
        if early {
            send(&mut engine, bad);
            assert!(!engine.transports[&tid].negotiation_failed);
        }
        let mut peer = client(now);
        let mut api = peer.sdp_api();
        api.add_channel("_reliable".into());
        let (offer, _) = api.apply().unwrap();
        engine.on_remote_description(tid, SdpType::Offer, offer.to_sdp_string(), 1, now);
        if !early {
            for ignored in [
                "candidate:1 1 udp 1 192.0.2.10 5000 typ future",
                "candidate:1 1 future 1 192.0.2.10 5000 typ host",
                "candidate:1 1 udp 1 client.local 5000 typ host",
                "candidate:",
                "",
            ] {
                send(&mut engine, ignored);
            }
            assert!(!engine.transports[&tid].negotiation_failed);
            send(&mut engine, bad);
        }
        assert!(engine.transports[&tid].negotiation_failed);
        assert!(engine.events.iter().any(|e| matches!(e, MediaEvent::NegotiationFailed { .. })));
        if early {
            assert!(!engine.events.iter().any(|e| matches!(e, MediaEvent::LocalDescription { .. })));
        }
    }
}

#[test]
fn actual_remote_sdp_starts_one_shot_tcp_checking_timer_and_close_releases_it() {
    for (rtt, delay) in [
        (0, Some(5000)),
        (624, Some(5000)),
        (625, Some(5000)),
        (999, Some(7992)),
        (1000, None),
    ] {
        let now = Instant::now();
        let mut engine = engine(now);
        let tid = transport(&mut engine, PcRole::Publisher, now);
        let participant = engine.transports[&tid].spec.participant.clone();
        engine.handle_command(
            MediaCommand::SetIcePreference {
                transport: tid,
                preference: IcePreference::Tcp,
            },
            now,
        );
        engine.handle_command(
            MediaCommand::SetSignalingRtt {
                participant,
                rtt_ms: rtt,
            },
            now,
        );
        engine.update_tcp_ice_timers(now);
        assert_eq!(
            engine.transports[&tid].tcp_ice_deadline, None,
            "no timer before real remote ICE credentials"
        );
        let mut peer = client(now);
        peer.add_local_candidate(
            Candidate::host("192.0.2.11:10000".parse().unwrap(), "tcp").unwrap(),
        );
        offer(&mut engine, &mut peer, tid, now, |api| {
            api.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        });
        engine.update_tcp_ice_timers(now);
        assert_eq!(
            engine.transports[&tid].rtc.ice_connection_state(),
            str0m::IceConnectionState::Checking
        );
        assert_eq!(
            engine.transports[&tid].tcp_ice_deadline,
            delay.map(|ms| now + Duration::from_millis(ms))
        );
        engine.update_tcp_ice_timers(now + Duration::from_secs(1));
        assert_eq!(
            engine.transports[&tid].tcp_ice_deadline,
            delay.map(|ms| now + Duration::from_millis(ms)),
            "subsequent cycles cannot slide the fixed first-checking deadline"
        );
        engine.handle_command(MediaCommand::CloseTransport(tid), now);
        assert!(engine.transports.is_empty());
    }
}

#[test]
fn resolved_trickle_is_charged_once_and_expires_on_ice_restart() {
    let now = Instant::now();
    let mut engine = engine(now);
    let tid = transport(&mut engine, PcRole::Publisher, now);
    let resolved = || CandidateInit {
        candidate: "candidate:1 1 udp 1 192.0.2.1 10000 typ host".into(),
        sdp_mid: None,
        sdp_mline_index: None,
        username_fragment: None,
    };
    let admit = |engine: &mut MediaEngine| {
        Some((
            tid,
            engine
                .admit_trickle(tid, "candidate:1 1 udp 1 browser.local 10000 typ host")
                .unwrap(),
        ))
    };
    let first = admit(&mut engine);
    engine.apply_resolved_candidate(tid, resolved(), first, now);
    assert_eq!(engine.transports[&tid].trickled_candidates, 1);
    assert_eq!(engine.transports[&tid].queued_remote_candidates.len(), 1);
    let late = admit(&mut engine);
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .reset_candidate_budget();
    engine.apply_resolved_candidate(tid, resolved(), late, now);
    assert_eq!(engine.transports[&tid].trickled_candidates, 0);
    assert_eq!(engine.transports[&tid].queued_remote_candidates.len(), 1);
}
