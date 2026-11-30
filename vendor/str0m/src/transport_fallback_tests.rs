use super::*;
use crate::streams::RtpWrite;

#[test]
fn actual_authenticated_rr_loss_survives_missing_lsr_and_rtt_no_change_but_not_auth_unknown_or_rtx()
{
    let start = Instant::now();
    let crypto = crate::crypto::test_default_provider();
    let profile = SrtpProfile::AES128_CM_SHA1_80;
    let material = vec![0x41; profile.keying_material_len()];
    let key = KeyingMaterial::new(&material);
    let mut peer = SrtpContext::new(crypto, profile, &key, true);
    let mut session = Session::new(&crate::RtcConfig::default());
    session.receiver_report_rtt_enabled = true;
    session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
    let params = session.codec_config.params().to_vec();
    let pt = params
        .iter()
        .find(|p| p.spec().codec == crate::format::Codec::Vp8)
        .unwrap()
        .pt();
    let codec = session.codec_config.clone();
    let media = Media::from_direct_api(
        "v".into(),
        0,
        crate::media::MediaKind::Video,
        ExtensionMap::empty(),
    );
    let stream =
        session
            .streams
            .declare_stream_tx(101.into(), Some(201.into()), MidRid("v".into(), None));
    stream.write_rtp(RtpWrite::new(pt, 100.into(), 3000, start, vec![0x10, 0, 1]));
    stream.handle_timeout(start, || (&media, &codec));
    let mut wire = Vec::new();
    let packet = stream
        .poll_packet(start, &ExtensionMap::empty(), None, &params, &mut wire)
        .expect("real primary RTP write/poll");
    let mut primary = SrtpContext::new(crypto, profile, &key, false);
    assert!(primary.protect_rtp(&wire, &packet.header, 100).len() > wire.len());
    let source = stream.receiver_report_source_id();
    let send = |session: &mut Session,
                peer: &mut SrtpContext,
                ssrc: u32,
                loss: u8,
                bad_auth: bool,
                at: Instant| {
        let mut bytes = vec![0u8; 32];
        bytes[..4].copy_from_slice(&[0x81, 201, 0, 7]);
        bytes[4..8].copy_from_slice(&999u32.to_be_bytes());
        bytes[8..12].copy_from_slice(&ssrc.to_be_bytes());
        bytes[12] = loss;
        bytes[16..20].copy_from_slice(&100u32.to_be_bytes());
        // No LSR/DLSR: this is valid loss feedback, never a fabricated RTT.
        let mut encrypted = peer.protect_rtcp(&bytes);
        if bad_auth {
            *encrypted.last_mut().unwrap() ^= 1;
        }
        session.handle_rtcp_receive(at, &encrypted);
    };
    for (ssrc, loss, bad) in [(101, 250, true), (999, 250, false), (201, 250, false)] {
        send(&mut session, &mut peer, ssrc, loss, bad, start);
        assert!(session.receiver_report_loss.is_empty());
        assert!(session.receiver_report_rtt.is_empty());
    }
    for (offset, loss) in [(1, 70), (2, 90), (3, 0)] {
        let at = start + Duration::from_millis(offset);
        send(&mut session, &mut peer, 101, loss, false, at);
        let sample = session
            .receiver_report_loss
            .pop_front()
            .expect("actual authenticated primary RR");
        assert_eq!(sample.source_id, source);
        assert_eq!(sample.ssrc, 101);
        assert_eq!(sample.fraction_lost, loss);
        assert_eq!(sample.received_at, at);
        assert!(
            session.receiver_report_rtt.is_empty(),
            "no-LSR/unchanged RTT cannot erase independently emitted loss"
        );
        assert!(session.receiver_report_loss.is_empty());
    }
    // Actual encrypted RR message with two blocks for the SAME live primary.
    // Source DownTrack filters then MediaLossProxy takes their maximum before
    // its first/strict-one-second callback; do not emit the first low block.
    let mut report = vec![0u8; 56];
    report[..4].copy_from_slice(&[0x82, 201, 0, 13]);
    report[4..8].copy_from_slice(&999u32.to_be_bytes());
    for (offset, loss) in [(8, 5), (32, 90)] {
        report[offset..offset + 4].copy_from_slice(&101u32.to_be_bytes());
        report[offset + 4] = loss;
        report[offset + 8..offset + 12].copy_from_slice(&100u32.to_be_bytes());
    }
    session.handle_rtcp_receive(
        start + Duration::from_millis(4),
        &peer.protect_rtcp(&report),
    );
    assert_eq!(
        session
            .receiver_report_loss
            .pop_front()
            .unwrap()
            .fraction_lost,
        90
    );
    assert!(
        session.receiver_report_loss.is_empty(),
        "one genuine RR/primary produces exactly one max callback observation"
    );
    let changed = session
        .streams
        .stream_tx(&101.into())
        .unwrap()
        .reset_receiver_report_source();
    assert_ne!(changed, source);
    send(
        &mut session,
        &mut peer,
        101,
        99,
        false,
        start + Duration::from_secs(1),
    );
    assert_eq!(
        session.receiver_report_loss.pop_front().unwrap().source_id,
        changed
    );
}

#[test]
fn patch58_media_packet_arrival_counter_vs_public_raw_packet_surface() {
    let now = Instant::now();
    let crypto = crate::crypto::test_default_provider();
    let profile = SrtpProfile::AES128_CM_SHA1_80;
    let material = vec![0x5a; profile.keying_material_len()];
    let key = KeyingMaterial::new(&material);
    let mut tx = SrtpContext::new(crypto, profile, &key, true);
    let mut session = Session::new(
        &RtcConfig::default()
            .set_rtp_mode(true)
            .enable_raw_packets(true),
    );
    session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
    session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
    let params = session
        .codec_config
        .params()
        .iter()
        .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
        .copied()
        .unwrap();
    let mid = Mid::from("v");
    let mut exts = ExtensionMap::empty();
    exts.set(3, Extension::TransportSequenceNumber);
    session.exts = exts.clone();
    session
        .streams
        .expect_stream_rx(101.into(), Some(201.into()), MidRid(mid, None), false);
    let mut media =
        Media::from_direct_api(mid, 0, crate::media::MediaKind::Video, exts.clone());
    media.set_remote_pts(vec![params.pt()]);
    session.add_media(media);

    let counter = |session: &mut Session| -> u64 {
        session
            .streams
            .stream_rx(&101.into())
            .unwrap()
            .media_packets_received()
    };
    let drain_raw = |session: &mut Session| -> Vec<(u32, u16, usize, bool)> {
        let mut out = Vec::new();
        while let Some(pkt) = session.raw_packets.as_mut().unwrap().pop_front() {
            let RawPacket::RtpRx(header, data) = &*pkt else {
                panic!("unexpected non-RTP raw packet on the receive side");
            };
            out.push((
                *header.ssrc,
                header.sequence_number,
                data.len(),
                header.has_padding,
            ));
        }
        out
    };
    let mut feed = |session: &mut Session,
                    first: u8,
                    ssrc: u32,
                    pt: u8,
                    seq: u16,
                    transport_seq: u16,
                    tail: &[u8]| {
        let mut bytes = vec![0u8; 12];
        bytes[0] = first;
        bytes[1] = pt;
        bytes[2..4].copy_from_slice(&seq.to_be_bytes());
        bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
        bytes[8..12].copy_from_slice(&ssrc.to_be_bytes());
        bytes.extend_from_slice(&[
            0xbe,
            0xde,
            0,
            1,
            0x31,
            (transport_seq >> 8) as u8,
            transport_seq as u8,
            0,
        ]);
        bytes.extend_from_slice(tail);
        let header = RtpHeader::parse(&bytes, &exts).unwrap();
        let protected = tx.protect_rtp(&bytes, &header, u64::from(seq));
        session.handle_rtp_receive(now, &protected);
    };

    let mut mismatches: Vec<String> = Vec::new();
    let mut observed: u32 = 0;
    macro_rules! arm {
        ($label:expr, $first:expr, $ssrc:expr, $pt:expr, $seq:expr, $tseq:expr, $tail:expr,
         $want_count:expr, $want_raw:expr) => {{
            observed += 1;
            let before = counter(&mut session);
            feed(&mut session, $first, $ssrc, $pt, $seq, $tseq, $tail);
            let want = ($want_count, $want_raw);
            let got = (counter(&mut session) - before, drain_raw(&mut session));
            if got != want {
                mismatches.push(format!(
                    "{}: expected count/raw {:?}, got {:?}",
                    $label, want, got
                ));
            }
        }};
    }
    macro_rules! arm_count_only {
        ($label:expr, $first:expr, $ssrc:expr, $pt:expr, $seq:expr, $tseq:expr, $tail:expr,
         $want_count:expr) => {{
            observed += 1;
            let before = counter(&mut session);
            feed(&mut session, $first, $ssrc, $pt, $seq, $tseq, $tail);
            let got_count = counter(&mut session) - before;
            let got_raw = drain_raw(&mut session);
            if got_count != $want_count {
                mismatches.push(format!(
                    "{}: expected count {:?}, got {:?} with raw {:?}",
                    $label, $want_count, got_count, got_raw
                ));
            }
        }};
    }

    // A payload-carrying primary: the counter boundary and the raw surface must both see it.
    arm!(
        "primary_with_payload",
        0x90,
        101,
        *params.pt(),
        100,
        500,
        &[0x10, 0, 1],
        1,
        vec![(101, 100, 3, false)]
    );
    // A wire duplicate of an already-received sequence is deduplicated ahead of the media
    // boundary yet still reaches RawPacket::RtpRx.
    arm!(
        "wire_duplicate_of_received_seq",
        0x90,
        101,
        *params.pt(),
        100,
        501,
        &[0x10, 0, 1],
        0,
        vec![(101, 100, 3, false)]
    );
    // Blank padding: the padding strip narrows the delivered payload before the wire length is
    // captured, so this arm separates an unconditional counter from the emptiness predicate but
    // cannot separate the emptiness predicate from a wire-length one (see the frame-mode arms).
    arm!(
        "blank_padding",
        0xb0,
        101,
        *params.pt(),
        101,
        502,
        &[0, 0, 0, 4],
        0,
        vec![(101, 101, 0, true)]
    );
    // A zero pad count is rejected before both boundaries: neither counted nor published.
    arm!(
        "zero_pad_count_rejected",
        0xb0,
        101,
        *params.pt(),
        102,
        503,
        &[0x10, 0, 1, 0],
        0,
        vec![]
    );
    // The malformed drop must not poison the replay register; 103 still counts.
    arm!(
        "malformed_drop_then_next_seq",
        0x90,
        101,
        *params.pt(),
        103,
        504,
        &[0x20, 0, 7],
        1,
        vec![(101, 103, 3, false)]
    );
    // A padded packet that still carries media counts: the predicate is payload emptiness, not
    // the padding flag. This is the arm that a `!header.has_padding` substitute cannot survive.
    arm!(
        "padded_packet_with_media",
        0xb0,
        101,
        *params.pt(),
        104,
        505,
        &[0x10, 0, 1, 0, 0, 3],
        1,
        vec![(101, 104, 3, true)]
    );
    // A repair of a missing sequence counts once as media; the raw event keeps the repair SSRC,
    // the outer sequence number and the 2-byte original-sequence prefix.
    arm!(
        "repair_of_missing_seq",
        0x90,
        201,
        *params.resend().unwrap(),
        8,
        506,
        &[0, 106, 0x30, 0, 9],
        1,
        vec![(201, 8, 5, false)]
    );
    // A second repair of the same media sequence is deduplicated but still published raw.
    arm!(
        "second_repair_same_media_seq",
        0x90,
        201,
        *params.resend().unwrap(),
        9,
        507,
        &[0, 106, 0x30, 0, 9],
        0,
        vec![(201, 9, 5, false)]
    );
    // OSN-only repair carries no media, yet its raw payload is a non-empty 2-byte prefix.
    arm!(
        "osn_only_repair",
        0x90,
        201,
        *params.resend().unwrap(),
        10,
        508,
        &[0, 107],
        0,
        vec![(201, 10, 2, false)]
    );
    // SSRC-0 probing traffic is never media; the raw observation is recorded in the message.
    arm_count_only!(
        "ssrc_zero_probe",
        0x90,
        0,
        *params.pt(),
        500,
        509,
        &[0x40, 0, 1],
        0
    );

    let total = counter(&mut session);
    if total != 4 {
        mismatches.push(format!(
            "aggregate_media_arrivals: expected 4 (primary 100, primary 103, padded 104, repair \
             of 106), got {}",
            total
        ));
    }
    observed += 1;

    // Frame mode is the only receive path where the counted length and the delivered payload
    // can differ: `un_red` narrows the payload to the primary block while `rx_bytes` keeps the
    // whole RED wire length. In RTP mode both are the same `data.len()`, which is why no
    // RTP-mode arm can falsify a wire-length substitute.
    let mut frame = Session::new(
        &RtcConfig::default()
            .enable_opus(true, true)
            .enable_raw_packets(true),
    );
    frame.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
    let opus = frame
        .codec_config
        .params()
        .iter()
        .find(|p| p.spec().codec == crate::format::Codec::Opus && p.red().is_some())
        .copied()
        .unwrap();
    let red_pt = *opus.red().unwrap();
    let amid = Mid::from("a");
    frame.exts = exts.clone();
    frame
        .streams
        .expect_stream_rx(301.into(), None, MidRid(amid, None), false);
    let mut amedia =
        Media::from_direct_api(amid, 0, crate::media::MediaKind::Audio, exts.clone());
    amedia.set_remote_pts(vec![opus.pt()]);
    frame.add_media(amedia);
    let frame_counter = |frame: &mut Session| -> u64 {
        frame
            .streams
            .stream_rx(&301.into())
            .unwrap()
            .media_packets_received()
    };
    // A RED packet whose primary block is empty carries wire bytes but no media of its own.
    let empty_primary = crate::packet::RedEncoder::encode(
        *opus.pt(),
        &[],
        &[crate::packet::RedundantBlock {
            pt: *opus.pt(),
            timestamp_offset: 960,
            payload: vec![7, 7, 7],
        }],
    );
    observed += 1;
    let before = frame_counter(&mut frame);
    feed(&mut frame, 0x90, 301, red_pt, 1000, 600, &empty_primary);
    let raw_empty = drain_raw(&mut frame);
    let got = frame_counter(&mut frame) - before;
    if got != 0 || raw_empty.len() != 1 || raw_empty[0].2 != empty_primary.len() {
        mismatches.push(format!(
            "red_empty_primary_frame_mode: expected count 0 with one raw event of wire len {}, \
             got count {} raw {:?}",
            empty_primary.len(),
            got,
            raw_empty
        ));
    }
    // The same shape with a non-empty primary counts once.
    let with_primary = crate::packet::RedEncoder::encode(
        *opus.pt(),
        &[8, 8],
        &[crate::packet::RedundantBlock {
            pt: *opus.pt(),
            timestamp_offset: 960,
            payload: vec![7, 7, 7],
        }],
    );
    observed += 1;
    let before = frame_counter(&mut frame);
    feed(&mut frame, 0x90, 301, red_pt, 1001, 601, &with_primary);
    let got = frame_counter(&mut frame) - before;
    if got != 1 {
        mismatches.push(format!(
            "red_primary_with_payload_frame_mode: expected count 1, got {}",
            got
        ));
    }

    assert!(
        mismatches.is_empty(),
        "patch 58 arms diverged on {} of {} observations:\n{}",
        mismatches.len(),
        observed,
        mismatches.join("\n")
    );
}
