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

/// One publisher receive stream (media SSRC 101, repair SSRC 201) fed through the authenticated
/// RTP path, with the FlexFEC negotiation seam openable per leg.
struct RepairLeg {
    now: Instant,
    exts: ExtensionMap,
    media_pt: u8,
    rtx_pt: u8,
    tx: SrtpContext,
    transport: u16,
    repair_seq: u16,
    session: Session,
}

impl RepairLeg {
    fn new(protected: bool) -> Self {
        Self::with_publisher(protected, false)
    }

    fn with_publisher(protected: bool, publisher: bool) -> Self {
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x5a; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut exts = ExtensionMap::empty();
        exts.set(3, Extension::TransportSequenceNumber);
        let mut session = Session::new(&RtcConfig::default().set_rtp_mode(true));
        session.streams.publisher_nack = publisher;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied()
            .unwrap();
        let mid = Mid::from("v");
        session.exts = exts.clone();
        session
            .streams
            .expect_stream_rx(101.into(), Some(201.into()), MidRid(mid, None), false);
        let mut media =
            Media::from_direct_api(mid, 0, crate::media::MediaKind::Video, exts.clone());
        media.set_remote_pts(vec![params.pt()]);
        session.add_media(media);
        if protected {
            // The seam the engine drives once negotiation resolves flexfec-03 (`Rtc::set_fec_pair`).
            session.fec.declare(crate::fec_repair::FecPair {
                repair: 901.into(),
                media: 101.into(),
                payload_type: Pt::from(119u8),
            });
        }
        RepairLeg {
            now: Instant::now(),
            exts,
            media_pt: *params.pt(),
            rtx_pt: *params.resend().unwrap(),
            tx: SrtpContext::new(crypto, profile, &key, true),
            transport: 500,
            repair_seq: 8,
            session,
        }
    }

    /// An authenticated arrival. The RTP timestamp stays constant so the sequence space, not the
    /// clock, decides admission.
    fn bytes_for(&mut self, ssrc: u32, pt: u8, seq: u16, tail: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0u8; 12];
        bytes[0] = 0x90;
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
            (self.transport >> 8) as u8,
            self.transport as u8,
            0,
        ]);
        self.transport += 1;
        bytes.extend_from_slice(tail);
        bytes
    }

    fn feed(&mut self, ssrc: u32, pt: u8, seq: u16, tail: &[u8]) {
        let bytes = self.bytes_for(ssrc, pt, seq, tail);
        let header = RtpHeader::parse(&bytes, &self.exts).unwrap();
        let wire = self.tx.protect_rtp(&bytes, &header, u64::from(seq));
        self.session.handle_rtp_receive(self.now, &wire);
    }

    /// A media packet the FlexFEC decoder rebuilt from a repair: the cleartext wire is committed
    /// through the same seam the engine drains into (`Rtc::inject_fec_recovered`).
    fn inject_recovered(&mut self, seq: u16) -> bool {
        let wire = self.bytes_for(101, self.media_pt, seq, &[0x10, 0, 1]);
        self.session.inject_fec_recovered(self.now, &wire)
    }

    fn media(&mut self, seq: u16) {
        self.feed(101, self.media_pt, seq, &[0x10, 0, 1]);
    }

    /// An RTX retransmission of `original_seq`, i.e. the media packet itself on the repair stream.
    fn repair(&mut self, original_seq: u16) {
        let seq = self.repair_seq;
        self.repair_seq += 1;
        self.feed(201, self.rtx_pt, seq, &[0, original_seq as u8, 0x30, 0, 9]);
    }

    fn reception_report(&mut self) -> crate::rtp_::ReceptionReport {
        let mut feedback = VecDeque::new();
        self.session
            .streams
            .stream_rx(&101.into())
            .unwrap()
            .create_rr_and_update(self.now, 999.into(), &mut feedback);
        feedback
            .iter()
            .find_map(|f| match f {
                Rtcp::ReceiverReport(rr) if !rr.reports.is_empty() => Some(rr.reports[0]),
                _ => None,
            })
            .expect("a reception report for the media stream")
    }

    fn received(&mut self) -> u64 {
        self.session
            .streams
            .stream_rx(&101.into())
            .unwrap()
            .media_packets_received()
    }

    /// The ingress loss the WebRTC stats surface reports, which is what the media engine scores
    /// track quality from.
    fn ingress_loss(&mut self) -> Option<f32> {
        let mut snapshot = StatsSnapshot::new(self.now);
        self.session.visit_stats(self.now, &mut snapshot);
        snapshot
            .ingress
            .values()
            .next()
            .expect("ingress stats for the declared media stream")
            .loss
    }
}

#[test]
fn rtx_handoff_allows_overlap_only_in_the_same_publication() {
    let mut leg = RepairLeg::with_publisher(false, true);
    let mid = Mid::from("v");
    leg.media(100);
    leg.media(102);
    leg.session.streams.expect_stream_rx(101.into(), Some(202.into()), MidRid(mid, None), false);
    // Both RTX sources can still repair the current publication.
    leg.repair(101);
    assert_eq!(*leg.session.pending_packet.take().unwrap().seq_no, 101);
    leg.session.restart_receive_traffic(mid);
    leg.media(150);
    leg.media(152);
    leg.session.pending_packet.take();
    leg.session.streams.take_receive_traffic();

    // The previous RTX SSRC is still cached for transport feedback. Its
    // original sequence happens to match a hole on the new publication.
    leg.repair(151);
    assert!(leg.session.pending_packet.is_none(), "old RTX filled a new publication hole");
    assert!(leg.session.streams.take_receive_traffic().is_empty());
    assert_eq!(*leg.session.max_rx_seq_lookup[&201.into()], 9);
    leg.feed(202, leg.rtx_pt, 9, &[0, 151, 0x30, 0, 9]);
    assert_eq!(*leg.session.pending_packet.take().unwrap().seq_no, 151);
    assert_eq!(leg.reception_report().packets_lost, 0);

    // Once the old lookup is evicted, a delayed MID extension must not
    // replace the active pair. Explicit negotiation may reuse the SSRC.
    leg.session.streams.expect_stream_rx(101.into(), Some(203.into()), MidRid(mid, None), false);
    let mut stale = RtpHeader {
        payload_type: leg.rtx_pt.into(),
        ssrc: 201.into(),
        ..Default::default()
    };
    stale.ext_vals.mid = Some(mid);
    assert_eq!(leg.session.mid_and_ssrc_for_header(leg.now, &stale), None);
    assert_eq!(leg.session.streams.stream_rx(&101.into()).unwrap().rtx(), Some(203.into()));
    leg.session.streams.expect_stream_rx(101.into(), Some(201.into()), MidRid(mid, None), false);
    leg.media(154);
    leg.session.pending_packet.take();
    leg.repair(153);
    assert_eq!(*leg.session.pending_packet.take().unwrap().seq_no, 153);
}

#[test]
fn publisher_report_rebind_uses_only_the_new_publication_with_same_ssrc() {
    let mut leg = RepairLeg::with_publisher(false, true);
    leg.media(100);
    leg.media(102);
    assert_eq!(leg.reception_report().packets_lost, 1);
    leg.session.restart_receive_traffic("v".into());
    leg.media(150);
    leg.media(151);
    let rr = leg.reception_report();
    assert_eq!((rr.max_seq, rr.packets_lost, rr.fraction_lost), (152, 0, 0));
}

#[test]
fn publisher_rebind_rejects_old_holes_and_preserves_transport_rollover() {
    let mut leg = RepairLeg::with_publisher(false, true);
    leg.media(65533);
    leg.media(65535);
    assert!(leg.session.pending_packet.is_some());
    leg.session.restart_receive_traffic("v".into());
    assert!(leg.session.pending_packet.is_none());
    // Neither replay nor a delayed original filling an old hole can start
    // the replacement sender's media clock.
    for seq in [65535, 65534] {
        leg.media(seq);
        assert!(leg.session.pending_packet.is_none());
        assert!(!leg.session.streams.stream_rx(&101.into()).unwrap().receive_traffic.is_started());
    }
    for seq in [0u16, 1] {
        let bytes = leg.bytes_for(101, leg.media_pt, seq, &[0x10, 0, 1]);
        let header = RtpHeader::parse(&bytes, &leg.exts).unwrap();
        let wire = leg.tx.protect_rtp(&bytes, &header, 65_536 + u64::from(seq));
        leg.session.handle_rtp_receive(leg.now, &wire);
        let packet = leg.session.pending_packet.take().expect("new publication packet");
        assert_eq!(*packet.seq_no, u64::from(seq));
    }
    let rr = leg.reception_report();
    assert_eq!((rr.max_seq, rr.packets_lost, rr.fraction_lost), (2, 0, 0));
    assert_eq!(*leg.session.max_rx_seq_lookup[&101.into()], 65_537);
}

#[test]
fn late_rtx_fills_the_publisher_hole_once_after_the_nack_window() {
    for protected in [false, true] {
        let mut leg = RepairLeg::with_publisher(protected, true);
        leg.media(100);
        for seq in 102..=260 {
            leg.media(seq);
        }
        assert_eq!(leg.reception_report().packets_lost, 1);
        let before = leg.received();
        leg.session.pending_packet.take();
        leg.repair(101);
        assert_eq!(
            *leg.session.pending_packet.take().expect("late RTX must reach RTP output").seq_no,
            101
        );
        leg.repair(101);
        assert!(leg.session.pending_packet.is_none());
        assert_eq!(leg.received(), before + 1);
        leg.media(261);
        let rr = leg.reception_report();
        assert_eq!(rr.packets_lost, u32::from(protected));
        assert_eq!(rr.fraction_lost, 0);
    }
}

#[test]
fn publisher_twcc_uses_mid_extension_and_independent_rtx_feedback() {
    let mut leg = RepairLeg::with_publisher(false, true);
    leg.session.enable_twcc_feedback = true;
    leg.session.enable_livekit_publisher_twcc();
    leg.media(100);
    let mut map = ExtensionMap::empty();
    map.set(7, Extension::TransportSequenceNumber);
    let media = &mut leg.session.medias[0];
    media.set_remote_extmap(map);
    media.video_feedback.push(crate::media::VideoFeedback {
        pt: leg.media_pt.into(),
        nack: true,
        pli: true,
        fir: false,
        remb: false,
        transport_cc: true,
    });

    // RTX has its own TWCC binding even without transport-cc on VP8.
    for (seq, id, rtx, enabled, expected) in [
        (101u16, 3u8, false, true, false),
        (102, 7, false, true, true),
        (103, 7, false, false, false),
        (104, 3, true, false, false),
        (105, 7, true, false, true),
    ] {
        leg.session.medias[0].video_feedback[0].transport_cc = enabled;
        let before = leg.session.twcc_rx_register.max_seq();
        let mut bytes = if rtx {
            leg.bytes_for(201, leg.rtx_pt, seq, &[0, 99, 0x10, 0, 1])
        } else {
            leg.bytes_for(101, leg.media_pt, seq, &[0x10, 0, 1])
        };
        bytes[16] = (id << 4) | 1;
        let header = RtpHeader::parse(&bytes, &leg.exts).unwrap();
        let wire = leg.tx.protect_rtp(&bytes, &header, u64::from(seq));
        leg.session.handle_rtp_receive(leg.now, &wire);
        assert_eq!(leg.session.twcc_rx_register.max_seq() != before, expected, "seq={seq}");
    }
}

#[test]
fn fec_inputs_keep_the_capacity_before_each_rate_sample() {
    let mut leg = RepairLeg::with_publisher(true, true);
    leg.media(100);
    let rx = leg.session.streams.stream_rx(&101.into()).unwrap();
    let _ = rx.video_source_window(500, 0, 100);
    leg.now += std::time::Duration::from_secs(1);
    leg.media(480);
    leg.media(481);
    let capacities: Vec<_> = leg.session.fec.take_with_capacity()
        .into_iter().filter_map(|(_, capacity)| capacity).collect();
    assert_eq!(capacities, [300, 300, 600]);
}

#[test]
fn fec_twcc_uses_the_primary_mids_extension_and_codec_feedback() {
    let mut leg = RepairLeg::with_publisher(true, true);
    leg.session.enable_twcc_feedback = true;
    leg.session.enable_livekit_publisher_twcc();
    leg.media(100);
    leg.session.fec.take();
    let mut map = ExtensionMap::empty();
    map.set(7, Extension::TransportSequenceNumber);
    let media = &mut leg.session.medias[0];
    media.set_remote_extmap(map);
    media.video_feedback.push(crate::media::VideoFeedback {
        pt: leg.media_pt.into(),
        nack: true,
        pli: true,
        fir: false,
        remb: false,
        transport_cc: true,
    });

    // ID 3 belongs to the session map, but this video receiver uses 7.
    for (seq, id, allowed) in [(1u16, 3u8, false), (2, 7, true), (3, 7, false)] {
        leg.session.medias[0].video_feedback[0].transport_cc = seq != 3;
        let before = leg.session.twcc_rx_register.max_seq();
        let mut bytes = leg.bytes_for(901, 119, seq, &[0; 20]);
        bytes[16] = (id << 4) | 1;
        let header = RtpHeader::parse(&bytes, &leg.exts).unwrap();
        let wire = leg.tx.protect_rtp(&bytes, &header, u64::from(seq));
        leg.session.handle_rtp_receive(leg.now, &wire);
        assert_eq!(leg.session.twcc_rx_register.max_seq() != before, allowed, "seq={seq}");
        assert_eq!(leg.session.fec.take().len(), 1);
    }
}

#[test]
fn fec_feedback_requires_a_current_primary_receiver() {
    let mut leg = RepairLeg::with_publisher(true, true);
    leg.session.enable_twcc_feedback = true;
    leg.session.enable_livekit_publisher_twcc();
    let mid = Mid::from("v");
    leg.session.fec.negotiated_mids = Some([mid].into_iter().collect());
    leg.session.remove_stream_rx(101.into());
    leg.session.fec.take();
    leg.feed(901, 119, 1, &[0; 20]);
    assert!(leg.session.twcc_rx_register.max_seq().is_none());
    assert!(leg.session.fec.take().is_empty());

    leg.session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
    leg.feed(901, 119, 2, &[0; 20]);
    let last = leg.session.twcc_rx_register.max_seq();
    assert!(last.is_some());
    assert_eq!(leg.session.fec.take().len(), 1);

    leg.session.medias[0].set_depayload_sources(&[102]);
    leg.session.discard_withdrawn_sources(mid);
    leg.session.fec.take();
    leg.feed(901, 119, 3, &[0; 20]);
    assert_eq!(*leg.session.max_rx_seq_lookup[&901.into()], 3);
    assert_eq!(leg.session.twcc_rx_register.max_seq(), last);
    assert!(leg.session.fec.take().is_empty());

    leg.session.medias[0].set_depayload_sources(&[101]);
    leg.feed(901, 119, 4, &[0; 20]);
    assert_ne!(leg.session.twcc_rx_register.max_seq(), last);
    assert_eq!(leg.session.fec.take().len(), 1);
}

#[test]
fn fec_padding_only_skips_twcc_and_decoder_but_advances_srtp_sequence() {
    let mut leg = RepairLeg::with_publisher(true, true);
    leg.session.enable_twcc_feedback = true;
    leg.session.enable_livekit_publisher_twcc();
    leg.media(100);
    leg.session.fec.take();
    let last = leg.session.twcc_rx_register.max_seq();
    let deadline = leg.session.regular_feedback_at();
    leg.now += Duration::from_secs(1);
    for seq in 1u16..=42 {
        let payload: &[u8] = if seq <= 21 { &[0, 0, 0, 4] } else { &[1, 0, 0, 0, 4] };
        let mut bytes = leg.bytes_for(901, 119, seq, payload);
        bytes[0] |= 0x20;
        let header = RtpHeader::parse(&bytes, &leg.exts).unwrap();
        let wire = leg.tx.protect_rtp(&bytes, &header, u64::from(seq));
        leg.session.handle_rtp_receive(leg.now, &wire);
        if seq == 21 {
            assert_eq!(*leg.session.max_rx_seq_lookup[&901.into()], 21);
            assert_eq!(leg.session.twcc_rx_register.max_seq(), last);
            assert_eq!(leg.session.regular_feedback_at(), deadline);
            assert!(leg.session.fec.take().is_empty());
        }
    }
    assert_ne!(leg.session.twcc_rx_register.max_seq(), last);
    assert_eq!(leg.session.fec.take().len(), 21);
}

#[test]
fn fec_pair_does_not_borrow_another_video_sections_codec() {
    for (mid, enabled) in [("other", false), ("v", true)] {
        let mut leg = RepairLeg::with_publisher(true, true);
        leg.session.fec.negotiated_mids = Some([Mid::from(mid)].into_iter().collect());
        leg.media(100);
        leg.media(102);
        leg.feed(901, 119, 7, &[0; 20]);
        // Transport authentication is independent of admission to the decoder.
        assert_eq!(*leg.session.max_rx_seq_lookup[&901.into()], 7);
        let inputs = leg.session.fec.take();
        assert_eq!(inputs.len(), if enabled { 3 } else { 0 }, "mid={mid}");
        assert_eq!(leg.inject_recovered(101), enabled, "mid={mid}");
    }
}

#[test]
fn rtx_loss_follows_the_negotiated_video_codec_even_without_a_repair_ssrc() {
    for (paired, mid, expected) in [(false, "v", 1), (false, "other", 0), (true, "other", 0)] {
        let mut leg = RepairLeg::with_publisher(paired, true);
        leg.session.fec.negotiated_mids = Some([Mid::from(mid)].into_iter().collect());
        for seq in 100..110 {
            if seq != 103 {
                leg.media(seq);
            }
        }
        leg.repair(103);
        let rr = leg.reception_report();
        assert_eq!(rr.packets_lost, expected, "paired={paired} mid={mid}");
        assert_eq!(rr.fraction_lost, if expected == 1 { 25 } else { 0 });
    }
}

#[test]
fn a_flexfec_protected_publisher_is_reported_an_rtx_filled_hole_as_still_lost() {
    // The reference routes an RTX fill of a reported loss into `UpdateRepaired` exclusively when
    // the buffer resolved a flexfec-03 payload type (`pkg/sfu/buffer/buffer_base.go:919-925`), so
    // that publisher keeps being reported the hole as lost while one without returns to
    // loss-after-repair. Every leg runs the same arrival script (media 100, 101, 102, 104, 105
    // withholding 103, then an RTX, then media 106, 107, 108) and the second reception report is
    // the graded one. The pair of totals mirrors the sealed Go rows `rtx-fills-hole` (`total_lost`
    // 1 with the type negotiated, 0 without, `fraction_lost` 0 in both); the third leg restates
    // `rtx-not-a-loss`, where the repair duplicates a delivered packet.
    let mut uncharged = RepairLeg::new(false);
    let mut charged = RepairLeg::new(true);
    let mut duplicate = RepairLeg::new(true);

    for leg in [&mut uncharged, &mut charged, &mut duplicate] {
        for seq in [100u16, 101, 102, 104, 105] {
            leg.media(seq);
        }
        let first = leg.reception_report();
        assert_eq!(
            (first.fraction_lost, first.packets_lost),
            (42, 1),
            "the withheld 103 is lost in the first report of every leg"
        );
    }

    uncharged.repair(103);
    charged.repair(103);
    duplicate.repair(102);
    for leg in [&mut uncharged, &mut charged, &mut duplicate] {
        for seq in [106u16, 107, 108] {
            leg.media(seq);
        }
    }

    // The charge narrows the reported reception, never the arrival count: both fills arrived.
    assert_eq!(
        (uncharged.received(), charged.received()),
        (9, 9),
        "an RTX fill of a reported hole is received in both legs"
    );
    assert_eq!(
        duplicate.received(),
        8,
        "an RTX of an already received sequence is a duplicate"
    );

    let uncharged = uncharged.reception_report();
    assert_eq!(
        (uncharged.fraction_lost, uncharged.packets_lost),
        (0, 0),
        "a publisher that negotiated no FlexFEC keeps the loss-after-repair caliber, and the \
         over-filled interval must not wrap the fraction"
    );
    let charged = charged.reception_report();
    assert_eq!(
        (charged.fraction_lost, charged.packets_lost),
        (0, 1),
        "a FlexFEC-negotiated publisher is still reported the repaired hole lost"
    );
    let duplicate = duplicate.reception_report();
    assert_eq!(
        (duplicate.fraction_lost, duplicate.packets_lost),
        (0, 1),
        "the still-open 103 is one loss; a redundant RTX of a delivered packet adds no charge"
    );
}

#[test]
fn the_charged_reception_report_does_not_reach_the_ingress_telemetry() {
    // The repair charge belongs to the wire report alone. The reference derives track quality from
    // `rtpStats` deltas, which count a filled loss as received, so feeding the charged fraction to
    // `MediaIngressStats::loss` would score a FlexFEC publisher worse than the identical loss on
    // any other stream. Here the two calibers differ on the second report.
    let mut charged = RepairLeg::new(true);
    let mut uncharged = RepairLeg::new(false);

    for leg in [&mut charged, &mut uncharged] {
        leg.media(100);
        leg.media(101);
        leg.media(105);
        let first = leg.reception_report();
        assert_eq!(
            (first.fraction_lost, first.packets_lost),
            (128, 3),
            "the gap 102-104 is open in the first report of either leg"
        );
    }

    for leg in [&mut charged, &mut uncharged] {
        leg.repair(102);
        leg.repair(103);
        leg.media(110);
    }

    let charged_report = charged.reception_report();
    let uncharged_report = uncharged.reception_report();
    assert_eq!(
        (charged_report.fraction_lost, charged_report.packets_lost),
        (204, 7),
        "the two repairs of an already reported loss stay lost on the wire"
    );
    assert_eq!(
        (
            uncharged_report.fraction_lost,
            uncharged_report.packets_lost
        ),
        (102, 5),
        "without the negotiated type the same arrivals read as two fills"
    );
    assert_eq!(
        Some(102.0 / 255.0),
        charged.ingress_loss(),
        "the telemetry keeps the loss-after-repair caliber of the reference stats"
    );
    assert_eq!(Some(102.0 / 255.0), uncharged.ingress_loss());
}

#[test]
fn a_flexfec_recovered_packet_stays_lost_in_the_wire_report() {
    // The FlexFEC decoder re-enters the media buffer as a repair (`buffer_base.go:1220`), so a
    // recovered sequence number keeps the loss the report already counted, whereas the same
    // sequence number arriving as ordinary media fills it. Both graded legs negotiate the type: only
    // the kind of arrival differs, which is what isolates the charge at the injection seam. The
    // third leg is the gate itself: without a declared pair the recovered packet is refused.
    let mut recovered = RepairLeg::new(true);
    let mut delivered = RepairLeg::new(true);

    for leg in [&mut recovered, &mut delivered] {
        for seq in [100u16, 101, 102, 104, 105] {
            leg.media(seq);
        }
        let first = leg.reception_report();
        assert_eq!(
            (first.fraction_lost, first.packets_lost),
            (42, 1),
            "the withheld 103 is lost in the first report of both legs"
        );
    }

    assert!(
        recovered.inject_recovered(103),
        "the declared pair protects the media stream"
    );
    delivered.media(103);
    for leg in [&mut recovered, &mut delivered] {
        for seq in [106u16, 107, 108] {
            leg.media(seq);
        }
    }

    let recovered = recovered.reception_report();
    assert_eq!(
        (recovered.fraction_lost, recovered.packets_lost),
        (0, 1),
        "a repair the decoder rebuilt stays lost, as the reference counts it in packetsRepaired"
    );
    let delivered = delivered.reception_report();
    assert_eq!(
        (delivered.fraction_lost, delivered.packets_lost),
        (0, 0),
        "the same sequence number arriving on the media stream is not a repair"
    );

    let mut refused = RepairLeg::new(false);
    refused.media(100);
    refused.media(101);
    assert!(
        !refused.inject_recovered(102),
        "a publisher with no negotiated flexfec-03 type has no decoder feeding this stream"
    );
    assert_eq!(
        2,
        refused.received(),
        "the refused packet is not registered at all"
    );
}

#[test]
fn an_rtx_beyond_the_reported_range_is_not_charged_as_a_fill() {
    // A retransmission of a sequence number above the reported top extends the range rather than
    // filling it, so the reference decrements the loss without any `UpdateRepaired`: `IsLossFilled`
    // needs `gapSN <= 0` plus an in-range, unset history bit (`rtpstats_receiver.go:441-456`). This
    // is the RTX an SFU asks for before it noticed the hole, and it is Go's `rtx-not-a-loss` row.
    let mut leg = RepairLeg::new(true);
    for seq in [100u16, 101, 102, 104] {
        leg.media(seq);
    }
    let first = leg.reception_report();
    assert_eq!(
        (first.fraction_lost, first.packets_lost),
        (51, 1),
        "103 is the one open loss of the first report"
    );

    leg.repair(105);
    for seq in [106u16, 107] {
        leg.media(seq);
    }
    let second = leg.reception_report();
    assert_eq!(
        (second.fraction_lost, second.packets_lost),
        (0, 1),
        "the extension counts as received with no repair charge, leaving only the open 103"
    );
    assert_eq!(7, leg.received());
}

#[test]
fn late_red_carrier_repairs_wire_loss_without_reopening_media() {
    let mut leg = RepairLeg::with_publisher(false, true);
    let crypto = crate::crypto::test_default_provider();
    let profile = SrtpProfile::AES128_CM_SHA1_80;
    let key = KeyingMaterial::new(&vec![0x5a; profile.keying_material_len()]);
    let mut session = Session::new(&RtcConfig::default().enable_opus(true, true));
    session.livekit_red_recovery = true;
    session.streams.publisher_nack = true;
    session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
    let opus = session.codec_config.iter().find(|p| p.red().is_some()).copied().unwrap();
    let pt = *opus.pt();
    let mid = Mid::from("audio");
    session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
    let mut media = Media::from_direct_api(mid, 0, crate::media::MediaKind::Audio, leg.exts.clone());
    media.set_remote_pts(vec![opus.pt()]);
    session.add_media(media);
    leg.session = session;
    for sn in [100u16, 102, 101, 101, 103] {
        let body = if sn == 102 {
            vec![pt | 0x80, 15, 0, 1, pt, 101, 102]
        } else {
            vec![pt, sn as u8]
        };
        let mut bytes = leg.bytes_for(101, *opus.red().unwrap(), sn, &body);
        bytes[4..8].copy_from_slice(&(u32::from(sn) * 960).to_be_bytes());
        let header = RtpHeader::parse(&bytes, &leg.exts).unwrap();
        let wire = leg.tx.protect_rtp(&bytes, &header, u64::from(sn));
        leg.session.handle_rtp_receive(leg.now, &wire);
        if sn == 102 || sn == 103 {
            let stream = leg.session.streams.stream_rx(&101.into()).unwrap();
            assert!(!stream.nack_enabled());
            assert!(!stream.is_new_packet(None, 101.into()));
            assert_eq!(leg.reception_report().packets_lost, u32::from(103 - sn), "sn={sn}");
        }
    }
}
