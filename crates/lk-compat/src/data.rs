//! Inbound data-channel policy (signaling.md §7, participant.go:2491-2713).
//!
//! Those line numbers are the v1.13.10 reference tree; the `data_stream_*` and speaker clauses
//! below cite the sealed v1.14.1 tree, where the same handler is participant.go:2739-2932.
//!
//! The room owns permissions, sequence admission, nonce deduplication and
//! routing. Reliable packets pass their decoded sequence back to the room
//! before any RPC or stream bookkeeping.

use std::sync::Arc;

use lk_protocol::livekit as pb;
use pb::data_packet::Value;
use prost::Message;
use rtc_core::data::{DataHandler, DataSender, DataVerdict};
use rtc_core::ids::{Identity, ParticipantSid};
use rtc_core::media_api::DataKind;

use crate::convert::data_kind_to_proto;
use crate::rpc::{DataChannelRpcError, RpcOutcome, RpcRegistry};

pub const RELIABLE_LABEL: &str = "_reliable";
pub const LOSSY_LABEL: &str = "_lossy";
pub const DATA_TRACK_LABEL: &str = "_data_track";

pub mod stream_stats;

pub struct LiveKitDataHandler {
    pub streams: Arc<stream_stats::StreamStats>,
    rpc: Arc<RpcRegistry>,
}

impl LiveKitDataHandler {
    pub fn new(rpc: Arc<RpcRegistry>) -> Self {
        Self {
            rpc,
            streams: Arc::default(),
        }
    }

    /// Message on a `_reliable`/`_lossy` channel: a `DataPacket`.
    fn labeled(
        &self,
        sender: &DataSender<'_>,
        kind: DataKind,
        raw: &[u8],
        admit: &mut dyn FnMut(u32) -> bool,
    ) -> DataVerdict {
        let Ok(mut dp) = lk_protocol::wire::decode::<pb::DataPacket>(raw) else {
            return DataVerdict::Drop;
        };

        if !admit(dp.sequence) {
            return DataVerdict::Drop;
        }

        // Always the real sender SID; the channel kind is the source of truth.
        dp.participant_sid = sender.sid.0.clone();
        dp.kind = data_kind_to_proto(kind);
        let sender_identity = if sender.hidden {
            String::new()
        } else {
            sender.identity.0.clone()
        };

        // v1.14.1 participant.go:2756-2761: an agent may name the participant it speaks for in
        // data_stream_on_behalf_of_identity instead of participant_identity. Folding it in before
        // the per-payload checks makes both spellings take the same path; the field itself is
        // always recomputed below.
        if sender.is_agent && dp.participant_identity.is_empty() {
            dp.participant_identity = dp.data_stream_on_behalf_of_identity.clone();
        }

        let mut forward = true;
        let mut override_identity = true;
        let mut sent_on_behalf = false;
        let mut nonce = None;
        let on_behalf = sender.is_agent
            && !dp.participant_identity.is_empty()
            && dp.participant_identity != sender.identity.0;

        if let Some(Value::StreamHeader(header)) = &dp.value {
            self.streams.record(header, dp.destination_identities.len());
        }
        match dp.value.as_mut() {
            Some(Value::User(u)) => {
                if sender.hidden {
                    u.participant_sid.clear();
                    u.participant_identity.clear();
                } else {
                    u.participant_sid = sender.sid.0.clone();
                    u.participant_identity = sender.identity.0.clone();
                }
                if !dp.destination_identities.is_empty() {
                    u.destination_identities = dp.destination_identities.clone();
                } else {
                    dp.destination_identities = u.destination_identities.clone();
                }
                if !u.nonce.is_empty() {
                    nonce = Some(u.nonce.clone());
                }
            }
            Some(Value::Transcription(_)) => {
                // Only agents may publish transcriptions.
                forward = sender.is_agent;
            }
            Some(Value::ChatMessage(c)) => {
                if on_behalf {
                    override_identity = false;
                    c.generated = true;
                    sent_on_behalf = true;
                }
            }
            Some(Value::Metrics(_)) => {
                // Metrics go through the metrics path, never forwarded as data.
                forward = false;
            }
            Some(Value::RpcResponse(r)) => {
                let outcome = match r.value.as_ref() {
                    Some(pb::rpc_response::Value::Payload(p)) => {
                        Some(RpcOutcome::Payload(p.clone()))
                    }
                    Some(pb::rpc_response::Value::Error(e)) => {
                        Some(RpcOutcome::Error(DataChannelRpcError {
                            code: e.code,
                            message: e.message.clone(),
                            data: e.data.clone(),
                        }))
                    }
                    // Upstream only matches payload/error responses; compressed
                    // or empty responses are forwarded.
                    _ => None,
                };
                if let Some(outcome) = outcome
                    && self.rpc.handle_response(sender.sid, &r.request_id, outcome)
                {
                    return DataVerdict::Consumed;
                }
            }
            Some(Value::RpcAck(a)) => {
                if self.rpc.handle_ack(sender.sid, &a.request_id) {
                    return DataVerdict::Consumed;
                }
            }
            Some(Value::StreamHeader(h)) if on_behalf => match h.content_header.as_mut() {
                Some(pb::data_stream::header::ContentHeader::TextHeader(t)) => {
                    t.generated = true;
                    override_identity = false;
                    sent_on_behalf = true;
                }
                _ => override_identity = true,
            },
            // v1.14.1 participant.go:2881-2891: the payload can't be inspected, so an agent's
            // encrypted packet sent for another participant keeps the agent's identity (the
            // override below still runs) and records who it was meant for below.
            Some(Value::EncryptedPacket(_)) => {
                sent_on_behalf = on_behalf;
            }
            // v1.14.1 participant.go:2892-2894: speaker updates are server-generated, so a client
            // that sends one is dropped (upstream's own leg: participant_internal_test.go:2436).
            // v1.13.10 had no case and fell through to the default warn-and-forward, which is what
            // this adapter did before.
            Some(Value::Speaker(_)) => {
                forward = false;
            }
            // rpc_request, stream chunk/trailer, sip_dtmf and unknown payloads: forwarded as-is.
            _ => {}
        }

        // v1.14.1 participant.go:2899-2913: the SFU owns both data_stream identity fields, so
        // anything a client put there is replaced on every packet. The pair is recorded before the
        // sender identity is overwritten, which still happens for encrypted packets.
        dp.data_stream_on_behalf_of_identity.clear();
        dp.data_stream_actual_sender_identity.clear();
        if sent_on_behalf {
            dp.data_stream_on_behalf_of_identity = dp.participant_identity.clone();
            if !sender.hidden {
                dp.data_stream_actual_sender_identity = sender_identity.clone();
            }
        }

        if !forward {
            return DataVerdict::Drop;
        }
        if override_identity {
            dp.participant_identity = sender_identity;
        }

        let (destination_identities, destination_sids) = destinations(&dp);
        // Upstream Go re-marshals the (mutated) typed packet with proto.Marshal,
        // which keeps the unknown protobuf fields the decoder skipped. prost
        // drops them, so restore them from the untouched inbound wire before
        // forwarding, at the root and inside retained child payloads.
        let known = dp.encode_to_vec();
        let payload = lk_protocol::wire::preserve_unknown_bytes("livekit.DataPacket", raw, &known)
            .unwrap_or(known);
        DataVerdict::Forward {
            sequence: if kind == DataKind::Reliable {
                dp.sequence
            } else {
                0
            },
            payload,
            destination_identities,
            destination_sids,
            nonce,
        }
    }

    /// Any other label: upstream "unlabeled" data, re-sent to everyone else as
    /// `DataPacket{participant_identity: sender, user: {payload: raw}}`
    /// (transport.go:1539-1571).
    fn unlabeled(&self, sender: &DataSender<'_>, raw: &[u8]) -> DataVerdict {
        let dp = pb::DataPacket {
            participant_identity: sender.identity.0.clone(),
            value: Some(Value::User(pb::UserPacket {
                payload: raw.to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        };
        DataVerdict::Forward {
            payload: dp.encode_to_vec(),
            destination_identities: Vec::new(),
            destination_sids: Vec::new(),
            sequence: 0,
            nonce: None,
        }
    }
}

/// Recipient filters (`BroadcastDataPacketForRoom`): `destination_identities`
/// (already synchronised with the user packet) and legacy `user.destination_sids`.
fn destinations(dp: &pb::DataPacket) -> (Vec<Identity>, Vec<ParticipantSid>) {
    let identities = dp
        .destination_identities
        .iter()
        .map(|s| Identity(s.clone()))
        .collect();
    let sids = match dp.value.as_ref() {
        Some(Value::User(u)) => u
            .destination_sids
            .iter()
            .map(|s| ParticipantSid(s.clone()))
            .collect(),
        _ => Vec::new(),
    };
    (identities, sids)
}

impl DataHandler for LiveKitDataHandler {
    fn user_payload_decoder(&self) -> rtc_core::data::UserPayloadDecoder {
        |raw| match lk_protocol::wire::decode::<pb::DataPacket>(raw).ok()?.value {
            Some(Value::User(user)) => Some(user.payload),
            _ => None,
        }
    }

    fn reliable_sequence(&self, label: &str, raw: &[u8]) -> u32 {
        match label {
            RELIABLE_LABEL | LOSSY_LABEL => {
                lk_protocol::wire::decode::<pb::DataPacket>(raw).map_or(0, |packet| packet.sequence)
            }
            _ => 0,
        }
    }

    fn inbound_reliable(
        &self,
        sender: &DataSender<'_>,
        label: &str,
        raw: &[u8],
        admit: &mut dyn FnMut(u32) -> bool,
    ) -> DataVerdict {
        match label {
            RELIABLE_LABEL | LOSSY_LABEL => self.labeled(sender, DataKind::Reliable, raw, admit),
            _ => self.inbound(sender, DataKind::Reliable, label, raw),
        }
    }

    fn inbound(
        &self,
        sender: &DataSender<'_>,
        kind: DataKind,
        label: &str,
        raw: &[u8],
    ) -> DataVerdict {
        match label {
            RELIABLE_LABEL | LOSSY_LABEL => self.labeled(sender, kind, raw, &mut |_| true),
            // Data-track frames are not DataPacket-framed and are not part of the
            // data-message path.
            DATA_TRACK_LABEL => DataVerdict::Drop,
            _ => self.unlabeled(sender, raw),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::model::ParticipantKind;

    struct Who {
        sid: ParticipantSid,
        identity: Identity,
    }

    fn who() -> Who {
        Who {
            sid: ParticipantSid("PA_s".into()),
            identity: Identity("alice".into()),
        }
    }

    fn sender<'a>(w: &'a Who, hidden: bool, agent: bool) -> DataSender<'a> {
        DataSender {
            sid: &w.sid,
            identity: &w.identity,
            hidden,
            kind: if agent {
                ParticipantKind::Agent
            } else {
                ParticipantKind::Standard
            },
            is_agent: agent,
        }
    }

    fn handler() -> (LiveKitDataHandler, Arc<RpcRegistry>) {
        let rpc = Arc::new(RpcRegistry::new());
        (LiveKitDataHandler::new(rpc.clone()), rpc)
    }

    fn forwarded(
        v: DataVerdict,
    ) -> (
        pb::DataPacket,
        Vec<Identity>,
        Vec<ParticipantSid>,
        u32,
        Option<Vec<u8>>,
    ) {
        match v {
            DataVerdict::Forward {
                payload,
                destination_identities,
                destination_sids,
                sequence,
                nonce,
            } => (
                // A forwarding consumer sees the Go-tolerant known projection:
                // retained unknown/wrong-kind bytes are parsed as unrecognized and
                // never block the known fields these assertions check.
                lk_protocol::wire::decode::<pb::DataPacket>(payload.as_slice()).unwrap(),
                destination_identities,
                destination_sids,
                sequence,
                nonce,
            ),
            other => panic!("expected forward, got {other:?}"),
        }
    }

    #[test]
    fn reliable_admission_precedes_stream_accounting_and_sender_rewrite() {
        let (h, _) = handler();
        let w = who();
        let source = sender(&w, false, false);
        let raw = pb::DataPacket {
            sequence: 7,
            participant_identity: "spoofed".into(),
            destination_identities: vec!["bob".into()],
            value: Some(Value::StreamHeader(Default::default())),
            ..Default::default()
        }.encode_to_vec();
        let mut last = 0;
        let mut admit = |seq| {
            let fresh = seq > last;
            last = last.max(seq);
            fresh
        };
        let (packet, destinations, _, sequence, _) =
            forwarded(h.inbound_reliable(&source, RELIABLE_LABEL, &raw, &mut admit));
        assert_eq!(sequence, 7);
        assert_eq!(packet.participant_identity, "alice");
        assert_eq!(destinations, vec![Identity::from("bob")]);
        assert_eq!(
            h.inbound_reliable(&source, RELIABLE_LABEL, &raw, &mut admit),
            DataVerdict::Drop
        );
        assert_eq!(h.streams.snapshot()[&("unknown", "unknown")].destinations.count, 1);
        assert_eq!(
            h.inbound_reliable(&source, RELIABLE_LABEL, &[0xff], &mut |_| panic!()),
            DataVerdict::Drop
        );
    }

    #[test]
    fn user_packet_rewritten() {
        let (h, _) = handler();
        let w = who();
        let dp = pb::DataPacket {
            kind: 1,
            participant_identity: "spoofed".into(),
            participant_sid: "PA_spoof".into(),
            sequence: 7,
            value: Some(Value::User(pb::UserPacket {
                payload: b"hi".to_vec(),
                participant_identity: "spoofed".into(),
                destination_identities: vec!["bob".into()],
                destination_sids: vec!["PA_b".into()],
                nonce: vec![1; 16],
                ..Default::default()
            })),
            ..Default::default()
        };
        let (out, ids, sids, seq, nonce) = forwarded(h.inbound(
            &sender(&w, false, false),
            DataKind::Reliable,
            RELIABLE_LABEL,
            &dp.encode_to_vec(),
        ));
        assert_eq!(out.participant_sid, "PA_s");
        assert_eq!(out.participant_identity, "alice");
        assert_eq!(out.kind, 0);
        assert_eq!(out.destination_identities, vec!["bob".to_string()]);
        assert_eq!(ids, vec![Identity("bob".into())]);
        assert_eq!(sids, vec![ParticipantSid("PA_b".into())]);
        assert_eq!(seq, 7);
        assert_eq!(nonce, Some(vec![1; 16]));
        match out.value {
            Some(Value::User(u)) => {
                assert_eq!(u.participant_identity, "alice");
                assert_eq!(u.participant_sid, "PA_s");
            }
            _ => panic!(),
        }
    }

    #[test]
    fn hidden_sender_and_lossy_sequence() {
        let (h, _) = handler();
        let w = who();
        let dp = pb::DataPacket {
            sequence: 3,
            value: Some(Value::User(pb::UserPacket::default())),
            ..Default::default()
        };
        let (out, _, _, seq, _) = forwarded(h.inbound(
            &sender(&w, true, false),
            DataKind::Lossy,
            LOSSY_LABEL,
            &dp.encode_to_vec(),
        ));
        assert_eq!(out.participant_identity, "");
        assert_eq!(out.participant_sid, "PA_s");
        assert_eq!(out.kind, 1);
        assert_eq!(seq, 0);
    }

    #[test]
    fn transcription_metrics_garbage() {
        let (h, _) = handler();
        let w = who();
        let t = pb::DataPacket {
            value: Some(Value::Transcription(pb::Transcription::default())),
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(
            h.inbound(
                &sender(&w, false, false),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &t
            ),
            DataVerdict::Drop
        );
        assert!(matches!(
            h.inbound(
                &sender(&w, false, true),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &t
            ),
            DataVerdict::Forward { .. }
        ));
        let m = pb::DataPacket {
            value: Some(Value::Metrics(pb::MetricsBatch::default())),
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(
            h.inbound(
                &sender(&w, false, true),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &m
            ),
            DataVerdict::Drop
        );
        assert_eq!(
            h.inbound(
                &sender(&w, false, false),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &[0xff, 0xff, 0xff]
            ),
            DataVerdict::Drop
        );
    }

    #[test]
    fn agent_chat_on_behalf_keeps_identity() {
        let (h, _) = handler();
        let w = who();
        let dp = pb::DataPacket {
            participant_identity: "bob".into(),
            value: Some(Value::ChatMessage(pb::ChatMessage::default())),
            ..Default::default()
        };
        let (out, ..) = forwarded(h.inbound(
            &sender(&w, false, true),
            DataKind::Reliable,
            RELIABLE_LABEL,
            &dp.encode_to_vec(),
        ));
        assert_eq!(out.participant_identity, "bob");
        match out.value {
            Some(Value::ChatMessage(c)) => assert!(c.generated),
            _ => panic!(),
        }
        // non-agent cannot speak for others
        let (out, ..) = forwarded(h.inbound(
            &sender(&w, false, false),
            DataKind::Reliable,
            RELIABLE_LABEL,
            &dp.encode_to_vec(),
        ));
        assert_eq!(out.participant_identity, "alice");
    }

    #[test]
    fn rpc_ack_consumed_only_when_pending() {
        let (h, rpc) = handler();
        let w = who();
        let ack = pb::DataPacket {
            value: Some(Value::RpcAck(pb::RpcAck {
                request_id: "r1".into(),
            })),
            ..Default::default()
        }
        .encode_to_vec();
        assert!(matches!(
            h.inbound(
                &sender(&w, false, false),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &ack
            ),
            DataVerdict::Forward { .. }
        ));
        // Register through the public perform path is async; use the response path.
        let resp = pb::DataPacket {
            value: Some(Value::RpcResponse(pb::RpcResponse {
                request_id: "r1".into(),
                value: Some(pb::rpc_response::Value::Payload("ok".into())),
            })),
            ..Default::default()
        }
        .encode_to_vec();
        assert!(matches!(
            h.inbound(
                &sender(&w, false, false),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &resp
            ),
            DataVerdict::Forward { .. }
        ));
        assert_eq!(rpc.pending_count(), 0);
    }

    #[test]
    fn whip_data_round_trips_raw_bytes_and_rejects_non_user_packets() {
        let (h, _) = handler();
        let w = who();
        // Raw input may itself look like a reliable sequenced packet.
        let raw = pb::DataPacket {
            sequence: 42,
            value: Some(Value::ChatMessage(Default::default())),
            ..Default::default()
        }.encode_to_vec();
        let decode = h.user_payload_decoder();
        assert_eq!(decode(&raw), None);
        assert_eq!(decode(&[0xff]), None);
        for label in ["", "custom"] {
            assert_eq!(h.reliable_sequence(label, &raw), 0);
            let verdict = h.inbound(&sender(&w, false, false), DataKind::Reliable, label, &raw);
            let DataVerdict::Forward { payload, .. } = verdict else { panic!() };
            assert_eq!(decode(&payload), Some(raw.clone()));
        }
    }

    #[test]
    fn unlabeled_wraps_raw_bytes() {
        let (h, _) = handler();
        let w = who();
        let (out, ids, ..) = forwarded(h.inbound(
            &sender(&w, true, false),
            DataKind::Reliable,
            "custom",
            b"raw",
        ));
        assert!(ids.is_empty());
        assert_eq!(out.participant_identity, "alice");
        match out.value {
            Some(Value::User(u)) => assert_eq!(u.payload, b"raw"),
            _ => panic!(),
        }
        assert_eq!(
            h.inbound(
                &sender(&w, false, false),
                DataKind::Reliable,
                DATA_TRACK_LABEL,
                b"x"
            ),
            DataVerdict::Drop
        );
    }
    #[test]
    fn labeled_legal_wrong_wire_fields_forward_but_invalid_wire_and_utf8_drop() {
        let w = who();
        let sender = sender(&w, false, false);
        let (handler, _) = handler();
        // Actual UserPacket.payload#2 plus wrong-kind known participant_identity#4.
        let wire = [0x12, 3, 0x12, 1, b'x', 0x20, 7, 0x80, 1, 42];
        assert!(pb::DataPacket::decode(wire.as_slice()).is_err());
        assert_eq!(handler.reliable_sequence(RELIABLE_LABEL, &wire), 42);
        let (packet, _, _, sequence, _) =
            forwarded(handler.inbound(&sender, DataKind::Reliable, RELIABLE_LABEL, &wire));
        assert_eq!(sequence, 42);
        assert_eq!(packet.participant_identity, "alice");
        assert!(
            matches!(packet.value,Some(Value::User(user)) if user.payload==b"x" && user.participant_identity=="alice")
        );
        // The forwarded wire retains Go's re-emitted wrong-kind known number
        // (participant_identity#4 carried as varint 7), which prost's typed view
        // skips but the official protobuf-go consumer tolerates as unrecognized.
        let DataVerdict::Forward { payload, .. } =
            handler.inbound(&sender, DataKind::Reliable, RELIABLE_LABEL, &wire)
        else {
            panic!("expected forward");
        };
        assert!(
            payload.ends_with(&[0x20, 7]),
            "wrong-kind known number preserved: {payload:02x?}"
        );
        // Same rule recursively inside UserPacket: wrong-kind identity#5.
        let nested = [0x12, 5, 0x12, 1, b'x', 0x28, 7];
        assert!(matches!(
            handler.inbound(&sender, DataKind::Reliable, RELIABLE_LABEL, &nested),
            DataVerdict::Forward { .. }
        ));
        for invalid in [&[0x12, 2, 0x12][..], &[0x22, 1, 0xff][..]] {
            assert!(matches!(
                handler.inbound(&sender, DataKind::Reliable, RELIABLE_LABEL, invalid),
                DataVerdict::Drop
            ));
        }
    }

    #[test]
    fn unknown_protobuf_fields_survive_forward() {
        let (h, _) = handler();
        let w = who();
        // DataPacket{ User#2{ payload#2='x', unknown100 varint=7 }, unknown400 varint=9 }.
        // Upstream Go re-marshals the mutated packet and keeps these unknowns;
        // prost would drop them, so the forward path must restore them.
        let wire: Vec<u8> = vec![
            0x12, 6, 0x12, 1, b'x', 0x80, 0x06, 0x07, // User + nested unknown100
            0x80, 0x19, 0x09, // root unknown400 varint 9
        ];
        let DataVerdict::Forward { payload, .. } = h.inbound(
            &sender(&w, false, false),
            DataKind::Reliable,
            RELIABLE_LABEL,
            &wire,
        ) else {
            panic!("expected forward");
        };
        // Root unknown400 (tag 0x80,0x19 value 9) is appended after the known tail.
        assert!(
            payload.ends_with(&[0x80, 0x19, 0x09]),
            "root unknown preserved: {payload:02x?}"
        );
        // Nested unknown100 (0x80,0x06,0x07) is restored inside the retained User bytes.
        assert!(
            payload.windows(3).any(|win| win == [0x80, 0x06, 0x07]),
            "nested unknown preserved: {payload:02x?}"
        );
        // Known sender attribution is still applied on top of the preserved wire.
        let dp = pb::DataPacket::decode(payload.as_slice()).unwrap();
        assert_eq!(dp.participant_identity, "alice");
        assert_eq!(dp.participant_sid, "PA_s");
        assert!(matches!(dp.value, Some(Value::User(u)) if u.payload == b"x"));
    }

    /// Upstream's own oracle table for `handleReceivedDataMessage`
    /// (`pkg/rtc/participant_data_on_behalf_test.go:28 TestDataPacketOnBehalfOf`, rows 72-262,
    /// assertions 273-283, v1.14.1). The publisher is `SD` ("sender") and the participant an
    /// agent may speak for is `US` ("user"). Row columns are (name, sender is_agent/hidden,
    /// inbound packet, expected participant_identity / data_stream_on_behalf_of_identity /
    /// data_stream_actual_sender_identity, generated).
    #[test]
    fn data_stream_identity_fields_follow_the_upstream_on_behalf_table() {
        use pb::data_stream::header::ContentHeader;
        const SD: &str = "sender";
        const US: &str = "user";
        const AG: (bool, bool) = (true, false);
        const AGH: (bool, bool) = (true, true);
        const ST: (bool, bool) = (false, false);
        const STH: (bool, bool) = (false, true);
        // Payload builders: th/bh text/byte stream header, ck/tr chunk/trailer, ch chat,
        // up user packet, en encrypted packet, rq rpc request.
        fn hdr(content: ContentHeader) -> Value {
            Value::StreamHeader(pb::data_stream::Header {
                stream_id: "s1".into(),
                content_header: Some(content),
                ..Default::default()
            })
        }
        fn th() -> Value {
            hdr(ContentHeader::TextHeader(
                pb::data_stream::TextHeader::default(),
            ))
        }
        fn bh() -> Value {
            hdr(ContentHeader::ByteHeader(pb::data_stream::ByteHeader {
                name: "f.bin".into(),
            }))
        }
        fn ck() -> Value {
            Value::StreamChunk(pb::data_stream::Chunk {
                stream_id: "s1".into(),
                ..Default::default()
            })
        }
        fn tl() -> Value {
            Value::StreamTrailer(pb::data_stream::Trailer {
                stream_id: "s1".into(),
                ..Default::default()
            })
        }
        fn ch() -> Value {
            Value::ChatMessage(pb::ChatMessage {
                id: "m1".into(),
                ..Default::default()
            })
        }
        fn up() -> Value {
            Value::User(pb::UserPacket {
                payload: b"hi".to_vec(),
                ..Default::default()
            })
        }
        fn en() -> Value {
            Value::EncryptedPacket(pb::EncryptedPacket {
                encrypted_value: vec![1, 2, 3],
                ..Default::default()
            })
        }
        fn rq() -> Value {
            Value::RpcRequest(pb::RpcRequest {
                id: "r1".into(),
                method: "m".into(),
                ..Default::default()
            })
        }
        fn plain(identity: &str, value: Value) -> pb::DataPacket {
            pb::DataPacket {
                participant_identity: identity.into(),
                value: Some(value),
                ..Default::default()
            }
        }
        /// A client forging both fields as if the SFU had tagged an agent's on-behalf packet.
        fn fged(identity: &str, value: Value) -> pb::DataPacket {
            pb::DataPacket {
                data_stream_on_behalf_of_identity: "forged-on-behalf-of".into(),
                data_stream_actual_sender_identity: "forged-sender".into(),
                ..plain(identity, value)
            }
        }
        /// Names the target only in `data_stream_on_behalf_of_identity`, the v1.14.1 spelling.
        fn named(value: Value) -> pb::DataPacket {
            named_as(US, value)
        }
        fn named_as(on_behalf: &str, value: Value) -> pb::DataPacket {
            pb::DataPacket {
                data_stream_on_behalf_of_identity: on_behalf.into(),
                data_stream_actual_sender_identity: "forged-sender".into(),
                ..plain("", value)
            }
        }
        /// (name, sender is_agent/hidden, inbound packet, expected participant_identity /
        /// data_stream_on_behalf_of_identity / data_stream_actual_sender_identity, generated)
        type OracleRow = (
            &'static str,
            (bool, bool),
            pb::DataPacket,
            (&'static str, &'static str, &'static str),
            bool,
        );
        let cases: Vec<OracleRow> = vec![
            ("agent th on behalf", AG, fged(US, th()), (US, US, SD), true),
            ("agent ch on behalf", AG, fged(US, ch()), (US, US, SD), true),
            (
                "agent en on behalf keeps agent id",
                AG,
                fged(US, en()),
                (SD, US, SD),
                false,
            ),
            (
                "hidden agent th on behalf",
                AGH,
                plain(US, th()),
                (US, US, ""),
                true,
            ),
            (
                "hidden agent en on behalf",
                AGH,
                plain(US, en()),
                ("", US, ""),
                false,
            ),
            (
                "agent bh cannot be on behalf",
                AG,
                fged(US, bh()),
                (SD, "", ""),
                false,
            ),
            (
                "agent ck cannot be on behalf",
                AG,
                fged(US, ck()),
                (SD, "", ""),
                false,
            ),
            (
                "agent tr cannot be on behalf",
                AG,
                fged(US, tl()),
                (SD, "", ""),
                false,
            ),
            (
                "agent up cannot be on behalf",
                AG,
                fged(US, up()),
                (SD, "", ""),
                false,
            ),
            (
                "agent th under its own id",
                AG,
                fged(SD, th()),
                (SD, "", ""),
                false,
            ),
            (
                "agent en without an identity",
                AG,
                plain("", en()),
                (SD, "", ""),
                false,
            ),
            (
                "agent th named only in on_behalf",
                AG,
                named(th()),
                (US, US, SD),
                true,
            ),
            (
                "agent ch named only in on_behalf",
                AG,
                named(ch()),
                (US, US, SD),
                true,
            ),
            (
                "agent en named only in on_behalf",
                AG,
                named(en()),
                (SD, US, SD),
                false,
            ),
            (
                "hidden agent th named only",
                AGH,
                named(th()),
                (US, US, ""),
                true,
            ),
            (
                "agent bh named only in on_behalf",
                AG,
                named(bh()),
                (SD, "", ""),
                false,
            ),
            (
                "agent ck named only in on_behalf",
                AG,
                named(ck()),
                (SD, "", ""),
                false,
            ),
            (
                "agent naming itself is not on behalf",
                AG,
                named_as(SD, th()),
                (SD, "", ""),
                false,
            ),
            (
                "agent identity wins over on_behalf",
                AG,
                fged(US, th()),
                (US, US, SD),
                true,
            ),
            (
                "regular cannot claim via on_behalf",
                ST,
                named(th()),
                (SD, "", ""),
                false,
            ),
            (
                "regular th cannot claim",
                ST,
                fged(US, th()),
                (SD, "", ""),
                false,
            ),
            (
                "regular ch cannot claim",
                ST,
                fged(US, ch()),
                (SD, "", ""),
                false,
            ),
            (
                "regular en cannot claim",
                ST,
                fged(US, en()),
                (SD, "", ""),
                false,
            ),
            (
                "regular rpc request",
                ST,
                fged("", rq()),
                (SD, "", ""),
                false,
            ),
            ("regular chunk", ST, fged("", ck()), (SD, "", ""), false),
            (
                "hidden own packets carry no id",
                STH,
                fged(US, th()),
                ("", "", ""),
                false,
            ),
        ];
        for (name, (agent, hidden), in_packet, (identity, on_behalf, actual), generated) in cases {
            let (h, _) = handler();
            let w = Who {
                sid: ParticipantSid("PA_s".into()),
                identity: Identity(SD.into()),
            };
            let (out, ..) = forwarded(h.inbound(
                &sender(&w, hidden, agent),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &in_packet.encode_to_vec(),
            ));
            assert_eq!(
                (
                    out.participant_identity.as_str(),
                    out.data_stream_on_behalf_of_identity.as_str(),
                    out.data_stream_actual_sender_identity.as_str()
                ),
                (identity, on_behalf, actual),
                "{name}"
            );
            match &out.value {
                Some(Value::ChatMessage(c)) => assert_eq!(c.generated, generated, "{name}"),
                Some(Value::StreamHeader(hdr)) => {
                    if let Some(ContentHeader::TextHeader(t)) = &hdr.content_header {
                        assert_eq!(t.generated, generated, "{name}");
                    }
                }
                _ => {}
            }
        }
    }

    /// The clear has to reach the wire, not only the typed struct: fields 20/21 are known to the
    /// pinned descriptor now, so the unknown-field restoration must not re-add a client's bytes.
    #[test]
    fn forged_data_stream_identity_fields_leave_the_forwarded_wire() {
        let (h, _) = handler();
        let w = who();
        let dp = pb::DataPacket {
            data_stream_on_behalf_of_identity: "forged-on-behalf-of".into(),
            data_stream_actual_sender_identity: "forged-sender".into(),
            value: Some(Value::User(pb::UserPacket {
                payload: b"hi".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let DataVerdict::Forward { payload, .. } = h.inbound(
            &sender(&w, false, false),
            DataKind::Reliable,
            RELIABLE_LABEL,
            &dp.encode_to_vec(),
        ) else {
            panic!("expected forward");
        };
        assert!(
            !payload.windows(b"forged".len()).any(|win| win == b"forged"),
            "forged field bytes must not survive re-encode: {payload:02x?}"
        );
    }

    /// v1.14.1 participant.go:2892-2894 drops a client's speaker update instead of relaying it
    /// (v1.13.10 had no case and warned through to the forward). The reliable sequence is checked
    /// before dispatch, so a drop still consumes it like upstream's pre-switch bookkeeping.
    #[test]
    fn client_speaker_update_drops() {
        let (h, _) = handler();
        let w = who();
        let speaker = pb::DataPacket {
            sequence: 5,
            value: Some(Value::Speaker(pb::ActiveSpeakerUpdate::default())),
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(
            h.inbound(
                &sender(&w, false, true),
                DataKind::Reliable,
                RELIABLE_LABEL,
                &speaker
            ),
            DataVerdict::Drop
        );
        assert_eq!(h.reliable_sequence(RELIABLE_LABEL, &speaker), 5);
    }
}
