//! Engine event → `WebhookEvent` (impl-notes/api-auth-webhook.md §4.2,
//! `pkg/telemetry/events.go`).

use lk_protocol::livekit as pb;
use rtc_core::events::EngineEvent;
use rtc_core::model::ParticipantInfo;

use crate::convert::{
    minimal_room_proto, participant_info_to_proto, room_end_reason_to_proto, room_info_to_proto,
    track_info_to_proto,
};

pub const ROOM_STARTED: &str = "room_started";
pub const ROOM_FINISHED: &str = "room_finished";
pub const PARTICIPANT_JOINED: &str = "participant_joined";
pub const PARTICIPANT_LEFT: &str = "participant_left";
pub const PARTICIPANT_CONNECTION_ABORTED: &str = "participant_connection_aborted";
pub const TRACK_PUBLISHED: &str = "track_published";
pub const TRACK_UNPUBLISHED: &str = "track_unpublished";

/// Participant as included in track events: `{sid, identity}` only.
fn participant_ref(p: &ParticipantInfo) -> pb::ParticipantInfo {
    pb::ParticipantInfo {
        sid: p.sid.0.clone(),
        identity: p.identity.0.clone(),
        ..Default::default()
    }
}

/// Build the event payload without `id`/`created_at` (set at enqueue).
pub fn to_webhook_event(event: &EngineEvent, full_room_in_track_events: bool) -> pb::WebhookEvent {
    let mut out = pb::WebhookEvent::default();
    match event {
        EngineEvent::RoomStarted { room } => {
            out.event = ROOM_STARTED.into();
            out.room = Some(room_info_to_proto(room));
        }
        EngineEvent::RoomFinished { room, reason } => {
            out.event = ROOM_FINISHED.into();
            out.room = Some(room_info_to_proto(room));
            out.room_end_reason = room_end_reason_to_proto(*reason);
        }
        EngineEvent::ParticipantJoined { room, participant } => {
            out.event = PARTICIPANT_JOINED.into();
            out.room = Some(room_info_to_proto(room));
            out.participant = Some(participant_info_to_proto(participant));
        }
        EngineEvent::ParticipantLeft {
            room, participant, ..
        } => {
            out.event = PARTICIPANT_LEFT.into();
            out.room = Some(room_info_to_proto(room));
            out.participant = Some(participant_info_to_proto(participant));
        }
        EngineEvent::ParticipantConnectionAborted {
            room, participant, ..
        } => {
            out.event = PARTICIPANT_CONNECTION_ABORTED.into();
            out.room = Some(room_info_to_proto(room));
            out.participant = Some(participant_info_to_proto(participant));
        }
        EngineEvent::TrackPublished {
            room,
            participant,
            track,
        }
        | EngineEvent::TrackUnpublished {
            room,
            participant,
            track,
        } => {
            out.event = if matches!(event, EngineEvent::TrackPublished { .. }) {
                TRACK_PUBLISHED.into()
            } else {
                TRACK_UNPUBLISHED.into()
            };
            out.room = Some(if full_room_in_track_events {
                room_info_to_proto(room)
            } else {
                minimal_room_proto(room)
            });
            out.participant = Some(participant_ref(participant));
            out.track = Some(track_info_to_proto(track));
        }
    }
    out
}

/// Queue key (`EventKey`, notifier.go:207-225): first of egress id, ingress id,
/// room name, participant identity, track sid, else `"default"`.
pub fn event_key(e: &pb::WebhookEvent) -> String {
    if let Some(eg) = &e.egress_info {
        return eg.egress_id.clone();
    }
    if let Some(ing) = &e.ingress_info {
        return ing.ingress_id.clone();
    }
    if let Some(r) = &e.room {
        return r.name.clone();
    }
    if let Some(p) = &e.participant {
        return p.identity.clone();
    }
    if let Some(t) = &e.track {
        return t.sid.clone();
    }
    "default".into()
}

/// Include list wins over exclude list (`filter.go`).
pub fn is_allowed(event: &str, include: &[String], exclude: &[String]) -> bool {
    if !include.is_empty() {
        return include.iter().any(|e| e == event);
    }
    if !exclude.is_empty() {
        return !exclude.iter().any(|e| e == event);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::events::RoomEndReason;
    use rtc_core::ids::*;
    use rtc_core::model::*;
    use rtc_core::permission::ParticipantPermission;

    fn room() -> RoomInfo {
        RoomInfo {
            turn_password: String::new(),
            sid: RoomSid("RM_a".into()),
            name: RoomName("r".into()),
            empty_timeout_s: 300,
            departure_timeout_s: 20,
            max_participants: 0,
            creation_time_s: 1_700_000_000,
            creation_time_ms: 1_700_000_000_000,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: vec![],
            version: TimedVersion::default(),
        }
    }

    fn participant() -> ParticipantInfo {
        ParticipantInfo {
            sid: ParticipantSid("PA_a".into()),
            identity: Identity("alice".into()),
            name: "Alice".into(),
            state: ParticipantState::Active,
            tracks: vec![],
            data_tracks: vec![],
            metadata: "m".into(),
            attributes: Default::default(),
            joined_at_ms: 0,
            version: 1,
            permission_present: true,
            permission: ParticipantPermission::default(),
            region: String::new(),
            is_publisher: false,
            kind: ParticipantKind::Standard,
            kind_details: vec![],
            disconnect_reason: DisconnectReason::Unknown,
            client_protocol: 0,
            capabilities: vec![],
        }
    }

    fn track() -> TrackInfo {
        TrackInfo {
            sid: TrackSid("TR_a".into()),
            kind: TrackKind::Audio,
            name: String::new(),
            muted: false,
            width: 0,
            height: 0,
            simulcast: false,
            source: TrackSource::Microphone,
            layers: vec![],
            mime_type: "audio/opus".into(),
            mid: String::new(),
            codecs: vec![],
            disable_red: false,
            disable_dtx: false,
            stereo: false,
            encryption: EncryptionType::None,
            stream: String::new(),
            version: TimedVersion::default(),
            audio_features: vec![],
            backup_codec_policy: BackupCodecPolicy::PreferRegression,
            packet_trailer_features: vec![],
        }
    }

    #[test]
    fn track_events_use_minimal_room_and_participant() {
        let mut publisher = participant();
        // The engine event carries the publisher's real kind because the room task's
        // auto-track exclusion reads it; `track_published` on the wire must stay
        // `{sid, identity}` (pkg/telemetry/events.go:267-276).
        publisher.kind = ParticipantKind::Egress;
        publisher.tracks = vec![track()];
        let e = EngineEvent::TrackPublished {
            room: room(),
            participant: publisher.clone(),
            track: track(),
        };
        let w = to_webhook_event(&e, false);
        assert_eq!(w.event, "track_published");
        let r = w.room.unwrap();
        assert_eq!(
            (r.sid.as_str(), r.name.as_str(), r.empty_timeout),
            ("RM_a", "r", 0)
        );
        let p = w.participant.unwrap();
        assert_eq!(
            (p.identity.as_str(), p.name.as_str(), p.metadata.as_str()),
            ("alice", "", "")
        );
        assert_eq!(p.sid, "PA_a");
        assert_eq!(p.kind, pb::participant_info::Kind::Standard as i32);
        assert!(p.permission.is_none());
        assert_eq!(w.track.unwrap().sid, "TR_a");

        let w = to_webhook_event(&e, true);
        assert_eq!(w.room.unwrap().empty_timeout, 300);

        let unpublished = EngineEvent::TrackUnpublished {
            room: room(),
            participant: publisher,
            track: track(),
        };
        let w = to_webhook_event(&unpublished, false);
        assert_eq!(w.event, "track_unpublished");
        let p = w.participant.unwrap();
        assert_eq!(p.kind, pb::participant_info::Kind::Standard as i32);
        assert_eq!(
            (p.sid.as_str(), p.identity.as_str(), p.name.as_str()),
            ("PA_a", "alice", "")
        );
    }

    #[test]
    fn participant_joined_row_keeps_token_kind_details_and_track_row_does_not() {
        let mut joined = participant();
        // Upstream serves the webhook the participant's own `ToProto()`
        // (`pkg/telemetry/events.go:120-124` from `participant.go:974`), so the claim's
        // details are on this row; the track row is a literal `{Sid, Identity}`
        // (`events.go:267-276`) and never carries them.
        joined.kind_details = vec![0, 5, 3, 1, 0];
        let w = to_webhook_event(
            &EngineEvent::ParticipantJoined {
                room: room(),
                participant: joined.clone(),
            },
            false,
        );
        assert_eq!(w.participant.unwrap().kind_details, vec![0, 5, 3, 1, 0]);

        let w = to_webhook_event(
            &EngineEvent::TrackPublished {
                room: room(),
                participant: joined,
                track: track(),
            },
            false,
        );
        assert!(w.participant.unwrap().kind_details.is_empty());
    }

    #[test]
    fn admission_analytics_separate_client_and_active_path() {
        use crate::webhook::analytics::{active, admitted};
        let client = rtc_core::session::ClientMeta {
            protocol: 17,
            ..Default::default()
        };
        let join = admitted(&room(), &participant(), &client, "asia", "ND_test");
        assert_eq!(join.r#type, 2);
        assert_eq!(join.client_info.unwrap().protocol, 17);
        let meta = join.client_meta.unwrap();
        assert_eq!(meta.region, "asia");
        assert_eq!(meta.node, "ND_test");
        let connected = active(&room(), &participant(), 123, "turn");
        assert_eq!(connected.r#type, 11);
        assert!(connected.client_info.is_none());
        let meta = connected.client_meta.unwrap();
        assert_eq!(meta.client_connect_time, 123);
        assert_eq!(meta.connection_type, "turn");
    }

    #[test]
    fn lifecycle_analytics_match_go_snapshots() {
        use crate::webhook::analytics::{lifecycle_event, resumed};
        let start = lifecycle_event(&EngineEvent::RoomStarted { room: room() }).unwrap();
        assert_eq!(start.r#type, 0);
        assert!(start.room_id.is_empty());
        assert_eq!(start.timestamp.unwrap().seconds, room().creation_time_s);
        let end = lifecycle_event(&EngineEvent::RoomFinished {
            room: room(),
            reason: RoomEndReason::IdleTimeout,
        }).unwrap();
        assert_eq!(end.r#type, 1);
        assert_eq!(end.room_end_reason, pb::RoomEndReason::RoomEndIdleTimeout as i32);
        let left = lifecycle_event(&EngineEvent::ParticipantLeft {
            room: room(),
            participant: participant(),
            reason: DisconnectReason::ConnectionTimeout,
        }).unwrap();
        let aborted = lifecycle_event(&EngineEvent::ParticipantConnectionAborted {
            room: room(),
            participant: participant(),
            reason: DisconnectReason::ConnectionTimeout,
        }).unwrap();
        let resume = resumed(&room(), &participant(), "ND_test", 3);
        assert_eq!((left.r#type, aborted.r#type, resume.r#type), (3, 45, 22));
        for event in [&left, &aborted, &resume] {
            assert_eq!(event.room_id, "RM_a");
            assert_eq!(event.participant_id, "PA_a");
            assert_eq!(event.participant.as_ref().unwrap().name, "Alice");
        }
        let meta = resume.client_meta.unwrap();
        assert_eq!(meta.node, "ND_test");
        assert_eq!(meta.reconnect_reason, 3);
    }

    #[test]
    fn room_finished_reason_and_key() {
        let w = to_webhook_event(
            &EngineEvent::RoomFinished {
                room: room(),
                reason: RoomEndReason::IdleTimeout,
            },
            false,
        );
        assert_eq!(
            w.room_end_reason,
            pb::RoomEndReason::RoomEndIdleTimeout as i32
        );
        assert_eq!(event_key(&w), "r");
        assert_eq!(event_key(&pb::WebhookEvent::default()), "default");
    }

    #[test]
    fn subscription_analytics_match_go_payloads() {
        use rtc_core::events::{SubscriptionChange::*, SubscriptionEvent};
        let emit = |change| crate::webhook::analytics::subscription_event(SubscriptionEvent {
            room_sid: room().sid,
            room_name: room().name,
            subscriber: participant().sid,
            track_sid: track().sid,
            change,
        });
        let request = emit(Requested);
        assert_eq!(request.r#type, 21);
        assert_eq!(request.track.unwrap(), pb::TrackInfo {
            sid: track().sid.0,
            ..Default::default()
        });
        let failed = emit(Failed("track not bound"));
        assert_eq!((failed.r#type, failed.error.as_str()), (25, "track not bound"));
        let bound = emit(Bound {
            publisher: participant().sid,
            identity: participant().identity,
            track: Box::new(track()),
        });
        assert_eq!(bound.r#type, 6);
        let publisher = bound.publisher.unwrap();
        assert_eq!(publisher.sid, participant().sid.0);
        assert_eq!(publisher.identity, participant().identity.0);
        assert_eq!(bound.track.unwrap(), crate::convert::track_info_to_proto(&track()));
        let removed = emit(Unsubscribed(TrackKind::Video));
        assert_eq!(removed.r#type, 7);
        assert_eq!(removed.track.unwrap().r#type, pb::TrackType::Video as i32);
    }

    #[test]
    fn max_subscribed_quality_uses_sparse_track_and_canonical_mime() {
        let event = crate::webhook::analytics::max_subscribed_quality(
            rtc_core::events::MaxLayerEvent {
                room_sid: room().sid,
                room_name: room().name,
                participant: participant().sid,
                track: track().sid,
                quality: VideoQuality::Medium,
                width: 640,
                height: 360,
            },
            "video/VP9".into(),
        );
        assert_eq!(event.r#type, 14);
        assert_eq!(event.mime, "video/VP9");
        assert_eq!(event.max_subscribed_video_quality, pb::VideoQuality::Medium as i32);
        assert_eq!(event.participant.unwrap().identity, "");
        assert_eq!(event.track.unwrap(), pb::TrackInfo {
            sid: "TR_a".into(),
            r#type: pb::TrackType::Video as i32,
            width: 640,
            height: 360,
            ..Default::default()
        });
    }

    #[test]
    fn max_layer_change_serializes_only_quality_and_dimensions() {
        let event = crate::webhook::analytics::max_layer_event(rtc_core::events::MaxLayerEvent {
            room_sid: room().sid,
            room_name: room().name,
            participant: participant().sid,
            track: track().sid,
            quality: VideoQuality::High,
            width: 1280,
            height: 720,
        });
        assert_eq!(event.r#type, 10);
        assert_eq!(event.track_id, "TR_a");
        assert_eq!(event.track.unwrap(), pb::TrackInfo {
            sid: "TR_a".into(),
            r#type: pb::TrackType::Video as i32,
            layers: vec![pb::VideoLayer {
                quality: pb::VideoQuality::High as i32,
                width: 1280,
                height: 720,
                ..Default::default()
            }],
            ..Default::default()
        });
    }

    #[test]
    fn track_mute_and_publication_analytics_reach_the_sink_without_webhook_urls() {
        use crate::auth::KeyStore;
        use crate::room_control::events::RoutingEvents;
        use crate::webhook::{WebhookNotifier, analytics::AnalyticsSink};
        use rtc_core::events::{EventSink, TrackMuteEvent};
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct Capture(Mutex<Vec<pb::AnalyticsEvent>>);
        impl AnalyticsSink for Capture {
            fn send_event(&self, event: pb::AnalyticsEvent) {
                self.0.lock().unwrap().push(event);
            }
        }
        let capture = Arc::new(Capture::default());
        let keys = Arc::new(KeyStore::new(vec![]));
        let notifier = WebhookNotifier::new(&Default::default(), keys, true).unwrap();
        notifier.attach_analytics(capture.clone());
        let router = RoutingEvents::new(Arc::new(notifier));
        for muted in [true, false] {
            router.track_mute_changed(TrackMuteEvent {
                room_sid: room().sid,
                room_name: room().name,
                participant: ParticipantSid("PA_a".into()),
                track: TrackInfo { muted, ..track() },
            });
        }
        router.track_publish_requested(rtc_core::events::TrackPublishRequestEvent {
            room_sid: room().sid,
            room_name: room().name,
            participant: participant().sid,
            identity: participant().identity,
            track: track(),
        });
        router.emit(EngineEvent::TrackPublished {
            room: room(),
            participant: participant(),
            track: track(),
        });
        router.track_published_update(rtc_core::events::TrackSnapshotEvent {
            room_sid: room().sid,
            room_name: room().name,
            participant: participant().sid,
            track: track(),
        });
        router.emit(EngineEvent::TrackUnpublished {
            room: room(),
            participant: participant(),
            track: track(),
        });
        let events = capture.0.lock().unwrap();
        assert_eq!(events.len(), 6);
        for (event, (kind, muted, identity)) in events.iter().zip([
            (23, true, ""),
            (24, false, ""),
            (20, false, "alice"),
            (4, false, "alice"),
            (10, false, ""),
            (5, false, ""),
        ]) {
            assert_eq!(event.r#type, kind);
            assert!(event.timestamp.is_some());
            assert_eq!(event.room_id, "RM_a");
            assert_eq!(event.room, Some(minimal_room_proto(&room())));
            assert_eq!(event.participant_id, "PA_a");
            assert_eq!(
                event.participant,
                Some(pb::ParticipantInfo {
                    sid: "PA_a".into(),
                    identity: identity.into(),
                    ..Default::default()
                })
            );
            assert_eq!(event.track_id, "TR_a");
            assert_eq!(
                event.track,
                Some(track_info_to_proto(&TrackInfo { muted, ..track() }))
            );
            assert!(event.webhook.is_none());
        }
    }

    #[test]
    fn track_unpublished_preserves_muted_state() {
        // Regression: track_unpublished webhook must preserve the track's actual muted state,
        // matching Go's behavior where the track is passed directly to the webhook event.
        // Proto3 JSON serialization omits false values (omitempty), so:
        // - muted=false -> field omitted in JSON
        // - muted=true -> field included as "muted": true
        
        let mut track_unmuted = track();
        track_unmuted.muted = false;
        let w = to_webhook_event(
            &EngineEvent::TrackUnpublished {
                room: room(),
                participant: participant(),
                track: track_unmuted,
            },
            false,
        );
        assert_eq!(w.event, "track_unpublished");
        assert!(!w.track.as_ref().unwrap().muted, "unmuted track should have muted=false");
        
        let mut track_muted = track();
        track_muted.muted = true;
        let w = to_webhook_event(
            &EngineEvent::TrackUnpublished {
                room: room(),
                participant: participant(),
                track: track_muted,
            },
            false,
        );
        assert_eq!(w.event, "track_unpublished");
        assert!(w.track.as_ref().unwrap().muted, "muted track should have muted=true");
    }

    #[test]
    fn camel_case_body_omits_defaults() {
        let mut w = to_webhook_event(&EngineEvent::RoomStarted { room: room() }, false);
        w.id = "EV_x".into();
        w.created_at = 1_700_000_000;
        let v: serde_json::Value = serde_json::to_value(&w).unwrap();
        assert_eq!(v["event"], "room_started");
        assert_eq!(v["createdAt"], "1700000000");
        assert_eq!(v["room"]["emptyTimeout"], 300);
        assert!(v["room"].get("maxParticipants").is_none());
        assert!(v.get("roomEndReason").is_none());
    }

    #[test]
    fn filters() {
        let inc = vec!["room_started".to_string()];
        let exc = vec!["room_started".to_string()];
        assert!(is_allowed("room_started", &inc, &exc));
        assert!(!is_allowed("room_finished", &inc, &[]));
        assert!(!is_allowed("room_started", &[], &exc));
        assert!(is_allowed("x", &[], &[]));
    }
}
