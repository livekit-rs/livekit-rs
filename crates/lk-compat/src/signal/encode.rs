//! `SignalRequest` → engine requests and engine signals → `SignalResponse`.

use std::collections::{HashMap, VecDeque};

use lk_protocol::livekit as pb;
use pb::signal_request::Message as Req;
use pb::signal_response::Message as Resp;
use rtc_core::ids::*;
use rtc_core::model::*;
use rtc_core::session::*;

use crate::convert;
use crate::signal::params::add_track_from_proto;

/// Original requests kept so a RequestResponse can echo them.
const REQUEST_CACHE: usize = 256;

pub struct RequestCache {
    next_token: u32,
    entries: VecDeque<(u32, pb::request_response::Request)>,
}

impl Default for RequestCache {
    fn default() -> Self {
        // Tokens 1..=N are used by JoinRequest.add_track_requests.
        Self {
            next_token: 1 << 20,
            entries: VecDeque::new(),
        }
    }
}

impl RequestCache {
    fn store(&mut self, req: pb::request_response::Request) -> u32 {
        self.next_token = self.next_token.wrapping_add(1).max(1 << 20);
        let token = self.next_token;
        if self.entries.len() >= REQUEST_CACHE {
            self.entries.pop_front();
        }
        self.entries.push_back((token, req));
        token
    }

    pub fn store_with(&mut self, token: u32, req: pb::request_response::Request) {
        if self.entries.len() >= REQUEST_CACHE {
            self.entries.pop_front();
        }
        self.entries.push_back((token, req));
    }

    fn take(&mut self, token: u32) -> Option<pb::request_response::Request> {
        let pos = self.entries.iter().position(|(t, _)| *t == token)?;
        self.entries.remove(pos).map(|(_, r)| r)
    }
}

/// What the WebSocket layer must do with an inbound request.
#[derive(Debug)]
pub enum Inbound {
    Forward(SessionRequest),
    /// Answer locally (ping / pong, trickle parse errors).
    #[allow(dead_code)]
    // handled by session.rs and cluster_signal; no producer since decode_request covers the oneof with Forward/ForwardAndReply — the C74-e signal-request differential decides whether empty `message` or `ping_req` with rtt 0 belongs here
    Reply(pb::SignalResponse),
    /// Forward and also answer locally (ping_req with rtt).
    ForwardAndReply(Box<SessionRequest>, pb::SignalResponse),
    #[allow(dead_code)]
    // handled by session.rs and cluster_signal; see the `Reply` note for the C74-e differential that can produce it
    Ignore,
}

/// Refusal for a request whose engine handler this build does not have: forward
/// [`SessionRequest::Unsupported`] so the room answers `NotAllowed`
/// (`crates/rtc-core/src/room/requests.rs:192-206`) instead of leaving the client
/// waiting, and cache the echo so the `RequestResponse` can carry the original
/// request back. No production call site: the pinned Go signal switch
/// (`pkg/rtc/signalling/signalhandler.go:57-161`) has no `default:` case, so an
/// unlisted request only refreshes last-seen and is answered with nothing; the
/// helper is kept for a request this adapter knows it cannot serve.
#[allow(dead_code)]
pub(super) fn unsupported_refusal(
    what: &'static str,
    echo: pb::request_response::Request,
    cache: &mut RequestCache,
) -> Inbound {
    let token = cache.store(echo);
    Inbound::Forward(SessionRequest::Unsupported {
        token,
        request_id: 0,
        what,
    })
}

fn response(m: Resp) -> pb::SignalResponse {
    pb::SignalResponse { message: Some(m) }
}

fn now_ms() -> i64 {
    rtc_core::util::unix_ms()
}

/// `SignalTarget` is an open int32 on the wire. `AddICECandidate` switches on the two known values
/// and its `default:` only logs "ice candidate for unknown signal target"
/// (`pkg/rtc/transportmanager.go:584-602`), so anything else names no peer connection at all.
fn target_from_proto(v: i32) -> Option<SignalTarget> {
    if v == pb::SignalTarget::Publisher as i32 {
        Some(SignalTarget::Publisher)
    } else if v == pb::SignalTarget::Subscriber as i32 {
        Some(SignalTarget::Subscriber)
    } else {
        None
    }
}

fn target_to_proto(t: SignalTarget) -> i32 {
    match t {
        SignalTarget::Publisher => pb::SignalTarget::Publisher as i32,
        SignalTarget::Subscriber => pb::SignalTarget::Subscriber as i32,
    }
}

/// pion `ICECandidateInit` JSON.
#[derive(serde::Deserialize, serde::Serialize)]
struct CandidateJson {
    candidate: String,
    #[serde(rename = "sdpMid")]
    sdp_mid: Option<String>,
    #[serde(rename = "sdpMLineIndex")]
    sdp_mline_index: Option<u32>,
    #[serde(rename = "usernameFragment")]
    username_fragment: Option<String>,
}

fn track_sids(v: &[String]) -> Vec<TrackSid> {
    v.iter().map(|s| TrackSid(s.clone())).collect()
}

fn subscription_sids(s: &pb::UpdateSubscription) -> Vec<TrackSid> {
    let mut out = track_sids(&s.track_sids);
    for pt in &s.participant_tracks {
        out.extend(track_sids(&pt.track_sids));
    }
    out
}

/// Client-side leave reasons kept as-is; anything else is CLIENT_INITIATED.
fn client_leave_reason(v: i32) -> DisconnectReason {
    match convert::disconnect_reason_from_proto(v) {
        r @ (DisconnectReason::UserUnavailable
        | DisconnectReason::UserRejected
        | DisconnectReason::AgentError
        | DisconnectReason::SipTrunkFailure) => r,
        _ => DisconnectReason::ClientInitiated,
    }
}

/// Whether this client can decode a `RequestResponse` at all: `ClientInfo.SupportsRequestResponse()`
/// (`clientinfo.go:119-121`, delegating to `:115-117`), which is
/// `GetSdk() != RUST || GetProtocol() >= 10`. Derived from the same projection the join uses rather than
/// re-written here, so the room engine's gate and this one cannot drift.
fn request_response(client: &ClientMeta) -> bool {
    crate::profile::capabilities(client).request_response
}

pub fn decode_request(
    req: pb::SignalRequest,
    client: &ClientMeta,
    cache: &mut RequestCache,
) -> Inbound {
    use pb::request_response::Request as Echo;
    let Some(msg) = req.message else {
        return Inbound::Forward(SessionRequest::SignalActivity);
    };
    match msg {
        Req::Offer(sd) => Inbound::Forward(SessionRequest::Offer {
            sdp: sd.sdp,
            id: sd.id,
        }),
        Req::Answer(sd) => Inbound::Forward(SessionRequest::Answer {
            sdp: sd.sdp,
            id: sd.id,
        }),
        Req::Trickle(t) => {
            // The candidate is parsed before the target is consulted, because that is the order
            // `HandleICETrickle` runs in: an unparsable `candidate_init` with an unknown target still
            // gets its refusal (`participant.go:1281-1293` at v1.14.1, `:1202-1215` at v1.13.10).
            let target = target_from_proto(t.target);
            match serde_json::from_str::<CandidateJson>(&t.candidate_init) {
                // Only the refusal echoes a trickle. Caching the original of an accepted one would put
                // an entry that is never taken into the bounded echo cache, displacing the pending
                // originals of unrelated requests (participant.go:1201-1216).
                Ok(c) => match target {
                    Some(target) => Inbound::Forward(SessionRequest::Trickle {
                        candidate: CandidateInit {
                            candidate: c.candidate,
                            sdp_mid: c.sdp_mid,
                            sdp_mline_index: c.sdp_mline_index,
                            username_fragment: c.username_fragment,
                        },
                        target,
                        last: t.r#final,
                    }),
                    // `signalling/signalhandler.go:54` counted the request as signal activity before the
                    // switch (v1.13.10 `:53`), and the transport manager's `default:` branch does nothing
                    // beyond logging, so the candidate reaches no peer connection and no answer goes back.
                    None => Inbound::Forward(SessionRequest::SignalActivity),
                },
                Err(_) if !request_response(client) => {
                    // `participant_signal.go:188-190` suppresses every RequestResponse for a client that
                    // cannot decode one, and this refusal is the only one minted outside the room engine.
                    // The request still counts as signalling activity, which is all Go does instead.
                    Inbound::Forward(SessionRequest::SignalActivity)
                }
                Err(e) => Inbound::ForwardAndReply(
                    Box::new(SessionRequest::SignalActivity),
                    response(Resp::RequestResponse(pb::RequestResponse {
                        request_id: 0,
                        reason: pb::request_response::Reason::UnclassifiedError as i32,
                        message: e.to_string(),
                        request: Some(Echo::Trickle(t)),
                    })),
                ),
            }
        }
        Req::AddTrack(a) => {
            let token = cache.store(Echo::AddTrack(a.clone()));
            Inbound::Forward(SessionRequest::AddTrack(add_track_from_proto(&a, token)))
        }
        Req::Mute(m) => {
            let token = cache.store(Echo::Mute(m.clone()));
            Inbound::Forward(SessionRequest::Mute {
                token,
                sid: TrackSid(m.sid),
                muted: m.muted,
            })
        }
        Req::Subscription(s) => Inbound::Forward(SessionRequest::Subscription {
            track_sids: subscription_sids(&s),
            subscribe: s.subscribe,
        }),
        Req::TrackSetting(s) => Inbound::Forward(SessionRequest::TrackSettings {
            track_sids: track_sids(&s.track_sids),
            settings: TrackSettings {
                disabled: s.disabled,
                quality: convert::video_quality_from_proto(s.quality),
                width: s.width,
                height: s.height,
                fps: s.fps,
                priority: s.priority,
                // Go rebuilds the message field by field so the client's track list and unknown
                // fields are not pinned, and a nil `fec` stays nil rather than becoming an empty
                // message (`pkg/rtc/subscriptionmanager.go:458-472`).
                fec: s.fec.as_ref().map(|f| FecProtection {
                    mode: f.mode,
                    level: f.level,
                }),
            },
        }),
        Req::Leave(l) => Inbound::Forward(SessionRequest::Leave {
            reason: client_leave_reason(l.reason),
        }),
        Req::UpdateLayers(_) => Inbound::Forward(SessionRequest::SignalActivity), // deprecated payload; Go still updates last seen
        // signalhandler.go:46-160 has no `default:` case, so a request the switch
        // does not list only refreshes last-seen and is answered with nothing.
        // The engine keeps an explicit refusal for requests this adapter knows it
        // cannot serve; see the `Unsupported` construction sites below.
        Req::SubscriptionPermission(p) => Inbound::Forward(SessionRequest::SubscriptionPermission(
            convert::subscription_permission_from_proto(&p),
        )),
        Req::SyncState(s) => {
            let subscription = s.subscription.clone().unwrap_or_default();
            Inbound::Forward(SessionRequest::SyncState(SyncState {
                publish_data_tracks: s
                    .publish_data_tracks
                    .iter()
                    .map(|t| {
                        TrackSid(
                            t.info
                                .as_ref()
                                .map(|info| info.sid.clone())
                                .unwrap_or_default(),
                        )
                    })
                    .collect(),
                publish_tracks: s
                    .publish_tracks
                    .iter()
                    .map(|t| TrackSid(t.track.as_ref().map(|t| t.sid.clone()).unwrap_or_default()))
                    .collect(),
                track_sids_disabled: track_sids(&s.track_sids_disabled),
                subscribe: subscription.subscribe,
                subscription_track_sids: subscription_sids(&subscription),
            }))
        }
        Req::Simulate(s) => {
            use pb::simulate_scenario::Scenario as S;
            let sim = match s.scenario {
                Some(S::SpeakerUpdate(n)) => Simulate::SpeakerUpdate { seconds: n },
                Some(S::NodeFailure(_)) => Simulate::NodeFailure,
                Some(S::Migration(_)) => Simulate::Migration,
                Some(S::ServerLeave(_)) => Simulate::ServerLeave,
                Some(S::SwitchCandidateProtocol(p)) => Simulate::SwitchCandidateProtocol(p),
                Some(S::SubscriberBandwidth(b)) => Simulate::SubscriberBandwidth(b),
                Some(S::DisconnectSignalOnResume(_)) => Simulate::DisconnectSignalOnResume,
                Some(S::DisconnectSignalOnResumeNoMessages(_)) => {
                    Simulate::DisconnectSignalOnResumeNoMessages
                }
                Some(S::LeaveRequestFullReconnect(_)) => Simulate::LeaveRequestFullReconnect,
                None => return Inbound::Forward(SessionRequest::SignalActivity),
            };
            Inbound::Forward(SessionRequest::Simulate(sim))
        }
        Req::Ping(_) => Inbound::ForwardAndReply(
            Box::new(SessionRequest::SignalActivity),
            response(Resp::Pong(now_ms())),
        ),
        Req::UpdateMetadata(u) => {
            let token = cache.store(Echo::UpdateMetadata(u.clone()));
            Inbound::Forward(SessionRequest::UpdateMetadata {
                token,
                request_id: u.request_id,
                name: u.name,
                metadata: u.metadata,
                attributes: u.attributes.into_iter().collect(),
            })
        }
        Req::PingReq(p) => {
            let pong = response(Resp::PongResp(pb::Pong {
                last_ping_timestamp: p.timestamp,
                timestamp: now_ms(),
            }));
            if p.rtt > 0 {
                Inbound::ForwardAndReply(Box::new(SessionRequest::SignalRtt(p.rtt as u32)), pong)
            } else {
                Inbound::ForwardAndReply(Box::new(SessionRequest::SignalActivity), pong)
            }
        }
        Req::UpdateAudioTrack(u) => {
            let token = cache.store(Echo::UpdateAudioTrack(u.clone()));
            Inbound::Forward(SessionRequest::UpdateAudioTrack {
                token,
                sid: TrackSid(u.track_sid),
                features: u
                    .features
                    .iter()
                    .map(|f| convert::audio_feature_from_proto(*f))
                    .collect(),
            })
        }
        Req::UpdateVideoTrack(u) => {
            let token = cache.store(Echo::UpdateVideoTrack(u.clone()));
            Inbound::Forward(SessionRequest::UpdateVideoTrack {
                token,
                sid: TrackSid(u.track_sid),
                width: u.width,
                height: u.height,
            })
        }
        Req::PublishDataTrackRequest(r) => {
            let token = cache.store(Echo::PublishDataTrack(r.clone()));
            // Go bounds `proto.Size(req)`; prost measures the same encoding of the same message,
            // apart from any fields this build's schema does not know and therefore does not keep.
            let description_size = prost::Message::encoded_len(&r);
            Inbound::Forward(SessionRequest::PublishDataTrack(PublishDataTrack {
                token,
                pub_handle: r.pub_handle,
                description_size,
                name: r.name,
                encryption: convert::encryption_from_proto(r.encryption),
                frame_encoding: r
                    .frame_encoding
                    .as_ref()
                    .map(convert::data_track_frame_encoding_from_proto),
                schema: r.schema.as_ref().map(convert::data_track_schema_from_proto),
            }))
        }
        Req::UnpublishDataTrackRequest(r) => {
            let token = cache.store(Echo::UnpublishDataTrack(r));
            Inbound::Forward(SessionRequest::UnpublishDataTrack {
                token,
                pub_handle: r.pub_handle,
            })
        }
        Req::UpdateDataSubscription(r) => Inbound::Forward(SessionRequest::DataSubscription(
            r.updates
                .into_iter()
                .map(|update| DataTrackSubscriptionUpdate {
                    track_sid: TrackSid(update.track_sid),
                    subscribe: update.subscribe,
                    target_fps: update.options.and_then(|options| options.target_fps),
                })
                .collect(),
        )),
        Req::StoreDataBlobRequest(r) => Inbound::Forward(SessionRequest::StoreDataBlob {
            request_id: r.request_id,
            blob: r.blob.as_ref().map(blob_from_proto),
        }),
        Req::GetDataBlobRequest(r) => Inbound::Forward(SessionRequest::GetDataBlob {
            request_id: r.request_id,
            participant_identity: Identity(r.participant_identity),
            key: r.key.as_ref().map(blob_key_from_proto),
        }),
    }
}

fn reason_to_proto(o: RequestOutcome) -> i32 {
    use pb::request_response::Reason as R;
    (match o {
        RequestOutcome::Ok => R::Ok,
        RequestOutcome::NotFound => R::NotFound,
        RequestOutcome::NotAllowed => R::NotAllowed,
        RequestOutcome::LimitExceeded => R::LimitExceeded,
        RequestOutcome::Queued => R::Queued,
        RequestOutcome::UnsupportedType => R::UnsupportedType,
        RequestOutcome::UnclassifiedError => R::UnclassifiedError,
        RequestOutcome::InvalidHandle => R::InvalidHandle,
        RequestOutcome::InvalidName => R::InvalidName,
        RequestOutcome::DuplicateHandle => R::DuplicateHandle,
        RequestOutcome::DuplicateName => R::DuplicateName,
        RequestOutcome::InvalidRequest => R::InvalidRequest,
    }) as i32
}

fn session_description(
    kind: &str,
    sdp: String,
    id: u32,
    mids: std::collections::BTreeMap<String, String>,
) -> pb::SessionDescription {
    pb::SessionDescription {
        r#type: kind.to_string(),
        sdp,
        id,
        mid_to_track_id: mids.into_iter().collect::<HashMap<_, _>>(),
    }
}

/// Context the encoder needs that the engine event does not carry.
pub struct EncodeCtx<'a> {
    pub client: &'a ClientMeta,
}

/// Map an engine signal to the wire. `Join`, `Reconnect` and `ClaimsChanged` are
/// composed by the session (they need ICE servers / tokens) and return `None`.
pub fn encode_signal(
    ev: SignalEvent,
    ctx: &EncodeCtx<'_>,
    cache: &mut RequestCache,
) -> Option<pb::SignalResponse> {
    let m = match ev {
        SignalEvent::Join(_) | SignalEvent::Reconnect(_) | SignalEvent::ClaimsChanged(_) => {
            return None;
        }
        SignalEvent::Offer {
            sdp,
            id,
            mid_to_track_id,
        } => Resp::Offer(session_description("offer", sdp, id, mid_to_track_id)),
        SignalEvent::Answer {
            sdp,
            id,
            mid_to_track_id,
        } => Resp::Answer(session_description("answer", sdp, id, mid_to_track_id)),
        SignalEvent::Trickle {
            candidate,
            target,
            last,
        } => {
            let json = serde_json::to_string(&CandidateJson {
                candidate: candidate.candidate,
                sdp_mid: candidate.sdp_mid,
                sdp_mline_index: candidate.sdp_mline_index,
                username_fragment: candidate.username_fragment,
            })
            .unwrap_or_default();
            Resp::Trickle(pb::TrickleRequest {
                candidate_init: json,
                target: target_to_proto(target),
                r#final: last,
            })
        }
        SignalEvent::ParticipantUpdate(infos) => Resp::Update(pb::ParticipantUpdate {
            participants: infos.iter().map(convert::client_participant_info).collect(),
        }),
        SignalEvent::TrackPublished { cid, track } => {
            Resp::TrackPublished(pb::TrackPublishedResponse {
                cid,
                track: Some(convert::track_info_to_proto(&track)),
            })
        }
        SignalEvent::DataBlobStored { request_id, key } => {
            Resp::StoreDataBlobResponse(pb::StoreDataBlobResponse {
                request_id,
                key: Some(blob_key_to_proto(&key)),
            })
        }
        SignalEvent::DataBlobRetrieved { request_id, blob } => {
            Resp::GetDataBlobResponse(pb::GetDataBlobResponse {
                request_id,
                blob: Some(pb::DataBlob {
                    key: blob.key.as_ref().map(blob_key_to_proto),
                    contents: blob.contents,
                }),
            })
        }
        SignalEvent::DataTrackPublished(info) => {
            Resp::PublishDataTrackResponse(pb::PublishDataTrackResponse {
                info: Some(convert::data_track_info_to_proto(&info)),
            })
        }
        SignalEvent::DataTrackUnpublished(info) => {
            Resp::UnpublishDataTrackResponse(pb::UnpublishDataTrackResponse {
                info: Some(convert::data_track_info_to_proto(&info)),
            })
        }
        SignalEvent::DataTrackSubscriberHandles(handles) => {
            Resp::DataTrackSubscriberHandles(pb::DataTrackSubscriberHandles {
                sub_handles: handles
                    .into_iter()
                    .map(|(handle, track)| {
                        (
                            handle,
                            pb::data_track_subscriber_handles::PublishedDataTrack {
                                publisher_identity: track.publisher_identity.0,
                                publisher_sid: track.publisher_sid.0,
                                track_sid: track.track_sid.0,
                            },
                        )
                    })
                    .collect(),
            })
        }
        SignalEvent::DataTrackDemand {
            pub_handle,
            has_subscribers,
        } => Resp::DataTrackDemandUpdate(pb::DataTrackDemandUpdate {
            pub_handle,
            // A plain proto3 bool (`livekit_rtc.proto:237-243`), so `false` is the field's absence --
            // which is what the reference puts on the wire for a track that never had demand.
            has_subscribers,
        }),
        SignalEvent::TrackUnpublished { track_sid } => {
            Resp::TrackUnpublished(pb::TrackUnpublishedResponse {
                track_sid: track_sid.0,
            })
        }
        SignalEvent::Leave { reason, action } => {
            let reason = convert::disconnect_reason_to_proto(reason);
            let leave = if crate::profile::capabilities(ctx.client).regions_in_leave {
                pb::LeaveRequest {
                    can_reconnect: false,
                    reason,
                    action: match action {
                        LeaveAction::Disconnect => pb::leave_request::Action::Disconnect,
                        LeaveAction::Resume => pb::leave_request::Action::Resume,
                        LeaveAction::Reconnect => pb::leave_request::Action::Reconnect,
                    } as i32,
                    regions: None,
                }
            } else {
                pb::LeaveRequest {
                    can_reconnect: action != LeaveAction::Disconnect,
                    reason,
                    action: 0,
                    regions: None,
                }
            };
            Resp::Leave(leave)
        }
        SignalEvent::Mute { track_sid, muted } => Resp::Mute(pb::MuteTrackRequest {
            sid: track_sid.0,
            muted,
        }),
        SignalEvent::SpeakersChanged(s) => Resp::SpeakersChanged(pb::SpeakersChanged {
            speakers: s.iter().map(convert::speaker_info_to_proto).collect(),
        }),
        SignalEvent::RoomUpdate(room) => Resp::RoomUpdate(pb::RoomUpdate {
            room: Some(convert::room_info_to_proto(&room)),
        }),
        SignalEvent::ConnectionQuality(q) => Resp::ConnectionQuality(pb::ConnectionQualityUpdate {
            updates: q
                .iter()
                .map(convert::connection_quality_info_to_proto)
                .collect(),
        }),
        SignalEvent::StreamState(s) => Resp::StreamStateUpdate(pb::StreamStateUpdate {
            stream_states: s.iter().map(convert::stream_state_info_to_proto).collect(),
        }),
        SignalEvent::SubscribedQuality { track_sid, codecs } => {
            // Go normalizes at the emission site: onSubscribedMaxQualityChange
            // (participant.go:2936-2940) rewrites each codec with
            // strings.ToLower(strings.TrimPrefix(codec, mime.MimeTypePrefixVideo))
            // before building the message, whatever the dynacast manager
            // committed (dynacastmanagervideo.go:259/275 uses mime.String()).
            let subscribed_codecs: Vec<pb::SubscribedCodec> = codecs
                .iter()
                .map(|codec| pb::SubscribedCodec {
                    codec: codec
                        .codec
                        .strip_prefix("video/")
                        .unwrap_or(&codec.codec)
                        .to_lowercase(),
                    qualities: codec
                        .qualities
                        .iter()
                        .map(convert::subscribed_quality_to_proto)
                        .collect(),
                })
                .collect();
            Resp::SubscribedQualityUpdate(pb::SubscribedQualityUpdate {
                track_sid: track_sid.0,
                subscribed_qualities: subscribed_codecs
                    .first()
                    .map(|c| c.qualities.clone())
                    .unwrap_or_default(),
                subscribed_codecs,
            })
        }
        SignalEvent::SubscribedAudioCodec { track_sid, codecs } => {
            // Go ParticipantImpl.onSubscribedAudioCodecChange
            // (participant.go:2955-2982) trims the exact `audio/` prefix then
            // lower-cases each full mime from the dynacast manager before
            // building the message. The empty-demand and dynacast returns
            // happen in that callback, before this arm is reached
            // (room/media_events.rs), so the builder itself never filters.
            Resp::SubscribedAudioCodecUpdate(pb::SubscribedAudioCodecUpdate {
                track_sid: track_sid.0,
                subscribed_audio_codecs: codecs
                    .iter()
                    .map(|codec| pb::SubscribedAudioCodec {
                        codec: codec
                            .codec
                            .strip_prefix("audio/")
                            .unwrap_or(&codec.codec)
                            .to_lowercase(),
                        enabled: codec.enabled,
                    })
                    .collect(),
            })
        }
        SignalEvent::SubscriptionPermissionUpdate {
            participant_sid,
            track_sid,
            allowed,
        } => Resp::SubscriptionPermissionUpdate(pb::SubscriptionPermissionUpdate {
            participant_sid: participant_sid.0,
            track_sid: track_sid.0,
            allowed,
        }),
        SignalEvent::SubscriptionResponse { track_sid, error } => {
            Resp::SubscriptionResponse(pb::SubscriptionResponse {
                track_sid: track_sid.0,
                err: convert::subscription_error_to_proto(error),
            })
        }
        SignalEvent::RequestResponse {
            token,
            request_id,
            outcome,
            message,
        } => Resp::RequestResponse(pb::RequestResponse {
            request_id,
            reason: reason_to_proto(outcome),
            message,
            request: cache.take(token),
        }),
        SignalEvent::OwnedMetadataRequestResponse {
            request,
            outcome,
            message,
        } => {
            let request = *request;
            Resp::RequestResponse(pb::RequestResponse {
                request_id: request.request_id,
                reason: reason_to_proto(outcome),
                message,
                request: Some(pb::request_response::Request::UpdateMetadata(
                    pb::UpdateParticipantMetadata {
                        request_id: request.request_id,
                        name: request.name,
                        metadata: request.metadata,
                        attributes: request.attributes.into_iter().collect(),
                    },
                )),
            })
        }
        SignalEvent::TrackSubscribed { track_sid } => Resp::TrackSubscribed(pb::TrackSubscribed {
            track_sid: track_sid.0,
        }),
        SignalEvent::MediaSectionsRequirement { audios, videos } => {
            Resp::MediaSectionsRequirement(pb::MediaSectionsRequirement {
                num_audios: audios,
                num_videos: videos,
            })
        }
        // Declared by the proto and encodable, but no engine producer exists: the
        // pinned Go server only reaches `SendRoomMovedResponse`
        // (participant_signal.go:174) from generated fakes, never from MoveToRoom
        // (participant.go:4520-4556), which moves the session silently.
        SignalEvent::RoomMoved(info) => Resp::RoomMoved(pb::RoomMovedResponse {
            room: Some(convert::room_info_to_proto(&info.room)),
            token: info.token,
            participant: Some(convert::client_participant_info(&info.participant)),
            other_participants: info
                .other_participants
                .iter()
                .map(convert::client_participant_info)
                .collect(),
        }),
    };
    Some(response(m))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_track_demand_uses_response_field_32_and_omits_false() {
        use prost::Message;
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        for (has_subscribers, wire) in [
            (false, vec![0x82, 0x02, 2, 8, 7]),
            (true, vec![0x82, 0x02, 4, 8, 7, 16, 1]),
        ] {
            let event = SignalEvent::DataTrackDemand {
                pub_handle: 7,
                has_subscribers,
            };
            let reply = encode_signal(event, &EncodeCtx { client: &client }, &mut cache).unwrap();
            assert_eq!(reply.encode_to_vec(), wire);
        }
    }

    #[test]
    fn ping_answers_in_milliseconds() {
        let mut cache = RequestCache::default();
        let req = pb::SignalRequest {
            message: Some(Req::Ping(1)),
        };
        match decode_request(req, &ClientMeta::default(), &mut cache) {
            Inbound::ForwardAndReply(
                request,
                pb::SignalResponse {
                    message: Some(Resp::Pong(ms)),
                },
            ) => {
                assert!(matches!(*request, SessionRequest::SignalActivity));
                assert!(ms > 1_600_000_000_000 && ms < 10_000_000_000_000);
            }
            _ => panic!("expected pong"),
        }
    }

    #[test]
    fn bad_trickle_json_is_unclassified_error() {
        let mut cache = RequestCache::default();
        let req = pb::SignalRequest {
            message: Some(Req::Trickle(pb::TrickleRequest {
                candidate_init: "{".into(),
                target: 0,
                r#final: false,
            })),
        };
        match decode_request(req, &ClientMeta::default(), &mut cache) {
            Inbound::ForwardAndReply(
                request,
                pb::SignalResponse {
                    message: Some(Resp::RequestResponse(r)),
                },
            ) => {
                assert!(matches!(*request, SessionRequest::SignalActivity));
                assert_eq!(
                    r.reason,
                    pb::request_response::Reason::UnclassifiedError as i32
                );
                assert!(matches!(
                    r.request,
                    Some(pb::request_response::Request::Trickle(_))
                ));
            }
            _ => panic!("expected request response"),
        }
    }

    // `HandleICETrickle` parses first and only then hands the candidate to the target switch, so an
    // unparsable candidate on an unknown target is still refused, while a parsable one on an unknown
    // target has no peer connection to reach and no answer to carry
    // (participant.go:1202-1215, transportmanager.go:584-602).
    #[test]
    fn trickle_target_selects_the_peer_connection_or_nothing() {
        for (wire, expected) in [
            (
                pb::SignalTarget::Publisher as i32,
                Some(SignalTarget::Publisher),
            ),
            (
                pb::SignalTarget::Subscriber as i32,
                Some(SignalTarget::Subscriber),
            ),
            (2, None),
            (-1, None),
            (i32::MAX, None),
        ] {
            let mut cache = RequestCache::default();
            let inbound = decode_request(trickle("{bad", wire), &ClientMeta::default(), &mut cache);
            match inbound {
                Inbound::ForwardAndReply(
                    _,
                    pb::SignalResponse {
                        message: Some(Resp::RequestResponse(r)),
                    },
                ) => assert_eq!(
                    r.reason,
                    pb::request_response::Reason::UnclassifiedError as i32,
                    "a parse failure is refused whatever the target says"
                ),
                _ => panic!("expected the parse refusal for {wire}"),
            }
            let mut cache = RequestCache::default();
            match decode_request(
                trickle(
                    r#"{"candidate":"candidate:1 1 udp 2130706431 1.2.3.4 7882 typ host"}"#,
                    wire,
                ),
                &ClientMeta::default(),
                &mut cache,
            ) {
                Inbound::Forward(SessionRequest::Trickle { target, .. }) => {
                    assert_eq!(expected, Some(target), "wire target {wire}")
                }
                Inbound::Forward(SessionRequest::SignalActivity) => assert_eq!(
                    expected, None,
                    "only an unknown target may skip the transport, wire target {wire}"
                ),
                other => {
                    panic!("an accepted trickle must not be answered while decoding: {other:?}")
                }
            }
        }
    }

    fn trickle(candidate_init: &str, target: i32) -> pb::SignalRequest {
        pb::SignalRequest {
            message: Some(Req::Trickle(pb::TrickleRequest {
                candidate_init: candidate_init.into(),
                target,
                r#final: false,
            })),
        }
    }

    /// `clientinfo.go:119-121` as a `ClientMeta`, so a cell states the SDK label and protocol only.
    fn rr_client(sdk: SdkKind, protocol: i32) -> ClientMeta {
        ClientMeta {
            sdk,
            protocol,
            ..Default::default()
        }
    }

    /// The refusal `HandleICETrickle` builds for an unparsable `candidate_init`
    /// (`participant.go:1284-1290` at v1.14.1, `:1205-1211` at v1.13.10).
    const BAD: &str = "{bad";
    const GOOD: &str = r#"{"candidate":"candidate:1 1 udp 2130706431 1.2.3.4 7882 typ host"}"#;
    const PUB: i32 = pb::SignalTarget::Publisher as i32;

    /// Clause 1 of `sendRequestResponse` (`participant_signal.go:188-190`) is a *silence*, and this is the one
    /// RequestResponse the adapter mints without the room engine, so the silence has to be reproduced here.
    #[test]
    fn rr_gate_a_rust_client_below_protocol_10_hears_nothing_about_an_unparsable_trickle() {
        let mut cache = RequestCache::default();
        let inbound = decode_request(trickle(BAD, PUB), &rr_client(SdkKind::Rust, 9), &mut cache);
        let Inbound::Forward(SessionRequest::SignalActivity) = inbound else {
            panic!("clause 1 must remove the reply, got {inbound:?}");
        };
    }

    /// The bound is `>= 10`, not `> 10` and not "any Rust client": v1.14.1's oracle run (leg A/G) delivers at
    /// protocol 10 and 11 and withholds at 9. Every row is collected rather than aborted, because a loop that
    /// stops at the first mismatch is one observable no matter how many protocols it walks.
    #[test]
    fn rr_gate_protocol_10_is_the_exact_clause_one_boundary() {
        let mut wrong = vec![];
        for (protocol, suppressed) in [(8, true), (9, true), (10, false), (11, false), (17, false)]
        {
            let mut cache = RequestCache::default();
            let inbound = decode_request(
                trickle(BAD, PUB),
                &rr_client(SdkKind::Rust, protocol),
                &mut cache,
            );
            if matches!(inbound, Inbound::Forward(_)) != suppressed {
                wrong.push(format!("Rust protocol {protocol}: {inbound:?}"));
            }
        }
        assert!(wrong.is_empty(), "clause 1 boundary: {}", wrong.join(", "));
    }

    /// Clause 1 is an equality against the Rust label, so every other SDK keeps its refusals at protocol 0 --
    /// including an unnamed future SDK, which must not be folded into the suppressed set.
    #[test]
    fn rr_gate_other_sdk_labels_are_never_suppressed_at_protocol_zero() {
        let mut wrong = vec![];
        for sdk in [
            SdkKind::Js,
            SdkKind::Go,
            SdkKind::Unknown,
            SdkKind::Swift,
            SdkKind::Other(99),
        ] {
            let mut cache = RequestCache::default();
            let inbound = decode_request(trickle(BAD, PUB), &rr_client(sdk, 0), &mut cache);
            if !matches!(inbound, Inbound::ForwardAndReply(_, _)) {
                wrong.push(format!("{sdk:?}: {inbound:?}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "only the Rust label may be suppressed: {}",
            wrong.join(", ")
        );
    }

    /// The gate reads `ClientInfo.Protocol`, not the separate `client_protocol` metadata: the oracle's own
    /// predicate is `c.ClientInfo.GetProtocol()`, and the two fields diverge for a proxy-stamped join.
    #[test]
    fn rr_gate_the_bound_is_the_signal_protocol_not_the_client_protocol() {
        let mut low = rr_client(SdkKind::Rust, 10);
        low.client_protocol = 9;
        let mut cache = RequestCache::default();
        assert!(
            matches!(
                decode_request(trickle(BAD, PUB), &low, &mut cache),
                Inbound::ForwardAndReply(_, _)
            ),
            "a declared client_protocol below the bound must not suppress"
        );
        let mut high = rr_client(SdkKind::Rust, 9);
        high.client_protocol = 20;
        assert!(
            matches!(
                decode_request(trickle(BAD, PUB), &high, &mut cache),
                Inbound::Forward(_)
            ),
            "a declared client_protocol above the bound must not un-suppress"
        );
    }

    /// Clause 2 (`Reason == OK && !SupportsNonErrorSignalResponse()`, `participant_signal.go:193`) is OK-only.
    /// A protocol-14 client has that flag false and still receives this UNCLASSIFIED_ERROR refusal, which is
    /// what keeps the two clauses from being collapsed into one capability bit.
    #[test]
    fn rr_gate_the_adapter_gates_on_clause_one_only() {
        let client = rr_client(SdkKind::Js, 14);
        assert!(
            !crate::profile::capabilities(&client).non_error_signal_response,
            "protocol 14 must be below the OK ladder for this cell to mean anything"
        );
        let mut cache = RequestCache::default();
        assert!(
            matches!(
                decode_request(trickle(BAD, PUB), &client, &mut cache),
                Inbound::ForwardAndReply(_, _)
            ),
            "clause 2 must not touch a non-OK reason"
        );
    }

    /// Suppression replaces the answer, it never drops the request: Go counts the frame as signal activity
    /// before the dispatch (`signalling/signalhandler.go:54`, v1.13.10 `:53`) and returns from
    /// `HandleICETrickle` without touching the transport manager. Both arms therefore forward the same
    /// engine request.
    #[test]
    fn rr_gate_a_suppressed_refusal_still_counts_as_signalling_activity() {
        let mut forwarded = vec![];
        for client in [
            rr_client(SdkKind::Rust, 9),
            rr_client(SdkKind::Rust, 10),
            rr_client(SdkKind::Js, 14),
        ] {
            let mut cache = RequestCache::default();
            match decode_request(trickle(BAD, PUB), &client, &mut cache) {
                Inbound::Forward(request) => forwarded.push(request),
                Inbound::ForwardAndReply(request, _) => forwarded.push(*request),
                other => panic!("a parse failure always forwards, got {other:?}"),
            }
        }
        assert!(
            forwarded
                .iter()
                .all(|r| matches!(r, SessionRequest::SignalActivity)),
            "an unparsable candidate may reach no transport: {forwarded:?}"
        );
    }

    /// Only the refusal is gated. A candidate the reference can parse must still reach its peer connection for
    /// a suppressed client, otherwise clause 1 would be implemented as "ignore Rust trickle entirely".
    #[test]
    fn rr_gate_a_valid_trickle_never_consults_clause_one() {
        let mut wrong = vec![];
        for client in [
            rr_client(SdkKind::Rust, 9),
            rr_client(SdkKind::Rust, 10),
            rr_client(SdkKind::Js, 0),
        ] {
            let mut cache = RequestCache::default();
            let inbound = decode_request(trickle(GOOD, PUB), &client, &mut cache);
            if !matches!(inbound, Inbound::Forward(SessionRequest::Trickle { .. })) {
                wrong.push(format!("{:?}: {inbound:?}", client.sdk));
            }
        }
        assert!(
            wrong.is_empty(),
            "an accepted trickle must forward regardless of the profile: {}",
            wrong.join(", ")
        );
    }

    /// Three separate claims about the refusal that *is* delivered, because a cell that stops at its first
    /// assertion would let one mutant stand in for three unverified properties. The reference leaves
    /// `RequestId` unset (`participant.go:1284-1290`: reason, message, request -- no id).
    #[test]
    fn rr_gate_the_delivered_refusal_carries_no_request_id() {
        let response = rr_refusal(SdkKind::Js, 12);
        assert_eq!(
            rr_request_response(&response).request_id,
            0,
            "a decode failure has no request id to answer"
        );
    }

    /// The reason is UNCLASSIFIED_ERROR, i.e. the parse failure's own identity, not a permission or a
    /// not-found: leg G of the oracle probe reads `1[UNCLASSIFIED_ERROR]` on both pins.
    #[test]
    fn rr_gate_the_delivered_refusal_is_an_unclassified_error() {
        let response = rr_refusal(SdkKind::Js, 12);
        assert_eq!(
            rr_request_response(&response).reason,
            pb::request_response::Reason::UnclassifiedError as i32
        );
    }

    /// The refusal names the request it refuses: `proto.CloneOf(trickleRequest)`, so the SDK can correlate it.
    #[test]
    fn rr_gate_the_delivered_refusal_echoes_the_original_trickle() {
        let response = rr_refusal(SdkKind::Js, 12);
        match rr_request_response(&response).request {
            Some(pb::request_response::Request::Trickle(t)) => {
                assert_eq!(
                    t.candidate_init, BAD,
                    "the echo carries the original candidate"
                )
            }
            other => panic!("the refusal must echo the trickle itself, got {other:?}"),
        }
    }

    /// A JS client at protocol 12 is inside clause 1 and outside clause 2, so this is the delivered path.
    fn rr_refusal(sdk: SdkKind, protocol: i32) -> pb::SignalResponse {
        let mut cache = RequestCache::default();
        let Inbound::ForwardAndReply(_, response) =
            decode_request(trickle(BAD, PUB), &rr_client(sdk, protocol), &mut cache)
        else {
            panic!("{sdk:?} protocol {protocol} must receive the refusal")
        };
        response
    }

    fn rr_request_response(response: &pb::SignalResponse) -> pb::RequestResponse {
        let Some(Resp::RequestResponse(r)) = response.message.clone() else {
            panic!("expected a RequestResponse")
        };
        r
    }

    #[test]
    fn old_clients_get_can_reconnect() {
        let client = ClientMeta {
            protocol: 12,
            ..Default::default()
        };
        let mut cache = RequestCache::default();
        let ev = SignalEvent::Leave {
            reason: DisconnectReason::StateMismatch,
            action: LeaveAction::Reconnect,
        };
        match encode_signal(ev, &EncodeCtx { client: &client }, &mut cache).and_then(|r| r.message)
        {
            Some(Resp::Leave(l)) => {
                assert!(l.can_reconnect);
                assert_eq!(l.action, 0);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn trickle_round_trip_json_shape() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let ev = SignalEvent::Trickle {
            candidate: CandidateInit {
                candidate: "candidate:1 1 udp 2130706431 1.2.3.4 7882 typ host".into(),
                sdp_mid: Some("0".into()),
                sdp_mline_index: Some(0),
                username_fragment: None,
            },
            target: SignalTarget::Subscriber,
            last: true,
        };
        match encode_signal(ev, &EncodeCtx { client: &client }, &mut cache).and_then(|r| r.message)
        {
            Some(Resp::Trickle(t)) => {
                assert!(t.r#final);
                assert!(t.candidate_init.contains("\"sdpMid\":\"0\""));
                assert!(t.candidate_init.contains("\"usernameFragment\":null"));
            }
            _ => panic!(),
        }
    }
}

#[cfg(test)]
mod profile_leave_tests {
    use super::*;
    #[test]
    fn region_leave_profile_boundary_uses_actual_encoded_wire_semantics() {
        for protocol in [12, 13] {
            let client = ClientMeta {
                protocol,
                ..Default::default()
            };
            let ev = SignalEvent::Leave {
                reason: DisconnectReason::StateMismatch,
                action: LeaveAction::Reconnect,
            };
            let response = encode_signal(
                ev,
                &EncodeCtx { client: &client },
                &mut RequestCache::default(),
            )
            .unwrap();
            match response.message.unwrap() {
                Resp::Leave(leave) if protocol == 12 => {
                    assert!(leave.can_reconnect);
                    assert_eq!(leave.action, pb::leave_request::Action::Disconnect as i32);
                }
                Resp::Leave(leave) => {
                    assert!(!leave.can_reconnect);
                    assert_eq!(leave.action, pb::leave_request::Action::Reconnect as i32);
                }
                _ => panic!("leave must encode as an actual LeaveRequest"),
            }
        }
    }

    #[test]
    fn data_track_requests_decode_real_wire_and_echo_original_errors() {
        use prost::Message;
        let original = pb::PublishDataTrackRequest {
            pub_handle: 65535,
            name: "位置".into(),
            encryption: pb::encryption::Type::Gcm as i32,
            frame_encoding: Some(pb::DataTrackFrameEncoding {
                value: Some(pb::data_track_frame_encoding::Value::WellKnown(934)),
            }),
            schema: Some(pb::DataTrackSchemaId {
                name: "schema".into(),
                encoding: Some(pb::DataTrackSchemaEncoding {
                    value: Some(pb::data_track_schema_encoding::Value::Custom(
                        "schema-encoding".into(),
                    )),
                }),
            }),
        };
        let wire = pb::SignalRequest {
            message: Some(Req::PublishDataTrackRequest(original.clone())),
        }
        .encode_to_vec();
        let mut cache = RequestCache::default();
        let Inbound::Forward(SessionRequest::PublishDataTrack(request)) = decode_request(
            pb::SignalRequest::decode(wire.as_slice()).unwrap(),
            &ClientMeta::default(),
            &mut cache,
        ) else {
            panic!("publish must reach room")
        };
        assert_eq!(request.pub_handle, 65535);
        assert_eq!(request.description_size, original.encoded_len());
        assert_eq!(
            request.frame_encoding,
            Some(DataTrackEncoding::WellKnown(934))
        );
        assert_eq!(
            request.schema.as_ref().unwrap().encoding,
            Some(DataTrackEncoding::Custom("schema-encoding".into()))
        );
        let client = ClientMeta::default();
        let reply = encode_signal(
            SignalEvent::RequestResponse {
                token: request.token,
                request_id: 0,
                outcome: RequestOutcome::DuplicateHandle,
                message: "a data track with same handle already exists".into(),
            },
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        let decoded = pb::SignalResponse::decode(reply.encode_to_vec().as_slice()).unwrap();
        let Some(Resp::RequestResponse(response)) = decoded.message else {
            panic!("expected explicit original request error")
        };
        assert_eq!(
            response.reason,
            pb::request_response::Reason::DuplicateHandle as i32
        );
        assert_eq!(
            response.request,
            Some(pb::request_response::Request::PublishDataTrack(original))
        );
        let Inbound::Forward(SessionRequest::UnpublishDataTrack { pub_handle, .. }) =
            decode_request(
                pb::SignalRequest {
                    message: Some(Req::UnpublishDataTrackRequest(
                        pb::UnpublishDataTrackRequest { pub_handle: 131071 },
                    )),
                },
                &ClientMeta::default(),
                &mut cache,
            )
        else {
            panic!("unpublish must reach room")
        };
        assert_eq!(
            pub_handle, 131071,
            "narrowing belongs to pinned core lookup, not adapter"
        );
        let Inbound::Forward(SessionRequest::DataSubscription(updates)) = decode_request(
            pb::SignalRequest {
                message: Some(Req::UpdateDataSubscription(pb::UpdateDataSubscription {
                    updates: vec![
                        pb::update_data_subscription::Update {
                            track_sid: "DTR_x".into(),
                            subscribe: true,
                            options: Some(pb::DataTrackSubscriptionOptions {
                                target_fps: Some(0),
                            }),
                        },
                        pb::update_data_subscription::Update {
                            track_sid: "DTR_y".into(),
                            subscribe: false,
                            options: None,
                        },
                    ],
                })),
            },
            &ClientMeta::default(),
            &mut cache,
        ) else {
            panic!("subscription must reach room")
        };
        assert_eq!(updates[0].target_fps, Some(0));
        assert!(!updates[1].subscribe);
    }

    #[test]
    fn data_track_success_responses_and_handle_maps_have_real_wire_variants() {
        use prost::Message;
        let track = DataTrackInfo {
            sid: TrackSid::from("DTR_x"),
            pub_handle: 7,
            name: "servo".into(),
            encryption: EncryptionType::None,
            frame_encoding: None,
            schema: None,
        };
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        for (event, published) in [
            (SignalEvent::DataTrackPublished(track.clone()), true),
            (SignalEvent::DataTrackUnpublished(track.clone()), false),
        ] {
            let reply = encode_signal(event, &EncodeCtx { client: &client }, &mut cache).unwrap();
            let reply = pb::SignalResponse::decode(reply.encode_to_vec().as_slice()).unwrap();
            match reply.message {
                Some(Resp::PublishDataTrackResponse(response)) if published => assert_eq!(
                    response.info.unwrap(),
                    convert::data_track_info_to_proto(&track)
                ),
                Some(Resp::UnpublishDataTrackResponse(response)) if !published => assert_eq!(
                    response.info.unwrap(),
                    convert::data_track_info_to_proto(&track)
                ),
                other => panic!("wrong success response {other:?}"),
            }
        }
        let handles = std::collections::BTreeMap::from([(
            65535,
            DataTrackHandleInfo {
                publisher_identity: Identity::from("publisher"),
                publisher_sid: ParticipantSid::from("PA_x"),
                track_sid: track.sid,
            },
        )]);
        let reply = encode_signal(
            SignalEvent::DataTrackSubscriberHandles(handles),
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        let Some(Resp::DataTrackSubscriberHandles(reply)) = reply.message else {
            panic!("missing handle mapping")
        };
        assert_eq!(reply.sub_handles[&65535].track_sid, "DTR_x");
        assert_eq!(reply.sub_handles[&65535].publisher_sid, "PA_x");
    }

    /// Go bounds `proto.Size(req)` on the request the participant received, so the room needs the same
    /// number the socket carried. `AddTrack` already hands `description_size` up (`params.rs:540`); this is
    /// the same seam on the data-track route.
    #[test]
    fn publish_data_track_carries_the_wire_size_of_the_request() {
        use prost::Message;
        let original = pb::PublishDataTrackRequest {
            pub_handle: 65535,
            name: "位置".into(),
            encryption: pb::encryption::Type::Gcm as i32,
            frame_encoding: Some(pb::DataTrackFrameEncoding {
                value: Some(pb::data_track_frame_encoding::Value::Custom("x".repeat(40))),
            }),
            schema: Some(pb::DataTrackSchemaId {
                name: "schema".into(),
                encoding: Some(pb::DataTrackSchemaEncoding {
                    value: Some(pb::data_track_schema_encoding::Value::Custom("e".into())),
                }),
            }),
        };
        let wire = original.encode_to_vec();
        let Inbound::Forward(SessionRequest::PublishDataTrack(request)) = decode_request(
            pb::SignalRequest {
                message: Some(Req::PublishDataTrackRequest(original)),
            },
            &ClientMeta::default(),
            &mut RequestCache::default(),
        ) else {
            panic!("publish must reach room")
        };
        assert_eq!(
            request.description_size,
            wire.len(),
            "the bound must be measured on this message, not on a re-derived one"
        );
    }

    /// The ladder v1.14.1's `:70` was read against: `VERDICT B custom=4084 size=4096 created=true` and
    /// `custom=4085 size=4097 delivered=1[INVALID_REQUEST:...]`. Each row is 12 bytes of encoding overhead
    /// plus the custom string, and 12 is also what distinguishes the sub-message from the `SignalRequest`
    /// wrapper (which would add the tag-19 header and land on 4099 for the same input).
    #[test]
    fn the_carried_size_matches_the_oracle_rows_at_the_description_bound() {
        for (custom, oracle_size) in [
            (1, 11),
            (2000, 2012),
            (4083, 4095),
            (4084, 4096),
            (4085, 4097),
            (5000, 5012),
        ] {
            let original = pb::PublishDataTrackRequest {
                pub_handle: 1,
                name: "ok".into(),
                frame_encoding: Some(pb::DataTrackFrameEncoding {
                    value: Some(pb::data_track_frame_encoding::Value::Custom(
                        "x".repeat(custom),
                    )),
                }),
                ..Default::default()
            };
            let Inbound::Forward(SessionRequest::PublishDataTrack(request)) = decode_request(
                pb::SignalRequest {
                    message: Some(Req::PublishDataTrackRequest(original)),
                },
                &ClientMeta::default(),
                &mut RequestCache::default(),
            ) else {
                panic!("publish must reach room")
            };
            assert_eq!(
                request.description_size, oracle_size,
                "custom={custom}: pinned Go reports size={oracle_size} for this request"
            );
        }
    }

    #[test]
    fn sync_state_preserves_missing_data_track_info_as_invalid_resume_inventory() {
        let mut cache = RequestCache::default();
        let request = pb::SignalRequest {
            message: Some(Req::SyncState(pb::SyncState {
                publish_data_tracks: vec![
                    pb::PublishDataTrackResponse { info: None },
                    pb::PublishDataTrackResponse {
                        info: Some(pb::DataTrackInfo {
                            sid: "DTR_known".into(),
                            ..Default::default()
                        }),
                    },
                ],
                ..Default::default()
            })),
        };
        let Inbound::Forward(SessionRequest::SyncState(state)) =
            decode_request(request, &ClientMeta::default(), &mut cache)
        else {
            panic!("sync must reach room")
        };
        assert_eq!(
            state.publish_data_tracks,
            vec![TrackSid::from(""), TrackSid::from("DTR_known")]
        );
    }
}

pub(super) fn blob_key_from_proto(key: &pb::DataBlobKey) -> DataBlobKey {
    match key.key.as_ref() {
        None => DataBlobKey::unset(),
        Some(pb::data_blob_key::Key::Generic(value)) => DataBlobKey::generic(value.clone()),
        Some(pb::data_blob_key::Key::SchemaId(schema)) => {
            DataBlobKey::schema(convert::data_track_schema_from_proto(schema))
        }
    }
}
fn blob_key_to_proto(key: &DataBlobKey) -> pb::DataBlobKey {
    pb::DataBlobKey {
        key: match &key.value {
            DataBlobKeyValue::Unset => None,
            DataBlobKeyValue::Generic(value) => {
                Some(pb::data_blob_key::Key::Generic(value.clone()))
            }
            DataBlobKeyValue::Schema(schema) => Some(pb::data_blob_key::Key::SchemaId(
                convert::data_track_schema_to_proto(schema),
            )),
        },
    }
}
fn blob_from_proto(blob: &pb::DataBlob) -> DataBlob {
    DataBlob {
        key: blob.key.as_ref().map(blob_key_from_proto),
        contents: blob.contents.clone(),
        wire: None,
    }
}

#[cfg(test)]
mod participant_blob_tests {
    use super::*;
    use prost::Message;
    #[test]
    fn blob_known_schema_presence_and_request_ids_reach_engine_and_real_response_variants() {
        let mut cache = RequestCache::default();
        let key = pb::DataBlobKey {
            key: Some(pb::data_blob_key::Key::SchemaId(pb::DataTrackSchemaId {
                name: "schema".into(),
                encoding: Some(pb::DataTrackSchemaEncoding {
                    value: Some(pb::data_track_schema_encoding::Value::WellKnown(934)),
                }),
            })),
        };
        let original = pb::DataBlob {
            key: Some(key.clone()),
            contents: vec![0, 255, 1],
        };
        let Inbound::Forward(SessionRequest::StoreDataBlob {
            request_id: 71,
            blob: Some(blob),
        }) = decode_request(
            pb::SignalRequest {
                message: Some(Req::StoreDataBlobRequest(pb::StoreDataBlobRequest {
                    request_id: 71,
                    blob: Some(original.clone()),
                })),
            },
            &ClientMeta::default(),
            &mut cache,
        )
        else {
            panic!("must forward store, not Unsupported")
        };
        let client = ClientMeta::default();
        let reply = encode_signal(
            SignalEvent::DataBlobRetrieved {
                request_id: 72,
                blob,
            },
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        assert!(
            matches!(reply.message, Some(Resp::GetDataBlobResponse(pb::GetDataBlobResponse { request_id: 72, blob: Some(actual) })) if actual == original)
        );
        let Inbound::Forward(SessionRequest::GetDataBlob {
            request_id: 73,
            participant_identity,
            key: Some(actual),
        }) = decode_request(
            pb::SignalRequest {
                message: Some(Req::GetDataBlobRequest(pb::GetDataBlobRequest {
                    request_id: 73,
                    participant_identity: "publisher".into(),
                    key: Some(key.clone()),
                })),
            },
            &ClientMeta::default(),
            &mut cache,
        )
        else {
            panic!("must forward get")
        };
        assert_eq!(participant_identity, Identity("publisher".into()));
        let reply = encode_signal(
            SignalEvent::DataBlobStored {
                request_id: 74,
                key: actual,
            },
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        assert!(
            matches!(reply.message, Some(Resp::StoreDataBlobResponse(pb::StoreDataBlobResponse { request_id: 74, key: Some(actual) })) if actual == key)
        );
    }

    #[test]
    fn owner_metadata_failure_encodes_actual_update_without_a_cache_token() {
        let original = pb::UpdateParticipantMetadata {
            request_id: 0,
            name: String::new(),
            metadata: "rejected-metadata".into(),
            attributes: [("x".into(), "é".into()), ("deleted".into(), String::new())].into(),
        };
        let mut cache = RequestCache::default();
        let client = ClientMeta::default();
        let reply = encode_signal(
            SignalEvent::OwnedMetadataRequestResponse {
                request: Box::new(rtc_core::session::MetadataRequestEcho {
                    request_id: original.request_id,
                    name: original.name.clone(),
                    metadata: original.metadata.clone(),
                    attributes: original.attributes.clone().into_iter().collect(),
                }),
                outcome: RequestOutcome::LimitExceeded,
                message: "exceeds name length limit".into(),
            },
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        let decoded = pb::SignalResponse::decode(reply.encode_to_vec().as_slice()).unwrap();
        let Some(Resp::RequestResponse(actual)) = decoded.message else {
            panic!("real request response");
        };
        assert_eq!(actual.request_id, 0);
        assert_eq!(
            actual.reason,
            pb::request_response::Reason::LimitExceeded as i32
        );
        assert_eq!(actual.message, "exceeds name length limit");
        assert_eq!(
            actual.request,
            Some(pb::request_response::Request::UpdateMetadata(original))
        );
    }
}

#[cfg(test)]
mod ping_req_functional_regression {
    use super::*;

    #[test]
    fn ping_request_preserves_echo_and_delivers_only_positive_uint32_rtt() {
        for (rtt, expected) in [
            (-1, None),
            (0, None),
            (95, Some(95)),
            (i64::MAX, Some(u32::MAX)),
            (4294967296, Some(0)),
            (4294967297, Some(1)),
        ] {
            let mut cache = RequestCache::default();
            let inbound = decode_request(
                pb::SignalRequest {
                    message: Some(Req::PingReq(pb::Ping {
                        timestamp: 1234,
                        rtt,
                    })),
                },
                &ClientMeta::default(),
                &mut cache,
            );
            let response = match (expected, inbound) {
                (None, Inbound::ForwardAndReply(request, response)) => {
                    assert!(matches!(*request, SessionRequest::SignalActivity));
                    response
                }
                (Some(expected), Inbound::ForwardAndReply(request, response)) => {
                    assert!(
                        matches!(*request, SessionRequest::SignalRtt(actual) if actual == expected)
                    );
                    response
                }
                _ => panic!("positive RTT alone is forwarded; every ping still receives pong"),
            };
            assert!(matches!(
                response.message,
                Some(Resp::PongResp(pb::Pong {
                    last_ping_timestamp: 1234,
                    ..
                }))
            ));
        }
    }
}

#[cfg(test)]
mod rtt_original_conversion_observer {
    use super::*;

    #[test]
    #[ignore = "requires independently executed Go8 uint32 conversion observations"]
    fn actual_original_go8_positive_rtt_conversion() {
        let data =
            std::fs::read(std::env::var_os("RTT_CAST_GO_RESULTS").expect("actual Go8 output"))
                .unwrap();
        let rows: Vec<serde_json::Value> = data
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let inputs = [-1, 0, 1, 95, 4294967295, 4294967296, 4294967297, i64::MAX];
        assert_eq!(rows.len(), inputs.len());
        for (row, input) in rows.into_iter().zip(inputs) {
            assert_eq!(row["input"].as_i64(), Some(input));
            let req = pb::SignalRequest {
                message: Some(Req::PingReq(pb::Ping {
                    timestamp: 4567,
                    rtt: input,
                })),
            };
            let mut cache = RequestCache::default();
            let response = match (
                row["forward"].as_bool().unwrap(),
                decode_request(req, &ClientMeta::default(), &mut cache),
            ) {
                (false, Inbound::ForwardAndReply(request, response)) => {
                    assert!(matches!(*request, SessionRequest::SignalActivity));
                    response
                }
                (true, Inbound::ForwardAndReply(request, response)) => {
                    let SessionRequest::SignalRtt(actual) = *request else {
                        panic!("original handler forwards RTT")
                    };
                    assert_eq!(u64::from(actual), row["converted"].as_u64().unwrap());
                    response
                }
                _ => panic!("actual original Go conversion/forwarding difference"),
            };
            assert!(matches!(
                response.message,
                Some(Resp::PongResp(pb::Pong {
                    last_ping_timestamp: 4567,
                    ..
                }))
            ));
        }
    }

    #[test]
    fn subscribed_audio_codec_update_sends_bare_lower_case_codec_names() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let event = SignalEvent::SubscribedAudioCodec {
            track_sid: TrackSid::from("TR_audio"),
            codecs: vec![
                SubscribedAudioCodec {
                    codec: "audio/PCMU".into(),
                    enabled: true,
                },
                SubscribedAudioCodec {
                    codec: "audio/red".into(),
                    enabled: false,
                },
            ],
        };
        let reply = encode_signal(event, &EncodeCtx { client: &client }, &mut cache).unwrap();
        let Some(Resp::SubscribedAudioCodecUpdate(update)) = reply.message else {
            panic!("audio codec update expected")
        };
        assert_eq!(update.track_sid, "TR_audio");
        assert_eq!(
            update.subscribed_audio_codecs,
            vec![
                pb::SubscribedAudioCodec {
                    codec: "pcmu".into(),
                    enabled: true,
                },
                pb::SubscribedAudioCodec {
                    codec: "red".into(),
                    enabled: false,
                },
            ],
            "Go trims the exact `audio/` prefix then lower-cases (participant.go:2967-2970)"
        );
    }

    #[test]
    fn an_empty_subscribed_audio_codec_list_encodes_the_empty_message() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let reply = encode_signal(
            SignalEvent::SubscribedAudioCodec {
                track_sid: TrackSid::from("TR_audio"),
                codecs: vec![],
            },
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .unwrap();
        // The builder has no filter of its own: upstream returns before it ever
        // reaches here (participant.go:2963), so this input only exists if a
        // caller bypassed that gate. Encoding it verbatim keeps the gate in one
        // place, and the router leg `an_empty_demand_writes_no_signal_message`
        // is where the suppression is proven.
        let Some(Resp::SubscribedAudioCodecUpdate(update)) = reply.message else {
            panic!("audio codec update expected")
        };
        assert!(update.subscribed_audio_codecs.is_empty());
    }
}

#[cfg(test)]
mod subscribed_audio_codec_tests {
    use super::*;

    // Ground truth: pkg/rtc/participant.go:2955-2981 builds
    // SubscribedAudioCodecUpdate{TrackSid, SubscribedAudioCodecs} and
    // participant_signal.go:389 writes it as SignalResponse_SubscribedAudioCodecUpdate.
    #[test]
    fn subscribed_audio_codecs_encode_on_their_own_signal() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let ev = SignalEvent::SubscribedAudioCodec {
            track_sid: TrackSid("TR_a".into()),
            codecs: vec![
                SubscribedAudioCodec {
                    codec: "opus".into(),
                    enabled: true,
                },
                SubscribedAudioCodec {
                    codec: "pcmu".into(),
                    enabled: false,
                },
            ],
        };
        match encode_signal(ev, &EncodeCtx { client: &client }, &mut cache).and_then(|r| r.message)
        {
            Some(Resp::SubscribedAudioCodecUpdate(u)) => {
                assert_eq!(u.track_sid, "TR_a");
                assert_eq!(
                    u.subscribed_audio_codecs,
                    vec![
                        pb::SubscribedAudioCodec {
                            codec: "opus".into(),
                            enabled: true,
                        },
                        pb::SubscribedAudioCodec {
                            codec: "pcmu".into(),
                            enabled: false,
                        },
                    ]
                );
            }
            other => panic!("expected subscribed audio codec update, got {other:?}"),
        }
    }

    // The video path (SubscribedQualityUpdate) must keep its own shape: the audio
    // list is not merged into `SubscribedCodec` (livekit_models.proto: SubscribedAudioCodec
    // is a distinct message with codec+enabled only).
    #[test]
    fn video_quality_update_stays_separate_from_audio_codecs() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let ev = SignalEvent::SubscribedQuality {
            track_sid: TrackSid("TR_v".into()),
            codecs: vec![SubscribedCodec {
                codec: "vp8".into(),
                qualities: vec![SubscribedQuality {
                    quality: VideoQuality::High,
                    enabled: true,
                }],
            }],
        };
        match encode_signal(ev, &EncodeCtx { client: &client }, &mut cache).and_then(|r| r.message)
        {
            Some(Resp::SubscribedQualityUpdate(u)) => {
                assert_eq!(u.track_sid, "TR_v");
                assert_eq!(u.subscribed_codecs.len(), 1);
                assert!(u.subscribed_codecs[0].qualities.len() == 1);
            }
            other => panic!("expected subscribed quality update, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod room_moved_tests {
    use super::*;
    use rtc_core::permission::ParticipantPermission;

    fn room(name: &str, sid: &str) -> RoomInfo {
        RoomInfo {
            turn_password: String::new(),
            sid: RoomSid(sid.into()),
            name: RoomName(name.into()),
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

    fn participant(sid: &str, identity: &str) -> ParticipantInfo {
        ParticipantInfo {
            sid: ParticipantSid(sid.into()),
            identity: Identity(identity.into()),
            name: identity.into(),
            state: ParticipantState::Active,
            tracks: vec![],
            data_tracks: vec![],
            metadata: String::new(),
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

    #[test]
    fn replay_disconnect_preserves_absent_permission_on_the_wire() {
        let stub = pb::ParticipantInfo {
            sid: "PA_off".into(),
            identity: "offline".into(),
            version: 7,
            state: pb::participant_info::State::Disconnected as i32,
            ..Default::default()
        };
        let full = pb::ParticipantInfo {
            joined_at_ms: 1_700_000_000_000,
            joined_at: 1_700_000_000,
            permission: Some(pb::ParticipantPermission {
                can_publish: true,
                can_subscribe: true,
                ..Default::default()
            }),
            ..stub.clone()
        };
        let client = ClientMeta::default();
        for expected in [stub, full] {
            let event = SignalEvent::ParticipantUpdate(vec![
                convert::participant_info_from_proto(&expected),
            ]);
            let Some(Resp::Update(update)) =
                encode_signal(event, &EncodeCtx { client: &client }, &mut RequestCache::default())
                    .and_then(|r| r.message)
            else {
                panic!("disconnect must encode as a participant update");
            };
            assert_eq!(update.participants, vec![expected]);
        }
    }

    // Wire shape of livekit.RoomMovedResponse (livekit_rtc.proto:496-503). No
    // production engine producer exists: the pinned Go server never constructs
    // the message (participant.go:4514-4550 moves silently), so this arm keeps
    // the declared response encodable.
    #[test]
    fn room_moved_encodes_full_response_shape() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let info = RoomMovedInfo {
            room: room("next", "RM_next"),
            token: "tok-2".into(),
            participant: participant("PA_a", "alice"),
            other_participants: vec![participant("PA_b", "bob")],
        };
        match encode_signal(
            SignalEvent::RoomMoved(Box::new(info)),
            &EncodeCtx { client: &client },
            &mut cache,
        )
        .and_then(|r| r.message)
        {
            Some(Resp::RoomMoved(m)) => {
                assert_eq!(m.room.as_ref().unwrap().sid, "RM_next");
                assert_eq!(m.room.as_ref().unwrap().name, "next");
                assert_eq!(m.token, "tok-2");
                assert_eq!(m.participant.as_ref().unwrap().identity, "alice");
                assert_eq!(m.other_participants.len(), 1);
                assert_eq!(m.other_participants[0].identity, "bob");
            }
            other => panic!("expected room moved response, got {other:?}"),
        }
    }

    fn stamped(p: &mut ParticipantInfo) -> ParticipantInfo {
        for (key, value) in [
            ("lk.rtc.joinRequestTime", "1700000000123"),
            ("lk.agent_name", "agent"),
            ("plain", "value"),
        ] {
            p.attributes.insert(key.into(), value.into());
        }
        p.clone()
    }

    fn sorted(keys: impl Iterator<Item = String>) -> Vec<String> {
        let mut keys = keys.collect::<Vec<_>>();
        keys.sort();
        keys
    }

    /// Go filters the `lk.rtc.` pool at its send sites (`participant_signal.go:134-152`), never inside
    /// the shared projection, so a RoomService read still reports the join stamp that no client may see.
    #[test]
    fn server_attributes_stop_at_the_client_boundary() {
        let client = ClientMeta::default();
        let mut cache = RequestCache::default();
        let alice = stamped(&mut participant("PA_a", "alice"));
        let ctx = EncodeCtx { client: &client };
        let Some(Resp::Update(update)) = encode_signal(
            SignalEvent::ParticipantUpdate(vec![alice.clone()]),
            &ctx,
            &mut cache,
        )
        .and_then(|r| r.message) else {
            panic!("participant update must encode")
        };
        assert_eq!(
            sorted(update.participants[0].attributes.keys().cloned()),
            ["lk.agent_name", "plain"],
            "older clients read any attribute as a change, so the server pool is withheld"
        );

        let info = RoomMovedInfo {
            room: room("next", "RM_next"),
            token: "tok-2".into(),
            participant: alice.clone(),
            other_participants: vec![stamped(&mut participant("PA_b", "bob"))],
        };
        let Some(Resp::RoomMoved(moved)) =
            encode_signal(SignalEvent::RoomMoved(Box::new(info)), &ctx, &mut cache)
                .and_then(|r| r.message)
        else {
            panic!("room moved must encode")
        };
        for row in moved
            .participant
            .iter()
            .chain(moved.other_participants.iter())
        {
            assert_eq!(
                sorted(row.attributes.keys().cloned()),
                ["lk.agent_name", "plain"]
            );
        }

        assert_eq!(
            sorted(
                convert::participant_info_to_proto(&alice)
                    .attributes
                    .keys()
                    .cloned()
            ),
            ["lk.agent_name", "lk.rtc.joinRequestTime", "plain"],
        );
    }
}

#[cfg(test)]
mod unsupported_refusal_tests {
    use super::*;
    use pb::request_response::Request as Echo;

    // Helper contract: cache the echo so the later RequestResponse can carry the
    // original request back, and forward Unsupported with no request id.
    #[test]
    fn refusal_caches_echo_and_forwards_unsupported() {
        let mut cache = RequestCache::default();
        let echo = Echo::Trickle(pb::TrickleRequest {
            candidate_init: "{}".into(),
            target: 0,
            r#final: false,
        });
        let inbound = unsupported_refusal("trickle relay", echo, &mut cache);
        let Inbound::Forward(SessionRequest::Unsupported {
            token,
            request_id,
            what,
        }) = inbound
        else {
            panic!("refusal must forward Unsupported")
        };
        assert_eq!(request_id, 0);
        assert_eq!(what, "trickle relay");
        assert_ne!(token, 0);
        // The cached echo is exactly what the RequestResponse encoder will take.
        let taken = cache.take(token);
        assert!(matches!(taken, Some(Echo::Trickle(_))));
        // Second take proves the cache entry is consumed once, like every other
        // token-bearing request.
        assert!(cache.take(token).is_none());
    }
}
