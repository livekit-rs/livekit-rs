//! One signal WebSocket: frames ⇄ engine session (signaling.md §1.5, §9, §10).

use std::sync::OnceLock;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket};
use futures_util::{SinkExt, StreamExt};
use lk_protocol::livekit as pb;
use pb::signal_response::Message as Resp;
use prost::Message as _;
use prost_reflect::MessageDescriptor;
use rtc_core::permission::Grants;
use rtc_core::session::SignalClaimsSnapshot;
use rtc_core::session::{ClientMeta, JoinInfo, ReconnectInfo, SessionOutput, SignalEvent};
use rtc_runtime::SessionHandle;

use crate::convert;
use crate::signal::encode::{EncodeCtx, Inbound, RequestCache, decode_request, encode_signal};
use crate::signal::ice;
use crate::state::AppState;
use crate::twirp::decode_budget;

/// WS control ping frequency.
const WS_PING_INTERVAL: Duration = Duration::from_secs(10);
/// Token refresh cadence.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);
// WSSignalConnection.writeMessage, pingWorker and CloseWithReason.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const PING_TIMEOUT: Duration = Duration::from_secs(2);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn ping_timer() -> tokio::time::Interval {
    let first = tokio::time::Instant::now() + WS_PING_INTERVAL;
    let mut timer = tokio::time::interval_at(first, WS_PING_INTERVAL);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer
}

/// Go's RTC session worker starts its ticker after the initial refresh.
/// Until the owner supplies claims, a reconnecting socket only knows the
/// incoming JWT, which can predate a permission change.
#[derive(Default)]
pub(crate) struct PeriodicRefresh(Option<tokio::time::Interval>);

impl PeriodicRefresh {
    pub(crate) fn observe(&mut self, event: &SignalEvent) {
        if matches!(event, SignalEvent::ClaimsChanged(_)) {
            self.arm();
        }
    }

    fn arm(&mut self) {
        self.0.get_or_insert_with(|| {
            let first = tokio::time::Instant::now() + REFRESH_INTERVAL;
            let mut ticker = tokio::time::interval_at(first, REFRESH_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker
        });
    }

    pub(crate) async fn tick(&mut self) {
        match &mut self.0 {
            Some(ticker) => {
                ticker.tick().await;
            }
            None => std::future::pending().await,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn periodic_refresh_waits_for_owner_and_skips_missed_ticks() {
    use futures_util::FutureExt;
    let mut refresh = PeriodicRefresh::default();
    assert!(refresh.tick().now_or_never().is_none());
    refresh.arm();
    tokio::time::advance(REFRESH_INTERVAL / 2).await;
    refresh.arm();
    assert!(refresh.tick().now_or_never().is_none());
    tokio::time::advance(REFRESH_INTERVAL / 2).await;
    assert!(refresh.tick().now_or_never().is_some());
    tokio::time::advance(REFRESH_INTERVAL * 3).await;
    assert!(refresh.tick().now_or_never().is_some());
    assert!(refresh.tick().now_or_never().is_none());
}

pub struct SessionCtx {
    pub state: AppState,
    pub grants: Grants,
    pub client: ClientMeta,
    pub cache: RequestCache,
}

/// Encoding chosen by the client: binary protobuf until a text frame arrives.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Binary,
    Json,
}

/// Follow actual wrapped error causes; only a typed message-size failure
/// authorizes Gorilla's MessageTooBig close, never a text-matched diagnostic.
pub(crate) fn capacity_message_too_long(error: &axum::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    for _ in 0..16 {
        let Some(error) = current else { return false };
        if matches!(
            error.downcast_ref::<tungstenite::Error>(),
            Some(tungstenite::Error::Capacity(
                tungstenite::error::CapacityError::MessageTooLong { .. }
            ))
        ) {
            return true;
        }
        current = error.source();
    }
    false
}

/// Decoder failures on compressed payloads are separate from the wire cap:
/// fixed wsprotocol.go's decoded LimitReader returns a normal protocol close.
pub(crate) fn invalid_compressed_frame(error: &axum::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    for _ in 0..16 {
        let Some(error) = current else {
            return false;
        };
        if matches!(
            error.downcast_ref::<tungstenite::Error>(),
            Some(
                tungstenite::Error::Capacity(
                    tungstenite::error::CapacityError::DecompressedMessageTooLong { .. }
                ) | tungstenite::Error::Protocol(
                    tungstenite::error::ProtocolError::InvalidCompression
                )
            )
        ) {
            return true;
        }
        current = error.source();
    }
    false
}

/// Preserve the close written by Gorilla for invalid RTC headers, or the
/// normal close written by LiveKit when Gorilla returns a signed length error.
pub(crate) fn protocol_close(error: &axum::Error) -> Option<CloseFrame> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    for _ in 0..16 {
        let error = current?;
        if let Some(tungstenite::Error::Protocol(protocol)) =
            error.downcast_ref::<tungstenite::Error>()
        {
            use tungstenite::error::ProtocolError;
            match protocol {
                ProtocolError::LivekitRtcProtocolViolation(reason) => {
                    return Some(CloseFrame {
                        code: 1002,
                        reason: Utf8Bytes::from(reason.as_str()),
                    });
                }
                ProtocolError::LivekitRtcReadLengthOverflow => {
                    return Some(CloseFrame {
                        code: 1000,
                        reason: Utf8Bytes::default(),
                    });
                }
                _ => {}
            }
        }
        current = error.source();
    }
    None
}

fn encode_frame(resp: &pb::SignalResponse, mode: Mode) -> Option<Message> {
    match mode {
        Mode::Binary => Some(Message::Binary(resp.encode_to_vec().into())),
        Mode::Json => serde_json::to_string(resp)
            .ok()
            .map(|s| Message::Text(Utf8Bytes::from(s))),
    }
}

pub(crate) fn decode_binary_request(
    bytes: &[u8],
) -> Result<pb::SignalRequest, lk_protocol::wire::WireError> {
    lk_protocol::wire::decode(bytes)
}

pub(crate) fn decode_text_request(text: &str) -> Result<pb::SignalRequest, serde_json::Error> {
    lk_protocol::json::decode_frame(text.as_bytes())
}

/// `livekit.SignalRequest` from the pinned pool, the descriptor Go walks
/// (`wsprotocol.go:130` passes `msg.ProtoReflect().Descriptor()`).
fn signal_request_descriptor() -> Option<&'static MessageDescriptor> {
    static DESC: OnceLock<Option<MessageDescriptor>> = OnceLock::new();
    DESC.get_or_init(|| {
        lk_protocol::json::descriptor_pool().get_message_by_name("livekit.SignalRequest")
    })
    .as_ref()
}

/// Go prices every websocket signal message before decoding it
/// (`wsprotocol.go:130` binary, `:137` text), with the budget sized from
/// `conf.Limit.SignalMessageSizeLimit` (`rtcservice.go:525` → `NewWSSignalConnection`). An over-budget
/// frame takes the same exit as an undecodable one: the read loop returns
/// (`rtcservice.go:658-666`) and the deferred cleanup closes with `CloseWithReason("")` (`:492`), which
/// the client sees as close 1000 with an empty reason — measured on the sealed binary against a
/// deliberately garbled frame, which is byte-identical, so this reuses the `invalid_frame` path rather
/// than inventing a third termination.
///
/// `utils.DecodeBudget` sizes a non-positive limit from the 2 MiB default, and `nonzero_usize` already
/// collapses a non-positive config value to `None`, so `unwrap_or(0)` reaches the same budget.
pub(crate) fn signal_frame_over_budget(limit: Option<usize>, json: bool, body: &[u8]) -> bool {
    // apibudget.go:37-41: without a descriptor the guard stays silent and the codec reports the decode
    // error, which is what an unknown-message stream does in Go too.
    let Some(input) = signal_request_descriptor() else {
        return false;
    };
    decode_budget::exceeded(
        input,
        json,
        body,
        limit.unwrap_or(0) as u64,
    )
}

impl SessionCtx {
    /// Compose the actual binary Blob response from its source provenance.
    fn compose_frame(
        &mut self,
        ev: SignalEvent,
        sid: &rtc_core::ids::ParticipantSid,
        mode: Mode,
    ) -> Option<Message> {
        let raw = if mode == Mode::Binary {
            super::blob::response_wire(&ev)
        } else {
            None
        };
        let response = self.compose(ev, sid)?;
        raw.map(|wire| Message::Binary(wire.into()))
            .or_else(|| encode_frame(&response, mode))
    }

    pub(crate) fn compose_wire(
        &mut self,
        event: SignalEvent,
        sid: &rtc_core::ids::ParticipantSid,
    ) -> Option<Vec<u8>> {
        let raw = super::blob::response_wire(&event);
        let response = self.compose(event, sid)?;
        Some(raw.unwrap_or_else(|| response.encode_to_vec()))
    }
    /// Compose Join/Reconnect/refresh-token responses; everything else goes
    /// through [`encode_signal`].
    pub fn compose(
        &mut self,
        ev: SignalEvent,
        sid: &rtc_core::ids::ParticipantSid,
    ) -> Option<pb::SignalResponse> {
        let m = match ev {
            SignalEvent::Join(info) => Resp::Join(self.join_response(*info, sid)),
            SignalEvent::Reconnect(info) => Resp::Reconnect(self.reconnect_response(info, sid)),
            SignalEvent::ClaimsChanged(info) => Resp::RefreshToken(self.refresh_token(&info)?),
            other => {
                let ctx = EncodeCtx {
                    client: &self.client,
                };
                return encode_signal(other, &ctx, &mut self.cache);
            }
        };
        Some(pb::SignalResponse { message: Some(m) })
    }

    fn join_response(
        &self,
        info: JoinInfo,
        sid: &rtc_core::ids::ParticipantSid,
    ) -> pb::JoinResponse {
        let cfg = &self.state.config;
        pb::JoinResponse {
            room: Some(convert::room_info_to_proto(&info.room)),
            participant: Some(convert::client_participant_info(&info.participant)),
            other_participants: info
                .other_participants
                .iter()
                .map(convert::client_participant_info)
                .collect(),
            server_version: ice::COMPAT_SERVER_VERSION.to_string(),
            ice_servers: ice::ice_servers_for_preference(
                &self.state,
                sid,
                info.room.name.as_str(),
                info.participant.identity.as_str(),
                info.ice_preference == rtc_core::transport_fallback::IcePreference::Tls,
            ),
            subscriber_primary: info.subscriber_primary,
            alternative_url: String::new(),
            client_configuration: ice::client_configuration(
                &self.client,
                info.ice_preference == rtc_core::transport_fallback::IcePreference::Tls,
            ),
            server_region: cfg.region.clone(),
            ping_timeout: info.ping_timeout_s,
            ping_interval: info.ping_interval_s,
            server_info: Some(ice::server_info(cfg)),
            sif_trailer: info.sif_trailer,
            enabled_publish_codecs: info
                .enabled_publish_codecs
                .iter()
                .map(convert::codec_spec_to_proto)
                .collect(),
            fast_publish: info.fast_publish,
        }
    }

    fn reconnect_response(
        &self,
        info: ReconnectInfo,
        sid: &rtc_core::ids::ParticipantSid,
    ) -> pb::ReconnectResponse {
        pb::ReconnectResponse {
            ice_servers: ice::ice_servers_for_preference(
                &self.state,
                sid,
                info.room.as_str(),
                info.identity.as_str(),
                info.ice_preference == rtc_core::transport_fallback::IcePreference::Tls,
            ),
            client_configuration: ice::client_configuration(
                &self.client,
                info.ice_preference == rtc_core::transport_fallback::IcePreference::Tls,
            ),
            server_info: Some(ice::server_info(&self.state.config)),
            last_message_seq: info.last_message_seq,
        }
    }

    /// Refresh token with current claims (`roommanager.go:1196-1231`).
    pub(crate) fn refresh_token(&mut self, info: &SignalClaimsSnapshot) -> Option<String> {
        // Resume replaces the signal socket while Go refreshToken still reads
        // the original participant's APIKey, TokenExpiresAt and ClaimGrants.
        self.grants.api_key.clone_from(&info.api_key);
        self.grants.expires_at = info.expires_at;
        self.grants.room_preset.clone_from(&info.room_preset);
        self.grants.room_config.clone_from(&info.room_config);
        self.grants.identity.clone_from(&info.identity.0);
        self.grants.kind = info.kind;
        self.grants.name = info.name.clone();
        self.grants.metadata = info.metadata.clone();
        self.grants.attributes = info.attributes.clone();
        // The owner already preserves optional values on metadata/noop changes
        // and materializes them only when SetPermission actually changes state.
        self.grants.video = info.video.clone();
        self.mint_current_token()
    }

    pub(crate) fn mint_current_token(&self) -> Option<String> {
        match self.state.tokens.refresh_token(&self.grants) {
            Ok(t) => Some(t),
            Err(e) => {
                tracing::warn!(error = %e, "could not mint refresh token");
                None
            }
        }
    }
}

/// Drive one upgraded socket until either side ends. `first` is the session's
/// first output (Join, Reconnect or Leave), already received before upgrading.
pub(super) async fn run(
    socket: WebSocket,
    mut handle: SessionHandle,
    first: SessionOutput,
    mut ctx: SessionCtx,
    timer: super::JoinTimer,
) {
    let manager = ctx.state.manager.clone();
    let sid = handle.participant_sid.clone();
    let admission_state = ctx.state.clone();
    let admission_room = ctx.grants.video.room.clone();
    let admission_identity = handle.identity.clone();
    let admission_sid = sid.clone();
    let admission = async {
        if admission_state.room_control.is_some() {
            admission_state
                .routing_events
                .wait_participant_admitted(&admission_room, &admission_identity.0, &admission_sid.0)
                .await
        } else {
            Ok(())
        }
    };
    tokio::pin!(admission);
    let mut input_admitted = admission_state.room_control.is_none();
    let mut pending_frame = None;
    let (mut tx, mut rx) = socket.split();
    let mut mode = Mode::Binary;
    let mut refresh = PeriodicRefresh::default();

    let mut ping = ping_timer();

    // Write the first message before reading anything.
    let mut closing = false;
    let mut invalid_frame = false;
    let mut request_sink_closed = false;
    let mut message_too_large = false;
    let mut protocol_error_close = None;
    match first {
        SessionOutput::Signal(ev) => {
            refresh.observe(&ev);
            if let Some(frame) = ctx.compose_frame(ev, &sid, mode) {
                if send_initial(&manager, &mut tx, frame).await.is_err() {
                    return;
                }
                timer.finish(&manager);
            }
        }
        SessionOutput::Close => closing = true,
    }

    while !closing {
        tokio::select! {
            out = handle.output.recv() => {
                match out {
                    Some(SessionOutput::Signal(ev)) => {
                        refresh.observe(&ev);
                        let Some(frame) = ctx.compose_frame(ev, &sid, mode) else { continue };
                        if send(&manager, &mut tx, frame).await.is_err() {
                            break;
                        }
                    }
                    Some(SessionOutput::Close) | None => closing = true,
                }
            }
            admitted = &mut admission, if !input_admitted => {
                if let Err(error) = admitted {
                    tracing::warn!(code=%error.code, "initial signal participant admission failed");
                    break;
                }
                input_admitted = true;
            }
            frame = async {
                if input_admitted && pending_frame.is_some() { pending_frame.take() }
                else { rx.next().await }
            }, if input_admitted || pending_frame.is_none() => {
                let Some(frame) = frame else { break };
                if !input_admitted && matches!(&frame, Ok(Message::Binary(_) | Message::Text(_))) {
                    pending_frame = Some(frame);
                    continue;
                }
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(error) => {
                        message_too_large = capacity_message_too_long(&error);
                        invalid_frame=invalid_compressed_frame(&error);
                        protocol_error_close = protocol_close(&error);
                        break;
                    }
                };
                let received_bytes = application_frame_len(&frame);
                let mut publish_wire = None;
                let (request, raw_request) = match frame {
                    Message::Binary(b) => {
                        mode = Mode::Binary;
                        if signal_frame_over_budget(ctx.state.config.limits.signal_message_size_limit, false, &b) {
                            invalid_frame = true;
                            break;
                        }
                        match decode_binary_request(b.as_ref()) {
                            Ok(r) => {
                                let keep = matches!(&r.message, Some(pb::signal_request::Message::StoreDataBlobRequest(_) | pb::signal_request::Message::GetDataBlobRequest(_)));
                                if matches!(&r.message, Some(pb::signal_request::Message::PublishDataTrackRequest(_) | pb::signal_request::Message::AddTrack(_))) {
                                    publish_wire = Some(b.clone());
                                }
                                (r, keep.then_some(b))
                            },
                            Err(_) => { invalid_frame = true; break; }, // source normal close on undecodable frame
                        }
                    }
                    Message::Text(t) => {
                        mode = Mode::Json;
                        if signal_frame_over_budget(ctx.state.config.limits.signal_message_size_limit, true, t.as_bytes()) {
                            invalid_frame = true;
                            break;
                        }
                        match decode_text_request(t.as_str()) {
                            Ok(r) => (r, None),
                            Err(_) => { invalid_frame = true; break; },
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(_) | Message::Pong(_) => continue,
                };
                // Count the original JSON/protobuf application payload only
                // after successful public decoder acceptance, before forwarding.
                manager.record_signaling(received_bytes.unwrap(), false);
                let inbound = if let Some(raw) = raw_request.as_deref() {
                    match super::blob::decode_request(raw) {
                        Ok(value) => value,
                        Err(_) => { invalid_frame = true; break; }
                    }
                } else { decode_request(request, &ctx.client, &mut ctx.cache) };
                let mut inbound = inbound;
                if let Some(raw) = publish_wire
                    && super::publish_size::account(&mut inbound, &raw).is_err()
                {
                    invalid_frame = true;
                    break;
                }
                match inbound {
                    Inbound::Forward(req) => {
                        if !handle.send(req).await {
                            request_sink_closed = true;
                            break;
                        }
                    }
                    Inbound::Reply(resp) => {
                        if let Some(frame) = encode_frame(&resp, mode)
                            && send(&manager, &mut tx, frame).await.is_err() {
                                break;
                            }
                    }
                    Inbound::ForwardAndReply(req, resp) => {
                        // rtcservice.go forwards even if the local pong write
                        // failed; only then does this session finish closing.
                        if !reply_then_forward(async {
                            match encode_frame(&resp, mode) {
                                Some(frame) => send(&manager, &mut tx, frame).await.is_ok(),
                                None => true,
                            }
                        }, async {
                            request_sink_closed = !handle.send(*req).await;
                            !request_sink_closed
                        }).await { break; }
                    }
                    Inbound::Ignore => {}
                }
            }
            _ = ping.tick() => {
                if send(&manager, &mut tx, Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            _ = refresh.tick() => {
                if let Some(token) = ctx.mint_current_token() {
                        let resp = pb::SignalResponse { message: Some(Resp::RefreshToken(token)) };
                        if let Some(frame) = encode_frame(&resp, mode)
                            && send(&manager, &mut tx, frame).await.is_err() {
                                break;
                            }
                    }
            }
        }
    }

    // A failed request can race a final Leave. End only the request side
    // first. Never wait for more application frames after a peer close.
    if closing || invalid_frame || request_sink_closed {
        let mut output = handle.into_pending_responses();
        drain_responses(&manager, &mut tx, &mut output, |out| match out {
            SessionOutput::Signal(event) => Ok(ctx.compose_frame(event, &sid, mode)),
            SessionOutput::Close => Err(()),
        })
        .await;
        closing = true;
    } else {
        drop(handle);
    }
    // rtcservice.go447–472 always CloseWithReason("") after a decoder error.
    // Keep core-output draining above distinct from parser-error termination.
    let close = (closing || invalid_frame || message_too_large || protocol_error_close.is_some())
        .then(|| {
            protocol_error_close.unwrap_or_else(|| CloseFrame {
                code: if message_too_large { 1009 } else { 1000 },
                reason: Utf8Bytes::from_static(""),
            })
        });
    finish_socket(&mut tx, close).await;
}

pub(super) fn application_frame_len(frame: &Message) -> Option<usize> {
    match frame {
        Message::Binary(value) => Some(value.len()),
        Message::Text(value) => Some(value.len()),
        _ => None,
    }
}

/// Match rtcservice.go's responseFlushTimeout and responsePumpDoneTimeout.
/// A write already started can finish after the read cutoff, but a stalled
/// socket cannot extend the whole drain past the outer deadline.
pub(super) async fn drain_responses<T, S>(
    manager: &rtc_runtime::RoomManager,
    tx: &mut S,
    output: &mut tokio::sync::mpsc::Receiver<T>,
    mut encode: impl FnMut(T) -> Result<Option<Message>, ()>,
) where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + 'static,
{
    const FLUSH: Duration = Duration::from_millis(250);
    let start = tokio::time::Instant::now();
    let _ = tokio::time::timeout_at(start + FLUSH * 2, async {
        let deadline = tokio::time::sleep_until(start + FLUSH);
        tokio::pin!(deadline);
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut deadline => break,
                next = output.recv() => next,
            };
            let Some(item) = next else { break };
            match encode(item) {
                Ok(Some(frame)) => {
                    if send(manager, tx, frame).await.is_err() {
                        break;
                    }
                }
                Ok(None) => continue,
                Err(()) => break,
            }
        }
    })
    .await;
}

/// A blocked flush must not keep the room session alive after the close
/// deadline. SinkExt::send already flushes an explicit close frame.
pub(super) async fn finish_socket<S>(tx: &mut S, close: Option<CloseFrame>)
where
    S: futures_util::Sink<Message> + Unpin,
{
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
        match close {
            Some(frame) => tx.send(Message::Close(Some(frame))).await,
            None => tx.close().await,
        }
    })
    .await;
}

fn timed_out(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            return io.kind() == std::io::ErrorKind::TimedOut;
        }
        let Some(source) = error.source() else {
            return false;
        };
        error = source;
    }
}

async fn write_frame<S>(tx: &mut S, frame: Message) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + 'static,
{
    let ping = matches!(frame, Message::Ping(_));
    let timeout = match &frame {
        Message::Ping(_) => PING_TIMEOUT,
        Message::Close(_) => CLOSE_TIMEOUT,
        _ => WRITE_TIMEOUT,
    };
    match tokio::time::timeout(timeout, tx.send(frame)).await {
        Ok(Ok(())) => Ok(()),
        // A control ping can time out behind a data write. Let the next
        // application write determine whether the connection is still usable.
        Err(_) if ping => Ok(()),
        Ok(Err(error)) if ping && timed_out(&error) => Ok(()),
        _ => Err(()),
    }
}

pub(super) async fn send_initial<S>(
    manager: &rtc_runtime::RoomManager,
    tx: &mut S,
    frame: Message,
) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + 'static,
{
    send(manager, tx, frame)
        .await
        .inspect_err(|_| manager.record_signal_write_initial_response_failed())
}

pub(super) async fn send<S>(
    manager: &rtc_runtime::RoomManager,
    tx: &mut S,
    frame: Message,
) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + 'static,
{
    let bytes = application_frame_len(&frame);
    write_frame(tx, frame).await?;
    if let Some(bytes) = bytes {
        manager.record_signaling(bytes, true);
    }
    Ok(())
}

#[cfg(test)]
mod signal_decode_budget {
    use super::*;

    fn varint(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let b = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                out.push(b);
                return out;
            }
            out.push(b | 0x80);
        }
    }

    fn tag(field: u64, wt: u64) -> Vec<u8> {
        varint((field << 3) | wt)
    }

    fn signal_desc() -> &'static MessageDescriptor {
        signal_request_descriptor().expect("livekit.SignalRequest is in the pinned pool")
    }

    #[test]
    fn binary_signal_budget_counts_every_field_occurrence() {
        // `utils.DecodeBudget(800)` gives MaxFields = 800/8 = 100. Field 200 is unknown to
        // SignalRequest, so `wire.go` keeps each occurrence as unknown bytes (3 wire bytes: a 2-byte tag
        // plus a 1-byte value) and `tally.count` charges one per occurrence.
        let one = [tag(200, 0), varint(1)].concat();
        let size_limit = 800;
        assert!(
            !decode_budget::exceeded(&signal_desc(), false, &one.repeat(100), size_limit),
            "MaxFields itself is accepted"
        );
        assert!(
            decode_budget::exceeded(&signal_desc(), false, &one.repeat(101), size_limit),
            "one field past MaxFields is refused"
        );
    }

    #[test]
    fn json_signal_budget_counts_list_elements() {
        // `protojson.go:131` charges the object key, then — because "a" is unknown to SignalRequest —
        // `skip` (`protojson.go:344`) counts *every* remaining token, including the closing `]`. So a
        // document with one key and n elements costs n + 2 counts, not n + 1.
        let build = |n: usize| format!("{{\"a\":[{}]}}", vec!["1"; n].join(","));
        let size_limit = 800; // MaxFields = 100
        assert!(
            !decode_budget::exceeded(&signal_desc(), true, build(98).as_bytes(), size_limit),
            "98 elements + key + closing delimiter is exactly MaxFields"
        );
        assert!(
            decode_budget::exceeded(&signal_desc(), true, build(99).as_bytes(), size_limit),
            "the first element past MaxFields is refused"
        );
    }

    #[test]
    fn the_default_budget_leaves_real_signal_frames_alone() {
        // An unset `signal_message_size_limit` still gets Go's 2 MiB budget (MaxFields 262 144), and no
        // ordinary client message comes near it.
        let cases: Vec<(bool, Vec<u8>)> = vec![
            (false, Vec::new()),
            (
                false,
                pb::SignalRequest {
                    message: Some(pb::signal_request::Message::Ping(7)),
                }
                .encode_to_vec(),
            ),
            (
                false,
                pb::SignalRequest {
                    message: Some(pb::signal_request::Message::Offer(pb::SessionDescription {
                        r#type: "offer".into(),
                        sdp: "v=0\r\n".repeat(2000),
                        ..Default::default()
                    })),
                }
                .encode_to_vec(),
            ),
            (true, br#"{"ping":"7"}"#.to_vec()),
            (
                true,
                format!(
                    r#"{{"offer":{{"type":"offer","sdp":"{}"}}}}"#,
                    "v".repeat(400_000)
                )
                .into_bytes(),
            ),
        ];
        for (json, body) in cases {
            assert!(
                !decode_budget::exceeded(&signal_desc(), json, &body, 0),
                "{} frame of {} bytes refused by the default budget",
                if json { "json" } else { "binary" },
                body.len()
            );
        }
    }

    #[test]
    fn a_configured_limit_tightens_the_walk() {
        // `rtcservice.go:525` hands the same limit to both the transport cap and the budget, so lowering
        // it must make a previously-cheap frame refuse-able rather than leaving the guard inert.
        let one = [tag(200, 0), varint(1)].concat();
        assert!(decode_budget::exceeded(
            &signal_desc(),
            false,
            &one.repeat(3),
            16
        ));
        assert!(!decode_budget::exceeded(
            &signal_desc(),
            false,
            &one.repeat(2),
            16
        ));
    }
}

#[cfg(test)]
mod binary_signal_regressions {
    use super::*;
    #[test]
    fn known_wrong_wire_does_not_tear_down_an_otherwise_valid_binary_request() {
        // Offer.sdp#2="v", while Offer.type#1 has a legal unknown varint.
        let wire = [0x0a, 5, 0x12, 1, b'v', 0x08, 7];
        assert!(pb::SignalRequest::decode(wire.as_slice()).is_err());
        let actual = decode_binary_request(&wire).unwrap();
        assert!(
            matches!(actual.message,Some(pb::signal_request::Message::Offer(value)) if value.sdp=="v" && value.r#type.is_empty())
        );
        assert!(decode_binary_request(&[0x0a, 3, 0x12, 1, 0xff]).is_err());
        assert!(decode_binary_request(&[0x0a, 2, 0x12]).is_err());
    }
}

#[cfg(test)]
mod livekit_signal_json_oracle {
    use super::*;
    #[test]
    #[ignore = "requires independently executed fixed Go protojson results"]
    fn actual_fixed_livekit_signal_json() {
        let cases: serde_json::Value = serde_json::from_slice(
            &std::fs::read(std::env::var("SIGNAL_JSON_GO_CASES").expect("actual cases")).unwrap(),
        )
        .unwrap();
        let results = std::fs::read_to_string(
            std::env::var("SIGNAL_JSON_GO_RESULTS").expect("actual Go output"),
        )
        .unwrap();
        let rows: Vec<serde_json::Value> = results
            .lines()
            .filter(|s| !s.is_empty())
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        let cases = cases.as_array().unwrap();
        assert_eq!(cases.len(), 35);
        assert_eq!(rows.len(), 35);
        for (case, expected) in cases.iter().zip(&rows) {
            assert_eq!(case["id"], expected["id"]);
            let actual = decode_text_request(case["json"].as_str().unwrap());
            assert_eq!(
                actual.is_ok(),
                expected["accepted"].as_bool().unwrap(),
                "case {} actual {:?}",
                case["id"],
                actual
            );
            if let Ok(actual) = actual {
                let wire: Vec<u8> = expected["wire"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|n| n.as_u64().unwrap() as u8)
                    .collect();
                let expected = decode_binary_request(&wire).unwrap();
                assert_eq!(actual, expected, "known semantic projection {}", case["id"]);
            }
        }
    }
}

#[cfg(test)]
mod websocket_capacity_error_tests {
    use super::*;
    #[test]
    fn actual_axum_tungstenite_capacity_cause_is_not_other_protocol_or_io_errors() {
        let capacity = axum::Error::new(tungstenite::Error::Capacity(
            tungstenite::error::CapacityError::MessageTooLong {
                size: 1025,
                max_size: 1024,
            },
        ));
        assert!(capacity_message_too_long(&capacity));
        for error in [
            tungstenite::Error::ConnectionClosed,
            tungstenite::Error::Protocol(
                tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
            ),
            tungstenite::Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "fixture EOF",
            )),
            tungstenite::Error::Capacity(tungstenite::error::CapacityError::TooManyHeaders),
        ] {
            assert!(!capacity_message_too_long(&axum::Error::new(error)));
        }
    }
}

#[cfg(test)]
#[path = "session/claims_snapshot_tests.rs"]
mod claims_snapshot_tests;

#[cfg(test)]
#[path = "session/raw_source_tests.rs"]
mod raw_source_tests;

#[cfg(test)]
#[path = "session/add_track_response_tests.rs"]
mod add_track_response_tests;

#[cfg(test)]
#[path = "session/open_source_tests.rs"]
mod open_source_tests;

#[cfg(test)]
#[path = "session/signaling_telemetry_tests.rs"]
mod signaling_telemetry_tests;

#[cfg(test)]
#[path = "session/turn_principal_tests.rs"]
mod turn_principal_tests;

/// Fixed rtcservice.go650-695: attempt local response, then still attempt the
/// original bounded owner sink. A failed response never fakes owner success.
/// The caller retains its existing write timeout, queue and generation fences.
pub(crate) async fn reply_then_forward(
    reply: impl std::future::Future<Output = bool>,
    forward: impl std::future::Future<Output = bool>,
) -> bool {
    let written = reply.await;
    let forwarded = forward.await;
    written && forwarded
}

#[cfg(test)]
mod socket_deadlines {
    use super::*;
    use futures_util::FutureExt;
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn response_drain_delivers_late_leave_and_bounds_a_stalled_write() {
        let (state, net) = crate::test_support::state().await;
        let (sender, mut output) = tokio::sync::mpsc::channel(2);
        let (tx, mut sent) = tokio::sync::mpsc::channel(2);
        let mut sink = Box::pin(futures_util::sink::unfold(tx, |tx, frame| async move {
            tx.try_send(frame).unwrap();
            Ok::<_, std::io::Error>(tx)
        }));
        let leave = pb::SignalResponse {
            message: Some(Resp::Leave(Default::default())),
        }.encode_to_vec();
        let start = Instant::now();
        let encode = |raw: Vec<u8>| Ok(Some(Message::Binary(raw.into())));
        tokio::join!(
            drain_responses(&state.manager, &mut sink, &mut output, encode),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                sender.send(leave.clone()).await.unwrap();
            }
        );
        assert_eq!(start.elapsed(), Duration::from_millis(250));
        assert_eq!(sent.try_recv().unwrap(), Message::Binary(leave.clone().into()));

        sender.send(leave).await.unwrap();
        let mut stalled = Box::pin(futures_util::sink::unfold((), |(), _: Message| {
            std::future::pending::<Result<(), std::io::Error>>()
        }));
        let start = Instant::now();
        drain_responses(&state.manager, &mut stalled, &mut output, encode).await;
        assert_eq!(start.elapsed(), Duration::from_millis(500));
        net.shutdown();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_signal_writes_use_distinct_control_and_data_deadlines() {
        let stalled = || {
            Box::pin(futures_util::sink::unfold((), |(), _: Message| {
                std::future::pending::<Result<(), std::io::Error>>()
            }))
        };
        let (state, net) = crate::test_support::state().await;
        let mut tx = stalled();
        let started = Instant::now();
        assert!(
            write_frame(&mut tx, Message::Ping(Default::default()))
                .await
                .is_ok()
        );
        assert_eq!(started.elapsed(), Duration::from_secs(2));
        let started = Instant::now();
        assert!(
            send_initial(&state.manager, &mut tx, Message::Binary(Default::default()))
                .await
                .is_err()
        );
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_write_initial_response_failed, 1);
        assert_eq!(stats.participant_signal_failed, 0);
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        net.shutdown();
        let started = Instant::now();
        finish_socket(&mut tx, None).await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        let started = Instant::now();
        finish_socket(
            &mut stalled(),
            Some(CloseFrame {
                code: 1000,
                reason: Utf8Bytes::from_static(""),
            }),
        )
        .await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_ping_worker_does_not_replay_missed_intervals() {
        let mut ping = ping_timer();
        assert!(ping.tick().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(35)).await;
        assert!(ping.tick().now_or_never().is_some());
        assert!(ping.tick().now_or_never().is_none());
    }
}
