//! Real Egress gateway. Public request decoding stays ahead of auth; worker
//! results retain their own protobuf provenance all the way to the HTTP response.
use super::super::{
    codec::{Codec, decode},
    error::{Code, TwirpError},
};
use super::super::{
    worker_codec::{input, output},
    worker_error::failure,
};
use crate::{
    auth::VerifiedToken,
    state::AppState,
    workers::{egress as gateway, preserved::WireValue},
};
use axum::response::Response;
use lk_protocol::{livekit as pb, rpc};
pub async fn call(
    state: &AppState,
    egress_id: Option<&str>,
    auth: Option<&VerifiedToken>,
    method: &str,
    codec: Codec,
    bytes: &[u8],
    deadline: Option<std::time::Instant>,
) -> Result<Response, TwirpError> {
    let services = state
        .worker_services
        .as_deref()
        .ok_or_else(|| TwirpError::internal("egress not connected (redis required)"))?;
    let mut options = services.call_options();
    options.deadline = deadline;
    options.expiry_ns = deadline.map(crate::service_bus::rpc::capture_expiry_ns);
    macro_rules! start {
        ($ty:ty, $wrap:path) => {{
            let request: WireValue<$ty> = input(codec, bytes)?;
            let internal: WireValue<rpc::StartEgressRequest> =
                $wrap(request, egress_id.unwrap_or_default().to_owned());
            let result = services
                .egress
                .start_wire(auth, internal, options)
                .await
                .map_err(failure)?;
            Ok(output(codec, result))
        }};
    }
    match method {
        "StartEgress" => start!(pb::StartEgressRequest, gateway::wrap_start_wire),
        "StartRoomCompositeEgress" => {
            start!(pb::RoomCompositeEgressRequest, gateway::wrap_room_wire)
        }
        "StartWebEgress" => start!(pb::WebEgressRequest, gateway::wrap_web_wire),
        "StartParticipantEgress" => {
            start!(pb::ParticipantEgressRequest, gateway::wrap_participant_wire)
        }
        "StartTrackCompositeEgress" => {
            start!(pb::TrackCompositeEgressRequest, gateway::wrap_tracks_wire)
        }
        "StartTrackEgress" => start!(pb::TrackEgressRequest, gateway::wrap_track_wire),
        "ListEgress" => {
            let request: pb::ListEgressRequest = decode(codec, bytes)?;
            Ok(output(
                codec,
                services
                    .egress
                    .list_wire(auth, request)
                    .await
                    .map_err(failure)?,
            ))
        }
        "UpdateLayout" => {
            let request: pb::UpdateLayoutRequest = decode(codec, bytes)?;
            Ok(output(
                codec,
                services
                    .egress
                    .update_layout_wire(auth, request)
                    .await
                    .map_err(failure)?,
            ))
        }
        "UpdateStream" => {
            let request: WireValue<pb::UpdateStreamRequest> = input(codec, bytes)?;
            Ok(output(
                codec,
                services
                    .egress
                    .update_stream_wire(auth, request, options)
                    .await
                    .map_err(failure)?,
            ))
        }
        "StopEgress" => {
            let request: WireValue<pb::StopEgressRequest> = input(codec, bytes)?;
            Ok(output(
                codec,
                services
                    .egress
                    .stop_wire(auth, request, options)
                    .await
                    .map_err(failure)?,
            ))
        }
        _ => Err(TwirpError::new(Code::BadRoute, "no handler for method")),
    }
}

use super::EgressTypes;

// protocol/egress/types.go counts individual V2 outputs, but only distinct
// output categories on the legacy encoded requests.
pub(super) fn v2_types(req: &pb::StartEgressRequest) -> EgressTypes {
    use pb::{output::Config, start_egress_request::Source};
    let source = match &req.source {
        Some(Source::Web(_)) => "web",
        Some(Source::Template(_)) => "template",
        Some(Source::Media(_)) => "media",
        None => "unknown",
    };
    let output = match req.outputs.as_slice() {
        [] => "unknown",
        [one] => match &one.config {
            Some(Config::File(_)) => "file",
            Some(Config::Stream(_)) => "stream",
            Some(Config::Segments(_)) => "segments",
            Some(Config::Images(_)) => "images",
            None => "unknown",
        },
        _ => "multiple",
    };
    EgressTypes { source: Some(source), output: Some(output) }
}

macro_rules! encoded_types {
    ($name:ident, $ty:ident $(, $legacy:ident)?) => {
        #[allow(deprecated)]
        pub(super) fn $name(req: &pb::$ty) -> EgressTypes {
            let mut kinds = [
                (!req.file_outputs.is_empty()).then_some("file"),
                (!req.stream_outputs.is_empty()).then_some("stream"),
                (!req.segment_outputs.is_empty()).then_some("segments"),
                (!req.image_outputs.is_empty()).then_some("images"),
            ].into_iter().flatten();
            let fallback = "unknown";
            $(
                use pb::$legacy::Output;
                let fallback = match &req.output {
                    Some(Output::File(_)) => "file",
                    Some(Output::Stream(_)) => "stream",
                    Some(Output::Segments(_)) => "segments",
                    None => fallback,
                };
            )?
            let output = match (kinds.next(), kinds.next()) {
                (None, _) => fallback,
                (Some(kind), None) => kind,
                _ => "multiple",
            };
            EgressTypes { source: None, output: Some(output) }
        }
    };
}
encoded_types!(participant_types, ParticipantEgressRequest);
encoded_types!(room_types, RoomCompositeEgressRequest, room_composite_egress_request);
encoded_types!(web_types, WebEgressRequest, web_egress_request);
encoded_types!(composite_types, TrackCompositeEgressRequest, track_composite_egress_request);

pub(super) fn track_types(req: &pb::TrackEgressRequest) -> EgressTypes {
    use pb::track_egress_request::Output;
    let output = req.output.as_ref().map(|out| match out {
        Output::File(_) => "*livekit.TrackEgressRequest_File",
        Output::WebsocketUrl(_) => "*livekit.TrackEgressRequest_WebsocketUrl",
    });
    EgressTypes { source: None, output }
}
