//! Known-field automatic-recording policy projection. Proto stays at the adapter
//! boundary. Not yet installed in public RoomConfig/presets/JWT/runtime hooks.
use lk_protocol::livekit as pb;
use pb::{auto_track_egress, encoded_file_output, segmented_file_output};
use rtc_core::auto_egress as core;

fn proxy_in(p: &pb::ProxyConfig) -> core::UploadProxy {
    core::UploadProxy {
        url: p.url.clone(),
        username: p.username.clone(),
        password: p.password.clone(),
    }
}
fn proxy_out(p: &core::UploadProxy) -> pb::ProxyConfig {
    pb::ProxyConfig {
        url: p.url.clone(),
        username: p.username.clone(),
        password: p.password.clone(),
    }
}
fn s3_in(v: &pb::S3Upload) -> core::S3Destination {
    core::S3Destination {
        access_key: v.access_key.clone(),
        secret: v.secret.clone(),
        region: v.region.clone(),
        endpoint: v.endpoint.clone(),
        bucket: v.bucket.clone(),
        force_path_style: v.force_path_style,
        metadata: v.metadata.clone().into_iter().collect(),
        tagging: v.tagging.clone(),
        content_disposition: v.content_disposition.clone(),
        proxy: v.proxy.as_ref().map(proxy_in),
        session_token: v.session_token.clone(),
        assume_role_arn: v.assume_role_arn.clone(),
        assume_role_external_id: v.assume_role_external_id.clone(),
    }
}
fn s3_out(v: &core::S3Destination) -> pb::S3Upload {
    pb::S3Upload {
        access_key: v.access_key.clone(),
        secret: v.secret.clone(),
        region: v.region.clone(),
        endpoint: v.endpoint.clone(),
        bucket: v.bucket.clone(),
        force_path_style: v.force_path_style,
        metadata: v.metadata.clone().into_iter().collect(),
        tagging: v.tagging.clone(),
        content_disposition: v.content_disposition.clone(),
        proxy: v.proxy.as_ref().map(proxy_out),
        session_token: v.session_token.clone(),
        assume_role_arn: v.assume_role_arn.clone(),
        assume_role_external_id: v.assume_role_external_id.clone(),
    }
}
fn gcp_in(v: &pb::GcpUpload) -> core::GcpDestination {
    core::GcpDestination {
        credentials: v.credentials.clone(),
        bucket: v.bucket.clone(),
        proxy: v.proxy.as_ref().map(proxy_in),
    }
}
fn gcp_out(v: &core::GcpDestination) -> pb::GcpUpload {
    pb::GcpUpload {
        credentials: v.credentials.clone(),
        bucket: v.bucket.clone(),
        proxy: v.proxy.as_ref().map(proxy_out),
    }
}
fn azure_in(v: &pb::AzureBlobUpload) -> core::AzureDestination {
    core::AzureDestination {
        account_name: v.account_name.clone(),
        account_key: v.account_key.clone(),
        container_name: v.container_name.clone(),
    }
}
fn azure_out(v: &core::AzureDestination) -> pb::AzureBlobUpload {
    pb::AzureBlobUpload {
        account_name: v.account_name.clone(),
        account_key: v.account_key.clone(),
        container_name: v.container_name.clone(),
    }
}
fn ali_in(v: &pb::AliOssUpload) -> core::AliOssDestination {
    core::AliOssDestination {
        access_key: v.access_key.clone(),
        secret: v.secret.clone(),
        region: v.region.clone(),
        endpoint: v.endpoint.clone(),
        bucket: v.bucket.clone(),
    }
}
fn ali_out(v: &core::AliOssDestination) -> pb::AliOssUpload {
    pb::AliOssUpload {
        access_key: v.access_key.clone(),
        secret: v.secret.clone(),
        region: v.region.clone(),
        endpoint: v.endpoint.clone(),
        bucket: v.bucket.clone(),
    }
}
macro_rules! storage_in {
    ($value:expr,$m:ident) => {
        match $value {
            Some($m::Output::S3(v)) => Some(core::UploadDestination::S3(Box::new(s3_in(v)))),
            Some($m::Output::Gcp(v)) => Some(core::UploadDestination::Gcp(gcp_in(v))),
            Some($m::Output::Azure(v)) => Some(core::UploadDestination::Azure(azure_in(v))),
            Some($m::Output::AliOss(v)) => Some(core::UploadDestination::AliOss(ali_in(v))),
            None => None,
        }
    };
}
macro_rules! storage_out {
    ($value:expr,$m:ident) => {
        match $value {
            Some(core::UploadDestination::S3(v)) => Some($m::Output::S3(s3_out(v))),
            Some(core::UploadDestination::Gcp(v)) => Some($m::Output::Gcp(gcp_out(v))),
            Some(core::UploadDestination::Azure(v)) => Some($m::Output::Azure(azure_out(v))),
            Some(core::UploadDestination::AliOss(v)) => Some($m::Output::AliOss(ali_out(v))),
            None => None,
        }
    };
}
pub fn track_in(v: &pb::AutoTrackEgress) -> core::TrackRecordingPolicy {
    core::TrackRecordingPolicy {
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
        destination: storage_in!(v.output.as_ref(), auto_track_egress),
    }
}
pub fn track_out(v: &core::TrackRecordingPolicy) -> pb::AutoTrackEgress {
    pb::AutoTrackEgress {
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
        output: storage_out!(v.destination.as_ref(), auto_track_egress),
    }
}
fn file_in(v: &pb::EncodedFileOutput) -> core::EncodedFilePolicy {
    core::EncodedFilePolicy {
        file_type: v.file_type,
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
        destination: storage_in!(v.output.as_ref(), encoded_file_output),
    }
}
fn file_out(v: &core::EncodedFilePolicy) -> pb::EncodedFileOutput {
    pb::EncodedFileOutput {
        file_type: v.file_type,
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
        output: storage_out!(v.destination.as_ref(), encoded_file_output),
    }
}
fn segments_in(v: &pb::SegmentedFileOutput) -> core::SegmentedFilePolicy {
    core::SegmentedFilePolicy {
        protocol: v.protocol,
        filename_prefix: v.filename_prefix.clone(),
        playlist_name: v.playlist_name.clone(),
        segment_duration: v.segment_duration,
        disable_manifest: v.disable_manifest,
        filename_suffix: v.filename_suffix,
        live_playlist_name: v.live_playlist_name.clone(),
        destination: storage_in!(v.output.as_ref(), segmented_file_output),
    }
}
fn segments_out(v: &core::SegmentedFilePolicy) -> pb::SegmentedFileOutput {
    pb::SegmentedFileOutput {
        protocol: v.protocol,
        filename_prefix: v.filename_prefix.clone(),
        playlist_name: v.playlist_name.clone(),
        segment_duration: v.segment_duration,
        disable_manifest: v.disable_manifest,
        filename_suffix: v.filename_suffix,
        live_playlist_name: v.live_playlist_name.clone(),
        output: storage_out!(v.destination.as_ref(), segmented_file_output),
    }
}
fn advanced_in(v: &pb::EncodingOptions) -> core::AdvancedEncoding {
    core::AdvancedEncoding {
        width: v.width,
        height: v.height,
        depth: v.depth,
        framerate: v.framerate,
        audio_codec: v.audio_codec,
        audio_bitrate: v.audio_bitrate,
        audio_frequency: v.audio_frequency,
        video_codec: v.video_codec,
        video_bitrate: v.video_bitrate,
        key_frame_interval: core::FloatBits::from_value(v.key_frame_interval),
        audio_quality: v.audio_quality,
        video_quality: v.video_quality,
    }
}
fn advanced_out(v: &core::AdvancedEncoding) -> pb::EncodingOptions {
    pb::EncodingOptions {
        width: v.width,
        height: v.height,
        depth: v.depth,
        framerate: v.framerate,
        audio_codec: v.audio_codec,
        audio_bitrate: v.audio_bitrate,
        audio_frequency: v.audio_frequency,
        video_codec: v.video_codec,
        video_bitrate: v.video_bitrate,
        key_frame_interval: v.key_frame_interval.value(),
        audio_quality: v.audio_quality,
        video_quality: v.video_quality,
    }
}
pub fn participant_in(v: &pb::AutoParticipantEgress) -> core::ParticipantRecordingPolicy {
    core::ParticipantRecordingPolicy {
        encoding: match &v.options {
            Some(pb::auto_participant_egress::Options::Preset(p)) => {
                Some(core::RecordingEncoding::Preset(*p))
            }
            Some(pb::auto_participant_egress::Options::Advanced(a)) => {
                Some(core::RecordingEncoding::Advanced(advanced_in(a)))
            }
            None => None,
        },
        files: v.file_outputs.iter().map(file_in).collect(),
        segments: v.segment_outputs.iter().map(segments_in).collect(),
    }
}
pub fn participant_out(v: &core::ParticipantRecordingPolicy) -> pb::AutoParticipantEgress {
    pb::AutoParticipantEgress {
        options: match &v.encoding {
            Some(core::RecordingEncoding::Preset(p)) => {
                Some(pb::auto_participant_egress::Options::Preset(*p))
            }
            Some(core::RecordingEncoding::Advanced(a)) => Some(
                pb::auto_participant_egress::Options::Advanced(advanced_out(a)),
            ),
            None => None,
        },
        file_outputs: v.files.iter().map(file_out).collect(),
        segment_outputs: v.segments.iter().map(segments_out).collect(),
    }
}
/// Build only the actual fixed-source auto-track public request. No success or
/// IO entry is created. The caller must use the genuine internal launcher.
pub fn track_request(
    policy: &core::TrackRecordingPolicy,
    room: &str,
    track: &str,
) -> pb::TrackEgressRequest {
    let output = match &policy.destination {
        Some(core::UploadDestination::S3(v)) => Some(pb::direct_file_output::Output::S3(s3_out(v))),
        Some(core::UploadDestination::Gcp(v)) => {
            Some(pb::direct_file_output::Output::Gcp(gcp_out(v)))
        }
        Some(core::UploadDestination::Azure(v)) => {
            Some(pb::direct_file_output::Output::Azure(azure_out(v)))
        }
        // Exact fixed startTrackEgress switch does not copy AliOSS or manifest.
        Some(core::UploadDestination::AliOss(_)) | None => None,
    };
    pb::TrackEgressRequest {
        room_name: room.into(),
        track_id: track.into(),
        output: Some(pb::track_egress_request::Output::File(
            pb::DirectFileOutput {
                filepath: core::auto_track_filepath(&policy.filepath),
                output,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}
pub fn participant_request(
    policy: &core::ParticipantRecordingPolicy,
    room: &str,
    identity: &str,
) -> pb::ParticipantEgressRequest {
    let original = participant_out(policy);
    pb::ParticipantEgressRequest {
        room_name: room.into(),
        identity: identity.into(),
        options: original.options.map(|o| match o {
            pb::auto_participant_egress::Options::Preset(v) => {
                pb::participant_egress_request::Options::Preset(v)
            }
            pb::auto_participant_egress::Options::Advanced(v) => {
                pb::participant_egress_request::Options::Advanced(v)
            }
        }),
        file_outputs: original.file_outputs,
        segment_outputs: original.segment_outputs,
        ..Default::default()
    }
}

fn stream_in(v: &pb::StreamOutput) -> core::StreamRecordingPolicy {
    core::StreamRecordingPolicy {
        protocol: v.protocol,
        urls: v.urls.clone(),
        destinations: v
            .destinations
            .iter()
            .map(|d| core::StreamDestinationPolicy {
                id: d.id.clone(),
                url: d.url.clone(),
            })
            .collect(),
    }
}
fn stream_out(v: &core::StreamRecordingPolicy) -> pb::StreamOutput {
    pb::StreamOutput {
        protocol: v.protocol,
        urls: v.urls.clone(),
        destinations: v
            .destinations
            .iter()
            .map(|d| pb::StreamDestination {
                id: d.id.clone(),
                url: d.url.clone(),
            })
            .collect(),
    }
}
fn image_in(v: &pb::ImageOutput) -> core::ImageRecordingPolicy {
    use pb::image_output;
    core::ImageRecordingPolicy {
        capture_interval: v.capture_interval,
        width: v.width,
        height: v.height,
        filename_prefix: v.filename_prefix.clone(),
        filename_suffix: v.filename_suffix,
        image_codec: v.image_codec,
        disable_manifest: v.disable_manifest,
        destination: storage_in!(v.output.as_ref(), image_output),
    }
}
fn image_out(v: &core::ImageRecordingPolicy) -> pb::ImageOutput {
    use pb::image_output;
    pb::ImageOutput {
        capture_interval: v.capture_interval,
        width: v.width,
        height: v.height,
        filename_prefix: v.filename_prefix.clone(),
        filename_suffix: v.filename_suffix,
        image_codec: v.image_codec,
        disable_manifest: v.disable_manifest,
        output: storage_out!(v.destination.as_ref(), image_output),
    }
}
pub fn composite_in(v: &pb::RoomCompositeEgressRequest) -> core::RoomCompositeRecordingPolicy {
    core::RoomCompositeRecordingPolicy {
        room_name: v.room_name.clone(),
        layout: v.layout.clone(),
        audio_only: v.audio_only,
        audio_mixing: v.audio_mixing,
        video_only: v.video_only,
        custom_base_url: v.custom_base_url.clone(),
        legacy_output: v.output.as_ref().map(|o| match o {
            pb::room_composite_egress_request::Output::File(x) => {
                core::CompositeLegacyOutput::File(file_in(x))
            }
            pb::room_composite_egress_request::Output::Stream(x) => {
                core::CompositeLegacyOutput::Stream(stream_in(x))
            }
            pb::room_composite_egress_request::Output::Segments(x) => {
                core::CompositeLegacyOutput::Segments(segments_in(x))
            }
        }),
        encoding: v.options.as_ref().map(|o| match o {
            pb::room_composite_egress_request::Options::Preset(p) => {
                core::RecordingEncoding::Preset(*p)
            }
            pb::room_composite_egress_request::Options::Advanced(a) => {
                core::RecordingEncoding::Advanced(advanced_in(a))
            }
        }),
        files: v.file_outputs.iter().map(file_in).collect(),
        streams: v.stream_outputs.iter().map(stream_in).collect(),
        segments: v.segment_outputs.iter().map(segments_in).collect(),
        images: v.image_outputs.iter().map(image_in).collect(),
        webhooks: v
            .webhooks
            .iter()
            .map(|w| core::RecordingWebhook {
                url: w.url.clone(),
                signing_key: w.signing_key.clone(),
                filter: w
                    .filter_params
                    .as_ref()
                    .map(|f| core::RecordingEventFilter {
                        include_events: f.include_events.clone(),
                        exclude_events: f.exclude_events.clone(),
                    }),
            })
            .collect(),
    }
}
pub fn composite_out(v: &core::RoomCompositeRecordingPolicy) -> pb::RoomCompositeEgressRequest {
    pb::RoomCompositeEgressRequest {
        room_name: v.room_name.clone(),
        layout: v.layout.clone(),
        audio_only: v.audio_only,
        audio_mixing: v.audio_mixing,
        video_only: v.video_only,
        custom_base_url: v.custom_base_url.clone(),
        output: v.legacy_output.as_ref().map(|o| match o {
            core::CompositeLegacyOutput::File(x) => {
                pb::room_composite_egress_request::Output::File(file_out(x))
            }
            core::CompositeLegacyOutput::Stream(x) => {
                pb::room_composite_egress_request::Output::Stream(stream_out(x))
            }
            core::CompositeLegacyOutput::Segments(x) => {
                pb::room_composite_egress_request::Output::Segments(segments_out(x))
            }
        }),
        options: v.encoding.as_ref().map(|o| match o {
            core::RecordingEncoding::Preset(p) => {
                pb::room_composite_egress_request::Options::Preset(*p)
            }
            core::RecordingEncoding::Advanced(a) => {
                pb::room_composite_egress_request::Options::Advanced(advanced_out(a))
            }
        }),
        file_outputs: v.files.iter().map(file_out).collect(),
        stream_outputs: v.streams.iter().map(stream_out).collect(),
        segment_outputs: v.segments.iter().map(segments_out).collect(),
        image_outputs: v.images.iter().map(image_out).collect(),
        webhooks: v
            .webhooks
            .iter()
            .map(|w| pb::WebhookConfig {
                url: w.url.clone(),
                signing_key: w.signing_key.clone(),
                filter_params: w.filter.as_ref().map(|f| pb::FilterParams {
                    include_events: f.include_events.clone(),
                    exclude_events: f.exclude_events.clone(),
                }),
            })
            .collect(),
    }
}
/// The v2 `room_egress`/`participant_egress`/`track_egress` alternatives of `RoomEgress` have no
/// core model yet, so `room_egress_in` projects the v1 pair only and `room_egress_out` leaves the
/// v2 fields empty. `CreateRoom` still rejects the combinations upstream rejects
/// (`validate_room_egress`), so a v2 request cannot silently look configured.
pub fn room_egress_in(v: &pb::RoomEgress) -> core::AutomaticRecording {
    core::AutomaticRecording {
        room: v.room.as_ref().map(composite_in),
        participant: v.participant.as_ref().map(participant_in),
        tracks: v.tracks.as_ref().map(track_in),
    }
}
pub fn room_egress_out(v: &core::AutomaticRecording) -> pb::RoomEgress {
    pb::RoomEgress {
        room: v.room.as_ref().map(composite_out),
        participant: v.participant.as_ref().map(participant_out),
        tracks: v.tracks.as_ref().map(track_out),
        room_egress: None,
        participant_egress: None,
        track_egress: None,
    }
}

/// `protocol@74479d5d egress/auto.go:29-32`, the v2 branch of `AutoRoomRequest`: the `room_egress`
/// alternative already *is* a whole `StartEgressRequest`, so upstream clones it and overwrites only
/// `room_name`. The wrapper ids come later, exactly as in Go: `pkg/service/roommanager.go:773`
/// assigns `RoomId`, and `pkg/service/egress.go:253` fills an empty `EgressId`.
pub fn auto_room_request_v2(
    cfg: &pb::StartEgressRequest,
    room_name: &str,
) -> pb::StartEgressRequest {
    let mut req = cfg.clone();
    req.room_name = room_name.to_string();
    req
}

/// `protocol@74479d5d egress/auto.go:181 ValidateRoomEgress`, called by
/// `pkg/service/roomallocator.go:99` before the room is stored. Each case is a distinct message,
/// so the rejection text is part of the parity, and the v2 shape checks come after the
/// mutual-exclusion ones.
pub fn validate_room_egress(cfg: &pb::RoomEgress) -> Result<(), String> {
    if cfg.room.is_some() && cfg.room_egress.is_some() {
        return Err("room and room_egress are mutually exclusive".into());
    }
    if cfg.participant.is_some() && cfg.participant_egress.is_some() {
        return Err("participant and participant_egress are mutually exclusive".into());
    }
    if cfg.tracks.is_some() && cfg.track_egress.is_some() {
        return Err("tracks and track_egress are mutually exclusive".into());
    }
    if let Some(re) = &cfg.room_egress {
        if re.source.is_none() {
            return Err("room_egress requires a source".into());
        }
        if re.outputs.is_empty() {
            return Err("room_egress requires an output".into());
        }
    }
    if let Some(pe) = &cfg.participant_egress {
        if pe.outputs.is_empty() {
            return Err("participant_egress requires an output".into());
        }
        // Go reads it through the getters: a non-file output has no file type, and the zero
        // value is not MCAP, so both cases fail this check.
        let single_mcap = pe.outputs.len() == 1
            && matches!(
                pe.outputs[0].config.as_ref().and_then(|c| match c {
                    pb::output::Config::File(f) => Some(f),
                    _ => None,
                }),
                Some(f) if f.file_type == pb::EncodedFileType::Mcap as i32
            );
        if pe.capture_data && !single_mcap {
            return Err(
                "participant_egress capture_data requires a single MCAP file output".into(),
            );
        }
    }
    if let Some(te) = &cfg.track_egress
        && te.outputs.is_empty()
    {
        return Err("track_egress requires an output".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn known_policy_preserves_present_empty_enums_credentials_and_source_request_quirks() {
        let value = pb::AutoTrackEgress {
            filepath: "dir.with.dot/a.ogg".into(),
            disable_manifest: true,
            output: Some(auto_track_egress::Output::AliOss(pb::AliOssUpload {
                access_key: "synthetic-secret".into(),
                ..Default::default()
            })),
        };
        let domain = track_in(&value);
        assert_eq!(track_out(&domain), value);
        assert!(!format!("{domain:?}").contains("synthetic-secret"));
        let request = track_request(&domain, "room", "track");
        let Some(pb::track_egress_request::Output::File(file)) = request.output else {
            panic!("actual source DirectFile variant missing")
        };
        assert_eq!(file.filepath, "dir-{track_id}.with.dot/a.ogg");
        assert!(!file.disable_manifest);
        assert!(file.output.is_none());
        let participant = pb::AutoParticipantEgress {
            options: Some(pb::auto_participant_egress::Options::Preset(0)),
            file_outputs: vec![pb::EncodedFileOutput {
                file_type: 999,
                filepath: "out".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let domain = participant_in(&participant);
        assert_eq!(participant_out(&domain), participant);
        let request = participant_request(&domain, "room", "identity");
        assert_eq!(request.file_outputs[0].file_type, 999);
        assert!(matches!(
            request.options,
            Some(pb::participant_egress_request::Options::Preset(0))
        ));
        assert!(!request.screen_share);
        assert!(request.stream_outputs.is_empty());
    }

    /// A room auto-create launch rebuilds the composite from the neutral policy
    /// (`composite_in` at allocation, `composite_out` at `launch_room`/
    /// `create_local_owner`), so any pinned field the projection forgets vanishes
    /// from the recording request the worker sees. Field set comes from
    /// `references/protocol-stable/protobufs/livekit_egress.proto`, byte-identical
    /// to the vendored `crates/lk-protocol/protos/livekit_egress.proto`.
    #[test]
    fn room_composite_projection_carries_every_field_the_launch_can_send() {
        use prost::Message;
        let proxy = || pb::ProxyConfig {
            url: "http://proxy.example.invalid".into(),
            username: "proxy-user".into(),
            password: "proxy-pass".into(),
        };
        let s3 = || pb::S3Upload {
            access_key: "AKIA".into(),
            secret: "sk".into(),
            session_token: "sts".into(),
            assume_role_arn: "arn:aws:iam::1:role/egress".into(),
            assume_role_external_id: "external".into(),
            region: "us-east-1".into(),
            endpoint: "https://s3.example.invalid".into(),
            bucket: "bucket".into(),
            force_path_style: true,
            metadata: [("k".to_string(), "v".to_string())].into_iter().collect(),
            tagging: "tag=1".into(),
            content_disposition: "inline".into(),
            proxy: Some(proxy()),
        };
        let segments = |output| pb::SegmentedFileOutput {
            protocol: 1,
            filename_prefix: "segments/prefix".into(),
            playlist_name: "index.m3u8".into(),
            live_playlist_name: "live.m3u8".into(),
            segment_duration: 4,
            filename_suffix: 1,
            disable_manifest: true,
            output,
        };
        let composite = pb::RoomCompositeEgressRequest {
            room_name: "preset-name".into(),
            layout: "speaker-dark".into(),
            audio_only: true,
            audio_mixing: 999,
            video_only: true,
            custom_base_url: "https://example.invalid/custom.html".into(),
            output: Some(pb::room_composite_egress_request::Output::Segments(
                segments(Some(segmented_file_output::Output::Gcp(pb::GcpUpload {
                    credentials: "{\"type\":\"service_account\"}".into(),
                    bucket: "gcp-bucket".into(),
                    proxy: Some(proxy()),
                }))),
            )),
            options: Some(pb::room_composite_egress_request::Options::Advanced(
                pb::EncodingOptions {
                    width: 1920,
                    height: 1080,
                    depth: 24,
                    framerate: 30,
                    audio_codec: 1,
                    audio_bitrate: 128,
                    audio_frequency: 48_000,
                    video_codec: 2,
                    video_bitrate: 4500,
                    // NaN is only comparable through `FloatBits`; a raw f64 field
                    // would make the owning policy unequal to itself.
                    key_frame_interval: f64::NAN,
                    audio_quality: 5,
                    video_quality: 6,
                },
            )),
            file_outputs: vec![pb::EncodedFileOutput {
                file_type: 999,
                filepath: "rooms/{room}/composite-{time}.ogg".into(),
                disable_manifest: true,
                output: Some(encoded_file_output::Output::S3(s3())),
            }],
            stream_outputs: vec![pb::StreamOutput {
                protocol: 0,
                urls: vec![
                    "rtmp://a.example.invalid/live".into(),
                    "rtmp://b.example.invalid/live".into(),
                ],
                destinations: vec![pb::StreamDestination {
                    id: "named-dest".into(),
                    url: "rtmp://c.example.invalid/live".into(),
                }],
            }],
            segment_outputs: vec![segments(Some(segmented_file_output::Output::Azure(
                pb::AzureBlobUpload {
                    account_name: "account".into(),
                    account_key: "key".into(),
                    container_name: "container".into(),
                },
            )))],
            image_outputs: vec![pb::ImageOutput {
                capture_interval: 5,
                width: 640,
                height: 480,
                filename_prefix: "images/room".into(),
                filename_suffix: 1,
                image_codec: 1,
                disable_manifest: false,
                output: Some(pb::image_output::Output::AliOss(pb::AliOssUpload {
                    access_key: "AK".into(),
                    secret: "SK".into(),
                    region: "cn-hangzhou".into(),
                    endpoint: "https://oss.example.invalid".into(),
                    bucket: "ali-bucket".into(),
                })),
            }],
            webhooks: vec![pb::WebhookConfig {
                url: "https://hook.example.invalid".into(),
                signing_key: "hook-key".into(),
                filter_params: Some(pb::FilterParams {
                    include_events: vec!["EgressStarted".into()],
                    exclude_events: vec![],
                }),
            }],
        };
        let projected = composite_out(&composite_in(&composite));
        assert_eq!(projected.encode_to_vec(), composite.encode_to_vec());
        let domain = composite_in(&composite);
        let Some(core::RecordingEncoding::Advanced(advanced)) = &domain.encoding else {
            panic!("advanced encoding lost")
        };
        assert_eq!(
            advanced.key_frame_interval,
            core::FloatBits::from_value(f64::NAN)
        );
        assert_eq!(domain, composite_in(&composite));

        for legacy in [
            pb::room_composite_egress_request::Output::File(pb::EncodedFileOutput {
                file_type: 2,
                filepath: "legacy.mp4".into(),
                disable_manifest: false,
                output: Some(encoded_file_output::Output::S3(s3())),
            }),
            pb::room_composite_egress_request::Output::Stream(pb::StreamOutput {
                protocol: 1,
                urls: vec!["rtsps://example.invalid/live".into()],
                destinations: vec![pb::StreamDestination {
                    id: "legacy-dest".into(),
                    url: "rtsps://example.invalid/alt".into(),
                }],
            }),
        ] {
            let mut value = composite.clone();
            value.output = Some(legacy);
            assert_eq!(
                composite_out(&composite_in(&value)).encode_to_vec(),
                value.encode_to_vec()
            );
        }
        let mut preset = composite.clone();
        preset.options = Some(pb::room_composite_egress_request::Options::Preset(7));
        assert!(matches!(
            composite_in(&preset).encoding,
            Some(core::RecordingEncoding::Preset(7))
        ));
        assert_eq!(
            composite_out(&composite_in(&preset)).encode_to_vec(),
            preset.encode_to_vec()
        );

        // The container keeps an absent `room` absent: a fabricated empty composite
        // would turn every tracks-only room into an unexpected room recording.
        let tracks_only = pb::RoomEgress {
            tracks: Some(pb::AutoTrackEgress {
                filepath: "tracks/{track_id}.ogg".into(),
                disable_manifest: true,
                output: Some(auto_track_egress::Output::AliOss(pb::AliOssUpload {
                    access_key: "AK".into(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        let projected = room_egress_in(&tracks_only);
        assert!(projected.room.is_none());
        assert_eq!(
            room_egress_out(&projected).encode_to_vec(),
            tracks_only.encode_to_vec()
        );
        let container = pb::RoomEgress {
            room: Some(composite),
            participant: Some(pb::AutoParticipantEgress::default()),
            tracks: tracks_only.tracks.clone(),
            ..Default::default()
        };
        assert_eq!(
            room_egress_out(&room_egress_in(&container)).encode_to_vec(),
            container.encode_to_vec()
        );
        // Named stream destinations reach the worker request: `composite_out` is what
        // `launch_room`/`create_local_owner` wrap, and upstream clones the whole
        // RoomCompositeEgressRequest (`egress/auto.go:28-40`), so a lost field is a lost target.
        let domain = composite_in(container.room.as_ref().unwrap());
        assert_eq!(
            domain.streams[0].destinations,
            vec![core::StreamDestinationPolicy {
                id: "named-dest".into(),
                url: "rtmp://c.example.invalid/live".into(),
            }]
        );
        assert_eq!(
            composite_out(&domain).stream_outputs[0].destinations,
            container.room.as_ref().unwrap().stream_outputs[0].destinations
        );
    }

    /// `protocol@74479d5d egress/auto.go:181 ValidateRoomEgress`, run by
    /// `pkg/service/roomallocator.go:99` before `StoreRoom`. Each clause has its own message and the
    /// mutual-exclusion switch precedes the shape checks, so both the text and the order are parity.
    #[test]
    fn create_room_egress_shape_gate_matches_upstream_clauses() {
        type ShapeRow = (&'static str, pb::RoomEgress, Option<&'static str>);
        let file = |kind: i32| pb::Output {
            config: Some(pb::output::Config::File(pb::FileOutput {
                file_type: kind,
                filepath: "out".into(),
                disable_manifest: false,
            })),
            ..Default::default()
        };
        let stream = || pb::Output {
            config: Some(pb::output::Config::Stream(pb::StreamOutput {
                protocol: 1,
                urls: vec!["rtmp://d.example.invalid/live".into()],
                destinations: vec![],
            })),
            ..Default::default()
        };
        let mcap = || file(pb::EncodedFileType::Mcap as i32);
        let room = |source: bool, outputs: Vec<pb::Output>| pb::StartEgressRequest {
            source: source.then_some(pb::start_egress_request::Source::Media(
                pb::MediaSource::default(),
            )),
            outputs,
            ..Default::default()
        };
        let participant =
            |capture_data: bool, outputs: Vec<pb::Output>| pb::ParticipantEgressConfig {
                capture_data,
                outputs,
                ..Default::default()
            };
        let rows: Vec<ShapeRow> = vec![
            ("empty", pb::RoomEgress::default(), None),
            (
                "v1 three kinds",
                pb::RoomEgress {
                    room: Some(pb::RoomCompositeEgressRequest::default()),
                    participant: Some(pb::AutoParticipantEgress::default()),
                    tracks: Some(pb::AutoTrackEgress::default()),
                    ..Default::default()
                },
                None,
            ),
            (
                "v2 three kinds valid",
                pb::RoomEgress {
                    room_egress: Some(room(true, vec![mcap()])),
                    participant_egress: Some(participant(true, vec![mcap()])),
                    track_egress: Some(pb::TrackEgressConfig {
                        outputs: vec![stream()],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                None,
            ),
            (
                "room pair wins over the other pairs",
                pb::RoomEgress {
                    room: Some(pb::RoomCompositeEgressRequest::default()),
                    room_egress: Some(room(true, vec![mcap()])),
                    tracks: Some(pb::AutoTrackEgress::default()),
                    track_egress: Some(pb::TrackEgressConfig::default()),
                    ..Default::default()
                },
                Some("room and room_egress are mutually exclusive"),
            ),
            (
                "participant pair",
                pb::RoomEgress {
                    participant: Some(pb::AutoParticipantEgress::default()),
                    participant_egress: Some(participant(false, vec![mcap()])),
                    ..Default::default()
                },
                Some("participant and participant_egress are mutually exclusive"),
            ),
            (
                "tracks pair",
                pb::RoomEgress {
                    tracks: Some(pb::AutoTrackEgress::default()),
                    track_egress: Some(pb::TrackEgressConfig::default()),
                    ..Default::default()
                },
                Some("tracks and track_egress are mutually exclusive"),
            ),
            (
                "room_egress source",
                pb::RoomEgress {
                    room_egress: Some(room(false, vec![mcap()])),
                    ..Default::default()
                },
                Some("room_egress requires a source"),
            ),
            (
                "room_egress output",
                pb::RoomEgress {
                    room_egress: Some(room(true, vec![])),
                    ..Default::default()
                },
                Some("room_egress requires an output"),
            ),
            (
                "participant_egress output precedes capture_data",
                pb::RoomEgress {
                    participant_egress: Some(participant(true, vec![])),
                    ..Default::default()
                },
                Some("participant_egress requires an output"),
            ),
            (
                "capture_data needs exactly one file",
                pb::RoomEgress {
                    participant_egress: Some(participant(true, vec![mcap(), mcap()])),
                    ..Default::default()
                },
                Some("participant_egress capture_data requires a single MCAP file output"),
            ),
            (
                "capture_data rejects a non-file output",
                pb::RoomEgress {
                    participant_egress: Some(participant(true, vec![stream()])),
                    ..Default::default()
                },
                Some("participant_egress capture_data requires a single MCAP file output"),
            ),
            (
                "capture_data rejects the default file type",
                pb::RoomEgress {
                    participant_egress: Some(participant(true, vec![file(0)])),
                    ..Default::default()
                },
                Some("participant_egress capture_data requires a single MCAP file output"),
            ),
            (
                "capture_data without the flag",
                pb::RoomEgress {
                    participant_egress: Some(participant(false, vec![stream(), file(0)])),
                    ..Default::default()
                },
                None,
            ),
            (
                "track_egress output",
                pb::RoomEgress {
                    track_egress: Some(pb::TrackEgressConfig::default()),
                    ..Default::default()
                },
                Some("track_egress requires an output"),
            ),
        ];
        for (name, cfg, want) in rows {
            let got = validate_room_egress(&cfg);
            match want {
                None => assert_eq!(got, Ok(()), "{name}"),
                Some(msg) => assert_eq!(got.unwrap_err(), msg, "{name}"),
            }
        }
    }

    /// The v2 create-time launch must lose nothing but the room name
    /// (`protocol@74479d5d egress/auto.go:29-32` clones the whole message) and must reach the
    /// worker in the wrapper's `egress` arm: `rpc/egress.proto:58-70` puts a v2 config at field 16
    /// and the deprecated v1 composite at 5, and the Go bus frame for a v2 create carries 16.
    #[test]
    fn auto_room_request_v2_replaces_only_the_room_name_and_uses_the_egress_arm() {
        use crate::workers::egress::wrap_start_wire;
        use crate::workers::preserved::WireValue;
        use prost::Message;
        let cfg = pb::StartEgressRequest {
            room_name: "requested-room".into(),
            source: Some(pb::start_egress_request::Source::Media(pb::MediaSource {
                video: Some(pb::media_source::Video::VideoTrackId("camera".into())),
                audio: Some(pb::AudioConfig {
                    capture_all: true,
                    ..Default::default()
                }),
                data: Some(pb::DataConfig {
                    capture_all: true,
                    ..Default::default()
                }),
            })),
            outputs: vec![pb::Output {
                config: Some(pb::output::Config::File(pb::FileOutput {
                    file_type: pb::EncodedFileType::Mcap as i32,
                    ..Default::default()
                })),
                ..Default::default()
            }],
            webhooks: vec![pb::WebhookConfig {
                url: "https://hook.example.invalid".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let built = auto_room_request_v2(&cfg, "allocated-room");
        let mut only_the_name_changed = cfg.clone();
        only_the_name_changed.room_name = "allocated-room".into();
        assert_eq!(built.room_name, "allocated-room");
        assert_eq!(
            built.encode_to_vec(),
            only_the_name_changed.encode_to_vec(),
            "source, outputs and webhooks survive the clone"
        );
        let mut start = wrap_start_wire(WireValue::from_message(built), "EG_test".into());
        start.message.room_id = "RM_test".into();
        let mut arms = crate::test_support::wire_field_numbers(&start.encode());
        arms.sort_unstable();
        assert_eq!(
            arms,
            vec![1, 3, 16],
            "wrapper ids plus the v2 arm, never room_composite"
        );
    }
}
