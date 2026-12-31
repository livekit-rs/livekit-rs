//! Known-field automatic-recording policy projection. Proto stays at the adapter
//! boundary for room creation, token joins and publication-triggered launches.
use lk_protocol::livekit as pb;
use pb::{auto_track_egress, encoded_file_output, segmented_file_output};
use regex::Regex;
use rtc_core::auto_egress as core;
use std::sync::LazyLock;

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
            Some(core::UploadDestination::EmptyStorage) | None => None,
        }
    };
}
pub fn track_in(v: &pb::AutoTrackEgress) -> core::TrackRecordingPolicy {
    core::TrackRecordingPolicy {
        source: None,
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
        source: None,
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
/// Build only the actual fixed-source auto-track request. No success or
/// IO entry is created. The caller must use the genuine internal launcher.
///
/// `egress/auto.go:142-155` is the only upstream builder of this variant, so it
/// carries the whole `AutoTrackEgress` switch: all four destinations and
/// `disable_manifest`. The public `StartTrackEgress` handler merely forwards the
/// client request and never builds a `DirectFileOutput`.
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
        Some(core::UploadDestination::AliOss(v)) => {
            Some(pb::direct_file_output::Output::AliOss(ali_out(v)))
        }
        Some(core::UploadDestination::EmptyStorage) | None => None,
    };
    pb::TrackEgressRequest {
        room_name: room.into(),
        track_id: track.into(),
        output: Some(pb::track_egress_request::Output::File(
            pb::DirectFileOutput {
                filepath: core::auto_track_filepath(&policy.filepath),
                disable_manifest: policy.disable_manifest,
                output,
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
fn storage_config_in(v: &pb::StorageConfig) -> core::UploadDestination {
    use pb::storage_config::Provider;
    match v.provider.as_ref() {
        Some(Provider::S3(v)) => core::UploadDestination::S3(Box::new(s3_in(v))),
        Some(Provider::Gcp(v)) => core::UploadDestination::Gcp(gcp_in(v)),
        Some(Provider::Azure(v)) => core::UploadDestination::Azure(azure_in(v)),
        Some(Provider::AliOss(v)) => core::UploadDestination::AliOss(ali_in(v)),
        None => core::UploadDestination::EmptyStorage,
    }
}
fn storage_config_out(v: &core::UploadDestination) -> pb::StorageConfig {
    pb::StorageConfig {
        provider: Some(match v {
            core::UploadDestination::EmptyStorage => return pb::StorageConfig::default(),
            core::UploadDestination::S3(v) => pb::storage_config::Provider::S3(s3_out(v)),
            core::UploadDestination::Gcp(v) => pb::storage_config::Provider::Gcp(gcp_out(v)),
            core::UploadDestination::Azure(v) => pb::storage_config::Provider::Azure(azure_out(v)),
            core::UploadDestination::AliOss(v) => pb::storage_config::Provider::AliOss(ali_out(v)),
        }),
    }
}
fn webhook_in(v: &pb::WebhookConfig) -> core::RecordingWebhook {
    core::RecordingWebhook {
        url: v.url.clone(),
        signing_key: v.signing_key.clone(),
        filter: v
            .filter_params
            .as_ref()
            .map(|f| core::RecordingEventFilter {
                include_events: f.include_events.clone(),
                exclude_events: f.exclude_events.clone(),
            }),
    }
}
fn webhook_out(v: &core::RecordingWebhook) -> pb::WebhookConfig {
    pb::WebhookConfig {
        url: v.url.clone(),
        signing_key: v.signing_key.clone(),
        filter_params: v.filter.as_ref().map(|f| pb::FilterParams {
            include_events: f.include_events.clone(),
            exclude_events: f.exclude_events.clone(),
        }),
    }
}
/// `livekit.FileOutput`. The deprecated per-message `output` oneof of the other shapes is mirrored
/// through their own `destination`, exactly as the v1 legs already do.
fn config_file_in(v: &pb::FileOutput) -> core::ConfigFilePolicy {
    core::ConfigFilePolicy {
        file_type: v.file_type,
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
    }
}
fn config_file_out(v: &core::ConfigFilePolicy) -> pb::FileOutput {
    pb::FileOutput {
        file_type: v.file_type,
        filepath: v.filepath.clone(),
        disable_manifest: v.disable_manifest,
    }
}
fn output_in(v: &pb::Output) -> core::ConfigOutput {
    core::ConfigOutput {
        kind: match v.config.as_ref() {
            Some(pb::output::Config::File(x)) => core::ConfigOutputKind::File(config_file_in(x)),
            Some(pb::output::Config::Stream(x)) => core::ConfigOutputKind::Stream(stream_in(x)),
            Some(pb::output::Config::Segments(x)) => {
                core::ConfigOutputKind::Segments(segments_in(x))
            }
            Some(pb::output::Config::Images(x)) => core::ConfigOutputKind::Images(image_in(x)),
            // `validate_room_egress` only counts outputs, so an `Output{}` with no case reaches the
            // durable record upstream. The mirror keeps the entry in place instead of dropping it.
            None => core::ConfigOutputKind::Empty,
        },
        storage: v.storage.as_ref().map(storage_config_in),
    }
}
fn output_out(v: &core::ConfigOutput) -> pb::Output {
    pb::Output {
        config: Some(match &v.kind {
            core::ConfigOutputKind::File(x) => pb::output::Config::File(config_file_out(x)),
            core::ConfigOutputKind::Stream(x) => pb::output::Config::Stream(stream_out(x)),
            core::ConfigOutputKind::Segments(x) => pb::output::Config::Segments(segments_out(x)),
            core::ConfigOutputKind::Images(x) => pb::output::Config::Images(image_out(x)),
            core::ConfigOutputKind::Empty => {
                return pb::Output {
                    config: None,
                    storage: v.storage.as_ref().map(storage_config_out),
                };
            }
        }),
        storage: v.storage.as_ref().map(storage_config_out),
    }
}
fn outputs_in(list: &[pb::Output]) -> Vec<core::ConfigOutput> {
    list.iter().map(output_in).collect()
}
fn outputs_out(list: &[core::ConfigOutput]) -> Vec<pb::Output> {
    list.iter().map(output_out).collect()
}
fn participant_config_in(v: &pb::ParticipantEgressConfig) -> core::ParticipantConfigPolicy {
    core::ParticipantConfigPolicy {
        source: None,
        prefer_screen_share: v.prefer_screen_share,
        capture_data: v.capture_data,
        encoding: match v.encoding.as_ref() {
            Some(pb::participant_egress_config::Encoding::Preset(p)) => {
                Some(core::RecordingEncoding::Preset(*p))
            }
            Some(pb::participant_egress_config::Encoding::Advanced(a)) => {
                Some(core::RecordingEncoding::Advanced(advanced_in(a)))
            }
            None => None,
        },
        outputs: outputs_in(&v.outputs),
        storage: v.storage.as_ref().map(storage_config_in),
        webhooks: v.webhooks.iter().map(webhook_in).collect(),
    }
}
fn participant_config_out(v: &core::ParticipantConfigPolicy) -> pb::ParticipantEgressConfig {
    pb::ParticipantEgressConfig {
        prefer_screen_share: v.prefer_screen_share,
        capture_data: v.capture_data,
        encoding: v.encoding.as_ref().map(|e| match e {
            core::RecordingEncoding::Preset(p) => {
                pb::participant_egress_config::Encoding::Preset(*p)
            }
            core::RecordingEncoding::Advanced(a) => {
                pb::participant_egress_config::Encoding::Advanced(advanced_out(a))
            }
        }),
        outputs: outputs_out(&v.outputs),
        storage: v.storage.as_ref().map(storage_config_out),
        webhooks: v.webhooks.iter().map(webhook_out).collect(),
    }
}
fn track_config_in(v: &pb::TrackEgressConfig) -> core::TrackConfigPolicy {
    core::TrackConfigPolicy {
        source: None,
        encoding: match v.encoding.as_ref() {
            Some(pb::track_egress_config::Encoding::Preset(p)) => {
                Some(core::RecordingEncoding::Preset(*p))
            }
            Some(pb::track_egress_config::Encoding::Advanced(a)) => {
                Some(core::RecordingEncoding::Advanced(advanced_in(a)))
            }
            None => None,
        },
        outputs: outputs_in(&v.outputs),
        storage: v.storage.as_ref().map(storage_config_in),
        webhooks: v.webhooks.iter().map(webhook_in).collect(),
    }
}
fn track_config_out(v: &core::TrackConfigPolicy) -> pb::TrackEgressConfig {
    pb::TrackEgressConfig {
        encoding: v.encoding.as_ref().map(|e| match e {
            core::RecordingEncoding::Preset(p) => pb::track_egress_config::Encoding::Preset(*p),
            core::RecordingEncoding::Advanced(a) => {
                pb::track_egress_config::Encoding::Advanced(advanced_out(a))
            }
        }),
        outputs: outputs_out(&v.outputs),
        storage: v.storage.as_ref().map(storage_config_out),
        webhooks: v.webhooks.iter().map(webhook_out).collect(),
    }
}
/// The v2 `participant_egress`/`track_egress` alternatives are mirrored (`RoomInternal` fields 9/10
/// are what the publish-time builders read). The v2 `room_egress` alternative is a whole
/// `StartEgressRequest`, which has no core model, so it is carried as its own wire encoding and
/// re-emitted by `room_egress_out`; that keeps it present for the create-only launch that reads it.
///
/// A present-but-empty `StorageConfig` collapses to unset here, as it already does on the v1 legs
/// through `storage_in!`; every other field of the mirrored pair round-trips.
pub fn room_egress_in(v: &pb::RoomEgress) -> core::AutomaticRecording {
    use prost::Message;
    fn room_wire(request: &pb::StartEgressRequest) -> Vec<u8> {
        // Prost elides both signs of zero. Go preserves -0 in the advanced
        // options, including across the opaque room policy used by JWT refresh.
        if let Some(pb::start_egress_request::Encoding::Advanced(options)) = &request.encoding
            && options.key_frame_interval.to_bits() == (-0.0_f64).to_bits()
        {
            let mut base = request.clone();
            base.encoding = None;
            let mut wire = base.encode_to_vec();
            let mut advanced = options.encode_to_vec();
            prost::encoding::double::encode(10, &options.key_frame_interval, &mut advanced);
            prost::encoding::bytes::encode(6, &advanced, &mut wire);
            wire
        } else {
            request.encode_to_vec()
        }
    }
    core::AutomaticRecording {
        room: v.room.as_ref().map(composite_in),
        participant: v.participant.as_ref().map(participant_in),
        tracks: v.tracks.as_ref().map(track_in),
        participant_config: v.participant_egress.as_ref().map(participant_config_in),
        track_config: v.track_egress.as_ref().map(track_config_in),
        room_egress_wire: v.room_egress.as_ref().map(room_wire),
    }
}
/// The create request and RoomInternal use different names for the same
/// four policies. Keep only the selected child, never the entire room.
pub(crate) fn retain_launch_options(
    policy: &mut core::AutomaticRecording,
    wire: &crate::sip::wire::PreservedMessage,
    internal: bool,
) {
    let capture = |public, stored| {
        wire.nested(if internal { stored } else { public })
            .filter(|child| child.has_unknown())
            .map(|child| core::RecordingSource(child.encode_to_vec().into()))
    };
    if let Some(p) = &mut policy.participant {
        p.source = capture("participant", "participant_egress");
    }
    if let Some(p) = &mut policy.tracks {
        p.source = capture("tracks", "track_egress");
    }
    if let Some(p) = &mut policy.participant_config {
        p.source = capture("participant_egress", "participant_egress_config");
    }
    if let Some(p) = &mut policy.track_config {
        p.source = capture("track_egress", "track_egress_config");
    }
}

/// Match egress/auto.go: copy only submessages shared by config and
/// request. The envelope, media selector and expanded filenames are new.
pub(crate) fn launch_wire<C, R>(
    message: R,
    source: Option<&core::RecordingSource>,
) -> crate::workers::preserved::WireValue<R>
where
    C: prost::Name,
    R: prost::Message + prost::Name + Default,
{
    use crate::{sip::wire::PreservedMessage, workers::preserved::WireValue};
    let mut result = WireValue::from_message(message);
    let Some(config) = source.and_then(|s| PreservedMessage::decode(&C::full_name(), &s.0).ok()) else {
        return result;
    };
    if let Some(mut file) = result.wire.nested("file") {
        for name in ["s3", "gcp", "azure", "aliOSS"] {
            if let Some(provider) = config.nested(name) {
                file.replace_nested(name, Some(&provider));
            }
        }
        result.wire.replace_nested("file", Some(&file));
    } else {
        for name in ["advanced", "storage"] {
            if let Some(value) = config.nested(name) {
                result.wire.replace_nested(name, Some(&value));
            }
        }
        for name in ["outputs", "webhooks", "file_outputs", "segment_outputs"] {
            let values = config.repeated(name);
            if !values.is_empty() {
                result.wire.replace_repeated(name, values);
            }
        }
    }
    result
}

fn room_request(v: &core::AutomaticRecording) -> Option<pb::StartEgressRequest> {
    use prost::Message;
    // An undecodable carrier outside this projection reads as an absent v2 leg.
    pb::StartEgressRequest::decode(v.room_egress_wire.as_deref()?).ok()
}

pub fn room_egress_out(v: &core::AutomaticRecording) -> pb::RoomEgress {
    let room_egress = room_request(v);
    pb::RoomEgress {
        room: v.room.as_ref().map(composite_out),
        participant: v.participant.as_ref().map(participant_out),
        tracks: v.tracks.as_ref().map(track_out),
        room_egress,
        participant_egress: v.participant_config.as_ref().map(participant_config_out),
        track_egress: v.track_config.as_ref().map(track_config_out),
    }
}

/// `protocol@74479d5d egress/auto.go:42-64`, the v2 branch of `AutoParticipantRequest`: the config's
/// outputs, storage and webhooks move onto the request verbatim, and `participantSource`
/// (`auto.go:81-91`) is the only invented part.
pub fn auto_participant_request_v2(
    cfg: &core::ParticipantConfigPolicy,
    room_name: &str,
    identity: &str,
) -> pb::StartEgressRequest {
    let media = pb::MediaSource {
        video: Some(pb::media_source::Video::ParticipantVideo(
            pb::ParticipantVideo {
                identity: identity.into(),
                prefer_screen_share: cfg.prefer_screen_share,
            },
        )),
        audio: Some(pb::AudioConfig {
            routes: vec![pb::AudioRoute {
                r#match: Some(pb::audio_route::Match::ParticipantIdentity(identity.into())),
                ..Default::default()
            }],
            ..Default::default()
        }),
        data: cfg.capture_data.then(|| pb::DataConfig {
            selectors: vec![pb::DataSelector {
                r#match: Some(pb::data_selector::Match::ParticipantIdentity(
                    identity.into(),
                )),
                ..Default::default()
            }],
            ..Default::default()
        }),
    };
    start_egress_v2(
        room_name,
        media,
        outputs_out(&cfg.outputs),
        cfg.storage.as_ref(),
        &cfg.webhooks,
        cfg.encoding.as_ref(),
    )
}

/// `protocol@74479d5d egress/auto.go:93-133`, the v2 branch of `AutoTrackRequest`. The published
/// track's SID is the substitution value (the v1 branch keeps the token), and it lands in four path
/// fields across the four output shapes.
pub fn auto_track_request_v2(
    cfg: &core::TrackConfigPolicy,
    room_name: &str,
    track_id: &str,
    audio: bool,
) -> pb::StartEgressRequest {
    let media = if audio {
        pb::MediaSource {
            audio: Some(pb::AudioConfig {
                routes: vec![pb::AudioRoute {
                    r#match: Some(pb::audio_route::Match::TrackId(track_id.into())),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    } else {
        pb::MediaSource {
            video: Some(pb::media_source::Video::VideoTrackId(track_id.into())),
            ..Default::default()
        }
    };
    let outputs: Vec<pb::Output> = cfg
        .outputs
        .iter()
        .map(|o| {
            let mut out = output_out(o);
            match out.config.as_mut() {
                Some(pb::output::Config::File(f)) => {
                    f.filepath = core::track_id_filepath(&f.filepath, track_id)
                }
                Some(pb::output::Config::Segments(s)) => {
                    s.filename_prefix = core::track_id_filepath(&s.filename_prefix, track_id);
                    s.playlist_name = core::track_id_filepath(&s.playlist_name, track_id);
                    s.live_playlist_name = core::track_id_filepath(&s.live_playlist_name, track_id);
                }
                Some(pb::output::Config::Images(i)) => {
                    i.filename_prefix = core::track_id_filepath(&i.filename_prefix, track_id)
                }
                _ => {}
            }
            out
        })
        .collect();
    start_egress_v2(
        room_name,
        media,
        outputs,
        cfg.storage.as_ref(),
        &cfg.webhooks,
        cfg.encoding.as_ref(),
    )
}

fn start_egress_v2(
    room_name: &str,
    media: pb::MediaSource,
    outputs: Vec<pb::Output>,
    storage: Option<&core::UploadDestination>,
    webhooks: &[core::RecordingWebhook],
    encoding: Option<&core::RecordingEncoding>,
) -> pb::StartEgressRequest {
    pb::StartEgressRequest {
        room_name: room_name.into(),
        source: Some(pb::start_egress_request::Source::Media(media)),
        encoding: encoding.map(|e| match e {
            core::RecordingEncoding::Preset(p) => pb::start_egress_request::Encoding::Preset(*p),
            core::RecordingEncoding::Advanced(a) => {
                pb::start_egress_request::Encoding::Advanced(advanced_out(a))
            }
        }),
        outputs,
        storage: storage.map(storage_config_out),
        webhooks: webhooks.iter().map(webhook_out).collect(),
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

/// Decode provenance once, before catalog locking. The typed request already
/// owns all known options, so retain only configs with worker extensions.
pub(crate) fn create_egress_extensions(raw: &[u8]) -> Option<crate::sip::wire::PreservedMessage> {
    use prost::Name;
    crate::sip::wire::PreservedMessage::decode(&pb::CreateRoomRequest::full_name(), raw)
        .ok()?
        .nested("egress")
        .filter(|config| config.has_unknown())
}

/// Go clones the explicit room request, including fields only the worker
/// understands. Keep those extensions on the selected arm only. WireValue
/// overlays the resolved policy and allocated room name when sending.
pub(crate) fn room_start_from_create(
    leg: &core::RoomRecordingLeg,
    room_name: &str,
    id: String,
    extensions: Option<&crate::sip::wire::PreservedMessage>,
) -> Result<crate::workers::preserved::WireValue<lk_protocol::rpc::StartEgressRequest>, &'static str> {
    // A leg was selected. Decode failure cannot mean recording was disabled.
    let mut start = room_start_wire(leg, room_name, id)
        .ok_or("automatic recording request could not be decoded")?;
    let (source, destination) = match leg {
        core::RoomRecordingLeg::Composite(_) => ("room", "room_composite"),
        core::RoomRecordingLeg::StartEgress(_) => ("room_egress", "egress"),
    };
    if let Some(original) = extensions.and_then(|config| config.nested(source)) {
        start.wire.replace_nested(destination, Some(&original));
    }
    Ok(start)
}

/// The create-only room launch for one resolved leg, as the internal frame the egress bus carries.
/// Both arms take the allocated room name, never a name looked up after awaiting a worker, and the
/// wrapper ids come from the caller as in `pkg/service/roommanager.go:773` and `pkg/service/egress.go:253`.
pub fn room_start_wire(
    leg: &core::RoomRecordingLeg,
    room_name: &str,
    id: String,
) -> Option<crate::workers::preserved::WireValue<lk_protocol::rpc::StartEgressRequest>> {
    use crate::workers::preserved::WireValue;
    match leg {
        core::RoomRecordingLeg::Composite(policy) => {
            let mut composite = composite_out(policy);
            composite.room_name = room_name.to_string();
            Some(crate::workers::egress::wrap_room_wire(
                crate::workers::preserved::WireValue::from_message(composite),
                id,
            ))
        }
        core::RoomRecordingLeg::StartEgress(raw) => {
            let mut request = WireValue::<pb::StartEgressRequest>::decode(raw).ok()?;
            request.message.room_name = room_name.to_owned();
            Some(crate::workers::egress::wrap_start_wire(request, id))
        }
    }
}

/// `egress/redact.go` reaches the upload oneof of four carrier messages through Go's `UploadRequest`
/// interface; the variant paths differ per message, so each is named at the call site.
macro_rules! redact_upload {
    ($value:expr, $m:ident, $f:ident) => {
        match $value {
            Some(pb::$m::$f::S3(v)) => redact_s3(v),
            Some(pb::$m::$f::Gcp(v)) => redact_gcp(v),
            Some(pb::$m::$f::Azure(v)) => redact_azure(v),
            Some(pb::$m::$f::AliOss(v)) => redact_ali(v),
            None => {}
        }
    };
}

/// `pkg/rtc/egress.go:55-66`: the automatic-launch failure webhook carries the request the egress
/// service was handed, after `egress/redact.go` has replaced every upload secret in it. The wire
/// request keeps its credentials (the RPC was already attempted with them); only the copy that goes
/// to the customer's webhook endpoint is masked, and the arms Go does not name stay verbatim.
pub fn redact_auto_failure_request(info: &mut pb::EgressInfo) {
    let Some(request) = info.request.as_mut() else {
        return;
    };
    match request {
        pb::egress_info::Request::Egress(v2) => redact_start_egress_request(v2),
        pb::egress_info::Request::Participant(v1) => redact_participant_request(v1),
        pb::egress_info::Request::Track(v1) => redact_track_request(v1),
        _ => {}
    }
}

/// `egress/redact.go:23-31 RedactStartEgressRequest`.
fn redact_start_egress_request(req: &mut pb::StartEgressRequest) {
    redact_storage(req.storage.as_mut());
    for output in &mut req.outputs {
        redact_storage(output.storage.as_mut());
        if let Some(pb::output::Config::Stream(stream)) = output.config.as_mut() {
            redact_stream_keys(stream);
        }
    }
}

/// `egress/redact.go:75-95 RedactEncodedOutputs` for the one automatic arm that reaches it.
/// Upstream masks a plural list only when it holds exactly one entry, so a room configured with two
/// file targets reports both verbatim; that quirk is part of the observable body.
fn redact_participant_request(req: &mut pb::ParticipantEgressRequest) {
    if req.file_outputs.len() == 1 {
        redact_upload!(
            req.file_outputs[0].output.as_mut(),
            encoded_file_output,
            Output
        );
    }
    if req.segment_outputs.len() == 1 {
        redact_upload!(
            req.segment_outputs[0].output.as_mut(),
            segmented_file_output,
            Output
        );
    }
    if req.stream_outputs.len() == 1 {
        redact_stream_keys(&mut req.stream_outputs[0]);
    }
    if req.image_outputs.len() == 1 {
        redact_upload!(req.image_outputs[0].output.as_mut(), image_output, Output);
    }
    // `EncodedOutputDeprecated` is a singular file/stream/segments carrier, which a
    // `ParticipantEgressRequest` is not, so Go's last branch is inert on this arm.
}

/// `egress/redact.go:96-105 RedactDirectOutputs`.
fn redact_track_request(req: &mut pb::TrackEgressRequest) {
    match req.output.as_mut() {
        Some(pb::track_egress_request::Output::File(file)) => {
            redact_upload!(file.output.as_mut(), direct_file_output, Output)
        }
        Some(pb::track_egress_request::Output::WebsocketUrl(url)) => {
            *url = crate::webhook::delivery::redact_query_values(url);
        }
        None => {}
    }
}

/// `egress/redact.go:33-64 RedactUpload`, over the `StorageConfig` carrier. The first named provider
/// wins, as upstream's if-chain returns.
fn redact_storage(storage: Option<&mut pb::StorageConfig>) {
    let Some(config) = storage else {
        return;
    };
    redact_upload!(config.provider.as_mut(), storage_config, Provider);
}

fn redact_s3(v: &mut pb::S3Upload) {
    redact_field(&mut v.access_key, "{access_key}");
    redact_field(&mut v.secret, "{secret}");
    redact_field(&mut v.assume_role_external_id, "{external_id}");
    redact_field(&mut v.session_token, "{session_token}");
    if let Some(proxy) = v.proxy.as_mut() {
        redact_field(&mut proxy.password, "{proxy_password}");
    }
}

fn redact_gcp(v: &mut pb::GcpUpload) {
    redact_field(&mut v.credentials, "{credentials}");
    if let Some(proxy) = v.proxy.as_mut() {
        redact_field(&mut proxy.password, "{proxy_password}");
    }
}

fn redact_azure(v: &mut pb::AzureBlobUpload) {
    redact_field(&mut v.account_name, "{account_name}");
    redact_field(&mut v.account_key, "{account_key}");
}

fn redact_ali(v: &mut pb::AliOssUpload) {
    redact_field(&mut v.access_key, "{access_key}");
    redact_field(&mut v.secret, "{secret}");
}

/// `utils.Redact`: a set value becomes the placeholder name, an empty one stays empty.
fn redact_field(value: &mut String, name: &str) {
    if !value.is_empty() {
        *value = name.to_string();
    }
}

/// `egress/redact.go:107-115 RedactStreamKeys`.
fn redact_stream_keys(stream: &mut pb::StreamOutput) {
    for url in &mut stream.urls {
        if let Some(masked) = redact_stream_key(url) {
            *url = masked;
        }
    }
    for destination in &mut stream.destinations {
        if let Some(masked) = redact_stream_key(&destination.url) {
            destination.url = masked;
        }
    }
}

/// `utils.RedactStreamKey` (`utils/redact.go:29-45`), which reports "nothing was masked" by
/// returning false, leaving the URL exactly as it arrived.
fn redact_stream_key(url: &str) -> Option<String> {
    // Go's regexp whitespace class is ASCII-only. Unicode spaces can be part
    // of a stream key and must not bypass masking.
    static SHORT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(mux|twitch)://([^\t\n\f\r ]+)$").expect("static shorthand pattern")
    });
    static RTMP: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(rtmps?://)(.*/)(.*/)([^\t\n\f\r ]*)( live=1)?$")
            .expect("static rtmp pattern")
    });
    if let Some(caps) = SHORT.captures(url) {
        return Some(format!("{}://{}", &caps[1], redact_identifier(&caps[2])));
    }
    if let Some(caps) = RTMP.captures(url) {
        // Go joins the five groups after replacing the fourth, and a group that did not
        // participate joins as the empty string it holds there.
        let tail = caps.get(5).map_or("", |m| m.as_str());
        return Some(format!(
            "{}{}{}{}{}",
            &caps[1],
            &caps[2],
            &caps[3],
            redact_identifier(&caps[4]),
            tail
        ));
    }
    let masked = crate::webhook::delivery::redact_query_values(url);
    (masked != url).then_some(masked)
}

/// Go measures both the threshold and the visible edges in bytes. Replace
/// incomplete UTF-8 at a cut instead of exposing additional key characters.
fn redact_identifier(identifier: &str) -> String {
    let bytes = identifier.as_bytes();
    let keep = (bytes.len() / 3).min(3);
    let prefix = String::from_utf8_lossy(&bytes[..keep]);
    let suffix = String::from_utf8_lossy(&bytes[bytes.len() - keep..]);
    format!("{{{prefix}...{suffix}}}")
}

// The allocator inspects presence and output shape only. Keep the two entry
// points on the same ordered checks without cloning upload keys or webhooks.
struct ParticipantShape {
    outputs: usize,
    capture_data: bool,
    single_mcap: bool,
}

struct EgressShape<'a> {
    room: bool,
    participant: bool,
    tracks: bool,
    room_egress: Option<&'a pb::StartEgressRequest>,
    participant_egress: Option<ParticipantShape>,
    track_outputs: Option<usize>,
}

pub fn validate_recording_shape(cfg: &core::AutomaticRecording) -> Result<(), String> {
    let room = room_request(cfg);
    validate_shape(EgressShape {
        room: cfg.room.is_some(),
        participant: cfg.participant.is_some(),
        tracks: cfg.tracks.is_some(),
        room_egress: room.as_ref(),
        participant_egress: cfg.participant_config.as_ref().map(|p| ParticipantShape {
            outputs: p.outputs.len(),
            capture_data: p.capture_data,
            single_mcap: matches!(p.outputs.as_slice(),
                [core::ConfigOutput { kind: core::ConfigOutputKind::File(f), .. }]
                    if f.file_type == pb::EncodedFileType::Mcap as i32),
        }),
        track_outputs: cfg.track_config.as_ref().map(|t| t.outputs.len()),
    })
}

pub fn validate_room_egress(cfg: &pb::RoomEgress) -> Result<(), String> {
    validate_shape(EgressShape {
        room: cfg.room.is_some(),
        participant: cfg.participant.is_some(),
        tracks: cfg.tracks.is_some(),
        room_egress: cfg.room_egress.as_ref(),
        participant_egress: cfg.participant_egress.as_ref().map(|p| ParticipantShape {
            outputs: p.outputs.len(),
            capture_data: p.capture_data,
            single_mcap: matches!(p.outputs.as_slice(),
                [pb::Output { config: Some(pb::output::Config::File(f)), .. }]
                    if f.file_type == pb::EncodedFileType::Mcap as i32),
        }),
        track_outputs: cfg.track_egress.as_ref().map(|t| t.outputs.len()),
    })
}

// Go validates all v1/v2 conflicts before inspecting individual outputs.
fn validate_shape(cfg: EgressShape<'_>) -> Result<(), String> {
    if cfg.room && cfg.room_egress.is_some() {
        return Err("room and room_egress are mutually exclusive".into());
    }
    if cfg.participant && cfg.participant_egress.is_some() {
        return Err("participant and participant_egress are mutually exclusive".into());
    }
    if cfg.tracks && cfg.track_outputs.is_some() {
        return Err("tracks and track_egress are mutually exclusive".into());
    }
    if let Some(re) = cfg.room_egress {
        if re.source.is_none() {
            return Err("room_egress requires a source".into());
        }
        if re.outputs.is_empty() {
            return Err("room_egress requires an output".into());
        }
    }
    if let Some(pe) = cfg.participant_egress {
        if pe.outputs == 0 {
            return Err("participant_egress requires an output".into());
        }
        if pe.capture_data && !pe.single_mcap {
            return Err(
                "participant_egress capture_data requires a single MCAP file output".into(),
            );
        }
    }
    if cfg.track_outputs == Some(0) {
        return Err("track_egress requires an output".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn v2_launch_preserves_empty_storage_and_absent_siblings() {
        let outputs = vec![
            pb::Output {
                storage: Some(Default::default()),
                ..Default::default()
            },
            pb::Output::default(),
        ];
        let input = pb::RoomEgress {
            participant_egress: Some(pb::ParticipantEgressConfig {
                storage: Some(Default::default()),
                outputs: outputs.clone(),
                ..Default::default()
            }),
            track_egress: Some(pb::TrackEgressConfig {
                outputs: outputs.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let policy = room_egress_in(&input);
        assert_eq!(room_egress_out(&policy), input);
        let participant = auto_participant_request_v2(
            policy.participant_config.as_ref().unwrap(), "room", "publisher",
        );
        let track = auto_track_request_v2(policy.track_config.as_ref().unwrap(), "room", "TR_1", true);
        assert_eq!(participant.storage, Some(Default::default()));
        assert_eq!(track.storage, None);
        assert_eq!(participant.outputs, outputs);
        assert_eq!(track.outputs, outputs);
    }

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
        assert!(file.disable_manifest);
        assert!(matches!(
            file.output,
            Some(pb::direct_file_output::Output::AliOss(_))
        ));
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

    /// `egress/auto.go:142-155` copies the destination *and* `disable_manifest` from
    /// `AutoTrackEgress` into the launched `DirectFileOutput`. Dropping an arm silently
    /// records to the egress worker's default destination, and dropping the flag uploads
    /// a manifest the room policy disabled.
    #[test]
    fn auto_track_request_carries_every_destination_arm_and_the_manifest_flag() {
        let s3 = || pb::S3Upload {
            bucket: "bucket".into(),
            region: "region".into(),
            ..Default::default()
        };
        let gcp = || pb::GcpUpload {
            bucket: "bucket".into(),
            ..Default::default()
        };
        let azure = || pb::AzureBlobUpload {
            container_name: "container".into(),
            ..Default::default()
        };
        let ali = || pb::AliOssUpload {
            bucket: "bucket".into(),
            ..Default::default()
        };
        let arms = [
            (
                auto_track_egress::Output::S3(s3()),
                pb::direct_file_output::Output::S3(s3()),
            ),
            (
                auto_track_egress::Output::Gcp(gcp()),
                pb::direct_file_output::Output::Gcp(gcp()),
            ),
            (
                auto_track_egress::Output::Azure(azure()),
                pb::direct_file_output::Output::Azure(azure()),
            ),
            (
                auto_track_egress::Output::AliOss(ali()),
                pb::direct_file_output::Output::AliOss(ali()),
            ),
        ];
        for (source, expected) in arms {
            let policy = track_in(&pb::AutoTrackEgress {
                filepath: "a/b".into(),
                disable_manifest: true,
                output: Some(source),
            });
            let request = track_request(&policy, "room", "TR_1");
            let Some(pb::track_egress_request::Output::File(file)) = request.output else {
                panic!("auto-track launch always emits the file variant")
            };
            // `egress/auto.go:143` hands `trackFilepath` the token itself instead of the track SID,
            // so a v1 auto-track launch never resolves `{track_id}`; the egress service does.
            assert_eq!(file.filepath, "a/b-{track_id}");
            assert!(file.disable_manifest);
            assert_eq!(file.output, Some(expected));
        }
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
                "participant pair precedes missing room source",
                pb::RoomEgress {
                    room_egress: Some(room(false, vec![])),
                    participant: Some(pb::AutoParticipantEgress::default()),
                    participant_egress: Some(participant(false, vec![mcap()])),
                    ..Default::default()
                },
                Some("participant and participant_egress are mutually exclusive"),
            ),
            (
                "tracks pair precedes missing room source",
                pb::RoomEgress {
                    room_egress: Some(room(false, vec![])),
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
            assert_eq!(validate_recording_shape(&room_egress_in(&cfg)), got, "{name}");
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

    #[test]
    fn auto_egress_room_keeps_unknown_worker_fields_across_name_rewrite() {
        use crate::workers::preserved::WireValue;
        use prost::Message;
        let mut leg = pb::StartEgressRequest {
            room_name: "template".into(),
            ..Default::default()
        }.encode_to_vec();
        let known = pb::CreateRoomRequest {
            egress: Some(pb::RoomEgress {
                room_egress: Some(pb::StartEgressRequest::decode(leg.as_slice()).unwrap()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(create_egress_extensions(&known.encode_to_vec()).is_none());
        // Unknown field 500, varint 7, from a newer client.
        leg.extend_from_slice(&[0xa0, 0x1f, 7]);
        let wire = WireValue::<pb::StartEgressRequest>::decode(&leg).unwrap();
        let mut egress = WireValue::from_message(pb::RoomEgress::default());
        egress.wire.replace_nested("room_egress", Some(&wire.wire));
        let mut create = WireValue::from_message(pb::CreateRoomRequest::default());
        create.wire.replace_nested("egress", Some(&egress.wire));
        let raw = create.wire.encode_to_vec();
        let start = room_start_from_create(
            &core::RoomRecordingLeg::StartEgress(wire.message.encode_to_vec()),
            "actual",
            "EG_1".into(),
            create_egress_extensions(&raw).as_ref(),
        ).unwrap();
        let sent = WireValue::<lk_protocol::rpc::StartEgressRequest>::decode(&start.encode()).unwrap();
        let child = sent.wire.nested("egress").unwrap();
        assert_eq!(child.project::<pb::StartEgressRequest>().room_name, "actual");
        assert!(crate::test_support::wire_field_numbers(&child.encode_to_vec()).contains(&500));
    }

    /// `RoomEgress.room_egress` (field 4) is what a token carries for the join-side room launch, and
    /// this projection is the only route from a verified claim to `signal_create_request`. Dropping it
    /// is the measured `b-token-v2-room` gap: the sealed binary sent nothing where Go sends the request.
    #[test]
    fn v2_room_leg_survives_the_projection_as_wire_bytes() {
        use prost::Message;
        let cfg = pb::StartEgressRequest {
            room_name: "token-room".into(),
            source: Some(pb::start_egress_request::Source::Media(pb::MediaSource {
                video: Some(pb::media_source::Video::VideoTrackId("TR_synthetic".into())),
                ..Default::default()
            })),
            encoding: Some(pb::start_egress_request::Encoding::Preset(
                pb::EncodingOptionsPreset::H2641080p30 as i32,
            )),
            outputs: vec![pb::Output {
                config: Some(pb::output::Config::File(pb::FileOutput {
                    file_type: pb::EncodedFileType::Mp4 as i32,
                    filepath: "r/{time}.mp4".into(),
                    ..Default::default()
                })),
                storage: Some(storage(pb::storage_config::Provider::S3(s3()))),
            }],
            ..Default::default()
        };
        let value = pb::RoomEgress {
            room_egress: Some(cfg.clone()),
            ..Default::default()
        };
        let domain = room_egress_in(&value);
        assert_eq!(domain.room_egress_wire, Some(cfg.encode_to_vec()));
        assert_eq!(
            room_egress_out(&domain),
            value,
            "field 4 re-emits, including the legs this projection cannot name"
        );
        let empty = pb::RoomEgress {
            room_egress: Some(pb::StartEgressRequest::default()),
            ..Default::default()
        };
        assert_eq!(
            room_egress_out(&room_egress_in(&empty)),
            empty,
            "a present-but-empty v2 leg stays present: it is what the builders read"
        );
        assert!(
            room_egress_in(&pb::RoomEgress::default())
                .room_egress_wire
                .is_none()
        );
        let mut corrupt = room_egress_in(&value);
        corrupt.room_egress_wire = Some(vec![0xff]);
        assert!(
            room_egress_out(&corrupt).room_egress.is_none(),
            "unreadable carrier bytes read as no v2 leg rather than panicking"
        );
    }

    #[test]
    fn selected_room_recording_cannot_silently_disappear_on_decode_failure() {
        let result = room_start_from_create(
            &core::RoomRecordingLeg::StartEgress(vec![0xff]),
            "actual",
            "EG_1".into(),
            None,
        );
        assert_eq!(result.err(), Some("automatic recording request could not be decoded"));
    }

    /// One resolved leg becomes one bus frame: the composite keeps the deprecated arm 5, the carrier
    /// takes arm 16, and both carry the allocated room name rather than the configured one.
    #[test]
    fn room_start_wire_emits_the_selected_arm_with_the_allocated_name() {
        use prost::Message;
        use rtc_core::auto_egress as core;
        let cfg = pb::StartEgressRequest {
            room_name: "configured-room".into(),
            source: Some(pb::start_egress_request::Source::Template(
                pb::TemplateSource {
                    layout: "grid".into(),
                    audio_only: true,
                    ..Default::default()
                },
            )),
            outputs: vec![pb::Output {
                config: Some(pb::output::Config::File(pb::FileOutput {
                    file_type: pb::EncodedFileType::Mp4 as i32,
                    filepath: "r/{room_name}.mp4".into(),
                    ..Default::default()
                })),
                storage: Some(storage(pb::storage_config::Provider::S3(s3()))),
            }],
            ..Default::default()
        };
        let mut v2 = room_start_wire(
            &core::RoomRecordingLeg::StartEgress(cfg.encode_to_vec()),
            "allocated-room",
            "EG_v2".into(),
        )
        .expect("a decodable carrier launches");
        let lk_protocol::rpc::start_egress_request::Request::Egress(req) =
            v2.message.request.clone().expect("arm set")
        else {
            panic!("the v2 leg must use the egress arm")
        };
        assert_eq!(req.room_name, "allocated-room");
        assert_eq!(
            req.outputs, cfg.outputs,
            "the configured request is forwarded"
        );
        assert_eq!(v2.message.egress_id, "EG_v2");
        // The call site supplies the allocated RoomSID, as `roommanager.go:773` does.
        v2.message.room_id = "RM_allocated".into();
        let mut arms = crate::test_support::wire_field_numbers(&v2.encode());
        arms.sort_unstable();
        assert_eq!(arms, vec![1, 3, 16], "never the deprecated composite arm");

        let mut v1 = room_start_wire(
            &core::RoomRecordingLeg::Composite(core::RoomCompositeRecordingPolicy {
                room_name: "configured-room".into(),
                audio_only: true,
                ..Default::default()
            }),
            "allocated-room",
            "EG_v1".into(),
        )
        .expect("the composite always builds");
        let lk_protocol::rpc::start_egress_request::Request::RoomComposite(composite) =
            v1.message.request.clone().expect("arm set")
        else {
            panic!("the v1 leg must use the composite arm")
        };
        assert_eq!(
            (composite.room_name.as_str(), composite.audio_only),
            ("allocated-room", true)
        );
        v1.message.room_id = "RM_allocated".into();
        let mut arms = crate::test_support::wire_field_numbers(&v1.encode());
        arms.sort_unstable();
        assert_eq!(arms, vec![1, 3, 5], "the v1 leg keeps arm 5");

        assert!(
            room_start_wire(
                &core::RoomRecordingLeg::StartEgress(vec![0xff]),
                "allocated-room",
                "EG_x".into()
            )
            .is_none(),
            "an unreadable carrier launches nothing rather than panicking"
        );
    }

    /// The allocator runs `egress/auto.go:181-211 ValidateRoomEgress` on the request's own egress. With
    /// field 4 preserved, the room-pair and source/output clauses become reachable from a token, which
    /// is where Go has always applied them; a projection that hid them would silently accept the shape.
    #[test]
    fn a_carried_v2_room_leg_reaches_the_allocator_shape_check() {
        let pair = pb::RoomEgress {
            room: Some(pb::RoomCompositeEgressRequest {
                audio_only: true,
                ..Default::default()
            }),
            room_egress: Some(pb::StartEgressRequest {
                source: Some(pb::start_egress_request::Source::Media(pb::MediaSource {
                    video: Some(pb::media_source::Video::VideoTrackId("TR_synthetic".into())),
                    ..Default::default()
                })),
                outputs: vec![pb::Output {
                    config: Some(pb::output::Config::File(pb::FileOutput {
                        filepath: "r/{time}.mp4".into(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let projected = room_egress_out(&room_egress_in(&pair));
        assert_eq!(
            validate_room_egress(&pair),
            validate_room_egress(&projected)
        );
        assert_eq!(
            validate_room_egress(&projected).unwrap_err(),
            "room and room_egress are mutually exclusive"
        );
    }

    fn s3() -> pb::S3Upload {
        pb::S3Upload {
            access_key: "AKIA".into(),
            secret: "s3cret".into(),
            session_token: "TOKEN".into(),
            assume_role_external_id: "EXT".into(),
            proxy: Some(pb::ProxyConfig {
                url: "http://proxy.invalid".into(),
                password: "p@ss".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    fn storage(provider: pb::storage_config::Provider) -> pb::StorageConfig {
        pb::StorageConfig {
            provider: Some(provider),
        }
    }

    /// `pkg/rtc/egress.go:56-60` + `egress/redact.go:23-31`: the v2 body loses the request storage,
    /// every output's storage and each stream key, and unlike the v1 plural lists this runs on all
    /// outputs rather than only a single-entry list.
    #[test]
    fn failure_webhook_masks_v2_storage_and_stream_keys_on_every_output() {
        let mut info = pb::EgressInfo {
            request: Some(pb::egress_info::Request::Egress(pb::StartEgressRequest {
                room_name: "room".into(),
                storage: Some(storage(pb::storage_config::Provider::S3(s3()))),
                outputs: vec![
                    pb::Output {
                        config: Some(pb::output::Config::File(pb::FileOutput {
                            filepath: "a.mp4".into(),
                            ..Default::default()
                        })),
                        storage: Some(storage(pb::storage_config::Provider::Gcp(pb::GcpUpload {
                            credentials: "{}".into(),
                            bucket: "b".into(),
                            ..Default::default()
                        }))),
                    },
                    pb::Output {
                        config: Some(pb::output::Config::Stream(pb::StreamOutput {
                            protocol: pb::StreamProtocol::Rtmp as i32,
                            urls: vec!["rtmp://host/app/KEY123456789".into()],
                            destinations: vec![pb::StreamDestination {
                                id: "d".into(),
                                url: "mux://abcdefghij".into(),
                            }],
                        })),
                        storage: Some(storage(pb::storage_config::Provider::AliOss(
                            pb::AliOssUpload {
                                access_key: "ALI-AK".into(),
                                secret: "ALI-SK".into(),
                                ..Default::default()
                            },
                        ))),
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        };
        redact_auto_failure_request(&mut info);
        let Some(pb::egress_info::Request::Egress(req)) = info.request else {
            panic!("v2 arm expected")
        };
        let Some(pb::storage_config::Provider::S3(v)) = &req.storage.as_ref().unwrap().provider
        else {
            panic!("s3 provider expected")
        };
        assert_eq!(
            (v.access_key.as_str(), v.secret.as_str()),
            ("{access_key}", "{secret}")
        );
        assert_eq!(
            (v.session_token.as_str(), v.assume_role_external_id.as_str()),
            ("{session_token}", "{external_id}")
        );
        assert_eq!(v.proxy.as_ref().unwrap().password, "{proxy_password}");
        let first = &req.outputs[0];
        let Some(pb::storage_config::Provider::Gcp(gcp)) =
            &first.storage.as_ref().unwrap().provider
        else {
            panic!("gcp provider expected")
        };
        assert_eq!(gcp.credentials, "{credentials}");
        assert_eq!(gcp.bucket, "b", "only the secret fields are masked");
        let second = &req.outputs[1];
        let Some(pb::output::Config::Stream(stream)) = &second.config else {
            panic!("stream output expected")
        };
        assert_eq!(stream.urls, vec!["rtmp://host/app/{KEY...789}"]);
        assert_eq!(stream.destinations[0].url, "mux://{abc...hij}");
        let Some(pb::storage_config::Provider::AliOss(ali)) =
            &second.storage.as_ref().unwrap().provider
        else {
            panic!("aliOSS provider expected")
        };
        assert_eq!(
            (ali.access_key.as_str(), ali.secret.as_str()),
            ("{access_key}", "{secret}")
        );
    }

    /// `egress/redact.go:75-95` masks a plural list only when it holds exactly one entry, so a
    /// two-target room reports both bodies verbatim. Reproducing the quirk keeps the webhook bytes
    /// comparable; "improving" it would be a new divergence.
    #[test]
    fn failure_webhook_masks_a_single_v1_participant_output_but_not_two() {
        for count in [1, 2] {
            let mut info = pb::EgressInfo {
                request: Some(pb::egress_info::Request::Participant(
                    pb::ParticipantEgressRequest {
                        room_name: "room".into(),
                        identity: "alice".into(),
                        file_outputs: (0..count)
                            .map(|_| pb::EncodedFileOutput {
                                filepath: format!("f{count}.mp4"),
                                output: Some(pb::encoded_file_output::Output::S3(s3())),
                                ..Default::default()
                            })
                            .collect(),
                        segment_outputs: vec![pb::SegmentedFileOutput {
                            playlist_name: "p.m3u8".into(),
                            output: Some(pb::segmented_file_output::Output::Azure(
                                pb::AzureBlobUpload {
                                    account_name: "acct".into(),
                                    account_key: "key".into(),
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            };
            redact_auto_failure_request(&mut info);
            let Some(pb::egress_info::Request::Participant(req)) = info.request else {
                panic!("participant arm expected")
            };
            let Some(pb::encoded_file_output::Output::S3(v)) = &req.file_outputs[0].output else {
                panic!("s3 carrier expected")
            };
            assert_eq!(
                v.access_key == "{access_key}",
                count == 1,
                "the len==1 guard decides"
            );
        }
    }

    /// `egress/redact.go:96-105 RedactDirectOutputs`: the v1 track arm masks the `DirectFileOutput`
    /// carrier and the websocket URL's query values, and never the webhook signing keys.
    #[test]
    fn failure_webhook_masks_v1_track_credentials_and_websocket_query() {
        let mut info = pb::EgressInfo {
            request: Some(pb::egress_info::Request::Track(pb::TrackEgressRequest {
                room_name: "room".into(),
                track_id: "TR_1".into(),
                output: Some(pb::track_egress_request::Output::File(
                    pb::DirectFileOutput {
                        filepath: "t/TR_1.mp4".into(),
                        disable_manifest: true,
                        output: Some(pb::direct_file_output::Output::AliOss(pb::AliOssUpload {
                            access_key: "SYN-ALI-AK".into(),
                            secret: "SYN-ALI-SK".into(),
                            bucket: "s68-ali".into(),
                            ..Default::default()
                        })),
                    },
                )),
                webhooks: vec![pb::WebhookConfig {
                    url: "https://hook.invalid".into(),
                    signing_key: "whsec_keep".into(),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        };
        redact_auto_failure_request(&mut info);
        let Some(pb::egress_info::Request::Track(req)) = info.request else {
            panic!("track arm expected")
        };
        let Some(pb::track_egress_request::Output::File(file)) = &req.output else {
            panic!("file output expected")
        };
        assert_eq!(file.filepath, "t/TR_1.mp4");
        assert!(file.disable_manifest);
        let Some(pb::direct_file_output::Output::AliOss(ali)) = &file.output else {
            panic!("aliOSS carrier expected")
        };
        assert_eq!(
            (ali.access_key.as_str(), ali.secret.as_str()),
            ("{access_key}", "{secret}")
        );
        assert_eq!(ali.bucket, "s68-ali");
        assert_eq!(req.webhooks[0].signing_key, "whsec_keep");

        let mut ws = pb::EgressInfo {
            request: Some(pb::egress_info::Request::Track(pb::TrackEgressRequest {
                room_name: "room".into(),
                track_id: "TR_1".into(),
                output: Some(pb::track_egress_request::Output::WebsocketUrl(
                    "wss://ingest.invalid/live?token=SECRET&plain=".into(),
                )),
                ..Default::default()
            })),
            ..Default::default()
        };
        redact_auto_failure_request(&mut ws);
        let Some(pb::egress_info::Request::Track(req)) = ws.request else {
            panic!("track arm expected")
        };
        let Some(pb::track_egress_request::Output::WebsocketUrl(url)) = &req.output else {
            panic!("websocket output expected")
        };
        assert_eq!(url, "wss://ingest.invalid/live?token={...}&plain=");
    }

    /// An arm Go's switch does not name keeps its body verbatim, so the port must not over-redact.
    #[test]
    fn failure_webhook_leaves_the_arms_upstream_does_not_name() {
        let mut info = pb::EgressInfo {
            request: Some(pb::egress_info::Request::RoomComposite(
                pb::RoomCompositeEgressRequest {
                    room_name: "room".into(),
                    output: Some(pb::room_composite_egress_request::Output::File(
                        pb::EncodedFileOutput {
                            filepath: "r.mp4".into(),
                            output: Some(pb::encoded_file_output::Output::S3(s3())),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        redact_auto_failure_request(&mut info);
        let Some(pb::egress_info::Request::RoomComposite(req)) = info.request else {
            panic!("composite arm expected")
        };
        let Some(pb::room_composite_egress_request::Output::File(file)) = &req.output else {
            panic!("deprecated file carrier expected")
        };
        let Some(pb::encoded_file_output::Output::S3(v)) = &file.output else {
            panic!("s3 carrier expected")
        };
        assert_eq!(
            (v.access_key.as_str(), v.secret.as_str()),
            ("AKIA", "s3cret")
        );
    }

    /// `utils.RedactStreamKey` (`utils/redact.go:29-45`): shorthand first, then the RTMP form with
    /// its optional ` live=1` tail, then a query-value fallback that reports "unchanged" as false.
    #[test]
    fn stream_key_redaction_covers_each_upstream_shape() {
        for (input, expected) in [
            (
                "rtmp://host/app/KEY123456789",
                "rtmp://host/app/{KEY...789}",
            ),
            ("mux://abcdefghij", "mux://{abc...hij}"),
            ("mux://abc\u{a0}secretxyz", "mux://{abc...xyz}"),
            (
                "rtmps://host/app/abc\u{2003}secretxyz live=1",
                "rtmps://host/app/{abc...xyz} live=1",
            ),
            // `utils/redact.go:52-64` takes the widest edge that still leaves len >= i*3, so a
            // 3-char key keeps one char per edge and a 2-char key keeps none.
            ("twitch://key", "twitch://{k...y}"),
            ("twitch://ab", "twitch://{...}"),
            (
                "https://ingest.invalid/path?stream=SECRET",
                "https://ingest.invalid/path?stream={...}",
            ),
        ] {
            assert_eq!(
                redact_stream_key(input).as_deref(),
                Some(expected),
                "{input}"
            );
        }
        for plain in [
            "https://ingest.invalid/path",
            "srt://host:9997",
            "rtmp://only-one-slash",
        ] {
            assert_eq!(redact_stream_key(plain), None, "{plain}");
        }
    }

    /// `utils.RedactIdentifier` keeps 3/2/1 edge characters once the value reaches 9/6/3 bytes.
    #[test]
    fn identifier_keeps_up_to_three_edge_characters() {
        for (input, expected) in [
            ("", "{...}"),
            ("ab", "{...}"),
            ("abc", "{a...c}"),
            ("abcdef", "{ab...ef}"),
            ("abcdefghi", "{abc...ghi}"),
            ("密钥串", "{密...串}"),
            ("abcdefghijklmnop", "{abc...nop}"),
        ] {
            assert_eq!(redact_identifier(input), expected, "{input}");
        }
    }
}

#[cfg(test)]
#[path = "auto_egress_join_shape_tests.rs"]
mod join_shape_tests;
