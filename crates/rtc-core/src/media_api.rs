//! Room logic ⇄ media engine contract. Both run inside the same room task: the room
//! issues [`MediaCommand`]s synchronously and drains [`MediaEvent`]s after every
//! media step, so forwarding-graph changes take effect immediately (M-02).

use std::collections::BTreeMap;
use std::time::Instant;

use crate::ids::*;
use crate::model::*;
use crate::session::{CandidateInit, SdpType, SignalTarget, SubscriptionError};

/// Role of one transport (client peer connection).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PcRole {
    /// Dual-PC publisher: client offers, server receives.
    Publisher,
    /// Dual-PC subscriber: server offers, server sends.
    Subscriber,
    /// Single PC: client always offers; server receives and sends.
    Single,
}

impl PcRole {
    pub fn target(self) -> SignalTarget {
        match self {
            PcRole::Subscriber => SignalTarget::Subscriber,
            PcRole::Publisher | PcRole::Single => SignalTarget::Publisher,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DataKind {
    Reliable,
    Lossy,
    Unrecognized(UnrecognizedDataKind),
}

/// An unrecognized open protobuf enum value. Known values have one canonical representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedDataKind(i32);

impl DataKind {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Reliable,
            1 => Self::Lossy,
            value => Self::Unrecognized(UnrecognizedDataKind(value)),
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::Reliable => 0,
            Self::Lossy => 1,
            Self::Unrecognized(value) => value.0,
        }
    }

    /// Fixed transport.go: only RELIABLE(0) selects the reliable data channel.
    /// Keep this delivery class separate from the original serialized packet kind.
    pub fn delivery_class(self) -> Self {
        if self == Self::Reliable {
            Self::Reliable
        } else {
            Self::Lossy
        }
    }
}

#[derive(Clone, Debug)]
pub struct DataWrite {
    /// Original unlabeled bytes for a one-shot peer. Never decode as a DataPacket.
    pub raw: bool,
    pub to: ParticipantSid,
    pub kind: DataKind,
    pub payload: bytes::Bytes,
    pub expected_transport: Option<TransportId>,
}

#[derive(Clone, Debug)]
pub struct TransportSpec {
    pub ice_preference: crate::transport_fallback::IcePreference,
    pub one_shot: bool,
    pub id: TransportId,
    pub participant: ParticipantSid,
    pub role: PcRole,
    pub ice_lite: bool,
    /// Server creates in-band channels on a primary subscriber PC or
    /// fixed negotiated streams on a protocol 18+ consolidated PC.
    pub server_data_channels: bool,
    /// Independent raw data-track SCTP channel authorization.
    pub enable_data_tracks: bool,
    /// This transport carries downstream data for the participant.
    pub primary: bool,
    /// Client is Firefox / Safari / supports RED (codec negotiation tweaks).
    pub client_supports_red: bool,
    /// Pion Go SDK requires a first RTP packet to fire OnTrack.
    pub fire_track_by_rtp: bool,
    /// Answer an actpass offer as the DTLS server when supported by the client.
    pub answer_dtls_role_server: bool,
    pub trims_publisher_answer_codecs: bool,
    pub codec_restrictions: crate::client_codecs::CodecRestrictions,
    /// Downstream codec changes require replacing the negotiated sender.
    pub codec_switch_requires_renegotiation: bool,
    /// Source browser/room policy, distinct from codec and stream-ID capabilities.
    pub disable_playout_delay: bool,
    pub allow_pause: bool,
}

impl TransportSpec {
    /// The same per-PC value drives negotiation and actual outgoing RTP.
    pub fn effective_playout_delay(&self, configured: Option<(u32, u32)>) -> Option<(u32, u32)> {
        configured.filter(|_| !self.disable_playout_delay)
    }
}

/// What the media layer needs to know about a track being published.
#[derive(Clone, Debug)]
pub struct PublishedTrackSpec {
    pub dimensions: (u32, u32),
    pub backup_codec_policy: BackupCodecPolicy,
    pub sid: TrackSid,
    pub kind: TrackKind,
    pub source: TrackSource,
    pub cid: String,
    pub layers: Vec<VideoLayer>,
    pub codecs: Vec<TrackCodec>,
    pub stereo: bool,
    pub disable_dtx: bool,
    pub disable_red: bool,
    pub encrypted: bool,
    pub muted: bool,
}

/// Subscriber-side identity of a down track (§10 of sfu-media notes).
#[derive(Clone, Debug)]
pub struct DownTrackSpec {
    /// This publication carries LKTS metadata that this receiver cannot decode.
    pub strip_packet_trailer: bool,
    pub subscriber: ParticipantSid,
    pub publisher: ParticipantSid,
    pub track_sid: TrackSid,
    /// `a=msid` stream id, e.g. `PA_x|TR_y`.
    pub stream_id: String,
    pub settings: TrackSettings,
    pub adaptive_stream: bool,
}

#[derive(Clone, Debug)]
pub enum MediaCommand {
    PrepareOneShotOffer {
        transport: TransportId,
        sdp: String,
        id: u32,
    },
    FinalizeOneShotAnswer {
        transport: TransportId,
        id: u32,
    },
    CreateTransport(TransportSpec),
    CloseTransport(TransportId),
    SetSignalingRtt {
        participant: ParticipantSid,
        rtt_ms: u32,
    },
    SetIcePreference {
        transport: TransportId,
        preference: crate::transport_fallback::IcePreference,
    },
    RemoteDescription {
        transport: TransportId,
        kind: SdpType,
        sdp: String,
        id: u32,
    },
    RemoteCandidate {
        transport: TransportId,
        candidate: CandidateInit,
    },
    /// Server-initiated ICE restart (dual-PC subscriber after resume).
    /// Failed reconnect arms source short-connection reset on both existing PCs.
    /// It is consumed only by an actual ICE credential restart, not a resume alone.
    /// Fence both existing PCs before starting a real participant resume.
    BeginTransportRecovery {
        participant: ParticipantSid,
        recovery_epoch: u64,
    },
    ArmShortConnectionReset {
        participant: ParticipantSid,
    },
    IceRestart {
        transport: TransportId,
    },
    RestartPublishedTracks {
        participant: ParticipantSid,
    },
    ResendSubscribedQualities {
        participant: ParticipantSid,
    },
    /// Replace the cancelled publication IDs excluded from SDP fallback matching.
    SetReleasedTrackCids {
        transport: TransportId,
        cids: Vec<String>,
    },
    /// Announce a pending publication so the next client offer can be matched and
    /// the answer munged (opus fmtp, simulcast rids).
    ExpectTrack {
        transport: TransportId,
        track: PublishedTrackSpec,
    },
    /// Room matched remote media `mid` to `track`.
    BindTrack {
        transport: TransportId,
        mid: String,
        track_sid: TrackSid,
    },
    /// Refresh only Opus answer options, preserving MID/CID matching and mute state.
    UpdateOpusOptions {
        track_sid: TrackSid,
        stereo: bool,
        disable_dtx: bool,
    },
    UpdatePublishedTrack {
        track: PublishedTrackSpec,
    },
    UnpublishTrack {
        track_sid: TrackSid,
    },
    /// The publisher expects to resume. Do not flush its subscribers' decoders.
    UnpublishTrackForResume {
        track_sid: TrackSid,
    },
    /// Accepted participant media RTT for published tracks without an XR measurement.
    SetPublisherRtt {
        publisher: ParticipantSid,
        rtt_ms: u32,
    },
    SetPublisherMuted {
        track_sid: TrackSid,
        muted: bool,
    },
    Subscribe(DownTrackSpec),
    Unsubscribe {
        disable_blank_video: bool,
        subscriber: ParticipantSid,
        track_sid: TrackSid,
    },
    UpdateTrackSettings {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
        settings: TrackSettings,
    },
    /// Raw `_data_track` channel packet; never a protobuf DataPacket envelope.
    SendDataTrack {
        to: ParticipantSid,
        payload: Vec<u8>,
    },
    /// API fanout completion is generated only after every actual writer outcome.
    SendDataFanout {
        id: u64,
        writes: Vec<DataWrite>,
    },
    DataWriteAdmitted {
        request: u64,
        write: bool,
    },
    ReplayJoiningReliable {
        participant: ParticipantSid,
        transport: TransportId,
        writes: Vec<DataWrite>,
    },
    /// One upstream-forwarded packet (BroadcastDataPacketForRoom) with all its
    /// recipients. Batches from one source complete in FIFO order, preserving
    /// the publisher read loop's synchronous per-sender ordering.
    ForwardData {
        source: ParticipantSid,
        writes: Vec<DataWrite>,
    },
    SendData {
        to: ParticipantSid,
        kind: DataKind,
        payload: Vec<u8>,
    },
    /// Test hook (`simulate subscriber_bandwidth`): override the subscriber's allocation capacity (bps, 0 = clear).
    SetBandwidthOverride {
        participant: ParticipantSid,
        bps: u64,
    },
    /// Close every transport of a participant.
    RemoveParticipant(ParticipantSid),
}

/// Pinned receiver callback eligibility, independent of complete-frame decoding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PublicationRegistration {
    #[default]
    Pending,
    /// Remote SDP has a nonzero primary SSRC and no RID receive encoding.
    SdpReceiver,
}

#[derive(Clone, Debug)]
pub struct RemoteMedia {
    /// Explicit source registration proof. Plain m-line announcements are Pending.
    pub registration: PublicationRegistration,
    /// Actual native primary SSRC of the SDP-registered receiver. The offered FID
    /// repair partner is not carried: Go never lets it reach TrackInfo, and the
    /// repair identity arrives through the observed RID instead
    /// (`setLayerRtxInfo`, mediatrackreceiver.go:732-737).
    pub receiver_ssrc: Option<u32>,

    pub participant: ParticipantSid,
    pub transport: TransportId,
    pub mid: String,
    pub kind: TrackKind,
    /// Second token of `a=msid`: the client's MediaStreamTrack id (≈ cid).
    pub msid_track_id: String,
    /// Simulcast rids from `a=simulcast` in offer order (`~` stripped).
    pub rids: Vec<String>,
    pub mime_type: String,
}

#[derive(Clone, Debug)]
pub struct AudioLevel {
    pub participant: ParticipantSid,
    /// Linear smoothed audio level; short update windows may exceed one.
    pub level: f32,
    pub active: bool,
}

/// The same track may be published and explicitly subscribed by the same peer.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum QualityTrack {
    Published(TrackSid),
    Subscribed(TrackSid),
}

#[derive(Clone, Debug)]
pub struct QualitySample {
    pub track: QualityTrack,
    pub participant: ParticipantSid,
    pub quality: ConnectionQuality,
    /// MOS 1.0..=4.5.
    pub score: f32,
}

#[derive(Clone, Debug)]
pub enum MediaEvent {
    IceTcpConnectTimedOut {
        recovery_epoch: u64,
        participant: ParticipantSid,
        transport: TransportId,
    },
    /// Actual nominated ICE path; candidate type is not inferred from an API preference.
    IcePath {
        transport: TransportId,
        connection: crate::transport_fallback::IceConnection,
        first_connected: Option<Instant>,
    },
    /// Authenticated RR primary sender fraction loss, not an averaged stats sample.
    ReceiverLoss {
        recovery_epoch: u64,
        transport: TransportId,
        track: TrackSid,
        fraction_lost: u8,
        received_at: Instant,
    },
    /// A new genuine downtrack Receiver Report observation, never TWCC/ICE RTT.
    SubscriberRtt {
        transport: TransportId,
        track: TrackSid,
        rtt_ms: u32,
        received_at: std::time::Instant,
    },
    DataFanoutCompleted {
        id: u64,
    },
    DataWriteAdmission {
        request: u64,
        to: ParticipantSid,
        kind: DataKind,
        payload: bytes::Bytes,
        expected_transport: Option<TransportId>,
    },
    JoiningReliableReplayed {
        participant: ParticipantSid,
        transport: TransportId,
    },
    /// Source fully-established boundary, emitted by real transport state/data-channel events.
    /// Ordinary SDK: connected plus both labeled writers opened; one-shot/no-data
    /// first offers follow their explicit source bypass.
    PrimaryTransportEstablished {
        participant: ParticipantSid,
        transport: TransportId,
    },
    /// Real authenticated primary RTP with a negotiated non-repair payload type.
    PublicationRtpRegistered {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        mime_type: String,
        payload_type: u8,
        /// Video layer metadata at first authenticated RTP, before frame assembly.
        /// Without negotiated RIDs the primary SSRC belongs to spatial layer zero.
        receiver_layers: Option<Vec<VideoLayer>>,
    },

    /// Actual typed SCTP closed-stream write failure; not backpressure/unavailable.
    /// Local transport identity prevents stale-session delivery.
    DataSendError {
        participant: ParticipantSid,
        transport: TransportId,
    },
    /// Highest active spatial layer for this receiver. -1 means all layers stopped.
    MaxAvailableLayerChanged {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        mime_type: String,
        spatial: i32,
    },
    /// Observed codec/DD dimensions for one-shot publications and screen shares.
    TrackVideoSizeChanged {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        mime_type: String,
        sizes: Vec<(u32, u32)>,
    },
    /// Only emitted by the explicit one-shot path, not ordinary SDK signaling.
    RemoteDescriptionRejected {
        participant: ParticipantSid,
        id: u32,
        message: String,
    },
    /// The actual media DownTrack object exists, before SDP answer binding.
    SubscriptionPrepared {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
    },
    LocalDescription {
        participant: ParticipantSid,
        transport: TransportId,
        target: SignalTarget,
        kind: SdpType,
        sdp: String,
        /// SDK signaling publishes this generation's candidates through LocalCandidate.
        trickle_only: bool,
        id: u32,
        mid_to_track_id: BTreeMap<String, String>,
    },
    LocalCandidate {
        participant: ParticipantSid,
        target: SignalTarget,
        candidate: CandidateInit,
        last: bool,
    },
    /// Single PC: ask the client to re-offer with this many extra recv sections.
    MediaSectionsRequirement {
        participant: ParticipantSid,
        audios: u32,
        videos: u32,
    },
    /// Browser-selected ID for a previously declared codec on an open track.
    PublisherCodecAlias {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        cid: String,
        sdp_cid: String,
    },
    /// A re-offer changed the RID list on an already bound publisher section.
    PublisherRidsChanged {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        mid: String,
        rids: Vec<String>,
    },
    RemoteMediaAdded(RemoteMedia),
    /// A reoffer changed an unbound receiver. Only refresh an existing wait.
    RemoteMediaRefreshed(RemoteMedia),
    /// An SDP section stopped receiving, possibly before AddTrack assigned a SID.
    RemoteSectionInactive {
        participant: ParticipantSid,
        transport: TransportId,
        mid: String,
    },
    /// A bound published track received its first RTP; layer rids now known.
    TrackMediaStarted {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        mime_type: String,
        layers: Vec<VideoLayer>,
    },
    /// A receiver learned its repair stream after binding the primary SSRC.
    LayerRepairBound {
        participant: ParticipantSid,
        transport: TransportId,
        track_sid: TrackSid,
        primary: u32,
        repair: u32,
        rid: String,
    },
    /// Remote side stopped a published m-line (client unpublish via SDP).
    RemoteMediaStopped {
        transport: TransportId,
        participant: ParticipantSid,
        track_sid: TrackSid,
    },
    /// Native aggregate PC state has left New after valid SDP/direct DTLS
    /// setup, not ICE bookkeeping before SDP, RTP, RTT or DTLS Connected.
    TransportEstablished {
        participant: ParticipantSid,
        transport: TransportId,
    },
    TransportConnected {
        participant: ParticipantSid,
        transport: TransportId,
    },
    TransportFailed {
        recovery_epoch: u64,
        participant: ParticipantSid,
        transport: TransportId,
    },
    DataReceived {
        participant: ParticipantSid,
        kind: DataKind,
        label: String,
        payload: Vec<u8>,
    },
    /// Actual media removal completed, or engine confirmed no downtrack exists.
    SubscriptionRemoved {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
    },
    /// Down track negotiated and bound; `mid` on the subscriber transport.
    SubscriptionBound {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
        mid: String,
    },
    /// First forwarded payload after the downtrack became writable and unmuted.
    SubscriptionStreamStarted {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
        elapsed: std::time::Duration,
    },
    SubscriptionFailed {
        subscriber: ParticipantSid,
        track_sid: TrackSid,
        error: SubscriptionError,
    },
    StreamState {
        subscriber: ParticipantSid,
        publisher: ParticipantSid,
        track_sid: TrackSid,
        state: StreamState,
    },
    /// Dynacast: committed demand changed for a publisher's track.
    SubscribedQuality {
        publisher: ParticipantSid,
        track_sid: TrackSid,
        codecs: Vec<SubscribedCodec>,
    },
    /// Audio dynacast: the committed codec demand of a publisher's audio track
    /// (Go `MediaTrack.OnDynacastSubscribedAudioCodecChange`,
    /// mediatrack.go:701-705). Each `codec` is the full mime that Go's
    /// `mime.String()` puts on the wire; the session encoder trims `audio/` and
    /// lower-cases it, and an empty list sends nothing (participant.go:2963-2969).
    SubscribedAudioCodec {
        publisher: ParticipantSid,
        track_sid: TrackSid,
        codecs: Vec<SubscribedAudioCodec>,
    },
    /// Emitted every `audio.update_interval`, one entry per participant with a level.
    AudioLevels(Vec<AudioLevel>),
    /// Current microphone detector output for a first subscription. This
    /// does not trigger a periodic speaker broadcast. Zero denotes silence.
    MicrophoneLevel { track_sid: TrackSid, level: f32 },
    /// Emitted every 5 s for participants with media.
    Quality(Vec<QualitySample>),
    /// A scorer changed between windows. Refresh subscription probes only.
    TrackQualityChanged(QualitySample),
    /// Subscriber negotiation got no answer in time: full reconnect required.
    NegotiationFailed {
        recovery_epoch: u64,
        participant: ParticipantSid,
    },
}

#[derive(Clone, Debug)]
pub struct PublishedMediaState {
    pub track: TrackInfo,
    pub average_bitrate: u32,
}
