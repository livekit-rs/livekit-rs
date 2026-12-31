use std::fmt;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Instant;

use crate::packet::MediaKind;
use crate::rtp_::{Direction, ExtensionValues, MediaTime, Mid, Pt, Rid, SenderInfo, SeqNo, Ssrc};
use crate::sdp::SimulcastLayer as SdpSimulcastLayer;
use crate::sdp::{RestrictionId, Simulcast as SdpSimulcast, SimulcastGroups as SdpSimulcastGroups};

use super::PayloadParams;
use crate::format::CodecExtra;

impl From<&SdpSimulcastLayer> for SimulcastLayer {
    fn from(layer: &SdpSimulcastLayer) -> Self {
        SimulcastLayer {
            rid: Rid::from(layer.restriction_id.0.as_ref()),
            attributes: layer.attributes.clone(),
        }
    }
}

impl From<&SimulcastLayer> for SdpSimulcastLayer {
    fn from(layer: &SimulcastLayer) -> Self {
        SdpSimulcastLayer {
            restriction_id: RestrictionId::new_active(layer.rid.to_string()),
            attributes: layer.attributes.clone(),
        }
    }
}

impl From<SdpSimulcast> for Simulcast {
    fn from(s: SdpSimulcast) -> Self {
        let send = s.send.iter().map(Into::into).collect();
        let recv = s.recv.iter().map(Into::into).collect();

        Simulcast { send, recv }
    }
}

/// A new media appeared in an Rtc session.
///
/// This event fires both for negotiations triggered by a remote or local offer.
///
/// Does not fire for application media (data channel).
#[derive(Debug, PartialEq, Eq)]
pub struct MediaAdded {
    /// Identifier of the new media.
    pub mid: Mid,

    /// The kind of media carried.
    pub kind: MediaKind,

    /// Current direction.
    pub direction: Direction,

    /// If simulcast is configured, this holds the Rids.
    ///
    /// `a=simulcast:send h;l`
    pub simulcast: Option<Simulcast>,
}

/// A change happening during an SDP re-negotiation.
///
/// This event fires both for re-negotiations triggered by a remote or local offer.
///
/// Does not fire for application media (data channel).
#[derive(Debug, PartialEq, Eq)]
pub struct MediaChanged {
    /// Identifier of the media.
    pub mid: Mid,

    /// Current direction.
    pub direction: Direction,
}

/// Simplified information about the simulcast config from SDP.
///
/// The [full spec][1] covers many cases that are not used by simple simulcast.
///
/// [1]: https://datatracker.ietf.org/doc/html/draft-ietf-mmusic-sdp-simulcast-14
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Simulcast {
    /// The layers used for sending simulcast.
    pub send: Vec<SimulcastLayer>,
    /// The layers used for receiving simulcast.
    pub recv: Vec<SimulcastLayer>,
}

impl Simulcast {
    /// Create a new struct with no layers
    pub fn new() -> Simulcast {
        Simulcast {
            send: vec![],
            recv: vec![],
        }
    }
}

impl Simulcast {
    /// Add a send layer
    pub fn add_send_layer(&mut self, layer: SimulcastLayer) {
        self.send.push(layer);
    }

    /// Add a receive layer
    pub fn add_recv_layer(&mut self, layer: SimulcastLayer) {
        self.recv.push(layer);
    }
}

/// A simulcast layer which has a RID and optional attributes
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct SimulcastLayer {
    /// The layer's rid
    pub rid: Rid,
    /// The layer's attributes per RFC 8851
    pub attributes: Option<Vec<(String, String)>>,
}

impl SimulcastLayer {
    /// Creates a new layer with the rid
    pub fn new(rid: &str) -> SimulcastLayer {
        SimulcastLayer {
            rid: Rid::from(rid),
            attributes: None,
        }
    }

    /// Create a new layer builder for setting attributes
    pub fn new_with_attributes(rid: &str) -> SimulcastLayerBuilder {
        SimulcastLayerBuilder {
            rid: Rid::from(rid),
            attributes: vec![],
        }
    }
}

/// A builder which is used to populate layer attributes
pub struct SimulcastLayerBuilder {
    rid: Rid,
    // We could use a HashMap but that doesn't preserve order - which we need for tests (to validate the
    // resulting SDP). BTreeMap seems like overkill for 4-6 keys, so does HashMap, actually. A simple
    // vector of pairs is perfect: preserves order and is efficient enough.
    attributes: Vec<(String, String)>,
}

impl SimulcastLayerBuilder {
    /// Maximum video width
    pub fn max_width(mut self, max_width: u32) -> Self {
        self.update_or_insert("max-width", max_width.to_string());
        self
    }

    /// Maximum video height
    pub fn max_height(mut self, max_height: u32) -> Self {
        self.update_or_insert("max-height", max_height.to_string());
        self
    }

    /// Maximum bitrate, in bits per second (not kilobits)
    pub fn max_br(mut self, max_br: u32) -> Self {
        self.update_or_insert("max-br", max_br.to_string());
        self
    }

    /// Maximum frame rate, in frames per second, or 0 if none
    pub fn max_fps(mut self, max_fps: u32) -> Self {
        self.update_or_insert("max-fps", max_fps.to_string());
        self
    }

    /// A custom attribute
    pub fn custom(mut self, key: &str, value: &str) -> Self {
        self.update_or_insert(key, value.to_string());
        self
    }

    /// Build the layer
    pub fn build(self) -> SimulcastLayer {
        SimulcastLayer {
            rid: self.rid,
            attributes: if self.attributes.is_empty() {
                None
            } else {
                Some(self.attributes)
            },
        }
    }

    fn update_or_insert(&mut self, key: &str, value: String) {
        for (k, v) in &mut self.attributes {
            if k == key {
                *v = value;
                return;
            }
        }

        self.attributes.push((key.to_string(), value));
    }
}

impl Simulcast {
    pub(crate) fn into_sdp(self) -> SdpSimulcast {
        SdpSimulcast {
            send: SdpSimulcastGroups(self.send.iter().map(Into::into).collect()),
            recv: SdpSimulcastGroups(self.recv.iter().map(Into::into).collect()),
            is_munged: false,
        }
    }
}

/// Optional sender-local payload adjustment after packetization, before
/// retransmission caching and repair generation. Never serialized on the wire.
#[derive(Clone, Copy, Debug)]
pub struct PayloadFilter(pub fn(&mut Arc<[u8]>, bool));

/// Actual authenticated receive timing of an original RTP packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForwardingPacket {
    /// Extended original media sequence, independent of RTX transport sequence.
    pub sequence: u64,
    /// Spatial ID parsed from this original packet when present.
    pub spatial: Option<u8>,
    /// Temporal ID parsed from this original packet when present.
    pub temporal: Option<u8>,
    /// Index in this frame's original non-empty extension metadata vector.
    pub extension_index: usize,
    /// Actual input datagram arrival, before codec frame assembly.
    pub received: Instant,
    /// Original receiver sequence/timestamp admission classified it out of order.
    pub out_of_order: bool,
    /// Replayed from a prebinding raw packet buffer (distinct from depayload wait).
    pub buffered: bool,
}

/// Original VP8 PictureID and M bit when they cannot be inferred from
/// the receiver's extended picture number. Local to frame forwarding.
#[derive(Clone, Copy, Debug)]
pub struct Vp8WirePicture(pub u16, pub bool);

/// Original VP8 fragment end offsets and descriptor bytes shared by subscribers.
#[derive(Clone, Debug)]
pub struct Vp8Fragments(pub(crate) std::sync::Arc<[Vp8Fragment]>, pub(crate) [u64; 2]);

impl Vp8Fragments {
    /// Extended picture IDs for loss tracking, including implicit zero when I is clear.
    pub fn picture_bounds(&self) -> [u64; 2] {
        self.1
    }

    /// Boundary masks plus the extended zero used when the tail omits PictureID.
    pub fn forwarding_bounds(&self) -> Option<(u8, u8, u16)> {
        let (first, last) = self.boundary_fields()?;
        Some((first, last, self.1[1] as u16 & 0x7fff))
    }

    /// VP8 I/L/T/K presence bits on the first and last source packets.
    pub fn boundary_fields(&self) -> Option<(u8, u8)> {
        Some((self.0.first()?.fields, self.0.last()?.fields))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Vp8Fragment {
    pub capture: Option<CaptureStamp>,
    pub received: Option<Instant>,
    pub end: usize,
    pub descriptor: u8,
    pub fields: u8,
    pub temporal: Option<(u8, bool)>,
}

/// Original H.26x RTP boundaries shared by all subscribers of a frame.
#[derive(Clone, Debug)]
pub struct H26xFragments {
    pub(crate) packets: std::sync::Arc<[H26xFragment]>,
    pub(crate) donl: bool,
}

#[derive(Debug)]
pub(crate) struct H26xFragment {
    pub key_frame: bool,
    pub payload: std::sync::Arc<[u8]>,
    pub received: Instant,
    pub capture: Option<CaptureStamp>,
    pub marker: bool,
}

/// Forward H.26x parameter sets with their source timestamp, without
/// retaining them for a later frame or a different simulcast source.
#[derive(Clone, Copy, Debug)]
pub struct H26xForwarding;

/// VP8 payload descriptor fields carried from the first input packet to
/// the outgoing frame. Absent extensions stay absent, including TID zero
/// versus no temporal field. This metadata is local to the frame writer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Vp8Forwarding {
    /// Non-reference frame bit.
    pub discardable: bool,
    /// Picture ID in the subscriber's 15-bit space.
    pub picture_id: Option<u16>,
    /// Base-layer picture index.
    pub tl0: Option<u8>,
    /// Temporal layer and layer-sync flag.
    pub temporal: Option<(u8, bool)>,
    /// Five-bit key index.
    pub key_index: Option<u8>,
}

/// Actual required lower-layer presence for each original VP9 component.
/// Retained out of line for dependency-aware forwarding and packetization.
#[derive(Clone, Copy, Debug)]
pub struct Vp9FrameDependencies(pub [Option<bool>; 3]);

/// Keep the original NTP bits paired with the decoded time across fragment selection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CaptureStamp(crate::rtp_::AbsCaptureTime, Option<u64>);

impl CaptureStamp {
    pub(crate) fn read(ext: &crate::rtp_::ExtensionValues) -> Option<Self> {
        Some(Self(ext.abs_capture_time?, ext.abs_capture_ntp))
    }

    pub(crate) fn apply(stamp: Option<Self>, ext: &mut crate::rtp_::ExtensionValues) {
        ext.abs_capture_time = stamp.map(|s| s.0);
        ext.abs_capture_ntp = stamp.and_then(|s| s.1);
    }
}

/// First absolute capture time supplied for each VP9 spatial component.
/// A missing entry must not inherit a stamp from another component.
#[derive(Clone, Copy, Debug)]
pub struct Vp9CaptureTimes(pub(crate) [Option<CaptureStamp>; 3]);

/// Original VP9 payload boundaries, in source sequence order before layer selection.
#[derive(Clone, Debug)]
pub struct Vp9Fragments(pub(crate) std::sync::Arc<[Vp9Fragment]>);

#[derive(Clone, Debug)]
pub(crate) struct Vp9Fragment {
    pub spatial: u8,
    pub len: usize,
    pub received: Instant,
    pub capture: Option<CaptureStamp>,
}

// Local-only metadata lives behind the existing type map. It has no wire
// serializer and does not enlarge Event/RtpPacket/RtpMeta inline layout.
#[derive(Clone, Debug)]
pub(crate) struct ForwardingPacketMeta(pub Option<ForwardingPacket>);
#[derive(Clone, Debug)]
pub(crate) struct ForwardingPacketCohort(pub Vec<ForwardingPacket>);

/// Video or audio data from the remote peer.
///
/// This is obtained via [`Event::MediaData`][crate::Event::MediaData].
#[derive(PartialEq, Eq)]
pub struct MediaData {
    /// Identifier of the media in the session this media belongs to.
    pub mid: Mid,

    /// Payload type (PT) tells which negotiated codec is being used. Each media
    /// can carry different codecs, the payload type can theoretically change
    /// from one packet to the next.
    pub pt: Pt,

    /// Rtp Stream Id (RID) identifies an RTP stream without referring to its
    /// Synchronization Source (SSRC).
    ///
    /// This is a newer standard that is sometimes used in WebRTC to identify
    /// a stream. Specifically when using Simulcast in Chrome.
    pub rid: Option<Rid>,

    /// Parameters for the codec. This is used to match incoming PT to outgoing PT.
    pub params: PayloadParams,

    /// The RTP media time of this packet. Media time is described as a numerator/denominator
    /// quantity. The numerator is the timestamp field from the RTP header, the denominator
    /// depends on whether this is an audio or video packet.
    ///
    /// For audio the timebase is often 48kHz for video it is 90kHz.
    pub time: MediaTime,

    /// The time of the [`Input::Receive`][crate::Input::Receive] of the first packet
    /// that caused this MediaData.
    ///
    /// In simple SFU setups this can be used as wallclock for [`Writer::write`][crate::media::Writer].
    pub network_time: Instant,

    /// The (RTP) sequence numbers that made up this data.
    pub seq_range: RangeInclusive<SeqNo>,

    /// Whether the data is contiguous from the one just previously emitted. If this is false,
    /// we got an interruption in RTP packets, and the data may or may not be usable in a decoder
    /// without requesting a new keyframe.
    ///
    /// For audio this flag most likely doesn't matter.
    pub contiguous: bool,

    /// The actual packet data a.k.a Frame.
    ///
    /// Bigger frames don't fit in one UDP packet, thus WebRTC RTP is chopping up codec
    /// transmission units into smaller parts.
    ///
    /// This data is a full depayloaded Frame.
    pub data: Arc<[u8]>,

    /// RTP header extensions for this media data. This is taken from the
    /// first RTP header.
    pub ext_vals: ExtensionValues,

    /// Additional codec specific information
    pub codec_extra: CodecExtra,

    /// Sender information from the most recent Sender Report(SR).
    ///
    /// If no Sender Report(SR) has been received this is [`None`].
    pub last_sender_info: Option<SenderInfo>,

    /// First packet of a talkspurt, that is the first packet after a silence period during
    /// which packets have not been transmitted contiguously.
    ///
    /// For audio only when dtx or silence suppression is enabled. For telephone events, the first
    /// packet of an event.
    pub audio_start_of_talk_spurt: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameLogicalRtpBytes(pub usize);

#[derive(Clone, Copy, Debug)]
pub(crate) struct FrameReceiveSource(pub (u32, u64));

impl MediaData {
    /// Original SSRC and receive stream generation at frame assembly.
    pub fn receive_source(&self) -> Option<(u32, u64)> {
        self.ext_vals.user_values.get::<FrameReceiveSource>().map(|v| v.0)
    }

    /// Authenticated logical RTP size of the packets retained for this VP9 frame.
    pub fn logical_rtp_bytes(&self) -> Option<usize> {
        self.ext_vals
            .user_values
            .get::<FrameLogicalRtpBytes>()
            .map(|value| value.0)
    }

    /// Actual original packet timing retained through this frame's assembly.
    /// Empty when observation was disabled; storage shares the frame's bounded
    /// extension metadata lifetime and is never serialized as a wire extension.
    pub fn forwarding_packets(&self) -> &[ForwardingPacket] {
        self.ext_vals
            .user_values
            .get::<ForwardingPacketCohort>()
            .map_or(&[], |cohort| cohort.0.as_slice())
    }

    /// Return true if MediaData is keyframe independently of Codec
    pub fn is_keyframe(&self) -> bool {
        match self.codec_extra {
            CodecExtra::None => false,
            CodecExtra::Tele(_) => false,
            CodecExtra::H264(h264_extra) => h264_extra.is_keyframe,
            CodecExtra::H265(h265_extra) => h265_extra.is_keyframe,
            CodecExtra::H266(h266_extra) => h266_extra.is_keyframe,
            CodecExtra::Vp8(vp8_extra) => vp8_extra.is_keyframe,
            CodecExtra::Vp9(vp9_extra) => vp9_extra.is_keyframe,
            CodecExtra::Av1(av1_extra) => av1_extra.is_keyframe,
        }
    }
}

/// Details for an incoming a keyframe request (PLI or FIR).
///
/// This is obtained via the [`Event::KeyframeRequest`][crate::Event::KeyframeRequest].
///
/// Sending a keyframe request is done via [`Media::request_keyframe()`][crate::media::Media].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyframeRequest {
    /// The media identifier this keyframe request is for.
    pub mid: Mid,

    /// Rid the keyframe request is for. Relevant when doing simulcast.
    pub rid: Option<Rid>,

    /// The kind of keyframe request (PLI or FIR).
    pub kind: KeyframeRequestKind,
}

/// Type of keyframe request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyframeRequestKind {
    /// Picture Loss Indication (PLI) is a less severe keyframe request that can be
    /// automatically generated by an SFU or by the end peer.
    Pli,

    /// Full Intra Request (FIR) is a more severe keyframe request that should only
    /// be used when it's impossible for an end peer to show a video stream.
    Fir,
}

/// Incoming application-specific Payload-Specific Feedback (PSFB FMT=15, PT=206).
///
/// Emitted when a non-REMB FMT=15 RTCP PSFB message is received. The payload
/// is opaque and application-defined (RFC 4585 Section 6.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppSpecificFeedback {
    /// SSRC of the sender of this feedback message.
    pub sender_ssrc: Ssrc,
    /// SSRC of the media source this feedback relates to.
    pub media_ssrc: Ssrc,
    /// Application-dependent payload.
    pub payload: Arc<[u8]>,
}

/// Incoming feedback from a sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SenderFeedback {
    /// Receive stream generation that accepted this report, even when SSRC is reused.
    pub source_id: u64,

    /// The media identifier this feedback is for.
    pub mid: Mid,

    /// Rid the feedback is for. Relevant when doing simulcast.
    pub rid: Option<Rid>,

    /// When the RTCP packet containing the included [`SenderInfo`] was received.
    pub received_at: Instant,

    /// Information about the sender of this report.
    pub sender_info: SenderInfo,
}

impl fmt::Debug for MediaData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MediaData")
            .field("mid", &self.mid)
            .field("pt", &self.pt)
            .field("rid", &self.rid)
            .field("time", &self.time)
            .field("len", &self.data.len())
            .finish()
    }
}

/// Spatial layers whose beginning packet carries a VP9 key frame.
#[derive(Clone, Copy, Debug, Default)]
pub struct Vp9KeyLayers(pub u8);

/// Actual original VP9 layer flags, retained outside Event's inline layout.
#[derive(Clone, Copy, Debug)]
pub struct Vp9PacketInfo {
    /// Original RTP marker, independent of the spatial component end bit.
    pub marker: bool,
    /// Actual source spatial component.
    pub spatial: u8,
    /// Original flexible-reference mode.
    pub flexible: bool,
    /// Original inter-picture prediction flag.
    pub predicted: bool,
    /// Original source picture identifier.
    pub picture_id: u16,
    /// Original picture identifier width (zero when absent).
    pub picture_bits: u8,
    /// Original reference picture differences, terminated by zero entries.
    pub reference_diffs: [u8; 3],
    /// Source U flag allowing a temporal switch up.
    pub switching_up: bool,
    /// Source beginning of spatial frame flag.
    pub beginning: bool,
    /// Source end of spatial frame flag.
    pub ending: bool,
}
/// Original VP9 spatial/temporal components for an outgoing frame-mode write.
/// The coded superframe index is not emitted as part of any elementary component.
#[derive(Clone, Copy, Debug)]
pub struct Vp9Forwarding {
    /// Actual source picture identifier for reference translation.
    pub source_picture_id: u16,
    /// Actual source picture identifier width, or zero if absent.
    pub picture_bits: u8,
    /// Actual source flexible mode, per retained spatial component.
    pub flexible: [bool; 3],
    /// Actual source inter-picture prediction flags.
    pub predicted: [bool; 3],
    /// Actual source reference picture differences, per component.
    pub reference_diffs: [[u8; 3]; 3],
    /// Original cumulative component ends in the retained coded body.
    pub ends: [Option<usize>; 3],
    /// Actual temporal ID of these original components.
    pub temporal: u8,
    /// Source U+B temporal-up flag per component, never inferred from FPS.
    pub switching_up: [bool; 3],
    /// Actual original inter-layer D flag for each spatial component.
    pub dependent: [bool; 3],
    /// Current receiver-selected spatial layer, not highest retained lower layer.
    pub target_spatial: u8,
    /// Whether this output includes the receiver's final selected layer.
    pub complete: bool,
    /// Original keyframe classification rather than a repacketizer guess.
    pub keyframe: bool,
}

/// Local provenance of an audio frame extracted from a redundant block.
/// This marker is never serialized as an RTP extension.
#[derive(Clone, Copy, Debug)]
pub struct RedRecovered;

/// The original RED carrier is valid for RED subscribers, but its primary
/// inverted sequence and timestamp order at ingress. Local only.
#[derive(Clone, Copy, Debug)]
pub struct RedPrimaryRejected;

/// Authenticated original AV1 RTP packet observed before frame assembly.
/// Applications must drain output after every input as for RTP mode. The
/// packet is boxed so enabling this path does not enlarge the Event union.
#[derive(Debug)]
pub struct MediaPacket {
    /// Actual receiving RTP lifetime, distinct across reuse or detected restart.
    pub source_id: u64,

    /// Actual authenticated logical receive-flow order, independent of optional
    /// timing observation. Includes initialized primary padding packets.
    pub received_out_of_order: bool,

    /// Size of the complete authenticated logical RTP packet, including its
    /// header, extensions and padding, and excluding SRTP and repair OSN bytes.
    pub logical_rtp_bytes: usize,

    /// Negotiated media identifier bound to the actual authenticated SSRC.
    pub mid: Mid,
    /// Negotiated stream RID, if present.
    pub rid: Option<Rid>,
    /// Negotiated parser parameters. For reordered video the active codec
    /// can differ from the payload type retained in the packet header.
    pub params: PayloadParams,
    /// Authenticated logical packet with original payload and extensions.
    pub packet: Box<crate::streams::RtpPacket>,
}
