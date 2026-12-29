//! Codec, payload-type and header-extension configuration per transport
//! (sfu-media.md §8.3-§8.5).
//!
//! str0m lets us pick payload types for video via `CodecConfig::add_config` /
//! `add_h264` / `add_h265`; opus/RED use `enable_opus` whose fixed PTs (111, RED 63)
//! already equal LiveKit's, PCMU/PCMA are static (0/8). When the client offers, str0m
//! adopts the client's PTs for matching codecs, so the LiveKit PTs only matter for
//! server-generated offers (dual-PC subscriber).

use rtc_core::media_api::PcRole;
use rtc_core::model::{CodecSpec, TrackKind};
use str0m::RtcConfig;
use str0m::format::{Codec, FormatParams};
use str0m::media::{Frequency, Pt};
use str0m::rtp::{Extension, ExtensionSerializer, ExtensionValues};

/// Go codecPriority reserves the implicit primary for publications with no
/// codec list or one legacy unnamed entry. A blank backup is not a wildcard.
pub(crate) fn receiver_priority(
    codecs: &[rtc_core::model::TrackCodec],
    mime: &str,
) -> Option<usize> {
    match codecs {
        [] => Some(0),
        [only] if only.mime_type.is_empty() => Some(0),
        _ => codecs
            .iter()
            .position(|c| !c.mime_type.is_empty() && c.mime_type.eq_ignore_ascii_case(mime)),
    }
}

fn pt(v: u8) -> Pt {
    Pt::new_with_value(v)
}

/// `room.enabled_codecs` lookups. A config entry with an empty fmtp enables by mime
/// only (mediaengine.go:147-161); a non-empty fmtp only enables an exactly matching
/// registration.
struct Enabled<'a>(&'a [CodecSpec]);

impl Enabled<'_> {
    fn mime(&self, mime: &str) -> bool {
        self.matches(mime, "", false)
    }

    fn matches(&self, mime: &str, fmtp: &str, strict: bool) -> bool {
        self.0.iter().any(|c| {
            c.mime.eq_ignore_ascii_case(mime)
                && ((!strict && c.fmtp_line.is_empty()) || c.fmtp_line.eq_ignore_ascii_case(fmtp))
        })
    }

    fn h264(&self, profile: u32, mode: u8, strict: bool) -> bool {
        let fmtp = format!(
            "level-asymmetry-allowed=1;packetization-mode={mode};profile-level-id={profile:06x}"
        );
        self.matches("video/h264", &fmtp, strict)
    }
}

/// Configure the codec set of one transport. Starts from an empty codec list.
///
/// `one_shot` is the WHIP/one-shot signalling route, which Go keeps on the *publisher* direction
/// config: `roommanager.go:472` calls `UpdatePublisherConfig(pi.UseSinglePeerConnection)` and
/// `rtcservice.go:158-182` only raises that flag for a request carrying `join_request`, so a WHIP
/// session — one PC, but not the consolidated one — gets `getPublisherConfig(false)`, whose video
/// feedback list has no `goog-remb` (`pkg/rtc/config.go:209-220`). Only the consolidated
/// (`join_request`) union PC gets the `consolidated` arm with REMB (`:154-186`).
pub(crate) fn configure_codecs(
    cfg: RtcConfig,
    enabled_codecs: &[CodecSpec],
    role: PcRole,
    one_shot: bool,
    _client_supports_red: bool,
) -> RtcConfig {
    let en = Enabled(enabled_codecs);
    let mut cfg = cfg.clear_codecs();

    // ---- audio ----
    let opus = en.matches("audio/opus", "minptime=10;useinbandfec=1", false);
    // Source mediaengine.go registers configured RED with Opus for every role.
    // SupportsAudioRED changes per-track Opus NACK in transport.go, not SDP registration.
    // The sticky NACK consumer is applied when attach_down configures a sender.
    let red = opus && en.matches("audio/red", "111/111", false);
    if opus {
        // PT 111, fmtp minptime=10;useinbandfec=1, RED PT 63 with fmtp 111/111.
        cfg = cfg.enable_opus(true, red);
    }
    if red {
        // str0m defaults to one redundant level; Go's `RedReceiver` keeps `maxRedCount = 2` frames
        // of history (`redreceiver.go`), i.e. levels 1 and 2, so a RED-wrapped packet repeats the
        // two previous frames. RED that is registered but not used keeps the default, because only
        // the negotiated path wraps and `set_red_distances` is read when a packet is payloadised.
        cfg = cfg.set_red_distances(&[1, 2]);
    }
    if en.mime("audio/pcmu") {
        cfg = cfg.enable_pcmu(true, false);
    }
    if en.mime("audio/pcma") {
        cfg = cfg.enable_pcma(true, false);
    }

    // ---- video ---- (registration order of mediaengine.go)
    let rtx = en.mime("video/rtx");
    let r = |v: u8| if rtx { Some(pt(v)) } else { None };
    {
        let cc = cfg.codec_config();
        if en.mime("video/vp8") {
            cc.add_config(
                pt(96),
                r(97),
                Codec::Vp8,
                Frequency::NINETY_KHZ,
                None,
                FormatParams::default(),
            );
        }
        for (p, profile, fmtp) in [(98, 0, "profile-id=0"), (100, 1, "profile-id=1")] {
            if en.matches("video/vp9", fmtp, false) {
                cc.add_config(
                    pt(p),
                    r(p + 1),
                    Codec::Vp9,
                    Frequency::NINETY_KHZ,
                    None,
                    FormatParams {
                        profile_id: Some(profile),
                        ..Default::default()
                    },
                );
            }
        }
        for (p, mode, profile) in [(125, 0, 0x42e01f), (108, 1, 0x42e01f), (123, 1, 0x640032)] {
            if role == PcRole::Subscriber && profile == 0x640032 {
                continue;
            }
            if en.h264(profile, mode, false) {
                cc.add_h264(pt(p), r(p + 1), mode == 1, profile);
            }
        }
        // Strict-fmtp H264 entries, off unless listed with that exact fmtp.
        for (p, rp, pm, plid) in [
            (104u8, 105u8, 0u8, 0x42001fu32),
            (102, 103, 1, 0x42001f),
            (39, 40, 0, 0x4d001f),
            (106, 107, 1, 0x4d001f),
        ] {
            if en.h264(plid, pm, true) {
                cc.add_h264(pt(p), r(rp), pm == 1, plid);
            }
        }
        if en.mime("video/av1") {
            cc.add_config(
                pt(35),
                r(36),
                Codec::Av1,
                Frequency::NINETY_KHZ,
                None,
                FormatParams::default(),
            );
        }
        if en.mime("video/h265") {
            // LiveKit registers H265 with an empty SDPFmtpLine. Let the peer
            // supply profile parameters instead of advertising a fixed level.
            cc.add_config(
                pt(116),
                r(117),
                Codec::H265,
                Frequency::NINETY_KHZ,
                None,
                FormatParams::default(),
            );
        }

        // ---- RTCP feedback (§8.3) ----
        for p in cc.iter_mut() {
            let codec = p.spec().codec;
            if codec.is_video() {
                p.set_fb_fir(true);
                p.set_fb_pli(true);
                p.set_fb_nack(true);
                // The transport narrows subscriber feedback to its selected estimator.
                p.set_fb_transport_cc(true);
                p.set_fb_remb(role != PcRole::Publisher && !one_shot);
            } else if codec.is_audio() {
                if matches!(codec, Codec::Opus | Codec::PCMU | Codec::PCMA) {
                    p.set_fb_nack(true);
                }
                p.set_fb_transport_cc(false);
                p.set_fb_remb(false);
            }
        }
    }
    cfg
}

// Header extension ids. Clients that offer remap them; only server offers
// (dual-PC subscriber) use these numbers verbatim.
const EXT_AUDIO_LEVEL: u8 = 1;
const EXT_ABS_SEND_TIME: u8 = 2;
const EXT_TWCC: u8 = 3;
const EXT_MID: u8 = 4;
const EXT_ABS_CAPTURE_TIME: u8 = 5;
const EXT_PLAYOUT_DELAY: u8 = 6;
const EXT_FRAME_MARKING: u8 = 7;
const FRAME_MARKING_URI: &str = "urn:ietf:params:rtp-hdrext:framemarking";
const EXT_RID: u8 = 10;
const EXT_REPAIRED_RID: u8 = 11;

// Go registers frame marking on publisher video only. Its downtrack builds
// fresh headers without this extension, even on a consolidated connection.
// str0m's built-in FrameMarking uses the incompatible four-byte draft-07 URI.
#[derive(Debug)]
struct PublisherFrameMarking;

impl ExtensionSerializer for PublisherFrameMarking {
    fn is_video(&self) -> bool {
        true
    }

    fn is_audio(&self) -> bool {
        false
    }

    fn parse_value(&self, input: &[u8], _: &mut ExtensionValues) -> bool {
        (1..=3).contains(&input.len())
    }

    fn write_to(&self, _: &mut [u8], _: &ExtensionValues) -> usize {
        0
    }
}

/// Header extensions per §8.4, as far as str0m supports them. Not available in str0m:
/// dependency-descriptor is supplied by our custom serializer. One map per transport (str0m's map is
/// session-wide and filtered per media kind).
pub(crate) fn configure_extensions(cfg: RtcConfig, role: PcRole, playout_delay: bool) -> RtcConfig {
    let receives = matches!(role, PcRole::Publisher | PcRole::Single);
    let sends = matches!(role, PcRole::Subscriber | PcRole::Single);
    let mut cfg = cfg
        .clear_extension_map()
        .set_extension(
            13,
            Extension::with_serializer(crate::av1::URI, crate::av1::Serializer),
        )
        .set_extension(EXT_MID, Extension::RtpMid)
        .set_extension(EXT_TWCC, Extension::TransportSequenceNumber)
        .set_extension(EXT_ABS_CAPTURE_TIME, Extension::AbsoluteCaptureTime);
    if sends {
        // Go's split publisher negotiates TWCC without absolute send time.
        cfg = cfg.set_extension(EXT_ABS_SEND_TIME, Extension::AbsoluteSendTime);
    }
    if receives {
        cfg = cfg
            .set_extension(EXT_AUDIO_LEVEL, Extension::AudioLevel)
            .set_extension(EXT_RID, Extension::RtpStreamId)
            .set_extension(EXT_REPAIRED_RID, Extension::RepairedRtpStreamId)
            .set_extension(
                EXT_FRAME_MARKING,
                Extension::with_serializer(FRAME_MARKING_URI, PublisherFrameMarking),
            );
    }
    if sends && playout_delay {
        cfg = cfg.set_extension(EXT_PLAYOUT_DELAY, Extension::PlayoutDelay);
    }
    cfg
}

/// LiveKit mime string of a str0m codec (`audio/opus`, `video/VP8`, ...).
pub(crate) fn mime_of(codec: Codec) -> &'static str {
    match codec {
        Codec::Opus => "audio/opus",
        Codec::PCMU => "audio/PCMU",
        Codec::PCMA => "audio/PCMA",
        Codec::G722 => "audio/G722",
        Codec::Vp8 => "video/VP8",
        Codec::Vp9 => "video/VP9",
        Codec::H264 => "video/H264",
        Codec::H265 => "video/H265",
        Codec::Av1 => "video/AV1",
        Codec::Red => "audio/red",
        _ => "",
    }
}

/// Dynacast codec name: lower-case mime without the `video/` or `audio/`
/// prefix, matching Go `mime.NormalizeMimeType` (protocol@v1.52.2
/// codecs/mime/mimeType.go), which both the video quality map
/// (dynacastmanagervideo.go) and the audio codec map (dynacastmanageraudio.go)
/// key on. A bare lower-case name passes through unchanged.
pub(crate) fn dynacast_codec_name(mime: &str) -> String {
    let lc = mime.to_ascii_lowercase();
    lc.strip_prefix("video/")
        .or_else(|| lc.strip_prefix("audio/"))
        .map(str::to_string)
        .unwrap_or(lc)
}

pub(crate) fn track_kind(kind: str0m::media::MediaKind) -> TrackKind {
    match kind {
        str0m::media::MediaKind::Audio => TrackKind::Audio,
        str0m::media::MediaKind::Video => TrackKind::Video,
    }
}

/// Go DownTrack uses a zero-padded 20 ms Opus silence frame on mute.
pub(crate) const OPUS_SILENCE_FRAME: [u8; 80] = {
    let mut frame = [0; 80];
    frame[0] = 0xf8;
    frame[1] = 0xff;
    frame[2] = 0xfe;
    frame
};

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(m: &str, f: &str) -> CodecSpec {
        CodecSpec {
            mime: m.into(),
            fmtp_line: f.into(),
        }
    }

    #[test]
    fn explicit_room_fmtp_selects_only_matching_payloads() {
        let enabled = [
            spec("audio/opus", "minptime=10;useinbandfec=1"),
            spec("audio/red", "111/111"),
            spec("video/VP9", "profile-id=1"),
            spec(
                "video/H264",
                "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42E01F",
            ),
            spec("video/H264", "profile-level-id=4d001f;packetization-mode=1"),
        ];
        let mut cfg = configure_codecs(
            str0m::Rtc::builder(),
            &enabled,
            PcRole::Publisher,
            false,
            true,
        );
        let mut pts: Vec<_> = cfg
            .codec_config()
            .iter()
            .flat_map(|p| std::iter::once(p.pt()).chain(p.red()))
            .collect();
        pts.sort_unstable();
        assert_eq!(pts, [pt(63), pt(100), pt(108), pt(111)]);
    }

    #[test]
    fn mime_and_strict_matching() {
        let list = vec![
            spec("audio/opus", ""),
            spec("video/H264", "profile-level-id=4d001f;packetization-mode=1"),
        ];
        let en = Enabled(&list);
        assert!(en.mime("Audio/Opus"));
        assert!(!en.mime("video/h264"));
        assert!(!en.h264(0x4d001f, 1, true));
        let exact = [spec(
            "video/H264",
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=4d001f",
        )];
        let en = Enabled(&exact);
        assert!(en.h264(0x4d001f, 1, true));
        assert!(!en.h264(0x4d001f, 0, true));
    }

    /// Go's per-direction feedback tables (`pkg/rtc/config.go:150-220`): the publisher table has no
    /// `goog-remb`, and a WHIP session runs a single PC without being the *consolidated* one —
    /// `roommanager.go:472` passes `pi.UseSinglePeerConnection`, which `rtcservice.go:158-182` only
    /// raises for a request that carries `join_request`.
    #[test]
    fn video_remb_follows_the_consolidated_pc_not_the_pc_count() {
        let enabled = [
            spec("video/VP8", ""),
            spec("video/rtx", ""),
            spec("audio/opus", ""),
            spec("audio/red", ""),
        ];
        for (role, one_shot, remb) in [
            (PcRole::Publisher, false, false),
            (PcRole::Publisher, true, false),
            (PcRole::Single, true, false),
            (PcRole::Single, false, true),
            (PcRole::Subscriber, false, true),
        ] {
            let mut cfg = configure_codecs(str0m::Rtc::builder(), &enabled, role, one_shot, false);
            let video = cfg
                .codec_config()
                .iter()
                .find(|p| p.spec().codec == Codec::Vp8)
                .expect("VP8 registered");
            assert_eq!(
                video.fb_remb(),
                remb,
                "{role:?} one_shot={one_shot} must follow Go's direction table"
            );
            assert!(
                video.fb_nack() && video.fb_fir() && video.fb_pli() && video.fb_transport_cc(),
                "{role:?} keeps the rest of the table"
            );
            let opus = cfg
                .codec_config()
                .iter()
                .find(|p| p.spec().codec == Codec::Opus)
                .expect("Opus registered");
            assert!(
                opus.fb_nack() && !opus.fb_remb() && !opus.fb_fir() && !opus.fb_pli(),
                "audio's list is `rtcpFeedback.Audio`, nack only, in both publisher arms"
            );
        }
    }

    #[test]
    fn subscriber_h265_offer_leaves_profile_unspecified() {
        use str0m::media::{Direction, MediaKind};
        let mut rtc = configure_codecs(
            str0m::Rtc::builder()
                .set_crypto_provider(rtc_crypto::provider().into())
                .set_dtls_cert(rtc_crypto::dtls_cert().unwrap()),
            &[spec("video/H265", ""), spec("video/rtx", "")],
            PcRole::Subscriber,
            false,
            false,
        )
        .build(std::time::Instant::now());
        let mut change = rtc.sdp_api();
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let sdp = change.apply().unwrap().0.to_sdp_string();
        assert!(sdp.contains("a=rtpmap:116 H265/90000"), "{sdp}");
        assert!(sdp.contains("a=fmtp:117 apt=116"), "{sdp}");
        assert!(!sdp.contains("a=fmtp:116 "), "{sdp}");
    }

    #[test]
    fn dynacast_names() {
        assert_eq!(dynacast_codec_name("video/VP8"), "vp8");
        assert_eq!(dynacast_codec_name("video/H264"), "h264");
        assert_eq!(dynacast_codec_name("vp9"), "vp9");
        // Go mime.NormalizeMimeType strips the audio/ prefix too
        // (mimeType.go); the audio dynacast manager keys on the bare name.
        assert_eq!(dynacast_codec_name("audio/opus"), "opus");
        assert_eq!(dynacast_codec_name("Audio/RED"), "red");
        assert_eq!(dynacast_codec_name("AUDIO/OPUS"), "opus");
    }

    #[test]
    fn publisher_answer_negotiates_twcc_without_absolute_send_time() {
        use str0m::media::{Direction, MediaKind};

        let now = std::time::Instant::now();
        let builder = || {
            str0m::Rtc::builder()
                .set_crypto_provider(rtc_crypto::provider().into())
                .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
        };
        let mut client = builder()
            .clear_extension_map()
            .set_extension(12, Extension::FrameMarking)
            .set_extension(EXT_ABS_SEND_TIME, Extension::AbsoluteSendTime)
            .set_extension(EXT_TWCC, Extension::TransportSequenceNumber)
            .build(now);
        let mut change = client.sdp_api();
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let (offer, _) = change.apply().unwrap();
        let marking = "urn:ietf:params:rtp-hdrext:framemarking";
        let offer = offer
            .to_sdp_string()
            .replace(Extension::FrameMarking.as_uri(), marking);
        assert!(offer.contains(&format!("a=extmap:12 {marking}")));
        let abs_send_time = Extension::AbsoluteSendTime.as_uri();
        let twcc = Extension::TransportSequenceNumber.as_uri();
        assert!(offer.contains(abs_send_time));
        assert!(offer.contains(twcc));

        for (role, expected_abs_send_time) in [(PcRole::Publisher, false), (PcRole::Single, true)] {
            let mut server = configure_extensions(builder(), role, false).build(now);
            let answer = server
                .sdp_api()
                .accept_offer(str0m::change::SdpOffer::from_sdp_string(&offer).unwrap())
                .unwrap()
                .to_sdp_string();
            assert!(answer.contains(twcc), "{role:?}");
            assert!(
                answer.contains(&format!("a=extmap:12 {marking}")),
                "{role:?}"
            );
            assert_eq!(
                answer.contains(abs_send_time),
                expected_abs_send_time,
                "{role:?}"
            );
        }
    }
}

#[cfg(test)]
mod red_registration_source_tests {
    use super::*;
    #[test]
    fn configured_red_registers_for_all_roles_even_when_sender_capability_is_false() {
        for role in [PcRole::Publisher, PcRole::Subscriber, PcRole::Single] {
            for supports_red in [false, true] {
                for (opus, red) in [(true, true), (true, false), (false, true), (false, false)] {
                    let enabled = [("audio/opus", opus), ("audio/red", red)]
                        .into_iter()
                        .filter(|(_, enabled)| *enabled)
                        .map(|(mime, _)| CodecSpec {
                            mime: mime.into(),
                            fmtp_line: String::new(),
                        })
                        .collect::<Vec<_>>();
                    let mut cfg =
                        configure_codecs(str0m::Rtc::builder(), &enabled, role, false, supports_red);
                    let observed = cfg
                        .codec_config()
                        .iter()
                        .map(|p| p.spec().codec)
                        .collect::<Vec<_>>();
                    assert_eq!(
                        observed.contains(&Codec::Opus),
                        opus,
                        "{role:?} supports={supports_red}"
                    );
                    assert_eq!(
                        cfg.codec_config()
                            .iter()
                            .any(|p| p.spec().codec == Codec::Opus && p.red().is_some()),
                        opus && red,
                        "{role:?} supports={supports_red}"
                    );
                }
            }
        }
    }
}
