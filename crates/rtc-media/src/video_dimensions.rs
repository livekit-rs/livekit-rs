//! Source-bound receiver size observations; never publisher-declared metadata.
//! LiveKit buffer_base.go1091–1204/1478 and receiver_base.go695–728/1203.
/// ReceiverBase uses the published matching codec's declared mode, not whether
/// the actual payload happens to carry multiple DD/VP9 resolutions. In particular
/// the source one-shot synthesized codec declares one spatial layer per stream.
pub(crate) fn multiple_spatial_layers(codecs: &[rtc_core::model::TrackCodec], mime: &str) -> bool {
    codecs
        .iter()
        .find(|codec| codec.mime_type.eq_ignore_ascii_case(mime))
        .is_some_and(|codec| {
            codec.layer_mode == rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream
        })
}
#[derive(Default)]
pub(crate) struct VideoDimensions {
    mime: String,
    sizes: [(u32, u32); 3],
}
impl VideoDimensions {
    pub(crate) fn available(&self) -> &[(u32, u32)] {
        let count = self
            .sizes
            .iter()
            .take_while(|(w, h)| *w != 0 && *h != 0)
            .count();
        &self.sizes[..count]
    }

    /// Update from one actual media buffer. SVC replaces all spatial values;
    /// simulcast updates only its actual RID slot. Receiver.VideoSizes stops at
    /// the first incomplete layer, so a high RID arriving first cannot invent base.
    pub fn observe(
        &mut self,
        mime: &str,
        spatial: i32,
        multiple: bool,
        input: &[(u32, u32)],
    ) -> Option<Vec<(u32, u32)>> {
        if input.is_empty() || input.len() > 3 {
            return None;
        }
        if self.mime != mime {
            self.mime = mime.to_owned();
            self.sizes = [(0, 0); 3];
        }
        let mut next = self.sizes;
        if multiple {
            next = [(0, 0); 3];
            next[..input.len()].copy_from_slice(input);
        } else {
            let index = usize::try_from(spatial).ok().filter(|i| *i < 3)?;
            next[index] = input[0];
        }
        if next == self.sizes {
            return None;
        }
        self.sizes = next;
        Some(self.available().to_vec())
    }
}
/// Inspect the authenticated RTP payload before a lost slice can prevent
/// frame assembly. The caller has already checked the codec's keyframe flag.
pub(crate) fn h26x_packet(payload: &[u8], hevc: bool) -> Option<(u32, u32)> {
    let first = *payload.first()?;
    let kind = if hevc { (first >> 1) & 63 } else { first & 31 };
    let mut units = match (hevc, kind) {
        (true, 33) => return SpsBits::new(payload.get(2..)?).hevc_size(),
        (false, 7) => return SpsBits::new(payload.get(1..)?).avc_size(),
        (false, 28) if payload.get(1)? & 0x9f == 0x87 => {
            return SpsBits::new(payload.get(2..)?).avc_size();
        }
        (true, 48) => payload.get(2..)?,
        (false, 24) => payload.get(1..)?,
        (false, 25) => payload.get(3..)?,
        (false, 26) => payload.get(4..)?,
        (false, 27) => payload.get(5..)?,
        _ => return None,
    };
    while let [hi, lo, body @ ..] = units {
        let len = usize::from(u16::from_be_bytes([*hi, *lo]));
        let (nal, tail) = body.split_at_checked(len)?;
        units = tail;
        let Some(&header) = nal.first() else { continue };
        if hevc && (header >> 1) & 63 == 33 {
            return SpsBits::new(nal.get(2..)?).hevc_size();
        }
        if !hevc && header & 31 == 7 {
            return SpsBits::new(&nal[1..]).avc_size();
        }
    }
    None
}

/// Both str0m H.26x depacketizers normalize single and aggregated NALs to
/// Annex B. Parameter sets can arrive without an IDR in the same frame.
pub(crate) fn h26x(mut frame: &[u8], hevc: bool) -> Option<(u32, u32)> {
    const START: &[u8] = &[0, 0, 0, 1];
    while let Some(nal) = frame.strip_prefix(START) {
        let kind = if hevc {
            (nal.first()? >> 1) & 63
        } else {
            nal.first()? & 31
        };
        let sps = if hevc { 33 } else { 7 };
        // Parameter sets precede slices. Avoid scanning encoded pictures.
        if (hevc && kind < 32) || (!hevc && (1..=5).contains(&kind)) {
            return None;
        }
        let end = nal.windows(4).position(|w| w == START).unwrap_or(nal.len());
        if kind == sps {
            let header = if hevc { 2 } else { 1 };
            let mut bits = SpsBits::new(nal.get(header..end)?);
            return if hevc {
                bits.hevc_size()
            } else {
                bits.avc_size()
            };
        }
        frame = &nal[end..];
    }
    None
}

/// Parse only the SPS prefix needed for the conformance window.
struct SpsBits<'a> {
    input: std::slice::Iter<'a, u8>,
    zeros: u8,
    byte: u8,
    left: u8,
}

impl<'a> SpsBits<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            input: data.iter(),
            zeros: 0,
            byte: 0,
            left: 0,
        }
    }

    fn read(&mut self, n: u8) -> Option<u32> {
        let mut value = 0u32;
        for _ in 0..n {
            if self.left == 0 {
                self.byte = *self.input.next()?;
                if self.zeros >= 2 && self.byte == 3 {
                    self.byte = *self.input.next()?;
                    self.zeros = 0;
                }
                self.zeros = if self.byte == 0 {
                    self.zeros.saturating_add(1)
                } else {
                    0
                };
                self.left = 8;
            }
            self.left -= 1;
            value = (value << 1) | u32::from((self.byte >> self.left) & 1);
        }
        Some(value)
    }

    fn ue(&mut self) -> Option<u32> {
        let mut n = 0;
        while self.read(1)? == 0 {
            n += 1;
            if n >= 32 {
                return None;
            }
        }
        Some(((1u32 << n) - 1) + self.read(n)?)
    }

    fn cropped(&mut self, mut w: u32, mut h: u32, chroma: u32, fields: u32) -> Option<(u32, u32)> {
        if chroma > 3 {
            return None;
        }
        if self.read(1)? != 0 {
            let x = if matches!(chroma, 1 | 2) { 2 } else { 1 };
            let y = if chroma == 1 { 2 } else { 1 };
            let dx = self.ue()?.checked_add(self.ue()?)?.checked_mul(x)?;
            let dy = self
                .ue()?
                .checked_add(self.ue()?)?
                .checked_mul(y * fields)?;
            w = w.checked_sub(dx)?;
            h = h.checked_sub(dy)?;
        }
        (w > 0 && h > 0).then_some((w, h))
    }

    fn hevc_size(&mut self) -> Option<(u32, u32)> {
        self.read(4)?;
        let layers = self.read(3)?;
        self.read(1)?;
        // profile_tier_level, including optional sublayer profiles.
        for _ in 0..3 {
            self.read(32)?;
        }
        if layers > 0 {
            let flags = self.read(16)?;
            for i in 0..layers {
                if flags & (0x8000 >> (2 * i)) != 0 {
                    self.read(32)?;
                    self.read(32)?;
                    self.read(24)?;
                }
                if flags & (0x4000 >> (2 * i)) != 0 {
                    self.read(8)?;
                }
            }
        }
        self.ue()?;
        let chroma = self.ue()?;
        if chroma == 3 {
            self.read(1)?;
        }
        let w = self.ue()?;
        let h = self.ue()?;
        self.cropped(w, h, chroma, 1)
    }

    fn avc_size(&mut self) -> Option<(u32, u32)> {
        let profile = self.read(8)?;
        self.read(16)?;
        self.ue()?;
        let mut chroma = 1;
        if matches!(
            profile,
            44 | 83 | 86 | 100 | 110 | 118 | 122 | 128 | 134 | 135 | 138 | 139 | 244
        ) {
            chroma = self.ue()?;
            if chroma == 3 {
                self.read(1)?;
            }
            self.ue()?;
            self.ue()?;
            self.read(1)?;
            if self.read(1)? != 0 {
                for i in 0..if chroma == 3 { 12 } else { 8 } {
                    if self.read(1)? == 0 {
                        continue;
                    }
                    let mut scale = 8i64;
                    for _ in 0..if i < 6 { 16 } else { 64 } {
                        let code = i64::from(self.ue()?);
                        let delta = if code & 1 == 0 {
                            -code / 2
                        } else {
                            (code + 1) / 2
                        };
                        scale = (scale + delta).rem_euclid(256);
                        if scale == 0 {
                            break;
                        }
                    }
                }
            }
        }
        self.ue()?;
        match self.ue()? {
            0 => {
                self.ue()?;
            }
            1 => {
                self.read(1)?;
                self.ue()?;
                self.ue()?;
                let count = self.ue()?;
                if count > 255 {
                    return None;
                }
                for _ in 0..count {
                    self.ue()?;
                }
            }
            2 => {}
            _ => return None,
        }
        self.ue()?;
        self.read(1)?;
        let w = self.ue()?.checked_add(1)?.checked_mul(16)?;
        let rows = self.ue()?.checked_add(1)?;
        let fields = 2 - self.read(1)?;
        if fields == 2 {
            self.read(1)?;
        }
        self.read(1)?;
        self.cropped(w, rows.checked_mul(16 * fields)?, chroma, fields)
    }
}

/// VP8 frame bytes after the native RTP depacketizer removed the descriptor.
/// Exact ExtractVP8VideoSize start-code/14-bit formula; only genuine keyframes.
pub(crate) fn vp8(keyframe: bool, frame: &[u8]) -> Option<(u32, u32)> {
    if !keyframe || frame.len() < 10 || frame[3..6] != [0x9d, 1, 0x2a] {
        return None;
    }
    let width = u32::from(u16::from_le_bytes([frame[6], frame[7]]) & 0x3fff);
    let height = u32::from(u16::from_le_bytes([frame[8], frame[9]]) & 0x3fff);
    (width != 0 && height != 0).then_some((width, height))
}
pub(crate) fn vp9(keyframe: bool, extra: str0m::format::CodecExtra) -> Option<Vec<(u32, u32)>> {
    if !keyframe {
        return None;
    }
    let str0m::format::CodecExtra::Vp9(extra) = extra else {
        return None;
    };
    let values: Vec<_> = extra
        .layers_widths
        .into_iter()
        .zip(extra.layers_heights)
        .map(|(w, h)| (u32::from(w.unwrap_or(0)), u32::from(h.unwrap_or(0))))
        .collect();
    values
        .iter()
        .any(|(w, h)| *w > 0 && *h > 0)
        .then_some(values)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregated_parameter_sets_are_bounded_by_their_wire_lengths() {
        // STAP-A and AP from mediatransportutil TestExtractH26xVideoSize.
        let avc = [
            0x78, 0x0, 0xf, 0x67, 0x42, 0xc0, 0x16, 0x8c, 0x68, 0xa, 0x2, 0xf7, 0x96, 0x1, 0xe1,
            0x10, 0x8d, 0x40, 0x0, 0x4, 0x68, 0xce, 0x3c, 0x80,
        ];
        let hevc = [
            0x60, 0x1, 0x0, 0x1a, 0x40, 0x1, 0xc, 0x3, 0xff, 0xff, 0x1, 0x60, 0x0, 0x0, 0x3,
            0x0, 0xb0, 0x0, 0x0, 0x3, 0x0, 0x0, 0x3, 0x0, 0x3f, 0x0, 0x0, 0x1b, 0x2, 0x40, 0x0,
            0x30, 0x42, 0x1, 0x3, 0x1, 0x60, 0x0, 0x0, 0x3, 0x0, 0xb0, 0x0, 0x0, 0x3, 0x0, 0x0,
            0x3, 0x0, 0x3f, 0x0, 0x0, 0xa0, 0x5, 0x2, 0x1, 0x71, 0xf2, 0xe2, 0x6, 0xee, 0x45,
            0x23, 0x2e, 0x7e, 0x13, 0xd0, 0xbe, 0xa1, 0xbd, 0x52, 0x9a, 0x80, 0x80, 0x80, 0x81,
            0xfc, 0x20, 0x10, 0x40, 0x0, 0x7, 0x44, 0x1, 0xc0, 0x72, 0xf0, 0x5b, 0x24,
        ];
        for (wire, is_hevc) in [(avc.as_slice(), false), (hevc.as_slice(), true)] {
            assert_eq!(h26x_packet(wire, is_hevc), Some((640, 360)));
            assert_eq!(h26x_packet(&wire[..wire.len() / 2], is_hevc), None);
        }
        assert_eq!(h26x_packet(&[0x7c, 7, 0], false), None);
    }

    #[test]
    fn actual_av1_resolutions_follow_declared_matching_codec_mode() {
        use rtc_core::model::{TrackCodec, VideoLayerMode};
        let mut codecs = vec![TrackCodec {
            mime_type: "video/AV1".into(),
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
            ..Default::default()
        }];
        let resolutions = [(320, 180), (640, 360)];
        let mut one_shot = VideoDimensions::default();
        assert_eq!(
            one_shot.observe(
                "video/AV1",
                0,
                multiple_spatial_layers(&codecs, "video/av1"),
                &resolutions
            ),
            Some(vec![(320, 180)])
        );
        codecs[0].layer_mode = VideoLayerMode::MultipleSpatialLayersPerStream;
        let mut explicit_svc = VideoDimensions::default();
        assert_eq!(
            explicit_svc.observe(
                "video/AV1",
                0,
                multiple_spatial_layers(&codecs, "video/av1"),
                &resolutions
            ),
            Some(resolutions.to_vec())
        );
        assert!(!multiple_spatial_layers(&codecs, "video/VP9"));
        codecs[0].layer_mode = VideoLayerMode::Unused;
        assert!(!multiple_spatial_layers(&codecs, "video/AV1"));
    }

    #[test]
    fn vp8_media_keyframe_only_and_no_declared_size() {
        let mut p = [0u8; 10];
        p[3..6].copy_from_slice(&[0x9d, 1, 0x2a]);
        p[6..8].copy_from_slice(&(640u16 | 0xc000).to_le_bytes());
        p[8..10].copy_from_slice(&(360u16 | 0x8000).to_le_bytes());
        assert_eq!(vp8(true, &p), Some((640, 360)));
        assert_eq!(vp8(false, &p), None);
        assert_eq!(vp8(true, &p[..9]), None);
        p[3] = 0;
        assert_eq!(vp8(true, &p), None);
    }
    #[test]
    fn real_rid_prefix_size_change_and_codec_generation() {
        let mut sizes = VideoDimensions::default();
        assert_eq!(
            sizes.observe("video/VP8", 2, false, &[(1280, 720)]),
            Some(vec![])
        );
        assert_eq!(
            sizes.observe("video/VP8", 0, false, &[(320, 180)]),
            Some(vec![(320, 180)])
        );
        assert_eq!(
            sizes.observe("video/VP8", 1, false, &[(640, 360)]),
            Some(vec![(320, 180), (640, 360), (1280, 720)])
        );
        assert_eq!(sizes.observe("video/VP8", 1, false, &[(640, 360)]), None);
        assert_eq!(
            sizes.observe("video/VP9", 0, true, &[(640, 360), (1280, 720)]),
            Some(vec![(640, 360), (1280, 720)])
        );
        assert_eq!(
            sizes.observe("video/VP9", 0, true, &[(320, 180)]),
            Some(vec![(320, 180)])
        );
    }
    #[test]
    fn vp9_uses_actual_native_ss_dimensions_only_on_a_keyframe() {
        let extra = str0m::format::CodecExtra::Vp9(str0m::format::Vp9CodecExtra {
            layers_widths: [Some(320), Some(640), Some(1280)],
            layers_heights: [Some(180), Some(360), Some(720)],
            ..Default::default()
        });
        assert_eq!(
            vp9(true, extra),
            Some(vec![(320, 180), (640, 360), (1280, 720)])
        );
        assert_eq!(vp9(false, extra), None);
        assert_eq!(vp9(true, str0m::format::CodecExtra::None), None);
    }
}
