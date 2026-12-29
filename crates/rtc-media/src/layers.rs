//! Simulcast rid ↔ VideoQuality ↔ spatial layer mapping (sfu-media.md §1, §2.3).
//!
//! Mirrors `pkg/sfu/buffer/videolayerutils.go`: every mapping goes through the
//! "layer presence" of the track's published qualities, never through the quality
//! enum directly. Single-layer tracks are always spatial 0.

use rtc_core::model::{VideoLayer, VideoQuality};

/// Spatial value meaning "no layer" (upstream `InvalidLayerSpatial`).
pub(crate) const INVALID_SPATIAL: i32 = -1;

/// Highest spatial index the SFU handles.
pub(crate) const MAX_SPATIAL: i32 = 2;

/// Highest temporal index the SFU handles (`buffer.DefaultMaxLayerTemporal`).
pub(crate) const MAX_TEMPORAL: i32 = 3;

const RIDS_QHF: [&str; 3] = ["q", "h", "f"];
const RIDS_210: [&str; 3] = ["2", "1", "0"];

/// Which of LOW/MEDIUM/HIGH are present in the track's layers. `None` when the
/// track has no layers at all (upstream `lp == nil`).
pub(crate) type Presence = Option<[bool; 3]>;

pub(crate) fn presence(layers: &[VideoLayer]) -> Presence {
    if layers.is_empty() {
        return None;
    }
    let mut lp = [false; 3];
    for l in layers {
        if let Some(i) = l.quality.spatial_index() {
            lp[i] = true;
        }
    }
    Some(lp)
}

fn count(lp: &[bool; 3]) -> usize {
    lp.iter().filter(|b| **b).count()
}

/// `VideoQualityToSpatialLayer`.
pub(crate) fn quality_to_spatial(lp: Presence, q: VideoQuality) -> i32 {
    let Some(lp) = lp else {
        return match q {
            VideoQuality::Low => 0,
            VideoQuality::Medium => 1,
            VideoQuality::High => 2,
            VideoQuality::Off | VideoQuality::Unrecognized(_) => INVALID_SPATIAL,
        };
    };
    let (l, m, h) = (lp[0], lp[1], lp[2]);
    match q {
        VideoQuality::Low => 0,
        VideoQuality::Medium => {
            if (l && m) || (l && h) {
                1
            } else {
                // {M,H} → 0, single layer → 0
                0
            }
        }
        VideoQuality::High => {
            if l && m && h {
                2
            } else if count(&lp) == 2 {
                1
            } else {
                0
            }
        }
        VideoQuality::Off | VideoQuality::Unrecognized(_) => INVALID_SPATIAL,
    }
}

/// `SpatialLayerToVideoQuality`.
pub(crate) fn spatial_to_quality(lp: Presence, spatial: i32) -> VideoQuality {
    let Some(lp) = lp else {
        return match spatial {
            0 => VideoQuality::Low,
            1 => VideoQuality::Medium,
            2 => VideoQuality::High,
            _ => VideoQuality::Off,
        };
    };
    let (l, m) = (lp[0], lp[1]);
    match spatial {
        0 => {
            if l {
                VideoQuality::Low
            } else if m {
                VideoQuality::Medium
            } else {
                VideoQuality::High
            }
        }
        1 => {
            if l && m {
                VideoQuality::Medium
            } else {
                // {L,H}, {M,H} and invalid combinations → HIGH
                VideoQuality::High
            }
        }
        2 => VideoQuality::High,
        _ => VideoQuality::Off,
    }
}

/// `SpatialLayerToRid` with the rid space from the SDP (normalised, "" = absent).
pub(crate) fn spatial_to_rid(lp: Presence, spatial: i32, rid_space: &[String; 3]) -> String {
    let Some(lp) = lp else {
        return match spatial {
            1 => "h".into(),
            2 => "f".into(),
            _ => "q".into(),
        };
    };
    let n = count(&lp);
    match spatial {
        0 => rid_space[0].clone(),
        1 => {
            if n >= 2 {
                rid_space[1].clone()
            } else {
                rid_space[0].clone()
            }
        }
        2 => {
            if n == 3 {
                rid_space[2].clone()
            } else if n == 2 {
                rid_space[1].clone()
            } else {
                rid_space[0].clone()
            }
        }
        _ => rid_space[0].clone(),
    }
}

/// `VideoQualityToRid`.
pub(crate) fn quality_to_rid(lp: Presence, q: VideoQuality, rid_space: &[String; 3]) -> String {
    spatial_to_rid(lp, quality_to_spatial(lp, q), rid_space)
}

/// `GetSpatialLayerForRid`: empty rid → 0, exact rid match, else 0 (lenient).
pub(crate) fn spatial_for_rid(layers: &[VideoLayer], rid: &str) -> i32 {
    if rid.is_empty() {
        return 0;
    }
    for l in layers {
        if l.rid == rid {
            return l.spatial_layer;
        }
    }
    0
}

/// `GetSpatialLayerForVideoQuality`.
pub(crate) fn spatial_for_quality(layers: &[VideoLayer], q: VideoQuality) -> i32 {
    if q == VideoQuality::Off {
        return INVALID_SPATIAL;
    }
    for l in layers {
        if l.quality == q {
            return l.spatial_layer;
        }
    }
    if layers.is_empty() {
        return 0;
    }
    quality_to_spatial(presence(layers), q)
}

/// DownTrack.getForwardedVideoDimensions resolves a quality from the
/// currently published set, even while the forwarder retains an old index.
pub(crate) fn fec_forwarded_dimensions(layers: &[VideoLayer], spatial: i32) -> (u32, u32) {
    if spatial < 0 {
        return (0, 0);
    }
    let quality = spatial_to_quality(presence(layers), spatial);
    layers
        .iter()
        .find(|layer| layer.quality == quality)
        .map(|layer| (layer.width, layer.height))
        .unwrap_or((0, 0))
}

/// `GetVideoQualityForSpatialLayer`.
pub(crate) fn quality_for_spatial(layers: &[VideoLayer], spatial: i32) -> VideoQuality {
    if spatial == INVALID_SPATIAL {
        return VideoQuality::Off;
    }
    for l in layers {
        if l.spatial_layer == spatial {
            return l.quality;
        }
    }
    VideoQuality::Off
}

/// Rids from `a=simulcast` (in offer order, `~` already stripped) into the fixed
/// 3-slot rid space, normalised to the known q/h/f or 2/1/0 order
/// (`NormalizeVideoLayersRid`). Missing slots are "".
pub(crate) fn rid_space_from_sdp(sdp_rids: &[String]) -> [String; 3] {
    let mut out: [String; 3] = Default::default();
    for (i, r) in sdp_rids.iter().take(3).enumerate() {
        out[i] = r.trim_start_matches('~').to_string();
    }
    let known = |set: &[&str; 3]| {
        out.iter()
            .all(|r| r.is_empty() || set.contains(&r.as_str()))
    };
    for set in [&RIDS_QHF, &RIDS_210] {
        if known(set) && out.iter().any(|r| !r.is_empty()) {
            let present: Vec<&str> = set
                .iter()
                .copied()
                .filter(|k| out.iter().any(|r| r == k))
                .collect();
            // Go overwrites only the prefix, retaining the tail for gaps and duplicates.
            let mut normalised = out.clone();
            for (i, k) in present.iter().enumerate() {
                normalised[i] = (*k).to_string();
            }
            return normalised;
        }
    }
    out
}

/// Rewrite every layer's spatial/rid as on first RTP (`mediaTrackReceived`,
/// participant.go:3534-3539). Layers are sorted by quality ascending first.
pub(crate) fn rewrite_layers(layers: &mut [VideoLayer], sdp_rids: &[String]) {
    layers.sort_by_key(|l| l.quality);
    let lp = presence(layers);
    let space = rid_space_from_sdp(sdp_rids);
    for l in layers.iter_mut() {
        l.spatial_layer = quality_to_spatial(lp, l.quality);
        l.rid = quality_to_rid(lp, l.quality, &space);
    }
}

/// Layers for an SDP-only publication without signalled layers
/// (participant.go:1095-1107): one per SDP rid with `Quality = i`, else one dummy
/// zero-valued layer.
pub(crate) fn synthesize_layers(sdp_rids: &[String]) -> Vec<VideoLayer> {
    let blank = |q: VideoQuality| VideoLayer {
        quality: q,
        width: 0,
        height: 0,
        bitrate: 0,
        ssrc: 0,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 0,
    };
    if sdp_rids.is_empty() {
        return vec![blank(VideoQuality::Low)];
    }
    (0..sdp_rids.len().min(3))
        .map(|i| blank(VideoQuality::from_spatial_index(i)))
        .collect()
}

/// MediaTrackReceiver.GetQualityForDimension uses the ordered heights of
/// declared layers, falling back to the receiver's contiguous size prefix.
pub(crate) fn quality_for_dimension(
    layers: &[VideoLayer],
    media_sizes: &[(u32, u32)],
    (width, height): (u32, u32),
    (requested_width, requested_height): (u32, u32),
) -> VideoQuality {
    if height == 0 && media_sizes.is_empty() {
        return VideoQuality::High;
    }
    let mut requested = requested_height;
    let mut sizes: Vec<u32> =
        if layers.first().is_none_or(|l| l.height == 0) && !media_sizes.is_empty() {
            media_sizes.iter().map(|&(_, h)| h).collect()
        } else if layers.is_empty() {
            // Without declared or measured layers Go compares the short side.
            if width < height {
                requested = requested_width;
            }
            vec![180, 360, width.min(height)]
        } else {
            layers.iter().map(|l| l.height).collect()
        };
    if !layers.is_empty() || !media_sizes.is_empty() {
        sizes.sort_unstable();
    }
    let requested = (requested as f32 * 0.9_f32) as u32;
    let mut quality = 0usize;
    for (i, s) in sizes.iter().enumerate() {
        quality = i;
        if i + 1 == sizes.len() {
            break;
        }
        if *s >= requested && *s != sizes[i + 1] {
            break;
        }
    }
    VideoQuality::from_spatial_index(quality)
}

/// Rid string of a spatial layer from the (rewritten) layers.
pub(crate) fn rid_for_spatial(layers: &[VideoLayer], spatial: i32) -> Option<&str> {
    layers
        .iter()
        .find(|l| l.spatial_layer == spatial)
        .map(|l| l.rid.as_str())
        .filter(|r| !r.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use VideoQuality::*;

    fn layer(q: VideoQuality, h: u32) -> VideoLayer {
        VideoLayer {
            quality: q,
            width: h * 16 / 9,
            height: h,
            bitrate: 0,
            ssrc: 0,
            spatial_layer: 0,
            rid: String::new(),
            repair_ssrc: 0,
        }
    }

    fn rids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn three_layers_map_directly() {
        let lp = Some([true, true, true]);
        assert_eq!(quality_to_spatial(lp, Low), 0);
        assert_eq!(quality_to_spatial(lp, Medium), 1);
        assert_eq!(quality_to_spatial(lp, High), 2);
        assert_eq!(spatial_to_quality(lp, 2), High);
        let space = rid_space_from_sdp(&rids(&["q", "h", "f"]));
        assert_eq!(quality_to_rid(lp, High, &space), "f");
        assert_eq!(quality_to_rid(lp, Low, &space), "q");
    }

    #[test]
    fn two_layers_presence_aware() {
        let lm = Some([true, true, false]);
        assert_eq!(quality_to_spatial(lm, High), 1);
        assert_eq!(spatial_to_quality(lm, 1), Medium);
        let lh = Some([true, false, true]);
        assert_eq!(quality_to_spatial(lh, Medium), 1);
        assert_eq!(spatial_to_quality(lh, 1), High);
        let mh = Some([false, true, true]);
        assert_eq!(quality_to_spatial(mh, Low), 0);
        assert_eq!(quality_to_spatial(mh, Medium), 0);
        assert_eq!(quality_to_spatial(mh, High), 1);
        assert_eq!(spatial_to_quality(mh, 0), Medium);
        let space = rid_space_from_sdp(&rids(&["q", "h"]));
        assert_eq!(spatial_to_rid(mh, 2, &space), "h");
    }

    #[test]
    fn single_layer_is_spatial_zero() {
        let h = Some([false, false, true]);
        assert_eq!(quality_to_spatial(h, High), 0);
        assert_eq!(spatial_to_quality(h, 0), High);
        let mut layers = vec![layer(High, 720)];
        rewrite_layers(&mut layers, &[]);
        assert_eq!(layers[0].spatial_layer, 0);
        assert_eq!(layers[0].rid, "");
    }

    #[test]
    fn no_presence_defaults() {
        assert_eq!(quality_to_spatial(None, Medium), 1);
        assert_eq!(spatial_to_rid(None, 2, &Default::default()), "f");
        assert_eq!(quality_to_spatial(None, Off), INVALID_SPATIAL);
    }

    #[test]
    fn rewrite_sets_rids_from_sdp() {
        let mut layers = vec![layer(High, 720), layer(Low, 180), layer(Medium, 360)];
        rewrite_layers(&mut layers, &rids(&["q", "h", "f"]));
        assert_eq!(
            layers.iter().map(|l| l.quality).collect::<Vec<_>>(),
            vec![Low, Medium, High]
        );
        assert_eq!(
            layers.iter().map(|l| l.rid.as_str()).collect::<Vec<_>>(),
            vec!["q", "h", "f"]
        );
        assert_eq!(
            layers.iter().map(|l| l.spatial_layer).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(spatial_for_rid(&layers, "h"), 1);
        assert_eq!(spatial_for_rid(&layers, ""), 0);
        assert_eq!(spatial_for_rid(&layers, "x"), 0);
    }

    #[test]
    fn rid_space_normalises_order() {
        assert_eq!(
            rid_space_from_sdp(&rids(&["f", "q", "h"])),
            ["q".to_string(), "h".into(), "f".into()]
        );
        assert_eq!(
            rid_space_from_sdp(&rids(&["~q", "f"])),
            ["q".to_string(), "f".into(), String::new()]
        );
        assert_eq!(
            rid_space_from_sdp(&rids(&["0", "2"])),
            ["2".to_string(), "0".into(), String::new()]
        );
        assert_eq!(
            rid_space_from_sdp(&rids(&["a", "b"])),
            ["a".to_string(), "b".into(), String::new()]
        );
    }

    #[test]
    fn rid_normalization_preserves_original_tail_and_input() {
        for (input, expected) in [
            (["h", "", "f"], ["h", "f", "f"]),
            (["", "h", "f"], ["h", "f", "f"]),
            (["1", "", "0"], ["1", "0", "0"]),
            (["q", "q", "f"], ["q", "f", "f"]),
            (["f", "f", "f"], ["f", "f", "f"]),
            (["", "", ""], ["", "", ""]),
            (["q", "", "f"], ["q", "f", "f"]),
            (["x", "", "f"], ["x", "", "f"]),
            (["q", "1", "f"], ["q", "1", "f"]),
            (["f", "h", "q"], ["q", "h", "f"]),
        ] {
            let original = rids(&input);
            assert_eq!(rid_space_from_sdp(&original), expected, "{input:?}");
            assert_eq!(original, input);
        }
        assert_eq!(
            rid_space_from_sdp(&rids(&["~h", "", "~f", "x"])),
            ["h", "f", "f"]
        );
        assert_eq!(rid_space_from_sdp(&rids(&["h", "f"])), ["h", "f", ""]);
    }

    #[test]
    fn rewritten_layers_consume_normalized_tail_without_losing_metadata() {
        let mut layers = vec![layer(High, 720), layer(Low, 180), layer(Medium, 360)];
        for (i, layer) in layers.iter_mut().enumerate() {
            layer.bitrate = 1000 + i as u32;
            layer.ssrc = 2000 + i as u32;
            layer.repair_ssrc = 3000 + i as u32;
        }
        let mut expected = layers.clone();
        expected.sort_by_key(|l| l.quality);
        for (i, layer) in expected.iter_mut().enumerate() {
            layer.spatial_layer = i as i32;
            layer.rid = ["h", "f", "f"][i].into();
        }
        rewrite_layers(&mut layers, &rids(&["h", "", "f"]));
        assert_eq!(layers, expected);
        assert_eq!(rid_for_spatial(&layers, 2), Some("f"));
        assert_eq!(spatial_for_rid(&layers, "f"), 1);
        assert_eq!(spatial_for_quality(&layers, High), 2);
    }

    #[test]
    fn fec_forwarded_dimensions_follow_quality_presence_after_layer_changes() {
        let mut layers = vec![layer(Low, 180), layer(High, 720)];
        rewrite_layers(&mut layers, &rids(&["q", "f"]));
        assert_eq!(fec_forwarded_dimensions(&layers, 0), (320, 180));
        assert_eq!(fec_forwarded_dimensions(&layers, 1), (1280, 720));
        // A report can arrive while the old spatial target is still current.
        assert_eq!(fec_forwarded_dimensions(&layers, 2), (1280, 720));
        assert_eq!(fec_forwarded_dimensions(&layers[1..], 0), (1280, 720));
        assert_eq!(fec_forwarded_dimensions(&layers[..1], 1), (0, 0));
        assert_eq!(fec_forwarded_dimensions(&layers, -1), (0, 0));
    }

    #[test]
    fn spatial_for_quality_prefers_exact_layer() {
        let mut layers = vec![layer(Low, 180), layer(High, 720)];
        rewrite_layers(&mut layers, &rids(&["q", "h"]));
        assert_eq!(spatial_for_quality(&layers, High), 1);
        assert_eq!(spatial_for_quality(&layers, Medium), 1);
        assert_eq!(spatial_for_quality(&layers, Off), INVALID_SPATIAL);
        assert_eq!(quality_for_spatial(&layers, 1), High);
        assert_eq!(quality_for_spatial(&layers, -1), Off);
        assert_eq!(rid_for_spatial(&layers, 1), Some("h"));
    }

    #[test]
    fn dimension_to_quality_without_declared_layers() {
        assert_eq!(quality_for_dimension(&[], &[], (540, 960), (200, 400)), Low);
        assert_eq!(
            quality_for_dimension(&[], &[], (1080, 720), (200, 250)),
            Medium
        );
        assert_eq!(quality_for_dimension(&[], &[], (0, 0), (180, 320)), High);
    }

    #[test]
    fn dimension_to_quality_with_tolerance() {
        let quality_for_dimension = |layers: &[VideoLayer], sizes: &[(u32, u32)], h| {
            let height = layers.iter().map(|l| l.height).max().unwrap_or(0);
            super::quality_for_dimension(layers, sizes, (1280, height), (320, h))
        };
        let layers = vec![layer(Low, 180), layer(Medium, 360), layer(High, 720)];
        assert_eq!(quality_for_dimension(&layers, &[], 180), Low);
        assert_eq!(quality_for_dimension(&layers, &[], 201), Low);
        assert_eq!(quality_for_dimension(&layers, &[], 202), Medium);
        assert_eq!(quality_for_dimension(&layers, &[], 0), Low);
        let unknown = vec![layer(Low, 0), layer(High, 0)];
        assert_eq!(quality_for_dimension(&unknown, &[], 180), High);
        assert_eq!(
            quality_for_dimension(&unknown, &[(320, 180), (640, 360)], 180),
            Low
        );
        // 200 * 0.9 = 180 fits the 180p layer
        assert_eq!(quality_for_dimension(&layers, &[], 200), Low);
        assert_eq!(quality_for_dimension(&layers, &[], 210), Medium);
        assert_eq!(quality_for_dimension(&layers, &[], 720), High);
        assert_eq!(quality_for_dimension(&layers, &[], 1080), High);
        let two = vec![layer(Low, 180), layer(Medium, 360)];
        assert_eq!(quality_for_dimension(&two, &[], 1080), Medium);
    }

    #[test]
    fn synthesized_layers() {
        assert_eq!(synthesize_layers(&[]).len(), 1);
        let s = synthesize_layers(&rids(&["q", "h", "f"]));
        assert_eq!(
            s.iter().map(|l| l.quality).collect::<Vec<_>>(),
            vec![Low, Medium, High]
        );
    }
}

#[cfg(test)]
mod rid_normalization_source_differential {
    use super::*;
    use serde_json::{Value, json};
    use std::io::Write;

    #[test]
    #[ignore = "requires original Go VIDEO_RID_GO_RESULTS and fresh VIDEO_RID_RUST_RESULTS"]
    fn normalized_rid_matrix() {
        let rows = std::fs::read_to_string(
            std::env::var_os("VIDEO_RID_GO_RESULTS").expect("original Go observations required"),
        )
        .unwrap();
        let rows: Vec<Value> = rows
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), 512);
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(
                std::env::var_os("VIDEO_RID_RUST_RESULTS")
                    .expect("fresh Rust result path required"),
            )
            .unwrap();
        let domain = ["", "q", "h", "f", "2", "1", "0", "x"];
        let mut failures = Vec::new();
        let mut index = 0;
        for (i, a) in domain.iter().enumerate() {
            for (j, b) in domain.iter().enumerate() {
                for (k, c) in domain.iter().enumerate() {
                    let id = format!("rid-{i}-{j}-{k}");
                    let input = [a.to_string(), b.to_string(), c.to_string()];
                    let expected = &rows[index];
                    assert_eq!(expected["id"], id);
                    assert_eq!(expected["input"], json!(input));
                    assert_eq!(expected.as_object().unwrap().len(), 4);
                    let normalized = rid_space_from_sdp(&input);
                    let mappings: Vec<Vec<String>> = (0..8)
                        .map(|mask| {
                            let layers: Vec<VideoLayer> = (0..3)
                                .filter(|q| mask & (1 << q) != 0)
                                .map(|q| VideoLayer {
                                    quality: VideoQuality::from_i32(q),
                                    width: 0,
                                    height: 0,
                                    bitrate: 0,
                                    ssrc: 0,
                                    spatial_layer: 0,
                                    rid: String::new(),
                                    repair_ssrc: 0,
                                })
                                .collect();
                            (0..3)
                                .map(|q| {
                                    quality_to_rid(
                                        presence(&layers),
                                        VideoQuality::from_i32(q),
                                        &normalized,
                                    )
                                })
                                .collect()
                        })
                        .collect();
                    let observed = json!({"id": id, "input": input, "normalized": normalized, "mappings": mappings});
                    writeln!(output, "{observed}").unwrap();
                    if &observed != expected {
                        failures.push(id);
                    }
                    index += 1;
                }
            }
        }
        output.sync_all().unwrap();
        assert_eq!(index, 512);
        println!(
            "RID_SOURCE cases={index} passed={} failed={}",
            index - failures.len(),
            failures.len()
        );
        assert!(failures.is_empty(), "RID source mismatches: {failures:?}");
    }
}

#[cfg(test)]
mod open_quality_consumers {
    use super::*;
    fn layer(raw: i32) -> VideoLayer {
        VideoLayer {
            quality: VideoQuality::from_i32(raw),
            width: 1280,
            height: 720,
            bitrate: 100_000,
            ssrc: 1,
            spatial_layer: 0,
            rid: String::new(),
            repair_ssrc: 0,
        }
    }
    #[test]
    fn unknown_published_quality_never_aliases_low_or_a_known_spatial_layer() {
        for raw in [4, 77, i32::MAX] {
            let mut layers = vec![layer(2), layer(raw)];
            rewrite_layers(&mut layers, &["q".into(), "f".into()]);
            assert_eq!(presence(&layers), Some([false, false, true]));
            assert_eq!(layers[0].quality, VideoQuality::High);
            assert_eq!(layers[0].spatial_layer, 0);
            assert_eq!(layers[1].quality.as_i32(), raw);
            assert_eq!(layers[1].spatial_layer, INVALID_SPATIAL);
            assert_eq!(
                spatial_for_quality(&layers, VideoQuality::from_i32(raw)),
                INVALID_SPATIAL
            );
            assert_eq!(quality_for_spatial(&layers, 0), VideoQuality::High);
        }
    }
    #[test]
    fn undeclared_quality_uses_go_default_but_empty_single_layer_stays_zero() {
        let layers = [layer(0), layer(1), layer(2)];
        for raw in [i32::MIN, -1, 4, 77, i32::MAX] {
            let q = VideoQuality::from_i32(raw);
            assert_eq!(quality_to_spatial(None, q), INVALID_SPATIAL);
            assert_eq!(quality_to_spatial(presence(&layers), q), INVALID_SPATIAL);
            assert_eq!(spatial_for_quality(&layers, q), INVALID_SPATIAL);
            assert_eq!(
                spatial_for_quality(&[], q),
                0,
                "Go GetSpatialLayerForVideoQuality empty-layer fallback"
            );
        }
        assert_eq!(spatial_for_quality(&[], VideoQuality::Off), INVALID_SPATIAL);
        // Fixed Go's LayerPresence directly indexes negative quality and can
        // panic there. We retain its identity but safely exclude that value
        // from known presence rather than introducing an array-index panic.
        assert_eq!(presence(&[layer(-1)]), Some([false; 3]));
    }
}

/// Paired fixed-Go source differential for SIGNAL:VideoLayer.OpenQualityConsumers.
/// Reads the ACTUAL original pkg/sfu/buffer consumer outcomes emitted by
/// tests/oracles/video-quality-source (env VIDEO_QUALITY_GO_RESULTS) and compares
/// every row against the Rust mirrors over the same 1056-case inventory. Source-level
/// mapping evidence only: not real SRTP forwarding, not the assembled main server,
/// not dynacast demand ordering, not the participant.go cloneLayers metadata-sort
/// producer leg (those stay component M04 / main / genuine OPEN residuals).
#[cfg(test)]
mod video_quality_source_differential {
    use super::*;

    fn vi32(v: &serde_json::Value) -> i32 {
        i32::try_from(v.as_i64().unwrap()).unwrap()
    }
    fn vu32(v: &serde_json::Value) -> u32 {
        u32::try_from(v.as_i64().unwrap()).unwrap()
    }
    fn build_layers(case: &serde_json::Value) -> Vec<VideoLayer> {
        case["layers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| VideoLayer {
                quality: VideoQuality::from_i32(vi32(&l["quality"])),
                spatial_layer: vi32(&l["spatial"]),
                rid: l["rid"].as_str().unwrap().to_string(),
                width: vu32(&l["width"]),
                height: vu32(&l["height"]),
                bitrate: vu32(&l["bitrate"]),
                ssrc: vu32(&l["ssrc"]),
                repair_ssrc: vu32(&l["repair_ssrc"]),
            })
            .collect()
    }

    #[test]
    #[ignore = "requires actual original buffer open-quality consumer matrix VIDEO_QUALITY_GO_RESULTS"]
    fn open_quality_consumers_actual_source_matrix() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("video_quality_cases.json")).unwrap();
        assert_eq!(cases.len(), 1056);
        let text = std::fs::read_to_string(
            std::env::var_os("VIDEO_QUALITY_GO_RESULTS").expect("actual original rows required"),
        )
        .unwrap();
        let rows: Vec<serde_json::Value> = text
            .lines()
            .map(|x| serde_json::from_str(x).unwrap())
            .collect();
        assert_eq!(rows.len(), cases.len());
        let mut seen = std::collections::BTreeSet::new();
        for (case, row) in cases.iter().zip(rows) {
            let id = case["id"].as_str().unwrap();
            assert_eq!(
                row.as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect::<std::collections::BTreeSet<_>>(),
                [
                    "id",
                    "input",
                    "presence",
                    "quality_to_spatial",
                    "get_spatial_for_quality",
                    "spatial_to_quality",
                    "spatial_to_rid",
                    "quality_to_rid",
                    "get_spatial_for_rid",
                    "get_quality_for_spatial",
                ]
                .into_iter()
                .collect()
            );
            assert_eq!(row["id"], case["id"]);
            assert!(seen.insert(id.to_owned()));
            assert_eq!(row["input"], case.clone(), "input echo {}", id);
            let layers = build_layers(case);
            let lp = presence(&layers);
            let rs = case["rid_space"].as_array().unwrap();
            let rid_space: [String; 3] = [
                rs[0].as_str().unwrap().to_string(),
                rs[1].as_str().unwrap().to_string(),
                rs[2].as_str().unwrap().to_string(),
            ];
            let q = VideoQuality::from_i32(vi32(&case["query_quality"]));
            let spatial = vi32(&case["query_spatial"]);
            let rid = case["query_rid"].as_str().unwrap();
            match lp {
                None => assert!(row["presence"].is_null(), "presence {}", id),
                Some(p) => {
                    let a = row["presence"].as_array().unwrap();
                    assert_eq!(a.len(), 3, "presence len {}", id);
                    for i in 0..3 {
                        assert_eq!(a[i].as_bool().unwrap(), p[i], "presence[{}] {}", i, id);
                    }
                }
            }
            assert_eq!(
                vi32(&row["quality_to_spatial"]),
                quality_to_spatial(lp, q),
                "quality_to_spatial {}",
                id
            );
            assert_eq!(
                vi32(&row["get_spatial_for_quality"]),
                spatial_for_quality(&layers, q),
                "get_spatial_for_quality {}",
                id
            );
            assert_eq!(
                vi32(&row["spatial_to_quality"]),
                spatial_to_quality(lp, spatial).as_i32(),
                "spatial_to_quality {}",
                id
            );
            assert_eq!(
                row["spatial_to_rid"].as_str().unwrap(),
                spatial_to_rid(lp, spatial, &rid_space),
                "spatial_to_rid {}",
                id
            );
            assert_eq!(
                row["quality_to_rid"].as_str().unwrap(),
                quality_to_rid(lp, q, &rid_space),
                "quality_to_rid {}",
                id
            );
            assert_eq!(
                vi32(&row["get_spatial_for_rid"]),
                spatial_for_rid(&layers, rid),
                "get_spatial_for_rid {}",
                id
            );
            assert_eq!(
                vi32(&row["get_quality_for_spatial"]),
                quality_for_spatial(&layers, spatial).as_i32(),
                "get_quality_for_spatial {}",
                id
            );
        }
    }
}
