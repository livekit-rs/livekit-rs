//! Per-original-DD-packet selection and source-preserving output descriptors.
use super::{Forwarder, Picture, decisions::Decision, packet_descriptor, packet_receiver::Parsed};
use std::sync::Arc;
#[derive(Default)]
pub(super) struct FrameNumberWrapper {
    offset: u64,
    last: Option<u64>,
}
impl FrameNumberWrapper {
    fn update(&mut self, new: u64, attached: bool) -> u16 {
        let Some(last) = self.last else {
            self.last = Some(new);
            return new as u16;
        };
        if new <= last {
            return new.wrapping_add(self.offset) as u16;
        }
        if attached {
            let new16 = new.wrapping_add(self.offset) as u16;
            let last16 = last.wrapping_add(self.offset) as u16;
            let diff = new16.wrapping_sub(last16);
            if diff > 0x8000 || (diff == 0x8000 && new16 < last16) {
                self.offset = self.offset.wrapping_add(u64::from(65535 - diff) + 6000);
            }
        }
        self.last = Some(new);
        new.wrapping_add(self.offset) as u16
    }
}
#[derive(Default)]
pub(crate) struct Selector {
    state: Forwarder,
    generation: Option<u64>,
    keyframe: Option<u64>,
    valid: bool,
    target_layers: Vec<(u8, u8)>,
    active_targets: u32,
    selected_targets: Option<((u8, u8), u32)>,
    decodable: u8,
    marker_timestamp: u64,
    wrapper: FrameNumberWrapper,
}
pub(crate) struct Selected {
    pub descriptor: Arc<[u8]>,
    pub spatial: u8,
    pub temporal: u8,
    pub marker: bool,
}
impl Selector {
    // Before the first DD packet, leave the base selector in charge.
    pub fn layer_locked(&self, spatial: i32) -> Option<bool> {
        self.generation.map(|_| {
            self.valid && (0..8).contains(&spatial) && self.decodable & (1 << spatial) != 0
        })
    }

    fn update_decodable(&mut self) {
        // A rejected packet can break the last usable chain. Update sync
        // before returning, even if the forwarded spatial layer did not move.
        self.decodable = 0;
        let Some(structure) = &self.state.source_structure else {
            return;
        };
        for (target, &(s, _)) in self.target_layers.iter().enumerate() {
            if self.active_targets & (1 << target) != 0
                && (structure.chains == 0
                    || structure
                        .protected_by_chain
                        .get(target)
                        .and_then(|index| self.state.source_chains.get(*index))
                        .is_some_and(|chain| !chain.broken))
            {
                self.decodable |= 1 << s;
            }
        }
    }

    pub fn restart(&mut self) {
        self.selected_targets = None;
        self.reset_source();
    }

    // A DD generation change resets source dependencies, but Go retains
    // the subscriber's outgoing mask until the selected layer changes.
    fn reset_source(&mut self) {
        self.decodable = 0;
        self.target_layers.clear();
        self.active_targets = 0;
        self.marker_timestamp = 0;
        self.state = Default::default();
        self.valid = false;
        self.keyframe = None;
        self.generation = None;
    }
    pub fn select(
        &mut self,
        parsed: &Parsed,
        spatial: i32,
        temporal: u8,
        marker: bool,
        current: i32,
        timestamp: u64,
    ) -> Option<Selected> {
        let dd = &parsed.descriptor;
        // Late packets still use the current decision cache and keyframe checks.
        if self
            .generation
            .is_none_or(|current| parsed.generation > current)
        {
            self.reset_source();
            self.generation = Some(parsed.generation);
        }
        if !self.valid && dd.attached.is_none() {
            return None;
        }
        if self.state.source_decisions.evicted(parsed.frame) {
            return None;
        }
        let dropped = self.state.source_decisions.get(parsed.frame) == Decision::Dropped;
        if dropped && !parsed.structure_updated && !parsed.active_targets_updated {
            return None;
        }
        if parsed.structure_updated {
            self.target_layers.clear();
            self.target_layers
                .extend((0..parsed.structure.targets).map(|target| {
                    let (s, t) = parsed.target_max_layer(target);
                    (s as u8, t as u8)
                }));
            self.valid = true;
            self.keyframe = Some(parsed.keyframe);
        }
        // A late keyframe installs its own targets even when the source
        // parser has already seen a newer mask. Retain the subscriber's
        // mask until another update actually reaches this selector.
        if parsed.active_targets_updated && let Some(mask) = dd.active {
            self.active_targets = mask;
        }
        if !dropped && self.keyframe != Some(parsed.keyframe) {
            self.state.record_source_decision(parsed.frame, false);
            self.valid = false;
            return None;
        }
        let picture = Picture {
            frames: vec![dd.clone()],
            packet_layers: vec![],
            packet_frames: vec![],
            // A delayed packet may have been parsed against an older template
            // with the same keyframe number. Select and write against the
            // structure actually installed for this subscriber.
            structure: dd
                .attached
                .as_ref()
                .or(self.state.source_structure.as_ref())?
                .clone(),
            active_targets: self.active_targets,
            frame_target_masks: vec![self.active_targets],
            units: vec![],
            highest: i32::from(dd.dependency.spatial),
            temporal: dd.dependency.temporal,
            keyframe: dd.attached.is_some(),
            resolutions: parsed.structure.resolutions.clone(),
        };
        // The subscriber may already have closed this temporal unit at a
        // lower layer. Observe the chains but never mark that upgrade sent.
        let closed_upgrade = current >= 0
            && i32::from(dd.dependency.spatial) > current
            && timestamp <= self.marker_timestamp;
        // A restart can reuse a keyframe number with a different chain layout.
        // Apply mask changes, but never advance chains from incompatible diffs.
        let incompatible = !parsed.structure_updated
            && dd.dependency.chains.len() != self.state.source_chains.len();
        let admitted = self.state.observe_integrity(
            &picture,
            spatial,
            temporal,
            dropped || incompatible,
            Some(parsed.frame),
        );
        if incompatible || (admitted && closed_upgrade) {
            self.state.record_source_decision(parsed.frame, false);
        }
        if !admitted || closed_upgrade {
            self.update_decodable();
            return None;
        }
        let (selected_spatial, selected_temporal) = *self.state.selected_layers.get(&dd.frame)?;
        // Go updates the outgoing mask on layer switches. A new source
        // structure at the same layer updates decoding state independently.
        let layer = (selected_spatial, selected_temporal);
        let active = match self.selected_targets {
            Some((previous, mask)) if previous == layer && current >= 0 => mask,
            _ => {
                let mut mask = 0u32;
                // Go computes the switch mask from ddwdt.DecodeTargets.
                // A late packet may predate the subscriber's current templates.
                for target in 0..parsed.structure.targets {
                    let (s, t) = parsed.target_max_layer(target);
                    if s <= usize::from(selected_spatial) && t <= usize::from(selected_temporal) {
                        mask |= 1u32 << target;
                    }
                }
                self.selected_targets = Some((layer, mask));
                mask
            }
        };
        let frame = self.wrapper.update(parsed.frame, parsed.structure_updated);
        let active = if dd.attached.is_some() {
            dd.active.unwrap_or(parsed.active)
        } else {
            active
        };
        let descriptor = packet_descriptor::encode(dd, &picture.structure, frame, active);
        if descriptor.is_none() || parsed.integrity {
            self.state
                .record_source_decision(parsed.frame, descriptor.is_some());
        }
        self.update_decodable();
        let descriptor = descriptor?;
        let marker = marker || (dd.last && dd.dependency.spatial == selected_spatial);
        if marker {
            self.marker_timestamp = self.marker_timestamp.max(timestamp);
        }
        Some(Selected {
            descriptor: descriptor.into(),
            spatial: selected_spatial,
            temporal: selected_temporal,
            marker,
        })
    }
}

#[cfg(test)]
mod original_wrapper_oracle {
    use super::*;
    #[test]
    fn long_reference_lists_obey_the_wire_limit_and_failed_rewrites_are_dropped() {
        use crate::av1::{PacketReceiver, RawDescriptor, descriptor};
        let mut selector = Selector::default();
        let mut rx = PacketReceiver::default();
        let now = std::time::Instant::now();
        let mut parse = |seq, bytes: &[u8]| {
            let mut ext = str0m::rtp::ExtensionValues::default();
            ext.user_values.set(RawDescriptor(Arc::from(bytes)));
            rx.parse(&ext, seq, now, false).unwrap()
        };
        // Go DependencyDescriptorExtension.Marshal, one template with 32 targets.
        let key = parse(
            1,
            &[
                0xc0, 1, 0xf4, 0x80, 0x1f, 0xea, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0x80, 0,
            ],
        );
        selector.select(&key, 0, 0, true, -1, 1).unwrap();
        for (seq, count, length) in [(2, 33, 62), (3, 143, 255)] {
            let mut bytes = descriptor::encode(
                499 + seq,
                false,
                &(300..300 + count).collect::<Vec<_>>(),
                (0, 0),
            )
            .unwrap();
            bytes[0] = 0xc0;
            assert_eq!(bytes.len(), length);
            let packet = parse(u64::from(seq), &bytes);
            assert_eq!(packet.descriptor.dependency.diffs.len(), usize::from(count));
            let out = selector.select(&packet, 0, 0, true, 0, u64::from(seq));
            assert_eq!(out.is_some(), count == 33);
        }
        // Adding the downstream mask to the 255-byte descriptor exceeded the limit.
        assert_eq!(selector.state.source_decisions.get(502), Decision::Dropped);
        assert_eq!(selector.marker_timestamp, 2);
        let mut dependent = descriptor::encode(504, false, &[2], (0, 0)).unwrap();
        dependent[0] = 0xc0;
        let next = parse(4, &dependent);
        assert_eq!(next.descriptor.dependency.diffs, vec![2]);
        assert!(selector.select(&next, 0, 0, true, 0, 4).is_none());
    }

    #[test]
    fn spatial_upgrade_respects_the_last_emitted_marker() {
        use crate::av1::{PacketReceiver, RawDescriptor};
        let now = std::time::Instant::now();
        let ts = u64::from(u32::MAX);
        for (last, upper_ts, allowed) in [
            (true, ts, false),
            (true, ts - 1, false),
            (true, ts + 1, true),
            (false, ts, true),
        ] {
            let mut selector = Selector::default();
            let mut rx = PacketReceiver::default();
            let mut parse = |seq, bytes: &[u8]| {
                let mut ext = str0m::rtp::ExtensionValues::default();
                ext.user_values.set(RawDescriptor(Arc::from(bytes)));
                rx.parse(&ext, seq, now, false).unwrap()
            };
            let flags = if last { 0xc0 } else { 0x80 };
            let lower = parse(1, &[flags, 0, 1, 0x80, 0x01, 0xba, 0x20]);
            let sent = selector.select(&lower, 0, 0, false, -1, ts).unwrap();
            assert_eq!(sent.marker, last);
            let upper = parse(2, &[0xc1, 0, 2]);
            assert_eq!(upper.spatial(), 1);
            let selected = selector.select(&upper, 1, 0, true, 0, upper_ts);
            assert_eq!(selected.is_some(), allowed, "last={last} ts={upper_ts}");
            if !allowed {
                assert_eq!(selector.state.source_decisions.get(2), Decision::Dropped);
            }
        }
    }

    #[test]
    fn dropped_frame_still_installs_late_templates_for_the_next_packet() {
        use crate::av1::{PacketReceiver, RawDescriptor};
        let mut rx = PacketReceiver::default();
        let mut selector = Selector::default();
        let now = std::time::Instant::now();
        let mut parse = |seq, bytes: &[u8]| {
            let mut ext = str0m::rtp::ExtensionValues::default();
            ext.user_values.set(RawDescriptor(Arc::from(bytes)));
            rx.parse(&ext, seq, now, false).unwrap()
        };
        let key = parse(10, &[0xc0, 0, 10, 0x80, 0x01, 0xba, 0x20]);
        selector.generation = Some(key.generation);
        selector.state.record_source_decision(10, false);
        assert!(selector.select(&key, 0, 0, true, -1, 3000).is_none());
        assert_eq!(selector.state.source_decisions.get(10), Decision::Dropped);
        let next = parse(11, &[0xc0, 0, 11]);
        assert!(selector.select(&next, 0, 0, true, -1, 6000).is_some());

        // Once the decision falls out of the 256-frame cache, even metadata
        // from that frame must be ignored.
        selector.state.record_source_decision(266, true);
        assert!(selector.select(&key, 0, 0, true, 0, 3000).is_none());

        // A subscriber may miss a full 16-bit cycle while paused. The
        // receiver still knows this keyframe is new, despite identical bytes.
        let mut resumed = key;
        resumed.frame += 65536;
        resumed.keyframe = resumed.frame;
        assert!(selector.select(&resumed, 0, 0, true, -1, 9000).is_some());
        assert_eq!(
            selector.state.source_decisions.get(65546),
            Decision::Forwarded
        );
        assert!(selector.state.source_decisions.evicted(10));
    }

    #[test]
    #[ignore = "requires original Go FrameNumberWrapper actual observer output"]
    fn original_frame_number_offset_preserves_unknown_dependencies_late_packets_and_gop_wraps() {
        let path =
            std::env::var("GO_AV1_WRAPPER_RESULTS").expect("actual original Go frame wrapper log");
        let input = std::fs::read_to_string(path).unwrap();
        let mut wrapper = FrameNumberWrapper::default();
        let mut count = 0;
        for line in input.lines() {
            let Some(row) = line.strip_prefix("SOURCE_DD_WRAPPER ") else {
                continue;
            };
            let row: serde_json::Value = serde_json::from_str(row).unwrap();
            let actual = wrapper.update(
                row["frame"].as_u64().unwrap(),
                row["attached"].as_bool().unwrap(),
            );
            assert_eq!(
                u64::from(actual),
                row["output"].as_u64().unwrap(),
                "actual original source wrapper row {count}"
            );
            count += 1;
        }
        assert_eq!(
            count, 10,
            "source early/late/unknown references and every GOP offset transition required"
        );
    }
}

#[test]
fn late_structure_restores_subscriber_targets_until_the_next_mask_update() {
    use super::{PacketReceiver, RawDescriptor};
    let mut rx = PacketReceiver::default();
    let mut selector = Selector::default();
    let now = std::time::Instant::now();
    let mut receive = |seq: u8, raw: &[u8]| {
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(RawDescriptor(Arc::from(raw)));
        let parsed = rx.parse(&ext, seq.into(), now, false).unwrap();
        let selected = selector.select(&parsed, 0, 0, true, 0, u64::from(seq) * 3000);
        (parsed.active, selected.is_some())
    };
    let key = |seq| [0xc0, 0, seq, 0x80, 1, 0xba, 0x20];
    assert_eq!(receive(1, &key(1)), (3, true));
    assert_eq!(receive(3, &[0xc0, 0, 3, 64]), (0, false));
    // The upstream mask stays at zero. The late key carries its own mask.
    assert_eq!(receive(2, &key(2)), (0, true));
    assert_eq!(receive(4, &[0xc0, 0, 4]), (0, true));
    assert_eq!(receive(5, &[0xc0, 0, 5, 70]), (3, true));
    assert_eq!(receive(6, &[0xc0, 0, 6, 64]), (0, false));
}

#[test]
fn late_generation_uses_current_decision_window_without_restarting() {
    use super::{PacketReceiver, RawDescriptor};
    let now = std::time::Instant::now();
    let parse = |rx: &mut PacketReceiver, frame: u16, key: bool, generation| {
        let [hi, lo] = frame.to_be_bytes();
        let mut raw = vec![0xc0, hi, lo];
        if key {
            raw.extend([0x80, 1, 0xba, 0x20]);
        }
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(RawDescriptor(Arc::from(raw)));
        let mut packet = rx.parse(&ext, frame.into(), now, false).unwrap();
        packet.generation = generation;
        packet
    };
    for start in [1, 600] {
        let mut selector = Selector::default();
        let mut send = |p: &super::packet_receiver::Parsed| {
            selector.select(p, 0, 0, true, 0, p.frame * 3000).is_some()
        };
        let mut old = PacketReceiver::default();
        assert!(send(&parse(&mut old, 300, true, 0)));
        let late = parse(&mut old, 301, false, 0);
        let mut current = PacketReceiver::default();
        assert!(send(&parse(&mut current, start, true, 1)));
        assert!(send(&parse(&mut current, 3000, true, 1)));
        assert!(!send(&late));
        // Only a frame inside the evicted range bypasses keyframe validation.
        assert_eq!(send(&parse(&mut current, 3001, false, 1)), start == 1);
    }
}

#[test]
fn mismatched_chain_count_drops_only_the_incompatible_frame() {
    use super::{PacketReceiver, RawDescriptor};
    let now = std::time::Instant::now();
    let parse = |rx: &mut PacketReceiver, raw: &[u8], generation| {
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(RawDescriptor(Arc::from(raw)));
        let mut packet = rx.parse(&ext, raw[2].into(), now, false).unwrap();
        packet.generation = generation;
        packet
    };
    let mut selector = Selector::default();
    let mut old = PacketReceiver::default();
    let mut current = PacketReceiver::default();
    let key = parse(&mut old, &[0xc0, 0, 1, 0x80, 1, 0xba, 0x22, 0, 0], 0);
    let delayed = parse(&mut old, &[0xc0, 0, 2], 0);
    let restart = parse(&mut current, &[0xc0, 0, 1, 0x80, 1, 0xba, 0x20], 1);
    let next = parse(&mut current, &[0xc0, 0, 3], 1);
    for packet in [&key, &restart] {
        assert!(selector.select(packet, 0, 0, true, 0, 3000).is_some());
    }
    assert!(selector.select(&delayed, 0, 0, true, 0, 6000).is_none());
    assert_eq!(selector.state.source_decisions.get(2), Decision::Dropped);
    assert_eq!(selector.layer_locked(0), Some(true));
    assert!(selector.select(&next, 0, 0, true, 0, 9000).is_some());
}

#[test]
fn delayed_frame_uses_subscriber_templates_and_packet_switch_targets() {
    use super::{PacketReceiver, RawDescriptor};
    let now = std::time::Instant::now();
    let parse = |rx: &mut PacketReceiver, raw: &[u8], generation| {
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(RawDescriptor(Arc::from(raw)));
        let mut packet = rx.parse(&ext, raw[2].into(), now, false).unwrap();
        packet.generation = generation;
        packet
    };
    let one = &[0xc0, 0, 1, 0x80, 0, 0xe0][..];
    let two = &[0xc0, 0, 1, 0x80, 1, 0xba, 0x20][..];
    for (before, after) in [(one, two), (two, one)] {
        let mut selector = Selector::default();
        let mut old = PacketReceiver::default();
        let mut current = PacketReceiver::default();
        let key = parse(&mut old, before, 0);
        let delayed = parse(&mut old, &[0xc0, 0, 2], 0);
        let restart = parse(&mut current, after, 1);
        let next = parse(&mut current, &[0xc0, 0, 3], 1);
        for packet in [&key, &restart] {
            assert!(selector.select(packet, 1, 0, true, 0, 3000).is_some());
        }
        let late = selector.select(&delayed, 1, 0, true, 0, 6000);
        if after == two {
            assert!(late.is_none());
        } else {
            assert_eq!(&*late.unwrap().descriptor, &[0xc0, 0, 2, 0x66, 0x80]);
        }
        assert!(selector.select(&next, 1, 0, true, 0, 9000).is_some());
    }

    // Go Select after a pause. Both generations reuse keyframe 1, but
    // target 1 was S1 on the delayed packet and is now S0.
    let mut selector = Selector::default();
    let mut old = PacketReceiver::default();
    let mut current = PacketReceiver::default();
    let key = parse(&mut old, two, 1);
    let delayed = parse(&mut old, &[0xc0, 0, 2], 1);
    let restart = parse(&mut current, &[0xc0, 0, 1, 0x80, 1, 0xe8, 0], 2);
    let next = parse(&mut current, &[0xc0, 0, 3], 2);
    for (packet, layer, time, expected) in [
        (&key, -1, 3000, two),
        (&restart, 0, 6000, &[0xc0, 0, 1, 0x80, 1, 0xe8, 0]),
        (&delayed, -1, 9000, &[0xc0, 0, 2, 0x42]),
        (&next, 0, 12000, &[0xc0, 0, 3, 0x42]),
    ] {
        let out = selector.select(packet, 0, 0, true, layer, time).unwrap();
        assert_eq!(&*out.descriptor, expected);
    }

    // The new S1 target has a broken chain. Go still checks its DTI
    // before falling back to S0, so the old two-target packet is dropped.
    let mut selector = Selector::default();
    let mut old = PacketReceiver::default();
    let mut current = PacketReceiver::default();
    let key = parse(&mut old, &[0xc0, 0, 1, 0x80, 1, 0xe9, 0xa0, 0x20], 1);
    let delayed = parse(&mut old, &[0xc0, 0, 2], 1);
    let restart = parse(&mut current, &[0xc0, 0, 1, 0x80, 2, 0xba, 0x82, 0x26, 2, 2], 2);
    let next = parse(&mut current, &[0xc0, 0, 3], 2);
    assert!(selector.select(&key, 1, 0, true, -1, 3000).is_some());
    assert!(selector.select(&restart, 1, 0, true, 0, 6000).is_some());
    assert!(selector.select(&delayed, 1, 0, true, 0, 9000).is_none());
    let out = selector.select(&next, 1, 0, true, 0, 12000).unwrap();
    assert_eq!(&*out.descriptor, &[0xc0, 0, 3, 0x43]);
}

#[test]
fn same_layer_structure_change_preserves_selected_target_mask() {
    check_same_layer_mask(false);
    check_same_layer_mask(true);
}

#[cfg(test)]
fn check_same_layer_mask(restart: bool) {
    use super::{PacketReceiver, RawDescriptor};
    let mut rx = PacketReceiver::default();
    let mut selector = Selector::default();
    let now = std::time::Instant::now();
    // Go DependencyDescriptor.Select, S0T0 throughout. The second structure
    // advertises two switch targets at the same layer instead of one.
    for (i, raw) in [
        &[0xc0, 0, 1, 0x80, 0, 0xe0][..],
        &[0xc0, 0, 2, 0x80, 1, 0xe8, 0],
        &[0xc0, 0, 3],
        &[0xc0, 0, 4],
    ].into_iter().enumerate() {
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(RawDescriptor(Arc::from(raw)));
        let mut parsed = rx.parse(&ext, i as u64 + 1, now, false).unwrap();
        if restart && i > 0 {
            parsed.generation += 1;
        }
        let selected = selector.select(&parsed, 0, 0, true, 0, (i as u64 + 1) * 3000).unwrap();
        if i < 2 {
            assert_eq!(&*selected.descriptor, raw);
        } else {
            assert_eq!(&*selected.descriptor, &[0xc0, 0, raw[2], 0x42]);
        }
    }
}
