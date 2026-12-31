//! Fixed Go simulcast DD temporal selection and per-subscriber descriptor clock.
use super::{OutPacketDescriptor, PacketParsed, packet_descriptor};

#[derive(Default)]
struct FrameHistory {
    highest: Option<u64>,
    decided: u64,
    forwarded: u64,
}

impl FrameHistory {
    fn decision(&self, frame: u64) -> Option<bool> {
        let delta = self.highest?.checked_sub(frame)?;
        if delta >= 64 || self.decided & (1 << delta) == 0 {
            return None;
        }
        Some(self.forwarded & (1 << delta) != 0)
    }

    fn record(&mut self, frame: u64, forwarded: bool) -> bool {
        let highest = self.highest.unwrap_or(frame);
        if self.highest.is_none() || frame >= highest.saturating_add(64) {
            *self = Self {
                highest: Some(frame),
                ..Self::default()
            };
        } else if frame > highest {
            self.decided <<= frame - highest;
            self.forwarded <<= frame - highest;
            self.highest = Some(frame);
        } else if highest - frame >= 64 {
            return false;
        }
        let bit = 1 << (self.highest.unwrap_or(frame) - frame);
        self.decided |= bit;
        if forwarded {
            self.forwarded |= bit;
        }
        true
    }
}

#[derive(Default)]
pub(crate) struct OneSelector {
    pub source: Option<u64>,
    pub reference: Option<i32>,
    pub disabled: bool,
    vp8_picture_ids: bool,
    // Go keeps Base.currentLayer when switching from DD to VP8 payload
    // selection. A filtered marker may already have lowered this layer.
    pub(crate) temporal: u8,
    references: FrameHistory,
    decisions: FrameHistory,
    descriptor_source: Option<(u64, u64)>,
    structure: Option<(u64, super::descriptor::Structure)>,
    frame_offset: u64,
    last_frame: Option<u64>,
}

impl OneSelector {
    pub fn observe_payload(&mut self, padding: bool, has_descriptor: bool) {
        if !padding && !has_descriptor {
            self.disable_descriptor();
        }
    }

    pub(crate) fn disable_descriptor(&mut self) {
        if self.disabled {
            return;
        }
        // Go discards the DD forwarder on payload fallback. A later receiver
        // must not inherit its clock. Keep the layer used for VP8 selection.
        self.disabled = true;
        self.resync();
        self.frame_offset = 0;
        self.last_frame = None;
    }

    // Go switches DDTemporal to the VP8 munger on the first PictureID.
    // That choice survives RID changes and individual packets omitting I.
    pub fn use_vp8_munger(&mut self, header: &str0m::rtp::Vp8Descriptor) -> bool {
        self.vp8_picture_ids |= header.picture_id().is_some();
        self.vp8_picture_ids
    }

    // Select returns the layer used for this packet. At a downgrade
    // marker the allocator already needs the layer of the next frame.
    pub fn current_temporal(&self) -> Option<u8> {
        (self.source.is_some() && !self.disabled).then_some(self.temporal)
    }

    pub fn select(
        &mut self,
        packet: &PacketParsed,
        cap: u8,
        key: bool,
        late: bool,
        marker: bool,
    ) -> Option<u8> {
        let current = self.select_temporal(packet, cap, key, late, marker);
        let forwarded = self.decisions.decision(packet.frame).unwrap_or_else(|| {
            let selected = packet.temporal() <= current;
            self.decisions.record(packet.frame, selected) && selected
        });
        forwarded.then_some(current)
    }

    pub fn select_temporal(
        &mut self,
        packet: &PacketParsed,
        cap: u8,
        key: bool,
        late: bool,
        marker: bool,
    ) -> u8 {
        let first = packet.descriptor.first && !late;
        let mut current = self.temporal;
        if current < cap && key {
            current = cap;
        } else if current < cap
            && first
            && self.references.highest.is_some()
            && packet.descriptor.dependency.diffs.iter().all(|diff| {
                *diff != 0
                    && packet
                        .frame
                        .checked_sub(u64::from(*diff))
                        .is_some_and(|frame| self.references.decision(frame) == Some(true))
            })
        {
            // ProcessFrameDependencyStructure orders decode targets by
            // spatial layer first. Pick the first eligible switch in that
            // order without sorting or allocating on the packet path.
            if let Some((_, temporal)) = (0..packet.structure.targets)
                .filter(|&target| packet.descriptor.dependency.indications.get(target) == Some(&2))
                .map(|target| packet.target_max_layer(target))
                .filter(|&(_, tid)| tid > usize::from(current) && tid <= usize::from(cap))
                .max()
            {
                current = temporal as u8;
            }
        }
        self.temporal = if current > cap && marker {
            cap
        } else {
            current
        };
        if key {
            self.references = FrameHistory::default();
        }
        if key || first {
            self.references
                .record(packet.frame, packet.temporal() <= current);
        }
        current
    }

    pub fn start_source(&mut self, source: u64, layer: i32) {
        self.source = Some(source);
        self.reference.get_or_insert(layer);
        self.decisions = FrameHistory::default();
    }

    pub fn resync(&mut self) {
        self.descriptor_source = None;
        self.structure = None;
    }

    // DDForwarder.GetState/SeedState carry only the extended output number.
    // The new receiver must supply its own structure and dependency history.
    pub(crate) fn last_output_frame(&self) -> Option<u64> {
        self.last_frame
    }

    pub(crate) fn seed_output_frame(&mut self, frame: Option<u64>) {
        self.last_frame = self.last_frame.max(frame);
    }

    pub fn restart_receiver(&mut self) {
        *self = Self {
            last_frame: self.last_frame,
            ..Self::default()
        };
    }

    pub fn descriptor(
        &mut self,
        source: u64,
        packet: &PacketParsed,
        temporal: u8,
    ) -> Option<OutPacketDescriptor> {
        let epoch = (source, packet.generation);
        if self.descriptor_source != Some(epoch) {
            // A new source needs a structure. A restart of the same source
            // establishes its offset even when the first packet is a delta.
            if self.descriptor_source.map(|e| e.0) != Some(source) && !packet.attached() {
                return None;
            }
            if let Some(last) = self.last_frame {
                let candidate = packet.frame.wrapping_add(self.frame_offset);
                if candidate <= last || candidate - last > 1 << 14 {
                    self.frame_offset = last.wrapping_add(1).wrapping_sub(packet.frame);
                }
            }
            self.descriptor_source = Some(epoch);
            self.structure = None;
        }
        if packet.attached() {
            self.structure = Some((packet.keyframe, packet.structure.clone()));
        }
        // A temporal filter can suppress the packet carrying a new template.
        let (keyframe, structure) = self.structure.as_ref()?;
        if packet.keyframe != *keyframe
            || packet.descriptor.dependency.chains.len() != structure.chains
        {
            return None;
        }
        let frame = packet.frame.wrapping_add(self.frame_offset);
        self.last_frame = Some(self.last_frame.map_or(frame, |last| last.max(frame)));
        let mask = (0..packet.structure.targets)
            .filter(|&target| packet.active & (1 << target) != 0)
            .filter(|&target| packet.target_max_layer(target).1 <= usize::from(temporal))
            .fold(0, |mask, target| mask | (1 << target));
        let raw = packet_descriptor::encode(&packet.descriptor, structure, frame as u16, mask)?;
        Some(OutPacketDescriptor(raw.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::av1::{PacketReceiver, RawDescriptor};
    use std::{sync::Arc, time::Instant};

    fn packet(frame: u64, key: u64, generation: u64) -> PacketParsed {
        let mut rx = PacketReceiver::default();
        let mut ext = str0m::rtp::ExtensionValues::default();
        let now = Instant::now();
        ext.user_values.set(RawDescriptor(Arc::from([
            0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20,
        ])));
        let mut parsed = rx.parse(&ext, 1, now, false).unwrap();
        if frame != key {
            ext.user_values.set(RawDescriptor(Arc::from([0xc0, 0, 2])));
            parsed = rx.parse(&ext, 2, now, false).unwrap();
        }
        parsed.frame = frame;
        parsed.keyframe = key;
        parsed.generation = generation;
        parsed
    }

    fn number(out: Option<OutPacketDescriptor>) -> Option<u16> {
        out.map(|dd| u16::from_be_bytes([dd.0[1], dd.0[2]]))
    }

    #[test]
    fn dd_switch_prefers_higher_spatial_target_before_temporal_rate() {
        use crate::av1::descriptor::Template;
        let mut selector = OneSelector::default();
        let mut key = packet(1, 1, 1);
        key.structure.targets = 3;
        key.structure.templates = [
            (0, 0, [2, 2, 2]),
            (0, 1, [0, 2, 0]),
            (0, 2, [0, 2, 0]),
            (1, 0, [0, 0, 2]),
            (1, 1, [0, 0, 2]),
        ]
        .into_iter()
        .map(|(spatial, temporal, indications)| Template {
            spatial,
            temporal,
            indications: indications.into(),
            ..Default::default()
        })
        .collect();
        key.descriptor.attached = Some(key.structure.clone());
        key.descriptor.dependency = key.structure.templates[0].clone();
        key.active = 7;
        selector.select_temporal(&key, 0, true, false, true);
        let header = selector.descriptor(1, &key, 0).unwrap();
        let structure = crate::av1::descriptor::parse(&header.0, None).unwrap().attached.unwrap();
        let mut delta = packet(2, 1, 1);
        delta.structure = structure;
        delta.active = 7;
        delta.descriptor.dependency.diffs = vec![1];
        delta.descriptor.dependency.indications = vec![2, 2, 2];
        // Both S0T2 and S1T1 are switch points. Go tries S1T1 first.
        assert_eq!(selector.select_temporal(&delta, 2, false, false, true), 1);
        assert_eq!(selector.temporal, 1);
        let out = selector.descriptor(1, &delta, 1).unwrap();
        let decoded = crate::av1::descriptor::parse(&out.0, Some(&delta.structure)).unwrap();
        assert_eq!(decoded.active, Some(0b101));
        delta.frame = 3;
        delta.descriptor.dependency.indications[2] = 3;
        assert_eq!(selector.select_temporal(&delta, 2, false, false, true), 2);
    }

    #[test]
    fn vp8_dd_filters_by_frame_until_the_first_picture_id() {
        let mut selector = OneSelector::default();
        let stripped = str0m::rtp::Vp8Descriptor::parse(&[0x10, 0x55]).unwrap();
        let numbered = str0m::rtp::Vp8Descriptor::parse(&[0x90, 0x80, 7, 0x55]).unwrap();
        selector.start_source(1, 0);
        // Go TestForwarderVP8DDTemporalFilterAfterGap: a gap cannot
        // exempt a stripped VP8 frame above the subscriber's cap.
        for (frame, tid) in [(0, 0), (2, 2), (3, 2), (4, 0), (5, 2)] {
            let mut p = packet(frame, 0, 1);
            p.descriptor.dependency.temporal = tid;
            assert!(!selector.use_vp8_munger(&stripped));
            assert_eq!(selector.select(&p, 0, frame == 0, false, true).is_some(), tid == 0);
        }
        assert!(selector.use_vp8_munger(&numbered));
        selector.start_source(2, 1);
        assert!(selector.use_vp8_munger(&stripped));
        selector.restart_receiver();
        assert!(!selector.use_vp8_munger(&stripped));
    }

    #[test]
    fn restart_delta_rebases_output_before_the_next_structure() {
        let mut receiver = PacketReceiver::default();
        let mut selector = OneSelector::default();
        let start = Instant::now();
        let mut forward = |seq, seconds, raw: &[u8]| {
            let mut ext = str0m::rtp::ExtensionValues::default();
            ext.user_values.set(RawDescriptor(Arc::from(raw)));
            let now = start + std::time::Duration::from_secs(seconds);
            let parsed = receiver.parse(&ext, seq, now, true)?;
            number(selector.descriptor(1, &parsed, 0))
        };
        let key = [0xc0, 3, 232, 0x80, 1, 0xba, 0x20];
        assert_eq!(forward(1, 0, &key), Some(1000));
        assert_eq!(forward(2, 31, &[0xc0, 0, 3]), None);
        let next = [0xc0, 0, 4, 0x80, 1, 0xba, 0x20];
        assert_eq!(forward(3, 32, &next), Some(1002));
    }

    #[test]
    fn one_dd_requires_a_forwarded_structure_and_rebases_on_the_restart_delta() {
        let mut d = OneSelector::default();
        assert_eq!(
            number(d.descriptor(1, &packet(1000, 1000, 0), 0)),
            Some(1000)
        );
        assert_eq!(
            number(d.descriptor(1, &packet(1001, 1000, 0), 0)),
            Some(1001)
        );
        assert!(d.descriptor(1, &packet(1003, 1002, 0), 0).is_none());
        assert!(d.descriptor(1, &packet(3, 2, 1), 0).is_none());
        assert_eq!(number(d.descriptor(1, &packet(4, 4, 1), 0)), Some(1003));
    }

    #[test]
    fn one_dd_keeps_the_subscriber_clock_across_mute_and_receiver_replacement() {
        let mut d = OneSelector::default();
        d.descriptor(1, &packet(1001, 1001, 0), 0).unwrap();
        d.resync();
        assert!(d.descriptor(1, &packet(41001, 1001, 0), 0).is_none());
        assert_eq!(
            number(d.descriptor(1, &packet(41002, 41002, 0), 0)),
            Some(1002)
        );
        d.resync();
        assert_eq!(
            number(d.descriptor(1, &packet(41103, 41103, 0), 0)),
            Some(1103)
        );
        d.restart_receiver();
        assert_eq!(number(d.descriptor(2, &packet(8, 8, 0), 0)), Some(1104));
    }

    #[test]
    fn receiver_replacement_only_inherits_an_active_descriptor_clock() {
        for (padding, expected) in [(true, 1001), (false, 8)] {
            let mut selector = OneSelector::default();
            assert_eq!(number(selector.descriptor(1, &packet(1000, 1000, 0), 0)), Some(1000));
            selector.observe_payload(padding, false);
            selector.restart_receiver();
            assert_eq!(number(selector.descriptor(2, &packet(8, 8, 0), 0)), Some(expected));
        }
    }

    #[test]
    fn one_dd_rebases_large_source_jumps_but_preserves_short_gaps() {
        let mut d = OneSelector::default();
        for (source, frame, expected) in [(1, 1000, 1000), (2, 41000, 1001), (3, 41100, 1101)] {
            assert_eq!(
                number(d.descriptor(source, &packet(frame, frame, 0), 0)),
                Some(expected)
            );
        }
    }
}
