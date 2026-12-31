//! AV1 SVC dependency-aware frame bridge. The DD parser and output remapping
//! retain reference closure; codec OBUs retain their actual spatial dependencies.
mod decisions;
mod descriptor;
mod integrity;
mod one;
pub(crate) use one::OneSelector;
mod packet_descriptor;
mod packet_receiver;
mod packet_selector;
mod sequence;
use decisions::{Decision, Decisions};
use descriptor::{Descriptor, Structure};
pub(crate) use packet_receiver::{Parsed as PacketParsed, Receiver as PacketReceiver};
pub(crate) use packet_selector::Selector as PacketSelector;
pub(crate) use sequence::{Sequences as PacketSequences, Slot as PacketSlot};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use str0m::rtp::{ExtensionSerializer, ExtensionValues, FramePacketization, FrameUserExtensions};

// Validate before activity accounting, including for packets that never assemble.
// The packet receiver still owns integrity, feedback and decode target selection.
#[derive(Debug, Default)]
pub(crate) struct Admission {
    disabled: bool,
    pending: Option<PendingStructure>,
    pending_clock: Option<PendingClock>,
    filtered: VecDeque<FilteredFragment>,
    pending_mask: Option<(u64, u32)>,
    mask_sequences: packet_receiver::FrameClock,
    last_mask: Option<(u64, u32)>,
    pending_maximum: Option<(usize, usize)>,
    rate_restart: bool,
    request_keyframe: bool,
    structure: Option<Structure>,
    frames: packet_receiver::FrameClock,
    changed_at: u64,
    attached_at: u64,
}

// Go installs a new structure before checking the selected layer. Carry that
// state to the receiver without delivering the rejected media or billing it.
#[derive(Clone, Debug)]
struct PendingStructure {
    raw: RawDescriptor,
    frame: u64,
    changed_at: u64,
}

// Go advances the DD clock after parsing, before checking frame order and
// layer limits. A run of discarded descriptors needs just one clock snapshot.
#[derive(Clone, Copy, Debug)]
struct PendingClock {
    frames: packet_receiver::FrameClock,
    restarts: u64,
}

// A discarded layer can still change the active decode targets. Keep only
// the newest such update and deliver it with the next admitted descriptor.
#[derive(Clone, Copy, Debug)]
struct PendingMask {
    offset: i128,
    active: u32,
    maximum: Option<(usize, usize)>,
}

// BufferBase records packet presence after DD parsing, before codec and
// layer validation. Carry only frame boundaries and positions, never media.
#[derive(Debug)]
struct FilteredFragment {
    sequence: u64,
    frame: u64,
    flags: u8,
}

#[derive(Debug)]
struct FilteredHistory {
    anchor: u64,
    fragments: VecDeque<FilteredFragment>,
}

impl Admission {
    fn record_discard(&mut self, restarted: bool) {
        let restarts = self.pending_clock.map_or(0, |prior| prior.restarts);
        self.pending_clock = Some(PendingClock {
            frames: self.frames,
            restarts: restarts.wrapping_add(u64::from(restarted)),
        });
    }

    fn descriptor(
        &mut self,
        codec: str0m::format::Codec,
        raw: &[u8],
        payload: &[u8],
        sequence: u16,
        clock: Option<std::time::Instant>,
    ) -> Option<u64> {
        // The common three-byte delta needs only a template lookup, no cloning.
        let mut invalid_attachment = false;
        let (number, attached, spatial, temporal, active) = if let &[id, hi, lo] = raw {
            let previous = self.structure.as_ref()?;
            let index = usize::from(id.wrapping_sub(previous.id) & 63);
            let layer = previous.templates.get(index)?;
            (u16::from_be_bytes([hi, lo]), None, layer.spatial, layer.temporal, None)
        } else {
            let dd = descriptor::parse(raw, self.structure.as_ref())?;
            invalid_attachment = dd.attached.is_some() && !dd.first;
            (dd.frame, dd.attached, dd.dependency.spatial, dd.dependency.temporal, dd.active)
        };
        let (frame, restarted) = self.frames.advance(number, clock);
        if restarted {
            // Reset templates but keep the extended frame cycle so a delayed
            // pre-restart structure cannot replace the new keyframe's template.
            self.structure = None;
            self.changed_at = 0;
            self.attached_at = 0;
            self.pending_mask = None;
            self.filtered.clear();
            // Go resets the parser's mask, but not the FPS calculator.
            // Keep limits already applied by filtered packets across silence.
            self.last_mask = None;
            self.rate_restart = true;
        }
        let (extended, _) = self.mask_sequences.advance(sequence, None);
        if frame < self.changed_at {
            self.record_discard(restarted);
            return None;
        }
        let invalid_attachment =
            invalid_attachment || (attached.is_some() && frame < self.attached_at);
        let valid_media = codec != str0m::format::Codec::Vp8
            || str0m::rtp::Vp8Descriptor::parse(payload).is_ok();
        let supported = valid_media
            && i32::from(temporal) <= crate::layers::MAX_TEMPORAL
            && (codec == str0m::format::Codec::Vp8
                || i32::from(spatial) <= crate::layers::MAX_SPATIAL);
        if invalid_attachment || !supported {
            if self.filtered.len() == integrity::PACKET_COUNT {
                self.filtered.pop_front();
            }
            self.filtered.push_back(FilteredFragment {
                sequence: extended,
                frame,
                flags: raw[0],
            });
        }
        if invalid_attachment {
            self.record_discard(restarted);
            return None;
        }
        // Go starts the seeder before layer validation. Without a new
        // structure even subsequent valid deltas cannot reach forwarding.
        if restarted && attached.is_none() {
            self.request_keyframe = true;
        }
        if let Some(next) = attached {
            if self.structure.as_ref().is_none_or(|old| old.id != next.id) {
                self.changed_at = frame;
            }
            self.attached_at = frame;
            self.structure = Some(next);
            // Replay the filtered structure even if the next admitted key
            // repeats it. Its first appearance sets the late-frame cutoff,
            // while the newer key only advances the keyframe number.
            if !supported {
                self.pending = Some(PendingStructure {
                    raw: RawDescriptor(raw.into()),
                    frame,
                    changed_at: self.changed_at,
                });
            }
        }
        if let Some(active) = active
            && self.last_mask.is_none_or(|(last, _)| extended > last)
        {
            let previous = self.last_mask.replace((extended, active));
            if !supported {
                self.pending_mask = Some((extended, active));
                if previous.map_or(0, |(_, mask)| mask) != active {
                    merge_rate_limit(&mut self.pending_maximum, self.structure.as_ref(), active);
                }
            }
        }
        if !supported {
            self.record_discard(restarted);
        }
        supported.then_some(extended)
    }
}

impl str0m::rtp::VideoAdmission for Admission {
    fn take_keyframe_request(&mut self) -> bool {
        std::mem::take(&mut self.request_keyframe)
    }

    fn admit(
        &mut self,
        codec: str0m::format::Codec,
        header: &mut str0m::rtp::RtpHeader,
        payload: &[u8],
        clock: Option<std::time::Instant>,
    ) -> bool {
        use str0m::format::Codec;
        // Retain Go's original RTP parameter-set decision across frame assembly.
        // A decoder's IDR/IRAP flag cannot identify an SPS in an earlier packet.
        if matches!(codec, Codec::H264 | Codec::H265) {
            let key = if codec == Codec::H264 {
                crate::dd_fallback::h264_seed(payload)
            } else {
                crate::dd_fallback::h265_seed(payload)
            };
            if key {
                header.ext_vals.user_values.set(str0m::FecKeyFrame);
            }
            return true;
        }
        if !self.disabled {
            if let Some(raw) = header.ext_vals.user_values.get::<RawDescriptor>() {
                let Some(extended) =
                    self.descriptor(codec, &raw.0, payload, header.sequence_number, clock)
                else {
                    return false;
                };
                if std::mem::take(&mut self.rate_restart) {
                    header.ext_vals.user_values.set(RateRestart {
                        delta: self.structure.is_none(),
                        maximum: self.pending_maximum.take(),
                    });
                }
                if !self.filtered.is_empty() {
                    header.ext_vals.user_values.set(FilteredHistory {
                        anchor: extended,
                        fragments: std::mem::take(&mut self.filtered),
                    });
                }
                if let Some(snapshot) = self.pending_clock.take() {
                    header.ext_vals.user_values.set(snapshot);
                }
                if let Some(pending) = self.pending.take() {
                    header.ext_vals.user_values.set(pending);
                }
                if let Some((sequence, active)) = self.pending_mask.take() {
                    // Compute the distance before the forwarding path removes
                    // padding. Filtered packets can span multiple RTP cycles.
                    header.ext_vals.user_values.set(PendingMask {
                        offset: i128::from(sequence) - i128::from(extended),
                        active,
                        maximum: self.pending_maximum.take(),
                    });
                }
                return true;
            }
            self.disabled = codec != Codec::Av1;
        }
        codec != Codec::Vp9 || crate::dd_fallback::vp9(payload).is_some()
    }
}

pub(crate) const URI: &str =
    "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension";
#[derive(Clone, Debug)]
pub(crate) struct RawDescriptor(pub Arc<[u8]>);
#[derive(Clone, Debug)]
pub(crate) struct OutPacketDescriptor(pub Arc<[u8]>);
#[derive(Clone, Debug)]
pub(crate) struct OutDescriptor {
    first: Arc<[u8]>,
    following: Arc<[u8]>,
}
#[derive(Debug)]
pub(crate) struct Serializer;
impl Serializer {
    fn outgoing(values: &ExtensionValues) -> Option<(&[u8], Option<u8>)> {
        if let Some(raw) = values.user_values.get::<OutPacketDescriptor>() {
            return Some((&raw.0, None));
        }
        let value = values.user_values.get::<OutDescriptor>()?;
        let position = values.user_values.get::<FramePacketization>()?;
        let bytes = if position.first { &value.first } else { &value.following };
        let flags = (u8::from(position.first) << 7) | (u8::from(position.last) << 6);
        Some((bytes, Some(flags)))
    }
}
impl ExtensionSerializer for Serializer {
    fn write_to(&self, out: &mut [u8], values: &ExtensionValues) -> usize {
        let Some((bytes, flags)) = Self::outgoing(values) else {
            return 0;
        };
        if bytes.is_empty() || out.len() < bytes.len() {
            return 0;
        }
        out[..bytes.len()].copy_from_slice(bytes);
        if let Some(flags) = flags {
            out[0] = (out[0] & 63) | flags;
        }
        bytes.len()
    }
    fn parse_value(&self, input: &[u8], values: &mut ExtensionValues) -> bool {
        // Retain presence even when malformed: a present invalid DD must not
        // be confused with a missing extension and disable VP9's DD consumer.
        values.user_values.set(RawDescriptor(Arc::from(input)));
        (3..=255).contains(&input.len())
    }
    fn is_video(&self) -> bool {
        true
    }
    fn is_audio(&self) -> bool {
        false
    }
    fn requires_two_byte_form(&self, values: &ExtensionValues) -> bool {
        // Pion selects the extension profile per packet. Negotiating DD
        // alone must not enlarge AST-only padding or short continuations.
        Self::outgoing(values).is_some_and(|(bytes, _)| bytes.len() > 16)
    }
}

struct Obu {
    range: Range<usize>,
    spatial: u8,
    temporal: u8,
    global: bool,
    coded: bool,
}
fn obus(data: &[u8]) -> Option<Vec<Obu>> {
    let mut cursor = 0;
    let mut result = Vec::new();
    while cursor < data.len() {
        if result.len() >= 4096 {
            return None;
        }
        let start = cursor;
        let header = *data.get(cursor)?;
        cursor += 1;
        if header & 0x81 != 0 || header & 2 == 0 {
            return None;
        }
        let kind = (header >> 3) & 15;
        let (spatial, temporal) = if header & 4 != 0 {
            let ext = *data.get(cursor)?;
            cursor += 1;
            if ext & 7 != 0 {
                return None;
            }
            ((ext >> 3) & 3, ext >> 5)
        } else {
            (0, 0)
        };
        let mut size = 0u64;
        let mut terminated = false;
        for byte in 0..8 {
            let value = *data.get(cursor)?;
            cursor += 1;
            size |= u64::from(value & 127) << (byte * 7);
            if value & 128 == 0 {
                terminated = true;
                break;
            }
        }
        if !terminated {
            return None;
        }
        cursor = cursor.checked_add(usize::try_from(size).ok()?)?;
        if cursor > data.len() {
            return None;
        }
        let coded = matches!(kind, 3 | 4 | 6 | 7);
        if spatial > 2 || temporal > 3 {
            return None;
        }
        result.push(Obu {
            range: start..cursor,
            spatial,
            temporal,
            global: !coded && header & 4 == 0,
            coded,
        });
    }
    (!result.is_empty()).then_some(result)
}

pub(crate) struct Picture {
    frames: Vec<Descriptor>,
    packet_layers: Vec<Option<(u8, u8)>>,
    packet_frames: Vec<Option<u16>>,
    structure: Structure,
    active_targets: u32,
    frame_target_masks: Vec<u32>,
    units: Vec<Obu>,
    pub highest: i32,
    pub temporal: u8,
    pub keyframe: bool,
    resolutions: Vec<(u32, u32)>,
}
impl Picture {
    pub(crate) fn packet_layers(&self) -> &[Option<(u8, u8)>] {
        &self.packet_layers
    }
    #[cfg(test)]
    fn selected_target(&self, mask: u32, spatial: i32, temporal: u8) -> Option<usize> {
        self.selected_intact_target(mask, spatial, temporal, |_| true)
    }
    fn selected_intact_target(
        &self,
        mask: u32,
        spatial: i32,
        temporal: u8,
        mut intact: impl FnMut(usize) -> bool,
    ) -> Option<usize> {
        // Pinned ProcessFrameDependencyStructure computes each target's highest
        // actual non-NotPresent SID/TID, then selects active targets high to low.
        (0..self.structure.targets)
            .filter_map(|target| {
                if mask & (1u32 << target) == 0 || !intact(target) {
                    return None;
                }
                let mut layer = (0u8, 0u8);
                for template in &self.structure.templates {
                    if *template.indications.get(target)? != 0 {
                        layer.0 = layer.0.max(template.spatial);
                        layer.1 = layer.1.max(template.temporal);
                    }
                }
                (i32::from(layer.0) <= spatial && layer.1 <= temporal).then_some((target, layer))
            })
            .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
            .map(|(target, _)| target)
    }
    #[cfg(test)]
    pub(crate) fn has_target_frames(&self, spatial: i32, temporal: u8) -> bool {
        self.frames.iter().enumerate().any(|(index, frame)| {
            self.selected_target(
                self.frame_target_masks
                    .get(index)
                    .copied()
                    .unwrap_or(self.active_targets),
                spatial,
                temporal,
            )
            .is_some_and(|target| {
                frame
                    .dependency
                    .indications
                    .get(target)
                    .is_some_and(|dti| *dti != 0)
            })
        })
    }
    pub(crate) fn packet_frames(&self) -> &[Option<u16>] {
        &self.packet_frames
    }
    /// Only an actual attached DD structure carries a new source size observation.
    pub(crate) fn attached_resolutions(&self) -> Option<&[(u32, u32)]> {
        self.frames
            .iter()
            .find_map(|f| f.attached.as_ref().map(|s| s.resolutions.as_slice()))
            .filter(|s| !s.is_empty())
    }

    pub fn cumulative_bytes(&self, spatial: usize) -> usize {
        self.units
            .iter()
            .filter(|obu| obu.global || obu.spatial as usize <= spatial)
            .map(|obu| obu.range.len())
            .sum()
    }
    #[cfg(test)]
    fn payload(&self, data: &[u8], spatial: i32) -> Option<Arc<[u8]>> {
        if spatial < 0 || spatial > self.highest {
            return None;
        }
        let mut output = Vec::with_capacity(self.cumulative_bytes(spatial as usize));
        for unit in &self.units {
            if unit.global || unit.spatial as i32 <= spatial {
                output.extend_from_slice(data.get(unit.range.clone())?);
            }
        }
        Some(output.into())
    }
}

#[derive(Default)]
pub(crate) struct Receiver {
    structure: Option<Structure>,
    active_targets: Option<u32>,
}
impl Receiver {
    /// Parse transactionally: malformed packets cannot replace the cached
    /// template structure. A descriptor is required for every coded component.
    pub fn picture(
        &mut self,
        data: &[u8],
        values: &ExtensionValues,
        keyframe: bool,
    ) -> Option<Picture> {
        let packet_values = values.user_values.get::<FrameUserExtensions>()?;
        let mut structure = self.structure.clone();
        let mut active_targets = self.active_targets;
        let mut frames: Vec<Descriptor> = Vec::new();
        let mut packet_layers = Vec::with_capacity(packet_values.0.len());
        let mut packet_frames = Vec::with_capacity(packet_values.0.len());
        let mut frame_target_masks = Vec::new();
        for packet in &packet_values.0 {
            let Some(raw) = packet.get::<RawDescriptor>() else {
                packet_layers.push(None);
                packet_frames.push(None);
                continue;
            };
            let dd = descriptor::parse(&raw.0, structure.as_ref())?;
            packet_layers.push(Some((dd.dependency.spatial, dd.dependency.temporal)));
            packet_frames.push(Some(dd.frame));
            if let Some(attached) = &dd.attached {
                structure = Some(attached.clone());
                active_targets = Some(if attached.targets == 32 {
                    u32::MAX
                } else {
                    (1u32 << attached.targets) - 1
                });
            }
            if let Some(mask) = dd.active {
                active_targets = Some(mask);
            }
            if let Some(last) = frames
                .last_mut()
                .filter(|previous| previous.frame == dd.frame)
            {
                if dd.first || last.last || dd.dependency != last.dependency {
                    return None;
                }
                last.last = dd.last;
            } else {
                if !dd.first
                    || frames.last().is_some_and(|previous| !previous.last)
                    || frames.len() >= 3
                {
                    return None;
                }
                frame_target_masks.push(active_targets.unwrap_or(u32::MAX));
                frames.push(dd);
            }
        }
        if frames.is_empty() || !frames.last()?.last {
            return None;
        }
        let temporal = frames[0].dependency.temporal;
        if temporal > 3 {
            return None;
        }
        // DD frame IDs and actual SID order define components; independent S
        // modes do not require lower SID components in this RTP picture.
        let mut previous = None;
        for frame in &frames {
            let sid = frame.dependency.spatial;
            if sid > 2
                || previous.is_some_and(|p| sid <= p)
                || frame.dependency.temporal != temporal
            {
                return None;
            }
            previous = Some(sid);
        }
        let units = obus(data)?;
        let highest = i32::from(frames.last()?.dependency.spatial);
        for frame in &frames {
            if !units.iter().any(|unit| {
                unit.coded && unit.spatial == frame.dependency.spatial && unit.temporal == temporal
            }) {
                return None;
            }
        }
        if units.iter().any(|unit| {
            unit.coded
                && (unit.temporal != temporal
                    || !frames
                        .iter()
                        .any(|frame| frame.dependency.spatial == unit.spatial))
        }) {
            return None;
        }
        let independent = keyframe && frames[0].dependency.diffs.is_empty();
        let resolutions = structure.as_ref()?.resolutions.clone();
        let structure = structure?;
        let active_targets = active_targets.unwrap_or(u32::MAX);
        self.structure = Some(structure.clone());
        self.active_targets = Some(active_targets);
        Some(Picture {
            frames,
            packet_layers,
            packet_frames,
            structure,
            active_targets,
            frame_target_masks,
            units,
            highest,
            temporal,
            keyframe: independent,
            resolutions,
        })
    }
}

#[derive(Default)]
pub(crate) struct Forwarder {
    next: u16,
    history: HashMap<u16, u16>,
    order: VecDeque<(u16, u16)>,
    source_structure: Option<Structure>,
    source_chains: Vec<SourceChain>,
    source_decisions: Decisions,
    selected_inputs: HashSet<u16>,
    selected_layers: HashMap<u16, (u8, u8)>,
}
#[derive(Default)]
struct SourceChain {
    active: bool,
    broken: bool,
    expected: HashSet<u64>,
}

pub(crate) struct Prepared {
    pub payload: Arc<[u8]>,
    pub descriptor: OutDescriptor,
    pub(crate) input_frames: Vec<u16>,
    number: u16,
    keyframe: bool,
}
impl Forwarder {
    fn record_source_decision(&mut self, frame: u64, forwarded: bool) {
        self.source_decisions.add(
            frame,
            if forwarded {
                Decision::Forwarded
            } else {
                Decision::Dropped
            },
        );
        for chain in &mut self.source_chains {
            chain
                .expected
                .retain(|frame| match self.source_decisions.get(*frame) {
                    Decision::Unknown => true,
                    Decision::Forwarded => false,
                    Decision::Missing | Decision::Dropped => {
                        chain.broken = true;
                        false
                    }
                });
        }
    }
    /// Observe actual DD chain transitions, including NotPresent frames that
    /// never enter an outgoing payload. Unknown chain predecessors can arrive
    /// later; an explicit dropped decision invalidates all waiting chains.
    pub(crate) fn observe_picture(
        &mut self,
        picture: &Picture,
        spatial: i32,
        temporal: u8,
    ) -> bool {
        self.observe_integrity(picture, spatial, temporal, false, None)
    }
    fn observe_integrity(
        &mut self,
        picture: &Picture,
        spatial: i32,
        temporal: u8,
        metadata_only: bool,
        packet_frame: Option<u64>,
    ) -> bool {
        self.selected_inputs.clear();
        self.selected_layers.clear();
        for (index, frame) in picture.frames.iter().enumerate() {
            // The packet parser tracks wrap even when this subscriber was
            // paused. Only the whole-picture path needs local unwrapping.
            let source_frame =
                packet_frame.unwrap_or_else(|| self.source_decisions.extended(frame.frame));
            if self.source_structure.is_none() || frame.attached.is_some() {
                self.source_structure = Some(
                    frame
                        .attached
                        .as_ref()
                        .unwrap_or(&picture.structure)
                        .clone(),
                );
                self.source_chains = (0..picture.structure.chains)
                    .map(|_| SourceChain {
                        broken: true,
                        ..Default::default()
                    })
                    .collect();
            }
            let structure = self.source_structure.as_ref().unwrap();
            let mask = picture
                .frame_target_masks
                .get(index)
                .copied()
                .unwrap_or(picture.active_targets);
            let mut active = vec![false; self.source_chains.len()];
            if structure.chains > 0 {
                for target in 0..structure.targets {
                    if mask & (1u32 << target) != 0
                        && let Some(chain) = structure
                            .protected_by_chain
                            .get(target)
                            .and_then(|c| active.get_mut(*c))
                    {
                        *chain = true;
                    }
                }
            }
            for (chain_index, chain) in self.source_chains.iter_mut().enumerate() {
                if active[chain_index] && !chain.active {
                    chain.broken = true;
                }
                chain.active = active[chain_index];
            }
            // A late packet may carry the structure or target mask for the
            // next frame. Keep those updates without advancing dropped chains.
            if metadata_only {
                continue;
            }
            for (chain_index, chain) in self.source_chains.iter_mut().enumerate() {
                if !chain.active {
                    continue;
                }
                let Some(diff) = frame.dependency.chains.get(chain_index) else {
                    chain.broken = true;
                    continue;
                };
                if *diff == 0 {
                    chain.broken = false;
                    chain.expected.clear();
                } else if !chain.broken {
                    let previous = source_frame.wrapping_sub(u64::from(*diff));
                    match self.source_decisions.get(previous) {
                        Decision::Forwarded => {}
                        Decision::Unknown if self.source_decisions.expect(previous) => {
                            chain.expected.insert(previous);
                        }
                        _ => chain.broken = true,
                    }
                }
            }
            let target = picture.selected_intact_target(mask, spatial, temporal, |target| {
                // DecodeTarget.OnFrame checks the indication before chain
                // validity. Keep a missing entry in priority order so the
                // selection below rejects it instead of falling back.
                target >= frame.dependency.indications.len()
                    || structure.chains == 0
                    || structure
                        .protected_by_chain
                        .get(target)
                        .and_then(|index| self.source_chains.get(*index))
                        .is_some_and(|chain| !chain.broken)
            });
            let selected = target.is_some_and(|target| {
                frame
                    .dependency
                    .indications
                    .get(target)
                    .is_some_and(|dti| *dti != 0)
            }) && !frame.dependency.diffs.iter().any(|diff| {
                *diff != 0
                    && self
                        .source_decisions
                        .get(source_frame.wrapping_sub(u64::from(*diff)))
                        == Decision::Dropped
            });
            if selected {
                self.selected_inputs.insert(frame.frame);
                if let Some(target) = target {
                    let mut layer = (0, 0);
                    for t in &picture.structure.templates {
                        if t.indications.get(target).is_some_and(|dti| *dti != 0) {
                            layer.0 = layer.0.max(t.spatial);
                            layer.1 = layer.1.max(t.temporal);
                        }
                    }
                    self.selected_layers.insert(frame.frame, layer);
                }
                // The packet path must first serialize its rewritten descriptor.
                if packet_frame.is_none() {
                    self.record_source_decision(source_frame, true);
                }
            } else {
                self.record_source_decision(source_frame, false);
            }
        }
        !self.selected_inputs.is_empty()
    }
    /// No dependency on a dropped or unknown input frame may be advertised as
    /// decodable. Dependencies among the actually retained DD frame IDs are internal.
    #[cfg(test)]
    pub fn prepare(&mut self, picture: &Picture, data: &[u8], spatial: i32) -> Option<Prepared> {
        if !self.observe_picture(picture, spatial, u8::MAX) {
            return None;
        }
        self.prepare_target(picture, data, spatial, u8::MAX)
    }
    pub fn prepare_target(
        &mut self,
        picture: &Picture,
        data: &[u8],
        _spatial: i32,
        _temporal: u8,
    ) -> Option<Prepared> {
        let frames: Vec<_> = picture
            .frames
            .iter()
            .filter(|frame| self.selected_inputs.contains(&frame.frame))
            .collect();
        if frames.is_empty() {
            return None;
        }
        let input_frames: Vec<_> = frames.iter().map(|frame| frame.frame).collect();
        let retained_spatial: Vec<_> = frames
            .iter()
            .map(|frame| frame.dependency.spatial)
            .collect();
        let highest = *retained_spatial.iter().max()?;
        let mut diffs = Vec::new();
        for frame in &frames {
            for diff in &frame.dependency.diffs {
                let input = frame.frame.wrapping_sub(*diff);
                if input_frames.contains(&input) {
                    continue;
                }
                if picture.keyframe {
                    return None;
                }
                let mapped = *self.history.get(&input)?;
                let distance = self.next.wrapping_sub(mapped);
                if distance == 0 || distance > 4096 {
                    return None;
                }
                if !diffs.contains(&distance) {
                    diffs.push(distance);
                }
            }
        }
        let resolution = picture
            .resolutions
            .get(highest as usize)
            .copied()
            .unwrap_or((0, 0));
        let first = descriptor::encode(self.next, picture.keyframe, &diffs, resolution)?;
        let following = if picture.keyframe {
            vec![0, (self.next >> 8) as u8, self.next as u8]
        } else {
            first.clone()
        };
        Some(Prepared {
            payload: {
                let mut retained = Vec::new();
                for unit in &picture.units {
                    if unit.global || retained_spatial.contains(&unit.spatial) {
                        retained.extend_from_slice(data.get(unit.range.clone())?);
                    }
                }
                if retained.is_empty() {
                    return None;
                }
                retained.into()
            },
            descriptor: OutDescriptor {
                first: first.into(),
                following: following.into(),
            },
            input_frames,
            number: self.next,
            keyframe: picture.keyframe,
        })
    }
    pub fn commit(&mut self, prepared: &Prepared) {
        if prepared.keyframe {
            self.history.clear();
            self.order.clear();
        }
        for input in &prepared.input_frames {
            self.history.insert(*input, prepared.number);
            self.order.push_back((*input, prepared.number));
        }
        while self.order.len() > 512 {
            if let Some((input, number)) = self.order.pop_front()
                && self.history.get(&input) == Some(&number)
            {
                self.history.remove(&input);
            }
        }
        self.next = prepared.number.wrapping_add(1);
    }
}

#[cfg(test)]
pub(crate) fn assert_wire_descriptor(first: &[u8], actual: &[u8], original: &[u8]) {
    if actual == original {
        return;
    }
    // Older Go writers missed cheaper same-layer templates. Only accept a
    // shorter encoding if it reconstructs exactly the same dependencies.
    assert!(actual.len() < original.len(), "{actual:x?} vs {original:x?}");
    let structure = descriptor::parse(first, None).unwrap().attached.unwrap();
    let decode = |bytes: &[u8]| {
        let d = descriptor::parse(bytes, Some(&structure)).unwrap();
        (d.first, d.last, d.frame, d.dependency, d.attached, d.active)
    };
    assert_eq!(decode(actual), decode(original));
}

/// Test-owned original-wire three independent S decode targets. This is not
/// used by production packetization; production always parses actual peer DD.
#[cfg(test)]
pub(crate) fn independent_test_descriptor(spatial: u8, frame: u16, attached: bool) -> Vec<u8> {
    let mut w = descriptor::Writer::default();
    w.bits(3, 2);
    w.bits(u32::from(spatial), 6);
    w.bits(u32::from(frame), 16);
    if attached {
        w.bits(1, 1);
        w.bits(0, 4);
        w.bits(0, 6);
        w.bits(2, 5);
        w.bits(2, 2);
        w.bits(2, 2);
        w.bits(3, 2);
        for source in 0..3 {
            for target in 0..3 {
                w.bits(if source == target { 2 } else { 0 }, 2);
            }
        }
        for _ in 0..3 {
            w.bits(0, 1);
        }
        w.bits(0, 2);
        w.bits(0, 1);
    }
    w.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use descriptor::{Template, Writer};
    fn obu(spatial: u8, temporal: u8) -> Vec<u8> {
        vec![0x36, (temporal << 5) | (spatial << 3), 1, 0]
    }
    fn picture(first: u16, keyframe: bool, reference: Option<u16>) -> (Picture, Vec<u8>) {
        let mut data = Vec::new();
        let mut frames = Vec::new();
        for spatial in 0..3 {
            data.extend(obu(spatial, 0));
            let frame = first.wrapping_add(spatial as u16);
            let diffs = if spatial > 0 {
                vec![1]
            } else {
                reference
                    .map(|r| vec![frame.wrapping_sub(r)])
                    .unwrap_or_default()
            };
            frames.push(Descriptor {
                first: true,
                last: true,
                frame,
                dependency: Template {
                    spatial,
                    temporal: 0,
                    diffs,
                    indications: (0..3)
                        .map(|target| if target >= spatial { 2 } else { 0 })
                        .collect(),
                    ..Default::default()
                },
                attached: None,
                active: None,
            });
        }
        let units = obus(&data).unwrap();
        (
            Picture {
                packet_layers: Vec::new(),
                packet_frames: Vec::new(),
                structure: Structure {
                    id: 0,
                    targets: 3,
                    chains: 0,
                    protected_by_chain: vec![],
                    templates: frames.iter().map(|f| f.dependency.clone()).collect(),
                    resolutions: vec![(240, 136), (480, 272), (960, 544)],
                },
                active_targets: 7,
                frame_target_masks: Vec::new(),
                frames,
                units,
                highest: 2,
                temporal: 0,
                keyframe,
                resolutions: vec![(240, 136), (480, 272), (960, 544)],
            },
            data,
        )
    }
    #[test]
    fn dependency_closure_drops_lost_references_and_recovers_only_with_independent_picture() {
        let mut forwarder = Forwarder::default();
        let (key, data) = picture(65535, true, None);
        let prepared = forwarder.prepare(&key, &data, 0).unwrap();
        assert_eq!(prepared.payload.as_ref(), obu(0, 0));
        forwarder.commit(&prepared);
        let (inter, data) = picture(2, false, Some(65535));
        let prepared = forwarder.prepare(&inter, &data, 0).unwrap();
        forwarder.commit(&prepared);
        let (lost_dependent, data) = picture(8, false, Some(5));
        assert!(
            forwarder.prepare(&lost_dependent, &data, 2).is_none(),
            "input 5 was not forwarded"
        );
        let (recovery, data) = picture(11, true, None);
        let prepared = forwarder.prepare(&recovery, &data, 2).unwrap();
        assert_eq!(
            prepared.payload.len(),
            12,
            "all lower spatial OBUs retained"
        );
        forwarder.commit(&prepared);
        assert!(
            !forwarder.history.contains_key(&65535),
            "keyframe resets reference history"
        );
    }
    #[test]
    fn descriptor_profile_tracks_the_bytes_on_each_packet() {
        let mut values = ExtensionValues::default();
        assert!(!Serializer.requires_two_byte_form(&values));
        values.user_values.set(OutDescriptor {
            first: vec![0; 17].into(),
            following: vec![0; 3].into(),
        });
        for first in [true, false] {
            values.user_values.set(FramePacketization { first, last: !first });
            assert_eq!(Serializer.requires_two_byte_form(&values), first);
        }
        for len in [16, 17, 255] {
            values.user_values.set(OutPacketDescriptor(vec![0; len].into()));
            assert_eq!(Serializer.requires_two_byte_form(&values), len > 16);
        }
    }

    #[test]
    fn output_descriptor_flags_follow_actual_packetization_and_structure_only_first_packet() {
        let (picture, data) = picture(10, true, None);
        let prepared = Forwarder::default().prepare(&picture, &data, 2).unwrap();
        let mut values = ExtensionValues::default();
        values.user_values.set(prepared.descriptor);
        values.user_values.set(FramePacketization {
            first: true,
            last: false,
        });
        let mut bytes = [0u8; 255];
        let size = Serializer.write_to(&mut bytes, &values);
        let first = descriptor::parse(&bytes[..size], None).unwrap();
        assert!(first.first && !first.last);
        values.user_values.set(FramePacketization {
            first: false,
            last: true,
        });
        let size = Serializer.write_to(&mut bytes, &values);
        assert_eq!(size, 3);
        let last = descriptor::parse(&bytes[..size], first.attached.as_ref()).unwrap();
        assert!(!last.first && last.last);
        assert_eq!(first.frame, last.frame);
        assert_eq!(first.dependency, last.dependency);
    }
    #[test]
    fn receiver_reads_all_spatial_descriptors_and_rejects_missing_frame_boundaries() {
        // Build a three-spatial-template structure: dependency diff=1 refers to
        // the lower component in this same picture, not to a previous picture.
        let mut w = Writer::default();
        w.bits(3, 2);
        w.bits(0, 6);
        w.bits(10, 16);
        w.bits(1, 1);
        w.bits(0, 4);
        w.bits(0, 6);
        w.bits(0, 5);
        w.bits(2, 2);
        w.bits(2, 2);
        w.bits(3, 2);
        for _ in 0..3 {
            w.bits(2, 2);
        }
        w.bits(0, 1);
        for _ in 0..2 {
            w.bits(1, 1);
            w.bits(0, 4);
            w.bits(0, 1);
        }
        w.bits(0, 1);
        w.bits(0, 1); // no chains / resolutions
        let mut packet_values = Vec::new();
        for raw in [w.finish(), vec![0xc1, 0, 11], vec![0xc2, 0, 12]] {
            let mut values = str0m::rtp::UserExtensionValues::default();
            values.set(RawDescriptor(raw.into()));
            packet_values.push(values);
        }
        let mut values = ExtensionValues::default();
        values
            .user_values
            .set(FrameUserExtensions(packet_values.clone()));
        let data: Vec<_> = (0..3).flat_map(|s| obu(s, 0)).collect();
        let mut receiver = Receiver::default();
        let picture = receiver.picture(&data, &values, true).unwrap();
        assert_eq!(
            picture.packet_layers(),
            &[Some((0, 0)), Some((1, 0)), Some((2, 0))]
        );
        // A non-DD original packet keeps its index and is not assigned the
        // preceding/last descriptor's layer for forwarding statistics.
        let mut with_missing = packet_values.clone();
        let mut no_dd = str0m::rtp::UserExtensionValues::default();
        no_dd.set(123u64);
        with_missing.insert(1, no_dd);
        let mut missing_values = ExtensionValues::default();
        missing_values
            .user_values
            .set(FrameUserExtensions(with_missing));
        let with_missing = Receiver::default()
            .picture(&data, &missing_values, true)
            .unwrap();
        assert_eq!(
            with_missing.packet_layers(),
            &[Some((0, 0)), None, Some((1, 0)), Some((2, 0))]
        );
        assert_eq!(picture.highest, 2);
        assert!(picture.keyframe);
        assert_eq!(picture.payload(&data, 1).unwrap().len(), 8);
        packet_values[1].set(RawDescriptor(Arc::from([0x41, 0, 11]))); // missing first
        values.user_values.set(FrameUserExtensions(packet_values));
        assert!(receiver.picture(&data, &values, true).is_none());
    }
    #[test]
    fn independent_high_only_decode_target_has_no_same_picture_lower_requirement() {
        // Three independent S modes: each template is present only in its own
        // target. The first packet may legitimately carry template 2 + structure.
        let mut w = Writer::default();
        w.bits(3, 2);
        w.bits(2, 6);
        w.bits(10, 16);
        w.bits(1, 1);
        w.bits(0, 4); // attached, default remaining flags
        w.bits(0, 6);
        w.bits(2, 5); // structure 0, three targets
        w.bits(2, 2);
        w.bits(2, 2);
        w.bits(3, 2); // S0,S1,S2
        for spatial in 0..3 {
            for target in 0..3 {
                w.bits(if target == spatial { 2 } else { 0 }, 2);
            }
        }
        for _ in 0..3 {
            w.bits(0, 1);
        } // no frame diffs
        w.bits(0, 2); // ns(4): no chains
        w.bits(0, 1); // no resolutions
        let mut entry = str0m::rtp::UserExtensionValues::default();
        entry.set(RawDescriptor(w.finish().into()));
        let mut values = ExtensionValues::default();
        values.user_values.set(FrameUserExtensions(vec![entry]));
        let data = obu(2, 0);
        let picture = Receiver::default()
            .picture(&data, &values, true)
            .expect("original target2 accepts a valid independent high-only frame");
        let prepared = Forwarder::default()
            .prepare(&picture, &data, 2)
            .expect("valid original high-only dependency closure is empty");
        assert_eq!(prepared.payload.as_ref(), data);
        assert_eq!(prepared.input_frames, vec![10]);
    }
    #[test]
    fn independent_dti_retains_real_frame_ids_not_a_spatial_prefix() {
        let (mut picture, data) = picture(10, true, None);
        for (index, frame) in picture.frames.iter_mut().enumerate() {
            frame.dependency.diffs.clear();
            frame.dependency.indications = (0..3)
                .map(|target| if target == index { 2 } else { 0 })
                .collect();
        }
        picture.structure.templates = picture
            .frames
            .iter()
            .map(|f| f.dependency.clone())
            .collect();
        let mut forwarder = Forwarder::default();
        let prepared = forwarder.prepare(&picture, &data, 2).unwrap();
        assert_eq!(prepared.input_frames, vec![12]);
        assert_eq!(prepared.payload.as_ref(), obu(2, 0));
        forwarder.commit(&prepared);
        assert_eq!(forwarder.history.len(), 1);
        assert_eq!(forwarder.history.get(&12), Some(&0));
        assert!(!forwarder.history.contains_key(&10));
        // Actual active target updates change selection, not source SID prefixes.
        picture.active_targets = 1;
        let low = forwarder.prepare(&picture, &data, 2).unwrap();
        assert_eq!(low.input_frames, vec![10]);
        assert_eq!(low.payload.as_ref(), obu(0, 0));
        picture.active_targets = 0;
        assert!(!picture.has_target_frames(2, 2));
        assert!(forwarder.prepare(&picture, &data, 2).is_none());
        picture.active_targets = 4;
        picture.frames[2].dependency.diffs = vec![2];
        assert!(
            forwarder.prepare(&picture, &data, 2).is_none(),
            "DTI cannot relabel omitted frame10 as a forwarded dependency"
        );
    }
    #[test]
    #[ignore = "requires pinned original DD selector GO_AV1_TARGET_RESULTS"]
    fn original_go_dti_target_rows_match_actual_parsed_frame_ids() {
        let log = std::fs::read_to_string(std::env::var("GO_AV1_TARGET_RESULTS").unwrap()).unwrap();
        let rows: Vec<serde_json::Value> = log
            .lines()
            .filter_map(|line| line.strip_prefix("SOURCE_AV1_TARGET "))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.len(),
            4,
            "original two selected tests must actually execute"
        );
        for name in ["independent_high_only", "independent_full"] {
            let selected: Vec<_> = rows.iter().filter(|r| r["case"] == name).collect();
            let mut values = Vec::new();
            let mut data = Vec::new();
            for (index, row) in selected.iter().enumerate() {
                let spatial = row["spatial"].as_u64().unwrap() as u8;
                let frame = row["frame"].as_u64().unwrap() as u16;
                let mut entry = str0m::rtp::UserExtensionValues::default();
                entry.set(RawDescriptor(
                    independent_test_descriptor(spatial, frame, index == 0).into(),
                ));
                values.push(entry);
                data.extend(obu(spatial, 0));
            }
            let mut ext = ExtensionValues::default();
            ext.user_values.set(FrameUserExtensions(values));
            let picture = Receiver::default().picture(&data, &ext, true).unwrap();
            let prepared = Forwarder::default().prepare(&picture, &data, 2).unwrap();
            for row in selected {
                assert_eq!(
                    prepared
                        .input_frames
                        .contains(&(row["frame"].as_u64().unwrap() as u16)),
                    row["selected"].as_bool().unwrap()
                );
            }
            assert_eq!(prepared.payload.as_ref(), obu(2, 0));
        }
    }
    #[test]
    fn protected_chain_must_reject_explicitly_dropped_predecessor_without_frame_diffs() {
        fn chain(frame: u16, indication: u8, chain_diff: u8, keyframe: bool) -> (Picture, Vec<u8>) {
            let (mut picture, _) = picture(frame, keyframe, None);
            picture.frames.truncate(1);
            let f = &mut picture.frames[0];
            f.dependency.diffs.clear();
            f.dependency.indications = vec![indication];
            f.dependency.chains = vec![chain_diff];
            picture.structure.targets = 1;
            picture.structure.chains = 1;
            picture.structure.protected_by_chain = vec![0];
            picture.structure.templates = vec![f.dependency.clone()];
            picture.active_targets = 1;
            picture.highest = 0;
            let data = obu(0, 0);
            picture.units = obus(&data).unwrap();
            (picture, data)
        }
        let mut forwarder = Forwarder::default();
        let (initial, data) = chain(10, 2, 0, true);
        let first = forwarder.prepare(&initial, &data, 0).unwrap();
        forwarder.commit(&first);
        let (dropped, data) = chain(11, 0, 1, false);
        assert!(forwarder.prepare(&dropped, &data, 0).is_none());
        let (dependent, data) = chain(12, 3, 1, false);
        assert!(
            forwarder.prepare(&dependent, &data, 0).is_none(),
            "original protected chain rejects frame12 referencing explicitly dropped11 even when FrameDiffs is empty"
        );
        let (recovery, data) = chain(13, 2, 0, false);
        let recovery = forwarder.prepare(&recovery, &data, 0).unwrap();
        forwarder.commit(&recovery);
        assert!(forwarder.history.contains_key(&13));
    }
    #[test]
    #[ignore = "requires unchanged original DD chain trace GO_AV1_CHAIN_RESULTS"]
    fn original_go_protected_chain_rows_match_production_observation() {
        let log = std::fs::read_to_string(std::env::var("GO_AV1_CHAIN_RESULTS").unwrap()).unwrap();
        let rows: Vec<serde_json::Value> = log
            .lines()
            .filter_map(|line| line.strip_prefix("SOURCE_AV1_CHAIN "))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.len(),
            8,
            "actual original consumer must run all eight source frames"
        );
        let mut forwarder = Forwarder::default();
        for row in rows {
            let frame = row["frame"].as_u64().unwrap() as u16;
            let (mut picture, _) = picture(frame, frame == 10, None);
            picture.frames.truncate(1);
            picture.frames[0].dependency.indications = vec![row["dti"].as_u64().unwrap() as u8];
            picture.frames[0].dependency.chains = vec![row["chain_diff"].as_u64().unwrap() as u8];
            picture.frames[0].dependency.diffs = row["frame_diffs"]
                .as_array()
                .map(|v| v.iter().map(|d| d.as_u64().unwrap() as u16).collect())
                .unwrap_or_default();
            picture.structure.targets = 1;
            picture.structure.chains = 1;
            picture.structure.protected_by_chain = vec![0];
            picture.structure.templates = vec![picture.frames[0].dependency.clone()];
            picture.active_targets = 1;
            assert_eq!(
                forwarder.observe_picture(&picture, 0, 0),
                row["selected"].as_bool().unwrap(),
                "original source chain/frame {frame}"
            );
        }
        // This checks the actual chain consumer used before Writer admission;
        // it does not certify output reference remapping for unknown frames.
    }
    #[test]
    fn malformed_obu_sizes_and_extensions_fail_closed() {
        for bytes in [
            vec![],
            vec![0x36],
            vec![0x36, 0, 128],
            vec![0x36, 0, 10, 0],
            vec![0x36, 1, 0],
            vec![0xb6, 0, 0],
        ] {
            assert!(obus(&bytes).is_none(), "{bytes:?}");
        }
        assert!(
            obus(&obu(0, 3)).is_some(),
            "TID3 is valid within fixed Go max temporal3"
        );
        assert!(
            obus(&obu(0, 4)).is_none(),
            "TID4 exceeds the fixed Go range and remains rejected"
        );
    }
    #[test]
    fn actual_attached_dependency_structure_provides_three_real_media_sizes() {
        // Build a three-spatial-template structure: dependency diff=1 refers to
        // the lower component in this same picture, not to a previous picture.
        let mut w = Writer::default();
        w.bits(3, 2);
        w.bits(0, 6);
        w.bits(10, 16);
        w.bits(1, 1);
        w.bits(0, 4);
        w.bits(0, 6);
        w.bits(0, 5);
        w.bits(2, 2);
        w.bits(2, 2);
        w.bits(3, 2);
        for _ in 0..3 {
            w.bits(2, 2);
        }
        w.bits(0, 1);
        for _ in 0..2 {
            w.bits(1, 1);
            w.bits(0, 4);
            w.bits(0, 1);
        }
        w.bits(0, 1);
        w.bits(1, 1); // actual attached resolutions, not advertised track dimensions
        for (width, height) in [(240, 136), (480, 272), (960, 544)] {
            w.bits(width - 1, 16);
            w.bits(height - 1, 16);
        }
        let mut packet_values = Vec::new();
        for raw in [w.finish(), vec![0xc1, 0, 11], vec![0xc2, 0, 12]] {
            let mut values = str0m::rtp::UserExtensionValues::default();
            values.set(RawDescriptor(raw.into()));
            packet_values.push(values);
        }
        let mut values = ExtensionValues::default();
        values
            .user_values
            .set(FrameUserExtensions(packet_values.clone()));
        let data: Vec<_> = (0..3).flat_map(|s| obu(s, 0)).collect();
        let mut receiver = Receiver::default();
        let picture = receiver.picture(&data, &values, true).unwrap();
        assert_eq!(
            picture.attached_resolutions(),
            Some([(240, 136), (480, 272), (960, 544)].as_slice())
        );
        assert_eq!(picture.highest, 2);
        assert!(picture.keyframe);
        assert_eq!(picture.payload(&data, 1).unwrap().len(), 8);
        packet_values[1].set(RawDescriptor(Arc::from([0x41, 0, 11]))); // missing first
        values.user_values.set(FrameUserExtensions(packet_values));
        assert!(receiver.picture(&data, &values, true).is_none());
    }

    #[test]
    fn declared_one_mode_dd_keeps_whole_encoding_cost_without_inventing_spatial_tracks() {
        use crate::audio_level::AudioLevelParams;
        use crate::uptrack::UpTrack;
        use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
        use rtc_core::media_api::PublishedTrackSpec;
        use rtc_core::model::{
            TrackCodec, TrackKind, TrackSource, VideoLayer, VideoLayerMode, VideoQuality,
        };
        use std::time::{Duration, Instant};
        use str0m::media::{Frequency, MediaTime, Mid};

        for mode in [
            VideoLayerMode::OneSpatialLayerPerStream,
            VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr,
            VideoLayerMode::MultipleSpatialLayersPerStream,
        ] {
            let now = Instant::now();
            let low = VideoLayer {
                quality: VideoQuality::Low,
                width: 320,
                height: 180,
                bitrate: 0,
                ssrc: 0,
                spatial_layer: 0,
                rid: String::new(),
                repair_ssrc: 0,
            };
            let spec = PublishedTrackSpec {
                dimensions: (0, 0),
                backup_codec_policy: Default::default(),
                sid: TrackSid::from("TR_declared_dd"),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "camera".into(),
                layers: vec![low.clone()],
                codecs: vec![TrackCodec {
                    mime_type: "video/AV1".into(),
                    layer_mode: mode,
                    layers: vec![low],
                    ..Default::default()
                }],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
            };
            let mut up = UpTrack::new(
                spec,
                ParticipantSid::from("PA_source"),
                TransportId::next(),
                Mid::from("0"),
                TrackKind::Video,
                "video/AV1".into(),
                vec![],
                &AudioLevelParams {
                    active_level: 35,
                    min_percentile: 40,
                    update_interval: Duration::from_millis(500),
                    smooth_intervals: 2,
                },
                Duration::from_secs(5),
                now,
            );
            // Existing exact AV1 module fixture: three genuine syntactic spatial
            // OBUs and a dependency-closed picture, not a pixel decoder surrogate.
            let (picture, payload) = picture(0, true, None);
            let is_svc = mode == VideoLayerMode::MultipleSpatialLayersPerStream;
            up.on_av1_frame(&picture, MediaTime::new(0, Frequency::NINETY_KHZ), now);
            assert_eq!(
                up.svc, is_svc,
                "DD presence cannot override declared stream-spatial mode {mode:?}"
            );
            assert_eq!(
                up.available(now),
                if is_svc {
                    [true, true, true]
                } else {
                    [true, false, false]
                }
            );
            assert_eq!(
                up.layers[0].width, 320,
                "metadata remains the source ONE-mode LOW size"
            );
            let generation = up.bitrate_observation().generation;
            up.on_av1_frame(
                &picture,
                MediaTime::new(9000, Frequency::NINETY_KHZ),
                now + Duration::from_millis(100),
            );
            assert_eq!(
                up.bitrate_observation().generation,
                generation,
                "steady ONE mode cannot reset its cost window on every frame"
            );
            up.roll_bitrate_window(now + Duration::from_secs(1));
            let costs = up.bitrates();
            if is_svc {
                assert_eq!(
                    costs,
                    [64, 128, 192],
                    "explicit MULTIPLE keeps genuine cumulative spatial costs"
                );
            } else {
                assert_eq!(
                    costs,
                    [192, 0, 0],
                    "one encoding cost includes ALL real spatial OBU bytes"
                );
                let prepared = Forwarder::default()
                    .prepare(&picture, &payload, picture.highest)
                    .unwrap();
                assert_eq!(
                    prepared.payload.as_ref(),
                    payload.as_slice(),
                    "retaining the stream must not crop to metadata LOW"
                );
            }
        }
    }
}

// The admission clock observes silence even when the first resumed packet
// is filtered. Keep the FPS parser in the same generation as the receiver.
#[derive(Clone, Copy, Debug)]
struct RateRestart {
    delta: bool,
    maximum: Option<(usize, usize)>,
}

/// Actual original DD packet metadata for the fixed source rate calculator.
#[derive(Default)]
pub(crate) struct RateParser {
    structure: Option<Structure>,
    active: Option<(i128, u32)>,
    maximum: Option<(usize, usize)>,
}
pub(crate) struct RatePacket {
    pub frame: u16,
    pub spatial: usize,
    pub temporal: usize,
    pub diffs: Vec<u16>,
    pub maximum: Option<(usize, usize)>,
}
impl RateParser {
    // BufferBase installs the structure and advances the active mask before
    // rejecting unsupported layers. Consume that state without counting the
    // rejected packet itself as a frame-rate sample.
    pub(crate) fn parse(&mut self, values: &ExtensionValues, sequence: u64) -> Option<RatePacket> {
        let raw = values.user_values.get::<RawDescriptor>()?;
        let restart = values.user_values.get::<RateRestart>();
        let restart_delta = restart.is_some_and(|r| r.delta);
        if let Some(restart) = restart {
            self.active = None;
            self.maximum = restart.maximum;
            if !restart_delta {
                self.structure = None;
            }
        }
        if let Some(previous) = values.user_values.get::<PendingStructure>() {
            self.structure = Some(descriptor::parse(&previous.raw.0, None)?.attached?);
        }
        let sequence = i128::from(sequence);
        if let Some(mask) = values.user_values.get::<PendingMask>() {
            let position = sequence + mask.offset;
            if self.active.is_none_or(|(last, _)| position > last) {
                self.active = Some((position, mask.active));
                self.maximum = mask.maximum.or(self.maximum);
            }
        }
        // Go decodes the first delta before resetting the parser. Its layer
        // is still a sample, but its mask applies to the now empty target set.
        let descriptor = descriptor::parse(&raw.0, self.structure.as_ref());
        if restart_delta {
            self.structure = None;
        }
        let descriptor = descriptor?;
        if let Some(structure) = descriptor.attached {
            if !descriptor.first {
                return None;
            }
            self.structure = Some(structure);
        }
        if let Some(mask) = descriptor.active {
            self.update_mask(sequence, mask);
        }
        Some(RatePacket {
            frame: descriptor.frame,
            spatial: usize::from(descriptor.dependency.spatial),
            temporal: usize::from(descriptor.dependency.temporal),
            diffs: descriptor.dependency.diffs,
            maximum: self.maximum.take(),
        })
    }

    fn update_mask(&mut self, sequence: i128, mask: u32) {
        if self.active.is_some_and(|(last, _)| sequence <= last) {
            return;
        }
        let previous = self.active.replace((sequence, mask));
        // The Go parser calls onMaxLayerChanged only on a mask transition.
        if previous.map_or(0, |(_, old)| old) == mask {
            return;
        }
        merge_rate_limit(&mut self.maximum, self.structure.as_ref(), mask);
    }
}

// Go SetMaxLayer validates each axis independently. Fold all transitions
// before the next admitted sample, even if the mask returns to its old value.
fn merge_rate_limit(pending: &mut Option<(usize, usize)>, structure: Option<&Structure>, mask: u32) {
    let Some(structure) = structure else {
        // A restart delta updates the mask after the target list is cleared.
        *pending = Some((0, 0));
        return;
    };
    let mut maximum = (0, 0);
    for template in &structure.templates {
        if template.indications.iter().enumerate().any(|(target, dti)| {
            *dti != 0 && mask & (1 << target) != 0
        }) {
            maximum.0 = maximum.0.max(usize::from(template.spatial));
            maximum.1 = maximum.1.max(usize::from(template.temporal));
        }
    }
    if let Some(previous) = *pending {
        if maximum.0 > crate::layers::MAX_SPATIAL as usize {
            maximum.0 = previous.0;
        }
        if maximum.1 > crate::layers::MAX_TEMPORAL as usize {
            maximum.1 = previous.1;
        }
    }
    *pending = Some(maximum);
}

#[test]
fn resumed_dd_structure_rejects_late_previous_cycle() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let mut state = Admission::default();
        let start = std::time::Instant::now();
        let resumed = start + std::time::Duration::from_secs(31);
        let mut check = |bytes: &[u8], at, expected| {
            let mut header = str0m::rtp::RtpHeader::default();
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            assert_eq!(
                state.admit(codec, &mut header, &[0x10, 1, 0, 1], Some(at)),
                expected,
                "{codec:?} {bytes:x?}",
            );
        };
        check(&[192, 0, 50, 128, 1, 186, 32], start, true);
        check(&[192, 0, 1, 128, 1, 186, 32], resumed, true);
        // The delayed structure covers templates 63 and 0, excluding template 1.
        check(&[255, 255, 255, 135, 225, 186, 32], resumed, false);
        check(&[193, 0, 2], resumed, true);
    }
}

#[test]
fn admission_tracks_wrapped_template_ranges_and_reordered_structures() {
    use str0m::format::Codec;
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        use str0m::rtp::VideoAdmission;
        let mut state = Admission::default();
        let mut check = |bytes: &[u8], expected| {
            let mut header = str0m::rtp::RtpHeader::default();
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            assert_eq!(
                state.admit(codec, &mut header, &[0x10, 1, 0, 1], None),
                expected,
                "{codec:?} {bytes:x?}",
            );
        };
        // Go BufferBase.processVideoPacket, templates 0..1 followed by 63..0.
        check(&[0xc0, 0, 1, 0x80, 1, 0xba, 0x20], true);
        check(&[0xc2, 0, 2], false);
        check(&[0xc1, 0, 3], true);
        check(&[0xff, 0, 5, 0x87, 0xe1, 0xba, 0x20], true);
        check(&[0xc0, 0, 6], true);
        check(&[0xc1, 0, 7], false);
        check(&[0xc0, 0, 4, 0x80, 1, 0xba, 0x20], false);
        check(&[0xff, 0, 8], true);
        check(&[0xc0, 0, 3], false);
    }
}

#[test]
fn admission_checks_the_selected_dd_layer_for_short_and_extended_packets() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let mut state = Admission::default();
        let mut check = |bytes: &[u8], expected| {
            let mut header = str0m::rtp::RtpHeader::default();
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            assert_eq!(
                state.admit(codec, &mut header, &[0x10, 1, 0, 1], None),
                expected,
                "{codec:?} {bytes:x?}",
            );
        };
        // Five temporal templates. Reject T4 without losing T0 through T3.
        check(&[0xc0, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0], true);
        check(&[0xc4, 0, 2], false);
        check(&[0xc3, 0, 3], true);
        check(&[0xc4, 0, 4, 0], false);
        check(&[0xc0, 0, 5], true);
        // Go clears the spatial layer for VP8 before validating the layer.
        check(&[0xc0, 0, 6, 0x80, 0, 0xab, 0xff, 0], true);
        check(&[0xc3, 0, 7], codec == Codec::Vp8);
        check(&[0xc2, 0, 8], true);
        check(&[0xc3, 0, 9, 0], codec == Codec::Vp8);
        check(&[0xc0, 0, 10], true);
    }
}

#[test]
fn rejected_dd_layer_still_initializes_the_next_valid_delta() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    let mut state = Admission::default();
    let mut rx = PacketReceiver::default();
    let mut header = str0m::rtp::RtpHeader::default();
    header.ext_vals.user_values.set(RawDescriptor(Arc::from(
        [0xc4, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0],
    )));
    assert!(!state.admit(Codec::Av1, &mut header, &[1], None));
    header.ext_vals.user_values.set(RawDescriptor(Arc::from([0xc3, 0, 3])));
    assert!(state.admit(Codec::Av1, &mut header, &[1], None));
    let parsed = rx.parse(&header.ext_vals, 3, std::time::Instant::now(), false).unwrap();
    assert_eq!((parsed.temporal(), parsed.keyframe), (3, 1));
    assert!(!parsed.attached());
}

#[test]
fn dd_rate_recovers_rejected_template_and_orders_pending_masks() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let mut admission = Admission::default();
        let mut rates = RateParser::default();
        let mut receive = |sequence: u16, bytes: &[u8]| {
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            if !admission.admit(codec, &mut header, &[0x10, 1, 0, 1], None) {
                return None;
            }
            rates.parse(&header.ext_vals, sequence.into())
                .map(|p| (p.temporal, p.maximum))
        };
        // T4 is rejected after its structure and active mask are parsed.
        assert_eq!(receive(1, &[0xc4, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0]), None);
        assert_eq!(receive(2, &[0xc3, 0, 3]), Some((3, Some((0, 4)))));
        assert_eq!(receive(4, &[0xc4, 0, 4, 64]), None);
        assert_eq!(receive(3, &[0xc3, 0, 5, 68]), Some((3, Some((0, 0)))));
        assert_eq!(receive(5, &[0xc3, 0, 6, 68]), Some((3, Some((0, 4)))));
        assert_eq!(receive(6, &[0xc3, 0, 7, 68]), Some((3, None)));
    }
}

#[test]
fn dd_rate_retains_valid_limit_through_a_burst_of_rejected_layers() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for (last_rejected, wrap) in [(false, false), (true, false), (true, true)] {
        let mut admission = Admission::default();
        let mut rates = RateParser::default();
        let mut receive = |step: u16, bytes: &[u8]| {
            let sequence = if wrap {
                [65533u64, 65535, 65536, 65537, 65534][usize::from(step - 1)]
            } else {
                u64::from(step)
            };
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence as u16,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            if !admission.admit(Codec::Av1, &mut header, &[1], None) {
                return None;
            }
            rates.parse(&header.ext_vals, sequence).unwrap().maximum
        };
        assert_eq!(receive(1, &[0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0]), Some((0, 4)));
        // Go applies the zero mask immediately, then ignores T4 as a new
        // temporal ceiling. Returning to the original mask must not lose T0.
        assert_eq!(receive(2, &[0xc4, 0, 2, 64]), None);
        let update = if last_rejected {
            assert_eq!(receive(3, &[0xc4, 0, 3, 68]), None);
            if wrap {
                // An older zero mask must not undo the update at sequence 0.
                assert_eq!(receive(5, &[0xc4, 0, 4, 64]), None);
            }
            receive(4, &[0xc3, 0, 5])
        } else {
            receive(3, &[0xc3, 0, 3, 68])
        };
        assert_eq!(update, Some((0, 0)));
        assert_eq!(rates.active.unwrap().1, 1);
    }
}

#[test]
fn dd_rate_restart_reapplies_an_unchanged_mask_to_new_templates() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    let start = Instant::now();
    let mut admission = Admission::default();
    let mut rates = RateParser::default();
    let mut receive = |sequence: u16, seconds, bytes: &[u8]| {
        let mut header = str0m::rtp::RtpHeader {
            sequence_number: sequence,
            ..Default::default()
        };
        header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
        let now = start + Duration::from_secs(seconds);
        if !admission.admit(Codec::Av1, &mut header, &[1], Some(now)) {
            return None;
        }
        rates.parse(&header.ext_vals, sequence.into()).map(|p| p.maximum)
    };
    let template = [0xc3, 0, 50, 0x80, 0, 0x55, 0xff, 0xf0, 0];
    assert_eq!(receive(10, 0, &template), Some(Some((0, 4))));
    assert_eq!(receive(11, 1, &template), Some(None));
    // The new stream starts at a lower sequence number with the same mask.
    assert_eq!(receive(2, 32, &[0xc4, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0]), None);
    assert_eq!(receive(3, 33, &[0xc3, 0, 2]), Some(Some((0, 4))));
}

#[test]
fn resumed_dd_structure_survives_a_rejected_first_layer() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let start = Instant::now();
        let mut state = Admission::default();
        let mut rx = PacketReceiver::default();
        let mut receive = |sequence, seconds, bytes: &[u8]| {
            let now = start + Duration::from_secs(seconds);
            let mut header = str0m::rtp::RtpHeader::default();
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            if !state.admit(codec, &mut header, &[0x10, 1, 0, 1], Some(now)) {
                return None;
            }
            let mut seed = false;
            let parsed = rx.parse_with_recovery(&header.ext_vals, sequence, None, now, true, &mut seed);
            assert!(!seed, "{codec:?} already received the new structure");
            parsed.map(|dd| (dd.generation, dd.temporal(), dd.keyframe))
        };
        assert_eq!(receive(1, 0, &[0xc0, 0, 50, 0x80, 1, 0xba, 0x20]), Some((0, 0, 50)));
        assert_eq!(receive(2, 31, &[0xc4, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0]), None);
        assert_eq!(receive(3, 32, &[0xc3, 0, 2]), Some((1, 3, 65537)));
        assert_eq!(receive(4, 33, &[0xc0, 0, 3]), Some((1, 0, 65537)));
    }
}

#[test]
fn rejected_dd_mask_survives_an_older_supported_packet() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let mut state = Admission::default();
        let mut rx = PacketReceiver::default();
        let mut receive = |sequence: u16, bytes: &[u8]| {
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            if !state.admit(codec, &mut header, &[0x10, 1, 0, 1], None) {
                return None;
            }
            rx.parse(&header.ext_vals, sequence.into(), std::time::Instant::now(), false)
                .map(|p| (p.active, p.active_targets_updated))
        };
        let initial = [195, 0, 1, 128, 0, 85, 255, 240, 0];
        assert_eq!(receive(1, &initial), Some((1, true)));
        // T4 is out of range, but its mask precedes layer validation in Go.
        assert_eq!(receive(3, &[196, 0, 2, 64]), None);
        assert_eq!(receive(2, &[195, 0, 3, 68]).unwrap().0, 0);
        assert_eq!(receive(4, &[195, 0, 4]), Some((0, false)));
        assert_eq!(receive(5, &[195, 0, 5, 68]), Some((1, true)));
    }
}

#[test]
fn rejected_dd_clock_distinguishes_layer_drops_from_silence() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let start = Instant::now();
        let mut state = Admission::default();
        let mut rx = PacketReceiver::default();
        let mut receive = |seconds, bytes: &[u8]| {
            let now = start + Duration::from_secs(seconds);
            let mut header = str0m::rtp::RtpHeader::default();
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            if !state.admit(codec, &mut header, &[0x10, 1, 0, 1], Some(now)) {
                return None;
            }
            rx.parse(&header.ext_vals, seconds + 1, now, true)
                .map(|dd| (dd.generation, dd.frame, dd.keyframe))
        };
        let initial = [195, 0, 1, 128, 0, 85, 255, 240, 0];
        assert_eq!(receive(0, &initial), Some((0, 1, 1)));
        assert_eq!(receive(20, &[196, 0, 2]), None);
        assert_eq!(receive(40, &[195, 0, 3]), Some((0, 3, 1)));
        assert_eq!(receive(60, &[196, 0, 4]), None);
        assert_eq!(receive(91, &initial), Some((1, 65537, 65537)));
    }
}

#[test]
fn dd_rate_orders_filtered_masks_across_more_than_half_a_sequence_cycle() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    let mut admission = Admission::default();
    let mut rates = RateParser::default();
    let mut receiver = PacketReceiver::default();
    let now = std::time::Instant::now();
    let mut receive = |sequence: u16, bytes: &[u8]| {
        let mut header = str0m::rtp::RtpHeader {
            sequence_number: sequence,
            ..Default::default()
        };
        header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
        if !admission.admit(Codec::Av1, &mut header, &[1], None) {
            return None;
        }
        let packet = receiver.parse(&header.ext_vals, sequence.into(), now, false).unwrap();
        assert_eq!(packet.active, 1);
        rates.parse(&header.ext_vals, u64::from(sequence)).unwrap().maximum
    };
    assert_eq!(receive(1, &[0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0]), Some((0, 4)));
    assert_eq!(receive(2, &[0xc4, 0, 2, 64]), None);
    // A filtered packet without a mask advances the sequence clock.
    assert_eq!(receive(30000, &[0xc4, 0, 3]), None);
    assert_eq!(receive(40000, &[0xc3, 0, 4, 68]), Some((0, 0)));
    assert_eq!(receive(40001, &[0xc3, 0, 5]), None);
    assert_eq!(rates.active, Some((40000, 1)));
}

#[test]
fn dd_rate_restart_delta_uses_old_template_once_and_resets_target_limits() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    for id in [0xc3, 0xc4] {
        let start = Instant::now();
        let mut admission = Admission::default();
        let mut rates = RateParser::default();
        let mut receive = |sequence: u16, seconds, bytes: &[u8]| {
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
            let now = start + Duration::from_secs(seconds);
            if !admission.admit(Codec::Av1, &mut header, &[1], Some(now)) {
                return None;
            }
            let sample = rates.parse(&header.ext_vals, sequence.into())?;
            assert_eq!(sample.temporal, 3);
            Some((sample.maximum, rates.structure.is_some()))
        };
        let template = [0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0];
        assert_eq!(receive(1, 0, &template), Some((Some((0, 4)), true)));
        let delta = receive(2, 31, &[id, 0, 2, 68]);
        assert_eq!(delta, (id == 0xc3).then_some((Some((0, 0)), false)));
        let next = [0xc3, 0, 3, 0x80, 0, 0x55, 0xff, 0xf0, 0];
        assert_eq!(receive(3, 32, &next), Some(((id == 0xc4).then_some((0, 0)), true)));
    }
}

#[test]
fn rejected_dd_restart_requests_a_keyframe_without_waiting_for_forwarding() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    let start = Instant::now();
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        let mut admission = Admission::default();
        let mut receive = |sequence: u16, seconds, raw: &[u8]| {
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(raw.into()));
            let now = start + Duration::from_secs(seconds);
            let accepted = admission.admit(codec, &mut header, &[0x10, 1, 0, 1], Some(now));
            (accepted, admission.take_keyframe_request())
        };
        let template = [0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0];
        assert_eq!(receive(1, 0, &template), (true, false));
        assert_eq!(receive(2, 31, &[0xc4, 0, 2, 68]), (false, true));
        assert_eq!(receive(3, 32, &[0xc3, 0, 3]), (false, false));
        assert_eq!(receive(4, 63, &template), (true, false));
    }
}

#[test]
fn dd_rate_restart_keeps_valid_limits_from_filtered_packets() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};

    let start = Instant::now();
    let mut admission = Admission::default();
    let mut rates = RateParser::default();
    let mut receive = |sequence: u16, seconds, bytes: &[u8]| {
        let mut header = str0m::rtp::RtpHeader {
            sequence_number: sequence,
            ..Default::default()
        };
        header.ext_vals.user_values.set(RawDescriptor(bytes.into()));
        let now = start + Duration::from_secs(seconds);
        if !admission.admit(Codec::Av1, &mut header, &[1], Some(now)) {
            return None;
        }
        rates.parse(&header.ext_vals, sequence.into()).map(|p| p.maximum)
    };
    // T4 is beyond the calculator's range. The filtered packet's zero
    // mask still lowers the limit before the parser restarts.
    let mut key = [0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0];
    assert_eq!(receive(1, 0, &key), Some(Some((0, 4))));
    assert_eq!(receive(2, 0, &[0xc4, 0, 2, 64]), None);
    key[2] = 3;
    assert_eq!(receive(3, 31, &key), Some(Some((0, 0))));
    assert_eq!(receive(4, 32, &[0xc3, 0, 4]), Some(None));
}

#[test]
fn vp8_dd_truncated_media_preserves_structure_for_next_delta() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    let mut admission = Admission::default();
    let mut receiver = PacketReceiver::default();
    let mut rates = RateParser::default();
    let now = std::time::Instant::now();
    let mut receive = |sequence: u16, raw: &[u8], payload: &[u8]| {
        let mut header = str0m::rtp::RtpHeader {
            sequence_number: sequence,
            ..Default::default()
        };
        header.ext_vals.user_values.set(RawDescriptor(raw.into()));
        if !admission.admit(Codec::Vp8, &mut header, payload, Some(now))
            || str0m::rtp::Vp8Descriptor::parse(payload).is_err()
        {
            return None;
        }
        let parsed = receiver.parse(&header.ext_vals, sequence.into(), now, true)?;
        let sample = rates.parse(&header.ext_vals, sequence.into())?;
        Some((parsed.keyframe, parsed.active, sample.temporal, sample.maximum))
    };
    let key = [0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0];
    assert_eq!(receive(1, &key, &[0x10]), None);
    assert_eq!(
        receive(2, &[0xc3, 0, 2], &[0x10, 1]),
        Some((1, 1, 3, Some((0, 4))))
    );
}

#[test]
fn dd_integrity_distinguishes_filtered_fragments_from_network_loss() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    let now = std::time::Instant::now();
    for (base, lost, padding) in [(101, true, false), (101, false, false), (65534, false, true), (65534, true, true)] {
        let mut admission = Admission::default();
        let mut receiver = PacketReceiver::default();
        let mut source = crate::dd_fallback::Source::default();
        let mut receive = |sequence: u64, raw: &[u8], payload: &[u8]| {
            let normalized = source.normalize_sequence(1, sequence, payload.is_empty(), false)?;
            let mut header = str0m::rtp::RtpHeader {
                sequence_number: sequence as u16,
                ..Default::default()
            };
            header.ext_vals.user_values.set(RawDescriptor(raw.into()));
            if !admission.admit(Codec::Vp8, &mut header, payload, Some(now)) {
                return None;
            }
            receiver.parse_with_recovery(
                &header.ext_vals, normalized, Some((&source, sequence)), now, true, &mut false,
            ).map(|p| p.integrity)
        };
        let first = [0x83, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0];
        assert_eq!(receive(base, &first, &[0x10, 1]), Some(false));
        if !lost {
            assert_eq!(receive(base + 1, &[3, 0, 1], &[0x10]), None);
        }
        if padding {
            assert_eq!(receive(base + 2, &[], &[]), None);
        }
        let end = base + 2 + u64::from(padding);
        assert_eq!(receive(end, &[0x43, 0, 1], &[0x10, 1]), Some(!lost));
    }
}

#[test]
fn dd_mask_orders_filtered_updates_across_padding_and_reordering() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    let now = std::time::Instant::now();
    for base in [100u64, 65534] {
        for order in [[0, 1, 2, 3, 4], [0, 2, 3, 1, 4]] {
            let mut admission = Admission::default();
            let mut receiver = PacketReceiver::default();
            let mut source = crate::dd_fallback::Source::default();
            let mut masks = Vec::new();
            for (step, i) in order.into_iter().enumerate() {
                let sn = base + u64::from(i);
                let late = step == 3 && i == 1;
                let Some(normalized) = source.normalize_sequence(1, sn, i == 2, late) else {
                    continue;
                };
                let mut header = str0m::rtp::RtpHeader {
                    sequence_number: sn as u16,
                    ..Default::default()
                };
                // The filtered packet disables the target. A delta with no
                // mask carries that update across padding in either direction.
                let (raw, payload): (&[u8], &[u8]) = match i {
                    0 => (&[0xc3, 0, 1, 0x80, 0, 0x55, 0xff, 0xf0, 0], &[0x10, 1]),
                    4 => (&[0xc3, 0, 5, 68], &[0x10, 1]),
                    _ if step < 3 => (&[0xc3, 0, i + 1, 64], &[0x10]),
                    _ => (&[0xc3, 0, i + 1], &[0x10, 1]),
                };
                header.ext_vals.user_values.set(RawDescriptor(raw.into()));
                if admission.admit(Codec::Vp8, &mut header, payload, Some(now)) {
                    let parsed = receiver.parse_with_recovery(
                        &header.ext_vals, normalized, Some((&source, sn)), now, true, &mut false,
                    ).unwrap();
                    masks.push(parsed.active);
                }
            }
            assert_eq!(masks, [1, 0, 1], "base={base} order={order:?}");
        }
    }
}

#[test]
fn repeated_dd_key_preserves_filtered_structure_boundary_for_late_frames() {
    use std::time::{Duration, Instant};
    use str0m::{format::Codec, rtp::VideoAdmission};
    for codec in [Codec::Vp8, Codec::Vp9, Codec::Av1] {
        for resume in [false, true] {
            let mut admission = Admission::default();
            let mut receiver = PacketReceiver::default();
            let start = Instant::now();
            let mut receive = |frame: u8, raw: &[u8]| {
                let sn = 100 + u16::from(frame);
                let now = start + Duration::from_secs(if frame == 1 { 0 } else { 31 });
                let mut header = str0m::rtp::RtpHeader {
                    sequence_number: sn,
                    ..Default::default()
                };
                header.ext_vals.user_values.set(RawDescriptor(raw.into()));
                if !admission.admit(codec, &mut header, &[0x10, 1], Some(now)) {
                    return None;
                }
                receiver.parse(&header.ext_vals, sn.into(), now, true)
                    .map(|p| (p.frame, p.keyframe))
            };
            let key = |id, frame| [id, 0, frame, 0x80, 0, 0x55, 0xff, 0xf0, 0];
            if resume {
                assert_eq!(receive(1, &key(0xc3, 1)), Some((1, 1)));
            }
            assert_eq!(receive(10, &key(0xc4, 10)), None);
            assert_eq!(receive(12, &key(0xc3, 12)), Some((12, 12)));
            assert_eq!(receive(11, &[0xc3, 0, 11]), Some((11, 12)));
            assert_eq!(receive(9, &[0xc3, 0, 9]), None);
        }
    }
}
