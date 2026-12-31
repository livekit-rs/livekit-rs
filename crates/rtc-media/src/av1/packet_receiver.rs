//! Fixed source DD parser lifetime before per-original-packet selection.
use super::{
    RawDescriptor,
    descriptor::{self, Descriptor, Structure},
    integrity::Integrity,
};
use std::time::{Duration, Instant};
use str0m::rtp::ExtensionValues;
pub(crate) struct Parsed {
    // Read only inside `av1`: `descriptor::Descriptor`/`Structure` stay module-private there, so
    // the fields must not be reachable at the struct's own `pub(crate)` visibility.
    pub(super) descriptor: Descriptor,
    pub(super) structure: Structure,
    pub(crate) active: u32,
    pub(crate) frame: u64,
    pub(crate) keyframe: u64,
    pub(crate) generation: u64,
    pub(crate) structure_updated: bool,
    pub(crate) active_targets_updated: bool,
    pub(crate) integrity: bool,
}
#[derive(Default)]
pub(crate) struct Receiver {
    observed: bool,
    structure: Option<Structure>,
    frames: FrameClock,
    structure_frame: u64,
    changed_at: u64,
    active: u32,
    active_sequence: Option<i128>,
    generation: u64,
    integrity: Integrity,
}
// Go WrapAround.UpdateWithOrderKnown uses the unsigned forward distance.
// Exactly half a cycle is in order, including when the raw number decreases.
pub(super) fn extend(raw: u16, highest: u64, restarted: bool) -> (u64, bool) {
    let gap = raw.wrapping_sub(highest as u16);
    if restarted || gap <= 1 << 15 {
        return (highest + u64::from(gap), true);
    }
    // A packet preceding cycle zero keeps its raw value for this lookup
    // only. It must not advance the clock used by the next packet.
    let back = (1 << 16) - u64::from(gap);
    (highest.checked_sub(back).unwrap_or(u64::from(raw)), false)
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct FrameClock {
    highest: Option<u64>,
    last_at: Option<Instant>,
}

impl FrameClock {
    // Descriptor arrival drives the restart clock, even when its video layer
    // cannot be forwarded. Keep frame numbers monotonic across a restart.
    pub(super) fn advance(&mut self, number: u16, clock: Option<Instant>) -> (u64, bool) {
        let restarted = clock.zip(self.last_at).is_some_and(|(now, last)| {
            now.saturating_duration_since(last) > Duration::from_secs(30)
        });
        self.last_at = clock;
        let (frame, in_order) = self.highest.map_or((u64::from(number), true), |last| {
            extend(number, last, restarted)
        });
        if in_order {
            self.highest = Some(frame);
        }
        (frame, restarted)
    }
}

impl Receiver {
    pub fn is_active(&self) -> bool {
        self.observed
    }
    pub fn restart(&mut self) {
        self.structure = None;
        self.structure_frame = 0;
        self.changed_at = 0;
        self.active = 0;
        self.active_sequence = None;
        self.integrity = Default::default();
        self.generation = self.generation.wrapping_add(1);
    }
    #[cfg(test)]
    pub fn parse(
        &mut self,
        values: &ExtensionValues,
        sequence: u64,
        now: Instant,
        restart_enabled: bool,
    ) -> Option<Parsed> {
        self.parse_with_recovery(values, sequence, None, now, restart_enabled, &mut false)
    }

    fn advance_frame(&mut self, number: u16, clock: Option<Instant>) -> (u64, bool) {
        let (frame, restarted) = self.frames.advance(number, clock);
        if restarted {
            self.restart();
        }
        (frame, restarted)
    }

    pub fn parse_with_recovery(
        &mut self,
        values: &ExtensionValues,
        sequence: u64,
        source: Option<(&crate::dd_fallback::Source, u64)>,
        now: Instant,
        restart_enabled: bool,
        seed: &mut bool,
    ) -> Option<Parsed> {
        *seed = false;
        let raw = &values.user_values.get::<RawDescriptor>()?.0;
        self.observed = true;
        if let Some(snapshot) = values.user_values.get::<super::PendingClock>() {
            if snapshot.restarts != 0 {
                let generation = self.generation.wrapping_add(snapshot.restarts);
                self.restart();
                self.generation = generation;
            }
            self.frames = snapshot.frames;
        }
        // Admission measures offsets in the source RTP sequence space.
        // Compare masks there too. Padding removal preserves order, but
        // changes distances between the filtered packet and its carrier.
        let source_position = i128::from(source.map_or(sequence, |(_, sn)| sn));
        if let Some(history) = values.user_values.get::<super::FilteredHistory>() {
            // Rebase to the native RTP cycle before excluding padding. A
            // delayed fragment can be newer than the packet carrying it.
            for fragment in &history.fragments {
                let position = source_position + i128::from(fragment.sequence)
                    - i128::from(history.anchor);
                let Ok(sn) = u64::try_from(position) else { continue };
                let sn = match source {
                    Some((source, _)) => source.filtered_sequence(sn),
                    None => Some(sn),
                };
                if let Some(sn) = sn {
                    self.integrity.add(
                        sn,
                        fragment.frame,
                        fragment.flags & 0x80 != 0,
                        fragment.flags & 0x40 != 0,
                    );
                }
            }
        }
        let pending = values.user_values.get::<super::PendingStructure>();
        if let Some(previous) = pending {
            let prior = descriptor::parse(&previous.raw.0, None)?;
            self.structure = Some(prior.attached?);
            self.changed_at = previous.changed_at;
            self.structure_frame = previous.frame;
        }
        let mut mask_changed = false;
        if let Some(mask) = values.user_values.get::<super::PendingMask>() {
            // Reconstruct the rejected packet's position relative to this
            // packet, which may itself have arrived out of order.
            let position = source_position + mask.offset;
            if self.active_sequence.is_none_or(|old| position > old) {
                mask_changed = self.active != mask.active;
                self.active = mask.active;
                self.active_sequence = Some(position);
            }
        }
        let dd = descriptor::parse(raw, self.structure.as_ref())?;
        // Parse with the prior templates before the timeout drops them.
        let (frame, restarted) = self.advance_frame(dd.frame, restart_enabled.then_some(now));
        *seed = restarted && dd.attached.is_none();
        if frame < self.changed_at {
            return None;
        }
        let intact = self.integrity.add(sequence, frame, dd.first, dd.last);
        let updated = dd.attached.is_some();
        if let Some(s) = &dd.attached {
            if !dd.first || frame < self.structure_frame {
                return None;
            }
            if self
                .structure
                .as_ref()
                .is_none_or(|previous| previous.id != s.id)
            {
                self.changed_at = frame;
            }
            self.structure = Some(s.clone());
            self.structure_frame = frame;
        }
        // The restart delta was decoded before the parser lost its templates.
        // Let forwarding rebase on this frame without advertising stale targets
        // or installing a template for subsequent deltas.
        let structure = if *seed {
            Structure::default()
        } else {
            self.structure.clone()?
        };
        let mut active_targets_updated = updated || pending.is_some() || (mask_changed && !restarted);
        if let Some(active) = dd.active
            && self.active_sequence.is_none_or(|old| source_position > old)
        {
            active_targets_updated |= self.active != active;
            self.active = active;
            self.active_sequence = Some(source_position);
        }
        Some(Parsed {
            descriptor: dd,
            structure,
            active: self.active,
            frame,
            keyframe: self.structure_frame,
            generation: self.generation,
            structure_updated: updated,
            active_targets_updated,
            integrity: intact,
        })
    }
}

impl Parsed {
    pub fn last_packet(&self) -> bool {
        self.descriptor.last
    }
    pub fn spatial(&self) -> u8 {
        self.descriptor.dependency.spatial
    }
    pub fn temporal(&self) -> u8 {
        self.descriptor.dependency.temporal
    }
    pub fn attached(&self) -> bool {
        self.structure_updated
    }
    pub fn resolutions(&self) -> Option<&[(u32, u32)]> {
        self.descriptor
            .attached
            .as_ref()
            .map(|s| s.resolutions.as_slice())
            .filter(|r| !r.is_empty())
    }

    pub fn active_spatial_ceiling(&self) -> Option<usize> {
        let active = self
            .descriptor
            .active
            .filter(|_| self.active_targets_updated)?;
        Some(
            (0..self.structure.targets)
                .filter(|target| active & (1 << target) != 0)
                .map(|target| self.target_max_layer(target).0)
                .max()
                .unwrap_or(0),
        )
    }

    pub(super) fn target_max_layer(&self, target: usize) -> (usize, usize) {
        self.structure
            .templates
            .iter()
            .filter(|template| {
                template
                    .indications
                    .get(target)
                    .is_some_and(|&indication| indication != 0)
            })
            .fold((0, 0), |(spatial, temporal), template| {
                (
                    spatial.max(usize::from(template.spatial)),
                    temporal.max(usize::from(template.temporal)),
                )
            })
    }

    /// Cells this packet is booked into, deduplicated per cell rather than per target: two decode
    /// targets can resolve to the same layer, and v1.14.1's tracker charges such a packet once
    /// (`streamtracker_dd.go:208-222`), where v1.13.10 accumulated every target.
    pub fn cost_targets(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        // Bit index `spatial * 4 + temporal` spans the 4x4 ladder Go's `counted` array covers. A
        // cell outside it is skipped by the caller, and Go leaves it unmarked for the same packet.
        let counted = std::cell::Cell::new(0u32);
        (0..self.structure.targets)
            .filter(|&target| {
                self.descriptor
                    .dependency
                    .indications
                    .get(target)
                    .is_some_and(|&indication| indication != 0)
            })
            .map(|target| self.target_max_layer(target))
            .filter(move |&(spatial, temporal)| {
                let Some(bit) = spatial
                    .checked_mul(4)
                    .and_then(|index| index.checked_add(temporal))
                    .filter(|&index| index < 32)
                    .map(|index| 1u32 << index)
                else {
                    return true;
                };
                let prior = counted.get();
                counted.set(prior | bit);
                (prior & bit) == 0
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn timeout_seeds_only_when_the_resuming_descriptor_lacks_templates() {
        let start = Instant::now();
        let mut full = ExtensionValues::default();
        full.user_values.set(RawDescriptor(Arc::from(
            [0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20],
        )));
        let mut delta = ExtensionValues::default();
        delta.user_values.set(RawDescriptor(Arc::from([0xc0, 0, 2])));
        for (seconds, packet, enabled, expected) in [
            (30, &delta, true, false),
            (31, &delta, false, false),
            (31, &full, true, false),
            (31, &delta, true, true),
        ] {
            let mut rx = Receiver::default();
            rx.parse(&full, 1, start, enabled).unwrap();
            let now = start + Duration::from_secs(seconds);
            let mut seed = false;
            let parsed = rx.parse_with_recovery(packet, 2, None, now, enabled, &mut seed);
            assert_eq!(seed, expected);
            let parsed = parsed.unwrap();
            if seed {
                assert_eq!(parsed.generation, 1);
                assert_eq!(parsed.structure.targets, 0);
                assert!(!parsed.attached());
                assert!(rx.parse_with_recovery(&delta, 3, None, now, enabled, &mut seed).is_none());
                assert!(!seed);
                rx.parse(&full, 4, now, enabled).unwrap();
            }
        }
    }

    fn parsed(raw: &[u8]) -> Parsed {
        let mut values = ExtensionValues::default();
        values
            .user_values
            .set(RawDescriptor(Arc::from(raw.to_vec())));
        Receiver::default()
            .parse(&values, 1, Instant::now(), false)
            .expect("sealed descriptor parses")
    }

    /// The per-target list a tracker that charges every present decode target would book.
    fn per_target(parsed: &Parsed) -> Vec<(usize, usize)> {
        (0..parsed.structure.targets)
            .filter(|&target| {
                parsed
                    .descriptor
                    .dependency
                    .indications
                    .get(target)
                    .is_some_and(|&indication| indication != 0)
            })
            .map(|target| parsed.target_max_layer(target))
            .collect()
    }

    #[test]
    fn duplicate_target_layers_book_one_cell_while_distinct_layers_book_their_own() {
        // The two attached-template shapes the DD regression corpus serializes: one packet whose
        // present targets span two spatial layers, one whose present targets stack in a single cell.
        let split = parsed(&[0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20]);
        assert_eq!(per_target(&split), vec![(0, 0), (1, 0)]);
        assert_eq!(
            split.cost_targets().collect::<Vec<_>>(),
            vec![(0, 0), (1, 0)],
            "distinct cells survive the dedup"
        );

        let stacked = parsed(&[0xc0, 0, 1, 0x80, 0x02, 0x7a, 0x02, 0x00]);
        assert_eq!(
            stacked.structure.targets, 3,
            "the sealed template declares three decode targets"
        );
        assert_eq!(
            per_target(&stacked),
            vec![(0, 0), (0, 0)],
            "two present targets resolve to the same layer, so a per-target tracker double-books"
        );
        assert_eq!(
            stacked.cost_targets().collect::<Vec<_>>(),
            vec![(0, 0)],
            "the packet is charged once for that cell"
        );
    }
}

#[test]
fn dd_half_cycle_and_early_reordering_follow_go_frame_order() {
    for (first, second, third, expected) in [
        (32769, 1, 2, [32769, 65537, 65538]),
        (50, 65535, 51, [50, 65535, 51]),
    ] {
        let mut receiver = Receiver::default();
        for (i, number) in [first, second, third].into_iter().enumerate() {
            let [hi, lo] = u16::to_be_bytes(number);
            let bytes = if i == 0 {
                vec![192, hi, lo, 128, 1, 186, 32]
            } else {
                vec![193, hi, lo]
            };
            let mut values = ExtensionValues::default();
            values.user_values.set(RawDescriptor(bytes.into()));
            let parsed = receiver
                .parse(&values, i as u64 + 1, Instant::now(), true)
                .unwrap();
            assert_eq!(parsed.frame, expected[i]);
        }
    }
}
