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
    highest: Option<u64>,
    structure_frame: u64,
    changed_at: u64,
    active: u32,
    active_sequence: Option<u64>,
    last_at: Option<Instant>,
    generation: u64,
    integrity: Integrity,
}
pub(super) fn extend(raw: u16, highest: Option<u64>) -> u64 {
    let Some(last) = highest else {
        return u64::from(raw);
    };
    let mut frame = (last & !65535) | u64::from(raw);
    if frame + 32768 < last {
        frame += 65536;
    } else if frame > last + 32768 && frame >= 65536 {
        frame -= 65536;
    }
    frame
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
        self.parse_with_recovery(values, sequence, now, restart_enabled, &mut false)
    }

    pub fn parse_with_recovery(
        &mut self,
        values: &ExtensionValues,
        sequence: u64,
        now: Instant,
        restart_enabled: bool,
        seed: &mut bool,
    ) -> Option<Parsed> {
        *seed = false;
        let raw = &values.user_values.get::<RawDescriptor>()?.0;
        self.observed = true;
        let pending = values.user_values.get::<super::PendingStructure>();
        if let Some(super::PendingStructure(previous)) = pending {
            let prior = descriptor::parse(&previous.0, None)?;
            let structure = prior.attached?;
            let frame = extend(prior.frame, self.highest);
            if self.structure.as_ref().is_none_or(|old| old.id != structure.id) {
                self.changed_at = frame;
            }
            self.structure_frame = frame;
            self.highest = Some(self.highest.map_or(frame, |old| old.max(frame)));
            self.structure = Some(structure);
            self.active = prior.active.unwrap_or_default();
            self.active_sequence = None;
        }
        let dd = descriptor::parse(raw, self.structure.as_ref())?;
        // Fixed source parses the descriptor using the prior structure before a
        // >30s optional timeout restart. A new structure is still required to resume.
        let mut restarted = false;
        if restart_enabled
            && self
                .last_at
                .is_some_and(|last| now.saturating_duration_since(last) > Duration::from_secs(30))
        {
            self.restart();
            // Once the old templates are gone, even the next delta descriptor
            // cannot parse. Signal the receiver before the early returns below.
            *seed = dd.attached.is_none();
            restarted = true;
        }
        if restart_enabled {
            self.last_at = Some(now);
        }
        let mut frame = extend(dd.frame, self.highest);
        if restarted && self.highest.is_some_and(|old| frame < old) {
            frame = frame.saturating_add(65536);
        }
        self.highest = Some(self.highest.map_or(frame, |last| last.max(frame)));
        if frame < self.changed_at {
            return None;
        }
        let intact = self.integrity.add(sequence, frame, &dd);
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
        let structure = self.structure.clone()?;
        let mut active_targets_updated = updated || pending.is_some();
        if let Some(active) = dd.active
            && self.active_sequence.is_none_or(|old| sequence > old)
        {
            active_targets_updated |= self.active != active;
            self.active = active;
            self.active_sequence = Some(sequence);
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
            let parsed = rx.parse_with_recovery(packet, 2, now, enabled, &mut seed);
            assert_eq!(seed, expected);
            assert_eq!(parsed.is_none(), expected);
            if seed {
                assert!(rx.parse_with_recovery(&delta, 3, now, enabled, &mut seed).is_none());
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
