//! Data packet routing (signaling.md §7).

use super::*;
use crate::data::{DataSender, DataVerdict};
use crate::media_api::{DataKind, MediaCommand};

const CACHE_TTL: Duration = Duration::from_secs(10);
const CACHE_BYTES: usize = 100_000;

pub(super) struct ParticipantMessage<'a> {
    sender: &'a ParticipantSid,
    raw: Option<&'a [u8]>,
}

struct CachedPacket {
    at: Instant,
    sender: ParticipantSid,
    sequence: u32,
    payload: Vec<u8>,
    identities: Vec<Identity>,
    sids: Vec<ParticipantSid>,
}

/// Go TimeSizeCache evicts by size on insertion and by age on a separate room tick.
pub(super) struct ReliableCache {
    packets: VecDeque<CachedPacket>,
    bytes: usize,
    next_prune: Instant,
}

impl ReliableCache {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            packets: VecDeque::new(),
            bytes: 0,
            next_prune: now + CACHE_TTL,
        }
    }

    fn pop(&mut self) {
        if let Some(old) = self.packets.pop_front() {
            self.bytes -= old.payload.len();
        }
    }

    fn push(&mut self, packet: CachedPacket) {
        self.bytes += packet.payload.len();
        self.packets.push_back(packet);
        while self.bytes > CACHE_BYTES {
            self.pop();
        }
    }

    pub(super) fn prune(&mut self, now: Instant) -> Instant {
        if now >= self.next_prune {
            while self
                .packets
                .front()
                .is_some_and(|msg| now.saturating_duration_since(msg.at) > CACHE_TTL)
            {
                self.pop();
            }
            self.next_prune = next_room_tick(self.next_prune, now, CACHE_TTL);
        }
        self.next_prune
    }
}

impl Participant {
    pub(super) fn hold_server_message(&mut self, payload: std::borrow::Cow<'_, [u8]>) -> bool {
        // Count encoded bytes, including the envelope. Reject the whole
        // message on overflow and report drops once the replay finishes.
        if payload.len() > 100_000_usize.saturating_sub(self.joining_reliable_bytes) {
            self.joining_reliable_dropped = self.joining_reliable_dropped.saturating_add(1);
            return false;
        }
        self.joining_reliable_bytes += payload.len();
        self.joining_reliable.push_back(payload.into_owned());
        true
    }
}

impl Room {
    /// PerformRpc targets one participant and observes admission failures.
    /// RoomService.SendData broadcasts still ignore individual send errors.
    pub fn send_rpc_request(&mut self, to: ParticipantSid, payload: Vec<u8>) -> bool {
        let Some(p) = self.participants.get_mut(&to) else {
            return false;
        };
        if p.is_disconnected() {
            return false;
        }
        if !p.can_write_reliable && !p.joining_replay_in_progress {
            return p.hold_server_message(payload.into());
        }
        if !p.is_active() {
            return false;
        }
        self.media(MediaCommand::SendData {
            to,
            kind: DataKind::Reliable,
            payload,
        });
        true
    }

    #[cfg(test)]
    pub(super) fn data_received(
        &mut self,
        sid: &ParticipantSid,
        kind: DataKind,
        label: &str,
        payload: &[u8],
    ) {
        self.data_received_at(sid, kind, label, payload, Instant::now());
    }

    /// Inbound message from a participant's data channel.
    pub(super) fn data_received_at(
        &mut self,
        sid: &ParticipantSid,
        kind: DataKind,
        label: &str,
        payload: &[u8],
        now: Instant,
    ) {
        // Go counts each permitted detached data message before protobuf
        // decoding and replay suppression. A dropped/malformed application
        // payload is still traffic, while a denied/disconnected sender is not.
        if !self
            .participants
            .get(sid)
            .is_some_and(|p| !p.is_disconnected() && p.info.permission.can_publish_data)
        {
            return;
        }
        if label == "_data_track" {
            self.data_track_received(sid, payload);
            return;
        }
        self.data_bytes_in = self.data_bytes_in.wrapping_add(payload.len() as u64);
        self.data_packets_in = self.data_packets_in.wrapping_add(1);
        // A consumed RPC response or dropped payload still advances the reliable
        // stream. Replayed envelopes must not repeat adapter side effects.
        let envelope_sequence = if kind == DataKind::Reliable {
            self.data.reliable_sequence(label, payload)
        } else {
            0
        };
        if envelope_sequence > 0 {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if p.is_disconnected()
                || !p.info.permission.can_publish_data
                || envelope_sequence <= p.last_reliable_seq
            {
                return;
            }
            p.last_reliable_seq = envelope_sequence;
        }
        let verdict = {
            let Some(p) = self.participants.get(sid) else {
                return;
            };
            if p.is_disconnected() || !p.info.permission.can_publish_data {
                return;
            }
            let sender = DataSender {
                sid: &p.info.sid,
                identity: &p.info.identity,
                hidden: p.is_hidden(),
                kind: p.info.kind,
                is_agent: p.is_agent(),
            };
            self.data.inbound(&sender, kind, label, payload)
        };
        // Keep the original bytes for one-shot recipients. Other peers need
        // the adapter's wrapped user packet with the sender identity.
        let raw = (!matches!(label, "_reliable" | "_lossy")).then_some(payload);
        let DataVerdict::Forward {
            payload,
            destination_identities,
            destination_sids,
            sequence,
            nonce,
        } = verdict
        else {
            return;
        };

        if kind == DataKind::Reliable && sequence > 0 && envelope_sequence == 0 {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if sequence <= p.last_reliable_seq {
                return;
            }
            p.last_reliable_seq = sequence;
        }
        // Go Room.onDataMessage caches each accepted sequence before
        // BroadcastDataPacketForRoom deduplicates live fanout by nonce.
        if kind == DataKind::Reliable && sequence != 0 {
            self.reliable_cache.push(CachedPacket {
                at: now,
                sender: sid.clone(),
                sequence,
                payload: payload.clone(),
                identities: destination_identities.clone(),
                sids: destination_sids.clone(),
            });
        }
        if let Some(nonce) = nonce
            && !self.admit_nonce(&nonce)
        {
            return;
        }
        self.route_data(
            Some(ParticipantMessage { sender: sid, raw }),
            kind,
            payload,
            &destination_identities,
            &destination_sids,
            sequence,
        );
    }

    /// Deliver to every eligible participant except the sender.
    pub(super) fn route_data(
        &mut self,
        source: Option<ParticipantMessage<'_>>,
        kind: DataKind,
        payload: Vec<u8>,
        destination_identities: &[Identity],
        destination_sids: &[ParticipantSid],
        sequence: u32,
    ) {
        let sender = source.as_ref().map(|s| s.sender);
        let raw = source.and_then(|s| s.raw);
        let sequenced = sequence != 0;
        let targeted = !destination_identities.is_empty() || !destination_sids.is_empty();
        let recipients: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(s, p)| {
                if Some(*s) == sender || p.is_disconnected() {
                    return false;
                }
                if targeted
                    && !destination_identities.contains(&p.info.identity)
                    && !destination_sids.contains(&p.info.sid)
                {
                    return false;
                }
                // Only exact RELIABLE may enter the source joining lifecycle.
                p.is_active()
                    || (kind == DataKind::Reliable && (sequenced || !p.can_write_reliable))
            })
            .map(|(s, _)| s.clone())
            .collect();
        let n = recipients.len();
        let mut payload = Some(payload);
        let mut forwarded = Vec::new();
        for (i, to) in recipients.into_iter().enumerate() {
            if kind == DataKind::Reliable
                && sequenced
                && let Some(source) = sender
            {
                let p = self.participants.get_mut(&to).expect("captured recipient");
                if !p.can_write_reliable && !p.joining_replay_in_progress {
                    p.joining_first_sequences
                        .entry(source.clone())
                        .or_insert(sequence);
                    continue;
                }
            }
            if kind == DataKind::Reliable && !sequenced {
                let p = self.participants.get_mut(&to).expect("captured recipient");
                // Go SendDataMessageUnlabeled checks only ACTIVE on a one-shot
                // receiver. Its raw writer does not depend on reliable replay.
                if p.capabilities.one_shot
                    && let Some(bytes) = raw
                {
                    if p.is_active() {
                        forwarded.push(crate::media_api::DataWrite {
                            raw: true,
                            to,
                            kind,
                            payload: bytes.to_vec(),
                            expected_transport: Some(p.primary),
                        });
                    }
                    continue;
                }
                if !p.can_write_reliable && !p.joining_replay_in_progress {
                    // v1.14.1 `participant.go:4612-4616`: only a server-originated message may
                    // occupy the unsequenced join queue. A publisher's forward is attributed --
                    // `room.go:2380` passes `dp.GetParticipantSid()`, which `participant.go:2693`
                    // stamps from the connection -- so it is dropped here instead of spending the
                    // 100 KB budget the RoomService holds share.
                    if sender.is_some() {
                        continue;
                    }
                    let data = payload.as_ref().expect("remaining owned payload");
                    p.hold_server_message(data.as_slice().into());
                    continue;
                }
                if !p.is_active() {
                    continue;
                }
            }
            // The last recipient takes the buffer instead of a copy.
            let data = if i + 1 == n {
                payload.take().unwrap_or_default()
            } else {
                payload.clone().unwrap_or_default()
            };
            if sender.is_some() {
                forwarded.push(crate::media_api::DataWrite {
                    raw: false,
                    to,
                    kind,
                    payload: data,
                    expected_transport: None,
                });
            } else {
                self.media(MediaCommand::SendData {
                    to,
                    kind,
                    payload: data,
                });
            }
        }
        if let (Some(source), false) = (sender, forwarded.is_empty()) {
            self.media(MediaCommand::ForwardData {
                source: source.clone(),
                writes: forwarded,
            });
        }
    }
    pub(super) fn primary_transport_established(
        &mut self,
        sid: &ParticipantSid,
        transport: TransportId,
    ) {
        let pending = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if p.is_disconnected()
                || p.primary != transport
                || p.can_write_reliable
                || p.joining_replay_in_progress
            {
                return;
            }
            p.joining_replay_in_progress = true;
            p.joining_reliable_bytes = 0;
            // Routing and snapshotting run on the same room worker. Later arrivals
            // follow the replay command and the ingress sequence guard rejects retries.
            let first = std::mem::take(&mut p.joining_first_sequences);
            let mut replay = VecDeque::new();
            if !first.is_empty() {
                for msg in &self.reliable_cache.packets {
                    if first
                        .get(&msg.sender)
                        .is_some_and(|seq| msg.sequence >= *seq)
                        && ((msg.identities.is_empty() && msg.sids.is_empty())
                            || msg.identities.contains(&p.info.identity)
                            || msg.sids.contains(sid))
                    {
                        replay.push_back(msg.payload.clone());
                    }
                }
            }
            p.joining_unsequenced_replay_count = p.joining_reliable.len();
            replay.append(&mut p.joining_reliable);
            replay
        };
        let writes = pending
            .into_iter()
            .map(|payload| crate::media_api::DataWrite {
                raw: false,
                to: sid.clone(),
                kind: DataKind::Reliable,
                payload,
                expected_transport: Some(transport),
            })
            .collect();
        self.media(MediaCommand::ReplayJoiningReliable {
            participant: sid.clone(),
            transport,
            writes,
        });
    }

    pub(super) fn joining_reliable_replayed(
        &mut self,
        sid: &ParticipantSid,
        transport: TransportId,
    ) {
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        if p.primary != transport || p.is_disconnected() || !p.joining_replay_in_progress {
            return;
        }
        let dropped = std::mem::take(&mut p.joining_reliable_dropped);
        let replayed = std::mem::take(&mut p.joining_unsequenced_replay_count);
        if dropped != 0 {
            tracing::warn!(
                participant = %sid.0,
                numDropped = dropped,
                numReplayed = replayed,
                "dropped unsequenced reliable data messages while joining"
            );
        }
        p.joining_replay_in_progress = false;
        p.can_write_reliable = true;
    }

    /// The room-wide nonce gate that both the data-channel and the RoomService
    /// path share. Upstream applies it inside `BroadcastDataPacketForRoom`
    /// (room.go:2339-2341) and logs the suppression at info; the decision itself
    /// is [`dedup::UserPacketDeduper`], so an empty or non-16-byte nonce is not
    /// deduplicated rather than being special-cased by each caller.
    pub(super) fn admit_nonce(&mut self, nonce: &[u8]) -> bool {
        if !self.dedup.is_duplicate(nonce) {
            return true;
        }
        tracing::info!(nonce = %dedup::hex(nonce), "dropping duplicate data message");
        false
    }
}
