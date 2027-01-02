use std::collections::VecDeque;
use std::fmt;
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::rtp::vla::VideoLayersAllocation;
use crate::rtp_::{ExtensionValues, MediaTime, RtpHeader, SenderInfo, SeqNo, Ssrc};

use super::contiguity::Contiguity;
use super::contiguity_vp8::Vp8Contiguity;
use super::contiguity_vp9::Vp9Contiguity;
use super::{CodecDepacketizer, CodecExtra, Depacketizer, PacketError};

// Bound incomplete frames as well as complete frames waiting for reordering.
// 4,096 packets allow roughly 5 MB of payload at a typical 1,200-byte packet size.
const MAX_BUFFERED_PACKETS: usize = 4096;

#[derive(Clone, PartialEq, Eq)]
/// Holds metadata incoming RTP data.
pub struct RtpMeta {
    /// Actual VP9 spatial descriptor dependency, independent of optional timing.
    pub vp9_dependency: Option<(u8, bool)>,
    /// When this RTP packet was received.
    pub received: Instant,
    /// Media time translated from the RtpHeader time.
    pub time: MediaTime,
    /// Sequence number, extended from the RTPHeader.
    pub seq_no: SeqNo,
    /// The actual header.
    pub header: RtpHeader,
    /// Sender information from the most recent Sender Report(SR).
    ///
    /// If no Sender Report(SR) has been received this is [`None`].
    pub last_sender_info: Option<SenderInfo>,
}

#[derive(Clone)]
pub struct Depacketized {
    pub logical_rtp_bytes: usize,
    pub time: MediaTime,
    pub contiguous: bool,
    pub meta: Vec<RtpMeta>,
    pub data: Vec<u8>,
    pub codec_extra: CodecExtra,
}

impl Depacketized {
    pub fn first_network_time(&self) -> Instant {
        self.meta
            .iter()
            .map(|m| m.received)
            .min()
            .expect("a depacketized to consist of at least one packet")
    }

    pub fn first_sender_info(&self) -> Option<SenderInfo> {
        self.meta
            .iter()
            .min_by_key(|m| m.received)
            .map(|m| m.last_sender_info)
            .expect("a depacketized to consist of at least one packet")
    }

    pub fn seq_range(&self) -> RangeInclusive<SeqNo> {
        let first = self
            .meta
            .first()
            .expect("a depacketized to consist of at least one packet")
            .seq_no;
        let last = self
            .meta
            .last()
            .expect("a depacketized to consist of at least one packet")
            .seq_no;
        first..=last
    }

    pub fn start_of_talkspurt(&self) -> bool {
        self.meta
            .first()
            .expect("a depacketized to consist of at least one packet")
            .header
            .marker
    }

    pub fn ext_vals(&self) -> ExtensionValues {
        let last = &self
            .meta
            .last()
            .expect("depacketized video frame must contain a trailing packet")
            .header
            .ext_vals;

        let first = &self
            .meta
            .first()
            .expect("depacketized video frame must contain a leading packet")
            .header
            .ext_vals;

        // We use the extensions from the last packet because certain extensions, such as video
        // orientation, are only added on the last packet to save bytes.
        let mut merged = last.clone();
        if let Some(vp8) = first.user_values.get::<crate::media::Vp8Forwarding>() {
            merged.user_values.set(*vp8);
        }

        // str0m strictly attaches some fields to the first packet of a frame.
        if let Some(first_val) = &first.abs_capture_time {
            merged.abs_capture_time = Some(*first_val);
            merged.abs_capture_ntp = first.abs_capture_ntp;
        }

        if let Some(first_val) = first.user_values.get_arc::<VideoLayersAllocation>() {
            merged.user_values.set_arc(first_val);
        }

        let packets: Vec<_> = self
            .meta
            .iter()
            .filter_map(|packet| {
                let values = &packet.header.ext_vals.user_values;
                (!values.is_empty()).then(|| values.clone())
            })
            .collect();
        if !packets.is_empty() {
            merged
                .user_values
                .set(crate::rtp_::FrameUserExtensions(packets));
        }

        merged
    }
}

#[derive(Debug)]
struct Entry {
    meta: RtpMeta,
    data: Arc<[u8]>,
    offset: usize,
    head: bool,
    tail: bool,
    opus_outage_primary: bool,
    logical_rtp_bytes: usize,
}

impl Entry {
    fn remaining(&self) -> &[u8] {
        &self.data[self.offset..]
    }
}

#[derive(Debug, Clone, Copy)]
enum LastProcessed {
    /// The cutoff advanced without a frame timeout, including depacketization errors.
    Advanced(SeqNo),
    /// An incomplete frame expired; the next emitted frame has a discontinuity.
    Expired(SeqNo),
}

impl LastProcessed {
    fn seq_no(self) -> SeqNo {
        match self {
            Self::Advanced(seq_no) | Self::Expired(seq_no) => seq_no,
        }
    }

    fn with_seq_no(self, seq_no: SeqNo) -> Self {
        match self {
            Self::Advanced(_) => Self::Advanced(seq_no),
            Self::Expired(_) => Self::Expired(seq_no),
        }
    }
}

#[derive(Debug)]
pub struct DepacketizingBuffer {
    pub(crate) receive_source: Option<(u32, u64)>,
    hold_back: usize,
    depack: CodecDepacketizer,
    queue: VecDeque<Entry>,
    // Segment indices are relative to the queue at the last rebuild.
    segments: VecDeque<(usize, usize, Instant)>,
    segments_dirty: bool,
    segments_offset: usize,
    #[cfg(test)]
    segment_rebuilds: usize,
    last_processed: Option<LastProcessed>,
    max_time: Option<MediaTime>,
    depack_cache: Option<(Range<usize>, Depacketized)>,
    contiguity: Contiguity,
    opus_outage_resume: Option<OpusOutageResume>,
}

#[derive(Debug, Default)]
struct OpusOutageResume {
    last: Option<OpusProgress>,
}

#[derive(Debug)]
struct OpusProgress {
    source: Ssrc,
    sequence: SeqNo,
    time: MediaTime,
    received: Instant,
}

impl DepacketizingBuffer {
    pub(crate) fn new(depack: CodecDepacketizer, hold_back: usize) -> Self {
        let contiguity = match depack {
            CodecDepacketizer::Vp8(_) => Contiguity::Vp8(Vp8Contiguity::new()),
            CodecDepacketizer::Vp9(_) => Contiguity::Vp9(Vp9Contiguity::new()),
            CodecDepacketizer::H264(_)
            | CodecDepacketizer::H265(_)
            | CodecDepacketizer::H266(_)
            | CodecDepacketizer::Av1(_)
            | CodecDepacketizer::Boxed(_)
            | CodecDepacketizer::Opus(_)
            | CodecDepacketizer::ComfortNoise(_)
            | CodecDepacketizer::Tele(_)
            | CodecDepacketizer::G711(_)
            | CodecDepacketizer::Null(_) => Contiguity::None,
        };

        DepacketizingBuffer {
            receive_source: None,
            hold_back,
            depack,
            queue: VecDeque::new(),
            segments: VecDeque::new(),
            segments_dirty: false,
            segments_offset: 0,
            #[cfg(test)]
            segment_rebuilds: 0,
            last_processed: None,
            max_time: None,
            depack_cache: None,
            contiguity,
            opus_outage_resume: None,
        }
    }

    pub fn push(&mut self, meta: RtpMeta, data: impl Into<Arc<[u8]>>) {
        self.push_media(meta, data, false, 0);
    }

    pub(crate) fn push_media(
        &mut self,
        meta: RtpMeta,
        data: impl Into<Arc<[u8]>>,
        opus_outage_primary: bool,
        logical_rtp_bytes: usize,
    ) {
        let opus_outage_primary =
            opus_outage_primary && matches!(self.depack, CodecDepacketizer::Opus(_));
        if opus_outage_primary {
            self.opus_outage_resume.get_or_insert_with(Default::default);
        }
        self.push_entry(
            meta,
            data.into(),
            None,
            opus_outage_primary,
            logical_rtp_bytes,
        );
    }

    pub(crate) fn push_padding(&mut self, mut meta: RtpMeta) {
        // A synthetic sequence placeholder for another payload type is not
        // an original packet forwarded by this assembled frame.
        meta.header
            .ext_vals
            .user_values
            .set(crate::media::ForwardingPacketMeta(None));
        self.push_entry(meta, Arc::from([]), Some((false, false)), false, 0);
    }

    fn push_entry(
        &mut self,
        meta: RtpMeta,
        data: Arc<[u8]>,
        partition: Option<(bool, bool)>,
        opus_outage_primary: bool,
        logical_rtp_bytes: usize,
    ) {
        // We're not emitting frames in the wrong order. If we receive
        // packets that are before the last emitted, we drop.
        //
        // As a special case, per popular demand, if hold_back is 0, we do emit
        // out of order packets.
        if let Some(last) = self.last_processed.map(LastProcessed::seq_no) {
            if meta.seq_no <= last && self.hold_back > 0 {
                trace!("Drop before emitted: {} <= {}", meta.seq_no, last);
                return;
            }
        }

        // Record that latest seen max time (used for extending time to u64).
        self.max_time = Some(if let Some(m) = self.max_time {
            m.max(meta.time)
        } else {
            meta.time
        });

        match self
            .queue
            .binary_search_by_key(&meta.seq_no, |r| r.meta.seq_no)
        {
            Ok(_) => {
                // exact same seq_no found. ignore
                trace!("Drop exactly same packet: {}", meta.seq_no);
            }
            Err(mut i) => {
                if self.queue.len() == MAX_BUFFERED_PACKETS {
                    if i == 0 {
                        // This packet is older than everything we can retain.
                        return;
                    }
                    self.queue.pop_front();
                    self.depack_cache = None;
                    i -= 1;
                }

                let (head, tail) = partition.unwrap_or_else(|| {
                    // VP8 sets S at each partition boundary. Only partition zero
                    // can start a frame, even if a later partition arrives first.
                    let head = self.depack.is_partition_head(data.as_ref())
                        && (!matches!(self.depack, CodecDepacketizer::Vp8(_))
                            || data.first().is_some_and(|b| b & 0x07 == 0));
                    (
                        head,
                        self.depack
                            .is_partition_tail(meta.header.marker, data.as_ref()),
                    )
                });

                // i is insertion point to maintain order
                let entry = Entry {
                    meta,
                    data,
                    offset: 0,
                    head,
                    tail,
                    opus_outage_primary,
                    logical_rtp_bytes,
                };
                self.queue.insert(i, entry);
                self.segments_dirty = true;

                // The depack cache is keyed by queue index. Inserting at or before the cached
                // segment shifts it, so the cache would answer for the wrong packets.
                if let Some((range, _)) = &self.depack_cache {
                    if i <= range.end {
                        self.depack_cache = None;
                    }
                }
            }
        }
    }

    pub fn pop(
        &mut self,
        now: Instant,
        reordering_timeout: Option<Duration>,
    ) -> Option<Result<Depacketized, PacketError>> {
        loop {
            let queued = self.queue.len();
            let result = self.pop_frame(now, reordering_timeout);
            if result.is_some() || reordering_timeout.is_none() || self.queue.len() == queued {
                return result;
            }
            // A discarded frame must not leave later frames waiting for new input.
        }
    }

    fn pop_frame(
        &mut self,
        now: Instant,
        reordering_timeout: Option<Duration>,
    ) -> Option<Result<Depacketized, PacketError>> {
        self.update_segments();
        self.skip_to_blocked_keyframe();

        if reordering_timeout.is_some() {
            if let Some((end, first_received)) = self.first_incomplete_frame() {
                if self.timeout_allows_progress(now, first_received, reordering_timeout) {
                    let last = self.queue[end - 1].meta.seq_no;
                    self.queue.drain(0..end);
                    self.segments_dirty = true;
                    self.depack_cache = None;
                    self.last_processed = Some(LastProcessed::Expired(last));
                }
                return None;
            }
        }

        if self.segments.is_empty() {
            self.discard_old_padding();
            return None;
        }

        // println!(
        //     "{:?} {:?}",
        //     self.queue.iter().map(|e| e.meta.seq_no).collect::<Vec<_>>(),
        //     self.segments
        // );

        let (start, stop, first_received) = self.first_segment().expect("segment exists");

        // A timestamp change can delimit a frame without a tail marker. Keep
        // that fallback for count-only mode, but with a timeout the oldest
        // frame must expire before any later frame is considered.
        if reordering_timeout.is_some() && !self.queue[stop].tail {
            if self.timeout_allows_progress(now, first_received, reordering_timeout) {
                let last = self.queue[stop].meta.seq_no;
                self.consume_segment(stop);
                self.last_processed = Some(LastProcessed::Expired(last));
            }
            return None;
        }

        let seq = {
            let last = self.queue.get(stop).expect("entry for stop index");
            last.meta.seq_no
        };

        // depack ahead, even if we may not emit right away
        let mut dep = match self.depacketize(start, stop, seq) {
            Ok(d) => d,
            Err(e) => {
                // this segment cannot be decoded correctly
                // remove from the queue and return the error
                self.last_processed = Some(LastProcessed::Advanced(seq));
                self.consume_segment(stop);
                return Some(Err(e));
            }
        };

        // If we have contiguity of seq numbers we emit right away,
        // Otherwise, we wait for retransmissions up to `hold_back` frames
        // and re-evaluate contiguity based on codec specific information

        let more_than_hold_back = self.segments.len() >= self.hold_back;
        let expired = matches!(self.last_processed, Some(LastProcessed::Expired(_)));
        let contiguous_seq = !expired && self.is_following_last(start);
        // A keyframe is independently decodable: never hold it back waiting for
        // retransmission of earlier packets (see skip_to_blocked_keyframe).
        let independent = codec_extra_is_keyframe(&dep.codec_extra);
        let wait_for_contiguity = !contiguous_seq
            && !independent
            && !more_than_hold_back
            && !self.can_resume_opus_after_outage(start, reordering_timeout)
            && !self.timeout_allows_progress(now, first_received, reordering_timeout);

        if wait_for_contiguity {
            // if we are not sending, cache the depacked
            self.depack_cache = Some((start..stop, dep));
            self.discard_old_padding();
            return None;
        }

        let (can_emit, contiguous_codec) = self.contiguity.check(&dep.codec_extra, contiguous_seq);
        dep.contiguous = contiguous_codec && !expired;

        let last = self
            .queue
            .get(stop)
            .expect("entry for stop index")
            .meta
            .seq_no;

        // Keep the same RTP entry until every packed report has been emitted. The next pop
        // depacketizes its remaining bytes, so sequence ordering and duplicate checks stay intact.
        let is_tele = matches!(self.depack, CodecDepacketizer::Tele(_));
        let has_more_reports = self.queue[start].remaining().len() > 4;
        if can_emit && is_tele && has_more_reports {
            self.retain_tele_reports(start, &dep);
            return Some(Ok(dep));
        }

        // We're not going to emit frames in the incorrect order, there's no point in keeping
        // stuff before the emitted range.
        let opus_outage_primary = self.queue[stop].opus_outage_primary;
        self.consume_segment(stop);

        if !can_emit {
            return None;
        }

        self.last_processed = Some(LastProcessed::Advanced(last));
        if let Some(recovery) = &mut self.opus_outage_resume {
            recovery.last = opus_outage_primary.then(|| {
                let packet = dep.meta.last().expect("complete Opus packet");
                OpusProgress {
                    source: packet.header.ssrc,
                    sequence: packet.seq_no,
                    time: packet.time,
                    received: packet.received,
                }
            });
        }

        Some(Ok(dep))
    }

    fn can_resume_opus_after_outage(&self, start: usize, timeout: Option<Duration>) -> bool {
        let Some(last) = self
            .opus_outage_resume
            .as_ref()
            .and_then(|state| state.last.as_ref())
        else {
            return false;
        };
        let Some(timeout) = timeout.filter(|timeout| !timeout.is_zero()) else {
            return false;
        };
        let entry = &self.queue[start];
        let packet = &entry.meta;
        let missing = (*packet.seq_no)
            .saturating_sub(*last.sequence)
            .saturating_sub(1);
        if !entry.opus_outage_primary
            || packet.header.ssrc != last.source
            || missing < self.hold_back as u64
        {
            return false;
        }
        // A jump in only the sequence number or source timestamp can be a
        // restart rather than an outage. Both clocks must advance beyond the
        // configured reordering window and agree within one repair deadline.
        let horizon = timeout.saturating_mul(u32::try_from(self.hold_back).unwrap_or(u32::MAX));
        let receive_gap = packet.received.saturating_duration_since(last.received);
        let source_gap = Duration::from_micros(packet.time.saturating_sub(last.time).as_micros());
        receive_gap >= horizon
            && source_gap >= horizon
            && receive_gap.abs_diff(source_gap) <= timeout
    }

    /// Fixed LiveKit (Go) forwards packets as they arrive, so after an upstream gap a
    /// subscriber decodes the next keyframe as soon as it arrives. This frame-based buffer
    /// would instead hold that keyframe behind older frames still waiting for retransmission,
    /// up to `hold_back` frames or the reordering timeout (30 frames / 2 s by default), which
    /// delays recovery after a publisher outage by up to seconds. When the head of the queue is
    /// blocked — an incomplete frame or a sequence gap before the first complete frame — and a
    /// later complete frame is a VP8/VP9 keyframe, drop everything before that keyframe. Frames
    /// before a keyframe cannot change what the decoder shows after it.
    fn skip_to_blocked_keyframe(&mut self) {
        let Some((first_start, _, _)) = self.first_segment() else {
            return;
        };
        let expired = matches!(self.last_processed, Some(LastProcessed::Expired(_)));
        let blocked = self.first_incomplete_frame().is_some()
            || expired
            || !self.is_following_last(first_start);
        if !blocked {
            return;
        }
        let starts: Vec<usize> = self
            .segments
            .iter()
            .map(|&(start, _, _)| start - self.segments_offset)
            .collect();
        let Some(&keyframe) = starts
            .iter()
            .find(|&&start| start > 0 && self.segment_starts_keyframe(start))
        else {
            return;
        };
        let last = self.queue[keyframe - 1].meta.seq_no;
        self.queue.drain(0..keyframe);
        self.segments_dirty = true;
        self.depack_cache = None;
        self.last_processed = Some(LastProcessed::Expired(last));
        self.update_segments();
    }

    /// Whether the complete frame starting at queue index `start` is a VP8/VP9 keyframe.
    /// Probed from its first packet with a fresh depacketizer, so the stream's own
    /// depacketizer state is untouched. Other codecs are never treated as skippable.
    fn segment_starts_keyframe(&self, start: usize) -> bool {
        let packet = self.queue[start].remaining();
        let mut extra = CodecExtra::None;
        let mut out = Vec::new();
        let probed = match &self.depack {
            CodecDepacketizer::Vp8(_) => {
                super::Vp8Depacketizer::default().depacketize(packet, &mut out, &mut extra)
            }
            CodecDepacketizer::Vp9(_) => {
                super::Vp9Depacketizer::default().depacketize(packet, &mut out, &mut extra)
            }
            _ => return false,
        };
        probed.is_ok() && codec_extra_is_keyframe(&extra)
    }

    fn retain_tele_reports(&mut self, start: usize, dep: &Depacketized) {
        let duration = u16::from_be_bytes([dep.data[2], dep.data[3]]);
        let entry = self.queue.get_mut(start).expect("telephone packet exists");
        entry.offset += 4;
        entry.meta.time = MediaTime::new(
            entry.meta.time.numer().wrapping_add(u64::from(duration)),
            entry.meta.time.frequency(),
        );
        entry.meta.header.marker = false;
        // Packed telephone reports are split from one original RTP packet.
        // The first emitted report already owns its one timing observation.
        entry
            .meta
            .header
            .ext_vals
            .user_values
            .set(crate::media::ForwardingPacketMeta(None));
        self.segments_dirty = true;
        self.depack_cache = None;
    }

    pub(crate) fn poll_timeout(&mut self, reordering_timeout: Option<Duration>) -> Option<Instant> {
        let timeout = reordering_timeout?;
        self.update_segments();

        if let Some((_, first_received)) = self.first_incomplete_frame() {
            return first_received.checked_add(timeout);
        }

        let (start, stop, first_received) = self.first_segment()?;

        if !self.queue[stop].tail {
            return first_received.checked_add(timeout);
        }

        let contiguous_seq = !matches!(self.last_processed, Some(LastProcessed::Expired(_)))
            && self.is_following_last(start);
        let more_than_hold_back = self.segments.len() >= self.hold_back;
        if contiguous_seq || more_than_hold_back {
            return None;
        }

        // No representable input time can reach a deadline beyond Instant's range.
        first_received.checked_add(timeout)
    }

    fn discard_old_padding(&mut self) {
        let original_len = self.queue.len();
        let is_padding = |entry: &Entry| entry.data.is_empty() && !entry.head && !entry.tail;

        if let Some(processed) = self.last_processed {
            let mut last = processed.seq_no();
            while self.queue.len() > self.hold_back {
                let entry = self.queue.front().expect("queue exceeds hold back");
                if !is_padding(entry) {
                    break;
                }

                if last.is_next(entry.meta.seq_no) {
                    last = entry.meta.seq_no;
                }
                self.queue.pop_front();
            }

            self.last_processed = Some(processed.with_seq_no(last));
        }

        // An incomplete frame can remain at the front while another payload type
        // contributes synthetic padding indefinitely. Keep the frame, but retain
        // only the newest padding needed for the reordering window. Padding removed
        // from behind media cannot advance last_processed across that media.
        let mut excess_padding = self
            .queue
            .iter()
            .filter(|entry| is_padding(entry))
            .count()
            .saturating_sub(self.hold_back);
        self.queue.retain(|entry| {
            if excess_padding > 0 && is_padding(entry) {
                excess_padding -= 1;
                false
            } else {
                true
            }
        });

        if self.queue.len() != original_len {
            self.segments_dirty = true;
            self.depack_cache = None;
        }
    }

    fn timeout_allows_progress(
        &self,
        now: Instant,
        first_received: Instant,
        reordering_timeout: Option<Duration>,
    ) -> bool {
        let Some(timeout) = reordering_timeout else {
            return false;
        };

        now.checked_duration_since(first_received)
            .is_some_and(|age| age >= timeout)
    }

    fn depacketize(
        &mut self,
        start: usize,
        stop: usize,
        _seq: SeqNo,
    ) -> Result<Depacketized, PacketError> {
        if let Some(cached) = self.depack_cache.take() {
            if cached.0 == (start..stop) {
                trace!("depack cache hit for segment start {}", start);
                return Ok(cached.1);
            }
        }

        let packets_size = self
            .queue
            .range(start..=stop)
            .map(|p| p.remaining().len())
            .sum();
        let mut data = self
            .depack
            .out_size_hint(packets_size)
            .map(Vec::with_capacity)
            .unwrap_or_else(Vec::new);
        let mut codec_extra = CodecExtra::None;

        let time = self.queue.get(start).expect("first index exist").meta.time;
        let mut meta = Vec::with_capacity(stop - start + 1);
        let mut logical_rtp_bytes = 0usize;

        let mut picture_bounds = [0; 2];
        let mut wire_picture = None;
        let mut vp8_head: Option<crate::media::Vp8Forwarding> = None;
        let mut fragments = (start != stop && matches!(self.depack, CodecDepacketizer::Vp8(_)))
            .then(|| Vec::with_capacity(stop - start + 1));
        // A single plain NAL already round-trips without retaining a copy.
        let head = self.queue[start].remaining().first().copied().unwrap_or_default();
        let donl = matches!(&self.depack, CodecDepacketizer::H265(p) if p.uses_donl());
        let preserve = match self.depack {
            CodecDepacketizer::H264(_) => start != stop || head & 31 >= 24,
            CodecDepacketizer::H265(_) => donl || start != stop || (head >> 1) & 63 >= 48,
            _ => false,
        };
        let mut h26x_parts = preserve.then(|| Vec::with_capacity(stop - start + 1));
        let mut vp9_keys = 0u8;
        let mut vp9_parts = (start != stop && matches!(self.depack, CodecDepacketizer::Vp9(_)))
            .then(|| Vec::with_capacity(stop - start + 1));
        for entry in self.queue.range_mut(start..=stop) {
            let offset = data.len();
            self.depack
                .depacketize(entry.remaining(), &mut data, &mut codec_extra)?;
            logical_rtp_bytes = logical_rtp_bytes.saturating_add(entry.logical_rtp_bytes);
            if let Some(parts) = &mut h26x_parts {
                parts.push(crate::media::H26xFragment {
                    key_frame: entry.meta.header.ext_vals.user_values.get::<crate::FecKeyFrame>().is_some(),
                    payload: if entry.offset == 0 {
                        entry.data.clone()
                    } else {
                        entry.remaining().into()
                    },
                    received: entry.meta.received,
                    capture: crate::media::CaptureStamp::read(&entry.meta.header.ext_vals),
                    marker: entry.meta.header.marker,
                });
            }
            let mut packet_meta = entry.meta.clone();
            // Read the descriptor state just parsed for this packet, before
            // the next packet can replace it or the frame merges layers.
            if let CodecDepacketizer::Vp8(vp8) = &self.depack {
                let hint = crate::media::Vp8Forwarding {
                    discardable: vp8.n != 0,
                    picture_id: (vp8.i != 0)
                        .then_some(vp8.extended_pid.unwrap_or_default() as u16 & 0x7fff),
                    tl0: (vp8.l != 0).then_some(vp8.tl0_pic_idx),
                    temporal: (vp8.t != 0).then_some((vp8.tid, vp8.y != 0)),
                    key_index: (vp8.k != 0).then_some(vp8.key_idx),
                };
                if vp8.i != 0 && vp8_head.is_none_or(|head| head.picture_id.is_none()) {
                    let wide = entry.remaining()[2] & 0x80 != 0;
                    if hint.picture_id != Some(vp8.picture_id) || wide != (vp8.picture_id > 127) {
                        wire_picture = Some(crate::media::Vp8WirePicture(vp8.picture_id, wide));
                    }
                }
                // Translate each counter once per picture, even if its first
                // occurrence is on a later packet. Presence stays per packet.
                if let Some(head) = &mut vp8_head {
                    head.picture_id = head.picture_id.or(hint.picture_id);
                    head.tl0 = head.tl0.or(hint.tl0);
                    head.key_index = head.key_index.or(hint.key_index);
                } else {
                    vp8_head = Some(hint);
                }
                // A single packet normally needs no fragment layout. Keep one
                // for implicit picture epochs or bits the merged hint cannot carry.
                if meta.is_empty() || meta.len() == stop - start {
                    let id = if vp8.i == 0 {
                        vp8.implicit_picture_id()
                    } else {
                        vp8.extended_pid.unwrap_or_default()
                    };
                    if meta.is_empty() {
                        picture_bounds[0] = id;
                    }
                    picture_bounds[1] = id;
                    if fragments.is_none()
                        && ((vp8.i == 0 && id != 0)
                            || entry.remaining().first().is_some_and(|b| b & 0x48 != 0))
                    {
                        fragments = Some(Vec::with_capacity(1));
                    }
                }
                if let (Some(parts), Some(&descriptor)) = (&mut fragments, entry.remaining().first()) {
                    parts.push(crate::media::Vp8Fragment {
                        capture: crate::media::CaptureStamp::read(&entry.meta.header.ext_vals),
                        received: Some(entry.meta.received),
                        end: data.len(),
                        descriptor,
                        fields: (vp8.i << 7) | (vp8.l << 6) | (vp8.t << 5) | (vp8.k << 4),
                        temporal: hint.temporal,
                    });
                }
            }
            if let CodecDepacketizer::Vp9(vp9) = &self.depack {
                if vp9.l {
                    if vp9.b && super::vp9::detect_vp9_keyframe_bitstream(&data[offset..]) {
                        vp9_keys |= 1 << vp9.sid;
                    }
                    if let Some(parts) = &mut vp9_parts {
                        parts.push(crate::media::Vp9Fragment {
                            spatial: vp9.sid,
                            len: data.len() - offset,
                            received: entry.meta.received,
                            capture: crate::media::CaptureStamp::read(&entry.meta.header.ext_vals),
                        });
                    }
                    packet_meta.vp9_dependency = Some((vp9.sid, vp9.d));
                    packet_meta
                        .header
                        .ext_vals
                        .user_values
                        .set(crate::media::Vp9PacketInfo {
                            marker: entry.meta.header.marker,
                            spatial: vp9.sid,
                            flexible: vp9.f,
                            predicted: vp9.p,
                            picture_id: vp9.picture_id,
                            picture_bits: if vp9.i {
                                if entry.remaining().get(1).is_some_and(|b| b & 0x80 != 0) {
                                    15
                                } else {
                                    7
                                }
                            } else {
                                0
                            },
                            reference_diffs: vp9.pdiff,
                            switching_up: vp9.u,
                            beginning: vp9.b,
                            ending: vp9.e,
                        });
                    if let Some(mut timing) = packet_meta
                        .header
                        .ext_vals
                        .user_values
                        .get::<crate::media::ForwardingPacketMeta>()
                        .and_then(|value| value.0)
                    {
                        timing.spatial = Some(vp9.sid);
                        timing.temporal = Some(vp9.tid);
                        packet_meta
                            .header
                            .ext_vals
                            .user_values
                            .set(crate::media::ForwardingPacketMeta(Some(timing)));
                    }
                }
            }
            meta.push(packet_meta);
        }
        if vp9_keys != 0 && let Some(last) = meta.last_mut() {
            last.header.ext_vals.user_values.set(crate::media::Vp9KeyLayers(vp9_keys));
        }
        if let Some(parts) = vp9_parts.filter(|p| p.len() == meta.len())
            && let Some(last) = meta.last_mut()
        {
            last.header.ext_vals.user_values.set(crate::media::Vp9Fragments(parts.into()));
        }
        if let (Some(head), Some(first)) = (vp8_head, meta.first_mut()) {
            first.header.ext_vals.user_values.set(head);
        }
        if let (Some(wire), Some(last)) = (wire_picture, meta.last_mut()) {
            last.header.ext_vals.user_values.set(wire);
        }
        if let (Some(parts), Some(last)) = (h26x_parts, meta.last_mut()) {
            last.header.ext_vals.user_values.set(crate::media::H26xFragments { packets: parts.into(), donl });
        }
        if let (Some(parts), Some(last)) = (fragments, meta.last_mut()) {
            last.header.ext_vals.user_values.set(crate::media::Vp8Fragments(parts.into(), picture_bounds));
        }

        Ok(Depacketized {
            logical_rtp_bytes,
            time,
            contiguous: true, // the caller taking ownership will modify this accordingly
            meta,
            data,
            codec_extra,
        })
    }

    fn first_segment(&self) -> Option<(usize, usize, Instant)> {
        self.segments.front().map(|&(start, stop, received)| {
            (
                start - self.segments_offset,
                stop - self.segments_offset,
                received,
            )
        })
    }

    /// The oldest received frame that has no complete segment yet. Its end is
    /// exclusive, so later frames remain queued when it expires.
    fn first_incomplete_frame(&self) -> Option<(usize, Instant)> {
        let first_media = self
            .queue
            .iter()
            .position(|entry| !entry.data.is_empty() || entry.head || entry.tail)?;
        let next_complete = self
            .first_segment()
            .map(|(start, _, _)| start)
            .unwrap_or(self.queue.len());
        if first_media >= next_complete {
            return None;
        }

        let time = self.queue[first_media].meta.time;
        let end = (first_media + 1..next_complete)
            .find(|&index| self.queue[index].meta.time != time)
            .unwrap_or(next_complete);
        let first_received = self
            .queue
            .range(first_media..end)
            .map(|entry| entry.meta.received)
            .min()?;
        Some((end, first_received))
    }

    fn consume_segment(&mut self, stop: usize) {
        // Removing the first segment leaves later boundaries intact. Advance the
        // index origin instead of rescanning packets or shifting every segment.
        self.queue.drain(0..=stop);
        self.segments.pop_front();
        self.segments_offset += stop + 1;
    }

    fn update_segments(&mut self) {
        if !self.segments_dirty {
            return;
        }
        self.segments_dirty = false;
        self.segments_offset = 0;
        #[cfg(test)]
        {
            self.segment_rebuilds += 1;
        }
        self.segments.clear();

        #[derive(Clone, Copy)]
        struct Start {
            index: i64,
            time: MediaTime,
            offset: i64,
            first_received: Instant,
        }

        let mut start: Option<Start> = None;

        for (index, entry) in self.queue.iter().enumerate() {
            let index = index as i64;
            let iseq = *entry.meta.seq_no as i64;
            let expected_seq = start.map(|s| s.offset.saturating_add(index));

            let is_expected_seq = expected_seq == Some(iseq);
            let is_same_timestamp = start.map(|s| s.time) == Some(entry.meta.time);
            let is_defacto_tail = is_expected_seq && !is_same_timestamp;

            if start.is_some() && is_defacto_tail {
                // We found a segment that ended because the timestamp changed without
                // a gap in the sequence number. The marker bit in the RTP packet is
                // just indicative, this is the robust fallback.
                let s = start.unwrap();
                let segment = (s.index as usize, index as usize - 1, s.first_received);
                self.segments.push_back(segment);
                start = None;
            }

            if start.is_some() && (!is_expected_seq || !is_same_timestamp) {
                // Not contiguous. Start looking again.
                start = None;
            }

            // Each segment can have multiple is_partition_head() == true, record the first.
            if start.is_none() && entry.head {
                start = Some(Start {
                    index,
                    time: entry.meta.time,
                    offset: iseq.saturating_sub(index),
                    first_received: entry.meta.received,
                });
            }

            if let Some(s) = start.as_mut() {
                s.first_received = s.first_received.min(entry.meta.received);
            }

            if start.is_some() && entry.tail {
                // We found a contiguous sequence of packets ending with something from
                // the packet (like the RTP marker bit) indicating it's the tail.
                let s = start.unwrap();
                let segment = (s.index as usize, index as usize, s.first_received);
                self.segments.push_back(segment);
                start = None;
            }
        }
    }

    fn is_following_last(&self, start: usize) -> bool {
        let Some(last) = self.last_processed.map(LastProcessed::seq_no) else {
            // First time we emit something.
            return true;
        };

        // track sequence numbers are sequential
        let mut seq = last;

        // Expect all entries before start to be padding.
        for entry in self.queue.range(0..start) {
            if !seq.is_next(entry.meta.seq_no) {
                // Not a sequence
                return false;
            }
            // for next loop round.
            seq = entry.meta.seq_no;

            let is_padding = entry.data.is_empty() && !entry.head && !entry.tail;
            if !is_padding {
                return false;
            }
        }

        let start_entry = self.queue.get(start).expect("entry for start index");

        seq.is_next(start_entry.meta.seq_no)
    }
}

impl fmt::Debug for RtpMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RtpMeta")
            .field("received", &self.received)
            .field("time", &self.time)
            .field("seq_no", &self.seq_no)
            .field("header", &self.header)
            .finish()
    }
}

impl fmt::Debug for Depacketized {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Depacketized")
            .field("time", &self.time)
            .field("meta", &self.meta)
            .field("data", &self.data.len())
            .finish()
    }
}

#[cfg(test)]
mod test {
    use std::time::{Duration, Instant, SystemTime};

    use super::*;
    use crate::packet::vp9::Vp9Depacketizer;
    use crate::rtp::UserExtensionValues;
    use crate::rtp_::{AbsCaptureTime, Frequency, MediaTime, Pt, Ssrc, VideoOrientation};

    fn bounded_queue_meta(seq: u64) -> RtpMeta {
        RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader::default(),
        }
    }

    #[test]
    fn incomplete_frames_cannot_grow_queue_forever() {
        for hold_back in [0, 3] {
            let mut buf =
                DepacketizingBuffer::new(CodecDepacketizer::Vp8(Default::default()), hold_back);
            for i in 0..MAX_BUFFERED_PACKETS * 2 {
                // Frame heads with gaps and no tails never form a complete segment.
                buf.push(bounded_queue_meta((i * 2) as u64), [0x10, 0]);
                assert!(buf.pop(Instant::now(), None).is_none());
            }
            assert!(buf.queue.len() <= MAX_BUFFERED_PACKETS);

            // A new complete keyframe must still get through after the overflow.
            let seq = (MAX_BUFFERED_PACKETS * 4) as u64;
            let mut meta = bounded_queue_meta(seq);
            meta.header.marker = true;
            buf.push(meta, [0x10, 0]);
            let frame = buf.pop(Instant::now(), None).unwrap().unwrap();
            assert_eq!(*frame.seq_range().start(), seq.into());
        }
    }

    #[test]
    fn queue_overflow_discards_cached_frame_and_preserves_gap() {
        let mut buf = DepacketizingBuffer::new(
            CodecDepacketizer::Boxed(Box::new(TestDepack)),
            MAX_BUFFERED_PACKETS,
        );
        buf.push(bounded_queue_meta(1), [1, 1, 9]);
        assert!(buf.pop(Instant::now(), None).unwrap().unwrap().contiguous);
        buf.push(bounded_queue_meta(3), [1, 3, 9]);
        assert!(buf.pop(Instant::now(), None).is_none());
        assert!(buf.depack_cache.is_some());

        // Fill without polling. Evict the cached frame when the queue overflows.
        for seq in 4..=MAX_BUFFERED_PACKETS as u64 + 3 {
            buf.push(bounded_queue_meta(seq), [1, 4, 9]);
        }
        assert_eq!(buf.queue.len(), MAX_BUFFERED_PACKETS);
        let frame = buf.pop(Instant::now(), None).unwrap().unwrap();
        assert_eq!(*frame.seq_range().start(), 4.into());
        assert_eq!(frame.data, [1, 4, 9]);
        assert!(!frame.contiguous);
    }

    #[test]
    fn full_queue_ignores_older_packets_and_duplicates() {
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        for seq in 2..=MAX_BUFFERED_PACKETS as u64 + 1 {
            buf.push(bounded_queue_meta(seq), [0]);
        }
        buf.push(bounded_queue_meta(1), [0]);
        buf.push(bounded_queue_meta(2), [0]);
        assert_eq!(buf.queue.len(), MAX_BUFFERED_PACKETS);
        assert_eq!(buf.queue.front().unwrap().meta.seq_no, 2.into());
        assert_eq!(
            buf.queue.back().unwrap().meta.seq_no,
            (MAX_BUFFERED_PACKETS as u64 + 1).into()
        );
    }

    #[test]
    fn telephone_event_reports_malformed_payloads_and_recovers() {
        let base = Instant::now();
        let report = [5, 0x8a, 0, 160];
        let packed = [report, report].concat();

        for len in [0, 1, 2, 3, 5, 6, 7] {
            let mut buf = DepacketizingBuffer::new(crate::format::Codec::Tele.into(), 0);
            buf.push(test_meta(base, 1, 1, 0), &packed[..len]);
            assert!(matches!(
                buf.pop(base, None),
                Some(Err(PacketError::InvalidTelephoneEvent(
                    "payload must contain one or more complete 4-byte reports"
                )))
            ));
            assert!(buf.queue.is_empty());
            assert!(buf.pop(base, None).is_none());

            let mut meta = test_meta(base, 2, 1, 0);
            meta.header.marker = true;
            buf.push(meta, &packed[..]);
            let original = Arc::clone(&buf.queue.front().unwrap().data);
            let first = buf.pop(base, None).unwrap().unwrap();
            assert_eq!(first.data, report);
            assert!(first.contiguous);
            assert!(first.start_of_talkspurt());
            let buffered = buf.queue.front().unwrap();
            assert!(Arc::ptr_eq(&buffered.data, &original));
            assert_eq!(buffered.offset, 4);
            let second = buf.pop(base, None).unwrap().unwrap();
            assert_eq!(second.data, report);
            assert_eq!(second.time.numer(), first.time.numer() + 160);
            assert!(!second.start_of_talkspurt());
            assert!(buf.pop(base, None).is_none());

            buf.push_padding(test_meta(base, 3, 2, 0));
            assert!(buf.pop(base, None).is_none());
            buf.push(test_meta(base, 4, 3, 0), report);
            let frame = buf.pop(base, None).unwrap().unwrap();
            assert_eq!(frame.data, report);
            assert!(frame.contiguous);
        }
    }

    #[test]
    fn end_on_marker() {
        test(&[
            //
            (1, 1, &[1], &[]),
            (2, 1, &[9], &[(1, &[1, 9])]),
        ])
    }

    #[test]
    fn late_packet_in_front_of_waiting_frame() {
        // Seq 3 is late. Seq 4 arrives first and waits for contiguity (it is depacketized ahead
        // and cached). When 3 then arrives it is inserted in front of 4, and both must come out
        // as themselves: 3 must not be emitted with 4's data.
        test_n(
            15,
            &[
                (1, 1, &[1, 1, 9], &[(1, &[1, 1, 9])]),
                (2, 2, &[1, 2, 9], &[(2, &[1, 2, 9])]),
                (4, 4, &[1, 4, 9], &[]),
                (3, 3, &[1, 3, 9], &[(3, &[1, 3, 9]), (4, &[1, 4, 9])]),
            ],
        )
    }

    #[test]
    fn frame_custom_extensions_retain_intermediate_packets_in_sequence_order() {
        let now = Instant::now();
        let time = MediaTime::new(100, Frequency::NINETY_KHZ);
        let meta = (0..3)
            .map(|index| {
                let mut header = RtpHeader::default();
                header.ext_vals.user_values.set(index as u32);
                RtpMeta {
                    vp9_dependency: None,
                    received: now,
                    time,
                    seq_no: SeqNo::from(index as u64 + 1),
                    header,
                    last_sender_info: None,
                }
            })
            .collect();
        let frame = Depacketized {
            logical_rtp_bytes: 0,
            time,
            contiguous: true,
            meta,
            data: vec![],
            codec_extra: CodecExtra::None,
        };
        let merged = frame.ext_vals();
        let packets = merged
            .user_values
            .get::<crate::rtp_::FrameUserExtensions>()
            .unwrap();
        assert_eq!(
            packets
                .0
                .iter()
                .map(|value| *value.get::<u32>().unwrap())
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn ext_vals_extracts_from_first_and_last_packet() {
        let first_time = Instant::now();
        let abs_capture_time = AbsCaptureTime {
            capture_time: SystemTime::UNIX_EPOCH + Duration::from_secs(1),
            clock_offset: None,
        };
        let mut vla = UserExtensionValues::default();
        vla.set(VideoLayersAllocation {
            current_simulcast_stream_index: 1,
            simulcast_streams: vec![],
        });

        let first_header = RtpHeader {
            version: 2,
            has_padding: false,
            has_extension: true,
            csrc_count: 0,
            marker: false,
            payload_type: Pt::new_with_value(98),
            sequence_number: 1,
            timestamp: 100,
            ssrc: Ssrc::from(42),
            csrc: [0; 15],
            ext_vals: ExtensionValues {
                abs_capture_time: Some(abs_capture_time),
                user_values: vla.clone(),
                ..Default::default()
            },
            header_len: 0,
        };

        let last_header = RtpHeader {
            ext_vals: ExtensionValues {
                video_orientation: Some(VideoOrientation::Deg90),
                ..Default::default()
            },
            ..first_header.clone()
        };

        let time_value = 100_u64;
        let dep = Depacketized {
            logical_rtp_bytes: 0,
            time: MediaTime::new(time_value, Frequency::new(90000).unwrap()),
            contiguous: true,
            meta: vec![
                RtpMeta {
                    vp9_dependency: None,
                    received: first_time,
                    time: MediaTime::new(time_value, Frequency::new(90000).unwrap()),
                    seq_no: SeqNo::from(1u64),
                    header: first_header,
                    last_sender_info: None,
                },
                RtpMeta {
                    vp9_dependency: None,
                    received: first_time + Duration::from_millis(1),
                    time: MediaTime::new(time_value, Frequency::new(90000).unwrap()),
                    seq_no: SeqNo::from(2u64),
                    header: last_header,
                    last_sender_info: None,
                },
            ],
            data: Vec::new(),
            codec_extra: CodecExtra::None,
        };

        let merged = dep.ext_vals();
        assert_eq!(
            merged.abs_capture_time.unwrap().capture_time,
            abs_capture_time.capture_time
        );
        assert_eq!(
            merged
                .user_values
                .get::<VideoLayersAllocation>()
                .unwrap()
                .current_simulcast_stream_index,
            vla.get::<VideoLayersAllocation>()
                .unwrap()
                .current_simulcast_stream_index,
        );
        assert_eq!(merged.video_orientation, Some(VideoOrientation::Deg90));
    }

    #[test]
    fn end_on_defacto() {
        test(&[
            (1, 1, &[1], &[]),
            (2, 1, &[2], &[]),
            (3, 2, &[3], &[(1, &[1, 2])]),
        ])
    }

    #[test]
    fn skip_padding() {
        test(&[
            (1, 1, &[1], &[]),
            (2, 1, &[9], &[(1, &[1, 9])]),
            (3, 1, &[], &[]), // padding!
            (4, 2, &[1], &[]),
            (5, 2, &[9], &[(2, &[1, 9])]),
        ])
    }

    #[test]
    fn gap_after_emit() {
        test(&[
            (1, 1, &[1], &[]),
            (2, 1, &[9], &[(1, &[1, 9])]),
            // gap
            (4, 2, &[1], &[]),
            (5, 2, &[9], &[]),
        ])
    }

    #[test]
    fn gap_after_padding() {
        test(&[
            (1, 1, &[1], &[]),
            (2, 1, &[9], &[(1, &[1, 9])]),
            (3, 1, &[], &[]), // padding!
            // gap
            (5, 2, &[1], &[]),
            (6, 2, &[9], &[]),
        ])
    }

    #[test]
    fn single_packets() {
        test(&[
            (1, 1, &[1, 9], &[(1, &[1, 9])]),
            (2, 2, &[1, 9], &[(2, &[1, 9])]),
            (3, 3, &[1, 9], &[(3, &[1, 9])]),
            (4, 4, &[1, 9], &[(4, &[1, 9])]),
        ])
    }

    #[test]
    fn packets_out_of_order() {
        test(&[
            (1, 1, &[1], &[]),
            (2, 1, &[9], &[(1, &[1, 9])]),
            (4, 2, &[9], &[]),
            (3, 2, &[1], &[(2, &[1, 9])]),
        ])
    }

    #[test]
    fn packets_after_hold_out() {
        test(&[
            (1, 1, &[1, 9], &[(1, &[1, 9])]),
            (3, 3, &[1, 9], &[]),
            (4, 4, &[1, 9], &[]),
            (5, 5, &[1, 9], &[(3, &[1, 9]), (4, &[1, 9]), (5, &[1, 9])]),
        ])
    }

    #[test]
    fn packets_with_hold_0() {
        test0(&[
            (1, 1, &[1, 9], &[(1, &[1, 9])]),
            (3, 3, &[1, 9], &[(3, &[1, 9])]),
            (4, 4, &[1, 9], &[(4, &[1, 9])]),
            (5, 5, &[1, 9], &[(5, &[1, 9])]),
        ])
    }

    #[test]
    fn out_of_order_packets_with_hold_0() {
        test0(&[
            (3, 1, &[1, 9], &[(1, &[1, 9])]),
            (1, 3, &[1, 9], &[(3, &[1, 9])]),
            (5, 4, &[1, 9], &[(4, &[1, 9])]),
            (2, 5, &[1, 9], &[(5, &[1, 9])]),
        ])
    }

    #[test]
    fn padding_only_run_does_not_grow_the_queue_without_bound() {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let meta = |seq: u64| RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };

        // Emit one packet for this PT, then model a long run on another PT.
        buf.push(meta(1), vec![1, 9]);
        assert!(buf.pop(Instant::now(), None).is_some());

        for seq in 2..=1_001 {
            buf.push_padding(meta(seq));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        assert!(
            buf.queue.len() <= buf.hold_back,
            "padding-only queue retained {} entries after a 1,000-packet run",
            buf.queue.len()
        );

        // Returning to this PT after compaction must still be contiguous with the last packet.
        buf.push(meta(1_002), vec![1, 9]);
        let dep = buf
            .pop(Instant::now(), None)
            .expect("packet emitted")
            .expect("valid packet");
        assert!(dep.contiguous);
    }

    #[test]
    fn padding_only_run_with_loss_stays_bounded_and_reports_discontinuity() {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let meta = |seq: u64| RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };

        buf.push(meta(1), vec![1, 9]);
        assert!(buf.pop(Instant::now(), None).is_some());

        // Sequence 2 is lost while another PT remains active.
        for seq in 3..=1_002 {
            buf.push_padding(meta(seq));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        assert!(buf.queue.len() <= buf.hold_back);

        // A discontinuity waits for the normal hold-back before it is emitted.
        buf.push(meta(1_003), vec![1, 9]);
        assert!(buf.pop(Instant::now(), None).is_none());
        buf.push(meta(1_004), vec![1, 9]);
        assert!(buf.pop(Instant::now(), None).is_none());
        buf.push(meta(1_005), vec![1, 9]);
        let dep = buf
            .pop(Instant::now(), None)
            .expect("packet emitted")
            .expect("valid packet");
        assert!(!dep.contiguous);
    }

    #[test]
    fn padding_after_incomplete_vp8_frame_does_not_grow_without_bound() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let meta = |seq: u64, marker: bool| RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };

        // Emit one complete VP8 frame for this PT.
        buf.push(meta(1, true), [0x10, 0x00]);
        assert!(buf.pop(Instant::now(), None).is_some());

        // The next frame's head is lost, leaving an S=0 fragment at the front.
        buf.push(meta(2, false), [0x00]);
        assert!(buf.pop(Instant::now(), None).is_none());

        // The sender switches PT. Every packet becomes synthetic padding here.
        for seq in 3..=1_002 {
            buf.push_padding(meta(seq, false));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        assert!(
            buf.queue.len() <= buf.hold_back + 1,
            "incomplete VP8 frame retained {} entries after a 1,000-packet PT switch",
            buf.queue.len()
        );
    }

    #[test]
    fn keyframe_after_gap_is_emitted_without_waiting_for_hold_back_or_timeout() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 30);
        let now = Instant::now();
        let meta = |seq: u64, marker: bool| RtpMeta {
            vp9_dependency: None,
            received: now,
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };
        // VP8 descriptor 0x10 (S=1, PID=0), then the VP8 header byte: P bit 0 = keyframe.
        buf.push(meta(1, true), [0x10, 0x00]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
        // Packets 2..=9 are lost upstream. An inter frame arrives first and must wait.
        buf.push(meta(10, true), [0x10, 0x01]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_none());
        // The next keyframe needs nothing from before the gap: emit it now.
        buf.push(meta(11, true), [0x10, 0x00]);
        let dep = buf
            .pop(now, Some(Duration::from_secs(2)))
            .expect("keyframe after a gap is not held back")
            .unwrap();
        assert!(matches!(dep.codec_extra, CodecExtra::Vp8(e) if e.is_keyframe));
        assert!(
            !dep.contiguous,
            "the gap is still reported as a discontinuity"
        );
        // Frames following the keyframe flow normally.
        buf.push(meta(12, true), [0x10, 0x01]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
    }

    #[test]
    fn keyframe_after_incomplete_head_skips_the_incomplete_frame() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 30);
        let now = Instant::now();
        let meta = |seq: u64, ts: u64, marker: bool| RtpMeta {
            vp9_dependency: None,
            received: now,
            seq_no: seq.into(),
            time: MediaTime::from_90khz(ts),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: ts as u32,
                ..Default::default()
            },
        };
        buf.push(meta(1, 1, true), [0x10, 0x00]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
        // Frame at ts 2: its first packet arrives, its tail (seq 3) is lost.
        buf.push(meta(2, 2, false), [0x10, 0x01]);
        assert!(
            buf.pop(now, Some(Duration::from_secs(2))).is_none(),
            "incomplete frame waits"
        );
        // A complete keyframe follows: it must not wait for the reordering timeout.
        buf.push(meta(4, 4, true), [0x10, 0x00]);
        let dep = buf
            .pop(now, Some(Duration::from_secs(2)))
            .expect("keyframe emitted before the timeout")
            .unwrap();
        assert!(matches!(dep.codec_extra, CodecExtra::Vp8(e) if e.is_keyframe));
        // The late tail of the skipped frame is not emitted afterwards.
        buf.push(meta(3, 2, true), [0x01]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_none());
    }

    #[test]
    fn inter_frame_after_gap_still_waits_for_retransmission() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 30);
        let now = Instant::now();
        let meta = |seq: u64, marker: bool| RtpMeta {
            vp9_dependency: None,
            received: now,
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };
        buf.push(meta(1, true), [0x10, 0x00]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
        buf.push(meta(3, true), [0x10, 0x01]);
        assert!(
            buf.pop(now, Some(Duration::from_secs(2))).is_none(),
            "unchanged: inter frames wait for the missing packet"
        );
        buf.push(meta(2, true), [0x10, 0x01]);
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
        assert!(buf.pop(now, Some(Duration::from_secs(2))).is_some());
    }

    #[test]
    fn padding_after_waiting_vp8_frame_does_not_grow_without_bound() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let meta = |seq: u64, marker: bool| RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };

        buf.push(meta(1, true), [0x10, 0x00]);
        assert!(buf.pop(Instant::now(), None).is_some());

        // Lose a frame head, then switch away long enough to compact its padding.
        buf.push(meta(2, false), [0x00]);
        assert!(buf.pop(Instant::now(), None).is_none());
        for seq in 3..=1_002 {
            buf.push_padding(meta(seq, false));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        // One complete inter frame (VP8 P bit 1) returns, but waits behind the orphan for
        // hold-back. (A keyframe would be emitted at once: see keyframe_after_gap_* tests.)
        buf.push(meta(1_003, true), [0x10, 0x01]);
        assert!(buf.pop(Instant::now(), None).is_none());

        // Switching away again must remain bounded while that frame waits.
        for seq in 1_004..=2_003 {
            buf.push_padding(meta(seq, false));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        assert!(
            buf.queue.len() <= buf.hold_back + 2,
            "waiting VP8 frame retained {} entries after a second 1,000-packet PT switch",
            buf.queue.len()
        );
    }

    #[test]
    fn padding_after_initial_incomplete_vp8_frame_does_not_grow_without_bound() {
        let depack = CodecDepacketizer::Vp8(Default::default());
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let meta = |seq: u64| RtpMeta {
            vp9_dependency: None,
            received: Instant::now(),
            seq_no: seq.into(),
            time: MediaTime::from_90khz(seq),
            last_sender_info: None,
            header: RtpHeader {
                sequence_number: seq as u16,
                timestamp: seq as u32,
                ..Default::default()
            },
        };

        // Start observing this PT after the head of a VP8 frame was lost.
        buf.push(meta(1), [0x00]);
        assert!(buf.pop(Instant::now(), None).is_none());

        // The sender switches PT before this depayloader has emitted anything.
        for seq in 2..=1_001 {
            buf.push_padding(meta(seq));
            assert!(buf.pop(Instant::now(), None).is_none());
        }

        assert!(
            buf.queue.len() <= buf.hold_back + 1,
            "initial incomplete VP8 frame retained {} entries after a 1,000-packet PT switch",
            buf.queue.len()
        );
    }

    fn test_meta(base: Instant, seq: u64, time: u64, received_ms: u64) -> RtpMeta {
        RtpMeta {
            vp9_dependency: None,
            received: base + Duration::from_millis(received_ms),
            time: MediaTime::from_90khz(time),
            seq_no: seq.into(),
            last_sender_info: None,
            header: RtpHeader {
                sequence_number: seq as u16,
                timestamp: time as u32,
                ..Default::default()
            },
        }
    }

    /// Repeated output/deadline polls share a scan; consuming frames retains the suffix.
    #[test]
    fn segment_cache_reuses_scans_until_packet_insertion() {
        let base = Instant::now();
        let timeout = Some(Duration::from_millis(250));
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 300);
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();
        for seq in 3..103 {
            buf.push(test_meta(base, seq, seq, 100), [1, 9]);
        }
        let deadline = base + Duration::from_millis(350);
        assert!(
            buf.pop(base + Duration::from_millis(100), timeout)
                .is_none()
        );
        let scans = buf.segment_rebuilds;
        for _ in 0..10 {
            assert_eq!(buf.poll_timeout(timeout), Some(deadline));
            assert!(
                buf.pop(base + Duration::from_millis(100), timeout)
                    .is_none()
            );
        }
        assert_eq!(buf.segment_rebuilds, scans);
        for seq in 3..103 {
            let dep = buf.pop(deadline, timeout).unwrap().unwrap();
            assert_eq!(**dep.seq_range().start(), seq);
            assert_eq!(dep.contiguous, seq != 3);
            assert_eq!(buf.poll_timeout(timeout), None);
        }
        assert_eq!(buf.segment_rebuilds, scans);
        assert!(buf.pop(deadline, timeout).is_none());

        // An out-of-order insertion must replace a cached blocked candidate.
        buf.push(test_meta(base, 104, 104, 400), [1, 9]);
        assert!(buf.pop(deadline, timeout).is_none());
        buf.push(test_meta(base, 103, 103, 400), [1, 9]);
        for seq in [103, 104] {
            let dep = buf
                .pop(base + Duration::from_millis(400), timeout)
                .unwrap()
                .unwrap();
            assert_eq!(**dep.seq_range().start(), seq);
            assert!(dep.contiguous);
        }
        assert_eq!(buf.segment_rebuilds, scans + 2);
    }

    #[test]
    fn segment_cache_ignores_duplicate_and_old_packets() {
        let base = Instant::now();
        let timeout = Some(Duration::from_millis(250));
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();
        buf.push(test_meta(base, 3, 3, 100), [1, 9]);
        let deadline = base + Duration::from_millis(350);
        assert_eq!(buf.poll_timeout(timeout), Some(deadline));
        let scans = buf.segment_rebuilds;

        for seq in [3, 1, 0] {
            buf.push(test_meta(base, seq, seq, 200), [1, 9]);
            assert_eq!(buf.poll_timeout(timeout), Some(deadline));
            assert!(
                buf.pop(base + Duration::from_millis(200), timeout)
                    .is_none()
            );
            assert_eq!(buf.segment_rebuilds, scans);
        }
        let dep = buf.pop(deadline, timeout).unwrap().unwrap();
        assert_eq!(**dep.seq_range().start(), 3);
        assert!(!dep.contiguous);
        assert_eq!(buf.segment_rebuilds, scans);
    }

    #[test]
    fn segment_cache_preserves_frames_after_depacketization_error() {
        let base = Instant::now();
        let timeout = Some(Duration::from_millis(250));
        let mut buf = DepacketizingBuffer::new(crate::format::Codec::H264.into(), 3);
        for (seq, payload) in [(1, [0x7e, 0xaa]), (2, [0x61, 0xaa])] {
            let mut meta = test_meta(base, seq, seq, 0);
            meta.header.marker = true;
            buf.push(meta, payload);
        }
        assert_eq!(buf.poll_timeout(timeout), None);
        let scans = buf.segment_rebuilds;
        assert!(buf.pop(base, timeout).unwrap().is_err());
        assert_eq!(buf.poll_timeout(timeout), None);
        let dep = buf.pop(base, timeout).unwrap().unwrap();
        assert_eq!(**dep.seq_range().start(), 2);
        assert!(dep.contiguous);
        assert!(buf.pop(base, timeout).is_none());
        assert_eq!(buf.segment_rebuilds, scans);
    }

    /// Test disabled-timeout polling preserves padding cleanup after frame emission or an error.
    #[test]
    fn timeout_none_preserves_padding_cleanup_after_emit_and_error() {
        let base = Instant::now();
        for (payload, valid) in [([0x61, 0xaa], true), ([0x7e, 0xaa], false)] {
            let mut buf = DepacketizingBuffer::new(crate::format::Codec::H264.into(), 3);
            let mut meta = test_meta(base, 1, 1, 0);
            meta.header.marker = true;
            buf.push(meta, payload);
            for seq in 2..=6 {
                buf.push_padding(test_meta(base, seq, 1, 0));
            }

            assert_eq!(buf.pop(base, None).unwrap().is_ok(), valid);
            assert_eq!(buf.queue.len(), 5);
            assert_eq!(*buf.last_processed.unwrap().seq_no(), 1);
            assert_eq!(buf.poll_timeout(None), None);
            assert_eq!(buf.queue.len(), 5);

            // Cleanup runs on the next poll, which has no frame to process.
            let scans = buf.segment_rebuilds;
            assert!(buf.pop(base, None).is_none());
            assert_eq!(buf.queue.len(), 3);
            assert_eq!(*buf.last_processed.unwrap().seq_no(), 3);
            assert_eq!(buf.segment_rebuilds, scans);

            // Compaction invalidates indices; the next poll rebuilds exactly once.
            for _ in 0..3 {
                assert!(buf.pop(base, None).is_none());
                assert_eq!(buf.segment_rebuilds, scans + 1);
            }
        }
    }

    /// Test an unrepresentable deadline neither panics nor releases a frame early.
    #[test]
    fn timeout_deadline_beyond_instant_range_does_not_panic() {
        let base = Instant::now();
        let (mut low, mut high) = (0, u64::MAX);
        while low < high {
            let mid = low + (high - low) / 2 + 1;
            if base.checked_add(Duration::from_secs(mid)).is_some() {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let anchor = base.checked_add(Duration::from_secs(low)).unwrap();
        let timeout = Some(Duration::from_secs(600));
        assert!(anchor.checked_add(timeout.unwrap()).is_none());

        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();
        buf.push(test_meta(anchor, 3, 3, 0), [1, 9]);
        assert!(buf.pop(anchor, timeout).is_none());
        assert_eq!(buf.poll_timeout(timeout), None);
        assert!(buf.pop(anchor, Some(Duration::ZERO)).unwrap().is_ok());
    }

    /// Test a zero timeout does not release a candidate before its packet receipt time.
    #[test]
    fn timeout_zero_does_not_expire_before_packet_receipt() {
        let base = Instant::now();
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, None).unwrap().unwrap();
        buf.push(test_meta(base, 3, 3, 100), [1, 9]);
        assert!(buf.pop(base, Some(Duration::ZERO)).is_none());
        assert_eq!(
            buf.poll_timeout(Some(Duration::ZERO)),
            Some(base + Duration::from_millis(100))
        );
    }

    /// A zero timeout drops an incomplete frame immediately; a later complete frame survives.
    #[test]
    fn timeout_zero_drops_incomplete_then_emits_later_complete_frame() {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let base = Instant::now();

        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        let dep = buf.pop(base, Some(Duration::ZERO)).unwrap().unwrap();
        assert_eq!(**dep.seq_range().start(), 1);
        assert!(dep.contiguous);

        buf.push(test_meta(base, 2, 2, 100), [1]);
        assert!(
            buf.pop(base + Duration::from_millis(100), Some(Duration::ZERO))
                .is_none()
        );
        assert!(buf.queue.is_empty());

        buf.push(test_meta(base, 4, 4, 200), [1]);
        buf.push(test_meta(base, 5, 4, 200), [9]);
        let dep = buf
            .pop(base + Duration::from_millis(200), Some(Duration::ZERO))
            .expect("frame emitted")
            .expect("valid frame");
        assert_eq!(**dep.seq_range().start(), 4);
        assert_eq!(**dep.seq_range().end(), 5);
        assert!(!dep.contiguous);
        assert!(buf.queue.is_empty());
        assert_eq!(buf.hold_back, 3);
        buf.push(test_meta(base, 3, 2, 300), [9]);
        assert!(
            buf.queue.is_empty(),
            "zero timeout must not allow late packets to backtrack"
        );
        assert_eq!(buf.poll_timeout(Some(Duration::ZERO)), None);
    }

    /// Test multi-packet deadlines start at the earliest receipt, not frame completion.
    #[test]
    fn timeout_uses_earliest_packet_receipt_for_multi_packet_frame() {
        for complete_ms in [200, 400] {
            let mut buf =
                DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
            let base = Instant::now();
            let timeout = Some(Duration::from_millis(250));
            buf.push(test_meta(base, 1, 1, 0), [1, 9]);
            assert!(buf.pop(base, None).unwrap().unwrap().contiguous);

            buf.push(test_meta(base, 3, 3, 100), [1]);
            let deadline = base + Duration::from_millis(350);
            assert_eq!(buf.poll_timeout(timeout), Some(deadline));
            assert!(
                buf.pop(deadline - Duration::from_nanos(1), timeout)
                    .is_none()
            );

            if complete_ms < 350 {
                buf.push(test_meta(base, 4, 3, complete_ms), [9]);
                assert_eq!(buf.poll_timeout(timeout), Some(deadline));
                assert!(
                    buf.pop(deadline - Duration::from_nanos(1), timeout)
                        .is_none()
                );
                // Neither duplicates nor subsequent padding restart the anchor.
                buf.push(test_meta(base, 3, 3, 300), [1]);
                buf.push_padding(test_meta(base, 5, 5, 300));
                assert_eq!(buf.poll_timeout(timeout), Some(deadline));
                let dep = buf.pop(deadline, timeout).unwrap().unwrap();
                assert_eq!((**dep.seq_range().start(), **dep.seq_range().end()), (3, 4));
                assert!(!dep.contiguous);
            } else {
                assert!(buf.pop(deadline, timeout).is_none());
                assert!(buf.queue.is_empty());
                buf.push(test_meta(base, 4, 3, complete_ms), [9]);
                assert_eq!(
                    buf.poll_timeout(timeout),
                    Some(base + Duration::from_millis(complete_ms + 250))
                );
                assert!(
                    buf.pop(base + Duration::from_millis(complete_ms + 250), timeout)
                        .is_none()
                );
                assert_eq!(buf.poll_timeout(timeout), None);
            }
            assert_eq!(buf.poll_timeout(timeout), None);
        }
    }

    /// An earlier incomplete frame expires before a later complete frame with reordered receipts.
    #[test]
    fn timeout_uses_earliest_receipt_with_reordered_packets() {
        for received_ms in [[100, 200, 150], [200, 100, 150], [200, 150, 100]] {
            let base = Instant::now();
            let timeout = Some(Duration::from_millis(250));
            let mut buf =
                DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
            buf.push(test_meta(base, 1, 1, 0), [1, 9]);
            buf.pop(base, timeout).unwrap().unwrap();
            buf.push(test_meta(base, 2, 2, 25), [1]);

            let mut packets = [
                (test_meta(base, 4, 3, received_ms[0]), [1]),
                (test_meta(base, 5, 3, received_ms[1]), [2]),
                (test_meta(base, 6, 3, received_ms[2]), [9]),
            ];
            packets.sort_by_key(|(meta, _)| meta.received);
            for (meta, data) in packets {
                buf.push(meta, data);
            }

            let deadline = base + Duration::from_millis(275);
            assert_eq!(buf.poll_timeout(timeout), Some(deadline));
            assert!(
                buf.pop(deadline - Duration::from_nanos(1), timeout)
                    .is_none()
            );
            assert!(buf.pop(deadline, timeout).is_none());
            assert_eq!(
                buf.poll_timeout(timeout),
                Some(base + Duration::from_millis(350))
            );
            let dep = buf
                .pop(base + Duration::from_millis(350), timeout)
                .unwrap()
                .unwrap();
            assert_eq!((**dep.seq_range().start(), **dep.seq_range().end()), (4, 6));
            assert_eq!(dep.data, [1, 2, 9]);
            assert_eq!(dep.first_network_time(), base + Duration::from_millis(100));
            assert!(!dep.contiguous);
            assert_eq!(buf.poll_timeout(timeout), None);
        }
    }

    /// The next frame's timeout wins even when a later complete frame arrived earlier.
    #[test]
    fn timeout_drops_only_oldest_incomplete_frame() {
        let base = Instant::now();
        let timeout = Some(Duration::from_millis(250));
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();

        buf.push(test_meta(base, 5, 4, 50), [1, 9]);
        assert_eq!(
            buf.poll_timeout(timeout),
            Some(base + Duration::from_millis(300))
        );
        buf.push(test_meta(base, 3, 3, 100), [1]);
        buf.push(test_meta(base, 4, 3, 150), [2]);

        let deadline = base + Duration::from_millis(350);
        assert_eq!(buf.poll_timeout(timeout), Some(deadline));
        assert!(
            buf.pop(deadline - Duration::from_nanos(1), timeout)
                .is_none()
        );
        let dep = buf.pop(deadline, timeout).unwrap().unwrap();
        assert_eq!((**dep.seq_range().start(), **dep.seq_range().end()), (5, 5));
        assert_eq!(dep.data, [1, 9]);
        assert_eq!(dep.first_network_time(), base + Duration::from_millis(50));
        assert!(!dep.contiguous);
        assert!(buf.pop(deadline, timeout).is_none());
        assert_eq!(buf.poll_timeout(timeout), None);
    }

    #[test]
    fn timeout_preserves_each_later_frame_until_its_own_deadline() {
        let base = Instant::now();
        let timeout = Some(Duration::from_millis(250));
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Boxed(Box::new(TestDepack)), 3);
        buf.push(test_meta(base, 1, 1, 0), [1]);
        buf.push(test_meta(base, 2, 2, 100), [1]);
        buf.push(test_meta(base, 3, 3, 200), [1, 9]);

        assert_eq!(
            buf.poll_timeout(timeout),
            Some(base + Duration::from_millis(250))
        );
        assert!(
            buf.pop(base + Duration::from_millis(250), timeout)
                .is_none()
        );
        assert_eq!(
            buf.queue
                .iter()
                .map(|entry| *entry.meta.seq_no)
                .collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(
            buf.poll_timeout(timeout),
            Some(base + Duration::from_millis(350))
        );
        assert!(
            buf.pop(base + Duration::from_millis(350), timeout)
                .is_none()
        );
        assert_eq!(
            buf.queue
                .iter()
                .map(|entry| *entry.meta.seq_no)
                .collect::<Vec<_>>(),
            [3]
        );
        assert_eq!(
            buf.poll_timeout(timeout),
            Some(base + Duration::from_millis(450))
        );
        let frame = buf
            .pop(base + Duration::from_millis(450), timeout)
            .unwrap()
            .unwrap();
        assert_eq!(
            (**frame.seq_range().start(), **frame.seq_range().end()),
            (3, 3)
        );
        assert!(!frame.contiguous);
    }

    /// Test a disabled timeout keeps count-based release.
    #[test]
    fn timeout_disabled_preserves_count_release() {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let base = Instant::now();

        let timeout = None;
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();
        buf.push(test_meta(base, 3, 3, 100), [1, 9]);
        assert!(
            buf.pop(base + Duration::from_millis(100), timeout)
                .is_none()
        );
        assert_eq!(buf.poll_timeout(None), None);
        assert!(buf.pop(base + Duration::from_secs(1), None).is_none());
        for seq in 4..=5 {
            buf.push(test_meta(base, seq, seq, 1000), [1, 9]);
        }
        let dep = buf
            .pop(base + Duration::from_secs(1), None)
            .unwrap()
            .unwrap();
        assert_eq!(**dep.seq_range().start(), 3);
        assert!(!dep.contiguous);
    }

    /// Test the count threshold can release a blocked frame before its deadline.
    #[test]
    fn timeout_count_limit_can_win_before_deadline() {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, 3);
        let base = Instant::now();

        let timeout = Some(Duration::from_secs(1));
        buf.push(test_meta(base, 1, 1, 0), [1, 9]);
        buf.pop(base, timeout).unwrap().unwrap();
        for seq in 3..=5 {
            buf.push(test_meta(base, seq, seq, 100), [1, 9]);
        }
        let dep = buf
            .pop(base + Duration::from_millis(100), timeout)
            .unwrap()
            .unwrap();
        assert_eq!(**dep.seq_range().start(), 3);
        assert!(!dep.contiguous);
    }

    /// Test codec rejection retries the next candidate only when the timeout is enabled.
    #[test]
    fn timeout_codec_rejection_makes_progress() {
        #[derive(Debug)]
        struct LayerDepack;
        impl Depacketizer for LayerDepack {
            fn out_size_hint(&self, packets_size: usize) -> Option<usize> {
                Some(packets_size)
            }
            fn depacketize(
                &mut self,
                packet: &[u8],
                out: &mut Vec<u8>,
                extra: &mut CodecExtra,
            ) -> Result<(), PacketError> {
                out.extend_from_slice(packet);
                *extra = CodecExtra::Vp8(super::super::Vp8CodecExtra {
                    picture_id: Some(packet[1].into()),
                    tl0_picture_id: Some(packet[2].into()),
                    layer_index: packet[3],
                    discardable: false,
                    sync: false,
                    is_keyframe: false,
                });
                Ok(())
            }
            fn is_partition_head(&self, packet: &[u8]) -> bool {
                TestDepack.is_partition_head(packet)
            }
            fn is_partition_tail(&self, marker: bool, packet: &[u8]) -> bool {
                TestDepack.is_partition_tail(marker, packet)
            }
        }

        for timeout in [None, Some(Duration::ZERO), Some(Duration::from_millis(250))] {
            let base = Instant::now();
            let hold_back = if timeout.is_none() { 2 } else { 30 };
            let mut buf = DepacketizingBuffer::new(
                CodecDepacketizer::Boxed(Box::new(LayerDepack)),
                hold_back,
            );
            buf.contiguity = Contiguity::Vp8(Vp8Contiguity::new());
            buf.push(test_meta(base, 1, 1, 0), [1, 1, 1, 0, 9]);
            buf.pop(base, timeout).unwrap().unwrap();
            buf.push(test_meta(base, 3, 3, 100), [1, 3, 1, 1, 9]);
            buf.push(test_meta(base, 4, 4, 100), [1, 4, 2, 0, 9]);
            let due = base + Duration::from_millis(100) + timeout.unwrap_or_default();
            if timeout.is_none() {
                for seq in 5..=9 {
                    buf.push_padding(test_meta(base, seq, seq, 100));
                }
                assert!(buf.pop(due, None).is_none());
                assert_eq!(*buf.queue.front().unwrap().meta.seq_no, 4);
                assert_eq!(buf.queue.len(), 6);
                assert_eq!(*buf.last_processed.unwrap().seq_no(), 1);
                continue;
            }
            buf.update_segments();
            let scans = buf.segment_rebuilds;
            let dep = buf
                .pop(due, timeout)
                .expect("drain past codec-rejected frame")
                .unwrap();
            assert_eq!(**dep.seq_range().start(), 4);
            assert_eq!(
                buf.segment_rebuilds, scans,
                "codec rejection must reuse segments"
            );
            assert!(buf.queue.is_empty());
            assert_eq!(buf.poll_timeout(timeout), None);
        }
    }

    fn test(
        v: &[(
            u64,   // seq
            u64,   // time
            &[u8], // data
            &[(
                u64,   // time
                &[u8], // depacketized data
            )],
        )],
    ) {
        test_n(3, v)
    }

    fn test0(
        v: &[(
            u64,   // seq
            u64,   // time
            &[u8], // data
            &[(
                u64,   // time
                &[u8], // depacketized data
            )],
        )],
    ) {
        test_n(0, v)
    }

    fn test_n(
        hold_back: usize,
        v: &[(
            u64,   // seq
            u64,   // time
            &[u8], // data
            &[(
                u64,   // time
                &[u8], // depacketized data
            )],
        )],
    ) {
        let depack = CodecDepacketizer::Boxed(Box::new(TestDepack));
        let mut buf = DepacketizingBuffer::new(depack, hold_back);

        for (step, (seq, time, data, checks)) in (1..).zip(v.iter()) {
            let meta = RtpMeta {
                vp9_dependency: None,
                received: Instant::now(),
                seq_no: (*seq).into(),
                time: MediaTime::from_90khz(*time),
                last_sender_info: None,
                header: RtpHeader {
                    sequence_number: *seq as u16,
                    timestamp: *time as u32,
                    ..Default::default()
                },
            };

            buf.push(meta, data.to_vec());

            let mut depacks = vec![];
            while let Some(res) = buf.pop(Instant::now(), None) {
                let d = res.unwrap();
                depacks.push(d);
            }

            assert_eq!(
                depacks.len(),
                checks.len(),
                "Step {}: check count not matching {} != {}",
                step,
                depacks.len(),
                checks.len()
            );

            let iter = depacks.into_iter().zip(checks.iter());

            for (depack, (dtime, ddata)) in iter {
                assert_eq!(
                    depack.time.numer(),
                    *dtime,
                    "Step {}: Time not matching {} != {}",
                    step,
                    depack.time.numer(),
                    *dtime
                );

                assert_eq!(
                    depack.data, *ddata,
                    "Step {}: Data not correct {:?} != {:?}",
                    step, depack.data, *ddata
                );
            }
        }
    }

    #[derive(Debug)]
    struct TestDepack;

    impl Depacketizer for TestDepack {
        fn out_size_hint(&self, packets_size: usize) -> Option<usize> {
            Some(packets_size)
        }

        fn depacketize(
            &mut self,
            packet: &[u8],
            out: &mut Vec<u8>,
            _: &mut CodecExtra,
        ) -> Result<(), PacketError> {
            out.extend_from_slice(packet);
            Ok(())
        }

        fn is_partition_head(&self, packet: &[u8]) -> bool {
            !packet.is_empty() && packet[0] == 1
        }

        fn is_partition_tail(&self, _marker: bool, packet: &[u8]) -> bool {
            !packet.is_empty() && packet.contains(&9)
        }
    }

    #[test]
    fn vp9_scalability_structure_without_frame_payload_is_rejected() {
        // With Y and G set, two resolutions and the group count consume
        // all nine bytes after the SS header. Go BufferBase rejects this.
        let raw = [170, 221, 53, 16, 27, 56, 20, 0, 0, 0, 0, 0, 0, 0, 0];
        let mut out = Vec::new();
        let mut extra = CodecExtra::None;
        assert!(matches!(
            Vp9Depacketizer::default().depacketize(&raw, &mut out, &mut extra),
            Err(PacketError::ErrShortPacket)
        ));
        assert!(out.is_empty());
    }

    #[test]
    fn rtp_out_of_order() {
        let construct_input =
            |(time, seq, marker, cc, data): (u32, u16, bool, u16, Vec<u8>)| -> (RtpMeta, Vec<u8>) {
                (
                    RtpMeta {
                        vp9_dependency: None,
                        received: Instant::now(),
                        time: MediaTime::new(time.into(), Frequency::new(90000).unwrap()),
                        seq_no: SeqNo::from(seq as u64),
                        header: RtpHeader {
                            version: 2,
                            has_padding: false,
                            has_extension: true,
                            csrc_count: 0,
                            marker,
                            payload_type: Pt::new_with_value(98),
                            sequence_number: seq,
                            timestamp: time,
                            ssrc: Ssrc::from(2930203832),
                            csrc: [0; 15],
                            ext_vals: ExtensionValues {
                                transport_cc: Some(cc),
                                ..Default::default()
                            },
                            header_len: 28,
                        },
                        last_sender_info: None,
                    },
                    data,
                )
            };

        let inputs = [
            // PID: 23860
            (
                821395241, // Timestamp
                8685,      // SeqN
                false,     // Marker
                56,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([236, 221, 52, 80, 26, 10, 1, 1, 1, 1, 1, 1, 1, 1]), // Data
            ),
            // PID: 23860
            (
                821395241, // Timestamp
                8686,      // SeqN
                true,      // Marker
                57,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([237, 221, 52, 83, 26, 10, 2, 2, 2, 2, 2, 2, 2, 2]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8687,      // SeqN
                false,     // Marker
                60,        // Transport CC
                // SS 0x38 declares two resolutions and a group count.
                // Preserve the nine payload bytes after that structure.
                Vec::from([
                    170, 221, 53, 16, 27, 56,
                    1, 64, 0, 180, 2, 128, 1, 104, 0,
                    20, 0, 0, 0, 0, 0, 0, 0, 0,
                ]),
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8688,      // SeqN
                false,     // Marker
                61,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([160, 221, 53, 16, 27, 20, 1, 1, 1, 1, 1, 1, 1, 1]), // Data
            ),
            // PID: 23861
            (
                821398481,
                8689,
                false,
                62,
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([164, 221, 53, 16, 27, 20, 2, 2, 2, 2, 2, 2, 2, 2]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8690,      // SeqN
                false,     // Marker
                63,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([169, 221, 53, 19, 27, 20, 3, 3, 3, 3, 3, 3, 3, 3]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8691,      // SeqN
                false,     // Marker
                64,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([161, 221, 53, 19, 27, 20, 4, 4, 4, 4, 4, 4, 4, 4]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8692,      // SeqN
                false,     // Marker
                65,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([161, 221, 53, 19, 27, 20, 5, 5, 5, 5, 5, 5, 5, 5]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8693,      // SeqN
                false,     // Marker
                66,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([161, 221, 53, 19, 27, 20, 6, 6, 6, 6, 6, 6, 6, 6]), // Data
            ),
            // PID: 23861
            (
                821398481, // Timestamp
                8694,      // SeqN
                true,      // Marker
                67,        // Transport CC
                // VP9 header--------+
                //                   |
                //        +--------------------+
                Vec::from([165, 221, 53, 19, 27, 20, 7, 7, 7, 7, 7, 7, 7, 7]), // Data
            ),
        ];

        let mut buffer =
            DepacketizingBuffer::new(CodecDepacketizer::Vp9(Vp9Depacketizer::default()), 30);

        for input in &inputs {
            let (meta, data) = construct_input(input.clone());
            buffer.push(meta, data);
        }

        let now = Instant::now();
        let res0before = buffer.pop(now, None).unwrap().unwrap(); // Pop PID: 23860, `contiguous_seq == true`.
        let res1before = buffer.pop(now, None).unwrap().unwrap(); // Pop PID: 23861, `contiguous_seq == true`.

        let mut buffer =
            DepacketizingBuffer::new(CodecDepacketizer::Vp9(Vp9Depacketizer::default()), 30);

        for input in &inputs {
            let (meta, data) = construct_input(input.clone());
            if meta.seq_no == SeqNo::from(8689) {
                continue; // Skip RTP packet with seq_num=8689 vp9_payload=[20, 2, 2, 2, 2, 2, 2, 2, 2].
            }
            buffer.push(meta.clone(), data.clone());
        }

        // Pop PID: 23860, `contiguous_seq == true`.
        let res0after = buffer.pop(now, None).unwrap().unwrap();
        // Try to pop PID: 23861. `None` because `contiguous_seq == false` -- no seq_num=8689.
        assert!(buffer.pop(now, None).is_none());
        assert!(buffer.pop(now, None).is_none()); // Ensure once again.

        for input in &inputs {
            let (meta, data) = construct_input(input.clone());
            if meta.seq_no == SeqNo::from(8689) {
                // Send RTP packet with seq_num=8689 vp9_payload=[20, 2, 2, 2, 2, 2, 2, 2, 2].
                buffer.push(meta.clone(), data.clone());
                break;
            }
        }

        let res1after = buffer.pop(now, None).unwrap().unwrap();

        assert_eq!(res0before.data, res0after.data);
        assert_eq!(res1before.data, res1after.data);
    }
}

fn codec_extra_is_keyframe(extra: &CodecExtra) -> bool {
    match extra {
        CodecExtra::Vp8(e) => e.is_keyframe,
        CodecExtra::Vp9(e) => e.is_keyframe,
        _ => false,
    }
}

/// Boundary validation for patch 25 (keyframe skip-ahead after a gap).
#[cfg(test)]
mod keyframe_skip_boundaries {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::packet::h264::H264Depacketizer;
    use crate::packet::opus::OpusDepacketizer;
    use crate::packet::vp9::Vp9Depacketizer;

    const TIMEOUT: Option<Duration> = Some(Duration::from_secs(2));

    /// Extended sequence `seq` (u64, as the RTP layer extends it) with frame timestamp `ts`.
    fn meta(now: Instant, seq: u64, ts: u64, marker: bool) -> RtpMeta {
        RtpMeta {
            vp9_dependency: None,
            received: now,
            seq_no: seq.into(),
            time: MediaTime::from_90khz(ts),
            last_sender_info: None,
            header: RtpHeader {
                marker,
                sequence_number: seq as u16,
                timestamp: ts as u32,
                ..Default::default()
            },
        }
    }

    fn vp8() -> DepacketizingBuffer {
        DepacketizingBuffer::new(CodecDepacketizer::Vp8(Default::default()), 30)
    }

    // VP8 descriptor: 0x10 = S=1/PID=0 (frame start), 0x00 = continuation.
    // VP8 payload header byte: bit0 (P) = 0 keyframe, 1 inter frame.
    const VP8_KEY_START: [u8; 4] = [0x10, 0x00, 0xAA, 0xAA];
    const VP8_INTER_START: [u8; 4] = [0x10, 0x01, 0xBB, 0xBB];
    const VP8_CONT: [u8; 3] = [0x00, 0xCC, 0xCC];

    fn is_key(dep: &Depacketized) -> bool {
        codec_extra_is_keyframe(&dep.codec_extra)
    }

    #[test]
    fn vp8_late_partition_zero_repairs_a_multi_partition_frame() {
        let now = Instant::now();
        let mut buf = vp8();
        // S=1 on partition one starts a partition within the same picture.
        buf.push(meta(now, 12, 600, true), [0x11, 0xcc, 0xcc]);
        assert!(buf.pop(now, TIMEOUT).is_none());
        let late = now + Duration::from_millis(7);
        buf.push(meta(late, 11, 600, false), VP8_KEY_START);
        let frame = buf.pop(late, TIMEOUT).expect("repaired frame").unwrap();
        assert!(is_key(&frame));
        assert_eq!(frame.seq_range(), SeqNo::from(11)..=SeqNo::from(12));
        let ext = frame.ext_vals();
        let hint = *ext.user_values.get::<crate::media::Vp8Forwarding>().unwrap();
        let parts = ext.user_values.get::<crate::media::Vp8Fragments>();
        let mut tx = crate::packet::Vp8Packetizer::default();
        let mut arrivals = Vec::new();
        let packets = tx.packetize_forwarding(1200, &frame.data, hint, parts, &mut arrivals).unwrap();
        assert_eq!(arrivals, [(late, 1), (now, 0)]);
        arrivals.clear();
        assert_eq!(packets, [VP8_KEY_START.to_vec(), vec![0x11, 0xcc, 0xcc]]);
        let split = tx.packetize_forwarding(2, &frame.data, hint, parts, &mut arrivals).unwrap();
        assert_eq!(arrivals, [(late, 1), (late, 1), (late, 1), (now, 0), (now, 0)]);
        assert_eq!(split, [[0x10, 0], [0, 0xaa], [0, 0xaa], [0x11, 0xcc], [1, 0xcc]]);
        assert!(buf.pop(now, TIMEOUT).is_none());
    }

    #[test]
    fn vp8_forwarding_preserves_first_octet_on_single_and_split_packets() {
        let now = Instant::now();
        for fragmented in [false, true] {
            let mut buf = vp8();
            buf.push(meta(now, 1, 100, !fragmented), [0xd8, 0x8f, 42, 0, 0x55]);
            if fragmented {
                buf.push(meta(now, 2, 100, true), [0xc9, 0x80, 42, 0xaa]);
            }
            let frame = buf.pop(now, TIMEOUT).unwrap().unwrap();
            let ext = frame.ext_vals();
            let mut hint = *ext.user_values.get::<crate::media::Vp8Forwarding>().unwrap();
            hint.picture_id = Some(128);
            let parts = ext.user_values.get::<crate::media::Vp8Fragments>();
            let mut tx = crate::packet::Vp8Packetizer::default();
            let packets = tx.packetize_forwarding(5, &frame.data, hint, parts, &mut Vec::new()).unwrap();
            assert_eq!(packets[0], [0xd8, 0x80, 0x80, 0x80, 0]);
            assert_eq!(packets[1], [0xc8, 0x80, 0x80, 0x80, 0x55]);
            if fragmented {
                assert_eq!(packets[2], [0xc9, 0x80, 0x80, 0x80, 0xaa]);
            }
        }
    }

    #[test]
    fn vp8_forwarding_preserves_optional_fields_from_first_fragment() {
        let now = Instant::now();
        let mut buf = vp8();
        buf.push(meta(now, 1, 100, false), [0xb0, 0xf0, 7, 9, 0x21, 0, 1]);
        buf.push(meta(now, 2, 100, true), VP8_CONT);
        let frame = buf.pop(now, TIMEOUT).unwrap().unwrap();
        let ext = frame.ext_vals();
        let hint = ext
            .user_values
            .get::<crate::media::Vp8Forwarding>()
            .unwrap();
        let CodecExtra::Vp8(picture) = frame.codec_extra else {
            panic!("missing VP8 metadata");
        };
        assert_eq!(picture.picture_id, Some(7));
        assert_eq!(picture.tl0_picture_id, Some(9));
        assert_eq!(picture.discardable, hint.discardable);
        assert!(hint.discardable);
        assert_eq!(hint.picture_id, Some(7));
        assert_eq!(hint.tl0, Some(9));
        assert_eq!(hint.temporal, Some((0, true)));
        assert_eq!(hint.key_index, Some(1));
        let mut rewritten = *hint;
        rewritten.picture_id = Some(130);
        let packets = crate::packet::Vp8Packetizer::default()
            .packetize_forwarding(1200, &frame.data, rewritten,
                ext.user_values.get::<crate::media::Vp8Fragments>(), &mut Vec::new())
            .unwrap();
        assert_eq!(packets[0], [0xb0, 0xf0, 0x80, 130, 9, 0x21, 0, 1]);
        assert_eq!(packets[1], VP8_CONT);
    }

    /// A gap followed by an inter frame waiting for retransmission.
    fn blocked_vp8(now: Instant) -> DepacketizingBuffer {
        let mut buf = vp8();
        buf.push(meta(now, 1, 100, true), VP8_KEY_START);
        assert!(buf.pop(now, TIMEOUT).unwrap().is_ok());
        // 2..=9 lost upstream.
        buf.push(meta(now, 10, 500, true), VP8_INTER_START);
        assert!(
            buf.pop(now, TIMEOUT).is_none(),
            "inter frame after gap waits"
        );
        buf
    }

    #[test]
    fn keyframe_missing_its_tail_is_neither_a_skip_target_nor_emitted() {
        let now = Instant::now();
        let mut buf = blocked_vp8(now);
        buf.push(meta(now, 11, 600, false), VP8_KEY_START);
        buf.push(meta(now, 12, 600, false), VP8_CONT);
        // 13 (marker) still missing: the keyframe is incomplete.
        assert!(buf.pop(now, TIMEOUT).is_none());
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 13, 600, true), VP8_CONT);
        let dep = buf.pop(now, TIMEOUT).expect("complete keyframe").unwrap();
        assert!(is_key(&dep));
        assert_eq!(dep.seq_range(), SeqNo::from(11)..=SeqNo::from(13));
        // All three packets' payloads are in the decoded frame.
        assert_eq!(&dep.data[..], &[0x00, 0xAA, 0xAA, 0xCC, 0xCC, 0xCC, 0xCC]);
    }

    #[test]
    fn keyframe_missing_a_middle_packet_is_not_a_skip_target() {
        let now = Instant::now();
        let mut buf = blocked_vp8(now);
        buf.push(meta(now, 11, 600, false), VP8_KEY_START);
        // 12 lost.
        buf.push(meta(now, 13, 600, true), VP8_CONT);
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 12, 600, false), VP8_CONT);
        let dep = buf.pop(now, TIMEOUT).expect("repaired keyframe").unwrap();
        assert!(is_key(&dep));
        assert_eq!(dep.seq_range(), SeqNo::from(11)..=SeqNo::from(13));
    }

    #[test]
    fn keyframe_packets_arriving_out_of_order_after_a_gap() {
        let now = Instant::now();
        let mut buf = blocked_vp8(now);
        buf.push(meta(now, 13, 600, true), VP8_CONT);
        buf.push(meta(now, 11, 600, false), VP8_KEY_START);
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 12, 600, false), VP8_CONT);
        let dep = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert!(is_key(&dep));
        assert_eq!(dep.seq_range(), SeqNo::from(11)..=SeqNo::from(13));
        // The following inter frame continues normally and is contiguous.
        buf.push(meta(now, 14, 700, true), VP8_INTER_START);
        let next = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert!(!is_key(&next));
        assert!(next.contiguous);
    }

    #[test]
    fn late_retransmission_from_before_the_skip_point_is_discarded() {
        let now = Instant::now();
        let mut buf = blocked_vp8(now);
        buf.push(meta(now, 11, 600, true), VP8_KEY_START);
        let key = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert!(is_key(&key));
        // NACK repairs for the skipped range arrive afterwards.
        buf.push(meta(now, 5, 300, true), VP8_INTER_START);
        buf.push(meta(now, 9, 450, true), VP8_INTER_START);
        buf.push(meta(now, 10, 500, true), VP8_INTER_START);
        assert!(
            buf.pop(now, TIMEOUT).is_none(),
            "frames older than the emitted keyframe are never emitted"
        );
        buf.push(meta(now, 12, 700, true), VP8_INTER_START);
        let next = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert_eq!(next.seq_range(), SeqNo::from(12)..=SeqNo::from(12));
        assert!(
            next.contiguous,
            "stream continues contiguously after the keyframe"
        );
    }

    #[test]
    fn skip_ahead_across_16_bit_sequence_wraparound() {
        let now = Instant::now();
        let mut buf = vp8();
        // Extended sequences 65533..=65538 cover u16 65533, 65534, 65535, 0, 1, 2.
        buf.push(meta(now, 65_533, 100, true), VP8_KEY_START);
        assert!(buf.pop(now, TIMEOUT).unwrap().is_ok());
        // 65534 and 65535 lost.
        buf.push(meta(now, 65_536, 400, true), VP8_INTER_START);
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 65_537, 500, false), VP8_KEY_START);
        buf.push(meta(now, 65_538, 500, true), VP8_CONT);
        let dep = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert!(is_key(&dep));
        assert_eq!(dep.seq_range(), SeqNo::from(65_537)..=SeqNo::from(65_538));
        // A repair of the wrapped-over packet 65535 is old and discarded.
        buf.push(meta(now, 65_535, 300, true), VP8_INTER_START);
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 65_539, 600, true), VP8_INTER_START);
        let next = buf.pop(now, TIMEOUT).unwrap().unwrap();
        assert!(next.contiguous);
    }

    #[test]
    fn inter_frames_are_never_skip_targets_and_wait_for_repair() {
        let now = Instant::now();
        let mut buf = blocked_vp8(now);
        for (seq, ts) in [(11, 600), (12, 700), (13, 800)] {
            buf.push(meta(now, seq, ts, true), VP8_INTER_START);
        }
        assert!(
            buf.pop(now, TIMEOUT).is_none(),
            "no keyframe: wait for NACK repair"
        );
        for seq in 2..=9 {
            buf.push(meta(now, seq, 100 + seq * 40, true), VP8_INTER_START);
        }
        let mut emitted = Vec::new();
        while let Some(dep) = buf.pop(now, TIMEOUT) {
            emitted.push(*dep.unwrap().seq_range().start());
        }
        let expect: Vec<SeqNo> = (2..=13).map(SeqNo::from).collect();
        assert_eq!(
            emitted, expect,
            "repaired frames are emitted in order, none dropped"
        );
    }

    // VP9 flexible-mode descriptor: I|P|L|F|B|E|V|Z, 7-bit picture id,
    // layer byte TID(3)|U|SID(3)|D, then one P_DIFF byte when P=1.
    fn vp9_packet(pid: u8, sid: u8, inter: bool, upper_depends: bool) -> Vec<u8> {
        let mut byte0 = 0x80 | 0x20 | 0x10 | 0x08 | 0x04; // I L F B E
        if inter {
            byte0 |= 0x40;
        }
        let mut p = vec![byte0, pid & 0x7f, (sid << 1) | u8::from(upper_depends)];
        if inter {
            p.push(1 << 1); // P_DIFF = 1, N = 0
        }
        // VP9 uncompressed header: frame marker 0b10, profile 0, frame type bit.
        p.push(if inter { 0x84 } else { 0x80 });
        p.extend_from_slice(&[sid, sid]);
        p
    }

    fn vp9() -> DepacketizingBuffer {
        DepacketizingBuffer::new(CodecDepacketizer::Vp9(Vp9Depacketizer::default()), 30)
    }

    #[test]
    fn vp9_svc_keyframe_picture_after_gap_is_emitted_with_all_spatial_layers() {
        let now = Instant::now();
        let mut buf = vp9();
        buf.push(meta(now, 1, 100, false), vp9_packet(1, 0, false, false));
        buf.push(meta(now, 2, 100, true), vp9_packet(1, 1, false, true));
        assert!(buf.pop(now, TIMEOUT).unwrap().is_ok());
        // 3..=6 lost; an inter picture (two layers) waits.
        buf.push(meta(now, 7, 400, false), vp9_packet(4, 0, true, false));
        buf.push(meta(now, 8, 400, true), vp9_packet(4, 1, true, true));
        assert!(buf.pop(now, TIMEOUT).is_none());
        // Keyframe picture: base P=0 SID=0, upper SID=1 inter-layer predicted.
        buf.push(meta(now, 9, 500, false), vp9_packet(5, 0, false, false));
        buf.push(meta(now, 10, 500, true), vp9_packet(5, 1, false, true));
        let dep = buf.pop(now, TIMEOUT).expect("keyframe picture").unwrap();
        let CodecExtra::Vp9(extra) = dep.codec_extra else {
            panic!("vp9 extra");
        };
        assert!(extra.is_keyframe);
        assert_eq!(dep.seq_range(), SeqNo::from(9)..=SeqNo::from(10));
        assert!(extra.layers_scheme[0].is_some() && extra.layers_scheme[1].is_some());
    }

    #[test]
    fn vp9_upper_layer_without_its_base_is_not_a_skip_target() {
        let now = Instant::now();
        let mut buf = vp9();
        buf.push(meta(now, 1, 100, false), vp9_packet(1, 0, false, false));
        buf.push(meta(now, 2, 100, true), vp9_packet(1, 1, false, true));
        assert!(buf.pop(now, TIMEOUT).unwrap().is_ok());
        buf.push(meta(now, 7, 400, true), vp9_packet(4, 0, true, false));
        assert!(buf.pop(now, TIMEOUT).is_none());
        // Keyframe picture whose base layer packet (9) was lost: only SID=1 (P=0) arrives.
        buf.push(meta(now, 10, 500, true), vp9_packet(5, 1, false, true));
        assert!(
            buf.pop(now, TIMEOUT).is_none(),
            "a SID>0 intra layer depends on its base and is not independently decodable"
        );
    }

    #[test]
    fn opus_after_a_gap_is_unchanged_and_waits_for_the_reordering_timeout() {
        let now = Instant::now();
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Opus(OpusDepacketizer), 30);
        buf.push(meta(now, 1, 960, true), [0xF8, 0x01]);
        assert!(buf.pop(now, Some(Duration::from_secs(1))).is_some());
        buf.push(meta(now, 5, 4_800, true), [0xF8, 0x05]);
        assert!(
            buf.pop(now, Some(Duration::from_secs(1))).is_none(),
            "audio still waits for repair"
        );
        let later = now + Duration::from_millis(1_001);
        let dep = buf
            .pop(later, Some(Duration::from_secs(1)))
            .unwrap()
            .unwrap();
        assert_eq!(dep.seq_range(), SeqNo::from(5)..=SeqNo::from(5));
    }

    #[test]
    fn opted_in_opus_reorders_short_gaps_and_resumes_immediately_after_an_outage() {
        let now = Instant::now();
        let wait = Some(Duration::from_millis(40));
        let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Opus(OpusDepacketizer), 15);
        let packet = |received_ms, seq, source_ms| {
            let mut packet = meta(now + Duration::from_millis(received_ms), seq, 0, false);
            packet.time = MediaTime::from_millis(source_ms);
            packet.header.ssrc = Ssrc::from(55);
            packet
        };
        buf.push_media(packet(0, 1, 20), [0xf8, 1], true, 0);
        assert!(buf.pop(now, wait).is_some());

        buf.push_media(packet(30, 3, 60), [0xf8, 3], true, 0);
        assert!(buf.pop(now + Duration::from_millis(30), wait).is_none());
        buf.push_media(packet(38, 2, 40), [0xf8, 2], false, 0);
        for sequence in 2u64..=3 {
            let out = buf
                .pop(now + Duration::from_millis(38), wait)
                .unwrap()
                .unwrap();
            assert_eq!(out.seq_range(), sequence.into()..=sequence.into());
        }

        let resumed = now + Duration::from_millis(970);
        buf.push_media(packet(970, 50, 1000), [0xf8, 50], true, 0);
        let out = buf.pop(resumed, wait).unwrap().unwrap();
        assert_eq!(out.seq_range(), SeqNo::from(50)..=SeqNo::from(50));
        assert!(!out.contiguous, "preserve the missing RTP sequence range");
    }

    #[test]
    fn opted_in_opus_requires_same_source_and_matching_clock_advance() {
        let now = Instant::now();
        let wait = Some(Duration::from_millis(40));
        let packet = |received_ms, seq, source_ms, ssrc| {
            let mut packet = meta(now + Duration::from_millis(received_ms), seq, 0, false);
            packet.time = MediaTime::from_millis(source_ms);
            packet.header.ssrc = Ssrc::from(ssrc);
            packet
        };
        for (next, primary) in [
            (packet(960, 49, 980, 66), true),
            (packet(960, 49, 20, 55), true),
            (packet(30, 49, 980, 55), true),
            (packet(960, 49, 1300, 55), true),
            (packet(960, 49, 980, 55), false),
        ] {
            let mut buf = DepacketizingBuffer::new(CodecDepacketizer::Opus(OpusDepacketizer), 15);
            buf.push_media(packet(0, 1, 20, 55), [0xf8, 1], true, 0);
            assert!(buf.pop(now, wait).is_some());
            let received = next.received;
            buf.push_media(next, [0xf8, 49], primary, 0);
            assert!(buf.pop(received, wait).is_none());
        }
    }

    #[test]
    fn h264_idr_after_a_gap_is_unchanged_and_waits() {
        let now = Instant::now();
        let mut buf =
            DepacketizingBuffer::new(CodecDepacketizer::H264(H264Depacketizer::default()), 30);
        // Single NAL unit packets: 0x65 = IDR slice, 0x41 = non-IDR slice.
        buf.push(meta(now, 1, 100, true), [0x65, 0x88, 0x84]);
        assert!(buf.pop(now, TIMEOUT).is_some());
        buf.push(meta(now, 5, 500, true), [0x41, 0x9A, 0x00]);
        assert!(buf.pop(now, TIMEOUT).is_none());
        buf.push(meta(now, 6, 600, true), [0x65, 0x88, 0x84]);
        assert!(
            buf.pop(now, TIMEOUT).is_none(),
            "H.264 keeps the upstream hold-back behaviour (no skip-ahead)"
        );
    }
}
