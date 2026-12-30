use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use crate::io::DATAGRAM_MAX_PACKET_SIZE;
use crate::rtp_::SeqNo;

use super::RtpPacket;
use super::rtx_cache_buf::EvictingBuffer;

const RTX_CACHE_SIZE_QUANTIZER: usize = 25;
const RTX_CACHE_QUANTIZE_SLOTS: usize = DATAGRAM_MAX_PACKET_SIZE / RTX_CACHE_SIZE_QUANTIZER;

// Primary-SSRC probing consumes wire sequence numbers but no repair slots.
// Each contiguous burst needs only one range, regardless of its byte count.
#[derive(Debug)]
struct PaddingRun {
    first: u64,
    last: u64,
    skipped: u64,
}

#[derive(Debug)]
pub(crate) struct RtxCache {
    // Data, new additions here probably need to be cleared in [`clear`].
    packet_by_seq_no: EvictingBuffer<RtpPacket>,
    padding: VecDeque<PaddingRun>,
    retired_through: Option<u64>,

    // Technically we want [Option<SeqNo>; X] to indicate the absence of
    // a SeqNo. However We can half the storage space by using the sentinel
    // values SeqNo::MAX to indicate None
    seq_no_by_quantized_size: [SeqNo; RTX_CACHE_QUANTIZE_SLOTS],
}

impl RtxCache {
    pub fn new(max_packet_count: usize, max_packet_age: Duration) -> Self {
        Self {
            packet_by_seq_no: EvictingBuffer::new(10, max_packet_age, max_packet_count),
            padding: VecDeque::new(),
            retired_through: None,
            seq_no_by_quantized_size: [SeqNo::MAX; RTX_CACHE_QUANTIZE_SLOTS],
        }
    }

    pub fn capacity(&self) -> usize {
        self.packet_by_seq_no.max_size()
    }

    pub fn exclude_primary_padding(&mut self, seq: u64) {
        let Some(head) = self.last_cached_seq_no() else {
            return;
        };
        if seq <= *head {
            return;
        }
        if let Some(run) = self.padding.back_mut() {
            if seq == run.last + 1 {
                run.last = seq;
                run.skipped += 1;
                return;
            }
        }
        let skipped = self.padding.back().map_or(1, |run| run.skipped + 1);
        self.padding.push_back(PaddingRun {
            first: seq,
            last: seq,
            skipped,
        });
        // Go newSequencer keeps ceil(size/2) closed media ranges plus
        // the open tail. Each distinct padding burst closes one range.
        if self.padding.len() > self.capacity().div_ceil(2).max(1) {
            self.retired_through = self.padding.pop_front().map(|run| run.last);
        }
    }

    pub fn media_position(&self, seq: u64) -> Option<u64> {
        let Some(latest) = self.padding.back() else {
            return Some(seq);
        };
        if seq > latest.last {
            return Some(seq - latest.skipped);
        }
        if self.retired_through.is_some_and(|end| seq <= end) {
            return None;
        }
        let index = self.padding.partition_point(|run| run.first <= seq);
        if index == 0 {
            let first = &self.padding[0];
            let offset = first.skipped - (first.last - first.first + 1);
            return seq.checked_sub(offset);
        }
        let run = &self.padding[index - 1];
        (seq > run.last).then(|| seq - run.skipped)
    }

    pub fn cache_sent_packet(&mut self, packet: RtpPacket, now: Instant) {
        assert!(packet.nackable);
        let Some(position) = self.media_position(*packet.seq_no) else {
            return;
        };
        let quantized_size = packet.payload.len() / RTX_CACHE_SIZE_QUANTIZER;
        self.packet_by_seq_no.push(position, now, packet);
        // Late repairs can fill a hole or fall outside the cache window.
        // Neither should displace a newer probe candidate of the same size.
        if let Some(slot) = self.seq_no_by_quantized_size.get_mut(quantized_size)
            && (slot.is_max() || position > **slot)
            && self.packet_by_seq_no.contains(position)
        {
            *slot = position.into();
        }
        self.remove_old_packets(now);
    }

    pub fn last_cached_seq_no(&self) -> Option<SeqNo> {
        let highest = self.packet_by_seq_no.highest_position()?;
        let head = self
            .padding
            .back()
            .map_or(highest, |run| (highest + run.skipped).max(run.last));
        Some(head.into())
    }

    pub fn get_cached_packet_by_seq_no(&mut self, seq_no: SeqNo) -> Option<&mut RtpPacket> {
        let position = self.media_position(*seq_no)?;
        self.packet_by_seq_no
            .get_mut(position)
            .filter(|pkt| pkt.seq_no == seq_no)
    }

    pub fn get_cached_packet_smaller_than(&mut self, max_size: usize) -> Option<&mut RtpPacket> {
        let quantized_size = (max_size / RTX_CACHE_SIZE_QUANTIZER).min(RTX_CACHE_QUANTIZE_SLOTS);

        let seq_no = self.seq_no_by_quantized_size[..quantized_size]
            .iter()
            .rev()
            .filter(|seq_no| !seq_no.is_max())
            .find(|seq_no| {
                self.packet_by_seq_no.get(***seq_no).is_some_and(|packet| {
                    self.retired_through.is_none_or(|end| *packet.seq_no > end)
                })
            })?;

        self.packet_by_seq_no.get_mut(**seq_no)
    }

    fn remove_old_packets(&mut self, now: Instant) {
        self.packet_by_seq_no.maybe_evict(now);
    }

    pub(crate) fn last_packet(&self) -> Option<&[u8]> {
        let packet = self.packet_by_seq_no.last()?;
        Some(packet.payload.as_ref())
    }

    pub(crate) fn clear(&mut self) {
        self.packet_by_seq_no.clear();
        self.padding.clear();
        self.retired_through = None;
        self.seq_no_by_quantized_size = [SeqNo::MAX; RTX_CACHE_QUANTIZE_SLOTS];
    }
}

#[cfg(test)]
mod test {
    use crate::rtp_::MediaTime;
    use crate::rtp_::RtpHeader;

    use super::*;

    fn after(now: Instant, millis: u64) -> Instant {
        now + Duration::from_millis(millis)
    }

    fn packet(now: Instant, seq_no: u64, millis: u64) -> RtpPacket {
        RtpPacket {
            header: RtpHeader::default(),
            seq_no: seq_no.into(),
            time: MediaTime::from_90khz(0),
            payload: millis.to_be_bytes().into(),
            vp8_patch: None,
            source_at: after(now, millis),
            timestamp: after(now, millis),
            last_sender_info: None,
            nackable: true,
        }
    }

    #[test]
    fn sparse_padding_offsets_retire_without_aliasing_media_or_surviving_reset() {
        let now = Instant::now();
        // Go newSequencer + RangeMap.ExcludeRange, two padding packets
        // after each media packet. Odd capacities round up.
        for (size, oldest) in [(2, 130), (3, 127), (4, 127), (5, 124), (500, 100)] {
            let mut cache = RtxCache::new(size, Duration::MAX);
            for seq in (100u64..=130).step_by(3) {
                let mut media = packet(now, seq, seq);
                if seq == 130 {
                    media.payload = vec![0; 50].into();
                }
                cache.cache_sent_packet(media, now);
                cache.exclude_primary_padding(seq + 1);
                cache.exclude_primary_padding(seq + 2);
            }
            for seq in 100u64..=132 {
                assert_eq!(
                    cache.get_cached_packet_by_seq_no(seq.into()).is_some(),
                    seq >= oldest && (seq - 100) % 3 == 0,
                    "capacity {size}, wire sequence {seq}"
                );
            }
            // A size-based probe cannot revive a retired mapping.
            assert_eq!(cache.get_cached_packet_smaller_than(25).is_some(), oldest <= 127);
            cache.clear();
            cache.cache_sent_packet(packet(now, 1, 1), now);
            assert_eq!(cache.media_position(1), Some(1));
            assert_eq!(cache.last_cached_seq_no(), Some(1.into()));
        }
    }

    #[test]
    fn late_repairs_do_not_displace_newer_probe_payloads() {
        let now = Instant::now();
        let mut cache = RtxCache::new(3, Duration::MAX);
        for seq in [65533, 65536, 65535, 65532] {
            cache.cache_sent_packet(packet(now, seq, 0), now);
        }
        assert!(cache.get_cached_packet_by_seq_no(65535.into()).is_some());
        assert!(cache.get_cached_packet_by_seq_no(65532.into()).is_none());
        assert_eq!(*cache.get_cached_packet_smaller_than(1000).unwrap().seq_no, 65536);

        let mut large = packet(now, 65537, 0);
        large.payload = vec![0; DATAGRAM_MAX_PACKET_SIZE].into();
        cache.cache_sent_packet(large, now);
        assert!(cache.get_cached_packet_by_seq_no(65537.into()).is_some());
        assert_eq!(*cache.get_cached_packet_smaller_than(4096).unwrap().seq_no, 65536);
    }

    #[test]
    fn rtx_cache_0_sized() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(0, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_by_seq_no(1.into())
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(1000)
        );
    }

    #[test]
    fn rtx_cache_0_duration() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(10, Duration::from_secs(0));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(1.into()));
        assert_eq!(None, rtx_cache.get_cached_packet_smaller_than(1000));
    }

    #[test]
    fn rtx_cache_1_sized() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(1, Duration::from_secs(3));
        rtx_cache.cache_sent_packet(packet(now, 1, 10), after(now, 10));
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_by_seq_no(1.into())
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(1000)
        );
        assert_eq!(
            Some(&mut packet(now, 1, 10)),
            rtx_cache.get_cached_packet_smaller_than(25)
        );
        assert_eq!(None, rtx_cache.get_cached_packet_smaller_than(24));
        rtx_cache.cache_sent_packet(packet(now, 2, 20), after(now, 20));
        assert_eq!(
            Some(&mut packet(now, 2, 20)),
            rtx_cache.get_cached_packet_by_seq_no(2.into())
        );
    }

    #[test]
    fn rtx_cache_100_sized_backwards() {
        let now = Instant::now();
        let mut rtx_cache = RtxCache::new(100, Duration::from_secs(3));

        for i in 1..=200 {
            let seq_no = 201 - i;
            let pkt = packet(now, seq_no, (201 - i) * 10);
            let now = after(now, i * 10);
            rtx_cache.cache_sent_packet(pkt, now);
        }

        assert_eq!(
            Some(&mut packet(now, 200, 2000)),
            rtx_cache.get_cached_packet_by_seq_no(200.into())
        );
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(100.into()));
        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(101.into()));
    }

    #[test]
    fn rtx_cache_eviction() {
        let now = Instant::now();
        // Cache can take all entries
        let mut rtx_cache = RtxCache::new(400, Duration::from_secs(1));
        for i in 1..=200 {
            let seq_no = i;
            let pkt = packet(now, seq_no, i * 10);
            let now = after(now, i * 10);
            rtx_cache.cache_sent_packet(pkt, now);
        }

        assert_eq!(None, rtx_cache.get_cached_packet_by_seq_no(99.into()));

        assert_eq!(
            Some(&mut packet(now, 100, 1000)),
            rtx_cache.get_cached_packet_by_seq_no(100.into())
        );
        assert_eq!(
            Some(&mut packet(now, 200, 2000)),
            rtx_cache.get_cached_packet_by_seq_no(200.into())
        );
    }
}
