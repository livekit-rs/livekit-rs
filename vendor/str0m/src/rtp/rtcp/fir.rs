use super::list::private::WordSized;
use super::{FeedbackMessageType, PayloadType, ReportList, RtcpHeader, RtcpPacket, RtcpType, Ssrc};

/// Full Intra Request (FIR).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fir {
    /// Sender of this feedback. Mostly irrelevant, but part of RTCP packets.
    pub sender_ssrc: Ssrc,
    /// Common media source SSRC, separate from the targets in the FCI.
    pub media_ssrc: Ssrc,
    /// The streams needing a full codec restart.
    pub reports: ReportList<FirEntry>,
}

/// Entry reported needing a codec restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FirEntry {
    /// The SSRC needing a full codec restart.
    pub ssrc: Ssrc,
    /// Counter keeping track of which restart request this is.
    pub seq_no: u8,
}

impl RtcpPacket for Fir {
    fn header(&self) -> RtcpHeader {
        RtcpHeader {
            rtcp_type: RtcpType::PayloadSpecificFeedback,
            feedback_message_type: FeedbackMessageType::PayloadFeedback(
                PayloadType::FullIntraRequest,
            ),
            words_less_one: (self.length_words() - 1) as u16,
        }
    }

    fn length_words(&self) -> usize {
        // header
        // sender SSRC
        // media SSRC
        // reports * FirEntry: SSRC + seqNo
        1 + 1 + 1 + self.reports.len() * 2
    }

    fn write_to(&self, buf: &mut [u8]) -> usize {
        self.header().write_to(&mut buf[..4]);

        buf[4..8].copy_from_slice(&self.sender_ssrc.to_be_bytes());

        buf[8..12].copy_from_slice(&self.media_ssrc.to_be_bytes());

        let mut buf = &mut buf[12..];
        for r in &self.reports {
            buf[0..4].copy_from_slice(&r.ssrc.to_be_bytes());
            buf[4..8].copy_from_slice(&[r.seq_no, 0, 0, 0]);
            buf = &mut buf[8..];
        }

        4 + 4 + 4 + self.reports.len() * 8
    }
}

impl WordSized for FirEntry {
    fn word_size(&self) -> usize {
        2
    }
}

impl Fir {
    pub(super) fn parse_entries(entries: &[u8]) -> ReportList<FirEntry> {
        let mut reports = ReportList::new();
        for buf in entries.chunks_exact(8).take(31) {
            let ssrc = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]).into();
            let seq_no = buf[4];
            reports.push(FirEntry { ssrc, seq_no });
        }
        reports
    }
}

impl<'a> TryFrom<&'a [u8]> for Fir {
    type Error = &'static str;

    fn try_from(buf: &'a [u8]) -> Result<Self, Self::Error> {
        if buf.len() < 16 {
            return Err("Fir less than 16 bytes");
        }

        let sender_ssrc = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]).into();
        let media_ssrc = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]).into();

        let reports = Self::parse_entries(&buf[8..]);

        Ok(Fir {
            sender_ssrc,
            media_ssrc,
            reports,
        })
    }
}
