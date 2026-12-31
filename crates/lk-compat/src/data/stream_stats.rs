//! Participant stream headers, matching pkg/telemetry/prometheus/datapacket.go.
use lk_protocol::livekit::data_stream::{Header, header::ContentHeader};
use std::{collections::BTreeMap, sync::Mutex};

pub const DESTINATIONS: [i64; 9] = [1, 2, 3, 4, 5, 10, 15, 25, 50];
pub const BYTES: [i64; 10] = [
    128, 512, 2048, 8192, 32768, 131072, 524288, 2097152, 8388608, 33554432,
];

#[derive(Clone)]
pub struct Histogram<const N: usize> {
    pub buckets: [u64; N],
    pub sum: f64,
    pub count: u64,
}

impl<const N: usize> Default for Histogram<N> {
    fn default() -> Self {
        Self {
            buckets: [0; N],
            sum: 0.0,
            count: 0,
        }
    }
}

impl<const N: usize> Histogram<N> {
    fn observe(&mut self, value: u64, bounds: &[i64; N]) {
        self.count += 1;
        self.sum += value as f64;
        for (count, bound) in self.buckets.iter_mut().zip(bounds) {
            *count += u64::from(value <= *bound as u64);
        }
    }
}

#[derive(Clone, Default)]
pub struct StreamRow {
    pub destinations: Histogram<{ DESTINATIONS.len() }>,
    pub bytes: Histogram<{ BYTES.len() }>,
}

// Only three header kinds and six MIME groups. Never retain client-provided labels.
type Rows = BTreeMap<(&'static str, &'static str), StreamRow>;
#[derive(Default)]
pub struct StreamStats(Mutex<Rows>);

impl StreamStats {
    pub fn snapshot(&self) -> Rows {
        self.0.lock().unwrap().clone()
    }

    pub(super) fn record(&self, header: &Header, destinations: usize) {
        let kind = match &header.content_header {
            Some(ContentHeader::TextHeader(_)) => "text",
            Some(ContentHeader::ByteHeader(_)) => "bytes",
            None => "unknown",
        };
        let prefix = header.mime_type.split('/').next().unwrap_or_default();
        let mime = ["text", "image", "application", "audio", "video"]
            .into_iter()
            .find(|s| prefix.eq_ignore_ascii_case(s))
            .unwrap_or("unknown");
        let mut rows = self.0.lock().unwrap();
        let row = rows.entry((mime, kind)).or_default();
        row.destinations.observe(destinations as u64, &DESTINATIONS);
        if let Some(length) = header.total_length {
            row.bytes.observe(length, &BYTES);
        }
    }
}
