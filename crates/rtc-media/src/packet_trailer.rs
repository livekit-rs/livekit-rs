//! Subscriber-specific LKTS removal on packetized RTP, before RTX and FlexFEC.
use std::sync::Arc;
use str0m::{format::Codec, media::PayloadFilter};

pub(crate) fn layer_filter(last: bool) -> PayloadFilter {
    if last {
        PayloadFilter(|p, _| strip(p, true, 0))
    } else {
        PayloadFilter(|p, marker| strip(p, marker, 0))
    }
}

pub(crate) fn filter(codec: Codec) -> PayloadFilter {
    match codec {
        Codec::Vp9 => PayloadFilter(|p, marker| {
            let end = p.first().is_some_and(|b| b & 0x04 != 0);
            strip(p, marker || end, 0);
        }),
        Codec::H264 => PayloadFilter(|p, marker| {
            let stap = p.first().is_some_and(|b| b & 0x1f == 24);
            strip(p, marker, usize::from(stap));
        }),
        Codec::H265 => PayloadFilter(|p, marker| {
            let ap = p.len() >= 2 && (p[0] >> 1) & 0x3f == 48;
            strip(p, marker, if ap { 2 } else { 0 });
        }),
        _ => layer_filter(false),
    }
}

fn strip(payload: &mut Arc<[u8]>, end: bool, aggregation_header: usize) {
    if !end || payload.len() < 5 || !payload.ends_with(b"LKTS") {
        return;
    }
    let n = usize::from(!payload[payload.len() - 5]);
    if !(5..=payload.len()).contains(&n) {
        return;
    }
    let keep = payload.len() - n;
    if aggregation_header == 0 {
        *payload = Arc::from(&payload[..keep]);
        return;
    }
    // The final length includes the trailer. Validate the whole aggregation
    // before copying so malformed input cannot mutate other subscribers' data.
    let mut offset = aggregation_header;
    while let Some(bytes) = payload.get(offset..offset + 2) {
        let size = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        let next = offset + 2 + size;
        if next == payload.len() && size > n {
            let mut out: Arc<[u8]> = Arc::from(&payload[..keep]);
            Arc::get_mut(&mut out).unwrap()[offset..offset + 2]
                .copy_from_slice(&((size - n) as u16).to_be_bytes());
            *payload = out;
            return;
        }
        offset = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_trailer_requires_end_and_valid_envelope() {
        let original: Arc<[u8]> = Arc::from(&b"abc\xfaLKTS"[..]);
        let mut p = original.clone();
        filter(Codec::Vp8).0(&mut p, false);
        assert!(Arc::ptr_eq(&p, &original));
        layer_filter(true).0(&mut p, false);
        assert_eq!(&*p, b"abc");
        assert_eq!(&*original, b"abc\xfaLKTS");
        let mut vp9 = Arc::from(&b"\x04abc\xfaLKTS"[..]);
        filter(Codec::Vp9).0(&mut vp9, false);
        assert_eq!(&*vp9, b"\x04abc");
        for bytes in [b"abc\xffLKTS", b"abc\x01LKTS", b"abc\xfaLKTX"] {
            let mut p = Arc::from(&bytes[..]);
            filter(Codec::Vp8).0(&mut p, true);
            assert_eq!(&*p, bytes);
        }
    }

    #[test]
    fn packet_trailer_adjusts_only_the_last_complete_aggregation_unit() {
        for (codec, prefix) in [(Codec::H264, &b"\x78"[..]), (Codec::H265, &b"\x60\x01"[..])] {
            for size in [5, 6, 7, 8, 9] {
                let mut bytes = prefix.to_vec();
                bytes.extend_from_slice(&[0, 1, 42, 0, size]);
                bytes.extend_from_slice(b"ab\xfaLKTS");
                let mut p = Arc::from(bytes.as_slice());
                filter(codec).0(&mut p, true);
                if size == 7 {
                    assert_eq!(&p[prefix.len()..], b"\0\x01*\0\x02ab");
                } else {
                    assert_eq!(&*p, bytes.as_slice());
                }
            }
        }
    }
}
