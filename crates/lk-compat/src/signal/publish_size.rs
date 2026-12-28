use super::encode::Inbound;
use crate::sip::wire::{PreservedMessage, WireError};
use rtc_core::session::SessionRequest;

// Go measures the merged submessage including unknown fields. Measuring
// the typed prost projection loses those bytes, while measuring the whole
// frame would charge unrelated envelope fields to the publication.
fn measured_size(raw: &[u8], field: &str) -> Result<usize, WireError> {
    let envelope = PreservedMessage::decode("livekit.SignalRequest", raw)?;
    let publish = envelope
        .nested(field)
        .ok_or(WireError::Traversal("missing track publication"))?;
    Ok(publish.encode_to_vec().len())
}

pub(crate) fn account(inbound: &mut Inbound, raw: &[u8]) -> Result<(), WireError> {
    match inbound {
        Inbound::Forward(SessionRequest::PublishDataTrack(request)) => {
            request.description_size = measured_size(raw, "publish_data_track_request")?;
        }
        Inbound::Forward(SessionRequest::AddTrack(request)) => {
            request.description_size = measured_size(raw, "add_track")?;
        }
        _ => {}
    }
    Ok(())
}

#[test]
fn publish_size_counts_nested_unknowns_but_excludes_envelope() {
    // Field 19 contains a handle and an unknown field 100. Another
    // unknown field belongs to the outer SignalRequest.
    let raw = [0x9a, 1, 5, 8, 1, 0xa0, 6, 1, 0xa0, 6, 1];
    assert_eq!(measured_size(&raw, "publish_data_track_request").unwrap(), 5);
    let media = [0x22, 6, 10, 1, b'a', 0xa0, 6, 1, 0xa0, 6, 1];
    assert_eq!(measured_size(&media, "add_track").unwrap(), 6);
}
