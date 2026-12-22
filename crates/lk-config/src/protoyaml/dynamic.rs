//! Wire capture of a validated protocol projection subtree.
//!
//! `RoomEgress.room_egress` is a whole `livekit.StartEgressRequest`
//! (`protocol@74479d5d egress/auto.go:29-33` forwards it verbatim with only `room_name` replaced), and
//! that message is deeper than any configuration DTO mirror: `MediaSource`, `EncodingOptions` and the
//! `S3Upload.metadata` map all sit under it. The node read here is the output of the descriptor
//! decoder in `super::decode`, so re-encoding it against the same descriptor accepts exactly what the
//! projection accepted and nothing more.
use super::node::{Node, Value};
use prost_reflect::{
    DynamicMessage, FieldDescriptor, Kind, MapKey, MessageDescriptor, Value as Refl,
};

/// The type of the v2 room arm.
pub(super) const START_EGRESS: &str = "livekit.StartEgressRequest";

/// `node` encoded as `type_name` protobuf wire bytes.
pub(super) fn wire(node: &Node, type_name: &str) -> Result<Vec<u8>, String> {
    use prost_reflect::prost::Message;
    let descriptor = lk_protocol::json::descriptor_pool()
        .get_message_by_name(type_name)
        .ok_or_else(|| format!("unknown descriptor {type_name}"))?;
    Ok(message(&descriptor, node)?.encode_to_vec())
}

/// The value of `field` in a mapping node, keyed by the canonical descriptor name the projection
/// wrote (`decode.rs:143-144`).
pub(super) fn child<'a>(node: &'a Node, field: &str) -> Option<&'a Node> {
    match &node.value {
        Value::Map(entries) => entries
            .iter()
            .find(|(key, _)| key.text() == field)
            .map(|(_, value)| value),
        _ => None,
    }
}

fn message(descriptor: &MessageDescriptor, node: &Node) -> Result<DynamicMessage, String> {
    let mut out = DynamicMessage::new(descriptor.clone());
    if node.null() {
        return Ok(out);
    }
    let Value::Map(entries) = &node.value else {
        return Err(mismatch(node, descriptor.full_name(), "mapping"));
    };
    for (key, value) in entries {
        let Some(field) = descriptor.get_field_by_name(key.text()) else {
            return Err(format!(
                "field {} is not part of {}",
                key.text(),
                descriptor.full_name()
            ));
        };
        out.set_field(&field, field_value(&field, value)?);
    }
    Ok(out)
}

fn field_value(field: &FieldDescriptor, node: &Node) -> Result<Refl, String> {
    if field.is_map() {
        let Value::Map(entries) = &node.value else {
            return Err(mismatch(node, field.full_name(), "mapping"));
        };
        let Kind::Message(entry) = field.kind() else {
            unreachable!("is_map requires a map-entry message kind");
        };
        let key_kind = entry.get_field(1).expect("map entry key").kind();
        let value_field = entry.get_field(2).expect("map entry value");
        let mut out = std::collections::HashMap::new();
        for (key, value) in entries {
            out.insert(map_key(&key_kind, key)?, single(value, &value_field)?);
        }
        return Ok(Refl::Map(out));
    }
    if field.is_list() {
        let Value::Seq(items) = &node.value else {
            return Err(mismatch(node, field.full_name(), "sequence"));
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(single(item, field)?);
        }
        return Ok(Refl::List(out));
    }
    single(node, field)
}

fn single(node: &Node, field: &FieldDescriptor) -> Result<Refl, String> {
    if let Kind::Message(inner) = field.kind() {
        return Ok(Refl::Message(message(&inner, node)?));
    }
    scalar(node, &field.kind(), field.full_name())
}

fn map_key(kind: &Kind, node: &Node) -> Result<MapKey, String> {
    let Value::Scalar(text, ..) = &node.value else {
        return Err(mismatch(node, "map key", "scalar"));
    };
    let number = || -> Result<i128, String> {
        integer(text).ok_or_else(|| format!("map key {text} is not an integer"))
    };
    Ok(match kind {
        Kind::Bool => MapKey::Bool(text.as_str() == "true"),
        Kind::String => MapKey::String(text.clone()),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            MapKey::I32(i32::try_from(number()?).map_err(|_| key_range(text))?)
        }
        Kind::Uint32 | Kind::Fixed32 => {
            MapKey::U32(u32::try_from(number()?).map_err(|_| key_range(text))?)
        }
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            MapKey::I64(i64::try_from(number()?).map_err(|_| key_range(text))?)
        }
        Kind::Uint64 | Kind::Fixed64 => {
            MapKey::U64(u64::try_from(number()?).map_err(|_| key_range(text))?)
        }
        _ => return Err(format!("{text} is not a valid map key kind")),
    })
}

fn key_range(text: &str) -> String {
    format!("map key {text} is out of range")
}

fn scalar(node: &Node, kind: &Kind, at: &str) -> Result<Refl, String> {
    if node.null() {
        return Err(format!("{at} cannot be null"));
    }
    let text = match &node.value {
        // `decode.rs:319-335` keeps every float as exact f64 bits, already narrowed for `float`.
        Value::Float(bits) => {
            return match kind {
                Kind::Float => Ok(Refl::F32(f64::from_bits(*bits) as f32)),
                Kind::Double => Ok(Refl::F64(f64::from_bits(*bits))),
                _ => Err(mismatch(node, at, "number")),
            };
        }
        Value::Scalar(text, ..) => text.as_str(),
        _ => return Err(mismatch(node, at, "scalar")),
    };
    let number = || -> Result<i128, String> {
        integer(text).ok_or_else(|| format!("{at} is not an integer: {text}"))
    };
    Ok(match kind {
        Kind::Bool => match text {
            "true" => Refl::Bool(true),
            "false" => Refl::Bool(false),
            _ => return Err(format!("{at} is not a bool: {text}")),
        },
        Kind::Enum(_) => Refl::EnumNumber(i32::try_from(number()?).map_err(|_| range(at, text))?),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            Refl::I32(i32::try_from(number()?).map_err(|_| range(at, text))?)
        }
        Kind::Uint32 | Kind::Fixed32 => {
            Refl::U32(u32::try_from(number()?).map_err(|_| range(at, text))?)
        }
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            Refl::I64(i64::try_from(number()?).map_err(|_| range(at, text))?)
        }
        Kind::Uint64 | Kind::Fixed64 => {
            Refl::U64(u64::try_from(number()?).map_err(|_| range(at, text))?)
        }
        Kind::String => Refl::String(text.to_owned()),
        // `decode.rs:336-338` leaves a bytes field as its source text, which is base64.
        Kind::Bytes => {
            use base64::Engine as _;
            let raw = base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|error| format!("{at} is not base64: {error}"))?;
            Refl::Bytes(raw.into())
        }
        Kind::Message(_) | Kind::Float | Kind::Double => {
            return Err(mismatch(node, at, "scalar"));
        }
    })
}

fn range(at: &str, text: &str) -> String {
    format!("{at} value {text} is out of range")
}

fn integer(text: &str) -> Option<i128> {
    text.parse().ok()
}

fn mismatch(node: &Node, at: &str, want: &str) -> String {
    format!("{at} is a {}, not a {want}", node.kind())
}
