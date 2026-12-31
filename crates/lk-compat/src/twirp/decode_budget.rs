//! Decode-budget preflight for the API Twirp chain.
//!
//! Go mounts this as middleware (`livekit-server pkg/service/apibudget.go:34-75`): the body is read,
//! walked against the *input message descriptor* of the method named by the last two path segments,
//! and only an over-budget body is refused — `400 malformed` with
//! `"message exceeds structural complexity limit"` — before Twirp decodes it. Every other outcome
//! (unknown method, unexpected content type, malformed wire or JSON) falls through unchanged, so the
//! guard is invisible unless it fires.
//!
//! The axes mirrored here, from `pkg/utils/protobudget.go:30-44` and
//! `github.com/livekit/protocol utils/decodebudget`:
//!
//! * field occurrences, budgeted at `MaxFields = sizeLimit / limits.DecodeBytesPerField`
//!   (`pkg/limits/decode.go:31`). Protobuf: one per tag (`wire.go:193`) plus one per element of a
//!   packed scalar run (`wire.go:303`). protojson: one per object key, list element or map entry
//!   (`protojson.go:131/231/262`), and one per token of a value the descriptor does not explain
//!   (`protojson.go:344`).
//! * nesting depth, budgeted at `limits.MaxDecodeDepth = 32` (`pkg/limits/decode.go:41`), counted per
//!   nested message on the wire and per container in JSON.
//! * legacy group wire types are refused outright (`wire.go:201`). This is why Go answers a
//!   mis-aligned protobuf stream with the complexity message instead of a decode error.
//!
//! Binary allocation accounting models 64-bit generated Go structs, payloads,
//! merged messages, oneofs and container growth. JSON also charges reflection, tokens and temporary copies.
//!
//! Well-known types are the one JSON asymmetry that is approximated: protojson walks `Struct`,
//! `ListValue` and `Value` as their oneof/map contents (`protojson_wkt.go:105/121`), which charges
//! fewer counts than the token walk used here. No API request message of the five served services has
//! one of those fields — the only well-known types reachable are SIP `Duration`/`Timestamp`, which Go
//! also walks as an opaque value — so the approximation cannot be exercised through the API.

use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};
use std::collections::HashMap;

use super::codec::Codec;
use super::error::TwirpError;

/// `decodebudget.ErrMessageComplexity` rendered through `twirp.NewError(twirp.Malformed, ...)`.
pub const COMPLEXITY_MESSAGE: &str = "message exceeds structural complexity limit";

/// `utils.defaultDecodeSizeLimit`: a path without a configured size limit still gets a budget.
const DEFAULT_SIZE_LIMIT: u64 = 2 << 20;

/// `limits.DecodeBytesPerField`.
const BYTES_PER_FIELD: u64 = 8;

/// `limits.MaxDecodeDepth`.
const MAX_DEPTH: i32 = 32;

const MAX_TAG_NUMBER: u32 = 1 << 29;

/// Wire types (`google.golang.org/protobuf/encoding/protowire`).
const WT_VARINT: u32 = 0;
const WT_FIXED64: u32 = 1;
const WT_BYTES: u32 = 2;
const WT_START_GROUP: u32 = 3;
const WT_END_GROUP: u32 = 4;
const WT_FIXED32: u32 = 5;

/// The walk stopped without a budget violation: the body is malformed, so the guard stays silent and
/// the codec reports the decode error. The other error is a budget violation.
#[derive(Debug)]
enum Bail {
    Over,
    Stop,
}

type R<T> = std::result::Result<T, Bail>;

/// The input descriptor of `service`/`method`, or `None` when the pool does not know the method; Go
/// leaves such a request to Twirp (`apibudget.go:37-41`).
pub fn input_descriptor(service: &str, method: &str) -> Option<MessageDescriptor> {
    let service = lk_protocol::json::descriptor_pool().get_service_by_name(service)?;
    service
        .methods()
        .find(|m| m.name() == method)
        .map(|m| m.input())
}

/// Returns the Twirp error Go writes for an over-budget body, or `None` to let the request proceed.
pub fn check(
    codec: Codec,
    input: &MessageDescriptor,
    body: &[u8],
    size_limit: u64,
) -> Option<TwirpError> {
    let size_limit = if size_limit == 0 {
        DEFAULT_SIZE_LIMIT
    } else {
        size_limit
    };
    // Go newTally returns an invalid-configuration error when the field
    // limit rounds down to zero. Twirp intercepts only ErrMessageComplexity.
    if size_limit < BYTES_PER_FIELD {
        return None;
    }
    let mut walk = Walk {
        max_fields: (size_limit / BYTES_PER_FIELD) as i64,
        limit: usize::try_from(size_limit.saturating_mul(16)).unwrap_or(usize::MAX),
        ..Default::default()
    };
    let outcome = match codec {
        Codec::Protobuf => walk.wire(input, body, 1),
        Codec::Json => {
            let mut scan = Scan::new(body);
            match walk.next_json(&mut scan) {
                Ok(tok) => walk.json_message(input, &tok, 0, &mut scan),
                Err(bail) => Err(bail),
            }
        }
    };
    match outcome {
        Err(Bail::Over) => Some(TwirpError::malformed(COMPLEXITY_MESSAGE)),
        _ => None,
    }
}

/// The same walk for a websocket frame, which has no Twirp error to render: Go's `ReadRequest`
/// (`wsprotocol.go:130/137`) and `ReadWorkerMessage` (`:165/172`) return `ErrMessageComplexity` to their
/// read loops, and each loop ends the connection the way it ends an undecodable frame.
///
/// `size_limit` is the configured message-size limit; a non-positive one is `utils.DecodeBudget`'s default
/// case and gets the 2 MiB budget, exactly like `check`.
pub(crate) fn exceeded(
    input: &MessageDescriptor,
    json: bool,
    body: &[u8],
    size_limit: u64,
) -> bool {
    // Signal readers terminate on any validation error, including an
    // invalid budget. A zero size limit selects the default instead.
    if (1..BYTES_PER_FIELD).contains(&size_limit) {
        return true;
    }
    check(
        if json { Codec::Json } else { Codec::Protobuf },
        input,
        body,
        size_limit,
    )
    .is_some()
}

// Go's generated decoder on 64-bit targets. These are allocation costs from
// protocol/decodebudget.Proto.Estimate, not Rust struct sizes.
fn allocation(n: usize) -> usize {
    const CLASSES: &[usize] = &[
        0, 8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256, 288,
        320, 352, 384, 416, 448, 480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536,
        1792, 2048, 2304, 2688, 3072, 3200, 3456, 4096, 4864, 5376, 6144, 6528, 6784, 6912, 8192,
        9472, 9728, 10240, 10880, 12288, 13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576,
        27264, 28672, 32768,
    ];
    if n > 32768 {
        return n.next_multiple_of(8192);
    }
    CLASSES[CLASSES.partition_point(|&size| size < n)]
}

#[derive(Default)]
struct MessageCost {
    unknown: FieldCost,
    fields: HashMap<u32, FieldCost>,
    variants: HashMap<i32, u32>,
}

#[derive(Default)]
struct FieldCost {
    len: usize,
    capacity: usize,
    map_allocated: bool,
    child: Option<Box<MessageCost>>,
}

fn width(kind: &Kind) -> usize {
    match kind {
        Kind::Bool => 1,
        Kind::Int32
        | Kind::Sint32
        | Kind::Uint32
        | Kind::Float
        | Kind::Fixed32
        | Kind::Sfixed32
        | Kind::Enum(_) => 4,
        Kind::String => 16,
        Kind::Bytes => 24,
        _ => 8,
    }
}

fn pointers(kind: &Kind) -> bool {
    matches!(kind, Kind::String | Kind::Bytes | Kind::Message(_))
}

fn variant(field: &FieldDescriptor) -> Option<i32> {
    let raw = field.field_descriptor_proto();
    raw.oneof_index.filter(|_| !raw.proto3_optional())
}

// Generated Go open structs lay out fields in declaration order between
// MessageState and the unknown-fields slice plus size cache.
fn layout(desc: &MessageDescriptor) -> usize {
    let mut size = 8usize;
    let mut variants = Vec::new();
    for raw in &desc.descriptor_proto().field {
        let Some(field) = desc.get_field(raw.number() as u32) else {
            continue;
        };
        let bytes = if let Some(index) = variant(&field) {
            if variants.contains(&index) {
                continue;
            }
            variants.push(index);
            16
        } else if field.is_map() {
            8
        } else if field.is_list() || matches!(field.kind(), Kind::Bytes) {
            24
        } else if field.supports_presence() {
            8
        } else {
            width(&field.kind())
        };
        size = size.next_multiple_of(bytes.min(8)) + bytes;
    }
    allocation(size.next_multiple_of(8) + 32)
}

fn array_cost(bytes: usize, scanned: bool) -> (usize, usize) {
    let header = if scanned && (513..=32760).contains(&bytes) {
        8
    } else {
        0
    };
    let cost = allocation(bytes + header);
    (cost, cost - header)
}

impl FieldCost {
    fn append(&mut self, count: usize, elem: usize, scanned: bool) -> usize {
        self.len += count;
        if self.len <= self.capacity {
            return 0;
        }
        let mut next = self.capacity;
        if self.len > 2 * next {
            next = self.len;
        } else if next < 256 {
            next *= 2;
        } else {
            while next < self.len {
                next += (next + 768) / 4;
            }
        }
        let (cost, usable) = array_cost(next * elem, scanned);
        self.capacity = usable / elem;
        cost
    }

    fn element(&mut self, kind: &Kind, packed: Option<usize>) -> usize {
        match packed {
            None => self.append(1, width(kind), pointers(kind)),
            Some(0) => 0,
            Some(count) => {
                self.len += count;
                self.capacity = self.len;
                allocation(self.len * width(kind))
            }
        }
    }
}

// Go's generated map decoder boxes non-message keys and values and
// charges each entry as a new insertion, including duplicate keys.
fn map_cost(n: usize, key: &Kind, value: &Kind) -> usize {
    let slot = (width(key) + width(value)).next_multiple_of(8);
    let group = 8 * (1 + slot);
    let groups = |count| array_cost(count * group, pointers(key) || pointers(value)).0;
    let table = |slots| 32 + groups(slots / 8);
    let growth = match n {
        0 => groups(1),
        8 => table(16) + 8,
        14..896 if n % 7 == 0 && (n / 7).is_power_of_two() => table(n / 7 * 16),
        896 => 2 * table(1024) + allocation(16),
        1536.. if n % 768 == 0 && (n / 768).is_power_of_two() => {
            let tables = 2 * (n / 768);
            tables * table(1024) + allocation(tables * 8)
        }
        _ => 0,
    };
    let boxed = |kind: &Kind| {
        if matches!(kind, Kind::Message(_)) {
            0
        } else {
            2 * allocation(width(kind))
        }
    };
    growth + boxed(key) + boxed(value)
}

impl Walk {
    fn charge(&mut self, bytes: usize) -> R<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes.saturating_add(self.bytes / 20) > self.limit {
            return Err(Bail::Over);
        }
        Ok(())
    }

    fn message_cost(&mut self, desc: &MessageDescriptor) -> usize {
        if let Some(cost) = self.layouts.get(desc.full_name()) {
            return *cost;
        }
        let cost = layout(desc);
        self.layouts.insert(desc.full_name().to_owned(), cost);
        cost
    }
}

#[derive(Default)]
struct Walk {
    limit: usize,
    bytes: usize,
    layouts: HashMap<String, usize>,
    max_fields: i64,
    fields: i64,
}

impl Walk {
    /// `tally.count`: the first field over the budget rejects, so `MaxFields` itself is accepted.
    fn count(&mut self) -> R<()> {
        self.fields += 1;
        if self.fields > self.max_fields {
            Err(Bail::Over)
        } else {
            Ok(())
        }
    }

    // ---------------------------------------------------------------- protobuf

    fn wire(&mut self, desc: &MessageDescriptor, data: &[u8], depth: i32) -> R<()> {
        let root = self.message_cost(desc);
        self.charge(root)?;
        self.message(desc, data, depth, &mut MessageCost::default())
    }

    fn message(
        &mut self,
        desc: &MessageDescriptor,
        mut data: &[u8],
        depth: i32,
        state: &mut MessageCost,
    ) -> R<()> {
        if depth > MAX_DEPTH {
            return Err(Bail::Over);
        }
        while !data.is_empty() {
            let start = data.len();
            self.count()?;
            let Some((number, wt, consumed)) = read_tag(data) else {
                return Ok(());
            };
            data = &data[consumed..];
            if wt == WT_START_GROUP || wt == WT_END_GROUP {
                return Err(Bail::Over);
            }
            let field = desc.get_field(number);
            let (payload, consumed) = match consume_field(data, wt) {
                Some(v) => v,
                None => return Ok(()),
            };
            data = &data[consumed..];
            // A field the descriptor does not have, or has with another wire type, is kept as unknown:
            // counted once and never walked (`wire.go:227-238`).
            let Some(field) = field
                .as_ref()
                .filter(|f| wt == wire_type(&f.kind()) || (wt == WT_BYTES && is_packable(f)))
            else {
                if let Some(f) = field {
                    if f.is_map() {
                        let fs = state.fields.entry(number).or_default();
                        if !std::mem::replace(&mut fs.map_allocated, true) {
                            self.charge(48)?;
                        }
                    } else if let Some(index) = variant(&f)
                        && state.variants.get(&index) != Some(&number)
                    {
                        self.charge(allocation(width(&f.kind())))?;
                    }
                }
                self.charge(state.unknown.append(start - data.len(), 1, false))?;
                continue;
            };
            let kind = field.kind();
            let oneof = variant(field);
            if let Some(index) = oneof
                && let Some(old) = state.variants.insert(index, number)
                && old != number
            {
                state.fields.remove(&old);
            }
            if matches!(kind, Kind::String | Kind::Bytes) {
                self.charge(allocation(payload.len()))?;
            }
            if field.is_map() {
                let Kind::Message(entry) = kind else {
                    unreachable!()
                };
                let value = entry.map_entry_value_field().kind();
                let fs = state.fields.entry(number).or_default();
                if !std::mem::replace(&mut fs.map_allocated, true) {
                    self.charge(48)?;
                }
                self.charge(map_cost(
                    fs.len,
                    &entry.map_entry_key_field().kind(),
                    &value,
                ))?;
                fs.len += 1;
                if let Kind::Message(child) = value {
                    let cost = self.message_cost(&child);
                    self.charge(cost)?;
                }
                self.message(&entry, payload, depth + 1, &mut MessageCost::default())?;
            } else if field.is_list() {
                let packed = if wt == WT_BYTES && is_packable(field) {
                    let before = self.fields;
                    self.packed(wire_type(&kind), payload)?;
                    Some((self.fields - before) as usize)
                } else {
                    None
                };
                self.charge(
                    state
                        .fields
                        .entry(number)
                        .or_default()
                        .element(&kind, packed),
                )?;
                if let Kind::Message(child) = kind {
                    let cost = self.message_cost(&child);
                    self.charge(cost)?;
                    self.message(&child, payload, depth + 1, &mut MessageCost::default())?;
                }
            } else if let Kind::Message(child) = kind {
                let fs = state.fields.entry(number).or_default();
                if fs.child.is_none() && !desc.is_map_entry() {
                    let cost = self.message_cost(&child);
                    self.charge(cost + if oneof.is_some() { 8 } else { 0 })?;
                }
                self.message(
                    &child,
                    payload,
                    depth + 1,
                    fs.child.get_or_insert_with(Default::default),
                )?;
            } else if oneof.is_some()
                || (field.supports_presence()
                    && !desc.is_map_entry()
                    && state.fields.insert(number, FieldCost::default()).is_none())
            {
                self.charge(allocation(width(&kind)))?;
            }
        }
        Ok(())
    }

    /// `wireWalk.packed`: one count per element of the run, by the field's own wire type.
    fn packed(&mut self, element_wt: u32, mut value: &[u8]) -> R<()> {
        while !value.is_empty() {
            let n = match element_wt {
                WT_VARINT => read_varint(value).map(|(_, n)| n),
                WT_FIXED32 if value.len() >= 4 => Some(4),
                WT_FIXED64 if value.len() >= 8 => Some(8),
                _ => None,
            };
            let Some(n) = n else { return Ok(()) };
            self.count()?;
            value = &value[n..];
        }
        Ok(())
    }

    // ---------------------------------------------------------------- protojson

    fn next_json(&mut self, scan: &mut Scan<'_>) -> R<Tok> {
        let tok = scan.token()?.ok_or(Bail::Stop)?;
        let extra = match &tok {
            Tok::Str(s) => allocation(s.len()) + scan.rebuild,
            Tok::Num(start) => temporary(scan.pos - start),
            _ => 0,
        };
        self.charge(8 + extra)?;
        Ok(tok)
    }

    fn json_message(
        &mut self,
        desc: &MessageDescriptor,
        tok: &Tok,
        depth: i32,
        scan: &mut Scan<'_>,
    ) -> R<()> {
        let size = self.message_cost(desc);
        self.charge(size + 8)?;
        // Go time.FixedZone reuses whole-hour locations from UTC-12 to UTC+14.
        if desc.full_name() == "google.protobuf.Timestamp"
            && let Tok::Str(ts) = tok
            && let [
                sign @ (b'+' | b'-'),
                h1 @ b'0'..=b'9',
                h2 @ b'0'..=b'9',
                b':',
                m1,
                m2,
            ] = &ts.as_bytes()[ts.len().saturating_sub(6)..]
            && (*m1 != b'0'
                || *m2 != b'0'
                || (h1 - b'0') * 10 + (h2 - b'0') > if *sign == b'+' { 14 } else { 12 })
        {
            self.charge(160)?;
        }
        match tok {
            Tok::Obj if is_opaque_json(desc) => self.json_skip(Some(Tok::Obj), depth + 1, scan),
            Tok::Obj => self.json_object(desc, depth + 1, scan),
            // protojson accepts a `null` in place of any message, and anything else is a type error the
            // decoder rejects; the walk charges the value it was handed either way.
            _ => self.json_skip(container(tok), depth + 1, scan),
        }
    }

    fn json_object(&mut self, desc: &MessageDescriptor, depth: i32, scan: &mut Scan<'_>) -> R<()> {
        if depth > MAX_DEPTH {
            return Err(Bail::Over);
        }
        loop {
            scan.skip_ws();
            if scan.eat(b'}') {
                return self.charge(8);
            }
            let Tok::Str(key) = self.next_json(scan)? else {
                return Err(Bail::Stop);
            };
            self.count()?;
            scan.expect(b':')?;
            let value = self.next_json(scan)?;
            if let Some(field) = json_field(desc, &key) {
                self.json_field(&field, &value, depth, scan)?;
            } else {
                self.json_skip(container(&value), depth, scan)?;
            }
            scan.skip_ws();
            if scan.eat(b',') {
                continue;
            }
            if scan.eat(b'}') {
                return self.charge(8);
            }
            return Err(Bail::Stop);
        }
    }

    fn json_field(
        &mut self,
        field: &FieldDescriptor,
        tok: &Tok,
        depth: i32,
        scan: &mut Scan<'_>,
    ) -> R<()> {
        if matches!(tok, Tok::Null) && !is_known_value(field) {
            return Ok(());
        }
        if field.is_map() {
            if !matches!(tok, Tok::Obj) {
                return self.json_skip(container(tok), depth, scan);
            }
            return self.json_map(field, depth, scan);
        }
        if field.is_list() {
            if !matches!(tok, Tok::Arr) {
                return self.json_skip(container(tok), depth, scan);
            }
            let mut list = FieldCost::default();
            let mut cost = 8; // closing delimiter
            let kind = field.kind();
            loop {
                scan.skip_ws();
                if scan.eat(b']') {
                    return self.charge(cost);
                }
                self.count()?;
                let element = self.next_json(scan)?;
                self.json_value(field, &element, depth, scan)?;
                cost += list.append(1, width(&kind), false);
                if !matches!(kind, Kind::Message(_)) {
                    cost += 24;
                }
                scan.skip_ws();
                if scan.eat(b',') {
                    continue;
                }
                if scan.eat(b']') {
                    return self.charge(cost);
                }
                return Err(Bail::Stop);
            }
        }
        self.json_value(field, tok, depth, scan)
    }

    fn json_map(&mut self, field: &FieldDescriptor, depth: i32, scan: &mut Scan<'_>) -> R<()> {
        if depth + 1 > MAX_DEPTH {
            return Err(Bail::Over);
        }
        self.charge(48 + 64)?;
        let Kind::Message(entry) = field.kind() else {
            return Err(Bail::Stop);
        };
        let key_kind = entry.map_entry_key_field().kind();
        let value_kind = entry.map_entry_value_field().kind();
        let mut n = 0;
        let value_field = map_value_field(field);
        loop {
            scan.skip_ws();
            if scan.eat(b'}') {
                return self.charge(8);
            }
            self.count()?;
            let Tok::Str(_) = self.next_json(scan)? else {
                return Err(Bail::Stop);
            };
            self.charge(map_cost(n, &key_kind, &value_kind) + 2 * allocation(width(&key_kind)))?;
            n += 1;
            scan.expect(b':')?;
            let value = self.next_json(scan)?;
            if let Some(value_field) = value_field.as_ref() {
                self.json_value(value_field, &value, depth + 1, scan)?;
            } else {
                self.json_skip(container(&value), depth + 1, scan)?;
            }
            scan.skip_ws();
            if scan.eat(b',') {
                continue;
            }
            if scan.eat(b'}') {
                return self.charge(8);
            }
            return Err(Bail::Stop);
        }
    }

    /// `jsonWalk.value`: a message field continues the descriptor walk, anything else is a token run.
    fn json_value(
        &mut self,
        field: &FieldDescriptor,
        tok: &Tok,
        depth: i32,
        scan: &mut Scan<'_>,
    ) -> R<()> {
        if matches!(tok, Tok::Null) && !is_known_value(field) {
            return Ok(());
        }
        let kind = field.kind();
        self.charge(scalar_cost(&kind, tok, scan))?;
        if !field.parent_message().is_map_entry()
            && (variant(field).is_some()
                || (field.supports_presence() && !matches!(kind, Kind::Message(_))))
        {
            self.charge(allocation(width(&kind)))?;
        }
        if let Kind::Message(desc) = field.kind() {
            return self.json_message(&desc, tok, depth, scan);
        }
        if matches!(tok, Tok::Obj | Tok::Arr) {
            // A container where a scalar belongs: the decoder rejects it, but every token still counts.
            return self.json_skip(container(tok), depth, scan);
        }
        Ok(())
    }

    /// `jsonWalk.skip`: the opening token was consumed by the caller, the rest of the container —
    /// including its closer — is one field each.
    fn json_skip(&mut self, open: Option<Tok>, depth: i32, scan: &mut Scan<'_>) -> R<()> {
        if open.is_none() {
            return self.count();
        }
        let mut nesting = 1usize;
        while nesting > 0 {
            if depth + nesting as i32 > MAX_DEPTH {
                return Err(Bail::Over);
            }
            while scan.eat(b',') || scan.eat(b':') {}
            let tok = self.next_json(scan)?;
            self.count()?;
            match tok {
                Tok::Obj | Tok::Arr => nesting += 1,
                Tok::CloseObj | Tok::CloseArr => nesting -= 1,
                _ => {}
            }
        }
        Ok(())
    }
}

/// Proto field kinds whose JSON form protojson handles itself, so the walk descends to
/// `google.protobuf.Value`/`Struct` members. Everything else nests as an ordinary message.
fn is_opaque_json(desc: &MessageDescriptor) -> bool {
    matches!(
        desc.full_name(),
        "google.protobuf.Timestamp"
            | "google.protobuf.Duration"
            | "google.protobuf.FieldMask"
            | "google.protobuf.Empty"
            | "google.protobuf.BoolValue"
            | "google.protobuf.Int32Value"
            | "google.protobuf.Int64Value"
            | "google.protobuf.UInt32Value"
            | "google.protobuf.UInt64Value"
            | "google.protobuf.FloatValue"
            | "google.protobuf.DoubleValue"
            | "google.protobuf.StringValue"
            | "google.protobuf.BytesValue"
            | "google.protobuf.Struct"
            | "google.protobuf.ListValue"
            | "google.protobuf.Value"
            | "google.protobuf.Any"
    )
}

/// `isKnownValue`: JSON `null` sets a member of `google.protobuf.Value`.
fn is_known_value(field: &FieldDescriptor) -> bool {
    matches!(field.kind(), Kind::Message(d) if d.full_name() == "google.protobuf.Value")
}

fn map_value_field(field: &FieldDescriptor) -> Option<FieldDescriptor> {
    let Kind::Message(entry) = field.kind() else {
        return None;
    };
    entry.get_field(2)
}

/// `jsonField`: the JSON name first, then the proto name, as protojson resolves a key.
fn json_field(desc: &MessageDescriptor, key: &str) -> Option<FieldDescriptor> {
    desc.fields()
        .find(|f| f.json_name() == key)
        .or_else(|| desc.fields().find(|f| f.name() == key))
}

// ProtoJSON normalizes numeric literals before parsing integers.
fn integer_cost(lit: &str) -> usize {
    let negative = lit.starts_with('-');
    let unsigned = lit.strip_prefix('-').unwrap_or(lit);
    let (mantissa, exp) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => {
            let Ok(n) = e.parse::<i64>() else { return 0 };
            (m, n)
        }
        None => (unsigned, 0),
    };
    let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = (whole.len() as i64).saturating_add(exp);
    if (whole.is_empty() && frac.is_empty())
        || digits < 0
        || (exp < 0 && !frac.is_empty())
        || (exp >= 0 && (digits > 20 || frac.len() as i64 > exp))
    {
        return 0;
    }
    let mut cost = if negative {
        allocation(digits as usize + 1)
    } else if digits > 1 {
        allocation(digits as usize)
    } else {
        0
    };
    if exp > 0 {
        let mut buf = FieldCost {
            len: whole.len(),
            capacity: whole.len(),
            ..Default::default()
        };
        cost += buf.append(frac.len(), 1, false);
        for _ in frac.len()..exp as usize {
            cost += buf.append(1, 1, false);
        }
    }
    cost
}

fn temporary(len: usize) -> usize {
    if len > 32 { allocation(len) } else { 0 }
}

fn scalar_cost(kind: &Kind, tok: &Tok, scan: &Scan<'_>) -> usize {
    let (lit, cost) = match tok {
        Tok::Num(start) => (
            std::str::from_utf8(&scan.data[*start..scan.pos]).unwrap_or_default(),
            0,
        ),
        Tok::Str(s) => match kind {
            Kind::Bytes => return allocation(s.len() * 3 / 4),
            Kind::String | Kind::Bool | Kind::Enum(_) | Kind::Message(_) => return 0,
            _ => (s.as_str(), 2 * temporary(s.len())),
        },
        _ => return 0,
    };
    if matches!(kind, Kind::Float | Kind::Double) {
        cost
    } else {
        cost + integer_cost(lit)
    }
}

fn container(tok: &Tok) -> Option<Tok> {
    match tok {
        Tok::Obj | Tok::Arr => Some(tok.clone()),
        _ => None,
    }
}

fn is_packable(field: &FieldDescriptor) -> bool {
    field.is_list()
        && matches!(
            field.kind(),
            Kind::Bool
                | Kind::Enum(_)
                | Kind::Int32
                | Kind::Sint32
                | Kind::Uint32
                | Kind::Int64
                | Kind::Sint64
                | Kind::Uint64
                | Kind::Float
                | Kind::Fixed32
                | Kind::Sfixed32
                | Kind::Double
                | Kind::Fixed64
                | Kind::Sfixed64
        )
}

fn wire_type(kind: &Kind) -> u32 {
    match kind {
        Kind::Bool
        | Kind::Enum(_)
        | Kind::Int32
        | Kind::Sint32
        | Kind::Uint32
        | Kind::Int64
        | Kind::Sint64
        | Kind::Uint64 => WT_VARINT,
        Kind::Fixed64 | Kind::Sfixed64 | Kind::Double => WT_FIXED64,
        Kind::Fixed32 | Kind::Sfixed32 | Kind::Float => WT_FIXED32,
        Kind::String | Kind::Bytes | Kind::Message(_) => WT_BYTES,
    }
}

fn read_varint(data: &[u8]) -> Option<(u64, usize)> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    for (index, byte) in data.iter().enumerate() {
        if index == 9 && byte > &1 {
            return None;
        }
        value |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

/// `protowire.ConsumeTag`: (field number, wire type, bytes consumed), `None` on a malformed tag.
fn read_tag(data: &[u8]) -> Option<(u32, u32, usize)> {
    let (tag, n) = read_varint(data)?;
    let number = (tag >> 3) as u32;
    let wt = (tag & 7) as u32;
    if number == 0 || number >= MAX_TAG_NUMBER {
        return None;
    }
    Some((number, wt, n))
}

/// The payload of one field plus the bytes consumed, `None` when the stream is truncated.
fn consume_field(data: &[u8], wt: u32) -> Option<(&[u8], usize)> {
    match wt {
        WT_VARINT => {
            let (_, n) = read_varint(data)?;
            Some((&data[..n], n))
        }
        WT_FIXED64 if data.len() >= 8 => Some((&data[..8], 8)),
        WT_FIXED32 if data.len() >= 4 => Some((&data[..4], 4)),
        WT_BYTES => {
            let (len, n) = read_varint(data)?;
            let len = usize::try_from(len).ok()?;
            let end = n.checked_add(len)?;
            if data.len() < end {
                return None;
            }
            Some((&data[n..end], end))
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------- scanner

#[derive(Clone, Debug, PartialEq, Eq)]
enum Tok {
    Obj,
    Arr,
    CloseObj,
    CloseArr,
    Str(String),
    Num(usize),
    Bool,
    Null,
}

/// `json.Decoder.Token` over a byte slice: delimiters, strings and `json.Number` values, with
/// separators consumed at the structural positions the walker expects them.
struct Scan<'a> {
    data: &'a [u8],
    pos: usize,
    rebuild: usize,
}

impl<'a> Scan<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            pos: 0,
            rebuild: 0,
        }
    }

    fn skip_ws(&mut self) {
        while let Some(byte) = self.data.get(self.pos) {
            if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        self.skip_ws();
        if self.data.get(self.pos) == Some(&byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, byte: u8) -> R<()> {
        if self.eat(byte) {
            Ok(())
        } else {
            Err(Bail::Stop)
        }
    }

    /// The next token, `None` at clean end of input.
    fn token(&mut self) -> R<Option<Tok>> {
        self.skip_ws();
        let Some(&byte) = self.data.get(self.pos) else {
            return Ok(None);
        };
        let tok = match byte {
            b'{' => {
                self.pos += 1;
                Tok::Obj
            }
            b'[' => {
                self.pos += 1;
                Tok::Arr
            }
            b'}' => {
                self.pos += 1;
                Tok::CloseObj
            }
            b']' => {
                self.pos += 1;
                Tok::CloseArr
            }
            b'"' => Tok::Str(self.string()?),
            b'-' | b'0'..=b'9' => {
                let start = self.pos;
                self.number()?;
                Tok::Num(start)
            }
            b't' | b'f' | b'n' => self.literal()?,
            _ => return Err(Bail::Stop),
        };
        Ok(Some(tok))
    }

    /// A JSON string with its escapes decoded; `encoding/json` accepts the same escape forms.
    fn string(&mut self) -> R<String> {
        self.skip_ws();
        if !self.eat_raw(b'"') {
            return Err(Bail::Stop);
        }
        let mut out = String::new();
        self.rebuild = 0;
        let mut scratch: Option<FieldCost> = None;
        loop {
            let start = self.pos;
            while let Some(&b) = self.data.get(self.pos) {
                if b == b'"'
                    || b == b'\\'
                    || b < 32
                    || (b == 0xef && self.data[self.pos..].starts_with("�".as_bytes()))
                {
                    break;
                }
                self.pos += 1;
            }
            let text = String::from_utf8_lossy(&self.data[start..self.pos]);
            out.push_str(&text);
            if let Some(buf) = &mut scratch {
                self.rebuild += buf.append(text.len(), 1, false);
            }
            if self.eat_raw(b'"') {
                return Ok(out);
            }
            let buf = scratch.get_or_insert_with(|| FieldCost {
                len: out.len(),
                capacity: out.len(),
                ..Default::default()
            });
            if self.data[self.pos..].starts_with("�".as_bytes()) {
                self.pos += 3;
                out.push('�');
                self.rebuild += buf.append(3, 1, false);
                continue;
            }
            if !self.eat_raw(b'\\') {
                return Err(Bail::Stop);
            }
            let esc = *self.data.get(self.pos).ok_or(Bail::Stop)?;
            self.pos += 1;
            let ch = match esc {
                b'"' | b'\\' | b'/' => esc as char,
                b'b' => '\u{8}',
                b'f' => '\u{c}',
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'u' => {
                    let first = self.hex4()?;
                    if (0xd800..=0xdbff).contains(&first)
                        && self.data[self.pos..].starts_with(b"\\u")
                    {
                        self.pos += 2;
                        let second = self.hex4()?;
                        if (0xdc00..=0xdfff).contains(&second) {
                            char::from_u32(
                                0x10000 + ((first as u32 - 0xd800) << 10) + second as u32 - 0xdc00,
                            )
                            .ok_or(Bail::Stop)?
                        } else {
                            self.pos -= 6;
                            char::REPLACEMENT_CHARACTER
                        }
                    } else {
                        char::from_u32(first as u32).unwrap_or(char::REPLACEMENT_CHARACTER)
                    }
                }
                _ => return Err(Bail::Stop),
            };
            out.push(ch);
            self.rebuild += buf.append(ch.len_utf8(), 1, false);
        }
    }

    fn eat_raw(&mut self, byte: u8) -> bool {
        if self.data.get(self.pos) == Some(&byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn hex4(&mut self) -> R<u16> {
        let end = self.pos.checked_add(4).ok_or(Bail::Stop)?;
        let text = std::str::from_utf8(self.data.get(self.pos..end).ok_or(Bail::Stop)?)
            .map_err(|_| Bail::Stop)?;
        let value = u16::from_str_radix(text, 16).map_err(|_| Bail::Stop)?;
        self.pos = end;
        Ok(value)
    }

    fn number(&mut self) -> R<()> {
        let start = self.pos;
        self.eat_raw(b'-');
        if self.eat_raw(b'0') {
            // A leading zero ends the integer part.
        } else {
            let digits = self.digits();
            if digits == 0 {
                return Err(Bail::Stop);
            }
        }
        if self.data.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            if self.digits() == 0 {
                return Err(Bail::Stop);
            }
        }
        if matches!(self.data.get(self.pos), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.data.get(self.pos), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if self.digits() == 0 {
                return Err(Bail::Stop);
            }
        }
        if self.pos == start {
            return Err(Bail::Stop);
        }
        Ok(())
    }

    fn digits(&mut self) -> usize {
        let start = self.pos;
        while matches!(self.data.get(self.pos), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        self.pos - start
    }

    fn literal(&mut self) -> R<Tok> {
        for (word, tok) in [
            ("true", Tok::Bool),
            ("false", Tok::Bool),
            ("null", Tok::Null),
        ] {
            if self.data[self.pos..].starts_with(word.as_bytes()) {
                self.pos += word.len();
                return Ok(tok);
            }
        }
        Err(Bail::Stop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use prost_reflect::DescriptorPool;
    use prost_reflect::prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    const SERVICE: &str = "livekit.Egress";
    const RC: &str = "StartRoomCompositeEgress";

    fn input(name: &str) -> MessageDescriptor {
        lk_protocol::json::descriptor_pool()
            .get_message_by_name(name)
            .expect("pinned descriptor must exist")
    }

    #[test]
    fn generated_wire_costs_match_go_estimate() {
        // protocol/utils/decodebudget.Proto.Estimate with 16 empty submessages.
        for (name, number, expected) in [
            ("CreateRoomRequest", 14, 2595),
            ("CreateRoomRequest", 15, 3502),
            ("JoinRequest", 4, 3486),
            ("CreateRoomRequest", 6, 285),
            ("UpdateSubscriptionsRequest", 5, 1738),
            ("JoinRequest", 5, 4460),
            ("SignalRequest", 4, 327),
            ("TrackCompositeEgressRequest", 13, 2662),
        ] {
            let desc = input(&format!("livekit.{name}"));
            let body = [(number << 3) | 2, 0].repeat(16);
            let mut walk = budget(100);
            walk.wire(&desc, &body, 1).unwrap();
            assert_eq!(
                walk.bytes + walk.bytes / 20,
                expected,
                "{name} field {number}"
            );
            let limit = (expected as u64).div_ceil(16);
            assert!(check(Codec::Protobuf, &desc, &body, limit.max(128)).is_none());
            if limit > 128 {
                assert!(check(Codec::Protobuf, &desc, &body, limit - 1).is_some());
            }
        }
    }

    /// A `Walk` with a hand-sized budget, so counts are asserted exactly.
    fn budget(max_fields: i64) -> Walk {
        Walk {
            max_fields,
            limit: usize::MAX,
            ..Default::default()
        }
    }

    fn wire_over(desc: &MessageDescriptor, body: &[u8], max_fields: i64) -> bool {
        matches!(budget(max_fields).wire(desc, body, 1), Err(Bail::Over))
    }

    fn json_over(desc: &MessageDescriptor, body: &str, max_fields: i64) -> bool {
        let mut scan = Scan::new(body.as_bytes());
        let tok = scan
            .token()
            .expect("test input must tokenize")
            .expect("test input must not be empty");
        matches!(
            budget(max_fields).json_message(desc, &tok, 0, &mut scan),
            Err(Bail::Over)
        )
    }

    fn vi(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            out.push(if n == 0 { byte } else { byte | 0x80 });
            if n == 0 {
                return out;
            }
        }
    }

    fn tag(number: u32, wt: u32) -> Vec<u8> {
        vi((u64::from(number) << 3) | u64::from(wt))
    }

    /// No LiveKit descriptor has a repeated scalar field, so the packed rule is exercised on a
    /// synthetic descriptor instead.
    fn synthetic_message() -> MessageDescriptor {
        let nums = FieldDescriptorProto {
            name: Some("nums".into()),
            number: Some(1),
            label: Some(3),
            r#type: Some(13),
            ..Default::default()
        };
        let file = FileDescriptorProto {
            name: Some("t.proto".into()),
            package: Some("t".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Msg".into()),
                field: vec![nums],
                ..Default::default()
            }],
            ..Default::default()
        };
        let set = FileDescriptorSet { file: vec![file] };
        let pool = DescriptorPool::decode(set.encode_to_vec().as_slice()).expect("synthetic pool");
        pool.get_message_by_name("t.Msg")
            .expect("synthetic message")
    }

    #[test]
    fn invalid_field_limit_is_not_a_twirp_complexity_error() {
        let desc = input("livekit.WorkerMessage");
        assert_eq!(check(Codec::Protobuf, &desc, &[10, 0], 7), None);
        assert!(exceeded(&desc, false, &[], 7));
        assert!(exceeded(&desc, true, b"{}", 7));
        assert!(!exceeded(&desc, false, &[], 0));
        assert!(!exceeded(&desc, true, b"{}", 8));
    }

    #[test]
    fn field_budget_boundaries_match_the_configured_size_limit() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        let size_limit = 10 << 20;
        let max_fields = size_limit / BYTES_PER_FIELD;
        let body = |n: u64| -> Vec<u8> { (0..n).flat_map(|_| [0x0a, 0x00]).collect() };
        assert_eq!(
            check(Codec::Protobuf, &rc, &body(max_fields), size_limit),
            None,
            "MaxFields itself is accepted"
        );
        assert_eq!(
            check(Codec::Protobuf, &rc, &body(max_fields + 1), size_limit),
            Some(TwirpError::malformed(COMPLEXITY_MESSAGE)),
            "one field past MaxFields is refused"
        );
        // `utils.DecodeBudget` sizes a limit-less path from 2 MiB rather than leaving it open.
        let unconfigured = (2 << 20) / BYTES_PER_FIELD;
        assert_eq!(
            check(Codec::Protobuf, &rc, &body(unconfigured), 0),
            None,
            "size_limit 0 still budgets the request"
        );
        assert!(
            check(Codec::Protobuf, &rc, &body(unconfigured + 1), 0).is_some(),
            "and refuses one field past it"
        );
    }

    #[test]
    fn repeated_occurrences_of_one_field_charge_one_field_each() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        let body: Vec<u8> = (0..3)
            .flat_map(|_| [tag(1, WT_BYTES), vi(0)].concat())
            .collect();
        assert!(!wire_over(&rc, &body, 3));
        assert!(wire_over(&rc, &body, 2));
    }

    #[test]
    fn nested_messages_charge_their_own_tags() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        // field 11 (`file_outputs`) carrying an empty `EncodedFileOutput`: the tag alone is a field.
        let one = [tag(11, WT_BYTES), vi(0)].concat();
        assert!(!wire_over(&rc, &one, 1));
        assert!(wire_over(&rc, &one, 0));
        // with a member inside, the inner tag costs one more at depth two.
        let inner = [tag(1, WT_BYTES), vi(0)].concat();
        let nested = [tag(11, WT_BYTES), vi(inner.len() as u64), inner].concat();
        assert!(!wire_over(&rc, &nested, 2));
        assert!(wire_over(&rc, &nested, 1));
    }

    #[test]
    fn map_entries_charge_key_and_value_on_the_wire() {
        let trunk = input("livekit.SIPInboundTrunkInfo");
        // field 9 `headers`: one tag, then the entry message's key and value fields.
        let entry = {
            let key = [tag(1, WT_BYTES), vi(1), vec![b'a']].concat();
            let value = [tag(2, WT_BYTES), vi(1), vec![b'b']].concat();
            [key, value].concat()
        };
        let body = [tag(9, WT_BYTES), vi(entry.len() as u64), entry].concat();
        assert!(!wire_over(&trunk, &body, 3));
        assert!(wire_over(&trunk, &body, 2));
    }

    #[test]
    fn unknown_and_mistyped_fields_are_counted_but_never_walked() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        // number 200 does not exist, so its payload is skipped whole and costs nothing.
        let inner: Vec<u8> = (0..50)
            .flat_map(|_| [tag(1, WT_BYTES), vi(0)].concat())
            .collect();
        let payload = [vec![b'x'; 200], inner].concat();
        let unknown = [tag(200, WT_BYTES), vi(payload.len() as u64), payload].concat();
        assert!(!wire_over(&rc, &unknown, 1));
        assert!(wire_over(&rc, &unknown, 0));
        // `room_name` is a string field; a varint occurrence is a wire-type mismatch, not a value.
        let mismatch = [tag(1, WT_VARINT), vi(7)].concat();
        assert!(!wire_over(&rc, &mismatch, 1));
        assert!(wire_over(&rc, &mismatch, 0));
    }

    #[test]
    fn legacy_groups_are_refused_not_decoded() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        for wt in [WT_START_GROUP, WT_END_GROUP] {
            assert!(
                wire_over(&rc, &tag(1, wt), 8),
                "wire type {wt} must reproduce Go's complexity refusal"
            );
        }
        // The rule fires before any payload is read, which is why a stream mis-aligned by a truncated
        // multi-byte tag is refused as complexity rather than as a decode error.
        assert!(wire_over(&rc, &[0x0b], 8));
    }

    #[test]
    fn truncated_streams_leave_the_verdict_to_the_decoder() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        for body in [
            vec![0x80],
            vec![0x0a, 0x05, b'a'],
            vec![0x00],
            [tag(1, WT_BYTES), vi(1)].concat(),
        ] {
            let outcome = budget(1_000).wire(&rc, &body, 1);
            assert!(
                matches!(outcome, Ok(())),
                "{body:?} must not be reported as complexity: {outcome:?}"
            );
        }
    }

    #[test]
    fn packed_runs_charge_every_element() {
        let msg = synthetic_message();
        let elements: Vec<u8> = (0..4u64).flat_map(vi).collect();
        let packed = [tag(1, WT_BYTES), vi(elements.len() as u64), elements].concat();
        assert!(!wire_over(&msg, &packed, 5));
        assert!(wire_over(&msg, &packed, 4));
        let unpacked: Vec<u8> = (0..4u64)
            .flat_map(|value| [tag(1, WT_VARINT), vi(value)].concat())
            .collect();
        assert!(!wire_over(&msg, &unpacked, 4));
        assert!(wire_over(&msg, &unpacked, 3));
    }

    #[test]
    fn json_members_lists_and_maps_charge_one_field_each() {
        let trunk = input("livekit.SIPInboundTrunkInfo");
        // `headers` is a map: the key costs one field and each entry costs one more.
        assert!(!json_over(&trunk, r#"{"headers":{"a":"b"}}"#, 2));
        assert!(json_over(&trunk, r#"{"headers":{"a":"b"}}"#, 1));
        assert!(!json_over(&trunk, r#"{"headers":{"a":"b","c":"d"}}"#, 3));
        assert!(json_over(&trunk, r#"{"headers":{"a":"b","c":"d"}}"#, 2));
        // An empty map still costs its key: protojson walks zero entries and then stops.
        assert!(!json_over(&trunk, r#"{"headers":{}}"#, 1));
        assert!(json_over(&trunk, r#"{"headers":{}}"#, 0));
        // `allowed_addresses` is a repeated string: one field per element, delimiters free.
        assert!(!json_over(
            &trunk,
            r#"{"allowed_addresses":["a","b","c"]}"#,
            4
        ));
        assert!(json_over(
            &trunk,
            r#"{"allowed_addresses":["a","b","c"]}"#,
            3
        ));
        // A nested message's members are counted at their own depth: key + member = two fields.
        assert!(!json_over(
            &trunk,
            r#"{"media":{"onlyListedCodecs":true}}"#,
            2
        ));
        assert!(json_over(
            &trunk,
            r#"{"media":{"onlyListedCodecs":true}}"#,
            1
        ));
    }

    #[test]
    fn json_unknown_values_charge_every_token_and_bound_depth() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        // key + `"x"` + `[` + `1` + `]` + `}` = six tokens walked, matching `jsonWalk.skip`.
        let body = r#"{"nope":{"x":[1]}}"#;
        assert!(!json_over(&rc, body, 6));
        assert!(json_over(&rc, body, 5));
        // `skip` checks depth per open container, so 33 levels are refused even though no descriptor
        // nests that deep: this is the JSON axis the wire walk cannot reach.
        let nest = |levels: usize| -> String {
            format!("{}1{}", r#"{"a":"#.repeat(levels), &"}".repeat(levels))
        };
        let deep = format!("{{\"nope\":{}}}", nest(33));
        assert!(json_over(&rc, &deep, 100_000));
        let shallow = format!("{{\"nope\":{}}}", nest(29));
        assert!(!json_over(&rc, &shallow, 100_000));
    }

    #[test]
    fn well_known_types_do_not_recurse_in_json() {
        let trunk = input("livekit.SIPInboundTrunkInfo");
        // `ringing_timeout` is a Duration. protojson has a custom form for it, so Go walks the value as
        // tokens instead of entering its `seconds`/`nanos` fields: key + 4 inner tokens + closer.
        let object = r#"{"ringingTimeout":{"seconds":1,"nanos":2}}"#;
        assert!(!json_over(&trunk, object, 6));
        assert!(json_over(&trunk, object, 5));
        let text = r#"{"ringingTimeout":"5m"}"#;
        assert!(!json_over(&trunk, text, 2));
        assert!(json_over(&trunk, text, 1));
    }

    #[test]
    fn mistyped_scalar_values_charge_their_tokens() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        // Both spellings resolve to `room_name`, and the object in its place is walked as tokens.
        for key in ["roomName", "room_name"] {
            let body = format!(r#"{{"{key}":{{"nested":1}}}}"#);
            assert!(
                json_over(&rc, &body, 3),
                "{key}: a mistyped message value must still charge its tokens"
            );
            assert!(!json_over(&rc, &body, 4));
        }
    }

    #[test]
    fn malformed_json_is_left_to_the_decoder() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        for body in [
            "",
            "{",
            "{\"a\"}",
            "nul",
            "01",
            "\"unterminated",
            "[1,]",
            "{\"a\":1}}",
            "{\"a\":1e}",
        ] {
            let mut scan = Scan::new(body.as_bytes());
            let outcome = match scan.token() {
                Ok(Some(tok)) => budget(1_000_000).json_message(&rc, &tok, 0, &mut scan),
                other => other.map(|_| ()),
            };
            assert!(
                !matches!(outcome, Err(Bail::Over)),
                "{body:?} must not be reported as complexity: {outcome:?}"
            );
        }
    }

    #[test]
    fn generated_json_costs_match_go_estimate() {
        // protocol/utils/decodebudget.Proto.EstimateProtoJSON, including margin.
        for (name, body, expected) in [
            ("CreateRoomRequest", r#"{}"#, 210),
            ("CreateRoomRequest", r#"{"agents":[{},{}]}"#, 588),
            (
                "CreateRoomRequest",
                r#"{"tags":{"hello":"世界","a":"b"}}"#,
                932,
            ),
            (
                "CreateRoomRequest",
                r#"{"name":"A\u0042\uD83D\uDE03","maxParticipants":123}"#,
                294,
            ),
            ("CreateRoomRequest", r#"{"extra":1,"agents":[{}]}"#, 436),
            ("CreateRoomRequest", r#"{"maxParticipants":1.2e3}"#, 260),
            (
                "SendDataRequest",
                r#"{"data":"YWJj","destinationIdentities":["a","b"]}"#,
                436,
            ),
            (
                "SIPInboundTrunkInfo",
                r#"{"createdAt":"2026-12-01T00:00:00+05:30"}"#,
                672,
            ),
            ("SignalRequest", r#"{"addTrack":{"name":"mic"}}"#, 428),
        ] {
            let desc = input(&format!("livekit.{name}"));
            let mut walk = budget(100);
            let mut scan = Scan::new(body.as_bytes());
            let tok = walk.next_json(&mut scan).unwrap();
            walk.json_message(&desc, &tok, 0, &mut scan).unwrap();
            assert_eq!(walk.bytes + walk.bytes / 20, expected, "{body}");
        }
    }

    #[test]
    fn json_egress_checks_allocations_independently_of_field_count() {
        let rc = input("livekit.RoomCompositeEgressRequest");
        let size_limit = 10 << 20;
        let max_fields = usize::try_from(size_limit / BYTES_PER_FIELD).unwrap();
        assert_eq!(max_fields, 1_310_720);
        // `{"roomName":"r","fileOutputs":[{} x n]}` costs two keys plus one field per element.
        let body = |n: usize| -> Vec<u8> {
            let mut out = br#"{"roomName":"r","fileOutputs":["#.to_vec();
            for i in 0..n {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{}");
            }
            out.extend_from_slice(b"]}");
            out
        };
        let full = body(max_fields - 2);
        assert!(!json_over(
            &rc,
            std::str::from_utf8(&full).unwrap(),
            max_fields as i64
        ));
        assert!(json_over(
            &rc,
            std::str::from_utf8(&full).unwrap(),
            max_fields as i64 - 1
        ));
        // Go estimates 220,000,275 bytes despite the field count fitting.
        assert!(check(Codec::Json, &rc, &full, size_limit).is_some());
        // 16 outputs cost 2646 bytes. Both limits allow all 18 fields.
        assert!(check(Codec::Json, &rc, &body(16), 165).is_some());
        assert!(check(Codec::Json, &rc, &body(16), 166).is_none());
    }

    #[test]
    fn descriptors_resolve_from_the_served_services() {
        assert!(input_descriptor(SERVICE, RC).is_some());
        assert!(input_descriptor(SERVICE, "NoSuchMethod").is_none());
        assert!(input_descriptor("livekit.Nope", RC).is_none());
        assert_eq!(
            input_descriptor(SERVICE, RC).expect("input").full_name(),
            "livekit.RoomCompositeEgressRequest"
        );
    }
}
