// Go1.26 encoding/json Decoder.Decode + fixed WHIP anonymous ClientInfo struct.
// Source-backed iterative syntax scanner; only source-selected fields are decoded.
use std::collections::BTreeMap;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientInfo {
    pub client_ip: String,
    pub subscribed: BTreeMap<String, Vec<String>>,
}
use crate::go_json_scan::{string_end, value_end, ws};
fn unquote(b: &[u8]) -> String {
    let mut out = String::new();
    let mut i = 1;
    while i + 1 < b.len() {
        if b[i] != b'\\' {
            let start = i;
            while i + 1 < b.len() && b[i] != b'\\' {
                i += 1;
            }
            out.push_str(&String::from_utf8_lossy(&b[start..i]));
            continue;
        }
        i += 1;
        match b[i] {
            b'"' => out.push('"'),
            b'\\' => out.push('\\'),
            b'/' => out.push('/'),
            b'b' => out.push('\x08'),
            b'f' => out.push('\x0c'),
            b'n' => out.push('\n'),
            b'r' => out.push('\r'),
            b't' => out.push('\t'),
            b'u' => {
                let hex = |part: &[u8]| {
                    u16::from_str_radix(std::str::from_utf8(part).unwrap(), 16).unwrap()
                };
                let first = hex(&b[i + 1..i + 5]);
                i += 4;
                let rune = if (0xd800..=0xdbff).contains(&first)
                    && b.get(i + 1..i + 3) == Some(b"\\u")
                    && i + 7 < b.len()
                {
                    let second = hex(&b[i + 3..i + 7]);
                    if (0xdc00..=0xdfff).contains(&second) {
                        i += 6;
                        0x10000 + ((u32::from(first) - 0xd800) << 10) + (u32::from(second) - 0xdc00)
                    } else {
                        0xfffd
                    }
                } else if (0xd800..=0xdfff).contains(&first) {
                    0xfffd
                } else {
                    u32::from(first)
                };
                out.push(char::from_u32(rune).unwrap_or('\u{fffd}'));
            }
            _ => unreachable!("scanner validated escapes"),
        };
        i += 1;
    }
    out
}
fn pairs(b: &[u8]) -> Vec<(String, &[u8])> {
    let mut out = Vec::new();
    let mut i = ws(b, 1);
    while b[i] != b'}' {
        let end = string_end(b, i).unwrap();
        let key = unquote(&b[i..end]);
        i = ws(b, end) + 1;
        i = ws(b, i);
        let end = value_end(b, i).unwrap();
        out.push((key, &b[i..end]));
        i = ws(b, end);
        if b[i] == b',' {
            i = ws(b, i + 1);
        } else {
            break;
        }
    }
    out
}
fn elements(b: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut i = ws(b, 1);
    while b[i] != b']' {
        let end = value_end(b, i).unwrap();
        out.push(&b[i..end]);
        i = ws(b, end);
        if b[i] == b',' {
            i = ws(b, i + 1);
        } else {
            break;
        }
    }
    out
}
fn folded(key: &str) -> String {
    key.chars()
        .map(|c| match c {
            'ſ' => 'S',
            'K' => 'K',
            c => c.to_ascii_uppercase(),
        })
        .collect()
}
fn kind(b: &[u8]) -> &'static str {
    match b[0] {
        b'"' => "string",
        b'[' => "array",
        b'{' => "object",
        b't' | b'f' => "bool",
        b'n' => "null",
        _ => "number",
    }
}
fn mismatch(b: &[u8], field: &str, ty: &str) -> String {
    format!(
        "json: cannot unmarshal {} into Go struct field .{field} of type {ty}",
        kind(b)
    )
}
pub fn decode(bytes: &[u8]) -> Result<ClientInfo, String> {
    let end = value_end(bytes, 0)?;
    let start = ws(bytes, 0);
    let root = &bytes[start..end];
    let mut out = ClientInfo::default();
    if root == b"null" {
        return Ok(out);
    }
    const STRUCT_TYPE: &str = r#"struct { ClientIP string "json:\"clientIp\""; SubscribedParticipantTrackNames map[string][]string "json:\"subscribedParticipantTrackNames\"" }"#;
    if root[0] != b'{' {
        return Err(format!(
            "json: cannot unmarshal {} into Go value of type {STRUCT_TYPE}",
            kind(root)
        ));
    }
    let mut error = None;
    for (key, value) in pairs(root) {
        match folded(&key).as_str() {
            "CLIENTIP" => {
                if value == b"null" {
                    continue;
                }
                if value[0] == b'"' {
                    out.client_ip = unquote(value);
                } else {
                    error.get_or_insert_with(|| mismatch(value, &key, "string"));
                }
            }
            "SUBSCRIBEDPARTICIPANTTRACKNAMES" => {
                if value == b"null" {
                    out.subscribed.clear();
                    continue;
                }
                if value[0] != b'{' {
                    error.get_or_insert_with(|| mismatch(value, &key, "map[string][]string"));
                    continue;
                }
                for (name, list) in pairs(value) {
                    if list == b"null" {
                        out.subscribed.insert(name, Vec::new());
                        continue;
                    }
                    if list[0] != b'[' {
                        error.get_or_insert_with(|| {
                            mismatch(list, &format!("{key}.{name}"), "[]string")
                        });
                        continue;
                    }
                    let mut tracks = Vec::new();
                    for item in elements(list) {
                        if item == b"null" {
                            tracks.push(String::new());
                        } else if item[0] == b'"' {
                            tracks.push(unquote(item));
                        } else {
                            error.get_or_insert_with(|| {
                                format!(
                                    "json: cannot unmarshal {} into .{key}.{name}.{} of type string",
                                    kind(item),
                                    tracks.len()
                                )
                            });
                            tracks.push(String::new());
                        }
                    }
                    out.subscribed.insert(name, tracks);
                }
            }
            _ => {}
        }
    }
    if let Some(error) = error {
        Err(error)
    } else {
        Ok(out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn type_errors_preserve_the_header_field_spelling() {
        for (header, expected) in [
            (
                r#"{"CLIENTIP":false}"#,
                "json: cannot unmarshal bool into Go struct field .CLIENTIP of type string",
            ),
            (
                r#"{"SubscribedParticipantTrackNames":1}"#,
                "json: cannot unmarshal number into Go struct field .SubscribedParticipantTrackNames of type map[string][]string",
            ),
            (
                r#"{"SubscribedParticipantTrackNames":{"a":true}}"#,
                "json: cannot unmarshal bool into Go struct field .SubscribedParticipantTrackNames.a of type []string",
            ),
            (
                r#"{"SubscribedParticipantTrackNames":{"A":[1]}}"#,
                "json: cannot unmarshal number into .SubscribedParticipantTrackNames.A.0 of type string",
            ),
        ] {
            assert_eq!(decode(header.as_bytes()).unwrap_err(), expected);
        }
    }

    #[test]
    fn preserves_ordered_duplicate_map_null_and_first_document() {
        assert_eq!(
            decode(br#"{"clientIp":"one","clientIp":null} {"clientIp":"ignored"}"#)
                .unwrap()
                .client_ip,
            "one"
        );
        assert_eq!(decode(br#"{"subscribedParticipantTrackNames":{"p":["a"]},"subscribedParticipantTrackNames":{"q":["b"]}}"#).unwrap().subscribed.len(),2);
        assert!(decode(br#"{"subscribedParticipantTrackNames":{"p":["a"]},"subscribedParticipantTrackNames":null}"#).unwrap().subscribed.is_empty());
    }
    #[test]
    #[ignore = "requires ClientInfo decoder results from the server build toolchain"]
    fn actual_go_client_header_decoder_rows() {
        let cases: Vec<serde_json::Value> = serde_json::from_slice(
            &std::fs::read(std::env::var("WHIP_CLIENT_GO_CASES").expect("cases")).unwrap(),
        )
        .unwrap();
        let results = std::fs::read_to_string(
            std::env::var("WHIP_CLIENT_GO_RESULTS").expect("actual Go JSONL"),
        )
        .unwrap();
        let rows: Vec<serde_json::Value> = results
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(cases.len(), 33);
        assert_eq!(rows.len(), 33);
        for (case, row) in cases.iter().zip(rows.iter()) {
            assert_eq!(case["id"], row["id"]);
            match decode(case["input"].as_str().unwrap().as_bytes()) {
                Err(error) => assert_eq!(error, row["error"].as_str().unwrap(), "{}", case["id"]),
                Ok(value) => {
                    assert_eq!(row["error"], "");
                    assert_eq!(value.client_ip, row["client_ip"]);
                    assert_eq!(
                        serde_json::to_value(value.subscribed).unwrap(),
                        row["subscribed"]
                    );
                }
            }
        }
    }
}
