//! Minimal emulation of Go `encoding/json` struct decoding over a
//! `serde_json::Value`, as used by the upstream token verifier:
//!
//! * object keys match struct field tags **case-insensitively** (an exact match
//!   is preferred); `room_join` does not match `roomJoin`;
//! * JSON `null` leaves a plain field at its zero value and a pointer field nil;
//! * a value of the wrong JSON type is a decode error.
//!
//! Deviation: when an object holds several keys that differ only in case, Go
//! keeps the one that appears last in the document; `serde_json::Map` does not
//! preserve document order, so the exact-case key wins, else the first
//! case-insensitive match in key order.

use serde_json::{Map, Value};

/// Decode error with a Go-like message:
/// `json: cannot unmarshal <json type> into Go struct field <path> of type <go type>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError(pub String);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn type_error(v: &Value, path: &str, go_type: &str) -> DecodeError {
    DecodeError(format!(
        "json: cannot unmarshal {} into Go struct field {} of type {}",
        type_name(v),
        path,
        go_type
    ))
}

// The only non-ASCII members of ASCII SimpleFold orbits. Go uses
// SimpleFold for struct field names, never for user-provided map keys.
pub(crate) fn fold_tag(c: char) -> char {
    match c {
        'ſ' => 's',
        'K' => 'k',
        _ => c.to_ascii_lowercase(),
    }
}

fn fold_eq(key: &str, tag: &str) -> bool {
    key.eq_ignore_ascii_case(tag)
        || (!key.is_ascii() && key.chars().map(fold_tag).eq(tag.chars().map(fold_tag)))
}

/// For ordinary encoding/json strings and collections only. Embedded
/// protobuf messages use their own stricter Unicode decoder.
pub(crate) fn decode_text<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    serde_json::from_slice(bytes).or_else(|error| {
        if bytes.is_ascii() && !bytes.contains(&b'\\') {
            return Err(error);
        }
        serde_json::from_slice(&repair_text(bytes))
    })
}

// Go encoding/json replaces each malformed UTF-8 byte and unpaired UTF-16
// escape in a string. Keep syntax and type validation in the normal decoder.
fn repair_text(bytes: &[u8]) -> Vec<u8> {
    fn code_unit(bytes: &[u8]) -> Option<u16> {
        let hex = bytes.strip_prefix(br"\u")?.get(..4)?;
        if !hex.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        u16::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
    }

    let mut repaired = Vec::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        repaired.extend_from_slice(chunk.valid().as_bytes());
        for _ in chunk.invalid() {
            repaired.extend_from_slice("�".as_bytes());
        }
    }
    let mut pos = 0;
    while pos < repaired.len() {
        if repaired[pos] != b'\\' {
            pos += 1;
            continue;
        }
        match code_unit(&repaired[pos..]) {
            Some(0xd800..=0xdbff)
                if matches!(code_unit(&repaired[pos + 6..]), Some(0xdc00..=0xdfff)) =>
            {
                pos += 12;
            }
            Some(0xd800..=0xdfff) => {
                repaired[pos + 2..pos + 6].copy_from_slice(b"fffd");
                pos += 6;
            }
            Some(_) => pos += 6,
            // Includes a literal escaped backslash before a uXXXX sequence.
            None => pos += 2,
        }
    }
    repaired
}

/// A JSON object viewed as a Go struct with path information for errors.
#[derive(Clone, Copy)]
pub struct GoObject<'a> {
    map: &'a Map<String, Value>,
    path: &'a str,
}

impl<'a> GoObject<'a> {
    pub fn new(map: &'a Map<String, Value>, path: &'a str) -> Self {
        Self { map, path }
    }

    /// Field lookup with Go's matching rules. `null` is reported as absent.
    pub fn get(&self, tag: &str) -> Option<&'a Value> {
        let v = match self.map.get(tag) {
            Some(v) => Some(v),
            None => self
                .map
                .iter()
                .find(|(k, _)| fold_eq(k, tag))
                .map(|(_, v)| v),
        };
        v.filter(|v| !v.is_null())
    }

    fn field_path(&self, tag: &str) -> String {
        format!("{}.{}", self.path, tag)
    }

    pub fn string(&self, tag: &str) -> Result<String, DecodeError> {
        match self.get(tag) {
            None => Ok(String::new()),
            Some(Value::String(s)) => Ok(s.clone()),
            Some(v) => Err(type_error(v, &self.field_path(tag), "string")),
        }
    }

    pub fn bool(&self, tag: &str) -> Result<bool, DecodeError> {
        Ok(self.opt_bool(tag)?.unwrap_or(false))
    }

    /// `*bool` field: absent or `null` → `None`.
    pub fn opt_bool(&self, tag: &str) -> Result<Option<bool>, DecodeError> {
        match self.get(tag) {
            None => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(*b)),
            Some(v) => Err(type_error(v, &self.field_path(tag), "bool")),
        }
    }

    /// `[]string`; `null` elements decode to `""` like Go.
    pub fn string_list(&self, tag: &str) -> Result<Vec<String>, DecodeError> {
        match self.get(tag) {
            None => Ok(Vec::new()),
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| match item {
                    Value::Null => Ok(String::new()),
                    Value::String(s) => Ok(s.clone()),
                    v => Err(type_error(v, &self.field_path(tag), "string")),
                })
                .collect(),
            Some(v) => Err(type_error(v, &self.field_path(tag), "[]string")),
        }
    }

    /// `map[string]string`; `null` values decode to `""`.
    pub fn string_map(&self, tag: &str) -> Result<Vec<(String, String)>, DecodeError> {
        match self.get(tag) {
            None => Ok(Vec::new()),
            Some(Value::Object(m)) => m
                .iter()
                .map(|(k, v)| match v {
                    Value::Null => Ok((k.clone(), String::new())),
                    Value::String(s) => Ok((k.clone(), s.clone())),
                    v => Err(type_error(v, &self.field_path(tag), "string")),
                })
                .collect(),
            Some(v) => Err(type_error(v, &self.field_path(tag), "map[string]string")),
        }
    }

    /// Nested struct pointer; `None` when absent or `null`.
    pub fn object(
        &self,
        tag: &str,
        go_type: &str,
    ) -> Result<Option<&'a Map<String, Value>>, DecodeError> {
        match self.get(tag) {
            None => Ok(None),
            Some(Value::Object(m)) => Ok(Some(m)),
            Some(v) => Err(type_error(v, &self.field_path(tag), go_type)),
        }
    }

    /// `jwt.NumericDate`: a JSON number of (possibly fractional) unix seconds.
    pub fn numeric_date(&self, tag: &str) -> Result<Option<f64>, DecodeError> {
        match self.get(tag) {
            None => Ok(None),
            Some(Value::Number(n)) => n.as_f64().map(Some).ok_or_else(|| {
                DecodeError(format!("json: invalid number for {}", self.field_path(tag)))
            }),
            Some(v) => Err(type_error(v, &self.field_path(tag), "*jwt.NumericDate")),
        }
    }

    /// `jwt.ClaimStrings`: a string or an array of strings.
    pub fn claim_strings(&self, tag: &str) -> Result<Vec<String>, DecodeError> {
        match self.get(tag) {
            None => Ok(Vec::new()),
            Some(Value::String(s)) => Ok(vec![s.clone()]),
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| match item {
                    Value::String(s) => Ok(s.clone()),
                    _ => Err(DecodeError(
                        "token has invalid claims: invalid type for claim".into(),
                    )),
                })
                .collect(),
            Some(_) => Err(DecodeError(
                "token has invalid claims: invalid type for claim".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn case_insensitive_lookup() {
        let v = json!({"RoomJoin": true, "room_admin": true, "canpublish": false});
        let m = v.as_object().unwrap();
        let o = GoObject::new(m, "video");
        assert!(o.bool("roomJoin").unwrap());
        assert!(!o.bool("roomAdmin").unwrap(), "snake_case must not match");
        assert_eq!(o.opt_bool("canPublish").unwrap(), Some(false));
        assert_eq!(o.opt_bool("canSubscribe").unwrap(), None);
    }

    #[test]
    fn grant_tags_use_go_simple_fold() {
        let v = json!({"Canſubscribe": false, "Kind": "agent", "ıdentity": "ignored"});
        let o = GoObject::new(v.as_object().unwrap(), "ClaimGrants");
        assert_eq!(o.opt_bool("canSubscribe").unwrap(), Some(false));
        assert_eq!(o.string("kind").unwrap(), "agent");
        assert_eq!(o.string("identity").unwrap(), "");
    }

    #[test]
    fn exact_key_preferred() {
        let v = json!({"ROOM": "a", "room": "b"});
        let o = GoObject::new(v.as_object().unwrap(), "video");
        assert_eq!(o.string("room").unwrap(), "b");
    }

    #[test]
    fn null_and_type_errors() {
        let v = json!({"canPublish": null, "roomJoin": "yes", "attributes": {"a": null}});
        let o = GoObject::new(v.as_object().unwrap(), "x");
        assert_eq!(o.opt_bool("canPublish").unwrap(), None);
        let err = o.bool("roomJoin").unwrap_err();
        assert!(err.0.contains("cannot unmarshal string"), "{err}");
        assert_eq!(
            o.string_map("attributes").unwrap(),
            vec![("a".to_string(), String::new())]
        );
    }

    #[test]
    fn claim_strings_accepts_string_or_list() {
        let v = json!({"aud": "x", "AUD2": ["a", "b"]});
        let o = GoObject::new(v.as_object().unwrap(), "c");
        assert_eq!(o.claim_strings("aud").unwrap(), vec!["x"]);
        assert_eq!(o.claim_strings("aud2").unwrap(), vec!["a", "b"]);
    }
}
