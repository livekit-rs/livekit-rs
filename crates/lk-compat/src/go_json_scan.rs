//! Iterative first-value scanner matching Go encoding/json.Decoder syntax errors.
#[derive(Clone, Copy)]
enum Frame {
    Object(u8),
    Array(u8),
}
fn white(b: u8) -> bool {
    matches!(b, b' ' | b'\n' | b'\r' | b'\t')
}
pub(crate) fn ws(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && white(b[i]) {
        i += 1;
    }
    i
}
fn quote(b: u8) -> String {
    let s = match b {
        b'\'' => "\\'".into(),
        b'"' => "\"".into(),
        b'\\' => "\\\\".into(),
        7 => "\\a".into(),
        8 => "\\b".into(),
        12 => "\\f".into(),
        10 => "\\n".into(),
        13 => "\\r".into(),
        9 => "\\t".into(),
        11 => "\\v".into(),
        0..=31 | 127 => format!("\\x{b:02x}"),
        128..=160 | 173 => format!("\\u{b:04x}"),
        _ => char::from(b).to_string(),
    };
    format!("'{s}'")
}
fn bad(b: u8, context: &str) -> String {
    format!("invalid character {} {context}", quote(b))
}
pub(crate) fn string_end(b: &[u8], mut i: usize) -> Result<usize, String> {
    i += 1;
    while i < b.len() {
        match b[i] {
            b'"' => return Ok(i + 1),
            b'\\' => {
                i += 1;
                if i == b.len() {
                    return Err("unexpected EOF".into());
                }
                match b[i] {
                    b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'/' | b'"' => {}
                    b'u' => {
                        for _ in 0..4 {
                            i += 1;
                            if i == b.len() {
                                return Err("unexpected EOF".into());
                            }
                            if !b[i].is_ascii_hexdigit() {
                                return Err(bad(b[i], "in \\u hexadecimal character escape"));
                            }
                        }
                    }
                    c if c.is_ascii_graphic() => {
                        return Err(format!(
                            r"invalid escape sequence `\{}` in string",
                            char::from(c)
                        ));
                    }
                    c => return Err(bad(c, "in string escape code")),
                }
            }
            c if c < 32 => return Err(bad(c, "in string literal")),
            _ => {}
        }
        i += 1;
    }
    Err("unexpected EOF".into())
}
fn scalar_end(b: &[u8], mut i: usize) -> Result<usize, String> {
    if b[i] == b'"' {
        return string_end(b, i);
    }
    if matches!(b[i], b't' | b'f' | b'n') {
        let literal: &[u8] = match b[i] {
            b't' => b"true",
            b'f' => b"false",
            _ => b"null",
        };
        for (offset, want) in literal.iter().copied().enumerate().skip(1) {
            let at = i + offset;
            let got = *b.get(at).ok_or("unexpected EOF")?;
            if got != want {
                return Err(bad(
                    got,
                    &format!(
                        "in literal {} (expecting '{}')",
                        std::str::from_utf8(literal).unwrap(),
                        char::from(want)
                    ),
                ));
            }
        }
        return Ok(i + literal.len());
    }
    if b[i] == b'-' {
        i += 1;
        let got = *b.get(i).ok_or("unexpected EOF")?;
        if !got.is_ascii_digit() {
            return Err(bad(got, "in numeric literal"));
        }
    }
    match b.get(i).copied() {
        Some(b'0') => i += 1,
        Some(b'1'..=b'9') => {
            i += 1;
            while b.get(i).is_some_and(u8::is_ascii_digit) {
                i += 1;
            }
        }
        Some(c) => return Err(bad(c, "looking for beginning of value")),
        None => return Err("unexpected EOF".into()),
    }
    if b.get(i) == Some(&b'.') {
        i += 1;
        let got = *b.get(i).ok_or("unexpected EOF")?;
        if !got.is_ascii_digit() {
            return Err(bad(got, "after decimal point in numeric literal"));
        }
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
    }
    if b.get(i).is_some_and(|c| matches!(c, b'e' | b'E')) {
        i += 1;
        if b.get(i).is_some_and(|c| matches!(c, b'+' | b'-')) {
            i += 1;
        }
        let got = *b.get(i).ok_or("unexpected EOF")?;
        if !got.is_ascii_digit() {
            return Err(bad(got, "in exponent of numeric literal"));
        }
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
    }
    Ok(i)
}
/// End offset of exactly the FIRST complete JSON value, matching Decoder.Decode.
pub(crate) fn value_end(b: &[u8], start: usize) -> Result<usize, String> {
    let mut i = ws(b, start);
    if i == b.len() {
        return Err(if start == 0 { "EOF" } else { "unexpected EOF" }.into());
    }
    let mut stack: Vec<Frame> = Vec::new();
    let mut need_value = true;
    loop {
        i = ws(b, i);
        let c = *b.get(i).ok_or("unexpected EOF")?;
        if need_value {
            if matches!(c, b'{' | b'[') {
                stack.push(if c == b'{' {
                    Frame::Object(0)
                } else {
                    Frame::Array(0)
                });
                if stack.len() > 10000 {
                    return Err(bad(c, "exceeded max depth"));
                }
                i += 1;
                need_value = false;
                continue;
            }
            i = scalar_end(b, i)?;
            need_value = false;
            if stack.is_empty() {
                return Ok(i);
            }
            continue;
        }
        let Some(frame) = stack.last_mut() else {
            return Ok(i);
        };
        match frame {
            Frame::Object(state) => match *state {
                0 | 1 => {
                    if *state == 0 && c == b'}' {
                        stack.pop();
                        i += 1;
                        if stack.is_empty() {
                            return Ok(i);
                        }
                    } else {
                        if c != b'"' {
                            return Err(bad(c, "looking for beginning of object key string"));
                        }
                        i = string_end(b, i)?;
                        *state = 2;
                    }
                }
                2 => {
                    if c != b':' {
                        return Err(bad(c, "after object key"));
                    }
                    i += 1;
                    *state = 3;
                    need_value = true;
                }
                _ => match c {
                    b',' => {
                        i += 1;
                        *state = 1;
                    }
                    b'}' => {
                        stack.pop();
                        i += 1;
                        if stack.is_empty() {
                            return Ok(i);
                        }
                    }
                    _ => return Err(bad(c, "after object key:value pair")),
                },
            },
            Frame::Array(state) => match *state {
                0 | 1 => {
                    if *state == 0 && c == b']' {
                        stack.pop();
                        i += 1;
                        if stack.is_empty() {
                            return Ok(i);
                        }
                    } else {
                        *state = 2;
                        need_value = true;
                    }
                }
                _ => match c {
                    b',' => {
                        i += 1;
                        *state = 1;
                    }
                    b']' => {
                        stack.pop();
                        i += 1;
                        if stack.is_empty() {
                            return Ok(i);
                        }
                    }
                    _ => return Err(bad(c, "after array element")),
                },
            },
        }
    }
}
