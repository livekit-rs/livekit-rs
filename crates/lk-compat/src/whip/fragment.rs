// Derived from LiveKit protocol/sdp/sdp.go (Apache-2.0), fixed source in SOURCE.json.
pub(super) const MAX_SDP_BYTES: usize = 2 * 1024 * 1024;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ice {
    pub ufrag: String,
    pub pwd: String,
    pub lite: Option<bool>,
    pub options: String,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Media {
    pub info: String,
    pub mid: String,
    pub ice: Ice,
    pub candidates: Vec<String>,
    pub end_of_candidates: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fragment {
    pub group: String,
    pub ice: Ice,
    pub media: Media,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    DescriptionLimit,
    InvalidMedia,
    TooManyMedia,
    InvalidAttribute,
    MissingMedia,
    BundleMismatch { expected: String, got: String },
    MissingUfrag,
    MissingPwd,
    ConflictingUfrag,
    ConflictingPwd,
    IceLiteMismatch,
    IceOptionsMismatch,
    MissingMid,
    MissingBundle,
    MissingBundleMedia(String),
}
impl Fragment {
    pub fn parse(text: &str) -> Result<Self, Error> {
        if text.len() > MAX_SDP_BYTES {
            return Err(Error::DescriptionLimit);
        }
        let mut group = String::new();
        let mut ice = Ice::default();
        let mut media: Option<Media> = None;
        for input in text.split('\n') {
            let line = input.trim_end_matches([' ', '\r']);
            if line.is_empty() {
                continue;
            }
            if line.starts_with('m') {
                if line.len() < 3 || line.as_bytes()[1] != b'=' {
                    return Err(Error::InvalidMedia);
                }
                if media.is_some() {
                    return Err(Error::TooManyMedia);
                }
                media = Some(Media {
                    info: line[2..].to_owned(),
                    ..Default::default()
                });
            }
            if !line.starts_with('a') {
                continue;
            }
            if line.len() < 2 || line.as_bytes()[1] != b'=' {
                return Err(Error::InvalidAttribute);
            }
            let attr = &line[2..];
            let Some((key, value)) = attr.split_once(':') else {
                if attr == "ice-lite" {
                    media.as_mut().map_or(&mut ice, |m| &mut m.ice).lite = Some(true);
                }
                // Fixed Go Unmarshal ignores bare end-of-candidates here, too.
                continue;
            };
            match key {
                "group" => group = value.to_owned(),
                "ice-ufrag" => {
                    media.as_mut().map_or(&mut ice, |m| &mut m.ice).ufrag = value.to_owned()
                }
                "ice-pwd" => media.as_mut().map_or(&mut ice, |m| &mut m.ice).pwd = value.to_owned(),
                "ice-options" => {
                    media.as_mut().map_or(&mut ice, |m| &mut m.ice).options = value.to_owned()
                }
                "mid" => {
                    if let Some(m) = media.as_mut() {
                        m.mid = value.to_owned();
                    }
                }
                "candidate" => {
                    if let Some(m) = media.as_mut() {
                        if m.candidates.len() == 256 {
                            return Err(Error::DescriptionLimit);
                        }
                        m.candidates.push(value.to_owned());
                    }
                }
                "end-of-candidates" => {
                    if let Some(m) = media.as_mut() {
                        m.end_of_candidates = true;
                    }
                }
                _ => {}
            }
        }
        let media = media.ok_or(Error::MissingMedia)?;
        if !group.is_empty() {
            let ids: Vec<_> = group.split(' ').collect();
            if ids.len() > 1 && ids[0].eq_ignore_ascii_case("BUNDLE") && media.mid != ids[1] {
                return Err(Error::BundleMismatch {
                    expected: ids[1].to_owned(),
                    got: media.mid.clone(),
                });
            }
        }
        Ok(Self { group, ice, media })
    }
    pub fn credentials(&self) -> Result<(&str, &str), Error> {
        let ufrags: Vec<_> = [&self.ice.ufrag, &self.media.ice.ufrag]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();
        let pwds: Vec<_> = [&self.ice.pwd, &self.media.ice.pwd]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();
        let ufrag = ufrags.first().ok_or(Error::MissingUfrag)?;
        let pwd = pwds.first().ok_or(Error::MissingPwd)?;
        if ufrags.iter().any(|s| s != ufrag) {
            return Err(Error::ConflictingUfrag);
        }
        if pwds.iter().any(|s| s != pwd) {
            return Err(Error::ConflictingPwd);
        }
        Ok((ufrag, pwd))
    }
    pub fn marshal(&self) -> String {
        let mut out = String::new();
        let add = |out: &mut String, key: &str, value: &str| {
            out.push_str(key);
            out.push_str(value);
            out.push_str("\r\n");
        };
        if !self.group.is_empty() {
            add(&mut out, "a=group:", &self.group);
        }
        self.ice.marshal_into(&mut out);
        if !self.media.info.is_empty() {
            add(&mut out, "m=", &self.media.info);
        }
        if !self.media.mid.is_empty() {
            add(&mut out, "a=mid:", &self.media.mid);
        }
        self.media.ice.marshal_into(&mut out);
        for c in &self.media.candidates {
            add(&mut out, "a=candidate:", c);
        }
        if self.media.end_of_candidates {
            add(&mut out, "a=end-of-candidates", "");
        }
        out
    }
    /// Patch only an already validated full SDP, never use this as offer validation.
    /// Replace bundled credentials but install candidates only at the first matching MID.
    pub fn patch(&self, document: &mut Document) -> Result<(), Error> {
        check_ice(&self.ice, &document.session)?;
        if self.media.mid.is_empty()
            || !document
                .media
                .iter()
                .any(|lines| attr(lines, "mid") == Some(self.media.mid.as_str()))
        {
            return Err(Error::MissingMid);
        }
        for lines in &document.media {
            check_ice(&self.media.ice, lines)?;
        }
        let session_ice =
            (!self.ice.ufrag.is_empty() && !self.ice.pwd.is_empty()).then_some(&self.ice);
        // Count CRLF and every repeated credential before allocating replacements.
        let mut size = section_size(&document.session, session_ice, false);
        for lines in &document.media {
            size += section_size(lines, Some(&self.media.ice), true);
            if size > MAX_SDP_BYTES {
                return Err(Error::DescriptionLimit);
            }
        }
        for candidate in &self.media.candidates {
            size += "a=candidate:".len() + candidate.len() + 2;
        }
        if self.media.end_of_candidates {
            size += "a=end-of-candidates".len() + 2;
        }
        if size > MAX_SDP_BYTES {
            return Err(Error::DescriptionLimit);
        }
        if let Some(ice) = session_ice {
            replace_existing(&mut document.session, ice);
        }
        let mut patched = false;
        for lines in &mut document.media {
            replace_existing(lines, &self.media.ice);
            lines.retain(|line| !is_candidate_line(line));
            if patched || attr(lines, "mid") != Some(self.media.mid.as_str()) {
                continue;
            }
            patched = true;
            lines.extend(
                self.media
                    .candidates
                    .iter()
                    .map(|c| format!("a=candidate:{c}")),
            );
            if self.media.end_of_candidates {
                lines.push("a=end-of-candidates".to_owned());
            }
        }
        Ok(())
    }
}
impl Ice {
    fn marshal_into(&self, out: &mut String) {
        if !self.ufrag.is_empty() {
            out.push_str(&format!("a=ice-ufrag:{}\r\n", self.ufrag));
        }
        if !self.pwd.is_empty() {
            out.push_str(&format!("a=ice-pwd:{}\r\n", self.pwd));
        }
        if self.lite == Some(true) {
            out.push_str("a=ice-lite\r\n");
        }
        if !self.options.is_empty() {
            out.push_str(&format!("a=ice-options:{}\r\n", self.options));
        }
    }
}
// Pion stores a property attribute and a colon followed by an empty
// value with the same key and empty value.
fn attribute(line: &str) -> Option<(&str, &str)> {
    let field = line.strip_prefix("a=")?;
    Some(field.split_once(':').unwrap_or((field, "")))
}

fn attr<'a>(lines: &'a [String], key: &str) -> Option<&'a str> {
    lines.iter().find_map(|line| {
        let (name, value) = attribute(line)?;
        (name == key).then_some(value)
    })
}
fn check_ice(ice: &Ice, lines: &[String]) -> Result<(), Error> {
    if ice.lite.is_none() && ice.options.is_empty() {
        return Ok(());
    }
    for line in lines {
        if (line == "a=ice-lite" || line.starts_with("a=ice-lite:")) && ice.lite != Some(true) {
            return Err(Error::IceLiteMismatch);
        }
        if let Some(("ice-options", value)) = attribute(line)
            && !ice.options.is_empty()
            && ice.options != value
        {
            return Err(Error::IceOptionsMismatch);
        }
    }
    Ok(())
}
fn is_candidate_line(line: &str) -> bool {
    matches!(line, "a=candidate" | "a=end-of-candidates")
        || line.starts_with("a=candidate:")
        || line.starts_with("a=end-of-candidates:")
}

// Size preflight and mutation must agree for every occurrence of a key.
fn replacement<'a>(line: &str, ice: &'a Ice) -> Option<(&'static str, &'a str)> {
    match attribute(line)?.0 {
        "ice-ufrag" if !ice.ufrag.is_empty() => Some(("a=ice-ufrag:", &ice.ufrag)),
        "ice-pwd" if !ice.pwd.is_empty() => Some(("a=ice-pwd:", &ice.pwd)),
        _ => None,
    }
}

fn section_size(lines: &[String], ice: Option<&Ice>, remove_candidates: bool) -> usize {
    lines
        .iter()
        .filter(|line| !remove_candidates || !is_candidate_line(line))
        .map(|line| {
            let len = ice
                .and_then(|ice| replacement(line, ice))
                .map_or(line.len(), |(prefix, value)| prefix.len() + value.len());
            len + 2
        })
        .sum()
}

fn replace_existing(lines: &mut [String], ice: &Ice) {
    for line in lines {
        if let Some((prefix, value)) = replacement(line, ice) {
            *line = format!("{prefix}{value}");
        }
    }
}
// lksdp builds the restart answer from Pion's parsed MediaName, including
// decimal port and optional range. Payload format identifiers stay strings.
fn answer_media_info(raw: &str) -> String {
    let mut fields = raw.split_ascii_whitespace();
    let (Some(kind), Some(port), Some(protocol)) = (fields.next(), fields.next(), fields.next())
    else {
        return raw.to_owned();
    };
    let mut parts = port.split('/');
    let Ok(number) = parts.next().unwrap_or_default().parse::<u16>() else {
        return raw.to_owned();
    };
    let mut info = format!("{kind} {number}");
    if let Some(count) = parts.next() {
        let Ok(count) = count.parse::<i64>() else {
            return raw.to_owned();
        };
        info.push('/');
        info.push_str(&count.to_string());
    }
    info.push(' ');
    info.push_str(protocol);
    info.push(' ');
    for (index, format) in fields.enumerate() {
        if index > 0 {
            info.push(' ');
        }
        info.push_str(format);
    }
    info
}

/// Structural editing representation AFTER a real full SDP parser has accepted it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Document {
    pub session: Vec<String>,
    pub media: Vec<Vec<String>>,
}
impl Document {
    pub fn wire_size(&self) -> usize {
        section_size(&self.session, None, false)
            + self
                .media
                .iter()
                .map(|lines| section_size(lines, None, false))
                .sum::<usize>()
    }

    pub fn from_validated(text: &str) -> Self {
        let mut out = Self::default();
        for line in text
            .split('\n')
            .map(|s| s.trim_end_matches('\r'))
            .filter(|s| !s.is_empty())
        {
            if line.starts_with("m=") {
                out.media.push(Vec::new());
            }
            if let Some(media) = out.media.last_mut() {
                media.push(line.to_owned());
            } else {
                out.session.push(line.to_owned());
            }
        }
        out
    }
    pub fn marshal(&self) -> String {
        self.session
            .iter()
            .chain(self.media.iter().flatten())
            .map(|s| format!("{s}\r\n"))
            .collect()
    }
    pub fn bundle_mid(&self) -> Option<&str> {
        let mut group = attr(&self.session, "group")?.split(' ');
        if !group.next()?.eq_ignore_ascii_case("BUNDLE") {
            return None;
        }
        group.next()
    }

    /// Pion selects a credential pair from one scope. Rejected media outside
    /// the bundle may still carry the previous ICE generation.
    pub fn effective_ice_credentials(&self) -> Result<(String, String), Error> {
        let source = if attr(&self.session, "ice-ufrag").is_some_and(|u| !u.is_empty()) {
            &self.session
        } else {
            match self.bundle_mid() {
                Some(mid) => self
                    .media
                    .iter()
                    .find(|lines| attr(lines, "mid") == Some(mid)),
                None => self.media.first(),
            }
            .ok_or(Error::MissingUfrag)?
        };
        let ufrag = attr(source, "ice-ufrag")
            .filter(|v| !v.is_empty())
            .ok_or(Error::MissingUfrag)?;
        let pwd = attr(source, "ice-pwd")
            .filter(|v| !v.is_empty())
            .ok_or(Error::MissingPwd)?;
        Ok((ufrag.to_owned(), pwd.to_owned()))
    }

    pub fn extract_fragment(&self) -> Result<Fragment, Error> {
        let group = attr(&self.session, "group").ok_or(Error::MissingBundle)?;
        let mid = self.bundle_mid().ok_or(Error::MissingBundle)?;
        let lines = self
            .media
            .iter()
            .find(|lines| attr(lines, "mid") == Some(mid))
            .ok_or_else(|| Error::MissingBundleMedia(mid.to_owned()))?;
        let extract = |lines: &[String]| Ice {
            ufrag: attr(lines, "ice-ufrag").unwrap_or_default().to_owned(),
            pwd: attr(lines, "ice-pwd").unwrap_or_default().to_owned(),
            lite: attr(lines, "ice-lite").map(|_| true),
            options: attr(lines, "ice-options").unwrap_or_default().to_owned(),
        };
        Ok(Fragment {
            group: group.to_owned(),
            ice: extract(&self.session),
            media: Media {
                info: lines
                    .first()
                    .and_then(|s| s.strip_prefix("m="))
                    .map(answer_media_info)
                    .unwrap_or_default(),
                mid: mid.to_owned(),
                ice: extract(lines),
                candidates: lines
                    .iter()
                    .filter_map(|s| match attribute(s) {
                        Some(("candidate", value)) => Some(value.to_owned()),
                        _ => None,
                    })
                    .collect(),
                end_of_candidates: attr(lines, "end-of-candidates").is_some(),
            },
        })
    }
}

#[cfg(test)]
mod restart_limits {
    use super::*;

    #[test]
    fn restart_answer_uses_pion_media_and_candidate_serialization() {
        let header = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n";
        let group = "a=group:BUNDLE 0\r\n";
        let media = "m=audio 0009/02  UDP/TLS/RTP/SAVPF 111  0\r\n";
        let ice = "a=mid:0\r\na=ice-ufrag:u\r\na=ice-pwd:p\r\n";
        let tail = "a=candidate:1 1 udp 1 192.0.2.1 5000 typ host\r\na=end-of-candidates\r\n";
        let extract = |bundle: &str| {
            Document::from_validated(&format!(
                "{header}{bundle}{media}{ice}a=candidate\r\n{tail}"
            ))
            .extract_fragment()
        };
        assert_eq!(
            extract(group).unwrap().marshal(),
            format!("{group}m=audio 9/2 UDP/TLS/RTP/SAVPF 111 0\r\n{ice}a=candidate:\r\n{tail}")
        );
        assert_eq!(extract("").unwrap_err().to_string(), "could not get bundle mid");
        assert_eq!(
            extract("a=group:BUNDLE x\r\n").unwrap_err().to_string(),
            "could not find bundle media: x"
        );
    }

    #[test]
    fn restart_patches_valueless_credentials_and_checks_empty_options() {
        let full = concat!(
            "v=0\r\no=- 123 123 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n",
            "a=group:BUNDLE 0\r\na=ice-ufrag:s\r\na=ice-pwd:p\r\n",
            "m=audio 9 RTP/AVP 0\r\na=mid:0\r\na=ice-ufrag\r\na=ice-pwd\r\n",
        );
        let patch = Fragment::parse(concat!(
            "m=audio 9 RTP/AVP 0\r\na=mid:0\r\na=ice-options:trickle\r\n",
            "a=ice-ufrag:new\r\na=ice-pwd:secret\r\n",
        ))
        .unwrap();
        let mut doc = Document::from_validated(full);
        patch.patch(&mut doc).unwrap();
        assert_eq!(doc.wire_size(), 158);
        assert_eq!(doc.media[0][2..], ["a=ice-ufrag:new", "a=ice-pwd:secret"]);

        let mut conflict = Document::from_validated(&format!("{full}a=ice-options\r\n"));
        let before = conflict.clone();
        assert_eq!(patch.patch(&mut conflict), Err(Error::IceOptionsMismatch));
        assert_eq!(conflict, before);

        let mut large = Document::from_validated(full);
        large.media[0].push("a=ice-pwd".into());
        large.media[0].push("a=ice-pwd".into());
        large.media[0].push("a=ice-pwd".into());
        let mut expanded = patch;
        expanded.media.ice.pwd = "x".repeat(MAX_SDP_BYTES / 4);
        assert_eq!(expanded.patch(&mut large), Err(Error::DescriptionLimit));
        assert_eq!(large.media[0][2], "a=ice-ufrag");
    }

    #[test]
    fn full_sdp_uses_one_credential_pair_while_fragments_reject_conflicts() {
        let session = "a=ice-ufrag:s\r\na=ice-pwd:sp\r\n";
        let group = "a=group:BUNDLE 1\r\n";
        let first = "m=audio 0 RTP/AVP 0\r\na=mid:0\r\na=ice-ufrag:a\r\na=ice-pwd:ap\r\n";
        let second = "m=video 9 RTP/AVP 96\r\na=mid:1\r\na=ice-ufrag:b\r\na=ice-pwd:bp\r\n";
        let pair = |s: String| Document::from_validated(&s).effective_ice_credentials();
        assert_eq!(
            pair(format!("{session}{group}{first}{second}")),
            Ok(("s".into(), "sp".into()))
        );
        assert_eq!(
            pair(format!("{group}{first}{second}")),
            Ok(("b".into(), "bp".into()))
        );
        assert_eq!(
            pair(format!("{first}{second}")),
            Ok(("a".into(), "ap".into()))
        );
        assert_eq!(pair(format!("{group}{first}")), Err(Error::MissingUfrag));
        assert_eq!(
            pair(format!("a=ice-ufrag:s\r\n{first}")),
            Err(Error::MissingPwd)
        );
        let fragment = Fragment::parse(&format!("{session}{second}")).unwrap();
        assert_eq!(fragment.credentials(), Err(Error::ConflictingUfrag));
    }

    #[test]
    fn only_first_matching_mid_gets_candidates_but_all_sections_change_credentials() {
        let section = |mid| {
            format!(
                "m=audio 9 RTP/AVP 0\r\na=mid:{mid}\r\na=ice-ufrag:old\r\na=candidate:old\r\na=end-of-candidates\r\n"
            )
        };
        let mut doc = Document::from_validated(&(section(0) + &section(1) + &section(1)));
        let f = Fragment::parse(
            "m=audio 9 RTP/AVP 0\r\na=mid:1\r\na=ice-ufrag:new\r\na=candidate:new\r\n",
        )
        .unwrap();
        f.patch(&mut doc).unwrap();
        let out = doc.marshal();
        assert_eq!(out.matches("a=candidate:new").count(), 1);
        assert!(doc.media[1].iter().any(|l| l == "a=candidate:new"));
        assert_eq!(out.matches("a=ice-ufrag:new").count(), 3);
        assert!(!out.contains("old") && !out.contains("end-of-candidates"));
    }

    #[test]
    fn oversized_fragment_or_expanded_credentials_are_rejected_before_mutation() {
        let head = "m=video 9 RTP/AVP 96\r\na=mid:0\r\n";
        let candidates = |n| Fragment::parse(&format!("{head}{}", "a=candidate:c\r\n".repeat(n)));
        assert!(candidates(256).is_ok());
        assert!(candidates(257).is_err());
        assert!(Fragment::parse(&format!("{head}{}", "x".repeat(2 * 1024 * 1024))).is_err());
        let mut doc = Document::from_validated(&format!("{head}{}", "a=ice-pwd:x\r\n".repeat(512)));
        let before = doc.clone();
        let f = Fragment::parse(&format!("{head}a=ice-pwd:{}\r\n", "x".repeat(4096))).unwrap();
        assert!(f.patch(&mut doc).is_err());
        assert_eq!(doc, before);
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DescriptionLimit => f.write_str("remote description exceeds transport limits"),
            Self::InvalidMedia => f.write_str("invalid media section"),
            Self::TooManyMedia => f.write_str("too many media sections"),
            Self::InvalidAttribute => f.write_str("invalid attribute"),
            Self::MissingMedia => f.write_str("missing media section"),
            Self::BundleMismatch { expected, got } => {
                write!(f, "bundle media mismatch, expected: {expected}, got: {got}")
            }
            Self::IceLiteMismatch => f.write_str("ice lite mismatch"),
            Self::IceOptionsMismatch => f.write_str("ice options mismatch"),
            Self::MissingMid => f.write_str("could not find media mid"),
            Self::MissingBundle => f.write_str("could not get bundle mid"),
            Self::MissingBundleMedia(mid) => write!(f, "could not find bundle media: {mid}"),
            // Credential errors are translated into ErrInvalidSDPFragment at the HTTP
            // trickle boundary; never emit internal Rust enum names to the client.
            Self::MissingUfrag
            | Self::MissingPwd
            | Self::ConflictingUfrag
            | Self::ConflictingPwd => f.write_str("invalid sdp fragment"),
        }
    }
}
