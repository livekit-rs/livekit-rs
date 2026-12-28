//! Static client codec restrictions shared by signaling, publication and SDP registration.
use crate::session::ClientMeta;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CodecRestrictions {
    pub disable_av1: bool,
    pub disable_vp9_publish: bool,
    pub disable_h264_publish: bool,
}

impl CodecRestrictions {
    pub fn for_client(client: &ClientMeta) -> Self {
        let safari = static_rule_eq(&client.browser, "safari");
        let firefox = static_rule_eq(&client.browser, "firefox")
            || static_rule_eq(&client.browser, "firefox mobile");
        Self {
            disable_av1: safari || firefox,
            disable_vp9_publish: safari
                && static_version_cmp(&client.browser_version, "18.3", ["18", "3", "0"]).is_gt()
                && static_version_cmp(&client.version, "2.13.1", ["2", "13", "1"]).is_lt(),
            disable_h264_publish: static_rule_eq(&client.os, "android")
                && (firefox || static_rule_eq(&client.device_model, "xiaomi 2201117ti")),
        }
    }

    pub fn can_subscribe(self, mime: &str) -> bool {
        !(self.disable_av1 && mime.eq_ignore_ascii_case("video/AV1"))
    }

    pub fn can_publish(self, mime: &str) -> bool {
        self.can_subscribe(mime)
            && !(self.disable_vp9_publish && mime.eq_ignore_ascii_case("video/VP9"))
            && !(self.disable_h264_publish && mime.eq_ignore_ascii_case("video/H264"))
    }
}

// Fixed static rules compare Go strings.ToLower against ASCII literals. The
// only non-ASCII runes whose Go simple-lower result is ASCII are U+0130 and
// U+212A (Go1.26.3 unicode CaseRanges); full lowercase expansions are unwanted.
fn static_rule_eq(value: &str, expected: &str) -> bool {
    debug_assert!(expected.is_ascii());
    value
        .chars()
        .map(|c| match c {
            '\u{0130}' => 'i',
            '\u{212a}' => 'k',
            _ => c.to_ascii_lowercase(),
        })
        .eq(expected.chars())
}

// Source ruleSdkVersion.compare uses x/mod semver.IsValid("v"+value), falling
// back to original string comparison when invalid. Both static RHS versions
// are releases, so no arbitrary prerelease-to-prerelease ordering is needed.
fn static_version_cmp(value: &str, release: &str, release_parts: [&str; 3]) -> std::cmp::Ordering {
    fn valid_number(s: &str) -> bool {
        !s.is_empty()
            && s.bytes().all(|b| b.is_ascii_digit())
            && (s.len() == 1 || !s.starts_with('0'))
    }
    fn identifiers(s: &str, prerelease: bool) -> bool {
        s.split('.').all(|id| {
            !id.is_empty()
                && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !(prerelease
                    && id.len() > 1
                    && id.starts_with('0')
                    && id.bytes().all(|b| b.is_ascii_digit()))
        })
    }
    fn parse(value: &str) -> Option<([&str; 3], bool)> {
        let cut = value.find(['-', '+']).unwrap_or(value.len());
        let (core, suffix) = value.split_at(cut);
        let mut parts = ["0"; 3];
        let mut count = 0;
        for number in core.split('.') {
            if count == 3 || !valid_number(number) {
                return None;
            }
            parts[count] = number;
            count += 1;
        }
        if !suffix.is_empty() && count != 3 {
            return None;
        }
        let mut remaining = suffix;
        let prerelease = remaining.starts_with('-');
        if prerelease {
            let after = &remaining[1..];
            let end = after.find('+').unwrap_or(after.len());
            if !identifiers(&after[..end], true) {
                return None;
            }
            remaining = &after[end..];
        }
        if let Some(build) = remaining.strip_prefix('+') {
            if !identifiers(build, false) {
                return None;
            }
            remaining = "";
        }
        if !remaining.is_empty() {
            return None;
        }
        Some((parts, prerelease))
    }
    let Some((parts, prerelease)) = parse(value) else {
        return value.cmp(release);
    };
    for (a, b) in parts.into_iter().zip(release_parts) {
        let cmp = a.len().cmp(&b.len()).then_with(|| a.cmp(b));
        if !cmp.is_eq() {
            return cmp;
        }
    }
    if prerelease {
        std::cmp::Ordering::Less
    } else {
        std::cmp::Ordering::Equal
    }
}
