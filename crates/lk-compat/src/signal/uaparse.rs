//! Browser, OS and device rules from the Go server's uap-go dependency.
//! Keep source order within each axis. A match with an empty family falls through.
#[path = "ua_keys.rs"]
mod ua_keys;
use aho_corasick::{AhoCorasick, AhoCorasickKind};
use regex_automata::nfa::thompson::pikevm::PikeVM as Regex;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

struct Group {
    filter: AhoCorasick,
    owners: Vec<usize>,
    always: Vec<usize>,
    rules: Vec<(Vec<String>, OnceLock<Regex>)>,
}

fn compile(mut rows: Vec<Vec<String>>) -> Vec<Group> {
    // Go regexp uses ASCII digits and word characters. Expanding Unicode
    // classes across the entire UA table also inflates the startup filters.
    // Normalize before building both the filter and the capture regex.
    for row in &mut rows {
        row[0] = row[0]
            .replace(r"\d", "[0-9]")
            .replace(r"\w", "[0-9A-Za-z_]");
    }
    let mut keys = Vec::new();
    let mut owners = Vec::new();
    let mut always = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let required = ua_keys::required(&row[0]);
        if required.is_empty() {
            always.push(index);
        }
        for key in required {
            keys.push(key);
            owners.push(index);
        }
    }
    let filter = AhoCorasick::builder()
        .ascii_case_insensitive(true)
        .kind(Some(AhoCorasickKind::ContiguousNFA))
        .build(keys)
        .expect("UA filter");
    vec![Group {
        filter,
        owners,
        always,
        rules: rows.into_iter().map(|row| (row, OnceLock::new())).collect(),
    }]
}

fn parse(groups: &[Group], ua: &str, device: bool) -> (String, String) {
    for group in groups {
        let mut candidates = vec![false; group.rules.len()];
        for &index in &group.always {
            candidates[index] = true;
        }
        for hit in group.filter.find_overlapping_iter(ua) {
            candidates[group.owners[hit.pattern().as_usize()]] = true;
        }
        for (index, matched) in candidates.into_iter().enumerate() {
            if !matched {
                continue;
            }
            let (row, pattern) = &group.rules[index];
            let re = pattern.get_or_init(|| Regex::new(&row[0]).expect("UA pattern"));
            let mut captures = re.create_captures();
            re.captures(&mut re.create_cache(), ua, &mut captures);
            if !captures.is_match() {
                continue;
            }
            let expand = |replacement: &str| captures.interpolate_string(ua, replacement);
            let family = expand(&row[1]);
            if family.trim().is_empty() {
                continue;
            }
            if device {
                return (family.trim().to_owned(), expand(&row[2]).trim().to_owned());
            }
            let mut version = expand(&row[2]);
            for part in &row[3..] {
                let value = expand(part);
                if !value.is_empty() {
                    version.push('.');
                    version.push_str(&value);
                }
            }
            return (family, version);
        }
    }
    ("Other".into(), String::new())
}

type Labels = (String, String, String, String, String);

// All three axes share a lookup key and the Go parser's 1024-entry bound.
// Store only inferred labels. Explicit values belong to each join independently.
#[derive(Default)]
struct Cache {
    entries: HashMap<String, (u64, Arc<OnceLock<Labels>>)>,
    clock: u64,
}

impl Cache {
    fn slot(&mut self, ua: &str) -> Arc<OnceLock<Labels>> {
        self.clock = self.clock.wrapping_add(1);
        if let Some((stamp, slot)) = self.entries.get_mut(ua) {
            *stamp = self.clock;
            return slot.clone();
        }
        if self.entries.len() == 1024
            && let Some((key, _)) = self.entries.iter().min_by_key(|(_, (stamp, _))| *stamp)
        {
            let key = key.clone();
            self.entries.remove(&key);
        }
        let slot = Arc::new(OnceLock::new());
        self.entries
            .insert(ua.to_owned(), (self.clock, slot.clone()));
        slot
    }
}

pub(super) fn labels(ua: &str) -> Labels {
    if ua.is_empty() {
        return (
            "Other".into(),
            String::new(),
            "Other".into(),
            String::new(),
            "Other".into(),
        );
    }
    static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Default::default);
    // Release the cache lock before matching, while coalescing concurrent identical requests.
    let slot = CACHE.lock().unwrap_or_else(|e| e.into_inner()).slot(ua);
    slot.get_or_init(|| parse_labels(ua)).clone()
}

fn tables() -> &'static [Vec<Group>; 3] {
    static TABLES: OnceLock<[Vec<Group>; 3]> = OnceLock::new();
    TABLES.get_or_init(|| {
        let data: [Vec<Vec<String>>; 3] =
            serde_json::from_str(include_str!("ua_rules.json")).expect("UA tables");
        let [browsers, systems, devices] = data;
        std::thread::scope(|scope| {
            let browsers = scope.spawn(|| compile(browsers));
            let systems = scope.spawn(|| compile(systems));
            let devices = compile(devices);
            [browsers.join().unwrap(), systems.join().unwrap(), devices]
        })
    })
}

/// Compile the shared filters before admission. The SDK uses connection setup
/// time to seed video bitrate, so first-join compilation can suppress simulcast.
pub fn prepare_user_agent_parser() {
    // Warm exact captures for common signaling clients before admission.
    for ua in WARM_CLIENTS {
        parse_labels(ua);
    }
}

const WARM_CLIENTS: &[&str] = &[
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:130.0) Gecko/20100101 Firefox/130.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Version/18.0 Mobile/15E148 Safari/604.1",
    "Go-http-client/1.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Linux; Android 14; Pixel 7 Build/ABC) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
];

fn parse_labels(ua: &str) -> Labels {
    let [browsers, systems, devices] = tables();
    let (browser, version) = parse(browsers, ua, false);
    let (os, os_version) = parse(systems, ua, false);
    let (mut device, model) = parse(devices, ua, true);
    if !model.is_empty() && device != model {
        device.push(' ');
        device.push_str(&model);
    }
    (browser, version, os, os_version, device)
}

#[test]
fn repeated_joins_share_a_slot_and_refresh_its_eviction_order() {
    let mut cache = Cache::default();
    let first = cache.slot("first");
    for n in 0..1023 {
        cache.slot(&n.to_string());
    }
    assert!(Arc::ptr_eq(&first, &cache.slot("first")));
    cache.slot("new");
    assert_eq!(cache.entries.len(), 1024);
    assert!(!cache.entries.contains_key("0"));
    assert!(Arc::ptr_eq(&first, &cache.slot("first")));
}

#[test]
fn ua_classes_match_go_ascii_ranges() {
    let rows = vec![vec![r"^(\w+)/(\d+)[\d.]$".into(), "$1".into(), "$2".into()]];
    let groups = compile(rows);
    assert_eq!(
        parse(&groups, "Web_1/12.", false),
        ("Web_1".into(), "12".into())
    );
    for ua in ["Web/١2.", "Web/12٣", "Wéb/12."] {
        assert_eq!(parse(&groups, ua, false).0, "Other");
    }
}

#[test]
fn bundled_rules_have_no_escaped_class_literals() {
    let data: [Vec<Vec<String>>; 3] = serde_json::from_str(include_str!("ua_rules.json")).unwrap();
    for row in data.iter().flatten() {
        assert!(!row[0].contains(r"\\d") && !row[0].contains(r"\\w"));
    }
}

#[test]
fn overlap_alternation_and_fallback_preserve_rule_priority() {
    let rows = [
        (r"(?i)(bot|web)", ""),
        (r"(?i)(bot|web)", "$1"),
        ("robot", "late"),
        (r"^([0-9]+)$", "$1"),
        ("(?:ab)?(é)", "$1"),
        ("(?:XY|[0-9])", "otherwise"),
    ];
    let groups = compile(
        rows.into_iter()
            .map(|(p, label)| vec![p.to_owned(), label.to_owned(), String::new()])
            .collect(),
    );
    for (input, family) in [
        ("robot", "bot"),
        ("WEB", "WEB"),
        ("123", "123"),
        ("é", "é"),
        ("a9", "otherwise"),
    ] {
        assert_eq!(parse(&groups, input, false).0, family);
    }
}

#[test]
fn common_clients_reuse_prepared_captures() {
    let rules: [Vec<Vec<String>>; 3] = serde_json::from_str(include_str!("ua_rules.json")).unwrap();
    for (axis, rows) in rules.into_iter().enumerate() {
        let groups = compile(rows);
        let run = || {
            WARM_CLIENTS
                .iter()
                .map(|ua| parse(&groups, ua, axis == 2))
                .collect::<Vec<_>>()
        };
        let count = || {
            groups
                .iter()
                .flat_map(|g| &g.rules)
                .filter(|(_, p)| p.get().is_some())
                .count()
        };
        let expected = run();
        let warmed = count();
        assert!(warmed > 0);
        assert_eq!(run(), expected);
        assert_eq!(warmed, count());
    }
}
