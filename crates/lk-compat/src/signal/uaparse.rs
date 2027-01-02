//! Browser, OS and device rules from the Go server's uap-go dependency.
//! Keep source order within each axis. A match with an empty family falls through.
use regex::{Regex, RegexSet};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

struct Group {
    filter: RegexSet,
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
    rows.chunks(48)
        .map(|chunk| Group {
            filter: RegexSet::new(chunk.iter().map(|r| r[0].as_str())).expect("UA rules"),
            rules: chunk.iter().map(|r| (r.clone(), OnceLock::new())).collect(),
        })
        .collect()
}

fn parse(groups: &[Group], ua: &str, device: bool) -> (String, String) {
    for group in groups {
        for index in group.filter.matches(ua).iter() {
            let (row, pattern) = &group.rules[index];
            let re = pattern.get_or_init(|| Regex::new(&row[0]).expect("UA pattern"));
            let Some(captures) = re.captures(ua) else {
                continue;
            };
            let expand = |replacement: &str| {
                let mut value = String::new();
                captures.expand(replacement, &mut value);
                value
            };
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
    tables();
}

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
        assert!(!groups[0].filter.is_match(ua));
    }
}

#[test]
fn bundled_rules_have_no_escaped_class_literals() {
    let data: [Vec<Vec<String>>; 3] = serde_json::from_str(include_str!("ua_rules.json")).unwrap();
    for row in data.iter().flatten() {
        assert!(!row[0].contains(r"\\d") && !row[0].contains(r"\\w"));
    }
}
