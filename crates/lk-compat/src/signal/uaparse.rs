//! Browser, OS and device rules from the Go server's uap-go dependency.
//! Keep source order within each axis. A match with an empty family falls through.
use regex::{Regex, RegexSet};
use std::sync::OnceLock;

struct Group {
    filter: RegexSet,
    rules: Vec<(Vec<String>, OnceLock<Regex>)>,
}

fn compile(rows: Vec<Vec<String>>) -> Vec<Group> {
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

pub(super) fn labels(ua: &str) -> (String, String, String, String, String) {
    static TABLES: OnceLock<[Vec<Group>; 3]> = OnceLock::new();
    let [browsers, systems, devices] = TABLES.get_or_init(|| {
        let data: [Vec<Vec<String>>; 3] =
            serde_json::from_str(include_str!("ua_rules.json")).expect("UA tables");
        data.map(compile)
    });
    let (browser, version) = parse(browsers, ua, false);
    let (os, os_version) = parse(systems, ua, false);
    let (mut device, model) = parse(devices, ua, true);
    if !model.is_empty() && device != model {
        device.push(' ');
        device.push_str(&model);
    }
    (browser, version, os, os_version, device)
}
