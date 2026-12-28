use super::*;
use prost::Message;
fn meta(browser: &str, version: &str, os: &str, model: &str) -> ClientMeta {
    ClientMeta {
        browser: browser.into(),
        browser_version: version.into(),
        os: os.into(),
        device_model: model.into(),
        ..Default::default()
    }
}
fn publish_codecs(c: Option<pb::ClientConfiguration>) -> Vec<String> {
    c.and_then(|c| c.disabled_codecs)
        .map(|d| d.publish.into_iter().map(|c| c.mime).collect())
        .unwrap_or_default()
}
#[test]
fn old_public_static_config_safari_minor_threshold() {
    for version in ["18.4", "18.3.1", "18.30", "19.0.0"] {
        assert_eq!(
            publish_codecs(client_configuration(
                &meta("safari", version, "macos", ""),
                false
            )),
            vec!["video/VP9"]
        );
    }
    for version in ["18", "18.3", "18.3.0", "18.3.0-rc.1", "18.3.0+build.01"] {
        assert!(
            publish_codecs(client_configuration(
                &meta("safari", version, "macos", ""),
                false
            ))
            .is_empty()
        );
    }
}
#[test]
fn old_public_static_config_exact_browser_names() {
    for browser in [
        "vendor-safari",
        "safari preview",
        "vendor-firefox",
        "firefoxmobile",
    ] {
        assert!(client_configuration(&meta(browser, "18.4", "linux", ""), false).is_none());
    }
    assert!(client_configuration(&meta("SaFaRi", "18.4", "macos", ""), false).is_some());
}
#[test]
fn old_public_static_config_exact_android_xiaomi_rule() {
    for (browser, os, model) in [
        ("chrome", "linux", "xiaomi 2201117ti"),
        ("chrome", "android", "xiaomi other"),
        ("chrome", "android-x", "xiaomi 2201117ti"),
        ("vendor-firefox", "android", ""),
    ] {
        assert!(client_configuration(&meta(browser, "157", os, model), false).is_none());
    }
    assert_eq!(
        publish_codecs(client_configuration(
            &meta("chrome", "157", "ANDROID", "XIAOMI 2201117TI"),
            false
        )),
        vec!["video/H264"]
    );
    let config =
        client_configuration(&meta("firefox mobile", "156.0", "android", ""), false).unwrap();
    let codecs = config.disabled_codecs.unwrap();
    assert_eq!(codecs.codecs[0].mime, "video/AV1");
    assert_eq!(codecs.publish[0].mime, "video/H264");
}
/// Superseded name: `old_public_static_config_invalid_version_falls_back_to_original_string`.
/// The Firefox inputs are kept, but v1.14.1 removed the browser-version clause from the Firefox AV1
/// rule (`conf.go:58`), so none of these browsers can reach the string-compare fallback any more:
/// every Firefox-family client loses AV1. The fallback is now pinned on the two rules that still
/// compare a version.
#[test]
fn v1_14_1_static_config_invalid_version_falls_back_to_original_string() {
    for version in [
        "157rc",
        "157.0rc",
        "999999999999999999999999999999999999",
        "v157.0",
        "0157",
    ] {
        let config = client_configuration(&meta("firefox", version, "linux", ""), false).unwrap();
        assert_eq!(
            config.disabled_codecs.unwrap().codecs[0].mime,
            "video/AV1",
            "{version}: the version no longer gates the Firefox rule"
        );
    }
    for browser_version in ["157rc", "157.0rc"] {
        assert!(
            publish_codecs(client_configuration(
                &meta("safari", browser_version, "macos", ""),
                false
            ))
            .is_empty(),
            "{browser_version}: string compare keeps Safari below 18.3"
        );
    }
    for sdk_version in ["2.13.1rc", "v2.13.1"] {
        let mut client = meta("safari", "18.4", "macos", "");
        client.version = sdk_version.into();
        assert!(
            publish_codecs(client_configuration(&client, false)).is_empty(),
            "{sdk_version}: string compare reads as a newer SDK"
        );
    }
    let mut huge = meta("safari", "18.4", "macos", "");
    huge.version = "999999999999999999999999999999999999".into();
    assert!(
        publish_codecs(client_configuration(&huge, false)).is_empty(),
        "a valid release is ordered by component length, not by string"
    );
    let mut padded = meta("safari", "18.4", "macos", "");
    padded.version = "02.13.1".into();
    assert_eq!(
        publish_codecs(client_configuration(&padded, false)),
        vec!["video/VP9"],
        "a leading zero is not a valid release, so the original string decides"
    );
}
#[test]
fn old_public_static_config_go_simple_lowercase() {
    assert_eq!(
        publish_codecs(client_configuration(
            &meta("SAFARİ", "18.4", "macos", ""),
            false
        )),
        vec!["video/VP9"]
    );
    assert_eq!(
        publish_codecs(client_configuration(
            &meta("chrome", "157", "ANDROİD", "XİAOMİ 2201117Tİ"),
            false
        )),
        vec!["video/H264"]
    );
}
#[test]
#[ignore = "requires actual original manager/script matrix STATIC_CLIENT_CONFIG_GO_RESULTS"]
fn old_public_static_config_actual_source_matrix() {
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("static_client_configuration_cases.json")).unwrap();
    let rows = std::fs::read_to_string(
        std::env::var_os("STATIC_CLIENT_CONFIG_GO_RESULTS").expect("actual source result required"),
    )
    .unwrap();
    let rows: Vec<serde_json::Value> = rows
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(rows.len(), cases.len());
    let mut seen = std::collections::BTreeSet::new();
    for (case, row) in cases.iter().zip(rows) {
        assert_eq!(
            row.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>(),
            ["id", "input", "config_present", "config_wire_hex"]
                .into_iter()
                .collect()
        );
        assert_eq!(row["id"], case["id"]);
        assert!(seen.insert(row["id"].as_str().unwrap().to_owned()));
        assert_eq!(row["input"], case.clone());
        assert!(row["config_present"].is_boolean());
        assert!(row["config_wire_hex"].is_string());
        let c = client_configuration(
            &meta(
                case["browser"].as_str().unwrap(),
                case["version"].as_str().unwrap(),
                case["os"].as_str().unwrap(),
                case["model"].as_str().unwrap(),
            ),
            false,
        );
        assert_eq!(row["config_present"], c.is_some(), "case {}", case["id"]);
        let hex = c
            .map(|c| {
                c.encode_to_vec()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            })
            .unwrap_or_default();
        assert_eq!(
            row["config_wire_hex"], hex,
            "case {} full protobuf result",
            case["id"]
        );
    }
}

/// v1.14.1 changed two of the four static rules (`conf.go:42`, `:52-58`). The sealed case file above
/// only carries browser/browser_version/os/model, so its 159 rows never set the SDK version that the
/// new Safari clause reads; they stay valid unchanged, and this table owns the new axis.
#[cfg(test)]
mod v1_14_1_codec_rules {
    use super::*;
    fn client(browser: &str, browser_version: &str, sdk_version: &str) -> ClientMeta {
        ClientMeta {
            browser: browser.into(),
            browser_version: browser_version.into(),
            version: sdk_version.into(),
            ..Default::default()
        }
    }
    fn av1_disabled(c: &ClientMeta) -> bool {
        client_configuration(c, false)
            .and_then(|c| c.disabled_codecs)
            .is_some_and(|d| d.codecs.iter().any(|x| x.mime == "video/AV1"))
    }
    #[test]
    fn safari_vp9_publish_is_now_bounded_by_the_sdk_version() {
        // `c.browser == "safari" && c.browser_version > "18.3" && c.version < "2.13.1"`
        for (browser_version, sdk_version, vp9) in [
            ("18.4", "2.13.0", true),
            ("18.4", "2.13.1", false),
            ("18.4", "2.13.2", false),
            ("18.4", "2.14.0", false),
            ("18.4", "2.9.0", true),
            ("18.3", "2.12.0", false),
            ("18.30", "2.1.0", true),
            ("19.0.0", "", true),
            ("18.4", "2.13.1-rc.1", true),
            ("18.4", "2.13.1+build.1", false),
        ] {
            let c = client("safari", browser_version, sdk_version);
            assert_eq!(
                publish_codecs(client_configuration(&c, false)) == vec!["video/VP9"],
                vp9,
                "browser {browser_version} sdk {sdk_version:?}"
            );
            assert!(av1_disabled(&c), "the AV1 rule is not version-bound");
        }
    }
    #[test]
    fn firefox_av1_no_longer_reads_the_browser_version() {
        for browser in ["firefox", "FIREFOX", "firefox mobile", "Firefox Mobile"] {
            for browser_version in ["157", "158.0.1", "156", "", "157rc"] {
                let c = client(browser, browser_version, "2.14.0");
                assert!(
                    av1_disabled(&c),
                    "{browser} {browser_version}: v1.13.10 kept AV1 at or above 157"
                );
            }
        }
        // The script rules compare a lowered name, unlike the ClientInfo EqualFold predicates, so an
        // adjacent-but-different browser label must not pick the rule up.
        for browser in [
            "ſirefox",
            "firefox beta",
            "vendor-firefox",
            "firefoxmobile",
            "chrome",
        ] {
            assert!(
                !av1_disabled(&client(browser, "157", "2.14.0")),
                "{browser}"
            );
        }
    }
}
