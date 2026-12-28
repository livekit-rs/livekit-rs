//! u22o: the User-Agent → `ClientInfo` fallback, graded against sealed v1.14.1 rows.
//!
//! Every case is one `service.AugmentClientInfo` call recorded by the Go probe (a `-overlay` run on the
//! pinned checkout, so nothing was written into it) together with the static-configuration projection Go
//! computed from the *same* `ClientInfo`. Keeping both in one row is what makes the labels gradeable: a
//! label that reaches `conf.go` is judged by the codec outcome it produces, not by the name it spells.

use axum::http::HeaderMap;
use lk_protocol::livekit as pb;
use rtc_core::session::{ClientMeta, SdkKind};

use crate::signal::ice::client_configuration;
use crate::signal::params::augment_client_info;

/// The fixture is a projection of `v1141_rows.txt`; the count is the sealed denominator, so a generator
/// that silently drops a leg fails here instead of shrinking the claim.
const CASES: usize = 298;

fn sdk(name: &str) -> SdkKind {
    match name {
        "Unknown" => SdkKind::Unknown,
        "Js" => SdkKind::Js,
        "UnityWeb" => SdkKind::UnityWeb,
        "ReactNative" => SdkKind::ReactNative,
        "Flutter" => SdkKind::Flutter,
        "Unity" => SdkKind::Unity,
        "Node" => SdkKind::Node,
        "Go" => SdkKind::Go,
        "Rust" => SdkKind::Rust,
        "Python" => SdkKind::Python,
        "Swift" => SdkKind::Swift,
        other => panic!("fixture carries an unmapped sdk {other:?}"),
    }
}

/// The probe's `probeConf`: `-` for a nil configuration, else the two mime lists joined by `+` and
/// separated by `/` — the separator survives an empty list, so `video/AV1/` and `video/AV1/video/VP9`
/// are different rows.
fn conf(client: &ClientMeta) -> String {
    let Some(config) = client_configuration(client, false) else {
        return "-".to_string();
    };
    let list = |codecs: Vec<pb::Codec>| {
        codecs
            .iter()
            .map(|c| c.mime.as_str())
            .collect::<Vec<_>>()
            .join("+")
    };
    let disabled = config.disabled_codecs.unwrap_or_default();
    format!("{}/{}", list(disabled.codecs), list(disabled.publish))
}

fn project(case: &serde_json::Value) -> ClientMeta {
    let mut client = ClientMeta {
        sdk: sdk(case["sdk"].as_str().unwrap()),
        ..Default::default()
    };
    if let Some(version) = case.get("version") {
        client.version = version.as_str().unwrap().to_string();
    }
    pre(&mut client, case);
    client
}

/// The `pre` map is what the probe put into `ClientInfo` before calling `AugmentClientInfo`, i.e. the
/// per-field emptiness gates (`utils.go:332-347`).
fn pre(client: &mut ClientMeta, case: &serde_json::Value) {
    let Some(map) = case.get("pre") else { return };
    for (key, value) in map.as_object().unwrap() {
        let value = value.as_str().unwrap().to_string();
        match key.as_str() {
            "browser" => client.browser = value,
            "browser_version" => client.browser_version = value,
            "os" => client.os = value,
            "device_model" => client.device_model = value,
            other => panic!("fixture pre-fills an unknown field {other:?}"),
        }
    }
}

fn headers(case: &serde_json::Value) -> HeaderMap {
    let mut out = HeaderMap::new();
    // `probeAugment` calls `Header.Set` only for a non-empty value, so `no_ua` is the absent-header
    // shape Go reaches through `Header.Get` returning "".
    if let Some(ua) = case.get("ua") {
        out.insert("User-Agent", ua.as_str().unwrap().parse().unwrap());
    }
    out
}

#[test]
fn oracle_rows_agree_on_every_label_and_the_codec_outcome() {
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("ua_clientinfo_cases.json")).unwrap();
    assert_eq!(cases.len(), CASES, "sealed v1.14.1 rows");
    assert!(
        cases.iter().all(|c| c["id"].as_str().is_some()),
        "every case names its oracle row"
    );
    let mut ids = std::collections::BTreeSet::new();
    let graded = cases
        .iter()
        .filter(|c| c["labels"].as_bool() == Some(true))
        .count();
    assert_eq!(
        graded,
        cases.len(),
        "the fixture may no longer be fully carried-rule graded"
    );

    for case in &cases {
        let id = case["id"].as_str().unwrap();
        assert!(ids.insert(id), "duplicate case id {id}");
        let mut client = project(case);
        let want = &case["expect"];
        augment_client_info(&mut client, &headers(case), None);
        assert_eq!(
            client.browser,
            want["browser"].as_str().unwrap(),
            "{id}: browser"
        );
        assert_eq!(
            client.browser_version,
            want["browser_version"].as_str().unwrap(),
            "{id}: browser_version"
        );
        assert_eq!(client.os, want["os"].as_str().unwrap(), "{id}: os");
        assert_eq!(
            client.os_version,
            want["os_version"].as_str().unwrap(),
            "{id}: os_version"
        );
        assert_eq!(
            client.device_model,
            want["device_model"].as_str().unwrap(),
            "{id}: device"
        );
        assert_eq!(conf(&client), want["conf"].as_str().unwrap(), "{id}: conf");
    }
}

/// Two claims the generated table cannot express on its own, both read straight off sealed rows:
/// `B|empty|UNKNOWN => b=Other|os=Other` (the parser runs on an absent header too) and
/// `B|chrome_win|NODE => b=||os=` (the SDK gate is what keeps a server SDK label-free).
#[test]
fn the_fallback_runs_for_web_sdks_only_and_on_an_absent_header() {
    let absent = HeaderMap::new();
    for (sdk_name, filled) in [
        ("Unknown", true),
        ("Js", true),
        ("Node", false),
        ("Go", false),
    ] {
        let mut client = ClientMeta {
            sdk: sdk(sdk_name),
            ..Default::default()
        };
        augment_client_info(&mut client, &absent, None);
        assert_eq!(
            (
                client.browser.as_str(),
                client.browser_version.as_str(),
                client.os.as_str(),
                client.os_version.as_str()
            ),
            if filled {
                ("Other", "", "Other", "")
            } else {
                ("", "", "", "")
            },
            "{sdk_name}: an absent header is still parsed"
        );
    }

    // A header set to "" reaches the same `Header.Get` result as no header at all, so the two shapes
    // agree; the query route can produce neither (see `the_query_route_cannot_produce_a_carrier_value`).
    let mut empty = HeaderMap::new();
    empty.insert("User-Agent", "".parse().unwrap());
    let mut client = ClientMeta {
        sdk: SdkKind::Js,
        ..Default::default()
    };
    augment_client_info(&mut client, &empty, None);
    assert_eq!(
        (client.browser.as_str(), client.os.as_str()),
        ("Other", "Other")
    );

    // The reported-field gates are per field: a client that reports a browser but no version gets no
    // version back, and its OS is still learned (`C|safari_mac|JS:browser_only`).
    let mut chrome = HeaderMap::new();
    chrome.insert(
        "User-Agent",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) \
         Version/17.4 Safari/605.1.15"
            .parse()
            .unwrap(),
    );
    let mut client = ClientMeta {
        sdk: SdkKind::Js,
        browser: "report-me".into(),
        ..Default::default()
    };
    augment_client_info(&mut client, &chrome, None);
    assert_eq!(client.browser, "report-me");
    assert_eq!(
        client.browser_version, "",
        "the version rides the browser gate"
    );
    assert_eq!(client.os, "Mac OS X");
    assert_eq!(client.os_version, "10.15.7");
}

/// The whitespace axis, split out of the fixture loop so it remains a claim of its own. The loop reaches
/// its `J-*` cases only after `I|ua171`, and a build that trims the header breaks *that* row first, so the
/// padding claim and the mobile-Chrome rule would otherwise be graded by one indistinguishable assertion.
#[test]
fn padding_around_the_header_reaches_the_parser_untrimmed() {
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("ua_clientinfo_cases.json")).unwrap();
    let mut seen = 0;
    for case in &cases {
        let id = case["id"].as_str().unwrap();
        if !id.starts_with("J-") {
            continue;
        }
        seen += 1;
        let mut client = project(case);
        augment_client_info(&mut client, &headers(case), None);
        assert_eq!(
            client.browser,
            case["expect"]["browser"].as_str().unwrap(),
            "{id}: the value must reach the parser exactly as `Header.Get` returns it"
        );
    }
    assert_eq!(seen, 5, "leg J is the anchored-rule witness");
}

#[test]
fn empty_proxy_hops_do_not_hide_the_client_address() {
    let mut headers = HeaderMap::new();
    headers.insert("CF-Connecting-IP", "".parse().unwrap());
    headers.insert("X-Forwarded-For", " , 192.0.2.1".parse().unwrap());
    headers.insert("X-Real-IP", "192.0.2.2".parse().unwrap());
    let mut client = ClientMeta::default();
    augment_client_info(&mut client, &headers, None);
    assert_eq!(client.address, "192.0.2.2");
    headers.insert("X-Forwarded-For", " 192.0.2.3 , 192.0.2.1".parse().unwrap());
    augment_client_info(&mut client, &headers, None);
    assert_eq!(client.address, "192.0.2.3");
}
