//! LiveKit v1.14.1 client behavior profile. Kept outside the neutral room
//! engine; browser and OS matching follows the fixed ClientInfo exact EqualFold rules.
use rtc_core::session::{ClientCapabilities, ClientMeta, SdkKind};

// EqualFold against ASCII names uses Unicode simple folding, not lowercase
// expansion and not the static ClientConfiguration strings.ToLower rule.
// Go SimpleFold's only non-ASCII orbits touching ASCII are long-s/S/s and
// Kelvin-sign/K/k. Dotted-I is NOT equivalent to ASCII I/i in EqualFold.
fn equal_fold(value: &str, expected: &str) -> bool {
    debug_assert!(expected.is_ascii());
    value
        .chars()
        .map(|c| match c {
            '\u{017f}' => 's',
            '\u{212a}' => 'k',
            _ => c.to_ascii_lowercase(),
        })
        .eq(expected.chars().map(|c| c.to_ascii_lowercase()))
}
pub fn is_firefox(client: &ClientMeta) -> bool {
    equal_fold(&client.browser, "firefox") || equal_fold(&client.browser, "firefox mobile")
}
pub fn is_safari(client: &ClientMeta) -> bool {
    equal_fold(&client.browser, "safari")
}
/// `clientinfo.go:51-57`. Only these two OS labels make a Firefox build ignore the answer's codec order.
pub fn is_linux(client: &ClientMeta) -> bool {
    equal_fold(&client.os, "linux")
}
pub fn is_android(client: &ClientMeta) -> bool {
    equal_fold(&client.os, "android")
}
/// `clientinfo.go:37-45`. WebKit is an OS-level property for the two SDK labels that run inside a
/// browser: on iOS every one of them is a WebKit build regardless of the reported browser name, and
/// Unity WebGL runs livekit-client in the browser. A native SDK on iOS is not WebKit.
pub fn is_webkit(client: &ClientMeta) -> bool {
    is_safari(client)
        || (matches!(client.sdk, SdkKind::Js | SdkKind::UnityWeb) && equal_fold(&client.os, "ios"))
}

/// Project every capability after request metadata/UA augmentation. A neutral
/// all-false default is not a projection of protocol0/Unknown SDK.
pub fn capabilities(client: &ClientMeta) -> ClientCapabilities {
    let protocol = client.protocol;
    let firefox = is_firefox(client);
    ClientCapabilities {
        one_shot: false,
        ice_tcp: supports_ice_tcp(client),
        video_publication_requires_rtp: client.sdk == SdkKind::Go,
        codec_switch_requires_renegotiation: matches!(client.sdk, SdkKind::Go | SdkKind::Unknown),
        incomplete_rtcp_sender_reports: client.browser.contains("OBS"),
        subscriber_primary: protocol > 2,
        speaker_changed: protocol > 2,
        connection_quality: protocol > 4,
        ice_lite: protocol > 5 && !firefox,
        unpublish: protocol > 6,
        fast_start: protocol > 7,
        disconnected_update: protocol > 8,
        sync_stream_id: protocol > 9 && !firefox,
        disable_playout_delay_for_sync: firefox,
        connection_quality_lost: protocol > 10,
        identity_based_reconnection: protocol > 11,
        regions_in_leave: protocol > 12,
        non_error_signal_response: protocol > 14,
        request_response: client.sdk != SdkKind::Rust || protocol >= 10,
        audio_red: !firefox && !is_webkit(client),
        suppress_reconnect_response: reconnect_response_refused(client),
        ignores_answer_codec_order: !complies_with_codec_order_in_sdp_answer(client),
    }
}

/// `clientinfo.go:110-112`. The predicate itself is byte-identical at v1.13.10 (`:100`) and v1.14.1 and
/// depends on neither the SDK label nor the version; what it decides is whether the publisher answer keeps
/// the whole offered codec list (`participant_sdp.go:245` -> `transport.go:3647`) or is trimmed to the
/// declared codec, its RTX and flexfec-03 (`transport.go:3648-3666`). A client with no reported OS or
/// browser complies.
pub fn complies_with_codec_order_in_sdp_answer(client: &ClientMeta) -> bool {
    (!is_linux(client) && !is_android(client)) || !is_firefox(client)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_protocol_threshold_preserves_before_equal_and_after_behavior() {
        type CapabilitySelector = (i32, fn(ClientCapabilities) -> bool);
        let selectors: [CapabilitySelector; 12] = [
            (2, |c| c.subscriber_primary),
            (2, |c| c.speaker_changed),
            (4, |c| c.connection_quality),
            (5, |c| c.ice_lite),
            (6, |c| c.unpublish),
            (7, |c| c.fast_start),
            (8, |c| c.disconnected_update),
            (9, |c| c.sync_stream_id),
            (10, |c| c.connection_quality_lost),
            (11, |c| c.identity_based_reconnection),
            (12, |c| c.regions_in_leave),
            (14, |c| c.non_error_signal_response),
        ];
        for (threshold, select) in selectors {
            for protocol in [threshold - 1, threshold, threshold + 1] {
                let client = ClientMeta {
                    protocol,
                    ..Default::default()
                };
                assert_eq!(select(capabilities(&client)), protocol > threshold);
            }
        }
    }
    #[test]
    fn unknown_low_protocol_rust_and_exact_browser_exceptions_are_explicit() {
        let unknown = ClientMeta::default();
        let projected = capabilities(&unknown);
        assert!(projected.request_response);
        assert!(projected.audio_red);
        assert_ne!(projected, ClientCapabilities::default());
        for protocol in [0, 9, 10] {
            let rust = ClientMeta {
                sdk: SdkKind::Rust,
                protocol,
                ..Default::default()
            };
            assert_eq!(capabilities(&rust).request_response, protocol >= 10);
        }
        for (browser, firefox, safari) in [
            ("vendor-FIrEFoX-test", false, false),
            ("vendor-SAfARi-test", false, false),
            ("Unknown", false, false),
        ] {
            let client = ClientMeta {
                protocol: 16,
                browser: browser.into(),
                ..Default::default()
            };
            let c = capabilities(&client);
            assert_eq!(c.ice_lite, !firefox);
            assert_eq!(c.sync_stream_id, !firefox);
            assert_eq!(c.audio_red, !firefox && !safari);
        }
    }
}

#[cfg(test)]
mod publication_policy_tests {
    use super::*;
    #[test]
    fn incomplete_sender_reports_require_the_exact_obs_substring() {
        for sdk in [SdkKind::Go, SdkKind::Js, SdkKind::Unknown] {
            for (browser, expected) in [
                ("OBS", true),
                ("xOBSx", true),
                ("obs", false),
                ("Obs", false),
                ("", false),
            ] {
                let client = ClientMeta {
                    sdk: sdk.clone(),
                    browser: browser.into(),
                    ..Default::default()
                };
                assert_eq!(
                    capabilities(&client).incomplete_rtcp_sender_reports,
                    expected,
                    "{sdk:?} {browser:?}"
                );
            }
        }
    }

    #[test]
    fn only_go_sdk_video_uses_first_packet_codec_registration_policy() {
        for sdk in [SdkKind::Go, SdkKind::Js, SdkKind::Rust, SdkKind::Unknown] {
            let expects_rtp = sdk == SdkKind::Go;
            let client = ClientMeta {
                sdk,
                ..Default::default()
            };
            assert_eq!(
                capabilities(&client).video_publication_requires_rtp,
                expects_rtp
            );
        }
    }
}

#[cfg(test)]
#[path = "client_browser_tests.rs"]
mod client_browser_tests;

/// `clientinfo.go:90-104`. The version ladder only applies to Swift; the shared comparison is
/// `compareVersion`, so an out-of-range component behaves as it does there.
fn supports_ice_tcp(client: &ClientMeta) -> bool {
    if client.sdk == SdkKind::Go {
        return false;
    }
    if client.sdk != SdkKind::Swift {
        return true;
    }
    sdk_version(client) >= [1, 0, 5]
}

/// `clientinfo.go:151-173`: the version is three dot-separated `strconv.Atoi` components. Only the first
/// three participate, so a fourth component is invisible in either direction.
fn sdk_version(client: &ClientMeta) -> [i64; 3] {
    let mut parts = client.version.split('.');
    std::array::from_fn::<_, 3, _>(|_| go_atoi(parts.next().unwrap_or("")))
}

/// Go `strconv.Atoi` as `compareVersion` uses it, where the error is discarded but the value is not: a
/// non-numeric component is zero, and an out-of-range one keeps the boundary Go clamps to.
fn go_atoi(value: &str) -> i64 {
    let (negative, digits) = if let Some(value) = value.strip_prefix('-') {
        (true, value)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return 0;
    }
    let limit = if negative {
        i64::MAX as u64 + 1
    } else {
        i64::MAX as u64
    };
    let number = digits.bytes().fold(0u64, |n, b| {
        n.saturating_mul(10)
            .saturating_add(u64::from(b - b'0'))
            .min(limit)
    });
    if negative {
        (-(number as i128)) as i64
    } else {
        number as i64
    }
}

/// `clientinfo.go:80-88`. The label test is an exact equality, so a Unity WebGL build on the same engine is
/// served the response, and so is a client whose label never arrived (`UNKNOWN`).
fn reconnect_response_refused(client: &ClientMeta) -> bool {
    client.sdk == SdkKind::Js && sdk_version(client) < [1, 6, 3]
}

#[cfg(test)]
mod ice_tcp_source_tests {
    use super::*;
    #[test]
    fn exact_original_sdk_and_three_atoi_version_boundaries() {
        for (sdk, version, expected) in [
            (SdkKind::Go, "99.99.99", false),
            (SdkKind::Js, "", true),
            (SdkKind::Swift, "1.0.4", false),
            (SdkKind::Swift, "1.0.5", true),
            (SdkKind::Swift, "1.0.5-beta", false),
            (SdkKind::Swift, "1.0.5.0", true),
            (SdkKind::Swift, "1.+0.+5", true),
            (SdkKind::Swift, "1.0.99999999999999999999999999", true),
            (SdkKind::Swift, "1.0.-99999999999999999999999999", false),
            (SdkKind::Swift, "2", true),
        ] {
            let client = ClientMeta {
                sdk: sdk.clone(),
                version: version.into(),
                ..Default::default()
            };
            assert_eq!(capabilities(&client).ice_tcp, expected, "{sdk:?} {version}");
        }
    }
}

#[cfg(test)]
#[test]
fn source_playout_delay_incompatibility_is_firefox_family_only() {
    for (browser, protocol, expected) in [
        ("Firefox", 17, true),
        ("fIrEfOx MoBiLe", 17, true),
        ("Safari", 17, false),
        ("Chrome", 5, false),
        ("Firefox Beta", 17, false),
    ] {
        let profile = capabilities(&ClientMeta {
            browser: browser.into(),
            protocol,
            ..Default::default()
        });
        assert_eq!(
            profile.disable_playout_delay_for_sync, expected,
            "{browser}"
        );
    }
}

/// `ClientInfo.CanHandleReconnectResponse` (`clientinfo.go:80-88`) projected as the refusal. Oracle rows:
/// artifacts batch `s5-u22p-reconnect-response-gate-*/out/v1141_rows.txt` legs A and N -- 480 named-label
/// rows plus 4 out-of-enum ones, with all 16 refusals on the `JS` label, 0 drift against v1.13.10.
#[cfg(test)]
mod reconnect_response_tests {
    use super::*;
    use SdkKind::*;

    fn projected(sdk: SdkKind, version: &str) -> bool {
        capabilities(&ClientMeta {
            sdk,
            version: version.into(),
            protocol: 17,
            ..Default::default()
        })
        .suppress_reconnect_response
    }

    /// The sealed leg-A domain for the one label the predicate names (`clientinfo.go:81`): a refusal is
    /// `compareVersion("1.6.3") < 0`, so a component that `strconv.Atoi` rejects is zero, not a parse
    /// failure, and only the first three components are read.
    #[test]
    fn the_js_ladder_matches_every_sealed_predicate_row() {
        let mut wrong = vec![];
        for (version, served) in [
            ("", false),
            ("0", false),
            ("1", false),
            ("1.5", false),
            ("1.6", false),
            ("1.6.2", false),
            ("1.6.3", true),
            ("1.6.4", true),
            ("1.6.10", true),
            ("1.7.0", true),
            ("2.0.0", true),
            ("1.6.3-beta", false),
            ("1.6.3.5", true),
            ("1.6.2.9", false),
            ("1.6.-1", false),
            ("1.-6.3", false),
            ("+1.6.3", true),
            ("1.+6.3", true),
            ("abc", false),
            ("1.x.3", false),
            ("01.06.03", true),
            (" 1.6.3", false),
            ("1.6.3 ", false),
            ("1.6.3_5", false),
            ("99999999999999999999", true),
            ("-99999999999999999999", false),
            ("9223372036854775807", true),
            ("9223372036854775808", true),
            ("2", true),
            ("10.0.0", true),
        ] {
            if projected(Js, version) != !served {
                wrong.push(format!("A|JS|{version:?} => can={served}"));
            }
        }
        // One report for the whole ladder: a per-row `assert_eq!` aborts at the first mismatch, so two
        // mutants that break different halves of the domain would otherwise print the same red set.
        assert!(
            wrong.is_empty(),
            "sealed leg-A rows disagreed: {}",
            wrong.join(" ")
        );
    }

    /// `N|zero_info => can=true`: an absent label is served the response, and so is a build on the same
    /// engine under another label (`UNITY_WEB`) or an out-of-enum number. A widened equality here would
    /// silently drop the ReconnectResponse for the whole fleet.
    #[test]
    fn no_other_label_refuses_at_the_version_that_refuses_js() {
        let mut wrong = vec![];
        for sdk in [
            Unknown,
            Swift,
            Android,
            Flutter,
            Go,
            Unity,
            ReactNative,
            Rust,
            Python,
            Cpp,
            UnityWeb,
            Node,
            Unreal,
            Esp32,
            DotNet,
            Other(999),
            Other(-1),
        ] {
            for version in ["1.6.2", "", "abc", "0"] {
                if projected(sdk, version) {
                    wrong.push(format!("{sdk:?} {version:?}"));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "labels the predicate never refuses: {}",
            wrong.join(" ")
        );
    }

    /// The field is stored as the refusal so a hand-built capability set keeps the response: the engine
    /// default must never be "suppress", and the gate must not leak into the neighbouring version ladder
    /// that `supports_ice_tcp` reads.
    #[test]
    fn the_inversion_leaves_the_defaults_and_the_swift_ladder_alone() {
        assert!(
            !ClientCapabilities::default().suppress_reconnect_response,
            "an unprojected capability set is served the response"
        );
        assert!(!capabilities(&ClientMeta::default()).suppress_reconnect_response);
        assert!(
            capabilities(&ClientMeta {
                sdk: Swift,
                version: "1.6.2".into(),
                ..Default::default()
            })
            .ice_tcp,
            "1.6.2 is above the Swift ICE/TCP bound, so the two ladders stay independent"
        );
        assert!(
            !capabilities(&ClientMeta {
                sdk: Swift,
                version: "1.0.4".into(),
                ..Default::default()
            })
            .ice_tcp
        );
    }
}

/// v1.14.1 replaced the Safari-only audio-RED exclusion with the WebKit one
/// (`clientinfo.go:64`, was `!c.isFirefox() && !c.isSafari()` at v1.13.10), so an iOS browser that
/// does not name itself Safari lost RED too. Only the two in-browser SDK labels carry the rule.
#[cfg(test)]
mod webkit_scope_tests {
    use super::*;
    use rtc_core::session::SdkKind::{Js, Node, Swift, Unity, UnityWeb, Unknown};
    fn ios_meta(sdk: SdkKind, os: &str, browser: &str) -> ClientMeta {
        ClientMeta {
            sdk,
            os: os.into(),
            browser: browser.into(),
            protocol: 16,
            ..Default::default()
        }
    }
    #[test]
    fn audio_red_follows_the_webkit_rule_not_the_reported_browser() {
        for (sdk, os, browser, webkit) in [
            (Js, "iOS", "Safari", true),
            (Js, "iOS", "Chrome", true),
            (Js, "iOS", "", true),
            (Js, "ios", "Edge", true),
            (Js, "Ios", "Crios", true),
            (UnityWeb, "iOS", "Chrome", true),
            (Js, "iOS ", "Chrome", false),
            (Js, "1os", "Chrome", false),
            (Js, "macOS", "Chrome", false),
            (Js, "Android", "Chrome", false),
            (Js, "", "Chrome", false),
            (Unknown, "iOS", "Chrome", false),
            (Node, "iOS", "Chrome", false),
            (Unity, "iOS", "Chrome", false),
            (Swift, "iOS", "Chrome", false),
        ] {
            let client = ios_meta(sdk, os, browser);
            assert_eq!(is_webkit(&client), webkit, "{sdk:?} {os:?} {browser:?}");
            assert_eq!(
                capabilities(&client).audio_red,
                !is_firefox(&client) && !webkit,
                "{sdk:?} {os:?} {browser:?}"
            );
        }
    }
    #[test]
    fn webkit_scope_does_not_widen_the_firefox_only_predicates() {
        let client = ios_meta(Js, "iOS", "Chrome");
        let profile = capabilities(&client);
        assert!(!profile.audio_red, "the RED sender is not registered");
        assert!(
            profile.ice_lite && profile.sync_stream_id,
            "the OS is not a Firefox substitute for the transport predicates"
        );
        assert!(!profile.disable_playout_delay_for_sync);
        assert!(profile.ice_tcp);
    }
    #[test]
    fn sealed_case_shape_without_an_os_or_sdk_label_is_unchanged() {
        // `client_browser_cases.json` carries only browser and protocol, so every one of its 144
        // rows projects through the default label and the default OS.
        for browser in ["safari", "SAFARI", "chrome", "firefox", "vendor-safari"] {
            let client = ios_meta(Unknown, "", browser);
            assert_eq!(is_webkit(&client), is_safari(&client), "{browser}");
            assert_eq!(
                capabilities(&client).audio_red,
                !is_firefox(&client) && !is_safari(&client),
                "{browser} must keep the v1.13.10 answer on the sealed input shape"
            );
        }
    }
}

/// Oracle rows: batch `s5-u22q-codec-order-answer-*/out/v1141_rows.txt` leg A -- 187 rows, identical at
/// v1.13.10 and v1.14.1, so this predicate is a pin-invariant gate and only its *effect* drifted.
#[cfg(test)]
mod codec_order_tests {
    use super::*;
    use rtc_core::session::SdkKind::{
        Android, Go, Js, Node, Other, Rust, Swift, UnityWeb, Unknown,
    };

    fn ignores(os: &str, browser: &str) -> bool {
        capabilities(&ClientMeta {
            os: os.into(),
            browser: browser.into(),
            protocol: 17,
            ..Default::default()
        })
        .ignores_answer_codec_order
    }

    /// Both halves of the disjunction at once: `(linux | android) & firefox`, where `firefox` is an
    /// `EqualFold` over the two browser labels only, and `EqualFold` neither trims nor tokenizes.
    #[test]
    fn the_os_and_browser_gates_are_exact_fold_equal_matches() {
        let browsers = [
            ("firefox", true),
            ("Firefox", true),
            ("FIREFOX", true),
            ("firefox mobile", true),
            ("fIrEfOx MoBiLe", true),
            ("Firefox Focus", false),
            ("firefox-lite", false),
            ("chrome", false),
            ("chromium", false),
            ("safari", false),
            ("OBS", false),
            ("edge", false),
            ("", false),
        ];
        let mut wrong = vec![];
        for (os, os_counts) in [
            ("linux", true),
            ("Linux", true),
            ("LINUX", true),
            ("android", true),
            ("Android", true),
            ("linux ", false),
            (" android", false),
            ("iOS", false),
            ("windows", false),
            ("mac os", false),
            ("ubuntu", false),
            ("alpine", false),
            ("", false),
        ] {
            for (browser, firefox) in browsers {
                if ignores(os, browser) != (os_counts && firefox) {
                    wrong.push(format!("os={os:?} browser={browser:?}"));
                }
            }
        }
        // One report for the whole grid: a per-row assert aborts at the first mismatch, so a mutant that
        // breaks the OS half and one that breaks the browser half would print the same red set.
        assert!(wrong.is_empty(), "sealed leg-A rows disagreed: {wrong:?}");
    }

    /// `A|sdk=<any>|linux_firefox => comply=false` and `A|version=<any>|linux_firefox => comply=false`:
    /// the predicate reads neither field, so the JS reconnect ladder and the Swift ICE/TCP ladder must not
    /// leak into this one.
    #[test]
    fn neither_the_sdk_label_nor_the_version_narrows_the_predicate() {
        let mut wrong = vec![];
        for sdk in [
            Unknown,
            Js,
            Rust,
            Go,
            Swift,
            Android,
            UnityWeb,
            Node,
            Other(999),
            Other(-1),
        ] {
            for version in ["", "0.0.1", "1.6.2", "1.6.3", "99.99.99"] {
                let client = ClientMeta {
                    sdk,
                    version: version.into(),
                    os: "linux".into(),
                    browser: "firefox".into(),
                    protocol: 17,
                    ..Default::default()
                };
                if !capabilities(&client).ignores_answer_codec_order {
                    wrong.push(format!("{sdk:?} {version:?}"));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "labels or versions that comply on a Linux Firefox: {wrong:?}"
        );
        // `A|zero` and `A|empty_info`: a client that reported nothing complies, so the unprojected default
        // answer keeps the whole offered codec list.
        assert!(!capabilities(&ClientMeta::default()).ignores_answer_codec_order);
        assert!(!ClientCapabilities::default().ignores_answer_codec_order);
        assert!(complies_with_codec_order_in_sdp_answer(
            &ClientMeta::default()
        ));
    }

    /// A refusal of the answer's *order* is not a Firefox substitute for the transport predicates, and a
    /// browser that is not Firefox gains nothing from a Linux/Android OS.
    #[test]
    fn the_new_axis_stays_out_of_the_firefox_and_webkit_predicates() {
        let linux_firefox = ClientMeta {
            os: "linux".into(),
            browser: "Firefox".into(),
            protocol: 17,
            ..Default::default()
        };
        let profile = capabilities(&linux_firefox);
        assert!(profile.ignores_answer_codec_order);
        assert!(!profile.ice_lite && !profile.sync_stream_id && !profile.audio_red);
        assert!(profile.disable_playout_delay_for_sync);
        let linux_chrome = ClientMeta {
            browser: "Chrome".into(),
            ..linux_firefox.clone()
        };
        let profile = capabilities(&linux_chrome);
        assert!(
            !profile.ignores_answer_codec_order,
            "the OS alone never trims the answer"
        );
        assert!(
            profile.ice_lite && profile.sync_stream_id,
            "the browser half holds"
        );
        assert!(!profile.disable_playout_delay_for_sync);
    }
}
