use super::*;

fn inbound(id: &str) -> pb::SipInboundTrunkInfo {
    pb::SipInboundTrunkInfo {
        sip_trunk_id: id.into(),
        numbers: vec!["+123".into()],
        ..Default::default()
    }
}
fn outbound() -> pb::SipOutboundTrunkInfo {
    pb::SipOutboundTrunkInfo {
        sip_trunk_id: "ST_original".into(),
        numbers: vec!["+123".into()],
        address: "example.org".into(),
        ..Default::default()
    }
}
fn direct(id: &str, pin: &str) -> pb::SipDispatchRuleInfo {
    pb::SipDispatchRuleInfo {
        sip_dispatch_rule_id: id.into(),
        rule: Some(pb::SipDispatchRule {
            rule: Some(pb::sip_dispatch_rule::Rule::DispatchRuleDirect(
                pb::SipDispatchRuleDirect {
                    room_name: "room".into(),
                    pin: pin.into(),
                },
            )),
        }),
        ..Default::default()
    }
}

#[test]
fn list_patch_distinguishes_presence_clear_and_first_duplicate_removal() {
    assert_eq!(
        validate_list_update(Some(&pb::ListUpdate::default())).unwrap_err(),
        "unsupported list update operation"
    );
    assert_eq!(
        validate_list_update(Some(&pb::ListUpdate {
            clear: true,
            add: vec!["x".into()],
            ..Default::default()
        }))
        .unwrap_err(),
        "cannot clear and change the list at the same time"
    );
    let mut value = vec!["a".into(), "a".into(), "b".into()];
    apply_list_update(
        &mut value,
        Some(&pb::ListUpdate {
            remove: vec!["a".into()],
            add: vec!["b".into(), "c".into()],
            ..Default::default()
        }),
    )
    .unwrap();
    assert_eq!(value, vec!["a", "b", "c"]);
    apply_list_update(
        &mut value,
        Some(&pb::ListUpdate {
            set: vec!["z".into(), "z".into()],
            ..Default::default()
        }),
    )
    .unwrap();
    assert_eq!(value, vec!["z", "z"]);
    apply_list_update(
        &mut value,
        Some(&pb::ListUpdate {
            clear: true,
            ..Default::default()
        }),
    )
    .unwrap();
    assert!(value.is_empty());
}
#[test]
fn hard_header_errors_and_soft_name_addr_warnings_stay_separate() {
    let mut info = inbound("");
    info.headers.insert("To".into(), "not-a-uri".into());
    let result = validate_inbound(&info);
    assert!(result.ok());
    assert_eq!(result.soft.len(), 2);
    assert!(result.soft[0].contains("to_user_override"));
    assert!(result.soft[1].contains("uri: scheme"));
    info.headers.clear();
    info.headers
        .insert("From".into(), "sip:a@example.org".into());
    assert_eq!(
        validate_inbound(&info).hard.as_deref(),
        Some("invalid header name: header name From not supported")
    );
    assert!(validate_header_value("X-Test", "東京").ok());
    assert!(
        validate_header_value("X-Test", "ok\r\nInjected")
            .hard
            .unwrap()
            .contains("char 13 not allowed")
    );
    assert!(
        validate_header_value("P-Asserted-Identity", r#""Name\x20Here" <sip:a@host>"#)
            .soft
            .is_empty()
    );
    assert_eq!(
        validate_header_value("P-Asserted-Identity", "<sip:a@host><sip:b@host>")
            .soft
            .len(),
        1
    );
}
#[test]
fn security_presence_unknown_status_and_hostname_validation_match_fixed_source() {
    assert!(!validate_inbound(&pb::SipInboundTrunkInfo::default()).ok());
    assert!(
        validate_inbound(&pb::SipInboundTrunkInfo {
            auth_username: "only-one-half".into(),
            ..Default::default()
        })
        .ok()
    );
    // Only the enforcement flag parses a mask: a loaded record keeps an unusable entry soft, and
    // E.164 syntax is a separate axis that no validator here touches.
    let arbitrary = pb::SipInboundTrunkInfo {
        allowed_addresses: vec!["arbitrary-mask".into()],
        ..Default::default()
    };
    let soft = validate_inbound(&arbitrary);
    assert!(soft.ok());
    assert_eq!(soft.soft.len(), 1);
    let mut info = inbound("");
    info.ringing_timeout_status = 399;
    assert_eq!(
        validate_inbound(&info).hard.as_deref(),
        Some("ringing timeout status must be 4xx-6xx, got 399")
    );
    for valid in ["", "HOST:5060", "sIp:host", "host?x"] {
        validate_hostname(valid, "from_host").unwrap();
    }
    assert_eq!(
        validate_hostname("sip:a@host;transport=tcp", "from_host").unwrap_err(),
        "from_host should not contain transport parameter"
    );
    assert_eq!(
        validate_hostname("sip:host", "trunk address").unwrap_err(),
        "trunk address should be a hostname or IP, not SIP URI"
    );
}
#[test]
fn update_is_clone_before_write_and_preserves_optional_empty_values() {
    let original = outbound();
    let invalid = pb::UpdateSipOutboundTrunkRequest {
        sip_trunk_id: "ST_original".into(),
        action: Some(pb::update_sip_outbound_trunk_request::Action::Update(
            pb::SipOutboundTrunkUpdate {
                address: Some(String::new()),
                ..Default::default()
            },
        )),
    };
    assert_eq!(
        apply_outbound_request(&invalid, &original)
            .unwrap_err()
            .message,
        "no outbound address specified"
    );
    assert_eq!(original.address, "example.org");
    let update = pb::UpdateSipOutboundTrunkRequest {
        sip_trunk_id: "ST_original".into(),
        action: Some(pb::update_sip_outbound_trunk_request::Action::Update(
            pb::SipOutboundTrunkUpdate {
                name: Some(String::new()),
                media_encryption: Some(2),
                ..Default::default()
            },
        )),
    };
    let (value, _) = apply_outbound_request(&update, &original).unwrap();
    assert_eq!(value.sip_trunk_id, "ST_original");
    assert_eq!(value.media.as_ref().unwrap().encryption, Some(2));
    assert_eq!(value.media_encryption, 2);
    assert!(original.media.is_none());
    let wrong = pb::UpdateSipOutboundTrunkRequest {
        sip_trunk_id: "different".into(),
        action: Some(pb::update_sip_outbound_trunk_request::Action::Replace(
            original.clone(),
        )),
    };
    assert_eq!(
        validate_update_outbound(&wrong).hard.as_deref(),
        Some("trunk id in the info must be empty or match the id in the update")
    );
}
#[test]
fn media_upgrade_allocates_optional_message_but_zero_legacy_stays_unset() {
    let mut zero = inbound("");
    upgrade_inbound(&mut zero);
    assert!(zero.media.is_some());
    assert_eq!(zero.media.unwrap().encryption, None);
    let mut old = inbound("");
    old.media_encryption = 1;
    upgrade_inbound(&mut old);
    assert_eq!(old.media.unwrap().encryption, Some(1));
    let first = pb::SipMediaConfig {
        encryption: Some(2),
        codecs: vec![pb::SipCodec {
            name: "opus".into(),
            rate: 48000,
        }],
        only_listed_codecs: true,
        ..Default::default()
    };
    let next = pb::SipMediaConfig {
        encryption: Some(0),
        ..Default::default()
    };
    let merged = merge_media(Some(&first), Some(&next)).unwrap();
    assert_eq!(merged.encryption, Some(2));
    assert!(merged.only_listed_codecs);
    assert_eq!(merged.codecs.len(), 1);
    let invalid = pb::SipMediaConfig {
        codecs: vec![pb::SipCodec {
            name: "audio/opus".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        validate_media(Some(&invalid)).unwrap_err(),
        "codec name must not contain '/'"
    );
}
#[test]
fn conflict_buckets_normalize_numbers_without_overrejecting_specific_rules() {
    let mut a = inbound("a");
    let mut b = inbound("b");
    a.numbers = vec!["+1 (23)".into(), "123".into()];
    b.numbers = vec!["123".into()];
    assert!(validate_inbound_conflicts(&[a.clone(), b.clone()]).is_err());
    a.allowed_numbers = vec!["+999".into()];
    validate_inbound_conflicts(&[a.clone(), b.clone()]).unwrap();
    b.allowed_numbers = vec!["999".into()];
    assert!(validate_inbound_conflicts(&[a, b]).is_err());
    let a = direct("first", "");
    let mut b = direct("second", "");
    assert!(validate_dispatch_conflicts(&[a.clone(), b.clone()]).is_err());
    b.trunk_ids = vec!["specific".into()];
    validate_dispatch_conflicts(&[a, b]).unwrap();
    let duplicate = pb::SipDispatchRuleInfo {
        trunk_ids: vec!["same".into(), "same".into()],
        ..direct("duplicate", "")
    };
    assert!(validate_dispatch_conflicts(&[duplicate]).is_err());
}
#[test]
fn dispatch_conflicts_keep_caller_callee_order_and_first_matching_rule() {
    let mut a = direct("first", "42");
    a.trunk_ids = vec!["east".into(), "west".into()];
    a.inbound_numbers = vec!["123".into(), "456".into()];
    a.numbers = vec!["+7 (89)".into(), "987".into()];
    let mut b = direct("second", "42");
    b.trunk_ids = vec!["west".into()];
    b.inbound_numbers = vec!["789".into()];
    b.numbers = vec!["456".into()];
    validate_dispatch_refs([&a, &b]).unwrap();
    std::mem::swap(&mut b.inbound_numbers, &mut b.numbers);
    assert!(
        validate_dispatch_refs([&a, &b])
            .unwrap_err()
            .contains("first")
    );
    b.numbers.clear();
    validate_dispatch_refs([&a, &b]).unwrap();
}

#[test]
fn number_and_address_matching_preserve_permissive_source_edges() {
    for (input, out) in [
        ("", ""),
        ("+", "+"),
        ("( )", "+"),
        ("1 (23)-4", "+1234"),
        ("١٢٣", "١٢٣"),
        ("+123x", "+123x"),
    ] {
        assert_eq!(normalize_number(input), out);
    }
    assert!(match_address_masks(
        "invalid-peer",
        "host",
        &["192.0.2.0/24".into()]
    ));
    assert!(match_address_masks(
        "192.0.2.1",
        "host",
        &["bad mask".into()]
    ));
    assert!(!match_address_masks("192.0.2.1", "host", &[String::new()]));
    assert!(match_address_masks(
        "192.0.2.1",
        "same-host",
        &["same-host".into()]
    ));
    assert!(!match_address_masks(
        "2001:db8::1",
        "host",
        &["192.0.2.0/24".into()]
    ));
    assert!(!match_address_masks(
        "2001:db8::1%eth0",
        "host",
        &["2001:db8::1%eth0".into()]
    ));
    assert!(!match_address_masks(
        "2001:db8::1%eth0",
        "host",
        &["2001:db8::/32".into()]
    ));
}

#[test]
fn post_load_apply_preserves_typed_psrpc_error_origin_and_does_not_mutate_store_value() {
    let original = inbound("ST_original");
    let request = pb::UpdateSipInboundTrunkRequest {
        sip_trunk_id: original.sip_trunk_id.clone(),
        action: Some(pb::update_sip_inbound_trunk_request::Action::Update(
            pb::SipInboundTrunkUpdate {
                numbers: Some(pb::ListUpdate {
                    clear: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    };
    let failure = apply_inbound_request(&request, &original).unwrap_err();
    assert!(failure.invalid_argument);
    assert_eq!(
        failure.message,
        "for security, one of the fields must be set: AuthUsername+AuthPassword, AllowedAddresses or Numbers"
    );
    assert_eq!(original.numbers, vec!["+123"]);
    let original = outbound();
    let request = pb::UpdateSipOutboundTrunkRequest {
        sip_trunk_id: original.sip_trunk_id.clone(),
        action: Some(pb::update_sip_outbound_trunk_request::Action::Update(
            pb::SipOutboundTrunkUpdate {
                numbers: Some(pb::ListUpdate {
                    clear: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    };
    let failure = apply_outbound_request(&request, &original).unwrap_err();
    assert!(!failure.invalid_argument);
    assert_eq!(failure.message, "no trunk numbers specified");
    assert_eq!(original.numbers, vec!["+123"]);
}
#[test]
fn allowed_addresses_reject_the_shapes_the_oracle_refuses() {
    // Every row is the §S4 clause measured against the pinned v1.14.1 oracle, which refused 10 of
    // the 16 entries and kept 6. The message is the whole observation: a wrong reason is a wrong
    // answer even when the status agrees.
    for (value, want) in [
        ("192.0.2.1", None),
        ("192.0.2.0/28", None),
        ("2001:db8::/32", None),
        ("0.0.0.0/0", None),
        ("::/0", None),
        ("192.0.2.1/32", None),
        (
            "sip.twilio.com",
            Some("must be an IP address or CIDR block"),
        ),
        ("192.0.2.0/33", Some("must be an IP address or CIDR block")),
        (
            "192.0.2.1:5060",
            Some("must be an IP address or CIDR block"),
        ),
        ("", Some("must be an IP address or CIDR block")),
        ("192.0.2", Some("must be an IP address or CIDR block")),
        ("sip:192.0.2.1", Some("must be an IP address or CIDR block")),
        (
            "::ffff:192.0.2.1",
            Some("use the IPv4 form instead of an IPv4-mapped IPv6 address"),
        ),
        ("fe80::1%lo0", Some("IPv6 zones are not allowed")),
        ("192.0.2.01", Some("must be an IP address or CIDR block")),
        (" 192.0.2.1", Some("must be an IP address or CIDR block")),
    ] {
        let result = parse_allowed_address(value);
        match want {
            None => assert_eq!(result, Ok(()), "{value:?}"),
            Some(tail) => assert_eq!(
                result.map_err(|r| r.text(value)).unwrap_err(),
                format!("invalid allowed address \"{value}\": {tail}"),
                "{value:?}"
            ),
        }
    }
}
#[test]
fn address_parsing_keeps_the_edges_the_battery_could_not_measure() {
    // Source-derived edges, not §S4 rows: `netip.ParsePrefix` rejects a zone inside a prefix, a
    // bits field with a leading zero, and a width past the family, all folded into the generic
    // refusal. Go's `Is4In6` is `addr.hi == 0 && addr.lo>>32 == 0xffff`, which looks only at the
    // mapped prefix, so a zero embedded address is still refused.
    for (value, want) in [
        ("fe80::1%lo0/64", "must be an IP address or CIDR block"),
        ("192.0.2.0/028", "must be an IP address or CIDR block"),
        ("192.0.2.0/255", "must be an IP address or CIDR block"),
        ("2001:db8::/129", "must be an IP address or CIDR block"),
        ("1.2.3.4%eth0", "must be an IP address or CIDR block"),
        ("fe80::1%", "must be an IP address or CIDR block"),
        ("%lo0", "must be an IP address or CIDR block"),
        ("::ffff:192.0.2.1/128", "use the IPv4 form instead"),
    ] {
        let error = parse_allowed_address(value)
            .map_err(|r| r.text(value))
            .unwrap_err();
        assert!(error.contains(want), "{value:?}: {error}");
    }
    assert_eq!(
        parse_allowed_address("::ffff:0:0"),
        Err(AddressRejection::V4In6)
    );
    assert_eq!(parse_allowed_address("::1.2.3.4"), Ok(()));
    assert_eq!(parse_allowed_address("64:ff9b::192.0.2.1"), Ok(()));
    assert_eq!(
        parse_allowed_address("192.0.2.0/24/24").unwrap_err(),
        AddressRejection::NotAnAddress
    );
    // Go joins one error per entry, so a list with two bad entries carries both lines. §S4 sent
    // one entry per clause, which is why the join shape is asserted here rather than measured.
    let joined = validate_allowed_addresses(&[
        "sip.twilio.com".into(),
        "192.0.2.1".into(),
        "fe80::1%lo0".into(),
    ])
    .unwrap_err();
    let lines: Vec<_> = joined.lines().collect();
    assert_eq!(lines.len(), 2, "{joined}");
    assert!(lines[0].contains("sip.twilio.com"));
    assert!(lines[1].contains("fe80::1%lo0"));
    assert_eq!(
        validate_allowed_addresses(&["192.0.2.0/28".into(), "::/0".into()]),
        Ok(())
    );
}
#[test]
fn only_a_written_address_list_is_enforced() {
    // The flag decides Go's layer: the create request and a whole-record Replace refuse, a record
    // loaded from storage keeps the entry as a soft error, and a patch refuses `set` and `add`
    // while `remove` and `clear` stay available so an old trunk can be cleaned up.
    let bad = pb::SipInboundTrunkInfo {
        numbers: vec!["+15550005200".into()],
        allowed_addresses: vec!["sip.twilio.com".into()],
        ..Default::default()
    };
    let soft = validate_inbound(&bad);
    assert!(soft.ok());
    assert_eq!(
        soft.soft,
        ["invalid allowed address \"sip.twilio.com\": must be an IP address or CIDR block"]
    );
    let hard = validate_create_inbound(&pb::CreateSipInboundTrunkRequest {
        trunk: Some(bad.clone()),
    });
    assert_eq!(hard.hard, Some(soft.soft[0].clone()));
    let mut header = bad.clone();
    header.headers.insert("To".into(), "not-a-uri".into());
    let combined = validate_inbound(&header);
    assert!(combined.ok());
    assert!(
        combined.soft[0].contains("allowed address"),
        "the address soft comes first: {:?}",
        combined.soft
    );
    let patch = |update: pb::ListUpdate| {
        validate_update_inbound(&pb::UpdateSipInboundTrunkRequest {
            sip_trunk_id: "ST_fixture".into(),
            action: Some(pb::update_sip_inbound_trunk_request::Action::Update(
                pb::SipInboundTrunkUpdate {
                    allowed_addresses: Some(update),
                    ..Default::default()
                },
            )),
        })
    };
    assert_eq!(
        patch(pb::ListUpdate {
            set: vec!["sip.twilio.com".into()],
            ..Default::default()
        })
        .hard
        .as_deref(),
        Some("invalid allowed address \"sip.twilio.com\": must be an IP address or CIDR block")
    );
    assert_eq!(
        patch(pb::ListUpdate {
            add: vec!["fe80::1%lo0".into()],
            ..Default::default()
        })
        .hard
        .as_deref(),
        Some("invalid allowed address \"fe80::1%lo0\": IPv6 zones are not allowed")
    );
    for action in [
        pb::ListUpdate {
            remove: vec!["sip.twilio.com".into()],
            ..Default::default()
        },
        pb::ListUpdate {
            clear: true,
            ..Default::default()
        },
        pb::ListUpdate {
            add: vec!["192.0.2.0/28".into()],
            ..Default::default()
        },
    ] {
        assert!(patch(action.clone()).ok(), "{action:?}");
    }
    assert_eq!(
        validate_update_inbound(&pb::UpdateSipInboundTrunkRequest {
            sip_trunk_id: "ST_fixture".into(),
            action: Some(pb::update_sip_inbound_trunk_request::Action::Replace(bad)),
        })
        .hard
        .as_deref(),
        Some("invalid allowed address \"sip.twilio.com\": must be an IP address or CIDR block")
    );
}

#[test]
fn write_paths_store_gos_normalized_numbers() {
    // The six §S2 clauses the oracle rewrote, plus dedupe and order: normalization is a write
    // rule, so the stored list is the normalized one.
    let cases: &[(&[&str], &[&str])] = &[
        (&["5551234567"], &["+5551234567"]),
        (&["+1 (555) 123-4567"], &["+15551234567"]),
        (&["  1 555 123 4568  "], &["+15551234568"]),
        (&["1"], &["+1"]),
        (
            &[
                "5551234570",
                "+15551234570",
                "1 (555) 123-4570",
                "+15551234570",
            ],
            &["+5551234570", "+15551234570"],
        ),
        (
            &["+15550009994", "(555) 000-9994", "+15550009995"],
            &["+15550009994", "+5550009994", "+15550009995"],
        ),
        // §S2 clauses where the rule is a no-op, kept here so the gate cannot widen.
        (&["+15551234567"], &["+15551234567"]),
        (
            &["+15550000002", "+15550000001"],
            &["+15550000002", "+15550000001"],
        ),
        (&["1.555.123.4569"], &["1.555.123.4569"]),
        (&["+abc"], &["+abc"]),
        (&["＋１５５５"], &["＋１５５５"]),
        (&["\t+15550009992"], &["\t+15550009992"]),
        (&["+1\u{a0}5550009993"], &["+1\u{a0}5550009993"]),
        (&["++15550009991"], &["++15550009991"]),
        (&["+"], &["+"]),
        (&["*"], &["*"]),
        (&[""], &[""]),
        (&[], &[]),
    ];
    for &(input, want) in cases {
        let input: Vec<String> = input.iter().map(|v| (*v).to_string()).collect();
        let want: Vec<String> = want.iter().map(|v| (*v).to_string()).collect();
        assert_eq!(normalize_numbers(&input), want, "{input:?}");
    }
}
#[test]
fn only_the_inbound_numbers_list_is_normalized() {
    // §S5: outbound numbers, trunk allowed_numbers and dispatch inbound_numbers stay verbatim, so
    // the write rule must not reach past the one field Go normalizes.
    let mut request = pb::UpdateSipInboundTrunkRequest {
        sip_trunk_id: "ST_fixture".into(),
        action: Some(pb::update_sip_inbound_trunk_request::Action::Update(
            pb::SipInboundTrunkUpdate {
                numbers: Some(pb::ListUpdate {
                    set: vec!["1 (555) 011 006".into(), "+15550011006".into()],
                    add: vec!["1(555)011-002".into()],
                    remove: vec!["1 (555) 011 003".into()],
                    ..Default::default()
                }),
                allowed_numbers: Some(pb::ListUpdate {
                    add: vec!["1 (555) 222-3333".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    };
    normalize_inbound_update(&mut request);
    let pb::update_sip_inbound_trunk_request::Action::Update(diff) =
        request.action.as_ref().unwrap()
    else {
        unreachable!()
    };
    let numbers = diff.numbers.as_ref().unwrap();
    assert_eq!(numbers.set, vec!["+1555011006", "+15550011006"]);
    assert_eq!(numbers.add, vec!["+1555011002"]);
    assert_eq!(numbers.remove, vec!["+1555011003"]);
    assert_eq!(
        diff.allowed_numbers.as_ref().unwrap().add,
        ["1 (555) 222-3333"]
    );
    let mut replace = pb::UpdateSipInboundTrunkRequest {
        sip_trunk_id: "ST_fixture".into(),
        action: Some(pb::update_sip_inbound_trunk_request::Action::Replace(
            pb::SipInboundTrunkInfo {
                sip_trunk_id: "ST_fixture".into(),
                numbers: vec!["1 (555) 011 007".into(), "1(555)011-007".into()],
                allowed_numbers: vec!["1 (555) 222-3333".into()],
                ..Default::default()
            },
        )),
    };
    normalize_inbound_update(&mut replace);
    let pb::update_sip_inbound_trunk_request::Action::Replace(info) =
        replace.action.as_ref().unwrap()
    else {
        unreachable!()
    };
    assert_eq!(info.numbers, ["+1555011007"]);
    assert_eq!(info.allowed_numbers, ["1 (555) 222-3333"]);
}
#[test]
fn a_remove_finds_an_entry_stored_raw_by_an_older_engine() {
    // Go :217-219 normalizes the loaded record and the request, which is what lets a patch drop a
    // number an earlier engine stored unnormalized.
    let stored = pb::SipInboundTrunkInfo {
        sip_trunk_id: "ST_fixture".into(),
        numbers: vec!["1 (555) 011 002".into(), "+15550011009".into()],
        allowed_addresses: vec!["192.0.2.0/24".into()],
        ..Default::default()
    };
    let mut previous = stored.clone();
    previous.numbers = normalize_numbers(&previous.numbers);
    assert_eq!(previous.numbers, vec!["+1555011002", "+15550011009"]);
    let mut request = pb::UpdateSipInboundTrunkRequest {
        sip_trunk_id: "ST_fixture".into(),
        action: Some(pb::update_sip_inbound_trunk_request::Action::Update(
            pb::SipInboundTrunkUpdate {
                numbers: Some(pb::ListUpdate {
                    remove: vec!["1(555)011-002".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    };
    normalize_inbound_update(&mut request);
    let (value, result) = apply_inbound_request(&request, &previous).unwrap();
    assert!(result.ok());
    assert_eq!(value.numbers, ["+15550011009"]);
    // Normalization can never create or destroy a URI shape, so the §F1 exemption keeps working for
    // a record that predates the rule.
    let stored = "alice6r@example.com".to_string();
    assert_eq!(
        normalize_numbers(std::slice::from_ref(&stored)),
        std::slice::from_ref(&stored)
    );
}

#[test]
fn inbound_uri_numbers_are_refused_with_gos_text() {
    // Every clause is the shape §S2 measured against the pinned v1.14.1 oracle.
    for (number, want) in [
        (
            "alice6r@example.com",
            "inbound trunk number \"alice6r@example.com\" is a URI: only numbers or SIP usernames are accepted",
        ),
        (
            "12345!@#",
            "inbound trunk number \"12345!@#\" is a URI: only numbers or SIP usernames are accepted",
        ),
        (
            "sip:alice6r@example.com",
            "inbound trunk number \"sip:alice6r@example.com\" is a URI: only numbers or SIP usernames are accepted",
        ),
        (
            "SIPS:Bob6R@Example.COM",
            "inbound trunk number \"SIPS:Bob6R@Example.COM\" is a URI: only numbers or SIP usernames are accepted",
        ),
        (
            "tel:+15551234",
            "inbound trunk number \"tel:+15551234\" is a URI: only numbers or SIP usernames are accepted",
        ),
    ] {
        assert_eq!(
            validate_inbound_numbers_no_uri(&[number.into()], &[]),
            Err(want.into())
        );
        assert_eq!(
            validate_inbound_numbers_no_uri(&["+15551234567".into(), number.into()], &[]),
            Err(want.into()),
            "the refusal names the offending entry, not the first one"
        );
    }
    // Case-insensitive prefixes only: an uppercase scheme without an @ is still a URI.
    assert!(validate_inbound_numbers_no_uri(&["SIP:192.0.2.1".into()], &[]).is_err());
}
#[test]
fn inbound_errors_escape_invisible_characters_like_go() {
    let address = "bad\u{a0}ip";
    assert_eq!(
        parse_allowed_address(address).unwrap_err().text(address),
        r#"invalid allowed address "bad\u00a0ip": must be an IP address or CIDR block"#
    );
    assert_eq!(
        validate_inbound_numbers_no_uri(&["sip:a\u{200b}b".into()], &[]).unwrap_err(),
        r#"inbound trunk number "sip:a\u200bb" is a URI: only numbers or SIP usernames are accepted"#
    );
}
#[test]
fn inbound_uri_numbers_use_go_simple_lowercase() {
    for number in ["SİP:alice", "SİPS:bob"] {
        let numbers = [number.to_owned()];
        assert!(validate_inbound_numbers_no_uri(&numbers, &[]).is_err());
        assert!(validate_inbound_numbers_no_uri(&numbers, &numbers).is_ok());
    }
    assert!(validate_inbound_numbers_no_uri(&["Si\u{307}p:alice".into()], &[]).is_ok());
}
#[test]
fn inbound_number_shapes_that_are_not_uris_stay_accepted() {
    // The accepted half of the §S2 table: the gate must not widen into the number-syntax axis,
    // which normalization (a separate rule) leaves alone as well.
    for number in [
        "",
        "+",
        "++15550009991",
        "*",
        "+abc",
        "1.555.123.4569",
        "＋１５５５",
        "+1 5550009993",
        "\t+15550009992",
        "5551234567",
        "+15551234567",
        "+1 (555) 123-4567",
        "192.0.2.1",
        "1 (555) 011 002",
    ] {
        assert_eq!(
            validate_inbound_numbers_no_uri(&[number.into()], &[]),
            Ok(()),
            "{number:?}"
        );
    }
}
#[test]
fn a_uri_the_trunk_already_stores_stays_editable() {
    // Source exempts the numbers already on the record (sip.go:299-306) so an old trunk can be
    // renamed; the exemption is a literal match, not a normalized one.
    let stored = "alice6r@example.com".to_string();
    let plain = "＋１５５５".to_string();
    assert_eq!(
        validate_inbound_numbers_no_uri(
            std::slice::from_ref(&stored),
            std::slice::from_ref(&stored)
        ),
        Ok(())
    );
    assert_eq!(
        validate_inbound_numbers_no_uri(&[stored.clone(), plain], std::slice::from_ref(&stored)),
        Ok(())
    );
    assert!(validate_inbound_numbers_no_uri(&["Alice6r@example.com".into()], &[stored]).is_err());
}

#[test]
fn address_masks_match_ip_rules_only_against_the_source() {
    for mask in [
        "192.0.2.1",
        "192.0.2.0/24",
        "[2001:db8::1]",
        "[2001:db8::]/64",
    ] {
        assert!(!match_address_masks("198.51.100.1", mask, &[mask.into()]));
    }
    assert!(match_address_masks(
        "2001:db8::a",
        "",
        &["[2001:db8::]/64".into()]
    ));
    assert!(!match_address_masks(
        "2001:db9::a",
        "",
        &["[2001:db8::]/64".into()]
    ));
    assert!(match_address_masks(
        "192.0.2.1",
        "carrier.example",
        &["198.51.100.2".into(), "carrier.example".into()]
    ));
}

#[test]
fn large_dispatch_rules_preserve_first_conflict_without_expanding_combinations() {
    let mut all = direct("all", "42");
    all.trunk_ids = (0..1000).map(|i| format!("ST_{i}")).collect();
    all.inbound_numbers = (0..1000).map(|i| i.to_string()).collect();
    all.numbers = all.inbound_numbers.clone();
    let mut later = direct("later", "42");
    later.trunk_ids = vec!["ST_999".into()];
    later.inbound_numbers = vec!["+999".into()];
    later.numbers = vec!["999".into()];
    let mut earlier = later.clone();
    earlier.sip_dispatch_rule_id = "earlier".into();
    earlier.trunk_ids = vec!["ST_1".into()];
    validate_dispatch_refs([&all]).unwrap();
    let conflict = validate_dispatch_refs([&later, &earlier, &all]).unwrap_err();
    assert!(conflict.contains("earlier"));
    all.numbers.push("+9-99".into());
    assert!(
        validate_dispatch_refs([&later, &all])
            .unwrap_err()
            .contains("\"all\"")
    );
}

#[test]
fn inbound_conflicts_follow_called_then_caller_order_without_expanding_all_pairs() {
    let mut bulk = inbound("bulk");
    bulk.numbers = (0..10000).map(|i| i.to_string()).collect();
    bulk.allowed_numbers = bulk.numbers.clone();
    bulk.allowed_numbers.push("+9-99".into());
    validate_inbound_conflicts(&[bulk.clone(), bulk]).unwrap();

    let mut a = inbound("first");
    a.allowed_numbers = vec!["1".into()];
    let mut b = inbound("second");
    b.numbers = vec!["456".into()];
    b.allowed_numbers = vec!["2".into()];
    let mut c = inbound("new");
    c.numbers = vec!["4-56".into(), "123".into()];
    c.allowed_numbers = vec!["1".into(), "(2)".into(), "+2".into()];
    let error = validate_inbound_conflicts(&[a, b, c]).unwrap_err();
    assert_eq!(
        error,
        r#"Conflicting inbound SIP Trunks: "new" and "second", using the same number(s) ["4-56" "123"] and AllowedNumber "(2)""#
    );
}
