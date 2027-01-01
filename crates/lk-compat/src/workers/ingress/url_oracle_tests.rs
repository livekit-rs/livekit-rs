//! Test adapter to wire once the concrete GoUrlSupport has been integrated.
//! No self-authored expected strings, no execute/pass claim without real Go file.
pub fn verify_actual_go_url_rows(parser: &dyn super::gateway::GoUrlParser, file: &std::path::Path) {
    let rows: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    let mut count = 0;
    for row in rows.iter().filter(|r| r["kind"] == "url") {
        let actual = parser.parse(row["input"].as_str().unwrap());
        if let Some(expected) = row["error"].as_str() {
            let error = actual
                .err()
                .expect("actual Go rejected URL must not succeed");
            assert_eq!(error.code, "invalid_argument");
            assert_eq!(error.message, expected, "{}", row["name"]);
        } else {
            let actual = actual.expect("actual Go accepted URL must parse");
            assert_eq!(
                actual.scheme,
                row["scheme"].as_str().unwrap(),
                "{}",
                row["name"]
            );
            assert_eq!(
                actual.normalized,
                row["normalized"].as_str().unwrap(),
                "{}",
                row["name"]
            );
        }
        count += 1;
    }
    assert_eq!(count, 70);
}

#[test]
#[ignore = "requires actual Go1.26 net/url output"]
fn fixed_parser_matches_actual_go_rows() {
    let path = std::env::var("INGRESS_URL_GUID_GO_RESULTS").unwrap();
    verify_actual_go_url_rows(&super::go_url::FixedGoUrl, std::path::Path::new(&path));
}
#[test]
fn typed_out_of_date_is_not_reconstructed_from_code_or_text() {
    use crate::workers::error::IoError;
    assert!(IoError::out_of_date().is_ingress_out_of_date());
    assert!(
        !IoError::typed("failed_precondition", IoError::out_of_date().message)
            .is_ingress_out_of_date()
    );
    assert!(!IoError::ordinary(IoError::out_of_date().message).is_ingress_out_of_date());
}
#[test]
#[ignore = "requires GO_BIN, RS_BIN, fresh INGRESS_WIRE_OUTPUT, Python, Redis and lsof"]
fn nil_state_matches_actual_go_http_failure_category() {
    // Go handles a missing Redis state key separately from a disconnected store.
    // Exercise both through real Twirp handlers on the same connection.
    let runner = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/interop/ingress-panic-transport/run-owned.py");
    let output = std::path::PathBuf::from(std::env::var_os("INGRESS_WIRE_OUTPUT").unwrap());
    let status = std::process::Command::new("python3")
        .arg(runner)
        .arg("--go")
        .arg(std::env::var_os("GO_BIN").unwrap())
        .arg("--rust")
        .arg(std::env::var_os("RS_BIN").unwrap())
        .arg("--output")
        .arg(&output)
        .status()
        .unwrap();
    assert!(status.success(), "see {}", output.display());
    let receipt: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output.join("execution.json")).unwrap()).unwrap();
    assert_eq!(receipt["status"], "PASS");
    assert_eq!(receipt["cases"].as_array().unwrap().len(), 4);
}

#[test]
#[ignore = "requires actual fixed Go sentinel identity output"]
fn local_out_of_date_identity_matches_actual_go_switch() {
    use crate::workers::error::IoError;
    let file = std::env::var("INGRESS_BOUNDARY_GO_RESULTS").unwrap();
    let rows: Vec<serde_json::Value> =
        serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    let mut count = 0;
    for row in rows.iter().filter(|r| r["kind"] == "typed_identity") {
        let source = IoError::out_of_date();
        let error = match row["input"].as_str().unwrap() {
            "actual_sentinel" => source,
            "remote_reconstruction" => IoError::typed(source.code, source.message),
            "ordinary_same_text" => IoError::ordinary(source.message),
            _ => panic!("unknown actual oracle input"),
        };
        let tolerated = error.is_ingress_out_of_date();
        assert_eq!(tolerated, row["info_present"].as_bool().unwrap());
        assert_eq!(!tolerated, row["error_present"].as_bool().unwrap());
        if !tolerated {
            assert_eq!(error.message, row["error"].as_str().unwrap());
        }
        count += 1;
    }
    assert_eq!(count, 3);
}
