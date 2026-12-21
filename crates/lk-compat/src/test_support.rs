//! Test input through the public configuration boundary, without socket probing.

pub(crate) fn config() -> rtc_core::config::ServerConfig {
    struct LoopbackProbe;
    impl lk_config::netdetect::NetProbe for LoopbackProbe {
        fn local_addresses(&self) -> Vec<std::net::IpAddr> {
            vec![std::net::Ipv4Addr::LOCALHOST.into()]
        }
        fn external_ip(&self, _: &[String], _: bool) -> Result<std::net::IpAddr, String> {
            panic!("local test configuration must not request external discovery")
        }
        fn sleep(&self, _: std::time::Duration) {
            panic!("local test configuration must not retry network discovery")
        }
    }
    let info = lk_config::ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: "1.13.10",
    };
    let args = ["livecloud", "--dev", "--node-ip", "127.0.0.1"]
        .into_iter()
        .map(Into::into)
        .collect();
    match lk_config::parse_with_probe(args, &lk_config::Env::default(), &info, &LoopbackProbe)
        .unwrap()
    {
        lk_config::EntryAction::RunServer(loaded) => loaded.server,
        action => panic!("expected normalized server configuration, got {action:?}"),
    }
}

/// Top-level protobuf field numbers as they appear in the bytes, repeats included. A typed
/// projection answers "what does this schema think is in the record?", which is not the durable
/// fact: a value retained from the record's previous bytes still decodes as `Some`, and the
/// cross-engine battery reads the same bytes, so carry assertions are graded here too.
pub(crate) fn wire_field_numbers(bytes: &[u8]) -> Vec<u32> {
    let mut out = Vec::new();
    let mut i = 0usize;
    let varint = |i: &mut usize| -> u64 {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let b = bytes[*i];
            *i += 1;
            value |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return value;
            }
            shift += 7;
        }
    };
    while i < bytes.len() {
        let key = varint(&mut i);
        out.push((key >> 3) as u32);
        match key & 7 {
            0 => {
                varint(&mut i);
            }
            1 => i += 8,
            2 | 7 => i += varint(&mut i) as usize,
            5 => i += 4,
            w => panic!("wire type {w} at offset {i} is not a protobuf encoding this crate writes"),
        }
    }
    out
}

/// Actual no-broker application graph with an owned socket-free media router.
/// The caller must shut down the returned router after its assertions.
pub(crate) async fn state() -> (crate::state::AppState, rtc_runtime::net::NetRouter) {
    state_with_keys(crate::test_support::config().keys.clone()).await
}

/// Same graph with an explicit key table, so oracle rows that carry their own
/// `iss`/secret pair verify through the real auth middleware instead of `--dev`.
pub(crate) async fn state_with_keys(
    keys: Vec<(String, String)>,
) -> (crate::state::AppState, rtc_runtime::net::NetRouter) {
    let mut config = crate::test_support::config();
    config.keys = keys;
    state_with_config(config).await
}

/// Same graph over an explicit configuration, so a route test can pin its own limits or room flags.
pub(crate) async fn state_with_config(
    config: rtc_core::config::ServerConfig,
) -> (crate::state::AppState, rtc_runtime::net::NetRouter) {
    use rtc_core::events::NullSink;
    use rtc_runtime::net::{LocalInterface, NetConfig, NetRouter};
    use std::sync::Arc;
    let local = std::net::Ipv4Addr::LOCALHOST.into();
    let net = NetRouter::start(NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![LocalInterface {
            bind: local,
            advertise: local,
        }],
    })
    .await
    .unwrap();
    let state = crate::state::CompatServices::new(Arc::new(config))
        .assemble(net.clone(), Arc::new(NullSink));
    (state, net)
}
