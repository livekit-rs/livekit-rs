//! Round-trip and semantics regression for batching one room's RPC registrations.
//!
//! The Redis vector counts what the broker was asked to do: a generation of eight
//! claimed methods used to wait for two SUBSCRIBE acks per method, and the batched
//! group must wait for one command covering all sixteen channels, while every method
//! still answers on its own channel with its own claim handshake. The process-local
//! vector, which runs in every `cargo test`, pins the ordering contract the batched
//! path depends on: a method whose channels the group was not built for fails closed
//! rather than borrowing another method's inbox, and a retired generation does not
//! keep answering after a same-name generation registers the same channels.

use super::*;
use crate::service_bus::local_transport::LocalTransport;
use crate::service_bus::redis_transport::{RedisTransport, TransportLimits};
use lk_protocol::livekit as pb;
use std::time::Duration;

/// The eight methods one room generation registers, with the flags the create path
/// uses: every one of them claims a single owner and is queued.
fn room_methods(room: &str) -> Vec<MethodSpec> {
    [
        ("Room", "DeleteRoom"),
        ("Room", "UpdateRoomMetadata"),
        ("Room", "ListParticipants"),
        ("Room", "GetParticipant"),
        ("Room", "SendData"),
        ("AgentDispatchInternal", "CreateDispatch"),
        ("AgentDispatchInternal", "DeleteDispatch"),
        ("AgentDispatchInternal", "ListDispatch"),
    ]
    .into_iter()
    .map(|(service, method)| MethodSpec {
        service: service.into(),
        method: method.into(),
        topics: vec![room.into()],
        require_claim: true,
        queue: true,
    })
    .collect()
}

fn server_limits() -> ServerLimits {
    ServerLimits {
        concurrent: 8,
        max_request_duration: Duration::from_secs(5),
        allow_skip_claim: false,
    }
}

/// Echo the registered method back inside the reply, so a call proves which channel
/// served it. A group that handed out its subscriptions in the wrong order would show
/// up here as a method answering on another method's channel.
fn echo_handler(
    label: String,
) -> impl Fn(
    RequestContext,
    RawRequest<pb::ListParticipantsRequest>,
) -> std::future::Ready<Result<pb::ListParticipantsResponse, RpcError>>
+ Send
+ Sync
+ 'static {
    move |_, _| {
        let label = label.clone();
        std::future::ready(Ok(pb::ListParticipantsResponse {
            participants: vec![pb::ParticipantInfo {
                identity: label,
                ..Default::default()
            }],
        }))
    }
}

async fn register_all(
    specs: &[MethodSpec],
    group: &mut ServerGroup,
    generation: &str,
) -> Vec<RpcServer> {
    let mut servers = Vec::new();
    for spec in specs {
        servers.push(
            RpcServer::register_with_raw_in_group::<
                pb::ListParticipantsRequest,
                pb::ListParticipantsResponse,
                _,
                _,
            >(
                spec.clone(),
                server_limits(),
                echo_handler(format!("{generation}:{}", spec.method)),
                None,
                group,
            )
            .await
            .unwrap(),
        );
    }
    servers
}

async fn call(client: &Arc<RpcClient>, spec: &MethodSpec) -> Result<String, RpcError> {
    let mut options = CallOptions::new(Duration::from_secs(3));
    options.selection.accept_first = true;
    let response = client
        .unary::<pb::ListParticipantsRequest, pb::ListParticipantsResponse>(
            spec,
            &pb::ListParticipantsRequest {
                room: spec.topics[0].clone(),
            },
            options,
        )
        .await?;
    Ok(response
        .participants
        .first()
        .map(|p| p.identity.clone())
        .unwrap_or_default())
}

async fn retire_all(servers: Vec<RpcServer>) {
    let receipts: Vec<_> = futures_util::future::join_all(servers.into_iter().map(|s| s.retire()))
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    for receipt in receipts {
        receipt.finish().await;
    }
}

fn redis_limits() -> TransportLimits {
    TransportLimits {
        wire: wire::WireLimits {
            encoded_bytes: 1 << 20,
            decompressed_bytes: 1 << 20,
        },
        compression: wire::CompressionPolicy::default(),
        inbox_messages: 64,
        subscriptions: 256,
        commands: 32,
        io_timeout: Duration::from_secs(3),
    }
}

/// The broker's own count of SUBSCRIBE commands, which is what prices a registration's
/// round trips.
async fn subscribe_calls(bus: &Arc<RedisTransport>) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut bus.command_connection().begin())
        .await
        .unwrap();
    info.lines()
        .find(|line| line.starts_with("cmdstat_subscribe:"))
        .and_then(|line| line.split("calls=").nth(1))
        .and_then(|field| field.split(',').next())
        .and_then(|count| count.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
#[ignore = "requires dedicated IO_RPC_TEST_REDIS_URL Redis broker"]
async fn batched_room_registrations_cost_one_subscribe_and_still_answer_per_method() {
    let url = std::env::var("IO_RPC_TEST_REDIS_URL").expect("dedicated broker URL");
    let bus = RedisTransport::connect(&url, redis_limits()).await.unwrap();
    let specs = room_methods(&rtc_core::ids::new_sid("group_room_"));
    assert_eq!(specs.len(), 8);

    // Batched: one command for sixteen channels, then eight registrations that issue none.
    let before = subscribe_calls(&bus).await;
    let mut group = ServerGroup::batched(bus.clone(), &specs).await.unwrap();
    let grouped = subscribe_calls(&bus).await - before;
    let servers = register_all(&specs, &mut group, "batched").await;
    assert_eq!(
        subscribe_calls(&bus).await - before,
        grouped,
        "consuming the group must not subscribe anything again"
    );
    assert_eq!(
        grouped, 1,
        "a room generation's channels are acknowledged by one SUBSCRIBE command"
    );
    assert!(
        grouped <= 4,
        "the oracle materializes a room's topics in a few batched commands; the batch must not exceed that"
    );

    let client = Arc::new(RpcClient::new(bus.clone(), 8).unwrap());
    for spec in &specs {
        assert_eq!(
            call(&client, spec).await.unwrap(),
            format!("batched:{}", spec.method),
            "{} answers on its own channel with its own claim",
            spec.method
        );
    }
    client.close();
    retire_all(servers).await;

    // Ungrouped baseline, same width, fresh topics: the cost this round removes.
    let specs = room_methods(&rtc_core::ids::new_sid("serial_room_"));
    let before = subscribe_calls(&bus).await;
    let mut ungrouped = ServerGroup::sequential(bus.clone());
    let servers = register_all(&specs, &mut ungrouped, "serial").await;
    let serial = subscribe_calls(&bus).await - before;
    assert_eq!(
        serial,
        (specs.len() * 2) as u64,
        "one awaited SUBSCRIBE per request and claim channel, as before this change"
    );
    assert!(
        grouped.saturating_mul(4) <= serial,
        "the batch is at least four times fewer commands than the serial registration"
    );
    let client = Arc::new(RpcClient::new(bus.clone(), 8).unwrap());
    for spec in &specs {
        assert_eq!(
            call(&client, spec).await.unwrap(),
            format!("serial:{}", spec.method)
        );
    }
    client.close();
    retire_all(servers).await;
    drop(group);
}

#[tokio::test]
async fn group_hands_out_only_the_methods_it_was_built_for() {
    let local = LocalTransport::new_with_gzip_limit(
        TransportLimits {
            wire: wire::WireLimits {
                encoded_bytes: 1 << 20,
                decompressed_bytes: 1 << 20,
            },
            compression: wire::CompressionPolicy::default(),
            inbox_messages: 16,
            subscriptions: 128,
            commands: 16,
            io_timeout: Duration::from_secs(3),
        },
        0,
    )
    .unwrap();
    let bus = RpcBus::from(local);
    let specs = room_methods("ordered");

    // A method the group never subscribed must fail closed: taking the next member
    // anyway would serve ListRooms from SendData's inbox.
    let mut group = ServerGroup::batched(bus.clone(), &specs).await.unwrap();
    let foreign = MethodSpec {
        service: "Room".into(),
        method: "ListRooms".into(),
        topics: vec!["ordered".into()],
        require_claim: true,
        queue: true,
    };
    let handler = echo_handler("foreign".into());
    let error = RpcServer::register_with_raw_in_group::<
        pb::ListParticipantsRequest,
        pb::ListParticipantsResponse,
        _,
        _,
    >(foreign.clone(), server_limits(), handler, None, &mut group)
    .await
    .err()
    .expect("a method outside the group must not be registered");
    assert_eq!(error.code, "invalid_argument");
    assert!(error.message.contains("ListRooms"));

    // The untouched group still registers all eight of its own methods in order.
    let servers = register_all(&specs, &mut group, "first").await;
    let client = Arc::new(RpcClient::new(bus.clone(), 8).unwrap());
    for spec in &specs {
        assert_eq!(
            call(&client, spec).await.unwrap(),
            format!("first:{}", spec.method)
        );
    }
    client.close();

    // Same name, new generation: retiring the first set must leave the second the only
    // one answering, which is what keeps a rebuild from being served by stale state.
    retire_all(servers).await;
    let mut rebuilt = ServerGroup::batched(bus.clone(), &specs).await.unwrap();
    let servers = register_all(&specs, &mut rebuilt, "second").await;
    let client = Arc::new(RpcClient::new(bus.clone(), 8).unwrap());
    for spec in &specs {
        assert_eq!(
            call(&client, spec).await.unwrap(),
            format!("second:{}", spec.method),
            "{} of a rebuilt generation is served by the generation that registered it",
            spec.method
        );
    }
    client.close();
    retire_all(servers).await;
}
