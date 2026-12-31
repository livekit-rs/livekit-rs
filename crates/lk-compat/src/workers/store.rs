//! Ordinary IO requests multiplex through the shared Redis client. A sweep
//! or list must not hold unrelated worker RPCs behind its network round trips.
//! WATCH transactions alone use dedicated connections.
use super::{error::IoError, preserved::WireValue};
use crate::redis_endpoint::{RedisEndpoint, SharedConnection, go_dial_error_text};
use lk_protocol::livekit as pb;
use prost::Message;
use redis::aio::MultiplexedConnection;
use std::time::Duration;
use tokio::sync::Mutex;

const EGRESS: &str = "egress";
const ENDED: &str = "ended_egress";
const INGRESS: &str = "ingress";
const INGRESS_ATTEMPTS: usize = 5;

fn ingress_conflict(kind: &str, id: &str) -> IoError {
    IoError::typed(
        "unavailable",
        format!("could not store {kind} {id} after {INGRESS_ATTEMPTS} attempts: redis: transaction failed"),
    )
}
const STREAM_KEY: &str = "{ingress}_stream_key";
const INGRESS_STATE: &str = "{ingress}_state:";
const ROOM_INGRESS: &str = "room_{ingress}:";
const ROOM_EGRESS: &str = "egress:room:";

/// A store command issued while the broker is gone fails the way every go-redis
/// command does: the client redials and returns that dial's `*net.OpError`, so the
/// answer reads `dial tcp <addr>: connect: connection refused` — what the pinned
/// oracle's `ListEgress` returns over a dead store (round c368bi `store_down`).
/// redis-rs' own text for the same failure is the bare errno (`Connection refused
/// (os error 61)`), a different string for a caller that branches on it; the same
/// class as the C43 fix on the server-start ping. A failure that carries a Redis
/// reply keeps `IoError::redis`'s `CODE detail` shape, and so does a Sentinel
/// endpoint, which resolves its master per dial and has no static address to name.
fn redis_store_error(endpoint: &RedisEndpoint, error: redis::RedisError) -> IoError {
    match (error.is_connection_refusal(), endpoint.dial_address()) {
        (true, Some(address)) => IoError::ordinary(go_dial_error_text(&error, &address)),
        _ => IoError::redis(error),
    }
}

pub struct IoStore {
    connection: SharedConnection,
    endpoint: RedisEndpoint,
    timeout: Duration,
    started: Mutex<bool>,
}
impl IoStore {
    pub async fn connect(endpoint: RedisEndpoint, timeout: Duration) -> Result<Self, IoError> {
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(timeout))
            .set_response_timeout(Some(timeout));
        let connection = endpoint
            .connect(&config)
            .await
            .map_err(|error| redis_store_error(&endpoint, error))?;
        Ok(Self {
            connection,
            endpoint,
            timeout,
            started: Mutex::new(false),
        })
    }
    /// Ride the server's single shared command connection. WATCH transactions
    /// still dial their own fresh connection per call (`transaction_connection`),
    /// so cancelling one never leaks WATCH state into the shared pool.
    pub fn from_connection(
        connection: SharedConnection,
        endpoint: RedisEndpoint,
        timeout: Duration,
    ) -> Self {
        Self {
            connection,
            endpoint,
            timeout,
            started: Mutex::new(false),
        }
    }
    /// Redis failures on this store surface, rendered for the caller that
    /// branches on the text rather than the code.
    fn store_error(&self, error: redis::RedisError) -> IoError {
        redis_store_error(&self.endpoint, error)
    }
    // Each WATCH transaction owns a fresh connection. Cancelling its future
    // drops that connection rather than leaking WATCH state into another call.
    // A Sentinel endpoint resolves the current master for every transaction.
    async fn transaction_connection(&self, key: &str) -> Result<MultiplexedConnection, IoError> {
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.timeout))
            .set_response_timeout(Some(self.timeout));
        self.endpoint
            .watch_connection(&config, key)
            .await
            .map_err(|error| self.store_error(error))
    }
    /// Run before starting the source sweeper. Only a newer actual server
    /// version overwrites the shared version marker; an existing newer marker
    /// is retained. Malformed stored values fail startup instead of Go's nil panic.
    pub async fn start(&self, current_version: &str) -> Result<(), IoError> {
        let mut started = self.started.lock().await;
        if *started {
            return Ok(());
        }
        // Go marks done before its first Redis read, including error cases.
        *started = true;
        let mut c = self.connection.begin();
        let existing: Option<String> = redis::cmd("GET")
            .arg("livekit_version")
            .query_async(&mut c)
            .await
            .map_err(|error| self.store_error(error))?;
        if super::version::should_update(existing.as_deref().unwrap_or(""), current_version)
            .map_err(IoError::ordinary)?
        {
            redis::cmd("SET")
                .arg("livekit_version")
                .arg(current_version)
                .query_async::<()>(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
        }
        Ok(())
    }
    pub async fn store_egress(&self, info: &pb::EgressInfo) -> Result<(), IoError> {
        self.store_egress_wire(&WireValue::from_message(info.clone()))
            .await
    }
    pub async fn store_egress_wire(
        &self,
        value: &WireValue<pb::EgressInfo>,
    ) -> Result<(), IoError> {
        let info = &value.message;
        // Source uses Pipeline (not MULTI) for this pair.
        let mut pipe = redis::pipe();
        pipe.cmd("HSET")
            .arg(EGRESS)
            .arg(&info.egress_id)
            .arg(value.encode());
        pipe.cmd("SADD")
            .arg(format!("{ROOM_EGRESS}{}", info.room_name))
            .arg(&info.egress_id);
        self.connection
            .ordinary_pipeline(&pipe)
            .await
            .map_err(|e| self.store_error(e).context("could not store egress info"))?;
        Ok(())
    }
    pub async fn load_egress(&self, id: &str) -> Result<pb::EgressInfo, IoError> {
        self.load_egress_wire(id).await.map(|v| v.message)
    }
    pub async fn load_egress_wire(&self, id: &str) -> Result<WireValue<pb::EgressInfo>, IoError> {
        let mut c = self.connection.begin();
        let raw: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(EGRESS)
            .arg(id)
            .query_async(&mut c)
            .await
            .map_err(|error| self.store_error(error))?;
        WireValue::decode(&raw.ok_or_else(IoError::egress_not_found)?)
    }
    pub async fn list_egress(
        &self,
        room: &str,
        active: bool,
    ) -> Result<Vec<pb::EgressInfo>, IoError> {
        self.list_egress_wire(room, active)
            .await
            .map(|values| values.into_iter().map(|v| v.message).collect())
    }
    pub async fn list_egress_wire(
        &self,
        room: &str,
        active: bool,
    ) -> Result<Vec<WireValue<pb::EgressInfo>>, IoError> {
        let mut c = self.connection.begin();
        let raw: Vec<Option<Vec<u8>>> = if room.is_empty() {
            // Match RedisStore.ListEgress for deployments granting HGETALL only.
            // Hash fields are opaque IDs, only the values carry EgressInfo.
            let values: Vec<(Vec<u8>, Vec<u8>)> = redis::cmd("HGETALL")
                .arg(EGRESS)
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            values.into_iter().map(|(_, record)| Some(record)).collect()
        } else {
            // Redis IDs are opaque. A stale binary member must not hide valid recordings.
            let ids: Vec<Vec<u8>> = redis::cmd("SMEMBERS")
                .arg(format!("{ROOM_EGRESS}{room}"))
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            // Fixed source intentionally ignores HMGET command error in this branch.
            redis::cmd("HMGET")
                .arg(EGRESS)
                .arg(ids)
                .query_async(&mut c)
                .await
                .unwrap_or_default()
        };
        raw.into_iter()
            .flatten()
            .map(|raw| WireValue::<pb::EgressInfo>::decode(&raw))
            .filter_map(|r| match r {
                Ok(info) if active && info.message.status >= 3 => None,
                other => Some(other),
            })
            .collect()
    }
    pub async fn update_egress(&self, info: &pb::EgressInfo) -> Result<(), IoError> {
        self.update_egress_wire(&WireValue::from_message(info.clone()))
            .await
    }
    pub async fn update_egress_wire(
        &self,
        value: &WireValue<pb::EgressInfo>,
    ) -> Result<(), IoError> {
        let info = &value.message;
        let mut c = self.connection.begin();
        if info.ended_at != 0 {
            let mut pipe = redis::pipe();
            pipe.cmd("HSET")
                .arg(EGRESS)
                .arg(&info.egress_id)
                .arg(value.encode());
            pipe.cmd("HSET")
                .arg(ENDED)
                .arg(&info.egress_id)
                .arg(format!("{}|{}", info.room_name, info.ended_at));
            self.connection
                .ordinary_pipeline(&pipe)
                .await
                .map_err(|e| self.store_error(e).context("could not update egress info"))?;
        } else {
            redis::cmd("HSET")
                .arg(EGRESS)
                .arg(&info.egress_id)
                .arg(value.encode())
                .query_async::<i64>(&mut c)
                .await
                .map_err(|e| self.store_error(e).context("could not update egress info"))?;
        }
        Ok(())
    }
    /// Sweep at an explicit Unix timestamp for replay and maintenance.
    pub async fn clean_ended_egress(&self, now_ns: i64) -> Result<(), IoError> {
        self.clean_ended_egress_with_clock(|| now_ns).await
    }

    pub(super) async fn clean_ended_egress_with_clock(
        &self,
        now_ns: impl FnOnce() -> i64,
    ) -> Result<(), IoError> {
        let mut c = self.connection.begin();
        let values: Vec<(Vec<u8>, Vec<u8>)> = redis::cmd("HGETALL")
            .arg(ENDED)
            .query_async(&mut c)
            .await
            .map_err(|error| self.store_error(error))?;
        // Like RedisStore.CleanEndedEgress, sample once after HGETALL so
        // entries that expired during the read do not wait another 30 minutes.
        let expiry = now_ns().saturating_sub(24 * 60 * 60 * 1_000_000_000);
        for (id, value) in values {
            let (room, ended) = parse_ended(&value)?;
            if ended < expiry {
                let mut pipe = redis::pipe();
                pipe.cmd("SREM")
                    .arg([ROOM_EGRESS.as_bytes(), room].concat())
                    .arg(&id);
                pipe.cmd("HDEL").arg(EGRESS).arg(&id);
                pipe.cmd("HDEL").arg(ENDED).arg(&id);
                self.connection
                    .ordinary_pipeline(&pipe)
                    .await
                    .map_err(|error| self.store_error(error))?;
            }
        }
        Ok(())
    }
    pub async fn load_ingress(&self, id: &str) -> Result<pb::IngressInfo, IoError> {
        self.load_ingress_wire(id).await.map(|v| v.message)
    }
    pub async fn load_ingress_wire(&self, id: &str) -> Result<WireValue<pb::IngressInfo>, IoError> {
        self.load_ingress_by_index(id.as_bytes()).await
    }

    // Redis hash fields and stream-key references are opaque bytes. Only
    // the protobuf record itself requires a UTF-8 ingress_id.
    async fn load_ingress_by_index(&self, id: &[u8]) -> Result<WireValue<pb::IngressInfo>, IoError> {
        let mut c = self.connection.begin();
        let raw: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(INGRESS)
            .arg(id)
            .query_async(&mut c)
            .await
            .map_err(|error| self.store_error(error))?;
        let mut value =
            WireValue::<pb::IngressInfo>::decode(&raw.ok_or_else(IoError::ingress_not_found)?)?;
        let state: Option<Vec<u8>> = redis::cmd("GET")
            .arg([INGRESS_STATE.as_bytes(), id].concat())
            .query_async(&mut c)
            .await
            .map_err(|error| self.store_error(error))?;
        if let Some(raw) = state {
            let state = WireValue::<pb::IngressState>::decode(&raw)?;
            value.message.state = Some(state.message);
            value.wire.replace_nested("state", Some(&state.wire));
        }
        // Missing external state leaves any legacy inline state intact, like Go.
        Ok(value)
    }
    pub async fn load_ingress_from_stream_key(
        &self,
        key: &str,
    ) -> Result<pb::IngressInfo, IoError> {
        self.load_ingress_from_stream_key_wire(key)
            .await
            .map(|v| v.message)
    }
    pub async fn load_ingress_from_stream_key_wire(
        &self,
        key: &str,
    ) -> Result<WireValue<pb::IngressInfo>, IoError> {
        let id: Option<Vec<u8>> = {
            let mut c = self.connection.begin();
            redis::cmd("HGET")
                .arg(STREAM_KEY)
                .arg(key)
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?
        };
        self.load_ingress_by_index(&id.ok_or_else(IoError::ingress_not_found)?)
            .await
    }
    pub async fn list_ingress(&self, room: &str) -> Result<Vec<pb::IngressInfo>, IoError> {
        self.list_ingress_wire(room)
            .await
            .map(|values| values.into_iter().map(|v| v.message).collect())
    }
    pub async fn list_ingress_wire(
        &self,
        room: &str,
    ) -> Result<Vec<WireValue<pb::IngressInfo>>, IoError> {
        let mut c = self.connection.begin();
        let raw: Vec<Option<Vec<u8>>> = if room.is_empty() {
            let values: Vec<(Vec<u8>, Vec<u8>)> = redis::cmd("HGETALL")
                .arg(INGRESS)
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            values.into_iter().map(|(_, v)| Some(v)).collect()
        } else {
            let ids: Vec<Vec<u8>> = redis::cmd("SMEMBERS")
                .arg(format!("{ROOM_INGRESS}{room}"))
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            // This error is deliberately suppressed by fixed Go room filtering.
            redis::cmd("HMGET")
                .arg(INGRESS)
                .arg(ids)
                .query_async(&mut c)
                .await
                .unwrap_or_default()
        };
        let mut values = Vec::new();
        for raw in raw.into_iter().flatten() {
            let mut value = WireValue::<pb::IngressInfo>::decode(&raw)?;
            let state: Option<Vec<u8>> = redis::cmd("GET")
                .arg(format!("{INGRESS_STATE}{}", value.message.ingress_id))
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            if let Some(raw) = state {
                let state = WireValue::<pb::IngressState>::decode(&raw)?;
                value.message.state = Some(state.message);
                value.wire.replace_nested("state", Some(&state.wire));
            }
            values.push(value);
        }
        Ok(values)
    }
    pub async fn store_ingress(&self, info: &pb::IngressInfo) -> Result<(), IoError> {
        self.store_ingress_wire(&WireValue::from_message(info.clone()))
            .await
    }
    pub async fn store_ingress_wire(
        &self,
        value: &WireValue<pb::IngressInfo>,
    ) -> Result<(), IoError> {
        let info = &value.message;
        self.write_ingress_info(value, false).await?;
        self.update_ingress_state(&info.ingress_id, &pb::IngressState::default())
            .await
    }
    pub async fn update_ingress(&self, info: &pb::IngressInfo) -> Result<(), IoError> {
        self.update_ingress_wire(&WireValue::from_message(info.clone()))
            .await
    }
    pub async fn update_ingress_wire(
        &self,
        value: &WireValue<pb::IngressInfo>,
    ) -> Result<(), IoError> {
        self.write_ingress_info(value, true).await
    }
    async fn write_ingress_info(
        &self,
        value: &WireValue<pb::IngressInfo>,
        must_exist: bool,
    ) -> Result<(), IoError> {
        let info = &value.message;
        if info.ingress_id.is_empty() {
            return Err(IoError::ordinary("Missing IngressId"));
        }
        if info.stream_key.is_empty() && info.input_type != 2 {
            return Err(IoError::ordinary("Missing StreamKey"));
        }
        let mut copy = info.clone();
        copy.state = None;
        let raw = value.wire.overlay(&copy).encode_to_vec();
        for _ in 0..INGRESS_ATTEMPTS {
            // Recheck existence under WATCH on every retry. A concurrent delete
            // invalidates EXEC and the next read must reject the stale update.
            let mut c = self.transaction_connection(INGRESS).await?;
            let old = match load_info(&self.endpoint, &mut c, &info.ingress_id).await {
                Ok(v) => v,
                Err(e) if !must_exist && e.is_ingress_not_found() => pb::IngressInfo::default(),
                Err(e) => {
                    unwatch(&mut c).await;
                    return Err(e);
                }
            };
            let mut pipe = redis::pipe();
            pipe.atomic()
                .cmd("HSET")
                .arg(INGRESS)
                .arg(&info.ingress_id)
                .arg(&raw);
            if !info.stream_key.is_empty() {
                pipe.cmd("HSET")
                    .arg(STREAM_KEY)
                    .arg(&info.stream_key)
                    .arg(&info.ingress_id);
            }
            if old.room_name != info.room_name {
                if !old.room_name.is_empty() {
                    pipe.cmd("SREM")
                        .arg(format!("{ROOM_INGRESS}{}", old.room_name))
                        .arg(&info.ingress_id);
                }
                if !info.room_name.is_empty() {
                    pipe.cmd("SADD")
                        .arg(format!("{ROOM_INGRESS}{}", info.room_name))
                        .arg(&info.ingress_id);
                }
            }
            let result: Option<Vec<redis::Value>> = pipe
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            if result.is_some() {
                return Ok(());
            }
        }
        Err(ingress_conflict("ingress", &info.ingress_id))
    }
    pub async fn update_ingress_state(
        &self,
        id: &str,
        state: &pb::IngressState,
    ) -> Result<(), IoError> {
        self.update_ingress_state_wire(id, &WireValue::from_message(state.clone()))
            .await
    }
    pub async fn update_ingress_state_wire(
        &self,
        id: &str,
        value: &WireValue<pb::IngressState>,
    ) -> Result<(), IoError> {
        let state = &value.message;
        if id.is_empty() {
            return Err(IoError::ordinary("Missing IngressId"));
        }
        // Match Go storeIngressState: encode once outside the WATCH window,
        // including when a concurrent writer forces a transaction retry.
        let raw = value.encode();
        let key = format!("{INGRESS_STATE}{id}");
        for _ in 0..INGRESS_ATTEMPTS {
            let mut c = self.transaction_connection(&key).await?;
            let old = match load_state_optional(&self.endpoint, &mut c, id).await {
                Ok(v) => v.unwrap_or_default(),
                Err(e) => {
                    unwatch(&mut c).await;
                    return Err(e);
                }
            };
            match state_order(&old, state) {
                StateOrder::OlderSession => {
                    unwatch(&mut c).await;
                    return Err(IoError::out_of_date());
                }
                StateOrder::OlderUpdate => {
                    unwatch(&mut c).await;
                    return Ok(());
                }
                StateOrder::Write => {}
            }
            let result: Option<Vec<redis::Value>> = redis::pipe()
                .atomic()
                .cmd("SET")
                .arg(&key)
                .arg(&raw)
                .query_async(&mut c)
                .await
                .map_err(|error| self.store_error(error))?;
            if result.is_some() {
                return Ok(());
            }
        }
        Err(ingress_conflict("ingress state", id))
    }
    pub async fn delete_ingress(&self, info: &pb::IngressInfo) -> Result<(), IoError> {
        let mut c = self.connection.begin();
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("SREM")
            .arg(format!("{ROOM_INGRESS}{}", info.room_name))
            .arg(&info.ingress_id);
        if !info.stream_key.is_empty() {
            pipe.cmd("HDEL").arg(STREAM_KEY).arg(&info.stream_key);
        }
        pipe.cmd("HDEL")
            .arg(INGRESS)
            .arg(&info.ingress_id)
            .cmd("DEL")
            .arg(format!("{INGRESS_STATE}{}", info.ingress_id));
        pipe.query_async::<Vec<redis::Value>>(&mut c)
            .await
            .map_err(|e| self.store_error(e).context("could not delete ingress info"))?;
        Ok(())
    }
}
async fn unwatch(c: &mut MultiplexedConnection) {
    let _ = redis::cmd("UNWATCH").query_async::<()>(c).await;
}
async fn load_info(
    endpoint: &RedisEndpoint,
    c: &mut MultiplexedConnection,
    id: &str,
) -> Result<pb::IngressInfo, IoError> {
    let raw: Option<Vec<u8>> = redis::cmd("HGET")
        .arg(INGRESS)
        .arg(id)
        .query_async(c)
        .await
        .map_err(|error| redis_store_error(endpoint, error))?;
    decode(raw.ok_or_else(IoError::ingress_not_found)?)
}
async fn load_state_optional(
    endpoint: &RedisEndpoint,
    c: &mut MultiplexedConnection,
    id: &str,
) -> Result<Option<pb::IngressState>, IoError> {
    let raw: Option<Vec<u8>> = redis::cmd("GET")
        .arg(format!("{INGRESS_STATE}{id}"))
        .query_async(c)
        .await
        .map_err(|error| redis_store_error(endpoint, error))?;
    raw.map(decode).transpose()
}
fn decode<T: Message + Default + prost::Name>(raw: Vec<u8>) -> Result<T, IoError> {
    // Transaction reloads obey the same Go-compatible known projection as
    // ordinary reads. A legal unknown with a known field's number but another
    // wire kind must not make a previously accepted stored object uneditable.
    lk_protocol::wire::decode::<T>(&raw).map_err(|_| {
        use lk_protocol::json::wire_error::{WireDecodeFailure, classify};
        if classify(&T::full_name(), &raw) == WireDecodeFailure::InvalidUtf8 {
            IoError::ordinary("string field contains invalid UTF-8")
        } else {
            IoError::ordinary("proto: cannot parse invalid wire-format data")
        }
    })
}
#[derive(Debug, PartialEq, Eq)]
enum StateOrder {
    OlderSession,
    OlderUpdate,
    Write,
}
fn state_order(old: &pb::IngressState, new: &pb::IngressState) -> StateOrder {
    if new.started_at < old.started_at {
        StateOrder::OlderSession
    } else if new.started_at == old.started_at && new.updated_at < old.updated_at {
        StateOrder::OlderUpdate
    } else {
        StateOrder::Write
    }
}
fn parse_ended(value: &[u8]) -> Result<(&[u8], i64), IoError> {
    // Go splits Redis strings at the final separator without decoding the
    // room index. Only the decimal timestamp needs text interpretation.
    let separator = value
        .iter()
        .rposition(|&b| b == b'|')
        .ok_or_else(|| IoError::ordinary("invalid egressEnded value"))?;
    let room = &value[..separator];
    let raw = &value[separator + 1..];
    let invalid = |reason: &str| {
        let mut quoted = String::new();
        for chunk in raw.utf8_chunks() {
            let valid = crate::twirp::error::go_quote(chunk.valid());
            quoted.push_str(&valid[1..valid.len() - 1]);
            for byte in chunk.invalid() {
                quoted.push_str(&format!("\\x{byte:02x}"));
            }
        }
        IoError::ordinary(format!("strconv.ParseInt: parsing \"{quoted}\": {reason}"))
    };

    // strconv.ParseInt parses the unsigned magnitude before checking the
    // signed range. A bad suffix wins over signed (but not unsigned) overflow.
    let (negative, digits) = match raw {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, raw),
    };
    if digits.is_empty() {
        return Err(invalid("invalid syntax"));
    }
    let mut magnitude = 0u64;
    for &digit in digits {
        if !digit.is_ascii_digit() {
            return Err(invalid("invalid syntax"));
        }
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|n| n.checked_add(u64::from(digit - b'0')))
            .ok_or_else(|| invalid("value out of range"))?;
    }
    let n = i128::from(magnitude);
    let at =
        i64::try_from(if negative { -n } else { n }).map_err(|_| invalid("value out of range"))?;
    Ok((room, at))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn transactional_projection_accepts_legal_known_number_wrong_wire_unknowns() {
        let expected = pb::IngressInfo {
            ingress_id: "IN_transaction_fixture".into(),
            audio: Some(pb::IngressAudioOptions {
                name: "current audio name".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut child = expected.audio.as_ref().unwrap().encode_to_vec();
        // AudioOptions.name#1 is a string. Go treats a varint with that same
        // field number as a legal unknown, including in transaction reloads.
        child.extend([0x08, 7]);
        let mut value = WireValue::from_message(expected.clone());
        value.wire.replace_nested(
            "audio",
            Some(
                &crate::sip::wire::PreservedMessage::decode("livekit.IngressAudioOptions", &child)
                    .unwrap(),
            ),
        );
        assert_eq!(decode::<pb::IngressInfo>(value.encode()).unwrap(), expected);
        // Filtering legal unknowns never permits corrupt framing or UTF-8.
        assert!(decode::<pb::IngressInfo>(vec![0x0a, 4, b'x']).is_err());
        assert_eq!(
            decode::<pb::IngressInfo>(vec![0x0a, 1, 0xff])
                .unwrap_err()
                .message,
            "string field contains invalid UTF-8"
        );
    }
    #[test]
    fn state_order_does_not_overwrite_new_session_or_newer_update() {
        let old = pb::IngressState {
            started_at: 9,
            updated_at: 20,
            ..Default::default()
        };
        assert_eq!(
            state_order(
                &old,
                &pb::IngressState {
                    started_at: 8,
                    updated_at: 50,
                    ..Default::default()
                }
            ),
            StateOrder::OlderSession
        );
        assert_eq!(
            state_order(
                &old,
                &pb::IngressState {
                    started_at: 9,
                    updated_at: 19,
                    ..Default::default()
                }
            ),
            StateOrder::OlderUpdate
        );
        assert_eq!(state_order(&old, &old), StateOrder::Write);
        assert_eq!(parse_ended(b"room|123").unwrap(), (b"room".as_slice(), 123));
        assert_eq!(parse_ended(b"room|a|123").unwrap(), (b"room|a".as_slice(), 123));
        assert_eq!(parse_ended(b"|123").unwrap(), (b"".as_slice(), 123));
        assert_eq!(parse_ended(b"a||b||-1").unwrap(), (b"a||b|".as_slice(), -1));
        assert_eq!(
            parse_ended(b"room|a").unwrap_err().message,
            r#"strconv.ParseInt: parsing "a": invalid syntax"#
        );
        assert_eq!(
            parse_ended(b"room|9223372036854775808").unwrap_err().message,
            r#"strconv.ParseInt: parsing "9223372036854775808": value out of range"#
        );
        assert_eq!(
            parse_ended(b"room|\xff").unwrap_err().message,
            r#"strconv.ParseInt: parsing "\xff": invalid syntax"#
        );
        assert_eq!(parse_ended(b"r|+42").unwrap().1, 42);
        assert_eq!(parse_ended(b"r|-9223372036854775808").unwrap().1, i64::MIN);
        assert_eq!(
            parse_ended(b"r|9223372036854775808x").unwrap_err().message,
            r#"strconv.ParseInt: parsing "9223372036854775808x": invalid syntax"#
        );
        assert_eq!(
            parse_ended(b"r|18446744073709551616\xff")
                .unwrap_err()
                .message,
            r#"strconv.ParseInt: parsing "18446744073709551616\xff": value out of range"#
        );
        assert!(parse_ended(b"").is_err());
    }

    /// Round c368bi's `store_down` cell: the broker dies while a job is live, so every
    /// store command fails on its redial, and the pinned oracle's `ListEgress` answers
    /// `500 unknown` with go-redis' dial line rather than redis-rs' bare errno. No broker
    /// is needed to hold that shape — the port is bound then dropped, so every dial to it
    /// is refused — and the two failures that are not a refusal must render exactly as
    /// before, because callers of this store branch on more than its code.
    #[tokio::test]
    async fn a_refused_store_renders_the_go_net_operror() {
        let refused = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let endpoint = RedisEndpoint::simple(
            redis::IntoConnectionInfo::into_connection_info(format!("redis://{refused}/")).unwrap(),
        );
        let Err(error) = IoStore::connect(endpoint.clone(), Duration::from_secs(2)).await else {
            panic!("a refused store must not connect");
        };
        assert_eq!(error.code, "unknown");
        assert_eq!(
            error.message,
            format!("dial tcp {refused}: connect: connection refused"),
            "the store surface names the dialled address, as Go's net.OpError does"
        );
        // Only the refusal changes shape: a failure with a Redis reply, and a timeout,
        // keep the rendering the store's own families are written against.
        for error in [
            redis::RedisError::from((
                redis::ErrorKind::UnexpectedReturnType,
                "WRONGTYPE",
                "bad".to_owned(),
            )),
            redis::RedisError::from((redis::ErrorKind::Io, "timed out")),
        ] {
            assert_eq!(
                redis_store_error(&endpoint, error.clone()).message,
                IoError::redis(error).message,
                "the new branch is keyed on the refusal alone"
            );
        }
    }
}

#[cfg(test)]
#[path = "store_cluster_tests.rs"]
mod cluster_tests;
