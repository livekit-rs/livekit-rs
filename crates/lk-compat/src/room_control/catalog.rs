//! Fixed RedisStore room catalog. Runtime participant state belongs to one task.
use super::registry::{RedisRegistry, RegistryError, node_available, now_unix};
use crate::redis_endpoint::{ManagedLease, RedisEndpoint, SharedConnection};
use crate::{convert, workers::preserved::WireValue};
use lk_protocol::livekit as pb;
use rtc_core::{
    config::{RoomDefaults, ServerConfig},
    permission::RoomConfig,
};
use std::{sync::Arc, time::Duration};

type CachedParticipantRows = std::collections::BTreeMap<Vec<u8>, Vec<u8>>;
pub(super) type CachedParticipantIds = std::collections::BTreeSet<(String, String)>;
/// One cached participant row. (identity, encoded ParticipantInfo bytes)
type ParticipantRow = (String, Vec<u8>);
/// `redisstore.go:65` AgentDispatchPrefix: one permanent hash per room holding
/// every dispatch record that room materialized, keyed by dispatch id.
pub const AGENT_DISPATCH_PREFIX: &str = "agent_dispatch:";
/// The durable value of one dispatch: `redisstore.go:854-859` clones the record
/// and clears `State.Jobs` before marshalling, so a job list that only the owning
/// room keeps never reaches Redis.
pub(super) fn stored_dispatch_value(dispatch: &pb::AgentDispatch) -> Vec<u8> {
    let mut stored = dispatch.clone();
    if let Some(state) = stored.state.as_mut() {
        state.jobs.clear();
    }
    WireValue::from_message(stored).encode()
}
/// `redisstore.go:66` AgentJobPrefix: one permanent hash per room holding every
/// job one of its dispatches actually assigned to a worker, keyed by job id.
pub const AGENT_JOB_PREFIX: &str = "agent_job:";
/// The durable value of one job: `redisstore.go:917-927` clones the job, drops its
/// `Room` and reduces `Participant` to the identity alone, so neither the room
/// record nor the participant's other fields reach Redis.
pub(super) fn stored_job_value(job: &pb::Job) -> Vec<u8> {
    let mut stored = job.clone();
    stored.room = None;
    if let Some(participant) = stored.participant.as_ref() {
        stored.participant = Some(pb::ParticipantInfo {
            identity: participant.identity.clone(),
            ..Default::default()
        });
    }
    WireValue::from_message(stored).encode()
}
/// The reconcile-ordering clock of each room, in its own hash.
///
/// `livekit.Room.version` (field 13) has no producer in the pinned Go server —
/// neither `roomallocator.go:74-92` nor `proto.CloneOf` in `room.go:1693-1713`
/// ever sets it — and `redisstore.go:210-253` `ListRooms` unmarshals every
/// `HVALS rooms` value verbatim into the API response, so a Rust writer of field
/// 13 leaks an upstream-never-seen field through a Go `ListRooms`. The hash name
/// is hash-tagged to the `rooms` slot so the room CAS below can still be one
/// atomic script, and it must never gain a field that is not a room name.
pub(super) const ROOM_VERSIONS_KEY: &str = "{rooms}:versions";
/// Go deletes only its own keys. Bind each clock to the SID so a Go recreation
/// under the same name cannot inherit a previous owner's clock. Untagged
/// clocks cannot establish ownership and are replaced on the next publication.
fn fence_value(sid: &str, version: rtc_core::model::TimedVersion) -> String {
    format!("{}:{}:{sid}", version.unix_micro, version.ticks)
}
fn parse_fence_value(sid: &str, raw: &[u8]) -> Option<rtc_core::model::TimedVersion> {
    let text = std::str::from_utf8(raw).ok()?;
    let (micro, rest) = text.split_once(':')?;
    let (ticks, stored_sid) = rest.split_once(':')?;
    if stored_sid != sid {
        return None;
    }
    Some(rtc_core::model::TimedVersion {
        unix_micro: micro.parse().ok()?,
        ticks: ticks.parse().ok()?,
    })
}
/// The room-identity inputs of one projection commit: which room, its owning
/// node, and the encoded room hash. Bundling them fixes clippy's
/// `too_many_arguments` on `commit_projection`.
struct ProjectionTarget<'a> {
    name: &'a str,
    owner: &'a str,
    raw: &'a [u8],
    expected: Option<&'a [u8]>,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("requested room does not exist")]
    NotFound,
    #[error("participant does not exist")]
    ParticipantNotFound,
    #[error("unknown room configuration in create room request")]
    PresetUnknown,
    /// A nil preset (`name: ~`): applyNamedRoomConfiguration dereferences it.
    #[error("Internal service panic")]
    PresetNil,
    /// `egress.ValidateRoomEgress` runs after the named configuration is applied.
    #[error("{0}")]
    EgressShape(String),
    #[error("{0}")]
    Registry(#[from] RegistryError),
    #[error("{0}")]
    Redis(#[from] redis::RedisError),
    #[error("{context}: {}", redis_message(.source))]
    RedisContext {
        context: &'static str,
        source: redis::RedisError,
    },
    #[error("{0}")]
    Invalid(String),
    #[error("room projection changed during reconciliation")]
    ReconcileConflict,
    #[error("room protobuf exceeds explicit {0}-byte limit")]
    Size(usize),
}
#[derive(Clone, Debug)]
pub struct SharedRoom {
    pub room: WireValue<pb::Room>,
    pub internal: Option<WireValue<pb::RoomInternal>>,
    /// This record's reconcile fence, read from `{rooms}:versions` rather than from
    /// the room value: Go never writes `Room.version` (see ROOM_VERSIONS_KEY).
    pub version: Option<rtc_core::model::TimedVersion>,
}
pub struct RoomCatalog {
    connection: SharedConnection,
    max_bytes: usize,
    command_timeout: Option<Duration>,
    #[cfg(test)]
    pub(crate) finish_cas_gate: std::sync::Mutex<Option<Arc<super::ProjectionGate>>>,
}
impl RoomCatalog {
    pub async fn connect(
        info: redis::ConnectionInfo,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self, CatalogError> {
        Self::connect_endpoint(RedisEndpoint::simple(info), timeout, max_bytes).await
    }
    pub async fn connect_endpoint(
        endpoint: RedisEndpoint,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self, CatalogError> {
        if max_bytes == 0 {
            return Err(CatalogError::Size(0));
        }
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Some(timeout))
            .set_response_timeout(Some(timeout));
        Ok(Self {
            connection: endpoint.connect(&config).await?,
            max_bytes,
            command_timeout: None,
            #[cfg(test)]
            finish_cas_gate: std::sync::Mutex::new(None),
        })
    }
    /// Ride the shared bus command connection (the server's single pooled
    /// `UniversalClient`) instead of dialling a second pool. Room routing reads
    /// and writes share the same client as the node registry and keepalive bus.
    /// The shared pool keeps its own I/O budget, so the caller's configured
    /// deadline is imposed per command.
    pub fn from_connection(
        connection: SharedConnection,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self, CatalogError> {
        if max_bytes == 0 {
            return Err(CatalogError::Size(0));
        }
        Ok(Self {
            connection,
            max_bytes,
            command_timeout: Some(timeout),
            #[cfg(test)]
            finish_cas_gate: std::sync::Mutex::new(None),
        })
    }
    fn lease(&self) -> ManagedLease<'_> {
        match self.command_timeout {
            Some(timeout) => self.connection.begin_with_timeout(timeout),
            None => self.connection.begin(),
        }
    }
    fn decode<T: prost::Message + prost::Name + Default>(
        &self,
        raw: &[u8],
    ) -> Result<WireValue<T>, CatalogError> {
        if raw.len() > self.max_bytes {
            return Err(CatalogError::Size(self.max_bytes));
        }
        WireValue::decode(raw).map_err(|e| CatalogError::Invalid(e.to_string()))
    }
    pub async fn load(&self, name: &str) -> Result<SharedRoom, CatalogError> {
        let mut c = self.lease();
        // Ordinary independent key commands, matching Go RedisStore's non-TX
        // pipeline. A Cluster executor must route each original key separately.
        let room: Option<Vec<u8>> = redis::cmd("HGET")
            .arg("rooms")
            .arg(name)
            .query_async(&mut c)
            .await?;
        // Go LoadRoom resolves a nil first reply before inspecting the
        // internal reply. Only existing rooms need internal data and a fence.
        let room = room.ok_or(CatalogError::NotFound)?;
        let internal: Option<Vec<u8>> = redis::cmd("HGET")
            .arg("room_internal")
            .arg(name)
            .query_async(&mut c)
            .await?;
        let version: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(ROOM_VERSIONS_KEY)
            .arg(name)
            .query_async(&mut c)
            .await?;
        let room: WireValue<pb::Room> = self.decode(&room)?;
        let version = version
            .as_deref()
            .and_then(|raw| parse_fence_value(&room.message.sid, raw));
        Ok(SharedRoom {
            room,
            internal: internal.map(|v| self.decode(&v)).transpose()?,
            version,
        })
    }
    pub async fn public_room_exists(&self, name: &str) -> Result<bool, CatalogError> {
        match self.load_public_room(name).await {
            Ok(_) => Ok(true),
            Err(CatalogError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    // RedisStore.LoadRoom(includeInternal=false) decodes the public room
    // even when the caller only needs its SID. Do not read owner-only state.
    pub(super) async fn load_public_room(&self, name: &str) -> Result<pb::Room, CatalogError> {
        let mut connection = self.lease();
        let raw: Option<Vec<u8>> = redis::cmd("HGET")
            .arg("rooms")
            .arg(name)
            .query_async(&mut connection)
            .await?;
        let raw = raw.ok_or(CatalogError::NotFound)?;
        Ok(self.decode::<pb::Room>(&raw)?.message)
    }
    pub async fn store(&self, room: &SharedRoom) -> Result<(), CatalogError> {
        let raw = room.room.encode();
        let inner = room.internal.as_ref().map(WireValue::encode);
        if raw.len() > self.max_bytes || inner.as_ref().is_some_and(|v| v.len() > self.max_bytes) {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let mut pipeline = redis::pipe();
        pipeline
            .cmd("HSET")
            .arg("rooms")
            .arg(&room.room.message.name)
            .arg(raw);
        match inner {
            Some(inner) => {
                pipeline
                    .cmd("HSET")
                    .arg("room_internal")
                    .arg(&room.room.message.name)
                    .arg(inner);
            }
            None => {
                pipeline
                    .cmd("HDEL")
                    .arg("room_internal")
                    .arg(&room.room.message.name);
            }
        }
        // Go's StoreRoom replaces the whole room value, so whatever the incoming object
        // does not carry disappears. The fence moves the same way, which is why it needs
        // its own slot-co-located write here instead of a field of `rooms`.
        match room.version {
            Some(version) => {
                pipeline
                    .cmd("HSET")
                    .arg(ROOM_VERSIONS_KEY)
                    .arg(&room.room.message.name)
                    .arg(fence_value(&room.room.message.sid, version));
            }
            None => {
                pipeline
                    .cmd("HDEL")
                    .arg(ROOM_VERSIONS_KEY)
                    .arg(&room.room.message.name);
            }
        }
        self.connection
            .ordinary_pipeline_with_timeout(&pipeline, self.command_timeout)
            .await
            .map_err(|source| CatalogError::RedisContext {
                context: "could not create room",
                source,
            })
    }
    /// `redisstore.go:853-869` StoreAgentDispatch: one HSET of the marshalled
    /// dispatch under `agent_dispatch:<room>`, keyed by dispatch id, with the job
    /// list stripped and no expiry. Upstream DeleteDispatch never removes the
    /// field (`room.go:905-914`), so this plus the room's retirement `DEL` is the
    /// whole key's lifecycle.
    pub async fn store_agent_dispatch(
        &self,
        dispatch: &pb::AgentDispatch,
    ) -> Result<(), CatalogError> {
        let raw = stored_dispatch_value(dispatch);
        if raw.len() > self.max_bytes {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let mut c = self.lease();
        let _: i64 = redis::cmd("HSET")
            .arg(format!("{AGENT_DISPATCH_PREFIX}{}", dispatch.room))
            .arg(&dispatch.id)
            .arg(raw)
            .query_async(&mut c)
            .await?;
        Ok(())
    }
    pub(crate) async fn delete_agent_dispatch(
        &self,
        room: &str,
        id: &str,
    ) -> Result<(), CatalogError> {
        let mut c = self.lease();
        redis::cmd("HDEL")
            .arg(format!("{AGENT_DISPATCH_PREFIX}{room}"))
            .arg(id)
            .query_async::<i64>(&mut c)
            .await?;
        Ok(())
    }

    /// `redisstore.go:910-935` StoreAgentJob: one HSET of the marshalled job under
    /// `agent_job:<room>`, keyed by job id, with the room cleared and the
    /// participant reduced to its identity. Upstream never removes the field
    /// (`DeleteAgentJob`, `redisstore.go:937-944`, has no production caller), so
    /// this plus the room's retirement `DEL` is the whole key's lifecycle.
    pub async fn store_agent_job(&self, job: &pb::Job) -> Result<(), CatalogError> {
        let room = job.room.as_ref().ok_or(CatalogError::Invalid(
            "job has no room to key the row under".into(),
        ))?;
        let key = format!("{AGENT_JOB_PREFIX}{}", room.name);
        let raw = stored_job_value(job);
        if raw.len() > self.max_bytes {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let mut c = self.lease();
        let _: i64 = redis::cmd("HSET")
            .arg(key)
            .arg(&job.id)
            .arg(raw)
            .query_async(&mut c)
            .await?;
        Ok(())
    }
    pub async fn list(
        &self,
        names: Option<&[String]>,
    ) -> Result<Vec<WireValue<pb::Room>>, CatalogError> {
        let mut command = if names.is_some() {
            redis::cmd("HMGET")
        } else {
            redis::cmd("HVALS")
        };
        command.arg("rooms");
        if let Some(names) = names {
            if names.is_empty() {
                return Ok(vec![]);
            }
            // RedisStore.ListRooms issues HMGET in first-seen order. Repeated
            // fields otherwise return duplicate records and repeat decoding.
            let mut seen = std::collections::HashSet::new();
            for name in names {
                if seen.insert(name.as_str()) {
                    command.arg(name);
                }
            }
        }
        let mut c = self.lease();
        let values: Vec<Option<Vec<u8>>> =
            command
                .query_async(&mut c)
                .await
                .map_err(|source| CatalogError::RedisContext {
                    context: if names.is_some() {
                        "could not get rooms by names"
                    } else {
                        "could not get rooms"
                    },
                    source,
                })?;
        values
            .into_iter()
            .flatten()
            .map(|v| self.decode(&v))
            .collect()
    }
    pub async fn store_participant(
        &self,
        name: &str,
        participant: &WireValue<pb::ParticipantInfo>,
    ) -> Result<(), CatalogError> {
        let raw = participant.encode();
        if raw.len() > self.max_bytes {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let mut c = self.lease();
        let _: usize = redis::cmd("HSET")
            .arg(format!("room_participants:{name}"))
            .arg(&participant.message.identity)
            .arg(raw)
            .query_async(&mut c)
            .await?;
        Ok(())
    }
    pub async fn has_participant(
        &self,
        name: &str,
        identity: &str,
    ) -> Result<bool, crate::service_bus::rpc::RpcError> {
        // Source `RedisStore.HasParticipant` is `LoadParticipant` with the not-found error
        // screened (`redisstore.go:339-342`), so the stored bytes are decoded here. A row that does
        // not parse fails the pre-check with the decode error rather than falling through to the
        // participant hop, where no subscriber exists and the RPC would time out as unavailable.
        match self.load_participant(name, identity).await {
            Ok(_) => Ok(true),
            Err(CatalogError::ParticipantNotFound) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    pub async fn load_participant(
        &self,
        name: &str,
        identity: &str,
    ) -> Result<WireValue<pb::ParticipantInfo>, CatalogError> {
        let mut c = self.lease();
        let raw: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(format!("room_participants:{name}"))
            .arg(identity)
            .query_async(&mut c)
            .await?;
        self.decode(&raw.ok_or_else(|| CatalogError::ParticipantNotFound)?)
    }
    pub async fn list_participants(
        &self,
        name: &str,
    ) -> Result<Vec<WireValue<pb::ParticipantInfo>>, CatalogError> {
        let mut c = self.lease();
        let values: Vec<Vec<u8>> = redis::cmd("HVALS")
            .arg(format!("room_participants:{name}"))
            .query_async(&mut c)
            .await?;
        values.into_iter().map(|v| self.decode(&v)).collect()
    }
    pub async fn delete_participant(&self, name: &str, identity: &str) -> Result<(), CatalogError> {
        let mut c = self.lease();
        let _: usize = redis::cmd("HDEL")
            .arg(format!("room_participants:{name}"))
            .arg(identity)
            .query_async(&mut c)
            .await?;
        Ok(())
    }
    /// Read-only same-generation ownership fence before exposing owner RPC
    /// topics. The later original per-key CAS still checks the actual bytes,
    /// revision and assignment again; these reads are not a cross-key snapshot.
    pub(super) async fn owns_generation(
        &self,
        name: &str,
        sid: &str,
        owner: &str,
    ) -> Result<bool, CatalogError> {
        let stored = self.load_public_room(name).await?;
        if stored.sid != sid {
            return Ok(false);
        }
        let mut connection = self.lease();
        let assigned: Option<String> = redis::cmd("HGET")
            .arg("room_node_map")
            .arg(name)
            .query_async(&mut connection)
            .await?;
        Ok(assigned.as_deref() == Some(owner))
    }

    /// Reconcile the cached owner projection with source per-key write granularity.
    /// Room SID/bytes and participant inventory each have a single-key CAS; no
    /// cross-slot atomic snapshot or multi-key Redis transaction is assumed.
    ///
    /// `first_snapshot` marks the generation's initial projection, which carries no change
    /// since the room was reserved. It fences the owner and commits participant rows while
    /// leaving the room field exactly as stored; see the branch below.
    pub async fn reconcile_generation(
        &self,
        projection: &rtc_core::events::RoomProjection,
        owner: &str,
        first_snapshot: bool,
        is_current: impl Fn() -> bool,
        prepare_cache: impl FnOnce(&CachedParticipantIds) -> Option<Vec<String>>,
    ) -> Result<bool, CatalogError> {
        let name = &projection.room.name.0;
        let mut c = self.lease();
        let raw: Option<Vec<u8>> = redis::cmd("HGET")
            .arg("rooms")
            .arg(name)
            .query_async(&mut c)
            .await?;
        let observed: CachedParticipantRows = redis::cmd("HGETALL")
            .arg(format!("room_participants:{name}"))
            .query_async(&mut c)
            .await?;
        if observed.values().any(|v| v.len() > self.max_bytes) {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let raw = raw.ok_or(CatalogError::NotFound)?;
        let current: WireValue<pb::Room> = self.decode(&raw)?;
        if current.message.sid != projection.room.sid.0 {
            return Ok(false);
        }
        // Independent read of the co-located fence hash: the CAS below re-checks the
        // room bytes and clock, and a lost race only costs a retry of this reconciliation. A
        // room with no fence field yet is at the origin, like a freshly created one.
        let expected: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(ROOM_VERSIONS_KEY)
            .arg(name)
            .query_async(&mut c)
            .await?;
        let stored_version = expected
            .as_deref()
            .and_then(|raw| parse_fence_value(&current.message.sid, raw))
            .unwrap_or_default();
        if stored_version > projection.room.version {
            return Err(CatalogError::ReconcileConflict);
        }
        // Upstream persists a room only when the object changes: `NewProtoProxy` seeds its
        // cache from the repaired object without notifying (`protoproxy.go:55`) and
        // `notifyChanged` fires on a computed difference (`protoproxy.go:123-134`), so the
        // defaults a restored record was missing reach Redis through
        // `OnRoomUpdated -> StoreRoom` (`roommanager.go:714-718`) at the first real room
        // change, not when the generation starts. `Ledger::reserve` stamps revision 1 with the
        // object as constructed and only bumps it when the projection differs, so this is
        // exactly that seeding snapshot: fence the generation and commit participant rows, but
        // keep the stored room bytes so a `ListRooms` reader (`roomservice.go:110-129`) of the
        // untouched record sees what the record holds. The fence keeps its stored value for the
        // same reason: this generation has changed nothing yet.
        let version = if first_snapshot {
            None
        } else {
            Some(fence_value(&current.message.sid, projection.room.version))
        };
        let updated = if first_snapshot {
            raw.clone()
        } else {
            let mut updated = convert::room_info_to_proto(&projection.room);
            updated.turn_password = current.message.turn_password.clone();
            current.with_message(updated).encode()
        };
        if updated.len() > self.max_bytes {
            return Err(CatalogError::Size(self.max_bytes));
        }
        let mut rows = Vec::with_capacity(projection.participants.len());
        for participant in &projection.participants {
            let row =
                WireValue::from_message(convert::participant_info_to_proto(participant)).encode();
            if row.len() > self.max_bytes {
                return Err(CatalogError::Size(self.max_bytes));
            }
            rows.push((participant.identity.0.clone(), row));
        }
        if !is_current() {
            return Err(CatalogError::ReconcileConflict);
        }
        let observed_ids = observed
            .iter()
            .filter_map(|(identity, raw)| {
                let identity = std::str::from_utf8(identity).ok()?.to_owned();
                let sid = self.decode::<pb::ParticipantInfo>(raw).ok()?.message.sid;
                Some((identity, sid))
            })
            .collect();
        let retired = prepare_cache(&observed_ids).ok_or(CatalogError::ReconcileConflict)?;
        Self::commit_projection(
            &mut c,
            ProjectionTarget {
                name,
                owner,
                raw: &raw,
                expected: expected.as_deref(),
            },
            &updated,
            version.as_deref(),
            &observed,
            &retired,
            &rows,
        )
        .await
    }
    /// The full observed hash is a CAS token too. A newer inline participant
    /// insert/update/delete after local revision validation cannot be erased.
    ///
    /// `version` is the fence to store beside the room value; `None` keeps the one
    /// already stored.
    async fn commit_projection(
        c: &mut ManagedLease<'_>,
        target: ProjectionTarget<'_>,
        updated: &[u8],
        version: Option<&str>,
        observed: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        retired: &[String],
        rows: &[ParticipantRow],
    ) -> Result<bool, CatalogError> {
        let ProjectionTarget {
            name,
            owner,
            raw,
            expected,
        } = target;
        // Ownership is a router hash read, not a cross-slot transaction. The
        // upstream cache writes are ordinary per-key operations. Keep the CAS
        // only at each native key's boundary and let reconciliation retry after
        // a concurrent owner/projection update.
        let assigned: Option<String> = redis::cmd("HGET")
            .arg("room_node_map")
            .arg(name)
            .query_async(c)
            .await?;
        if assigned.as_deref() != Some(owner) {
            return Ok(false);
        }
        // `None` is the `first_snapshot` case: the room value is rewritten with the
        // bytes that were stored (still a real CAS, so a concurrent writer is
        // detected) and the fence stays exactly as stored too.
        if !Self::replace_room(c, name, raw, updated, version, expected).await? {
            return Err(CatalogError::ReconcileConflict);
        }
        // A rehydrated actor does not own participant rows from the former
        // process. Go keeps those rows visible through the cached APIs until
        // the identity is updated by a session or the room is deleted.
        const SCRIPT: &str = r"
            local count = tonumber(ARGV[1])
            if #redis.call('HGETALL', KEYS[1]) ~= count * 2 then return 0 end
            for i = 2, 1 + count * 2, 2 do
                if redis.call('HGET', KEYS[1], ARGV[i]) ~= ARGV[i + 1] then return 0 end
            end
            local removed = 2 + count * 2
            local stored = removed + tonumber(ARGV[removed]) + 1
            for i = removed + 1, stored - 1 do
                redis.call('HDEL', KEYS[1], ARGV[i])
            end
            for i = stored + 1, #ARGV, 2 do
                redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
            end
            return 1
        ";
        let mut command = redis::cmd("EVAL");
        command
            .arg(SCRIPT)
            .arg(1)
            .arg(format!("room_participants:{name}"))
            .arg(observed.len());
        for (identity, row) in observed {
            command.arg(identity).arg(row);
        }
        command.arg(retired.len()).arg(retired).arg(rows.len());
        for (identity, row) in rows {
            command.arg(identity).arg(row);
        }
        let changed: i64 = command.query_async(c).await?;
        if changed != 1 {
            return Err(CatalogError::ReconcileConflict);
        }
        let assigned: Option<String> = redis::cmd("HGET")
            .arg("room_node_map")
            .arg(name)
            .query_async(c)
            .await?;
        Ok(assigned.as_deref() == Some(owner))
    }
    async fn clear_participant_cache(&self, name: &str) -> Result<(), CatalogError> {
        let mut connection = self.lease();
        let _: usize = redis::cmd("DEL")
            .arg(format!("room_participants:{name}"))
            .query_async(&mut connection)
            .await?;
        Ok(())
    }
    /// Byte-level CAS of the room value, optionally carrying its reconcile fence in
    /// the same script. `{rooms}:versions` shares the `rooms` slot, so both writes
    /// stay one cluster-legal command; an empty fence leaves that field untouched.
    async fn replace_room(
        c: &mut ManagedLease<'_>,
        name: &str,
        raw: &[u8],
        updated: &[u8],
        version: Option<&str>,
        expected: Option<&[u8]>,
    ) -> Result<bool, CatalogError> {
        // A newer projection can advance the clock without changing any public room bytes.
        const SCRIPT: &str = r"
            if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
            local prior = redis.call('HGET', KEYS[2], ARGV[1])
            if ARGV[5] == '0' then
                if prior then return 0 end
            elseif prior ~= ARGV[6] then return 0 end
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
            if ARGV[4] ~= '' then redis.call('HSET', KEYS[2], ARGV[1], ARGV[4]) end
            return 1";
        let changed: i64 = redis::cmd("EVAL")
            .arg(SCRIPT)
            .arg(2)
            .arg("rooms")
            .arg(ROOM_VERSIONS_KEY)
            .arg(name)
            .arg(raw)
            .arg(updated)
            .arg(version.unwrap_or(""))
            .arg(u8::from(expected.is_some()))
            .arg(expected.unwrap_or_default())
            .query_async(c)
            .await?;
        Ok(changed == 1)
    }
    /// Retry byte-level contention only while the exact SID and assignment remain
    /// ours. A projection from this same actor is not a generation replacement.
    pub async fn publish_owner_room(
        &self,
        room: &pb::Room,
        owner: &str,
    ) -> Result<(), crate::service_bus::rpc::RpcError> {
        self.publish_owner_fields(room, owner, None).await
    }
    /// A real room change is what carries the owner's whole object into the record.
    /// `fence` is the owner's ordering clock for that change: it moves
    /// `{rooms}:versions`, never the room value.
    pub async fn publish_owner_change(
        &self,
        room: &pb::Room,
        owner: &str,
        fence: rtc_core::model::TimedVersion,
    ) -> Result<(), crate::service_bus::rpc::RpcError> {
        self.publish_owner_fields(room, owner, Some(fence)).await
    }
    async fn publish_owner_fields(
        &self,
        room: &pb::Room,
        owner: &str,
        fence: Option<rtc_core::model::TimedVersion>,
    ) -> Result<(), crate::service_bus::rpc::RpcError> {
        use crate::service_bus::rpc::RpcError;
        let mut c = self.lease();
        for _attempt in 0..32 {
            let raw: Option<Vec<u8>> = redis::cmd("HGET")
                .arg("rooms")
                .arg(&room.name)
                .query_async(&mut c)
                .await
                .map_err(|e| RpcError::new("unknown", e.to_string()))?;
            let raw = raw.ok_or_else(|| RpcError::from(CatalogError::NotFound))?;
            let current: WireValue<pb::Room> = self.decode(&raw).map_err(RpcError::from)?;
            if current.message.sid != room.sid {
                return Err(RpcError::new(
                    "failed_precondition",
                    "shared room generation does not match local owner",
                ));
            }
            let assigned: Option<String> = redis::cmd("HGET")
                .arg("room_node_map")
                .arg(&room.name)
                .query_async(&mut c)
                .await
                .map_err(|e| RpcError::new("unknown", e.to_string()))?;
            if assigned.as_deref() != Some(owner) {
                return Err(RpcError::new(
                    "aborted",
                    "room assignment changed during catalog publication",
                ));
            }
            // Upstream writes one whole object per durable value: `StoreRoom` marshals the
            // `Room` it was handed into a single `HSET` (`redisstore.go:127-140`), and all three
            // call sites pass a complete object (`roomallocator.go:129`, `roommanager.go:601`,
            // `roommanager.go:715`). A reader on another node may therefore lag the owner, but it
            // never pairs fields from two objects. The owner's own newer object moves the field;
            // an older publication keeps the stored bytes, and a retried CreateRoom snapshot only
            // fences the generation whose policy the allocator already stored. Unknown wire fields
            // survive either way through the overlay. A publication that does move the record is
            // the one that also moves the fence in `{rooms}:versions`, in the same script.
            let expected: Option<Vec<u8>> = redis::cmd("HGET")
                .arg(ROOM_VERSIONS_KEY)
                .arg(&room.name)
                .query_async(&mut c)
                .await
                .map_err(|e| RpcError::new("unknown", e.to_string()))?;
            let stored_version = expected
                .as_deref()
                .and_then(|raw| parse_fence_value(&current.message.sid, raw))
                .unwrap_or_default();
            let (next, version) = match fence {
                Some(fence) if fence >= stored_version => {
                    let mut next = room.clone();
                    // Field 13 is not this record's to write: the fence travels in
                    // `{rooms}:versions`, so a Go `ListRooms` never sees it.
                    next.version = None;
                    (next, Some(fence_value(&room.sid, fence)))
                }
                _ => (current.message.clone(), None),
            };
            let updated = current.with_message(next).encode();
            if updated.len() > self.max_bytes {
                return Err(RpcError::from(CatalogError::Size(self.max_bytes)));
            }
            if Self::replace_room(
                &mut c,
                &room.name,
                &raw,
                &updated,
                version.as_deref(),
                expected.as_deref(),
            )
            .await
            .map_err(RpcError::from)?
            {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
        Err(RpcError::new(
            "aborted",
            "room catalog publication contention exceeded retry budget",
        ))
    }
    pub async fn finish_generation(
        &self,
        name: &str,
        sid: &str,
        owner: &str,
    ) -> Result<bool, CatalogError> {
        let mut c = self.lease();
        for _attempt in 0..32 {
            let raw: Option<Vec<u8>> = redis::cmd("HGET")
                .arg("rooms")
                .arg(name)
                .query_async(&mut c)
                .await?;
            let Some(raw) = raw else {
                return Ok(false);
            };
            let current: WireValue<pb::Room> = self.decode(&raw)?;
            if current.message.sid != sid {
                return Ok(false);
            }
            match self
                .finish_observed_generation(&mut c, name, &raw, owner)
                .await
            {
                Ok(removed) => return Ok(removed),
                // Losing the compare-and-delete to a store of the same generation is byte-level
                // contention, not a foreign owner: re-read and delete the moved value. Giving up
                // on the first loss leaves the finished room in `rooms`, and the reconciliation
                // pump treats the error as a routing-authority failure that refuses every
                // CreateRoom until it retries.
                Err(CatalogError::ReconcileConflict) => {
                    tokio::task::yield_now().await;
                }
                Err(other) => return Err(other),
            }
        }
        Err(CatalogError::ReconcileConflict)
    }
    async fn finish_observed_generation(
        &self,
        c: &mut ManagedLease<'_>,
        name: &str,
        raw: &[u8],
        owner: &str,
    ) -> Result<bool, CatalogError> {
        let assigned: Option<String> = redis::cmd("HGET")
            .arg("room_node_map")
            .arg(name)
            .query_async(c)
            .await?;
        if assigned.as_deref() != Some(owner) {
            return Ok(false);
        }
        #[cfg(test)]
        let gate = self
            .finish_cas_gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        #[cfg(test)]
        if let Some(gate) = gate {
            gate.entered.notify_one();
            let permit = gate
                .release
                .acquire()
                .await
                .map_err(|_| CatalogError::Invalid("finish barrier closed".into()))?;
            permit.forget();
        }
        const REMOVE_ROOM: &str = "if redis.call('HGET',KEYS[1],ARGV[1])~=ARGV[2] then return 0 end; redis.call('HDEL',KEYS[1],ARGV[1]); redis.call('HDEL',KEYS[2],ARGV[1]); return 1";
        let removed: i64 = redis::cmd("EVAL")
            .arg(REMOVE_ROOM)
            .arg(2)
            .arg("rooms")
            .arg(ROOM_VERSIONS_KEY)
            .arg(name)
            .arg(raw)
            .query_async(c)
            .await?;
        if removed != 1 {
            return Err(CatalogError::ReconcileConflict);
        }
        // Fixed RedisStore.DeleteRoom is a normal pipeline of original key
        // commands. Recheck a replacement between individual key retirements;
        // do not invent a multi-key transaction RedisCluster cannot execute.
        for key in [
            "room_internal".to_owned(),
            format!("room_participants:{name}"),
            format!("{AGENT_DISPATCH_PREFIX}{name}"),
            format!("{AGENT_JOB_PREFIX}{name}"),
        ] {
            let replacement: bool = redis::cmd("HEXISTS")
                .arg("rooms")
                .arg(name)
                .query_async(c)
                .await?;
            let assigned: Option<String> = redis::cmd("HGET")
                .arg("room_node_map")
                .arg(name)
                .query_async(c)
                .await?;
            if replacement || assigned.as_deref() != Some(owner) {
                return Ok(false);
            }
            // `room_internal` is shared by every room, so only
            // this room's field retires; the rest are one key per room.
            let _: usize = if key == "room_internal" {
                redis::cmd("HDEL")
                    .arg(&key)
                    .arg(name)
                    .query_async(c)
                    .await?
            } else {
                redis::cmd("DEL").arg(&key).query_async(c).await?
            };
        }
        const REMOVE_MAPPING: &str = "if redis.call('HGET',KEYS[1],ARGV[1])~=ARGV[2] then return 0 end; redis.call('HDEL',KEYS[1],ARGV[1]); return 1";
        let _: usize = redis::cmd("EVAL")
            .arg(REMOVE_MAPPING)
            .arg(1)
            .arg("room_node_map")
            .arg(name)
            .arg(owner)
            .query_async(c)
            .await?;
        Ok(true)
    }
}
/// Adapter-owned strategy selected from native configuration; callers must not
/// silently substitute an unsupported strategy. All candidates supplied here
/// are actual SERVING and fresh NodeMap entries, never invented local defaults.
pub trait NodeSelector: Send + Sync {
    fn select(&self, candidates: &[pb::Node]) -> Result<String, CatalogError>;
    fn at_capacity(&self, node: &pb::Node) -> bool;
}
/// `roomallocator.go:214-221` `applyDefaultRoomInternalConfig`: the two internal
/// fields that carry the server's room defaults, and nothing else. Go mutates the
/// record in place because both of its callers reach it with a fresh message — the
/// create branch through `applyDefaultRoomConfig` (`:201-212`) and the repair
/// branch directly (`:89-93`).
///
/// The pair is written even when the config disables it, matching Go's
/// unconditional `internal.PlayoutDelay = &livekit.PlayoutDelay{..}` against the
/// value-typed `PlayoutDelayConfig` (`config.go:278-282`); `is_some()` is the Rust
/// spelling of `Enabled` because `normalize.rs:703-708` collapses a disabled
/// configured pair to `None`.
fn apply_default_room_internal_config(internal: &mut pb::RoomInternal, policy: &RoomDefaults) {
    internal.playout_delay = Some(pb::PlayoutDelay {
        enabled: policy.playout_delay.is_some(),
        min: policy.playout_delay.map(|p| p.0).unwrap_or(0),
        max: policy.playout_delay.map(|p| p.1).unwrap_or(0),
    });
    internal.sync_streams = policy.sync_streams;
}

pub struct RoomAllocator {
    pub catalog: Arc<RoomCatalog>,
    pub registry: Arc<RedisRegistry>,
    pub config: Arc<ServerConfig>,
    pub selector: Arc<dyn NodeSelector>,
}
impl RoomAllocator {
    pub async fn create_for_owner(
        &self,
        request: pb::CreateRoomRequest,
        node: &str,
    ) -> Result<(SharedRoom, pb::CreateRoomRequest, bool), crate::service_bus::rpc::RpcError> {
        self.create_for_owner_wire(request, node, None).await
    }

    pub(super) async fn create_for_owner_wire(
        &self,
        request: pb::CreateRoomRequest,
        node: &str,
        create_wire: Option<&crate::sip::wire::PreservedMessage>,
    ) -> Result<(SharedRoom, pb::CreateRoomRequest, bool), crate::service_bus::rpc::RpcError> {
        use crate::service_bus::rpc::RpcError;
        let lock = self
            .registry
            .scoped_lock(&request.name)
            .await
            .map_err(CatalogError::from)?;
        let result = async {
            match self.registry.get_node_for_room(&request.name).await {
                Ok(actual) if actual.message.id != node => {
                    return Err(RpcError::new(
                        "failed_precondition",
                        "room is assigned to another node",
                    ));
                }
                Ok(_) => {}
                Err(RegistryError::NotFound) => self
                    .registry
                    .set_node_for_room(&request.name, node)
                    .await
                    .map_err(|e| RpcError::new("unknown", e.to_string()))?,
                Err(e) => return Err(RpcError::new("unknown", e.to_string())),
            }
            self.create_locked(request, create_wire).await.map_err(RpcError::from)
        }
        .await;
        if lock.release().await.is_err() {
            tracing::warn!("room creation unlock failed");
        }
        result
    }
    pub async fn create(
        &self,
        req: pb::CreateRoomRequest,
    ) -> Result<(SharedRoom, pb::CreateRoomRequest), CatalogError> {
        let lock = self.registry.scoped_lock(&req.name).await?;
        let result = self.create_locked(req, None).await;
        if lock.release().await.is_err() {
            tracing::warn!("room creation unlock failed");
        }
        result.map(|(room, effective, _created)| (room, effective))
    }
    async fn create_locked(
        &self,
        mut req: pb::CreateRoomRequest,
        create_wire: Option<&crate::sip::wire::PreservedMessage>,
    ) -> Result<(SharedRoom, pb::CreateRoomRequest, bool), CatalogError> {
        let (mut shared, created) = match self.catalog.load(&req.name).await {
            Ok(v) => (v, false),
            Err(CatalogError::NotFound) => {
                let now = rtc_core::util::unix_ms();
                let policy = &self.config.room;
                let mut internal = pb::RoomInternal::default();
                apply_default_room_internal_config(&mut internal, policy);
                (
                    SharedRoom {
                        room: WireValue::from_message(pb::Room {
                            sid: rtc_core::ids::new_sid("RM_"),
                            name: req.name.clone(),
                            creation_time: now / 1000,
                            creation_time_ms: now,
                            turn_password: random_secret(),
                            empty_timeout: policy.empty_timeout.as_secs() as u32,
                            departure_timeout: policy.departure_timeout.as_secs() as u32,
                            max_participants: policy.max_participants,
                            enabled_codecs: policy
                                .enabled_codecs
                                .iter()
                                .map(convert::codec_spec_to_proto)
                                .collect(),
                            ..Default::default()
                        }),
                        internal: Some(WireValue::from_message(internal)),
                        // A reserved room has no ordering yet: `roomallocator.go:74-92`
                        // builds its `livekit.Room` without a Version, and `store` keeps
                        // the fence hash free of this name to match.
                        version: None,
                    },
                    true,
                )
            }
            Err(e) => return Err(e),
        };
        let mut replace_agents = !req.agents.is_empty();
        if !req.room_preset.is_empty() {
            let preset = self
                .config
                .room
                .presets
                .get(&req.room_preset)
                .ok_or_else(|| CatalogError::PresetUnknown)?
                .as_ref()
                .ok_or(CatalogError::PresetNil)?;
            apply_preset(&mut req, preset);
            // Go materializes an empty agent slice even for an empty preset.
            replace_agents = true;
        }
        if let Some(egress) = req.egress.as_ref()
            && let Err(reason) = crate::workers::auto_egress_policy::validate_room_egress(egress)
        {
            return Err(CatalogError::EgressShape(reason));
        }
        let room = &mut shared.room.message;
        if req.empty_timeout > 0 {
            room.empty_timeout = req.empty_timeout;
        }
        if req.departure_timeout > 0 {
            room.departure_timeout = req.departure_timeout;
        }
        if req.max_participants > 0 {
            room.max_participants = req.max_participants;
        }
        if !req.metadata.is_empty() {
            room.metadata = req.metadata.clone();
        }
        let internal = shared.internal.get_or_insert_with(|| {
            // roomallocator.go:89-93: a stored room can lack its internal record,
            // for example after a delete races a store, and the defaults are then
            // synthesised rather than left empty — so a room whose Redis
            // `room_internal` field was dropped still gets the configured playout
            // delay and sync-streams on the next create. A field that exists but
            // decodes to an empty message is *not* this case: `redisstore.go:186-191`
            // only leaves the pointer nil on a hash miss.
            let mut filled = pb::RoomInternal::default();
            apply_default_room_internal_config(&mut filled, &self.config.room);
            WireValue::from_message(filled)
        });
        apply_internal_options(internal, &req, replace_agents, create_wire);
        if shared.room.message.creation_time == 0 {
            let now = rtc_core::util::unix_ms();
            shared.room.message.creation_time = now / 1000;
            shared.room.message.creation_time_ms = now;
        }
        // The allocator lock serializes same-name creates. A fresh catalog
        // SID must never expose orphaned participant rows from an older SID.
        if created {
            self.catalog.clear_participant_cache(&req.name).await?;
        }
        self.catalog.store(&shared).await?;
        Ok((shared, req, created))
    }
    pub async fn select_owner(&self, name: &str, explicit: &str) -> Result<String, CatalogError> {
        // A Redis lookup can outlast the remainder of the heartbeat window.
        // Like SelectRoomNode, check freshness only after the lookup completes.
        let stale = match self.registry.get_node_for_room(name).await {
            Ok(existing) if node_available(&existing.message, now_unix()) => {
                if self.selector.at_capacity(&existing.message) {
                    return Err(CatalogError::Invalid(
                        "reached configured limit for node".into(),
                    ));
                }
                return Ok(existing.message.id);
            }
            Ok(existing) => Some(existing.message.id),
            Err(RegistryError::NotFound) => None,
            Err(e) => return Err(e.into()),
        };
        let id = if explicit.is_empty() {
            let available: Vec<_> = self
                .registry
                .list_nodes()
                .await?
                .into_iter()
                .map(|v| v.message)
                .filter(|n| {
                    node_available(n, now_unix()) && n.state == pb::NodeState::Serving as i32
                })
                .collect();
            self.selector.select(&available)?
        } else {
            // Once reuse fails, Go writes the requested node directly without
            // a second lookup or a SERVING check on the explicit target.
            explicit.to_owned()
        };
        // SelectRoomNode logs the chosen owner before attempting the Redis write.
        tracing::info!(room = name, selectedNodeID = id.as_str(), "selected node for room");
        self.registry.set_node_for_room(name, &id).await?;
        if !explicit.is_empty()
            && let Some(previous) = stale.filter(|previous| previous != &id)
        {
            tracing::debug!(
                room = name,
                previous = previous.as_str(),
                pinned = explicit,
                "explicit create pin overrides an existing stale room assignment"
            );
        }
        Ok(id)
    }
}
fn apply_internal_options(
    internal: &mut WireValue<pb::RoomInternal>,
    req: &pb::CreateRoomRequest,
    replace_agents: bool,
    create_wire: Option<&crate::sip::wire::PreservedMessage>,
) {
    if let Some(egress) = &req.egress {
        let extensions = create_wire.and_then(|wire| wire.nested("egress"));
        replace_recording_legs(internal, egress, extensions.as_ref());
    }
    if replace_agents {
        // Go assigns the whole list. Unknown fields follow the incoming
        // dispatch, never the prior occupant of the same list index.
        let agents = create_wire.map(|wire| wire.repeated("agents")).unwrap_or_default();
        internal.wire.replace_repeated("agent_dispatches", agents);
        internal.message.agent_dispatches = req.agents.clone();
    }
    if req.min_playout_delay > 0 || req.max_playout_delay > 0 {
        // The allocator builds a fresh message from the two scalar limits.
        internal.wire.replace_nested("playout_delay", None);
        internal.message.playout_delay = Some(pb::PlayoutDelay {
            enabled: true,
            min: req.min_playout_delay,
            max: req.max_playout_delay,
        });
    }
    if req.sync_streams {
        internal.message.sync_streams = true;
    }
}

/// Go replaces each supplied recording config wholesale. Overlaying only
/// its known fields would inherit unknown options from the previous job.
fn replace_recording_legs(
    internal: &mut WireValue<pb::RoomInternal>,
    egress: &pb::RoomEgress,
    extensions: Option<&crate::sip::wire::PreservedMessage>,
) {
    if egress.participant.is_none() && egress.participant_egress.is_none()
        && egress.tracks.is_none() && egress.track_egress.is_none()
    {
        return;
    }
    let mut replace = |field: &str, target: &str, sibling: &str| {
        let child = extensions.and_then(|config| config.nested(field));
        internal.wire.replace_nested(target, child.as_ref());
        internal.wire.replace_nested(sibling, None);
    };
    if egress.participant.is_some() || egress.participant_egress.is_some() {
        if egress.participant.is_some() {
            replace("participant", "participant_egress", "participant_egress_config");
        } else {
            replace("participant_egress", "participant_egress_config", "participant_egress");
        }
        internal.message.participant_egress = egress.participant.clone();
        internal.message.participant_egress_config = egress.participant_egress.clone();
    }
    if egress.tracks.is_some() || egress.track_egress.is_some() {
        if egress.tracks.is_some() {
            replace("tracks", "track_egress", "track_egress_config");
        } else {
            replace("track_egress", "track_egress_config", "track_egress");
        }
        internal.message.track_egress = egress.tracks.clone();
        internal.message.track_egress_config = egress.track_egress.clone();
    }
}

#[test]
fn owner_replaces_dispatch_and_delay_extensions_without_changing_recording() {
    // Field 500 was set on the old track, playout delay and first agent.
    let mut stored = WireValue::<pb::RoomInternal>::decode(&[
        0x0a, 3, 0xa0, 0x1f, 1,
        0x1a, 3, 0xa0, 0x1f, 1,
        0x2a, 3, 0xa0, 0x1f, 1,
    ]).unwrap();
    // CreateRoomRequest.agents (14) has an extension on the second entry only.
    let request = WireValue::<pb::CreateRoomRequest>::decode(&[
        0x38, 30, 0x72, 0, 0x72, 3, 0xa0, 0x1f, 2,
    ]).unwrap();
    assert!(request.message.egress.is_none());
    let forwarded = super::needs_create_wire(&request.message).then_some(&request.wire);
    apply_internal_options(&mut stored, &request.message, true, forwarded);
    let saved = WireValue::<pb::RoomInternal>::decode(&stored.encode()).unwrap();
    let agents = saved.wire.repeated("agent_dispatches");
    assert_eq!(agents.len(), 2);
    assert!(agents[0].unknown_wire().is_empty());
    assert_eq!(agents[1].unknown_wire(), &[0xa0, 0x1f, 2]);
    assert_eq!(saved.message.playout_delay.unwrap().min, 30);
    assert!(!saved.wire.nested("playout_delay").unwrap().has_unknown());
    assert_eq!(saved.wire.nested("track_egress").unwrap().unknown_wire(), &[0xa0, 0x1f, 1]);
}

#[test]
fn auto_egress_replacement_drops_old_extensions_only_on_the_replaced_leg() {
    let mut stored = WireValue::from_message(pb::RoomInternal {
        track_egress: Some(pb::AutoTrackEgress::default()),
        participant_egress: Some(pb::AutoParticipantEgress::default()),
        ..Default::default()
    });
    let old = [0xa0, 0x1f, 1]; // field 500
    let new = [0xa0, 0x1f, 2];
    let track = WireValue::<pb::AutoTrackEgress>::decode(&old).unwrap();
    let participant = WireValue::<pb::AutoParticipantEgress>::decode(&old).unwrap();
    stored.wire.replace_nested("track_egress", Some(&track.wire));
    stored.wire.replace_nested("participant_egress", Some(&participant.wire));
    let next = WireValue::<pb::AutoTrackEgress>::decode(&new).unwrap();
    let mut config = WireValue::from_message(pb::RoomEgress {
        tracks: Some(next.message),
        ..Default::default()
    });
    config.wire.replace_nested("tracks", Some(&next.wire));
    let mut request = WireValue::from_message(pb::CreateRoomRequest::default());
    request.wire.replace_nested("egress", Some(&config.wire));
    let extensions = crate::workers::auto_egress_policy::create_egress_extensions(
        &request.wire.encode_to_vec(),
    );
    replace_recording_legs(&mut stored, &config.message, extensions.as_ref());
    let fields = |value: &WireValue<pb::RoomInternal>, name| {
        WireValue::<pb::RoomInternal>::decode(&value.encode()).unwrap()
            .wire.nested(name).unwrap().encode_to_vec()
    };
    assert_eq!(fields(&stored, "track_egress"), new);
    assert_eq!(fields(&stored, "participant_egress"), old);
    replace_recording_legs(&mut stored, &config.message, None);
    assert!(fields(&stored, "track_egress").is_empty());
    assert_eq!(fields(&stored, "participant_egress"), old);
}

// Match applyNamedRoomConfiguration: an explicit egress (even empty)
// replaces the entire preset. Keep the original protobuf through validation
// and storage, without round-tripping credentials or v2 sources through core.
fn apply_preset(req: &mut pb::CreateRoomRequest, c: &RoomConfig) {
    if req.egress.is_none() {
        req.egress = c
            .automatic_recording
            .as_ref()
            .map(crate::workers::auto_egress_policy::room_egress_out);
    }
    if req.empty_timeout == 0 {
        req.empty_timeout = c.empty_timeout_s.unwrap_or(0);
    }
    if req.departure_timeout == 0 {
        req.departure_timeout = c.departure_timeout_s.unwrap_or(0);
    }
    if req.max_participants == 0 {
        req.max_participants = c.max_participants.unwrap_or(0);
    }
    if req.metadata.is_empty() {
        req.metadata = c.metadata.clone().unwrap_or_default();
    }
    if req.min_playout_delay == 0 {
        req.min_playout_delay = c.min_playout_delay.unwrap_or(0);
    }
    if req.max_playout_delay == 0 {
        req.max_playout_delay = c.max_playout_delay.unwrap_or(0);
    }
    req.sync_streams |= c.sync_streams.unwrap_or(false);
    if req.agents.is_empty()
        && let Some(agents) = &c.agent_dispatches
    {
        req.agents = agents
            .iter()
            .map(|a| pb::RoomAgentDispatch {
                agent_name: a.agent_name.clone(),
                metadata: a.metadata.clone(),
                restart_policy: a.restart_policy,
                deployment: a.deployment.clone(),
                attributes: a.attributes.clone().into_iter().collect(),
                thread_id: a.thread_id.clone(),
                thread_session_channel: a.thread_session_channel,
            })
            .collect();
    }
}

#[test]
fn preset_inherits_egress_only_when_the_whole_field_is_absent() {
    let egress = pb::RoomEgress {
        tracks: Some(pb::AutoTrackEgress::default()),
        ..Default::default()
    };
    let preset = RoomConfig {
        automatic_recording: Some(crate::workers::auto_egress_policy::room_egress_in(&egress)),
        empty_timeout_s: Some(45),
        metadata: Some("preset".into()),
        ..Default::default()
    };
    let mut req = pb::CreateRoomRequest {
        egress: Some(pb::RoomEgress::default()),
        metadata: "caller".into(),
        ..Default::default()
    };
    apply_preset(&mut req, &preset);
    assert_eq!(req.egress, Some(pb::RoomEgress::default()));
    assert_eq!(req.metadata, "caller");
    assert_eq!(req.empty_timeout, 45);
    req.egress = None;
    apply_preset(&mut req, &preset);
    assert_eq!(req.egress, Some(egress));
}

pub fn runtime_config(room: &SharedRoom) -> RoomConfig {
    let r = &room.room.message;
    let i = room.internal.as_ref().map(|v| &v.message);
    RoomConfig {
        tags: Default::default(),
        automatic_recording: room.internal.as_ref().and_then(|record| {
            let v = &record.message;
            if v.participant_egress.is_none()
                && v.track_egress.is_none()
                && v.participant_egress_config.is_none()
                && v.track_egress_config.is_none()
            {
                None
            } else {
                let mut policy = crate::workers::auto_egress_policy::room_egress_in(
                    &pb::RoomEgress {
                        participant: v.participant_egress.clone(),
                        tracks: v.track_egress.clone(),
                        participant_egress: v.participant_egress_config.clone(),
                        track_egress: v.track_egress_config.clone(),
                        ..Default::default()
                    },
                );
                crate::workers::auto_egress_policy::retain_launch_options(
                    &mut policy, &record.wire, true,
                );
                Some(policy)
            }
        }),
        empty_timeout_s: Some(r.empty_timeout),
        departure_timeout_s: Some(r.departure_timeout),
        max_participants: Some(r.max_participants),
        metadata: Some(r.metadata.clone()),
        min_playout_delay: i
            .and_then(|v| v.playout_delay.as_ref())
            .filter(|v| v.enabled)
            .map(|v| v.min),
        max_playout_delay: i
            .and_then(|v| v.playout_delay.as_ref())
            .filter(|v| v.enabled)
            .map(|v| v.max),
        sync_streams: i.map(|v| v.sync_streams),
        agent_dispatches: i.map(|v| {
            v.agent_dispatches
                .iter()
                .map(crate::auth::claims::room_agent_from_proto)
                .collect()
        }),
    }
}

fn random_secret() -> String {
    let mut bytes = [0u8; 32];
    rtc_core::util::fill_random(&mut bytes);
    crate::turn_auth::encode(&bytes)
}

impl From<CatalogError> for crate::service_bus::rpc::RpcError {
    fn from(error: CatalogError) -> Self {
        let code = match &error {
            CatalogError::NotFound | CatalogError::ParticipantNotFound => "not_found",
            CatalogError::PresetUnknown => "invalid_argument",
            CatalogError::EgressShape(_) => "invalid_argument",
            CatalogError::PresetNil
            | CatalogError::Registry(RegistryError::LockFailed | RegistryError::UnlockFailed) => "internal",
            // Contention is retryable and must never read as an authority failure: the
            // reconciliation pump only marks the node's routing authority failed for a
            // non-`aborted` error, which refuses every CreateRoom until it recovers.
            CatalogError::ReconcileConflict => "aborted",
            _ => "unknown",
        };
        let message = match &error {
            CatalogError::Redis(value) => redis_message(value),
            _ => error.to_string(),
        };
        Self::new(code, message)
    }
}

fn redis_message(value: &redis::RedisError) -> String {
    // A packed pipeline reports per-command errors. The aggregate only exposes
    // the first code; Go's ordinary pipeline returns the first full error.
    let server_errors = value.clone().into_server_errors();
    let (code, detail) = server_errors
        .as_deref()
        .and_then(|errors| errors.first())
        .map_or((value.code(), value.detail()), |(_, error)| {
            (Some(error.code()), error.details())
        });
    match (code, detail) {
        (Some(code), Some(detail)) if !detail.is_empty() => format!("{code} {detail}"),
        (Some(code), _) => code.to_owned(),
        _ => value.to_string(),
    }
}
#[cfg(test)]
mod default_internal_fill_tests {
    use super::*;

    /// A record that carries legs the fill must never touch, so a helper that
    /// replaces the whole message instead of the two default fields is caught here.
    fn seeded() -> pb::RoomInternal {
        pb::RoomInternal {
            track_egress: Some(pb::AutoTrackEgress {
                filepath: "kept-track".into(),
                ..Default::default()
            }),
            participant_egress_config: Some(pb::ParticipantEgressConfig {
                ..Default::default()
            }),
            agent_dispatches: vec![pb::RoomAgentDispatch {
                agent_name: "kept-agent".into(),
                ..Default::default()
            }],
            replay_enabled: true,
            export_room: true,
            tags: [("tenant".into(), "kept".into())].into_iter().collect(),
            ..Default::default()
        }
    }

    #[test]
    fn the_fill_writes_only_the_two_defaulted_fields() {
        let mut cfg = crate::test_support::config();
        cfg.room.playout_delay = Some((30, 90));
        cfg.room.sync_streams = true;
        let mut internal = seeded();
        apply_default_room_internal_config(&mut internal, &cfg.room);
        assert_eq!(
            internal.playout_delay,
            Some(pb::PlayoutDelay {
                enabled: true,
                min: 30,
                max: 90,
            })
        );
        assert!(internal.sync_streams);
        assert_eq!(
            internal.track_egress.as_ref().unwrap().filepath,
            "kept-track",
            "`applyDefaultRoomInternalConfig` (`roomallocator.go:214-221`) assigns two fields"
        );
        assert!(internal.participant_egress_config.is_some());
        assert_eq!(internal.agent_dispatches.len(), 1);
        assert!(internal.replay_enabled);
        assert!(internal.export_room);
        assert_eq!(
            internal.tags.get("tenant").map(String::as_str),
            Some("kept")
        );
    }

    #[test]
    fn a_disabled_config_still_writes_a_playout_delay_record() {
        // Go assigns the pointer unconditionally from the value-typed
        // `PlayoutDelayConfig`, so the marshalled record carries field 3 with a
        // zero length (`1a 00`) rather than omitting it.
        let mut cfg = crate::test_support::config();
        cfg.room.playout_delay = None;
        cfg.room.sync_streams = false;
        let mut internal = pb::RoomInternal::default();
        apply_default_room_internal_config(&mut internal, &cfg.room);
        assert_eq!(
            internal.playout_delay,
            Some(pb::PlayoutDelay {
                enabled: false,
                min: 0,
                max: 0,
            })
        );
        assert_eq!(
            WireValue::from_message(internal.clone()).encode(),
            vec![0x1a, 0x00]
        );
        // The record exists, so the store HSETs it; and the readers gate on
        // `enabled`, so the room behaviour stays undelayed and unsynced.
        let shared = SharedRoom {
            room: WireValue::from_message(pb::Room {
                name: "fill".into(),
                ..Default::default()
            }),
            internal: Some(WireValue::from_message(internal)),
            version: None,
        };
        let policy = runtime_config(&shared);
        assert_eq!(
            (policy.min_playout_delay, policy.max_playout_delay),
            (None, None)
        );
        assert_eq!(policy.sync_streams, Some(false));
    }

    #[test]
    fn an_enabled_zero_pair_is_enabled_where_a_bounds_test_would_not_be() {
        // `normalize.rs:703-708` keeps `enabled: true` with a zero pair, so
        // `enabled` is the presence of the pair and never `min > 0 || max > 0`.
        let mut cfg = crate::test_support::config();
        cfg.room.playout_delay = Some((0, 0));
        let mut internal = pb::RoomInternal::default();
        apply_default_room_internal_config(&mut internal, &cfg.room);
        assert_eq!(
            internal.playout_delay,
            Some(pb::PlayoutDelay {
                enabled: true,
                min: 0,
                max: 0,
            })
        );
    }
}
