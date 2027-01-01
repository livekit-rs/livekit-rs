//! Isolated concrete real-room WHIP session owner; no fabricated SDP or ICE reply.
//! Requires the explicit one-shot core/media integration in integration.json before activation.
use super::fragment::{Document, Fragment};
use rtc_core::{
    ids::{Identity, ParticipantSid, RoomKey},
    model::DisconnectReason,
    session::{
        CandidateInit, JoinParams, NamedSubscription, SessionOutput, SessionRequest, SignalEvent,
        SignalTarget,
    },
};
use rtc_runtime::{RoomManager, SessionHandle};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
#[derive(Clone, Debug)]
pub struct Answer {
    pub sid: ParticipantSid,
    pub sdp: String,
    pub ice_session_id: String,
}
#[derive(Clone, Debug)]
pub enum Failure {
    NotFound,
    RoomNotFound,
    RoomGone,
    /// Transport rejected a PATCH. PSRPC uses InvalidArgument even when
    /// the HTTP handler does not recognize the message as a 400 response.
    IcePatch(String),
    InvalidFragment,
    MidMismatch,
    CredentialMismatch,
    IceSessionMismatch { expected: String, got: String },
    NoResponse,
    Deadline,
    Internal(String),
    Remote(crate::service_bus::rpc::RpcError),
}
#[derive(Clone)]
struct Resource {
    room: RoomKey,
    identity: Identity,
    sid: ParticipantSid,
    control: mpsc::Sender<Control>,
    done: watch::Receiver<bool>,
}
enum Control {
    Trickle {
        tag: String,
        fragment: String,
        deadline: Instant,
        reply: oneshot::Sender<Result<(), Failure>>,
    },
    Restart {
        fragment: String,
        deadline: Instant,
        reply: oneshot::Sender<Result<Answer, Failure>>,
    },
    Delete {
        deadline: Instant,
        reply: oneshot::Sender<Result<(), Failure>>,
    },
}
pub(super) trait ParticipantTopics: Send + Sync {
    fn opened<'a>(
        &'a self,
        room: &'a RoomKey,
        identity: &'a Identity,
        sid: &'a ParticipantSid,
        deadline: Instant,
    ) -> futures_util::future::BoxFuture<'a, Result<(), Failure>>;
    fn closed<'a>(
        &'a self,
        room: &'a RoomKey,
        identity: &'a Identity,
        sid: &'a ParticipantSid,
    ) -> futures_util::future::BoxFuture<'a, ()>;
}
#[derive(Clone)]
pub struct WhipSessions {
    manager: RoomManager,
    resources: Arc<Mutex<HashMap<ParticipantSid, Resource>>>,
    topics_changed: Arc<Notify>,
    lifecycle: Arc<std::sync::RwLock<Option<Arc<dyn ParticipantTopics>>>>,
    admission: Arc<Mutex<()>>,
    closed: Arc<AtomicBool>,
    tasks: Arc<Mutex<tokio::task::JoinSet<()>>>,
}
impl WhipSessions {
    pub fn new(manager: RoomManager) -> Self {
        Self {
            manager,
            resources: Arc::new(Mutex::new(HashMap::new())),
            topics_changed: Arc::new(Notify::new()),
            lifecycle: Arc::new(std::sync::RwLock::new(None)),
            admission: Arc::new(Mutex::new(())),
            closed: Arc::new(AtomicBool::new(false)),
            tasks: Arc::new(Mutex::new(tokio::task::JoinSet::new())),
        }
    }
    pub(super) fn set_topics(&self, topics: Arc<dyn ParticipantTopics>) {
        *self.lifecycle.write().expect("WHIP topics lock") = Some(topics);
    }
    /// Caller has authenticated, applied room preset/config and parsed offer + synthesized tracks.
    /// Deadline comes from the actual source-mapped RPC request policy, not an invented lease.
    pub async fn create(
        &self,
        params: JoinParams,
        offer: String,
        targets: Vec<NamedSubscription>,
        deadline: Instant,
    ) -> Result<Answer, Failure> {
        // RPC/HTTP cancellation cannot drop a half-created real participant.
        // Setup and the resulting media actor stay in the service-owned task set.
        let admission = self.admission.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(Failure::RoomGone);
        }
        let (reply, result) = oneshot::channel();
        let owned = self.clone();
        self.tasks.lock().await.spawn(async move {
            let value = owned.create_inner(params, offer, targets, deadline).await;
            let _ = reply.send(value);
        });
        drop(admission);
        result.await.map_err(|_| Failure::RoomGone)?
    }
    async fn create_inner(
        &self,
        mut params: JoinParams,
        offer: String,
        targets: Vec<NamedSubscription>,
        deadline: Instant,
    ) -> Result<Answer, Failure> {
        let _admission = self.admission.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(Failure::RoomGone);
        }
        params.capabilities.one_shot = true;
        params.single_pc = true;
        params.disable_ice_lite = true;
        params.auto_subscribe = true;
        params.adaptive_stream = false;
        params.publisher_offer = None;
        let room = params.room.clone();
        let identity = params.identity.clone();
        let session = tokio::time::timeout_at(deadline.into(), self.manager.join(params))
            .await
            .map_err(|_| Failure::Deadline)?
            .map_err(|e| Failure::Internal(e.to_string()))?;
        let sid = session.participant_sid.clone();
        let (control, mut rx) = mpsc::channel(32);
        let (done_tx, done) = watch::channel(false);
        let resource = Resource {
            room: room.clone(),
            identity: identity.clone(),
            sid: sid.clone(),
            control,
            done,
        };
        let lifecycle = self.lifecycle.read().expect("WHIP topics lock").clone();
        self.resources.lock().await.insert(sid.clone(), resource);
        if let Some(topics) = &lifecycle
            && let Err(error) = topics.opened(&room, &identity, &sid, deadline).await
        {
            self.resources.lock().await.remove(&sid);
            // Admission can fail after the RPC topics have already been registered.
            topics.closed(&room, &identity, &sid).await;
            // Registration failure must release the actual participant too.
            session
                .apply(SessionRequest::Leave {
                    reason: DisconnectReason::ServerShutdown,
                })
                .await;
            return Err(error);
        }
        self.topics_changed.notify_waiters();
        let weak = Arc::downgrade(&self.resources);
        let owned_sid = sid.clone();
        let topics_changed = self.topics_changed.clone();
        let (reply, initial) = oneshot::channel();
        let mut tasks = self.tasks.lock().await;
        while tasks.try_join_next().is_some() {}
        tasks.spawn(async move {
            let mut owner = Owner {
                session,
                ice: IceDescriptions::new(&offer),
                next_id: 1,
            };
            let prepared = owner
                .session
                .apply(SessionRequest::PrepareOneShotOffer { sdp: offer, id: 0 });
            let result = match tokio::time::timeout_at(deadline.into(), prepared).await {
                Ok(true) => owner.wait_and_finalize(targets, 0, deadline, &mut rx).await,
                Ok(false) => Err(Failure::RoomGone),
                Err(_) => Err(Failure::Deadline),
            };
            match result {
                Ok(answer) => {
                    let _ = reply.send(Ok(answer));
                    owner.run(rx).await;
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                    let cleanup = Instant::now() + std::time::Duration::from_secs(3);
                    // A failed WHIP join (including a subscription timeout)
                    // is distinct from an explicit HTTP DELETE.
                    let _ = owner.leave_applied(cleanup, DisconnectReason::JoinFailure).await;
                }
            }
            // Participant closure cancels ingress heartbeats immediately, even
            // when unregistering the cluster RPC topic has to wait for the bus.
            done_tx.send_replace(true);
            if let Some(topics) = lifecycle {
                topics.closed(&room, &identity, &owned_sid).await;
            }
            // A unique real participant SID is the generation key; never identity-only cleanup.
            if let Some(resources) = weak.upgrade() {
                resources.lock().await.remove(&owned_sid);
                topics_changed.notify_waiters();
            }
        });
        drop(tasks);
        drop(_admission);
        initial.await.map_err(|_| Failure::RoomGone)?
    }
    /// Owner closure is driven by actual room/transport state, not HTTP call completion.
    pub async fn done(&self, sid: &ParticipantSid) -> watch::Receiver<bool> {
        self.resources
            .lock()
            .await
            .get(sid)
            .map(|r| r.done.clone())
            .unwrap_or_else(|| watch::channel(true).1)
    }
    pub async fn shutdown(&self) {
        let _admission = self.admission.lock().await;
        self.closed.store(true, Ordering::Release);
        self.resources.lock().await.clear();
        self.topics_changed.notify_waiters();
        drop(_admission);
        let mut tasks = self.tasks.lock().await;
        while tasks.join_next().await.is_some() {}
    }
    /// Local equivalent of the registered WHIP participant RPC topic. The
    /// source registers it only for one-shot sessions and keys it by room and
    /// identity. A missing SID is not proof that the topic itself has no owner.
    async fn topic(
        &self,
        room: &RoomKey,
        identity: &Identity,
        deadline: Instant,
    ) -> Result<Resource, Failure> {
        loop {
            let changed = self.topics_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let candidates: Vec<_> = self
                .resources
                .lock()
                .await
                .values()
                .filter(|r| {
                    r.room == *room
                        && r.identity == *identity
                        && !r.control.is_closed()
                        && !*r.done.borrow()
                })
                .cloned()
                .collect();
            // With PSRPC installed, reaching this handler already proves delivery.
            // The session can close while its registered handler drains. Only
            // the local HTTP path needs to wait for an identity topic to open.
            let delivered = self.lifecycle.read().expect("WHIP topics lock").is_some();
            if delivered || !candidates.is_empty() {
                if !self.manager.room_exists(room) {
                    return Err(Failure::RoomNotFound);
                }
                if candidates.is_empty() {
                    return Err(Failure::NotFound);
                }
                let current = tokio::time::timeout_at(
                    deadline.into(),
                    self.manager.get_participant(room, identity),
                )
                .await
                .map_err(|_| Failure::Deadline)?
                .map_err(|_| Failure::NotFound)?;
                return candidates
                    .into_iter()
                    .find(|r| r.sid == current.sid)
                    .ok_or(Failure::NotFound);
            }
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep_until(deadline.into()) => return Err(Failure::NoResponse),
            }
        }
    }
    async fn resource(
        &self,
        room: &RoomKey,
        identity: &Identity,
        sid: &ParticipantSid,
        deadline: Instant,
    ) -> Result<Resource, Failure> {
        let resource = self.topic(room, identity, deadline).await?;
        if resource.sid != *sid {
            return Err(Failure::NotFound);
        }
        Ok(resource)
    }
    pub async fn trickle(
        &self,
        room: &RoomKey,
        identity: &Identity,
        sid: &ParticipantSid,
        tag: String,
        fragment: String,
        deadline: Instant,
    ) -> Result<(), Failure> {
        let r = self.resource(room, identity, sid, deadline).await?;
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout_at(
            deadline.into(),
            r.control.send(Control::Trickle {
                tag,
                fragment,
                deadline,
                reply: tx,
            }),
        )
        .await
        .map_err(|_| Failure::Deadline)?
        .map_err(|_| Failure::RoomGone)?;
        tokio::time::timeout_at(deadline.into(), rx)
            .await
            .map_err(|_| Failure::Deadline)?
            .map_err(|_| Failure::RoomGone)?
    }
    pub async fn restart(
        &self,
        room: &RoomKey,
        identity: &Identity,
        sid: &ParticipantSid,
        fragment: String,
        deadline: Instant,
    ) -> Result<Answer, Failure> {
        let r = self.resource(room, identity, sid, deadline).await?;
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout_at(
            deadline.into(),
            r.control.send(Control::Restart {
                fragment,
                deadline,
                reply: tx,
            }),
        )
        .await
        .map_err(|_| Failure::Deadline)?
        .map_err(|_| Failure::RoomGone)?;
        tokio::time::timeout_at(deadline.into(), rx)
            .await
            .map_err(|_| Failure::Deadline)?
            .map_err(|_| Failure::RoomGone)?
    }
    pub async fn delete(
        &self,
        room: &RoomKey,
        identity: &Identity,
        sid: &ParticipantSid,
        deadline: Instant,
    ) -> Result<(), Failure> {
        // Only an actual registered identity topic can run DeleteSession.
        // Once reached, source accepts a stale/mismatched SID as a no-op.
        let r = match self.topic(room, identity, deadline).await {
            Ok(r) if r.sid == *sid => r,
            Ok(_) | Err(Failure::NotFound) => return Ok(()),
            Err(error) => return Err(error),
        };
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout_at(
            deadline.into(),
            r.control.send(Control::Delete {
                deadline,
                reply: tx,
            }),
        )
        .await
        .map_err(|_| Failure::Deadline)?
        .map_err(|_| Failure::RoomGone)?;
        tokio::time::timeout_at(deadline.into(), rx)
            .await
            .map_err(|_| Failure::Deadline)?
            .map_err(|_| Failure::RoomGone)?
    }
}
struct Owner {
    session: SessionHandle,
    ice: IceDescriptions,
    next_id: u32,
}

struct IceDescriptions {
    remote: Document,
    // Only the current ETag or credential lookup error is needed by trickle.
    // Do not keep a second copy of the complete answer SDP.
    local_tag: Result<String, Failure>,
    pending: BTreeMap<u32, Document>,
}

impl IceDescriptions {
    fn new(offer: &str) -> Self {
        Self {
            remote: Document::from_validated(offer),
            local_tag: Err(Failure::RoomGone),
            pending: BTreeMap::new(),
        }
    }

    // Go holds oneShotMu through candidate gathering. Timing out the HTTP
    // waiter cannot undo an offer already sent to the room. Observe its
    // answer or rejection before reading the ETag or patching another SDP.
    async fn before_patch(
        &mut self,
        sid: &ParticipantSid,
        output: &mut mpsc::Receiver<SessionOutput>,
        deadline: Instant,
    ) -> Result<(), Failure> {
        loop {
            // timeout_at can still admit a ready operation after the deadline.
            if Instant::now() >= deadline {
                return Err(Failure::Deadline);
            }
            if self.pending.is_empty() {
                return Ok(());
            }
            let event = tokio::time::timeout_at(deadline.into(), output.recv())
                .await
                .map_err(|_| Failure::Deadline)?;
            let Some(SessionOutput::Signal(signal)) = event else {
                return Err(Failure::RoomGone);
            };
            let _ = self.observe(sid, signal, None);
        }
    }

    fn observe(
        &mut self,
        sid: &ParticipantSid,
        event: SignalEvent,
        waiting: Option<u32>,
    ) -> Option<Result<Answer, Failure>> {
        match event {
            SignalEvent::RequestResponse {
                request_id,
                outcome: rtc_core::session::RequestOutcome::UnclassifiedError,
                message,
                ..
            } => {
                let failure = if self.pending.remove(&request_id).is_some() {
                    Failure::IcePatch(message)
                } else {
                    Failure::Internal(message)
                };
                (waiting == Some(request_id)).then_some(Err(failure))
            }
            SignalEvent::Answer { id, sdp, .. } => {
                if id == 0 {
                    if waiting != Some(0) || self.local_tag.is_ok() {
                        return None;
                    }
                } else {
                    let remote = self.pending.remove(&id)?;
                    self.remote = remote;
                    // Transaction IDs increase without wrapping. Older replies
                    // can no longer describe the current peer connection.
                    self.pending.retain(|key, _| *key > id);
                }
                self.local_tag = Document::from_validated(&sdp)
                    .effective_ice_credentials()
                    .map(|(ufrag, _)| ufrag)
                    .map_err(|error| Failure::Internal(credential_message(error)));
                (waiting == Some(id)).then(|| {
                    self.local_tag.clone().map(|ice_session_id| Answer {
                        sid: sid.clone(),
                        sdp,
                        ice_session_id,
                    })
                })
            }
            _ => None,
        }
    }
}

fn credential_message(error: super::fragment::Error) -> String {
    match error {
        super::fragment::Error::MissingUfrag => {
            "SetRemoteDescription called with no ice-ufrag".into()
        }
        super::fragment::Error::MissingPwd => "SetRemoteDescription called with no ice-pwd".into(),
        other => other.to_string(),
    }
}

// Go validates the fragment before inspecting the stored description. A bad
// fragment is a client error, while missing remote credentials are Pion errors.
fn parse_trickle(remote: &Document, text: &str) -> Result<Fragment, Failure> {
    let fragment = Fragment::parse(text).map_err(|_| Failure::InvalidFragment)?;
    let mid = remote
        .bundle_mid()
        .ok_or_else(|| Failure::IcePatch(super::fragment::Error::MissingBundle.to_string()))?;
    if fragment.media.mid != mid {
        return Err(Failure::MidMismatch);
    }
    let (u, p) = fragment
        .credentials()
        .map_err(|_| Failure::InvalidFragment)?;
    let (ru, rp) = remote
        .effective_ice_credentials()
        .map_err(|error| Failure::IcePatch(credential_message(error)))?;
    if (!u.is_empty() && u != ru) || (!p.is_empty() && p != rp) {
        return Err(Failure::CredentialMismatch);
    }
    Ok(fragment)
}

#[cfg(test)]
mod trickle_validation {
    use super::*;

    #[test]
    fn remote_errors_preserve_pion_messages_and_fragment_precedence() {
        let valid = "m=audio 9 RTP/AVP 0\na=mid:0\na=ice-ufrag:u\na=ice-pwd:p\n";
        let group = "a=group:BUNDLE 0\n";
        let media = "m=audio 9 RTP/AVP 0\na=mid:0\n";
        for (session, message) in [
            ("", "could not get bundle mid"),
            (group, "SetRemoteDescription called with no ice-ufrag"),
            (
                "a=group:BUNDLE 0\na=ice-ufrag:u\n",
                "SetRemoteDescription called with no ice-pwd",
            ),
        ] {
            let remote = Document::from_validated(&format!("{session}{media}"));
            assert!(matches!(
                parse_trickle(&remote, ""),
                Err(Failure::InvalidFragment)
            ));
            assert!(
                matches!(parse_trickle(&remote, valid), Err(Failure::IcePatch(s)) if s == message)
            );
        }
        let remote = Document::from_validated(&format!("{group}{media}"));
        assert!(matches!(
            parse_trickle(&remote, media),
            Err(Failure::InvalidFragment)
        ));
        assert!(matches!(
            parse_trickle(&remote, &media.replace("mid:0", "mid:1")),
            Err(Failure::MidMismatch)
        ));
        let remote = Document::from_validated(&format!("{group}{valid}"));
        assert!(matches!(
            parse_trickle(&remote, &valid.replace("pwd:p", "pwd:q")),
            Err(Failure::CredentialMismatch)
        ));
        assert!(parse_trickle(&remote, valid).is_ok());
    }
}

// Go waits for each requested name in turn. Once a track was subscribed,
// losing it while waiting for the next name must not block the answer.
async fn advance_subscriptions<F: Future<Output = bool>>(
    pending: &mut &[NamedSubscription],
    mut prepared: impl FnMut(NamedSubscription) -> F,
) -> bool {
    while let Some((target, rest)) = pending.split_first() {
        if !prepared(target.clone()).await {
            return false;
        }
        *pending = rest;
    }
    true
}

#[tokio::test]
async fn whip_does_not_recheck_a_departed_track_while_waiting_for_the_next() {
    let targets = ["mic", "cam"].map(|name| NamedSubscription {
        publisher: Identity("pub".into()),
        track_name: name.into(),
    });
    let mut pending = targets.as_slice();
    let mut seen = Vec::new();
    let mut check = |target: NamedSubscription| {
        seen.push(target.track_name);
        std::future::ready(matches!(
            (seen.len(), seen.last().unwrap().as_str()),
            (1, "mic") | (3, "cam")
        ))
    };
    assert!(!advance_subscriptions(&mut pending, &mut check).await);
    assert!(advance_subscriptions(&mut pending, &mut check).await);
    assert_eq!(seen, ["mic", "cam", "cam"]);
}

impl Owner {
    async fn wait_and_finalize(
        &mut self,
        targets: Vec<NamedSubscription>,
        id: u32,
        deadline: Instant,
        rx: &mut mpsc::Receiver<Control>,
    ) -> Result<Answer, Failure> {
        let mut pending = targets.as_slice();
        let mut poll = tokio::time::interval(std::time::Duration::from_millis(50));
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !pending.is_empty() {
            tokio::select! {
             _=tokio::time::sleep_until(deadline.into())=>return Err(Failure::Deadline),
             command=rx.recv()=>match command {
              Some(Control::Delete{deadline,reply})=>{
               let result=self.delete_applied(deadline).await;let _=reply.send(result);return Err(Failure::RoomGone);
              }
              Some(Control::Trickle{reply,..})=>{let _=reply.send(Err(Failure::Internal("no local description".into())));}
              Some(Control::Restart{reply,..})=>{let _=reply.send(Err(Failure::Internal("no local description".into())));}
              None=>return Err(Failure::RoomGone),
             },
             event=self.session.output.recv()=>match event {
              Some(SessionOutput::Signal(SignalEvent::RequestResponse{request_id,outcome:rtc_core::session::RequestOutcome::UnclassifiedError,message,..})) if request_id==id=>return Err(Failure::Internal(message)),
              None|Some(SessionOutput::Close)=>return Err(Failure::RoomGone),
              _=>{}
             },
             _=poll.tick()=>{
              let check = advance_subscriptions(&mut pending, |target| {
                  self.session.named_subscriptions_prepared(vec![target])
              });
              let ready = tokio::time::timeout_at(deadline.into(), check)
                  .await.map_err(|_| Failure::Deadline)?;
              if ready { break; }
             }
            }
        }
        if !tokio::time::timeout_at(
            deadline.into(),
            self.session
                .apply(SessionRequest::FinalizeOneShotAnswer { id }),
        )
        .await
        .map_err(|_| Failure::Deadline)?
        {
            return Err(Failure::RoomGone);
        }
        self.answer(id, deadline).await
    }
    async fn answer(&mut self, id: u32, deadline: Instant) -> Result<Answer, Failure> {
        loop {
            let event = tokio::time::timeout_at(deadline.into(), self.session.output.recv())
                .await
                .map_err(|_| Failure::Deadline)?
                .ok_or(Failure::RoomGone)?;
            let SessionOutput::Signal(signal) = event else {
                return Err(Failure::RoomGone);
            };
            if let Some(result) = self.ice.observe(&self.session.participant_sid, signal, Some(id)) {
                return result;
            }
        }
    }
    async fn wait_for_patch<T>(
        &mut self,
        deadline: Instant,
        reply: &mut oneshot::Sender<Result<T, Failure>>,
    ) -> Result<(), Failure> {
        // Cancellation is safe up to admission. After enqueue the room owns
        // the offer and its result must still update the current description.
        tokio::select! {
            biased;
            _ = reply.closed() => Err(Failure::Deadline),
            ready = self.ice.before_patch(
                &self.session.participant_sid,
                &mut self.session.output,
                deadline,
            ) => ready,
        }
    }

    async fn run(&mut self, mut rx: mpsc::Receiver<Control>) {
        loop {
            let command = tokio::select! {
                biased;
                event = self.session.output.recv() => {
                    let Some(SessionOutput::Signal(signal)) = event else {
                        break;
                    };
                    let _ = self.ice.observe(&self.session.participant_sid, signal, None);
                    continue;
                }
                command = rx.recv() => command,
            };
            match command {
                Some(Control::Trickle {
                    tag,
                    fragment,
                    deadline,
                    mut reply,
                }) => {
                    let result = match self.wait_for_patch(deadline, &mut reply).await {
                        Ok(()) => self.trickle(&tag, &fragment, deadline).await,
                        Err(error) => Err(error),
                    };
                    let closed = matches!(result, Err(Failure::RoomGone));
                    let _ = reply.send(result);
                    if closed {
                        break;
                    }
                }
                Some(Control::Restart {
                    fragment,
                    deadline,
                    mut reply,
                }) => {
                    let result = match self.wait_for_patch(deadline, &mut reply).await {
                        Ok(()) => self.restart(&fragment, deadline).await,
                        Err(error) => Err(error),
                    };
                    let closed = matches!(result, Err(Failure::RoomGone));
                    let _ = reply.send(result);
                    if closed {
                        break;
                    }
                }
                Some(Control::Delete { deadline, reply }) => {
                    // Leave is generation-fenced and need not wait for an ICE answer.
                    let _ = reply.send(self.delete_applied(deadline).await);
                    break;
                }
                None => break,
            }
        }
    }

    async fn delete_applied(&self, deadline: Instant) -> Result<(), Failure> {
        self.leave_applied(deadline, DisconnectReason::ClientInitiated).await
    }

    async fn leave_applied(
        &self,
        deadline: Instant,
        reason: DisconnectReason,
    ) -> Result<(), Failure> {
        // Missing/stale generation within an existing room is source-successful no-op.
        let _current = tokio::time::timeout_at(
            deadline.into(),
            self.session.apply(SessionRequest::Leave { reason }),
        )
        .await
        .map_err(|_| Failure::Deadline)?;
        Ok(())
    }
    async fn trickle(&mut self, tag: &str, text: &str, deadline: Instant) -> Result<(), Failure> {
        let current = self.ice.local_tag.as_deref().map_err(Clone::clone)?;
        if current != tag {
            return Err(Failure::IceSessionMismatch {
                expected: current.to_owned(),
                got: tag.to_owned(),
            });
        }
        let fragment = parse_trickle(&self.ice.remote, text)?;
        for candidate in fragment.media.candidates {
            let request = SessionRequest::Trickle {
                candidate: CandidateInit {
                    candidate: format!("candidate:{candidate}"),
                    sdp_mid: Some(fragment.media.mid.clone()),
                    ..Default::default()
                },
                target: SignalTarget::Publisher,
                last: false,
            };
            if !tokio::time::timeout_at(deadline.into(), self.session.apply(request))
                .await
                .map_err(|_| Failure::Deadline)?
            {
                return Err(Failure::RoomGone);
            }
        }
        Ok(())
    }
    async fn restart(&mut self, text: &str, deadline: Instant) -> Result<Answer, Failure> {
        let fragment = Fragment::parse(text).map_err(|_| Failure::InvalidFragment)?;
        if self.ice.remote.wire_size() + text.len() > super::fragment::MAX_SDP_BYTES {
            return Err(Failure::IcePatch(
                super::fragment::Error::DescriptionLimit.to_string(),
            ));
        }
        let mut updated = self.ice.remote.clone();
        fragment
            .patch(&mut updated)
            .map_err(|e| Failure::IcePatch(e.to_string()))?;
        let id = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| Failure::Internal("SDP transaction id exhausted".into()))?;
        // Cancellation during a blocked enqueue must not retain a full SDP.
        // The matching room answer below is the acknowledgement of application.
        if !tokio::time::timeout_at(
            deadline.into(),
            self.session.send(SessionRequest::Offer {
                sdp: updated.marshal(),
                id,
            }),
        )
        .await
        .map_err(|_| Failure::Deadline)?
        {
            return Err(Failure::RoomGone);
        }
        self.ice.pending.insert(id, updated);
        self.answer(id, deadline).await
    }
}

#[cfg(test)]
mod topic_tests {
    use super::*;
    #[tokio::test]
    async fn absent_topic_waits_for_original_deadline_instead_of_inventing_room_error() {
        let (state, net) = crate::test_support::state().await;
        let sessions = WhipSessions::new(state.manager.clone());
        for create_room in [false, true] {
            let room = state.room_key("topic-owner");
            if create_room {
                state
                    .manager
                    .create_room(room.clone(), Default::default())
                    .await
                    .unwrap();
            }
            let start = Instant::now();
            let deadline = start + std::time::Duration::from_millis(20);
            assert!(matches!(
                sessions
                    .delete(
                        &room,
                        &Identity("absent".into()),
                        &ParticipantSid("PA_missing".into()),
                        deadline
                    )
                    .await,
                Err(Failure::NoResponse)
            ));
            assert!(
                Instant::now() >= deadline,
                "no-response preserves the configured caller deadline"
            );
        }
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod restart_tests {
    use super::*;

    fn sdp(ufrag: &str) -> String {
        format!("v=0\r\na=ice-ufrag:{ufrag}\r\na=ice-pwd:password\r\n")
    }

    fn answer(id: u32) -> SignalEvent {
        SignalEvent::Answer {
            id,
            sdp: sdp(&format!("local{id}")),
            mid_to_track_id: Default::default(),
        }
    }

    #[tokio::test]
    async fn next_patch_waits_for_outstanding_restart_even_after_http_timeout() {
        let sid = ParticipantSid::from("PA_whip");
        let mut ice = IceDescriptions::new(&sdp("remote0"));
        ice.observe(&sid, answer(0), Some(0)).unwrap().unwrap();
        let (tx, mut output) = mpsc::channel(4);
        let deadline = || Instant::now() + std::time::Duration::from_secs(2);
        assert!(matches!(
            ice.before_patch(&sid, &mut output, Instant::now()).await,
            Err(Failure::Deadline)
        ));
        ice.pending
            .insert(1, Document::from_validated(&sdp("remote1")));
        tx.send(SessionOutput::Signal(answer(99))).await.unwrap();
        assert!(matches!(
            ice.before_patch(
                &sid,
                &mut output,
                Instant::now() + std::time::Duration::from_millis(10)
            )
            .await,
            Err(Failure::Deadline)
        ));
        assert!(ice.pending.contains_key(&1));
        tx.send(SessionOutput::Signal(answer(1))).await.unwrap();
        ice.before_patch(&sid, &mut output, deadline())
            .await
            .unwrap();
        assert_eq!(ice.local_tag.as_deref().unwrap(), "local1");
        assert_eq!(ice.remote.effective_ice_credentials().unwrap().0, "remote1");

        ice.pending
            .insert(2, Document::from_validated(&sdp("remote2")));
        tx.send(SessionOutput::Signal(SignalEvent::RequestResponse {
            token: 0,
            request_id: 2,
            outcome: rtc_core::session::RequestOutcome::UnclassifiedError,
            message: "offer rejected".into(),
        }))
        .await
        .unwrap();
        ice.before_patch(&sid, &mut output, deadline())
            .await
            .unwrap();
        assert_eq!(ice.remote.effective_ice_credentials().unwrap().0, "remote1");
        ice.pending
            .insert(3, Document::from_validated(&sdp("remote3")));
        drop(tx);
        assert!(matches!(
            ice.before_patch(&sid, &mut output, deadline()).await,
            Err(Failure::RoomGone)
        ));
    }

    #[tokio::test]
    async fn a_fully_rejected_answer_fails_like_go_s_credential_lookup() {
        use axum::http::{StatusCode, header};

        let sid = ParticipantSid::from("PA_whip");
        for (attributes, message) in [
            ("", "SetRemoteDescription called with no ice-ufrag"),
            ("a=ice-ufrag:only\r\n", "SetRemoteDescription called with no ice-pwd"),
        ] {
            let mut ice = IceDescriptions::new(&sdp("remote0"));
            let mut rejected = answer(0);
            if let SignalEvent::Answer { sdp, .. } = &mut rejected {
                *sdp = format!("v=0\r\n{attributes}m=video 0 UDP/TLS/RTP/SAVPF 0\r\n");
            }
            let cause = ice.observe(&sid, rejected, Some(0)).unwrap().unwrap_err();
            let response = crate::whip::runtime_error(cause, "application/sdp", true, false);
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/sdp");
            let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(body.as_ref(), format!("{{\"error\":\"{message}\"}}\n").as_bytes());
        }
    }

    #[test]
    fn missing_local_credentials_and_rejected_remote_sdp_have_distinct_rpc_codes() {
        use crate::whip::cluster::rpc_error;
        let sid = ParticipantSid::from("PA_whip");
        let mut ice = IceDescriptions::new(&sdp("remote0"));
        ice.observe(&sid, answer(0), Some(0)).unwrap().unwrap();
        let fragment = "m=audio 9 RTP/AVP 0\na=mid:0\na=ice-ufrag:u\na=ice-pwd:p\n";
        let remote = rpc_error(parse_trickle(&ice.remote, fragment).unwrap_err());
        assert_eq!(remote.code, "invalid_argument");
        assert_eq!(remote.message, "could not get bundle mid");
        ice.pending
            .insert(1, Document::from_validated(&sdp("remote1")));
        let mut rejected = answer(1);
        if let SignalEvent::Answer { sdp, .. } = &mut rejected {
            *sdp = "v=0\r\na=ice-ufrag:only\r\n".into();
        }
        let local = rpc_error(ice.observe(&sid, rejected, Some(1)).unwrap().unwrap_err());
        assert_eq!(local.code, "internal");
        assert_eq!(local.message, "SetRemoteDescription called with no ice-pwd");
        ice.pending
            .insert(2, Document::from_validated(&sdp("remote2")));
        let rejected = SignalEvent::RequestResponse {
            token: 0,
            request_id: 2,
            outcome: rtc_core::session::RequestOutcome::UnclassifiedError,
            message: "offer rejected".into(),
        };
        let patch = rpc_error(ice.observe(&sid, rejected, Some(2)).unwrap().unwrap_err());
        assert_eq!(patch.code, "invalid_argument");
        assert_eq!(patch.message, "offer rejected");
        // Rejecting a subsequent offer cannot resurrect the obsolete tag.
        assert_eq!(
            rpc_error(ice.local_tag.clone().unwrap_err()).message,
            local.message
        );
        ice.pending
            .insert(3, Document::from_validated(&sdp("remote3")));
        ice.observe(&sid, answer(3), None);
        assert_eq!(ice.local_tag.unwrap(), "local3");
    }

    #[test]
    fn late_success_survives_failure_of_the_next_restart() {
        let sid = ParticipantSid::from("PA_whip");
        let mut ice = IceDescriptions::new(&sdp("remote0"));
        ice.observe(&sid, answer(0), Some(0)).unwrap().unwrap();
        for id in 1..=2 {
            ice.pending.insert(id, Document::from_validated(&sdp(&format!("remote{id}"))));
        }
        assert!(ice.observe(&sid, answer(1), Some(2)).is_none());
        let rejected = SignalEvent::RequestResponse {
            token: 0,
            request_id: 2,
            outcome: rtc_core::session::RequestOutcome::UnclassifiedError,
            message: "offer rejected".into(),
        };
        assert!(ice.observe(&sid, rejected, Some(2)).unwrap().is_err());
        assert!(ice.pending.is_empty());
        assert_eq!(ice.local_tag.unwrap(), "local1");
        assert_eq!(ice.remote.effective_ice_credentials().unwrap().0, "remote1");
    }

    #[test]
    fn older_reply_cannot_roll_back_an_accepted_restart() {
        let sid = ParticipantSid::from("PA_whip");
        let mut ice = IceDescriptions::new(&sdp("remote0"));
        for id in 1..=2 {
            ice.pending.insert(id, Document::from_validated(&sdp(&format!("remote{id}"))));
        }
        let accepted = ice.observe(&sid, answer(2), Some(2)).unwrap().unwrap();
        assert_eq!(accepted.ice_session_id, "local2");
        assert!(ice.pending.is_empty());
        assert!(ice.observe(&sid, answer(1), None).is_none());
        assert_eq!(ice.local_tag.unwrap(), "local2");
        assert_eq!(ice.remote.effective_ice_credentials().unwrap().0, "remote2");
    }
}
