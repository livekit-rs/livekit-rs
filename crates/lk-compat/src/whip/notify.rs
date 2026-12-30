//! Actual IngressHandler callback lifecycle, roommanager_service.go:117–210.
//! A real callback response is required; unavailable broker/worker is never success.
use crate::service_bus::rpc::{CallOptions, Cancellation, MethodSpec, RpcClient, RpcError};
use lk_protocol::{livekit as pb, rpc};
use rtc_core::{
    ids::{Identity, ParticipantSid, RoomKey},
    model::TrackKind,
};
use rtc_runtime::RoomManager;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
async fn send(
    client: Option<&RpcClient>,
    request: rpc::WhiprtcConnectionNotifyRequest,
    cancel: Cancellation,
) -> Result<(), RpcError> {
    let Some(client) = client else {
        return Err(RpcError::new(
            "unavailable",
            "ingress handler transport is not connected",
        ));
    };
    let spec = MethodSpec {
        service: "IngressHandler".into(),
        method: "WHIPRTCConnectionNotify".into(),
        topics: vec![request.participant_id.clone()],
        require_claim: false,
        queue: true,
    };
    let mut options = CallOptions::new(Duration::from_secs(3));
    options.cancel = cancel;
    options.selection.accept_first = true;
    options.selection.affinity_timeout = Some(Duration::from_secs(1));
    let _: () = client.unary(&spec, &request, options).await?;
    Ok(())
}
async fn state(
    manager: &RoomManager,
    room: &RoomKey,
    identity: &Identity,
    sid: &ParticipantSid,
) -> Option<rpc::WhiprtcConnectionNotifyRequest> {
    let tracks = manager
        .published_media(room, identity.clone(), sid.clone())
        .await
        .ok()?;
    let mut request = rpc::WhiprtcConnectionNotifyRequest {
        participant_id: sid.0.clone(),
        ..Default::default()
    };
    for media in tracks {
        let track = media.track;
        match track.kind {
            TrackKind::Audio if request.audio.is_none() => {
                request.audio = Some(pb::InputAudioState {
                    mime_type: track.mime_type,
                    channels: if track.stereo { 2 } else { 1 },
                    average_bitrate: media.average_bitrate,
                    ..Default::default()
                })
            }
            TrackKind::Video if request.video.is_none() => {
                request.video = Some(pb::InputVideoState {
                    mime_type: track.mime_type,
                    width: track.width,
                    height: track.height,
                    average_bitrate: media.average_bitrate,
                    ..Default::default()
                })
            }
            _ => {}
        }
    }
    Some(request)
}
/// Cancellation is owned by the real participant resource. A failed initial
/// notification does not suppress future ticks or the independent Closed callback.
pub async fn run(
    manager: RoomManager,
    room: RoomKey,
    identity: Identity,
    sid: ParticipantSid,
    client: Option<Arc<RpcClient>>,
    done: watch::Receiver<bool>,
) {
    notify_session(
        &sid,
        done,
        || state(&manager, &room, &identity, &sid),
        |request, cancel| send(client.as_deref(), request, cancel),
    )
    .await;
}

async fn notify_session<S, N>(
    sid: &ParticipantSid,
    mut done: watch::Receiver<bool>,
    mut snapshot: impl FnMut() -> S,
    mut notify: impl FnMut(rpc::WhiprtcConnectionNotifyRequest, Cancellation) -> N,
) where
    S: Future<Output = Option<rpc::WhiprtcConnectionNotifyRequest>>,
    N: Future<Output = Result<(), RpcError>>,
{
    let mut ticker = tokio::time::interval(Duration::from_secs(10));
    // Like Go time.Ticker, retain at most one tick during a slow room query.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let alive = Cancellation::default();
    loop {
        tokio::select! {
            biased;
            _ = done.wait_for(|closed| *closed) => break,
            _ = ticker.tick() => {}
        }
        let request = tokio::select! {
            biased;
            _ = done.wait_for(|closed| *closed) => break,
            request = snapshot() => match request {
                Some(request) => request,
                None => break,
            },
        };
        tokio::select! {
            biased;
            _ = done.wait_for(|closed| *closed) => break,
            result = notify(request, alive.clone()) => {
                if let Err(error) = result {
                    tracing::warn!(error=%error, "WHIP ingress connection notification failed");
                }
            }
        }
    }
    alive.cancel();
    // OnClose runs after UpTrackManager.Close and has its own RPC context.
    let closed = rpc::WhiprtcConnectionNotifyRequest {
        participant_id: sid.0.clone(),
        closed: true,
        ..Default::default()
    };
    if let Err(error) = notify(closed, Cancellation::default()).await {
        tracing::warn!(error=%error, "WHIP ingress closed notification failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn close_interrupts_pending_room_lookup_and_sends_one_independent_callback() {
        let (close, done) = watch::channel(false);
        let mut calls = Vec::new();
        let sid = ParticipantSid::from("PA_whip");
        let session = notify_session(
            &sid,
            done,
            || async {
                close.send_replace(true);
                std::future::pending().await
            },
            |req, cancel| {
                assert!(!cancel.is_cancelled());
                calls.push((req.participant_id, req.closed));
                std::future::ready(Ok(()))
            },
        );
        tokio::time::timeout(Duration::from_secs(1), session)
            .await
            .unwrap();
        assert_eq!(calls, [("PA_whip".to_owned(), true)]);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_snapshot_skips_backlog_and_close_cancels_inflight_alive() {
        let (close, done) = watch::channel(false);
        let calls = std::cell::RefCell::new(Vec::new());
        let mut first = true;
        let start = tokio::time::Instant::now();
        let pending = std::cell::Cell::new(None);
        notify_session(
            &ParticipantSid::from("PA_whip"),
            done,
            || {
                let delay = std::mem::take(&mut first);
                async move {
                    if delay {
                        tokio::time::sleep(Duration::from_secs(35)).await;
                    }
                    Some(Default::default())
                }
            },
            |req, cancel| {
                let calls = &calls;
                let pending = &pending;
                let close = &close;
                async move {
                    assert!(!cancel.is_cancelled());
                    calls
                        .borrow_mut()
                        .push((start.elapsed().as_secs(), req.closed));
                    let count = calls.borrow().len();
                    match count {
                        1 => return Err(RpcError::new("unavailable", "retry")),
                        3 => {
                            pending.set(Some(cancel));
                            close.send_replace(true);
                            std::future::pending::<()>().await;
                        }
                        _ => {}
                    }
                    Ok(())
                }
            },
        )
        .await;
        assert!(pending.take().unwrap().is_cancelled());
        assert_eq!(
            calls.into_inner(),
            [(35, false), (35, false), (40, false), (40, true)]
        );
    }
}
