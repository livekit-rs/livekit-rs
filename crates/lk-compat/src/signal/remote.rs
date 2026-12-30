//! One SDK websocket whose participant lives on another RTC node. Only the
//! fixed SignalRequest/Response wire crosses this edge; engine events stay on
//! their owner. Binary Blob provenance is never projected on the controller.
use crate::cluster_signal::RemoteSession;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket};
use futures_util::StreamExt;
use lk_protocol::livekit as pb;
use prost::Message as _;

fn response_frame(raw: Vec<u8>, json: bool) -> Result<Message, ()> {
    if !json {
        return Ok(Message::Binary(raw.into()));
    }
    let response = lk_protocol::wire::decode::<pb::SignalResponse>(&raw).map_err(|_| ())?;
    let text = serde_json::to_string(&response).map_err(|_| ())?;
    Ok(Message::Text(text.into()))
}

pub(super) async fn run(
    socket: WebSocket,
    mut session: RemoteSession,
    first: Vec<u8>,
    client: rtc_core::session::ClientMeta,
    manager: rtc_runtime::RoomManager,
    limit: Option<usize>,
    timer: super::JoinTimer,
) {
    let (mut tx, mut rx) = socket.split();
    let mut json = false;
    let mut closing = false;
    let mut invalid = false;
    let mut request_sink_closed = false;
    let mut oversized = false;
    let mut protocol_error_close = None;
    let mut ping = super::session::ping_timer();
    if !matches!(
        super::session::send_initial(&manager, &mut tx, Message::Binary(first.into())).await,
        Ok(())
    ) {
        return;
    }
    timer.finish(&manager);
    loop {
        tokio::select! {
            output=session.incoming.recv()=>{
                let Some(raw)=output else{closing=true;break;};
                let Ok(frame) = response_frame(raw, json) else { break };
                if !matches!(super::session::send(&manager, &mut tx, frame).await,Ok(())){break;}
            },input=rx.next()=>{
                let Some(input)=input else{break;};
                let frame = match input {
                    Ok(frame) => frame,
                    Err(error) => {
                        oversized = super::session::capacity_message_too_long(&error);
                        invalid = super::session::invalid_compressed_frame(&error);
                        protocol_error_close = super::session::protocol_close(&error);
                        break;
                    }
                };
                let received_bytes=super::session::application_frame_len(&frame);
                // Apply the same ingress checks as the local owner, before
                // re-encoding JSON. Keep the original binary wire for relay.
                let (request, raw) = match frame {
                    Message::Binary(raw) => {
                        json = false;
                        if super::session::signal_frame_over_budget(limit, false, &raw) {
                            invalid = true;
                            break;
                        }
                        let Ok(request) = super::session::decode_binary_request(&raw) else {
                            invalid = true;
                            break;
                        };
                        (request, raw.to_vec())
                    }
                    Message::Text(text) => {
                        json = true;
                        if super::session::signal_frame_over_budget(limit, true, text.as_bytes()) {
                            invalid = true;
                            break;
                        }
                        let Ok(request) = super::session::decode_text_request(&text) else {
                            invalid = true;
                            break;
                        };
                        let raw = request.encode_to_vec();
                        (request, raw)
                    }
                    Message::Close(_) => break,
                    Message::Ping(_) | Message::Pong(_) => continue,
                };
                manager.record_signaling(received_bytes.unwrap(),false);
                let response_frame=if matches!(&request.message,Some(pb::signal_request::Message::Ping(_)|pb::signal_request::Message::PingReq(_))){
                    let mut cache=super::encode::RequestCache::default();
                    let response=match super::encode::decode_request(request,&client,&mut cache){super::encode::Inbound::Reply(response)|super::encode::Inbound::ForwardAndReply(_,response)=>Some(response),_=>None};
                    if let Some(response)=response{
                        Some(if json{match serde_json::to_string(&response){Ok(text)=>Message::Text(text.into()),Err(_)=>break}}else{Message::Binary(response.encode_to_vec().into())})
                    }else{None}
                }else{None};
                // Even a failed controller pong write must not discard the
                // successfully decoded request before its owner sink attempt.
                if !super::session::reply_then_forward(async {
                    match response_frame {Some(frame)=>super::session::send(&manager,&mut tx,frame).await.is_ok(),None=>true}
                }, async {
                    let forwarded = session.send(raw).await;
                    request_sink_closed = !forwarded;
                    forwarded
                }).await { break; }
            },_=ping.tick()=>{
                if !matches!(super::session::send(&manager, &mut tx, Message::Ping(Vec::new().into())).await,Ok(())){break;}
            }
        }
    }
    // The controller's request sink drains as soon as its read loop ends.
    // A slow WebSocket close must not delay the owner's final requests or EOF.
    session.begin_request_close();
    if invalid || request_sink_closed {
        super::session::drain_responses(&manager, &mut tx, &mut session.incoming, |raw| {
            response_frame(raw, json).map(Some)
        })
        .await;
        closing = true;
    }
    let close = (closing || invalid || oversized || protocol_error_close.is_some())
        .then(|| protocol_error_close.unwrap_or_else(|| CloseFrame {
            code: if oversized { 1009 } else { 1000 },
            reason: Utf8Bytes::from_static(""),
        }));
    super::session::finish_socket(&mut tx, close).await;
    session.close().await;
}
