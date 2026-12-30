//! Immediate authenticated downlink RR -> currently bound subscriber observation.
use crate::engine::MediaEngine;
use rtc_core::media_api::MediaEvent;
impl MediaEngine {
    pub(crate) fn bind_receiver_report_source(&mut self, di: usize) {
        let Some(d) = self.downs.get_mut(di) else {
            return;
        };
        if !d.bound_emitted || d.rr_source_id.is_some() {
            return;
        }
        let (Some(tid), Some(mid)) = (d.transport, d.mid) else {
            return;
        };
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        let mut direct = t.rtc.direct_api();
        let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
            return;
        };
        stream.bind_subscription_sdes(&d.spec.stream_id);
        d.reset_report_source(Some(stream.reset_receiver_report_source()));
        // StreamAllocator.AddTrack installs its feedback listener on video only.
        if d.is_video() {
            let primary = *stream.ssrc();
            let repair = stream.rtx().map(|ssrc| *ssrc);
            if let Some(owner) = &mut t.send_side {
                owner.bind_feedback(mid, primary, repair);
            }
            if let Some(owner) = &mut t.remote_feedback {
                owner.bind_interceptor(mid, primary, repair);
            }
        }
        if d.is_video()
            && let Some(limits) = t.spec.effective_playout_delay(self.cfg.playout_delay)
            && let Some(up) = self.ups.get(d.up)
        {
            stream.set_adaptive_playout(limits, up.is_screenshare());
        }
    }
    pub(crate) fn retire_receiver_report_source(&mut self, di: usize) {
        let Some(d) = self.downs.get_mut(di) else {
            return;
        };
        if let (Some(tid), Some(mid)) = (d.transport, d.mid)
            && let Some(t) = self.transports.get_mut(&tid)
        {
            if let Some(owner) = &mut t.send_side {
                owner.unbind_feedback(mid);
            }
            if let Some(remote) = &mut t.remote_feedback {
                let stats = t.rtc.direct_api().remote_feedback_stats();
                remote.retire_track(mid, &stats);
            }
            let mut direct = t.rtc.direct_api();
            if let Some(stream) = direct.stream_tx_by_mid(mid, None) {
                stream.retire_subscription();
            }
        }
        d.reset_report_source(None);
    }
    pub(crate) fn poll_subscriber_rtt(&mut self) {
        let pending = self
            .downs
            .iter()
            .filter(|(_, d)| d.bound_emitted && d.rr_source_id.is_none())
            .map(|(di, _)| di)
            .collect::<Vec<_>>();
        for di in pending {
            self.bind_receiver_report_source(di);
        }
        let mut received = Vec::new();
        let mut losses = Vec::new();
        for (tid, t) in self.transports.iter_mut() {
            if t.recovery_pending.is_some() {
                // Do not replay old-credential RR feedback into a new recovery.
                let _ = t.rtc.take_receiver_report_loss();
                let _ = t.rtc.take_receiver_report_rtt();
                continue;
            }
            for sample in t.rtc.take_receiver_report_loss() {
                let valid = t
                    .rtc
                    .direct_api()
                    .stream_tx(&sample.ssrc.into())
                    .is_some_and(|stream| {
                        stream.mid() == sample.mid
                            && stream.receiver_report_source_id() == sample.source_id
                    });
                if valid {
                    losses.push((*tid, sample));
                }
            }
            for sample in t.rtc.take_receiver_report_rtt() {
                // Resolve against the *current* native lifetime before touching
                // any logical subscription; queued old-SSRC/rebind samples die.
                let valid = t
                    .rtc
                    .direct_api()
                    .stream_tx(&sample.ssrc.into())
                    .is_some_and(|stream| {
                        stream.mid() == sample.mid
                            && stream.receiver_report_source_id() == sample.source_id
                    });
                if valid {
                    received.push((*tid, sample));
                }
            }
        }
        // Datagrams can run before the close timer in the same tick. The
        // decoder flush must not extend feedback beyond its deadline.
        for (tid, sample) in losses {
            let Some(di) = self.down_by_mid.get(&(tid, sample.mid)).copied() else {
                continue;
            };
            let Some(d) = self.downs.get_mut(di) else {
                continue;
            };
            if !d.bound_emitted
                || d.transport != Some(tid)
                || d.mid != Some(sample.mid)
                || d.close_deadline.is_some_and(|end| sample.received_at >= end)
            {
                continue;
            }
            if d.rr_source_id != Some(sample.source_id) {
                d.reset_report_source(Some(sample.source_id));
            }
            self.events.push(MediaEvent::ReceiverLoss {
                recovery_epoch: self.transports.get(&tid).map_or(0, |t| t.recovery_epoch),
                transport: tid,
                track: d.spec.track_sid.clone(),
                fraction_lost: sample.fraction_lost,
                received_at: sample.received_at,
            });
        }
        for (tid, sample) in received {
            let Some(di) = self.down_by_mid.get(&(tid, sample.mid)).copied() else {
                continue;
            };
            let Some(d) = self.downs.get_mut(di) else {
                continue;
            };
            if !d.bound_emitted
                || d.transport != Some(tid)
                || d.mid != Some(sample.mid)
                || d.close_deadline.is_some_and(|end| sample.received_at >= end)
            {
                continue;
            }
            if d.rr_source_id != Some(sample.source_id) {
                // A real native SSRC reset changed its lifetime while the same
                // subscription remained bound; old queued samples were fenced.
                d.reset_report_source(Some(sample.source_id));
            }
            if !d.observe_report_rtt(sample.sequence, sample.rtt_ms) {
                continue;
            }
            self.events.push(MediaEvent::SubscriberRtt {
                transport: tid,
                track: d.spec.track_sid.clone(),
                rtt_ms: sample.rtt_ms,
                received_at: sample.received_at,
            });
        }
    }
}
