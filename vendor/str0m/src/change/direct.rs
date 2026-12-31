use std::sync::Arc;

use crate::Candidate;
use crate::IceCreds;
use crate::Rtc;
use crate::RtcError;
use crate::channel::ChannelId;
use crate::crypto::Fingerprint;
use crate::crypto::dtls::ProtocolVersion;
use crate::media::{Media, MediaKind};
use crate::rtp_::MidRid;
use crate::rtp_::{Mid, Rid, Ssrc};
use crate::sctp::{ChannelConfig, SctpInitData};
use crate::streams::{DEFAULT_RTX_CACHE_DURATION, DEFAULT_RTX_RATIO_CAP, StreamRx, StreamTx};

/// Direct change strategy.
///
/// Makes immediate changes to the Rtc session without any SDP OFFER/ANSWER. This
/// is an alternative to [`Rtc::sdp_api()`] for use cases when you don’t want to use SDP
/// (or when you want to write RTP directly).
///
/// To use the Direct API together with a browser client, you would need to make
/// the equivalent changes on the browser side by manually generating the correct
/// SDP OFFER/ANSWER to make the `RTCPeerConnection` match str0m's state.
///
/// To change str0m's state through the Direct API followed by the SDP API produce
/// an SDP OFFER is not a supported use case. Either pick SDP API and let str0m handle
/// the OFFER/ANSWER or use Direct API and deal with SDP manually. Not both.
///
/// <div class="warning"><b>This is a low level API.</b>
///
///  str0m normally guarantees that user input cannot cause panics.
///  However as an exception, the Direct API does allow the user to configure the
///  session in a way that is internally inconsistent. Such situations can
///  result in panics.
/// </div>
pub struct DirectApi<'a> {
    rtc: &'a mut Rtc,
}

impl<'a> DirectApi<'a> {
    /// Creates a new instance of the `DirectApi` struct with the specified `Rtc` instance.
    ///
    /// The `DirectApi` struct provides a high-level API for interacting with a WebRTC peer connection,
    /// and the `Rtc` instance provides low-level access to the underlying WebRTC functionality.
    pub fn new(rtc: &'a mut Rtc) -> Self {
        DirectApi { rtc }
    }

    /// Control outgoing absolute send time without changing the receive extension map.
    pub fn set_send_abs_time(&mut self, enabled: bool) {
        self.rtc.session.send_abs_time = enabled;
    }

    /// Sample the clock when serializing absolute send time. By default the
    /// timestamp follows the input clock, including in simulated sessions.
    /// Does not advance timers, pacing, or the transport feedback clock.
    pub fn set_abs_send_time_clock(&mut self, clock: Option<fn() -> std::time::Instant>) {
        self.rtc.session.abs_send_time_clock = clock;
    }

    /// Timestamp outgoing TWCC observations at serialization, independently of
    /// pacing deadlines and incoming packet times. Defaults to the input clock.
    pub fn set_twcc_send_clock(&mut self, clock: Option<fn() -> std::time::Instant>) {
        self.rtc.session.twcc_send_clock = clock;
    }

    /// Suppress outgoing transport sequence insertion only. Receiving TWCC,
    /// generating receiver feedback and negotiated SDP maps are unchanged.
    /// Defaults to true; the native BWE path must retain true.
    pub fn set_send_transport_cc(&mut self, enabled: bool) {
        self.rtc.session.set_send_transport_cc(enabled);
    }

    /// Mark TWCC as supplied by an interceptor rather than the pacer.
    /// Keep the wire extension but do not use it to authorize RTX probes.
    pub fn set_interceptor_twcc(&mut self, enabled: bool) {
        self.rtc.session.interceptor_twcc = enabled;
    }

    /// Limit frame assembly to negotiated primary SSRCs. An empty list
    /// enables source discovery for RID and undeclared receivers.
    pub fn set_depayload_sources(&mut self, mid: Mid, sources: &[u32]) {
        if let Some(media) = self.rtc.session.medias.iter_mut().find(|m| m.mid() == mid) {
            media.set_depayload_sources(sources);
            self.rtc.session.discard_withdrawn_sources(mid);
        }
    }

    /// Rotate receive telemetry and reset sender clocks and loss recovery for a new publication.
    /// RTP replay/sequence state, media negotiation and SCTP are preserved.
    pub fn restart_receive_traffic(&mut self, mid: Mid) {
        self.rtc.session.restart_receive_traffic(mid);
    }

    /// Apply a pure predicate to individual authenticated RTCP packets after
    /// whole-datagram admission. Bad framing discards the entire datagram.
    /// Rejected members never reach native or external feedback handlers.
    pub fn set_rtcp_packet_admission(&mut self, admission: Option<fn(&[u8]) -> bool>) {
        self.rtc.session.rtcp_packet_admission = admission;
    }

    /// Set an optional whole-datagram RTCP admission policy. Default is None,
    /// preserving native parsing behavior. Called only after successful SRTCP
    /// authentication/decryption, before any RTCP handler or feedback/statistic
    /// mutation. Returning false discards the complete datagram, never a prefix.
    /// The function must be synchronous and must not re-enter this Rtc.
    pub fn set_rtcp_admission(&mut self, admission: Option<fn(&[u8]) -> bool>) {
        self.rtc.session.set_rtcp_admission(admission);
    }

    /// Enable the actual RTP-send/authenticated-RTCP boundary for an external
    /// estimator, before first RTP output. Default false; does not enable native
    /// BWE, pacing, TWCC receiver feedback or raw media payload logging.
    pub fn set_send_side_feedback(&mut self, enabled: bool) {
        self.rtc.session.set_send_side_feedback(enabled);
    }

    /// Enable explicit output/repeated-packet-NACK observations. Default false.
    pub fn set_remote_feedback_meter(&mut self, enabled: bool) {
        self.rtc.session.set_remote_feedback_meter(enabled);
    }

    /// Number of oldest receiver estimates dropped by the explicit256-report
    /// bounded queue. Diagnostic only; no omitted report is invented or replayed.
    pub fn receiver_estimate_drops(&self) -> u64 {
        self.rtc.session.receiver_estimate_drops()
    }

    /// Last RTP output carrying absolute send time, excluding TWCC-only writes.
    pub fn last_abs_send_time(&self) -> Option<std::time::Instant> {
        self.rtc.session.last_abs_send_time
    }

    /// Latest RTP output stamped with absolute send time or TWCC across
    /// all streams, including repair packets and sources since removed.
    pub fn last_bwe_output(&self) -> Option<std::time::Instant> {
        self.rtc.session.last_bwe_output
    }

    /// Return RTP observations including bound video streams awaiting first output.
    /// Check last_output_at for evidence that a stream has sent packets.
    pub fn remote_feedback_stats(&self) -> Vec<crate::RemoteFeedbackStats> {
        self.rtc.session.remote_feedback_stats()
    }

    /// Request local blank RTX padding independently of GCC. Requires DTLS/SRTP
    /// and an existing negotiated sending RTX source. One request at a time;
    /// 512B..16MiB protected budget, finite1..100_000_000bps rate, duration(0,5s].
    /// Unused remainder under512B is not sent. No received-capacity claim.
    pub fn request_padding(
        &mut self,
        max_protected_bytes: u64,
        rate: crate::bwe::Bitrate,
        duration: std::time::Duration,
        now: std::time::Instant,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.rtc
            .session
            .request_padding(max_protected_bytes, rate, duration, now)
    }

    /// Authorize a bounded immediate probe burst, independent of normal pacing.
    /// Actual protected-byte budget is512B..16MiB, fixed duration(0,5s]. At most
    ///16packets can be output at the same logical Instant, then a real1ms yield
    /// is required. Media/RTX queues are preserved; no receive proof is produced.
    /// `mid` binds output to one m-line (the owner's reporting video stream);
    /// `None` leaves the request unbound. Binding never widens eligibility.
    pub fn request_padding_burst(
        &mut self,
        max_protected_bytes: u64,
        duration: std::time::Duration,
        now: std::time::Instant,
        mid: Option<crate::rtp_::Mid>,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.rtc
            .session
            .request_padding_burst(max_protected_bytes, duration, now, mid)
    }

    /// Probe with recent negotiated RTX media, falling back to full RTP
    /// padding if no retransmittable packets remain in the six-position window.
    pub fn request_receiver_probe(
        &mut self,
        bytes: u64,
        duration: std::time::Duration,
        now: std::time::Instant,
        mid: Option<crate::rtp_::Mid>,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.rtc.session.request_receiver_probe(bytes, duration, now, mid, false)
    }

    /// Service one application-owned TWCC probe bucket using the video
    /// sender's RTX history or padding. The caller disables automatic probing.
    pub fn request_allocator_probe(
        &mut self,
        bytes: u64,
        now: std::time::Instant,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.rtc.session.request_receiver_probe(
            bytes, std::time::Duration::from_secs(1), now, None, true,
        )
    }

    /// Send a bounded burst of full 255-byte RTP padding packets. The packet
    /// count is independent of extension lengths and the SRTP authentication tag.
    pub fn request_probe_packets(
        &mut self,
        packets: u64,
        duration: std::time::Duration,
        now: std::time::Instant,
        mid: Option<crate::rtp_::Mid>,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.rtc.session.request_probe_packets(packets, duration, now, mid)
    }

    /// Cancel only this active identity; repeated/old cancellation is a no-op.
    pub fn cancel_padding(&mut self, id: u64) -> bool {
        self.rtc.session.cancel_padding(id)
    }

    /// Actual locally produced protected bytes, not feedback or delivery proof.
    pub fn padding_status(&self) -> Option<crate::PaddingObservation> {
        self.rtc.session.padding_status()
    }

    /// Sets the ICE controlling flag for this peer connection.
    ///
    /// If `controlling` is `true`, this peer connection is set as the ICE controlling agent,
    /// meaning it will take the initiative to send connectivity checks and control the pace of
    /// connectivity checks sent between two peers during the ICE session.
    ///
    /// If `controlling` is `false`, this peer connection is set as the ICE controlled agent,
    /// meaning it will respond to connectivity checks sent by the controlling agent.
    pub fn set_ice_controlling(&mut self, controlling: bool) {
        self.rtc.ice.set_controlling(controlling);
    }

    /// Set the local ICE candidate preference policy before gathering candidates.
    pub fn set_ice_local_preference(&mut self, preference: impl crate::ice::LocalPreference) {
        self.rtc.ice.set_local_preference(preference);
    }

    /// Returns a reference to the local ICE credentials used by this peer connection.
    ///
    /// The ICE credentials consist of the username and password used by the ICE agent during
    /// the ICE session to authenticate and exchange connectivity checks with the remote peer.
    pub fn local_ice_credentials(&self) -> IceCreds {
        self.rtc.ice.local_credentials().clone()
    }

    /// Sets the local ICE credentials.
    pub fn set_local_ice_credentials(&mut self, local_ice_credentials: IceCreds) {
        self.rtc.ice.set_local_credentials(local_ice_credentials);
    }

    /// Sets the remote ICE credentials.
    pub fn set_remote_ice_credentials(&mut self, remote_ice_credentials: IceCreds) {
        self.rtc.ice.set_remote_credentials(remote_ice_credentials);
    }

    /// Invalidate a candidate and remove it from the connection.
    ///
    /// This is done for host candidates disappearing due to changes in the network
    /// interfaces like a WiFi disconnecting or changing IPs.
    ///
    /// It can also be used to invalidate _remote_ candidates, i.e. if the remote
    /// has signalled us that they have invalidated one of their candidates.
    ///
    /// Returns `true` if the candidate was found and invalidated.
    pub fn invalidate_candidate(&mut self, c: &Candidate) -> bool {
        self.rtc.ice.invalidate_candidate(c)
    }

    /// Returns a reference to the local DTLS fingerprint used by this peer connection.
    ///
    /// The DTLS fingerprint is a hash of the local SSL/TLS certificate used to authenticate the
    /// peer connection and establish a secure communication channel between the peers.
    pub fn local_dtls_fingerprint(&self) -> &Fingerprint {
        self.rtc.dtls.local_fingerprint()
    }

    /// Returns a reference to the remote DTLS fingerprint used by this peer connection.
    pub fn remote_dtls_fingerprint(&self) -> Option<&Fingerprint> {
        self.rtc.dtls.remote_fingerprint()
    }

    /// Returns the negotiated DTLS protocol version.
    ///
    /// Call this after receiving [`crate::Event::Connected`]
    /// to learn the negotiated DTLS version. Before the handshake completes,
    /// this may return `None`
    pub fn dtls_protocol_version(&self) -> Option<ProtocolVersion> {
        self.rtc.dtls.protocol_version()
    }

    /// Sets the remote DTLS fingerprint.
    pub fn set_remote_fingerprint(&mut self, dtls_fingerprint: Fingerprint) {
        self.rtc.remote_fingerprint = Some(dtls_fingerprint);
    }

    /// Start the DTLS subsystem.
    pub fn start_dtls(&mut self, active: bool) -> Result<(), RtcError> {
        self.rtc.init_dtls(active)
    }

    /// Start the SCTP over DTLS.
    ///
    /// When `client` is `true`, this side initiates the SCTP association as the
    /// connecting party.
    pub fn start_sctp(&mut self, client: bool) {
        self.rtc
            .try_init_sctp(client, None, None)
            .expect("starting SCTP should be infallible")
    }

    /// Start SCTP over DTLS using out-of-band SCTP INIT data.
    ///
    /// This is used for SNAP (SCTP Negotiation Acceleration Protocol), which
    /// allows skipping the 4-way SCTP handshake entirely once both peers have
    /// exchanged their SCTP INIT chunks out of band.
    ///
    /// The `sctp_init_data` must contain:
    ///
    /// 1. A local INIT chunk generated by calling
    ///    [`SctpInitData::local_init_chunk()`].
    /// 2. The remote INIT chunk set via [`SctpInitData::set_remote_init_chunk()`].
    ///
    /// This method returns an error unless both the local and remote INIT     
    /// chunks are present.
    ///
    /// This method is the SNAP-specific alternative to [`Self::start_sctp()`].
    ///
    /// # Example
    /// ```ignore
    /// use str0m::channel::SctpInitData;
    ///
    /// let mut init_data = SctpInitData::new();
    /// let local_init = init_data.local_init_chunk().unwrap();
    /// // ... exchange local_init via signaling, receive remote_init ...      
    /// init_data.set_remote_init_chunk(remote_init);
    /// rtc.direct_api().start_sctp_with_snap(false, init_data)?;
    /// ```
    pub fn start_sctp_with_snap(
        &mut self,
        client: bool,
        sctp_init_data: SctpInitData,
    ) -> Result<(), RtcError> {
        self.rtc.try_init_sctp(client, Some(sctp_init_data), None)
    }

    /// Create a new data channel.
    pub fn create_data_channel(&mut self, config: ChannelConfig) -> ChannelId {
        let id = self.rtc.chan.new_channel(&config);
        self.rtc.chan.confirm(id, config);
        id
    }

    /// Close a data channel.
    pub fn close_data_channel(&mut self, channel_id: ChannelId) {
        self.rtc.chan.close_channel(channel_id, &mut self.rtc.sctp);
    }

    /// Set whether to enable ice-lite.
    pub fn set_ice_lite(&mut self, ice_lite: bool) {
        self.rtc.ice.set_ice_lite(ice_lite);
    }

    /// Enable twcc feedback.
    pub fn enable_twcc_feedback(&mut self) {
        self.rtc.session.enable_twcc_feedback()
    }

    /// Use the LiveKit publisher's arrival-driven video TWCC reporting.
    ///
    /// Feedback still requires negotiated transport-cc.
    pub fn enable_livekit_publisher_twcc(&mut self) {
        self.rtc.session.enable_livekit_publisher_twcc()
    }

    /// Generate a ssrc that is not already used in session
    pub fn new_ssrc(&self) -> Ssrc {
        self.rtc.session.streams.new_ssrc()
    }

    /// Get the str0m `ChannelId` by an `sctp_stream_id`.
    ///
    /// This is useful when using out of band negotiated sctp stream id in
    /// [`Self::create_data_channel()`]
    pub fn channel_id_by_sctp_stream_id(&self, id: u16) -> Option<ChannelId> {
        self.rtc.chan.channel_id_by_stream_id(id)
    }

    /// Get the `sctp_stream_id` from a str0m `ChannelId`.
    ///
    /// This is useful when using out of band negotiated sctp stream id in
    /// [`Self::create_data_channel()`]
    pub fn sctp_stream_id_by_channel_id(&self, id: ChannelId) -> Option<u16> {
        self.rtc.chan.stream_id_by_channel_id(id)
    }

    /// Create a new `Media`.
    ///
    /// All streams belong to a media identified by a `mid`. This creates the media without
    /// doing any SDP dance.
    pub fn declare_media(&mut self, mid: Mid, kind: MediaKind) -> &mut Media {
        let max_index = self.rtc.session.medias.iter().map(|m| m.index()).max();

        let next_index = if let Some(max_index) = max_index {
            max_index + 1
        } else {
            0
        };

        let exts = self.rtc.session.exts.cloned_with_type(kind.is_audio());
        let m = Media::from_direct_api(mid, next_index, kind, exts);

        self.rtc.session.medias.push(m);
        self.rtc.session.medias.last_mut().unwrap()
    }

    /// Remove `Media`.
    ///
    /// Removes media and all streams belong to a media identified by a `mid`.
    pub fn remove_media(&mut self, mid: Mid) {
        self.rtc.session.remove_media(mid);
    }

    /// Remove the default Opus NACK for future m-lines on this connection.
    /// Already negotiated sending m-lines retain their feedback.
    pub fn disable_opus_nack(&mut self) {
        self.rtc.session.disable_opus_nack();
    }

    /// Turn RFC 2198 RED wrapping on or off on the send side at runtime.
    ///
    /// This only decides whether outgoing packets are wrapped in RED right now; it needs no
    /// renegotiation. Enabling has no effect on media where RED is not available. Returns whether
    /// the setting changed (`false` if the media does not exist or the value was already set).
    pub fn set_red_send(&mut self, mid: Mid, enabled: bool) -> bool {
        self.rtc.session.set_red_send(mid, enabled)
    }

    /// Allow incoming traffic from remote peer for the given SSRC.
    ///
    /// Can be called multiple times if the `rtx` is discovered later via RTP header extensions.
    pub fn expect_stream_rx(
        &mut self,
        ssrc: Ssrc,
        rtx: Option<Ssrc>,
        mid: Mid,
        rid: Option<Rid>,
    ) -> &mut StreamRx {
        let Some(_media) = self.rtc.session.media_by_mid(mid) else {
            panic!("No media declared for mid: {}", mid);
        };

        // By default we do not suppress nacks, this has to be called explicitly by the user of direct API.
        let suppress_nack = false;

        let midrid = MidRid(mid, rid);

        self.rtc.session.bind_receive_source(ssrc, rtx, midrid, suppress_nack)
    }

    /// Remove the receive stream for the given SSRC.
    ///
    /// Returns true if stream existed and was removed.
    pub fn remove_stream_rx(&mut self, ssrc: Ssrc) -> bool {
        self.rtc.session.remove_stream_rx(ssrc)
    }

    /// Obtain a receive stream.
    ///
    /// In RTP mode, the receive stream is used to signal keyframe requests.
    ///
    /// The stream must first be declared using [`DirectApi::expect_stream_rx`].
    pub fn stream_rx(&mut self, ssrc: &Ssrc) -> Option<&mut StreamRx> {
        self.rtc.session.streams.stream_rx(ssrc)
    }

    /// Obtain a recv stream by looking it up via mid/rid.
    pub fn stream_rx_by_mid(&mut self, mid: Mid, rid: Option<Rid>) -> Option<&mut StreamRx> {
        let midrid = MidRid(mid, rid);
        let session = &mut self.rtc.session;
        let media = session.medias.iter().find(|m| m.mid() == mid)?;
        session.streams.stream_rx_by_midrid(midrid, media)
    }

    /// Declare the intention to send data using the given SSRC.
    ///
    /// * Video resends require RTX. Opus with NACK feedback can resend the
    ///   original packet on the primary SSRC without an RTX PT/SSRC.
    ///
    /// Can be called multiple times without changing any internal state. However
    /// the RTX value is only picked up the first ever time we see a new SSRC.
    pub fn declare_stream_tx(
        &mut self,
        ssrc: Ssrc,
        rtx: Option<Ssrc>,
        mid: Mid,
        rid: Option<Rid>,
    ) -> &mut StreamTx {
        let Some(media) = self.rtc.session.media_by_mid_mut(mid) else {
            panic!("No media declared for mid: {}", mid);
        };

        let is_audio = media.kind().is_audio();

        let midrid = MidRid(mid, rid);

        // If there is a RID tx, declare it so we an use it in Writer API
        if let Some(rid) = rid {
            media.add_to_rid_tx(rid);
        }

        let stream = self
            .rtc
            .session
            .streams
            .declare_stream_tx(ssrc, rtx, midrid);

        let size = if is_audio {
            self.rtc.session.send_buffer_audio
        } else {
            self.rtc.session.send_buffer_video
        };

        stream.set_rtx_cache(size, DEFAULT_RTX_CACHE_DURATION, DEFAULT_RTX_RATIO_CAP);

        stream
    }

    /// Remove the transmit stream for the given SSRC.
    ///
    /// Returns true if stream existed and was removed.
    pub fn remove_stream_tx(&mut self, ssrc: Ssrc) -> bool {
        self.rtc.session.remove_stream_tx(ssrc)
    }

    /// Obtain a send stream to write RTP data directly.
    ///
    /// The stream must first be declared using [`DirectApi::declare_stream_tx`].
    pub fn stream_tx(&mut self, ssrc: &Ssrc) -> Option<&mut StreamTx> {
        self.rtc.session.streams.stream_tx(ssrc)
    }

    /// Obtain a send stream by looking it up via mid/rid.
    pub fn stream_tx_by_mid(&mut self, mid: Mid, rid: Option<Rid>) -> Option<&mut StreamTx> {
        let midrid = MidRid(mid, rid);
        self.rtc.session.streams.stream_tx_by_midrid(midrid)
    }

    /// Reset a transmit stream to use a new SSRC and optionally a new RTX SSRC.
    ///
    /// This changes the SSRC of an existing stream and resets all relevant state.
    /// Use this when you need to change the SSRC of an existing stream without creating a new one.
    ///
    /// If the stream has an RTX SSRC, `new_rtx` must be provided. If the stream doesn't
    /// have an RTX SSRC, `new_rtx` is ignored.
    ///
    /// Returns a reference to the updated stream or None if:
    /// - No stream was found for the given mid/rid
    /// - The new SSRC is the same as the current one (no change needed)
    /// - The new RTX SSRC is the same as the current one (no change needed)
    pub fn reset_stream_tx(
        &mut self,
        mid: Mid,
        rid: Option<Rid>,
        new_ssrc: Ssrc,
        new_rtx: Option<Ssrc>,
    ) -> Option<&mut StreamTx> {
        let midrid = MidRid(mid, rid);

        // Find the stream by mid/rid
        let stream = self.rtc.session.streams.stream_tx_by_midrid(midrid)?;

        // Don't change to the same SSRC
        if stream.ssrc() == new_ssrc {
            return None;
        }

        // If the stream has an RTX SSRC, New RTX must be provided and differ.
        // But it is allowed to start or turn off RTX.
        if stream.rtx().is_some() && stream.rtx() == new_rtx {
            return None;
        }

        // Reset the stream with the new SSRC and RTX
        stream.reset_ssrc(new_ssrc, new_rtx);

        // Return a reference to the updated stream
        Some(stream)
    }

    /// Send an application-specific feedback message (PSFB FMT=15, PT=206).
    ///
    /// The message is sent in its own standalone SRTCP compound datagram, prefixed
    /// with a Receiver Report for RFC 3550 compliance. The `sender_ssrc` is used as
    /// the RR's sender SSRC, which allows remote RTCP demuxers that route compound
    /// packets by the first SSRC to deliver the feedback to the correct media session.
    ///
    /// The `payload` is opaque and application-defined.
    pub fn send_app_specific_feedback(
        &mut self,
        sender_ssrc: Ssrc,
        media_ssrc: Ssrc,
        payload: impl Into<Arc<[u8]>>,
    ) {
        self.rtc
            .session
            .send_app_specific_feedback(sender_ssrc, media_ssrc, payload);
    }

    /// Send a Picture Loss Indication (PLI, PT=206 FMT=1) for a media stream,
    /// choosing the `sender_ssrc` of the outgoing RTCP feedback.
    ///
    /// The PLI is queued into the regular RTCP compound packet. The `sender_ssrc`
    /// sets the feedback packet's sender SSRC. `media_ssrc` is the SSRC of the
    /// stream a keyframe is requested for.
    ///
    /// Unlike requesting a keyframe on a local receive stream, this does not require a
    /// receive stream for `media_ssrc` and lets the caller choose the sender SSRC, so it
    /// can relay a keyframe request for a stream sourced by the remote peer.
    pub fn send_pli_feedback(&mut self, sender_ssrc: Ssrc, media_ssrc: Ssrc) {
        self.rtc.session.send_pli_feedback(sender_ssrc, media_ssrc);
    }
}
