//! SFU media engine of the LiveKit-compatible server, built on str0m 0.24.1 using the
//! frame-level `MediaData` API (not `rtp_mode`).
//!
//! One [`MediaEngine`] owns every str0m `Rtc` of one room and forwards media
//! synchronously inside the room task: no locks, no threads, bounded buffers. The room
//! talks to it with [`rtc_core::media_api::MediaCommand`]s and drains
//! [`rtc_core::media_api::MediaEvent`]s after every step (M-02).
//!
//! Behaviour references: `livekit-rs-docs/impl-notes/sfu-media.md` and
//! `livekit-rs-docs/impl-notes/signaling.md` §3 and §7.
//!
//! This crate must not depend on any `lk-*` crate (ARCH-01).

mod allocator;
mod blank;
mod audio_level;
mod av1;
mod av1_packet_forward;
mod codecs;
mod data_fanout;
mod data_fanout_cpu;
mod data_track_writer;
mod debug;
mod downtrack;
mod dynacast;
mod engine;
mod error;
mod fec_flow;
mod fec_send_flow;
mod feedback;
mod flexfec;
/// Sender-side FlexFEC-03: the sealed v1.14.1 protection logic, group rules and pion port.
/// Split from the receive-side `flexfec` module because the two halves are graded by
/// different oracles (`tests/oracles/flexfec-03` and `flexfec-03-encode`).
mod flexfec_rate_table;
mod flexfec_tx;
mod forward;
mod forward_timing;
mod ice_fallback;
mod layers;
mod net;
mod one_dd_forward;
mod ordinary_data_writer;
mod probe_controller;
mod quality;
mod red_chain;
/// Deterministic receiver-estimate policy, consumed by the Remote feedback owner.
pub mod remote_bwe;
mod sdp_munge;
/// Application-owned send-side BWE for `use_send_side_bwe`, see its module header.
/// In native mode it is currently the Go-parity estimator observer: it consumes
/// the real vendor TWCC observations but does not own the allocation yet.
pub(crate) mod send_side_bwe;
mod signaling;
mod slab;
mod stream_tracker;
mod subscriber_rtt;
mod svc;
mod transport;
mod uptrack;
mod video_dimensions;

pub use engine::{PeerConnectionCounters, ServiceOperation, EngineStats, FecCounters, MediaEngine, MediaEngineConfig};
pub use error::MediaError;
pub use signaling::remote_sdp_within_limits;
pub use net::{Datagram, IceCredentials, LocalCandidate, PacketOut, Proto};

#[cfg(test)]
mod regression;
#[cfg(test)]
mod warp;

/// Native RTC semantic parser; HTTP preflight separately uses the pinned Pion grammar.
pub fn validate_native_offer(offer: &str) -> Result<(), String> {
    str0m::change::SdpOffer::from_sdp_string(offer)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub mod pion_gcc;

mod codec_receivers;

mod receiver_traffic;

mod packet_trailer;
mod temporal_packet;
mod temporal_rate;

mod dd_fallback;
