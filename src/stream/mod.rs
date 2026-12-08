//! TeamSpeak 6 native screen-sharing control plane and signaling support (requires the `stream` feature).
//!
//! This module owns TS6 control commands and JSON signaling pass-through only (no WebRTC or media dependency).

mod emitter;
mod errors;
mod peer;
mod published;
mod streams;
mod types;
mod wire;

pub use emitter::StreamSubscription;
pub use errors::{
    MAX_COMMAND_LINE_BYTES, StreamEndedError, StreamError, StreamJoinDeniedError,
    StreamPayloadTooLargeError, StreamTransportUnsupportedError, StreamsUnsupportedError,
};
pub use peer::{StreamView, ViewerPeer};
pub use published::{JoinRequest, PublishedStream, PublishedStreamEvent};
pub use streams::Streams;
pub use types::{
    IceCandidate, JoinRequestCloseCause, JoinRequestEvent, JoinRequestState, PeerCloseCause,
    PeerClosed, PeerEvent, PublishOptions, RawSignal, StreamAccessibility, StreamEndCause,
    StreamEnded, StreamInfo, StreamSource, StreamStoppedEvent, StreamTransport, StreamViewerEvent,
    StreamWarning, StreamWarningCode, StreamsEvent, StreamsOptions, ViewerIdentity, WatchOptions,
    WatchTarget,
};
pub use wire::{ParsedSignal, has_audio_section, parse_signal};

#[cfg(test)]
mod tests;
