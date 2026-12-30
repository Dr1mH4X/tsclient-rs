//! TeamSpeak 6 native screen-sharing control plane and signaling support (requires the `stream` feature).
//!
//! This module owns TS6 control commands and JSON signaling pass-through only (no WebRTC or media dependency).

mod emitter;
mod errors;
mod peer;
mod published;
mod streams;
mod types;
pub(crate) mod wire;

pub use errors::{
    StreamEndedError, StreamError, StreamJoinDeniedError, StreamPayloadTooLargeError,
    StreamTransportUnsupportedError, StreamsUnsupportedError,
};
pub use peer::{StreamView, ViewerPeer};
pub use published::{JoinRequest, PublishedStream, PublishedStreamEvent};
pub use streams::Streams;
pub use types::{
    IceCandidate, JoinAcceptOptions, JoinDenyOptions, JoinRequestCloseCause, JoinRequestClosed,
    JoinRequestEvent, JoinRequestEventName, JoinRequestState, Peer, PeerCloseCause, PeerClosed,
    PeerEvent, PeerEventName, PublishOptions, PublishedStreamEventName, RawSignal,
    StreamAccessibility, StreamEndCause, StreamEnded, StreamInfo, StreamSource, StreamStopOptions,
    StreamStoppedEvent, StreamTransport, StreamViewerEvent, StreamWarning, StreamWarningCode,
    StreamsClient, StreamsEvent, StreamsEventName, StreamsOptions, ViewerIdentity, WatchOptions,
    WatchTarget,
};
pub use wire::{StreamCommandName, StreamNotificationName};

#[cfg(test)]
mod tests;
