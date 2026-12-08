use crate::AbortSignal;

use super::errors::StreamError;

/// Stream capture source (`type` in `setupstream`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamSource {
    None,
    Camera,
    Screen,
    Window,
    Session,
    Unknown(u32),
}

impl StreamSource {
    /// Decode a capture source from its wire integer.
    pub const fn from_wire(value: u32) -> Self {
        match value {
            0 => Self::None,
            1 => Self::Camera,
            2 => Self::Screen,
            3 => Self::Window,
            4 => Self::Session,
            other => Self::Unknown(other),
        }
    }

    /// Wire integer for a known named value (used to validate `setupstream` arguments).
    pub const fn known_wire_code(self) -> Option<u32> {
        match self {
            Self::None => Some(0),
            Self::Camera => Some(1),
            Self::Screen => Some(2),
            Self::Window => Some(3),
            Self::Session => Some(4),
            Self::Unknown(_) => None,
        }
    }
}

/// Stream visibility (`accessibility` / `access`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamAccessibility {
    None,
    Public,
    Contacts,
    Private,
    Unknown(u32),
}

impl StreamAccessibility {
    /// Decode visibility from its wire integer.
    pub const fn from_wire(value: u32) -> Self {
        match value {
            0 => Self::None,
            1 => Self::Public,
            2 => Self::Contacts,
            3 => Self::Private,
            other => Self::Unknown(other),
        }
    }

    /// Wire integer for a known named value (used to validate `setupstream` arguments).
    pub const fn known_wire_code(self) -> Option<u32> {
        match self {
            Self::None => Some(0),
            Self::Public => Some(1),
            Self::Contacts => Some(2),
            Self::Private => Some(3),
            Self::Unknown(_) => None,
        }
    }
}

/// Media transport mode (`mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamTransport {
    P2p,
    Unknown(u32),
}

impl StreamTransport {
    /// Decode the transport mode from its wire integer; `0` means the server did not specify one.
    pub const fn from_wire(value: u32) -> Option<Self> {
        match value {
            0 => None,
            1 => Some(Self::P2p),
            other => Some(Self::Unknown(other)),
        }
    }
}

/// Known stream description (merged from `notifystreamstarted` and `notifystreaminfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamInfo {
    pub id: String,
    pub client_id: i32,
    pub name: String,
    pub source: Option<StreamSource>,
    pub audio: bool,
    pub bitrate: Option<i64>,
    pub accessibility: Option<StreamAccessibility>,
    pub transport: Option<StreamTransport>,
    pub viewer_limit: Option<i64>,
    pub viewers: Option<i64>,
}

/// Identity of a viewer requesting to watch a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewerIdentity {
    pub client_id: i32,
    pub uid: Option<String>,
    pub nickname: Option<String>,
}

/// ICE candidate payload passed through to the remote endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IceCandidate {
    pub candidate: String,
    pub sdp_mid: Option<String>,
    pub sdp_m_line_index: Option<u16>,
}

/// Unknown or custom-shaped signaling JSON, passed through unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSignal {
    pub cmd: String,
    pub args: Option<serde_json::Value>,
    pub json: String,
}

/// `Streams::new` construction config.
#[derive(Debug, Clone, Default)]
pub struct StreamsOptions {
    /// Remember denied viewers by UID (up to 1024) and ignore later requests from them without dispatching.
    pub remember_denied: bool,
}

/// Config for publishing a new stream (`Streams::publish`).
#[derive(Debug, Clone)]
pub struct PublishOptions {
    pub name: String,
    pub source: StreamSource,
    pub audio: bool,
    pub bitrate: u32,
    pub accessibility: StreamAccessibility,
    pub viewer_limit: u16,
    pub timeout_ms: Option<u64>,
    pub abort: Option<AbortSignal>,
}

impl Default for PublishOptions {
    fn default() -> Self {
        Self {
            name: String::new(),
            source: StreamSource::Screen,
            audio: false,
            bitrate: 1_500_000,
            accessibility: StreamAccessibility::Public,
            viewer_limit: 0,
            timeout_ms: None,
            abort: None,
        }
    }
}

impl PublishOptions {
    /// Build default publish arguments for a stream name (`screen` / `public` / `1_500_000` / no viewer limit).
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }
}

/// Config for requesting to watch a stream (`Streams::watch`).
#[derive(Debug, Clone, Default)]
pub struct WatchOptions {
    pub message: String,
    pub timeout_ms: Option<u64>,
    pub abort: Option<AbortSignal>,
}

/// Target for `Streams::watch`: a stream ID or a known [`StreamInfo`].
#[derive(Debug, Clone, Copy)]
pub enum WatchTarget<'a> {
    Id(&'a str),
    Info(&'a StreamInfo),
}

impl<'a> From<&'a str> for WatchTarget<'a> {
    fn from(value: &'a str) -> Self {
        Self::Id(value)
    }
}

impl<'a> From<&'a String> for WatchTarget<'a> {
    fn from(value: &'a String) -> Self {
        Self::Id(value.as_str())
    }
}

impl<'a> From<&'a StreamInfo> for WatchTarget<'a> {
    fn from(value: &'a StreamInfo) -> Self {
        Self::Info(value)
    }
}

/// Why a stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamEndCause {
    Stopped,
    Server,
    Gone,
    Disconnected,
    Disposed,
}

/// Payload of a `PublishedStream` end event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEnded {
    pub cause: StreamEndCause,
    pub reason: u32,
}

/// Why a signaling peer handle ([`crate::stream::ViewerPeer`] / [`crate::stream::StreamView`]) closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PeerCloseCause {
    Closed,
    Left,
    Stopped,
    Disconnected,
    Disposed,
}

/// Payload of a signaling peer close event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerClosed {
    pub cause: PeerCloseCause,
    pub reason: Option<u32>,
}

/// Current `JoinRequest` state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinRequestState {
    Pending,
    Accepted,
    Denied,
    Withdrawn,
    Ended,
    Failed,
}

/// Why a `JoinRequest` closed early.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinRequestCloseCause {
    Withdrawn,
    Ended,
}

/// Static check warning code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamWarningCode {
    OfferWithoutAudio,
}

/// Non-fatal warning emitted by `Streams`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamWarning {
    pub code: StreamWarningCode,
    pub stream_id: String,
    pub client_id: i32,
    pub message: String,
}

/// Viewer joined/left a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamViewerEvent {
    pub info: StreamInfo,
    pub client_id: i32,
}

/// Stream stopped event (dispatched on the `Streams` bus).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamStoppedEvent {
    pub info: StreamInfo,
    pub cause: StreamEndCause,
    pub reason: u32,
}

/// Public `Streams` event.
#[derive(Debug, Clone)]
pub enum StreamsEvent {
    Started(StreamInfo),
    Updated(StreamInfo),
    Stopped(StreamStoppedEvent),
    ViewerJoined(StreamViewerEvent),
    ViewerLeft(StreamViewerEvent),
    Error(StreamError),
    Warning(StreamWarning),
}

/// Signaling and close events received by `ViewerPeer` / `StreamView`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerEvent {
    Offer(String),
    Answer(String),
    Candidate(IceCandidate),
    Signal(RawSignal),
    Closed(PeerClosed),
}

/// `JoinRequest` lifecycle event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinRequestEvent {
    Closed { cause: JoinRequestCloseCause },
}
