use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::core::command::{CommandExecutor, CommandOptions};
use crate::core::types::EventHandler;
use crate::{
    AbortSignal, Client, ClientID, ClientStatus, EventName, ServerCapabilities, ServerView,
    Unsubscribe,
};

use super::errors::StreamError;

/// Client surface required by `Streams` (mirrors `teamspeak-js`'s `StreamsClient`).
pub trait StreamsClient: CommandExecutor {
    fn status(&self) -> ClientStatus;
    fn client_id(&self) -> ClientID;
    fn server_capabilities(&self) -> ServerCapabilities;

    /// Known clients in view; defaults to `None` so a minimal stand-in need not provide a view.
    fn view(&self) -> Option<ServerView> {
        None
    }

    /// Subscribe to a client event (`Notification`, `ClientEnter`, `ClientUpdated`, `ClientLeave`, `Disconnected`).
    fn on(&self, event: EventName, listener: EventHandler) -> Unsubscribe;
}

impl StreamsClient for Client {
    fn status(&self) -> ClientStatus {
        Client::status(self)
    }

    fn client_id(&self) -> ClientID {
        u16::try_from(Client::client_id(self)).unwrap_or(0)
    }

    fn server_capabilities(&self) -> ServerCapabilities {
        Client::server_capabilities(self)
    }

    fn view(&self) -> Option<ServerView> {
        Some(Client::view(self))
    }

    fn on(&self, event: EventName, listener: EventHandler) -> Unsubscribe {
        Client::on(self, event, listener)
    }
}

/// Shared signaling peer interface implemented by [`crate::stream::ViewerPeer`] and [`crate::stream::StreamView`].
pub trait Peer {
    fn stream_id(&self) -> &str;
    fn client_id(&self) -> i32;
    fn closed(&self) -> bool;
    fn on(
        &self,
        event: PeerEventName,
        listener: Arc<dyn Fn(PeerEvent) + Send + Sync>,
    ) -> Unsubscribe;
    fn send_candidate<'a>(
        &'a self,
        candidate: &'a IceCandidate,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>>;
    fn send_signal<'a>(
        &'a self,
        cmd: &'a str,
        args: serde_json::Value,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>>;
    fn close<'a>(
        &'a self,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>>;
}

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
    /// Decode the transport mode from its wire integer (`1` is P2P; every other wire number, including `0`, is preserved as `Unknown`).
    pub const fn from_wire(value: u32) -> Option<Self> {
        match value {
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

impl JoinRequestState {
    /// Canonical lowercase state name matching `teamspeak-js` (`"pending"`, `"accepted"`, etc.).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Denied => "denied",
            Self::Withdrawn => "withdrawn",
            Self::Ended => "ended",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for JoinRequestState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a `JoinRequest` closed early.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinRequestCloseCause {
    Withdrawn,
    Ended,
}

/// Payload of a `JoinRequest` close event (mirrors `teamspeak-js`'s `JoinRequestClosed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinRequestClosed {
    pub cause: JoinRequestCloseCause,
}

/// Options for [`crate::stream::JoinRequest::accept_with_options`] (mirrors `teamspeak-js`'s `JoinAcceptOptions`).
#[derive(Debug, Clone, Default)]
pub struct JoinAcceptOptions {
    pub message: String,
    pub command: CommandOptions,
}

/// Options for [`crate::stream::JoinRequest::deny_with_options`] (mirrors `teamspeak-js`'s `JoinDenyOptions`).
#[derive(Debug, Clone, Default)]
pub struct JoinDenyOptions {
    pub reason: String,
    pub command: CommandOptions,
}

/// Options for [`crate::stream::PublishedStream::stop_with_options`] (mirrors `teamspeak-js`'s `StreamStopOptions`).
#[derive(Debug, Clone, Default)]
pub struct StreamStopOptions {
    pub reason: u32,
    pub command: CommandOptions,
}

/// Event names for `Streams` (mirrors `teamspeak-js`'s `StreamsEventName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamsEventName {
    Started,
    Updated,
    Stopped,
    ViewerJoined,
    ViewerLeft,
    Error,
    Warning,
}

impl StreamsEventName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Updated => "updated",
            Self::Stopped => "stopped",
            Self::ViewerJoined => "viewerJoined",
            Self::ViewerLeft => "viewerLeft",
            Self::Error => "error",
            Self::Warning => "warning",
        }
    }

    pub(crate) const fn bucket(self) -> usize {
        match self {
            Self::Error => 0,
            Self::Warning => 1,
            Self::Started => 2,
            Self::Updated => 3,
            Self::Stopped => 4,
            Self::ViewerJoined => 5,
            Self::ViewerLeft => 6,
        }
    }
}

impl fmt::Display for StreamsEventName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Event names for `PublishedStream` (mirrors `teamspeak-js`'s `PublishedStreamEventName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PublishedStreamEventName {
    Request,
    Ended,
}

impl PublishedStreamEventName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Ended => "ended",
        }
    }

    pub(crate) const fn bucket(self) -> usize {
        match self {
            Self::Request => 0,
            Self::Ended => 1,
        }
    }
}

impl fmt::Display for PublishedStreamEventName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Event names for `ViewerPeer` and `StreamView` (mirrors `teamspeak-js`'s `PeerEventName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PeerEventName {
    Offer,
    Answer,
    Candidate,
    Signal,
    Closed,
}

impl PeerEventName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Offer => "offer",
            Self::Answer => "answer",
            Self::Candidate => "candidate",
            Self::Signal => "signal",
            Self::Closed => "closed",
        }
    }

    pub(crate) const fn bucket(self) -> usize {
        match self {
            Self::Offer => 0,
            Self::Answer => 1,
            Self::Candidate => 2,
            Self::Signal => 3,
            Self::Closed => 4,
        }
    }
}

impl fmt::Display for PeerEventName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Event names for `JoinRequest` (mirrors `teamspeak-js`'s `JoinRequestEventName`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinRequestEventName {
    Closed,
}

impl JoinRequestEventName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
        }
    }

    pub(crate) const fn bucket(self) -> usize {
        match self {
            Self::Closed => 0,
        }
    }
}

impl fmt::Display for JoinRequestEventName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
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
