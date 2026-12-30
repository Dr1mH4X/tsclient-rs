//! TS6 screen-share control plane state container and public `Streams` facade.

mod discovery;
mod hosts;
mod inbound;
mod session;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::client::capabilities::{ServerCapabilities, unknown_server_capabilities};
use crate::client::{Client, ClientStatus, ClientWeak};
use crate::core::command::{CommandOptions, CommandRequest, OnSentCallback};
use crate::{ClientInfo, Event, EventName, Unsubscribe};

use super::emitter::{EventHub, MAX_KEPT};
use super::errors::{StreamEndedError, StreamError, is_not_connected_client_error};
use super::peer::StreamView;
use super::published::PublishedStream;
use super::types::{
    PublishOptions, StreamEndCause, StreamInfo, StreamsClient, StreamsEvent, StreamsEventName,
    StreamsOptions, WatchOptions, WatchTarget,
};

const DEFAULT_PUBLISH_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_WATCH_TIMEOUT_MS: u64 = 60_000;
const MAX_EARLY_SIGNALS: usize = MAX_KEPT;
const MAX_DENIED: usize = 1024;
const MAX_CLOSED_VIEWS: usize = 1024;
pub(crate) const GONE_GRACE_MS: u64 = 2_000;
const ANNOUNCE_WINDOW_MS: u64 = 5_000;
const MAX_ORPHANS: usize = 16;
const MAX_STOPPED: usize = 256;

#[derive(Clone)]
pub(super) enum ClientBackend {
    Voice(ClientWeak),
    Custom(Arc<dyn StreamsClient>),
}

impl ClientBackend {
    pub(super) fn status(&self) -> ClientStatus {
        match self {
            Self::Voice(weak) => weak
                .upgrade()
                .map_or(ClientStatus::Disconnected, |h| h.status()),
            Self::Custom(client) => client.status(),
        }
    }

    pub(super) fn client_id(&self) -> i32 {
        match self {
            Self::Voice(weak) => weak.upgrade().map_or(0, |h| h.client_id()),
            Self::Custom(client) => i32::from(client.client_id()),
        }
    }

    pub(super) fn server_capabilities(&self) -> ServerCapabilities {
        match self {
            Self::Voice(weak) => weak
                .upgrade()
                .map(|h| h.server_capabilities())
                .unwrap_or_else(unknown_server_capabilities),
            Self::Custom(client) => client.server_capabilities(),
        }
    }

    pub(super) fn view_client(&self, clid: i32) -> Option<ClientInfo> {
        match self {
            Self::Voice(weak) => weak.upgrade().and_then(|h| h.client(clid)),
            Self::Custom(client) => client.view().and_then(|v| v.client(clid)),
        }
    }

    pub(super) async fn exec_command(
        &self,
        request: CommandRequest,
        cmd: &str,
        default_timeout_ms: u64,
        sent_flag: Option<Arc<AtomicBool>>,
        options: Option<&CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, crate::Error> {
        match self {
            Self::Voice(weak) => {
                let Some(handle) = weak.upgrade() else {
                    return Err(crate::Error::not_connected());
                };
                handle
                    .exec_command_for_stream(
                        cmd,
                        default_timeout_ms,
                        sent_flag,
                        options,
                        request.voice_response,
                    )
                    .await
            }
            Self::Custom(client) => {
                let timeout_ms = options
                    .and_then(|o| o.timeout_ms)
                    .unwrap_or(default_timeout_ms);
                let user_on_sent = options.and_then(|o| o.on_sent.clone());
                let on_sent: Option<OnSentCallback> = match (sent_flag, user_on_sent) {
                    (Some(flag), Some(cb)) => Some(Arc::new(move || {
                        flag.store(true, std::sync::atomic::Ordering::Release);
                        cb();
                    })),
                    (Some(flag), None) => Some(Arc::new(move || {
                        flag.store(true, std::sync::atomic::Ordering::Release);
                    })),
                    (None, Some(cb)) => Some(cb),
                    (None, None) => None,
                };
                let signal = options.and_then(|o| o.signal.clone());
                client
                    .send(
                        request,
                        Some(CommandOptions {
                            signal,
                            timeout_ms: Some(timeout_ms),
                            on_sent,
                        }),
                    )
                    .await
            }
        }
    }
}

struct BoundedSet<T> {
    max: usize,
    order: VecDeque<T>,
    set: HashSet<T>,
}

impl<T: Eq + std::hash::Hash + Clone> BoundedSet<T> {
    fn new(max: usize) -> Self {
        Self {
            max,
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn contains(&self, item: &T) -> bool {
        self.set.contains(item)
    }

    fn insert(&mut self, item: T) {
        if self.set.contains(&item) {
            self.order.retain(|existing| existing != &item);
        } else {
            self.set.insert(item.clone());
        }
        self.order.push_back(item);
        while self.order.len() > self.max {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
    }

    fn remove(&mut self, item: &T) {
        if self.set.remove(item) {
            self.order.retain(|existing| existing != item);
        }
    }

    fn clear(&mut self) {
        self.order.clear();
        self.set.clear();
    }
}

struct GoneTimerEntry {
    token: u64,
    handle: tokio::task::JoinHandle<()>,
}

struct PublishAttemptState {
    tx: Option<oneshot::Sender<Result<PublishedStream, StreamError>>>,
    abandoned: bool,
    reset: bool,
    adopted_id: Option<String>,
}

struct PublishAttempt {
    state: Mutex<PublishAttemptState>,
}

impl PublishAttempt {
    fn new(tx: oneshot::Sender<Result<PublishedStream, StreamError>>) -> Self {
        Self {
            state: Mutex::new(PublishAttemptState {
                tx: Some(tx),
                abandoned: false,
                reset: false,
                adopted_id: None,
            }),
        }
    }

    fn resolve(&self, value: Result<PublishedStream, StreamError>) {
        let tx = self.state.lock().tx.take();
        if let Some(tx) = tx {
            let _ = tx.send(value);
        }
    }
}

struct WatchEntry {
    token: u64,
    streamer: i32,
    early: Vec<String>,
    overflowed: bool,
    view: Option<StreamView>,
    settled_tx: Option<oneshot::Sender<Result<StreamView, StreamError>>>,
}

impl WatchEntry {
    fn resolve(&mut self, value: Result<StreamView, StreamError>) {
        if let Some(tx) = self.settled_tx.take() {
            let _ = tx.send(value);
        }
    }
}

struct StreamsState {
    disposed: bool,
    remember_denied: bool,
    subscriptions: Vec<Unsubscribe>,
    infos: HashMap<String, StreamInfo>,
    info_order: Vec<String>,
    asked: HashSet<i32>,
    next_gone_token: u64,
    gone_timers: HashMap<i32, GoneTimerEntry>,
    published: HashMap<String, PublishedStream>,
    next_watch_token: u64,
    watching: HashMap<String, WatchEntry>,
    denied: BoundedSet<String>,
    closed_views: BoundedSet<String>,
    next_attempt_id: u64,
    publishing: HashMap<u64, Arc<PublishAttempt>>,
    orphans: BoundedSet<String>,
    stopped: BoundedSet<String>,
}

impl StreamsState {
    fn new(remember_denied: bool) -> Self {
        Self {
            disposed: false,
            remember_denied,
            subscriptions: Vec::new(),
            infos: HashMap::new(),
            info_order: Vec::new(),
            asked: HashSet::new(),
            next_gone_token: 0,
            gone_timers: HashMap::new(),
            published: HashMap::new(),
            next_watch_token: 0,
            watching: HashMap::new(),
            denied: BoundedSet::new(MAX_DENIED),
            closed_views: BoundedSet::new(MAX_CLOSED_VIEWS),
            next_attempt_id: 0,
            publishing: HashMap::new(),
            orphans: BoundedSet::new(MAX_ORPHANS),
            stopped: BoundedSet::new(MAX_STOPPED),
        }
    }

    fn insert_info(&mut self, info: StreamInfo) -> Option<StreamInfo> {
        let prev = self.infos.insert(info.id.clone(), info.clone());
        if prev.is_none() {
            self.info_order.push(info.id);
        }
        prev
    }

    fn remove_info(&mut self, id: &str) -> Option<StreamInfo> {
        let removed = self.infos.remove(id);
        if removed.is_some() {
            self.info_order.retain(|existing| existing != id);
        }
        removed
    }

    fn has_streams_for_client(&self, clid: i32) -> bool {
        self.infos.values().any(|info| info.client_id == clid)
    }

    fn list_infos(&self) -> Vec<StreamInfo> {
        self.info_order
            .iter()
            .filter_map(|id| self.infos.get(id).cloned())
            .collect()
    }
}

fn streams_event_bucket(event: &StreamsEvent) -> usize {
    match event {
        StreamsEvent::Error(_) => StreamsEventName::Error.bucket(),
        StreamsEvent::Warning(_) => StreamsEventName::Warning.bucket(),
        StreamsEvent::Started(_) => StreamsEventName::Started.bucket(),
        StreamsEvent::Updated(_) => StreamsEventName::Updated.bucket(),
        StreamsEvent::Stopped(_) => StreamsEventName::Stopped.bucket(),
        StreamsEvent::ViewerJoined(_) => StreamsEventName::ViewerJoined.bucket(),
        StreamsEvent::ViewerLeft(_) => StreamsEventName::ViewerLeft.bucket(),
    }
}

fn server_error_of(err: &crate::Error) -> Option<crate::ServerError> {
    match err {
        crate::Error::ServerError {
            code,
            server_message,
            extra_message,
            failed_permission_id,
            failed_permission,
        } => Some(crate::ServerError {
            code: *code,
            server_message: server_message.clone(),
            extra_message: extra_message.clone(),
            failed_permission_id: *failed_permission_id,
            failed_permission: failed_permission.clone(),
        }),
        _ => None,
    }
}

fn translate_stream_error(err: crate::Error, stream_id: Option<&str>) -> StreamError {
    if is_not_connected_client_error(&err) {
        return StreamError::NotConnected;
    }
    if let Some(id) = stream_id
        && let Some(server_err) = server_error_of(&err)
        && server_err.error_code() == Some(crate::ErrorCode::StreamNotFound)
    {
        return StreamEndedError {
            stream_id: id.to_string(),
            cause: Some(Box::new(server_err)),
        }
        .into();
    }
    StreamError::Client(err)
}

pub(crate) struct StreamsInner {
    client: ClientBackend,
    state: Mutex<StreamsState>,
    hub: EventHub<StreamsEvent>,
    gone_grace: Duration,
}

impl Drop for StreamsInner {
    fn drop(&mut self) {
        let mut state = self.state.lock();
        for unsub in state.subscriptions.drain(..) {
            unsub.unsubscribe();
        }
        for (_, entry) in state.gone_timers.drain() {
            entry.handle.abort();
        }
    }
}

/// TeamSpeak 6 screen-sharing control plane and signaling manager, mounted independently on a [`Client`].
#[derive(Clone)]
pub struct Streams {
    inner: Arc<StreamsInner>,
}

impl std::fmt::Debug for Streams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Streams")
            .field("supported", &self.supported())
            .finish()
    }
}

impl Streams {
    /// Mount on a [`Client`] and register the auto-discovery and notification callbacks.
    ///
    /// If the client is already connected and exposes a view, immediately scan members with
    /// `is_streaming == Some(true)` and trigger `requeststreaminfo`.
    pub fn new(client: &Client, options: StreamsOptions) -> Self {
        Self::build(
            client,
            ClientBackend::Voice(client.weak_handle()),
            options,
            Duration::from_millis(GONE_GRACE_MS),
        )
    }

    /// Mount on any [`StreamsClient`] implementation (such as a test double with or without a view).
    pub fn from_client(client: Arc<dyn StreamsClient>, options: StreamsOptions) -> Self {
        Self::build(
            client.as_ref(),
            ClientBackend::Custom(Arc::clone(&client)),
            options,
            Duration::from_millis(GONE_GRACE_MS),
        )
    }

    #[cfg(test)]
    pub(crate) fn new_with_grace(
        client: &Client,
        options: StreamsOptions,
        gone_grace: Duration,
    ) -> Self {
        Self::build(
            client,
            ClientBackend::Voice(client.weak_handle()),
            options,
            gone_grace,
        )
    }

    #[cfg(test)]
    pub(crate) fn test_adopt_published(&self, info: StreamInfo) -> PublishedStream {
        let (published, event) = {
            let mut state = self.inner.state.lock();
            self.inner.adopt(&mut state, info)
        };
        if let Some(ev) = event {
            let _ = self.inner.hub.emit(ev);
        }
        published
    }

    #[cfg(test)]
    pub(crate) fn test_has_published(&self, id: &str) -> bool {
        self.inner.state.lock().published.contains_key(id)
    }

    #[cfg(test)]
    pub(crate) fn test_has_closed_views(&self) -> bool {
        !self.inner.state.lock().closed_views.set.is_empty()
    }

    fn build(
        client: &dyn StreamsClient,
        backend: ClientBackend,
        options: StreamsOptions,
        gone_grace: Duration,
    ) -> Self {
        let inner = Arc::new(StreamsInner {
            client: backend,
            state: Mutex::new(StreamsState::new(options.remember_denied)),
            hub: EventHub::new(7, 2, streams_event_bucket),
            gone_grace,
        });
        Self::register_client_hooks(client, &inner);
        if client.status() == ClientStatus::Connected
            && let Some(view) = client.view()
        {
            inner.scan_initial_view(&view);
        }
        Self { inner }
    }

    fn register_client_hooks(client: &dyn StreamsClient, inner: &Arc<StreamsInner>) {
        let mut subs = Vec::with_capacity(5);

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::Notification,
            Arc::new(move |event| {
                let Some(streams) = weak.upgrade() else {
                    return;
                };
                if let Event::Notification(ev) = event {
                    streams.on_notification(&ev.name, &ev.params);
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::ClientEnter,
            Arc::new(move |event| {
                let Some(streams) = weak.upgrade() else {
                    return;
                };
                if streams.state.lock().disposed {
                    return;
                }
                if let Event::ClientEnter(ev) = event {
                    let info = ev.client;
                    if let Some(streaming) = info.is_streaming {
                        if streaming {
                            streams.cancel_gone(info.id);
                            streams.discover(info.id);
                        } else {
                            streams.forget(info.id);
                        }
                    }
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::ClientUpdated,
            Arc::new(move |event| {
                let Some(streams) = weak.upgrade() else {
                    return;
                };
                if streams.state.lock().disposed {
                    return;
                }
                if let Event::ClientUpdated(ev) = event
                    && let Some(&streaming) = ev.changes.is_streaming.value()
                {
                    if streaming {
                        streams.cancel_gone(ev.id);
                        streams.discover(ev.id);
                    } else {
                        streams.forget(ev.id);
                    }
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::ClientLeave,
            Arc::new(move |event| {
                let Some(streams) = weak.upgrade() else {
                    return;
                };
                if let Event::ClientLeave(leave) = event {
                    let published: Vec<PublishedStream> = {
                        let mut state = streams.state.lock();
                        if state.disposed {
                            return;
                        }
                        state.asked.remove(&leave.id);
                        state.published.values().cloned().collect()
                    };
                    for stream in published {
                        stream.inner.drop_pending(leave.id);
                    }
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                if let Some(streams) = weak.upgrade()
                    && !streams.state.lock().disposed
                {
                    streams.reset(StreamEndCause::Disconnected);
                }
            }),
        ));

        inner.state.lock().subscriptions = subs;
    }

    /// Whether the current server declares the `STREAM_P2P` capability extension.
    pub fn supported(&self) -> bool {
        self.inner.supported()
    }

    /// Known active streams, in discovery order.
    pub fn list(&self) -> Vec<StreamInfo> {
        self.inner.state.lock().list_infos()
    }

    /// Description of a known stream by ID.
    pub fn get(&self, id: &str) -> Option<StreamInfo> {
        self.inner.state.lock().infos.get(id).cloned()
    }

    /// Register a callback for a single [`StreamsEventName`] bucket (replaying buffered events for that bucket only).
    pub fn on(
        &self,
        event: StreamsEventName,
        listener: impl Fn(StreamsEvent) + Send + Sync + 'static,
    ) -> Unsubscribe {
        self.inner.hub.on(event.bucket(), Arc::new(listener))
    }

    /// Start a new screen/window/camera stream.
    pub async fn publish(&self, options: PublishOptions) -> Result<PublishedStream, StreamError> {
        self.inner.publish(options).await
    }

    /// Request to watch a stream and return a [`StreamView`] carrying the initial SDP `offer` once the publisher accepts.
    pub async fn watch<'a, T: Into<WatchTarget<'a>>>(
        &self,
        target: T,
        options: WatchOptions,
    ) -> Result<StreamView, StreamError> {
        self.inner.watch(target.into(), options).await
    }

    /// Stop listening to clients and clean up every local stream session; while still connected it makes a best effort to send
    /// `stopstream` and `joinstreamrequest is_remove=1`.
    pub fn dispose(&self) {
        let subs = {
            let mut state = self.inner.state.lock();
            if state.disposed {
                return;
            }
            state.disposed = true;
            std::mem::take(&mut state.subscriptions)
        };
        for unsub in subs {
            unsub.unsubscribe();
        }
        self.inner.reset(StreamEndCause::Disposed);
    }
}
