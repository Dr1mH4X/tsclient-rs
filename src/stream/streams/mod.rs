//! TS6 screen-share control plane state container and public `Streams` facade.

mod discovery;
mod hosts;
mod inbound;
mod session;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::client::{Client, ClientStatus, ClientWeak};
use crate::{Event, EventName, Unsubscribe};

use super::emitter::{EventHub, MAX_KEPT, StreamSubscription};
use super::errors::{StreamEndedError, StreamError, is_not_connected_client_error};
use super::peer::StreamView;
use super::published::PublishedStream;
use super::types::{
    PublishOptions, StreamEndCause, StreamInfo, StreamsEvent, StreamsEventName, StreamsOptions,
    WatchOptions, WatchTarget,
};

const DEFAULT_PUBLISH_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_WATCH_TIMEOUT_MS: u64 = 60_000;
const MAX_EARLY_SIGNALS: usize = MAX_KEPT;
const MAX_DENIED: usize = 1024;
const MAX_CLOSED_VIEWS: usize = 1024;
pub(crate) const GONE_GRACE_MS: u64 = 2_000;
pub(crate) const REFRESH_COOLDOWN_MS: u64 = 2_000;
const ANNOUNCE_WINDOW_MS: u64 = 5_000;
const MAX_ORPHANS: usize = 16;
const MAX_STOPPED: usize = 256;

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
        let tx = self.state.lock().unwrap().tx.take();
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
    discover_in_flight: HashMap<i32, usize>,
    last_discover_at: HashMap<i32, tokio::time::Instant>,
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
            discover_in_flight: HashMap::new(),
            last_discover_at: HashMap::new(),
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
            id,
            server_message,
            extra_message,
            failed_permission_id,
            failed_permission,
        } => Some(crate::ServerError {
            id: id.clone(),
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
    client: ClientWeak,
    state: Mutex<StreamsState>,
    hub: EventHub<StreamsEvent>,
    gone_grace: Duration,
    refresh_cooldown: Duration,
}

impl Drop for StreamsInner {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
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
    /// If the client is already connected and the view snapshot is ready, immediately scan members with
    /// `is_streaming == true` and trigger `requeststreaminfo`.
    pub fn new(client: &Client, options: StreamsOptions) -> Self {
        Self::build(
            client,
            options,
            Duration::from_millis(GONE_GRACE_MS),
            Duration::from_millis(REFRESH_COOLDOWN_MS),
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
            options,
            gone_grace,
            Duration::from_millis(REFRESH_COOLDOWN_MS),
        )
    }

    #[cfg(test)]
    pub(crate) fn new_with_refresh_cooldown(
        client: &Client,
        options: StreamsOptions,
        refresh_cooldown: Duration,
    ) -> Self {
        Self::build(
            client,
            options,
            Duration::from_millis(GONE_GRACE_MS),
            refresh_cooldown,
        )
    }

    #[cfg(test)]
    pub(crate) fn test_adopt_published(&self, info: StreamInfo) -> PublishedStream {
        let (published, event) = {
            let mut state = self.inner.state.lock().unwrap();
            self.inner.adopt(&mut state, info)
        };
        if let Some(ev) = event {
            let _ = self.inner.hub.emit(ev);
        }
        published
    }

    #[cfg(test)]
    pub(crate) fn test_has_published(&self, id: &str) -> bool {
        self.inner.state.lock().unwrap().published.contains_key(id)
    }

    #[cfg(test)]
    pub(crate) fn test_has_closed_views(&self) -> bool {
        !self.inner.state.lock().unwrap().closed_views.set.is_empty()
    }

    fn build(
        client: &Client,
        options: StreamsOptions,
        gone_grace: Duration,
        refresh_cooldown: Duration,
    ) -> Self {
        let inner = Arc::new(StreamsInner {
            client: client.weak_handle(),
            state: Mutex::new(StreamsState::new(options.remember_denied)),
            hub: EventHub::new(7, 2, streams_event_bucket),
            gone_grace,
            refresh_cooldown,
        });
        Self::register_client_hooks(client, &inner);
        if client.status() == ClientStatus::Connected {
            inner.scan_view_clients(false);
        }
        Self { inner }
    }

    fn register_client_hooks(client: &Client, inner: &Arc<StreamsInner>) {
        let mut subs = Vec::with_capacity(9);

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::Connected,
            Arc::new(move |_| {
                if let Some(streams) = weak.upgrade()
                    && !streams.state.lock().unwrap().disposed
                {
                    streams.scan_view_clients(false);
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::ViewReady,
            Arc::new(move |event| {
                if let Some(streams) = weak.upgrade()
                    && !streams.state.lock().unwrap().disposed
                    && matches!(event, Event::ViewReady(_))
                {
                    streams.scan_view_clients(false);
                }
            }),
        ));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::ViewChanged,
            Arc::new(move |event| {
                if let Some(streams) = weak.upgrade()
                    && !streams.state.lock().unwrap().disposed
                    && matches!(event, Event::ViewChanged(_))
                {
                    streams.scan_view_clients(false);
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
                if streams.state.lock().unwrap().disposed {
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
                if streams.state.lock().unwrap().disposed {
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
                        let mut state = streams.state.lock().unwrap();
                        if state.disposed {
                            return;
                        }
                        state.asked.remove(&leave.id);
                        state.last_discover_at.remove(&leave.id);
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
        subs.push(client.on_raw_notification_unsub(Arc::new(move |event| {
            let Some(streams) = weak.upgrade() else {
                return;
            };
            if !streams.state.lock().unwrap().disposed
                && matches!(event, Event::NotificationOverflow { .. })
            {
                streams.scan_view_clients(true);
            }
        })));

        let weak = Arc::downgrade(inner);
        subs.push(client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                if let Some(streams) = weak.upgrade()
                    && !streams.state.lock().unwrap().disposed
                {
                    streams.reset(StreamEndCause::Disconnected);
                }
            }),
        ));

        inner.state.lock().unwrap().subscriptions = subs;
    }

    /// Whether the current server declares the `STREAM_P2P` capability extension.
    pub fn supported(&self) -> bool {
        self.inner.supported()
    }

    /// Known active streams, in discovery order.
    pub fn list(&self) -> Vec<StreamInfo> {
        self.inner.state.lock().unwrap().list_infos()
    }

    /// Description of a known stream by ID.
    pub fn get(&self, id: &str) -> Option<StreamInfo> {
        self.inner.state.lock().unwrap().infos.get(id).cloned()
    }

    /// Actively query a client's stream info (`requeststreaminfo` with in-flight de-duplication and cooldown).
    pub fn refresh_client(&self, client_id: u16) {
        self.inner.refresh_client(i32::from(client_id));
    }

    /// Subscribe to [`StreamsEvent`] (`Error` and `Warning` keep up to 256 entries before the first subscriber).
    pub fn subscribe(&self) -> StreamSubscription<StreamsEvent> {
        self.inner.hub.subscribe()
    }

    /// Subscribe to a single [`StreamsEventName`] bucket without draining other buffered buckets.
    pub fn subscribe_event(&self, event: StreamsEventName) -> StreamSubscription<StreamsEvent> {
        self.inner.hub.subscribe_bucket(event.bucket())
    }

    /// Register a callback for a single [`StreamsEventName`] bucket (replaying buffered events for that bucket only).
    pub fn on(
        &self,
        event: StreamsEventName,
        listener: impl Fn(StreamsEvent) + Send + Sync + 'static,
    ) -> Unsubscribe {
        self.inner.hub.on_bucket(event.bucket(), Arc::new(listener))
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
            let mut state = self.inner.state.lock().unwrap();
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
