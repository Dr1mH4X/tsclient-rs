//! Unified ordered event dispatcher, `Unsubscribe`, `on`/`once`/`events` iterator,
//! and legacy `on_*` registrations — mirrors `teamspeak-js/src/client/client.ts` events.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot, watch};

use crate::Error;
use crate::core::events::build_event_chain;
use crate::core::types::{
    AbortSignal, ConnectedEvent, DisconnectedEvent, Event, EventHandler, EventMiddleware,
    EventName, Logger, ViewChangedEvent,
};

use super::{Client, ClientInner};

/// Per-handle capacity of the voice/serial queue (`MAX_PENDING_DELIVERIES` in JS).
pub(super) const MAX_QUEUED_SERIAL_EVENTS: usize = 256;

/// Cap on raw notifications queued per handler; past it the queue resets
/// and signals an overflow event instead of dropping individual signaling packets.
pub(super) const MAX_QUEUED_RAW_NOTIFICATIONS: usize = 256;

/// Minimum interval between voice-drop warning logs (mirrors JS `VOICE_DROP_WARN_INTERVAL_MS`).
const VOICE_DROP_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// Capacity of the unified ordered FIFO queue.
const MAX_QUEUED_ORDERED_EVENTS: usize = 8192;

type UnsubscribeFn = Box<dyn FnOnce() + Send + Sync>;

/// Handle returned by [`Client::on`] and [`Client::once`] to detach a listener.
///
/// Calling [`Self::unsubscribe`] is idempotent and immediately prevents any
/// already-queued delivery from reaching the listener. Dropping `Unsubscribe`
/// does **not** automatically unsubscribe (matching JS `Unsubscribe` functions).
#[derive(Clone)]
pub struct Unsubscribe {
    removed: Arc<AtomicBool>,
    cleanup: Arc<Mutex<Option<UnsubscribeFn>>>,
}

impl Unsubscribe {
    #[cfg(feature = "stream")]
    pub(crate) fn from_fn(cleanup: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self {
            removed: Arc::new(AtomicBool::new(false)),
            cleanup: Arc::new(Mutex::new(Some(Box::new(cleanup)))),
        }
    }

    pub fn unsubscribe(&self) {
        self.removed.store(true, Ordering::Release);
        if let Some(f) = self.cleanup.lock().take() {
            f();
        }
    }

    pub fn is_unsubscribed(&self) -> bool {
        self.removed.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for Unsubscribe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unsubscribe")
            .field("unsubscribed", &self.is_unsubscribed())
            .finish()
    }
}

#[derive(Clone)]
pub(super) struct ListenerEntry {
    pub(super) id: u64,
    pub(super) removed: Arc<AtomicBool>,
    pub(super) handler: EventHandler,
}

impl ListenerEntry {
    fn invoke(&self, event: Event) {
        if self.removed.load(Ordering::Acquire) {
            return;
        }
        let _ = catch_unwind(AssertUnwindSafe(|| {
            (self.handler)(event);
        }));
    }
}

pub(super) fn invoke_sync_delivery(
    delivery: Option<(Vec<ListenerEntry>, Event, Option<watch::Sender<bool>>)>,
) {
    if let Some((handlers, event, done)) = delivery {
        for entry in handlers {
            entry.invoke(event.clone());
        }
        if let Some(tx) = done {
            let _ = tx.send(true);
        }
    }
}

struct OrderedDelivery {
    handlers: Vec<ListenerEntry>,
    event: Event,
    done: Option<watch::Sender<bool>>,
}

type OrderedEventQueue = Arc<Mutex<VecDeque<OrderedDelivery>>>;

/// Single FIFO dispatcher that delivers typed, catch-all, view, kick, and
/// lifecycle events strictly in arrival order without holding `ClientInner`.
pub(super) struct OrderedEventDispatcher {
    pending: OrderedEventQueue,
    wake: Arc<Notify>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl OrderedEventDispatcher {
    pub(super) fn new() -> Self {
        Self {
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            shutdown: None,
        }
    }

    pub(super) fn enqueue(
        &mut self,
        handlers: Vec<ListenerEntry>,
        event: Event,
        done: Option<watch::Sender<bool>>,
    ) -> Option<(Vec<ListenerEntry>, Event, Option<watch::Sender<bool>>)> {
        if handlers.is_empty() && done.is_none() {
            return None;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return Some((handlers, event, done));
        }
        if self.shutdown.is_none() {
            self.start();
        }
        {
            let mut pending = self.pending.lock();
            if pending.len() >= MAX_QUEUED_ORDERED_EVENTS {
                if let Some(dropped) = pending.pop_front() {
                    if let Some(tx) = dropped.done {
                        let _ = tx.send(true);
                    }
                }
            }
            pending.push_back(OrderedDelivery {
                handlers,
                event,
                done,
            });
        }
        self.wake.notify_one();
        None
    }

    fn start(&mut self) {
        let pending = Arc::clone(&self.pending);
        let wake = Arc::clone(&self.wake);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    _ = wake.notified() => {}
                }
                loop {
                    if matches!(
                        shutdown_rx.try_recv(),
                        Ok(_) | Err(oneshot::error::TryRecvError::Closed)
                    ) {
                        return;
                    }
                    let next = pending.lock().pop_front();
                    let Some(delivery) = next else {
                        break;
                    };
                    for entry in delivery.handlers {
                        entry.invoke(delivery.event.clone());
                    }
                    if let Some(done) = delivery.done {
                        let _ = done.send(true);
                    }
                }
            }
        });
        self.shutdown = Some(shutdown_tx);
    }
}

/// Delivers state/voice updates to one handler in dispatch order: a drain task
/// pops a bounded FIFO, dropping the oldest entry when full.
pub(super) struct SerialEventHandler {
    pub(super) id: u64,
    pub(super) removed: Arc<AtomicBool>,
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    max_queued: usize,
    shutdown: Option<oneshot::Sender<()>>,
}

impl SerialEventHandler {
    pub(super) fn new(handler: EventHandler) -> Self {
        Self::with_entry(
            0,
            Arc::new(AtomicBool::new(false)),
            handler,
            MAX_QUEUED_SERIAL_EVENTS,
        )
    }

    fn with_entry(
        id: u64,
        removed: Arc<AtomicBool>,
        handler: EventHandler,
        max_queued: usize,
    ) -> Self {
        Self {
            id,
            removed,
            handler,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            max_queued,
            shutdown: None,
        }
    }

    /// Enqueue an event; returns `true` if an oldest queued entry was dropped.
    pub(super) fn enqueue(&mut self, event: Event) -> bool {
        if self.removed.load(Ordering::Acquire) {
            return false;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                (self.handler)(event);
            }));
            return false;
        }
        if self.shutdown.is_none() {
            self.start();
        }
        let dropped = {
            let mut pending = self.pending.lock();
            let dropped = if pending.len() >= self.max_queued {
                pending.pop_front();
                true
            } else {
                false
            };
            pending.push_back(event);
            dropped
        };
        self.wake.notify_one();
        dropped
    }

    fn start(&mut self) {
        let handler = Arc::clone(&self.handler);
        let removed = Arc::clone(&self.removed);
        let pending = Arc::clone(&self.pending);
        let wake = Arc::clone(&self.wake);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    _ = wake.notified() => {}
                }
                loop {
                    if matches!(
                        shutdown_rx.try_recv(),
                        Ok(_) | Err(oneshot::error::TryRecvError::Closed)
                    ) {
                        return;
                    }
                    let next = pending.lock().pop_front();
                    let Some(event) = next else { break };
                    if removed.load(Ordering::Acquire) {
                        continue;
                    }
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        handler(event);
                    }));
                }
            }
        });
        self.shutdown = Some(shutdown_tx);
    }
}

/// Delivers raw notifications to one handler in strict dispatch order:
/// a drain task pops a bounded FIFO. When queue reaches 256, it clears
/// pending items and delivers `Event::NotificationOverflow`.
pub(super) struct SerialRawNotificationHandler {
    id: u64,
    removed: Arc<AtomicBool>,
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    shutdown: Option<oneshot::Sender<()>>,
    logger: Arc<dyn Logger>,
}

impl SerialRawNotificationHandler {
    pub(super) fn new(
        id: u64,
        removed: Arc<AtomicBool>,
        handler: EventHandler,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            id,
            removed,
            handler,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            shutdown: None,
            logger,
        }
    }

    pub(super) fn enqueue(&mut self, event: Event) {
        if self.removed.load(Ordering::Acquire) {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                (self.handler)(event);
            }));
            return;
        }
        if self.shutdown.is_none() {
            self.start();
        }
        {
            let mut pending = self.pending.lock();
            if pending.len() >= MAX_QUEUED_RAW_NOTIFICATIONS {
                self.logger.warn(
                    "raw notification queue full (256); resetting queue and signaling overflow",
                    &[],
                );
                pending.clear();
                pending.push_back(Event::NotificationOverflow {
                    queue: "raw_notification".to_string(),
                });
            } else {
                pending.push_back(event);
            }
        }
        self.wake.notify_one();
    }

    fn start(&mut self) {
        let handler = Arc::clone(&self.handler);
        let removed = Arc::clone(&self.removed);
        let pending = Arc::clone(&self.pending);
        let wake = Arc::clone(&self.wake);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    _ = wake.notified() => {}
                }
                loop {
                    if removed.load(Ordering::Acquire)
                        || matches!(
                            shutdown_rx.try_recv(),
                            Ok(_) | Err(oneshot::error::TryRecvError::Closed)
                        )
                    {
                        return;
                    }
                    let next = pending.lock().pop_front();
                    let Some(event) = next else { break };
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        handler(event);
                    }));
                }
            }
        });
        self.shutdown = Some(shutdown_tx);
    }
}

/// Tracks dropped voice frames and rate-limits warning logs to at most once every 10 seconds
/// (mirrors JS `#dropVoice` / `#reportVoiceDrops`).
pub(super) struct VoiceDropTracker {
    dropped: u64,
    last_warned: Option<Instant>,
}

impl VoiceDropTracker {
    pub(super) fn new() -> Self {
        Self {
            dropped: 0,
            last_warned: None,
        }
    }

    pub(super) fn record(&mut self, logger: &dyn Logger) {
        self.dropped += 1;
        let now = Instant::now();
        let should_warn = self
            .last_warned
            .is_none_or(|prev| now.saturating_duration_since(prev) >= VOICE_DROP_WARN_INTERVAL);
        if should_warn {
            self.flush(logger);
        }
    }

    pub(super) fn flush(&mut self, logger: &dyn Logger) {
        if self.dropped == 0 {
            return;
        }
        let count = self.dropped;
        self.dropped = 0;
        self.last_warned = Some(Instant::now());
        logger.warn("voice dropped: listeners are not keeping up", &[&count]);
    }
}

// ---- EventIterator (JS `client.events(event, { signal })`) ----------------------

struct EventIteratorState {
    buffer: VecDeque<Event>,
    ended: bool,
    aborted: bool,
    abort_reason: Option<String>,
}

/// Async stream over one [`EventName`] returned by [`Client::events`] (mirrors JS `EventIterator`).
///
/// For [`EventName::VoiceData`], at most 256 frames are buffered; newer frames drop the oldest
/// and increment [`Self::dropped`]. For every event except [`EventName::Disconnected`], iteration
/// finishes (`Ok(None)`) after draining buffered events once the client disconnects.
pub struct EventIterator {
    state: Arc<Mutex<EventIteratorState>>,
    wake: Arc<Notify>,
    dropped: Arc<AtomicU64>,
    signal: Option<AbortSignal>,
    stops: Arc<Mutex<(Option<Unsubscribe>, Option<Unsubscribe>)>>,
}

impl EventIterator {
    /// Number of frames dropped by this iterator due to bounded voice buffering.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn detach_stops(stops: &Arc<Mutex<(Option<Unsubscribe>, Option<Unsubscribe>)>>) {
        let (a, b) = {
            let mut guard = stops.lock();
            (guard.0.take(), guard.1.take())
        };
        if let Some(sub) = a {
            sub.unsubscribe();
        }
        if let Some(sub) = b {
            sub.unsubscribe();
        }
    }

    /// Stop listening and discard buffered events (mirrors JS `iterator.return()`).
    pub fn close(&mut self) {
        {
            let mut state = self.state.lock();
            state.ended = true;
            state.buffer.clear();
        }
        Self::detach_stops(&self.stops);
        self.wake.notify_waiters();
    }

    /// Yield the next event, `Ok(None)` when ended, or `Err(...)` if `signal` aborted.
    pub async fn next(&mut self) -> Result<Option<Event>, Error> {
        loop {
            if let Some(ref sig) = self.signal
                && sig.is_aborted()
            {
                let reason = sig.reason().unwrap_or_else(|| "aborted".to_string());
                {
                    let mut state = self.state.lock();
                    state.aborted = true;
                    state.abort_reason = Some(reason.clone());
                    state.ended = true;
                    state.buffer.clear();
                }
                Self::detach_stops(&self.stops);
                return Err(Error::Teamspeak(reason));
            }

            // Register the Notify waiter BEFORE checking state and dropping the mutex so a
            // concurrent `notify_waiters()` from `Disconnected` or `close()` is never missed.
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if state.aborted {
                    let reason = state
                        .abort_reason
                        .clone()
                        .unwrap_or_else(|| "aborted".to_string());
                    return Err(Error::Teamspeak(reason));
                }
                if let Some(ev) = state.buffer.pop_front() {
                    return Ok(Some(ev));
                }
                if state.ended {
                    return Ok(None);
                }
            }

            if let Some(ref sig) = self.signal {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => {}
                    _ = notified => {}
                }
            } else {
                notified.await;
            }
        }
    }
}

impl Drop for EventIterator {
    fn drop(&mut self) {
        self.close();
    }
}

// ---- Event handler storage ------------------------------------------------------

pub(super) struct EventHandlers {
    next_id: u64,
    pub(super) text_message: Vec<ListenerEntry>,
    pub(super) client_enter: Vec<ListenerEntry>,
    pub(super) client_updated: Vec<ListenerEntry>,
    pub(super) client_leave: Vec<ListenerEntry>,
    pub(super) client_moved: Vec<ListenerEntry>,
    pub(super) client_server_group_added: Vec<ListenerEntry>,
    pub(super) client_server_group_removed: Vec<ListenerEntry>,
    pub(super) client_channel_group_changed: Vec<ListenerEntry>,
    pub(super) view_ready: Vec<ListenerEntry>,
    pub(super) view_changed: Vec<ListenerEntry>,
    pub(super) server_info_updated: Vec<SerialEventHandler>,
    pub(super) server_edited: Vec<ListenerEntry>,
    pub(super) channel_created: Vec<ListenerEntry>,
    pub(super) channel_edited: Vec<ListenerEntry>,
    pub(super) channel_moved: Vec<ListenerEntry>,
    pub(super) channel_deleted: Vec<ListenerEntry>,
    pub(super) channel_description_changed: Vec<ListenerEntry>,
    pub(super) channel_password_changed: Vec<ListenerEntry>,
    pub(super) channel_subscribed: Vec<ListenerEntry>,
    pub(super) channel_unsubscribed: Vec<ListenerEntry>,
    pub(super) client_chat_composing: Vec<ListenerEntry>,
    pub(super) client_chat_closed: Vec<ListenerEntry>,
    pub(super) poked: Vec<ListenerEntry>,
    pub(super) own_permissions_changed: Vec<ListenerEntry>,
    pub(super) voice_data: Vec<SerialEventHandler>,
    pub(super) voice_iterators: Vec<ListenerEntry>,
    pub(super) connected: Vec<ListenerEntry>,
    pub(super) disconnected: Vec<ListenerEntry>,
    pub(super) kicked: Vec<ListenerEntry>,
    pub(super) plugin_command: Vec<ListenerEntry>,
    pub(super) notification: Vec<ListenerEntry>,
    pub(super) raw_notification: Vec<SerialRawNotificationHandler>,
}

impl EventHandlers {
    pub(super) fn new() -> Self {
        Self {
            next_id: 1,
            text_message: Vec::new(),
            client_enter: Vec::new(),
            client_updated: Vec::new(),
            client_leave: Vec::new(),
            client_moved: Vec::new(),
            client_server_group_added: Vec::new(),
            client_server_group_removed: Vec::new(),
            client_channel_group_changed: Vec::new(),
            view_ready: Vec::new(),
            view_changed: Vec::new(),
            server_info_updated: Vec::new(),
            server_edited: Vec::new(),
            channel_created: Vec::new(),
            channel_edited: Vec::new(),
            channel_moved: Vec::new(),
            channel_deleted: Vec::new(),
            channel_description_changed: Vec::new(),
            channel_password_changed: Vec::new(),
            channel_subscribed: Vec::new(),
            channel_unsubscribed: Vec::new(),
            client_chat_composing: Vec::new(),
            client_chat_closed: Vec::new(),
            poked: Vec::new(),
            own_permissions_changed: Vec::new(),
            voice_data: Vec::new(),
            voice_iterators: Vec::new(),
            connected: Vec::new(),
            disconnected: Vec::new(),
            kicked: Vec::new(),
            plugin_command: Vec::new(),
            notification: Vec::new(),
            raw_notification: Vec::new(),
        }
    }

    fn alloc_entry(&mut self, handler: EventHandler) -> ListenerEntry {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        ListenerEntry {
            id,
            removed: Arc::new(AtomicBool::new(false)),
            handler,
        }
    }

    pub(super) fn has_notification_listeners(&self) -> bool {
        !self.notification.is_empty()
    }

    fn slot_mut(&mut self, name: EventName) -> Option<&mut Vec<ListenerEntry>> {
        Some(match name {
            EventName::TextMessage => &mut self.text_message,
            EventName::ClientEnter => &mut self.client_enter,
            EventName::ClientLeave => &mut self.client_leave,
            EventName::ClientMoved => &mut self.client_moved,
            EventName::ChannelCreated => &mut self.channel_created,
            EventName::ChannelEdited => &mut self.channel_edited,
            EventName::ChannelMoved => &mut self.channel_moved,
            EventName::ChannelDeleted => &mut self.channel_deleted,
            EventName::ChannelDescriptionChanged => &mut self.channel_description_changed,
            EventName::ChannelPasswordChanged => &mut self.channel_password_changed,
            EventName::ServerEdited => &mut self.server_edited,
            EventName::ClientUpdated => &mut self.client_updated,
            EventName::ClientServerGroupAdded => &mut self.client_server_group_added,
            EventName::ClientServerGroupRemoved => &mut self.client_server_group_removed,
            EventName::ClientChannelGroupChanged => &mut self.client_channel_group_changed,
            EventName::ChannelSubscribed => &mut self.channel_subscribed,
            EventName::ChannelUnsubscribed => &mut self.channel_unsubscribed,
            EventName::PluginCommand => &mut self.plugin_command,
            EventName::ClientChatComposing => &mut self.client_chat_composing,
            EventName::ClientChatClosed => &mut self.client_chat_closed,
            EventName::ViewReady => &mut self.view_ready,
            EventName::ViewChanged => &mut self.view_changed,
            EventName::Poked => &mut self.poked,
            EventName::Notification => &mut self.notification,
            EventName::Connected => &mut self.connected,
            EventName::Disconnected => &mut self.disconnected,
            EventName::Kicked => &mut self.kicked,
            EventName::VoiceData => return None,
        })
    }
}

// ---- ClientInner event delivery -------------------------------------------------

impl ClientInner {
    /// Dispatch one `ViewChanged` when the revision advances; silent during `Empty` / `Loading`.
    pub(super) fn announce_view_changed(&mut self) {
        let revision = self.view.write().announce();
        if let Some(revision) = revision {
            self.dispatch_event(Event::ViewChanged(ViewChangedEvent { revision }));
        }
    }

    pub(super) fn emit_connected(&mut self, event: ConnectedEvent) {
        if self.defer_events {
            self.deferred_events.push((Event::Connected(event), None));
            return;
        }
        let handlers = self.event_handlers.connected.clone();
        if let Some((handlers, ev, _)) =
            self.ordered_events
                .enqueue(handlers, Event::Connected(event), None)
        {
            for entry in handlers {
                entry.invoke(ev.clone());
            }
        }
    }

    pub(super) fn emit_disconnected(
        &mut self,
        event: DisconnectedEvent,
    ) -> Option<watch::Receiver<bool>> {
        let (done_tx, done_rx) = watch::channel(false);
        if self.defer_events {
            self.pending_disconnect_done = Some(done_rx.clone());
            self.deferred_events
                .push((Event::Disconnected(event), Some(done_tx)));
            return Some(done_rx);
        }
        let handlers = self.event_handlers.disconnected.clone();
        if let Some((handlers, ev, done)) =
            self.ordered_events
                .enqueue(handlers, Event::Disconnected(event), Some(done_tx))
        {
            for entry in handlers {
                entry.invoke(ev.clone());
            }
            if let Some(tx) = done {
                let _ = tx.send(true);
            }
            None
        } else {
            self.pending_disconnect_done = Some(done_rx.clone());
            Some(done_rx)
        }
    }

    pub(super) fn dispatch_event(&mut self, event: Event) {
        if self.defer_events {
            self.deferred_events.push((event, None));
            return;
        }
        let evt = if event.is_server_event() || matches!(event, Event::VoiceData(_)) {
            let dispatched = Arc::new(Mutex::new(None::<Event>));
            let base: EventHandler = {
                let d = Arc::clone(&dispatched);
                Arc::new(move |ev: Event| {
                    *d.lock() = Some(ev);
                })
            };
            let chain = build_event_chain(&self.event_middlewares, base);
            chain(event);
            dispatched.lock().take()
        } else {
            Some(event)
        };
        if let Some(evt) = evt {
            if let Some((handlers, event, done)) = self.deliver_event(evt) {
                for entry in handlers {
                    entry.invoke(event.clone());
                }
                if let Some(tx) = done {
                    let _ = tx.send(true);
                }
            }
        }
    }

    pub(super) fn deliver_event(
        &mut self,
        evt: Event,
    ) -> Option<(Vec<ListenerEntry>, Event, Option<watch::Sender<bool>>)> {
        match evt {
            Event::TextMessage(msg) => {
                let handlers = self.event_handlers.text_message.clone();
                self.ordered_events
                    .enqueue(handlers, Event::TextMessage(msg), None)
            }
            Event::ClientEnter(event) => {
                let handlers = self.event_handlers.client_enter.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientEnter(event), None)
            }
            Event::ClientUpdated(event) => {
                let handlers = self.event_handlers.client_updated.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientUpdated(event), None)
            }
            Event::ClientLeave(event) => {
                let handlers = self.event_handlers.client_leave.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientLeave(event), None)
            }
            Event::ClientMoved(event) => {
                let handlers = self.event_handlers.client_moved.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientMoved(event), None)
            }
            Event::ClientServerGroupAdded(event) => {
                let handlers = self.event_handlers.client_server_group_added.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientServerGroupAdded(event), None)
            }
            Event::ClientServerGroupRemoved(event) => {
                let handlers = self.event_handlers.client_server_group_removed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientServerGroupRemoved(event), None)
            }
            Event::ClientChannelGroupChanged(event) => {
                let handlers = self.event_handlers.client_channel_group_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChannelGroupChanged(event), None)
            }
            Event::ViewReady(event) => {
                let handlers = self.event_handlers.view_ready.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ViewReady(event), None)
            }
            Event::ViewChanged(event) => {
                let handlers = self.event_handlers.view_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ViewChanged(event), None)
            }
            Event::ServerInfoUpdated(info) => {
                for handler in &mut self.event_handlers.server_info_updated {
                    handler.enqueue(Event::ServerInfoUpdated(info.clone()));
                }
                None
            }
            Event::ServerEdited(evt) => {
                let handlers = self.event_handlers.server_edited.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ServerEdited(evt), None)
            }
            Event::ChannelCreated(evt) => {
                let handlers = self.event_handlers.channel_created.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelCreated(evt), None)
            }
            Event::ChannelEdited(evt) => {
                let handlers = self.event_handlers.channel_edited.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelEdited(evt), None)
            }
            Event::ChannelMoved(evt) => {
                let handlers = self.event_handlers.channel_moved.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelMoved(evt), None)
            }
            Event::ChannelDeleted(evt) => {
                let handlers = self.event_handlers.channel_deleted.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelDeleted(evt), None)
            }
            Event::ChannelDescriptionChanged(evt) => {
                let handlers = self.event_handlers.channel_description_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelDescriptionChanged(evt), None)
            }
            Event::ChannelPasswordChanged(evt) => {
                let handlers = self.event_handlers.channel_password_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelPasswordChanged(evt), None)
            }
            Event::ChannelSubscribed(evt) => {
                let handlers = self.event_handlers.channel_subscribed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelSubscribed(evt), None)
            }
            Event::ChannelUnsubscribed(evt) => {
                let handlers = self.event_handlers.channel_unsubscribed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelUnsubscribed(evt), None)
            }
            Event::ClientChatComposing(evt) => {
                let handlers = self.event_handlers.client_chat_composing.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChatComposing(evt), None)
            }
            Event::ClientChatClosed(evt) => {
                let handlers = self.event_handlers.client_chat_closed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChatClosed(evt), None)
            }
            Event::OwnPermissionsChanged => {
                let handlers = self.event_handlers.own_permissions_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::OwnPermissionsChanged, None)
            }
            Event::Poked(evt) => {
                let handlers = self.event_handlers.poked.clone();
                self.ordered_events
                    .enqueue(handlers, Event::Poked(evt), None)
            }
            Event::VoiceData(data) => {
                let mut any_dropped = false;
                let voice_ev = Event::VoiceData(data);
                for handler in &mut self.event_handlers.voice_data {
                    if handler.enqueue(voice_ev.clone()) {
                        any_dropped = true;
                    }
                }
                if any_dropped {
                    self.voice_drop_tracker.record(self.logger.as_ref());
                }
                if self.event_handlers.voice_iterators.is_empty() {
                    None
                } else {
                    Some((self.event_handlers.voice_iterators.clone(), voice_ev, None))
                }
            }
            Event::Connected(event) => {
                self.emit_connected(event);
                None
            }
            Event::Disconnected(event) => {
                self.emit_disconnected(event);
                None
            }
            Event::Kicked(evt) => {
                let handlers = self.event_handlers.kicked.clone();
                self.ordered_events
                    .enqueue(handlers, Event::Kicked(evt), None)
            }
            Event::PluginCommand(evt) => {
                let handlers = self.event_handlers.plugin_command.clone();
                self.ordered_events
                    .enqueue(handlers, Event::PluginCommand(evt), None)
            }
            Event::Notification(evt) => {
                let handlers = self.event_handlers.notification.clone();
                self.ordered_events
                    .enqueue(handlers, Event::Notification(evt), None)
            }
            Event::RawNotification { name, items } => {
                let event = Event::RawNotification { name, items };
                for handler in &mut self.event_handlers.raw_notification {
                    handler.enqueue(event.clone());
                }
                None
            }
            Event::NotificationOverflow { queue } => {
                let event = Event::NotificationOverflow { queue };
                for handler in &mut self.event_handlers.raw_notification {
                    handler.enqueue(event.clone());
                }
                None
            }
        }
    }
}

// ---- Client event registration & middleware -------------------------------------

impl Client {
    pub(super) fn build_event_handler_simple(
        middlewares: &[Box<dyn EventMiddleware>],
        inner_weak: Weak<Mutex<ClientInner>>,
    ) -> EventHandler {
        let base: EventHandler = Arc::new(move |ev: Event| {
            let sync_delivery = inner_weak
                .upgrade()
                .and_then(|inner| inner.lock().deliver_event(ev));
            if let Some((handlers, event, done)) = sync_delivery {
                for entry in handlers {
                    entry.invoke(event.clone());
                }
                if let Some(tx) = done {
                    let _ = tx.send(true);
                }
            }
        });
        build_event_chain(middlewares, base)
    }

    pub(super) fn flush_deferred_events(
        inner: &Arc<Mutex<ClientInner>>,
        final_event_handler: &Arc<Mutex<EventHandler>>,
    ) {
        // Run trace hooks outside `ClientInner`'s mutex first, then resolve `connected_wakers`,
        // then deliver all deferred events in strict FIFO order.
        ClientInner::flush_trace_hooks_and_wakers(inner);
        loop {
            let events = {
                let mut i = inner.lock();
                i.defer_events = false;
                if i.deferred_events.is_empty() {
                    break;
                }
                std::mem::take(&mut i.deferred_events)
            };
            let handler = final_event_handler.lock().clone();
            for (ev, done_tx) in events {
                match ev {
                    Event::Connected(c) => {
                        let sync_delivery = {
                            let mut i = inner.lock();
                            let handlers = i.event_handlers.connected.clone();
                            i.ordered_events
                                .enqueue(handlers, Event::Connected(c), done_tx)
                        };
                        if let Some((handlers, event, done)) = sync_delivery {
                            for entry in handlers {
                                entry.invoke(event.clone());
                            }
                            if let Some(tx) = done {
                                let _ = tx.send(true);
                            }
                        }
                    }
                    Event::Disconnected(d) => {
                        let sync_delivery = {
                            let mut i = inner.lock();
                            let handlers = i.event_handlers.disconnected.clone();
                            i.ordered_events
                                .enqueue(handlers, Event::Disconnected(d), done_tx)
                        };
                        if let Some((handlers, event, done)) = sync_delivery {
                            for entry in handlers {
                                entry.invoke(event.clone());
                            }
                            if let Some(tx) = done {
                                let _ = tx.send(true);
                            }
                        }
                    }
                    other if other.is_server_event() || matches!(other, Event::VoiceData(_)) => {
                        handler(other);
                    }
                    other => {
                        let sync_delivery = inner.lock().deliver_event(other);
                        if let Some((handlers, event, done)) = sync_delivery {
                            for entry in handlers {
                                entry.invoke(event.clone());
                            }
                            if let Some(tx) = done {
                                let _ = tx.send(true);
                            }
                        }
                    }
                }
            }
            ClientInner::flush_trace_hooks_and_wakers(inner);
        }
    }

    /// Subscribe to an event by [`EventName`], returning an [`Unsubscribe`] handle
    /// (mirrors JS `Client.on`).
    pub fn on(&self, event: EventName, handler: EventHandler) -> Unsubscribe {
        let inner_weak = Arc::downgrade(&self.inner);
        let mut inner = self.inner.lock();
        let id = inner.event_handlers.next_id;
        inner.event_handlers.next_id = id.wrapping_add(1);
        let removed = Arc::new(AtomicBool::new(false));

        if event == EventName::VoiceData {
            inner
                .event_handlers
                .voice_data
                .push(SerialEventHandler::with_entry(
                    id,
                    Arc::clone(&removed),
                    handler,
                    MAX_QUEUED_SERIAL_EVENTS,
                ));
            let cleanup: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
                if let Some(inner) = inner_weak.upgrade() {
                    inner
                        .lock()
                        .event_handlers
                        .voice_data
                        .retain(|h| h.id != id);
                }
            });
            return Unsubscribe {
                removed,
                cleanup: Arc::new(Mutex::new(Some(cleanup))),
            };
        }

        let entry = ListenerEntry {
            id,
            removed: Arc::clone(&removed),
            handler,
        };
        if let Some(slot) = inner.event_handlers.slot_mut(event) {
            slot.push(entry);
        }
        let cleanup: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            if let Some(inner) = inner_weak.upgrade() {
                let mut guard = inner.lock();
                if let Some(slot) = guard.event_handlers.slot_mut(event) {
                    slot.retain(|e| e.id != id);
                }
            }
        });
        Unsubscribe {
            removed,
            cleanup: Arc::new(Mutex::new(Some(cleanup))),
        }
    }

    /// Subscribe for the next single occurrence of `event`, auto-unsubscribing on delivery
    /// (mirrors JS `Client.once`).
    pub fn once(&self, event: EventName, handler: EventHandler) -> Unsubscribe {
        let unsub_slot: Arc<Mutex<Option<Unsubscribe>>> = Arc::new(Mutex::new(None));
        let fired = Arc::new(AtomicBool::new(false));
        let unsub_slot_c = Arc::clone(&unsub_slot);
        let fired_c = Arc::clone(&fired);
        let wrapped: EventHandler = Arc::new(move |ev| {
            if fired_c.swap(true, Ordering::AcqRel) {
                return;
            }
            if let Some(u) = unsub_slot_c.lock().take() {
                u.unsubscribe();
            }
            handler(ev);
        });
        let unsub = self.on(event, wrapped);
        let mut slot = unsub_slot.lock();
        if fired.load(Ordering::Acquire) {
            drop(slot);
            unsub.unsubscribe();
        } else {
            *slot = Some(unsub.clone());
        }
        unsub
    }

    fn on_voice_iterator(&self, handler: EventHandler) -> Unsubscribe {
        let inner_weak = Arc::downgrade(&self.inner);
        let mut inner = self.inner.lock();
        let id = inner.event_handlers.next_id;
        inner.event_handlers.next_id = id.wrapping_add(1);
        let removed = Arc::new(AtomicBool::new(false));
        inner.event_handlers.voice_iterators.push(ListenerEntry {
            id,
            removed: Arc::clone(&removed),
            handler,
        });
        let cleanup: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            if let Some(inner) = inner_weak.upgrade() {
                inner
                    .lock()
                    .event_handlers
                    .voice_iterators
                    .retain(|e| e.id != id);
            }
        });
        Unsubscribe {
            removed,
            cleanup: Arc::new(Mutex::new(Some(cleanup))),
        }
    }

    /// Iterate asynchronously over `event` (mirrors JS `Client.events(event, { signal })`).
    pub fn events(&self, event: EventName, signal: Option<&AbortSignal>) -> EventIterator {
        let state = Arc::new(Mutex::new(EventIteratorState {
            buffer: VecDeque::new(),
            ended: false,
            aborted: signal.is_some_and(AbortSignal::is_aborted),
            abort_reason: signal.and_then(AbortSignal::reason),
        }));
        let wake = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicU64::new(0));
        let stops: Arc<Mutex<(Option<Unsubscribe>, Option<Unsubscribe>)>> =
            Arc::new(Mutex::new((None, None)));

        if state.lock().aborted {
            return EventIterator {
                state,
                wake,
                dropped,
                signal: signal.cloned(),
                stops,
            };
        }

        let is_voice = event == EventName::VoiceData;
        let state_c = Arc::clone(&state);
        let wake_c = Arc::clone(&wake);
        let dropped_c = Arc::clone(&dropped);
        let inner_weak = Arc::downgrade(&self.inner);

        let push_handler: EventHandler = Arc::new(move |ev| {
            let mut did_drop = false;
            {
                let mut guard = state_c.lock();
                if guard.ended || guard.aborted {
                    return;
                }
                if is_voice && guard.buffer.len() >= MAX_QUEUED_SERIAL_EVENTS {
                    guard.buffer.pop_front();
                    dropped_c.fetch_add(1, Ordering::Relaxed);
                    did_drop = true;
                }
                guard.buffer.push_back(ev);
            }
            if did_drop && let Some(inner) = inner_weak.upgrade() {
                let mut guard = inner.lock();
                let logger = Arc::clone(&guard.logger);
                guard.voice_drop_tracker.record(logger.as_ref());
            }
            wake_c.notify_one();
        });

        let stop_event = if is_voice {
            self.on_voice_iterator(push_handler)
        } else {
            self.on(event, push_handler)
        };

        let stop_disconnect = if event == EventName::Disconnected {
            None
        } else {
            let state_d = Arc::clone(&state);
            let wake_d = Arc::clone(&wake);
            let stops_d = Arc::clone(&stops);
            Some(self.on(
                EventName::Disconnected,
                Arc::new(move |_| {
                    state_d.lock().ended = true;
                    EventIterator::detach_stops(&stops_d);
                    wake_d.notify_waiters();
                }),
            ))
        };

        {
            let mut guard = stops.lock();
            let already_ended = state.lock().ended;
            if already_ended {
                drop(guard);
                stop_event.unsubscribe();
                if let Some(sd) = stop_disconnect {
                    sd.unsubscribe();
                }
            } else {
                guard.0 = Some(stop_event);
                guard.1 = stop_disconnect;
            }
        }

        EventIterator {
            state,
            wake,
            dropped,
            signal: signal.cloned(),
            stops,
        }
    }

    pub fn on_own_permissions_changed(&self, handler: EventHandler) -> &Self {
        let mut inner = self.inner.lock();
        let entry = inner.event_handlers.alloc_entry(handler);
        inner.event_handlers.own_permissions_changed.push(entry);
        self
    }

    pub fn on_text_message(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::TextMessage, handler);
        self
    }

    pub fn on_client_enter(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientEnter, handler);
        self
    }

    pub fn on_client_updated(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientUpdated, handler);
        self
    }

    pub fn on_client_leave(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientLeave, handler);
        self
    }

    pub fn on_client_moved(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientMoved, handler);
        self
    }

    pub fn on_client_server_group_added(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientServerGroupAdded, handler);
        self
    }

    pub fn on_client_server_group_removed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientServerGroupRemoved, handler);
        self
    }

    pub fn on_client_channel_group_changed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientChannelGroupChanged, handler);
        self
    }

    /// Subscribe to view-ready (fires once after `channellistfinished` builds the channel tree).
    pub fn on_view_ready(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ViewReady, handler);
        self
    }

    /// Subscribe to view changes (silent during `Loading`, fires after a revision advance in `Live` / `Stale`).
    pub fn on_view_changed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ViewChanged, handler);
        self
    }

    /// Subscribe serially to virtual server snapshot updates (`initserver`, `notifyserveredited`, `notifyserverupdated`, and `serverinfo` write-backs).
    pub fn on_server_info_updated(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .event_handlers
            .server_info_updated
            .push(SerialEventHandler::new(handler));
        self
    }

    /// Subscribe to `notifyserveredited` (operator info and changed keys).
    pub fn on_server_edited(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ServerEdited, handler);
        self
    }

    /// Subscribe serially to `notifychannelcreated` (`Event::ChannelCreated`).
    pub fn on_channel_created(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelCreated, handler);
        self
    }

    /// Subscribe serially to `notifychanneledited` (`Event::ChannelEdited`); a `channelgetdescription`
    /// reply is not an edit and does not fire it.
    pub fn on_channel_edited(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelEdited, handler);
        self
    }

    /// Subscribe serially to `notifychannelmoved` (`Event::ChannelMoved`).
    pub fn on_channel_moved(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelMoved, handler);
        self
    }

    /// Subscribe serially to `notifychanneldeleted` (`Event::ChannelDeleted`).
    pub fn on_channel_deleted(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelDeleted, handler);
        self
    }

    /// Subscribe serially to `notifychanneldescriptionchanged` (`Event::ChannelDescriptionChanged`).
    pub fn on_channel_description_changed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelDescriptionChanged, handler);
        self
    }

    /// Subscribe serially to `notifychannelpasswordchanged` (`Event::ChannelPasswordChanged`).
    pub fn on_channel_password_changed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelPasswordChanged, handler);
        self
    }

    /// Subscribe serially to `notifychannelsubscribed` (`Event::ChannelSubscribed`).
    pub fn on_channel_subscribed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelSubscribed, handler);
        self
    }

    /// Subscribe serially to `notifychannelunsubscribed` (`Event::ChannelUnsubscribed`); the view has already removed every client in that channel except this one.
    pub fn on_channel_unsubscribed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ChannelUnsubscribed, handler);
        self
    }

    /// Subscribe serially to `notifyclientchatcomposing` (`Event::ClientChatComposing`).
    pub fn on_client_chat_composing(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientChatComposing, handler);
        self
    }

    /// Subscribe serially to `notifyclientchatclosed` (`Event::ClientChatClosed`).
    pub fn on_client_chat_closed(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::ClientChatClosed, handler);
        self
    }

    pub fn on_poked(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::Poked, handler);
        self
    }

    pub fn on_voice_data(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::VoiceData, handler);
        self
    }

    pub fn on_connected(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::Connected, handler);
        self
    }

    pub fn on_disconnected(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::Disconnected, handler);
        self
    }

    pub fn on_kicked(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::Kicked, handler);
        self
    }

    pub fn on_plugin_command(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::PluginCommand, handler);
        self
    }

    /// Subscribe to the catch-all `notification` event delivered for every `notify*` row
    /// (modeled or unmodeled), after any typed event it produced.
    pub fn on_notification(&self, handler: EventHandler) -> &Self {
        let _ = self.on(EventName::Notification, handler);
        self
    }

    pub(crate) fn on_raw_notification_unsub(&self, handler: EventHandler) -> Unsubscribe {
        let logger = Arc::clone(&self.logger);
        let inner_weak = Arc::downgrade(&self.inner);
        let removed = Arc::new(AtomicBool::new(false));
        let id = {
            let mut inner = self.inner.lock();
            let id = inner.event_handlers.next_id;
            inner.event_handlers.next_id = id.wrapping_add(1);
            inner
                .event_handlers
                .raw_notification
                .push(SerialRawNotificationHandler::new(
                    id,
                    Arc::clone(&removed),
                    handler,
                    logger,
                ));
            id
        };
        let cleanup: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            if let Some(inner) = inner_weak.upgrade() {
                inner
                    .lock()
                    .event_handlers
                    .raw_notification
                    .retain(|h| h.id != id);
            }
        });
        Unsubscribe {
            removed,
            cleanup: Arc::new(Mutex::new(Some(cleanup))),
        }
    }

    pub fn on_raw_notification(&self, handler: EventHandler) -> &Self {
        let _ = self.on_raw_notification_unsub(handler);
        self
    }

    pub fn use_event_middleware(&self, mw: Vec<Box<dyn EventMiddleware>>) -> &Self {
        let new_handler = {
            let mut inner = self.inner.lock();
            inner.event_middlewares.extend(mw);
            Self::build_event_handler_simple(&inner.event_middlewares, Arc::downgrade(&self.inner))
        };
        *self.final_event_handler.lock() = new_handler;
        self
    }
}
