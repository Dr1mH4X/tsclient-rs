//! Unified ordered event dispatcher, `Unsubscribe`, and `on`/`once`/`events` iterator —
//! mirrors `teamspeak-js/src/client/client.ts` events.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot, watch};

use crate::Error;
use crate::core::events::build_event_chain;
use crate::core::types::{
    AbortSignal, ConnectedEvent, DisconnectedEvent, Event, EventHandler, EventMiddleware,
    EventName, Logger, ViewChangedEvent, VoiceData,
};

use super::hooks::report_hook_panic;
use super::{Client, ClientInner};

/// Voice queue capacity (`MAX_PENDING_DELIVERIES` in JS).
pub(super) const MAX_QUEUED_SERIAL_EVENTS: usize = 256;

/// Minimum interval between voice-drop warning logs (mirrors JS `VOICE_DROP_WARN_INTERVAL_MS`).
pub(super) const VOICE_DROP_WARN_INTERVAL: Duration = Duration::from_secs(10);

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
}

impl std::fmt::Debug for Unsubscribe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unsubscribe")
            .field("unsubscribed", &self.removed.load(Ordering::Acquire))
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
    pub(super) fn invoke(&self, event: Event) {
        if self.removed.load(Ordering::Acquire) {
            return;
        }
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            (self.handler)(event);
        })) {
            report_hook_panic(payload);
        }
    }
}

pub(super) enum DeliveryKind {
    /// Server event (`ServerEventName`): runs through the pre-built `event_chain`.
    ServerEvent(Event),
    /// Lifecycle / view / kick event: bypasses `event_middlewares` and delivers directly.
    Direct(Event),
}

pub(super) struct OrderedDelivery {
    pub(super) kind: DeliveryKind,
    pub(super) done: Option<watch::Sender<bool>>,
    pub(super) wait_before: Option<watch::Receiver<bool>>,
}

type OrderedEventQueue = Arc<Mutex<VecDeque<OrderedDelivery>>>;

enum DrainStep {
    Deliver(OrderedDelivery),
    AnnounceViewChanged(Vec<ListenerEntry>, u64),
    Idle,
    Gone,
}

/// Unbounded FIFO dispatcher delivering server, view, kick, and lifecycle events
/// strictly in arrival order without holding `ClientInner`, coalescing `viewChanged`
/// once at the end of each drain turn (matching JS `#queue` and `#drain`).
pub(super) struct OrderedEventDispatcher {
    pending: OrderedEventQueue,
    wake: Arc<Notify>,
    inner_weak: Option<Weak<Mutex<ClientInner>>>,
    event_chain: Option<EventHandler>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl OrderedEventDispatcher {
    pub(super) fn new(wake: Arc<Notify>) -> Self {
        Self {
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake,
            inner_weak: None,
            event_chain: None,
            shutdown: None,
        }
    }

    pub(super) fn configure(
        &mut self,
        inner_weak: Weak<Mutex<ClientInner>>,
        event_chain: EventHandler,
    ) {
        self.inner_weak = Some(inner_weak);
        self.event_chain = Some(event_chain);
    }

    pub(super) fn event_chain(&self) -> Option<EventHandler> {
        self.event_chain.clone()
    }

    pub(super) fn pending_len(&self) -> usize {
        self.pending.lock().len()
    }

    pub(super) fn ensure_started(&mut self) {
        if self.shutdown.is_some() || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if self.inner_weak.is_some() && self.event_chain.is_some() {
            self.start();
            // Pick up any view change that bumped before the drain task spawned.
            self.wake.notify_one();
        }
    }

    pub(super) fn enqueue(&mut self, delivery: OrderedDelivery) -> Option<OrderedDelivery> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Some(delivery);
        }
        self.ensure_started();
        self.pending.lock().push_back(delivery);
        self.wake.notify_one();
        None
    }

    pub(super) fn enqueue_batch(&mut self, batch: Vec<OrderedDelivery>) {
        if batch.is_empty() {
            return;
        }
        self.ensure_started();
        {
            let mut pending = self.pending.lock();
            for delivery in batch {
                pending.push_back(delivery);
            }
        }
        self.wake.notify_one();
    }

    fn start(&mut self) {
        let Some(inner_weak) = self.inner_weak.clone() else {
            return;
        };
        let Some(event_chain) = self.event_chain.clone() else {
            return;
        };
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
                // Match JS `setImmediate(() => this.#drain())`: yield at least one turn
                // before draining a newly woken batch so continuations woken just before
                // this enqueue run first.
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    _ = tokio::task::yield_now() => {}
                }
                let mut turn_done: Vec<watch::Sender<bool>> = Vec::new();
                loop {
                    if matches!(
                        shutdown_rx.try_recv(),
                        Ok(_) | Err(oneshot::error::TryRecvError::Closed)
                    ) {
                        for tx in turn_done.drain(..) {
                            let _ = tx.send(true);
                        }
                        return;
                    }
                    let step = {
                        let mut p = pending.lock();
                        if let Some(delivery) = p.pop_front() {
                            DrainStep::Deliver(delivery)
                        } else {
                            drop(p);
                            if let Some(inner_arc) = inner_weak.upgrade() {
                                let inner = inner_arc.lock();
                                let mut p = pending.lock();
                                if let Some(delivery) = p.pop_front() {
                                    DrainStep::Deliver(delivery)
                                } else {
                                    drop(p);
                                    if let Some(revision) = inner.view.write().announce() {
                                        let handlers = inner.event_handlers.view_changed.clone();
                                        DrainStep::AnnounceViewChanged(handlers, revision)
                                    } else {
                                        DrainStep::Idle
                                    }
                                }
                            } else {
                                DrainStep::Gone
                            }
                        }
                    };
                    match step {
                        DrainStep::Deliver(delivery) => {
                            if let Some(mut gate) = delivery.wait_before
                                && !*gate.borrow()
                            {
                                tokio::select! {
                                    biased;
                                    _ = &mut shutdown_rx => {
                                        for tx in turn_done.drain(..) {
                                            let _ = tx.send(true);
                                        }
                                        return;
                                    }
                                    _ = async {
                                        while !*gate.borrow() {
                                            if gate.changed().await.is_err() {
                                                break;
                                            }
                                        }
                                    } => {}
                                }
                                tokio::select! {
                                    biased;
                                    _ = &mut shutdown_rx => {
                                        for tx in turn_done.drain(..) {
                                            let _ = tx.send(true);
                                        }
                                        return;
                                    }
                                    _ = tokio::task::yield_now() => {}
                                }
                            }
                            match delivery.kind {
                                DeliveryKind::ServerEvent(ev) => {
                                    // Wait for any active packet-processing lock on `ClientInner`
                                    // to release so middleware sees post-packet state.
                                    if let Some(inner_arc) = inner_weak.upgrade() {
                                        drop(inner_arc.lock());
                                    } else {
                                        for tx in turn_done.drain(..) {
                                            let _ = tx.send(true);
                                        }
                                        return;
                                    }
                                    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                                        event_chain(ev);
                                    })) {
                                        report_hook_panic(payload);
                                    }
                                }
                                DeliveryKind::Direct(ev) => {
                                    if let Some(inner_arc) = inner_weak.upgrade() {
                                        deliver_event_immediately(&inner_arc, ev);
                                    } else {
                                        for tx in turn_done.drain(..) {
                                            let _ = tx.send(true);
                                        }
                                        return;
                                    }
                                }
                            }
                            if let Some(done) = delivery.done {
                                turn_done.push(done);
                            }
                        }
                        DrainStep::AnnounceViewChanged(handlers, revision) => {
                            let ev = Event::ViewChanged(ViewChangedEvent { revision });
                            for entry in handlers {
                                entry.invoke(ev.clone());
                            }
                            for tx in turn_done.drain(..) {
                                let _ = tx.send(true);
                            }
                        }
                        DrainStep::Idle => {
                            for tx in turn_done.drain(..) {
                                let _ = tx.send(true);
                            }
                            break;
                        }
                        DrainStep::Gone => {
                            for tx in turn_done.drain(..) {
                                let _ = tx.send(true);
                            }
                            return;
                        }
                    }
                }
            }
        });
        self.shutdown = Some(shutdown_tx);
    }
}

struct VoiceDropTrackerInner {
    dropped: u64,
    last_warned: Option<tokio::time::Instant>,
    timer: Option<tokio::task::JoinHandle<()>>,
    timer_gen: u64,
    interval: Duration,
    logger: Arc<dyn Logger>,
}

impl Drop for VoiceDropTrackerInner {
    fn drop(&mut self) {
        if let Some(handle) = self.timer.take() {
            handle.abort();
        }
    }
}

/// Tracks dropped voice frames and rate-limits warning logs to at most once every 10 seconds,
/// scheduling a deferred flush timer for drops inside the window so short bursts are never lost
/// (mirrors JS `#dropVoice` / `#reportVoiceDrops`).
#[derive(Clone)]
pub(super) struct VoiceDropTracker {
    state: Arc<Mutex<VoiceDropTrackerInner>>,
}

impl VoiceDropTracker {
    pub(super) fn new(logger: Arc<dyn Logger>) -> Self {
        Self::with_interval(logger, VOICE_DROP_WARN_INTERVAL)
    }

    pub(super) fn with_interval(logger: Arc<dyn Logger>, interval: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(VoiceDropTrackerInner {
                dropped: 0,
                last_warned: None,
                timer: None,
                timer_gen: 0,
                interval,
                logger,
            })),
        }
    }

    pub(super) fn record(&self) {
        let log_payload = {
            let mut state = self.state.lock();
            state.dropped += 1;
            let now = tokio::time::Instant::now();
            let wait = match state.last_warned {
                None => Duration::ZERO,
                Some(prev) => state
                    .interval
                    .saturating_sub(now.saturating_duration_since(prev)),
            };
            if wait.is_zero() {
                Self::take_flush_locked(&mut state, now)
            } else {
                if state.timer.is_none() && tokio::runtime::Handle::try_current().is_ok() {
                    state.timer_gen = state.timer_gen.wrapping_add(1);
                    let expected_gen = state.timer_gen;
                    let weak = Arc::downgrade(&self.state);
                    state.timer = Some(tokio::spawn(async move {
                        tokio::time::sleep(wait).await;
                        let payload = if let Some(arc) = weak.upgrade() {
                            let mut guard = arc.lock();
                            if guard.timer_gen != expected_gen {
                                None
                            } else {
                                guard.timer = None;
                                Self::take_flush_locked(&mut guard, tokio::time::Instant::now())
                            }
                        } else {
                            None
                        };
                        if let Some((logger, count)) = payload {
                            logger.warn("voice dropped: listeners are not keeping up", &[&count]);
                        }
                    }));
                }
                None
            }
        };
        if let Some((logger, count)) = log_payload {
            logger.warn("voice dropped: listeners are not keeping up", &[&count]);
        }
    }

    pub(super) fn flush(&self) {
        let log_payload = {
            let mut state = self.state.lock();
            Self::take_flush_locked(&mut state, tokio::time::Instant::now())
        };
        if let Some((logger, count)) = log_payload {
            logger.warn("voice dropped: listeners are not keeping up", &[&count]);
        }
    }

    fn take_flush_locked(
        state: &mut VoiceDropTrackerInner,
        now: tokio::time::Instant,
    ) -> Option<(Arc<dyn Logger>, u64)> {
        if let Some(handle) = state.timer.take() {
            handle.abort();
        }
        state.timer_gen = state.timer_gen.wrapping_add(1);
        if state.dropped == 0 {
            return None;
        }
        let count = state.dropped;
        state.dropped = 0;
        state.last_warned = Some(now);
        Some((Arc::clone(&state.logger), count))
    }
}

// ---- EventIterator (JS `client.events(event, { signal })`) ----------------------

struct EventIteratorState {
    buffer: VecDeque<Event>,
    ended: bool,
    aborted: bool,
    abort_reason: Option<String>,
}

struct EventIteratorStops {
    stop_event: Option<Unsubscribe>,
    stop_disconnect: Option<Unsubscribe>,
    abort_listener: Option<(AbortSignal, u64)>,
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
    stops: Arc<Mutex<EventIteratorStops>>,
}

impl EventIterator {
    /// Number of frames dropped by this iterator due to bounded voice buffering.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn detach_stops(stops: &Arc<Mutex<EventIteratorStops>>) {
        let (a, b, abort_reg) = {
            let mut guard = stops.lock();
            (
                guard.stop_event.take(),
                guard.stop_disconnect.take(),
                guard.abort_listener.take(),
            )
        };
        if let Some(sub) = a {
            sub.unsubscribe();
        }
        if let Some(sub) = b {
            sub.unsubscribe();
        }
        if let Some((sig, id)) = abort_reg {
            sig.remove_on_abort(id);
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
            // Register the Notify waiter BEFORE checking state and dropping the mutex so a
            // concurrent `notify_waiters()` from `Disconnected`, abort, or `close()` is never missed.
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

            notified.await;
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
    pub(super) voice_data: Vec<ListenerEntry>,
    pub(super) connected: Vec<ListenerEntry>,
    pub(super) disconnected: Vec<ListenerEntry>,
    pub(super) kicked: Vec<ListenerEntry>,
    pub(super) plugin_command: Vec<ListenerEntry>,
    pub(super) notification: Vec<ListenerEntry>,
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
            voice_data: Vec::new(),
            connected: Vec::new(),
            disconnected: Vec::new(),
            kicked: Vec::new(),
            plugin_command: Vec::new(),
            notification: Vec::new(),
        }
    }

    pub(super) fn has_notification_listeners(&self) -> bool {
        !self.notification.is_empty()
    }

    pub(super) fn has_voice_listeners(&self) -> bool {
        !self.voice_data.is_empty()
    }

    pub(super) fn listeners_for(&self, name: EventName) -> Vec<ListenerEntry> {
        match name {
            EventName::TextMessage => self.text_message.clone(),
            EventName::ClientEnter => self.client_enter.clone(),
            EventName::ClientLeave => self.client_leave.clone(),
            EventName::ClientMoved => self.client_moved.clone(),
            EventName::ChannelCreated => self.channel_created.clone(),
            EventName::ChannelEdited => self.channel_edited.clone(),
            EventName::ChannelMoved => self.channel_moved.clone(),
            EventName::ChannelDeleted => self.channel_deleted.clone(),
            EventName::ChannelDescriptionChanged => self.channel_description_changed.clone(),
            EventName::ChannelPasswordChanged => self.channel_password_changed.clone(),
            EventName::ServerEdited => self.server_edited.clone(),
            EventName::ClientUpdated => self.client_updated.clone(),
            EventName::ClientServerGroupAdded => self.client_server_group_added.clone(),
            EventName::ClientServerGroupRemoved => self.client_server_group_removed.clone(),
            EventName::ClientChannelGroupChanged => self.client_channel_group_changed.clone(),
            EventName::ChannelSubscribed => self.channel_subscribed.clone(),
            EventName::ChannelUnsubscribed => self.channel_unsubscribed.clone(),
            EventName::PluginCommand => self.plugin_command.clone(),
            EventName::ClientChatComposing => self.client_chat_composing.clone(),
            EventName::ClientChatClosed => self.client_chat_closed.clone(),
            EventName::ViewReady => self.view_ready.clone(),
            EventName::ViewChanged => self.view_changed.clone(),
            EventName::Poked => self.poked.clone(),
            EventName::Notification => self.notification.clone(),
            EventName::Connected => self.connected.clone(),
            EventName::Disconnected => self.disconnected.clone(),
            EventName::Kicked => self.kicked.clone(),
            EventName::VoiceData => self.voice_data.clone(),
        }
    }

    fn slot_mut(&mut self, name: EventName) -> &mut Vec<ListenerEntry> {
        match name {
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
            EventName::VoiceData => &mut self.voice_data,
        }
    }
}

/// Terminal delivery invoked from the dispatcher drain task (or sync fallback) with
/// no `ClientInner` lock held.
fn deliver_event_immediately(inner: &Arc<Mutex<ClientInner>>, ev: Event) {
    let name = ev.event_name();
    let handlers = {
        let guard = inner.lock();
        guard.event_handlers.listeners_for(name)
    };
    for entry in handlers {
        entry.invoke(ev.clone());
    }
}

// ---- ClientInner event delivery -------------------------------------------------

impl ClientInner {
    /// Whether the shared delivery queue has exceeded `MAX_QUEUED_SERIAL_EVENTS` (256),
    /// matching JS `this.#queue.length > MAX_PENDING_DELIVERIES`.
    pub(super) fn voice_queue_full(&self) -> bool {
        self.ordered_events.pending_len() + self.deferred_events.len() > MAX_QUEUED_SERIAL_EVENTS
    }

    /// Queue incoming voice audio onto the single shared ordered event queue,
    /// bypassing `event_middlewares` completely (matching JS `#handleVoicePacket`).
    pub(super) fn dispatch_voice_data(&mut self, data: VoiceData) {
        if !self.event_handlers.has_voice_listeners() {
            return;
        }
        if self.voice_queue_full() {
            self.voice_drop_tracker.record();
            return;
        }
        let delivery = OrderedDelivery {
            kind: DeliveryKind::Direct(Event::VoiceData(data)),
            done: None,
            wait_before: None,
        };
        if self.defer_events {
            self.deferred_events.push(delivery);
            return;
        }
        if let Some(OrderedDelivery {
            kind: DeliveryKind::Direct(ev),
            ..
        }) = self.ordered_events.enqueue(delivery)
        {
            for entry in self.event_handlers.voice_data.clone() {
                entry.invoke(ev.clone());
            }
        }
    }

    pub(super) fn emit_connected(&mut self, event: ConnectedEvent) {
        let delivery = OrderedDelivery {
            kind: DeliveryKind::Direct(Event::Connected(event)),
            done: None,
            wait_before: self.connect_release_rx.take(),
        };
        if self.defer_events {
            self.deferred_events.push(delivery);
            return;
        }
        if let Some(OrderedDelivery {
            kind: DeliveryKind::Direct(ev),
            ..
        }) = self.ordered_events.enqueue(delivery)
        {
            for entry in self.event_handlers.connected.clone() {
                entry.invoke(ev.clone());
            }
        }
    }

    pub(super) fn emit_disconnected(
        &mut self,
        event: DisconnectedEvent,
    ) -> Option<watch::Receiver<bool>> {
        let (done_tx, done_rx) = watch::channel(false);
        let delivery = OrderedDelivery {
            kind: DeliveryKind::Direct(Event::Disconnected(event)),
            done: Some(done_tx),
            wait_before: None,
        };
        if self.defer_events {
            self.pending_disconnect_done = Some(done_rx.clone());
            self.deferred_events.push(delivery);
            return Some(done_rx);
        }
        match self.ordered_events.enqueue(delivery) {
            None => {
                self.pending_disconnect_done = Some(done_rx.clone());
                Some(done_rx)
            }
            Some(OrderedDelivery {
                kind: DeliveryKind::Direct(ev),
                done,
                ..
            }) => {
                for entry in self.event_handlers.disconnected.clone() {
                    entry.invoke(ev.clone());
                }
                if let Some(revision) = self.view.write().announce() {
                    let vc = Event::ViewChanged(ViewChangedEvent { revision });
                    for entry in self.event_handlers.view_changed.clone() {
                        entry.invoke(vc.clone());
                    }
                }
                if let Some(tx) = done {
                    let _ = tx.send(true);
                }
                None
            }
            Some(OrderedDelivery {
                kind: DeliveryKind::ServerEvent(_),
                done,
                ..
            }) => {
                if let Some(tx) = done {
                    let _ = tx.send(true);
                }
                None
            }
        }
    }

    pub(super) fn dispatch_event(&mut self, event: Event) {
        match event {
            Event::Connected(c) => {
                self.emit_connected(c);
                return;
            }
            Event::Disconnected(d) => {
                let _ = self.emit_disconnected(d);
                return;
            }
            Event::VoiceData(vd) => {
                self.dispatch_voice_data(vd);
                return;
            }
            _ => {}
        }
        let kind = if event.is_server_event() {
            DeliveryKind::ServerEvent(event)
        } else {
            DeliveryKind::Direct(event)
        };
        let delivery = OrderedDelivery {
            kind,
            done: None,
            wait_before: None,
        };
        if self.defer_events {
            self.deferred_events.push(delivery);
            return;
        }
        if let Some(OrderedDelivery { kind, .. }) = self.ordered_events.enqueue(delivery) {
            let ev = match kind {
                DeliveryKind::ServerEvent(ev) | DeliveryKind::Direct(ev) => ev,
            };
            let handlers = self.event_handlers.listeners_for(ev.event_name());
            for entry in handlers {
                entry.invoke(ev.clone());
            }
        }
    }
}

// ---- Client event registration & pre-built event middleware chain ---------------

impl Client {
    /// Build the event middleware chain ONCE at client construction (matching JS
    /// `buildEventChain` in `client.ts`). The terminal base handler delivers directly
    /// to listeners so calling `next()` more than once dispatches every call in order.
    pub(super) fn build_event_chain_dispatcher(
        middlewares: &[Box<dyn EventMiddleware>],
        inner_weak: Weak<Mutex<ClientInner>>,
    ) -> EventHandler {
        let base: EventHandler = Arc::new(move |ev: Event| {
            let Some(inner) = inner_weak.upgrade() else {
                return;
            };
            deliver_event_immediately(&inner, ev);
        });
        build_event_chain(middlewares, base)
    }

    pub(super) fn flush_deferred_events(inner: &Arc<Mutex<ClientInner>>) {
        let sync_batch = {
            let mut i = inner.lock();
            i.defer_events = false;
            let batch = std::mem::take(&mut i.deferred_events);
            if tokio::runtime::Handle::try_current().is_ok() {
                i.ordered_events.ensure_started();
                if !batch.is_empty() {
                    i.ordered_events.enqueue_batch(batch);
                }
                None
            } else {
                let event_chain = i.ordered_events.event_chain();
                Some((batch, event_chain))
            }
        };
        if let Some((batch, event_chain)) = sync_batch {
            let mut turn_done = Vec::new();
            for OrderedDelivery { kind, done, .. } in batch {
                match kind {
                    DeliveryKind::ServerEvent(ev) => {
                        if let Some(ref chain) = event_chain {
                            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                                chain(ev);
                            })) {
                                report_hook_panic(payload);
                            }
                        } else {
                            deliver_event_immediately(inner, ev);
                        }
                    }
                    DeliveryKind::Direct(ev) => {
                        deliver_event_immediately(inner, ev);
                    }
                }
                if let Some(tx) = done {
                    turn_done.push(tx);
                }
            }
            let view_changed = {
                let i = inner.lock();
                i.view
                    .write()
                    .announce()
                    .map(|rev| (i.event_handlers.view_changed.clone(), rev))
            };
            if let Some((handlers, revision)) = view_changed {
                let ev = Event::ViewChanged(ViewChangedEvent { revision });
                for entry in handlers {
                    entry.invoke(ev.clone());
                }
            }
            for tx in turn_done {
                let _ = tx.send(true);
            }
        }
    }

    /// Subscribe to an event by [`EventName`], returning an [`Unsubscribe`] handle
    /// (mirrors JS `Client.on`).
    pub fn on(&self, event: EventName, handler: EventHandler) -> Unsubscribe {
        let inner_weak = Arc::downgrade(&self.inner);
        let mut inner = self.inner.lock();
        inner.ordered_events.ensure_started();
        let id = inner.event_handlers.next_id;
        inner.event_handlers.next_id = id.wrapping_add(1);
        let removed = Arc::new(AtomicBool::new(false));

        let entry = ListenerEntry {
            id,
            removed: Arc::clone(&removed),
            handler,
        };
        inner.event_handlers.slot_mut(event).push(entry);
        let cleanup: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            if let Some(inner) = inner_weak.upgrade() {
                let mut guard = inner.lock();
                guard.event_handlers.slot_mut(event).retain(|e| e.id != id);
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

    /// Iterate asynchronously over `event` (mirrors JS `Client.events(event, { signal })`).
    pub fn events(&self, event: EventName, signal: Option<&AbortSignal>) -> EventIterator {
        let already_aborted = signal.is_some_and(AbortSignal::is_aborted);
        let state = Arc::new(Mutex::new(EventIteratorState {
            buffer: VecDeque::new(),
            ended: already_aborted,
            aborted: already_aborted,
            abort_reason: already_aborted.then(|| {
                signal
                    .and_then(AbortSignal::reason)
                    .unwrap_or_else(|| "aborted".to_string())
            }),
        }));
        let wake = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicU64::new(0));
        let stops = Arc::new(Mutex::new(EventIteratorStops {
            stop_event: None,
            stop_disconnect: None,
            abort_listener: None,
        }));

        if already_aborted {
            return EventIterator {
                state,
                wake,
                dropped,
                stops,
            };
        }

        let is_voice = event == EventName::VoiceData;
        let state_c = Arc::clone(&state);
        let wake_c = Arc::clone(&wake);
        let dropped_c = Arc::clone(&dropped);
        let voice_drop_tracker = self.inner.lock().voice_drop_tracker.clone();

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
            if did_drop {
                voice_drop_tracker.record();
            }
            wake_c.notify_one();
        });

        let stop_event = self.on(event, push_handler);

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
            guard.stop_event = Some(stop_event);
            guard.stop_disconnect = stop_disconnect;
        }
        if state.lock().ended {
            EventIterator::detach_stops(&stops);
            return EventIterator {
                state,
                wake,
                dropped,
                stops,
            };
        }

        if let Some(sig) = signal {
            let sig_c = sig.clone();
            let state_a = Arc::clone(&state);
            let wake_a = Arc::clone(&wake);
            let stops_a = Arc::clone(&stops);
            if let Some(id) = sig.register_on_abort(move || {
                let reason = sig_c.reason().unwrap_or_else(|| "aborted".to_string());
                {
                    let mut guard = state_a.lock();
                    guard.aborted = true;
                    guard.abort_reason = Some(reason);
                    guard.ended = true;
                    guard.buffer.clear();
                }
                EventIterator::detach_stops(&stops_a);
                wake_a.notify_waiters();
            }) {
                stops.lock().abort_listener = Some((sig.clone(), id));
                if state.lock().ended {
                    EventIterator::detach_stops(&stops);
                }
            }
        }

        EventIterator {
            state,
            wake,
            dropped,
            stops,
        }
    }
}
