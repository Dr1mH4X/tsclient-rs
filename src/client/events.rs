//! Ordered & serial event dispatchers, event handler table, and `on_*` registrations.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::events::build_event_chain;
use crate::types::{
    ConnectedEvent, DisconnectedEvent, Event, EventHandler, EventMiddleware, Logger,
    ViewChangedEvent,
};

use super::{Client, ClientInner};

/// 串行队列单句柄容量上限（用于 voice_data / server_info_updated）。
pub(super) const MAX_QUEUED_SERIAL_EVENTS: usize = 256;

/// 插件命令串行队列容量上限。
const MAX_QUEUED_PLUGIN_COMMANDS: usize = 1024;

/// 统一有序串行队列容量上限：所有客户端事件、频道事件、视图事件与被踢事件共享此队列，
/// 严格按收包先后顺序依次派发，且回调执行时不持有任何内部锁。
const MAX_QUEUED_ORDERED_EVENTS: usize = 4096;

type OrderedEventItem = (Vec<EventHandler>, Event);
type OrderedEventQueue = Arc<Mutex<VecDeque<OrderedEventItem>>>;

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
        handlers: Vec<EventHandler>,
        event: Event,
    ) -> Option<(Vec<EventHandler>, Event)> {
        if handlers.is_empty() {
            return None;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return Some((handlers, event));
        }
        if self.shutdown.is_none() {
            self.start();
        }
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.len() >= MAX_QUEUED_ORDERED_EVENTS {
                pending.pop_front();
            }
            pending.push_back((handlers, event));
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
                    let next = pending.lock().unwrap().pop_front();
                    let Some((handlers, event)) = next else {
                        break;
                    };
                    for handler in handlers {
                        let ev = event.clone();
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            handler(ev);
                        }));
                    }
                }
            }
        });
        self.shutdown = Some(shutdown_tx);
    }
}

/// Delivers state updates to one handler in dispatch order: a drain task
/// pops a bounded FIFO, so an older record can never overtake a newer one
/// and a slow handler cannot accumulate unbounded work.
pub(super) struct SerialEventHandler {
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    max_queued: usize,
    shutdown: Option<oneshot::Sender<()>>,
}

impl SerialEventHandler {
    pub(super) fn new(handler: EventHandler) -> Self {
        Self::with_capacity(handler, MAX_QUEUED_SERIAL_EVENTS)
    }

    fn with_capacity(handler: EventHandler, max_queued: usize) -> Self {
        Self {
            handler,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            max_queued,
            shutdown: None,
        }
    }

    pub(super) fn enqueue(&mut self, event: Event) {
        if self.shutdown.is_none() {
            self.start();
        }
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.len() >= self.max_queued {
                pending.pop_front();
            }
            pending.push_back(event);
        }
        self.wake.notify_one();
    }

    fn start(&mut self) {
        let handler = Arc::clone(&self.handler);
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
                    let next = pending.lock().unwrap().pop_front();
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

/// Cap on raw notifications queued per handler; past it the queue resets
/// and signals an overflow event instead of dropping individual signaling packets.
pub(super) const MAX_QUEUED_RAW_NOTIFICATIONS: usize = 256;

/// Delivers raw notifications to one handler in strict dispatch order:
/// a drain task pops a bounded FIFO. When queue reaches 256, it clears
/// pending items and delivers `Event::NotificationOverflow`.
pub(super) struct SerialRawNotificationHandler {
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    shutdown: Option<oneshot::Sender<()>>,
    logger: Arc<dyn Logger>,
}

impl SerialRawNotificationHandler {
    pub(super) fn new(handler: EventHandler, logger: Arc<dyn Logger>) -> Self {
        Self {
            handler,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            shutdown: None,
            logger,
        }
    }

    pub(super) fn enqueue(&mut self, event: Event) {
        if self.shutdown.is_none() {
            self.start();
        }
        {
            let mut pending = self.pending.lock().unwrap();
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
                    let next = pending.lock().unwrap().pop_front();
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

pub(super) enum LifecycleJob {
    Connected {
        handlers: Vec<EventHandler>,
        event: ConnectedEvent,
    },
    Disconnected {
        handlers: Vec<EventHandler>,
        event: DisconnectedEvent,
        done: watch::Sender<bool>,
    },
}

/// Serializes `connected` and `disconnected` listener callbacks so a slow
/// disconnect callback from an earlier session can never overtake a reconnect.
pub(super) struct LifecycleDispatcher {
    tx: mpsc::UnboundedSender<LifecycleJob>,
    _shutdown: oneshot::Sender<()>,
}

impl LifecycleDispatcher {
    pub(super) fn spawn() -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<LifecycleJob>();
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        tokio::spawn(async move {
            loop {
                let job = tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    maybe = rx.recv() => match maybe {
                        Some(job) => job,
                        None => break,
                    },
                };
                match job {
                    LifecycleJob::Connected { handlers, event } => {
                        for h in handlers {
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                h(Event::Connected(event));
                            }));
                        }
                    }
                    LifecycleJob::Disconnected {
                        handlers,
                        event,
                        done,
                    } => {
                        for h in handlers {
                            let e = event.clone();
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                h(Event::Disconnected(e));
                            }));
                        }
                        let _ = done.send(true);
                    }
                }
            }
        });
        Self {
            tx,
            _shutdown: shutdown_tx,
        }
    }

    pub(super) fn dispatch(&mut self, job: LifecycleJob) {
        let _ = self.tx.send(job);
    }
}

// ---- Event handler storage ------------------------------------------------------

pub(super) struct EventHandlers {
    pub(super) text_message: Vec<EventHandler>,
    pub(super) client_enter: Vec<EventHandler>,
    pub(super) client_updated: Vec<EventHandler>,
    pub(super) client_leave: Vec<EventHandler>,
    pub(super) client_moved: Vec<EventHandler>,
    pub(super) client_server_group_added: Vec<EventHandler>,
    pub(super) client_server_group_removed: Vec<EventHandler>,
    pub(super) client_channel_group_changed: Vec<EventHandler>,
    pub(super) view_ready: Vec<EventHandler>,
    pub(super) view_changed: Vec<EventHandler>,
    pub(super) server_info_updated: Vec<SerialEventHandler>,
    pub(super) server_edited: Vec<EventHandler>,
    pub(super) channel_created: Vec<EventHandler>,
    pub(super) channel_edited: Vec<EventHandler>,
    pub(super) channel_moved: Vec<EventHandler>,
    pub(super) channel_deleted: Vec<EventHandler>,
    pub(super) channel_description_changed: Vec<EventHandler>,
    pub(super) channel_password_changed: Vec<EventHandler>,
    pub(super) channel_subscribed: Vec<EventHandler>,
    pub(super) channel_unsubscribed: Vec<EventHandler>,
    pub(super) client_chat_composing: Vec<EventHandler>,
    pub(super) client_chat_closed: Vec<EventHandler>,
    pub(super) poked: Vec<EventHandler>,
    pub(super) own_permissions_changed: Vec<EventHandler>,
    pub(super) voice_data: Vec<SerialEventHandler>,
    pub(super) connected: Vec<EventHandler>,
    pub(super) disconnected: Vec<EventHandler>,
    pub(super) kicked: Vec<EventHandler>,
    pub(super) plugin_command: Vec<SerialEventHandler>,
    pub(super) raw_notification: Vec<SerialRawNotificationHandler>,
}

impl EventHandlers {
    pub(super) fn new() -> Self {
        Self {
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
            connected: Vec::new(),
            disconnected: Vec::new(),
            kicked: Vec::new(),
            plugin_command: Vec::new(),
            raw_notification: Vec::new(),
        }
    }
}

// ---- ClientInner event delivery -------------------------------------------------

impl ClientInner {
    /// 视图版本推进时派发一次 `ViewChanged`；`Empty` / `Loading` 阶段静默不发。
    pub(super) fn announce_view_changed(&mut self) {
        let revision = self.view.write().unwrap().announce();
        if let Some(revision) = revision {
            self.dispatch_event(Event::ViewChanged(ViewChangedEvent { revision }));
        }
    }

    fn ensure_lifecycle(&mut self) -> Option<&mut LifecycleDispatcher> {
        if self.lifecycle.is_none() && tokio::runtime::Handle::try_current().is_ok() {
            self.lifecycle = Some(LifecycleDispatcher::spawn());
        }
        self.lifecycle.as_mut()
    }

    pub(super) fn emit_connected(&mut self, event: ConnectedEvent) {
        let handlers = self.event_handlers.connected.clone();
        if handlers.is_empty() {
            return;
        }
        if let Some(lifecycle) = self.ensure_lifecycle() {
            lifecycle.dispatch(LifecycleJob::Connected { handlers, event });
        } else {
            for h in handlers {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    h(Event::Connected(event));
                }));
            }
        }
    }

    pub(super) fn emit_disconnected(
        &mut self,
        event: DisconnectedEvent,
    ) -> Option<watch::Receiver<bool>> {
        let handlers = self.event_handlers.disconnected.clone();
        if handlers.is_empty() {
            return None;
        }
        let (done_tx, done_rx) = watch::channel(false);
        if let Some(lifecycle) = self.ensure_lifecycle() {
            lifecycle.dispatch(LifecycleJob::Disconnected {
                handlers,
                event,
                done: done_tx,
            });
            self.pending_disconnect_done = Some(done_rx.clone());
            Some(done_rx)
        } else {
            for h in handlers {
                let e = event.clone();
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    h(Event::Disconnected(e));
                }));
            }
            None
        }
    }

    pub(super) fn dispatch_event(&mut self, event: Event) {
        if self.defer_events {
            self.deferred_events.push(event);
            return;
        }
        let dispatched = Arc::new(Mutex::new(None::<Event>));
        let base: EventHandler = {
            let d = Arc::clone(&dispatched);
            Arc::new(move |ev: Event| {
                *d.lock().unwrap() = Some(ev);
            })
        };
        let chain = build_event_chain(&self.event_middlewares, base);
        chain(event);
        if let Some(evt) = dispatched.lock().unwrap().take() {
            if let Some((handlers, event)) = self.deliver_event(evt) {
                for h in handlers {
                    let ev = event.clone();
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        h(ev);
                    }));
                }
            }
        }
    }

    pub(super) fn deliver_event(&mut self, evt: Event) -> Option<(Vec<EventHandler>, Event)> {
        match evt {
            Event::TextMessage(msg) => {
                for h in &self.event_handlers.text_message {
                    let h = Arc::clone(h);
                    let m = msg.clone();
                    tokio::spawn(async move {
                        h(Event::TextMessage(m));
                    });
                }
                None
            }
            Event::ClientEnter(event) => {
                let handlers = self.event_handlers.client_enter.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientEnter(event))
            }
            Event::ClientUpdated(event) => {
                let handlers = self.event_handlers.client_updated.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientUpdated(event))
            }
            Event::ClientLeave(event) => {
                let handlers = self.event_handlers.client_leave.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientLeave(event))
            }
            Event::ClientMoved(event) => {
                let handlers = self.event_handlers.client_moved.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientMoved(event))
            }
            Event::ClientServerGroupAdded(event) => {
                let handlers = self.event_handlers.client_server_group_added.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientServerGroupAdded(event))
            }
            Event::ClientServerGroupRemoved(event) => {
                let handlers = self.event_handlers.client_server_group_removed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientServerGroupRemoved(event))
            }
            Event::ClientChannelGroupChanged(event) => {
                let handlers = self.event_handlers.client_channel_group_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChannelGroupChanged(event))
            }
            Event::ViewReady(event) => {
                let handlers = self.event_handlers.view_ready.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ViewReady(event))
            }
            Event::ViewChanged(event) => {
                let handlers = self.event_handlers.view_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ViewChanged(event))
            }
            Event::ServerInfoUpdated(info) => {
                for handler in &mut self.event_handlers.server_info_updated {
                    handler.enqueue(Event::ServerInfoUpdated(info.clone()));
                }
                None
            }
            Event::ServerEdited(evt) => {
                for h in &self.event_handlers.server_edited {
                    let h = Arc::clone(h);
                    let e = evt.clone();
                    tokio::spawn(async move {
                        h(Event::ServerEdited(e));
                    });
                }
                None
            }
            Event::ChannelCreated(evt) => {
                let handlers = self.event_handlers.channel_created.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelCreated(evt))
            }
            Event::ChannelEdited(evt) => {
                let handlers = self.event_handlers.channel_edited.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelEdited(evt))
            }
            Event::ChannelMoved(evt) => {
                let handlers = self.event_handlers.channel_moved.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelMoved(evt))
            }
            Event::ChannelDeleted(evt) => {
                let handlers = self.event_handlers.channel_deleted.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelDeleted(evt))
            }
            Event::ChannelDescriptionChanged(evt) => {
                let handlers = self.event_handlers.channel_description_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelDescriptionChanged(evt))
            }
            Event::ChannelPasswordChanged(evt) => {
                let handlers = self.event_handlers.channel_password_changed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelPasswordChanged(evt))
            }
            Event::ChannelSubscribed(evt) => {
                let handlers = self.event_handlers.channel_subscribed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelSubscribed(evt))
            }
            Event::ChannelUnsubscribed(evt) => {
                let handlers = self.event_handlers.channel_unsubscribed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ChannelUnsubscribed(evt))
            }
            Event::ClientChatComposing(evt) => {
                let handlers = self.event_handlers.client_chat_composing.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChatComposing(evt))
            }
            Event::ClientChatClosed(evt) => {
                let handlers = self.event_handlers.client_chat_closed.clone();
                self.ordered_events
                    .enqueue(handlers, Event::ClientChatClosed(evt))
            }
            Event::OwnPermissionsChanged => {
                for handler in &self.event_handlers.own_permissions_changed {
                    let handler = Arc::clone(handler);
                    tokio::spawn(async move {
                        handler(Event::OwnPermissionsChanged);
                    });
                }
                None
            }
            Event::Poked(evt) => {
                for h in &self.event_handlers.poked {
                    let h = Arc::clone(h);
                    let e = evt.clone();
                    tokio::spawn(async move {
                        h(Event::Poked(e));
                    });
                }
                None
            }
            Event::VoiceData(data) => {
                for handler in &mut self.event_handlers.voice_data {
                    handler.enqueue(Event::VoiceData(data.clone()));
                }
                None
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
                self.ordered_events.enqueue(handlers, Event::Kicked(evt))
            }
            Event::PluginCommand(evt) => {
                for handler in &mut self.event_handlers.plugin_command {
                    handler.enqueue(Event::PluginCommand(evt.clone()));
                }
                None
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
                .and_then(|inner| inner.lock().unwrap().deliver_event(ev));
            // 同步回退路径同样在释放 inner 锁后执行回调，避免死锁。
            if let Some((handlers, event)) = sync_delivery {
                for h in handlers {
                    let ev = event.clone();
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        h(ev);
                    }));
                }
            }
        });
        build_event_chain(middlewares, base)
    }

    pub(super) fn flush_deferred_events(
        inner: &Arc<Mutex<ClientInner>>,
        final_event_handler: &Arc<Mutex<EventHandler>>,
    ) {
        loop {
            let events = {
                let mut i = inner.lock().unwrap();
                i.defer_events = false;
                if i.deferred_events.is_empty() {
                    break;
                }
                std::mem::take(&mut i.deferred_events)
            };
            let handler = final_event_handler.lock().unwrap().clone();
            for ev in events {
                handler(ev);
            }
        }
    }

    pub fn on_own_permissions_changed(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .own_permissions_changed
            .push(handler);
        self
    }

    pub fn on_text_message(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .text_message
            .push(handler);
        self
    }

    pub fn on_client_enter(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_enter)
    }

    pub fn on_client_updated(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_updated)
    }

    pub fn on_client_leave(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_leave)
    }

    pub fn on_client_moved(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_moved)
    }

    pub fn on_client_server_group_added(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_server_group_added)
    }

    pub fn on_client_server_group_removed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_server_group_removed)
    }

    pub fn on_client_channel_group_changed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_channel_group_changed)
    }

    /// 订阅视图就绪事件（`channellistfinished` 构建频道树后触发一次）。
    pub fn on_view_ready(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.view_ready)
    }

    /// 订阅视图变更事件（`Loading` 阶段静默，仅在 `Live` / `Stale` 推进版本后触发）。
    pub fn on_view_changed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.view_changed)
    }

    /// 串行订阅虚拟服务器信息快照更新（涵盖 `initserver`、`notifyserveredited`、`notifyserverupdated` 及 `serverinfo` 回写）。
    pub fn on_server_info_updated(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .server_info_updated
            .push(SerialEventHandler::new(handler));
        self
    }

    /// 订阅 `notifyserveredited` 编辑事件（含操作者信息与变更键值）。
    pub fn on_server_edited(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .server_edited
            .push(handler);
        self
    }

    /// 串行订阅 `notifychannelcreated`（`Event::ChannelCreated`）。
    pub fn on_channel_created(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_created)
    }

    /// 串行订阅 `notifychanneledited`（`Event::ChannelEdited`）；`channelgetdescription`
    /// 的应答不算编辑，不会触发。
    pub fn on_channel_edited(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_edited)
    }

    /// 串行订阅 `notifychannelmoved`（`Event::ChannelMoved`）。
    pub fn on_channel_moved(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_moved)
    }

    /// 串行订阅 `notifychanneldeleted`（`Event::ChannelDeleted`）。
    pub fn on_channel_deleted(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_deleted)
    }

    /// 串行订阅 `notifychanneldescriptionchanged`（`Event::ChannelDescriptionChanged`）。
    pub fn on_channel_description_changed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_description_changed)
    }

    /// 串行订阅 `notifychannelpasswordchanged`（`Event::ChannelPasswordChanged`）。
    pub fn on_channel_password_changed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_password_changed)
    }

    /// 串行订阅 `notifychannelsubscribed`（`Event::ChannelSubscribed`）。
    pub fn on_channel_subscribed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_subscribed)
    }

    /// 串行订阅 `notifychannelunsubscribed`（`Event::ChannelUnsubscribed`）；派发前视图已移除该频道内除自身外的客户端。
    pub fn on_channel_unsubscribed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.channel_unsubscribed)
    }

    /// 串行订阅 `notifyclientchatcomposing`（`Event::ClientChatComposing`）。
    pub fn on_client_chat_composing(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_chat_composing)
    }

    /// 串行订阅 `notifyclientchatclosed`（`Event::ClientChatClosed`）。
    pub fn on_client_chat_closed(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.client_chat_closed)
    }

    fn push_ordered_handler(
        &self,
        handler: EventHandler,
        slot: impl FnOnce(&mut EventHandlers) -> &mut Vec<EventHandler>,
    ) -> &Self {
        let mut inner = self.inner.lock().unwrap();
        slot(&mut inner.event_handlers).push(handler);
        self
    }

    pub fn on_poked(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .poked
            .push(handler);
        self
    }

    pub fn on_voice_data(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .voice_data
            .push(SerialEventHandler::new(handler));
        self
    }

    pub fn on_connected(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .connected
            .push(handler);
        self
    }

    pub fn on_disconnected(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .disconnected
            .push(handler);
        self
    }

    pub fn on_kicked(&self, handler: EventHandler) -> &Self {
        self.push_ordered_handler(handler, |h| &mut h.kicked)
    }

    pub fn on_plugin_command(&self, handler: EventHandler) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .plugin_command
            .push(SerialEventHandler::with_capacity(
                handler,
                MAX_QUEUED_PLUGIN_COMMANDS,
            ));
        self
    }

    pub fn on_raw_notification(&self, handler: EventHandler) -> &Self {
        let logger = Arc::clone(&self.logger);
        self.inner
            .lock()
            .unwrap()
            .event_handlers
            .raw_notification
            .push(SerialRawNotificationHandler::new(handler, logger));
        self
    }

    pub fn use_event_middleware(&self, mw: Vec<Box<dyn EventMiddleware>>) -> &Self {
        let new_handler = {
            let mut inner = self.inner.lock().unwrap();
            inner.event_middlewares.extend(mw);
            Self::build_event_handler_simple(&inner.event_middlewares, Arc::downgrade(&self.inner))
        };
        *self.final_event_handler.lock().unwrap() = new_handler;
        self
    }
}
