//! Client lifecycle & connection management — mirrors `teamspeak-js/src/client.ts`

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::Error;
use crate::command::parse_command;
use crate::commands::{self, CommandTracker};
use crate::connection_info::build_set_connection_info;
use crate::crypto::{Crypt, Identity};
use crate::discovery::Resolver;
use crate::errors::{HandshakeError, RemovedError};
use crate::events::{build_command_chain, build_event_chain};
use crate::helpers::split_command_rows;
use crate::notifications::{NotificationResult, handle_notification};
use crate::server_info::{ServerCapabilities, unknown_server_capabilities};
use crate::throttle::CommandThrottle;
use crate::transfer::{self, FileTransferTracker, FtNotification};
use crate::transport::{
    Packet, PacketHandler, PacketLoss, PacketSender, PacketType, RoundTrip, TrafficSnapshot,
};
pub use crate::types::AbortSignal;
pub use crate::types::ClientStatus;
use crate::types::*;
use crate::view::{self, ViewStore};

// ---- Internal helpers -----------------------------------------------------------

#[derive(Clone)]
pub(crate) struct ClientInitOptions {
    pub(crate) server_password: String,
    pub(crate) default_channel: String,
    pub(crate) default_channel_password: String,
}

impl From<&ClientOptions> for ClientInitOptions {
    fn from(opts: &ClientOptions) -> Self {
        Self {
            server_password: opts.server_password.clone().unwrap_or_default(),
            default_channel: opts.default_channel.clone().unwrap_or_default(),
            default_channel_password: opts.default_channel_password.clone().unwrap_or_default(),
        }
    }
}

/// 串行队列单句柄容量上限（用于 voice_data / server_info_updated）。
const MAX_QUEUED_SERIAL_EVENTS: usize = 256;

/// 插件命令串行队列容量上限。
const MAX_QUEUED_PLUGIN_COMMANDS: usize = 1024;

/// The only commands accepted before crypto init completes (when packets still use the public dummy key).
const PRE_INIT_COMMANDS: &[&str] = &["clientinitiv", "initivexpand2", "error"];

/// 统一有序串行队列容量上限：所有客户端事件、频道事件、视图事件与被踢事件共享此队列，
/// 严格按收包先后顺序依次派发，且回调执行时不持有任何内部锁。
const MAX_QUEUED_ORDERED_EVENTS: usize = 4096;

type OrderedEventItem = (Vec<EventHandler>, Event);
type OrderedEventQueue = Arc<Mutex<VecDeque<OrderedEventItem>>>;

struct OrderedEventDispatcher {
    pending: OrderedEventQueue,
    wake: Arc<Notify>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl OrderedEventDispatcher {
    fn new() -> Self {
        Self {
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            shutdown: None,
        }
    }

    fn enqueue(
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
struct SerialEventHandler {
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    max_queued: usize,
    shutdown: Option<oneshot::Sender<()>>,
}

impl SerialEventHandler {
    fn new(handler: EventHandler) -> Self {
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

    fn enqueue(&mut self, event: Event) {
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
const MAX_QUEUED_RAW_NOTIFICATIONS: usize = 256;

/// Delivers raw notifications to one handler in strict dispatch order:
/// a drain task pops a bounded FIFO. When queue reaches 256, it clears
/// pending items and delivers `Event::NotificationOverflow`.
struct SerialRawNotificationHandler {
    handler: EventHandler,
    pending: Arc<Mutex<VecDeque<Event>>>,
    wake: Arc<Notify>,
    shutdown: Option<oneshot::Sender<()>>,
    logger: Arc<dyn Logger>,
}

impl SerialRawNotificationHandler {
    fn new(handler: EventHandler, logger: Arc<dyn Logger>) -> Self {
        Self {
            handler,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            wake: Arc::new(Notify::new()),
            shutdown: None,
            logger,
        }
    }

    fn enqueue(&mut self, event: Event) {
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

enum LifecycleJob {
    Connected(Vec<Arc<dyn Fn() + Send + Sync>>),
    Disconnected {
        handlers: Vec<EventHandler>,
        err: Option<Error>,
        done: watch::Sender<bool>,
    },
}

/// Serializes `connected` and `disconnected` listener callbacks so a slow
/// disconnect callback from an earlier session can never overtake a reconnect.
struct LifecycleDispatcher {
    tx: mpsc::UnboundedSender<LifecycleJob>,
    _shutdown: oneshot::Sender<()>,
}

impl LifecycleDispatcher {
    fn spawn() -> Self {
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
                    LifecycleJob::Connected(handlers) => {
                        for h in handlers {
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                h();
                            }));
                        }
                    }
                    LifecycleJob::Disconnected {
                        handlers,
                        err,
                        done,
                    } => {
                        for h in handlers {
                            let e = err.clone();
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

    fn dispatch(&mut self, job: LifecycleJob) {
        let _ = self.tx.send(job);
    }
}

// ---- Event handler storage ------------------------------------------------------

struct EventHandlers {
    text_message: Vec<EventHandler>,
    client_enter: Vec<EventHandler>,
    client_updated: Vec<EventHandler>,
    client_leave: Vec<EventHandler>,
    client_moved: Vec<EventHandler>,
    client_server_group_added: Vec<EventHandler>,
    client_server_group_removed: Vec<EventHandler>,
    client_channel_group_changed: Vec<EventHandler>,
    view_ready: Vec<EventHandler>,
    view_changed: Vec<EventHandler>,
    server_info_updated: Vec<SerialEventHandler>,
    server_edited: Vec<EventHandler>,
    channel_created: Vec<EventHandler>,
    channel_edited: Vec<EventHandler>,
    channel_moved: Vec<EventHandler>,
    channel_deleted: Vec<EventHandler>,
    channel_description_changed: Vec<EventHandler>,
    channel_password_changed: Vec<EventHandler>,
    channel_subscribed: Vec<EventHandler>,
    channel_unsubscribed: Vec<EventHandler>,
    poked: Vec<EventHandler>,
    own_permissions_changed: Vec<EventHandler>,
    voice_data: Vec<SerialEventHandler>,
    connected: Vec<Arc<dyn Fn() + Send + Sync>>,
    disconnected: Vec<EventHandler>,
    kicked: Vec<EventHandler>,
    plugin_command: Vec<SerialEventHandler>,
    raw_notification: Vec<SerialRawNotificationHandler>,
}

impl EventHandlers {
    fn new() -> Self {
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

// ---- ClientInner (all private mutable state) ------------------------------------

pub(crate) struct ClientInner {
    pub(crate) crypt: Crypt,
    pub(crate) logger: Arc<dyn Logger>,
    /// 建连请求使用的初始昵称（重连时保持不变）。
    pub(crate) requested_nickname: String,
    /// 当前会话生效的昵称（随本端 enter / update 同步服务端重命名）。
    pub(crate) nickname: String,
    pub(crate) clid: i32,
    pub(crate) identity: Identity,
    pub(crate) addr: String,
    pub(crate) client_init_options: ClientInitOptions,
    pub(crate) status: ClientStatus,
    pub(crate) connection_epoch: u64,
    pub(crate) session_count: u64,
    pub(crate) capabilities: ServerCapabilities,
    pub(crate) cmd_track: CommandTracker,
    own_permissions: HashMap<u32, i32>,
    pub(crate) ft_track: FileTransferTracker,
    pub(crate) view: Arc<RwLock<ViewStore>>,
    server_properties: Option<HashMap<String, String>>,
    pub(crate) connected_wakers: Vec<(u64, oneshot::Sender<Result<(), Error>>)>,
    next_waker_id: u64,
    event_handlers: EventHandlers,
    ordered_events: OrderedEventDispatcher,
    lifecycle: Option<LifecycleDispatcher>,
    pending_disconnect_done: Option<watch::Receiver<bool>>,
    defer_events: bool,
    deferred_events: Vec<Event>,
    pub(crate) cmd_middlewares: Vec<Box<dyn CommandMiddleware>>,
    pub(crate) event_middlewares: Vec<Box<dyn EventMiddleware>>,
    pub(crate) packet_rx: mpsc::UnboundedReceiver<Packet>,
    pub(crate) close_rx: mpsc::UnboundedReceiver<Option<Error>>,
    pub(crate) close_tx: mpsc::UnboundedSender<Option<Error>>,
    /// Set when error 3329 is received — signals the bg task to perform
    /// a deferred disconnect, matching JS `setImmediate(() => this.disconnect())`.
    pub(crate) pending_disconnect: bool,
    /// The server error behind a deferred disconnect (3329), delivered as the
    /// `Disconnected` cause (JS beta.32).
    pending_disconnect_error: Option<Error>,
    self_weak: Weak<Mutex<ClientInner>>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
}

impl ClientInner {
    fn new(
        crypt: Crypt,
        logger: Arc<dyn Logger>,
        nickname: String,
        identity: Identity,
        addr: String,
        client_init_options: ClientInitOptions,
        cmd_middlewares: Vec<Box<dyn CommandMiddleware>>,
        event_middlewares: Vec<Box<dyn EventMiddleware>>,
        close_tx: mpsc::UnboundedSender<Option<Error>>,
        self_weak: Weak<Mutex<ClientInner>>,
        throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
        final_cmd_handler: Arc<Mutex<CommandHandler>>,
        view: Arc<RwLock<ViewStore>>,
    ) -> Self {
        let (_, packet_rx) = mpsc::unbounded_channel();
        let (_, close_rx) = mpsc::unbounded_channel();
        Self {
            crypt,
            logger,
            requested_nickname: nickname.clone(),
            nickname,
            clid: 0,
            identity,
            addr,
            client_init_options,
            status: ClientStatus::Disconnected,
            connection_epoch: 0,
            session_count: 0,
            capabilities: unknown_server_capabilities(),
            cmd_track: CommandTracker::new(),
            own_permissions: HashMap::new(),
            ft_track: FileTransferTracker::new(),
            view,
            server_properties: None,
            connected_wakers: Vec::new(),
            next_waker_id: 0,
            event_handlers: EventHandlers::new(),
            ordered_events: OrderedEventDispatcher::new(),
            lifecycle: None,
            pending_disconnect_done: None,
            defer_events: false,
            deferred_events: Vec::new(),
            cmd_middlewares,
            event_middlewares,
            packet_rx,
            close_rx,
            close_tx,
            pending_disconnect: false,
            pending_disconnect_error: None,
            self_weak,
            throttle,
            final_cmd_handler,
        }
    }

    // ---- Packet processing -------------------------------------------------------

    fn process_packet(&mut self, sender: &PacketSender, p: Packet) {
        let Some(p_type) = crate::transport::packet_type(&p) else {
            return;
        };
        match p_type {
            PacketType::Init1 => {
                if self.crypt.crypto_init_complete {
                    return;
                }
                match crate::handshake::process_init1(&mut self.crypt, Some(&p.data)) {
                    Ok(Some(response)) => {
                        sender.set_crypt(self.crypt.clone());
                        sender.send_packet(PacketType::Init1, response, 0);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.fail_connection(err, Some(sender));
                    }
                }
            }
            PacketType::Voice | PacketType::VoiceWhisper if p.data.len() >= 5 => {
                self.handle_voice_packet(
                    &p.data,
                    p_type == PacketType::VoiceWhisper,
                    p.received_at,
                );
            }
            PacketType::Command | PacketType::CommandLow if !p.data.is_empty() => {
                if let Ok(s) = String::from_utf8(p.data) {
                    self.handle_command_lines(&s, sender);
                }
            }
            _ => {}
        }
    }

    fn handle_voice_packet(
        &mut self,
        payload: &[u8],
        whisper: bool,
        received_at: std::time::Instant,
    ) {
        if self.event_handlers.voice_data.is_empty() && self.event_middlewares.is_empty() {
            return;
        }

        if payload.len() < 5 {
            return;
        }

        let seq = u16::from_be_bytes([payload[0], payload[1]]);
        let client_id = u16::from_be_bytes([payload[2], payload[3]]) as i32;
        if client_id == self.clid {
            return;
        }

        let codec = payload[4] as i32;
        let data = bytes::Bytes::copy_from_slice(&payload[5..]);

        let voice_data = VoiceData {
            session: self.session_count,
            client_id,
            codec,
            data,
            seq,
            whisper,
            received_at,
        };

        self.dispatch_event(Event::VoiceData(voice_data));
    }

    fn handle_command_lines(&mut self, s: &str, sender: &PacketSender) {
        if s.is_empty() {
            return;
        }
        for line in s.replace('\0', "\n").split('\n') {
            let trimmed = line.trim_end_matches('\r');
            if trimmed.is_empty() {
                continue;
            }
            self.handle_command_str(trimmed, sender);
        }
        self.announce_view_changed();
    }

    fn handle_command_str(&mut self, s: &str, sender: &PacketSender) {
        let mut raw_notification: Option<(String, Vec<HashMap<String, String>>)> = None;
        for row in split_command_rows(s) {
            let cmd = match parse_command(&row) {
                Some(c) => c,
                None => continue,
            };

            // Before crypto init completes, packets only authenticate under the public
            // dummy key; accept only the handshake steps and server error lines.
            if !self.crypt.crypto_init_complete && !PRE_INIT_COMMANDS.contains(&cmd.name.as_str()) {
                self.logger.debug(
                    "dropped a command that arrived before crypto init",
                    &[&cmd.name],
                );
                continue;
            }

            if cmd.name.starts_with("notify") {
                self.cmd_track
                    .buffer_notification(&cmd.name, cmd.params.clone());
                if cmd.name == "notifyconnectioninforequest" {
                    self.answer_connection_info_request(sender);
                }
                if cmd.name == "notifyclientneededpermissions"
                    && self.status != ClientStatus::Disconnected
                {
                    if let Some(id) = cmd.params.get("permid").and_then(|v| v.parse::<u32>().ok()) {
                        match cmd
                            .params
                            .get("permvalue")
                            .and_then(|v| v.parse::<i32>().ok())
                        {
                            Some(value) => {
                                self.own_permissions.insert(id, value);
                            }
                            None => {
                                self.own_permissions.remove(&id);
                            }
                        }
                    }
                    self.dispatch_event(Event::OwnPermissionsChanged);
                }

                // 写锁仅覆盖 ViewStore 状态变更，在进入事件派发队列前立即释放，防止回调同步读视图死锁。
                let (result, deleted_channel) = {
                    let mut view = self.view.write().unwrap();
                    let deleted_channel = if cmd.name == "notifychanneldeleted" {
                        cmd.params
                            .get("cid")
                            .and_then(|id| id.parse::<u64>().ok())
                            .and_then(|id| view.channel_before_deletion(id))
                    } else {
                        None
                    };
                    view::apply_channel_notification(&cmd.name, &cmd.params, &mut view);
                    let result = handle_notification(&cmd.name, &cmd.params, self.clid, &mut view);
                    if let NotificationResult::ChannelUnsubscribed { ref event } = result {
                        view.drop_channel(event.channel_id);
                    }
                    (result, deleted_channel)
                };

                match result {
                    NotificationResult::RawNotification { name, items } => {
                        raw_notification
                            .get_or_insert_with(|| (name, Vec::new()))
                            .1
                            .extend(items);
                    }
                    NotificationResult::ChannelDeleted { mut event } => {
                        event.previous = deleted_channel;
                        self.process_notification_result(
                            NotificationResult::ChannelDeleted { event },
                            sender,
                        );
                    }
                    other => {
                        self.process_notification_result(other, sender);
                    }
                }
                continue;
            }

            match cmd.name.as_str() {
                "clientinitiv" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_handshake_init_iv(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initivexpand2" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_handshake_expand2(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initserver" => {
                    if self.status == ClientStatus::Connecting && self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_init_server(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "channellist" => {
                    if let Some(channel) = view::parse_channel(&cmd.params) {
                        self.view.write().unwrap().collect_channel(channel);
                    }
                    self.cmd_track.buffer(cmd.params.clone());
                }
                "channellistfinished" => {
                    if self.status == ClientStatus::Connected {
                        let ready_rev = self.view.write().unwrap().finish();
                        if let Some(revision) = ready_rev {
                            self.dispatch_event(Event::ViewReady(ViewReadyEvent { revision }));
                        }
                        self.cmd_track.signal_welcome_complete();
                    }
                }
                "error" => {
                    self.handle_error(&cmd.params, sender);
                }
                _ => {
                    let params = if cmd.name.contains('=') {
                        let eq_idx = cmd.name.find('=').unwrap();
                        let k = crate::command::unescape(&cmd.name[..eq_idx]);
                        let v = crate::command::unescape(&cmd.name[eq_idx + 1..]);
                        let mut p = HashMap::new();
                        p.insert(k, v);
                        p.extend(cmd.params);
                        p
                    } else {
                        cmd.params
                    };
                    self.cmd_track.buffer(params);
                }
            }
        }
        if let Some((name, items)) = raw_notification {
            self.process_notification_result(
                NotificationResult::RawNotification { name, items },
                sender,
            );
        }
    }

    fn handle_error(&mut self, params: &HashMap<String, String>, sender: &PacketSender) {
        let (err, rc) = commands::parse_server_error(params);
        let id = params.get("id").map(|s| s.as_str()).unwrap_or("0");
        let banned_error = (id == "3329").then(|| err.clone()).flatten();
        match rc {
            Some(rc) => self.cmd_track.resolve(rc, err.clone()),
            // Reply to a command sent without `return_code`: it contributed no
            // rows, so this must not drop a live command's rows.
            None => self.cmd_track.on_untracked_reply(),
        }

        // A server error before the handshake finishes fails the connection attempt immediately.
        if let Some(connect_err) = err
            && self.status == ClientStatus::Connecting
        {
            self.fail_connection(connect_err, Some(sender));
            return;
        }

        if id == "3329" && self.status == ClientStatus::Connected {
            self.pending_disconnect_error = banned_error;
            // JS: `setImmediate(() => this.disconnect().catch(() => {}))`
            // Defer the disconnect to after process_packet returns and the
            // inner lock is released. The bg task checks this flag.
            self.pending_disconnect = true;
        }
    }

    /// Someone asked the server for this client's connection info, and it asks
    /// us for the figures: answer with what this connection has measured. A
    /// failure is only logged, as the request is not one a caller made.
    fn answer_connection_info_request(&self, sender: &PacketSender) {
        if self.status != ClientStatus::Connected {
            return;
        }
        let line = build_set_connection_info(
            &sender.traffic_snapshot(),
            sender.round_trip(),
            sender.packet_loss(),
        );
        let throttle = Arc::clone(&self.throttle);
        let final_cmd_handler = Arc::clone(&self.final_cmd_handler);
        let weak_inner = self.self_weak.clone();
        let logger = Arc::clone(&self.logger);
        tokio::spawn(async move {
            let send_result: Result<(), Error> = async {
                throttle.lock().await.wait(None).await?;
                let still_connected = weak_inner
                    .upgrade()
                    .is_some_and(|inner| inner.lock().unwrap().status == ClientStatus::Connected);
                if !still_connected {
                    return Err(Error::Teamspeak("not connected".into()));
                }
                let handler = final_cmd_handler.lock().unwrap().clone();
                handler(line).await
            }
            .await;
            if let Err(err) = send_result {
                logger.debug(
                    &format!("could not answer a connection info request: {err}"),
                    &[],
                );
            }
        });
    }

    fn process_notification_result(&mut self, result: NotificationResult, sender: &PacketSender) {
        match result {
            NotificationResult::ClientEnter { event } => {
                if self.clid != 0 && event.client.id == self.clid {
                    self.nickname = event.client.nickname.clone();
                }
                self.dispatch_event(Event::ClientEnter(event));
            }
            NotificationResult::ClientLeave { event, is_self } => {
                self.dispatch_event(Event::ClientLeave(event.clone()));
                if is_self {
                    if event.reason_id == 5 || event.reason_id == 6 {
                        self.dispatch_event(Event::Kicked(KickedEvent {
                            reason_id: event.reason_id,
                            reason_msg: event.reason_msg.clone(),
                            invoker_id: event.invoker_id,
                            invoker_name: event.invoker_name.clone(),
                            invoker_uid: event.invoker_uid.clone(),
                            ban_duration_ms: (event.reason_id == 6)
                                .then_some(event.ban_duration_ms)
                                .flatten(),
                        }));
                    }
                    let cause = Error::Removed(RemovedError::new(
                        event.reason_id,
                        event.reason_msg.clone(),
                        event.invoker_name.clone(),
                        event.ban_duration_ms,
                    ));
                    self.handle_connection_closed(Some(cause));
                    sender.close();
                }
            }
            NotificationResult::ClientMoved { event } => {
                let is_channel_kick =
                    self.clid != 0 && event.id == self.clid && event.reason_id == 4;
                self.dispatch_event(Event::ClientMoved(event.clone()));
                if is_channel_kick {
                    self.dispatch_event(Event::Kicked(KickedEvent {
                        reason_id: event.reason_id,
                        reason_msg: event.reason_msg,
                        invoker_id: event.invoker_id,
                        invoker_name: event.invoker_name,
                        invoker_uid: event.invoker_uid,
                        ban_duration_ms: None,
                    }));
                }
            }
            NotificationResult::ClientUpdated { event } => {
                if self.clid != 0 && event.id == self.clid {
                    if let Some(ref nickname) = event.changes.nickname {
                        self.nickname = nickname.clone();
                    }
                }
                self.dispatch_event(Event::ClientUpdated(event));
            }
            NotificationResult::ClientServerGroupAdded { event } => {
                self.dispatch_event(Event::ClientServerGroupAdded(event));
            }
            NotificationResult::ClientServerGroupRemoved { event } => {
                self.dispatch_event(Event::ClientServerGroupRemoved(event));
            }
            NotificationResult::ClientChannelGroupChanged { event } => {
                self.dispatch_event(Event::ClientChannelGroupChanged(event));
            }
            NotificationResult::TextMessage { message } => {
                self.dispatch_event(Event::TextMessage(message));
            }
            NotificationResult::Poked { event } => {
                self.dispatch_event(Event::Poked(event));
            }
            NotificationResult::StartUpload { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Upload(info));
            }
            NotificationResult::StartDownload { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Download(info));
            }
            NotificationResult::FileTransferStatus { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Status(info));
            }
            NotificationResult::PluginCommand { event } => {
                self.dispatch_event(Event::PluginCommand(event));
            }
            NotificationResult::ServerEdited { event } => {
                let updated = self.update_server_info(&event.changes, true);
                self.dispatch_event(Event::ServerEdited(event));
                if let Some(info) = updated {
                    self.dispatch_event(Event::ServerInfoUpdated(info));
                }
            }
            NotificationResult::ServerUpdated { params } => {
                self.merge_server_info(&params, false);
            }
            NotificationResult::ChannelCreated { event } => {
                self.dispatch_event(Event::ChannelCreated(event));
            }
            NotificationResult::ChannelEdited { event } => {
                self.dispatch_event(Event::ChannelEdited(event));
            }
            NotificationResult::ChannelMoved { event } => {
                self.dispatch_event(Event::ChannelMoved(event));
            }
            NotificationResult::ChannelDeleted { event } => {
                self.dispatch_event(Event::ChannelDeleted(event));
            }
            NotificationResult::ChannelDescriptionChanged { event } => {
                self.dispatch_event(Event::ChannelDescriptionChanged(event));
            }
            NotificationResult::ChannelPasswordChanged { event } => {
                self.dispatch_event(Event::ChannelPasswordChanged(event));
            }
            NotificationResult::ChannelSubscribed { event } => {
                self.dispatch_event(Event::ChannelSubscribed(event));
            }
            NotificationResult::ChannelUnsubscribed { event } => {
                self.dispatch_event(Event::ChannelUnsubscribed(event));
            }
            NotificationResult::RawNotification { name, items } => {
                self.dispatch_event(Event::RawNotification { name, items });
            }
        }
    }

    /// 视图版本推进时派发一次 `ViewChanged`；`Empty` / `Loading` 阶段静默不发。
    fn announce_view_changed(&mut self) {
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

    fn emit_connected(&mut self) {
        let handlers = self.event_handlers.connected.clone();
        if handlers.is_empty() {
            return;
        }
        if let Some(lifecycle) = self.ensure_lifecycle() {
            lifecycle.dispatch(LifecycleJob::Connected(handlers));
        } else {
            for h in handlers {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    h();
                }));
            }
        }
    }

    fn emit_disconnected(&mut self, err: Option<Error>) -> Option<watch::Receiver<bool>> {
        let handlers = self.event_handlers.disconnected.clone();
        if handlers.is_empty() {
            return None;
        }
        let (done_tx, done_rx) = watch::channel(false);
        if let Some(lifecycle) = self.ensure_lifecycle() {
            lifecycle.dispatch(LifecycleJob::Disconnected {
                handlers,
                err,
                done: done_tx,
            });
            self.pending_disconnect_done = Some(done_rx.clone());
            Some(done_rx)
        } else {
            for h in handlers {
                let e = err.clone();
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    h(Event::Disconnected(e));
                }));
            }
            None
        }
    }

    fn dispatch_event(&mut self, event: Event) {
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

    fn deliver_event(&mut self, evt: Event) -> Option<(Vec<EventHandler>, Event)> {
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
            Event::Connected => {
                self.emit_connected();
                None
            }
            Event::Disconnected(err) => {
                self.emit_disconnected(err);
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

    fn handle_connection_closed(&mut self, err: Option<Error>) {
        if self.status == ClientStatus::Disconnected {
            return;
        }
        if self.status == ClientStatus::Connecting {
            let cause = err.unwrap_or_else(|| {
                Error::Handshake(HandshakeError::new(
                    "connection closed before the TeamSpeak handshake completed",
                ))
            });
            self.fail_connection(cause, None);
            return;
        }
        self.status = ClientStatus::Disconnected;
        self.connection_epoch = self.connection_epoch.wrapping_add(1);
        let reset_err = err.clone().unwrap_or(Error::NotConnected);
        self.cmd_track.reset(reset_err);
        {
            self.view.write().unwrap().end(err.clone());
        }
        self.announce_view_changed();
        self.reset_session_metadata();
        self.emit_disconnected(err);
    }

    pub(crate) fn fail_connection(&mut self, err: Error, sender: Option<&PacketSender>) {
        if self.status == ClientStatus::Connected {
            return;
        }
        self.cmd_track.reset(err.clone());
        for (_, waker) in self.connected_wakers.drain(..) {
            let _ = waker.send(Err(err.clone()));
        }
        if self.status == ClientStatus::Disconnected {
            return;
        }
        self.status = ClientStatus::Disconnected;
        self.connection_epoch = self.connection_epoch.wrapping_add(1);
        if let Some(sender) = sender {
            sender.close();
        }
        {
            self.view.write().unwrap().end(Some(err.clone()));
        }
        self.announce_view_changed();
        self.reset_session_metadata();
        self.emit_disconnected(Some(err));
    }

    pub(crate) fn mark_connected(&mut self) {
        self.status = ClientStatus::Connected;
        self.session_count = self.session_count.wrapping_add(1);
        for (_, waker) in self.connected_wakers.drain(..) {
            let _ = waker.send(Ok(()));
        }
        self.emit_connected();
    }

    fn reset_session_metadata(&mut self) {
        self.server_properties = None;
        if !self.own_permissions.is_empty() {
            self.own_permissions.clear();
            self.dispatch_event(Event::OwnPermissionsChanged);
        }
    }

    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.server_properties
            .as_ref()
            .map(crate::server_info::build_server_info)
    }

    pub(crate) fn seed_server_info(&mut self, params: &HashMap<String, String>) {
        let props = crate::server_info::extract_server_properties(params, true);
        let info = crate::server_info::build_server_info(&props);
        self.server_properties = Some(props);
        self.dispatch_event(Event::ServerInfoUpdated(info));
    }

    fn update_server_info(
        &mut self,
        params: &HashMap<String, String>,
        include_counters: bool,
    ) -> Option<ServerInfo> {
        if self.server_properties.is_none() && self.status == ClientStatus::Disconnected {
            return None;
        }
        let target = self.server_properties.get_or_insert_with(HashMap::new);
        if crate::server_info::merge_server_properties(target, params, include_counters) {
            Some(crate::server_info::build_server_info(target))
        } else {
            None
        }
    }

    fn merge_server_info(&mut self, params: &HashMap<String, String>, include_counters: bool) {
        if let Some(info) = self.update_server_info(params, include_counters) {
            self.dispatch_event(Event::ServerInfoUpdated(info));
        }
    }

    fn register_connected_waker(&mut self) -> (u64, oneshot::Receiver<Result<(), Error>>) {
        let id = self.next_waker_id;
        self.next_waker_id += 1;
        let (tx, rx) = oneshot::channel();
        self.connected_wakers.push((id, tx));
        (id, rx)
    }
}

struct ConnectAttemptGuard {
    inner: Arc<Mutex<ClientInner>>,
    final_event_handler: Arc<Mutex<EventHandler>>,
    sender: PacketSender,
    waker_id: u64,
    armed: bool,
}

impl ConnectAttemptGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectAttemptGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let need_flush = if let Ok(mut inner) = self.inner.lock() {
            inner.connected_wakers.retain(|(id, _)| *id != self.waker_id);
            if inner.status == ClientStatus::Connecting {
                inner.defer_events = true;
                inner.fail_connection(Error::NotConnected, Some(&self.sender));
                true
            } else {
                false
            }
        } else {
            false
        };
        if need_flush {
            Client::flush_deferred_events(&self.inner, &self.final_event_handler);
        }
    }
}

struct ConnectedWakerGuard {
    inner: Arc<Mutex<ClientInner>>,
    id: u64,
}

impl Drop for ConnectedWakerGuard {
    fn drop(&mut self) {
        self.inner
            .lock()
            .unwrap()
            .connected_wakers
            .retain(|(waker_id, _)| *waker_id != self.id);
    }
}

struct ViewWaiterGuard {
    view: Arc<RwLock<ViewStore>>,
    id: u64,
}

impl Drop for ViewWaiterGuard {
    fn drop(&mut self) {
        self.view.write().unwrap().remove_waiter(self.id);
    }
}

// ---- Client --------------------------------------------------------------------

pub struct Client {
    pub handler: Mutex<PacketHandler>,
    pub logger: Arc<dyn Logger>,
    pub nickname: String,
    resolver: Box<dyn AddrResolver>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    final_event_handler: Arc<Mutex<EventHandler>>,
    view: Arc<RwLock<ViewStore>>,
    inner: Arc<Mutex<ClientInner>>,
    _bg_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Client {
    pub fn new(identity: Identity, addr: String, nickname: String, options: ClientOptions) -> Self {
        let client_init_options = ClientInitOptions::from(&options);
        let logger: Arc<dyn Logger> = options.logger;
        let resolver: Box<dyn AddrResolver> = options
            .resolver
            .unwrap_or_else(|| Box::new(Resolver::new()));
        let cmd_middlewares = options.command_middleware;
        let event_middlewares = options.event_middleware;

        let crypt = Crypt::new(identity.clone());
        let handler = PacketHandler::new(crypt.clone(), Arc::clone(&logger));
        let packet_sender = handler.create_packet_sender();

        let final_cmd_handler = Arc::new(Mutex::new(Self::build_cmd_handler_simple(
            &cmd_middlewares,
            &packet_sender,
        )));
        let throttle = Arc::new(tokio::sync::Mutex::new(CommandThrottle::new()));
        let view = Arc::new(RwLock::new(ViewStore::default()));

        let (close_tx, _close_rx_dummy) = mpsc::unbounded_channel();
        let inner = Arc::new_cyclic(|weak| {
            Mutex::new(ClientInner::new(
                crypt,
                Arc::clone(&logger),
                nickname.clone(),
                identity,
                addr,
                client_init_options,
                cmd_middlewares,
                event_middlewares,
                close_tx,
                weak.clone(),
                Arc::clone(&throttle),
                Arc::clone(&final_cmd_handler),
                Arc::clone(&view),
            ))
        });

        let final_event_handler = Arc::new(Mutex::new(Self::build_event_handler_simple(
            &inner.lock().unwrap().event_middlewares,
            Arc::downgrade(&inner),
        )));

        Self {
            handler: Mutex::new(handler),
            logger,
            nickname,
            resolver,
            throttle,
            final_cmd_handler,
            final_event_handler,
            view,
            inner,
            _bg_task: Mutex::new(None),
        }
    }

    fn build_event_handler_simple(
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

    fn flush_deferred_events(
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

    fn build_cmd_handler_simple(
        middlewares: &[Box<dyn CommandMiddleware>],
        sender: &PacketSender,
    ) -> CommandHandler {
        let sender = sender.create_command_sender();
        let base: CommandHandler = Arc::new(move |cmd: String| {
            let sender = Arc::clone(&sender);
            Box::pin(async move {
                sender(cmd.into_bytes());
                Ok(())
            }) as Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
        });
        build_command_chain(middlewares, base)
    }

    // ---- Status ---------------------------------------------------------------

    pub fn status(&self) -> ClientStatus {
        self.inner.lock().unwrap().status
    }

    pub fn client_id(&self) -> i32 {
        self.inner.lock().unwrap().clid
    }

    /// Monotonic count of completed connection sessions (starts at 0 before first connect).
    /// Matches `VoiceData.session` so jitter buffers can isolate streams across reconnects.
    pub fn session(&self) -> u64 {
        self.inner.lock().unwrap().session_count
    }

    /// Structured server capabilities learned from `initserver`.
    /// Before connecting, `family` is `ServerFamily::Unknown` and `uid_algorithm` is `UidAlgorithm::Sha1`.
    pub fn server_capabilities(&self) -> ServerCapabilities {
        self.inner.lock().unwrap().capabilities.clone()
    }

    /// This client's own `client_unique_identifier` computed with the connected server's UID hash
    /// (SHA-1 on TS3, SHA-256 on TS6).
    pub fn uid(&self) -> String {
        let inner = self.inner.lock().unwrap();
        inner.identity.uid(inner.capabilities.uid_algorithm)
    }

    /// 返回当前会话生效的昵称（包含服务端重命名后的结果）。
    pub fn current_nickname(&self) -> String {
        self.inner.lock().unwrap().nickname.clone()
    }

    pub fn channel_id(&self) -> u64 {
        self.view
            .read()
            .unwrap()
            .self_client()
            .map(|info| info.channel_id)
            .unwrap_or(0)
    }

    /// 视图当前生命周期状态（Empty / Loading / Live / Stale）。
    pub fn view_status(&self) -> ViewStatus {
        self.view.read().unwrap().status()
    }

    /// 视图单调递增版本号（跨重连不回退）。
    pub fn view_revision(&self) -> u64 {
        self.view.read().unwrap().revision()
    }

    /// 按服务端树形先序返回频道列表。
    pub fn channels(&self) -> Vec<ChannelInfo> {
        self.view.read().unwrap().channels()
    }

    /// 按频道 id 读取单个频道记录。
    pub fn channel(&self, id: u64) -> Option<ChannelInfo> {
        self.view.read().unwrap().channel(id)
    }

    /// 返回直接挂在 `parent_id` 下的子频道（`0` 为顶层频道），按服务端兄弟顺序排列。
    pub fn children(&self, parent_id: u64) -> Vec<ChannelInfo> {
        self.view.read().unwrap().children(parent_id)
    }

    /// 返回从根到 `id` 的频道路径（根在前，目标在后）；未知频道返回空列表。
    pub fn channel_path(&self, id: u64) -> Vec<ChannelInfo> {
        self.view.read().unwrap().path(id)
    }

    /// 返回视图名册中所有已知在线客户端（按 `id` 升序）。
    pub fn clients(&self) -> Vec<ClientInfo> {
        self.view.read().unwrap().clients()
    }

    /// 按 `clid` 读取名册中的客户端记录。
    pub fn client(&self, id: i32) -> Option<ClientInfo> {
        self.view.read().unwrap().client(id)
    }

    /// 返回指定频道内所有已知在线客户端（按 `id` 升序）。
    pub fn clients_in(&self, channel_id: u64) -> Vec<ClientInfo> {
        self.view.read().unwrap().clients_in(channel_id)
    }

    /// 返回本端在名册中的客户端记录。
    pub fn self_client(&self) -> Option<ClientInfo> {
        self.view.read().unwrap().self_client()
    }

    /// What this connection has carried so far, per direction and class.
    pub fn traffic_snapshot(&self) -> TrafficSnapshot {
        self.handler.lock().unwrap().traffic_snapshot()
    }

    /// The keepalive round-trip time, or `None` before the first pong.
    pub fn round_trip(&self) -> Option<RoundTrip> {
        self.handler.lock().unwrap().round_trip()
    }

    /// Estimated server-to-client packet loss fractions (`0.0..=1.0`) over the
    /// trailing 60-second window, or `None` until S2C sequence samples arrive.
    pub fn packet_loss(&self) -> Option<PacketLoss> {
        self.handler.lock().unwrap().packet_loss()
    }

    // ---- Connection -----------------------------------------------------------

    pub async fn connect(&mut self) -> Result<(), Error> {
        loop {
            let rx = self.inner.lock().unwrap().pending_disconnect_done.clone();
            let Some(mut rx) = rx else { break };
            if *rx.borrow() {
                break;
            }
            if rx.changed().await.is_err() {
                break;
            }
        }

        let addr = {
            let inner = self.inner.lock().unwrap();
            if inner.status != ClientStatus::Disconnected {
                return Err(Error::AlreadyConnected);
            }
            inner.addr.clone()
        };

        crate::helpers::parse_connect_address(&addr)?;

        self.reset_for_connect();

        let (waker_id, connect_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.register_connected_waker()
        };
        let guard_sender = self.handler.lock().unwrap().create_packet_sender();
        let mut attempt_guard = ConnectAttemptGuard {
            inner: Arc::clone(&self.inner),
            final_event_handler: Arc::clone(&self.final_event_handler),
            sender: guard_sender,
            waker_id,
            armed: true,
        };

        let target_addr = resolve_addr_impl(&addr, &*self.resolver).await;
        self.logger
            .info(&format!("connecting to server: {target_addr}"), &[]);
        let socket = match PacketHandler::bind_socket(&target_addr).await {
            Ok(socket) => socket,
            Err(err) => {
                attempt_guard.disarm();
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.defer_events = true;
                    inner.fail_connection(err.clone(), None);
                }
                Self::flush_deferred_events(&self.inner, &self.final_event_handler);
                return Err(err);
            }
        };
        self.handler.lock().unwrap().start_with_socket(socket);

        // Spawn background packet processing task
        let inner = Arc::clone(&self.inner);
        let final_event_handler = Arc::clone(&self.final_event_handler);
        let sender = {
            let handler = self.handler.lock().unwrap();
            handler.create_packet_sender()
        };
        let handle = tokio::spawn(async move {
            let (mut packet_rx, mut close_rx) = {
                let mut i = inner.lock().unwrap();
                let (_, pr) = mpsc::unbounded_channel();
                let (_, cr) = mpsc::unbounded_channel();
                let packet_rx = std::mem::replace(&mut i.packet_rx, pr);
                let close_rx = std::mem::replace(&mut i.close_rx, cr);
                (packet_rx, close_rx)
            };

            loop {
                tokio::select! {
                    Some(packet) = packet_rx.recv() => {
                        let (pending, ended) = {
                            let mut i = inner.lock().unwrap();
                            i.defer_events = true;
                            i.process_packet(&sender, packet);
                            let pending = if i.pending_disconnect {
                                i.pending_disconnect = false;
                                Some(i.pending_disconnect_error.take())
                            } else {
                                None
                            };
                            (pending, i.status == ClientStatus::Disconnected)
                        };
                        Self::flush_deferred_events(&inner, &final_event_handler);
                        if ended {
                            break;
                        }
                        if let Some(cause) = pending {
                            let was_connected = {
                                let mut i = inner.lock().unwrap();
                                if i.status == ClientStatus::Disconnected {
                                    None
                                } else {
                                    let was_connected = i.status == ClientStatus::Connected;
                                    i.status = ClientStatus::Disconnected;
                                    i.connection_epoch = i.connection_epoch.wrapping_add(1);
                                    i.cmd_track.reset(cause.clone().unwrap_or(Error::NotConnected));
                                    i.defer_events = true;
                                    i.view.write().unwrap().end(cause.clone());
                                    i.announce_view_changed();
                                    i.reset_session_metadata();
                                    Some(was_connected)
                                }
                            };
                            Self::flush_deferred_events(&inner, &final_event_handler);
                            let Some(was_connected) = was_connected else {
                                break;
                            };
                            if was_connected {
                                let cmd_sender = sender.create_command_sender();
                                cmd_sender(b"clientdisconnect reasonmsg=Shutdown".to_vec());
                            }
                            sender.close();
                            inner.lock().unwrap().emit_disconnected(cause);
                            break;
                        }
                    }
                    Some(err) = close_rx.recv() => {
                        {
                            let mut i = inner.lock().unwrap();
                            i.defer_events = true;
                            i.handle_connection_closed(err);
                        }
                        Self::flush_deferred_events(&inner, &final_event_handler);
                        break;
                    }
                    else => break,
                }
            }
        });
        *self._bg_task.lock().unwrap() = Some(handle);

        let handshake_result = connect_rx.await;
        attempt_guard.disarm();
        match handshake_result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                self.handler.lock().unwrap().close();
                Err(err)
            }
            Err(_) => {
                self.handler.lock().unwrap().close();
                Err(Error::NotConnected)
            }
        }
    }

    pub async fn disconnect(&self) -> Result<(), Error> {
        let was_connected = {
            let mut inner = self.inner.lock().unwrap();
            if inner.status == ClientStatus::Disconnected {
                return Ok(());
            }
            let was_connected = inner.status == ClientStatus::Connected;
            inner.status = ClientStatus::Disconnected;
            inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
            for (_, waker) in inner.connected_wakers.drain(..) {
                let _ = waker.send(Err(Error::NotConnected));
            }
            inner.defer_events = true;
            inner.view.write().unwrap().end(None);
            inner.announce_view_changed();
            inner.reset_session_metadata();
            was_connected
        };
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);

        self.logger.info("disconnecting from server", &[]);

        if was_connected {
            let _ = self
                .exec_command("clientdisconnect reasonmsg=Shutdown", 1000)
                .await;
        }

        self.handler.lock().unwrap().close();
        let handler_handle = self.handler.lock().unwrap().take_handle();
        if let Some(h) = handler_handle {
            let _ = h.await;
        }

        if let Some(handle) = self._bg_task.lock().unwrap().take() {
            let _ = handle.await;
        }

        let done_rx = {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_track.reset(Error::NotConnected);
            inner.emit_disconnected(None)
        };
        if let Some(mut rx) = done_rx {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }

        Ok(())
    }

    pub async fn wait_connected(&self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        let (mut rx, _guard) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.status == ClientStatus::Connected {
                return Ok(());
            }
            let (id, rx) = inner.register_connected_waker();
            let guard = ConnectedWakerGuard {
                inner: Arc::clone(&self.inner),
                id,
            };
            (rx, guard)
        };
        match signal {
            Some(sig) => {
                let canceled = Error::Teamspeak("connection cancelled".into());
                let aborted = Error::Teamspeak("aborted".into());
                tokio::select! {
                    r = &mut rx => r.map_err(|_| canceled)?,
                    _ = sig.wait_for_abort() => Err(aborted),
                }
            }
            None => rx
                .await
                .map_err(|_| Error::Teamspeak("connection cancelled".into()))?,
        }
    }

    /// 等待欢迎流完成且视图进入 `ViewStatus::Live`（对应 JS `view.whenReady`）。
    /// `Stale` 时返回连接结束原因；`Empty` 与 `Loading` 时等待直至就绪、断线或信号取消。
    pub async fn wait_view_ready(&self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        if signal.is_some_and(AbortSignal::is_aborted) {
            return Err(Error::Teamspeak("aborted".into()));
        }
        let (mut rx, _guard) = {
            let mut view = self.view.write().unwrap();
            match view.status() {
                ViewStatus::Live => return Ok(()),
                ViewStatus::Stale => return Err(view.ended_error()),
                ViewStatus::Empty | ViewStatus::Loading => {
                    let (id, rx) = view.register_waiter();
                    let guard = ViewWaiterGuard {
                        view: Arc::clone(&self.view),
                        id,
                    };
                    (rx, guard)
                }
            }
        };
        match signal {
            Some(sig) => {
                let aborted = Error::Teamspeak("aborted".into());
                tokio::select! {
                    r = &mut rx => r.unwrap_or(Err(Error::NotConnected)),
                    _ = sig.wait_for_abort() => Err(aborted),
                }
            }
            None => rx.await.unwrap_or(Err(Error::NotConnected)),
        }
    }

    // ---- Commands -------------------------------------------------------------

    pub async fn send_command_no_wait(&self, cmd: &str) -> Result<(), Error> {
        self.throttle.lock().await.wait(None).await?;
        let handler = self.final_cmd_handler.lock().unwrap().clone();
        handler(cmd.to_string()).await
    }

    pub async fn exec_command(&self, cmd: &str, timeout_ms: u64) -> Result<(), Error> {
        self.exec_command_with_response(cmd, timeout_ms).await?;
        Ok(())
    }

    pub async fn send_raw_command(&self, cmd: &str, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::api::send_raw_command(self, cmd, params).await
    }

    pub async fn exec_command_with_response(
        &self,
        cmd: &str,
        timeout_ms: u64,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        exec_command_parts(
            &self.inner,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            cmd,
            timeout_ms,
            None,
            None,
        )
        .await
    }

    // ---- Events ---------------------------------------------------------------

    /// 服务器最近推送的本端有效权限；未报告或已撤销时为 None。
    pub fn permission_value(&self, permission_id: u32) -> Option<i32> {
        self.inner
            .lock()
            .unwrap()
            .own_permissions
            .get(&permission_id)
            .copied()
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

    pub fn on_connected(&self, handler: Arc<dyn Fn() + Send + Sync>) -> &Self {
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

    /// 读取当前本地缓存的虚拟服务器信息快照；未连接或尚未收到 `initserver` 时返回 `None`。
    pub fn server_info(&self) -> Option<ServerInfo> {
        self.inner.lock().unwrap().server_info()
    }

    pub fn use_command_middleware(&self, mw: Vec<Box<dyn CommandMiddleware>>) -> &Self {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        let new_handler = {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_middlewares.extend(mw);
            Self::build_cmd_handler_simple(&inner.cmd_middlewares, &sender)
        };
        *self.final_cmd_handler.lock().unwrap() = new_handler;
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

    // ---- API shorthand --------------------------------------------------------

    pub fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        if self.inner.lock().unwrap().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        self.handler.lock().unwrap().send_voice_packet(data, codec)
    }

    /// Fetch detailed configuration information for a channel via `channelinfo`.
    pub async fn get_channel_info(&self, channel_id: u64) -> Result<ChannelInfo, Error> {
        crate::api::get_channel_info(self, channel_id).await
    }

    /// Fetch a channel's description via `channelgetdescription`.
    pub async fn get_channel_description(&self, channel_id: u64) -> Result<String, Error> {
        crate::api::get_channel_description(self, channel_id).await
    }

    /// 主动查询 `serverinfo`，同步刷新本地非计数器缓存并返回完整 [`ServerInfo`]。
    pub async fn get_server_info(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_info(self).await
    }

    /// 主动查询 `servergetvariables`，刷新本地非计数器缓存并返回合并后的 [`ServerInfo`]。
    pub async fn get_server_variables(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_variables(self).await
    }

    pub async fn subscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::subscribe_channel(self, channel_id).await
    }

    pub async fn unsubscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::unsubscribe_channel(self, channel_id).await
    }

    pub async fn subscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::subscribe_all_channels(self).await
    }

    pub async fn unsubscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::unsubscribe_all_channels(self).await
    }

    pub async fn list_clients(&self, options: ClientListOptions) -> Result<Vec<ClientInfo>, Error> {
        crate::api::list_clients(self, options).await
    }

    pub async fn find_clients(
        &self,
        pattern: &str,
        options: ClientFindOptions,
    ) -> Result<Vec<ClientMatch>, Error> {
        crate::api::find_clients(self, pattern, options).await
    }

    pub async fn get_client_uid_info_by_id(&self, clid: i32) -> Result<ClientUidInfo, Error> {
        crate::api::get_client_uid_info_by_id(self, clid).await
    }

    pub async fn get_client_ids(&self, uid: &str) -> Result<Vec<ClientMatch>, Error> {
        crate::api::get_client_ids(self, uid).await
    }

    pub(crate) fn apply_server_info_response(&self, row: &HashMap<String, String>) {
        self.inner.lock().unwrap().merge_server_info(row, false);
    }

    pub(crate) fn apply_server_variables_response(
        &self,
        row: &HashMap<String, String>,
    ) -> ServerInfo {
        let mut inner = self.inner.lock().unwrap();
        inner.merge_server_info(row, false);
        inner
            .server_info()
            .unwrap_or_else(|| crate::server_info::build_server_info(row))
    }

    // ---- File Transfer --------------------------------------------------------

    pub async fn file_transfer_init_upload(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
        size: u64,
        overwrite: bool,
    ) -> Result<FileUploadInfo, Error> {
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.register()
        };
        let cmd =
            transfer::build_ft_init_upload(channel_id, path, password, size, cftid, overwrite);

        if let Err(err) = self.exec_command(&cmd, 10_000).await {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.unregister(cftid);
            return Err(err);
        }

        let result = self
            .wait_file_transfer(cftid, &mut ft_rx, Duration::from_secs(10))
            .await?;

        match result {
            FtNotification::Upload(info) => Ok(info),
            FtNotification::Download(_) => {
                Err(Error::FileTransfer("unexpected download response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
        }
    }

    pub async fn file_transfer_init_download(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
    ) -> Result<FileDownloadInfo, Error> {
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.register()
        };
        let cmd = transfer::build_ft_init_download(channel_id, path, password, cftid);

        if let Err(err) = self.exec_command(&cmd, 10_000).await {
            let mut inner = self.inner.lock().unwrap();
            inner.ft_track.unregister(cftid);
            return Err(err);
        }

        let result = self
            .wait_file_transfer(cftid, &mut ft_rx, Duration::from_secs(10))
            .await?;

        match result {
            FtNotification::Download(info) => Ok(info),
            FtNotification::Upload(_) => {
                Err(Error::FileTransfer("unexpected upload response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
        }
    }

    async fn wait_file_transfer(
        &self,
        cftid: i32,
        receiver: &mut oneshot::Receiver<FtNotification>,
        timeout: Duration,
    ) -> Result<FtNotification, Error> {
        let result = tokio::time::timeout(timeout, receiver).await;
        self.inner.lock().unwrap().ft_track.unregister(cftid);
        result
            .map_err(|_| Error::FileTransferTimeout)?
            .map_err(|_| Error::Teamspeak("file transfer channel closed".into()))
    }

    pub async fn upload_file_data<R: tokio::io::AsyncRead + Unpin>(
        &self,
        host: &str,
        info: &FileUploadInfo,
        data: R,
    ) -> Result<(), Error> {
        transfer::upload_file_data(host, info, data).await
    }

    pub async fn download_file_data<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        host: &str,
        info: &FileDownloadInfo,
        dest: W,
    ) -> Result<(), Error> {
        transfer::download_file_data(host, info, dest).await
    }

    /// 下载服务器文件区中的自定义图标，限制下载前的声明大小。
    pub async fn download_icon(
        &self,
        host: &str,
        icon_id: u32,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_icon(self, host, icon_id, max_bytes).await
    }

    /// 下载服务器文件区中的客户端头像，限制下载前的声明大小。
    pub async fn download_avatar(
        &self,
        host: &str,
        uid: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_avatar(self, host, uid, max_bytes).await
    }

    /// 上传并设置本端头像，返回上传字节的小写十六进制 MD5。
    pub async fn upload_avatar(&self, host: &str, uid: &str, data: &[u8]) -> Result<String, Error> {
        crate::api::upload_avatar(self, host, uid, data).await
    }

    /// 删除本端头像；服务器上本来没有头像时返回 `Ok(false)`。
    pub async fn delete_avatar(&self) -> Result<bool, Error> {
        crate::api::delete_avatar(self).await
    }

    // ---- Internal (package-visible) -------------------------------------------

    /// Called by handshake when the server acknowledges our connection.
    pub fn mark_connected(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.mark_connected();
    }

    // ---- Private --------------------------------------------------------------

    fn reset_for_connect(&mut self) {
        self.handler.lock().unwrap().close();

        let new_crypt = {
            let inner = self.inner.lock().unwrap();
            Crypt::new(inner.identity.clone())
        };

        // Replace the PacketHandler entirely, matching JS resetForConnect
        *self.handler.lock().unwrap() =
            PacketHandler::new(new_crypt.clone(), Arc::clone(&self.logger));

        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();

        self.handler
            .lock()
            .unwrap()
            .set_on_packet(Box::new(move |p: Packet| {
                let _ = packet_tx.send(p);
            }));
        let close_tx_for_inner = close_tx.clone();
        self.handler
            .lock()
            .unwrap()
            .set_on_close(Box::new(move |err: Option<Error>| {
                let _ = close_tx.send(err);
            }));

        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
            inner.pending_disconnect_done = None;
            inner.crypt = new_crypt;
            inner.capabilities = unknown_server_capabilities();
            inner.cmd_track.reset(Error::NotConnected);
            inner.ft_track.reset();
            inner.view.write().unwrap().reset();
            inner.reset_session_metadata();
            inner.nickname = inner.requested_nickname.clone();
            inner.clid = 0;
            inner.packet_rx = packet_rx;
            inner.close_rx = close_rx;
            inner.close_tx = close_tx_for_inner;
        }
        *self.final_cmd_handler.lock().unwrap() =
            Self::build_cmd_handler_simple(&self.inner.lock().unwrap().cmd_middlewares, &sender);
    }

    #[cfg(any(feature = "open-protocol", feature = "stream"))]
    pub(crate) fn weak_handle(&self) -> ClientWeak {
        ClientWeak {
            inner: Arc::downgrade(&self.inner),
            view: Arc::downgrade(&self.view),
            throttle: Arc::downgrade(&self.throttle),
            final_cmd_handler: Arc::downgrade(&self.final_cmd_handler),
            logger: Arc::downgrade(&self.logger),
        }
    }

    #[cfg(test)]
    pub(crate) fn process_packet_for_test(&self, sender: &PacketSender, p: Packet) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.process_packet(sender, p);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "open-protocol"))]
    pub(crate) fn install_open_protocol_test_transport(&self, seen_cmds: Arc<Mutex<Vec<String>>>) {
        let inner = Arc::downgrade(&self.inner);
        *self.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            seen_cmds.lock().unwrap().push(line.clone());
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            if let Some(inner) = inner.upgrade() {
                inner.lock().unwrap().cmd_track.resolve(rc, None);
            }
            Box::pin(async { Ok(()) })
        });
    }

    #[cfg(all(test, feature = "open-protocol"))]
    pub(crate) fn inject_open_protocol_test_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn install_stream_test_handler<F>(&self, handler: F)
    where
        F: Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        *self.final_cmd_handler.lock().unwrap() = Arc::new(handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn inject_stream_test_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn set_stream_test_connected(&self, clid: i32) {
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.cmd_track.signal_welcome_complete();
            inner.defer_events = true;
            inner.mark_connected();
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn trigger_stream_test_disconnect(&self, err: Option<Error>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_track.reset(err.clone().unwrap_or(Error::NotConnected));
            inner.defer_events = true;
            inner.handle_connection_closed(err);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn trigger_stream_test_overflow(&self) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.dispatch_event(Event::NotificationOverflow {
                queue: "raw_notification".to_string(),
            });
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn resolve_stream_test_rc(&self, rc: i32, err: Option<Error>) {
        self.inner.lock().unwrap().cmd_track.resolve(rc, err);
    }
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
#[derive(Clone)]
pub(crate) struct ClientWeak {
    inner: std::sync::Weak<Mutex<ClientInner>>,
    view: std::sync::Weak<RwLock<ViewStore>>,
    throttle: std::sync::Weak<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: std::sync::Weak<Mutex<CommandHandler>>,
    logger: std::sync::Weak<dyn Logger>,
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl ClientWeak {
    pub(crate) fn upgrade(&self) -> Option<ClientHandle> {
        Some(ClientHandle {
            inner: self.inner.upgrade()?,
            view: self.view.upgrade()?,
            throttle: self.throttle.upgrade()?,
            final_cmd_handler: self.final_cmd_handler.upgrade()?,
            logger: self.logger.upgrade()?,
        })
    }
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
pub(crate) struct ClientHandle {
    inner: Arc<Mutex<ClientInner>>,
    view: Arc<RwLock<ViewStore>>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    logger: Arc<dyn Logger>,
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl ClientHandle {
    pub(crate) fn status(&self) -> ClientStatus {
        self.inner.lock().unwrap().status
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn connection_epoch(&self) -> u64 {
        self.inner.lock().unwrap().connection_epoch
    }

    pub(crate) fn client_id(&self) -> i32 {
        self.inner.lock().unwrap().clid
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn channel_id(&self) -> u64 {
        self.view
            .read()
            .unwrap()
            .self_client()
            .map(|info| info.channel_id)
            .unwrap_or(0)
    }

    pub(crate) fn view_status(&self) -> ViewStatus {
        self.view.read().unwrap().status()
    }

    pub(crate) fn clients(&self) -> Vec<ClientInfo> {
        self.view.read().unwrap().clients()
    }

    pub(crate) fn client(&self, clid: i32) -> Option<ClientInfo> {
        self.view.read().unwrap().client(clid)
    }

    #[cfg(feature = "stream")]
    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.inner.lock().unwrap().server_info()
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) async fn send_plugin_command_for_epoch(
        &self,
        name: &str,
        data: &str,
        target: PluginCommandTarget,
        target_id: Option<i32>,
        expected_epoch: u64,
    ) -> Result<(), Error> {
        let cmd = crate::api::build_plugin_command_line(name, data, target, target_id)?;
        exec_command_parts(
            &self.inner,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            &cmd,
            crate::api::CMD_TIMEOUT_MS,
            Some(expected_epoch),
            None,
        )
        .await?;
        Ok(())
    }

    #[cfg(feature = "stream")]
    pub(crate) async fn exec_command_for_stream(
        &self,
        cmd: &str,
        timeout_ms: u64,
        sent_flag: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        exec_command_parts(
            &self.inner,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            cmd,
            timeout_ms,
            None,
            sent_flag,
        )
        .await
    }
}

struct CommandRegistrationGuard<'a> {
    inner: &'a Arc<Mutex<ClientInner>>,
    rc: Option<i32>,
    sent: bool,
}

impl<'a> CommandRegistrationGuard<'a> {
    fn new(inner: &'a Arc<Mutex<ClientInner>>) -> Self {
        Self {
            inner,
            rc: None,
            sent: false,
        }
    }

    fn set_registered(&mut self, rc: i32) {
        self.rc = Some(rc);
    }

    fn mark_sent(&mut self) {
        self.sent = true;
    }

    fn cleanup(&mut self) {
        if let Some(rc) = self.rc.take()
            && let Ok(mut inner) = self.inner.lock()
        {
            if self.sent {
                inner.cmd_track.unregister(rc);
            } else {
                inner.cmd_track.discard_unsent(rc);
            }
        }
    }
}

impl Drop for CommandRegistrationGuard<'_> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

async fn exec_command_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    throttle_arc: &Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler_arc: &Arc<Mutex<CommandHandler>>,
    logger: &dyn Logger,
    cmd: &str,
    timeout_ms: u64,
    expected_epoch: Option<u64>,
    sent_flag: Option<&std::sync::atomic::AtomicBool>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    if cmd
        .split_whitespace()
        .any(|part| part.starts_with("return_code="))
    {
        return Err(Error::Teamspeak(
            "return_code is managed by the client".into(),
        ));
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    for refused in 0..=3 {
        let mut reg_guard = CommandRegistrationGuard::new(inner_arc);
        let result = tokio::time::timeout_at(deadline, async {
            let mut throttle = throttle_arc.lock().await;
            throttle.wait(None).await?;
            let (rc, rx) = {
                let mut inner = inner_arc.lock().unwrap();
                if expected_epoch.is_some_and(|exp| inner.connection_epoch != exp) {
                    return Err(Error::Teamspeak(
                        "connection epoch changed before command send".into(),
                    ));
                }
                inner.cmd_track.register_command(cmd)
            };
            reg_guard.set_registered(rc);
            logger.debug(
                &format!(
                    "command {} awaiting response rc={rc}",
                    cmd.split_whitespace().next().unwrap_or("")
                ),
                &[],
            );
            let handler = final_cmd_handler_arc.lock().unwrap().clone();
            handler(commands::append_return_code(cmd, rc)).await?;
            reg_guard.mark_sent();
            if let Some(flag) = sent_flag {
                flag.store(true, std::sync::atomic::Ordering::Release);
            }
            drop(throttle);
            rx.await
                .map_err(|_| Error::Teamspeak("command channel closed".into()))
        })
        .await;
        reg_guard.cleanup();
        let result = result.map_err(|_| Error::CommandTimeout {
            command: cmd.split_whitespace().next().unwrap_or("").to_string(),
        })??;
        if let Some(error) = result.err {
            if let Some(delay) = error.flood_retry_delay() {
                // Match the reference client's recovery margin; only an explicit refusal is retried.
                let hold = delay.saturating_mul(2);
                logger.debug(
                    &format!("server requested command pause: {}ms", delay.as_millis()),
                    &[],
                );
                if refused < 3
                    && hold < deadline.saturating_duration_since(tokio::time::Instant::now())
                {
                    throttle_arc.lock().await.hold(hold);
                    continue;
                }
            }
            return Err(error);
        }
        return Ok(result.data);
    }
    unreachable!("bounded retries return on the final attempt")
}

// ---- Free functions -----------------------------------------------------------

async fn resolve_addr_impl(addr: &str, resolver: &dyn AddrResolver) -> String {
    let addr_with_port = if addr.contains(':') {
        addr.to_string()
    } else {
        format!("{}:9987", addr)
    };
    match resolver.resolve(addr, None).await {
        Ok(addrs) => addrs
            .first()
            .map(|a| a.addr.clone())
            .unwrap_or(addr_with_port),
        Err(_) => addr_with_port,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    fn client_updated_event(id: i32) -> ClientUpdatedEvent {
        ClientUpdatedEvent {
            id,
            changes: ClientChanges {
                nickname: Some(format!("client-{id}")),
                ..ClientChanges::default()
            },
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
            current: Some(ClientInfo {
                id,
                nickname: format!("client-{id}"),
                channel_id: 1,
                ..ClientInfo::default()
            }),
        }
    }

    #[tokio::test]
    async fn timed_out_transfer_wait_unregisters_its_sender() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let (cftid, mut receiver) = client.inner.lock().unwrap().ft_track.register();
        assert!(matches!(
            client
                .wait_file_transfer(cftid, &mut receiver, Duration::ZERO)
                .await,
            Err(Error::FileTransferTimeout)
        ));
        assert_eq!(
            receiver.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Closed
        );

        let (next_id, mut next_receiver) = client.inner.lock().unwrap().ft_track.register();
        client.inner.lock().unwrap().ft_track.notify(
            cftid,
            FtNotification::Status(FileTransferStatusInfo {
                client_file_transfer_id: cftid,
                status: 1,
                message: String::new(),
            }),
        );
        assert_eq!(
            next_receiver.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Empty
        );
        client.inner.lock().unwrap().ft_track.notify(
            next_id,
            FtNotification::Status(FileTransferStatusInfo {
                client_file_transfer_id: next_id,
                status: 2,
                message: String::new(),
            }),
        );
        let notification = client
            .wait_file_transfer(next_id, &mut next_receiver, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(matches!(notification, FtNotification::Status(info) if info.status == 2));
    }

    #[test]
    fn live_view_ignores_channellist_and_tracks_enter_and_update() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            let mut view = inner.view.write().unwrap();
            view.reset();
            view.collect_channel(ChannelInfo {
                id: 7,
                parent_id: 0,
                order: 0,
                name: "Live".to_string(),
                description: String::new(),
                password_protected: None,
                max_clients: None,
                max_clients_limited: None,
                codec: None,
                icon_id: None,
            });
            view.finish();
        }

        let rev_after_live = client.view_revision();
        client.inner.lock().unwrap().handle_command_str(
            "notifycliententerview cfid=0 ctid=42 reasonid=0 clid=7 client_nickname=Alice \
             client_unique_identifier=uid client_type=0",
            &sender,
        );
        assert_eq!(client.client(7).expect("client").nickname, "Alice");
        let rev_after_enter = client.view_revision();
        assert!(rev_after_enter > rev_after_live);

        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str("notifyclientupdated clid=7 client_nickname=Alicia", &sender);
        assert_eq!(client.client(7).expect("client").nickname, "Alicia");
        let rev_after_update = client.view_revision();
        assert!(rev_after_update > rev_after_enter);

        // Live 状态收到的 channellist 行必须忽略，不篡改已有频道树也不推进 revision。
        client.inner.lock().unwrap().handle_command_str(
            "channellist cid=7 pid=0 channel_order=0 channel_name=Stale",
            &sender,
        );
        assert_eq!(client.channel(7).expect("channel").name, "Live");
        assert_eq!(client.view_revision(), rev_after_update);
    }

    #[tokio::test]
    async fn view_waits_for_the_welcome_to_finish() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        assert_eq!(client.view_status(), ViewStatus::Empty);
        assert!(client.channels().is_empty());

        client.reset_for_connect();
        assert_eq!(client.view_status(), ViewStatus::Loading);
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
        }

        let waiter_client = Arc::clone(&client);
        let waiter = tokio::spawn(async move { waiter_client.wait_view_ready(None).await });
        tokio::task::yield_now().await;

        client.inner.lock().unwrap().handle_command_lines(
            "channellist cid=1 pid=0 channel_order=0 channel_name=Lobby",
            &sender,
        );
        // 欢迎完成前频道树不暴露且仍为 Loading。
        assert_eq!(client.view_status(), ViewStatus::Loading);
        assert!(client.channels().is_empty());

        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("channellistfinished", &sender);
        waiter.await.expect("waiter task").expect("view ready");

        assert_eq!(client.view_status(), ViewStatus::Live);
        assert_eq!(client.channels().len(), 1);
        assert_eq!(client.channels()[0].name, "Lobby");
    }

    #[tokio::test]
    async fn cancelled_waits_take_their_wakers_back() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        client.inner.lock().unwrap().status = ClientStatus::Connecting;
        let view_waiters = || client.view.read().unwrap().waiter_count();

        let signal = AbortSignal::new();
        let mut fut = Box::pin(client.wait_view_ready(Some(&signal)));
        poll_once(fut.as_mut()).await;
        assert_eq!(view_waiters(), 1);
        signal.abort();
        fut.await.expect_err("aborted");
        assert_eq!(view_waiters(), 0);
        // 已取消的信号立即拒绝，且不改动 Empty 状态。
        client
            .wait_view_ready(Some(&signal))
            .await
            .expect_err("already aborted");
        assert_eq!(client.view_status(), ViewStatus::Empty);

        let mut fut = Box::pin(client.wait_view_ready(None));
        poll_once(fut.as_mut()).await;
        assert_eq!(view_waiters(), 1);
        drop(fut);
        assert_eq!(view_waiters(), 0);

        let mut fut = Box::pin(client.wait_connected(None));
        poll_once(fut.as_mut()).await;
        assert_eq!(client.inner.lock().unwrap().connected_wakers.len(), 1);
        drop(fut);
        assert_eq!(client.inner.lock().unwrap().connected_wakers.len(), 0);
    }

    /// Poll `fut` exactly once, so a wait registers its waker without being
    /// driven to completion.
    async fn poll_once<F: Future>(mut fut: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            let _ = fut.as_mut().poll(cx);
            std::task::Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn client_updates_and_group_events_follow_view_store_rules() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.view.write().unwrap().finish();
        }
        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_servergroups=6",
            &sender,
        );

        let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
        let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_client_updated(Arc::new(move |event| {
            if let Event::ClientUpdated(ev) = event {
                let _ = updated_tx.send(ev);
            }
        }));
        client.on_client_server_group_added(Arc::new(move |event| {
            if let Event::ClientServerGroupAdded(ev) = event {
                let _ = sg_tx.send(ev);
            }
        }));

        // 1. 已知客户端更新：更新名册并派发带 current 的事件。
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=7 client_input_muted=1", &sender);
        let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("client updated event")
            .unwrap();
        assert_eq!(ev1.id, 7);
        assert_eq!(ev1.changes.input_muted, Patch::Set(true));
        let cur = ev1.current.expect("merged current");
        assert_eq!(cur.nickname, "Alice");
        assert_eq!(cur.input_muted, Some(true));

        // 2. notifyservergroupclientadded 只派发强类型事件，不改写名册 server_groups。
        let rev_before_sg = client.view_revision();
        client.inner.lock().unwrap().handle_command_lines(
            "notifyservergroupclientadded clid=7 sgid=8 name=Alice cluid=u7=",
            &sender,
        );
        let sg = tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
            .await
            .expect("server group event")
            .unwrap();
        assert_eq!(sg.client_id, 7);
        assert_eq!(sg.group_id, 8);
        assert_eq!(
            client.client(7).unwrap().server_groups.as_deref(),
            Some(&[6][..])
        );
        assert_eq!(client.view_revision(), rev_before_sg);

        // 3. 未知客户端更新：不插入名册、不推进 revision，但照常派发 current=None 的事件。
        let rev_before_unknown = client.view_revision();
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=99 client_input_muted=1", &sender);
        let ev_unknown = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("unknown client updated event")
            .unwrap();
        assert_eq!(ev_unknown.id, 99);
        assert_eq!(ev_unknown.changes.input_muted, Patch::Set(true));
        assert!(ev_unknown.current.is_none());
        assert!(client.client(99).is_none());
        assert_eq!(client.view_revision(), rev_before_unknown);
    }

    #[tokio::test]
    async fn notifyclientupdated_updates_avatar_hash_and_skips_raw_notification() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.view.write().unwrap().finish();
        }
        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_flag_avatar=",
            &sender,
        );
        assert_eq!(client.client(7).unwrap().avatar_hash, None);

        let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
        let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_client_updated(Arc::new(move |event| {
            if let Event::ClientUpdated(ev) = event {
                let _ = updated_tx.send(ev);
            }
        }));
        client.on_raw_notification(Arc::new(move |event| {
            if let Event::RawNotification { name, .. } = event {
                let _ = raw_tx.send(name);
            }
        }));

        // 1. 新增 avatar_hash
        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientupdated clid=7 client_flag_avatar=hash_one",
            &sender,
        );
        let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("avatar added event timeout")
            .unwrap();
        assert_eq!(ev1.changes.avatar_hash, Patch::Set("hash_one".to_string()));
        assert_eq!(
            ev1.current.unwrap().avatar_hash.as_deref(),
            Some("hash_one")
        );

        // 2. 不带 client_flag_avatar 仅改昵称 -> Patch::Unchanged，保留原有 avatar_hash
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=7 client_nickname=Alice2", &sender);
        let ev2 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("nickname update event timeout")
            .unwrap();
        assert_eq!(ev2.changes.avatar_hash, Patch::Unchanged);
        let cur2 = ev2.current.unwrap();
        assert_eq!(cur2.nickname, "Alice2");
        assert_eq!(cur2.avatar_hash.as_deref(), Some("hash_one"));

        // 3. 变更 avatar_hash
        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientupdated clid=7 client_flag_avatar=hash_two",
            &sender,
        );
        let ev3 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("avatar changed event timeout")
            .unwrap();
        assert_eq!(ev3.changes.avatar_hash, Patch::Set("hash_two".to_string()));
        assert_eq!(
            ev3.current.unwrap().avatar_hash.as_deref(),
            Some("hash_two")
        );

        // 4. 空值 client_flag_avatar= 产出 Patch::Clear 并显式清空为 None
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=7 client_flag_avatar=", &sender);
        let ev4 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
            .await
            .expect("avatar cleared event timeout")
            .unwrap();
        assert_eq!(ev4.changes.avatar_hash, Patch::Clear);
        assert_eq!(ev4.current.unwrap().avatar_hash, None);
        assert_eq!(client.client(7).unwrap().avatar_hash, None);

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(raw_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn server_group_notifications_in_either_order_agree_with_invoker_groups() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.view.write().unwrap().finish();
        }

        let (msg_tx, mut msg_rx) = tokio::sync::mpsc::unbounded_channel();
        let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_text_message(Arc::new(move |ev| {
            if let Event::TextMessage(msg) = ev {
                let _ = msg_tx.send(msg.invoker_groups);
            }
        }));
        let sg_tx2 = sg_tx.clone();
        client.on_client_server_group_added(Arc::new(move |ev| {
            if let Event::ClientServerGroupAdded(g) = ev {
                let _ = sg_tx.send(("add", g.group_id));
            }
        }));
        client.on_client_server_group_removed(Arc::new(move |ev| {
            if let Event::ClientServerGroupRemoved(g) = ev {
                let _ = sg_tx2.send(("del", g.group_id));
            }
        }));

        let text =
            "notifytextmessage targetmode=2 msg=hi invokerid=30 invokername=n30 invokeruid=uid30";
        client.inner.lock().unwrap().handle_command_lines(
            &format!(
                "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=30 client_unique_identifier=uid30 client_nickname=n30 client_servergroups=8\n{text}"
            ),
            &sender,
        );
        let g0 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(g0.as_deref(), Some(&[8][..]));

        // 顺序 A：先 notifyservergroupclientadded，再 notifyclientupdated
        client.inner.lock().unwrap().handle_command_lines(
            &format!(
                "notifyservergroupclientadded sgid=6 clid=30 name=n30 cluid=uid30\n\
                 notifyclientupdated clid=30 client_servergroups=6,8\n{text}"
            ),
            &sender,
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            ("add", 6)
        );
        let g1 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(g1.as_deref(), Some(&[6, 8][..]));
        assert_eq!(
            client.client(30).unwrap().server_groups.as_deref(),
            Some(&[6, 8][..])
        );

        // 顺序 B：先 notifyclientupdated，再 notifyservergroupclientdeleted
        client.inner.lock().unwrap().handle_command_lines(
            &format!(
                "notifyclientupdated clid=30 client_servergroups=8\n\
                 notifyservergroupclientdeleted sgid=6 clid=30 name=n30 cluid=uid30\n{text}"
            ),
            &sender,
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
                .await
                .unwrap()
                .unwrap(),
            ("del", 6)
        );
        let g2 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(g2.as_deref(), Some(&[8][..]));
        assert_eq!(
            client.client(30).unwrap().server_groups.as_deref(),
            Some(&[8][..])
        );
    }

    #[tokio::test]
    async fn multi_row_enter_view_carries_target_channel_to_all_clients() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
        }

        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_nickname=Alice|clid=111 client_nickname=Bob|clid=112 client_nickname=Carol",
            &sender,
        );

        assert_eq!(client.client(110).expect("110").channel_id, 20);
        assert_eq!(client.client(111).expect("111").channel_id, 20);
        assert_eq!(client.client(112).expect("112").channel_id, 20);
    }

    #[tokio::test]
    async fn serial_event_handlers_run_in_dispatch_order() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        let handler: EventHandler = {
            let seen = Arc::clone(&seen);
            let done_tx = Arc::clone(&done_tx);
            Arc::new(move |event| {
                let Event::ClientUpdated(ev) = event else {
                    return;
                };
                std::thread::sleep(Duration::from_millis(2));
                seen.lock().unwrap().push(ev.id);
                if seen.lock().unwrap().len() == 3 {
                    if let Some(done) = done_tx.lock().unwrap().take() {
                        let _ = done.send(());
                    }
                }
            })
        };

        let mut serial = SerialEventHandler::new(handler);
        for id in 1..=3 {
            serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
        }

        tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .expect("serial handlers did not finish")
            .ok();
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn slow_serial_handlers_drop_the_oldest_queued_updates() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        let handler: EventHandler = {
            let seen = Arc::clone(&seen);
            let done_tx = Arc::clone(&done_tx);
            Arc::new(move |event| {
                let Event::ClientUpdated(ev) = event else {
                    return;
                };
                std::thread::sleep(Duration::from_millis(1));
                seen.lock().unwrap().push(ev.id);
                if seen.lock().unwrap().len() == MAX_QUEUED_SERIAL_EVENTS {
                    if let Some(done) = done_tx.lock().unwrap().take() {
                        let _ = done.send(());
                    }
                }
            })
        };

        let mut serial = SerialEventHandler::new(handler);
        for id in 0..(MAX_QUEUED_SERIAL_EVENTS as i32 + 44) {
            serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
        }

        tokio::time::timeout(Duration::from_secs(10), done_rx)
            .await
            .expect("bounded queue did not drain")
            .ok();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), MAX_QUEUED_SERIAL_EVENTS);
        assert_eq!(seen[0], 44);
        assert_eq!(*seen.last().unwrap(), MAX_QUEUED_SERIAL_EVENTS as i32 + 43);
    }

    #[tokio::test]
    async fn ordered_events_preserve_cross_type_fifo_survive_panic_and_avoid_deadlock() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.clid = 1;
            inner.view.write().unwrap().set_self_id(1);
            inner.view.write().unwrap().collect_channel(ChannelInfo {
                id: 1,
                parent_id: 0,
                order: 0,
                name: "Lobby".into(),
                description: String::new(),
                password_protected: None,
                max_clients: None,
                max_clients_limited: None,
                codec: None,
                icon_id: None,
            });
            inner.view.write().unwrap().finish();
        }

        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let panic_once = Arc::new(AtomicUsize::new(0));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        // 每个回调内部同步调用 client.clients() / client.channels() / client.view_status()，验证无死锁。
        {
            let log = Arc::clone(&log);
            let probe = Arc::clone(&client);
            let panic_once = Arc::clone(&panic_once);
            client.on_channel_created(Arc::new(move |ev| {
                if let Event::ChannelCreated(c) = ev {
                    let count = probe.channels().len();
                    log.lock()
                        .unwrap()
                        .push(format!("ch_created:{}:{count}", c.channel_id));
                    if panic_once.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("intentional panic inside ordered dispatcher");
                    }
                }
            }));
        }
        {
            let log = Arc::clone(&log);
            let probe = Arc::clone(&client);
            client.on_client_enter(Arc::new(move |ev| {
                if let Event::ClientEnter(e) = ev {
                    let present = probe.client(e.client.id).is_some();
                    log.lock()
                        .unwrap()
                        .push(format!("enter:{}:{present}", e.client.id));
                }
            }));
        }
        {
            let log = Arc::clone(&log);
            let probe = Arc::clone(&client);
            client.on_client_moved(Arc::new(move |ev| {
                if let Event::ClientMoved(m) = ev {
                    let _ = probe.clients();
                    log.lock().unwrap().push(format!(
                        "move:{}:{}->{}",
                        m.id,
                        m.from_channel_id.unwrap_or(0),
                        m.target_channel_id
                    ));
                }
            }));
        }
        {
            let log = Arc::clone(&log);
            let probe = Arc::clone(&client);
            client.on_client_updated(Arc::new(move |ev| {
                if let Event::ClientUpdated(u) = ev {
                    let _ = probe.self_client();
                    let _ = probe.view_status();
                    log.lock().unwrap().push(format!("update:{}", u.id));
                }
            }));
        }
        {
            let log = Arc::clone(&log);
            let probe = Arc::clone(&client);
            client.on_client_leave(Arc::new(move |ev| {
                if let Event::ClientLeave(l) = ev {
                    let present = probe.client(l.id).is_some();
                    log.lock()
                        .unwrap()
                        .push(format!("leave:{}:{present}", l.id));
                }
            }));
        }
        {
            let log = Arc::clone(&log);
            let done_tx = Arc::clone(&done_tx);
            client.on_view_changed(Arc::new(move |ev| {
                if let Event::ViewChanged(v) = ev {
                    log.lock()
                        .unwrap()
                        .push(format!("view_changed:{}", v.revision));
                    if let Some(tx) = done_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                }
            }));
        }

        // 在同一个收包批次内交错写入频道与客户端事件。
        client.inner.lock().unwrap().handle_command_lines(
            "notifychannelcreated cid=2 cpid=0 channel_order=1 channel_name=Room\\s2 invokerid=1\n\
             notifycliententerview cfid=0 ctid=1 reasonid=0 clid=30 client_nickname=Bob\n\
             notifyclientmoved clid=30 ctid=2 reasonid=0\n\
             notifyclientupdated clid=30 client_nickname=Bobby\n\
             notifyclientleftview clid=30 cfid=2 ctid=0 reasonid=8",
            &sender,
        );

        tokio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .expect("ordered queue did not finish after panic")
            .expect("done channel");

        let entries = log.lock().unwrap().clone();
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[0], "ch_created:2:2");
        assert!(entries[1].starts_with("enter:30:"));
        assert_eq!(entries[2], "move:30:1->2");
        assert_eq!(entries[3], "update:30");
        assert_eq!(entries[4], "leave:30:false");
        assert!(entries[5].starts_with("view_changed:"));
    }

    #[tokio::test]
    async fn view_welcome_lifecycle_silent_loading_stale_and_reconnect() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "watcher".to_string(),
            ClientOptions::default(),
        );
        assert_eq!(client.view_status(), ViewStatus::Empty);
        assert_eq!(client.view_revision(), 0);
        assert!(client.self_client().is_none());

        client.reset_for_connect();
        assert_eq!(client.view_status(), ViewStatus::Loading);

        let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
        let tx_ready = events_tx.clone();
        client.on_view_ready(Arc::new(move |ev| {
            if let Event::ViewReady(v) = ev {
                let _ = tx_ready.send(("ready", v.revision));
            }
        }));
        client.on_view_changed(Arc::new(move |ev| {
            if let Event::ViewChanged(v) = ev {
                let _ = events_tx.send(("changed", v.revision));
            }
        }));

        let sender = client.handler.lock().unwrap().create_packet_sender();
        // initserver -> Connected，建立 aclid=12。
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines(
                "initserver aclid=12 acn=watcher virtualserver_name=Demo",
                &sender,
            );
        }
        assert_eq!(client.status(), ClientStatus::Connected);
        assert_eq!(client.client_id(), 12);

        // 欢迎流期间推送无序频道与 enterview：频道树不暴露，ViewChanged 必须保持静默。
        client.inner.lock().unwrap().handle_command_lines(
            "channellist cid=2 pid=0 channel_order=1 channel_name=Alpha\n\
             channellist cid=1 pid=0 channel_order=0 channel_name=Lobby\n\
             channellist cid=6 pid=2 channel_order=5 channel_name=Alpha-2\n\
             channellist cid=5 pid=2 channel_order=0 channel_name=Alpha-1\n\
             notifycliententerview cfid=0 ctid=2 reasonid=0 clid=12 client_unique_identifier=selfuid client_nickname=watcher\n\
             notifycliententerview cfid=0 ctid=2 reasonid=0 clid=13 client_unique_identifier=peeruid client_nickname=peer",
            &sender,
        );
        assert_eq!(client.view_status(), ViewStatus::Loading);
        assert!(client.channels().is_empty());
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            events_rx.try_recv().is_err(),
            "ViewChanged must stay silent during Loading"
        );

        // channellistfinished -> finish() -> ViewReady -> welcome_complete。
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("channellistfinished", &sender);

        let (kind, ready_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .expect("ViewReady timeout")
            .unwrap();
        assert_eq!(kind, "ready");
        assert_eq!(client.view_status(), ViewStatus::Live);
        assert_eq!(client.view_revision(), ready_rev);
        assert_eq!(
            client.channels().iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![1, 2, 5, 6]
        );
        assert_eq!(
            client.children(0).iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            client.children(2).iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![5, 6]
        );
        assert_eq!(
            client
                .channel_path(6)
                .iter()
                .map(|c| c.id)
                .collect::<Vec<_>>(),
            vec![2, 6]
        );
        assert_eq!(client.self_client().unwrap().id, 12);
        assert_eq!(client.channel_id(), 2);
        assert_eq!(client.clients_in(2).len(), 2);

        // Live 阶段变更派发 ViewChanged 且 revision 单调递增。
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=13 client_nickname=peer2", &sender);
        let (kind, live_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .expect("live ViewChanged timeout")
            .unwrap();
        assert_eq!(kind, "changed");
        assert!(live_rev > ready_rev);

        // 断线切入 Stale，保留最后一份数据，wait_view_ready 返回 NotConnected。
        client.inner.lock().unwrap().handle_connection_closed(None);
        let (kind, stale_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
            .await
            .expect("stale ViewChanged timeout")
            .unwrap();
        assert_eq!(kind, "changed");
        assert!(stale_rev > live_rev);
        assert_eq!(client.view_status(), ViewStatus::Stale);
        assert_eq!(client.channels().len(), 4);
        assert_eq!(client.clients().len(), 2);
        assert_eq!(client.self_client().unwrap().id, 12);
        assert!(matches!(
            client.wait_view_ready(None).await,
            Err(Error::NotConnected)
        ));

        // 重连触发 reset_for_connect：清空旧数据并回到 Loading，revision 继续递增。
        client.reset_for_connect();
        assert_eq!(client.view_status(), ViewStatus::Loading);
        assert!(client.view_revision() > stale_rev);
        assert!(client.channels().is_empty());
        assert!(client.clients().is_empty());
        assert!(client.self_client().is_none());

        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines(
                "initserver aclid=25 acn=watcher virtualserver_name=Demo2\n\
                 channellist cid=1 pid=0 channel_order=0 channel_name=NewLobby\n\
                 notifycliententerview cfid=0 ctid=1 reasonid=0 clid=25 client_nickname=watcher\n\
                 channellistfinished",
                &sender,
            );
        }
        let (kind, second_ready_rev) =
            tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
                .await
                .expect("second ViewReady timeout")
                .unwrap();
        assert_eq!(kind, "ready");
        assert!(second_ready_rev > stale_rev);
        assert_eq!(client.self_client().unwrap().id, 25);
        assert_eq!(client.channels()[0].name, "NewLobby");
    }

    #[tokio::test]
    async fn channellistfinished_is_ignored_before_connected_and_duplicate_is_noop() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "watcher".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
        }

        let ready_count = Arc::new(AtomicUsize::new(0));
        let ready_count_cb = Arc::clone(&ready_count);
        client.on_view_ready(Arc::new(move |_| {
            ready_count_cb.fetch_add(1, Ordering::SeqCst);
        }));

        // Connecting 阶段（initserver 尚未完成）收到 channellistfinished 必须忽略。
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("channellistfinished", &sender);
        assert_eq!(client.view_status(), ViewStatus::Loading);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(ready_count.load(Ordering::SeqCst), 0);

        // 连接建立后首次 channellistfinished 触发一次 ViewReady，第二次忽略。
        client.inner.lock().unwrap().handle_command_lines(
            "initserver aclid=3 acn=watcher\nchannellistfinished\nchannellistfinished",
            &sender,
        );
        assert_eq!(client.view_status(), ViewStatus::Live);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(ready_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn self_identification_uses_only_aclid_and_syncs_nickname_on_enter_and_update() {
        // 1. 缺失或非法 aclid 不得回退到 clid 字段。
        let no_aclid = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let sender0 = no_aclid.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = no_aclid.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines("initserver clid=99 virtualserver_name=NoAclid", &sender0);
        }
        assert_eq!(no_aclid.client_id(), 0);
        assert_eq!(no_aclid.status(), ClientStatus::Disconnected);

        // 2. 合法 aclid=7：其他客户端使用 bot1 昵称绝不能覆盖本端 clid；本端 enter/update 同步昵称。
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines("initserver aclid=7 virtualserver_name=Srv", &sender);
        }
        assert_eq!(client.client_id(), 7);
        assert_eq!(client.current_nickname(), "bot");

        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=8 client_nickname=bot1",
            &sender,
        );
        assert_eq!(client.client_id(), 7);
        assert_eq!(client.current_nickname(), "bot");

        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=bot2",
            &sender,
        );
        assert_eq!(client.client_id(), 7);
        assert_eq!(client.channel_id(), 3);
        assert_eq!(client.current_nickname(), "bot2");

        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientupdated clid=7 client_nickname=bot_renamed",
            &sender,
        );
        assert_eq!(client.current_nickname(), "bot_renamed");
        assert_eq!(client.self_client().unwrap().nickname, "bot_renamed");
    }

    #[tokio::test]
    async fn self_channel_kick_server_kick_and_server_ban_events_and_disconnect() {
        // A. 频道踢（reasonid=4）在 ClientMoved 触发 Kicked，不断开连接；随后服务器踢（reasonid=5）在 ClientLeave 触发 Kicked 并断开。
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();

        let (kicked_tx, mut kicked_rx) = tokio::sync::mpsc::unbounded_channel();
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_kicked(Arc::new(move |ev| {
            if let Event::Kicked(k) = ev {
                let _ = kicked_tx.send(k);
            }
        }));
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(err) = ev {
                let _ = disc_tx.send(err);
            }
        }));

        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines(
                "initserver aclid=7\n\
                 notifycliententerview cfid=0 ctid=2 reasonid=0 clid=7 client_nickname=bot\n\
                 channellistfinished",
                &sender,
            );
        }

        // 频道踢（reasonid=4）
        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientmoved clid=7 cfid=2 ctid=1 reasonid=4 reasonmsg=moved\\sout invokerid=2 invokername=Mod invokeruid=mod=",
            &sender,
        );
        let ch_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
            .await
            .expect("channel kick timeout")
            .unwrap();
        assert_eq!(ch_kick.reason_id, 4);
        assert_eq!(ch_kick.reason_msg, "moved out");
        assert_eq!(ch_kick.invoker_id, 2);
        assert_eq!(ch_kick.invoker_name, "Mod");
        assert_eq!(ch_kick.invoker_uid, "mod=");
        assert_eq!(ch_kick.ban_duration_ms, None);
        assert_eq!(client.status(), ClientStatus::Connected);
        assert_eq!(client.channel_id(), 1);
        assert!(disc_rx.try_recv().is_err());

        // 服务器踢（reasonid=5）
        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked\\sout invokerid=2 invokername=Mod invokeruid=mod=",
            &sender,
        );
        let srv_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
            .await
            .expect("server kick timeout")
            .unwrap();
        assert_eq!(srv_kick.reason_id, 5);
        assert_eq!(srv_kick.reason_msg, "kicked out");
        assert_eq!(srv_kick.ban_duration_ms, None);
        let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .expect("server kick disconnect timeout")
            .unwrap();
        assert!(matches!(
            disc_err,
            Some(Error::Removed(ref r)) if r.reason_id == 5 && r.reason_msg == "kicked out"
        ));
        assert_eq!(client.status(), ClientStatus::Disconnected);
        assert_eq!(client.view_status(), ViewStatus::Stale);

        // B. 封禁（reasonid=6）带 bantime，触发 Kicked 并断开，同时拒绝挂起的 wait_view_ready。
        let mut banned_client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        banned_client.reset_for_connect();
        let banned_client = Arc::new(banned_client);
        let ban_sender = banned_client.handler.lock().unwrap().create_packet_sender();
        let (ban_kicked_tx, mut ban_kicked_rx) = tokio::sync::mpsc::unbounded_channel();
        banned_client.on_kicked(Arc::new(move |ev| {
            if let Event::Kicked(k) = ev {
                let _ = ban_kicked_tx.send(k);
            }
        }));
        {
            let mut inner = banned_client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines(
                "initserver aclid=9\nnotifycliententerview cfid=0 ctid=1 reasonid=0 clid=9 client_nickname=bot",
                &ban_sender,
            );
        }
        let waiter_client = Arc::clone(&banned_client);
        let waiter = tokio::spawn(async move { waiter_client.wait_view_ready(None).await });
        tokio::task::yield_now().await;

        banned_client.inner.lock().unwrap().handle_command_lines(
            "notifyclientleftview clid=9 cfid=1 ctid=0 reasonid=6 reasonmsg=banned bantime=600 invokerid=2 invokername=Admin invokeruid=adm=",
            &ban_sender,
        );
        let ban_ev = tokio::time::timeout(Duration::from_secs(1), ban_kicked_rx.recv())
            .await
            .expect("ban kicked timeout")
            .unwrap();
        assert_eq!(ban_ev.reason_id, 6);
        assert_eq!(ban_ev.ban_duration_ms, Some(600_000));

        let wait_err = waiter.await.unwrap().expect_err("wait_view_ready rejected");
        assert!(matches!(
            wait_err,
            Error::Removed(ref r) if r.reason_id == 6 && r.ban_duration_ms == Some(600_000)
        ));
        assert_eq!(banned_client.status(), ClientStatus::Disconnected);
        assert_eq!(banned_client.view_status(), ViewStatus::Stale);
    }

    #[tokio::test]
    async fn clid_zero_icon_clear_and_channel_group_changed_semantics() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.view.write().unwrap().finish();
        }

        let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
        let (upd_tx, mut upd_rx) = tokio::sync::mpsc::unbounded_channel();
        let (cg_tx, mut cg_rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_raw_notification(Arc::new(move |ev| {
            if let Event::RawNotification { name, .. } = ev {
                let _ = raw_tx.send(name);
            }
        }));
        client.on_client_updated(Arc::new(move |ev| {
            if let Event::ClientUpdated(u) = ev {
                let _ = upd_tx.send(u);
            }
        }));
        client.on_client_channel_group_changed(Arc::new(move |ev| {
            if let Event::ClientChannelGroupChanged(c) = ev {
                let _ = cg_tx.send(c);
            }
        }));

        // 1. clid=0 在 enter / leave / move / update 均被丢弃为 RawNotification，不污染名册。
        let rev0 = client.view_revision();
        for line in [
            "notifycliententerview clid=0 ctid=1 client_nickname=zero",
            "notifyclientleftview clid=0 ctid=0 reasonid=8",
            "notifyclientmoved clid=0 ctid=2 reasonid=0",
            "notifyclientupdated clid=0 client_nickname=zero2",
        ] {
            client
                .inner
                .lock()
                .unwrap()
                .handle_command_lines(line, &sender);
        }
        for expected in [
            "notifycliententerview",
            "notifyclientleftview",
            "notifyclientmoved",
            "notifyclientupdated",
        ] {
            let got = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got, expected);
        }
        assert!(client.clients().is_empty());
        assert_eq!(client.view_revision(), rev0);

        // 2. icon_id 设置与置 0 清空（Patch::Clear）。
        client.inner.lock().unwrap().handle_command_lines(
            "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=40 client_nickname=n40 client_icon_id=123",
            &sender,
        );
        assert_eq!(client.client(40).unwrap().icon_id, Some(123));

        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines("notifyclientupdated clid=40 client_icon_id=0", &sender);
        let u1 = tokio::time::timeout(Duration::from_secs(1), upd_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(u1.changes.icon_id, Patch::Clear);
        assert_eq!(u1.current.unwrap().icon_id, None);
        assert_eq!(client.client(40).unwrap().icon_id, None);

        // 3. notifyclientchannelgroupchanged 仅在 cid 与当前所在频道一致时改写名册。
        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientchannelgroupchanged cgid=8 cid=99 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
            &sender,
        );
        let cg1 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (cg1.client_id, cg1.channel_id, cg1.channel_group_id),
            (40, 99, 8)
        );
        assert_eq!(client.client(40).unwrap().channel_group_id, None);

        client.inner.lock().unwrap().handle_command_lines(
            "notifyclientchannelgroupchanged cgid=8 cid=3 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
            &sender,
        );
        let cg2 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (cg2.client_id, cg2.channel_id, cg2.channel_group_id),
            (40, 3, 8)
        );
        assert_eq!(client.client(40).unwrap().channel_group_id, Some(8));
    }

    #[tokio::test]
    async fn subscription_and_client_query_apis_and_no_auto_subscribe() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client.reset_for_connect();
        let client = Arc::new(client);
        let sent = Arc::new(Mutex::new(Vec::<String>::new()));
        let sent_rec = Arc::clone(&sent);
        let inner = Arc::clone(&client.inner);
        let sender_for_mock = client.handler.lock().unwrap().create_packet_sender();

        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            sent_rec.lock().unwrap().push(line.clone());
            let rc: i32 = line
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .unwrap()
                .parse()
                .unwrap();
            let mut inner = inner.lock().unwrap();
            if line.starts_with("channelsubscribe cid=99") {
                inner.cmd_track.resolve(
                    rc,
                    Some(Error::ServerError {
                        id: "2568".into(),
                        server_message: "insufficient client permissions".into(),
                        extra_message: None,
                    }),
                );
            } else if line.starts_with("clientlist ") {
                inner.handle_command_lines(
                    "clid=7 cid=3 client_database_id=12 client_nickname=Foo\\\\sBar\\sBaz client_type=0 client_unique_identifier=uid7 client_servergroups=6,8 client_icon_id=0 client_flag_avatar=",
                    &sender_for_mock,
                );
                inner.cmd_track.resolve(rc, None);
            } else if line.starts_with("clientfind pattern=missing") {
                inner.cmd_track.resolve(
                    rc,
                    Some(Error::ServerError {
                        id: "512".into(),
                        server_message: "invalid clientID".into(),
                        extra_message: None,
                    }),
                );
            } else if line.starts_with("clientfind pattern=empty") {
                inner.cmd_track.resolve(
                    rc,
                    Some(Error::ServerError {
                        id: "1281".into(),
                        server_message: "database empty result set".into(),
                        extra_message: None,
                    }),
                );
            } else if line.starts_with("clientfind pattern=denied") {
                inner.cmd_track.resolve(
                    rc,
                    Some(Error::ServerError {
                        id: "2568".into(),
                        server_message: "insufficient client permissions".into(),
                        extra_message: None,
                    }),
                );
            } else if line.starts_with("clientfind ") {
                inner.handle_command_lines(
                    "clid=7 client_nickname=Alice\\sOne cid=3|clid=8 client_nickname=Alice\\sTwo",
                    &sender_for_mock,
                );
                inner.cmd_track.resolve(rc, None);
            } else if line.starts_with("clientgetuidfromclid ") {
                inner.handle_command_lines(
                    "cluid=uid7= clid=7 nickname=Alice\\sOne",
                    &sender_for_mock,
                );
                inner.cmd_track.resolve(rc, None);
            } else if line.starts_with("clientgetids cluid=none") {
                inner.cmd_track.resolve(
                    rc,
                    Some(Error::ServerError {
                        id: "1281".into(),
                        server_message: "database empty result set".into(),
                        extra_message: None,
                    }),
                );
            } else if line.starts_with("clientgetids ") {
                inner.handle_command_lines(
                    "cluid=uid7= clid=7 name=Alice\\sOne|cluid=uid7= clid=19 name=Alice\\sAlt",
                    &sender_for_mock,
                );
                inner.cmd_track.resolve(rc, None);
            } else {
                inner.cmd_track.resolve(rc, None);
            }
            Box::pin(async { Ok(()) })
        });

        // 1. 欢迎完成不自动发订阅命令。
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_lines(
                "initserver aclid=1\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
                &sender,
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(sent.lock().unwrap().is_empty());

        // 2. 频道订阅/退订命令及报错原样透传。
        client.subscribe_channel(5).await.unwrap();
        assert!(
            sent.lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("channelsubscribe cid=5 ")
        );
        client.unsubscribe_channel(5).await.unwrap();
        assert!(
            sent.lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("channelunsubscribe cid=5 ")
        );
        client.subscribe_all_channels().await.unwrap();
        assert!(
            sent.lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("channelsubscribeall ")
        );
        client.unsubscribe_all_channels().await.unwrap();
        assert!(
            sent.lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("channelunsubscribeall ")
        );
        let sub_err = client.subscribe_channel(99).await.unwrap_err();
        assert!(matches!(sub_err, Error::ServerError { id, .. } if id == "2568"));

        // 3. list_clients 支持 ClientListOptions 且不再对 client_nickname 做二次 unescape。
        let listed = client
            .list_clients(ClientListOptions {
                uid: true,
                away: true,
                groups: true,
                icon: true,
                ..ClientListOptions::default()
            })
            .await
            .unwrap();
        let list_cmd = sent.lock().unwrap().last().unwrap().clone();
        assert!(list_cmd.starts_with("clientlist -uid -away -groups -icon "));
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, 7);
        assert_eq!(listed[0].nickname, "Foo\\sBar Baz");
        assert_eq!(listed[0].uid.as_deref(), Some("uid7"));
        assert_eq!(listed[0].server_groups.as_deref(), Some(&[6, 8][..]));
        assert_eq!(listed[0].icon_id, None);
        assert_eq!(listed[0].avatar_hash, None);

        // 4. find_clients 支持可选 -cid / -chuid，且 512 / 1281 返回空列表，其他错误透传。
        let found = client
            .find_clients(
                "Alice",
                ClientFindOptions {
                    channel_id: true,
                    channel_uid: true,
                },
            )
            .await
            .unwrap();
        assert!(
            sent.lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("clientfind pattern=Alice -cid -chuid ")
        );
        assert_eq!(
            found,
            vec![
                ClientMatch {
                    id: 7,
                    nickname: "Alice One".into(),
                    channel_id: Some(3),
                    channel_uid: None,
                },
                ClientMatch {
                    id: 8,
                    nickname: "Alice Two".into(),
                    channel_id: Some(3),
                    channel_uid: None,
                },
            ]
        );
        assert!(
            client
                .find_clients("missing", ClientFindOptions::default())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            client
                .find_clients("empty", ClientFindOptions::default())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            client
                .find_clients("denied", ClientFindOptions::default())
                .await,
            Err(Error::ServerError { id, .. }) if id == "2568"
        ));

        // 5. get_client_uid_info_by_id & get_client_ids（含 1281 返回空）。
        let uid_info = client.get_client_uid_info_by_id(7).await.unwrap();
        assert_eq!(
            uid_info,
            ClientUidInfo {
                client_id: 7,
                uid: "uid7=".into(),
                nickname: "Alice One".into(),
                mytsid: String::new(),
            }
        );
        let matches = client.get_client_ids("uid7=").await.unwrap();
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].id, 7);
        assert_eq!(matches[0].nickname, "Alice One");
        assert_eq!(matches[1].id, 19);
        assert_eq!(matches[1].nickname, "Alice Alt");
        assert!(client.get_client_ids("none").await.unwrap().is_empty());
    }
    #[test]
    fn effective_permissions_update_and_revoke_without_polluting_commands() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.cmd_track.signal_welcome_complete();
            let (rc, mut result) = inner.cmd_track.register_command("servergrouplist");
            inner.handle_command_str(
                "notifyclientneededpermissions permid=42 permvalue=75",
                &sender,
            );
            inner.handle_command_str("notifyservergrouplist sgid=6 name=Admin type=1", &sender);
            inner.cmd_track.resolve(rc, None);
            let rows = result.try_recv().unwrap().data;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["sgid"], "6");
        }
        assert_eq!(client.permission_value(42), Some(75));
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str("notifyclientneededpermissions permid=42", &sender);
        assert_eq!(client.permission_value(42), None);
    }
    #[tokio::test]
    async fn transfer_status_preserves_the_server_error_code() {
        for status in [781, 2568] {
            let client = Client::new(
                crate::crypto::generate_identity(0),
                "127.0.0.1:9987".into(),
                "test".into(),
                ClientOptions::default(),
            );
            let inner = Arc::clone(&client.inner);
            *client.final_cmd_handler.lock().unwrap() = Arc::new(move |_| {
                let inner = Arc::clone(&inner);
                Box::pin(async move {
                    let mut inner = inner.lock().unwrap();
                    inner.cmd_track.resolve(1, None);
                    inner.ft_track.notify(
                        1,
                        FtNotification::Status(FileTransferStatusInfo {
                            message: "fixture refusal".into(),
                            status,
                            client_file_transfer_id: 1,
                        }),
                    );
                    Ok(())
                })
            });
            let error = client
                .file_transfer_init_download(1, "/fixture", "")
                .await
                .unwrap_err();
            assert!(matches!(error,Error::ServerError{id,..} if id==status.to_string()));
        }
    }

    #[tokio::test]
    async fn explicit_flood_refusal_retries_with_a_new_return_code() {
        for (id, extra, expected) in [
            ("524", Some("retry in 1ms"), 2),
            ("1024", Some("retry in 1ms"), 1),
            ("524", None, 1),
            ("524", Some("please wait 600 seconds"), 1),
        ] {
            let client = Client::new(
                crate::crypto::generate_identity(0),
                "127.0.0.1:9987".into(),
                "test".into(),
                ClientOptions::default(),
            );
            let sent = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&sent);
            let inner = Arc::clone(&client.inner);
            *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
                let rc = line
                    .split("return_code=")
                    .last()
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
                let mut sent = recorded.lock().unwrap();
                sent.push(rc);
                let error = (sent.len() == 1).then(|| Error::ServerError {
                    id: id.into(),
                    server_message: "refused".into(),
                    extra_message: extra.map(str::to_string),
                });
                inner.lock().unwrap().cmd_track.resolve(rc, error);
                Box::pin(async { Ok(()) })
            });
            let result = client
                .exec_command("setclientchannelgroup cgid=1 cid=2 cldbid=3", 1000)
                .await;
            assert_eq!(sent.lock().unwrap().len(), expected);
            assert_eq!(result.is_ok(), expected == 2);
            if expected == 2 {
                let sent = sent.lock().unwrap();
                assert_ne!(sent[0], sent[1]);
            }
        }
    }

    #[tokio::test]
    async fn command_deadline_includes_waiting_for_the_throttle() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        client.throttle.lock().await.hold(Duration::from_secs(1));
        *client.final_cmd_handler.lock().unwrap() =
            Arc::new(|_| panic!("timed out command must not be sent"));
        assert!(matches!(
            client.exec_command("clientinfo clid=1", 10).await,
            Err(Error::CommandTimeout { .. })
        ));
    }

    #[tokio::test]
    async fn failed_send_does_not_block_the_next_notification_query() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        client
            .inner
            .lock()
            .unwrap()
            .cmd_track
            .signal_welcome_complete();
        *client.final_cmd_handler.lock().unwrap() =
            Arc::new(|_| Box::pin(async { Err(Error::Teamspeak("send failed".into())) }));
        assert!(client.exec_command("servergrouplist", 1000).await.is_err());
        *client.final_cmd_handler.lock().unwrap() = Arc::new(|_| Box::pin(std::future::pending()));
        assert!(matches!(
            client.exec_command("servergrouplist", 10).await,
            Err(Error::CommandTimeout { .. })
        ));
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.cmd_track.buffer_notification(
                "notifyfilelist",
                [("name".into(), "fixture".into())].into_iter().collect(),
            );
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });
        assert_eq!(
            client
                .exec_command_with_response("ftgetfilelist cid=1 path=/", 1000)
                .await
                .unwrap()[0]["name"],
            "fixture"
        );
        assert!(
            client
                .exec_command("sendtextmessage msg=hi\\sreturn_code=1", 1000)
                .await
                .is_ok()
        );
        assert!(
            client
                .exec_command("servergrouplist return_code=123", 1000)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn disconnected_permissions_stay_empty_and_clearing_notifies_subscribers() {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_own_permissions_changed(Arc::new(move |_| {
            let _ = tx.send(());
        }));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.own_permissions.insert(42, 75);
            inner.status = ClientStatus::Disconnected;
            inner.reset_session_metadata();
            inner.handle_command_str(
                "notifyclientneededpermissions permid=42 permvalue=75",
                &sender,
            );
        }
        tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.permission_value(42), None);
        client.inner.lock().unwrap().own_permissions.insert(42, 75);
        client.reset_for_connect();
        tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.permission_value(42), None);
    }

    #[tokio::test]
    async fn get_channel_info_parses_nameless_row_and_fills_channel_id() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.cmd_track.signal_welcome_complete();
        }
        let seen_cmd = Arc::new(Mutex::new(String::new()));
        let recorded = Arc::clone(&seen_cmd);
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            *recorded.lock().unwrap() = line.clone();
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.handle_command_str(
                "channel_name=Lobby\\s1 pid=2 channel_order=5 channel_topic=Topic \
                 channel_description=Rules\\sand\\sinfo channel_flag_password=1 \
                 channel_maxclients=16 channel_flag_maxclients_unlimited=0 \
                 channel_codec=4 channel_icon_id=-1",
                &sender,
            );
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });

        let info = client.get_channel_info(42).await.unwrap();
        assert!(
            seen_cmd
                .lock()
                .unwrap()
                .starts_with("channelinfo cid=42 return_code=")
        );
        assert_eq!(info.id, 42);
        assert_eq!(info.parent_id, 2);
        assert_eq!(info.order, 5);
        assert_eq!(info.name, "Lobby 1");
        assert_eq!(info.description, "Rules and info");
        assert_eq!(info.password_protected, Some(true));
        assert_eq!(info.max_clients, Some(16));
        assert_eq!(info.max_clients_limited, Some(true));
        assert_eq!(info.codec, Some(4));
        assert_eq!(info.icon_id, Some(u32::MAX));
    }

    #[tokio::test]
    async fn get_channel_description_matches_target_channel_and_preserves_directory() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.cmd_track.signal_welcome_complete();
            let mut view = inner.view.write().unwrap();
            view.reset();
            view.collect_channel(ChannelInfo {
                id: 7,
                parent_id: 0,
                order: 0,
                name: "Lobby".into(),
                description: "Cached Topic".into(),
                password_protected: None,
                max_clients: None,
                max_clients_limited: None,
                codec: None,
                icon_id: None,
            });
            view.finish();
        }

        let seen_cmd = Arc::new(Mutex::new(String::new()));
        let recorded = Arc::clone(&seen_cmd);
        let inner = Arc::clone(&client.inner);
        let sender_for_cmd = client.handler.lock().unwrap().create_packet_sender();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            *recorded.lock().unwrap() = line.clone();
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.handle_command_str(
                "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Updated\\sTopic",
                &sender_for_cmd,
            );
            inner.handle_command_str(
                "notifychanneledited cid=8 reasonid=9 channel_description=Other\\schannel",
                &sender_for_cmd,
            );
            inner.handle_command_str(
                "notifychanneledited cid=7 reasonid=9 channel_description=Channel\\srules\\nhere",
                &sender_for_cmd,
            );
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });

        let desc = client.get_channel_description(7).await.unwrap();
        assert!(
            seen_cmd
                .lock()
                .unwrap()
                .starts_with("channelgetdescription cid=7 return_code=")
        );
        assert_eq!(desc, "Channel rules\nhere");
        let channels = client.channels();
        assert_eq!(channels[0].description, "Updated Topic");

        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.handle_command_str(
                "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Only\\sTopic",
                &sender,
            );
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });
        assert!(client.get_channel_description(7).await.is_err());
    }

    #[tokio::test]
    async fn plugin_command_dispatches_event() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        client.inner.lock().unwrap().crypt.crypto_init_complete = true;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_plugin_command(Arc::new(move |event| {
            if let Event::PluginCommand(ref ev) = event {
                let _ = tx.send(ev.clone());
            }
        }));

        client.inner.lock().unwrap().handle_command_str(
            "notifyplugincmd name=my_plugin data=hello\\sworld invokerid=42 invokername=Alice invokeruid=abc123=",
            &sender,
        );

        let received = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timeout waiting for plugin command event")
            .expect("event received");

        assert_eq!(received.name, "my_plugin");
        assert_eq!(received.data, "hello world");
        assert_eq!(received.invoker_id, 42);
        assert_eq!(received.invoker_name, "Alice");
        assert_eq!(received.invoker_uid, "abc123=");
    }

    #[tokio::test]
    async fn channel_unsubscribe_drops_its_clients_before_the_event() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.clid = 1;
            {
                let mut view = inner.view.write().unwrap();
                view.reset();
                view.set_self_id(1);
                view.finish();
            }
            for (id, cid) in [(1, 5), (2, 5), (3, 6)] {
                inner.handle_command_str(
                    &format!(
                        "notifycliententerview cfid=0 ctid={cid} reasonid=0 clid={id} client_nickname=n{id} \
                         client_unique_identifier=u{id} client_type=0"
                    ),
                    &sender,
                );
            }
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let probe = Arc::clone(&client);
        client.on_channel_unsubscribed(Arc::new(move |event| {
            let ids: Vec<i32> = probe.clients().iter().map(|c| c.id).collect();
            let _ = tx.send((event, ids));
        }));
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str("notifychannelunsubscribed cid=5", &sender);
        let (event, ids) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timeout waiting for unsubscribe event")
            .expect("event received");
        assert!(matches!(event, Event::ChannelUnsubscribed(ev) if ev.channel_id == 5));
        assert_eq!(ids, [1, 3]);
    }

    #[tokio::test]
    async fn banned_error_is_kept_as_disconnect_cause() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connected;
        inner.handle_error(
            &HashMap::from([
                ("id".to_string(), "3329".to_string()),
                (
                    "msg".to_string(),
                    "connection failed, you are banned".to_string(),
                ),
            ]),
            &sender,
        );
        assert!(inner.pending_disconnect);
        match inner.pending_disconnect_error.take() {
            Some(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
            other => panic!("expected ServerError cause, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn channel_notifications_dispatch_typed_events() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            let mut view = inner.view.write().unwrap();
            view.reset();
            view.finish();
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
        for register in [
            Client::on_channel_created,
            Client::on_channel_edited,
            Client::on_channel_moved,
            Client::on_channel_deleted,
            Client::on_channel_description_changed,
            Client::on_channel_password_changed,
        ] {
            let tx = tx.clone();
            register(
                &client,
                Arc::new(move |event| {
                    let _ = tx.send(event);
                }),
            );
        }
        client.on_raw_notification(Arc::new(move |event| {
            if let Event::RawNotification { name, .. } = event {
                let _ = raw_tx.send(name);
            }
        }));

        let lines = [
            "notifychannelcreated cid=5 cpid=0 channel_order=0 channel_name=Room\\sA channel_flag_password=1 invokerid=3 invokername=Alice invokeruid=u1=",
            "notifychanneledited cid=5 reasonid=10 invokerid=3 invokername=Alice invokeruid=u1= channel_name=Room\\sB",
            "notifychanneledited cid=5 reasonid=9 channel_description=answer",
            "notifychannelmoved cid=5 cpid=0 order=0 reasonid=1 invokerid=3 invokername=Alice invokeruid=u1=",
            "notifychanneldescriptionchanged cid=5",
            "notifychannelpasswordchanged cid=5",
            "notifychanneldeleted cid=5 invokerid=0 invokername=Server invokeruid",
        ];
        let mut events = Vec::new();
        for line in lines {
            client
                .inner
                .lock()
                .unwrap()
                .handle_command_str(line, &sender);
            // Each kind has its own serial queue; wait per line to keep the order.
            if !line.contains("reasonid=9") {
                let event = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .expect("timeout waiting for channel event")
                    .expect("event received");
                events.push(event);
            }
        }

        match &events[0] {
            Event::ChannelCreated(ev) => {
                assert_eq!(ev.channel_id, 5);
                assert_eq!(ev.parent_id, 0);
                assert_eq!(ev.channel.name, "Room A");
                assert_eq!(ev.channel.password_protected, Some(true));
                assert_eq!(ev.changes.get("channel_name").unwrap(), "Room A");
                assert!(!ev.changes.contains_key("invokerid"));
                assert_eq!(ev.invoker_id, 3);
                assert_eq!(ev.invoker_name, "Alice");
                assert_eq!(ev.invoker_uid, "u1=");
            }
            other => panic!("expected ChannelCreated, got {other:?}"),
        }
        match &events[1] {
            Event::ChannelEdited(ev) => {
                assert_eq!(ev.channel_id, 5);
                assert_eq!(ev.reason_id, 10);
                assert_eq!(ev.changes.len(), 1);
                assert_eq!(ev.changes.get("channel_name").unwrap(), "Room B");
            }
            other => panic!("expected ChannelEdited, got {other:?}"),
        }
        match &events[2] {
            Event::ChannelMoved(ev) => {
                assert_eq!((ev.channel_id, ev.parent_id, ev.order), (5, 0, 0));
                assert_eq!(ev.reason_id, 1);
            }
            other => panic!("expected ChannelMoved, got {other:?}"),
        }
        assert!(matches!(
            &events[3],
            Event::ChannelDescriptionChanged(ev) if ev.channel_id == 5
        ));
        assert!(matches!(
            &events[4],
            Event::ChannelPasswordChanged(ev) if ev.channel_id == 5
        ));
        match &events[5] {
            Event::ChannelDeleted(ev) => {
                assert_eq!(ev.channel_id, 5);
                assert_eq!(ev.invoker_id, 0);
                assert_eq!(ev.invoker_name, "Server");
                let previous = ev.previous.as_ref().expect("record before deletion");
                assert_eq!(previous.name, "Room B");
            }
            other => panic!("expected ChannelDeleted, got {other:?}"),
        }
        assert!(client.channels().is_empty());

        // Only the channelgetdescription answer stays on the raw catch-all.
        let raw = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
            .await
            .expect("timeout waiting for raw notification")
            .expect("raw received");
        assert_eq!(raw, "notifychanneledited");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(raw_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn send_plugin_command_executes_correct_command() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let seen_cmd = Arc::new(Mutex::new(String::new()));
        let recorded = Arc::clone(&seen_cmd);
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            *recorded.lock().unwrap() = line.clone();
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });

        // 1. Client target with id (targetmode=2 target=15)
        crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "val 1",
            crate::types::PluginCommandTarget::Client,
            Some(15),
        )
        .await
        .expect("send_plugin_command succeeded");
        let executed = seen_cmd.lock().unwrap().clone();
        assert!(
            executed.starts_with("plugincmd name=test_cmd data=val\\s1 targetmode=2 target=15")
        );

        // 2. Channel target (targetmode=0)
        crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "hello",
            crate::types::PluginCommandTarget::CurrentChannel,
            None,
        )
        .await
        .expect("send_plugin_command succeeded");
        let executed = seen_cmd.lock().unwrap().clone();
        assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=0"));

        // 3. Server target (targetmode=1)
        crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "hello",
            crate::types::PluginCommandTarget::Server,
            None,
        )
        .await
        .expect("send_plugin_command succeeded");
        let executed = seen_cmd.lock().unwrap().clone();
        assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=1"));

        // 4. Escaping and empty payload
        crate::api::send_plugin_command(
            &client,
            "b2 plug",
            "a b|c/d",
            crate::types::PluginCommandTarget::CurrentChannel,
            None,
        )
        .await
        .expect("send_plugin_command succeeded");
        let executed = seen_cmd.lock().unwrap().clone();
        assert!(executed.starts_with("plugincmd name=b2\\splug data=a\\sb\\pc\\/d targetmode=0"));

        crate::api::send_plugin_command(
            &client,
            "plug",
            "",
            crate::types::PluginCommandTarget::CurrentChannel,
            None,
        )
        .await
        .expect("send_plugin_command succeeded");
        let executed = seen_cmd.lock().unwrap().clone();
        assert!(executed.starts_with("plugincmd name=plug data= targetmode=0"));

        // 5. Client target missing id -> error
        let err = crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "val",
            crate::types::PluginCommandTarget::Client,
            None,
        )
        .await;
        assert!(err.is_err());

        // 6. Non-Client target with unexpected target_id -> error
        let err = crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "val",
            crate::types::PluginCommandTarget::CurrentChannel,
            Some(10),
        )
        .await;
        assert!(err.is_err());

        let err = crate::api::send_plugin_command(
            &client,
            "test_cmd",
            "val",
            crate::types::PluginCommandTarget::Server,
            Some(10),
        )
        .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn stream_signaling_and_multi_item_notifications_dispatch_raw_notification() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        client.inner.lock().unwrap().crypt.crypto_init_complete = true;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_raw_notification(Arc::new(move |event| {
            if let Event::RawNotification { name, items } = event {
                let _ = tx.send((name, items));
            }
        }));

        let sdp = "v=0\r\no=- 98765 2 IN IP4 127.0.0.1\r\ns=-\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\n";
        let json_payload = format!(
            r#"{{"cmd":"joinResponse","args":{{"decision":1,"offer":"{}"}}}}"#,
            sdp
        );
        let wire_line = crate::command::build_command_ordered(
            "notifystreamsignaling",
            &[("id", "stream-42"), ("clid", "7"), ("json", &json_payload)],
        );

        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines(&wire_line, &sender);

        let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timeout waiting for raw notification")
            .expect("raw notification received");

        assert_eq!(name, "notifystreamsignaling");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].get("id").map(String::as_str), Some("stream-42"));
        assert_eq!(items[0].get("clid").map(String::as_str), Some("7"));
        assert_eq!(
            items[0].get("json").map(String::as_str),
            Some(json_payload.as_str())
        );

        // Multi-item notification separated by `|`
        client.inner.lock().unwrap().handle_command_lines(
            "notifystreaminfo id=s1 clid=10 name=Desktop\\sOne audio=1|id=s2 clid=11 name=Desktop\\sTwo audio=0",
            &sender,
        );

        let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timeout waiting for multi-item raw notification")
            .expect("multi-item raw notification received");

        assert_eq!(name, "notifystreaminfo");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].get("id").map(String::as_str), Some("s1"));
        assert_eq!(items[0].get("clid").map(String::as_str), Some("10"));
        assert_eq!(
            items[0].get("name").map(String::as_str),
            Some("Desktop One")
        );
        assert_eq!(items[0].get("audio").map(String::as_str), Some("1"));
        assert_eq!(items[1].get("id").map(String::as_str), Some("s2"));
        assert_eq!(items[1].get("clid").map(String::as_str), Some("11"));
        assert_eq!(
            items[1].get("name").map(String::as_str),
            Some("Desktop Two")
        );
        assert_eq!(items[1].get("audio").map(String::as_str), Some("0"));
    }

    #[tokio::test]
    async fn send_raw_command_escapes_parameters_and_executes() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let seen_cmd = Arc::new(Mutex::new(String::new()));
        let recorded = Arc::clone(&seen_cmd);
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            *recorded.lock().unwrap() = line.clone();
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });

        let json_payload = "{\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\r\na=mid:0|1\r\n\"}}";
        client
            .send_raw_command(
                "streamsignaling",
                &[("id", "stream-1"), ("clid", "7"), ("json", json_payload)],
            )
            .await
            .expect("send_raw_command succeeded");

        let executed = seen_cmd.lock().unwrap().clone();
        assert!(executed.starts_with(
            "streamsignaling id=stream-1 clid=7 json={\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\\r\\na=mid:0\\p1\\r\\n\"}} return_code="
        ));
    }

    #[tokio::test]
    async fn raw_notifications_maintain_strict_fifo_order() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        let handler: EventHandler = {
            let seen = Arc::clone(&seen);
            let done_tx = Arc::clone(&done_tx);
            Arc::new(move |event| {
                if let Event::RawNotification { items, .. } = event {
                    let seq = items[0].get("seq").unwrap().parse::<i32>().unwrap();
                    seen.lock().unwrap().push(seq);
                    if seen.lock().unwrap().len() == 20 {
                        if let Some(done) = done_tx.lock().unwrap().take() {
                            let _ = done.send(());
                        }
                    }
                }
            })
        };

        let mut serial =
            SerialRawNotificationHandler::new(handler, Arc::new(crate::types::NoopLogger));
        for i in 1..=20 {
            serial.enqueue(Event::RawNotification {
                name: "notifystreamsignaling".to_string(),
                items: vec![HashMap::from([("seq".to_string(), i.to_string())])],
            });
        }

        tokio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .expect("raw notification FIFO did not finish")
            .ok();

        let expected: Vec<i32> = (1..=20).collect();
        assert_eq!(*seen.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn raw_notification_queue_overflow_resets_and_emits_notification_overflow() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        let handler: EventHandler = {
            let events = Arc::clone(&events);
            let done_tx = Arc::clone(&done_tx);
            Arc::new(move |event| {
                // Introduce slight delay to allow backlog to form
                std::thread::sleep(Duration::from_millis(1));
                let is_overflow = matches!(event, Event::NotificationOverflow { .. });
                events.lock().unwrap().push(event);
                if is_overflow {
                    if let Some(done) = done_tx.lock().unwrap().take() {
                        let _ = done.send(());
                    }
                }
            })
        };

        let mut serial =
            SerialRawNotificationHandler::new(handler, Arc::new(crate::types::NoopLogger));
        for i in 0..(MAX_QUEUED_RAW_NOTIFICATIONS + 10) {
            serial.enqueue(Event::RawNotification {
                name: "notifystream".to_string(),
                items: vec![HashMap::from([("idx".to_string(), i.to_string())])],
            });
        }

        tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("overflow event received")
            .ok();

        let received = events.lock().unwrap();
        assert!(received.iter().any(
            |ev| matches!(ev, Event::NotificationOverflow { queue } if queue == "raw_notification")
        ));
    }

    #[tokio::test]
    async fn send_raw_command_validates_cmd_key_and_nul() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));

        // 1. Invalid command name
        assert!(client.send_raw_command("", &[("k", "v")]).await.is_err());
        assert!(
            client
                .send_raw_command("cmd with space", &[("k", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("cmd=1", &[("k", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("cmd|pipe", &[("k", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("cmd\0nul", &[("k", "v")])
                .await
                .is_err()
        );

        // 2. Invalid parameter key
        assert!(
            client
                .send_raw_command("testcmd", &[("", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("testcmd", &[("key with space", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("testcmd", &[("key=bad", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("testcmd", &[("key|bad", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("testcmd", &[("key\nbad", "v")])
                .await
                .is_err()
        );
        assert!(
            client
                .send_raw_command("testcmd", &[("key\0bad", "v")])
                .await
                .is_err()
        );

        // 3. NUL in parameter value
        assert!(
            client
                .send_raw_command("testcmd", &[("key", "val\0with_nul")])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn connection_info_request_sends_setconnectioninfo_and_emits_raw_notification() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let _ = cmd_tx.send(line);
            Box::pin(async { Ok(()) })
        });
        let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        client.on_raw_notification(Arc::new(move |event| {
            if let Event::RawNotification { name, .. } = event {
                let _ = raw_tx.send(name);
            }
        }));

        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.handle_command_str("notifyconnectioninforequest", &sender);
        }

        let sent = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
            .await
            .expect("timeout waiting for setconnectioninfo")
            .expect("setconnectioninfo sent");
        let parsed = parse_command(&sent).expect("valid setconnectioninfo command");
        assert_eq!(parsed.name, "setconnectioninfo");
        assert_eq!(parsed.params["connection_packets_sent_control"], "0");
        assert_eq!(parsed.params["connection_bytes_received_speech"], "0");
        assert!(!parsed.params.contains_key("connection_ping"));
        assert!(!sent.contains("packetloss"));

        let raw_name = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
            .await
            .expect("timeout waiting for raw notification")
            .expect("raw notification received");
        assert_eq!(raw_name, "notifyconnectioninforequest");
    }

    #[tokio::test]
    async fn server_info_tracks_initserver_edits_queries_and_disconnect() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        assert!(client.server_info().is_none());

        let (info_tx, mut info_rx) = tokio::sync::mpsc::unbounded_channel();
        let (edited_tx, mut edited_rx) = tokio::sync::mpsc::unbounded_channel();
        let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
        let (connected_seen_info_tx, mut connected_seen_info_rx) =
            tokio::sync::mpsc::unbounded_channel();

        let client_for_conn = Arc::clone(&client);
        client.on_connected(Arc::new(move || {
            let _ = connected_seen_info_tx.send(client_for_conn.server_info());
        }));
        client.on_server_info_updated(Arc::new(move |event| {
            if let Event::ServerInfoUpdated(info) = event {
                let _ = info_tx.send(info);
            }
        }));
        client.on_server_edited(Arc::new(move |event| {
            if let Event::ServerEdited(evt) = event {
                let _ = edited_tx.send(evt);
            }
        }));
        client.on_raw_notification(Arc::new(move |event| {
            if let Event::RawNotification { name, .. } = event {
                let _ = raw_tx.send(name);
            }
        }));

        let sender = client.handler.lock().unwrap().create_packet_sender();

        // 1. initserver 写入初始快照（不含 unique_identifier），且在 on_connected 之前可读
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_str(
                "initserver aclid=7 client_nickname=bot virtualserver_name=Alpha\\sServer \
                 virtualserver_welcomemessage=Hello\\nWorld virtualserver_icon_id=-1528016466 \
                 virtualserver_maxclients=32 virtualserver_hostbanner_gfx_url=\\shttps:\\/\\/example.com\\/b.png\\s \
                 virtualserver_platform=Linux virtualserver_version=3.13.8\\s[Build:\\s1]",
                &sender,
            );
        }

        let connected_info =
            tokio::time::timeout(Duration::from_secs(1), connected_seen_info_rx.recv())
                .await
                .expect("connected handler timeout")
                .expect("connected handler payload")
                .expect("server_info available in on_connected");
        assert_eq!(connected_info.name, "Alpha Server");
        assert_eq!(connected_info.unique_identifier, "");
        assert_eq!(connected_info.welcome_message, "Hello\nWorld");
        assert_eq!(connected_info.icon_id, Some(2766950830));
        assert_eq!(connected_info.max_clients, Some(32));
        assert_eq!(
            connected_info.hostbanner_gfx_url.as_deref(),
            Some("https://example.com/b.png")
        );
        assert_eq!(connected_info.platform, "Linux");
        assert_eq!(connected_info.version, "3.13.8 [Build: 1]");
        assert_eq!(connected_info.get_raw("aclid"), None);
        assert_eq!(connected_info.get_raw("client_nickname"), None);
        assert_eq!(
            crate::icon_file_name(connected_info.icon_id.unwrap()),
            "/icon_2766950830"
        );

        let first_evt = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
            .await
            .expect("initserver ServerInfoUpdated timeout")
            .unwrap();
        assert_eq!(first_evt, connected_info);

        // 2. notifyserveredited 局部更新 + 空变更（TS6 修改欢迎语场景）
        client.inner.lock().unwrap().handle_command_str(
            "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5= \
             virtualserver_name=Beta\\sServer virtualserver_icon_id=18446744072424443899",
            &sender,
        );
        let edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
            .await
            .expect("ServerEdited timeout")
            .unwrap();
        assert_eq!(edited.invoker_id, 5);
        assert_eq!(edited.invoker_name, "Admin One");
        assert_eq!(edited.invoker_uid, "uid5=");
        assert_eq!(
            edited.changes.get("virtualserver_name").map(String::as_str),
            Some("Beta Server")
        );

        let updated = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
            .await
            .expect("edited ServerInfoUpdated timeout")
            .unwrap();
        assert_eq!(updated.name, "Beta Server");
        assert_eq!(updated.icon_id, Some(3009859579));
        assert_eq!(updated.welcome_message, "Hello\nWorld");

        // 重复内容不会再触发 ServerInfoUpdated，空 changes 仍触发 ServerEdited
        client.inner.lock().unwrap().handle_command_str(
            "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5=",
            &sender,
        );
        let empty_edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
            .await
            .expect("empty ServerEdited timeout")
            .unwrap();
        assert!(empty_edited.changes.is_empty());
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(info_rx.try_recv().is_err());

        // 3. notifyserverupdated 合并非计数器字段并过滤计数器
        client.inner.lock().unwrap().handle_command_str(
            "notifyserverupdated virtualserver_welcomemessage=New\\sWelcome \
             virtualserver_maxclients=64 virtualserver_clientsonline=9 virtualserver_uptime=420",
            &sender,
        );
        let after_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
            .await
            .expect("notifyserverupdated ServerInfoUpdated timeout")
            .unwrap();
        assert_eq!(after_vars.name, "Beta Server");
        assert_eq!(after_vars.welcome_message, "New Welcome");
        assert_eq!(after_vars.max_clients, Some(64));
        assert_eq!(after_vars.get_raw("virtualserver_clientsonline"), None);
        assert_eq!(after_vars.get_raw("virtualserver_uptime"), None);

        // 仅计数器变化时不派发 ServerInfoUpdated
        client.inner.lock().unwrap().handle_command_str(
            "notifyserverupdated virtualserver_clientsonline=10 virtualserver_uptime=425",
            &sender,
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(info_rx.try_recv().is_err());

        // 4. get_server_info (serverinfo) 补齐 unique_identifier，返回值保留计数器，缓存过滤计数器
        client
            .inner
            .lock()
            .unwrap()
            .cmd_track
            .signal_welcome_complete();
        let seen_cmd = Arc::new(Mutex::new(String::new()));
        let recorded = Arc::clone(&seen_cmd);
        let inner = Arc::clone(&client.inner);
        let sender_for_cmd = client.handler.lock().unwrap().create_packet_sender();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            *recorded.lock().unwrap() = line.clone();
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            let mut inner = inner.lock().unwrap();
            if line.starts_with("serverinfo ") {
                inner.handle_command_str(
                    "virtualserver_unique_identifier=srvUID123= virtualserver_name=Beta\\sServer \
                     virtualserver_welcomemessage=New\\sWelcome virtualserver_icon_id=0 \
                     virtualserver_maxclients=64 virtualserver_clientsonline=11 \
                     virtualserver_uptime=500",
                    &sender_for_cmd,
                );
            } else if line.starts_with("servergetvariables ") {
                inner.handle_command_str(
                    "notifyserverupdated virtualserver_welcomemessage=From\\sVars \
                     virtualserver_clientsonline=12",
                    &sender_for_cmd,
                );
            }
            inner.cmd_track.resolve(rc, None);
            Box::pin(async { Ok(()) })
        });

        let queried = client.get_server_info().await.unwrap();
        assert!(
            seen_cmd
                .lock()
                .unwrap()
                .starts_with("serverinfo return_code=")
        );
        assert_eq!(queried.unique_identifier, "srvUID123=");
        assert_eq!(queried.icon_id, Some(0));
        assert_eq!(queried.get_raw("virtualserver_uptime"), Some("500"));

        let after_query = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
            .await
            .expect("serverinfo writeback ServerInfoUpdated timeout")
            .unwrap();
        assert_eq!(after_query.unique_identifier, "srvUID123=");
        assert_eq!(after_query.icon_id, Some(0));
        assert_eq!(after_query.get_raw("virtualserver_uptime"), None);

        // 5. get_server_variables (servergetvariables) 保留已缓存的 name/unique_identifier
        let vars_info = client.get_server_variables().await.unwrap();
        assert!(
            seen_cmd
                .lock()
                .unwrap()
                .starts_with("servergetvariables return_code=")
        );
        assert_eq!(vars_info.name, "Beta Server");
        assert_eq!(vars_info.unique_identifier, "srvUID123=");
        assert_eq!(vars_info.welcome_message, "From Vars");
        let after_get_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
            .await
            .expect("get_server_variables ServerInfoUpdated timeout")
            .unwrap();
        assert_eq!(after_get_vars, vars_info);

        // notifyserveredited 与 notifyserverupdated 均不落入 RawNotification
        assert!(raw_rx.try_recv().is_err());

        // 6. 断开后清空缓存，且迟到的 notifyserveredited 不会复活 server_info()
        client.inner.lock().unwrap().handle_connection_closed(None);
        assert!(client.server_info().is_none());
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str("notifyserveredited virtualserver_name=Late", &sender);
        assert!(client.server_info().is_none());
    }

    #[tokio::test]
    async fn connection_info_request_is_ignored_when_not_connected() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let _ = cmd_tx.send(line);
            Box::pin(async { Ok(()) })
        });

        let sender = client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.handle_command_str("notifyconnectioninforequest", &sender);
        }

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(cmd_rx.try_recv().is_err());
    }

    fn make_voice_packet(
        p_type: PacketType,
        seq: u16,
        sender_clid: u16,
        codec: u8,
        audio: &[u8],
        received_at: std::time::Instant,
    ) -> Packet {
        let mut data = Vec::with_capacity(5 + audio.len());
        data.extend_from_slice(&seq.to_be_bytes());
        data.extend_from_slice(&sender_clid.to_be_bytes());
        data.push(codec);
        data.extend_from_slice(audio);
        Packet {
            type_flagged: (p_type as u8) | crate::transport::PacketFlags::Unencrypted,
            id: 0,
            client_id: 0,
            generation_id: 0,
            data,
            received_at,
        }
    }

    #[tokio::test]
    async fn voice_packet_parses_seq_whisper_received_at_and_empty_tail_frame() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        client.inner.lock().unwrap().clid = 99;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_voice_data(Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd);
            }
        }));

        let base = std::time::Instant::now();
        let t1 = base + Duration::from_millis(10);
        let t2 = base + Duration::from_millis(20);
        let t3 = base + Duration::from_millis(30);
        {
            let mut inner = client.inner.lock().unwrap();
            // 1. Voice packet with audio payload
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::Voice, 0x1234, 7, 4, &[0xaa, 0xbb], t1),
            );
            // 2. VoiceWhisper packet
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::VoiceWhisper, 0xfffe, 8, 5, &[0xcc], t2),
            );
            // 3. 5-byte end-of-speech tail packet (0-byte audio data)
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::Voice, 0x1235, 7, 4, &[], t3),
            );
            // 4. Malformed (< 5 bytes) and self-echo (clid == 99) must be ignored
            inner.process_packet(
                &sender,
                Packet {
                    type_flagged: (PacketType::Voice as u8)
                        | crate::transport::PacketFlags::Unencrypted,
                    id: 0,
                    client_id: 0,
                    generation_id: 0,
                    data: vec![0x12, 0x36, 0x00, 0x07],
                    received_at: t3,
                },
            );
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::Voice, 0x1237, 99, 4, &[0xdd], t3),
            );
        }

        let mut got = Vec::new();
        for _ in 0..3 {
            let vd = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("voice event timeout")
                .expect("voice channel open");
            got.push(vd);
        }
        tokio::task::yield_now().await;
        assert!(rx.try_recv().is_err());

        assert_eq!(got[0].seq, 0x1234);
        assert_eq!(got[0].client_id, 7);
        assert_eq!(got[0].codec, 4);
        assert!(!got[0].whisper);
        assert_eq!(got[0].data.as_ref(), &[0xaa, 0xbb]);
        assert_eq!(got[0].received_at, t1);

        assert_eq!(got[1].seq, 0xfffe);
        assert_eq!(got[1].client_id, 8);
        assert_eq!(got[1].codec, 5);
        assert!(got[1].whisper);
        assert_eq!(got[1].data.as_ref(), &[0xcc]);
        assert_eq!(got[1].received_at, t2);

        assert_eq!(got[2].seq, 0x1235);
        assert_eq!(got[2].client_id, 7);
        assert_eq!(got[2].codec, 4);
        assert!(!got[2].whisper);
        assert!(got[2].data.is_empty());
        assert_eq!(got[2].received_at, t3);
    }

    #[tokio::test]
    async fn voice_data_passes_through_event_middleware() {
        struct VoiceFilterMiddleware {
            seen: Arc<Mutex<Vec<u16>>>,
            client_probe: Arc<Mutex<Option<ClientStatus>>>,
            client_ref: Arc<Mutex<Option<Arc<Client>>>>,
        }
        impl EventMiddleware for VoiceFilterMiddleware {
            fn wrap(&self, next: EventHandler) -> EventHandler {
                let seen = Arc::clone(&self.seen);
                let client_probe = Arc::clone(&self.client_probe);
                let client_ref = Arc::clone(&self.client_ref);
                Arc::new(move |ev| match ev {
                    Event::VoiceData(mut vd) => {
                        if let Some(client) = client_ref.lock().unwrap().as_ref() {
                            // Synchronous client APIs lock ClientInner; this must not deadlock.
                            let _ = client.client_id();
                            let _ = client.channel_id();
                            let _ = client.clients();
                            let _ = client.channels();
                            *client_probe.lock().unwrap() = Some(client.status());
                        }
                        seen.lock().unwrap().push(vd.seq);
                        if vd.seq == 1 {
                            return;
                        }
                        vd.codec = 99;
                        next(Event::VoiceData(vd));
                    }
                    other => next(other),
                })
            }
        }

        let mw_seen = Arc::new(Mutex::new(Vec::new()));
        let client_probe = Arc::new(Mutex::new(None));
        let client_ref = Arc::new(Mutex::new(None));
        let mut opts = ClientOptions::default();
        opts.event_middleware.push(Box::new(VoiceFilterMiddleware {
            seen: Arc::clone(&mw_seen),
            client_probe: Arc::clone(&client_probe),
            client_ref: Arc::clone(&client_ref),
        }));
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            opts,
        ));
        *client_ref.lock().unwrap() = Some(Arc::clone(&client));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let now = std::time::Instant::now();

        // Even before any on_voice_data listener is registered, middleware observes voiceData.
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 10, 7, 4, &[1], now),
        );
        assert_eq!(*mw_seen.lock().unwrap(), vec![10]);
        assert_eq!(
            *client_probe.lock().unwrap(),
            Some(ClientStatus::Disconnected)
        );

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_voice_data(Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd);
            }
        }));

        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], now),
        );
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 2, 7, 4, &[2], now),
        );

        let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("middleware voice event timeout")
            .expect("channel open");
        tokio::task::yield_now().await;
        assert!(rx.try_recv().is_err());
        assert_eq!(delivered.seq, 2);
        assert_eq!(delivered.codec, 99);
        assert_eq!(*mw_seen.lock().unwrap(), vec![10, 1, 2]);
        *client_ref.lock().unwrap() = None;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn voice_data_handlers_run_serially_in_arrival_order_and_drop_oldest_above_256() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let now = std::time::Instant::now();

        let seen = Arc::new(Mutex::new(Vec::<u16>::new()));
        let active = Arc::new(AtomicBool::new(false));
        let overlapped = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = oneshot::channel();
        let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let (done_tx, done_rx) = oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));

        let seen_cb = Arc::clone(&seen);
        let active_cb = Arc::clone(&active);
        let overlapped_cb = Arc::clone(&overlapped);
        let entered_tx_cb = Arc::clone(&entered_tx);
        let gate_cb = Arc::clone(&gate);
        let done_tx_cb = Arc::clone(&done_tx);
        let total = MAX_QUEUED_SERIAL_EVENTS as u16 + 44;

        client.on_voice_data(Arc::new(move |ev| {
            if active_cb.swap(true, Ordering::SeqCst) {
                overlapped_cb.store(true, Ordering::SeqCst);
            }
            if let Event::VoiceData(vd) = ev {
                if vd.seq == 0 {
                    if let Some(tx) = entered_tx_cb.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let (lock, cvar) = &*gate_cb;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cvar.wait(open).unwrap();
                    }
                }
                let mut guard = seen_cb.lock().unwrap();
                guard.push(vd.seq);
                if guard.len() == 1 + MAX_QUEUED_SERIAL_EVENTS {
                    if let Some(tx) = done_tx_cb.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                }
            }
            active_cb.store(false, Ordering::SeqCst);
        }));

        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 0, 7, 4, &[1], now),
        );
        tokio::time::timeout(Duration::from_secs(1), entered_rx)
            .await
            .expect("first voice callback did not start")
            .unwrap();

        {
            let mut inner = client.inner.lock().unwrap();
            for seq in 1..=total {
                inner.process_packet(
                    &sender,
                    make_voice_packet(PacketType::Voice, seq, 7, 4, &[1], now),
                );
            }
        }
        // Give another worker thread an opportunity to run concurrently if dispatch were not serial.
        tokio::time::sleep(Duration::from_millis(10)).await;
        {
            let (lock, cvar) = &*gate;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }

        tokio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .expect("voice serial queue did not drain")
            .ok();

        assert!(!overlapped.load(Ordering::SeqCst));
        let got = seen.lock().unwrap();
        assert_eq!(got.len(), 1 + MAX_QUEUED_SERIAL_EVENTS);
        assert_eq!(got[0], 0);
        assert_eq!(got[1], 45);
        assert_eq!(*got.last().unwrap(), total);
        assert!(got[1..].windows(2).all(|w| w[0] + 1 == w[1]));
    }

    #[tokio::test]
    async fn serial_event_handler_drops_captured_resources_when_client_drops() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let resource = Arc::new(());
        let weak_resource = Arc::downgrade(&resource);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        client.on_voice_data(Arc::new(move |ev| {
            let _keep = &resource;
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd.seq);
            }
        }));

        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], std::time::Instant::now()),
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .unwrap(),
            Some(1)
        );
        assert!(weak_resource.upgrade().is_some());

        drop(client);
        for _ in 0..20 {
            if weak_resource.upgrade().is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(weak_resource.upgrade().is_none());
    }

    #[tokio::test]
    async fn lifecycle_handlers_persist_across_reconnects_in_causal_order() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();

        let log_conn = Arc::clone(&log);
        let tx_conn = done_tx.clone();
        client.on_connected(Arc::new(move || {
            log_conn.lock().unwrap().push("connected");
            let _ = tx_conn.send(());
        }));
        let log_disc = Arc::clone(&log);
        client.on_disconnected(Arc::new(move |_| {
            log_disc.lock().unwrap().push("disconnected");
            let _ = done_tx.send(());
        }));

        client.mark_connected();
        client.inner.lock().unwrap().handle_connection_closed(None);
        client.mark_connected();
        client.inner.lock().unwrap().handle_connection_closed(None);

        for _ in 0..4 {
            tokio::time::timeout(Duration::from_secs(1), done_rx.recv())
                .await
                .expect("lifecycle timeout")
                .expect("channel open");
        }
        assert_eq!(
            *log.lock().unwrap(),
            vec!["connected", "disconnected", "connected", "disconnected"]
        );
    }

    #[tokio::test]
    async fn cancelling_exec_command_via_select_unregisters_rc_and_keeps_next_query_clean() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.cmd_track.signal_welcome_complete();
        }
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let (unsent_gate_tx, unsent_gate_rx) = tokio::sync::oneshot::channel::<()>();
        let unsent_gate_rx = Arc::new(tokio::sync::Mutex::new(Some(unsent_gate_rx)));
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let sent_tx = sent_tx.clone();
            let unsent_gate_rx = Arc::clone(&unsent_gate_rx);
            Box::pin(async move {
                let _ = sent_tx.send(line.clone());
                if line.starts_with("clientdblist ")
                    && let Some(rx) = unsent_gate_rx.lock().await.take()
                {
                    let _ = rx.await;
                }
                Ok(())
            })
        });

        // 1. Sent command cancelled via select! while awaiting server response: must unregister(rc).
        let exec_fut = client.exec_command_with_response("banlist", 5_000);
        let rc_sent: i32 = tokio::select! {
            _ = exec_fut => panic!("first command unexpectedly completed"),
            line = sent_rx.recv() => line
                .expect("sent line")
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .unwrap()
                .parse()
                .unwrap(),
        };
        {
            let inner = client.inner.lock().unwrap();
            assert!(!inner.cmd_track.is_pending(rc_sent));
            assert!(inner.cmd_track.is_abandoned(rc_sent));
        }
        // Late server reply for the cancelled sent command is drained cleanly without leaking into later queries.
        {
            let sender = client.handler.lock().unwrap().create_packet_sender();
            let mut inner = client.inner.lock().unwrap();
            inner.handle_command_str("notifybanlist banid=99", &sender);
            inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_sent}"), &sender);
            assert!(!inner.cmd_track.is_in_order(rc_sent));
            assert!(!inner.cmd_track.is_abandoned(rc_sent));
        }

        // 2. Unsent command cancelled during handler send: must discard_unsent(rc) from order.
        let unsent_fut = client.exec_command_with_response("clientdblist", 5_000);
        let rc_unsent: i32 = tokio::select! {
            _ = unsent_fut => panic!("unsent command unexpectedly completed"),
            line = sent_rx.recv() => line
                .expect("line")
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .unwrap()
                .parse()
                .unwrap(),
        };
        {
            let inner = client.inner.lock().unwrap();
            assert!(!inner.cmd_track.is_pending(rc_unsent));
            assert!(!inner.cmd_track.is_in_order(rc_unsent));
        }
        drop(unsent_gate_tx);

        // 3. Subsequent command still receives its own rows without interference from skipped/abandoned slots.
        let next_client = Arc::new(client);
        let c2 = Arc::clone(&next_client);
        let next_task = tokio::spawn(async move {
            c2.exec_command_with_response("servergrouplist", 5_000)
                .await
        });
        let next_line = sent_rx.recv().await.expect("next line");
        let rc_next: i32 = next_line
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();
        let sender = next_client.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = next_client.inner.lock().unwrap();
            inner.handle_command_str("notifyservergrouplist sgid=9 name=Admin", &sender);
            inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_next}"), &sender);
        }
        let rows = next_task.await.unwrap().expect("next command succeeded");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("sgid").map(String::as_str), Some("9"));
    }

    #[tokio::test]
    async fn cancelling_correlated_setupstream_via_select_clears_correlated_spec() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        client
            .inner
            .lock()
            .unwrap()
            .cmd_track
            .signal_welcome_complete();
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let sent_tx = sent_tx.clone();
            Box::pin(async move {
                let _ = sent_tx.send(line);
                Ok(())
            })
        });

        let fut = exec_command_parts(
            &client.inner,
            &client.throttle,
            &client.final_cmd_handler,
            &*client.logger,
            "setupstream name=Test",
            5_000,
            None,
            None,
        );
        let rc: i32 = tokio::select! {
            _ = fut => panic!("setupstream unexpectedly completed"),
            line = sent_rx.recv() => {
                line.expect("sent line")
                    .split_whitespace()
                    .find_map(|p| p.strip_prefix("return_code="))
                    .unwrap()
                    .parse()
                    .unwrap()
            }
        };
        let inner = client.inner.lock().unwrap();
        assert!(!inner.cmd_track.is_pending(rc));
        assert!(!inner.cmd_track.has_correlated_spec(rc));
    }

    fn build_s2c_init1_step3_datagram(level: u32) -> Vec<u8> {
        let mut pkt = Vec::with_capacity(11 + 233);
        pkt.extend_from_slice(b"TS3INIT1");
        pkt.extend_from_slice(&101u16.to_be_bytes());
        pkt.push((PacketType::Init1 as u8) | crate::transport::PacketFlags::Unencrypted);
        let mut payload = vec![0u8; 233];
        payload[0] = 0x03;
        payload[64] = 2; // x = 2
        payload[128] = 7; // n = 7
        payload[129..133].copy_from_slice(&level.to_be_bytes());
        pkt.extend_from_slice(&payload);
        pkt
    }

    fn build_s2c_encrypted_datagram(
        server_crypt: &mut Crypt,
        packet_type: PacketType,
        packet_id: u16,
        generation_id: u32,
        plaintext: &[u8],
        dummy: bool,
    ) -> Vec<u8> {
        let mut header = [0u8; 3];
        header[0..2].copy_from_slice(&packet_id.to_be_bytes());
        header[2] = packet_type as u8;
        let (key, nonce) = server_crypt
            .get_key_nonce(true, packet_id, generation_id, packet_type as u8, dummy)
            .expect("server key/nonce");
        let eax = crate::crypto::eax::EAX::new(&key).expect("eax");
        let (ciphertext, tag) = eax.encrypt(&nonce, &header, plaintext);
        let mut out = Vec::with_capacity(8 + 3 + ciphertext.len());
        out.extend_from_slice(&tag[..8]);
        out.extend_from_slice(&header);
        out.extend_from_slice(&ciphertext);
        out
    }

    fn decrypt_c2s_command_datagram(server_crypt: &mut Crypt, datagram: &[u8]) -> (u16, String) {
        assert!(datagram.len() >= 13);
        let tag = &datagram[..8];
        let header = &datagram[8..13];
        let ciphertext = &datagram[13..];
        let packet_id = u16::from_be_bytes([header[0], header[1]]);
        let ptype = header[4] & 0x0f;
        let (key, nonce) = server_crypt
            .get_key_nonce(false, packet_id, 0, ptype, false)
            .expect("c2s key/nonce");
        let eax = crate::crypto::eax::EAX::new(&key).expect("eax");
        let plaintext = eax
            .decrypt(&nonce, header, ciphertext, tag)
            .expect("decrypt c2s packet");
        (
            packet_id,
            String::from_utf8(plaintext).expect("utf8 command"),
        )
    }

    #[tokio::test]
    async fn send_text_message_waits_for_server_error_acknowledgement() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        {
            let mut inner = client.inner.lock().unwrap();
            inner.crypt.crypto_init_complete = true;
            inner.cmd_track.signal_welcome_complete();
        }
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let sent_tx = sent_tx.clone();
            Box::pin(async move {
                let _ = sent_tx.send(line);
                Ok(())
            })
        });

        let c1 = Arc::clone(&client);
        let ok_task =
            tokio::spawn(async move { crate::api::send_text_message(&c1, 1, 0, "hello world").await });
        let line1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(line1.starts_with("sendtextmessage targetmode=1 target=0 msg=hello\\sworld "));
        let rc1: i32 = line1
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .expect("send_text_message must attach return_code")
            .parse()
            .unwrap();
        let sender = client.handler.lock().unwrap().create_packet_sender();
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str(&format!("error id=0 msg=ok return_code={rc1}"), &sender);
        ok_task.await.unwrap().expect("ok ack resolves Ok");

        let c2 = Arc::clone(&client);
        let err_task =
            tokio::spawn(async move { crate::api::send_text_message(&c2, 2, 5, "denied").await });
        let line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let rc2: i32 = line2
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();
        client.inner.lock().unwrap().handle_command_str(
            &format!(
                "error id=2568 msg=insufficient\\sclient\\spermissions return_code={rc2}"
            ),
            &sender,
        );
        match err_task.await.unwrap() {
            Err(Error::ServerError { id, .. }) => assert_eq!(id, "2568"),
            other => panic!("expected ServerError 2568, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn send_voice_validates_connected_state_and_484_byte_frame_limit() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );

        assert!(matches!(
            client.send_voice(vec![1, 2, 3], 4),
            Err(Error::NotConnected)
        ));

        client.inner.lock().unwrap().status = ClientStatus::Connecting;
        assert!(matches!(
            client.send_voice(vec![1, 2, 3], 4),
            Err(Error::NotConnected)
        ));

        // Bind a real loopback UDP socket so PacketHandler has a live send_tx.
        let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sink_addr = sink.local_addr().unwrap().to_string();
        client.handler.lock().unwrap().connect(&sink_addr).await.unwrap();
        client.inner.lock().unwrap().status = ClientStatus::Connected;

        let oversize = vec![0xabu8; crate::transport::MAX_VOICE_FRAME_SIZE + 1];
        assert!(matches!(
            client.send_voice(oversize, 4),
            Err(Error::VoiceFrameTooLarge {
                size: 485,
                max_size: 484
            })
        ));
        assert!(client.send_voice(Vec::new(), 4).is_ok());
        let max_frame = vec![0xcdu8; crate::transport::MAX_VOICE_FRAME_SIZE];
        assert!(client.send_voice(max_frame, 4).is_ok());

        client.handler.lock().unwrap().close();
    }

    #[tokio::test]
    async fn voice_data_session_increments_across_reconnects() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        assert_eq!(client.session(), 0);
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        client.on_voice_data(Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send((vd.session, vd.client_id, vd.seq));
            }
        }));

        client.mark_connected();
        assert_eq!(client.session(), 1);
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 10, 7, 4, &[1, 2], std::time::Instant::now()),
        );
        let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, (1, 7, 10));

        client.inner.lock().unwrap().handle_connection_closed(None);
        client.mark_connected();
        assert_eq!(client.session(), 2);
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, 10, 7, 4, &[3, 4], std::time::Instant::now()),
        );
        let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second, (2, 7, 10));
    }

    #[tokio::test]
    async fn pre_init_commands_drop_forged_notifications_and_initserver_before_crypto_init() {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        client.on_text_message(Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                let _ = tx.send(m.message);
            }
        }));
        let sender = client.handler.lock().unwrap().create_packet_sender();

        let (waker_id, connect_rx) = {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            assert!(!inner.crypt.crypto_init_complete);
            inner.handle_command_str(
                "notifytextmessage targetmode=2 msg=forged invokerid=5 invokername=Evil invokeruid=u=",
                &sender,
            );
            inner.handle_command_str("initserver aclid=7 acn=bot", &sender);
            inner.handle_command_str("channel_name=Forged", &sender);
            assert_eq!(inner.status, ClientStatus::Connecting);
            assert_eq!(inner.clid, 0);
            inner.register_connected_waker()
        };
        let _ = waker_id;

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(rx.try_recv().is_err());

        // `error` IS allowed pre-init and fails the connecting attempt immediately.
        {
            let mut inner = client.inner.lock().unwrap();
            inner.handle_command_str(
                "error id=3329 msg=connection\\sfailed,\\syou\\sare\\sbanned",
                &sender,
            );
            assert_eq!(inner.status, ClientStatus::Disconnected);
            assert!(!inner.pending_disconnect);
        }
        match connect_rx.await.unwrap() {
            Err(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
            other => panic!("expected ServerError 3329, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn connect_rejects_invalid_address_without_mutating_state_or_emitting_disconnected() {
        for bad in [
            "",
            "   ",
            "127.0.0.1:0",
            "127.0.0.1:70000",
            "[::1]:99999",
            "bad host:9987",
            "127.0.0.1:abc",
        ] {
            let mut client = Client::new(
                crate::crypto::generate_identity(0),
                bad.to_string(),
                "bot".to_string(),
                ClientOptions::default(),
            );
            let disconnected = Arc::new(AtomicBool::new(false));
            let d = Arc::clone(&disconnected);
            client.on_disconnected(Arc::new(move |_| {
                d.store(true, Ordering::SeqCst);
            }));

            let err = client.connect().await.expect_err("invalid address must fail");
            assert!(
                matches!(err, Error::InvalidAddress(_)),
                "expected InvalidAddress for {bad:?}, got {err:?}"
            );
            assert_eq!(client.status(), ClientStatus::Disconnected);
            assert_eq!(client.session(), 0);
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(!disconnected.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn connect_rejects_on_puzzle_too_hard_handshake_error_and_server_error_over_loopback_udp() {
        // 1. PuzzleTooHard when init1 step 3 level exceeds MAX_RSA_CHALLENGE_LEVEL.
        {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = server.local_addr().unwrap().to_string();
            let server_task = tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let (_, peer) = server.recv_from(&mut buf).await.unwrap();
                let step3 = build_s2c_init1_step3_datagram(
                    crate::crypto::MAX_RSA_CHALLENGE_LEVEL + 1,
                );
                let _ = server.send_to(&step3, peer).await;
            });

            let mut client = Client::new(
                crate::crypto::generate_identity(0),
                addr,
                "bot".to_string(),
                ClientOptions::default(),
            );
            let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
                .await
                .expect("connect timed out");
            server_task.await.unwrap();
            assert!(matches!(res, Err(Error::PuzzleTooHard(_))));
            assert_eq!(client.status(), ClientStatus::Disconnected);
            assert_eq!(client.session(), 0);
        }

        // 2. Malformed clientinitiv omega -> HandshakeError.
        {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = server.local_addr().unwrap().to_string();
            let server_task = tokio::spawn(async move {
                let mut server_crypt = Crypt::new(crate::crypto::generate_identity(0));
                let mut buf = [0u8; 2048];
                let (_, peer) = server.recv_from(&mut buf).await.unwrap();
                let step3 = build_s2c_init1_step3_datagram(1);
                server.send_to(&step3, peer).await.unwrap();
                // Receive step 4
                let _ = server.recv_from(&mut buf).await.unwrap();
                // Reply with bad clientinitiv (dummy-encrypted S2C Command)
                let bad_iv = build_s2c_encrypted_datagram(
                    &mut server_crypt,
                    PacketType::Command,
                    0,
                    0,
                    b"clientinitiv alpha=AAAAAAAAAAAAAA== beta=AAAAAAAAAAAAAA== omega=not-valid!!!",
                    true,
                );
                server.send_to(&bad_iv, peer).await.unwrap();
            });

            let mut client = Client::new(
                crate::crypto::generate_identity(0),
                addr,
                "bot".to_string(),
                ClientOptions::default(),
            );
            let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
                .await
                .expect("connect timed out");
            server_task.await.unwrap();
            assert!(matches!(res, Err(Error::Handshake(_))));
            assert_eq!(client.status(), ClientStatus::Disconnected);
        }

        // 3. Server error during handshake (e.g., invalid server password) -> ServerError.
        {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = server.local_addr().unwrap().to_string();
            let server_task = tokio::spawn(async move {
                let mut server_crypt = Crypt::new(crate::crypto::generate_identity(0));
                let mut buf = [0u8; 2048];
                let (_, peer) = server.recv_from(&mut buf).await.unwrap();
                let step3 = build_s2c_init1_step3_datagram(1);
                server.send_to(&step3, peer).await.unwrap();
                let _ = server.recv_from(&mut buf).await.unwrap();
                let err_pkt = build_s2c_encrypted_datagram(
                    &mut server_crypt,
                    PacketType::Command,
                    0,
                    0,
                    b"error id=1028 msg=invalid\\sserver\\spassword",
                    true,
                );
                server.send_to(&err_pkt, peer).await.unwrap();
            });

            let mut client = Client::new(
                crate::crypto::generate_identity(0),
                addr,
                "bot".to_string(),
                ClientOptions::default(),
            );
            let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
                .await
                .expect("connect timed out");
            server_task.await.unwrap();
            match res {
                Err(Error::ServerError { id, .. }) => assert_eq!(id, "1028"),
                other => panic!("expected ServerError 1028, got {other:?}"),
            }
            assert_eq!(client.status(), ClientStatus::Disconnected);
        }

        // 4. Malformed initserver missing aclid -> HandshakeError.
        {
            use base64::Engine;

            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = server.local_addr().unwrap().to_string();
            let server_task = tokio::spawn(async move {
                let server_id = crate::crypto::generate_identity(0);
                let server_omega = server_id.public_key_base64().to_string();
                let mut server_crypt = Crypt::new(server_id);
                let mut buf = [0u8; 2048];

                let (_, peer) = server.recv_from(&mut buf).await.unwrap();
                let step3 = build_s2c_init1_step3_datagram(1);
                server.send_to(&step3, peer).await.unwrap();

                let (n, _) = loop {
                    let (n, p) = server.recv_from(&mut buf).await.unwrap();
                    if n > 13 + 301 && buf[13 + 4] == 0x04 {
                        break (n, p);
                    }
                };
                let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
                let parsed = crate::command::parse_command(cmd_str).unwrap();
                let alpha_b64 = parsed.params["alpha"].clone();
                let client_omega_b64 = parsed.params["omega"].clone();
                let alpha_bytes = base64::engine::general_purpose::STANDARD
                    .decode(&alpha_b64)
                    .unwrap();
                let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x24u8; 10]);

                let iv_cmd = format!(
                    "clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}"
                );
                let iv_pkt = build_s2c_encrypted_datagram(
                    &mut server_crypt,
                    PacketType::Command,
                    0,
                    0,
                    iv_cmd.as_bytes(),
                    true,
                );
                server.send_to(&iv_pkt, peer).await.unwrap();

                server_crypt.alpha_tmp = alpha_bytes;
                server_crypt
                    .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
                    .unwrap();

                // Wait for encrypted C2S clientinit
                loop {
                    let (n, _) = server.recv_from(&mut buf).await.unwrap();
                    if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                        break;
                    }
                }
                let bad_initserver = build_s2c_encrypted_datagram(
                    &mut server_crypt,
                    PacketType::Command,
                    1,
                    0,
                    b"initserver virtualserver_version=6.0.0 acn=bot",
                    false,
                );
                server.send_to(&bad_initserver, peer).await.unwrap();
            });

            let mut client = Client::new(
                crate::crypto::generate_identity(0),
                addr,
                "bot".to_string(),
                ClientOptions::default(),
            );
            let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
                .await
                .expect("connect timed out");
            server_task.await.unwrap();
            assert!(matches!(res, Err(Error::Handshake(_))));
            assert_eq!(client.status(), ClientStatus::Disconnected);
        }
    }

    #[tokio::test]
    async fn connect_completes_ts6_handshake_parses_capabilities_sha256_uid_and_sends_no_auto_clientupdate() {
        use base64::Engine;

        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let (client_init_tx, client_init_rx) = oneshot::channel::<String>();
        let (extra_cmd_tx, mut extra_cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();

        let server_task = tokio::spawn(async move {
            let server_id = crate::crypto::generate_identity(0);
            let server_omega = server_id.public_key_base64().to_string();
            let mut server_crypt = Crypt::new(server_id);
            let mut buf = [0u8; 2048];

            // Receive Init1 step 0 and reply with step 3 (level=1).
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();

            // Receive Init1 step 4 carrying clientinitiv alpha=... omega=...
            let (n, _) = loop {
                let (n, p) = server.recv_from(&mut buf).await.unwrap();
                if n > 13 + 301 && buf[13 + 4] == 0x04 {
                    break (n, p);
                }
            };
            let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
            let parsed = crate::command::parse_command(cmd_str).unwrap();
            let alpha_b64 = parsed.params["alpha"].clone();
            let client_omega_b64 = parsed.params["omega"].clone();
            let alpha_bytes = base64::engine::general_purpose::STANDARD
                .decode(&alpha_b64)
                .unwrap();
            let beta_bytes = [0x42u8; 10];
            let beta_b64 = base64::engine::general_purpose::STANDARD.encode(beta_bytes);

            // Send dummy-encrypted S2C clientinitiv (pid=0).
            let iv_cmd = format!(
                "clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}"
            );
            let iv_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                iv_cmd.as_bytes(),
                true,
            );
            server.send_to(&iv_pkt, peer).await.unwrap();

            // Complete ECDH on server side to establish identical session keys.
            server_crypt.alpha_tmp = alpha_bytes;
            server_crypt
                .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
                .unwrap();

            // Wait for encrypted C2S clientinit (reassembling fragmented packets if needed).
            let mut client_init_cmd = String::new();
            let mut ack_seq: u16 = 0;
            let mut in_fragment = false;
            loop {
                let (n, _) = server.recv_from(&mut buf).await.unwrap();
                if n < 13 {
                    continue;
                }
                let ptype = buf[12] & 0x0f;
                if ptype != PacketType::Command as u8 {
                    continue;
                }
                let is_fragmented = (buf[12] & crate::transport::PacketFlags::Fragmented) != 0;
                let (pid, chunk) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                let ack_pkt = build_s2c_encrypted_datagram(
                    &mut server_crypt,
                    PacketType::Ack,
                    ack_seq,
                    0,
                    &pid.to_be_bytes(),
                    false,
                );
                ack_seq = ack_seq.wrapping_add(1);
                server.send_to(&ack_pkt, peer).await.unwrap();
                client_init_cmd.push_str(&chunk);
                if !is_fragmented && !in_fragment {
                    break;
                } else if is_fragmented && !in_fragment {
                    in_fragment = true;
                } else if is_fragmented && in_fragment {
                    break;
                }
            }
            let _ = client_init_tx.send(client_init_cmd);

            // Send TS6 initserver (pid=1).
            let initserver = "initserver virtualserver_version=6.0.0-beta3\\s[Build:\\s1750000000] \
                virtualserver_unique_identifier=serverUidTs6= virtualserver_id=1 \
                virtualserver_welcomemessage=Welcome\\sTS6 \
                virtualserver_hostmessage=Notice \
                virtualserver_hostmessage_mode=2 \
                virtualserver_capability_extensions=STREAM_P2P,extra \
                aclid=7 acn=bot";
            let init_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                1,
                0,
                initserver.as_bytes(),
                false,
            );
            server.send_to(&init_pkt, peer).await.unwrap();

            // Observe any further C2S Command packets for 150ms to verify no auto clientupdate.
            let deadline = tokio::time::Instant::now() + Duration::from_millis(150);
            while let Ok(Ok((n, _))) =
                tokio::time::timeout_at(deadline, server.recv_from(&mut buf)).await
            {
                if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                    let (_, cmd) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                    let _ = extra_cmd_tx.send(cmd);
                }
            }
        });

        let identity = crate::crypto::generate_identity(0);
        let expected_sha1_uid = identity.uid(crate::crypto::UidAlgorithm::Sha1);
        let expected_sha256_uid = identity.uid(crate::crypto::UidAlgorithm::Sha256);
        assert_ne!(expected_sha1_uid, expected_sha256_uid);

        let mut client = Client::new(
            identity,
            addr,
            "bot".to_string(),
            ClientOptions {
                server_password: Some("secret".to_string()),
                default_channel_password: Some("chanpass".to_string()),
                ..ClientOptions::default()
            },
        );
        // Before connect: unknown capabilities and SHA-1 fallback UID.
        assert_eq!(client.server_capabilities().family, crate::server_info::ServerFamily::Unknown);
        assert_eq!(client.uid(), expected_sha1_uid);

        // Ensure Client::connect() future is Send (can be spawned on multi-threaded runtime).
        fn assert_send<F: Future + Send>(f: F) -> F {
            f
        }
        tokio::time::timeout(Duration::from_secs(3), assert_send(client.connect()))
            .await
            .expect("connect timed out")
            .expect("TS6 handshake should succeed");

        // wait_connected returns immediately once connect() has resolved.
        client.wait_connected(None).await.unwrap();
        assert_eq!(client.status(), ClientStatus::Connected);
        assert_eq!(client.client_id(), 7);
        assert_eq!(client.session(), 1);

        let caps = client.server_capabilities();
        assert_eq!(caps.family, crate::server_info::ServerFamily::Ts6);
        assert_eq!(caps.major, 6);
        assert_eq!(caps.uid_algorithm, crate::crypto::UidAlgorithm::Sha256);
        assert_eq!(caps.server_id, 1);
        assert_eq!(caps.server_uid, "serverUidTs6=");
        assert_eq!(caps.welcome_message, "Welcome TS6");
        assert_eq!(caps.host_message, "Notice");
        assert_eq!(caps.host_message_mode, 2);
        assert!(caps.has_extension(crate::server_info::STREAM_P2P_EXTENSION));
        assert!(caps.supports_stream_p2p());
        assert_eq!(client.uid(), expected_sha256_uid);

        let sent_init = client_init_rx.await.unwrap();
        let parsed_init = crate::command::parse_command(&sent_init).unwrap();
        assert_eq!(parsed_init.name, "clientinit");
        assert_eq!(
            parsed_init.params.get("client_server_password").map(String::as_str),
            Some(crate::helpers::hash_password("secret").as_str())
        );
        assert_eq!(
            parsed_init
                .params
                .get("client_default_channel_password")
                .map(String::as_str),
            Some(crate::helpers::hash_password("chanpass").as_str())
        );

        server_task.await.unwrap();
        assert_eq!(
            extra_cmd_rx.try_recv().ok(),
            None,
            "client must not auto-send clientupdate after initserver"
        );

        client.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn disconnect_and_stalled_close_wake_pending_commands_with_real_error() {
        let client = Arc::new(Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        ));
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connected;
            inner.crypt.crypto_init_complete = true;
            inner.cmd_track.signal_welcome_complete();
        }
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let sent_tx = sent_tx.clone();
            Box::pin(async move {
                let _ = sent_tx.send(line);
                Ok(())
            })
        });

        let c1 = Arc::clone(&client);
        let pending = tokio::spawn(async move { c1.exec_command_with_response("banlist", 5_000).await });
        let sent_line = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let rc1: i32 = sent_line
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();

        client
            .inner
            .lock()
            .unwrap()
            .handle_connection_closed(Some(Error::ConnectionStalled));

        let err = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .expect("pending command must wake immediately on disconnect")
            .unwrap()
            .expect_err("expected ConnectionStalled error");
        assert!(matches!(err, Error::ConnectionStalled));

        // Re-open command tracker and verify return_code remains strictly monotonic.
        client
            .inner
            .lock()
            .unwrap()
            .cmd_track
            .signal_welcome_complete();
        let c2 = Arc::clone(&client);
        let next_task =
            tokio::spawn(async move { c2.exec_command_with_response("servergrouplist", 5_000).await });
        let sent_line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let rc2: i32 = sent_line2
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();
        assert!(rc2 > rc1, "return_code must stay strictly monotonic after reset");
        client
            .inner
            .lock()
            .unwrap()
            .cmd_track
            .resolve(rc2, None);
        assert!(next_task.await.unwrap().is_ok());
    }
}
