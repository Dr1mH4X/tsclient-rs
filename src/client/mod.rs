//! Client lifecycle & connection management — mirrors `teamspeak-js/src/client/`

pub mod capabilities;
pub(crate) mod command_tracker;
mod commands;
pub(crate) mod connection_info;
pub mod crypto;
pub mod diagnostics;
pub mod discovery;
mod events;
mod handle;
pub(crate) mod handshake;
pub(crate) mod hooks;
mod inbound;
mod reconnect;
#[cfg(test)]
mod tests;
pub(crate) mod throttle;
pub mod trace;
pub mod transport;
pub mod view;

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::Error;
use crate::client::capabilities::{ServerCapabilities, unknown_server_capabilities};
use crate::client::command_tracker::CommandTracker;
use crate::client::crypto::{Crypt, Identity};
use crate::client::discovery::{RESOLVE_BUDGET_MS, Resolver};
use crate::client::hooks::call_hook;
use crate::client::throttle::CommandThrottle;
use crate::client::trace::{
    AttemptFailedInfo, AttemptTrace, ClientTrace, ConnectDoneInfo, ConnectPhase,
    DisconnectDoneInfo, DisconnectStartInfo, HandshakeDoneInfo, SessionEndInfo, SessionStartInfo,
    TracedSession, WelcomeDoneInfo, describe_waiting, redact_init_server_params,
};
use crate::client::transport::{
    Packet, PacketHandler, PacketLoss, PacketSender, PacketType, RoundTrip, TrafficSnapshot,
};
use crate::client::view::{ServerView, ViewStore};
pub use crate::core::types::AbortSignal;
pub use crate::core::types::ClientStatus;
use crate::core::types::*;
use crate::file::classic::transfer::FileTransferTracker;

use crate::client::handshake::ClientInitOptions;

use self::events::{EventHandlers, OrderedEventDispatcher, VoiceDropTracker};
pub use self::events::{EventIterator, Unsubscribe};
use self::handle::ClientHandle as InnerClientHandle;
#[cfg(feature = "stream")]
pub(crate) use self::handle::ClientHandle;
#[cfg(any(feature = "open-protocol", feature = "stream"))]
pub(crate) use self::handle::ClientWeak;
use self::reconnect::{ConnectContext, WeakConnectContext};

/// How long `disconnect()` waits for the server to acknowledge `clientdisconnect`.
const DISCONNECT_TIMEOUT_MS: u64 = 1_000;

// ---- ClientInner (all private mutable state) ------------------------------------

pub(crate) struct ClientInner {
    pub(crate) crypt: Crypt,
    pub(crate) logger: Arc<dyn Logger>,
    /// Initial nickname for the connect request (unchanged on reconnect).
    pub(crate) requested_nickname: String,
    /// Nickname in effect for this session (syncs with server renames via local enter / update).
    pub(crate) nickname: String,
    pub(crate) clid: i32,
    pub(crate) identity: Identity,
    pub(crate) addr: String,
    /// Resolved server host of the active connection (populated on connect).
    pub(crate) connected_host: Option<String>,
    pub(crate) client_init_options: ClientInitOptions,
    pub(crate) client_version_validation: Result<(), Error>,
    pub(crate) socket_factory: Option<crate::client::transport::SocketFactory>,
    pub(crate) status: ClientStatus,
    pub(crate) connection_epoch: u64,
    pub(crate) session_count: u64,
    pub(crate) capabilities: ServerCapabilities,
    pub(crate) reconnect_options: Option<ReconnectOptions>,
    pub(crate) trace: Option<ClientTrace>,
    pub(crate) attempt_trace: Option<AttemptTrace>,
    pub(crate) traced_session: Option<TracedSession>,
    /// Set by explicit `disconnect()` or `Drop` to prevent any reconnect loop from continuing.
    pub(crate) stopped: bool,
    /// Monotonic counter incremented on every `disconnect()` call so a waiting `connect()` notices.
    pub(crate) disconnect_seq: u64,
    /// Active goodbye / teardown watch receiver shared by concurrent `disconnect()` and waiting `connect()`.
    pub(crate) leaving: Option<watch::Receiver<bool>>,
    /// Fired when our own `notifyclientleftview` arrives during `disconnect()`.
    pub(crate) goodbye_answered: Option<oneshot::Sender<()>>,
    /// True while a background reconnect loop is active.
    pub(crate) reconnecting: bool,
    /// True while the connection attempt in progress was initiated by the reconnect loop.
    pub(crate) current_attempt_is_reconnect: bool,
    /// 1-based attempt number currently executed by the reconnect loop (`0` outside a loop).
    pub(crate) loop_attempt: u32,
    /// Cached `(attempt, error_key, retry, panicked)` decision so `should_retry` is called once per failure.
    pub(crate) cached_retry_answer: Option<(u32, String, bool, bool)>,
    /// Drop cause captured if a reconnect attempt connected and dropped before the loop resumed.
    pub(crate) last_drop: Option<Error>,
    pub(crate) reconnect_cancel_tx: Option<watch::Sender<bool>>,
    pub(crate) reconnect_task: Option<tokio::task::JoinHandle<()>>,
    connect_ctx: Option<WeakConnectContext>,
    pub(crate) cmd_track: CommandTracker,
    own_permissions: HashMap<u32, i32>,
    pub(crate) ft_track: FileTransferTracker,
    pub(crate) view: Arc<RwLock<ViewStore>>,
    server_properties: Option<HashMap<String, String>>,
    pub(crate) connected_wakers: Vec<(u64, oneshot::Sender<Result<(), Error>>)>,
    pending_connected_wakers: Vec<oneshot::Sender<Result<(), Error>>>,
    pending_trace_hooks: Vec<Box<dyn FnOnce() + Send>>,
    attempt_abort: Option<AbortSignal>,
    pub(crate) session_down: AbortSignal,
    pub(crate) last_disconnect_error: Option<Error>,
    pub(crate) final_line_sender: Option<LineSender>,
    next_waker_id: u64,
    event_handlers: EventHandlers,
    ordered_events: OrderedEventDispatcher,
    voice_drop_tracker: VoiceDropTracker,
    pending_disconnect_done: Option<watch::Receiver<bool>>,
    defer_events: bool,
    deferred_events: Vec<(Event, Option<watch::Sender<bool>>)>,
    pub(crate) cmd_middlewares: Vec<Box<dyn CommandMiddleware>>,
    pub(crate) event_middlewares: Vec<Box<dyn EventMiddleware>>,
    pub(crate) packet_rx: mpsc::UnboundedReceiver<Packet>,
    pub(crate) close_rx: mpsc::UnboundedReceiver<Option<Error>>,
    pub(crate) close_tx: mpsc::UnboundedSender<Option<Error>>,
    self_weak: Weak<Mutex<ClientInner>>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    #[cfg(test)]
    pub(crate) mock_transport: bool,
}

impl ClientInner {
    fn new(
        crypt: Crypt,
        logger: Arc<dyn Logger>,
        nickname: String,
        identity: Identity,
        addr: String,
        client_init_options: ClientInitOptions,
        client_version_validation: Result<(), Error>,
        socket_factory: Option<crate::client::transport::SocketFactory>,
        reconnect_options: Option<ReconnectOptions>,
        trace: Option<ClientTrace>,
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
            connected_host: None,
            client_init_options,
            client_version_validation,
            socket_factory,
            status: ClientStatus::Disconnected,
            connection_epoch: 0,
            session_count: 0,
            capabilities: unknown_server_capabilities(),
            reconnect_options,
            trace,
            attempt_trace: None,
            traced_session: None,
            stopped: false,
            disconnect_seq: 0,
            leaving: None,
            goodbye_answered: None,
            reconnecting: false,
            current_attempt_is_reconnect: false,
            loop_attempt: 0,
            cached_retry_answer: None,
            last_drop: None,
            reconnect_cancel_tx: None,
            reconnect_task: None,
            connect_ctx: None,
            cmd_track: CommandTracker::new(),
            own_permissions: HashMap::new(),
            ft_track: FileTransferTracker::new(),
            view,
            server_properties: None,
            connected_wakers: Vec::new(),
            pending_connected_wakers: Vec::new(),
            pending_trace_hooks: Vec::new(),
            attempt_abort: None,
            session_down: AbortSignal::new(),
            last_disconnect_error: None,
            final_line_sender: None,
            next_waker_id: 0,
            event_handlers: EventHandlers::new(),
            ordered_events: OrderedEventDispatcher::new(),
            voice_drop_tracker: VoiceDropTracker::new(),
            pending_disconnect_done: None,
            defer_events: false,
            deferred_events: Vec::new(),
            cmd_middlewares,
            event_middlewares,
            packet_rx,
            close_rx,
            close_tx,
            self_weak,
            throttle,
            final_cmd_handler,
            #[cfg(test)]
            mock_transport: false,
        }
    }

    pub(crate) fn can_send(&self, handler: &Arc<Mutex<PacketHandler>>, internal: bool) -> bool {
        #[cfg(test)]
        if self.mock_transport {
            return true;
        }
        let is_open = handler.lock().is_open();
        is_open && (internal || self.status == ClientStatus::Connected)
    }

    pub(crate) fn queue_trace_hook(&mut self, hook: impl FnOnce() + Send + 'static) {
        self.pending_trace_hooks.push(Box::new(hook));
    }

    /// Run all queued trace hooks outside `ClientInner`'s mutex, then wake any resolved
    /// `connected_wakers` so `session_start` always finishes before `connect()` resolves.
    pub(crate) fn flush_trace_hooks_and_wakers(inner: &Arc<Mutex<ClientInner>>) {
        loop {
            let (hooks, wakers) = {
                let mut guard = inner.lock();
                let hooks = std::mem::take(&mut guard.pending_trace_hooks);
                let wakers = std::mem::take(&mut guard.pending_connected_wakers);
                if hooks.is_empty() && wakers.is_empty() {
                    break;
                }
                (hooks, wakers)
            };
            for hook in hooks {
                hook();
            }
            for waker in wakers {
                let _ = waker.send(Ok(()));
            }
        }
    }

    pub(crate) fn mark_connect_done(&mut self, local_addr: String) {
        let Some(ref mut trace) = self.attempt_trace else {
            return;
        };
        if trace.phase != ConnectPhase::Open {
            return;
        }
        trace.phase = ConnectPhase::Handshake;
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let target = trace.target.clone();
        let duration_ms = trace.connect_elapsed_ms();
        let hook = self.trace.as_ref().and_then(|t| t.connect_done.clone());
        if hook.is_some() {
            self.queue_trace_hook(move || {
                call_hook(hook.as_ref(), || ConnectDoneInfo {
                    attempt,
                    reconnect,
                    target,
                    local_addr,
                    duration_ms,
                });
            });
        }
    }

    pub(crate) fn mark_handshake_done(&mut self, server_public_key: &str, resends: u64) {
        let Some(ref mut trace) = self.attempt_trace else {
            return;
        };
        if trace.phase != ConnectPhase::Handshake {
            return;
        }
        trace.phase = ConnectPhase::Join;
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let duration_ms = trace.connect_elapsed_ms();
        let puzzle = crate::client::handshake::puzzle_of(&self.crypt);
        let pubkey = server_public_key.to_string();
        let hook = self.trace.as_ref().and_then(|t| t.handshake_done.clone());
        if hook.is_some() {
            self.queue_trace_hook(move || {
                call_hook(hook.as_ref(), || HandshakeDoneInfo {
                    attempt,
                    reconnect,
                    duration_ms,
                    puzzle_level: puzzle.level,
                    puzzle_duration_ms: puzzle.duration_ms,
                    resends,
                    server_public_key: pubkey,
                });
            });
        }
    }

    pub(crate) fn mark_connected(&mut self) {
        self.mark_connected_with_params(&HashMap::new());
    }

    pub(crate) fn mark_connected_with_params(&mut self, init_server: &HashMap<String, String>) {
        if self.status == ClientStatus::Connected {
            return;
        }
        let reconnected = self.current_attempt_is_reconnect;
        self.current_attempt_is_reconnect = false;
        self.status = ClientStatus::Connected;
        self.session_count = self.session_count.wrapping_add(1);
        if !self.client_init_options.privilege_key.is_empty() {
            self.client_init_options.privilege_key.clear();
        }
        if let Some(ref mut trace) = self.attempt_trace {
            trace.session_started = true;
            let attempt = trace.attempt;
            let reconnect = trace.reconnect;
            let duration_ms = trace.connect_elapsed_ms();
            let client_id = self.clid;
            let nickname = init_server
                .get("acn")
                .cloned()
                .unwrap_or_else(|| self.requested_nickname.clone());
            let talk_power = init_server
                .get("client_talk_power")
                .and_then(|s| s.parse::<i32>().ok())
                .unwrap_or(0);
            let capabilities = self.capabilities.clone();
            let redacted = redact_init_server_params(init_server);
            self.traced_session = Some(TracedSession {
                client_id,
                started_at: Instant::now(),
                attempt,
                reconnect,
            });
            let hook = self.trace.as_ref().and_then(|t| t.session_start.clone());
            if hook.is_some() {
                self.queue_trace_hook(move || {
                    call_hook(hook.as_ref(), || SessionStartInfo {
                        attempt,
                        reconnect,
                        client_id,
                        nickname,
                        talk_power,
                        init_server: redacted,
                        capabilities,
                        duration_ms,
                    });
                });
            }
        }
        // Queue wakers after `session_start` so `flush_trace_hooks_and_wakers` runs `session_start`
        // outside the mutex BEFORE resolving `connect()`.
        if self.defer_events {
            for (_, waker) in self.connected_wakers.drain(..) {
                self.pending_connected_wakers.push(waker);
            }
        } else {
            // Direct synchronous test calls without `defer_events`: resolve immediately.
            for (_, waker) in self.connected_wakers.drain(..) {
                let _ = waker.send(Ok(()));
            }
        }

        self.emit_connected(ConnectedEvent { reconnected });
    }

    pub(crate) fn mark_welcome_done(&mut self) {
        if self.status != ClientStatus::Connected {
            return;
        }
        let Some(ref mut trace) = self.attempt_trace else {
            return;
        };
        if !trace.session_started || trace.welcome_done {
            return;
        }
        trace.welcome_done = true;
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let channels = trace.channels;
        let duration_ms = trace.connect_elapsed_ms();
        let (channel_id, clients) = {
            let view = self.view.read();
            let cid = view.self_client().map(|c| c.channel_id).unwrap_or(0);
            let count = view.clients().len();
            (cid, count)
        };
        let hook = self.trace.as_ref().and_then(|t| t.welcome_done.clone());
        if hook.is_some() {
            self.queue_trace_hook(move || {
                call_hook(hook.as_ref(), || WelcomeDoneInfo {
                    attempt,
                    reconnect,
                    channel_id,
                    channels,
                    clients,
                    duration_ms,
                });
            });
        }
    }

    pub(crate) fn emit_attempt_failed(&mut self, error: &Error, client_ek_pending: bool) {
        let Some(ref mut trace) = self.attempt_trace else {
            return;
        };
        if trace.session_started || trace.failed_emitted {
            return;
        }
        trace.failed_emitted = true;
        let waiting_for = describe_waiting(trace, client_ek_pending);
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let phase = trace.phase;
        let target = trace.target.clone();
        let duration_ms = trace.started_at.elapsed().as_secs_f64() * 1000.0;
        let err_clone = error.clone();
        self.logger.info(
            &format!("connection attempt ended ({phase}, waiting for {waiting_for}): {error}"),
            &[],
        );
        let hook = self.trace.as_ref().and_then(|t| t.attempt_failed.clone());
        if hook.is_some() {
            self.queue_trace_hook(move || {
                call_hook(hook.as_ref(), || AttemptFailedInfo {
                    attempt,
                    reconnect,
                    phase,
                    error: err_clone,
                    target,
                    waiting_for,
                    duration_ms,
                });
            });
        }
    }

    pub(crate) fn end_session_trace(&mut self, error: Option<Error>) {
        let logger = Arc::clone(&self.logger);
        self.voice_drop_tracker.flush(logger.as_ref());
        let Some(session) = self.traced_session.take() else {
            return;
        };
        let duration_ms = session.started_at.elapsed().as_secs_f64() * 1000.0;
        let hook = self.trace.as_ref().and_then(|t| t.session_end.clone());
        if hook.is_some() {
            self.queue_trace_hook(move || {
                call_hook(hook.as_ref(), || SessionEndInfo {
                    attempt: session.attempt,
                    reconnect: session.reconnect,
                    client_id: session.client_id,
                    error,
                    duration_ms,
                });
            });
        }
    }

    pub(super) fn reset_session_metadata(&mut self) {
        self.connected_host = None;
        self.server_properties = None;
        if !self.own_permissions.is_empty() {
            self.own_permissions.clear();
            self.dispatch_event(Event::OwnPermissionsChanged);
        }
    }

    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.server_properties
            .as_ref()
            .map(crate::client::capabilities::build_server_info)
    }

    pub(crate) fn seed_server_info(&mut self, params: &HashMap<String, String>) {
        self.view.write().seed_server(params);
        let props = crate::client::capabilities::extract_server_properties(params, true);
        let info = crate::client::capabilities::build_server_info(&props);
        self.server_properties = Some(props);
        self.dispatch_event(Event::ServerInfoUpdated(Box::new(info)));
    }

    fn update_server_info(
        &mut self,
        params: &HashMap<String, String>,
        include_counters: bool,
    ) -> Option<ServerInfo> {
        if include_counters {
            self.view.write().patch_server(params);
        } else {
            self.view.write().merge_server(params);
        }
        if self.server_properties.is_none() && self.status == ClientStatus::Disconnected {
            return None;
        }
        let target = self.server_properties.get_or_insert_with(HashMap::new);
        if crate::client::capabilities::merge_server_properties(target, params, include_counters) {
            Some(crate::client::capabilities::build_server_info(target))
        } else {
            None
        }
    }

    fn merge_server_info(&mut self, params: &HashMap<String, String>, include_counters: bool) {
        if let Some(info) = self.update_server_info(params, include_counters) {
            self.dispatch_event(Event::ServerInfoUpdated(Box::new(info)));
        }
    }

    pub(super) fn register_connected_waker(
        &mut self,
    ) -> (u64, oneshot::Receiver<Result<(), Error>>) {
        let id = self.next_waker_id;
        self.next_waker_id += 1;
        let (tx, rx) = oneshot::channel();
        self.connected_wakers.push((id, tx));
        (id, rx)
    }
}

pub(super) struct ConnectAttemptGuard {
    pub(super) inner: Arc<Mutex<ClientInner>>,
    pub(super) final_event_handler: Arc<Mutex<EventHandler>>,
    pub(super) sender: PacketSender,
    pub(super) waker_id: u64,
    pub(super) armed: bool,
}

impl ConnectAttemptGuard {
    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectAttemptGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let need_flush = {
            let mut inner = self.inner.lock();
            inner
                .connected_wakers
                .retain(|(id, _)| *id != self.waker_id);
            if inner.status == ClientStatus::Connecting {
                inner.defer_events = true;
                inner.fail_connection(Error::NotConnected, Some(&self.sender));
                true
            } else {
                false
            }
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
        self.view.write().remove_waiter(self.id);
    }
}

// ---- Client --------------------------------------------------------------------

pub struct Client {
    pub(crate) handler: Arc<Mutex<PacketHandler>>,
    pub logger: Arc<dyn Logger>,
    pub nickname: String,
    addr: String,
    resolver: Arc<dyn AddrResolver>,
    #[cfg(test)]
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    final_typed_cmd_handler: TypedCommandHandler,
    final_line_sender: LineSender,
    final_event_handler: Arc<Mutex<EventHandler>>,
    view: Arc<RwLock<ViewStore>>,
    inner: Arc<Mutex<ClientInner>>,
    handle: InnerClientHandle,
    _bg_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl Client {
    /// Construct a `Client` and validate options eagerly (`client_version` and `reconnect`),
    /// matching `teamspeak-js`'s `new Client(...)` constructor.
    pub fn try_new(
        identity: Identity,
        addr: String,
        nickname: String,
        options: ClientOptions,
    ) -> Result<Self, Error> {
        if let Some(ref cv) = options.client_version {
            crate::client::handshake::validate_client_version(cv)?;
        }
        if let Some(ref reconnect) = options.reconnect {
            crate::core::reconnect::validate_reconnect_options(reconnect)?;
        }
        Ok(Self::new(identity, addr, nickname, options))
    }

    pub fn new(identity: Identity, addr: String, nickname: String, options: ClientOptions) -> Self {
        let client_version_validation = match &options.client_version {
            Some(cv) => crate::client::handshake::validate_client_version(cv),
            None => Ok(()),
        };
        let socket_factory = options.socket_factory.clone();
        let trace = options.trace.clone();
        let client_init_options = ClientInitOptions::from(&options);
        let reconnect_options = options.reconnect;
        let logger: Arc<dyn Logger> = options.logger;
        let resolver: Arc<dyn AddrResolver> = match options.resolver {
            Some(r) => Arc::from(r),
            None => Arc::new(
                Resolver::with_options(crate::client::discovery::ResolverOptions {
                    nickname_lookup: options.nickname_lookup,
                    ..crate::client::discovery::ResolverOptions::default()
                })
                .unwrap_or_else(|_| Resolver::new()),
            ),
        };
        let cmd_middlewares = options.command_middleware;
        let typed_cmd_middlewares = options.typed_command_middleware;
        let line_middlewares = options.line_middleware;
        let event_middlewares = options.event_middleware;

        let crypt = Crypt::new(identity.clone());
        let handler = Arc::new(Mutex::new(PacketHandler::new(
            crypt.clone(),
            Arc::clone(&logger),
        )));
        let packet_sender = handler.lock().create_packet_sender();

        let final_cmd_handler = Arc::new(Mutex::new(Self::build_cmd_handler_simple(
            &cmd_middlewares,
            &packet_sender,
        )));
        let throttle = Arc::new(tokio::sync::Mutex::new(CommandThrottle::new()));
        let view = Arc::new(RwLock::new(ViewStore::default()));
        let bg_task = Arc::new(Mutex::new(None));

        let (close_tx, _close_rx_dummy) = mpsc::unbounded_channel();
        let inner = Arc::new_cyclic(|weak| {
            Mutex::new(ClientInner::new(
                crypt,
                Arc::clone(&logger),
                nickname.clone(),
                identity,
                addr.clone(),
                client_init_options,
                client_version_validation,
                socket_factory,
                reconnect_options,
                trace,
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
            &inner.lock().event_middlewares,
            Arc::downgrade(&inner),
        )));

        let handle =
            InnerClientHandle::new(Arc::clone(&inner), Arc::clone(&handler), Arc::clone(&view));

        let final_line_sender = Self::build_line_sender_chain(
            &line_middlewares,
            Arc::downgrade(&inner),
            Arc::clone(&handler),
            Arc::clone(&throttle),
            Arc::clone(&final_cmd_handler),
            Arc::clone(&logger),
        );
        let final_typed_cmd_handler = Self::build_typed_cmd_handler_chain(
            &typed_cmd_middlewares,
            Arc::clone(&final_line_sender),
        );

        let ctx = ConnectContext {
            inner: Arc::clone(&inner),
            handler: Arc::clone(&handler),
            logger: Arc::clone(&logger),
            resolver: Arc::clone(&resolver),
            final_cmd_handler: Arc::clone(&final_cmd_handler),
            final_event_handler: Arc::clone(&final_event_handler),
            bg_task: Arc::clone(&bg_task),
        };
        {
            let mut guard = inner.lock();
            guard.connect_ctx = Some(WeakConnectContext::from_context(&ctx));
            guard.final_line_sender = Some(Arc::clone(&final_line_sender));
        }

        Self {
            handler,
            logger,
            nickname,
            addr,
            resolver,
            #[cfg(test)]
            throttle,
            final_cmd_handler,
            final_typed_cmd_handler,
            final_line_sender,
            final_event_handler,
            view,
            inner,
            handle,
            _bg_task: bg_task,
        }
    }

    // ---- Status & view --------------------------------------------------------

    pub fn status(&self) -> ClientStatus {
        self.handle.status()
    }

    pub fn client_id(&self) -> i32 {
        self.handle.client_id()
    }

    /// Monotonic count of completed connection sessions (starts at 0 before first connect).
    /// Matches `VoiceData.session` so jitter buffers can isolate streams across reconnects.
    pub fn session(&self) -> u64 {
        self.inner.lock().session_count
    }

    /// Structured server capabilities learned from `initserver`.
    /// Before connecting, `family` is `ServerFamily::Unknown` and `uid_algorithm` is `UidAlgorithm::Sha1`.
    pub fn server_capabilities(&self) -> ServerCapabilities {
        self.inner.lock().capabilities.clone()
    }

    /// This client's own `client_unique_identifier` computed with the connected server's UID hash
    /// (SHA-1 on TS3, SHA-256 on TS6).
    pub fn uid(&self) -> String {
        let inner = self.inner.lock();
        inner.identity.uid(inner.capabilities.uid_algorithm)
    }

    /// Raw server address passed to [`Client::new`], before resolution.
    pub fn address(&self) -> &str {
        &self.addr
    }

    /// Resolved server host of the active connection (without port or IPv6 brackets),
    /// or `None` when not connected.
    pub fn remote_host(&self) -> Option<String> {
        let inner = self.inner.lock();
        if inner.status == ClientStatus::Connected {
            inner.connected_host.clone()
        } else {
            None
        }
    }

    /// Current effective nickname, including server-side renames.
    pub fn current_nickname(&self) -> String {
        self.inner.lock().nickname.clone()
    }

    pub fn channel_id(&self) -> u64 {
        self.handle.channel_id()
    }

    /// Read-only view handle mirroring `teamspeak-js` `client.view` (`ServerView`).
    pub fn view(&self) -> ServerView {
        ServerView::new(Arc::clone(&self.view))
    }

    /// Current view lifecycle state (Empty / Loading / Live / Stale).
    pub fn view_status(&self) -> ViewStatus {
        self.handle.view_status()
    }

    /// Monotonic view revision (never resets across reconnects).
    pub fn view_revision(&self) -> u64 {
        self.view.read().revision()
    }

    /// Channels in server preorder.
    pub fn channels(&self) -> Vec<ChannelInfo> {
        self.view.read().channels()
    }

    /// Look up one channel by id.
    pub fn channel(&self, id: u64) -> Option<ChannelInfo> {
        self.view.read().channel(id)
    }

    /// Direct children of `parent_id` (`0` for top-level), in server sibling order.
    pub fn children(&self, parent_id: u64) -> Vec<ChannelInfo> {
        self.view.read().children(parent_id)
    }

    /// Path from the root to `id` (root first, target last); empty for an unknown channel.
    pub fn channel_path(&self, id: u64) -> Vec<ChannelInfo> {
        self.view.read().path(id)
    }

    /// All known online clients in the view roster, sorted by `id`.
    pub fn clients(&self) -> Vec<ClientInfo> {
        self.handle.clients()
    }

    /// Roster entry for `clid`.
    pub fn client(&self, id: i32) -> Option<ClientInfo> {
        self.handle.client(id)
    }

    /// All known online clients in a channel, sorted by `id`.
    pub fn clients_in(&self, channel_id: u64) -> Vec<ClientInfo> {
        self.view.read().clients_in(channel_id)
    }

    /// This client's roster entry.
    pub fn self_client(&self) -> Option<ClientInfo> {
        self.view.read().self_client()
    }

    /// Server group definitions pushed by the server, in server row order.
    pub fn server_groups(&self) -> Vec<ServerGroup> {
        self.handle.server_groups()
    }

    /// One server group definition by `sgid`.
    pub fn server_group(&self, id: u64) -> Option<ServerGroup> {
        self.handle.server_group(id)
    }

    /// Channel group definitions pushed by the server, in server row order.
    pub fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.handle.channel_groups()
    }

    /// One channel group definition by `cgid`.
    pub fn channel_group(&self, id: u64) -> Option<ChannelGroup> {
        self.handle.channel_group(id)
    }

    /// Whether both server and channel group lists arrived for this connection (cleared on reconnect, kept across a `Stale` disconnect).
    pub fn groups_loaded(&self) -> bool {
        self.handle.groups_loaded()
    }

    /// Cached virtual server snapshot; `None` when disconnected or before `initserver`.
    pub fn server_info(&self) -> Option<ServerInfo> {
        self.handle.server_info()
    }

    /// Effective local permissions most recently pushed by the server; `None` when unreported or revoked.
    pub fn permission_value(&self, permission_id: u32) -> Option<i32> {
        self.inner
            .lock()
            .own_permissions
            .get(&permission_id)
            .copied()
    }

    /// Snapshot of all effective local permissions most recently pushed by the server.
    pub fn own_permissions(&self) -> HashMap<u32, i32> {
        self.inner.lock().own_permissions.clone()
    }

    /// Clear cached effective local permissions and emit [`Event::OwnPermissionsChanged`] if non-empty.
    pub fn clear_own_permissions(&self) {
        let sync_delivery = {
            let mut inner = self.inner.lock();
            if inner.own_permissions.is_empty() {
                None
            } else {
                inner.own_permissions.clear();
                if inner.defer_events {
                    inner
                        .deferred_events
                        .push((Event::OwnPermissionsChanged, None));
                    None
                } else {
                    inner.deliver_event(Event::OwnPermissionsChanged)
                }
            }
        };
        self::events::invoke_sync_delivery(sync_delivery);
    }

    /// What this connection has carried so far, per direction and class.
    pub fn traffic_snapshot(&self) -> TrafficSnapshot {
        self.handler.lock().traffic_snapshot()
    }

    /// The keepalive round-trip time, or `None` when not connected or before the first pong.
    pub fn round_trip(&self) -> Option<RoundTrip> {
        if self.inner.lock().status != ClientStatus::Connected {
            return None;
        }
        self.handler.lock().round_trip()
    }

    /// Estimated server-to-client packet loss fractions (`0.0..=1.0`) over the
    /// trailing 60-second window, or `None` until S2C sequence samples arrive.
    pub fn packet_loss(&self) -> Option<PacketLoss> {
        self.handler.lock().packet_loss()
    }

    // ---- Connection -----------------------------------------------------------

    pub async fn connect(&mut self) -> Result<(), Error> {
        self.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    }

    /// Connect with an optional [`AbortSignal`] that cancels the attempt if aborted
    /// (mirrors JS `client.connect({ signal })`).
    pub async fn connect_with_signal(&mut self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        self.connect_context()
            .connect_once(false, 1, None, None, signal)
            .await
    }

    pub async fn disconnect(&self) -> Result<(), Error> {
        self.disconnect_with_options(DisconnectOptions::default())
            .await
    }

    /// Disconnect from the server with an optional custom reason message and abort signal
    /// (mirrors JS `client.disconnect({ reasonMessage, signal })`).
    ///
    /// Sends `clientdisconnect reasonid=8 reasonmsg=<reason>` directly on the transport
    /// (bypassing throttle and middleware), waits up to 1s or until own `notifyclientleftview`
    /// arrives (or `signal` aborts), and resolves once `Disconnected` listeners finish.
    pub async fn disconnect_with_options(&self, options: DisconnectOptions) -> Result<(), Error> {
        let (
            holds_session,
            was_active,
            existing_leaving,
            leaving_tx,
            goodbye_rx,
            reconnect_task,
            pending_done_rx,
            trace,
            deferred_connect_wakers,
        ) = {
            let mut inner = self.inner.lock();
            inner.stopped = true;
            inner.disconnect_seq = inner.disconnect_seq.wrapping_add(1);
            if let Some(ref attempt_abort) = inner.attempt_abort {
                attempt_abort.abort_with_reason("not connected");
            }
            inner.session_down.abort_with_reason("not connected");
            if let Some(cancel_tx) = inner.reconnect_cancel_tx.take() {
                let _ = cancel_tx.send(true);
            }
            let reconnect_task = inner.reconnect_task.take();

            if let Some(existing) = inner.leaving.clone() {
                (
                    false,
                    false,
                    Some(existing),
                    None,
                    None,
                    reconnect_task,
                    None,
                    None,
                    Vec::new(),
                )
            } else {
                let was_active = inner.status != ClientStatus::Disconnected;
                let holds_session = inner.status == ClientStatus::Connected
                    || (inner.status == ClientStatus::Connecting
                        && inner.crypt.crypto_init_complete);
                if was_active {
                    let was_connecting = inner.status == ClientStatus::Connecting;
                    inner.status = ClientStatus::Disconnected;
                    inner.current_attempt_is_reconnect = false;
                    inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
                    if was_connecting {
                        let client_ek_pending = self.handler.lock().client_ek_pending();
                        inner.emit_attempt_failed(&Error::NotConnected, client_ek_pending);
                    }
                    // Defer waking `connect()` until goodbye, socket close, and `Disconnected`
                    // listeners finish, so `connect_once()` never closes the socket mid-goodbye.
                    let deferred_connect_wakers: Vec<oneshot::Sender<Result<(), Error>>> =
                        inner.connected_wakers.drain(..).map(|(_, w)| w).collect();
                    let (leaving_tx, leaving_rx) = watch::channel(false);
                    inner.leaving = Some(leaving_rx);
                    let goodbye_rx = if holds_session {
                        let (tx, rx) = oneshot::channel();
                        inner.goodbye_answered = Some(tx);
                        Some(rx)
                    } else {
                        None
                    };
                    let trace = inner.trace.clone();
                    (
                        holds_session,
                        true,
                        None,
                        Some(leaving_tx),
                        goodbye_rx,
                        reconnect_task,
                        None,
                        trace,
                        deferred_connect_wakers,
                    )
                } else {
                    let pending_done_rx = inner.pending_disconnect_done.clone();
                    (
                        false,
                        false,
                        None,
                        None,
                        None,
                        reconnect_task,
                        pending_done_rx,
                        None,
                        Vec::new(),
                    )
                }
            }
        };

        if let Some(mut rx) = existing_leaving {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            if let Some(task) = reconnect_task {
                let _ = task.await;
            }
            return Ok(());
        }

        if !was_active {
            if let Some(task) = reconnect_task {
                let _ = task.await;
            }
            if let Some(mut rx) = pending_done_rx {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            }
            return Ok(());
        }

        struct LeavingGuard {
            inner: Arc<Mutex<ClientInner>>,
            tx: Option<watch::Sender<bool>>,
            deferred_wakers: Vec<oneshot::Sender<Result<(), Error>>>,
        }
        impl Drop for LeavingGuard {
            fn drop(&mut self) {
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(true);
                }
                {
                    let mut inner = self.inner.lock();
                    inner.leaving = None;
                    inner.goodbye_answered = None;
                }
                for waker in self.deferred_wakers.drain(..) {
                    let _ = waker.send(Err(Error::NotConnected));
                }
            }
        }
        let leaving_guard = LeavingGuard {
            inner: Arc::clone(&self.inner),
            tx: leaving_tx,
            deferred_wakers: deferred_connect_wakers,
        };

        ClientInner::flush_trace_hooks_and_wakers(&self.inner);

        self.logger.info("disconnecting from server", &[]);

        if holds_session {
            let reason_msg = options.reason_message.as_deref().unwrap_or("Shutdown");
            let reason_id = (Reason::Disconnect as i32).to_string();
            let line = crate::core::command::build_command_ordered(
                "clientdisconnect",
                &[("reasonid", &reason_id), ("reasonmsg", reason_msg)],
            );

            call_hook(
                trace.as_ref().and_then(|t| t.disconnect_start.as_ref()),
                || DisconnectStartInfo {},
            );
            let goodbye_started = Instant::now();

            let can_send_goodbye = !options.signal.as_ref().is_some_and(AbortSignal::is_aborted)
                && self.inner.lock().can_send(&self.handler, true);
            let acknowledged = if !can_send_goodbye {
                false
            } else {
                let (rc, mut cmd_rx) = self.inner.lock().cmd_track.register_command(&line);
                let line_with_rc = crate::client::command_tracker::append_return_code(&line, rc);
                // Bypass throttle and line/command middleware so the goodbye goes out immediately.
                self.handler
                    .lock()
                    .send_packet(PacketType::Command, line_with_rc.into_bytes(), 0);

                let sleep = tokio::time::sleep(Duration::from_millis(DISCONNECT_TIMEOUT_MS));
                let ack = match (goodbye_rx, options.signal.as_ref()) {
                    (Some(mut left_rx), Some(sig)) => {
                        tokio::select! {
                            biased;
                            _ = sig.wait_for_abort() => false,
                            res = &mut left_rx => res.is_ok(),
                            res = &mut cmd_rx => res.is_ok_and(|r| r.err.is_none()),
                            _ = sleep => false,
                        }
                    }
                    (Some(mut left_rx), None) => {
                        tokio::select! {
                            biased;
                            res = &mut left_rx => res.is_ok(),
                            res = &mut cmd_rx => res.is_ok_and(|r| r.err.is_none()),
                            _ = sleep => false,
                        }
                    }
                    (None, Some(sig)) => {
                        tokio::select! {
                            biased;
                            _ = sig.wait_for_abort() => false,
                            res = &mut cmd_rx => res.is_ok_and(|r| r.err.is_none()),
                            _ = sleep => false,
                        }
                    }
                    (None, None) => {
                        tokio::select! {
                            res = &mut cmd_rx => res.is_ok_and(|r| r.err.is_none()),
                            _ = sleep => false,
                        }
                    }
                };
                self.inner.lock().cmd_track.unregister(rc);
                ack
            };

            self.inner.lock().goodbye_answered = None;
            let duration_ms = goodbye_started.elapsed().as_secs_f64() * 1000.0;
            call_hook(
                trace.as_ref().and_then(|t| t.disconnect_done.as_ref()),
                || DisconnectDoneInfo {
                    acknowledged,
                    duration_ms,
                },
            );
        }

        self.handler.lock().close();
        {
            let (dummy_close_tx, _) = mpsc::unbounded_channel();
            self.inner.lock().close_tx = dummy_close_tx;
        }
        let handler_handle = self.handler.lock().take_handle();
        if let Some(h) = handler_handle {
            let _ = h.await;
        }

        let bg_handle = self._bg_task.lock().take();
        if let Some(handle) = bg_handle {
            let _ = handle.await;
        }

        if let Some(task) = reconnect_task {
            let _ = task.await;
        }

        // Transition view to Stale and emit session_end / Disconnected AFTER the socket and
        // inbound loop have stopped so no late `notifyclientleftview` mutates the Stale view.
        let done_rx = {
            let mut inner = self.inner.lock();
            inner.defer_events = true;
            inner.view.write().end(None);
            inner.announce_view_changed();
            inner.reset_session_metadata();
            inner.cmd_track.reset(Error::NotConnected);
            inner.end_session_trace(None);
            inner.emit_disconnected(DisconnectedEvent {
                error: None,
                will_reconnect: false,
            })
        };
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
        if let Some(mut rx) = done_rx {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
        drop(leaving_guard);

        Ok(())
    }

    pub async fn wait_connected(&self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        let (mut rx, _guard) = {
            let mut inner = self.inner.lock();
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

    /// Wait for the welcome stream to finish and the view to reach `ViewStatus::Live` (JS `view.whenReady`).
    /// In `Stale`, returns the disconnect reason; in `Empty` / `Loading`, waits until ready, disconnected, or the signal cancels.
    pub async fn wait_view_ready(&self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }
        let (mut rx, _guard) = {
            let mut view = self.view.write();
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
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    )),
                    r = &mut rx => r.unwrap_or(Err(Error::NotConnected)),
                }
            }
            None => rx.await.unwrap_or(Err(Error::NotConnected)),
        }
    }

    // ---- Internal (package-visible) -------------------------------------------

    /// Called by handshake when the server acknowledges our connection.
    pub fn mark_connected(&self) {
        let mut inner = self.inner.lock();
        inner.mark_connected();
    }

    // ---- Private --------------------------------------------------------------

    fn connect_context(&self) -> ConnectContext {
        ConnectContext {
            inner: Arc::clone(&self.inner),
            handler: Arc::clone(&self.handler),
            logger: Arc::clone(&self.logger),
            resolver: Arc::clone(&self.resolver),
            final_cmd_handler: Arc::clone(&self.final_cmd_handler),
            final_event_handler: Arc::clone(&self.final_event_handler),
            bg_task: Arc::clone(&self._bg_task),
        }
    }

    #[cfg(test)]
    pub(super) fn reset_for_connect(&mut self) {
        self.connect_context().reset_for_connect();
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.handler.lock().close();
        let mut inner = self.inner.lock();
        inner.stopped = true;
        if let Some(cancel_tx) = inner.reconnect_cancel_tx.take() {
            let _ = cancel_tx.send(true);
        }
        let (dummy_close_tx, _) = mpsc::unbounded_channel();
        inner.close_tx = dummy_close_tx;
    }
}

// ---- Free functions -----------------------------------------------------------

pub(super) struct ResolveOutcome {
    pub(super) target: String,
    pub(super) source: String,
    pub(super) candidates: Vec<ResolvedAddr>,
    pub(super) error: Option<Error>,
}

async fn resolve_addr_impl(
    addr: &str,
    resolver: &dyn AddrResolver,
    signal: Option<&AbortSignal>,
    logger: &dyn Logger,
) -> Result<ResolveOutcome, Error> {
    let (host, port) = crate::core::helpers::split_host_port(addr, "9987");
    let port_num = port.parse::<u16>().unwrap_or(9987);
    let fallback = crate::client::discovery::resolver::join_host_port(host, port_num);

    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }

    let lookup_signal = AbortSignal::new();
    let resolve_fut = resolver.resolve(addr, Some(&lookup_signal));
    let budget = tokio::time::sleep(Duration::from_millis(RESOLVE_BUDGET_MS));

    let res = if let Some(sig) = signal {
        tokio::select! {
            biased;
            _ = sig.wait_for_abort() => {
                lookup_signal.abort();
                return Err(Error::Teamspeak(
                    sig.reason().unwrap_or_else(|| "aborted".to_string()),
                ));
            }
            _ = budget => {
                lookup_signal.abort_with_reason("address resolution took too long");
                Err(Error::Teamspeak("address resolution took too long".into()))
            }
            r = resolve_fut => r,
        }
    } else {
        tokio::select! {
            biased;
            _ = budget => {
                lookup_signal.abort_with_reason("address resolution took too long");
                Err(Error::Teamspeak("address resolution took too long".into()))
            }
            r = resolve_fut => r,
        }
    };

    match res {
        Ok(addrs) => {
            let (target, source) = match addrs.first() {
                Some(first) => (first.addr.clone(), first.source.clone()),
                None => (fallback, String::new()),
            };
            Ok(ResolveOutcome {
                target,
                source,
                candidates: addrs,
                error: None,
            })
        }
        Err(err) => {
            if let Some(sig) = signal
                && sig.is_aborted()
            {
                return Err(Error::Teamspeak(
                    sig.reason().unwrap_or_else(|| "aborted".to_string()),
                ));
            }
            logger.warn(
                &format!("address resolution failed, falling back to direct: {err}"),
                &[],
            );
            Ok(ResolveOutcome {
                target: fallback,
                source: String::new(),
                candidates: Vec::new(),
                error: Some(err),
            })
        }
    }
}
