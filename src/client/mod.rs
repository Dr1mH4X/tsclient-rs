//! Client lifecycle & connection management — mirrors `teamspeak-js/src/client/`

pub mod api;
pub mod capabilities;
pub(crate) mod command_tracker;
mod commands;
pub(crate) mod connection_info;
pub(crate) mod crypto;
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
pub mod trace;
pub(crate) mod transport;
pub mod view;

pub use api::{
    get_channel_description, get_server_variables, mute_clients, set_query_login,
    subscribe_all_channels, subscribe_channel, unmute_clients, unsubscribe_all_channels,
    unsubscribe_channel, verify_channel_password, verify_server_password,
};

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::Error;
use crate::client::capabilities::{ServerCapabilities, unknown_server_capabilities};
use crate::client::command_tracker::CommandTracker;
use crate::client::crypto::{Crypt, Identity};
use crate::client::discovery::Resolver;
use crate::client::discovery::resolver::RESOLVE_BUDGET_MS;
use crate::client::hooks::call_hook;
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

use crate::client::handshake::ClientInitOptions;

use self::events::{EventHandlers, OrderedDelivery, OrderedEventDispatcher, VoiceDropTracker};
pub use self::events::{EventIterator, Unsubscribe};
use self::handle::ClientHandle as InnerClientHandle;
#[cfg(any(feature = "open-protocol", feature = "stream"))]
pub(crate) use self::handle::ClientWeak;
use self::reconnect::{ConnectContext, WeakConnectContext};

/// How long `disconnect()` waits for the server to acknowledge `clientdisconnect`.
const DISCONNECT_TIMEOUT_MS: u64 = 1_000;

/// Deferred closure carrying a synchronous trace hook invocation to run outside `ClientInner`'s lock.
pub(crate) type SyncHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
pub(crate) type TestLineSink = Arc<
    dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send>>
        + Send
        + Sync,
>;

/// Lock access to [`ClientInner`] allowing synchronous trace hooks to run outside the mutex.
pub(crate) enum LockRef<'a, 'b> {
    Guarded(&'a mut parking_lot::MutexGuard<'b, ClientInner>),
    #[cfg(test)]
    Direct(&'a mut ClientInner),
}

impl LockRef<'_, '_> {
    pub(crate) fn inner(&self) -> &ClientInner {
        match self {
            Self::Guarded(guard) => guard,
            #[cfg(test)]
            Self::Direct(inner) => inner,
        }
    }

    pub(crate) fn inner_mut(&mut self) -> &mut ClientInner {
        match self {
            Self::Guarded(guard) => guard,
            #[cfg(test)]
            Self::Direct(inner) => inner,
        }
    }

    pub(crate) fn run_unlocked<R>(&mut self, f: impl FnOnce() -> R) -> R {
        match self {
            Self::Guarded(guard) => parking_lot::MutexGuard::unlocked(guard, f),
            #[cfg(test)]
            Self::Direct(_) => f(),
        }
    }
}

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
    pub(crate) socket_factory: Option<crate::client::transport::SocketFactory>,
    pub(crate) status: ClientStatus,
    /// Whether the current connection attempt has already been settled (resolved or rejected).
    pub(crate) attempt_settled: bool,
    /// Whether `channellistfinished` has already completed the welcome stream for this connection.
    pub(crate) welcome_done: bool,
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
    /// Monotonic failure identity token matching JS `Error` object identity for `#retryAnswer`.
    pub(crate) next_failure_id: u64,
    /// Failure identity recorded by `fail_connection` for the active reconnect attempt.
    pub(crate) last_attempt_failure_id: Option<u64>,
    /// Cached `(attempt, failure_id, retry, panicked)` decision so `should_retry` is called once per failure.
    pub(crate) cached_retry_answer: Option<(u32, u64, bool, bool)>,
    /// Drop cause (with its failure identity) captured if a reconnect attempt connected and dropped before the loop resumed.
    pub(crate) last_drop: Option<(u64, Error)>,
    pub(crate) reconnect_cancel_tx: Option<watch::Sender<bool>>,
    pub(crate) reconnect_task: Option<tokio::task::JoinHandle<()>>,
    connect_ctx: Option<WeakConnectContext>,
    pub(crate) cmd_track: CommandTracker,
    pub(crate) view: Arc<RwLock<ViewStore>>,
    pub(crate) connected_wakers: Vec<(u64, oneshot::Sender<Result<(), Error>>)>,
    pub(crate) connect_release_rx: Option<watch::Receiver<bool>>,
    pub(crate) connect_release_tx: Option<watch::Sender<bool>>,
    attempt_abort: Option<AbortSignal>,
    pub(crate) session_down: AbortSignal,
    pub(crate) last_disconnect_error: Option<Error>,
    pub(crate) line_sender: Option<LineSender>,
    pub(crate) line_no_wait_sender: Option<LineSender>,
    next_waker_id: u64,
    event_handlers: EventHandlers,
    ordered_events: OrderedEventDispatcher,
    voice_drop_tracker: VoiceDropTracker,
    pending_disconnect_done: Option<watch::Receiver<bool>>,
    defer_events: bool,
    deferred_events: Vec<OrderedDelivery>,
    pub(crate) has_event_middlewares: bool,
    pub(crate) packet_rx: mpsc::UnboundedReceiver<Packet>,
    pub(crate) receive_error_rx: mpsc::UnboundedReceiver<Error>,
    pub(crate) close_rx: mpsc::UnboundedReceiver<Option<Error>>,
    pub(crate) close_tx: mpsc::UnboundedSender<Option<Error>>,
    #[cfg(test)]
    pub(crate) mock_transport: bool,
    #[cfg(test)]
    pub(crate) test_line_sink: Option<TestLineSink>,
}

impl ClientInner {
    fn new(
        crypt: Crypt,
        logger: Arc<dyn Logger>,
        nickname: String,
        identity: Identity,
        addr: String,
        client_init_options: ClientInitOptions,
        socket_factory: Option<crate::client::transport::SocketFactory>,
        reconnect_options: Option<ReconnectOptions>,
        trace: Option<ClientTrace>,
        has_event_middlewares: bool,
        close_tx: mpsc::UnboundedSender<Option<Error>>,
        view: Arc<RwLock<ViewStore>>,
        ordered_wake: Arc<Notify>,
    ) -> Self {
        let (_, packet_rx) = mpsc::unbounded_channel();
        let (_, receive_error_rx) = mpsc::unbounded_channel();
        let (_, close_rx) = mpsc::unbounded_channel();
        let voice_drop_tracker = VoiceDropTracker::new(Arc::clone(&logger));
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
            socket_factory,
            status: ClientStatus::Disconnected,
            attempt_settled: false,
            welcome_done: false,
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
            next_failure_id: 0,
            last_attempt_failure_id: None,
            cached_retry_answer: None,
            last_drop: None,
            reconnect_cancel_tx: None,
            reconnect_task: None,
            connect_ctx: None,
            cmd_track: CommandTracker::new(),
            view,
            connected_wakers: Vec::new(),
            connect_release_rx: None,
            connect_release_tx: None,
            attempt_abort: None,
            session_down: AbortSignal::new(),
            last_disconnect_error: None,
            line_sender: None,
            line_no_wait_sender: None,
            next_waker_id: 0,
            event_handlers: EventHandlers::new(),
            ordered_events: OrderedEventDispatcher::new(ordered_wake),
            voice_drop_tracker,
            pending_disconnect_done: None,
            defer_events: false,
            deferred_events: Vec::new(),
            has_event_middlewares,
            packet_rx,
            receive_error_rx,
            close_rx,
            close_tx,
            #[cfg(test)]
            mock_transport: false,
            #[cfg(test)]
            test_line_sink: None,
        }
    }

    pub(crate) fn next_failure_id(&mut self) -> u64 {
        self.next_failure_id = self.next_failure_id.wrapping_add(1);
        self.next_failure_id
    }

    pub(crate) fn can_send(&self, handler: &Arc<Mutex<PacketHandler>>, internal: bool) -> bool {
        #[cfg(test)]
        if self.mock_transport {
            return true;
        }
        let is_open = handler.lock().is_open();
        is_open && (internal || self.status == ClientStatus::Connected)
    }

    #[must_use]
    pub(crate) fn mark_connect_done(&mut self, local_addr: String) -> Option<SyncHook> {
        if self.attempt_settled {
            return None;
        }
        let trace = self.attempt_trace.as_mut()?;
        if trace.phase != ConnectPhase::Open {
            return None;
        }
        trace.phase = ConnectPhase::Handshake;
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let target = trace.target.clone();
        let duration_ms = trace.connect_elapsed_ms();
        let hook = self.trace.as_ref().and_then(|t| t.connect_done.clone())?;
        Some(Box::new(move || {
            call_hook(Some(&hook), || ConnectDoneInfo {
                attempt,
                reconnect,
                target,
                local_addr,
                duration_ms,
            });
        }))
    }

    #[must_use]
    pub(crate) fn mark_handshake_done(
        &mut self,
        server_public_key: &str,
        resends: u64,
    ) -> Option<SyncHook> {
        if self.attempt_settled {
            return None;
        }
        let trace = self.attempt_trace.as_mut()?;
        if trace.phase != ConnectPhase::Handshake {
            return None;
        }
        trace.phase = ConnectPhase::Join;
        let attempt = trace.attempt;
        let reconnect = trace.reconnect;
        let duration_ms = trace.connect_elapsed_ms();
        let puzzle = crate::client::handshake::puzzle_of(&self.crypt);
        let pubkey = server_public_key.to_string();
        let hook = self.trace.as_ref().and_then(|t| t.handshake_done.clone())?;
        Some(Box::new(move || {
            call_hook(Some(&hook), || HandshakeDoneInfo {
                attempt,
                reconnect,
                duration_ms,
                puzzle_level: puzzle.level,
                puzzle_duration_ms: puzzle.duration_ms,
                resends,
                server_public_key: pubkey,
            });
        }))
    }

    #[cfg(test)]
    pub(crate) fn mark_connected_locked(lock: &mut LockRef<'_, '_>) {
        let (hook, wakers) = lock.inner_mut().mark_connected_with_params(&HashMap::new());
        if hook.is_some() || !wakers.is_empty() {
            lock.run_unlocked(|| {
                if let Some(hook) = hook {
                    hook();
                }
                for waker in wakers {
                    let _ = waker.send(Ok(()));
                }
            });
        }
    }

    #[must_use]
    pub(crate) fn mark_connected_with_params(
        &mut self,
        init_server: &HashMap<String, String>,
    ) -> (Option<SyncHook>, Vec<oneshot::Sender<Result<(), Error>>>) {
        // Only the attempt in progress can complete: never one that `disconnect()`
        // or a failure has already ended (matching JS `client.ts:1438`).
        if self.status != ClientStatus::Connecting || self.attempt_settled {
            return (None, Vec::new());
        }
        let reconnected = self.current_attempt_is_reconnect;
        self.current_attempt_is_reconnect = false;
        self.status = ClientStatus::Connected;
        self.attempt_settled = true;
        self.session_count = self.session_count.wrapping_add(1);
        if !self.client_init_options.privilege_key.is_empty() {
            self.client_init_options.privilege_key.clear();
        }
        let hook = if let Some(ref mut trace) = self.attempt_trace {
            trace.session_started = true;
            let attempt = trace.attempt;
            let reconnect = trace.reconnect;
            let duration_ms = trace.connect_elapsed_ms();
            let client_id = self.clid;
            let nickname = init_server
                .get("acn")
                .cloned()
                .unwrap_or_else(|| self.requested_nickname.clone());
            let talk_power = crate::core::helpers::parse_i10(
                init_server
                    .get("client_talk_power")
                    .map(String::as_str)
                    .unwrap_or(""),
            );
            let capabilities = self.capabilities.clone();
            let redacted = redact_init_server_params(init_server);
            self.traced_session = Some(TracedSession {
                client_id,
                started_at: Instant::now(),
                attempt,
                reconnect,
            });
            self.trace
                .as_ref()
                .and_then(|t| t.session_start.clone())
                .map(|hook| {
                    let f: SyncHook = Box::new(move || {
                        call_hook(Some(&hook), || SessionStartInfo {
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
                    f
                })
        } else {
            None
        };
        let wakers: Vec<_> = self.connected_wakers.drain(..).map(|(_, w)| w).collect();
        self.emit_connected(ConnectedEvent { reconnected });
        (hook, wakers)
    }

    #[must_use]
    pub(crate) fn mark_welcome_done(&mut self) -> Option<SyncHook> {
        if self.status != ClientStatus::Connected {
            return None;
        }
        self.welcome_done = true;
        let trace = self.attempt_trace.as_mut()?;
        if !trace.session_started || trace.welcome_done {
            return None;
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
        let hook = self.trace.as_ref().and_then(|t| t.welcome_done.clone())?;
        Some(Box::new(move || {
            call_hook(Some(&hook), || WelcomeDoneInfo {
                attempt,
                reconnect,
                channel_id,
                channels,
                clients,
                duration_ms,
            });
        }))
    }

    #[must_use]
    pub(crate) fn emit_attempt_failed(
        &mut self,
        error: &Error,
        client_ek_pending: bool,
    ) -> Option<SyncHook> {
        let trace = self.attempt_trace.as_mut()?;
        if trace.session_started || trace.failed_emitted {
            return None;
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
        let hook = self.trace.as_ref().and_then(|t| t.attempt_failed.clone())?;
        Some(Box::new(move || {
            call_hook(Some(&hook), || AttemptFailedInfo {
                attempt,
                reconnect,
                phase,
                error: err_clone,
                target,
                waiting_for,
                duration_ms,
            });
        }))
    }

    #[must_use]
    pub(crate) fn end_session_trace(&mut self, error: Option<Error>) -> Option<SyncHook> {
        self.voice_drop_tracker.flush();
        let session = self.traced_session.take()?;
        let duration_ms = session.started_at.elapsed().as_secs_f64() * 1000.0;
        let hook = self.trace.as_ref().and_then(|t| t.session_end.clone())?;
        Some(Box::new(move || {
            call_hook(Some(&hook), || SessionEndInfo {
                attempt: session.attempt,
                reconnect: session.reconnect,
                client_id: session.client_id,
                error,
                duration_ms,
            });
        }))
    }

    pub(super) fn reset_session_metadata(&mut self) {
        self.connected_host = None;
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
                ClientInner::fail_connection_locked(
                    &mut LockRef::Guarded(&mut inner),
                    Error::not_connected(),
                    Some(&self.sender),
                );
                true
            } else {
                false
            }
        };
        if need_flush {
            Client::flush_deferred_events(&self.inner);
        }
    }
}

// ---- Client --------------------------------------------------------------------

pub struct Client {
    pub(crate) handler: Arc<Mutex<PacketHandler>>,
    logger: Arc<dyn Logger>,
    addr: String,
    resolver: Arc<dyn AddrResolver>,
    send_chain: CommandHandler,
    line_sender: LineSender,
    line_no_wait_sender: LineSender,
    view: Arc<RwLock<ViewStore>>,
    inner: Arc<Mutex<ClientInner>>,
    handle: InnerClientHandle,
    _bg_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl Client {
    /// Construct a `Client` and validate options eagerly (`client_version` and `reconnect`),
    /// matching `teamspeak-js`'s `new Client(...)` constructor.
    pub fn new(
        identity: Identity,
        addr: String,
        nickname: String,
        options: ClientOptions,
    ) -> Result<Self, Error> {
        if let Some(ref cv) = options.client_version {
            crate::client::handshake::validate_client_version(cv)?;
        }
        if let Some(ref reconnect) = options.reconnect {
            let _ = crate::core::reconnect::resolve_backoff_policy(reconnect)?;
        }

        let socket_factory = options.socket_factory.clone();
        let trace = options.trace.clone();
        let client_init_options = ClientInitOptions::from(&options);
        let reconnect_options = options.reconnect;
        let logger: Arc<dyn Logger> = options.logger;
        let resolver: Arc<dyn AddrResolver> = match options.resolver {
            Some(r) => Arc::from(r),
            None => Arc::new(Resolver::with_options(
                crate::client::discovery::ResolverOptions {
                    nickname_lookup: options.nickname_lookup,
                    ..crate::client::discovery::ResolverOptions::default()
                },
            )?),
        };
        let command_middlewares = options.command_middleware;
        let line_middlewares = options.line_middleware;
        let event_middlewares = options.event_middleware;

        let crypt = Crypt::new(identity.clone());
        let handler = Arc::new(Mutex::new(PacketHandler::new(
            crypt.clone(),
            Arc::clone(&logger),
        )));

        let ordered_wake = Arc::new(Notify::new());
        let view = Arc::new(RwLock::new(ViewStore::with_logger(Arc::clone(&logger))));
        {
            let wake_for_view = Arc::clone(&ordered_wake);
            view.write().set_on_change(Arc::new(move || {
                wake_for_view.notify_one();
            }));
        }
        let bg_task = Arc::new(Mutex::new(None));

        let has_event_middlewares = !event_middlewares.is_empty();
        let (close_tx, _close_rx_dummy) = mpsc::unbounded_channel();
        let inner = Arc::new(Mutex::new(ClientInner::new(
            crypt,
            Arc::clone(&logger),
            nickname.clone(),
            identity,
            addr.clone(),
            client_init_options,
            socket_factory,
            reconnect_options,
            trace,
            has_event_middlewares,
            close_tx,
            Arc::clone(&view),
            ordered_wake,
        )));

        let event_chain =
            Self::build_event_chain_dispatcher(&event_middlewares, Arc::downgrade(&inner));
        {
            let mut guard = inner.lock();
            guard
                .ordered_events
                .configure(Arc::downgrade(&inner), event_chain);
            guard.ordered_events.ensure_started();
        }

        let handle =
            InnerClientHandle::new(Arc::clone(&inner), Arc::clone(&handler), Arc::clone(&view));

        let line_sender = Self::build_line_sender_chain(
            &line_middlewares,
            Arc::downgrade(&inner),
            Arc::clone(&handler),
            Arc::clone(&logger),
        );
        let line_no_wait_sender = Self::build_line_no_wait_sender_chain(
            &line_middlewares,
            Arc::downgrade(&inner),
            Arc::clone(&handler),
        );
        let send_chain =
            Self::build_command_handler_chain(&command_middlewares, Arc::clone(&line_sender));

        let ctx = ConnectContext {
            inner: Arc::clone(&inner),
            handler: Arc::clone(&handler),
            logger: Arc::clone(&logger),
            resolver: Arc::clone(&resolver),
            bg_task: Arc::clone(&bg_task),
        };
        {
            let mut guard = inner.lock();
            guard.connect_ctx = Some(WeakConnectContext::from_context(&ctx));
            guard.line_sender = Some(Arc::clone(&line_sender));
            guard.line_no_wait_sender = Some(Arc::clone(&line_no_wait_sender));
        }

        Ok(Self {
            handler,
            logger,
            addr,
            resolver,
            send_chain,
            line_sender,
            line_no_wait_sender,
            view,
            inner,
            handle,
            _bg_task: bg_task,
        })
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

    pub fn channel_id(&self) -> u64 {
        self.handle.channel_id()
    }

    /// Read-only view handle mirroring `teamspeak-js` `client.view` (`ServerView`).
    pub fn view(&self) -> ServerView {
        ServerView::new(Arc::clone(&self.view))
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
    /// (bypassing middleware), waits up to 1s or until own `notifyclientleftview`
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
            attempt_failed_hook,
        ) = {
            let mut inner = self.inner.lock();
            inner.stopped = true;
            inner.disconnect_seq = inner.disconnect_seq.wrapping_add(1);
            inner.connect_release_rx = None;
            if let Some(tx) = inner.connect_release_tx.take() {
                let _ = tx.send(true);
            }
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
                    None,
                )
            } else {
                let was_active = inner.status != ClientStatus::Disconnected;
                let holds_session = inner.status == ClientStatus::Connected
                    || (inner.status == ClientStatus::Connecting
                        && inner.crypt.crypto_init_complete);
                if was_active {
                    let was_connecting = inner.status == ClientStatus::Connecting;
                    inner.status = ClientStatus::Disconnected;
                    inner.attempt_settled = true;
                    inner.current_attempt_is_reconnect = false;
                    inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
                    let attempt_failed_hook = if was_connecting {
                        let client_ek_pending = self.handler.lock().client_ek_pending();
                        inner.emit_attempt_failed(&Error::not_connected(), client_ek_pending)
                    } else {
                        None
                    };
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
                        attempt_failed_hook,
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
                        None,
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
                    let _ = waker.send(Err(Error::not_connected()));
                }
            }
        }
        let leaving_guard = LeavingGuard {
            inner: Arc::clone(&self.inner),
            tx: leaving_tx,
            deferred_wakers: deferred_connect_wakers,
        };

        if let Some(hook) = attempt_failed_hook {
            hook();
        }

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

            let diag_trace = if crate::client::diagnostics::command_channel().has_subscribers() {
                let (client_id, address) = {
                    let inner = self.inner.lock();
                    (inner.clid, inner.addr.clone())
                };
                let ctx = crate::client::diagnostics::CommandTrace {
                    command: "clientdisconnect".to_string(),
                    client_id,
                    address,
                };
                crate::client::diagnostics::command_channel().publish(
                    &crate::client::diagnostics::CommandTraceEvent::Start(ctx.clone()),
                );
                Some(ctx)
            } else {
                None
            };

            let (acknowledged, diag_err) = if let Some(sig) = options.signal.as_ref()
                && sig.is_aborted()
            {
                (
                    false,
                    Some(sig.reason().unwrap_or_else(|| "aborted".to_string())),
                )
            } else if !self.inner.lock().can_send(&self.handler, true) {
                (false, Some(Error::not_connected().to_string()))
            } else {
                let (rc, mut cmd_rx) = self.inner.lock().cmd_track.register_command(&line);
                match crate::client::command_tracker::append_return_code(&line, rc) {
                    Ok(line_with_rc) => {
                        // Bypass line/command middleware so the goodbye goes out immediately.
                        self.handler.lock().send_packet(
                            PacketType::Command,
                            line_with_rc.into_bytes(),
                            0,
                        );

                        let sleep =
                            tokio::time::sleep(Duration::from_millis(DISCONNECT_TIMEOUT_MS));
                        let outcome = match (goodbye_rx, options.signal.as_ref()) {
                            (Some(mut left_rx), Some(sig)) => {
                                tokio::select! {
                                    biased;
                                    _ = sig.wait_for_abort() => (
                                        false,
                                        Some(sig.reason().unwrap_or_else(|| "aborted".to_string())),
                                    ),
                                    res = &mut left_rx => match res {
                                        Ok(()) => (true, None),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    res = &mut cmd_rx => match res {
                                        Ok(r) if r.err.is_none() => (true, None),
                                        Ok(r) => (false, r.err.map(|e| e.to_string())),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    _ = sleep => (
                                        false,
                                        Some(Error::CommandTimeout {
                                            command: "clientdisconnect".into(),
                                        }.to_string()),
                                    ),
                                }
                            }
                            (Some(mut left_rx), None) => {
                                tokio::select! {
                                    biased;
                                    res = &mut left_rx => match res {
                                        Ok(()) => (true, None),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    res = &mut cmd_rx => match res {
                                        Ok(r) if r.err.is_none() => (true, None),
                                        Ok(r) => (false, r.err.map(|e| e.to_string())),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    _ = sleep => (
                                        false,
                                        Some(Error::CommandTimeout {
                                            command: "clientdisconnect".into(),
                                        }.to_string()),
                                    ),
                                }
                            }
                            (None, Some(sig)) => {
                                tokio::select! {
                                    biased;
                                    _ = sig.wait_for_abort() => (
                                        false,
                                        Some(sig.reason().unwrap_or_else(|| "aborted".to_string())),
                                    ),
                                    res = &mut cmd_rx => match res {
                                        Ok(r) if r.err.is_none() => (true, None),
                                        Ok(r) => (false, r.err.map(|e| e.to_string())),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    _ = sleep => (
                                        false,
                                        Some(Error::CommandTimeout {
                                            command: "clientdisconnect".into(),
                                        }.to_string()),
                                    ),
                                }
                            }
                            (None, None) => {
                                tokio::select! {
                                    res = &mut cmd_rx => match res {
                                        Ok(r) if r.err.is_none() => (true, None),
                                        Ok(r) => (false, r.err.map(|e| e.to_string())),
                                        Err(_) => (false, Some(Error::not_connected().to_string())),
                                    },
                                    _ = sleep => (
                                        false,
                                        Some(Error::CommandTimeout {
                                            command: "clientdisconnect".into(),
                                        }.to_string()),
                                    ),
                                }
                            }
                        };
                        self.inner.lock().cmd_track.unregister(rc);
                        outcome
                    }
                    Err(err) => {
                        self.inner.lock().cmd_track.unregister(rc);
                        (false, Some(err.to_string()))
                    }
                }
            };

            if let Some(trace_ctx) = diag_trace {
                match diag_err {
                    None => crate::client::diagnostics::command_channel().publish(
                        &crate::client::diagnostics::CommandTraceEvent::AsyncEnd(trace_ctx),
                    ),
                    Some(error) => crate::client::diagnostics::command_channel().publish(
                        &crate::client::diagnostics::CommandTraceEvent::Error {
                            trace: trace_ctx,
                            error,
                        },
                    ),
                }
            }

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
        let (session_end_hook, done_rx) = {
            let mut inner = self.inner.lock();
            inner.defer_events = true;
            inner.view.write().end(None);
            inner.reset_session_metadata();
            inner.cmd_track.reset(Error::not_connected());
            let session_end_hook = inner.end_session_trace(None);
            let done_rx = inner.emit_disconnected(DisconnectedEvent {
                error: None,
                will_reconnect: false,
            });
            (session_end_hook, done_rx)
        };
        if let Some(hook) = session_end_hook {
            hook();
        }
        Self::flush_deferred_events(&self.inner);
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

    // ---- Internal (package-visible) -------------------------------------------

    /// Called by internal tests when simulating handshake completion.
    #[cfg(test)]
    pub(crate) fn mark_connected(&self) {
        let mut inner = self.inner.lock();
        ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
    }

    // ---- Private --------------------------------------------------------------

    fn connect_context(&self) -> ConnectContext {
        ConnectContext {
            inner: Arc::clone(&self.inner),
            handler: Arc::clone(&self.handler),
            logger: Arc::clone(&self.logger),
            resolver: Arc::clone(&self.resolver),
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
        inner.connect_release_rx = None;
        if let Some(tx) = inner.connect_release_tx.take() {
            let _ = tx.send(true);
        }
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
                Some(first) => (first.addr.clone(), first.source.clone().unwrap_or_default()),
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
