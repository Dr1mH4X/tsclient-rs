//! Client lifecycle & connection management — mirrors `teamspeak-js/src/client.ts`

mod commands;
mod events;
mod handle;
mod inbound;
mod reconnect;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock, Weak};

use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::Error;
use crate::commands::CommandTracker;
use crate::crypto::{Crypt, Identity};
use crate::discovery::Resolver;
use crate::server_info::{ServerCapabilities, unknown_server_capabilities};
use crate::throttle::CommandThrottle;
use crate::transfer::FileTransferTracker;
use crate::transport::{
    Packet, PacketHandler, PacketLoss, PacketSender, RoundTrip, TrafficSnapshot,
};
pub use crate::types::AbortSignal;
pub use crate::types::ClientStatus;
use crate::types::*;
use crate::view::ViewStore;

use crate::handshake::ClientInitOptions;

use self::events::{EventHandlers, LifecycleDispatcher, OrderedEventDispatcher};
use self::handle::ClientHandle as InnerClientHandle;
#[cfg(feature = "stream")]
pub(crate) use self::handle::ClientHandle;
#[cfg(any(feature = "open-protocol", feature = "stream"))]
pub(crate) use self::handle::ClientWeak;
use self::reconnect::{ConnectContext, WeakConnectContext};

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
    pub(crate) status: ClientStatus,
    pub(crate) connection_epoch: u64,
    pub(crate) session_count: u64,
    pub(crate) capabilities: ServerCapabilities,
    pub(crate) reconnect_options: Option<ReconnectOptions>,
    /// Set by explicit `disconnect()` or `Drop` to prevent any reconnect loop from continuing.
    pub(crate) stopped: bool,
    /// True while a background reconnect loop is active.
    pub(crate) reconnecting: bool,
    /// True while the connection attempt in progress was initiated by the reconnect loop.
    pub(crate) current_attempt_is_reconnect: bool,
    /// 1-based attempt number currently executed by the reconnect loop (`0` outside a loop).
    pub(crate) loop_attempt: u32,
    /// Cached `(attempt, retry)` decision so `should_retry` is called once per failure.
    pub(crate) cached_retry_answer: Option<(u32, bool)>,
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
        reconnect_options: Option<ReconnectOptions>,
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
            status: ClientStatus::Disconnected,
            connection_epoch: 0,
            session_count: 0,
            capabilities: unknown_server_capabilities(),
            reconnect_options,
            stopped: false,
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

    pub(crate) fn mark_connected(&mut self) {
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
        for (_, waker) in self.connected_wakers.drain(..) {
            let _ = waker.send(Ok(()));
        }
        self.emit_connected(ConnectedEvent { reconnected });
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
            .map(crate::server_info::build_server_info)
    }

    pub(crate) fn seed_server_info(&mut self, params: &HashMap<String, String>) {
        let props = crate::server_info::extract_server_properties(params, true);
        let info = crate::server_info::build_server_info(&props);
        self.server_properties = Some(props);
        self.dispatch_event(Event::ServerInfoUpdated(Box::new(info)));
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
        let need_flush = if let Ok(mut inner) = self.inner.lock() {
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
    pub handler: Arc<Mutex<PacketHandler>>,
    pub logger: Arc<dyn Logger>,
    pub nickname: String,
    addr: String,
    resolver: Arc<dyn AddrResolver>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    final_event_handler: Arc<Mutex<EventHandler>>,
    view: Arc<RwLock<ViewStore>>,
    inner: Arc<Mutex<ClientInner>>,
    handle: InnerClientHandle,
    _bg_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl Client {
    pub fn new(identity: Identity, addr: String, nickname: String, options: ClientOptions) -> Self {
        let client_init_options = ClientInitOptions::from(&options);
        let reconnect_options = options.reconnect;
        let logger: Arc<dyn Logger> = options.logger;
        let resolver: Arc<dyn AddrResolver> = match options.resolver {
            Some(r) => Arc::from(r),
            None => Arc::new(Resolver::new()),
        };
        let cmd_middlewares = options.command_middleware;
        let event_middlewares = options.event_middleware;

        let crypt = Crypt::new(identity.clone());
        let handler = Arc::new(Mutex::new(PacketHandler::new(
            crypt.clone(),
            Arc::clone(&logger),
        )));
        let packet_sender = handler.lock().unwrap().create_packet_sender();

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
                reconnect_options,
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

        let handle = InnerClientHandle::new(
            Arc::clone(&inner),
            Arc::clone(&handler),
            Arc::clone(&view),
            Arc::clone(&throttle),
            Arc::clone(&final_cmd_handler),
            Arc::clone(&logger),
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
        inner.lock().unwrap().connect_ctx = Some(WeakConnectContext::from_context(&ctx));

        Self {
            handler,
            logger,
            nickname,
            addr,
            resolver,
            throttle,
            final_cmd_handler,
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

    /// Raw server address passed to [`Client::new`], before resolution.
    pub fn address(&self) -> &str {
        &self.addr
    }

    /// Resolved server host of the active connection (without port or IPv6 brackets),
    /// or `None` when not connected.
    pub fn remote_host(&self) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        if inner.status == ClientStatus::Connected {
            inner.connected_host.clone()
        } else {
            None
        }
    }

    /// Current effective nickname, including server-side renames.
    pub fn current_nickname(&self) -> String {
        self.inner.lock().unwrap().nickname.clone()
    }

    pub fn channel_id(&self) -> u64 {
        self.handle.channel_id()
    }

    /// Current view lifecycle state (Empty / Loading / Live / Stale).
    pub fn view_status(&self) -> ViewStatus {
        self.handle.view_status()
    }

    /// Monotonic view revision (never resets across reconnects).
    pub fn view_revision(&self) -> u64 {
        self.view.read().unwrap().revision()
    }

    /// Channels in server preorder.
    pub fn channels(&self) -> Vec<ChannelInfo> {
        self.view.read().unwrap().channels()
    }

    /// Look up one channel by id.
    pub fn channel(&self, id: u64) -> Option<ChannelInfo> {
        self.view.read().unwrap().channel(id)
    }

    /// Direct children of `parent_id` (`0` for top-level), in server sibling order.
    pub fn children(&self, parent_id: u64) -> Vec<ChannelInfo> {
        self.view.read().unwrap().children(parent_id)
    }

    /// Path from the root to `id` (root first, target last); empty for an unknown channel.
    pub fn channel_path(&self, id: u64) -> Vec<ChannelInfo> {
        self.view.read().unwrap().path(id)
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
        self.view.read().unwrap().clients_in(channel_id)
    }

    /// This client's roster entry.
    pub fn self_client(&self) -> Option<ClientInfo> {
        self.view.read().unwrap().self_client()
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
            .unwrap()
            .own_permissions
            .get(&permission_id)
            .copied()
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
        self.connect_context().connect_once(false, None, None).await
    }

    pub async fn disconnect(&self) -> Result<(), Error> {
        let (was_connected, was_active, reconnect_task, pending_done_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.stopped = true;
            if let Some(cancel_tx) = inner.reconnect_cancel_tx.take() {
                let _ = cancel_tx.send(true);
            }
            let reconnect_task = inner.reconnect_task.take();
            let was_active = inner.status != ClientStatus::Disconnected;
            let was_connected = inner.status == ClientStatus::Connected;
            if was_active {
                inner.status = ClientStatus::Disconnected;
                inner.current_attempt_is_reconnect = false;
                inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
                for (_, waker) in inner.connected_wakers.drain(..) {
                    let _ = waker.send(Err(Error::NotConnected));
                }
                inner.defer_events = true;
                inner.view.write().unwrap().end(None);
                inner.announce_view_changed();
                inner.reset_session_metadata();
            }
            let pending_done_rx = (!was_active)
                .then(|| inner.pending_disconnect_done.clone())
                .flatten();
            (was_connected, was_active, reconnect_task, pending_done_rx)
        };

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

        Self::flush_deferred_events(&self.inner, &self.final_event_handler);

        self.logger.info("disconnecting from server", &[]);

        if was_connected {
            let _ = self
                .exec_command("clientdisconnect reasonmsg=Shutdown", 1000)
                .await;
        }

        self.handler.lock().unwrap().close();
        {
            // Drop the session's close_tx clone so the inbound loop's close_rx terminates cleanly.
            let (dummy_close_tx, _) = mpsc::unbounded_channel();
            self.inner.lock().unwrap().close_tx = dummy_close_tx;
        }
        let handler_handle = self.handler.lock().unwrap().take_handle();
        if let Some(h) = handler_handle {
            let _ = h.await;
        }

        let bg_handle = self._bg_task.lock().unwrap().take();
        if let Some(handle) = bg_handle {
            let _ = handle.await;
        }

        if let Some(task) = reconnect_task {
            let _ = task.await;
        }

        let done_rx = {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_track.reset(Error::NotConnected);
            inner.emit_disconnected(DisconnectedEvent {
                error: None,
                will_reconnect: false,
            })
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

    /// Wait for the welcome stream to finish and the view to reach `ViewStatus::Live` (JS `view.whenReady`).
    /// In `Stale`, returns the disconnect reason; in `Empty` / `Loading`, waits until ready, disconnected, or the signal cancels.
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

    // ---- Internal (package-visible) -------------------------------------------

    /// Called by handshake when the server acknowledges our connection.
    pub fn mark_connected(&self) {
        let mut inner = self.inner.lock().unwrap();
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
        if let Ok(handler) = self.handler.lock() {
            handler.close();
        }
        if let Ok(mut inner) = self.inner.lock() {
            inner.stopped = true;
            if let Some(cancel_tx) = inner.reconnect_cancel_tx.take() {
                let _ = cancel_tx.send(true);
            }
            let (dummy_close_tx, _) = mpsc::unbounded_channel();
            inner.close_tx = dummy_close_tx;
        }
    }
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
