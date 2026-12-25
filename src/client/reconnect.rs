//! Connection attempt lifecycle and optional built-in reconnect loop — mirrors
//! `teamspeak-js/src/client/client.ts`.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{mpsc, watch};

use crate::Error;
use crate::crypto::Crypt;
use crate::reconnect::{backoff_delay, validate_reconnect_options};
use crate::server_info::unknown_server_capabilities;
use crate::transport::{Packet, PacketHandler};
use crate::types::{AddrResolver, ClientStatus, CommandHandler, EventHandler, Logger};

use super::{Client, ClientInner, ConnectAttemptGuard, resolve_addr_impl};

/// Maximum time one automatic reconnect attempt may take before timing out.
const RECONNECT_ATTEMPT_TIMEOUT_MS: u64 = 30_000;

/// Shared handles required to drive a connection attempt or reconnect loop without holding `&mut Client`.
#[derive(Clone)]
pub(super) struct ConnectContext {
    pub(super) inner: Arc<Mutex<ClientInner>>,
    pub(super) handler: Arc<Mutex<PacketHandler>>,
    pub(super) logger: Arc<dyn Logger>,
    pub(super) resolver: Arc<dyn AddrResolver>,
    pub(super) final_cmd_handler: Arc<Mutex<CommandHandler>>,
    pub(super) final_event_handler: Arc<Mutex<EventHandler>>,
    pub(super) bg_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

/// Weak counterpart stored inside `ClientInner` to prevent reference cycles.
#[derive(Clone)]
pub(super) struct WeakConnectContext {
    inner: Weak<Mutex<ClientInner>>,
    handler: Weak<Mutex<PacketHandler>>,
    logger: Arc<dyn Logger>,
    resolver: Arc<dyn AddrResolver>,
    final_cmd_handler: Weak<Mutex<CommandHandler>>,
    final_event_handler: Weak<Mutex<EventHandler>>,
    bg_task: Weak<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl WeakConnectContext {
    pub(super) fn from_context(ctx: &ConnectContext) -> Self {
        Self {
            inner: Arc::downgrade(&ctx.inner),
            handler: Arc::downgrade(&ctx.handler),
            logger: Arc::clone(&ctx.logger),
            resolver: Arc::clone(&ctx.resolver),
            final_cmd_handler: Arc::downgrade(&ctx.final_cmd_handler),
            final_event_handler: Arc::downgrade(&ctx.final_event_handler),
            bg_task: Arc::downgrade(&ctx.bg_task),
        }
    }

    pub(super) fn upgrade(&self) -> Option<ConnectContext> {
        Some(ConnectContext {
            inner: self.inner.upgrade()?,
            handler: self.handler.upgrade()?,
            logger: Arc::clone(&self.logger),
            resolver: Arc::clone(&self.resolver),
            final_cmd_handler: self.final_cmd_handler.upgrade()?,
            final_event_handler: self.final_event_handler.upgrade()?,
            bg_task: self.bg_task.upgrade()?,
        })
    }
}

impl ConnectContext {
    pub(super) fn reset_for_connect(&self) {
        self.handler.lock().unwrap().close();

        let new_crypt = {
            let inner = self.inner.lock().unwrap();
            Crypt::new(inner.identity.clone())
        };

        // Replace the PacketHandler entirely, matching JS resetForConnect.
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
            inner.connected_host = None;
            inner.cmd_track.reset(Error::NotConnected);
            inner.cmd_track.set_own_client_id(0);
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
            Client::build_cmd_handler_simple(&self.inner.lock().unwrap().cmd_middlewares, &sender);
    }

    pub(super) async fn connect_once(
        &self,
        is_reconnect: bool,
        attempt_timeout: Option<Duration>,
        mut cancel_rx: Option<watch::Receiver<bool>>,
    ) -> Result<(), Error> {
        loop {
            let rx = self.inner.lock().unwrap().pending_disconnect_done.clone();
            let Some(mut rx) = rx else { break };
            if *rx.borrow() {
                break;
            }
            if let Some(cancel) = cancel_rx.as_mut() {
                if *cancel.borrow() {
                    return Err(Error::NotConnected);
                }
                tokio::select! {
                    biased;
                    changed = cancel.changed() => {
                        if changed.is_err() || *cancel.borrow() {
                            return Err(Error::NotConnected);
                        }
                    }
                    res = rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            } else if rx.changed().await.is_err() {
                break;
            }
        }

        let (addr, reconnect_opts) = {
            let inner = self.inner.lock().unwrap();
            if is_reconnect && inner.stopped {
                return Err(Error::NotConnected);
            }
            if inner.status != ClientStatus::Disconnected {
                return Err(Error::AlreadyConnected);
            }
            (inner.addr.clone(), inner.reconnect_options.clone())
        };

        // Validate address and reconnect policy before mutating any state or emitting events.
        crate::helpers::parse_connect_address(&addr)?;
        if let Some(ref opts) = reconnect_opts {
            validate_reconnect_options(opts)?;
        }

        if !is_reconnect {
            let mut inner = self.inner.lock().unwrap();
            inner.stopped = false;
        }

        self.reset_for_connect();

        let (waker_id, connect_rx) = {
            let mut inner = self.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.current_attempt_is_reconnect = is_reconnect;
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

        let deadline = attempt_timeout.map(|d| tokio::time::Instant::now() + d);

        let open_result: Result<(String, Arc<tokio::net::UdpSocket>), Error> = async {
            let target_addr = resolve_addr_impl(&addr, &*self.resolver).await;
            self.logger
                .info(&format!("connecting to server: {target_addr}"), &[]);
            let socket = PacketHandler::bind_socket(&target_addr).await?;
            let host = socket
                .peer_addr()
                .map(|peer| peer.ip().to_string())
                .unwrap_or_else(|_| {
                    crate::helpers::split_host_port(&target_addr, "9987")
                        .0
                        .to_string()
                });
            Ok((host, socket))
        }
        .await;

        let (connected_host, socket) = match open_result {
            Ok(pair) => pair,
            Err(err) => {
                attempt_guard.disarm();
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.defer_events = true;
                    inner.fail_connection(err.clone(), None);
                }
                Client::flush_deferred_events(&self.inner, &self.final_event_handler);
                return Err(err);
            }
        };
        self.inner.lock().unwrap().connected_host = Some(connected_host);

        if cancel_rx.as_ref().is_some_and(|c| *c.borrow())
            || (is_reconnect && self.inner.lock().unwrap().stopped)
        {
            attempt_guard.disarm();
            {
                let mut inner = self.inner.lock().unwrap();
                inner.defer_events = true;
                inner.fail_connection(Error::NotConnected, None);
            }
            Client::flush_deferred_events(&self.inner, &self.final_event_handler);
            return Err(Error::NotConnected);
        }

        self.handler.lock().unwrap().start_with_socket(socket);

        let sender = self.handler.lock().unwrap().create_packet_sender();
        let handle = Client::spawn_inbound_loop_parts(
            Arc::clone(&self.inner),
            Arc::clone(&self.final_event_handler),
            sender,
        );
        *self.bg_task.lock().unwrap() = Some(handle);

        let wait_result = wait_handshake(connect_rx, deadline, cancel_rx).await;
        attempt_guard.disarm();
        match wait_result {
            HandshakeWait::Settled(Ok(())) => Ok(()),
            HandshakeWait::Settled(Err(err)) => {
                self.handler.lock().unwrap().close();
                Err(err)
            }
            HandshakeWait::TimedOut => {
                let err = Error::ConnectionTimeout;
                let sender = self.handler.lock().unwrap().create_packet_sender();
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.defer_events = true;
                    inner.fail_connection(err.clone(), Some(&sender));
                }
                Client::flush_deferred_events(&self.inner, &self.final_event_handler);
                self.handler.lock().unwrap().close();
                Err(err)
            }
            HandshakeWait::Cancelled => {
                let sender = self.handler.lock().unwrap().create_packet_sender();
                {
                    let mut inner = self.inner.lock().unwrap();
                    inner.defer_events = true;
                    inner.fail_connection(Error::NotConnected, Some(&sender));
                }
                Client::flush_deferred_events(&self.inner, &self.final_event_handler);
                self.handler.lock().unwrap().close();
                Err(Error::NotConnected)
            }
        }
    }
}

enum HandshakeWait {
    Settled(Result<(), Error>),
    TimedOut,
    Cancelled,
}

async fn wait_handshake(
    mut connect_rx: tokio::sync::oneshot::Receiver<Result<(), Error>>,
    deadline: Option<tokio::time::Instant>,
    mut cancel_rx: Option<watch::Receiver<bool>>,
) -> HandshakeWait {
    match (deadline, cancel_rx.as_mut()) {
        (Some(dl), Some(cancel)) => loop {
            if *cancel.borrow() {
                return HandshakeWait::Cancelled;
            }
            tokio::select! {
                biased;
                changed = cancel.changed() => {
                    if changed.is_err() || *cancel.borrow() {
                        return HandshakeWait::Cancelled;
                    }
                }
                _ = tokio::time::sleep_until(dl) => return HandshakeWait::TimedOut,
                res = &mut connect_rx => {
                    return HandshakeWait::Settled(res.unwrap_or(Err(Error::NotConnected)));
                }
            }
        },
        (Some(dl), None) => {
            tokio::select! {
                _ = tokio::time::sleep_until(dl) => HandshakeWait::TimedOut,
                res = &mut connect_rx => {
                    HandshakeWait::Settled(res.unwrap_or(Err(Error::NotConnected)))
                }
            }
        }
        (None, Some(cancel)) => loop {
            if *cancel.borrow() {
                return HandshakeWait::Cancelled;
            }
            tokio::select! {
                biased;
                changed = cancel.changed() => {
                    if changed.is_err() || *cancel.borrow() {
                        return HandshakeWait::Cancelled;
                    }
                }
                res = &mut connect_rx => {
                    return HandshakeWait::Settled(res.unwrap_or(Err(Error::NotConnected)));
                }
            }
        },
        (None, None) => {
            HandshakeWait::Settled(connect_rx.await.unwrap_or(Err(Error::NotConnected)))
        }
    }
}

pub(super) async fn run_reconnect_loop(
    ctx: ConnectContext,
    mut err: Error,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let policy = {
        let inner = ctx.inner.lock().unwrap();
        match inner.reconnect_options.clone() {
            Some(opts) => opts,
            None => {
                drop(inner);
                finish_reconnect_loop(&ctx);
                return;
            }
        }
    };

    let mut attempt: u32 = 1;
    loop {
        if policy.max_attempts != 0 && attempt > policy.max_attempts {
            ctx.logger.warn(
                &format!("reconnect attempts exhausted ({})", policy.max_attempts),
                &[],
            );
            break;
        }

        let should_continue = {
            let mut inner = ctx.inner.lock().unwrap();
            if inner.stopped {
                false
            } else {
                inner.evaluate_will_reconnect(&err, attempt)
            }
        };
        if !should_continue {
            ctx.logger
                .info(&format!("not retrying (attempt {attempt}): {err}"), &[]);
            break;
        }

        let delay = backoff_delay(&policy, attempt);
        ctx.logger.info(
            &format!(
                "reconnecting (attempt {attempt}, delay {}ms)",
                delay.as_millis()
            ),
            &[],
        );

        let cancelled = if *cancel_rx.borrow() {
            true
        } else {
            tokio::select! {
                biased;
                changed = cancel_rx.changed() => changed.is_err() || *cancel_rx.borrow(),
                _ = tokio::time::sleep(delay) => false,
            }
        };
        if cancelled || *cancel_rx.borrow() {
            break;
        }

        {
            let mut inner = ctx.inner.lock().unwrap();
            if inner.stopped {
                break;
            }
            if inner.status != ClientStatus::Disconnected {
                ctx.logger.info(
                    &format!("reconnect loop ended: connected by other means (attempt {attempt})"),
                    &[],
                );
                break;
            }
            inner.loop_attempt = attempt;
            inner.cached_retry_answer = None;
            inner.last_drop = None;
        }

        let attempt_result = ctx
            .connect_once(
                true,
                Some(Duration::from_millis(RECONNECT_ATTEMPT_TIMEOUT_MS)),
                Some(cancel_rx.clone()),
            )
            .await;

        match attempt_result {
            Ok(()) => {
                let (still_connected, dropped_cause, stopped) = {
                    let mut inner = ctx.inner.lock().unwrap();
                    (
                        inner.status == ClientStatus::Connected,
                        inner.last_drop.take(),
                        inner.stopped,
                    )
                };
                if still_connected {
                    ctx.logger
                        .info(&format!("reconnected (attempt {attempt})"), &[]);
                    break;
                }
                if stopped {
                    break;
                }
                err = dropped_cause.unwrap_or_else(|| Error::Teamspeak("connection closed".into()));
            }
            Err(Error::AlreadyConnected) => {
                ctx.logger.info(
                    &format!("reconnect loop ended: connected by other means (attempt {attempt})"),
                    &[],
                );
                break;
            }
            Err(retry_err) => {
                if ctx.inner.lock().unwrap().stopped {
                    break;
                }
                err = retry_err;
            }
        }

        attempt = attempt.saturating_add(1);
    }

    finish_reconnect_loop(&ctx);
}

fn finish_reconnect_loop(ctx: &ConnectContext) {
    let mut inner = ctx.inner.lock().unwrap();
    inner.reconnecting = false;
    inner.loop_attempt = 0;
    inner.cached_retry_answer = None;
    inner.reconnect_cancel_tx = None;
    inner.reconnect_task = None;
}

impl ClientInner {
    pub(super) fn evaluate_will_reconnect(&mut self, cause: &Error, attempt: u32) -> bool {
        let Some(ref opts) = self.reconnect_options else {
            return false;
        };
        if self.stopped {
            return false;
        }
        if opts.max_attempts != 0 && attempt > opts.max_attempts {
            return false;
        }
        if let Some((cached_attempt, cached_retry)) = self.cached_retry_answer
            && cached_attempt == attempt
        {
            return cached_retry;
        }
        let retry = match &opts.should_retry {
            Some(pred) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pred(cause, attempt)
                })) {
                    Ok(v) => v,
                    Err(_) => {
                        self.logger
                            .error("should_retry panicked; not reconnecting", &[]);
                        false
                    }
                }
            }
            None => crate::reconnect::default_client_should_retry(cause),
        };
        self.cached_retry_answer = Some((attempt, retry));
        retry
    }

    pub(super) fn maybe_spawn_reconnect(&mut self, cause: Error) {
        if self.stopped || self.reconnecting || self.reconnect_options.is_none() {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let Some(ctx) = self
            .connect_ctx
            .as_ref()
            .and_then(WeakConnectContext::upgrade)
        else {
            return;
        };
        self.reconnecting = true;
        self.loop_attempt = 0;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        self.reconnect_cancel_tx = Some(cancel_tx);
        self.reconnect_task = Some(tokio::spawn(run_reconnect_loop(ctx, cause, cancel_rx)));
    }
}
