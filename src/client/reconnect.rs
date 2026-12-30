//! Connection attempt lifecycle and optional built-in reconnect loop — mirrors
//! `teamspeak-js/src/client/client.ts`.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};

use crate::Error;
use crate::client::capabilities::unknown_server_capabilities;
use crate::client::crypto::Crypt;
use crate::client::hooks::call_hook;
use crate::client::trace::{
    AttemptTrace, ConnectPhase, ConnectStartInfo, ReconnectScheduledInfo, ReconnectStoppedInfo,
    ResolveDoneInfo, ResolveStartInfo,
};
use crate::client::transport::{Packet, PacketHandler};
use crate::core::reconnect::{backoff_delay, resolve_backoff_policy};
use crate::core::types::{AbortSignal, AddrResolver, ClientStatus, Logger};

use super::{Client, ClientInner, ConnectAttemptGuard, LockRef, resolve_addr_impl};

/// Maximum time one automatic reconnect attempt may take before timing out.
const RECONNECT_ATTEMPT_TIMEOUT_MS: u64 = 30_000;

/// Shared handles required to drive a connection attempt or reconnect loop without holding `&mut Client`.
#[derive(Clone)]
pub(super) struct ConnectContext {
    pub(super) inner: Arc<Mutex<ClientInner>>,
    pub(super) handler: Arc<Mutex<PacketHandler>>,
    pub(super) logger: Arc<dyn Logger>,
    pub(super) resolver: Arc<dyn AddrResolver>,
    pub(super) bg_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

/// Weak counterpart stored inside `ClientInner` to prevent reference cycles.
#[derive(Clone)]
pub(super) struct WeakConnectContext {
    inner: Weak<Mutex<ClientInner>>,
    handler: Weak<Mutex<PacketHandler>>,
    logger: Arc<dyn Logger>,
    resolver: Arc<dyn AddrResolver>,
    bg_task: Weak<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl WeakConnectContext {
    pub(super) fn from_context(ctx: &ConnectContext) -> Self {
        Self {
            inner: Arc::downgrade(&ctx.inner),
            handler: Arc::downgrade(&ctx.handler),
            logger: Arc::clone(&ctx.logger),
            resolver: Arc::clone(&ctx.resolver),
            bg_task: Arc::downgrade(&ctx.bg_task),
        }
    }

    pub(super) fn upgrade(&self) -> Option<ConnectContext> {
        Some(ConnectContext {
            inner: self.inner.upgrade()?,
            handler: self.handler.upgrade()?,
            logger: Arc::clone(&self.logger),
            resolver: Arc::clone(&self.resolver),
            bg_task: self.bg_task.upgrade()?,
        })
    }
}

impl ConnectContext {
    pub(super) fn reset_for_connect(&self) {
        self.handler.lock().close();

        let new_crypt = {
            let inner = self.inner.lock();
            Crypt::new(inner.identity.clone())
        };

        // Replace the PacketHandler entirely, matching JS resetForConnect.
        *self.handler.lock() = PacketHandler::new(new_crypt.clone(), Arc::clone(&self.logger));

        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (receive_error_tx, receive_error_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();

        self.handler
            .lock()
            .set_on_packet(Box::new(move |p: Packet| {
                let _ = packet_tx.send(p);
            }));
        self.handler
            .lock()
            .set_on_receive_error(Box::new(move |err: Error| {
                let _ = receive_error_tx.send(err);
            }));
        let close_tx_for_inner = close_tx.clone();
        self.handler
            .lock()
            .set_on_close(Box::new(move |err: Option<Error>| {
                let _ = close_tx.send(err);
            }));

        {
            let mut inner = self.inner.lock();
            inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
            inner.attempt_settled = false;
            inner.welcome_done = false;
            inner.last_attempt_failure_id = None;
            inner.pending_disconnect_done = None;
            inner.connect_release_rx = None;
            if let Some(tx) = inner.connect_release_tx.take() {
                let _ = tx.send(true);
            }
            inner.session_down = AbortSignal::new();
            inner.last_disconnect_error = None;
            inner.crypt = new_crypt;
            inner.capabilities = unknown_server_capabilities();
            inner.connected_host = None;
            inner.cmd_track.reset(Error::not_connected());
            inner.cmd_track.set_own_client_id(0);
            inner.view.write().reset();
            inner.reset_session_metadata();
            inner.nickname = inner.requested_nickname.clone();
            inner.clid = 0;
            inner.packet_rx = packet_rx;
            inner.receive_error_rx = receive_error_rx;
            inner.close_rx = close_rx;
            inner.close_tx = close_tx_for_inner;
        }
    }

    pub(super) async fn connect_once(
        &self,
        is_reconnect: bool,
        attempt_number: u32,
        attempt_timeout: Option<Duration>,
        mut cancel_rx: Option<watch::Receiver<bool>>,
        signal: Option<&AbortSignal>,
    ) -> Result<(), Error> {
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }
        let disconnects_before = self.inner.lock().disconnect_seq;

        // Wait for any in-flight `disconnect()` goodbye/teardown to complete first.
        loop {
            let rx = self.inner.lock().leaving.clone();
            let Some(mut rx) = rx else { break };
            if *rx.borrow() {
                break;
            }
            if let Some(sig) = signal {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => {
                        return Err(Error::Teamspeak(
                            sig.reason().unwrap_or_else(|| "aborted".to_string()),
                        ));
                    }
                    res = rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            } else if let Some(cancel) = cancel_rx.as_mut() {
                if *cancel.borrow() {
                    return Err(Error::not_connected());
                }
                tokio::select! {
                    biased;
                    changed = cancel.changed() => {
                        if changed.is_err() || *cancel.borrow() {
                            return Err(Error::not_connected());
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

        // Wait for any prior session's `disconnected` event to finish delivering.
        loop {
            let rx = self.inner.lock().pending_disconnect_done.clone();
            let Some(mut rx) = rx else { break };
            if *rx.borrow() {
                break;
            }
            if let Some(sig) = signal {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => {
                        return Err(Error::Teamspeak(
                            sig.reason().unwrap_or_else(|| "aborted".to_string()),
                        ));
                    }
                    res = rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            } else if let Some(cancel) = cancel_rx.as_mut() {
                if *cancel.borrow() {
                    return Err(Error::not_connected());
                }
                tokio::select! {
                    biased;
                    changed = cancel.changed() => {
                        if changed.is_err() || *cancel.borrow() {
                            return Err(Error::not_connected());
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

        let (addr, socket_factory, trace) = {
            let inner = self.inner.lock();
            if inner.disconnect_seq != disconnects_before {
                return Err(Error::not_connected());
            }
            if is_reconnect && inner.stopped {
                return Err(Error::not_connected());
            }
            if inner.status != ClientStatus::Disconnected {
                return Err(Error::AlreadyConnected);
            }
            (
                inner.addr.clone(),
                inner.socket_factory.clone(),
                inner.trace.clone(),
            )
        };

        // Validate address before mutating any state or emitting events.
        crate::core::helpers::parse_connect_address(&addr)?;

        if !is_reconnect {
            let mut inner = self.inner.lock();
            inner.stopped = false;
        }

        self.reset_for_connect();

        let attempt_abort = AbortSignal::new();
        let (release_tx, release_rx) = watch::channel(false);
        struct ConnectReleaseGuard {
            tx: watch::Sender<bool>,
        }
        impl Drop for ConnectReleaseGuard {
            fn drop(&mut self) {
                let _ = self.tx.send(true);
            }
        }
        // Declared before the other attempt guards so it drops last right as
        // `connect_once` returns, letting `OrderedEventDispatcher` deliver
        // `Event::Connected` only after `connect().await` resumes.
        let _connect_release_guard = ConnectReleaseGuard {
            tx: release_tx.clone(),
        };
        let (waker_id, connect_rx) = {
            let mut inner = self.inner.lock();
            inner.status = ClientStatus::Connecting;
            inner.current_attempt_is_reconnect = is_reconnect;
            inner.attempt_abort = Some(attempt_abort.clone());
            inner.connect_release_rx = Some(release_rx);
            inner.connect_release_tx = Some(release_tx);
            inner.attempt_trace = Some(AttemptTrace::new(attempt_number, is_reconnect));
            inner.register_connected_waker()
        };
        struct AttemptAbortGuard {
            inner: Arc<Mutex<ClientInner>>,
            signal: AbortSignal,
        }
        impl Drop for AttemptAbortGuard {
            fn drop(&mut self) {
                self.signal.abort_with_reason("not connected");
                self.inner.lock().attempt_abort = None;
            }
        }
        let _attempt_abort_guard = AttemptAbortGuard {
            inner: Arc::clone(&self.inner),
            signal: attempt_abort.clone(),
        };

        let guard_sender = self.handler.lock().create_packet_sender();
        let mut attempt_guard = ConnectAttemptGuard {
            inner: Arc::clone(&self.inner),
            sender: guard_sender,
            waker_id,
            armed: true,
        };

        let deadline = attempt_timeout.map(|d| tokio::time::Instant::now() + d);

        let open_fut = async {
            call_hook(
                trace.as_ref().and_then(|t| t.resolve_start.as_ref()),
                || ResolveStartInfo {
                    attempt: attempt_number,
                    reconnect: is_reconnect,
                    addr: addr.clone(),
                },
            );
            let resolve_started = Instant::now();
            let resolved =
                resolve_addr_impl(&addr, &*self.resolver, Some(&attempt_abort), &*self.logger)
                    .await?;
            if attempt_abort.is_aborted() {
                return Err(Error::not_connected());
            }
            let resolve_duration_ms = resolve_started.elapsed().as_secs_f64() * 1000.0;
            let target_addr = resolved.target.clone();
            {
                let mut inner = self.inner.lock();
                if inner.status != ClientStatus::Connecting {
                    return Err(Error::not_connected());
                }
                if let Some(ref mut at) = inner.attempt_trace {
                    at.target = target_addr.clone();
                }
            }
            call_hook(trace.as_ref().and_then(|t| t.resolve_done.as_ref()), || {
                ResolveDoneInfo {
                    attempt: attempt_number,
                    reconnect: is_reconnect,
                    addr: addr.clone(),
                    target: target_addr.clone(),
                    source: resolved.source.clone(),
                    candidates: resolved.candidates.clone(),
                    error: resolved.error.clone(),
                    duration_ms: resolve_duration_ms,
                }
            });

            self.logger
                .info(&format!("connecting to server: {target_addr}"), &[]);
            {
                let mut inner = self.inner.lock();
                if inner.status != ClientStatus::Connecting {
                    return Err(Error::not_connected());
                }
                if let Some(ref mut at) = inner.attempt_trace {
                    at.connect_started_at = Some(Instant::now());
                }
            }
            call_hook(
                trace.as_ref().and_then(|t| t.connect_start.as_ref()),
                || ConnectStartInfo {
                    attempt: attempt_number,
                    reconnect: is_reconnect,
                    target: target_addr.clone(),
                },
            );
            let (socket, resolved_peer) = PacketHandler::bind_datagram_socket(
                &target_addr,
                socket_factory.as_ref(),
                Some(&attempt_abort),
            )
            .await?;
            let host = socket
                .peer_addr()
                .map(|peer| peer.ip().to_string())
                .unwrap_or_else(|_| resolved_peer.ip().to_string());
            let local_addr = socket
                .local_addr()
                .map(|sa| {
                    crate::client::discovery::resolver::join_host_port(
                        &sa.ip().to_string(),
                        sa.port(),
                    )
                })
                .unwrap_or_default();
            Ok((host, socket, local_addr))
        };

        let open_result: Result<
            (
                String,
                Arc<dyn crate::client::transport::DatagramSocket>,
                String,
            ),
            Error,
        > = race_open_phase(
            open_fut,
            &attempt_abort,
            signal,
            cancel_rx.as_mut(),
            deadline,
        )
        .await;

        let (connected_host, socket, local_addr) = match open_result {
            Ok(triple) => triple,
            Err(err) => {
                attempt_guard.disarm();
                let leaving_rx = {
                    let mut inner = self.inner.lock();
                    if inner.status == ClientStatus::Connecting {
                        inner.defer_events = true;
                        ClientInner::fail_connection_locked(
                            &mut LockRef::Guarded(&mut inner),
                            err.clone(),
                            None,
                        );
                        None
                    } else {
                        inner.leaving.clone()
                    }
                };
                Client::flush_deferred_events(&self.inner);
                if let Some(mut rx) = leaving_rx {
                    while !*rx.borrow() {
                        if rx.changed().await.is_err() {
                            break;
                        }
                    }
                }
                return Err(err);
            }
        };

        let (cancelled_outcome, connect_done_hook) = {
            let mut inner = self.inner.lock();
            let cancelled = inner.status != ClientStatus::Connecting
                || inner.stopped
                || attempt_abort.is_aborted()
                || signal.is_some_and(AbortSignal::is_aborted)
                || cancel_rx.as_ref().is_some_and(|c| *c.borrow());
            if cancelled {
                let abort_err = signal
                    .and_then(|s| {
                        s.is_aborted().then(|| {
                            Error::Teamspeak(s.reason().unwrap_or_else(|| "aborted".to_string()))
                        })
                    })
                    .unwrap_or(Error::not_connected());
                let leaving_rx = if inner.status == ClientStatus::Connecting {
                    inner.defer_events = true;
                    ClientInner::fail_connection_locked(
                        &mut LockRef::Guarded(&mut inner),
                        abort_err.clone(),
                        None,
                    );
                    None
                } else {
                    inner.leaving.clone()
                };
                (Some((abort_err, leaving_rx)), None)
            } else {
                inner.connected_host = Some(connected_host);
                let hook = inner.mark_connect_done(local_addr);
                (None, hook)
            }
        };
        if let Some((abort_err, leaving_rx)) = cancelled_outcome {
            attempt_guard.disarm();
            Client::flush_deferred_events(&self.inner);
            if let Some(mut rx) = leaving_rx {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            }
            return Err(abort_err);
        }
        if let Some(hook) = connect_done_hook {
            hook();
        }

        self.handler.lock().start_with_datagram_socket(socket);
        {
            let mut inner = self.inner.lock();
            if let Some(ref mut at) = inner.attempt_trace
                && at.phase == ConnectPhase::Open
            {
                at.phase = ConnectPhase::Handshake;
            }
        }

        let sender = self.handler.lock().create_packet_sender();
        let handle = Client::spawn_inbound_loop_parts(Arc::clone(&self.inner), sender);
        *self.bg_task.lock() = Some(handle);

        let wait_result = wait_handshake(connect_rx, deadline, cancel_rx, signal).await;
        attempt_guard.disarm();
        match wait_result {
            HandshakeWait::Settled(Ok(())) => Ok(()),
            HandshakeWait::Settled(Err(err)) => {
                if self.inner.lock().leaving.is_none() {
                    self.handler.lock().close();
                }
                Err(err)
            }
            HandshakeWait::TimedOut => {
                let err = Error::ConnectionTimeout;
                let sender = self.handler.lock().create_packet_sender();
                {
                    let mut inner = self.inner.lock();
                    inner.defer_events = true;
                    ClientInner::fail_connection_locked(
                        &mut LockRef::Guarded(&mut inner),
                        err.clone(),
                        Some(&sender),
                    );
                }
                Client::flush_deferred_events(&self.inner);
                self.handler.lock().close();
                Err(err)
            }
            HandshakeWait::Aborted(err) => {
                let sender = self.handler.lock().create_packet_sender();
                {
                    let mut inner = self.inner.lock();
                    inner.defer_events = true;
                    ClientInner::fail_connection_locked(
                        &mut LockRef::Guarded(&mut inner),
                        err.clone(),
                        Some(&sender),
                    );
                }
                Client::flush_deferred_events(&self.inner);
                self.handler.lock().close();
                Err(err)
            }
            HandshakeWait::Cancelled => {
                let sender = self.handler.lock().create_packet_sender();
                {
                    let mut inner = self.inner.lock();
                    inner.defer_events = true;
                    ClientInner::fail_connection_locked(
                        &mut LockRef::Guarded(&mut inner),
                        Error::not_connected(),
                        Some(&sender),
                    );
                }
                Client::flush_deferred_events(&self.inner);
                self.handler.lock().close();
                Err(Error::not_connected())
            }
        }
    }
}

async fn race_open_phase<F, T>(
    open_fut: F,
    attempt_abort: &AbortSignal,
    user_signal: Option<&AbortSignal>,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
    deadline: Option<tokio::time::Instant>,
) -> Result<T, Error>
where
    F: std::future::Future<Output = Result<T, Error>>,
{
    if let Some(sig) = user_signal
        && sig.is_aborted()
    {
        attempt_abort.abort();
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }
    if cancel_rx.as_ref().is_some_and(|c| *c.borrow()) || attempt_abort.is_aborted() {
        attempt_abort.abort();
        return Err(Error::not_connected());
    }

    let user_wait = async {
        match user_signal {
            Some(sig) => {
                sig.wait_for_abort().await;
                Error::Teamspeak(sig.reason().unwrap_or_else(|| "aborted".to_string()))
            }
            None => std::future::pending().await,
        }
    };
    let cancel_wait = async {
        match cancel_rx.as_mut() {
            Some(cancel) => loop {
                if *cancel.borrow() {
                    return Error::not_connected();
                }
                if cancel.changed().await.is_err() || *cancel.borrow() {
                    return Error::not_connected();
                }
            },
            None => std::future::pending().await,
        }
    };
    let deadline_wait = async {
        match deadline {
            Some(dl) => {
                tokio::time::sleep_until(dl).await;
                Error::ConnectionTimeout
            }
            None => std::future::pending().await,
        }
    };

    tokio::select! {
        biased;
        err = user_wait => {
            attempt_abort.abort();
            Err(err)
        }
        err = cancel_wait => {
            attempt_abort.abort();
            Err(err)
        }
        _ = attempt_abort.wait_for_abort() => Err(Error::not_connected()),
        err = deadline_wait => {
            attempt_abort.abort();
            Err(err)
        }
        res = open_fut => res,
    }
}

enum HandshakeWait {
    Settled(Result<(), Error>),
    TimedOut,
    Aborted(Error),
    Cancelled,
}

async fn wait_handshake(
    mut connect_rx: tokio::sync::oneshot::Receiver<Result<(), Error>>,
    deadline: Option<tokio::time::Instant>,
    mut cancel_rx: Option<watch::Receiver<bool>>,
    signal: Option<&AbortSignal>,
) -> HandshakeWait {
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return HandshakeWait::Aborted(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }

    let wait_inner = async {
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
                        return HandshakeWait::Settled(res.unwrap_or(Err(Error::not_connected())));
                    }
                }
            },
            (Some(dl), None) => {
                tokio::select! {
                    _ = tokio::time::sleep_until(dl) => HandshakeWait::TimedOut,
                    res = &mut connect_rx => {
                        HandshakeWait::Settled(res.unwrap_or(Err(Error::not_connected())))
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
                        return HandshakeWait::Settled(res.unwrap_or(Err(Error::not_connected())));
                    }
                }
            },
            (None, None) => {
                HandshakeWait::Settled(connect_rx.await.unwrap_or(Err(Error::not_connected())))
            }
        }
    };

    if let Some(sig) = signal {
        tokio::select! {
            biased;
            _ = sig.wait_for_abort() => HandshakeWait::Aborted(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            )),
            out = wait_inner => out,
        }
    } else {
        wait_inner.await
    }
}

pub(super) async fn run_reconnect_loop(
    ctx: ConnectContext,
    mut failure_id: u64,
    mut err: Error,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let (opts, trace) = {
        let inner = ctx.inner.lock();
        match inner.reconnect_options.clone() {
            Some(opts) => (opts, inner.trace.clone()),
            None => {
                drop(inner);
                finish_reconnect_loop(&ctx);
                return;
            }
        }
    };
    let policy = match resolve_backoff_policy(&opts) {
        Ok(policy) => policy,
        Err(policy_err) => {
            ctx.logger.error(
                &format!("invalid reconnect backoff policy: {policy_err}"),
                &[],
            );
            finish_reconnect_loop(&ctx);
            return;
        }
    };

    let mut attempt: u32 = 1;
    let mut made: u32 = 0;
    let mut stopped_by: Option<Option<Error>> = None;

    loop {
        if policy.max_attempts != 0 && attempt > policy.max_attempts {
            ctx.logger.warn(
                &format!("reconnect attempts exhausted ({})", policy.max_attempts),
                &[],
            );
            stopped_by = Some(Some(err.clone()));
            break;
        }

        let (stopped, should_continue, panicked) = {
            let mut inner = ctx.inner.lock();
            if inner.stopped {
                (true, false, false)
            } else {
                let retry = inner.evaluate_will_reconnect(&err, attempt, failure_id);
                let panicked = inner
                    .cached_retry_answer
                    .as_ref()
                    .is_some_and(|(_, _, _, p)| *p);
                (false, retry, panicked)
            }
        };
        if stopped {
            stopped_by = Some(None);
            break;
        }
        if !should_continue {
            if !panicked {
                ctx.logger
                    .info(&format!("not retrying (attempt {attempt}): {err}"), &[]);
            }
            stopped_by = Some(Some(err.clone()));
            break;
        }

        let delay = backoff_delay(&policy, attempt);
        let delay_ms = delay.as_millis() as u64;
        ctx.logger.info(
            &format!("reconnecting (attempt {attempt}, delay {delay_ms}ms)"),
            &[],
        );
        call_hook(
            trace.as_ref().and_then(|t| t.reconnect_scheduled.as_ref()),
            || ReconnectScheduledInfo {
                attempt,
                delay_ms,
                cause: err.clone(),
            },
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
            stopped_by = Some(None);
            break;
        }

        {
            let mut inner = ctx.inner.lock();
            if inner.stopped {
                stopped_by = Some(None);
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
            inner.last_attempt_failure_id = None;
            inner.last_drop = None;
        }

        made = made.saturating_add(1);
        let attempt_result = ctx
            .connect_once(
                true,
                attempt,
                Some(Duration::from_millis(RECONNECT_ATTEMPT_TIMEOUT_MS)),
                Some(cancel_rx.clone()),
                None,
            )
            .await;

        match attempt_result {
            Ok(()) => {
                let (still_connected, dropped, stopped) = {
                    let mut inner = ctx.inner.lock();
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
                    stopped_by = Some(None);
                    break;
                }
                let (dropped_id, dropped_cause) = match dropped {
                    Some((id, cause)) => (id, cause),
                    None => (
                        ctx.inner.lock().next_failure_id(),
                        Error::Teamspeak("connection closed".into()),
                    ),
                };
                failure_id = dropped_id;
                err = dropped_cause;
            }
            Err(Error::AlreadyConnected) => {
                ctx.logger.info(
                    &format!("reconnect loop ended: connected by other means (attempt {attempt})"),
                    &[],
                );
                break;
            }
            Err(retry_err) => {
                let (stopped, next_id) = {
                    let mut inner = ctx.inner.lock();
                    let id = inner
                        .last_attempt_failure_id
                        .take()
                        .unwrap_or_else(|| inner.next_failure_id());
                    (inner.stopped, id)
                };
                if stopped {
                    stopped_by = Some(None);
                    break;
                }
                failure_id = next_id;
                err = retry_err;
            }
        }

        attempt = attempt.saturating_add(1);
    }

    if let Some(cause) = stopped_by {
        call_hook(
            trace.as_ref().and_then(|t| t.reconnect_stopped.as_ref()),
            || ReconnectStoppedInfo {
                attempts: made,
                cause,
            },
        );
    }

    finish_reconnect_loop(&ctx);
}

fn finish_reconnect_loop(ctx: &ConnectContext) {
    let mut inner = ctx.inner.lock();
    inner.reconnecting = false;
    inner.loop_attempt = 0;
    inner.last_attempt_failure_id = None;
    inner.cached_retry_answer = None;
    inner.reconnect_cancel_tx = None;
    inner.reconnect_task = None;
}

impl ClientInner {
    pub(super) fn evaluate_will_reconnect(
        &mut self,
        cause: &Error,
        attempt: u32,
        failure_id: u64,
    ) -> bool {
        let Some(ref opts) = self.reconnect_options else {
            return false;
        };
        if self.stopped {
            return false;
        }
        let Ok(policy) = resolve_backoff_policy(opts) else {
            return false;
        };
        if policy.max_attempts != 0 && attempt > policy.max_attempts {
            return false;
        }
        if let Some((cached_attempt, cached_failure_id, cached_retry, _)) = self.cached_retry_answer
            && cached_attempt == attempt
            && cached_failure_id == failure_id
        {
            return cached_retry;
        }
        let mut panicked = false;
        let retry = match &opts.should_retry {
            Some(pred) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pred(cause, attempt)
                })) {
                    Ok(v) => v,
                    Err(_) => {
                        self.logger
                            .error("should_retry panicked; not reconnecting", &[]);
                        panicked = true;
                        false
                    }
                }
            }
            None => crate::core::reconnect::default_client_should_retry(cause),
        };
        self.cached_retry_answer = Some((attempt, failure_id, retry, panicked));
        retry
    }

    pub(super) fn maybe_spawn_reconnect(&mut self, failure_id: u64, cause: Error) {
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
        self.reconnect_task = Some(tokio::spawn(run_reconnect_loop(
            ctx, failure_id, cause, cancel_rx,
        )));
    }
}
