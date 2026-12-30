//! Outbound `publish` and `watch` session flows, abort/timeout racing, and cancellation cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::client::ClientStatus;
use crate::core::command::{CommandOptions, CommandRequest};

use super::super::errors::{StreamEndedError, StreamError, StreamTransportUnsupportedError};
use super::super::peer::StreamView;
use super::super::published::PublishedStream;
use super::super::types::{
    PeerCloseCause, PeerClosed, PublishOptions, StreamEndCause, StreamInfo, StreamTransport,
    WatchOptions, WatchTarget,
};
use super::super::wire::{encode_checked_request, join_request, setup_request, stream_info_from};
use super::{
    ANNOUNCE_WINDOW_MS, DEFAULT_PUBLISH_TIMEOUT_MS, DEFAULT_WATCH_TIMEOUT_MS, PublishAttempt,
    StreamsInner, WatchEntry, translate_stream_error,
};

struct PublishGuard {
    streams: Arc<StreamsInner>,
    attempt: Arc<PublishAttempt>,
    rt: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl PublishGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

fn abandon_publish_attempt(
    streams: &Arc<StreamsInner>,
    attempt: &Arc<PublishAttempt>,
    rt: Option<&tokio::runtime::Handle>,
) {
    let adopted_id = {
        let mut st = attempt.state.lock();
        st.abandoned = true;
        st.tx.take();
        st.adopted_id.take()
    };
    if let Some(id) = adopted_id {
        streams.state.lock().orphans.insert(id.clone());
        streams.end_stream(&id, 0, StreamEndCause::Stopped);
        let s = Arc::clone(streams);
        let fut = async move { s.stop_on_server(&id, 0, None).await };
        if let Ok(curr_rt) = tokio::runtime::Handle::try_current() {
            streams.spawn_best_effort_on(&curr_rt, fut);
        } else if let Some(rt) = rt {
            streams.spawn_best_effort_on(rt, fut);
        }
    }
}

impl Drop for PublishGuard {
    fn drop(&mut self) {
        if self.armed {
            abandon_publish_attempt(&self.streams, &self.attempt, self.rt.as_ref());
        }
    }
}

impl StreamsInner {
    pub(super) async fn publish(
        self: &Arc<Self>,
        options: PublishOptions,
    ) -> Result<PublishedStream, StreamError> {
        self.assert_usable()?;
        let request = setup_request(&options)?;
        let cmd = encode_checked_request(&request)?;
        if let Some(sig) = options.abort.as_ref()
            && sig.is_aborted()
        {
            return Err(StreamError::Aborted(sig.reason()));
        }
        self.assert_usable()?;

        let timeout_ms = options.timeout_ms.unwrap_or(DEFAULT_PUBLISH_TIMEOUT_MS);
        let (tx, rx) = oneshot::channel();
        let attempt = Arc::new(PublishAttempt::new(tx));
        let attempt_id = {
            let mut state = self.state.lock();
            state.next_attempt_id = state.next_attempt_id.wrapping_add(1);
            let id = state.next_attempt_id;
            state.publishing.insert(id, Arc::clone(&attempt));
            id
        };

        let mut publish_guard = PublishGuard {
            streams: Arc::clone(self),
            attempt: Arc::clone(&attempt),
            rt: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        };

        let streams = Arc::clone(self);
        let setup_attempt = Arc::clone(&attempt);
        let setup_timeout = timeout_ms.saturating_add(ANNOUNCE_WINDOW_MS);
        tokio::spawn(async move {
            streams
                .run_setup(attempt_id, setup_attempt, request, &cmd, setup_timeout)
                .await;
        });

        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        let wait_outcome = run_with_timeout_and_abort(
            async { rx.await.unwrap_or_else(|_| Err(StreamError::NotConnected)) },
            deadline,
            options.abort.as_ref(),
            "setupstream",
        )
        .await;

        match wait_outcome {
            Ok(published) => {
                publish_guard.disarm();
                Ok(published)
            }
            Err(err) => {
                publish_guard.disarm();
                abandon_publish_attempt(self, &attempt, publish_guard.rt.as_ref());
                Err(err)
            }
        }
    }

    async fn run_setup(
        self: Arc<Self>,
        attempt_id: u64,
        attempt: Arc<PublishAttempt>,
        request: CommandRequest,
        cmd: &str,
        timeout_ms: u64,
    ) {
        let rows = match self
            .client
            .exec_command(request, cmd, timeout_ms, None, None)
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                self.state.lock().publishing.remove(&attempt_id);
                attempt.resolve(Err(translate_stream_error(err, None)));
                return;
            }
        };

        let mut orphan_to_end: Option<String> = None;
        let mut reset_stop_id: Option<String> = None;
        let mut emit_event: Option<super::super::types::StreamsEvent> = None;
        let mut resolve_tx: Option<oneshot::Sender<Result<PublishedStream, StreamError>>> = None;
        let mut resolve_val: Option<Result<PublishedStream, StreamError>> = None;

        {
            let mut state = self.state.lock();
            state.publishing.remove(&attempt_id);

            let mut found: Option<StreamInfo> = None;
            for row in &rows {
                let existing = row.get("id").and_then(|id| state.infos.get(id));
                if let Some(info) = stream_info_from(row, existing) {
                    found = Some(info);
                }
            }

            let mut attempt_state = attempt.state.lock();
            if attempt_state.reset {
                if let Some(info) = found
                    && self.client.status() == ClientStatus::Connected
                {
                    reset_stop_id = Some(info.id);
                }
            } else if let Some(info) = found {
                if attempt_state.abandoned {
                    state.orphans.insert(info.id.clone());
                    orphan_to_end = Some(info.id);
                } else if state.stopped.contains(&info.id) {
                    resolve_tx = attempt_state.tx.take();
                    resolve_val = Some(Err(StreamEndedError {
                        stream_id: info.id,
                        cause: None,
                    }
                    .into()));
                } else {
                    let (published, event) = self.adopt(&mut state, info);
                    attempt_state.adopted_id = Some(published.id().to_string());
                    emit_event = event;
                    resolve_tx = attempt_state.tx.take();
                    resolve_val = Some(Ok(published));
                }
            } else {
                resolve_tx = attempt_state.tx.take();
                resolve_val = Some(Err(StreamError::Client(crate::Error::Teamspeak(
                    "the server answered setupstream with no stream".to_string(),
                ))));
            }
        }

        if let Some(ev) = emit_event {
            let _ = self.hub.emit(ev);
        }
        if let Some(id) = reset_stop_id {
            let streams = Arc::clone(&self);
            self.spawn_best_effort(async move { streams.stop_on_server(&id, 0, None).await });
        }
        if let Some(id) = orphan_to_end {
            self.end_stream(&id, 0, StreamEndCause::Stopped);
            let streams = Arc::clone(&self);
            self.spawn_best_effort(async move { streams.stop_on_server(&id, 0, None).await });
        }
        if let (Some(tx), Some(val)) = (resolve_tx, resolve_val)
            && let Err(Ok(_)) = tx.send(val)
        {
            abandon_publish_attempt(&self, &attempt, None);
        }
    }

    pub(super) async fn watch(
        self: &Arc<Self>,
        target: WatchTarget<'_>,
        options: WatchOptions,
    ) -> Result<StreamView, StreamError> {
        // Exact validation order matching JS `streams.ts:397-412, 471`:
        // assert_usable -> known -> transport -> watching -> abort -> payload size.
        self.assert_usable()?;
        let (id, known) = match target {
            WatchTarget::Id(id) => (id.to_string(), self.state.lock().infos.get(id).cloned()),
            WatchTarget::Info(info) => (info.id.clone(), Some(info.clone())),
        };
        let Some(known) = known else {
            return Err(StreamEndedError {
                stream_id: id,
                cause: None,
            }
            .into());
        };
        if let Some(StreamTransport::Unknown(mode)) = known.transport {
            return Err(StreamTransportUnsupportedError {
                stream_id: id,
                transport: mode,
            }
            .into());
        }
        if self.state.lock().watching.contains_key(&id) {
            return Err(StreamError::Client(crate::Error::Teamspeak(format!(
                "already watching stream {id}"
            ))));
        }
        if let Some(sig) = options.abort.as_ref()
            && sig.is_aborted()
        {
            return Err(StreamError::Aborted(sig.reason()));
        }

        let streamer = known.client_id;
        let request = join_request(&id, streamer, &options.message, false);
        let cmd = encode_checked_request(&request)?;
        let (tx, mut rx) = oneshot::channel();
        let token = {
            let mut state = self.state.lock();
            if state.watching.contains_key(&id) {
                return Err(StreamError::Client(crate::Error::Teamspeak(format!(
                    "already watching stream {id}"
                ))));
            }
            state.closed_views.remove(&id);
            state.next_watch_token = state.next_watch_token.wrapping_add(1);
            let token = state.next_watch_token;
            state.watching.insert(
                id.clone(),
                WatchEntry {
                    token,
                    streamer,
                    early: Vec::new(),
                    overflowed: false,
                    view: None,
                    settled_tx: Some(tx),
                },
            );
            token
        };

        let sent_flag = Arc::new(AtomicBool::new(false));
        let mut guard = WatchGuard {
            streams: Arc::clone(self),
            id: id.clone(),
            streamer,
            token,
            sent_flag: Arc::clone(&sent_flag),
            rt: tokio::runtime::Handle::try_current().ok(),
            armed: true,
        };

        // Match JS: `joinstreamrequest` uses the default command timeout (10s), and then
        // `options.timeout_ms` (default 60s) bounds waiting for the publisher's decision.
        let send_cmd_opts = options.abort.as_ref().map(|sig| CommandOptions {
            signal: Some(sig.clone()),
            ..Default::default()
        });
        let send_outcome = self
            .send_checked_request(
                request,
                &cmd,
                Some(&id),
                crate::core::api::CMD_TIMEOUT_MS,
                Some(Arc::clone(&sent_flag)),
                send_cmd_opts.as_ref(),
            )
            .await;

        let final_outcome = match send_outcome {
            Ok(()) => {
                sent_flag.store(true, Ordering::Release);
                let wait_timeout_ms = options.timeout_ms.unwrap_or(DEFAULT_WATCH_TIMEOUT_MS);
                let wait_deadline =
                    tokio::time::Instant::now() + Duration::from_millis(wait_timeout_ms);
                run_with_timeout_and_abort(
                    async {
                        (&mut rx)
                            .await
                            .unwrap_or_else(|_| Err(StreamError::NotConnected))
                    },
                    wait_deadline,
                    options.abort.as_ref(),
                    "joinstreamrequest",
                )
                .await
            }
            Err(err) => Err(err),
        };

        match final_outcome {
            Ok(view) => {
                guard.disarm();
                Ok(view)
            }
            Err(err) => {
                let existing_view = self
                    .state
                    .lock()
                    .watching
                    .get(&id)
                    .filter(|w| w.token == token)
                    .and_then(|w| w.view.clone());
                if let Some(view) = existing_view {
                    guard.disarm();
                    return Ok(view);
                }
                if !matches!(err, StreamError::Ended(_))
                    && let Ok(settled) = rx.try_recv()
                {
                    guard.disarm();
                    return settled;
                }

                let was_pending = {
                    let mut state = self.state.lock();
                    if state
                        .watching
                        .get(&id)
                        .is_some_and(|entry| entry.token == token)
                    {
                        state.watching.remove(&id);
                        true
                    } else {
                        false
                    }
                };
                guard.disarm();
                if let StreamError::Ended(_) = &err {
                    if was_pending {
                        self.end_stream(&id, 0, StreamEndCause::Gone);
                    }
                } else {
                    let answered = matches!(
                        err,
                        StreamError::JoinDenied(_)
                            | StreamError::NotConnected
                            | StreamError::Client(crate::Error::ServerError { .. })
                    );
                    if was_pending && sent_flag.load(Ordering::Acquire) && !answered {
                        let streams = Arc::clone(self);
                        let leave_id = id.clone();
                        self.spawn_best_effort(async move {
                            streams.leave_on_server(&leave_id, streamer, None).await
                        });
                    }
                }
                Err(err)
            }
        }
    }
}

struct WatchGuard {
    streams: Arc<StreamsInner>,
    id: String,
    streamer: i32,
    token: u64,
    sent_flag: Arc<AtomicBool>,
    rt: Option<tokio::runtime::Handle>,
    armed: bool,
}

impl WatchGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WatchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let (removed_pending, unreturned_view) = {
            let mut state = self.streams.state.lock();
            let Some(entry) = state.watching.get(&self.id) else {
                return;
            };
            if entry.token != self.token {
                return;
            }
            let mut entry = state.watching.remove(&self.id).expect("checked present");
            if let Some(view) = entry.view.take() {
                state.closed_views.insert(self.id.clone());
                (false, Some(view))
            } else {
                (true, None)
            }
        };
        let has_unreturned_view = unreturned_view.is_some();
        if let Some(view) = unreturned_view {
            view.inner.end(PeerClosed {
                cause: PeerCloseCause::Closed,
                reason: None,
            });
        }
        if has_unreturned_view || (removed_pending && self.sent_flag.load(Ordering::Acquire)) {
            let streams = Arc::clone(&self.streams);
            let leave_id = self.id.clone();
            let streamer = self.streamer;
            let fut = async move { streams.leave_on_server(&leave_id, streamer, None).await };
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                self.streams.spawn_best_effort_on(&rt, fut);
            } else if let Some(rt) = self.rt.as_ref() {
                self.streams.spawn_best_effort_on(rt, fut);
            }
        }
    }
}

async fn run_with_timeout_and_abort<F, T>(
    fut: F,
    deadline: tokio::time::Instant,
    abort: Option<&crate::AbortSignal>,
    command: &str,
) -> Result<T, StreamError>
where
    F: std::future::Future<Output = Result<T, StreamError>>,
{
    if let Some(sig) = abort
        && sig.is_aborted()
    {
        return Err(StreamError::Aborted(sig.reason()));
    }
    match abort {
        Some(signal) => {
            tokio::select! {
                biased;
                _ = signal.wait_for_abort() => Err(StreamError::Aborted(signal.reason())),
                res = fut => res,
                _ = tokio::time::sleep_until(deadline) => Err(StreamError::Client(crate::Error::CommandTimeout {
                    command: command.to_string(),
                })),
            }
        }
        None => {
            tokio::select! {
                biased;
                res = fut => res,
                _ = tokio::time::sleep_until(deadline) => Err(StreamError::Client(crate::Error::CommandTimeout {
                    command: command.to_string(),
                })),
            }
        }
    }
}
