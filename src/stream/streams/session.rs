//! Outbound `publish` and `watch` session flows, abort/timeout racing, and cancellation cleanup.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::client::ClientStatus;

use super::super::errors::{StreamEndedError, StreamError, StreamTransportUnsupportedError};
use super::super::peer::StreamView;
use super::super::published::PublishedStream;
use super::super::types::{
    PeerCloseCause, PeerClosed, PublishOptions, StreamEndCause, StreamInfo, StreamTransport,
    WatchOptions, WatchTarget,
};
use super::super::wire::{build_join_command, build_setup_command, stream_info_from};
use super::{
    ANNOUNCE_WINDOW_MS, DEFAULT_PUBLISH_TIMEOUT_MS, DEFAULT_WATCH_TIMEOUT_MS, PublishAttempt,
    StreamsInner, WatchEntry, translate_stream_error,
};

impl StreamsInner {
    pub(super) async fn publish(
        self: &Arc<Self>,
        options: PublishOptions,
    ) -> Result<PublishedStream, StreamError> {
        self.assert_usable()?;
        let cmd = build_setup_command(&options)?;
        if options
            .abort
            .as_ref()
            .is_some_and(crate::AbortSignal::is_aborted)
        {
            return Err(StreamError::Aborted);
        }
        self.assert_usable()?;

        let timeout_ms = options.timeout_ms.unwrap_or(DEFAULT_PUBLISH_TIMEOUT_MS);
        let (tx, rx) = oneshot::channel();
        let attempt = Arc::new(PublishAttempt {
            tx: Mutex::new(Some(tx)),
            abandoned: Mutex::new(false),
            reset: Mutex::new(false),
        });
        let attempt_id = {
            let mut state = self.state.lock().unwrap();
            state.next_attempt_id = state.next_attempt_id.wrapping_add(1);
            let id = state.next_attempt_id;
            state.publishing.insert(id, Arc::clone(&attempt));
            id
        };

        let streams = Arc::clone(self);
        let setup_attempt = Arc::clone(&attempt);
        let setup_timeout = timeout_ms.saturating_add(ANNOUNCE_WINDOW_MS);
        tokio::spawn(async move {
            streams
                .run_setup(attempt_id, setup_attempt, &cmd, setup_timeout)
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
            Ok(published) => Ok(published),
            Err(err) => {
                *attempt.abandoned.lock().unwrap() = true;
                Err(err)
            }
        }
    }

    async fn run_setup(
        self: Arc<Self>,
        attempt_id: u64,
        attempt: Arc<PublishAttempt>,
        cmd: &str,
        timeout_ms: u64,
    ) {
        let Some(handle) = self.client.upgrade() else {
            self.state.lock().unwrap().publishing.remove(&attempt_id);
            attempt.resolve(Err(StreamError::NotConnected));
            return;
        };
        let rows = match handle.exec_command_for_stream(cmd, timeout_ms, None).await {
            Ok(rows) => rows,
            Err(err) => {
                self.state.lock().unwrap().publishing.remove(&attempt_id);
                attempt.resolve(Err(translate_stream_error(err, None)));
                return;
            }
        };

        let mut orphan_to_end: Option<String> = None;
        let resolved: Option<Result<PublishedStream, StreamError>> = {
            let mut state = self.state.lock().unwrap();
            state.publishing.remove(&attempt_id);

            let mut found: Option<StreamInfo> = None;
            for row in &rows {
                let existing = row.get("id").and_then(|id| state.infos.get(id));
                if let Some(info) = stream_info_from(row, existing) {
                    found = Some(info);
                }
            }

            if *attempt.reset.lock().unwrap() {
                if let Some(info) = found {
                    if handle.status() == ClientStatus::Connected {
                        let streams = Arc::clone(&self);
                        self.spawn_best_effort(
                            async move { streams.stop_on_server(&info.id, 0).await },
                        );
                    }
                }
                None
            } else if let Some(info) = found {
                if *attempt.abandoned.lock().unwrap() {
                    state.orphans.insert(info.id.clone());
                    orphan_to_end = Some(info.id);
                    None
                } else if state.stopped.contains(&info.id) {
                    Some(Err(StreamEndedError {
                        stream_id: info.id,
                        cause: None,
                    }
                    .into()))
                } else {
                    Some(Ok(self.adopt(&mut state, info)))
                }
            } else {
                Some(Err(StreamError::Client(crate::Error::Teamspeak(
                    "the server answered setupstream with no stream".to_string(),
                ))))
            }
        };

        if let Some(id) = orphan_to_end {
            self.end_stream(&id, 0, StreamEndCause::Stopped);
            let streams = Arc::clone(&self);
            self.spawn_best_effort(async move { streams.stop_on_server(&id, 0).await });
        }
        if let Some(res) = resolved {
            attempt.resolve(res);
        }
    }

    pub(super) async fn watch(
        self: &Arc<Self>,
        target: WatchTarget<'_>,
        options: WatchOptions,
    ) -> Result<StreamView, StreamError> {
        self.assert_usable()?;
        let (id, known) = match target {
            WatchTarget::Id(id) => (
                id.to_string(),
                self.state.lock().unwrap().infos.get(id).cloned(),
            ),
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
        if options
            .abort
            .as_ref()
            .is_some_and(crate::AbortSignal::is_aborted)
        {
            return Err(StreamError::Aborted);
        }

        let streamer = known.client_id;
        let cmd = build_join_command(&id, streamer, &options.message, false)?;
        let (tx, mut rx) = oneshot::channel();
        let token = {
            let mut state = self.state.lock().unwrap();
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

        let timeout_ms = options.timeout_ms.unwrap_or(DEFAULT_WATCH_TIMEOUT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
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

        let send_outcome = run_with_timeout_and_abort(
            self.send_checked_command(&cmd, Some(&id), timeout_ms, Some(&sent_flag)),
            deadline,
            options.abort.as_ref(),
            "joinstreamrequest",
        )
        .await;

        let final_outcome = match send_outcome {
            Ok(()) => {
                run_with_timeout_and_abort(
                    async {
                        (&mut rx)
                            .await
                            .unwrap_or_else(|_| Err(StreamError::NotConnected))
                    },
                    deadline,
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
                    .unwrap()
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
                    let mut state = self.state.lock().unwrap();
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
                            streams.leave_on_server(&leave_id, streamer).await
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
            let Ok(mut state) = self.streams.state.lock() else {
                return;
            };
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
            let fut = async move { streams.leave_on_server(&leave_id, streamer).await };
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
    match abort {
        Some(signal) => {
            tokio::select! {
                res = fut => res,
                _ = tokio::time::sleep_until(deadline) => Err(StreamError::Client(crate::Error::CommandTimeout {
                    command: command.to_string(),
                })),
                _ = signal.wait_for_abort() => Err(StreamError::Aborted),
            }
        }
        None => {
            tokio::select! {
                res = fut => res,
                _ = tokio::time::sleep_until(deadline) => Err(StreamError::Client(crate::Error::CommandTimeout {
                    command: command.to_string(),
                })),
            }
        }
    }
}
