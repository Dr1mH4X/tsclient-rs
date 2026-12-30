//! Control-plane command dispatch, member stream discovery, and gone-grace timers.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::ServerView;
use crate::client::ClientStatus;
use crate::client::capabilities::ServerCapabilities;
use crate::core::command::{CommandOptions, CommandRequest, encode_request};

use super::super::errors::{StreamError, StreamsUnsupportedError, is_not_connected_client_error};
use super::super::types::{StreamEndCause, StreamsEvent};
use super::super::wire::{encode_checked_request, info_request, join_request, stop_request};
use super::{GoneTimerEntry, StreamsInner, server_error_of, translate_stream_error};

impl StreamsInner {
    pub(super) fn report(&self, error: StreamError) {
        let _ = self.hub.emit(StreamsEvent::Error(error));
    }

    pub(super) fn capabilities(&self) -> ServerCapabilities {
        self.client.server_capabilities()
    }

    pub(super) fn supported(&self) -> bool {
        self.capabilities().supports_stream_p2p()
    }

    pub(super) fn assert_usable(&self) -> Result<(), StreamError> {
        if self.state.lock().disposed {
            return Err(StreamError::Disposed);
        }
        let caps = self.capabilities();
        if caps.supports_stream_p2p() {
            Ok(())
        } else {
            Err(StreamsUnsupportedError {
                family: caps.family,
                version: caps.version,
                extensions: caps.extensions,
            }
            .into())
        }
    }

    pub(super) async fn send_checked_request(
        &self,
        request: CommandRequest,
        cmd: &str,
        stream_id: Option<&str>,
        default_timeout_ms: u64,
        sent_flag: Option<Arc<AtomicBool>>,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        if let Some(sig) = options.and_then(|o| o.signal.as_ref())
            && sig.is_aborted()
        {
            return Err(StreamError::Aborted(sig.reason()));
        }
        self.client
            .exec_command(request, cmd, default_timeout_ms, sent_flag, options)
            .await
            .map(|_| ())
            .map_err(|err| {
                if let Some(sig) = options.and_then(|o| o.signal.as_ref())
                    && sig.is_aborted()
                {
                    StreamError::Aborted(sig.reason())
                } else {
                    translate_stream_error(err, stream_id)
                }
            })
    }

    pub(super) async fn stop_on_server(
        &self,
        stream_id: &str,
        reason: u32,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        if let Some(sig) = options.and_then(|o| o.signal.as_ref())
            && sig.is_aborted()
        {
            return Err(StreamError::Aborted(sig.reason()));
        }
        let request = stop_request(stream_id, reason);
        let cmd = encode_request(&request, |password| password.to_string())?;
        match self
            .client
            .exec_command(
                request,
                &cmd,
                crate::core::api::CMD_TIMEOUT_MS,
                None,
                options,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => {
                if let Some(sig) = options.and_then(|o| o.signal.as_ref())
                    && sig.is_aborted()
                {
                    return Err(StreamError::Aborted(sig.reason()));
                }
                if is_not_connected_client_error(&err) {
                    return Err(StreamError::NotConnected);
                }
                if let Some(server_err) = server_error_of(&err)
                    && server_err.error_code() == Some(crate::ErrorCode::StreamNotFound)
                {
                    return Ok(());
                }
                Err(StreamError::Client(err))
            }
        }
    }

    pub(super) async fn leave_on_server(
        &self,
        stream_id: &str,
        streamer: i32,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        let request = join_request(stream_id, streamer, "", true);
        let cmd = encode_checked_request(&request)?;
        match self
            .send_checked_request(
                request,
                &cmd,
                Some(stream_id),
                crate::core::api::CMD_TIMEOUT_MS,
                None,
                options,
            )
            .await
        {
            Ok(()) | Err(StreamError::Ended(_)) | Err(StreamError::NotConnected) => Ok(()),
            Err(err) => Err(err),
        }
    }

    pub(super) fn spawn_best_effort<F>(self: &Arc<Self>, fut: F)
    where
        F: std::future::Future<Output = Result<(), StreamError>> + Send + 'static,
    {
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            self.spawn_best_effort_on(&rt, fut);
        }
    }

    pub(super) fn spawn_best_effort_on<F>(self: &Arc<Self>, rt: &tokio::runtime::Handle, fut: F)
    where
        F: std::future::Future<Output = Result<(), StreamError>> + Send + 'static,
    {
        let weak = Arc::downgrade(self);
        rt.spawn(async move {
            if let Err(err) = fut.await
                && !err.is_not_connected()
                && let Some(streams) = weak.upgrade()
            {
                streams.report(err);
            }
        });
    }

    pub(super) fn discover(self: &Arc<Self>, clid: i32) {
        if clid == 0
            || clid == self.client.client_id()
            || !self.supported()
            || self.client.status() != ClientStatus::Connected
        {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        {
            let mut state = self.state.lock();
            if state.disposed || !state.asked.insert(clid) {
                return;
            }
        }
        let request = info_request(clid);
        let Ok(cmd) = encode_checked_request(&request) else {
            self.state.lock().asked.remove(&clid);
            return;
        };
        let backend = self.client.clone();
        let weak = Arc::downgrade(self);
        rt.spawn(async move {
            let res = backend
                .exec_command(request, &cmd, crate::core::api::CMD_TIMEOUT_MS, None, None)
                .await;
            if let Err(err) = res
                && let Some(streams) = weak.upgrade()
            {
                streams.state.lock().asked.remove(&clid);
                if !is_not_connected_client_error(&err) {
                    streams.report(StreamError::Client(err));
                }
            }
        });
    }

    /// Scan clients already present in `view` on attachment (matching JS `client.view !== undefined`,
    /// regardless of whether the initial `channellistfinished` snapshot has settled yet).
    pub(super) fn scan_initial_view(self: &Arc<Self>, view: &ServerView) {
        for entry in view.clients() {
            if entry.is_streaming == Some(true) {
                self.discover(entry.id);
            }
        }
    }

    pub(super) fn forget(self: &Arc<Self>, clid: i32) {
        if clid == 0 {
            return;
        }
        let mut state = self.state.lock();
        state.asked.remove(&clid);
        if state.disposed
            || state.gone_timers.contains_key(&clid)
            || !state.has_streams_for_client(clid)
        {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        state.next_gone_token = state.next_gone_token.wrapping_add(1);
        let token = state.next_gone_token;
        let weak = Arc::downgrade(self);
        let grace = self.gone_grace;
        let join = rt.spawn(async move {
            tokio::time::sleep(grace).await;
            if let Some(streams) = weak.upgrade() {
                streams.expire_gone(clid, token);
            }
        });
        state.gone_timers.insert(
            clid,
            GoneTimerEntry {
                token,
                handle: join,
            },
        );
    }

    pub(super) fn expire_gone(&self, clid: i32, token: u64) {
        let stream_ids: Vec<String> = {
            let mut state = self.state.lock();
            if state
                .gone_timers
                .get(&clid)
                .is_none_or(|entry| entry.token != token)
            {
                return;
            }
            state.gone_timers.remove(&clid);
            if clid == 0 {
                return;
            }
            state
                .infos
                .values()
                .filter(|info| info.client_id == clid)
                .map(|info| info.id.clone())
                .collect()
        };
        for id in stream_ids {
            self.end_stream(&id, 0, StreamEndCause::Gone);
        }
    }

    pub(super) fn cancel_gone(&self, clid: i32) {
        let timer = self.state.lock().gone_timers.remove(&clid);
        if let Some(entry) = timer {
            entry.handle.abort();
        }
    }
}
