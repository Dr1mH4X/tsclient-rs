//! Control-plane command dispatch, member stream discovery, refresh cooldown, and gone-grace timers.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use crate::client::capabilities::{ServerCapabilities, unknown_server_capabilities};
use crate::client::{ClientHandle, ClientStatus};
use crate::core::command::CommandOptions;
use crate::{AbortSignal, ViewStatus};

use super::super::errors::{StreamError, StreamsUnsupportedError, is_not_connected_client_error};
use super::super::types::{StreamEndCause, StreamsEvent};
use super::super::wire::{build_info_command, build_join_command, build_stop_command};
use super::{GoneTimerEntry, StreamsInner, StreamsState, server_error_of, translate_stream_error};

impl StreamsInner {
    pub(super) fn report(&self, error: StreamError) {
        let _ = self.hub.emit(StreamsEvent::Error(error));
    }

    pub(super) fn capabilities(&self) -> ServerCapabilities {
        self.client
            .upgrade()
            .map(|h| h.server_capabilities())
            .unwrap_or_else(unknown_server_capabilities)
    }

    pub(super) fn supported(&self) -> bool {
        self.capabilities().supports_stream_p2p()
    }

    pub(super) fn assert_usable(&self) -> Result<(), StreamError> {
        if self.state.lock().unwrap().disposed {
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

    pub(super) async fn send_checked_command(
        &self,
        cmd: &str,
        stream_id: Option<&str>,
        default_timeout_ms: u64,
        sent_flag: Option<&AtomicBool>,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        if options
            .and_then(|o| o.signal.as_ref())
            .is_some_and(AbortSignal::is_aborted)
        {
            return Err(StreamError::Aborted);
        }
        let Some(handle) = self.client.upgrade() else {
            return Err(StreamError::NotConnected);
        };
        handle
            .exec_command_for_stream(cmd, default_timeout_ms, sent_flag, options)
            .await
            .map(|_| ())
            .map_err(|err| {
                if options
                    .and_then(|o| o.signal.as_ref())
                    .is_some_and(AbortSignal::is_aborted)
                {
                    StreamError::Aborted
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
        if options
            .and_then(|o| o.signal.as_ref())
            .is_some_and(AbortSignal::is_aborted)
        {
            return Err(StreamError::Aborted);
        }
        let Some(handle) = self.client.upgrade() else {
            return Err(StreamError::NotConnected);
        };
        let cmd = build_stop_command(stream_id, reason)?;
        match handle
            .exec_command_for_stream(&cmd, crate::core::api::CMD_TIMEOUT_MS, None, options)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => {
                if options
                    .and_then(|o| o.signal.as_ref())
                    .is_some_and(AbortSignal::is_aborted)
                {
                    return Err(StreamError::Aborted);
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
        let cmd = build_join_command(stream_id, streamer, "", true)?;
        match self
            .send_checked_command(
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

    pub(super) fn can_query_client(&self, clid: i32) -> Option<ClientHandle> {
        let handle = self.client.upgrade()?;
        if handle.status() != ClientStatus::Connected || clid == 0 || clid == handle.client_id() {
            return None;
        }
        if !self.supported() {
            return None;
        }
        Some(handle)
    }

    pub(super) fn record_query_start(state: &mut StreamsState, clid: i32, cooldown: Duration) {
        let now = tokio::time::Instant::now();
        *state.discover_in_flight.entry(clid).or_insert(0) += 1;
        state.last_discover_at.insert(clid, now);
        if state.last_discover_at.len() > 1024 {
            state
                .last_discover_at
                .retain(|_, ts| now.saturating_duration_since(*ts) < cooldown);
        }
    }

    pub(super) fn finish_query_in_flight(state: &mut StreamsState, clid: i32) {
        if let Some(count) = state.discover_in_flight.get_mut(&clid) {
            if *count <= 1 {
                state.discover_in_flight.remove(&clid);
            } else {
                *count -= 1;
            }
        }
    }

    pub(super) fn send_info_query(
        self: &Arc<Self>,
        handle: ClientHandle,
        clid: i32,
        clear_asked_on_err: bool,
    ) {
        let Ok(cmd) = build_info_command(clid) else {
            let mut state = self.state.lock().unwrap();
            Self::finish_query_in_flight(&mut state, clid);
            if clear_asked_on_err {
                state.asked.remove(&clid);
            }
            return;
        };
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let res = handle
                .exec_command_for_stream(&cmd, crate::core::api::CMD_TIMEOUT_MS, None, None)
                .await;
            if let Some(streams) = weak.upgrade() {
                let mut report_err = None;
                {
                    let mut state = streams.state.lock().unwrap();
                    Self::finish_query_in_flight(&mut state, clid);
                    if let Err(err) = res {
                        if clear_asked_on_err {
                            state.asked.remove(&clid);
                        }
                        if !is_not_connected_client_error(&err) {
                            report_err = Some(StreamError::Client(err));
                        }
                    }
                }
                if let Some(err) = report_err {
                    streams.report(err);
                }
            }
        });
    }

    pub(super) fn discover(self: &Arc<Self>, clid: i32) {
        let Some(handle) = self.can_query_client(clid) else {
            return;
        };
        {
            let mut state = self.state.lock().unwrap();
            if state.disposed || !state.asked.insert(clid) {
                return;
            }
            Self::record_query_start(&mut state, clid, self.refresh_cooldown);
        }
        self.send_info_query(handle, clid, true);
    }

    pub(super) fn refresh_client(self: &Arc<Self>, clid: i32) {
        let Some(handle) = self.can_query_client(clid) else {
            return;
        };
        {
            let mut state = self.state.lock().unwrap();
            if state.disposed || state.discover_in_flight.contains_key(&clid) {
                return;
            }
            let now = tokio::time::Instant::now();
            if state
                .last_discover_at
                .get(&clid)
                .is_some_and(|prev| now.saturating_duration_since(*prev) < self.refresh_cooldown)
            {
                return;
            }
            Self::record_query_start(&mut state, clid, self.refresh_cooldown);
        }
        self.send_info_query(handle, clid, false);
    }

    pub(super) fn scan_view_clients(self: &Arc<Self>, reset_asked: bool) {
        let Some(handle) = self.client.upgrade() else {
            return;
        };
        if handle.status() != ClientStatus::Connected
            || handle.view_status() != ViewStatus::Live
            || !self.supported()
        {
            return;
        }
        let clients = handle.clients();
        let self_clid = handle.client_id();
        let streaming_ids: Vec<i32> = clients
            .iter()
            .filter(|c| c.is_streaming == Some(true) && c.id != self_clid)
            .map(|c| c.id)
            .collect();
        let stopped_ids: Vec<i32> = clients
            .iter()
            .filter(|c| c.is_streaming == Some(false))
            .map(|c| c.id)
            .collect();

        if reset_asked {
            let mut state = self.state.lock().unwrap();
            for clid in &streaming_ids {
                state.asked.remove(clid);
            }
        }
        for clid in streaming_ids {
            self.cancel_gone(clid);
            self.discover(clid);
        }
        if reset_asked {
            for clid in stopped_ids {
                self.forget(clid);
            }
        }
    }

    pub(super) fn forget(self: &Arc<Self>, clid: i32) {
        if clid == 0 {
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.asked.remove(&clid);
        if state.disposed
            || state.gone_timers.contains_key(&clid)
            || !state.has_streams_for_client(clid)
        {
            return;
        }
        state.next_gone_token = state.next_gone_token.wrapping_add(1);
        let token = state.next_gone_token;
        let weak = Arc::downgrade(self);
        let grace = self.gone_grace;
        let join = tokio::spawn(async move {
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
            let mut state = self.state.lock().unwrap();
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
        let timer = self.state.lock().unwrap().gone_timers.remove(&clid);
        if let Some(entry) = timer {
            entry.handle.abort();
        }
    }
}
