//! Host trait bridges connecting `PublishedStream` and `StreamView` back to `StreamsInner`.

use std::sync::{Arc, Weak};

use crate::core::command::{CommandOptions, CommandRequest};

use super::super::errors::StreamError;
use super::super::peer::{BoxFuture, PeerHost, PeerInner};
use super::super::published::{LookupOutcome, PublishHost};
use super::super::types::{
    StreamEndCause, StreamInfo, StreamWarning, StreamsEvent, ViewerIdentity,
};
use super::super::wire::{encode_checked_request, signal_request};
use super::{DEFAULT_PUBLISH_TIMEOUT_MS, StreamsInner};

pub(super) struct StreamsPublishHost {
    pub(super) streams: Weak<StreamsInner>,
}

impl PublishHost for StreamsPublishHost {
    fn lookup_viewer(&self, client_id: i32) -> LookupOutcome {
        let Some(streams) = self.streams.upgrade() else {
            return LookupOutcome::Immediate(ViewerIdentity {
                client_id,
                uid: None,
                nickname: None,
            });
        };
        if let Some(info) = streams.client.view_client(client_id) {
            return LookupOutcome::Immediate(ViewerIdentity {
                client_id,
                uid: info.uid,
                nickname: Some(info.nickname),
            });
        }
        let backend = streams.client.clone();
        LookupOutcome::Async(Box::pin(async move {
            let request = CommandRequest::new("clientgetuidfromclid").param("clid", client_id);
            let cmd = format!("clientgetuidfromclid clid={client_id}");
            match backend
                .exec_command(request, &cmd, crate::core::api::CMD_TIMEOUT_MS, None, None)
                .await
            {
                Ok(rows) => {
                    if let Some(row) = rows.first() {
                        ViewerIdentity {
                            client_id,
                            uid: row.get("cluid").cloned(),
                            nickname: row.get("nickname").cloned(),
                        }
                    } else {
                        ViewerIdentity {
                            client_id,
                            uid: None,
                            nickname: None,
                        }
                    }
                }
                Err(_) => ViewerIdentity {
                    client_id,
                    uid: None,
                    nickname: None,
                },
            }
        }))
    }

    fn report_error(&self, error: StreamError) {
        if let Some(streams) = self.streams.upgrade() {
            streams.report(error);
        }
    }

    fn warn(&self, warning: StreamWarning) {
        if let Some(streams) = self.streams.upgrade() {
            let _ = streams.hub.emit(StreamsEvent::Warning(warning));
        }
    }

    fn is_denied(&self, identity: &ViewerIdentity) -> bool {
        let Some(streams) = self.streams.upgrade() else {
            return false;
        };
        let Some(uid) = identity.uid.as_ref() else {
            return false;
        };
        let state = streams.state.lock();
        state.remember_denied && state.denied.contains(uid)
    }

    fn remember_denied(&self, identity: &ViewerIdentity) {
        let Some(streams) = self.streams.upgrade() else {
            return;
        };
        let Some(uid) = identity.uid.as_ref() else {
            return;
        };
        let mut state = streams.state.lock();
        if state.remember_denied {
            state.denied.insert(uid.clone());
        }
    }

    fn send_command(
        &self,
        request: CommandRequest,
        cmd: String,
        stream_id: Option<String>,
        options: Option<CommandOptions>,
    ) -> BoxFuture<'static, Result<(), StreamError>> {
        let streams = self.streams.upgrade();
        Box::pin(async move {
            let Some(streams) = streams else {
                return Err(StreamError::Disposed);
            };
            streams
                .send_checked_request(
                    request,
                    &cmd,
                    stream_id.as_deref(),
                    DEFAULT_PUBLISH_TIMEOUT_MS,
                    None,
                    options.as_ref(),
                )
                .await
        })
    }

    fn stop_stream(
        &self,
        stream_id: String,
        reason: u32,
        options: Option<CommandOptions>,
    ) -> BoxFuture<'static, Result<(), StreamError>> {
        let streams = self.streams.upgrade();
        Box::pin(async move {
            let Some(streams) = streams else {
                return Err(StreamError::Disposed);
            };
            streams
                .stop_on_server(&stream_id, reason, options.as_ref())
                .await
        })
    }

    fn stream_info(&self, stream_id: &str) -> Option<StreamInfo> {
        let streams = self.streams.upgrade()?;
        let state = streams.state.lock();
        state.infos.get(stream_id).cloned()
    }

    fn mark_stopped(&self, stream_id: &str, reason: u32) {
        if let Some(streams) = self.streams.upgrade() {
            streams.end_stream(stream_id, reason, StreamEndCause::Stopped);
        }
    }
}

pub(super) struct StreamViewHost {
    pub(super) stream_id: String,
    pub(super) streams: Weak<StreamsInner>,
}

impl PeerHost for StreamViewHost {
    fn send_signal_command(
        &self,
        stream_id: String,
        peer_id: i32,
        json: String,
        options: Option<CommandOptions>,
    ) -> BoxFuture<'static, Result<(), StreamError>> {
        let streams = self.streams.upgrade();
        Box::pin(async move {
            let Some(streams) = streams else {
                return Err(StreamError::Disposed);
            };
            let request = signal_request(&stream_id, peer_id, &json);
            let cmd = encode_checked_request(&request)?;
            streams
                .send_checked_request(
                    request,
                    &cmd,
                    Some(&stream_id),
                    crate::core::api::CMD_TIMEOUT_MS,
                    None,
                    options.as_ref(),
                )
                .await
        })
    }

    fn send_leave_command(
        &self,
        stream_id: String,
        peer_id: i32,
        options: Option<CommandOptions>,
    ) -> Option<BoxFuture<'static, Result<(), StreamError>>> {
        let streams = self.streams.upgrade();
        Some(Box::pin(async move {
            let Some(streams) = streams else {
                return Err(StreamError::Disposed);
            };
            streams
                .leave_on_server(&stream_id, peer_id, options.as_ref())
                .await
        }))
    }

    fn on_closed(&self, peer: &Arc<PeerInner>) {
        if let Some(streams) = self.streams.upgrade() {
            let mut state = streams.state.lock();
            if let Some(entry) = state.watching.get(&self.stream_id)
                && entry
                    .view
                    .as_ref()
                    .is_some_and(|view| Arc::ptr_eq(&view.inner, peer))
            {
                state.watching.remove(&self.stream_id);
            }
            state.closed_views.insert(self.stream_id.clone());
        }
    }

    fn on_error(&self, err: StreamError) {
        if let Some(streams) = self.streams.upgrade() {
            streams.report(err);
        }
    }

    fn on_warning(&self, warning: StreamWarning) {
        if let Some(streams) = self.streams.upgrade() {
            let _ = streams.hub.emit(StreamsEvent::Warning(warning));
        }
    }
}
