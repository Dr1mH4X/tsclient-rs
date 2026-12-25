//! Inbound notification routing, stream adoption, signaling dispatch, and disconnect/reset handling.

use std::collections::HashMap;
use std::sync::Arc;

use crate::client::ClientStatus;

use super::super::errors::{StreamEndedError, StreamError, StreamJoinDeniedError};
use super::super::peer::{PeerHost, PeerInner, StreamView};
use super::super::published::{PublishHost, PublishedInner, PublishedStream};
use super::super::types::{
    PeerCloseCause, PeerClosed, StreamEndCause, StreamEnded, StreamInfo, StreamStoppedEvent,
    StreamViewerEvent, StreamsEvent,
};
use super::super::wire::{client_of, reason_of, stream_info_from};
use super::hosts::{StreamViewHost, StreamsPublishHost};
use super::{
    GoneTimerEntry, MAX_EARLY_SIGNALS, PublishAttempt, StreamsInner, StreamsState, WatchEntry,
};

impl StreamsInner {
    pub(super) fn on_raw_notification(
        self: &Arc<Self>,
        name: &str,
        items: &[HashMap<String, String>],
    ) {
        if self.state.lock().unwrap().disposed {
            return;
        }
        match name {
            "notifystreamstarted" | "notifystreaminfo" => {
                for params in items {
                    self.on_info(params);
                }
            }
            "notifyjoinstreamrequest" => {
                for params in items {
                    let id = params.get("id").map(String::as_str).unwrap_or("");
                    let clid = client_of(params, "clid");
                    if clid == 0 {
                        continue;
                    }
                    let published = self.state.lock().unwrap().published.get(id).cloned();
                    if let Some(published) = published {
                        if params.get("is_remove").map(String::as_str) == Some("1") {
                            published.inner.viewer_gone(clid);
                        } else {
                            let msg = params.get("msg").cloned().unwrap_or_default();
                            published.inner.request(clid, msg);
                        }
                    }
                }
            }
            "notifyrespondjoinstreamrequest" => {
                for params in items {
                    self.on_respond(params);
                }
            }
            "notifystreamsignaling" => {
                for params in items {
                    self.on_signaling(params);
                }
            }
            "notifystreamclientjoined" => {
                for params in items {
                    let id = params.get("id").map(String::as_str).unwrap_or("");
                    let clid = client_of(params, "clid");
                    if clid == 0 {
                        continue;
                    }
                    let info = self.state.lock().unwrap().infos.get(id).cloned();
                    if let Some(info) = info {
                        let _ = self.hub.emit(StreamsEvent::ViewerJoined(StreamViewerEvent {
                            info,
                            client_id: clid,
                        }));
                    }
                }
            }
            "notifystreamclientleft" => {
                for params in items {
                    self.on_client_left(params);
                }
            }
            "notifystreamstopped" => {
                for params in items {
                    let id = params.get("id").map(String::as_str).unwrap_or("");
                    if !id.is_empty() {
                        self.end_stream(id, reason_of(params), StreamEndCause::Server);
                        self.state.lock().unwrap().orphans.remove(&id.to_string());
                    }
                }
            }
            _ => {}
        }
    }

    pub(super) fn on_info(&self, params: &HashMap<String, String>) {
        let Some(id) = params.get("id").filter(|s| !s.is_empty()) else {
            return;
        };
        let known = self.state.lock().unwrap().infos.get(id).cloned();
        if let Some(info) = stream_info_from(params, known.as_ref()) {
            self.learn(info);
        }
    }

    pub(super) fn learn(&self, info: StreamInfo) {
        let event = {
            let mut state = self.state.lock().unwrap();
            if state.orphans.contains(&info.id) {
                return;
            }
            match state.insert_info(info.clone()) {
                None => Some(StreamsEvent::Started(info)),
                Some(prev) if prev != info => Some(StreamsEvent::Updated(info)),
                Some(_) => None,
            }
        };
        if let Some(event) = event {
            let _ = self.hub.emit(event);
        }
    }

    pub(super) fn on_respond(self: &Arc<Self>, params: &HashMap<String, String>) {
        let id = params.get("id").map(String::as_str).unwrap_or("");
        if id.is_empty() {
            return;
        }
        let message = params.get("msg").cloned().unwrap_or_default();
        let accepted = params.get("decision").map(String::as_str) == Some("1");
        let offer = params.get("offer").cloned().unwrap_or_default();

        let rejected = {
            let mut state = self.state.lock().unwrap();
            let Some(entry) = state.watching.get(id) else {
                return;
            };
            if entry.view.is_some() {
                return;
            }
            if !accepted {
                let entry = state.watching.remove(id).expect("checked present");
                Some((
                    entry,
                    StreamJoinDeniedError {
                        stream_id: id.to_string(),
                        server_message: message,
                    }
                    .into(),
                    None,
                ))
            } else if offer.is_empty() {
                let entry = state.watching.remove(id).expect("checked present");
                let streamer = entry.streamer;
                Some((
                    entry,
                    StreamError::Client(crate::Error::Teamspeak(
                        "the publisher accepted the request without an offer".to_string(),
                    )),
                    Some(streamer),
                ))
            } else {
                let entry = state.watching.get_mut(id).expect("checked present");
                let streamer = entry.streamer;
                let host: Arc<dyn PeerHost> = Arc::new(StreamViewHost {
                    stream_id: id.to_string(),
                    streams: Arc::downgrade(self),
                });
                let peer_inner = PeerInner::new(id.to_string(), streamer, host);
                let early = std::mem::take(&mut entry.early);
                for json in early {
                    peer_inner.deliver(&json);
                }
                let view = StreamView::new(offer, peer_inner);
                entry.view = Some(view.clone());
                entry.resolve(Ok(view));
                None
            }
        };

        if let Some((mut entry, err, leave_streamer)) = rejected {
            entry.resolve(Err(err));
            if let Some(streamer) = leave_streamer {
                let owned_id = id.to_string();
                let streams = Arc::clone(self);
                self.spawn_best_effort(async move {
                    streams.leave_on_server(&owned_id, streamer).await
                });
            }
        }
    }

    pub(super) fn on_signaling(&self, params: &HashMap<String, String>) {
        let id = params.get("id").map(String::as_str).unwrap_or("");
        let clid = client_of(params, "clid");
        let json = params.get("json").map(String::as_str).unwrap_or("");

        let published = self.state.lock().unwrap().published.get(id).cloned();
        if let Some(published) = published
            && published.inner.signal(clid, json)
        {
            return;
        }

        enum SignalResult {
            Delivered(StreamView),
            EarlyOverflow,
            Ignore,
            ReportUnknown,
        }

        let action = {
            let mut state = self.state.lock().unwrap();
            if let Some(watch) = state.watching.get_mut(id) {
                if let Some(view) = watch.view.clone() {
                    SignalResult::Delivered(view)
                } else {
                    watch.early.push(json.to_string());
                    if watch.early.len() > MAX_EARLY_SIGNALS {
                        watch.early.remove(0);
                        if !watch.overflowed {
                            watch.overflowed = true;
                            SignalResult::EarlyOverflow
                        } else {
                            SignalResult::Ignore
                        }
                    } else {
                        SignalResult::Ignore
                    }
                }
            } else if state.closed_views.contains(&id.to_string()) {
                SignalResult::Ignore
            } else {
                SignalResult::ReportUnknown
            }
        };

        match action {
            SignalResult::Delivered(view) => view.inner.deliver(json),
            SignalResult::EarlyOverflow => {
                self.report(StreamError::Client(crate::Error::Teamspeak(format!(
                    "stream {id}: dropping the oldest signalling message: {MAX_EARLY_SIGNALS} are waiting for the publisher's answer"
                ))));
            }
            SignalResult::ReportUnknown => {
                self.report(StreamError::Client(crate::Error::Teamspeak(format!(
                    "signalling for stream {id} from client {clid}, which has no session"
                ))));
            }
            SignalResult::Ignore => {}
        }
    }

    pub(super) fn on_client_left(&self, params: &HashMap<String, String>) {
        let id = params.get("id").map(String::as_str).unwrap_or("");
        let clid = client_of(params, "clid");
        if clid == 0 {
            return;
        }
        let self_clid = self.client.upgrade().map_or(0, |h| h.client_id());
        let (published, view, info) = {
            let state = self.state.lock().unwrap();
            let published = state.published.get(id).cloned();
            let view = state.watching.get(id).and_then(|w| w.view.clone());
            let info = state.infos.get(id).cloned();
            (published, view, info)
        };
        if let Some(published) = published {
            published.inner.viewer_gone(clid);
        }
        if let Some(view) = view
            && clid == self_clid
        {
            view.inner.end(PeerClosed {
                cause: PeerCloseCause::Left,
                reason: None,
            });
        }
        if let Some(info) = info {
            let _ = self.hub.emit(StreamsEvent::ViewerLeft(StreamViewerEvent {
                info,
                client_id: clid,
            }));
        }
    }

    pub(super) fn adopt(
        self: &Arc<Self>,
        state: &mut StreamsState,
        info: StreamInfo,
    ) -> PublishedStream {
        if !state.orphans.contains(&info.id) {
            let event = match state.insert_info(info.clone()) {
                None => Some(StreamsEvent::Started(info.clone())),
                Some(prev) if prev != info => Some(StreamsEvent::Updated(info.clone())),
                Some(_) => None,
            };
            if let Some(ev) = event {
                let _ = self.hub.emit(ev);
            }
        }
        if let Some(existing) = state.published.get(&info.id) {
            return existing.clone();
        }
        let merged_info = state.infos.get(&info.id).cloned().unwrap_or(info);
        let host: Arc<dyn PublishHost> = Arc::new(StreamsPublishHost {
            streams: Arc::downgrade(self),
        });
        let published = PublishedStream {
            inner: PublishedInner::new(merged_info, host),
        };
        state
            .published
            .insert(published.id().to_string(), published.clone());
        published
    }

    pub(super) fn end_stream(&self, id: &str, reason: u32, cause: StreamEndCause) {
        let (info, published, mut watch, cancel_timer) = {
            let mut state = self.state.lock().unwrap();
            if cause != StreamEndCause::Gone {
                state.stopped.insert(id.to_string());
            }
            let info = state.remove_info(id);
            let cancel_timer = info
                .as_ref()
                .filter(|removed| !state.has_forgettable_streams_for_client(removed.client_id))
                .and_then(|removed| state.gone_timers.remove(&removed.client_id));
            let published = state.published.remove(id);
            let watch = state.watching.remove(id);
            (info, published, watch, cancel_timer)
        };
        if let Some(entry) = cancel_timer {
            entry.handle.abort();
        }
        if let Some(published) = published {
            published.inner.finish(StreamEnded { cause, reason });
        }
        if let Some(ref mut watch) = watch {
            if let Some(view) = watch.view.take() {
                view.inner.end(PeerClosed {
                    cause: PeerCloseCause::Stopped,
                    reason: Some(reason),
                });
            } else {
                watch.resolve(Err(StreamEndedError {
                    stream_id: id.to_string(),
                    cause: None,
                }
                .into()));
            }
        }
        if let Some(info) = info {
            let _ = self.hub.emit(StreamsEvent::Stopped(StreamStoppedEvent {
                info,
                cause,
                reason,
            }));
        }
    }

    pub(super) fn reset(self: &Arc<Self>, cause: StreamEndCause) {
        let connected = self
            .client
            .upgrade()
            .is_some_and(|handle| handle.status() == ClientStatus::Connected);

        let (attempts, published, watching, gone_timers) = {
            let mut state = self.state.lock().unwrap();
            if cause == StreamEndCause::Disposed {
                state.disposed = true;
                state.denied.clear();
            }
            let attempts: Vec<Arc<PublishAttempt>> =
                state.publishing.drain().map(|(_, a)| a).collect();
            for attempt in &attempts {
                *attempt.reset.lock().unwrap() = true;
            }
            state.orphans.clear();
            state.stopped.clear();
            let published: Vec<PublishedStream> = state.published.drain().map(|(_, p)| p).collect();
            let watching: Vec<(String, WatchEntry)> = state.watching.drain().collect();
            let gone_timers: Vec<GoneTimerEntry> =
                state.gone_timers.drain().map(|(_, t)| t).collect();
            state.infos.clear();
            state.info_order.clear();
            state.asked.clear();
            state.discover_in_flight.clear();
            state.last_discover_at.clear();
            state.known_client_streaming.clear();
            state.closed_views.clear();
            (attempts, published, watching, gone_timers)
        };

        let gone_error = || match cause {
            StreamEndCause::Disconnected => StreamError::NotConnected,
            _ => StreamError::Disposed,
        };
        for attempt in attempts {
            attempt.resolve(Err(gone_error()));
        }

        if connected {
            for stream in &published {
                let streams = Arc::clone(self);
                let id = stream.id().to_string();
                self.spawn_best_effort(async move { streams.stop_on_server(&id, 0).await });
            }
            for (id, watch) in &watching {
                let streams = Arc::clone(self);
                let id = id.clone();
                let streamer = watch.streamer;
                self.spawn_best_effort(async move { streams.leave_on_server(&id, streamer).await });
            }
        }

        for entry in gone_timers {
            entry.handle.abort();
        }
        let ended = StreamEnded { cause, reason: 0 };
        for stream in published {
            stream.inner.finish(ended);
        }
        let peer_cause = match cause {
            StreamEndCause::Disconnected => PeerCloseCause::Disconnected,
            _ => PeerCloseCause::Disposed,
        };
        for (_, mut watch) in watching {
            if let Some(view) = watch.view.take() {
                view.inner.end(PeerClosed {
                    cause: peer_cause,
                    reason: None,
                });
            } else {
                watch.resolve(Err(gone_error()));
            }
        }
    }
}
