use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::Unsubscribe;
use crate::core::command::CommandOptions;

use super::emitter::{EventHub, MAX_KEPT, StreamSubscription};
use super::errors::StreamError;
use super::types::{
    IceCandidate, Peer, PeerCloseCause, PeerClosed, PeerEvent, PeerEventName, StreamWarning,
    StreamWarningCode,
};
use super::wire::{
    ParsedSignal, answer_json, candidate_json, encode_signal, has_audio_section, offer_json,
    parse_signal,
};

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) trait PeerHost: Send + Sync {
    fn send_signal_command(
        &self,
        stream_id: String,
        peer_id: i32,
        json: String,
        options: Option<CommandOptions>,
    ) -> BoxFuture<'static, Result<(), StreamError>>;

    fn send_leave_command(
        &self,
        stream_id: String,
        peer_id: i32,
        options: Option<CommandOptions>,
    ) -> Option<BoxFuture<'static, Result<(), StreamError>>>;

    fn send_kick_command(
        &self,
        _stream_id: String,
        _peer_id: i32,
        _reason: u16,
        _options: Option<CommandOptions>,
    ) -> Option<BoxFuture<'static, Result<(), StreamError>>> {
        None
    }

    fn on_closed(&self, peer: &Arc<PeerInner>);
    fn on_error(&self, err: StreamError);
    fn on_warning(&self, warning: StreamWarning);
}

/// Warning produced when an SDP offer has no `m=audio` section.
pub(crate) fn no_audio_warning(stream_id: &str, client_id: i32) -> StreamWarning {
    StreamWarning {
        code: StreamWarningCode::OfferWithoutAudio,
        stream_id: stream_id.to_string(),
        client_id,
        message: format!(
            "the offer for client {client_id} has no m=audio section: the TeamSpeak 6 client does not answer an offer without audio, and its Join button then does nothing"
        ),
    }
}

fn peer_event_bucket(event: &PeerEvent) -> usize {
    match event {
        PeerEvent::Offer(_) => PeerEventName::Offer.bucket(),
        PeerEvent::Answer(_) => PeerEventName::Answer.bucket(),
        PeerEvent::Candidate(_) => PeerEventName::Candidate.bucket(),
        PeerEvent::Signal(_) => PeerEventName::Signal.bucket(),
        PeerEvent::Closed(_) => PeerEventName::Closed.bucket(),
    }
}

fn peer_bucket_name(bucket: usize) -> &'static str {
    match bucket {
        0 => "offer",
        1 => "answer",
        2 => "candidate",
        3 => "signal",
        _ => "closed",
    }
}

pub(crate) struct PeerInner {
    stream_id: String,
    client_id: i32,
    closed: Mutex<bool>,
    overflow_reported: AtomicBool,
    hub: EventHub<PeerEvent>,
    host: Arc<dyn PeerHost>,
}

impl PeerInner {
    pub(crate) fn new(stream_id: String, client_id: i32, host: Arc<dyn PeerHost>) -> Arc<Self> {
        Arc::new(Self {
            stream_id,
            client_id,
            closed: Mutex::new(false),
            overflow_reported: AtomicBool::new(false),
            hub: EventHub::new(5, 5, peer_event_bucket),
            host,
        })
    }

    pub(crate) fn stream_id(&self) -> &str {
        &self.stream_id
    }

    pub(crate) fn client_id(&self) -> i32 {
        self.client_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        *self.closed.lock().unwrap()
    }

    pub(crate) fn subscribe(&self) -> StreamSubscription<PeerEvent> {
        self.hub.subscribe()
    }

    pub(crate) fn subscribe_event(&self, event: PeerEventName) -> StreamSubscription<PeerEvent> {
        self.hub.subscribe_bucket(event.bucket())
    }

    pub(crate) fn on(
        &self,
        event: PeerEventName,
        listener: Arc<dyn Fn(PeerEvent) + Send + Sync>,
    ) -> Unsubscribe {
        self.hub.on_bucket(event.bucket(), listener)
    }

    pub(crate) fn deliver(&self, json: &str) {
        if self.is_closed() {
            return;
        }
        let event = match parse_signal(json) {
            ParsedSignal::Offer(sdp) => PeerEvent::Offer(sdp),
            ParsedSignal::Answer(sdp) => PeerEvent::Answer(sdp),
            ParsedSignal::Candidate(c) => PeerEvent::Candidate(c),
            ParsedSignal::Raw(r) => PeerEvent::Signal(r),
        };
        if let Some(bucket) = self.hub.emit(event)
            && !self.overflow_reported.swap(true, Ordering::AcqRel)
        {
            self.host.on_error(StreamError::Client(crate::Error::Teamspeak(
                format!(
                    "stream {}: dropping the oldest {} from client {}: {} are waiting for a listener",
                    self.stream_id,
                    peer_bucket_name(bucket),
                    self.client_id,
                    MAX_KEPT
                ),
            )));
        }
    }

    pub(crate) fn end(self: &Arc<Self>, closed: PeerClosed) -> bool {
        {
            let mut flag = self.closed.lock().unwrap();
            if *flag {
                return false;
            }
            *flag = true;
        }
        self.host.on_closed(self);
        let _ = self.hub.emit(PeerEvent::Closed(closed));
        true
    }

    async fn send_json(
        &self,
        json: String,
        options: Option<CommandOptions>,
    ) -> Result<(), StreamError> {
        if self.is_closed() {
            return Err(StreamError::Client(crate::Error::Teamspeak(
                "the peer is closed".to_string(),
            )));
        }
        self.host
            .send_signal_command(self.stream_id.clone(), self.client_id, json, options)
            .await
    }

    async fn send_candidate(
        &self,
        candidate: &IceCandidate,
        options: Option<CommandOptions>,
    ) -> Result<(), StreamError> {
        self.send_json(candidate_json(candidate), options).await
    }

    async fn send_signal(
        &self,
        cmd: &str,
        args: serde_json::Value,
        options: Option<CommandOptions>,
    ) -> Result<(), StreamError> {
        self.send_json(encode_signal(cmd, &args), options).await
    }

    async fn close(self: &Arc<Self>, options: Option<CommandOptions>) -> Result<(), StreamError> {
        if !self.end(PeerClosed {
            cause: PeerCloseCause::Closed,
            reason: None,
        }) {
            return Ok(());
        }
        if let Some(fut) =
            self.host
                .send_leave_command(self.stream_id.clone(), self.client_id, options)
        {
            fut.await?;
        }
        Ok(())
    }

    async fn kick(
        self: &Arc<Self>,
        reason: u16,
        options: Option<CommandOptions>,
    ) -> Result<(), StreamError> {
        if !self.end(PeerClosed {
            cause: PeerCloseCause::Closed,
            reason: Some(u32::from(reason)),
        }) {
            return Ok(());
        }
        let Some(fut) = self.host.send_kick_command(
            self.stream_id.clone(),
            self.client_id,
            reason,
            options,
        ) else {
            return Ok(());
        };
        match fut.await {
            Ok(()) | Err(StreamError::Ended(_)) => Ok(()),
            Err(err)
                if err.is_server_error_code(crate::ErrorCode::StreamNotParticipating)
                    || err.is_server_error_code(crate::ErrorCode::CommandNotFound) =>
            {
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}

/// Publisher-side signaling handle for a single viewer.
#[derive(Clone)]
pub struct ViewerPeer {
    pub(crate) inner: Arc<PeerInner>,
}

impl std::fmt::Debug for ViewerPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewerPeer")
            .field("stream_id", &self.stream_id())
            .field("client_id", &self.client_id())
            .field("closed", &self.closed())
            .finish()
    }
}

impl ViewerPeer {
    pub fn stream_id(&self) -> &str {
        self.inner.stream_id()
    }

    pub fn client_id(&self) -> i32 {
        self.inner.client_id()
    }

    pub fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    pub fn subscribe(&self) -> StreamSubscription<PeerEvent> {
        self.inner.subscribe()
    }

    /// Subscribe to a single [`PeerEventName`] bucket without draining other buffered peer events.
    pub fn subscribe_event(&self, event: PeerEventName) -> StreamSubscription<PeerEvent> {
        self.inner.subscribe_event(event)
    }

    /// Register a callback for a single [`PeerEventName`] bucket (replaying buffered events for that bucket only).
    pub fn on(
        &self,
        event: PeerEventName,
        listener: impl Fn(PeerEvent) + Send + Sync + 'static,
    ) -> Unsubscribe {
        self.inner.on(event, Arc::new(listener))
    }

    /// Send a renegotiation SDP offer (missing `m=audio` raises an `OfferWithoutAudio` warning, even if closed).
    pub async fn send_offer(&self, sdp: &str) -> Result<(), StreamError> {
        self.send_offer_with_options(sdp, None).await
    }

    /// Send a renegotiation SDP offer with per-call [`CommandOptions`].
    pub async fn send_offer_with_options(
        &self,
        sdp: &str,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        if !has_audio_section(sdp) {
            self.inner
                .host
                .on_warning(no_audio_warning(self.stream_id(), self.client_id()));
        }
        self.inner
            .send_json(offer_json(sdp), options.cloned())
            .await
    }

    pub async fn send_candidate(&self, candidate: &IceCandidate) -> Result<(), StreamError> {
        self.send_candidate_with_options(candidate, None).await
    }

    pub async fn send_candidate_with_options(
        &self,
        candidate: &IceCandidate,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.send_candidate(candidate, options.cloned()).await
    }

    pub async fn send_signal(&self, cmd: &str, args: serde_json::Value) -> Result<(), StreamError> {
        self.send_signal_with_options(cmd, args, None).await
    }

    pub async fn send_signal_with_options(
        &self,
        cmd: &str,
        args: serde_json::Value,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.send_signal(cmd, args, options.cloned()).await
    }

    /// Close the local viewer session only; no remove command is sent to the server (same semantics as `teamspeak-js`).
    pub async fn close(&self) -> Result<(), StreamError> {
        self.close_with_options(None).await
    }

    pub async fn close_with_options(
        &self,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.close(options.cloned()).await
    }

    /// Remove a viewer from the stream (send `removeclientfromstream` and finish the local close).
    ///
    /// `StreamNotParticipating` (`5636`), `CommandNotFound` (`256`),
    /// and an already ended stream (`5635`) are non-fatal and silently ignored.
    pub async fn kick(&self, reason: u16) -> Result<(), StreamError> {
        self.kick_with_options(reason, None).await
    }

    pub async fn kick_with_options(
        &self,
        reason: u16,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.kick(reason, options.cloned()).await
    }
}

impl Peer for ViewerPeer {
    fn stream_id(&self) -> &str {
        ViewerPeer::stream_id(self)
    }

    fn client_id(&self) -> i32 {
        ViewerPeer::client_id(self)
    }

    fn closed(&self) -> bool {
        ViewerPeer::closed(self)
    }

    fn subscribe(&self) -> StreamSubscription<PeerEvent> {
        ViewerPeer::subscribe(self)
    }

    fn send_candidate<'a>(
        &'a self,
        candidate: &'a IceCandidate,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.send_candidate_with_options(candidate, options))
    }

    fn send_signal<'a>(
        &'a self,
        cmd: &'a str,
        args: serde_json::Value,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.send_signal_with_options(cmd, args, options))
    }

    fn close<'a>(
        &'a self,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.close_with_options(options))
    }
}

/// Viewer-side watch session handle (including the publisher's initial SDP `offer`).
#[derive(Clone)]
pub struct StreamView {
    offer: String,
    pub(crate) inner: Arc<PeerInner>,
}

impl std::fmt::Debug for StreamView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamView")
            .field("stream_id", &self.stream_id())
            .field("client_id", &self.client_id())
            .field("closed", &self.closed())
            .finish()
    }
}

impl StreamView {
    pub(crate) fn new(offer: String, inner: Arc<PeerInner>) -> Self {
        Self { offer, inner }
    }

    pub fn stream_id(&self) -> &str {
        self.inner.stream_id()
    }

    pub fn client_id(&self) -> i32 {
        self.inner.client_id()
    }

    pub fn offer(&self) -> &str {
        &self.offer
    }

    pub fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    pub fn subscribe(&self) -> StreamSubscription<PeerEvent> {
        self.inner.subscribe()
    }

    /// Subscribe to a single [`PeerEventName`] bucket without draining other buffered peer events.
    pub fn subscribe_event(&self, event: PeerEventName) -> StreamSubscription<PeerEvent> {
        self.inner.subscribe_event(event)
    }

    /// Register a callback for a single [`PeerEventName`] bucket (replaying buffered events for that bucket only).
    pub fn on(
        &self,
        event: PeerEventName,
        listener: impl Fn(PeerEvent) + Send + Sync + 'static,
    ) -> Unsubscribe {
        self.inner.on(event, Arc::new(listener))
    }

    pub async fn answer(&self, sdp: &str) -> Result<(), StreamError> {
        self.answer_with_options(sdp, None).await
    }

    pub async fn answer_with_options(
        &self,
        sdp: &str,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner
            .send_json(answer_json(sdp), options.cloned())
            .await
    }

    pub async fn send_candidate(&self, candidate: &IceCandidate) -> Result<(), StreamError> {
        self.send_candidate_with_options(candidate, None).await
    }

    pub async fn send_candidate_with_options(
        &self,
        candidate: &IceCandidate,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.send_candidate(candidate, options.cloned()).await
    }

    pub async fn send_signal(&self, cmd: &str, args: serde_json::Value) -> Result<(), StreamError> {
        self.send_signal_with_options(cmd, args, None).await
    }

    pub async fn send_signal_with_options(
        &self,
        cmd: &str,
        args: serde_json::Value,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.send_signal(cmd, args, options.cloned()).await
    }

    /// Leave the stream (send `joinstreamrequest is_remove=1` and close the local session).
    pub async fn leave(&self) -> Result<(), StreamError> {
        self.leave_with_options(None).await
    }

    pub async fn leave_with_options(
        &self,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.inner.close(options.cloned()).await
    }

    /// Close the viewer session; identical to [`Self::leave`] (matches `teamspeak-js`'s `StreamView.close()`).
    pub async fn close(&self) -> Result<(), StreamError> {
        self.leave().await
    }

    pub async fn close_with_options(
        &self,
        options: Option<&CommandOptions>,
    ) -> Result<(), StreamError> {
        self.leave_with_options(options).await
    }
}

impl Peer for StreamView {
    fn stream_id(&self) -> &str {
        StreamView::stream_id(self)
    }

    fn client_id(&self) -> i32 {
        StreamView::client_id(self)
    }

    fn closed(&self) -> bool {
        StreamView::closed(self)
    }

    fn subscribe(&self) -> StreamSubscription<PeerEvent> {
        StreamView::subscribe(self)
    }

    fn send_candidate<'a>(
        &'a self,
        candidate: &'a IceCandidate,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.send_candidate_with_options(candidate, options))
    }

    fn send_signal<'a>(
        &'a self,
        cmd: &'a str,
        args: serde_json::Value,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.send_signal_with_options(cmd, args, options))
    }

    fn close<'a>(
        &'a self,
        options: Option<&'a CommandOptions>,
    ) -> Pin<Box<dyn Future<Output = Result<(), StreamError>> + Send + 'a>> {
        Box::pin(self.close_with_options(options))
    }
}
