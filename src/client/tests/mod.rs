//! Client test suite split by domain, plus cross-module `Client` test hooks.

mod api_e2e;
mod commands;
mod connection;
mod events;
mod files;
mod fuzz_parity;
mod harness;
mod lifecycle;
mod line_middleware;
mod permissions;
mod reconnect;
#[cfg(feature = "s3")]
mod s3;
mod trace;
mod value_constants;
mod view;
mod voice;

use std::future::Future;
use std::pin::Pin;

use super::*;

impl Client {
    pub(crate) fn set_test_line_sink<F>(&self, handler: F)
    where
        F: Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        self.inner.lock().test_line_sink = Some(Arc::new(handler));
    }

    pub(crate) fn process_packet_for_test(&self, sender: &PacketSender, p: Packet) {
        {
            let mut inner = self.inner.lock();
            inner.defer_events = true;
            ClientInner::process_packet_locked(&mut LockRef::Guarded(&mut inner), sender, p);
        }
        Self::flush_deferred_events(&self.inner);
    }

    pub(crate) fn enter_connecting_for_test(&self) {
        let mut inner = self.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.attempt_settled = false;
    }

    #[cfg(any(feature = "open-protocol", feature = "stream", feature = "s3"))]
    pub(crate) fn inject_test_command_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().create_packet_sender();
        {
            let mut inner = self.inner.lock();
            if inner.view.read().status() == ViewStatus::Empty {
                inner.view.write().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner);
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn install_open_protocol_test_transport(&self, seen_cmds: Arc<Mutex<Vec<String>>>) {
        self.inner.lock().mock_transport = true;
        let inner = Arc::downgrade(&self.inner);
        self.set_test_line_sink(move |line: String| {
            seen_cmds.lock().push(line.clone());
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            if let Some(inner) = inner.upgrade() {
                inner.lock().cmd_track.resolve(rc, None);
            }
            Box::pin(async { Ok(()) })
        });
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn inject_open_protocol_test_line(&self, clid: i32, line: &str) {
        self.inject_test_command_line(clid, line);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn install_stream_test_handler<F>(&self, handler: F)
    where
        F: Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        self.inner.lock().mock_transport = true;
        self.set_test_line_sink(handler);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn inject_stream_test_line(&self, clid: i32, line: &str) {
        self.inject_test_command_line(clid, line);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn set_stream_test_connected(&self, clid: i32) {
        {
            let mut inner = self.inner.lock();
            if inner.view.read().status() == ViewStatus::Empty {
                inner.view.write().reset();
            }
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connecting;
            inner.attempt_settled = false;
            inner.clid = clid;
            inner.view.write().set_self_id(clid);
            inner.cmd_track.signal_welcome_complete();
            inner.defer_events = true;
            ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
        }
        Self::flush_deferred_events(&self.inner);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn trigger_stream_test_disconnect(&self, err: Option<Error>) {
        {
            let mut inner = self.inner.lock();
            inner
                .cmd_track
                .reset(err.clone().unwrap_or(Error::not_connected()));
            inner.defer_events = true;
            inner.handle_connection_closed(err);
        }
        Self::flush_deferred_events(&self.inner);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn resolve_stream_test_rc(&self, rc: i32, err: Option<Error>) {
        self.inner.lock().cmd_track.resolve(rc, err);
    }
}
