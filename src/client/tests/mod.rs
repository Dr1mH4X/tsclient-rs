//! Client test suite split by domain, plus cross-module `Client` test hooks.

mod api_e2e;
mod commands;
mod connection;
mod events;
mod files;
mod harness;
mod permissions;
mod reconnect;
#[cfg(feature = "s3")]
mod s3;
mod view;
mod voice;

#[cfg(feature = "stream")]
use std::future::Future;
#[cfg(feature = "stream")]
use std::pin::Pin;

use super::*;

impl Client {
    pub(crate) fn process_packet_for_test(&self, sender: &PacketSender, p: Packet) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.process_packet(sender, p);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(any(feature = "open-protocol", feature = "stream"))]
    fn inject_test_command_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn install_open_protocol_test_transport(&self, seen_cmds: Arc<Mutex<Vec<String>>>) {
        self.inner.lock().unwrap().mock_transport = true;
        let inner = Arc::downgrade(&self.inner);
        *self.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            seen_cmds.lock().unwrap().push(line.clone());
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            if let Some(inner) = inner.upgrade() {
                inner.lock().unwrap().cmd_track.resolve(rc, None);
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
        self.inner.lock().unwrap().mock_transport = true;
        *self.final_cmd_handler.lock().unwrap() = Arc::new(handler);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn inject_stream_test_line(&self, clid: i32, line: &str) {
        self.inject_test_command_line(clid, line);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn set_stream_test_connected(&self, clid: i32) {
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.cmd_track.signal_welcome_complete();
            inner.defer_events = true;
            inner.mark_connected();
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn trigger_stream_test_disconnect(&self, err: Option<Error>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner
                .cmd_track
                .reset(err.clone().unwrap_or(Error::NotConnected));
            inner.defer_events = true;
            inner.handle_connection_closed(err);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn trigger_stream_test_overflow(&self) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.dispatch_event(Event::NotificationOverflow {
                queue: "raw_notification".to_string(),
            });
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(feature = "stream")]
    pub(crate) fn resolve_stream_test_rc(&self, rc: i32, err: Option<Error>) {
        self.inner.lock().unwrap().cmd_track.resolve(rc, err);
    }
}
