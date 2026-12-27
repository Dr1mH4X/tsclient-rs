//! Strong/weak internal client handles shared by `Client` and optional `open-protocol` / `stream` features.

#[cfg(feature = "stream")]
use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use crate::Error;
use crate::client::transport::PacketHandler;
use crate::client::view::ViewStore;
#[cfg(feature = "open-protocol")]
use crate::core::types::PluginCommandTarget;
use crate::core::types::{
    ChannelGroup, ClientInfo, ClientStatus, GroupWhisperTarget, GroupWhisperType, ServerGroup,
    ServerInfo, ViewStatus, WhisperTargets,
};

use super::ClientInner;
#[cfg(any(feature = "open-protocol", feature = "stream"))]
use super::commands::send_through_line_chain;

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl super::Client {
    pub(crate) fn weak_handle(&self) -> ClientWeak {
        ClientWeak {
            inner: Arc::downgrade(&self.inner),
            handler: Arc::downgrade(&self.handler),
            view: Arc::downgrade(&self.view),
        }
    }
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
#[derive(Clone)]
pub(crate) struct ClientWeak {
    inner: std::sync::Weak<Mutex<ClientInner>>,
    handler: std::sync::Weak<Mutex<PacketHandler>>,
    view: std::sync::Weak<RwLock<ViewStore>>,
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl ClientWeak {
    pub(crate) fn upgrade(&self) -> Option<ClientHandle> {
        Some(ClientHandle {
            inner: self.inner.upgrade()?,
            handler: self.handler.upgrade()?,
            view: self.view.upgrade()?,
        })
    }
}

pub(crate) struct ClientHandle {
    inner: Arc<Mutex<ClientInner>>,
    handler: Arc<Mutex<PacketHandler>>,
    view: Arc<RwLock<ViewStore>>,
}

impl ClientHandle {
    pub(super) fn new(
        inner: Arc<Mutex<ClientInner>>,
        handler: Arc<Mutex<PacketHandler>>,
        view: Arc<RwLock<ViewStore>>,
    ) -> Self {
        Self {
            inner,
            handler,
            view,
        }
    }

    pub(crate) fn status(&self) -> ClientStatus {
        self.inner.lock().status
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn connection_epoch(&self) -> u64 {
        self.inner.lock().connection_epoch
    }

    pub(crate) fn client_id(&self) -> i32 {
        self.inner.lock().clid
    }

    pub(crate) fn channel_id(&self) -> u64 {
        self.view
            .read()
            .self_client()
            .map(|info| info.channel_id)
            .unwrap_or(0)
    }

    pub(crate) fn view_status(&self) -> ViewStatus {
        self.view.read().status()
    }

    pub(crate) fn clients(&self) -> Vec<ClientInfo> {
        self.view.read().clients()
    }

    pub(crate) fn client(&self, clid: i32) -> Option<ClientInfo> {
        self.view.read().client(clid)
    }

    pub(crate) fn server_groups(&self) -> Vec<ServerGroup> {
        self.view.read().server_groups()
    }

    pub(crate) fn server_group(&self, id: u64) -> Option<ServerGroup> {
        self.view.read().server_group(id)
    }

    pub(crate) fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.view.read().channel_groups()
    }

    pub(crate) fn channel_group(&self, id: u64) -> Option<ChannelGroup> {
        self.view.read().channel_group(id)
    }

    pub(crate) fn groups_loaded(&self) -> bool {
        self.view.read().groups_loaded()
    }

    #[cfg(feature = "stream")]
    pub(crate) fn server_capabilities(&self) -> crate::client::capabilities::ServerCapabilities {
        self.inner.lock().capabilities.clone()
    }

    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.inner.lock().server_info()
    }

    pub(crate) fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        if self.inner.lock().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        self.handler.lock().send_voice_packet(data, codec)
    }

    pub(crate) fn send_whisper(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
    ) -> Result<(), Error> {
        if self.inner.lock().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        self.handler
            .lock()
            .send_whisper_packet(data, &targets.clients, codec, &targets.channels)
    }

    pub(crate) fn send_group_whisper(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
    ) -> Result<(), Error> {
        if self.inner.lock().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        let target_id = match target.target_type {
            GroupWhisperType::ServerGroup | GroupWhisperType::ChannelGroup => {
                target.target_id.ok_or_else(|| {
                    Error::Teamspeak(
                        "target_id is required for ServerGroup and ChannelGroup whispers"
                            .to_string(),
                    )
                })?
            }
            GroupWhisperType::ChannelCommander | GroupWhisperType::AllClients => {
                if target.target_id.is_some_and(|id| id != 0) {
                    return Err(Error::Teamspeak(
                        "target_id must be None (or 0) for ChannelCommander and AllClients whispers"
                            .to_string(),
                    ));
                }
                0
            }
        };
        self.handler.lock().send_group_whisper_packet(
            data,
            target.target_type as u8,
            target.scope as u8,
            target_id,
            codec,
        )
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) async fn send_plugin_command_for_epoch(
        &self,
        name: &str,
        data: &str,
        target: PluginCommandTarget,
        target_id: Option<i32>,
        expected_epoch: u64,
    ) -> Result<(), Error> {
        let cmd = crate::core::api::build_plugin_command_line(name, data, target, target_id)?;
        let Some(line_sender) = self.inner.lock().final_line_sender.clone() else {
            return Err(Error::NotConnected);
        };
        send_through_line_chain(
            &line_sender,
            cmd,
            Some(crate::core::command::CommandOptions {
                timeout_ms: Some(crate::core::api::CMD_TIMEOUT_MS),
                ..Default::default()
            }),
            None,
            Some(expected_epoch),
        )
        .await?;
        Ok(())
    }

    #[cfg(feature = "stream")]
    pub(crate) async fn exec_command_for_stream(
        &self,
        cmd: &str,
        default_timeout_ms: u64,
        sent_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
        options: Option<&crate::core::command::CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        let timeout_ms = options
            .and_then(|o| o.timeout_ms)
            .unwrap_or(default_timeout_ms);
        let user_on_sent = options.and_then(|o| o.on_sent.clone());
        let on_sent: Option<crate::core::command::OnSentCallback> = match (sent_flag, user_on_sent)
        {
            (Some(flag), Some(cb)) => Some(Arc::new(move || {
                flag.store(true, std::sync::atomic::Ordering::Release);
                cb();
            })),
            (Some(flag), None) => Some(Arc::new(move || {
                flag.store(true, std::sync::atomic::Ordering::Release);
            })),
            (None, Some(cb)) => Some(cb),
            (None, None) => None,
        };
        let signal = options.and_then(|o| o.signal.clone());
        let Some(line_sender) = self.inner.lock().final_line_sender.clone() else {
            return Err(Error::NotConnected);
        };
        send_through_line_chain(
            &line_sender,
            cmd.to_string(),
            Some(crate::core::command::CommandOptions {
                signal,
                timeout_ms: Some(timeout_ms),
                on_sent,
            }),
            None,
            None,
        )
        .await
    }
}
