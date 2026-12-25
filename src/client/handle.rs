//! Strong/weak internal client handles shared by `Client` and optional `open-protocol` / `stream` features.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use crate::Error;
use crate::client::throttle::CommandThrottle;
use crate::client::transport::PacketHandler;
#[cfg(feature = "open-protocol")]
use crate::core::types::PluginCommandTarget;
use crate::core::types::{
    ChannelGroup, ClientInfo, ClientStatus, CommandHandler, GroupWhisperTarget, GroupWhisperType,
    Logger, ServerGroup, ServerInfo, ViewStatus, WhisperTargets,
};
use crate::client::view::ViewStore;

use super::ClientInner;
use super::commands::exec_command_parts;

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl super::Client {
    pub(crate) fn weak_handle(&self) -> ClientWeak {
        ClientWeak {
            inner: Arc::downgrade(&self.inner),
            handler: Arc::downgrade(&self.handler),
            view: Arc::downgrade(&self.view),
            throttle: Arc::downgrade(&self.handle.throttle),
            final_cmd_handler: Arc::downgrade(&self.final_cmd_handler),
            logger: Arc::downgrade(&self.logger),
        }
    }
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
#[derive(Clone)]
pub(crate) struct ClientWeak {
    inner: std::sync::Weak<Mutex<ClientInner>>,
    handler: std::sync::Weak<Mutex<PacketHandler>>,
    view: std::sync::Weak<RwLock<ViewStore>>,
    throttle: std::sync::Weak<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: std::sync::Weak<Mutex<CommandHandler>>,
    logger: std::sync::Weak<dyn Logger>,
}

#[cfg(any(feature = "open-protocol", feature = "stream"))]
impl ClientWeak {
    pub(crate) fn upgrade(&self) -> Option<ClientHandle> {
        Some(ClientHandle {
            inner: self.inner.upgrade()?,
            handler: self.handler.upgrade()?,
            view: self.view.upgrade()?,
            throttle: self.throttle.upgrade()?,
            final_cmd_handler: self.final_cmd_handler.upgrade()?,
            logger: self.logger.upgrade()?,
        })
    }
}

pub(crate) struct ClientHandle {
    inner: Arc<Mutex<ClientInner>>,
    handler: Arc<Mutex<PacketHandler>>,
    view: Arc<RwLock<ViewStore>>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    logger: Arc<dyn Logger>,
}

impl ClientHandle {
    pub(super) fn new(
        inner: Arc<Mutex<ClientInner>>,
        handler: Arc<Mutex<PacketHandler>>,
        view: Arc<RwLock<ViewStore>>,
        throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
        final_cmd_handler: Arc<Mutex<CommandHandler>>,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            inner,
            handler,
            view,
            throttle,
            final_cmd_handler,
            logger,
        }
    }

    pub(crate) fn status(&self) -> ClientStatus {
        self.inner.lock().unwrap().status
    }

    #[cfg(feature = "open-protocol")]
    pub(crate) fn connection_epoch(&self) -> u64 {
        self.inner.lock().unwrap().connection_epoch
    }

    pub(crate) fn client_id(&self) -> i32 {
        self.inner.lock().unwrap().clid
    }

    pub(crate) fn channel_id(&self) -> u64 {
        self.view
            .read()
            .unwrap()
            .self_client()
            .map(|info| info.channel_id)
            .unwrap_or(0)
    }

    pub(crate) fn view_status(&self) -> ViewStatus {
        self.view.read().unwrap().status()
    }

    pub(crate) fn clients(&self) -> Vec<ClientInfo> {
        self.view.read().unwrap().clients()
    }

    pub(crate) fn client(&self, clid: i32) -> Option<ClientInfo> {
        self.view.read().unwrap().client(clid)
    }

    pub(crate) fn server_groups(&self) -> Vec<ServerGroup> {
        self.view.read().unwrap().server_groups()
    }

    pub(crate) fn server_group(&self, id: u64) -> Option<ServerGroup> {
        self.view.read().unwrap().server_group(id)
    }

    pub(crate) fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.view.read().unwrap().channel_groups()
    }

    pub(crate) fn channel_group(&self, id: u64) -> Option<ChannelGroup> {
        self.view.read().unwrap().channel_group(id)
    }

    pub(crate) fn groups_loaded(&self) -> bool {
        self.view.read().unwrap().groups_loaded()
    }

    #[cfg(feature = "stream")]
    pub(crate) fn server_capabilities(&self) -> crate::client::capabilities::ServerCapabilities {
        self.inner.lock().unwrap().capabilities.clone()
    }

    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.inner.lock().unwrap().server_info()
    }

    pub(crate) fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        if self.inner.lock().unwrap().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        self.handler.lock().unwrap().send_voice_packet(data, codec)
    }

    pub(crate) fn send_whisper(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
    ) -> Result<(), Error> {
        if self.inner.lock().unwrap().status != ClientStatus::Connected {
            return Err(Error::NotConnected);
        }
        self.handler.lock().unwrap().send_whisper_packet(
            data,
            &targets.clients,
            codec,
            &targets.channels,
        )
    }

    pub(crate) fn send_group_whisper(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
    ) -> Result<(), Error> {
        if self.inner.lock().unwrap().status != ClientStatus::Connected {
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
        self.handler.lock().unwrap().send_group_whisper_packet(
            data,
            target.target_type as u8,
            target.scope as u8,
            target_id,
            codec,
        )
    }

    pub(crate) async fn exec_command_with_response(
        &self,
        cmd: &str,
        timeout_ms: u64,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        let session_down = self.inner.lock().unwrap().session_down.clone();
        exec_command_parts(
            &self.inner,
            &self.handler,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            cmd,
            timeout_ms,
            None,
            None,
            None,
            None,
            None,
            Some(&session_down),
        )
        .await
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
        let session_down = self.inner.lock().unwrap().session_down.clone();
        exec_command_parts(
            &self.inner,
            &self.handler,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            &cmd,
            crate::core::api::CMD_TIMEOUT_MS,
            Some(expected_epoch),
            None,
            None,
            None,
            None,
            Some(&session_down),
        )
        .await?;
        Ok(())
    }

    #[cfg(feature = "stream")]
    pub(crate) async fn exec_command_for_stream(
        &self,
        cmd: &str,
        default_timeout_ms: u64,
        sent_flag: Option<&std::sync::atomic::AtomicBool>,
        options: Option<&crate::core::command::CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        let timeout_ms = options
            .and_then(|o| o.timeout_ms)
            .unwrap_or(default_timeout_ms);
        let on_sent = options.and_then(|o| o.on_sent.clone());
        let signal = options.and_then(|o| o.signal.as_ref());
        let session_down = self.inner.lock().unwrap().session_down.clone();
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "operation aborted".into()),
            ));
        }
        let fut = exec_command_parts(
            &self.inner,
            &self.handler,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            cmd,
            timeout_ms,
            None,
            sent_flag,
            on_sent,
            None,
            signal,
            Some(&session_down),
        );
        if let Some(sig) = signal {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => Err(Error::Teamspeak(
                    sig.reason().unwrap_or_else(|| "operation aborted".into()),
                )),
                res = fut => res,
            }
        } else {
            fut.await
        }
    }
}
