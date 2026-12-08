//! Weak/strong internal client handles used by optional `open-protocol` and `stream` features.

#[cfg(feature = "stream")]
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use crate::Error;
use crate::throttle::CommandThrottle;
use crate::types::{ClientInfo, ClientStatus, CommandHandler, Logger, ViewStatus};
#[cfg(feature = "open-protocol")]
use crate::types::PluginCommandTarget;
#[cfg(feature = "stream")]
use crate::types::ServerInfo;
use crate::view::ViewStore;

use super::commands::exec_command_parts;
use super::{Client, ClientInner};

impl Client {
    pub(crate) fn weak_handle(&self) -> ClientWeak {
        ClientWeak {
            inner: Arc::downgrade(&self.inner),
            view: Arc::downgrade(&self.view),
            throttle: Arc::downgrade(&self.throttle),
            final_cmd_handler: Arc::downgrade(&self.final_cmd_handler),
            logger: Arc::downgrade(&self.logger),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ClientWeak {
    inner: std::sync::Weak<Mutex<ClientInner>>,
    view: std::sync::Weak<RwLock<ViewStore>>,
    throttle: std::sync::Weak<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: std::sync::Weak<Mutex<CommandHandler>>,
    logger: std::sync::Weak<dyn Logger>,
}

impl ClientWeak {
    pub(crate) fn upgrade(&self) -> Option<ClientHandle> {
        Some(ClientHandle {
            inner: self.inner.upgrade()?,
            view: self.view.upgrade()?,
            throttle: self.throttle.upgrade()?,
            final_cmd_handler: self.final_cmd_handler.upgrade()?,
            logger: self.logger.upgrade()?,
        })
    }
}

pub(crate) struct ClientHandle {
    inner: Arc<Mutex<ClientInner>>,
    view: Arc<RwLock<ViewStore>>,
    throttle: Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler: Arc<Mutex<CommandHandler>>,
    logger: Arc<dyn Logger>,
}

impl ClientHandle {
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

    #[cfg(feature = "open-protocol")]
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

    #[cfg(feature = "stream")]
    pub(crate) fn server_info(&self) -> Option<ServerInfo> {
        self.inner.lock().unwrap().server_info()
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
        let cmd = crate::api::build_plugin_command_line(name, data, target, target_id)?;
        exec_command_parts(
            &self.inner,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            &cmd,
            crate::api::CMD_TIMEOUT_MS,
            Some(expected_epoch),
            None,
        )
        .await?;
        Ok(())
    }

    #[cfg(feature = "stream")]
    pub(crate) async fn exec_command_for_stream(
        &self,
        cmd: &str,
        timeout_ms: u64,
        sent_flag: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        exec_command_parts(
            &self.inner,
            &self.throttle,
            &self.final_cmd_handler,
            &*self.logger,
            cmd,
            timeout_ms,
            None,
            sent_flag,
        )
        .await
    }
}
