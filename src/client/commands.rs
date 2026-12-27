//! Outbound command execution, command middleware, voice transmit, API shorthands, and file transfer helpers.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::client::command_tracker as commands;
use crate::client::throttle::CommandThrottle;
use crate::client::transport::PacketSender;
use crate::core::api::{
    ApiKey, ApiKeyCreated, ApiKeyListOptions, ApiKeyOptions, AvatarTransferOptions, Binding,
    BindingListOptions, ChannelMapping, ClientDatabaseEditOptions, ClientDatabaseEntry,
    ClientDatabasePageOptions, ClientDatabasePager, ClientPermissionOptions, ClientPermissionValue,
    Complaint, ComplaintListOptions, CustomProperty, CustomPropertyMatch, InstanceSettings,
    LogPage, LogViewOptions, MessageFlags, OfflineMessage, OwnPermission, PagingOptions,
    PermissionEntry, PermissionIdMapping, PermissionInfo, PermissionKey, PermissionListOptions,
    PermissionLocation, PermissionOverviewEntry, PermissionValue, PrivilegeKey,
    PrivilegeKeyOptions, ServerCreated, ServerDeleteOptions, ServerGroupPermissionOptions,
    ServerGroupPermissionValue, ServerListOptions, ServerSettings, ServerSnapshot,
    ServerSnapshotDeployOptions, ServerSnapshotOptions, ServerStopOptions, ServerVersion,
    TempPassword, TempPasswordOptions, VirtualServer, WhoAmI,
};
use crate::core::command::{
    CommandExecutor, CommandLine, CommandOptions, CommandRequest, LineOptions, OnSentCallback,
    ResponseSpec, encode_request,
};
use crate::core::events::{build_command_chain, build_line_chain, build_typed_command_chain};
use crate::core::types::{
    ActiveTransfer, ApiKeyScope, BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria,
    BanEntry, BanListOptions, BatchOptions, ChannelCreateProperties, ChannelEditProperties,
    ChannelGroup, ChannelGroupClientListOptions, ChannelGroupMembership, ChannelInfo,
    ChannelListOptions, ChannelMatch, ClientConnectionInfo, ClientDatabaseName,
    ClientEditProperties, ClientFindOptions, ClientInfo, ClientListOptions, ClientMatch,
    ClientUidInfo, ClientUpdateProperties, ClientsKickOptions, ClientsMoveOptions, CommandHandler,
    CommandMiddleware, FileDownloadInfo, FileDownloadOptions, FileEntry, FileOptions,
    FileRenameOptions, FileTransferStopOptions, FileTreeEntry, FileTreeOptions, FileUploadInfo,
    FileUploadOptions, GroupAutoUpdateType, GroupType, GroupWhisperTarget, KickReason, LogLevel,
    Logger, ServerConnectionInfo, ServerEditProperties, ServerGroup, ServerGroupMember,
    ServerGroupRef, ServerInfo, WhisperTargets,
};
#[cfg(feature = "s3")]
use crate::core::types::{
    CompleteS3UploadOptions, S3FileDownloadInfo, S3FileEntry, S3FileOptions, S3FileRename,
    S3FileUploadInfo,
};
use crate::file::classic::transfer::{self, FileTransferOptions, FtNotification};
use crate::file::classic::{DownloadFileOptions, UploadFileOptions};
#[cfg(feature = "s3")]
use crate::file::s3::{DownloadS3FileOptions, S3AvatarOptions, UploadS3FileOptions};
use crate::{AbortSignal, Error};

use super::{Client, ClientInner};

#[derive(Default)]
struct SendCallContext {
    voice_response: Option<ResponseSpec>,
    on_sent: Option<OnSentCallback>,
    no_wait: bool,
    expected_epoch: Option<u64>,
}

tokio::task_local! {
    static SEND_CALL_CTX: Arc<Mutex<SendCallContext>>;
}

pub(super) async fn send_through_line_chain(
    line_sender: &crate::core::types::LineSender,
    cmd: String,
    options: Option<CommandOptions>,
    voice_response: Option<ResponseSpec>,
    expected_epoch: Option<u64>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    let opts = options.unwrap_or_default();
    let name = crate::core::command::parse_command(&cmd)
        .map(|p| p.name)
        .unwrap_or_default();
    let line = CommandLine { name, text: cmd };
    let ctx = Arc::new(Mutex::new(SendCallContext {
        voice_response,
        on_sent: opts.on_sent,
        no_wait: false,
        expected_epoch,
    }));
    SEND_CALL_CTX
        .scope(ctx, async {
            line_sender(
                line,
                LineOptions {
                    signal: opts.signal,
                    timeout_ms: opts.timeout_ms,
                },
            )
            .await
        })
        .await
}

pub(super) async fn send_no_wait_through_line_chain(
    line_sender: &crate::core::types::LineSender,
    cmd: String,
    signal: Option<&crate::core::types::AbortSignal>,
) -> Result<(), Error> {
    let name = crate::core::command::parse_command(&cmd)
        .map(|p| p.name)
        .unwrap_or_default();
    let line = CommandLine { name, text: cmd };
    let ctx = Arc::new(Mutex::new(SendCallContext {
        voice_response: None,
        on_sent: None,
        no_wait: true,
        expected_epoch: None,
    }));
    SEND_CALL_CTX
        .scope(ctx, async {
            let _ = line_sender(
                line,
                LineOptions {
                    signal: signal.cloned(),
                    timeout_ms: None,
                },
            )
            .await?;
            Ok(())
        })
        .await
}

async fn exec_no_wait_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    handler_arc: &Arc<Mutex<crate::client::transport::PacketHandler>>,
    throttle_arc: &Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler_arc: &Arc<Mutex<CommandHandler>>,
    cmd: &str,
    signal: Option<&crate::core::types::AbortSignal>,
    session_down: &crate::core::types::AbortSignal,
) -> Result<(), Error> {
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }
    if !inner_arc.lock().can_send(handler_arc, false) {
        return Err(Error::NotConnected);
    }
    {
        let mut throttle = throttle_arc.lock().await;
        tokio::select! {
            biased;
            _ = session_down.wait_for_abort() => return Err(Error::NotConnected),
            res = throttle.wait(signal) => res?,
        }
    }
    if !inner_arc.lock().can_send(handler_arc, false) {
        return Err(Error::NotConnected);
    }
    let handler = final_cmd_handler_arc.lock().clone();
    handler(cmd.to_string()).await
}

impl Client {
    pub(super) fn build_cmd_handler_simple(
        middlewares: &[Box<dyn CommandMiddleware>],
        sender: &PacketSender,
    ) -> CommandHandler {
        let sender = sender.create_command_sender();
        let base: CommandHandler = Arc::new(move |cmd: String| {
            let sender = Arc::clone(&sender);
            Box::pin(async move {
                sender(cmd.into_bytes());
                Ok(())
            }) as Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
        });
        build_command_chain(middlewares, base)
    }

    pub(super) fn build_line_sender_chain(
        middlewares: &[Box<dyn crate::core::types::LineMiddleware>],
        inner_weak: Weak<Mutex<ClientInner>>,
        handler_arc: Arc<Mutex<crate::client::transport::PacketHandler>>,
        throttle_arc: Arc<tokio::sync::Mutex<CommandThrottle>>,
        final_cmd_handler_arc: Arc<Mutex<CommandHandler>>,
        logger: Arc<dyn Logger>,
    ) -> crate::core::types::LineSender {
        let inner_outer = inner_weak.clone();
        let base: crate::core::types::LineSender =
            Arc::new(move |line: CommandLine, options: LineOptions| {
                let inner_weak = inner_weak.clone();
                let handler_arc = Arc::clone(&handler_arc);
                let throttle_arc = Arc::clone(&throttle_arc);
                let final_cmd_handler_arc = Arc::clone(&final_cmd_handler_arc);
                let logger = Arc::clone(&logger);
                let (voice_response, on_sent, no_wait, expected_epoch) = SEND_CALL_CTX
                    .try_with(|ctx| {
                        let guard = ctx.lock();
                        let on_sent: Option<OnSentCallback> = if guard.on_sent.is_some() {
                            let ctx = Arc::clone(ctx);
                            Some(Arc::new(move || {
                                if let Some(cb) = ctx.lock().on_sent.take() {
                                    cb();
                                }
                            }))
                        } else {
                            None
                        };
                        (
                            guard.voice_response.clone(),
                            on_sent,
                            guard.no_wait,
                            guard.expected_epoch,
                        )
                    })
                    .unwrap_or((None, None, false, None));
                Box::pin(async move {
                    let Some(inner_arc) = inner_weak.upgrade() else {
                        return Err(Error::NotConnected);
                    };
                    let session_down = inner_arc.lock().session_down.clone();
                    if no_wait {
                        exec_no_wait_parts(
                            &inner_arc,
                            &handler_arc,
                            &throttle_arc,
                            &final_cmd_handler_arc,
                            &line.text,
                            options.signal.as_ref(),
                            &session_down,
                        )
                        .await?;
                        return Ok(Vec::new());
                    }
                    let timeout_ms = options.timeout_ms.unwrap_or(10_000);
                    exec_command_parts(
                        &inner_arc,
                        &handler_arc,
                        &throttle_arc,
                        &final_cmd_handler_arc,
                        logger.as_ref(),
                        &line.text,
                        timeout_ms,
                        expected_epoch,
                        on_sent,
                        voice_response.as_ref(),
                        options.signal.as_ref(),
                        Some(&session_down),
                    )
                    .await
                })
            });
        let chain = build_line_chain(middlewares, base);
        // Bound the ENTIRE `line_middleware` chain by `timeout_ms`, user `signal`, and `session_down`.
        Arc::new(move |line: CommandLine, mut options: LineOptions| {
            let chain = Arc::clone(&chain);
            let inner_outer = inner_outer.clone();
            let no_wait = SEND_CALL_CTX
                .try_with(|ctx| ctx.lock().no_wait)
                .unwrap_or(false);
            Box::pin(async move {
                let Some(inner_arc) = inner_outer.upgrade() else {
                    return Err(Error::NotConnected);
                };
                let session_down = inner_arc.lock().session_down.clone();
                if let Some(ref sig) = options.signal
                    && sig.is_aborted()
                {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
                let cmd_name = line.name.clone();
                let caller_signal = options.signal.take();
                let line_signal = AbortSignal::new();
                options.signal = Some(line_signal.clone());
                let timeout_ms = options.timeout_ms.unwrap_or(10_000);
                let fut = chain(line, options);
                let user_abort = async {
                    match caller_signal.as_ref() {
                        Some(sig) => {
                            sig.wait_for_abort().await;
                            sig.reason().unwrap_or_else(|| "aborted".to_string())
                        }
                        None => std::future::pending().await,
                    }
                };
                let timeout_fut = async {
                    if no_wait {
                        std::future::pending().await
                    } else {
                        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
                        Error::CommandTimeout {
                            command: cmd_name.clone(),
                        }
                    }
                };
                tokio::select! {
                    biased;
                    reason = user_abort => {
                        line_signal.abort_with_reason(reason.clone());
                        Err(Error::Teamspeak(reason))
                    }
                    res = fut => res,
                    _ = session_down.wait_for_abort() => {
                        let cause = inner_arc
                            .lock()
                            .last_disconnect_error
                            .clone()
                            .unwrap_or(Error::NotConnected);
                        line_signal.abort_with_reason(cause.to_string());
                        Err(cause)
                    }
                    err = timeout_fut => {
                        line_signal.abort_with_reason(err.to_string());
                        Err(err)
                    }
                }
            })
        })
    }

    pub(super) fn build_typed_cmd_handler_chain(
        middlewares: &[Box<dyn crate::core::types::TypedCommandMiddleware>],
        line_sender: crate::core::types::LineSender,
    ) -> crate::core::types::TypedCommandHandler {
        let base: crate::core::types::TypedCommandHandler = Arc::new(
            move |request: CommandRequest, options: Option<CommandOptions>| {
                let line_sender = Arc::clone(&line_sender);
                Box::pin(async move {
                    let voice_response = request.voice_response.clone();
                    let text = encode_request(&request, crate::core::helpers::hash_password)?;
                    let line = CommandLine {
                        name: request.command,
                        text,
                    };
                    let opts = options.unwrap_or_default();
                    let ctx = Arc::new(Mutex::new(SendCallContext {
                        voice_response,
                        on_sent: opts.on_sent,
                        no_wait: false,
                        expected_epoch: None,
                    }));
                    SEND_CALL_CTX
                        .scope(ctx, async {
                            line_sender(
                                line,
                                LineOptions {
                                    signal: opts.signal,
                                    timeout_ms: opts.timeout_ms,
                                },
                            )
                            .await
                        })
                        .await
                })
            },
        );
        build_typed_command_chain(middlewares, base)
    }

    // ---- Commands -------------------------------------------------------------

    /// Send a structured [`CommandRequest`] through `typed_command_middleware` and `line_middleware`,
    /// mirroring `teamspeak-js` `Client.send`.
    pub async fn send(
        &self,
        request: CommandRequest,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        (self.final_typed_cmd_handler)(request, options).await
    }

    /// Send a raw command line through `line_middleware` with optional [`CommandOptions`],
    /// mirroring `teamspeak-js` `Client.exec`.
    pub async fn exec_with_options(
        &self,
        cmd: &str,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        send_through_line_chain(
            &self.final_line_sender,
            cmd.to_string(),
            options,
            None,
            None,
        )
        .await
    }

    /// Send a command without waiting for a server `error` reply, with optional abort signal.
    pub async fn exec_no_wait(
        &self,
        cmd: &str,
        signal: Option<&crate::core::types::AbortSignal>,
    ) -> Result<(), Error> {
        send_no_wait_through_line_chain(&self.final_line_sender, cmd.to_string(), signal).await
    }

    pub async fn send_command_no_wait(&self, cmd: &str) -> Result<(), Error> {
        self.exec_no_wait(cmd, None).await
    }

    pub async fn exec_command(&self, cmd: &str, timeout_ms: u64) -> Result<(), Error> {
        self.exec_command_with_response(cmd, timeout_ms).await?;
        Ok(())
    }

    pub async fn send_raw_command(&self, cmd: &str, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::core::api::send_raw_command(self, cmd, params).await
    }

    pub async fn exec_command_with_response(
        &self,
        cmd: &str,
        timeout_ms: u64,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        self.exec_with_options(
            cmd,
            Some(CommandOptions {
                timeout_ms: Some(timeout_ms),
                ..Default::default()
            }),
        )
        .await
    }

    pub fn use_command_middleware(&self, mw: Vec<Box<dyn CommandMiddleware>>) -> &Self {
        let sender = self.handler.lock().create_packet_sender();
        let new_handler = {
            let mut inner = self.inner.lock();
            inner.cmd_middlewares.extend(mw);
            Self::build_cmd_handler_simple(&inner.cmd_middlewares, &sender)
        };
        *self.final_cmd_handler.lock() = new_handler;
        self
    }

    // ---- API shorthand --------------------------------------------------------

    pub fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        self.handle.send_voice(data, codec)
    }

    /// Send an unencrypted direct voice whisper to up to 255 channels and/or 32 clients.
    pub fn send_whisper(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
    ) -> Result<(), Error> {
        self.handle.send_whisper(data, targets, codec)
    }

    /// Send an unencrypted group voice whisper (`NewProtocol | Unencrypted`).
    pub fn send_group_whisper(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
    ) -> Result<(), Error> {
        self.handle.send_group_whisper(data, target, codec)
    }

    /// Fetch detailed configuration information for a channel via `channelinfo`.
    pub async fn get_channel_info(&self, channel_id: u64) -> Result<ChannelInfo, Error> {
        crate::core::api::get_channel_info(self, channel_id).await
    }

    /// List every channel on the server, with extra fields controlled by [`ChannelListOptions`] (all on by default).
    pub async fn list_channels(
        &self,
        options: ChannelListOptions,
    ) -> Result<Vec<ChannelInfo>, Error> {
        crate::core::api::list_channels(self, options).await
    }

    /// List every server group (`servergrouplist`).
    pub async fn list_server_groups(&self) -> Result<Vec<ServerGroup>, Error> {
        crate::core::api::list_server_groups(self).await
    }

    /// List every channel group (`channelgrouplist`).
    pub async fn list_channel_groups(&self) -> Result<Vec<ChannelGroup>, Error> {
        crate::core::api::list_channel_groups(self).await
    }

    /// Fetch a channel's description via `channelgetdescription`.
    pub async fn get_channel_description(&self, channel_id: u64) -> Result<String, Error> {
        crate::core::api::get_channel_description(self, channel_id).await
    }

    /// Query `serverinfo`, refresh the local non-counter cache, and return the full [`ServerInfo`].
    pub async fn get_server_info(&self) -> Result<ServerInfo, Error> {
        crate::core::api::get_server_info(self).await
    }

    /// Query `serverinfo` and return the raw wire map verbatim (including live counters).
    pub async fn get_server_info_raw(
        &self,
        options: Option<CommandOptions>,
    ) -> Result<HashMap<String, String>, Error> {
        crate::core::api::get_server_info_raw(self, options).await
    }

    /// Query `servergetvariables`, refresh the local non-counter cache, and return the merged [`ServerInfo`].
    pub async fn get_server_variables(&self) -> Result<ServerInfo, Error> {
        crate::core::api::get_server_variables(self).await
    }

    /// Query `servergetvariables` and return the raw wire map verbatim (including live counters).
    pub async fn get_server_variables_raw(
        &self,
        options: Option<CommandOptions>,
    ) -> Result<HashMap<String, String>, Error> {
        crate::core::api::get_server_variables_raw(self, options).await
    }

    pub async fn edit_server_settings(
        &self,
        settings: &ServerSettings,
        options: Option<CommandOptions>,
    ) -> Result<(), Error> {
        crate::core::api::edit_server_settings(self, settings, options).await
    }

    pub async fn get_host_info(
        &self,
        options: Option<CommandOptions>,
    ) -> Result<HashMap<String, String>, Error> {
        crate::core::api::get_host_info(self, options).await
    }

    pub async fn get_instance_info(
        &self,
        options: Option<CommandOptions>,
    ) -> Result<HashMap<String, String>, Error> {
        crate::core::api::get_instance_info(self, options).await
    }

    pub async fn edit_instance(
        &self,
        settings: &InstanceSettings,
        options: Option<CommandOptions>,
    ) -> Result<(), Error> {
        crate::core::api::edit_instance(self, settings, options).await
    }

    pub async fn list_bindings(&self, options: BindingListOptions) -> Result<Vec<Binding>, Error> {
        crate::core::api::list_bindings(self, options).await
    }

    pub async fn get_server_id_by_port(
        &self,
        port: u16,
        options: Option<CommandOptions>,
    ) -> Result<u64, Error> {
        crate::core::api::get_server_id_by_port(self, port, options).await
    }

    pub async fn list_servers(
        &self,
        options: ServerListOptions,
    ) -> Result<Vec<VirtualServer>, Error> {
        crate::core::api::list_servers(self, options).await
    }

    pub async fn create_server(
        &self,
        name: &str,
        settings: &ServerSettings,
        options: Option<CommandOptions>,
    ) -> Result<ServerCreated, Error> {
        crate::core::api::create_server(self, name, settings, options).await
    }

    pub async fn start_server(
        &self,
        sid: u64,
        options: Option<CommandOptions>,
    ) -> Result<(), Error> {
        crate::core::api::start_server(self, sid, options).await
    }

    pub async fn stop_server(&self, sid: u64, options: ServerStopOptions) -> Result<(), Error> {
        crate::core::api::stop_server(self, sid, options).await
    }

    pub async fn delete_server(&self, sid: u64, options: ServerDeleteOptions) -> Result<(), Error> {
        crate::core::api::delete_server(self, sid, options).await
    }

    pub async fn stop_instance(&self, options: ServerStopOptions) -> Result<(), Error> {
        crate::core::api::stop_instance(self, options).await
    }

    pub async fn send_global_message(
        &self,
        message: &str,
        options: Option<CommandOptions>,
    ) -> Result<(), Error> {
        crate::core::api::send_global_message(self, message, options).await
    }

    pub async fn create_server_snapshot(
        &self,
        options: ServerSnapshotOptions,
    ) -> Result<ServerSnapshot, Error> {
        crate::core::api::create_server_snapshot(self, options).await
    }

    pub async fn deploy_server_snapshot(
        &self,
        snapshot: &ServerSnapshot,
        options: ServerSnapshotDeployOptions,
    ) -> Result<Vec<ChannelMapping>, Error> {
        crate::core::api::deploy_server_snapshot(self, snapshot, options).await
    }

    pub async fn subscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::core::api::subscribe_channel(self, channel_id).await
    }

    pub async fn unsubscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::core::api::unsubscribe_channel(self, channel_id).await
    }

    pub async fn subscribe_all_channels(&self) -> Result<(), Error> {
        crate::core::api::subscribe_all_channels(self).await
    }

    pub async fn unsubscribe_all_channels(&self) -> Result<(), Error> {
        crate::core::api::unsubscribe_all_channels(self).await
    }

    pub async fn list_clients(&self, options: ClientListOptions) -> Result<Vec<ClientInfo>, Error> {
        crate::core::api::list_clients(self, options).await
    }

    pub async fn find_clients(
        &self,
        pattern: &str,
        options: ClientFindOptions,
    ) -> Result<Vec<ClientMatch>, Error> {
        crate::core::api::find_clients(self, pattern, options).await
    }

    pub async fn get_client_uid_info_by_id(&self, clid: i32) -> Result<ClientUidInfo, Error> {
        crate::core::api::get_client_uid_info_by_id(self, clid).await
    }

    pub async fn get_client_ids(&self, uid: &str) -> Result<Vec<ClientMatch>, Error> {
        crate::core::api::get_client_ids(self, uid).await
    }

    pub async fn verify_server_password(&self, password: &str) -> Result<bool, Error> {
        crate::core::api::verify_server_password(self, password).await
    }

    pub async fn edit_server(&self, properties: &ServerEditProperties) -> Result<(), Error> {
        crate::core::api::edit_server(self, properties).await
    }

    pub async fn get_server_connection_info(&self) -> Result<ServerConnectionInfo, Error> {
        crate::core::api::get_server_connection_info(self).await
    }

    pub async fn verify_channel_password(
        &self,
        channel_id: u64,
        password: &str,
    ) -> Result<bool, Error> {
        crate::core::api::verify_channel_password(self, channel_id, password).await
    }

    pub async fn create_channel(&self, properties: &ChannelCreateProperties) -> Result<u64, Error> {
        crate::core::api::create_channel(self, properties).await
    }

    pub async fn edit_channel(
        &self,
        channel_id: u64,
        properties: &ChannelEditProperties,
    ) -> Result<(), Error> {
        crate::core::api::edit_channel(self, channel_id, properties).await
    }

    pub async fn delete_channel(&self, channel_id: u64, force: bool) -> Result<(), Error> {
        crate::core::api::delete_channel(self, channel_id, force).await
    }

    pub async fn move_channel(
        &self,
        channel_id: u64,
        parent_id: u64,
        order: Option<u64>,
    ) -> Result<(), Error> {
        crate::core::api::move_channel(self, channel_id, parent_id, order).await
    }

    pub async fn find_channels(&self, pattern: &str) -> Result<Vec<ChannelMatch>, Error> {
        crate::core::api::find_channels(self, pattern).await
    }

    pub async fn move_clients(
        &self,
        client_ids: &[i32],
        channel_id: u64,
        options: &ClientsMoveOptions,
    ) -> Result<(), Error> {
        crate::core::api::move_clients(self, client_ids, channel_id, options).await
    }

    pub async fn kick_clients(
        &self,
        client_ids: &[i32],
        reason: KickReason,
        options: &ClientsKickOptions,
    ) -> Result<(), Error> {
        crate::core::api::kick_clients(self, client_ids, reason, options).await
    }

    pub async fn mute_clients(&self, client_ids: &[i32]) -> Result<(), Error> {
        crate::core::api::mute_clients(self, client_ids).await
    }

    pub async fn unmute_clients(&self, client_ids: &[i32]) -> Result<(), Error> {
        crate::core::api::unmute_clients(self, client_ids).await
    }

    pub async fn update_client(&self, properties: &ClientUpdateProperties) -> Result<(), Error> {
        crate::core::api::update_client(self, properties).await
    }

    pub async fn update_client_raw(&self, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::core::api::update_client_raw(self, params).await
    }

    pub async fn edit_client(
        &self,
        clid: i32,
        properties: &ClientEditProperties,
    ) -> Result<(), Error> {
        crate::core::api::edit_client(self, clid, properties).await
    }

    pub async fn get_client_connection_info(
        &self,
        clid: i32,
    ) -> Result<ClientConnectionInfo, Error> {
        crate::core::api::get_client_connection_info(self, clid).await
    }

    pub async fn send_chat_composing(&self, clid: i32) -> Result<(), Error> {
        crate::core::api::send_chat_composing(self, clid).await
    }

    pub async fn close_private_chat(&self, clid: i32) -> Result<(), Error> {
        crate::core::api::close_private_chat(self, clid).await
    }

    pub async fn get_client_uid_by_id(&self, clid: i32) -> Result<String, Error> {
        crate::core::api::get_client_uid_by_id(self, clid).await
    }

    pub async fn get_client_dbid_by_uid(&self, uid: &str) -> Result<u64, Error> {
        crate::core::api::get_client_dbid_by_uid(self, uid).await
    }

    pub async fn get_client_name_by_dbid(
        &self,
        client_db_id: u64,
    ) -> Result<ClientDatabaseName, Error> {
        crate::core::api::get_client_name_by_dbid(self, client_db_id).await
    }

    pub async fn get_client_name_by_uid(&self, uid: &str) -> Result<ClientDatabaseName, Error> {
        crate::core::api::get_client_name_by_uid(self, uid).await
    }

    pub async fn send_private_message(&self, clid: i32, message: &str) -> Result<(), Error> {
        crate::core::api::send_private_message(self, clid, message).await
    }

    pub async fn send_channel_message(&self, message: &str) -> Result<(), Error> {
        crate::core::api::send_channel_message(self, message).await
    }

    pub async fn send_server_message(&self, message: &str) -> Result<(), Error> {
        crate::core::api::send_server_message(self, message).await
    }

    pub async fn create_server_group(
        &self,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::core::api::create_server_group(self, name, group_type).await
    }

    pub async fn delete_server_group(&self, group_id: u64, force: bool) -> Result<(), Error> {
        crate::core::api::delete_server_group(self, group_id, force).await
    }

    pub async fn rename_server_group(&self, group_id: u64, name: &str) -> Result<(), Error> {
        crate::core::api::rename_server_group(self, group_id, name).await
    }

    pub async fn copy_server_group(
        &self,
        source_group_id: u64,
        target_group_id: u64,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::core::api::copy_server_group(
            self,
            source_group_id,
            target_group_id,
            name,
            group_type,
        )
        .await
    }

    pub async fn add_client_to_server_group(
        &self,
        group_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::core::api::add_client_to_server_group(self, group_id, client_db_id).await
    }

    pub async fn add_clients_to_server_group(
        &self,
        group_id: u64,
        client_db_ids: &[u64],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_clients_to_server_group(self, group_id, client_db_ids, options).await
    }

    pub async fn remove_client_from_server_group(
        &self,
        group_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::core::api::remove_client_from_server_group(self, group_id, client_db_id).await
    }

    pub async fn remove_clients_from_server_group(
        &self,
        group_id: u64,
        client_db_ids: &[u64],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::remove_clients_from_server_group(self, group_id, client_db_ids, options)
            .await
    }

    pub async fn list_server_group_clients(
        &self,
        group_id: u64,
        names: bool,
    ) -> Result<Vec<ServerGroupMember>, Error> {
        crate::core::api::list_server_group_clients(self, group_id, names).await
    }

    pub async fn get_server_groups_by_client(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<ServerGroupRef>, Error> {
        crate::core::api::get_server_groups_by_client(self, client_db_id).await
    }

    pub async fn create_channel_group(
        &self,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::core::api::create_channel_group(self, name, group_type).await
    }

    pub async fn delete_channel_group(&self, group_id: u64, force: bool) -> Result<(), Error> {
        crate::core::api::delete_channel_group(self, group_id, force).await
    }

    pub async fn rename_channel_group(&self, group_id: u64, name: &str) -> Result<(), Error> {
        crate::core::api::rename_channel_group(self, group_id, name).await
    }

    pub async fn copy_channel_group(
        &self,
        source_group_id: u64,
        target_group_id: u64,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::core::api::copy_channel_group(
            self,
            source_group_id,
            target_group_id,
            name,
            group_type,
        )
        .await
    }

    pub async fn set_client_channel_group(
        &self,
        group_id: u64,
        channel_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::core::api::set_client_channel_group(self, group_id, channel_id, client_db_id).await
    }

    pub async fn list_channel_group_clients(
        &self,
        options: ChannelGroupClientListOptions,
    ) -> Result<Vec<ChannelGroupMembership>, Error> {
        crate::core::api::list_channel_group_clients(self, options).await
    }

    pub async fn ban_client(
        &self,
        clid: i32,
        options: &BanClientOptions,
    ) -> Result<Vec<u64>, Error> {
        crate::core::api::ban_client(self, clid, options).await
    }

    pub async fn ban_clients(
        &self,
        client_ids: &[i32],
        options: &BanClientsOptions,
    ) -> Result<Vec<u64>, Error> {
        crate::core::api::ban_clients(self, client_ids, options).await
    }

    pub async fn list_bans(&self, options: BanListOptions) -> Result<Vec<BanEntry>, Error> {
        crate::core::api::list_bans(self, options).await
    }

    pub async fn find_bans(&self, criteria: &BanCriteria) -> Result<Vec<BanEntry>, Error> {
        crate::core::api::find_bans(self, criteria).await
    }

    pub async fn add_ban(&self, ban: &BanAddOptions) -> Result<Option<u64>, Error> {
        crate::core::api::add_ban(self, ban).await
    }

    pub async fn delete_ban(&self, ban_id: u64) -> Result<(), Error> {
        crate::core::api::delete_ban(self, ban_id).await
    }

    pub async fn delete_all_bans(&self) -> Result<(), Error> {
        crate::core::api::delete_all_bans(self).await
    }

    // ---- Permissions shorthands -----------------------------------------------

    pub async fn list_permissions(&self) -> Result<Vec<PermissionInfo>, Error> {
        crate::core::api::list_permissions(self).await
    }

    pub async fn get_permission_id_by_name(&self, name: &str) -> Result<Option<u32>, Error> {
        crate::core::api::get_permission_id_by_name(self, name).await
    }

    pub async fn get_permission_ids_by_name<S: AsRef<str>>(
        &self,
        names: &[S],
    ) -> Result<Vec<PermissionIdMapping>, Error> {
        crate::core::api::get_permission_ids_by_name(self, names).await
    }

    pub async fn find_permission(
        &self,
        permission: impl Into<PermissionKey>,
    ) -> Result<Vec<PermissionLocation>, Error> {
        crate::core::api::find_permission(self, permission).await
    }

    pub async fn get_own_permission(
        &self,
        permission: impl Into<PermissionKey>,
    ) -> Result<OwnPermission, Error> {
        crate::core::api::get_own_permission(self, permission).await
    }

    pub async fn get_own_permissions(
        &self,
        permissions: &[PermissionKey],
    ) -> Result<Vec<OwnPermission>, Error> {
        crate::core::api::get_own_permissions(self, permissions).await
    }

    pub async fn get_permission_overview(
        &self,
        channel_id: u64,
        client_db_id: u64,
    ) -> Result<Vec<PermissionOverviewEntry>, Error> {
        crate::core::api::get_permission_overview(self, channel_id, client_db_id).await
    }

    pub async fn reset_permissions(&self) -> Result<String, Error> {
        crate::core::api::reset_permissions(self).await
    }

    pub async fn list_server_group_permissions(
        &self,
        group_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::core::api::list_server_group_permissions(self, group_id, options).await
    }

    pub async fn add_server_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ServerGroupPermissionOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_server_group_permission(self, group_id, permission, value, options)
            .await
    }

    pub async fn add_server_group_permissions(
        &self,
        group_id: u64,
        permissions: &[ServerGroupPermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_server_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn delete_server_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_server_group_permission(self, group_id, permission).await
    }

    pub async fn delete_server_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionKey],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::delete_server_group_permissions(self, group_id, permissions, options)
            .await
    }

    pub async fn add_server_group_permission_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ServerGroupPermissionOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_server_group_permission_by_type(
            self, group_type, permission, value, options,
        )
        .await
    }

    pub async fn add_server_group_permissions_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permissions: &[ServerGroupPermissionValue],
    ) -> Result<(), Error> {
        crate::core::api::add_server_group_permissions_by_type(self, group_type, permissions).await
    }

    pub async fn delete_server_group_permission_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_server_group_permission_by_type(self, group_type, permission).await
    }

    pub async fn delete_server_group_permissions_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::core::api::delete_server_group_permissions_by_type(self, group_type, permissions)
            .await
    }

    pub async fn list_channel_group_permissions(
        &self,
        group_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::core::api::list_channel_group_permissions(self, group_id, options).await
    }

    pub async fn add_channel_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_group_permission(self, group_id, permission, value).await
    }

    pub async fn add_channel_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn delete_channel_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_group_permission(self, group_id, permission).await
    }

    pub async fn delete_channel_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionKey],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_group_permissions(self, group_id, permissions, options)
            .await
    }

    pub async fn list_channel_permissions(
        &self,
        channel_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::core::api::list_channel_permissions(self, channel_id, options).await
    }

    pub async fn add_channel_permission(
        &self,
        channel_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_permission(self, channel_id, permission, value).await
    }

    pub async fn add_channel_permissions(
        &self,
        channel_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_permissions(self, channel_id, permissions, options).await
    }

    pub async fn delete_channel_permission(
        &self,
        channel_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_permission(self, channel_id, permission).await
    }

    pub async fn delete_channel_permissions(
        &self,
        channel_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_permissions(self, channel_id, permissions).await
    }

    pub async fn list_client_permissions(
        &self,
        client_db_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::core::api::list_client_permissions(self, client_db_id, options).await
    }

    pub async fn add_client_permission(
        &self,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ClientPermissionOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_client_permission(self, client_db_id, permission, value, options)
            .await
    }

    pub async fn add_client_permissions(
        &self,
        client_db_id: u64,
        permissions: &[ClientPermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_client_permissions(self, client_db_id, permissions, options).await
    }

    pub async fn delete_client_permission(
        &self,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_client_permission(self, client_db_id, permission).await
    }

    pub async fn delete_client_permissions(
        &self,
        client_db_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::core::api::delete_client_permissions(self, client_db_id, permissions).await
    }

    pub async fn list_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::core::api::list_channel_client_permissions(self, channel_id, client_db_id, options)
            .await
    }

    pub async fn add_channel_client_permission(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_client_permission(
            self,
            channel_id,
            client_db_id,
            permission,
            value,
        )
        .await
    }

    pub async fn add_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::core::api::add_channel_client_permissions(
            self,
            channel_id,
            client_db_id,
            permissions,
            options,
        )
        .await
    }

    pub async fn delete_channel_client_permission(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_client_permission(
            self,
            channel_id,
            client_db_id,
            permission,
        )
        .await
    }

    pub async fn delete_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::core::api::delete_channel_client_permissions(
            self,
            channel_id,
            client_db_id,
            permissions,
        )
        .await
    }

    // ---- Offline client database, custom properties, whoami & version ---------

    pub async fn list_client_database(
        &self,
        options: ClientDatabasePageOptions,
    ) -> Result<Vec<ClientDatabaseEntry>, Error> {
        crate::core::api::list_client_database(self, options).await
    }

    pub fn iterate_client_database(
        &self,
        options: PagingOptions,
    ) -> Result<ClientDatabasePager<'_>, Error> {
        crate::core::api::iterate_client_database(self, options)
    }

    pub async fn list_all_client_database(
        &self,
        options: PagingOptions,
    ) -> Result<Vec<ClientDatabaseEntry>, Error> {
        crate::core::api::list_all_client_database(self, options).await
    }

    pub async fn find_client_database(&self, pattern: &str) -> Result<Vec<u64>, Error> {
        crate::core::api::find_client_database(self, pattern).await
    }

    pub async fn find_client_database_by_uid(&self, pattern: &str) -> Result<Vec<u64>, Error> {
        crate::core::api::find_client_database_by_uid(self, pattern).await
    }

    pub async fn get_client_database_info(
        &self,
        client_db_id: u64,
    ) -> Result<ClientDatabaseEntry, Error> {
        crate::core::api::get_client_database_info(self, client_db_id).await
    }

    pub async fn edit_client_database(
        &self,
        client_db_id: u64,
        edit: &ClientDatabaseEditOptions,
    ) -> Result<(), Error> {
        crate::core::api::edit_client_database(self, client_db_id, edit).await
    }

    pub async fn delete_client_database(&self, client_db_id: u64) -> Result<(), Error> {
        crate::core::api::delete_client_database(self, client_db_id).await
    }

    pub async fn get_custom_properties(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<CustomProperty>, Error> {
        crate::core::api::get_custom_properties(self, client_db_id).await
    }

    pub async fn list_custom_properties(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<CustomProperty>, Error> {
        crate::core::api::list_custom_properties(self, client_db_id).await
    }

    pub async fn find_custom_property(
        &self,
        ident: &str,
        pattern: &str,
    ) -> Result<Vec<CustomPropertyMatch>, Error> {
        crate::core::api::find_custom_property(self, ident, pattern).await
    }

    pub async fn set_custom_property(
        &self,
        client_db_id: u64,
        ident: &str,
        value: &str,
    ) -> Result<(), Error> {
        crate::core::api::set_custom_property(self, client_db_id, ident, value).await
    }

    pub async fn delete_custom_property(
        &self,
        client_db_id: u64,
        ident: &str,
    ) -> Result<(), Error> {
        crate::core::api::delete_custom_property(self, client_db_id, ident).await
    }

    pub async fn who_am_i(&self) -> Result<WhoAmI, Error> {
        crate::core::api::who_am_i(self).await
    }

    pub async fn get_version(&self) -> Result<ServerVersion, Error> {
        crate::core::api::get_version(self).await
    }

    // ---- Privilege keys, temporary passwords & credentials shorthands ---------

    pub async fn list_privilege_keys(&self) -> Result<Vec<PrivilegeKey>, Error> {
        crate::core::api::list_privilege_keys(self).await
    }

    pub async fn add_privilege_key(&self, key: &PrivilegeKeyOptions) -> Result<String, Error> {
        crate::core::api::add_privilege_key(self, key).await
    }

    pub async fn delete_privilege_key(&self, token: &str) -> Result<(), Error> {
        crate::core::api::delete_privilege_key(self, token).await
    }

    pub async fn use_privilege_key(&self, token: &str) -> Result<(), Error> {
        crate::core::api::use_privilege_key(self, token).await
    }

    pub async fn list_temp_passwords(&self) -> Result<Vec<TempPassword>, Error> {
        crate::core::api::list_temp_passwords(self).await
    }

    pub async fn add_temp_password(&self, temp: &TempPasswordOptions) -> Result<(), Error> {
        crate::core::api::add_temp_password(self, temp).await
    }

    pub async fn delete_temp_password(&self, password: &str) -> Result<(), Error> {
        crate::core::api::delete_temp_password(self, password).await
    }

    pub async fn add_api_key(
        &self,
        scope: ApiKeyScope,
        options: ApiKeyOptions,
    ) -> Result<ApiKeyCreated, Error> {
        crate::core::api::add_api_key(self, scope, options).await
    }

    pub async fn list_api_keys(&self, options: ApiKeyListOptions) -> Result<Vec<ApiKey>, Error> {
        crate::core::api::list_api_keys(self, options).await
    }

    pub async fn delete_api_key(&self, id: u64) -> Result<(), Error> {
        crate::core::api::delete_api_key(self, id).await
    }

    pub async fn set_query_login(&self, name: &str) -> Result<String, Error> {
        crate::core::api::set_query_login(self, name).await
    }

    // ---- Offline messages, complaints & server log shorthands -----------------

    pub async fn list_messages(&self) -> Result<Vec<OfflineMessage>, Error> {
        crate::core::api::list_messages(self).await
    }

    pub async fn get_message(&self, message_id: u64) -> Result<OfflineMessage, Error> {
        crate::core::api::get_message(self, message_id).await
    }

    pub async fn send_offline_message(
        &self,
        uid: &str,
        subject: &str,
        message: &str,
    ) -> Result<(), Error> {
        crate::core::api::send_offline_message(self, uid, subject, message).await
    }

    pub async fn delete_message(&self, message_id: u64) -> Result<(), Error> {
        crate::core::api::delete_message(self, message_id).await
    }

    pub async fn update_message_flag(
        &self,
        message_id: u64,
        flags: MessageFlags,
    ) -> Result<(), Error> {
        crate::core::api::update_message_flag(self, message_id, flags).await
    }

    pub async fn list_complaints(
        &self,
        options: ComplaintListOptions,
    ) -> Result<Vec<Complaint>, Error> {
        crate::core::api::list_complaints(self, options).await
    }

    pub async fn add_complaint(
        &self,
        target_client_db_id: u64,
        message: &str,
    ) -> Result<(), Error> {
        crate::core::api::add_complaint(self, target_client_db_id, message).await
    }

    pub async fn delete_complaint(
        &self,
        target_client_db_id: u64,
        from_client_db_id: u64,
    ) -> Result<(), Error> {
        crate::core::api::delete_complaint(self, target_client_db_id, from_client_db_id).await
    }

    pub async fn delete_all_complaints(&self, target_client_db_id: u64) -> Result<(), Error> {
        crate::core::api::delete_all_complaints(self, target_client_db_id).await
    }

    pub async fn view_log(&self, options: LogViewOptions) -> Result<LogPage, Error> {
        crate::core::api::view_log(self, options).await
    }

    pub async fn add_log(&self, level: LogLevel, message: &str) -> Result<(), Error> {
        crate::core::api::add_log(self, level, message).await
    }

    pub(crate) fn apply_server_info_response(&self, row: &HashMap<String, String>) {
        self.inner.lock().merge_server_info(row, false);
    }

    pub(crate) fn apply_server_variables_response(
        &self,
        row: &HashMap<String, String>,
    ) -> ServerInfo {
        let mut inner = self.inner.lock();
        inner.merge_server_info(row, false);
        inner
            .server_info()
            .unwrap_or_else(|| crate::client::capabilities::build_server_info(row))
    }

    // ---- File Transfer --------------------------------------------------------

    pub async fn file_transfer_init_upload(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
        size: u64,
        overwrite: bool,
    ) -> Result<FileUploadInfo, Error> {
        self.file_transfer_init_upload_with_options(
            channel_id,
            path,
            size,
            &FileUploadOptions {
                password: if password.is_empty() {
                    None
                } else {
                    Some(password.to_string())
                },
                overwrite,
                resume: false,
                timeout_ms: None,
            },
        )
        .await
    }

    pub async fn file_transfer_init_upload_with_options(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        options: &FileUploadOptions,
    ) -> Result<FileUploadInfo, Error> {
        self.file_transfer_init_upload_with_signal(channel_id, path, size, options, None)
            .await
    }

    pub(crate) async fn file_transfer_init_upload_with_signal(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        options: &FileUploadOptions,
        signal: Option<&AbortSignal>,
    ) -> Result<FileUploadInfo, Error> {
        transfer::check_aborted(signal)?;
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock();
            inner.ft_track.register()
        };
        let cmd = transfer::build_ft_init_upload_with_options(
            channel_id,
            path,
            options.password.as_deref().unwrap_or(""),
            size,
            cftid,
            options.overwrite,
            options.resume,
        );
        let timeout_ms = options.timeout_ms.unwrap_or(10_000);
        let cmd_opts = CommandOptions {
            timeout_ms: Some(timeout_ms),
            signal: signal.cloned(),
            ..Default::default()
        };

        let result = tokio::select! {
            biased;
            _ = async {
                if let Some(sig) = signal {
                    sig.wait_for_abort().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                self.inner.lock().ft_track.unregister(cftid);
                return Err(Error::FileTransfer(
                    signal
                        .and_then(AbortSignal::reason)
                        .unwrap_or_else(|| "file transfer aborted".to_string()),
                ));
            }
            cmd_res = self.exec_with_options(&cmd, Some(cmd_opts)) => {
                self.inner.lock().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    let ftkey = row.get("ftkey").cloned().unwrap_or_default();
                    if ftkey.is_empty() {
                        return Err(Error::NoData(crate::core::errors::NoDataError::new("ftinitupload")));
                    }
                    return Ok(FileUploadInfo {
                        file_transfer_key: ftkey,
                        size,
                        seek_position: crate::core::helpers::parse_u64(
                            row.get("seekpos").map(String::as_str).unwrap_or(""),
                        ),
                        client_file_transfer_id: crate::core::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::core::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::core::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                        ip: transfer::normalize_transfer_host(row.get("ip").map(String::as_str)),
                    });
                }
                return Err(Error::NoData(crate::core::errors::NoDataError::new("ftinitupload")));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_millis(timeout_ms)) => ft_res?,
        };

        match result {
            FtNotification::Upload(mut info) => {
                if info.file_transfer_key.is_empty() {
                    return Err(Error::NoData(crate::core::errors::NoDataError::new(
                        "ftinitupload",
                    )));
                }
                info.size = size;
                Ok(info)
            }
            FtNotification::Download(_) => {
                Err(Error::FileTransfer("unexpected download response".into()))
            }
            FtNotification::Status(st) => {
                if st.status == 0 {
                    return Err(Error::NoData(crate::core::errors::NoDataError::new(
                        "ftinitupload",
                    )));
                }
                Err(Error::ServerError {
                    id: st.status.to_string(),
                    server_message: st.message,
                    extra_message: st.extra_message,
                    failed_permission_id: None,
                    failed_permission: None,
                })
            }
        }
    }

    pub async fn file_transfer_init_download(
        &self,
        channel_id: u64,
        path: &str,
        password: &str,
    ) -> Result<FileDownloadInfo, Error> {
        self.file_transfer_init_download_with_options(
            channel_id,
            path,
            &FileDownloadOptions {
                password: if password.is_empty() {
                    None
                } else {
                    Some(password.to_string())
                },
                seek_position: 0,
                timeout_ms: None,
            },
        )
        .await
    }

    pub async fn file_transfer_init_download_with_options(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileDownloadOptions,
    ) -> Result<FileDownloadInfo, Error> {
        self.file_transfer_init_download_with_signal(channel_id, path, options, None)
            .await
    }

    pub(crate) async fn file_transfer_init_download_with_signal(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileDownloadOptions,
        signal: Option<&AbortSignal>,
    ) -> Result<FileDownloadInfo, Error> {
        transfer::check_aborted(signal)?;
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock();
            inner.ft_track.register()
        };
        let cmd = transfer::build_ft_init_download_with_options(
            channel_id,
            path,
            options.password.as_deref().unwrap_or(""),
            cftid,
            options.seek_position,
        );
        let timeout_ms = options.timeout_ms.unwrap_or(10_000);
        let cmd_opts = CommandOptions {
            timeout_ms: Some(timeout_ms),
            signal: signal.cloned(),
            ..Default::default()
        };

        let result = tokio::select! {
            biased;
            _ = async {
                if let Some(sig) = signal {
                    sig.wait_for_abort().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                self.inner.lock().ft_track.unregister(cftid);
                return Err(Error::FileTransfer(
                    signal
                        .and_then(AbortSignal::reason)
                        .unwrap_or_else(|| "file transfer aborted".to_string()),
                ));
            }
            cmd_res = self.exec_with_options(&cmd, Some(cmd_opts)) => {
                self.inner.lock().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    let ftkey = row.get("ftkey").cloned().unwrap_or_default();
                    if ftkey.is_empty() {
                        return Err(Error::NoData(crate::core::errors::NoDataError::new("ftinitdownload")));
                    }
                    return Ok(FileDownloadInfo {
                        file_transfer_key: ftkey,
                        size: crate::core::helpers::parse_u64(
                            row.get("size").map(String::as_str).unwrap_or(""),
                        ),
                        seek_position: options.seek_position,
                        client_file_transfer_id: crate::core::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::core::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::core::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                        ip: transfer::normalize_transfer_host(row.get("ip").map(String::as_str)),
                    });
                }
                return Err(Error::NoData(crate::core::errors::NoDataError::new("ftinitdownload")));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_millis(timeout_ms)) => ft_res?,
        };

        match result {
            FtNotification::Download(mut info) => {
                if info.file_transfer_key.is_empty() {
                    return Err(Error::NoData(crate::core::errors::NoDataError::new(
                        "ftinitdownload",
                    )));
                }
                info.seek_position = options.seek_position;
                Ok(info)
            }
            FtNotification::Upload(_) => {
                Err(Error::FileTransfer("unexpected upload response".into()))
            }
            FtNotification::Status(st) => {
                if st.status == 0 {
                    return Err(Error::NoData(crate::core::errors::NoDataError::new(
                        "ftinitdownload",
                    )));
                }
                Err(Error::ServerError {
                    id: st.status.to_string(),
                    server_message: st.message,
                    extra_message: st.extra_message,
                    failed_permission_id: None,
                    failed_permission: None,
                })
            }
        }
    }

    pub(super) async fn wait_file_transfer(
        &self,
        cftid: i32,
        receiver: &mut oneshot::Receiver<FtNotification>,
        timeout: Duration,
    ) -> Result<FtNotification, Error> {
        let result = tokio::time::timeout(timeout, receiver).await;
        self.inner.lock().ft_track.unregister(cftid);
        result
            .map_err(|_| Error::FileTransferTimeout)?
            .map_err(|_| Error::Teamspeak("file transfer channel closed".into()))
    }

    pub async fn upload_file_data<R: tokio::io::AsyncRead + Unpin>(
        &self,
        host: &str,
        info: &FileUploadInfo,
        data: R,
    ) -> Result<(), Error> {
        transfer::upload_file_data(host, info, data).await
    }

    pub async fn upload_file_data_with_options<R: tokio::io::AsyncRead + Unpin>(
        &self,
        host: &str,
        info: &FileUploadInfo,
        data: R,
        options: &FileTransferOptions,
    ) -> Result<(), Error> {
        transfer::upload_file_data_with_options(host, info, data, options).await
    }

    pub async fn download_file_data<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        host: &str,
        info: &FileDownloadInfo,
        dest: W,
    ) -> Result<(), Error> {
        transfer::download_file_data(host, info, dest).await
    }

    pub async fn download_file_data_with_options<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        host: &str,
        info: &FileDownloadInfo,
        dest: W,
        options: &FileTransferOptions,
    ) -> Result<(), Error> {
        transfer::download_file_data_with_options(host, info, dest, options).await
    }

    // ---- Channel files, avatars, icons shorthands -----------------------------

    pub async fn list_files(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileOptions,
    ) -> Result<Vec<FileEntry>, Error> {
        crate::file::classic::list_files(self, channel_id, path, options).await
    }

    pub async fn list_files_recursive(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileTreeOptions,
    ) -> Result<Vec<FileTreeEntry>, Error> {
        crate::file::classic::list_files_recursive(self, channel_id, path, options).await
    }

    pub async fn get_file_info(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileOptions,
    ) -> Result<FileEntry, Error> {
        crate::file::classic::get_file_info(self, channel_id, path, options).await
    }

    pub async fn get_file_infos(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<Vec<FileEntry>, Error> {
        crate::file::classic::get_file_infos(self, channel_id, paths, options).await
    }

    pub async fn create_directory(
        &self,
        channel_id: u64,
        dirname: &str,
        options: &FileOptions,
    ) -> Result<(), Error> {
        crate::file::classic::create_directory(self, channel_id, dirname, options).await
    }

    pub async fn rename_file(
        &self,
        channel_id: u64,
        old_name: &str,
        new_name: &str,
        options: &FileRenameOptions,
    ) -> Result<(), Error> {
        crate::file::classic::rename_file(self, channel_id, old_name, new_name, options).await
    }

    pub async fn delete_file(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<(), Error> {
        crate::file::classic::delete_file(self, channel_id, paths, options).await
    }

    pub async fn stop_file_transfer(
        &self,
        server_file_transfer_id: i32,
        options: &FileTransferStopOptions,
    ) -> Result<(), Error> {
        crate::file::classic::stop_file_transfer(self, server_file_transfer_id, options).await
    }

    pub async fn list_active_transfers(&self) -> Result<Vec<ActiveTransfer>, Error> {
        crate::file::classic::list_active_transfers(self).await
    }

    pub async fn upload_file(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        crate::file::classic::upload_file(self, channel_id, path, data, options).await
    }

    pub async fn upload_file_stream<R: tokio::io::AsyncRead + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        data: R,
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        crate::file::classic::upload_file_stream(self, channel_id, path, size, data, options).await
    }

    pub async fn download_file(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadFileOptions,
    ) -> Result<Vec<u8>, Error> {
        crate::file::classic::download_file(self, channel_id, path, options).await
    }

    pub async fn download_file_to_writer<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadFileOptions,
    ) -> Result<(), Error> {
        crate::file::classic::download_file_to_writer(self, channel_id, path, dest, options).await
    }

    /// Upload a custom icon to channel 0 and return the unsigned CRC-32 icon ID (host defaults to the current connection).
    pub async fn upload_icon(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<u32, Error> {
        crate::core::api::upload_icon(self, data, options).await
    }

    /// Download a custom icon from the server file area; returns `Ok(None)` when absent (host defaults to the current connection).
    pub async fn download_icon(
        &self,
        icon_id: u32,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::core::api::download_icon(self, icon_id, options).await
    }

    pub async fn remove_icon(&self, icon_id: u32) -> Result<(), Error> {
        crate::core::api::remove_icon(self, icon_id).await
    }

    pub async fn set_server_icon(&self, icon_id: Option<u32>) -> Result<(), Error> {
        crate::core::api::set_server_icon(self, icon_id).await
    }

    pub async fn set_channel_icon(
        &self,
        channel_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::core::api::set_channel_icon(self, channel_id, icon_id).await
    }

    pub async fn set_server_group_icon(
        &self,
        group_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::core::api::set_server_group_icon(self, group_id, icon_id).await
    }

    pub async fn set_channel_group_icon(
        &self,
        group_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::core::api::set_channel_group_icon(self, group_id, icon_id).await
    }

    pub async fn set_client_icon(
        &self,
        client_db_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::core::api::set_client_icon(self, client_db_id, icon_id).await
    }

    /// Download a client avatar from the server file area; returns `Ok(None)` when absent (host defaults to the current connection).
    pub async fn download_avatar(
        &self,
        uid: &str,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::core::api::download_avatar(self, uid, options).await
    }

    /// Upload and set the local avatar; returns the lowercase hex MD5 (host and UID default to the current connection).
    pub async fn upload_avatar(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<String, Error> {
        crate::core::api::upload_avatar(self, data, options).await
    }

    /// Delete the local avatar; returns `Ok(false)` when the server has none.
    pub async fn remove_avatar(&self) -> Result<bool, Error> {
        crate::core::api::remove_avatar(self).await
    }

    /// Compatibility alias for [`Self::remove_avatar`].
    pub async fn delete_avatar(&self) -> Result<bool, Error> {
        crate::core::api::delete_avatar(self).await
    }

    // ---- TeamSpeak 6 S3 presigned file/avatar/icon shorthands -----------------

    #[cfg(feature = "s3")]
    pub async fn init_s3_file_upload(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        options: &S3FileOptions,
    ) -> Result<S3FileUploadInfo, Error> {
        crate::file::s3::init_s3_file_upload(self, channel_id, path, size, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn init_s3_file_download(
        &self,
        channel_id: u64,
        path: &str,
        options: &S3FileOptions,
    ) -> Result<S3FileDownloadInfo, Error> {
        crate::file::s3::init_s3_file_download(self, channel_id, path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn complete_s3_file_upload(
        &self,
        info: &S3FileUploadInfo,
        options: &CompleteS3UploadOptions,
    ) -> Result<(), Error> {
        crate::file::s3::complete_s3_file_upload(self, info, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn list_s3_files(
        &self,
        channel_id: u64,
        options: &S3FileOptions,
    ) -> Result<Vec<S3FileEntry>, Error> {
        crate::file::s3::list_s3_files(self, channel_id, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn delete_s3_file(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::delete_s3_file(self, channel_id, paths, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn rename_s3_file(
        &self,
        channel_id: u64,
        old_path: &str,
        new_path: &str,
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::rename_s3_file(self, channel_id, old_path, new_path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn rename_s3_files(
        &self,
        channel_id: u64,
        renames: &[S3FileRename],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::rename_s3_files(self, channel_id, renames, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_file(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadS3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::upload_s3_file(self, channel_id, path, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_file_stream<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        data: R,
        options: &UploadS3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::upload_s3_file_stream(self, channel_id, path, size, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_file(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadS3FileOptions,
    ) -> Result<Vec<u8>, Error> {
        crate::file::s3::download_s3_file(self, channel_id, path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_file_to_writer<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadS3FileOptions,
    ) -> Result<(), Error> {
        crate::file::s3::download_s3_file_to_writer(self, channel_id, path, dest, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_avatar(
        &self,
        data: &[u8],
        options: &S3AvatarOptions,
    ) -> Result<String, Error> {
        crate::file::s3::upload_s3_avatar(self, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_avatar(
        &self,
        uid: &str,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::file::s3::download_s3_avatar(self, uid, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn remove_s3_avatar(&self, options: &S3AvatarOptions) -> Result<(), Error> {
        crate::file::s3::remove_s3_avatar(self, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_icon(
        &self,
        data: &[u8],
        options: &S3AvatarOptions,
    ) -> Result<u32, Error> {
        crate::file::s3::upload_s3_icon(self, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_icon(
        &self,
        icon_id: u32,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::file::s3::download_s3_icon(self, icon_id, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn remove_s3_icon(&self, icon_id: u32, options: &S3FileOptions) -> Result<(), Error> {
        crate::file::s3::remove_s3_icon(self, icon_id, options).await
    }
}

struct CommandRegistrationGuard<'a> {
    inner: &'a Arc<Mutex<ClientInner>>,
    rc: Option<i32>,
    sent: bool,
}

impl<'a> CommandRegistrationGuard<'a> {
    fn new(inner: &'a Arc<Mutex<ClientInner>>) -> Self {
        Self {
            inner,
            rc: None,
            sent: false,
        }
    }

    fn set_registered(&mut self, rc: i32) {
        self.rc = Some(rc);
    }

    fn mark_sent(&mut self) {
        self.sent = true;
    }

    fn cleanup(&mut self) {
        if let Some(rc) = self.rc.take() {
            let mut inner = self.inner.lock();
            if self.sent {
                inner.cmd_track.unregister(rc);
            } else {
                inner.cmd_track.discard_unsent(rc);
            }
        }
    }
}

impl Drop for CommandRegistrationGuard<'_> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

struct CommandDiagGuard {
    trace: Option<(crate::client::diagnostics::CommandTrace, std::time::Instant)>,
}

impl CommandDiagGuard {
    fn finish(&mut self, outcome: &Result<Vec<HashMap<String, String>>, Error>) {
        let Some((trace, started)) = self.trace.take() else {
            return;
        };
        let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
        match outcome {
            Ok(_) => crate::client::diagnostics::command_channel().publish(
                &crate::client::diagnostics::CommandTraceEvent::AsyncEnd { trace, duration_ms },
            ),
            Err(err) => crate::client::diagnostics::command_channel().publish(
                &crate::client::diagnostics::CommandTraceEvent::Error {
                    trace,
                    error: err.to_string(),
                    duration_ms,
                },
            ),
        }
    }
}

impl Drop for CommandDiagGuard {
    fn drop(&mut self) {
        if let Some((trace, started)) = self.trace.take() {
            let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
            crate::client::diagnostics::command_channel().publish(
                &crate::client::diagnostics::CommandTraceEvent::Error {
                    trace,
                    error: "aborted".to_string(),
                    duration_ms,
                },
            );
        }
    }
}

pub(super) async fn exec_command_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    handler_arc: &Arc<Mutex<crate::client::transport::PacketHandler>>,
    throttle_arc: &Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler_arc: &Arc<Mutex<CommandHandler>>,
    logger: &dyn Logger,
    cmd: &str,
    timeout_ms: u64,
    expected_epoch: Option<u64>,
    mut on_sent: Option<OnSentCallback>,
    custom_spec: Option<&ResponseSpec>,
    signal: Option<&crate::core::types::AbortSignal>,
    session_down: Option<&crate::core::types::AbortSignal>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    let parsed_cmd = crate::core::command::parse_command(cmd);
    if parsed_cmd
        .as_ref()
        .is_some_and(|parsed| parsed.params.contains_key("return_code"))
    {
        return Err(Error::Teamspeak(
            "return_code is managed by the client".into(),
        ));
    }
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }
    if !inner_arc.lock().can_send(handler_arc, false) {
        return Err(Error::NotConnected);
    }

    let cmd_name = parsed_cmd
        .as_ref()
        .map(|p| p.name.clone())
        .unwrap_or_else(|| cmd.split_whitespace().next().unwrap_or("").to_string());
    let trace_ctx = if crate::client::diagnostics::command_channel().has_subscribers() {
        let (client_id, address) = {
            let inner = inner_arc.lock();
            (inner.clid, inner.addr.clone())
        };
        let trace = crate::client::diagnostics::CommandTrace {
            command: cmd_name.clone(),
            client_id,
            address,
        };
        crate::client::diagnostics::command_channel().publish(
            &crate::client::diagnostics::CommandTraceEvent::Start(trace.clone()),
        );
        Some((trace, std::time::Instant::now()))
    } else {
        None
    };
    let mut diag_guard = CommandDiagGuard { trace: trace_ctx };

    let outcome: Result<Vec<HashMap<String, String>>, Error> = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        for refused in 0..=3 {
            let mut reg_guard = CommandRegistrationGuard::new(inner_arc);
            let result = tokio::time::timeout_at(deadline, async {
                let mut throttle = throttle_arc.lock().await;
                match session_down {
                    Some(down) => {
                        tokio::select! {
                            biased;
                            _ = down.wait_for_abort() => return Err(Error::NotConnected),
                            res = throttle.wait(signal) => res?,
                        }
                    }
                    None => throttle.wait(signal).await?,
                }
                let (rc, rx) = {
                    let mut inner = inner_arc.lock();
                    if !inner.can_send(handler_arc, false) {
                        return Err(Error::NotConnected);
                    }
                    if expected_epoch.is_some_and(|exp| inner.connection_epoch != exp) {
                        return Err(Error::Teamspeak(
                            "connection epoch changed before command send".into(),
                        ));
                    }
                    inner.cmd_track.register_command_with_spec(cmd, custom_spec)
                };
                reg_guard.set_registered(rc);
                logger.debug(
                    &format!("command {cmd_name} awaiting response rc={rc}"),
                    &[],
                );
                let handler = final_cmd_handler_arc.lock().clone();
                handler(commands::append_return_code(cmd, rc)).await?;
                reg_guard.mark_sent();
                // Fire `on_sent` once on handoff to transport (before waiting for reply;
                // never repeated on flood retry).
                if let Some(cb) = on_sent.take() {
                    cb();
                }
                drop(throttle);
                rx.await
                    .map_err(|_| Error::Teamspeak("command channel closed".into()))
            })
            .await;
            reg_guard.cleanup();
            let result = result.map_err(|_| Error::CommandTimeout {
                command: cmd_name.clone(),
            })??;
            if let Some(error) = result.err {
                if let Some(delay) = error.flood_retry_delay() {
                    // Match the reference client's recovery margin; only an explicit refusal is retried.
                    let hold = delay.saturating_mul(2);
                    logger.debug(
                        &format!("server requested command pause: {}ms", delay.as_millis()),
                        &[],
                    );
                    if refused < 3
                        && hold < deadline.saturating_duration_since(tokio::time::Instant::now())
                    {
                        throttle_arc.lock().await.hold(hold);
                        continue;
                    }
                }
                return Err(error);
            }
            // Sync `requested_nickname` after a successful `clientupdate` rename (JS parity).
            if cmd_name == "clientupdate"
                && let Some(renamed) = parsed_cmd
                    .as_ref()
                    .and_then(|p| p.params.get("client_nickname"))
            {
                inner_arc.lock().requested_nickname = renamed.clone();
            }
            return Ok(result.data);
        }
        unreachable!("bounded retries return on the final attempt")
    }
    .await;

    diag_guard.finish(&outcome);

    outcome
}

#[async_trait::async_trait]
impl CommandExecutor for Client {
    async fn send(
        &self,
        request: CommandRequest,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        Client::send(self, request, options).await
    }
}
