//! Outbound command execution, command middleware, voice transmit, API shorthands, and file transfer helpers.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::Error;
use crate::api::{
    ApiKey, ApiKeyCreated, ApiKeyListOptions, ApiKeyOptions, AvatarTransferOptions,
    ClientDatabaseEditOptions, ClientDatabaseEntry, ClientDatabasePageOptions, ClientDatabasePager,
    ClientPermissionOptions, ClientPermissionValue, Complaint, ComplaintListOptions,
    CustomProperty, CustomPropertyMatch, DownloadFileOptions, LogPage, LogViewOptions,
    MessageFlags, OfflineMessage, OwnPermission, PagingOptions, PermissionEntry,
    PermissionIdMapping, PermissionInfo, PermissionKey, PermissionListOptions, PermissionLocation,
    PermissionOverviewEntry, PermissionValue, PrivilegeKey, PrivilegeKeyOptions,
    ServerGroupPermissionOptions, ServerGroupPermissionValue, ServerVersion, TempPassword,
    TempPasswordOptions, UploadFileOptions, WhoAmI,
};
#[cfg(feature = "s3")]
use crate::api::{DownloadS3FileOptions, S3AvatarOptions, UploadS3FileOptions};
use crate::commands;
use crate::events::build_command_chain;
use crate::throttle::CommandThrottle;
use crate::transfer::{self, FileTransferOptions, FtNotification};
use crate::transport::PacketSender;
use crate::types::{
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
use crate::types::{
    CompleteS3UploadOptions, S3FileDownloadInfo, S3FileEntry, S3FileOptions, S3FileRename,
    S3FileUploadInfo, S3UploadResult,
};

use super::{Client, ClientInner};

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

    // ---- Commands -------------------------------------------------------------

    pub async fn send_command_no_wait(&self, cmd: &str) -> Result<(), Error> {
        self.throttle.lock().await.wait(None).await?;
        let handler = self.final_cmd_handler.lock().unwrap().clone();
        handler(cmd.to_string()).await
    }

    pub async fn exec_command(&self, cmd: &str, timeout_ms: u64) -> Result<(), Error> {
        self.exec_command_with_response(cmd, timeout_ms).await?;
        Ok(())
    }

    pub async fn send_raw_command(&self, cmd: &str, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::api::send_raw_command(self, cmd, params).await
    }

    pub async fn exec_command_with_response(
        &self,
        cmd: &str,
        timeout_ms: u64,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        self.handle
            .exec_command_with_response(cmd, timeout_ms)
            .await
    }

    pub fn use_command_middleware(&self, mw: Vec<Box<dyn CommandMiddleware>>) -> &Self {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        let new_handler = {
            let mut inner = self.inner.lock().unwrap();
            inner.cmd_middlewares.extend(mw);
            Self::build_cmd_handler_simple(&inner.cmd_middlewares, &sender)
        };
        *self.final_cmd_handler.lock().unwrap() = new_handler;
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
        crate::api::get_channel_info(self, channel_id).await
    }

    /// List every channel on the server, with extra fields controlled by [`ChannelListOptions`] (all on by default).
    pub async fn list_channels(
        &self,
        options: ChannelListOptions,
    ) -> Result<Vec<ChannelInfo>, Error> {
        crate::api::list_channels(self, options).await
    }

    /// List every server group (`servergrouplist`).
    pub async fn list_server_groups(&self) -> Result<Vec<ServerGroup>, Error> {
        crate::api::list_server_groups(self).await
    }

    /// List every channel group (`channelgrouplist`).
    pub async fn list_channel_groups(&self) -> Result<Vec<ChannelGroup>, Error> {
        crate::api::list_channel_groups(self).await
    }

    /// Fetch a channel's description via `channelgetdescription`.
    pub async fn get_channel_description(&self, channel_id: u64) -> Result<String, Error> {
        crate::api::get_channel_description(self, channel_id).await
    }

    /// Query `serverinfo`, refresh the local non-counter cache, and return the full [`ServerInfo`].
    pub async fn get_server_info(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_info(self).await
    }

    /// Query `servergetvariables`, refresh the local non-counter cache, and return the merged [`ServerInfo`].
    pub async fn get_server_variables(&self) -> Result<ServerInfo, Error> {
        crate::api::get_server_variables(self).await
    }

    pub async fn subscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::subscribe_channel(self, channel_id).await
    }

    pub async fn unsubscribe_channel(&self, channel_id: u64) -> Result<(), Error> {
        crate::api::unsubscribe_channel(self, channel_id).await
    }

    pub async fn subscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::subscribe_all_channels(self).await
    }

    pub async fn unsubscribe_all_channels(&self) -> Result<(), Error> {
        crate::api::unsubscribe_all_channels(self).await
    }

    pub async fn list_clients(&self, options: ClientListOptions) -> Result<Vec<ClientInfo>, Error> {
        crate::api::list_clients(self, options).await
    }

    pub async fn find_clients(
        &self,
        pattern: &str,
        options: ClientFindOptions,
    ) -> Result<Vec<ClientMatch>, Error> {
        crate::api::find_clients(self, pattern, options).await
    }

    pub async fn get_client_uid_info_by_id(&self, clid: i32) -> Result<ClientUidInfo, Error> {
        crate::api::get_client_uid_info_by_id(self, clid).await
    }

    pub async fn get_client_ids(&self, uid: &str) -> Result<Vec<ClientMatch>, Error> {
        crate::api::get_client_ids(self, uid).await
    }

    pub async fn verify_server_password(&self, password: &str) -> Result<bool, Error> {
        crate::api::verify_server_password(self, password).await
    }

    pub async fn edit_server(&self, properties: &ServerEditProperties) -> Result<(), Error> {
        crate::api::edit_server(self, properties).await
    }

    pub async fn get_server_connection_info(&self) -> Result<ServerConnectionInfo, Error> {
        crate::api::get_server_connection_info(self).await
    }

    pub async fn verify_channel_password(
        &self,
        channel_id: u64,
        password: &str,
    ) -> Result<bool, Error> {
        crate::api::verify_channel_password(self, channel_id, password).await
    }

    pub async fn create_channel(&self, properties: &ChannelCreateProperties) -> Result<u64, Error> {
        crate::api::create_channel(self, properties).await
    }

    pub async fn edit_channel(
        &self,
        channel_id: u64,
        properties: &ChannelEditProperties,
    ) -> Result<(), Error> {
        crate::api::edit_channel(self, channel_id, properties).await
    }

    pub async fn delete_channel(&self, channel_id: u64, force: bool) -> Result<(), Error> {
        crate::api::delete_channel(self, channel_id, force).await
    }

    pub async fn move_channel(
        &self,
        channel_id: u64,
        parent_id: u64,
        order: Option<u64>,
    ) -> Result<(), Error> {
        crate::api::move_channel(self, channel_id, parent_id, order).await
    }

    pub async fn find_channels(&self, pattern: &str) -> Result<Vec<ChannelMatch>, Error> {
        crate::api::find_channels(self, pattern).await
    }

    pub async fn move_clients(
        &self,
        client_ids: &[i32],
        channel_id: u64,
        options: &ClientsMoveOptions,
    ) -> Result<(), Error> {
        crate::api::move_clients(self, client_ids, channel_id, options).await
    }

    pub async fn kick_clients(
        &self,
        client_ids: &[i32],
        reason: KickReason,
        options: &ClientsKickOptions,
    ) -> Result<(), Error> {
        crate::api::kick_clients(self, client_ids, reason, options).await
    }

    pub async fn mute_clients(&self, client_ids: &[i32]) -> Result<(), Error> {
        crate::api::mute_clients(self, client_ids).await
    }

    pub async fn unmute_clients(&self, client_ids: &[i32]) -> Result<(), Error> {
        crate::api::unmute_clients(self, client_ids).await
    }

    pub async fn update_client(&self, properties: &ClientUpdateProperties) -> Result<(), Error> {
        crate::api::update_client(self, properties).await
    }

    pub async fn update_client_raw(&self, params: &[(&str, &str)]) -> Result<(), Error> {
        crate::api::update_client_raw(self, params).await
    }

    pub async fn edit_client(
        &self,
        clid: i32,
        properties: &ClientEditProperties,
    ) -> Result<(), Error> {
        crate::api::edit_client(self, clid, properties).await
    }

    pub async fn get_client_connection_info(
        &self,
        clid: i32,
    ) -> Result<ClientConnectionInfo, Error> {
        crate::api::get_client_connection_info(self, clid).await
    }

    pub async fn send_chat_composing(&self, clid: i32) -> Result<(), Error> {
        crate::api::send_chat_composing(self, clid).await
    }

    pub async fn close_private_chat(&self, clid: i32) -> Result<(), Error> {
        crate::api::close_private_chat(self, clid).await
    }

    pub async fn get_client_uid_by_id(&self, clid: i32) -> Result<String, Error> {
        crate::api::get_client_uid_by_id(self, clid).await
    }

    pub async fn get_client_dbid_by_uid(&self, uid: &str) -> Result<u64, Error> {
        crate::api::get_client_dbid_by_uid(self, uid).await
    }

    pub async fn get_client_name_by_dbid(
        &self,
        client_db_id: u64,
    ) -> Result<ClientDatabaseName, Error> {
        crate::api::get_client_name_by_dbid(self, client_db_id).await
    }

    pub async fn get_client_name_by_uid(&self, uid: &str) -> Result<ClientDatabaseName, Error> {
        crate::api::get_client_name_by_uid(self, uid).await
    }

    pub async fn send_private_message(&self, clid: i32, message: &str) -> Result<(), Error> {
        crate::api::send_private_message(self, clid, message).await
    }

    pub async fn send_channel_message(&self, message: &str) -> Result<(), Error> {
        crate::api::send_channel_message(self, message).await
    }

    pub async fn send_server_message(&self, message: &str) -> Result<(), Error> {
        crate::api::send_server_message(self, message).await
    }

    pub async fn create_server_group(
        &self,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::api::create_server_group(self, name, group_type).await
    }

    pub async fn delete_server_group(&self, group_id: u64, force: bool) -> Result<(), Error> {
        crate::api::delete_server_group(self, group_id, force).await
    }

    pub async fn rename_server_group(&self, group_id: u64, name: &str) -> Result<(), Error> {
        crate::api::rename_server_group(self, group_id, name).await
    }

    pub async fn copy_server_group(
        &self,
        source_group_id: u64,
        target_group_id: u64,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::api::copy_server_group(self, source_group_id, target_group_id, name, group_type)
            .await
    }

    pub async fn add_client_to_server_group(
        &self,
        group_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::api::add_client_to_server_group(self, group_id, client_db_id).await
    }

    pub async fn add_clients_to_server_group(
        &self,
        group_id: u64,
        client_db_ids: &[u64],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_clients_to_server_group(self, group_id, client_db_ids, options).await
    }

    pub async fn remove_client_from_server_group(
        &self,
        group_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::api::remove_client_from_server_group(self, group_id, client_db_id).await
    }

    pub async fn remove_clients_from_server_group(
        &self,
        group_id: u64,
        client_db_ids: &[u64],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::remove_clients_from_server_group(self, group_id, client_db_ids, options).await
    }

    pub async fn list_server_group_clients(
        &self,
        group_id: u64,
        names: bool,
    ) -> Result<Vec<ServerGroupMember>, Error> {
        crate::api::list_server_group_clients(self, group_id, names).await
    }

    pub async fn get_server_groups_by_client(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<ServerGroupRef>, Error> {
        crate::api::get_server_groups_by_client(self, client_db_id).await
    }

    pub async fn create_channel_group(
        &self,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::api::create_channel_group(self, name, group_type).await
    }

    pub async fn delete_channel_group(&self, group_id: u64, force: bool) -> Result<(), Error> {
        crate::api::delete_channel_group(self, group_id, force).await
    }

    pub async fn rename_channel_group(&self, group_id: u64, name: &str) -> Result<(), Error> {
        crate::api::rename_channel_group(self, group_id, name).await
    }

    pub async fn copy_channel_group(
        &self,
        source_group_id: u64,
        target_group_id: u64,
        name: &str,
        group_type: GroupType,
    ) -> Result<u64, Error> {
        crate::api::copy_channel_group(self, source_group_id, target_group_id, name, group_type)
            .await
    }

    pub async fn set_client_channel_group(
        &self,
        group_id: u64,
        channel_id: u64,
        client_db_id: u64,
    ) -> Result<(), Error> {
        crate::api::set_client_channel_group(self, group_id, channel_id, client_db_id).await
    }

    pub async fn list_channel_group_clients(
        &self,
        options: ChannelGroupClientListOptions,
    ) -> Result<Vec<ChannelGroupMembership>, Error> {
        crate::api::list_channel_group_clients(self, options).await
    }

    pub async fn ban_client(
        &self,
        clid: i32,
        options: &BanClientOptions,
    ) -> Result<Vec<u64>, Error> {
        crate::api::ban_client(self, clid, options).await
    }

    pub async fn ban_clients(
        &self,
        client_ids: &[i32],
        options: &BanClientsOptions,
    ) -> Result<Vec<u64>, Error> {
        crate::api::ban_clients(self, client_ids, options).await
    }

    pub async fn list_bans(&self, options: BanListOptions) -> Result<Vec<BanEntry>, Error> {
        crate::api::list_bans(self, options).await
    }

    pub async fn find_bans(&self, criteria: &BanCriteria) -> Result<Vec<BanEntry>, Error> {
        crate::api::find_bans(self, criteria).await
    }

    pub async fn add_ban(&self, ban: &BanAddOptions) -> Result<Option<u64>, Error> {
        crate::api::add_ban(self, ban).await
    }

    pub async fn delete_ban(&self, ban_id: u64) -> Result<(), Error> {
        crate::api::delete_ban(self, ban_id).await
    }

    pub async fn delete_all_bans(&self) -> Result<(), Error> {
        crate::api::delete_all_bans(self).await
    }

    // ---- Permissions shorthands -----------------------------------------------

    pub async fn list_permissions(&self) -> Result<Vec<PermissionInfo>, Error> {
        crate::api::list_permissions(self).await
    }

    pub async fn get_permission_id_by_name(&self, name: &str) -> Result<Option<u32>, Error> {
        crate::api::get_permission_id_by_name(self, name).await
    }

    pub async fn get_permission_ids_by_name<S: AsRef<str>>(
        &self,
        names: &[S],
    ) -> Result<Vec<PermissionIdMapping>, Error> {
        crate::api::get_permission_ids_by_name(self, names).await
    }

    pub async fn find_permission(
        &self,
        permission: impl Into<PermissionKey>,
    ) -> Result<Vec<PermissionLocation>, Error> {
        crate::api::find_permission(self, permission).await
    }

    pub async fn get_own_permission(
        &self,
        permission: impl Into<PermissionKey>,
    ) -> Result<OwnPermission, Error> {
        crate::api::get_own_permission(self, permission).await
    }

    pub async fn get_own_permissions(
        &self,
        permissions: &[PermissionKey],
    ) -> Result<Vec<OwnPermission>, Error> {
        crate::api::get_own_permissions(self, permissions).await
    }

    pub async fn get_permission_overview(
        &self,
        channel_id: u64,
        client_db_id: u64,
    ) -> Result<Vec<PermissionOverviewEntry>, Error> {
        crate::api::get_permission_overview(self, channel_id, client_db_id).await
    }

    pub async fn reset_permissions(&self) -> Result<String, Error> {
        crate::api::reset_permissions(self).await
    }

    pub async fn list_server_group_permissions(
        &self,
        group_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::api::list_server_group_permissions(self, group_id, options).await
    }

    pub async fn add_server_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ServerGroupPermissionOptions,
    ) -> Result<(), Error> {
        crate::api::add_server_group_permission(self, group_id, permission, value, options).await
    }

    pub async fn add_server_group_permissions(
        &self,
        group_id: u64,
        permissions: &[ServerGroupPermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_server_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn delete_server_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::api::delete_server_group_permission(self, group_id, permission).await
    }

    pub async fn delete_server_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionKey],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::delete_server_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn add_server_group_permission_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ServerGroupPermissionOptions,
    ) -> Result<(), Error> {
        crate::api::add_server_group_permission_by_type(
            self, group_type, permission, value, options,
        )
        .await
    }

    pub async fn add_server_group_permissions_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permissions: &[ServerGroupPermissionValue],
    ) -> Result<(), Error> {
        crate::api::add_server_group_permissions_by_type(self, group_type, permissions).await
    }

    pub async fn delete_server_group_permission_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::api::delete_server_group_permission_by_type(self, group_type, permission).await
    }

    pub async fn delete_server_group_permissions_by_type(
        &self,
        group_type: GroupAutoUpdateType,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::api::delete_server_group_permissions_by_type(self, group_type, permissions).await
    }

    pub async fn list_channel_group_permissions(
        &self,
        group_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::api::list_channel_group_permissions(self, group_id, options).await
    }

    pub async fn add_channel_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::api::add_channel_group_permission(self, group_id, permission, value).await
    }

    pub async fn add_channel_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_channel_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn delete_channel_group_permission(
        &self,
        group_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::api::delete_channel_group_permission(self, group_id, permission).await
    }

    pub async fn delete_channel_group_permissions(
        &self,
        group_id: u64,
        permissions: &[PermissionKey],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::delete_channel_group_permissions(self, group_id, permissions, options).await
    }

    pub async fn list_channel_permissions(
        &self,
        channel_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::api::list_channel_permissions(self, channel_id, options).await
    }

    pub async fn add_channel_permission(
        &self,
        channel_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::api::add_channel_permission(self, channel_id, permission, value).await
    }

    pub async fn add_channel_permissions(
        &self,
        channel_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_channel_permissions(self, channel_id, permissions, options).await
    }

    pub async fn delete_channel_permission(
        &self,
        channel_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::api::delete_channel_permission(self, channel_id, permission).await
    }

    pub async fn delete_channel_permissions(
        &self,
        channel_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::api::delete_channel_permissions(self, channel_id, permissions).await
    }

    pub async fn list_client_permissions(
        &self,
        client_db_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::api::list_client_permissions(self, client_db_id, options).await
    }

    pub async fn add_client_permission(
        &self,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
        options: ClientPermissionOptions,
    ) -> Result<(), Error> {
        crate::api::add_client_permission(self, client_db_id, permission, value, options).await
    }

    pub async fn add_client_permissions(
        &self,
        client_db_id: u64,
        permissions: &[ClientPermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_client_permissions(self, client_db_id, permissions, options).await
    }

    pub async fn delete_client_permission(
        &self,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
    ) -> Result<(), Error> {
        crate::api::delete_client_permission(self, client_db_id, permission).await
    }

    pub async fn delete_client_permissions(
        &self,
        client_db_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::api::delete_client_permissions(self, client_db_id, permissions).await
    }

    pub async fn list_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        options: PermissionListOptions,
    ) -> Result<Vec<PermissionEntry>, Error> {
        crate::api::list_channel_client_permissions(self, channel_id, client_db_id, options).await
    }

    pub async fn add_channel_client_permission(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permission: impl Into<PermissionKey>,
        value: i32,
    ) -> Result<(), Error> {
        crate::api::add_channel_client_permission(self, channel_id, client_db_id, permission, value)
            .await
    }

    pub async fn add_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permissions: &[PermissionValue],
        options: BatchOptions,
    ) -> Result<(), Error> {
        crate::api::add_channel_client_permissions(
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
        crate::api::delete_channel_client_permission(self, channel_id, client_db_id, permission)
            .await
    }

    pub async fn delete_channel_client_permissions(
        &self,
        channel_id: u64,
        client_db_id: u64,
        permissions: &[PermissionKey],
    ) -> Result<(), Error> {
        crate::api::delete_channel_client_permissions(self, channel_id, client_db_id, permissions)
            .await
    }

    // ---- Offline client database, custom properties, whoami & version ---------

    pub async fn list_client_database(
        &self,
        options: ClientDatabasePageOptions,
    ) -> Result<Vec<ClientDatabaseEntry>, Error> {
        crate::api::list_client_database(self, options).await
    }

    pub fn iterate_client_database(
        &self,
        options: PagingOptions,
    ) -> Result<ClientDatabasePager<'_>, Error> {
        crate::api::iterate_client_database(self, options)
    }

    pub async fn list_all_client_database(
        &self,
        options: PagingOptions,
    ) -> Result<Vec<ClientDatabaseEntry>, Error> {
        crate::api::list_all_client_database(self, options).await
    }

    pub async fn find_client_database(&self, pattern: &str) -> Result<Vec<u64>, Error> {
        crate::api::find_client_database(self, pattern).await
    }

    pub async fn find_client_database_by_uid(&self, pattern: &str) -> Result<Vec<u64>, Error> {
        crate::api::find_client_database_by_uid(self, pattern).await
    }

    pub async fn get_client_database_info(
        &self,
        client_db_id: u64,
    ) -> Result<ClientDatabaseEntry, Error> {
        crate::api::get_client_database_info(self, client_db_id).await
    }

    pub async fn edit_client_database(
        &self,
        client_db_id: u64,
        edit: &ClientDatabaseEditOptions,
    ) -> Result<(), Error> {
        crate::api::edit_client_database(self, client_db_id, edit).await
    }

    pub async fn delete_client_database(&self, client_db_id: u64) -> Result<(), Error> {
        crate::api::delete_client_database(self, client_db_id).await
    }

    pub async fn get_custom_properties(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<CustomProperty>, Error> {
        crate::api::get_custom_properties(self, client_db_id).await
    }

    pub async fn list_custom_properties(
        &self,
        client_db_id: u64,
    ) -> Result<Vec<CustomProperty>, Error> {
        crate::api::list_custom_properties(self, client_db_id).await
    }

    pub async fn find_custom_property(
        &self,
        ident: &str,
        pattern: &str,
    ) -> Result<Vec<CustomPropertyMatch>, Error> {
        crate::api::find_custom_property(self, ident, pattern).await
    }

    pub async fn set_custom_property(
        &self,
        client_db_id: u64,
        ident: &str,
        value: &str,
    ) -> Result<(), Error> {
        crate::api::set_custom_property(self, client_db_id, ident, value).await
    }

    pub async fn delete_custom_property(
        &self,
        client_db_id: u64,
        ident: &str,
    ) -> Result<(), Error> {
        crate::api::delete_custom_property(self, client_db_id, ident).await
    }

    pub async fn who_am_i(&self) -> Result<WhoAmI, Error> {
        crate::api::who_am_i(self).await
    }

    pub async fn get_version(&self) -> Result<ServerVersion, Error> {
        crate::api::get_version(self).await
    }

    // ---- Privilege keys, temporary passwords & credentials shorthands ---------

    pub async fn list_privilege_keys(&self) -> Result<Vec<PrivilegeKey>, Error> {
        crate::api::list_privilege_keys(self).await
    }

    pub async fn add_privilege_key(&self, key: &PrivilegeKeyOptions) -> Result<String, Error> {
        crate::api::add_privilege_key(self, key).await
    }

    pub async fn delete_privilege_key(&self, token: &str) -> Result<(), Error> {
        crate::api::delete_privilege_key(self, token).await
    }

    pub async fn use_privilege_key(&self, token: &str) -> Result<(), Error> {
        crate::api::use_privilege_key(self, token).await
    }

    pub async fn list_temp_passwords(&self) -> Result<Vec<TempPassword>, Error> {
        crate::api::list_temp_passwords(self).await
    }

    pub async fn add_temp_password(&self, temp: &TempPasswordOptions) -> Result<(), Error> {
        crate::api::add_temp_password(self, temp).await
    }

    pub async fn delete_temp_password(&self, password: &str) -> Result<(), Error> {
        crate::api::delete_temp_password(self, password).await
    }

    pub async fn add_api_key(
        &self,
        scope: ApiKeyScope,
        options: ApiKeyOptions,
    ) -> Result<ApiKeyCreated, Error> {
        crate::api::add_api_key(self, scope, options).await
    }

    pub async fn list_api_keys(&self, options: ApiKeyListOptions) -> Result<Vec<ApiKey>, Error> {
        crate::api::list_api_keys(self, options).await
    }

    pub async fn delete_api_key(&self, id: u64) -> Result<(), Error> {
        crate::api::delete_api_key(self, id).await
    }

    pub async fn set_query_login(&self, name: &str) -> Result<String, Error> {
        crate::api::set_query_login(self, name).await
    }

    // ---- Offline messages, complaints & server log shorthands -----------------

    pub async fn list_messages(&self) -> Result<Vec<OfflineMessage>, Error> {
        crate::api::list_messages(self).await
    }

    pub async fn get_message(&self, message_id: u64) -> Result<OfflineMessage, Error> {
        crate::api::get_message(self, message_id).await
    }

    pub async fn send_offline_message(
        &self,
        uid: &str,
        subject: &str,
        message: &str,
    ) -> Result<(), Error> {
        crate::api::send_offline_message(self, uid, subject, message).await
    }

    pub async fn delete_message(&self, message_id: u64) -> Result<(), Error> {
        crate::api::delete_message(self, message_id).await
    }

    pub async fn update_message_flag(
        &self,
        message_id: u64,
        flags: MessageFlags,
    ) -> Result<(), Error> {
        crate::api::update_message_flag(self, message_id, flags).await
    }

    pub async fn list_complaints(
        &self,
        options: ComplaintListOptions,
    ) -> Result<Vec<Complaint>, Error> {
        crate::api::list_complaints(self, options).await
    }

    pub async fn add_complaint(
        &self,
        target_client_db_id: u64,
        message: &str,
    ) -> Result<(), Error> {
        crate::api::add_complaint(self, target_client_db_id, message).await
    }

    pub async fn delete_complaint(
        &self,
        target_client_db_id: u64,
        from_client_db_id: u64,
    ) -> Result<(), Error> {
        crate::api::delete_complaint(self, target_client_db_id, from_client_db_id).await
    }

    pub async fn delete_all_complaints(&self, target_client_db_id: u64) -> Result<(), Error> {
        crate::api::delete_all_complaints(self, target_client_db_id).await
    }

    pub async fn view_log(&self, options: LogViewOptions) -> Result<LogPage, Error> {
        crate::api::view_log(self, options).await
    }

    pub async fn add_log(&self, level: LogLevel, message: &str) -> Result<(), Error> {
        crate::api::add_log(self, level, message).await
    }

    pub(crate) fn apply_server_info_response(&self, row: &HashMap<String, String>) {
        self.inner.lock().unwrap().merge_server_info(row, false);
    }

    pub(crate) fn apply_server_variables_response(
        &self,
        row: &HashMap<String, String>,
    ) -> ServerInfo {
        let mut inner = self.inner.lock().unwrap();
        inner.merge_server_info(row, false);
        inner
            .server_info()
            .unwrap_or_else(|| crate::server_info::build_server_info(row))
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
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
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

        let result = tokio::select! {
            biased;
            cmd_res = self.exec_command_with_response(&cmd, timeout_ms) => {
                self.inner.lock().unwrap().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    return Ok(FileUploadInfo {
                        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
                        size,
                        seek_position: crate::helpers::parse_u64(
                            row.get("seekpos").map(String::as_str).unwrap_or(""),
                        ),
                        client_file_transfer_id: crate::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                        ip: transfer::normalize_transfer_host(row.get("ip").map(String::as_str)),
                    });
                }
                return Err(Error::FileTransfer("empty file transfer upload response".into()));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_millis(timeout_ms)) => ft_res?,
        };

        match result {
            FtNotification::Upload(mut info) => {
                info.size = size;
                Ok(info)
            }
            FtNotification::Download(_) => {
                Err(Error::FileTransfer("unexpected download response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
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
        let (cftid, mut ft_rx) = {
            let mut inner = self.inner.lock().unwrap();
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

        let result = tokio::select! {
            biased;
            cmd_res = self.exec_command_with_response(&cmd, timeout_ms) => {
                self.inner.lock().unwrap().ft_track.unregister(cftid);
                let rows = cmd_res?;
                if let Some(row) = rows.first() {
                    return Ok(FileDownloadInfo {
                        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
                        size: crate::helpers::parse_u64(
                            row.get("size").map(String::as_str).unwrap_or(""),
                        ),
                        seek_position: options.seek_position,
                        client_file_transfer_id: crate::helpers::parse_i10(
                            row.get("clientftfid").map(String::as_str).unwrap_or(""),
                        ),
                        server_file_transfer_id: crate::helpers::parse_i10(
                            row.get("serverftfid").map(String::as_str).unwrap_or(""),
                        ),
                        port: crate::helpers::parse_i10(
                            row.get("port").map(String::as_str).unwrap_or(""),
                        ),
                        ip: transfer::normalize_transfer_host(row.get("ip").map(String::as_str)),
                    });
                }
                return Err(Error::FileTransfer("empty file transfer download response".into()));
            }
            ft_res = self.wait_file_transfer(cftid, &mut ft_rx, Duration::from_millis(timeout_ms)) => ft_res?,
        };

        match result {
            FtNotification::Download(mut info) => {
                info.seek_position = options.seek_position;
                Ok(info)
            }
            FtNotification::Upload(_) => {
                Err(Error::FileTransfer("unexpected upload response".into()))
            }
            FtNotification::Status(st) => Err(Error::ServerError {
                id: st.status.to_string(),
                server_message: st.message,
                extra_message: None,
            }),
        }
    }

    pub(super) async fn wait_file_transfer(
        &self,
        cftid: i32,
        receiver: &mut oneshot::Receiver<FtNotification>,
        timeout: Duration,
    ) -> Result<FtNotification, Error> {
        let result = tokio::time::timeout(timeout, receiver).await;
        self.inner.lock().unwrap().ft_track.unregister(cftid);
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
        crate::api::list_files(self, channel_id, path, options).await
    }

    pub async fn list_files_recursive(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileTreeOptions,
    ) -> Result<Vec<FileTreeEntry>, Error> {
        crate::api::list_files_recursive(self, channel_id, path, options).await
    }

    pub async fn get_file_info(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileOptions,
    ) -> Result<FileEntry, Error> {
        crate::api::get_file_info(self, channel_id, path, options).await
    }

    pub async fn get_file_infos(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<Vec<FileEntry>, Error> {
        crate::api::get_file_infos(self, channel_id, paths, options).await
    }

    pub async fn create_directory(
        &self,
        channel_id: u64,
        dirname: &str,
        options: &FileOptions,
    ) -> Result<(), Error> {
        crate::api::create_directory(self, channel_id, dirname, options).await
    }

    pub async fn rename_file(
        &self,
        channel_id: u64,
        old_name: &str,
        new_name: &str,
        options: &FileRenameOptions,
    ) -> Result<(), Error> {
        crate::api::rename_file(self, channel_id, old_name, new_name, options).await
    }

    pub async fn delete_file(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<(), Error> {
        crate::api::delete_file(self, channel_id, paths, options).await
    }

    pub async fn stop_file_transfer(
        &self,
        server_file_transfer_id: i32,
        options: &FileTransferStopOptions,
    ) -> Result<(), Error> {
        crate::api::stop_file_transfer(self, server_file_transfer_id, options).await
    }

    pub async fn list_active_transfers(&self) -> Result<Vec<ActiveTransfer>, Error> {
        crate::api::list_active_transfers(self).await
    }

    pub async fn upload_file(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        crate::api::upload_file(self, channel_id, path, data, options).await
    }

    pub async fn upload_file_stream<R: tokio::io::AsyncRead + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        data: R,
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        crate::api::upload_file_stream(self, channel_id, path, size, data, options).await
    }

    pub async fn download_file(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadFileOptions,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_file(self, channel_id, path, options).await
    }

    pub async fn download_file_to_writer<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadFileOptions,
    ) -> Result<(), Error> {
        crate::api::download_file_to_writer(self, channel_id, path, dest, options).await
    }

    /// Upload a custom icon to channel 0 and return the unsigned CRC-32 icon ID (host defaults to the current connection).
    pub async fn upload_icon(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<u32, Error> {
        crate::api::upload_icon(self, data, options).await
    }

    /// Download a custom icon from the server file area; returns `Ok(None)` when absent (host defaults to the current connection).
    pub async fn download_icon(
        &self,
        icon_id: u32,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::api::download_icon(self, icon_id, options).await
    }

    pub async fn remove_icon(&self, icon_id: u32) -> Result<(), Error> {
        crate::api::remove_icon(self, icon_id).await
    }

    pub async fn set_server_icon(&self, icon_id: Option<u32>) -> Result<(), Error> {
        crate::api::set_server_icon(self, icon_id).await
    }

    pub async fn set_channel_icon(
        &self,
        channel_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::api::set_channel_icon(self, channel_id, icon_id).await
    }

    pub async fn set_server_group_icon(
        &self,
        group_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::api::set_server_group_icon(self, group_id, icon_id).await
    }

    pub async fn set_channel_group_icon(
        &self,
        group_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::api::set_channel_group_icon(self, group_id, icon_id).await
    }

    pub async fn set_client_icon(
        &self,
        client_db_id: u64,
        icon_id: Option<u32>,
    ) -> Result<(), Error> {
        crate::api::set_client_icon(self, client_db_id, icon_id).await
    }

    /// Download a client avatar from the server file area; returns `Ok(None)` when absent (host defaults to the current connection).
    pub async fn download_avatar(
        &self,
        uid: &str,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::api::download_avatar(self, uid, options).await
    }

    /// Upload and set the local avatar; returns the lowercase hex MD5 (host and UID default to the current connection).
    pub async fn upload_avatar(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<String, Error> {
        crate::api::upload_avatar(self, data, options).await
    }

    /// Delete the local avatar; returns `Ok(false)` when the server has none.
    pub async fn remove_avatar(&self) -> Result<bool, Error> {
        crate::api::remove_avatar(self).await
    }

    /// Compatibility alias for [`Self::remove_avatar`].
    pub async fn delete_avatar(&self) -> Result<bool, Error> {
        crate::api::delete_avatar(self).await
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
        crate::api::init_s3_file_upload(self, channel_id, path, size, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn init_s3_file_download(
        &self,
        channel_id: u64,
        path: &str,
        options: &S3FileOptions,
    ) -> Result<S3FileDownloadInfo, Error> {
        crate::api::init_s3_file_download(self, channel_id, path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn complete_s3_file_upload(
        &self,
        info: &S3FileUploadInfo,
        options: &CompleteS3UploadOptions,
    ) -> Result<(), Error> {
        crate::api::complete_s3_file_upload(self, info, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn list_s3_files(
        &self,
        channel_id: u64,
        options: &S3FileOptions,
    ) -> Result<Vec<S3FileEntry>, Error> {
        crate::api::list_s3_files(self, channel_id, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn delete_s3_file(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::api::delete_s3_file(self, channel_id, paths, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn rename_s3_file(
        &self,
        channel_id: u64,
        old_path: &str,
        new_path: &str,
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::api::rename_s3_file(self, channel_id, old_path, new_path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn rename_s3_files(
        &self,
        channel_id: u64,
        renames: &[S3FileRename],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        crate::api::rename_s3_files(self, channel_id, renames, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_file(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadS3FileOptions,
    ) -> Result<S3UploadResult, Error> {
        crate::api::upload_s3_file(self, channel_id, path, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_file(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadS3FileOptions,
    ) -> Result<Vec<u8>, Error> {
        crate::api::download_s3_file(self, channel_id, path, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_file_to_writer<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadS3FileOptions,
    ) -> Result<(), Error> {
        crate::api::download_s3_file_to_writer(self, channel_id, path, dest, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_avatar(
        &self,
        data: &[u8],
        options: &S3AvatarOptions,
    ) -> Result<String, Error> {
        crate::api::upload_s3_avatar(self, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_avatar(
        &self,
        uid: &str,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::api::download_s3_avatar(self, uid, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn remove_s3_avatar(&self, options: &S3AvatarOptions) -> Result<(), Error> {
        crate::api::remove_s3_avatar(self, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn upload_s3_icon(
        &self,
        data: &[u8],
        options: &S3AvatarOptions,
    ) -> Result<u32, Error> {
        crate::api::upload_s3_icon(self, data, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn download_s3_icon(
        &self,
        icon_id: u32,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        crate::api::download_s3_icon(self, icon_id, options).await
    }

    #[cfg(feature = "s3")]
    pub async fn remove_s3_icon(&self, icon_id: u32, options: &S3FileOptions) -> Result<(), Error> {
        crate::api::remove_s3_icon(self, icon_id, options).await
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
        if let Some(rc) = self.rc.take()
            && let Ok(mut inner) = self.inner.lock()
        {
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

pub(super) async fn exec_command_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    throttle_arc: &Arc<tokio::sync::Mutex<CommandThrottle>>,
    final_cmd_handler_arc: &Arc<Mutex<CommandHandler>>,
    logger: &dyn Logger,
    cmd: &str,
    timeout_ms: u64,
    expected_epoch: Option<u64>,
    sent_flag: Option<&std::sync::atomic::AtomicBool>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    if crate::command::parse_command(cmd)
        .is_some_and(|parsed| parsed.params.contains_key("return_code"))
    {
        return Err(Error::Teamspeak(
            "return_code is managed by the client".into(),
        ));
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    for refused in 0..=3 {
        let mut reg_guard = CommandRegistrationGuard::new(inner_arc);
        let result = tokio::time::timeout_at(deadline, async {
            let mut throttle = throttle_arc.lock().await;
            throttle.wait(None).await?;
            let (rc, rx) = {
                let mut inner = inner_arc.lock().unwrap();
                if expected_epoch.is_some_and(|exp| inner.connection_epoch != exp) {
                    return Err(Error::Teamspeak(
                        "connection epoch changed before command send".into(),
                    ));
                }
                inner.cmd_track.register_command(cmd)
            };
            reg_guard.set_registered(rc);
            logger.debug(
                &format!(
                    "command {} awaiting response rc={rc}",
                    cmd.split_whitespace().next().unwrap_or("")
                ),
                &[],
            );
            let handler = final_cmd_handler_arc.lock().unwrap().clone();
            handler(commands::append_return_code(cmd, rc)).await?;
            reg_guard.mark_sent();
            if let Some(flag) = sent_flag {
                flag.store(true, std::sync::atomic::Ordering::Release);
            }
            drop(throttle);
            rx.await
                .map_err(|_| Error::Teamspeak("command channel closed".into()))
        })
        .await;
        reg_guard.cleanup();
        let result = result.map_err(|_| Error::CommandTimeout {
            command: cmd.split_whitespace().next().unwrap_or("").to_string(),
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
        return Ok(result.data);
    }
    unreachable!("bounded retries return on the final attempt")
}
