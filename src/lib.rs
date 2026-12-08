// Clippy style nags that don't affect correctness
// (most have no equivalent in the JS reference)
#![allow(
    clippy::collapsible_if,
    clippy::too_many_arguments,
    clippy::await_holding_lock,
    clippy::single_match,
    clippy::unnecessary_unwrap,
    clippy::manual_range_contains,
    clippy::needless_range_loop,
    clippy::manual_div_ceil,
    clippy::manual_is_multiple_of,
    clippy::upper_case_acronyms,
    clippy::inherent_to_string,
    clippy::never_loop,
    clippy::needless_borrow,
    clippy::clone_on_copy,
    clippy::needless_borrows_for_generic_args,
    clippy::redundant_guards,
    clippy::collapsible_else_if,
    clippy::identity_op,
    clippy::explicit_auto_deref,
    clippy::question_mark,
    clippy::new_without_default
)]

// Modules (private to crate, selectively re-exported below)
mod api;
mod client;
mod command;
mod commands;
mod connection_info;
mod crypto;
mod discovery;
mod events;
mod handshake;
mod helpers;
mod notifications;
mod reconnect;
mod server_info;
mod throttle;
mod transfer;
mod transport;
mod view;

// Modules (accessible within crate, selectively re-exported below)
mod errors;
mod types;

#[cfg(feature = "open-protocol")]
pub mod open_protocol;

#[cfg(feature = "stream")]
pub mod stream;

// ---- Main client ----------------------------------------------------------------

pub use client::{Client, ClientStatus};
pub use transport::{
    MAX_DATAGRAM_SIZE, MAX_QUEUED_BYTES, MAX_REASSEMBLED_SIZE, MAX_VOICE_FRAME_SIZE,
    MAX_WHISPER_CHANNELS, MAX_WHISPER_CLIENTS, PacketLoss, RoundTrip, TrafficClass,
    TrafficCounters, TrafficFigures, TrafficSnapshot,
};
pub use types::ClientState;

// ---- Public types ---------------------------------------------------------------

/// Maps event names to payload types (TS `EventMap` equivalent).
pub use types::Event as EventMap;

pub use types::{
    AbortSignal, ActiveTransfer, AddrResolver, BanAddOptions, BanClientOptions, BanClientsOptions,
    BanCriteria, BanEntry, BanListOptions, BanOptions, BannerMode, BatchOptions, ChannelChanges,
    ChannelCreateProperties, ChannelCreatedEvent, ChannelDeletedEvent,
    ChannelDescriptionChangedEvent, ChannelEditProperties, ChannelEditedEvent, ChannelGroup,
    ChannelGroupClientListOptions, ChannelGroupMembership, ChannelInfo, ChannelListOptions,
    ChannelMatch, ChannelMovedEvent, ChannelPasswordChangedEvent, ChannelSubscribedEvent,
    ChannelUnsubscribedEvent, ClientChanges, ClientChannelGroupChangedEvent,
    ClientChatClosedEvent, ClientChatComposingEvent, ClientConnectionInfo, ClientDatabaseName,
    ClientEditProperties, ClientEnterEvent, ClientFindOptions, ClientInfo, ClientLeftViewEvent,
    ClientListOptions, ClientMatch, ClientMovedEvent, ClientOptions, ClientServerGroupEvent,
    ClientTraffic, ClientTrafficByClass, ClientUidInfo, ClientUpdateProperties,
    ClientUpdatedEvent, ClientsKickOptions, ClientsMoveOptions, Codec, CodecEncryptionMode,
    CommandMiddleware, CompleteS3UploadOptions, ConnectedEvent, ConsoleLogger as consoleLogger,
    DisconnectedEvent, EscapedString, Event, EventMiddleware, FileDownloadInfo,
    FileDownloadOptions, FileEntry, FileOptions, FileRenameOptions, FileTransferProgress,
    FileTransferStatusInfo, FileTransferStopOptions, FileTreeEntry, FileTreeOptions,
    FileUploadInfo, FileUploadOptions, GroupType, GroupWhisperScope, GroupWhisperTarget,
    GroupWhisperType, HostMessageMode, KickReason, KickedEvent, Logger, NoopLogger as noopLogger,
    Patch, PluginCommandEvent, PluginCommandTarget, PokeEvent, ReconnectOptions, ResolvedAddr,
    S3FileDownloadInfo, S3FileEntry, S3FileOptions, S3FileRename, S3FileUploadInfo, S3UploadResult,
    ServerConnectionInfo, ServerEditProperties, ServerEditedEvent, ServerGroup, ServerGroupMember,
    ServerGroupRef, ServerInfo, ShouldRetryFn, TextMessage, TextMessageTarget, ViewChangedEvent,
    ViewReadyEvent, ViewStatus, VoiceData, WhisperTargets,
};

pub use reconnect::{
    DEFAULT_RECONNECT_FACTOR, DEFAULT_RECONNECT_INITIAL_DELAY_MS, DEFAULT_RECONNECT_JITTER,
    DEFAULT_RECONNECT_MAX_ATTEMPTS, DEFAULT_RECONNECT_MAX_DELAY_MS, backoff_delay,
    backoff_delay as backoffDelay, default_should_retry, default_should_retry as defaultShouldRetry,
    validate_reconnect_options,
};

pub use view::{
    apply_channel_changes, apply_channel_changes as applyChannelChanges, apply_client_changes,
    apply_client_changes as applyClientChanges,
};

// ---- Errors ---------------------------------------------------------------------

pub use errors::Error;

pub use errors::{
    AlreadyConnectedError, CommandTimeoutError, ConnectionStalledError, ConnectionTimeoutError,
    CryptoInitError, EAXTagMismatchError, ErrorCode, FakeSignatureMismatchError, FileTransferError,
    FileTransferTimeoutError, HandshakeError, InvalidAddressError, InvalidIdentityError,
    NotConnectedError, PuzzleTooHardError, RemovedError, S3TransferError, S3TransferStage,
    S3UnsupportedError, ServerError, TeamspeakError,
};

pub use server_info::{
    S3_EXTENSION, STREAM_P2P_EXTENSION, ServerCapabilities, ServerFamily,
    parse_capability_extensions, parse_server_capabilities,
    parse_server_capabilities as parseServerCapabilities, parse_server_capabilities_from_version,
    server_family_for_version, server_family_for_version as serverFamilyForVersion,
    unknown_server_capabilities, unknown_server_capabilities as unknownServerCapabilities,
};

// ---- High-level API helpers ----------------------------------------------------

pub use api::{
    AvatarTransferOptions, DEFAULT_FILE_TREE_MAX_DEPTH, DownloadFileOptions, UploadFileOptions,
    add_ban, add_ban as addBan, add_client_to_server_group,
    add_client_to_server_group as addClientToServerGroup, add_clients_to_server_group,
    add_clients_to_server_group as addClientsToServerGroup, avatar_file_name,
    avatar_file_name as avatarFileName, ban_client, ban_client as banClient, ban_clients,
    ban_clients as banClients, client_kick as clientKick, client_move as clientMove,
    client_update as clientUpdate, close_private_chat, close_private_chat as closePrivateChat,
    copy_channel_group, copy_channel_group as copyChannelGroup, copy_server_group,
    copy_server_group as copyServerGroup, create_channel, create_channel as createChannel,
    create_channel_group, create_channel_group as createChannelGroup, create_directory,
    create_directory as createDirectory, create_server_group,
    create_server_group as createServerGroup, delete_all_bans, delete_all_bans as deleteAllBans,
    delete_avatar, delete_avatar as deleteAvatar, delete_ban, delete_ban as deleteBan,
    delete_channel, delete_channel as deleteChannel, delete_channel_group,
    delete_channel_group as deleteChannelGroup, delete_file, delete_file as deleteFile,
    delete_server_group, delete_server_group as deleteServerGroup, download_avatar,
    download_avatar as downloadAvatar, download_file, download_file as downloadFile,
    download_file_to_writer, download_file_to_writer as downloadFileToWriter, download_icon,
    download_icon as downloadIcon, edit_channel, edit_channel as editChannel, edit_client,
    edit_client as editClient, edit_server, edit_server as editServer, file_transfer_delete_file,
    file_transfer_delete_file as fileTransferDeleteFile, find_bans, find_bans as findBans,
    find_channels, find_channels as findChannels, find_clients, find_clients as findClients,
    get_channel_description, get_channel_description as getChannelDescription, get_channel_info,
    get_channel_info as getChannelInfo, get_client_connection_info,
    get_client_connection_info as getClientConnectionInfo, get_client_dbid_by_uid,
    get_client_dbid_by_uid as getClientDbidByUid, get_client_ids, get_client_ids as getClientIds,
    get_client_info as getClientInfo, get_client_name_by_dbid,
    get_client_name_by_dbid as getClientNameByDbid, get_client_name_by_uid,
    get_client_name_by_uid as getClientNameByUid, get_client_uid_by_id,
    get_client_uid_by_id as getClientUidById, get_client_uid_info_by_id,
    get_client_uid_info_by_id as getClientUidInfoById, get_file_info,
    get_file_info as getFileInfo, get_file_infos, get_file_infos as getFileInfos,
    get_server_connection_info, get_server_connection_info as getServerConnectionInfo,
    get_server_groups_by_client, get_server_groups_by_client as getServerGroupsByClient,
    get_server_info, get_server_info as getServerInfo, get_server_variables,
    get_server_variables as getServerVariables, icon_file_name, icon_file_name as iconFileName,
    icon_id_of, icon_id_of as iconIDOf, init_file_download, init_file_download as initFileDownload,
    init_file_upload, init_file_upload as initFileUpload, kick_clients, kick_clients as kickClients,
    list_active_transfers, list_active_transfers as listActiveTransfers, list_bans,
    list_bans as listBans, list_channel_group_clients,
    list_channel_group_clients as listChannelGroupClients, list_channel_groups,
    list_channel_groups as listChannelGroups, list_channels, list_channels as listChannels,
    list_clients, list_clients as listClients, list_files, list_files as listFiles,
    list_files_recursive, list_files_recursive as listFilesRecursive, list_server_group_clients,
    list_server_group_clients as listServerGroupClients, list_server_groups,
    list_server_groups as listServerGroups, move_channel, move_channel as moveChannel,
    move_clients, move_clients as moveClients, mute_clients, mute_clients as muteClients, poke,
    remove_avatar, remove_avatar as removeAvatar, remove_client_from_server_group,
    remove_client_from_server_group as removeClientFromServerGroup,
    remove_clients_from_server_group,
    remove_clients_from_server_group as removeClientsFromServerGroup, remove_icon,
    remove_icon as removeIcon, rename_channel_group, rename_channel_group as renameChannelGroup,
    rename_file, rename_file as renameFile, rename_server_group,
    rename_server_group as renameServerGroup, send_channel_message,
    send_channel_message as sendChannelMessage, send_chat_composing,
    send_chat_composing as sendChatComposing, send_plugin_command,
    send_plugin_command as sendPluginCommand, send_private_message,
    send_private_message as sendPrivateMessage, send_raw_command,
    send_raw_command as sendRawCommand, send_server_message,
    send_server_message as sendServerMessage, send_text_message as sendTextMessage,
    set_channel_group_icon, set_channel_group_icon as setChannelGroupIcon, set_channel_icon,
    set_channel_icon as setChannelIcon, set_client_channel_group,
    set_client_channel_group as setClientChannelGroup, set_client_icon,
    set_client_icon as setClientIcon, set_server_group_icon,
    set_server_group_icon as setServerGroupIcon, set_server_icon, set_server_icon as setServerIcon,
    stop_file_transfer, stop_file_transfer as stopFileTransfer, subscribe_all_channels,
    subscribe_all_channels as subscribeAllChannels, subscribe_channel,
    subscribe_channel as subscribeChannel, unmute_clients, unmute_clients as unmuteClients,
    unsubscribe_all_channels, unsubscribe_all_channels as unsubscribeAllChannels,
    unsubscribe_channel, unsubscribe_channel as unsubscribeChannel, update_client,
    update_client as updateClient, update_client_raw, update_client_raw as updateClientRaw,
    upload_avatar, upload_avatar as uploadAvatar, upload_file, upload_file as uploadFile,
    upload_file_stream, upload_file_stream as uploadFileStream, upload_icon,
    upload_icon as uploadIcon, verify_channel_password,
    verify_channel_password as verifyChannelPassword, verify_server_password,
    verify_server_password as verifyServerPassword,
};

#[cfg(feature = "s3")]
pub use api::{
    DownloadS3FileOptions, S3AvatarOptions, S3DownloadDataOptions, S3TransferOptions,
    UploadS3FileOptions, complete_s3_file_upload, complete_s3_file_upload as completeS3FileUpload,
    delete_s3_file, delete_s3_file as deleteS3File, download_s3_avatar,
    download_s3_avatar as downloadS3Avatar, download_s3_file, download_s3_file as downloadS3File,
    download_s3_file_data, download_s3_file_data as downloadS3FileData,
    download_s3_file_to_writer, download_s3_file_to_writer as downloadS3FileToWriter,
    download_s3_icon, download_s3_icon as downloadS3Icon, init_s3_file_download,
    init_s3_file_download as initS3FileDownload, init_s3_file_upload,
    init_s3_file_upload as initS3FileUpload, list_s3_files, list_s3_files as listS3Files,
    remove_s3_avatar, remove_s3_avatar as removeS3Avatar, remove_s3_icon,
    remove_s3_icon as removeS3Icon, rename_s3_file, rename_s3_file as renameS3File,
    rename_s3_files, rename_s3_files as renameS3Files, upload_s3_avatar,
    upload_s3_avatar as uploadS3Avatar, upload_s3_file, upload_s3_file as uploadS3File,
    upload_s3_file_data, upload_s3_file_data as uploadS3FileData, upload_s3_icon,
    upload_s3_icon as uploadS3Icon,
};

pub use command::escape;
pub use helpers::{hash_password, hash_password as hashPassword};

// ---- File transfer -------------------------------------------------------------

pub use transfer::{
    BoxedTransferStream, DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, DEFAULT_TRANSFER_DIAL_TIMEOUT_MS,
    DEFAULT_TRANSFER_IDLE_TIMEOUT_MS, FileTransferOptions, TransferConnector,
    TransferConnectorFuture, TransferProgressCallback, TransferStream, dial_file_transfer,
    dial_file_transfer as dialFileTransfer, dial_file_transfer_with_options, download_file_data,
    download_file_data as downloadFileData, download_file_data_with_options, upload_file_data,
    upload_file_data as uploadFileData, upload_file_data_with_options,
};

// ---- Crypto (identity management) ---------------------------------------------

pub use crypto::{
    Identity, MAX_RSA_CHALLENGE_LEVEL, UidAlgorithm, generate_identity as generateIdentity,
    get_uid_from_public_key as getUidFromPublicKey, identity_from_string as identityFromString,
    uid_algorithm_for_version, uid_algorithm_for_version as uidAlgorithmForVersion,
    uid_from_public_key, uid_from_public_key as uidFromPublicKey,
};
