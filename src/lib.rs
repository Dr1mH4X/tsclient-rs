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
    AbortSignal, AddrResolver, ChannelChanges, ChannelCreatedEvent, ChannelDeletedEvent,
    ChannelDescriptionChangedEvent, ChannelEditedEvent, ChannelGroup, ChannelInfo,
    ChannelListOptions, ChannelMovedEvent, ChannelPasswordChangedEvent, ChannelSubscribedEvent,
    ChannelUnsubscribedEvent, ClientChanges, ClientChannelGroupChangedEvent,
    ClientChatClosedEvent, ClientChatComposingEvent, ClientEnterEvent, ClientFindOptions,
    ClientInfo, ClientLeftViewEvent, ClientListOptions, ClientMatch, ClientMovedEvent,
    ClientOptions, ClientServerGroupEvent, ClientUidInfo, ClientUpdatedEvent, CommandMiddleware,
    ConnectedEvent, ConsoleLogger as consoleLogger, DisconnectedEvent, EscapedString, Event,
    EventMiddleware, FileDownloadInfo, FileTransferStatusInfo, FileUploadInfo, GroupWhisperScope,
    GroupWhisperTarget, GroupWhisperType, KickReason, KickedEvent, Logger,
    NoopLogger as noopLogger, Patch, PluginCommandEvent, PluginCommandTarget, PokeEvent,
    ReconnectOptions, ResolvedAddr, ServerEditedEvent, ServerGroup, ServerInfo, ShouldRetryFn,
    TextMessage, ViewChangedEvent, ViewReadyEvent, ViewStatus, VoiceData, WhisperTargets,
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
    NotConnectedError, PuzzleTooHardError, RemovedError, ServerError, TeamspeakError,
};

pub use server_info::{
    STREAM_P2P_EXTENSION, ServerCapabilities, ServerFamily, parse_capability_extensions,
    parse_server_capabilities, parse_server_capabilities as parseServerCapabilities,
    parse_server_capabilities_from_version, server_family_for_version,
    server_family_for_version as serverFamilyForVersion, unknown_server_capabilities,
    unknown_server_capabilities as unknownServerCapabilities,
};

// ---- High-level API helpers ----------------------------------------------------

pub use api::{
    avatar_file_name, avatar_file_name as avatarFileName, ban_client as banClient,
    client_kick as clientKick, client_move as clientMove, client_update as clientUpdate,
    delete_avatar, delete_avatar as deleteAvatar, download_avatar,
    download_avatar as downloadAvatar, download_icon, download_icon as downloadIcon,
    file_transfer_delete_file as fileTransferDeleteFile, find_clients, find_clients as findClients,
    get_channel_description, get_channel_description as getChannelDescription, get_channel_info,
    get_channel_info as getChannelInfo, get_client_ids, get_client_ids as getClientIds,
    get_client_info as getClientInfo, get_client_uid_info_by_id,
    get_client_uid_info_by_id as getClientUidInfoById, get_server_info,
    get_server_info as getServerInfo, get_server_variables,
    get_server_variables as getServerVariables, icon_file_name, icon_file_name as iconFileName,
    list_channel_groups, list_channel_groups as listChannelGroups, list_channels,
    list_channels as listChannels, list_clients, list_clients as listClients, list_server_groups,
    list_server_groups as listServerGroups, poke,
    send_plugin_command, send_plugin_command as sendPluginCommand, send_raw_command,
    send_raw_command as sendRawCommand, send_text_message as sendTextMessage,
    subscribe_all_channels, subscribe_all_channels as subscribeAllChannels, subscribe_channel,
    subscribe_channel as subscribeChannel, unsubscribe_all_channels,
    unsubscribe_all_channels as unsubscribeAllChannels, unsubscribe_channel,
    unsubscribe_channel as unsubscribeChannel, upload_avatar, upload_avatar as uploadAvatar,
};

pub use command::escape;
pub use helpers::{hash_password, hash_password as hashPassword};

// ---- File transfer -------------------------------------------------------------

pub use transfer::{
    dial_file_transfer as dialFileTransfer, download_file_data as downloadFileData,
    upload_file_data as uploadFileData,
};

// ---- Crypto (identity management) ---------------------------------------------

pub use crypto::{
    Identity, MAX_RSA_CHALLENGE_LEVEL, UidAlgorithm, generate_identity as generateIdentity,
    get_uid_from_public_key as getUidFromPublicKey, identity_from_string as identityFromString,
    uid_algorithm_for_version, uid_algorithm_for_version as uidAlgorithmForVersion,
    uid_from_public_key, uid_from_public_key as uidFromPublicKey,
};
