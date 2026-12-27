//! Known TeamSpeak server, instance, client, and connection property names — mirrors `teamspeak-js/src/core/property-name.ts`.

use std::fmt;

/// Known TeamSpeak server, instance, client, and connection property names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[non_exhaustive]
pub enum PropertyName {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_unique_identifier")
    )]
    VirtualServerUniqueIdentifier,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_name")
    )]
    VirtualServerName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_welcomemessage")
    )]
    VirtualServerWelcomeMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_platform")
    )]
    VirtualServerPlatform,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_version")
    )]
    VirtualServerVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_maxclients")
    )]
    VirtualServerMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_password")
    )]
    VirtualServerPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_clientsonline")
    )]
    VirtualServerClientsOnline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_channelsonline")
    )]
    VirtualServerChannelsOnline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_created")
    )]
    VirtualServerCreated,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_uptime")
    )]
    VirtualServerUptime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_codec_encryption_mode")
    )]
    VirtualServerCodecEncryptionMode,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostmessage")
    )]
    VirtualServerHostMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostmessage_mode")
    )]
    VirtualServerHostMessageMode,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_filebase")
    )]
    VirtualServerFileBase,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_default_server_group")
    )]
    VirtualServerDefaultServerGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_default_channel_group")
    )]
    VirtualServerDefaultChannelGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_flag_password")
    )]
    VirtualServerFlagPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_default_channel_admin_group")
    )]
    VirtualServerDefaultChannelAdminGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_max_download_total_bandwidth")
    )]
    VirtualServerMaxDownloadTotalBandwidth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_max_upload_total_bandwidth")
    )]
    VirtualServerMaxUploadTotalBandwidth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbanner_url")
    )]
    VirtualServerHostBannerURL,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbanner_gfx_url")
    )]
    VirtualServerHostBannerGFXURL,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbanner_gfx_interval")
    )]
    VirtualServerHostBannerGFXInterval,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_complain_autoban_count")
    )]
    VirtualServerComplainAutoBanCount,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_complain_autoban_time")
    )]
    VirtualServerComplainAutoBanTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_complain_remove_time")
    )]
    VirtualServerComplainRemoveTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_min_clients_in_channel_before_forced_silence")
    )]
    VirtualServerMinClientsInChannelBeforeForcedSilence,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_priority_speaker_dimm_modificator")
    )]
    VirtualServerPrioritySpeakerDimmModificator,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_id")
    )]
    VirtualServerID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_antiflood_points_tick_reduce")
    )]
    VirtualServerAntiFloodPointsTickReduce,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_antiflood_points_needed_command_block")
    )]
    VirtualServerAntiFloodPointsNeededCommandBlock,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_antiflood_points_needed_ip_block")
    )]
    VirtualServerAntiFloodPointsNeededIPBlock,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_client_connections")
    )]
    VirtualServerClientConnections,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_query_client_connections")
    )]
    VirtualServerQueryClientConnections,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbutton_tooltip")
    )]
    VirtualServerHostButtonTooltip,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbutton_url")
    )]
    VirtualServerHostButtonURL,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbutton_gfx_url")
    )]
    VirtualServerHostButtonGFXURL,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_queryclientsonline")
    )]
    VirtualServerQueryClientsOnline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_download_quota")
    )]
    VirtualServerDownloadQuota,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_upload_quota")
    )]
    VirtualServerUploadQuota,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_month_bytes_downloaded")
    )]
    VirtualServerMonthBytesDownloaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_month_bytes_uploaded")
    )]
    VirtualServerMonthBytesUploaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_bytes_downloaded")
    )]
    VirtualServerTotalBytesDownloaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_bytes_uploaded")
    )]
    VirtualServerTotalBytesUploaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_port")
    )]
    VirtualServerPort,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_autostart")
    )]
    VirtualServerAutoStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_machine_id")
    )]
    VirtualServerMachineID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_needed_identity_security_level")
    )]
    VirtualServerNeededIdentitySecurityLevel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_client")
    )]
    VirtualServerLogClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_query")
    )]
    VirtualServerLogQuery,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_channel")
    )]
    VirtualServerLogChannel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_permissions")
    )]
    VirtualServerLogPermissions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_server")
    )]
    VirtualServerLogServer,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_log_filetransfer")
    )]
    VirtualServerLogFileTransfer,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_min_client_version")
    )]
    VirtualServerMinClientVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_name_phonetic")
    )]
    VirtualServerNamePhonetic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_icon_id")
    )]
    VirtualServerIconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_reserved_slots")
    )]
    VirtualServerReservedSlots,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_packetloss_speech")
    )]
    VirtualServerTotalPacketLossSpeech,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_packetloss_keepalive")
    )]
    VirtualServerTotalPacketLossKeepAlive,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_packetloss_control")
    )]
    VirtualServerTotalPacketLossControl,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_packetloss_total")
    )]
    VirtualServerTotalPacketLossTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_total_ping")
    )]
    VirtualServerTotalPing,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_ip")
    )]
    VirtualServerIP,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_weblist_enabled")
    )]
    VirtualServerWebListEnabled,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_ask_for_privilegekey")
    )]
    VirtualServerAskForPrivilegeKey,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_hostbanner_mode")
    )]
    VirtualServerHostBannerMode,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_channel_temp_delete_delay_default")
    )]
    VirtualServerChannelTempDeleteDelayDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_min_android_version")
    )]
    VirtualServerMinAndroidVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_min_ios_version")
    )]
    VirtualServerMinIOSVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_nickname")
    )]
    VirtualServerNickname,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_antiflood_points_needed_plugin_block")
    )]
    VirtualServerAntiFloodPointsNeededPluginBlock,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_capability_extensions")
    )]
    VirtualServerCapabilityExtensions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_file_storage_class")
    )]
    VirtualServerFileStorageClass,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_status")
    )]
    VirtualServerStatus,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_filetransfer_bandwidth_sent")
    )]
    ConnectionFileTransferBandwidthSent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_filetransfer_bandwidth_received")
    )]
    ConnectionFileTransferBandwidthReceived,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_filetransfer_bytes_sent_total")
    )]
    ConnectionFileTransferBytesSentTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_filetransfer_bytes_received_total")
    )]
    ConnectionFileTransferBytesReceivedTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_sent_speech")
    )]
    ConnectionPacketsSentSpeech,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_sent_speech")
    )]
    ConnectionBytesSentSpeech,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_received_speech")
    )]
    ConnectionPacketsReceivedSpeech,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_received_speech")
    )]
    ConnectionBytesReceivedSpeech,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_sent_keepalive")
    )]
    ConnectionPacketsSentKeepAlive,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_sent_keepalive")
    )]
    ConnectionBytesSentKeepAlive,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_received_keepalive")
    )]
    ConnectionPacketsReceivedKeepAlive,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_received_keepalive")
    )]
    ConnectionBytesReceivedKeepAlive,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_sent_control")
    )]
    ConnectionPacketsSentControl,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_sent_control")
    )]
    ConnectionBytesSentControl,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_received_control")
    )]
    ConnectionPacketsReceivedControl,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_received_control")
    )]
    ConnectionBytesReceivedControl,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_sent_total")
    )]
    ConnectionPacketsSentTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_sent_total")
    )]
    ConnectionBytesSentTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_packets_received_total")
    )]
    ConnectionPacketsReceivedTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bytes_received_total")
    )]
    ConnectionBytesReceivedTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bandwidth_sent_last_second_total")
    )]
    ConnectionBandwidthSentLastSecondTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bandwidth_sent_last_minute_total")
    )]
    ConnectionBandwidthSentLastMinuteTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bandwidth_received_last_second_total")
    )]
    ConnectionBandwidthReceivedLastSecondTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_bandwidth_received_last_minute_total")
    )]
    ConnectionBandwidthReceivedLastMinuteTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_address")
    )]
    VirtualServerAddress,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_administrative_domain")
    )]
    VirtualServerAdministrativeDomain,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_canonical_name")
    )]
    VirtualServerCanonicalName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_homebase_storage_quota")
    )]
    VirtualServerHomeBaseStorageQuota,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_homebases")
    )]
    VirtualServerHomeBases,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_max_homebases")
    )]
    VirtualServerMaxHomeBases,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_mytsid_connect_only")
    )]
    VirtualServerMyTSIDConnectOnly,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_sfu_endpoint")
    )]
    VirtualServerSFUEndpoint,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_storage_quota")
    )]
    VirtualServerStorageQuota,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualserver_version_sign")
    )]
    VirtualServerVersionSign,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_database_version")
    )]
    ServerInstanceDatabaseVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_filetransfer_port")
    )]
    ServerInstanceFileTransferPort,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_max_download_total_bandwidth")
    )]
    ServerInstanceMaxDownloadTotalBandwidth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_max_upload_total_bandwidth")
    )]
    ServerInstanceMaxUploadTotalBandwidth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_guest_serverquery_group")
    )]
    ServerInstanceGuestServerQueryGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_serverquery_flood_commands")
    )]
    ServerInstanceServerQueryFloodCommands,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_serverquery_flood_time")
    )]
    ServerInstanceServerQueryFloodTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_serverquery_ban_time")
    )]
    ServerInstanceServerQueryBanTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_template_serveradmin_group")
    )]
    ServerInstanceTemplateServerAdminGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_template_serverdefault_group")
    )]
    ServerInstanceTemplateServerDefaultGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_template_channeladmin_group")
    )]
    ServerInstanceTemplateChannelAdminGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_template_channeldefault_group")
    )]
    ServerInstanceTemplateChannelDefaultGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_permissions_version")
    )]
    ServerInstancePermissionsVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_pending_connections_per_ip")
    )]
    ServerInstancePendingConnectionsPerIP,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_serverquery_max_connections_per_ip")
    )]
    ServerInstanceServerQueryMaxConnectionsPerIP,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinstance_max_homebases")
    )]
    ServerInstanceMaxHomeBases,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "instance_uptime")
    )]
    InstanceUptime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "host_timestamp_utc")
    )]
    HostTimestampUTC,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_running_total")
    )]
    VirtualServersRunningTotal,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_total_maxclients")
    )]
    VirtualServersTotalMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_total_clients_online")
    )]
    VirtualServersTotalClientsOnline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_total_channels_online")
    )]
    VirtualServersTotalChannelsOnline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_total_homebases")
    )]
    VirtualServersTotalHomeBases,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "virtualservers_total_max_homebases")
    )]
    VirtualServersTotalMaxHomeBases,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "cid")
    )]
    CID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_idle_time")
    )]
    ClientIdleTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_unique_identifier")
    )]
    ClientUniqueIdentifier,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_nickname")
    )]
    ClientNickname,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_version")
    )]
    ClientVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_platform")
    )]
    ClientPlatform,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_input_muted")
    )]
    ClientInputMuted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_output_muted")
    )]
    ClientOutputMuted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_outputonly_muted")
    )]
    ClientOutputOnlyMuted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_input_hardware")
    )]
    ClientInputHardware,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_output_hardware")
    )]
    ClientOutputHardware,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_default_channel")
    )]
    ClientDefaultChannel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_meta_data")
    )]
    ClientMetaData,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_is_recording")
    )]
    ClientIsRecording,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_version_sign")
    )]
    ClientVersionSign,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_security_hash")
    )]
    ClientSecurityHash,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_is_streaming")
    )]
    ClientIsStreaming,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_login_name")
    )]
    ClientLoginName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_database_id")
    )]
    ClientDatabaseID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_channel_group_id")
    )]
    ClientChannelGroupID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_servergroups")
    )]
    ClientServerGroups,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_created")
    )]
    ClientCreated,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_lastconnected")
    )]
    ClientLastConnected,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_totalconnections")
    )]
    ClientTotalConnections,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_away")
    )]
    ClientAway,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_away_message")
    )]
    ClientAwayMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_type")
    )]
    ClientType,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_flag_avatar")
    )]
    ClientFlagAvatar,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_talk_power")
    )]
    ClientTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_talk_request")
    )]
    ClientTalkRequest,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_talk_request_msg")
    )]
    ClientTalkRequestMsg,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_description")
    )]
    ClientDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_is_talker")
    )]
    ClientIsTalker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_month_bytes_uploaded")
    )]
    ClientMonthBytesUploaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_month_bytes_downloaded")
    )]
    ClientMonthBytesDownloaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_total_bytes_uploaded")
    )]
    ClientTotalBytesUploaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_total_bytes_downloaded")
    )]
    ClientTotalBytesDownloaded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_is_priority_speaker")
    )]
    ClientIsPrioritySpeaker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_unread_messages")
    )]
    ClientUnreadMessages,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_nickname_phonetic")
    )]
    ClientNicknamePhonetic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_needed_serverquery_view_power")
    )]
    ClientNeededServerQueryViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_default_token")
    )]
    ClientDefaultToken,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_icon_id")
    )]
    ClientIconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_is_channel_commander")
    )]
    ClientIsChannelCommander,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_country")
    )]
    ClientCountry,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_channel_group_inherited_channel_id")
    )]
    ClientChannelGroupInheritedChannelID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_badges")
    )]
    ClientBadges,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_myteamspeak_id")
    )]
    ClientMyTeamSpeakID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_integrations")
    )]
    ClientIntegrations,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_myteamspeak_avatar")
    )]
    ClientMyTeamSpeakAvatar,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_signed_badges")
    )]
    ClientSignedBadges,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_user_tag")
    )]
    ClientUserTag,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_public_key_raw")
    )]
    ClientPublicKeyRaw,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "client_base64HashClientUID")
    )]
    ClientBase64HashClientUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_connected_time")
    )]
    ConnectionConnectedTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "connection_client_ip")
    )]
    ConnectionClientIP,
}

impl PropertyName {
    /// All known variants in upstream declaration order.
    pub const ALL: &'static [Self] = &[
        Self::VirtualServerUniqueIdentifier,
        Self::VirtualServerName,
        Self::VirtualServerWelcomeMessage,
        Self::VirtualServerPlatform,
        Self::VirtualServerVersion,
        Self::VirtualServerMaxClients,
        Self::VirtualServerPassword,
        Self::VirtualServerClientsOnline,
        Self::VirtualServerChannelsOnline,
        Self::VirtualServerCreated,
        Self::VirtualServerUptime,
        Self::VirtualServerCodecEncryptionMode,
        Self::VirtualServerHostMessage,
        Self::VirtualServerHostMessageMode,
        Self::VirtualServerFileBase,
        Self::VirtualServerDefaultServerGroup,
        Self::VirtualServerDefaultChannelGroup,
        Self::VirtualServerFlagPassword,
        Self::VirtualServerDefaultChannelAdminGroup,
        Self::VirtualServerMaxDownloadTotalBandwidth,
        Self::VirtualServerMaxUploadTotalBandwidth,
        Self::VirtualServerHostBannerURL,
        Self::VirtualServerHostBannerGFXURL,
        Self::VirtualServerHostBannerGFXInterval,
        Self::VirtualServerComplainAutoBanCount,
        Self::VirtualServerComplainAutoBanTime,
        Self::VirtualServerComplainRemoveTime,
        Self::VirtualServerMinClientsInChannelBeforeForcedSilence,
        Self::VirtualServerPrioritySpeakerDimmModificator,
        Self::VirtualServerID,
        Self::VirtualServerAntiFloodPointsTickReduce,
        Self::VirtualServerAntiFloodPointsNeededCommandBlock,
        Self::VirtualServerAntiFloodPointsNeededIPBlock,
        Self::VirtualServerClientConnections,
        Self::VirtualServerQueryClientConnections,
        Self::VirtualServerHostButtonTooltip,
        Self::VirtualServerHostButtonURL,
        Self::VirtualServerHostButtonGFXURL,
        Self::VirtualServerQueryClientsOnline,
        Self::VirtualServerDownloadQuota,
        Self::VirtualServerUploadQuota,
        Self::VirtualServerMonthBytesDownloaded,
        Self::VirtualServerMonthBytesUploaded,
        Self::VirtualServerTotalBytesDownloaded,
        Self::VirtualServerTotalBytesUploaded,
        Self::VirtualServerPort,
        Self::VirtualServerAutoStart,
        Self::VirtualServerMachineID,
        Self::VirtualServerNeededIdentitySecurityLevel,
        Self::VirtualServerLogClient,
        Self::VirtualServerLogQuery,
        Self::VirtualServerLogChannel,
        Self::VirtualServerLogPermissions,
        Self::VirtualServerLogServer,
        Self::VirtualServerLogFileTransfer,
        Self::VirtualServerMinClientVersion,
        Self::VirtualServerNamePhonetic,
        Self::VirtualServerIconID,
        Self::VirtualServerReservedSlots,
        Self::VirtualServerTotalPacketLossSpeech,
        Self::VirtualServerTotalPacketLossKeepAlive,
        Self::VirtualServerTotalPacketLossControl,
        Self::VirtualServerTotalPacketLossTotal,
        Self::VirtualServerTotalPing,
        Self::VirtualServerIP,
        Self::VirtualServerWebListEnabled,
        Self::VirtualServerAskForPrivilegeKey,
        Self::VirtualServerHostBannerMode,
        Self::VirtualServerChannelTempDeleteDelayDefault,
        Self::VirtualServerMinAndroidVersion,
        Self::VirtualServerMinIOSVersion,
        Self::VirtualServerNickname,
        Self::VirtualServerAntiFloodPointsNeededPluginBlock,
        Self::VirtualServerCapabilityExtensions,
        Self::VirtualServerFileStorageClass,
        Self::VirtualServerStatus,
        Self::ConnectionFileTransferBandwidthSent,
        Self::ConnectionFileTransferBandwidthReceived,
        Self::ConnectionFileTransferBytesSentTotal,
        Self::ConnectionFileTransferBytesReceivedTotal,
        Self::ConnectionPacketsSentSpeech,
        Self::ConnectionBytesSentSpeech,
        Self::ConnectionPacketsReceivedSpeech,
        Self::ConnectionBytesReceivedSpeech,
        Self::ConnectionPacketsSentKeepAlive,
        Self::ConnectionBytesSentKeepAlive,
        Self::ConnectionPacketsReceivedKeepAlive,
        Self::ConnectionBytesReceivedKeepAlive,
        Self::ConnectionPacketsSentControl,
        Self::ConnectionBytesSentControl,
        Self::ConnectionPacketsReceivedControl,
        Self::ConnectionBytesReceivedControl,
        Self::ConnectionPacketsSentTotal,
        Self::ConnectionBytesSentTotal,
        Self::ConnectionPacketsReceivedTotal,
        Self::ConnectionBytesReceivedTotal,
        Self::ConnectionBandwidthSentLastSecondTotal,
        Self::ConnectionBandwidthSentLastMinuteTotal,
        Self::ConnectionBandwidthReceivedLastSecondTotal,
        Self::ConnectionBandwidthReceivedLastMinuteTotal,
        Self::VirtualServerAddress,
        Self::VirtualServerAdministrativeDomain,
        Self::VirtualServerCanonicalName,
        Self::VirtualServerHomeBaseStorageQuota,
        Self::VirtualServerHomeBases,
        Self::VirtualServerMaxHomeBases,
        Self::VirtualServerMyTSIDConnectOnly,
        Self::VirtualServerSFUEndpoint,
        Self::VirtualServerStorageQuota,
        Self::VirtualServerVersionSign,
        Self::ServerInstanceDatabaseVersion,
        Self::ServerInstanceFileTransferPort,
        Self::ServerInstanceMaxDownloadTotalBandwidth,
        Self::ServerInstanceMaxUploadTotalBandwidth,
        Self::ServerInstanceGuestServerQueryGroup,
        Self::ServerInstanceServerQueryFloodCommands,
        Self::ServerInstanceServerQueryFloodTime,
        Self::ServerInstanceServerQueryBanTime,
        Self::ServerInstanceTemplateServerAdminGroup,
        Self::ServerInstanceTemplateServerDefaultGroup,
        Self::ServerInstanceTemplateChannelAdminGroup,
        Self::ServerInstanceTemplateChannelDefaultGroup,
        Self::ServerInstancePermissionsVersion,
        Self::ServerInstancePendingConnectionsPerIP,
        Self::ServerInstanceServerQueryMaxConnectionsPerIP,
        Self::ServerInstanceMaxHomeBases,
        Self::InstanceUptime,
        Self::HostTimestampUTC,
        Self::VirtualServersRunningTotal,
        Self::VirtualServersTotalMaxClients,
        Self::VirtualServersTotalClientsOnline,
        Self::VirtualServersTotalChannelsOnline,
        Self::VirtualServersTotalHomeBases,
        Self::VirtualServersTotalMaxHomeBases,
        Self::CID,
        Self::ClientIdleTime,
        Self::ClientUniqueIdentifier,
        Self::ClientNickname,
        Self::ClientVersion,
        Self::ClientPlatform,
        Self::ClientInputMuted,
        Self::ClientOutputMuted,
        Self::ClientOutputOnlyMuted,
        Self::ClientInputHardware,
        Self::ClientOutputHardware,
        Self::ClientDefaultChannel,
        Self::ClientMetaData,
        Self::ClientIsRecording,
        Self::ClientVersionSign,
        Self::ClientSecurityHash,
        Self::ClientIsStreaming,
        Self::ClientLoginName,
        Self::ClientDatabaseID,
        Self::ClientChannelGroupID,
        Self::ClientServerGroups,
        Self::ClientCreated,
        Self::ClientLastConnected,
        Self::ClientTotalConnections,
        Self::ClientAway,
        Self::ClientAwayMessage,
        Self::ClientType,
        Self::ClientFlagAvatar,
        Self::ClientTalkPower,
        Self::ClientTalkRequest,
        Self::ClientTalkRequestMsg,
        Self::ClientDescription,
        Self::ClientIsTalker,
        Self::ClientMonthBytesUploaded,
        Self::ClientMonthBytesDownloaded,
        Self::ClientTotalBytesUploaded,
        Self::ClientTotalBytesDownloaded,
        Self::ClientIsPrioritySpeaker,
        Self::ClientUnreadMessages,
        Self::ClientNicknamePhonetic,
        Self::ClientNeededServerQueryViewPower,
        Self::ClientDefaultToken,
        Self::ClientIconID,
        Self::ClientIsChannelCommander,
        Self::ClientCountry,
        Self::ClientChannelGroupInheritedChannelID,
        Self::ClientBadges,
        Self::ClientMyTeamSpeakID,
        Self::ClientIntegrations,
        Self::ClientMyTeamSpeakAvatar,
        Self::ClientSignedBadges,
        Self::ClientUserTag,
        Self::ClientPublicKeyRaw,
        Self::ClientBase64HashClientUID,
        Self::ConnectionConnectedTime,
        Self::ConnectionClientIP,
    ];

    /// Return the exact TeamSpeak wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VirtualServerUniqueIdentifier => "virtualserver_unique_identifier",
            Self::VirtualServerName => "virtualserver_name",
            Self::VirtualServerWelcomeMessage => "virtualserver_welcomemessage",
            Self::VirtualServerPlatform => "virtualserver_platform",
            Self::VirtualServerVersion => "virtualserver_version",
            Self::VirtualServerMaxClients => "virtualserver_maxclients",
            Self::VirtualServerPassword => "virtualserver_password",
            Self::VirtualServerClientsOnline => "virtualserver_clientsonline",
            Self::VirtualServerChannelsOnline => "virtualserver_channelsonline",
            Self::VirtualServerCreated => "virtualserver_created",
            Self::VirtualServerUptime => "virtualserver_uptime",
            Self::VirtualServerCodecEncryptionMode => "virtualserver_codec_encryption_mode",
            Self::VirtualServerHostMessage => "virtualserver_hostmessage",
            Self::VirtualServerHostMessageMode => "virtualserver_hostmessage_mode",
            Self::VirtualServerFileBase => "virtualserver_filebase",
            Self::VirtualServerDefaultServerGroup => "virtualserver_default_server_group",
            Self::VirtualServerDefaultChannelGroup => "virtualserver_default_channel_group",
            Self::VirtualServerFlagPassword => "virtualserver_flag_password",
            Self::VirtualServerDefaultChannelAdminGroup => {
                "virtualserver_default_channel_admin_group"
            }
            Self::VirtualServerMaxDownloadTotalBandwidth => {
                "virtualserver_max_download_total_bandwidth"
            }
            Self::VirtualServerMaxUploadTotalBandwidth => {
                "virtualserver_max_upload_total_bandwidth"
            }
            Self::VirtualServerHostBannerURL => "virtualserver_hostbanner_url",
            Self::VirtualServerHostBannerGFXURL => "virtualserver_hostbanner_gfx_url",
            Self::VirtualServerHostBannerGFXInterval => "virtualserver_hostbanner_gfx_interval",
            Self::VirtualServerComplainAutoBanCount => "virtualserver_complain_autoban_count",
            Self::VirtualServerComplainAutoBanTime => "virtualserver_complain_autoban_time",
            Self::VirtualServerComplainRemoveTime => "virtualserver_complain_remove_time",
            Self::VirtualServerMinClientsInChannelBeforeForcedSilence => {
                "virtualserver_min_clients_in_channel_before_forced_silence"
            }
            Self::VirtualServerPrioritySpeakerDimmModificator => {
                "virtualserver_priority_speaker_dimm_modificator"
            }
            Self::VirtualServerID => "virtualserver_id",
            Self::VirtualServerAntiFloodPointsTickReduce => {
                "virtualserver_antiflood_points_tick_reduce"
            }
            Self::VirtualServerAntiFloodPointsNeededCommandBlock => {
                "virtualserver_antiflood_points_needed_command_block"
            }
            Self::VirtualServerAntiFloodPointsNeededIPBlock => {
                "virtualserver_antiflood_points_needed_ip_block"
            }
            Self::VirtualServerClientConnections => "virtualserver_client_connections",
            Self::VirtualServerQueryClientConnections => "virtualserver_query_client_connections",
            Self::VirtualServerHostButtonTooltip => "virtualserver_hostbutton_tooltip",
            Self::VirtualServerHostButtonURL => "virtualserver_hostbutton_url",
            Self::VirtualServerHostButtonGFXURL => "virtualserver_hostbutton_gfx_url",
            Self::VirtualServerQueryClientsOnline => "virtualserver_queryclientsonline",
            Self::VirtualServerDownloadQuota => "virtualserver_download_quota",
            Self::VirtualServerUploadQuota => "virtualserver_upload_quota",
            Self::VirtualServerMonthBytesDownloaded => "virtualserver_month_bytes_downloaded",
            Self::VirtualServerMonthBytesUploaded => "virtualserver_month_bytes_uploaded",
            Self::VirtualServerTotalBytesDownloaded => "virtualserver_total_bytes_downloaded",
            Self::VirtualServerTotalBytesUploaded => "virtualserver_total_bytes_uploaded",
            Self::VirtualServerPort => "virtualserver_port",
            Self::VirtualServerAutoStart => "virtualserver_autostart",
            Self::VirtualServerMachineID => "virtualserver_machine_id",
            Self::VirtualServerNeededIdentitySecurityLevel => {
                "virtualserver_needed_identity_security_level"
            }
            Self::VirtualServerLogClient => "virtualserver_log_client",
            Self::VirtualServerLogQuery => "virtualserver_log_query",
            Self::VirtualServerLogChannel => "virtualserver_log_channel",
            Self::VirtualServerLogPermissions => "virtualserver_log_permissions",
            Self::VirtualServerLogServer => "virtualserver_log_server",
            Self::VirtualServerLogFileTransfer => "virtualserver_log_filetransfer",
            Self::VirtualServerMinClientVersion => "virtualserver_min_client_version",
            Self::VirtualServerNamePhonetic => "virtualserver_name_phonetic",
            Self::VirtualServerIconID => "virtualserver_icon_id",
            Self::VirtualServerReservedSlots => "virtualserver_reserved_slots",
            Self::VirtualServerTotalPacketLossSpeech => "virtualserver_total_packetloss_speech",
            Self::VirtualServerTotalPacketLossKeepAlive => {
                "virtualserver_total_packetloss_keepalive"
            }
            Self::VirtualServerTotalPacketLossControl => "virtualserver_total_packetloss_control",
            Self::VirtualServerTotalPacketLossTotal => "virtualserver_total_packetloss_total",
            Self::VirtualServerTotalPing => "virtualserver_total_ping",
            Self::VirtualServerIP => "virtualserver_ip",
            Self::VirtualServerWebListEnabled => "virtualserver_weblist_enabled",
            Self::VirtualServerAskForPrivilegeKey => "virtualserver_ask_for_privilegekey",
            Self::VirtualServerHostBannerMode => "virtualserver_hostbanner_mode",
            Self::VirtualServerChannelTempDeleteDelayDefault => {
                "virtualserver_channel_temp_delete_delay_default"
            }
            Self::VirtualServerMinAndroidVersion => "virtualserver_min_android_version",
            Self::VirtualServerMinIOSVersion => "virtualserver_min_ios_version",
            Self::VirtualServerNickname => "virtualserver_nickname",
            Self::VirtualServerAntiFloodPointsNeededPluginBlock => {
                "virtualserver_antiflood_points_needed_plugin_block"
            }
            Self::VirtualServerCapabilityExtensions => "virtualserver_capability_extensions",
            Self::VirtualServerFileStorageClass => "virtualserver_file_storage_class",
            Self::VirtualServerStatus => "virtualserver_status",
            Self::ConnectionFileTransferBandwidthSent => "connection_filetransfer_bandwidth_sent",
            Self::ConnectionFileTransferBandwidthReceived => {
                "connection_filetransfer_bandwidth_received"
            }
            Self::ConnectionFileTransferBytesSentTotal => {
                "connection_filetransfer_bytes_sent_total"
            }
            Self::ConnectionFileTransferBytesReceivedTotal => {
                "connection_filetransfer_bytes_received_total"
            }
            Self::ConnectionPacketsSentSpeech => "connection_packets_sent_speech",
            Self::ConnectionBytesSentSpeech => "connection_bytes_sent_speech",
            Self::ConnectionPacketsReceivedSpeech => "connection_packets_received_speech",
            Self::ConnectionBytesReceivedSpeech => "connection_bytes_received_speech",
            Self::ConnectionPacketsSentKeepAlive => "connection_packets_sent_keepalive",
            Self::ConnectionBytesSentKeepAlive => "connection_bytes_sent_keepalive",
            Self::ConnectionPacketsReceivedKeepAlive => "connection_packets_received_keepalive",
            Self::ConnectionBytesReceivedKeepAlive => "connection_bytes_received_keepalive",
            Self::ConnectionPacketsSentControl => "connection_packets_sent_control",
            Self::ConnectionBytesSentControl => "connection_bytes_sent_control",
            Self::ConnectionPacketsReceivedControl => "connection_packets_received_control",
            Self::ConnectionBytesReceivedControl => "connection_bytes_received_control",
            Self::ConnectionPacketsSentTotal => "connection_packets_sent_total",
            Self::ConnectionBytesSentTotal => "connection_bytes_sent_total",
            Self::ConnectionPacketsReceivedTotal => "connection_packets_received_total",
            Self::ConnectionBytesReceivedTotal => "connection_bytes_received_total",
            Self::ConnectionBandwidthSentLastSecondTotal => {
                "connection_bandwidth_sent_last_second_total"
            }
            Self::ConnectionBandwidthSentLastMinuteTotal => {
                "connection_bandwidth_sent_last_minute_total"
            }
            Self::ConnectionBandwidthReceivedLastSecondTotal => {
                "connection_bandwidth_received_last_second_total"
            }
            Self::ConnectionBandwidthReceivedLastMinuteTotal => {
                "connection_bandwidth_received_last_minute_total"
            }
            Self::VirtualServerAddress => "virtualserver_address",
            Self::VirtualServerAdministrativeDomain => "virtualserver_administrative_domain",
            Self::VirtualServerCanonicalName => "virtualserver_canonical_name",
            Self::VirtualServerHomeBaseStorageQuota => "virtualserver_homebase_storage_quota",
            Self::VirtualServerHomeBases => "virtualserver_homebases",
            Self::VirtualServerMaxHomeBases => "virtualserver_max_homebases",
            Self::VirtualServerMyTSIDConnectOnly => "virtualserver_mytsid_connect_only",
            Self::VirtualServerSFUEndpoint => "virtualserver_sfu_endpoint",
            Self::VirtualServerStorageQuota => "virtualserver_storage_quota",
            Self::VirtualServerVersionSign => "virtualserver_version_sign",
            Self::ServerInstanceDatabaseVersion => "serverinstance_database_version",
            Self::ServerInstanceFileTransferPort => "serverinstance_filetransfer_port",
            Self::ServerInstanceMaxDownloadTotalBandwidth => {
                "serverinstance_max_download_total_bandwidth"
            }
            Self::ServerInstanceMaxUploadTotalBandwidth => {
                "serverinstance_max_upload_total_bandwidth"
            }
            Self::ServerInstanceGuestServerQueryGroup => "serverinstance_guest_serverquery_group",
            Self::ServerInstanceServerQueryFloodCommands => {
                "serverinstance_serverquery_flood_commands"
            }
            Self::ServerInstanceServerQueryFloodTime => "serverinstance_serverquery_flood_time",
            Self::ServerInstanceServerQueryBanTime => "serverinstance_serverquery_ban_time",
            Self::ServerInstanceTemplateServerAdminGroup => {
                "serverinstance_template_serveradmin_group"
            }
            Self::ServerInstanceTemplateServerDefaultGroup => {
                "serverinstance_template_serverdefault_group"
            }
            Self::ServerInstanceTemplateChannelAdminGroup => {
                "serverinstance_template_channeladmin_group"
            }
            Self::ServerInstanceTemplateChannelDefaultGroup => {
                "serverinstance_template_channeldefault_group"
            }
            Self::ServerInstancePermissionsVersion => "serverinstance_permissions_version",
            Self::ServerInstancePendingConnectionsPerIP => {
                "serverinstance_pending_connections_per_ip"
            }
            Self::ServerInstanceServerQueryMaxConnectionsPerIP => {
                "serverinstance_serverquery_max_connections_per_ip"
            }
            Self::ServerInstanceMaxHomeBases => "serverinstance_max_homebases",
            Self::InstanceUptime => "instance_uptime",
            Self::HostTimestampUTC => "host_timestamp_utc",
            Self::VirtualServersRunningTotal => "virtualservers_running_total",
            Self::VirtualServersTotalMaxClients => "virtualservers_total_maxclients",
            Self::VirtualServersTotalClientsOnline => "virtualservers_total_clients_online",
            Self::VirtualServersTotalChannelsOnline => "virtualservers_total_channels_online",
            Self::VirtualServersTotalHomeBases => "virtualservers_total_homebases",
            Self::VirtualServersTotalMaxHomeBases => "virtualservers_total_max_homebases",
            Self::CID => "cid",
            Self::ClientIdleTime => "client_idle_time",
            Self::ClientUniqueIdentifier => "client_unique_identifier",
            Self::ClientNickname => "client_nickname",
            Self::ClientVersion => "client_version",
            Self::ClientPlatform => "client_platform",
            Self::ClientInputMuted => "client_input_muted",
            Self::ClientOutputMuted => "client_output_muted",
            Self::ClientOutputOnlyMuted => "client_outputonly_muted",
            Self::ClientInputHardware => "client_input_hardware",
            Self::ClientOutputHardware => "client_output_hardware",
            Self::ClientDefaultChannel => "client_default_channel",
            Self::ClientMetaData => "client_meta_data",
            Self::ClientIsRecording => "client_is_recording",
            Self::ClientVersionSign => "client_version_sign",
            Self::ClientSecurityHash => "client_security_hash",
            Self::ClientIsStreaming => "client_is_streaming",
            Self::ClientLoginName => "client_login_name",
            Self::ClientDatabaseID => "client_database_id",
            Self::ClientChannelGroupID => "client_channel_group_id",
            Self::ClientServerGroups => "client_servergroups",
            Self::ClientCreated => "client_created",
            Self::ClientLastConnected => "client_lastconnected",
            Self::ClientTotalConnections => "client_totalconnections",
            Self::ClientAway => "client_away",
            Self::ClientAwayMessage => "client_away_message",
            Self::ClientType => "client_type",
            Self::ClientFlagAvatar => "client_flag_avatar",
            Self::ClientTalkPower => "client_talk_power",
            Self::ClientTalkRequest => "client_talk_request",
            Self::ClientTalkRequestMsg => "client_talk_request_msg",
            Self::ClientDescription => "client_description",
            Self::ClientIsTalker => "client_is_talker",
            Self::ClientMonthBytesUploaded => "client_month_bytes_uploaded",
            Self::ClientMonthBytesDownloaded => "client_month_bytes_downloaded",
            Self::ClientTotalBytesUploaded => "client_total_bytes_uploaded",
            Self::ClientTotalBytesDownloaded => "client_total_bytes_downloaded",
            Self::ClientIsPrioritySpeaker => "client_is_priority_speaker",
            Self::ClientUnreadMessages => "client_unread_messages",
            Self::ClientNicknamePhonetic => "client_nickname_phonetic",
            Self::ClientNeededServerQueryViewPower => "client_needed_serverquery_view_power",
            Self::ClientDefaultToken => "client_default_token",
            Self::ClientIconID => "client_icon_id",
            Self::ClientIsChannelCommander => "client_is_channel_commander",
            Self::ClientCountry => "client_country",
            Self::ClientChannelGroupInheritedChannelID => {
                "client_channel_group_inherited_channel_id"
            }
            Self::ClientBadges => "client_badges",
            Self::ClientMyTeamSpeakID => "client_myteamspeak_id",
            Self::ClientIntegrations => "client_integrations",
            Self::ClientMyTeamSpeakAvatar => "client_myteamspeak_avatar",
            Self::ClientSignedBadges => "client_signed_badges",
            Self::ClientUserTag => "client_user_tag",
            Self::ClientPublicKeyRaw => "client_public_key_raw",
            Self::ClientBase64HashClientUID => "client_base64HashClientUID",
            Self::ConnectionConnectedTime => "connection_connected_time",
            Self::ConnectionClientIP => "connection_client_ip",
        }
    }

    /// Look up a variant from its wire string.
    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "virtualserver_unique_identifier" => Some(Self::VirtualServerUniqueIdentifier),
            "virtualserver_name" => Some(Self::VirtualServerName),
            "virtualserver_welcomemessage" => Some(Self::VirtualServerWelcomeMessage),
            "virtualserver_platform" => Some(Self::VirtualServerPlatform),
            "virtualserver_version" => Some(Self::VirtualServerVersion),
            "virtualserver_maxclients" => Some(Self::VirtualServerMaxClients),
            "virtualserver_password" => Some(Self::VirtualServerPassword),
            "virtualserver_clientsonline" => Some(Self::VirtualServerClientsOnline),
            "virtualserver_channelsonline" => Some(Self::VirtualServerChannelsOnline),
            "virtualserver_created" => Some(Self::VirtualServerCreated),
            "virtualserver_uptime" => Some(Self::VirtualServerUptime),
            "virtualserver_codec_encryption_mode" => Some(Self::VirtualServerCodecEncryptionMode),
            "virtualserver_hostmessage" => Some(Self::VirtualServerHostMessage),
            "virtualserver_hostmessage_mode" => Some(Self::VirtualServerHostMessageMode),
            "virtualserver_filebase" => Some(Self::VirtualServerFileBase),
            "virtualserver_default_server_group" => Some(Self::VirtualServerDefaultServerGroup),
            "virtualserver_default_channel_group" => Some(Self::VirtualServerDefaultChannelGroup),
            "virtualserver_flag_password" => Some(Self::VirtualServerFlagPassword),
            "virtualserver_default_channel_admin_group" => {
                Some(Self::VirtualServerDefaultChannelAdminGroup)
            }
            "virtualserver_max_download_total_bandwidth" => {
                Some(Self::VirtualServerMaxDownloadTotalBandwidth)
            }
            "virtualserver_max_upload_total_bandwidth" => {
                Some(Self::VirtualServerMaxUploadTotalBandwidth)
            }
            "virtualserver_hostbanner_url" => Some(Self::VirtualServerHostBannerURL),
            "virtualserver_hostbanner_gfx_url" => Some(Self::VirtualServerHostBannerGFXURL),
            "virtualserver_hostbanner_gfx_interval" => {
                Some(Self::VirtualServerHostBannerGFXInterval)
            }
            "virtualserver_complain_autoban_count" => Some(Self::VirtualServerComplainAutoBanCount),
            "virtualserver_complain_autoban_time" => Some(Self::VirtualServerComplainAutoBanTime),
            "virtualserver_complain_remove_time" => Some(Self::VirtualServerComplainRemoveTime),
            "virtualserver_min_clients_in_channel_before_forced_silence" => {
                Some(Self::VirtualServerMinClientsInChannelBeforeForcedSilence)
            }
            "virtualserver_priority_speaker_dimm_modificator" => {
                Some(Self::VirtualServerPrioritySpeakerDimmModificator)
            }
            "virtualserver_id" => Some(Self::VirtualServerID),
            "virtualserver_antiflood_points_tick_reduce" => {
                Some(Self::VirtualServerAntiFloodPointsTickReduce)
            }
            "virtualserver_antiflood_points_needed_command_block" => {
                Some(Self::VirtualServerAntiFloodPointsNeededCommandBlock)
            }
            "virtualserver_antiflood_points_needed_ip_block" => {
                Some(Self::VirtualServerAntiFloodPointsNeededIPBlock)
            }
            "virtualserver_client_connections" => Some(Self::VirtualServerClientConnections),
            "virtualserver_query_client_connections" => {
                Some(Self::VirtualServerQueryClientConnections)
            }
            "virtualserver_hostbutton_tooltip" => Some(Self::VirtualServerHostButtonTooltip),
            "virtualserver_hostbutton_url" => Some(Self::VirtualServerHostButtonURL),
            "virtualserver_hostbutton_gfx_url" => Some(Self::VirtualServerHostButtonGFXURL),
            "virtualserver_queryclientsonline" => Some(Self::VirtualServerQueryClientsOnline),
            "virtualserver_download_quota" => Some(Self::VirtualServerDownloadQuota),
            "virtualserver_upload_quota" => Some(Self::VirtualServerUploadQuota),
            "virtualserver_month_bytes_downloaded" => Some(Self::VirtualServerMonthBytesDownloaded),
            "virtualserver_month_bytes_uploaded" => Some(Self::VirtualServerMonthBytesUploaded),
            "virtualserver_total_bytes_downloaded" => Some(Self::VirtualServerTotalBytesDownloaded),
            "virtualserver_total_bytes_uploaded" => Some(Self::VirtualServerTotalBytesUploaded),
            "virtualserver_port" => Some(Self::VirtualServerPort),
            "virtualserver_autostart" => Some(Self::VirtualServerAutoStart),
            "virtualserver_machine_id" => Some(Self::VirtualServerMachineID),
            "virtualserver_needed_identity_security_level" => {
                Some(Self::VirtualServerNeededIdentitySecurityLevel)
            }
            "virtualserver_log_client" => Some(Self::VirtualServerLogClient),
            "virtualserver_log_query" => Some(Self::VirtualServerLogQuery),
            "virtualserver_log_channel" => Some(Self::VirtualServerLogChannel),
            "virtualserver_log_permissions" => Some(Self::VirtualServerLogPermissions),
            "virtualserver_log_server" => Some(Self::VirtualServerLogServer),
            "virtualserver_log_filetransfer" => Some(Self::VirtualServerLogFileTransfer),
            "virtualserver_min_client_version" => Some(Self::VirtualServerMinClientVersion),
            "virtualserver_name_phonetic" => Some(Self::VirtualServerNamePhonetic),
            "virtualserver_icon_id" => Some(Self::VirtualServerIconID),
            "virtualserver_reserved_slots" => Some(Self::VirtualServerReservedSlots),
            "virtualserver_total_packetloss_speech" => {
                Some(Self::VirtualServerTotalPacketLossSpeech)
            }
            "virtualserver_total_packetloss_keepalive" => {
                Some(Self::VirtualServerTotalPacketLossKeepAlive)
            }
            "virtualserver_total_packetloss_control" => {
                Some(Self::VirtualServerTotalPacketLossControl)
            }
            "virtualserver_total_packetloss_total" => Some(Self::VirtualServerTotalPacketLossTotal),
            "virtualserver_total_ping" => Some(Self::VirtualServerTotalPing),
            "virtualserver_ip" => Some(Self::VirtualServerIP),
            "virtualserver_weblist_enabled" => Some(Self::VirtualServerWebListEnabled),
            "virtualserver_ask_for_privilegekey" => Some(Self::VirtualServerAskForPrivilegeKey),
            "virtualserver_hostbanner_mode" => Some(Self::VirtualServerHostBannerMode),
            "virtualserver_channel_temp_delete_delay_default" => {
                Some(Self::VirtualServerChannelTempDeleteDelayDefault)
            }
            "virtualserver_min_android_version" => Some(Self::VirtualServerMinAndroidVersion),
            "virtualserver_min_ios_version" => Some(Self::VirtualServerMinIOSVersion),
            "virtualserver_nickname" => Some(Self::VirtualServerNickname),
            "virtualserver_antiflood_points_needed_plugin_block" => {
                Some(Self::VirtualServerAntiFloodPointsNeededPluginBlock)
            }
            "virtualserver_capability_extensions" => Some(Self::VirtualServerCapabilityExtensions),
            "virtualserver_file_storage_class" => Some(Self::VirtualServerFileStorageClass),
            "virtualserver_status" => Some(Self::VirtualServerStatus),
            "connection_filetransfer_bandwidth_sent" => {
                Some(Self::ConnectionFileTransferBandwidthSent)
            }
            "connection_filetransfer_bandwidth_received" => {
                Some(Self::ConnectionFileTransferBandwidthReceived)
            }
            "connection_filetransfer_bytes_sent_total" => {
                Some(Self::ConnectionFileTransferBytesSentTotal)
            }
            "connection_filetransfer_bytes_received_total" => {
                Some(Self::ConnectionFileTransferBytesReceivedTotal)
            }
            "connection_packets_sent_speech" => Some(Self::ConnectionPacketsSentSpeech),
            "connection_bytes_sent_speech" => Some(Self::ConnectionBytesSentSpeech),
            "connection_packets_received_speech" => Some(Self::ConnectionPacketsReceivedSpeech),
            "connection_bytes_received_speech" => Some(Self::ConnectionBytesReceivedSpeech),
            "connection_packets_sent_keepalive" => Some(Self::ConnectionPacketsSentKeepAlive),
            "connection_bytes_sent_keepalive" => Some(Self::ConnectionBytesSentKeepAlive),
            "connection_packets_received_keepalive" => {
                Some(Self::ConnectionPacketsReceivedKeepAlive)
            }
            "connection_bytes_received_keepalive" => Some(Self::ConnectionBytesReceivedKeepAlive),
            "connection_packets_sent_control" => Some(Self::ConnectionPacketsSentControl),
            "connection_bytes_sent_control" => Some(Self::ConnectionBytesSentControl),
            "connection_packets_received_control" => Some(Self::ConnectionPacketsReceivedControl),
            "connection_bytes_received_control" => Some(Self::ConnectionBytesReceivedControl),
            "connection_packets_sent_total" => Some(Self::ConnectionPacketsSentTotal),
            "connection_bytes_sent_total" => Some(Self::ConnectionBytesSentTotal),
            "connection_packets_received_total" => Some(Self::ConnectionPacketsReceivedTotal),
            "connection_bytes_received_total" => Some(Self::ConnectionBytesReceivedTotal),
            "connection_bandwidth_sent_last_second_total" => {
                Some(Self::ConnectionBandwidthSentLastSecondTotal)
            }
            "connection_bandwidth_sent_last_minute_total" => {
                Some(Self::ConnectionBandwidthSentLastMinuteTotal)
            }
            "connection_bandwidth_received_last_second_total" => {
                Some(Self::ConnectionBandwidthReceivedLastSecondTotal)
            }
            "connection_bandwidth_received_last_minute_total" => {
                Some(Self::ConnectionBandwidthReceivedLastMinuteTotal)
            }
            "virtualserver_address" => Some(Self::VirtualServerAddress),
            "virtualserver_administrative_domain" => Some(Self::VirtualServerAdministrativeDomain),
            "virtualserver_canonical_name" => Some(Self::VirtualServerCanonicalName),
            "virtualserver_homebase_storage_quota" => Some(Self::VirtualServerHomeBaseStorageQuota),
            "virtualserver_homebases" => Some(Self::VirtualServerHomeBases),
            "virtualserver_max_homebases" => Some(Self::VirtualServerMaxHomeBases),
            "virtualserver_mytsid_connect_only" => Some(Self::VirtualServerMyTSIDConnectOnly),
            "virtualserver_sfu_endpoint" => Some(Self::VirtualServerSFUEndpoint),
            "virtualserver_storage_quota" => Some(Self::VirtualServerStorageQuota),
            "virtualserver_version_sign" => Some(Self::VirtualServerVersionSign),
            "serverinstance_database_version" => Some(Self::ServerInstanceDatabaseVersion),
            "serverinstance_filetransfer_port" => Some(Self::ServerInstanceFileTransferPort),
            "serverinstance_max_download_total_bandwidth" => {
                Some(Self::ServerInstanceMaxDownloadTotalBandwidth)
            }
            "serverinstance_max_upload_total_bandwidth" => {
                Some(Self::ServerInstanceMaxUploadTotalBandwidth)
            }
            "serverinstance_guest_serverquery_group" => {
                Some(Self::ServerInstanceGuestServerQueryGroup)
            }
            "serverinstance_serverquery_flood_commands" => {
                Some(Self::ServerInstanceServerQueryFloodCommands)
            }
            "serverinstance_serverquery_flood_time" => {
                Some(Self::ServerInstanceServerQueryFloodTime)
            }
            "serverinstance_serverquery_ban_time" => Some(Self::ServerInstanceServerQueryBanTime),
            "serverinstance_template_serveradmin_group" => {
                Some(Self::ServerInstanceTemplateServerAdminGroup)
            }
            "serverinstance_template_serverdefault_group" => {
                Some(Self::ServerInstanceTemplateServerDefaultGroup)
            }
            "serverinstance_template_channeladmin_group" => {
                Some(Self::ServerInstanceTemplateChannelAdminGroup)
            }
            "serverinstance_template_channeldefault_group" => {
                Some(Self::ServerInstanceTemplateChannelDefaultGroup)
            }
            "serverinstance_permissions_version" => Some(Self::ServerInstancePermissionsVersion),
            "serverinstance_pending_connections_per_ip" => {
                Some(Self::ServerInstancePendingConnectionsPerIP)
            }
            "serverinstance_serverquery_max_connections_per_ip" => {
                Some(Self::ServerInstanceServerQueryMaxConnectionsPerIP)
            }
            "serverinstance_max_homebases" => Some(Self::ServerInstanceMaxHomeBases),
            "instance_uptime" => Some(Self::InstanceUptime),
            "host_timestamp_utc" => Some(Self::HostTimestampUTC),
            "virtualservers_running_total" => Some(Self::VirtualServersRunningTotal),
            "virtualservers_total_maxclients" => Some(Self::VirtualServersTotalMaxClients),
            "virtualservers_total_clients_online" => Some(Self::VirtualServersTotalClientsOnline),
            "virtualservers_total_channels_online" => Some(Self::VirtualServersTotalChannelsOnline),
            "virtualservers_total_homebases" => Some(Self::VirtualServersTotalHomeBases),
            "virtualservers_total_max_homebases" => Some(Self::VirtualServersTotalMaxHomeBases),
            "cid" => Some(Self::CID),
            "client_idle_time" => Some(Self::ClientIdleTime),
            "client_unique_identifier" => Some(Self::ClientUniqueIdentifier),
            "client_nickname" => Some(Self::ClientNickname),
            "client_version" => Some(Self::ClientVersion),
            "client_platform" => Some(Self::ClientPlatform),
            "client_input_muted" => Some(Self::ClientInputMuted),
            "client_output_muted" => Some(Self::ClientOutputMuted),
            "client_outputonly_muted" => Some(Self::ClientOutputOnlyMuted),
            "client_input_hardware" => Some(Self::ClientInputHardware),
            "client_output_hardware" => Some(Self::ClientOutputHardware),
            "client_default_channel" => Some(Self::ClientDefaultChannel),
            "client_meta_data" => Some(Self::ClientMetaData),
            "client_is_recording" => Some(Self::ClientIsRecording),
            "client_version_sign" => Some(Self::ClientVersionSign),
            "client_security_hash" => Some(Self::ClientSecurityHash),
            "client_is_streaming" => Some(Self::ClientIsStreaming),
            "client_login_name" => Some(Self::ClientLoginName),
            "client_database_id" => Some(Self::ClientDatabaseID),
            "client_channel_group_id" => Some(Self::ClientChannelGroupID),
            "client_servergroups" => Some(Self::ClientServerGroups),
            "client_created" => Some(Self::ClientCreated),
            "client_lastconnected" => Some(Self::ClientLastConnected),
            "client_totalconnections" => Some(Self::ClientTotalConnections),
            "client_away" => Some(Self::ClientAway),
            "client_away_message" => Some(Self::ClientAwayMessage),
            "client_type" => Some(Self::ClientType),
            "client_flag_avatar" => Some(Self::ClientFlagAvatar),
            "client_talk_power" => Some(Self::ClientTalkPower),
            "client_talk_request" => Some(Self::ClientTalkRequest),
            "client_talk_request_msg" => Some(Self::ClientTalkRequestMsg),
            "client_description" => Some(Self::ClientDescription),
            "client_is_talker" => Some(Self::ClientIsTalker),
            "client_month_bytes_uploaded" => Some(Self::ClientMonthBytesUploaded),
            "client_month_bytes_downloaded" => Some(Self::ClientMonthBytesDownloaded),
            "client_total_bytes_uploaded" => Some(Self::ClientTotalBytesUploaded),
            "client_total_bytes_downloaded" => Some(Self::ClientTotalBytesDownloaded),
            "client_is_priority_speaker" => Some(Self::ClientIsPrioritySpeaker),
            "client_unread_messages" => Some(Self::ClientUnreadMessages),
            "client_nickname_phonetic" => Some(Self::ClientNicknamePhonetic),
            "client_needed_serverquery_view_power" => Some(Self::ClientNeededServerQueryViewPower),
            "client_default_token" => Some(Self::ClientDefaultToken),
            "client_icon_id" => Some(Self::ClientIconID),
            "client_is_channel_commander" => Some(Self::ClientIsChannelCommander),
            "client_country" => Some(Self::ClientCountry),
            "client_channel_group_inherited_channel_id" => {
                Some(Self::ClientChannelGroupInheritedChannelID)
            }
            "client_badges" => Some(Self::ClientBadges),
            "client_myteamspeak_id" => Some(Self::ClientMyTeamSpeakID),
            "client_integrations" => Some(Self::ClientIntegrations),
            "client_myteamspeak_avatar" => Some(Self::ClientMyTeamSpeakAvatar),
            "client_signed_badges" => Some(Self::ClientSignedBadges),
            "client_user_tag" => Some(Self::ClientUserTag),
            "client_public_key_raw" => Some(Self::ClientPublicKeyRaw),
            "client_base64HashClientUID" => Some(Self::ClientBase64HashClientUID),
            "connection_connected_time" => Some(Self::ConnectionConnectedTime),
            "connection_client_ip" => Some(Self::ConnectionClientIP),
            _ => None,
        }
    }
}

impl fmt::Display for PropertyName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for PropertyName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<PropertyName> for &'static str {
    fn from(v: PropertyName) -> Self {
        v.as_str()
    }
}

impl From<PropertyName> for String {
    fn from(v: PropertyName) -> Self {
        v.as_str().to_string()
    }
}

impl PartialEq<&str> for PropertyName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<str> for PropertyName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}
