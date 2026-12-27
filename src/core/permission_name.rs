//! Known TeamSpeak permission names — mirrors `teamspeak-js/src/core/permission-name.ts`.

use std::fmt;

/// Known TeamSpeak permission names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[non_exhaustive]
pub enum PermissionName {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_help_view")
    )]
    ServerInstanceHelpView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_info_view")
    )]
    ServerInstanceInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_virtualserver_list")
    )]
    ServerInstanceVirtualServerList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_binding_list")
    )]
    ServerInstanceBindingList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_permission_list")
    )]
    ServerInstancePermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_permission_find")
    )]
    ServerInstancePermissionFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_create")
    )]
    VirtualServerCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_delete")
    )]
    VirtualServerDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_start_any")
    )]
    VirtualServerStartAny,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_stop_any")
    )]
    VirtualServerStopAny,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_change_machine_id")
    )]
    VirtualServerChangeMachineID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_change_template")
    )]
    VirtualServerChangeTemplate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverquery_login")
    )]
    ServerQueryLogin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverquery_login_create")
    )]
    ServerQueryLoginCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverquery_login_delete")
    )]
    ServerQueryLoginDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverquery_login_list")
    )]
    ServerQueryLoginList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_textmessage_send")
    )]
    ServerInstanceTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_log_view")
    )]
    ServerInstanceLogView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_log_add")
    )]
    ServerInstanceLogAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_stop")
    )]
    ServerInstanceStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_licensesign_message")
    )]
    ServerInstanceLicenseSignMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_modify_settings")
    )]
    ServerInstanceModifySettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_modify_querygroup")
    )]
    ServerInstanceModifyQueryGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_serverinstance_modify_templates")
    )]
    ServerInstanceModifyTemplates,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_select")
    )]
    VirtualServerSelect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_info_view")
    )]
    VirtualServerInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_connectioninfo_view")
    )]
    VirtualServerConnectionInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channel_list")
    )]
    VirtualServerChannelList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channel_search")
    )]
    VirtualServerChannelSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_list")
    )]
    VirtualServerClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_search")
    )]
    VirtualServerClientSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_dblist")
    )]
    VirtualServerClientDBList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_dbsearch")
    )]
    VirtualServerClientDBSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_dbinfo")
    )]
    VirtualServerClientDBInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_permission_find")
    )]
    VirtualServerPermissionFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_custom_search")
    )]
    VirtualServerCustomSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_start")
    )]
    VirtualServerStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_stop")
    )]
    VirtualServerStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_token_list")
    )]
    VirtualServerTokenList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_token_add")
    )]
    VirtualServerTokenAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_token_use")
    )]
    VirtualServerTokenUse,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_token_delete")
    )]
    VirtualServerTokenDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_apikey_add")
    )]
    VirtualServerAPIKeyAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_apikey_manage")
    )]
    VirtualServerAPIKeyManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_log_view")
    )]
    VirtualServerLogView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_log_add")
    )]
    VirtualServerLogAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_join_ignore_password")
    )]
    VirtualServerJoinIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_notify_register")
    )]
    VirtualServerNotifyRegister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_notify_unregister")
    )]
    VirtualServerNotifyUnregister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_snapshot_create")
    )]
    VirtualServerSnapshotCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_snapshot_deploy")
    )]
    VirtualServerSnapshotDeploy,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_permission_reset")
    )]
    VirtualServerPermissionReset,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_canonical_name_manage")
    )]
    VirtualServerCanonicalNameManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_name")
    )]
    VirtualServerModifyName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_welcomemessage")
    )]
    VirtualServerModifyWelcomeMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_maxclients")
    )]
    VirtualServerModifyMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_reserved_slots")
    )]
    VirtualServerModifyReservedSlots,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_password")
    )]
    VirtualServerModifyPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_default_servergroup")
    )]
    VirtualServerModifyDefaultServerGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_default_channelgroup")
    )]
    VirtualServerModifyDefaultChannelGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_default_channeladmingroup")
    )]
    VirtualServerModifyDefaultChannelAdminGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_channel_forced_silence")
    )]
    VirtualServerModifyChannelForcedSilence,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_complain")
    )]
    VirtualServerModifyComplain,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_antiflood")
    )]
    VirtualServerModifyAntiflood,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_ft_settings")
    )]
    VirtualServerModifyFTSettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_ft_quotas")
    )]
    VirtualServerModifyFTQuotas,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_hostmessage")
    )]
    VirtualServerModifyHostMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_hostbanner")
    )]
    VirtualServerModifyHostBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_hostbutton")
    )]
    VirtualServerModifyHostButton,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_port")
    )]
    VirtualServerModifyPort,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_autostart")
    )]
    VirtualServerModifyAutoStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_needed_identity_security_level")
    )]
    VirtualServerModifyNeededIdentitySecurityLevel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_priority_speaker_dimm_modificator")
    )]
    VirtualServerModifyPrioritySpeakerDimmModificator,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_log_settings")
    )]
    VirtualServerModifyLogSettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_min_client_version")
    )]
    VirtualServerModifyMinClientVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_icon_id")
    )]
    VirtualServerModifyIconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_weblist")
    )]
    VirtualServerModifyWebList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_codec_encryption_mode")
    )]
    VirtualServerModifyCodecEncryptionMode,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_temporary_passwords")
    )]
    VirtualServerModifyTemporaryPasswords,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_temporary_passwords_own")
    )]
    VirtualServerModifyTemporaryPasswordsOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_channel_temp_delete_delay_default")
    )]
    VirtualServerModifyChannelTempDeleteDelayDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_nickname")
    )]
    VirtualServerModifyNickname,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_integrations")
    )]
    VirtualServerModifyIntegrations,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_modify_mytsid_connect")
    )]
    VirtualServerModifyMyTSIDConnect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_min_depth")
    )]
    ChannelMinDepth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_max_depth")
    )]
    ChannelMaxDepth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_group_inheritance_end")
    )]
    ChannelGroupInheritanceEnd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_permission_modify_power")
    )]
    ChannelPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_permission_modify_power")
    )]
    ChannelNeededPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_info_view")
    )]
    ChannelInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_child")
    )]
    ChannelCreateChild,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_permanent")
    )]
    ChannelCreatePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_semi_permanent")
    )]
    ChannelCreateSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_temporary")
    )]
    ChannelCreateTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_topic")
    )]
    ChannelCreateWithTopic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_description")
    )]
    ChannelCreateWithDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_password")
    )]
    ChannelCreateWithPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_banner")
    )]
    ChannelCreateWithBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_modify_with_codec_opusvoice")
    )]
    ChannelCreateModifyWithCodecOpusVoice,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_modify_with_codec_opusmusic")
    )]
    ChannelCreateModifyWithCodecOpusMusic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_create_modify_with_codec_maxquality")
    )]
    ChannelCreateModifyWithCodecMaxQuality,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_create_modify_with_codec_latency_factor_min")
    )]
    ChannelCreateModifyWithCodecLatencyFactorMin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_maxclients")
    )]
    ChannelCreateWithMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_maxfamilyclients")
    )]
    ChannelCreateWithMaxFamilyClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_sortorder")
    )]
    ChannelCreateWithSortOrder,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_default")
    )]
    ChannelCreateWithDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_with_needed_talk_power")
    )]
    ChannelCreateWithNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_create_modify_with_force_password")
    )]
    ChannelCreateModifyWithForcePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_create_modify_with_temp_delete_delay")
    )]
    ChannelCreateModifyWithTempDeleteDelay,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_parent")
    )]
    ChannelModifyParent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_make_default")
    )]
    ChannelModifyMakeDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_make_permanent")
    )]
    ChannelModifyMakePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_make_semi_permanent")
    )]
    ChannelModifyMakeSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_make_temporary")
    )]
    ChannelModifyMakeTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_name")
    )]
    ChannelModifyName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_topic")
    )]
    ChannelModifyTopic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_description")
    )]
    ChannelModifyDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_password")
    )]
    ChannelModifyPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_banner")
    )]
    ChannelModifyBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_codec")
    )]
    ChannelModifyCodec,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_codec_quality")
    )]
    ChannelModifyCodecQuality,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_codec_latency_factor")
    )]
    ChannelModifyCodecLatencyFactor,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_maxclients")
    )]
    ChannelModifyMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_maxfamilyclients")
    )]
    ChannelModifyMaxFamilyClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_sortorder")
    )]
    ChannelModifySortOrder,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_needed_talk_power")
    )]
    ChannelModifyNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_modify_power")
    )]
    ChannelModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_modify_power")
    )]
    ChannelNeededModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_make_codec_encrypted")
    )]
    ChannelModifyMakeCodecEncrypted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_temp_delete_delay")
    )]
    ChannelModifyTempDeleteDelay,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_modify_ft_quotas")
    )]
    ChannelModifyFTQuotas,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_delete_permanent")
    )]
    ChannelDeletePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_delete_semi_permanent")
    )]
    ChannelDeleteSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_delete_temporary")
    )]
    ChannelDeleteTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_delete_flag_force")
    )]
    ChannelDeleteFlagForce,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_delete_power")
    )]
    ChannelDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_delete_power")
    )]
    ChannelNeededDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_join_permanent")
    )]
    ChannelJoinPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_join_semi_permanent")
    )]
    ChannelJoinSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_join_temporary")
    )]
    ChannelJoinTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_join_ignore_password")
    )]
    ChannelJoinIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_join_ignore_maxclients")
    )]
    ChannelJoinIgnoreMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_join_power")
    )]
    ChannelJoinPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_join_power")
    )]
    ChannelNeededJoinPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_subscribe_power")
    )]
    ChannelSubscribePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_subscribe_power")
    )]
    ChannelNeededSubscribePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_description_view_power")
    )]
    ChannelDescriptionViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_channel_needed_description_view_power")
    )]
    ChannelNeededDescriptionViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_icon_id")
    )]
    IconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_max_icon_filesize")
    )]
    MaxIconFileSize,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_icon_manage")
    )]
    IconManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_group_is_permanent")
    )]
    GroupIsPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_auto_update_type")
    )]
    GroupAutoUpdateType,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_auto_update_max_value")
    )]
    GroupAutoUpdateMaxValue,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_sort_id")
    )]
    GroupSortID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_show_name_in_tree")
    )]
    GroupShowNameInTree,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_servergroup_list")
    )]
    VirtualServerServerGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_servergroup_permission_list")
    )]
    VirtualServerServerGroupPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_servergroup_client_list")
    )]
    VirtualServerServerGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelgroup_list")
    )]
    VirtualServerChannelGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelgroup_permission_list")
    )]
    VirtualServerChannelGroupPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelgroup_client_list")
    )]
    VirtualServerChannelGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_client_permission_list")
    )]
    VirtualServerClientPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channel_permission_list")
    )]
    VirtualServerChannelPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelclient_permission_list")
    )]
    VirtualServerChannelClientPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_servergroup_create")
    )]
    VirtualServerServerGroupCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelgroup_create")
    )]
    VirtualServerChannelGroupCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_modify_power")
    )]
    GroupModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_needed_modify_power")
    )]
    GroupNeededModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_member_add_power")
    )]
    GroupMemberAddPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_needed_member_add_power")
    )]
    GroupNeededMemberAddPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_member_remove_power")
    )]
    GroupMemberRemovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_group_needed_member_remove_power")
    )]
    GroupNeededMemberRemovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_permission_modify_power")
    )]
    PermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_permission_modify_power_ignore")
    )]
    PermissionModifyPowerIgnore,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_servergroup_delete")
    )]
    VirtualServerServerGroupDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_virtualserver_channelgroup_delete")
    )]
    VirtualServerChannelGroupDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_permission_modify_power")
    )]
    ClientPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_permission_modify_power")
    )]
    ClientNeededPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_max_clones_uid")
    )]
    ClientMaxClonesUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_max_idletime")
    )]
    ClientMaxIdleTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_max_avatar_filesize")
    )]
    ClientMaxAvatarFileSize,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_max_channel_subscriptions")
    )]
    ClientMaxChannelSubscriptions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_is_priority_speaker")
    )]
    ClientIsPrioritySpeaker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_skip_channelgroup_permissions")
    )]
    ClientSkipChannelGroupPermissions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_force_push_to_talk")
    )]
    ClientForcePushToTalk,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ignore_bans")
    )]
    ClientIgnoreBans,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ignore_antiflood")
    )]
    ClientIgnoreAntiflood,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_use_reserved_slot")
    )]
    ClientUseReservedSlot,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_use_channel_commander")
    )]
    ClientUseChannelCommander,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_request_talker")
    )]
    ClientRequestTalker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_avatar_delete_other")
    )]
    ClientAvatarDeleteOther,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_is_sticky")
    )]
    ClientIsSticky,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ignore_sticky")
    )]
    ClientIgnoreSticky,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_info_view")
    )]
    ClientInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_permissionoverview_view")
    )]
    ClientPermissionOverviewView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_permissionoverview_own")
    )]
    ClientPermissionOverviewOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_remoteaddress_view")
    )]
    ClientRemoteAddressView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_serverquery_view_power")
    )]
    ClientServerQueryViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_serverquery_view_power")
    )]
    ClientNeededServerQueryViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_custom_info_view")
    )]
    ClientCustomInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_kick_from_server_power")
    )]
    ClientKickFromServerPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_kick_from_server_power")
    )]
    ClientNeededKickFromServerPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_kick_from_channel_power")
    )]
    ClientKickFromChannelPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_kick_from_channel_power")
    )]
    ClientNeededKickFromChannelPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_ban_power")
    )]
    ClientBanPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_ban_power")
    )]
    ClientNeededBanPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_move_power")
    )]
    ClientMovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_move_power")
    )]
    ClientNeededMovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_complain_power")
    )]
    ClientComplainPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_complain_power")
    )]
    ClientNeededComplainPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_complain_list")
    )]
    ClientComplainList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_complain_delete_own")
    )]
    ClientComplainDeleteOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_complain_delete")
    )]
    ClientComplainDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ban_list")
    )]
    ClientBanList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ban_create")
    )]
    ClientBanCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ban_delete_own")
    )]
    ClientBanDeleteOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_ban_delete")
    )]
    ClientBanDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_ban_max_bantime")
    )]
    ClientBanMaxBanTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_channel_textmessage_delete")
    )]
    ChannelTextMessageDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_private_textmessage_power")
    )]
    ClientPrivateTextMessagePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_private_textmessage_power")
    )]
    ClientNeededPrivateTextMessagePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_server_textmessage_send")
    )]
    ClientServerTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_channel_textmessage_send")
    )]
    ClientChannelTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_offline_textmessage_send")
    )]
    ClientOfflineTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_talk_power")
    )]
    ClientTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_talk_power")
    )]
    ClientNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_poke_power")
    )]
    ClientPokePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_poke_power")
    )]
    ClientNeededPokePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_set_flag_talker")
    )]
    ClientSetFlagTalker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_whisper_power")
    )]
    ClientWhisperPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_client_needed_whisper_power")
    )]
    ClientNeededWhisperPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_modify_description")
    )]
    ClientModifyDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_modify_own_description")
    )]
    ClientModifyOwnDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_modify_dbproperties")
    )]
    ClientModifyDBProperties,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_delete_dbproperties")
    )]
    ClientDeleteDBProperties,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_client_create_modify_serverquery_login")
    )]
    ClientCreateModifyServerQueryLogin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_ft_ignore_password")
    )]
    FTIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "b_ft_transfer_list")
    )]
    FTTransferList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_file_upload_power")
    )]
    FTFileUploadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_file_upload_power")
    )]
    FTNeededFileUploadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_file_download_power")
    )]
    FTFileDownloadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_file_download_power")
    )]
    FTNeededFileDownloadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_file_delete_power")
    )]
    FTFileDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_file_delete_power")
    )]
    FTNeededFileDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_file_rename_power")
    )]
    FTFileRenamePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_file_rename_power")
    )]
    FTNeededFileRenamePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_file_browse_power")
    )]
    FTFileBrowsePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_file_browse_power")
    )]
    FTNeededFileBrowsePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_directory_create_power")
    )]
    FTDirectoryCreatePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_needed_directory_create_power")
    )]
    FTNeededDirectoryCreatePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_quota_mb_download_per_client")
    )]
    FTQuotaMBDownloadPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_quota_mb_upload_per_client")
    )]
    FTQuotaMBUploadPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_storage_mb_per_client")
    )]
    FTStorageMBPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_ft_max_file_size_mb")
    )]
    FTMaxFileSizeMB,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_help_view")
    )]
    NeededModifyPowerServerInstanceHelpView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_info_view")
    )]
    NeededModifyPowerServerInstanceInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_virtualserver_list")
    )]
    NeededModifyPowerServerInstanceVirtualServerList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_binding_list")
    )]
    NeededModifyPowerServerInstanceBindingList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_permission_list")
    )]
    NeededModifyPowerServerInstancePermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_permission_find")
    )]
    NeededModifyPowerServerInstancePermissionFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_create")
    )]
    NeededModifyPowerVirtualServerCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_delete")
    )]
    NeededModifyPowerVirtualServerDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_start_any")
    )]
    NeededModifyPowerVirtualServerStartAny,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_stop_any")
    )]
    NeededModifyPowerVirtualServerStopAny,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_change_machine_id")
    )]
    NeededModifyPowerVirtualServerChangeMachineID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_change_template")
    )]
    NeededModifyPowerVirtualServerChangeTemplate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverquery_login")
    )]
    NeededModifyPowerServerQueryLogin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverquery_login_create")
    )]
    NeededModifyPowerServerQueryLoginCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverquery_login_delete")
    )]
    NeededModifyPowerServerQueryLoginDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverquery_login_list")
    )]
    NeededModifyPowerServerQueryLoginList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_textmessage_send")
    )]
    NeededModifyPowerServerInstanceTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_log_view")
    )]
    NeededModifyPowerServerInstanceLogView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_log_add")
    )]
    NeededModifyPowerServerInstanceLogAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_stop")
    )]
    NeededModifyPowerServerInstanceStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_licensesign_message")
    )]
    NeededModifyPowerServerInstanceLicenseSignMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_modify_settings")
    )]
    NeededModifyPowerServerInstanceModifySettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_modify_querygroup")
    )]
    NeededModifyPowerServerInstanceModifyQueryGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_serverinstance_modify_templates")
    )]
    NeededModifyPowerServerInstanceModifyTemplates,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_select")
    )]
    NeededModifyPowerVirtualServerSelect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_info_view")
    )]
    NeededModifyPowerVirtualServerInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_connectioninfo_view")
    )]
    NeededModifyPowerVirtualServerConnectionInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channel_list")
    )]
    NeededModifyPowerVirtualServerChannelList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channel_search")
    )]
    NeededModifyPowerVirtualServerChannelSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_list")
    )]
    NeededModifyPowerVirtualServerClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_search")
    )]
    NeededModifyPowerVirtualServerClientSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_dblist")
    )]
    NeededModifyPowerVirtualServerClientDBList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_dbsearch")
    )]
    NeededModifyPowerVirtualServerClientDBSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_dbinfo")
    )]
    NeededModifyPowerVirtualServerClientDBInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_permission_find")
    )]
    NeededModifyPowerVirtualServerPermissionFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_custom_search")
    )]
    NeededModifyPowerVirtualServerCustomSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_start")
    )]
    NeededModifyPowerVirtualServerStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_stop")
    )]
    NeededModifyPowerVirtualServerStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_token_list")
    )]
    NeededModifyPowerVirtualServerTokenList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_token_add")
    )]
    NeededModifyPowerVirtualServerTokenAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_token_use")
    )]
    NeededModifyPowerVirtualServerTokenUse,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_token_delete")
    )]
    NeededModifyPowerVirtualServerTokenDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_apikey_add")
    )]
    NeededModifyPowerVirtualServerAPIKeyAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_apikey_manage")
    )]
    NeededModifyPowerVirtualServerAPIKeyManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_log_view")
    )]
    NeededModifyPowerVirtualServerLogView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_log_add")
    )]
    NeededModifyPowerVirtualServerLogAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_join_ignore_password")
    )]
    NeededModifyPowerVirtualServerJoinIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_notify_register")
    )]
    NeededModifyPowerVirtualServerNotifyRegister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_notify_unregister")
    )]
    NeededModifyPowerVirtualServerNotifyUnregister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_snapshot_create")
    )]
    NeededModifyPowerVirtualServerSnapshotCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_snapshot_deploy")
    )]
    NeededModifyPowerVirtualServerSnapshotDeploy,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_permission_reset")
    )]
    NeededModifyPowerVirtualServerPermissionReset,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_canonical_name_manage")
    )]
    NeededModifyPowerVirtualServerCanonicalNameManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_name")
    )]
    NeededModifyPowerVirtualServerModifyName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_welcomemessage")
    )]
    NeededModifyPowerVirtualServerModifyWelcomeMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_maxclients")
    )]
    NeededModifyPowerVirtualServerModifyMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_reserved_slots")
    )]
    NeededModifyPowerVirtualServerModifyReservedSlots,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_password")
    )]
    NeededModifyPowerVirtualServerModifyPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_default_servergroup")
    )]
    NeededModifyPowerVirtualServerModifyDefaultServerGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_default_channelgroup")
    )]
    NeededModifyPowerVirtualServerModifyDefaultChannelGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_default_channeladmingroup")
    )]
    NeededModifyPowerVirtualServerModifyDefaultChannelAdminGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_channel_forced_silence")
    )]
    NeededModifyPowerVirtualServerModifyChannelForcedSilence,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_complain")
    )]
    NeededModifyPowerVirtualServerModifyComplain,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_antiflood")
    )]
    NeededModifyPowerVirtualServerModifyAntiflood,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_ft_settings")
    )]
    NeededModifyPowerVirtualServerModifyFTSettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_ft_quotas")
    )]
    NeededModifyPowerVirtualServerModifyFTQuotas,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_hostmessage")
    )]
    NeededModifyPowerVirtualServerModifyHostMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_hostbanner")
    )]
    NeededModifyPowerVirtualServerModifyHostBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_hostbutton")
    )]
    NeededModifyPowerVirtualServerModifyHostButton,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_port")
    )]
    NeededModifyPowerVirtualServerModifyPort,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_autostart")
    )]
    NeededModifyPowerVirtualServerModifyAutoStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(
            rename = "i_needed_modify_power_virtualserver_modify_needed_identity_security_level"
        )
    )]
    NeededModifyPowerVirtualServerModifyNeededIdentitySecurityLevel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(
            rename = "i_needed_modify_power_virtualserver_modify_priority_speaker_dimm_modificator"
        )
    )]
    NeededModifyPowerVirtualServerModifyPrioritySpeakerDimmModificator,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_log_settings")
    )]
    NeededModifyPowerVirtualServerModifyLogSettings,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_min_client_version")
    )]
    NeededModifyPowerVirtualServerModifyMinClientVersion,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_icon_id")
    )]
    NeededModifyPowerVirtualServerModifyIconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_weblist")
    )]
    NeededModifyPowerVirtualServerModifyWebList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_codec_encryption_mode")
    )]
    NeededModifyPowerVirtualServerModifyCodecEncryptionMode,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_temporary_passwords")
    )]
    NeededModifyPowerVirtualServerModifyTemporaryPasswords,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_temporary_passwords_own")
    )]
    NeededModifyPowerVirtualServerModifyTemporaryPasswordsOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(
            rename = "i_needed_modify_power_virtualserver_modify_channel_temp_delete_delay_default"
        )
    )]
    NeededModifyPowerVirtualServerModifyChannelTempDeleteDelayDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_nickname")
    )]
    NeededModifyPowerVirtualServerModifyNickname,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_integrations")
    )]
    NeededModifyPowerVirtualServerModifyIntegrations,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_modify_mytsid_connect")
    )]
    NeededModifyPowerVirtualServerModifyMyTSIDConnect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_min_depth")
    )]
    NeededModifyPowerChannelMinDepth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_max_depth")
    )]
    NeededModifyPowerChannelMaxDepth,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_group_inheritance_end")
    )]
    NeededModifyPowerChannelGroupInheritanceEnd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_permission_modify_power")
    )]
    NeededModifyPowerChannelPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_permission_modify_power")
    )]
    NeededModifyPowerChannelNeededPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_info_view")
    )]
    NeededModifyPowerChannelInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_child")
    )]
    NeededModifyPowerChannelCreateChild,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_permanent")
    )]
    NeededModifyPowerChannelCreatePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_semi_permanent")
    )]
    NeededModifyPowerChannelCreateSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_temporary")
    )]
    NeededModifyPowerChannelCreateTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_topic")
    )]
    NeededModifyPowerChannelCreateWithTopic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_description")
    )]
    NeededModifyPowerChannelCreateWithDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_password")
    )]
    NeededModifyPowerChannelCreateWithPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_banner")
    )]
    NeededModifyPowerChannelCreateWithBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_modify_with_codec_opusvoice")
    )]
    NeededModifyPowerChannelCreateModifyWithCodecOpusVoice,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_modify_with_codec_opusmusic")
    )]
    NeededModifyPowerChannelCreateModifyWithCodecOpusMusic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_modify_with_codec_maxquality")
    )]
    NeededModifyPowerChannelCreateModifyWithCodecMaxQuality,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(
            rename = "i_needed_modify_power_channel_create_modify_with_codec_latency_factor_min"
        )
    )]
    NeededModifyPowerChannelCreateModifyWithCodecLatencyFactorMin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_maxclients")
    )]
    NeededModifyPowerChannelCreateWithMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_maxfamilyclients")
    )]
    NeededModifyPowerChannelCreateWithMaxFamilyClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_sortorder")
    )]
    NeededModifyPowerChannelCreateWithSortOrder,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_default")
    )]
    NeededModifyPowerChannelCreateWithDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_with_needed_talk_power")
    )]
    NeededModifyPowerChannelCreateWithNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_modify_with_force_password")
    )]
    NeededModifyPowerChannelCreateModifyWithForcePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_create_modify_with_temp_delete_delay")
    )]
    NeededModifyPowerChannelCreateModifyWithTempDeleteDelay,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_parent")
    )]
    NeededModifyPowerChannelModifyParent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_make_default")
    )]
    NeededModifyPowerChannelModifyMakeDefault,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_make_permanent")
    )]
    NeededModifyPowerChannelModifyMakePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_make_semi_permanent")
    )]
    NeededModifyPowerChannelModifyMakeSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_make_temporary")
    )]
    NeededModifyPowerChannelModifyMakeTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_name")
    )]
    NeededModifyPowerChannelModifyName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_topic")
    )]
    NeededModifyPowerChannelModifyTopic,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_description")
    )]
    NeededModifyPowerChannelModifyDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_password")
    )]
    NeededModifyPowerChannelModifyPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_banner")
    )]
    NeededModifyPowerChannelModifyBanner,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_codec")
    )]
    NeededModifyPowerChannelModifyCodec,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_codec_quality")
    )]
    NeededModifyPowerChannelModifyCodecQuality,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_codec_latency_factor")
    )]
    NeededModifyPowerChannelModifyCodecLatencyFactor,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_maxclients")
    )]
    NeededModifyPowerChannelModifyMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_maxfamilyclients")
    )]
    NeededModifyPowerChannelModifyMaxFamilyClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_sortorder")
    )]
    NeededModifyPowerChannelModifySortOrder,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_needed_talk_power")
    )]
    NeededModifyPowerChannelModifyNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_power")
    )]
    NeededModifyPowerChannelModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_modify_power")
    )]
    NeededModifyPowerChannelNeededModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_make_codec_encrypted")
    )]
    NeededModifyPowerChannelModifyMakeCodecEncrypted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_temp_delete_delay")
    )]
    NeededModifyPowerChannelModifyTempDeleteDelay,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_modify_ft_quotas")
    )]
    NeededModifyPowerChannelModifyFTQuotas,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_delete_permanent")
    )]
    NeededModifyPowerChannelDeletePermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_delete_semi_permanent")
    )]
    NeededModifyPowerChannelDeleteSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_delete_temporary")
    )]
    NeededModifyPowerChannelDeleteTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_delete_flag_force")
    )]
    NeededModifyPowerChannelDeleteFlagForce,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_delete_power")
    )]
    NeededModifyPowerChannelDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_delete_power")
    )]
    NeededModifyPowerChannelNeededDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_permanent")
    )]
    NeededModifyPowerChannelJoinPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_semi_permanent")
    )]
    NeededModifyPowerChannelJoinSemiPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_temporary")
    )]
    NeededModifyPowerChannelJoinTemporary,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_ignore_password")
    )]
    NeededModifyPowerChannelJoinIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_ignore_maxclients")
    )]
    NeededModifyPowerChannelJoinIgnoreMaxClients,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_join_power")
    )]
    NeededModifyPowerChannelJoinPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_join_power")
    )]
    NeededModifyPowerChannelNeededJoinPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_subscribe_power")
    )]
    NeededModifyPowerChannelSubscribePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_subscribe_power")
    )]
    NeededModifyPowerChannelNeededSubscribePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_description_view_power")
    )]
    NeededModifyPowerChannelDescriptionViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_needed_description_view_power")
    )]
    NeededModifyPowerChannelNeededDescriptionViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_icon_id")
    )]
    NeededModifyPowerIconID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_max_icon_filesize")
    )]
    NeededModifyPowerMaxIconFileSize,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_icon_manage")
    )]
    NeededModifyPowerIconManage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_is_permanent")
    )]
    NeededModifyPowerGroupIsPermanent,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_auto_update_type")
    )]
    NeededModifyPowerGroupAutoUpdateType,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_auto_update_max_value")
    )]
    NeededModifyPowerGroupAutoUpdateMaxValue,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_sort_id")
    )]
    NeededModifyPowerGroupSortID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_show_name_in_tree")
    )]
    NeededModifyPowerGroupShowNameInTree,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_servergroup_list")
    )]
    NeededModifyPowerVirtualServerServerGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_servergroup_permission_list")
    )]
    NeededModifyPowerVirtualServerServerGroupPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_servergroup_client_list")
    )]
    NeededModifyPowerVirtualServerServerGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelgroup_list")
    )]
    NeededModifyPowerVirtualServerChannelGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelgroup_permission_list")
    )]
    NeededModifyPowerVirtualServerChannelGroupPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelgroup_client_list")
    )]
    NeededModifyPowerVirtualServerChannelGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_client_permission_list")
    )]
    NeededModifyPowerVirtualServerClientPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channel_permission_list")
    )]
    NeededModifyPowerVirtualServerChannelPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelclient_permission_list")
    )]
    NeededModifyPowerVirtualServerChannelClientPermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_servergroup_create")
    )]
    NeededModifyPowerVirtualServerServerGroupCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelgroup_create")
    )]
    NeededModifyPowerVirtualServerChannelGroupCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_modify_power")
    )]
    NeededModifyPowerGroupModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_needed_modify_power")
    )]
    NeededModifyPowerGroupNeededModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_member_add_power")
    )]
    NeededModifyPowerGroupMemberAddPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_needed_member_add_power")
    )]
    NeededModifyPowerGroupNeededMemberAddPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_member_remove_power")
    )]
    NeededModifyPowerGroupMemberRemovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_group_needed_member_remove_power")
    )]
    NeededModifyPowerGroupNeededMemberRemovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_permission_modify_power")
    )]
    NeededModifyPowerPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_permission_modify_power_ignore")
    )]
    NeededModifyPowerPermissionModifyPowerIgnore,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_servergroup_delete")
    )]
    NeededModifyPowerVirtualServerServerGroupDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_virtualserver_channelgroup_delete")
    )]
    NeededModifyPowerVirtualServerChannelGroupDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_permission_modify_power")
    )]
    NeededModifyPowerClientPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_permission_modify_power")
    )]
    NeededModifyPowerClientNeededPermissionModifyPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_max_clones_uid")
    )]
    NeededModifyPowerClientMaxClonesUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_max_idletime")
    )]
    NeededModifyPowerClientMaxIdleTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_max_avatar_filesize")
    )]
    NeededModifyPowerClientMaxAvatarFileSize,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_max_channel_subscriptions")
    )]
    NeededModifyPowerClientMaxChannelSubscriptions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_is_priority_speaker")
    )]
    NeededModifyPowerClientIsPrioritySpeaker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_skip_channelgroup_permissions")
    )]
    NeededModifyPowerClientSkipChannelGroupPermissions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_force_push_to_talk")
    )]
    NeededModifyPowerClientForcePushToTalk,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ignore_bans")
    )]
    NeededModifyPowerClientIgnoreBans,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ignore_antiflood")
    )]
    NeededModifyPowerClientIgnoreAntiflood,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_use_reserved_slot")
    )]
    NeededModifyPowerClientUseReservedSlot,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_use_channel_commander")
    )]
    NeededModifyPowerClientUseChannelCommander,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_request_talker")
    )]
    NeededModifyPowerClientRequestTalker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_avatar_delete_other")
    )]
    NeededModifyPowerClientAvatarDeleteOther,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_is_sticky")
    )]
    NeededModifyPowerClientIsSticky,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ignore_sticky")
    )]
    NeededModifyPowerClientIgnoreSticky,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_info_view")
    )]
    NeededModifyPowerClientInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_permissionoverview_view")
    )]
    NeededModifyPowerClientPermissionOverviewView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_permissionoverview_own")
    )]
    NeededModifyPowerClientPermissionOverviewOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_remoteaddress_view")
    )]
    NeededModifyPowerClientRemoteAddressView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_serverquery_view_power")
    )]
    NeededModifyPowerClientServerQueryViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_serverquery_view_power")
    )]
    NeededModifyPowerClientNeededServerQueryViewPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_custom_info_view")
    )]
    NeededModifyPowerClientCustomInfoView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_kick_from_server_power")
    )]
    NeededModifyPowerClientKickFromServerPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_kick_from_server_power")
    )]
    NeededModifyPowerClientNeededKickFromServerPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_kick_from_channel_power")
    )]
    NeededModifyPowerClientKickFromChannelPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_kick_from_channel_power")
    )]
    NeededModifyPowerClientNeededKickFromChannelPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_power")
    )]
    NeededModifyPowerClientBanPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_ban_power")
    )]
    NeededModifyPowerClientNeededBanPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_move_power")
    )]
    NeededModifyPowerClientMovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_move_power")
    )]
    NeededModifyPowerClientNeededMovePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_complain_power")
    )]
    NeededModifyPowerClientComplainPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_complain_power")
    )]
    NeededModifyPowerClientNeededComplainPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_complain_list")
    )]
    NeededModifyPowerClientComplainList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_complain_delete_own")
    )]
    NeededModifyPowerClientComplainDeleteOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_complain_delete")
    )]
    NeededModifyPowerClientComplainDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_list")
    )]
    NeededModifyPowerClientBanList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_create")
    )]
    NeededModifyPowerClientBanCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_delete_own")
    )]
    NeededModifyPowerClientBanDeleteOwn,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_delete")
    )]
    NeededModifyPowerClientBanDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_ban_max_bantime")
    )]
    NeededModifyPowerClientBanMaxBanTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_channel_textmessage_delete")
    )]
    NeededModifyPowerChannelTextMessageDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_private_textmessage_power")
    )]
    NeededModifyPowerClientPrivateTextMessagePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_private_textmessage_power")
    )]
    NeededModifyPowerClientNeededPrivateTextMessagePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_server_textmessage_send")
    )]
    NeededModifyPowerClientServerTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_channel_textmessage_send")
    )]
    NeededModifyPowerClientChannelTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_offline_textmessage_send")
    )]
    NeededModifyPowerClientOfflineTextMessageSend,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_talk_power")
    )]
    NeededModifyPowerClientTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_talk_power")
    )]
    NeededModifyPowerClientNeededTalkPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_poke_power")
    )]
    NeededModifyPowerClientPokePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_poke_power")
    )]
    NeededModifyPowerClientNeededPokePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_set_flag_talker")
    )]
    NeededModifyPowerClientSetFlagTalker,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_whisper_power")
    )]
    NeededModifyPowerClientWhisperPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_needed_whisper_power")
    )]
    NeededModifyPowerClientNeededWhisperPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_modify_description")
    )]
    NeededModifyPowerClientModifyDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_modify_own_description")
    )]
    NeededModifyPowerClientModifyOwnDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_modify_dbproperties")
    )]
    NeededModifyPowerClientModifyDBProperties,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_delete_dbproperties")
    )]
    NeededModifyPowerClientDeleteDBProperties,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_client_create_modify_serverquery_login")
    )]
    NeededModifyPowerClientCreateModifyServerQueryLogin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_ignore_password")
    )]
    NeededModifyPowerFTIgnorePassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_transfer_list")
    )]
    NeededModifyPowerFTTransferList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_file_upload_power")
    )]
    NeededModifyPowerFTFileUploadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_file_upload_power")
    )]
    NeededModifyPowerFTNeededFileUploadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_file_download_power")
    )]
    NeededModifyPowerFTFileDownloadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_file_download_power")
    )]
    NeededModifyPowerFTNeededFileDownloadPower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_file_delete_power")
    )]
    NeededModifyPowerFTFileDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_file_delete_power")
    )]
    NeededModifyPowerFTNeededFileDeletePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_file_rename_power")
    )]
    NeededModifyPowerFTFileRenamePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_file_rename_power")
    )]
    NeededModifyPowerFTNeededFileRenamePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_file_browse_power")
    )]
    NeededModifyPowerFTFileBrowsePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_file_browse_power")
    )]
    NeededModifyPowerFTNeededFileBrowsePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_directory_create_power")
    )]
    NeededModifyPowerFTDirectoryCreatePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_needed_directory_create_power")
    )]
    NeededModifyPowerFTNeededDirectoryCreatePower,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_quota_mb_download_per_client")
    )]
    NeededModifyPowerFTQuotaMBDownloadPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_quota_mb_upload_per_client")
    )]
    NeededModifyPowerFTQuotaMBUploadPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_storage_mb_per_client")
    )]
    NeededModifyPowerFTStorageMBPerClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "i_needed_modify_power_ft_max_file_size_mb")
    )]
    NeededModifyPowerFTMaxFileSizeMB,
}

impl PermissionName {
    /// All known variants in upstream declaration order.
    pub const ALL: &'static [Self] = &[
        Self::ServerInstanceHelpView,
        Self::ServerInstanceInfoView,
        Self::ServerInstanceVirtualServerList,
        Self::ServerInstanceBindingList,
        Self::ServerInstancePermissionList,
        Self::ServerInstancePermissionFind,
        Self::VirtualServerCreate,
        Self::VirtualServerDelete,
        Self::VirtualServerStartAny,
        Self::VirtualServerStopAny,
        Self::VirtualServerChangeMachineID,
        Self::VirtualServerChangeTemplate,
        Self::ServerQueryLogin,
        Self::ServerQueryLoginCreate,
        Self::ServerQueryLoginDelete,
        Self::ServerQueryLoginList,
        Self::ServerInstanceTextMessageSend,
        Self::ServerInstanceLogView,
        Self::ServerInstanceLogAdd,
        Self::ServerInstanceStop,
        Self::ServerInstanceLicenseSignMessage,
        Self::ServerInstanceModifySettings,
        Self::ServerInstanceModifyQueryGroup,
        Self::ServerInstanceModifyTemplates,
        Self::VirtualServerSelect,
        Self::VirtualServerInfoView,
        Self::VirtualServerConnectionInfoView,
        Self::VirtualServerChannelList,
        Self::VirtualServerChannelSearch,
        Self::VirtualServerClientList,
        Self::VirtualServerClientSearch,
        Self::VirtualServerClientDBList,
        Self::VirtualServerClientDBSearch,
        Self::VirtualServerClientDBInfo,
        Self::VirtualServerPermissionFind,
        Self::VirtualServerCustomSearch,
        Self::VirtualServerStart,
        Self::VirtualServerStop,
        Self::VirtualServerTokenList,
        Self::VirtualServerTokenAdd,
        Self::VirtualServerTokenUse,
        Self::VirtualServerTokenDelete,
        Self::VirtualServerAPIKeyAdd,
        Self::VirtualServerAPIKeyManage,
        Self::VirtualServerLogView,
        Self::VirtualServerLogAdd,
        Self::VirtualServerJoinIgnorePassword,
        Self::VirtualServerNotifyRegister,
        Self::VirtualServerNotifyUnregister,
        Self::VirtualServerSnapshotCreate,
        Self::VirtualServerSnapshotDeploy,
        Self::VirtualServerPermissionReset,
        Self::VirtualServerCanonicalNameManage,
        Self::VirtualServerModifyName,
        Self::VirtualServerModifyWelcomeMessage,
        Self::VirtualServerModifyMaxClients,
        Self::VirtualServerModifyReservedSlots,
        Self::VirtualServerModifyPassword,
        Self::VirtualServerModifyDefaultServerGroup,
        Self::VirtualServerModifyDefaultChannelGroup,
        Self::VirtualServerModifyDefaultChannelAdminGroup,
        Self::VirtualServerModifyChannelForcedSilence,
        Self::VirtualServerModifyComplain,
        Self::VirtualServerModifyAntiflood,
        Self::VirtualServerModifyFTSettings,
        Self::VirtualServerModifyFTQuotas,
        Self::VirtualServerModifyHostMessage,
        Self::VirtualServerModifyHostBanner,
        Self::VirtualServerModifyHostButton,
        Self::VirtualServerModifyPort,
        Self::VirtualServerModifyAutoStart,
        Self::VirtualServerModifyNeededIdentitySecurityLevel,
        Self::VirtualServerModifyPrioritySpeakerDimmModificator,
        Self::VirtualServerModifyLogSettings,
        Self::VirtualServerModifyMinClientVersion,
        Self::VirtualServerModifyIconID,
        Self::VirtualServerModifyWebList,
        Self::VirtualServerModifyCodecEncryptionMode,
        Self::VirtualServerModifyTemporaryPasswords,
        Self::VirtualServerModifyTemporaryPasswordsOwn,
        Self::VirtualServerModifyChannelTempDeleteDelayDefault,
        Self::VirtualServerModifyNickname,
        Self::VirtualServerModifyIntegrations,
        Self::VirtualServerModifyMyTSIDConnect,
        Self::ChannelMinDepth,
        Self::ChannelMaxDepth,
        Self::ChannelGroupInheritanceEnd,
        Self::ChannelPermissionModifyPower,
        Self::ChannelNeededPermissionModifyPower,
        Self::ChannelInfoView,
        Self::ChannelCreateChild,
        Self::ChannelCreatePermanent,
        Self::ChannelCreateSemiPermanent,
        Self::ChannelCreateTemporary,
        Self::ChannelCreateWithTopic,
        Self::ChannelCreateWithDescription,
        Self::ChannelCreateWithPassword,
        Self::ChannelCreateWithBanner,
        Self::ChannelCreateModifyWithCodecOpusVoice,
        Self::ChannelCreateModifyWithCodecOpusMusic,
        Self::ChannelCreateModifyWithCodecMaxQuality,
        Self::ChannelCreateModifyWithCodecLatencyFactorMin,
        Self::ChannelCreateWithMaxClients,
        Self::ChannelCreateWithMaxFamilyClients,
        Self::ChannelCreateWithSortOrder,
        Self::ChannelCreateWithDefault,
        Self::ChannelCreateWithNeededTalkPower,
        Self::ChannelCreateModifyWithForcePassword,
        Self::ChannelCreateModifyWithTempDeleteDelay,
        Self::ChannelModifyParent,
        Self::ChannelModifyMakeDefault,
        Self::ChannelModifyMakePermanent,
        Self::ChannelModifyMakeSemiPermanent,
        Self::ChannelModifyMakeTemporary,
        Self::ChannelModifyName,
        Self::ChannelModifyTopic,
        Self::ChannelModifyDescription,
        Self::ChannelModifyPassword,
        Self::ChannelModifyBanner,
        Self::ChannelModifyCodec,
        Self::ChannelModifyCodecQuality,
        Self::ChannelModifyCodecLatencyFactor,
        Self::ChannelModifyMaxClients,
        Self::ChannelModifyMaxFamilyClients,
        Self::ChannelModifySortOrder,
        Self::ChannelModifyNeededTalkPower,
        Self::ChannelModifyPower,
        Self::ChannelNeededModifyPower,
        Self::ChannelModifyMakeCodecEncrypted,
        Self::ChannelModifyTempDeleteDelay,
        Self::ChannelModifyFTQuotas,
        Self::ChannelDeletePermanent,
        Self::ChannelDeleteSemiPermanent,
        Self::ChannelDeleteTemporary,
        Self::ChannelDeleteFlagForce,
        Self::ChannelDeletePower,
        Self::ChannelNeededDeletePower,
        Self::ChannelJoinPermanent,
        Self::ChannelJoinSemiPermanent,
        Self::ChannelJoinTemporary,
        Self::ChannelJoinIgnorePassword,
        Self::ChannelJoinIgnoreMaxClients,
        Self::ChannelJoinPower,
        Self::ChannelNeededJoinPower,
        Self::ChannelSubscribePower,
        Self::ChannelNeededSubscribePower,
        Self::ChannelDescriptionViewPower,
        Self::ChannelNeededDescriptionViewPower,
        Self::IconID,
        Self::MaxIconFileSize,
        Self::IconManage,
        Self::GroupIsPermanent,
        Self::GroupAutoUpdateType,
        Self::GroupAutoUpdateMaxValue,
        Self::GroupSortID,
        Self::GroupShowNameInTree,
        Self::VirtualServerServerGroupList,
        Self::VirtualServerServerGroupPermissionList,
        Self::VirtualServerServerGroupClientList,
        Self::VirtualServerChannelGroupList,
        Self::VirtualServerChannelGroupPermissionList,
        Self::VirtualServerChannelGroupClientList,
        Self::VirtualServerClientPermissionList,
        Self::VirtualServerChannelPermissionList,
        Self::VirtualServerChannelClientPermissionList,
        Self::VirtualServerServerGroupCreate,
        Self::VirtualServerChannelGroupCreate,
        Self::GroupModifyPower,
        Self::GroupNeededModifyPower,
        Self::GroupMemberAddPower,
        Self::GroupNeededMemberAddPower,
        Self::GroupMemberRemovePower,
        Self::GroupNeededMemberRemovePower,
        Self::PermissionModifyPower,
        Self::PermissionModifyPowerIgnore,
        Self::VirtualServerServerGroupDelete,
        Self::VirtualServerChannelGroupDelete,
        Self::ClientPermissionModifyPower,
        Self::ClientNeededPermissionModifyPower,
        Self::ClientMaxClonesUID,
        Self::ClientMaxIdleTime,
        Self::ClientMaxAvatarFileSize,
        Self::ClientMaxChannelSubscriptions,
        Self::ClientIsPrioritySpeaker,
        Self::ClientSkipChannelGroupPermissions,
        Self::ClientForcePushToTalk,
        Self::ClientIgnoreBans,
        Self::ClientIgnoreAntiflood,
        Self::ClientUseReservedSlot,
        Self::ClientUseChannelCommander,
        Self::ClientRequestTalker,
        Self::ClientAvatarDeleteOther,
        Self::ClientIsSticky,
        Self::ClientIgnoreSticky,
        Self::ClientInfoView,
        Self::ClientPermissionOverviewView,
        Self::ClientPermissionOverviewOwn,
        Self::ClientRemoteAddressView,
        Self::ClientServerQueryViewPower,
        Self::ClientNeededServerQueryViewPower,
        Self::ClientCustomInfoView,
        Self::ClientKickFromServerPower,
        Self::ClientNeededKickFromServerPower,
        Self::ClientKickFromChannelPower,
        Self::ClientNeededKickFromChannelPower,
        Self::ClientBanPower,
        Self::ClientNeededBanPower,
        Self::ClientMovePower,
        Self::ClientNeededMovePower,
        Self::ClientComplainPower,
        Self::ClientNeededComplainPower,
        Self::ClientComplainList,
        Self::ClientComplainDeleteOwn,
        Self::ClientComplainDelete,
        Self::ClientBanList,
        Self::ClientBanCreate,
        Self::ClientBanDeleteOwn,
        Self::ClientBanDelete,
        Self::ClientBanMaxBanTime,
        Self::ChannelTextMessageDelete,
        Self::ClientPrivateTextMessagePower,
        Self::ClientNeededPrivateTextMessagePower,
        Self::ClientServerTextMessageSend,
        Self::ClientChannelTextMessageSend,
        Self::ClientOfflineTextMessageSend,
        Self::ClientTalkPower,
        Self::ClientNeededTalkPower,
        Self::ClientPokePower,
        Self::ClientNeededPokePower,
        Self::ClientSetFlagTalker,
        Self::ClientWhisperPower,
        Self::ClientNeededWhisperPower,
        Self::ClientModifyDescription,
        Self::ClientModifyOwnDescription,
        Self::ClientModifyDBProperties,
        Self::ClientDeleteDBProperties,
        Self::ClientCreateModifyServerQueryLogin,
        Self::FTIgnorePassword,
        Self::FTTransferList,
        Self::FTFileUploadPower,
        Self::FTNeededFileUploadPower,
        Self::FTFileDownloadPower,
        Self::FTNeededFileDownloadPower,
        Self::FTFileDeletePower,
        Self::FTNeededFileDeletePower,
        Self::FTFileRenamePower,
        Self::FTNeededFileRenamePower,
        Self::FTFileBrowsePower,
        Self::FTNeededFileBrowsePower,
        Self::FTDirectoryCreatePower,
        Self::FTNeededDirectoryCreatePower,
        Self::FTQuotaMBDownloadPerClient,
        Self::FTQuotaMBUploadPerClient,
        Self::FTStorageMBPerClient,
        Self::FTMaxFileSizeMB,
        Self::NeededModifyPowerServerInstanceHelpView,
        Self::NeededModifyPowerServerInstanceInfoView,
        Self::NeededModifyPowerServerInstanceVirtualServerList,
        Self::NeededModifyPowerServerInstanceBindingList,
        Self::NeededModifyPowerServerInstancePermissionList,
        Self::NeededModifyPowerServerInstancePermissionFind,
        Self::NeededModifyPowerVirtualServerCreate,
        Self::NeededModifyPowerVirtualServerDelete,
        Self::NeededModifyPowerVirtualServerStartAny,
        Self::NeededModifyPowerVirtualServerStopAny,
        Self::NeededModifyPowerVirtualServerChangeMachineID,
        Self::NeededModifyPowerVirtualServerChangeTemplate,
        Self::NeededModifyPowerServerQueryLogin,
        Self::NeededModifyPowerServerQueryLoginCreate,
        Self::NeededModifyPowerServerQueryLoginDelete,
        Self::NeededModifyPowerServerQueryLoginList,
        Self::NeededModifyPowerServerInstanceTextMessageSend,
        Self::NeededModifyPowerServerInstanceLogView,
        Self::NeededModifyPowerServerInstanceLogAdd,
        Self::NeededModifyPowerServerInstanceStop,
        Self::NeededModifyPowerServerInstanceLicenseSignMessage,
        Self::NeededModifyPowerServerInstanceModifySettings,
        Self::NeededModifyPowerServerInstanceModifyQueryGroup,
        Self::NeededModifyPowerServerInstanceModifyTemplates,
        Self::NeededModifyPowerVirtualServerSelect,
        Self::NeededModifyPowerVirtualServerInfoView,
        Self::NeededModifyPowerVirtualServerConnectionInfoView,
        Self::NeededModifyPowerVirtualServerChannelList,
        Self::NeededModifyPowerVirtualServerChannelSearch,
        Self::NeededModifyPowerVirtualServerClientList,
        Self::NeededModifyPowerVirtualServerClientSearch,
        Self::NeededModifyPowerVirtualServerClientDBList,
        Self::NeededModifyPowerVirtualServerClientDBSearch,
        Self::NeededModifyPowerVirtualServerClientDBInfo,
        Self::NeededModifyPowerVirtualServerPermissionFind,
        Self::NeededModifyPowerVirtualServerCustomSearch,
        Self::NeededModifyPowerVirtualServerStart,
        Self::NeededModifyPowerVirtualServerStop,
        Self::NeededModifyPowerVirtualServerTokenList,
        Self::NeededModifyPowerVirtualServerTokenAdd,
        Self::NeededModifyPowerVirtualServerTokenUse,
        Self::NeededModifyPowerVirtualServerTokenDelete,
        Self::NeededModifyPowerVirtualServerAPIKeyAdd,
        Self::NeededModifyPowerVirtualServerAPIKeyManage,
        Self::NeededModifyPowerVirtualServerLogView,
        Self::NeededModifyPowerVirtualServerLogAdd,
        Self::NeededModifyPowerVirtualServerJoinIgnorePassword,
        Self::NeededModifyPowerVirtualServerNotifyRegister,
        Self::NeededModifyPowerVirtualServerNotifyUnregister,
        Self::NeededModifyPowerVirtualServerSnapshotCreate,
        Self::NeededModifyPowerVirtualServerSnapshotDeploy,
        Self::NeededModifyPowerVirtualServerPermissionReset,
        Self::NeededModifyPowerVirtualServerCanonicalNameManage,
        Self::NeededModifyPowerVirtualServerModifyName,
        Self::NeededModifyPowerVirtualServerModifyWelcomeMessage,
        Self::NeededModifyPowerVirtualServerModifyMaxClients,
        Self::NeededModifyPowerVirtualServerModifyReservedSlots,
        Self::NeededModifyPowerVirtualServerModifyPassword,
        Self::NeededModifyPowerVirtualServerModifyDefaultServerGroup,
        Self::NeededModifyPowerVirtualServerModifyDefaultChannelGroup,
        Self::NeededModifyPowerVirtualServerModifyDefaultChannelAdminGroup,
        Self::NeededModifyPowerVirtualServerModifyChannelForcedSilence,
        Self::NeededModifyPowerVirtualServerModifyComplain,
        Self::NeededModifyPowerVirtualServerModifyAntiflood,
        Self::NeededModifyPowerVirtualServerModifyFTSettings,
        Self::NeededModifyPowerVirtualServerModifyFTQuotas,
        Self::NeededModifyPowerVirtualServerModifyHostMessage,
        Self::NeededModifyPowerVirtualServerModifyHostBanner,
        Self::NeededModifyPowerVirtualServerModifyHostButton,
        Self::NeededModifyPowerVirtualServerModifyPort,
        Self::NeededModifyPowerVirtualServerModifyAutoStart,
        Self::NeededModifyPowerVirtualServerModifyNeededIdentitySecurityLevel,
        Self::NeededModifyPowerVirtualServerModifyPrioritySpeakerDimmModificator,
        Self::NeededModifyPowerVirtualServerModifyLogSettings,
        Self::NeededModifyPowerVirtualServerModifyMinClientVersion,
        Self::NeededModifyPowerVirtualServerModifyIconID,
        Self::NeededModifyPowerVirtualServerModifyWebList,
        Self::NeededModifyPowerVirtualServerModifyCodecEncryptionMode,
        Self::NeededModifyPowerVirtualServerModifyTemporaryPasswords,
        Self::NeededModifyPowerVirtualServerModifyTemporaryPasswordsOwn,
        Self::NeededModifyPowerVirtualServerModifyChannelTempDeleteDelayDefault,
        Self::NeededModifyPowerVirtualServerModifyNickname,
        Self::NeededModifyPowerVirtualServerModifyIntegrations,
        Self::NeededModifyPowerVirtualServerModifyMyTSIDConnect,
        Self::NeededModifyPowerChannelMinDepth,
        Self::NeededModifyPowerChannelMaxDepth,
        Self::NeededModifyPowerChannelGroupInheritanceEnd,
        Self::NeededModifyPowerChannelPermissionModifyPower,
        Self::NeededModifyPowerChannelNeededPermissionModifyPower,
        Self::NeededModifyPowerChannelInfoView,
        Self::NeededModifyPowerChannelCreateChild,
        Self::NeededModifyPowerChannelCreatePermanent,
        Self::NeededModifyPowerChannelCreateSemiPermanent,
        Self::NeededModifyPowerChannelCreateTemporary,
        Self::NeededModifyPowerChannelCreateWithTopic,
        Self::NeededModifyPowerChannelCreateWithDescription,
        Self::NeededModifyPowerChannelCreateWithPassword,
        Self::NeededModifyPowerChannelCreateWithBanner,
        Self::NeededModifyPowerChannelCreateModifyWithCodecOpusVoice,
        Self::NeededModifyPowerChannelCreateModifyWithCodecOpusMusic,
        Self::NeededModifyPowerChannelCreateModifyWithCodecMaxQuality,
        Self::NeededModifyPowerChannelCreateModifyWithCodecLatencyFactorMin,
        Self::NeededModifyPowerChannelCreateWithMaxClients,
        Self::NeededModifyPowerChannelCreateWithMaxFamilyClients,
        Self::NeededModifyPowerChannelCreateWithSortOrder,
        Self::NeededModifyPowerChannelCreateWithDefault,
        Self::NeededModifyPowerChannelCreateWithNeededTalkPower,
        Self::NeededModifyPowerChannelCreateModifyWithForcePassword,
        Self::NeededModifyPowerChannelCreateModifyWithTempDeleteDelay,
        Self::NeededModifyPowerChannelModifyParent,
        Self::NeededModifyPowerChannelModifyMakeDefault,
        Self::NeededModifyPowerChannelModifyMakePermanent,
        Self::NeededModifyPowerChannelModifyMakeSemiPermanent,
        Self::NeededModifyPowerChannelModifyMakeTemporary,
        Self::NeededModifyPowerChannelModifyName,
        Self::NeededModifyPowerChannelModifyTopic,
        Self::NeededModifyPowerChannelModifyDescription,
        Self::NeededModifyPowerChannelModifyPassword,
        Self::NeededModifyPowerChannelModifyBanner,
        Self::NeededModifyPowerChannelModifyCodec,
        Self::NeededModifyPowerChannelModifyCodecQuality,
        Self::NeededModifyPowerChannelModifyCodecLatencyFactor,
        Self::NeededModifyPowerChannelModifyMaxClients,
        Self::NeededModifyPowerChannelModifyMaxFamilyClients,
        Self::NeededModifyPowerChannelModifySortOrder,
        Self::NeededModifyPowerChannelModifyNeededTalkPower,
        Self::NeededModifyPowerChannelModifyPower,
        Self::NeededModifyPowerChannelNeededModifyPower,
        Self::NeededModifyPowerChannelModifyMakeCodecEncrypted,
        Self::NeededModifyPowerChannelModifyTempDeleteDelay,
        Self::NeededModifyPowerChannelModifyFTQuotas,
        Self::NeededModifyPowerChannelDeletePermanent,
        Self::NeededModifyPowerChannelDeleteSemiPermanent,
        Self::NeededModifyPowerChannelDeleteTemporary,
        Self::NeededModifyPowerChannelDeleteFlagForce,
        Self::NeededModifyPowerChannelDeletePower,
        Self::NeededModifyPowerChannelNeededDeletePower,
        Self::NeededModifyPowerChannelJoinPermanent,
        Self::NeededModifyPowerChannelJoinSemiPermanent,
        Self::NeededModifyPowerChannelJoinTemporary,
        Self::NeededModifyPowerChannelJoinIgnorePassword,
        Self::NeededModifyPowerChannelJoinIgnoreMaxClients,
        Self::NeededModifyPowerChannelJoinPower,
        Self::NeededModifyPowerChannelNeededJoinPower,
        Self::NeededModifyPowerChannelSubscribePower,
        Self::NeededModifyPowerChannelNeededSubscribePower,
        Self::NeededModifyPowerChannelDescriptionViewPower,
        Self::NeededModifyPowerChannelNeededDescriptionViewPower,
        Self::NeededModifyPowerIconID,
        Self::NeededModifyPowerMaxIconFileSize,
        Self::NeededModifyPowerIconManage,
        Self::NeededModifyPowerGroupIsPermanent,
        Self::NeededModifyPowerGroupAutoUpdateType,
        Self::NeededModifyPowerGroupAutoUpdateMaxValue,
        Self::NeededModifyPowerGroupSortID,
        Self::NeededModifyPowerGroupShowNameInTree,
        Self::NeededModifyPowerVirtualServerServerGroupList,
        Self::NeededModifyPowerVirtualServerServerGroupPermissionList,
        Self::NeededModifyPowerVirtualServerServerGroupClientList,
        Self::NeededModifyPowerVirtualServerChannelGroupList,
        Self::NeededModifyPowerVirtualServerChannelGroupPermissionList,
        Self::NeededModifyPowerVirtualServerChannelGroupClientList,
        Self::NeededModifyPowerVirtualServerClientPermissionList,
        Self::NeededModifyPowerVirtualServerChannelPermissionList,
        Self::NeededModifyPowerVirtualServerChannelClientPermissionList,
        Self::NeededModifyPowerVirtualServerServerGroupCreate,
        Self::NeededModifyPowerVirtualServerChannelGroupCreate,
        Self::NeededModifyPowerGroupModifyPower,
        Self::NeededModifyPowerGroupNeededModifyPower,
        Self::NeededModifyPowerGroupMemberAddPower,
        Self::NeededModifyPowerGroupNeededMemberAddPower,
        Self::NeededModifyPowerGroupMemberRemovePower,
        Self::NeededModifyPowerGroupNeededMemberRemovePower,
        Self::NeededModifyPowerPermissionModifyPower,
        Self::NeededModifyPowerPermissionModifyPowerIgnore,
        Self::NeededModifyPowerVirtualServerServerGroupDelete,
        Self::NeededModifyPowerVirtualServerChannelGroupDelete,
        Self::NeededModifyPowerClientPermissionModifyPower,
        Self::NeededModifyPowerClientNeededPermissionModifyPower,
        Self::NeededModifyPowerClientMaxClonesUID,
        Self::NeededModifyPowerClientMaxIdleTime,
        Self::NeededModifyPowerClientMaxAvatarFileSize,
        Self::NeededModifyPowerClientMaxChannelSubscriptions,
        Self::NeededModifyPowerClientIsPrioritySpeaker,
        Self::NeededModifyPowerClientSkipChannelGroupPermissions,
        Self::NeededModifyPowerClientForcePushToTalk,
        Self::NeededModifyPowerClientIgnoreBans,
        Self::NeededModifyPowerClientIgnoreAntiflood,
        Self::NeededModifyPowerClientUseReservedSlot,
        Self::NeededModifyPowerClientUseChannelCommander,
        Self::NeededModifyPowerClientRequestTalker,
        Self::NeededModifyPowerClientAvatarDeleteOther,
        Self::NeededModifyPowerClientIsSticky,
        Self::NeededModifyPowerClientIgnoreSticky,
        Self::NeededModifyPowerClientInfoView,
        Self::NeededModifyPowerClientPermissionOverviewView,
        Self::NeededModifyPowerClientPermissionOverviewOwn,
        Self::NeededModifyPowerClientRemoteAddressView,
        Self::NeededModifyPowerClientServerQueryViewPower,
        Self::NeededModifyPowerClientNeededServerQueryViewPower,
        Self::NeededModifyPowerClientCustomInfoView,
        Self::NeededModifyPowerClientKickFromServerPower,
        Self::NeededModifyPowerClientNeededKickFromServerPower,
        Self::NeededModifyPowerClientKickFromChannelPower,
        Self::NeededModifyPowerClientNeededKickFromChannelPower,
        Self::NeededModifyPowerClientBanPower,
        Self::NeededModifyPowerClientNeededBanPower,
        Self::NeededModifyPowerClientMovePower,
        Self::NeededModifyPowerClientNeededMovePower,
        Self::NeededModifyPowerClientComplainPower,
        Self::NeededModifyPowerClientNeededComplainPower,
        Self::NeededModifyPowerClientComplainList,
        Self::NeededModifyPowerClientComplainDeleteOwn,
        Self::NeededModifyPowerClientComplainDelete,
        Self::NeededModifyPowerClientBanList,
        Self::NeededModifyPowerClientBanCreate,
        Self::NeededModifyPowerClientBanDeleteOwn,
        Self::NeededModifyPowerClientBanDelete,
        Self::NeededModifyPowerClientBanMaxBanTime,
        Self::NeededModifyPowerChannelTextMessageDelete,
        Self::NeededModifyPowerClientPrivateTextMessagePower,
        Self::NeededModifyPowerClientNeededPrivateTextMessagePower,
        Self::NeededModifyPowerClientServerTextMessageSend,
        Self::NeededModifyPowerClientChannelTextMessageSend,
        Self::NeededModifyPowerClientOfflineTextMessageSend,
        Self::NeededModifyPowerClientTalkPower,
        Self::NeededModifyPowerClientNeededTalkPower,
        Self::NeededModifyPowerClientPokePower,
        Self::NeededModifyPowerClientNeededPokePower,
        Self::NeededModifyPowerClientSetFlagTalker,
        Self::NeededModifyPowerClientWhisperPower,
        Self::NeededModifyPowerClientNeededWhisperPower,
        Self::NeededModifyPowerClientModifyDescription,
        Self::NeededModifyPowerClientModifyOwnDescription,
        Self::NeededModifyPowerClientModifyDBProperties,
        Self::NeededModifyPowerClientDeleteDBProperties,
        Self::NeededModifyPowerClientCreateModifyServerQueryLogin,
        Self::NeededModifyPowerFTIgnorePassword,
        Self::NeededModifyPowerFTTransferList,
        Self::NeededModifyPowerFTFileUploadPower,
        Self::NeededModifyPowerFTNeededFileUploadPower,
        Self::NeededModifyPowerFTFileDownloadPower,
        Self::NeededModifyPowerFTNeededFileDownloadPower,
        Self::NeededModifyPowerFTFileDeletePower,
        Self::NeededModifyPowerFTNeededFileDeletePower,
        Self::NeededModifyPowerFTFileRenamePower,
        Self::NeededModifyPowerFTNeededFileRenamePower,
        Self::NeededModifyPowerFTFileBrowsePower,
        Self::NeededModifyPowerFTNeededFileBrowsePower,
        Self::NeededModifyPowerFTDirectoryCreatePower,
        Self::NeededModifyPowerFTNeededDirectoryCreatePower,
        Self::NeededModifyPowerFTQuotaMBDownloadPerClient,
        Self::NeededModifyPowerFTQuotaMBUploadPerClient,
        Self::NeededModifyPowerFTStorageMBPerClient,
        Self::NeededModifyPowerFTMaxFileSizeMB,
    ];

    /// Return the exact TeamSpeak wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServerInstanceHelpView => "b_serverinstance_help_view",
            Self::ServerInstanceInfoView => "b_serverinstance_info_view",
            Self::ServerInstanceVirtualServerList => "b_serverinstance_virtualserver_list",
            Self::ServerInstanceBindingList => "b_serverinstance_binding_list",
            Self::ServerInstancePermissionList => "b_serverinstance_permission_list",
            Self::ServerInstancePermissionFind => "b_serverinstance_permission_find",
            Self::VirtualServerCreate => "b_virtualserver_create",
            Self::VirtualServerDelete => "b_virtualserver_delete",
            Self::VirtualServerStartAny => "b_virtualserver_start_any",
            Self::VirtualServerStopAny => "b_virtualserver_stop_any",
            Self::VirtualServerChangeMachineID => "b_virtualserver_change_machine_id",
            Self::VirtualServerChangeTemplate => "b_virtualserver_change_template",
            Self::ServerQueryLogin => "b_serverquery_login",
            Self::ServerQueryLoginCreate => "b_serverquery_login_create",
            Self::ServerQueryLoginDelete => "b_serverquery_login_delete",
            Self::ServerQueryLoginList => "b_serverquery_login_list",
            Self::ServerInstanceTextMessageSend => "b_serverinstance_textmessage_send",
            Self::ServerInstanceLogView => "b_serverinstance_log_view",
            Self::ServerInstanceLogAdd => "b_serverinstance_log_add",
            Self::ServerInstanceStop => "b_serverinstance_stop",
            Self::ServerInstanceLicenseSignMessage => "b_serverinstance_licensesign_message",
            Self::ServerInstanceModifySettings => "b_serverinstance_modify_settings",
            Self::ServerInstanceModifyQueryGroup => "b_serverinstance_modify_querygroup",
            Self::ServerInstanceModifyTemplates => "b_serverinstance_modify_templates",
            Self::VirtualServerSelect => "b_virtualserver_select",
            Self::VirtualServerInfoView => "b_virtualserver_info_view",
            Self::VirtualServerConnectionInfoView => "b_virtualserver_connectioninfo_view",
            Self::VirtualServerChannelList => "b_virtualserver_channel_list",
            Self::VirtualServerChannelSearch => "b_virtualserver_channel_search",
            Self::VirtualServerClientList => "b_virtualserver_client_list",
            Self::VirtualServerClientSearch => "b_virtualserver_client_search",
            Self::VirtualServerClientDBList => "b_virtualserver_client_dblist",
            Self::VirtualServerClientDBSearch => "b_virtualserver_client_dbsearch",
            Self::VirtualServerClientDBInfo => "b_virtualserver_client_dbinfo",
            Self::VirtualServerPermissionFind => "b_virtualserver_permission_find",
            Self::VirtualServerCustomSearch => "b_virtualserver_custom_search",
            Self::VirtualServerStart => "b_virtualserver_start",
            Self::VirtualServerStop => "b_virtualserver_stop",
            Self::VirtualServerTokenList => "b_virtualserver_token_list",
            Self::VirtualServerTokenAdd => "b_virtualserver_token_add",
            Self::VirtualServerTokenUse => "b_virtualserver_token_use",
            Self::VirtualServerTokenDelete => "b_virtualserver_token_delete",
            Self::VirtualServerAPIKeyAdd => "b_virtualserver_apikey_add",
            Self::VirtualServerAPIKeyManage => "b_virtualserver_apikey_manage",
            Self::VirtualServerLogView => "b_virtualserver_log_view",
            Self::VirtualServerLogAdd => "b_virtualserver_log_add",
            Self::VirtualServerJoinIgnorePassword => "b_virtualserver_join_ignore_password",
            Self::VirtualServerNotifyRegister => "b_virtualserver_notify_register",
            Self::VirtualServerNotifyUnregister => "b_virtualserver_notify_unregister",
            Self::VirtualServerSnapshotCreate => "b_virtualserver_snapshot_create",
            Self::VirtualServerSnapshotDeploy => "b_virtualserver_snapshot_deploy",
            Self::VirtualServerPermissionReset => "b_virtualserver_permission_reset",
            Self::VirtualServerCanonicalNameManage => "b_virtualserver_canonical_name_manage",
            Self::VirtualServerModifyName => "b_virtualserver_modify_name",
            Self::VirtualServerModifyWelcomeMessage => "b_virtualserver_modify_welcomemessage",
            Self::VirtualServerModifyMaxClients => "b_virtualserver_modify_maxclients",
            Self::VirtualServerModifyReservedSlots => "b_virtualserver_modify_reserved_slots",
            Self::VirtualServerModifyPassword => "b_virtualserver_modify_password",
            Self::VirtualServerModifyDefaultServerGroup => {
                "b_virtualserver_modify_default_servergroup"
            }
            Self::VirtualServerModifyDefaultChannelGroup => {
                "b_virtualserver_modify_default_channelgroup"
            }
            Self::VirtualServerModifyDefaultChannelAdminGroup => {
                "b_virtualserver_modify_default_channeladmingroup"
            }
            Self::VirtualServerModifyChannelForcedSilence => {
                "b_virtualserver_modify_channel_forced_silence"
            }
            Self::VirtualServerModifyComplain => "b_virtualserver_modify_complain",
            Self::VirtualServerModifyAntiflood => "b_virtualserver_modify_antiflood",
            Self::VirtualServerModifyFTSettings => "b_virtualserver_modify_ft_settings",
            Self::VirtualServerModifyFTQuotas => "b_virtualserver_modify_ft_quotas",
            Self::VirtualServerModifyHostMessage => "b_virtualserver_modify_hostmessage",
            Self::VirtualServerModifyHostBanner => "b_virtualserver_modify_hostbanner",
            Self::VirtualServerModifyHostButton => "b_virtualserver_modify_hostbutton",
            Self::VirtualServerModifyPort => "b_virtualserver_modify_port",
            Self::VirtualServerModifyAutoStart => "b_virtualserver_modify_autostart",
            Self::VirtualServerModifyNeededIdentitySecurityLevel => {
                "b_virtualserver_modify_needed_identity_security_level"
            }
            Self::VirtualServerModifyPrioritySpeakerDimmModificator => {
                "b_virtualserver_modify_priority_speaker_dimm_modificator"
            }
            Self::VirtualServerModifyLogSettings => "b_virtualserver_modify_log_settings",
            Self::VirtualServerModifyMinClientVersion => {
                "b_virtualserver_modify_min_client_version"
            }
            Self::VirtualServerModifyIconID => "b_virtualserver_modify_icon_id",
            Self::VirtualServerModifyWebList => "b_virtualserver_modify_weblist",
            Self::VirtualServerModifyCodecEncryptionMode => {
                "b_virtualserver_modify_codec_encryption_mode"
            }
            Self::VirtualServerModifyTemporaryPasswords => {
                "b_virtualserver_modify_temporary_passwords"
            }
            Self::VirtualServerModifyTemporaryPasswordsOwn => {
                "b_virtualserver_modify_temporary_passwords_own"
            }
            Self::VirtualServerModifyChannelTempDeleteDelayDefault => {
                "b_virtualserver_modify_channel_temp_delete_delay_default"
            }
            Self::VirtualServerModifyNickname => "b_virtualserver_modify_nickname",
            Self::VirtualServerModifyIntegrations => "b_virtualserver_modify_integrations",
            Self::VirtualServerModifyMyTSIDConnect => "b_virtualserver_modify_mytsid_connect",
            Self::ChannelMinDepth => "i_channel_min_depth",
            Self::ChannelMaxDepth => "i_channel_max_depth",
            Self::ChannelGroupInheritanceEnd => "b_channel_group_inheritance_end",
            Self::ChannelPermissionModifyPower => "i_channel_permission_modify_power",
            Self::ChannelNeededPermissionModifyPower => "i_channel_needed_permission_modify_power",
            Self::ChannelInfoView => "b_channel_info_view",
            Self::ChannelCreateChild => "b_channel_create_child",
            Self::ChannelCreatePermanent => "b_channel_create_permanent",
            Self::ChannelCreateSemiPermanent => "b_channel_create_semi_permanent",
            Self::ChannelCreateTemporary => "b_channel_create_temporary",
            Self::ChannelCreateWithTopic => "b_channel_create_with_topic",
            Self::ChannelCreateWithDescription => "b_channel_create_with_description",
            Self::ChannelCreateWithPassword => "b_channel_create_with_password",
            Self::ChannelCreateWithBanner => "b_channel_create_with_banner",
            Self::ChannelCreateModifyWithCodecOpusVoice => {
                "b_channel_create_modify_with_codec_opusvoice"
            }
            Self::ChannelCreateModifyWithCodecOpusMusic => {
                "b_channel_create_modify_with_codec_opusmusic"
            }
            Self::ChannelCreateModifyWithCodecMaxQuality => {
                "i_channel_create_modify_with_codec_maxquality"
            }
            Self::ChannelCreateModifyWithCodecLatencyFactorMin => {
                "i_channel_create_modify_with_codec_latency_factor_min"
            }
            Self::ChannelCreateWithMaxClients => "b_channel_create_with_maxclients",
            Self::ChannelCreateWithMaxFamilyClients => "b_channel_create_with_maxfamilyclients",
            Self::ChannelCreateWithSortOrder => "b_channel_create_with_sortorder",
            Self::ChannelCreateWithDefault => "b_channel_create_with_default",
            Self::ChannelCreateWithNeededTalkPower => "b_channel_create_with_needed_talk_power",
            Self::ChannelCreateModifyWithForcePassword => {
                "b_channel_create_modify_with_force_password"
            }
            Self::ChannelCreateModifyWithTempDeleteDelay => {
                "i_channel_create_modify_with_temp_delete_delay"
            }
            Self::ChannelModifyParent => "b_channel_modify_parent",
            Self::ChannelModifyMakeDefault => "b_channel_modify_make_default",
            Self::ChannelModifyMakePermanent => "b_channel_modify_make_permanent",
            Self::ChannelModifyMakeSemiPermanent => "b_channel_modify_make_semi_permanent",
            Self::ChannelModifyMakeTemporary => "b_channel_modify_make_temporary",
            Self::ChannelModifyName => "b_channel_modify_name",
            Self::ChannelModifyTopic => "b_channel_modify_topic",
            Self::ChannelModifyDescription => "b_channel_modify_description",
            Self::ChannelModifyPassword => "b_channel_modify_password",
            Self::ChannelModifyBanner => "b_channel_modify_banner",
            Self::ChannelModifyCodec => "b_channel_modify_codec",
            Self::ChannelModifyCodecQuality => "b_channel_modify_codec_quality",
            Self::ChannelModifyCodecLatencyFactor => "b_channel_modify_codec_latency_factor",
            Self::ChannelModifyMaxClients => "b_channel_modify_maxclients",
            Self::ChannelModifyMaxFamilyClients => "b_channel_modify_maxfamilyclients",
            Self::ChannelModifySortOrder => "b_channel_modify_sortorder",
            Self::ChannelModifyNeededTalkPower => "b_channel_modify_needed_talk_power",
            Self::ChannelModifyPower => "i_channel_modify_power",
            Self::ChannelNeededModifyPower => "i_channel_needed_modify_power",
            Self::ChannelModifyMakeCodecEncrypted => "b_channel_modify_make_codec_encrypted",
            Self::ChannelModifyTempDeleteDelay => "b_channel_modify_temp_delete_delay",
            Self::ChannelModifyFTQuotas => "b_channel_modify_ft_quotas",
            Self::ChannelDeletePermanent => "b_channel_delete_permanent",
            Self::ChannelDeleteSemiPermanent => "b_channel_delete_semi_permanent",
            Self::ChannelDeleteTemporary => "b_channel_delete_temporary",
            Self::ChannelDeleteFlagForce => "b_channel_delete_flag_force",
            Self::ChannelDeletePower => "i_channel_delete_power",
            Self::ChannelNeededDeletePower => "i_channel_needed_delete_power",
            Self::ChannelJoinPermanent => "b_channel_join_permanent",
            Self::ChannelJoinSemiPermanent => "b_channel_join_semi_permanent",
            Self::ChannelJoinTemporary => "b_channel_join_temporary",
            Self::ChannelJoinIgnorePassword => "b_channel_join_ignore_password",
            Self::ChannelJoinIgnoreMaxClients => "b_channel_join_ignore_maxclients",
            Self::ChannelJoinPower => "i_channel_join_power",
            Self::ChannelNeededJoinPower => "i_channel_needed_join_power",
            Self::ChannelSubscribePower => "i_channel_subscribe_power",
            Self::ChannelNeededSubscribePower => "i_channel_needed_subscribe_power",
            Self::ChannelDescriptionViewPower => "i_channel_description_view_power",
            Self::ChannelNeededDescriptionViewPower => "i_channel_needed_description_view_power",
            Self::IconID => "i_icon_id",
            Self::MaxIconFileSize => "i_max_icon_filesize",
            Self::IconManage => "b_icon_manage",
            Self::GroupIsPermanent => "b_group_is_permanent",
            Self::GroupAutoUpdateType => "i_group_auto_update_type",
            Self::GroupAutoUpdateMaxValue => "i_group_auto_update_max_value",
            Self::GroupSortID => "i_group_sort_id",
            Self::GroupShowNameInTree => "i_group_show_name_in_tree",
            Self::VirtualServerServerGroupList => "b_virtualserver_servergroup_list",
            Self::VirtualServerServerGroupPermissionList => {
                "b_virtualserver_servergroup_permission_list"
            }
            Self::VirtualServerServerGroupClientList => "b_virtualserver_servergroup_client_list",
            Self::VirtualServerChannelGroupList => "b_virtualserver_channelgroup_list",
            Self::VirtualServerChannelGroupPermissionList => {
                "b_virtualserver_channelgroup_permission_list"
            }
            Self::VirtualServerChannelGroupClientList => "b_virtualserver_channelgroup_client_list",
            Self::VirtualServerClientPermissionList => "b_virtualserver_client_permission_list",
            Self::VirtualServerChannelPermissionList => "b_virtualserver_channel_permission_list",
            Self::VirtualServerChannelClientPermissionList => {
                "b_virtualserver_channelclient_permission_list"
            }
            Self::VirtualServerServerGroupCreate => "b_virtualserver_servergroup_create",
            Self::VirtualServerChannelGroupCreate => "b_virtualserver_channelgroup_create",
            Self::GroupModifyPower => "i_group_modify_power",
            Self::GroupNeededModifyPower => "i_group_needed_modify_power",
            Self::GroupMemberAddPower => "i_group_member_add_power",
            Self::GroupNeededMemberAddPower => "i_group_needed_member_add_power",
            Self::GroupMemberRemovePower => "i_group_member_remove_power",
            Self::GroupNeededMemberRemovePower => "i_group_needed_member_remove_power",
            Self::PermissionModifyPower => "i_permission_modify_power",
            Self::PermissionModifyPowerIgnore => "b_permission_modify_power_ignore",
            Self::VirtualServerServerGroupDelete => "b_virtualserver_servergroup_delete",
            Self::VirtualServerChannelGroupDelete => "b_virtualserver_channelgroup_delete",
            Self::ClientPermissionModifyPower => "i_client_permission_modify_power",
            Self::ClientNeededPermissionModifyPower => "i_client_needed_permission_modify_power",
            Self::ClientMaxClonesUID => "i_client_max_clones_uid",
            Self::ClientMaxIdleTime => "i_client_max_idletime",
            Self::ClientMaxAvatarFileSize => "i_client_max_avatar_filesize",
            Self::ClientMaxChannelSubscriptions => "i_client_max_channel_subscriptions",
            Self::ClientIsPrioritySpeaker => "b_client_is_priority_speaker",
            Self::ClientSkipChannelGroupPermissions => "b_client_skip_channelgroup_permissions",
            Self::ClientForcePushToTalk => "b_client_force_push_to_talk",
            Self::ClientIgnoreBans => "b_client_ignore_bans",
            Self::ClientIgnoreAntiflood => "b_client_ignore_antiflood",
            Self::ClientUseReservedSlot => "b_client_use_reserved_slot",
            Self::ClientUseChannelCommander => "b_client_use_channel_commander",
            Self::ClientRequestTalker => "b_client_request_talker",
            Self::ClientAvatarDeleteOther => "b_client_avatar_delete_other",
            Self::ClientIsSticky => "b_client_is_sticky",
            Self::ClientIgnoreSticky => "b_client_ignore_sticky",
            Self::ClientInfoView => "b_client_info_view",
            Self::ClientPermissionOverviewView => "b_client_permissionoverview_view",
            Self::ClientPermissionOverviewOwn => "b_client_permissionoverview_own",
            Self::ClientRemoteAddressView => "b_client_remoteaddress_view",
            Self::ClientServerQueryViewPower => "i_client_serverquery_view_power",
            Self::ClientNeededServerQueryViewPower => "i_client_needed_serverquery_view_power",
            Self::ClientCustomInfoView => "b_client_custom_info_view",
            Self::ClientKickFromServerPower => "i_client_kick_from_server_power",
            Self::ClientNeededKickFromServerPower => "i_client_needed_kick_from_server_power",
            Self::ClientKickFromChannelPower => "i_client_kick_from_channel_power",
            Self::ClientNeededKickFromChannelPower => "i_client_needed_kick_from_channel_power",
            Self::ClientBanPower => "i_client_ban_power",
            Self::ClientNeededBanPower => "i_client_needed_ban_power",
            Self::ClientMovePower => "i_client_move_power",
            Self::ClientNeededMovePower => "i_client_needed_move_power",
            Self::ClientComplainPower => "i_client_complain_power",
            Self::ClientNeededComplainPower => "i_client_needed_complain_power",
            Self::ClientComplainList => "b_client_complain_list",
            Self::ClientComplainDeleteOwn => "b_client_complain_delete_own",
            Self::ClientComplainDelete => "b_client_complain_delete",
            Self::ClientBanList => "b_client_ban_list",
            Self::ClientBanCreate => "b_client_ban_create",
            Self::ClientBanDeleteOwn => "b_client_ban_delete_own",
            Self::ClientBanDelete => "b_client_ban_delete",
            Self::ClientBanMaxBanTime => "i_client_ban_max_bantime",
            Self::ChannelTextMessageDelete => "b_channel_textmessage_delete",
            Self::ClientPrivateTextMessagePower => "i_client_private_textmessage_power",
            Self::ClientNeededPrivateTextMessagePower => {
                "i_client_needed_private_textmessage_power"
            }
            Self::ClientServerTextMessageSend => "b_client_server_textmessage_send",
            Self::ClientChannelTextMessageSend => "b_client_channel_textmessage_send",
            Self::ClientOfflineTextMessageSend => "b_client_offline_textmessage_send",
            Self::ClientTalkPower => "i_client_talk_power",
            Self::ClientNeededTalkPower => "i_client_needed_talk_power",
            Self::ClientPokePower => "i_client_poke_power",
            Self::ClientNeededPokePower => "i_client_needed_poke_power",
            Self::ClientSetFlagTalker => "b_client_set_flag_talker",
            Self::ClientWhisperPower => "i_client_whisper_power",
            Self::ClientNeededWhisperPower => "i_client_needed_whisper_power",
            Self::ClientModifyDescription => "b_client_modify_description",
            Self::ClientModifyOwnDescription => "b_client_modify_own_description",
            Self::ClientModifyDBProperties => "b_client_modify_dbproperties",
            Self::ClientDeleteDBProperties => "b_client_delete_dbproperties",
            Self::ClientCreateModifyServerQueryLogin => "b_client_create_modify_serverquery_login",
            Self::FTIgnorePassword => "b_ft_ignore_password",
            Self::FTTransferList => "b_ft_transfer_list",
            Self::FTFileUploadPower => "i_ft_file_upload_power",
            Self::FTNeededFileUploadPower => "i_ft_needed_file_upload_power",
            Self::FTFileDownloadPower => "i_ft_file_download_power",
            Self::FTNeededFileDownloadPower => "i_ft_needed_file_download_power",
            Self::FTFileDeletePower => "i_ft_file_delete_power",
            Self::FTNeededFileDeletePower => "i_ft_needed_file_delete_power",
            Self::FTFileRenamePower => "i_ft_file_rename_power",
            Self::FTNeededFileRenamePower => "i_ft_needed_file_rename_power",
            Self::FTFileBrowsePower => "i_ft_file_browse_power",
            Self::FTNeededFileBrowsePower => "i_ft_needed_file_browse_power",
            Self::FTDirectoryCreatePower => "i_ft_directory_create_power",
            Self::FTNeededDirectoryCreatePower => "i_ft_needed_directory_create_power",
            Self::FTQuotaMBDownloadPerClient => "i_ft_quota_mb_download_per_client",
            Self::FTQuotaMBUploadPerClient => "i_ft_quota_mb_upload_per_client",
            Self::FTStorageMBPerClient => "i_ft_storage_mb_per_client",
            Self::FTMaxFileSizeMB => "i_ft_max_file_size_mb",
            Self::NeededModifyPowerServerInstanceHelpView => {
                "i_needed_modify_power_serverinstance_help_view"
            }
            Self::NeededModifyPowerServerInstanceInfoView => {
                "i_needed_modify_power_serverinstance_info_view"
            }
            Self::NeededModifyPowerServerInstanceVirtualServerList => {
                "i_needed_modify_power_serverinstance_virtualserver_list"
            }
            Self::NeededModifyPowerServerInstanceBindingList => {
                "i_needed_modify_power_serverinstance_binding_list"
            }
            Self::NeededModifyPowerServerInstancePermissionList => {
                "i_needed_modify_power_serverinstance_permission_list"
            }
            Self::NeededModifyPowerServerInstancePermissionFind => {
                "i_needed_modify_power_serverinstance_permission_find"
            }
            Self::NeededModifyPowerVirtualServerCreate => {
                "i_needed_modify_power_virtualserver_create"
            }
            Self::NeededModifyPowerVirtualServerDelete => {
                "i_needed_modify_power_virtualserver_delete"
            }
            Self::NeededModifyPowerVirtualServerStartAny => {
                "i_needed_modify_power_virtualserver_start_any"
            }
            Self::NeededModifyPowerVirtualServerStopAny => {
                "i_needed_modify_power_virtualserver_stop_any"
            }
            Self::NeededModifyPowerVirtualServerChangeMachineID => {
                "i_needed_modify_power_virtualserver_change_machine_id"
            }
            Self::NeededModifyPowerVirtualServerChangeTemplate => {
                "i_needed_modify_power_virtualserver_change_template"
            }
            Self::NeededModifyPowerServerQueryLogin => "i_needed_modify_power_serverquery_login",
            Self::NeededModifyPowerServerQueryLoginCreate => {
                "i_needed_modify_power_serverquery_login_create"
            }
            Self::NeededModifyPowerServerQueryLoginDelete => {
                "i_needed_modify_power_serverquery_login_delete"
            }
            Self::NeededModifyPowerServerQueryLoginList => {
                "i_needed_modify_power_serverquery_login_list"
            }
            Self::NeededModifyPowerServerInstanceTextMessageSend => {
                "i_needed_modify_power_serverinstance_textmessage_send"
            }
            Self::NeededModifyPowerServerInstanceLogView => {
                "i_needed_modify_power_serverinstance_log_view"
            }
            Self::NeededModifyPowerServerInstanceLogAdd => {
                "i_needed_modify_power_serverinstance_log_add"
            }
            Self::NeededModifyPowerServerInstanceStop => {
                "i_needed_modify_power_serverinstance_stop"
            }
            Self::NeededModifyPowerServerInstanceLicenseSignMessage => {
                "i_needed_modify_power_serverinstance_licensesign_message"
            }
            Self::NeededModifyPowerServerInstanceModifySettings => {
                "i_needed_modify_power_serverinstance_modify_settings"
            }
            Self::NeededModifyPowerServerInstanceModifyQueryGroup => {
                "i_needed_modify_power_serverinstance_modify_querygroup"
            }
            Self::NeededModifyPowerServerInstanceModifyTemplates => {
                "i_needed_modify_power_serverinstance_modify_templates"
            }
            Self::NeededModifyPowerVirtualServerSelect => {
                "i_needed_modify_power_virtualserver_select"
            }
            Self::NeededModifyPowerVirtualServerInfoView => {
                "i_needed_modify_power_virtualserver_info_view"
            }
            Self::NeededModifyPowerVirtualServerConnectionInfoView => {
                "i_needed_modify_power_virtualserver_connectioninfo_view"
            }
            Self::NeededModifyPowerVirtualServerChannelList => {
                "i_needed_modify_power_virtualserver_channel_list"
            }
            Self::NeededModifyPowerVirtualServerChannelSearch => {
                "i_needed_modify_power_virtualserver_channel_search"
            }
            Self::NeededModifyPowerVirtualServerClientList => {
                "i_needed_modify_power_virtualserver_client_list"
            }
            Self::NeededModifyPowerVirtualServerClientSearch => {
                "i_needed_modify_power_virtualserver_client_search"
            }
            Self::NeededModifyPowerVirtualServerClientDBList => {
                "i_needed_modify_power_virtualserver_client_dblist"
            }
            Self::NeededModifyPowerVirtualServerClientDBSearch => {
                "i_needed_modify_power_virtualserver_client_dbsearch"
            }
            Self::NeededModifyPowerVirtualServerClientDBInfo => {
                "i_needed_modify_power_virtualserver_client_dbinfo"
            }
            Self::NeededModifyPowerVirtualServerPermissionFind => {
                "i_needed_modify_power_virtualserver_permission_find"
            }
            Self::NeededModifyPowerVirtualServerCustomSearch => {
                "i_needed_modify_power_virtualserver_custom_search"
            }
            Self::NeededModifyPowerVirtualServerStart => {
                "i_needed_modify_power_virtualserver_start"
            }
            Self::NeededModifyPowerVirtualServerStop => "i_needed_modify_power_virtualserver_stop",
            Self::NeededModifyPowerVirtualServerTokenList => {
                "i_needed_modify_power_virtualserver_token_list"
            }
            Self::NeededModifyPowerVirtualServerTokenAdd => {
                "i_needed_modify_power_virtualserver_token_add"
            }
            Self::NeededModifyPowerVirtualServerTokenUse => {
                "i_needed_modify_power_virtualserver_token_use"
            }
            Self::NeededModifyPowerVirtualServerTokenDelete => {
                "i_needed_modify_power_virtualserver_token_delete"
            }
            Self::NeededModifyPowerVirtualServerAPIKeyAdd => {
                "i_needed_modify_power_virtualserver_apikey_add"
            }
            Self::NeededModifyPowerVirtualServerAPIKeyManage => {
                "i_needed_modify_power_virtualserver_apikey_manage"
            }
            Self::NeededModifyPowerVirtualServerLogView => {
                "i_needed_modify_power_virtualserver_log_view"
            }
            Self::NeededModifyPowerVirtualServerLogAdd => {
                "i_needed_modify_power_virtualserver_log_add"
            }
            Self::NeededModifyPowerVirtualServerJoinIgnorePassword => {
                "i_needed_modify_power_virtualserver_join_ignore_password"
            }
            Self::NeededModifyPowerVirtualServerNotifyRegister => {
                "i_needed_modify_power_virtualserver_notify_register"
            }
            Self::NeededModifyPowerVirtualServerNotifyUnregister => {
                "i_needed_modify_power_virtualserver_notify_unregister"
            }
            Self::NeededModifyPowerVirtualServerSnapshotCreate => {
                "i_needed_modify_power_virtualserver_snapshot_create"
            }
            Self::NeededModifyPowerVirtualServerSnapshotDeploy => {
                "i_needed_modify_power_virtualserver_snapshot_deploy"
            }
            Self::NeededModifyPowerVirtualServerPermissionReset => {
                "i_needed_modify_power_virtualserver_permission_reset"
            }
            Self::NeededModifyPowerVirtualServerCanonicalNameManage => {
                "i_needed_modify_power_virtualserver_canonical_name_manage"
            }
            Self::NeededModifyPowerVirtualServerModifyName => {
                "i_needed_modify_power_virtualserver_modify_name"
            }
            Self::NeededModifyPowerVirtualServerModifyWelcomeMessage => {
                "i_needed_modify_power_virtualserver_modify_welcomemessage"
            }
            Self::NeededModifyPowerVirtualServerModifyMaxClients => {
                "i_needed_modify_power_virtualserver_modify_maxclients"
            }
            Self::NeededModifyPowerVirtualServerModifyReservedSlots => {
                "i_needed_modify_power_virtualserver_modify_reserved_slots"
            }
            Self::NeededModifyPowerVirtualServerModifyPassword => {
                "i_needed_modify_power_virtualserver_modify_password"
            }
            Self::NeededModifyPowerVirtualServerModifyDefaultServerGroup => {
                "i_needed_modify_power_virtualserver_modify_default_servergroup"
            }
            Self::NeededModifyPowerVirtualServerModifyDefaultChannelGroup => {
                "i_needed_modify_power_virtualserver_modify_default_channelgroup"
            }
            Self::NeededModifyPowerVirtualServerModifyDefaultChannelAdminGroup => {
                "i_needed_modify_power_virtualserver_modify_default_channeladmingroup"
            }
            Self::NeededModifyPowerVirtualServerModifyChannelForcedSilence => {
                "i_needed_modify_power_virtualserver_modify_channel_forced_silence"
            }
            Self::NeededModifyPowerVirtualServerModifyComplain => {
                "i_needed_modify_power_virtualserver_modify_complain"
            }
            Self::NeededModifyPowerVirtualServerModifyAntiflood => {
                "i_needed_modify_power_virtualserver_modify_antiflood"
            }
            Self::NeededModifyPowerVirtualServerModifyFTSettings => {
                "i_needed_modify_power_virtualserver_modify_ft_settings"
            }
            Self::NeededModifyPowerVirtualServerModifyFTQuotas => {
                "i_needed_modify_power_virtualserver_modify_ft_quotas"
            }
            Self::NeededModifyPowerVirtualServerModifyHostMessage => {
                "i_needed_modify_power_virtualserver_modify_hostmessage"
            }
            Self::NeededModifyPowerVirtualServerModifyHostBanner => {
                "i_needed_modify_power_virtualserver_modify_hostbanner"
            }
            Self::NeededModifyPowerVirtualServerModifyHostButton => {
                "i_needed_modify_power_virtualserver_modify_hostbutton"
            }
            Self::NeededModifyPowerVirtualServerModifyPort => {
                "i_needed_modify_power_virtualserver_modify_port"
            }
            Self::NeededModifyPowerVirtualServerModifyAutoStart => {
                "i_needed_modify_power_virtualserver_modify_autostart"
            }
            Self::NeededModifyPowerVirtualServerModifyNeededIdentitySecurityLevel => {
                "i_needed_modify_power_virtualserver_modify_needed_identity_security_level"
            }
            Self::NeededModifyPowerVirtualServerModifyPrioritySpeakerDimmModificator => {
                "i_needed_modify_power_virtualserver_modify_priority_speaker_dimm_modificator"
            }
            Self::NeededModifyPowerVirtualServerModifyLogSettings => {
                "i_needed_modify_power_virtualserver_modify_log_settings"
            }
            Self::NeededModifyPowerVirtualServerModifyMinClientVersion => {
                "i_needed_modify_power_virtualserver_modify_min_client_version"
            }
            Self::NeededModifyPowerVirtualServerModifyIconID => {
                "i_needed_modify_power_virtualserver_modify_icon_id"
            }
            Self::NeededModifyPowerVirtualServerModifyWebList => {
                "i_needed_modify_power_virtualserver_modify_weblist"
            }
            Self::NeededModifyPowerVirtualServerModifyCodecEncryptionMode => {
                "i_needed_modify_power_virtualserver_modify_codec_encryption_mode"
            }
            Self::NeededModifyPowerVirtualServerModifyTemporaryPasswords => {
                "i_needed_modify_power_virtualserver_modify_temporary_passwords"
            }
            Self::NeededModifyPowerVirtualServerModifyTemporaryPasswordsOwn => {
                "i_needed_modify_power_virtualserver_modify_temporary_passwords_own"
            }
            Self::NeededModifyPowerVirtualServerModifyChannelTempDeleteDelayDefault => {
                "i_needed_modify_power_virtualserver_modify_channel_temp_delete_delay_default"
            }
            Self::NeededModifyPowerVirtualServerModifyNickname => {
                "i_needed_modify_power_virtualserver_modify_nickname"
            }
            Self::NeededModifyPowerVirtualServerModifyIntegrations => {
                "i_needed_modify_power_virtualserver_modify_integrations"
            }
            Self::NeededModifyPowerVirtualServerModifyMyTSIDConnect => {
                "i_needed_modify_power_virtualserver_modify_mytsid_connect"
            }
            Self::NeededModifyPowerChannelMinDepth => "i_needed_modify_power_channel_min_depth",
            Self::NeededModifyPowerChannelMaxDepth => "i_needed_modify_power_channel_max_depth",
            Self::NeededModifyPowerChannelGroupInheritanceEnd => {
                "i_needed_modify_power_channel_group_inheritance_end"
            }
            Self::NeededModifyPowerChannelPermissionModifyPower => {
                "i_needed_modify_power_channel_permission_modify_power"
            }
            Self::NeededModifyPowerChannelNeededPermissionModifyPower => {
                "i_needed_modify_power_channel_needed_permission_modify_power"
            }
            Self::NeededModifyPowerChannelInfoView => "i_needed_modify_power_channel_info_view",
            Self::NeededModifyPowerChannelCreateChild => {
                "i_needed_modify_power_channel_create_child"
            }
            Self::NeededModifyPowerChannelCreatePermanent => {
                "i_needed_modify_power_channel_create_permanent"
            }
            Self::NeededModifyPowerChannelCreateSemiPermanent => {
                "i_needed_modify_power_channel_create_semi_permanent"
            }
            Self::NeededModifyPowerChannelCreateTemporary => {
                "i_needed_modify_power_channel_create_temporary"
            }
            Self::NeededModifyPowerChannelCreateWithTopic => {
                "i_needed_modify_power_channel_create_with_topic"
            }
            Self::NeededModifyPowerChannelCreateWithDescription => {
                "i_needed_modify_power_channel_create_with_description"
            }
            Self::NeededModifyPowerChannelCreateWithPassword => {
                "i_needed_modify_power_channel_create_with_password"
            }
            Self::NeededModifyPowerChannelCreateWithBanner => {
                "i_needed_modify_power_channel_create_with_banner"
            }
            Self::NeededModifyPowerChannelCreateModifyWithCodecOpusVoice => {
                "i_needed_modify_power_channel_create_modify_with_codec_opusvoice"
            }
            Self::NeededModifyPowerChannelCreateModifyWithCodecOpusMusic => {
                "i_needed_modify_power_channel_create_modify_with_codec_opusmusic"
            }
            Self::NeededModifyPowerChannelCreateModifyWithCodecMaxQuality => {
                "i_needed_modify_power_channel_create_modify_with_codec_maxquality"
            }
            Self::NeededModifyPowerChannelCreateModifyWithCodecLatencyFactorMin => {
                "i_needed_modify_power_channel_create_modify_with_codec_latency_factor_min"
            }
            Self::NeededModifyPowerChannelCreateWithMaxClients => {
                "i_needed_modify_power_channel_create_with_maxclients"
            }
            Self::NeededModifyPowerChannelCreateWithMaxFamilyClients => {
                "i_needed_modify_power_channel_create_with_maxfamilyclients"
            }
            Self::NeededModifyPowerChannelCreateWithSortOrder => {
                "i_needed_modify_power_channel_create_with_sortorder"
            }
            Self::NeededModifyPowerChannelCreateWithDefault => {
                "i_needed_modify_power_channel_create_with_default"
            }
            Self::NeededModifyPowerChannelCreateWithNeededTalkPower => {
                "i_needed_modify_power_channel_create_with_needed_talk_power"
            }
            Self::NeededModifyPowerChannelCreateModifyWithForcePassword => {
                "i_needed_modify_power_channel_create_modify_with_force_password"
            }
            Self::NeededModifyPowerChannelCreateModifyWithTempDeleteDelay => {
                "i_needed_modify_power_channel_create_modify_with_temp_delete_delay"
            }
            Self::NeededModifyPowerChannelModifyParent => {
                "i_needed_modify_power_channel_modify_parent"
            }
            Self::NeededModifyPowerChannelModifyMakeDefault => {
                "i_needed_modify_power_channel_modify_make_default"
            }
            Self::NeededModifyPowerChannelModifyMakePermanent => {
                "i_needed_modify_power_channel_modify_make_permanent"
            }
            Self::NeededModifyPowerChannelModifyMakeSemiPermanent => {
                "i_needed_modify_power_channel_modify_make_semi_permanent"
            }
            Self::NeededModifyPowerChannelModifyMakeTemporary => {
                "i_needed_modify_power_channel_modify_make_temporary"
            }
            Self::NeededModifyPowerChannelModifyName => "i_needed_modify_power_channel_modify_name",
            Self::NeededModifyPowerChannelModifyTopic => {
                "i_needed_modify_power_channel_modify_topic"
            }
            Self::NeededModifyPowerChannelModifyDescription => {
                "i_needed_modify_power_channel_modify_description"
            }
            Self::NeededModifyPowerChannelModifyPassword => {
                "i_needed_modify_power_channel_modify_password"
            }
            Self::NeededModifyPowerChannelModifyBanner => {
                "i_needed_modify_power_channel_modify_banner"
            }
            Self::NeededModifyPowerChannelModifyCodec => {
                "i_needed_modify_power_channel_modify_codec"
            }
            Self::NeededModifyPowerChannelModifyCodecQuality => {
                "i_needed_modify_power_channel_modify_codec_quality"
            }
            Self::NeededModifyPowerChannelModifyCodecLatencyFactor => {
                "i_needed_modify_power_channel_modify_codec_latency_factor"
            }
            Self::NeededModifyPowerChannelModifyMaxClients => {
                "i_needed_modify_power_channel_modify_maxclients"
            }
            Self::NeededModifyPowerChannelModifyMaxFamilyClients => {
                "i_needed_modify_power_channel_modify_maxfamilyclients"
            }
            Self::NeededModifyPowerChannelModifySortOrder => {
                "i_needed_modify_power_channel_modify_sortorder"
            }
            Self::NeededModifyPowerChannelModifyNeededTalkPower => {
                "i_needed_modify_power_channel_modify_needed_talk_power"
            }
            Self::NeededModifyPowerChannelModifyPower => {
                "i_needed_modify_power_channel_modify_power"
            }
            Self::NeededModifyPowerChannelNeededModifyPower => {
                "i_needed_modify_power_channel_needed_modify_power"
            }
            Self::NeededModifyPowerChannelModifyMakeCodecEncrypted => {
                "i_needed_modify_power_channel_modify_make_codec_encrypted"
            }
            Self::NeededModifyPowerChannelModifyTempDeleteDelay => {
                "i_needed_modify_power_channel_modify_temp_delete_delay"
            }
            Self::NeededModifyPowerChannelModifyFTQuotas => {
                "i_needed_modify_power_channel_modify_ft_quotas"
            }
            Self::NeededModifyPowerChannelDeletePermanent => {
                "i_needed_modify_power_channel_delete_permanent"
            }
            Self::NeededModifyPowerChannelDeleteSemiPermanent => {
                "i_needed_modify_power_channel_delete_semi_permanent"
            }
            Self::NeededModifyPowerChannelDeleteTemporary => {
                "i_needed_modify_power_channel_delete_temporary"
            }
            Self::NeededModifyPowerChannelDeleteFlagForce => {
                "i_needed_modify_power_channel_delete_flag_force"
            }
            Self::NeededModifyPowerChannelDeletePower => {
                "i_needed_modify_power_channel_delete_power"
            }
            Self::NeededModifyPowerChannelNeededDeletePower => {
                "i_needed_modify_power_channel_needed_delete_power"
            }
            Self::NeededModifyPowerChannelJoinPermanent => {
                "i_needed_modify_power_channel_join_permanent"
            }
            Self::NeededModifyPowerChannelJoinSemiPermanent => {
                "i_needed_modify_power_channel_join_semi_permanent"
            }
            Self::NeededModifyPowerChannelJoinTemporary => {
                "i_needed_modify_power_channel_join_temporary"
            }
            Self::NeededModifyPowerChannelJoinIgnorePassword => {
                "i_needed_modify_power_channel_join_ignore_password"
            }
            Self::NeededModifyPowerChannelJoinIgnoreMaxClients => {
                "i_needed_modify_power_channel_join_ignore_maxclients"
            }
            Self::NeededModifyPowerChannelJoinPower => "i_needed_modify_power_channel_join_power",
            Self::NeededModifyPowerChannelNeededJoinPower => {
                "i_needed_modify_power_channel_needed_join_power"
            }
            Self::NeededModifyPowerChannelSubscribePower => {
                "i_needed_modify_power_channel_subscribe_power"
            }
            Self::NeededModifyPowerChannelNeededSubscribePower => {
                "i_needed_modify_power_channel_needed_subscribe_power"
            }
            Self::NeededModifyPowerChannelDescriptionViewPower => {
                "i_needed_modify_power_channel_description_view_power"
            }
            Self::NeededModifyPowerChannelNeededDescriptionViewPower => {
                "i_needed_modify_power_channel_needed_description_view_power"
            }
            Self::NeededModifyPowerIconID => "i_needed_modify_power_icon_id",
            Self::NeededModifyPowerMaxIconFileSize => "i_needed_modify_power_max_icon_filesize",
            Self::NeededModifyPowerIconManage => "i_needed_modify_power_icon_manage",
            Self::NeededModifyPowerGroupIsPermanent => "i_needed_modify_power_group_is_permanent",
            Self::NeededModifyPowerGroupAutoUpdateType => {
                "i_needed_modify_power_group_auto_update_type"
            }
            Self::NeededModifyPowerGroupAutoUpdateMaxValue => {
                "i_needed_modify_power_group_auto_update_max_value"
            }
            Self::NeededModifyPowerGroupSortID => "i_needed_modify_power_group_sort_id",
            Self::NeededModifyPowerGroupShowNameInTree => {
                "i_needed_modify_power_group_show_name_in_tree"
            }
            Self::NeededModifyPowerVirtualServerServerGroupList => {
                "i_needed_modify_power_virtualserver_servergroup_list"
            }
            Self::NeededModifyPowerVirtualServerServerGroupPermissionList => {
                "i_needed_modify_power_virtualserver_servergroup_permission_list"
            }
            Self::NeededModifyPowerVirtualServerServerGroupClientList => {
                "i_needed_modify_power_virtualserver_servergroup_client_list"
            }
            Self::NeededModifyPowerVirtualServerChannelGroupList => {
                "i_needed_modify_power_virtualserver_channelgroup_list"
            }
            Self::NeededModifyPowerVirtualServerChannelGroupPermissionList => {
                "i_needed_modify_power_virtualserver_channelgroup_permission_list"
            }
            Self::NeededModifyPowerVirtualServerChannelGroupClientList => {
                "i_needed_modify_power_virtualserver_channelgroup_client_list"
            }
            Self::NeededModifyPowerVirtualServerClientPermissionList => {
                "i_needed_modify_power_virtualserver_client_permission_list"
            }
            Self::NeededModifyPowerVirtualServerChannelPermissionList => {
                "i_needed_modify_power_virtualserver_channel_permission_list"
            }
            Self::NeededModifyPowerVirtualServerChannelClientPermissionList => {
                "i_needed_modify_power_virtualserver_channelclient_permission_list"
            }
            Self::NeededModifyPowerVirtualServerServerGroupCreate => {
                "i_needed_modify_power_virtualserver_servergroup_create"
            }
            Self::NeededModifyPowerVirtualServerChannelGroupCreate => {
                "i_needed_modify_power_virtualserver_channelgroup_create"
            }
            Self::NeededModifyPowerGroupModifyPower => "i_needed_modify_power_group_modify_power",
            Self::NeededModifyPowerGroupNeededModifyPower => {
                "i_needed_modify_power_group_needed_modify_power"
            }
            Self::NeededModifyPowerGroupMemberAddPower => {
                "i_needed_modify_power_group_member_add_power"
            }
            Self::NeededModifyPowerGroupNeededMemberAddPower => {
                "i_needed_modify_power_group_needed_member_add_power"
            }
            Self::NeededModifyPowerGroupMemberRemovePower => {
                "i_needed_modify_power_group_member_remove_power"
            }
            Self::NeededModifyPowerGroupNeededMemberRemovePower => {
                "i_needed_modify_power_group_needed_member_remove_power"
            }
            Self::NeededModifyPowerPermissionModifyPower => {
                "i_needed_modify_power_permission_modify_power"
            }
            Self::NeededModifyPowerPermissionModifyPowerIgnore => {
                "i_needed_modify_power_permission_modify_power_ignore"
            }
            Self::NeededModifyPowerVirtualServerServerGroupDelete => {
                "i_needed_modify_power_virtualserver_servergroup_delete"
            }
            Self::NeededModifyPowerVirtualServerChannelGroupDelete => {
                "i_needed_modify_power_virtualserver_channelgroup_delete"
            }
            Self::NeededModifyPowerClientPermissionModifyPower => {
                "i_needed_modify_power_client_permission_modify_power"
            }
            Self::NeededModifyPowerClientNeededPermissionModifyPower => {
                "i_needed_modify_power_client_needed_permission_modify_power"
            }
            Self::NeededModifyPowerClientMaxClonesUID => {
                "i_needed_modify_power_client_max_clones_uid"
            }
            Self::NeededModifyPowerClientMaxIdleTime => "i_needed_modify_power_client_max_idletime",
            Self::NeededModifyPowerClientMaxAvatarFileSize => {
                "i_needed_modify_power_client_max_avatar_filesize"
            }
            Self::NeededModifyPowerClientMaxChannelSubscriptions => {
                "i_needed_modify_power_client_max_channel_subscriptions"
            }
            Self::NeededModifyPowerClientIsPrioritySpeaker => {
                "i_needed_modify_power_client_is_priority_speaker"
            }
            Self::NeededModifyPowerClientSkipChannelGroupPermissions => {
                "i_needed_modify_power_client_skip_channelgroup_permissions"
            }
            Self::NeededModifyPowerClientForcePushToTalk => {
                "i_needed_modify_power_client_force_push_to_talk"
            }
            Self::NeededModifyPowerClientIgnoreBans => "i_needed_modify_power_client_ignore_bans",
            Self::NeededModifyPowerClientIgnoreAntiflood => {
                "i_needed_modify_power_client_ignore_antiflood"
            }
            Self::NeededModifyPowerClientUseReservedSlot => {
                "i_needed_modify_power_client_use_reserved_slot"
            }
            Self::NeededModifyPowerClientUseChannelCommander => {
                "i_needed_modify_power_client_use_channel_commander"
            }
            Self::NeededModifyPowerClientRequestTalker => {
                "i_needed_modify_power_client_request_talker"
            }
            Self::NeededModifyPowerClientAvatarDeleteOther => {
                "i_needed_modify_power_client_avatar_delete_other"
            }
            Self::NeededModifyPowerClientIsSticky => "i_needed_modify_power_client_is_sticky",
            Self::NeededModifyPowerClientIgnoreSticky => {
                "i_needed_modify_power_client_ignore_sticky"
            }
            Self::NeededModifyPowerClientInfoView => "i_needed_modify_power_client_info_view",
            Self::NeededModifyPowerClientPermissionOverviewView => {
                "i_needed_modify_power_client_permissionoverview_view"
            }
            Self::NeededModifyPowerClientPermissionOverviewOwn => {
                "i_needed_modify_power_client_permissionoverview_own"
            }
            Self::NeededModifyPowerClientRemoteAddressView => {
                "i_needed_modify_power_client_remoteaddress_view"
            }
            Self::NeededModifyPowerClientServerQueryViewPower => {
                "i_needed_modify_power_client_serverquery_view_power"
            }
            Self::NeededModifyPowerClientNeededServerQueryViewPower => {
                "i_needed_modify_power_client_needed_serverquery_view_power"
            }
            Self::NeededModifyPowerClientCustomInfoView => {
                "i_needed_modify_power_client_custom_info_view"
            }
            Self::NeededModifyPowerClientKickFromServerPower => {
                "i_needed_modify_power_client_kick_from_server_power"
            }
            Self::NeededModifyPowerClientNeededKickFromServerPower => {
                "i_needed_modify_power_client_needed_kick_from_server_power"
            }
            Self::NeededModifyPowerClientKickFromChannelPower => {
                "i_needed_modify_power_client_kick_from_channel_power"
            }
            Self::NeededModifyPowerClientNeededKickFromChannelPower => {
                "i_needed_modify_power_client_needed_kick_from_channel_power"
            }
            Self::NeededModifyPowerClientBanPower => "i_needed_modify_power_client_ban_power",
            Self::NeededModifyPowerClientNeededBanPower => {
                "i_needed_modify_power_client_needed_ban_power"
            }
            Self::NeededModifyPowerClientMovePower => "i_needed_modify_power_client_move_power",
            Self::NeededModifyPowerClientNeededMovePower => {
                "i_needed_modify_power_client_needed_move_power"
            }
            Self::NeededModifyPowerClientComplainPower => {
                "i_needed_modify_power_client_complain_power"
            }
            Self::NeededModifyPowerClientNeededComplainPower => {
                "i_needed_modify_power_client_needed_complain_power"
            }
            Self::NeededModifyPowerClientComplainList => {
                "i_needed_modify_power_client_complain_list"
            }
            Self::NeededModifyPowerClientComplainDeleteOwn => {
                "i_needed_modify_power_client_complain_delete_own"
            }
            Self::NeededModifyPowerClientComplainDelete => {
                "i_needed_modify_power_client_complain_delete"
            }
            Self::NeededModifyPowerClientBanList => "i_needed_modify_power_client_ban_list",
            Self::NeededModifyPowerClientBanCreate => "i_needed_modify_power_client_ban_create",
            Self::NeededModifyPowerClientBanDeleteOwn => {
                "i_needed_modify_power_client_ban_delete_own"
            }
            Self::NeededModifyPowerClientBanDelete => "i_needed_modify_power_client_ban_delete",
            Self::NeededModifyPowerClientBanMaxBanTime => {
                "i_needed_modify_power_client_ban_max_bantime"
            }
            Self::NeededModifyPowerChannelTextMessageDelete => {
                "i_needed_modify_power_channel_textmessage_delete"
            }
            Self::NeededModifyPowerClientPrivateTextMessagePower => {
                "i_needed_modify_power_client_private_textmessage_power"
            }
            Self::NeededModifyPowerClientNeededPrivateTextMessagePower => {
                "i_needed_modify_power_client_needed_private_textmessage_power"
            }
            Self::NeededModifyPowerClientServerTextMessageSend => {
                "i_needed_modify_power_client_server_textmessage_send"
            }
            Self::NeededModifyPowerClientChannelTextMessageSend => {
                "i_needed_modify_power_client_channel_textmessage_send"
            }
            Self::NeededModifyPowerClientOfflineTextMessageSend => {
                "i_needed_modify_power_client_offline_textmessage_send"
            }
            Self::NeededModifyPowerClientTalkPower => "i_needed_modify_power_client_talk_power",
            Self::NeededModifyPowerClientNeededTalkPower => {
                "i_needed_modify_power_client_needed_talk_power"
            }
            Self::NeededModifyPowerClientPokePower => "i_needed_modify_power_client_poke_power",
            Self::NeededModifyPowerClientNeededPokePower => {
                "i_needed_modify_power_client_needed_poke_power"
            }
            Self::NeededModifyPowerClientSetFlagTalker => {
                "i_needed_modify_power_client_set_flag_talker"
            }
            Self::NeededModifyPowerClientWhisperPower => {
                "i_needed_modify_power_client_whisper_power"
            }
            Self::NeededModifyPowerClientNeededWhisperPower => {
                "i_needed_modify_power_client_needed_whisper_power"
            }
            Self::NeededModifyPowerClientModifyDescription => {
                "i_needed_modify_power_client_modify_description"
            }
            Self::NeededModifyPowerClientModifyOwnDescription => {
                "i_needed_modify_power_client_modify_own_description"
            }
            Self::NeededModifyPowerClientModifyDBProperties => {
                "i_needed_modify_power_client_modify_dbproperties"
            }
            Self::NeededModifyPowerClientDeleteDBProperties => {
                "i_needed_modify_power_client_delete_dbproperties"
            }
            Self::NeededModifyPowerClientCreateModifyServerQueryLogin => {
                "i_needed_modify_power_client_create_modify_serverquery_login"
            }
            Self::NeededModifyPowerFTIgnorePassword => "i_needed_modify_power_ft_ignore_password",
            Self::NeededModifyPowerFTTransferList => "i_needed_modify_power_ft_transfer_list",
            Self::NeededModifyPowerFTFileUploadPower => {
                "i_needed_modify_power_ft_file_upload_power"
            }
            Self::NeededModifyPowerFTNeededFileUploadPower => {
                "i_needed_modify_power_ft_needed_file_upload_power"
            }
            Self::NeededModifyPowerFTFileDownloadPower => {
                "i_needed_modify_power_ft_file_download_power"
            }
            Self::NeededModifyPowerFTNeededFileDownloadPower => {
                "i_needed_modify_power_ft_needed_file_download_power"
            }
            Self::NeededModifyPowerFTFileDeletePower => {
                "i_needed_modify_power_ft_file_delete_power"
            }
            Self::NeededModifyPowerFTNeededFileDeletePower => {
                "i_needed_modify_power_ft_needed_file_delete_power"
            }
            Self::NeededModifyPowerFTFileRenamePower => {
                "i_needed_modify_power_ft_file_rename_power"
            }
            Self::NeededModifyPowerFTNeededFileRenamePower => {
                "i_needed_modify_power_ft_needed_file_rename_power"
            }
            Self::NeededModifyPowerFTFileBrowsePower => {
                "i_needed_modify_power_ft_file_browse_power"
            }
            Self::NeededModifyPowerFTNeededFileBrowsePower => {
                "i_needed_modify_power_ft_needed_file_browse_power"
            }
            Self::NeededModifyPowerFTDirectoryCreatePower => {
                "i_needed_modify_power_ft_directory_create_power"
            }
            Self::NeededModifyPowerFTNeededDirectoryCreatePower => {
                "i_needed_modify_power_ft_needed_directory_create_power"
            }
            Self::NeededModifyPowerFTQuotaMBDownloadPerClient => {
                "i_needed_modify_power_ft_quota_mb_download_per_client"
            }
            Self::NeededModifyPowerFTQuotaMBUploadPerClient => {
                "i_needed_modify_power_ft_quota_mb_upload_per_client"
            }
            Self::NeededModifyPowerFTStorageMBPerClient => {
                "i_needed_modify_power_ft_storage_mb_per_client"
            }
            Self::NeededModifyPowerFTMaxFileSizeMB => "i_needed_modify_power_ft_max_file_size_mb",
        }
    }

    /// Look up a variant from its wire string.
    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "b_serverinstance_help_view" => Some(Self::ServerInstanceHelpView),
            "b_serverinstance_info_view" => Some(Self::ServerInstanceInfoView),
            "b_serverinstance_virtualserver_list" => Some(Self::ServerInstanceVirtualServerList),
            "b_serverinstance_binding_list" => Some(Self::ServerInstanceBindingList),
            "b_serverinstance_permission_list" => Some(Self::ServerInstancePermissionList),
            "b_serverinstance_permission_find" => Some(Self::ServerInstancePermissionFind),
            "b_virtualserver_create" => Some(Self::VirtualServerCreate),
            "b_virtualserver_delete" => Some(Self::VirtualServerDelete),
            "b_virtualserver_start_any" => Some(Self::VirtualServerStartAny),
            "b_virtualserver_stop_any" => Some(Self::VirtualServerStopAny),
            "b_virtualserver_change_machine_id" => Some(Self::VirtualServerChangeMachineID),
            "b_virtualserver_change_template" => Some(Self::VirtualServerChangeTemplate),
            "b_serverquery_login" => Some(Self::ServerQueryLogin),
            "b_serverquery_login_create" => Some(Self::ServerQueryLoginCreate),
            "b_serverquery_login_delete" => Some(Self::ServerQueryLoginDelete),
            "b_serverquery_login_list" => Some(Self::ServerQueryLoginList),
            "b_serverinstance_textmessage_send" => Some(Self::ServerInstanceTextMessageSend),
            "b_serverinstance_log_view" => Some(Self::ServerInstanceLogView),
            "b_serverinstance_log_add" => Some(Self::ServerInstanceLogAdd),
            "b_serverinstance_stop" => Some(Self::ServerInstanceStop),
            "b_serverinstance_licensesign_message" => Some(Self::ServerInstanceLicenseSignMessage),
            "b_serverinstance_modify_settings" => Some(Self::ServerInstanceModifySettings),
            "b_serverinstance_modify_querygroup" => Some(Self::ServerInstanceModifyQueryGroup),
            "b_serverinstance_modify_templates" => Some(Self::ServerInstanceModifyTemplates),
            "b_virtualserver_select" => Some(Self::VirtualServerSelect),
            "b_virtualserver_info_view" => Some(Self::VirtualServerInfoView),
            "b_virtualserver_connectioninfo_view" => Some(Self::VirtualServerConnectionInfoView),
            "b_virtualserver_channel_list" => Some(Self::VirtualServerChannelList),
            "b_virtualserver_channel_search" => Some(Self::VirtualServerChannelSearch),
            "b_virtualserver_client_list" => Some(Self::VirtualServerClientList),
            "b_virtualserver_client_search" => Some(Self::VirtualServerClientSearch),
            "b_virtualserver_client_dblist" => Some(Self::VirtualServerClientDBList),
            "b_virtualserver_client_dbsearch" => Some(Self::VirtualServerClientDBSearch),
            "b_virtualserver_client_dbinfo" => Some(Self::VirtualServerClientDBInfo),
            "b_virtualserver_permission_find" => Some(Self::VirtualServerPermissionFind),
            "b_virtualserver_custom_search" => Some(Self::VirtualServerCustomSearch),
            "b_virtualserver_start" => Some(Self::VirtualServerStart),
            "b_virtualserver_stop" => Some(Self::VirtualServerStop),
            "b_virtualserver_token_list" => Some(Self::VirtualServerTokenList),
            "b_virtualserver_token_add" => Some(Self::VirtualServerTokenAdd),
            "b_virtualserver_token_use" => Some(Self::VirtualServerTokenUse),
            "b_virtualserver_token_delete" => Some(Self::VirtualServerTokenDelete),
            "b_virtualserver_apikey_add" => Some(Self::VirtualServerAPIKeyAdd),
            "b_virtualserver_apikey_manage" => Some(Self::VirtualServerAPIKeyManage),
            "b_virtualserver_log_view" => Some(Self::VirtualServerLogView),
            "b_virtualserver_log_add" => Some(Self::VirtualServerLogAdd),
            "b_virtualserver_join_ignore_password" => Some(Self::VirtualServerJoinIgnorePassword),
            "b_virtualserver_notify_register" => Some(Self::VirtualServerNotifyRegister),
            "b_virtualserver_notify_unregister" => Some(Self::VirtualServerNotifyUnregister),
            "b_virtualserver_snapshot_create" => Some(Self::VirtualServerSnapshotCreate),
            "b_virtualserver_snapshot_deploy" => Some(Self::VirtualServerSnapshotDeploy),
            "b_virtualserver_permission_reset" => Some(Self::VirtualServerPermissionReset),
            "b_virtualserver_canonical_name_manage" => Some(Self::VirtualServerCanonicalNameManage),
            "b_virtualserver_modify_name" => Some(Self::VirtualServerModifyName),
            "b_virtualserver_modify_welcomemessage" => {
                Some(Self::VirtualServerModifyWelcomeMessage)
            }
            "b_virtualserver_modify_maxclients" => Some(Self::VirtualServerModifyMaxClients),
            "b_virtualserver_modify_reserved_slots" => Some(Self::VirtualServerModifyReservedSlots),
            "b_virtualserver_modify_password" => Some(Self::VirtualServerModifyPassword),
            "b_virtualserver_modify_default_servergroup" => {
                Some(Self::VirtualServerModifyDefaultServerGroup)
            }
            "b_virtualserver_modify_default_channelgroup" => {
                Some(Self::VirtualServerModifyDefaultChannelGroup)
            }
            "b_virtualserver_modify_default_channeladmingroup" => {
                Some(Self::VirtualServerModifyDefaultChannelAdminGroup)
            }
            "b_virtualserver_modify_channel_forced_silence" => {
                Some(Self::VirtualServerModifyChannelForcedSilence)
            }
            "b_virtualserver_modify_complain" => Some(Self::VirtualServerModifyComplain),
            "b_virtualserver_modify_antiflood" => Some(Self::VirtualServerModifyAntiflood),
            "b_virtualserver_modify_ft_settings" => Some(Self::VirtualServerModifyFTSettings),
            "b_virtualserver_modify_ft_quotas" => Some(Self::VirtualServerModifyFTQuotas),
            "b_virtualserver_modify_hostmessage" => Some(Self::VirtualServerModifyHostMessage),
            "b_virtualserver_modify_hostbanner" => Some(Self::VirtualServerModifyHostBanner),
            "b_virtualserver_modify_hostbutton" => Some(Self::VirtualServerModifyHostButton),
            "b_virtualserver_modify_port" => Some(Self::VirtualServerModifyPort),
            "b_virtualserver_modify_autostart" => Some(Self::VirtualServerModifyAutoStart),
            "b_virtualserver_modify_needed_identity_security_level" => {
                Some(Self::VirtualServerModifyNeededIdentitySecurityLevel)
            }
            "b_virtualserver_modify_priority_speaker_dimm_modificator" => {
                Some(Self::VirtualServerModifyPrioritySpeakerDimmModificator)
            }
            "b_virtualserver_modify_log_settings" => Some(Self::VirtualServerModifyLogSettings),
            "b_virtualserver_modify_min_client_version" => {
                Some(Self::VirtualServerModifyMinClientVersion)
            }
            "b_virtualserver_modify_icon_id" => Some(Self::VirtualServerModifyIconID),
            "b_virtualserver_modify_weblist" => Some(Self::VirtualServerModifyWebList),
            "b_virtualserver_modify_codec_encryption_mode" => {
                Some(Self::VirtualServerModifyCodecEncryptionMode)
            }
            "b_virtualserver_modify_temporary_passwords" => {
                Some(Self::VirtualServerModifyTemporaryPasswords)
            }
            "b_virtualserver_modify_temporary_passwords_own" => {
                Some(Self::VirtualServerModifyTemporaryPasswordsOwn)
            }
            "b_virtualserver_modify_channel_temp_delete_delay_default" => {
                Some(Self::VirtualServerModifyChannelTempDeleteDelayDefault)
            }
            "b_virtualserver_modify_nickname" => Some(Self::VirtualServerModifyNickname),
            "b_virtualserver_modify_integrations" => Some(Self::VirtualServerModifyIntegrations),
            "b_virtualserver_modify_mytsid_connect" => Some(Self::VirtualServerModifyMyTSIDConnect),
            "i_channel_min_depth" => Some(Self::ChannelMinDepth),
            "i_channel_max_depth" => Some(Self::ChannelMaxDepth),
            "b_channel_group_inheritance_end" => Some(Self::ChannelGroupInheritanceEnd),
            "i_channel_permission_modify_power" => Some(Self::ChannelPermissionModifyPower),
            "i_channel_needed_permission_modify_power" => {
                Some(Self::ChannelNeededPermissionModifyPower)
            }
            "b_channel_info_view" => Some(Self::ChannelInfoView),
            "b_channel_create_child" => Some(Self::ChannelCreateChild),
            "b_channel_create_permanent" => Some(Self::ChannelCreatePermanent),
            "b_channel_create_semi_permanent" => Some(Self::ChannelCreateSemiPermanent),
            "b_channel_create_temporary" => Some(Self::ChannelCreateTemporary),
            "b_channel_create_with_topic" => Some(Self::ChannelCreateWithTopic),
            "b_channel_create_with_description" => Some(Self::ChannelCreateWithDescription),
            "b_channel_create_with_password" => Some(Self::ChannelCreateWithPassword),
            "b_channel_create_with_banner" => Some(Self::ChannelCreateWithBanner),
            "b_channel_create_modify_with_codec_opusvoice" => {
                Some(Self::ChannelCreateModifyWithCodecOpusVoice)
            }
            "b_channel_create_modify_with_codec_opusmusic" => {
                Some(Self::ChannelCreateModifyWithCodecOpusMusic)
            }
            "i_channel_create_modify_with_codec_maxquality" => {
                Some(Self::ChannelCreateModifyWithCodecMaxQuality)
            }
            "i_channel_create_modify_with_codec_latency_factor_min" => {
                Some(Self::ChannelCreateModifyWithCodecLatencyFactorMin)
            }
            "b_channel_create_with_maxclients" => Some(Self::ChannelCreateWithMaxClients),
            "b_channel_create_with_maxfamilyclients" => {
                Some(Self::ChannelCreateWithMaxFamilyClients)
            }
            "b_channel_create_with_sortorder" => Some(Self::ChannelCreateWithSortOrder),
            "b_channel_create_with_default" => Some(Self::ChannelCreateWithDefault),
            "b_channel_create_with_needed_talk_power" => {
                Some(Self::ChannelCreateWithNeededTalkPower)
            }
            "b_channel_create_modify_with_force_password" => {
                Some(Self::ChannelCreateModifyWithForcePassword)
            }
            "i_channel_create_modify_with_temp_delete_delay" => {
                Some(Self::ChannelCreateModifyWithTempDeleteDelay)
            }
            "b_channel_modify_parent" => Some(Self::ChannelModifyParent),
            "b_channel_modify_make_default" => Some(Self::ChannelModifyMakeDefault),
            "b_channel_modify_make_permanent" => Some(Self::ChannelModifyMakePermanent),
            "b_channel_modify_make_semi_permanent" => Some(Self::ChannelModifyMakeSemiPermanent),
            "b_channel_modify_make_temporary" => Some(Self::ChannelModifyMakeTemporary),
            "b_channel_modify_name" => Some(Self::ChannelModifyName),
            "b_channel_modify_topic" => Some(Self::ChannelModifyTopic),
            "b_channel_modify_description" => Some(Self::ChannelModifyDescription),
            "b_channel_modify_password" => Some(Self::ChannelModifyPassword),
            "b_channel_modify_banner" => Some(Self::ChannelModifyBanner),
            "b_channel_modify_codec" => Some(Self::ChannelModifyCodec),
            "b_channel_modify_codec_quality" => Some(Self::ChannelModifyCodecQuality),
            "b_channel_modify_codec_latency_factor" => Some(Self::ChannelModifyCodecLatencyFactor),
            "b_channel_modify_maxclients" => Some(Self::ChannelModifyMaxClients),
            "b_channel_modify_maxfamilyclients" => Some(Self::ChannelModifyMaxFamilyClients),
            "b_channel_modify_sortorder" => Some(Self::ChannelModifySortOrder),
            "b_channel_modify_needed_talk_power" => Some(Self::ChannelModifyNeededTalkPower),
            "i_channel_modify_power" => Some(Self::ChannelModifyPower),
            "i_channel_needed_modify_power" => Some(Self::ChannelNeededModifyPower),
            "b_channel_modify_make_codec_encrypted" => Some(Self::ChannelModifyMakeCodecEncrypted),
            "b_channel_modify_temp_delete_delay" => Some(Self::ChannelModifyTempDeleteDelay),
            "b_channel_modify_ft_quotas" => Some(Self::ChannelModifyFTQuotas),
            "b_channel_delete_permanent" => Some(Self::ChannelDeletePermanent),
            "b_channel_delete_semi_permanent" => Some(Self::ChannelDeleteSemiPermanent),
            "b_channel_delete_temporary" => Some(Self::ChannelDeleteTemporary),
            "b_channel_delete_flag_force" => Some(Self::ChannelDeleteFlagForce),
            "i_channel_delete_power" => Some(Self::ChannelDeletePower),
            "i_channel_needed_delete_power" => Some(Self::ChannelNeededDeletePower),
            "b_channel_join_permanent" => Some(Self::ChannelJoinPermanent),
            "b_channel_join_semi_permanent" => Some(Self::ChannelJoinSemiPermanent),
            "b_channel_join_temporary" => Some(Self::ChannelJoinTemporary),
            "b_channel_join_ignore_password" => Some(Self::ChannelJoinIgnorePassword),
            "b_channel_join_ignore_maxclients" => Some(Self::ChannelJoinIgnoreMaxClients),
            "i_channel_join_power" => Some(Self::ChannelJoinPower),
            "i_channel_needed_join_power" => Some(Self::ChannelNeededJoinPower),
            "i_channel_subscribe_power" => Some(Self::ChannelSubscribePower),
            "i_channel_needed_subscribe_power" => Some(Self::ChannelNeededSubscribePower),
            "i_channel_description_view_power" => Some(Self::ChannelDescriptionViewPower),
            "i_channel_needed_description_view_power" => {
                Some(Self::ChannelNeededDescriptionViewPower)
            }
            "i_icon_id" => Some(Self::IconID),
            "i_max_icon_filesize" => Some(Self::MaxIconFileSize),
            "b_icon_manage" => Some(Self::IconManage),
            "b_group_is_permanent" => Some(Self::GroupIsPermanent),
            "i_group_auto_update_type" => Some(Self::GroupAutoUpdateType),
            "i_group_auto_update_max_value" => Some(Self::GroupAutoUpdateMaxValue),
            "i_group_sort_id" => Some(Self::GroupSortID),
            "i_group_show_name_in_tree" => Some(Self::GroupShowNameInTree),
            "b_virtualserver_servergroup_list" => Some(Self::VirtualServerServerGroupList),
            "b_virtualserver_servergroup_permission_list" => {
                Some(Self::VirtualServerServerGroupPermissionList)
            }
            "b_virtualserver_servergroup_client_list" => {
                Some(Self::VirtualServerServerGroupClientList)
            }
            "b_virtualserver_channelgroup_list" => Some(Self::VirtualServerChannelGroupList),
            "b_virtualserver_channelgroup_permission_list" => {
                Some(Self::VirtualServerChannelGroupPermissionList)
            }
            "b_virtualserver_channelgroup_client_list" => {
                Some(Self::VirtualServerChannelGroupClientList)
            }
            "b_virtualserver_client_permission_list" => {
                Some(Self::VirtualServerClientPermissionList)
            }
            "b_virtualserver_channel_permission_list" => {
                Some(Self::VirtualServerChannelPermissionList)
            }
            "b_virtualserver_channelclient_permission_list" => {
                Some(Self::VirtualServerChannelClientPermissionList)
            }
            "b_virtualserver_servergroup_create" => Some(Self::VirtualServerServerGroupCreate),
            "b_virtualserver_channelgroup_create" => Some(Self::VirtualServerChannelGroupCreate),
            "i_group_modify_power" => Some(Self::GroupModifyPower),
            "i_group_needed_modify_power" => Some(Self::GroupNeededModifyPower),
            "i_group_member_add_power" => Some(Self::GroupMemberAddPower),
            "i_group_needed_member_add_power" => Some(Self::GroupNeededMemberAddPower),
            "i_group_member_remove_power" => Some(Self::GroupMemberRemovePower),
            "i_group_needed_member_remove_power" => Some(Self::GroupNeededMemberRemovePower),
            "i_permission_modify_power" => Some(Self::PermissionModifyPower),
            "b_permission_modify_power_ignore" => Some(Self::PermissionModifyPowerIgnore),
            "b_virtualserver_servergroup_delete" => Some(Self::VirtualServerServerGroupDelete),
            "b_virtualserver_channelgroup_delete" => Some(Self::VirtualServerChannelGroupDelete),
            "i_client_permission_modify_power" => Some(Self::ClientPermissionModifyPower),
            "i_client_needed_permission_modify_power" => {
                Some(Self::ClientNeededPermissionModifyPower)
            }
            "i_client_max_clones_uid" => Some(Self::ClientMaxClonesUID),
            "i_client_max_idletime" => Some(Self::ClientMaxIdleTime),
            "i_client_max_avatar_filesize" => Some(Self::ClientMaxAvatarFileSize),
            "i_client_max_channel_subscriptions" => Some(Self::ClientMaxChannelSubscriptions),
            "b_client_is_priority_speaker" => Some(Self::ClientIsPrioritySpeaker),
            "b_client_skip_channelgroup_permissions" => {
                Some(Self::ClientSkipChannelGroupPermissions)
            }
            "b_client_force_push_to_talk" => Some(Self::ClientForcePushToTalk),
            "b_client_ignore_bans" => Some(Self::ClientIgnoreBans),
            "b_client_ignore_antiflood" => Some(Self::ClientIgnoreAntiflood),
            "b_client_use_reserved_slot" => Some(Self::ClientUseReservedSlot),
            "b_client_use_channel_commander" => Some(Self::ClientUseChannelCommander),
            "b_client_request_talker" => Some(Self::ClientRequestTalker),
            "b_client_avatar_delete_other" => Some(Self::ClientAvatarDeleteOther),
            "b_client_is_sticky" => Some(Self::ClientIsSticky),
            "b_client_ignore_sticky" => Some(Self::ClientIgnoreSticky),
            "b_client_info_view" => Some(Self::ClientInfoView),
            "b_client_permissionoverview_view" => Some(Self::ClientPermissionOverviewView),
            "b_client_permissionoverview_own" => Some(Self::ClientPermissionOverviewOwn),
            "b_client_remoteaddress_view" => Some(Self::ClientRemoteAddressView),
            "i_client_serverquery_view_power" => Some(Self::ClientServerQueryViewPower),
            "i_client_needed_serverquery_view_power" => {
                Some(Self::ClientNeededServerQueryViewPower)
            }
            "b_client_custom_info_view" => Some(Self::ClientCustomInfoView),
            "i_client_kick_from_server_power" => Some(Self::ClientKickFromServerPower),
            "i_client_needed_kick_from_server_power" => Some(Self::ClientNeededKickFromServerPower),
            "i_client_kick_from_channel_power" => Some(Self::ClientKickFromChannelPower),
            "i_client_needed_kick_from_channel_power" => {
                Some(Self::ClientNeededKickFromChannelPower)
            }
            "i_client_ban_power" => Some(Self::ClientBanPower),
            "i_client_needed_ban_power" => Some(Self::ClientNeededBanPower),
            "i_client_move_power" => Some(Self::ClientMovePower),
            "i_client_needed_move_power" => Some(Self::ClientNeededMovePower),
            "i_client_complain_power" => Some(Self::ClientComplainPower),
            "i_client_needed_complain_power" => Some(Self::ClientNeededComplainPower),
            "b_client_complain_list" => Some(Self::ClientComplainList),
            "b_client_complain_delete_own" => Some(Self::ClientComplainDeleteOwn),
            "b_client_complain_delete" => Some(Self::ClientComplainDelete),
            "b_client_ban_list" => Some(Self::ClientBanList),
            "b_client_ban_create" => Some(Self::ClientBanCreate),
            "b_client_ban_delete_own" => Some(Self::ClientBanDeleteOwn),
            "b_client_ban_delete" => Some(Self::ClientBanDelete),
            "i_client_ban_max_bantime" => Some(Self::ClientBanMaxBanTime),
            "b_channel_textmessage_delete" => Some(Self::ChannelTextMessageDelete),
            "i_client_private_textmessage_power" => Some(Self::ClientPrivateTextMessagePower),
            "i_client_needed_private_textmessage_power" => {
                Some(Self::ClientNeededPrivateTextMessagePower)
            }
            "b_client_server_textmessage_send" => Some(Self::ClientServerTextMessageSend),
            "b_client_channel_textmessage_send" => Some(Self::ClientChannelTextMessageSend),
            "b_client_offline_textmessage_send" => Some(Self::ClientOfflineTextMessageSend),
            "i_client_talk_power" => Some(Self::ClientTalkPower),
            "i_client_needed_talk_power" => Some(Self::ClientNeededTalkPower),
            "i_client_poke_power" => Some(Self::ClientPokePower),
            "i_client_needed_poke_power" => Some(Self::ClientNeededPokePower),
            "b_client_set_flag_talker" => Some(Self::ClientSetFlagTalker),
            "i_client_whisper_power" => Some(Self::ClientWhisperPower),
            "i_client_needed_whisper_power" => Some(Self::ClientNeededWhisperPower),
            "b_client_modify_description" => Some(Self::ClientModifyDescription),
            "b_client_modify_own_description" => Some(Self::ClientModifyOwnDescription),
            "b_client_modify_dbproperties" => Some(Self::ClientModifyDBProperties),
            "b_client_delete_dbproperties" => Some(Self::ClientDeleteDBProperties),
            "b_client_create_modify_serverquery_login" => {
                Some(Self::ClientCreateModifyServerQueryLogin)
            }
            "b_ft_ignore_password" => Some(Self::FTIgnorePassword),
            "b_ft_transfer_list" => Some(Self::FTTransferList),
            "i_ft_file_upload_power" => Some(Self::FTFileUploadPower),
            "i_ft_needed_file_upload_power" => Some(Self::FTNeededFileUploadPower),
            "i_ft_file_download_power" => Some(Self::FTFileDownloadPower),
            "i_ft_needed_file_download_power" => Some(Self::FTNeededFileDownloadPower),
            "i_ft_file_delete_power" => Some(Self::FTFileDeletePower),
            "i_ft_needed_file_delete_power" => Some(Self::FTNeededFileDeletePower),
            "i_ft_file_rename_power" => Some(Self::FTFileRenamePower),
            "i_ft_needed_file_rename_power" => Some(Self::FTNeededFileRenamePower),
            "i_ft_file_browse_power" => Some(Self::FTFileBrowsePower),
            "i_ft_needed_file_browse_power" => Some(Self::FTNeededFileBrowsePower),
            "i_ft_directory_create_power" => Some(Self::FTDirectoryCreatePower),
            "i_ft_needed_directory_create_power" => Some(Self::FTNeededDirectoryCreatePower),
            "i_ft_quota_mb_download_per_client" => Some(Self::FTQuotaMBDownloadPerClient),
            "i_ft_quota_mb_upload_per_client" => Some(Self::FTQuotaMBUploadPerClient),
            "i_ft_storage_mb_per_client" => Some(Self::FTStorageMBPerClient),
            "i_ft_max_file_size_mb" => Some(Self::FTMaxFileSizeMB),
            "i_needed_modify_power_serverinstance_help_view" => {
                Some(Self::NeededModifyPowerServerInstanceHelpView)
            }
            "i_needed_modify_power_serverinstance_info_view" => {
                Some(Self::NeededModifyPowerServerInstanceInfoView)
            }
            "i_needed_modify_power_serverinstance_virtualserver_list" => {
                Some(Self::NeededModifyPowerServerInstanceVirtualServerList)
            }
            "i_needed_modify_power_serverinstance_binding_list" => {
                Some(Self::NeededModifyPowerServerInstanceBindingList)
            }
            "i_needed_modify_power_serverinstance_permission_list" => {
                Some(Self::NeededModifyPowerServerInstancePermissionList)
            }
            "i_needed_modify_power_serverinstance_permission_find" => {
                Some(Self::NeededModifyPowerServerInstancePermissionFind)
            }
            "i_needed_modify_power_virtualserver_create" => {
                Some(Self::NeededModifyPowerVirtualServerCreate)
            }
            "i_needed_modify_power_virtualserver_delete" => {
                Some(Self::NeededModifyPowerVirtualServerDelete)
            }
            "i_needed_modify_power_virtualserver_start_any" => {
                Some(Self::NeededModifyPowerVirtualServerStartAny)
            }
            "i_needed_modify_power_virtualserver_stop_any" => {
                Some(Self::NeededModifyPowerVirtualServerStopAny)
            }
            "i_needed_modify_power_virtualserver_change_machine_id" => {
                Some(Self::NeededModifyPowerVirtualServerChangeMachineID)
            }
            "i_needed_modify_power_virtualserver_change_template" => {
                Some(Self::NeededModifyPowerVirtualServerChangeTemplate)
            }
            "i_needed_modify_power_serverquery_login" => {
                Some(Self::NeededModifyPowerServerQueryLogin)
            }
            "i_needed_modify_power_serverquery_login_create" => {
                Some(Self::NeededModifyPowerServerQueryLoginCreate)
            }
            "i_needed_modify_power_serverquery_login_delete" => {
                Some(Self::NeededModifyPowerServerQueryLoginDelete)
            }
            "i_needed_modify_power_serverquery_login_list" => {
                Some(Self::NeededModifyPowerServerQueryLoginList)
            }
            "i_needed_modify_power_serverinstance_textmessage_send" => {
                Some(Self::NeededModifyPowerServerInstanceTextMessageSend)
            }
            "i_needed_modify_power_serverinstance_log_view" => {
                Some(Self::NeededModifyPowerServerInstanceLogView)
            }
            "i_needed_modify_power_serverinstance_log_add" => {
                Some(Self::NeededModifyPowerServerInstanceLogAdd)
            }
            "i_needed_modify_power_serverinstance_stop" => {
                Some(Self::NeededModifyPowerServerInstanceStop)
            }
            "i_needed_modify_power_serverinstance_licensesign_message" => {
                Some(Self::NeededModifyPowerServerInstanceLicenseSignMessage)
            }
            "i_needed_modify_power_serverinstance_modify_settings" => {
                Some(Self::NeededModifyPowerServerInstanceModifySettings)
            }
            "i_needed_modify_power_serverinstance_modify_querygroup" => {
                Some(Self::NeededModifyPowerServerInstanceModifyQueryGroup)
            }
            "i_needed_modify_power_serverinstance_modify_templates" => {
                Some(Self::NeededModifyPowerServerInstanceModifyTemplates)
            }
            "i_needed_modify_power_virtualserver_select" => {
                Some(Self::NeededModifyPowerVirtualServerSelect)
            }
            "i_needed_modify_power_virtualserver_info_view" => {
                Some(Self::NeededModifyPowerVirtualServerInfoView)
            }
            "i_needed_modify_power_virtualserver_connectioninfo_view" => {
                Some(Self::NeededModifyPowerVirtualServerConnectionInfoView)
            }
            "i_needed_modify_power_virtualserver_channel_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelList)
            }
            "i_needed_modify_power_virtualserver_channel_search" => {
                Some(Self::NeededModifyPowerVirtualServerChannelSearch)
            }
            "i_needed_modify_power_virtualserver_client_list" => {
                Some(Self::NeededModifyPowerVirtualServerClientList)
            }
            "i_needed_modify_power_virtualserver_client_search" => {
                Some(Self::NeededModifyPowerVirtualServerClientSearch)
            }
            "i_needed_modify_power_virtualserver_client_dblist" => {
                Some(Self::NeededModifyPowerVirtualServerClientDBList)
            }
            "i_needed_modify_power_virtualserver_client_dbsearch" => {
                Some(Self::NeededModifyPowerVirtualServerClientDBSearch)
            }
            "i_needed_modify_power_virtualserver_client_dbinfo" => {
                Some(Self::NeededModifyPowerVirtualServerClientDBInfo)
            }
            "i_needed_modify_power_virtualserver_permission_find" => {
                Some(Self::NeededModifyPowerVirtualServerPermissionFind)
            }
            "i_needed_modify_power_virtualserver_custom_search" => {
                Some(Self::NeededModifyPowerVirtualServerCustomSearch)
            }
            "i_needed_modify_power_virtualserver_start" => {
                Some(Self::NeededModifyPowerVirtualServerStart)
            }
            "i_needed_modify_power_virtualserver_stop" => {
                Some(Self::NeededModifyPowerVirtualServerStop)
            }
            "i_needed_modify_power_virtualserver_token_list" => {
                Some(Self::NeededModifyPowerVirtualServerTokenList)
            }
            "i_needed_modify_power_virtualserver_token_add" => {
                Some(Self::NeededModifyPowerVirtualServerTokenAdd)
            }
            "i_needed_modify_power_virtualserver_token_use" => {
                Some(Self::NeededModifyPowerVirtualServerTokenUse)
            }
            "i_needed_modify_power_virtualserver_token_delete" => {
                Some(Self::NeededModifyPowerVirtualServerTokenDelete)
            }
            "i_needed_modify_power_virtualserver_apikey_add" => {
                Some(Self::NeededModifyPowerVirtualServerAPIKeyAdd)
            }
            "i_needed_modify_power_virtualserver_apikey_manage" => {
                Some(Self::NeededModifyPowerVirtualServerAPIKeyManage)
            }
            "i_needed_modify_power_virtualserver_log_view" => {
                Some(Self::NeededModifyPowerVirtualServerLogView)
            }
            "i_needed_modify_power_virtualserver_log_add" => {
                Some(Self::NeededModifyPowerVirtualServerLogAdd)
            }
            "i_needed_modify_power_virtualserver_join_ignore_password" => {
                Some(Self::NeededModifyPowerVirtualServerJoinIgnorePassword)
            }
            "i_needed_modify_power_virtualserver_notify_register" => {
                Some(Self::NeededModifyPowerVirtualServerNotifyRegister)
            }
            "i_needed_modify_power_virtualserver_notify_unregister" => {
                Some(Self::NeededModifyPowerVirtualServerNotifyUnregister)
            }
            "i_needed_modify_power_virtualserver_snapshot_create" => {
                Some(Self::NeededModifyPowerVirtualServerSnapshotCreate)
            }
            "i_needed_modify_power_virtualserver_snapshot_deploy" => {
                Some(Self::NeededModifyPowerVirtualServerSnapshotDeploy)
            }
            "i_needed_modify_power_virtualserver_permission_reset" => {
                Some(Self::NeededModifyPowerVirtualServerPermissionReset)
            }
            "i_needed_modify_power_virtualserver_canonical_name_manage" => {
                Some(Self::NeededModifyPowerVirtualServerCanonicalNameManage)
            }
            "i_needed_modify_power_virtualserver_modify_name" => {
                Some(Self::NeededModifyPowerVirtualServerModifyName)
            }
            "i_needed_modify_power_virtualserver_modify_welcomemessage" => {
                Some(Self::NeededModifyPowerVirtualServerModifyWelcomeMessage)
            }
            "i_needed_modify_power_virtualserver_modify_maxclients" => {
                Some(Self::NeededModifyPowerVirtualServerModifyMaxClients)
            }
            "i_needed_modify_power_virtualserver_modify_reserved_slots" => {
                Some(Self::NeededModifyPowerVirtualServerModifyReservedSlots)
            }
            "i_needed_modify_power_virtualserver_modify_password" => {
                Some(Self::NeededModifyPowerVirtualServerModifyPassword)
            }
            "i_needed_modify_power_virtualserver_modify_default_servergroup" => {
                Some(Self::NeededModifyPowerVirtualServerModifyDefaultServerGroup)
            }
            "i_needed_modify_power_virtualserver_modify_default_channelgroup" => {
                Some(Self::NeededModifyPowerVirtualServerModifyDefaultChannelGroup)
            }
            "i_needed_modify_power_virtualserver_modify_default_channeladmingroup" => {
                Some(Self::NeededModifyPowerVirtualServerModifyDefaultChannelAdminGroup)
            }
            "i_needed_modify_power_virtualserver_modify_channel_forced_silence" => {
                Some(Self::NeededModifyPowerVirtualServerModifyChannelForcedSilence)
            }
            "i_needed_modify_power_virtualserver_modify_complain" => {
                Some(Self::NeededModifyPowerVirtualServerModifyComplain)
            }
            "i_needed_modify_power_virtualserver_modify_antiflood" => {
                Some(Self::NeededModifyPowerVirtualServerModifyAntiflood)
            }
            "i_needed_modify_power_virtualserver_modify_ft_settings" => {
                Some(Self::NeededModifyPowerVirtualServerModifyFTSettings)
            }
            "i_needed_modify_power_virtualserver_modify_ft_quotas" => {
                Some(Self::NeededModifyPowerVirtualServerModifyFTQuotas)
            }
            "i_needed_modify_power_virtualserver_modify_hostmessage" => {
                Some(Self::NeededModifyPowerVirtualServerModifyHostMessage)
            }
            "i_needed_modify_power_virtualserver_modify_hostbanner" => {
                Some(Self::NeededModifyPowerVirtualServerModifyHostBanner)
            }
            "i_needed_modify_power_virtualserver_modify_hostbutton" => {
                Some(Self::NeededModifyPowerVirtualServerModifyHostButton)
            }
            "i_needed_modify_power_virtualserver_modify_port" => {
                Some(Self::NeededModifyPowerVirtualServerModifyPort)
            }
            "i_needed_modify_power_virtualserver_modify_autostart" => {
                Some(Self::NeededModifyPowerVirtualServerModifyAutoStart)
            }
            "i_needed_modify_power_virtualserver_modify_needed_identity_security_level" => {
                Some(Self::NeededModifyPowerVirtualServerModifyNeededIdentitySecurityLevel)
            }
            "i_needed_modify_power_virtualserver_modify_priority_speaker_dimm_modificator" => {
                Some(Self::NeededModifyPowerVirtualServerModifyPrioritySpeakerDimmModificator)
            }
            "i_needed_modify_power_virtualserver_modify_log_settings" => {
                Some(Self::NeededModifyPowerVirtualServerModifyLogSettings)
            }
            "i_needed_modify_power_virtualserver_modify_min_client_version" => {
                Some(Self::NeededModifyPowerVirtualServerModifyMinClientVersion)
            }
            "i_needed_modify_power_virtualserver_modify_icon_id" => {
                Some(Self::NeededModifyPowerVirtualServerModifyIconID)
            }
            "i_needed_modify_power_virtualserver_modify_weblist" => {
                Some(Self::NeededModifyPowerVirtualServerModifyWebList)
            }
            "i_needed_modify_power_virtualserver_modify_codec_encryption_mode" => {
                Some(Self::NeededModifyPowerVirtualServerModifyCodecEncryptionMode)
            }
            "i_needed_modify_power_virtualserver_modify_temporary_passwords" => {
                Some(Self::NeededModifyPowerVirtualServerModifyTemporaryPasswords)
            }
            "i_needed_modify_power_virtualserver_modify_temporary_passwords_own" => {
                Some(Self::NeededModifyPowerVirtualServerModifyTemporaryPasswordsOwn)
            }
            "i_needed_modify_power_virtualserver_modify_channel_temp_delete_delay_default" => {
                Some(Self::NeededModifyPowerVirtualServerModifyChannelTempDeleteDelayDefault)
            }
            "i_needed_modify_power_virtualserver_modify_nickname" => {
                Some(Self::NeededModifyPowerVirtualServerModifyNickname)
            }
            "i_needed_modify_power_virtualserver_modify_integrations" => {
                Some(Self::NeededModifyPowerVirtualServerModifyIntegrations)
            }
            "i_needed_modify_power_virtualserver_modify_mytsid_connect" => {
                Some(Self::NeededModifyPowerVirtualServerModifyMyTSIDConnect)
            }
            "i_needed_modify_power_channel_min_depth" => {
                Some(Self::NeededModifyPowerChannelMinDepth)
            }
            "i_needed_modify_power_channel_max_depth" => {
                Some(Self::NeededModifyPowerChannelMaxDepth)
            }
            "i_needed_modify_power_channel_group_inheritance_end" => {
                Some(Self::NeededModifyPowerChannelGroupInheritanceEnd)
            }
            "i_needed_modify_power_channel_permission_modify_power" => {
                Some(Self::NeededModifyPowerChannelPermissionModifyPower)
            }
            "i_needed_modify_power_channel_needed_permission_modify_power" => {
                Some(Self::NeededModifyPowerChannelNeededPermissionModifyPower)
            }
            "i_needed_modify_power_channel_info_view" => {
                Some(Self::NeededModifyPowerChannelInfoView)
            }
            "i_needed_modify_power_channel_create_child" => {
                Some(Self::NeededModifyPowerChannelCreateChild)
            }
            "i_needed_modify_power_channel_create_permanent" => {
                Some(Self::NeededModifyPowerChannelCreatePermanent)
            }
            "i_needed_modify_power_channel_create_semi_permanent" => {
                Some(Self::NeededModifyPowerChannelCreateSemiPermanent)
            }
            "i_needed_modify_power_channel_create_temporary" => {
                Some(Self::NeededModifyPowerChannelCreateTemporary)
            }
            "i_needed_modify_power_channel_create_with_topic" => {
                Some(Self::NeededModifyPowerChannelCreateWithTopic)
            }
            "i_needed_modify_power_channel_create_with_description" => {
                Some(Self::NeededModifyPowerChannelCreateWithDescription)
            }
            "i_needed_modify_power_channel_create_with_password" => {
                Some(Self::NeededModifyPowerChannelCreateWithPassword)
            }
            "i_needed_modify_power_channel_create_with_banner" => {
                Some(Self::NeededModifyPowerChannelCreateWithBanner)
            }
            "i_needed_modify_power_channel_create_modify_with_codec_opusvoice" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithCodecOpusVoice)
            }
            "i_needed_modify_power_channel_create_modify_with_codec_opusmusic" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithCodecOpusMusic)
            }
            "i_needed_modify_power_channel_create_modify_with_codec_maxquality" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithCodecMaxQuality)
            }
            "i_needed_modify_power_channel_create_modify_with_codec_latency_factor_min" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithCodecLatencyFactorMin)
            }
            "i_needed_modify_power_channel_create_with_maxclients" => {
                Some(Self::NeededModifyPowerChannelCreateWithMaxClients)
            }
            "i_needed_modify_power_channel_create_with_maxfamilyclients" => {
                Some(Self::NeededModifyPowerChannelCreateWithMaxFamilyClients)
            }
            "i_needed_modify_power_channel_create_with_sortorder" => {
                Some(Self::NeededModifyPowerChannelCreateWithSortOrder)
            }
            "i_needed_modify_power_channel_create_with_default" => {
                Some(Self::NeededModifyPowerChannelCreateWithDefault)
            }
            "i_needed_modify_power_channel_create_with_needed_talk_power" => {
                Some(Self::NeededModifyPowerChannelCreateWithNeededTalkPower)
            }
            "i_needed_modify_power_channel_create_modify_with_force_password" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithForcePassword)
            }
            "i_needed_modify_power_channel_create_modify_with_temp_delete_delay" => {
                Some(Self::NeededModifyPowerChannelCreateModifyWithTempDeleteDelay)
            }
            "i_needed_modify_power_channel_modify_parent" => {
                Some(Self::NeededModifyPowerChannelModifyParent)
            }
            "i_needed_modify_power_channel_modify_make_default" => {
                Some(Self::NeededModifyPowerChannelModifyMakeDefault)
            }
            "i_needed_modify_power_channel_modify_make_permanent" => {
                Some(Self::NeededModifyPowerChannelModifyMakePermanent)
            }
            "i_needed_modify_power_channel_modify_make_semi_permanent" => {
                Some(Self::NeededModifyPowerChannelModifyMakeSemiPermanent)
            }
            "i_needed_modify_power_channel_modify_make_temporary" => {
                Some(Self::NeededModifyPowerChannelModifyMakeTemporary)
            }
            "i_needed_modify_power_channel_modify_name" => {
                Some(Self::NeededModifyPowerChannelModifyName)
            }
            "i_needed_modify_power_channel_modify_topic" => {
                Some(Self::NeededModifyPowerChannelModifyTopic)
            }
            "i_needed_modify_power_channel_modify_description" => {
                Some(Self::NeededModifyPowerChannelModifyDescription)
            }
            "i_needed_modify_power_channel_modify_password" => {
                Some(Self::NeededModifyPowerChannelModifyPassword)
            }
            "i_needed_modify_power_channel_modify_banner" => {
                Some(Self::NeededModifyPowerChannelModifyBanner)
            }
            "i_needed_modify_power_channel_modify_codec" => {
                Some(Self::NeededModifyPowerChannelModifyCodec)
            }
            "i_needed_modify_power_channel_modify_codec_quality" => {
                Some(Self::NeededModifyPowerChannelModifyCodecQuality)
            }
            "i_needed_modify_power_channel_modify_codec_latency_factor" => {
                Some(Self::NeededModifyPowerChannelModifyCodecLatencyFactor)
            }
            "i_needed_modify_power_channel_modify_maxclients" => {
                Some(Self::NeededModifyPowerChannelModifyMaxClients)
            }
            "i_needed_modify_power_channel_modify_maxfamilyclients" => {
                Some(Self::NeededModifyPowerChannelModifyMaxFamilyClients)
            }
            "i_needed_modify_power_channel_modify_sortorder" => {
                Some(Self::NeededModifyPowerChannelModifySortOrder)
            }
            "i_needed_modify_power_channel_modify_needed_talk_power" => {
                Some(Self::NeededModifyPowerChannelModifyNeededTalkPower)
            }
            "i_needed_modify_power_channel_modify_power" => {
                Some(Self::NeededModifyPowerChannelModifyPower)
            }
            "i_needed_modify_power_channel_needed_modify_power" => {
                Some(Self::NeededModifyPowerChannelNeededModifyPower)
            }
            "i_needed_modify_power_channel_modify_make_codec_encrypted" => {
                Some(Self::NeededModifyPowerChannelModifyMakeCodecEncrypted)
            }
            "i_needed_modify_power_channel_modify_temp_delete_delay" => {
                Some(Self::NeededModifyPowerChannelModifyTempDeleteDelay)
            }
            "i_needed_modify_power_channel_modify_ft_quotas" => {
                Some(Self::NeededModifyPowerChannelModifyFTQuotas)
            }
            "i_needed_modify_power_channel_delete_permanent" => {
                Some(Self::NeededModifyPowerChannelDeletePermanent)
            }
            "i_needed_modify_power_channel_delete_semi_permanent" => {
                Some(Self::NeededModifyPowerChannelDeleteSemiPermanent)
            }
            "i_needed_modify_power_channel_delete_temporary" => {
                Some(Self::NeededModifyPowerChannelDeleteTemporary)
            }
            "i_needed_modify_power_channel_delete_flag_force" => {
                Some(Self::NeededModifyPowerChannelDeleteFlagForce)
            }
            "i_needed_modify_power_channel_delete_power" => {
                Some(Self::NeededModifyPowerChannelDeletePower)
            }
            "i_needed_modify_power_channel_needed_delete_power" => {
                Some(Self::NeededModifyPowerChannelNeededDeletePower)
            }
            "i_needed_modify_power_channel_join_permanent" => {
                Some(Self::NeededModifyPowerChannelJoinPermanent)
            }
            "i_needed_modify_power_channel_join_semi_permanent" => {
                Some(Self::NeededModifyPowerChannelJoinSemiPermanent)
            }
            "i_needed_modify_power_channel_join_temporary" => {
                Some(Self::NeededModifyPowerChannelJoinTemporary)
            }
            "i_needed_modify_power_channel_join_ignore_password" => {
                Some(Self::NeededModifyPowerChannelJoinIgnorePassword)
            }
            "i_needed_modify_power_channel_join_ignore_maxclients" => {
                Some(Self::NeededModifyPowerChannelJoinIgnoreMaxClients)
            }
            "i_needed_modify_power_channel_join_power" => {
                Some(Self::NeededModifyPowerChannelJoinPower)
            }
            "i_needed_modify_power_channel_needed_join_power" => {
                Some(Self::NeededModifyPowerChannelNeededJoinPower)
            }
            "i_needed_modify_power_channel_subscribe_power" => {
                Some(Self::NeededModifyPowerChannelSubscribePower)
            }
            "i_needed_modify_power_channel_needed_subscribe_power" => {
                Some(Self::NeededModifyPowerChannelNeededSubscribePower)
            }
            "i_needed_modify_power_channel_description_view_power" => {
                Some(Self::NeededModifyPowerChannelDescriptionViewPower)
            }
            "i_needed_modify_power_channel_needed_description_view_power" => {
                Some(Self::NeededModifyPowerChannelNeededDescriptionViewPower)
            }
            "i_needed_modify_power_icon_id" => Some(Self::NeededModifyPowerIconID),
            "i_needed_modify_power_max_icon_filesize" => {
                Some(Self::NeededModifyPowerMaxIconFileSize)
            }
            "i_needed_modify_power_icon_manage" => Some(Self::NeededModifyPowerIconManage),
            "i_needed_modify_power_group_is_permanent" => {
                Some(Self::NeededModifyPowerGroupIsPermanent)
            }
            "i_needed_modify_power_group_auto_update_type" => {
                Some(Self::NeededModifyPowerGroupAutoUpdateType)
            }
            "i_needed_modify_power_group_auto_update_max_value" => {
                Some(Self::NeededModifyPowerGroupAutoUpdateMaxValue)
            }
            "i_needed_modify_power_group_sort_id" => Some(Self::NeededModifyPowerGroupSortID),
            "i_needed_modify_power_group_show_name_in_tree" => {
                Some(Self::NeededModifyPowerGroupShowNameInTree)
            }
            "i_needed_modify_power_virtualserver_servergroup_list" => {
                Some(Self::NeededModifyPowerVirtualServerServerGroupList)
            }
            "i_needed_modify_power_virtualserver_servergroup_permission_list" => {
                Some(Self::NeededModifyPowerVirtualServerServerGroupPermissionList)
            }
            "i_needed_modify_power_virtualserver_servergroup_client_list" => {
                Some(Self::NeededModifyPowerVirtualServerServerGroupClientList)
            }
            "i_needed_modify_power_virtualserver_channelgroup_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelGroupList)
            }
            "i_needed_modify_power_virtualserver_channelgroup_permission_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelGroupPermissionList)
            }
            "i_needed_modify_power_virtualserver_channelgroup_client_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelGroupClientList)
            }
            "i_needed_modify_power_virtualserver_client_permission_list" => {
                Some(Self::NeededModifyPowerVirtualServerClientPermissionList)
            }
            "i_needed_modify_power_virtualserver_channel_permission_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelPermissionList)
            }
            "i_needed_modify_power_virtualserver_channelclient_permission_list" => {
                Some(Self::NeededModifyPowerVirtualServerChannelClientPermissionList)
            }
            "i_needed_modify_power_virtualserver_servergroup_create" => {
                Some(Self::NeededModifyPowerVirtualServerServerGroupCreate)
            }
            "i_needed_modify_power_virtualserver_channelgroup_create" => {
                Some(Self::NeededModifyPowerVirtualServerChannelGroupCreate)
            }
            "i_needed_modify_power_group_modify_power" => {
                Some(Self::NeededModifyPowerGroupModifyPower)
            }
            "i_needed_modify_power_group_needed_modify_power" => {
                Some(Self::NeededModifyPowerGroupNeededModifyPower)
            }
            "i_needed_modify_power_group_member_add_power" => {
                Some(Self::NeededModifyPowerGroupMemberAddPower)
            }
            "i_needed_modify_power_group_needed_member_add_power" => {
                Some(Self::NeededModifyPowerGroupNeededMemberAddPower)
            }
            "i_needed_modify_power_group_member_remove_power" => {
                Some(Self::NeededModifyPowerGroupMemberRemovePower)
            }
            "i_needed_modify_power_group_needed_member_remove_power" => {
                Some(Self::NeededModifyPowerGroupNeededMemberRemovePower)
            }
            "i_needed_modify_power_permission_modify_power" => {
                Some(Self::NeededModifyPowerPermissionModifyPower)
            }
            "i_needed_modify_power_permission_modify_power_ignore" => {
                Some(Self::NeededModifyPowerPermissionModifyPowerIgnore)
            }
            "i_needed_modify_power_virtualserver_servergroup_delete" => {
                Some(Self::NeededModifyPowerVirtualServerServerGroupDelete)
            }
            "i_needed_modify_power_virtualserver_channelgroup_delete" => {
                Some(Self::NeededModifyPowerVirtualServerChannelGroupDelete)
            }
            "i_needed_modify_power_client_permission_modify_power" => {
                Some(Self::NeededModifyPowerClientPermissionModifyPower)
            }
            "i_needed_modify_power_client_needed_permission_modify_power" => {
                Some(Self::NeededModifyPowerClientNeededPermissionModifyPower)
            }
            "i_needed_modify_power_client_max_clones_uid" => {
                Some(Self::NeededModifyPowerClientMaxClonesUID)
            }
            "i_needed_modify_power_client_max_idletime" => {
                Some(Self::NeededModifyPowerClientMaxIdleTime)
            }
            "i_needed_modify_power_client_max_avatar_filesize" => {
                Some(Self::NeededModifyPowerClientMaxAvatarFileSize)
            }
            "i_needed_modify_power_client_max_channel_subscriptions" => {
                Some(Self::NeededModifyPowerClientMaxChannelSubscriptions)
            }
            "i_needed_modify_power_client_is_priority_speaker" => {
                Some(Self::NeededModifyPowerClientIsPrioritySpeaker)
            }
            "i_needed_modify_power_client_skip_channelgroup_permissions" => {
                Some(Self::NeededModifyPowerClientSkipChannelGroupPermissions)
            }
            "i_needed_modify_power_client_force_push_to_talk" => {
                Some(Self::NeededModifyPowerClientForcePushToTalk)
            }
            "i_needed_modify_power_client_ignore_bans" => {
                Some(Self::NeededModifyPowerClientIgnoreBans)
            }
            "i_needed_modify_power_client_ignore_antiflood" => {
                Some(Self::NeededModifyPowerClientIgnoreAntiflood)
            }
            "i_needed_modify_power_client_use_reserved_slot" => {
                Some(Self::NeededModifyPowerClientUseReservedSlot)
            }
            "i_needed_modify_power_client_use_channel_commander" => {
                Some(Self::NeededModifyPowerClientUseChannelCommander)
            }
            "i_needed_modify_power_client_request_talker" => {
                Some(Self::NeededModifyPowerClientRequestTalker)
            }
            "i_needed_modify_power_client_avatar_delete_other" => {
                Some(Self::NeededModifyPowerClientAvatarDeleteOther)
            }
            "i_needed_modify_power_client_is_sticky" => Some(Self::NeededModifyPowerClientIsSticky),
            "i_needed_modify_power_client_ignore_sticky" => {
                Some(Self::NeededModifyPowerClientIgnoreSticky)
            }
            "i_needed_modify_power_client_info_view" => Some(Self::NeededModifyPowerClientInfoView),
            "i_needed_modify_power_client_permissionoverview_view" => {
                Some(Self::NeededModifyPowerClientPermissionOverviewView)
            }
            "i_needed_modify_power_client_permissionoverview_own" => {
                Some(Self::NeededModifyPowerClientPermissionOverviewOwn)
            }
            "i_needed_modify_power_client_remoteaddress_view" => {
                Some(Self::NeededModifyPowerClientRemoteAddressView)
            }
            "i_needed_modify_power_client_serverquery_view_power" => {
                Some(Self::NeededModifyPowerClientServerQueryViewPower)
            }
            "i_needed_modify_power_client_needed_serverquery_view_power" => {
                Some(Self::NeededModifyPowerClientNeededServerQueryViewPower)
            }
            "i_needed_modify_power_client_custom_info_view" => {
                Some(Self::NeededModifyPowerClientCustomInfoView)
            }
            "i_needed_modify_power_client_kick_from_server_power" => {
                Some(Self::NeededModifyPowerClientKickFromServerPower)
            }
            "i_needed_modify_power_client_needed_kick_from_server_power" => {
                Some(Self::NeededModifyPowerClientNeededKickFromServerPower)
            }
            "i_needed_modify_power_client_kick_from_channel_power" => {
                Some(Self::NeededModifyPowerClientKickFromChannelPower)
            }
            "i_needed_modify_power_client_needed_kick_from_channel_power" => {
                Some(Self::NeededModifyPowerClientNeededKickFromChannelPower)
            }
            "i_needed_modify_power_client_ban_power" => Some(Self::NeededModifyPowerClientBanPower),
            "i_needed_modify_power_client_needed_ban_power" => {
                Some(Self::NeededModifyPowerClientNeededBanPower)
            }
            "i_needed_modify_power_client_move_power" => {
                Some(Self::NeededModifyPowerClientMovePower)
            }
            "i_needed_modify_power_client_needed_move_power" => {
                Some(Self::NeededModifyPowerClientNeededMovePower)
            }
            "i_needed_modify_power_client_complain_power" => {
                Some(Self::NeededModifyPowerClientComplainPower)
            }
            "i_needed_modify_power_client_needed_complain_power" => {
                Some(Self::NeededModifyPowerClientNeededComplainPower)
            }
            "i_needed_modify_power_client_complain_list" => {
                Some(Self::NeededModifyPowerClientComplainList)
            }
            "i_needed_modify_power_client_complain_delete_own" => {
                Some(Self::NeededModifyPowerClientComplainDeleteOwn)
            }
            "i_needed_modify_power_client_complain_delete" => {
                Some(Self::NeededModifyPowerClientComplainDelete)
            }
            "i_needed_modify_power_client_ban_list" => Some(Self::NeededModifyPowerClientBanList),
            "i_needed_modify_power_client_ban_create" => {
                Some(Self::NeededModifyPowerClientBanCreate)
            }
            "i_needed_modify_power_client_ban_delete_own" => {
                Some(Self::NeededModifyPowerClientBanDeleteOwn)
            }
            "i_needed_modify_power_client_ban_delete" => {
                Some(Self::NeededModifyPowerClientBanDelete)
            }
            "i_needed_modify_power_client_ban_max_bantime" => {
                Some(Self::NeededModifyPowerClientBanMaxBanTime)
            }
            "i_needed_modify_power_channel_textmessage_delete" => {
                Some(Self::NeededModifyPowerChannelTextMessageDelete)
            }
            "i_needed_modify_power_client_private_textmessage_power" => {
                Some(Self::NeededModifyPowerClientPrivateTextMessagePower)
            }
            "i_needed_modify_power_client_needed_private_textmessage_power" => {
                Some(Self::NeededModifyPowerClientNeededPrivateTextMessagePower)
            }
            "i_needed_modify_power_client_server_textmessage_send" => {
                Some(Self::NeededModifyPowerClientServerTextMessageSend)
            }
            "i_needed_modify_power_client_channel_textmessage_send" => {
                Some(Self::NeededModifyPowerClientChannelTextMessageSend)
            }
            "i_needed_modify_power_client_offline_textmessage_send" => {
                Some(Self::NeededModifyPowerClientOfflineTextMessageSend)
            }
            "i_needed_modify_power_client_talk_power" => {
                Some(Self::NeededModifyPowerClientTalkPower)
            }
            "i_needed_modify_power_client_needed_talk_power" => {
                Some(Self::NeededModifyPowerClientNeededTalkPower)
            }
            "i_needed_modify_power_client_poke_power" => {
                Some(Self::NeededModifyPowerClientPokePower)
            }
            "i_needed_modify_power_client_needed_poke_power" => {
                Some(Self::NeededModifyPowerClientNeededPokePower)
            }
            "i_needed_modify_power_client_set_flag_talker" => {
                Some(Self::NeededModifyPowerClientSetFlagTalker)
            }
            "i_needed_modify_power_client_whisper_power" => {
                Some(Self::NeededModifyPowerClientWhisperPower)
            }
            "i_needed_modify_power_client_needed_whisper_power" => {
                Some(Self::NeededModifyPowerClientNeededWhisperPower)
            }
            "i_needed_modify_power_client_modify_description" => {
                Some(Self::NeededModifyPowerClientModifyDescription)
            }
            "i_needed_modify_power_client_modify_own_description" => {
                Some(Self::NeededModifyPowerClientModifyOwnDescription)
            }
            "i_needed_modify_power_client_modify_dbproperties" => {
                Some(Self::NeededModifyPowerClientModifyDBProperties)
            }
            "i_needed_modify_power_client_delete_dbproperties" => {
                Some(Self::NeededModifyPowerClientDeleteDBProperties)
            }
            "i_needed_modify_power_client_create_modify_serverquery_login" => {
                Some(Self::NeededModifyPowerClientCreateModifyServerQueryLogin)
            }
            "i_needed_modify_power_ft_ignore_password" => {
                Some(Self::NeededModifyPowerFTIgnorePassword)
            }
            "i_needed_modify_power_ft_transfer_list" => Some(Self::NeededModifyPowerFTTransferList),
            "i_needed_modify_power_ft_file_upload_power" => {
                Some(Self::NeededModifyPowerFTFileUploadPower)
            }
            "i_needed_modify_power_ft_needed_file_upload_power" => {
                Some(Self::NeededModifyPowerFTNeededFileUploadPower)
            }
            "i_needed_modify_power_ft_file_download_power" => {
                Some(Self::NeededModifyPowerFTFileDownloadPower)
            }
            "i_needed_modify_power_ft_needed_file_download_power" => {
                Some(Self::NeededModifyPowerFTNeededFileDownloadPower)
            }
            "i_needed_modify_power_ft_file_delete_power" => {
                Some(Self::NeededModifyPowerFTFileDeletePower)
            }
            "i_needed_modify_power_ft_needed_file_delete_power" => {
                Some(Self::NeededModifyPowerFTNeededFileDeletePower)
            }
            "i_needed_modify_power_ft_file_rename_power" => {
                Some(Self::NeededModifyPowerFTFileRenamePower)
            }
            "i_needed_modify_power_ft_needed_file_rename_power" => {
                Some(Self::NeededModifyPowerFTNeededFileRenamePower)
            }
            "i_needed_modify_power_ft_file_browse_power" => {
                Some(Self::NeededModifyPowerFTFileBrowsePower)
            }
            "i_needed_modify_power_ft_needed_file_browse_power" => {
                Some(Self::NeededModifyPowerFTNeededFileBrowsePower)
            }
            "i_needed_modify_power_ft_directory_create_power" => {
                Some(Self::NeededModifyPowerFTDirectoryCreatePower)
            }
            "i_needed_modify_power_ft_needed_directory_create_power" => {
                Some(Self::NeededModifyPowerFTNeededDirectoryCreatePower)
            }
            "i_needed_modify_power_ft_quota_mb_download_per_client" => {
                Some(Self::NeededModifyPowerFTQuotaMBDownloadPerClient)
            }
            "i_needed_modify_power_ft_quota_mb_upload_per_client" => {
                Some(Self::NeededModifyPowerFTQuotaMBUploadPerClient)
            }
            "i_needed_modify_power_ft_storage_mb_per_client" => {
                Some(Self::NeededModifyPowerFTStorageMBPerClient)
            }
            "i_needed_modify_power_ft_max_file_size_mb" => {
                Some(Self::NeededModifyPowerFTMaxFileSizeMB)
            }
            _ => None,
        }
    }
}

impl fmt::Display for PermissionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for PermissionName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<PermissionName> for &'static str {
    fn from(v: PermissionName) -> Self {
        v.as_str()
    }
}

impl From<PermissionName> for String {
    fn from(v: PermissionName) -> Self {
        v.as_str().to_string()
    }
}

impl PartialEq<&str> for PermissionName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<str> for PermissionName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}
