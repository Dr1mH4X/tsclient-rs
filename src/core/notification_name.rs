//! Known TeamSpeak wire notification names — mirrors `teamspeak-js/src/core/notification-name.ts`.

use std::fmt;

/// Known TeamSpeak wire notification names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[non_exhaustive]
pub enum NotificationName {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyapikeyadd")
    )]
    APIKeyAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyapikeylist")
    )]
    APIKeyList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifybanfind")
    )]
    BanFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifybanlist")
    )]
    BanList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifybanupdate")
    )]
    BanUpdate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelchanged")
    )]
    ChannelChanged,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelclientpermlist")
    )]
    ChannelClientPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelcreated")
    )]
    ChannelCreated,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychanneldeleted")
    )]
    ChannelDeleted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychanneldescriptionchanged")
    )]
    ChannelDescriptionChanged,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychanneledited")
    )]
    ChannelEdited,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelgroupclientlist")
    )]
    ChannelGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelgrouplist")
    )]
    ChannelGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelgrouppermlist")
    )]
    ChannelGroupPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelmoved")
    )]
    ChannelMoved,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelpasswordchanged")
    )]
    ChannelPasswordChanged,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelpermhints")
    )]
    ChannelPermHints,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelpermlist")
    )]
    ChannelPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelsubscribed")
    )]
    ChannelSubscribed,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifychannelunsubscribed")
    )]
    ChannelUnsubscribed,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientchannelgroupchanged")
    )]
    ClientChannelGroupChanged,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientchatclosed")
    )]
    ClientChatClosed,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientchatcomposing")
    )]
    ClientChatComposing,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientdbfind")
    )]
    ClientDBFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientdbidfromuid")
    )]
    ClientDBIDFromUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientdblist")
    )]
    ClientDBList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifycliententerview")
    )]
    ClientEnterView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientids")
    )]
    ClientIDs,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientleftview")
    )]
    ClientLeftView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientmoved")
    )]
    ClientMoved,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientnamefromdbid")
    )]
    ClientNameFromDBID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientnamefromuid")
    )]
    ClientNameFromUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientneededpermissions")
    )]
    ClientNeededPermissions,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientpermhints")
    )]
    ClientPermHints,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientpermlist")
    )]
    ClientPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientpoke")
    )]
    ClientPoke,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientserverqueryloginpassword")
    )]
    ClientServerQueryLoginPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientuidfromclid")
    )]
    ClientUIDFromCLID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyclientupdated")
    )]
    ClientUpdated,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifycomplainlist")
    )]
    ComplainList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyconnectioninfo")
    )]
    ConnectionInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyconnectioninforequest")
    )]
    ConnectionInfoRequest,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyfileinfo")
    )]
    FileInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyfilelist")
    )]
    FileList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyfilelistfinished")
    )]
    FileListFinished,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyfiletransferlist")
    )]
    FileTransferList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifymessage")
    )]
    Message,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifymessagelist")
    )]
    MessageList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifypermfind")
    )]
    PermFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifypermissionlist")
    )]
    PermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifypermoverview")
    )]
    PermOverview,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifypermget")
    )]
    PermGet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyplugincmd")
    )]
    PluginCmd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyserverconnectioninfo")
    )]
    ServerConnectionInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyserveredited")
    )]
    ServerEdited,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergroupclientadded")
    )]
    ServerGroupClientAdded,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergroupclientdeleted")
    )]
    ServerGroupClientDeleted,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergroupclientlist")
    )]
    ServerGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergrouplist")
    )]
    ServerGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergrouppermlist")
    )]
    ServerGroupPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservergroupsbyclientid")
    )]
    ServerGroupsByClientID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyserverlog")
    )]
    ServerLog,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyservertemppasswordlist")
    )]
    ServerTempPasswordList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifyserverupdated")
    )]
    ServerUpdated,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifystartdownload")
    )]
    StartDownload,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifystartupload")
    )]
    StartUpload,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifystatusfiletransfer")
    )]
    StatusFileTransfer,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifytextmessage")
    )]
    TextMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifytokenadd")
    )]
    TokenAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifytokenlist")
    )]
    TokenList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "notifytokenused")
    )]
    TokenUsed,
}

impl NotificationName {
    /// All known variants in upstream declaration order.
    pub const ALL: &'static [Self] = &[
        Self::APIKeyAdd,
        Self::APIKeyList,
        Self::BanFind,
        Self::BanList,
        Self::BanUpdate,
        Self::ChannelChanged,
        Self::ChannelClientPermList,
        Self::ChannelCreated,
        Self::ChannelDeleted,
        Self::ChannelDescriptionChanged,
        Self::ChannelEdited,
        Self::ChannelGroupClientList,
        Self::ChannelGroupList,
        Self::ChannelGroupPermList,
        Self::ChannelMoved,
        Self::ChannelPasswordChanged,
        Self::ChannelPermHints,
        Self::ChannelPermList,
        Self::ChannelSubscribed,
        Self::ChannelUnsubscribed,
        Self::ClientChannelGroupChanged,
        Self::ClientChatClosed,
        Self::ClientChatComposing,
        Self::ClientDBFind,
        Self::ClientDBIDFromUID,
        Self::ClientDBList,
        Self::ClientEnterView,
        Self::ClientIDs,
        Self::ClientLeftView,
        Self::ClientMoved,
        Self::ClientNameFromDBID,
        Self::ClientNameFromUID,
        Self::ClientNeededPermissions,
        Self::ClientPermHints,
        Self::ClientPermList,
        Self::ClientPoke,
        Self::ClientServerQueryLoginPassword,
        Self::ClientUIDFromCLID,
        Self::ClientUpdated,
        Self::ComplainList,
        Self::ConnectionInfo,
        Self::ConnectionInfoRequest,
        Self::FileInfo,
        Self::FileList,
        Self::FileListFinished,
        Self::FileTransferList,
        Self::Message,
        Self::MessageList,
        Self::PermFind,
        Self::PermissionList,
        Self::PermOverview,
        Self::PermGet,
        Self::PluginCmd,
        Self::ServerConnectionInfo,
        Self::ServerEdited,
        Self::ServerGroupClientAdded,
        Self::ServerGroupClientDeleted,
        Self::ServerGroupClientList,
        Self::ServerGroupList,
        Self::ServerGroupPermList,
        Self::ServerGroupsByClientID,
        Self::ServerLog,
        Self::ServerTempPasswordList,
        Self::ServerUpdated,
        Self::StartDownload,
        Self::StartUpload,
        Self::StatusFileTransfer,
        Self::TextMessage,
        Self::TokenAdd,
        Self::TokenList,
        Self::TokenUsed,
    ];

    /// Return the exact TeamSpeak wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::APIKeyAdd => "notifyapikeyadd",
            Self::APIKeyList => "notifyapikeylist",
            Self::BanFind => "notifybanfind",
            Self::BanList => "notifybanlist",
            Self::BanUpdate => "notifybanupdate",
            Self::ChannelChanged => "notifychannelchanged",
            Self::ChannelClientPermList => "notifychannelclientpermlist",
            Self::ChannelCreated => "notifychannelcreated",
            Self::ChannelDeleted => "notifychanneldeleted",
            Self::ChannelDescriptionChanged => "notifychanneldescriptionchanged",
            Self::ChannelEdited => "notifychanneledited",
            Self::ChannelGroupClientList => "notifychannelgroupclientlist",
            Self::ChannelGroupList => "notifychannelgrouplist",
            Self::ChannelGroupPermList => "notifychannelgrouppermlist",
            Self::ChannelMoved => "notifychannelmoved",
            Self::ChannelPasswordChanged => "notifychannelpasswordchanged",
            Self::ChannelPermHints => "notifychannelpermhints",
            Self::ChannelPermList => "notifychannelpermlist",
            Self::ChannelSubscribed => "notifychannelsubscribed",
            Self::ChannelUnsubscribed => "notifychannelunsubscribed",
            Self::ClientChannelGroupChanged => "notifyclientchannelgroupchanged",
            Self::ClientChatClosed => "notifyclientchatclosed",
            Self::ClientChatComposing => "notifyclientchatcomposing",
            Self::ClientDBFind => "notifyclientdbfind",
            Self::ClientDBIDFromUID => "notifyclientdbidfromuid",
            Self::ClientDBList => "notifyclientdblist",
            Self::ClientEnterView => "notifycliententerview",
            Self::ClientIDs => "notifyclientids",
            Self::ClientLeftView => "notifyclientleftview",
            Self::ClientMoved => "notifyclientmoved",
            Self::ClientNameFromDBID => "notifyclientnamefromdbid",
            Self::ClientNameFromUID => "notifyclientnamefromuid",
            Self::ClientNeededPermissions => "notifyclientneededpermissions",
            Self::ClientPermHints => "notifyclientpermhints",
            Self::ClientPermList => "notifyclientpermlist",
            Self::ClientPoke => "notifyclientpoke",
            Self::ClientServerQueryLoginPassword => "notifyclientserverqueryloginpassword",
            Self::ClientUIDFromCLID => "notifyclientuidfromclid",
            Self::ClientUpdated => "notifyclientupdated",
            Self::ComplainList => "notifycomplainlist",
            Self::ConnectionInfo => "notifyconnectioninfo",
            Self::ConnectionInfoRequest => "notifyconnectioninforequest",
            Self::FileInfo => "notifyfileinfo",
            Self::FileList => "notifyfilelist",
            Self::FileListFinished => "notifyfilelistfinished",
            Self::FileTransferList => "notifyfiletransferlist",
            Self::Message => "notifymessage",
            Self::MessageList => "notifymessagelist",
            Self::PermFind => "notifypermfind",
            Self::PermissionList => "notifypermissionlist",
            Self::PermOverview => "notifypermoverview",
            Self::PermGet => "notifypermget",
            Self::PluginCmd => "notifyplugincmd",
            Self::ServerConnectionInfo => "notifyserverconnectioninfo",
            Self::ServerEdited => "notifyserveredited",
            Self::ServerGroupClientAdded => "notifyservergroupclientadded",
            Self::ServerGroupClientDeleted => "notifyservergroupclientdeleted",
            Self::ServerGroupClientList => "notifyservergroupclientlist",
            Self::ServerGroupList => "notifyservergrouplist",
            Self::ServerGroupPermList => "notifyservergrouppermlist",
            Self::ServerGroupsByClientID => "notifyservergroupsbyclientid",
            Self::ServerLog => "notifyserverlog",
            Self::ServerTempPasswordList => "notifyservertemppasswordlist",
            Self::ServerUpdated => "notifyserverupdated",
            Self::StartDownload => "notifystartdownload",
            Self::StartUpload => "notifystartupload",
            Self::StatusFileTransfer => "notifystatusfiletransfer",
            Self::TextMessage => "notifytextmessage",
            Self::TokenAdd => "notifytokenadd",
            Self::TokenList => "notifytokenlist",
            Self::TokenUsed => "notifytokenused",
        }
    }

    /// Look up a variant from its wire string.
    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "notifyapikeyadd" => Some(Self::APIKeyAdd),
            "notifyapikeylist" => Some(Self::APIKeyList),
            "notifybanfind" => Some(Self::BanFind),
            "notifybanlist" => Some(Self::BanList),
            "notifybanupdate" => Some(Self::BanUpdate),
            "notifychannelchanged" => Some(Self::ChannelChanged),
            "notifychannelclientpermlist" => Some(Self::ChannelClientPermList),
            "notifychannelcreated" => Some(Self::ChannelCreated),
            "notifychanneldeleted" => Some(Self::ChannelDeleted),
            "notifychanneldescriptionchanged" => Some(Self::ChannelDescriptionChanged),
            "notifychanneledited" => Some(Self::ChannelEdited),
            "notifychannelgroupclientlist" => Some(Self::ChannelGroupClientList),
            "notifychannelgrouplist" => Some(Self::ChannelGroupList),
            "notifychannelgrouppermlist" => Some(Self::ChannelGroupPermList),
            "notifychannelmoved" => Some(Self::ChannelMoved),
            "notifychannelpasswordchanged" => Some(Self::ChannelPasswordChanged),
            "notifychannelpermhints" => Some(Self::ChannelPermHints),
            "notifychannelpermlist" => Some(Self::ChannelPermList),
            "notifychannelsubscribed" => Some(Self::ChannelSubscribed),
            "notifychannelunsubscribed" => Some(Self::ChannelUnsubscribed),
            "notifyclientchannelgroupchanged" => Some(Self::ClientChannelGroupChanged),
            "notifyclientchatclosed" => Some(Self::ClientChatClosed),
            "notifyclientchatcomposing" => Some(Self::ClientChatComposing),
            "notifyclientdbfind" => Some(Self::ClientDBFind),
            "notifyclientdbidfromuid" => Some(Self::ClientDBIDFromUID),
            "notifyclientdblist" => Some(Self::ClientDBList),
            "notifycliententerview" => Some(Self::ClientEnterView),
            "notifyclientids" => Some(Self::ClientIDs),
            "notifyclientleftview" => Some(Self::ClientLeftView),
            "notifyclientmoved" => Some(Self::ClientMoved),
            "notifyclientnamefromdbid" => Some(Self::ClientNameFromDBID),
            "notifyclientnamefromuid" => Some(Self::ClientNameFromUID),
            "notifyclientneededpermissions" => Some(Self::ClientNeededPermissions),
            "notifyclientpermhints" => Some(Self::ClientPermHints),
            "notifyclientpermlist" => Some(Self::ClientPermList),
            "notifyclientpoke" => Some(Self::ClientPoke),
            "notifyclientserverqueryloginpassword" => Some(Self::ClientServerQueryLoginPassword),
            "notifyclientuidfromclid" => Some(Self::ClientUIDFromCLID),
            "notifyclientupdated" => Some(Self::ClientUpdated),
            "notifycomplainlist" => Some(Self::ComplainList),
            "notifyconnectioninfo" => Some(Self::ConnectionInfo),
            "notifyconnectioninforequest" => Some(Self::ConnectionInfoRequest),
            "notifyfileinfo" => Some(Self::FileInfo),
            "notifyfilelist" => Some(Self::FileList),
            "notifyfilelistfinished" => Some(Self::FileListFinished),
            "notifyfiletransferlist" => Some(Self::FileTransferList),
            "notifymessage" => Some(Self::Message),
            "notifymessagelist" => Some(Self::MessageList),
            "notifypermfind" => Some(Self::PermFind),
            "notifypermissionlist" => Some(Self::PermissionList),
            "notifypermoverview" => Some(Self::PermOverview),
            "notifypermget" => Some(Self::PermGet),
            "notifyplugincmd" => Some(Self::PluginCmd),
            "notifyserverconnectioninfo" => Some(Self::ServerConnectionInfo),
            "notifyserveredited" => Some(Self::ServerEdited),
            "notifyservergroupclientadded" => Some(Self::ServerGroupClientAdded),
            "notifyservergroupclientdeleted" => Some(Self::ServerGroupClientDeleted),
            "notifyservergroupclientlist" => Some(Self::ServerGroupClientList),
            "notifyservergrouplist" => Some(Self::ServerGroupList),
            "notifyservergrouppermlist" => Some(Self::ServerGroupPermList),
            "notifyservergroupsbyclientid" => Some(Self::ServerGroupsByClientID),
            "notifyserverlog" => Some(Self::ServerLog),
            "notifyservertemppasswordlist" => Some(Self::ServerTempPasswordList),
            "notifyserverupdated" => Some(Self::ServerUpdated),
            "notifystartdownload" => Some(Self::StartDownload),
            "notifystartupload" => Some(Self::StartUpload),
            "notifystatusfiletransfer" => Some(Self::StatusFileTransfer),
            "notifytextmessage" => Some(Self::TextMessage),
            "notifytokenadd" => Some(Self::TokenAdd),
            "notifytokenlist" => Some(Self::TokenList),
            "notifytokenused" => Some(Self::TokenUsed),
            _ => None,
        }
    }
}

impl fmt::Display for NotificationName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for NotificationName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<NotificationName> for &'static str {
    fn from(v: NotificationName) -> Self {
        v.as_str()
    }
}

impl From<NotificationName> for String {
    fn from(v: NotificationName) -> Self {
        v.as_str().to_string()
    }
}

impl PartialEq<&str> for NotificationName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<str> for NotificationName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}
