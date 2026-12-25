//! Known TeamSpeak wire command names — mirrors `teamspeak-js/src/core/command-name.ts`.

use std::fmt;

/// Known TeamSpeak wire command names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[non_exhaustive]
pub enum CommandName {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "apikeyadd")
    )]
    APIKeyAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "apikeydel")
    )]
    APIKeyDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "apikeylist")
    )]
    APIKeyList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "authenticationtoken")
    )]
    AuthenticationToken,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "banadd")
    )]
    BanAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "banclient")
    )]
    BanClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "bandel")
    )]
    BanDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "bandelall")
    )]
    BanDelAll,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "banfind")
    )]
    BanFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "banlist")
    )]
    BanList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "bindinglist")
    )]
    BindingList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channeladdperm")
    )]
    ChannelAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelclientaddperm")
    )]
    ChannelClientAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelclientdelperm")
    )]
    ChannelClientDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelclientpermlist")
    )]
    ChannelClientPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelcreate")
    )]
    ChannelCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channeldelete")
    )]
    ChannelDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channeldelperm")
    )]
    ChannelDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channeledit")
    )]
    ChannelEdit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelfind")
    )]
    ChannelFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgetdescription")
    )]
    ChannelGetDescription,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupadd")
    )]
    ChannelGroupAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupaddperm")
    )]
    ChannelGroupAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupclientlist")
    )]
    ChannelGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupcopy")
    )]
    ChannelGroupCopy,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupdel")
    )]
    ChannelGroupDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgroupdelperm")
    )]
    ChannelGroupDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgrouplist")
    )]
    ChannelGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgrouppermlist")
    )]
    ChannelGroupPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelgrouprename")
    )]
    ChannelGroupRename,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelinfo")
    )]
    ChannelInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channellist")
    )]
    ChannelList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelmove")
    )]
    ChannelMove,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelpermlist")
    )]
    ChannelPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelsubscribe")
    )]
    ChannelSubscribe,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelsubscribeall")
    )]
    ChannelSubscribeAll,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelunsubscribe")
    )]
    ChannelUnsubscribe,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "channelunsubscribeall")
    )]
    ChannelUnsubscribeAll,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "chatlogintoken")
    )]
    ChatLoginToken,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientaddperm")
    )]
    ClientAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientaddservergroup")
    )]
    ClientAddServerGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientchatclosed")
    )]
    ClientChatClosed,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientchatcomposing")
    )]
    ClientChatComposing,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdbdelete")
    )]
    ClientDBDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdbedit")
    )]
    ClientDBEdit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdbfind")
    )]
    ClientDBFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdbinfo")
    )]
    ClientDBInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdblist")
    )]
    ClientDBList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdelperm")
    )]
    ClientDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdelservergroup")
    )]
    ClientDelServerGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientdisconnect")
    )]
    ClientDisconnect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientedit")
    )]
    ClientEdit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientfind")
    )]
    ClientFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetdbidfromuid")
    )]
    ClientGetDBIDFromUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetids")
    )]
    ClientGetIDs,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetnamefromdbid")
    )]
    ClientGetNameFromDBID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetnamefromuid")
    )]
    ClientGetNameFromUID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetuidfromclid")
    )]
    ClientGetUIDFromCLID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientgetvariables")
    )]
    ClientGetVariables,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientinfo")
    )]
    ClientInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientkick")
    )]
    ClientKick,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientlist")
    )]
    ClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientmove")
    )]
    ClientMove,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientmute")
    )]
    ClientMute,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientpermlist")
    )]
    ClientPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientpoke")
    )]
    ClientPoke,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientsetserverquerylogin")
    )]
    ClientSetServerQueryLogin,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientunmute")
    )]
    ClientUnmute,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "clientupdate")
    )]
    ClientUpdate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "complainadd")
    )]
    ComplainAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "complaindel")
    )]
    ComplainDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "complaindelall")
    )]
    ComplainDelAll,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "complainlist")
    )]
    ComplainList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "customdelete")
    )]
    CustomDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "custominfo")
    )]
    CustomInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "customsearch")
    )]
    CustomSearch,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "customset")
    )]
    CustomSet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "getconnectioninfo")
    )]
    GetConnectionInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftcreatedir")
    )]
    FTCreateDir,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftdeletefile")
    )]
    FTDeleteFile,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftgetchannelfilehttptoken")
    )]
    FTGetChannelFileHTTPToken,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftgetfileinfo")
    )]
    FTGetFileInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftgetfilelist")
    )]
    FTGetFileList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftinitdownload")
    )]
    FTInitDownload,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftinitupload")
    )]
    FTInitUpload,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftlist")
    )]
    FTList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftrenamefile")
    )]
    FTRenameFile,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "ftstop")
    )]
    FTStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "gm")
    )]
    GM,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "help")
    )]
    Help,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "homebasedel")
    )]
    HomeBaseDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "homebaseisset")
    )]
    HomeBaseIsSet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "homebaselist")
    )]
    HomeBaseList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "homebaseset")
    )]
    HomeBaseSet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "hostinfo")
    )]
    HostInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "instanceedit")
    )]
    InstanceEdit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "instanceinfo")
    )]
    InstanceInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "licensesignmessage")
    )]
    LicenseSignMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "logadd")
    )]
    LogAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "login")
    )]
    Login,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "logout")
    )]
    Logout,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "logview")
    )]
    LogView,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "messageadd")
    )]
    MessageAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "messagedel")
    )]
    MessageDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "messageget")
    )]
    MessageGet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "messagelist")
    )]
    MessageList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "messageupdateflag")
    )]
    MessageUpdateFlag,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permfind")
    )]
    PermFind,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permget")
    )]
    PermGet,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permidgetbyname")
    )]
    PermIDGetByName,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permissionlist")
    )]
    PermissionList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permoverview")
    )]
    PermOverview,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "permreset")
    )]
    PermReset,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "plugincmd")
    )]
    PluginCmd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "privilegekeyadd")
    )]
    PrivilegeKeyAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "privilegekeydelete")
    )]
    PrivilegeKeyDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "privilegekeylist")
    )]
    PrivilegeKeyList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "privilegekeyuse")
    )]
    PrivilegeKeyUse,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "queryloginadd")
    )]
    QueryLoginAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "querylogindel")
    )]
    QueryLoginDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "queryloginlist")
    )]
    QueryLoginList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "quit")
    )]
    Quit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "sendtextmessage")
    )]
    SendTextMessage,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servercreate")
    )]
    ServerCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverdelete")
    )]
    ServerDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serveredit")
    )]
    ServerEdit,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupadd")
    )]
    ServerGroupAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupaddclient")
    )]
    ServerGroupAddClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupaddperm")
    )]
    ServerGroupAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupautoaddperm")
    )]
    ServerGroupAutoAddPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupautodelperm")
    )]
    ServerGroupAutoDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupclientlist")
    )]
    ServerGroupClientList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupcopy")
    )]
    ServerGroupCopy,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupdel")
    )]
    ServerGroupDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupdelclient")
    )]
    ServerGroupDelClient,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupdelperm")
    )]
    ServerGroupDelPerm,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergrouplist")
    )]
    ServerGroupList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergrouppermlist")
    )]
    ServerGroupPermList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergrouprename")
    )]
    ServerGroupRename,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergroupsbyclientid")
    )]
    ServerGroupsByClientID,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serveridgetbyport")
    )]
    ServerIDGetByPort,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servergetvariables")
    )]
    ServerGetVariables,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverinfo")
    )]
    ServerInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverlist")
    )]
    ServerList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servernotifyregister")
    )]
    ServerNotifyRegister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servernotifyunregister")
    )]
    ServerNotifyUnregister,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverprocessstop")
    )]
    ServerProcessStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverrequestconnectioninfo")
    )]
    ServerRequestConnectionInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serversnapshotcreate")
    )]
    ServerSnapshotCreate,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serversnapshotdeploy")
    )]
    ServerSnapshotDeploy,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverstart")
    )]
    ServerStart,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "serverstop")
    )]
    ServerStop,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servertemppasswordadd")
    )]
    ServerTempPasswordAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servertemppassworddel")
    )]
    ServerTempPasswordDel,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "servertemppasswordlist")
    )]
    ServerTempPasswordList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "setclientchannelgroup")
    )]
    SetClientChannelGroup,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "setconnectioninfo")
    )]
    SetConnectionInfo,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "tokenadd")
    )]
    TokenAdd,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "tokendelete")
    )]
    TokenDelete,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "tokenlist")
    )]
    TokenList,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "tokenuse")
    )]
    TokenUse,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "use")
    )]
    Use,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "version")
    )]
    Version,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "verifychannelpassword")
    )]
    VerifyChannelPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "verifyserverpassword")
    )]
    VerifyServerPassword,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "whoami")
    )]
    WhoAmI,
}

impl CommandName {
    /// All known variants in upstream declaration order.
    pub const ALL: &'static [Self] = &[
        Self::APIKeyAdd,
        Self::APIKeyDel,
        Self::APIKeyList,
        Self::AuthenticationToken,
        Self::BanAdd,
        Self::BanClient,
        Self::BanDel,
        Self::BanDelAll,
        Self::BanFind,
        Self::BanList,
        Self::BindingList,
        Self::ChannelAddPerm,
        Self::ChannelClientAddPerm,
        Self::ChannelClientDelPerm,
        Self::ChannelClientPermList,
        Self::ChannelCreate,
        Self::ChannelDelete,
        Self::ChannelDelPerm,
        Self::ChannelEdit,
        Self::ChannelFind,
        Self::ChannelGetDescription,
        Self::ChannelGroupAdd,
        Self::ChannelGroupAddPerm,
        Self::ChannelGroupClientList,
        Self::ChannelGroupCopy,
        Self::ChannelGroupDel,
        Self::ChannelGroupDelPerm,
        Self::ChannelGroupList,
        Self::ChannelGroupPermList,
        Self::ChannelGroupRename,
        Self::ChannelInfo,
        Self::ChannelList,
        Self::ChannelMove,
        Self::ChannelPermList,
        Self::ChannelSubscribe,
        Self::ChannelSubscribeAll,
        Self::ChannelUnsubscribe,
        Self::ChannelUnsubscribeAll,
        Self::ChatLoginToken,
        Self::ClientAddPerm,
        Self::ClientAddServerGroup,
        Self::ClientChatClosed,
        Self::ClientChatComposing,
        Self::ClientDBDelete,
        Self::ClientDBEdit,
        Self::ClientDBFind,
        Self::ClientDBInfo,
        Self::ClientDBList,
        Self::ClientDelPerm,
        Self::ClientDelServerGroup,
        Self::ClientDisconnect,
        Self::ClientEdit,
        Self::ClientFind,
        Self::ClientGetDBIDFromUID,
        Self::ClientGetIDs,
        Self::ClientGetNameFromDBID,
        Self::ClientGetNameFromUID,
        Self::ClientGetUIDFromCLID,
        Self::ClientGetVariables,
        Self::ClientInfo,
        Self::ClientKick,
        Self::ClientList,
        Self::ClientMove,
        Self::ClientMute,
        Self::ClientPermList,
        Self::ClientPoke,
        Self::ClientSetServerQueryLogin,
        Self::ClientUnmute,
        Self::ClientUpdate,
        Self::ComplainAdd,
        Self::ComplainDel,
        Self::ComplainDelAll,
        Self::ComplainList,
        Self::CustomDelete,
        Self::CustomInfo,
        Self::CustomSearch,
        Self::CustomSet,
        Self::GetConnectionInfo,
        Self::FTCreateDir,
        Self::FTDeleteFile,
        Self::FTGetChannelFileHTTPToken,
        Self::FTGetFileInfo,
        Self::FTGetFileList,
        Self::FTInitDownload,
        Self::FTInitUpload,
        Self::FTList,
        Self::FTRenameFile,
        Self::FTStop,
        Self::GM,
        Self::Help,
        Self::HomeBaseDel,
        Self::HomeBaseIsSet,
        Self::HomeBaseList,
        Self::HomeBaseSet,
        Self::HostInfo,
        Self::InstanceEdit,
        Self::InstanceInfo,
        Self::LicenseSignMessage,
        Self::LogAdd,
        Self::Login,
        Self::Logout,
        Self::LogView,
        Self::MessageAdd,
        Self::MessageDel,
        Self::MessageGet,
        Self::MessageList,
        Self::MessageUpdateFlag,
        Self::PermFind,
        Self::PermGet,
        Self::PermIDGetByName,
        Self::PermissionList,
        Self::PermOverview,
        Self::PermReset,
        Self::PluginCmd,
        Self::PrivilegeKeyAdd,
        Self::PrivilegeKeyDelete,
        Self::PrivilegeKeyList,
        Self::PrivilegeKeyUse,
        Self::QueryLoginAdd,
        Self::QueryLoginDel,
        Self::QueryLoginList,
        Self::Quit,
        Self::SendTextMessage,
        Self::ServerCreate,
        Self::ServerDelete,
        Self::ServerEdit,
        Self::ServerGroupAdd,
        Self::ServerGroupAddClient,
        Self::ServerGroupAddPerm,
        Self::ServerGroupAutoAddPerm,
        Self::ServerGroupAutoDelPerm,
        Self::ServerGroupClientList,
        Self::ServerGroupCopy,
        Self::ServerGroupDel,
        Self::ServerGroupDelClient,
        Self::ServerGroupDelPerm,
        Self::ServerGroupList,
        Self::ServerGroupPermList,
        Self::ServerGroupRename,
        Self::ServerGroupsByClientID,
        Self::ServerIDGetByPort,
        Self::ServerGetVariables,
        Self::ServerInfo,
        Self::ServerList,
        Self::ServerNotifyRegister,
        Self::ServerNotifyUnregister,
        Self::ServerProcessStop,
        Self::ServerRequestConnectionInfo,
        Self::ServerSnapshotCreate,
        Self::ServerSnapshotDeploy,
        Self::ServerStart,
        Self::ServerStop,
        Self::ServerTempPasswordAdd,
        Self::ServerTempPasswordDel,
        Self::ServerTempPasswordList,
        Self::SetClientChannelGroup,
        Self::SetConnectionInfo,
        Self::TokenAdd,
        Self::TokenDelete,
        Self::TokenList,
        Self::TokenUse,
        Self::Use,
        Self::Version,
        Self::VerifyChannelPassword,
        Self::VerifyServerPassword,
        Self::WhoAmI,
    ];

    /// Return the exact TeamSpeak wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::APIKeyAdd => "apikeyadd",
            Self::APIKeyDel => "apikeydel",
            Self::APIKeyList => "apikeylist",
            Self::AuthenticationToken => "authenticationtoken",
            Self::BanAdd => "banadd",
            Self::BanClient => "banclient",
            Self::BanDel => "bandel",
            Self::BanDelAll => "bandelall",
            Self::BanFind => "banfind",
            Self::BanList => "banlist",
            Self::BindingList => "bindinglist",
            Self::ChannelAddPerm => "channeladdperm",
            Self::ChannelClientAddPerm => "channelclientaddperm",
            Self::ChannelClientDelPerm => "channelclientdelperm",
            Self::ChannelClientPermList => "channelclientpermlist",
            Self::ChannelCreate => "channelcreate",
            Self::ChannelDelete => "channeldelete",
            Self::ChannelDelPerm => "channeldelperm",
            Self::ChannelEdit => "channeledit",
            Self::ChannelFind => "channelfind",
            Self::ChannelGetDescription => "channelgetdescription",
            Self::ChannelGroupAdd => "channelgroupadd",
            Self::ChannelGroupAddPerm => "channelgroupaddperm",
            Self::ChannelGroupClientList => "channelgroupclientlist",
            Self::ChannelGroupCopy => "channelgroupcopy",
            Self::ChannelGroupDel => "channelgroupdel",
            Self::ChannelGroupDelPerm => "channelgroupdelperm",
            Self::ChannelGroupList => "channelgrouplist",
            Self::ChannelGroupPermList => "channelgrouppermlist",
            Self::ChannelGroupRename => "channelgrouprename",
            Self::ChannelInfo => "channelinfo",
            Self::ChannelList => "channellist",
            Self::ChannelMove => "channelmove",
            Self::ChannelPermList => "channelpermlist",
            Self::ChannelSubscribe => "channelsubscribe",
            Self::ChannelSubscribeAll => "channelsubscribeall",
            Self::ChannelUnsubscribe => "channelunsubscribe",
            Self::ChannelUnsubscribeAll => "channelunsubscribeall",
            Self::ChatLoginToken => "chatlogintoken",
            Self::ClientAddPerm => "clientaddperm",
            Self::ClientAddServerGroup => "clientaddservergroup",
            Self::ClientChatClosed => "clientchatclosed",
            Self::ClientChatComposing => "clientchatcomposing",
            Self::ClientDBDelete => "clientdbdelete",
            Self::ClientDBEdit => "clientdbedit",
            Self::ClientDBFind => "clientdbfind",
            Self::ClientDBInfo => "clientdbinfo",
            Self::ClientDBList => "clientdblist",
            Self::ClientDelPerm => "clientdelperm",
            Self::ClientDelServerGroup => "clientdelservergroup",
            Self::ClientDisconnect => "clientdisconnect",
            Self::ClientEdit => "clientedit",
            Self::ClientFind => "clientfind",
            Self::ClientGetDBIDFromUID => "clientgetdbidfromuid",
            Self::ClientGetIDs => "clientgetids",
            Self::ClientGetNameFromDBID => "clientgetnamefromdbid",
            Self::ClientGetNameFromUID => "clientgetnamefromuid",
            Self::ClientGetUIDFromCLID => "clientgetuidfromclid",
            Self::ClientGetVariables => "clientgetvariables",
            Self::ClientInfo => "clientinfo",
            Self::ClientKick => "clientkick",
            Self::ClientList => "clientlist",
            Self::ClientMove => "clientmove",
            Self::ClientMute => "clientmute",
            Self::ClientPermList => "clientpermlist",
            Self::ClientPoke => "clientpoke",
            Self::ClientSetServerQueryLogin => "clientsetserverquerylogin",
            Self::ClientUnmute => "clientunmute",
            Self::ClientUpdate => "clientupdate",
            Self::ComplainAdd => "complainadd",
            Self::ComplainDel => "complaindel",
            Self::ComplainDelAll => "complaindelall",
            Self::ComplainList => "complainlist",
            Self::CustomDelete => "customdelete",
            Self::CustomInfo => "custominfo",
            Self::CustomSearch => "customsearch",
            Self::CustomSet => "customset",
            Self::GetConnectionInfo => "getconnectioninfo",
            Self::FTCreateDir => "ftcreatedir",
            Self::FTDeleteFile => "ftdeletefile",
            Self::FTGetChannelFileHTTPToken => "ftgetchannelfilehttptoken",
            Self::FTGetFileInfo => "ftgetfileinfo",
            Self::FTGetFileList => "ftgetfilelist",
            Self::FTInitDownload => "ftinitdownload",
            Self::FTInitUpload => "ftinitupload",
            Self::FTList => "ftlist",
            Self::FTRenameFile => "ftrenamefile",
            Self::FTStop => "ftstop",
            Self::GM => "gm",
            Self::Help => "help",
            Self::HomeBaseDel => "homebasedel",
            Self::HomeBaseIsSet => "homebaseisset",
            Self::HomeBaseList => "homebaselist",
            Self::HomeBaseSet => "homebaseset",
            Self::HostInfo => "hostinfo",
            Self::InstanceEdit => "instanceedit",
            Self::InstanceInfo => "instanceinfo",
            Self::LicenseSignMessage => "licensesignmessage",
            Self::LogAdd => "logadd",
            Self::Login => "login",
            Self::Logout => "logout",
            Self::LogView => "logview",
            Self::MessageAdd => "messageadd",
            Self::MessageDel => "messagedel",
            Self::MessageGet => "messageget",
            Self::MessageList => "messagelist",
            Self::MessageUpdateFlag => "messageupdateflag",
            Self::PermFind => "permfind",
            Self::PermGet => "permget",
            Self::PermIDGetByName => "permidgetbyname",
            Self::PermissionList => "permissionlist",
            Self::PermOverview => "permoverview",
            Self::PermReset => "permreset",
            Self::PluginCmd => "plugincmd",
            Self::PrivilegeKeyAdd => "privilegekeyadd",
            Self::PrivilegeKeyDelete => "privilegekeydelete",
            Self::PrivilegeKeyList => "privilegekeylist",
            Self::PrivilegeKeyUse => "privilegekeyuse",
            Self::QueryLoginAdd => "queryloginadd",
            Self::QueryLoginDel => "querylogindel",
            Self::QueryLoginList => "queryloginlist",
            Self::Quit => "quit",
            Self::SendTextMessage => "sendtextmessage",
            Self::ServerCreate => "servercreate",
            Self::ServerDelete => "serverdelete",
            Self::ServerEdit => "serveredit",
            Self::ServerGroupAdd => "servergroupadd",
            Self::ServerGroupAddClient => "servergroupaddclient",
            Self::ServerGroupAddPerm => "servergroupaddperm",
            Self::ServerGroupAutoAddPerm => "servergroupautoaddperm",
            Self::ServerGroupAutoDelPerm => "servergroupautodelperm",
            Self::ServerGroupClientList => "servergroupclientlist",
            Self::ServerGroupCopy => "servergroupcopy",
            Self::ServerGroupDel => "servergroupdel",
            Self::ServerGroupDelClient => "servergroupdelclient",
            Self::ServerGroupDelPerm => "servergroupdelperm",
            Self::ServerGroupList => "servergrouplist",
            Self::ServerGroupPermList => "servergrouppermlist",
            Self::ServerGroupRename => "servergrouprename",
            Self::ServerGroupsByClientID => "servergroupsbyclientid",
            Self::ServerIDGetByPort => "serveridgetbyport",
            Self::ServerGetVariables => "servergetvariables",
            Self::ServerInfo => "serverinfo",
            Self::ServerList => "serverlist",
            Self::ServerNotifyRegister => "servernotifyregister",
            Self::ServerNotifyUnregister => "servernotifyunregister",
            Self::ServerProcessStop => "serverprocessstop",
            Self::ServerRequestConnectionInfo => "serverrequestconnectioninfo",
            Self::ServerSnapshotCreate => "serversnapshotcreate",
            Self::ServerSnapshotDeploy => "serversnapshotdeploy",
            Self::ServerStart => "serverstart",
            Self::ServerStop => "serverstop",
            Self::ServerTempPasswordAdd => "servertemppasswordadd",
            Self::ServerTempPasswordDel => "servertemppassworddel",
            Self::ServerTempPasswordList => "servertemppasswordlist",
            Self::SetClientChannelGroup => "setclientchannelgroup",
            Self::SetConnectionInfo => "setconnectioninfo",
            Self::TokenAdd => "tokenadd",
            Self::TokenDelete => "tokendelete",
            Self::TokenList => "tokenlist",
            Self::TokenUse => "tokenuse",
            Self::Use => "use",
            Self::Version => "version",
            Self::VerifyChannelPassword => "verifychannelpassword",
            Self::VerifyServerPassword => "verifyserverpassword",
            Self::WhoAmI => "whoami",
        }
    }

    /// Look up a variant from its wire string.
    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "apikeyadd" => Some(Self::APIKeyAdd),
            "apikeydel" => Some(Self::APIKeyDel),
            "apikeylist" => Some(Self::APIKeyList),
            "authenticationtoken" => Some(Self::AuthenticationToken),
            "banadd" => Some(Self::BanAdd),
            "banclient" => Some(Self::BanClient),
            "bandel" => Some(Self::BanDel),
            "bandelall" => Some(Self::BanDelAll),
            "banfind" => Some(Self::BanFind),
            "banlist" => Some(Self::BanList),
            "bindinglist" => Some(Self::BindingList),
            "channeladdperm" => Some(Self::ChannelAddPerm),
            "channelclientaddperm" => Some(Self::ChannelClientAddPerm),
            "channelclientdelperm" => Some(Self::ChannelClientDelPerm),
            "channelclientpermlist" => Some(Self::ChannelClientPermList),
            "channelcreate" => Some(Self::ChannelCreate),
            "channeldelete" => Some(Self::ChannelDelete),
            "channeldelperm" => Some(Self::ChannelDelPerm),
            "channeledit" => Some(Self::ChannelEdit),
            "channelfind" => Some(Self::ChannelFind),
            "channelgetdescription" => Some(Self::ChannelGetDescription),
            "channelgroupadd" => Some(Self::ChannelGroupAdd),
            "channelgroupaddperm" => Some(Self::ChannelGroupAddPerm),
            "channelgroupclientlist" => Some(Self::ChannelGroupClientList),
            "channelgroupcopy" => Some(Self::ChannelGroupCopy),
            "channelgroupdel" => Some(Self::ChannelGroupDel),
            "channelgroupdelperm" => Some(Self::ChannelGroupDelPerm),
            "channelgrouplist" => Some(Self::ChannelGroupList),
            "channelgrouppermlist" => Some(Self::ChannelGroupPermList),
            "channelgrouprename" => Some(Self::ChannelGroupRename),
            "channelinfo" => Some(Self::ChannelInfo),
            "channellist" => Some(Self::ChannelList),
            "channelmove" => Some(Self::ChannelMove),
            "channelpermlist" => Some(Self::ChannelPermList),
            "channelsubscribe" => Some(Self::ChannelSubscribe),
            "channelsubscribeall" => Some(Self::ChannelSubscribeAll),
            "channelunsubscribe" => Some(Self::ChannelUnsubscribe),
            "channelunsubscribeall" => Some(Self::ChannelUnsubscribeAll),
            "chatlogintoken" => Some(Self::ChatLoginToken),
            "clientaddperm" => Some(Self::ClientAddPerm),
            "clientaddservergroup" => Some(Self::ClientAddServerGroup),
            "clientchatclosed" => Some(Self::ClientChatClosed),
            "clientchatcomposing" => Some(Self::ClientChatComposing),
            "clientdbdelete" => Some(Self::ClientDBDelete),
            "clientdbedit" => Some(Self::ClientDBEdit),
            "clientdbfind" => Some(Self::ClientDBFind),
            "clientdbinfo" => Some(Self::ClientDBInfo),
            "clientdblist" => Some(Self::ClientDBList),
            "clientdelperm" => Some(Self::ClientDelPerm),
            "clientdelservergroup" => Some(Self::ClientDelServerGroup),
            "clientdisconnect" => Some(Self::ClientDisconnect),
            "clientedit" => Some(Self::ClientEdit),
            "clientfind" => Some(Self::ClientFind),
            "clientgetdbidfromuid" => Some(Self::ClientGetDBIDFromUID),
            "clientgetids" => Some(Self::ClientGetIDs),
            "clientgetnamefromdbid" => Some(Self::ClientGetNameFromDBID),
            "clientgetnamefromuid" => Some(Self::ClientGetNameFromUID),
            "clientgetuidfromclid" => Some(Self::ClientGetUIDFromCLID),
            "clientgetvariables" => Some(Self::ClientGetVariables),
            "clientinfo" => Some(Self::ClientInfo),
            "clientkick" => Some(Self::ClientKick),
            "clientlist" => Some(Self::ClientList),
            "clientmove" => Some(Self::ClientMove),
            "clientmute" => Some(Self::ClientMute),
            "clientpermlist" => Some(Self::ClientPermList),
            "clientpoke" => Some(Self::ClientPoke),
            "clientsetserverquerylogin" => Some(Self::ClientSetServerQueryLogin),
            "clientunmute" => Some(Self::ClientUnmute),
            "clientupdate" => Some(Self::ClientUpdate),
            "complainadd" => Some(Self::ComplainAdd),
            "complaindel" => Some(Self::ComplainDel),
            "complaindelall" => Some(Self::ComplainDelAll),
            "complainlist" => Some(Self::ComplainList),
            "customdelete" => Some(Self::CustomDelete),
            "custominfo" => Some(Self::CustomInfo),
            "customsearch" => Some(Self::CustomSearch),
            "customset" => Some(Self::CustomSet),
            "getconnectioninfo" => Some(Self::GetConnectionInfo),
            "ftcreatedir" => Some(Self::FTCreateDir),
            "ftdeletefile" => Some(Self::FTDeleteFile),
            "ftgetchannelfilehttptoken" => Some(Self::FTGetChannelFileHTTPToken),
            "ftgetfileinfo" => Some(Self::FTGetFileInfo),
            "ftgetfilelist" => Some(Self::FTGetFileList),
            "ftinitdownload" => Some(Self::FTInitDownload),
            "ftinitupload" => Some(Self::FTInitUpload),
            "ftlist" => Some(Self::FTList),
            "ftrenamefile" => Some(Self::FTRenameFile),
            "ftstop" => Some(Self::FTStop),
            "gm" => Some(Self::GM),
            "help" => Some(Self::Help),
            "homebasedel" => Some(Self::HomeBaseDel),
            "homebaseisset" => Some(Self::HomeBaseIsSet),
            "homebaselist" => Some(Self::HomeBaseList),
            "homebaseset" => Some(Self::HomeBaseSet),
            "hostinfo" => Some(Self::HostInfo),
            "instanceedit" => Some(Self::InstanceEdit),
            "instanceinfo" => Some(Self::InstanceInfo),
            "licensesignmessage" => Some(Self::LicenseSignMessage),
            "logadd" => Some(Self::LogAdd),
            "login" => Some(Self::Login),
            "logout" => Some(Self::Logout),
            "logview" => Some(Self::LogView),
            "messageadd" => Some(Self::MessageAdd),
            "messagedel" => Some(Self::MessageDel),
            "messageget" => Some(Self::MessageGet),
            "messagelist" => Some(Self::MessageList),
            "messageupdateflag" => Some(Self::MessageUpdateFlag),
            "permfind" => Some(Self::PermFind),
            "permget" => Some(Self::PermGet),
            "permidgetbyname" => Some(Self::PermIDGetByName),
            "permissionlist" => Some(Self::PermissionList),
            "permoverview" => Some(Self::PermOverview),
            "permreset" => Some(Self::PermReset),
            "plugincmd" => Some(Self::PluginCmd),
            "privilegekeyadd" => Some(Self::PrivilegeKeyAdd),
            "privilegekeydelete" => Some(Self::PrivilegeKeyDelete),
            "privilegekeylist" => Some(Self::PrivilegeKeyList),
            "privilegekeyuse" => Some(Self::PrivilegeKeyUse),
            "queryloginadd" => Some(Self::QueryLoginAdd),
            "querylogindel" => Some(Self::QueryLoginDel),
            "queryloginlist" => Some(Self::QueryLoginList),
            "quit" => Some(Self::Quit),
            "sendtextmessage" => Some(Self::SendTextMessage),
            "servercreate" => Some(Self::ServerCreate),
            "serverdelete" => Some(Self::ServerDelete),
            "serveredit" => Some(Self::ServerEdit),
            "servergroupadd" => Some(Self::ServerGroupAdd),
            "servergroupaddclient" => Some(Self::ServerGroupAddClient),
            "servergroupaddperm" => Some(Self::ServerGroupAddPerm),
            "servergroupautoaddperm" => Some(Self::ServerGroupAutoAddPerm),
            "servergroupautodelperm" => Some(Self::ServerGroupAutoDelPerm),
            "servergroupclientlist" => Some(Self::ServerGroupClientList),
            "servergroupcopy" => Some(Self::ServerGroupCopy),
            "servergroupdel" => Some(Self::ServerGroupDel),
            "servergroupdelclient" => Some(Self::ServerGroupDelClient),
            "servergroupdelperm" => Some(Self::ServerGroupDelPerm),
            "servergrouplist" => Some(Self::ServerGroupList),
            "servergrouppermlist" => Some(Self::ServerGroupPermList),
            "servergrouprename" => Some(Self::ServerGroupRename),
            "servergroupsbyclientid" => Some(Self::ServerGroupsByClientID),
            "serveridgetbyport" => Some(Self::ServerIDGetByPort),
            "servergetvariables" => Some(Self::ServerGetVariables),
            "serverinfo" => Some(Self::ServerInfo),
            "serverlist" => Some(Self::ServerList),
            "servernotifyregister" => Some(Self::ServerNotifyRegister),
            "servernotifyunregister" => Some(Self::ServerNotifyUnregister),
            "serverprocessstop" => Some(Self::ServerProcessStop),
            "serverrequestconnectioninfo" => Some(Self::ServerRequestConnectionInfo),
            "serversnapshotcreate" => Some(Self::ServerSnapshotCreate),
            "serversnapshotdeploy" => Some(Self::ServerSnapshotDeploy),
            "serverstart" => Some(Self::ServerStart),
            "serverstop" => Some(Self::ServerStop),
            "servertemppasswordadd" => Some(Self::ServerTempPasswordAdd),
            "servertemppassworddel" => Some(Self::ServerTempPasswordDel),
            "servertemppasswordlist" => Some(Self::ServerTempPasswordList),
            "setclientchannelgroup" => Some(Self::SetClientChannelGroup),
            "setconnectioninfo" => Some(Self::SetConnectionInfo),
            "tokenadd" => Some(Self::TokenAdd),
            "tokendelete" => Some(Self::TokenDelete),
            "tokenlist" => Some(Self::TokenList),
            "tokenuse" => Some(Self::TokenUse),
            "use" => Some(Self::Use),
            "version" => Some(Self::Version),
            "verifychannelpassword" => Some(Self::VerifyChannelPassword),
            "verifyserverpassword" => Some(Self::VerifyServerPassword),
            "whoami" => Some(Self::WhoAmI),
            _ => None,
        }
    }
}

impl fmt::Display for CommandName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for CommandName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl From<CommandName> for &'static str {
    fn from(v: CommandName) -> Self {
        v.as_str()
    }
}

impl From<CommandName> for String {
    fn from(v: CommandName) -> Self {
        v.as_str().to_string()
    }
}

impl PartialEq<&str> for CommandName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<str> for CommandName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}
