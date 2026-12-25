//! Voice-protocol command response shape table — mirrors `teamspeak-js/src/core/command/responses.ts`.

use std::borrow::Cow;

use super::request::CommandRequest;

/// Correlated notification matching rules for a voice-protocol command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorrelatedResponseSpec {
    pub notifications: Vec<Cow<'static, str>>,
    pub key: Cow<'static, str>,
    pub failure: Option<Cow<'static, str>>,
    pub ends_command: bool,
}

/// How the voice protocol delivers one command's answer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResponseSpec {
    pub notifications: Vec<Cow<'static, str>>,
    pub own_rows_only: bool,
    pub echo_key: Option<Cow<'static, str>>,
    pub correlated: Option<CorrelatedResponseSpec>,
}

impl ResponseSpec {
    pub fn inline(notifications: &[&'static str]) -> Self {
        Self {
            notifications: notifications.iter().copied().map(Cow::Borrowed).collect(),
            ..Self::default()
        }
    }

    pub fn echoing(notification: &'static str, key: &'static str) -> Self {
        Self {
            notifications: vec![Cow::Borrowed(notification)],
            echo_key: Some(Cow::Borrowed(key)),
            ..Self::default()
        }
    }

    pub fn correlated(
        notifications: &[&'static str],
        key: &'static str,
        failure: Option<&'static str>,
        ends_command: bool,
    ) -> Self {
        Self {
            correlated: Some(CorrelatedResponseSpec {
                notifications: notifications.iter().copied().map(Cow::Borrowed).collect(),
                key: Cow::Borrowed(key),
                failure: failure.map(Cow::Borrowed),
                ends_command,
            }),
            ..Self::default()
        }
    }
}

/// Look up the built-in voice-protocol [`ResponseSpec`] for a core command name.
///
/// Matches `teamspeak-js/src/core/command/responses.ts` 1:1.
pub fn response_spec(command: &str) -> Option<ResponseSpec> {
    match command {
        "apikeyadd" => Some(ResponseSpec::inline(&["notifyapikeyadd"])),
        "apikeylist" => Some(ResponseSpec::inline(&["notifyapikeylist"])),
        "banfind" => Some(ResponseSpec::inline(&["notifybanfind"])),
        "banlist" => Some(ResponseSpec::inline(&["notifybanlist"])),
        "channelclientpermlist" => Some(ResponseSpec::inline(&["notifychannelclientpermlist"])),
        "channelcreate" => Some(ResponseSpec {
            notifications: vec![Cow::Borrowed("notifychannelcreated")],
            own_rows_only: true,
            ..ResponseSpec::default()
        }),
        "channelgetdescription" => Some(ResponseSpec::echoing("notifychanneledited", "cid")),
        "channelgroupadd" => Some(ResponseSpec::inline(&["notifychannelgrouplist"])),
        "channelgroupclientlist" => Some(ResponseSpec::inline(&["notifychannelgroupclientlist"])),
        "channelgroupcopy" => Some(ResponseSpec::inline(&["notifychannelgrouplist"])),
        "channelgrouplist" => Some(ResponseSpec::inline(&["notifychannelgrouplist"])),
        "channelgrouppermlist" => Some(ResponseSpec::inline(&["notifychannelgrouppermlist"])),
        "channelpermlist" => Some(ResponseSpec::inline(&["notifychannelpermlist"])),
        "clientdbfind" => Some(ResponseSpec::inline(&["notifyclientdbfind"])),
        "clientdblist" => Some(ResponseSpec::inline(&["notifyclientdblist"])),
        "clientgetdbidfromuid" => Some(ResponseSpec::inline(&["notifyclientdbidfromuid"])),
        "clientgetids" => Some(ResponseSpec::inline(&["notifyclientids"])),
        "clientgetnamefromdbid" => Some(ResponseSpec::inline(&["notifyclientnamefromdbid"])),
        "clientgetnamefromuid" => Some(ResponseSpec::inline(&["notifyclientnamefromuid"])),
        "clientgetuidfromclid" => Some(ResponseSpec::inline(&["notifyclientuidfromclid"])),
        "clientgetvariables" => Some(ResponseSpec::correlated(
            &["notifyclientupdated"],
            "clid",
            None,
            false,
        )),
        "clientsetserverquerylogin" => {
            Some(ResponseSpec::inline(&["notifyclientserverqueryloginpassword"]))
        }
        "clientpermlist" => Some(ResponseSpec::inline(&["notifyclientpermlist"])),
        "complainlist" => Some(ResponseSpec::inline(&["notifycomplainlist"])),
        "getconnectioninfo" => Some(ResponseSpec::correlated(
            &["notifyconnectioninfo"],
            "clid",
            None,
            false,
        )),
        "ftgetfileinfo" => Some(ResponseSpec::inline(&["notifyfileinfo"])),
        "ftgetfilelist" => Some(ResponseSpec::inline(&["notifyfilelist"])),
        "ftinitdownload" => Some(ResponseSpec::correlated(
            &["notifystartdownload", "notifystatusfiletransfer"],
            "clientftfid",
            Some("notifystatusfiletransfer"),
            false,
        )),
        "ftinitupload" => Some(ResponseSpec::correlated(
            &["notifystartupload", "notifystatusfiletransfer"],
            "clientftfid",
            Some("notifystatusfiletransfer"),
            false,
        )),
        "ftlist" => Some(ResponseSpec::inline(&["notifyfiletransferlist"])),
        "logview" => Some(ResponseSpec::inline(&["notifyserverlog"])),
        "messageget" => Some(ResponseSpec::inline(&["notifymessage"])),
        "messagelist" => Some(ResponseSpec::inline(&["notifymessagelist"])),
        "permfind" => Some(ResponseSpec::inline(&["notifypermfind"])),
        "permget" => Some(ResponseSpec::inline(&["notifypermget"])),
        "permissionlist" => Some(ResponseSpec::inline(&["notifypermissionlist"])),
        "permoverview" => Some(ResponseSpec::inline(&["notifypermoverview"])),
        "privilegekeyadd" => Some(ResponseSpec::inline(&["notifytokenadd"])),
        "privilegekeylist" => Some(ResponseSpec::inline(&["notifytokenlist"])),
        "servergetvariables" => Some(ResponseSpec::inline(&["notifyserverupdated"])),
        "servergroupadd" => Some(ResponseSpec::inline(&["notifyservergrouplist"])),
        "servergroupclientlist" => Some(ResponseSpec::inline(&["notifyservergroupclientlist"])),
        "servergroupcopy" => Some(ResponseSpec::inline(&["notifyservergrouplist"])),
        "servergrouplist" => Some(ResponseSpec::inline(&["notifyservergrouplist"])),
        "servergrouppermlist" => Some(ResponseSpec::inline(&["notifyservergrouppermlist"])),
        "servergroupsbyclientid" => Some(ResponseSpec::inline(&["notifyservergroupsbyclientid"])),
        "serverrequestconnectioninfo" => {
            Some(ResponseSpec::inline(&["notifyserverconnectioninfo"]))
        }
        "servertemppasswordlist" => Some(ResponseSpec::inline(&["notifyservertemppasswordlist"])),
        "tokenadd" => Some(ResponseSpec::inline(&["notifytokenadd"])),
        "tokenlist" => Some(ResponseSpec::inline(&["notifytokenlist"])),
        _ => None,
    }
}

/// Attach a voice-protocol [`ResponseSpec`] to a [`CommandRequest`].
pub fn with_voice_response(mut request: CommandRequest, spec: ResponseSpec) -> CommandRequest {
    request.voice_response = Some(spec);
    request
}

/// Read the voice-protocol [`ResponseSpec`] attached via [`with_voice_response`].
pub fn get_voice_response(request: &CommandRequest) -> Option<&ResponseSpec> {
    request.voice_response.as_ref()
}
