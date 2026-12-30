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

macro_rules! response_table {
    ($($cmd:literal => $spec:expr),* $(,)?) => {
        /// Look up the built-in voice-protocol [`ResponseSpec`] for a core command name.
        ///
        /// Matches `teamspeak-js/src/core/command/responses.ts` 1:1.
        pub fn response_spec(command: &str) -> Option<ResponseSpec> {
            match command {
                $($cmd => Some($spec),)*
                _ => None,
            }
        }

        #[cfg(test)]
        const RESPONSE_COMMANDS: &[&str] = &[$($cmd),*];
    };
}

response_table! {
    "apikeyadd" => ResponseSpec::inline(&["notifyapikeyadd"]),
    "apikeylist" => ResponseSpec::inline(&["notifyapikeylist"]),
    "banfind" => ResponseSpec::inline(&["notifybanfind"]),
    "banlist" => ResponseSpec::inline(&["notifybanlist"]),
    "channelclientpermlist" => ResponseSpec::inline(&["notifychannelclientpermlist"]),
    "channelcreate" => ResponseSpec {
        notifications: vec![Cow::Borrowed("notifychannelcreated")],
        own_rows_only: true,
        ..ResponseSpec::default()
    },
    "channelgetdescription" => ResponseSpec::echoing("notifychanneledited", "cid"),
    "channelgroupadd" => ResponseSpec::inline(&["notifychannelgrouplist"]),
    "channelgroupclientlist" => ResponseSpec::inline(&["notifychannelgroupclientlist"]),
    "channelgroupcopy" => ResponseSpec::inline(&["notifychannelgrouplist"]),
    "channelgrouplist" => ResponseSpec::inline(&["notifychannelgrouplist"]),
    "channelgrouppermlist" => ResponseSpec::inline(&["notifychannelgrouppermlist"]),
    "channelpermlist" => ResponseSpec::inline(&["notifychannelpermlist"]),
    "clientdbfind" => ResponseSpec::inline(&["notifyclientdbfind"]),
    "clientdblist" => ResponseSpec::inline(&["notifyclientdblist"]),
    "clientgetdbidfromuid" => ResponseSpec::inline(&["notifyclientdbidfromuid"]),
    "clientgetids" => ResponseSpec::inline(&["notifyclientids"]),
    "clientgetnamefromdbid" => ResponseSpec::inline(&["notifyclientnamefromdbid"]),
    "clientgetnamefromuid" => ResponseSpec::inline(&["notifyclientnamefromuid"]),
    "clientgetuidfromclid" => ResponseSpec::inline(&["notifyclientuidfromclid"]),
    "clientgetvariables" => ResponseSpec::correlated(
        &["notifyclientupdated"],
        "clid",
        None,
        false,
    ),
    "clientsetserverquerylogin" => ResponseSpec::inline(&[
        "notifyclientserverqueryloginpassword",
    ]),
    "clientpermlist" => ResponseSpec::inline(&["notifyclientpermlist"]),
    "complainlist" => ResponseSpec::inline(&["notifycomplainlist"]),
    "getconnectioninfo" => ResponseSpec::correlated(
        &["notifyconnectioninfo"],
        "clid",
        None,
        false,
    ),
    "ftgetfileinfo" => ResponseSpec::inline(&["notifyfileinfo"]),
    "ftgetfilelist" => ResponseSpec::inline(&["notifyfilelist"]),
    "ftinitdownload" => ResponseSpec::correlated(
        &["notifystartdownload", "notifystatusfiletransfer"],
        "clientftfid",
        Some("notifystatusfiletransfer"),
        false,
    ),
    "ftinitupload" => ResponseSpec::correlated(
        &["notifystartupload", "notifystatusfiletransfer"],
        "clientftfid",
        Some("notifystatusfiletransfer"),
        false,
    ),
    "ftlist" => ResponseSpec::inline(&["notifyfiletransferlist"]),
    "logview" => ResponseSpec::inline(&["notifyserverlog"]),
    "messageget" => ResponseSpec::inline(&["notifymessage"]),
    "messagelist" => ResponseSpec::inline(&["notifymessagelist"]),
    "permfind" => ResponseSpec::inline(&["notifypermfind"]),
    "permget" => ResponseSpec::inline(&["notifypermget"]),
    "permissionlist" => ResponseSpec::inline(&["notifypermissionlist"]),
    "permoverview" => ResponseSpec::inline(&["notifypermoverview"]),
    "privilegekeyadd" => ResponseSpec::inline(&["notifytokenadd"]),
    "privilegekeylist" => ResponseSpec::inline(&["notifytokenlist"]),
    "servergetvariables" => ResponseSpec::inline(&["notifyserverupdated"]),
    "servergroupadd" => ResponseSpec::inline(&["notifyservergrouplist"]),
    "servergroupclientlist" => ResponseSpec::inline(&["notifyservergroupclientlist"]),
    "servergroupcopy" => ResponseSpec::inline(&["notifyservergrouplist"]),
    "servergrouplist" => ResponseSpec::inline(&["notifyservergrouplist"]),
    "servergrouppermlist" => ResponseSpec::inline(&["notifyservergrouppermlist"]),
    "servergroupsbyclientid" => ResponseSpec::inline(&["notifyservergroupsbyclientid"]),
    "serverrequestconnectioninfo" => ResponseSpec::inline(&["notifyserverconnectioninfo"]),
    "servertemppasswordlist" => ResponseSpec::inline(&["notifyservertemppasswordlist"]),
    "tokenadd" => ResponseSpec::inline(&["notifytokenadd"]),
    "tokenlist" => ResponseSpec::inline(&["notifytokenlist"]),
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

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::HashSet;

    use crate::core::command_name::CommandName;
    use crate::core::notification_name::NotificationName;

    use super::*;

    #[test]
    fn knows_privilege_key_commands_and_token_aliases() {
        assert_eq!(
            response_spec("privilegekeyadd")
                .expect("privilegekeyadd spec")
                .notifications,
            vec![Cow::Borrowed("notifytokenadd")]
        );
        assert_eq!(
            response_spec("privilegekeylist")
                .expect("privilegekeylist spec")
                .notifications,
            vec![Cow::Borrowed("notifytokenlist")]
        );
        assert_eq!(
            response_spec("tokenadd")
                .expect("tokenadd spec")
                .notifications,
            vec![Cow::Borrowed("notifytokenadd")]
        );
        assert_eq!(
            response_spec("tokenlist")
                .expect("tokenlist spec")
                .notifications,
            vec![Cow::Borrowed("notifytokenlist")]
        );
    }

    #[test]
    fn answers_measured_inline_commands_with_expected_notifications() {
        // Each answer was measured on TS3 3.13.8 and TS6 6.0.0-beta13.1 over the voice
        // protocol: the rows arrive in this notification, not as nameless rows.
        let cases = [
            ("apikeyadd", "notifyapikeyadd"),
            ("apikeylist", "notifyapikeylist"),
            ("permget", "notifypermget"),
            ("servergetvariables", "notifyserverupdated"),
            (
                "clientsetserverquerylogin",
                "notifyclientserverqueryloginpassword",
            ),
        ];
        for (command, notification) in cases {
            let spec = response_spec(command).expect(command);
            assert_eq!(spec.notifications, vec![Cow::Borrowed(notification)]);
            assert!(
                spec.correlated.is_none(),
                "{command} should not be correlated"
            );
        }
    }

    #[test]
    fn banfind_is_answered_by_notifybanfind() {
        assert_eq!(
            response_spec("banfind")
                .expect("banfind spec")
                .notifications,
            vec![Cow::Borrowed(NotificationName::BanFind.as_str())]
        );
    }

    #[test]
    fn clientgetvariables_is_answered_by_notifyclientupdated_echoing_clid() {
        assert_eq!(
            response_spec("clientgetvariables")
                .expect("clientgetvariables spec")
                .correlated,
            Some(CorrelatedResponseSpec {
                notifications: vec![Cow::Borrowed("notifyclientupdated")],
                key: Cow::Borrowed("clid"),
                failure: None,
                ends_command: false,
            })
        );
    }

    #[test]
    fn getconnectioninfo_is_answered_by_notifyconnectioninfo_echoing_clid() {
        assert_eq!(
            response_spec("getconnectioninfo")
                .expect("getconnectioninfo spec")
                .correlated,
            Some(CorrelatedResponseSpec {
                notifications: vec![Cow::Borrowed("notifyconnectioninfo")],
                key: Cow::Borrowed("clid"),
                failure: None,
                ends_command: false,
            })
        );
    }

    #[test]
    fn excludes_experimental_s3_and_stream_commands_from_core_table() {
        for command in [
            "setupstream",
            "s3ft_getpresignedurl",
            "s3ft_list_files",
            "s3ft_upload_done_notification",
            "s3ft_deletefile",
            "s3ft_deletefiles",
            "s3ft_renamefile",
            "s3ft_renamefiles",
        ] {
            assert!(
                response_spec(command).is_none(),
                "experimental command {command} should not be in core's stable table"
            );
        }
    }

    #[test]
    fn responses_table_uses_only_known_command_and_notification_names() {
        // Every name the table keys on or waits for is one the name tables know, so
        // a typo here cannot go unnoticed.
        let commands: HashSet<&str> = CommandName::ALL.iter().map(|c| c.as_str()).collect();
        let notifications: HashSet<&str> =
            NotificationName::ALL.iter().map(|n| n.as_str()).collect();

        let mut seen = HashSet::with_capacity(RESPONSE_COMMANDS.len());
        for &command in RESPONSE_COMMANDS {
            assert!(seen.insert(command), "duplicate command entry: {command}");
            assert!(
                commands.contains(command),
                "unknown CommandName in response table: {command}"
            );
            let spec = response_spec(command).expect(command);
            for name in &spec.notifications {
                assert!(
                    notifications.contains(name.as_ref()),
                    "unknown NotificationName in {command}: {name}"
                );
            }
            if let Some(correlated) = &spec.correlated {
                for name in &correlated.notifications {
                    assert!(
                        notifications.contains(name.as_ref()),
                        "unknown correlated NotificationName in {command}: {name}"
                    );
                }
                if let Some(failure) = &correlated.failure {
                    assert!(
                        notifications.contains(failure.as_ref()),
                        "unknown failure NotificationName in {command}: {failure}"
                    );
                }
            }
        }
    }

    #[test]
    fn names_echoed_key_for_answers_that_also_arrive_unprompted() {
        assert_eq!(
            response_spec("clientgetvariables")
                .and_then(|s| s.correlated)
                .map(|c| c.key),
            Some(Cow::Borrowed("clid"))
        );
        assert_eq!(
            response_spec("getconnectioninfo")
                .and_then(|s| s.correlated)
                .map(|c| c.key),
            Some(Cow::Borrowed("clid"))
        );
        assert_eq!(
            response_spec("channelgetdescription").and_then(|s| s.echo_key),
            Some(Cow::Borrowed("cid"))
        );
    }

    #[test]
    fn channelcreate_and_file_transfer_response_shapes() {
        let ch = response_spec("channelcreate").expect("channelcreate spec");
        assert_eq!(
            ch.notifications,
            vec![Cow::Borrowed("notifychannelcreated")]
        );
        assert!(ch.own_rows_only);
        assert!(ch.echo_key.is_none());
        assert!(ch.correlated.is_none());

        for (command, answer) in [
            ("ftinitdownload", "notifystartdownload"),
            ("ftinitupload", "notifystartupload"),
        ] {
            let spec = response_spec(command).expect(command);
            assert!(spec.notifications.is_empty());
            assert_eq!(
                spec.correlated,
                Some(CorrelatedResponseSpec {
                    notifications: vec![
                        Cow::Borrowed(answer),
                        Cow::Borrowed("notifystatusfiletransfer"),
                    ],
                    key: Cow::Borrowed("clientftfid"),
                    failure: Some(Cow::Borrowed("notifystatusfiletransfer")),
                    ends_command: false,
                })
            );
        }
    }

    #[test]
    fn attaches_and_reads_voice_response_on_command_request() {
        let base = CommandRequest::new("s3ft_getpresignedurl");
        assert!(get_voice_response(&base).is_none());

        let spec = ResponseSpec::correlated(&["notify_presigned_urls"], "return_code", None, true);
        let tagged = with_voice_response(base, spec.clone());
        assert_eq!(get_voice_response(&tagged), Some(&spec));
    }
}
