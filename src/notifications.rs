//! Server notification parsing and dispatch, aligned with `teamspeak-js/src/core/notifications.ts`

use std::collections::HashMap;

use crate::helpers::{parse_i10, parse_u16, parse_u64};
use crate::types::*;
use crate::view::ViewStore;

#[derive(Debug, Clone)]
pub enum NotificationResult {
    ClientEnter {
        event: Box<ClientEnterEvent>,
    },
    ClientLeave {
        event: Box<ClientLeftViewEvent>,
        is_self: bool,
    },
    ClientMoved {
        event: ClientMovedEvent,
    },
    ClientUpdated {
        event: Box<ClientUpdatedEvent>,
    },
    ClientServerGroupAdded {
        event: ClientServerGroupEvent,
    },
    ClientServerGroupRemoved {
        event: ClientServerGroupEvent,
    },
    ClientChannelGroupChanged {
        event: ClientChannelGroupChangedEvent,
    },
    TextMessage {
        message: TextMessage,
    },
    Poked {
        event: PokeEvent,
    },
    StartUpload {
        info: FileUploadInfo,
    },
    StartDownload {
        info: FileDownloadInfo,
    },
    FileTransferStatus {
        info: FileTransferStatusInfo,
    },
    PluginCommand {
        event: PluginCommandEvent,
    },
    ServerEdited {
        event: ServerEditedEvent,
    },
    ServerUpdated {
        params: HashMap<String, String>,
    },
    ChannelCreated {
        event: Box<ChannelCreatedEvent>,
    },
    ChannelEdited {
        event: Box<ChannelEditedEvent>,
    },
    ChannelMoved {
        event: ChannelMovedEvent,
    },
    ChannelDeleted {
        event: Box<ChannelDeletedEvent>,
    },
    ChannelDescriptionChanged {
        event: ChannelDescriptionChangedEvent,
    },
    ChannelPasswordChanged {
        event: ChannelPasswordChangedEvent,
    },
    ChannelSubscribed {
        event: ChannelSubscribedEvent,
    },
    ChannelUnsubscribed {
        event: ChannelUnsubscribedEvent,
    },
    ClientChatComposing {
        event: ClientChatComposingEvent,
    },
    ClientChatClosed {
        event: ClientChatClosedEvent,
    },
    RawNotification {
        name: String,
        items: Vec<HashMap<String, String>>,
    },
}

/// Parse one `notify*` notification and apply it to [`ViewStore`] according to the 7 roster rules.
pub(crate) fn handle_notification(
    cmd_name: &str,
    params: &HashMap<String, String>,
    self_clid: i32,
    view: &mut ViewStore,
) -> NotificationResult {
    match cmd_name {
        "notifycliententerview" => handle_client_enter_view(cmd_name, params, view),
        "notifyclientleftview" => handle_client_left_view(cmd_name, params, self_clid, view),
        "notifyclientmoved" => handle_client_moved(cmd_name, params, view),
        "notifyclientupdated" => handle_client_updated(cmd_name, params, view),
        "notifyservergroupclientadded" => handle_server_group_member(cmd_name, params, true),
        "notifyservergroupclientdeleted" => handle_server_group_member(cmd_name, params, false),
        "notifyclientchannelgroupchanged" => {
            handle_client_channel_group_changed(cmd_name, params, view)
        }
        "notifytextmessage" => handle_text_message(params, view),
        "notifyclientpoke" => handle_client_poked(params),
        "notifyserveredited" => handle_server_edited(params),
        "notifyserverupdated" => NotificationResult::ServerUpdated {
            params: params.clone(),
        },
        "notifyplugincmd" | "notifyplugincommand" => handle_plugin_command(params, view),
        "notifyclientchatcomposing" => handle_chat_composing(cmd_name, params),
        "notifyclientchatclosed" => handle_chat_closed(cmd_name, params),
        "notifychannelcreated" => handle_channel_created(cmd_name, params, view),
        "notifychanneledited" => handle_channel_edited(cmd_name, params, view),
        "notifychannelmoved" => handle_channel_moved(cmd_name, params, view),
        "notifychanneldeleted" => match channel_id_of(params, "cid") {
            0 => {
                view.mark_channel_inconsistent();
                raw_notification(cmd_name, params)
            }
            channel_id => {
                let previous = view.apply_channel_deleted(channel_id);
                NotificationResult::ChannelDeleted {
                    event: Box::new(ChannelDeletedEvent {
                        channel_id,
                        previous,
                        invoker_id: invoker_id_of(params),
                        invoker_name: invoker_name_of(params),
                        invoker_uid: invoker_uid_of(params),
                    }),
                }
            }
        },
        "notifychanneldescriptionchanged" => match channel_id_of(params, "cid") {
            0 => raw_notification(cmd_name, params),
            channel_id => NotificationResult::ChannelDescriptionChanged {
                event: ChannelDescriptionChangedEvent { channel_id },
            },
        },
        "notifychannelpasswordchanged" => match channel_id_of(params, "cid") {
            0 => raw_notification(cmd_name, params),
            channel_id => NotificationResult::ChannelPasswordChanged {
                event: ChannelPasswordChangedEvent { channel_id },
            },
        },
        "notifychannelsubscribed" => match channel_id_of(params, "cid") {
            0 => raw_notification(cmd_name, params),
            channel_id => NotificationResult::ChannelSubscribed {
                event: ChannelSubscribedEvent { channel_id },
            },
        },
        "notifychannelunsubscribed" => match channel_id_of(params, "cid") {
            0 => raw_notification(cmd_name, params),
            channel_id => {
                view.drop_channel(channel_id);
                NotificationResult::ChannelUnsubscribed {
                    event: ChannelUnsubscribedEvent { channel_id },
                }
            }
        },
        "notifystartupload" => {
            let info = handle_start_upload(params);
            NotificationResult::StartUpload { info }
        }
        "notifystartdownload" => {
            let info = handle_start_download(params);
            NotificationResult::StartDownload { info }
        }
        "notifystatusfiletransfer" => {
            let info = handle_file_transfer_status(params);
            NotificationResult::FileTransferStatus { info }
        }
        _ => raw_notification(cmd_name, params),
    }
}

fn raw_notification(cmd_name: &str, params: &HashMap<String, String>) -> NotificationResult {
    NotificationResult::RawNotification {
        name: cmd_name.to_string(),
        items: vec![params.clone()],
    }
}

fn channel_id_of(params: &HashMap<String, String>, key: &str) -> u64 {
    parse_u64(params.get(key).map(|s| s.as_str()).unwrap_or(""))
}

fn opt_channel_id_of(params: &HashMap<String, String>, key: &str) -> Option<u64> {
    params.get(key).map(|s| parse_u64(s))
}

fn client_id_of(params: &HashMap<String, String>) -> i32 {
    parse_u16(params.get("clid").map(|s| s.as_str()).unwrap_or(""))
}

fn invoker_id_of(params: &HashMap<String, String>) -> i32 {
    parse_u16(params.get("invokerid").map(|s| s.as_str()).unwrap_or(""))
}

fn invoker_name_of(params: &HashMap<String, String>) -> String {
    params.get("invokername").cloned().unwrap_or_default()
}

fn invoker_uid_of(params: &HashMap<String, String>) -> String {
    params.get("invokeruid").cloned().unwrap_or_default()
}

fn handle_channel_created(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        view.mark_channel_inconsistent();
        return raw_notification(cmd_name, params);
    }
    let changes = crate::view::parse_channel_changes(params);
    let channel = crate::view::build_created_channel(channel_id, &changes);
    view.apply_channel_created(channel.clone(), changes.order);
    NotificationResult::ChannelCreated {
        event: Box::new(ChannelCreatedEvent {
            channel_id,
            parent_id: channel_id_of(params, "cpid"),
            channel,
            changes,
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        }),
    }
}

fn handle_channel_edited(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        view.mark_channel_inconsistent();
        return raw_notification(cmd_name, params);
    }
    let reason_id = parse_i10(params.get("reasonid").map(|s| s.as_str()).unwrap_or(""));
    if reason_id == 9 && !params.contains_key("invokerid") {
        return raw_notification(cmd_name, params);
    }
    let changes = crate::view::parse_channel_changes(params);
    let current = view.apply_channel_edited(channel_id, &changes);
    NotificationResult::ChannelEdited {
        event: Box::new(ChannelEditedEvent {
            channel_id,
            reason_id,
            changes,
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
            current,
        }),
    }
}

fn handle_channel_moved(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        view.mark_channel_inconsistent();
        return raw_notification(cmd_name, params);
    }
    let parent_id = channel_id_of(params, "cpid");
    let order = channel_id_of(params, "order");
    view.apply_channel_moved(channel_id, parent_id, order);
    NotificationResult::ChannelMoved {
        event: ChannelMovedEvent {
            channel_id,
            parent_id,
            order,
            reason_id: parse_i10(params.get("reasonid").map(|s| s.as_str()).unwrap_or("")),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        },
    }
}

fn handle_chat_composing(cmd_name: &str, params: &HashMap<String, String>) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    NotificationResult::ClientChatComposing {
        event: ClientChatComposingEvent {
            client_id: clid,
            uid: params.get("cluid").cloned().unwrap_or_default(),
        },
    }
}

fn handle_chat_closed(cmd_name: &str, params: &HashMap<String, String>) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    NotificationResult::ClientChatClosed {
        event: ClientChatClosedEvent {
            client_id: clid,
            uid: params.get("cluid").cloned().unwrap_or_default(),
        },
    }
}

fn handle_client_enter_view(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let Some(client) = crate::view::parse_client(params) else {
        return raw_notification(cmd_name, params);
    };
    view.enter_client(client.clone());
    NotificationResult::ClientEnter {
        event: Box::new(ClientEnterEvent {
            client,
            from_channel_id: opt_channel_id_of(params, "cfid"),
            reason_id: params.get("reasonid").map(|v| parse_i10(v)),
        }),
    }
}

fn handle_client_left_view(
    cmd_name: &str,
    params: &HashMap<String, String>,
    self_clid: i32,
    view: &mut ViewStore,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    let is_self = clid == self_clid;
    let previous = view.leave_client(clid);
    let ban_duration_ms = params
        .get("bantime")
        .filter(|raw| !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|raw| raw.parse::<u64>().ok())
        .map(|secs| secs.saturating_mul(1000));

    let event = ClientLeftViewEvent {
        id: clid,
        from_channel_id: opt_channel_id_of(params, "cfid"),
        target_channel_id: opt_channel_id_of(params, "ctid"),
        reason_id: parse_i10(params.get("reasonid").map(|s| s.as_str()).unwrap_or("")),
        reason_msg: params.get("reasonmsg").cloned().unwrap_or_default(),
        invoker_id: invoker_id_of(params),
        invoker_name: invoker_name_of(params),
        invoker_uid: invoker_uid_of(params),
        ban_duration_ms,
        previous,
    };

    NotificationResult::ClientLeave {
        event: Box::new(event),
        is_self,
    }
}

fn handle_client_moved(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    let ctid = channel_id_of(params, "ctid");
    let previous_channel = view.move_client(clid, ctid);
    let from_channel_id = match opt_channel_id_of(params, "cfid") {
        Some(cfid) => Some(cfid),
        None => previous_channel,
    };

    NotificationResult::ClientMoved {
        event: ClientMovedEvent {
            id: clid,
            target_channel_id: ctid,
            from_channel_id,
            reason_id: parse_i10(params.get("reasonid").map(|s| s.as_str()).unwrap_or("")),
            reason_msg: params.get("reasonmsg").cloned().unwrap_or_default(),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        },
    }
}

fn handle_client_updated(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    let changes = crate::view::parse_client_changes(params);
    let current = view.update_client(clid, &changes);

    NotificationResult::ClientUpdated {
        event: Box::new(ClientUpdatedEvent {
            id: clid,
            changes,
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
            current,
        }),
    }
}

/// Server group add/remove notifications do not rewrite the roster; the accompanying `notifyclientupdated` carries the full `client_servergroups`.
fn handle_server_group_member(
    cmd_name: &str,
    params: &HashMap<String, String>,
    added: bool,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    let event = ClientServerGroupEvent {
        group_id: parse_u64(params.get("sgid").map(|s| s.as_str()).unwrap_or("")),
        client_id: clid,
        nickname: params.get("name").cloned().unwrap_or_default(),
        uid: params.get("cluid").cloned().unwrap_or_default(),
        invoker_id: invoker_id_of(params),
        invoker_name: invoker_name_of(params),
        invoker_uid: invoker_uid_of(params),
    };
    if added {
        NotificationResult::ClientServerGroupAdded { event }
    } else {
        NotificationResult::ClientServerGroupRemoved { event }
    }
}

fn handle_client_channel_group_changed(
    cmd_name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return raw_notification(cmd_name, params);
    }
    let channel_id = channel_id_of(params, "cid");
    let channel_group_id = parse_u64(params.get("cgid").map(|s| s.as_str()).unwrap_or(""));
    let inherited = channel_id_of(params, "cgi");
    view.set_client_channel_group(clid, channel_id, channel_group_id, inherited);

    NotificationResult::ClientChannelGroupChanged {
        event: ClientChannelGroupChangedEvent {
            client_id: clid,
            channel_id,
            channel_group_id,
            channel_group_inherited_channel_id: inherited,
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        },
    }
}

fn handle_text_message(params: &HashMap<String, String>, view: &ViewStore) -> NotificationResult {
    let invoker_id = invoker_id_of(params);
    let invoker_info = view.client(invoker_id);

    let message = TextMessage {
        target_mode: parse_i10(params.get("targetmode").map(|s| s.as_str()).unwrap_or("")),
        target_id: parse_u64(params.get("target").map(|s| s.as_str()).unwrap_or("")),
        invoker_id,
        invoker_name: invoker_name_of(params),
        invoker_uid: params
            .get("invokeruid")
            .cloned()
            .or_else(|| invoker_info.as_ref().and_then(|i| i.uid.clone()))
            .unwrap_or_default(),
        message: params.get("msg").cloned().unwrap_or_default(),
        invoker_groups: invoker_info.and_then(|i| i.server_groups),
    };

    NotificationResult::TextMessage { message }
}

fn normalize_transfer_ip(raw: Option<&String>) -> Option<String> {
    let trimmed = raw?.trim();
    let host = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if host.is_empty() || host == "0.0.0.0" || host == "::" {
        None
    } else {
        Some(host.to_string())
    }
}

fn handle_start_upload(params: &HashMap<String, String>) -> FileUploadInfo {
    FileUploadInfo {
        client_file_transfer_id: parse_u16(
            params.get("clientftfid").map(|s| s.as_str()).unwrap_or(""),
        ),
        server_file_transfer_id: parse_u16(
            params.get("serverftfid").map(|s| s.as_str()).unwrap_or(""),
        ),
        file_transfer_key: params.get("ftkey").cloned().unwrap_or_default(),
        port: parse_u16(params.get("port").map(|s| s.as_str()).unwrap_or("")),
        size: parse_u64(params.get("size").map(|s| s.as_str()).unwrap_or("")),
        seek_position: parse_u64(params.get("seekpos").map(|s| s.as_str()).unwrap_or("")),
        ip: normalize_transfer_ip(params.get("ip")),
    }
}

fn handle_start_download(params: &HashMap<String, String>) -> FileDownloadInfo {
    FileDownloadInfo {
        client_file_transfer_id: parse_u16(
            params.get("clientftfid").map(|s| s.as_str()).unwrap_or(""),
        ),
        server_file_transfer_id: parse_u16(
            params.get("serverftfid").map(|s| s.as_str()).unwrap_or(""),
        ),
        file_transfer_key: params.get("ftkey").cloned().unwrap_or_default(),
        port: parse_u16(params.get("port").map(|s| s.as_str()).unwrap_or("")),
        size: parse_u64(params.get("size").map(|s| s.as_str()).unwrap_or("")),
        seek_position: parse_u64(params.get("seekpos").map(|s| s.as_str()).unwrap_or("")),
        ip: normalize_transfer_ip(params.get("ip")),
    }
}

fn handle_file_transfer_status(params: &HashMap<String, String>) -> FileTransferStatusInfo {
    FileTransferStatusInfo {
        client_file_transfer_id: parse_u16(
            params.get("clientftfid").map(|s| s.as_str()).unwrap_or(""),
        ),
        status: parse_i10(params.get("status").map(|s| s.as_str()).unwrap_or("")),
        message: params.get("msg").cloned().unwrap_or_default(),
    }
}

fn handle_client_poked(params: &HashMap<String, String>) -> NotificationResult {
    NotificationResult::Poked {
        event: PokeEvent {
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
            message: params.get("msg").cloned().unwrap_or_default(),
        },
    }
}

fn handle_server_edited(params: &HashMap<String, String>) -> NotificationResult {
    let changes = params
        .iter()
        .filter(|(k, _)| k.starts_with("virtualserver_"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    NotificationResult::ServerEdited {
        event: ServerEditedEvent {
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
            changes,
        },
    }
}

/// Pass plugin commands through without filtering; when the notification omits the invoker, fall back to [`ViewStore::client`].
fn handle_plugin_command(params: &HashMap<String, String>, view: &ViewStore) -> NotificationResult {
    let invoker_id = invoker_id_of(params);
    let invoker_info = view.client(invoker_id);
    let invoker_name = params
        .get("invokername")
        .cloned()
        .or_else(|| invoker_info.as_ref().map(|i| i.nickname.clone()))
        .unwrap_or_default();
    let invoker_uid = params
        .get("invokeruid")
        .cloned()
        .or_else(|| invoker_info.as_ref().and_then(|i| i.uid.clone()))
        .unwrap_or_default();

    NotificationResult::PluginCommand {
        event: PluginCommandEvent {
            name: params.get("name").cloned().unwrap_or_default(),
            data: params.get("data").cloned().unwrap_or_default(),
            invoker_id,
            invoker_name,
            invoker_uid,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn client_enter_view_uses_ctid_and_carries_cfid_and_reason() {
        let mut view = ViewStore::default();
        let params = make_params(&[
            ("clid", "42"),
            ("cfid", "0"),
            ("ctid", "100"),
            ("reasonid", "2"),
            ("client_nickname", "testuser"),
            ("client_unique_identifier", "abc123"),
            ("client_type", "0"),
            ("client_servergroups", "1,2,3"),
        ]);
        let result = handle_notification("notifycliententerview", &params, 1, &mut view);
        match result {
            NotificationResult::ClientEnter { event } => {
                assert_eq!(event.client.id, 42);
                assert_eq!(event.client.channel_id, 100);
                assert_eq!(event.client.nickname, "testuser");
                assert_eq!(event.client.server_groups, Some(vec![1, 2, 3]));
                assert_eq!(event.from_channel_id, Some(0));
                assert_eq!(event.reason_id, Some(2));
                assert_eq!(view.client(42).expect("client").nickname, "testuser");
            }
            _ => panic!("expected ClientEnter"),
        }
    }

    #[test]
    fn client_left_view_reads_bantime_previous_and_channels() {
        let mut view = ViewStore::default();
        view.enter_client(ClientInfo {
            id: 7,
            nickname: "Alice".into(),
            uid: Some("uid7".into()),
            channel_id: 2,
            ..ClientInfo::default()
        });

        let temp = handle_notification(
            "notifyclientleftview",
            &make_params(&[
                ("clid", "7"),
                ("cfid", "2"),
                ("ctid", "0"),
                ("reasonid", "6"),
                ("reasonmsg", "banned"),
                ("bantime", "15"),
                ("invokerid", "2"),
                ("invokername", "Admin"),
                ("invokeruid", "auid"),
            ]),
            1,
            &mut view,
        );
        match temp {
            NotificationResult::ClientLeave { event, is_self } => {
                assert!(!is_self);
                assert_eq!(event.id, 7);
                assert_eq!(event.from_channel_id, Some(2));
                assert_eq!(event.target_channel_id, Some(0));
                assert_eq!(event.ban_duration_ms, Some(15_000));
                assert_eq!(event.invoker_id, 2);
                assert_eq!(event.invoker_name, "Admin");
                assert_eq!(event.invoker_uid, "auid");
                assert_eq!(
                    event.previous.as_ref().map(|c| c.nickname.as_str()),
                    Some("Alice")
                );
                assert!(view.client(7).is_none());
            }
            _ => panic!("expected ClientLeave"),
        }

        // bantime=0 => permanent ban (Some(0)); missing or negative => None.
        let perm = handle_notification(
            "notifyclientleftview",
            &make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "0")]),
            1,
            &mut view,
        );
        assert!(matches!(
            perm,
            NotificationResult::ClientLeave { ref event, .. } if event.ban_duration_ms == Some(0)
        ));

        let bad = handle_notification(
            "notifyclientleftview",
            &make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "-1")]),
            1,
            &mut view,
        );
        assert!(matches!(
            bad,
            NotificationResult::ClientLeave { ref event, .. } if event.ban_duration_ms.is_none()
        ));
    }

    #[test]
    fn client_moved_prefers_cfid_and_falls_back_to_roster_on_ts3() {
        let mut view = ViewStore::default();
        view.enter_client(ClientInfo {
            id: 7,
            nickname: "Alice".into(),
            channel_id: 2,
            ..ClientInfo::default()
        });

        // Without cfid, fill from_channel_id from the roster before the move.
        let ts3 = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "7"), ("ctid", "4"), ("reasonid", "0")]),
            7,
            &mut view,
        );
        match ts3 {
            NotificationResult::ClientMoved { event } => {
                assert_eq!(event.from_channel_id, Some(2));
                assert_eq!(event.target_channel_id, 4);
                assert_eq!(event.invoker_id, 0);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
                assert_eq!(view.client(7).unwrap().channel_id, 4);
            }
            _ => panic!("expected ClientMoved"),
        }

        // With cfid, prefer cfid and keep reasonmsg.
        let ts6 = handle_notification(
            "notifyclientmoved",
            &make_params(&[
                ("clid", "7"),
                ("cfid", "3"),
                ("ctid", "1"),
                ("reasonid", "4"),
                ("reasonmsg", "bye"),
                ("invokerid", "9"),
                ("invokername", "Admin"),
                ("invokeruid", "adm"),
            ]),
            1,
            &mut view,
        );
        match ts6 {
            NotificationResult::ClientMoved { event } => {
                assert_eq!(event.from_channel_id, Some(3));
                assert_eq!(event.target_channel_id, 1);
                assert_eq!(event.reason_msg, "bye");
                assert_eq!(event.invoker_id, 9);
            }
            _ => panic!("expected ClientMoved"),
        }

        // Unknown client and no cfid: from_channel_id is None.
        let unknown = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "8"), ("ctid", "4")]),
            1,
            &mut view,
        );
        assert!(matches!(
            unknown,
            NotificationResult::ClientMoved {
                event: ClientMovedEvent {
                    from_channel_id: None,
                    ..
                }
            }
        ));
    }

    #[test]
    fn clid_zero_drops_all_client_notifications_to_raw() {
        let mut view = ViewStore::default();
        for name in [
            "notifycliententerview",
            "notifyclientleftview",
            "notifyclientmoved",
            "notifyclientupdated",
            "notifyservergroupclientadded",
            "notifyservergroupclientdeleted",
            "notifyclientchannelgroupchanged",
        ] {
            for params in [
                make_params(&[("clid", "0"), ("ctid", "1")]),
                make_params(&[("ctid", "1")]),
            ] {
                assert!(
                    matches!(
                        handle_notification(name, &params, 0, &mut view),
                        NotificationResult::RawNotification { .. }
                    ),
                    "expected RawNotification for {name} with {params:?}"
                );
            }
        }
        assert!(view.clients().is_empty());
    }

    #[test]
    fn notifyclientupdated_emits_for_unknown_client_without_inserting() {
        let mut view = ViewStore::default();
        let res = handle_notification(
            "notifyclientupdated",
            &make_params(&[
                ("clid", "9"),
                ("client_away", "1"),
                ("invokerid", "2"),
                ("invokername", "Admin"),
                ("invokeruid", "auid"),
            ]),
            1,
            &mut view,
        );
        match res {
            NotificationResult::ClientUpdated { event } => {
                assert_eq!(event.id, 9);
                assert_eq!(event.changes.away, Patch::Set(true));
                assert_eq!(event.invoker_id, 2);
                assert_eq!(event.invoker_name, "Admin");
                assert_eq!(event.current, None);
            }
            _ => panic!("expected ClientUpdated"),
        }
        assert!(view.clients().is_empty());
    }

    #[test]
    fn server_group_notifications_do_not_touch_roster_in_either_order() {
        let enter = make_params(&[
            ("clid", "7"),
            ("ctid", "1"),
            ("client_nickname", "Alice"),
            ("client_servergroups", "6"),
        ]);
        let added = (
            "notifyservergroupclientadded",
            make_params(&[
                ("sgid", "8"),
                ("clid", "7"),
                ("name", "Alice"),
                ("cluid", "uid"),
                ("invokerid", "2"),
                ("invokername", "Admin"),
                ("invokeruid", "auid"),
            ]),
        );
        let updated = (
            "notifyclientupdated",
            make_params(&[("clid", "7"), ("client_servergroups", "6,8")]),
        );
        let text = make_params(&[("invokerid", "7"), ("msg", "hi")]);

        // Group-only events do not rewrite the roster.
        let mut check_only = ViewStore::default();
        handle_notification("notifycliententerview", &enter, 1, &mut check_only);
        let added_res = handle_notification(added.0, &added.1, 1, &mut check_only);
        assert!(matches!(
            added_res,
            NotificationResult::ClientServerGroupAdded {
                event: ClientServerGroupEvent {
                    group_id: 8,
                    client_id: 7,
                    ..
                }
            }
        ));
        assert_eq!(check_only.client(7).unwrap().server_groups, Some(vec![6]));

        // Under both reorderings the final roster matches the text message invoker_groups.
        for order in [[&added, &updated], [&updated, &added]] {
            let mut view = ViewStore::default();
            handle_notification("notifycliententerview", &enter, 1, &mut view);
            for (name, params) in order {
                handle_notification(name, params, 1, &mut view);
            }
            let msg = handle_notification("notifytextmessage", &text, 1, &mut view);
            assert!(matches!(
                msg,
                NotificationResult::TextMessage {
                    message: TextMessage {
                        invoker_groups: Some(ref g),
                        ..
                    }
                } if g == &vec![6, 8]
            ));
            assert_eq!(view.client(7).unwrap().server_groups, Some(vec![6, 8]));
        }
    }

    #[test]
    fn channel_group_changed_updates_only_matching_channel() {
        let mut view = ViewStore::default();
        handle_notification(
            "notifycliententerview",
            &make_params(&[
                ("clid", "7"),
                ("ctid", "3"),
                ("client_channel_group_id", "8"),
            ]),
            1,
            &mut view,
        );

        let other = handle_notification(
            "notifyclientchannelgroupchanged",
            &make_params(&[
                ("clid", "7"),
                ("cid", "4"),
                ("cgid", "5"),
                ("cgi", "4"),
                ("invokerid", "0"),
                ("invokername", "Server"),
            ]),
            1,
            &mut view,
        );
        assert!(matches!(
            other,
            NotificationResult::ClientChannelGroupChanged { .. }
        ));
        assert_eq!(view.client(7).unwrap().channel_group_id, Some(8));

        let same = handle_notification(
            "notifyclientchannelgroupchanged",
            &make_params(&[
                ("clid", "7"),
                ("cid", "3"),
                ("cgid", "5"),
                ("cgi", "2"),
                ("invokerid", "0"),
                ("invokername", "Server"),
            ]),
            1,
            &mut view,
        );
        assert!(matches!(
            same,
            NotificationResult::ClientChannelGroupChanged {
                event: ClientChannelGroupChangedEvent {
                    client_id: 7,
                    channel_id: 3,
                    channel_group_id: 5,
                    channel_group_inherited_channel_id: 2,
                    ..
                }
            }
        ));
        let stored = view.client(7).unwrap();
        assert_eq!(stored.channel_group_id, Some(5));
        assert_eq!(stored.channel_group_inherited_channel_id, Some(2));
    }

    #[test]
    fn text_message_leaves_groups_none_for_unknown_sender() {
        let mut view = ViewStore::default();
        let res = handle_notification(
            "notifytextmessage",
            &make_params(&[("invokerid", "10"), ("msg", "hello")]),
            1,
            &mut view,
        );
        match res {
            NotificationResult::TextMessage { message } => {
                assert_eq!(message.invoker_groups, None);
                assert_eq!(message.message, "hello");
            }
            _ => panic!("expected TextMessage"),
        }
    }

    #[test]
    fn plugin_command_passes_through_without_roster_entry_and_falls_back_when_known() {
        let mut view = ViewStore::default();

        // Unknown senders still pass through without filtering.
        let cmd_unknown = crate::command::parse_command(
            "notifyplugincmd name=test_plugin data=foo\\sbar invokerid=42",
        )
        .expect("parse");
        match handle_notification(&cmd_unknown.name, &cmd_unknown.params, 0, &mut view) {
            NotificationResult::PluginCommand { event } => {
                assert_eq!(event.name, "test_plugin");
                assert_eq!(event.data, "foo bar");
                assert_eq!(event.invoker_id, 42);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
            }
            _ => panic!("expected PluginCommand"),
        }

        // Fill nickname and uid from the roster when known.
        view.enter_client(ClientInfo {
            id: 99,
            nickname: "CachedUser".into(),
            uid: Some("cached_uid_123".into()),
            channel_id: 1,
            ..ClientInfo::default()
        });
        let cmd_known = crate::command::parse_command(
            "notifyplugincmd name=query_test data=payload invokerid=99",
        )
        .expect("parse");
        match handle_notification(&cmd_known.name, &cmd_known.params, 0, &mut view) {
            NotificationResult::PluginCommand { event } => {
                assert_eq!(event.invoker_id, 99);
                assert_eq!(event.invoker_name, "CachedUser");
                assert_eq!(event.invoker_uid, "cached_uid_123");
            }
            _ => panic!("expected PluginCommand"),
        }
    }

    #[test]
    fn test_server_edited_and_updated_notifications() {
        let mut view = ViewStore::default();
        let edited_cmd = crate::command::parse_command(
            "notifyserveredited invokerid=5 invokername=Admin invokeruid=uid-admin virtualserver_name=Updated\\sServer virtualserver_icon_id=0",
        )
        .expect("parse");
        match handle_notification(&edited_cmd.name, &edited_cmd.params, 0, &mut view) {
            NotificationResult::ServerEdited { event } => {
                assert_eq!(event.invoker_id, 5);
                assert_eq!(
                    event.changes.get("virtualserver_name").map(String::as_str),
                    Some("Updated Server")
                );
            }
            _ => panic!("expected ServerEdited"),
        }

        let updated_cmd = crate::command::parse_command(
            "notifyserverupdated virtualserver_name=Live\\sRoom virtualserver_clientsonline=12",
        )
        .expect("parse");
        assert!(matches!(
            handle_notification(&updated_cmd.name, &updated_cmd.params, 0, &mut view),
            NotificationResult::ServerUpdated { .. }
        ));
    }

    #[test]
    fn channel_created_and_edited_parse_typed_changes_and_current() {
        let mut view = ViewStore::default();
        view.reset();
        view.finish();

        // 1. Temporary channel creation: only name / order / cpid.
        let created = handle_notification(
            "notifychannelcreated",
            &make_params(&[
                ("cid", "247"),
                ("cpid", "0"),
                ("channel_name", "tmp-room"),
                ("channel_order", "0"),
                (
                    "channel_unique_identifier",
                    "96fd8883-d846-4c13-88a8-680c2d4cad19",
                ),
                ("invokerid", "413"),
                ("invokername", "admin"),
                ("invokeruid", "serveradmin"),
            ]),
            1,
            &mut view,
        );
        match created {
            NotificationResult::ChannelCreated { event } => {
                assert_eq!(event.channel_id, 247);
                assert_eq!(event.parent_id, 0);
                assert_eq!(event.changes.name.as_deref(), Some("tmp-room"));
                assert_eq!(event.changes.parent_id, Some(0));
                assert_eq!(event.changes.order, Some(0));
                assert_eq!(
                    event.changes.uid,
                    Patch::Set("96fd8883-d846-4c13-88a8-680c2d4cad19".to_string())
                );
                assert_eq!(event.changes.description, Patch::Unchanged);
                assert_eq!(event.channel.codec, Some(4));
                assert_eq!(event.channel.max_clients, Some(-1));
                assert_eq!(event.channel.is_max_clients_unlimited, Some(true));
                assert_eq!(event.channel.description, None);
            }
            other => panic!("expected ChannelCreated, got {other:?}"),
        }

        // 2. Channel edit: returns typed changes plus the merged current.
        let edited = handle_notification(
            "notifychanneledited",
            &make_params(&[
                ("cid", "247"),
                ("reasonid", "10"),
                ("invokerid", "413"),
                ("invokername", "admin"),
                ("invokeruid", "serveradmin"),
                ("channel_topic", "New Topic"),
                ("channel_maxclients", "8"),
                ("channel_flag_maxclients_unlimited", "0"),
            ]),
            1,
            &mut view,
        );
        match edited {
            NotificationResult::ChannelEdited { event } => {
                assert_eq!(event.channel_id, 247);
                assert_eq!(event.reason_id, 10);
                assert_eq!(event.changes.topic, Patch::Set("New Topic".to_string()));
                assert_eq!(event.changes.max_clients, Patch::Set(8));
                assert_eq!(event.changes.is_max_clients_unlimited, Patch::Set(false));
                let current = event.current.expect("live channel merged");
                assert_eq!(current.name, "tmp-room");
                assert_eq!(current.topic.as_deref(), Some("New Topic"));
                assert_eq!(current.max_clients, Some(8));
                assert_eq!(current.is_max_clients_unlimited, Some(false));
                assert_eq!(current.description, None);
            }
            other => panic!("expected ChannelEdited, got {other:?}"),
        }

        // 3. reasonid=9 without invokerid is a channelgetdescription reply; keep RawNotification.
        assert!(matches!(
            handle_notification(
                "notifychanneledited",
                &make_params(&[
                    ("cid", "247"),
                    ("reasonid", "9"),
                    ("channel_description", "desc"),
                ]),
                1,
                &mut view,
            ),
            NotificationResult::RawNotification { .. }
        ));
        // With invokerid it is still an edit.
        assert!(matches!(
            handle_notification(
                "notifychanneledited",
                &make_params(&[
                    ("cid", "247"),
                    ("reasonid", "9"),
                    ("invokerid", "0"),
                    ("channel_description", "desc"),
                ]),
                1,
                &mut view,
            ),
            NotificationResult::ChannelEdited { .. }
        ));
        // cid=0 or missing falls back to RawNotification.
        assert!(matches!(
            handle_notification(
                "notifychannelcreated",
                &make_params(&[("cid", "0"), ("channel_name", "bad")]),
                1,
                &mut view,
            ),
            NotificationResult::RawNotification { .. }
        ));
    }

    #[test]
    fn chat_composing_and_chat_closed_parse_and_leave_roster_alone() {
        let mut view = ViewStore::default();
        handle_notification(
            "notifycliententerview",
            &make_params(&[("clid", "7"), ("ctid", "3"), ("client_nickname", "Alice")]),
            1,
            &mut view,
        );
        let before = view.client(7).unwrap();

        match handle_notification(
            "notifyclientchatcomposing",
            &make_params(&[("clid", "414"), ("cluid", "3uqfDxx4tyjGikeopsVuxsmmiW8=")]),
            1,
            &mut view,
        ) {
            NotificationResult::ClientChatComposing { event } => {
                assert_eq!(event.client_id, 414);
                assert_eq!(event.uid, "3uqfDxx4tyjGikeopsVuxsmmiW8=");
            }
            other => panic!("expected ClientChatComposing, got {other:?}"),
        }

        match handle_notification(
            "notifyclientchatclosed",
            &make_params(&[("clid", "414"), ("cluid", "3uqfDxx4tyjGikeopsVuxsmmiW8=")]),
            1,
            &mut view,
        ) {
            NotificationResult::ClientChatClosed { event } => {
                assert_eq!(event.client_id, 414);
                assert_eq!(event.uid, "3uqfDxx4tyjGikeopsVuxsmmiW8=");
            }
            other => panic!("expected ClientChatClosed, got {other:?}"),
        }

        // Missing clid or clid 0 falls back to RawNotification.
        for name in ["notifyclientchatcomposing", "notifyclientchatclosed"] {
            assert!(matches!(
                handle_notification(name, &make_params(&[("cluid", "x")]), 1, &mut view),
                NotificationResult::RawNotification { .. }
            ));
            assert!(matches!(
                handle_notification(
                    name,
                    &make_params(&[("clid", "0"), ("cluid", "x")]),
                    1,
                    &mut view
                ),
                NotificationResult::RawNotification { .. }
            ));
        }

        // Chat state notifications do not change the client roster.
        assert_eq!(view.clients().len(), 1);
        assert_eq!(view.client(7).unwrap(), before);
    }
}
