//! Server notification parsing and dispatch, aligned with `teamspeak-js/src/core/notifications.ts`.

use std::collections::HashMap;

use crate::core::helpers::{parse_i10, parse_u16, parse_u64};
use crate::core::types::*;

/// Client roster map updated by [`handle_notification`] (mirrors JS `Map<number, ClientEntry>`).
pub(crate) trait ClientRoster {
    fn get_client(&self, id: i32) -> Option<ClientInfo>;
    fn set_client(&mut self, id: i32, client: ClientInfo);
    fn remove_client(&mut self, id: i32) -> Option<ClientInfo>;

    fn move_client(&mut self, id: i32, channel_id: u64) -> Option<u64> {
        let mut existing = self.get_client(id)?;
        let previous = existing.channel_id;
        existing.channel_id = channel_id;
        self.set_client(id, existing);
        Some(previous)
    }

    fn update_client(&mut self, id: i32, changes: &ClientChanges) {
        if let Some(existing) = self.get_client(id) {
            let next = crate::client::view::apply_client_changes(&existing, changes);
            self.set_client(id, next);
        }
    }

    fn set_client_channel_group(
        &mut self,
        id: i32,
        channel_id: u64,
        channel_group_id: u64,
        inherited_channel_id: u64,
    ) {
        if let Some(mut existing) = self.get_client(id)
            && existing.channel_id == channel_id
        {
            existing.channel_group_id = Some(channel_group_id);
            existing.channel_group_inherited_channel_id = Some(inherited_channel_id);
            self.set_client(id, existing);
        }
    }
}

impl ClientRoster for HashMap<i32, ClientInfo> {
    fn get_client(&self, id: i32) -> Option<ClientInfo> {
        self.get(&id).cloned()
    }

    fn set_client(&mut self, id: i32, client: ClientInfo) {
        self.insert(id, client);
    }

    fn remove_client(&mut self, id: i32) -> Option<ClientInfo> {
        self.remove(&id)
    }
}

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
    TextMessage {
        message: TextMessage,
    },
    Poked {
        event: PokeEvent,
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
    ServerEdited {
        event: ServerEditedEvent,
    },
    ChannelSubscribed {
        event: ChannelSubscribedEvent,
    },
    ChannelUnsubscribed {
        event: ChannelUnsubscribedEvent,
    },
    PluginCommand {
        event: PluginCommandEvent,
    },
    ClientChatComposing {
        event: ClientChatComposingEvent,
    },
    ClientChatClosed {
        event: ClientChatClosedEvent,
    },
    Unknown,
}

/// Parse one `notify*` notification and update only the client roster (`clients`),
/// matching `teamspeak-js/src/core/notifications.ts`.
pub(crate) fn handle_notification<R: ClientRoster>(
    cmd_name: &str,
    params: &HashMap<String, String>,
    self_clid: i32,
    clients: &mut R,
) -> NotificationResult {
    match cmd_name {
        "notifycliententerview" => handle_client_enter_view(params, clients),
        "notifyclientleftview" => handle_client_left_view(params, self_clid, clients),
        "notifyclientmoved" => handle_client_moved(params, clients),
        "notifytextmessage" => handle_text_message(params, clients),
        "notifyclientpoke" => handle_client_poked(params),
        "notifyclientupdated" => handle_client_updated(params, clients),
        "notifyservergroupclientadded" => handle_server_group_member(params, true),
        "notifyservergroupclientdeleted" => handle_server_group_member(params, false),
        "notifyclientchannelgroupchanged" => handle_client_channel_group_changed(params, clients),
        "notifychannelcreated" => handle_channel_created(params),
        "notifychanneledited" => handle_channel_edited(params),
        "notifychannelmoved" => handle_channel_moved(params),
        "notifychanneldeleted" => match channel_id_of(params, "cid") {
            0 => NotificationResult::Unknown,
            channel_id => NotificationResult::ChannelDeleted {
                event: Box::new(ChannelDeletedEvent {
                    channel_id,
                    previous: None,
                    invoker_id: invoker_id_of(params),
                    invoker_name: invoker_name_of(params),
                    invoker_uid: invoker_uid_of(params),
                }),
            },
        },
        "notifychanneldescriptionchanged" => match channel_id_of(params, "cid") {
            0 => NotificationResult::Unknown,
            channel_id => NotificationResult::ChannelDescriptionChanged {
                event: ChannelDescriptionChangedEvent { channel_id },
            },
        },
        "notifychannelpasswordchanged" => match channel_id_of(params, "cid") {
            0 => NotificationResult::Unknown,
            channel_id => NotificationResult::ChannelPasswordChanged {
                event: ChannelPasswordChangedEvent { channel_id },
            },
        },
        "notifyserveredited" => handle_server_edited(params),
        "notifychannelsubscribed" => match channel_id_of(params, "cid") {
            0 => NotificationResult::Unknown,
            channel_id => NotificationResult::ChannelSubscribed {
                event: ChannelSubscribedEvent { channel_id },
            },
        },
        "notifychannelunsubscribed" => match channel_id_of(params, "cid") {
            0 => NotificationResult::Unknown,
            channel_id => NotificationResult::ChannelUnsubscribed {
                event: ChannelUnsubscribedEvent { channel_id },
            },
        },
        "notifyplugincmd" => handle_plugin_command(params),
        "notifyclientchatcomposing" => handle_chat_composing(params),
        "notifyclientchatclosed" => handle_chat_closed(params),
        _ => NotificationResult::Unknown,
    }
}

fn channel_id_of(params: &HashMap<String, String>, key: &str) -> u64 {
    parse_u64(params.get(key).map(String::as_str).unwrap_or(""))
}

fn opt_channel_id_of(params: &HashMap<String, String>, key: &str) -> Option<u64> {
    params.get(key).map(|s| parse_u64(s))
}

fn client_id_of(params: &HashMap<String, String>) -> i32 {
    parse_u16(params.get("clid").map(String::as_str).unwrap_or(""))
}

fn invoker_id_of(params: &HashMap<String, String>) -> i32 {
    parse_u16(params.get("invokerid").map(String::as_str).unwrap_or(""))
}

fn parse_i32(s: &str) -> i32 {
    i32::try_from(parse_i10(s)).unwrap_or(0)
}

fn invoker_name_of(params: &HashMap<String, String>) -> String {
    params.get("invokername").cloned().unwrap_or_default()
}

fn invoker_uid_of(params: &HashMap<String, String>) -> String {
    params.get("invokeruid").cloned().unwrap_or_default()
}

/// Convert a wire `bantime` (whole seconds) to milliseconds, matching JS
/// `/^\d+$/.test(raw) ? parseInt10(raw) * 1000 : undefined` without dropping
/// large all-digit values to `None`.
fn parse_ban_duration_ms(raw: Option<&str>) -> Option<u64> {
    let raw = raw?;
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(raw.parse::<u64>().unwrap_or(u64::MAX).saturating_mul(1000))
}

fn handle_client_enter_view<R: ClientRoster>(
    params: &HashMap<String, String>,
    clients: &mut R,
) -> NotificationResult {
    let client = crate::client::view::parse_client(params);
    if client.id == 0 {
        return NotificationResult::Unknown;
    }
    clients.set_client(client.id, client.clone());
    NotificationResult::ClientEnter {
        event: Box::new(ClientEnterEvent {
            client,
            from_channel_id: opt_channel_id_of(params, "cfid"),
            reason_id: params.get("reasonid").map(|v| parse_i32(v)),
        }),
    }
}

fn handle_client_left_view<R: ClientRoster>(
    params: &HashMap<String, String>,
    self_clid: i32,
    clients: &mut R,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    let is_self = clid == self_clid;
    clients.remove_client(clid);
    let ban_duration_ms = parse_ban_duration_ms(params.get("bantime").map(String::as_str));

    let event = ClientLeftViewEvent {
        id: clid,
        from_channel_id: opt_channel_id_of(params, "cfid"),
        target_channel_id: opt_channel_id_of(params, "ctid"),
        reason_id: parse_i32(params.get("reasonid").map(String::as_str).unwrap_or("")),
        reason_msg: params.get("reasonmsg").cloned().unwrap_or_default(),
        invoker_id: invoker_id_of(params),
        invoker_name: invoker_name_of(params),
        invoker_uid: invoker_uid_of(params),
        ban_duration_ms,
        previous: None,
    };

    NotificationResult::ClientLeave {
        event: Box::new(event),
        is_self,
    }
}

fn handle_client_moved<R: ClientRoster>(
    params: &HashMap<String, String>,
    clients: &mut R,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    let ctid = channel_id_of(params, "ctid");
    let previous_channel = clients.move_client(clid, ctid);
    let from_channel_id = match opt_channel_id_of(params, "cfid") {
        Some(cfid) => Some(cfid),
        None => previous_channel,
    };

    NotificationResult::ClientMoved {
        event: ClientMovedEvent {
            id: clid,
            target_channel_id: ctid,
            from_channel_id,
            reason_id: parse_i32(params.get("reasonid").map(String::as_str).unwrap_or("")),
            reason_msg: params.get("reasonmsg").cloned().unwrap_or_default(),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        },
    }
}

fn handle_text_message<R: ClientRoster>(
    params: &HashMap<String, String>,
    clients: &R,
) -> NotificationResult {
    let invoker_id = invoker_id_of(params);
    let invoker_info = clients.get_client(invoker_id);
    let target_id = u16::try_from(parse_u16(
        params.get("target").map(String::as_str).unwrap_or(""),
    ))
    .unwrap_or(0);

    let message = TextMessage {
        target_mode: parse_i32(params.get("targetmode").map(String::as_str).unwrap_or("")),
        target_id,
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

fn handle_client_updated<R: ClientRoster>(
    params: &HashMap<String, String>,
    clients: &mut R,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    let changes = crate::client::view::parse_client_changes(params);
    clients.update_client(clid, &changes);

    NotificationResult::ClientUpdated {
        event: Box::new(ClientUpdatedEvent {
            id: clid,
            changes,
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        }),
    }
}

/// Server group add/remove notifications do not rewrite the roster; the accompanying `notifyclientupdated` carries the full `client_servergroups`.
fn handle_server_group_member(params: &HashMap<String, String>, added: bool) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    let event = ClientServerGroupEvent {
        group_id: parse_u64(params.get("sgid").map(String::as_str).unwrap_or("")),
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

fn handle_client_channel_group_changed<R: ClientRoster>(
    params: &HashMap<String, String>,
    clients: &mut R,
) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    let channel_id = channel_id_of(params, "cid");
    let channel_group_id = parse_u64(params.get("cgid").map(String::as_str).unwrap_or(""));
    let inherited = channel_id_of(params, "cgi");
    clients.set_client_channel_group(clid, channel_id, channel_group_id, inherited);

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

fn handle_channel_created(params: &HashMap<String, String>) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        return NotificationResult::Unknown;
    }
    NotificationResult::ChannelCreated {
        event: Box::new(ChannelCreatedEvent {
            channel_id,
            parent_id: channel_id_of(params, "cpid"),
            changes: crate::client::view::parse_channel_changes(params),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        }),
    }
}

fn handle_channel_edited(params: &HashMap<String, String>) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        return NotificationResult::Unknown;
    }
    let reason_id = parse_i32(params.get("reasonid").map(String::as_str).unwrap_or(""));
    // The server answers `channelgetdescription` with a reason 9 edit carrying no invoker.
    if reason_id == Reason::ChannelUpdate as i32 && !params.contains_key("invokerid") {
        return NotificationResult::Unknown;
    }
    NotificationResult::ChannelEdited {
        event: Box::new(ChannelEditedEvent {
            channel_id,
            reason_id,
            changes: crate::client::view::parse_channel_changes(params),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        }),
    }
}

fn handle_channel_moved(params: &HashMap<String, String>) -> NotificationResult {
    let channel_id = channel_id_of(params, "cid");
    if channel_id == 0 {
        return NotificationResult::Unknown;
    }
    NotificationResult::ChannelMoved {
        event: ChannelMovedEvent {
            channel_id,
            parent_id: channel_id_of(params, "cpid"),
            order: channel_id_of(params, "order"),
            reason_id: parse_i32(params.get("reasonid").map(String::as_str).unwrap_or("")),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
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

fn handle_plugin_command(params: &HashMap<String, String>) -> NotificationResult {
    NotificationResult::PluginCommand {
        event: PluginCommandEvent {
            name: params.get("name").cloned().unwrap_or_default(),
            data: params.get("data").cloned().unwrap_or_default(),
            invoker_id: invoker_id_of(params),
            invoker_name: invoker_name_of(params),
            invoker_uid: invoker_uid_of(params),
        },
    }
}

fn handle_chat_composing(params: &HashMap<String, String>) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    NotificationResult::ClientChatComposing {
        event: ClientChatComposingEvent {
            client_id: clid,
            uid: params.get("cluid").cloned().unwrap_or_default(),
        },
    }
}

fn handle_chat_closed(params: &HashMap<String, String>) -> NotificationResult {
    let clid = client_id_of(params);
    if clid == 0 {
        return NotificationResult::Unknown;
    }
    NotificationResult::ClientChatClosed {
        event: ClientChatClosedEvent {
            client_id: clid,
            uid: params.get("cluid").cloned().unwrap_or_default(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::notification_name::NotificationName;

    fn make_clients() -> HashMap<i32, ClientInfo> {
        HashMap::new()
    }

    fn make_params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn client_enter_view_uses_ctid_and_carries_cfid_and_reason() {
        let mut clients = make_clients();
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
        let result = handle_notification("notifycliententerview", &params, 1, &mut clients);
        match result {
            NotificationResult::ClientEnter { event } => {
                assert_eq!(event.client.id, 42);
                assert_eq!(event.client.channel_id, 100);
                assert_eq!(event.client.nickname, "testuser");
                assert_eq!(event.client.server_groups, Some(vec![1, 2, 3]));
                assert_eq!(event.from_channel_id, Some(0));
                assert_eq!(event.reason_id, Some(2));
                assert_eq!(clients.get(&42).expect("client").channel_id, 100);
                assert_eq!(clients.get(&42).expect("client").nickname, "testuser");
            }
            other => panic!("expected ClientEnter, got {other:?}"),
        }
    }

    #[test]
    fn client_left_view_reads_bantime_ms_handles_overflow_and_removes_roster_entry() {
        let mut clients = make_clients();
        clients.insert(
            7,
            ClientInfo {
                id: 7,
                nickname: "Alice".into(),
                uid: Some("uid7".into()),
                channel_id: 2,
                ..ClientInfo::default()
            },
        );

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
            &mut clients,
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
                assert_eq!(event.previous, None);
                assert!(!clients.contains_key(&7));
            }
            other => panic!("expected ClientLeave, got {other:?}"),
        }

        // bantime=0 => permanent ban (Some(0)).
        let perm = handle_notification(
            "notifyclientleftview",
            &make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "0")]),
            7,
            &mut clients,
        );
        assert!(matches!(
            perm,
            NotificationResult::ClientLeave { ref event, is_self: true }
                if event.ban_duration_ms == Some(0)
        ));

        // Missing or non-digit bantime => None.
        for params in [
            make_params(&[("clid", "7"), ("reasonid", "5")]),
            make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "-1")]),
            make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "")]),
            make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", "15s")]),
        ] {
            let res = handle_notification("notifyclientleftview", &params, 1, &mut clients);
            assert!(
                matches!(
                    res,
                    NotificationResult::ClientLeave { ref event, .. }
                        if event.ban_duration_ms.is_none()
                ),
                "expected None ban_duration_ms for {params:?}"
            );
        }

        // Large all-digit bantime values saturate instead of collapsing to None or 0.
        for raw in [
            "18446744073709552",
            "18446744073709551615",
            "18446744073709551616",
            "99999999999999999999999",
        ] {
            let res = handle_notification(
                "notifyclientleftview",
                &make_params(&[("clid", "7"), ("reasonid", "6"), ("bantime", raw)]),
                1,
                &mut clients,
            );
            assert!(
                matches!(
                    res,
                    NotificationResult::ClientLeave { ref event, .. }
                        if event.ban_duration_ms == Some(u64::MAX)
                ),
                "expected saturated ban_duration_ms for {raw}"
            );
        }
    }

    #[test]
    fn client_moved_covers_reason_ctid_cfid_and_roster_fallback() {
        let mut known = make_clients();
        known.insert(
            7,
            ClientInfo {
                id: 7,
                nickname: "Alice".into(),
                uid: Some("uid7".into()),
                channel_id: 2,
                ..ClientInfo::default()
            },
        );

        // Carries reasonmsg, or empty string when omitted.
        let kick = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "7"), ("ctid", "1"), ("reasonmsg", "bye")]),
            1,
            &mut make_clients(),
        );
        let plain = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "7"), ("ctid", "1")]),
            1,
            &mut make_clients(),
        );
        assert!(matches!(
            kick,
            NotificationResult::ClientMoved { ref event } if event.reason_msg == "bye"
        ));
        assert!(matches!(
            plain,
            NotificationResult::ClientMoved { ref event } if event.reason_msg.is_empty()
        ));

        // Invalid ctid values read as channel 0.
        for bad_ctid in ["-1", "18446744073709551616", "0x10", "1e3", ""] {
            let res = handle_notification(
                "notifyclientmoved",
                &make_params(&[("clid", "7"), ("ctid", bad_ctid), ("reasonid", "1")]),
                1,
                &mut make_clients(),
            );
            assert!(
                matches!(
                    res,
                    NotificationResult::ClientMoved { ref event } if event.target_channel_id == 0
                ),
                "expected target_channel_id 0 for ctid {bad_ctid:?}"
            );
        }

        // Largest u64 channel ID reads as itself.
        let max_res = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "7"), ("ctid", "18446744073709551615")]),
            1,
            &mut make_clients(),
        );
        assert!(matches!(
            max_res,
            NotificationResult::ClientMoved { ref event } if event.target_channel_id == u64::MAX
        ));

        // Without cfid, fill from_channel_id from roster and leave own move invoker empty.
        let ts3 = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "7"), ("ctid", "4"), ("reasonid", "0")]),
            7,
            &mut known,
        );
        match ts3 {
            NotificationResult::ClientMoved { event } => {
                assert_eq!(event.from_channel_id, Some(2));
                assert_eq!(event.target_channel_id, 4);
                assert_eq!(event.invoker_id, 0);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
                assert_eq!(known.get(&7).expect("client 7").channel_id, 4);
            }
            other => panic!("expected ClientMoved, got {other:?}"),
        }

        // With cfid, prefer cfid and keep invoker fields.
        let ts6 = handle_notification(
            "notifyclientmoved",
            &make_params(&[
                ("clid", "7"),
                ("cfid", "3"),
                ("ctid", "1"),
                ("reasonid", "1"),
                ("invokerid", "9"),
                ("invokername", "Admin"),
                ("invokeruid", "adm"),
            ]),
            1,
            &mut known,
        );
        match ts6 {
            NotificationResult::ClientMoved { event } => {
                assert_eq!(event.from_channel_id, Some(3));
                assert_eq!(event.target_channel_id, 1);
                assert_eq!(event.invoker_id, 9);
                assert_eq!(event.invoker_name, "Admin");
                assert_eq!(event.invoker_uid, "adm");
            }
            other => panic!("expected ClientMoved, got {other:?}"),
        }

        // Unknown client without cfid leaves from_channel_id as None.
        let unknown = handle_notification(
            "notifyclientmoved",
            &make_params(&[("clid", "8"), ("ctid", "4")]),
            1,
            &mut known,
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
    fn client_poke_parses_present_empty_and_missing_fields() {
        match handle_notification(
            "notifyclientpoke",
            &make_params(&[
                ("invokerid", "5"),
                ("invokername", "Alice"),
                ("invokeruid", "uid123"),
                ("msg", "hello"),
            ]),
            1,
            &mut make_clients(),
        ) {
            NotificationResult::Poked { event } => {
                assert_eq!(event.invoker_id, 5);
                assert_eq!(event.invoker_name, "Alice");
                assert_eq!(event.invoker_uid, "uid123");
                assert_eq!(event.message, "hello");
            }
            other => panic!("expected Poked, got {other:?}"),
        }

        match handle_notification(
            "notifyclientpoke",
            &make_params(&[
                ("invokerid", "3"),
                ("invokername", "Bob"),
                ("invokeruid", "uid456"),
                ("msg", ""),
            ]),
            1,
            &mut make_clients(),
        ) {
            NotificationResult::Poked { event } => {
                assert_eq!(event.invoker_id, 3);
                assert_eq!(event.invoker_name, "Bob");
                assert_eq!(event.message, "");
            }
            other => panic!("expected Poked, got {other:?}"),
        }

        match handle_notification(
            "notifyclientpoke",
            &make_params(&[]),
            1,
            &mut make_clients(),
        ) {
            NotificationResult::Poked { event } => {
                assert_eq!(event.invoker_id, 0);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
                assert_eq!(event.message, "");
            }
            other => panic!("expected Poked, got {other:?}"),
        }
    }

    #[test]
    fn unrecognized_and_non_core_notifications_return_unknown() {
        let mut clients = make_clients();
        for name in [
            "notifysomethingelse",
            "notifyplugincommand",
            "notifyserverupdated",
            "notifystartupload",
            "notifystartdownload",
            "notifystatusfiletransfer",
        ] {
            assert!(
                matches!(
                    handle_notification(name, &make_params(&[("name", "x")]), 1, &mut clients),
                    NotificationResult::Unknown
                ),
                "expected Unknown for {name}"
            );
        }
    }

    #[test]
    fn clid_zero_drops_all_client_notifications_to_unknown() {
        let mut clients = make_clients();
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
                        handle_notification(name, &params, 0, &mut clients),
                        NotificationResult::Unknown
                    ),
                    "expected Unknown for {name} with {params:?}"
                );
            }
        }
        assert!(clients.is_empty());
    }

    #[test]
    fn text_message_parses_u16_target_id_and_fills_sender_groups_from_roster() {
        let mut clients = make_clients();
        handle_notification(
            "notifycliententerview",
            &make_params(&[
                ("clid", "7"),
                ("ctid", "1"),
                ("client_nickname", "A"),
                ("client_unique_identifier", "uid7"),
                ("client_servergroups", "6,9"),
            ]),
            1,
            &mut clients,
        );

        // Known sender gets invoker_groups and uid fallback; valid u16 target_id preserved.
        match handle_notification(
            "notifytextmessage",
            &make_params(&[
                ("targetmode", "1"),
                ("target", "65535"),
                ("invokerid", "7"),
                ("invokername", "A"),
                ("msg", "hi"),
            ]),
            1,
            &mut clients,
        ) {
            NotificationResult::TextMessage { message } => {
                assert_eq!(message.target_mode, 1);
                assert_eq!(message.target_id, 65535u16);
                assert_eq!(message.invoker_uid, "uid7");
                assert_eq!(message.invoker_groups, Some(vec![6, 9]));
                assert_eq!(message.message, "hi");
            }
            other => panic!("expected TextMessage, got {other:?}"),
        }

        // target > 65535 or negative reads as 0u16 (matching JS parseUint16).
        for bad_target in ["65536", "70000", "18446744073709551615", "-1", "abc"] {
            match handle_notification(
                "notifytextmessage",
                &make_params(&[("target", bad_target), ("invokerid", "10"), ("msg", "hi")]),
                1,
                &mut clients,
            ) {
                NotificationResult::TextMessage { message } => {
                    assert_eq!(
                        message.target_id, 0u16,
                        "expected target_id 0 for target {bad_target:?}"
                    );
                    assert_eq!(message.invoker_groups, None);
                }
                other => panic!("expected TextMessage, got {other:?}"),
            }
        }
    }

    #[test]
    fn every_dispatched_notification_name_is_in_notification_name_table() {
        let source = include_str!("notifications.rs");
        let mut dispatched = Vec::new();
        for line in source.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("\"notify")
                && let Some((tail, after)) = rest.split_once('"')
                && after.trim_start().starts_with("=>")
                && tail.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                dispatched.push(format!("notify{tail}"));
            }
        }
        assert_eq!(dispatched.len(), 21);
        for name in dispatched {
            assert!(
                NotificationName::from_str_value(&name).is_some(),
                "dispatched notification missing from NotificationName: {name}"
            );
        }
    }

    #[test]
    fn notifyclientupdated_updates_known_clients_and_leaves_unknown_uninserted() {
        let enter = make_params(&[
            ("clid", "7"),
            ("ctid", "3"),
            ("client_nickname", "Alice"),
            ("client_unique_identifier", "uid"),
            ("client_servergroups", "6"),
            ("client_away", "0"),
        ]);

        // Reports exact changes and invoker fields.
        let mut clients = make_clients();
        match handle_notification(
            "notifyclientupdated",
            &make_params(&[
                ("clid", "7"),
                ("client_description", "hello"),
                ("invokerid", "2"),
                ("invokername", "Admin"),
                ("invokeruid", "auid"),
            ]),
            1,
            &mut clients,
        ) {
            NotificationResult::ClientUpdated { event } => {
                assert_eq!(event.id, 7);
                assert_eq!(event.changes.description, Patch::Set("hello".into()));
                assert_eq!(event.invoker_id, 2);
                assert_eq!(event.invoker_name, "Admin");
                assert_eq!(event.invoker_uid, "auid");
            }
            other => panic!("expected ClientUpdated, got {other:?}"),
        }
        assert!(clients.is_empty());

        // Replaces roster entry without mutating earlier snapshots.
        let entered = handle_notification("notifycliententerview", &enter, 1, &mut clients);
        let before = clients.get(&7).cloned().expect("before");
        handle_notification(
            "notifyclientupdated",
            &make_params(&[("clid", "7"), ("client_servergroups", "6,8")]),
            1,
            &mut clients,
        );
        assert_eq!(before.server_groups, Some(vec![6]));
        assert!(matches!(
            entered,
            NotificationResult::ClientEnter { ref event }
                if event.client.server_groups == Some(vec![6])
        ));
        assert_eq!(
            clients.get(&7).expect("updated").server_groups,
            Some(vec![6, 8])
        );
        assert_eq!(clients.get(&7).expect("updated").nickname, "Alice");

        // Empty server groups string clears to empty vec.
        handle_notification(
            "notifyclientupdated",
            &make_params(&[("clid", "7"), ("client_servergroups", "")]),
            1,
            &mut clients,
        );
        assert_eq!(
            clients.get(&7).expect("cleared").server_groups,
            Some(Vec::new())
        );

        // No invoker when nobody edited the client.
        match handle_notification(
            "notifyclientupdated",
            &make_params(&[("clid", "9"), ("client_away", "1")]),
            1,
            &mut clients,
        ) {
            NotificationResult::ClientUpdated { event } => {
                assert_eq!(event.id, 9);
                assert_eq!(event.changes.away, Patch::Set(true));
                assert_eq!(event.invoker_id, 0);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
            }
            other => panic!("expected ClientUpdated, got {other:?}"),
        }
        assert!(!clients.contains_key(&9));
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
        let removed = ("notifyservergroupclientdeleted", added.1.clone());
        let updated = (
            "notifyclientupdated",
            make_params(&[("clid", "7"), ("client_servergroups", "6,8")]),
        );
        let text = make_params(&[("invokerid", "7"), ("msg", "hi")]);

        // Group-only events do not rewrite the roster.
        let mut check_only = make_clients();
        handle_notification("notifycliententerview", &enter, 1, &mut check_only);
        let added_res = handle_notification(added.0, &added.1, 1, &mut check_only);
        let removed_res = handle_notification(removed.0, &removed.1, 1, &mut check_only);
        let expected = ClientServerGroupEvent {
            group_id: 8,
            client_id: 7,
            nickname: "Alice".into(),
            uid: "uid".into(),
            invoker_id: 2,
            invoker_name: "Admin".into(),
            invoker_uid: "auid".into(),
        };
        assert!(matches!(
            added_res,
            NotificationResult::ClientServerGroupAdded { ref event } if event == &expected
        ));
        assert!(matches!(
            removed_res,
            NotificationResult::ClientServerGroupRemoved { ref event } if event == &expected
        ));
        assert_eq!(
            check_only.get(&7).expect("client 7").server_groups,
            Some(vec![6])
        );

        // Under both reorderings the final roster matches the text message invoker_groups.
        for order in [[&added, &updated], [&updated, &added]] {
            let mut clients = make_clients();
            handle_notification("notifycliententerview", &enter, 1, &mut clients);
            for (name, params) in order {
                handle_notification(name, params, 1, &mut clients);
            }
            let msg = handle_notification("notifytextmessage", &text, 1, &mut clients);
            assert!(matches!(
                msg,
                NotificationResult::TextMessage {
                    message: TextMessage {
                        invoker_groups: Some(ref g),
                        ..
                    }
                } if g == &vec![6, 8]
            ));
            assert_eq!(
                clients.get(&7).expect("client 7").server_groups,
                Some(vec![6, 8])
            );
        }
    }

    #[test]
    fn channel_group_changed_updates_only_matching_channel() {
        let mut clients = make_clients();
        handle_notification(
            "notifycliententerview",
            &make_params(&[
                ("clid", "7"),
                ("ctid", "3"),
                ("client_channel_group_id", "8"),
            ]),
            1,
            &mut clients,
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
                ("invokeruid", "serveradmin"),
            ]),
            1,
            &mut clients,
        );
        assert!(matches!(
            other,
            NotificationResult::ClientChannelGroupChanged { .. }
        ));
        assert_eq!(clients.get(&7).expect("client 7").channel_group_id, Some(8));

        let same = handle_notification(
            "notifyclientchannelgroupchanged",
            &make_params(&[
                ("clid", "7"),
                ("cid", "3"),
                ("cgid", "5"),
                ("cgi", "2"),
                ("invokerid", "0"),
                ("invokername", "Server"),
                ("invokeruid", "serveradmin"),
            ]),
            1,
            &mut clients,
        );
        assert!(matches!(
            same,
            NotificationResult::ClientChannelGroupChanged {
                event: ClientChannelGroupChangedEvent {
                    client_id: 7,
                    channel_id: 3,
                    channel_group_id: 5,
                    channel_group_inherited_channel_id: 2,
                    invoker_id: 0,
                    ..
                }
            }
        ));
        let stored = clients.get(&7).expect("client 7");
        assert_eq!(stored.channel_group_id, Some(5));
        assert_eq!(stored.channel_group_inherited_channel_id, Some(2));
    }

    #[test]
    fn plugin_command_does_not_fall_back_to_roster_and_rejects_alias() {
        let mut clients = make_clients();
        clients.insert(
            99,
            ClientInfo {
                id: 99,
                nickname: "CachedUser".into(),
                uid: Some("cached_uid_123".into()),
                channel_id: 1,
                ..ClientInfo::default()
            },
        );

        // Missing invokername/invokeruid remain empty even when invoker_id is in the roster.
        let cmd_known = crate::core::command::parse_command(
            "notifyplugincmd name=query_test data=payload\\s1 invokerid=99",
        )
        .expect("parse");
        match handle_notification(&cmd_known.name, &cmd_known.params, 0, &mut clients) {
            NotificationResult::PluginCommand { event } => {
                assert_eq!(event.name, "query_test");
                assert_eq!(event.data, "payload 1");
                assert_eq!(event.invoker_id, 99);
                assert_eq!(event.invoker_name, "");
                assert_eq!(event.invoker_uid, "");
            }
            other => panic!("expected PluginCommand, got {other:?}"),
        }

        // Legacy alias `notifyplugincommand` is rejected.
        let alias_cmd = crate::core::command::parse_command(
            "notifyplugincommand name=test_plugin data=foo invokerid=99",
        )
        .expect("parse");
        assert!(matches!(
            handle_notification(&alias_cmd.name, &alias_cmd.params, 0, &mut clients),
            NotificationResult::Unknown
        ));
    }

    #[test]
    fn server_edited_parses_virtualserver_changes() {
        let mut clients = make_clients();
        let edited_cmd = crate::core::command::parse_command(
            "notifyserveredited invokerid=5 invokername=Admin invokeruid=uid-admin virtualserver_name=Updated\\sServer virtualserver_icon_id=0",
        )
        .expect("parse");
        match handle_notification(&edited_cmd.name, &edited_cmd.params, 0, &mut clients) {
            NotificationResult::ServerEdited { event } => {
                assert_eq!(event.invoker_id, 5);
                assert_eq!(event.invoker_name, "Admin");
                assert_eq!(event.invoker_uid, "uid-admin");
                assert_eq!(
                    event.changes.get("virtualserver_name").map(String::as_str),
                    Some("Updated Server")
                );
            }
            other => panic!("expected ServerEdited, got {other:?}"),
        }
    }

    #[test]
    fn channel_notifications_parse_without_mutating_client_roster() {
        let mut clients = make_clients();
        clients.insert(
            7,
            ClientInfo {
                id: 7,
                nickname: "Alice".into(),
                channel_id: 247,
                ..ClientInfo::default()
            },
        );
        let snapshot = clients.clone();

        // 1. Channel created.
        match handle_notification(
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
            &mut clients,
        ) {
            NotificationResult::ChannelCreated { event } => {
                assert_eq!(event.channel_id, 247);
                assert_eq!(event.parent_id, 0);
                assert_eq!(event.changes.name.as_deref(), Some("tmp-room"));
                assert_eq!(event.changes.parent_id, Some(0));
                assert_eq!(event.changes.order, Some(0));
                assert_eq!(
                    event.changes.uid.as_deref(),
                    Some("96fd8883-d846-4c13-88a8-680c2d4cad19")
                );
                assert_eq!(event.changes.description, Patch::Unchanged);
            }
            other => panic!("expected ChannelCreated, got {other:?}"),
        }

        // 2. Channel edited.
        match handle_notification(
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
            &mut clients,
        ) {
            NotificationResult::ChannelEdited { event } => {
                assert_eq!(event.channel_id, 247);
                assert_eq!(event.reason_id, 10);
                assert_eq!(event.changes.topic.as_deref(), Some("New Topic"));
                assert_eq!(event.changes.max_clients, Some(8));
                assert_eq!(event.changes.is_max_clients_unlimited, Patch::Set(false));
            }
            other => panic!("expected ChannelEdited, got {other:?}"),
        }

        // 3. reasonid=9 without invokerid is a channelgetdescription reply -> Unknown.
        assert!(matches!(
            handle_notification(
                "notifychanneledited",
                &make_params(&[
                    ("cid", "247"),
                    ("reasonid", "9"),
                    ("channel_description", "desc"),
                ]),
                1,
                &mut clients,
            ),
            NotificationResult::Unknown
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
                &mut clients,
            ),
            NotificationResult::ChannelEdited { .. }
        ));

        // 4. Channel deleted returns previous: None (Client fills it from ViewStore).
        match handle_notification(
            "notifychanneldeleted",
            &make_params(&[
                ("cid", "247"),
                ("invokerid", "0"),
                ("invokername", "Server"),
            ]),
            1,
            &mut clients,
        ) {
            NotificationResult::ChannelDeleted { event } => {
                assert_eq!(event.channel_id, 247);
                assert_eq!(event.previous, None);
                assert_eq!(event.invoker_name, "Server");
            }
            other => panic!("expected ChannelDeleted, got {other:?}"),
        }

        // 5. Channel unsubscribed does not mutate `clients` inside handle_notification.
        assert!(matches!(
            handle_notification(
                "notifychannelunsubscribed",
                &make_params(&[("cid", "247")]),
                1,
                &mut clients,
            ),
            NotificationResult::ChannelUnsubscribed {
                event: ChannelUnsubscribedEvent { channel_id: 247 }
            }
        ));
        assert_eq!(clients, snapshot);

        // 6. cid=0 or missing falls back to Unknown.
        assert!(matches!(
            handle_notification(
                "notifychannelcreated",
                &make_params(&[("cid", "0"), ("channel_name", "bad")]),
                1,
                &mut clients,
            ),
            NotificationResult::Unknown
        ));
    }

    #[test]
    fn chat_composing_and_chat_closed_parse_and_leave_roster_alone() {
        let mut clients = make_clients();
        handle_notification(
            "notifycliententerview",
            &make_params(&[("clid", "7"), ("ctid", "3"), ("client_nickname", "Alice")]),
            1,
            &mut clients,
        );
        let before = clients.get(&7).cloned().expect("client 7");

        match handle_notification(
            "notifyclientchatcomposing",
            &make_params(&[("clid", "414"), ("cluid", "3uqfDxx4tyjGikeopsVuxsmmiW8=")]),
            1,
            &mut clients,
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
            &mut clients,
        ) {
            NotificationResult::ClientChatClosed { event } => {
                assert_eq!(event.client_id, 414);
                assert_eq!(event.uid, "3uqfDxx4tyjGikeopsVuxsmmiW8=");
            }
            other => panic!("expected ClientChatClosed, got {other:?}"),
        }

        // Missing clid or clid 0 falls back to Unknown.
        for name in ["notifyclientchatcomposing", "notifyclientchatclosed"] {
            assert!(matches!(
                handle_notification(name, &make_params(&[("cluid", "x")]), 1, &mut clients),
                NotificationResult::Unknown
            ));
            assert!(matches!(
                handle_notification(
                    name,
                    &make_params(&[("clid", "0"), ("cluid", "x")]),
                    1,
                    &mut clients
                ),
                NotificationResult::Unknown
            ));
        }

        // Chat state notifications do not change the client roster.
        assert_eq!(clients.len(), 1);
        assert_eq!(clients.get(&7).expect("client 7"), &before);
    }
}
