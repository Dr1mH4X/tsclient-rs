use serde::{Deserialize, Serialize};

use crate::core::api::build_plugin_command_line;
use crate::core::types::PluginCommandTarget;

use super::types::{
    BotCommand, BotCommandList, CAP_CHAT_SLASH_COMMANDS, CAP_UI_WEB_PANEL, COMMANDS_PLUGIN,
    ClientKind, IDENTITY_PLUGIN, MAX_BOT_COMMANDS, MAX_CAPABILITIES, MAX_COMMAND_ARGS_CHARS,
    MAX_COMMAND_DESC_CHARS, MAX_COMMAND_NAME_CHARS, MAX_COMMAND_PREFIX_CHARS,
    MAX_IDENTITY_FIELD_CHARS, MAX_PANEL_TITLE_CHARS, MAX_PANEL_URL_CHARS, MAX_PAYLOAD_BYTES,
    PANEL_PLUGIN, PROTOCOL_VERSION, PeerIdentity, WebPanelInfo,
};

/// Maximum length of the `" return_code=<i32>"` suffix appended by `exec_command_parts`
/// (`" return_code=-2147483648".len() == 24`).
const MAX_RETURN_CODE_SUFFIX_BYTES: usize = 24;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct IdentityWirePayload {
    v: u32,
    action: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    client_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    app_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    app_version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    capabilities: Vec<String>,
    /// Applies to `announce` only: when `true`, receivers update their cache and do not reply with `announce_ack`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    noreply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BotCommandWire {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    desc: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CommandsWirePayload {
    v: u32,
    action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command_prefix: Option<String>,
    #[serde(default)]
    commands: Vec<BotCommandWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PanelWirePayload {
    v: u32,
    action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ActionOnlyPayload {
    v: u32,
    action: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundMessage {
    IdentityAnnounce {
        identity: Option<PeerIdentity>,
        noreply: bool,
    },
    IdentityQuery,
    IdentityAnnounceAck(PeerIdentity),
    CommandsListReq,
    CommandsListAck(BotCommandList),
    PanelGetReq,
    PanelGetAck(WebPanelInfo),
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

fn strip_control_chars(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).collect()
}

fn strip_ws_and_control(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_control() && !c.is_whitespace())
        .collect()
}

fn sanitize_capabilities<'a, I>(caps: I) -> Vec<String>
where
    I: IntoIterator<Item = &'a String>,
{
    let mut out = Vec::new();
    for raw in caps {
        let cleaned = truncate_chars(&strip_ws_and_control(raw.trim()), MAX_IDENTITY_FIELD_CHARS);
        if cleaned.is_empty() || out.contains(&cleaned) {
            continue;
        }
        out.push(cleaned);
        if out.len() >= MAX_CAPABILITIES {
            break;
        }
    }
    out
}

pub fn sanitize_identity(identity: &PeerIdentity) -> PeerIdentity {
    let client_type = ClientKind::parse(identity.client_type.as_str())
        .unwrap_or_else(|| ClientKind::Custom("custom".to_string()));
    PeerIdentity {
        client_type,
        app_name: truncate_chars(
            &strip_control_chars(identity.app_name.trim()),
            MAX_IDENTITY_FIELD_CHARS,
        ),
        app_version: truncate_chars(
            &strip_control_chars(identity.app_version.trim()),
            MAX_IDENTITY_FIELD_CHARS,
        ),
        capabilities: sanitize_capabilities(&identity.capabilities),
    }
}

pub(crate) fn effective_identity(
    identity: &PeerIdentity,
    commands: Option<&BotCommandList>,
    web_panel: Option<&WebPanelInfo>,
) -> PeerIdentity {
    let mut sanitized = sanitize_identity(identity);
    let has_commands = commands.is_some_and(|list| !list.commands.is_empty());
    let has_web_panel = web_panel.and_then(sanitize_sendable_web_panel).is_some();
    sanitized
        .capabilities
        .retain(|cap| cap != CAP_CHAT_SLASH_COMMANDS && cap != CAP_UI_WEB_PANEL);
    if has_commands && sanitized.capabilities.len() < MAX_CAPABILITIES {
        sanitized
            .capabilities
            .push(CAP_CHAT_SLASH_COMMANDS.to_string());
    }
    if has_web_panel && sanitized.capabilities.len() < MAX_CAPABILITIES {
        sanitized.capabilities.push(CAP_UI_WEB_PANEL.to_string());
    }
    sanitized
}

fn is_valid_port(port: &str) -> bool {
    !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok()
}

pub fn sanitize_panel_url(raw: &str) -> Option<String> {
    if raw.is_empty()
        || raw.chars().count() > MAX_PANEL_URL_CHARS
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return None;
    }

    let (scheme, rest) = if raw
        .as_bytes()
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"https://"))
    {
        ("https://", &raw[8..])
    } else if raw
        .as_bytes()
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"http://"))
    {
        ("http://", &raw[7..])
    } else {
        return None;
    };

    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() || authority.contains('@') || authority.contains('\\') {
        return None;
    }

    if let Some(after_open) = authority.strip_prefix('[') {
        let (host, after_close) = after_open.split_once(']')?;
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return None;
        }
        if !after_close.is_empty() {
            let port = after_close.strip_prefix(':')?;
            if !is_valid_port(port) {
                return None;
            }
        }
    } else {
        if authority.contains('[') || authority.contains(']') {
            return None;
        }
        if let Some((host, port)) = authority.split_once(':') {
            if host.is_empty() || !is_valid_port(port) {
                return None;
            }
        }
    }

    Some(format!("{scheme}{rest}"))
}

pub fn sanitize_panel_title(raw: &str) -> Option<String> {
    let cleaned = truncate_chars(strip_control_chars(raw).trim(), MAX_PANEL_TITLE_CHARS);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

pub fn sanitize_web_panel(panel: &WebPanelInfo) -> Option<WebPanelInfo> {
    let url = sanitize_panel_url(&panel.url)?;
    let title = panel.title.as_deref().and_then(sanitize_panel_title);
    Some(WebPanelInfo { url, title })
}

pub(crate) fn sanitize_sendable_web_panel(panel: &WebPanelInfo) -> Option<WebPanelInfo> {
    let sanitized = sanitize_web_panel(panel)?;
    encode_panel_ack(&sanitized, i32::MIN)?;
    Some(sanitized)
}

pub fn sanitize_command_prefix(raw: Option<&str>) -> Option<String> {
    let cleaned = truncate_chars(&strip_ws_and_control(raw?.trim()), MAX_COMMAND_PREFIX_CHARS);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

fn sanitize_command_name(raw: &str, declared_prefix: Option<&str>) -> String {
    let mut name = strip_ws_and_control(raw.trim());
    if let Some(prefix) = declared_prefix {
        while let Some(rest) = name.strip_prefix(prefix) {
            name = rest.to_string();
        }
    }
    let stripped = name.trim_start_matches(['/', '!']);
    truncate_chars(stripped, MAX_COMMAND_NAME_CHARS)
}

pub fn sanitize_bot_commands(commands: Vec<BotCommand>) -> Vec<BotCommand> {
    sanitize_bot_commands_with_prefix(commands, None)
}

fn sanitize_bot_commands_with_prefix(
    commands: Vec<BotCommand>,
    declared_prefix: Option<&str>,
) -> Vec<BotCommand> {
    let mut out = Vec::new();
    for cmd in commands {
        let name = sanitize_command_name(&cmd.name, declared_prefix);
        if name.is_empty() {
            continue;
        }
        let args = cmd
            .args
            .map(|a| truncate_chars(&strip_control_chars(a.trim()), MAX_COMMAND_ARGS_CHARS))
            .filter(|a| !a.is_empty());
        let desc = truncate_chars(
            &strip_control_chars(cmd.desc.trim()),
            MAX_COMMAND_DESC_CHARS,
        );
        out.push(BotCommand { name, args, desc });
        if out.len() >= MAX_BOT_COMMANDS {
            break;
        }
    }
    out
}

pub fn sanitize_bot_command_list(list: BotCommandList) -> BotCommandList {
    let command_prefix = sanitize_command_prefix(list.command_prefix.as_deref());
    let commands = sanitize_bot_commands_with_prefix(list.commands, command_prefix.as_deref());
    BotCommandList {
        command_prefix,
        commands,
    }
}

/// Wire byte count when the payload is encoded as a full TS3 escaped `plugincmd` command.
pub fn wire_command_len(
    plugin: &str,
    data: &str,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> Option<usize> {
    build_plugin_command_line(plugin, data, target, target_id)
        .ok()
        .map(|line| line.len())
}

/// Whether both the raw JSON and the TS3 escaped command with the appended `return_code` stay strictly under `MAX_PAYLOAD_BYTES` (1024).
pub fn fits_wire_budget(
    plugin: &str,
    data: &str,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> bool {
    if data.len() >= MAX_PAYLOAD_BYTES {
        return false;
    }
    wire_command_len(plugin, data, target, target_id)
        .is_some_and(|len| len + MAX_RETURN_CODE_SUFFIX_BYTES < MAX_PAYLOAD_BYTES)
}

pub(crate) fn encode_identity_announce(
    identity: &PeerIdentity,
    noreply: bool,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> Option<String> {
    encode_identity_payload("announce", identity, noreply, target, target_id)
}

pub(crate) fn encode_identity_ack(identity: &PeerIdentity, target_id: i32) -> Option<String> {
    // noreply is only valid on announce; acks are always false.
    encode_identity_payload(
        "announce_ack",
        identity,
        false,
        PluginCommandTarget::Client,
        Some(target_id),
    )
}

fn pop_last_char(s: &mut String) -> bool {
    s.pop().is_some()
}

fn drop_excess_capability(caps: &mut Vec<String>) -> bool {
    if let Some(pos) = caps
        .iter()
        .rposition(|cap| cap != CAP_CHAT_SLASH_COMMANDS && cap != CAP_UI_WEB_PANEL)
    {
        caps.remove(pos);
        true
    } else if !caps.is_empty() {
        caps.pop();
        true
    } else {
        false
    }
}

fn encode_identity_payload(
    action: &str,
    identity: &PeerIdentity,
    noreply: bool,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> Option<String> {
    let sanitized = sanitize_identity(identity);
    let mut payload = IdentityWirePayload {
        v: PROTOCOL_VERSION,
        action: action.to_string(),
        client_type: sanitized.client_type.as_str().to_string(),
        app_name: sanitized.app_name,
        app_version: sanitized.app_version,
        capabilities: sanitized.capabilities,
        noreply: action == "announce" && noreply,
    };

    loop {
        let json = serde_json::to_string(&payload).ok()?;
        if fits_wire_budget(IDENTITY_PLUGIN, &json, target, target_id) {
            return Some(json);
        }
        if drop_excess_capability(&mut payload.capabilities)
            || pop_last_char(&mut payload.app_version)
            || pop_last_char(&mut payload.app_name)
        {
            continue;
        }
        if payload.client_type != "custom" {
            payload.client_type = "custom".to_string();
            continue;
        }
        return None;
    }
}

pub(crate) fn encode_query_message() -> String {
    serde_json::to_string(&ActionOnlyPayload {
        v: PROTOCOL_VERSION,
        action: "query",
    })
    .unwrap_or_else(|_| r#"{"v":1,"action":"query"}"#.to_string())
}

pub(crate) fn encode_commands_req() -> String {
    serde_json::to_string(&ActionOnlyPayload {
        v: PROTOCOL_VERSION,
        action: "list_req",
    })
    .unwrap_or_else(|_| r#"{"v":1,"action":"list_req"}"#.to_string())
}

pub(crate) fn encode_commands_ack(list: &BotCommandList, target_id: i32) -> Option<String> {
    let sanitized = sanitize_bot_command_list(list.clone());
    let mut wire_cmds: Vec<BotCommandWire> = sanitized
        .commands
        .into_iter()
        .map(|cmd| BotCommandWire {
            name: cmd.name,
            args: cmd.args,
            desc: cmd.desc,
        })
        .collect();

    loop {
        let payload = CommandsWirePayload {
            v: PROTOCOL_VERSION,
            action: "list_ack".to_string(),
            command_prefix: sanitized.command_prefix.clone(),
            commands: wire_cmds.clone(),
        };
        let json = serde_json::to_string(&payload).ok()?;
        if fits_wire_budget(
            COMMANDS_PLUGIN,
            &json,
            PluginCommandTarget::Client,
            Some(target_id),
        ) {
            return Some(json);
        }
        if wire_cmds.pop().is_none() {
            return None;
        }
    }
}

pub fn encode_panel_req() -> String {
    serde_json::to_string(&ActionOnlyPayload {
        v: PROTOCOL_VERSION,
        action: "get_req",
    })
    .unwrap_or_else(|_| r#"{"v":1,"action":"get_req"}"#.to_string())
}

pub fn encode_panel_ack(panel: &WebPanelInfo, target_id: i32) -> Option<String> {
    let sanitized = sanitize_web_panel(panel)?;
    let mut payload = PanelWirePayload {
        v: PROTOCOL_VERSION,
        action: "get_ack".to_string(),
        url: Some(sanitized.url),
        title: sanitized.title,
    };
    loop {
        let json = serde_json::to_string(&payload).ok()?;
        if fits_wire_budget(
            PANEL_PLUGIN,
            &json,
            PluginCommandTarget::Client,
            Some(target_id),
        ) {
            return Some(json);
        }
        if payload.title.take().is_none() {
            return None;
        }
    }
}

pub fn parse_inbound_message(plugin: &str, data: &str) -> Option<InboundMessage> {
    match plugin {
        IDENTITY_PLUGIN => {
            let payload: IdentityWirePayload = serde_json::from_str(data).ok()?;
            if payload.v != PROTOCOL_VERSION {
                return None;
            }
            match payload.action.as_str() {
                "announce" => {
                    let parsed = parse_wire_identity(&payload);
                    Some(InboundMessage::IdentityAnnounce {
                        identity: parsed,
                        noreply: payload.noreply,
                    })
                }
                "announce_ack" => {
                    parse_wire_identity(&payload).map(InboundMessage::IdentityAnnounceAck)
                }
                // query ignores noreply, so an explicit directed query can always reply within its cooldown.
                "query" => Some(InboundMessage::IdentityQuery),
                _ => None,
            }
        }
        COMMANDS_PLUGIN => {
            let payload: CommandsWirePayload = serde_json::from_str(data).ok()?;
            if payload.v != PROTOCOL_VERSION {
                return None;
            }
            match payload.action.as_str() {
                "list_req" => Some(InboundMessage::CommandsListReq),
                "list_ack" => {
                    let commands = payload
                        .commands
                        .into_iter()
                        .map(|cmd| BotCommand {
                            name: cmd.name,
                            args: cmd.args,
                            desc: cmd.desc,
                        })
                        .collect();
                    let mut list = sanitize_bot_command_list(BotCommandList {
                        command_prefix: payload.command_prefix,
                        commands,
                    });
                    if list.command_prefix.is_none() {
                        list.command_prefix = Some("/".to_string());
                    }
                    Some(InboundMessage::CommandsListAck(list))
                }
                _ => None,
            }
        }
        PANEL_PLUGIN => {
            let payload: PanelWirePayload = serde_json::from_str(data).ok()?;
            if payload.v != PROTOCOL_VERSION {
                return None;
            }
            match payload.action.as_str() {
                "get_req" => Some(InboundMessage::PanelGetReq),
                "get_ack" => {
                    let url = payload.url?;
                    let panel = sanitize_web_panel(&WebPanelInfo {
                        url,
                        title: payload.title,
                    })?;
                    Some(InboundMessage::PanelGetAck(panel))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn parse_wire_identity(payload: &IdentityWirePayload) -> Option<PeerIdentity> {
    let client_type = ClientKind::parse(&payload.client_type)?;
    Some(sanitize_identity(&PeerIdentity {
        client_type,
        app_name: payload.app_name.clone(),
        app_version: payload.app_version.clone(),
        capabilities: payload.capabilities.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_omits_empty_capabilities_and_false_noreply_and_roundtrips() {
        let id = PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14");
        let normal_json =
            encode_identity_announce(&id, false, PluginCommandTarget::CurrentChannel, None)
                .expect("encode identity");
        assert!(!normal_json.contains("capabilities"));
        assert!(!normal_json.contains("noreply"));
        assert_eq!(
            parse_inbound_message(IDENTITY_PLUGIN, &normal_json),
            Some(InboundMessage::IdentityAnnounce {
                identity: Some(id.clone()),
                noreply: false,
            })
        );

        let beacon_json = encode_identity_announce(&id, true, PluginCommandTarget::Server, None)
            .expect("encode beacon");
        assert!(beacon_json.contains(r#""noreply":true"#));
        assert_eq!(
            parse_inbound_message(IDENTITY_PLUGIN, &beacon_json),
            Some(InboundMessage::IdentityAnnounce {
                identity: Some(id.clone()),
                noreply: true,
            })
        );

        let ack_json = encode_identity_ack(&id, 7).expect("encode ack");
        assert!(!ack_json.contains("noreply"));

        // Even a query payload with noreply must parse as a standard IdentityQuery
        assert_eq!(
            parse_inbound_message(
                IDENTITY_PLUGIN,
                r#"{"v":1,"action":"query","noreply":true}"#
            ),
            Some(InboundMessage::IdentityQuery)
        );
    }

    #[test]
    fn effective_identity_syncs_builtin_capabilities() {
        let base = PeerIdentity::new(ClientKind::Bot, "MyBot", "1.0.0").with_capabilities([
            "chat:slash_commands",
            "ui:web_panel",
            "custom:cap",
        ]);
        let without_extras = effective_identity(&base, None, None);
        assert_eq!(without_extras.capabilities, vec!["custom:cap"]);

        let empty_cmds = BotCommandList::default();
        let invalid_panel = WebPanelInfo::new("javascript:alert(1)");
        let with_invalid = effective_identity(&base, Some(&empty_cmds), Some(&invalid_panel));
        assert_eq!(with_invalid.capabilities, vec!["custom:cap"]);

        let cmds = BotCommandList::new(vec![BotCommand::new("replay", "Replay")]);
        let with_cmds = effective_identity(&base, Some(&cmds), None);
        assert_eq!(
            with_cmds.capabilities,
            vec!["custom:cap", "chat:slash_commands"]
        );

        let panel = WebPanelInfo::new("https://panel.example.com/bot");
        let with_panel = effective_identity(&base, None, Some(&panel));
        assert_eq!(with_panel.capabilities, vec!["custom:cap", "ui:web_panel"]);

        let with_both = effective_identity(&base, Some(&cmds), Some(&panel));
        assert_eq!(
            with_both.capabilities,
            vec!["custom:cap", "chat:slash_commands", "ui:web_panel"]
        );
    }

    #[test]
    fn command_sanitization_strips_controls_prefixes_and_defaults() {
        let json = r#"{"v":1,"action":"list_ack","command_prefix":"  ! \n","commands":[{"name":"/ping"},{"name":"!play","args":" <song>\t","desc":"Play\nsong"},{"name":"   "}]}"#;
        let Some(InboundMessage::CommandsListAck(list)) =
            parse_inbound_message(COMMANDS_PLUGIN, json)
        else {
            panic!("expected CommandsListAck");
        };
        assert_eq!(list.command_prefix.as_deref(), Some("!"));
        assert_eq!(list.commands.len(), 2);
        assert_eq!(list.commands[0].name, "ping");
        assert_eq!(list.commands[0].args, None);
        assert_eq!(list.commands[0].desc, "");
        assert_eq!(list.commands[1].name, "play");
        assert_eq!(list.commands[1].args.as_deref(), Some("<song>"));
        assert_eq!(list.commands[1].desc, "Playsong");

        // Omitted or empty command_prefix defaults to "/" on decode.
        for raw in [
            r#"{"v":1,"action":"list_ack","commands":[{"name":"ping"}]}"#,
            r#"{"v":1,"action":"list_ack","command_prefix":"  ","commands":[{"name":"ping"}]}"#,
        ] {
            let Some(InboundMessage::CommandsListAck(decoded)) =
                parse_inbound_message(COMMANDS_PLUGIN, raw)
            else {
                panic!("expected CommandsListAck");
            };
            assert_eq!(decoded.command_prefix.as_deref(), Some("/"));
            assert_eq!(decoded.effective_prefix(), "/");
        }
    }

    #[test]
    fn wire_budget_accounts_for_ts3_escaping_and_trims_overflow_commands() {
        let many_spaced: Vec<BotCommand> = (0..16)
            .map(|i| {
                BotCommand::new(format!("cmd_{i}"), "a / b | c \\ d repeat ".repeat(3))
                    .with_args("x y z / w")
            })
            .collect();
        let list = BotCommandList::new(many_spaced).with_prefix("!");
        let json = encode_commands_ack(&list, 65535).expect("fits after trimming");
        let wire = build_plugin_command_line(
            COMMANDS_PLUGIN,
            &json,
            PluginCommandTarget::Client,
            Some(65535),
        )
        .expect("valid wire line");
        let sent_line = crate::client::command_tracker::append_return_code(&wire, i32::MAX);
        assert!(
            sent_line.len() < MAX_PAYLOAD_BYTES,
            "escaped wire line with return_code must stay < 1024, got {}",
            sent_line.len()
        );
        let Some(InboundMessage::CommandsListAck(decoded)) =
            parse_inbound_message(COMMANDS_PLUGIN, &json)
        else {
            panic!("expected decoded CommandsListAck");
        };
        assert!(!decoded.commands.is_empty());
        assert!(decoded.commands.len() < 16);

        // Raw JSON under 1024 bytes that expands past 1024 after TS3 escaping must also trim.
        let escape_heavy: Vec<BotCommand> = (0..9)
            .map(|i| BotCommand::new(format!("c{i}"), " /|".repeat(20)))
            .collect();
        let escape_list = BotCommandList::new(escape_heavy);
        let raw_full = serde_json::to_string(&CommandsWirePayload {
            v: PROTOCOL_VERSION,
            action: "list_ack".to_string(),
            command_prefix: None,
            commands: escape_list
                .commands
                .iter()
                .map(|c| BotCommandWire {
                    name: c.name.clone(),
                    args: c.args.clone(),
                    desc: c.desc.clone(),
                })
                .collect(),
        })
        .unwrap();
        assert!(raw_full.len() < MAX_PAYLOAD_BYTES);
        let escaped_full = build_plugin_command_line(
            COMMANDS_PLUGIN,
            &raw_full,
            PluginCommandTarget::Client,
            Some(65535),
        )
        .unwrap();
        assert!(escaped_full.len() >= MAX_PAYLOAD_BYTES);

        let trimmed_json = encode_commands_ack(&escape_list, 65535).expect("trimmed escape-heavy");
        let trimmed_wire = build_plugin_command_line(
            COMMANDS_PLUGIN,
            &trimmed_json,
            PluginCommandTarget::Client,
            Some(65535),
        )
        .unwrap();
        assert!(
            crate::client::command_tracker::append_return_code(&trimmed_wire, i32::MAX).len()
                < MAX_PAYLOAD_BYTES
        );
        let Some(InboundMessage::CommandsListAck(trimmed_decoded)) =
            parse_inbound_message(COMMANDS_PLUGIN, &trimmed_json)
        else {
            panic!("expected decoded trimmed escape-heavy ack");
        };
        assert!(!trimmed_decoded.commands.is_empty());
        assert!(trimmed_decoded.commands.len() < 9);
    }

    #[test]
    fn oversized_identity_trims_to_wire_budget_preserving_builtin_caps() {
        let mut caps: Vec<String> = (0..14)
            .map(|i| format!("{i:02}_") + &"/".repeat(29))
            .collect();
        caps.push(CAP_CHAT_SLASH_COMMANDS.to_string());
        caps.push(CAP_UI_WEB_PANEL.to_string());
        let oversized = PeerIdentity::new(ClientKind::Bot, "🚀".repeat(32), "\\".repeat(32))
            .with_capabilities(caps);

        let ack = encode_identity_ack(&oversized, 65535).expect("trims to fit wire budget");
        let wire = build_plugin_command_line(
            IDENTITY_PLUGIN,
            &ack,
            PluginCommandTarget::Client,
            Some(65535),
        )
        .unwrap();
        assert!(
            crate::client::command_tracker::append_return_code(&wire, i32::MAX).len()
                < MAX_PAYLOAD_BYTES
        );
        let Some(InboundMessage::IdentityAnnounceAck(decoded)) =
            parse_inbound_message(IDENTITY_PLUGIN, &ack)
        else {
            panic!("expected decoded IdentityAnnounceAck");
        };
        assert!(decoded.has_capability(CAP_CHAT_SLASH_COMMANDS));
        assert!(decoded.has_capability(CAP_UI_WEB_PANEL));
    }

    #[test]
    fn panel_url_validation_matrix() {
        // Accepted HTTP/HTTPS forms with scheme normalization to lowercase.
        let valid_cases = [
            (
                "HTTP://Example.COM/Path?a=1#frag",
                "http://Example.COM/Path?a=1#frag",
            ),
            (
                "HtTpS://panel.example.com:8443/bot/@me?k=v&x=2#top",
                "https://panel.example.com:8443/bot/@me?k=v&x=2#top",
            ),
            (
                "http://127.0.0.1:8080/status",
                "http://127.0.0.1:8080/status",
            ),
            ("https://192.168.1.1", "https://192.168.1.1"),
            ("http://[::1]/panel", "http://[::1]/panel"),
            ("http://[::1]:8080/panel", "http://[::1]:8080/panel"),
            (
                "https://[2001:db8::1]:8443/panel",
                "https://[2001:db8::1]:8443/panel",
            ),
            (
                "HTTPS://[2001:db8::1]/ui?tab=1#hash",
                "https://[2001:db8::1]/ui?tab=1#hash",
            ),
            ("http://localhost:65535", "http://localhost:65535"),
            ("http://localhost:0/", "http://localhost:0/"),
        ];
        for (input, expected) in valid_cases {
            assert_eq!(
                sanitize_panel_url(input).as_deref(),
                Some(expected),
                "expected valid URL: {input}"
            );
        }

        // Exact MAX_PANEL_URL_CHARS boundary is accepted; one char over is rejected (never truncated).
        let exact_max = format!(
            "https://example.com/{}",
            "a".repeat(MAX_PANEL_URL_CHARS - "https://example.com/".len())
        );
        assert_eq!(exact_max.chars().count(), MAX_PANEL_URL_CHARS);
        assert_eq!(
            sanitize_panel_url(&exact_max).as_deref(),
            Some(exact_max.as_str())
        );

        let over_max = format!("{exact_max}b");
        assert_eq!(over_max.chars().count(), MAX_PANEL_URL_CHARS + 1);
        assert_eq!(sanitize_panel_url(&over_max), None);

        // Rejected schemes, empty/malformed authorities, credentials, backslashes, whitespace/controls.
        let invalid_cases = [
            "",
            "example.com/panel",
            "://example.com/panel",
            "javascript:alert(1)",
            "JAVASCRIPT:alert(1)",
            "file:///etc/passwd",
            "data:text/html,<h1>hi</h1>",
            "ftp://example.com/file",
            "https:example.com",
            "https://",
            "http://",
            "https:///path",
            "https://?query=1",
            "https://#frag",
            "https://:8080/p",
            "https://example.com:/p",
            "https://example.com:abc/p",
            "https://example.com:+80/p",
            "https://example.com:65536/p",
            "https://example.com:80:90/p",
            "https://[]/p",
            "https://[]:8080/p",
            "https://[not-ipv6]/panel",
            "https://[:::]/panel",
            "https://[foo.bar:80]/panel",
            "https://[::1/p",
            "https://[::1]extra/p",
            "https://[::1]:/p",
            "https://[::1]:99999/p",
            "https://[::1]:+80/p",
            "https://[[::1]]:8080/p",
            "https://example.com]/p",
            "https://foo[1].com/p",
            "https://user:pass@example.com/p",
            "https://user@example.com/p",
            "https://@example.com/p",
            r"https://example.com\evil.com/p",
            r"https://good.com\@evil.com/p",
            " https://example.com/p",
            "https://example.com/p ",
            "https://example.com/my panel",
            "https://example.com/p\n",
            "https://example.com/p\r\n",
            "https://example.com/p\t",
            "https://example.com/p\0",
            "https://example.com/p\u{00A0}x",
        ];
        for input in invalid_cases {
            assert_eq!(
                sanitize_panel_url(input),
                None,
                "expected invalid URL to be rejected: {input:?}"
            );
        }
    }

    #[test]
    fn panel_title_sanitization_and_serde_roundtrip() {
        assert_eq!(sanitize_panel_title(""), None);
        assert_eq!(sanitize_panel_title("   "), None);
        assert_eq!(sanitize_panel_title("\x00\n\t\r  "), None);
        assert_eq!(
            sanitize_panel_title("\x00  My\nBot\tPanel  \r"),
            Some("MyBotPanel".to_string())
        );

        let long_title = "🚀".repeat(40);
        let truncated = sanitize_panel_title(&long_title).expect("non-empty title");
        assert_eq!(truncated.chars().count(), MAX_PANEL_TITLE_CHARS);

        // Request roundtrip.
        let req_json = encode_panel_req();
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &req_json),
            Some(InboundMessage::PanelGetReq)
        );

        // Ack without title omits the title field on the wire.
        let no_title_panel = WebPanelInfo::new("HTTPS://Panel.Example.Com/bot");
        let no_title_json = encode_panel_ack(&no_title_panel, 7).expect("encode no-title ack");
        assert!(!no_title_json.contains("title"));
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &no_title_json),
            Some(InboundMessage::PanelGetAck(WebPanelInfo {
                url: "https://Panel.Example.Com/bot".to_string(),
                title: None,
            }))
        );

        // Blank title is normalized to None and omitted on the wire.
        let blank_title_panel = WebPanelInfo::new("https://panel.example.com").with_title("  \n ");
        let blank_title_json = encode_panel_ack(&blank_title_panel, 7).expect("encode blank title");
        assert!(!blank_title_json.contains("title"));

        // Ack with title roundtrips.
        let titled = WebPanelInfo::new("https://panel.example.com/ui").with_title("  Bot\nUI  ");
        let titled_json = encode_panel_ack(&titled, 7).expect("encode titled ack");
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &titled_json),
            Some(InboundMessage::PanelGetAck(WebPanelInfo {
                url: "https://panel.example.com/ui".to_string(),
                title: Some("BotUI".to_string()),
            }))
        );

        // Deserialization tolerates omitted, null, and empty titles; rejects missing/invalid url and unknown actions.
        for raw in [
            r#"{"v":1,"action":"get_ack","url":"https://panel.example.com"}"#,
            r#"{"v":1,"action":"get_ack","url":"https://panel.example.com","title":""}"#,
            r#"{"v":1,"action":"get_ack","url":"https://panel.example.com","title":"   "}"#,
            r#"{"v":1,"action":"get_ack","url":"https://panel.example.com","title":null}"#,
        ] {
            assert_eq!(
                parse_inbound_message(PANEL_PLUGIN, raw),
                Some(InboundMessage::PanelGetAck(WebPanelInfo {
                    url: "https://panel.example.com".to_string(),
                    title: None,
                }))
            );
        }

        for bad in [
            r#"{"v":1,"action":"get_ack"}"#,
            r#"{"v":1,"action":"get_ack","url":"javascript:alert(1)"}"#,
            r#"{"v":1,"action":"get_ack","url":"https://user:pass@example.com"}"#,
            r#"{"v":1,"action":"unknown"}"#,
            r#"{"v":2,"action":"get_req"}"#,
            r#"{"v":0,"action":"get_ack","url":"https://panel.example.com"}"#,
        ] {
            assert_eq!(parse_inbound_message(PANEL_PLUGIN, bad), None, "raw={bad}");
        }
    }

    #[test]
    fn panel_ack_wire_budget_drops_title_before_failing_and_never_truncates_url() {
        // Construct a valid <= 512-char slash-heavy URL that exceeds 1024 escaped bytes with title,
        // but fits once title is dropped.
        let base_prefix = "https://example.com";
        let title = "A".repeat(MAX_PANEL_TITLE_CHARS);
        let mut drop_title_url = None;
        for slashes in 350..=490 {
            let candidate = format!("{base_prefix}{}", "/".repeat(slashes));
            assert!(candidate.chars().count() <= MAX_PANEL_URL_CHARS);
            let with_title_json = serde_json::to_string(&PanelWirePayload {
                v: PROTOCOL_VERSION,
                action: "get_ack".to_string(),
                url: Some(candidate.clone()),
                title: Some(title.clone()),
            })
            .unwrap();
            let without_title_json = serde_json::to_string(&PanelWirePayload {
                v: PROTOCOL_VERSION,
                action: "get_ack".to_string(),
                url: Some(candidate.clone()),
                title: None,
            })
            .unwrap();
            if !fits_wire_budget(
                PANEL_PLUGIN,
                &with_title_json,
                PluginCommandTarget::Client,
                Some(65535),
            ) && fits_wire_budget(
                PANEL_PLUGIN,
                &without_title_json,
                PluginCommandTarget::Client,
                Some(65535),
            ) {
                drop_title_url = Some(candidate);
                break;
            }
        }
        let drop_title_url =
            drop_title_url.expect("found boundary URL where title drop rescues fit");
        let panel = WebPanelInfo::new(drop_title_url.clone()).with_title(title);
        let encoded = encode_panel_ack(&panel, 65535).expect("fits after dropping title");
        assert!(!encoded.contains("title"));
        let wire = build_plugin_command_line(
            PANEL_PLUGIN,
            &encoded,
            PluginCommandTarget::Client,
            Some(65535),
        )
        .unwrap();
        assert!(
            crate::client::command_tracker::append_return_code(&wire, i32::MAX).len()
                < MAX_PAYLOAD_BYTES
        );
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &encoded),
            Some(InboundMessage::PanelGetAck(WebPanelInfo {
                url: drop_title_url,
                title: None,
            }))
        );

        // Even without a title, a 512-char slash-heavy URL that exceeds wire budget returns None
        // rather than truncating the URL, and effective_identity must not advertise ui:web_panel.
        let over_wire_url = format!(
            "{base_prefix}{}",
            "/".repeat(MAX_PANEL_URL_CHARS - base_prefix.len())
        );
        assert_eq!(over_wire_url.chars().count(), MAX_PANEL_URL_CHARS);
        assert!(sanitize_panel_url(&over_wire_url).is_some());
        let over_wire_panel = WebPanelInfo::new(over_wire_url).with_title("Panel");
        assert_eq!(encode_panel_ack(&over_wire_panel, 65535), None);

        let multibyte_over_wire_url = format!(
            "{base_prefix}/{}",
            "🚀".repeat(MAX_PANEL_URL_CHARS - base_prefix.len() - 1)
        );
        assert_eq!(multibyte_over_wire_url.chars().count(), MAX_PANEL_URL_CHARS);
        assert!(sanitize_panel_url(&multibyte_over_wire_url).is_some());
        let multibyte_over_wire_panel = WebPanelInfo::new(multibyte_over_wire_url);
        assert_eq!(encode_panel_ack(&multibyte_over_wire_panel, 65535), None);

        let base_id = PeerIdentity::new(ClientKind::Bot, "MyBot", "1.0.0")
            .with_capabilities([CAP_UI_WEB_PANEL, "custom:cap"]);
        for unsendable in [&over_wire_panel, &multibyte_over_wire_panel] {
            let eff = effective_identity(&base_id, None, Some(unsendable));
            assert!(!eff.has_capability(CAP_UI_WEB_PANEL));
            assert_eq!(eff.capabilities, vec!["custom:cap"]);
        }
    }

    #[test]
    fn parser_rejects_unsupported_protocol_version() {
        assert_eq!(
            parse_inbound_message(
                IDENTITY_PLUGIN,
                r#"{"v":2,"action":"announce","client_type":"bot"}"#,
            ),
            None
        );
        assert_eq!(
            parse_inbound_message(COMMANDS_PLUGIN, r#"{"v":0,"action":"list_req"}"#),
            None
        );
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, r#"{"v":2,"action":"get_req"}"#),
            None
        );
    }
}
