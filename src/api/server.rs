//! Server management & connection info APIs.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::{build_command_ordered, build_command_owned};
use crate::helpers;
use crate::types::{ServerConnectionInfo, ServerEditProperties, ServerInfo};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS, validate_command_ident};

/// 主动发送 `serverinfo` 查询虚拟服务器配置与运行态信息，并将非计数器字段合并进本地缓存。
pub async fn get_server_info(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("serverinfo", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .next()
        .ok_or_else(|| Error::Teamspeak("no data returned for serverinfo".into()))?;
    client.apply_server_info_response(&row);
    Ok(crate::server_info::build_server_info(&row))
}

/// 主动发送 `servergetvariables` 刷新可变服务器属性，并返回合并后的 [`ServerInfo`]。
pub async fn get_server_variables(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("servergetvariables", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .find(|row| row.keys().any(|key| key.starts_with("virtualserver_")))
        .ok_or_else(|| Error::Teamspeak("no data returned for servergetvariables".into()))?;
    Ok(client.apply_server_variables_response(&row))
}

pub(crate) fn build_verify_server_password_command(password: &str) -> String {
    let hashed = helpers::hash_password(password);
    build_command_ordered("verifyserverpassword", &[("password", hashed.as_str())])
}

/// 校验服务器明文密码（`verifyserverpassword`）；发包前自动经 `hash_password` 哈希，错误码 1028 转为 `Ok(false)`。
pub async fn verify_server_password(client: &Client, password: &str) -> Result<bool, Error> {
    let cmd = build_verify_server_password_command(password);
    match client.exec_command(&cmd, QUERY_TIMEOUT_MS).await {
        Ok(()) => Ok(true),
        Err(err) if err.is_server_error_code(ErrorCode::ServerInvalidPassword) => Ok(false),
        Err(err) => Err(err),
    }
}

pub(crate) fn build_edit_server_command(props: &ServerEditProperties) -> Result<String, Error> {
    let mut params: Vec<(String, String)> = Vec::new();
    let push_bool = |out: &mut Vec<(String, String)>, key: &str, v: Option<bool>| {
        if let Some(b) = v {
            out.push((key.to_string(), if b { "1" } else { "0" }.to_string()));
        }
    };

    if let Some(ref v) = props.name {
        params.push(("virtualserver_name".into(), v.clone()));
    }
    if let Some(ref v) = props.welcome_message {
        params.push(("virtualserver_welcomemessage".into(), v.clone()));
    }
    if let Some(v) = props.max_clients {
        params.push(("virtualserver_maxclients".into(), v.to_string()));
    }
    if let Some(ref v) = props.password {
        // Empty string stays "" (clears password); non-empty password hashes to base64(sha1(pw)).
        params.push(("virtualserver_password".into(), helpers::hash_password(v)));
    }
    if let Some(ref v) = props.host_message {
        params.push(("virtualserver_hostmessage".into(), v.clone()));
    }
    if let Some(v) = props.host_message_mode {
        params.push(("virtualserver_hostmessage_mode".into(), (v as i32).to_string()));
    }
    if let Some(v) = props.default_server_group {
        params.push(("virtualserver_default_server_group".into(), v.to_string()));
    }
    if let Some(v) = props.default_channel_group {
        params.push(("virtualserver_default_channel_group".into(), v.to_string()));
    }
    if let Some(v) = props.default_channel_admin_group {
        params.push((
            "virtualserver_default_channel_admin_group".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.max_download_total_bandwidth {
        params.push((
            "virtualserver_max_download_total_bandwidth".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.max_upload_total_bandwidth {
        params.push((
            "virtualserver_max_upload_total_bandwidth".into(),
            v.to_string(),
        ));
    }
    if let Some(ref v) = props.host_banner_url {
        params.push(("virtualserver_hostbanner_url".into(), v.clone()));
    }
    if let Some(ref v) = props.host_banner_gfx_url {
        params.push(("virtualserver_hostbanner_gfx_url".into(), v.clone()));
    }
    if let Some(v) = props.host_banner_gfx_interval {
        params.push((
            "virtualserver_hostbanner_gfx_interval".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.host_banner_mode {
        params.push(("virtualserver_hostbanner_mode".into(), (v as i32).to_string()));
    }
    if let Some(ref v) = props.host_button_tooltip {
        params.push(("virtualserver_hostbutton_tooltip".into(), v.clone()));
    }
    if let Some(ref v) = props.host_button_url {
        params.push(("virtualserver_hostbutton_url".into(), v.clone()));
    }
    if let Some(ref v) = props.host_button_gfx_url {
        params.push(("virtualserver_hostbutton_gfx_url".into(), v.clone()));
    }
    if let Some(v) = props.codec_encryption_mode {
        params.push((
            "virtualserver_codec_encryption_mode".into(),
            (v as i32).to_string(),
        ));
    }
    if let Some(v) = props.complain_autoban_count {
        params.push(("virtualserver_complain_autoban_count".into(), v.to_string()));
    }
    if let Some(v) = props.complain_autoban_time_ms {
        params.push((
            "virtualserver_complain_autoban_time".into(),
            helpers::to_wire_seconds(v).to_string(),
        ));
    }
    if let Some(v) = props.complain_remove_time_ms {
        params.push((
            "virtualserver_complain_remove_time".into(),
            helpers::to_wire_seconds(v).to_string(),
        ));
    }
    if let Some(v) = props.min_clients_in_channel_before_forced_silence {
        params.push((
            "virtualserver_min_clients_in_channel_before_forced_silence".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.antiflood_points_tick_reduce {
        params.push((
            "virtualserver_antiflood_points_tick_reduce".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.antiflood_points_needed_command_block {
        params.push((
            "virtualserver_antiflood_points_needed_command_block".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.antiflood_points_needed_ip_block {
        params.push((
            "virtualserver_antiflood_points_needed_ip_block".into(),
            v.to_string(),
        ));
    }
    if let Some(v) = props.download_quota {
        params.push(("virtualserver_download_quota".into(), v.to_string()));
    }
    if let Some(v) = props.upload_quota {
        params.push(("virtualserver_upload_quota".into(), v.to_string()));
    }
    if let Some(v) = props.needed_identity_security_level {
        params.push((
            "virtualserver_needed_identity_security_level".into(),
            v.to_string(),
        ));
    }
    if let Some(ref v) = props.name_phonetic {
        params.push(("virtualserver_name_phonetic".into(), v.clone()));
    }
    if let Some(v) = props.icon_id {
        params.push(("virtualserver_icon_id".into(), v.to_string()));
    }
    if let Some(v) = props.reserved_slots {
        params.push(("virtualserver_reserved_slots".into(), v.to_string()));
    }
    push_bool(
        &mut params,
        "virtualserver_weblist_enabled",
        props.weblist_enabled,
    );
    if let Some(v) = props.channel_temp_delete_delay_default_ms {
        params.push((
            "virtualserver_channel_temp_delete_delay_default".into(),
            helpers::to_wire_seconds(v).to_string(),
        ));
    }
    if let Some(v) = props.min_client_version {
        params.push(("virtualserver_min_client_version".into(), v.to_string()));
    }
    push_bool(&mut params, "virtualserver_log_client", props.log_client);
    push_bool(&mut params, "virtualserver_log_query", props.log_query);
    push_bool(&mut params, "virtualserver_log_channel", props.log_channel);
    push_bool(
        &mut params,
        "virtualserver_log_permissions",
        props.log_permissions,
    );
    push_bool(&mut params, "virtualserver_log_server", props.log_server);
    push_bool(
        &mut params,
        "virtualserver_log_filetransfer",
        props.log_filetransfer,
    );

    for (k, v) in &props.extra {
        validate_command_ident(k, "serveredit property key")?;
        if v.contains('\0') {
            return Err(Error::Teamspeak(format!(
                "parameter value for '{k}' cannot contain NUL byte"
            )));
        }
        params.push((k.clone(), v.clone()));
    }

    Ok(build_command_owned("serveredit", &params))
}

/// 修改虚拟服务器配置（`serveredit`）；仅发送已设置字段，`password` 自动哈希且 `Some("")` 清空密码。
pub async fn edit_server(
    client: &Client,
    properties: &ServerEditProperties,
) -> Result<(), Error> {
    let cmd = build_edit_server_command(properties)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn parse_server_connection_info(
    row: &HashMap<String, String>,
) -> ServerConnectionInfo {
    let u64_field = |key: &str| {
        row.get(key)
            .map(|s| helpers::parse_u64_num(s))
            .unwrap_or(0)
    };
    let f64_field = |key: &str| row.get(key).map(|s| helpers::parse_f64(s)).unwrap_or(0.0);

    ServerConnectionInfo {
        file_transfer_bandwidth_sent: u64_field("connection_filetransfer_bandwidth_sent"),
        file_transfer_bandwidth_received: u64_field("connection_filetransfer_bandwidth_received"),
        file_transfer_bytes_sent: u64_field("connection_filetransfer_bytes_sent_total"),
        file_transfer_bytes_received: u64_field("connection_filetransfer_bytes_received_total"),
        packets_sent: u64_field("connection_packets_sent_total"),
        bytes_sent: u64_field("connection_bytes_sent_total"),
        packets_received: u64_field("connection_packets_received_total"),
        bytes_received: u64_field("connection_bytes_received_total"),
        bandwidth_sent_last_second: u64_field("connection_bandwidth_sent_last_second_total"),
        bandwidth_sent_last_minute: u64_field("connection_bandwidth_sent_last_minute_total"),
        bandwidth_received_last_second: u64_field(
            "connection_bandwidth_received_last_second_total",
        ),
        bandwidth_received_last_minute: u64_field(
            "connection_bandwidth_received_last_minute_total",
        ),
        // `serverrequestconnectioninfo` reports `connection_connected_time` in seconds.
        connected_time_ms: crate::view::parse_duration_secs_ms(
            row.get("connection_connected_time")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        packet_loss: f64_field("connection_packetloss_total"),
        ping_ms: f64_field("connection_ping"),
    }
}

/// 查询虚拟服务器整体流量与连接统计（`serverrequestconnectioninfo` -> `notifyserverconnectioninfo`）。
pub async fn get_server_connection_info(client: &Client) -> Result<ServerConnectionInfo, Error> {
    let data = client
        .exec_command_with_response("serverrequestconnectioninfo", QUERY_TIMEOUT_MS)
        .await?;
    let row = data.first().ok_or_else(|| {
        Error::Teamspeak("no data returned for serverrequestconnectioninfo".into())
    })?;
    Ok(parse_server_connection_info(row))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BannerMode, CodecEncryptionMode, HostMessageMode};

    #[test]
    fn verify_server_password_hashes_plaintext_and_preserves_empty() {
        assert_eq!(
            build_verify_server_password_command("secret"),
            "verifyserverpassword password=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );
        assert_eq!(
            build_verify_server_password_command(""),
            "verifyserverpassword password="
        );
    }

    #[test]
    fn edit_server_hashes_password_clears_on_empty_and_encodes_typed_fields() {
        let props = ServerEditProperties {
            name: Some("My Server".into()),
            max_clients: Some(64),
            password: Some("secret".into()),
            host_message_mode: Some(HostMessageMode::Modal),
            host_banner_mode: Some(BannerMode::AdjustKeepAspect),
            codec_encryption_mode: Some(CodecEncryptionMode::ForcedOn),
            complain_autoban_time_ms: Some(500),
            weblist_enabled: Some(false),
            icon_id: Some(0),
            ..ServerEditProperties::default()
        };
        assert_eq!(
            build_edit_server_command(&props).unwrap(),
            "serveredit virtualserver_name=My\\sServer virtualserver_maxclients=64 virtualserver_password=5en6G6MezRroT3XKqkdPOmY\\/BfQ= virtualserver_hostmessage_mode=2 virtualserver_hostbanner_mode=2 virtualserver_codec_encryption_mode=2 virtualserver_complain_autoban_time=1 virtualserver_icon_id=0 virtualserver_weblist_enabled=0"
        );

        let clear_pw = ServerEditProperties {
            password: Some(String::new()),
            ..ServerEditProperties::default()
        };
        assert_eq!(
            build_edit_server_command(&clear_pw).unwrap(),
            "serveredit virtualserver_password="
        );

        let empty = ServerEditProperties::default();
        assert_eq!(build_edit_server_command(&empty).unwrap(), "serveredit");
    }

    #[test]
    fn parse_server_connection_info_converts_seconds_and_parses_floats() {
        let row: HashMap<String, String> = [
            ("connection_filetransfer_bandwidth_sent", "10"),
            ("connection_filetransfer_bandwidth_received", "20"),
            ("connection_filetransfer_bytes_sent_total", "300"),
            ("connection_filetransfer_bytes_received_total", "400"),
            ("connection_packets_sent_total", "50"),
            ("connection_bytes_sent_total", "5000"),
            ("connection_packets_received_total", "60"),
            ("connection_bytes_received_total", "6000"),
            ("connection_bandwidth_sent_last_second_total", "100"),
            ("connection_bandwidth_sent_last_minute_total", "110"),
            ("connection_bandwidth_received_last_second_total", "200"),
            ("connection_bandwidth_received_last_minute_total", "210"),
            ("connection_connected_time", "3600"),
            ("connection_packetloss_total", "0.025"),
            ("connection_ping", "18.5"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let info = parse_server_connection_info(&row);
        assert_eq!(info.file_transfer_bandwidth_sent, 10);
        assert_eq!(info.file_transfer_bandwidth_received, 20);
        assert_eq!(info.file_transfer_bytes_sent, 300);
        assert_eq!(info.file_transfer_bytes_received, 400);
        assert_eq!(info.packets_sent, 50);
        assert_eq!(info.bytes_sent, 5000);
        assert_eq!(info.packets_received, 60);
        assert_eq!(info.bytes_received, 6000);
        assert_eq!(info.bandwidth_sent_last_second, 100);
        assert_eq!(info.bandwidth_sent_last_minute, 110);
        assert_eq!(info.bandwidth_received_last_second, 200);
        assert_eq!(info.bandwidth_received_last_minute, 210);
        assert_eq!(info.connected_time_ms, 3_600_000);
        assert!((info.packet_loss - 0.025).abs() < 1e-9);
        assert!((info.ping_ms - 18.5).abs() < 1e-9);
    }
}
