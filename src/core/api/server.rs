//! Server management & connection info APIs — mirrors `teamspeak-js/src/core/api/server.ts`.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::command::ids::ServerID;
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command::{build_command_ordered, build_command_owned};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers;
use crate::core::property_name::PropertyName;
use crate::core::types::{
    BindingSubsystem, ServerConnectionInfo, ServerEditProperties, ServerInfo,
};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS, validate_command_ident};

/// A raw property value for [`ServerSettings`] / [`InstanceSettings`], mirroring JS `PropertyValue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropertyValue {
    String(String),
    Int(i64),
    Uint(u64),
    Bool(bool),
}

impl From<PropertyValue> for ParamValue {
    fn from(v: PropertyValue) -> Self {
        match v {
            PropertyValue::String(s) => Self::String(s),
            PropertyValue::Int(i) => Self::Int(i),
            PropertyValue::Uint(u) => Self::Uint(u),
            PropertyValue::Bool(b) => Self::Bool(b),
        }
    }
}

impl From<String> for PropertyValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for PropertyValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}

impl From<i32> for PropertyValue {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i64> for PropertyValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u32> for PropertyValue {
    fn from(v: u32) -> Self {
        Self::Uint(u64::from(v))
    }
}

impl From<u64> for PropertyValue {
    fn from(v: u64) -> Self {
        Self::Uint(v)
    }
}

impl From<bool> for PropertyValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

/// Ordered raw `virtualserver_*` properties, mirroring JS `ServerSettings`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerSettings {
    entries: Vec<(String, PropertyValue)>,
}

impl ServerSettings {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or append a raw property key/value pair.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<PropertyValue>) -> &mut Self {
        self.entries.push((key.into(), value.into()));
        self
    }

    /// Insert a typed [`PropertyName`] key/value pair.
    pub fn set(&mut self, key: PropertyName, value: impl Into<PropertyValue>) -> &mut Self {
        self.entries.push((key.as_str().to_string(), value.into()));
        self
    }

    /// Return all entries in insertion order.
    pub fn entries(&self) -> &[(String, PropertyValue)] {
        &self.entries
    }
}

/// Ordered raw `serverinstance_*` properties, mirroring JS `InstanceSettings`.
pub type InstanceSettings = ServerSettings;

pub(crate) fn raw_property_params(settings: &ServerSettings) -> Vec<(String, ParamValue)> {
    settings
        .entries()
        .iter()
        .map(|(k, v)| (k.clone(), ParamValue::from(v.clone())))
        .collect()
}

/// An active IP binding returned by [`list_bindings`], mirroring JS `Binding`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Binding {
    pub subsystem: String,
    pub ip: String,
    pub port: Option<u16>,
}

/// Options for [`list_bindings`], mirroring JS `BindingListOptions`.
#[derive(Debug, Clone, Default)]
pub struct BindingListOptions {
    pub subsystem: Option<BindingSubsystem>,
    pub command: CommandOptions,
}

/// Send a `serverinfo` query and return the raw wire map verbatim (including live counters),
/// matching `teamspeak-js` `getServerInfo`.
pub async fn get_server_info_raw<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(CommandRequest::named(CommandName::ServerInfo), options)
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("serverinfo")))
}

/// Send `servergetvariables` and return the raw wire map verbatim (including live counters),
/// matching `teamspeak-js` `getServerVariables`.
pub async fn get_server_variables_raw<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::ServerGetVariables),
            options,
        )
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("servergetvariables")))
}

/// Edit virtual server settings using raw `virtualserver_*` properties (unhashed, exact JS `editServer` parity).
pub async fn edit_server_settings<C: CommandExecutor + ?Sized>(
    client: &C,
    settings: &ServerSettings,
    options: Option<CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::ServerEdit);
    req.params.extend(raw_property_params(settings));
    client.send(req, options).await?;
    Ok(())
}

/// Query host process statistics (`hostinfo`), mirroring JS `getHostInfo`.
pub async fn get_host_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(CommandRequest::named(CommandName::HostInfo), options)
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("hostinfo")))
}

/// Query server instance configuration (`instanceinfo`), mirroring JS `getInstanceInfo`.
pub async fn get_instance_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(CommandRequest::named(CommandName::InstanceInfo), options)
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("instanceinfo")))
}

/// Edit server instance settings (`instanceedit`), mirroring JS `editInstance`.
pub async fn edit_instance<C: CommandExecutor + ?Sized>(
    client: &C,
    settings: &InstanceSettings,
    options: Option<CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::InstanceEdit);
    req.params.extend(raw_property_params(settings));
    client.send(req, options).await?;
    Ok(())
}

/// List active IP bindings (`bindinglist`), mirroring JS `listBindings`.
pub async fn list_bindings<C: CommandExecutor + ?Sized>(
    client: &C,
    options: BindingListOptions,
) -> Result<Vec<Binding>, Error> {
    let default_subsystem = options
        .subsystem
        .map(BindingSubsystem::as_str)
        .unwrap_or("voice");
    let mut req = CommandRequest::named(CommandName::BindingList);
    if let Some(sub) = options.subsystem {
        req = req.param("subsystem", sub.as_str());
    }
    match client.send(req, Some(options.command)).await {
        Ok(rows) => Ok(rows
            .into_iter()
            .map(|row| {
                let subsystem = row
                    .get("subsystem")
                    .filter(|s| !s.is_empty())
                    .cloned()
                    .unwrap_or_else(|| default_subsystem.to_string());
                let ip = row.get("ip").cloned().unwrap_or_default();
                let port = row.get("port").map(|v| helpers::parse_u16(v) as u16);
                Binding {
                    subsystem,
                    ip,
                    port,
                }
            })
            .collect()),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Look up the virtual server ID listening on `port` (`serveridgetbyport`), mirroring JS `getServerIDByPort`.
pub async fn get_server_id_by_port<C: CommandExecutor + ?Sized>(
    client: &C,
    port: u16,
    options: Option<CommandOptions>,
) -> Result<ServerID, Error> {
    let req =
        CommandRequest::named(CommandName::ServerIDGetByPort).param("virtualserver_port", port);
    let rows = client.send(req, options).await?;
    let row = rows
        .first()
        .filter(|r| {
            !r.get("server_id")
                .map(String::as_str)
                .unwrap_or("")
                .is_empty()
        })
        .ok_or_else(|| Error::NoData(NoDataError::new("serveridgetbyport")))?;
    Ok(helpers::parse_u64(
        row.get("server_id").map(String::as_str).unwrap_or(""),
    ))
}

/// Send a `serverinfo` query for virtual server configuration and runtime state, and merge non-counter fields into the local cache.
pub async fn get_server_info(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("serverinfo", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("serverinfo")))?;
    client.apply_server_info_response(&row);
    Ok(crate::client::capabilities::build_server_info(&row))
}

/// Send `servergetvariables` to refresh mutable server properties and return the merged [`ServerInfo`].
pub async fn get_server_variables(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("servergetvariables", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .find(|row| row.keys().any(|key| key.starts_with("virtualserver_")))
        .ok_or_else(|| Error::NoData(NoDataError::new("servergetvariables")))?;
    Ok(client.apply_server_variables_response(&row))
}

pub(crate) fn build_verify_server_password_command(password: &str) -> String {
    let hashed = helpers::hash_password(password);
    build_command_ordered("verifyserverpassword", &[("password", hashed.as_str())])
}

/// Verify a server plaintext password (`verifyserverpassword`); hashed with `hash_password` before sending. Error 1028 becomes `Ok(false)`.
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
        params.push((
            "virtualserver_hostmessage_mode".into(),
            (v as i32).to_string(),
        ));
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
        params.push((
            "virtualserver_hostbanner_mode".into(),
            (v as i32).to_string(),
        ));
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

/// Edit virtual server configuration (`serveredit`); only set fields are sent, `password` is hashed automatically, and `Some("")` clears it.
pub async fn edit_server(client: &Client, properties: &ServerEditProperties) -> Result<(), Error> {
    let cmd = build_edit_server_command(properties)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn parse_server_connection_info(row: &HashMap<String, String>) -> ServerConnectionInfo {
    let u64_field = |key: &str| row.get(key).map(|s| helpers::parse_u64_num(s)).unwrap_or(0);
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
        connected_time_ms: crate::client::view::parse_duration_secs_ms(
            row.get("connection_connected_time")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        packet_loss: f64_field("connection_packetloss_total"),
        ping_ms: f64_field("connection_ping"),
    }
}

/// Query overall virtual server traffic and connection counters (`serverrequestconnectioninfo` -> `notifyserverconnectioninfo`).
pub async fn get_server_connection_info(client: &Client) -> Result<ServerConnectionInfo, Error> {
    let data = client
        .exec_command_with_response("serverrequestconnectioninfo", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("serverrequestconnectioninfo")))?;
    Ok(parse_server_connection_info(row))
}

// ---- Server version & whoami -----------------------------------------------

/// Server build version info (`version`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerVersion {
    pub version: String,
    pub build: u64,
    pub platform: String,
}

pub(crate) fn parse_server_version(row: &HashMap<String, String>) -> ServerVersion {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    ServerVersion {
        version: get("version").to_string(),
        build: helpers::parse_u64_num(get("build")),
        platform: get("platform").to_string(),
    }
}

/// Query the server build version (`version`).
pub async fn get_version(client: &Client) -> Result<ServerVersion, Error> {
    let rows = client
        .exec_command_with_response("version", QUERY_TIMEOUT_MS)
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("version")))?;
    Ok(parse_server_version(row))
}

/// Current connection identity and virtual server info (`whoami`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct WhoAmI {
    pub server_status: String,
    pub server_id: u64,
    pub server_uid: String,
    pub server_port: u16,
    pub client_id: i32,
    pub channel_id: u64,
    pub nickname: String,
    pub database_id: u64,
    pub login_name: String,
    pub uid: String,
    /// `virtualserver_uuid` reported by TS6; `None` when TS3 does not send it.
    pub server_uuid: Option<String>,
    /// `client_origin_server_id`; `0` when not reported.
    pub origin_server_id: u64,
}

pub(crate) fn parse_who_am_i(row: &HashMap<String, String>) -> WhoAmI {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    WhoAmI {
        server_status: get("virtualserver_status").to_string(),
        server_id: helpers::parse_u64(get("virtualserver_id")),
        server_uid: get("virtualserver_unique_identifier").to_string(),
        server_port: helpers::parse_u16(get("virtualserver_port")) as u16,
        client_id: helpers::parse_u16(get("client_id")),
        channel_id: helpers::parse_u64(get("client_channel_id")),
        nickname: get("client_nickname").to_string(),
        database_id: helpers::parse_u64(get("client_database_id")),
        login_name: get("client_login_name").to_string(),
        uid: get("client_unique_identifier").to_string(),
        server_uuid: row.get("virtualserver_uuid").cloned(),
        origin_server_id: helpers::parse_u64(get("client_origin_server_id")),
    }
}

/// Query this connection's identity and virtual server info from the server's point of view (`whoami`).
pub async fn who_am_i(client: &Client) -> Result<WhoAmI, Error> {
    let rows = client
        .exec_command_with_response("whoami", QUERY_TIMEOUT_MS)
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("whoami")))?;
    Ok(parse_who_am_i(row))
}

// ---- Temporary server passwords --------------------------------------------

/// Server temp password entry (`servertemppasswordlist`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct TempPassword {
    /// Temp password plaintext (`pw_clear`).
    pub password: String,
    /// Description text (`desc`).
    pub description: String,
    pub creator_nickname: String,
    pub creator_uid: String,
    pub starts_at_ms: Option<i64>,
    pub ends_at_ms: Option<i64>,
    pub target_channel_id: u64,
    pub target_channel_password: String,
}

/// Arguments for creating a server temp password (`servertemppasswordadd`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct TempPasswordOptions {
    /// Temp password plaintext (`pw`, required; sent in plaintext and stored by the server per upstream rules).
    pub password: String,
    /// Description text (`desc`).
    pub description: String,
    /// Validity in milliseconds; converted to whole seconds on the wire (positive values below 1 second round up).
    pub duration_ms: u64,
    /// Target channel ID (`tcid`); sends `0` (default channel) when `None`.
    pub target_channel_id: Option<u64>,
    /// Target channel plaintext password (`tcpw`); hashed with `hash_password` when non-empty, `None` or empty sends an empty `tcpw=`.
    pub target_channel_password: Option<String>,
}

pub(crate) fn parse_temp_password(row: &HashMap<String, String>) -> TempPassword {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    TempPassword {
        password: get("pw_clear").to_string(),
        description: get("desc").to_string(),
        creator_nickname: get("nickname").to_string(),
        creator_uid: get("uid").to_string(),
        starts_at_ms: crate::client::view::parse_timestamp_ms(get("start")),
        ends_at_ms: crate::client::view::parse_timestamp_ms(get("end")),
        target_channel_id: helpers::parse_u64(get("tcid")),
        target_channel_password: get("tcpw").to_string(),
    }
}

/// List active temp passwords on the server (`servertemppasswordlist`); 1281 returns an empty list.
pub async fn list_temp_passwords(client: &Client) -> Result<Vec<TempPassword>, Error> {
    let rows = match client
        .exec_command_with_response("servertemppasswordlist", QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_temp_password).collect())
}

pub(crate) fn build_add_temp_password_command(temp: &TempPasswordOptions) -> Result<String, Error> {
    if temp.password.is_empty() {
        return Err(Error::Teamspeak(
            "a temporary password cannot be empty".into(),
        ));
    }
    let duration_secs = helpers::to_wire_seconds(temp.duration_ms);
    let tcid = temp.target_channel_id.unwrap_or(0);
    // Align with `teamspeak-js`: `pw` is sent cleartext; only `tcpw` is hashed via `hash_password`.
    let tcpw = helpers::hash_password(temp.target_channel_password.as_deref().unwrap_or(""));
    Ok(build_command_owned(
        "servertemppasswordadd",
        &[
            ("pw".into(), temp.password.clone()),
            ("desc".into(), temp.description.clone()),
            ("duration".into(), duration_secs.to_string()),
            ("tcid".into(), tcid.to_string()),
            ("tcpw".into(), tcpw),
        ],
    ))
}

/// Create a server temp password (`servertemppasswordadd`); `pw` is sent in plaintext and `tcpw` is hashed with `hash_password`.
pub async fn add_temp_password(client: &Client, temp: &TempPasswordOptions) -> Result<(), Error> {
    let cmd = build_add_temp_password_command(temp)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_temp_password_command(password: &str) -> String {
    build_command_ordered("servertemppassworddel", &[("pw", password)])
}

/// Delete a server temp password (`servertemppassworddel`).
pub async fn delete_temp_password(client: &Client, password: &str) -> Result<(), Error> {
    let cmd = build_delete_temp_password_command(password);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::{BannerMode, CodecEncryptionMode, HostMessageMode};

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

    #[test]
    fn parse_who_am_i_and_server_version() {
        let ts6_row: HashMap<String, String> = [
            ("virtualserver_status", "online"),
            ("virtualserver_id", "1"),
            ("virtualserver_unique_identifier", "srv-uid="),
            ("virtualserver_port", "9987"),
            ("client_id", "42"),
            ("client_channel_id", "3"),
            ("client_nickname", "Bot"),
            ("client_database_id", "9"),
            ("client_login_name", ""),
            ("client_unique_identifier", ""),
            ("virtualserver_uuid", "ef591a18-7fcc-550b-a4e1-db059a6d73ab"),
            ("client_origin_server_id", "2"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let me = parse_who_am_i(&ts6_row);
        assert_eq!(me.server_status, "online");
        assert_eq!(me.server_id, 1);
        assert_eq!(me.server_uid, "srv-uid=");
        assert_eq!(me.server_port, 9987);
        assert_eq!(me.client_id, 42);
        assert_eq!(me.channel_id, 3);
        assert_eq!(me.nickname, "Bot");
        assert_eq!(me.database_id, 9);
        assert_eq!(
            me.server_uuid.as_deref(),
            Some("ef591a18-7fcc-550b-a4e1-db059a6d73ab")
        );
        assert_eq!(me.origin_server_id, 2);

        let ts3_row = HashMap::from([("client_origin_server_id".to_string(), "0".to_string())]);
        let ts3_me = parse_who_am_i(&ts3_row);
        assert_eq!(ts3_me.server_uuid, None);
        assert_eq!(ts3_me.origin_server_id, 0);

        let ver_row: HashMap<String, String> = [
            ("version", "3.13.7"),
            ("build", "1655727713"),
            ("platform", "Linux"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(
            parse_server_version(&ver_row),
            ServerVersion {
                version: "3.13.7".into(),
                build: 1_655_727_713,
                platform: "Linux".into(),
            }
        );
    }

    #[test]
    fn temp_password_encoding_hashing_and_parsing() {
        assert!(
            build_add_temp_password_command(&TempPasswordOptions {
                password: String::new(),
                description: "d".into(),
                duration_ms: 1,
                target_channel_id: None,
                target_channel_password: None,
            })
            .is_err()
        );

        // `pw` stays cleartext; empty `tcpw` stays empty; tcid defaults to 0.
        assert_eq!(
            build_add_temp_password_command(&TempPasswordOptions {
                password: "pw".into(),
                description: "d".into(),
                duration_ms: 60_000,
                target_channel_id: None,
                target_channel_password: None,
            })
            .unwrap(),
            "servertemppasswordadd pw=pw desc=d duration=60 tcid=0 tcpw="
        );

        // Non-empty `tcpw` is hashed with SHA-1 + Base64; positive < 1s rounds up to 1s.
        assert_eq!(
            build_add_temp_password_command(&TempPasswordOptions {
                password: "guest pass".into(),
                description: "short".into(),
                duration_ms: 250,
                target_channel_id: Some(7),
                target_channel_password: Some("secret".into()),
            })
            .unwrap(),
            "servertemppasswordadd pw=guest\\spass desc=short duration=1 tcid=7 tcpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );

        assert_eq!(
            build_delete_temp_password_command("guest pass"),
            "servertemppassworddel pw=guest\\spass"
        );

        let row: HashMap<String, String> = [
            ("pw_clear", "abc"),
            ("desc", "x"),
            ("nickname", "Admin"),
            ("uid", "adm-uid="),
            ("start", "1700000000"),
            ("end", "1700003600"),
            ("tcid", "2"),
            ("tcpw", "chanpw"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(
            parse_temp_password(&row),
            TempPassword {
                password: "abc".into(),
                description: "x".into(),
                creator_nickname: "Admin".into(),
                creator_uid: "adm-uid=".into(),
                starts_at_ms: Some(1_700_000_000_000),
                ends_at_ms: Some(1_700_003_600_000),
                target_channel_id: 2,
                target_channel_password: "chanpw".into(),
            }
        );
    }
}
