//! Server management & connection info APIs — mirrors `teamspeak-js/src/core/api/server.ts`.

use std::collections::HashMap;

use crate::Error;
use crate::ErrorCode;
use crate::core::command::ids::{ChannelID, ClientDBID, ServerID, UID};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers::{
    self, parse_js_duration_secs_ms, parse_js_int, parse_js_num, parse_js_u16, parse_js_u64_num,
};
use crate::core::property_name::PropertyName;
use crate::core::types::{BindingSubsystem, ServerConnectionInfo};

// ---- Raw server & instance settings ----------------------------------------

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

impl From<u16> for PropertyValue {
    fn from(v: u16) -> Self {
        Self::Uint(u64::from(v))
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

/// Ordered map of raw `virtualserver_*` properties, mirroring JS `ServerSettings`.
///
/// Preserves first-insertion key order and uses last-write-wins overwrite semantics
/// on duplicate keys, matching JavaScript object properties.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerSettings {
    entries: Vec<(String, PropertyValue)>,
}

impl ServerSettings {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a raw property key/value pair, overwriting in place if `key` already exists.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<PropertyValue>) -> &mut Self {
        let key = key.into();
        let value = value.into();
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| *k == key) {
            *existing = value;
        } else {
            self.entries.push((key, value));
        }
        self
    }

    /// Insert a typed [`PropertyName`] key/value pair, overwriting in place if `key` already exists.
    pub fn set(&mut self, key: PropertyName, value: impl Into<PropertyValue>) -> &mut Self {
        self.insert(key.as_str(), value)
    }

    /// Look up the value stored for `key`, if present.
    pub fn get(&self, key: &str) -> Option<&PropertyValue> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Remove `key` if present, returning its previous value.
    pub fn remove(&mut self, key: &str) -> Option<PropertyValue> {
        let idx = self.entries.iter().position(|(k, _)| k == key)?;
        Some(self.entries.remove(idx).1)
    }

    /// Number of unique property keys stored.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no properties are stored.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return all unique entries in insertion order.
    pub fn entries(&self) -> &[(String, PropertyValue)] {
        &self.entries
    }
}

/// Ordered map of raw `serverinstance_*` properties, mirroring JS `InstanceSettings`.
pub type InstanceSettings = ServerSettings;

pub(crate) fn raw_property_params(settings: &ServerSettings) -> Vec<(String, ParamValue)> {
    settings
        .entries()
        .iter()
        .map(|(k, v)| (k.clone(), ParamValue::from(v.clone())))
        .collect()
}

// ---- Virtual server, host & instance commands ------------------------------

/// Query virtual server settings (`serverinfo`) and return the raw wire map verbatim,
/// mirroring JS `getServerInfo`.
pub async fn get_server_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::ServerInfo),
            options.cloned(),
        )
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("serverinfo")))
}

/// Change virtual server settings using raw `virtualserver_*` wire properties (`serveredit`),
/// mirroring JS `editServer`. Values are sent verbatim without password hashing.
pub async fn edit_server<C: CommandExecutor + ?Sized>(
    client: &C,
    settings: &ServerSettings,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::ServerEdit);
    req.params.extend(raw_property_params(settings));
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Query host process statistics (`hostinfo`), mirroring JS `getHostInfo`.
pub async fn get_host_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::HostInfo),
            options.cloned(),
        )
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("hostinfo")))
}

/// Query server instance configuration (`instanceinfo`), mirroring JS `getInstanceInfo`.
pub async fn get_instance_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::InstanceInfo),
            options.cloned(),
        )
        .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("instanceinfo")))
}

/// Edit server instance settings (`instanceedit`), mirroring JS `editInstance`.
pub async fn edit_instance<C: CommandExecutor + ?Sized>(
    client: &C,
    settings: &InstanceSettings,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::InstanceEdit);
    req.params.extend(raw_property_params(settings));
    client.send(req, options.cloned()).await?;
    Ok(())
}

// ---- IP bindings -----------------------------------------------------------

/// An active IP binding returned by [`list_bindings`], mirroring JS `Binding`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Binding {
    pub subsystem: String,
    pub ip: String,
    pub port: Option<i64>,
}

/// Options for [`list_bindings`], mirroring JS `BindingListOptions`.
#[derive(Debug, Clone, Default)]
pub struct BindingListOptions {
    pub subsystem: Option<BindingSubsystem>,
    pub command: CommandOptions,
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
                let port = row.get("port").map(|v| parse_js_int(v));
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

// ---- Version, whoami, connection info & server ID lookup -------------------

/// Server build version info (`version`), mirroring JS `ServerVersion`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerVersion {
    pub version: String,
    pub build: i64,
    pub platform: String,
}

pub(crate) fn parse_server_version(row: &HashMap<String, String>) -> ServerVersion {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    ServerVersion {
        version: get("version").to_string(),
        build: parse_js_int(get("build")),
        platform: get("platform").to_string(),
    }
}

/// Query the server build version (`version`), mirroring JS `getVersion`.
pub async fn get_version<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<ServerVersion, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::Version),
            options.cloned(),
        )
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("version")))?;
    Ok(parse_server_version(row))
}

/// Current connection identity and virtual server info (`whoami`), mirroring JS `WhoAmI`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct WhoAmI {
    pub server_status: String,
    pub server_id: ServerID,
    pub server_uid: String,
    pub server_port: i64,
    pub client_id: i32,
    pub channel_id: ChannelID,
    pub nickname: String,
    pub database_id: ClientDBID,
    pub login_name: String,
    pub uid: UID,
    /// `virtualserver_uuid` reported by TS6; `None` when TS3 does not send it.
    pub server_uuid: Option<String>,
    /// `client_origin_server_id`; `0` when not reported.
    pub origin_server_id: ServerID,
}

pub(crate) fn parse_who_am_i(row: &HashMap<String, String>) -> WhoAmI {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    WhoAmI {
        server_status: get("virtualserver_status").to_string(),
        server_id: helpers::parse_u64(get("virtualserver_id")),
        server_uid: get("virtualserver_unique_identifier").to_string(),
        server_port: parse_js_int(get("virtualserver_port")),
        client_id: i32::from(parse_js_u16(get("client_id"))),
        channel_id: helpers::parse_u64(get("client_channel_id")),
        nickname: get("client_nickname").to_string(),
        database_id: helpers::parse_u64(get("client_database_id")),
        login_name: get("client_login_name").to_string(),
        uid: get("client_unique_identifier").to_string(),
        server_uuid: row.get("virtualserver_uuid").cloned(),
        origin_server_id: helpers::parse_u64(get("client_origin_server_id")),
    }
}

/// Query this connection's identity and virtual server info (`whoami`), mirroring JS `whoAmI`.
pub async fn who_am_i<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<WhoAmI, Error> {
    let rows = client
        .send(CommandRequest::named(CommandName::WhoAmI), options.cloned())
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("whoami")))?;
    Ok(parse_who_am_i(row))
}

pub(crate) fn parse_server_connection_info(row: &HashMap<String, String>) -> ServerConnectionInfo {
    let u64_field = |key: &str| row.get(key).map(|s| parse_js_u64_num(s)).unwrap_or(0);
    let f64_field = |key: &str| row.get(key).map(|s| parse_js_num(s)).unwrap_or(0.0);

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
        connected_time_ms: parse_js_duration_secs_ms(
            row.get("connection_connected_time")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        packet_loss: f64_field("connection_packetloss_total"),
        ping_ms: f64_field("connection_ping"),
    }
}

/// Query overall virtual server traffic and connection counters (`serverrequestconnectioninfo`),
/// mirroring JS `getConnectionInfo`.
pub async fn get_connection_info<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<ServerConnectionInfo, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::ServerRequestConnectionInfo),
            options.cloned(),
        )
        .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("serverrequestconnectioninfo")))?;
    Ok(parse_server_connection_info(row))
}

/// Look up the virtual server ID listening on `port` (`serveridgetbyport`),
/// mirroring JS `getServerIDByPort`.
pub async fn get_server_id_by_port<C: CommandExecutor + ?Sized>(
    client: &C,
    port: u16,
    options: Option<&CommandOptions>,
) -> Result<ServerID, Error> {
    let req =
        CommandRequest::named(CommandName::ServerIDGetByPort).param("virtualserver_port", port);
    let rows = client.send(req, options.cloned()).await?;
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

// ---- Temporary server passwords --------------------------------------------

/// Server temporary password entry (`servertemppasswordlist`), mirroring JS `TempPassword`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct TempPassword {
    /// Temporary password plaintext (`pw_clear`).
    pub password: String,
    /// Description text (`desc`).
    pub description: String,
    pub creator_nickname: String,
    pub creator_uid: UID,
    pub starts_at_ms: Option<i64>,
    pub ends_at_ms: Option<i64>,
    pub target_channel_id: ChannelID,
    pub target_channel_password: String,
}

/// Arguments for creating a server temporary password (`servertemppasswordadd`),
/// mirroring JS `TempPasswordOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct TempPasswordOptions {
    /// Temporary password plaintext (`pw`, required; sent in plaintext).
    pub password: String,
    /// Description text (`desc`).
    pub description: String,
    /// Validity in milliseconds; converted to whole seconds on the wire (positive values below 1s round up to 1s).
    pub duration_ms: u64,
    /// Target channel ID (`tcid`); sends `0` (default channel) when `None`.
    pub target_channel_id: Option<ChannelID>,
    /// Target channel plaintext password (`tcpw`); encoded by the transport via `passwords: ["tcpw"]`,
    /// or sent as empty `tcpw=` when `None` or `""`.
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

/// List active temporary passwords on the server (`servertemppasswordlist`),
/// mirroring JS `listTempPasswords`. Error `1281` returns `Ok(Vec::new())`.
pub async fn list_temp_passwords<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<TempPassword>, Error> {
    let req = CommandRequest::named(CommandName::ServerTempPasswordList);
    match client.send(req, options.cloned()).await {
        Ok(rows) => Ok(rows.iter().map(parse_temp_password).collect()),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Create a server temporary password (`servertemppasswordadd`), mirroring JS `addTempPassword`.
/// `pw` is sent in plaintext; `tcpw` is marked in `CommandRequest::passwords` so voice transports hash it.
pub async fn add_temp_password<C: CommandExecutor + ?Sized>(
    client: &C,
    temp: &TempPasswordOptions,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if temp.password.is_empty() {
        return Err(Error::Teamspeak(
            "a temporary password cannot be empty".into(),
        ));
    }
    let duration_secs = helpers::to_wire_seconds(temp.duration_ms);
    let tcid = temp.target_channel_id.unwrap_or(0);
    let tcpw = temp.target_channel_password.as_deref().unwrap_or("");
    let req = CommandRequest::named(CommandName::ServerTempPasswordAdd)
        .param("pw", temp.password.as_str())
        .param("desc", temp.description.as_str())
        .param("duration", duration_secs)
        .param("tcid", tcid)
        .param("tcpw", tcpw)
        .with_passwords(["tcpw"]);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Delete a server temporary password (`servertemppassworddel`), mirroring JS `deleteTempPassword`.
pub async fn delete_temp_password<C: CommandExecutor + ?Sized>(
    client: &C,
    password: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerTempPasswordDel).param("pw", password);
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::encode_request;
    use crate::core::types::BannerMode;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<MockReply>>,
        hash_passwords: bool,
    }

    impl FakeExec {
        fn new(responses: Vec<Result<Vec<HashMap<String, String>>, Error>>) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
                responses: Mutex::new(responses.into()),
                hash_passwords: false,
            }
        }

        fn voice(responses: Vec<Result<Vec<HashMap<String, String>>, Error>>) -> Self {
            Self {
                hash_passwords: true,
                ..Self::new(responses)
            }
        }

        fn lines(&self) -> Vec<String> {
            self.lines.lock().expect("lines lock").clone()
        }

        fn seen_timeouts(&self) -> Vec<Option<u64>> {
            self.options
                .lock()
                .expect("options lock")
                .iter()
                .map(|o| o.as_ref().and_then(|opts| opts.timeout_ms))
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = if self.hash_passwords {
                encode_request(&request, helpers::hash_password)?
            } else {
                encode_request(&request, |s| s.to_string())?
            };
            self.lines.lock().expect("lines lock").push(line);
            self.options.lock().expect("options lock").push(options);
            self.responses
                .lock()
                .expect("responses lock")
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn empty_db_error() -> Error {
        Error::ServerError {
            code: ErrorCode::DatabaseEmptyResult as u32,
            server_message: "database empty result set".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    #[test]
    fn server_settings_overwrites_duplicate_keys_in_insertion_order() {
        let mut settings = ServerSettings::new();
        assert!(settings.is_empty());

        settings
            .set(PropertyName::VirtualServerName, "First")
            .insert("virtualserver_maxclients", 32u32)
            .insert("virtualserver_name", "Second")
            .set(PropertyName::VirtualServerMaxClients, 64u32);

        assert_eq!(settings.len(), 2);
        assert_eq!(
            settings.entries(),
            &[
                (
                    "virtualserver_name".to_string(),
                    PropertyValue::String("Second".to_string())
                ),
                (
                    "virtualserver_maxclients".to_string(),
                    PropertyValue::Uint(64)
                ),
            ]
        );
        assert_eq!(
            settings.get("virtualserver_name"),
            Some(&PropertyValue::String("Second".to_string()))
        );
        assert_eq!(
            settings.remove("virtualserver_name"),
            Some(PropertyValue::String("Second".to_string()))
        );
        assert_eq!(settings.len(), 1);
        assert_eq!(settings.get("virtualserver_name"), None);
    }

    #[tokio::test]
    async fn get_server_info_returns_raw_map_and_requires_row() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[
                ("virtualserver_name", "Main"),
                ("virtualserver_clientsonline", "5"),
            ])]),
            Ok(Vec::new()),
        ]);
        let opts = CommandOptions {
            timeout_ms: Some(1234),
            ..CommandOptions::default()
        };
        let info = get_server_info(&exec, Some(&opts))
            .await
            .expect("serverinfo");
        assert_eq!(
            info.get("virtualserver_name").map(String::as_str),
            Some("Main")
        );
        assert_eq!(
            info.get("virtualserver_clientsonline").map(String::as_str),
            Some("5")
        );
        assert_eq!(exec.lines(), vec!["serverinfo"]);
        assert_eq!(exec.seen_timeouts(), vec![Some(1234)]);

        let err = get_server_info(&exec, None)
            .await
            .expect_err("empty serverinfo must return NoData");
        assert!(matches!(err, Error::NoData(_)));
    }

    #[tokio::test]
    async fn edit_server_passes_raw_properties_verbatim_without_hashing_password() {
        // Use a voice-style executor that hashes any key listed in `request.passwords`.
        let exec = FakeExec::voice(vec![Ok(Vec::new()), Ok(Vec::new())]);
        let mut settings = ServerSettings::new();
        settings
            .set(
                PropertyName::VirtualServerHostBannerMode,
                BannerMode::AdjustKeepAspect as i32,
            )
            .set(PropertyName::VirtualServerWebListEnabled, false)
            .set(
                PropertyName::VirtualServerMaxDownloadTotalBandwidth,
                u64::MAX,
            )
            .set(PropertyName::VirtualServerName, "Ü x")
            .set(PropertyName::VirtualServerPassword, "secret");

        edit_server(&exec, &settings, None)
            .await
            .expect("edit_server");
        edit_server(&exec, &ServerSettings::new(), None)
            .await
            .expect("empty edit_server");

        assert_eq!(
            exec.lines(),
            vec![
                "serveredit virtualserver_hostbanner_mode=2 virtualserver_weblist_enabled=0 virtualserver_max_download_total_bandwidth=18446744073709551615 virtualserver_name=Ü\\sx virtualserver_password=secret",
                "serveredit",
            ]
        );
    }

    #[tokio::test]
    async fn host_and_instance_info_and_edit_instance_match_js() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[("instance_uptime", "42")])]),
            Ok(Vec::new()),
            Ok(vec![row(&[("serverinstance_filetransfer_port", "30033")])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let host = get_host_info(&exec, None).await.expect("hostinfo");
        assert_eq!(host.get("instance_uptime").map(String::as_str), Some("42"));
        assert!(matches!(
            get_host_info(&exec, None).await,
            Err(Error::NoData(_))
        ));

        let inst = get_instance_info(&exec, None).await.expect("instanceinfo");
        assert_eq!(
            inst.get("serverinstance_filetransfer_port")
                .map(String::as_str),
            Some("30033")
        );
        assert!(matches!(
            get_instance_info(&exec, None).await,
            Err(Error::NoData(_))
        ));

        let mut settings = InstanceSettings::new();
        settings.insert("serverinstance_serverquery_flood_commands", 50u32);
        edit_instance(&exec, &settings, None)
            .await
            .expect("edit_instance");

        assert_eq!(
            exec.lines(),
            vec![
                "hostinfo",
                "hostinfo",
                "instanceinfo",
                "instanceinfo",
                "instanceedit serverinstance_serverquery_flood_commands=50",
            ]
        );
    }

    #[tokio::test]
    async fn list_bindings_preserves_js_num_ports_subsystems_and_1281_empty() {
        let exec = FakeExec::new(vec![
            Ok(vec![
                row(&[("ip", "0.0.0.0")]),
                row(&[("ip", "::1"), ("port", "70000")]),
                row(&[("ip", "127.0.0.1"), ("port", "-1")]),
                row(&[("ip", "10.0.0.1"), ("port", "9007199254740991")]),
                row(&[("ip", "10.0.0.2"), ("port", "notaport")]),
                row(&[
                    ("subsystem", "filetransfer"),
                    ("ip", "::"),
                    ("port", "30033"),
                ]),
            ]),
            Ok(vec![row(&[("ip", "::"), ("port", "10011")])]),
            Err(empty_db_error()),
        ]);

        let default_bindings = list_bindings(&exec, BindingListOptions::default())
            .await
            .expect("default bindings");
        assert_eq!(
            default_bindings,
            vec![
                Binding {
                    subsystem: "voice".into(),
                    ip: "0.0.0.0".into(),
                    port: None,
                },
                Binding {
                    subsystem: "voice".into(),
                    ip: "::1".into(),
                    port: Some(70_000),
                },
                Binding {
                    subsystem: "voice".into(),
                    ip: "127.0.0.1".into(),
                    port: Some(-1),
                },
                Binding {
                    subsystem: "voice".into(),
                    ip: "10.0.0.1".into(),
                    port: Some(9_007_199_254_740_991),
                },
                Binding {
                    subsystem: "voice".into(),
                    ip: "10.0.0.2".into(),
                    port: Some(0),
                },
                Binding {
                    subsystem: "filetransfer".into(),
                    ip: "::".into(),
                    port: Some(30_033),
                },
            ]
        );

        let query_bindings = list_bindings(
            &exec,
            BindingListOptions {
                subsystem: Some(BindingSubsystem::Query),
                command: CommandOptions {
                    timeout_ms: Some(900),
                    ..CommandOptions::default()
                },
            },
        )
        .await
        .expect("query bindings");
        assert_eq!(
            query_bindings,
            vec![Binding {
                subsystem: "query".into(),
                ip: "::".into(),
                port: Some(10_011),
            }]
        );

        let empty = list_bindings(&exec, BindingListOptions::default())
            .await
            .expect("1281 empty bindings");
        assert!(empty.is_empty());

        assert_eq!(
            exec.lines(),
            vec!["bindinglist", "bindinglist subsystem=query", "bindinglist"]
        );
        assert_eq!(exec.seen_timeouts(), vec![None, Some(900), None]);
    }

    #[tokio::test]
    async fn get_connection_info_converts_seconds_parses_floats_and_requires_row() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[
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
            ])]),
            Ok(Vec::new()),
        ]);

        let info = get_connection_info(&exec, None)
            .await
            .expect("connection info");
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

        assert!(matches!(
            get_connection_info(&exec, None).await,
            Err(Error::NoData(_))
        ));
        assert_eq!(
            exec.lines(),
            vec!["serverrequestconnectioninfo", "serverrequestconnectioninfo"]
        );
    }

    #[tokio::test]
    async fn who_am_i_get_version_and_get_server_id_by_port_match_js() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[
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
            ])]),
            Ok(vec![row(&[
                ("virtualserver_port", "70000"),
                ("client_id", "70000"),
                ("client_origin_server_id", "0"),
            ])]),
            Ok(Vec::new()),
            Ok(vec![row(&[
                ("version", "3.13.7"),
                ("build", "1655727713"),
                ("platform", "Linux"),
            ])]),
            Ok(Vec::new()),
            Ok(vec![row(&[("server_id", "5")])]),
            Ok(vec![row(&[("unrelated", "1")])]),
            Ok(Vec::new()),
        ]);

        let me = who_am_i(&exec, None).await.expect("ts6 whoami");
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

        // `virtualserver_port` uses JS `num`, while `client_id` uses `uint(..., U16)`.
        let overflow_me = who_am_i(&exec, None).await.expect("overflow whoami");
        assert_eq!(overflow_me.server_port, 70_000);
        assert_eq!(overflow_me.client_id, 0);
        assert_eq!(overflow_me.server_uuid, None);
        assert_eq!(overflow_me.origin_server_id, 0);

        assert!(matches!(who_am_i(&exec, None).await, Err(Error::NoData(_))));

        let ver = get_version(&exec, None).await.expect("version");
        assert_eq!(
            ver,
            ServerVersion {
                version: "3.13.7".into(),
                build: 1_655_727_713,
                platform: "Linux".into(),
            }
        );
        assert!(matches!(
            get_version(&exec, None).await,
            Err(Error::NoData(_))
        ));

        let sid = get_server_id_by_port(&exec, 9987, None)
            .await
            .expect("serveridgetbyport");
        assert_eq!(sid, 5);
        assert!(matches!(
            get_server_id_by_port(&exec, 9987, None).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            get_server_id_by_port(&exec, 9987, None).await,
            Err(Error::NoData(_))
        ));

        assert_eq!(
            exec.lines(),
            vec![
                "whoami",
                "whoami",
                "whoami",
                "version",
                "version",
                "serveridgetbyport virtualserver_port=9987",
                "serveridgetbyport virtualserver_port=9987",
                "serveridgetbyport virtualserver_port=9987",
            ]
        );
    }

    #[tokio::test]
    async fn temp_passwords_encode_via_executor_passwords_list_and_delete() {
        let voice = FakeExec::voice(vec![
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![row(&[
                ("pw_clear", "abc"),
                ("desc", "x"),
                ("nickname", "Admin"),
                ("uid", "adm-uid="),
                ("start", "1700000000"),
                ("end", "1700003600"),
                ("tcid", "2"),
                ("tcpw", "chanpw"),
            ])]),
            Err(empty_db_error()),
        ]);

        // Empty password is refused before sending anything.
        assert!(
            add_temp_password(
                &voice,
                &TempPasswordOptions {
                    password: String::new(),
                    description: "d".into(),
                    duration_ms: 1,
                    target_channel_id: None,
                    target_channel_password: None,
                },
                None,
            )
            .await
            .is_err()
        );
        assert!(voice.lines().is_empty());

        // `pw` stays cleartext; empty `tcpw` stays empty; `tcid` defaults to 0.
        add_temp_password(
            &voice,
            &TempPasswordOptions {
                password: "pw".into(),
                description: "d".into(),
                duration_ms: 60_000,
                target_channel_id: None,
                target_channel_password: None,
            },
            None,
        )
        .await
        .expect("add default temp pw");

        // Non-empty `tcpw` is encoded by the voice executor; positive < 1s rounds up to 1s.
        add_temp_password(
            &voice,
            &TempPasswordOptions {
                password: "guest pass".into(),
                description: "short".into(),
                duration_ms: 250,
                target_channel_id: Some(7),
                target_channel_password: Some("secret".into()),
            },
            None,
        )
        .await
        .expect("add channel temp pw");

        delete_temp_password(&voice, "guest pass", None)
            .await
            .expect("delete temp pw");

        let listed = list_temp_passwords(&voice, None)
            .await
            .expect("list temp passwords");
        assert_eq!(
            listed,
            vec![TempPassword {
                password: "abc".into(),
                description: "x".into(),
                creator_nickname: "Admin".into(),
                creator_uid: "adm-uid=".into(),
                starts_at_ms: Some(1_700_000_000_000),
                ends_at_ms: Some(1_700_003_600_000),
                target_channel_id: 2,
                target_channel_password: "chanpw".into(),
            }]
        );

        let empty = list_temp_passwords(&voice, None)
            .await
            .expect("1281 empty temp passwords");
        assert!(empty.is_empty());

        assert_eq!(
            voice.lines(),
            vec![
                "servertemppasswordadd pw=pw desc=d duration=60 tcid=0 tcpw=",
                "servertemppasswordadd pw=guest\\spass desc=short duration=1 tcid=7 tcpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ=",
                "servertemppassworddel pw=guest\\spass",
                "servertemppasswordlist",
                "servertemppasswordlist",
            ]
        );

        // Non-voice executor leaves `tcpw` cleartext (transport-agnostic `passwords: ["tcpw"]`).
        let query = FakeExec::new(vec![Ok(Vec::new())]);
        add_temp_password(
            &query,
            &TempPasswordOptions {
                password: "guest".into(),
                description: "d".into(),
                duration_ms: 1000,
                target_channel_id: Some(7),
                target_channel_password: Some("secret".into()),
            },
            None,
        )
        .await
        .expect("query temp pw");
        assert_eq!(
            query.lines(),
            vec!["servertemppasswordadd pw=guest desc=d duration=1 tcid=7 tcpw=secret"]
        );
    }

    #[test]
    fn js_num_and_bool_parsers_match_command_ts_semantics() {
        use crate::core::helpers::parse_js_bool;

        assert!(!parse_js_bool(""));
        assert!(!parse_js_bool("   "));
        assert!(!parse_js_bool("0"));
        assert!(!parse_js_bool("-0"));
        assert!(!parse_js_bool("0.0"));
        assert!(!parse_js_bool("1abc"));
        assert!(!parse_js_bool("abc"));
        assert!(!parse_js_bool("NaN"));
        assert!(!parse_js_bool("inf"));
        assert!(!parse_js_bool("\u{0085}1"));

        assert!(parse_js_bool("1"));
        assert!(parse_js_bool("-1"));
        assert!(parse_js_bool("0.5"));
        assert!(parse_js_bool("-0.5"));
        assert!(parse_js_bool("9007199254740991"));
        assert!(parse_js_bool("99999999999999999999999"));
        assert!(parse_js_bool("0x10"));
        assert!(parse_js_bool("Infinity"));
        assert!(parse_js_bool("-Infinity"));
        assert!(parse_js_bool("1e400"));
        assert!(parse_js_bool("\u{FEFF}1"));

        assert_eq!(parse_js_int("70000"), 70_000);
        assert_eq!(parse_js_int("-42"), -42);
        assert_eq!(parse_js_int("9007199254740991"), 9_007_199_254_740_991);
        assert_eq!(parse_js_int("0x10"), 16);
        assert_eq!(parse_js_int("1e3"), 1000);
        assert_eq!(parse_js_int("1abc"), 0);
        assert_eq!(parse_js_int("Infinity"), 0);

        assert_eq!(parse_js_u16("42"), 42);
        assert_eq!(parse_js_u16("65535"), 65535);
        assert_eq!(parse_js_u16("65536"), 0);
        assert_eq!(parse_js_u16("-1"), 0);
        assert_eq!(parse_js_u16("42.5"), 0);
        assert_eq!(parse_js_u16("42abc"), 0);
        assert_eq!(parse_js_u16("1e2"), 100);
        assert_eq!(parse_js_u16("0x10"), 16);
    }
}
