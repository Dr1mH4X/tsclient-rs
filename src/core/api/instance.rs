//! Virtual servers, snapshots, and instance process commands
//! — mirrors `teamspeak-js/src/core/api/instance.ts`.

use std::collections::HashMap;

use crate::core::command::ids::{ChannelID, ServerID};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, ErrorCode, NoDataError};
use crate::core::helpers;

use super::server::{ServerSettings, raw_property_params};

/// A virtual server reported by `serverlist`, mirroring JS `VirtualServer`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct VirtualServer {
    pub id: ServerID,
    pub port: u16,
    pub status: String,
    pub name: String,
    pub clients_online: Option<u32>,
    pub query_clients_online: Option<u32>,
    pub max_clients: Option<u32>,
    pub uptime_ms: Option<u64>,
    pub auto_start: Option<bool>,
    pub machine_id: Option<String>,
    pub uid: String,
    pub uuid: Option<String>,
    pub guest_can_create_channels: Option<bool>,
    pub guest_can_create_homebase: Option<bool>,
    pub weblist_enabled: Option<bool>,
}

/// Filter flags for [`list_servers`] (`serverlist`), mirroring JS `ServerListOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerListOptions {
    pub uid: bool,
    pub short: bool,
    pub all: bool,
    pub only_offline: bool,
    pub command: CommandOptions,
}

/// Virtual server created by [`create_server`] (`servercreate`), mirroring JS `ServerCreated`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerCreated {
    pub id: ServerID,
    pub port: u16,
    pub token: String,
}

/// Options for [`stop_server`] / [`stop_instance`], mirroring JS `ServerStopOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerStopOptions {
    pub reason: Option<String>,
    pub command: CommandOptions,
}

/// Options for [`delete_server`], mirroring JS `ServerDeleteOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerDeleteOptions {
    pub no_event: bool,
    pub command: CommandOptions,
}

/// Snapshot of a virtual server (`serversnapshotcreate` / `serversnapshotdeploy`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerSnapshot {
    pub version: u32,
    pub salt: String,
    pub data: String,
}

/// Options for [`create_server_snapshot`], mirroring JS `ServerSnapshotOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerSnapshotOptions {
    pub password: Option<String>,
    pub command: CommandOptions,
}

/// Options for [`deploy_server_snapshot`], mirroring JS `ServerSnapshotDeployOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerSnapshotDeployOptions {
    pub password: Option<String>,
    pub keep_files: bool,
    pub mapping: bool,
    pub command: CommandOptions,
}

/// Channel ID mapping reported by [`deploy_server_snapshot`] with `-mapping`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelMapping {
    pub old_id: ChannelID,
    pub new_id: ChannelID,
}

fn parse_bool(s: &str) -> bool {
    helpers::parse_i10(s) != 0
}

fn parse_virtual_server(row: &HashMap<String, String>) -> VirtualServer {
    let str_field = |k: &str| row.get(k).cloned().unwrap_or_default();
    let opt_u32 = |k: &str| row.get(k).map(|v| helpers::parse_u64_num(v) as u32);
    let opt_bool = |k: &str| row.get(k).map(|v| parse_bool(v));
    VirtualServer {
        id: helpers::parse_u64(
            row.get("virtualserver_id")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        port: helpers::parse_u16(
            row.get("virtualserver_port")
                .map(String::as_str)
                .unwrap_or(""),
        ) as u16,
        status: str_field("virtualserver_status"),
        name: str_field("virtualserver_name"),
        clients_online: opt_u32("virtualserver_clientsonline"),
        query_clients_online: opt_u32("virtualserver_queryclientsonline"),
        max_clients: opt_u32("virtualserver_maxclients"),
        uptime_ms: row
            .get("virtualserver_uptime")
            .map(|v| (helpers::parse_f64(v) * 1000.0).max(0.0).round() as u64),
        auto_start: opt_bool("virtualserver_autostart"),
        machine_id: row.get("virtualserver_machine_id").cloned(),
        uid: str_field("virtualserver_unique_identifier"),
        uuid: row.get("virtualserver_uuid").cloned(),
        guest_can_create_channels: opt_bool("guest_can_create_channels"),
        guest_can_create_homebase: opt_bool("guest_can_create_homebase"),
        weblist_enabled: opt_bool("virtualserver_weblist_enabled"),
    }
}

/// List all virtual servers on the instance (`serverlist`). Error `1281` returns `Ok(Vec::new())`.
pub async fn list_servers<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ServerListOptions,
) -> Result<Vec<VirtualServer>, Error> {
    let req = CommandRequest::named(CommandName::ServerList)
        .flag("-uid", options.uid)
        .flag("-short", options.short)
        .flag("-all", options.all)
        .flag("-onlyoffline", options.only_offline);
    match client.send(req, Some(options.command)).await {
        Ok(rows) => Ok(rows.iter().map(parse_virtual_server).collect()),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Create and start a new virtual server (`servercreate`).
pub async fn create_server<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    settings: &ServerSettings,
    options: Option<CommandOptions>,
) -> Result<ServerCreated, Error> {
    let mut req =
        CommandRequest::named(CommandName::ServerCreate).param("virtualserver_name", name);
    req.params.extend(raw_property_params(settings));
    let rows = client.send(req, options).await?;
    let row = rows
        .first()
        .filter(|r| !r.get("sid").map(String::as_str).unwrap_or("").is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("servercreate")))?;
    Ok(ServerCreated {
        id: helpers::parse_u64(row.get("sid").map(String::as_str).unwrap_or("")),
        port: helpers::parse_u16(
            row.get("virtualserver_port")
                .map(String::as_str)
                .unwrap_or(""),
        ) as u16,
        token: row.get("token").cloned().unwrap_or_default(),
    })
}

/// Start a virtual server (`serverstart`).
pub async fn start_server<C: CommandExecutor + ?Sized>(
    client: &C,
    sid: ServerID,
    options: Option<CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerStart).param("sid", sid);
    client.send(req, options).await?;
    Ok(())
}

/// Stop a virtual server (`serverstop`).
pub async fn stop_server<C: CommandExecutor + ?Sized>(
    client: &C,
    sid: ServerID,
    options: ServerStopOptions,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::ServerStop).param("sid", sid);
    if let Some(reason) = options.reason.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("reasonmsg", reason);
    }
    client.send(req, Some(options.command)).await?;
    Ok(())
}

/// Permanently delete a stopped virtual server (`serverdelete`).
pub async fn delete_server<C: CommandExecutor + ?Sized>(
    client: &C,
    sid: ServerID,
    options: ServerDeleteOptions,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerDelete)
        .param("sid", sid)
        .flag("-noevent", options.no_event);
    client.send(req, Some(options.command)).await?;
    Ok(())
}

/// Stop the entire TeamSpeak server instance process (`serverprocessstop`).
pub async fn stop_instance<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ServerStopOptions,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::ServerProcessStop);
    if let Some(reason) = options.reason.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("reasonmsg", reason);
    }
    client.send(req, Some(options.command)).await?;
    Ok(())
}

/// Send a global text message to all virtual servers on the instance (`gm`).
pub async fn send_global_message<C: CommandExecutor + ?Sized>(
    client: &C,
    message: &str,
    options: Option<CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::GM).param("msg", message);
    client.send(req, options).await?;
    Ok(())
}

/// Take a snapshot of the selected virtual server (`serversnapshotcreate`).
pub async fn create_server_snapshot<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ServerSnapshotOptions,
) -> Result<ServerSnapshot, Error> {
    let mut req = CommandRequest::named(CommandName::ServerSnapshotCreate);
    if let Some(password) = options.password.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("password", password);
    }
    let rows = client.send(req, Some(options.command)).await?;
    let row = rows
        .first()
        .filter(|r| !r.get("data").map(String::as_str).unwrap_or("").is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("serversnapshotcreate")))?;
    Ok(ServerSnapshot {
        version: helpers::parse_u64_num(row.get("version").map(String::as_str).unwrap_or(""))
            as u32,
        salt: row.get("salt").cloned().unwrap_or_default(),
        data: row.get("data").cloned().unwrap_or_default(),
    })
}

/// Deploy a snapshot onto the selected virtual server or create a new one (`serversnapshotdeploy`).
pub async fn deploy_server_snapshot<C: CommandExecutor + ?Sized>(
    client: &C,
    snapshot: &ServerSnapshot,
    options: ServerSnapshotDeployOptions,
) -> Result<Vec<ChannelMapping>, Error> {
    let mut req = CommandRequest::named(CommandName::ServerSnapshotDeploy);
    if let Some(password) = options.password.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("password", password);
    }
    req = req
        .flag("-keepfiles", options.keep_files)
        .flag("-mapping", options.mapping)
        .param("version", snapshot.version);
    if !snapshot.salt.is_empty() {
        req = req.param("salt", snapshot.salt.as_str());
    }
    req = req.param("data", ParamValue::String(snapshot.data.clone()));

    let rows = client.send(req, Some(options.command)).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let ocid = row.get("ocid")?;
            let ncid = row.get("ncid").map(String::as_str).unwrap_or("");
            Some(ChannelMapping {
                old_id: helpers::parse_u64(ocid),
                new_id: helpers::parse_u64(ncid),
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::encode_request;
    use std::sync::Mutex;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        response: Mutex<Result<Vec<HashMap<String, String>>, Error>>,
    }

    impl FakeExec {
        fn new(response: Result<Vec<HashMap<String, String>>, Error>) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                response: Mutex::new(response),
            }
        }

        fn last_line(&self) -> String {
            self.lines.lock().unwrap().last().cloned().unwrap()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            _options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, |s| s.to_string())?;
            self.lines.lock().unwrap().push(line);
            self.response.lock().unwrap().clone()
        }
    }

    #[tokio::test]
    async fn list_servers_encodes_flags_and_handles_empty_1281() {
        let exec = FakeExec::new(Ok(vec![HashMap::from([
            ("virtualserver_id".into(), "1".into()),
            ("virtualserver_port".into(), "9987".into()),
            ("virtualserver_status".into(), "online".into()),
            ("virtualserver_name".into(), "Main".into()),
            ("virtualserver_uptime".into(), "12".into()),
            ("virtualserver_autostart".into(), "1".into()),
        ])]));
        let servers = list_servers(
            &exec,
            ServerListOptions {
                uid: true,
                all: true,
                ..ServerListOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(exec.last_line(), "serverlist -uid -all");
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].id, 1);
        assert_eq!(servers[0].port, 9987);
        assert_eq!(servers[0].uptime_ms, Some(12_000));
        assert_eq!(servers[0].auto_start, Some(true));

        let empty = FakeExec::new(Err(Error::ServerError {
            id: "1281".into(),
            server_message: "database empty result set".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }));
        assert!(
            list_servers(&empty, ServerListOptions::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn server_lifecycle_and_snapshot_commands_match_js_wire_format() {
        let create_exec = FakeExec::new(Ok(vec![HashMap::from([
            ("sid".into(), "2".into()),
            ("virtualserver_port".into(), "9988".into()),
            ("token".into(), "abc".into()),
        ])]));
        let mut settings = ServerSettings::new();
        settings.insert("virtualserver_maxclients", 64u32);
        let created = create_server(&create_exec, "Alpha", &settings, None)
            .await
            .unwrap();
        assert_eq!(
            create_exec.last_line(),
            "servercreate virtualserver_name=Alpha virtualserver_maxclients=64"
        );
        assert_eq!(created.id, 2);
        assert_eq!(created.port, 9988);
        assert_eq!(created.token, "abc");

        let void_exec = FakeExec::new(Ok(Vec::new()));
        start_server(&void_exec, 2, None).await.unwrap();
        assert_eq!(void_exec.last_line(), "serverstart sid=2");

        stop_server(
            &void_exec,
            2,
            ServerStopOptions {
                reason: Some("maintenance".into()),
                ..ServerStopOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            void_exec.last_line(),
            "serverstop sid=2 reasonmsg=maintenance"
        );

        delete_server(
            &void_exec,
            2,
            ServerDeleteOptions {
                no_event: true,
                ..ServerDeleteOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(void_exec.last_line(), "serverdelete sid=2 -noevent");

        stop_instance(&void_exec, ServerStopOptions::default())
            .await
            .unwrap();
        assert_eq!(void_exec.last_line(), "serverprocessstop");

        send_global_message(&void_exec, "hello all", None)
            .await
            .unwrap();
        assert_eq!(void_exec.last_line(), "gm msg=hello\\sall");

        let snap_exec = FakeExec::new(Ok(vec![HashMap::from([
            ("version".into(), "3".into()),
            ("salt".into(), "s1".into()),
            ("data".into(), "ZGF0YQ==".into()),
        ])]));
        let snap = create_server_snapshot(
            &snap_exec,
            ServerSnapshotOptions {
                password: Some("pw".into()),
                ..ServerSnapshotOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(snap_exec.last_line(), "serversnapshotcreate password=pw");
        assert_eq!(snap.version, 3);
        assert_eq!(snap.salt, "s1");

        let deploy_exec = FakeExec::new(Ok(vec![HashMap::from([
            ("ocid".into(), "1".into()),
            ("ncid".into(), "5".into()),
        ])]));
        let mapping = deploy_server_snapshot(
            &deploy_exec,
            &snap,
            ServerSnapshotDeployOptions {
                password: Some("pw".into()),
                keep_files: true,
                mapping: true,
                ..ServerSnapshotDeployOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            deploy_exec.last_line(),
            "serversnapshotdeploy password=pw -keepfiles -mapping version=3 salt=s1 data=ZGF0YQ=="
        );
        assert_eq!(
            mapping,
            vec![ChannelMapping {
                old_id: 1,
                new_id: 5
            }]
        );
    }
}
