//! Virtual servers, snapshots, and instance process commands
//! — mirrors `teamspeak-js/src/core/api/instance.ts`.

use std::collections::HashMap;

use crate::core::command::ids::{ChannelID, ServerID};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, ErrorCode, NoDataError};
use crate::core::helpers::{self, parse_js_bool, parse_js_duration_secs_ms, parse_js_int};

use super::server::{ServerSettings, raw_property_params};

/// A virtual server reported by `serverlist`, mirroring JS `VirtualServer`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct VirtualServer {
    pub id: ServerID,
    pub port: i64,
    pub status: String,
    pub name: String,
    pub clients_online: Option<i64>,
    pub query_clients_online: Option<i64>,
    pub max_clients: Option<i64>,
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
    pub port: i64,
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
    pub version: i64,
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

fn parse_virtual_server(row: &HashMap<String, String>) -> VirtualServer {
    let str_field = |k: &str| row.get(k).cloned().unwrap_or_default();
    let opt_int = |k: &str| row.get(k).map(|v| parse_js_int(v));
    let opt_bool = |k: &str| row.get(k).map(|v| parse_js_bool(v));
    VirtualServer {
        id: helpers::parse_u64(
            row.get("virtualserver_id")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        port: parse_js_int(
            row.get("virtualserver_port")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        status: str_field("virtualserver_status"),
        name: str_field("virtualserver_name"),
        clients_online: opt_int("virtualserver_clientsonline"),
        query_clients_online: opt_int("virtualserver_queryclientsonline"),
        max_clients: opt_int("virtualserver_maxclients"),
        uptime_ms: row
            .get("virtualserver_uptime")
            .map(|v| parse_js_duration_secs_ms(v)),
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
    options: Option<&CommandOptions>,
) -> Result<ServerCreated, Error> {
    let mut req =
        CommandRequest::named(CommandName::ServerCreate).param("virtualserver_name", name);
    req.params.extend(raw_property_params(settings));
    let rows = client.send(req, options.cloned()).await?;
    let row = rows
        .first()
        .filter(|r| !r.get("sid").map(String::as_str).unwrap_or("").is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("servercreate")))?;
    Ok(ServerCreated {
        id: helpers::parse_u64(row.get("sid").map(String::as_str).unwrap_or("")),
        port: parse_js_int(
            row.get("virtualserver_port")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        token: row.get("token").cloned().unwrap_or_default(),
    })
}

/// Start a virtual server (`serverstart`).
pub async fn start_server<C: CommandExecutor + ?Sized>(
    client: &C,
    sid: ServerID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerStart).param("sid", sid);
    client.send(req, options.cloned()).await?;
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
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::GM).param("msg", message);
    client.send(req, options.cloned()).await?;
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
        version: parse_js_int(row.get("version").map(String::as_str).unwrap_or("")),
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
            self.lines
                .lock()
                .expect("lines lock")
                .last()
                .cloned()
                .expect("recorded line")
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
            self.lines.lock().expect("lines lock").push(line);
            self.response.lock().expect("response lock").clone()
        }
    }

    #[tokio::test]
    async fn list_servers_encodes_flags_and_handles_empty_1281() {
        let exec = FakeExec::new(Ok(vec![
            HashMap::from([
                ("virtualserver_id".into(), "1".into()),
                ("virtualserver_port".into(), "9987".into()),
                ("virtualserver_status".into(), "online".into()),
                ("virtualserver_name".into(), "Main".into()),
                ("virtualserver_clientsonline".into(), "1".into()),
                ("virtualserver_queryclientsonline".into(), "0".into()),
                ("virtualserver_maxclients".into(), "32".into()),
                ("virtualserver_uptime".into(), "12".into()),
                ("virtualserver_autostart".into(), "1".into()),
                ("virtualserver_machine_id".into(), "".into()),
                ("virtualserver_unique_identifier".into(), "uid=".into()),
                ("guest_can_create_channels".into(), "1".into()),
            ]),
            HashMap::from([
                ("virtualserver_id".into(), "2".into()),
                ("virtualserver_port".into(), "9988".into()),
                ("virtualserver_status".into(), "offline".into()),
            ]),
        ]));
        let servers = list_servers(
            &exec,
            ServerListOptions {
                uid: true,
                all: true,
                ..ServerListOptions::default()
            },
        )
        .await
        .expect("list_servers");
        assert_eq!(exec.last_line(), "serverlist -uid -all");
        assert_eq!(servers.len(), 2);
        assert_eq!(servers[0].id, 1);
        assert_eq!(servers[0].port, 9987);
        assert_eq!(servers[0].clients_online, Some(1));
        assert_eq!(servers[0].query_clients_online, Some(0));
        assert_eq!(servers[0].max_clients, Some(32));
        assert_eq!(servers[0].uptime_ms, Some(12_000));
        assert_eq!(servers[0].auto_start, Some(true));
        assert_eq!(servers[0].machine_id.as_deref(), Some(""));
        assert_eq!(servers[0].guest_can_create_channels, Some(true));
        assert_eq!(servers[1].id, 2);
        assert_eq!(servers[1].port, 9988);
        assert_eq!(servers[1].name, "");
        assert_eq!(servers[1].clients_online, None);
        assert_eq!(servers[1].auto_start, None);
        assert_eq!(servers[1].machine_id, None);

        let empty = FakeExec::new(Err(Error::ServerError {
            code: 1281,
            server_message: "database empty result set".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }));
        assert!(
            list_servers(&empty, ServerListOptions::default())
                .await
                .expect("1281 empty server list")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn list_servers_avoids_parse_i10_bool_and_integer_narrowing() {
        let exec = FakeExec::new(Ok(vec![
            HashMap::from([
                ("virtualserver_id".into(), "1".into()),
                ("virtualserver_port".into(), "70000".into()),
                ("virtualserver_status".into(), "online".into()),
                ("virtualserver_clientsonline".into(), "4294967296".into()),
                (
                    "virtualserver_queryclientsonline".into(),
                    "9007199254740991".into(),
                ),
                ("virtualserver_maxclients".into(), "-1".into()),
                ("virtualserver_uptime".into(), "0.5".into()),
                ("virtualserver_autostart".into(), "0.5".into()),
                (
                    "guest_can_create_channels".into(),
                    "99999999999999999999999".into(),
                ),
                ("guest_can_create_homebase".into(), "0x10".into()),
                ("virtualserver_weblist_enabled".into(), "1e400".into()),
            ]),
            HashMap::from([
                ("virtualserver_id".into(), "2".into()),
                ("virtualserver_port".into(), "9987".into()),
                ("virtualserver_status".into(), "offline".into()),
                ("virtualserver_autostart".into(), "1abc".into()),
                ("guest_can_create_channels".into(), "-0".into()),
                ("guest_can_create_homebase".into(), "NaN".into()),
                ("virtualserver_weblist_enabled".into(), "inf".into()),
            ]),
        ]));

        let servers = list_servers(&exec, ServerListOptions::default())
            .await
            .expect("list_servers narrowing");
        assert_eq!(servers[0].port, 70_000);
        assert_eq!(servers[0].clients_online, Some(4_294_967_296));
        assert_eq!(servers[0].query_clients_online, Some(9_007_199_254_740_991));
        assert_eq!(servers[0].max_clients, Some(-1));
        assert_eq!(servers[0].uptime_ms, Some(500));
        assert_eq!(servers[0].auto_start, Some(true));
        assert_eq!(servers[0].guest_can_create_channels, Some(true));
        assert_eq!(servers[0].guest_can_create_homebase, Some(true));
        assert_eq!(servers[0].weblist_enabled, Some(true));

        assert_eq!(servers[1].auto_start, Some(false));
        assert_eq!(servers[1].guest_can_create_channels, Some(false));
        assert_eq!(servers[1].guest_can_create_homebase, Some(false));
        assert_eq!(servers[1].weblist_enabled, Some(false));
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
            .expect("create_server");
        assert_eq!(
            create_exec.last_line(),
            "servercreate virtualserver_name=Alpha virtualserver_maxclients=64"
        );
        assert_eq!(created.id, 2);
        assert_eq!(created.port, 9988);
        assert_eq!(created.token, "abc");

        let missing_sid =
            FakeExec::new(Ok(vec![HashMap::from([("unrelated".into(), "1".into())])]));
        assert!(matches!(
            create_server(&missing_sid, "Alpha", &settings, None).await,
            Err(Error::NoData(_))
        ));

        let void_exec = FakeExec::new(Ok(Vec::new()));
        start_server(&void_exec, 2, None)
            .await
            .expect("start_server");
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
        .expect("stop_server");
        assert_eq!(
            void_exec.last_line(),
            "serverstop sid=2 reasonmsg=maintenance"
        );

        stop_server(
            &void_exec,
            2,
            ServerStopOptions {
                reason: Some(String::new()),
                ..ServerStopOptions::default()
            },
        )
        .await
        .expect("stop_server empty reason");
        assert_eq!(void_exec.last_line(), "serverstop sid=2");

        delete_server(
            &void_exec,
            2,
            ServerDeleteOptions {
                no_event: true,
                ..ServerDeleteOptions::default()
            },
        )
        .await
        .expect("delete_server");
        assert_eq!(void_exec.last_line(), "serverdelete sid=2 -noevent");

        stop_instance(&void_exec, ServerStopOptions::default())
            .await
            .expect("stop_instance");
        assert_eq!(void_exec.last_line(), "serverprocessstop");

        send_global_message(&void_exec, "hello all", None)
            .await
            .expect("send_global_message");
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
        .expect("create_server_snapshot");
        assert_eq!(snap_exec.last_line(), "serversnapshotcreate password=pw");
        assert_eq!(snap.version, 3);
        assert_eq!(snap.salt, "s1");

        let missing_data = FakeExec::new(Ok(vec![HashMap::from([("version".into(), "3".into())])]));
        assert!(matches!(
            create_server_snapshot(&missing_data, ServerSnapshotOptions::default()).await,
            Err(Error::NoData(_))
        ));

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
        .expect("deploy_server_snapshot");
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
