//! Ban & moderation APIs — mirrors `teamspeak-js/src/core/api/moderation.ts`.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::command::{build_command_ordered, build_command_owned, build_command_rows};
use crate::core::helpers;
use crate::core::types::{
    BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria, BanEntry, BanListOptions,
    LogLevel,
};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}

fn push_ban_time_and_reason(
    params: &mut Vec<(String, String)>,
    duration_ms: Option<u64>,
    reason: Option<&str>,
) {
    if let Some(ms) = duration_ms
        && ms > 0
    {
        params.push(("time".into(), helpers::to_wire_seconds(ms).to_string()));
    }
    if let Some(r) = non_empty(reason) {
        params.push(("banreason".into(), r.to_string()));
    }
}

pub(crate) fn parse_ban_ids(rows: &[HashMap<String, String>]) -> Vec<u64> {
    rows.iter()
        .filter_map(|row| row.get("banid").filter(|v| !v.is_empty()))
        .map(|raw| helpers::parse_u64(raw))
        .collect()
}

pub(crate) fn parse_ban_entry(row: &HashMap<String, String>) -> BanEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    BanEntry {
        id: helpers::parse_u64(get("banid")),
        ip: get("ip").to_string(),
        name: get("name").to_string(),
        uid: get("uid").to_string(),
        mytsid: get("mytsid").to_string(),
        last_nickname: get("lastnickname").to_string(),
        created_at_ms: crate::client::view::parse_timestamp_ms(get("created")),
        duration_ms: crate::client::view::parse_duration_secs_ms(get("duration")),
        invoker_database_id: helpers::parse_u64(get("invokercldbid")),
        invoker_name: get("invokername").to_string(),
        invoker_uid: get("invokeruid").to_string(),
        reason: get("reason").to_string(),
        enforcements: helpers::parse_u64_num(get("enforcements")),
    }
}

pub(crate) fn build_ban_client_command(clid: i32, options: &BanClientOptions) -> String {
    let mut params: Vec<(String, String)> = vec![("clid".into(), clid.to_string())];
    push_ban_time_and_reason(&mut params, options.duration_ms, options.reason.as_deref());
    build_command_owned("banclient", &params)
}

/// Ban one online client (`banclient`); returns every `banid` the server reports (usually empty on the voice protocol).
pub async fn ban_client(
    client: &Client,
    clid: i32,
    options: &BanClientOptions,
) -> Result<Vec<u64>, Error> {
    let cmd = build_ban_client_command(clid, options);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    Ok(parse_ban_ids(&rows))
}

pub(crate) fn build_ban_clients_command(
    client_ids: &[i32],
    options: &BanClientsOptions,
) -> Option<String> {
    if client_ids.is_empty() {
        return None;
    }
    let mut common: Vec<(String, String)> = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    push_ban_time_and_reason(&mut common, options.duration_ms, options.reason.as_deref());
    let rows: Vec<Vec<(String, String)>> = client_ids
        .iter()
        .map(|clid| vec![("clid".into(), clid.to_string())])
        .collect();
    build_command_rows("banclient", &common, &rows)
}

/// Ban several online clients (`banclient`); an empty list returns an empty list without sending.
pub async fn ban_clients(
    client: &Client,
    client_ids: &[i32],
    options: &BanClientsOptions,
) -> Result<Vec<u64>, Error> {
    let Some(cmd) = build_ban_clients_command(client_ids, options) else {
        return Ok(Vec::new());
    };
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    Ok(parse_ban_ids(&rows))
}

pub(crate) fn build_list_bans_command(options: BanListOptions) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(start) = options.start {
        params.push(("start".into(), start.to_string()));
    }
    if let Some(limit) = options.limit {
        params.push(("duration".into(), limit.to_string()));
    }
    build_command_owned("banlist", &params)
}

/// List server ban entries (`banlist`) with paging via `start` / `limit`; an empty result (1281) returns an empty list.
pub async fn list_bans(client: &Client, options: BanListOptions) -> Result<Vec<BanEntry>, Error> {
    let cmd = build_list_bans_command(options);
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().map(parse_ban_entry).collect())
}

pub(crate) fn build_find_bans_command(criteria: &BanCriteria) -> Result<String, Error> {
    let ip = non_empty(criteria.ip.as_deref());
    let name = non_empty(criteria.name.as_deref());
    let uid = non_empty(criteria.uid.as_deref());
    let mytsid = non_empty(criteria.mytsid.as_deref());
    if ip.is_none() && name.is_none() && uid.is_none() && mytsid.is_none() {
        return Err(Error::Teamspeak(
            "finding a ban needs an ip, a name, a uid or a mytsid".into(),
        ));
    }
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(v) = ip {
        params.push(("ip".into(), v.to_string()));
    }
    if let Some(v) = name {
        params.push(("name".into(), v.to_string()));
    }
    if let Some(v) = uid {
        params.push(("uid".into(), v.to_string()));
    }
    if let Some(v) = mytsid {
        params.push(("mytsid".into(), v.to_string()));
    }
    Ok(build_command_owned("banfind", &params))
}

/// Find matching ban rules by `ip` / `name` / `uid` / `mytsid` (`banfind`, TS6); at least one non-empty criterion is required, 1281 returns an empty list.
pub async fn find_bans(client: &Client, criteria: &BanCriteria) -> Result<Vec<BanEntry>, Error> {
    let cmd = build_find_bans_command(criteria)?;
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().map(parse_ban_entry).collect())
}

pub(crate) fn build_add_ban_command(ban: &BanAddOptions) -> Result<String, Error> {
    let ip = non_empty(ban.ip.as_deref());
    let name = non_empty(ban.name.as_deref());
    let uid = non_empty(ban.uid.as_deref());
    let mytsid = non_empty(ban.mytsid.as_deref());
    if ip.is_none() && name.is_none() && uid.is_none() && mytsid.is_none() {
        return Err(Error::Teamspeak(
            "a ban needs an ip, a name, a uid or a mytsid to match".into(),
        ));
    }
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(v) = ip {
        params.push(("ip".into(), v.to_string()));
    }
    if let Some(v) = name {
        params.push(("name".into(), v.to_string()));
    }
    if let Some(v) = uid {
        params.push(("uid".into(), v.to_string()));
    }
    if let Some(v) = mytsid {
        params.push(("mytsid".into(), v.to_string()));
    }
    if let Some(v) = non_empty(ban.last_nickname.as_deref()) {
        params.push(("lastnickname".into(), v.to_string()));
    }
    if let Some(v) = non_empty(ban.reason.as_deref()) {
        params.push(("banreason".into(), v.to_string()));
    }
    if let Some(ms) = ban.duration_ms
        && ms > 0
    {
        params.push(("time".into(), helpers::to_wire_seconds(ms).to_string()));
    }
    Ok(build_command_owned("banadd", &params))
}

/// Add a ban rule (`banadd`), requiring at least one of `ip` / `name` / `uid` / `mytsid`;
/// returns `Ok(Some(id))` when the server reports a `banid`, and `Ok(None)` when the voice protocol sends no reply (aligned with `teamspeak-js`).
pub async fn add_ban(client: &Client, ban: &BanAddOptions) -> Result<Option<u64>, Error> {
    let cmd = build_add_ban_command(ban)?;
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    Ok(parse_ban_ids(&rows).into_iter().next())
}

pub(crate) fn build_delete_ban_command(ban_id: u64) -> String {
    build_command_ordered("bandel", &[("banid", &ban_id.to_string())])
}

/// Delete one ban rule (`bandel`).
pub async fn delete_ban(client: &Client, ban_id: u64) -> Result<(), Error> {
    let cmd = build_delete_ban_command(ban_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Delete every ban rule on the server (`bandelall`).
pub async fn delete_all_bans(client: &Client) -> Result<(), Error> {
    client.exec_command("bandelall", CMD_TIMEOUT_MS).await
}

// ---- Complaints ------------------------------------------------------------

/// One complaint record against a client (`complainlist`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Complaint {
    pub target_database_id: u64,
    pub target_name: String,
    pub from_database_id: u64,
    pub from_name: String,
    pub message: String,
    pub created_at_ms: Option<i64>,
}

/// `list_complaints` filter options (`complainlist`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ComplaintListOptions {
    /// Only complaints against `tcldbid`; `None` or `Some(0)` lists all.
    pub target_client_db_id: Option<u64>,
}

pub(crate) fn parse_complaint(row: &HashMap<String, String>) -> Complaint {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    Complaint {
        target_database_id: helpers::parse_u64(get("tcldbid")),
        target_name: get("tname").to_string(),
        from_database_id: helpers::parse_u64(get("fcldbid")),
        from_name: get("fname").to_string(),
        message: get("message").to_string(),
        created_at_ms: crate::client::view::parse_timestamp_ms(get("timestamp")),
    }
}

pub(crate) fn build_list_complaints_command(options: ComplaintListOptions) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(target) = options.target_client_db_id
        && target > 0
    {
        params.push(("tcldbid".into(), target.to_string()));
    }
    build_command_owned("complainlist", &params)
}

/// List server complaint records (`complainlist`) with optional `target_client_db_id` filtering; 1281 returns an empty list.
pub async fn list_complaints(
    client: &Client,
    options: ComplaintListOptions,
) -> Result<Vec<Complaint>, Error> {
    let cmd = build_list_complaints_command(options);
    let rows = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_complaint).collect())
}

pub(crate) fn build_add_complaint_command(target_client_db_id: u64, message: &str) -> String {
    build_command_ordered(
        "complainadd",
        &[
            ("tcldbid", &target_client_db_id.to_string()),
            ("message", message),
        ],
    )
}

/// File a complaint against a client (`complainadd`).
pub async fn add_complaint(
    client: &Client,
    target_client_db_id: u64,
    message: &str,
) -> Result<(), Error> {
    let cmd = build_add_complaint_command(target_client_db_id, message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_complaint_command(
    target_client_db_id: u64,
    from_client_db_id: u64,
) -> String {
    build_command_ordered(
        "complaindel",
        &[
            ("tcldbid", &target_client_db_id.to_string()),
            ("fcldbid", &from_client_db_id.to_string()),
        ],
    )
}

/// Withdraw one complaint (`complaindel`).
pub async fn delete_complaint(
    client: &Client,
    target_client_db_id: u64,
    from_client_db_id: u64,
) -> Result<(), Error> {
    let cmd = build_delete_complaint_command(target_client_db_id, from_client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_all_complaints_command(target_client_db_id: u64) -> String {
    build_command_ordered(
        "complaindelall",
        &[("tcldbid", &target_client_db_id.to_string())],
    )
}

/// Clear every complaint against a client (`complaindelall`).
pub async fn delete_all_complaints(client: &Client, target_client_db_id: u64) -> Result<(), Error> {
    let cmd = build_delete_all_complaints_command(target_client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Offline messages ------------------------------------------------------

/// Offline mailbox entry (`messagelist` / `messageget`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct OfflineMessage {
    pub id: u64,
    pub uid: String,
    pub subject: String,
    /// Message body; usually empty in `messagelist`, full text in `get_message`.
    pub message: String,
    pub sent_at_ms: Option<i64>,
    pub is_read: bool,
}

/// Read/unread flag for an offline message (`messageupdateflag`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct MessageFlags {
    pub read: bool,
}

pub(crate) fn parse_offline_message(row: &HashMap<String, String>) -> OfflineMessage {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    OfflineMessage {
        id: helpers::parse_u64(get("msgid")),
        uid: get("cluid").to_string(),
        subject: get("subject").to_string(),
        message: get("message").to_string(),
        sent_at_ms: crate::client::view::parse_timestamp_ms(get("timestamp")),
        is_read: helpers::parse_i10(get("flag_read")) != 0,
    }
}

/// List message summaries in the current client's offline mailbox (`messagelist`); 1281 returns an empty list.
pub async fn list_messages(client: &Client) -> Result<Vec<OfflineMessage>, Error> {
    let rows = match client
        .exec_command_with_response("messagelist", QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_offline_message).collect())
}

pub(crate) fn build_get_message_command(message_id: u64) -> String {
    build_command_ordered("messageget", &[("msgid", &message_id.to_string())])
}

/// Read one offline message and its body (`messageget`).
pub async fn get_message(client: &Client, message_id: u64) -> Result<OfflineMessage, Error> {
    let cmd = build_get_message_command(message_id);
    let rows = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("messageget")))?;
    let mut msg = parse_offline_message(first);
    msg.id = message_id;
    Ok(msg)
}

pub(crate) fn build_send_offline_message_command(
    uid: &str,
    subject: &str,
    message: &str,
) -> String {
    build_command_ordered(
        "messageadd",
        &[("cluid", uid), ("subject", subject), ("message", message)],
    )
}

/// Deliver an offline message by recipient UID (`messageadd`).
pub async fn send_offline_message(
    client: &Client,
    uid: &str,
    subject: &str,
    message: &str,
) -> Result<(), Error> {
    let cmd = build_send_offline_message_command(uid, subject, message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_message_command(message_id: u64) -> String {
    build_command_ordered("messagedel", &[("msgid", &message_id.to_string())])
}

/// Delete one offline message (`messagedel`).
pub async fn delete_message(client: &Client, message_id: u64) -> Result<(), Error> {
    let cmd = build_delete_message_command(message_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_update_message_flag_command(message_id: u64, flags: MessageFlags) -> String {
    build_command_ordered(
        "messageupdateflag",
        &[
            ("msgid", &message_id.to_string()),
            ("flag", if flags.read { "1" } else { "0" }),
        ],
    )
}

/// Update an offline message's read state (`messageupdateflag`).
pub async fn update_message_flag(
    client: &Client,
    message_id: u64,
    flags: MessageFlags,
) -> Result<(), Error> {
    let cmd = build_update_message_flag_command(message_id, flags);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Server log ------------------------------------------------------------

/// One page of server log (`logview`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct LogPage {
    pub lines: Vec<String>,
    pub last_position: u64,
    pub file_size: u64,
}

/// `view_log` arguments (`logview`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct LogViewOptions {
    /// Maximum lines to read (capped at 100); `None` or `Some(0)` omits `lines`.
    pub lines: Option<u32>,
    /// Whether to read backwards from `begin_pos` (newest first); defaults to `false`; `reverse=0|1` is always sent.
    pub reverse: bool,
    /// Whether to read the instance log instead of the virtual server log; defaults to `false`; `instance=0|1` is always sent.
    pub instance: bool,
    /// Start byte offset (`begin_pos`); omitted when `None`, letting the server decide.
    pub begin_pos: Option<u64>,
}

pub(crate) fn build_view_log_command(options: LogViewOptions) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(lines) = options.lines
        && lines > 0
    {
        params.push(("lines".into(), lines.to_string()));
    }
    params.push((
        "reverse".into(),
        if options.reverse { "1" } else { "0" }.to_string(),
    ));
    params.push((
        "instance".into(),
        if options.instance { "1" } else { "0" }.to_string(),
    ));
    if let Some(begin_pos) = options.begin_pos {
        params.push(("begin_pos".into(), begin_pos.to_string()));
    }
    build_command_owned("logview", &params)
}

pub(crate) fn parse_log_page(rows: &[HashMap<String, String>]) -> Result<LogPage, Error> {
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("logview")))?;
    let mut lines: Vec<String> = rows.iter().filter_map(|r| r.get("l").cloned()).collect();
    if lines.is_empty()
        && let Some(joined) = first.get("log").filter(|s| !s.is_empty())
    {
        lines = joined.split('\n').map(str::to_string).collect();
    }
    Ok(LogPage {
        lines,
        last_position: helpers::parse_u64_num(
            first.get("last_pos").map(String::as_str).unwrap_or(""),
        ),
        file_size: helpers::parse_u64_num(first.get("file_size").map(String::as_str).unwrap_or("")),
    })
}

/// Read one page of the server log (`logview`); 1281 returns an empty [`LogPage`].
pub async fn view_log(client: &Client, options: LogViewOptions) -> Result<LogPage, Error> {
    let cmd = build_view_log_command(options);
    let rows = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(LogPage::default());
        }
        Err(err) => return Err(err),
    };
    parse_log_page(&rows)
}

pub(crate) fn build_add_log_command(level: LogLevel, message: &str) -> String {
    let lvl = (level as i32).to_string();
    build_command_ordered("logadd", &[("loglevel", lvl.as_str()), ("logmsg", message)])
}

/// Append a custom entry to the server log (`logadd`).
pub async fn add_log(client: &Client, level: LogLevel, message: &str) -> Result<(), Error> {
    let cmd = build_add_log_command(level, message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ban_client_and_ban_clients_encode_duration_reason_and_continue_on_error() {
        assert_eq!(
            build_ban_client_command(5, &BanClientOptions::default()),
            "banclient clid=5"
        );
        assert_eq!(
            build_ban_client_command(
                5,
                &BanClientOptions {
                    duration_ms: Some(200),
                    reason: Some(String::new()),
                }
            ),
            "banclient clid=5 time=1"
        );
        assert_eq!(
            build_ban_client_command(
                5,
                &BanClientOptions {
                    duration_ms: Some(0), // permanent omits time
                    reason: Some("bad actor".into()),
                }
            ),
            "banclient clid=5 banreason=bad\\sactor"
        );

        assert_eq!(
            build_ban_clients_command(&[], &BanClientsOptions::default()),
            None
        );
        assert_eq!(
            build_ban_clients_command(
                &[5, 6, 7],
                &BanClientsOptions {
                    duration_ms: Some(30_000),
                    reason: Some("x".into()),
                    continue_on_error: false,
                }
            )
            .as_deref(),
            Some("banclient time=30 banreason=x clid=5|clid=6|clid=7")
        );
        assert_eq!(
            build_ban_clients_command(
                &[5],
                &BanClientsOptions {
                    duration_ms: None,
                    reason: None,
                    continue_on_error: true,
                }
            )
            .as_deref(),
            Some("banclient -continueonerror clid=5")
        );
    }

    #[test]
    fn list_find_add_and_delete_ban_validation_and_encoding() {
        assert_eq!(
            build_list_bans_command(BanListOptions::default()),
            "banlist"
        );
        assert_eq!(
            build_list_bans_command(BanListOptions {
                start: Some(1),
                limit: Some(25),
            }),
            "banlist start=1 duration=25"
        );

        assert!(build_find_bans_command(&BanCriteria::default()).is_err());
        assert!(
            build_find_bans_command(&BanCriteria {
                ip: Some(String::new()),
                ..BanCriteria::default()
            })
            .is_err()
        );
        assert_eq!(
            build_find_bans_command(&BanCriteria {
                ip: Some("1.2.3.4".into()),
                name: Some(String::new()),
                ..BanCriteria::default()
            })
            .unwrap(),
            "banfind ip=1.2.3.4"
        );
        assert_eq!(
            build_find_bans_command(&BanCriteria {
                mytsid: Some("AAA=".into()),
                ..BanCriteria::default()
            })
            .unwrap(),
            "banfind mytsid=AAA="
        );

        assert!(build_add_ban_command(&BanAddOptions::default()).is_err());
        assert!(
            build_add_ban_command(&BanAddOptions {
                last_nickname: Some("ln".into()),
                reason: Some("spam".into()),
                ..BanAddOptions::default()
            })
            .is_err()
        );
        assert_eq!(
            build_add_ban_command(&BanAddOptions {
                name: Some("troll".into()),
                ip: Some(String::new()),
                uid: Some(String::new()),
                duration_ms: Some(60_000),
                ..BanAddOptions::default()
            })
            .unwrap(),
            "banadd name=troll time=60"
        );
        assert_eq!(
            build_add_ban_command(&BanAddOptions {
                uid: Some("zzz".into()),
                last_nickname: Some("ln".into()),
                ..BanAddOptions::default()
            })
            .unwrap(),
            "banadd uid=zzz lastnickname=ln"
        );
        assert_eq!(build_delete_ban_command(42), "bandel banid=42");
    }

    #[test]
    fn parse_ban_entry_and_ban_ids() {
        let row: HashMap<String, String> = [
            ("banid", "3"),
            ("ip", "1.2.3.4"),
            ("name", ""),
            ("uid", "abc="),
            ("mytsid", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="),
            ("lastnickname", "Spammer"),
            ("created", "1792225641"),
            ("duration", "60"),
            ("invokername", "serveradmin"),
            ("invokercldbid", "1"),
            ("invokeruid", "serveradmin"),
            ("reason", "spam"),
            ("enforcements", "2"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let entry = parse_ban_entry(&row);
        assert_eq!(
            entry,
            BanEntry {
                id: 3,
                ip: "1.2.3.4".into(),
                name: String::new(),
                uid: "abc=".into(),
                mytsid: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                last_nickname: "Spammer".into(),
                created_at_ms: Some(1_792_225_641_000),
                duration_ms: 60_000,
                invoker_database_id: 1,
                invoker_name: "serveradmin".into(),
                invoker_uid: "serveradmin".into(),
                reason: "spam".into(),
                enforcements: 2,
            }
        );

        assert_eq!(
            parse_ban_ids(&[
                HashMap::from([("banid".to_string(), "11".to_string())]),
                HashMap::from([("other".to_string(), "x".to_string())]),
                HashMap::from([("banid".to_string(), "12".to_string())]),
            ]),
            vec![11, 12]
        );
    }

    #[test]
    fn offline_messages_complaints_and_log_encoding_and_parsing() {
        // Offline messages
        assert_eq!(build_get_message_command(9), "messageget msgid=9");
        assert_eq!(
            build_send_offline_message_command("IsrCF7/88rjdAJVDF1E5cqlQRDY=", "hi", "hello there"),
            "messageadd cluid=IsrCF7\\/88rjdAJVDF1E5cqlQRDY= subject=hi message=hello\\sthere"
        );
        assert_eq!(build_delete_message_command(9), "messagedel msgid=9");
        assert_eq!(
            build_update_message_flag_command(3, MessageFlags { read: true }),
            "messageupdateflag msgid=3 flag=1"
        );
        assert_eq!(
            build_update_message_flag_command(3, MessageFlags { read: false }),
            "messageupdateflag msgid=3 flag=0"
        );

        let msg_row: HashMap<String, String> = [
            ("msgid", "12"),
            ("cluid", "sender="),
            ("subject", "Hello"),
            ("message", "Body text"),
            ("timestamp", "1700000000"),
            ("flag_read", "1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(
            parse_offline_message(&msg_row),
            OfflineMessage {
                id: 12,
                uid: "sender=".into(),
                subject: "Hello".into(),
                message: "Body text".into(),
                sent_at_ms: Some(1_700_000_000_000),
                is_read: true,
            }
        );

        // Complaints
        assert_eq!(
            build_list_complaints_command(ComplaintListOptions::default()),
            "complainlist"
        );
        assert_eq!(
            build_list_complaints_command(ComplaintListOptions {
                target_client_db_id: Some(0),
            }),
            "complainlist"
        );
        assert_eq!(
            build_list_complaints_command(ComplaintListOptions {
                target_client_db_id: Some(7),
            }),
            "complainlist tcldbid=7"
        );
        assert_eq!(
            build_add_complaint_command(7, "rude behavior"),
            "complainadd tcldbid=7 message=rude\\sbehavior"
        );
        assert_eq!(
            build_delete_complaint_command(7, 3),
            "complaindel tcldbid=7 fcldbid=3"
        );
        assert_eq!(
            build_delete_all_complaints_command(7),
            "complaindelall tcldbid=7"
        );

        let complain_row: HashMap<String, String> = [
            ("tcldbid", "7"),
            ("tname", "Target"),
            ("fcldbid", "3"),
            ("fname", "Reporter"),
            ("message", "spam"),
            ("timestamp", "1700001234"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(
            parse_complaint(&complain_row),
            Complaint {
                target_database_id: 7,
                target_name: "Target".into(),
                from_database_id: 3,
                from_name: "Reporter".into(),
                message: "spam".into(),
                created_at_ms: Some(1_700_001_234_000),
            }
        );

        // Server log
        assert_eq!(
            build_view_log_command(LogViewOptions::default()),
            "logview reverse=0 instance=0"
        );
        assert_eq!(
            build_view_log_command(LogViewOptions {
                lines: Some(0),
                reverse: false,
                instance: true,
                begin_pos: None,
            }),
            "logview reverse=0 instance=1"
        );
        assert_eq!(
            build_view_log_command(LogViewOptions {
                lines: Some(2),
                reverse: true,
                instance: false,
                begin_pos: Some(0),
            }),
            "logview lines=2 reverse=1 instance=0 begin_pos=0"
        );
        assert_eq!(
            build_add_log_command(LogLevel::Warning, "disk low"),
            "logadd loglevel=2 logmsg=disk\\slow"
        );

        let page = parse_log_page(&[
            HashMap::from([
                ("last_pos".to_string(), "14982".to_string()),
                ("file_size".to_string(), "15302".to_string()),
                ("l".to_string(), "first".to_string()),
            ]),
            HashMap::from([("l".to_string(), "second".to_string())]),
        ])
        .unwrap();
        assert_eq!(
            page,
            LogPage {
                lines: vec!["first".into(), "second".into()],
                last_position: 14_982,
                file_size: 15_302,
            }
        );

        // Fallback for `log` newline-joined field and empty row error.
        let fallback_page = parse_log_page(&[HashMap::from([
            ("last_pos".to_string(), "10".to_string()),
            ("file_size".to_string(), "20".to_string()),
            ("log".to_string(), "a\nb".to_string()),
        ])])
        .unwrap();
        assert_eq!(fallback_page.lines, vec!["a", "b"]);
        assert!(parse_log_page(&[]).is_err());
    }
}
