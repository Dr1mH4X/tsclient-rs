//! Ban, complaint, offline/text message, and server log APIs
//! — mirrors `teamspeak-js/src/core/api/moderation.ts`.

use std::collections::HashMap;

use super::send_list;
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, NoDataError};
use crate::core::helpers;
use crate::core::types::{
    BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria, BanEntry, BanListOptions,
    LogLevel, TextMessageTarget,
};

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}

fn with_ban_time_and_reason(
    mut req: CommandRequest,
    duration_ms: Option<u64>,
    reason: Option<&str>,
) -> CommandRequest {
    if let Some(ms) = duration_ms
        && ms > 0
    {
        req = req.param("time", helpers::to_wire_seconds(ms));
    }
    if let Some(r) = non_empty(reason) {
        req = req.param("banreason", r);
    }
    req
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
        enforcements: helpers::parse_js_u64_num(get("enforcements")),
    }
}

// ---- Bans ------------------------------------------------------------------

/// Ban one online client (`banclient`); returns every `banid` the server reports (usually empty on the voice protocol).
pub async fn ban_client<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: &BanClientOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<u64>, Error> {
    let req = with_ban_time_and_reason(
        CommandRequest::named(CommandName::BanClient).param("clid", clid),
        options.duration_ms,
        options.reason.as_deref(),
    );
    let rows = client.send(req, cmd_options.cloned()).await?;
    Ok(parse_ban_ids(&rows))
}

/// Ban several online clients (`banclient`); an empty list returns an empty list without sending.
pub async fn ban_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    client_ids: &[i32],
    options: &BanClientsOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<u64>, Error> {
    if client_ids.is_empty() {
        return Ok(Vec::new());
    }
    let req = with_ban_time_and_reason(
        CommandRequest::named(CommandName::BanClient)
            .flag("-continueonerror", options.continue_on_error),
        options.duration_ms,
        options.reason.as_deref(),
    )
    .with_rows(
        client_ids
            .iter()
            .map(|&clid| vec![("clid".into(), ParamValue::from(clid))])
            .collect(),
    );
    let rows = client.send(req, cmd_options.cloned()).await?;
    Ok(parse_ban_ids(&rows))
}

/// List server ban entries (`banlist`) with paging via `start` / `limit`; an empty result (1281) returns an empty list.
pub async fn list_bans<C: CommandExecutor + ?Sized>(
    client: &C,
    options: BanListOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<BanEntry>, Error> {
    let mut req = CommandRequest::named(CommandName::BanList);
    if let Some(start) = options.start {
        req = req.param("start", start);
    }
    if let Some(limit) = options.limit {
        req = req.param("duration", limit);
    }
    let data = send_list(client, req, cmd_options.cloned()).await?;
    Ok(data.iter().map(parse_ban_entry).collect())
}

/// Find matching ban rules by `ip` / `name` / `uid` / `mytsid` (`banfind`, TS6); at least one non-empty criterion is required, 1281 returns an empty list.
pub async fn find_bans<C: CommandExecutor + ?Sized>(
    client: &C,
    criteria: &BanCriteria,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<BanEntry>, Error> {
    let ip = non_empty(criteria.ip.as_deref());
    let name = non_empty(criteria.name.as_deref());
    let uid = non_empty(criteria.uid.as_deref());
    let mytsid = non_empty(criteria.mytsid.as_deref());
    if ip.is_none() && name.is_none() && uid.is_none() && mytsid.is_none() {
        return Err(Error::Teamspeak(
            "finding a ban needs an ip, a name, a uid or a mytsid".into(),
        ));
    }
    let mut req = CommandRequest::named(CommandName::BanFind);
    if let Some(v) = ip {
        req = req.param("ip", v);
    }
    if let Some(v) = name {
        req = req.param("name", v);
    }
    if let Some(v) = uid {
        req = req.param("uid", v);
    }
    if let Some(v) = mytsid {
        req = req.param("mytsid", v);
    }
    let data = send_list(client, req, cmd_options.cloned()).await?;
    Ok(data.iter().map(parse_ban_entry).collect())
}

/// Add a ban rule (`banadd`), requiring at least one of `ip` / `name` / `uid` / `mytsid`.
///
/// Inspects `rows[0].get("banid")` strictly (aligned with `teamspeak-js`): returns `Ok(None)`
/// when the first row is absent or lacks `banid`, and `Ok(Some(parse_u64(raw)))` when present.
pub async fn add_ban<C: CommandExecutor + ?Sized>(
    client: &C,
    ban: &BanAddOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Option<u64>, Error> {
    let ip = non_empty(ban.ip.as_deref());
    let name = non_empty(ban.name.as_deref());
    let uid = non_empty(ban.uid.as_deref());
    let mytsid = non_empty(ban.mytsid.as_deref());
    if ip.is_none() && name.is_none() && uid.is_none() && mytsid.is_none() {
        return Err(Error::Teamspeak(
            "a ban needs an ip, a name, a uid or a mytsid to match".into(),
        ));
    }
    let mut req = CommandRequest::named(CommandName::BanAdd);
    if let Some(v) = ip {
        req = req.param("ip", v);
    }
    if let Some(v) = name {
        req = req.param("name", v);
    }
    if let Some(v) = uid {
        req = req.param("uid", v);
    }
    if let Some(v) = mytsid {
        req = req.param("mytsid", v);
    }
    if let Some(v) = non_empty(ban.last_nickname.as_deref()) {
        req = req.param("lastnickname", v);
    }
    if let Some(v) = non_empty(ban.reason.as_deref()) {
        req = req.param("banreason", v);
    }
    if let Some(ms) = ban.duration_ms
        && ms > 0
    {
        req = req.param("time", helpers::to_wire_seconds(ms));
    }
    let rows = client.send(req, cmd_options.cloned()).await?;
    Ok(rows
        .first()
        .and_then(|row| row.get("banid"))
        .map(|raw| helpers::parse_u64(raw)))
}

/// Delete one ban rule (`bandel`).
pub async fn delete_ban<C: CommandExecutor + ?Sized>(
    client: &C,
    ban_id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::BanDel).param("banid", ban_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Delete every ban rule on the server (`bandelall`).
pub async fn delete_all_bans<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::BanDelAll);
    client.send(req, options.cloned()).await?;
    Ok(())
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

/// List server complaint records (`complainlist`) with optional `target_client_db_id` filtering; 1281 returns an empty list.
pub async fn list_complaints<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ComplaintListOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<Complaint>, Error> {
    let mut req = CommandRequest::named(CommandName::ComplainList);
    if let Some(target) = options.target_client_db_id
        && target > 0
    {
        req = req.param("tcldbid", target);
    }
    let rows = send_list(client, req, cmd_options.cloned()).await?;
    Ok(rows.iter().map(parse_complaint).collect())
}

/// File a complaint against a client (`complainadd`).
pub async fn add_complaint<C: CommandExecutor + ?Sized>(
    client: &C,
    target_client_db_id: u64,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ComplainAdd)
        .param("tcldbid", target_client_db_id)
        .param("message", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Withdraw one complaint (`complaindel`).
pub async fn delete_complaint<C: CommandExecutor + ?Sized>(
    client: &C,
    target_client_db_id: u64,
    from_client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ComplainDel)
        .param("tcldbid", target_client_db_id)
        .param("fcldbid", from_client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Clear every complaint against a client (`complaindelall`).
pub async fn delete_all_complaints<C: CommandExecutor + ?Sized>(
    client: &C,
    target_client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req =
        CommandRequest::named(CommandName::ComplainDelAll).param("tcldbid", target_client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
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
        is_read: helpers::parse_js_bool(get("flag_read")),
    }
}

/// List message summaries in the current client's offline mailbox (`messagelist`); 1281 returns an empty list.
pub async fn list_messages<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<OfflineMessage>, Error> {
    let req = CommandRequest::named(CommandName::MessageList);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_offline_message).collect())
}

/// Read one offline message and its body (`messageget`).
pub async fn get_message<C: CommandExecutor + ?Sized>(
    client: &C,
    message_id: u64,
    options: Option<&CommandOptions>,
) -> Result<OfflineMessage, Error> {
    let req = CommandRequest::named(CommandName::MessageGet).param("msgid", message_id);
    let rows = client.send(req, options.cloned()).await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("messageget")))?;
    let mut msg = parse_offline_message(first);
    msg.id = message_id;
    Ok(msg)
}

/// Deliver an offline message by recipient UID (`messageadd`).
pub async fn send_offline_message<C: CommandExecutor + ?Sized>(
    client: &C,
    uid: &str,
    subject: &str,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::MessageAdd)
        .param("cluid", uid)
        .param("subject", subject)
        .param("message", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Delete one offline message (`messagedel`).
pub async fn delete_message<C: CommandExecutor + ?Sized>(
    client: &C,
    message_id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::MessageDel).param("msgid", message_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Update an offline message's read state (`messageupdateflag`).
pub async fn update_message_flag<C: CommandExecutor + ?Sized>(
    client: &C,
    message_id: u64,
    flags: MessageFlags,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::MessageUpdateFlag)
        .param("msgid", message_id)
        .param("flag", flags.read);
    client.send(req, options.cloned()).await?;
    Ok(())
}

// ---- Text messages ---------------------------------------------------------

/// Send a private text message (`sendtextmessage targetmode=1 target=<clid> msg=...`).
pub async fn send_private_message<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::SendTextMessage)
        .param("targetmode", TextMessageTarget::Client as i32)
        .param("target", clid)
        .param("msg", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Send a channel text message (`sendtextmessage targetmode=2 msg=...`, no `target`).
pub async fn send_channel_message<C: CommandExecutor + ?Sized>(
    client: &C,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::SendTextMessage)
        .param("targetmode", TextMessageTarget::Channel as i32)
        .param("msg", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Send a server-wide text message (`sendtextmessage targetmode=3 msg=...`, no `target`).
pub async fn send_server_message<C: CommandExecutor + ?Sized>(
    client: &C,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::SendTextMessage)
        .param("targetmode", TextMessageTarget::Server as i32)
        .param("msg", message);
    client.send(req, options.cloned()).await?;
    Ok(())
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

pub(crate) fn parse_log_page(rows: &[HashMap<String, String>]) -> Result<LogPage, Error> {
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("logview")))?;
    let mut lines: Vec<String> = rows.iter().filter_map(|r| r.get("l").cloned()).collect();
    if lines.is_empty()
        && let Some(joined) = first.get("log").filter(|s| !s.is_empty())
    {
        lines = joined.split('\n').map(str::to_string).collect();
    }
    Ok(LogPage {
        lines,
        last_position: helpers::parse_js_u64_num(
            first.get("last_pos").map(String::as_str).unwrap_or(""),
        ),
        file_size: helpers::parse_js_u64_num(
            first.get("file_size").map(String::as_str).unwrap_or(""),
        ),
    })
}

/// Read one page of the server log (`logview`). Server errors (including `1281`) propagate directly.
pub async fn view_log<C: CommandExecutor + ?Sized>(
    client: &C,
    options: LogViewOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<LogPage, Error> {
    let mut req = CommandRequest::named(CommandName::LogView);
    if let Some(lines) = options.lines
        && lines > 0
    {
        req = req.param("lines", lines);
    }
    req = req
        .param("reverse", options.reverse)
        .param("instance", options.instance);
    if let Some(begin_pos) = options.begin_pos {
        req = req.param("begin_pos", begin_pos);
    }
    let rows = client.send(req, cmd_options.cloned()).await?;
    parse_log_page(&rows)
}

/// Append a custom entry to the server log (`logadd`).
pub async fn add_log<C: CommandExecutor + ?Sized>(
    client: &C,
    level: LogLevel,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::LogAdd)
        .param("loglevel", level as i32)
        .param("logmsg", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use crate::core::errors::ErrorCode;

    use super::*;
    use crate::core::command::encode_request;

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct RecordingExec {
        lines: Mutex<Vec<String>>,
        seen_options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<MockReply>>,
    }

    impl RecordingExec {
        fn new(responses: Vec<Result<Vec<HashMap<String, String>>, Error>>) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                seen_options: Mutex::new(Vec::new()),
                responses: Mutex::new(responses.into()),
            }
        }

        fn empty() -> Self {
            Self::new(Vec::new())
        }

        fn refusing(code: u32) -> Self {
            Self::new(vec![Err(Error::ServerError {
                code,
                server_message: "refused".into(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            })])
        }

        fn sent(&self) -> Vec<String> {
            self.lines.lock().unwrap().clone()
        }

        fn last_options(&self) -> Option<CommandOptions> {
            self.seen_options.lock().unwrap().last().cloned().flatten()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for RecordingExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, |s| s.to_string())?;
            self.lines.lock().unwrap().push(line);
            self.seen_options.lock().unwrap().push(options);
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn ban_client_and_ban_clients_encode_wire_and_parse_ids() {
        let exec = RecordingExec::new(vec![
            Ok(vec![
                row(&[("banid", "11")]),
                row(&[("other", "x")]),
                row(&[("banid", "12")]),
            ]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![row(&[("banid", "20")]), row(&[("banid", "")])]),
            Ok(Vec::new()),
        ]);

        let ids = ban_client(&exec, 5, &BanClientOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(ids, vec![11, 12]);

        let opts = CommandOptions {
            timeout_ms: Some(4321),
            ..CommandOptions::default()
        };
        ban_client(
            &exec,
            5,
            &BanClientOptions {
                duration_ms: Some(200),
                reason: Some(String::new()),
            },
            Some(&opts),
        )
        .await
        .unwrap();
        assert_eq!(exec.last_options().and_then(|o| o.timeout_ms), Some(4321));

        ban_client(
            &exec,
            5,
            &BanClientOptions {
                duration_ms: Some(0),
                reason: Some("bad actor".into()),
            },
            None,
        )
        .await
        .unwrap();

        // Empty client_ids sends nothing.
        assert!(
            ban_clients(&exec, &[], &BanClientsOptions::default(), None)
                .await
                .unwrap()
                .is_empty()
        );

        let batch_ids = ban_clients(
            &exec,
            &[5, 6, 7],
            &BanClientsOptions {
                duration_ms: Some(30_000),
                reason: Some("x".into()),
                continue_on_error: false,
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(batch_ids, vec![20]);

        ban_clients(
            &exec,
            &[5],
            &BanClientsOptions {
                duration_ms: None,
                reason: None,
                continue_on_error: true,
            },
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            exec.sent(),
            vec![
                "banclient clid=5",
                "banclient clid=5 time=1",
                "banclient clid=5 banreason=bad\\sactor",
                "banclient time=30 banreason=x clid=5|clid=6|clid=7",
                "banclient -continueonerror clid=5",
            ]
        );
    }

    #[tokio::test]
    async fn list_find_delete_bans_handle_empty_and_validation() {
        let ban_row = row(&[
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
        ]);

        let exec = RecordingExec::new(vec![
            Ok(vec![ban_row.clone()]),
            Ok(Vec::new()),
            Ok(vec![ban_row]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let bans = list_bans(
            &exec,
            BanListOptions {
                start: Some(1),
                limit: Some(25),
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            bans,
            vec![BanEntry {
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
            }]
        );

        list_bans(&exec, BanListOptions::default(), None)
            .await
            .unwrap();

        assert!(
            find_bans(&exec, &BanCriteria::default(), None)
                .await
                .is_err()
        );
        assert!(
            find_bans(
                &exec,
                &BanCriteria {
                    ip: Some(String::new()),
                    ..BanCriteria::default()
                },
                None,
            )
            .await
            .is_err()
        );

        let found = find_bans(
            &exec,
            &BanCriteria {
                ip: Some("1.2.3.4".into()),
                name: Some(String::new()),
                ..BanCriteria::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, 3);

        find_bans(
            &exec,
            &BanCriteria {
                mytsid: Some("AAA=".into()),
                ..BanCriteria::default()
            },
            None,
        )
        .await
        .unwrap();

        delete_ban(&exec, 42, None).await.unwrap();
        delete_all_bans(&exec, None).await.unwrap();

        assert_eq!(
            exec.sent(),
            vec![
                "banlist start=1 duration=25",
                "banlist",
                "banfind ip=1.2.3.4",
                "banfind mytsid=AAA=",
                "bandel banid=42",
                "bandelall",
            ]
        );

        // 1281 maps to empty list for list_bans and find_bans; other errors propagate.
        assert!(
            list_bans(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                BanListOptions::default(),
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(
            find_bans(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                &BanCriteria {
                    ip: Some("1.2.3.4".into()),
                    ..BanCriteria::default()
                },
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(
            list_bans(
                &RecordingExec::refusing(ErrorCode::PermissionsClientInsufficient.code()),
                BanListOptions::default(),
                None,
            )
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::PermissionsClientInsufficient)
        );
    }

    #[tokio::test]
    async fn add_ban_reads_rows_zero_strictly_matching_js() {
        let exec = RecordingExec::new(vec![
            // Row 0 has banid="42" -> Some(42)
            Ok(vec![row(&[("banid", "42")])]),
            // Row 0 has banid="" -> Some(0) (key present, matching JS big({ banid: "" }, "banid") === 0n)
            Ok(vec![row(&[("banid", "")])]),
            // Row 0 lacks banid even though row 1 has it -> None (never scans past rows[0])
            Ok(vec![row(&[("other", "1")]), row(&[("banid", "99")])]),
            // Empty rows (voice protocol) -> None
            Ok(Vec::new()),
        ]);

        assert!(
            add_ban(&exec, &BanAddOptions::default(), None)
                .await
                .is_err()
        );
        assert!(
            add_ban(
                &exec,
                &BanAddOptions {
                    last_nickname: Some("ln".into()),
                    reason: Some("spam".into()),
                    ..BanAddOptions::default()
                },
                None,
            )
            .await
            .is_err()
        );

        let id1 = add_ban(
            &exec,
            &BanAddOptions {
                name: Some("troll".into()),
                ip: Some(String::new()),
                uid: Some(String::new()),
                duration_ms: Some(60_000),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(id1, Some(42));

        let id2 = add_ban(
            &exec,
            &BanAddOptions {
                uid: Some("zzz".into()),
                last_nickname: Some("ln".into()),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(id2, Some(0));

        let id3 = add_ban(
            &exec,
            &BanAddOptions {
                ip: Some("1.2.3.4".into()),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(id3, None);

        let id4 = add_ban(
            &exec,
            &BanAddOptions {
                mytsid: Some("AAA=".into()),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(id4, None);

        assert_eq!(
            exec.sent(),
            vec![
                "banadd name=troll time=60",
                "banadd uid=zzz lastnickname=ln",
                "banadd ip=1.2.3.4",
                "banadd mytsid=AAA=",
            ]
        );
    }

    #[tokio::test]
    async fn complaints_offline_messages_and_text_messages_encode_and_parse() {
        let complain_row = row(&[
            ("tcldbid", "7"),
            ("tname", "Target"),
            ("fcldbid", "3"),
            ("fname", "Reporter"),
            ("message", "spam"),
            ("timestamp", "1700001234"),
        ]);
        let msg_row = row(&[
            ("msgid", "12"),
            ("cluid", "sender="),
            ("subject", "Hello"),
            ("message", "Body text"),
            ("timestamp", "1700000000"),
            ("flag_read", "0.5"),
        ]);

        let exec = RecordingExec::new(vec![
            Ok(vec![complain_row]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![msg_row.clone()]),
            Ok(vec![msg_row]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let comps = list_complaints(&exec, ComplaintListOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(
            comps,
            vec![Complaint {
                target_database_id: 7,
                target_name: "Target".into(),
                from_database_id: 3,
                from_name: "Reporter".into(),
                message: "spam".into(),
                created_at_ms: Some(1_700_001_234_000),
            }]
        );
        list_complaints(
            &exec,
            ComplaintListOptions {
                target_client_db_id: Some(0),
            },
            None,
        )
        .await
        .unwrap();
        list_complaints(
            &exec,
            ComplaintListOptions {
                target_client_db_id: Some(7),
            },
            None,
        )
        .await
        .unwrap();
        add_complaint(&exec, 7, "rude behavior", None)
            .await
            .unwrap();
        delete_complaint(&exec, 7, 3, None).await.unwrap();
        delete_all_complaints(&exec, 7, None).await.unwrap();

        let listed = list_messages(&exec, None).await.unwrap();
        assert_eq!(
            listed,
            vec![OfflineMessage {
                id: 12,
                uid: "sender=".into(),
                subject: "Hello".into(),
                message: "Body text".into(),
                sent_at_ms: Some(1_700_000_000_000),
                is_read: true,
            }]
        );
        // get_message overrides id with the requested message_id.
        let got = get_message(&exec, 9, None).await.unwrap();
        assert_eq!(got.id, 9);
        assert_eq!(got.message, "Body text");

        send_offline_message(
            &exec,
            "IsrCF7/88rjdAJVDF1E5cqlQRDY=",
            "hi",
            "hello there",
            None,
        )
        .await
        .unwrap();
        delete_message(&exec, 9, None).await.unwrap();
        update_message_flag(&exec, 3, MessageFlags { read: true }, None)
            .await
            .unwrap();
        update_message_flag(&exec, 3, MessageFlags { read: false }, None)
            .await
            .unwrap();

        send_private_message(&exec, 7, "hi there", None)
            .await
            .unwrap();
        send_channel_message(&exec, "hello room", None)
            .await
            .unwrap();
        send_server_message(&exec, "hello all", None).await.unwrap();

        assert_eq!(
            exec.sent(),
            vec![
                "complainlist",
                "complainlist",
                "complainlist tcldbid=7",
                "complainadd tcldbid=7 message=rude\\sbehavior",
                "complaindel tcldbid=7 fcldbid=3",
                "complaindelall tcldbid=7",
                "messagelist",
                "messageget msgid=9",
                "messageadd cluid=IsrCF7\\/88rjdAJVDF1E5cqlQRDY= subject=hi message=hello\\sthere",
                "messagedel msgid=9",
                "messageupdateflag msgid=3 flag=1",
                "messageupdateflag msgid=3 flag=0",
                "sendtextmessage targetmode=1 target=7 msg=hi\\sthere",
                "sendtextmessage targetmode=2 msg=hello\\sroom",
                "sendtextmessage targetmode=3 msg=hello\\sall",
            ]
        );

        // 1281 maps to empty list for list_complaints and list_messages.
        assert!(
            list_complaints(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                ComplaintListOptions::default(),
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(
            list_messages(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        // get_message with empty rows returns NoDataError.
        assert!(matches!(
            get_message(&RecordingExec::empty(), 9, None).await,
            Err(Error::NoData(_))
        ));
    }

    #[tokio::test]
    async fn view_log_rethrows_1281_and_parses_rows_and_add_log() {
        let exec = RecordingExec::new(vec![
            Ok(vec![
                row(&[
                    ("last_pos", "14982"),
                    ("file_size", "15302"),
                    ("l", "first"),
                ]),
                row(&[("l", "second")]),
            ]),
            Ok(vec![row(&[
                ("last_pos", "10"),
                ("file_size", "20"),
                ("log", "a\nb"),
            ])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let page = view_log(&exec, LogViewOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(
            page,
            LogPage {
                lines: vec!["first".into(), "second".into()],
                last_position: 14_982,
                file_size: 15_302,
            }
        );

        let fallback = view_log(
            &exec,
            LogViewOptions {
                lines: Some(0),
                reverse: false,
                instance: true,
                begin_pos: None,
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(fallback.lines, vec!["a", "b"]);

        assert!(matches!(
            view_log(
                &exec,
                LogViewOptions {
                    lines: Some(2),
                    reverse: true,
                    instance: false,
                    begin_pos: Some(0),
                },
                None,
            )
            .await,
            Err(Error::NoData(_))
        ));

        add_log(&exec, LogLevel::Warning, "disk low", None)
            .await
            .unwrap();

        assert_eq!(
            exec.sent(),
            vec![
                "logview reverse=0 instance=0",
                "logview reverse=0 instance=1",
                "logview lines=2 reverse=1 instance=0 begin_pos=0",
                "logadd loglevel=2 logmsg=disk\\slow",
            ]
        );

        // view_log MUST NOT swallow ErrorCode::DatabaseEmptyResult (1281).
        let err = view_log(
            &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
            LogViewOptions::default(),
            None,
        )
        .await
        .unwrap_err();
        assert!(err.is_server_error_code(ErrorCode::DatabaseEmptyResult));
    }
}
