//! Ban & moderation APIs — mirrors `teamspeak-js/src/core/api/moderation.ts`.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::{build_command_ordered, build_command_owned, build_command_rows};
use crate::helpers;
use crate::types::{
    BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria, BanEntry, BanListOptions,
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
        created_at_ms: crate::view::parse_timestamp_ms(get("created")),
        duration_ms: crate::view::parse_duration_secs_ms(get("duration")),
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

/// 封禁单个在线客户端（`banclient`），返回服务端报告的全部 `banid`（语音协议下通常为空列表）。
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

/// 批量封禁多个在线客户端（`banclient`）；空列表不发包直接返回空列表。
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

/// 列出服务器封禁条目（`banlist`），支持分页参数 `start` / `limit`；空结果（1281）返回空列表。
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

/// 按 `ip` / `name` / `uid` / `mytsid` 检索命中的封禁规则（`banfind`，TS6）；至少提供一个非空条件，1281 返回空列表。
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

/// 添加一条封禁规则（`banadd`），校验至少提供 `ip` / `name` / `uid` / `mytsid` 之一；
/// 服务端回报 `banid` 时返回 `Ok(Some(id))`，语音协议无回包时返回 `Ok(None)`（对齐 `teamspeak-js`）。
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

/// 删除单条封禁规则（`bandel`）。
pub async fn delete_ban(client: &Client, ban_id: u64) -> Result<(), Error> {
    let cmd = build_delete_ban_command(ban_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// 删除服务器上全部封禁规则（`bandelall`）。
pub async fn delete_all_bans(client: &Client) -> Result<(), Error> {
    client.exec_command("bandelall", CMD_TIMEOUT_MS).await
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
}
