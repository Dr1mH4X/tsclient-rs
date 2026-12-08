//! Client query, move, poke, update, kick, and ban APIs.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::build_command_ordered;
use crate::helpers;
use crate::types::{
    ClientFindOptions, ClientInfo, ClientListOptions, ClientMatch, ClientUidInfo, KickReason,
};
use crate::view::parse_client;

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

pub(crate) fn build_client_move_command(clid: i32, channel_id: u64, password: &str) -> String {
    let clid_str = clid.to_string();
    let cid_str = channel_id.to_string();
    let hashed = helpers::hash_password(password);
    let mut params = vec![("clid", clid_str.as_str()), ("cid", cid_str.as_str())];
    if !hashed.is_empty() {
        params.push(("cpw", hashed.as_str()));
    }
    build_command_ordered("clientmove", &params)
}

/// Move a client to a different channel.
pub async fn client_move(
    client: &Client,
    clid: i32,
    channel_id: u64,
    password: &str,
) -> Result<(), Error> {
    let cmd = build_client_move_command(clid, channel_id, password);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Send a poke message to a client.
pub async fn poke(client: &Client, clid: i32, message: &str) -> Result<(), Error> {
    let cmd = build_command_ordered(
        "clientpoke",
        &[("clid", &clid.to_string()), ("msg", message)],
    );
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Fetch raw clientinfo for a given clid.
pub async fn get_client_info(client: &Client, clid: i32) -> Result<HashMap<String, String>, Error> {
    let data = client
        .exec_command_with_response(&format!("clientinfo clid={clid}"), QUERY_TIMEOUT_MS)
        .await?;
    data.into_iter()
        .next()
        .ok_or_else(|| Error::Teamspeak(format!("no data returned for client {clid}")))
}

pub(crate) fn build_list_clients_command(options: ClientListOptions) -> String {
    let mut parts: Vec<&str> = vec!["clientlist"];
    if options.uid {
        parts.push("-uid");
    }
    if options.away {
        parts.push("-away");
    }
    if options.voice {
        parts.push("-voice");
    }
    if options.groups {
        parts.push("-groups");
    }
    if options.times {
        parts.push("-times");
    }
    if options.info {
        parts.push("-info");
    }
    if options.country {
        parts.push("-country");
    }
    if options.ip {
        parts.push("-ip");
    }
    if options.badges {
        parts.push("-badges");
    }
    if options.icon {
        parts.push("-icon");
    }
    parts.join(" ")
}

/// 列出当前在线客户端，按 [`ClientListOptions`] 控制服务端附加字段，共用 `view::parse_client` 解析。
pub async fn list_clients(
    client: &Client,
    options: ClientListOptions,
) -> Result<Vec<ClientInfo>, Error> {
    let cmd = build_list_clients_command(options);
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
    Ok(data.iter().filter_map(parse_client).collect())
}

pub(crate) fn build_find_clients_command(pattern: &str, options: ClientFindOptions) -> String {
    let mut cmd = build_command_ordered("clientfind", &[("pattern", pattern)]);
    if options.channel_id {
        cmd.push_str(" -cid");
    }
    if options.channel_uid {
        cmd.push_str(" -chuid");
    }
    cmd
}

/// 按昵称子串模糊查询在线客户端（`clientfind`）；无匹配（512 / 1281）返回空列表。
pub async fn find_clients(
    client: &Client,
    pattern: &str,
    options: ClientFindOptions,
) -> Result<Vec<ClientMatch>, Error> {
    let cmd = build_find_clients_command(pattern, options);
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err)
            if err.is_server_error_code(ErrorCode::ClientInvalidID)
                || err.is_server_error_code(ErrorCode::DatabaseEmptyResult) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data
        .into_iter()
        .map(|row| ClientMatch {
            id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
            nickname: row.get("client_nickname").cloned().unwrap_or_default(),
            channel_id: row.get("cid").map(|v| helpers::parse_u64(v)),
            channel_uid: row.get("chuid").cloned(),
        })
        .collect())
}

/// 按 `clid` 跨频道点查在线客户端的 UID、昵称与 myTeamSpeak ID（`clientgetuidfromclid`）。
pub async fn get_client_uid_info_by_id(client: &Client, clid: i32) -> Result<ClientUidInfo, Error> {
    let clid_str = clid.to_string();
    let cmd = build_command_ordered("clientgetuidfromclid", &[("clid", clid_str.as_str())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .find(|row| row.get("cluid").is_some_and(|uid| !uid.is_empty()))
        .ok_or_else(|| {
            Error::Teamspeak(format!("no data returned for clientgetuidfromclid {clid}"))
        })?;
    Ok(ClientUidInfo {
        client_id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
        uid: row.get("cluid").cloned().unwrap_or_default(),
        nickname: row.get("nickname").cloned().unwrap_or_default(),
        mytsid: row.get("mytsid").cloned().unwrap_or_default(),
    })
}

/// 按 `uid` 跨频道查询该身份当前所有在线会话的 `clid` 与昵称（`clientgetids`）。
pub async fn get_client_ids(client: &Client, uid: &str) -> Result<Vec<ClientMatch>, Error> {
    let cmd = build_command_ordered("clientgetids", &[("cluid", uid)]);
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
    Ok(data
        .into_iter()
        .map(|row| ClientMatch {
            id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
            nickname: row.get("name").cloned().unwrap_or_default(),
            channel_id: None,
            channel_uid: None,
        })
        .collect())
}

/// Kick a client from the server.
///
/// `reason` controls whether the kick removes from channel (`KickReason::Channel`)
/// or from the entire server (`KickReason::Server`).
pub async fn client_kick(
    client: &Client,
    clid: i32,
    reason: KickReason,
    reasonmsg: &str,
) -> Result<(), Error> {
    let reasonid: i32 = reason.into();
    let cmd = build_command_ordered(
        "clientkick",
        &[
            ("clid", &clid.to_string()),
            ("reasonid", &reasonid.to_string()),
            ("reasonmsg", reasonmsg),
        ],
    );
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Ban a client with a given duration (seconds) and reason.
pub async fn ban_client(
    client: &Client,
    clid: i32,
    time: u64,
    banreason: &str,
) -> Result<(), Error> {
    let cmd = build_command_ordered(
        "banclient",
        &[
            ("clid", &clid.to_string()),
            ("time", &time.to_string()),
            ("banreason", banreason),
        ],
    );
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Update client properties via `clientupdate`.
///
/// Example: `client_update(client, &[("client_description", "hello world")]).await`
pub async fn client_update(client: &Client, params: &[(&str, &str)]) -> Result<(), Error> {
    let cmd = build_command_ordered("clientupdate", params);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_list_and_find_command_builders_format_flags() {
        assert_eq!(
            build_list_clients_command(ClientListOptions::default()),
            "clientlist -uid"
        );
        assert_eq!(
            build_list_clients_command(ClientListOptions {
                uid: true,
                away: true,
                voice: true,
                groups: true,
                times: true,
                info: true,
                country: true,
                ip: true,
                badges: true,
                icon: true,
            }),
            "clientlist -uid -away -voice -groups -times -info -country -ip -badges -icon"
        );
        assert_eq!(
            build_list_clients_command(ClientListOptions {
                uid: false,
                ..ClientListOptions::default()
            }),
            "clientlist"
        );
        assert_eq!(
            build_find_clients_command("Bob Ross", ClientFindOptions::default()),
            "clientfind pattern=Bob\\sRoss"
        );
        assert_eq!(
            build_find_clients_command(
                "Bob",
                ClientFindOptions {
                    channel_id: true,
                    channel_uid: true,
                }
            ),
            "clientfind pattern=Bob -cid -chuid"
        );
    }

    #[test]
    fn client_move_omits_empty_cpw_and_hashes_non_empty_password() {
        assert_eq!(
            build_client_move_command(7, 42, ""),
            "clientmove clid=7 cid=42"
        );

        // SHA-1("secret") base64 is "5en6G6MezRroT3XKqkdPOmY/BfQ="; '/' escapes as '\/'.
        let cmd = build_client_move_command(7, 42, "secret");
        assert_eq!(
            cmd,
            "clientmove clid=7 cid=42 cpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );
        let parsed = crate::command::parse_command(&cmd).expect("valid command");
        assert_eq!(
            parsed.params.get("cpw").map(String::as_str),
            Some("5en6G6MezRroT3XKqkdPOmY/BfQ=")
        );
    }
}
