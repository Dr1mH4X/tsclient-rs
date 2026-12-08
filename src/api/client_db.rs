//! Offline client database & custom client properties APIs —
//! mirrors `teamspeak-js/src/core/api/clients.ts`.

use std::collections::{HashMap, VecDeque};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::{build_command_ordered, build_command_owned};
use crate::helpers;

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

/// `iterate_client_database` 默认每页请求条数（对齐 `teamspeak-js` `DEFAULT_PAGE_SIZE = 100`）。
pub const DEFAULT_CLIENT_DB_PAGE_SIZE: u64 = 100;

// ---- Client database types -------------------------------------------------

/// 离线客户端持久化数据库记录（`clientdblist` / `clientdbinfo`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabaseEntry {
    pub database_id: u64,
    pub uid: String,
    pub nickname: String,
    pub created_at_ms: Option<i64>,
    pub last_connected_at_ms: Option<i64>,
    pub total_connections: u64,
    pub description: String,
    pub last_ip: String,
    /// Query 登录名（`client_login_name`），仅 `clientdblist` 行携带。
    pub login_name: Option<String>,
    /// 头像 MD5（`client_flag_avatar`），仅 `clientdbinfo` 携带。
    pub avatar_hash: Option<String>,
    /// 累计上传字节（`client_total_bytes_uploaded`），仅 `clientdbinfo` 携带。
    pub total_bytes_uploaded: Option<u64>,
    /// 累计下载字节（`client_total_bytes_downloaded`），仅 `clientdbinfo` 携带。
    pub total_bytes_downloaded: Option<u64>,
    /// 本月上传字节（`client_month_bytes_uploaded`），仅 `clientdbinfo` 携带。
    pub month_bytes_uploaded: Option<u64>,
    /// 本月下载字节（`client_month_bytes_downloaded`），仅 `clientdbinfo` 携带。
    pub month_bytes_downloaded: Option<u64>,
    /// 当 `clientdblist` 请求 `-count` 时服务端汇报的总记录数（`count`）。
    pub total_count: Option<u64>,
}

/// `list_client_database` 分页参数（`clientdblist`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabasePageOptions {
    /// 起始偏移量（`start`）。
    pub start: Option<u64>,
    /// 单页最大条数（`duration`）。
    pub limit: Option<u64>,
    /// 是否请求总记录数（`-count`）。
    pub count: bool,
}

/// 分页遍历配置（对齐 `teamspeak-js` `PagingOptions`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PagingOptions {
    /// 每页请求的记录条数（`duration`），默认 `100`，必须 `>= 1`。
    pub page_size: u64,
}

impl Default for PagingOptions {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_CLIENT_DB_PAGE_SIZE,
        }
    }
}

/// 离线客户端数据库可编辑属性（`clientdbedit`）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabaseEditOptions {
    /// 客户端描述（`client_description`）；`Some("")` 表示清空，`None` 表示不发送。
    pub description: Option<String>,
}

/// 单条客户端自定义属性（`custominfo` / `customset` / `tokencustomset`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct CustomProperty {
    pub ident: String,
    pub value: String,
}

/// `customsearch` 命中的客户端自定义属性条目。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct CustomPropertyMatch {
    pub database_id: u64,
    pub ident: String,
    pub value: String,
}

// ---- Parsing & command builders --------------------------------------------

pub(crate) fn parse_database_entry(row: &HashMap<String, String>) -> ClientDatabaseEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let opt_u64 = |k: &str| row.get(k).map(|s| helpers::parse_u64_num(s));
    ClientDatabaseEntry {
        database_id: helpers::parse_u64(get("cldbid")),
        uid: get("client_unique_identifier").to_string(),
        nickname: get("client_nickname").to_string(),
        created_at_ms: crate::view::parse_timestamp_ms(get("client_created")),
        last_connected_at_ms: crate::view::parse_timestamp_ms(get("client_lastconnected")),
        total_connections: helpers::parse_u64_num(get("client_totalconnections")),
        description: get("client_description").to_string(),
        last_ip: get("client_lastip").to_string(),
        login_name: row.get("client_login_name").cloned(),
        avatar_hash: row.get("client_flag_avatar").cloned(),
        total_bytes_uploaded: opt_u64("client_total_bytes_uploaded"),
        total_bytes_downloaded: opt_u64("client_total_bytes_downloaded"),
        month_bytes_uploaded: opt_u64("client_month_bytes_uploaded"),
        month_bytes_downloaded: opt_u64("client_month_bytes_downloaded"),
        total_count: opt_u64("count"),
    }
}

pub(crate) fn build_list_client_database_command(options: ClientDatabasePageOptions) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(start) = options.start {
        params.push(("start".into(), start.to_string()));
    }
    if let Some(limit) = options.limit {
        params.push(("duration".into(), limit.to_string()));
    }
    if options.count {
        params.push(("-count".into(), String::new()));
    }
    build_command_owned("clientdblist", &params)
}

/// 读取一页离线客户端数据库记录（`clientdblist`）；1281 返回空列表。
pub async fn list_client_database(
    client: &Client,
    options: ClientDatabasePageOptions,
) -> Result<Vec<ClientDatabaseEntry>, Error> {
    let cmd = build_list_client_database_command(options);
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
    Ok(rows.iter().map(parse_database_entry).collect())
}

/// 离线客户端数据库按页懒加载迭代器，严格对齐上游 `iterateClientDatabase` / `pages()` 终止条件：
/// - 服务端返回 1281（空结果）或空页时结束；
/// - 服务端返回比之前更短的页时结束（首短页不直接终止，兼容服务端上限截断）；
/// - 下一页首条 `database_id` 不大于上一页末条时结束，防止忽略 `start` 的服务端死循环。
pub struct ClientDatabasePager<'a> {
    client: &'a Client,
    page_size: u64,
    start: u64,
    full_page: usize,
    last_db_id: Option<u64>,
    done: bool,
    buffered: VecDeque<ClientDatabaseEntry>,
}

impl<'a> ClientDatabasePager<'a> {
    pub(crate) fn new(client: &'a Client, options: PagingOptions) -> Result<Self, Error> {
        if options.page_size == 0 {
            return Err(Error::Teamspeak(
                "a page size must be a positive integer".into(),
            ));
        }
        Ok(Self {
            client,
            page_size: options.page_size,
            start: 0,
            full_page: 0,
            last_db_id: None,
            done: false,
            buffered: VecDeque::new(),
        })
    }

    /// 拉取下一页数据库记录；遍历结束时返回 `Ok(None)`。
    pub async fn next_page(&mut self) -> Result<Option<Vec<ClientDatabaseEntry>>, Error> {
        if self.done {
            return Ok(None);
        }
        let entries = list_client_database(
            self.client,
            ClientDatabasePageOptions {
                start: Some(self.start),
                limit: Some(self.page_size),
                count: false,
            },
        )
        .await?;
        if entries.is_empty() {
            self.done = true;
            return Ok(None);
        }
        if let Some(prev_last) = self.last_db_id
            && entries[0].database_id <= prev_last
        {
            self.done = true;
            return Ok(None);
        }
        self.last_db_id = entries.last().map(|e| e.database_id);
        if entries.len() < self.full_page {
            self.done = true;
        }
        self.full_page = self.full_page.max(entries.len());
        self.start = self.start.saturating_add(entries.len() as u64);
        Ok(Some(entries))
    }

    /// 逐条读取下一条数据库记录，按需向服务端拉取下一页。
    pub async fn next(&mut self) -> Result<Option<ClientDatabaseEntry>, Error> {
        if let Some(item) = self.buffered.pop_front() {
            return Ok(Some(item));
        }
        let Some(page) = self.next_page().await? else {
            return Ok(None);
        };
        self.buffered.extend(page);
        Ok(self.buffered.pop_front())
    }

    /// 消费整个分页器并返回全部剩余记录。
    pub async fn collect_all(mut self) -> Result<Vec<ClientDatabaseEntry>, Error> {
        let mut all: Vec<ClientDatabaseEntry> = self.buffered.drain(..).collect();
        while let Some(mut page) = self.next_page().await? {
            all.append(&mut page);
        }
        Ok(all)
    }
}

/// 创建离线客户端数据库分页遍历器（对齐上游 `iterateClientDatabase`）；`page_size == 0` 立即报错。
pub fn iterate_client_database<'a>(
    client: &'a Client,
    options: PagingOptions,
) -> Result<ClientDatabasePager<'a>, Error> {
    ClientDatabasePager::new(client, options)
}

/// 便捷拉取全部离线客户端数据库记录（内部驱动 [`iterate_client_database`]）。
pub async fn list_all_client_database(
    client: &Client,
    options: PagingOptions,
) -> Result<Vec<ClientDatabaseEntry>, Error> {
    iterate_client_database(client, options)?
        .collect_all()
        .await
}

pub(crate) fn build_find_client_database_command(pattern: &str, by_uid: bool) -> String {
    if by_uid {
        build_command_ordered("clientdbfind", &[("pattern", pattern), ("-uid", "")])
    } else {
        build_command_ordered("clientdbfind", &[("pattern", pattern)])
    }
}

async fn find_client_database_inner(
    client: &Client,
    pattern: &str,
    by_uid: bool,
) -> Result<Vec<u64>, Error> {
    let cmd = build_find_client_database_command(pattern, by_uid);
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
    Ok(rows
        .iter()
        .map(|row| helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")))
        .collect())
}

/// 按昵称通配符（SQL `%`）检索离线客户端 `cldbid` 列表（`clientdbfind`）；1281 返回空列表。
pub async fn find_client_database(client: &Client, pattern: &str) -> Result<Vec<u64>, Error> {
    find_client_database_inner(client, pattern, false).await
}

/// 按 UID 通配符（SQL `LIKE`，`-uid`）检索离线客户端 `cldbid` 列表（`clientdbfind -uid`）；1281 返回空列表。
pub async fn find_client_database_by_uid(
    client: &Client,
    pattern: &str,
) -> Result<Vec<u64>, Error> {
    find_client_database_inner(client, pattern, true).await
}

pub(crate) fn build_get_client_database_info_command(client_db_id: u64) -> String {
    build_command_ordered("clientdbinfo", &[("cldbid", &client_db_id.to_string())])
}

/// 查询单条离线客户端详细数据库记录（`clientdbinfo`）。
pub async fn get_client_database_info(
    client: &Client,
    client_db_id: u64,
) -> Result<ClientDatabaseEntry, Error> {
    let cmd = build_get_client_database_info_command(client_db_id);
    let rows = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::Teamspeak("no data returned for clientdbinfo".into()))?;
    let mut entry = parse_database_entry(first);
    entry.database_id = client_db_id;
    Ok(entry)
}

pub(crate) fn build_edit_client_database_command(
    client_db_id: u64,
    edit: &ClientDatabaseEditOptions,
) -> String {
    let mut params = vec![("cldbid".into(), client_db_id.to_string())];
    if let Some(ref desc) = edit.description {
        params.push(("client_description".into(), desc.clone()));
    }
    build_command_owned("clientdbedit", &params)
}

/// 修改离线客户端数据库记录（`clientdbedit`）。
pub async fn edit_client_database(
    client: &Client,
    client_db_id: u64,
    edit: &ClientDatabaseEditOptions,
) -> Result<(), Error> {
    let cmd = build_edit_client_database_command(client_db_id, edit);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_client_database_command(client_db_id: u64) -> String {
    build_command_ordered("clientdbdelete", &[("cldbid", &client_db_id.to_string())])
}

/// 永久删除离线客户端数据库记录（`clientdbdelete`）。
pub async fn delete_client_database(client: &Client, client_db_id: u64) -> Result<(), Error> {
    let cmd = build_delete_client_database_command(client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Custom properties -----------------------------------------------------

pub(crate) fn build_set_custom_property_command(
    client_db_id: u64,
    ident: &str,
    value: &str,
) -> String {
    build_command_ordered(
        "customset",
        &[
            ("cldbid", &client_db_id.to_string()),
            ("ident", ident),
            ("value", value),
        ],
    )
}

/// 设置或覆盖客户端自定义属性（`customset`）。
pub async fn set_custom_property(
    client: &Client,
    client_db_id: u64,
    ident: &str,
    value: &str,
) -> Result<(), Error> {
    let cmd = build_set_custom_property_command(client_db_id, ident, value);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_custom_property_command(client_db_id: u64, ident: &str) -> String {
    build_command_ordered(
        "customdelete",
        &[("cldbid", &client_db_id.to_string()), ("ident", ident)],
    )
}

/// 删除客户端自定义属性（`customdelete`）。
pub async fn delete_custom_property(
    client: &Client,
    client_db_id: u64,
    ident: &str,
) -> Result<(), Error> {
    let cmd = build_delete_custom_property_command(client_db_id, ident);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_get_custom_properties_command(client_db_id: u64) -> String {
    build_command_ordered("custominfo", &[("cldbid", &client_db_id.to_string())])
}

pub(crate) fn parse_custom_properties(rows: &[HashMap<String, String>]) -> Vec<CustomProperty> {
    rows.iter()
        .map(|row| CustomProperty {
            ident: row.get("ident").cloned().unwrap_or_default(),
            value: row.get("value").cloned().unwrap_or_default(),
        })
        .collect()
}

/// 查询客户端全部自定义属性（`custominfo`）；无属性时服务端返回 512 或 1281，均转为 `Ok(vec![])`。
pub async fn get_custom_properties(
    client: &Client,
    client_db_id: u64,
) -> Result<Vec<CustomProperty>, Error> {
    let cmd = build_get_custom_properties_command(client_db_id);
    let rows = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err)
            if err.is_server_error_code(ErrorCode::DatabaseEmptyResult)
                || err.is_server_error_code(ErrorCode::ClientInvalidID) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(parse_custom_properties(&rows))
}

/// [`get_custom_properties`] 的上游对齐别名（对应 JS `listCustomProperties`）。
pub async fn list_custom_properties(
    client: &Client,
    client_db_id: u64,
) -> Result<Vec<CustomProperty>, Error> {
    get_custom_properties(client, client_db_id).await
}

pub(crate) fn build_find_custom_property_command(ident: &str, pattern: &str) -> String {
    build_command_ordered("customsearch", &[("ident", ident), ("pattern", pattern)])
}

pub(crate) fn parse_custom_property_matches(
    rows: &[HashMap<String, String>],
) -> Vec<CustomPropertyMatch> {
    rows.iter()
        .map(|row| CustomPropertyMatch {
            database_id: helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")),
            ident: row.get("ident").cloned().unwrap_or_default(),
            value: row.get("value").cloned().unwrap_or_default(),
        })
        .collect()
}

/// 按键名 `ident` 与值通配符 `pattern` 检索所有客户端自定义属性（`customsearch`）；1281 返回空列表。
pub async fn find_custom_property(
    client: &Client,
    ident: &str,
    pattern: &str,
) -> Result<Vec<CustomPropertyMatch>, Error> {
    let cmd = build_find_custom_property_command(ident, pattern);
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
    Ok(parse_custom_property_matches(&rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn client_db_command_encoding_and_row_parsing() {
        assert_eq!(
            build_list_client_database_command(ClientDatabasePageOptions::default()),
            "clientdblist"
        );
        assert_eq!(
            build_list_client_database_command(ClientDatabasePageOptions {
                start: Some(10),
                limit: Some(50),
                count: true,
            }),
            "clientdblist start=10 duration=50 -count"
        );
        assert_eq!(
            build_find_client_database_command("Alice%", false),
            "clientdbfind pattern=Alice%"
        );
        assert_eq!(
            build_find_client_database_command("Q/vfU/I2Vc%", true),
            "clientdbfind pattern=Q\\/vfU\\/I2Vc% -uid"
        );
        assert_eq!(
            build_get_client_database_info_command(14),
            "clientdbinfo cldbid=14"
        );
        assert_eq!(
            build_edit_client_database_command(
                14,
                &ClientDatabaseEditOptions {
                    description: Some("VIP member".into()),
                }
            ),
            "clientdbedit cldbid=14 client_description=VIP\\smember"
        );
        assert_eq!(
            build_edit_client_database_command(
                14,
                &ClientDatabaseEditOptions {
                    description: Some(String::new()),
                }
            ),
            "clientdbedit cldbid=14 client_description="
        );
        assert_eq!(
            build_delete_client_database_command(14),
            "clientdbdelete cldbid=14"
        );

        // Info row: avatar hash & traffic totals present; login_name absent.
        let info = parse_database_entry(&row(&[
            ("cldbid", "14"),
            ("client_unique_identifier", "uid14="),
            ("client_nickname", "Bob"),
            ("client_created", "1700000000"),
            ("client_lastconnected", "1700003600"),
            ("client_totalconnections", "7"),
            ("client_description", "desc"),
            ("client_lastip", "10.0.0.2"),
            ("client_flag_avatar", "d41d8cd98f00b204e9800998ecf8427e"),
            ("client_total_bytes_uploaded", "10"),
            ("client_total_bytes_downloaded", "20"),
            ("client_month_bytes_uploaded", "3"),
            ("client_month_bytes_downloaded", "4"),
        ]));
        assert_eq!(info.database_id, 14);
        assert_eq!(info.created_at_ms, Some(1_700_000_000_000));
        assert_eq!(info.last_connected_at_ms, Some(1_700_003_600_000));
        assert_eq!(info.total_connections, 7);
        assert_eq!(info.login_name, None);
        assert_eq!(
            info.avatar_hash.as_deref(),
            Some("d41d8cd98f00b204e9800998ecf8427e")
        );
        assert_eq!(info.total_bytes_uploaded, Some(10));
        assert_eq!(info.total_bytes_downloaded, Some(20));
        assert_eq!(info.month_bytes_uploaded, Some(3));
        assert_eq!(info.month_bytes_downloaded, Some(4));

        // List row: login_name & count present; info-only fields remain None.
        let list_entry = parse_database_entry(&row(&[
            ("cldbid", "3"),
            ("client_login_name", "svc"),
            ("client_nickname", "admin"),
            ("count", "42"),
        ]));
        assert_eq!(list_entry.login_name.as_deref(), Some("svc"));
        assert_eq!(list_entry.total_count, Some(42));
        assert_eq!(list_entry.avatar_hash, None);
        assert_eq!(list_entry.total_bytes_uploaded, None);
    }

    #[test]
    fn custom_property_command_encoding_and_parsing() {
        assert_eq!(
            build_set_custom_property_command(8, "forum_nickname", "John Doe"),
            "customset cldbid=8 ident=forum_nickname value=John\\sDoe"
        );
        assert_eq!(
            build_delete_custom_property_command(8, "forum_nickname"),
            "customdelete cldbid=8 ident=forum_nickname"
        );
        assert_eq!(
            build_get_custom_properties_command(8),
            "custominfo cldbid=8"
        );
        assert_eq!(
            build_find_custom_property_command("forum_nickname", "%Doe%"),
            "customsearch ident=forum_nickname pattern=%Doe%"
        );

        assert_eq!(
            parse_custom_properties(&[
                row(&[("cldbid", "1"), ("ident", "zz_a"), ("value", "hello world")]),
                row(&[("ident", "zz_pipe"), ("value", "a|b")]),
            ]),
            vec![
                CustomProperty {
                    ident: "zz_a".into(),
                    value: "hello world".into(),
                },
                CustomProperty {
                    ident: "zz_pipe".into(),
                    value: "a|b".into(),
                },
            ]
        );

        assert_eq!(
            parse_custom_property_matches(&[
                row(&[("cldbid", "13"), ("ident", "q"), ("value", "a")]),
                row(&[("cldbid", "14"), ("ident", "q"), ("value", "b")]),
            ]),
            vec![
                CustomPropertyMatch {
                    database_id: 13,
                    ident: "q".into(),
                    value: "a".into(),
                },
                CustomPropertyMatch {
                    database_id: 14,
                    ident: "q".into(),
                    value: "b".into(),
                },
            ]
        );
    }
}
