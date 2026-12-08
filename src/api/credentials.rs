//! Privilege keys, WebQuery API keys, and own ServerQuery login APIs —
//! mirrors `teamspeak-js/src/core/api/groups.ts` (privilege keys) and `src/core/api/credentials.ts`.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::{build_command_ordered, build_command_owned, escape, unescape};
use crate::helpers;
use crate::types::{ApiKeyScope, PrivilegeKeyType};

use super::client_db::CustomProperty;
use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

// ---- Privilege keys --------------------------------------------------------

/// 特权密钥条目（`privilegekeylist`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PrivilegeKey {
    pub token: String,
    /// 密钥类型（`token_type`，对应 [`PrivilegeKeyType`]）。
    pub key_type: i32,
    /// 当 `key_type == PrivilegeKeyType::ServerGroup` 时有效；否则为 `None`。
    pub server_group_id: Option<u64>,
    /// 当 `key_type == PrivilegeKeyType::ChannelGroup` 时有效；否则为 `None`。
    pub channel_group_id: Option<u64>,
    /// 当 `key_type == PrivilegeKeyType::ChannelGroup` 时有效；否则为 `None`。
    pub channel_id: Option<u64>,
    pub description: String,
    pub created_at_ms: Option<i64>,
    /// 使用该特权密钥时附加到客户端的自定义属性列表（`token_customset`）。
    pub custom_set: Vec<CustomProperty>,
}

/// 待创建特权密钥授予的组目标（服务器组或频道内频道组）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PrivilegeKeyTarget {
    ServerGroup {
        server_group_id: u64,
    },
    ChannelGroup {
        channel_group_id: u64,
        channel_id: u64,
    },
}

/// 创建特权密钥参数（`privilegekeyadd`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PrivilegeKeyOptions {
    pub target: PrivilegeKeyTarget,
    /// 描述文案（`tokendescription`）；`None` 或空串时省略。
    pub description: Option<String>,
    /// 兑换时写入客户端的自定义属性（`tokencustomset`）；空列表时省略。
    pub custom_set: Vec<CustomProperty>,
}

impl PrivilegeKeyOptions {
    pub fn server_group(server_group_id: u64) -> Self {
        Self {
            target: PrivilegeKeyTarget::ServerGroup { server_group_id },
            description: None,
            custom_set: Vec::new(),
        }
    }

    pub fn channel_group(channel_group_id: u64, channel_id: u64) -> Self {
        Self {
            target: PrivilegeKeyTarget::ChannelGroup {
                channel_group_id,
                channel_id,
            },
            description: None,
            custom_set: Vec::new(),
        }
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn with_custom_set(mut self, custom_set: Vec<CustomProperty>) -> Self {
        self.custom_set = custom_set;
        self
    }
}

pub(crate) fn encode_custom_set(set: &[CustomProperty]) -> Option<String> {
    if set.is_empty() {
        return None;
    }
    let parts: Vec<String> = set
        .iter()
        .map(|p| format!("ident={} value={}", escape(&p.ident).0, escape(&p.value).0))
        .collect();
    Some(parts.join("|"))
}

pub(crate) fn parse_custom_set(raw: &str) -> Vec<CustomProperty> {
    if raw.is_empty() {
        return Vec::new();
    }
    raw.split('|')
        .filter_map(|entry| {
            let rest = entry.strip_prefix("ident=")?;
            let (ident, value) = rest.split_once(" value=")?;
            Some(CustomProperty {
                ident: unescape(ident),
                value: unescape(value),
            })
        })
        .collect()
}

pub(crate) fn parse_privilege_key(row: &HashMap<String, String>) -> PrivilegeKey {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let key_type = helpers::parse_i10(get("token_type"));
    let (server_group_id, channel_group_id, channel_id) =
        match PrivilegeKeyType::from_code(key_type) {
            Some(PrivilegeKeyType::ServerGroup) => {
                (Some(helpers::parse_u64(get("token_id1"))), None, None)
            }
            Some(PrivilegeKeyType::ChannelGroup) => (
                None,
                Some(helpers::parse_u64(get("token_id1"))),
                Some(helpers::parse_u64(get("token_id2"))),
            ),
            None => (None, None, None),
        };
    PrivilegeKey {
        token: get("token").to_string(),
        key_type,
        server_group_id,
        channel_group_id,
        channel_id,
        description: get("token_description").to_string(),
        created_at_ms: crate::view::parse_timestamp_ms(get("token_created")),
        custom_set: parse_custom_set(get("token_customset")),
    }
}

/// 列出服务器上全部特权密钥（`privilegekeylist`）；1281 返回空列表。
pub async fn list_privilege_keys(client: &Client) -> Result<Vec<PrivilegeKey>, Error> {
    let rows = match client
        .exec_command_with_response("privilegekeylist", QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_privilege_key).collect())
}

pub(crate) fn build_add_privilege_key_command(key: &PrivilegeKeyOptions) -> Result<String, Error> {
    let mut params: Vec<(String, String)> = match key.target {
        PrivilegeKeyTarget::ServerGroup { server_group_id } => {
            if server_group_id == 0 {
                return Err(Error::Teamspeak(
                    "a privilege key requires a non-zero server_group_id".into(),
                ));
            }
            vec![
                (
                    "tokentype".into(),
                    (PrivilegeKeyType::ServerGroup as i32).to_string(),
                ),
                ("tokenid1".into(), server_group_id.to_string()),
                ("tokenid2".into(), "0".into()),
            ]
        }
        PrivilegeKeyTarget::ChannelGroup {
            channel_group_id,
            channel_id,
        } => {
            if channel_group_id == 0 || channel_id == 0 {
                return Err(Error::Teamspeak(
                    "a channel-group privilege key requires non-zero channel_group_id and channel_id"
                        .into(),
                ));
            }
            vec![
                (
                    "tokentype".into(),
                    (PrivilegeKeyType::ChannelGroup as i32).to_string(),
                ),
                ("tokenid1".into(), channel_group_id.to_string()),
                ("tokenid2".into(), channel_id.to_string()),
            ]
        }
    };
    if let Some(desc) = key.description.as_deref().filter(|s| !s.is_empty()) {
        params.push(("tokendescription".into(), desc.to_string()));
    }
    if let Some(custom) = encode_custom_set(&key.custom_set) {
        // `build_command_owned` escapes the inner `ident=... value=...|...` string a second time,
        // matching `teamspeak-js` so spaces/pipes in values survive server splitting.
        params.push(("tokencustomset".into(), custom));
    }
    Ok(build_command_owned("privilegekeyadd", &params))
}

/// 创建特权密钥（`privilegekeyadd`），返回服务端生成的 `token` 字符串。
pub async fn add_privilege_key(
    client: &Client,
    key: &PrivilegeKeyOptions,
) -> Result<String, Error> {
    let cmd = build_add_privilege_key_command(key)?;
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    rows.first()
        .and_then(|row| row.get("token"))
        .filter(|v| !v.is_empty())
        .cloned()
        .ok_or_else(|| Error::Teamspeak("no data returned for privilegekeyadd".into()))
}

pub(crate) fn build_delete_privilege_key_command(token: &str) -> String {
    build_command_ordered("privilegekeydelete", &[("token", token)])
}

/// 删除指定特权密钥（`privilegekeydelete`）。
pub async fn delete_privilege_key(client: &Client, token: &str) -> Result<(), Error> {
    let cmd = build_delete_privilege_key_command(token);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_use_privilege_key_command(token: &str) -> String {
    build_command_ordered("privilegekeyuse", &[("token", token)])
}

/// 兑换特权密钥（`privilegekeyuse`）。
pub async fn use_privilege_key(client: &Client, token: &str) -> Result<(), Error> {
    let cmd = build_use_privilege_key_command(token);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- API keys --------------------------------------------------------------

/// WebQuery API Key 元数据记录（`apikeylist`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKey {
    pub id: u64,
    pub server_id: u64,
    pub owner_database_id: u64,
    pub scope: String,
    pub created_at_ms: Option<i64>,
    /// 过期时间戳（毫秒）；永不过期（`time_left=unlimited`）时为 `None`。
    pub expires_at_ms: Option<i64>,
    /// 剩余有效时间（毫秒）；永不过期时为 `None`。
    pub remaining_ms: Option<u64>,
    /// TS6 汇报的 `custom_id`；TS3 为空串。
    pub custom_id: String,
    /// 请求 `-count` 时服务端汇报的总条数。
    pub total_count: Option<u64>,
}

impl ApiKey {
    /// 将 `scope` 字符串解析为已知的 [`ApiKeyScope`] 枚举值。
    pub fn scope_enum(&self) -> Option<ApiKeyScope> {
        ApiKeyScope::from_str_value(&self.scope)
    }
}

/// 新创建的 API Key（含仅返回一次的 `key` 明文密钥，`apikeyadd`）。
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKeyCreated {
    pub id: u64,
    pub server_id: u64,
    pub owner_database_id: u64,
    pub scope: String,
    pub created_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    pub remaining_ms: Option<u64>,
    pub custom_id: String,
    /// 仅在创建时返回一次的 `x-api-key` 密钥字符串（`apikey`）。
    pub key: String,
}

impl ApiKeyCreated {
    pub fn info(&self) -> ApiKey {
        ApiKey {
            id: self.id,
            server_id: self.server_id,
            owner_database_id: self.owner_database_id,
            scope: self.scope.clone(),
            created_at_ms: self.created_at_ms,
            expires_at_ms: self.expires_at_ms,
            remaining_ms: self.remaining_ms,
            custom_id: self.custom_id.clone(),
            total_count: None,
        }
    }
}

/// 创建 API Key 参数（`apikeyadd`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKeyOptions {
    /// 有效天数（`lifetime`）；`Some(0)` 表示永不过期，`None` 使用服务端默认（14 天）。
    pub lifetime_days: Option<u32>,
    /// 归属客户端数据库 ID（`cldbid`）；`None` 表示当前连接自身。
    pub owner_database_id: Option<u64>,
}

/// `list_api_keys` 归属过滤目标（`cldbid`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ApiKeyOwner {
    /// 指定客户端的 API Key（`cldbid=<id>`）。
    Client(u64),
    /// 所有客户端的 API Key（`cldbid=*`）。
    All,
}

/// `list_api_keys` 分页与过滤选项（`apikeylist`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKeyListOptions {
    /// 归属客户端过滤（`cldbid=<id|*>`）；`None` 查询当前连接自身。
    pub owner: Option<ApiKeyOwner>,
    /// 可选客户端侧 `scope` 过滤（`apikeylist` 线缆不接受 `scope` 参数，查询结果按 `scope` 精确筛选）。
    pub scope: Option<ApiKeyScope>,
    /// 起始偏移（`start`）。
    pub start: Option<u64>,
    /// 返回条数上限（`duration`）。
    pub limit: Option<u64>,
    /// 是否请求总条数（`-count`）。
    pub count: bool,
}

pub(crate) fn parse_api_key(row: &HashMap<String, String>) -> ApiKey {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let time_left = get("time_left");
    let unlimited = time_left == "unlimited";
    ApiKey {
        id: helpers::parse_u64(get("id")),
        server_id: helpers::parse_u64(get("sid")),
        owner_database_id: helpers::parse_u64(get("cldbid")),
        scope: get("scope").to_string(),
        created_at_ms: crate::view::parse_timestamp_ms(get("created_at")),
        expires_at_ms: if unlimited {
            None
        } else {
            crate::view::parse_timestamp_ms(get("expires_at"))
        },
        remaining_ms: if unlimited {
            None
        } else {
            Some(crate::view::parse_duration_secs_ms(time_left))
        },
        custom_id: get("custom_id").to_string(),
        total_count: row.get("count").map(|s| helpers::parse_u64_num(s)),
    }
}

pub(crate) fn build_add_api_key_command(scope: ApiKeyScope, options: ApiKeyOptions) -> String {
    let mut params = vec![("scope".into(), scope.as_str().to_string())];
    if let Some(days) = options.lifetime_days {
        params.push(("lifetime".into(), days.to_string()));
    }
    if let Some(owner) = options.owner_database_id {
        params.push(("cldbid".into(), owner.to_string()));
    }
    build_command_owned("apikeyadd", &params)
}

/// 创建 WebQuery API Key（`apikeyadd`），返回完整元数据及一次性明文密钥 `key`。
pub async fn add_api_key(
    client: &Client,
    scope: ApiKeyScope,
    options: ApiKeyOptions,
) -> Result<ApiKeyCreated, Error> {
    let cmd = build_add_api_key_command(scope, options);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    let row = rows
        .first()
        .filter(|r| r.get("apikey").is_some_and(|v| !v.is_empty()))
        .ok_or_else(|| Error::Teamspeak("no data returned for apikeyadd".into()))?;
    let info = parse_api_key(row);
    Ok(ApiKeyCreated {
        id: info.id,
        server_id: info.server_id,
        owner_database_id: info.owner_database_id,
        scope: info.scope,
        created_at_ms: info.created_at_ms,
        expires_at_ms: info.expires_at_ms,
        remaining_ms: info.remaining_ms,
        custom_id: info.custom_id,
        key: row.get("apikey").cloned().unwrap_or_default(),
    })
}

pub(crate) fn build_list_api_keys_command(options: ApiKeyListOptions) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    match options.owner {
        Some(ApiKeyOwner::All) => params.push(("cldbid".into(), "*".into())),
        Some(ApiKeyOwner::Client(id)) => params.push(("cldbid".into(), id.to_string())),
        None => {}
    }
    if let Some(start) = options.start {
        params.push(("start".into(), start.to_string()));
    }
    if let Some(limit) = options.limit {
        params.push(("duration".into(), limit.to_string()));
    }
    if options.count {
        params.push(("-count".into(), String::new()));
    }
    build_command_owned("apikeylist", &params)
}

/// 列出 API Keys（`apikeylist`），支持归属、分页与可选 `scope` 过滤；1281 返回空列表。
pub async fn list_api_keys(
    client: &Client,
    options: ApiKeyListOptions,
) -> Result<Vec<ApiKey>, Error> {
    let cmd = build_list_api_keys_command(options);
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
    let mut keys: Vec<ApiKey> = rows.iter().map(parse_api_key).collect();
    if let Some(scope) = options.scope {
        let wanted = scope.as_str();
        keys.retain(|k| k.scope == wanted);
    }
    Ok(keys)
}

pub(crate) fn build_delete_api_key_command(id: u64) -> String {
    build_command_ordered("apikeydel", &[("id", &id.to_string())])
}

/// 删除指定 API Key（`apikeydel`）。
pub async fn delete_api_key(client: &Client, id: u64) -> Result<(), Error> {
    let cmd = build_delete_api_key_command(id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Own ServerQuery login -------------------------------------------------

pub(crate) fn build_set_query_login_command(name: &str) -> String {
    build_command_ordered("clientsetserverquerylogin", &[("client_login_name", name)])
}

/// 为当前语音客户端设置 ServerQuery 登录用户名（`clientsetserverquerylogin`），返回服务端生成的一次性登录密码。
pub async fn set_query_login(client: &Client, name: &str) -> Result<String, Error> {
    let cmd = build_set_query_login_command(name);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    rows.first()
        .and_then(|row| row.get("client_login_password"))
        .filter(|v| !v.is_empty())
        .cloned()
        .ok_or_else(|| {
            Error::Teamspeak("no data returned for clientsetserverquerylogin".into())
        })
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
    fn privilege_key_encoding_double_escaped_customset_and_parsing() {
        assert_eq!(
            build_add_privilege_key_command(
                &PrivilegeKeyOptions::server_group(6).with_description("")
            )
            .unwrap(),
            "privilegekeyadd tokentype=0 tokenid1=6 tokenid2=0"
        );
        assert_eq!(
            build_add_privilege_key_command(
                &PrivilegeKeyOptions::channel_group(5, 2).with_description("mod")
            )
            .unwrap(),
            "privilegekeyadd tokentype=1 tokenid1=5 tokenid2=2 tokendescription=mod"
        );

        let custom_set = vec![
            CustomProperty {
                ident: "a".into(),
                value: "Sven Paulsen|".into(),
            },
            CustomProperty {
                ident: "b".into(),
                value: String::new(),
            },
        ];
        assert_eq!(
            build_add_privilege_key_command(
                &PrivilegeKeyOptions::server_group(6).with_custom_set(custom_set.clone())
            )
            .unwrap(),
            "privilegekeyadd tokentype=0 tokenid1=6 tokenid2=0 tokencustomset=ident=a\\svalue=Sven\\\\sPaulsen\\\\p\\pident=b\\svalue="
        );

        // Zero IDs rejected before sending.
        assert!(build_add_privilege_key_command(&PrivilegeKeyOptions::server_group(0)).is_err());
        assert!(
            build_add_privilege_key_command(&PrivilegeKeyOptions::channel_group(5, 0)).is_err()
        );
        assert!(
            build_add_privilege_key_command(&PrivilegeKeyOptions::channel_group(0, 2)).is_err()
        );

        assert_eq!(
            build_delete_privilege_key_command("abc/def"),
            "privilegekeydelete token=abc\\/def"
        );
        assert_eq!(
            build_use_privilege_key_command("abc/def"),
            "privilegekeyuse token=abc\\/def"
        );

        let sg = parse_privilege_key(&row(&[
            ("token", "t"),
            ("token_type", "0"),
            ("token_id1", "6"),
            ("token_id2", "0"),
            ("token_created", "0"),
            ("token_customset", "ident=a value=Sven\\sPaulsen\\p|ident=b value="),
        ]));
        assert_eq!(sg.server_group_id, Some(6));
        assert_eq!(sg.channel_group_id, None);
        assert_eq!(sg.channel_id, None);
        assert_eq!(sg.created_at_ms, None);
        assert_eq!(sg.custom_set, custom_set);

        let cg = parse_privilege_key(&row(&[
            ("token", "u"),
            ("token_type", "1"),
            ("token_id1", "5"),
            ("token_id2", "2"),
            ("token_created", "1791764164"),
            ("token_customset", ""),
        ]));
        assert_eq!(cg.server_group_id, None);
        assert_eq!(cg.channel_group_id, Some(5));
        assert_eq!(cg.channel_id, Some(2));
        assert_eq!(cg.created_at_ms, Some(1_791_764_164_000));
        assert!(cg.custom_set.is_empty());

        // Unknown token type sets neither group nor channel ID.
        let unknown = parse_privilege_key(&row(&[
            ("token", "c"),
            ("token_type", "2"),
            ("token_id1", "6"),
            ("token_id2", "3"),
        ]));
        assert_eq!(unknown.key_type, 2);
        assert_eq!(unknown.server_group_id, None);
        assert_eq!(unknown.channel_group_id, None);
        assert_eq!(unknown.channel_id, None);
    }

    #[test]
    fn api_key_and_query_login_encoding_and_parsing() {
        assert_eq!(
            build_add_api_key_command(ApiKeyScope::Read, ApiKeyOptions::default()),
            "apikeyadd scope=read"
        );
        assert_eq!(
            build_add_api_key_command(
                ApiKeyScope::Manage,
                ApiKeyOptions {
                    lifetime_days: Some(0),
                    owner_database_id: Some(8),
                }
            ),
            "apikeyadd scope=manage lifetime=0 cldbid=8"
        );
        assert_eq!(
            build_list_api_keys_command(ApiKeyListOptions::default()),
            "apikeylist"
        );
        assert_eq!(
            build_list_api_keys_command(ApiKeyListOptions {
                owner: Some(ApiKeyOwner::All),
                scope: Some(ApiKeyScope::Read),
                start: Some(1),
                limit: Some(2),
                count: false,
            }),
            "apikeylist cldbid=* start=1 duration=2"
        );
        assert_eq!(
            build_list_api_keys_command(ApiKeyListOptions {
                owner: Some(ApiKeyOwner::Client(8)),
                count: true,
                ..ApiKeyListOptions::default()
            }),
            "apikeylist cldbid=8 -count"
        );
        assert_eq!(build_delete_api_key_command(4), "apikeydel id=4");
        assert_eq!(
            build_set_query_login_command("my login"),
            "clientsetserverquerylogin client_login_name=my\\slogin"
        );

        let timed = parse_api_key(&row(&[
            ("id", "3"),
            ("sid", "1"),
            ("cldbid", "1"),
            ("scope", "read"),
            ("created_at", "1792224713"),
            ("expires_at", "1792311113"),
            ("time_left", "86399"),
            ("custom_id", ""),
        ]));
        assert_eq!(timed.id, 3);
        assert_eq!(timed.server_id, 1);
        assert_eq!(timed.owner_database_id, 1);
        assert_eq!(timed.scope_enum(), Some(ApiKeyScope::Read));
        assert_eq!(timed.created_at_ms, Some(1_792_224_713_000));
        assert_eq!(timed.expires_at_ms, Some(1_792_311_113_000));
        assert_eq!(timed.remaining_ms, Some(86_399_000));

        let unlimited = parse_api_key(&row(&[
            ("id", "4"),
            ("sid", "1"),
            ("cldbid", "8"),
            ("scope", "manage"),
            ("created_at", "1792224713"),
            ("expires_at", "1792224713"),
            ("time_left", "unlimited"),
            ("custom_id", "cid-ts6"),
        ]));
        assert_eq!(unlimited.created_at_ms, Some(1_792_224_713_000));
        assert_eq!(unlimited.expires_at_ms, None);
        assert_eq!(unlimited.remaining_ms, None);
        assert_eq!(unlimited.custom_id, "cid-ts6");
    }
}
