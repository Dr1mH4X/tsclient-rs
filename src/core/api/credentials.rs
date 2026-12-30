//! Privilege keys, WebQuery API keys, and own ServerQuery login APIs —
//! mirrors `teamspeak-js/src/core/api/groups.ts` (privilege keys), `src/core/api/credentials.ts`,
//! and `src/client/api/voice.ts` (`setQueryLogin`).

use std::collections::HashMap;

use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest};
use crate::core::command::{escape, unescape};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, NoDataError};
use crate::core::helpers;
use crate::core::types::{ApiKeyScope, PrivilegeKeyType};

use super::client_db::CustomProperty;
use super::send_list;

// ---- Privilege keys --------------------------------------------------------

/// Privilege key entry (`privilegekeylist`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PrivilegeKey {
    pub token: String,
    /// Key type (`token_type`, a [`PrivilegeKeyType`]).
    pub key_type: i32,
    /// Set when `key_type == PrivilegeKeyType::ServerGroup`; `None` otherwise.
    pub server_group_id: Option<u64>,
    /// Set when `key_type == PrivilegeKeyType::ChannelGroup`; `None` otherwise.
    pub channel_group_id: Option<u64>,
    /// Set when `key_type == PrivilegeKeyType::ChannelGroup`; `None` otherwise.
    pub channel_id: Option<u64>,
    pub description: String,
    pub created_at_ms: Option<i64>,
    /// Custom properties attached to the client when the key is redeemed (`token_customset`).
    pub custom_set: Vec<CustomProperty>,
}

/// Group target granted by a privilege key to create (server group, or channel group inside a channel).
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

/// Arguments for creating a privilege key (`privilegekeyadd`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PrivilegeKeyOptions {
    pub target: PrivilegeKeyTarget,
    /// Description text (`tokendescription`); omitted when `None` or empty.
    pub description: Option<String>,
    /// Custom properties written to the client on redemption (`tokencustomset`); omitted when empty.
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
    let raw_type = helpers::parse_js_num(get("token_type"));
    let is_server_group = raw_type == f64::from(PrivilegeKeyType::ServerGroup as i32);
    let is_channel_group = raw_type == f64::from(PrivilegeKeyType::ChannelGroup as i32);
    let key_type = helpers::parse_js_i32(get("token_type"));
    let (server_group_id, channel_group_id, channel_id) = if is_server_group {
        (Some(helpers::parse_u64(get("token_id1"))), None, None)
    } else if is_channel_group {
        (
            None,
            Some(helpers::parse_u64(get("token_id1"))),
            Some(helpers::parse_u64(get("token_id2"))),
        )
    } else {
        (None, None, None)
    };
    PrivilegeKey {
        token: get("token").to_string(),
        key_type,
        server_group_id,
        channel_group_id,
        channel_id,
        description: get("token_description").to_string(),
        created_at_ms: crate::client::view::parse_timestamp_ms(get("token_created")),
        custom_set: parse_custom_set(get("token_customset")),
    }
}

/// List every privilege key on the server (`privilegekeylist`); 1281 returns an empty list.
pub async fn list_privilege_keys<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<PrivilegeKey>, Error> {
    let req = CommandRequest::named(CommandName::PrivilegeKeyList);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_privilege_key).collect())
}

/// Create a privilege key (`privilegekeyadd`) and return the server-generated `token` string.
pub async fn add_privilege_key<C: CommandExecutor + ?Sized>(
    client: &C,
    key: &PrivilegeKeyOptions,
    options: Option<&CommandOptions>,
) -> Result<String, Error> {
    let mut req = match key.target {
        PrivilegeKeyTarget::ServerGroup { server_group_id } => {
            if server_group_id == 0 {
                return Err(Error::Teamspeak(
                    "a privilege key requires a non-zero server_group_id".into(),
                ));
            }
            CommandRequest::named(CommandName::PrivilegeKeyAdd)
                .param("tokentype", PrivilegeKeyType::ServerGroup as i32)
                .param("tokenid1", server_group_id)
                .param("tokenid2", 0u64)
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
            CommandRequest::named(CommandName::PrivilegeKeyAdd)
                .param("tokentype", PrivilegeKeyType::ChannelGroup as i32)
                .param("tokenid1", channel_group_id)
                .param("tokenid2", channel_id)
        }
    };
    if let Some(desc) = key.description.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("tokendescription", desc);
    }
    if let Some(custom) = encode_custom_set(&key.custom_set) {
        // The wire encoder escapes the inner `ident=... value=...|...` string a second time,
        // matching `teamspeak-js` so spaces/pipes in values survive server splitting.
        req = req.param("tokencustomset", custom);
    }
    let rows = client.send(req, options.cloned()).await?;
    rows.first()
        .and_then(|row| row.get("token"))
        .filter(|v| !v.is_empty())
        .cloned()
        .ok_or_else(|| Error::NoData(NoDataError::new("privilegekeyadd")))
}

/// Delete a privilege key (`privilegekeydelete`).
pub async fn delete_privilege_key<C: CommandExecutor + ?Sized>(
    client: &C,
    token: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::PrivilegeKeyDelete).param("token", token);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Redeem a privilege key (`privilegekeyuse`).
pub async fn use_privilege_key<C: CommandExecutor + ?Sized>(
    client: &C,
    token: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::PrivilegeKeyUse).param("token", token);
    client.send(req, options.cloned()).await?;
    Ok(())
}

// ---- API keys --------------------------------------------------------------

/// WebQuery API key metadata record (`apikeylist`).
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
    /// Expiry timestamp in milliseconds; `None` when it never expires (`time_left=unlimited`).
    pub expires_at_ms: Option<i64>,
    /// Remaining validity in milliseconds; `None` when it never expires.
    pub remaining_ms: Option<u64>,
    /// `custom_id` reported by TS6; an empty string on TS3.
    pub custom_id: String,
}

impl ApiKey {
    /// Parse a `scope` string into a known [`ApiKeyScope`].
    pub fn scope_enum(&self) -> Option<ApiKeyScope> {
        ApiKeyScope::from_str_value(&self.scope)
    }
}

/// Newly created API key (with the `key` plaintext secret returned only once, `apikeyadd`).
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
    /// The `x-api-key` secret string, returned only at creation (`apikey`).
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
        }
    }
}

/// Arguments for creating an API key (`apikeyadd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKeyOptions {
    /// Lifetime in days (`lifetime`); `Some(0)` never expires, `None` uses the server default (14 days).
    pub lifetime_days: Option<u32>,
    /// Owning client database ID (`cldbid`); `None` means the current connection.
    pub owner_database_id: Option<u64>,
}

/// Owner filter target for `list_api_keys` (`cldbid`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ApiKeyOwner {
    /// API keys of one client (`cldbid=<id>`).
    Client(u64),
    /// API keys of all clients (`cldbid=*`).
    All,
}

/// `list_api_keys` paging and owner filter options (`apikeylist`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ApiKeyListOptions {
    /// Owner filter (`cldbid=<id|*>`); `None` queries the current connection.
    pub owner: Option<ApiKeyOwner>,
    /// Start offset (`start`).
    pub start: Option<u64>,
    /// Maximum number of entries (`duration`).
    pub limit: Option<u64>,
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
        created_at_ms: crate::client::view::parse_timestamp_ms(get("created_at")),
        expires_at_ms: if unlimited {
            None
        } else {
            crate::client::view::parse_timestamp_ms(get("expires_at"))
        },
        remaining_ms: if unlimited {
            None
        } else {
            Some(crate::client::view::parse_duration_secs_ms(time_left))
        },
        custom_id: get("custom_id").to_string(),
    }
}

/// Create a WebQuery API key (`apikeyadd`), returning the full metadata plus the one-time plaintext `key`.
pub async fn add_api_key<C: CommandExecutor + ?Sized>(
    client: &C,
    scope: ApiKeyScope,
    options: ApiKeyOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<ApiKeyCreated, Error> {
    let mut req = CommandRequest::named(CommandName::APIKeyAdd).param("scope", scope.as_str());
    if let Some(days) = options.lifetime_days {
        req = req.param("lifetime", days);
    }
    if let Some(owner) = options.owner_database_id {
        req = req.param("cldbid", owner);
    }
    let rows = client.send(req, cmd_options.cloned()).await?;
    let row = rows
        .first()
        .filter(|r| r.get("apikey").is_some_and(|v| !v.is_empty()))
        .ok_or_else(|| Error::NoData(NoDataError::new("apikeyadd")))?;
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

/// List API keys (`apikeylist`) with owner and paging filters; 1281 returns an empty list.
///
/// `-count` is never sent, matching `teamspeak-js`.
pub async fn list_api_keys<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ApiKeyListOptions,
    cmd_options: Option<&CommandOptions>,
) -> Result<Vec<ApiKey>, Error> {
    let mut req = CommandRequest::named(CommandName::APIKeyList);
    match options.owner {
        Some(ApiKeyOwner::All) => req = req.param("cldbid", "*"),
        Some(ApiKeyOwner::Client(id)) => req = req.param("cldbid", id),
        None => {}
    }
    if let Some(start) = options.start {
        req = req.param("start", start);
    }
    if let Some(limit) = options.limit {
        req = req.param("duration", limit);
    }
    let rows = send_list(client, req, cmd_options.cloned()).await?;
    Ok(rows.iter().map(parse_api_key).collect())
}

/// Delete an API key (`apikeydel`).
pub async fn delete_api_key<C: CommandExecutor + ?Sized>(
    client: &C,
    id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::APIKeyDel).param("id", id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use crate::ErrorCode;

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
    async fn privilege_key_commands_encode_double_escaped_customset_and_parse() {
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

        let exec = RecordingExec::new(vec![
            Ok(vec![row(&[("token", "t1")])]),
            Ok(vec![row(&[("token", "t2")])]),
            Ok(vec![row(&[("token", "t3")])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![
                row(&[
                    ("token", "t"),
                    ("token_type", "0"),
                    ("token_id1", "6"),
                    ("token_id2", "0"),
                    ("token_created", "0"),
                    (
                        "token_customset",
                        "ident=a value=Sven\\sPaulsen\\p|ident=b value=",
                    ),
                ]),
                row(&[
                    ("token", "u"),
                    ("token_type", "1"),
                    ("token_id1", "5"),
                    ("token_id2", "2"),
                    ("token_created", "1791764164"),
                    ("token_customset", ""),
                ]),
                row(&[
                    ("token", "c"),
                    ("token_type", "2"),
                    ("token_id1", "6"),
                    ("token_id2", "3"),
                ]),
            ]),
        ]);

        // Zero IDs rejected before sending.
        assert!(
            add_privilege_key(&exec, &PrivilegeKeyOptions::server_group(0), None)
                .await
                .is_err()
        );
        assert!(
            add_privilege_key(&exec, &PrivilegeKeyOptions::channel_group(5, 0), None)
                .await
                .is_err()
        );
        assert!(
            add_privilege_key(&exec, &PrivilegeKeyOptions::channel_group(0, 2), None)
                .await
                .is_err()
        );

        assert_eq!(
            add_privilege_key(
                &exec,
                &PrivilegeKeyOptions::server_group(6).with_description(""),
                None,
            )
            .await
            .unwrap(),
            "t1"
        );
        assert_eq!(
            add_privilege_key(
                &exec,
                &PrivilegeKeyOptions::channel_group(5, 2).with_description("mod"),
                None,
            )
            .await
            .unwrap(),
            "t2"
        );
        assert_eq!(
            add_privilege_key(
                &exec,
                &PrivilegeKeyOptions::server_group(6).with_custom_set(custom_set.clone()),
                None,
            )
            .await
            .unwrap(),
            "t3"
        );
        delete_privilege_key(&exec, "abc/def", None).await.unwrap();
        use_privilege_key(&exec, "abc/def", None).await.unwrap();

        let keys = list_privilege_keys(&exec, None).await.unwrap();
        assert_eq!(keys.len(), 3);
        assert_eq!(keys[0].server_group_id, Some(6));
        assert_eq!(keys[0].channel_group_id, None);
        assert_eq!(keys[0].channel_id, None);
        assert_eq!(keys[0].created_at_ms, None);
        assert_eq!(keys[0].custom_set, custom_set);

        assert_eq!(keys[1].server_group_id, None);
        assert_eq!(keys[1].channel_group_id, Some(5));
        assert_eq!(keys[1].channel_id, Some(2));
        assert_eq!(keys[1].created_at_ms, Some(1_791_764_164_000));
        assert!(keys[1].custom_set.is_empty());

        // Unknown token type sets neither group nor channel ID.
        assert_eq!(keys[2].key_type, 2);
        assert_eq!(keys[2].server_group_id, None);
        assert_eq!(keys[2].channel_group_id, None);
        assert_eq!(keys[2].channel_id, None);

        assert_eq!(
            exec.sent(),
            vec![
                "privilegekeyadd tokentype=0 tokenid1=6 tokenid2=0",
                "privilegekeyadd tokentype=1 tokenid1=5 tokenid2=2 tokendescription=mod",
                "privilegekeyadd tokentype=0 tokenid1=6 tokenid2=0 tokencustomset=ident=a\\svalue=Sven\\\\sPaulsen\\\\p\\pident=b\\svalue=",
                "privilegekeydelete token=abc\\/def",
                "privilegekeyuse token=abc\\/def",
                "privilegekeylist",
            ]
        );

        // 1281 maps to empty list; missing token returns NoDataError.
        assert!(
            list_privilege_keys(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(matches!(
            add_privilege_key(
                &RecordingExec::empty(),
                &PrivilegeKeyOptions::server_group(6),
                None,
            )
            .await,
            Err(Error::NoData(_))
        ));
    }

    #[tokio::test]
    async fn api_key_and_query_login_omit_count_and_parse_records() {
        let timed_row = row(&[
            ("apikey", "AQDEKaVYoSMetSLHnRb79Vp_yImgIZubkYnIMbI"),
            ("id", "3"),
            ("sid", "1"),
            ("cldbid", "1"),
            ("scope", "read"),
            ("created_at", "1792224713"),
            ("expires_at", "1792311113"),
            ("time_left", "86399"),
            ("custom_id", ""),
        ]);
        let unlimited_row = row(&[
            ("apikey", "SECRET_UNLIMITED"),
            ("id", "4"),
            ("sid", "1"),
            ("cldbid", "8"),
            ("scope", "manage"),
            ("created_at", "1792224713"),
            ("expires_at", "1792224713"),
            ("time_left", "unlimited"),
            ("custom_id", "cid-ts6"),
        ]);

        let exec = RecordingExec::new(vec![
            Ok(vec![timed_row.clone()]),
            Ok(vec![unlimited_row.clone()]),
            Ok(vec![timed_row, unlimited_row]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let created = add_api_key(&exec, ApiKeyScope::Read, ApiKeyOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(created.id, 3);
        assert_eq!(created.server_id, 1);
        assert_eq!(created.owner_database_id, 1);
        assert_eq!(created.scope, "read");
        assert_eq!(created.created_at_ms, Some(1_792_224_713_000));
        assert_eq!(created.expires_at_ms, Some(1_792_311_113_000));
        assert_eq!(created.remaining_ms, Some(86_399_000));
        assert_eq!(created.key, "AQDEKaVYoSMetSLHnRb79Vp_yImgIZubkYnIMbI");
        assert_eq!(created.info().scope_enum(), Some(ApiKeyScope::Read));

        let created_unlimited = add_api_key(
            &exec,
            ApiKeyScope::Manage,
            ApiKeyOptions {
                lifetime_days: Some(0),
                owner_database_id: Some(8),
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(created_unlimited.expires_at_ms, None);
        assert_eq!(created_unlimited.remaining_ms, None);
        assert_eq!(created_unlimited.custom_id, "cid-ts6");

        let opts = CommandOptions {
            timeout_ms: Some(9876),
            ..CommandOptions::default()
        };
        let listed = list_api_keys(&exec, ApiKeyListOptions::default(), Some(&opts))
            .await
            .unwrap();
        assert_eq!(exec.last_options().and_then(|o| o.timeout_ms), Some(9876));
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].scope_enum(), Some(ApiKeyScope::Read));
        assert_eq!(listed[1].expires_at_ms, None);
        assert_eq!(listed[1].remaining_ms, None);

        list_api_keys(
            &exec,
            ApiKeyListOptions {
                owner: Some(ApiKeyOwner::All),
                start: Some(1),
                limit: Some(2),
            },
            None,
        )
        .await
        .unwrap();
        list_api_keys(
            &exec,
            ApiKeyListOptions {
                owner: Some(ApiKeyOwner::Client(8)),
                ..ApiKeyListOptions::default()
            },
            None,
        )
        .await
        .unwrap();

        delete_api_key(&exec, 4, None).await.unwrap();

        let sent = exec.sent();
        assert_eq!(
            sent,
            vec![
                "apikeyadd scope=read",
                "apikeyadd scope=manage lifetime=0 cldbid=8",
                "apikeylist",
                "apikeylist cldbid=* start=1 duration=2",
                "apikeylist cldbid=8",
                "apikeydel id=4",
            ]
        );
        // Never send `-count` on any `apikeylist` request.
        assert!(sent.iter().all(|line| !line.contains("-count")));

        // 1281 maps to empty list for list_api_keys; non-1281 errors propagate.
        assert!(
            list_api_keys(
                &RecordingExec::refusing(ErrorCode::DatabaseEmptyResult.code()),
                ApiKeyListOptions::default(),
                None,
            )
            .await
            .unwrap()
            .is_empty()
        );
        assert!(
            list_api_keys(
                &RecordingExec::refusing(ErrorCode::PermissionsClientInsufficient.code()),
                ApiKeyListOptions::default(),
                None,
            )
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::PermissionsClientInsufficient)
        );
        // Missing required fields return NoDataError.
        assert!(matches!(
            add_api_key(
                &RecordingExec::empty(),
                ApiKeyScope::Read,
                ApiKeyOptions::default(),
                None,
            )
            .await,
            Err(Error::NoData(_))
        ));
    }

    #[test]
    fn parse_privilege_key_matches_js_number_token_type_semantics() {
        for raw in ["0.5", "-0.5", "2147483648", "Infinity", "-Infinity"] {
            let parsed = parse_privilege_key(&row(&[
                ("token", "t"),
                ("token_type", raw),
                ("token_id1", "6"),
                ("token_id2", "2"),
            ]));
            assert_eq!(parsed.server_group_id, None, "raw={raw:?}");
            assert_eq!(parsed.channel_group_id, None, "raw={raw:?}");
            assert_eq!(parsed.channel_id, None, "raw={raw:?}");
        }
        let hex_channel = parse_privilege_key(&row(&[
            ("token", "t"),
            ("token_type", "0x1"),
            ("token_id1", "5"),
            ("token_id2", "2"),
        ]));
        assert_eq!(hex_channel.key_type, 1);
        assert_eq!(hex_channel.server_group_id, None);
        assert_eq!(hex_channel.channel_group_id, Some(5));
        assert_eq!(hex_channel.channel_id, Some(2));
    }
}
