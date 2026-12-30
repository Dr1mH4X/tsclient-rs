//! Offline client database & custom client properties APIs —
//! mirrors `teamspeak-js/src/core/api/clients.ts`.

use std::collections::{HashMap, VecDeque};

use crate::Client;
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, ErrorCode, NoDataError};
use crate::core::helpers;

/// Default page size for `iterate_client_database` (matches `teamspeak-js` `DEFAULT_PAGE_SIZE = 100`).
pub const DEFAULT_CLIENT_DB_PAGE_SIZE: u64 = 100;

// ---- Client database types -------------------------------------------------

/// Persistent offline client database record (`clientdblist` / `clientdbinfo`).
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
    /// Query login name (`client_login_name`), only present on `clientdblist` rows.
    pub login_name: Option<String>,
    /// Avatar MD5 (`client_flag_avatar`), only present on `clientdbinfo`.
    pub avatar_hash: Option<String>,
    /// Total uploaded bytes (`client_total_bytes_uploaded`), only on `clientdbinfo`.
    pub total_bytes_uploaded: Option<u64>,
    /// Total downloaded bytes (`client_total_bytes_downloaded`), only on `clientdbinfo`.
    pub total_bytes_downloaded: Option<u64>,
    /// Uploaded bytes this month (`client_month_bytes_uploaded`), only on `clientdbinfo`.
    pub month_bytes_uploaded: Option<u64>,
    /// Downloaded bytes this month (`client_month_bytes_downloaded`), only on `clientdbinfo`.
    pub month_bytes_downloaded: Option<u64>,
}

/// `list_client_database` paging arguments (`clientdblist`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabasePageOptions {
    /// Start offset (`start`).
    pub start: Option<u64>,
    /// Maximum entries per page (`duration`).
    pub limit: Option<u64>,
}

/// Paging traversal config (aligned with `teamspeak-js` `PagingOptions`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PagingOptions {
    /// Records requested per page (`duration`), default `100`, must be `>= 1`.
    pub page_size: u64,
}

impl Default for PagingOptions {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_CLIENT_DB_PAGE_SIZE,
        }
    }
}

/// Editable offline client database properties (`clientdbedit`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabaseEditOptions {
    /// Client description (`client_description`); `Some("")` clears it, `None` omits it.
    pub description: Option<String>,
}

/// One client custom property (`custominfo` / `customset` / `tokencustomset`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct CustomProperty {
    pub ident: String,
    pub value: String,
}

/// Client custom property entry returned by `customsearch`.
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

// ---- Parsing & request builders --------------------------------------------

pub(crate) fn parse_database_entry(row: &HashMap<String, String>) -> ClientDatabaseEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let opt_u64 = |k: &str| row.get(k).map(|s| helpers::parse_js_u64_num(s));
    ClientDatabaseEntry {
        database_id: helpers::parse_u64(get("cldbid")),
        uid: get("client_unique_identifier").to_string(),
        nickname: get("client_nickname").to_string(),
        created_at_ms: crate::client::view::parse_timestamp_ms(get("client_created")),
        last_connected_at_ms: crate::client::view::parse_timestamp_ms(get("client_lastconnected")),
        total_connections: helpers::parse_js_u64_num(get("client_totalconnections")),
        description: get("client_description").to_string(),
        last_ip: get("client_lastip").to_string(),
        login_name: row.get("client_login_name").cloned(),
        avatar_hash: row.get("client_flag_avatar").cloned(),
        total_bytes_uploaded: opt_u64("client_total_bytes_uploaded"),
        total_bytes_downloaded: opt_u64("client_total_bytes_downloaded"),
        month_bytes_uploaded: opt_u64("client_month_bytes_uploaded"),
        month_bytes_downloaded: opt_u64("client_month_bytes_downloaded"),
    }
}

pub(crate) fn build_list_client_database_request(
    options: ClientDatabasePageOptions,
) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientDBList);
    if let Some(start) = options.start {
        req = req.param("start", start);
    }
    if let Some(limit) = options.limit {
        req = req.param("duration", limit);
    }
    req
}

/// Read one page of offline client database records (`clientdblist`); 1281 returns an empty list.
pub async fn list_client_database<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ClientDatabasePageOptions,
    command_options: Option<&CommandOptions>,
) -> Result<Vec<ClientDatabaseEntry>, Error> {
    let req = build_list_client_database_request(options);
    let rows = match client.send(req, command_options.cloned()).await {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(rows.iter().map(parse_database_entry).collect())
}

/// Lazy page iterator over the offline client database, matching upstream `iterateClientDatabase` / `pages()` termination:
/// - stop on server error 1281 (empty result) or an empty page;
/// - stop when the server returns a shorter page (a short first page alone does not stop it, so server-side cap truncation still works);
/// - stop when the next page's first `database_id` is not greater than the previous page's last, which protects against a server that ignores `start`.
pub struct ClientDatabasePager<'a, C: CommandExecutor + ?Sized = Client> {
    client: &'a C,
    page_size: u64,
    command_options: Option<CommandOptions>,
    start: u64,
    full_page: usize,
    last_db_id: Option<u64>,
    done: bool,
    buffered: VecDeque<ClientDatabaseEntry>,
}

impl<'a, C: CommandExecutor + ?Sized> ClientDatabasePager<'a, C> {
    pub(crate) fn new(
        client: &'a C,
        options: PagingOptions,
        command_options: Option<&CommandOptions>,
    ) -> Result<Self, Error> {
        if options.page_size == 0 {
            return Err(Error::Teamspeak(
                "a page size must be a positive integer".into(),
            ));
        }
        Ok(Self {
            client,
            page_size: options.page_size,
            command_options: command_options.cloned(),
            start: 0,
            full_page: 0,
            last_db_id: None,
            done: false,
            buffered: VecDeque::new(),
        })
    }

    /// Fetch the next page; returns `Ok(None)` when the traversal ends.
    pub async fn next_page(&mut self) -> Result<Option<Vec<ClientDatabaseEntry>>, Error> {
        if self.done {
            return Ok(None);
        }
        let entries = list_client_database(
            self.client,
            ClientDatabasePageOptions {
                start: Some(self.start),
                limit: Some(self.page_size),
            },
            self.command_options.as_ref(),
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

    /// Read the next database record, fetching the next page on demand.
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

    /// Consume the rest of the pager and return every remaining record.
    pub async fn collect_all(mut self) -> Result<Vec<ClientDatabaseEntry>, Error> {
        let mut all: Vec<ClientDatabaseEntry> = self.buffered.drain(..).collect();
        while let Some(mut page) = self.next_page().await? {
            all.append(&mut page);
        }
        Ok(all)
    }
}

/// Create an offline client database pager (aligned with upstream `iterateClientDatabase`); `page_size == 0` errors immediately.
pub fn iterate_client_database<'a, C: CommandExecutor + ?Sized>(
    client: &'a C,
    options: PagingOptions,
    command_options: Option<&CommandOptions>,
) -> Result<ClientDatabasePager<'a, C>, Error> {
    ClientDatabasePager::new(client, options, command_options)
}

pub(crate) fn build_find_client_database_request(pattern: &str, by_uid: bool) -> CommandRequest {
    CommandRequest::named(CommandName::ClientDBFind)
        .param("pattern", pattern)
        .flag("-uid", by_uid)
}

async fn find_client_database_inner<C: CommandExecutor + ?Sized>(
    client: &C,
    pattern: &str,
    by_uid: bool,
    options: Option<&CommandOptions>,
) -> Result<Vec<u64>, Error> {
    let req = build_find_client_database_request(pattern, by_uid);
    let rows = match client.send(req, options.cloned()).await {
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

/// Find offline client `cldbid`s by nickname wildcard (SQL `%`) (`clientdbfind`); 1281 returns an empty list.
pub async fn find_client_database<C: CommandExecutor + ?Sized>(
    client: &C,
    pattern: &str,
    options: Option<&CommandOptions>,
) -> Result<Vec<u64>, Error> {
    find_client_database_inner(client, pattern, false, options).await
}

/// Find offline client `cldbid`s by UID wildcard (SQL `LIKE`, `-uid`) (`clientdbfind -uid`); 1281 returns an empty list.
pub async fn find_client_database_by_uid<C: CommandExecutor + ?Sized>(
    client: &C,
    pattern: &str,
    options: Option<&CommandOptions>,
) -> Result<Vec<u64>, Error> {
    find_client_database_inner(client, pattern, true, options).await
}

/// Read the full database record for one offline client (`clientdbinfo`).
pub async fn get_client_database_info<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<ClientDatabaseEntry, Error> {
    let req = CommandRequest::named(CommandName::ClientDBInfo).param("cldbid", client_db_id);
    let rows = client.send(req, options.cloned()).await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("clientdbinfo")))?;
    let mut entry = parse_database_entry(first);
    entry.database_id = client_db_id;
    Ok(entry)
}

pub(crate) fn build_edit_client_database_request(
    client_db_id: u64,
    edit: &ClientDatabaseEditOptions,
) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientDBEdit).param("cldbid", client_db_id);
    if let Some(ref desc) = edit.description {
        req = req.param("client_description", desc.as_str());
    }
    req
}

/// Edit an offline client database record (`clientdbedit`).
pub async fn edit_client_database<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    edit: &ClientDatabaseEditOptions,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_edit_client_database_request(client_db_id, edit);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Permanently delete an offline client database record (`clientdbdelete`).
pub async fn delete_client_database<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ClientDBDelete).param("cldbid", client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

// ---- Custom properties -----------------------------------------------------

/// Set or overwrite client custom properties (`customset`).
pub async fn set_custom_property<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    ident: &str,
    value: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::CustomSet)
        .param("cldbid", client_db_id)
        .param("ident", ident)
        .param("value", value);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Delete client custom properties (`customdelete`).
pub async fn delete_custom_property<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    ident: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::CustomDelete)
        .param("cldbid", client_db_id)
        .param("ident", ident);
    client.send(req, options.cloned()).await?;
    Ok(())
}

pub(crate) fn parse_custom_properties(rows: &[HashMap<String, String>]) -> Vec<CustomProperty> {
    rows.iter()
        .map(|row| CustomProperty {
            ident: row.get("ident").cloned().unwrap_or_default(),
            value: row.get("value").cloned().unwrap_or_default(),
        })
        .collect()
}

/// Read all custom properties of a client (`custominfo`); the server reports 512 or 1281 when there are none, both mapped to `Ok(vec![])`.
pub async fn list_custom_properties<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<Vec<CustomProperty>, Error> {
    let req = CommandRequest::named(CommandName::CustomInfo).param("cldbid", client_db_id);
    let rows = match client.send(req, options.cloned()).await {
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

/// Search all client custom properties by key `ident` and value wildcard `pattern` (`customsearch`); 1281 returns an empty list.
pub async fn find_custom_property<C: CommandExecutor + ?Sized>(
    client: &C,
    ident: &str,
    pattern: &str,
    options: Option<&CommandOptions>,
) -> Result<Vec<CustomPropertyMatch>, Error> {
    let req = CommandRequest::named(CommandName::CustomSearch)
        .param("ident", ident)
        .param("pattern", pattern);
    let rows = match client.send(req, options.cloned()).await {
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
    use crate::core::command::encode_request;
    use std::sync::Mutex;

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<MockReply>>,
    }

    impl FakeExec {
        fn with_responses(
            responses: impl IntoIterator<Item = Result<Vec<HashMap<String, String>>, Error>>,
        ) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
                responses: Mutex::new(responses.into_iter().collect()),
            }
        }

        fn ok_empty() -> Self {
            Self::with_responses([])
        }

        fn lines(&self) -> Vec<String> {
            self.lines.lock().expect("lines lock").clone()
        }

        fn last_line(&self) -> String {
            self.lines
                .lock()
                .expect("lines lock")
                .last()
                .cloned()
                .expect("at least one command sent")
        }

        fn options(&self) -> Vec<Option<CommandOptions>> {
            self.options.lock().expect("options lock").clone()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, helpers::hash_password)?;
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
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn page(ids: &[u64]) -> Vec<HashMap<String, String>> {
        ids.iter()
            .map(|id| {
                row(&[
                    ("cldbid", &id.to_string()),
                    ("client_nickname", &format!("c{id}")),
                ])
            })
            .collect()
    }

    fn server_error(code: ErrorCode) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: "refused".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    #[tokio::test]
    async fn list_client_database_never_sends_count_and_parses_entries() {
        let exec = FakeExec::with_responses([
            Ok(vec![row(&[
                ("cldbid", "3"),
                ("client_login_name", "svc"),
                ("client_nickname", "admin"),
            ])]),
            Ok(Vec::new()),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
        ]);

        let list_entries = list_client_database(&exec, ClientDatabasePageOptions::default(), None)
            .await
            .expect("default list_client_database");
        assert_eq!(exec.last_line(), "clientdblist");
        assert!(!exec.last_line().contains("-count"));
        assert_eq!(list_entries.len(), 1);
        assert_eq!(list_entries[0].database_id, 3);
        assert_eq!(list_entries[0].login_name.as_deref(), Some("svc"));
        assert_eq!(list_entries[0].avatar_hash, None);
        assert_eq!(list_entries[0].total_bytes_uploaded, None);

        list_client_database(
            &exec,
            ClientDatabasePageOptions {
                start: Some(10),
                limit: Some(50),
            },
            None,
        )
        .await
        .expect("paged list_client_database");
        assert_eq!(exec.last_line(), "clientdblist start=10 duration=50");
        assert!(!exec.last_line().contains("-count"));

        assert!(
            list_client_database(&exec, ClientDatabasePageOptions::default(), None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn iterate_client_database_walks_pages_and_forwards_command_options() {
        let empty = FakeExec::ok_empty();
        assert!(iterate_client_database(&empty, PagingOptions { page_size: 0 }, None).is_err());

        // Stops on 1281 and forwards CommandOptions to every page.
        let exec = FakeExec::with_responses([
            Ok(page(&[1, 2])),
            Ok(page(&[3, 4])),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
        ]);
        let cmd_opts = CommandOptions {
            timeout_ms: Some(1234),
            ..CommandOptions::default()
        };
        let ids: Vec<u64> =
            iterate_client_database(&exec, PagingOptions { page_size: 2 }, Some(&cmd_opts))
                .expect("valid pager")
                .collect_all()
                .await
                .expect("collect pages")
                .into_iter()
                .map(|e| e.database_id)
                .collect();
        assert_eq!(ids, vec![1, 2, 3, 4]);
        assert_eq!(
            exec.lines(),
            vec![
                "clientdblist start=0 duration=2",
                "clientdblist start=2 duration=2",
                "clientdblist start=4 duration=2",
            ]
        );
        assert_eq!(
            exec.options()
                .iter()
                .map(|o| o.as_ref().and_then(|c| c.timeout_ms))
                .collect::<Vec<_>>(),
            vec![Some(1234), Some(1234), Some(1234)]
        );

        // Short first page asks again (handles server-side page capping), stops on shorter subsequent page.
        let capped =
            FakeExec::with_responses([Ok(page(&[1, 2])), Ok(page(&[3, 4])), Ok(page(&[5]))]);
        let capped_ids: Vec<u64> = iterate_client_database(&capped, PagingOptions::default(), None)
            .expect("capped pager")
            .collect_all()
            .await
            .expect("collect capped")
            .into_iter()
            .map(|e| e.database_id)
            .collect();
        assert_eq!(capped_ids, vec![1, 2, 3, 4, 5]);
        assert_eq!(
            capped.lines(),
            vec![
                "clientdblist start=0 duration=100",
                "clientdblist start=2 duration=100",
                "clientdblist start=4 duration=100",
            ]
        );

        // Stagnant start protection stops when next page does not advance database_id.
        let stagnant = FakeExec::with_responses([Ok(page(&[1, 2])), Ok(page(&[1, 2]))]);
        let stagnant_ids: Vec<u64> =
            iterate_client_database(&stagnant, PagingOptions { page_size: 2 }, None)
                .expect("stagnant pager")
                .collect_all()
                .await
                .expect("collect stagnant")
                .into_iter()
                .map(|e| e.database_id)
                .collect();
        assert_eq!(stagnant_ids, vec![1, 2]);
        assert_eq!(stagnant.lines().len(), 2);
    }

    #[tokio::test]
    async fn client_db_find_info_edit_delete_encode_and_parse_wire_format() {
        let exec = FakeExec::with_responses([
            Ok(vec![row(&[("cldbid", "11")]), row(&[("cldbid", "12")])]),
            Ok(vec![row(&[("cldbid", "14")])]),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Ok(vec![row(&[
                ("cldbid", "0"),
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
            ])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        assert_eq!(
            find_client_database(&exec, "Alice%", None)
                .await
                .expect("find_client_database"),
            vec![11, 12]
        );
        assert_eq!(exec.last_line(), "clientdbfind pattern=Alice%");

        assert_eq!(
            find_client_database_by_uid(&exec, "Q/vfU/I2Vc%", None)
                .await
                .expect("find_client_database_by_uid"),
            vec![14]
        );
        assert_eq!(
            exec.last_line(),
            "clientdbfind pattern=Q\\/vfU\\/I2Vc% -uid"
        );

        assert!(
            find_client_database(&exec, "nobody", None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );

        let info = get_client_database_info(&exec, 14, None)
            .await
            .expect("get_client_database_info");
        assert_eq!(exec.last_line(), "clientdbinfo cldbid=14");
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

        assert!(matches!(
            get_client_database_info(&exec, 14, None).await,
            Err(Error::NoData(_))
        ));

        edit_client_database(
            &exec,
            14,
            &ClientDatabaseEditOptions {
                description: Some("VIP member".into()),
            },
            None,
        )
        .await
        .expect("edit_client_database");
        assert_eq!(
            exec.last_line(),
            "clientdbedit cldbid=14 client_description=VIP\\smember"
        );

        edit_client_database(
            &exec,
            14,
            &ClientDatabaseEditOptions {
                description: Some(String::new()),
            },
            None,
        )
        .await
        .expect("edit_client_database clear");
        assert_eq!(
            exec.last_line(),
            "clientdbedit cldbid=14 client_description="
        );

        delete_client_database(&exec, 14, None)
            .await
            .expect("delete_client_database");
        assert_eq!(exec.last_line(), "clientdbdelete cldbid=14");
    }

    #[tokio::test]
    async fn custom_property_apis_encode_parse_and_handle_empty_errors() {
        let exec = FakeExec::with_responses([
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![
                row(&[("cldbid", "1"), ("ident", "zz_a"), ("value", "hello world")]),
                row(&[("ident", "zz_pipe"), ("value", "a|b")]),
            ]),
            Err(server_error(ErrorCode::ClientInvalidID)),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Ok(vec![
                row(&[("cldbid", "13"), ("ident", "q"), ("value", "a")]),
                row(&[("cldbid", "14"), ("ident", "q"), ("value", "b")]),
            ]),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
        ]);

        set_custom_property(&exec, 8, "forum_nickname", "John Doe", None)
            .await
            .expect("set_custom_property");
        assert_eq!(
            exec.last_line(),
            "customset cldbid=8 ident=forum_nickname value=John\\sDoe"
        );

        delete_custom_property(&exec, 8, "forum_nickname", None)
            .await
            .expect("delete_custom_property");
        assert_eq!(
            exec.last_line(),
            "customdelete cldbid=8 ident=forum_nickname"
        );

        let listed = list_custom_properties(&exec, 8, None)
            .await
            .expect("list_custom_properties");
        assert_eq!(exec.last_line(), "custominfo cldbid=8");
        assert_eq!(
            listed,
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

        assert!(
            list_custom_properties(&exec, 999, None)
                .await
                .expect("512 -> empty")
                .is_empty()
        );
        assert!(
            list_custom_properties(&exec, 999, None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );

        let matches = find_custom_property(&exec, "forum_nickname", "%Doe%", None)
            .await
            .expect("find_custom_property");
        assert_eq!(
            exec.last_line(),
            "customsearch ident=forum_nickname pattern=%Doe%"
        );
        assert_eq!(
            matches,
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

        assert!(
            find_custom_property(&exec, "q", "%none%", None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
    }
}
