//! Command tracking & return_code — mirrors `teamspeak-js/src/client/commands.ts`
//! and `teamspeak-js/src/core/command/responses.ts`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use tokio::sync::oneshot;

use crate::Error;
use crate::core::command::{
    CorrelatedResponseSpec as CoreCorrelatedSpec, ResponseSpec as CoreResponseSpec, parse_command,
};

#[derive(Debug, Clone)]
pub struct CommandResult {
    pub err: Option<Error>,
    pub data: Vec<HashMap<String, String>>,
}

/// Correlated notification answer specification for commands answered by a notification
/// echoing a request parameter (or the client-assigned `return_code`) regardless of arrival
/// order relative to the command's `error` line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CorrelatedSpec {
    pub notifications: &'static [&'static str],
    /// Request parameter echoed by the notification (`"return_code"` uses the tracker's `rc`).
    pub key: &'static str,
    /// Optional notification carrying a failure status (`status != "0"` -> [`Error::ServerError`]).
    pub failure: Option<&'static str>,
    /// When `true`, the correlated notification settles the command without waiting for `error`.
    pub ends_command: bool,
}

/// Response attribution rules for a voice-protocol command — mirrors `teamspeak-js` `ResponseSpec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseSpec {
    /// Inline notification names sent before the command's `error`.
    pub notifications: &'static [&'static str],
    /// Keep only notification rows whose `invokerid` equals this client's own `clid`.
    pub own_rows_only: bool,
    /// Optional request parameters echoed on inline notification rows (`cid`, `clid`, `cluid`, `cldbid`, `sgid`, `cgid`).
    pub echo_keys: &'static [&'static str],
    /// Optional correlated notification spec matched by echoed parameter value.
    pub correlated: Option<CorrelatedSpec>,
}

const fn inline_spec(notifications: &'static [&'static str]) -> ResponseSpec {
    ResponseSpec {
        notifications,
        own_rows_only: false,
        echo_keys: &[],
        correlated: None,
    }
}

const fn echoing_spec(
    notifications: &'static [&'static str],
    echo_keys: &'static [&'static str],
) -> ResponseSpec {
    ResponseSpec {
        notifications,
        own_rows_only: false,
        echo_keys,
        correlated: None,
    }
}

const fn correlated_spec(
    notifications: &'static [&'static str],
    key: &'static str,
    failure: Option<&'static str>,
    ends_command: bool,
) -> ResponseSpec {
    ResponseSpec {
        notifications: &[],
        own_rows_only: false,
        echo_keys: &[],
        correlated: Some(CorrelatedSpec {
            notifications,
            key,
            failure,
            ends_command,
        }),
    }
}

/// Look up the response attribution rules for `command`, mirroring `teamspeak-js`'s `RESPONSES` table.
pub fn response_spec(command: &str) -> Option<ResponseSpec> {
    match command {
        "apikeyadd" => Some(inline_spec(&["notifyapikeyadd"])),
        "apikeylist" => Some(inline_spec(&["notifyapikeylist"])),
        "banfind" => Some(inline_spec(&["notifybanfind"])),
        "banlist" => Some(inline_spec(&["notifybanlist"])),
        "channelclientpermlist" => Some(echoing_spec(
            &["notifychannelclientpermlist"],
            &["cid", "cldbid"],
        )),
        "channelcreate" => Some(ResponseSpec {
            notifications: &["notifychannelcreated"],
            own_rows_only: true,
            echo_keys: &[],
            correlated: None,
        }),
        "channelgetdescription" => Some(echoing_spec(&["notifychanneledited"], &["cid"])),
        "channelgroupadd" | "channelgroupcopy" | "channelgrouplist" => {
            Some(inline_spec(&["notifychannelgrouplist"]))
        }
        "channelgroupclientlist" => Some(echoing_spec(
            &["notifychannelgroupclientlist"],
            &["cid", "cldbid", "cgid"],
        )),
        "channelgrouppermlist" => Some(echoing_spec(&["notifychannelgrouppermlist"], &["cgid"])),
        "channelpermlist" => Some(echoing_spec(&["notifychannelpermlist"], &["cid"])),
        "clientdbfind" => Some(inline_spec(&["notifyclientdbfind"])),
        "clientdblist" => Some(inline_spec(&["notifyclientdblist"])),
        "clientgetdbidfromuid" => Some(echoing_spec(&["notifyclientdbidfromuid"], &["cluid"])),
        "clientgetids" => Some(echoing_spec(&["notifyclientids"], &["cluid"])),
        "clientgetnamefromdbid" => Some(echoing_spec(&["notifyclientnamefromdbid"], &["cldbid"])),
        "clientgetnamefromuid" => Some(echoing_spec(&["notifyclientnamefromuid"], &["cluid"])),
        "clientgetuidfromclid" => Some(echoing_spec(&["notifyclientuidfromclid"], &["clid"])),
        "clientgetvariables" => Some(correlated_spec(
            &["notifyclientupdated"],
            "clid",
            None,
            false,
        )),
        "clientsetserverquerylogin" => Some(inline_spec(&["notifyclientserverqueryloginpassword"])),
        "clientpermlist" => Some(echoing_spec(&["notifyclientpermlist"], &["cldbid"])),
        "complainlist" => Some(echoing_spec(&["notifycomplainlist"], &["tcldbid"])),
        "getconnectioninfo" => Some(correlated_spec(
            &["notifyconnectioninfo"],
            "clid",
            None,
            false,
        )),
        "ftgetfileinfo" => Some(echoing_spec(&["notifyfileinfo"], &["cid"])),
        "ftgetfilelist" => Some(echoing_spec(&["notifyfilelist"], &["cid"])),
        "ftinitdownload" => Some(correlated_spec(
            &["notifystartdownload", "notifystatusfiletransfer"],
            "clientftfid",
            Some("notifystatusfiletransfer"),
            false,
        )),
        "ftinitupload" => Some(correlated_spec(
            &["notifystartupload", "notifystatusfiletransfer"],
            "clientftfid",
            Some("notifystatusfiletransfer"),
            false,
        )),
        "ftlist" => Some(inline_spec(&["notifyfiletransferlist"])),
        "logview" => Some(inline_spec(&["notifyserverlog"])),
        "messageget" => Some(echoing_spec(&["notifymessage"], &["msgid"])),
        "messagelist" => Some(inline_spec(&["notifymessagelist"])),
        "permfind" => Some(inline_spec(&["notifypermfind"])),
        "permget" => Some(inline_spec(&["notifypermget"])),
        "permissionlist" => Some(inline_spec(&["notifypermissionlist"])),
        "permoverview" => Some(inline_spec(&["notifypermoverview"])),
        "permreset" => Some(inline_spec(&["notifytokenadd"])),
        "privilegekeyadd" | "tokenadd" => Some(inline_spec(&["notifytokenadd"])),
        "privilegekeylist" | "tokenlist" => Some(inline_spec(&["notifytokenlist"])),
        "s3ft_getpresignedurl" => Some(correlated_spec(
            &["notify_presigned_urls"],
            "return_code",
            None,
            false,
        )),
        "s3ft_deletefile" | "s3ft_deletefiles" => Some(correlated_spec(
            &["notify_s3ft_delete"],
            "return_code",
            None,
            true,
        )),
        "s3ft_list_files" => Some(correlated_spec(
            &["notify_s3ft_file_list"],
            "return_code",
            None,
            false,
        )),
        "s3ft_renamefile" | "s3ft_renamefiles" => Some(correlated_spec(
            &["notify_s3ft_rename"],
            "return_code",
            None,
            true,
        )),
        "s3ft_upload_done_notification" => Some(correlated_spec(
            &["notify_s3ft_upload_done"],
            "return_code",
            None,
            true,
        )),
        "servergetvariables" => Some(inline_spec(&["notifyserverupdated"])),
        "servergroupadd" | "servergroupcopy" | "servergrouplist" => {
            Some(inline_spec(&["notifyservergrouplist"]))
        }
        "servergroupclientlist" => Some(echoing_spec(&["notifyservergroupclientlist"], &["sgid"])),
        "servergrouppermlist" => Some(echoing_spec(&["notifyservergrouppermlist"], &["sgid"])),
        "servergroupsbyclientid" => {
            Some(echoing_spec(&["notifyservergroupsbyclientid"], &["cldbid"]))
        }
        "serverrequestconnectioninfo" => Some(inline_spec(&["notifyserverconnectioninfo"])),
        "servertemppasswordlist" => Some(inline_spec(&["notifyservertemppasswordlist"])),
        "setupstream" => Some(correlated_spec(
            &["notifystreamstarted"],
            "return_code",
            None,
            false,
        )),
        _ => None,
    }
}

struct BufferedRow {
    /// `None` for nameless data rows; `Some(notification_name)` for notification or named rows.
    source: Option<String>,
    params: HashMap<String, String>,
}

struct TrackedInlineSpec {
    notifications: Vec<Cow<'static, str>>,
    own_rows_only: bool,
    echo: Vec<(Cow<'static, str>, String)>,
}

struct TrackedCorrelatedSpec {
    notifications: Vec<Cow<'static, str>>,
    key: Cow<'static, str>,
    failure: Option<Cow<'static, str>>,
    ends_command: bool,
}

impl From<CorrelatedSpec> for TrackedCorrelatedSpec {
    fn from(s: CorrelatedSpec) -> Self {
        Self {
            notifications: s.notifications.iter().copied().map(Cow::Borrowed).collect(),
            key: Cow::Borrowed(s.key),
            failure: s.failure.map(Cow::Borrowed),
            ends_command: s.ends_command,
        }
    }
}

impl From<&CoreCorrelatedSpec> for TrackedCorrelatedSpec {
    fn from(s: &CoreCorrelatedSpec) -> Self {
        Self {
            notifications: s.notifications.clone(),
            key: s.key.clone(),
            failure: s.failure.clone(),
            ends_command: s.ends_command,
        }
    }
}

struct CorrelatedPending {
    spec: TrackedCorrelatedSpec,
    correlation: String,
    rows: Vec<HashMap<String, String>>,
    settled_ok: bool,
}

/// Tracks in-flight commands by `return_code`.
///
/// The TS3/TS5/TS6 server sends a "welcome sequence" of unsolicited data
/// immediately after the connection handshake (`channellist`,
/// `notifycliententerview`, etc.), terminated by `channellistfinished`.
///
/// All inline row buffering is gated on `welcome_complete`, set when
/// `channellistfinished` arrives (aligned with `teamspeak-js`).
///
/// Each inline `return_code` owns its own row bucket and rows go to the oldest
/// unresolved inline command in `order`, so a stale or untracked `error` never
/// wipes rows belonging to a live command. Notification rows are tagged with
/// their source notification name and filtered on `resolve` against `ResponseSpec`
/// (`notifications`, `own_rows_only`, `echo_key`). Correlated commands
/// (`setupstream`, `ftinitupload`, `ftinitdownload`, `clientgetvariables`,
/// `getconnectioninfo`, `s3ft_*`) match echoed parameters independently of
/// whether the notification beats or follows the `error` line.
pub struct CommandTracker {
    pending: HashMap<i32, oneshot::Sender<CommandResult>>,
    /// Non-correlated return_codes in send order, including commands the caller gave up on.
    order: VecDeque<i32>,
    /// Tagged rows per inline return_code; only the head of `order` receives new rows.
    rows: HashMap<i32, Vec<BufferedRow>>,
    /// return_codes whose caller gave up (timeout or send failure).
    abandoned: HashSet<i32>,
    /// Inline response matching rules by return_code.
    inline_specs: HashMap<i32, TrackedInlineSpec>,
    /// Correlated commands matched by echoed parameter value, ordered by rc for FIFO matching.
    correlated: BTreeMap<i32, CorrelatedPending>,
    /// Local client ID (`clid`), used to filter `own_rows_only` responses by `invokerid`.
    own_clid: i32,
    next_rc: i32,
    welcome_complete: bool,
}

impl CommandTracker {
    pub fn new() -> Self {
        Self {
            pending: HashMap::new(),
            order: VecDeque::new(),
            rows: HashMap::new(),
            abandoned: HashSet::new(),
            inline_specs: HashMap::new(),
            correlated: BTreeMap::new(),
            own_clid: 0,
            next_rc: 0,
            welcome_complete: false,
        }
    }

    pub fn set_own_client_id(&mut self, clid: i32) {
        self.own_clid = clid;
    }

    fn allocate_pending(&mut self) -> (i32, oneshot::Receiver<CommandResult>) {
        self.next_rc += 1;
        let rc = self.next_rc;
        let (tx, rx) = oneshot::channel();
        self.pending.insert(rc, tx);
        (rc, rx)
    }

    #[cfg(test)]
    pub fn register(&mut self) -> (i32, oneshot::Receiver<CommandResult>) {
        self.register_with_spec(None, None, Vec::new())
    }

    pub fn register_with_spec(
        &mut self,
        spec: Option<ResponseSpec>,
        correlation: Option<String>,
        echo: Vec<(&'static str, String)>,
    ) -> (i32, oneshot::Receiver<CommandResult>) {
        let tracked_corr = spec
            .and_then(|s| s.correlated)
            .map(TrackedCorrelatedSpec::from);
        let tracked_inline = spec.map(|s| TrackedInlineSpec {
            notifications: s.notifications.iter().copied().map(Cow::Borrowed).collect(),
            own_rows_only: s.own_rows_only,
            echo: echo
                .into_iter()
                .map(|(k, v)| (Cow::Borrowed(k), v))
                .collect(),
        });
        self.register_tracked(tracked_corr, tracked_inline, correlation)
    }

    fn register_tracked(
        &mut self,
        corr_spec: Option<TrackedCorrelatedSpec>,
        inline_spec: Option<TrackedInlineSpec>,
        mut correlation: Option<String>,
    ) -> (i32, oneshot::Receiver<CommandResult>) {
        let (rc, rx) = self.allocate_pending();
        if let Some(corr_spec) = corr_spec {
            if corr_spec.key == "return_code" {
                correlation = Some(rc.to_string());
            }
            if let Some(correlation) = correlation {
                self.correlated.insert(
                    rc,
                    CorrelatedPending {
                        spec: corr_spec,
                        correlation,
                        rows: Vec::new(),
                        settled_ok: false,
                    },
                );
                return (rc, rx);
            }
        }
        if let Some(inline) = inline_spec {
            self.inline_specs.insert(rc, inline);
        }
        self.order.push_back(rc);
        self.rows.insert(rc, Vec::new());
        (rc, rx)
    }

    pub fn register_command(&mut self, command: &str) -> (i32, oneshot::Receiver<CommandResult>) {
        self.register_command_with_spec(command, None)
    }

    /// Register a command with an optional explicit [`CoreResponseSpec`] (from `with_voice_response`),
    /// falling back to the built-in `response_spec()` table when `custom_spec` is `None`.
    pub fn register_command_with_spec(
        &mut self,
        command: &str,
        custom_spec: Option<&CoreResponseSpec>,
    ) -> (i32, oneshot::Receiver<CommandResult>) {
        let first_row = command.split('|').next().unwrap_or(command);
        let parsed = parse_command(first_row);
        if let Some(custom) = custom_spec {
            let corr_spec = custom.correlated.as_ref().map(TrackedCorrelatedSpec::from);
            let correlation = corr_spec.as_ref().and_then(|c| {
                if c.key == "return_code" {
                    None
                } else {
                    parsed
                        .as_ref()
                        .and_then(|p| p.params.get(c.key.as_ref()).cloned())
                }
            });
            let echo = custom
                .echo_key
                .as_ref()
                .and_then(|key| {
                    parsed
                        .as_ref()
                        .and_then(|p| p.params.get(key.as_ref()))
                        .map(|val| (key.clone(), val.clone()))
                })
                .into_iter()
                .collect();
            let inline = TrackedInlineSpec {
                notifications: custom.notifications.clone(),
                own_rows_only: custom.own_rows_only,
                echo,
            };
            return self.register_tracked(corr_spec, Some(inline), correlation);
        }
        let cmd_name = parsed
            .as_ref()
            .map(|c| c.name.as_str())
            .unwrap_or_else(|| first_row.split_whitespace().next().unwrap_or(""));
        let spec = response_spec(cmd_name);
        let correlation = spec.and_then(|s| s.correlated).and_then(|c| {
            if c.key == "return_code" {
                None
            } else {
                parsed.as_ref().and_then(|p| p.params.get(c.key).cloned())
            }
        });
        let echo = spec
            .map(|s| {
                s.echo_keys
                    .iter()
                    .filter_map(|&key| {
                        parsed
                            .as_ref()
                            .and_then(|p| p.params.get(key))
                            .map(|val| (key, val.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        self.register_with_spec(spec, correlation, echo)
    }

    fn expects_inline(&self, name: &str) -> bool {
        self.inline_specs
            .values()
            .any(|meta| meta.notifications.iter().any(|n| n.as_ref() == name))
    }

    #[cfg(test)]
    pub fn buffer_notification(&mut self, name: &str, params: HashMap<String, String>) {
        self.buffer_notification_rows(name, std::slice::from_ref(&params));
    }

    /// Offer all rows belonging to a single notification command line at once so
    /// multi-row correlated notifications (e.g. `notify_presigned_urls return_code=1|url=...`)
    /// settle with every row intact rather than settling on row 0.
    pub fn buffer_notification_rows(&mut self, name: &str, rows: &[HashMap<String, String>]) {
        if rows.is_empty() {
            return;
        }
        if self.offer_correlated_rows(name, rows) {
            return;
        }
        if !self.welcome_complete || self.pending.is_empty() || !self.expects_inline(name) {
            return;
        }
        if let Some(rc) = self.order.front().copied() {
            let bucket = self.rows.entry(rc).or_default();
            for params in rows {
                bucket.push(BufferedRow {
                    source: Some(name.to_string()),
                    params: params.clone(),
                });
            }
        }
    }

    /// Offer all rows of a single notification packet to correlated in-flight commands.
    pub fn offer_correlated_rows(&mut self, name: &str, rows: &[HashMap<String, String>]) -> bool {
        if self.correlated.is_empty() || rows.is_empty() {
            return false;
        }
        let mut matched_any = false;
        let mut to_settle: Vec<i32> = Vec::new();
        for params in rows {
            let matched_rc = self.correlated.iter().find_map(|(&rc, entry)| {
                if !entry.spec.notifications.iter().any(|n| n.as_ref() == name) {
                    return None;
                }
                let value = params.get(entry.spec.key.as_ref())?.as_str();
                (value == entry.correlation.as_str()).then_some(rc)
            });
            let Some(rc) = matched_rc else {
                continue;
            };
            matched_any = true;

            let is_failure = self.correlated.get(&rc).is_some_and(|entry| {
                entry.spec.failure.as_deref() == Some(name)
                    && params.get("status").map(String::as_str).unwrap_or("0") != "0"
            });
            if is_failure {
                self.correlated.remove(&rc);
                to_settle.retain(|&id| id != rc);
                let code =
                    crate::core::errors::parse_error_code(params.get("status").map(String::as_str));
                let err = Error::ServerError {
                    id: code.to_string(),
                    server_message: params.get("msg").cloned().unwrap_or_default(),
                    extra_message: params.get("extra_msg").filter(|s| !s.is_empty()).cloned(),
                    failed_permission_id: crate::core::errors::parse_uint32_strict(
                        params.get("failed_permid").map(String::as_str),
                    ),
                    failed_permission: params
                        .get("failed_permission")
                        .filter(|s| !s.is_empty())
                        .cloned(),
                };
                if let Some(sender) = self.pending.remove(&rc) {
                    let _ = sender.send(CommandResult {
                        err: Some(err),
                        data: Vec::new(),
                    });
                }
                continue;
            }

            let should_settle = {
                let entry = self
                    .correlated
                    .get_mut(&rc)
                    .expect("matched correlated entry must still exist");
                entry.rows.push(params.clone());
                entry.settled_ok || entry.spec.ends_command
            };
            if should_settle && !to_settle.contains(&rc) {
                to_settle.push(rc);
            }
        }

        for rc in to_settle {
            let rows = self
                .correlated
                .remove(&rc)
                .map(|entry| entry.rows)
                .unwrap_or_default();
            if let Some(sender) = self.pending.remove(&rc) {
                let _ = sender.send(CommandResult {
                    err: None,
                    data: rows,
                });
            }
        }
        matched_any
    }

    /// The caller stopped waiting for `rc`. Keep the slot in `order` until the
    /// server's `error` line for it arrives (or a later command resolves past
    /// it), so in-flight rows are not misattributed to the next command.
    pub fn unregister(&mut self, rc: i32) {
        if self.correlated.remove(&rc).is_some() {
            self.pending.remove(&rc);
            return;
        }
        if self.pending.remove(&rc).is_some() {
            self.abandoned.insert(rc);
        }
    }

    /// Remove a request which never reached the transport; no late reply is expected.
    pub fn discard_unsent(&mut self, rc: i32) {
        self.pending.remove(&rc);
        self.order.retain(|id| *id != rc);
        self.rows.remove(&rc);
        self.inline_specs.remove(&rc);
        self.abandoned.remove(&rc);
        self.correlated.remove(&rc);
    }

    pub fn signal_welcome_complete(&mut self) {
        self.welcome_complete = true;
        for rows in self.rows.values_mut() {
            rows.clear();
        }
    }

    pub fn buffer(&mut self, params: HashMap<String, String>) {
        if !self.welcome_complete {
            return;
        }
        if self.pending.is_empty() {
            return;
        }
        if let Some(rc) = self.order.front().copied() {
            self.rows.entry(rc).or_default().push(BufferedRow {
                source: None,
                params,
            });
        }
    }

    /// Buffer a named non-notification command row (e.g. post-welcome `channellist` or unknown
    /// named command) tagged with its command name so it only answers a `ResponseSpec` that declared it.
    pub fn buffer_named(&mut self, name: &str, params: HashMap<String, String>) {
        if !self.welcome_complete || self.pending.is_empty() || !self.expects_inline(name) {
            return;
        }
        if let Some(rc) = self.order.front().copied() {
            self.rows.entry(rc).or_default().push(BufferedRow {
                source: Some(name.to_string()),
                params,
            });
        }
    }

    fn resolve_correlated(&mut self, rc: i32, err: Option<Error>) {
        if err.is_some() {
            self.correlated.remove(&rc);
            if let Some(sender) = self.pending.remove(&rc) {
                let _ = sender.send(CommandResult {
                    err,
                    data: Vec::new(),
                });
            }
            return;
        }
        let has_rows = self
            .correlated
            .get(&rc)
            .is_some_and(|entry| !entry.rows.is_empty());
        if has_rows {
            let rows = self
                .correlated
                .remove(&rc)
                .map(|entry| entry.rows)
                .unwrap_or_default();
            if let Some(sender) = self.pending.remove(&rc) {
                let _ = sender.send(CommandResult {
                    err: None,
                    data: rows,
                });
            }
            return;
        }
        if self.pending.contains_key(&rc) {
            if let Some(entry) = self.correlated.get_mut(&rc) {
                entry.settled_ok = true;
            }
        } else {
            self.correlated.remove(&rc);
        }
    }

    pub fn resolve(&mut self, rc: i32, err: Option<Error>) {
        if self.correlated.contains_key(&rc) {
            self.resolve_correlated(rc, err);
            return;
        }
        // The server answers in order, so an abandoned command ahead of `rc`
        // that is still unresolved never received a reply: the rows buffered for
        // it actually belong to `rc` and must be carried over.
        let mut raw_rows: Vec<BufferedRow> = Vec::new();
        while let Some(front) = self.order.front().copied() {
            if front == rc || self.pending.contains_key(&front) {
                break;
            }
            self.order.pop_front();
            self.abandoned.remove(&front);
            self.inline_specs.remove(&front);
            if let Some(mut carried) = self.rows.remove(&front) {
                raw_rows.append(&mut carried);
            }
        }

        self.order.retain(|queued| *queued != rc);
        self.abandoned.remove(&rc);
        let meta = self.inline_specs.remove(&rc);
        if let Some(mut own) = self.rows.remove(&rc) {
            raw_rows.append(&mut own);
        }

        let own_clid_str = self.own_clid.to_string();
        let data: Vec<HashMap<String, String>> = raw_rows
            .into_iter()
            .filter(|row| row_answers(meta.as_ref(), row, &own_clid_str))
            .map(|row| row.params)
            .collect();

        if let Some(sender) = self.pending.remove(&rc) {
            let _ = sender.send(CommandResult { err, data });
        }
    }

    /// The server answered a command that carries no `return_code` (a command
    /// sent without one). Such a command never contributed rows, so there is
    /// nothing to discard — in particular this must not clear a live command's
    /// rows.
    pub fn on_untracked_reply(&mut self) {}

    /// Forget every pending command and fail it with `err`.
    /// `next_rc` stays monotonic across resets so late replies from an earlier
    /// connection can never collide with new commands.
    pub fn reset(&mut self, err: Error) {
        self.inline_specs.clear();
        for (_, sender) in self.pending.drain() {
            let _ = sender.send(CommandResult {
                err: Some(err.clone()),
                data: Vec::new(),
            });
        }
        self.order.clear();
        self.rows.clear();
        self.abandoned.clear();
        self.correlated.clear();
        self.welcome_complete = false;
    }

    #[cfg(test)]
    pub(crate) fn is_pending(&self, rc: i32) -> bool {
        self.pending.contains_key(&rc)
    }

    #[cfg(test)]
    pub(crate) fn is_abandoned(&self, rc: i32) -> bool {
        self.abandoned.contains(&rc)
    }

    #[cfg(test)]
    pub(crate) fn is_in_order(&self, rc: i32) -> bool {
        self.order.contains(&rc)
    }

    #[cfg(test)]
    pub(crate) fn has_correlated_spec(&self, rc: i32) -> bool {
        self.correlated.contains_key(&rc)
    }
}

fn row_answers(meta: Option<&TrackedInlineSpec>, row: &BufferedRow, own_clid_str: &str) -> bool {
    let Some(ref source) = row.source else {
        return true;
    };
    let Some(meta) = meta else {
        return false;
    };
    if !meta
        .notifications
        .iter()
        .any(|n| n.as_ref() == source.as_str())
    {
        return false;
    }
    if meta.own_rows_only && row.params.get("invokerid").map(String::as_str) != Some(own_clid_str) {
        return false;
    }
    for (key, expected) in &meta.echo {
        if let Some(actual) = row.params.get(key.as_ref())
            && actual != expected
        {
            return false;
        }
    }
    true
}

/// Parse and handle an `error` command from the server.
/// Returns the error (or None on success) and the resolved return_code.
pub fn parse_server_error(params: &HashMap<String, String>) -> (Option<Error>, Option<i32>) {
    let (err, rc) = crate::core::errors::parse_server_error_details(params);
    (err.map(Error::from), rc.and_then(|v| i32::try_from(v).ok()))
}

/// Append a return_code parameter to a command string if not already present.
pub fn append_return_code(cmd: &str, rc: i32) -> String {
    if parse_command(cmd).is_some_and(|parsed| parsed.params.contains_key("return_code")) {
        cmd.to_string()
    } else {
        format!("{} return_code={}", cmd, rc)
    }
}

#[cfg(test)]
mod tests {
    use super::{CommandTracker, response_spec};
    use std::collections::HashMap;

    fn row(key: &str) -> HashMap<String, String> {
        HashMap::from([("k".to_string(), key.to_string())])
    }

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn keys(rows: &[HashMap<String, String>]) -> Vec<String> {
        rows.iter().map(|r| r["k"].clone()).collect()
    }

    fn tracker_past_welcome() -> CommandTracker {
        let mut tracker = CommandTracker::new();
        tracker.signal_welcome_complete();
        tracker
    }

    #[test]
    fn rows_are_resolved_to_their_own_command() {
        let mut tracker = tracker_past_welcome();
        let (rc_a, mut rx_a) = tracker.register();
        let (rc_b, mut rx_b) = tracker.register();

        tracker.buffer(row("a"));
        tracker.resolve(rc_a, None);
        tracker.buffer(row("b"));
        tracker.resolve(rc_b, None);

        let first = rx_a.try_recv().expect("first command resolved");
        assert_eq!(keys(&first.data), vec!["a"]);
        let second = rx_b.try_recv().expect("second command resolved");
        assert_eq!(keys(&second.data), vec!["b"]);
    }

    #[test]
    fn stale_error_does_not_wipe_live_rows() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut rx) = tracker.register();
        tracker.buffer(row("a"));

        tracker.resolve(99, None);

        tracker.resolve(rc, None);
        let result = rx.try_recv().expect("command resolved");
        assert_eq!(keys(&result.data), vec!["a"]);
    }

    #[test]
    fn untracked_reply_does_not_wipe_live_rows() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut rx) = tracker.register();
        tracker.buffer(row("a"));

        tracker.on_untracked_reply();

        tracker.resolve(rc, None);
        let result = rx.try_recv().expect("command resolved");
        assert_eq!(keys(&result.data), vec!["a"]);
    }

    #[test]
    fn skipped_command_hands_its_rows_to_the_next_one() {
        let mut tracker = tracker_past_welcome();
        let (rc_a, _rx_a) = tracker.register();
        let (rc_b, mut rx_b) = tracker.register();

        tracker.buffer(row("b"));
        tracker.unregister(rc_a);
        tracker.resolve(rc_b, None);

        let result = rx_b.try_recv().expect("command resolved");
        assert_eq!(keys(&result.data), vec!["b"]);
    }

    #[test]
    fn late_reply_of_timed_out_command_is_dropped() {
        let mut tracker = tracker_past_welcome();
        let (rc_a, _rx_a) = tracker.register();
        let (rc_b, mut rx_b) = tracker.register();
        tracker.unregister(rc_a);

        tracker.buffer(row("a-tail"));
        tracker.resolve(rc_a, None);

        tracker.buffer(row("b"));
        tracker.resolve(rc_b, None);

        let result = rx_b.try_recv().expect("command resolved");
        assert_eq!(keys(&result.data), vec!["b"]);
    }

    #[test]
    fn notification_answers_only_enter_the_matching_query() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut response) = tracker.register_command("ftgetfilelist cid=2 path=/");
        tracker.buffer_notification("notifyclientupdated", row("unrelated"));
        tracker.buffer_notification("notifyservergrouplist", row("wrong-query"));
        tracker.buffer_notification("notifyfilelist", row("file"));
        tracker.resolve(rc, None);
        assert_eq!(keys(&response.try_recv().unwrap().data), vec!["file"]);
        for (cmd, notify) in [
            ("banlist", "notifybanlist"),
            ("channelgetdescription cid=1", "notifychanneledited"),
            ("clientdblist", "notifyclientdblist"),
            (
                "privilegekeyadd tokentype=0 tokenid1=6 tokenid2=0",
                "notifytokenadd",
            ),
        ] {
            let (rc, mut response) = tracker.register_command(cmd);
            tracker.buffer_notification(notify, row(cmd));
            tracker.resolve(rc, None);
            assert_eq!(keys(&response.try_recv().unwrap().data), vec![cmd]);
        }
        let (rc, mut response) = tracker.register_command("clientinfo clid=1");
        tracker.buffer_notification("notifyfilelist", row("unsolicited"));
        tracker.resolve(rc, None);
        assert!(response.try_recv().unwrap().data.is_empty());
        assert_eq!(
            super::append_return_code("sendtextmessage msg=a\\sreturn_code=1", 7),
            "sendtextmessage msg=a\\sreturn_code=1 return_code=7"
        );
    }

    #[test]
    fn own_rows_only_filters_channelcreate_by_own_invoker_id() {
        let mut tracker = tracker_past_welcome();
        tracker.set_own_client_id(5);

        let (rc, mut rx) = tracker.register_command("channelcreate channel_name=Demo");
        tracker.buffer_notification(
            "notifychannelcreated",
            map(&[("cid", "8"), ("invokerid", "9")]),
        );
        tracker.buffer_notification(
            "notifychannelcreated",
            map(&[("cid", "9"), ("invokerid", "5")]),
        );
        tracker.resolve(rc, None);

        let res = rx.try_recv().expect("channelcreate resolved");
        assert_eq!(res.data, vec![map(&[("cid", "9"), ("invokerid", "5")])]);
    }

    #[test]
    fn echo_key_filters_mismatched_rows_and_keeps_missing_or_unrequested_echo() {
        let mut tracker = tracker_past_welcome();

        // channelgetdescription echoes cid: matching cid and rows without cid are kept; other cid dropped.
        let (rc1, mut rx1) = tracker.register_command("channelgetdescription cid=4");
        tracker.buffer_notification(
            "notifychanneledited",
            map(&[("channel_description", "no cid")]),
        );
        tracker.buffer_notification(
            "notifychanneledited",
            map(&[("cid", "5"), ("channel_description", "other")]),
        );
        tracker.buffer_notification(
            "notifychanneledited",
            map(&[("cid", "4"), ("channel_description", "mine")]),
        );
        tracker.resolve(rc1, None);
        assert_eq!(
            rx1.try_recv().unwrap().data,
            vec![
                map(&[("channel_description", "no cid")]),
                map(&[("cid", "4"), ("channel_description", "mine")]),
            ]
        );

        // Request without cid takes every matching notification row.
        let (rc2, mut rx2) = tracker.register_command("channelgetdescription");
        tracker.buffer_notification("notifychanneledited", map(&[("cid", "3")]));
        tracker.resolve(rc2, None);
        assert_eq!(rx2.try_recv().unwrap().data, vec![map(&[("cid", "3")])]);

        // Echo keys isolate point-lookup rows cleanly (e.g. clientgetids by cluid).
        let (rc3, mut rx3) = tracker.register_command("clientgetids cluid=uid-a=");
        tracker.buffer_notification(
            "notifyclientids",
            map(&[("cluid", "uid-b="), ("clid", "2")]),
        );
        tracker.buffer_notification(
            "notifyclientids",
            map(&[("cluid", "uid-a="), ("clid", "7")]),
        );
        tracker.resolve(rc3, None);
        assert_eq!(
            rx3.try_recv().unwrap().data,
            vec![map(&[("cluid", "uid-a="), ("clid", "7")])]
        );

        // Multi-key echo filtering (channelgroupclientlist with cid + cgid).
        let (rc4, mut rx4) = tracker.register_command("channelgroupclientlist cid=2 cgid=5");
        tracker.buffer_notification(
            "notifychannelgroupclientlist",
            map(&[("cid", "2"), ("cgid", "6"), ("cldbid", "1")]),
        );
        tracker.buffer_notification(
            "notifychannelgroupclientlist",
            map(&[("cid", "3"), ("cgid", "5"), ("cldbid", "2")]),
        );
        tracker.buffer_notification(
            "notifychannelgroupclientlist",
            map(&[("cid", "2"), ("cgid", "5"), ("cldbid", "3")]),
        );
        tracker.resolve(rc4, None);
        assert_eq!(
            rx4.try_recv().unwrap().data,
            vec![map(&[("cid", "2"), ("cgid", "5"), ("cldbid", "3")])]
        );

        // Single-key lookup specs: clid, cldbid, sgid.
        let (rc5, mut rx5) = tracker.register_command("servergroupclientlist sgid=9 -names");
        tracker.buffer_notification(
            "notifyservergroupclientlist",
            map(&[("sgid", "8"), ("cldbid", "1")]),
        );
        tracker.buffer_notification(
            "notifyservergroupclientlist",
            map(&[("sgid", "9"), ("cldbid", "2")]),
        );
        tracker.resolve(rc5, None);
        assert_eq!(
            rx5.try_recv().unwrap().data,
            vec![map(&[("sgid", "9"), ("cldbid", "2")])]
        );
    }

    #[test]
    fn correlated_clientgetvariables_and_getconnectioninfo_handle_before_after_and_concurrent() {
        let mut tracker = tracker_past_welcome();

        // 1. clientgetvariables: row before error, ignoring other clids.
        let (rc1, mut rx1) = tracker.register_command("clientgetvariables clid=7");
        tracker.buffer_notification(
            "notifyclientupdated",
            map(&[("clid", "3"), ("client_nickname", "c3")]),
        );
        tracker.buffer_notification(
            "notifyclientupdated",
            map(&[("clid", "7"), ("client_nickname", "c7")]),
        );
        tracker.buffer_notification(
            "notifyclientupdated",
            map(&[("clid", "9"), ("client_nickname", "c9")]),
        );
        tracker.resolve(rc1, None);
        assert_eq!(
            rx1.try_recv().unwrap().data,
            vec![map(&[("clid", "7"), ("client_nickname", "c7")])]
        );

        // 2. clientgetvariables: error before row (TS6 concurrent pattern).
        let (rc2, mut rx2) = tracker.register_command("clientgetvariables clid=7");
        tracker.resolve(rc2, None);
        assert!(rx2.try_recv().is_err());
        tracker.buffer_notification(
            "notifyclientupdated",
            map(&[("clid", "3"), ("client_nickname", "c3")]),
        );
        assert!(rx2.try_recv().is_err());
        tracker.buffer_notification(
            "notifyclientupdated",
            map(&[("clid", "7"), ("client_nickname", "c7")]),
        );
        assert_eq!(
            rx2.try_recv().unwrap().data,
            vec![map(&[("clid", "7"), ("client_nickname", "c7")])]
        );

        // 3. getconnectioninfo: two concurrent in-flight requests interleaved with errors.
        let (rc_b, mut rx_b) = tracker.register_command("getconnectioninfo clid=192");
        let (rc_c, mut rx_c) = tracker.register_command("getconnectioninfo clid=193");
        tracker.resolve(rc_b, None);
        assert!(rx_b.try_recv().is_err());
        tracker.buffer_notification(
            "notifyconnectioninfo",
            map(&[("clid", "192"), ("connection_ping", "12")]),
        );
        tracker.buffer_notification(
            "notifyconnectioninfo",
            map(&[("clid", "193"), ("connection_ping", "34")]),
        );
        tracker.resolve(rc_c, None);
        assert_eq!(
            rx_b.try_recv().unwrap().data,
            vec![map(&[("clid", "192"), ("connection_ping", "12")])]
        );
        assert_eq!(
            rx_c.try_recv().unwrap().data,
            vec![map(&[("clid", "193"), ("connection_ping", "34")])]
        );
    }

    #[test]
    fn correlated_file_transfer_waits_for_answer_and_turns_status_failure_into_server_error() {
        let mut tracker = tracker_past_welcome();

        // Success notification arriving after error id=0.
        let (rc1, mut rx1) =
            tracker.register_command("ftinitupload clientftfid=4 name=/a cid=0 size=10");
        tracker.resolve(rc1, None);
        assert!(rx1.try_recv().is_err());
        tracker.buffer_notification(
            "notifystartupload",
            map(&[("clientftfid", "5"), ("ftkey", "other")]),
        );
        assert!(rx1.try_recv().is_err());
        tracker.buffer_notification(
            "notifystartupload",
            map(&[("clientftfid", "4"), ("ftkey", "mine"), ("port", "30033")]),
        );
        let ok = rx1.try_recv().expect("upload resolved");
        assert!(ok.err.is_none());
        assert_eq!(
            ok.data,
            vec![map(&[
                ("clientftfid", "4"),
                ("ftkey", "mine"),
                ("port", "30033")
            ])]
        );

        // Failure via notifystatusfiletransfer preserves status code, message, and extra_msg.
        let (rc2, mut rx2) =
            tracker.register_command("ftinitupload clientftfid=8 name=/a.txt cid=0 size=10");
        tracker.resolve(rc2, None);
        tracker.buffer_notification(
            "notifystatusfiletransfer",
            map(&[
                ("clientftfid", "8"),
                ("status", "2054"),
                ("msg", "file already exists"),
                ("extra_msg", "/a.txt"),
            ]),
        );
        let failed = rx2.try_recv().expect("failure status resolved");
        match failed.err {
            Some(crate::Error::ServerError {
                id,
                server_message,
                extra_message,
                ..
            }) => {
                assert_eq!(id, "2054");
                assert_eq!(server_message, "file already exists");
                assert_eq!(extra_message.as_deref(), Some("/a.txt"));
            }
            other => panic!("expected ServerError, got {other:?}"),
        }
    }

    #[test]
    fn correlated_s3_ends_command_settles_without_trailing_error_and_respects_refusal() {
        let mut tracker = tracker_past_welcome();

        // ends_command = true settles directly on notification without waiting for error.
        let (rc1, mut rx1) = tracker.register_command("s3ft_deletefile cid=1 path=/a");
        let (rc2, mut rx2) = tracker.register_command("s3ft_deletefile cid=1 path=/b");
        tracker.buffer_notification(
            "notify_s3ft_delete",
            map(&[("success", "0"), ("return_code", &rc2.to_string())]),
        );
        tracker.buffer_notification(
            "notify_s3ft_delete",
            map(&[("success", "1"), ("return_code", &rc1.to_string())]),
        );
        assert_eq!(rx1.try_recv().unwrap().data[0]["success"], "1");
        assert_eq!(rx2.try_recv().unwrap().data[0]["success"], "0");

        // Refusal error settles immediately.
        let (rc3, mut rx3) = tracker.register_command("s3ft_deletefile cid=1 path=/c");
        tracker.resolve(
            rc3,
            Some(crate::Error::ServerError {
                id: "2568".to_string(),
                server_message: "insufficient client permissions".to_string(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            }),
        );
        assert!(rx3.try_recv().unwrap().err.is_some());

        // Presign waits for error after notification (ends_command = false).
        let (rc4, mut rx4) = tracker.register_command("s3ft_getpresignedurl cid=1");
        assert!(
            !response_spec("s3ft_getpresignedurl")
                .unwrap()
                .correlated
                .unwrap()
                .ends_command
        );
        tracker.buffer_notification(
            "notify_presigned_urls",
            map(&[("return_code", &rc4.to_string()), ("url", "https://u")]),
        );
        assert!(rx4.try_recv().is_err());
        tracker.resolve(rc4, None);
        assert_eq!(rx4.try_recv().unwrap().data[0]["url"], "https://u");
    }

    #[test]
    fn setupstream_resolves_when_notification_arrives_before_error() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut response) = tracker.register_command("setupstream name=Demo");
        let mut row = HashMap::new();
        row.insert("id".to_string(), "stream-1".to_string());
        row.insert("return_code".to_string(), rc.to_string());
        tracker.buffer_notification("notifystreamstarted", row);
        assert!(response.try_recv().is_err());

        tracker.resolve(rc, None);
        let res = response.try_recv().expect("resolved");
        assert!(res.err.is_none());
        assert_eq!(
            res.data
                .first()
                .and_then(|r| r.get("id"))
                .map(String::as_str),
            Some("stream-1")
        );
    }

    #[test]
    fn setupstream_waits_for_correlated_notification_after_ok_error() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut response) = tracker.register_command("setupstream name=Late");
        tracker.resolve(rc, None);
        assert!(response.try_recv().is_err());

        let mut other = HashMap::new();
        other.insert("id".to_string(), "other-stream".to_string());
        tracker.buffer_notification("notifystreamstarted", other);
        assert!(response.try_recv().is_err());

        let mut own = HashMap::new();
        own.insert("id".to_string(), "own-stream".to_string());
        own.insert("return_code".to_string(), rc.to_string());
        tracker.buffer_notification("notifystreamstarted", own);

        let res = response.try_recv().expect("resolved after notify");
        assert!(res.err.is_none());
        assert_eq!(
            res.data
                .first()
                .and_then(|r| r.get("id"))
                .map(String::as_str),
            Some("own-stream")
        );
    }

    #[test]
    fn setupstream_matches_concurrent_calls_and_does_not_block_inline_queries() {
        let mut tracker = tracker_past_welcome();
        let (rc1, mut rx1) = tracker.register_command("setupstream name=A");
        let (rc2, mut rx2) = tracker.register_command("setupstream name=B");
        let (rc_list, mut rx_list) = tracker.register_command("servergrouplist");

        tracker.resolve(rc1, None);
        tracker.resolve(rc2, None);
        tracker.buffer_notification("notifyservergrouplist", row("group-row"));
        tracker.resolve(rc_list, None);

        assert_eq!(keys(&rx_list.try_recv().unwrap().data), vec!["group-row"]);
        assert!(rx1.try_recv().is_err());
        assert!(rx2.try_recv().is_err());

        let mut r2 = HashMap::new();
        r2.insert("id".to_string(), "s2".to_string());
        r2.insert("return_code".to_string(), rc2.to_string());
        tracker.buffer_notification("notifystreamstarted", r2);

        let mut r1 = HashMap::new();
        r1.insert("id".to_string(), "s1".to_string());
        r1.insert("return_code".to_string(), rc1.to_string());
        tracker.buffer_notification("notifystreamstarted", r1);

        assert_eq!(
            rx2.try_recv().unwrap().data[0]
                .get("id")
                .map(String::as_str),
            Some("s2")
        );
        assert_eq!(
            rx1.try_recv().unwrap().data[0]
                .get("id")
                .map(String::as_str),
            Some("s1")
        );
    }

    #[test]
    fn setupstream_fails_immediately_on_server_error() {
        let mut tracker = tracker_past_welcome();
        let (rc, mut rx) = tracker.register_command("setupstream name=Denied");
        tracker.resolve(
            rc,
            Some(crate::core::errors::Error::ServerError {
                id: "2568".to_string(),
                server_message: "insufficient client permissions".to_string(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            }),
        );
        let res = rx.try_recv().expect("error resolved immediately");
        assert!(res.err.is_some());
    }

    #[test]
    fn reset_wakes_all_pending_commands_with_error_and_keeps_next_rc_monotonic() {
        let mut tracker = tracker_past_welcome();
        let (rc1, mut rx1) = tracker.register_command("clientinfo clid=1");
        let (rc2, mut rx2) = tracker.register_command("setupstream name=Demo");

        tracker.reset(crate::Error::ConnectionStalled);

        let r1 = rx1.try_recv().expect("normal command woken on reset");
        assert!(matches!(r1.err, Some(crate::Error::ConnectionStalled)));
        assert!(r1.data.is_empty());

        let r2 = rx2.try_recv().expect("correlated command woken on reset");
        assert!(matches!(r2.err, Some(crate::Error::ConnectionStalled)));
        assert!(r2.data.is_empty());

        let (rc3, _rx3) = tracker.register();
        assert!(rc3 > rc2);
        assert!(rc2 > rc1);
    }

    #[test]
    fn file_queries_echo_cid_and_multi_row_correlated_presign_keeps_all_rows() {
        let mut tracker = tracker_past_welcome();
        let (rc_list, mut rx_list) = tracker.register_command("ftgetfilelist cid=7 path=/ cpw=");
        tracker.buffer_notification("notifyfilelist", map(&[("cid", "9"), ("name", "wrong")]));
        tracker.buffer_notification("notifyfilelist", map(&[("cid", "7"), ("name", "right")]));
        tracker.resolve(rc_list, None);
        let list_res = rx_list.try_recv().unwrap();
        assert_eq!(list_res.data.len(), 1);
        assert_eq!(
            list_res.data[0].get("name").map(String::as_str),
            Some("right")
        );

        let (rc_info, mut rx_info) = tracker.register_command("ftgetfileinfo cid=4 name=/a cpw=");
        tracker.buffer_notification("notifyfileinfo", map(&[("cid", "9"), ("size", "1")]));
        tracker.buffer_notification("notifyfileinfo", map(&[("cid", "4"), ("size", "42")]));
        tracker.resolve(rc_info, None);
        let info_res = rx_info.try_recv().unwrap();
        assert_eq!(info_res.data.len(), 1);
        assert_eq!(info_res.data[0].get("size").map(String::as_str), Some("42"));

        // Multi-row correlated notification arriving AFTER error id=0 must keep row 1 (with url).
        let (rc_s3, mut rx_s3) = tracker
            .register_command("s3ft_getpresignedurl chid=1 chpw=|key=\\/a verb=PUT length=5");
        tracker.resolve(rc_s3, None);
        assert!(rx_s3.try_recv().is_err());
        let rc_s = rc_s3.to_string();
        tracker.buffer_notification_rows(
            "notify_presigned_urls",
            &[
                map(&[("return_code", rc_s.as_str())]),
                map(&[
                    ("return_code", rc_s.as_str()),
                    ("key", "/a"),
                    ("url", "https://storage.example/put"),
                ]),
            ],
        );
        let s3_res = rx_s3.try_recv().unwrap();
        assert_eq!(s3_res.data.len(), 2);
        assert_eq!(
            s3_res.data[1].get("url").map(String::as_str),
            Some("https://storage.example/put")
        );
    }

    #[test]
    fn batch_4_permission_credential_moderation_response_specs_and_echo_keys() {
        let mut tracker = tracker_past_welcome();

        // Echo filtering for channelclientpermlist (cid + cldbid), clientpermlist (cldbid),
        // complainlist (tcldbid), and messageget (msgid).
        let (rc1, mut rx1) = tracker.register_command("channelclientpermlist cid=2 cldbid=9");
        tracker.buffer_notification(
            "notifychannelclientpermlist",
            map(&[("cid", "2"), ("cldbid", "8"), ("permid", "1")]),
        );
        tracker.buffer_notification(
            "notifychannelclientpermlist",
            map(&[("cid", "2"), ("cldbid", "9"), ("permid", "2")]),
        );
        tracker.resolve(rc1, None);
        assert_eq!(
            rx1.try_recv().unwrap().data,
            vec![map(&[("cid", "2"), ("cldbid", "9"), ("permid", "2")])]
        );

        let (rc2, mut rx2) = tracker.register_command("clientpermlist cldbid=5 -permsid");
        tracker.buffer_notification(
            "notifyclientpermlist",
            map(&[("cldbid", "4"), ("permsid", "wrong")]),
        );
        tracker.buffer_notification(
            "notifyclientpermlist",
            map(&[("cldbid", "5"), ("permsid", "right")]),
        );
        tracker.resolve(rc2, None);
        assert_eq!(
            rx2.try_recv().unwrap().data,
            vec![map(&[("cldbid", "5"), ("permsid", "right")])]
        );

        let (rc3, mut rx3) = tracker.register_command("complainlist tcldbid=11");
        tracker.buffer_notification(
            "notifycomplainlist",
            map(&[("tcldbid", "12"), ("message", "other")]),
        );
        tracker.buffer_notification(
            "notifycomplainlist",
            map(&[("tcldbid", "11"), ("message", "target")]),
        );
        tracker.resolve(rc3, None);
        assert_eq!(
            rx3.try_recv().unwrap().data,
            vec![map(&[("tcldbid", "11"), ("message", "target")])]
        );

        let (rc4, mut rx4) = tracker.register_command("messageget msgid=7");
        tracker.buffer_notification(
            "notifymessage",
            map(&[("msgid", "6"), ("message", "wrong")]),
        );
        tracker.buffer_notification("notifymessage", map(&[("msgid", "7"), ("message", "body")]));
        tracker.resolve(rc4, None);
        assert_eq!(
            rx4.try_recv().unwrap().data,
            vec![map(&[("msgid", "7"), ("message", "body")])]
        );

        // Inline notification specs for remaining P2 commands + permreset (accepts both nameless & notifytokenadd).
        for (cmd, notify) in [
            ("permissionlist", "notifypermissionlist"),
            ("permfind permid=1", "notifypermfind"),
            ("permget permsid=i_client_talk_power", "notifypermget"),
            ("permoverview cid=1 cldbid=2 permid=0", "notifypermoverview"),
            ("permreset", "notifytokenadd"),
            ("clientdbfind pattern=a", "notifyclientdbfind"),
            ("privilegekeylist", "notifytokenlist"),
            ("servertemppasswordlist", "notifyservertemppasswordlist"),
            ("apikeyadd scope=read", "notifyapikeyadd"),
            ("apikeylist", "notifyapikeylist"),
            (
                "clientsetserverquerylogin client_login_name=bot",
                "notifyclientserverqueryloginpassword",
            ),
            ("messagelist", "notifymessagelist"),
            ("logview reverse=0 instance=0", "notifyserverlog"),
        ] {
            let (rc, mut rx) = tracker.register_command(cmd);
            tracker.buffer_notification(notify, row(cmd));
            tracker.resolve(rc, None);
            assert_eq!(keys(&rx.try_recv().unwrap().data), vec![cmd]);
        }

        // permreset also accepts a plain nameless row carrying `token=...`.
        let (rc5, mut rx5) = tracker.register_command("permreset");
        tracker.buffer(map(&[("token", "reset-admin-token")]));
        tracker.resolve(rc5, None);
        assert_eq!(
            rx5.try_recv().unwrap().data,
            vec![map(&[("token", "reset-admin-token")])]
        );
    }
}
