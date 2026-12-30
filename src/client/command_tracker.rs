//! Command tracking & return_code — mirrors `teamspeak-js/src/client/commands.ts`.

use std::collections::{BTreeMap, HashMap};

use tokio::sync::oneshot;

use crate::Error;
use crate::core::command::{ResponseSpec, parse_command, response_spec};

#[derive(Debug, Clone)]
pub struct CommandResult {
    pub err: Option<Error>,
    pub data: Vec<HashMap<String, String>>,
}

/// A row waiting for the `error` that says which command it answered.
struct BufferedRow {
    /// The notification or command name that carried it, or `""` for a nameless data row.
    source: String,
    params: HashMap<String, String>,
}

struct PendingCommand {
    tx: oneshot::Sender<CommandResult>,
    spec: Option<ResponseSpec>,
    /// The request's value for `spec.correlated.key`, when there is one.
    correlation: Option<String>,
    /// The request's value for `spec.echo_key`, when there is one.
    echo: Option<String>,
    /// Correlated answers that arrived before the command's own `error`.
    correlated: Vec<HashMap<String, String>>,
    /// The command's `error` result, held while its correlated answer is due.
    settled: Option<CommandResult>,
}

/// Matches the server's answers to the commands that asked for them.
///
/// The server handles one client's commands in order and closes each answer
/// with `error ... return_code=N`, so every row seen since the previous `error`
/// belongs to command `N`. Rows are held, tagged with where they came from,
/// until that `error` says whose they are.
///
/// A nameless row always belongs to the command. A notification row belongs to
/// it only if the command declared that notification as its answer (see
/// `crate::core::command::responses`).
///
/// Buffering is gated on `welcome_complete`, set when `channellistfinished`
/// arrives, so welcome-sequence pushes do not pollute the first command's reply.
pub struct CommandTracker {
    pending: BTreeMap<i32, PendingCommand>,
    /// Local client ID (`clid`), used to filter `own_rows_only` responses by `invokerid`.
    own_clid: i32,
    next_rc: i32,
    buffer: Vec<BufferedRow>,
    welcome_complete: bool,
}

impl CommandTracker {
    pub fn new() -> Self {
        Self {
            pending: BTreeMap::new(),
            own_clid: 0,
            next_rc: 0,
            buffer: Vec::new(),
            welcome_complete: false,
        }
    }

    pub fn set_own_client_id(&mut self, clid: i32) {
        self.own_clid = clid;
    }

    #[cfg(test)]
    pub fn register(&mut self) -> (i32, oneshot::Receiver<CommandResult>) {
        self.register_with_spec(None, None, None)
    }

    pub fn register_with_spec(
        &mut self,
        spec: Option<ResponseSpec>,
        mut correlation: Option<String>,
        echo: Option<String>,
    ) -> (i32, oneshot::Receiver<CommandResult>) {
        self.next_rc += 1;
        let rc = self.next_rc;
        // The tracker's own number is the one request field no caller can supply.
        if spec
            .as_ref()
            .and_then(|s| s.correlated.as_ref())
            .is_some_and(|c| c.key == "return_code")
        {
            correlation = Some(rc.to_string());
        }
        let (tx, rx) = oneshot::channel();
        self.pending.insert(
            rc,
            PendingCommand {
                tx,
                spec,
                correlation,
                echo,
                correlated: Vec::new(),
                settled: None,
            },
        );
        (rc, rx)
    }

    pub fn register_command(&mut self, command: &str) -> (i32, oneshot::Receiver<CommandResult>) {
        self.register_command_with_spec(command, None)
    }

    /// Register a command with an optional explicit [`ResponseSpec`] (from `with_voice_response`),
    /// falling back to `crate::core::command::response_spec` when `custom_spec` is `None`.
    pub fn register_command_with_spec(
        &mut self,
        command: &str,
        custom_spec: Option<&ResponseSpec>,
    ) -> (i32, oneshot::Receiver<CommandResult>) {
        let first_row = command.split('|').next().unwrap_or(command);
        let parsed = parse_command(first_row);
        let spec = match custom_spec {
            Some(custom) => Some(custom.clone()),
            None => {
                let cmd_name = parsed
                    .as_ref()
                    .map(|c| c.name.as_str())
                    .unwrap_or_else(|| first_row.split_whitespace().next().unwrap_or(""));
                response_spec(cmd_name)
            }
        };
        let correlation = spec
            .as_ref()
            .and_then(|s| s.correlated.as_ref())
            .and_then(|c| {
                if c.key == "return_code" {
                    None
                } else {
                    parsed
                        .as_ref()
                        .and_then(|p| p.params.get(c.key.as_ref()).cloned())
                }
            });
        let echo = spec
            .as_ref()
            .and_then(|s| s.echo_key.as_deref())
            .and_then(|key| parsed.as_ref().and_then(|p| p.params.get(key).cloned()));
        self.register_with_spec(spec, correlation, echo)
    }

    pub fn unregister(&mut self, rc: i32) {
        self.pending.remove(&rc);
    }

    /// Marks the end of the welcome sequence and drops what it left behind.
    pub fn signal_welcome_complete(&mut self) {
        self.welcome_complete = true;
        self.buffer.clear();
    }

    /// Whether some in-flight command declared `name` as its answer.
    pub fn expects(&self, name: &str) -> bool {
        self.pending.values().any(|p| {
            let Some(spec) = p.spec.as_ref() else {
                return false;
            };
            spec.notifications.iter().any(|n| n.as_ref() == name)
                || spec
                    .correlated
                    .as_ref()
                    .is_some_and(|c| c.notifications.iter().any(|n| n.as_ref() == name))
        })
    }

    /// Hold a nameless data row until the next `error` says which command it answered.
    pub fn buffer(&mut self, params: HashMap<String, String>) {
        self.buffer_named("", params);
    }

    /// Hold a row tagged with `source` (notification or command name, or `""` for nameless rows)
    /// until the next `error` says which command it answered.
    pub fn buffer_named(&mut self, source: &str, params: HashMap<String, String>) {
        if !self.welcome_complete || self.pending.is_empty() {
            return;
        }
        self.buffer.push(BufferedRow {
            source: source.to_string(),
            params,
        });
    }

    /// Offer one notification row to commands answered after their `error`.
    ///
    /// Matching is on the echoed request field, so it does not matter whether the
    /// notification beats the `error` or follows it.
    pub fn offer_correlated(&mut self, name: &str, params: &HashMap<String, String>) {
        let matched_rc = self.pending.iter().find_map(|(&rc, p)| {
            let c = p.spec.as_ref()?.correlated.as_ref()?;
            let expected = p.correlation.as_deref()?;
            if !c.notifications.iter().any(|n| n.as_ref() == name) {
                return None;
            }
            let actual = params.get(c.key.as_ref())?.as_str();
            (actual == expected).then_some(rc)
        });
        let Some(rc) = matched_rc else {
            return;
        };

        let is_failure = self.pending.get(&rc).is_some_and(|p| {
            p.spec
                .as_ref()
                .and_then(|s| s.correlated.as_ref())
                .and_then(|c| c.failure.as_deref())
                == Some(name)
                && params.get("status").map(String::as_str).unwrap_or("0") != "0"
        });
        if is_failure {
            let code =
                crate::core::errors::parse_error_code(params.get("status").map(String::as_str));
            let err = Error::ServerError {
                code,
                server_message: params.get("msg").cloned().unwrap_or_default(),
                extra_message: params.get("extra_msg").filter(|s| !s.is_empty()).cloned(),
                failed_permission_id: None,
                failed_permission: None,
            };
            self.settle(
                rc,
                CommandResult {
                    err: Some(err),
                    data: Vec::new(),
                },
            );
            return;
        }

        let should_settle = if let Some(p) = self.pending.get_mut(&rc) {
            p.correlated.push(params.clone());
            let ends_command = p
                .spec
                .as_ref()
                .and_then(|s| s.correlated.as_ref())
                .is_some_and(|c| c.ends_command);
            p.settled.is_some() || ends_command
        } else {
            false
        };
        if should_settle && let Some(p) = self.pending.remove(&rc) {
            let mut data = p.settled.map(|s| s.data).unwrap_or_default();
            data.extend(p.correlated);
            let _ = p.tx.send(CommandResult { err: None, data });
        }
    }

    pub fn resolve(&mut self, rc: i32, err: Option<Error>) {
        let rows = std::mem::take(&mut self.buffer);
        let Some(p) = self.pending.get(&rc) else {
            return;
        };
        let own_clid_str = self.own_clid.to_string();
        let data: Vec<HashMap<String, String>> = rows
            .into_iter()
            .filter(|row| row_answers(p, row, &own_clid_str))
            .map(|row| row.params)
            .collect();
        if err.is_some() {
            self.settle(rc, CommandResult { err, data });
            return;
        }
        // Answered after the error: hold the result until the answer arrives, or
        // the caller's timeout gives up on it.
        let wait_for_correlated = p
            .spec
            .as_ref()
            .and_then(|s| s.correlated.as_ref())
            .is_some()
            && p.correlation.is_some()
            && p.correlated.is_empty();
        if wait_for_correlated {
            if let Some(p) = self.pending.get_mut(&rc) {
                p.settled = Some(CommandResult { err: None, data });
            }
            return;
        }
        if let Some(p) = self.pending.remove(&rc) {
            let mut combined = data;
            combined.extend(p.correlated);
            let _ = p.tx.send(CommandResult {
                err: None,
                data: combined,
            });
        }
    }

    pub fn discard_buffer(&mut self) {
        self.buffer.clear();
    }

    /// Discard buffered rows when the server answers an unsolicited/no-RC command.
    pub fn on_untracked_reply(&mut self) {
        self.discard_buffer();
    }

    /// Forget every command and fail it with `err`.
    /// `next_rc` stays monotonic across resets so late replies from an earlier
    /// connection can never collide with new commands.
    pub fn reset(&mut self, err: Error) {
        let pending = std::mem::take(&mut self.pending);
        for (_, p) in pending {
            let _ = p.tx.send(CommandResult {
                err: Some(err.clone()),
                data: Vec::new(),
            });
        }
        self.buffer.clear();
        self.welcome_complete = false;
    }

    fn settle(&mut self, rc: i32, result: CommandResult) {
        if let Some(p) = self.pending.remove(&rc) {
            let _ = p.tx.send(result);
        }
    }

    #[cfg(test)]
    pub(crate) fn is_pending(&self, rc: i32) -> bool {
        self.pending.contains_key(&rc)
    }

    #[cfg(test)]
    pub(crate) fn has_correlated_spec(&self, rc: i32) -> bool {
        self.pending
            .get(&rc)
            .and_then(|p| p.spec.as_ref())
            .and_then(|s| s.correlated.as_ref())
            .is_some()
    }
}

fn row_answers(p: &PendingCommand, row: &BufferedRow, own_clid_str: &str) -> bool {
    if row.source.is_empty() {
        return true;
    }
    let Some(spec) = p.spec.as_ref() else {
        return false;
    };
    if !spec
        .notifications
        .iter()
        .any(|n| n.as_ref() == row.source.as_str())
    {
        return false;
    }
    if spec.own_rows_only && row.params.get("invokerid").map(String::as_str) != Some(own_clid_str) {
        return false;
    }
    // A row that carries the key and names another value was meant for another
    // request; one that does not carry it is taken.
    let (Some(key), Some(expected)) = (spec.echo_key.as_deref(), p.echo.as_deref()) else {
        return true;
    };
    match row.params.get(key) {
        Some(actual) => actual == expected,
        None => true,
    }
}

/// Parse and handle an `error` command from the server.
/// Returns the error (or None on success) and the resolved return_code.
pub fn parse_server_error(params: &HashMap<String, String>) -> (Option<Error>, Option<i32>) {
    let (err, rc) = crate::core::errors::parse_server_error_details(params);
    (err.map(Error::from), rc.and_then(|v| i32::try_from(v).ok()))
}

/// Append the tracker's `return_code` to a command.
///
/// Unconditionally rejects any command that already carries a `return_code`
/// parameter (matching `teamspeak-js` `appendReturnCode`).
pub fn append_return_code(cmd: &str, rc: i32) -> Result<String, Error> {
    if parse_command(cmd).is_some_and(|parsed| parsed.params.contains_key("return_code")) {
        return Err(Error::Teamspeak(
            "commands must not carry their own return_code; the client assigns it".into(),
        ));
    }
    Ok(format!("{cmd} return_code={rc}"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::oneshot;

    use crate::Error;
    use crate::core::command::{
        CommandRequest, ResponseSpec, get_voice_response, response_spec, with_voice_response,
    };

    use super::{CommandResult, CommandTracker, append_return_code};

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn ready(own_client_id: i32) -> CommandTracker {
        let mut t = CommandTracker::new();
        t.set_own_client_id(own_client_id);
        t.signal_welcome_complete();
        t
    }

    #[test]
    fn gives_nameless_rows_to_the_command_whose_error_follows_them() {
        let mut t = ready(0);
        let (rc, mut done) = t.register();
        t.buffer(map(&[("cid", "1")]));
        t.buffer(map(&[("cid", "2")]));
        t.resolve(rc, None);

        assert_eq!(
            done.try_recv().expect("resolved").data,
            vec![map(&[("cid", "1")]), map(&[("cid", "2")])]
        );
    }

    #[test]
    fn keeps_two_in_flight_answers_apart() {
        let mut t = ready(0);
        let (first, mut first_done) = t.register();
        let (second, mut second_done) = t.register();

        t.buffer(map(&[("cid", "1")]));
        t.resolve(first, None);
        t.buffer(map(&[("clid", "7")]));
        t.resolve(second, None);

        assert_eq!(
            first_done.try_recv().expect("first").data,
            vec![map(&[("cid", "1")])]
        );
        assert_eq!(
            second_done.try_recv().expect("second").data,
            vec![map(&[("clid", "7")])]
        );
    }

    #[test]
    fn takes_a_declared_notification_as_the_commands_data() {
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(response_spec("servergrouplist"), None, None);
        t.buffer_named(
            "notifyservergrouplist",
            map(&[("sgid", "6"), ("name", "Server Admin")]),
        );
        t.resolve(rc, None);

        assert_eq!(
            done.try_recv().expect("resolved").data,
            vec![map(&[("sgid", "6"), ("name", "Server Admin")])]
        );
    }

    #[test]
    fn clientgetvariables_correlates_before_after_and_ignores_other_clids() {
        let spec = response_spec("clientgetvariables");
        let row = |clid: &str| map(&[("clid", clid), ("client_nickname", &format!("c{clid}"))]);

        // Before the error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec.clone(), Some("7".into()), None);
        t.offer_correlated("notifyclientupdated", &row("3"));
        t.offer_correlated("notifyclientupdated", &row("7"));
        t.offer_correlated("notifyclientupdated", &row("9"));
        t.resolve(rc, None);
        assert_eq!(done.try_recv().expect("before").data, vec![row("7")]);

        // After the error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec.clone(), Some("7".into()), None);
        t.resolve(rc, None);
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifyclientupdated", &row("3"));
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifyclientupdated", &row("7"));
        assert_eq!(done.try_recv().expect("after").data, vec![row("7")]);

        // Never takes a row for another clid.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec, Some("7".into()), None);
        t.offer_correlated("notifyclientupdated", &row("3"));
        t.resolve(rc, None);
        t.offer_correlated("notifyclientupdated", &row("9"));
        t.offer_correlated("notifyclientupdated", &row("7"));
        assert_eq!(done.try_recv().expect("matched").data, vec![row("7")]);
    }

    #[test]
    fn getconnectioninfo_handles_before_after_concurrent_and_error() {
        let spec = response_spec("getconnectioninfo");
        let row = |clid: &str| map(&[("clid", clid), ("connection_ping", "1")]);

        // Before error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec.clone(), Some("8".into()), None);
        t.offer_correlated("notifyconnectioninfo", &row("8"));
        t.resolve(rc, None);
        assert_eq!(done.try_recv().expect("before").data, vec![row("8")]);

        // Error first, row after.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec.clone(), Some("8".into()), None);
        t.resolve(rc, None);
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifyconnectioninfo", &row("8"));
        assert_eq!(done.try_recv().expect("after").data, vec![row("8")]);

        // Ignores rows for other clients.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec.clone(), Some("8".into()), None);
        t.offer_correlated("notifyconnectioninfo", &row("3"));
        t.resolve(rc, None);
        t.offer_correlated("notifyconnectioninfo", &row("9"));
        t.offer_correlated("notifyconnectioninfo", &row("8"));
        assert_eq!(done.try_recv().expect("filtered").data, vec![row("8")]);

        // Two concurrent in-flight commands for different clients interleaved with errors.
        let mut t = ready(0);
        let (b, mut b_done) = t.register_with_spec(spec.clone(), Some("192".into()), None);
        let (c, mut c_done) = t.register_with_spec(spec.clone(), Some("193".into()), None);
        t.resolve(b, None);
        t.offer_correlated("notifyconnectioninfo", &row("192"));
        t.offer_correlated("notifyconnectioninfo", &row("193"));
        t.resolve(c, None);
        assert_eq!(b_done.try_recv().expect("b").data, vec![row("192")]);
        assert_eq!(c_done.try_recv().expect("c").data, vec![row("193")]);

        // Fails on server error without waiting for a row, retaining any buffered nameless data.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(spec, Some("8".into()), None);
        t.buffer(map(&[("detail", "kept")]));
        let err = Error::ServerError {
            code: 512,
            server_message: "invalid clientID".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };
        t.resolve(rc, Some(err));
        let res = done.try_recv().expect("refused");
        assert!(matches!(
            res.err,
            Some(Error::ServerError { code: 512, .. })
        ));
        assert_eq!(res.data, vec![map(&[("detail", "kept")])]);
    }

    #[test]
    fn echo_key_takes_row_without_echoed_key_and_every_row_when_unrequested() {
        let mut t = ready(0);
        let (first, mut first_done) = t.register_with_spec(
            response_spec("channelgetdescription"),
            None,
            Some("4".into()),
        );
        t.buffer_named(
            "notifychanneledited",
            map(&[("channel_description", "no cid")]),
        );
        t.buffer_named(
            "notifychanneledited",
            map(&[("cid", "5"), ("channel_description", "other")]),
        );
        t.resolve(first, None);
        assert_eq!(
            first_done.try_recv().expect("first").data,
            vec![map(&[("channel_description", "no cid")])]
        );

        let (second, mut second_done) =
            t.register_with_spec(response_spec("channelgetdescription"), None, None);
        t.buffer_named("notifychanneledited", map(&[("cid", "3")]));
        t.resolve(second, None);
        assert_eq!(
            second_done.try_recv().expect("second").data,
            vec![map(&[("cid", "3")])]
        );
    }

    #[test]
    fn leaves_undeclared_notifications_out() {
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(response_spec("servergrouplist"), None, None);
        t.buffer_named("notifyclientmoved", map(&[("clid", "3"), ("ctid", "2")]));
        t.resolve(rc, None);

        assert!(done.try_recv().expect("resolved").data.is_empty());
    }

    #[test]
    fn keeps_only_the_rows_this_client_invoked_when_spec_says_so() {
        let mut t = ready(5);
        let (rc, mut done) = t.register_with_spec(response_spec("channelcreate"), None, None);
        t.buffer_named(
            "notifychannelcreated",
            map(&[("cid", "8"), ("invokerid", "9")]),
        );
        t.buffer_named(
            "notifychannelcreated",
            map(&[("cid", "9"), ("invokerid", "5")]),
        );
        t.resolve(rc, None);

        assert_eq!(
            done.try_recv().expect("resolved").data,
            vec![map(&[("cid", "9"), ("invokerid", "5")])]
        );
    }

    #[test]
    fn drops_rows_sent_before_welcome_sequence_ends() {
        let mut t = CommandTracker::new();
        let (rc, mut done) = t.register();
        t.buffer(map(&[("cid", "0")]));
        t.resolve(rc, None);

        assert!(done.try_recv().expect("resolved").data.is_empty());
    }

    #[test]
    fn on_untracked_reply_and_abandoned_slots_discard_buffered_rows() {
        // Untracked reply (error with no return_code) discards buffered rows.
        let mut t = ready(0);
        let (rc, mut done) = t.register();
        t.buffer(map(&[("stale", "1")]));
        t.on_untracked_reply();
        t.buffer(map(&[("live", "2")]));
        t.resolve(rc, None);
        assert_eq!(
            done.try_recv().expect("resolved").data,
            vec![map(&[("live", "2")])]
        );

        // Resolving an unregistered/abandoned rc drops buffered rows rather than carrying them forward.
        let mut t = ready(0);
        let (rc_a, _rx_a) = t.register();
        let (rc_b, mut rx_b) = t.register();
        t.unregister(rc_a);
        t.buffer(map(&[("k", "a-tail")]));
        t.resolve(rc_a, None);
        t.buffer(map(&[("k", "b")]));
        t.resolve(rc_b, None);
        assert_eq!(rx_b.try_recv().expect("b").data, vec![map(&[("k", "b")])]);

        // Resolving an unknown rc also drops buffered rows before it.
        let mut t = ready(0);
        let (rc, mut rx) = t.register();
        t.buffer(map(&[("k", "for-unknown")]));
        t.resolve(999, None);
        t.resolve(rc, None);
        assert!(rx.try_recv().expect("resolved").data.is_empty());
    }

    #[test]
    fn correlated_file_transfer_answers_and_status_failure_only_keep_extra_msg() {
        let upload = response_spec("ftinitupload");

        // Waits for the answer the error promised.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(upload.clone(), Some("4".into()), None);
        t.resolve(rc, None);
        assert!(done.try_recv().is_err());
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "4"), ("ftkey", "k"), ("port", "30033")]),
        );
        assert_eq!(
            done.try_recv().expect("upload").data,
            vec![map(&[
                ("clientftfid", "4"),
                ("ftkey", "k"),
                ("port", "30033")
            ])]
        );

        // Accepts the answer when it beats the error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(upload.clone(), Some("4".into()), None);
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "4"), ("ftkey", "k")]),
        );
        t.resolve(rc, None);
        assert_eq!(
            done.try_recv().expect("beat").data,
            vec![map(&[("clientftfid", "4"), ("ftkey", "k")])]
        );

        // Ignores an answer for another transfer.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(upload.clone(), Some("4".into()), None);
        t.resolve(rc, None);
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "5"), ("ftkey", "other")]),
        );
        assert!(done.try_recv().is_err());
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "4"), ("ftkey", "mine")]),
        );
        assert_eq!(
            done.try_recv().expect("mine").data,
            vec![map(&[("clientftfid", "4"), ("ftkey", "mine")])]
        );

        // Offers a notification past commands without a spec.
        let mut t = ready(0);
        let (_, mut bare) = t.register();
        let (_, mut bare_corr) = t.register_with_spec(None, Some("4".into()), None);
        let (rc, mut done) = t.register_with_spec(upload.clone(), Some("4".into()), None);
        t.resolve(rc, None);
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "4"), ("ftkey", "mine")]),
        );
        assert_eq!(
            done.try_recv().expect("matched").data,
            vec![map(&[("clientftfid", "4"), ("ftkey", "mine")])]
        );
        assert!(bare.try_recv().is_err());
        assert!(bare_corr.try_recv().is_err());

        // Turns a failure status into a ServerError with extra_msg only (no failed_permid/failed_permission).
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(upload, Some("4".into()), None);
        t.resolve(rc, None);
        t.offer_correlated(
            "notifystatusfiletransfer",
            &map(&[
                ("clientftfid", "4"),
                ("status", "2054"),
                ("msg", "file already exists"),
                ("extra_msg", "/a.txt"),
                ("failed_permid", "99"),
                ("failed_permission", "b_ft_upload"),
            ]),
        );
        match done.try_recv().expect("failed").err {
            Some(Error::ServerError {
                code,
                server_message,
                extra_message,
                failed_permission_id,
                failed_permission,
            }) => {
                assert_eq!(code, 2054);
                assert_eq!(server_message, "file already exists");
                assert_eq!(extra_message.as_deref(), Some("/a.txt"));
                assert_eq!(failed_permission_id, None);
                assert_eq!(failed_permission, None);
            }
            other => panic!("expected ServerError, got {other:?}"),
        }
    }

    #[test]
    fn answers_matched_on_return_code_and_reset_keeps_counter_monotonic() {
        let setup = ResponseSpec::correlated(&["notifystreamstarted"], "return_code", None, false);
        let announce = |rc: Option<i32>, id: &str| match rc {
            Some(rc) => map(&[("id", id), ("clid", "7"), ("return_code", &rc.to_string())]),
            None => map(&[("id", id), ("clid", "7")]),
        };

        // Beats the error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.offer_correlated("notifystreamstarted", &announce(Some(rc), "s"));
        t.resolve(rc, None);
        assert_eq!(
            done.try_recv().expect("beat").data,
            vec![announce(Some(rc), "s")]
        );

        // Follows the error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.resolve(rc, None);
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifystreamstarted", &announce(Some(rc), "s"));
        assert_eq!(
            done.try_recv().expect("follow").data,
            vec![announce(Some(rc), "s")]
        );

        // Two in-flight commands in either order.
        let mut t = ready(0);
        let (first, mut first_done) = t.register_with_spec(Some(setup.clone()), None, None);
        let (second, mut second_done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.offer_correlated("notifystreamstarted", &announce(Some(second), "b"));
        t.offer_correlated("notifystreamstarted", &announce(Some(first), "a"));
        t.resolve(first, None);
        t.resolve(second, None);
        assert_eq!(
            first_done.try_recv().expect("first").data,
            vec![announce(Some(first), "a")]
        );
        assert_eq!(
            second_done.try_recv().expect("second").data,
            vec![announce(Some(second), "b")]
        );

        // Ignores missing return_code and unknown return_code.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.resolve(rc, None);
        t.offer_correlated("notifystreamstarted", &announce(None, "foreign"));
        t.offer_correlated("notifystreamstarted", &announce(Some(rc + 5), "stranger"));
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifystreamstarted", &announce(Some(rc), "mine"));
        assert_eq!(
            done.try_recv().expect("mine").data,
            vec![announce(Some(rc), "mine")]
        );

        // Refusal reports immediately without waiting.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.resolve(
            rc,
            Some(Error::ServerError {
                code: 2568,
                server_message: "insufficient client permissions".into(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            }),
        );
        assert!(matches!(
            done.try_recv().expect("refusal").err,
            Some(Error::ServerError { code: 2568, .. })
        ));

        // Never reuses a number after reset.
        let mut t = ready(0);
        let (before, mut before_done) = t.register_with_spec(Some(setup.clone()), None, None);
        t.reset(Error::not_connected());
        assert!(matches!(
            before_done.try_recv().expect("reset").err,
            Some(Error::NotConnected(_))
        ));
        t.signal_welcome_complete();
        let (after, mut done) = t.register_with_spec(Some(setup), None, None);
        assert!(after > before);
        t.offer_correlated("notifystreamstarted", &announce(Some(before), "stale"));
        t.resolve(after, None);
        assert!(done.try_recv().is_err());
        t.offer_correlated("notifystreamstarted", &announce(Some(after), "fresh"));
        assert_eq!(
            done.try_recv().expect("fresh").data,
            vec![announce(Some(after), "fresh")]
        );
    }

    #[test]
    fn s3_file_transfer_specs_handle_presign_ends_command_and_refusal() {
        let presign =
            ResponseSpec::correlated(&["notify_presigned_urls"], "return_code", None, false);
        let upload_done =
            ResponseSpec::correlated(&["notify_s3ft_upload_done"], "return_code", None, true);
        let delete = ResponseSpec::correlated(&["notify_s3ft_delete"], "return_code", None, true);

        // Presign answer ahead of error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(presign), None, None);
        let row = map(&[
            ("return_code", &rc.to_string()),
            ("url", "u"),
            ("key", "/k"),
        ]);
        t.offer_correlated("notify_presigned_urls", &row);
        assert!(done.try_recv().is_err());
        t.resolve(rc, None);
        assert_eq!(done.try_recv().expect("presign").data, vec![row]);

        // ends_command settles without trailing error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(upload_done.clone()), None, None);
        let row = map(&[("success", "1"), ("return_code", &rc.to_string())]);
        t.offer_correlated("notify_s3ft_upload_done", &row);
        let res = done.try_recv().expect("upload done");
        assert!(res.err.is_none());
        assert_eq!(res.data, vec![row]);

        // Refused delete settles on error.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(delete.clone()), None, None);
        t.resolve(
            rc,
            Some(Error::ServerError {
                code: 2568,
                server_message: "insufficient client permissions".into(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            }),
        );
        assert!(matches!(
            done.try_recv().expect("refused").err,
            Some(Error::ServerError { code: 2568, .. })
        ));

        // Two deletes in flight settle to their own echoed rc.
        let mut t = ready(0);
        let (first, mut first_done) = t.register_with_spec(Some(delete.clone()), None, None);
        let (second, mut second_done) = t.register_with_spec(Some(delete), None, None);
        t.offer_correlated(
            "notify_s3ft_delete",
            &map(&[("success", "0"), ("return_code", &second.to_string())]),
        );
        t.offer_correlated(
            "notify_s3ft_delete",
            &map(&[("success", "1"), ("return_code", &first.to_string())]),
        );
        assert_eq!(first_done.try_recv().expect("1st").data[0]["success"], "1");
        assert_eq!(second_done.try_recv().expect("2nd").data[0]["success"], "0");

        // Ignores an answer echoing no pending command.
        let mut t = ready(0);
        let (rc, mut done) = t.register_with_spec(Some(upload_done), None, None);
        t.offer_correlated(
            "notify_s3ft_upload_done",
            &map(&[("success", "1"), ("return_code", &(rc + 1).to_string())]),
        );
        assert!(done.try_recv().is_err());
        t.unregister(rc);
    }

    #[test]
    fn expects_covers_inline_and_correlated_and_both_can_coexist() {
        let mut t = ready(0);
        assert!(!t.expects("notifyservergrouplist"));
        assert!(!t.expects("notifystartupload"));

        let (rc_inline, mut rx_inline) =
            t.register_with_spec(response_spec("servergrouplist"), None, None);
        let (rc_corr, mut rx_corr) =
            t.register_with_spec(response_spec("ftinitupload"), Some("7".into()), None);
        assert!(t.expects("notifyservergrouplist"));
        assert!(t.expects("notifystartupload"));
        assert!(t.expects("notifystatusfiletransfer"));
        assert!(!t.expects("notifyclientmoved"));

        // An inline notification buffered alongside a correlated command still resolves cleanly.
        t.buffer_named("notifyservergrouplist", map(&[("sgid", "6")]));
        t.offer_correlated("notifyservergrouplist", &map(&[("sgid", "6")]));
        t.resolve(rc_inline, None);
        assert_eq!(
            rx_inline.try_recv().expect("inline").data,
            vec![map(&[("sgid", "6")])]
        );

        t.buffer_named(
            "notifystartupload",
            map(&[("clientftfid", "7"), ("ftkey", "k")]),
        );
        t.offer_correlated(
            "notifystartupload",
            &map(&[("clientftfid", "7"), ("ftkey", "k")]),
        );
        t.resolve(rc_corr, None);
        // Correlated row is NOT duplicated by inline buffering because ftinitupload.notifications is empty.
        assert_eq!(
            rx_corr.try_recv().expect("corr").data,
            vec![map(&[("clientftfid", "7"), ("ftkey", "k")])]
        );
    }

    #[test]
    fn append_return_code_appends_ignores_values_and_unconditionally_refuses_existing() {
        assert_eq!(
            append_return_code("clientlist", 3).expect("append"),
            "clientlist return_code=3"
        );
        assert_eq!(
            append_return_code("sendtextmessage targetmode=3 msg=see\\sreturn_code=9", 3)
                .expect("append with return_code inside value"),
            "sendtextmessage targetmode=3 msg=see\\sreturn_code=9 return_code=3"
        );
        assert!(append_return_code("clientlist return_code=9", 3).is_err());
        assert!(append_return_code("clientlist return_code=", 3).is_err());
    }

    #[test]
    fn with_voice_response_attaches_spec_without_mutating_original() {
        let spec = ResponseSpec::correlated(&["notify_custom_reply"], "return_code", None, true);
        let original = CommandRequest::new("custom_probe").param("key", "value");
        let tagged = with_voice_response(original.clone(), spec.clone());
        assert_eq!(get_voice_response(&tagged), Some(&spec));
        assert_eq!(get_voice_response(&original), None);
        assert_eq!(tagged.command, original.command);
        assert_eq!(tagged.params, original.params);
    }

    // ---- Deterministic property/fuzz tests (ported from commands.fuzz.test.ts) ----

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn range(&mut self, bound: usize) -> usize {
            (self.next() as usize) % bound
        }

        fn choose<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.range(items.len())]
        }
    }

    const OWN_CLIENT: i32 = 7;
    const PLAIN: &[&str] = &[
        "whoami",
        "clientlist",
        "banlist",
        "servergrouplist",
        "channelcreate",
    ];
    const PLAIN_AND_CORRELATED: &[&str] = &[
        "whoami",
        "clientlist",
        "banlist",
        "servergrouplist",
        "channelcreate",
        "ftinitupload",
        "ftinitdownload",
    ];
    const SOURCES: &[&str] = &[
        "",
        "notifybanlist",
        "notifyservergrouplist",
        "notifychannelcreated",
        "notifyclientmoved",
    ];
    const NOTIFICATIONS: &[&str] = &[
        "notifybanlist",
        "notifyservergrouplist",
        "notifychannelcreated",
        "notifystartupload",
        "notifystartdownload",
        "notifystatusfiletransfer",
        "notifyclientmoved",
        "notifyunknown",
    ];

    fn pick_rc(issued: &[i32], which: usize) -> i32 {
        if issued.is_empty() {
            999
        } else {
            issued[which % issued.len()]
        }
    }

    fn run_fuzz_sequence(rng: &mut Rng, commands: &[&'static str], modelled: bool) {
        type Row = HashMap<String, String>;
        type ExpectedOutcome = (Option<&'static str>, Vec<Row>);

        let mut tracker = CommandTracker::new();
        tracker.set_own_client_id(OWN_CLIENT);
        let mut receivers: Vec<Option<oneshot::Receiver<CommandResult>>> = Vec::new();
        let mut outcomes: HashMap<usize, Vec<CommandResult>> = HashMap::new();
        let mut in_flight: HashMap<i32, (usize, &'static str)> = HashMap::new();
        let mut expected: HashMap<usize, ExpectedOutcome> = HashMap::new();
        let mut issued: Vec<i32> = Vec::new();
        let mut held: Vec<(&'static str, HashMap<String, String>)> = Vec::new();
        let mut welcomed = false;

        let poll_all = |receivers: &mut [Option<oneshot::Receiver<CommandResult>>],
                        outcomes: &mut HashMap<usize, Vec<CommandResult>>| {
            for (id, slot) in receivers.iter_mut().enumerate() {
                if let Some(rx) = slot.as_mut() {
                    match rx.try_recv() {
                        Ok(res) => {
                            outcomes.entry(id).or_default().push(res);
                            *slot = None;
                        }
                        Err(oneshot::error::TryRecvError::Closed) => {
                            *slot = None;
                        }
                        Err(oneshot::error::TryRecvError::Empty) => {}
                    }
                }
            }
        };

        let steps = rng.range(41);
        for _ in 0..steps {
            // Weights matching commands.fuzz.test.ts:
            // register=4, buffer=6, offer=3, resolve=6, unregister=1, discard=1, welcome=3, reset=1 (total=25)
            match rng.range(25) {
                0..=3 => {
                    let cmd = *rng.choose(commands);
                    let corr = *rng.choose(&[Some("1"), Some("2"), None]);
                    let id = receivers.len();
                    let (rc, rx) = tracker.register_with_spec(
                        response_spec(cmd),
                        corr.map(str::to_string),
                        None,
                    );
                    receivers.push(Some(rx));
                    in_flight.insert(rc, (id, cmd));
                    issued.push(rc);
                }
                4..=9 => {
                    let source = *rng.choose(SOURCES);
                    let invoker = *rng.choose(&["7", "8", ""]);
                    let params = map(&[("invokerid", invoker), ("n", &held.len().to_string())]);
                    tracker.buffer_named(source, params.clone());
                    if welcomed && !in_flight.is_empty() {
                        held.push((source, params));
                    }
                }
                10..=12 => {
                    let name = *rng.choose(NOTIFICATIONS);
                    let echo = *rng.choose(&["1", "2", "3"]);
                    let status = *rng.choose(&["0", "2568", "x", ""]);
                    tracker
                        .offer_correlated(name, &map(&[("clientftfid", echo), ("status", status)]));
                }
                13..=18 => {
                    let rc = pick_rc(&issued, rng.range(9));
                    let fails = rng.range(2) == 1;
                    let err = fails.then(|| Error::Teamspeak("refused".into()));
                    let rows = std::mem::take(&mut held);
                    tracker.resolve(rc, err);
                    if let Some((id, cmd)) = in_flight.remove(&rc)
                        && modelled
                    {
                        let spec = response_spec(cmd);
                        let own = OWN_CLIENT.to_string();
                        let data: Vec<HashMap<String, String>> = rows
                            .into_iter()
                            .filter(|(source, params)| {
                                if source.is_empty() {
                                    return true;
                                }
                                let Some(ref s) = spec else {
                                    return false;
                                };
                                if !s.notifications.iter().any(|n| n.as_ref() == *source) {
                                    return false;
                                }
                                !s.own_rows_only
                                    || params.get("invokerid").map(String::as_str)
                                        == Some(own.as_str())
                            })
                            .map(|(_, params)| params)
                            .collect();
                        expected.insert(id, (fails.then_some("refused"), data));
                    }
                }
                19 => {
                    let rc = pick_rc(&issued, rng.range(9));
                    tracker.unregister(rc);
                    in_flight.remove(&rc);
                }
                20 => {
                    tracker.discard_buffer();
                    held.clear();
                }
                21..=23 => {
                    tracker.signal_welcome_complete();
                    welcomed = true;
                    held.clear();
                }
                _ => {
                    tracker.reset(Error::Teamspeak("reset".into()));
                    for (id, _) in in_flight.values() {
                        expected.insert(*id, (Some("reset"), Vec::new()));
                    }
                    in_flight.clear();
                    issued.clear();
                    held.clear();
                    welcomed = false;
                }
            }
            poll_all(&mut receivers, &mut outcomes);
        }
        poll_all(&mut receivers, &mut outcomes);

        for (id, results) in &outcomes {
            assert_eq!(results.len(), 1, "command {id} settled more than once");
        }
        if !modelled {
            return;
        }
        for (id, (want_err, want_data)) in &expected {
            let got = outcomes
                .get(id)
                .and_then(|v| v.first())
                .unwrap_or_else(|| panic!("command {id} missing outcome"));
            match (want_err, &got.err) {
                (None, None) => {}
                (Some(msg), Some(Error::Teamspeak(got_msg))) => assert_eq!(got_msg, msg),
                (w, g) => panic!("command {id} err mismatch: want {w:?}, got {g:?}"),
            }
            assert_eq!(&got.data, want_data, "command {id} data mismatch");
        }
        for id in outcomes.keys() {
            assert!(
                expected.contains_key(id),
                "unexpected answer for command {id}"
            );
        }
    }

    #[test]
    fn fuzz_plain_commands_match_reference_model() {
        let mut rng = Rng(0x5EED_CAFE_1234_5678);
        for _ in 0..500 {
            run_fuzz_sequence(&mut rng, PLAIN, true);
        }
    }

    #[test]
    fn fuzz_correlated_commands_settle_at_most_once_without_panicking() {
        let mut rng = Rng(0xDEAD_BEEF_9ABC_DEF0);
        for _ in 0..500 {
            run_fuzz_sequence(&mut rng, PLAIN_AND_CORRELATED, false);
        }
    }
}
