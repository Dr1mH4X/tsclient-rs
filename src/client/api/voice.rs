//! Commands only the voice protocol has — mirrors `teamspeak-js/src/client/api/voice.ts`.
//!
//! ServerQuery has no channel subscriptions (a query client receives events for
//! every channel once registered) and no `channelgetdescription` (its
//! `channelinfo` already includes the description). These functions take any
//! [`CommandExecutor`] so callers and tests can pass either a [`crate::Client`]
//! or a mock executor.

use std::collections::HashMap;

use crate::core::command::ids::{ChannelID, ClientID};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, ErrorCode, NoDataError};

/// Fetch a channel's description (`channelgetdescription`), which `list_channels`
/// omits for bandwidth.
///
/// The server answers with a `notifychanneledited` row that the voice client
/// correlates with this command without reporting it as a channel edit event.
/// Returns [`Error::NoData`] if no matching row carries `channel_description`.
pub async fn get_channel_description<C: CommandExecutor + ?Sized>(
    client: &C,
    cid: ChannelID,
    options: Option<&CommandOptions>,
) -> Result<String, Error> {
    let req = CommandRequest::named(CommandName::ChannelGetDescription).param("cid", cid);
    let rows = client.send(req, options.cloned()).await?;
    let cid_str = cid.to_string();
    // Another `notifychanneledited` can arrive while waiting (a real edit with
    // other properties), so pick the row for `cid` that carries `channel_description`.
    // A missing answer is not an empty description.
    rows.into_iter()
        .find(|row| {
            row.get("cid").map(String::as_str) == Some(cid_str.as_str())
                && row.contains_key("channel_description")
        })
        .and_then(|mut row| row.remove("channel_description"))
        .ok_or_else(|| Error::NoData(NoDataError::new("channelgetdescription")))
}

/// Fetch the virtual server's properties as sent on request (`servergetvariables`).
///
/// Returns the first row containing any `virtualserver_*` key verbatim, live
/// counters included. Returns [`Error::NoData`] if no such row arrives.
pub async fn get_server_variables<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let rows = client
        .send(
            CommandRequest::named(CommandName::ServerGetVariables),
            options.cloned(),
        )
        .await?;
    rows.into_iter()
        .find(|row| row.keys().any(|key| key.starts_with("virtualserver_")))
        .ok_or_else(|| Error::NoData(NoDataError::new("servergetvariables")))
}

/// Subscribe to a channel (`channelsubscribe`) to see its clients and their
/// changes without joining it.
pub async fn subscribe_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    cid: ChannelID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelSubscribe).param("cid", cid);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Stop seeing a subscribed channel's clients (`channelunsubscribe`).
///
/// The channel this client is currently in cannot be unsubscribed from: the
/// command succeeds and changes nothing.
pub async fn unsubscribe_channel<C: CommandExecutor + ?Sized>(
    client: &C,
    cid: ChannelID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelUnsubscribe).param("cid", cid);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Subscribe to every channel on the server (`channelsubscribeall`).
pub async fn subscribe_all_channels<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelSubscribeAll);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Unsubscribe from every channel except the one this client is in (`channelunsubscribeall`).
pub async fn unsubscribe_all_channels<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelUnsubscribeAll);
    client.send(req, options.cloned()).await?;
    Ok(())
}

async fn password_matches<C: CommandExecutor + ?Sized>(
    client: &C,
    request: CommandRequest,
    options: Option<&CommandOptions>,
    mismatch: ErrorCode,
) -> Result<bool, Error> {
    match client.send(request, options.cloned()).await {
        Ok(_) => Ok(true),
        Err(err) if err.is_server_error_code(mismatch) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Check whether `password` matches the server's password (`verifyserverpassword`).
///
/// Pass `password` in cleartext; the voice client hashes non-empty passwords on
/// the wire. Error `1028` ([`ErrorCode::ServerInvalidPassword`]) maps to
/// `Ok(false)`; any other error is returned unchanged.
pub async fn verify_server_password<C: CommandExecutor + ?Sized>(
    client: &C,
    password: &str,
    options: Option<&CommandOptions>,
) -> Result<bool, Error> {
    let req = CommandRequest::named(CommandName::VerifyServerPassword)
        .param("password", password)
        .with_passwords(["password"]);
    password_matches(client, req, options, ErrorCode::ServerInvalidPassword).await
}

/// Check whether `password` matches channel `cid`'s password (`verifychannelpassword`).
///
/// Pass `password` in cleartext; the voice client hashes non-empty passwords on
/// the wire. Error `781` ([`ErrorCode::ChannelInvalidPassword`]) maps to
/// `Ok(false)`; any other error (such as unknown channel `768`) is returned unchanged.
pub async fn verify_channel_password<C: CommandExecutor + ?Sized>(
    client: &C,
    cid: ChannelID,
    password: &str,
    options: Option<&CommandOptions>,
) -> Result<bool, Error> {
    let req = CommandRequest::named(CommandName::VerifyChannelPassword)
        .param("cid", cid)
        .param("password", password)
        .with_passwords(["password"]);
    password_matches(client, req, options, ErrorCode::ChannelInvalidPassword).await
}

async fn send_mute<C: CommandExecutor + ?Sized>(
    client: &C,
    command: CommandName,
    client_ids: &[ClientID],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if client_ids.is_empty() {
        return Ok(());
    }
    let rows = client_ids
        .iter()
        .map(|&clid| vec![("clid".to_string(), ParamValue::from(clid))])
        .collect();
    let req = CommandRequest::named(command).with_rows(rows);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Locally mute voice from the given clients (`clientmute`).
///
/// Sends one `clid` row per client in a single command; an empty slice is a
/// no-op that sends nothing.
pub async fn mute_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    client_ids: &[ClientID],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    send_mute(client, CommandName::ClientMute, client_ids, options).await
}

/// Locally unmute voice from the given clients (`clientunmute`).
///
/// Sends one `clid` row per client in a single command; an empty slice is a
/// no-op that sends nothing.
pub async fn unmute_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    client_ids: &[ClientID],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    send_mute(client, CommandName::ClientUnmute, client_ids, options).await
}

/// Set this client's own ServerQuery login name (`clientsetserverquerylogin`)
/// and return the one-time password generated by the server.
///
/// Returns [`Error::NoData`] if the server returns no row or an empty password.
pub async fn set_query_login<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    options: Option<&CommandOptions>,
) -> Result<String, Error> {
    let req = CommandRequest::named(CommandName::ClientSetServerQueryLogin)
        .param("client_login_name", name);
    let rows = client.send(req, options.cloned()).await?;
    rows.into_iter()
        .next()
        .and_then(|mut row| row.remove("client_login_password"))
        .filter(|password| !password.is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("clientsetserverquerylogin")))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use crate::core::command::{encode_request, escape};
    use crate::core::helpers::hash_password;
    use crate::core::types::AbortSignal;

    use super::*;

    type Response = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        requests: Mutex<Vec<CommandRequest>>,
        seen_options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<Response>>,
    }

    impl FakeExec {
        fn new(responses: Vec<Response>) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                requests: Mutex::new(Vec::new()),
                seen_options: Mutex::new(Vec::new()),
                responses: Mutex::new(VecDeque::from(responses)),
            }
        }

        fn empty() -> Self {
            Self::new(Vec::new())
        }

        fn sent(&self) -> Vec<String> {
            self.lines.lock().expect("lines lock").clone()
        }

        fn seen_options(&self) -> Vec<Option<CommandOptions>> {
            self.seen_options.lock().expect("options lock").clone()
        }

        fn last_request(&self) -> CommandRequest {
            self.requests
                .lock()
                .expect("requests lock")
                .last()
                .cloned()
                .expect("at least one recorded request")
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, hash_password)?;
            self.lines.lock().expect("lines lock").push(line);
            self.requests.lock().expect("requests lock").push(request);
            self.seen_options
                .lock()
                .expect("options lock")
                .push(options);
            self.responses
                .lock()
                .expect("responses lock")
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    fn server_error(code: ErrorCode, message: &str) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: message.to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn get_channel_description_matches_cid_and_handles_empty_or_missing() {
        let exec = FakeExec::new(vec![
            Ok(vec![
                row(&[("cid", "7"), ("channel_topic", "Unrelated edit")]),
                row(&[("cid", "8"), ("channel_description", "Other channel")]),
                row(&[("cid", "7"), ("channel_description", "Channel rules\nhere")]),
            ]),
            Ok(vec![row(&[("cid", "7"), ("channel_description", "")])]),
            Ok(Vec::new()),
            Ok(vec![row(&[("cid", "7"), ("channel_topic", "Only topic")])]),
            Ok(vec![row(&[
                ("cid", "9"),
                ("channel_description", "Wrong cid"),
            ])]),
        ]);

        let opts = CommandOptions {
            timeout_ms: Some(1_500),
            ..CommandOptions::default()
        };
        let desc = get_channel_description(&exec, 7, Some(&opts))
            .await
            .expect("matched channel description");
        assert_eq!(desc, "Channel rules\nhere");

        let empty_desc = get_channel_description(&exec, 7, None)
            .await
            .expect("empty description is valid");
        assert_eq!(empty_desc, "");

        for _ in 0..3 {
            let err = get_channel_description(&exec, 7, None)
                .await
                .expect_err("missing answer must return NoDataError");
            assert!(matches!(
                err,
                Error::NoData(NoDataError { ref command, .. }) if command == "channelgetdescription"
            ));
        }

        assert_eq!(exec.sent().len(), 5);
        assert_eq!(exec.sent()[0], "channelgetdescription cid=7");
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(1_500)
        );
    }

    #[tokio::test]
    async fn get_server_variables_filters_for_virtualserver_row_and_rejects_missing() {
        let expected_row = row(&[
            ("virtualserver_name", "Main Server"),
            ("virtualserver_clientsonline", "12"),
            ("virtualserver_uptime", "425"),
        ]);
        let exec = FakeExec::new(vec![
            Ok(vec![
                row(&[]),
                row(&[("clid", "1"), ("client_nickname", "stray")]),
                expected_row.clone(),
                row(&[("virtualserver_name", "Second Row Ignored")]),
            ]),
            Ok(Vec::new()),
            Ok(vec![row(&[("clid", "1"), ("other", "value")])]),
        ]);

        let opts = CommandOptions {
            timeout_ms: Some(3_000),
            ..CommandOptions::default()
        };
        let vars = get_server_variables(&exec, Some(&opts))
            .await
            .expect("matched virtualserver row");
        assert_eq!(vars, expected_row);
        assert_eq!(exec.sent()[0], "servergetvariables");
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(3_000)
        );

        for _ in 0..2 {
            let err = get_server_variables(&exec, None)
                .await
                .expect_err("missing virtualserver_* row must return NoDataError");
            assert!(matches!(
                err,
                Error::NoData(NoDataError { ref command, .. }) if command == "servergetvariables"
            ));
        }
    }

    #[tokio::test]
    async fn channel_subscriptions_encode_commands_forward_options_and_propagate_errors() {
        let exec = FakeExec::new(vec![
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Err(server_error(
                ErrorCode::PermissionsClientInsufficient,
                "insufficient client permissions",
            )),
        ]);

        let opts = CommandOptions {
            timeout_ms: Some(2_000),
            ..CommandOptions::default()
        };
        subscribe_channel(&exec, 5, Some(&opts))
            .await
            .expect("subscribe_channel");
        unsubscribe_channel(&exec, 5, None)
            .await
            .expect("unsubscribe_channel");
        subscribe_all_channels(&exec, None)
            .await
            .expect("subscribe_all_channels");
        unsubscribe_all_channels(&exec, None)
            .await
            .expect("unsubscribe_all_channels");

        let err = subscribe_channel(&exec, 99, None)
            .await
            .expect_err("server error must propagate");
        assert!(err.is_server_error_code(ErrorCode::PermissionsClientInsufficient));

        assert_eq!(
            exec.sent(),
            vec![
                "channelsubscribe cid=5",
                "channelunsubscribe cid=5",
                "channelsubscribeall",
                "channelunsubscribeall",
                "channelsubscribe cid=99",
            ]
        );
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(2_000)
        );
    }

    #[tokio::test]
    async fn verify_server_password_hashes_and_maps_1028_only() {
        let exec = FakeExec::empty();
        assert!(
            verify_server_password(&exec, "pw", None)
                .await
                .expect("password match")
        );
        assert_eq!(exec.last_request().passwords, vec!["password".to_string()]);
        assert!(
            verify_server_password(&exec, "", None)
                .await
                .expect("empty password")
        );
        assert_eq!(
            exec.sent(),
            vec![
                format!(
                    "verifyserverpassword password={}",
                    escape(&hash_password("pw")).0
                ),
                "verifyserverpassword password=".to_string(),
            ]
        );

        let mismatch = FakeExec::new(vec![Err(server_error(
            ErrorCode::ServerInvalidPassword,
            "invalid server password",
        ))]);
        assert!(
            !verify_server_password(&mismatch, "x", None)
                .await
                .expect("1028 maps to Ok(false)")
        );

        let other = FakeExec::new(vec![Err(server_error(
            ErrorCode::ChannelInvalidPassword,
            "nope",
        ))]);
        let err = verify_server_password(&other, "x", None)
            .await
            .expect_err("other server errors must propagate");
        assert!(err.is_server_error_code(ErrorCode::ChannelInvalidPassword));
    }

    #[tokio::test]
    async fn verify_channel_password_hashes_and_maps_781_only() {
        let exec = FakeExec::empty();
        assert!(
            verify_channel_password(&exec, 3, "hunter2", None)
                .await
                .expect("channel password match")
        );
        assert_eq!(exec.last_request().passwords, vec!["password".to_string()]);
        assert!(
            verify_channel_password(&exec, 3, "", None)
                .await
                .expect("empty channel password")
        );
        assert_eq!(
            exec.sent(),
            vec![
                format!(
                    "verifychannelpassword cid=3 password={}",
                    escape(&hash_password("hunter2")).0
                ),
                "verifychannelpassword cid=3 password=".to_string(),
            ]
        );

        let mismatch = FakeExec::new(vec![Err(server_error(
            ErrorCode::ChannelInvalidPassword,
            "invalid channel password",
        ))]);
        assert!(
            !verify_channel_password(&mismatch, 3, "x", None)
                .await
                .expect("781 maps to Ok(false)")
        );

        let unknown = FakeExec::new(vec![Err(server_error(
            ErrorCode::ChannelInvalidID,
            "invalid channelID",
        ))]);
        let err = verify_channel_password(&unknown, 9, "x", None)
            .await
            .expect_err("unknown channel error must propagate");
        assert!(err.is_server_error_code(ErrorCode::ChannelInvalidID));
    }

    #[tokio::test]
    async fn mute_and_unmute_clients_send_piped_rows_and_skip_empty_slices() {
        let exec = FakeExec::empty();
        let opts = CommandOptions {
            timeout_ms: Some(4_000),
            ..CommandOptions::default()
        };
        mute_clients(&exec, &[3, 7], Some(&opts))
            .await
            .expect("mute multiple");
        unmute_clients(&exec, &[3, 7], None)
            .await
            .expect("unmute multiple");
        mute_clients(&exec, &[5], None).await.expect("mute single");
        assert_eq!(
            exec.sent(),
            vec![
                "clientmute clid=3|clid=7",
                "clientunmute clid=3|clid=7",
                "clientmute clid=5",
            ]
        );
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(4_000)
        );

        let empty_exec = FakeExec::empty();
        mute_clients(&empty_exec, &[], None)
            .await
            .expect("empty mute");
        unmute_clients(&empty_exec, &[], None)
            .await
            .expect("empty unmute");
        assert!(empty_exec.sent().is_empty());
    }

    #[tokio::test]
    async fn set_query_login_returns_password_forwards_options_and_rejects_missing() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[("client_login_password", "+3ESzOM3")])]),
            Ok(Vec::new()),
            Ok(vec![row(&[])]),
            Ok(vec![row(&[("client_login_password", "")])]),
        ]);

        let signal = AbortSignal::new();
        let opts = CommandOptions {
            signal: Some(signal),
            timeout_ms: Some(2_500),
            on_sent: None,
        };
        let password = set_query_login(&exec, "my login", Some(&opts))
            .await
            .expect("generated query password");
        assert_eq!(password, "+3ESzOM3");
        assert_eq!(
            exec.sent()[0],
            "clientsetserverquerylogin client_login_name=my\\slogin"
        );
        let seen_opts = exec.seen_options();
        let seen = seen_opts[0].as_ref().expect("options should be forwarded");
        assert_eq!(seen.timeout_ms, Some(2_500));
        assert!(seen.signal.is_some());

        for _ in 0..3 {
            let err = set_query_login(&exec, "x", None)
                .await
                .expect_err("missing or empty password must return NoDataError");
            assert!(matches!(
                err,
                Error::NoData(NoDataError { ref command, .. }) if command == "clientsetserverquerylogin"
            ));
        }
    }
}
