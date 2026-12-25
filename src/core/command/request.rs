//! Transport-agnostic command requests, execution options, and encoding
//! — mirrors `teamspeak-js/src/core/command/request.ts`.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::core::command::build_command_owned;
use crate::core::command::responses::ResponseSpec;
use crate::core::command_name::CommandName;
use crate::core::errors::Error;
use crate::core::types::AbortSignal;

/// A parameter value as supplied to [`CommandRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamValue {
    String(String),
    Int(i64),
    Uint(u64),
    Bool(bool),
    None,
}

impl ParamValue {
    fn encode(&self) -> Option<String> {
        match self {
            Self::None => None,
            Self::Bool(b) => Some(if *b { "1" } else { "0" }.to_string()),
            Self::Int(v) => Some(v.to_string()),
            Self::Uint(v) => Some(v.to_string()),
            Self::String(s) => Some(s.clone()),
        }
    }
}

impl From<String> for ParamValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for ParamValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}

impl From<i32> for ParamValue {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i64> for ParamValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u16> for ParamValue {
    fn from(v: u16) -> Self {
        Self::Uint(u64::from(v))
    }
}

impl From<u32> for ParamValue {
    fn from(v: u32) -> Self {
        Self::Uint(u64::from(v))
    }
}

impl From<u64> for ParamValue {
    fn from(v: u64) -> Self {
        Self::Uint(v)
    }
}

impl From<usize> for ParamValue {
    fn from(v: usize) -> Self {
        Self::Uint(v as u64)
    }
}

impl From<bool> for ParamValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl<T: Into<ParamValue>> From<Option<T>> for ParamValue {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::None,
        }
    }
}

/// A command and its parameters in wire order, before transport encoding.
#[derive(Debug, Clone)]
pub struct CommandRequest {
    pub command: String,
    pub params: Vec<(String, ParamValue)>,
    pub rows: Vec<Vec<(String, ParamValue)>>,
    pub passwords: Vec<String>,
    pub(crate) voice_response: Option<ResponseSpec>,
}

impl CommandRequest {
    /// Create a new command request for `command`.
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            params: Vec::new(),
            rows: Vec::new(),
            passwords: Vec::new(),
            voice_response: None,
        }
    }

    /// Create a new command request from a typed [`CommandName`].
    pub fn named(command: CommandName) -> Self {
        Self::new(command.as_str())
    }

    /// Append a key-value parameter (omitted when value is [`ParamValue::None`]).
    pub fn param(mut self, key: impl Into<String>, value: impl Into<ParamValue>) -> Self {
        self.params.push((key.into(), value.into()));
        self
    }

    /// Append a switch flag (e.g. `"-uid"`), included only when `enabled` is `true`.
    pub fn flag(mut self, key: impl Into<String>, enabled: bool) -> Self {
        if enabled {
            self.params.push((key.into(), ParamValue::Bool(true)));
        }
        self
    }

    /// Set multi-row parameter groups (`|`-separated).
    pub fn with_rows(mut self, rows: Vec<Vec<(String, ParamValue)>>) -> Self {
        self.rows = rows;
        self
    }

    /// Mark parameter keys whose non-empty string values carry a password.
    pub fn with_passwords<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.passwords = keys.into_iter().map(Into::into).collect();
        self
    }
}

/// Callback invoked once when a command line is handed to the transport.
pub type OnSentCallback = Arc<dyn Fn() + Send + Sync>;

/// Per-command execution options (abort signal, timeout, and sent hook).
#[derive(Clone, Default)]
pub struct CommandOptions {
    pub signal: Option<AbortSignal>,
    pub timeout_ms: Option<u64>,
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for CommandOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandOptions")
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// An encoded wire command line passed to [`crate::LineMiddleware`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandLine {
    pub name: String,
    pub text: String,
}

/// Per-attempt options passed to [`crate::LineSender`].
#[derive(Debug, Clone, Default)]
pub struct LineOptions {
    pub signal: Option<AbortSignal>,
    pub timeout_ms: Option<u64>,
}

/// Transport-agnostic command execution interface, mirroring JS `CommandExecutor`.
#[async_trait::async_trait]
pub trait CommandExecutor: Send + Sync {
    /// Send a structured [`CommandRequest`] and return the rows that answer it.
    async fn send(
        &self,
        request: CommandRequest,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error>;
}

/// Whether `key` is a valid TeamSpeak parameter key (`/^-?[A-Za-z0-9_]+$/`).
pub fn is_valid_param_key(key: &str) -> bool {
    let rest = key.strip_prefix('-').unwrap_or(key);
    !rest.is_empty()
        && rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Encode a [`CommandRequest`] into a TeamSpeak wire command line.
///
/// `encode_password` transforms non-empty password parameter values (e.g.
/// `hash_password` for voice clients, identity for ServerQuery). Empty password
/// strings are sent verbatim as `key=`.
pub fn encode_request<F>(request: &CommandRequest, encode_password: F) -> Result<String, Error>
where
    F: Fn(&str) -> String,
{
    let encode_list = |params: &[(String, ParamValue)]| -> Result<Vec<(String, String)>, Error> {
        let mut out = Vec::with_capacity(params.len());
        for (key, value) in params {
            if !is_valid_param_key(key) {
                return Err(Error::Teamspeak(format!(
                    "{key:?} is not a parameter name"
                )));
            }
            if key.starts_with('-') {
                if matches!(value, ParamValue::Bool(true)) {
                    out.push((key.clone(), String::new()));
                }
                continue;
            }
            if request.passwords.iter().any(|p| p == key) {
                if let ParamValue::String(s) = value {
                    if !s.is_empty() {
                        out.push((key.clone(), encode_password(s)));
                        continue;
                    }
                }
            }
            if let Some(encoded) = value.encode() {
                out.push((key.clone(), encoded));
            }
        }
        Ok(out)
    };

    let mut first_params = encode_list(&request.params)?;
    let (first_row, rest_rows) = match request.rows.split_first() {
        Some((first, rest)) => (Some(first), rest),
        None => (None, &[][..]),
    };
    if let Some(first) = first_row {
        first_params.extend(encode_list(first)?);
    }

    let mut line = build_command_owned(&request.command, &first_params);
    for row in rest_rows {
        let encoded_row = encode_list(row)?;
        let built = build_command_owned("", &encoded_row);
        line.push('|');
        line.push_str(built.strip_prefix(' ').unwrap_or(&built));
    }
    Ok(line)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::helpers::hash_password;

    #[test]
    fn encodes_flags_passwords_and_rows() {
        let req = CommandRequest::named(CommandName::FTDeleteFile)
            .param("cid", 1u64)
            .param("cpw", "secret")
            .with_passwords(["cpw"])
            .with_rows(vec![
                vec![("name".into(), "/a".into())],
                vec![("name".into(), "/b".into())],
            ]);
        let line = encode_request(&req, hash_password).unwrap();
        assert_eq!(
            line,
            format!(
                "ftdeletefile cid=1 cpw={} name=\\/a|name=\\/b",
                crate::core::command::escape(&hash_password("secret")).0
            )
        );
    }

    #[test]
    fn preserves_empty_password_and_empty_rows() {
        let req = CommandRequest::new("clientmove")
            .param("clid", 5u16)
            .param("cid", 2u64)
            .param("cpw", "")
            .with_passwords(["cpw"]);
        assert_eq!(
            encode_request(&req, hash_password).unwrap(),
            "clientmove clid=5 cid=2 cpw="
        );
    }

    #[test]
    fn rejects_invalid_param_key() {
        let req = CommandRequest::new("clientlist").param("bad key", "1");
        assert!(encode_request(&req, hash_password).is_err());
        let req2 = CommandRequest::new("clientlist").param("--double", true);
        assert!(encode_request(&req2, hash_password).is_err());
    }
}
