//! Command building, parsing, IDs, request encoding, and response specs
//! — mirrors `teamspeak-js/src/core/command/`.

pub mod ids;
pub mod request;
pub mod responses;

use std::collections::HashMap;

use crate::core::types::EscapedString;

pub use ids::*;
pub use request::*;
pub use responses::*;

const ESCAPE_MAP: &[(char, &str)] = &[
    ('\\', "\\\\"),
    ('/', "\\/"),
    (' ', "\\s"),
    ('|', "\\p"),
    ('\x07', "\\a"),
    ('\x08', "\\b"),
    ('\x0C', "\\f"),
    ('\n', "\\n"),
    ('\r', "\\r"),
    ('\t', "\\t"),
    ('\x0B', "\\v"),
];

pub fn escape(s: &str) -> EscapedString {
    let mut result = s.to_string();
    for &(from, to) in ESCAPE_MAP {
        result = result.replace(from, to);
    }
    EscapedString(result)
}

pub fn unescape(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('\\') => result.push('\\'),
                Some('/') => result.push('/'),
                Some('s') => result.push(' '),
                Some('p') => result.push('|'),
                Some('a') => result.push('\x07'),
                Some('b') => result.push('\x08'),
                Some('f') => result.push('\x0C'),
                Some('n') => result.push('\n'),
                Some('r') => result.push('\r'),
                Some('t') => result.push('\t'),
                Some('v') => result.push('\x0B'),
                Some(next) => {
                    result.push('\\');
                    result.push(next);
                }
                None => {
                    result.push('\\');
                }
            }
        } else {
            result.push(c);
        }
    }
    result
}

#[derive(Debug, Clone)]
pub struct Command {
    pub name: String,
    pub params: HashMap<String, String>,
}

fn format_param(k: &str, v: &str) -> String {
    // Bare switch flags (e.g. `-uid`, `-names`, `-continueonerror`) carry no `=`.
    if k.starts_with('-') && v.is_empty() {
        escape(k).0
    } else {
        format!("{}={}", escape(k).0, escape(v).0)
    }
}

#[cfg(test)]
pub fn build_command(cmd: &str, params: HashMap<String, String>) -> String {
    let mut parts: Vec<String> = vec![escape(cmd).0];
    for (k, v) in params {
        parts.push(format_param(&k, &v));
    }
    parts.join(" ")
}

pub fn build_command_ordered(cmd: &str, params: &[(&str, &str)]) -> String {
    let mut parts: Vec<String> = vec![escape(cmd).0];
    for &(k, v) in params {
        parts.push(format_param(k, v));
    }
    parts.join(" ")
}

pub(crate) fn build_command_owned(cmd: &str, params: &[(String, String)]) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(1 + params.len());
    parts.push(escape(cmd).0);
    for (k, v) in params {
        parts.push(format_param(k, v));
    }
    parts.join(" ")
}

/// Build a multi-row `|`-separated batch command (aligned with `teamspeak-js` `encodeRequest`).
///
/// `common` parameters (including switches such as `-continueonerror`) are placed in the first
/// row before `rows[0]`, and subsequent entries in `rows` are appended with `|`.
/// Returns `None` when `rows` is empty so callers never send a malformed empty batch.
pub(crate) fn build_command_rows(
    cmd: &str,
    common: &[(String, String)],
    rows: &[Vec<(String, String)>],
) -> Option<String> {
    let (first, rest) = rows.split_first()?;
    let mut first_parts: Vec<String> = Vec::with_capacity(1 + common.len() + first.len());
    first_parts.push(escape(cmd).0);
    for (k, v) in common {
        first_parts.push(format_param(k, v));
    }
    for (k, v) in first {
        first_parts.push(format_param(k, v));
    }
    let mut out = first_parts.join(" ");
    for row in rest {
        out.push('|');
        let row_parts: Vec<String> = row.iter().map(|(k, v)| format_param(k, v)).collect();
        out.push_str(&row_parts.join(" "));
    }
    Some(out)
}

/// Whether `token` is a TeamSpeak command name (`/^[A-Za-z0-9_]+$/`).
pub fn is_command_name(token: &str) -> bool {
    !token.is_empty()
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn parse_command(s: &str) -> Option<Command> {
    if s.is_empty() {
        return None;
    }

    // Skip leading non-printable bytes (< 0x20 or > 0x7E)
    let start = s
        .find(|c: char| c as u32 >= 0x20 && c as u32 <= 0x7E)
        .unwrap_or(0);
    let s = &s[start..];

    let parts: Vec<&str> = s.split(' ').collect();
    let first = *parts.first()?;
    if first.is_empty() {
        return None;
    }

    let (name, param_start) = if is_command_name(first) {
        (first.to_string(), 1)
    } else {
        (String::new(), 0)
    };

    let mut params = HashMap::new();
    for p in &parts[param_start..] {
        if p.is_empty() {
            continue;
        }
        if let Some(eq_idx) = p.find('=') {
            let k = unescape(&p[..eq_idx]);
            let v = unescape(&p[eq_idx + 1..]);
            params.insert(k, v);
        } else {
            params.insert(unescape(p), String::new());
        }
    }

    Some(Command { name, params })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_roundtrip() {
        let input = "hello world | test\\foo/bar\nnewline";
        let escaped = escape(input);
        let unescaped = unescape(&escaped.0);
        assert_eq!(input, unescaped);
    }

    #[test]
    fn test_build_command() {
        let mut params = HashMap::new();
        params.insert("msg".to_string(), "hello world".to_string());
        params.insert("target".to_string(), "1".to_string());
        let cmd = build_command("sendtextmessage", params);
        assert!(cmd.starts_with("sendtextmessage"));
        assert!(cmd.contains("msg=hello\\sworld"));
        assert!(cmd.contains("target=1"));
    }

    #[test]
    fn test_parse_command() {
        let cmd = parse_command("clientinfo clid=100").unwrap();
        assert_eq!(cmd.name, "clientinfo");
        assert_eq!(cmd.params.get("clid").unwrap(), "100");
    }

    #[test]
    fn test_parse_command_skip_non_printable() {
        let input = "\x00\x01\x02clientinfo clid=100";
        let cmd = parse_command(input).unwrap();
        assert_eq!(cmd.name, "clientinfo");
    }

    #[test]
    fn test_parse_command_empty() {
        assert!(parse_command("").is_none());
    }

    #[test]
    fn test_bare_flags_and_multi_row_batch_encoder() {
        assert_eq!(
            build_command_ordered("clientlist", &[("-uid", ""), ("-away", "")]),
            "clientlist -uid -away"
        );
        assert_eq!(
            build_command_rows("clientmove", &[("cid".into(), "3".into())], &[]),
            None
        );
        assert_eq!(
            build_command_rows(
                "clientmove",
                &[
                    ("-continueonerror".into(), String::new()),
                    ("cid".into(), "3".into()),
                ],
                &[
                    vec![("clid".into(), "5".into())],
                    vec![("clid".into(), "6".into())],
                ],
            )
            .as_deref(),
            Some("clientmove -continueonerror cid=3 clid=5|clid=6")
        );
        assert_eq!(
            build_command_rows("clientmute", &[], &[vec![("clid".into(), "9".into())]],).as_deref(),
            Some("clientmute clid=9")
        );
    }
}
