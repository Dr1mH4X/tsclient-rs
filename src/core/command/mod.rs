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

/// Build a command line from a parameter map; keys and values are escaped alike.
pub fn build_command(cmd: &str, params: HashMap<String, String>) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(1 + params.len());
    parts.push(escape(cmd).0);
    for (k, v) in params {
        parts.push(format!("{}={}", escape(&k).0, escape(&v).0));
    }
    parts.join(" ")
}

/// Build a TS3 command string preserving parameter order.
pub fn build_command_ordered(cmd: &str, params: &[(&str, &str)]) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(1 + params.len());
    parts.push(escape(cmd).0);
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
    fn test_escape_and_unescape() {
        assert_eq!(escape("hello world").0, "hello\\sworld");
        assert_eq!(escape("a|b").0, "a\\pb");
        assert_eq!(escape("a\\b").0, "a\\\\b");
        assert_eq!(escape("a/b").0, "a\\/b");
        assert_eq!(escape("\x07\x08\x0C\n\r\t\x0B").0, "\\a\\b\\f\\n\\r\\t\\v");
        // Single-pass unescape: `\\s` comes back as `\s`, not a space.
        assert_eq!(unescape("\\\\s"), "\\s");
        assert_eq!(unescape("\\q"), "\\q");
        assert_eq!(unescape("\\"), "\\");

        let samples = [
            "hello world",
            "pipe|test",
            "back\\slash",
            "new\nline",
            "tab\there",
            "mix /|\\  \n",
            "hello world | test\\foo/bar\nnewline",
            "\x07\x08\x0C\r\x0B",
        ];
        for s in samples {
            assert_eq!(unescape(&escape(s).0), s);
        }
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

        assert_eq!(build_command("whoami", HashMap::new()), "whoami");
    }

    #[test]
    fn test_build_command_always_emits_equals_for_empty_values() {
        let mut empty_regular = HashMap::new();
        empty_regular.insert("cpw".to_string(), String::new());
        assert_eq!(
            build_command("clientmove", empty_regular),
            "clientmove cpw="
        );

        // Unlike `build_command_ordered`, `build_command` always emits `escape(k)=escape(v)`
        // and never converts `-flag` with an empty value into a bare switch.
        let mut empty_dash = HashMap::new();
        empty_dash.insert("-uid".to_string(), String::new());
        assert_eq!(build_command("clientlist", empty_dash), "clientlist -uid=");
    }

    #[test]
    fn test_build_command_escapes_keys_and_values() {
        let mut params = HashMap::new();
        params.insert("a b=c".to_string(), "1".to_string());
        assert_eq!(build_command("x", params), "x a\\sb=c=1");
        assert_eq!(build_command_ordered("x", &[("a|b", "2")]), "x a\\pb=2");
    }

    #[test]
    fn test_build_command_ordered_preserves_order_and_flag_rules() {
        assert_eq!(
            build_command_ordered("clientmove", &[("clid", "1"), ("cid", "5")]),
            "clientmove clid=1 cid=5"
        );
        assert_eq!(
            build_command_ordered(
                "clientlist",
                &[("-uid", ""), ("-away", ""), ("-voice", "1"), ("cpw", "")],
            ),
            "clientlist -uid -away -voice=1 cpw="
        );
    }

    #[test]
    fn test_is_command_name() {
        for valid in [
            "error",
            "clientlist",
            "notify_presigned_urls",
            "s3ft_getpresignedurl",
            "cmd123",
        ] {
            assert!(is_command_name(valid), "{valid} should be a command name");
        }
        for invalid in ["", "-1", "clid=10", "-uid", "a b", "caf\u{00e9}"] {
            assert!(
                !is_command_name(invalid),
                "{invalid:?} should not be a command name"
            );
        }
    }

    #[test]
    fn test_parse_command() {
        let cmd = parse_command("error id=0 msg=ok return_code=1").expect("parsed error");
        assert_eq!(cmd.name, "error");
        assert_eq!(cmd.params.get("id").map(String::as_str), Some("0"));
        assert_eq!(cmd.params.get("msg").map(String::as_str), Some("ok"));
        assert_eq!(cmd.params.get("return_code").map(String::as_str), Some("1"));
    }

    #[test]
    fn test_parse_command_flags_and_unescaping() {
        let flags = parse_command("clientlist -uid -groups").expect("parsed clientlist");
        assert_eq!(flags.name, "clientlist");
        assert_eq!(flags.params.get("-uid").map(String::as_str), Some(""));
        assert_eq!(flags.params.get("-groups").map(String::as_str), Some(""));

        let msg = parse_command("sendtextmessage msg=hello\\sworld").expect("parsed message");
        assert_eq!(
            msg.params.get("msg").map(String::as_str),
            Some("hello world")
        );
    }

    #[test]
    fn test_parse_command_skip_non_printable() {
        let cmd = parse_command("\x00\x01\x02clientinfo clid=100").expect("parsed clientinfo");
        assert_eq!(cmd.name, "clientinfo");
        assert_eq!(cmd.params.get("clid").map(String::as_str), Some("100"));

        let err = parse_command("\x01\x02error id=0 msg=ok").expect("parsed error");
        assert_eq!(err.name, "error");
    }

    #[test]
    fn test_parse_command_empty_and_leading_space() {
        assert!(parse_command("").is_none());
        assert!(parse_command(" error id=0").is_none());
    }

    #[test]
    fn test_parse_command_nameless_rows_and_negative_feedback() {
        let row = parse_command("clid=10 cid=2 client_database_id=10 client_nickname=raw-probe1")
            .expect("parsed response row");
        assert_eq!(row.name, "");
        assert_eq!(row.params.get("clid").map(String::as_str), Some("10"));
        assert_eq!(row.params.get("cid").map(String::as_str), Some("2"));
        assert_eq!(
            row.params.get("client_nickname").map(String::as_str),
            Some("raw-probe1")
        );

        let batch = [
            (
                "cid=1 pid=0 channel_order=0 channel_name=Default\\sChannel",
                "1",
                "0",
            ),
            ("cid=2 pid=0 channel_order=1 channel_name=Alpha", "2", "1"),
        ];
        for (line, cid, order) in batch {
            let parsed = parse_command(line).expect("parsed batch row");
            assert_eq!(parsed.name, "");
            assert_eq!(parsed.params.get("cid").map(String::as_str), Some(cid));
            assert_eq!(
                parsed.params.get("channel_order").map(String::as_str),
                Some(order)
            );
        }

        let feedback = parse_command("-1 id=2 msg=bad\\scommand").expect("parsed feedback");
        assert_eq!(feedback.name, "");
        assert_eq!(feedback.params.get("id").map(String::as_str), Some("2"));
        assert_eq!(
            feedback.params.get("msg").map(String::as_str),
            Some("bad command")
        );
    }

    #[test]
    fn test_parse_command_ts6_underscores_bare_names_and_special_keys() {
        let urls =
            parse_command("notify_presigned_urls return_code=2 url=https:\\/\\/b.s3\\/k key=\\/k")
                .expect("parsed ts6 notification");
        assert_eq!(urls.name, "notify_presigned_urls");
        assert_eq!(
            urls.params.get("url").map(String::as_str),
            Some("https://b.s3/k")
        );
        assert_eq!(urls.params.get("key").map(String::as_str), Some("/k"));

        let empty = parse_command("notify_s3ft_file_list b64_json return_code=3")
            .expect("parsed empty list");
        assert_eq!(empty.name, "notify_s3ft_file_list");
        assert_eq!(empty.params.get("b64_json").map(String::as_str), Some(""));

        let bare = parse_command("clientlistfinished").expect("parsed bare name");
        assert_eq!(bare.name, "clientlistfinished");
        assert!(bare.params.is_empty());

        let proto = parse_command("cmd __proto__= constructor=x").expect("parsed special keys");
        assert_eq!(proto.params.get("__proto__").map(String::as_str), Some(""));
        assert_eq!(
            proto.params.get("constructor").map(String::as_str),
            Some("x")
        );
    }

    #[test]
    fn test_build_command_ordered_parse_roundtrip() {
        let params = [
            ("msg", "hello world | slash/\\end\n"),
            ("empty", ""),
            ("target", "42"),
        ];
        let encoded = build_command_ordered("sendtextmessage", &params);
        let parsed = parse_command(&encoded).expect("parsed encoded command");
        assert_eq!(parsed.name, "sendtextmessage");
        for (k, v) in params {
            assert_eq!(parsed.params.get(k).map(String::as_str), Some(v));
        }
    }

    #[test]
    fn test_bare_flags_in_build_command_ordered() {
        assert_eq!(
            build_command_ordered("clientlist", &[("-uid", ""), ("-away", "")]),
            "clientlist -uid -away"
        );
    }
}
