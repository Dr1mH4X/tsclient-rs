use std::net::Ipv6Addr;

use base64::Engine as _;
use sha1::{Digest as _, Sha1};

use crate::Error;
use crate::errors::InvalidAddressError;

/// Encode a password for the TeamSpeak voice command protocol:
/// empty string stays empty; non-empty string becomes `base64(sha1(utf8_bytes))`.
pub fn hash_password(password: &str) -> String {
    if password.is_empty() {
        return String::new();
    }
    let digest = Sha1::digest(password.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(digest)
}

/// Extract the leading major version number from a `virtualserver_version` string.
pub(crate) fn parse_major_version(version: &str) -> Option<u32> {
    let trimmed = version.trim_start();
    let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    trimmed[..digits].parse::<u32>().ok()
}

/// Parse a TeamSpeak address without confusing an IPv6 colon for a port separator.
pub(crate) fn split_host_port<'a>(address: &'a str, default_port: &'a str) -> (&'a str, &'a str) {
    let input = address.trim();
    if let Some(rest) = input.strip_prefix('[') {
        if let Some(closing) = rest.find(']') {
            let host = &rest[..closing];
            let suffix = &rest[closing + 1..];
            if let Some(port) = suffix.strip_prefix(':') {
                if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) {
                    return (host, port);
                }
            }
            if suffix.is_empty() {
                return (host, default_port);
            }
        }
    }

    if input.parse::<Ipv6Addr>().is_ok() {
        return (input, default_port);
    }

    if let Some(last_colon) = input.rfind(':') {
        let candidate_port = &input[last_colon + 1..];
        if !candidate_port.is_empty()
            && candidate_port.bytes().all(|b| b.is_ascii_digit())
            && input.find(':') == Some(last_colon)
        {
            return (&input[..last_colon], candidate_port);
        }
    }

    (input, default_port)
}

fn has_invalid_host_char(host: &str) -> bool {
    host.chars().any(|c| {
        c.is_whitespace()
            || c.is_control()
            || matches!(c, '/' | '?' | '#' | '@' | '[' | ']' | '\\')
    })
}

/// Parse and validate a connect target address (host and port 1..=65535).
pub(crate) fn parse_connect_address(address: &str) -> Result<(String, u16), Error> {
    let (host, port_str) = split_host_port(address, "9987");
    if host.is_empty() {
        return Err(Error::InvalidAddress(InvalidAddressError::new(
            address, "no host",
        )));
    }
    if has_invalid_host_char(host) || (host.contains(':') && host.parse::<Ipv6Addr>().is_err()) {
        return Err(Error::InvalidAddress(InvalidAddressError::new(
            address,
            "not a host name, IP address or host:port",
        )));
    }
    let port = port_str
        .parse::<u16>()
        .ok()
        .filter(|&p| p >= 1)
        .ok_or_else(|| {
            Error::InvalidAddress(InvalidAddressError::new(
                address,
                format!("port {port_str} is not from 1 to 65535"),
            ))
        })?;
    Ok((host.to_string(), port))
}

pub fn parse_u64(s: &str) -> u64 {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return 0;
    }
    s.parse::<u64>().unwrap_or(0)
}

pub fn parse_u16(s: &str) -> i32 {
    let v: i32 = s.parse().unwrap_or(0);
    if v < 0 || v > 65535 {
        return 0;
    }
    v
}

pub fn parse_i10(s: &str) -> i32 {
    s.parse().unwrap_or(0)
}

pub(crate) fn parse_f64(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    match s.parse::<f64>() {
        Ok(v) if v.is_finite() => v,
        _ => 0.0,
    }
}

pub(crate) fn parse_u64_num(s: &str) -> u64 {
    if s.is_empty() {
        return 0;
    }
    if let Ok(v) = s.parse::<u64>() {
        return v;
    }
    match s.parse::<f64>() {
        Ok(v) if v.is_finite() && v > 0.0 => v.round() as u64,
        _ => 0,
    }
}

/// Convert a millisecond duration into whole wire seconds, matching `teamspeak-js` `toWireDuration`:
/// `0` stays `0`; any positive duration under 1000ms rounds up to `1` so a short duration never becomes `0` (permanent/never).
pub(crate) fn to_wire_seconds(ms: u64) -> u64 {
    if ms == 0 {
        return 0;
    }
    let secs = ms.saturating_add(500) / 1000;
    secs.max(1)
}

pub fn split_command_rows(line: &str) -> Vec<String> {
    if !line.contains('|') {
        return vec![line.to_string()];
    }

    let first_pipe = line.find('|').unwrap_or(line.len());
    let first_segment = &line[..first_pipe];
    let (cmd_name, rest) = match first_segment.find(' ') {
        Some(space_idx) if !first_segment[..space_idx].contains('=') => {
            (Some(&first_segment[..space_idx]), &line[space_idx + 1..])
        }
        Some(_) => (None, line),
        None if first_segment.contains('=') => (None, line),
        None => return vec![line.to_string()],
    };

    let mut inherited: Vec<(String, String)> = Vec::new();
    let mut rows: Vec<String> = Vec::new();

    for part in rest.split('|') {
        let tokens: Vec<&str> = part.split(' ').filter(|t| !t.is_empty()).collect();
        if tokens.is_empty() {
            continue;
        }

        let present_keys: std::collections::HashSet<&str> = tokens
            .iter()
            .map(|token| match token.find('=') {
                Some(idx) => &token[..idx],
                None => *token,
            })
            .collect();

        let mut row_tokens: Vec<&str> = inherited
            .iter()
            .filter(|(k, _)| !present_keys.contains(k.as_str()))
            .map(|(_, token)| token.as_str())
            .collect();
        row_tokens.extend(tokens.iter().copied());

        let body = row_tokens.join(" ");
        match cmd_name {
            Some(name) => rows.push(format!("{name} {body}")),
            None => rows.push(body),
        }

        for token in tokens {
            match token.find('=') {
                Some(idx) => {
                    let key = &token[..idx];
                    if let Some(existing) = inherited.iter_mut().find(|(k, _)| k == key) {
                        existing.1 = token.to_string();
                    } else {
                        inherited.push((key.to_string(), token.to_string()));
                    }
                }
                None => {
                    inherited.retain(|(k, _)| k != token);
                }
            }
        }
    }

    if rows.is_empty() {
        vec![line.to_string()]
    } else {
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_u64() {
        assert_eq!(parse_u64(""), 0);
        assert_eq!(parse_u64("42"), 42);
        assert_eq!(parse_u64("0"), 0);
    }

    #[test]
    fn test_parse_u16() {
        assert_eq!(parse_u16("0"), 0);
        assert_eq!(parse_u16("65535"), 65535);
        assert_eq!(parse_u16("65536"), 0);
        assert_eq!(parse_u16("-1"), 0);
    }

    #[test]
    fn test_parse_i10() {
        assert_eq!(parse_i10("42"), 42);
        assert_eq!(parse_i10("0"), 0);
        assert_eq!(parse_i10("-1"), -1);
        assert_eq!(parse_i10("abc"), 0);
    }

    #[test]
    fn test_split_command_rows() {
        let result = split_command_rows("cmd1 arg1|arg2|arg3");
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], "cmd1 arg1");
        assert_eq!(result[1], "cmd1 arg2");
        assert_eq!(result[2], "cmd1 arg3");
    }

    #[test]
    fn test_split_command_rows_no_pipe() {
        let result = split_command_rows("cmd1 arg1 arg2");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], "cmd1 arg1 arg2");
    }

    #[test]
    fn test_split_command_rows_no_args() {
        let result = split_command_rows("cmd1");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], "cmd1");
    }

    #[test]
    fn test_split_command_rows_inherits_parameters_and_clears_bare_keys() {
        let result = split_command_rows(
            "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_flag_avatar=abc client_nickname=A|clid=111 client_flag_avatar client_nickname=B|clid=112 client_nickname=C",
        );
        assert_eq!(
            result,
            vec![
                "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_flag_avatar=abc client_nickname=A",
                "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=111 client_flag_avatar client_nickname=B",
                "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=112 client_nickname=C",
            ]
        );
    }

    #[test]
    fn test_split_command_rows_without_command_name_inherits_parameters() {
        let result = split_command_rows("clid=110 cid=20|clid=111|cid=30 clid=112");
        assert_eq!(
            result,
            vec!["clid=110 cid=20", "cid=20 clid=111", "cid=30 clid=112",]
        );
    }

    #[test]
    fn hash_password_keeps_empty_and_hashes_utf8_with_sha1_base64() {
        assert_eq!(hash_password(""), "");
        // SHA-1("secret") = e5e9fa1ba31ecd1ae84f75caaa474f3a663f05f4 -> base64
        assert_eq!(hash_password("secret"), "5en6G6MezRroT3XKqkdPOmY/BfQ=");
        // UTF-8 multi-byte password matches base64(sha1(utf8_bytes)).
        let expected_utf8 =
            base64::engine::general_purpose::STANDARD.encode(Sha1::digest("密码123".as_bytes()));
        assert_eq!(hash_password("密码123"), expected_utf8);
    }

    #[test]
    fn parse_connect_address_accepts_valid_hosts_and_rejects_malformed_addresses() {
        assert_eq!(
            parse_connect_address("127.0.0.1:9987").unwrap(),
            ("127.0.0.1".to_string(), 9987)
        );
        assert_eq!(
            parse_connect_address("voice.example.com").unwrap(),
            ("voice.example.com".to_string(), 9987)
        );
        assert_eq!(
            parse_connect_address("[2001:db8::1]:9988").unwrap(),
            ("2001:db8::1".to_string(), 9988)
        );
        assert_eq!(
            parse_connect_address("2001:db8::1").unwrap(),
            ("2001:db8::1".to_string(), 9987)
        );

        for invalid in [
            "127.0.0.1:70000",
            "127.0.0.1:0",
            "[::1]:99999",
            "",
            "  ",
            "bad host:9987",
            "127.0.0.1:abc",
            "[]",
            ":9987",
        ] {
            let err = parse_connect_address(invalid).expect_err(invalid);
            assert!(
                matches!(err, Error::InvalidAddress(_)),
                "expected InvalidAddress for {invalid:?}, got {err:?}"
            );
        }
    }
}
