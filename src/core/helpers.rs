use std::collections::{HashMap, HashSet};
use std::net::Ipv6Addr;
use std::time::Duration;

use base64::Engine as _;
use sha1::{Digest as _, Sha1};

use crate::Error;
use crate::core::command::is_command_name;
use crate::core::errors::InvalidAddressError;
use crate::core::types::AbortSignal;

/// Encode a password for the TeamSpeak voice command protocol:
/// empty string stays empty; non-empty string becomes `base64(sha1(utf8_bytes))`.
pub fn hash_password(password: &str) -> String {
    if password.is_empty() {
        return String::new();
    }
    let digest = Sha1::digest(password.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(digest)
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
            || c == '\u{FEFF}'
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

pub(crate) fn is_js_whitespace(c: char) -> bool {
    (c.is_whitespace() && c != '\u{0085}') || c == '\u{FEFF}'
}

/// Parse a base-10 integer matching JavaScript's `parseInt(s, 10)` prefix semantics.
fn parse_int10_opt(s: &str) -> Option<i64> {
    let trimmed = s.trim_start_matches(is_js_whitespace);
    let (has_neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    let digits_len = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits_len == 0 {
        return None;
    }
    if has_neg {
        trimmed[..1 + digits_len].parse::<i64>().ok()
    } else {
        rest[..digits_len].parse::<i64>().ok()
    }
}

pub fn parse_u16(s: &str) -> i32 {
    match parse_int10_opt(s) {
        Some(v) if (0..=65535).contains(&v) => v as i32,
        _ => 0,
    }
}

/// Parse a signed base-10 integer matching JavaScript's `parseInt(s, 10)`
/// (returning `0` on invalid or out-of-range input), covering the full
/// JS IEEE-754 safe integer range (`-9_007_199_254_740_991..=9_007_199_254_740_991`)
/// and `i64`.
pub fn parse_i10(s: &str) -> i64 {
    parse_int10_opt(s).unwrap_or(0)
}

fn parse_js_radix(digits: &str, radix: u32) -> f64 {
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return 0.0;
    }
    if let Ok(v) = u128::from_str_radix(digits, radix) {
        return v as f64;
    }
    let mut acc = 0.0f64;
    let base = f64::from(radix);
    for ch in digits.chars() {
        let Some(d) = ch.to_digit(radix) else {
            return 0.0;
        };
        acc = acc * base + f64::from(d);
    }
    acc
}

/// Parse a wire field using JavaScript `Number(raw)` semantics (`command.ts:num`),
/// returning `0.0` when empty or `NaN`.
pub(crate) fn parse_js_num(raw: &str) -> f64 {
    let trimmed = raw.trim_matches(is_js_whitespace);
    if trimmed.is_empty() {
        return 0.0;
    }
    if trimmed == "Infinity" || trimmed == "+Infinity" {
        return f64::INFINITY;
    }
    if trimmed == "-Infinity" {
        return f64::NEG_INFINITY;
    }
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        return parse_js_radix(hex, 16);
    }
    if let Some(bin) = trimmed
        .strip_prefix("0b")
        .or_else(|| trimmed.strip_prefix("0B"))
    {
        return parse_js_radix(bin, 2);
    }
    if let Some(oct) = trimmed
        .strip_prefix("0o")
        .or_else(|| trimmed.strip_prefix("0O"))
    {
        return parse_js_radix(oct, 8);
    }
    let body = trimmed
        .strip_prefix('+')
        .or_else(|| trimmed.strip_prefix('-'))
        .unwrap_or(trimmed);
    let first = body.as_bytes().first().copied();
    if !matches!(first, Some(b'0'..=b'9' | b'.')) {
        return 0.0;
    }
    if body
        .bytes()
        .any(|b| !matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        return 0.0;
    }
    match trimmed.parse::<f64>() {
        Ok(v) if !v.is_nan() => v,
        _ => 0.0,
    }
}

/// Parse a wire boolean with JavaScript `num(row, key) !== 0` semantics (`command.ts:bool`).
pub(crate) fn parse_js_bool(raw: &str) -> bool {
    parse_js_num(raw) != 0.0
}

/// Parse a signed 64-bit integer with JavaScript `num(row, key)` semantics,
/// preserving exact 64-bit decimal literals and the full JS 53-bit safe integer range.
pub(crate) fn parse_js_int(raw: &str) -> i64 {
    let trimmed = raw.trim_matches(is_js_whitespace);
    if trimmed.is_empty() {
        return 0;
    }
    let digits = trimmed
        .strip_prefix('+')
        .or_else(|| trimmed.strip_prefix('-'))
        .unwrap_or(trimmed);
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && let Ok(v) = trimmed.parse::<i64>()
    {
        return v;
    }
    let n = parse_js_num(trimmed);
    if !n.is_finite() {
        return 0;
    }
    if n >= i64::MAX as f64 {
        i64::MAX
    } else if n <= i64::MIN as f64 {
        i64::MIN
    } else {
        n.trunc() as i64
    }
}

/// Parse a signed 32-bit integer with JavaScript `num(row, key)` semantics.
pub(crate) fn parse_js_i32(raw: &str) -> i32 {
    parse_js_int(raw).clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32
}

/// Parse an unsigned 16-bit integer matching JavaScript `uint(row, key, U16)`.
pub(crate) fn parse_js_u16(raw: &str) -> u16 {
    let n = parse_js_num(raw);
    if n.is_finite() && n.fract() == 0.0 && (0.0..=f64::from(u16::MAX)).contains(&n) {
        n as u16
    } else {
        0
    }
}

/// Parse an unsigned 32-bit integer matching JavaScript `uint(row, key, U32)`.
pub(crate) fn parse_js_u32(raw: &str) -> u32 {
    let n = parse_js_num(raw);
    if n.is_finite() && n.fract() == 0.0 && (0.0..=f64::from(u32::MAX)).contains(&n) {
        n as u32
    } else {
        0
    }
}

/// Parse a non-negative count/metric with JavaScript `num(row, key)` semantics.
pub(crate) fn parse_js_u64_num(raw: &str) -> u64 {
    let trimmed = raw.trim_matches(is_js_whitespace);
    if trimmed.is_empty() {
        return 0;
    }
    let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && let Ok(v) = digits.parse::<u64>()
    {
        return v;
    }
    let n = parse_js_num(trimmed);
    if n.is_finite() && n > 0.0 {
        if n >= u64::MAX as f64 {
            u64::MAX
        } else {
            n.round() as u64
        }
    } else {
        0
    }
}

/// Parse a duration in seconds into milliseconds, matching JS `durationMs(row, key, SECOND)`.
pub(crate) fn parse_js_duration_secs_ms(raw: &str) -> u64 {
    let n = parse_js_num(raw);
    if !n.is_finite() || n <= 0.0 {
        return 0;
    }
    let ms = n * 1000.0;
    if !ms.is_finite() || ms >= u64::MAX as f64 {
        u64::MAX
    } else {
        ms.round() as u64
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

const MIN_ROW_BUDGET: usize = 64 * 1024;
const ROW_GROWTH: usize = 4;
const MAX_ROW_AMPLIFICATION: usize = 64;

fn utf16_len(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.chars().map(char::len_utf16).sum()
    }
}

fn field_name(token: &str) -> &str {
    match token.find('=') {
        Some(idx) if idx > 0 => &token[..idx],
        _ => token,
    }
}

fn row_limits(n: usize) -> (usize, usize) {
    let inherit = (ROW_GROWTH.saturating_mul(n)).max(MIN_ROW_BUDGET);
    let drop = (inherit.saturating_mul(2)).min(MAX_ROW_AMPLIFICATION.saturating_mul(n));
    (inherit.min(drop), drop)
}

fn resolve_row<'a>(previous: &'a [String], tokens: &[&'a str]) -> Vec<String> {
    let named: HashSet<&str> = tokens.iter().map(|t| field_name(t)).collect();
    let mut out: Vec<String> = previous
        .iter()
        .filter(|t| !named.contains(field_name(t)))
        .cloned()
        .collect();
    out.extend(tokens.iter().map(|t| (*t).to_string()));
    out
}

fn last_per_field(tokens: Vec<String>) -> Vec<String> {
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut kept: Vec<String> = Vec::new();
    for token in tokens {
        let key = field_name(&token).to_string();
        if let Some(&idx) = at.get(&key) {
            kept[idx] = token;
        } else {
            at.insert(key, kept.len());
            kept.push(token);
        }
    }
    kept
}

/// Expand a pipe-separated multi-row TeamSpeak command line into individual rows.
///
/// Matches `teamspeak-js/src/core/helpers.ts` `splitCommandRows` 1:1, including
/// `is_command_name` head detection, bare-key inheritance, and amplification caps.
pub fn split_command_rows(line: &str) -> Vec<String> {
    let space_idx = line.find(' ');
    let head = match space_idx {
        Some(idx) => &line[..idx],
        None => line,
    };
    let name = if is_command_name(head) { head } else { "" };
    let rest = if name.is_empty() {
        line
    } else if let Some(idx) = space_idx {
        &line[idx + 1..]
    } else {
        ""
    };

    if !rest.contains('|') {
        return vec![line.to_string()];
    }

    let prefix = if name.is_empty() {
        String::new()
    } else {
        format!("{name} ")
    };
    let (inherit_limit, drop_limit) = row_limits(utf16_len(line));
    let mut rows: Vec<String> = Vec::new();
    let mut used = 0usize;
    let mut previous: Vec<String> = Vec::new();
    let mut inheriting = true;

    for part in rest.split('|') {
        if part.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = part.split(' ').filter(|t| !t.is_empty()).collect();

        let mut row = format!("{prefix}{}", tokens.join(" "));
        let mut row_len = None;
        if inheriting {
            let resolved = resolve_row(&previous, &tokens);
            let inherited = format!("{prefix}{}", resolved.join(" "));
            let inherited_len = utf16_len(&inherited);
            if used.saturating_add(inherited_len) <= inherit_limit {
                row = inherited;
                row_len = Some(inherited_len);
                previous = last_per_field(resolved);
            } else {
                inheriting = false;
                previous.clear();
            }
        }
        let row_len = row_len.unwrap_or_else(|| utf16_len(&row));
        if used.saturating_add(row_len) > drop_limit {
            break;
        }
        used = used.saturating_add(row_len);
        rows.push(row);
    }

    if rows.is_empty() {
        vec![line.to_string()]
    } else {
        rows
    }
}

/// Sleep for `ms` milliseconds, or wake early once `signal` aborts.
///
/// Mirrors `teamspeak-js/src/core/helpers.ts` `sleep`: resolves either way
/// without returning an error, and returns immediately when `ms == 0` or
/// `signal` is already aborted.
pub async fn sleep(ms: u64, signal: Option<&AbortSignal>) {
    if ms == 0 || signal.is_some_and(AbortSignal::is_aborted) {
        return;
    }
    let delay = Duration::from_millis(ms);
    match signal {
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {}
                _ = tokio::time::sleep(delay) => {}
            }
        }
        None => {
            tokio::time::sleep(delay).await;
        }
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
        assert_eq!(parse_i10("-0"), 0);
        assert_eq!(parse_i10("-1"), -1);
        assert_eq!(parse_i10("+42px"), 42);
        assert_eq!(parse_i10("  \u{FEFF}-99abc"), -99);
        assert_eq!(parse_i10("\u{0085}42"), 0);
        assert_eq!(parse_i10("0x10"), 0);
        assert_eq!(parse_i10("abc"), 0);
        assert_eq!(parse_i10(""), 0);

        // Values outside i32::MIN..=i32::MAX and across JS IEEE-754 safe integers.
        assert_eq!(parse_i10("2147483648"), 2_147_483_648);
        assert_eq!(parse_i10("-2147483649"), -2_147_483_649);
        assert_eq!(parse_i10("9007199254740991"), 9_007_199_254_740_991);
        assert_eq!(parse_i10("-9007199254740991"), -9_007_199_254_740_991);
        assert_eq!(parse_i10("9223372036854775807"), i64::MAX);
        assert_eq!(parse_i10("-9223372036854775808"), i64::MIN);
        assert_eq!(parse_i10("99999999999999999999999"), 0);
    }

    #[test]
    fn test_split_command_rows() {
        let result = split_command_rows("cmd1 arg1|arg2|arg3");
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], "cmd1 arg1");
        assert_eq!(result[1], "cmd1 arg1 arg2");
        assert_eq!(result[2], "cmd1 arg1 arg2 arg3");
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
    fn test_split_command_rows_inherits_parameters_and_bare_keys() {
        let result = split_command_rows(
            "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_flag_avatar=abc client_nickname=A|clid=111 client_flag_avatar client_nickname=B|clid=112 client_nickname=C",
        );
        assert_eq!(
            result,
            vec![
                "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_flag_avatar=abc client_nickname=A",
                "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=111 client_flag_avatar client_nickname=B",
                "notifycliententerview cfid=0 ctid=20 reasonid=2 client_flag_avatar clid=112 client_nickname=C",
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
    fn test_split_command_rows_utf16_cjk_budget_matches_js() {
        // Each CJK character is 3 UTF-8 bytes but 1 UTF-16 code unit.
        // Row 0 has 4006 UTF-16 code units; rows 1..=20 inherited have 4010 each.
        // Under UTF-16 accounting (inherit_limit = 65536):
        //   4006 + 15 * 4010 = 64156 <= 65536 -> row 15 inherits
        //   64156 + 4010 = 68166 > 65536 -> row 16 stops inheriting
        // (UTF-8 accounting would stop much earlier at row 5.)
        let payload = "中".repeat(4000);
        let line = format!("cmd v={payload}{}", "|k=1".repeat(20));
        let rows = split_command_rows(&line);

        assert_eq!(rows.len(), 21);
        assert!(rows[15].contains(&payload));
        assert_eq!(rows[16], "cmd k=1");
        assert_eq!(rows[20], "cmd k=1");
    }

    #[test]
    fn test_split_command_rows_utf16_surrogate_pair_emoji_budget_matches_js() {
        // Each supplementary-plane emoji is 4 UTF-8 bytes, 1 Unicode scalar,
        // and 2 UTF-16 code units (surrogate pair).
        // 2000 emoji = 4000 UTF-16 code units, so:
        //   UTF-16 accounting stops inheriting at row 16 (64156 -> 68166 > 65536),
        //   UTF-8 accounting would stop at row 8,
        //   Unicode scalar counting would not stop even at row 20.
        let payload = "😀".repeat(2000);
        let line = format!("cmd v={payload}{}", "|k=1".repeat(20));
        let rows = split_command_rows(&line);

        assert_eq!(rows.len(), 21);
        assert!(rows[15].contains(&payload));
        assert_eq!(rows[16], "cmd k=1");
        assert_eq!(rows[20], "cmd k=1");
    }

    #[test]
    fn test_split_command_rows_utf16_drop_limit_matches_js() {
        // Short line with non-ASCII payload so drop_limit = 64 * utf16_len(line)
        // is below 2 * MIN_ROW_BUDGET.
        let prefix = "n".to_string() + &"a".repeat(120);
        let line = format!("{prefix} {}", "😀=1|".repeat(80));
        let line_u16 = utf16_len(&line);
        let (_, expected_drop) = row_limits(line_u16);
        let rows = split_command_rows(&line);

        let total_u16: usize = rows.iter().map(|r| utf16_len(r)).sum();
        assert!(total_u16 <= expected_drop);
        assert!(!rows.is_empty());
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
            "bad\u{FEFF}host:9987",
            "\u{FEFF}example.com:9987",
            "\u{FEFF}",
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

    #[tokio::test]
    async fn sleep_completes_normally() {
        let start = tokio::time::Instant::now();
        sleep(25, None).await;
        assert!(start.elapsed() >= Duration::from_millis(20));

        // Zero duration returns immediately.
        let zero_start = tokio::time::Instant::now();
        sleep(0, None).await;
        assert!(zero_start.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn sleep_returns_immediately_when_signal_pre_aborted() {
        let signal = AbortSignal::new();
        signal.abort();
        let start = tokio::time::Instant::now();
        sleep(10_000, Some(&signal)).await;
        assert!(start.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn sleep_wakes_early_when_signal_aborts_mid_sleep() {
        let signal = AbortSignal::new();
        let trigger = signal.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            trigger.abort();
        });

        let start = tokio::time::Instant::now();
        sleep(10_000, Some(&signal)).await;
        let elapsed = start.elapsed();
        handle.await.expect("abort task should finish");
        assert!(elapsed >= Duration::from_millis(15));
        assert!(elapsed < Duration::from_secs(1));
    }
}
