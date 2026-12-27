//! Virtual server info parsing, cache merging, and counter filtering.

use std::collections::HashMap;

use crate::client::crypto::{UidAlgorithm, uid_algorithm_for_version};
use crate::client::view::parse_icon_id;
use crate::core::helpers::{parse_major_version, parse_u64};
use crate::core::types::ServerInfo;

/// Server generation inferred from `virtualserver_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ServerFamily {
    Ts3,
    Ts6,
    #[default]
    Unknown,
}

impl ServerFamily {
    /// Canonical lowercase family name (`"ts3"`, `"ts6"`, or `"unknown"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ts3 => "ts3",
            Self::Ts6 => "ts6",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for ServerFamily {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Infer the server generation from `virtualserver_version`.
/// Major version 3 is TS3, 6 and later is TS6, anything else is Unknown.
pub fn server_family_for_version(version: &str) -> ServerFamily {
    match parse_major_version(version) {
        Some(3) => ServerFamily::Ts3,
        Some(major) if major >= 6 => ServerFamily::Ts6,
        _ => ServerFamily::Unknown,
    }
}

/// Structured server capabilities reported in `initserver` — mirrors `teamspeak-js/src/client/capabilities.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerCapabilities {
    pub version: String,
    pub major: u32,
    pub family: ServerFamily,
    pub uid_algorithm: UidAlgorithm,
    pub extensions: Vec<String>,
    pub welcome_message: String,
    pub server_id: u64,
    pub server_uid: String,
    pub host_message: String,
    pub host_message_mode: i32,
}

impl Default for ServerCapabilities {
    fn default() -> Self {
        unknown_server_capabilities()
    }
}

impl ServerCapabilities {
    /// Check whether the server advertised the exact capability extension `name`.
    pub fn has_extension(&self, name: &str) -> bool {
        self.extensions.iter().any(|ext| ext == name)
    }

    /// Check whether the server advertised `STREAM_P2P`.
    pub fn supports_stream_p2p(&self) -> bool {
        self.has_extension(STREAM_P2P_EXTENSION)
    }

    /// Check whether the server advertised `"s3"` presigned file transfer support.
    pub fn supports_s3(&self) -> bool {
        self.has_extension(S3_EXTENSION)
    }
}

/// Parse [`ServerCapabilities`] from `initserver` parameters.
pub fn parse_server_capabilities(params: &HashMap<String, String>) -> ServerCapabilities {
    let version = params
        .get("virtualserver_version")
        .cloned()
        .unwrap_or_default();
    let major = parse_major_version(&version).unwrap_or(0);
    let family = server_family_for_version(&version);
    let uid_algorithm = uid_algorithm_for_version(&version);
    let extensions = parse_capability_extensions(
        params
            .get("virtualserver_capability_extensions")
            .map(String::as_str),
    );
    let welcome_message = params
        .get("virtualserver_welcomemessage")
        .cloned()
        .unwrap_or_default();
    let server_id = params
        .get("virtualserver_id")
        .map(|v| parse_u64(v))
        .unwrap_or(0);
    let server_uid = params
        .get("virtualserver_unique_identifier")
        .cloned()
        .unwrap_or_default();
    let host_message = params
        .get("virtualserver_hostmessage")
        .cloned()
        .unwrap_or_default();
    let host_message_mode = params
        .get("virtualserver_hostmessage_mode")
        .and_then(|v| v.trim().parse::<i32>().ok())
        .unwrap_or(0);

    ServerCapabilities {
        version,
        major,
        family,
        uid_algorithm,
        extensions,
        welcome_message,
        server_id,
        server_uid,
        host_message,
        host_message_mode,
    }
}

/// Parse [`ServerCapabilities`] from a `virtualserver_version` string alone.
pub fn parse_server_capabilities_from_version(version: &str) -> ServerCapabilities {
    let mut params = HashMap::new();
    params.insert("virtualserver_version".to_string(), version.to_string());
    parse_server_capabilities(&params)
}

/// Capabilities before connecting: `ServerFamily::Unknown` with TS3's `UidAlgorithm::Sha1` default.
pub fn unknown_server_capabilities() -> ServerCapabilities {
    parse_server_capabilities(&HashMap::new())
}

const SERVER_PROPERTY_PREFIX: &str = "virtualserver_";

/// Counter fields in `servergetvariables` and `serverinfo` that change with time or online count;
/// these are not kept in the local cache, so an offline cache neither goes stale nor emits spurious update events.
const VOLATILE_COUNTERS: &[&str] = &[
    "virtualserver_clientsonline",
    "virtualserver_queryclientsonline",
    "virtualserver_channelsonline",
    "virtualserver_uptime",
    "virtualserver_client_connections",
    "virtualserver_query_client_connections",
    "virtualserver_month_bytes_downloaded",
    "virtualserver_month_bytes_uploaded",
    "virtualserver_total_bytes_downloaded",
    "virtualserver_total_bytes_uploaded",
    "virtualserver_total_packetloss_speech",
    "virtualserver_total_packetloss_keepalive",
    "virtualserver_total_packetloss_control",
    "virtualserver_total_packetloss_total",
    "virtualserver_total_ping",
];

pub(crate) fn is_volatile_counter(key: &str) -> bool {
    VOLATILE_COUNTERS.contains(&key)
}

/// Extract the initial `virtualserver_*` attributes from `initserver` (filtering this client's own fields and volatile counters).
pub(crate) fn extract_server_properties(
    params: &HashMap<String, String>,
    include_counters: bool,
) -> HashMap<String, String> {
    params
        .iter()
        .filter(|(k, _)| {
            k.starts_with(SERVER_PROPERTY_PREFIX) && (include_counters || !is_volatile_counter(k))
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Merge `virtualserver_*` attributes from `params` into `target` and report whether anything actually changed.
pub(crate) fn merge_server_properties(
    target: &mut HashMap<String, String>,
    params: &HashMap<String, String>,
    include_counters: bool,
) -> bool {
    let mut changed = false;
    for (key, value) in params {
        if !key.starts_with(SERVER_PROPERTY_PREFIX)
            || (!include_counters && is_volatile_counter(key))
        {
            continue;
        }
        if target.get(key) != Some(value) {
            target.insert(key.clone(), value.clone());
            changed = true;
        }
    }
    changed
}

/// Server extension constant: peer-to-peer screen-sharing control plane capability.
pub const STREAM_P2P_EXTENSION: &str = "STREAM_P2P";

/// Server extension constant: TeamSpeak 6 S3 presigned file transfer capability.
pub const S3_EXTENSION: &str = "s3";

/// Parse `virtualserver_capability_extensions`: split on commas, trim whitespace and empty entries,
/// and de-duplicate while keeping the server's original order.
pub fn parse_capability_extensions(value: Option<&str>) -> Vec<String> {
    let Some(raw) = value else {
        return Vec::new();
    };
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() && seen.insert(trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

impl ServerInfo {
    /// Server-declared capability extensions (`virtualserver_capability_extensions`).
    pub fn capability_extensions(&self) -> &[String] {
        &self.extensions
    }

    /// Whether the server declares an extension name (exact case match).
    pub fn has_capability_extension(&self, name: &str) -> bool {
        self.extensions.iter().any(|ext| ext == name)
    }

    /// Whether the server declares the `STREAM_P2P` capability extension.
    pub fn supports_stream_p2p(&self) -> bool {
        self.has_capability_extension(STREAM_P2P_EXTENSION)
    }

    /// Whether the server declares the `s3` file transfer capability extension.
    pub fn supports_s3(&self) -> bool {
        self.has_capability_extension(S3_EXTENSION)
    }
}

fn parse_optional_url(raw: &HashMap<String, String>, key: &str) -> Option<String> {
    raw.get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn is_unsigned_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_signed_digits(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    is_unsigned_digits(digits)
}

fn parse_int_field(raw: &HashMap<String, String>, key: &str) -> Option<i32> {
    let value = raw.get(key)?;
    if !is_signed_digits(value) {
        return None;
    }
    value.parse::<i32>().ok()
}

fn parse_u32_field(raw: &HashMap<String, String>, key: &str) -> Option<u32> {
    let value = raw.get(key)?;
    if !is_unsigned_digits(value) {
        return None;
    }
    value.parse::<u32>().ok()
}

fn parse_seconds_ms(raw: &HashMap<String, String>, key: &str) -> Option<u64> {
    let value = raw.get(key)?;
    if !is_unsigned_digits(value) {
        return None;
    }
    value.parse::<u64>().ok()?.checked_mul(1_000)
}

fn parse_group_id(raw: &HashMap<String, String>, key: &str) -> Option<u64> {
    let value = raw.get(key)?;
    if !is_unsigned_digits(value) {
        return None;
    }
    let id = value.parse::<u64>().ok()?;
    (id > 0).then_some(id)
}

/// Build [`ServerInfo`] from an already decoded key/value map (`parse_command` has run `unescape`).
pub(crate) fn build_server_info(raw: &HashMap<String, String>) -> ServerInfo {
    ServerInfo {
        name: raw.get("virtualserver_name").cloned().unwrap_or_default(),
        phonetic_name: raw
            .get("virtualserver_name_phonetic")
            .cloned()
            .unwrap_or_default(),
        unique_identifier: raw
            .get("virtualserver_unique_identifier")
            .cloned()
            .unwrap_or_default(),
        welcome_message: raw
            .get("virtualserver_welcomemessage")
            .cloned()
            .unwrap_or_default(),
        icon_id: raw
            .get("virtualserver_icon_id")
            .and_then(|value| parse_icon_id(value)),
        banner_url: parse_optional_url(raw, "virtualserver_hostbanner_url"),
        banner_image_url: parse_optional_url(raw, "virtualserver_hostbanner_gfx_url"),
        banner_mode: parse_int_field(raw, "virtualserver_hostbanner_mode"),
        banner_interval_ms: parse_seconds_ms(raw, "virtualserver_hostbanner_gfx_interval"),
        max_clients: parse_u32_field(raw, "virtualserver_maxclients"),
        reserved_slots: parse_u32_field(raw, "virtualserver_reserved_slots"),
        codec_encryption_mode: parse_int_field(raw, "virtualserver_codec_encryption_mode"),
        host_message: raw
            .get("virtualserver_hostmessage")
            .cloned()
            .unwrap_or_default(),
        host_message_mode: parse_int_field(raw, "virtualserver_hostmessage_mode"),
        host_button_tooltip: raw
            .get("virtualserver_hostbutton_tooltip")
            .cloned()
            .unwrap_or_default(),
        host_button_url: parse_optional_url(raw, "virtualserver_hostbutton_url"),
        host_button_image_url: parse_optional_url(raw, "virtualserver_hostbutton_gfx_url"),
        default_server_group: parse_group_id(raw, "virtualserver_default_server_group"),
        default_channel_group: parse_group_id(raw, "virtualserver_default_channel_group"),
        default_channel_admin_group: parse_group_id(
            raw,
            "virtualserver_default_channel_admin_group",
        ),
        platform: raw
            .get("virtualserver_platform")
            .cloned()
            .unwrap_or_default(),
        version: raw
            .get("virtualserver_version")
            .cloned()
            .unwrap_or_default(),
        extensions: parse_capability_extensions(
            raw.get("virtualserver_capability_extensions")
                .map(String::as_str),
        ),
        raw: raw.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn extract_keeps_only_virtualserver_fields() {
        let input = params(&[
            ("aclid", "3"),
            ("client_nickname", "Me"),
            ("virtualserver_name", "Mine"),
            ("virtualserver_maxclients", "32"),
            ("virtualserver_clientsonline", "5"),
        ]);
        let seeded = extract_server_properties(&input, true);
        assert_eq!(seeded.len(), 3);
        assert!(!seeded.contains_key("aclid"));
        assert!(!seeded.contains_key("client_nickname"));

        let filtered = extract_server_properties(&input, false);
        assert_eq!(filtered.len(), 2);
        assert!(!filtered.contains_key("virtualserver_clientsonline"));
    }

    #[test]
    fn merge_detects_no_op_and_filters_counters() {
        let mut target = params(&[
            ("virtualserver_name", "Before"),
            ("virtualserver_welcomemessage", "Hello"),
        ]);
        assert!(!merge_server_properties(
            &mut target,
            &params(&[
                ("virtualserver_name", "Before"),
                ("virtualserver_uptime", "900"),
                ("invokerid", "1"),
            ]),
            false,
        ));
        assert!(!target.contains_key("virtualserver_uptime"));
        assert!(!target.contains_key("invokerid"));

        assert!(merge_server_properties(
            &mut target,
            &params(&[
                ("virtualserver_welcomemessage", "Changed"),
                ("virtualserver_clientsonline", "10"),
            ]),
            false,
        ));
        assert_eq!(
            target
                .get("virtualserver_welcomemessage")
                .map(String::as_str),
            Some("Changed")
        );
        assert!(!target.contains_key("virtualserver_clientsonline"));
    }

    #[test]
    fn build_server_info_parses_icon_id_and_optional_fields() {
        let info = build_server_info(&params(&[
            ("virtualserver_name", "TeamSpeak ]I[ Server"),
            ("virtualserver_name_phonetic", "Team Speak"),
            ("virtualserver_unique_identifier", "abc123="),
            ("virtualserver_welcomemessage", "Welcome\\nLine2"),
            ("virtualserver_icon_id", "-1528016466"),
            ("virtualserver_hostbanner_url", " https://example.com "),
            (
                "virtualserver_hostbanner_gfx_url",
                " https://example.com/a.png ",
            ),
            ("virtualserver_hostbanner_mode", "2"),
            ("virtualserver_hostbanner_gfx_interval", "120"),
            ("virtualserver_maxclients", "64"),
            ("virtualserver_reserved_slots", "4"),
            ("virtualserver_codec_encryption_mode", "2"),
            ("virtualserver_hostmessage", "Notice"),
            ("virtualserver_hostmessage_mode", "1"),
            ("virtualserver_hostbutton_tooltip", "Website"),
            ("virtualserver_hostbutton_url", "https://example.org"),
            (
                "virtualserver_hostbutton_gfx_url",
                "https://example.org/icon.png",
            ),
            ("virtualserver_default_server_group", "8"),
            ("virtualserver_default_channel_group", "5"),
            ("virtualserver_default_channel_admin_group", "1"),
            ("virtualserver_platform", "Linux"),
            ("virtualserver_version", "3.13.8"),
        ]));
        assert_eq!(info.name, "TeamSpeak ]I[ Server");
        assert_eq!(info.phonetic_name, "Team Speak");
        assert_eq!(info.unique_identifier, "abc123=");
        assert_eq!(info.welcome_message, "Welcome\\nLine2");
        assert_eq!(info.icon_id, Some(2766950830));
        assert_eq!(info.banner_url.as_deref(), Some("https://example.com"));
        assert_eq!(
            info.banner_image_url.as_deref(),
            Some("https://example.com/a.png")
        );
        assert_eq!(info.banner_mode, Some(2));
        assert_eq!(info.banner_interval_ms, Some(120_000));
        assert_eq!(info.max_clients, Some(64));
        assert_eq!(info.reserved_slots, Some(4));
        assert_eq!(info.codec_encryption_mode, Some(2));
        assert_eq!(info.host_message, "Notice");
        assert_eq!(info.host_message_mode, Some(1));
        assert_eq!(info.host_button_tooltip, "Website");
        assert_eq!(info.host_button_url.as_deref(), Some("https://example.org"));
        assert_eq!(
            info.host_button_image_url.as_deref(),
            Some("https://example.org/icon.png")
        );
        assert_eq!(info.default_server_group, Some(8));
        assert_eq!(info.default_channel_group, Some(5));
        assert_eq!(info.default_channel_admin_group, Some(1));
        assert_eq!(info.platform, "Linux");
        assert_eq!(info.version, "3.13.8");
        assert_eq!(info.get_raw("virtualserver_maxclients"), Some("64"));

        let edge_cases = build_server_info(&params(&[
            ("virtualserver_icon_id", "0"),
            ("virtualserver_hostbanner_gfx_url", "   "),
            ("virtualserver_hostbanner_gfx_interval", "0"),
            ("virtualserver_default_server_group", "0"),
            ("virtualserver_default_channel_group", "-1"),
            ("virtualserver_default_channel_admin_group", " 5 "),
            ("virtualserver_reserved_slots", "-2"),
        ]));
        assert_eq!(edge_cases.icon_id, None);
        assert_eq!(edge_cases.banner_image_url, None);
        assert_eq!(edge_cases.banner_interval_ms, Some(0));
        assert_eq!(edge_cases.default_server_group, None);
        assert_eq!(edge_cases.default_channel_group, None);
        assert_eq!(edge_cases.default_channel_admin_group, None);
        assert_eq!(edge_cases.reserved_slots, None);

        let negative_interval = build_server_info(&params(&[
            ("virtualserver_icon_id", "bad"),
            ("virtualserver_hostbanner_gfx_interval", "-5"),
        ]));
        assert_eq!(negative_interval.icon_id, None);
        assert_eq!(negative_interval.banner_interval_ms, None);
    }

    #[test]
    fn capability_extensions_are_trimmed_deduplicated_and_detect_stream_p2p() {
        let info = build_server_info(&params(&[(
            "virtualserver_capability_extensions",
            " FILETIME , , STREAM_P2P , FILETIME , s3 ",
        )]));
        assert_eq!(
            info.capability_extensions(),
            &["FILETIME", "STREAM_P2P", "s3"]
        );
        assert!(info.has_capability_extension("FILETIME"));
        assert!(info.supports_stream_p2p());

        let legacy = build_server_info(&params(&[("virtualserver_version", "3.13.8")]));
        assert!(legacy.capability_extensions().is_empty());
        assert!(!legacy.supports_stream_p2p());
    }

    #[test]
    fn parse_server_capabilities_identifies_ts3_ts6_and_unknown_fields() {
        let ts3 = parse_server_capabilities(&params(&[
            ("virtualserver_version", "3.13.8 [Build: 1779874471]"),
            ("virtualserver_welcomemessage", "Welcome!"),
            ("virtualserver_id", "1"),
            ("virtualserver_unique_identifier", "ts3srv="),
            ("virtualserver_hostmessage", "Notice"),
            ("virtualserver_hostmessage_mode", "2"),
        ]));
        assert_eq!(ts3.family, ServerFamily::Ts3);
        assert_eq!(ts3.major, 3);
        assert_eq!(ts3.uid_algorithm, UidAlgorithm::Sha1);
        assert!(ts3.extensions.is_empty());
        assert_eq!(ts3.welcome_message, "Welcome!");
        assert_eq!(ts3.server_id, 1);
        assert_eq!(ts3.server_uid, "ts3srv=");
        assert_eq!(ts3.host_message, "Notice");
        assert_eq!(ts3.host_message_mode, 2);

        let ts6 = parse_server_capabilities(&params(&[
            (
                "virtualserver_version",
                "6.0.0-beta13.1 [Build: 1790080330]",
            ),
            (
                "virtualserver_capability_extensions",
                "FILETIME, STREAM_P2P, FILETIME, s3",
            ),
            ("virtualserver_hostmessage_mode", "9"),
        ]));
        assert_eq!(ts6.family, ServerFamily::Ts6);
        assert_eq!(ts6.major, 6);
        assert_eq!(ts6.uid_algorithm, UidAlgorithm::Sha256);
        assert_eq!(ts6.extensions, vec!["FILETIME", "STREAM_P2P", "s3"]);
        assert!(ts6.supports_stream_p2p());
        assert!(ts6.has_extension("s3"));
        assert_eq!(ts6.host_message_mode, 9);

        for ver in ["", "unknown", "beta", "4.0.0", "5.0.0"] {
            let caps = parse_server_capabilities_from_version(ver);
            assert_eq!(caps.family, ServerFamily::Unknown);
            assert_eq!(caps.uid_algorithm, UidAlgorithm::Sha1);
        }

        let unknown = unknown_server_capabilities();
        assert_eq!(unknown.family, ServerFamily::Unknown);
        assert_eq!(unknown.major, 0);
        assert_eq!(unknown.uid_algorithm, UidAlgorithm::Sha1);
        assert_eq!(unknown.server_id, 0);
        assert_eq!(unknown.host_message_mode, 0);
        assert!(unknown.extensions.is_empty());
    }
}
