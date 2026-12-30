//! Virtual server info parsing, cache merging, and counter filtering.

use std::collections::HashMap;

use crate::client::crypto::{UidAlgorithm, uid_algorithm_for_version};
use crate::core::helpers::{parse_i10, parse_u64};
use crate::core::types::HostMessageMode;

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
    match parse_i10(version) {
        3 => ServerFamily::Ts3,
        major if major >= 6 => ServerFamily::Ts6,
        _ => ServerFamily::Unknown,
    }
}

/// Structured server capabilities reported in `initserver` — mirrors `teamspeak-js/src/client/capabilities.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerCapabilities {
    pub version: String,
    pub major: i64,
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

fn parse_host_message_mode(value: Option<&str>) -> i32 {
    value
        .map(parse_i10)
        .and_then(|parsed| i32::try_from(parsed).ok())
        .unwrap_or(HostMessageMode::None as i32)
}

/// Parse [`ServerCapabilities`] from `initserver` parameters.
pub fn parse_server_capabilities(params: &HashMap<String, String>) -> ServerCapabilities {
    let version = params
        .get("virtualserver_version")
        .cloned()
        .unwrap_or_default();
    let major = parse_i10(&version);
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
    let host_message_mode = parse_host_message_mode(
        params
            .get("virtualserver_hostmessage_mode")
            .map(String::as_str),
    );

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
        let trimmed = part.trim_matches(crate::core::helpers::is_js_whitespace);
        if !trimmed.is_empty() && seen.insert(trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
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
    fn parse_server_capabilities_identifies_ts3_and_sha1_uid_hash() {
        let caps = parse_server_capabilities_from_version("3.13.8 [Build: 1779874471]");
        assert_eq!(caps.family, ServerFamily::Ts3);
        assert_eq!(caps.major, 3);
        assert_eq!(caps.uid_algorithm, UidAlgorithm::Sha1);
        assert_eq!(caps.version, "3.13.8 [Build: 1779874471]");
    }

    #[test]
    fn parse_server_capabilities_identifies_ts6_and_sha256_uid_hash() {
        let caps = parse_server_capabilities_from_version("6.0.0-beta13.1 [Build: 1790080330]");
        assert_eq!(caps.family, ServerFamily::Ts6);
        assert_eq!(caps.major, 6);
        assert_eq!(caps.uid_algorithm, UidAlgorithm::Sha256);
    }

    #[test]
    fn parse_server_capabilities_agrees_with_server_uid_algorithm() {
        for (version, algorithm) in [
            ("3.13.8", UidAlgorithm::Sha1),
            ("3.0.11", UidAlgorithm::Sha1),
            ("6.0.0-beta13.1", UidAlgorithm::Sha256),
            ("6.1.0", UidAlgorithm::Sha256),
            ("7.0.0", UidAlgorithm::Sha256),
        ] {
            assert_eq!(
                parse_server_capabilities_from_version(version).uid_algorithm,
                algorithm
            );
        }
    }

    #[test]
    fn parse_server_capabilities_treats_unparseable_versions_as_unknown() {
        for version in ["", "unknown", "beta"] {
            let caps = parse_server_capabilities_from_version(version);
            assert_eq!(caps.family, ServerFamily::Unknown);
            assert_eq!(caps.major, 0);
            assert_eq!(caps.uid_algorithm, UidAlgorithm::Sha1);
        }
    }

    #[test]
    fn parse_server_capabilities_does_not_mistake_ts4_or_ts5_for_ts3() {
        let ts4 = parse_server_capabilities_from_version("4.0.0");
        assert_eq!(ts4.family, ServerFamily::Unknown);
        assert_eq!(ts4.major, 4);
        assert_eq!(ts4.uid_algorithm, UidAlgorithm::Sha1);

        let ts5 = parse_server_capabilities_from_version("5.0.0");
        assert_eq!(ts5.family, ServerFamily::Unknown);
        assert_eq!(ts5.major, 5);
        assert_eq!(ts5.uid_algorithm, UidAlgorithm::Sha1);
    }

    #[test]
    fn parse_server_capabilities_reads_initserver_fields() {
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
        assert_eq!(ts3.host_message_mode, HostMessageMode::Modal as i32);
    }

    #[test]
    fn parse_server_capabilities_reads_extensions_in_order_deduplicated_without_blanks() {
        assert_eq!(
            parse_server_capabilities(&params(&[(
                "virtualserver_capability_extensions",
                "FILETIME,STREAM_P2P",
            )]))
            .extensions,
            vec!["FILETIME", "STREAM_P2P"]
        );
        assert!(
            parse_server_capabilities(&params(&[("virtualserver_capability_extensions", "")]))
                .extensions
                .is_empty()
        );
        assert!(
            parse_server_capabilities(&HashMap::new())
                .extensions
                .is_empty()
        );
        assert_eq!(
            parse_server_capabilities(&params(&[(
                "virtualserver_capability_extensions",
                " B ,,A,B, ",
            )]))
            .extensions,
            vec!["B", "A"]
        );

        let ts6 = parse_server_capabilities(&params(&[
            (
                "virtualserver_version",
                "6.0.0-beta13.1 [Build: 1790080330]",
            ),
            (
                "virtualserver_capability_extensions",
                "FILETIME, STREAM_P2P, FILETIME, s3",
            ),
        ]));
        assert_eq!(ts6.extensions, vec!["FILETIME", "STREAM_P2P", "s3"]);
        assert!(ts6.has_extension("STREAM_P2P"));
        assert!(ts6.supports_stream_p2p());
        assert!(ts6.has_extension("s3"));
        assert!(ts6.supports_s3());
    }

    #[test]
    fn parse_server_capabilities_parses_major_and_host_message_mode_with_js_parse_int_10_rules() {
        let mode = |value: &str| {
            parse_server_capabilities(&params(&[("virtualserver_hostmessage_mode", value)]))
                .host_message_mode
        };
        assert_eq!(mode("2"), HostMessageMode::Modal as i32);
        assert_eq!(mode(""), HostMessageMode::None as i32);
        assert_eq!(mode("abc"), HostMessageMode::None as i32);
        assert_eq!(mode("9"), 9);
        assert_eq!(mode("-3"), -3);
        assert_eq!(mode("2abc"), 2);
        assert_eq!(mode("  +2xyz"), 2);
        assert_eq!(mode("  -3abc"), -3);
        assert_eq!(mode("\u{FEFF}1tail"), 1);
        assert_eq!(mode("\u{0085}2"), HostMessageMode::None as i32);
        assert_eq!(mode("0x10"), 0);
        assert_eq!(mode("99999999999999999999"), HostMessageMode::None as i32);
        assert_eq!(
            parse_server_capabilities(&HashMap::new()).host_message_mode,
            HostMessageMode::None as i32
        );

        let major = |value: &str| parse_server_capabilities_from_version(value).major;
        assert_eq!(major("-3"), -3);
        assert_eq!(major("-1"), -1);
        assert_eq!(major("-2004712318"), -2_004_712_318);
        assert_eq!(major("2abc"), 2);
        assert_eq!(major("  +3.13.8"), 3);
        assert_eq!(major("\u{FEFF}6.0.0"), 6);
        assert_eq!(major("\u{0085}3.13.8"), 0);
        assert_eq!(major("0x10"), 0);
        assert_eq!(major("2290254978"), 2_290_254_978);
        assert_eq!(major("4294967296"), 4_294_967_296);
        assert_eq!(major(""), 0);
        assert_eq!(major("abc"), 0);
        assert_eq!(major("+"), 0);
        assert_eq!(major("-"), 0);
        assert_eq!(major("99999999999999999999"), 0);

        assert_eq!(
            parse_server_capabilities_from_version("-3").family,
            ServerFamily::Unknown
        );
        assert_eq!(
            parse_server_capabilities_from_version("  +3abc").family,
            ServerFamily::Ts3
        );
        assert_eq!(
            parse_server_capabilities_from_version("4294967296").family,
            ServerFamily::Ts6
        );
    }

    #[test]
    fn unknown_server_capabilities_reports_unknown_family_with_sha1_default() {
        let unknown = unknown_server_capabilities();
        assert_eq!(unknown.family, ServerFamily::Unknown);
        assert_eq!(unknown.major, 0);
        assert_eq!(unknown.uid_algorithm, UidAlgorithm::Sha1);
        assert_eq!(unknown.version, "");
        assert_eq!(unknown.server_id, 0);
        assert_eq!(unknown.host_message_mode, HostMessageMode::None as i32);
        assert!(unknown.extensions.is_empty());
    }

    #[test]
    fn server_family_for_version_matches_ts3_ts6_and_unknown_rules() {
        assert_eq!(
            server_family_for_version("3.13.8 [Build: 1779874471]"),
            ServerFamily::Ts3
        );
        assert_eq!(
            server_family_for_version("6.0.0-beta13.1"),
            ServerFamily::Ts6
        );
        assert_eq!(server_family_for_version("7.1.0"), ServerFamily::Ts6);
        assert_eq!(server_family_for_version("5.0.0"), ServerFamily::Unknown);
        assert_eq!(server_family_for_version(""), ServerFamily::Unknown);
        assert_eq!(server_family_for_version("x"), ServerFamily::Unknown);
        assert_eq!(server_family_for_version("-3"), ServerFamily::Unknown);
        assert_eq!(server_family_for_version("  +6abc"), ServerFamily::Ts6);
        assert_eq!(server_family_for_version("4294967296"), ServerFamily::Ts6);
        assert_eq!(
            parse_server_capabilities_from_version("6.0.0-beta13.1").family,
            server_family_for_version("6.0.0-beta13.1")
        );
    }

    #[test]
    fn identity_helpers_match_version_rules() {
        assert_eq!(uid_algorithm_for_version("3.13.8"), UidAlgorithm::Sha1);
        assert_eq!(
            uid_algorithm_for_version("6.0.0-beta13.1"),
            UidAlgorithm::Sha256
        );
    }

    const FUZZ_TEXT_CORPUS: &[&str] = &[
        "",
        "3.13.7 [Build: 1]",
        "6.0.0-beta13.1 [Build: 1]",
        "-1",
        "99999999999999999999",
        "x",
        "-2004712318",
        "2290254978",
        "4294967296",
        " https://example.com/banner.png ",
        "   ",
    ];

    fn gen_fuzz_text(rng: &mut impl rand::Rng) -> String {
        if rng.gen_bool(0.5) {
            let idx = rng.gen_range(0..FUZZ_TEXT_CORPUS.len());
            return FUZZ_TEXT_CORPUS[idx].to_string();
        }
        let len = rng.gen_range(0..=40);
        let mut out = String::with_capacity(len);
        for _ in 0..len {
            let ch = match rng.gen_range(0..5) {
                0 => {
                    const SPECIAL: &[char] = &[
                        ' ', '\t', '\n', '\r', '\u{FEFF}', '\u{0085}', ',', '+', '-', '.', '0',
                        '3', '6', '9', 'x', 'a', 'B',
                    ];
                    SPECIAL[rng.gen_range(0..SPECIAL.len())]
                }
                1 => char::from(rng.gen_range(0x20u8..=0x7Eu8)),
                2 => char::from(rng.gen_range(0u8..=0x7Fu8)),
                _ => {
                    let cp = rng.gen_range(0u32..=0xFFFFu32);
                    char::from_u32(cp).unwrap_or('?')
                }
            };
            out.push(ch);
        }
        out
    }

    #[test]
    fn fuzz_parse_server_capabilities_invariants_hold_for_arbitrary_initserver_maps() {
        use rand::{Rng as _, SeedableRng as _};
        use std::collections::HashSet;

        const KEYS: &[&str] = &[
            "virtualserver_version",
            "virtualserver_capability_extensions",
            "virtualserver_welcomemessage",
            "virtualserver_hostmessage_mode",
            "virtualserver_id",
        ];

        let mut rng = rand::rngs::StdRng::seed_from_u64(0xC13A_0001);
        for _ in 0..1000 {
            let mut input = HashMap::new();
            for &key in KEYS {
                if rng.gen_bool(0.6) {
                    input.insert(key.to_string(), gen_fuzz_text(&mut rng));
                }
            }
            let caps = parse_server_capabilities(&input);
            assert_eq!(caps.family == ServerFamily::Ts3, caps.major == 3);
            assert_eq!(caps.family == ServerFamily::Ts6, caps.major >= 6);

            let unique: HashSet<&str> = caps.extensions.iter().map(String::as_str).collect();
            assert_eq!(unique.len(), caps.extensions.len());
            for name in &caps.extensions {
                assert!(!name.is_empty());
                assert_eq!(
                    name.as_str(),
                    name.trim_matches(crate::core::helpers::is_js_whitespace)
                );
                assert!(!name.contains(','));
            }
        }
    }

    #[test]
    fn fuzz_parse_server_capabilities_from_version_matches_map_form() {
        use rand::SeedableRng as _;

        let mut rng = rand::rngs::StdRng::seed_from_u64(0xC13A_0002);
        let mut versions: Vec<String> = FUZZ_TEXT_CORPUS.iter().map(|s| (*s).to_string()).collect();
        for _ in 0..500 {
            versions.push(gen_fuzz_text(&mut rng));
        }

        for version in versions {
            let caps = parse_server_capabilities_from_version(&version);
            assert_eq!(caps.version, version);
            let mut map = HashMap::new();
            map.insert("virtualserver_version".to_string(), version.clone());
            assert_eq!(parse_server_capabilities(&map).family, caps.family);
            assert_eq!(server_family_for_version(&version), caps.family);
            assert_eq!(caps.family == ServerFamily::Ts3, caps.major == 3);
            assert_eq!(caps.family == ServerFamily::Ts6, caps.major >= 6);
        }
    }
}
