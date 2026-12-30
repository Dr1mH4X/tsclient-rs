//! Crypto handshake orchestration & license verification

use std::collections::HashMap;

use sha1::{Digest, Sha1};

use crate::Error;
use crate::client::capabilities::parse_server_capabilities;
use crate::client::crypto::crypt::decode_base64_permissive;
use crate::client::crypto::primitives::{generate_temporary_key, sign};
use crate::client::transport::{PacketSender, PacketType};
use crate::client::{ClientInner, LockRef};
use crate::core::command::build_command_ordered;
use crate::core::errors::HandshakeError;
use crate::core::types::{ClientStatus, ClientVersion};

pub(crate) const DEFAULT_CLIENT_VERSION: &str = "3.?.? [Build: 5680278000]";
pub(crate) const DEFAULT_CLIENT_PLATFORM: &str = "Windows";
pub(crate) const DEFAULT_CLIENT_VERSION_SIGN: &str =
    "DX5NIYLvfJEUjuIbCidnoeozxIDRRkpq3I9vVMBmE9L2qnekOoBzSenkzsg2lC9CMv8K5hkEzhr2TYUYSwUXCg==";

/// The version `clientinit` sends unless the `version` option says otherwise.
///
/// Kept as a literal so the handshake does not pull in the full version table;
/// tests assert it equals `versions::Windows_3_X_X_5680278000`.
pub(crate) const fn default_client_version() -> ClientVersion {
    ClientVersion {
        platform: DEFAULT_CLIENT_PLATFORM,
        version: DEFAULT_CLIENT_VERSION,
        sign: DEFAULT_CLIENT_VERSION_SIGN,
    }
}

#[derive(Clone)]
pub(crate) struct ClientInitOptions {
    pub(crate) server_password_hash: String,
    pub(crate) default_channel: String,
    pub(crate) default_channel_password_hash: String,
    pub(crate) privilege_key: String,
    pub(crate) meta_data: String,
    pub(crate) version: String,
    pub(crate) platform: String,
    pub(crate) version_sign: String,
}

impl From<&crate::core::types::ClientOptions> for ClientInitOptions {
    fn from(opts: &crate::core::types::ClientOptions) -> Self {
        let (version, platform, version_sign) = match &opts.client_version {
            Some(cv) => (cv.version.clone(), cv.platform.clone(), cv.sign.clone()),
            None => {
                let default = default_client_version();
                (
                    default.version.to_string(),
                    default.platform.to_string(),
                    default.sign.to_string(),
                )
            }
        };
        Self {
            server_password_hash: crate::core::helpers::hash_password(
                opts.server_password.as_deref().unwrap_or(""),
            ),
            default_channel: opts.default_channel.clone().unwrap_or_default(),
            default_channel_password_hash: crate::core::helpers::hash_password(
                opts.default_channel_password.as_deref().unwrap_or(""),
            ),
            privilege_key: opts.privilege_key.clone().unwrap_or_default(),
            meta_data: opts.meta_data.clone().unwrap_or_default(),
            version,
            platform,
            version_sign,
        }
    }
}

/// Validate a [`crate::core::types::OwnedClientVersion`], matching `teamspeak-js` `Client` constructor rules:
/// platform, version, and sign must be non-empty, and `sign` must be canonical base64 of exactly 64 bytes.
pub fn validate_client_version(
    version: &crate::core::types::OwnedClientVersion,
) -> Result<(), Error> {
    use base64::Engine as _;
    if version.platform.is_empty() {
        return Err(Error::Teamspeak(
            "client version platform cannot be empty".into(),
        ));
    }
    if version.version.is_empty() {
        return Err(Error::Teamspeak(
            "client version string cannot be empty".into(),
        ));
    }
    if version.sign.is_empty() {
        return Err(Error::Teamspeak(
            "client version sign cannot be empty".into(),
        ));
    }
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(&version.sign)
        .map_err(|_| Error::Teamspeak("client version sign is not canonical base64".into()))?;
    if decoded.len() != 64
        || base64::engine::general_purpose::STANDARD.encode(&decoded) != version.sign
    {
        return Err(Error::Teamspeak(
            "client version sign must be canonical base64 of 64 bytes".into(),
        ));
    }
    Ok(())
}

pub mod crypt_handshake;
pub mod crypt_init2;
pub mod license;

#[allow(
    unused_imports,
    reason = "kept for JS parity; mod handshake is crate-private"
)]
pub use crypt_handshake::{INIT_VERSION, PuzzleInfo, process_init1, puzzle_of};
pub use crypt_init2::crypto_init2;
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod handshake is crate-private"
)]
pub use license::{LicenseChain, MAX_LICENSE_BLOCKS, parse_licenses};

/// Handle the `clientinitiv` message (P-256 based crypto path).
pub(crate) fn handle_handshake_init_iv(
    lock: &mut LockRef<'_, '_>,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    sender.received_final_init_ack();

    let alpha = params.get("alpha").map(|s| s.as_str()).unwrap_or("");
    let beta = params.get("beta").map(|s| s.as_str()).unwrap_or("");
    let omega = params.get("omega").map(|s| s.as_str()).unwrap_or("");

    let hook = {
        let inner = lock.inner_mut();
        inner.crypt.init_crypto(alpha, beta, omega)?;
        inner
            .logger
            .info("crypto initialized (P-256 path), sending clientinit", &[]);
        sender.set_crypt(inner.crypt.clone());
        inner.mark_handshake_done(omega, sender.resends())
    };
    if let Some(hook) = hook {
        lock.run_unlocked(hook);
    }
    let inner = lock.inner_mut();
    if inner.status == ClientStatus::Connecting {
        send_client_init(inner, sender);
    }
    Ok(())
}

/// Handle the `initivexpand2` message (Ed25519 / TS3 crypto path).
pub(crate) fn handle_handshake_expand2(
    lock: &mut LockRef<'_, '_>,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    let hook = {
        let inner = lock.inner_mut();
        inner.logger.info("received initivexpand2", &[]);
        sender.received_final_init_ack();

        let license = params.get("l").map(|s| s.as_str()).unwrap_or("");
        let omega = params.get("omega").map(|s| s.as_str()).unwrap_or("");
        let proof = params.get("proof").map(|s| s.as_str()).unwrap_or("");
        let beta = params.get("beta").map(|s| s.as_str()).unwrap_or("");

        let private_key = send_client_ek_packet(inner, sender, beta)?;
        crypto_init2(&mut inner.crypt, license, omega, proof, beta, &private_key)?;
        sender.set_crypt(inner.crypt.clone());
        inner.mark_handshake_done(omega, sender.resends())
    };
    if let Some(hook) = hook {
        lock.run_unlocked(hook);
    }
    let inner = lock.inner_mut();
    if inner.status == ClientStatus::Connecting {
        send_client_init(inner, sender);
    }
    Ok(())
}

/// Handle `initserver` — validates `aclid`, records server capabilities, and marks connected.
pub(crate) fn handle_init_server(
    lock: &mut LockRef<'_, '_>,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    let clid = params.get("aclid").and_then(|s| parse_js_aclid(s));
    let Some(clid) = clid else {
        return Err(Error::Handshake(HandshakeError::new(
            "initserver names no valid client id (aclid)",
        )));
    };

    let (hook, wakers) = {
        let inner = lock.inner_mut();
        inner.clid = clid;
        inner.cmd_track.set_own_client_id(clid);
        sender.set_client_id(clid);
        inner.view.write().set_self_id(clid);
        inner.capabilities = parse_server_capabilities(params);

        inner.view.write().seed_server(params);
        inner
            .logger
            .info(&format!("connected to server, clid={}", inner.clid), &[]);
        inner.mark_connected_with_params(params)
    };
    if hook.is_some() || !wakers.is_empty() {
        lock.run_unlocked(|| {
            if let Some(hook) = hook {
                hook();
            }
            for waker in wakers {
                let _ = waker.send(Ok(()));
            }
        });
    }
    Ok(())
}

fn send_client_ek_packet(
    inner: &mut ClientInner,
    sender: &PacketSender,
    beta: &str,
) -> Result<Vec<u8>, Error> {
    let (public_key, private_key) = generate_temporary_key();
    let ek_base64 = base64_encode(&public_key);
    let client_proof = build_client_ek_proof(inner, &public_key, beta)?;

    let client_ek =
        build_command_ordered("clientek", &[("ek", &ek_base64), ("proof", &client_proof)]);
    sender.send_packet(PacketType::Command, client_ek.into_bytes(), 0);
    Ok(private_key)
}

fn build_client_ek_proof(
    inner: &ClientInner,
    public_key: &[u8],
    beta: &str,
) -> Result<String, Error> {
    let beta_bytes = decode_base64_permissive(beta);
    let mut to_sign = vec![0u8; 86];
    let pk_len = public_key.len().min(32);
    to_sign[..pk_len].copy_from_slice(&public_key[..pk_len]);
    let bb_len = beta_bytes.len().min(54);
    to_sign[32..32 + bb_len].copy_from_slice(&beta_bytes[..bb_len]);

    let sig = sign(inner.crypt.identity.private_key_bytes(), &to_sign)?;
    Ok(base64_encode(&sig))
}

/// Build and send the `clientinit` command.
pub fn send_client_init(inner: &mut ClientInner, sender: &PacketSender) {
    let cmd = build_client_init_command(inner);
    sender.send_packet(PacketType::Command, cmd.into_bytes(), 0);
}

pub(crate) fn build_client_init_command(inner: &ClientInner) -> String {
    let pub_key_base64 = inner.crypt.identity.public_key().to_string();
    let init_options = &inner.client_init_options;
    let hwid = base64_encode(&Sha1::digest(pub_key_base64.as_bytes()));

    build_command_ordered(
        "clientinit",
        &[
            ("client_nickname", &inner.requested_nickname),
            ("client_version", &init_options.version),
            ("client_platform", &init_options.platform),
            ("client_input_hardware", "1"),
            ("client_output_hardware", "1"),
            ("client_default_channel", &init_options.default_channel),
            (
                "client_default_channel_password",
                &init_options.default_channel_password_hash,
            ),
            ("client_server_password", &init_options.server_password_hash),
            ("client_meta_data", &init_options.meta_data),
            ("client_version_sign", &init_options.version_sign),
            (
                "client_key_offset",
                &inner.crypt.identity.offset().to_string(),
            ),
            ("client_nickname_phonetic", ""),
            ("client_default_token", &init_options.privilege_key),
            ("hwid", &hwid),
        ],
    )
}

// ---- Internal helpers ---------------------------------------------------------

/// Parse `aclid` using ECMAScript `Number(raw)` rules and check that the result
/// is an integer in `1..=0xffff`, mirroring `teamspeak-js/src/client/handshake.ts`.
fn parse_js_aclid(raw: &str) -> Option<i32> {
    let id = crate::core::helpers::parse_js_u16(raw);
    (id > 0).then_some(i32::from(id))
}

fn base64_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use base64::Engine as _;

    use super::*;
    use crate::client::Client;
    use crate::client::capabilities::ServerFamily;
    use crate::client::crypto::generate_identity_sync;
    use crate::client::crypto::primitives::verify_sign;
    use crate::core::command::parse_command;
    use crate::core::helpers::hash_password;
    use crate::core::types::{ClientOptions, ClientStatus, OwnedClientVersion};
    use crate::versions::{Windows_3_6_3_1701166057, Windows_3_X_X_5680278000};

    fn capture_client_init(options: ClientOptions) -> (String, HashMap<String, String>) {
        let client = Client::new(
            generate_identity_sync(0).expect("level 0 identity"),
            "localhost".to_string(),
            "TS Bot".to_string(),
            options,
        )
        .expect("valid client options");
        let sender = client.handler.lock().create_packet_sender();
        let raw = {
            let mut inner = client.inner.lock();
            let cmd = build_client_init_command(&inner);
            send_client_init(&mut inner, &sender);
            cmd
        };
        let parsed = parse_command(&raw).expect("valid clientinit command");
        assert_eq!(parsed.name, "clientinit");
        (raw, parsed.params)
    }

    #[test]
    fn send_client_init_sends_empty_auth_privilege_key_and_metadata_by_default() {
        let (_raw, params) = capture_client_init(ClientOptions::default());

        assert_eq!(
            params.get("client_default_channel").map(String::as_str),
            Some("")
        );
        assert_eq!(
            params
                .get("client_default_channel_password")
                .map(String::as_str),
            Some("")
        );
        assert_eq!(
            params.get("client_server_password").map(String::as_str),
            Some("")
        );
        assert_eq!(
            params.get("client_default_token").map(String::as_str),
            Some("")
        );
        assert_eq!(params.get("client_meta_data").map(String::as_str), Some(""));
    }

    #[test]
    fn send_client_init_includes_credentials_privilege_key_metadata_and_preserves_order() {
        let (raw, params) = capture_client_init(ClientOptions {
            server_password: Some("server secret".to_string()),
            default_channel: Some("Lobby Alpha".to_string()),
            default_channel_password: Some("channel secret".to_string()),
            privilege_key: Some("abc DEF+/=".to_string()),
            meta_data: Some("{\"a\": 1}".to_string()),
            ..ClientOptions::default()
        });

        let expected_server_pw = hash_password("server secret");
        let expected_channel_pw = hash_password("channel secret");

        assert_eq!(
            params.get("client_server_password").map(String::as_str),
            Some(expected_server_pw.as_str())
        );
        assert_eq!(
            params.get("client_default_channel").map(String::as_str),
            Some("Lobby Alpha")
        );
        assert_eq!(
            params
                .get("client_default_channel_password")
                .map(String::as_str),
            Some(expected_channel_pw.as_str())
        );
        assert_eq!(
            params.get("client_default_token").map(String::as_str),
            Some("abc DEF+/=")
        );
        assert_eq!(
            params.get("client_meta_data").map(String::as_str),
            Some("{\"a\": 1}")
        );

        let pos_output_hw = raw
            .find("client_output_hardware=1")
            .expect("client_output_hardware present");
        let pos_channel = raw
            .find("client_default_channel=Lobby\\sAlpha")
            .expect("client_default_channel present");
        let pos_channel_pw = raw
            .find(&format!(
                "client_default_channel_password={expected_channel_pw}"
            ))
            .expect("client_default_channel_password present");
        let pos_server_pw = raw
            .find(&format!("client_server_password={expected_server_pw}"))
            .expect("client_server_password present");
        let pos_meta = raw
            .find("client_meta_data=")
            .expect("client_meta_data present");

        assert!(pos_output_hw < pos_channel);
        assert!(pos_channel < pos_channel_pw);
        assert!(pos_channel_pw < pos_server_pw);
        assert!(pos_server_pw < pos_meta);
    }

    #[test]
    fn default_client_version_matches_version_table_and_default_clientinit() {
        let default = default_client_version();
        assert_eq!(default, Windows_3_X_X_5680278000);

        let (_raw, params) = capture_client_init(ClientOptions::default());
        assert_eq!(
            params.get("client_platform").map(String::as_str),
            Some("Windows")
        );
        assert_eq!(
            params.get("client_version").map(String::as_str),
            Some("3.?.? [Build: 5680278000]")
        );
        assert_eq!(
            params.get("client_version_sign").map(String::as_str),
            Some(default.sign)
        );
    }

    #[test]
    fn client_version_option_overrides_default_and_isolates_caller_mutations() {
        let mut custom = OwnedClientVersion::from(Windows_3_6_3_1701166057);
        let client = Client::new(
            generate_identity_sync(0).expect("level 0 identity"),
            "localhost".to_string(),
            "TS Bot".to_string(),
            ClientOptions {
                client_version: Some(custom.clone()),
                ..ClientOptions::default()
            },
        )
        .expect("valid custom client_version");
        custom.platform = "Linux".to_string();

        let raw = build_client_init_command(&client.inner.lock());
        let parsed = parse_command(&raw).expect("valid clientinit");
        assert_eq!(
            parsed.params.get("client_platform").map(String::as_str),
            Some(Windows_3_6_3_1701166057.platform)
        );
        assert_eq!(
            parsed.params.get("client_version").map(String::as_str),
            Some(Windows_3_6_3_1701166057.version)
        );
        assert_eq!(
            parsed.params.get("client_version_sign").map(String::as_str),
            Some(Windows_3_6_3_1701166057.sign)
        );
    }

    #[test]
    fn validate_client_version_rejects_empty_fields_and_non_canonical_signatures() {
        let valid = OwnedClientVersion::from(Windows_3_6_3_1701166057);
        validate_client_version(&valid).expect("table entry is valid");

        for empty_case in [
            OwnedClientVersion {
                platform: String::new(),
                ..valid.clone()
            },
            OwnedClientVersion {
                version: String::new(),
                ..valid.clone()
            },
            OwnedClientVersion {
                sign: String::new(),
                ..valid.clone()
            },
        ] {
            assert!(validate_client_version(&empty_case).is_err());
            assert!(
                Client::new(
                    generate_identity_sync(0).expect("level 0 identity"),
                    "localhost".to_string(),
                    "Bot".to_string(),
                    ClientOptions {
                        client_version: Some(empty_case),
                        ..ClientOptions::default()
                    },
                )
                .is_err()
            );
        }

        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        let unpadded = valid.sign.trim_end_matches('=').to_string();
        let with_space = format!(" {} ", valid.sign);
        let mut non_canonical_trailing = valid.sign.clone();
        // Flip a low unused bit in the last base64 character before "==" (index 85).
        let bytes = non_canonical_trailing.as_bytes();
        let replacement = if bytes[85] == b'g' { 'h' } else { 'B' };
        non_canonical_trailing.replace_range(85..86, &replacement.to_string());

        for bad_sign in [
            "AAAA".to_string(),
            "not base64!".to_string(),
            b64(&[0u8; 63]),
            b64(&[0u8; 65]),
            unpadded,
            with_space,
            non_canonical_trailing,
        ] {
            let bad = OwnedClientVersion {
                sign: bad_sign.clone(),
                ..valid.clone()
            };
            assert!(
                validate_client_version(&bad).is_err(),
                "expected invalid sign to fail: {bad_sign:?}"
            );
            assert!(
                Client::new(
                    generate_identity_sync(0).expect("level 0 identity"),
                    "localhost".to_string(),
                    "Bot".to_string(),
                    ClientOptions {
                        client_version: Some(bad),
                        ..ClientOptions::default()
                    },
                )
                .is_err(),
                "Client::new must reject sign: {bad_sign:?}"
            );
        }
    }

    #[test]
    fn build_client_ek_proof_uses_permissive_base64_for_beta() {
        let client = Client::new(
            generate_identity_sync(0).expect("level 0 identity"),
            "localhost".to_string(),
            "TS Bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let inner = client.inner.lock();
        let pub_key = [0x42u8; 32];
        // Choose bytes whose standard base64 contains '+' and '/' to exercise URL-safe decoding too.
        let beta_raw: Vec<u8> = (0u8..54).map(|i| i.wrapping_mul(19) ^ 0xfb).collect();
        let beta_std = base64_encode(&beta_raw);
        let beta_unpadded = beta_std.trim_end_matches('=');
        let beta_permissive = format!(
            " {}\n\t{} ",
            beta_unpadded[..20].replace('+', "-").replace('/', "_"),
            beta_unpadded[20..].replace('+', "-").replace('/', "_"),
        );

        let proof_b64 =
            build_client_ek_proof(&inner, &pub_key, &beta_permissive).expect("proof builds");
        let sig_bytes = base64::engine::general_purpose::STANDARD
            .decode(&proof_b64)
            .expect("valid signature base64");

        let mut expected_msg = [0u8; 86];
        expected_msg[..32].copy_from_slice(&pub_key);
        expected_msg[32..86].copy_from_slice(&beta_raw);

        let verify_key = inner.crypt.identity.public_key_bytes();
        assert!(
            verify_sign(verify_key, &expected_msg, &sig_bytes),
            "signature must cover permissively decoded beta bytes, not empty fallback"
        );

        // Short beta is zero-padded to 54 bytes; overlong beta is truncated to 54 bytes.
        let short_beta = [0xab_u8; 10];
        let short_perm = format!(
            " {}==IGNORED",
            base64_encode(&short_beta).trim_end_matches('=')
        );
        let short_proof =
            build_client_ek_proof(&inner, &pub_key, &short_perm).expect("short beta proof");
        let short_sig = base64::engine::general_purpose::STANDARD
            .decode(&short_proof)
            .expect("short sig base64");
        let mut short_msg = [0u8; 86];
        short_msg[..32].copy_from_slice(&pub_key);
        short_msg[32..42].copy_from_slice(&short_beta);
        assert!(verify_sign(verify_key, &short_msg, &short_sig));

        let long_beta: Vec<u8> = (0u8..70).collect();
        let long_proof = build_client_ek_proof(&inner, &pub_key, &base64_encode(&long_beta))
            .expect("long beta proof");
        let long_sig = base64::engine::general_purpose::STANDARD
            .decode(&long_proof)
            .expect("long sig base64");
        let mut long_msg = [0u8; 86];
        long_msg[..32].copy_from_slice(&pub_key);
        long_msg[32..86].copy_from_slice(&long_beta[..54]);
        assert!(verify_sign(verify_key, &long_msg, &long_sig));
    }

    #[test]
    fn handle_init_server_parses_js_number_aclid_forms() {
        let valid_cases = [
            ("1", 1),
            ("7", 7),
            ("65535", 65535),
            (" 7 ", 7),
            (
                "\t\n\r\u{000b}\u{000c}\u{00a0}\u{feff}\u{2028}\u{2029}42\u{3000}",
                42,
            ),
            ("+7", 7),
            ("007", 7),
            ("010", 10),
            ("7.0", 7),
            ("7.", 7),
            ("+7.000", 7),
            ("0x7", 7),
            ("0Xffff", 65535),
            (" 0x00000000000000000000a ", 10),
            ("0b111", 7),
            ("0B1010", 10),
            ("0o7", 7),
            ("0O77", 63),
            ("1e1", 10),
            ("1E+2", 100),
            ("100e-1", 10),
            (".5e2", 50),
            ("6.5535e4", 65535),
        ];

        for (raw, expected) in valid_cases {
            assert_eq!(
                parse_js_aclid(raw),
                Some(expected),
                "parse_js_aclid({raw:?}) mismatch"
            );

            let client = Client::new(
                generate_identity_sync(0).expect("level 0 identity"),
                "localhost".to_string(),
                "TS Bot".to_string(),
                ClientOptions::default(),
            )
            .expect("valid client options");
            let sender = client.handler.lock().create_packet_sender();
            let mut params = HashMap::new();
            params.insert("aclid".to_string(), raw.to_string());
            params.insert(
                "virtualserver_version".to_string(),
                "3.13.8 [Build: 1779874471]".to_string(),
            );

            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            handle_init_server(&mut LockRef::Guarded(&mut inner), &sender, &params)
                .unwrap_or_else(|e| panic!("handle_init_server rejected valid aclid {raw:?}: {e}"));
            assert_eq!(inner.clid, expected);
            assert_eq!(inner.capabilities.family, ServerFamily::Ts3);
            assert_eq!(inner.status, ClientStatus::Connected);
        }
    }

    #[test]
    fn handle_init_server_rejects_invalid_js_number_aclid_values() {
        let invalid_cases = [
            "",
            " ",
            "\t\n\r",
            "0",
            "+0",
            "-0",
            "0.0",
            "0x0",
            "0b0",
            "0o0",
            "0e0",
            "-1",
            "-7",
            "-0x7",
            "65536",
            "0x10000",
            "6.5536e4",
            "1e5",
            "1e309",
            "7.5",
            "0.5",
            "1e-1",
            "1.0001",
            "NaN",
            "Infinity",
            "+Infinity",
            "-Infinity",
            "inf",
            "7abc",
            "abc",
            "7 8",
            "+ 7",
            "++7",
            "1_0",
            "0x",
            "0b",
            "0o",
            "+0x7",
            "0x+7",
            "0x7g",
            "0b2",
            "0o8",
            ".",
            "1e",
            "1e+",
            "\u{0085}7",
        ];

        // Missing aclid key also fails.
        {
            let client = Client::new(
                generate_identity_sync(0).expect("level 0 identity"),
                "localhost".to_string(),
                "TS Bot".to_string(),
                ClientOptions::default(),
            )
            .expect("valid client options");
            let sender = client.handler.lock().create_packet_sender();
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            let err =
                handle_init_server(&mut LockRef::Guarded(&mut inner), &sender, &HashMap::new())
                    .expect_err("missing aclid must fail");
            assert!(matches!(err, Error::Handshake(_)));
            assert!(
                err.to_string()
                    .contains("initserver names no valid client id (aclid)")
            );
        }

        for raw in invalid_cases {
            assert_eq!(
                parse_js_aclid(raw),
                None,
                "parse_js_aclid({raw:?}) should return None"
            );

            let client = Client::new(
                generate_identity_sync(0).expect("level 0 identity"),
                "localhost".to_string(),
                "TS Bot".to_string(),
                ClientOptions::default(),
            )
            .expect("valid client options");
            let sender = client.handler.lock().create_packet_sender();
            let mut params = HashMap::new();
            params.insert("aclid".to_string(), raw.to_string());

            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            let err = handle_init_server(&mut LockRef::Guarded(&mut inner), &sender, &params)
                .expect_err(&format!("handle_init_server must reject aclid {raw:?}"));
            assert!(matches!(err, Error::Handshake(_)));
            assert!(
                err.to_string()
                    .contains("initserver names no valid client id (aclid)")
            );
            assert_eq!(inner.status, ClientStatus::Connecting);
        }
    }
}
