//! Crypto handshake orchestration & license verification

use std::collections::HashMap;

use sha1::{Digest, Sha1};

use crate::Error;
use crate::client::ClientInner;
use crate::client::capabilities::parse_server_capabilities;
use crate::client::crypto::primitives::{generate_temporary_key, sign};
use crate::client::transport::{PacketSender, PacketType};
use crate::core::command::build_command_ordered;
use crate::core::errors::HandshakeError;

pub(crate) const DEFAULT_CLIENT_VERSION: &str = "3.?.? [Build: 5680278000]";
pub(crate) const DEFAULT_CLIENT_PLATFORM: &str = "Windows";
pub(crate) const DEFAULT_CLIENT_VERSION_SIGN: &str =
    "DX5NIYLvfJEUjuIbCidnoeozxIDRRkpq3I9vVMBmE9L2qnekOoBzSenkzsg2lC9CMv8K5hkEzhr2TYUYSwUXCg==";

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

fn non_empty_or(opt: &Option<String>, fallback: &str) -> String {
    opt.as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .to_string()
}

impl From<&crate::core::types::ClientOptions> for ClientInitOptions {
    fn from(opts: &crate::core::types::ClientOptions) -> Self {
        let (version, platform, version_sign) = if let Some(cv) = &opts.client_version {
            (cv.version.clone(), cv.platform.clone(), cv.sign.clone())
        } else {
            (
                non_empty_or(&opts.version, DEFAULT_CLIENT_VERSION),
                non_empty_or(&opts.platform, DEFAULT_CLIENT_PLATFORM),
                non_empty_or(&opts.version_sign, DEFAULT_CLIENT_VERSION_SIGN),
            )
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
pub use crypt_handshake::{
    INIT_VERSION, PuzzleInfo, process_init1, process_init1_async, puzzle_of,
};
pub use crypt_init2::crypto_init2;
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod handshake is crate-private"
)]
pub use license::{LicenseChain, MAX_LICENSE_BLOCKS, parse_licenses};

/// Handle the `clientinitiv` message (P-256 based crypto path).
pub fn handle_handshake_init_iv(
    inner: &mut ClientInner,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    sender.received_final_init_ack();

    let alpha = params.get("alpha").map(|s| s.as_str()).unwrap_or("");
    let beta = params.get("beta").map(|s| s.as_str()).unwrap_or("");
    let omega = params.get("omega").map(|s| s.as_str()).unwrap_or("");

    inner.crypt.init_crypto(alpha, beta, omega)?;
    inner
        .logger
        .info("crypto initialized (P-256 path), sending clientinit", &[]);
    sender.set_crypt(inner.crypt.clone());
    inner.mark_handshake_done(omega, sender.resends());
    send_client_init(inner, sender);
    Ok(())
}

/// Handle the `initivexpand2` message (Ed25519 / TS3 crypto path).
pub fn handle_handshake_expand2(
    inner: &mut ClientInner,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    inner.logger.info("received initivexpand2", &[]);
    sender.received_final_init_ack();

    let license = params.get("l").map(|s| s.as_str()).unwrap_or("");
    let omega = params.get("omega").map(|s| s.as_str()).unwrap_or("");
    let proof = params.get("proof").map(|s| s.as_str()).unwrap_or("");
    let beta = params.get("beta").map(|s| s.as_str()).unwrap_or("");

    let private_key = send_client_ek_packet(inner, sender, beta);
    crypto_init2(&mut inner.crypt, license, omega, proof, beta, &private_key)?;
    sender.set_crypt(inner.crypt.clone());
    inner.mark_handshake_done(omega, sender.resends());
    send_client_init(inner, sender);
    Ok(())
}

/// Handle `initserver` — validates `aclid`, records server capabilities, and marks connected.
pub fn handle_init_server(
    inner: &mut ClientInner,
    sender: &PacketSender,
    params: &HashMap<String, String>,
) -> Result<(), Error> {
    let clid = params
        .get("aclid")
        .and_then(|s| {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            s.parse::<u16>().ok().map(i32::from)
        })
        .filter(|&id| id > 0);
    let Some(clid) = clid else {
        return Err(Error::Handshake(HandshakeError::new(
            "initserver names no valid client id (aclid)",
        )));
    };

    inner.clid = clid;
    inner.cmd_track.set_own_client_id(clid);
    sender.set_client_id(clid);
    inner.view.write().set_self_id(clid);
    inner.capabilities = parse_server_capabilities(params);

    inner.seed_server_info(params);
    inner
        .logger
        .info(&format!("connected to server, clid={}", inner.clid), &[]);
    inner.mark_connected_with_params(params);
    Ok(())
}

fn send_client_ek_packet(inner: &mut ClientInner, sender: &PacketSender, beta: &str) -> Vec<u8> {
    let (public_key, private_key) = generate_temporary_key();
    let ek_base64 = base64_encode(&public_key);
    let client_proof = build_client_ek_proof(inner, &public_key, beta);

    let client_ek =
        build_command_ordered("clientek", &[("ek", &ek_base64), ("proof", &client_proof)]);
    sender.send_packet(PacketType::Command, client_ek.into_bytes(), 0);
    private_key
}

fn build_client_ek_proof(inner: &ClientInner, public_key: &[u8], beta: &str) -> String {
    let beta_bytes = base64_decode(beta);
    let mut to_sign = vec![0u8; 86];
    to_sign[..32].copy_from_slice(&public_key[..public_key.len().min(32)]);
    let bb_len = beta_bytes.len().min(54);
    to_sign[32..32 + bb_len].copy_from_slice(&beta_bytes[..bb_len]);

    let sig = sign(inner.crypt.identity.private_key_bytes(), &to_sign);
    base64_encode(&sig)
}

/// Build and send the `clientinit` command.
pub fn send_client_init(inner: &mut ClientInner, sender: &PacketSender) {
    let cmd = build_client_init_command(inner);
    sender.send_packet(PacketType::Command, cmd.into_bytes(), 0);
}

pub(crate) fn build_client_init_command(inner: &ClientInner) -> String {
    let pub_key_base64 = inner.crypt.identity.public_key_base64().to_string();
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
                &inner.crypt.identity.offset.to_string(),
            ),
            ("client_nickname_phonetic", ""),
            ("client_default_token", &init_options.privilege_key),
            ("hwid", &hwid),
        ],
    )
}

// ---- Internal helpers ---------------------------------------------------------

fn base64_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

fn base64_decode(s: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .unwrap_or_default()
}
