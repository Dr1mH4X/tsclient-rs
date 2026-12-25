//! Second-stage crypto initialization (Ed25519 ECDH) — mirrors `teamspeak-js/src/handshake/crypt-init2.ts`

use crate::Error;
use crate::client::crypto::primitives::{get_shared_secret2, verify_sign};
use crate::client::crypto::{Crypt, import_public_key};
use crate::core::errors::HandshakeError;

use super::license::parse_licenses;

/// CryptoInit2 performs the second stage of crypto initialization (Ed25519 ECDH).
pub fn crypto_init2(
    crypt: &mut Crypt,
    license: &str,
    omega: &str,
    proof: &str,
    beta: &str,
    private_key: &[u8],
) -> Result<(), Error> {
    if crypt.alpha_tmp.is_empty() {
        return Err(Error::Handshake(HandshakeError::new(
            "initivexpand2 arrived before clientinitiv was sent",
        )));
    }

    let license_bytes = base64_decode(license)
        .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid license base64")))?;
    let omega_bytes = base64_decode(omega)
        .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid omega base64")))?;
    let proof_bytes = base64_decode(proof)
        .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid proof base64")))?;
    let beta_bytes = base64_decode(beta)
        .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid beta base64")))?;

    let server_pub_key = import_public_key(&omega_bytes).map_err(|e| {
        Error::Handshake(HandshakeError::new(format!(
            "the server's public key is invalid: {e}"
        )))
    })?;

    if !verify_sign(&server_pub_key, &license_bytes, &proof_bytes) {
        return Err(Error::Handshake(HandshakeError::new(
            "the server's license proof is not valid",
        )));
    }

    let licenses = parse_licenses(&license_bytes).map_err(|e| {
        Error::Handshake(HandshakeError::new(format!(
            "the server's license is invalid: {e}"
        )))
    })?;
    let key = licenses.derive_key().map_err(|e| {
        Error::Handshake(HandshakeError::new(format!(
            "the server's license is invalid: {e}"
        )))
    })?;

    let shared_secret = get_shared_secret2(&key, private_key).map_err(|e| {
        Error::Handshake(HandshakeError::new(format!(
            "the server's license is invalid: {e}"
        )))
    })?;

    let alpha_tmp = crypt.alpha_tmp.clone();
    crypt.set_shared_secret(&alpha_tmp, &beta_bytes, &shared_secret)?;
    Ok(())
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}
