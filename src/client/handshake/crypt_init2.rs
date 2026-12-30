//! Second-stage crypto initialization (Ed25519 ECDH) — mirrors `teamspeak-js/src/handshake/crypt-init2.ts`

use crate::Error;
use crate::client::crypto::crypt::decode_base64_permissive;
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
    if crypt.alpha().is_empty() {
        return Err(Error::Handshake(HandshakeError::new(
            "initivexpand2 arrived before clientinitiv was sent",
        )));
    }

    let license_bytes = decode_base64_permissive(license);
    let omega_bytes = decode_base64_permissive(omega);
    let proof_bytes = decode_base64_permissive(proof);
    let beta_bytes = decode_base64_permissive(beta);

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

    let alpha_tmp = crypt.alpha().to_vec();
    crypt.set_shared_secret(&alpha_tmp, &beta_bytes, &shared_secret)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;

    use super::*;
    use crate::client::crypto::{generate_identity_sync, primitives};

    fn ephemeral_license_chain() -> Vec<u8> {
        let basepoint = curve25519_dalek::constants::ED25519_BASEPOINT_POINT
            .compress()
            .to_bytes();
        let mut chain = Vec::with_capacity(1 + 42);
        chain.push(1); // version
        chain.push(0); // key kind
        chain.extend_from_slice(&basepoint);
        chain.push(32); // ephemeral block
        chain.extend_from_slice(&1u32.to_be_bytes());
        chain.extend_from_slice(&2u32.to_be_bytes());
        chain
    }

    #[test]
    fn crypto_init2_accepts_permissive_base64_inputs() {
        let server_id = generate_identity_sync(0).expect("level 0 identity");
        let client_id = generate_identity_sync(0).expect("level 0 identity");
        let (_ephem_pub, ephem_priv) = primitives::generate_temporary_key();

        let license = ephemeral_license_chain();
        let sig = primitives::sign(server_id.private_key_bytes(), &license)
            .expect("sign ephemeral license");
        // Byte pattern exercising '+' and '/' in standard base64 so URL-safe substitution is tested too.
        let beta: Vec<u8> = (0u8..54).map(|i| i.wrapping_mul(17) ^ 0xfb).collect();

        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        let license_std = b64(&license);
        let omega_std = server_id.public_key().to_string();
        let proof_std = b64(&sig);
        let beta_std = b64(&beta);

        // Canonical run for key comparison.
        let mut canonical = Crypt::new(client_id.clone());
        let alpha = canonical.new_alpha();
        crypto_init2(
            &mut canonical,
            &license_std,
            &omega_std,
            &proof_std,
            &beta_std,
            &ephem_priv,
        )
        .expect("canonical crypto_init2 succeeds");

        // Permissive run: unpadded, whitespace, URL-safe alphabet, and trailing chars after '='.
        let make_permissive = |s: &str| {
            let trimmed = s.trim_end_matches('=');
            let url_safe = trimmed.replace('+', "-").replace('/', "_");
            let mid = url_safe.len() / 2;
            format!(" {}\r\n\t{} ", &url_safe[..mid], &url_safe[mid..])
        };
        let license_perm = make_permissive(&license_std);
        let omega_perm = format!("{}==IGNORED", omega_std.trim_end_matches('='));
        let proof_perm = make_permissive(&proof_std);
        let beta_perm = make_permissive(&beta_std);

        let mut permissive = Crypt::new(client_id);
        permissive.alpha_tmp = alpha;
        crypto_init2(
            &mut permissive,
            &license_perm,
            &omega_perm,
            &proof_perm,
            &beta_perm,
            &ephem_priv,
        )
        .expect("permissive base64 crypto_init2 succeeds");

        assert!(permissive.crypto_init_complete());
        assert_eq!(permissive.fake_signature(), canonical.fake_signature());
        assert_eq!(
            permissive
                .get_key_nonce(true, 42, 0, 2, false)
                .expect("permissive session key"),
            canonical
                .get_key_nonce(true, 42, 0, 2, false)
                .expect("canonical session key")
        );
    }

    #[test]
    fn crypto_init2_rejects_missing_alpha_before_clientinitiv() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));
        let err = crypto_init2(&mut crypt, "", "", "", "", &[0u8; 32])
            .expect_err("must fail before clientinitiv sets alpha");
        assert!(matches!(err, Error::Handshake(_)));
        assert!(
            err.to_string()
                .contains("initivexpand2 arrived before clientinitiv was sent")
        );
    }

    #[test]
    fn crypto_init2_reports_js_stage_errors_for_malformed_inputs() {
        let server_id = generate_identity_sync(0).expect("level 0 identity");
        let (_ephem_pub, ephem_priv) = primitives::generate_temporary_key();
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);

        let license = ephemeral_license_chain();
        let sig = primitives::sign(server_id.private_key_bytes(), &license)
            .expect("sign ephemeral license");
        let omega = server_id.public_key().to_string();

        // Non-base64 garbage for omega decodes permissively to empty bytes and fails at public key import.
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));
        crypt.new_alpha();
        let err = crypto_init2(
            &mut crypt,
            &b64(&license),
            "!!!not-base64!!!",
            &b64(&sig),
            &b64(&[1u8; 54]),
            &ephem_priv,
        )
        .expect_err("garbage omega must fail");
        assert!(matches!(err, Error::Handshake(_)));
        assert!(
            err.to_string()
                .contains("the server's public key is invalid")
        );

        // Invalid proof fails signature verification.
        let err = crypto_init2(
            &mut crypt,
            &b64(&license),
            &omega,
            "!!!bad-proof!!!",
            &b64(&[1u8; 54]),
            &ephem_priv,
        )
        .expect_err("garbage proof must fail");
        assert!(matches!(err, Error::Handshake(_)));
        assert!(
            err.to_string()
                .contains("the server's license proof is not valid")
        );

        // Empty/garbage beta fails in set_shared_secret.
        let err = crypto_init2(
            &mut crypt,
            &b64(&license),
            &omega,
            &b64(&sig),
            "!!!",
            &ephem_priv,
        )
        .expect_err("empty decoded beta must fail");
        assert!(matches!(err, Error::Handshake(_)));
        assert!(!crypt.crypto_init_complete());
    }
}
