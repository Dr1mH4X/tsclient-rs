//! Session encryption & decryption — mirrors `teamspeak-js/src/crypto/crypt.ts`

use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

use super::eax::EAX;
use super::identity::Identity;
use crate::Error;
use crate::core::errors::{HandshakeError, PuzzleTooHardError};

const FAKE_SIGNATURE_SIZE: usize = 8;
const IV_ALPHA_SIZE: usize = 10;
const INIT1_PACKET_TYPE: u8 = 8;
const PACKET_TYPE_MASK: u8 = 0x0f;

/// Maximum RSA squarings accepted in the Init1 puzzle (aligned with `teamspeak-js`).
pub const MAX_RSA_CHALLENGE_LEVEL: u32 = 4_000_000;

/// Squarings per async slice before yielding to the runtime (aligned with `teamspeak-js`).
pub const SQUARINGS_PER_SLICE: u32 = 50_000;

const INIT1_MAC: &[u8] = b"TS3INIT1";

const DUMMY_KEY: &[u8] = b"c:\\windows\\syste";
const DUMMY_NONCE: &[u8] = b"m\\firewall32.cpl";

#[derive(Clone)]
pub struct KeyNonce {
    pub key: Vec<u8>,
    pub nonce: Vec<u8>,
    #[allow(dead_code, reason = "stored to mirror JS KeyNonce.gen; unread")]
    pub r#gen: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AnsweredInit1Challenge {
    pub(crate) challenge: Vec<u8>,
    pub(crate) response: Vec<u8>,
    pub(crate) level: u32,
    pub(crate) duration_ms: f64,
}

#[derive(Clone)]
pub struct Crypt {
    pub identity: Identity,
    pub iv_struct: Vec<u8>,
    pub fake_signature: Vec<u8>,
    pub alpha_tmp: Vec<u8>,
    pub crypto_init_complete: bool,
    pub(crate) init1_step: Option<u8>,
    pub(crate) solving_init1_challenge: bool,
    pub(crate) answered_init1_challenge: Option<AnsweredInit1Challenge>,
    cached_keys: HashMap<i64, KeyNonce>,
}

impl Crypt {
    pub fn new(identity: Identity) -> Self {
        Self {
            identity,
            iv_struct: Vec::new(),
            fake_signature: vec![0u8; FAKE_SIGNATURE_SIZE],
            alpha_tmp: Vec::new(),
            crypto_init_complete: false,
            init1_step: None,
            solving_init1_challenge: false,
            answered_init1_challenge: None,
            cached_keys: HashMap::new(),
        }
    }

    /// Generate and store a fresh 10-byte random alpha for Init1 step 4 (JS `Crypt.newAlpha()`).
    pub fn new_alpha(&mut self) -> Vec<u8> {
        use rand::RngCore;
        let mut alpha = vec![0u8; IV_ALPHA_SIZE];
        rand::rngs::OsRng.fill_bytes(&mut alpha);
        self.alpha_tmp = alpha.clone();
        alpha
    }

    /// Solve the Init1 RSA puzzle asynchronously, yielding every [`SQUARINGS_PER_SLICE`] squarings
    /// and checking `signal` so large puzzles never starve the runtime.
    pub async fn solve_rsa_challenge_async(
        &self,
        data: &[u8],
        offset: usize,
        level: u32,
        signal: Option<&crate::core::types::AbortSignal>,
    ) -> Result<Vec<u8>, Error> {
        if level > MAX_RSA_CHALLENGE_LEVEL {
            return Err(Error::PuzzleTooHard(PuzzleTooHardError::new(
                level,
                MAX_RSA_CHALLENGE_LEVEL,
            )));
        }
        if offset.checked_add(128).is_none_or(|end| data.len() < end) {
            return Err(Error::Handshake(HandshakeError::new(
                "RSA challenge data too short",
            )));
        }

        let x_bytes = &data[offset..offset + 64];
        let n_bytes = &data[offset + 64..offset + 128];

        let mut y = bytes_to_bigint(x_bytes);
        let n = bytes_to_bigint(n_bytes);
        if n == num_bigint::BigInt::ZERO {
            return Err(Error::Handshake(HandshakeError::new(
                "RSA challenge modulus is zero",
            )));
        }

        let mut done = 0u32;
        while done < level {
            if let Some(sig) = signal {
                if sig.is_aborted() {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
            }
            let slice_end = (done.saturating_add(SQUARINGS_PER_SLICE)).min(level);
            while done < slice_end {
                y = (&y * &y) % &n;
                done += 1;
            }
            if done < level {
                tokio::task::yield_now().await;
            }
        }
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }

        Ok(bigint_to_bytes(&y, 64))
    }

    pub fn solve_rsa_challenge(
        &self,
        data: &[u8],
        offset: usize,
        level: u32,
    ) -> Result<Vec<u8>, Error> {
        if level > MAX_RSA_CHALLENGE_LEVEL {
            return Err(Error::PuzzleTooHard(PuzzleTooHardError::new(
                level,
                MAX_RSA_CHALLENGE_LEVEL,
            )));
        }
        if offset.checked_add(128).is_none_or(|end| data.len() < end) {
            return Err(Error::Handshake(HandshakeError::new(
                "RSA challenge data too short",
            )));
        }

        let x_bytes = &data[offset..offset + 64];
        let n_bytes = &data[offset + 64..offset + 128];

        let y = bytes_to_bigint(x_bytes);
        let n = bytes_to_bigint(n_bytes);
        if n == num_bigint::BigInt::ZERO {
            return Err(Error::Handshake(HandshakeError::new(
                "RSA challenge modulus is zero",
            )));
        }

        let mut y = y;
        for _ in 0..level {
            y = (&y * &y) % &n;
        }

        Ok(bigint_to_bytes(&y, 64))
    }

    pub fn init_crypto(&mut self, alpha: &str, beta: &str, omega: &str) -> Result<(), Error> {
        let alpha_bytes = base64_decode(alpha)
            .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid alpha base64")))?;
        let beta_bytes = base64_decode(beta)
            .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid beta base64")))?;
        let omega_bytes = base64_decode(omega)
            .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid omega base64")))?;

        let server_pub = super::identity::import_public_key(&omega_bytes).map_err(|e| {
            Error::Handshake(HandshakeError::new(format!(
                "invalid server public key: {e}"
            )))
        })?;
        let shared_secret = self.get_shared_secret(&server_pub)?;

        self.set_shared_secret(&alpha_bytes, &beta_bytes, &shared_secret)?;
        Ok(())
    }

    pub fn set_shared_secret(
        &mut self,
        alpha: &[u8],
        beta: &[u8],
        shared_key: &[u8],
    ) -> Result<(), Error> {
        if alpha.len() != IV_ALPHA_SIZE
            || beta.is_empty()
            || IV_ALPHA_SIZE + beta.len() > shared_key.len()
        {
            return Err(Error::Handshake(HandshakeError::new(
                "alpha, beta and the shared secret do not fit together",
            )));
        }

        self.cached_keys.clear();
        self.iv_struct = Vec::with_capacity(IV_ALPHA_SIZE + beta.len());
        for i in 0..IV_ALPHA_SIZE {
            self.iv_struct.push(shared_key[i] ^ alpha[i]);
        }
        for i in 0..beta.len() {
            self.iv_struct.push(shared_key[IV_ALPHA_SIZE + i] ^ beta[i]);
        }

        let hash = Sha1::digest(&self.iv_struct);
        self.fake_signature = hash[..FAKE_SIGNATURE_SIZE].to_vec();
        self.crypto_init_complete = true;
        Ok(())
    }

    pub fn get_key_nonce(
        &mut self,
        from_server: bool,
        packet_id: u16,
        generation_id: u32,
        packet_type: u8,
        dummy: bool,
    ) -> Result<(Vec<u8>, Vec<u8>), Error> {
        if dummy {
            return Ok((DUMMY_KEY.to_vec(), DUMMY_NONCE.to_vec()));
        }
        if !self.crypto_init_complete {
            return Err(Error::Handshake(HandshakeError::new(
                "no session key before crypto init completes",
            )));
        }

        let cache_key = make_cache_key(from_server, packet_type, generation_id);

        let kn = self.cached_keys.entry(cache_key).or_insert_with(|| {
            let mut tmp = vec![0u8; 6 + self.iv_struct.len()];
            tmp[0] = if from_server { 0x30 } else { 0x31 };
            tmp[1] = packet_type & PACKET_TYPE_MASK;
            tmp[2..6].copy_from_slice(&generation_id.to_be_bytes());
            tmp[6..].copy_from_slice(&self.iv_struct);

            let hash = Sha256::digest(&tmp);
            KeyNonce {
                key: hash[..16].to_vec(),
                nonce: hash[16..32].to_vec(),
                r#gen: generation_id,
            }
        });

        let mut key = kn.key.clone();
        key[0] ^= ((packet_id >> 8) & 0xff) as u8;
        key[1] ^= (packet_id & 0xff) as u8;

        Ok((key, kn.nonce.clone()))
    }

    pub fn encrypt(
        &mut self,
        packet_type: u8,
        packet_id: u16,
        generation_id: u32,
        header: &[u8],
        plaintext: &[u8],
        dummy: bool,
        unencrypted: bool,
    ) -> Result<(Vec<u8>, Vec<u8>), Error> {
        if packet_type == INIT1_PACKET_TYPE {
            return Ok((plaintext.to_vec(), INIT1_MAC.to_vec()));
        }
        if unencrypted {
            return Ok((plaintext.to_vec(), self.fake_signature.clone()));
        }

        let (key, nonce) =
            self.get_key_nonce(false, packet_id, generation_id, packet_type, dummy)?;
        let eax = EAX::new(&key)?;
        Ok(eax.encrypt(&nonce, header, plaintext))
    }

    pub fn decrypt(
        &mut self,
        packet_type: u8,
        packet_id: u16,
        generation_id: u32,
        header: &[u8],
        ciphertext: &[u8],
        tag: &[u8],
        dummy: bool,
        unencrypted: bool,
    ) -> Result<Vec<u8>, Error> {
        if packet_type == INIT1_PACKET_TYPE {
            return Ok(ciphertext.to_vec());
        }
        if unencrypted {
            let fs_sub = tag.get(..FAKE_SIGNATURE_SIZE).unwrap_or_default();
            if fs_sub != self.fake_signature.as_slice() {
                return Err(Error::FakeSignatureMismatch);
            }
            return Ok(ciphertext.to_vec());
        }

        let (key, nonce) =
            self.get_key_nonce(true, packet_id, generation_id, packet_type, dummy)?;
        let eax = EAX::new(&key)?;
        eax.decrypt(&nonce, header, ciphertext, tag)
    }

    fn get_shared_secret(&self, server_pub: &[u8; 65]) -> Result<Vec<u8>, Error> {
        use p256::{PublicKey, SecretKey};

        let secret = SecretKey::from_slice(self.identity.private_key_bytes())
            .map_err(|_| Error::Handshake(HandshakeError::new("invalid client private key")))?;
        let pub_key = PublicKey::from_sec1_bytes(server_pub).map_err(|_| {
            Error::Handshake(HandshakeError::new("invalid server public key point"))
        })?;
        let shared_point =
            p256::ecdh::diffie_hellman(secret.to_nonzero_scalar(), pub_key.as_affine());
        let raw_secret = shared_point.raw_secret_bytes();
        Ok(Sha1::digest(raw_secret).to_vec())
    }
}

// ---- Helpers ----------------------------------------------------------------

fn make_cache_key(from_server: bool, packet_type: u8, generation_id: u32) -> i64 {
    let mut key = 0i64;
    if from_server {
        key |= 1i64 << 40;
    }
    key |= ((packet_type & PACKET_TYPE_MASK) as i64) << 32;
    key |= generation_id as i64;
    key
}

fn bytes_to_bigint(bytes: &[u8]) -> num_bigint::BigInt {
    let mut result = num_bigint::BigInt::ZERO;
    for &b in bytes {
        result = (&result << 8) + num_bigint::BigInt::from(b);
    }
    result
}

fn bigint_to_bytes(value: &num_bigint::BigInt, size: usize) -> Vec<u8> {
    let mut result = vec![0u8; size];
    let mut v = value.clone();
    for i in (0..size).rev() {
        let (_, byte_vec) = (&v & num_bigint::BigInt::from(0xffu8)).to_bytes_le();
        result[i] = byte_vec.first().copied().unwrap_or(0);
        v >>= 8;
    }
    result
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::crypto::generate_identity;

    #[test]
    fn set_shared_secret_validates_alpha_and_beta_lengths() {
        let mut crypt = Crypt::new(generate_identity(0));

        assert!(
            crypt
                .set_shared_secret(&[1u8; 9], &[2u8; 1], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete);

        assert!(
            crypt
                .set_shared_secret(&[1u8; 11], &[2u8; 1], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete);

        assert!(
            crypt
                .set_shared_secret(&[1u8; 10], &[], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete);

        assert!(matches!(
            crypt.set_shared_secret(&[1u8; 10], &[2u8; 11], &[3u8; 20]),
            Err(Error::Handshake(_))
        ));
        assert!(!crypt.crypto_init_complete);

        assert!(
            crypt
                .set_shared_secret(&[1u8; 10], &[2u8; 1], &[3u8; 20])
                .is_ok()
        );
        assert!(crypt.crypto_init_complete);
    }

    #[test]
    fn get_key_nonce_refuses_session_key_before_crypto_init_complete() {
        let mut crypt = Crypt::new(generate_identity(0));
        assert!(matches!(
            crypt.get_key_nonce(true, 1, 0, 2, false),
            Err(Error::Handshake(_))
        ));
        assert!(crypt.get_key_nonce(true, 1, 0, 2, true).is_ok());
    }

    #[test]
    fn solve_rsa_challenge_enforces_max_level_and_returns_puzzle_too_hard() {
        let crypt = Crypt::new(generate_identity(0));
        let mut data = vec![0u8; 128];
        data[63] = 3;
        data[127] = 17;
        let err = crypt
            .solve_rsa_challenge(&data, 0, MAX_RSA_CHALLENGE_LEVEL + 1)
            .expect_err("over-cap level must fail");
        assert!(matches!(
            err,
            Error::PuzzleTooHard(PuzzleTooHardError {
                level,
                max_level: MAX_RSA_CHALLENGE_LEVEL,
            }) if level == MAX_RSA_CHALLENGE_LEVEL + 1
        ));
    }

    #[test]
    fn set_shared_secret_clears_cached_keys() {
        let mut crypt = Crypt::new(generate_identity(0));
        crypt
            .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
            .unwrap();
        let first = crypt.get_key_nonce(true, 1, 0, 2, false).unwrap();

        let alpha = [7u8; 10];
        let beta = [8u8; 10];
        let secret = [9u8; 20];
        crypt.set_shared_secret(&alpha, &beta, &secret).unwrap();

        let mut reference = Crypt::new(generate_identity(0));
        reference.set_shared_secret(&alpha, &beta, &secret).unwrap();

        let second = crypt.get_key_nonce(true, 1, 0, 2, false).unwrap();
        assert_ne!(second, first);
        assert_eq!(
            second,
            reference.get_key_nonce(true, 1, 0, 2, false).unwrap()
        );
    }
}
