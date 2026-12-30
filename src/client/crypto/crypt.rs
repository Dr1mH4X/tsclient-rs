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
    iv_struct: Vec<u8>,
    fake_signature: Vec<u8>,
    pub(crate) alpha_tmp: Vec<u8>,
    pub(crate) crypto_init_complete: bool,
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
            solving_init1_challenge: false,
            answered_init1_challenge: None,
            cached_keys: HashMap::new(),
        }
    }

    /// Whether the session keys are set up; until then packets use the dummy key.
    pub fn crypto_init_complete(&self) -> bool {
        self.crypto_init_complete
    }

    /// The signature unencrypted packets carry: zeros until crypto init completes.
    pub fn fake_signature(&self) -> &[u8] {
        &self.fake_signature
    }

    /// The client's random contribution to the IV, sent in clientinitiv; empty before.
    pub fn alpha(&self) -> &[u8] {
        &self.alpha_tmp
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
    pub async fn solve_rsa_challenge(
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

        let mut y = num_bigint::BigUint::from_bytes_be(x_bytes);
        let n = num_bigint::BigUint::from_bytes_be(n_bytes);
        if n == num_bigint::BigUint::ZERO {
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

        Ok(biguint_to_bytes(&y, 64))
    }

    pub(crate) async fn solve_rsa_challenge_async(
        &self,
        data: &[u8],
        offset: usize,
        level: u32,
        signal: Option<&crate::core::types::AbortSignal>,
    ) -> Result<Vec<u8>, Error> {
        self.solve_rsa_challenge(data, offset, level, signal).await
    }

    pub fn init_crypto(&mut self, alpha: &str, beta: &str, omega: &str) -> Result<(), Error> {
        let alpha_bytes = decode_base64_permissive(alpha);
        let beta_bytes = decode_base64_permissive(beta);
        let omega_bytes = decode_base64_permissive(omega);

        let server_pub = super::identity::import_public_key(&omega_bytes).map_err(|e| {
            Error::Handshake(HandshakeError::new(format!(
                "the server's public key is invalid: {e}"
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

fn biguint_to_bytes(value: &num_bigint::BigUint, size: usize) -> Vec<u8> {
    let raw = value.to_bytes_be();
    let mut result = vec![0u8; size];
    if raw.len() >= size {
        result.copy_from_slice(&raw[raw.len() - size..]);
    } else {
        result[size - raw.len()..].copy_from_slice(&raw);
    }
    result
}

/// Decode base64 matching Node.js `Buffer.from(input, "base64")` semantics:
/// accepts standard (`+`/`/`) and URL-safe (`-`/`_`) alphabets, skips
/// whitespace and other non-base64 characters, stops at the first `=`,
/// tolerates missing padding and non-zero trailing bits, and drops a
/// lone trailing sextet.
pub(crate) fn decode_base64_permissive(input: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() / 4 * 3);
    let mut buf = [0u8; 4];
    let mut count = 0usize;

    for b in input.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => continue,
        };
        buf[count] = val;
        count += 1;
        if count == 4 {
            out.push((buf[0] << 2) | (buf[1] >> 4));
            out.push((buf[1] << 4) | (buf[2] >> 2));
            out.push((buf[2] << 6) | buf[3]);
            count = 0;
        }
    }

    match count {
        2 => {
            out.push((buf[0] << 2) | (buf[1] >> 4));
        }
        3 => {
            out.push((buf[0] << 2) | (buf[1] >> 4));
            out.push((buf[1] << 4) | (buf[2] >> 2));
        }
        _ => {}
    }

    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use num_bigint::BigUint;

    use super::*;
    use crate::client::crypto::generate_identity_sync;
    use crate::core::types::AbortSignal;

    fn test_identity() -> Identity {
        generate_identity_sync(0).expect("level 0 identity")
    }

    fn to_bytes_64(value: &BigUint) -> Vec<u8> {
        biguint_to_bytes(value, 64)
    }

    /// `x` then `n`, 64 bytes each, as the server sends them.
    fn puzzle(x: &BigUint, n: &BigUint) -> Vec<u8> {
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(&to_bytes_64(x));
        out.extend_from_slice(&to_bytes_64(n));
        out
    }

    fn test_modulus() -> BigUint {
        (BigUint::from(1u8) << 511usize) + BigUint::from(1_000_003u64)
    }

    fn test_base() -> BigUint {
        BigUint::from(0x1234_5678_9abc_def0_1234_5678_9abc_def0u128)
    }

    #[test]
    fn safe_getters_reflect_state_transitions() {
        let mut crypt = Crypt::new(test_identity());
        assert!(!crypt.crypto_init_complete());
        assert_eq!(crypt.fake_signature(), &[0u8; FAKE_SIGNATURE_SIZE]);
        assert!(crypt.alpha().is_empty());

        let alpha = crypt.new_alpha();
        assert_eq!(alpha.len(), IV_ALPHA_SIZE);
        assert_eq!(crypt.alpha(), alpha.as_slice());

        crypt
            .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
            .expect("valid shared secret");
        assert!(crypt.crypto_init_complete());
        assert_eq!(crypt.fake_signature().len(), FAKE_SIGNATURE_SIZE);
        assert_ne!(crypt.fake_signature(), &[0u8; FAKE_SIGNATURE_SIZE]);
    }

    #[test]
    fn set_shared_secret_validates_alpha_and_beta_lengths() {
        let mut crypt = Crypt::new(test_identity());

        assert!(
            crypt
                .set_shared_secret(&[1u8; 9], &[2u8; 1], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete());

        assert!(
            crypt
                .set_shared_secret(&[1u8; 11], &[2u8; 1], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete());

        assert!(
            crypt
                .set_shared_secret(&[1u8; 10], &[], &[3u8; 20])
                .is_err()
        );
        assert!(!crypt.crypto_init_complete());

        assert!(matches!(
            crypt.set_shared_secret(&[1u8; 10], &[2u8; 11], &[3u8; 20]),
            Err(Error::Handshake(_))
        ));
        assert!(!crypt.crypto_init_complete());

        assert!(
            crypt
                .set_shared_secret(&[1u8; 10], &[2u8; 1], &[3u8; 20])
                .is_ok()
        );
        assert!(crypt.crypto_init_complete());
    }

    #[test]
    fn get_key_nonce_refuses_session_key_before_crypto_init_complete() {
        let mut crypt = Crypt::new(test_identity());
        assert!(matches!(
            crypt.get_key_nonce(true, 1, 0, 2, false),
            Err(Error::Handshake(_))
        ));
        assert!(crypt.get_key_nonce(true, 1, 0, 2, true).is_ok());
    }

    #[test]
    fn set_shared_secret_clears_cached_keys() {
        let mut crypt = Crypt::new(test_identity());
        crypt
            .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
            .expect("initial secret");
        let first = crypt
            .get_key_nonce(true, 1, 0, 2, false)
            .expect("first key");

        let alpha = [7u8; 10];
        let beta = [8u8; 10];
        let secret = [9u8; 20];
        crypt
            .set_shared_secret(&alpha, &beta, &secret)
            .expect("replaced secret");

        let mut reference = Crypt::new(test_identity());
        reference
            .set_shared_secret(&alpha, &beta, &secret)
            .expect("reference secret");

        let second = crypt
            .get_key_nonce(true, 1, 0, 2, false)
            .expect("second key");
        assert_ne!(second, first);
        assert_eq!(
            second,
            reference
                .get_key_nonce(true, 1, 0, 2, false)
                .expect("reference key")
        );
    }

    #[test]
    fn decode_base64_permissive_matches_node_buffer_rules() {
        let cases: &[(&str, &[u8])] = &[
            ("", b""),
            ("A", b""),
            ("/", b""),
            ("AA", &[0]),
            ("AAA", &[0, 0]),
            ("AAAA", &[0, 0, 0]),
            ("AA==", &[0]),
            ("AAA=", &[0, 0]),
            ("AA=", &[0]),
            ("A===", b""),
            ("====", b""),
            ("=AAAA", b""),
            ("SGVsbG8=", b"Hello"),
            ("SGVsbG8", b"Hello"),
            ("SGVs bG8=", b"Hello"),
            ("SGVs\r\nbG8\t!", b"Hello"),
            ("SGVs***bG8=", b"Hello"),
            ("YWJj\0ZGVm", b"abcdef"),
            ("YWJj\u{0141}ZGVm", b"abcdef"),
            ("SGVs=bG8=", b"Hel"),
            ("SGVs==bG8=", b"Hel"),
            ("SGVsbG8=AAAA", b"Hello"),
            ("SGVsbG8==AAAA", b"Hello"),
            ("a=b", b""),
            ("ab=c", &[105]),
            ("abc=d", &[105, 183]),
            ("abcd=efgh", &[105, 183, 29]),
            ("Zg", b"f"),
            ("Zm8", b"fo"),
            ("Zm9vYg", b"foob"),
            ("Zm9vYmE", b"fooba"),
            ("Zm9vYmFy", b"foobar"),
            ("---___", &[251, 239, 191, 255]),
            ("+++///", &[251, 239, 191, 255]),
            ("YWJj-Z_==", &[97, 98, 99, 249, 159]),
            ("AB", &[0]),
            ("A/", &[3]),
            ("AA/", &[0, 15]),
            ("///", &[255, 255]),
            ("//", &[255]),
        ];

        for &(input, expected) in cases {
            assert_eq!(
                decode_base64_permissive(input),
                expected,
                "permissive base64 mismatch for {input:?}"
            );
        }
    }

    #[test]
    fn init_crypto_accepts_unpadded_and_whitespace_base64() {
        use base64::Engine as _;

        let server_id = test_identity();
        let mut client_crypt = Crypt::new(test_identity());
        let alpha_raw = [0x11u8; 10];
        let beta_raw = [0x22u8; 10];

        let b64_no_pad = |bytes: &[u8]| {
            base64::engine::general_purpose::STANDARD
                .encode(bytes)
                .trim_end_matches('=')
                .to_string()
        };

        let alpha = format!(" {} \n", b64_no_pad(&alpha_raw));
        let beta = format!("\t{} ", b64_no_pad(&beta_raw));
        let omega_clean = server_id.public_key().trim_end_matches('=');
        let omega = format!("{} {}", &omega_clean[..12], &omega_clean[12..]);

        client_crypt
            .init_crypto(&alpha, &beta, &omega)
            .expect("permissive base64 init_crypto succeeds");
        assert!(client_crypt.crypto_init_complete());
    }

    #[tokio::test]
    async fn solve_rsa_challenge_squares_across_slice_boundaries() {
        let crypt = Crypt::new(test_identity());
        let x = test_base();
        let n = test_modulus();
        let data = puzzle(&x, &n);

        for level in [
            0,
            1,
            2,
            10,
            SQUARINGS_PER_SLICE - 1,
            SQUARINGS_PER_SLICE,
            SQUARINGS_PER_SLICE + 1,
            2 * SQUARINGS_PER_SLICE + 7,
        ] {
            let exp = BigUint::from(1u8) << (level as usize);
            let want = to_bytes_64(&x.modpow(&exp, &n));
            let got = crypt
                .solve_rsa_challenge(&data, 0, level, None)
                .await
                .expect("valid puzzle solves");
            assert_eq!(got, want, "level {level}");
        }
    }

    #[tokio::test]
    async fn solve_rsa_challenge_reads_numbers_at_offset() {
        let crypt = Crypt::new(test_identity());
        let x = BigUint::from(3u32);
        let n = BigUint::from(1_000_003u32);
        let mut data = vec![9u8, 9, 9];
        data.extend_from_slice(&puzzle(&x, &n));

        let got = crypt
            .solve_rsa_challenge(&data, 3, 3, None)
            .await
            .expect("offset puzzle solves");
        let want = to_bytes_64(&x.modpow(&BigUint::from(8u32), &n));
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn solve_rsa_challenge_refuses_short_data_and_zero_modulus() {
        let crypt = Crypt::new(test_identity());
        let x = test_base();
        let zero_mod = puzzle(&x, &BigUint::ZERO);

        assert!(matches!(
            crypt.solve_rsa_challenge(&zero_mod, 0, 1, None).await,
            Err(Error::Handshake(_))
        ));
        assert!(matches!(
            crypt
                .solve_rsa_challenge(&zero_mod[..127], 0, 1, None)
                .await,
            Err(Error::Handshake(_))
        ));
        assert!(matches!(
            crypt
                .solve_rsa_challenge(&zero_mod, usize::MAX, 1, None)
                .await,
            Err(Error::Handshake(_))
        ));
    }

    #[tokio::test]
    async fn solve_rsa_challenge_enforces_cap_and_accepts_cap_itself() {
        const { assert!(MAX_RSA_CHALLENGE_LEVEL >= 1_000_000) };

        let crypt = Crypt::new(test_identity());
        let data = puzzle(&test_base(), &test_modulus());

        let err = crypt
            .solve_rsa_challenge(&data, 0, MAX_RSA_CHALLENGE_LEVEL + 1, None)
            .await
            .expect_err("over-cap level must fail");
        assert!(matches!(
            err,
            Error::PuzzleTooHard(PuzzleTooHardError {
                level,
                max_level: MAX_RSA_CHALLENGE_LEVEL,
            }) if level == MAX_RSA_CHALLENGE_LEVEL + 1
        ));

        let max_err = crypt
            .solve_rsa_challenge(&data, 0, u32::MAX, None)
            .await
            .expect_err("u32::MAX level must fail");
        assert!(matches!(max_err, Error::PuzzleTooHard(_)));

        // Cap itself is accepted as a valid puzzle; an already-aborted signal
        // proves it passed the cap check and hit the cancellation check instead.
        let signal = AbortSignal::new();
        signal.abort_with_reason("cancelled");
        let abort_err = crypt
            .solve_rsa_challenge(&data, 0, MAX_RSA_CHALLENGE_LEVEL, Some(&signal))
            .await
            .expect_err("aborted cap-level solve must fail with abort reason");
        assert!(matches!(abort_err, Error::Teamspeak(ref msg) if msg == "cancelled"));
    }

    #[tokio::test]
    async fn solve_rsa_challenge_rejects_immediately_when_already_aborted() {
        let crypt = Crypt::new(test_identity());
        let data = puzzle(&test_base(), &test_modulus());
        let signal = AbortSignal::new();
        signal.abort_with_reason("gone");

        for level in [0, 10] {
            let err = crypt
                .solve_rsa_challenge(&data, 0, level, Some(&signal))
                .await
                .expect_err("already-aborted solve must fail");
            assert!(
                matches!(err, Error::Teamspeak(ref msg) if msg == "gone"),
                "level {level}: unexpected error {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn solve_rsa_challenge_stops_midway_within_a_slice() {
        let crypt = Crypt::new(test_identity());
        let data = puzzle(&test_base(), &test_modulus());
        let signal = AbortSignal::new();
        let signal_solve = signal.clone();

        let solving = tokio::spawn(async move {
            crypt
                .solve_rsa_challenge(&data, 0, MAX_RSA_CHALLENGE_LEVEL, Some(&signal_solve))
                .await
        });

        // Let two slices yield back to the executor, then cancel.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        let cancelled_at = Instant::now();
        signal.abort_with_reason("caller gave up");

        let err = solving
            .await
            .expect("solver task joins")
            .expect_err("mid-solve abort must fail");
        let stop_elapsed = cancelled_at.elapsed();
        assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "caller gave up"));
        // Stopping checks the signal right after the current slice yields, never solving all 4M squarings.
        assert!(
            stop_elapsed < Duration::from_secs(5),
            "mid-solve abort took too long: {stop_elapsed:?}"
        );
    }

    #[tokio::test]
    async fn solve_rsa_challenge_yields_between_slices() {
        let crypt = Crypt::new(test_identity());
        let data = puzzle(&test_base(), &test_modulus());
        let running = Arc::new(AtomicBool::new(true));
        let ticks = Arc::new(AtomicUsize::new(0));
        let running_tick = Arc::clone(&running);
        let ticks_tick = Arc::clone(&ticks);

        let ticker = tokio::spawn(async move {
            let mut last = Instant::now();
            let mut longest = Duration::ZERO;
            while running_tick.load(Ordering::Relaxed) {
                let now = Instant::now();
                let gap = now.saturating_duration_since(last);
                if gap > longest {
                    longest = gap;
                }
                last = now;
                ticks_tick.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
            longest
        });

        let started = Instant::now();
        // 4 full slices -> 3 explicit yields between slices.
        crypt
            .solve_rsa_challenge(&data, 0, 4 * SQUARINGS_PER_SLICE, None)
            .await
            .expect("multi-slice solve succeeds");
        let took = started.elapsed();
        running.store(false, Ordering::Relaxed);
        let longest = ticker.await.expect("ticker joins");

        // On tokio's single-threaded test runtime, the sibling task can only advance
        // when solve_rsa_challenge yields between slices.
        assert!(
            ticks.load(Ordering::Relaxed) >= 3,
            "expected at least 3 ticks across 4 slices, got {}",
            ticks.load(Ordering::Relaxed)
        );
        assert!(
            took > longest * 2,
            "expected total duration ({took:?}) to exceed 2x longest slice pause ({longest:?})"
        );
    }
}
