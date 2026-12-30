//! P-256 identity management — mirrors `teamspeak-js/src/client/crypto/identity.ts`.

use std::fmt;

use base64::Engine as _;
use p256::SecretKey;
use sha1::Sha1;
use sha2::{Digest, Sha256, Sha512};

use crate::Error;
use crate::core::errors::InvalidIdentityError;
use crate::core::helpers::parse_i10;
use crate::core::types::AbortSignal;

const P256_SCALAR_SIZE: usize = 32;
const P256_UNCOMPRESSED_KEY_SIZE: usize = 65;

/// Highest possible identity security level (SHA-1 digest width in bits = 160),
/// matching `teamspeak-js` `MAX_SECURITY_LEVEL`.
pub const MAX_SECURITY_LEVEL: u32 = 160;

/// Hash algorithm a server uses for `client_unique_identifier`.
///
/// TeamSpeak 3 hashes the canonical public key with SHA-1 (20 bytes);
/// TeamSpeak 6 hashes it with SHA-256 (32 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum UidAlgorithm {
    #[default]
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "sha1")
    )]
    Sha1,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "sha256")
    )]
    Sha256,
}

impl UidAlgorithm {
    /// Compatibility alias matching JS `UIDAlgorithm.SHA1`.
    #[allow(non_upper_case_globals)]
    pub const SHA1: Self = Self::Sha1;
    /// Compatibility alias matching JS `UIDAlgorithm.SHA256`.
    #[allow(non_upper_case_globals)]
    pub const SHA256: Self = Self::Sha256;

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "sha1" => Some(Self::Sha1),
            "sha256" => Some(Self::Sha256),
            _ => None,
        }
    }
}

impl fmt::Display for UidAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Pick the UID hash algorithm from a `virtualserver_version` string (e.g. `"6.0.0-beta13.1"`).
pub fn uid_algorithm_for_version(version: &str) -> UidAlgorithm {
    if parse_i10(version) >= 6 {
        UidAlgorithm::Sha256
    } else {
        UidAlgorithm::Sha1
    }
}

/// A TeamSpeak client identity backed by a validated P-256 private key and an unsigned 64-bit offset.
///
/// Immutable: raising the security level via [`Identity::upgrade_to_level`] returns a new identity.
/// Matches `teamspeak-js`'s secrecy contract: `Display`, `Debug`, and `to_string()` redact the
/// private key; [`Identity::export`] is the sole serializer that includes the private key.
pub struct Identity {
    private_key: [u8; P256_SCALAR_SIZE],
    offset: u64,
    cached: std::sync::OnceLock<IdentityCache>,
}

impl Clone for Identity {
    fn clone(&self) -> Self {
        Self {
            private_key: self.private_key,
            offset: self.offset,
            cached: self
                .cached
                .get()
                .cloned()
                .map(std::sync::OnceLock::from)
                .unwrap_or_default(),
        }
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "identity {} (private key redacted)",
            self.uid(UidAlgorithm::Sha1)
        )
    }
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Identity <{self}>")
    }
}

#[derive(Clone)]
struct IdentityCache {
    public_key_base64: String,
    public_key_bytes: [u8; P256_UNCOMPRESSED_KEY_SIZE],
}

fn check_security_level(target_level: u32) -> Result<(), Error> {
    if target_level > MAX_SECURITY_LEVEL {
        return Err(Error::Teamspeak(format!(
            "a security level is an integer from 0 to {MAX_SECURITY_LEVEL}, not {target_level}"
        )));
    }
    Ok(())
}

fn level_at(public_key: &str, offset: u64) -> u32 {
    let mut hasher = Sha1::new();
    hasher.update(public_key.as_bytes());
    hasher.update(offset.to_string().as_bytes());
    count_leading_zeros(&hasher.finalize())
}

impl Identity {
    fn new(private_key: [u8; P256_SCALAR_SIZE], offset: u64) -> Self {
        Self {
            private_key,
            offset,
            cached: std::sync::OnceLock::new(),
        }
    }

    pub(crate) fn private_key_bytes(&self) -> &[u8; P256_SCALAR_SIZE] {
        &self.private_key
    }

    fn compute_cache(&self) -> &IdentityCache {
        self.cached.get_or_init(|| {
            let pub_bytes = derive_p256_public_key(&self.private_key);
            let x = &pub_bytes[1..33];
            let y = &pub_bytes[33..65];
            let b64 = ts_public_key_to_base64(x, y);
            IdentityCache {
                public_key_base64: b64,
                public_key_bytes: pub_bytes,
            }
        })
    }

    /// Return the identity's offset counter.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Return the public key in TeamSpeak's canonical base64 DER encoding (JS `publicKey()`).
    pub fn public_key(&self) -> &str {
        &self.compute_cache().public_key_base64
    }

    pub(crate) fn public_key_bytes(&self) -> &[u8; P256_UNCOMPRESSED_KEY_SIZE] {
        &self.compute_cache().public_key_bytes
    }

    /// Compute this identity's `client_unique_identifier` using `algorithm`
    /// (`UidAlgorithm::Sha1` for TS3, `UidAlgorithm::Sha256` for TS6).
    pub fn uid(&self, algorithm: UidAlgorithm) -> String {
        uid_from_public_key(self.public_key(), algorithm)
    }

    /// Export this identity in `base64(private_key):offset` form for storage.
    ///
    /// Mirrors `teamspeak-js` `Identity.export()`. Store securely; never log.
    pub fn export(&self) -> String {
        format!("{}:{}", base64_encode(&self.private_key), self.offset)
    }

    /// Return the security level: trailing zero bits in SHA-1 of the public key and offset.
    pub fn security_level(&self) -> u32 {
        level_at(self.public_key(), self.offset)
    }

    /// Return a new [`Identity`] with the same private key whose security level reaches
    /// `target_level` (0..=160), leaving `self` unchanged (mirrors JS `Identity.upgradeToLevel`).
    pub async fn upgrade_to_level(
        &self,
        target_level: u32,
        signal: Option<&AbortSignal>,
    ) -> Result<Identity, Error> {
        check_security_level(target_level)?;
        let prefix = self.public_key().to_string();
        let mut offset = self.offset;
        loop {
            if let Some(sig) = signal
                && sig.is_aborted()
            {
                return Err(Error::Teamspeak(
                    sig.reason().unwrap_or_else(|| "aborted".to_string()),
                ));
            }
            if level_at(&prefix, offset) >= target_level {
                if offset == self.offset {
                    return Ok(self.clone());
                }
                let mut result = Identity::new(self.private_key, offset);
                result.cached = std::sync::OnceLock::from(IdentityCache {
                    public_key_base64: prefix,
                    public_key_bytes: *self.public_key_bytes(),
                });
                return Ok(result);
            }
            offset = offset.checked_add(1).ok_or_else(|| {
                Error::Teamspeak("identity offset overflow before reaching target level".into())
            })?;
            if offset % 10_000 == 0 {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Parse an exported identity (`base64(d):offset`), validating canonical base64,
/// unsigned 64-bit offset, and P-256 curve scalar membership immediately.
pub fn identity_from_string(s: &str) -> Result<Identity, Error> {
    let colon_idx = s.rfind(':').ok_or_else(Error::invalid_identity)?;
    let d_base64 = &s[..colon_idx];
    let offset_str = &s[colon_idx + 1..];

    if offset_str.is_empty() || !offset_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(InvalidIdentityError("invalid identity offset".to_string()).into());
    }
    let offset: u64 = offset_str
        .parse()
        .map_err(|_| InvalidIdentityError("invalid identity offset".to_string()))?;

    let d_bytes = base64_decode(d_base64).ok_or_else(|| {
        InvalidIdentityError("the private key is not canonical base64".to_string())
    })?;
    if d_bytes.is_empty() || base64_encode(&d_bytes) != d_base64 {
        return Err(
            InvalidIdentityError("the private key is not canonical base64".to_string()).into(),
        );
    }
    if d_bytes.len() > P256_SCALAR_SIZE {
        return Err(InvalidIdentityError("private key scalar too large".to_string()).into());
    }

    let mut padded = [0u8; P256_SCALAR_SIZE];
    padded[P256_SCALAR_SIZE - d_bytes.len()..].copy_from_slice(&d_bytes);

    // Validate immediately that the scalar lies in [1, n - 1] on P-256 so no later call can panic.
    SecretKey::from_slice(&padded)
        .map_err(|_| InvalidIdentityError("invalid private key".to_string()))?;

    Ok(Identity::new(padded, offset))
}

/// Generate a new identity at `target_level` (0..=160) asynchronously, yielding periodically
/// and honoring `signal`, mirroring `teamspeak-js` `generateIdentity`.
pub async fn generate_identity(
    target_level: u32,
    signal: Option<&AbortSignal>,
) -> Result<Identity, Error> {
    check_security_level(target_level)?;
    let id = Identity::new(generate_p256_private_key(), 0);
    id.upgrade_to_level(target_level, signal).await
}

/// Generate a new identity synchronously at `target_level` (0..=160), mirroring
/// `teamspeak-js` `generateIdentitySync`.
pub fn generate_identity_sync(target_level: u32) -> Result<Identity, Error> {
    check_security_level(target_level)?;
    let private_key = generate_p256_private_key();
    let id = Identity::new(private_key, 0);
    let prefix = id.public_key().to_string();

    let mut offset = 0u64;
    loop {
        if level_at(&prefix, offset) >= target_level {
            let mut result = Identity::new(private_key, offset);
            result.cached = std::sync::OnceLock::from(IdentityCache {
                public_key_base64: prefix,
                public_key_bytes: *id.public_key_bytes(),
            });
            return Ok(result);
        }
        offset = offset.checked_add(1).ok_or_else(|| {
            Error::Teamspeak("identity offset overflow before reaching target level".into())
        })?;
    }
}

/// Compute a client UID from a canonical public key using the given [`UidAlgorithm`].
pub fn uid_from_public_key(public_key: &str, algorithm: UidAlgorithm) -> String {
    match algorithm {
        UidAlgorithm::Sha1 => base64_encode(&Sha1::digest(public_key.as_bytes())),
        UidAlgorithm::Sha256 => base64_encode(&Sha256::digest(public_key.as_bytes())),
    }
}

pub fn hash512(data: &[u8]) -> Vec<u8> {
    Sha512::digest(data).to_vec()
}

/// Import a TeamSpeak canonical or legacy ASN.1 DER public key and verify it lies on P-256.
pub fn import_public_key(data: &[u8]) -> Result<[u8; P256_UNCOMPRESSED_KEY_SIZE], Error> {
    let point = try_parse_ts_canonical(data)
        .or_else(|| try_parse_ts_legacy(data))
        .ok_or_else(|| Error::Teamspeak("invalid public key DER".into()))?;
    p256::PublicKey::from_sec1_bytes(&point)
        .map_err(|_| Error::Teamspeak("public key is not on curve P-256".into()))?;
    Ok(point)
}

// ---- P-256 helpers -----------------------------------------------------------

fn generate_p256_private_key() -> [u8; P256_SCALAR_SIZE] {
    let secret = SecretKey::random(&mut rand::rngs::OsRng);
    secret.to_bytes().into()
}

fn derive_p256_public_key(
    private_key: &[u8; P256_SCALAR_SIZE],
) -> [u8; P256_UNCOMPRESSED_KEY_SIZE] {
    let secret = SecretKey::from_slice(private_key).expect("Identity invariant: valid P-256 key");
    let public_key = secret.public_key();
    let encoded = p256::EncodedPoint::from(public_key);
    let bytes = encoded.as_bytes();
    let mut point = [0u8; P256_UNCOMPRESSED_KEY_SIZE];
    point.copy_from_slice(bytes);
    point
}

// ---- TS3 canonical ASN.1 encoding --------------------------------------------

fn ts_public_key_to_base64(x: &[u8], y: &[u8]) -> String {
    // SEQUENCE { BIT_STRING(0x07,0x00), INTEGER(32), INTEGER(x), INTEGER(y) }
    let mut der = vec![0x30];
    let bit_string = vec![0x03, 0x02, 0x07, 0x00];
    let size_int = encode_integer(&[32]);
    let x_int = encode_integer(x);
    let y_int = encode_integer(y);

    let mut body = Vec::new();
    body.extend_from_slice(&bit_string);
    body.extend_from_slice(&size_int);
    body.extend_from_slice(&x_int);
    body.extend_from_slice(&y_int);
    der.extend_from_slice(&encode_length(body.len()));
    der.extend_from_slice(&body);
    base64_encode(&der)
}

fn encode_length(len: usize) -> Vec<u8> {
    if len < 128 {
        vec![len as u8]
    } else if len < 256 {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, (len & 0xff) as u8]
    }
}

fn encode_integer(value: &[u8]) -> Vec<u8> {
    let mut start = 0;
    while start < value.len().saturating_sub(1) && value[start] == 0 {
        start += 1;
    }
    let trimmed = &value[start..];
    if trimmed.is_empty() {
        return vec![0x02, 0x01, 0x00];
    }
    let has_high_bit = trimmed[0] & 0x80 != 0;
    let content_len = trimmed.len() + if has_high_bit { 1 } else { 0 };
    let mut der = vec![0x02];
    der.extend_from_slice(&encode_length(content_len));
    if has_high_bit {
        der.push(0x00);
    }
    der.extend_from_slice(trimmed);
    der
}

fn try_parse_ts_canonical(data: &[u8]) -> Option<[u8; P256_UNCOMPRESSED_KEY_SIZE]> {
    if data.len() < 10 || data[0] != 0x30 {
        return None;
    }
    let (seq_body, _) = parse_der_sequence(data)?;
    let mut offset = 0;

    let (_bs, consumed) = parse_der_tlv(&seq_body, 0x03, offset)?;
    offset += consumed;

    let (_size_int, consumed) = parse_der_tlv(&seq_body, 0x02, offset)?;
    offset += consumed;

    let (x_val, consumed) = parse_der_tlv(&seq_body, 0x02, offset)?;
    offset += consumed;

    let (y_val, _consumed) = parse_der_tlv(&seq_body, 0x02, offset)?;

    let x = normalize_integer(&x_val, P256_SCALAR_SIZE)?;
    let y = normalize_integer(&y_val, P256_SCALAR_SIZE)?;
    build_uncompressed_point(&x, &y)
}

fn try_parse_ts_legacy(data: &[u8]) -> Option<[u8; P256_UNCOMPRESSED_KEY_SIZE]> {
    if data.len() < 8 || data[0] != 0x30 {
        return None;
    }
    let (seq_body, _) = parse_der_sequence(data)?;
    let mut offset = 0;

    let (x_val, consumed) = parse_der_tlv(&seq_body, 0x02, offset)?;
    offset += consumed;

    let (y_val, _consumed) = parse_der_tlv(&seq_body, 0x02, offset)?;

    let x = normalize_integer(&x_val, P256_SCALAR_SIZE)?;
    let y = normalize_integer(&y_val, P256_SCALAR_SIZE)?;
    build_uncompressed_point(&x, &y)
}

fn parse_der_sequence(data: &[u8]) -> Option<(&[u8], usize)> {
    if data.is_empty() || data[0] != 0x30 {
        return None;
    }
    let (body, consumed) = parse_der_body(&data[1..])?;
    Some((body, consumed + 1))
}

fn parse_der_tlv(data: &[u8], expected_tag: u8, offset: usize) -> Option<(Vec<u8>, usize)> {
    let remaining = data.get(offset..)?;
    if remaining.is_empty() || remaining[0] != expected_tag {
        return None;
    }
    let (body, body_consumed) = parse_der_body(&remaining[1..])?;
    Some((body.to_vec(), body_consumed + 1))
}

fn parse_der_body(data: &[u8]) -> Option<(&[u8], usize)> {
    if data.is_empty() {
        return None;
    }
    let first = data[0];
    let (len, len_size): (usize, usize) = if first < 0x80 {
        (first as usize, 1)
    } else if first == 0x81 {
        (*data.get(1)? as usize, 2)
    } else if first == 0x82 {
        let hi = *data.get(1)? as usize;
        let lo = *data.get(2)? as usize;
        ((hi << 8) | lo, 3)
    } else {
        return None;
    };
    let body_start = len_size;
    let body_end = body_start + len;
    if body_end > data.len() {
        return None;
    }
    Some((&data[body_start..body_end], body_start + len))
}

fn normalize_integer(int_val: &[u8], size: usize) -> Option<Vec<u8>> {
    let mut start = 0;
    while start < int_val.len().saturating_sub(1) && int_val[start] == 0x00 {
        start += 1;
    }
    let stripped = &int_val[start..];
    if stripped.len() > size {
        return None;
    }
    let mut padded = vec![0u8; size];
    padded[size - stripped.len()..].copy_from_slice(stripped);
    Some(padded)
}

fn build_uncompressed_point(x: &[u8], y: &[u8]) -> Option<[u8; P256_UNCOMPRESSED_KEY_SIZE]> {
    if x.len() != P256_SCALAR_SIZE || y.len() != P256_SCALAR_SIZE {
        return None;
    }
    let mut point = [0u8; P256_UNCOMPRESSED_KEY_SIZE];
    point[0] = 0x04;
    point[1..33].copy_from_slice(x);
    point[33..65].copy_from_slice(y);
    Some(point)
}

// ---- Misc helpers -----------------------------------------------------------

fn count_leading_zeros(data: &[u8]) -> u32 {
    let mut zeros = 0u32;
    for &b in data {
        if b == 0 {
            zeros += 8;
        } else {
            for i in 0..8usize {
                if (b & (1 << i)) == 0 {
                    zeros += 1;
                } else {
                    return zeros;
                }
            }
        }
    }
    zeros
}

fn base64_encode(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(data)
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_identity_sync_produces_valid_identity_at_level_8() {
        let id = generate_identity_sync(8).expect("level 8 identity");
        assert!(id.security_level() >= 8);
        let pub_key = id.public_key();
        assert!(!pub_key.is_empty());
        assert!(base64_decode(pub_key).is_some());
    }

    #[test]
    fn uid_algorithm_for_version_matches_ts3_ts6_and_js_parse_int_rules() {
        assert_eq!(
            uid_algorithm_for_version("3.13.8 [Build: 1779874471]"),
            UidAlgorithm::Sha1
        );
        assert_eq!(
            uid_algorithm_for_version("3.0.11 [Build: 1374563791]"),
            UidAlgorithm::Sha1
        );
        assert_eq!(uid_algorithm_for_version("5.0.0"), UidAlgorithm::Sha1);
        assert_eq!(uid_algorithm_for_version(""), UidAlgorithm::Sha1);
        assert_eq!(uid_algorithm_for_version("unknown"), UidAlgorithm::Sha1);
        assert_eq!(uid_algorithm_for_version("-6.0.0"), UidAlgorithm::Sha1);
        assert_eq!(
            uid_algorithm_for_version("6.0.0-beta13.1 [Build: 1790080330]"),
            UidAlgorithm::Sha256
        );
        assert_eq!(uid_algorithm_for_version("6.1.0"), UidAlgorithm::Sha256);
        assert_eq!(uid_algorithm_for_version("7.0.0"), UidAlgorithm::Sha256);
        assert_eq!(uid_algorithm_for_version("+6.0.0"), UidAlgorithm::Sha256);
        // Values exceeding u32::MAX still parse cleanly like JS Number.parseInt(..., 10).
        assert_eq!(
            uid_algorithm_for_version("4294967296.0.0"),
            UidAlgorithm::Sha256
        );
        assert_eq!(
            uid_algorithm_for_version("9007199254740991.0.0"),
            UidAlgorithm::Sha256
        );
        // JS whitespace: BOM (\u{FEFF}) is trimmed; NEL (\u{0085}) is not.
        assert_eq!(
            uid_algorithm_for_version("\u{FEFF}6.0.0"),
            UidAlgorithm::Sha256
        );
        assert_eq!(
            uid_algorithm_for_version(" \t\u{FEFF}6.0.0"),
            UidAlgorithm::Sha256
        );
        assert_eq!(
            uid_algorithm_for_version("\u{0085}6.0.0"),
            UidAlgorithm::Sha1
        );
    }

    #[test]
    fn identity_redacts_private_key_in_display_and_debug() {
        let id = generate_identity_sync(0).expect("level 0 identity");
        let exported = id.export();
        let secret = exported.split(':').next().expect("exported has secret");

        for printed in [
            id.to_string(),
            format!("{id}"),
            format!("{id:?}"),
            format!("{id:#?}"),
        ] {
            assert!(!printed.contains(secret));
            assert!(printed.contains("redacted"));
        }
    }

    #[test]
    fn parse_identity_round_trips_and_rejects_non_canonical_or_invalid_inputs() {
        let id = generate_identity_sync(8).expect("level 8 identity");
        let exported = id.export();
        let (key, offset) = exported.split_once(':').expect("exported key:offset");

        let parsed = identity_from_string(&exported).expect("valid exported identity");
        assert_eq!(parsed.export(), exported);
        assert_eq!(parsed.public_key(), id.public_key());
        assert_eq!(parsed.offset(), id.offset());

        // High unsigned 64-bit offsets > i64::MAX must parse cleanly.
        let high_offset = format!("{key}:{}", u64::MAX);
        let parsed_high = identity_from_string(&high_offset).expect("u64::MAX offset");
        assert_eq!(parsed_high.offset(), u64::MAX);

        let zero_key = format!("{}:0", base64_encode(&[0u8; 32]));
        let max_key = format!("{}:0", base64_encode(&[0xffu8; 32]));
        let oversized_key = format!("{}:0", base64_encode(&[1u8; 33]));
        let overflow_offset = format!("{key}:{}", 1u128 << 64);
        let unpadded_key = format!("{}:{offset}", &key[..key.len() - 1]);
        let bad_cases = [
            "notvalid".to_string(),
            "no-colon".to_string(),
            "abc:1x".to_string(),
            ":-1".to_string(),
            "AAAA:99999999999999999999999999x".to_string(),
            "AAAA:1".to_string(),
            ":0".to_string(),
            format!(":{offset}"),
            format!("{key}:"),
            format!("{key}:-1"),
            format!("{key}:+1"),
            format!("!!!!{key}:{offset}"),
            format!("{key} :{offset}"),
            format!("{}:0", "x".repeat(10)),
            overflow_offset,
            unpadded_key,
            zero_key,
            max_key,
            oversized_key,
        ];
        for bad in &bad_cases {
            assert!(
                matches!(identity_from_string(bad), Err(Error::InvalidIdentity(_))),
                "expected InvalidIdentity for {bad:?}"
            );
        }
    }

    #[tokio::test]
    async fn generate_identity_is_async_honors_signal_and_rejects_out_of_range() {
        let id = generate_identity(4, None).await.expect("level 4 identity");
        assert!(id.security_level() >= 4);

        let aborted = AbortSignal::new();
        aborted.abort_with_reason("stop");
        let err = generate_identity(60, Some(&aborted))
            .await
            .expect_err("aborted generate_identity must fail");
        assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "stop"));

        let err_level0 = generate_identity(0, Some(&aborted))
            .await
            .expect_err("pre-aborted level 0 must still fail");
        assert!(matches!(err_level0, Error::Teamspeak(ref msg) if msg == "stop"));

        // Refuse security levels above MAX_SECURITY_LEVEL (160) with Err, never panic.
        assert_eq!(MAX_SECURITY_LEVEL, 160);
        let sync_err = generate_identity_sync(MAX_SECURITY_LEVEL + 1)
            .expect_err("sync > MAX_SECURITY_LEVEL must fail");
        assert!(sync_err.to_string().contains("160"));
        assert!(generate_identity_sync(u32::MAX).is_err());

        let async_err = generate_identity(MAX_SECURITY_LEVEL + 1, None)
            .await
            .expect_err("async > MAX_SECURITY_LEVEL must fail");
        assert!(async_err.to_string().contains("160"));
    }

    #[tokio::test]
    async fn upgrade_to_level_is_immutable_and_refuses_unreachable_level() {
        let base = generate_identity_sync(0).expect("level 0 identity");
        assert_eq!(base.offset(), 0);

        let upgraded = base
            .upgrade_to_level(6, None)
            .await
            .expect("upgrade to level 6");
        assert!(upgraded.security_level() >= 6);
        assert_eq!(upgraded.public_key(), base.public_key());
        // Original identity remains untouched.
        assert_eq!(base.offset(), 0);

        // Already meeting the target returns an equivalent identity at the same offset.
        let same = upgraded
            .upgrade_to_level(1, None)
            .await
            .expect("already above level 1");
        assert_eq!(same.offset(), upgraded.offset());
        assert_eq!(same.public_key(), upgraded.public_key());
        assert_eq!(same.export(), upgraded.export());

        let err = base
            .upgrade_to_level(MAX_SECURITY_LEVEL + 1, None)
            .await
            .expect_err("upgrade > MAX_SECURITY_LEVEL must fail");
        assert!(err.to_string().contains("160"));
    }

    #[test]
    fn uid_from_public_key_computes_sha1_and_sha256_base64() {
        let identity = generate_identity_sync(8).expect("level 8 identity");
        let pub_key = identity.public_key();

        let sha1_uid = identity.uid(UidAlgorithm::Sha1);
        let sha256_uid = identity.uid(UidAlgorithm::Sha256);

        assert_eq!(sha1_uid, uid_from_public_key(pub_key, UidAlgorithm::Sha1));
        assert_eq!(
            sha256_uid,
            uid_from_public_key(pub_key, UidAlgorithm::Sha256)
        );
        // 20-byte SHA-1 and 32-byte SHA-256 base64-encode to 28 and 44 characters.
        assert_eq!(sha1_uid.len(), 28);
        assert_eq!(sha256_uid.len(), 44);
        assert_ne!(sha1_uid, sha256_uid);

        let sha1_bytes = base64_decode(&sha1_uid).expect("valid sha1 uid base64");
        let sha256_bytes = base64_decode(&sha256_uid).expect("valid sha256 uid base64");
        assert_eq!(sha1_bytes.len(), 20);
        assert_eq!(sha256_bytes.len(), 32);

        assert!(crate::core::api::avatar_file_name(&sha1_uid).is_ok());
        assert!(crate::core::api::avatar_file_name(&sha256_uid).is_ok());
    }
}
