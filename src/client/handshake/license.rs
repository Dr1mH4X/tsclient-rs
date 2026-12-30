//! License chain parsing & key derivation — mirrors `teamspeak-js/src/handshake/license.ts`

use crate::Error;
use crate::client::crypto::hash512;
use crate::core::errors::HandshakeError;

const LICENSE_ROOT_KEY: [u8; 32] = [
    0xcd, 0x0d, 0xe2, 0xae, 0xd4, 0x63, 0x45, 0x50, 0x9a, 0x7e, 0x3c, 0xfd, 0x8f, 0x68, 0xb3, 0xdc,
    0x75, 0x55, 0xb2, 0x9d, 0xcc, 0xec, 0x73, 0xcd, 0x18, 0x75, 0x0f, 0x99, 0x38, 0x12, 0x40, 0x8a,
];

#[derive(Debug, Clone)]
struct LicenseBlock {
    key: Vec<u8>,
    hash: Vec<u8>,
    _properties: Vec<Vec<u8>>,
    _issuer: String,
    _block_type: u8,
    _server_type: u8,
    #[allow(
        dead_code,
        reason = "parsed for completeness; unread after construction"
    )]
    not_valid_before: u64,
    #[allow(
        dead_code,
        reason = "parsed for completeness; unread after construction"
    )]
    not_valid_after: u64,
}

pub struct LicenseChain {
    blocks: Vec<LicenseBlock>,
}

impl LicenseChain {
    fn new(blocks: Vec<LicenseBlock>) -> Self {
        Self { blocks }
    }

    /// Derive the session key by chaining Ed25519 point arithmetic.
    pub fn derive_key(&self) -> Result<Vec<u8>, Error> {
        let mut round = LICENSE_ROOT_KEY.to_vec();
        for block in &self.blocks {
            round = derive_key_from_block(block, &round)?;
        }
        Ok(round)
    }
}

/// Maximum number of blocks accepted in a license chain (matches `teamspeak-js` `MAX_LICENSE_BLOCKS`).
pub const MAX_LICENSE_BLOCKS: usize = 8;

pub fn parse_licenses(data: &[u8]) -> Result<LicenseChain, Error> {
    if data.is_empty() {
        return Err(Error::Handshake(HandshakeError::new("license too short")));
    }
    if data[0] != 1 {
        return Err(Error::Handshake(HandshakeError::new(
            "unsupported license version",
        )));
    }

    let mut remaining = &data[1..];
    let mut blocks = Vec::new();

    while !remaining.is_empty() {
        if blocks.len() == MAX_LICENSE_BLOCKS {
            return Err(Error::Handshake(HandshakeError::new(format!(
                "license chain longer than {MAX_LICENSE_BLOCKS} blocks"
            ))));
        }
        let (block, consumed) = parse_license_block(remaining)?;
        blocks.push(block);
        remaining = &remaining[consumed..];
    }

    Ok(LicenseChain::new(blocks))
}

fn parse_license_block(data: &[u8]) -> Result<(LicenseBlock, usize), Error> {
    const MIN_BLOCK_LEN: usize = 42;
    const UNIX_OFFSET: u64 = 0x50e22700;
    if data.len() < MIN_BLOCK_LEN {
        return Err(Error::Handshake(HandshakeError::new("license too short")));
    }
    if data[0] != 0 {
        return Err(Error::Handshake(HandshakeError::new(format!(
            "wrong key kind in license: {}",
            data[0]
        ))));
    }

    let block_type = data[33];
    let before_raw = u32::from_be_bytes([data[34], data[35], data[36], data[37]]);
    let after_raw = u32::from_be_bytes([data[38], data[39], data[40], data[41]]);

    if after_raw < before_raw {
        return Err(Error::Handshake(HandshakeError::new(
            "license times are invalid",
        )));
    }

    let key = data[1..33].to_vec();

    let (payload, payload_read) = parse_block_payload(block_type, data, MIN_BLOCK_LEN)?;

    let all_len = MIN_BLOCK_LEN
        .checked_add(payload_read)
        .ok_or_else(|| Error::Handshake(HandshakeError::new("license block length overflow")))?;
    if all_len > data.len() {
        return Err(Error::Handshake(HandshakeError::new(
            "license block longer than the license",
        )));
    }
    let hash_input = &data[1..all_len];
    let hash_full = hash512(hash_input);
    let hash = hash_full[..32].to_vec();

    Ok((
        LicenseBlock {
            key,
            hash,
            _properties: payload.0,
            _issuer: payload.1,
            _block_type: block_type,
            _server_type: payload.2,
            not_valid_before: u64::from(before_raw) + UNIX_OFFSET,
            not_valid_after: u64::from(after_raw) + UNIX_OFFSET,
        },
        all_len,
    ))
}

struct BlockPayload(Vec<Vec<u8>>, String, u8);

fn parse_block_payload(
    block_type: u8,
    data: &[u8],
    min_block_len: usize,
) -> Result<(BlockPayload, usize), Error> {
    match block_type {
        0 => {
            // Intermediate: 42-byte base + 4 reserved bytes + null-terminated issuer (>= 1 byte).
            if data.len() < 47 {
                return Err(Error::Handshake(HandshakeError::new("license too short")));
            }
            let (issuer, read) = read_null_string(&data[46..])?;
            Ok((BlockPayload(vec![], issuer, 0), 5 + read))
        }
        2 => {
            // Server: 42-byte base + 1-byte server_type + 4 bytes + null-terminated issuer (>= 1 byte).
            if data.len() < 48 {
                return Err(Error::Handshake(HandshakeError::new("license too short")));
            }
            let server_type = data[42];
            let (issuer, read) = read_null_string(&data[47..])?;
            Ok((BlockPayload(vec![], issuer, server_type), 6 + read))
        }
        8 => {
            // TS5Server: 42-byte base + 1-byte server_type + 1-byte prop_count + properties.
            if data.len() < 44 {
                return Err(Error::Handshake(HandshakeError::new("license too short")));
            }
            let server_type = data[42];
            let prop_count = data[43];
            let mut pos = 44usize;
            let mut properties = Vec::with_capacity(prop_count as usize);
            for _ in 0..prop_count {
                if pos >= data.len() {
                    return Err(Error::Handshake(HandshakeError::new("license too short")));
                }
                let prop_len = data[pos] as usize;
                pos += 1;
                if data.len() - pos < prop_len {
                    return Err(Error::Handshake(HandshakeError::new("license too short")));
                }
                properties.push(data[pos..pos + prop_len].to_vec());
                pos += prop_len;
            }
            Ok((
                BlockPayload(properties, String::new(), server_type),
                pos - min_block_len,
            ))
        }
        32 => {
            // Ephemeral
            Ok((BlockPayload(vec![], String::new(), 0), 0))
        }
        _ => Err(Error::Handshake(HandshakeError::new(format!(
            "invalid license block type: {block_type}"
        )))),
    }
}

fn read_null_string(data: &[u8]) -> Result<(String, usize), Error> {
    for (i, &byte) in data.iter().enumerate() {
        if byte == 0 {
            let s = String::from_utf8_lossy(&data[..i]).to_string();
            return Ok((s, i));
        }
    }
    Err(Error::Handshake(HandshakeError::new(
        "non-null-terminated issuer string",
    )))
}

fn derive_key_from_block(block: &LicenseBlock, parent: &[u8]) -> Result<Vec<u8>, Error> {
    use curve25519_dalek::edwards::CompressedEdwardsY;

    let hash = &block.hash;
    let block_key = &block.key;
    if hash.len() < 32 {
        return Err(Error::Handshake(HandshakeError::new(
            "invalid license block hash length",
        )));
    }
    let mut scalar_bytes = [0u8; 32];
    scalar_bytes.copy_from_slice(&hash[..32]);
    crate::client::crypto::primitives::clamp_scalar(&mut scalar_bytes);
    let raw_scalar = num_bigint::BigUint::from_bytes_le(&scalar_bytes);

    #[allow(deprecated)]
    let n = curve25519_dalek::constants::BASEPOINT_ORDER;
    let n_biguint = num_bigint::BigUint::from_bytes_le(&n.to_bytes());

    let pub_bytes: [u8; 32] = block_key
        .as_slice()
        .try_into()
        .map_err(|_| Error::Handshake(HandshakeError::new("invalid license block key length")))?;
    let pub_point = CompressedEdwardsY(pub_bytes).decompress().ok_or_else(|| {
        Error::Handshake(HandshakeError::new("invalid edwards point in block_key"))
    })?;
    let neg_pub = -pub_point;

    let res1 =
        crate::client::crypto::primitives::scalar_mult_full(&neg_pub, &raw_scalar, &n_biguint);

    let par_bytes: [u8; 32] = parent
        .try_into()
        .map_err(|_| Error::Handshake(HandshakeError::new("invalid license parent key length")))?;
    let par_point = CompressedEdwardsY(par_bytes)
        .decompress()
        .ok_or_else(|| Error::Handshake(HandshakeError::new("invalid edwards point in parent")))?;
    let neg_par = -par_point;

    let result = res1 + neg_par;
    let mut raw = result.compress().to_bytes();
    raw[31] ^= 0x80;
    Ok(raw.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::crypto::{Crypt, generate_identity_sync, primitives};
    use crate::client::handshake::crypto_init2;
    use curve25519_dalek::edwards::CompressedEdwardsY;

    fn valid_basepoint() -> [u8; 32] {
        curve25519_dalek::constants::ED25519_BASEPOINT_POINT
            .compress()
            .to_bytes()
    }

    fn invalid_compressed_point() -> [u8; 32] {
        for b in 0..=255u8 {
            let mut pt = [0u8; 32];
            pt[0] = b;
            if CompressedEdwardsY(pt).decompress().is_none() {
                return pt;
            }
        }
        unreachable!("invalid Ed25519 compressed point exists")
    }

    fn make_block_raw(
        block_type: u8,
        key: [u8; 32],
        before: u32,
        after: u32,
        tail: &[u8],
    ) -> Vec<u8> {
        let mut block = Vec::with_capacity(42 + tail.len());
        block.push(0); // key kind
        block.extend_from_slice(&key);
        block.push(block_type);
        block.extend_from_slice(&before.to_be_bytes());
        block.extend_from_slice(&after.to_be_bytes());
        block.extend_from_slice(tail);
        block
    }

    fn wrap_chain(blocks: &[&[u8]]) -> Vec<u8> {
        let mut out = vec![1u8];
        for b in blocks {
            out.extend_from_slice(b);
        }
        out
    }

    #[test]
    fn rejects_empty_bad_header_bad_times_and_avoids_timestamp_overflow() {
        assert!(matches!(parse_licenses(&[]), Err(Error::Handshake(_))));
        assert!(matches!(parse_licenses(&[2, 0]), Err(Error::Handshake(_))));

        for len in 1..42 {
            let mut data = vec![1u8];
            data.extend(std::iter::repeat_n(0u8, len));
            assert!(matches!(parse_licenses(&data), Err(Error::Handshake(_))));
        }

        // Wrong key kind
        let mut bad_kind = make_block_raw(32, valid_basepoint(), 1, 2, &[]);
        bad_kind[0] = 1;
        assert!(matches!(
            parse_licenses(&wrap_chain(&[&bad_kind])),
            Err(Error::Handshake(_))
        ));

        // Inverted timestamps (after < before)
        let bad_times = make_block_raw(32, valid_basepoint(), 100, 99, &[]);
        assert!(matches!(
            parse_licenses(&wrap_chain(&[&bad_times])),
            Err(Error::Handshake(_))
        ));

        // Unknown block type
        let bad_type = make_block_raw(7, valid_basepoint(), 1, 2, &[]);
        assert!(matches!(
            parse_licenses(&wrap_chain(&[&bad_type])),
            Err(Error::Handshake(_))
        ));

        // Max u32 timestamps must not overflow in debug builds.
        let max_times = make_block_raw(32, valid_basepoint(), u32::MAX, u32::MAX, &[]);
        let parsed = parse_licenses(&wrap_chain(&[&max_times])).expect("valid max-timestamp chain");
        assert_eq!(parsed.derive_key().unwrap().len(), 32);
    }

    #[test]
    fn rejects_truncated_license_blocks_across_42_to_47_boundaries() {
        let key = valid_basepoint();

        // block_type == 0 (Intermediate): lengths 42..=46 are truncated, and 47 without NUL fails.
        for total_block_len in 42..=46 {
            let tail_len = total_block_len - 42;
            let tail = vec![0x41u8; tail_len];
            let block = make_block_raw(0, key, 10, 20, &tail);
            assert_eq!(block.len(), total_block_len);
            assert!(
                matches!(
                    parse_licenses(&wrap_chain(&[&block])),
                    Err(Error::Handshake(_))
                ),
                "block_type 0 with len {total_block_len} must return HandshakeError"
            );
        }
        let no_nul_type0 = make_block_raw(0, key, 10, 20, &[1, 2, 3, 4, b'A']);
        assert_eq!(no_nul_type0.len(), 47);
        assert!(matches!(
            parse_licenses(&wrap_chain(&[&no_nul_type0])),
            Err(Error::Handshake(_))
        ));

        // block_type == 2 (Server): lengths 42..=47 are truncated, and 48 without NUL fails.
        for total_block_len in 42..=47 {
            let tail_len = total_block_len - 42;
            let tail = vec![0x42u8; tail_len];
            let block = make_block_raw(2, key, 10, 20, &tail);
            assert_eq!(block.len(), total_block_len);
            assert!(
                matches!(
                    parse_licenses(&wrap_chain(&[&block])),
                    Err(Error::Handshake(_))
                ),
                "block_type 2 with len {total_block_len} must return HandshakeError"
            );
        }
        let no_nul_type2 = make_block_raw(2, key, 10, 20, &[1, 2, 3, 4, 5, b'B']);
        assert_eq!(no_nul_type2.len(), 48);
        assert!(matches!(
            parse_licenses(&wrap_chain(&[&no_nul_type2])),
            Err(Error::Handshake(_))
        ));

        // block_type == 8 (TS5Server): lengths 42, 43 (missing prop_count), and truncated properties.
        for tail in [
            vec![],              // len 42
            vec![1],             // len 43 (cut off before prop_count)
            vec![1, 1],          // len 44 (declares 1 prop, missing prop_len)
            vec![1, 1, 5],       // len 45 (declares 5-byte prop, 0 bytes follow)
            vec![1, 1, 5, 0xaa], // len 46 (declares 5-byte prop, 1 byte follows)
        ] {
            let block = make_block_raw(8, key, 10, 20, &tail);
            assert!(
                matches!(
                    parse_licenses(&wrap_chain(&[&block])),
                    Err(Error::Handshake(_))
                ),
                "block_type 8 with len {} must return HandshakeError",
                block.len()
            );
        }
    }

    #[test]
    fn rejects_invalid_compressed_edwards_points_without_panic() {
        let bad_point = invalid_compressed_point();
        let valid_point = valid_basepoint();

        // Invalid point in block_key (Ephemeral block)
        let bad_block = make_block_raw(32, bad_point, 1, 2, &[]);
        let chain = parse_licenses(&wrap_chain(&[&bad_block])).expect("structurally valid");
        assert!(matches!(chain.derive_key(), Err(Error::Handshake(_))));

        // Invalid point in intermediate block_key followed by valid ephemeral block
        let bad_intermediate = make_block_raw(0, bad_point, 1, 2, &[0, 0, 0, 0, b'T', b'S', 0]);
        let good_ephemeral = make_block_raw(32, valid_point, 1, 2, &[]);
        let mixed_chain =
            parse_licenses(&wrap_chain(&[&bad_intermediate, &good_ephemeral])).unwrap();
        assert!(matches!(mixed_chain.derive_key(), Err(Error::Handshake(_))));

        // Invalid point in parent or wrong key/parent slice lengths in derive_key_from_block
        let valid_chain = parse_licenses(&wrap_chain(&[&good_ephemeral])).unwrap();
        assert!(matches!(
            derive_key_from_block(&valid_chain.blocks[0], &bad_point),
            Err(Error::Handshake(_))
        ));
        assert!(matches!(
            derive_key_from_block(&valid_chain.blocks[0], &[0u8; 31]),
            Err(Error::Handshake(_))
        ));
    }

    #[test]
    fn valid_chain_derives_key_and_crypto_init2_handles_malformed_licenses_safely() {
        use base64::Engine;
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);

        let key = valid_basepoint();
        let b0 = make_block_raw(0, key, 1, 2, &[0, 0, 0, 0, b'R', b'o', b'o', b't', 0]);
        let b2 = make_block_raw(2, key, 1, 2, &[1, 0, 0, 0, 0, b'S', b'r', b'v', 0]);
        let b8 = make_block_raw(8, key, 1, 2, &[2, 2, 2, 0xaa, 0xbb, 1, 0xcc]);
        let b32 = make_block_raw(32, key, 1, 2, &[]);
        let valid_bytes = wrap_chain(&[&b0, &b2, &b8, &b32]);
        let chain = parse_licenses(&valid_bytes).expect("valid multi-block chain");
        assert_eq!(chain.derive_key().unwrap().len(), 32);

        // Signed malformed licenses through full crypto_init2 must return HandshakeError, never panic.
        let server_id = generate_identity_sync(0).expect("level 0 identity");
        let mut client_crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));
        client_crypt.new_alpha();
        let (_ephem_pub, ephem_priv) = primitives::generate_temporary_key();
        let omega = server_id.public_key();
        let beta = b64(&[2u8; 54]);

        let truncated = wrap_chain(&[&make_block_raw(0, key, 1, 2, &[0, 0])]);
        let bad_edwards = wrap_chain(&[&make_block_raw(32, invalid_compressed_point(), 1, 2, &[])]);

        for malformed in [truncated, bad_edwards] {
            let sig = primitives::sign(server_id.private_key_bytes(), &malformed)
                .expect("sign malformed license");
            let err = crypto_init2(
                &mut client_crypt,
                &b64(&malformed),
                omega,
                &b64(&sig),
                &beta,
                &ephem_priv,
            )
            .expect_err("malformed license must fail");
            assert!(matches!(err, Error::Handshake(_)));
            assert!(
                err.to_string().contains("the server's license is invalid"),
                "expected license validation failure, got: {err}"
            );
            assert!(!client_crypt.crypto_init_complete());
        }
    }

    #[test]
    fn enforces_max_license_blocks_limit() {
        let key = valid_basepoint();
        let eph = make_block_raw(32, key, 1, 2, &[]);
        let eight: Vec<&[u8]> = vec![eph.as_slice(); MAX_LICENSE_BLOCKS];
        assert!(parse_licenses(&wrap_chain(&eight)).is_ok());

        let nine: Vec<&[u8]> = vec![eph.as_slice(); MAX_LICENSE_BLOCKS + 1];
        let err = parse_licenses(&wrap_chain(&nine)).err().unwrap();
        assert!(matches!(err, Error::Handshake(_)));
        assert!(err.to_string().contains("longer than 8 blocks"));
    }
}
