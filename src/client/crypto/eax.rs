use aes::Aes128;
use cipher::{BlockEncrypt, KeyInit, StreamCipher};
use ctr::Ctr128BE;

use cipher::KeyIvInit;

use crate::Error;

const BLOCK_SIZE: usize = 16;
const TAG_SIZE: usize = 8;
const RB: [u8; BLOCK_SIZE] = {
    let mut r = [0u8; BLOCK_SIZE];
    r[BLOCK_SIZE - 1] = 0x87;
    r
};

fn xor_block(a: &[u8; BLOCK_SIZE], b: &[u8; BLOCK_SIZE]) -> [u8; BLOCK_SIZE] {
    let mut out = [0u8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn shift_left_1(b: &[u8; BLOCK_SIZE]) -> [u8; BLOCK_SIZE] {
    let mut out = [0u8; BLOCK_SIZE];
    let mut carry = 0u8;
    for i in (0..BLOCK_SIZE).rev() {
        let shifted = (b[i] << 1) | carry;
        carry = b[i] >> 7;
        out[i] = shifted;
    }
    out
}

#[allow(non_snake_case)]
fn generate_subkeys(key: &[u8; BLOCK_SIZE]) -> ([u8; BLOCK_SIZE], [u8; BLOCK_SIZE]) {
    let cipher = Aes128::new(key.into());
    let zero = [0u8; BLOCK_SIZE];
    let mut L = zero;
    cipher.encrypt_block((&mut L).into());

    let K1 = {
        let mut k = shift_left_1(&L);
        if L[0] & 0x80 != 0 {
            k = xor_block(&k, &RB);
        }
        k
    };

    let K2 = {
        let mut k = shift_left_1(&K1);
        if K1[0] & 0x80 != 0 {
            k = xor_block(&k, &RB);
        }
        k
    };

    (K1, K2)
}

fn aes_ctr(key: &[u8; BLOCK_SIZE], iv: &[u8; BLOCK_SIZE], data: &[u8]) -> Vec<u8> {
    let mut cipher = Ctr128BE::<Aes128>::new(key.into(), iv.into());
    let mut result = data.to_vec();
    cipher.apply_keystream(&mut result);
    result
}

fn aes_cmac_block(key: &[u8; BLOCK_SIZE], message: &[u8]) -> [u8; BLOCK_SIZE] {
    #[allow(non_snake_case)]
    let (K1, K2) = generate_subkeys(key);
    let cipher = Aes128::new(key.into());

    let n = std::cmp::max(1, (message.len() + BLOCK_SIZE - 1) / BLOCK_SIZE);
    let last_block_complete = !message.is_empty() && message.len() % BLOCK_SIZE == 0;

    #[allow(non_snake_case)]
    let mut X = [0u8; BLOCK_SIZE];

    for block in message
        .as_chunks::<BLOCK_SIZE>()
        .0
        .iter()
        .take(n.saturating_sub(1))
    {
        X = xor_block(&X, block);
        cipher.encrypt_block((&mut X).into());
    }

    let mut last_block = [0u8; BLOCK_SIZE];
    let last_start = (n - 1) * BLOCK_SIZE;
    let last_slice = &message[last_start..];
    last_block[..last_slice.len()].copy_from_slice(last_slice);

    let mn = if last_block_complete {
        xor_block(&last_block, &K1)
    } else {
        if last_slice.len() < BLOCK_SIZE {
            last_block[last_slice.len()] = 0x80;
        }
        xor_block(&last_block, &K2)
    };

    X = xor_block(&X, &mn);
    cipher.encrypt_block((&mut X).into());

    X
}

#[cfg(test)]
pub fn aes_cmac(key: &[u8], message: &[u8]) -> Result<Vec<u8>, Error> {
    let key_arr: [u8; BLOCK_SIZE] = key
        .try_into()
        .map_err(|_| Error::Teamspeak("aes_cmac requires a 16-byte AES-128 key".into()))?;
    Ok(aes_cmac_block(&key_arr, message).to_vec())
}

fn cmac_with_tag(key: &[u8; BLOCK_SIZE], tag_byte: u8, data: &[u8]) -> [u8; BLOCK_SIZE] {
    let mut input = vec![0u8; BLOCK_SIZE + data.len()];
    input[BLOCK_SIZE - 1] = tag_byte;
    input[BLOCK_SIZE..].copy_from_slice(data);
    aes_cmac_block(key, &input)
}

/// AES-EAX AEAD (64-bit tag, AES-128).
pub struct EAX {
    key: [u8; BLOCK_SIZE],
}

impl EAX {
    pub fn new(key: &[u8]) -> Result<Self, Error> {
        if key.len() != BLOCK_SIZE {
            return Err(Error::Teamspeak("EAX requires a 16-byte key".into()));
        }
        let mut k = [0u8; BLOCK_SIZE];
        k.copy_from_slice(key);
        Ok(Self { key: k })
    }

    pub fn encrypt(&self, nonce: &[u8], header: &[u8], plaintext: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let n_star = cmac_with_tag(&self.key, 0, nonce);
        let h_star = cmac_with_tag(&self.key, 1, header);

        let ciphertext = aes_ctr(&self.key, &n_star, plaintext);

        let c_star = cmac_with_tag(&self.key, 2, &ciphertext);

        let tag: Vec<u8> = n_star
            .iter()
            .zip(h_star.iter())
            .zip(c_star.iter())
            .take(TAG_SIZE)
            .map(|((a, b), c)| a ^ b ^ c)
            .collect();

        (ciphertext, tag)
    }

    pub fn decrypt(
        &self,
        nonce: &[u8],
        header: &[u8],
        ciphertext: &[u8],
        tag: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if tag.len() < TAG_SIZE {
            return Err(Error::Teamspeak(format!(
                "EAX tag must be at least {TAG_SIZE} bytes, got {}",
                tag.len()
            )));
        }

        let n_star = cmac_with_tag(&self.key, 0, nonce);
        let h_star = cmac_with_tag(&self.key, 1, header);
        let c_star = cmac_with_tag(&self.key, 2, ciphertext);

        let expected: Vec<u8> = n_star
            .iter()
            .zip(h_star.iter())
            .zip(c_star.iter())
            .take(TAG_SIZE)
            .map(|((a, b), c)| a ^ b ^ c)
            .collect();

        let mut diff = 0u8;
        for i in 0..TAG_SIZE {
            diff |= tag[i] ^ expected[i];
        }
        if diff != 0 {
            return Err(Error::EaxTagMismatch);
        }

        Ok(aes_ctr(&self.key, &n_star, ciphertext))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_hex(s: &str) -> Vec<u8> {
        let clean: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
        assert_eq!(clean.len() % 2, 0);
        clean
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| {
                let hex_str = std::str::from_utf8(pair).expect("valid ASCII hex");
                u8::from_str_radix(hex_str, 16).expect("valid hex byte")
            })
            .collect()
    }

    #[test]
    fn test_aes_cmac_basic() {
        let key = [0u8; 16];
        let msg = [0u8; 16];
        let mac = aes_cmac(&key, &msg).expect("16-byte key succeeds");
        assert_eq!(mac.len(), 16);
    }

    // RFC 4493, section 4: the four examples, one per padding case.
    #[test]
    fn aes_cmac_matches_rfc_4493_vectors() {
        let key = decode_hex("2b7e1516 28aed2a6 abf71588 09cf4f3c");
        let message = decode_hex(
            "6bc1bee2 2e409f96 e93d7e11 7393172a ae2d8a57 1e03ac9c 9eb76fac 45af8e51 \
             30c81c46 a35ce411 e5fbc119 1a0a52ef f69f2445 df4f9b17 ad2b417b e66c3710",
        );

        let vectors: [(usize, &str); 4] = [
            (0, "bb1d6929 e9593728 7fa37d12 9b756746"),
            (16, "070a16b4 6b4d4144 f79bdd9d d04a287c"),
            (40, "dfa66747 de9ae630 30ca3261 1497c827"),
            (64, "51f0bebf 7e3b9d92 fc497417 79363cfe"),
        ];

        for (length, expected_hex) in vectors {
            let mac = aes_cmac(&key, &message[..length]).expect("valid 16-byte key");
            assert_eq!(
                mac,
                decode_hex(expected_hex),
                "RFC 4493 mismatch for {length}-byte message"
            );
        }

        // Same answer for a key it has seen and a fresh copy of it.
        let first = aes_cmac(&key, &message[..40]).expect("valid key");
        assert_eq!(
            aes_cmac(&key.clone(), &message[..40]).expect("cloned key"),
            first
        );
        assert_eq!(aes_cmac(&key, &message[..40]).expect("repeat key"), first);
    }

    #[test]
    fn aes_cmac_rejects_invalid_key_length_without_panicking() {
        for bad_len in [0usize, 1, 15, 17, 32] {
            let bad_key = vec![0u8; bad_len];
            let err = aes_cmac(&bad_key, b"hello").expect_err("non-16-byte key must fail");
            assert!(matches!(err, Error::Teamspeak(_)));
        }
    }

    #[test]
    fn test_eax_encrypt_decrypt() {
        let key = b"YELLOW SUBMARINE";
        let eax = EAX::new(key).expect("16-byte EAX key");
        let nonce = b"1234567890ab";
        let header = b"header data";
        let plaintext = b"hello world";

        let (ct, tag) = eax.encrypt(nonce, header, plaintext);
        let pt = eax
            .decrypt(nonce, header, &ct, &tag)
            .expect("valid tag decrypts");
        assert_eq!(pt, plaintext);

        // Trailing bytes beyond the 8-byte tag are ignored, matching JS tag.slice(0, 8).
        let mut extended_tag = tag.clone();
        extended_tag.extend_from_slice(&[0xde, 0xad]);
        let pt_ext = eax
            .decrypt(nonce, header, &ct, &extended_tag)
            .expect("extended tag decrypts");
        assert_eq!(pt_ext, plaintext);
    }

    #[test]
    fn test_eax_tag_mismatch() {
        let key = b"YELLOW SUBMARINE";
        let eax = EAX::new(key).expect("16-byte EAX key");
        let (ct, tag) = eax.encrypt(b"nonce12345678", b"hdr", b"data");
        let mut bad_tag = tag;
        bad_tag[0] ^= 0xff;
        let err = eax
            .decrypt(b"nonce12345678", b"hdr", &ct, &bad_tag)
            .expect_err("corrupted tag must fail");
        assert!(matches!(err, Error::EaxTagMismatch));
    }

    #[test]
    fn eax_decrypt_rejects_short_tag_with_distinct_range_error() {
        let key = b"YELLOW SUBMARINE";
        let eax = EAX::new(key).expect("16-byte EAX key");
        let (ct, tag) = eax.encrypt(b"nonce12345678", b"hdr", b"data");

        for short_len in [0usize, 1, 4, 7] {
            let err = eax
                .decrypt(b"nonce12345678", b"hdr", &ct, &tag[..short_len])
                .expect_err("short tag must fail");
            assert!(
                !matches!(err, Error::EaxTagMismatch),
                "short tag (len {short_len}) must not report EaxTagMismatch"
            );
            assert!(
                matches!(err, Error::Teamspeak(_)),
                "short tag (len {short_len}) must return invalid-range Teamspeak error, got {err:?}"
            );
        }
    }
}
