//! Avatar file naming — mirrors `teamspeak-js/src/core/api/avatars.ts`.
//!
//! Classic TCP avatar transfers live in `crate::file::classic`; TeamSpeak 6 S3
//! avatar transfers live in `crate::file::s3`.

use base64::Engine as _;
use md5::{Digest, Md5};

use crate::Error;
use crate::core::errors::FileTransferError;

/// Lowercase hex MD5 digest helper shared by classic and S3 avatar uploads.
pub(crate) fn md5_hex(data: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

/// Bare avatar file name mapping decoded client UID bytes to `avatar_<a-p>` (no leading `/`),
/// matching `teamspeak-js` `avatarFileName`.
pub fn avatar_file_name(uid: &str) -> Result<String, Error> {
    if uid.is_empty() {
        return Err(Error::FileTransfer(FileTransferError::new(
            "a unique id is base64 text",
        )));
    }
    let eq_count = uid.bytes().rev().take_while(|&b| b == b'=').count();
    let body = &uid[..uid.len() - eq_count];
    if body.is_empty()
        || eq_count > 2
        || !body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
    {
        return Err(Error::FileTransfer(FileTransferError::new(
            "a unique id is base64 text",
        )));
    }
    let bytes = if eq_count == 0 {
        base64::engine::general_purpose::STANDARD_NO_PAD.decode(body)
    } else {
        base64::engine::general_purpose::STANDARD.decode(uid)
    }
    .map_err(|_| Error::FileTransfer(FileTransferError::new("a unique id is base64 text")))?;
    let mut name = String::with_capacity("avatar_".len() + bytes.len() * 2);
    name.push_str("avatar_");
    for byte in bytes {
        name.push((b'a' + (byte >> 4)) as char);
        name.push((b'a' + (byte & 0x0f)) as char);
    }
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avatar_file_names_support_ts3_20_bytes_and_ts6_32_bytes() {
        assert_eq!(
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("TS3 UID"),
            "avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            avatar_file_name("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("TS6 UID"),
            "avatar_bnikkefoophmngcibninpmgfhjflpggjidkghgehgojkbnkjbgljbdeileehbljj"
        );
    }

    #[test]
    fn avatar_md5_matches_rfc_1321_vectors() {
        let vectors = [
            ("", "d41d8cd98f00b204e9800998ecf8427e"),
            ("a", "0cc175b9c0f1b6a831c399e269772661"),
            ("abc", "900150983cd24fb0d6963f7d28e17f72"),
            ("hello", "5d41402abc4b2a76b9719d911017c592"),
            ("message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
            (
                "abcdefghijklmnopqrstuvwxyz",
                "c3fcd3d76192e4007dfb496cca67e13b",
            ),
            (
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
                "d174ab98d277d9f5a5611c2c9f419d9f",
            ),
            (
                "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
                "57edf4a22be3c955ac49da2e2107b67a",
            ),
        ];
        for (input, expected) in vectors {
            assert_eq!(md5_hex(input.as_bytes()), expected);
        }
    }

    #[test]
    fn avatar_file_names_reject_invalid_base64_and_support_arbitrary_valid_base64() {
        for invalid_b64 in [
            "",
            "not base64!",
            "=",
            "==",
            "====",
            "abc=d",
            "YQ=",
            "YWI==",
            "YWJj=",
            "YWJj==",
        ] {
            let err = avatar_file_name(invalid_b64).expect_err("invalid base64 should fail");
            assert!(
                matches!(err, Error::FileTransfer(_)),
                "unexpected error for {invalid_b64:?}: {err:?}"
            );
        }

        // Matches JS `avatarFileName`: valid non-empty base64 of any byte length encodes to a-p nibbles.
        assert_eq!(
            avatar_file_name("YWJjZA==").expect("valid base64"),
            "avatar_gbgcgdge"
        );
        assert_eq!(
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY").expect("unpadded"),
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("padded")
        );
    }
}
