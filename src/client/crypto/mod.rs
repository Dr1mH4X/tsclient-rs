//! Crypto module — ECDH, EAX, identity management

pub mod crypt;
pub mod eax;
pub mod identity;
pub mod primitives;

pub use crypt::Crypt;
#[cfg(test)]
pub use crypt::MAX_RSA_CHALLENGE_LEVEL;
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod crypto is crate-private"
)]
pub use eax::EAX;
pub use identity::{
    Identity, MAX_SECURITY_LEVEL, UidAlgorithm, generate_identity, generate_identity_sync, hash512,
    identity_from_string, import_public_key, uid_algorithm_for_version, uid_from_public_key,
};
#[allow(
    unused_imports,
    reason = "kept for JS parity; mod crypto is crate-private"
)]
pub use primitives::{clamp_scalar, generate_temporary_key, get_shared_secret2, sign, verify_sign};
