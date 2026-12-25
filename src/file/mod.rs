//! File transfer modules (classic TCP and TS6 S3).
//!
//! Mirrors `teamspeak-js/src/file/`.

pub mod classic;
#[cfg(feature = "s3")]
pub mod s3;
