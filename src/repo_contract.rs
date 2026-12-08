//! Contracts that used to be prose in `AGENTS.md`.
//!
//! These fail at compile time or test time instead of relying on a reader.

#[test]
fn version_is_owned_by_ci() {
    assert_eq!(
        env!("CARGO_PKG_VERSION"),
        "0.0.0",
        "the release workflow rewrites the version from the v* tag"
    );
}

#[test]
fn js_compatible_exports_stay_available() {
    let _ = crate::sendTextMessage;
    let _ = crate::clientMove;
    let _ = crate::listChannels;
    let _ = crate::generateIdentity;
    let _ = crate::parseServerCapabilities;
    let _ = crate::applyChannelChanges;
    let _ = crate::floodWaitMs;
    let _ = crate::lookupTSDNS;
    let _ = crate::whoAmI;
    let _: Option<crate::consoleLogger> = None;
    let _: Option<crate::APIKey> = None;
}
