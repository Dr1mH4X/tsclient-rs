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
    let _ = crate::generateIdentityAsync;
    let _ = crate::generateIdentitySync;
    let _ = crate::parseServerCapabilities;
    let _ = crate::applyChannelChanges;
    let _ = crate::applyClientChanges;
    let _ = crate::floodWaitMs;
    let _ = crate::lookupTSDNS;
    let _ = crate::lookupTSDNSAll;
    let _ = crate::whoAmI;
    let _ = crate::updateClient;
    let _ = crate::updateClientRaw;
    let _ = crate::asClientID;
    let _ = crate::asChannelID;
    let _ = crate::asClientFileTransferID;
    let _ = crate::asServerFileTransferID;
    let _ = crate::resolveBackoffPolicy;
    let _ = crate::puzzleOf;
    let _ = crate::commandChannel;
    let _ = crate::incomingChannel;
    let _ = crate::listServers::<crate::Client>;
    let _ = crate::createServer::<crate::Client>;
    let _ = crate::createServerSnapshot::<crate::Client>;
    let _ = crate::deployServerSnapshot::<crate::Client>;
    let _ = crate::sendGlobalMessage::<crate::Client>;
    let _ = crate::defaultClientVersion;
    let _ = crate::DEFAULT_CLIENT_VERSION;
    let _ = crate::versions::Windows_3_X_X_5680278000;
    let _: Option<crate::consoleLogger> = None;
    let _: Option<crate::APIKey> = None;
    let _: Option<crate::ClientTrace> = None;
    let _: Option<crate::ServerView> = None;
    let _: Option<crate::ViewServer> = None;
    let _: Option<crate::FileTransferTrace> = None;
    let _: Option<crate::ChannelTree> = None;
    let _: Option<crate::NoDataError> = None;
    let _: Option<crate::QuickLZError> = None;
    #[cfg(feature = "s3")]
    {
        let _ = crate::S3CommandName::ALL;
        let _ = crate::S3NotificationName::ALL;
        let _ = crate::upload_s3_file_stream::<std::io::Cursor<Vec<u8>>>;
    }
    #[cfg(feature = "stream")]
    {
        let _ = crate::stream::StreamCommandName::ALL;
        let _ = crate::stream::StreamNotificationName::ALL;
        let _: Option<crate::stream::StreamsEventName> = None;
        let _: Option<crate::stream::PublishedStreamEventName> = None;
        let _: Option<crate::stream::PeerEventName> = None;
        let _: Option<crate::stream::JoinRequestEventName> = None;
        let _: Option<crate::stream::StreamStopOptions> = None;
        let _: Option<crate::stream::JoinAcceptOptions> = None;
        let _: Option<crate::stream::JoinDenyOptions> = None;
    }
}

const FROZEN_CLIPPY_ALLOWS: &[&str] = &[
    "clippy::collapsible_if",
    "clippy::too_many_arguments",
    "clippy::single_match",
    "clippy::unnecessary_unwrap",
    "clippy::manual_range_contains",
    "clippy::needless_range_loop",
    "clippy::manual_div_ceil",
    "clippy::manual_is_multiple_of",
    "clippy::upper_case_acronyms",
    "clippy::inherent_to_string",
    "clippy::never_loop",
    "clippy::needless_borrow",
    "clippy::clone_on_copy",
    "clippy::needless_borrows_for_generic_args",
    "clippy::redundant_guards",
    "clippy::collapsible_else_if",
    "clippy::identity_op",
    "clippy::explicit_auto_deref",
    "clippy::question_mark",
    "clippy::new_without_default",
];

#[test]
fn lib_clippy_allows_are_frozen() {
    let lib = include_str!("lib.rs");
    let start = lib
        .find("#![allow(")
        .expect("crate-level #![allow(...)] header exists in src/lib.rs");
    let block = &lib[start + "#![allow(".len()..];
    let end = block
        .find(")]")
        .expect("crate-level #![allow(...)] header closes");
    let mut added = Vec::new();
    for raw in block[..end].split(',') {
        let lint = raw.trim();
        if lint.is_empty() {
            continue;
        }
        if !FROZEN_CLIPPY_ALLOWS.contains(&lint) {
            added.push(lint);
        }
    }
    assert!(
        added.is_empty(),
        "new crate-level lint allows added to src/lib.rs (fix the warning instead): {added:?}"
    );
}
