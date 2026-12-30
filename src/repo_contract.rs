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
    let _ = crate::moveClient::<crate::Client>;
    let _ = crate::kickClient::<crate::Client>;
    let _ = crate::pokeClient::<crate::Client>;
    let _ = crate::listChannels::<crate::Client>;
    let _ = crate::whoAmI::<crate::Client>;
    let _ = crate::getClientProperties::<crate::Client>;
    let _ = crate::getConnectionInfo::<crate::Client>;
    let _ = crate::getServerVariables::<crate::Client>;
    let _ = crate::getChannelDescription::<crate::Client>;
    let _ = crate::subscribeChannel::<crate::Client>;
    let _ = crate::unsubscribeChannel::<crate::Client>;
    let _ = crate::subscribeAllChannels::<crate::Client>;
    let _ = crate::unsubscribeAllChannels::<crate::Client>;
    let _ = crate::verifyServerPassword::<crate::Client>;
    let _ = crate::verifyChannelPassword::<crate::Client>;
    let _ = crate::muteClients::<crate::Client>;
    let _ = crate::unmuteClients::<crate::Client>;
    let _ = crate::setQueryLogin::<crate::Client>;
    let _ = crate::sendPrivateMessage::<crate::Client>;
    let _ = crate::sendChannelMessage::<crate::Client>;
    let _ = crate::sendServerMessage::<crate::Client>;
    let _ = crate::sendPluginCommand::<crate::Client>;
    let _ = crate::updateClient::<crate::Client>;
    let _ = crate::generateIdentity;
    let _check_generate_identity = || async {
        let _: Result<crate::Identity, crate::Error> = crate::generateIdentity(0, None).await;
    };
    let _ = crate::generateIdentitySync;
    let _ = crate::uidFromPublicKey;
    let _ = crate::parseIdentity;
    let _ = crate::applyChannelChanges;
    let _ = crate::applyClientChanges;
    let _ = crate::floodWaitMs;
    let _ = crate::lookupTSDNS;
    let _check_lookup_tsdns = || async {
        let _: Result<Vec<String>, crate::Error> = crate::lookupTSDNS("", "", None).await;
    };
    let _ = crate::asClientID;
    let _ = crate::asChannelID;
    let _ = crate::asClientFileTransferID;
    let _ = crate::asServerFileTransferID;
    let _ = crate::commandChannel;
    let _ = crate::incomingChannel;
    let _ = crate::backoffDelay;
    let _ = crate::defaultBackoffPolicy;
    let _ = crate::defaultClientShouldRetry;
    let _ = crate::unknownServerCapabilities;
    let _ = crate::serverFamilyForVersion;
    let _ = crate::listServers::<crate::Client>;
    let _ = crate::createServer::<crate::Client>;
    let _ = crate::createServerSnapshot::<crate::Client>;
    let _ = crate::deployServerSnapshot::<crate::Client>;
    let _ = crate::sendGlobalMessage::<crate::Client>;
    let _ = crate::versions::Windows_3_X_X_5680278000;
    let _: Option<crate::consoleLogger> = None;
    let _: Option<crate::APIKey> = None;
    let _: Option<crate::ClientTrace> = None;
    let _: Option<crate::ServerView> = None;
    let _: Option<crate::ViewServer> = None;
    let _: Option<crate::FileTransferTrace> = None;
    let _: Option<crate::ChannelTree> = None;
    let _: Option<crate::NoDataError> = None;
    let _: Option<crate::FileTransferError> = None;
    let _: Option<crate::S3TransferError> = None;
    let _: Option<crate::S3UnsupportedError> = None;
    let _: Option<crate::VoiceOptions> = None;
    let _: Option<crate::ByteSource> = None;
    let _: Option<crate::ByteSink> = None;
    let _: Option<crate::GroupDeleteOptions> = None;
    let _: Option<crate::ServerGroupClientListOptions> = None;
    let _: Option<crate::ClientMoveOptions> = None;
    let _: Option<crate::ClientKickOptions> = None;
    let _: Option<crate::ChannelInfo> = None;
    #[cfg(feature = "s3")]
    {
        let _ = crate::S3CommandName::ALL;
        let _ = crate::S3NotificationName::ALL;
        async fn _check_upload_s3_file(
            c: &crate::Client,
            cid: u64,
            p: &str,
            d: crate::ByteSource,
            o: &crate::UploadS3FileOptions,
        ) -> Result<(), crate::Error> {
            crate::uploadS3File(c, cid, p, d, o).await
        }
        async fn _check_upload_s3_file_data(
            info: &crate::S3FileUploadInfo,
            d: crate::ByteSource,
            o: &crate::S3TransferOptions,
        ) -> Result<crate::S3UploadResult, crate::Error> {
            crate::uploadS3FileData(info, d, o).await
        }
        let _ = _check_upload_s3_file;
        let _ = _check_upload_s3_file_data;
        let _ = crate::downloadS3File;
        let _ = crate::removeS3Avatar;
        let _ = crate::removeS3Icon;
    }
    #[cfg(feature = "stream")]
    {
        let _ = crate::stream::StreamCommandName::ALL;
        let _ = crate::stream::StreamNotificationName::ALL;
        let _: Option<crate::Streams> = None;
        let _: Option<crate::StreamInfo> = None;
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
    let mut active = Vec::new();
    let mut added = Vec::new();
    for raw in block[..end].split(',') {
        let lint = raw.trim();
        if lint.is_empty() {
            continue;
        }
        active.push(lint);
        if !FROZEN_CLIPPY_ALLOWS.contains(&lint) {
            added.push(lint);
        }
    }
    assert!(
        added.is_empty(),
        "new crate-level lint allows added to src/lib.rs (fix the warning instead): {added:?}"
    );
    let stale: Vec<&str> = FROZEN_CLIPPY_ALLOWS
        .iter()
        .copied()
        .filter(|lint| !active.contains(lint))
        .collect();
    assert!(
        stale.is_empty(),
        "stale entries in FROZEN_CLIPPY_ALLOWS no longer in src/lib.rs: {stale:?}"
    );
}
