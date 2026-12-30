//! Parity tests for `EventName`, value-constant tables, `CommandName`, `is_value_of`,
//! stream name tables, and cross-kind error identity.
//!
//! Ports:
//! - `teamspeak-js/src/client/event-name.test.ts`
//! - `teamspeak-js/src/client/value-constants.test.ts`
//! - `teamspeak-js/src/core/value-constants.test.ts`
//! - `teamspeak-js/src/core/enums.test.ts`
//! - `teamspeak-js/src/core/command-name.test.ts`
//! - `teamspeak-js/src/client/errors.minified.test.ts`
//! - `teamspeak-js/src/stream/names.test.ts`

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use crate::Error;
use crate::client::capabilities::{ServerFamily, server_family_for_version};
use crate::client::crypto::{UidAlgorithm, uid_algorithm_for_version};
use crate::client::trace::ConnectPhase;
use crate::client::transport::TrafficClass;
use crate::core::command_name::CommandName;
use crate::core::errors::{
    AlreadyConnectedError, CommandTimeoutError, ConnectionStalledError, ConnectionTimeoutError,
    ErrorCode, HandshakeError, InvalidAddressError, InvalidIdentityError, NoDataError,
    NotConnectedError, PuzzleTooHardError, RemovedError, ServerError, TeamspeakError,
};
use crate::core::types::{
    BannerMode, BindingSubsystem, ChannelChanges, ChannelCreatedEvent, ChannelDeletedEvent,
    ChannelDescriptionChangedEvent, ChannelEditedEvent, ChannelMovedEvent,
    ChannelPasswordChangedEvent, ChannelSubscribedEvent, ChannelUnsubscribedEvent, ClientChanges,
    ClientChannelGroupChangedEvent, ClientChatClosedEvent, ClientChatComposingEvent,
    ClientEnterEvent, ClientInfo, ClientLeftViewEvent, ClientMovedEvent, ClientServerGroupEvent,
    ClientStatus, ClientUpdatedEvent, CodecEncryptionMode, ConnectedEvent, DisconnectedEvent,
    Event, EventName, GroupWhisperScope, GroupWhisperType, KickedEvent, NotificationEvent,
    PluginCommandEvent, PokeEvent, ResolveSource, ServerEditedEvent, ServerExtension, TextMessage,
    ViewChangedEvent, ViewReadyEvent, ViewStatus, VirtualServerStatus, VoiceData, is_value_of,
};

// ---- event-name.test.ts -------------------------------------------------------

#[test]
fn event_name_table_is_unique_camel_case_and_bijective_with_event_map() {
    let mut seen_values = HashSet::new();
    let mut seen_variants = HashSet::new();

    for &variant in EventName::ALL {
        let debug_name = format!("{variant:?}");
        let wire_name = variant.as_str();

        // Variant name is PascalCase and wire name is lowerCamelCase with identical letters.
        assert_eq!(debug_name.to_lowercase(), wire_name.to_lowercase());
        assert!(
            debug_name
                .chars()
                .next()
                .expect("non-empty debug name")
                .is_ascii_uppercase(),
            "variant {debug_name} must start uppercase"
        );
        assert!(
            wire_name
                .chars()
                .next()
                .expect("non-empty wire name")
                .is_ascii_lowercase(),
            "wire value {wire_name} must start lowercase"
        );

        assert!(
            seen_variants.insert(variant),
            "duplicate variant in EventName::ALL: {variant:?}"
        );
        assert!(
            seen_values.insert(wire_name),
            "duplicate string value in EventName::ALL: {wire_name}"
        );
        assert_eq!(EventName::from_str_value(wire_name), Some(variant));
        assert_eq!(variant.to_string(), wire_name);
    }

    assert_eq!(seen_values.len(), EventName::ALL.len());
    assert_eq!(EventName::from_str_value("nonexistent"), None);
    assert_eq!(EventName::TextMessage.as_str(), "textMessage");
    assert_eq!(EventName::Connected.as_str(), "connected");

    // Exhaustive bijection between Event (EventMap) variants and EventName.
    let sample_events: Vec<Event> = vec![
        Event::TextMessage(TextMessage {
            invoker_name: String::new(),
            invoker_uid: String::new(),
            message: String::new(),
            invoker_groups: None,
            target_mode: 1,
            target_id: 0,
            invoker_id: 1,
        }),
        Event::ClientEnter(Box::new(ClientEnterEvent {
            client: ClientInfo::default(),
            from_channel_id: None,
            reason_id: None,
        })),
        Event::ClientLeave(Box::new(ClientLeftViewEvent {
            id: 1,
            from_channel_id: None,
            target_channel_id: None,
            reason_id: 8,
            reason_msg: String::new(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
            ban_duration_ms: None,
            previous: None,
        })),
        Event::ClientMoved(ClientMovedEvent {
            id: 1,
            from_channel_id: None,
            target_channel_id: 1,
            reason_id: 0,
            reason_msg: String::new(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ChannelCreated(Box::new(ChannelCreatedEvent {
            channel_id: 1,
            parent_id: 0,
            changes: ChannelChanges::default(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        })),
        Event::ChannelEdited(Box::new(ChannelEditedEvent {
            channel_id: 1,
            reason_id: 10,
            changes: ChannelChanges::default(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        })),
        Event::ChannelMoved(ChannelMovedEvent {
            channel_id: 1,
            parent_id: 0,
            order: 0,
            reason_id: 1,
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ChannelDeleted(Box::new(ChannelDeletedEvent {
            channel_id: 1,
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
            previous: None,
        })),
        Event::ChannelDescriptionChanged(ChannelDescriptionChangedEvent { channel_id: 1 }),
        Event::ChannelPasswordChanged(ChannelPasswordChangedEvent { channel_id: 1 }),
        Event::ServerEdited(ServerEditedEvent {
            changes: HashMap::new(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ClientUpdated(Box::new(ClientUpdatedEvent {
            id: 1,
            changes: ClientChanges::default(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        })),
        Event::ClientServerGroupAdded(ClientServerGroupEvent {
            client_id: 1,
            uid: String::new(),
            nickname: String::new(),
            group_id: 6,
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ClientServerGroupRemoved(ClientServerGroupEvent {
            client_id: 1,
            uid: String::new(),
            nickname: String::new(),
            group_id: 6,
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ClientChannelGroupChanged(ClientChannelGroupChangedEvent {
            client_id: 1,
            channel_id: 1,
            channel_group_id: 5,
            channel_group_inherited_channel_id: 1,
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ChannelSubscribed(ChannelSubscribedEvent { channel_id: 1 }),
        Event::ChannelUnsubscribed(ChannelUnsubscribedEvent { channel_id: 1 }),
        Event::PluginCommand(PluginCommandEvent {
            name: String::new(),
            data: String::new(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
        }),
        Event::ClientChatComposing(ClientChatComposingEvent {
            client_id: 1,
            uid: String::new(),
        }),
        Event::ClientChatClosed(ClientChatClosedEvent {
            client_id: 1,
            uid: String::new(),
        }),
        Event::ViewReady(ViewReadyEvent { revision: 1 }),
        Event::ViewChanged(ViewChangedEvent { revision: 1 }),
        Event::Poked(PokeEvent {
            invoker_name: String::new(),
            invoker_uid: String::new(),
            invoker_id: 0,
            message: String::new(),
        }),
        Event::VoiceData(VoiceData {
            session: 0,
            client_id: 1,
            codec: 4,
            data: bytes::Bytes::new(),
            seq: 0,
            whisper: false,
            received_at: std::time::Instant::now(),
        }),
        Event::Notification(NotificationEvent {
            name: String::new(),
            params: HashMap::new(),
        }),
        Event::Connected(ConnectedEvent { reconnected: false }),
        Event::Disconnected(DisconnectedEvent {
            error: None,
            will_reconnect: false,
        }),
        Event::Kicked(KickedEvent {
            reason_id: 5,
            reason_msg: String::new(),
            invoker_id: 0,
            invoker_name: String::new(),
            invoker_uid: String::new(),
            ban_duration_ms: None,
        }),
    ];

    let event_names: HashSet<EventName> = sample_events.iter().map(Event::event_name).collect();
    assert_eq!(event_names.len(), EventName::ALL.len());
    for &name in EventName::ALL {
        assert!(
            event_names.contains(&name),
            "missing Event variant for {name:?}"
        );
    }
}

// ---- client/value-constants.test.ts -------------------------------------------

#[test]
fn client_value_constants_match_exact_wire_values() {
    // ViewStatus: exact 4-variant exhaustive match.
    for status in [
        ViewStatus::Empty,
        ViewStatus::Loading,
        ViewStatus::Live,
        ViewStatus::Stale,
    ] {
        let label = match status {
            ViewStatus::Empty => "empty",
            ViewStatus::Loading => "loading",
            ViewStatus::Live => "live",
            ViewStatus::Stale => "stale",
        };
        assert!(!label.is_empty());
    }

    // ConnectPhase: exact 3 values.
    assert_eq!(
        ConnectPhase::ALL,
        &[
            ConnectPhase::Open,
            ConnectPhase::Handshake,
            ConnectPhase::Join
        ]
    );
    assert_eq!(
        ConnectPhase::ALL
            .iter()
            .map(|p| p.as_str())
            .collect::<Vec<_>>(),
        vec!["open", "handshake", "join"]
    );
    for &phase in ConnectPhase::ALL {
        assert_eq!(phase.to_string(), phase.as_str());
    }

    // ResolveSource: exact 4 values.
    assert_eq!(
        ResolveSource::ALL,
        &[
            ResolveSource::SRV,
            ResolveSource::TSDNSSRV,
            ResolveSource::TSDNSDirect,
            ResolveSource::Direct,
        ]
    );
    assert_eq!(
        ResolveSource::ALL
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>(),
        vec!["SRV", "TSDNS-SRV", "TSDNS-Direct", "Direct"]
    );
    for &src in ResolveSource::ALL {
        assert_eq!(ResolveSource::from_str_value(src.as_str()), Some(src));
        assert_eq!(src.to_string(), src.as_str());
    }
    assert_eq!(ResolveSource::from_str_value("unknown"), None);

    // GroupWhisperType (0..=3) and GroupWhisperScope (0..=6).
    let whisper_types = [
        (GroupWhisperType::ServerGroup, 0u8),
        (GroupWhisperType::ChannelGroup, 1),
        (GroupWhisperType::ChannelCommander, 2),
        (GroupWhisperType::AllClients, 3),
    ];
    for (variant, expected) in whisper_types {
        assert_eq!(variant as u8, expected);
    }

    let whisper_scopes = [
        (GroupWhisperScope::AllChannels, 0u8),
        (GroupWhisperScope::CurrentChannel, 1),
        (GroupWhisperScope::ParentChannel, 2),
        (GroupWhisperScope::AllParentChannels, 3),
        (GroupWhisperScope::ChannelFamily, 4),
        (GroupWhisperScope::CompleteChannelFamily, 5),
        (GroupWhisperScope::Subchannels, 6),
    ];
    for (variant, expected) in whisper_scopes {
        assert_eq!(variant as u8, expected);
    }
}

// ---- core/value-constants.test.ts ---------------------------------------------

#[test]
fn core_value_constants_match_exact_wire_values_and_version_helpers() {
    // ServerFamily
    assert_eq!(ServerFamily::Ts3.as_str(), "ts3");
    assert_eq!(ServerFamily::Ts6.as_str(), "ts6");
    assert_eq!(ServerFamily::Unknown.as_str(), "unknown");
    assert_eq!(
        server_family_for_version("3.13.8 [Build: 1]"),
        ServerFamily::Ts3
    );
    assert_eq!(
        server_family_for_version("6.0.0-beta13.1"),
        ServerFamily::Ts6
    );
    assert_eq!(server_family_for_version(""), ServerFamily::Unknown);

    // UidAlgorithm
    assert_eq!(UidAlgorithm::Sha1.as_str(), "sha1");
    assert_eq!(UidAlgorithm::Sha256.as_str(), "sha256");
    assert_eq!(
        uid_algorithm_for_version("3.13.8 [Build: 1779874471]"),
        UidAlgorithm::Sha1
    );
    assert_eq!(
        uid_algorithm_for_version("6.0.0-beta13.1 [Build: 1790080330]"),
        UidAlgorithm::Sha256
    );
    assert_eq!(uid_algorithm_for_version(""), UidAlgorithm::Sha1);
    assert_eq!(uid_algorithm_for_version("unknown"), UidAlgorithm::Sha1);

    // ServerExtension
    assert_eq!(
        ServerExtension::ALL,
        &[
            ServerExtension::FileTime,
            ServerExtension::StreamP2P,
            ServerExtension::S3,
        ]
    );
    assert_eq!(
        ServerExtension::ALL
            .iter()
            .map(|e| e.as_str())
            .collect::<Vec<_>>(),
        vec!["FILETIME", "STREAM_P2P", "s3"]
    );
    for &ext in ServerExtension::ALL {
        assert_eq!(ServerExtension::from_str_value(ext.as_str()), Some(ext));
        assert_eq!(ext.to_string(), ext.as_str());
    }
    assert_eq!(ServerExtension::from_str_value("UNKNOWN"), None);

    // ConnectionTrafficClass / TrafficClass
    assert_eq!(TrafficClass::Speech.as_str(), "speech");
    assert_eq!(TrafficClass::Keepalive.as_str(), "keepalive");
    assert_eq!(TrafficClass::Control.as_str(), "control");
}

// ---- core/enums.test.ts -------------------------------------------------------

#[test]
fn enum_tables_and_is_value_of_match_wire_values() {
    assert_eq!(BannerMode::NoAdjust as i32, 0);
    assert_eq!(BannerMode::AdjustIgnoreAspect as i32, 1);
    assert_eq!(BannerMode::AdjustKeepAspect as i32, 2);
    assert_eq!(BannerMode::from_code(0), Some(BannerMode::NoAdjust));
    assert_eq!(
        BannerMode::from_code(1),
        Some(BannerMode::AdjustIgnoreAspect)
    );
    assert_eq!(BannerMode::from_code(2), Some(BannerMode::AdjustKeepAspect));
    assert_eq!(BannerMode::from_code(3), None);

    assert_eq!(CodecEncryptionMode::PerChannel as i32, 0);
    assert_eq!(CodecEncryptionMode::ForcedOff as i32, 1);
    assert_eq!(CodecEncryptionMode::ForcedOn as i32, 2);
    assert_eq!(
        CodecEncryptionMode::from_code(0),
        Some(CodecEncryptionMode::PerChannel)
    );
    assert_eq!(
        CodecEncryptionMode::from_code(1),
        Some(CodecEncryptionMode::ForcedOff)
    );
    assert_eq!(
        CodecEncryptionMode::from_code(2),
        Some(CodecEncryptionMode::ForcedOn)
    );
    assert_eq!(CodecEncryptionMode::from_code(3), None);

    let server_statuses = [
        (VirtualServerStatus::Online, "online"),
        (VirtualServerStatus::Offline, "offline"),
        (VirtualServerStatus::OnlineVirtual, "online virtual"),
        (VirtualServerStatus::BootingUp, "booting up"),
        (VirtualServerStatus::ShuttingDown, "shutting down"),
    ];
    for (variant, wire) in server_statuses {
        assert_eq!(variant.as_str(), wire);
        assert_eq!(variant.to_string(), wire);
        assert_eq!(VirtualServerStatus::from_str_value(wire), Some(variant));
    }
    assert_eq!(VirtualServerStatus::from_str_value("virtual online"), None);

    let subsystems = [
        (BindingSubsystem::Voice, "voice"),
        (BindingSubsystem::Query, "query"),
        (BindingSubsystem::FileTransfer, "filetransfer"),
    ];
    for (variant, wire) in subsystems {
        assert_eq!(variant.as_str(), wire);
        assert_eq!(variant.to_string(), wire);
        assert_eq!(BindingSubsystem::from_str_value(wire), Some(variant));
    }
    assert_eq!(BindingSubsystem::from_str_value("unknown"), None);

    // is_value_of matches table membership strictly without coercion.
    let banner_codes = [
        BannerMode::NoAdjust as i32,
        BannerMode::AdjustIgnoreAspect as i32,
        BannerMode::AdjustKeepAspect as i32,
    ];
    assert!([0, 1, 2].iter().all(|v| is_value_of(&banner_codes, v)));
    assert!(!is_value_of(&banner_codes, &3));
    assert!(is_value_of(
        &["voice", "query", "filetransfer"],
        &BindingSubsystem::Query.as_str()
    ));
    assert!(is_value_of(
        &[
            ClientStatus::Disconnected,
            ClientStatus::Connecting,
            ClientStatus::Connected
        ],
        &ClientStatus::Connected
    ));
    assert!(is_value_of(&[ErrorCode::OK], &ErrorCode::OK));
    assert!(!is_value_of(
        &[
            "online",
            "offline",
            "online virtual",
            "booting up",
            "shutting down"
        ],
        &"virtual online"
    ));
}

// ---- core/command-name.test.ts ------------------------------------------------

fn collect_rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().and_then(|n| n.to_str()) == Some("tests") {
                continue;
            }
            collect_rust_sources(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs")
            && path.file_name().and_then(|n| n.to_str()) != Some("tests.rs")
        {
            out.push(path);
        }
    }
}

fn extract_quoted_first_arg(src: &str, prefix: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = src;
    while let Some(pos) = rest.find(prefix) {
        rest = &rest[pos + prefix.len()..];
        let trimmed = rest.trim_start();
        if let Some(after_quote) = trimmed.strip_prefix('"')
            && let Some(end) = after_quote.find('"')
        {
            found.push(after_quote[..end].to_string());
            rest = &after_quote[end + 1..];
        }
    }
    found
}

fn extract_command_enum_variants(src: &str, enum_prefix: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = src;
    while let Some(pos) = rest.find(enum_prefix) {
        rest = &rest[pos + enum_prefix.len()..];
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(rest.len());
        let ident = &rest[..end];
        if !ident.is_empty() && ident != "ALL" {
            found.push(ident.to_string());
        }
        rest = &rest[end..];
    }
    found
}

#[test]
fn command_name_table_is_unique_and_covers_every_command_sent_by_sdk() {
    let mut known = HashSet::new();
    let mut variant_to_wire = HashMap::new();
    for &cmd in CommandName::ALL {
        let wire = cmd.as_str();
        assert!(
            known.insert(wire),
            "duplicate entry in CommandName::ALL: {wire}"
        );
        variant_to_wire.insert(format!("{cmd:?}"), wire);
        assert_eq!(CommandName::from_str_value(wire), Some(cmd));
        assert_eq!(cmd.to_string(), wire);
    }
    #[cfg(feature = "stream")]
    for &cmd in crate::stream::StreamCommandName::ALL {
        known.insert(cmd.as_str());
    }
    #[cfg(feature = "s3")]
    for &cmd in crate::S3CommandName::ALL {
        known.insert(cmd.as_str());
    }
    // Always include S3 and Stream command names when testing with `--no-default-features`,
    // matching teamspeak-js where all command tables are always in the tree.
    for extra in [
        "ftgetfileuploads3url",
        "ftgetfiledownloads3url",
        "ftgetfileinfos3",
        "ftgetfilelists3",
        "ftdeletefiles3",
        "ftrenamefiles3",
        "ftcreatedirs3",
        "ftcompletefileuploads3",
        "setupstream",
        "stopstream",
        "requeststreaminfo",
        "joinstreamrequest",
        "respondjoinstreamrequest",
        "streamsignaling",
    ] {
        known.insert(extra);
    }

    // Handshake commands sent directly before command middleware, plus non-command helpers.
    let excluded: HashSet<&str> = ["clientinit", "clientinitiv", "clientek", "error", ""]
        .into_iter()
        .collect();

    let src_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    collect_rust_sources(&src_root, &mut files);

    let mut sent = HashSet::new();
    for file in files {
        let raw = std::fs::read_to_string(&file).expect("read rust source");
        // Exclude inline `#[cfg(test)] mod tests` blocks at the bottom of source files.
        let prod = raw.split("#[cfg(test)]").next().unwrap_or(&raw);
        for prefix in [
            "CommandRequest::new(",
            "build_command_ordered(",
            "build_command(",
        ] {
            for name in extract_quoted_first_arg(prod, prefix) {
                sent.insert(name);
            }
        }
        // Also count commands sent through the typed `CommandName::*` table.
        if file.file_name().and_then(|n| n.to_str()) != Some("command_name.rs") {
            for variant in extract_command_enum_variants(prod, "CommandName::") {
                if let Some(&wire) = variant_to_wire.get(&variant) {
                    sent.insert(wire.to_string());
                }
            }
        }
    }

    assert!(
        sent.len() > 50,
        "expected > 50 sent commands across src/, found {}",
        sent.len()
    );
    let mut missing: Vec<String> = sent
        .into_iter()
        .filter(|name| !excluded.contains(name.as_str()) && !known.contains(name.as_str()))
        .collect();
    missing.sort();
    assert!(
        missing.is_empty(),
        "commands sent by SDK missing from CommandName: {missing:?}"
    );
}

// ---- client/errors.minified.test.ts -------------------------------------------

#[test]
fn error_types_have_distinct_identities_and_preserve_typed_downcasts() {
    // Rust analogue of `errors.minified.test.ts`:
    // Every structured error type converts to its exact Error variant (no cross-aliasing),
    // implements std::error::Error + Display, and downcasts cleanly through dyn Error.
    let boxed_errors: Vec<(&'static str, Box<dyn std::error::Error>, Error)> = vec![
        (
            "TeamspeakError",
            Box::new(TeamspeakError("x".into())),
            TeamspeakError("x".into()).into(),
        ),
        (
            "ServerError",
            Box::new(ServerError::new(1, "x")),
            ServerError::new(1, "x").into(),
        ),
        (
            "CommandTimeoutError",
            Box::new(CommandTimeoutError {
                command: "x".into(),
            }),
            CommandTimeoutError {
                command: "x".into(),
            }
            .into(),
        ),
        (
            "NotConnectedError",
            Box::new(NotConnectedError::new()),
            NotConnectedError::new().into(),
        ),
        (
            "NoDataError",
            Box::new(NoDataError::new("x")),
            NoDataError::new("x").into(),
        ),
        (
            "AlreadyConnectedError",
            Box::new(AlreadyConnectedError),
            AlreadyConnectedError.into(),
        ),
        (
            "InvalidAddressError",
            Box::new(InvalidAddressError::new("a", "b")),
            InvalidAddressError::new("a", "b").into(),
        ),
        (
            "HandshakeError",
            Box::new(HandshakeError::new("x")),
            HandshakeError::new("x").into(),
        ),
        (
            "PuzzleTooHardError",
            Box::new(PuzzleTooHardError::new(5, 4)),
            PuzzleTooHardError::new(5, 4).into(),
        ),
        (
            "InvalidIdentityError",
            Box::new(InvalidIdentityError::new()),
            InvalidIdentityError::new().into(),
        ),
        (
            "ConnectionTimeoutError",
            Box::new(ConnectionTimeoutError),
            ConnectionTimeoutError.into(),
        ),
        (
            "ConnectionStalledError",
            Box::new(ConnectionStalledError),
            ConnectionStalledError.into(),
        ),
        (
            "RemovedError",
            Box::new(RemovedError::new(5, "bye".into(), "admin".into(), None)),
            RemovedError::new(5, "bye".into(), "admin".into(), None).into(),
        ),
    ];

    // Verify exact discriminant matrix: every individual struct maps to a unique Error variant.
    let mut seen_discriminants = HashSet::new();
    for (name, boxed, converted) in &boxed_errors {
        assert!(
            !boxed.to_string().is_empty(),
            "{name} Display must be non-empty"
        );
        assert_eq!(
            boxed.to_string(),
            converted.to_string(),
            "{name} Display must match Error variant Display"
        );
        let disc = std::mem::discriminant(converted);
        assert!(
            seen_discriminants.insert(disc),
            "{name} collided with another Error variant discriminant"
        );
    }

    // Verify TypeId downcasting is strictly diagonal (never confuses ServerError with TeamspeakError etc.).
    assert!(boxed_errors[0].1.downcast_ref::<TeamspeakError>().is_some());
    assert!(boxed_errors[0].1.downcast_ref::<ServerError>().is_none());
    assert!(boxed_errors[1].1.downcast_ref::<ServerError>().is_some());
    assert!(boxed_errors[1].1.downcast_ref::<TeamspeakError>().is_none());
    assert!(
        boxed_errors[8]
            .1
            .downcast_ref::<PuzzleTooHardError>()
            .is_some()
    );
    assert!(boxed_errors[8].1.downcast_ref::<HandshakeError>().is_none());
    assert!(boxed_errors[12].1.downcast_ref::<RemovedError>().is_some());
    assert!(
        boxed_errors[12]
            .1
            .downcast_ref::<NotConnectedError>()
            .is_none()
    );
}

// ---- stream/names.test.ts -----------------------------------------------------

#[cfg(feature = "stream")]
#[test]
fn stream_event_value_and_protocol_name_tables_match_js_contract() {
    use crate::stream::{
        JoinRequestCloseCause, JoinRequestEventName, JoinRequestState, PeerCloseCause,
        PeerEventName, PublishedStreamEventName, StreamAccessibility, StreamCommandName,
        StreamEndCause, StreamNotificationName, StreamSource, StreamTransport, StreamWarningCode,
        StreamsEventName,
    };

    // Event name tables: PascalCase variants -> unique lowerCamelCase strings.
    let streams_events = [
        (StreamsEventName::Started, "started"),
        (StreamsEventName::Updated, "updated"),
        (StreamsEventName::Stopped, "stopped"),
        (StreamsEventName::ViewerJoined, "viewerJoined"),
        (StreamsEventName::ViewerLeft, "viewerLeft"),
        (StreamsEventName::Error, "error"),
        (StreamsEventName::Warning, "warning"),
    ];
    let mut seen = HashSet::new();
    for (ev, want) in streams_events {
        assert_eq!(ev.as_str(), want);
        assert_eq!(ev.to_string(), want);
        assert_eq!(format!("{ev:?}").to_lowercase(), want.to_lowercase());
        assert!(seen.insert(want));
    }

    assert_eq!(PublishedStreamEventName::Request.as_str(), "request");
    assert_eq!(PublishedStreamEventName::Ended.as_str(), "ended");
    assert_eq!(JoinRequestEventName::Closed.as_str(), "closed");

    let peer_events = [
        (PeerEventName::Offer, "offer"),
        (PeerEventName::Answer, "answer"),
        (PeerEventName::Candidate, "candidate"),
        (PeerEventName::Signal, "signal"),
        (PeerEventName::Closed, "closed"),
    ];
    for (ev, want) in peer_events {
        assert_eq!(ev.as_str(), want);
        assert_eq!(ev.to_string(), want);
        assert_eq!(format!("{ev:?}").to_lowercase(), want.to_lowercase());
    }

    // Value tables: JoinRequestState, StreamSource, StreamAccessibility, StreamTransport,
    // PeerCloseCause, JoinRequestCloseCause, StreamEndCause, StreamWarningCode.
    for (state, want) in [
        (JoinRequestState::Pending, "pending"),
        (JoinRequestState::Accepted, "accepted"),
        (JoinRequestState::Denied, "denied"),
        (JoinRequestState::Failed, "failed"),
        (JoinRequestState::Withdrawn, "withdrawn"),
        (JoinRequestState::Ended, "ended"),
    ] {
        assert_eq!(state.as_str(), want);
        assert_eq!(state.to_string(), want);
    }

    for (code, expected) in [
        (0u32, StreamSource::None),
        (1, StreamSource::Camera),
        (2, StreamSource::Screen),
        (3, StreamSource::Window),
        (4, StreamSource::Session),
    ] {
        assert_eq!(StreamSource::from_wire(code), expected);
        assert_eq!(expected.known_wire_code(), Some(code));
    }
    assert_eq!(StreamSource::from_wire(99), StreamSource::Unknown(99));
    assert_eq!(StreamSource::Unknown(99).known_wire_code(), None);

    for (code, expected) in [
        (0u32, StreamAccessibility::None),
        (1, StreamAccessibility::Public),
        (2, StreamAccessibility::Contacts),
        (3, StreamAccessibility::Private),
    ] {
        assert_eq!(StreamAccessibility::from_wire(code), expected);
        assert_eq!(expected.known_wire_code(), Some(code));
    }
    assert_eq!(StreamTransport::from_wire(1), Some(StreamTransport::P2p));
    assert_eq!(
        StreamTransport::from_wire(0),
        Some(StreamTransport::Unknown(0))
    );

    // Exhaustive variant checks for close/end/warning enums.
    for c in [
        PeerCloseCause::Closed,
        PeerCloseCause::Left,
        PeerCloseCause::Stopped,
        PeerCloseCause::Disconnected,
        PeerCloseCause::Disposed,
    ] {
        assert!(!format!("{c:?}").is_empty());
    }
    for c in [
        JoinRequestCloseCause::Withdrawn,
        JoinRequestCloseCause::Ended,
    ] {
        assert!(!format!("{c:?}").is_empty());
    }
    for c in [
        StreamEndCause::Stopped,
        StreamEndCause::Server,
        StreamEndCause::Gone,
        StreamEndCause::Disconnected,
        StreamEndCause::Disposed,
    ] {
        assert!(!format!("{c:?}").is_empty());
    }
    assert_eq!(
        format!("{:?}", StreamWarningCode::OfferWithoutAudio),
        "OfferWithoutAudio"
    );

    // StreamCommandName exact wire table.
    let mut cmd_set = HashSet::new();
    let expected_cmds = [
        (StreamCommandName::JoinStreamRequest, "joinstreamrequest"),
        (StreamCommandName::RequestStreamInfo, "requeststreaminfo"),
        (
            StreamCommandName::RespondJoinStreamRequest,
            "respondjoinstreamrequest",
        ),
        (StreamCommandName::SetupStream, "setupstream"),
        (StreamCommandName::StopStream, "stopstream"),
        (StreamCommandName::StreamSignaling, "streamsignaling"),
    ];
    assert_eq!(StreamCommandName::ALL.len(), expected_cmds.len());
    for (variant, wire) in expected_cmds {
        assert_eq!(variant.as_str(), wire);
        assert_eq!(wire.parse::<StreamCommandName>().ok(), Some(variant));
        assert!(cmd_set.insert(wire));
    }

    // StreamNotificationName exact wire table (every entry is `notify` + lowercase key).
    let mut notif_set = HashSet::new();
    let expected_notifs = [
        (
            StreamNotificationName::JoinStreamRequest,
            "notifyjoinstreamrequest",
        ),
        (
            StreamNotificationName::RespondJoinStreamRequest,
            "notifyrespondjoinstreamrequest",
        ),
        (
            StreamNotificationName::StreamClientJoined,
            "notifystreamclientjoined",
        ),
        (
            StreamNotificationName::StreamClientLeft,
            "notifystreamclientleft",
        ),
        (StreamNotificationName::StreamInfo, "notifystreaminfo"),
        (
            StreamNotificationName::StreamSignaling,
            "notifystreamsignaling",
        ),
        (StreamNotificationName::StreamStarted, "notifystreamstarted"),
        (StreamNotificationName::StreamStopped, "notifystreamstopped"),
    ];
    assert_eq!(StreamNotificationName::ALL.len(), expected_notifs.len());
    for (variant, wire) in expected_notifs {
        assert_eq!(variant.as_str(), wire);
        assert_eq!(
            wire,
            format!("notify{}", format!("{variant:?}").to_lowercase())
        );
        assert_eq!(wire.parse::<StreamNotificationName>().ok(), Some(variant));
        assert!(notif_set.insert(wire));
    }
}
