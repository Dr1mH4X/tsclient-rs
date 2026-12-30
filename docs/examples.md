# Examples

[Back to README](../README.md)

## Quick Start

```rust
use std::sync::Arc;
use tsclient_rs::*;

#[tokio::main]
async fn main() -> Result<(), tsclient_rs::Error> {
    let identity = generate_identity(8, None).await?;

    let mut client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "MyBot".to_string(),
        ClientOptions::default(),
    )?;

    client.on(
        EventName::TextMessage,
        Arc::new(|event| {
            if let Event::TextMessage(ref msg) = event {
                println!("Received: {}", msg.message);
            }
        }),
    );

    // Per-client state changes (mute, away, groups) arrive as events, so a
    // consumer never has to poll the view.
    client.on(
        EventName::ClientUpdated,
        Arc::new(|event| {
            if let Event::ClientUpdated(ev) = event {
                if ev.changes.input_muted == Patch::Set(true) {
                    println!("client (clid={}) muted their microphone", ev.id);
                }
            }
        }),
    );

    client.connect().await?;
    client.wait_connected(None).await?;
    let view = client.view();
    view.when_ready(None).await?;
    println!("Connected, CLID: {}", client.client_id());

    // The welcome view is available even when the server denies an explicit
    // channellist or clientlist command to a guest.
    let channels = view.channels();
    let clients = view.clients();
    println!(
        "{} channels, {} visible clients",
        channels.len(),
        clients.len()
    );

    // Live client state: `None` means the server has not reported the flag
    // yet, `Some(false)` means it reported the flag as off.
    for entry in &clients {
        match entry.input_muted {
            Some(true) => println!("{} has their microphone muted", entry.nickname),
            Some(false) => println!("{} can speak", entry.nickname),
            None => {}
        }
    }

    client.disconnect().await?;

    Ok(())
}
```

## Voice I/O

```rust
use std::sync::Arc;
use tsclient_rs::*;

#[tokio::main]
async fn main() -> Result<(), tsclient_rs::Error> {
    let identity = generate_identity(8, None).await?;
    let mut client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "MyBot".to_string(),
        ClientOptions::default(),
    )?;

    // Receive voice data
    client.on(
        EventName::VoiceData,
        Arc::new(|event| {
            if let Event::VoiceData(ref vd) = event {
                println!(
                    "Voice from client {} (session {}), seq: {}, codec: {}, whisper: {}, bytes: {}, at: {:?}",
                    vd.client_id,
                    vd.session,
                    vd.seq,
                    vd.codec,
                    vd.whisper,
                    vd.data.len(),
                    vd.received_at,
                );
                // vd.data contains Opus-encoded audio frames (empty on end-of-speech tail frame)
            }
        }),
    );

    client.connect().await?;
    client.wait_connected(None).await?;

    // Send voice data (Opus encoded; max 484 bytes per frame)
    let opus_frame: Vec<u8> = vec![/* Opus-encoded audio data */];
    client.send_voice(opus_frame.clone(), 4)?; // codec 4 = Opus Voice, 5 = Opus Music

    // Send direct whisper to specific channels (max 255) and/or clients (max 32)
    client.send_whisper(
        &opus_frame,
        &WhisperTargets {
            clients: vec![7],
            channels: vec![1],
        },
        4,
    )?;

    // Send group whisper (ServerGroup / ChannelGroup / ChannelCommander / AllClients)
    client.send_group_whisper(
        &opus_frame,
        GroupWhisperTarget::server_group(GroupWhisperScope::AllChannels, 6),
        4,
    )?;

    client.disconnect().await?;
    Ok(())
}
```

## Identity

```rust
use tsclient_rs::*;

// Generate a new identity with security level 8 (async, or `generate_identity_sync(8)?`)
let identity = generate_identity(8, None).await?;

// Export to string for persistent storage (`base64(private_key):offset`)
let exported = identity.export();

// Import from a previously exported string
let restored = identity_from_string(&exported)?;

// Get UID from public key (SHA-1 for TS3; SHA-256 for TS6)
let ts3_uid = uid_from_public_key(identity.public_key(), UidAlgorithm::Sha1);
let ts6_uid = identity.uid(UidAlgorithm::Sha256);

// After connecting, `client.uid()` automatically uses the server's UID algorithm:
// let caps = client.server_capabilities();
// let active_uid = client.uid();
```

## Command Examples

```rust
use tsclient_rs::*;

// Send text messages (private, channel, or server)
send_private_message(&client, target_client_id, "Hello!", None).await?;
send_channel_message(&client, "Hello channel!", None).await?;
send_server_message(&client, "Hello server!", None).await?;

// Move client to a channel
move_client(&client, clid, channel_id, &ClientMoveOptions::default(), None).await?;

// Poke a client
poke_client(&client, clid, "Wake up!", None).await?;

// Kick a client
kick_client(
    &client,
    clid,
    KickReason::Server,
    &ClientKickOptions {
        reason_message: Some("Goodbye".into()),
    },
    None,
)
.await?;

// Ban a client (duration_ms=None or Some(0) for permanent)
let ban_ids = ban_client(
    &client,
    clid,
    &BanClientOptions {
        duration_ms: Some(3_600_000),
        reason: Some("Spamming".into()),
    },
    None,
)
.await?;

// List all channels (sends -topic -flags -voice -limits -icon -secondsempty -banners)
let channels = list_channels(&client, None).await?;

// List server & channel groups (or read cached groups from client.view().server_groups())
let server_groups = list_server_groups(&client, None).await?;
let channel_groups = list_channel_groups(&client, None).await?;

// Get detailed channel configuration (includes description)
let channel_info = get_channel_info(&client, channel_id, None).await?;

// Fetch only a channel's description via channelgetdescription
let description = get_channel_description(&client, channel_id, None).await?;

// Subscribe / unsubscribe channels explicitly (never auto-called on welcome)
subscribe_channel(&client, channel_id, None).await?;
unsubscribe_channel(&client, channel_id, None).await?;
subscribe_all_channels(&client, None).await?;
unsubscribe_all_channels(&client, None).await?;

// List online clients with optional flags (default includes `-uid`)
let clients = list_clients(&client, ClientListOptions::default(), None).await?;

// Search online clients by nickname substring
let matches = find_clients(&client, "Alice", ClientFindOptions::default(), None).await?;

// Cross-channel lookup by clid or uid
let uid_info = get_client_uid_info_by_id(&client, clid, None).await?;
let sessions = get_client_ids(&client, &uid_info.uid, None).await?;

// Get detailed raw client properties (`clientinfo`)
let props = get_client_properties(&client, clid, None).await?;

// Execute a raw command line with custom timeout
let response = client
    .exec_with_options(
        "serverconnectinfo",
        Some(CommandOptions {
            timeout_ms: Some(5_000),
            ..Default::default()
        }),
    )
    .await?;

// Build and execute a structured protocol command with automatic parameter escaping
client
    .send(
        CommandRequest::new("requeststreaminfo").param("clid", 42),
        None,
    )
    .await?;

// Fire-and-forget command
client.exec_no_wait("clientupdate", None).await?;

// Send plugin command (target: CurrentChannel, Server, or Client(clid))
send_plugin_command(
    &client,
    "my_plugin",
    "payload_data",
    PluginCommandTarget::CurrentChannel,
    None,
)
.await?;

// Send private plugin command to a specific client
send_plugin_command(
    &client,
    "my_plugin",
    "private_data",
    PluginCommandTarget::Client(clid),
    None,
)
.await?;
```

## Plugin Command Listening

```rust
use std::sync::Arc;
use tsclient_rs::*;

client.on(
    EventName::PluginCommand,
    Arc::new(|event| {
        if let Event::PluginCommand(ref cmd) = event {
            println!(
                "Plugin command '{}' from {} (clid={}, uid={}): {}",
                cmd.name, cmd.invoker_name, cmd.invoker_id, cmd.invoker_uid, cmd.data
            );
        }
    }),
);
```

## Channel Events

```rust
use std::sync::Arc;
use tsclient_rs::*;

client.on(
    EventName::ChannelCreated,
    Arc::new(|event| {
        if let Event::ChannelCreated(ref ev) = event {
            println!(
                "channel {} created under {} by {} (name={:?})",
                ev.channel_id, ev.parent_id, ev.invoker_name, ev.changes.name
            );
        }
    }),
);
client.on(
    EventName::ChannelEdited,
    Arc::new(|event| {
        if let Event::ChannelEdited(ref ev) = event {
            if let Some(ref topic) = ev.changes.topic {
                println!("channel {} topic updated to '{topic}'", ev.channel_id);
            }
        }
    }),
);
client.on(
    EventName::ChannelDeleted,
    Arc::new(|event| {
        if let Event::ChannelDeleted(ref ev) = event {
            let name = ev.previous.as_ref().map(|c| c.name.as_str()).unwrap_or("?");
            println!("channel {} '{}' deleted by {}", ev.channel_id, name, ev.invoker_name);
        }
    }),
);
client.on(
    EventName::ClientChatComposing,
    Arc::new(|event| {
        if let Event::ClientChatComposing(ref ev) = event {
            println!("client {} ({}) is typing a private message", ev.client_id, ev.uid);
        }
    }),
);
```

## OpenProtocol (`open-protocol` feature)

See [`examples/open_protocol_bot.rs`](../examples/open_protocol_bot.rs) (`cargo run --example open_protocol_bot --features open-protocol`) and [OpenProtocol spec](open-protocol.md).

## File Transfer Example

```rust
use std::io::Cursor;
use tsclient_rs::*;

// One-shot upload / download (uses client.remote_host() by default)
let file_data = std::fs::read("local_file.txt")?;
upload_file(
    &client,
    channel_id,
    "/path/to/file",
    file_data.clone(),
    &UploadFileOptions {
        overwrite: true,
        ..Default::default()
    },
)
.await?;
let downloaded = download_file(
    &client,
    channel_id,
    "/path/to/file",
    DownloadFileOptions::default(),
)
.await?;

// Or run negotiation and TCP data transfer manually
let upload_info = init_file_upload(
    &client,
    channel_id,
    "/path/to/file",
    file_data.len() as u64,
    &FileUploadOptions {
        overwrite: true,
        ..Default::default()
    },
)
.await?;
upload_file_data(
    "127.0.0.1",
    &upload_info,
    Cursor::new(file_data),
    &FileTransferOptions::default(),
)
.await?;

let download_info = init_file_download(
    &client,
    channel_id,
    "/path/to/file",
    &FileDownloadOptions::default(),
)
.await?;
let mut output = Vec::new();
download_file_data(
    "127.0.0.1",
    &download_info,
    &mut output,
    &FileTransferOptions::default(),
)
.await?;

// Delete server file
delete_file(
    &client,
    channel_id,
    &["/path/to/file".to_string()],
    &FileOptions::default(),
)
.await?;
```

## Options

```rust
let mut client = Client::new(
    identity,
    "ts.example.com".to_string(),
    "MyBot".to_string(),
    ClientOptions {
        server_password: Some("secret".into()),
        default_channel: Some("Lobby".into()),
        privilege_key: Some("one-time-token".into()),
        meta_data: Some("bot-v1".into()),
        client_version: Some(versions::Windows_3_X_X_5680278000.into()),
        reconnect: Some(ReconnectOptions::default()),
        ..Default::default()
    },
)?;

client.on(
    EventName::Connected,
    Arc::new(|event| {
        if let Event::Connected(c) = event {
            println!("connected (reconnected={})", c.reconnected);
        }
    }),
);
client.on(
    EventName::Disconnected,
    Arc::new(|event| {
        if let Event::Disconnected(d) = event {
            println!(
                "disconnected (error={:?}, will_reconnect={})",
                d.error, d.will_reconnect
            );
        }
    }),
);
```

## Middleware

Install `command_middleware` (typed `CommandRequest`), `line_middleware` (encoded `CommandLine`), or `event_middleware` on `ClientOptions` when constructing `Client`:

```rust
use std::sync::Arc;
use tsclient_rs::*;

struct LogMiddleware;

impl LineMiddleware for LogMiddleware {
    fn wrap(&self, next: LineSender) -> LineSender {
        Arc::new(move |line: CommandLine, options: LineOptions| {
            println!(">> {}", line.text);
            let next = Arc::clone(&next);
            Box::pin(async move { next(line, options).await })
        })
    }
}

let client = Client::new(
    identity,
    "127.0.0.1:9987".to_string(),
    "MyBot".to_string(),
    ClientOptions {
        line_middleware: vec![Box::new(LogMiddleware)],
        ..Default::default()
    },
)?;
```

## Read-only channel icon debugging

`examples/channel_icons.rs` reads channel icon IDs from the welcome view and downloads each unique custom icon; it does not upload files or modify the server. The server address and output directory come from environment variables, and no identity private key is stored.

```sh
TS_ICON_SERVER=127.0.0.1:9987 \
TS_ICON_OUTPUT_DIR=/tmp/channel-icons \
cargo run --example channel_icons
```

File transfer reuses the current connection host (`client.remote_host()`) by default; set `TS_ICON_HOST` to override `AvatarTransferOptions.host`. The example caps `max_size` at 1 MiB.

## Reading server permissions and managing them

Use `list_permissions(&client, None)` for the full server permission catalog, or `get_own_permission(&client, "i_client_move_power", None)` / `get_own_permissions(&client, &[...], None)` for the effective permissions of the current connection. For server groups, channel groups, channels, clients, and channel clients, pass a unified `PermissionKey` (`u32` or `&str`) to add, delete, or query:

```rust
use tsclient_rs::*;

// Query the catalog and own effective permissions
let catalogue = list_permissions(&client, None).await?;
let own = get_own_permission(&client, "i_client_talk_power", None).await?;

// Set permissions on a server group in bulk and read back the list
add_server_group_permissions(
    &client,
    6,
    &[ServerGroupPermissionValue::new("i_client_talk_power", 75, false, false)],
    BatchOptions { continue_on_error: true },
    None,
)
.await?;
let perms = list_server_group_permissions(&client, 6, None).await?;

// Page through the offline client database
let mut pager = iterate_client_database(&client, PagingOptions::default(), None)?;
while let Some(entry) = pager.next().await? {
    println!("cldbid={} nick={}", entry.database_id, entry.nickname);
}

// Create a privilege key and a temp password with custom properties
let token = add_privilege_key(
    &client,
    &PrivilegeKeyOptions::server_group(6)
        .with_description("Admin invite")
        .with_custom_set(vec![CustomProperty {
            ident: "account".into(),
            value: "ops-1".into(),
        }]),
    None,
)
.await?;
add_temp_password(
    &client,
    &TempPasswordOptions {
        password: "guest-pass".into(),
        description: "Temporary access".into(),
        duration_ms: 3_600_000,
        target_channel_id: Some(1),
        target_channel_password: None,
    },
    None,
)
.await?;

// Read server logs and the offline mailbox
let log_page = view_log(
    &client,
    LogViewOptions {
        lines: Some(20),
        reverse: true,
        instance: false,
        begin_pos: None,
    },
    None,
)
.await?;
let inbox = list_messages(&client, None).await?;
```

`Error::ServerError` exposes the server's `extra_message` (use `flood_wait_ms(&err)` to parse the `524` wait in milliseconds). `ErrorCode::ClientIsFlooding` (`524`) rejects immediately without auto-retry; callers decide whether to sleep and retry.

## TS6 screen-sharing control plane (`stream` feature)

See [`examples/stream_publish.rs`](../examples/stream_publish.rs) and [`examples/stream_watch.rs`](../examples/stream_watch.rs) (`--features stream-example`), plus [TS6 screen sharing](stream.md) for run commands and media constraints.
