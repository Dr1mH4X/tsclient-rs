# Examples

[Back to README](../README.md)

## Quick Start

```rust
use std::sync::Arc;
use tsclient_rs::*;

#[tokio::main]
async fn main() -> Result<(), tsclient_rs::Error> {
    let identity = generateIdentity(8);

    let mut client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "MyBot".to_string(),
        ClientOptions::default(),
    );

    client.on_text_message(Arc::new(|event| {
        if let Event::TextMessage(ref msg) = event {
            println!("Received: {}", msg.message);
        }
    }));

    // Per-client state changes (mute, away, groups) arrive as events, so a
    // consumer never has to poll the view.
    client.on_client_updated(Arc::new(|event| {
        if let Event::ClientUpdated(ev) = event {
            if ev.changes.input_muted == Patch::Set(true) {
                let name = ev
                    .current
                    .as_ref()
                    .map(|c| c.nickname.as_str())
                    .unwrap_or("unknown");
                println!("{name} (clid={}) muted their microphone", ev.id);
            }
        }
    }));

    client.connect().await?;
    client.wait_connected(None).await?;
    client.wait_view_ready(None).await?;
    println!("Connected, CLID: {}", client.client_id());

    // The welcome view is available even when the server denies an explicit
    // channellist or clientlist command to a guest.
    let channels = client.channels();
    let clients = client.clients();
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
    let identity = generateIdentity(8);
    let mut client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "MyBot".to_string(),
        ClientOptions::default(),
    );

    // Receive voice data
    client.on_voice_data(Arc::new(|event| {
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
    }));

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

// Generate a new identity with security level 8
let identity = generateIdentity(8);

// Export to string for persistent storage
let exported = identity.export_string();

// Import from a previously exported string
let restored = identityFromString(&exported);

// Get UID from public key (SHA-1 default for TS3; SHA-256 for TS6)
let ts3_uid = getUidFromPublicKey(&identity.public_key);
let ts6_uid = identity.uid(UidAlgorithm::Sha256);

// After connecting, `client.uid()` automatically uses the server's UID algorithm:
// let caps = client.server_capabilities();
// let active_uid = client.uid();
```

## Command Examples

```rust
use tsclient_rs::*;

// Send text message (target_mode: 1=private, 2=channel, 3=server)
sendTextMessage(&client, 1, target_client_id, "Hello!").await?;

// Move client to a channel
clientMove(&client, clid, channel_id, "").await?;

// Poke a client
poke(&client, clid, "Wake up!").await?;

// Kick a client
clientKick(&client, clid, KickReason::Server, "Goodbye").await?;

// Ban a client (duration_ms=None or Some(0) for permanent)
let ban_ids = banClient(
    &client,
    clid,
    &BanClientOptions {
        duration_ms: Some(3_600_000),
        reason: Some("Spamming".into()),
    },
).await?;

// List all channels (defaults to -topic -flags -voice -limits -icon -secondsempty -banners)
let channels = listChannels(&client, ChannelListOptions::default()).await?;

// List server & channel groups (or read cached groups from view via client.server_groups())
let server_groups = listServerGroups(&client).await?;
let channel_groups = listChannelGroups(&client).await?;

// Get detailed channel configuration (includes description)
let channel_info = getChannelInfo(&client, channel_id).await?;

// Fetch only a channel's description via channelgetdescription
let description = getChannelDescription(&client, channel_id).await?;

// Subscribe / unsubscribe channels explicitly (never auto-called on welcome)
subscribeChannel(&client, channel_id).await?;
unsubscribeChannel(&client, channel_id).await?;
subscribeAllChannels(&client).await?;
unsubscribeAllChannels(&client).await?;

// List online clients with optional flags (default includes `-uid`)
let clients = listClients(&client, ClientListOptions::default()).await?;

// Search online clients by nickname substring
let matches = findClients(&client, "Alice", ClientFindOptions::default()).await?;

// Cross-channel lookup by clid or uid
let uid_info = getClientUidInfoById(&client, clid).await?;
let sessions = getClientIds(&client, &uid_info.uid).await?;

// Get detailed client info
let info = getClientInfo(&client, clid).await?;

// Execute raw command with response
let response = client.exec_command_with_response("serverconnectinfo", 5000).await?;

// Build and execute custom protocol command with automatic parameter escaping
client.send_raw_command("requeststreaminfo", &[("clid", "42")]).await?;

// Fire-and-forget command
client.send_command_no_wait("clientupdate").await?;

// Send plugin command (target: CurrentChannel=0, Server=1, Client=2)
sendPluginCommand(
    &client,
    "my_plugin",
    "payload_data",
    PluginCommandTarget::CurrentChannel,
    None,
).await?;

// Send private plugin command to a specific client
sendPluginCommand(
    &client,
    "my_plugin",
    "private_data",
    PluginCommandTarget::Client,
    Some(clid),
).await?;
```

## Plugin Command Listening

```rust
use std::sync::Arc;
use tsclient_rs::*;

client.on_plugin_command(Arc::new(|event| {
    if let Event::PluginCommand(ref cmd) = event {
        println!(
            "Plugin command '{}' from {} (clid={}, uid={}): {}",
            cmd.name, cmd.invoker_name, cmd.invoker_id, cmd.invoker_uid, cmd.data
        );
    }
}));
```

## Channel Events

```rust
use std::sync::Arc;
use tsclient_rs::*;

client.on_channel_created(Arc::new(|event| {
    if let Event::ChannelCreated(ref ev) = event {
        println!(
            "channel {} '{}' created under {} by {} (topic={:?})",
            ev.channel_id, ev.channel.name, ev.parent_id, ev.invoker_name, ev.channel.topic
        );
    }
}));
client.on_channel_edited(Arc::new(|event| {
    if let Event::ChannelEdited(ref ev) = event {
        if let Patch::Set(ref topic) = ev.changes.topic {
            println!("channel {} topic updated to '{topic}'", ev.channel_id);
        }
    }
}));
client.on_channel_deleted(Arc::new(|event| {
    if let Event::ChannelDeleted(ref ev) = event {
        let name = ev.previous.as_ref().map(|c| c.name.as_str()).unwrap_or("?");
        println!("channel {} '{}' deleted by {}", ev.channel_id, name, ev.invoker_name);
    }
}));
client.on_client_chat_composing(Arc::new(|event| {
    if let Event::ClientChatComposing(ref ev) = event {
        println!("client {} ({}) is typing a private message", ev.client_id, ev.uid);
    }
}));
```

## OpenProtocol (`open-protocol` feature)

Run the full example: `cargo run --example open_protocol_bot --features open-protocol`

```rust
use tsclient_rs::open_protocol::{
    BotCommand, BotCommandList, ClientKind, OpenProtocolConfig, OpenProtocolHandle, PeerIdentity,
};
use tsclient_rs::{Client, ClientOptions, generateIdentity};

let mut client = Client::new(
    generateIdentity(8),
    "127.0.0.1:9987".to_string(),
    "OpenProtocolBot".to_string(),
    ClientOptions::default(),
);

let config = OpenProtocolConfig::new(PeerIdentity::new(
    ClientKind::Bot,
    "ExampleBot",
    env!("CARGO_PKG_VERSION"),
))
.with_commands(
    BotCommandList::new(vec![BotCommand::new("ping", "Ping bot")]).with_prefix("!"),
);

let open_protocol = OpenProtocolHandle::attach(&client, config);
client.connect().await?;
client.wait_connected(None).await?;
```

## File Transfer Example

```rust
use std::io::Cursor;

// Initialize file upload
let upload_info = client.file_transfer_init_upload(
    channel_id,      // Channel ID
    "/path/to/file", // Server path
    "",              // Password (empty if none)
    file_size,       // File size
    true,            // Overwrite existing file
).await?;

// Upload file data
let file_data = std::fs::read("local_file.txt")?;
let cursor = Cursor::new(file_data);
uploadFileData("127.0.0.1", &upload_info, cursor).await?;

// Initialize file download
let download_info = client.file_transfer_init_download(
    channel_id,
    "/path/to/file",
    "",
).await?;

// Download file data
let mut output = Vec::new();
downloadFileData("127.0.0.1", &download_info, &mut output).await?;

// Delete server file
fileTransferDeleteFile(&client, channel_id, "/path/to/file", "").await?;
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
        platform: Some("Linux".into()),
        reconnect: Some(ReconnectOptions::default()),
        ..Default::default()
    },
);

client.on_connected(Arc::new(|event| {
    if let Event::Connected(c) = event {
        println!("connected (reconnected={})", c.reconnected);
    }
}));
client.on_disconnected(Arc::new(|event| {
    if let Event::Disconnected(d) = event {
        println!(
            "disconnected (error={:?}, will_reconnect={})",
            d.error, d.will_reconnect
        );
    }
}));
```

## Middleware

```rust
use tsclient_rs::*;

struct LogMiddleware;

impl CommandMiddleware for LogMiddleware {
    fn wrap(&self, next: CommandHandler) -> CommandHandler {
        Arc::new(move |cmd: String| {
            println!(">> {cmd}");
            let next = next.clone();
            Box::pin(async move { next(cmd).await })
        })
    }
}

client.use_command_middleware(vec![Box::new(LogMiddleware)]);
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

Use `client.list_permissions()` for the full server permission catalog, or `client.get_own_permission("i_client_move_power")` / `client.get_own_permissions(&[...])` for the effective permissions of the current connection. For server groups, channel groups, channels, clients, and channel clients, pass a unified `PermissionKey` (`u32` or `&str`) to add, delete, or query:

```rust
use tsclient_rs::*;

// Query the catalog and own effective permissions
let catalogue = client.list_permissions().await?;
let own = client.get_own_permission("i_client_talk_power").await?;

// Set permissions on a server group in bulk and read back the named list
client
    .add_server_group_permissions(
        6,
        &[ServerGroupPermissionValue::new("i_client_talk_power", 75, false, false)],
        BatchOptions { continue_on_error: true },
    )
    .await?;
let perms = client
    .list_server_group_permissions(6, PermissionListOptions { permsid: true })
    .await?;

// Page through the offline client database
let mut pager = client.iterate_client_database(PagingOptions::default())?;
while let Some(entry) = pager.next().await? {
    println!("cldbid={} nick={}", entry.database_id, entry.nickname);
}

// Create a privilege key and a temp password with custom properties
let token = client
    .add_privilege_key(
        &PrivilegeKeyOptions::server_group(6)
            .with_description("Admin invite")
            .with_custom_set(vec![CustomProperty {
                ident: "account".into(),
                value: "ops-1".into(),
            }]),
    )
    .await?;
client
    .add_temp_password(&TempPasswordOptions {
        password: "guest-pass".into(),
        description: "Temporary access".into(),
        duration_ms: 3_600_000,
        target_channel_id: Some(1),
        target_channel_password: None,
    })
    .await?;

// Read server logs and the offline mailbox
let log_page = client
    .view_log(LogViewOptions {
        lines: Some(20),
        reverse: true,
        instance: false,
        begin_pos: None,
    })
    .await?;
let inbox = client.list_messages().await?;
```

`Error::ServerError` exposes the server's `extra_message` (use `flood_wait_ms(&err)` to parse the 524 wait in milliseconds). The command runner handles flood rejections that include a wait; timeouts and rejections without a wait return directly and never resend a command whose result is unknown.

## TS6 screen-sharing control plane (`stream` feature)

The library owns control commands and SDP/ICE pass-through; the caller's WebRTC stack owns media. Two runnable examples use the `webrtc` crate and need the `stream-example` feature:

- [`examples/stream_publish.rs`](../examples/stream_publish.rs): VP8 IVF publisher, handles watch requests, answers, ICE, and stream end.
- [`examples/stream_watch.rs`](../examples/stream_watch.rs): viewer, prints tracks and RTP packet counts.

```sh
ffmpeg -f avfoundation -framerate 30 -i "1:none" -t 30 \
  -c:v libvpx -b:v 5M -f ivf /tmp/screen.ivf
STREAM_IVF=/tmp/screen.ivf TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_publish --features stream-example
TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_watch --features stream-example
```

The publisher creates the offer first, then accepts requests. Video MID is 0, audio MID is 1, and `m=audio` is always present:

```rust
use tsclient_rs::stream::{PeerEvent, PublishOptions, PublishedStreamEvent};

# async fn demo(streams: tsclient_rs::stream::Streams, offer_sdp: String)
#     -> Result<(), tsclient_rs::stream::StreamError> {
let published = streams.publish(PublishOptions::new("Desktop")).await?;
let mut requests = published.subscribe();
if let Some(PublishedStreamEvent::Request(request)) = requests.recv().await {
    let peer = request.accept(&offer_sdp, "join").await?;
    let mut events = peer.subscribe();
    while let Some(event) = events.recv().await {
        match event {
            PeerEvent::Answer(sdp) => { /* set_remote_description */ }
            PeerEvent::Candidate(candidate) => { /* add_ice_candidate */ }
            PeerEvent::Closed(_) => break,
            _ => {}
        }
    }
}
# Ok(())
# }
```

Read the viewer's initial offer with `view.offer()`, pass a generated answer to `view.answer()`, and trickle local ICE after the answer is sent.

The escaped UTF-8 byte length is checked against the 9,150-byte limit before sending; exceeding it returns `StreamPayloadTooLargeError`. A missing `m=audio` emits an `OfferWithoutAudio` warning but still sends. After `client_is_streaming` clears, the client waits 2 seconds for `notifystreamstopped`; a new stream that arrives meanwhile cancels the cleanup, and the local `clid` and locally published streams are never cleaned. Full contract and media constraints: [TS6 screen sharing](stream.md).
