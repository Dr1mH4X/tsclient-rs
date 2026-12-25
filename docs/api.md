# API Reference

[Back to README](../README.md)

## Client Lifecycle

| Method                                     | Description                              |
| ------------------------------------------ | ---------------------------------------- |
| `Client::new(identity, addr, name, opts?)` | Create a new client                      |
| `client.connect()`                         | Validate address, establish UDP transport, and await handshake (`initserver`) completion |
| `client.wait_connected(signal?)`           | Return immediately if connected, or block until the handshake completes or fails |
| `client.session()`                         | Monotonic count of completed connection sessions (`u64`, matches `VoiceData.session`) |
| `client.server_capabilities()`             | Structured `ServerCapabilities` learned from `initserver` (`family`, `uid_algorithm`, `extensions`, etc.) |
| `client.uid()`                             | This client's `client_unique_identifier` using the connected server's UID hash (SHA-1 on TS3, SHA-256 on TS6) |
| `client.address()`                         | Raw server address passed to `Client::new` before DNS/SRV/TSDNS resolution (`&str`) |
| `client.remote_host()`                     | Resolved bare host of the active connection (`Option<String>`), or `None` when not connected |
| `client.wait_view_ready(signal?)`          | Block until `channellistfinished` completes the view (`ViewStatus::Live`) |
| `client.view_status()`                     | Get view lifecycle state (`ViewStatus::{Empty, Loading, Live, Stale}`) |
| `client.view_revision()`                   | Get monotonic view revision (`u64`, never resets across reconnects) |
| `client.channels()`                        | Get channel tree in server preorder (`Vec<ChannelInfo>`) |
| `client.channel(id)`                       | Look up a channel in the view (`Option<ChannelInfo>`) |
| `client.children(parent_id)`               | Get direct child channels in server sibling order (`0` for top-level) |
| `client.channel_path(id)`                  | Get channel path from root to `id` (`Vec<ChannelInfo>`) |
| `client.clients()`                         | Get all known online clients in the view roster (`Vec<ClientInfo>`) |
| `client.client(id)`                        | Look up a client by `clid` in the view roster (`Option<ClientInfo>`) |
| `client.clients_in(channel_id)`            | Get all visible clients in a channel (`Vec<ClientInfo>`) |
| `client.self_client()`                     | Get this client's roster entry (`Option<ClientInfo>`) |
| `client.server_groups()`                   | Get cached server group definitions in server row order (`Vec<ServerGroup>`) |
| `client.server_group(id)`                  | Look up a server group by `sgid` (`Option<ServerGroup>`) |
| `client.channel_groups()`                  | Get cached channel group definitions in server row order (`Vec<ChannelGroup>`) |
| `client.channel_group(id)`                 | Look up a channel group by `cgid` (`Option<ChannelGroup>`) |
| `client.groups_loaded()`                   | True once both `notifyservergrouplist` and `notifychannelgrouplist` arrived for this session |
| `client.current_nickname()`                | Get effective nickname (synced with server renames on self enter/update) |
| `client.server_info()`                     | Get cached virtual server snapshot (`Option<ServerInfo>`) |
| `client.disconnect()`                      | Gracefully disconnect (awaits bg tasks)  |
| `client.status()`                          | Get current `ClientStatus`               |
| `client.client_id()`                       | Get assigned client ID on the server     |
| `client.channel_id()`                      | Get current channel ID                   |
| `client.traffic_snapshot()`                | Get per-class packet/byte/bandwidth counters (`TrafficSnapshot`) |
| `client.round_trip()`                      | Get keepalive RTT mean & deviation in ms (`Option<RoundTrip>`) |
| `client.packet_loss()`                     | Get estimated S2C packet loss fractions (`Option<PacketLoss>`) |

## Events

| Method                                    | Description                        |
| ----------------------------------------- | ---------------------------------- |
| `client.on_connected(handler)`            | Fires when connected (`Event::Connected(ConnectedEvent { reconnected })`) |
| `client.on_disconnected(handler)`         | Fires on disconnect (`Event::Disconnected(DisconnectedEvent { error, will_reconnect })`) |
| `client.on_text_message(handler)`         | Fires on text messages             |
| `client.on_client_enter(handler)`         | Fires on `notifycliententerview` (`Event::ClientEnter(ClientEnterEvent)`) |
| `client.on_client_leave(handler)`         | Fires on `notifyclientleftview` (`Event::ClientLeave(ClientLeftViewEvent)`) |
| `client.on_client_moved(handler)`         | Fires on `notifyclientmoved` (`Event::ClientMoved(ClientMovedEvent)`) |
| `client.on_client_updated(handler)`       | Fires on `notifyclientupdated` (`Event::ClientUpdated(ClientUpdatedEvent)`) |
| `client.on_client_server_group_added(handler)` | Fires on `notifyservergroupclientadded` (`Event::ClientServerGroupAdded(ClientServerGroupEvent)`) |
| `client.on_client_server_group_removed(handler)` | Fires on `notifyservergroupclientdeleted` (`Event::ClientServerGroupRemoved(ClientServerGroupEvent)`) |
| `client.on_client_channel_group_changed(handler)` | Fires on `notifyclientchannelgroupchanged` (`Event::ClientChannelGroupChanged(ClientChannelGroupChangedEvent)`) |
| `client.on_view_ready(handler)`           | Fires once when `channellistfinished` completes the view (`Event::ViewReady(ViewReadyEvent)`) |
| `client.on_view_changed(handler)`         | Fires when the live/stale view revision advances (`Event::ViewChanged(ViewChangedEvent)`); silent during `Loading` |
| `client.on_server_info_updated(handler)`  | Fires serially when cached `ServerInfo` changes (`Event::ServerInfoUpdated(Box<ServerInfo>)`) |
| `client.on_server_edited(handler)`        | Fires on `notifyserveredited` (`Event::ServerEdited`) |
| `client.on_channel_created(handler)`      | Fires on `notifychannelcreated` (`Event::ChannelCreated(Box<ChannelCreatedEvent>)`) |
| `client.on_channel_edited(handler)`       | Fires on `notifychanneledited` (`Event::ChannelEdited(Box<ChannelEditedEvent>)`) |
| `client.on_channel_moved(handler)`        | Fires on `notifychannelmoved` (`Event::ChannelMoved`) |
| `client.on_channel_deleted(handler)`      | Fires on `notifychanneldeleted` (`Event::ChannelDeleted(Box<ChannelDeletedEvent>)`) |
| `client.on_channel_description_changed(handler)` | Fires on `notifychanneldescriptionchanged` (`Event::ChannelDescriptionChanged`) |
| `client.on_channel_password_changed(handler)` | Fires on `notifychannelpasswordchanged` (`Event::ChannelPasswordChanged`) |
| `client.on_channel_subscribed(handler)`   | Fires on `notifychannelsubscribed` (`Event::ChannelSubscribed`) |
| `client.on_channel_unsubscribed(handler)` | Fires on `notifychannelunsubscribed` (`Event::ChannelUnsubscribed`); the channel's clients (except self) are dropped first |
| `client.on_client_chat_composing(handler)` | Fires on `notifyclientchatcomposing` (`Event::ClientChatComposing(ClientChatComposingEvent)`) |
| `client.on_client_chat_closed(handler)`   | Fires on `notifyclientchatclosed` (`Event::ClientChatClosed(ClientChatClosedEvent)`) |
| `client.on_kicked(handler)`               | Fires on self channel kick (`reason_id=4`), server kick (`reason_id=5`), or server ban (`reason_id=6`) (`Event::Kicked(KickedEvent)`) |
| `client.on_poked(handler)`                | Fires when poked by a client       |
| `client.on_voice_data(handler)`           | Fires serially with `Event::VoiceData(VoiceData)` (incl. `session`, `seq`, `whisper`, `received_at`, and 0-byte end-of-speech tail frames) |
| `client.on_plugin_command(handler)`       | Fires on a plugin command (`send_plugin_command`) |
| `client.on_raw_notification(handler)`     | Fires on unmodeled `notify*` messages (`Event::RawNotification`) |

### View & Client Roster Lifecycle

The channel tree and visible client roster are maintained in a single `ViewStore` matching `teamspeak-js`:

- **Lifecycle (`ViewStatus`)**: starts `Empty`, enters `Loading` on `connect()` (clearing any prior session), transitions to `Live` when `channellistfinished` arrives while connected (building the channel tree, emitting `Event::ViewReady`, and unblocking `wait_view_ready()`), and transitions to `Stale` on disconnect or server removal (retaining the last known channels and clients; `wait_view_ready()` returns `Err(Error::NotConnected)` or `Err(Error::Removed(RemovedError))`). `view_revision()` increases monotonically across mutations and reconnects.
- **Loading silence**: `Event::ViewChanged` is silent during `Empty` and `Loading` (never fired before `ViewReady`); once `Live` or `Stale`, any view mutation emits `Event::ViewChanged` once per packet.
- **7 roster mutation paths**: the client roster is updated only by `notifycliententerview`, `notifyclientmoved`, `notifyclientupdated` (unknown `clid` is never inserted, though the event is still emitted with `current: None`), `notifyclientchannelgroupchanged` (only when the client is currently in `channel_id`), `notifyclientleftview`, `notifychannelunsubscribed` (drops clients in that channel except self), and `connect()` (`reset`). `notifyservergroupclientadded` / `notifyservergroupclientdeleted` emit typed events only and never mutate roster `server_groups`.
- **Self identity & removal**: self `clid` comes strictly from `initserver`'s `aclid` (`1..=u16::MAX`), and `current_nickname()` tracks server renames on self enter/update. Notifications with `clid == 0` are ignored by typed handlers and forwarded as `Event::RawNotification`. Self channel kicks (`reason_id == 4`) emit `Event::Kicked` from `ClientMoved` while staying connected; self server kicks (`reason_id == 5`) and bans (`reason_id == 6`, with `ban_duration_ms`) emit `Event::Kicked` from `ClientLeave`, and any self `ClientLeave` closes the connection with `Error::Removed(RemovedError)`.
- **Ordered serial delivery**: all client events, channel events, `ViewReady`, `ViewChanged`, and `Kicked` share one ordered FIFO serial dispatcher (bounded at 4096 queued items). The view write lock is released before events are enqueued, so calling `client.clients()` / `client.client(id)` / `client.channels()` synchronously inside any event handler never deadlocks and always sees the post-update view.

`ClientInfo` models the full JS `ClientEntry` field set (`id`, `nickname`, `channel_id`, `database_id`, `r#type`, plus 40 optional attributes including `uid`, `server_groups: Option<Vec<u64>>`, `away`, `away_message`, `input_muted`, `output_muted`, `channel_commander`, `talk_power`, `is_requesting_talk`, `talk_requested_at_ms`, `icon_id`, `avatar_hash`, `is_streaming`, etc.). `ClientChanges` uses the three-state `Patch<T>` (`Unchanged` / `Clear` / `Set(T)`) for clearable attributes (`client_icon_id=0`, `client_flag_avatar=`, `client_talk_request=0`, etc.), paired with `apply_client_changes(&info, &changes)`. `ClientUpdatedEvent` provides `id`, `changes`, `invoker_*`, and `current: Option<ClientInfo>`.

Raw notifications (`Event::RawNotification`) are delivered serially per
handler in strict FIFO dispatch order, ensuring sequential delivery of
stateful signaling like WebRTC SDP and ICE candidates. Each handler has
a bounded backlog of 256 items; if a slow handler exceeds capacity, the
queue resets to prevent memory bloat and emits `Event::NotificationOverflow`
so consumers can safely teardown and reconnect.

Channel lifecycle notifications are typed events (mirroring JS `channelCreated`,
`channelEdited`, `channelMoved`, `channelDeleted`, `channelDescriptionChanged`,
`channelPasswordChanged`, `channelSubscribed`, `channelUnsubscribed`) and no
longer fall into `Event::RawNotification`.
They are dispatched after the live view applied the change, so
`client.channels()` / `client.channel(id)` read from a handler already reflect it.
`ChannelCreatedEvent.channel` is the full record built from server defaults overlaid with the notification, and `changes` holds the typed `ChannelChanges` (mergeable via `apply_channel_changes` / `applyChannelChanges`); `ChannelEditedEvent.changes` carries only the properties the edit sent (with `Patch::Clear` when a sentinel clears `icon_id=0`, `seconds_empty=-1`, empty `banner_url`, or empty `uid`), alongside `current: Option<ChannelInfo>` reflecting the merged live channel. The server's answer to `channelgetdescription` (`notifychanneledited` with reason 9 and no invoker) is not an edit: it stays on the raw catch-all. `ChannelDeletedEvent.previous` is the channel as the view held it just before deletion, `None` before the view is `Live` or when it did not hold the channel.

`ChannelInfo` models the full JS `Channel` field set (`id`, `parent_id`, `order`, `name`, separate `topic: Option<String>` and `description: Option<String>`, `password_protected`, `is_default`, `is_permanent`, `is_semi_permanent`, `codec`, `codec_quality`, `max_clients`, `max_family_clients`, `is_max_clients_unlimited`, `is_max_family_clients_unlimited`, `is_max_family_clients_inherited`, `total_clients`, `total_family_clients`, `needed_subscribe_power`, `needed_talk_power`, `icon_id`, TS6 `uid`, `codec_latency_factor`, `is_unencrypted`, `delete_delay_ms`, `name_phonetic`, `is_forced_silence`, `banner_url`, `banner_mode`, `empty_for_ms`, `storage_quota`, `file_path`). Welcome `channellist` rows have their static `total_clients` / `total_family_clients` counts cleared to `None` when `channellistfinished` completes the view.

`ViewStore` also caches `ServerGroup` and `ChannelGroup` definitions automatically from `notifyservergrouplist` and `notifychannelgrouplist` (preserving server row order, skipping `id == 0`, replacing repeated IDs in place, suppressing `ViewChanged` when an identical list arrives, retaining cached groups and `groups_loaded() == true` when `Stale`, and clearing on reconnect `reset`).

`ClientOptions` supports `server_password`, `default_channel`, `default_channel_password`, `privilege_key` (`client_default_token`, consumed once on the first `clientinit` and cleared so reconnects never resend it), `meta_data` (`client_meta_data`, resent on reconnect), custom `version` / `platform` / `version_sign` overrides, and optional `reconnect: Option<ReconnectOptions>` (off by default).

### Optional Built-in Reconnect Loop

Setting `ClientOptions.reconnect = Some(ReconnectOptions::default())` enables automatic exponential-backoff reconnection after an established session drops (manual `connect()` failures are never auto-retried, and an explicit `disconnect()` immediately cancels any active backoff timer and never reconnects):

- **`ReconnectOptions`**: `initial_delay_ms` (default `1_000`), `max_delay_ms` (default `60_000`), `factor` (default `2.0`), `jitter` (default `0.2`), `max_attempts` (default `0` = unlimited), and optional `should_retry: Option<ShouldRetryFn>`. Helpers: `backoff_delay` / `backoffDelay`, `default_client_should_retry` / `defaultClientShouldRetry`, `validate_reconnect_options`.
- **Retry classification (`default_client_should_retry`)**: retries transient transport failures (`ConnectionTimeout`, `ConnectionStalled`, IO/DNS errors), server stop/shutdown removals (`reason_id` 7 / 11), and transient server errors (`521` too many clones); stops on permanent refusals (`AlreadyConnected`, `InvalidAddress`, `PuzzleTooHard`, `RemovedError` server kick/ban `reason_id` 5 / 6, and `ServerError` codes `3329` / `3331` / `1028` / `781` / `2568`).
- **Lifecycle & `ViewStore` coordination**: `Event::Connected(ConnectedEvent { reconnected })` marks whether the reconnect loop established the session; `Event::Disconnected(DisconnectedEvent { error, will_reconnect })` reports the cause (`None` on explicit `disconnect()`) and whether another attempt will follow (`should_retry` is evaluated once per failure). On drop `ViewStore` enters `ViewStatus::Stale`, resets to `ViewStatus::Loading` when the reconnect handshake starts, and returns to `ViewStatus::Live` upon `channellistfinished`.

The channel tree follows the JS `ChannelTree` rules exactly:

- Welcome `channellist` rows are only collected; when `channellistfinished`
  arrives the tree is built from them in arrival order. Siblings are chained by
  the predecessor each names (`channel_order`); a missing or repeated
  predecessor follows in arrival order, an unknown or self parent goes to the
  top level, and channels that are their own ancestors are hung at the top.
- Channel events are applied only once the view is `Live`; ones that
  arrive during the welcome are dispatched but not applied.
- A created channel starts from the server's defaults for a new channel
  (`channel_flag_password=0`, `channel_codec=4`, `channel_icon_id=0`, …) with
  the notification over them, goes after the sibling `channel_order` names (0
  for first, absent or unknown for last), and replaces a channel with the same
  id. An unknown parent is the top level.
- An edit keeps parent and position, except that an edit carrying
  `channel_order` is a move within the parent.
- A move goes after the sibling `order` names (absent is first), with its
  subchannels; an unknown parent is the top level, a parent below the channel
  itself keeps the old parent.
- A delete removes the channel and anything still below it.
- `order` is always derived from position: the id of the previous sibling.
- `notifychannelunsubscribed` drops every client in that channel except this
  client from the view roster (the server does not announce they left).

When the server ends an established session with error 3329 (banned), the
`Disconnected` event carries that `Error::ServerError` as its cause instead of
`None`.

## Commands

| Function                                               | Description                                |
| ------------------------------------------------------ | ------------------------------------------ |
| `sendTextMessage(client, targetMode, targetId, msg)`   | Send a text message and await server acknowledgement |
| `sendPrivateMessage(client, clid, msg)` / `client.send_private_message(clid, msg)` | Send a private text message (`targetmode=1 target=<clid>`) |
| `sendChannelMessage(client, msg)` / `client.send_channel_message(msg)` | Send a text message to the current channel (`targetmode=2`, no `target`) |
| `sendServerMessage(client, msg)` / `client.send_server_message(msg)` | Send a text message to the entire virtual server (`targetmode=3`, no `target`) |
| `clientMove(client, clid, channelId, password?)`       | Move a client to a channel (non-empty `password` is hashed via `hash_password`) |
| `moveClients(client, clids, channelId, opts)` / `client.move_clients(...)` | Batch-move clients (`clientmove`, optional `-continueonerror`, password auto-hashed; empty slice is a no-op) |
| `clientKick(client, clid, reason, reasonmsg)`          | Kick a single client from channel or server (`clientkick`) |
| `kickClients(client, clids, reason, opts)` / `client.kick_clients(...)` | Batch-kick clients (`clientkick`, optional `-continueonerror`; empty slice is a no-op) |
| `muteClients(client, clids)` / `unmuteClients(client, clids)` | Locally mute/unmute one or more clients' voice (`clientmute` / `clientunmute`; empty slice is a no-op) |
| `updateClient(client, props)` / `client.update_client(&props)` | Typed self-property update (`clientupdate` via `ClientUpdateProperties`; `Some("")` clears field; raw slice variant kept as `clientUpdate` / `update_client_raw`) |
| `editClient(client, clid, props)` / `client.edit_client(clid, &props)` | Edit another client's attributes (`clientedit` via `ClientEditProperties`) |
| `getClientConnectionInfo(client, clid)` / `client.get_client_connection_info(clid)` | Query client connection stats (`getconnectioninfo` -> correlated `notifyconnectioninfo`, returns `ClientConnectionInfo`) |
| `sendChatComposing(client, clid)` / `closePrivateChat(client, clid)` | Send private-chat composing / closed notifications (`clientchatcomposing` / `clientchatclosed`) |
| `poke(client, clid, message)`                          | Poke a client                              |
| `sendPluginCommand(client, name, data, target, targetId?)` / `send_plugin_command(...)` | Send a plugin command to channel (0), server (1), or a client (2) |
| `client.send_voice(data, codec)`                       | Send Opus voice data (`Result<(), Error>`; enforces connected state and `MAX_VOICE_FRAME_SIZE` = 484 bytes) |
| `client.send_whisper(data, targets, codec)`            | Send direct unencrypted `VoiceWhisper` to up to 255 channels and/or 32 clients (`WhisperTargets`); rejects disconnected state, invalid IDs, and assembled datagrams over `MAX_DATAGRAM_SIZE` without advancing packet counter |
| `client.send_group_whisper(data, target, codec)`       | Send group `VoiceWhisper` (`NewProtocol \| Unencrypted`) using `GroupWhisperTarget` (`GroupWhisperType`, `GroupWhisperScope`, optional `target_id`) |
| `verifyServerPassword(client, password)` / `client.verify_server_password(pw)` | Verify virtual server password (`verifyserverpassword`, hashes password; 1028 -> `Ok(false)`) |
| `editServer(client, props)` / `client.edit_server(&props)` | Edit virtual server properties (`serveredit` via `ServerEditProperties`; `password` auto-hashed, `Some("")` clears) |
| `getServerConnectionInfo(client)` / `client.get_server_connection_info()` | Query virtual server traffic & uptime stats (`serverrequestconnectioninfo` -> `ServerConnectionInfo`) |
| `verifyChannelPassword(client, cid, password)` / `client.verify_channel_password(cid, pw)` | Verify channel password (`verifychannelpassword`, hashes password; 781 -> `Ok(false)`) |
| `createChannel(client, props)` / `client.create_channel(&props)` | Create a channel (`channelcreate` via `ChannelCreateProperties`, hashes password, returns `cid: u64` with `list_channels` fallback) |
| `editChannel(client, cid, props)` / `client.edit_channel(cid, &props)` | Edit a channel (`channeledit` via `ChannelEditProperties`, hashes password, `Some("")` clears) |
| `deleteChannel(client, cid, force)` / `client.delete_channel(cid, force)` | Delete a channel (`channeldelete`) |
| `moveChannel(client, cid, parentId, order)` / `client.move_channel(...)` | Move/reorder a channel (`channelmove`) |
| `findChannels(client, pattern)` / `client.find_channels(pattern)` | Search channels by name substring (`channelfind`; 768 / 1281 -> empty `Vec<ChannelMatch>`) |
| `listChannels(client, options)` / `client.list_channels(options)` | List all channels with `ChannelListOptions` (defaults to all 7 flags; 1281 -> empty) |
| `getChannelInfo(client, channelId)` / `client.get_channel_info(channel_id)` | Get detailed channel configuration and description |
| `getChannelDescription(client, channelId)` / `client.get_channel_description(channel_id)` | Fetch a channel's description via `channelgetdescription` |
| `listServerGroups(client)` / `client.list_server_groups()` | List all server groups (`servergrouplist`; 1281 -> empty) |
| `createServerGroup(client, name, type)` / `deleteServerGroup` / `renameServerGroup` / `copyServerGroup` | Server group CRUD (`servergroupadd` / `servergroupdel` / `servergrouprename` / `servergroupcopy`; handles voice full-list reply & lookup fallback) |
| `addClientToServerGroup` / `addClientsToServerGroup` / `removeClientFromServerGroup` / `removeClientsFromServerGroup` | Single and batch (`\|` + `-continueonerror`) server group membership (`servergroupaddclient` / `servergroupdelclient`) |
| `listServerGroupClients(client, sgid, names)` / `getServerGroupsByClient(client, cldbid)` | Query server group members (`-names`, 1281 -> empty) and groups held by a database client (1281 -> empty) |
| `listChannelGroups(client)` / `client.list_channel_groups()` | List all channel groups (`channelgrouplist`; 1281 -> empty) |
| `createChannelGroup(client, name, type)` / `deleteChannelGroup` / `renameChannelGroup` / `copyChannelGroup` | Channel group CRUD (`channelgroupadd` / `channelgroupdel` / `channelgrouprename` / `channelgroupcopy`) |
| `setClientChannelGroup(client, cgid, cid, cldbid)` / `listChannelGroupClients(client, opts)` | Assign channel group (`setclientchannelgroup`) and list channel group memberships with optional `cid`/`cldbid`/`cgid` filters (1281 -> empty) |
| `banClient(client, clid, opts)` / `banClients(client, clids, opts)` | Single and batch client bans (`banclient`, returns `Vec<u64>` ban IDs; optional duration & reason, positive `<1s` rounds up to `1s`) |
| `listBans(client, opts)` / `findBans(client, criteria)` / `addBan(client, ban)` / `deleteBan(client, banId)` / `deleteAllBans(client)` | Ban management (`banlist` with `start`/`limit` & 1281 fallback, `banfind`, `banadd` requiring at least one of `ip`/`name`/`uid`/`mytsid` and returning `Option<u64>`, `bandel`, `bandelall`) |
| `subscribeChannel(client, channelId)` / `client.subscribe_channel(channel_id)` | Subscribe to a single channel (`channelsubscribe`, errors returned verbatim) |
| `unsubscribeChannel(client, channelId)` / `client.unsubscribe_channel(channel_id)` | Unsubscribe from a single channel (`channelunsubscribe`) |
| `subscribeAllChannels(client)` / `client.subscribe_all_channels()` | Subscribe to all channels on the server (`channelsubscribeall`) |
| `unsubscribeAllChannels(client)` / `client.unsubscribe_all_channels()` | Unsubscribe from all channels except current (`channelunsubscribeall`) |
| `listClients(client, options)` / `client.list_clients(options)` | List online clients with `ClientListOptions` (default `-uid`) |
| `findClients(client, pattern, options)` / `client.find_clients(pattern, options)` | Search online clients (`clientfind`, optional `-cid` / `-chuid`; 512/1281 -> empty) |
| `getClientUidById(client, clid)` / `getClientUidInfoById(client, clid)` | Cross-channel lookup of UID (and nickname / myTS ID) by `clid` (`clientgetuidfromclid`) |
| `getClientDbidByUid(client, uid)` / `getClientNameByDbid(client, cldbid)` / `getClientNameByUid(client, uid)` | Database ID and last-nickname lookups (`clientgetdbidfromuid`, `clientgetnamefromdbid`, `clientgetnamefromuid`) |
| `getClientIds(client, uid)` / `client.get_client_ids(uid)` | Cross-channel lookup of online `clid`s by UID (`clientgetids`; 1281 -> empty) |
| `getClientInfo(client, clid)`                          | Get detailed client information            |
| `getServerInfo(client)` / `client.get_server_info()`   | Query `serverinfo`, merge non-counter properties into cache, and return `ServerInfo` |
| `getServerVariables(client)` / `client.get_server_variables()` | Query `servergetvariables`, merge non-counter properties, and return updated `ServerInfo` |
| `whoAmI(client)` / `client.who_am_i()`                 | Query `whoami` for server status/ID/port/UUID and own client/channel/database ID (`WhoAmI`) |
| `getVersion(client)` / `client.get_version()`          | Query server build version and platform (`version` -> `ServerVersion`) |
| `client.exec_command(cmd, timeout?)`                   | Execute a raw command                      |
| `client.exec_command_with_response(cmd, timeout?)`     | Execute a command and return response data |
| `client.send_raw_command(cmd, params)` / `sendRawCommand(client, cmd, params)` | Build and execute an arbitrary command with escaped parameters |
| `client.send_command_no_wait(cmd)`                     | Fire-and-forget command                    |

## Permissions

Unified permission identifier `PermissionKey` (`Permission` alias) accepts either a numeric `permid` (`From<u32>` / `permission_by_id` / `permissionByID`) or symbolic `permsid` (`From<&str>` / `From<String>` / `permission_by_name` / `permissionByName`), rejecting `0` and empty strings before sending.

| Function | Description |
| --- | --- |
| `list_permissions(client)` / `listPermissions` / `client.list_permissions()` | `permissionlist` catalogue (`Vec<PermissionInfo>`); drops group marker rows, numbers voice-protocol rows 1-based when `permid` is absent, 1281 -> empty |
| `get_permission_id_by_name(client, name)` / `get_permission_ids_by_name(client, names)` | `permidgetbyname` single (`Option<u32>`) and `|` batch (`Vec<PermissionIdMapping>`); empty batch is a no-op |
| `find_permission(client, perm)` / `findPermission` | `permfind` returning typed `Vec<PermissionLocation>` (`ServerGroup` / `Client` / `Channel` / `ChannelGroup` / `ChannelClient` / `Unknown`); 1281 -> empty |
| `get_own_permission(client, perm)` / `get_own_permissions(client, perms)` | `permget` returning resolved `OwnPermission` (`id`, `name`, `value`); mixed ID/name batches auto-split into two commands and restore input order |
| `get_permission_overview(client, cid, cldbid)` / `getPermissionOverview` | `permoverview cid=<cid> cldbid=<cldbid> permid=0` (`Vec<PermissionOverviewEntry>`); 1281 -> empty |
| `reset_permissions(client)` / `resetPermissions` | `permreset`, returning the newly generated administrator privilege key `token: String` |
| `list_server_group_permissions` / `add_server_group_permission` / `add_server_group_permissions` / `delete_server_group_permission` / `delete_server_group_permissions` | ServerGroup permissions (`servergroup{perm,addperm,delperm}`; list supports `PermissionListOptions { permsid }` & 1281 fallback; add/delete batches support `BatchOptions { continue_on_error }`) |
| `add_server_group_permission_by_type` / `add_server_group_permissions_by_type` / `delete_server_group_permission_by_type` / `delete_server_group_permissions_by_type` | Instance-wide regular group auto-update permissions (`servergroupauto{add,del}perm` via `GroupAutoUpdateType`) |
| `list_channel_group_permissions` / `add_channel_group_permission` / `add_channel_group_permissions` / `delete_channel_group_permission` / `delete_channel_group_permissions` | ChannelGroup permissions (`channelgroup{perm,addperm,delperm}`; add/delete batches support `BatchOptions`) |
| `list_channel_permissions` / `add_channel_permission` / `add_channel_permissions` / `delete_channel_permission` / `delete_channel_permissions` | Channel permissions (`channel{perm,addperm,delperm}`; add batch supports `BatchOptions`) |
| `list_client_permissions` / `add_client_permission` / `add_client_permissions` / `delete_client_permission` / `delete_client_permissions` | Client global permissions (`client{perm,addperm,delperm}` with `permskip`; add batch supports `BatchOptions`) |
| `list_channel_client_permissions` / `add_channel_client_permission` / `add_channel_client_permissions` / `delete_channel_client_permission` / `delete_channel_client_permissions` | ChannelClient permissions (`channelclient{perm,addperm,delperm}`; add batch supports `BatchOptions`) |

## Offline Client Database & Custom Properties

| Function | Description |
| --- | --- |
| `list_client_database(client, opts)` / `listClientDatabase` | `clientdblist` with `ClientDatabasePageOptions` (`start`, `limit` -> `duration`, `count` -> `-count`); 1281 -> empty |
| `iterate_client_database(client, opts)` / `list_all_client_database(client, opts)` | Lazy `ClientDatabasePager` (`next_page` / `next` / `collect_all`) matching upstream `iterateClientDatabase` stopping rules (1281, short page after full page, short first page cap, stagnant `start` guard; default `page_size = 100`) |
| `find_client_database(client, pattern)` / `find_client_database_by_uid(client, pattern)` | `clientdbfind` by nickname or `-uid` (`Vec<u64>`); 1281 -> empty |
| `get_client_database_info(client, cldbid)` / `edit_client_database(client, cldbid, edit)` / `delete_client_database(client, cldbid)` | `clientdbinfo` / `clientdbedit` / `clientdbdelete` |
| `get_custom_properties(client, cldbid)` / `list_custom_properties` / `find_custom_property(client, ident, pattern)` / `set_custom_property` / `delete_custom_property` | `custominfo` (512 and 1281 -> empty), `customsearch` (1281 -> empty), `customset`, `customdelete` |

## Privilege Keys, Temporary Passwords & Credentials

| Function | Description |
| --- | --- |
| `list_privilege_keys(client)` / `add_privilege_key(client, opts)` / `delete_privilege_key(client, token)` / `use_privilege_key(client, token)` | `privilegekey{list,add,delete,use}`; `PrivilegeKeyOptions` encodes `tokentype` 0/1 and double-escaped `tokencustomset`, returning the generated `token: String`; list 1281 -> empty |
| `list_temp_passwords(client)` / `add_temp_password(client, opts)` / `delete_temp_password(client, pw)` | `servertemppassword{list,add,del}`; `pw` is sent cleartext while `tcpw` is hashed via `hash_password`, positive `duration_ms < 1000` rounds up to `1s`, list 1281 -> empty |
| `add_api_key(client, scope, opts)` / `list_api_keys(client, opts)` / `delete_api_key(client, id)` | `apikey{add,list,del}` with `ApiKeyScope` (`Read`/`Write`/`Manage`), `ApiKeyOwner` (`Client(id)`/`All`), `time_left=unlimited` handling, optional client-side `scope` filter, and 1281 -> empty |
| `set_query_login(client, name)` / `setQueryLogin` | `clientsetserverquerylogin`, returning the generated ServerQuery login password (`String`) |

## Offline Messages, Complaints & Server Log

| Function | Description |
| --- | --- |
| `list_messages(client)` / `get_message(client, id)` / `send_offline_message(client, uid, subject, msg)` / `delete_message(client, id)` / `update_message_flag(client, id, flags)` | `message{list,get,add,del,updateflag}`; `list_messages` 1281 -> empty |
| `list_complaints(client, opts)` / `add_complaint(client, target_dbid, msg)` / `delete_complaint(client, target_dbid, from_dbid)` / `delete_all_complaints(client, target_dbid)` | `complain{list,add,del,delall}`; optional `target_client_db_id` filter (`None`/`Some(0)` lists all), list 1281 -> empty |
| `view_log(client, opts)` / `add_log(client, level, msg)` | `logview` (`lines`, `reverse`, `instance`, `begin_pos`, multi-row `l` parsing, 1281 -> empty `LogPage`) and `logadd` (`LogLevel::{Error,Warning,Debug,Info}`) |

## Additional Utilities & Protocol Enums

- `escape` / `unescape`: TeamSpeak wire string escaping and unescaping.
- `flood_wait_ms` / `floodWaitMs`: Extract server-requested flood wait duration (ms) from `ErrorCode::ClientIsFlooding` (524).
- `Resolver` / `lookup_tsdns` / `lookupTSDNS`: SRV / TSDNS / nickname address discovery.
- Protocol enums: `Reason`, `GroupType`, `GroupNameMode`, `GroupAutoUpdateType`, `ClientType`, `Codec`, `CodecEncryptionMode`, `BannerMode`, `HostMessageMode`, `TextMessageTarget`, `PermissionTarget`, `PrivilegeKeyType`, `ApiKeyScope` (`APIKeyScope`), `LogLevel`, `VirtualServerStatus`, `BindingSubsystem`.
- Constants: `MAX_SECURITY_LEVEL` (`160`), `MAX_RSA_CHALLENGE_LEVEL` (`4_000_000`), `DEFAULT_CLIENT_DB_PAGE_SIZE` (`100`).

## File Transfers & Directory Browser

### Directory & Transfer Control Commands

All channel passwords (`cpw`) and cross-channel target passwords (`tcpw`) go through `hash_password` (SHA-1 + Base64); a missing leading `/` is added to paths.

| Function | Description |
| --- | --- |
| `list_files(client, cid, path, &opts)` / `listFiles` / `client.list_files(...)` | `ftgetfilelist` returns directories (`is_directory: true`) and files as `Vec<FileEntry>`; timestamps are normalized to milliseconds (`modified_at_ms`); error `1281` returns an empty list |
| `list_files_recursive(client, cid, path, &opts)` / `listFilesRecursive` / `client.list_files_recursive(...)` | Depth-first recursion over subdirectories returns `Vec<FileTreeEntry>` (default `max_depth = 16`, `0` rejected) |
| `get_file_info(client, cid, path, &opts)` / `getFileInfo` / `client.get_file_info(...)` | `ftgetfileinfo` single-file query, returns `FileEntry` |
| `get_file_infos(client, cid, paths, &opts)` / `getFileInfos` / `client.get_file_infos(...)` | `ftgetfileinfo` batch query with `|`-separated paths; an empty slice returns an empty list |
| `create_directory(client, cid, dirname, &opts)` / `createDirectory` / `client.create_directory(...)` | `ftcreatedir` creates a directory |
| `rename_file(client, cid, old, new, &opts)` / `renameFile` / `client.rename_file(...)` | `ftrenamefile` renames within the channel, or moves across channels with `target_channel_id` + `target_channel_password` |
| `delete_file(client, cid, paths, &opts)` / `deleteFile` / `client.delete_file(...)` | `ftdeletefile` deletes multiple `|`-separated paths and takes a channel password (compatibility aliases `file_transfer_delete_file` / `fileTransferDeleteFile`) |
| `stop_file_transfer(client, server_ftfid, &opts)` / `stopFileTransfer` / `client.stop_file_transfer(...)` | `ftstop serverftfid=<id> delete=<0\\|1>` stops a server-side transfer |
| `list_active_transfers(client)` / `listActiveTransfers` / `client.list_active_transfers()` | `ftlist` lists active transfers (`ActiveTransfer`, `runtime_ms` in milliseconds); error `1281` returns an empty list |

### Negotiation, TCP Engine & One-Stop Upload / Download

| Function | Description |
| --- | --- |
| `init_file_upload(client, cid, path, size, &opts)` / `initFileUpload` / `client.file_transfer_init_upload_with_options(...)` | Negotiate an upload (`overwrite`, `resume`, always `proto=0`; the 5-argument `client.file_transfer_init_upload(...)` is kept for compatibility) |
| `init_file_download(client, cid, path, &opts)` / `initFileDownload` / `client.file_transfer_init_download_with_options(...)` | Negotiate a download (`seek_position` resume offset, always `proto=0`; the 3-argument `client.file_transfer_init_download(...)` is kept for compatibility) |
| `upload_file_data` / `upload_file_data_with_options` / `uploadFileData` | Sends `ftkey` and the declared byte count over plain TCP (strict `size - seek_position` check); honors `FileTransferOptions` (progress callback `on_progress`, custom `connector`, `idle_timeout_ms`, `AbortSignal`) |
| `download_file_data` / `download_file_data_with_options` / `downloadFileData` | Sends `ftkey` over plain TCP and receives exactly `size - seek_position` bytes; honors `FileTransferOptions` |
| `dial_file_transfer` / `dial_file_transfer_with_options` / `dialFileTransfer` | Low-level TCP dial only (no `ftkey`) |
| `upload_file(client, cid, path, data, &opts)` / `uploadFile` / `client.upload_file(...)` | One-shot in-memory upload: negotiate -> skip `seek_position` for resume -> fill in the connection host (ignoring `""` / `0.0.0.0` / `::`) -> chunked transfer -> verify the stored size with `ftgetfileinfo` (2568 without browse permission passes) -> best-effort `ftstop` on dial failure or cancel |
| `upload_file_stream(client, cid, path, size, reader, &opts)` / `uploadFileStream` | One-shot streaming upload from `AsyncRead` (resume offset and progress callback supported) |
| `download_file(client, cid, path, &opts)` / `downloadFile` / `client.download_file(...)` | One-shot in-memory download (default `max_size = 256 MiB`; over the limit it sends `ftstop` before dialing and errors; `seek_position` resume and host fill-in supported) |
| `download_file_to_writer(client, cid, path, writer, &opts)` / `downloadFileToWriter` | One-shot streaming download to `AsyncWrite` without buffering the whole file |
| `FileTransfer::new(&client, defaults)` | Bound classic file/avatar/icon handle sharing `FileTransferDefaults` (`connector`, `host`, `idle_timeout_ms`, `max_size`) across `upload`, `upload_stream`, `download`, `download_to_writer`, `upload_icon`, `download_icon`, `remove_icon`, `upload_avatar`, `download_avatar`, `remove_avatar`, `list`, `list_recursive`, `get_info`, `get_infos`, `create_directory`, `delete`, `rename`, `list_active`, `stop` |

## Server info and icons

`ServerInfo` exposes the full strongly typed virtual-server fields (`name`, `phonetic_name`, `unique_identifier`, `welcome_message`, `icon_id`, `banner_url`, `banner_image_url`, `banner_mode`, `banner_interval_ms`, `max_clients`, `reserved_slots`, `codec_encryption_mode`, `host_message`, `host_message_mode`, `host_button_tooltip`, `host_button_url`, `host_button_image_url`, `default_server_group`, `default_channel_group`, `default_channel_admin_group`, `platform`, `version`, `extensions`) and keeps the remaining `virtualserver_*` attributes in `raw` / `get_raw(key)`.

- `initserver` writes the initial snapshot on connect (observed servers usually omit `virtualserver_unique_identifier`; fill it in with `get_server_info()` / `getServerInfo()`). It is readable before `on_connected` and reset to `None` after disconnect.
- `notifyserveredited` always dispatches `Event::ServerEdited(ServerEditedEvent)` (operator and changed keys; TS6 welcome-message edits can leave `changes` empty) and merges the change into the cache. `notifyserverupdated` and `serverinfo` filter out 15 volatile counters (such as `virtualserver_uptime`, `virtualserver_clientsonline`) before merging, and dispatch `Event::ServerInfoUpdated(Box<ServerInfo>)` serially when something actually changed.
- `ServerInfo.icon_id` reuses the unsigned 32-bit parsing rules of `ChannelInfo.icon_id` (`0` and invalid values normalize to `None`); pass it to `classic_icon_path(id)` / `s3_icon_path(id)` and `download_icon` / `download_s3_icon` to fetch the server icon.

## Channel icons and client avatars

`ChannelInfo.icon_id`, `ServerGroup.icon_id`, `ChannelGroup.icon_id`, `ClientInfo.icon_id`, and `ServerInfo.icon_id` behave the same: missing, invalid, or `0` values normalize to `None` (a `channel_icon_id=0` edit yields `Patch::Clear`), and non-zero signed 32-bit and sign-extended 64-bit forms convert to an unsigned 32-bit value. `listChannels` requests all 7 extension flags by default (including `-icon`).

`ClientInfo.avatar_hash` holds `client_flag_avatar` as `Option<String>`; empty values normalize to `None`. An empty `client_flag_avatar=` in `notifyclientupdated` clears it explicitly, while a missing key keeps the previous value.

`AvatarTransferOptions.host` is optional; when empty (or the server `ip` is `""` / `0.0.0.0` / `::`) it is filled in from `client.remote_host()`. When the client is disconnected and neither `options.host` nor the server provides a non-wildcard host, the transfer fails without falling back to raw `client.address()`.

| API | Purpose |
| --- | --- |
| `icon_id_of(data)` / `iconIDOf(data)` | Standard IEEE CRC-32 unsigned icon ID (polynomial `0xEDB88320`) |
| `icon_file_name(id)` / `iconFileName(id)` | Returns the bare icon file name `icon_<unsigned id>` (no leading `/`) |
| `classic_icon_path(id)` / `classicIconPath(id)` | Returns the classic channel-0 path `/icon_<unsigned id>` |
| `upload_icon(client, data, &opts)` / `uploadIcon` / `client.upload_icon(...)` | Validates empty data and the `max_size` cap, uploads to channel 0 `/icon_<crc32>` (`overwrite=1`), verifies the stored size, and makes a best-effort `ftstop` on dial failure or cancel; returns the unsigned `u32` ID |
| `download_icon(client, id, &opts)` / `downloadIcon` / `client.download_icon(...)` | Downloads a custom icon (rejects ID `0` and oversized declared lengths); missing icons (2051/2054) return `Ok(None)` |
| `remove_icon(client, id)` / `removeIcon` / `client.remove_icon(id)` | Deletes channel 0 `/icon_<id>` |
| `set_server_icon(client, icon_id)` / `setServerIcon` / `client.set_server_icon(...)` | `serveredit virtualserver_icon_id=<u32 or 0>` sets or clears the server icon |
| `set_channel_icon(client, cid, icon_id)` / `setChannelIcon` / `client.set_channel_icon(...)` | `channeladdperm` / `channeldelperm` set or clear `i_icon_id` (encoded as signed `i32` on the wire; `None` / `Some(0)` removes the permission) |
| `set_server_group_icon(client, sgid, icon_id)` / `setServerGroupIcon` / `client.set_server_group_icon(...)` | `servergroupaddperm` (`permnegated=0 permskip=0`) / `servergroupdelperm` set or clear `i_icon_id` |
| `set_channel_group_icon(client, cgid, icon_id)` / `setChannelGroupIcon` / `client.set_channel_group_icon(...)` | `channelgroupaddperm` / `channelgroupdelperm` set or clear `i_icon_id` |
| `set_client_icon(client, cldbid, icon_id)` / `setClientIcon` / `client.set_client_icon(...)` | `clientaddperm` (`permskip=0`) / `clientdelperm` set or clear `i_icon_id` |
| `avatar_file_name(uid)` / `avatarFileName(uid)` | Maps a base64-decoded 20-byte (TS3) or 32-byte (TS6) client UID to the bare name `avatar_<a-p nibbles>` (no leading `/`); invalid input returns `Error::FileTransfer` |
| `classic_avatar_path(uid)` / `classicAvatarPath(uid)` | Returns the classic channel-0 path `/avatar_<a-p nibbles>` |
| `upload_avatar(client, data, &opts)` / `uploadAvatar` / `client.upload_avatar(...)` | Uploads as `/avatar_<md5>` (host and UID default to the current connection), verifies the `/avatar_<uid>` size, sets `client_flag_avatar`, and returns the lowercase hex MD5 |
| `download_avatar(client, uid, &opts)` / `downloadAvatar` / `client.download_avatar(...)` | Downloads a client avatar; missing (2051/2054) returns `Ok(None)`; honors `max_size` and host fill-in |
| `remove_avatar(client)` / `removeAvatar` / `delete_avatar` / `deleteAvatar` | Deletes the local avatar with `ftdeletefile cid=0 name=/avatar_`; returns `Ok(false)` when there was no avatar (2051 / 2054) |

File transfer writes the raw `ftkey` to the TCP connection first, then the raw file bytes, matching JS `src/client/transfer.ts` and Go `transfer.go`. Downloads strictly verify the declared length; closing early or sending extra bytes fails. The connect timeout defaults to 10 seconds and the transfer-key and per-read/write idle timeout to 30 seconds (`FileTransferOptions.idle_timeout_ms`, `0` disables). `FileTransferOptions.connector` injects a custom proxy or tunnel stream.

**Plaintext transport:** the classic TeamSpeak file transfer protocol sends `ftkey` and file bytes over plain TCP; the library does not encrypt the transfer. Use a trusted network, a custom encrypted tunnel connector, or TS6 S3 HTTPS for sensitive files.

## TeamSpeak 6 S3 presigned file transfer (optional `s3` feature)

With `features = ["s3"]` the full TS6 S3 presigned file, avatar, and icon API is exported (pure Rust `reqwest` + `rustls-tls`, no OpenSSL / `native-tls`).

- **Capability check:** every S3 command checks `client.server_capabilities().supports_s3()` (`S3_EXTENSION = "s3"`) before sending and returns `Error::S3Unsupported(S3UnsupportedError)` immediately when unsupported, without touching the wire.
- **Presigned URL egress & redirect protection:** data-plane transfers only allow `https:` presigned URLs by default; `http:` requires explicitly setting `S3TransferOptions.allow_insecure_http = Some(true)`, while invalid URLs and other schemes (`file:`, `ftp:`, `data:`, ...) are always refused. The default `reqwest::Client` sets `reqwest::redirect::Policy::none()`, and any `3xx` response is refused without leaking the presigned URL or `Location` header. Callers supplying a custom `S3TransferOptions.http_client` should also configure `reqwest::redirect::Policy::none()`.
- **Structured, redacted errors:** storage HTTP failures, egress/redirect refusals, in-memory `max_size` violations, and server-side confirmations return `Error::S3Transfer(S3TransferError)` (with `stage: S3TransferStage`, `status: Option<u16>`, `code: Option<String>` parsed from XML `<Code>`, `body_summary: Option<String>`). Error messages never leak the presigned URL.
- **TS6 `6.0.0-beta15+` server behavior:** `x-amz-copy-source` is signed properly so S3 `rename` works on SigV4-verifying storage (such as RustFS). Replacing an existing file on upload without `i_ft_file_delete_power` fails with server error `2049`; listing without `i_ft_file_browse_power` (or on a missing channel) and renaming over an existing target without `i_ft_file_delete_power` fail with `2568`; renaming a path onto itself or using Windows-reserved characters (`?`, `*`, `:`, `\`, `<`, `>`, `"`, `|`) fails with `2054`. On channel 0, uploading an icon when other files (such as an avatar) exist and `/icons/` has not been created yet also requires `i_ft_directory_create_power` (`2049`).

| API | Purpose |
| --- | --- |
| `init_s3_file_upload` / `initS3FileUpload` | `s3ft_getpresignedurl` requests a `PUT` presigned URL (the file entry follows the second `|`) |
| `init_s3_file_download` / `initS3FileDownload` | `s3ft_getpresignedurl` requests a `GET` presigned URL |
| `upload_s3_file_data` / `uploadS3FileData` | HTTP `PUT` upload (strict length check, URL scheme & redirect checks, `Content-Length`, returns `S3UploadResult` with `etag`) |
| `download_s3_file_data` / `downloadS3FileData` | HTTP `GET` streaming download (URL scheme & redirect checks, `seek_position` -> `Range: bytes=<seek>-`; when the server ignores Range and returns 200, skips the first `seek` bytes) |
| `complete_s3_file_upload` / `completeS3FileUpload` | `s3ft_upload_done_notification` tells the server to refresh the channel file list and checks `success=1` |
| `upload_s3_file` / `uploadS3File` | One-shot `init_s3_file_upload` -> `upload_s3_file_data` -> `complete_s3_file_upload` (`Result<(), Error>`) |
| `download_s3_file` / `downloadS3File` | One-shot presigned download into memory (checks `Content-Length` and streaming `max_size`, default 256 MiB, returning `Error::S3Transfer` when exceeded) |
| `download_s3_file_to_writer` / `downloadS3FileToWriter` | One-shot streaming download to `AsyncWrite` |
| `list_s3_files` / `listS3Files` | `s3ft_list_files` decodes `b64_json` into `Vec<S3FileEntry>` |
| `delete_s3_file` / `deleteS3File` | Single path sends `s3ft_deletefile`, multiple paths send `s3ft_deletefiles` (each line carries `chid`) |
| `rename_s3_file` / `renameS3File` | `s3ft_renamefile` renames or moves within a channel |
| `rename_s3_files` / `renameS3Files` | `s3ft_renamefiles` batch rename |
| `s3_avatar_path` / `s3AvatarPath` | Returns channel 0 S3 avatar path `/<avatar_file_name(uid)>` |
| `s3_icon_path` / `s3IconPath` | Returns channel 0 S3 icon path `/icons/<icon_file_name(id)>` (`/icons/icon_<id>`) |
| `upload_s3_avatar` / `uploadS3Avatar` | Uploads channel 0 `/avatar_<uid>`, confirms the upload, sets `client_flag_avatar`, and returns the MD5 |
| `download_s3_avatar` / `downloadS3Avatar` | Downloads an S3 avatar from `/avatar_<uid>`; HTTP 404 returns `Ok(None)` |
| `remove_s3_avatar` / `removeS3Avatar` | Deletes the channel 0 S3 avatar and clears `client_flag_avatar` |
| `upload_s3_icon` / `uploadS3Icon` | Uploads channel 0 `/icons/icon_<crc32>` and returns the unsigned `u32` ID |
| `download_s3_icon` / `downloadS3Icon` | Downloads an S3 icon from `/icons/icon_<id>`; HTTP 404 returns `Ok(None)` |
| `remove_s3_icon` / `removeS3Icon` | Deletes the channel 0 S3 icon at `/icons/icon_<id>` |
| `S3Files::new(&client, defaults)` | Bound S3 handle sharing `S3Defaults` (`http_client`, `allow_insecure_http`, `max_size`) across `upload`, `download`, `download_to_writer`, `list`, `delete`, `rename`, `rename_many`, `upload_avatar`, `download_avatar`, `remove_avatar`, `upload_icon`, `download_icon`, `remove_icon` |

## Query notifications and effective permissions

`exec_command_with_response` collects the inline notifications that belong to the current command (permission groups, permission lists, channel file lists, ban and client-database queries) and returns their data rows; ordinary membership notifications never mix in. Notifications still update client state normally (including `ViewStore` group-cache absorption, without either side swallowing the other's data). The response matching table mirrors upstream `ResponseSpec`: `own_rows_only` (e.g. `channelcreate` filters `invokerid` by the local `clid`), multi-key `echo_keys` (e.g. `channelgetdescription` by `cid`, `clientgetuidfromclid` by `clid`, `clientgetdbidfromuid`/`clientgetnamefromuid`/`clientgetids` by `cluid`, `clientgetnamefromdbid`/`servergroupsbyclientid` by `cldbid`, `servergroupclientlist` by `sgid`, `channelgroupclientlist` by `cid`/`cldbid`/`cgid`, isolating concurrent notifications), and the generic `correlated` mechanism keyed by echo key or `return_code` (covering `setupstream`, `clientgetvariables`, `getconnectioninfo`, `ftinitupload` / `ftinitdownload` including `notifystatusfiletransfer` failures mapped to `Error::ServerError`, and `s3ft_*` with an `ends_command` settle when the trailing `error` is absent).

`client.permission_value(permid)` returns the effective local permission most recently pushed through `notifyclientneededpermissions`; it returns `None` when the server has not reported or has revoked it, and is cleared on disconnect. After `on_own_permissions_changed` delivers `Event::OwnPermissionsChanged`, the caller can re-read the affected operation permissions. Permission IDs come from the server's `permissionlist` and must not be hardcoded across server versions.

A `notifystatusfiletransfer` rejection during transfer negotiation returns `Error::ServerError` with the numeric code and server text; callers can distinguish missing files, wrong channel passwords, and insufficient permissions with `ErrorCode` (`FileNotFound` / `2051`, `FileInvalidPath` / `2054`, `PermissionsClientInsufficient` / `2568`, `Permissions` / `2572`, ...).

Command errors keep the server's `extra_msg`. Only error 524 with an explicit wait is retried, at most three times, within the original call deadline; throttle waits count against the call timeout.

## Transport safety boundary, structured errors, and TS6 UIDs

- **Safe-Rust transport boundary:** the transport layer contains no `unsafe` and enforces the same limits as `teamspeak-js`: `MAX_DATAGRAM_SIZE` (4096 B), `MAX_QUEUED_BYTES` (1 MiB, keeping the head-of-line gap packet so the queue can drain), `MAX_REASSEMBLED_SIZE` (1 MiB), `MAX_VOICE_FRAME_SIZE` (484 B), and `MAX_RSA_CHALLENGE_LEVEL` (4,000,000). Invalid packet types (`9..=15`), unencrypted command packets (`Command` / `CommandLow`), and non-whitelisted commands before the handshake completes (only `clientinitiv`, `initivexpand2`, `error` pass) are dropped. A command-sequence gap that lasts more than 5 seconds disconnects with `Error::ConnectionStalled`.
- **Structured connection errors:** `client.connect()` and `client.wait_connected()` propagate the actual handshake or connection failure: `Error::InvalidAddress(InvalidAddressError)`, `Error::Handshake(HandshakeError)`, `Error::PuzzleTooHard(PuzzleTooHardError)`, `Error::ConnectionTimeout`, `Error::ConnectionStalled`, `Error::VoiceFrameTooLarge { size, max_size }`, and `Error::ServerError`. On reconnect `CommandTracker` keeps `return_code` monotonic and wakes every in-flight command immediately with the real disconnect error.
- **ServerCapabilities and TS6 UIDs:** `initserver` parses structured `ServerCapabilities` (`ServerFamily::{Ts3, Ts6, Unknown}`, `UidAlgorithm::{Sha1, Sha256}`, `extensions`, ...) and does not send a `clientupdate` after the handshake that would overwrite client mute state. `client.uid()`, `Identity::uid(algorithm)`, and `uid_from_public_key(public_key, algorithm)` (aliases `uidFromPublicKey`, `uidAlgorithmForVersion`, `parseServerCapabilities`, `hashPassword`) compute public-key UIDs for TS3 (SHA-1) and TS6 (SHA-256); `get_uid_from_public_key` keeps the SHA-1 default for compatibility.

## Transport traffic counters and connection-info reporting

`client.traffic_snapshot()` returns packet counts, byte counts, the previous full-second byte count, and the one-minute average bytes per second since connect, split by direction (`sent` / `received`) and class (`speech` / `keepalive` / `control`) (`TrafficSnapshot` / `TrafficCounters` / `TrafficFigures`). `client.round_trip()` returns mean and standard deviation over the last at most 10 Ping/Pong exchanges (`Option<RoundTrip>`, `None` before the first Pong). `client.packet_loss()` estimates server-to-client (S2C) loss from per-`PacketType` one-second buckets over the last 60 seconds (`Option<PacketLoss>`, `None` without valid samples): `Voice` / `VoiceWhisper` / server `Ping` use an unreliable-stream reorder grace window, keepalive responses pair `Ping -> Pong` timeouts, and `Command` / `CommandLow` use the reliable-stream state machine so server retransmits are not counted as reordering or double-counted.

When the server sends `notifyconnectioninforequest`, the client answers automatically with `setconnectioninfo` (per-direction and per-class packet counts, byte counts, 1s/1m bandwidth, plus `connection_ping` / `connection_ping_deviation` and `connection_server2client_packetloss_{speech,keepalive,control,total}` when available), and still dispatches `Event::RawNotification` under the existing rules.

## OpenProtocol (optional `open-protocol` feature)

With `features = ["open-protocol"]` the `tsclient_rs::open_protocol` module is exported with two layers (see the [OpenProtocol Specification](open-protocol.md)):

- **Async managed layer `OpenProtocolHandle::attach(&client, config)`:** mounts before or after `connect()` and registers `on_connected` / `on_view_ready` / `on_view_changed` / `on_client_enter` / `on_client_leave` / `on_client_moved` / `on_plugin_command` / `on_disconnected` (`on_view_changed` scans the peer set idempotently, so unrelated property refreshes do not re-probe; a `plugincmd` from a sender outside the view roster is still processed without filtering). Dispatches `announce`, `announce_ack`, and `list_ack` without blocking, and supports a one-shot server-wide announce on join (`server_announce_on_join`) plus slow cross-channel background discovery (`auto_discover_peers`, which drops a peer from the probe queue on its `announce` and trips a breaker that clears the queue on server `524` flood errors). Includes self-echo filtering, debounce, cooldowns, a global token bucket, a single retry, and TS3 escaped wire length trimming (`< 1024` bytes). Exposes `announce()`, `set_commands(...)`, `query_peer(clid, uid)`, `fetch_commands(clid, uid)`, `peer_identity(uid)`, `peer_commands(uid)`, `subscribe()`.
- **IO-free core engine `OpenProtocolEngine`:** a pure synchronous state machine that takes connect/channel-change/roster/enter/leave/inbound events and timer callbacks and returns `EngineEffects` (outbound commands, scheduled requests, change events), so it can run inside a single-threaded actor or a custom event loop.

## TS6 screen-sharing control plane (optional `stream` feature and core additions)

See [TS6 screen sharing](stream.md) for the full flow, wire constraints, and lifecycle.

### Always-available core support (no extra feature)

- **`ClientInfo.is_streaming: Option<bool>`:** parses `client_is_streaming` in `clientlist` (`list_clients`), `notifycliententerview`, and `notifyclientupdated`, distinguishing a missing field (`None`) from an explicit `0` (`Some(false)`).
- **Server capability extensions:** `ServerInfo.extensions` keeps the de-duplicated `virtualserver_capability_extensions` list; `ServerInfo::capability_extensions()`, `ServerInfo::has_capability_extension(name)`, `ServerInfo::supports_stream_p2p()`, plus `parse_capability_extensions` / `STREAM_P2P_EXTENSION` are available.
- **Correlated responses and error codes:** `CommandTracker` correlates `setupstream` with `notifystreamstarted` by matching `return_code`; `ErrorCode` provides `CommandNotFound (0x0100)`, `StreamNotFound (0x1603)`, `StreamNotParticipating (0x1604)`, `StreamAlreadyJoined (0x1606)`, `StreamJoinRequestRedacted (0x1607)`, reachable through `ServerError::{code, error_code}` and `Error::{server_error_code, error_code, is_server_error_code}`.

### `tsclient_rs::stream` (`features = ["stream"]`)

Mirrors the `@honeybbq/teamspeak/stream` control plane and signaling pass-through without any WebRTC or media dependency. The runnable publish/watch examples use webrtc-rs behind the `stream-example` feature; see [TS6 screen sharing](stream.md):

- **Entry and mounting:** `Streams::new(&client, StreamsOptions { remember_denied })` mounts independently on a `Client` and provides `supported()`, `list()`, `get(id)`, `refresh_client(client_id)`, `subscribe()` (`StreamsEvent::{Started, Updated, Stopped, ViewerJoined, ViewerLeft, Error, Warning}`), `publish(PublishOptions)`, `watch(WatchTarget, WatchOptions)`, and `dispose()`.
- **Handle types:** `PublishedStream` (`id`, `info`, `ended`, `viewers()`, `stop(reason)` cleans local stream state even on non-5635 errors, `subscribe()` receives `PublishedStreamEvent::{Request, Ended}`), `JoinRequest` (`viewer()`, `message()`, `state()`, `accept(offer, message) -> ViewerPeer`, `deny(reason)`, `subscribe()`), `ViewerPeer` (`send_offer`, `send_candidate`, `send_signal`, `close` for a local-only close, `kick(reason)` sends `removeclientfromstream` and ignores non-fatal errors before closing, `subscribe()` / `closed()` / `stream_id()` / `client_id()`), and `StreamView` (`offer()`, `answer(sdp)`, `send_candidate`, `send_signal`, `leave`, `subscribe()` / `closed()`).
- **Data types:** `StreamInfo` (`id`, `client_id`, `name`, `source`, `audio`, `bitrate`, `accessibility`, `transport`, `viewer_limit`, `viewers`), `ViewerIdentity`, `IceCandidate`, `RawSignal`, plus `PublishOptions` / `WatchOptions` / `StreamsOptions` / `WatchTarget`. Peer signaling is dispatched as `PeerEvent::{Offer, Answer, Candidate, Signal, Closed}`; `StreamEndCause`, `PeerCloseCause`, and `JoinRequestCloseCause` record why a stream, signaling peer, or watch request closed.
- **Protocol checks and discovery:** all commands go through `exec_command` with `return_code` and throttled retries, and the escaped UTF-8 length is checked against `MAX_COMMAND_LINE_BYTES = 9_150` before sending. `has_audio_section(sdp)` emits a `StreamWarningCode::OfferWithoutAudio` warning when `m=audio` is missing. Auto-discovery covers the constructor scan while connected, `ViewReady` / `ViewChanged`, `ClientEnter` / `ClientUpdated`, and `NotificationOverflow`. After `client_is_streaming` clears, a 2-second grace period (`GONE_GRACE_MS = 2000`) applies: `notifystreamstopped` ends the stream immediately with `StreamEndCause::Server`, and only expiration cleans up with `Gone`; the local `clid` and locally published streams are exempt. `parse_signal` leniently accepts `answer` / `sdp`, string or object offers, and numeric or numeric-string `mid` / `mLine`, and passes unrecognized payloads through as `RawSignal`; when sending a candidate, `sdp_mid` / `sdp_m_line_index` set to `None` are omitted.
- **Errors:** `StreamError::{Unsupported, JoinDenied, PayloadTooLarge, Ended, TransportUnsupported, NotConnected, Disposed, Aborted, InvalidOption, Client}`; `server_error_code()` and `is_server_error_code(ErrorCode)` match numeric server codes.
