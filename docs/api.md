# API Reference

## Client Lifecycle

| Method                                     | Description                              |
| ------------------------------------------ | ---------------------------------------- |
| `Client::new(identity, addr, name, opts?)` | Create a new client                      |
| `client.connect()`                         | Validate address, establish UDP transport, and await handshake (`initserver`) completion |
| `client.wait_connected(signal?)`           | Return immediately if connected, or block until the handshake completes or fails |
| `client.session()`                         | Monotonic count of completed connection sessions (`u64`, matches `VoiceData.session`) |
| `client.server_capabilities()`             | Structured `ServerCapabilities` learned from `initserver` (`family`, `uid_algorithm`, `extensions`, etc.) |
| `client.uid()`                             | This client's `client_unique_identifier` using the connected server's UID hash (SHA-1 on TS3, SHA-256 on TS6) |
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
| `client.on_server_info_updated(handler)`  | Fires serially when cached `ServerInfo` changes (`Event::ServerInfoUpdated`) |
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

- **`ReconnectOptions`**: `initial_delay_ms` (default `1_000`), `max_delay_ms` (default `60_000`), `factor` (default `2.0`), `jitter` (default `0.2`), `max_attempts` (default `0` = unlimited), and optional `should_retry: Option<ShouldRetryFn>`. Helpers: `backoff_delay` / `backoffDelay`, `default_should_retry` / `defaultShouldRetry`, `validate_reconnect_options`.
- **Retry classification (`default_should_retry`)**: retries transient transport failures (`ConnectionTimeout`, `ConnectionStalled`, IO/DNS errors), server stop/shutdown removals (`reason_id` 7 / 11), and transient server errors (`521` too many clones); stops on permanent refusals (`AlreadyConnected`, `InvalidAddress`, `PuzzleTooHard`, `RemovedError` server kick/ban `reason_id` 5 / 6, and `ServerError` codes `3329` / `3331` / `1028` / `781` / `2568`).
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

所有频道密码（`cpw`）及跨频道目标密码（`tcpw`）均自动通过 `hash_password` 进行 SHA-1 + Base64 编码，路径自动补齐前导 `/`。

| Function | Description |
| --- | --- |
| `list_files(client, cid, path, &opts)` / `listFiles` / `client.list_files(...)` | `ftgetfilelist`，区分目录（`is_directory: true`）与文件返回 `Vec<FileEntry>`，时间戳自动归一化为毫秒（`modified_at_ms`）；错误 `1281` 返回空列表 |
| `list_files_recursive(client, cid, path, &opts)` / `listFilesRecursive` / `client.list_files_recursive(...)` | 深度优先递归遍历子目录返回 `Vec<FileTreeEntry>`（默认 `max_depth = 16`，拒绝 `0`） |
| `get_file_info(client, cid, path, &opts)` / `getFileInfo` / `client.get_file_info(...)` | `ftgetfileinfo` 单文件查询，返回 `FileEntry` |
| `get_file_infos(client, cid, paths, &opts)` / `getFileInfos` / `client.get_file_infos(...)` | `ftgetfileinfo` 多路径 `|` 批量查询，空切片直接返回空列表 |
| `create_directory(client, cid, dirname, &opts)` / `createDirectory` / `client.create_directory(...)` | `ftcreatedir` 创建目录 |
| `rename_file(client, cid, old, new, &opts)` / `renameFile` / `client.rename_file(...)` | `ftrenamefile` 同频道改名或传入 `target_channel_id` + `target_channel_password` 跨频道移动 |
| `delete_file(client, cid, paths, &opts)` / `deleteFile` / `client.delete_file(...)` | `ftdeletefile` 支持多路径 `|` 批量删除与频道密码（兼容保留 `file_transfer_delete_file` / `fileTransferDeleteFile`） |
| `stop_file_transfer(client, server_ftfid, &opts)` / `stopFileTransfer` / `client.stop_file_transfer(...)` | `ftstop serverftfid=<id> delete=<0\|1>` 终止服务端传输 |
| `list_active_transfers(client)` / `listActiveTransfers` / `client.list_active_transfers()` | `ftlist` 列出活跃传输（`ActiveTransfer`，`runtime_ms` 为毫秒）；错误 `1281` 返回空列表 |

### Negotiation, TCP Engine & One-Stop Upload / Download

| Function | Description |
| --- | --- |
| `init_file_upload(client, cid, path, size, &opts)` / `initFileUpload` / `client.file_transfer_init_upload_with_options(...)` | 协商上传（支持 `overwrite`、`resume`，始终带 `proto=0`；兼容保留 5 参 `client.file_transfer_init_upload(...)`） |
| `init_file_download(client, cid, path, &opts)` / `initFileDownload` / `client.file_transfer_init_download_with_options(...)` | 协商下载（支持 `seek_position` 断点续传偏移，始终带 `proto=0`；兼容保留 3 参 `client.file_transfer_init_download(...)`） |
| `upload_file_data` / `upload_file_data_with_options` / `uploadFileData` | 明文 TCP 发送 `ftkey` 与声明长度字节（严格校验 `size - seek_position`），支持 `FileTransferOptions`（进度回调 `on_progress`、自定义连接器 `connector`、`idle_timeout_ms`、`AbortSignal`） |
| `download_file_data` / `download_file_data_with_options` / `downloadFileData` | 明文 TCP 发送 `ftkey` 并严格接收 `size - seek_position` 字节，支持 `FileTransferOptions` |
| `dial_file_transfer` / `dial_file_transfer_with_options` / `dialFileTransfer` | 低层 TCP 建连（不发送 `ftkey`） |
| `upload_file(client, cid, path, data, &opts)` / `uploadFile` / `client.upload_file(...)` | 一站式内存字节上传：协商 -> 续传跳过 `seek_position` -> 自动回填连接主机（忽略 `""` / `0.0.0.0` / `::`）分块传输 -> `ftgetfileinfo` 核验落盘大小（无浏览权限 2568 放行）-> 拨号失败/取消时 best-effort `ftstop` |
| `upload_file_stream(client, cid, path, size, reader, &opts)` / `uploadFileStream` | 一站式 `AsyncRead` 流式上传（支持续传跳过偏移与进度回调） |
| `download_file(client, cid, path, &opts)` / `downloadFile` / `client.download_file(...)` | 一站式内存下载（默认 `max_size = 256 MiB`，超限时拨号前自动 `ftstop` 并报错；支持 `seek_position` 断点续传与主机自动回填） |
| `download_file_to_writer(client, cid, path, writer, &opts)` / `downloadFileToWriter` | 一站式流式下载至 `AsyncWrite`，不整文件缓存在内存中 |

## 服务器信息与图标

`ServerInfo` 汇集虚拟服务器的常用强类型字段（`name`、`unique_identifier`、`welcome_message`、`icon_id`、`max_clients`、`hostbanner_gfx_url`、`platform`、`version`），并通过 `raw` / `get_raw(key)` 保留其余 `virtualserver_*` 原始属性。

- 连接建立时 `initserver` 写入初始快照（此时实测服务端通常不下发 `virtualserver_unique_identifier`，可通过 `get_server_info()` / `getServerInfo()` 补齐），并在 `on_connected` 之前可读；断开连接后重置为 `None`。
- `notifyserveredited` 总是派发 `Event::ServerEdited(ServerEditedEvent)`（包含操作者与变更键值；TS6 修改欢迎语等场景下 `changes` 可能为空），同时局部合并进缓存；`notifyserverupdated` 与 `serverinfo` 会过滤 15 个易变计数器（如 `virtualserver_uptime`、`virtualserver_clientsonline`）后合并进缓存，实际发生变化时串行派发 `Event::ServerInfoUpdated(ServerInfo)`。
- `ServerInfo.icon_id` 复用 `ChannelInfo.icon_id` 的无符号 32 位解析规则，可直接传入 `icon_file_name(id)` 与 `download_icon` 下载服务器图标。

## 频道图标与客户端头像

`ChannelInfo.icon_id`、`ServerGroup.icon_id` 与 `ChannelGroup.icon_id` 与 `ClientInfo.icon_id` 对齐：缺失、非法或 `0` 统一归一化为 `None`（编辑通知收到 `channel_icon_id=0` 时产出 `Patch::Clear`），非零有符号 32 位与 64 位符号扩展形式均转换为无符号 32 位值。`listChannels` 默认请求全部 7 项扩展标志（含 `-icon`）。

`ClientInfo.avatar_hash` 保存 `client_flag_avatar`，类型为 `Option<String>`，空值规范化为 `None`；`notifyclientupdated` 中携带空 `client_flag_avatar=` 会显式清空为 `None`，缺省该键时保留原有值。

`AvatarTransferOptions.host` 为可选字段；留空（或服务端 `ip` 为 `""` / `0.0.0.0` / `::`）时自动回填 `client.host()`。

| API | 用途 |
| --- | --- |
| `icon_id_of(data)` / `iconIDOf(data)` | 计算标准 IEEE CRC-32 无符号 32 位图标 ID（多项式 `0xEDB88320`） |
| `icon_file_name(id)` / `iconFileName(id)` | 返回频道 0 文件区中的 `/icon_<unsigned id>` |
| `upload_icon(client, data, &opts)` / `uploadIcon` / `client.upload_icon(...)` | 校验空数据与 `max_size` 上限，上传至频道 0 `/icon_<crc32>`（`overwrite=1`），核验落盘大小并在拨号失败/取消时尽力 `ftstop`，返回无符号 `u32` ID |
| `download_icon(client, id, &opts)` / `downloadIcon` / `client.download_icon(...)` | 下载自定义图标（拒绝 `0` ID 与超限声明长度），缺失（2051/2054）时返回 `Ok(None)` |
| `remove_icon(client, id)` / `removeIcon` / `client.remove_icon(id)` | 删除频道 0 `/icon_<id>` |
| `set_server_icon(client, icon_id)` / `setServerIcon` / `client.set_server_icon(...)` | `serveredit virtualserver_icon_id=<u32 或 0>` 设置或清除服务器图标 |
| `set_channel_icon(client, cid, icon_id)` / `setChannelIcon` / `client.set_channel_icon(...)` | `channeladdperm` / `channeldelperm` 设置或清除 `i_icon_id`（线缆按有符号 `i32` 编码，`None` / `Some(0)` 删除权限） |
| `set_server_group_icon(client, sgid, icon_id)` / `setServerGroupIcon` / `client.set_server_group_icon(...)` | `servergroupaddperm`（`permnegated=0 permskip=0`）/ `servergroupdelperm` 设置或清除 `i_icon_id` |
| `set_channel_group_icon(client, cgid, icon_id)` / `setChannelGroupIcon` / `client.set_channel_group_icon(...)` | `channelgroupaddperm` / `channelgroupdelperm` 设置或清除 `i_icon_id` |
| `set_client_icon(client, cldbid, icon_id)` / `setClientIcon` / `client.set_client_icon(...)` | `clientaddperm`（`permskip=0`）/ `clientdelperm` 设置或清除 `i_icon_id` |
| `avatar_file_name(uid)` / `avatarFileName(uid)` | 将 base64 解码后为 20 字节（TS3）或 32 字节（TS6）的客户端 UID 映射为 `/avatar_<a-p nibbles>`，非法输入返回 `Error::FileTransfer` |
| `upload_avatar(client, data, &opts)` / `uploadAvatar` / `client.upload_avatar(...)` | 以 `/avatar_<md5>` 上传（主机与 UID 默认取自当前连接），校验 `/avatar_<uid>` 落盘大小后设置 `client_flag_avatar`，返回小写十六进制 MD5 |
| `download_avatar(client, uid, &opts)` / `downloadAvatar` / `client.download_avatar(...)` | 下载客户端头像，缺失（2051/2054）时返回 `Ok(None)`，支持 `max_size` 限制与主机自动回填 |
| `remove_avatar(client)` / `removeAvatar` / `delete_avatar` / `deleteAvatar` | 通过 `ftdeletefile cid=0 name=/avatar_` 删除本端头像，本来没有头像（2051 / 2054）时返回 `Ok(false)` |

文件传输先向 TCP 连接写入原始 `ftkey`，之后传输原始文件字节，与 JS `src/client/transfer.ts` 和 Go `transfer.go` 一致。下载严格校验声明长度，提前关闭或多传字节都会失败；连接超时默认 10 秒，传输密钥及每次网络读写的空闲超时默认 30 秒（可通过 `FileTransferOptions.idle_timeout_ms` 调整，`0` 关闭超时）。支持通过 `FileTransferOptions.connector` 注入自定义代理/隧道流。

**明文传输：** TeamSpeak 经典文件传输协议通过普通 TCP 发送 `ftkey` 和文件内容，库不提供传输加密。敏感文件应通过可信网络、自定义加密隧道连接器或 TS6 S3 HTTPS 传输。

## TeamSpeak 6 S3 预签名文件传输（可选 feature `s3`）

启用 `features = ["s3"]` 后导出完整 TS6 S3 预签名文件、头像与图标传输接口（底层采用纯 Rust `reqwest` + `rustls-tls`，零 OpenSSL / `native-tls` 依赖）。

- **前置能力校验**：所有 S3 命令在发送前均检查 `client.server_capabilities().supports_s3()`（`S3_EXTENSION = "s3"`），不支持时立即返回 `Error::S3Unsupported(S3UnsupportedError)`，不向服务端发包。
- **结构化错误与脱敏**：存储 HTTP 失败或服务端确认失败返回 `Error::S3Transfer(S3TransferError)`（携带 `stage: S3TransferStage`、`status: Option<u16>`、`code: Option<String>` 解析 XML `<Code>`、`body_summary: Option<String>`），错误信息永不泄露预签名 URL。

| API | 用途 |
| --- | --- |
| `init_s3_file_upload` / `initS3FileUpload` | `s3ft_getpresignedurl` 请求 `PUT` 预签名 URL（文件项位于第二行 `|` 之后） |
| `init_s3_file_download` / `initS3FileDownload` | `s3ft_getpresignedurl` 请求 `GET` 预签名 URL |
| `upload_s3_file_data` / `uploadS3FileData` | HTTP `PUT` 上传字节（强制校验长度并设置 `Content-Length`，提取 `ETag`） |
| `download_s3_file_data` / `downloadS3FileData` | HTTP `GET` 流式下载（支持 `seek_position` -> `Range: bytes=<seek>-`；服务端忽略 Range 返回 200 时自动跳过前 `seek` 字节） |
| `complete_s3_file_upload` / `completeS3FileUpload` | `s3ft_upload_done_notification` 通知服务端刷新频道文件列表并校验 `success=1` |
| `upload_s3_file` / `uploadS3File` | 一站式 `init_s3_file_upload` -> `upload_s3_file_data` -> `complete_s3_file_upload` |
| `download_s3_file` / `downloadS3File` | 一站式预签名下载到内存（校验 `Content-Length` 与流式 `max_size`，默认 256 MiB） |
| `download_s3_file_to_writer` / `downloadS3FileToWriter` | 一站式流式下载至 `AsyncWrite` |
| `list_s3_files` / `listS3Files` | `s3ft_list_files` 解码 `b64_json` 返回 `Vec<S3FileEntry>` |
| `delete_s3_file` / `deleteS3File` | 单路径发 `s3ft_deletefile`，多路径发 `s3ft_deletefiles`（每行附带 `chid`） |
| `rename_s3_file` / `renameS3File` | `s3ft_renamefile` 频道内重命名/移动 |
| `rename_s3_files` / `renameS3Files` | `s3ft_renamefiles` 批量重命名 |
| `upload_s3_avatar` / `uploadS3Avatar` | 上传频道 0 `/avatar_<uid>`、确认上传并更新 `client_flag_avatar` 返回 MD5 |
| `download_s3_avatar` / `downloadS3Avatar` | 下载 S3 头像，HTTP 404 返回 `Ok(None)` |
| `remove_s3_avatar` / `removeS3Avatar` | 删除频道 0 S3 头像并清空 `client_flag_avatar` |
| `upload_s3_icon` / `uploadS3Icon` | 上传频道 0 `/icon_<crc32>` 并返回无符号 `u32` ID |
| `download_s3_icon` / `downloadS3Icon` | 下载 S3 图标，HTTP 404 返回 `Ok(None)` |
| `remove_s3_icon` / `removeS3Icon` | 删除频道 0 S3 图标 |

## 查询通知与有效权限

`exec_command_with_response` 收集当前命令对应的内联通知（权限组、权限列表、频道文件列表、封禁与客户端数据库查询等），返回其中的数据行；普通成员状态通知不会混入查询。通知仍正常更新客户端状态（包括 `ViewStore` 的群组列表缓存吸收，与命令响应缓冲互不吞数据）。响应匹配表对齐上游 `ResponseSpec`：支持 `own_rows_only`（如 `channelcreate` 按本端 `clid` 过滤 `invokerid`）、多键 `echo_keys`（如 `channelgetdescription` 按 `cid`、`clientgetuidfromclid` 按 `clid`、`clientgetdbidfromuid`/`clientgetnamefromuid`/`clientgetids` 按 `cluid`、`clientgetnamefromdbid`/`servergroupsbyclientid` 按 `cldbid`、`servergroupclientlist` 按 `sgid`、`channelgroupclientlist` 按 `cid`/`cldbid`/`cgid` 隔离并发通知）以及按回显键或 `return_code` 匹配的通用 `correlated` 关联机制（涵盖 `setupstream`、`clientgetvariables`、`getconnectioninfo`、`ftinitupload` / `ftinitdownload` 含 `notifystatusfiletransfer` 失败转 `Error::ServerError`、`s3ft_*` 含无尾部 `error` 的 `ends_command` 结算）。

`client.permission_value(permid)` 返回服务器通过 `notifyclientneededpermissions` 最近推送的本端有效权限；未报告或撤销时返回 `None`，断开连接后清空。`on_own_permissions_changed` 收到 `Event::OwnPermissionsChanged` 后，调用方可重新读取受影响的操作权限。权限 id 由服务器的 `permissionlist` 数据确定，不能跨服务器版本写死。

文件传输协商中的 `notifystatusfiletransfer` 拒绝结果以 `Error::ServerError` 返回，保留数字错误码与服务器文案，调用方可通过 `ErrorCode`（包含 `FileNotFound` / `2051`、`FileInvalidPath` / `2054`、`PermissionsClientInsufficient` / `2568`、`Permissions` / `2572` 等）区分文件不存在、频道密码错误和权限不足。

命令错误保留服务端 `extra_msg`。只有错误 524 携带明确等待时间时才在原调用时限内重试，最多三次；节流等待计入调用超时。

## 传输层安全边界、结构化错误与 TS6 UID

- **纯 Safe Rust 传输边界**：传输层不包含任何 `unsafe` 代码，并按 `teamspeak-js` 对齐强制校验 `MAX_DATAGRAM_SIZE`（4096 B）、`MAX_QUEUED_BYTES`（1 MiB，保留缺口队头包以允许排水）、`MAX_REASSEMBLED_SIZE`（1 MiB）、`MAX_VOICE_FRAME_SIZE`（484 B）以及 `MAX_RSA_CHALLENGE_LEVEL`（4,000,000）。非法包类型（`9..=15`）、未加密命令包（`Command` / `CommandLow`）及握手完成前的非白名单命令（仅放行 `clientinitiv`、`initivexpand2`、`error`）均直接丢弃；命令序列空洞持续超过 5 秒时主动断开并报告 `Error::ConnectionStalled`。
- **结构化连接错误**：`client.connect()` 与 `client.wait_connected()` 直接传播握手与连接失败原因，包含 `Error::InvalidAddress(InvalidAddressError)`、`Error::Handshake(HandshakeError)`、`Error::PuzzleTooHard(PuzzleTooHardError)`、`Error::ConnectionTimeout`、`Error::ConnectionStalled`、`Error::VoiceFrameTooLarge { size, max_size }` 及 `Error::ServerError`。连接重置时 `CommandTracker` 保持 `return_code` 单调递增，并以真实断连错误立即唤醒所有在途命令。
- **ServerCapabilities 与 TS6 UID**：`initserver` 解析结构化 `ServerCapabilities`（`ServerFamily::{Ts3, Ts6, Unknown}`、`UidAlgorithm::{Sha1, Sha256}`、`extensions` 等），握手后不自动发送 `clientupdate` 覆盖客户端静音状态。`client.uid()`、`Identity::uid(algorithm)` 与 `uid_from_public_key(public_key, algorithm)`（兼容别名 `uidFromPublicKey`、`uidAlgorithmForVersion`、`parseServerCapabilities`、`hashPassword`）支持 TS3（SHA-1）与 TS6（SHA-256）公钥 UID 计算；`get_uid_from_public_key` 保持 SHA-1 默认兼容。

## 传输层流量统计与连接信息上报

`client.traffic_snapshot()` 返回自连接建立以来按方向（`sent` / `received`）与类别（`speech` / `keepalive` / `control`）统计的包数、字节数、上一整秒字节数与近一分钟平均每秒字节数（`TrafficSnapshot` / `TrafficCounters` / `TrafficFigures`）。`client.round_trip()` 返回基于最近最多 10 次 Ping/Pong 交换测得的均值与标准差（`Option<RoundTrip>`，首次 Pong 返回前为 `None`）。`client.packet_loss()` 基于按 `PacketType` 隔离的近 60 秒 1 秒分桶窗口估算服务端到客户端（S2C）丢包比例（`Option<PacketLoss>`，无有效样本时为 `None`）：`Voice` / `VoiceWhisper` / 服务端 `Ping` 使用不可靠流乱序宽恕窗口，心跳响应结合 `Ping -> Pong` 超时统计，`Command` / `CommandLow` 使用可靠流状态机以防止服务端重传被误判为乱序或双算。

当服务端下发 `notifyconnectioninforequest` 时，客户端会自动响应 `setconnectioninfo`（附带各方向和类别的包计数、字节数、1s/1m 带宽以及可用的 `connection_ping` / `connection_ping_deviation` 与 `connection_server2client_packetloss_{speech,keepalive,control,total}`），同时仍按现有规则派发 `Event::RawNotification`。

## OpenProtocol（可选 feature `open-protocol`）

启用 `features = ["open-protocol"]` 后导出 `tsclient_rs::open_protocol` 模块，提供两层接口（详见 [OpenProtocol Specification](open-protocol.md)）：

- **异步托管层 `OpenProtocolHandle::attach(&client, config)`**：在 `connect()` 前后均可挂载，自动注册 `on_connected` / `on_view_ready` / `on_view_changed` / `on_client_enter` / `on_client_leave` / `on_client_moved` / `on_plugin_command` / `on_disconnected`（`on_view_changed` 扫描对端集合保持幂等，无关属性刷新不重复探测；发送者不在视图名册中的 `plugincmd` 仍零过滤正常处理），非阻塞派发 `announce`、`announce_ack` 与 `list_ack`，支持建连单次全服单向公告（`server_announce_on_join`）与跨频道低速背景探测（`auto_discover_peers`，收到对端 `announce` 自动从探测队列剔除，遇服务端 `524` 防洪错误立即熔断清空队列），并内置自回显过滤、防抖、冷却、全局令牌桶、单次重试与 TS3 转义线缆包长（`< 1024` 字节）裁剪；提供 `announce()`、`set_commands(...)`、`query_peer(clid, uid)`、`fetch_commands(clid, uid)`、`peer_identity(uid)`、`peer_commands(uid)`、`subscribe()`。
- **无 IO 核心引擎 `OpenProtocolEngine`**：纯同步状态机，接收连接/换房/目录/进出/入站事件与定时器回调，返回 `EngineEffects`（出站指令、定时请求与变更事件），便于嵌入单线程 Actor 或自定义事件循环。

## TS6 屏幕共享控制面（可选 feature `stream` 及核心补齐）

完整流程、线缆约束与生命周期说明见 [TS6 屏幕共享](stream.md)。

### 核心层常驻能力（无需额外 feature）

- **`ClientInfo.is_streaming: Option<bool>`**：在 `clientlist`（`list_clients`）、`notifycliententerview` 与 `notifyclientupdated` 中解析 `client_is_streaming`，区分字段缺失（`None`）与显式 `0`（`Some(false)`）。
- **服务端能力扩展**：`ServerInfo.extensions` 保留去重后的 `virtualserver_capability_extensions` 列表；提供 `ServerInfo::capability_extensions()`、`ServerInfo::has_capability_extension(name)`、`ServerInfo::supports_stream_p2p()`，以及 `parse_capability_extensions` / `STREAM_P2P_EXTENSION`。
- **关联响应与错误码**：`CommandTracker` 将 `setupstream` 与带匹配 `return_code` 的 `notifystreamstarted` 关联；`ErrorCode` 提供 `CommandNotFound (0x0100)`、`StreamNotFound (0x1603)`、`StreamNotParticipating (0x1604)`、`StreamAlreadyJoined (0x1606)`、`StreamJoinRequestRedacted (0x1607)`，并可通过 `ServerError::{code, error_code}` 与 `Error::{server_error_code, error_code, is_server_error_code}` 查询。

### `tsclient_rs::stream`（`features = ["stream"]`）

对齐 `@honeybbq/teamspeak/stream` 控制面与信令透传，不引入任何 WebRTC 或媒体依赖。可运行的发布/观看示例通过 `stream-example` feature 使用 webrtc-rs，见 [TS6 屏幕共享](stream.md)：

- **入口与挂载**：`Streams::new(&client, StreamsOptions { remember_denied })` 独立挂载至 `Client`，提供 `supported()`、`list()`、`get(id)`、`refresh_client(client_id)`、`subscribe()`（`StreamsEvent::{Started, Updated, Stopped, ViewerJoined, ViewerLeft, Error, Warning}`）、`publish(PublishOptions)`、`watch(WatchTarget, WatchOptions)` 与 `dispose()`。
- **句柄类型**：`PublishedStream`（`id`、`info`、`ended`、`viewers()`、`stop(reason)` 即使在非 5635 错误下也清理本地流状态、`subscribe()` 接收 `PublishedStreamEvent::{Request, Ended}`）、`JoinRequest`（`viewer()`、`message()`、`state()`、`accept(offer, message) -> ViewerPeer`、`deny(reason)`、`subscribe()`）、`ViewerPeer`（`send_offer`、`send_candidate`、`send_signal`、`close` 纯本地关闭、`kick(reason)` 发送 `removeclientfromstream` 并忽略非致命错误后关闭、`subscribe()` / `closed()` / `stream_id()` / `client_id()`）与 `StreamView`（`offer()`、`answer(sdp)`、`send_candidate`、`send_signal`、`leave`、`subscribe()` / `closed()`）。
- **数据结构**：`StreamInfo`（`id`、`client_id`、`name`、`source`、`audio`、`bitrate`、`accessibility`、`transport`、`viewer_limit`、`viewers`）、`ViewerIdentity`、`IceCandidate`、`RawSignal`，以及 `PublishOptions` / `WatchOptions` / `StreamsOptions` / `WatchTarget`。对端信令经 `PeerEvent::{Offer, Answer, Candidate, Signal, Closed}` 派发；`StreamEndCause`、`PeerCloseCause` 与 `JoinRequestCloseCause` 分别标注流、信令对端与观看申请的关闭原因。
- **协议校验与发现**：全部通过带 `return_code` 与限流重试的 `exec_command` 通道发送，发送前按转义后 UTF-8 字节检查 `MAX_COMMAND_LINE_BYTES = 9_150`；使用 `has_audio_section(sdp)` 在缺失 `m=audio` 时发出 `StreamWarningCode::OfferWithoutAudio` 警告；覆盖构造已连接扫描、`ViewReady` / `ViewChanged`、`ClientEnter` / `ClientUpdated` 及 `NotificationOverflow` 自动发现。`client_is_streaming` 清除后进入 2s（`GONE_GRACE_MS = 2000`）宽限：收到 `notifystreamstopped` 按 `StreamEndCause::Server` 立即结束，超时未收到才按 `Gone` 清理；本端 `clid` 与本地正在发布的流不受 `Gone` 清理。`parse_signal` 宽松接受 `answer` / `sdp`、字符串或对象形式的 offer，以及数字或数字字符串形式的 `mid` / `mLine`，无法识别的载荷以 `RawSignal` 透传；发送 candidate 时省略为 `None` 的 `sdp_mid` / `sdp_m_line_index`。
- **错误**：`StreamError::{Unsupported, JoinDenied, PayloadTooLarge, Ended, TransportUnsupported, NotConnected, Disposed, Aborted, InvalidOption, Client}`；`server_error_code()` 与 `is_server_error_code(ErrorCode)` 用于匹配服务端数字错误码。
