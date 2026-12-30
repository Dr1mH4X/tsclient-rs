# API Reference (Wire & Lifecycle Contracts)

[Back to README](../README.md)

Run `cargo doc --all-features --no-deps --open` or read [`src/lib.rs`](../src/lib.rs) for full signatures, types, constants, and camelCase compatibility aliases. This page records only wire semantics and runtime invariants not captured by types.

## View, Roster & Channel Tree

- **`ViewStatus` transitions**: `Empty` -> `Loading` on `connect()` (clears prior session) -> `Live` on `channellistfinished` while connected (builds tree, emits `Event::ViewReady`, unblocks `wait_view_ready()`) -> `Stale` on disconnect or server removal (retains last channels, clients, groups, and `ViewServer`; `wait_view_ready()` returns `NotConnected` or `Removed`). `view_revision()` is monotonic across reconnects. `client.view()` returns a `ServerView` handle over the live/stale snapshot.
- **Loading silence**: `Event::ViewChanged` never fires during `Empty` or `Loading`; once `Live` or `Stale`, mutations emit it once per packet.
- **7 roster mutation paths**: only `notifycliententerview`, `notifyclientmoved`, `notifyclientupdated` (unknown `clid` is never inserted, event emits with `current: None`), `notifyclientchannelgroupchanged` (only while in `channel_id`), `notifyclientleftview`, `notifychannelunsubscribed` (drops non-self clients in that channel because the server omits leave notices), and `connect()` reset. `notifyservergroupclientadded` / `notifyservergroupclientdeleted` never mutate roster `server_groups`.
- **Self identity & removal**: self `clid` comes strictly from `initserver`'s `aclid` (`1..=u16::MAX`); `current_nickname()` tracks renames on self enter/update. `clid == 0` notifications stay on `Event::RawNotification`. Self channel kicks (`reason_id == 4`) emit `Event::Kicked` from `ClientMoved` and stay connected; self server kicks (`5`) and bans (`6`, with `ban_duration_ms`) emit `Event::Kicked` from `ClientLeave`, and any self `ClientLeave` closes with `Error::Removed`. When the server drops a session with error `3329`, the connection closes immediately without sending `clientdisconnect` and `Event::Disconnected` carries that `Error::ServerError`.
- **Graceful disconnect**: `disconnect()` / `disconnect_with_options(DisconnectOptions)` sends `clientdisconnect reasonid=8 reasonmsg=<reason>` directly on the packet handler (bypassing command throttle and middleware), exits early on the client's own `notifyclientleftview`, and serializes concurrent disconnect calls.
- **Serial dispatch, subscriptions & deadlock safety**: all typed events, `Event::Notification` (catch-all emitted for every `notify*` row after typed events), `ViewReady`, `ViewChanged`, `Kicked`, `Connected`, and `Disconnected` share one FIFO dispatcher (cap 8192). `client.on(EventName, ...)` / `client.once(...)` return an `Unsubscribe` handle; `client.events(EventName, signal)` yields an `EventIterator` (256-frame drop-oldest buffer for `VoiceData` with `.dropped()`). The view write lock is released before enqueueing, so `client.clients()` / `client.client(id)` / `client.channels()` inside handlers see post-update state without deadlocking. `Event::RawNotification` delivers serially per handler (cap 256); overflow resets the queue and emits `Event::NotificationOverflow`.
- **Channel events & sentinels**: channel events apply only when `Live` (welcome-time events dispatch without mutating). `ChannelEditedEvent.changes` uses `Patch::Clear` on `icon_id=0`, `seconds_empty=-1`, empty `banner_url`, or empty `uid`. `notifychanneledited` with reason `9` and no invoker is the `channelgetdescription` reply and stays on `Event::RawNotification`. `ChannelDeletedEvent.previous` is `None` before `Live` or if unknown.
- **`ChannelTree` rules** (matches `teamspeak-js`): welcome `channellist` rows buffer until `channellistfinished`, which clears static `total_clients` / `total_family_clients` to `None`, chains siblings by `channel_order` (missing/repeated falls back to arrival order), and lifts unknown/self/cycle parents to top level. Created channels overlay notification onto server defaults (`channel_flag_password=0`, `channel_codec=4`, `channel_icon_id=0`, ...), place after `channel_order` (`0` = first, absent/unknown = last), and replace duplicate IDs. Edits keep position unless `channel_order` is present. Moves carry subchannels (absent `order` = first; target under self keeps old parent; unknown parent = top level). Deletes recurse. `order` is always derived from previous sibling.
- **Group cache**: `notifyservergrouplist` / `notifychannelgrouplist` preserve row order, skip `id == 0`, replace duplicate IDs in place, suppress `ViewChanged` on identical lists, persist while `Stale`, and clear on reconnect reset.
- **`privilege_key`**: consumed once on the first `clientinit` and cleared so reconnects never resend it. `meta_data` is resent on reconnect.

## Reconnect Loop

- Manual `connect()` failures are never auto-retried; an explicit `disconnect()` cancels backoff immediately.
- `should_retry` is evaluated once per failure. `default_client_should_retry` retries transient transport/IO/DNS errors, removals `7`/`11`, and `521`; stops on `AlreadyConnected`, `InvalidAddress`, `PuzzleTooHard`, removals `5`/`6`, and server errors `3329`/`3331`/`1028`/`781`/`2568`.

## Command Semantics

- **Middleware routing**: every post-handshake command (`send`, `exec_with_options`, `exec_command`, `exec_command_with_response`, `exec_no_wait`, `core/api/*` helpers, classic and S3 file transfers, streams, OpenProtocol, and `setconnectioninfo`) passes through `ClientOptions.line_middleware` (outermost first), bounded end-to-end by `timeout_ms`, caller `AbortSignal`, and session close. Handshake lines (`clientinitiv`, `clientek`, `clientinit`) and `clientdisconnect` bypass `line_middleware`, matching `teamspeak-js`.
- **Passwords**: non-empty channel/server passwords are hashed via `hash_password` (SHA-1 + Base64) on `clientMove`, `moveClients`, `verifyServerPassword`, `editServer`, `verifyChannelPassword`, `createChannel`, `editChannel`, and file/directory commands. `Some("")` clears fields on `update_client`, `edit_server`, and `edit_channel`. `update_client` (alias `updateClient`) is typed; `update_client_raw` (alias `updateClientRaw`) takes `&[(&str, &str)]`.
- **Empty-slice no-ops**: `moveClients`, `kickClients`, `muteClients`, `unmuteClients`, `get_permission_ids_by_name`, and `get_file_infos` return immediately without sending on empty input.
- **Error-to-value mappings**: `1028` (`verifyServerPassword`) and `781` (`verifyChannelPassword`) return `Ok(false)`. `1281` (empty result set) returns empty collections for list/find/overview commands (`findChannels` also treats `768`, `findClients` and `get_custom_properties` also treat `512`). `subscribeChannel` returns errors verbatim.
- **Other quirks**: `banClient` / `add_temp_password` round positive `duration_ms < 1000` up to `1s` (`None` / `Some(0)` ban is permanent). `banadd` requires at least one of `ip`/`name`/`uid`/`mytsid`. `create_channel` and group CRUD fall back to list lookup when the reply lacks the new ID. `send_whisper` rejects invalid IDs or datagrams over `MAX_DATAGRAM_SIZE` without advancing the packet counter.

## Permissions, Client DB, Credentials & Logs

- `PermissionKey` rejects `0` and empty strings before sending. `list_permissions` drops group marker rows and numbers voice rows 1-based when `permid` is absent. `get_own_permissions` splits mixed ID/name batches into two commands and restores input order.
- `iterate_client_database` matches upstream stopping rules (`1281`, short page after full page, short first page cap, stagnant `start` guard).
- `PrivilegeKeyOptions` encodes `tokentype` `0`/`1` and double-escaped `tokencustomset`. `add_temp_password` sends `pw` cleartext and hashes `tcpw`. `list_api_keys` handles `time_left=unlimited` and filters `scope` client-side.

## File Transfers, Server Info, Icons & Avatars

- **Classic TCP**: prepends missing `/` to paths, normalizes timestamps to ms, rejects `max_depth == 0` in `list_files_recursive`, always sends `proto=0` on `ftinitupload` / `ftinitdownload`, sends raw `ftkey` then raw bytes under a dedicated 10s dial timeout (`DEFAULT_TRANSFER_DIAL_TIMEOUT_MS`, active even when `idle_timeout_ms == Some(0)`), and verifies exact `size - seek_position` length. Supports `FileTransferTrace` hooks (`dial_start`, `dial_done`, `progress`, `done`, `failed`). **Plaintext transport**: `ftkey` and bytes are unencrypted; use a custom `FileTransferOptions.connector` tunnel or TS6 S3 HTTPS for sensitive data.
- **Host fill-in**: empty host or server `""` / `0.0.0.0` / `::` fills from `client.remote_host()`, never falling back to raw `client.address()`, and is pre-validated before negotiating `ftinitupload` / `ftinitdownload`.
- **One-shot behavior**: `upload_file` verifies stored size via `ftgetfileinfo` (`2568` without browse permission passes). Best-effort `ftstop` is sent **only** on dial failure before TCP connects (never after connect or on abort, avoiding a TeamSpeak 6 server crash). `download_file` checks `max_size` (default 256 MiB) and calls `ftstop` before dialing if exceeded. Missing icons/avatars (`2051`/`2054`) return `Ok(None)` on download and `Ok(false)` on `remove_avatar` (`2054` only).
- **`ServerInfo`**: `initserver` usually omits `virtualserver_unique_identifier` (fetch via `get_server_info()`). Readable before `on_connected`, reset to `None` on disconnect. `notifyserverupdated` and `serverinfo` strip 15 volatile counters before merging and emit `Event::ServerInfoUpdated` only on change; TS6 welcome-message `notifyserveredited` may have empty `changes`.
- **Icons & avatars**: `icon_id` normalizes missing, invalid, or `0` to `None` and converts signed 32-bit / sign-extended 64-bit wire values to `u32`. `i_icon_id` writes signed `i32` on the wire (`None`/`Some(0)` deletes). `icon_id_of` uses IEEE CRC-32 (`0xEDB88320`). `avatar_file_name` maps base64-decoded 20-byte (TS3) or 32-byte (TS6) UIDs to `avatar_<a-p nibbles>`. Empty `client_flag_avatar=` clears `avatar_hash`; missing keeps prior value.

## TS6 S3 Presigned Transfers (`s3` feature)

- Every S3 command checks `supports_s3()` (`S3_EXTENSION = "s3"`) before touching the wire and returns `Error::S3Unsupported` otherwise.
- Only `https:` presigned URLs are allowed unless `S3TransferOptions.allow_insecure_http = Some(true)`; other schemes fail. Default `reqwest::Client` uses `reqwest::redirect::Policy::none()` and refuses `3xx` (and post-redirect URL mismatches on custom `http_client`s) without leaking URL or `Location`. `S3TransferError` never leaks presigned URLs.
- `upload_s3_file_stream` / `upload_s3_file_data_stream` stream an `AsyncRead` source with strict exact-byte-count enforcement and no full-file buffering. `download_s3_file_data` sends `Range: bytes=<seek>-` and skips `seek` bytes manually if the server returns `200`. `s3ft_getpresignedurl` places the file entry on the second row (after the first `|`). `s3ft_list_files` decodes `b64_json` and drops invalid ISO timestamps to `None`. Single `delete_s3_file` uses `s3ft_deletefile`; multiple uses `s3ft_deletefiles` with `chid` per line. Icon/avatar HTTP `404` returns `Ok(None)`.
- **TS6 `6.0.0-beta15+` behavior**: `x-amz-copy-source` is signed for SigV4 (e.g. RustFS). Overwriting without `i_ft_file_delete_power` fails with `2049`; listing without `i_ft_file_browse_power` (or missing channel) and renaming over an existing target without `i_ft_file_delete_power` fail with `2568`; self-rename or Windows-reserved chars (`? * : \ < > " |`) fail with `2054`. On channel 0, uploading an icon before `/icons/` exists alongside other files also requires `i_ft_directory_create_power` (`2049`).

## Query Correlation & Effective Permissions

- `exec_command_with_response` collects inline notifications matching upstream `ResponseSpec` (`own_rows_only`, multi-key `echo_keys`, and generic `correlated` by echo key or `return_code`, including `ends_command` for `s3ft_*`) without swallowing state/group-cache updates.
- `client.permission_value(permid)` reflects `notifyclientneededpermissions` (`None` if absent/revoked, cleared on disconnect). Never hardcode permission IDs across server versions; query `permissionlist`.
- `notifystatusfiletransfer` failures during negotiation map to `Error::ServerError`.
- Only `ErrorCode::ClientIsFlooding` (`524`) with an explicit wait is retried (max 3 retries within the original call deadline); timeouts and waitless rejections never resend.

## Transport Safety & Telemetry

- Invalid packet types (`9..=15`), unencrypted `Command` / `CommandLow`, and pre-handshake commands outside `clientinitiv`, `initivexpand2`, `error` are dropped. A command-sequence gap over 5 seconds disconnects with `Error::ConnectionStalled`.
- Reconnect keeps `CommandTracker`'s `return_code` monotonic and wakes in-flight commands with the disconnect error. No post-handshake `clientupdate` is sent (preserves client mute state).
- `ClientTrace` hooks (`ClientOptions.trace`) observe resolve, connect, handshake, welcome, session, disconnect, and reconnect lifecycles with panic isolation; `command_channel()` and `incoming_channel()` publish command/notification diagnostics.
- `Client::round_trip()` returns `None` while disconnected. `Client::packet_loss()` estimates S2C loss over 60 one-second buckets (`Voice`/`VoiceWhisper`/server `Ping` use reorder grace; keepalives pair `Ping -> Pong`; `Command`/`CommandLow` use the reliable state machine so retransmits do not count as loss).
- `notifyconnectioninforequest` triggers an automatic `setconnectioninfo` reply and still emits `Event::RawNotification`.
- Classic wire framing matches `teamspeak-js` (`teamspeak-js/src/file/classic/transfer.ts` and `teamspeak-go/transfer.go`).

## Rust-Side Extensions

- **Own-permissions snapshot, clear & batching**: `client.own_permissions()` returns a snapshot of cached effective local permissions from `notifyclientneededpermissions`, and `client.clear_own_permissions()` clears the cache and emits `Event::OwnPermissionsChanged` when non-empty (releasing the inner lock before synchronous delivery). Contiguous `notifyclientneededpermissions` rows within a command line batch into one `Event::OwnPermissionsChanged` emitted before catch-all `Event::Notification` items only when net values change while the client is not `Disconnected`; moving channels preserves cached values, non-positive or malformed `permid` rows are ignored, absent or empty `permvalue` removes an entry, and malformed non-empty `permvalue` values are ignored without deleting cached entries.
- **Batch permission ID lookup**: `get_permission_ids_by_name` rejects empty or whitespace-only names before sending; when parsing reply rows, it skips rows with empty/whitespace `permsid` (preserving non-empty names verbatim) or non-positive/malformed `permid`.

## Optional Modules

- OpenProtocol (`open-protocol` feature): see [OpenProtocol Specification](open-protocol.md).
- TS6 screen-sharing (`stream` feature): see [TS6 screen sharing](stream.md).
