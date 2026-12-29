# OpenProtocol Specification (`v1`)

[Back to README](../README.md)

OpenProtocol is a JSON application-layer convention over TeamSpeak `PluginCommand` (`notifyplugincmd`) for peer identity, capability, slash-command, and external web-panel discovery.

## Transport

- **Channels**: `tsclient:identity`, `tsclient:commands`, `tsclient:panel` (`IDENTITY_PLUGIN`, `COMMANDS_PLUGIN`, `PANEL_PLUGIN` in [`src/open_protocol/types.rs`](../src/open_protocol/types.rs))
- **Encoding**: Compact UTF-8 JSON object with `"v": 1`
- **Self-filtering**: Receivers **MUST** ignore events where `event.invoker_id` equals their own `client_id`.

## 1. Identity Discovery (`tsclient:identity`)

1. **Channel broadcast (`announce`)**: Sent to `PluginCommandTarget::CurrentChannel` on join or channel move.
2. **One-way server beacon (`announce`, `"noreply": true`)**: Optional single send to `PluginCommandTarget::Server` on initial join; receivers update cache without replying `announce_ack`. `noreply` applies only to `announce` (default `false`, omitted when `false`); `query` always permits `announce_ack`.
3. **Unicast query (`query`)**: Sent to `PluginCommandTarget::Client` targeting a specific `client_id`.
4. **Unicast ack (`announce_ack`)**: Reply to a normal `announce` or `query` targeting `event.invoker_id` (subject to cooldowns).

`announce` / `announce_ack`:

```json
{
  "v": 1,
  "action": "announce",
  "client_type": "bot",
  "app_name": "TeamSpeakClaw",
  "app_version": "0.5.0",
  "capabilities": ["chat:slash_commands", "ui:web_panel"]
}
```

- `capabilities` is omitted when empty; `noreply` is `announce`-only and omitted when `false`.
- Known capabilities:
  - `chat:slash_commands`: peer responds on `tsclient:commands`.
  - `ui:web_panel`: peer responds on `tsclient:panel` with an external web panel URL.

`query`:

```json
{ "v": 1, "action": "query" }
```

## 2. Bot Slash Command Discovery (`tsclient:commands`)

Request (`PluginCommandTarget::Client`):

```json
{ "v": 1, "action": "list_req" }
```

Response (`PluginCommandTarget::Client` back to `event.invoker_id`):

```json
{
  "v": 1,
  "action": "list_ack",
  "command_prefix": "!",
  "commands": [
    { "name": "replay", "args": "[seconds] [@nickname]", "desc": "Replay recent voice segments" },
    { "name": "skip", "desc": "Skip current track" }
  ]
}
```

- `command_prefix`: optional trigger prefix; omitted or empty defaults to `"/"`.
- `commands[].name`: command name without leading prefix.
- `commands[].args`: omitted when absent or empty; omitted `desc` defaults to `""`.

## 3. External Web Panel Discovery (`tsclient:panel`)

Pure on-demand unicast lookup; engines do not auto-fetch panels when discovering peers.

Request (`PluginCommandTarget::Client`):

```json
{ "v": 1, "action": "get_req" }
```

Response (`PluginCommandTarget::Client` back to `event.invoker_id`):

```json
{
  "v": 1,
  "action": "get_ack",
  "url": "https://panel.example.com/bot",
  "title": "Bot Dashboard"
}
```

- `url`: required `http://` or `https://` URL (scheme normalized to lowercase on parse/encode), at most `MAX_PANEL_URL_CHARS` (512) characters, with no control or whitespace characters, a non-empty host in the authority, no embedded credentials (`@`) or backslash (`\`) in the authority, bracketed IPv6 literals validated as valid IPv6 addresses, and an optional `u16` port. Invalid URLs are rejected without truncation; if `get_ack` still exceeds the wire budget after omitting `title`, encoding fails (`None`) rather than truncating `url`.
- `title`: optional display title; control characters are stripped, whitespace is trimmed, and values are truncated to `MAX_PANEL_TITLE_CHARS` (32) characters. Omitted on the wire when absent or empty; receivers treat omitted or empty values as `None`.
- Local capability advertisement: `effective_identity` automatically includes `ui:web_panel` only when a valid `web_panel` that fits the `get_ack` wire budget is configured; manually adding `ui:web_panel` without a sendable panel is stripped.
- Cached panels are invalidated whenever a peer's identity changes or drops `ui:web_panel`, and evicted on server leave, cache overflow, or disconnect reset.

## 4. Rate Limiting & Packet Budget

Authoritative constants live in [`src/open_protocol/types.rs`](../src/open_protocol/types.rs) (`ANNOUNCE_ACK_COOLDOWN`, `QUERY_ACK_COOLDOWN`, `COMMANDS_ACK_COOLDOWN`, `PANEL_ACK_COOLDOWN`, `SELF_ANNOUNCE_DEBOUNCE`, `ACK_GLOBAL_*`, `DEFAULT_COMMANDS_FETCH_TTL`, `DEFAULT_PANEL_FETCH_TTL`, `DEFAULT_PROBE_*`, `DEFAULT_MAX_AUTO_DISCOVER_PEERS`, `MAX_PAYLOAD_BYTES`, `MAX_IDENTITY_FIELD_CHARS`, `MAX_CAPABILITIES`, `MAX_BOT_COMMANDS`, `MAX_COMMAND_*_CHARS`, `MAX_PANEL_*_CHARS`).

Wire rules not captured by numeric constants:

- Reply cooldowns are keyed by `invoker_uid`, falling back to `invoker_id` when UID is empty. `PanelGet` uses its own 5-second per-peer cooldown (`PANEL_ACK_COOLDOWN`) and shares the global ACK token bucket.
- On-demand `get_req` calls deduplicate in-flight requests per peer UID with TTL expiry (`DEFAULT_PANEL_FETCH_TTL`), rolling back on send failure so callers can retry immediately.
- Cross-channel probing probes each UID at most once per connection, removes queued peers on inbound `announce` / `announce_ack`, and clears the queue on anti-flood error `524`.
- Both raw JSON and the full TS3-escaped `plugincmd` wire line must stay strictly under `MAX_PAYLOAD_BYTES` (1024).
- Receivers sanitize untrusted fields by stripping control characters, dropping invalid panel URLs, and removing accidental leading prefixes on `commands[].name`.

## 5. Integration (`open-protocol` feature)

```toml
tsclient-rs = { version = "0.4.0", features = ["open-protocol"] }
```

- Managed async layer: `OpenProtocolHandle::attach(&client, config)` — configure panels via `OpenProtocolConfig::with_web_panel(...)` or update dynamically with `handle.set_web_panel(...)`, fetch on demand via `handle.fetch_web_panel(clid, peer_uid)`, read cached panels with `handle.peer_web_panel(uid)` / `handle.all_peer_web_panels()`, and listen for `OpenProtocolEvent::PeerWebPanelUpdated`. See runnable [`examples/open_protocol_bot.rs`](../examples/open_protocol_bot.rs) (`cargo run --example open_protocol_bot --features open-protocol`).
- Sans-IO core: [`OpenProtocolEngine`](../src/open_protocol/engine.rs).
- Without `open-protocol`: subscribe via `client.on_plugin_command(...)` and reply with `send_plugin_command` using `PluginCommandTarget::Client` and `Some(cmd.invoker_id)` after ignoring self.

## Reference Implementations

- [FlSpeak](https://github.com/Dr1mH4X/FlSpeak) (Client)
- [TeamSpeakClaw](https://github.com/Dr1mH4X/TeamSpeakClaw) (Bot)
