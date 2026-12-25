# TS6 screen sharing (`stream` feature)

[Back to README](../README.md)

`tsclient_rs::stream` is the control-plane wrapper for TeamSpeak 6 screen sharing (`setupstream`, watch requests, SDP/ICE pass-through, lifecycle cleanup). It contains no WebRTC, codec, or media code; SDP and ICE go to the caller's WebRTC stack.

Types, defaults, and error definitions live in [`src/stream/types.rs`](../src/stream/types.rs), [`src/stream/errors.rs`](../src/stream/errors.rs), and [`src/errors.rs`](../src/errors.rs). Runnable examples: [`examples/stream_publish.rs`](../examples/stream_publish.rs) and [`examples/stream_watch.rs`](../examples/stream_watch.rs).

## Enable and prerequisites

`stream` is optional and off by default (like `open-protocol` and `s3`, it pulls in `serde` / `serde_json` only, with no media crates):

```toml
[dependencies.tsclient-rs]
version = "0.4.0"
features = ["stream"]
```

- The server must declare `STREAM_P2P` (`STREAM_P2P_EXTENSION`) in `virtualserver_capability_extensions`. `Streams::supported()` reads cached `ServerInfo` (returns `false` before `ServerInfo` is ready or if the extension is missing; cache can survive disconnect, but sends still return `NotConnected`).
- Without any feature, `ClientInfo.is_streaming: Option<bool>` distinguishes unreported (`None`) from explicit `0` (`Some(false)`).

## Runnable examples

Only `stream-example` pulls in `webrtc` / `rtc`, solely for the examples:

```sh
# Capture VP8 IVF on macOS (use platform capture elsewhere)
ffmpeg -f avfoundation -framerate 30 -i "1:none" -t 30 \
  -c:v libvpx -b:v 5M -f ivf /tmp/screen.ivf

STREAM_IVF=/tmp/screen.ivf TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_publish --features stream-example

TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_watch --features stream-example
```

For live sessions, replace the looping IVF reader in `stream_publish.rs` with continuous capture/encode output. Dart media references: [FlSpeak](https://github.com/Dr1mH4X/FlSpeak) `lib/core/stream_publisher.dart` and `lib/core/stream_viewer.dart`.

## Media-layer constraints (TS6 interop)

Verified against TeamSpeak 6 clients (see [FlSpeak](https://github.com/Dr1mH4X/FlSpeak) and [teamspeak-js `docs/streams.md`](https://github.com/honeybbq/teamspeak-js/blob/main/docs/streams.md)):

- **Publisher**:
  - Create the offer before calling `JoinRequest::accept(offer, message)`.
  - Put video at MID 0 and audio at MID 1. Always include a send-only `m=audio` section even without an audio track; TS6 clients refuse to answer offers missing `m=audio`. With `webrtc-rs`, `add_transceiver_from_kind(Audio, Sendonly)` requires `send_encodings` or it returns `ErrInvalidDirection`.
  - Buffer local ICE candidates before `accept`; trickle once `ViewerPeer` exists, after the viewer's answer arrives.
  - One peer connection per viewer; handle `PeerEvent::{Answer, Candidate, Closed}`.
- **Viewer**:
  - Add a recvonly video transceiver before `set_remote_description(offer)`; the offer's audio section creates the matching transceiver.
  - Order: `set_remote_description` -> apply buffered remote candidates -> `create_answer` -> `set_local_description` -> `StreamView::answer`.
  - Trickle local candidates after `answer` is sent; handle renegotiation on `PeerEvent::Offer`.
- **Both sides**: use `stun:turn.teamspeak.com:3478` and `stun:turn2.teamspeak.com:3478`. Trim SDP only when the escaped command line exceeds `MAX_COMMAND_LINE_BYTES` (9,150 bytes); keep VP8/H264 and Opus first, preserving `m=audio` and MID order.

## Control-plane invariants

- **Mount scan**: if the client is connected and `ViewStatus::Live` when `Streams::new` runs, it immediately scans for `is_streaming == Some(true)` and sends `requeststreaminfo`.
- **Publishing**: transport mode is fixed to `mode=1` (P2P). `publish` validates `source`/`accessibility` (rejects `Unknown`) and `bitrate <= i32::MAX`, then awaits `setupstream` and `notifystreamstarted` matching `return_code`.
- **`JoinRequest`**: `accept(offer, message)` requires non-empty `offer`; on send failure state becomes `Failed` and the peer ends with `PeerCloseCause::Closed`. `deny(reason)` sends `decision=0` with empty `offer` (required by protocol); with `remember_denied`, up to 1024 denied UIDs are suppressed. A repeat request from the same `viewer_clid` closes the old `ViewerPeer` with `PeerCloseCause::Left` before dispatching the new request. `accept` and `deny` are single-use.
- **`ViewerPeer` / `PublishedStream::stop`**: `send_offer` emits `StreamWarningCode::OfferWithoutAudio` when `m=audio` is absent, then still sends. `close()` is local-only; `kick()` sends `removeclientfromstream` and ignores `StreamNotFound`, `StreamNotParticipating`, and `CommandNotFound`. `stop()` cleans up local stream and viewer state even on non-`5635` errors or timeout; stopping an ended stream returns `Ok(())`.
- **Watching**: `refresh_client(client_id)` deduplicates in-flight queries and cools down for 2 seconds (`REFRESH_COOLDOWN_MS`), silently ignoring self, `clid == 0`, disconnected, or unsupported servers. `watch` accepts `&str`, `&String`, or `&StreamInfo`; rejects unknown IDs (`Ended`), non-P2P (`TransportUnsupported`), and duplicate watches (`Client`). Early signaling before publisher decision buffers up to 256 entries (drops oldest and emits `StreamsEvent::Error`). `StreamView::offer()` holds the initial offer; it is not re-emitted as `PeerEvent::Offer`.
- **Disconnect & `dispose()`**: disconnect and `dispose()` end handles with `Disconnected` / `Disposed` without emitting per-stream `StreamsEvent::Stopped`. `dispose()` makes a best-effort `stopstream` / `joinstreamrequest is_remove=1` while connected and clears deny memory; dropping `Streams` alone sends nothing.
- **2-second grace period (`GONE_GRACE_MS`)**: when `client_is_streaming` turns `false`, wait 2s for `notifystreamstopped` (`StreamEndCause::Server` with `reason`); otherwise clean up with `StreamEndCause::Gone`. A new `notifystreamstarted` or `is_streaming == Some(true)` cancels the timer. Local `clid` and locally published stream IDs are exempt from `Gone`.
- **Pre-subscriber retention**: `StreamsEvent::{Error, Warning}` and `PublishedStreamEvent::{Request, Ended}` each retain up to 256 entries before the first subscriber.

## Wire protocol

| Command | Direction | Purpose |
| --- | --- | --- |
| `setupstream` | C→S | Create publication, always `mode=1` |
| `joinstreamrequest` | C→S | Watch request; `is_remove=1` leaves or withdraws |
| `respondjoinstreamrequest` | C→S | Accept (`decision=1`) or deny (`decision=0`, empty `offer`) |
| `streamsignaling` | C→S | SDP / ICE JSON pass-through |
| `stopstream` | C→S | Stop publishing |
| `removeclientfromstream` | C→S | Remove viewer |
| `requeststreaminfo` | C→S | Query client's active stream |
| `notifystream*` | S→C | Stream state and signaling notifications |

- Escaped UTF-8 byte count is checked against `MAX_COMMAND_LINE_BYTES` (9,150 bytes, excluding the appended `return_code` suffix) before sending.
- `parse_signal` accepts `offer` / `reconnectOffer` (`args` as string or object with `offer`/`sdp`), `answer` (`answer`, fallback `sdp`), `iceCandidate` (`sdp` fallback `candidate`; `mid`/`sdpMid` string or number; `mLine`/`sdpMLineIndex` number or numeric string clamped to `u16`). Unrecognized shapes pass through as `ParsedSignal::Raw(RawSignal)`.
- Outbound candidates omit `None` `sdp_mid` and `sdp_m_line_index` so peers do not fail parsing `null`.
