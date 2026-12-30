# TS6 screen sharing (`stream` feature)

[Back to README](../README.md)

`tsclient_rs::stream` is the control-plane wrapper for TeamSpeak 6 screen sharing (`setupstream`, watch requests, SDP/ICE pass-through, lifecycle cleanup). It contains no WebRTC, codec, or media code; SDP and ICE go to the caller's WebRTC stack.

Types, defaults, and error definitions live in [`src/stream/types.rs`](../src/stream/types.rs), [`src/stream/errors.rs`](../src/stream/errors.rs), and [`src/core/errors.rs`](../src/core/errors.rs). Runnable examples: [`examples/stream_publish.rs`](../examples/stream_publish.rs) and [`examples/stream_watch.rs`](../examples/stream_watch.rs).

## Enable and prerequisites

`stream` is optional and off by default (like `open-protocol` and `s3`, it pulls in `serde` / `serde_json` only, with no media crates):

```toml
[dependencies.tsclient-rs]
version = "0.5.4"
features = ["stream"]
```

- The server must declare `STREAM_P2P` (`STREAM_P2P_EXTENSION`) in `virtualserver_capability_extensions`. `Streams::supported()` reads `ServerCapabilities`; missing `STREAM_P2P` fails `publish`/`watch` with `StreamsUnsupportedError` (including `ServerFamily`, `version`, and `extensions`) without sending anything.
- Without any feature, `ClientInfo.is_streaming: Option<bool>` distinguishes unreported (`None`) from explicit `0` (`Some(false)`).

## Runnable examples

The examples use `webrtc` / `rtc` from `[dev-dependencies]`, while the library itself has no WebRTC dependency:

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

- **Mount scan**: if the client is connected and exposes a view when `Streams::new` (or `Streams::from_client`) runs, it immediately scans clients with `is_streaming == Some(true)` and sends `requeststreaminfo` (matching `teamspeak-js`, without gating on `ViewStatus::Live`).
- **Publishing**: transport mode is fixed to `mode=1` (P2P). `publish` validates `source`/`accessibility` (rejects `Unknown`) and `bitrate <= i32::MAX`, then awaits `setupstream` and `notifystreamstarted` matching `return_code`.
- **`JoinRequest`**: `accept(offer, message)` / `accept_with_options(offer, options)` require non-empty `offer`; on send failure state becomes `Failed` and the peer ends with `PeerCloseCause::Closed`. `deny(reason)` / `deny_with_options(options)` send `decision=0` with empty `offer` (required by protocol); with `remember_denied`, up to 1024 denied UIDs are suppressed. A repeat `notifyjoinstreamrequest` from an already-accepted viewer is ignored (matching `teamspeak-js`); a viewer may request again only after its prior `ViewerPeer` closes or leaves. `accept` and `deny` are single-use.
- **`ViewerPeer` / `PublishedStream::stop`**: `send_offer` emits `StreamWarningCode::OfferWithoutAudio` whenever `m=audio` is absent (even if the peer is closed), then sends or fails with closed error. `ViewerPeer::close()` / `close_with_options(options)` is local-only: the TeamSpeak 6 server has no command to kick a single viewer from a stream, so closing a `ViewerPeer` ends only the local signaling handle (to cut off a viewer, close its WebRTC peer connection or stop the stream). `stop(reason)` / `stop_with_options(options)` treat `5635` (`StreamNotFound`) as already stopped and leave local stream state active on non-`5635` errors or timeout; stopping an ended stream returns `Ok(())`.
- **Watching**: `watch` accepts `&str`, `&String`, or `&StreamInfo` and validates in upstream order: capability/disposed -> known stream (`Ended`) -> P2P transport (`TransportUnsupported`, rejecting non-P2P modes including `mode=0`) -> duplicate watch (`Client`) -> `options.abort` (`Aborted`, preserving the signal reason) -> command line size limit (`PayloadTooLarge`). `joinstreamrequest` uses the 10s command timeout, followed by a separate `options.timeout_ms` (default 60s) wait for the publisher's decision. Early signaling before publisher decision buffers up to 256 entries (drops oldest and emits `StreamsEvent::Error`). `StreamView::offer()` holds the initial offer; `StreamView::close()` is an alias of `leave()`.
- **Disconnect & `dispose()`**: disconnect and `dispose()` end handles with `Disconnected` / `Disposed` without emitting per-stream `StreamsEvent::Stopped`, and clear `closed_views` after ending views. `dispose()` unsubscribes all client listeners, makes a best-effort `stopstream` / `joinstreamrequest is_remove=1` while connected, and clears deny memory; dropping `Streams` unsubscribes listeners and aborts timers without sending commands.
- **2-second grace period (`GONE_GRACE_MS`)**: when `client_is_streaming` turns `false` for any client (including self, matching `teamspeak-js`), wait 2s for `notifystreamstopped` (`StreamEndCause::Server` with `reason`); otherwise clean up with `StreamEndCause::Gone`. A subsequent `is_streaming == Some(true)` (or all of that client's streams ending) cancels the timer.
- **Per-event pre-subscriber retention**: `StreamsEvent::{Error, Warning}`, `PublishedStreamEvent::{Request, Ended}`, `PeerEvent::*`, and `JoinRequestEvent::Closed` retain up to 256 entries per event bucket while no listener is attached (and again after the last listener unsubscribes). Subscribing via `.on(EventName, listener)` replays and drains only that bucket, leaving other buffered event buckets intact. Listener panics do not stop sibling listeners and propagate asynchronously.

## Wire protocol

| Command | Direction | Purpose |
| --- | --- | --- |
| `setupstream` | C→S | Create publication, always `mode=1` |
| `joinstreamrequest` | C→S | Watch request; `is_remove=1` leaves or withdraws |
| `respondjoinstreamrequest` | C→S | Accept (`decision=1`) or deny (`decision=0`, empty `offer`) |
| `streamsignaling` | C→S | SDP / ICE JSON pass-through |
| `stopstream` | C→S | Stop publishing |
| `requeststreaminfo` | C→S | Query client's active stream |
| `notifystream*` | S→C | Stream state and signaling notifications |

- Escaped UTF-8 byte count is checked against `MAX_COMMAND_LINE_BYTES` (9,150 bytes, excluding the appended `return_code` suffix) before sending. Command and notification name enums are exported as `StreamCommandName` and `StreamNotificationName`.
- `parse_signal` matches `teamspeak-js`: `offer` / `reconnectOffer` accept `args` as a string or object with `offer`/`sdp`; `answer` accepts `args.answer` string only; `iceCandidate` accepts `args.sdp` string, `args.mid` string (else `None`), and `args.mLine` uint16 number (else `None`). Unrecognized shapes pass through as `ParsedSignal::Raw(RawSignal)`.
- Outbound candidates always emit `sdp`, `mid` (string or `null`), and `mLine` (number or `null`), matching `teamspeak-js`.
