# TS6 screen sharing (`stream` feature)

[Back to README](../README.md)

`tsclient_rs::stream` is the control-plane wrapper for TeamSpeak 6 screen sharing: it handles `setupstream`, watch requests, SDP/ICE signaling pass-through, and lifecycle cleanup. The module contains no WebRTC, codec, or media code; `offer` / `answer` / `candidate` still go to the caller's WebRTC endpoint.

Runnable code: [`examples/stream_publish.rs`](../examples/stream_publish.rs) and [`examples/stream_watch.rs`](../examples/stream_watch.rs).

## Enable and prerequisites

`stream` is optional and off by default. Only this feature pulls in `serde` / `serde_json`:

```toml
[dependencies.tsclient-rs]
version = "<latest>"
features = ["stream"]
```

The server must declare `STREAM_P2P` in `virtualserver_capability_extensions` (constant `tsclient_rs::STREAM_P2P_EXTENSION`). `Streams::supported()` reads the cached `ServerInfo`: it returns `false` while `ServerInfo` is not ready or the extension is missing, and `publish` / `watch` then return `StreamError::Unsupported`. The cache can survive a disconnect, but command sends still fail with `NotConnected`.

The core layer reads live-stream state without any feature:

- `ClientInfo::is_streaming: Option<bool>` parses `client_is_streaming` in `clientlist` (`list_clients`), `notifycliententerview`, and `notifyclientupdated`. `None` means the server did not report it; only `Some(false)` means it is not streaming.
- `ServerInfo::supports_stream_p2p()` checks the capability extension; `ServerInfo::capability_extensions()` returns the de-duplicated extension list.

## Runnable Rust examples

The library contains no WebRTC. The two examples use the [`webrtc`](https://crates.io/crates/webrtc) crate for media behind the `stream-example` feature, which exists only for the examples and is the only thing that pulls in `webrtc` / `rtc`. With only `stream` enabled the library still depends on nothing beyond `serde` / `serde_json`:

- [`examples/stream_watch.rs`](../examples/stream_watch.rs): watch the first stream or the one named by `STREAM_ID`; prints received tracks and RTP packet counts, no rendering.
- [`examples/stream_publish.rs`](../examples/stream_publish.rs): loop a VP8 IVF file as a screen share; handles watch requests, SDP answers, ICE, and stream end.

```sh
# Terminal 1: capture VP8 IVF from the macOS screen (use the platform capture tool on Linux/Windows)
ffmpeg -f avfoundation -framerate 30 -i "1:none" -t 30 \
  -c:v libvpx -b:v 5M -f ivf /tmp/screen.ivf

# Terminal 2: publish
STREAM_IVF=/tmp/screen.ivf TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_publish --features stream-example

# Terminal 3: watch
TEAMSPEAK_ADDR=127.0.0.1:9987 \
  cargo run --example stream_watch --features stream-example
```

The publish example loads the whole IVF file and loops it, which suits a repeatable recording. For long live sessions, replace the file reader with a continuous capture / encode output; the control plane and WebRTC negotiation do not change.

A Flutter client can follow the same flow: the control-plane calls match the Rust example, and [FlSpeak](https://github.com/Dr1mH4X/FlSpeak) provides media references in `lib/core/stream_publisher.dart` and `lib/core/stream_viewer.dart`.

### Media-layer constraints

Publisher:

- Create the WebRTC offer first, then call `JoinRequest::accept(offer, message)`; `accept` forwards the offer to the viewer.
- The video track must be added first (MID 0), the audio section second (MID 1). With no audio track, still add a send-only `m=audio`; TeamSpeak 6 clients do not answer an offer without an audio section. With webrtc-rs, `add_transceiver_from_kind(Audio, Sendonly)` requires `send_encodings`, otherwise it returns `ErrInvalidDirection`.
- Registering VP8 + Opus usually keeps the offer within a few KB, well under the 9,150-byte limit. Register H.264 as well and adjust codec priority when it is needed.
- Buffer local ICE candidates before `accept`; trickle them once `ViewerPeer` exists. Do not send before the viewer's answer arrives.
- Handle `PeerEvent::Answer` (`set_remote_description`), `Candidate` (`add_ice_candidate`), and `Closed` (close the peer). One peer connection per viewer.

Viewer:

- Add a recvonly video transceiver first, then hand the publisher offer to `set_remote_description`; the audio section in the offer creates the matching transceiver.
- After setting the remote description, apply buffered remote candidates, then `create_answer`, `set_local_description`, and finally `StreamView::answer`.
- Trickle local candidates after the answer is sent; buffer remote candidates until the remote description is set.
- Renegotiation arrives as `PeerEvent::Offer`; answer it through `StreamView::answer`.

Both sides use the TeamSpeak STUN pair (`stun:turn.teamspeak.com:3478`, `stun:turn2.teamspeak.com:3478`). SDP only needs trimming when the escaped form exceeds 9,150 bytes; keep VP8/H264 and Opus first, and keep `m=audio` and the MID order.

These constraints come from interop testing against TeamSpeak 6 clients. References: [FlSpeak](https://github.com/Dr1mH4X/FlSpeak) `lib/core/stream_publisher.dart` / `lib/core/stream_viewer.dart`, and the upstream [teamspeak-js Streams documentation](https://github.com/honeybbq/teamspeak-js/blob/main/docs/streams.md).

## Publishing a stream

```rust
use tsclient_rs::stream::{
    PeerEvent, PublishOptions, PublishedStreamEvent, Streams, StreamsOptions,
};

let streams = Streams::new(&client, StreamsOptions::default());
// offer_sdp is produced by the caller's WebRTC endpoint.
let published = streams.publish(PublishOptions::new("Desktop")).await?;
let mut requests = published.subscribe();

while let Some(PublishedStreamEvent::Request(request)) = requests.recv().await {
    let peer = request.accept(offer_sdp, "join").await?;
    let mut signals = peer.subscribe();
    while let Some(event) = signals.recv().await {
        if let PeerEvent::Candidate(candidate) = event {
            // hand off to the WebRTC endpoint
        }
    }
}

published.stop(0).await?;
```

`Streams::new` registers client event callbacks. If the client is already connected and the view is `ViewStatus::Live` at mount time, it immediately scans for members with `is_streaming == Some(true)` and sends `requeststreaminfo`.

`PublishOptions` defaults:

| Field | Default | Constraint |
|------|--------|------|
| `name` | empty string | none |
| `source` | `StreamSource::Screen` | `Unknown` returns `InvalidOption` before sending |
| `audio` | `false` | maps to `audio=0/1` |
| `bitrate` | `1_500_000` | must not exceed `i32::MAX` |
| `accessibility` | `StreamAccessibility::Public` | `Unknown` returns `InvalidOption` before sending |
| `viewer_limit` | `0` | `0` means unlimited |
| `timeout_ms` | `10_000` | overrides the default wait |
| `abort` | `None` | abort returns `StreamError::Aborted` |

The transport mode is fixed to `mode=1` (P2P). `publish` waits for `setupstream` and for `notifystreamstarted` with a matching `return_code`; a timeout returns `StreamError::Client`, a disconnect returns `NotConnected`, and an already disposed `Streams` returns `Disposed`.

### Handling watch requests

`PublishedStreamEvent::Request(JoinRequest)` carries `viewer()` (`ViewerIdentity { client_id, uid, nickname }`), `message()`, and `state()`.

- `accept(offer, message)`: `offer` must be non-empty. Sends `respondjoinstreamrequest decision=1` and returns the matching `ViewerPeer`. If the send fails, the request state becomes `Failed` and the peer ends with `PeerCloseCause::Closed`.
- `deny(reason)`: sends `decision=0`; the protocol requires an empty `offer`. With `remember_denied` enabled, denials are remembered per viewer UID (up to 1024) and later requests from the same UID are not dispatched.
- When the same `viewer_clid` requests again, the old `ViewerPeer` first receives `PeerEvent::Closed { cause: PeerCloseCause::Left }`, then the new request is dispatched normally. The old handle's `closed()` returns `true` and later sends fail.
- `deny` and `accept` are single-use; once the state is no longer `Pending`, they return `StreamError::Client`.

`ViewerPeer` is the publisher-side signaling handle for one viewer:

- `send_offer(sdp)`: renegotiation. Emits a `StreamWarningCode::OfferWithoutAudio` warning when `m=audio` is missing, but still sends.
- `send_candidate(&IceCandidate)`, `send_signal(cmd, args)`: pass through ICE or custom JSON.
- `close()`: closes the local session only, no server command.
- `kick(reason)`: sends `removeclientfromstream` and closes locally; `StreamNotFound`, `StreamNotParticipating`, and `CommandNotFound` from the server are non-fatal and ignored.
- `subscribe()` receives `PeerEvent::{Offer, Answer, Candidate, Signal, Closed}`.

`PublishedStream::stop(reason)` sends `stopstream`. Even when the server returns a non-`5635` error or times out, it cleans up the local stream and all viewer sessions before returning the error; an already ended stream returns `Ok(())`.

## Watching a stream

```rust
use tsclient_rs::stream::{Streams, StreamsOptions, WatchOptions};

let streams = Streams::new(&client, StreamsOptions::default());
if let Some(info) = streams.list().first() {
    let view = streams.watch(info, WatchOptions::default()).await?;
    view.answer(answer_sdp).await?;
    view.send_candidate(&ice_candidate).await?;
    view.leave().await?;
}
```

- `list()` returns `StreamInfo` in discovery order; `get(id)` looks one up by ID.
- `refresh_client(client_id)` sends `requeststreaminfo` for a client that just appeared or holds stale data. Requests are de-duplicated while in flight and cooled down for 2 seconds; self, `clid == 0`, disconnected, or unsupported servers are ignored silently. Results arrive through `StreamsEvent` and `list()`; the call does not return `Result`.
- `watch(target, options)` accepts a stream ID (`&str` / `&String`) or `&StreamInfo`. Unknown IDs return `StreamError::Ended`; `StreamTransport::Unknown(mode)` returns `TransportUnsupported`; watching the same stream twice returns `StreamError::Client`.
- By default it waits 60 seconds for the publisher; override with `WatchOptions { message, timeout_ms, abort }`.
- A publisher denial returns `StreamError::JoinDenied { stream_id, server_message }`; an accepted request with an empty `offer` returns a `Client` error after a best-effort leave command.
- Signaling that arrives before the publisher decides is buffered per stream, up to 256 entries; on overflow the oldest entry is dropped and reported through `StreamsEvent::Error`.

`StreamView` is the viewer-side handle:

- `offer()` returns the publisher's initial SDP; it is not dispatched again as `PeerEvent::Offer`.
- `answer(sdp)`, `send_candidate(&IceCandidate)`, `send_signal(cmd, args)`, `leave()`. `leave()` sends `joinstreamrequest is_remove=1` and closes the local session.
- `subscribe()` receives later `PeerEvent`s; `closed()`, `stream_id()`, and `client_id()` expose session state.

## Events and lifecycle

`StreamsEvent` events:

| Event | Fires when |
|------|------|
| `Started(StreamInfo)` / `Updated(StreamInfo)` | A new stream is discovered or its description changes |
| `Stopped(StreamStoppedEvent)` | Local `stop()`, server `notifystreamstopped`, local cleanup after a failed stop, or the 2-second grace period expires; `cause` distinguishes `Stopped` / `Server` / `Gone` |
| `ViewerJoined` / `ViewerLeft` | `notifystreamclientjoined` / `notifystreamclientleft` |
| `Warning(StreamWarning)` | Non-fatal checks such as `OfferWithoutAudio` |
| `Error(StreamError)` | Asynchronous errors such as background discovery or signaling buffer overflow |

`StreamEndCause` distinguishes `Stopped`, `Server`, `Gone`, `Disconnected`, and `Disposed`. `PeerEvent::Closed` uses `PeerCloseCause` with `Closed`, `Left`, `Stopped`, `Disconnected`, and `Disposed`. Disconnects and `dispose()` do not emit `StreamsEvent::Stopped` per stream; they end `PublishedStream` and `StreamView` handles with `Disconnected` / `Disposed`.

Auto-discovery covers these entry points:

- The current view roster when `Streams::new` mounts (`ViewStatus::Live`).
- `ViewReady` and `ViewChanged` events (idempotent scan, avoids duplicate queries).
- `ClientEnter` and `ClientUpdated`. The client's own `clid` is ignored; `is_streaming == Some(true)` cancels a pending cleanup and queries that client.
- `NotificationOverflow` rescans the current view roster.

### The 2-second grace period

When `client_is_streaming` turns `false`, the client does not delete that publisher's stream immediately; it waits for `notifystreamstopped`:

- `notifystreamstopped` within 2 seconds: end immediately with `StreamEndCause::Server`, carrying the server `reason`.
- Nothing within 2 seconds: the grace period expires and known streams for that client are cleaned up with `StreamEndCause::Gone`.
- A new `notifystreamstarted` / `is_streaming == Some(true)` cancels the timer.
- The local `clid` and locally published streams (IDs in `published`) are exempt from `Gone` cleanup.

`dispose()` stops listeners and cleans up all local sessions; while still connected it makes a best effort to send `stopstream` and `joinstreamrequest is_remove=1`, then clears the deny memory. Dropping `Streams` alone does not notify the server.

`StreamsEvent::Error` and `Warning` each retain up to 256 entries before the first subscriber; `PublishedStreamEvent` `Request` / `Ended` do the same. `JoinRequestEvent::Closed { cause }` uses `JoinRequestCloseCause::{Withdrawn, Ended}`.

## Wire constraints

| Command | Direction | Purpose |
|------|------|------|
| `setupstream` | C→S | Create a publication, always `mode=1` |
| `joinstreamrequest` | C→S | Request to watch; `is_remove=1` leaves or withdraws |
| `respondjoinstreamrequest` | C→S | Accept or deny a watch request |
| `streamsignaling` | C→S | Pass through SDP / ICE JSON |
| `stopstream` | C→S | Stop publishing |
| `removeclientfromstream` | C→S | Remove a viewer from a stream |
| `requeststreaminfo` | C→S | Query a client's active stream |
| `notifystream*` | S→C | Stream state and signaling notifications |

All commands go through `exec_command`, which handles `return_code` and throttled retries. Before sending, the escaped UTF-8 byte count is checked against `MAX_COMMAND_LINE_BYTES = 9_150` (excluding the `return_code` suffix appended afterwards); over the limit returns `StreamError::PayloadTooLarge` and no truncated command is sent.

`has_audio_section(sdp)` emits `StreamWarningCode::OfferWithoutAudio` when the SDP has no `m=audio`. The check only warns; it does not block the send.

`parse_signal` is lenient with real TS6 client payloads:

- `offer` / `reconnectOffer`: `args` may be an SDP string or an object with an `offer` or `sdp` key.
- `answer`: reads `answer`, falls back to `sdp`.
- `iceCandidate`: reads the candidate text from `sdp`, falls back to `candidate`; `mid` / `sdpMid` accept strings or numbers; `mLine` / `sdpMLineIndex` accept numbers or numeric strings and are clamped to `u16`.
- Non-JSON payloads, missing `cmd`, or unexpected shapes pass through unchanged as `ParsedSignal::Raw(RawSignal)`.

When sending a candidate, `None` `sdp_mid` and `sdp_m_line_index` are omitted from the JSON so the peer does not fail parsing a `null`.

## Errors

`StreamError` variants:

| Variant | Meaning |
|------|------|
| `Unsupported(StreamsUnsupportedError)` | The server does not declare `STREAM_P2P`, or connection info is unavailable |
| `JoinDenied(StreamJoinDeniedError)` | The publisher denied the watch request |
| `PayloadTooLarge(StreamPayloadTooLargeError)` | The escaped command line exceeds 9,150 bytes |
| `Ended(StreamEndedError)` | The stream ended, is unknown, or the server returned `5635` |
| `TransportUnsupported(StreamTransportUnsupportedError)` | Transport mode is not P2P |
| `NotConnected` | Disconnected |
| `Disposed` | `Streams` was disposed |
| `Aborted` | `AbortSignal` fired |
| `InvalidOption(String)` | Invalid publish option |
| `Client(Error)` | Any other client or server error |

`StreamError::server_error_code()` returns the underlying numeric code; `is_server_error_code(code)` matches an `ErrorCode`:

| `ErrorCode` | Value | Meaning |
|-------------|----|------|
| `CommandNotFound` | `0x0100` | The server does not support the command |
| `StreamNotFound` | `0x1603` | The stream does not exist or ended |
| `StreamNotParticipating` | `0x1604` | The client is not in that stream |
| `StreamAlreadyJoined` | `0x1606` | Already joined |
| `StreamJoinRequestRedacted` | `0x1607` | The watch request was hidden |

## Full examples

- [`examples/stream_publish.rs`](../examples/stream_publish.rs): publish, handle requests, deny, ICE, stream end, and cleanup.
- [`examples/stream_watch.rs`](../examples/stream_watch.rs): discover, watch, answer, trickle ICE, and RTP statistics.

Both examples need the `stream-example` feature and a TeamSpeak 6 server that supports `STREAM_P2P`; run commands are above.
