<div align="center">

# tsclient-rs

**A 1:1 clean-room Rust port of [teamspeak-js](https://github.com/honeybbq/teamspeak-js) for the TeamSpeak 3 / 5 / 6 client protocol.**
Excludes ServerQuery; adds optional extras such as OpenProtocol and network telemetry.

[![CI](https://github.com/Dr1mH4X/tsclient-rs/actions/workflows/publish.yml/badge.svg)](https://github.com/Dr1mH4X/tsclient-rs/actions/workflows/publish.yml)
[![Rust](https://img.shields.io/badge/Rust-2024-orange?logo=rust&logoColor=white)](https://crates.io/crates/tsclient-rs)
[![TeamSpeak](https://img.shields.io/badge/TeamSpeak-3%2F5%2F6-blue?logo=teamspeak&logoColor=white)](https://teamspeak.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

</div>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Dr1mH4X/Dr1mH4X/main/used_by/tsclient-rs/showcase-dark.svg">
  <img width="100%" alt="Projects using tsclient-rs" src="https://raw.githubusercontent.com/Dr1mH4X/Dr1mH4X/main/used_by/tsclient-rs/showcase-light.svg">
</picture>

## Start here

| Task | Read |
| --- | --- |
| Connect a bot, handle events, send commands | [Quick start](docs/examples.md#quick-start) |
| Look up a public method | [API reference](docs/api.md) |
| Copy a full example | [Examples](docs/examples.md) |
| Publish or watch a TS6 screen share | [Screen sharing](docs/stream.md) · [publisher](examples/stream_publish.rs) · [viewer](examples/stream_watch.rs) |
| Implement bot discovery and slash commands | [OpenProtocol spec](docs/open-protocol.md) |

## Install

```toml
[dependencies]
tsclient-rs = "0.5.4"
```

The default build has no optional dependencies. Features: `open-protocol` (typed identity and slash-command discovery), `stream` (TS6 screen-share control plane, SDP/ICE pass-through), `s3` (TS6 presigned file transfer), `stream-example` (enables `stream`; the runnable examples' `webrtc` / `rtc` deps live in `[dev-dependencies]`).

## What it does

- Handshake: ECDH key exchange, RSA puzzle, EAX transport; SRV, TSDNS, and direct addresses; 1,536 `ClientVersion` presets
- Commands and events, typed/line/event middleware chains, `ClientTrace`, and diagnostics channels
- Live channel/client/server view, groups, permissions, instance/server APIs, moderation, classic and S3 file transfer, icons, avatars
- Voice packets and whisper targets; TS6 screen-share signaling without bundling WebRTC
- Async on `tokio`, graceful shutdown, zero `unsafe`

## Build and check

```sh
cargo check --all-targets --all-features
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
python3 scripts/check_docs.py
```

CI runs the same sequence from [publish.yml](.github/workflows/publish.yml).

### Live suite

`tests/live/` ports the voice relay, end-of-speech, and lost-clientek cases of the `teamspeak-js` live integration suite. Its tests are ignored by default and run against a real server; set `TEAMSPEAK_SERVER_PASSWORD` when the server has one:

```sh
TEAMSPEAK_ADDR=127.0.0.1:9987 cargo test --all-features --test live -- --ignored --test-threads=1
```

CI runs it against TeamSpeak 3 and TeamSpeak 6 containers, and a tag publishes only after both pass. The suite opens a dozen connections from one IP within seconds, which a server's default antiflood answers with a temporary ban (error 3329); [live-fixture.sh](scripts/live-fixture.sh) relaxes that limit on a throwaway container.

## Related

- [teamspeak-js](https://github.com/honeybbq/teamspeak-js) — TypeScript reference implementation
- [teamspeak-go](https://github.com/honeybbq/teamspeak-go) — original Go implementation
- [TS3AudioBot](https://github.com/Splamy/TS3AudioBot) — protocol reference

## License

[MIT](LICENSE)

> TeamSpeak is a registered trademark of [TeamSpeak Systems GmbH](https://teamspeak.com/). This project is not affiliated with, endorsed by, or associated with TeamSpeak Systems GmbH in any way.
