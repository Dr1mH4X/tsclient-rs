# AGENTS.md

1:1 clean-room Rust port of [teamspeak-js](https://github.com/honeybbq/teamspeak-js) (primary, excluding ServerQuery; plus Rust-side extras such as OpenProtocol and network telemetry) and [teamspeak-go](https://github.com/honeybbq/teamspeak-go).

## Reference and compatibility

- `src/` mirrors `teamspeak-js/src/` 1:1 for all non-ServerQuery modules (ServerQuery is out of scope; optional extras like OpenProtocol and network telemetry are maintained here). Before changing behavior or naming, read the matching JS file (clone to a temp dir, delete afterwards); JS wins on disagreement.
- Public camelCase exports in `src/lib.rs` are compatibility surface, not style drift.

## Judgment calls

- Fail fast: no compatibility shims, defensive patches, or speculative features.
- No abstraction for a single call site; three similar blocks beat a premature one.
- Fix warning causes rather than suppressing them.
- Do not add docstrings or types to code you did not touch.
- Record non-obvious wire or lifecycle contracts in [docs/api.md](docs/api.md); signatures live in `src/lib.rs`.
