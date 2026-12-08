# AGENTS.md

tsclient-rs is a clean-room Rust port of [teamspeak-js](https://github.com/honeybbq/teamspeak-js) (main reference) and [teamspeak-go](https://github.com/honeybbq/teamspeak-go).

## Read the reference first

`src/` mirrors the JS reference `src/` one-to-one. Before changing behavior or naming, read the matching JS file; when the port and the reference disagree, the reference wins. Clone it to a temp directory and delete it afterwards.

Public camelCase exports (`sendTextMessage`, `clientMove`, ...) are compatibility surface, not style drift. `src/lib.rs` re-exports them and `src/repo_contract.rs` fails when one disappears.

## Checks

CI runs what [README](README.md#build-and-check) lists. Language, links, dead-code and version rules are enforced by `scripts/check_docs.py`; do not restate them in prose.

## Judgment calls

The rules a check cannot make are in [.github/copilot-instructions.md](.github/copilot-instructions.md).

- Fail fast: no compatibility shims, no defensive patches, no speculative features.
- No abstraction for a single call site. Three similar blocks beat a premature one.
- Fix the cause of a warning. The crate-level clippy list in `src/lib.rs` is frozen; remove entries only by fixing the code.
- Read a file before editing it, and do not add docstrings or types to code you did not touch.
- Public API changes update [docs/api.md](docs/api.md) in the same commit.
