# Coding standards

Rules that a compiler, linter, or CI check can enforce live in code, not here:

| Rule | Enforced by |
| --- | --- |
| English only in docs and comments | `scripts/check_docs.py` |
| No `unsafe` | `[lints.rust] unsafe_code` in `Cargo.toml` |
| Ignored `#[must_use]` values | `[lints.rust] unused_must_use` |
| No `dbg!`, `todo!`, `unimplemented!` | `[lints.clippy]` in `Cargo.toml` |
| Zero warnings | CI clippy step in [publish.yml](workflows/publish.yml) |
| Version stays `0.0.0` | `scripts/check_docs.py` |
| JS-compatible camelCase exports | `src/repo_contract.rs` |
| Docs links and reachability | `scripts/check_docs.py` |

What remains is judgment that no check can make:

- First principles over pattern matching. If the motivation is unclear, stop and ask.
- Do the thing. "It depends" is a cop-out: pick a side and defend it.
- Simplest working solution. Delete code rather than guard it.
- Strong types over raw JSON or stringly data.
- Review: name the bug, give the fix, stop. No praise, no out-of-scope suggestions.
- Debug: read the code before guessing. Say what you found, where, and how to fix it once.
- Commit with Conventional Commits.
- Do not evaluate the user's question, apologize, or add unrelated follow-up suggestions.
- State which skills were used when a task ends.
