[Back to README](../README.md)

# Known dead code

These items are unused inside this crate but kept because the JS reference
exports them or because they are part of the published surface. Each one is
marked `#[allow(dead_code)]` or `#[allow(unused_imports)]`, and
`scripts/check_docs.py` fails when this page and the source disagree.

| File | Item | Why it stays |
| --- | --- | --- |
| `src/crypto/mod.rs` | `KeyNonce`, `EAX`, `aes_cmac`, `clamp_scalar`, `generate_temporary_key`, `get_shared_secret2`, `sign`, `verify_sign` re-exports | Exported crypto primitives for downstream use |
| `src/crypto/crypt.rs` | `KeyNonce::gen` | Stored but never read, same as JS |
| `src/handshake/mod.rs` | `INIT_VERSION`, `LicenseChain`, `parse_licenses` re-exports | Published constant, types, and parser |
| `src/handshake/license.rs` | `LicenseBlock::not_valid_before`, `not_valid_after` | Parsed for completeness, unread after construction |
| `src/transport/mod.rs` | camelCase packet aliases; `GenerationWindow`, `Qlz`, `OnClose`, `OnPacket` re-exports | JS-compatible naming and published types |
| `src/transport/packet.rs` | `parse_c2s_header` | Never called, same as JS |
| `src/transport/generation_window.rs` | `generation()`, `sync_to()`, `is_future_packet()`, `reset()` | Convenience methods, same as JS |
