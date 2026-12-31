//! Live suites against a real TeamSpeak server, mirroring `teamspeak-js`
//! `test/seam/live/client/`.
//!
//! Every test is ignored by default and needs `TEAMSPEAK_ADDR` (plus
//! `TEAMSPEAK_SERVER_PASSWORD` when the server has one):
//!
//! ```sh
//! TEAMSPEAK_ADDR=127.0.0.1:9987 cargo test --all-features --test live -- --ignored --test-threads=1
//! ```

mod helpers;
mod transport_loss;
mod voice_features;
mod voice_relay;
