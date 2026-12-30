//! Voice-protocol-only client APIs — mirrors `teamspeak-js/src/client/api/`.

pub mod voice;

pub use voice::{
    get_channel_description, get_server_variables, mute_clients, set_query_login,
    subscribe_all_channels, subscribe_channel, unmute_clients, unsubscribe_all_channels,
    unsubscribe_channel, verify_channel_password, verify_server_password,
};
