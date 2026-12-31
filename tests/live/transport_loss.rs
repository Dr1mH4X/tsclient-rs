//! Connects over a socket that loses a datagram the handshake depends on.
//! Mirrors `teamspeak-js` `test/seam/live/client/transport-loss.integration.test.ts`.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tsclient_rs::{Client, ClientOptions, ClientStatus, generate_identity_sync};

use crate::helpers::{
    COMMAND, client_options, connect_once, disconnect_all, packet_id, packet_type,
    rewriting_socket_factory, run_tag, voice_addr,
};

#[derive(Debug, Default)]
struct DropStats {
    count: usize,
    dropped_packet_id: Option<u16>,
    retransmissions: usize,
}

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn connects_when_the_first_clientek_datagram_is_lost() {
    let stats = Arc::new(Mutex::new(DropStats::default()));
    let recorder = Arc::clone(&stats);
    // The first Command datagram the client sends is clientek.
    let socket_factory = rewriting_socket_factory(Arc::new(move |datagram| {
        if packet_type(datagram) == Some(COMMAND) {
            let id = packet_id(datagram);
            let mut stats = recorder.lock();
            if stats.count == 0 {
                stats.count = 1;
                stats.dropped_packet_id = id;
                return None;
            }
            if id.is_some() && id == stats.dropped_packet_id {
                stats.retransmissions += 1;
            }
        }
        Some(datagram.to_vec())
    }));
    let identity = generate_identity_sync(8).expect("generate identity");
    let mut client = Client::new(
        identity,
        voice_addr(),
        format!("ts-rs-loss-{}", run_tag()),
        ClientOptions {
            socket_factory: Some(socket_factory),
            ..client_options()
        },
    )
    .expect("valid client options");

    let connected = connect_once(&mut client, Duration::from_secs(20)).await;
    let status = client.status();
    disconnect_all(&[&client]).await;

    connected.expect("connect after a lost clientek");
    let stats = stats.lock();
    assert_eq!(stats.count, 1);
    assert_eq!(status, ClientStatus::Connected);
    assert!(stats.retransmissions > 0, "clientek was sent again");
}
