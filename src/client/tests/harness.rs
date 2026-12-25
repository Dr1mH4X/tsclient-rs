//! Shared test helpers and loopback UDP handshake utilities for client tests.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::client::transport::PacketType;

use super::super::*;

pub(super) fn client_updated_event(id: i32) -> ClientUpdatedEvent {
    ClientUpdatedEvent {
        id,
        changes: ClientChanges {
            nickname: Some(format!("client-{id}")),
            ..ClientChanges::default()
        },
        invoker_id: 0,
        invoker_name: String::new(),
        invoker_uid: String::new(),
        current: Some(ClientInfo {
            id,
            nickname: format!("client-{id}"),
            channel_id: 1,
            ..ClientInfo::default()
        }),
    }
}

/// Poll `fut` exactly once, so a wait registers its waker without being
/// driven to completion.
pub(super) async fn poll_once<F: Future>(mut fut: Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        let _ = fut.as_mut().poll(cx);
        std::task::Poll::Ready(())
    })
    .await;
}

pub(super) fn make_voice_packet(
    p_type: PacketType,
    seq: u16,
    sender_clid: u16,
    codec: u8,
    audio: &[u8],
    received_at: std::time::Instant,
) -> Packet {
    let mut data = Vec::with_capacity(5 + audio.len());
    data.extend_from_slice(&seq.to_be_bytes());
    data.extend_from_slice(&sender_clid.to_be_bytes());
    data.push(codec);
    data.extend_from_slice(audio);
    Packet {
        type_flagged: (p_type as u8) | crate::client::transport::PacketFlags::Unencrypted,
        id: 0,
        client_id: 0,
        generation_id: 0,
        data,
        received_at,
    }
}

pub(super) fn build_s2c_init1_step3_datagram(level: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(11 + 233);
    pkt.extend_from_slice(b"TS3INIT1");
    pkt.extend_from_slice(&101u16.to_be_bytes());
    pkt.push((PacketType::Init1 as u8) | crate::client::transport::PacketFlags::Unencrypted);
    let mut payload = vec![0u8; 233];
    payload[0] = 0x03;
    payload[64] = 2; // x = 2
    payload[128] = 7; // n = 7
    payload[129..133].copy_from_slice(&level.to_be_bytes());
    pkt.extend_from_slice(&payload);
    pkt
}

pub(super) fn build_s2c_encrypted_datagram(
    server_crypt: &mut Crypt,
    packet_type: PacketType,
    packet_id: u16,
    generation_id: u32,
    plaintext: &[u8],
    dummy: bool,
) -> Vec<u8> {
    let mut header = [0u8; 3];
    header[0..2].copy_from_slice(&packet_id.to_be_bytes());
    header[2] = packet_type as u8;
    let (key, nonce) = server_crypt
        .get_key_nonce(true, packet_id, generation_id, packet_type as u8, dummy)
        .expect("server key/nonce");
    let eax = crate::client::crypto::eax::EAX::new(&key).expect("eax");
    let (ciphertext, tag) = eax.encrypt(&nonce, &header, plaintext);
    let mut out = Vec::with_capacity(8 + 3 + ciphertext.len());
    out.extend_from_slice(&tag[..8]);
    out.extend_from_slice(&header);
    out.extend_from_slice(&ciphertext);
    out
}

/// Keep the fake server socket bound after the terminal handshake packet and
/// drain whatever the client still sends.
///
/// Dropping the fake server socket right away closes the UDP port, so the
/// client's ack for the last packet is answered by the kernel with ICMP
/// port-unreachable. On Linux that surfaces as `ECONNREFUSED` (os error 111) on
/// the client's *connected* UDP socket, and the client's read loop turns it into
/// `Error::Teamspeak("socket recv error: ...")` — which races the real handshake
/// error inside the inbound loop's `tokio::select!` and wins on a loaded runner.
pub(super) async fn drain_until_client_silent(server: &tokio::net::UdpSocket, buf: &mut [u8]) {
    while tokio::time::timeout(Duration::from_millis(200), server.recv_from(buf))
        .await
        .is_ok()
    {}
}

pub(super) fn decrypt_c2s_command_datagram(
    server_crypt: &mut Crypt,
    datagram: &[u8],
) -> (u16, String) {
    assert!(datagram.len() >= 13);
    let tag = &datagram[..8];
    let header = &datagram[8..13];
    let ciphertext = &datagram[13..];
    let packet_id = u16::from_be_bytes([header[0], header[1]]);
    let ptype = header[4] & 0x0f;
    let (key, nonce) = server_crypt
        .get_key_nonce(false, packet_id, 0, ptype, false)
        .expect("c2s key/nonce");
    let eax = crate::client::crypto::eax::EAX::new(&key).expect("eax");
    let plaintext = eax
        .decrypt(&nonce, header, ciphertext, tag)
        .expect("decrypt c2s packet");
    (
        packet_id,
        String::from_utf8(plaintext).expect("utf8 command"),
    )
}

/// Complete a loopback handshake by installing a shared secret on `inner`/`handler` and sending
/// an encrypted `initserver` (+ optional extra lines) UDP datagram from `server` to `peer`.
pub(super) async fn complete_loopback_handshake(
    inner: &Arc<Mutex<ClientInner>>,
    handler: &Arc<Mutex<PacketHandler>>,
    server: &tokio::net::UdpSocket,
    peer: std::net::SocketAddr,
    extra_lines: &str,
) -> Crypt {
    let mut shared = Crypt::new(crate::client::crypto::generate_identity(0));
    shared
        .set_shared_secret(&[7u8; 10], &[8u8; 54], &[9u8; 64])
        .unwrap();
    inner.lock().unwrap().crypt = shared.clone();
    handler
        .lock()
        .unwrap()
        .create_packet_sender()
        .set_crypt(shared.clone());

    let lines = format!("initserver aclid=7 virtualserver_version=3.13.7{extra_lines}");
    let datagram = build_s2c_encrypted_datagram(
        &mut shared.clone(),
        PacketType::Command,
        0,
        0,
        lines.as_bytes(),
        false,
    );
    server.send_to(&datagram, peer).await.unwrap();
    shared
}

/// Wait for the next Init1 datagram from a new client socket on `server`.
pub(super) async fn recv_init1_from_new_peer(
    server: &tokio::net::UdpSocket,
    previous_peer: Option<std::net::SocketAddr>,
) -> std::net::SocketAddr {
    let mut buf = [0u8; 2048];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (_, peer) = tokio::time::timeout_at(deadline, server.recv_from(&mut buf))
            .await
            .expect("timed out waiting for client Init1")
            .unwrap();
        if previous_peer != Some(peer) {
            return peer;
        }
    }
}

/// Run `client.connect()` concurrently with the loopback handshake responder and return the peer address.
pub(super) async fn connect_over_loopback(
    client: &mut Client,
    server: &tokio::net::UdpSocket,
    previous_peer: Option<std::net::SocketAddr>,
    extra_lines: &str,
) -> std::net::SocketAddr {
    let inner = Arc::clone(&client.inner);
    let handler = Arc::clone(&client.handler);
    let (res, peer) = tokio::join!(client.connect(), async {
        let peer = recv_init1_from_new_peer(server, previous_peer).await;
        complete_loopback_handshake(&inner, &handler, server, peer, extra_lines).await;
        peer
    });
    res.expect("loopback connect must succeed");
    peer
}
