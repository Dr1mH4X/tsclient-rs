//! Shared test helpers and loopback UDP handshake utilities for client tests.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::client::transport::PacketType;

use super::super::*;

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
    let mut shared =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    shared
        .set_shared_secret(&[7u8; 10], &[8u8; 54], &[9u8; 64])
        .unwrap();
    inner.lock().crypt = shared.clone();
    handler
        .lock()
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

// ---- In-memory FakeSocket and fake-server helpers (mirroring teamspeak-js/src/client/testing/fake-server.ts) ----

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};

use crate::client::transport::{DatagramSocket, SocketFactory};

/// Deterministic PRNG (mulberry32) matching `teamspeak-js`'s `prng(seed)`.
pub(super) struct TestRng {
    state: u32,
}

impl TestRng {
    pub(super) fn new(seed: u32) -> Self {
        Self { state: seed }
    }

    pub(super) fn next_u32(&mut self) -> u32 {
        self.state = self.state.wrapping_add(0x6d2b_79f5);
        let mut t = self.state;
        t = (t ^ (t >> 15)).wrapping_mul(t | 1);
        t ^= t.wrapping_add((t ^ (t >> 7)).wrapping_mul(t | 61));
        t ^ (t >> 14)
    }

    pub(super) fn usize_below(&mut self, max: usize) -> usize {
        if max <= 1 {
            return 0;
        }
        (self.next_u32() as usize) % max
    }

    pub(super) fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.usize_below(items.len())]
    }

    pub(super) fn bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.usize_below(max_len + 1);
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push((self.next_u32() & 0xff) as u8);
        }
        out
    }

    pub(super) fn exact_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push((self.next_u32() & 0xff) as u8);
        }
        out
    }

    pub(super) fn bool_one_in(&mut self, n: usize) -> bool {
        self.usize_below(n) == 0
    }
}

/// In-memory UDP socket test double matching `teamspeak-js`'s `FakeSocket`.
pub(super) struct FakeSocket {
    sent: Mutex<Vec<Vec<u8>>>,
    inbound_tx: mpsc::UnboundedSender<std::io::Result<Vec<u8>>>,
    inbound_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<std::io::Result<Vec<u8>>>>,
    connected_peer: Mutex<Option<SocketAddr>>,
    local_addr: Option<SocketAddr>,
    closed: AtomicBool,
    next_s2c_id: AtomicU16,
    connect_gate: Option<Arc<tokio::sync::Notify>>,
    connect_released: AtomicBool,
    connect_error: Option<String>,
}

impl FakeSocket {
    pub(super) fn new() -> Arc<Self> {
        Self::with_config(None, None, None)
    }

    pub(super) fn with_local_addr(addr: SocketAddr) -> Arc<Self> {
        Self::with_config(Some(addr), None, None)
    }

    pub(super) fn slow() -> Arc<Self> {
        Self::with_config(None, Some(Arc::new(tokio::sync::Notify::new())), None)
    }

    pub(super) fn failing(msg: &str) -> Arc<Self> {
        Self::with_config(None, None, Some(msg.to_string()))
    }

    fn with_config(
        local_addr: Option<SocketAddr>,
        connect_gate: Option<Arc<tokio::sync::Notify>>,
        connect_error: Option<String>,
    ) -> Arc<Self> {
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            sent: Mutex::new(Vec::new()),
            inbound_tx,
            inbound_rx: tokio::sync::Mutex::new(inbound_rx),
            connected_peer: Mutex::new(None),
            local_addr,
            closed: AtomicBool::new(false),
            next_s2c_id: AtomicU16::new(0),
            connect_gate,
            connect_released: AtomicBool::new(false),
            connect_error,
        })
    }

    pub(super) fn finish_connecting(&self) {
        self.connect_released.store(true, Ordering::SeqCst);
        if let Some(ref gate) = self.connect_gate {
            gate.notify_waiters();
        }
    }

    pub(super) fn deliver(&self, raw: Vec<u8>) {
        let _ = self.inbound_tx.send(Ok(raw));
    }

    pub(super) fn close_with_error(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            let _ = self.inbound_tx.send(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "socket closed",
            )));
        }
    }

    pub(super) fn sent_snapshot(&self) -> Vec<Vec<u8>> {
        self.sent.lock().clone()
    }

    pub(super) fn clear_sent(&self) {
        self.sent.lock().clear();
    }

    pub(super) fn next_id(&self) -> u16 {
        self.next_s2c_id.fetch_add(1, Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl DatagramSocket for FakeSocket {
    async fn connect(&self, addr: SocketAddr) -> std::io::Result<()> {
        if let Some(ref msg) = self.connect_error {
            return Err(std::io::Error::other(msg.clone()));
        }
        if let Some(ref gate) = self.connect_gate {
            while !self.connect_released.load(Ordering::SeqCst) {
                gate.notified().await;
            }
        }
        *self.connected_peer.lock() = Some(addr);
        Ok(())
    }

    async fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        self.sent.lock().push(buf.to_vec());
        Ok(buf.len())
    }

    async fn recv(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut rx = self.inbound_rx.lock().await;
        match rx.recv().await {
            Some(Ok(pkt)) => {
                let n = pkt.len().min(buf.len());
                buf[..n].copy_from_slice(&pkt[..n]);
                Ok(n)
            }
            Some(Err(err)) => Err(err),
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.local_addr
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotConnected, "unbound"))
    }

    fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        self.connected_peer
            .lock()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotConnected, "not connected"))
    }
}

/// Recording logger capturing debug, info, warn, and error messages.
#[derive(Default)]
pub(super) struct CaptureLogger {
    pub(super) debugs: Mutex<Vec<String>>,
    pub(super) infos: Mutex<Vec<String>>,
    pub(super) warns: Mutex<Vec<(String, Vec<String>)>>,
    pub(super) errors: Mutex<Vec<String>>,
}

impl CaptureLogger {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

impl Logger for CaptureLogger {
    fn debug(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let mut s = msg.to_string();
        for a in args {
            s.push(' ');
            s.push_str(&a.to_string());
        }
        self.debugs.lock().push(s);
    }

    fn info(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        self.infos.lock().push(msg.to_string());
    }

    fn warn(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let rendered = args.iter().map(|a| a.to_string()).collect();
        self.warns.lock().push((msg.to_string(), rendered));
    }

    fn error(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        self.errors.lock().push(msg.to_string());
    }
}

pub(super) fn s2c_header(id: u16, type_flagged: u8) -> [u8; 3] {
    [(id >> 8) as u8, (id & 0xff) as u8, type_flagged]
}

pub(super) fn s2c_datagram(tag: &[u8], header: [u8; 3], payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 3 + payload.len());
    out.extend_from_slice(&tag[..8]);
    out.extend_from_slice(&header);
    out.extend_from_slice(payload);
    out
}

pub(super) fn init1_packet(payload: &[u8]) -> Vec<u8> {
    s2c_datagram(b"TS3INIT1", s2c_header(101, 8), payload)
}

pub(super) fn dummy_packet(
    crypt: &mut Crypt,
    p_type: u8,
    flags: u8,
    id: u16,
    payload: &[u8],
) -> Vec<u8> {
    let header = s2c_header(id, (p_type & 0x0f) | (flags & 0xf0));
    let (key, nonce) = crypt
        .get_key_nonce(true, id, 0, p_type & 0x0f, true)
        .expect("dummy key/nonce");
    let eax = crate::client::crypto::eax::EAX::new(&key).expect("eax");
    let (ciphertext, tag) = eax.encrypt(&nonce, &header, payload);
    s2c_datagram(&tag, header, &ciphertext)
}

pub(super) fn session_packet(
    crypt: &mut Crypt,
    p_type: u8,
    flags: u8,
    id: u16,
    payload: &[u8],
    generation: u32,
) -> Vec<u8> {
    let header = s2c_header(id, (p_type & 0x0f) | (flags & 0xf0));
    let (key, nonce) = crypt
        .get_key_nonce(true, id, generation, p_type & 0x0f, false)
        .expect("session key/nonce");
    let eax = crate::client::crypto::eax::EAX::new(&key).expect("eax");
    let (ciphertext, tag) = eax.encrypt(&nonce, &header, payload);
    s2c_datagram(&tag, header, &ciphertext)
}

pub(super) fn plain_packet(
    fake_signature: &[u8],
    p_type: u8,
    flags: u8,
    id: u16,
    payload: &[u8],
) -> Vec<u8> {
    let header = s2c_header(
        id,
        (p_type & 0x0f) | (flags & 0xf0) | crate::client::transport::PacketFlags::Unencrypted,
    );
    s2c_datagram(fake_signature, header, payload)
}

pub(super) fn complete_crypto_init(crypt: &mut Crypt) {
    crypt
        .set_shared_secret(&[7u8; 10], &[9u8; 54], &[3u8; 64])
        .expect("set shared secret");
}

pub(super) async fn settle() {
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
}

pub(super) async fn until(mut condition: impl FnMut() -> bool) {
    for _ in 0..400 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(condition(), "timed out waiting for condition");
}

pub(super) type FakeSockets = Arc<Mutex<Vec<Arc<FakeSocket>>>>;

pub(super) fn fake_socket_factory() -> (SocketFactory, FakeSockets) {
    let sockets: FakeSockets = Arc::new(Mutex::new(Vec::new()));
    let sockets_c = Arc::clone(&sockets);
    let factory: SocketFactory = Arc::new(move |_family| {
        let s = FakeSocket::new();
        sockets_c.lock().push(Arc::clone(&s));
        Ok(s as Arc<dyn DatagramSocket>)
    });
    (factory, sockets)
}

pub(super) fn make_fake_client(mut options: ClientOptions) -> (Arc<Client>, FakeSockets) {
    let (factory, sockets) = fake_socket_factory();
    if options.socket_factory.is_none() {
        options.socket_factory = Some(factory);
    }
    let identity = crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
    let client = Client::new(
        identity,
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        options,
    )
    .expect("valid client options");
    (Arc::new(client), sockets)
}

pub(super) fn deliver_init_iv_raw(client: &Client, socket: &FakeSocket, omega: &str) {
    use base64::Engine as _;
    let alpha = base64::engine::general_purpose::STANDARD.encode([0x11u8; 10]);
    let beta = base64::engine::general_purpose::STANDARD.encode([0x22u8; 10]);
    let text = format!("clientinitiv alpha={alpha} beta={beta} omega={omega}");
    let mut crypt = client.inner.lock().crypt.clone();
    let pkt = dummy_packet(
        &mut crypt,
        PacketType::Command as u8,
        0x20,
        socket.next_id(),
        text.as_bytes(),
    );
    socket.deliver(pkt);
}

pub(super) async fn deliver_init_iv(client: &Client, socket: &FakeSocket, omega: &str) {
    deliver_init_iv_raw(client, socket, omega);
    until(|| client.inner.lock().crypt.crypto_init_complete).await;
}

pub(super) fn deliver_session(client: &Client, socket: &FakeSocket, text: &str) {
    let mut crypt = client.inner.lock().crypt.clone();
    let pkt = session_packet(
        &mut crypt,
        PacketType::Command as u8,
        0x20,
        socket.next_id(),
        text.as_bytes(),
        0,
    );
    socket.deliver(pkt);
}

/// Drive a full handshake over a `FakeSocket` up to `initserver`.
pub(super) async fn drive_fake_handshake(
    client: &Client,
    sockets: &Arc<Mutex<Vec<Arc<FakeSocket>>>>,
    index: usize,
    initserver: &str,
) {
    until(|| sockets.lock().len() > index && client.handler.lock().is_open()).await;
    let socket = Arc::clone(&sockets.lock()[index]);
    let omega = client.inner.lock().identity.public_key().to_string();
    deliver_init_iv(client, &socket, &omega).await;
    deliver_session(client, &socket, initserver);
}

/// Return a connected `Arc<Client>` backed by a `FakeSocket` (handshake already completed).
pub(super) async fn connected_fake_client(
    options: ClientOptions,
) -> (Arc<Client>, Arc<FakeSocket>) {
    let (client, sockets) = make_fake_client(options);
    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
    let socket = Arc::clone(&sockets.lock()[0]);
    {
        let mut inner = client.inner.lock();
        complete_crypto_init(&mut inner.crypt);
        client
            .handler
            .lock()
            .create_packet_sender()
            .set_crypt(inner.crypt.clone());
        inner.clid = 5;
        ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
    }
    Client::flush_deferred_events(&client.inner);
    connecting
        .await
        .expect("connect task join")
        .expect("connect ok");
    (client, socket)
}

/// Decrypt and reassemble all session-encrypted C2S command lines sent over `socket`.
pub(super) fn decrypt_sent_commands(client: &Client, socket: &FakeSocket) -> Vec<String> {
    let mut crypt = client.inner.lock().crypt.clone();
    let mut out = Vec::new();
    let mut in_fragment = false;
    let mut frag_buf = String::new();
    for raw in socket.sent_snapshot() {
        if raw.len() < 13 {
            continue;
        }
        let ptype = raw[12] & 0x0f;
        let flags = raw[12] & 0xf0;
        let unencrypted = (flags & crate::client::transport::PacketFlags::Unencrypted) != 0;
        let fragmented = (flags & crate::client::transport::PacketFlags::Fragmented) != 0;
        if ptype != PacketType::Command as u8 || unencrypted {
            continue;
        }
        let tag = &raw[..8];
        let header = &raw[8..13];
        let ciphertext = &raw[13..];
        let pid = u16::from_be_bytes([header[0], header[1]]);
        if let Ok((key, nonce)) = crypt.get_key_nonce(false, pid, 0, ptype, false)
            && let Ok(eax) = crate::client::crypto::eax::EAX::new(&key)
            && let Ok(pt) = eax.decrypt(&nonce, header, ciphertext, tag)
            && let Ok(chunk) = String::from_utf8(pt)
        {
            if !fragmented && !in_fragment {
                out.push(chunk);
            } else if fragmented && !in_fragment {
                in_fragment = true;
                frag_buf.clear();
                frag_buf.push_str(&chunk);
            } else if !fragmented && in_fragment {
                frag_buf.push_str(&chunk);
            } else {
                frag_buf.push_str(&chunk);
                in_fragment = false;
                out.push(std::mem::take(&mut frag_buf));
            }
        }
    }
    out
}

pub(super) fn abort_signal_aborted() -> AbortSignal {
    let sig = AbortSignal::new();
    sig.abort();
    sig
}

pub(super) fn abort_signal_timeout(ms: u64) -> AbortSignal {
    let sig = AbortSignal::new();
    let s = sig.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        s.abort_with_reason("timeout");
    });
    sig
}
