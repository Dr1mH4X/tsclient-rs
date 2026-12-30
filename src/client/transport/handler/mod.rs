//! UDP packet handler — connection lifecycle, public handles, and background I/O loop.

mod outbound;
mod receive;
mod resend;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::net::UdpSocket;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::watch;

use crate::Error;
use crate::client::crypto::Crypt;
use crate::client::handshake::process_init1;
use crate::core::types::{AbortSignal, Logger};

/// Transport-level datagram socket abstraction (mirrors JS `DatagramSocket`).
///
/// Lets callers route TeamSpeak UDP traffic through a custom proxy, tunnel,
/// or in-memory test double via [`SocketFactory`].
#[async_trait::async_trait]
pub trait DatagramSocket: Send + Sync {
    async fn connect(&self, addr: SocketAddr) -> std::io::Result<()>;
    async fn send(&self, buf: &[u8]) -> std::io::Result<usize>;
    async fn recv(&self, buf: &mut [u8]) -> std::io::Result<usize>;
    fn local_addr(&self) -> std::io::Result<SocketAddr>;
    fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "peer_addr not supported",
        ))
    }
}

#[async_trait::async_trait]
impl DatagramSocket for UdpSocket {
    async fn connect(&self, addr: SocketAddr) -> std::io::Result<()> {
        UdpSocket::connect(self, addr).await
    }

    async fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        UdpSocket::send(self, buf).await
    }

    async fn recv(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        UdpSocket::recv(self, buf).await
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        UdpSocket::local_addr(self)
    }

    fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        UdpSocket::peer_addr(self)
    }
}

/// Factory creating a [`DatagramSocket`] for IPv4 (`4`) or IPv6 (`6`) (mirrors JS `SocketFactory`).
pub type SocketFactory = Arc<dyn Fn(u8) -> std::io::Result<Arc<dyn DatagramSocket>> + Send + Sync>;

use super::generation_window::GenerationWindow;
use super::packet::{Packet, PacketFlags, PacketType};
use super::traffic::{
    PacketLoss, PacketLossEstimator, RoundTrip, RoundTripEstimator, TrafficMeter, TrafficSnapshot,
};

use self::outbound::{send_fragmented, send_group_whisper, send_voice, send_whisper};
use self::receive::{
    deliver_packets, deliver_receive_error, handle_raw_packet_collect, update_post_receive_state,
};
use self::resend::{check_resends_collect, deliver_close, mark_closed};

const MAX_OUT_PACKET_SIZE: usize = 500;
const RECEIVE_PACKET_WINDOW_SIZE: u32 = 1024;
const UNACKED_RECEIVE_WINDOW_SIZE: u32 = 1 << 15;
const PING_INTERVAL_MS: u64 = 5000;
const PACKET_TIMEOUT_MS: u64 = 60000;
const MAX_RETRY_INTERVAL_MS: u64 = 1000;
const HEADER_SIZE: usize = 5;
const TAG_SIZE: usize = 8;
const VOICE_HEADER_SIZE: usize = 3;
const WHISPER_HEADER_SIZE: usize = 5;
const GROUP_WHISPER_HEADER_SIZE: usize = 13;
const RESEND_BASE_INTERVAL_MS: u64 = 500;
const RESEND_LOOP_INTERVAL_MS: u64 = 100;
const MAX_PENDING_PINGS: usize = 16;
const COMMAND_HOLE_TIMEOUT_MS: u64 = 5_000;

/// Largest audio payload a voice packet carries (`500 - 8 tag - 5 header - 3 voice header`).
pub const MAX_VOICE_FRAME_SIZE: usize = 484;
/// Maximum client targets carried by one direct whisper packet.
pub const MAX_WHISPER_CLIENTS: usize = 32;
/// Maximum channel targets carried by one direct whisper packet (`u8` count wire limit).
pub const MAX_WHISPER_CHANNELS: usize = 255;
/// Largest incoming UDP datagram accepted before decryption or queueing.
pub const MAX_DATAGRAM_SIZE: usize = 4096;
/// Maximum total payload bytes buffered across both command receive queues.
pub const MAX_QUEUED_BYTES: usize = 1 << 20;
/// Maximum reassembled command payload size across fragments.
pub const MAX_REASSEMBLED_SIZE: usize = 1 << 20;

pub type OnPacket = Box<dyn FnMut(Packet) + Send>;
pub type OnClose = Box<dyn FnMut(Option<Error>) + Send>;
/// Called with the socket once it is open, before the handshake's first packet is sent.
pub type OnOpen = Box<dyn FnMut(Arc<dyn DatagramSocket>) + Send>;
/// Called when a received datagram cannot be handled or packet delivery fails.
pub type OnReceiveError = Box<dyn FnMut(Error) + Send>;

struct ResendPacket {
    packet: Packet,
    first_send: Instant,
    last_send: Instant,
    retry_count: u32,
    next_interval: u64,
    dummy: bool,
}

struct HandlerCore {
    crypt: Crypt,
    client_id: u16,
    closed: bool,
    last_message_received: Instant,
    packet_counter: [u16; 9],
    generation_counter: [u32; 9],
    recv_window_command: GenerationWindow,
    recv_window_command_low: GenerationWindow,
    recv_window_voice: GenerationWindow,
    recv_window_voice_whisper: GenerationWindow,
    recv_window_ping: GenerationWindow,
    recv_window_pong: GenerationWindow,
    send_window_command: GenerationWindow,
    send_window_command_low: GenerationWindow,
    command_queue: HashMap<u16, Packet>,
    command_low_queue: HashMap<u16, Packet>,
    queued_bytes: usize,
    dummy_command_ids: HashSet<u16>,
    ack_manager: HashMap<i64, ResendPacket>,
    ack_order: VecDeque<i64>,
    resends: u64,
    init_packet_check: Option<ResendPacket>,
    next_command_id: u16,
    next_command_low_id: u16,
    pending_sends: Vec<Vec<u8>>,
    started_at: Instant,
    traffic: TrafficMeter,
    round_trip: RoundTripEstimator,
    packet_loss: PacketLossEstimator,
    /// When each keepalive ping still waiting for its pong was sent, by packet id.
    pings_sent: VecDeque<(u16, Instant)>,
    logger: Arc<dyn Logger>,
}

#[derive(Clone)]
struct CallbackHandles {
    on_packet: Arc<Mutex<Option<OnPacket>>>,
    on_close: Arc<Mutex<Option<OnClose>>>,
    on_open: Arc<Mutex<Option<OnOpen>>>,
    on_receive_error: Arc<Mutex<Option<OnReceiveError>>>,
}

impl CallbackHandles {
    fn new() -> Self {
        Self {
            on_packet: Arc::new(Mutex::new(None)),
            on_close: Arc::new(Mutex::new(None)),
            on_open: Arc::new(Mutex::new(None)),
            on_receive_error: Arc::new(Mutex::new(None)),
        }
    }

    fn clear(&self) {
        self.on_packet.lock().take();
        self.on_close.lock().take();
        self.on_open.lock().take();
        self.on_receive_error.lock().take();
    }
}

struct ClearCallbacksOnDrop(CallbackHandles);

impl Drop for ClearCallbacksOnDrop {
    fn drop(&mut self) {
        self.0.clear();
    }
}

// ---- PacketSender (lightweight handle for bg tasks) --------------------------

/// A lightweight handle that can send packets, cloned for background tasks.
#[derive(Clone)]
pub struct PacketSender {
    core: Arc<Mutex<HandlerCore>>,
    send_tx: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,
    callbacks: CallbackHandles,
}

impl PacketSender {
    pub fn set_crypt(&self, crypt: Crypt) {
        let mut core = self.core.lock();
        core.crypt = crypt;
    }

    pub fn send_packet(&self, p_type: PacketType, data: Vec<u8>, flags: u8) {
        send_fragmented(&self.core, &self.send_tx, p_type, data, flags);
    }

    /// Total packets resent by this handler so far.
    pub fn resends(&self) -> u64 {
        self.core.lock().resends
    }

    /// Whether a dummy-keyed `clientek` ACK is still pending.
    pub fn client_ek_pending(&self) -> bool {
        !self.core.lock().dummy_command_ids.is_empty()
    }

    pub fn set_client_id(&self, id: i32) {
        let mut core = self.core.lock();
        core.client_id = id as u16;
    }

    pub fn received_final_init_ack(&self) {
        let mut core = self.core.lock();
        core.init_packet_check = None;
    }

    /// What this connection has carried so far, per direction and class.
    pub fn traffic_snapshot(&self) -> TrafficSnapshot {
        self.core.lock().traffic_snapshot()
    }

    /// The keepalive round-trip time, or `None` before the first pong.
    pub fn round_trip(&self) -> Option<RoundTrip> {
        self.core.lock().round_trip()
    }

    /// Server-to-client packet loss over the trailing 60-second window.
    pub fn packet_loss(&self) -> Option<PacketLoss> {
        self.core.lock().packet_loss()
    }

    /// Close the handler — mirrors `PacketHandler::close()`.
    /// Sets closed flag, signals shutdown, drops the send channel, and releases callbacks.
    pub fn close(&self) {
        let mut core = self.core.lock();
        if core.closed {
            return;
        }
        core.closed = true;
        drop(core);

        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(true);
        }
        self.send_tx.lock().take();
        self.callbacks.clear();
    }
}

pub struct PacketHandler {
    callbacks: CallbackHandles,
    core: Arc<Mutex<HandlerCore>>,
    send_tx: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,
    bg_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl PacketHandler {
    pub fn set_on_packet(&self, cb: OnPacket) {
        if self.core.lock().closed {
            return;
        }
        *self.callbacks.on_packet.lock() = Some(cb);
    }

    pub fn set_on_close(&self, cb: OnClose) {
        if self.core.lock().closed {
            return;
        }
        *self.callbacks.on_close.lock() = Some(cb);
    }

    #[cfg(test)]
    pub fn set_on_open(&self, cb: OnOpen) {
        if self.core.lock().closed {
            return;
        }
        *self.callbacks.on_open.lock() = Some(cb);
    }

    pub fn set_on_receive_error(&self, cb: OnReceiveError) {
        if self.core.lock().closed {
            return;
        }
        *self.callbacks.on_receive_error.lock() = Some(cb);
    }

    pub fn new(crypt: Crypt, logger: Arc<dyn Logger>) -> Self {
        Self {
            callbacks: CallbackHandles::new(),
            core: Arc::new(Mutex::new(HandlerCore {
                crypt,
                client_id: 0,
                closed: false,
                last_message_received: Instant::now(),
                packet_counter: [0u16; 9],
                generation_counter: [0u32; 9],
                recv_window_command: GenerationWindow::new(1 << 16, RECEIVE_PACKET_WINDOW_SIZE),
                recv_window_command_low: GenerationWindow::new(1 << 16, RECEIVE_PACKET_WINDOW_SIZE),
                recv_window_voice: GenerationWindow::new(1 << 16, UNACKED_RECEIVE_WINDOW_SIZE),
                recv_window_voice_whisper: GenerationWindow::new(
                    1 << 16,
                    UNACKED_RECEIVE_WINDOW_SIZE,
                ),
                recv_window_ping: GenerationWindow::new(1 << 16, UNACKED_RECEIVE_WINDOW_SIZE),
                recv_window_pong: GenerationWindow::new(1 << 16, UNACKED_RECEIVE_WINDOW_SIZE),
                send_window_command: GenerationWindow::new(1 << 16, RECEIVE_PACKET_WINDOW_SIZE),
                send_window_command_low: GenerationWindow::new(1 << 16, RECEIVE_PACKET_WINDOW_SIZE),
                command_queue: HashMap::new(),
                command_low_queue: HashMap::new(),
                queued_bytes: 0,
                dummy_command_ids: HashSet::new(),
                ack_manager: HashMap::new(),
                ack_order: VecDeque::new(),
                resends: 0,
                init_packet_check: None,
                next_command_id: 0,
                next_command_low_id: 0,
                pending_sends: Vec::new(),
                started_at: Instant::now(),
                traffic: TrafficMeter::new(),
                round_trip: RoundTripEstimator::new(),
                packet_loss: PacketLossEstimator::new(MAX_PENDING_PINGS),
                pings_sent: VecDeque::with_capacity(MAX_PENDING_PINGS),
                logger: logger.clone(),
            })),
            send_tx: Arc::new(Mutex::new(None)),
            shutdown_tx: Arc::new(Mutex::new(None)),
            bg_handle: Mutex::new(None),
        }
    }

    /// Total packets resent by this handler so far.
    #[cfg(test)]
    pub fn resends(&self) -> u64 {
        self.core.lock().resends
    }

    /// Whether the transport socket is currently open.
    pub fn is_open(&self) -> bool {
        !self.core.lock().closed && self.send_tx.lock().is_some()
    }

    /// Whether a dummy-keyed `clientek` ACK is still pending.
    pub fn client_ek_pending(&self) -> bool {
        !self.core.lock().dummy_command_ids.is_empty()
    }

    #[cfg(test)]
    pub fn set_client_id(&self, id: i32) {
        let mut core = self.core.lock();
        core.client_id = id as u16;
    }

    #[cfg(test)]
    pub fn received_final_init_ack(&self) {
        let mut core = self.core.lock();
        core.init_packet_check = None;
    }

    pub fn close(&self) {
        let mut core = self.core.lock();
        if core.closed {
            return;
        }
        core.closed = true;
        drop(core);

        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(true);
        }
        self.send_tx.lock().take();
        self.callbacks.clear();
    }

    /// Take the background task handle (must call `close()` first).
    pub fn take_handle(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.bg_handle.lock().take()
    }

    #[cfg(test)]
    pub(crate) async fn bind_socket(addr: &str) -> Result<Arc<UdpSocket>, crate::Error> {
        let (host, port) = crate::core::helpers::parse_connect_address(addr)?;
        let resolved = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(|e| Error::Teamspeak(format!("could not resolve {host}: {e}")))?
            .next()
            .ok_or_else(|| Error::Teamspeak(format!("could not resolve {host}")))?;

        let bind_addr = if resolved.is_ipv6() {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        let socket = Arc::new(UdpSocket::bind(bind_addr).await?);
        socket.connect(resolved).await?;
        Ok(socket)
    }

    pub(crate) async fn bind_datagram_socket(
        addr: &str,
        factory: Option<&SocketFactory>,
        signal: Option<&AbortSignal>,
    ) -> Result<(Arc<dyn DatagramSocket>, SocketAddr), crate::Error> {
        let (host, port) = crate::core::helpers::parse_connect_address(addr)?;
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }

        let lookup_fut = tokio::net::lookup_host((host.as_str(), port));
        let lookup_res = if let Some(sig) = signal {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
                res = lookup_fut => res,
            }
        } else {
            lookup_fut.await
        };

        let resolved = lookup_res
            .map_err(|e| Error::Teamspeak(format!("could not resolve {host}: {e}")))?
            .next()
            .ok_or_else(|| Error::Teamspeak(format!("could not resolve {host}")))?;

        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }

        let socket: Arc<dyn DatagramSocket> = if let Some(factory) = factory {
            let family = if resolved.is_ipv6() { 6 } else { 4 };
            factory(family)?
        } else {
            let bind_addr = if resolved.is_ipv6() {
                "[::]:0"
            } else {
                "0.0.0.0:0"
            };
            Arc::new(UdpSocket::bind(bind_addr).await?)
        };

        if let Some(sig) = signal {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
                res = socket.connect(resolved) => res?,
            }
        } else {
            socket.connect(resolved).await?;
        }

        Ok((socket, resolved))
    }

    #[cfg(test)]
    pub(crate) fn start_with_socket(&self, socket: Arc<UdpSocket>) {
        let dyn_socket: Arc<dyn DatagramSocket> = socket;
        self.start(dyn_socket);
    }

    /// Take over a connected socket and start the handshake on it.
    pub fn start(&self, socket: Arc<dyn DatagramSocket>) {
        {
            let mut core = self.core.lock();
            if core.closed {
                return;
            }
            core.last_message_received = Instant::now();
            core.packet_counter[PacketType::Command as usize] = 1;
            core.packet_counter[PacketType::Init1 as usize] = 101;
        }
        let (send_tx, send_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let callbacks = self.callbacks.clone();
        let core = Arc::clone(&self.core);
        let bg_socket = Arc::clone(&socket);

        let handle = tokio::spawn(async move {
            bg_task(core, bg_socket, send_rx, shutdown_rx, callbacks).await;
        });

        *self.bg_handle.lock() = Some(handle);
        *self.send_tx.lock() = Some(send_tx);
        *self.shutdown_tx.lock() = Some(shutdown_tx);
    }

    pub(crate) fn start_with_datagram_socket(&self, socket: Arc<dyn DatagramSocket>) {
        self.start(socket);
    }

    #[cfg(test)]
    pub async fn connect_with_options(
        &self,
        addr: &str,
        factory: Option<&SocketFactory>,
        signal: Option<&AbortSignal>,
    ) -> Result<(), crate::Error> {
        if self.core.lock().closed {
            return Err(Error::not_connected());
        }
        let (socket, _) = Self::bind_datagram_socket(addr, factory, signal).await?;
        if self.core.lock().closed {
            return Err(Error::not_connected());
        }
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }
        if let Some(mut on_open) = self.callbacks.on_open.lock().take() {
            on_open(Arc::clone(&socket));
        }
        self.start(socket);
        Ok(())
    }

    pub fn send_packet(&self, p_type: PacketType, data: Vec<u8>, flags: u8) {
        send_fragmented(&self.core, &self.send_tx, p_type, data, flags);
    }

    pub fn send_voice_packet(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        send_voice(&self.core, &self.send_tx, data, codec)
    }

    pub fn send_whisper_packet(
        &self,
        data: &[u8],
        target_client_ids: &[i32],
        codec: i32,
        target_channel_ids: &[u64],
    ) -> Result<(), Error> {
        send_whisper(
            &self.core,
            &self.send_tx,
            data,
            target_client_ids,
            codec,
            target_channel_ids,
        )
    }

    pub fn send_group_whisper_packet(
        &self,
        data: &[u8],
        group_type: u8,
        scope: u8,
        target_id: u64,
        codec: i32,
    ) -> Result<(), Error> {
        send_group_whisper(
            &self.core,
            &self.send_tx,
            data,
            group_type,
            scope,
            target_id,
            codec,
        )
    }

    /// What this connection has carried so far, per direction and class.
    pub fn traffic_snapshot(&self) -> TrafficSnapshot {
        self.core.lock().traffic_snapshot()
    }

    /// The keepalive round-trip time, or `None` before the first pong.
    pub fn round_trip(&self) -> Option<RoundTrip> {
        self.core.lock().round_trip()
    }

    /// Server-to-client packet loss over the trailing 60-second window.
    pub fn packet_loss(&self) -> Option<PacketLoss> {
        self.core.lock().packet_loss()
    }

    /// Create a lightweight [`PacketSender`] handle for use in background tasks.
    pub fn create_packet_sender(&self) -> PacketSender {
        PacketSender {
            core: Arc::clone(&self.core),
            send_tx: Arc::clone(&self.send_tx),
            shutdown_tx: Arc::clone(&self.shutdown_tx),
            callbacks: self.callbacks.clone(),
        }
    }
}

impl Drop for PacketHandler {
    fn drop(&mut self) {
        self.close();
    }
}

// ---- Background task ---------------------------------------------------------

async fn send_datagram(
    core: &Arc<Mutex<HandlerCore>>,
    socket: &Arc<dyn DatagramSocket>,
    bytes: &[u8],
) -> std::io::Result<usize> {
    core.lock().record_sent_datagram(bytes);
    let res = socket.send(bytes).await;
    if let Err(ref err) = res {
        core.lock()
            .logger
            .warn("udp send error", &[&err.to_string()]);
    }
    res
}

async fn bg_task(
    core: Arc<Mutex<HandlerCore>>,
    socket: Arc<dyn DatagramSocket>,
    mut send_rx: UnboundedReceiver<Vec<u8>>,
    mut shutdown_rx: watch::Receiver<bool>,
    callbacks: CallbackHandles,
) {
    let _clear_callbacks = ClearCallbacksOnDrop(callbacks.clone());
    let on_packet = &callbacks.on_packet;
    let on_close = &callbacks.on_close;
    let on_receive_error = &callbacks.on_receive_error;

    let init1_result: Result<Option<Vec<u8>>, Error> = {
        let mut c = core.lock();
        let result = process_init1(&mut c.crypt, None);
        match result {
            Ok(Some(init1_data)) => c
                .build_and_track_packet(PacketType::Init1, init1_data, 0, true)
                .map(Some),
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        }
    };

    match init1_result {
        Ok(Some(bytes)) => {
            if send_datagram(&core, &socket, &bytes).await.is_err() {
                let close_err =
                    mark_closed(&mut core.lock(), Some(Error::from("failed to send init1")));
                if let Some(err) = close_err {
                    deliver_close(on_close, err);
                }
                return;
            }
        }
        Ok(None) => {}
        Err(e) => {
            let close_err = mark_closed(&mut core.lock(), Some(e));
            if let Some(err) = close_err {
                deliver_close(on_close, err);
            }
            return;
        }
    }

    let mut recv_buf = vec![0u8; 65535];
    let now = tokio::time::Instant::now();
    let ping_period = Duration::from_millis(PING_INTERVAL_MS);
    let resend_period = Duration::from_millis(RESEND_LOOP_INTERVAL_MS);
    let mut ping_interval = tokio::time::interval_at(now + ping_period, ping_period);
    let mut resend_interval = tokio::time::interval_at(now + resend_period, resend_period);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                break;
            }
            result = socket.recv(&mut recv_buf) => {
                let n = match result {
                    Ok(n) => n,
                    Err(e) => {
                        let close_err = {
                            let mut c = core.lock();
                            c.logger.error("udp error", &[&e.to_string()]);
                            mark_closed(&mut c, Some(Error::from(format!("socket recv error: {e}"))))
                        };
                        if let Some(err) = close_err {
                            deliver_close(on_close, err);
                        }
                        break;
                    }
                };
                let received_at = Instant::now();

                let (collect_res, pending, was_closed) = {
                    let mut c = core.lock();
                    if c.closed {
                        break;
                    }

                    let res = handle_raw_packet_collect(&mut c, &recv_buf[..n], received_at);

                    let p = std::mem::take(&mut c.pending_sends);
                    let wc = c.closed;
                    (res, p, wc)
                };
                for bytes in pending {
                    let _ = send_datagram(&core, &socket, &bytes).await;
                }
                match collect_res {
                    Ok(outcome) => match deliver_packets(on_packet, outcome.packets) {
                        Ok(()) => {
                            if let Some(post) = outcome.post_receive {
                                let mut c = core.lock();
                                update_post_receive_state(&mut c, post);
                            }
                        }
                        Err(err) => {
                            deliver_receive_error(&core, on_receive_error, err);
                        }
                    },
                    Err(err) => {
                        deliver_receive_error(&core, on_receive_error, err);
                    }
                }
                if was_closed || core.lock().closed {
                    break;
                }
            }
            Some(bytes) = send_rx.recv() => {
                let _ = send_datagram(&core, &socket, &bytes).await;
            }
            _ = ping_interval.tick() => {
                let (maybe_ping, close_err) = {
                    let mut c = core.lock();
                    if c.crypt.crypto_init_complete() && !c.closed {
                        let id = c.packet_counter[PacketType::Ping as usize];
                        match c.build_and_track_packet(
                            PacketType::Ping,
                            vec![],
                            PacketFlags::Unencrypted,
                            false,
                        ) {
                            Ok(bytes) => {
                                let sent_at = Instant::now();
                                c.pings_sent.retain(|&(existing_id, _)| existing_id != id);
                                c.pings_sent.push_back((id, sent_at));
                                if c.pings_sent.len() > MAX_PENDING_PINGS {
                                    c.pings_sent.pop_front();
                                }
                                let sent_ms = c.elapsed_ms(sent_at);
                                c.packet_loss.record_ping_sent(id, sent_ms);
                                (Some(bytes), None)
                            }
                            Err(err) => {
                                c.logger
                                    .error("failed to encrypt ping packet", &[&err.to_string()]);
                                (None, mark_closed(&mut c, Some(err)))
                            }
                        }
                    } else {
                        (None, None)
                    }
                };
                if let Some(bytes) = maybe_ping {
                    let _ = send_datagram(&core, &socket, &bytes).await;
                }
                if let Some(err) = close_err {
                    deliver_close(on_close, err);
                    break;
                }
            }
            _ = resend_interval.tick() => {
                let (pending, close_err, was_closed) = {
                    let mut c = core.lock();
                    if c.closed { break; }
                    let now = Instant::now();
                    let ce = check_resends_collect(&mut c, now);
                    let now_ms = c.elapsed_ms(now);
                    c.packet_loss.flush(now_ms);
                    (std::mem::take(&mut c.pending_sends), ce, c.closed)
                };
                for bytes in pending {
                    let _ = send_datagram(&core, &socket, &bytes).await;
                }
                if let Some(err) = close_err {
                    deliver_close(on_close, err);
                }
                if was_closed {
                    break;
                }
            }
        }
    }

    let close_err = mark_closed(&mut core.lock(), None);
    if let Some(err) = close_err {
        deliver_close(on_close, err);
    }
}
