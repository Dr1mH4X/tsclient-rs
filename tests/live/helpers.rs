//! Shared fixture environment, connection helpers, and polling primitives for
//! the live suites, mirroring `teamspeak-js` `test/seam/helpers/live.ts`.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use tokio::net::UdpSocket;
use tsclient_rs::{
    AbortSignal, Client, ClientOptions, ClientUpdateProperties, DatagramSocket, Error, Event,
    EventName, SocketFactory, Unsubscribe, generate_identity_sync, update_client,
};

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_ATTEMPTS: u32 = 3;
const RETRY_DELAY: Duration = Duration::from_secs(2);

/// Byte offsets in a client datagram: 8-byte MAC, 2-byte packet id, 2-byte
/// client id, 1-byte type whose low nibble is the packet type.
pub const PACKET_ID_OFFSET: usize = 8;
pub const TYPE_BYTE: usize = 12;
pub const VOICE: u8 = 0;
pub const COMMAND: u8 = 2;

/// The server the suites run against. The tests are ignored by default, so a
/// run without it is a setup error rather than a skip.
pub fn voice_addr() -> String {
    std::env::var("TEAMSPEAK_ADDR")
        .expect("TEAMSPEAK_ADDR must name the TeamSpeak server the live suite runs against")
}

pub fn client_options() -> ClientOptions {
    ClientOptions {
        server_password: std::env::var("TEAMSPEAK_SERVER_PASSWORD")
            .ok()
            .filter(|password| !password.is_empty()),
        ..ClientOptions::default()
    }
}

/// Short per-run suffix that keeps nicknames unique across runs (JS `RUN`).
pub fn run_tag() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    format!("{:05x}", millis & 0xf_ffff)
}

pub async fn sleep_ms(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// Poll `condition` until it holds or `timeout` expires, returning whether it held.
pub async fn poll_until(mut condition: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while !condition() {
        if Instant::now() > deadline {
            return false;
        }
        sleep_ms(15).await;
    }
    true
}

/// One connect attempt, aborted through its [`AbortSignal`] after `timeout`
/// (JS `client.connect({ signal: AbortSignal.timeout(ms) })`).
pub async fn connect_once(client: &mut Client, timeout: Duration) -> Result<(), Error> {
    let signal = AbortSignal::new();
    let attempt = client.connect_with_signal(Some(&signal));
    tokio::pin!(attempt);
    tokio::select! {
        result = &mut attempt => result,
        () = tokio::time::sleep(timeout) => {
            signal.abort_with_reason("connect timed out");
            attempt.await
        }
    }
}

pub async fn connect_voice(nickname: &str) -> Client {
    connect_voice_with(nickname, client_options()).await
}

/// Connect with up to three attempts, then wait for the initial view
/// (JS `connectVoice`).
pub async fn connect_voice_with(nickname: &str, options: ClientOptions) -> Client {
    let identity = generate_identity_sync(8).expect("generate identity");
    let mut client = Client::new(identity, voice_addr(), nickname.to_string(), options)
        .expect("valid client options");
    let mut attempt = 1;
    loop {
        match connect_once(&mut client, CONNECT_TIMEOUT).await {
            Ok(()) => break,
            Err(_) if attempt < CONNECT_ATTEMPTS => {
                attempt += 1;
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(err) => panic!("{nickname} could not connect: {err}"),
        }
    }
    tokio::time::timeout(CONNECT_TIMEOUT, client.view().when_ready(None))
        .await
        .expect("initial view in time")
        .expect("initial view");
    client
}

/// Teardown only: a failed disconnect must not mask the assertion that ran
/// before it (JS `disconnect().catch(() => {})`).
pub async fn disconnect_all(clients: &[&Client]) {
    for client in clients {
        let _ = client.disconnect().await;
    }
}

/// Apply `properties` to `target` and give `peer` up to 200 ms to see the
/// change, so the relay acts on the new state.
pub async fn update_and_wait_for_peer(
    target: &Client,
    peer: &Client,
    properties: &ClientUpdateProperties,
) {
    let seen = Arc::new(AtomicBool::new(false));
    let target_id = target.client_id();
    let seen_by_handler = Arc::clone(&seen);
    let subscription = peer.on(
        EventName::ClientUpdated,
        Arc::new(move |event| {
            if let Event::ClientUpdated(updated) = event
                && updated.id == target_id
            {
                seen_by_handler.store(true, Ordering::Release);
            }
        }),
    );
    update_client(target, properties, None)
        .await
        .expect("clientupdate");
    poll_until(|| seen.load(Ordering::Acquire), Duration::from_millis(200)).await;
    subscription.unsubscribe();
}

/// One voice frame as a listener received it.
#[derive(Debug, Clone, Copy)]
pub struct HeardFrame {
    pub client_id: i32,
    pub whisper: bool,
    pub len: usize,
}

/// Records every voice frame a listener receives until dropped.
pub struct VoiceTap {
    frames: Arc<Mutex<Vec<HeardFrame>>>,
    subscription: Unsubscribe,
}

impl VoiceTap {
    pub fn on(listener: &Client) -> Self {
        let frames = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&frames);
        let subscription = listener.on(
            EventName::VoiceData,
            Arc::new(move |event| {
                if let Event::VoiceData(voice) = event {
                    sink.lock().push(HeardFrame {
                        client_id: voice.client_id,
                        whisper: voice.whisper,
                        len: voice.data.len(),
                    });
                }
            }),
        );
        Self {
            frames,
            subscription,
        }
    }

    pub fn count(&self, matches: impl Fn(&HeardFrame) -> bool) -> usize {
        self.frames
            .lock()
            .iter()
            .filter(|frame| matches(frame))
            .count()
    }

    pub fn lengths_from(&self, client_id: i32) -> Vec<usize> {
        self.frames
            .lock()
            .iter()
            .filter(|frame| frame.client_id == client_id)
            .map(|frame| frame.len)
            .collect()
    }
}

impl Drop for VoiceTap {
    fn drop(&mut self) {
        self.subscription.unsubscribe();
    }
}

/// Decides what goes on the wire for one outgoing datagram: `None` drops it.
pub type Rewrite = Arc<dyn Fn(&[u8]) -> Option<Vec<u8>> + Send + Sync>;

struct RewritingSocket {
    inner: UdpSocket,
    rewrite: Rewrite,
}

#[async_trait::async_trait]
impl DatagramSocket for RewritingSocket {
    async fn connect(&self, addr: SocketAddr) -> io::Result<()> {
        self.inner.connect(addr).await
    }

    async fn send(&self, buf: &[u8]) -> io::Result<usize> {
        if let Some(out) = (self.rewrite)(buf) {
            self.inner.send(&out).await?;
        }
        Ok(buf.len())
    }

    async fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.recv(buf).await
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

/// A socket factory whose sockets pass every outgoing datagram through
/// `rewrite` (JS custom `socketFactory`).
pub fn rewriting_socket_factory(rewrite: Rewrite) -> SocketFactory {
    Arc::new(move |family| {
        let bind = if family == 6 { "[::]:0" } else { "0.0.0.0:0" };
        let socket = std::net::UdpSocket::bind(bind)?;
        socket.set_nonblocking(true)?;
        let inner = UdpSocket::from_std(socket)?;
        let socket: Arc<dyn DatagramSocket> = Arc::new(RewritingSocket {
            inner,
            rewrite: Arc::clone(&rewrite),
        });
        Ok(socket)
    })
}

pub fn packet_type(datagram: &[u8]) -> Option<u8> {
    datagram.get(TYPE_BYTE).map(|byte| byte & 0x0f)
}

pub fn packet_id(datagram: &[u8]) -> Option<u16> {
    let bytes = datagram.get(PACKET_ID_OFFSET..PACKET_ID_OFFSET + 2)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
}
