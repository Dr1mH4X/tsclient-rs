//! Complete parity port of `teamspeak-js/src/client/trace.test.ts`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::client::capabilities::unknown_server_capabilities;
use crate::client::trace::{
    AttemptFailedInfo, ClientTrace, ConnectDoneInfo, ConnectPhase, ConnectStartInfo,
    DisconnectDoneInfo, HandshakeDoneInfo, ReconnectScheduledInfo, ReconnectStoppedInfo,
    ResolveDoneInfo, ResolveStartInfo, SessionEndInfo, SessionStartInfo, WelcomeDoneInfo,
};
use crate::client::transport::{DatagramSocket, PacketType, SocketFactory};
use crate::core::command::parse_command;
use crate::core::reconnect::PartialBackoffPolicy;
use crate::core::types::{
    AddrResolver, GroupWhisperScope, GroupWhisperTarget, GroupWhisperType, ResolveSource,
    ResolvedAddr, WhisperTargets,
};

use super::super::*;
use super::harness::{
    FakeSocket, abort_signal_aborted, abort_signal_timeout, complete_crypto_init,
    decrypt_sent_commands, deliver_init_iv, deliver_init_iv_raw, deliver_session,
    drive_fake_handshake, init1_packet, make_fake_client, settle, until,
};

#[derive(Debug, Clone)]
enum RecordedTrace {
    ResolveStart(ResolveStartInfo),
    ResolveDone(ResolveDoneInfo),
    ConnectStart(ConnectStartInfo),
    ConnectDone(ConnectDoneInfo),
    HandshakeDone(HandshakeDoneInfo),
    SessionStart(SessionStartInfo),
    WelcomeDone(WelcomeDoneInfo),
    AttemptFailed(AttemptFailedInfo),
    DisconnectStart,
    DisconnectDone(DisconnectDoneInfo),
    SessionEnd(SessionEndInfo),
    ReconnectScheduled(ReconnectScheduledInfo),
    ReconnectStopped(ReconnectStoppedInfo),
}

impl RecordedTrace {
    fn name(&self) -> &'static str {
        match self {
            Self::ResolveStart(_) => "resolveStart",
            Self::ResolveDone(_) => "resolveDone",
            Self::ConnectStart(_) => "connectStart",
            Self::ConnectDone(_) => "connectDone",
            Self::HandshakeDone(_) => "handshakeDone",
            Self::SessionStart(_) => "sessionStart",
            Self::WelcomeDone(_) => "welcomeDone",
            Self::AttemptFailed(_) => "attemptFailed",
            Self::DisconnectStart => "disconnectStart",
            Self::DisconnectDone(_) => "disconnectDone",
            Self::SessionEnd(_) => "sessionEnd",
            Self::ReconnectScheduled(_) => "reconnectScheduled",
            Self::ReconnectStopped(_) => "reconnectStopped",
        }
    }
}

fn recording_trace() -> (ClientTrace, Arc<Mutex<Vec<RecordedTrace>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut trace = ClientTrace::default();

    let c = Arc::clone(&calls);
    trace.resolve_start = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ResolveStart(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.resolve_done = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ResolveDone(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.connect_start = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ConnectStart(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.connect_done = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ConnectDone(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.handshake_done = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::HandshakeDone(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.session_start = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::SessionStart(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.welcome_done = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::WelcomeDone(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.attempt_failed = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::AttemptFailed(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.disconnect_start = Some(Arc::new(move |_| {
        c.lock().push(RecordedTrace::DisconnectStart);
    }));
    let c = Arc::clone(&calls);
    trace.disconnect_done = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::DisconnectDone(*i));
    }));
    let c = Arc::clone(&calls);
    trace.session_end = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::SessionEnd(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.reconnect_scheduled = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ReconnectScheduled(i.clone()));
    }));
    let c = Arc::clone(&calls);
    trace.reconnect_stopped = Some(Arc::new(move |i| {
        c.lock().push(RecordedTrace::ReconnectStopped(i.clone()));
    }));

    (trace, calls)
}

fn names_of(calls: &Arc<Mutex<Vec<RecordedTrace>>>) -> Vec<&'static str> {
    calls.lock().iter().map(RecordedTrace::name).collect()
}

struct StaticResolver {
    result: Result<Vec<ResolvedAddr>, Error>,
}

#[async_trait::async_trait]
impl AddrResolver for StaticResolver {
    async fn resolve(
        &self,
        _addr: &str,
        _signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        self.result.clone()
    }
}

struct PendingResolver;

#[async_trait::async_trait]
impl AddrResolver for PendingResolver {
    async fn resolve(
        &self,
        _addr: &str,
        _signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        std::future::pending().await
    }
}

fn init1_step_payload(step: u8, len: usize) -> Vec<u8> {
    let mut data = vec![0u8; len];
    data[0] = step;
    data
}

fn init1_puzzle_payload(level: u32) -> Vec<u8> {
    let mut data = init1_step_payload(3, 1 + 64 + 64 + 4 + 100);
    data[64] = 2;
    for b in &mut data[65..129] {
        *b = 0xff;
    }
    data[129..133].copy_from_slice(&level.to_be_bytes());
    data
}

// ---- a successful attempt -----------------------------------------------------

#[tokio::test]
async fn trace_successful_attempt_reports_milestones_in_order_and_fields() {
    let (trace, calls) = recording_trace();
    let (client, sockets) = make_fake_client(ClientOptions {
        trace: Some(trace),
        ..Default::default()
    });
    let resolved = Arc::new(AtomicBool::new(false));
    let connected_events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let ce = Arc::clone(&connected_events);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| ce.lock().push("connected")),
    );

    let c = Arc::clone(&client);
    let res_flag = Arc::clone(&resolved);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await?;
        res_flag.store(true, Ordering::SeqCst);
        Ok::<(), Error>(())
    });

    drive_fake_handshake(
        &client,
        &sockets,
        0,
        "initserver aclid=7 virtualserver_version=3.13.7",
    )
    .await;
    connecting.await.expect("join").expect("connect ok");

    assert_eq!(
        names_of(&calls),
        vec![
            "resolveStart",
            "resolveDone",
            "connectStart",
            "connectDone",
            "handshakeDone",
            "sessionStart",
        ]
    );

    let socket = Arc::clone(&sockets.lock()[0]);
    deliver_session(&client, &socket, "channellistfinished");
    until(|| names_of(&calls).contains(&"welcomeDone")).await;
    assert_eq!(names_of(&calls).last().copied(), Some("welcomeDone"));

    let snapshot = calls.lock().clone();
    match &snapshot[0] {
        RecordedTrace::ResolveStart(i) => {
            assert_eq!(i.addr, "127.0.0.1:9987");
            assert_eq!(i.attempt, 1);
            assert!(!i.reconnect);
        }
        other => panic!("expected ResolveStart, got {other:?}"),
    }
    match &snapshot[1] {
        RecordedTrace::ResolveDone(i) => {
            assert_eq!(i.addr, "127.0.0.1:9987");
            assert_eq!(i.target, "127.0.0.1:9987");
            assert_eq!(i.attempt, 1);
            assert!(!i.reconnect);
            assert!(i.duration_ms >= 0.0);
        }
        other => panic!("expected ResolveDone, got {other:?}"),
    }
    match &snapshot[2] {
        RecordedTrace::ConnectStart(i) => assert_eq!(i.target, "127.0.0.1:9987"),
        other => panic!("expected ConnectStart, got {other:?}"),
    }
    match &snapshot[4] {
        RecordedTrace::HandshakeDone(i) => {
            assert!(i.duration_ms >= 0.0);
            assert_eq!(i.puzzle_level, 0);
            assert_eq!(i.puzzle_duration_ms, 0.0);
            assert_eq!(i.resends, 0);
        }
        other => panic!("expected HandshakeDone, got {other:?}"),
    }
    match &snapshot[5] {
        RecordedTrace::SessionStart(i) => {
            assert_eq!(i.client_id, 7);
            assert!(i.duration_ms >= 0.0);
        }
        other => panic!("expected SessionStart, got {other:?}"),
    }
    match &snapshot[6] {
        RecordedTrace::WelcomeDone(i) => assert!(i.duration_ms >= 0.0),
        other => panic!("expected WelcomeDone, got {other:?}"),
    }

    until(|| !connected_events.lock().is_empty()).await;
    assert_eq!(*connected_events.lock(), vec!["connected"]);
    assert!(resolved.load(Ordering::SeqCst));

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn trace_session_start_precedes_connect_resolve_and_connected_and_reads_client() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let client_slot: Arc<Mutex<Option<Arc<Client>>>> = Arc::new(Mutex::new(None));
    let seen_status = Arc::new(Mutex::new(None));
    let seen_id = Arc::new(Mutex::new(None));

    let mut trace = ClientTrace::default();
    let o = Arc::clone(&order);
    let slot = Arc::clone(&client_slot);
    let st = Arc::clone(&seen_status);
    let id = Arc::clone(&seen_id);
    trace.session_start = Some(Arc::new(move |info| {
        o.lock().push("sessionStart");
        let c = slot.lock().clone().expect("client set");
        *st.lock() = Some(c.status());
        *id.lock() = Some(info.client_id);
        assert_eq!(c.client_id(), info.client_id);
    }));

    let (client, sockets) = make_fake_client(ClientOptions {
        trace: Some(trace),
        ..Default::default()
    });
    *client_slot.lock() = Some(Arc::clone(&client));
    let o_ev = Arc::clone(&order);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| o_ev.lock().push("connected")),
    );

    let c = Arc::clone(&client);
    let o_res = Arc::clone(&order);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await?;
        o_res.lock().push("resolved");
        Ok::<(), Error>(())
    });
    drive_fake_handshake(
        &client,
        &sockets,
        0,
        "initserver aclid=7 virtualserver_version=3.13.7",
    )
    .await;
    connecting.await.expect("join").expect("connect ok");
    until(|| order.lock().contains(&"connected")).await;

    let log = order.lock().clone();
    assert_eq!(log[0], "sessionStart");
    let start_pos = log
        .iter()
        .position(|&s| s == "sessionStart")
        .expect("start");
    let resolved_pos = log.iter().position(|&s| s == "resolved").expect("resolved");
    let conn_pos = log
        .iter()
        .position(|&s| s == "connected")
        .expect("connected");
    assert!(start_pos < resolved_pos);
    assert!(start_pos < conn_pos);
    assert_eq!(*seen_status.lock(), Some(ClientStatus::Connected));
    assert_eq!(*seen_id.lock(), Some(7));
    assert_eq!(client.client_id(), 7);

    *client_slot.lock() = None;
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn trace_reports_resolver_source_and_fallback_with_error() {
    // 1. Sourced SRV result
    let (trace1, calls1) = recording_trace();
    let (client1, _) = make_fake_client(ClientOptions {
        trace: Some(trace1),
        resolver: Some(Box::new(StaticResolver {
            result: Ok(vec![ResolvedAddr {
                addr: "127.0.0.1:1234".into(),
                source: Some(ResolveSource::SRV.as_str().to_string()),
                expiry: None,
            }]),
        })),
        ..Default::default()
    });
    let c1 = Arc::clone(&client1);
    let t1 = tokio::spawn(async move {
        c1.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| names_of(&calls1).contains(&"connectStart")).await;
    let done1 = calls1
        .lock()
        .iter()
        .find_map(|r| match r {
            RecordedTrace::ResolveDone(i) => Some(i.clone()),
            _ => None,
        })
        .expect("resolveDone");
    assert_eq!(done1.target, "127.0.0.1:1234");
    assert_eq!(done1.source, "SRV");
    assert!(done1.error.is_none());
    client1.disconnect().await.expect("disconnect");
    let _ = t1.await;

    // 2. Resolver error falls back to address with empty source and error populated
    let (trace2, calls2) = recording_trace();
    let (client2, _) = make_fake_client(ClientOptions {
        trace: Some(trace2),
        resolver: Some(Box::new(StaticResolver {
            result: Err(Error::Teamspeak("no such name".into())),
        })),
        ..Default::default()
    });
    let c2 = Arc::clone(&client2);
    let t2 = tokio::spawn(async move {
        c2.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| names_of(&calls2).contains(&"connectStart")).await;
    let done2 = calls2
        .lock()
        .iter()
        .find_map(|r| match r {
            RecordedTrace::ResolveDone(i) => Some(i.clone()),
            _ => None,
        })
        .expect("resolveDone");
    assert_eq!(done2.target, "127.0.0.1:9987");
    assert_eq!(done2.source, "");
    assert!(
        done2
            .error
            .as_ref()
            .is_some_and(|e| e.to_string().contains("no such name"))
    );
    client2.disconnect().await.expect("disconnect");
    let _ = t2.await;
}

#[tokio::test]
async fn trace_welcome_done_fires_at_most_once_and_never_before_session_start() {
    let (trace, calls) = recording_trace();
    let (client, sockets) = make_fake_client(ClientOptions {
        trace: Some(trace),
        ..Default::default()
    });
    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
    let socket = Arc::clone(&sockets.lock()[0]);
    let omega = client.inner.lock().identity.public_key().to_string();
    deliver_init_iv(&client, &socket, &omega).await;
    deliver_session(&client, &socket, "channellistfinished");
    settle().await;
    assert!(!names_of(&calls).contains(&"welcomeDone"));

    deliver_session(
        &client,
        &socket,
        "initserver aclid=7 virtualserver_version=3.13.7",
    );
    connecting.await.expect("join").expect("connect ok");
    deliver_session(&client, &socket, "channellistfinished");
    deliver_session(&client, &socket, "channellistfinished");
    until(|| names_of(&calls).contains(&"welcomeDone")).await;
    settle().await;
    assert_eq!(
        names_of(&calls)
            .into_iter()
            .filter(|&n| n == "welcomeDone")
            .count(),
        1
    );

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- a failed attempt ---------------------------------------------------------

fn assert_failed_in(
    calls: &Arc<Mutex<Vec<RecordedTrace>>>,
    phase: ConnectPhase,
    check: impl FnOnce(&Error),
) {
    let snapshot = calls.lock().clone();
    assert!(
        !snapshot.iter().any(|c| c.name() == "sessionStart"),
        "sessionStart must not fire on failed attempt"
    );
    let failed: Vec<&AttemptFailedInfo> = snapshot
        .iter()
        .filter_map(|c| match c {
            RecordedTrace::AttemptFailed(i) => Some(i),
            _ => None,
        })
        .collect();
    assert_eq!(failed.len(), 1, "expected exactly 1 attemptFailed");
    assert_eq!(failed[0].phase, phase);
    assert_eq!(failed[0].attempt, 1);
    assert!(!failed[0].reconnect);
    assert!(failed[0].duration_ms >= 0.0);
    check(&failed[0].error);
    assert_eq!(
        snapshot.last().map(RecordedTrace::name),
        Some("attemptFailed")
    );
}

#[tokio::test]
async fn trace_failed_attempt_in_open_phase_cases() {
    // 1. Invalid resolved address
    {
        let (trace, calls) = recording_trace();
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(StaticResolver {
                result: Ok(vec![ResolvedAddr {
                    addr: "127.0.0.1:99999".into(),
                    source: Some(ResolveSource::Direct.as_str().to_string()),
                    expiry: None,
                }]),
            })),
            ..Default::default()
        });
        let err = client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect_err("invalid port");
        assert!(matches!(err, Error::InvalidAddress(_)));
        assert_failed_in(&calls, ConnectPhase::Open, |e| {
            assert!(matches!(e, Error::InvalidAddress(_)));
        });
    }

    // 2. Caller signal aborts lookup
    {
        let (trace, calls) = recording_trace();
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(PendingResolver)),
            ..Default::default()
        });
        let controller = AbortSignal::new();
        let sig_c = controller.clone();
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| names_of(&calls).contains(&"resolveStart")).await;
        controller.abort_with_reason("gave up");
        let err = task.await.expect("join").expect_err("abort expected");
        assert_eq!(err.to_string(), "gave up");
        assert_failed_in(&calls, ConnectPhase::Open, |e| {
            assert_eq!(e.to_string(), "gave up");
        });
        assert!(!names_of(&calls).contains(&"resolveDone"));
    }

    // 3. Caller signal aborts while socket is opening
    {
        let (trace, calls) = recording_trace();
        let slow = FakeSocket::slow();
        let slow_c = Arc::clone(&slow);
        let factory: SocketFactory =
            Arc::new(move |_| Ok(Arc::clone(&slow_c) as Arc<dyn DatagramSocket>));
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            socket_factory: Some(factory),
            ..Default::default()
        });
        let controller = AbortSignal::new();
        let sig_c = controller.clone();
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| names_of(&calls).contains(&"connectStart")).await;
        controller.abort_with_reason("gave up");
        let err = task.await.expect("join").expect_err("abort expected");
        assert_eq!(err.to_string(), "gave up");
        assert_failed_in(&calls, ConnectPhase::Open, |e| {
            assert_eq!(e.to_string(), "gave up");
        });
    }

    // 4. Socket connect errors
    {
        let (trace, calls) = recording_trace();
        let factory: SocketFactory =
            Arc::new(|_| Ok(FakeSocket::failing("socket boom") as Arc<dyn DatagramSocket>));
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            socket_factory: Some(factory),
            ..Default::default()
        });
        let err = client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect_err("socket error");
        assert!(err.to_string().contains("socket boom"));
        assert_failed_in(&calls, ConnectPhase::Open, |e| {
            assert!(e.to_string().contains("socket boom"));
        });
    }

    // 5. disconnect() during lookup
    {
        let (trace, calls) = recording_trace();
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(PendingResolver)),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| names_of(&calls).contains(&"resolveStart")).await;
        client.disconnect().await.expect("disconnect");
        assert!(matches!(
            task.await.expect("join"),
            Err(Error::NotConnected(_))
        ));
        assert_failed_in(&calls, ConnectPhase::Open, |e| {
            assert!(matches!(e, Error::NotConnected(_)));
        });
    }
}

#[tokio::test]
async fn trace_failed_attempt_in_handshake_and_join_phases_and_deduplication() {
    // 1. Handshake: socket closes before shared secret
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        sockets.lock()[0].close_with_error();
        assert!(task.await.expect("join").is_err());
        assert_failed_in(&calls, ConnectPhase::Handshake, |_| {});
    }

    // 2. Handshake: HandshakeError from invalid omega
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        deliver_init_iv_raw(&client, &sockets.lock()[0].clone(), "bm90IGEga2V5");
        assert!(matches!(
            task.await.expect("join"),
            Err(Error::Handshake(_))
        ));
        assert_failed_in(&calls, ConnectPhase::Handshake, |e| {
            assert!(matches!(e, Error::Handshake(_)));
        });
        assert!(!names_of(&calls).contains(&"handshakeDone"));
    }

    // 3. Handshake: ConnectionTimeout (idle timeout)
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));
        assert!(matches!(
            task.await.expect("join"),
            Err(Error::ConnectionTimeout)
        ));
        assert_failed_in(&calls, ConnectPhase::Handshake, |e| {
            assert!(matches!(e, Error::ConnectionTimeout));
        });
    }

    // 4. Handshake: disconnect() ends it
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        client.disconnect().await.expect("disconnect");
        assert!(matches!(
            task.await.expect("join"),
            Err(Error::NotConnected(_))
        ));
        assert_failed_in(&calls, ConnectPhase::Handshake, |e| {
            assert!(matches!(e, Error::NotConnected(_)));
        });
    }

    // 5. Join: server refuses with error id=520 before initserver
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        let omega = client.inner.lock().identity.public_key().to_string();
        deliver_init_iv(&client, &socket, &omega).await;
        deliver_session(&client, &socket, "error id=520 msg=wrong\\spassword");
        let err = task.await.expect("join").expect_err("520 expected");
        assert_eq!(err.server_error_code(), Some(520));
        assert_failed_in(&calls, ConnectPhase::Join, |e| {
            assert_eq!(e.server_error_code(), Some(520));
        });
        assert!(names_of(&calls).contains(&"handshakeDone"));
    }

    // 6. Exactly one attemptFailed even when failure is reported twice + socket close + disconnect
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        let omega = client.inner.lock().identity.public_key().to_string();
        deliver_init_iv(&client, &socket, &omega).await;
        deliver_session(&client, &socket, "error id=520 msg=a");
        deliver_session(&client, &socket, "error id=521 msg=b");
        socket.close_with_error();
        let err = task.await.expect("join").expect_err("520 expected");
        assert_eq!(err.server_error_code(), Some(520));
        let _ = client.disconnect().await;
        settle().await;
        assert_eq!(
            names_of(&calls)
                .into_iter()
                .filter(|&n| n == "attemptFailed")
                .count(),
            1
        );
    }
}

// ---- waiting_for descriptions on caller signal abort --------------------------

#[tokio::test]
async fn trace_waiting_for_names_every_open_handshake_and_join_stage() {
    // 1. Address resolution
    {
        let (trace, calls) = recording_trace();
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(PendingResolver)),
            ..Default::default()
        });
        let sig = AbortSignal::new();
        let sig_c = sig.clone();
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| names_of(&calls).contains(&"resolveStart")).await;
        sig.abort_with_reason("gave up");
        assert_eq!(
            task.await.expect("join").expect_err("abort").to_string(),
            "gave up"
        );
        let failed = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .expect("attemptFailed");
        assert_eq!(failed.phase, ConnectPhase::Open);
        assert_eq!(failed.waiting_for, "the server address to resolve");
    }

    // 2. Socket opening
    {
        let (trace, calls) = recording_trace();
        let slow = FakeSocket::slow();
        let slow_c = Arc::clone(&slow);
        let factory: SocketFactory =
            Arc::new(move |_| Ok(Arc::clone(&slow_c) as Arc<dyn DatagramSocket>));
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            socket_factory: Some(factory),
            ..Default::default()
        });
        let sig = AbortSignal::new();
        let sig_c = sig.clone();
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| names_of(&calls).contains(&"connectStart")).await;
        sig.abort_with_reason("gave up");
        assert_eq!(
            task.await.expect("join").expect_err("abort").to_string(),
            "gave up"
        );
        let failed = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .expect("attemptFailed");
        assert_eq!(failed.phase, ConnectPhase::Open);
        assert_eq!(failed.waiting_for, "the connection to open");
    }

    // 3..8. Handshake and Join stages
    for (stage_id, expected_phase, expected_waiting) in [
        (
            0,
            ConnectPhase::Handshake,
            "the server's first answer to init1",
        ),
        (
            1,
            ConnectPhase::Handshake,
            "the server's init1 step after step 0",
        ),
        (2, ConnectPhase::Handshake, "the RSA puzzle to be solved"),
        (
            3,
            ConnectPhase::Handshake,
            "the server's answer to the RSA puzzle",
        ),
        (4, ConnectPhase::Join, "the server's answer to clientek"),
        (5, ConnectPhase::Join, "the server's answer to clientinit"),
    ] {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let sig = AbortSignal::new();
        let sig_c = sig.clone();
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        until(|| !socket.sent_snapshot().is_empty()).await;

        match stage_id {
            0 => {}
            1 => {
                socket.deliver(init1_packet(&init1_step_payload(0, 21)));
                until(|| {
                    client
                        .inner
                        .lock()
                        .attempt_trace
                        .as_ref()
                        .is_some_and(|t| t.init1_step == 0)
                })
                .await;
            }
            2 => {
                socket.deliver(init1_packet(&init1_puzzle_payload(2_000_000)));
                until(|| {
                    client.inner.lock().attempt_trace.as_ref().is_some_and(|t| {
                        t.stage == crate::client::trace::HandshakeStage::PuzzleSolving
                    })
                })
                .await;
            }
            3 => {
                socket.deliver(init1_packet(&init1_puzzle_payload(1)));
                until(|| {
                    client.inner.lock().attempt_trace.as_ref().is_some_and(|t| {
                        t.stage == crate::client::trace::HandshakeStage::PuzzleAnswered
                    })
                })
                .await;
            }
            4 => {
                client.handler.lock().send_packet(
                    PacketType::Command,
                    b"clientek ek=AAAA proof=AAAA".to_vec(),
                    0,
                );
                let hook = {
                    let mut inner = client.inner.lock();
                    complete_crypto_init(&mut inner.crypt);
                    inner.mark_handshake_done("", 0)
                };
                if let Some(h) = hook {
                    h();
                }
            }
            5 => {
                let hook = {
                    let mut inner = client.inner.lock();
                    complete_crypto_init(&mut inner.crypt);
                    inner.mark_handshake_done("", 0)
                };
                if let Some(h) = hook {
                    h();
                }
            }
            _ => unreachable!(),
        }

        sig.abort_with_reason("caller went away");
        let err = task.await.expect("join").expect_err("abort expected");
        assert_eq!(err.to_string(), "caller went away");
        let failed: Vec<AttemptFailedInfo> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1, "stage {stage_id}");
        assert_eq!(failed[0].phase, expected_phase, "stage {stage_id}");
        assert_eq!(failed[0].waiting_for, expected_waiting, "stage {stage_id}");
        assert_eq!(failed[0].error.to_string(), "caller went away");
    }
}

// ---- reconnecting trace hooks -------------------------------------------------

#[tokio::test]
async fn trace_reconnecting_numbers_attempts_and_reports_failed_retry() {
    // 1. Successful reconnect
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(20),
                    max_delay_ms: Some(20),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(0),
                }),
                should_retry: None,
            }),
            ..Default::default()
        });

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("first connect");

        sockets.lock()[0].close_with_error();
        until(|| sockets.lock().len() == 2).await;
        let sched = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::ReconnectScheduled(i) => Some(i.clone()),
                _ => None,
            })
            .expect("reconnectScheduled");
        assert_eq!(sched.attempt, 1);
        assert_eq!(sched.delay_ms, 20);

        drive_fake_handshake(
            &client,
            &sockets,
            1,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        until(|| client.status() == ClientStatus::Connected && client.session() == 2).await;

        let starts: Vec<(u32, bool)> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::ResolveStart(i) => Some((i.attempt, i.reconnect)),
                _ => None,
            })
            .collect();
        assert_eq!(starts, vec![(1, false), (1, true)]);
        assert_eq!(
            names_of(&calls)
                .into_iter()
                .filter(|&n| n == "sessionStart")
                .count(),
            2
        );

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 2. Failed reconnect attempt reports attemptFailed(attempt=1, reconnect=true, Handshake) then schedules attempt 2
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(20),
                    max_delay_ms: Some(20),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(0),
                }),
                should_retry: None,
            }),
            ..Default::default()
        });

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("first connect");

        sockets.lock()[0].close_with_error();
        until(|| sockets.lock().len() == 2 && client.handler.lock().is_open()).await;
        sockets.lock()[1].close_with_error();
        until(|| sockets.lock().len() == 3).await;

        let failed: Vec<AttemptFailedInfo> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].attempt, 1);
        assert!(failed[0].reconnect);
        assert_eq!(failed[0].phase, ConnectPhase::Handshake);

        let scheduled: Vec<u32> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::ReconnectScheduled(i) => Some(i.attempt),
                _ => None,
            })
            .collect();
        assert_eq!(scheduled, vec![1, 2]);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

// ---- panicking hooks & disconnect() from hooks --------------------------------

#[tokio::test]
async fn trace_panicking_hooks_do_not_break_connection_or_error_type() {
    // 1. Panics in resolveStart, handshakeDone, sessionStart do not stop connect() or Connected event.
    {
        let trace = ClientTrace {
            resolve_start: Some(Arc::new(|_| panic!("hook boom"))),
            handshake_done: Some(Arc::new(|_| panic!("hook boom"))),
            session_start: Some(Arc::new(|_| panic!("hook boom"))),
            ..Default::default()
        };
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let connected = Arc::new(AtomicUsize::new(0));
        let cc = Arc::clone(&connected);
        let _ = client.on(
            EventName::Connected,
            Arc::new(move |_| {
                cc.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");
        until(|| connected.load(Ordering::SeqCst) == 1).await;
        assert_eq!(client.status(), ClientStatus::Connected);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 2. Panicking attemptFailed does not turn InvalidAddressError into another error.
    {
        let trace = ClientTrace {
            attempt_failed: Some(Arc::new(|_| panic!("hook boom"))),
            ..Default::default()
        };
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(StaticResolver {
                result: Ok(vec![ResolvedAddr {
                    addr: "127.0.0.1:99999".into(),
                    source: Some(ResolveSource::Direct.as_str().to_string()),
                    expiry: None,
                }]),
            })),
            ..Default::default()
        });
        let err = client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect_err("invalid address");
        assert!(matches!(err, Error::InvalidAddress(_)));
    }
}

#[tokio::test]
async fn trace_disconnect_from_hooks_is_safe() {
    type LeavingSlot = Arc<Mutex<Option<tokio::task::JoinHandle<Result<(), Error>>>>>;

    // 1. From sessionStart: attempt stays a success, client ends disconnected, both events fire.
    {
        let calls = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let client_slot: Arc<Mutex<Option<Arc<Client>>>> = Arc::new(Mutex::new(None));
        let leaving_slot: LeavingSlot = Arc::new(Mutex::new(None));

        let mut trace = ClientTrace::default();
        let c1 = Arc::clone(&calls);
        let slot1 = Arc::clone(&client_slot);
        let leave1 = Arc::clone(&leaving_slot);
        trace.session_start = Some(Arc::new(move |_| {
            c1.lock().push("sessionStart");
            let c = slot1.lock().clone().expect("client");
            *leave1.lock() = Some(tokio::spawn(async move {
                c.disconnect_with_options(DisconnectOptions {
                    reason_message: None,
                    signal: Some(abort_signal_timeout(5)),
                })
                .await
            }));
        }));
        let c2 = Arc::clone(&calls);
        trace.attempt_failed = Some(Arc::new(move |_| c2.lock().push("attemptFailed")));

        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        *client_slot.lock() = Some(Arc::clone(&client));

        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let e1 = Arc::clone(&events);
        let _ = client.on(
            EventName::Connected,
            Arc::new(move |_| e1.lock().push("connected")),
        );
        let e2 = Arc::clone(&events);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| e2.lock().push("disconnected")),
        );

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");
        let leave_handle = leaving_slot.lock().take().expect("leaving spawned");
        leave_handle.await.expect("join").expect("disconnect ok");
        settle().await;

        assert_eq!(*calls.lock(), vec!["sessionStart"]);
        assert_eq!(*events.lock(), vec!["connected", "disconnected"]);
        assert_eq!(client.status(), ClientStatus::Disconnected);
        *client_slot.lock() = None;
    }

    // 2. From handshakeDone: attempt fails once, in Join.
    {
        let calls = Arc::new(Mutex::new(
            Vec::<(&'static str, Option<ConnectPhase>)>::new(),
        ));
        let client_slot: Arc<Mutex<Option<Arc<Client>>>> = Arc::new(Mutex::new(None));
        let leaving_slot: LeavingSlot = Arc::new(Mutex::new(None));

        let mut trace = ClientTrace::default();
        let slot1 = Arc::clone(&client_slot);
        let leave1 = Arc::clone(&leaving_slot);
        trace.handshake_done = Some(Arc::new(move |_| {
            let c = slot1.lock().clone().expect("client");
            *leave1.lock() = Some(tokio::spawn(async move {
                c.disconnect_with_options(DisconnectOptions {
                    reason_message: None,
                    signal: Some(abort_signal_timeout(5)),
                })
                .await
            }));
        }));
        let c1 = Arc::clone(&calls);
        trace.session_start = Some(Arc::new(move |_| c1.lock().push(("sessionStart", None))));
        let c2 = Arc::clone(&calls);
        trace.attempt_failed = Some(Arc::new(move |i| {
            c2.lock().push(("attemptFailed", Some(i.phase)));
        }));

        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        *client_slot.lock() = Some(Arc::clone(&client));

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let omega = client.inner.lock().identity.public_key().to_string();
        let socket = Arc::clone(&sockets.lock()[0]);
        deliver_init_iv(&client, &socket, &omega).await;

        assert!(matches!(
            connecting.await.expect("join"),
            Err(Error::NotConnected(_))
        ));
        let leave_handle = leaving_slot.lock().take().expect("leaving spawned");
        leave_handle.await.expect("join").expect("disconnect ok");

        assert_eq!(
            *calls.lock(),
            vec![("attemptFailed", Some(ConnectPhase::Join))]
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
        *client_slot.lock() = None;
    }

    // 3. From resolveStart: attempt fails once, in Open.
    {
        let calls = Arc::new(Mutex::new(
            Vec::<(&'static str, Option<ConnectPhase>)>::new(),
        ));
        let client_slot: Arc<Mutex<Option<Arc<Client>>>> = Arc::new(Mutex::new(None));
        let leaving_slot: LeavingSlot = Arc::new(Mutex::new(None));

        let mut trace = ClientTrace::default();
        let slot1 = Arc::clone(&client_slot);
        let leave1 = Arc::clone(&leaving_slot);
        trace.resolve_start = Some(Arc::new(move |_| {
            let c = slot1.lock().clone().expect("client");
            *leave1.lock() = Some(tokio::spawn(async move {
                c.disconnect_with_options(DisconnectOptions {
                    reason_message: None,
                    signal: Some(abort_signal_timeout(5)),
                })
                .await
            }));
        }));
        let c1 = Arc::clone(&calls);
        trace.resolve_done = Some(Arc::new(move |_| c1.lock().push(("resolveDone", None))));
        let c2 = Arc::clone(&calls);
        trace.attempt_failed = Some(Arc::new(move |i| {
            c2.lock().push(("attemptFailed", Some(i.phase)));
        }));

        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(PendingResolver)),
            ..Default::default()
        });
        *client_slot.lock() = Some(Arc::clone(&client));

        let err = client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect_err("not connected expected");
        assert!(matches!(err, Error::NotConnected(_)));
        let leave_handle = leaving_slot.lock().take().expect("leaving spawned");
        leave_handle.await.expect("join").expect("disconnect ok");

        assert_eq!(
            *calls.lock(),
            vec![("attemptFailed", Some(ConnectPhase::Open))]
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
        *client_slot.lock() = None;
    }

    // 4. From attemptFailed: emits disconnected once and ends disconnected.
    {
        let client_slot: Arc<Mutex<Option<Arc<Client>>>> = Arc::new(Mutex::new(None));
        let leaving_slot: LeavingSlot = Arc::new(Mutex::new(None));

        let mut trace = ClientTrace::default();
        let slot1 = Arc::clone(&client_slot);
        let leave1 = Arc::clone(&leaving_slot);
        trace.attempt_failed = Some(Arc::new(move |_| {
            let c = slot1.lock().clone().expect("client");
            *leave1.lock() = Some(tokio::spawn(async move {
                c.disconnect_with_options(DisconnectOptions {
                    reason_message: None,
                    signal: Some(abort_signal_timeout(5)),
                })
                .await
            }));
        }));

        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            resolver: Some(Box::new(StaticResolver {
                result: Ok(vec![ResolvedAddr {
                    addr: "127.0.0.1:99999".into(),
                    source: Some(ResolveSource::Direct.as_str().to_string()),
                    expiry: None,
                }]),
            })),
            ..Default::default()
        });
        *client_slot.lock() = Some(Arc::clone(&client));

        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let e = Arc::clone(&events);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| e.lock().push("disconnected")),
        );

        let err = client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect_err("invalid address expected");
        assert!(matches!(err, Error::InvalidAddress(_)));
        let leave_handle = leaving_slot.lock().take().expect("leaving spawned");
        leave_handle.await.expect("join").expect("disconnect ok");
        until(|| !events.lock().is_empty()).await;
        assert_eq!(*events.lock(), vec!["disconnected"]);
        assert_eq!(client.status(), ClientStatus::Disconnected);
        *client_slot.lock() = None;
    }
}

// ---- what each milestone knows ------------------------------------------------

#[tokio::test]
async fn trace_milestones_report_candidates_local_addr_puzzle_resends_redaction_and_welcome() {
    // 1. Candidates, bound local_addr, and target on failure.
    {
        let (trace, calls) = recording_trace();
        let bound_addr: std::net::SocketAddr = "127.0.0.1:50123".parse().expect("addr");
        let factory: SocketFactory = Arc::new(move |_| {
            Ok(FakeSocket::with_local_addr(bound_addr) as Arc<dyn DatagramSocket>)
        });
        let candidates = vec![
            ResolvedAddr {
                addr: "127.0.0.1:1111".into(),
                source: Some(ResolveSource::SRV.as_str().to_string()),
                expiry: None,
            },
            ResolvedAddr {
                addr: "127.0.0.1:2222".into(),
                source: Some(ResolveSource::Direct.as_str().to_string()),
                expiry: None,
            },
        ];
        let (client, _) = make_fake_client(ClientOptions {
            trace: Some(trace),
            socket_factory: Some(factory),
            resolver: Some(Box::new(StaticResolver {
                result: Ok(candidates.clone()),
            })),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| client.handler.lock().is_open()).await;

        let resolve_done = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::ResolveDone(i) => Some(i.clone()),
                _ => None,
            })
            .expect("resolveDone");
        assert_eq!(resolve_done.candidates, candidates);
        assert_eq!(resolve_done.target, "127.0.0.1:1111");

        let connect_done = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::ConnectDone(i) => Some(i.clone()),
                _ => None,
            })
            .expect("connectDone");
        assert_eq!(connect_done.target, "127.0.0.1:1111");
        assert_eq!(connect_done.local_addr, "127.0.0.1:50123");

        client.disconnect().await.expect("disconnect");
        assert!(matches!(
            connecting.await.expect("join"),
            Err(Error::NotConnected(_))
        ));
        let failed = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .expect("attemptFailed");
        assert_eq!(failed.target, "127.0.0.1:1111");
    }

    // 2. Empty target when lookup aborted; empty local_addr when socket has no local_addr.
    {
        let (trace1, calls1) = recording_trace();
        let (client1, _) = make_fake_client(ClientOptions {
            trace: Some(trace1),
            resolver: Some(Box::new(PendingResolver)),
            ..Default::default()
        });
        let c1 = Arc::clone(&client1);
        let t1 = tokio::spawn(async move {
            c1.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| names_of(&calls1).contains(&"resolveStart")).await;
        client1.disconnect().await.expect("disconnect");
        assert!(matches!(
            t1.await.expect("join"),
            Err(Error::NotConnected(_))
        ));
        let failed = calls1
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::AttemptFailed(i) => Some(i.clone()),
                _ => None,
            })
            .expect("attemptFailed");
        assert_eq!(failed.target, "");

        let (trace2, calls2) = recording_trace();
        let (client2, _) = make_fake_client(ClientOptions {
            trace: Some(trace2),
            ..Default::default()
        });
        let c2 = Arc::clone(&client2);
        let t2 = tokio::spawn(async move {
            c2.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| client2.handler.lock().is_open()).await;
        let connect_done = calls2
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::ConnectDone(i) => Some(i.clone()),
                _ => None,
            })
            .expect("connectDone");
        assert_eq!(connect_done.local_addr, "");
        client2.disconnect().await.expect("disconnect");
        let _ = t2.await;
    }

    // 3. Puzzle level, puzzle duration, resends >= 1, server_public_key at handshakeDone.
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        socket.deliver(init1_packet(&init1_puzzle_payload(3)));
        until(|| crate::client::handshake::puzzle_of(&client.inner.lock().crypt).level == 3).await;
        // Wait past the 500ms resend base interval so at least one Init1 resend occurs.
        tokio::time::sleep(Duration::from_millis(650)).await;
        let omega = client.inner.lock().identity.public_key().to_string();
        deliver_init_iv(&client, &socket, &omega).await;
        deliver_session(
            &client,
            &socket,
            "initserver aclid=7 virtualserver_version=3.13.7",
        );
        connecting.await.expect("join").expect("connect ok");

        let hd = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::HandshakeDone(i) => Some(i.clone()),
                _ => None,
            })
            .expect("handshakeDone");
        assert_eq!(hd.puzzle_level, 3);
        assert!(hd.puzzle_duration_ms >= 0.0);
        assert!(hd.resends >= 1, "expected >= 1 resend, got {}", hd.resends);
        assert_eq!(hd.server_public_key, omega);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 4. Accepted nickname, talk_power, redacted init_server, capability fields, and welcomeDone counts.
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 acn=Bot\\s2 client_talk_power=75 virtualserver_name=My\\sServer \
             virtualserver_version=3.13.7 virtualserver_id=4 \
             virtualserver_unique_identifier=abc= virtualserver_hostmessage=Hello \
             virtualserver_hostmessage_mode=2 \
             client_server_password=hunter2 client_default_channel_password=hunter3 \
             client_default_token=tok client_key_offset=99",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");

        let ss = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::SessionStart(i) => Some(i.clone()),
                _ => None,
            })
            .expect("sessionStart");
        assert_eq!(ss.nickname, "Bot 2");
        assert_eq!(ss.talk_power, 75);
        assert_eq!(
            ss.init_server.get("virtualserver_name").map(String::as_str),
            Some("My Server")
        );
        assert_eq!(ss.init_server.get("aclid").map(String::as_str), Some("7"));
        for secret in [
            "client_server_password",
            "client_default_channel_password",
            "client_default_token",
            "client_key_offset",
        ] {
            assert!(!ss.init_server.contains_key(secret));
        }
        assert!(!format!("{:?}", *calls.lock()).contains("hunter"));

        let caps = client.server_capabilities();
        assert_eq!(caps.server_id, 4);
        assert_eq!(caps.server_uid, "abc=");
        assert_eq!(caps.host_message, "Hello");
        assert_eq!(caps.host_message_mode, 2);

        let unknown = unknown_server_capabilities();
        assert_eq!(unknown.server_id, 0);
        assert_eq!(unknown.server_uid, "");
        assert_eq!(unknown.host_message, "");
        assert_eq!(unknown.host_message_mode, 0);

        let socket = Arc::clone(&sockets.lock()[0]);
        deliver_session(
            &client,
            &socket,
            "channellist cid=1 channel_name=A|cid=2 channel_name=B|cid=5 channel_name=C",
        );
        deliver_session(
            &client,
            &socket,
            "notifycliententerview clid=7 ctid=5 client_nickname=Bot client_unique_identifier=x",
        );
        deliver_session(
            &client,
            &socket,
            "notifycliententerview clid=9 ctid=2 client_nickname=Other client_unique_identifier=y",
        );
        deliver_session(&client, &socket, "channellistfinished");
        until(|| names_of(&calls).contains(&"welcomeDone")).await;

        let wd = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::WelcomeDone(i) => Some(i.clone()),
                _ => None,
            })
            .expect("welcomeDone");
        assert_eq!(wd.channel_id, 5);
        assert_eq!(wd.channels, 3);
        assert_eq!(wd.clients, 2);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

// ---- the end of a session -----------------------------------------------------

#[tokio::test]
async fn trace_session_end_goodbye_ack_drop_and_reconnect_stopped() {
    // 1. Acknowledged via error id=0 return_code=...
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let o = Arc::clone(&order);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| o.lock().push("disconnected")),
        );

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");
        settle().await;
        calls.lock().clear();

        let socket = Arc::clone(&sockets.lock()[0]);
        socket.clear_sent();
        let c_disc = Arc::clone(&client);
        let leaving = tokio::spawn(async move { c_disc.disconnect().await });
        until(|| {
            decrypt_sent_commands(&client, &socket)
                .iter()
                .any(|l| l.starts_with("clientdisconnect "))
        })
        .await;
        let goodbye = decrypt_sent_commands(&client, &socket)
            .into_iter()
            .find(|l| l.starts_with("clientdisconnect "))
            .expect("goodbye line");
        let rc = goodbye
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .expect("return_code");
        deliver_session(
            &client,
            &socket,
            &format!("error id=0 msg=ok return_code={rc}"),
        );
        leaving.await.expect("join").expect("disconnect ok");

        assert_eq!(
            names_of(&calls),
            vec!["disconnectStart", "disconnectDone", "sessionEnd"]
        );
        assert_eq!(*order.lock(), vec!["disconnected"]);
        let snap = calls.lock().clone();
        match &snap[1] {
            RecordedTrace::DisconnectDone(d) => {
                assert!(d.acknowledged);
                assert!(d.duration_ms >= 0.0);
            }
            other => panic!("expected DisconnectDone, got {other:?}"),
        }
        match &snap[2] {
            RecordedTrace::SessionEnd(e) => {
                assert_eq!(e.client_id, 7);
                assert!(e.error.is_none());
                assert_eq!(e.attempt, 1);
                assert!(!e.reconnect);
                assert!(e.duration_ms >= 0.0);
            }
            other => panic!("expected SessionEnd, got {other:?}"),
        }
    }

    // 2. Unacknowledged goodbye reports acknowledged=false and sessionEnd before disconnected
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let seen_hook_count = Arc::new(Mutex::new(Vec::<usize>::new()));
        let sh = Arc::clone(&seen_hook_count);
        let calls_ref = Arc::clone(&calls);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| sh.lock().push(calls_ref.lock().len())),
        );

        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");
        settle().await;
        calls.lock().clear();

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_timeout(20)),
            })
            .await
            .expect("disconnect");

        assert_eq!(
            names_of(&calls),
            vec!["disconnectStart", "disconnectDone", "sessionEnd"]
        );
        match &calls.lock()[1] {
            RecordedTrace::DisconnectDone(d) => assert!(!d.acknowledged),
            other => panic!("expected DisconnectDone, got {other:?}"),
        }
        assert_eq!(*seen_hook_count.lock(), vec![3]);
    }

    // 3. No disconnectStart or sessionEnd when there is no session (disconnected or pre-crypto connecting)
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        client.disconnect().await.expect("idle disconnect");
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        client.disconnect().await.expect("connecting disconnect");
        let _ = task.await;
        let names = names_of(&calls);
        assert!(!names.contains(&"disconnectStart"));
        assert!(!names.contains(&"sessionEnd"));
    }

    // 4. Drop reports sessionEnd with cause BEFORE reconnectScheduled, and disconnect stops loop with cause=None
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(60_000),
                    max_delay_ms: Some(60_000),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(0),
                }),
                should_retry: None,
            }),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");
        settle().await;
        let before = calls.lock().len();

        sockets.lock()[0].close_with_error();
        until(|| names_of(&calls).contains(&"reconnectScheduled")).await;
        let after: Vec<&'static str> = names_of(&calls)[before..].to_vec();
        assert_eq!(after, vec!["sessionEnd", "reconnectScheduled"]);

        client.disconnect().await.expect("stop reconnect loop");
        until(|| names_of(&calls).contains(&"reconnectStopped")).await;
        let stopped = calls
            .lock()
            .iter()
            .find_map(|c| match c {
                RecordedTrace::ReconnectStopped(i) => Some(i.clone()),
                _ => None,
            })
            .expect("reconnectStopped");
        assert_eq!(stopped.attempts, 0);
        assert!(stopped.cause.is_none());
    }

    // 5. Exactly one sessionEnd per session across reconnect, and one sessionEnd on server kick
    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(20),
                    max_delay_ms: Some(20),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(0),
                }),
                should_retry: None,
            }),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("first connect");

        sockets.lock()[0].close_with_error();
        until(|| sockets.lock().len() == 2).await;
        drive_fake_handshake(
            &client,
            &sockets,
            1,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        until(|| client.status() == ClientStatus::Connected && client.session() == 2).await;

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect 1");
        client.disconnect().await.expect("disconnect 2");
        settle().await;
        let ends: Vec<bool> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::SessionEnd(i) => Some(i.reconnect),
                _ => None,
            })
            .collect();
        assert_eq!(ends, vec![false, true]);
    }

    {
        let (trace, calls) = recording_trace();
        let (client, sockets) = make_fake_client(ClientOptions {
            trace: Some(trace),
            ..Default::default()
        });
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");

        deliver_session(
            &client,
            &sockets.lock()[0].clone(),
            "notifyclientleftview clid=7 reasonid=5 reasonmsg=bye invokerid=2 invokername=Admin invokeruid=x",
        );
        until(|| names_of(&calls).contains(&"sessionEnd")).await;
        client.disconnect().await.expect("disconnect");
        let ends: Vec<SessionEndInfo> = calls
            .lock()
            .iter()
            .filter_map(|c| match c {
                RecordedTrace::SessionEnd(i) => Some(i.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(ends.len(), 1);
        assert!(matches!(ends[0].error, Some(Error::Removed(_))));
    }
}

/// Ports `teamspeak-js/src/client/trace.test.ts` ("reports reconnectStopped when shouldRetry declines").
#[tokio::test]
async fn trace_reconnect_stopped_fires_when_should_retry_declines() {
    let (trace, calls) = recording_trace();
    let (client, sockets) = make_fake_client(ClientOptions {
        trace: Some(trace),
        reconnect: Some(ReconnectOptions {
            backoff: None,
            should_retry: Some(Arc::new(|_, _| false)),
        }),
        ..Default::default()
    });
    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    drive_fake_handshake(
        &client,
        &sockets,
        0,
        "initserver aclid=7 virtualserver_version=3.13.7",
    )
    .await;
    connecting.await.expect("join").expect("connect ok");

    sockets.lock()[0].close_with_error();
    until(|| names_of(&calls).contains(&"reconnectStopped")).await;
    let stopped = calls
        .lock()
        .iter()
        .find_map(|c| match c {
            RecordedTrace::ReconnectStopped(i) => Some(i.clone()),
            _ => None,
        })
        .expect("reconnectStopped");
    assert_eq!(stopped.attempts, 0);
    assert!(stopped.cause.is_some());
    assert!(!names_of(&calls).contains(&"reconnectScheduled"));
}

// ---- connect/leave options, whisper wire format, connection info --------------

#[tokio::test]
async fn trace_goodbye_reason_escaping_group_whisper_wire_and_concurrent_getconnectioninfo() {
    // 1. Escaped custom goodbye reason & default "Shutdown" goodbye.
    for (custom_reason, expected_prefix) in [
        (
            Some("back soon|bye".to_string()),
            "clientdisconnect reasonid=8 reasonmsg=back\\ssoon\\pbye",
        ),
        (None, "clientdisconnect reasonid=8 reasonmsg=Shutdown"),
    ] {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");

        let socket = Arc::clone(&sockets.lock()[0]);
        socket.clear_sent();
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: custom_reason,
                signal: Some(abort_signal_timeout(5)),
            })
            .await
            .expect("disconnect");
        let lines = decrypt_sent_commands(&client, &socket);
        let goodbye = lines
            .iter()
            .find(|l| l.starts_with("clientdisconnect"))
            .expect("goodbye sent");
        assert!(
            goodbye.starts_with(expected_prefix),
            "got {goodbye:?}, expected prefix {expected_prefix:?}"
        );
    }

    // 2. Group whisper and direct whisper wire payloads.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");

        let socket = Arc::clone(&sockets.lock()[0]);
        socket.clear_sent();
        client
            .send_group_whisper(
                &[0xee],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::ChannelGroup,
                    scope: GroupWhisperScope::CurrentChannel,
                    target_id: Some(0x0102),
                },
                5,
            )
            .expect("group whisper");
        client
            .send_whisper(&[0xee], &WhisperTargets::channels(vec![0x0304]), 5)
            .expect("direct whisper");

        until(|| socket.sent_snapshot().len() >= 2).await;
        let sent = socket.sent_snapshot();
        assert_eq!(sent[0][8 + 4], 0xa1);
        assert_eq!(&sent[0][8 + 5 + 3..], &[1, 1, 0, 0, 0, 0, 0, 0, 1, 2, 0xee]);
        assert_eq!(sent[1][8 + 4], 0x81);
        assert_eq!(&sent[1][8 + 5 + 3..], &[1, 0, 0, 0, 0, 0, 0, 0, 3, 4, 0xee]);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 3. notifyconnectioninforequest carries non-zero control counters and omits connection_ping;
    //    concurrent getconnectioninfo resolves whether error or row comes first.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        drive_fake_handshake(
            &client,
            &sockets,
            0,
            "initserver aclid=7 virtualserver_version=3.13.7",
        )
        .await;
        connecting.await.expect("join").expect("connect ok");

        let socket = Arc::clone(&sockets.lock()[0]);
        deliver_session(&client, &socket, "notifyconnectioninforequest");
        until(|| {
            decrypt_sent_commands(&client, &socket)
                .iter()
                .any(|l| l.starts_with("setconnectioninfo"))
        })
        .await;
        let answer_line = decrypt_sent_commands(&client, &socket)
            .into_iter()
            .find(|l| l.starts_with("setconnectioninfo"))
            .expect("setconnectioninfo");
        let parsed = parse_command(&answer_line).expect("parse setconnectioninfo");
        assert!(
            parsed.params["connection_packets_received_control"]
                .parse::<u64>()
                .expect("u64")
                > 0
        );
        assert!(
            parsed.params["connection_bytes_sent_control"]
                .parse::<u64>()
                .expect("u64")
                > 0
        );
        assert!(!parsed.params.contains_key("connection_ping"));

        // Concurrent getconnectioninfo: first gets error BEFORE row, second gets row BEFORE error.
        let c1 = Arc::clone(&client);
        let first = tokio::spawn(async move {
            crate::core::api::get_client_connection_info(&*c1, 192, None).await
        });
        let c2 = Arc::clone(&client);
        let second = tokio::spawn(async move {
            crate::core::api::get_client_connection_info(&*c2, 193, None).await
        });

        until(|| {
            decrypt_sent_commands(&client, &socket)
                .iter()
                .filter(|l| l.starts_with("getconnectioninfo"))
                .count()
                == 2
        })
        .await;
        let cmds: Vec<String> = decrypt_sent_commands(&client, &socket)
            .into_iter()
            .filter(|l| l.starts_with("getconnectioninfo"))
            .collect();
        let rc_of = |clid: &str| -> String {
            let line = cmds
                .iter()
                .find(|l| l.contains(&format!("clid={clid}")))
                .expect("getconnectioninfo for clid");
            line.split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .expect("rc")
                .to_string()
        };
        let rc192 = rc_of("192");
        let rc193 = rc_of("193");

        deliver_session(
            &client,
            &socket,
            &format!("error id=0 msg=ok return_code={rc192}"),
        );
        deliver_session(
            &client,
            &socket,
            "notifyconnectioninfo clid=192 connection_ping=192.0000",
        );
        deliver_session(
            &client,
            &socket,
            "notifyconnectioninfo clid=193 connection_ping=193.0000",
        );
        deliver_session(
            &client,
            &socket,
            &format!("error id=0 msg=ok return_code={rc193}"),
        );

        assert_eq!(first.await.expect("join").expect("first ok").id, 192);
        assert_eq!(second.await.expect("join").expect("second ok").id, 193);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}
