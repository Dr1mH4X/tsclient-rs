use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::client::Client;
use crate::{AbortSignal, ClientOptions, Error, ErrorCode};

use super::*;

type Responder = dyn Fn(Arc<Client>, &str, i32, &str) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
    + Send
    + Sync;

fn make_client() -> Arc<Client> {
    Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Tester".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    )
}

fn parse_rc(line: &str) -> i32 {
    line.split_whitespace()
        .find_map(|part| part.strip_prefix("return_code="))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn install_mock_server(
    client: &Arc<Client>,
    sent: Arc<Mutex<Vec<String>>>,
    responder: Arc<Responder>,
) {
    let weak = Arc::downgrade(client);
    client.install_stream_test_handler(move |line: String| {
        sent.lock().unwrap().push(line.clone());
        let rc = parse_rc(&line);
        let cmd = line.split_whitespace().next().unwrap_or("").to_string();
        let responder = Arc::clone(&responder);
        let weak = weak.clone();
        Box::pin(async move {
            let Some(client) = weak.upgrade() else {
                return Err(Error::Teamspeak("not connected".into()));
            };
            responder(client, &cmd, rc, &line).await
        })
    });
}

fn default_responder() -> Arc<Responder> {
    Arc::new(|client, _cmd, rc, _line| {
        Box::pin(async move {
            tokio::spawn(async move {
                client.resolve_stream_test_rc(rc, None);
            });
            Ok(())
        })
    })
}

fn setup_connected_p2p_client(self_clid: i32) -> (Arc<Client>, Arc<Mutex<Vec<String>>>) {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(&client, Arc::clone(&sent), default_responder());
    client.inject_stream_test_line(
        self_clid,
        "initserver aclid=1 virtualserver_version=6.0.0-beta13.1 virtualserver_capability_extensions=FILETIME,STREAM_P2P",
    );
    client.set_stream_test_connected(self_clid);
    (client, sent)
}

async fn wait_for<F: FnMut() -> bool>(mut cond: F) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("condition was not satisfied within timeout");
}

struct EventCollector<E> {
    rx: tokio::sync::mpsc::UnboundedReceiver<E>,
    subs: Vec<crate::Unsubscribe>,
}

impl<E> Drop for EventCollector<E> {
    fn drop(&mut self) {
        for sub in self.subs.drain(..) {
            sub.unsubscribe();
        }
    }
}

impl<E: std::fmt::Debug> EventCollector<E> {
    async fn recv(&mut self) -> Option<E> {
        self.rx.recv().await
    }

    async fn recv_within(&mut self) -> E {
        tokio::time::timeout(Duration::from_secs(1), self.rx.recv())
            .await
            .expect("timed out waiting for event")
            .expect("collector channel closed unexpectedly")
    }

    fn try_recv(&mut self) -> Result<E, tokio::sync::mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }
}

const ALL_STREAMS_EVENTS: &[StreamsEventName] = &[
    StreamsEventName::Started,
    StreamsEventName::Updated,
    StreamsEventName::Stopped,
    StreamsEventName::ViewerJoined,
    StreamsEventName::ViewerLeft,
    StreamsEventName::Error,
    StreamsEventName::Warning,
];

const ALL_PUBLISHED_EVENTS: &[PublishedStreamEventName] = &[
    PublishedStreamEventName::Request,
    PublishedStreamEventName::Ended,
];

const ALL_PEER_EVENTS: &[PeerEventName] = &[
    PeerEventName::Offer,
    PeerEventName::Answer,
    PeerEventName::Candidate,
    PeerEventName::Signal,
    PeerEventName::Closed,
];

fn on_streams(streams: &Streams, events: &[StreamsEventName]) -> EventCollector<StreamsEvent> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let subs = events
        .iter()
        .copied()
        .map(|name| {
            let tx = tx.clone();
            streams.on(name, move |ev| {
                let _ = tx.send(ev);
            })
        })
        .collect();
    EventCollector { rx, subs }
}

fn on_published(
    pub_stream: &PublishedStream,
    events: &[PublishedStreamEventName],
) -> EventCollector<PublishedStreamEvent> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let subs = events
        .iter()
        .copied()
        .map(|name| {
            let tx = tx.clone();
            pub_stream.on(name, move |ev| {
                let _ = tx.send(ev);
            })
        })
        .collect();
    EventCollector { rx, subs }
}

fn on_peer<P: Peer>(peer: &P, events: &[PeerEventName]) -> EventCollector<PeerEvent> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let subs = events
        .iter()
        .copied()
        .map(|name| {
            let tx = tx.clone();
            peer.on(
                name,
                Arc::new(move |ev| {
                    let _ = tx.send(ev);
                }),
            )
        })
        .collect();
    EventCollector { rx, subs }
}

async fn recv_within<E: std::fmt::Debug>(sub: &mut EventCollector<E>) -> E {
    sub.recv_within().await
}

#[tokio::test]
async fn unsupported_server_refuses_publish_watch_and_skips_discovery() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(&client, Arc::clone(&sent), default_responder());
    let streams = Streams::new(&client, StreamsOptions::default());

    assert!(!streams.supported());
    assert!(matches!(
        streams.publish(PublishOptions::new("Screen")).await,
        Err(StreamError::Unsupported(_))
    ));
    assert!(sent.lock().unwrap().is_empty());

    // TS3 server without STREAM_P2P
    client.inject_stream_test_line(1, "initserver aclid=1 virtualserver_version=3.13.8");
    client.set_stream_test_connected(1);
    assert!(!streams.supported());

    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=Peer client_is_streaming=1",
    );
    tokio::task::yield_now().await;
    assert!(sent.lock().unwrap().is_empty());
    assert!(matches!(
        streams.watch("s1", WatchOptions::default()).await,
        Err(StreamError::Unsupported(_))
    ));
}

#[tokio::test]
async fn discovers_already_streaming_members_when_attached_after_connect() {
    let (client, sent) = setup_connected_p2p_client(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=1 client_nickname=Self client_is_streaming=1",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=Streamer client_is_streaming=1",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=6 client_nickname=Viewer client_is_streaming=0",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new(&client, StreamsOptions::default());
    assert!(streams.supported());

    wait_for(|| sent.lock().unwrap().len() == 1).await;
    assert!(sent.lock().unwrap()[0].starts_with("requeststreaminfo clid=5"));

    client.inject_stream_test_line(
        1,
        "notifystreaminfo id=s-5 clid=5 name=Live\\sDesk type=2 audio=1 bitrate=2000000 accessibility=1 mode=1 viewer_limit=0 viewer=0",
    );
    wait_for(|| !streams.list().is_empty()).await;
    let list = streams.list();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, "s-5");
    assert_eq!(list[0].name, "Live Desk");
}

#[tokio::test]
async fn initial_view_scan_runs_whenever_view_is_present_even_before_view_live() {
    let (client, sent) = setup_connected_p2p_client(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=8 client_nickname=LoadingStreamer client_is_streaming=1",
    );
    // Do NOT inject `channellistfinished`: view status is still Loading (not Live), yet view is present.
    assert_ne!(client.view().status(), crate::ViewStatus::Live);

    let streams = Streams::new(&client, StreamsOptions::default());
    assert!(streams.supported());

    wait_for(|| sent.lock().unwrap().len() == 1).await;
    assert!(sent.lock().unwrap()[0].starts_with("requeststreaminfo clid=8"));
}

#[tokio::test]
async fn discovers_on_enter_update_leave_with_only_five_js_hooks() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(&client, Arc::clone(&sent), default_responder());
    let streams = Streams::new(&client, StreamsOptions::default());

    // Before connected, clientEnter populates the view while disconnected and does NOT discover.
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=8 client_nickname=PreConnectStreamer client_is_streaming=1",
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(sent.lock().unwrap().is_empty());

    // Connected / ViewReady / ViewChanged are NOT hooked (JS only hooks 5 events),
    // so clid=8 already in view before connect is NOT re-scanned by those lifecycle events.
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(1, "channellistfinished");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(sent.lock().unwrap().is_empty());

    // Connected clientEnter with is_streaming=0 sends nothing; flipping to 1 discovers once.
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=Peer client_is_streaming=0",
    );
    assert!(sent.lock().unwrap().is_empty());

    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_is_streaming=1");
    wait_for(|| sent.lock().unwrap().len() == 1).await;
    assert!(sent.lock().unwrap()[0].starts_with("requeststreaminfo clid=5"));

    // Unrelated update while still streaming does not re-ask.
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_away=1");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(sent.lock().unwrap().len(), 1);

    // Leaving and re-entering triggers discovery again.
    client.inject_stream_test_line(1, "notifyclientleftview clid=5 reasonid=4 cid=1 ctid=2");
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=Peer client_is_streaming=1",
    );
    wait_for(|| sent.lock().unwrap().len() == 2).await;
    assert!(sent.lock().unwrap()[1].starts_with("requeststreaminfo clid=5"));
    let _ = streams;
}

#[tokio::test]
async fn all_eight_notifications_and_signaling_variants_dispatch_cleanly() {
    let (client, _sent) = setup_connected_p2p_client(2);
    let streams = Streams::new(&client, StreamsOptions::default());
    let mut sub = on_streams(&streams, ALL_STREAMS_EVENTS);

    // 1. notifystreamstarted
    client.inject_stream_test_line(
        2,
        "notifystreamstarted id=s1 clid=5 name=Game type=2 audio=0 bitrate=1500000 access=1 mode=1 viewer_limit=8",
    );
    match recv_within(&mut sub).await {
        StreamsEvent::Started(info) => {
            assert_eq!(info.id, "s1");
            assert_eq!(info.client_id, 5);
            assert_eq!(info.accessibility, Some(StreamAccessibility::Public));
            assert_eq!(info.transport, Some(StreamTransport::P2p));
        }
        other => panic!("expected Started, got {other:?}"),
    }

    // 2. notifystreaminfo (update + empty ignored)
    client.inject_stream_test_line(2, "notifystreaminfo return_code=9");
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(sub.try_recv().is_err());
    client.inject_stream_test_line(2, "notifystreaminfo id=s1 viewer=3");
    match recv_within(&mut sub).await {
        StreamsEvent::Updated(info) => assert_eq!(info.viewers, Some(3)),
        other => panic!("expected Updated, got {other:?}"),
    }

    // 3. notifystreamclientjoined + 4. notifystreamclientleft
    client.inject_stream_test_line(2, "notifystreamclientjoined id=s1 clid=9");
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::ViewerJoined(StreamViewerEvent { client_id: 9, .. })
    ));
    client.inject_stream_test_line(2, "notifystreamclientleft id=s1 clid=9");
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::ViewerLeft(StreamViewerEvent { client_id: 9, .. })
    ));

    // 5. notifyrespondjoinstreamrequest + 6. notifystreamsignaling
    let streams_for_watch = streams.clone();
    let watch_task =
        tokio::spawn(async move { streams_for_watch.watch("s1", WatchOptions::default()).await });
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Early signal before answer arrives
    client.inject_stream_test_line(
        2,
        r#"notifystreamsignaling id=s1 clid=5 json={"cmd":"iceCandidate","args":{"sdp":"cand-early","mid":"0","mLine":0}}"#,
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    client.inject_stream_test_line(
        2,
        "notifyrespondjoinstreamrequest id=s1 clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view = watch_task.await.unwrap().expect("watch resolved");
    assert_eq!(view.offer(), "v=0\r\nm=audio 9");
    let mut peer_sub = on_peer(&view, ALL_PEER_EVENTS);

    assert!(matches!(
        recv_within(&mut peer_sub).await,
        PeerEvent::Candidate(IceCandidate { candidate, .. }) if candidate == "cand-early"
    ));

    for (line, check) in [
        (
            r#"notifystreamsignaling id=s1 clid=5 json={"cmd":"offer","args":{"offer":"v=re"}}"#,
            "offer",
        ),
        (
            r#"notifystreamsignaling id=s1 clid=5 json={"cmd":"reconnectOffer","args":{"sdp":"v=rec"}}"#,
            "reconnect",
        ),
        (
            r#"notifystreamsignaling id=s1 clid=5 json={"cmd":"answer","args":{"answer":"v=ans"}}"#,
            "answer",
        ),
        (
            r#"notifystreamsignaling id=s1 clid=5 json={"cmd":"custom","args":{"k":1}}"#,
            "raw",
        ),
    ] {
        client.inject_stream_test_line(2, line);
        let ev = recv_within(&mut peer_sub).await;
        match (check, ev) {
            ("offer", PeerEvent::Offer(s)) => assert_eq!(s, "v=re"),
            ("reconnect", PeerEvent::Offer(s)) => assert_eq!(s, "v=rec"),
            ("answer", PeerEvent::Answer(s)) => assert_eq!(s, "v=ans"),
            ("raw", PeerEvent::Signal(r)) => assert_eq!(r.cmd, "custom"),
            other => panic!("unexpected signal event: {other:?}"),
        }
    }

    // 7. notifystreamstopped
    client.inject_stream_test_line(2, "notifystreamstopped id=s1 reason=42");
    match recv_within(&mut sub).await {
        StreamsEvent::Stopped(ev) => {
            assert_eq!(ev.info.id, "s1");
            assert_eq!(ev.cause, StreamEndCause::Server);
            assert_eq!(ev.reason, 42);
        }
        other => panic!("expected Stopped, got {other:?}"),
    }
    assert!(matches!(
        recv_within(&mut peer_sub).await,
        PeerEvent::Closed(PeerClosed {
            cause: PeerCloseCause::Stopped,
            reason: Some(42)
        })
    ));

    // 8. notifyjoinstreamrequest verified separately below in dedicated publisher tests.
}

#[tokio::test]
async fn gone_grace_drops_stream_after_two_seconds_unless_stopped_or_resumed() {
    assert_eq!(super::streams::GONE_GRACE_MS, 2_000);
    let (client, _sent) = setup_connected_p2p_client(1);
    let streams = Streams::new_with_grace(
        &client,
        StreamsOptions::default(),
        Duration::from_millis(60),
    );
    let mut sub = on_streams(&streams, ALL_STREAMS_EVENTS);

    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=Pub client_is_streaming=1",
    );
    client.inject_stream_test_line(1, "channellistfinished");
    client.inject_stream_test_line(1, "notifystreamstarted id=s-gone clid=5 name=S mode=1");
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Started(_)
    ));

    // Unrelated update while streaming flag unchanged must NOT start grace timer.
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_away=1");
    tokio::time::sleep(Duration::from_millis(90)).await;
    assert!(streams.get("s-gone").is_some());

    // Flag clears -> starts grace timer; returning before deadline cancels it.
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_is_streaming=0");
    tokio::time::sleep(Duration::from_millis(15)).await;
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_is_streaming=1");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(streams.get("s-gone").is_some());

    // Clear again and let grace period elapse -> ends with Gone.
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_is_streaming=0");
    wait_for(|| streams.get("s-gone").is_none()).await;
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Stopped(StreamStoppedEvent {
            cause: StreamEndCause::Gone,
            reason: 0,
            ..
        })
    ));
}

#[tokio::test]
async fn publish_matches_return_code_concurrently_and_cleans_up_orphans() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let pending_setups: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
    let setups_ref = Arc::clone(&pending_setups);

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, _line| {
            let setups_ref = Arc::clone(&setups_ref);
            let cmd = cmd.to_string();
            Box::pin(async move {
                if cmd == "setupstream" {
                    setups_ref.lock().unwrap().push(rc);
                } else {
                    tokio::spawn(async move {
                        client.resolve_stream_test_rc(rc, None);
                    });
                }
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    // Concurrent same-name publishes resolved in reverse order, testing delayed error id=0 too.
    let s1 = streams.clone();
    let p1 = tokio::spawn(async move { s1.publish(PublishOptions::new("Same")).await });
    let s2 = streams.clone();
    let p2 = tokio::spawn(async move { s2.publish(PublishOptions::new("Same")).await });
    wait_for(|| pending_setups.lock().unwrap().len() == 2).await;
    let rcs = pending_setups.lock().unwrap().clone();

    client.resolve_stream_test_rc(rcs[1], None);
    client.inject_stream_test_line(
        1,
        &format!(
            "notifystreamstarted id=second clid=1 name=Same mode=1 return_code={}",
            rcs[1]
        ),
    );
    client.inject_stream_test_line(
        1,
        &format!(
            "notifystreamstarted id=first clid=1 name=Same mode=1 return_code={}",
            rcs[0]
        ),
    );
    client.resolve_stream_test_rc(rcs[0], None);

    let pub2 = p2.await.unwrap().expect("second publish");
    let pub1 = p1.await.unwrap().expect("first publish");
    assert_eq!(pub2.id(), "second");
    assert_eq!(pub1.id(), "first");

    // Aborted publish still stops an orphan announced within ANNOUNCE_WINDOW_MS.
    let abort = AbortSignal::new();
    let s3 = streams.clone();
    let mut opts = PublishOptions::new("Orphan");
    opts.abort = Some(abort.clone());
    let p3 = tokio::spawn(async move { s3.publish(opts).await });
    wait_for(|| pending_setups.lock().unwrap().len() == 3).await;
    let orphan_rc = pending_setups.lock().unwrap()[2];
    abort.abort_with_reason("enough");
    let err = p3.await.unwrap().unwrap_err();
    assert!(matches!(
        err,
        StreamError::Aborted(Some(ref r)) if r == "enough"
    ));
    assert_eq!(err.to_string(), "enough");

    client.inject_stream_test_line(
        1,
        &format!(
            "notifystreamstarted id=orphan-1 clid=1 name=Orphan mode=1 return_code={orphan_rc}"
        ),
    );
    client.resolve_stream_test_rc(orphan_rc, None);
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .any(|cmd| cmd.starts_with("stopstream id=orphan-1"))
    })
    .await;
    // Late info row for stopped orphan must not resurrect it.
    client.inject_stream_test_line(1, "notifystreaminfo id=orphan-1 clid=1 name=Orphan");
    assert!(streams.get("orphan-1").is_none());
}

#[tokio::test]
async fn publish_refuses_stream_stopped_before_setupstream_answer() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let pending_rc = Arc::new(Mutex::new(None));
    let pending_ref = Arc::clone(&pending_rc);

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |_client, cmd, rc, _line| {
            let pending_ref = Arc::clone(&pending_ref);
            let cmd = cmd.to_string();
            Box::pin(async move {
                if cmd == "setupstream" {
                    *pending_ref.lock().unwrap() = Some(rc);
                }
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let s = streams.clone();
    let task = tokio::spawn(async move { s.publish(PublishOptions::new("Race")).await });
    wait_for(|| pending_rc.lock().unwrap().is_some()).await;
    let rc = pending_rc.lock().unwrap().unwrap();

    client.inject_stream_test_line(1, "notifystreamstopped id=raced-1 reason=0");
    tokio::time::sleep(Duration::from_millis(15)).await;
    client.inject_stream_test_line(
        1,
        &format!("notifystreamstarted id=raced-1 clid=1 name=Race mode=1 return_code={rc}"),
    );
    client.resolve_stream_test_rc(rc, None);

    assert!(matches!(
        task.await.unwrap(),
        Err(StreamError::Ended(StreamEndedError { stream_id, .. })) if stream_id == "raced-1"
    ));
}

#[tokio::test]
async fn join_request_accept_deny_audio_warning_uid_lookup_and_remember_denied() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let lookup_gate: Arc<Mutex<HashMap<i32, oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let gate_ref = Arc::clone(&lookup_gate);

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, line| {
            let cmd = cmd.to_string();
            let line = line.to_string();
            let gate_ref = Arc::clone(&gate_ref);
            Box::pin(async move {
                if cmd == "setupstream" {
                    tokio::spawn(async move {
                        client.inject_stream_test_line(
                            1,
                            &format!("notifystreamstarted id=pub-1 clid=1 name=Pub mode=1 return_code={rc}"),
                        );
                        client.resolve_stream_test_rc(rc, None);
                    });
                } else if cmd == "clientgetuidfromclid" {
                    let clid: i32 = line
                        .split_whitespace()
                        .find_map(|p| p.strip_prefix("clid="))
                        .unwrap()
                        .parse()
                        .unwrap();
                    let (tx, rx) = oneshot::channel();
                    gate_ref.lock().unwrap().insert(clid, tx);
                    tokio::spawn(async move {
                        let _ = rx.await;
                        client.inject_stream_test_line(
                            1,
                            &format!("notifyclientuidfromclid clid={clid} cluid=uid-{clid} nickname=Far{clid} mytsid="),
                        );
                        client.resolve_stream_test_rc(rc, None);
                    });
                } else {
                    tokio::spawn(async move {
                        client.resolve_stream_test_rc(rc, None);
                    });
                }
                Ok(())
            })
        }),
    );

    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=9 client_unique_identifier=near-uid client_nickname=Near client_is_streaming=0",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new(
        &client,
        StreamsOptions {
            remember_denied: true,
        },
    );
    let mut main_sub = on_streams(&streams, ALL_STREAMS_EVENTS);
    let pub_stream = streams
        .publish(PublishOptions::new("Pub"))
        .await
        .expect("published");
    let mut pub_sub = on_published(&pub_stream, ALL_PUBLISHED_EVENTS);

    // Out-of-view client 40 arrives before in-view client 9: must preserve order.
    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-1 clid=40 msg=hi is_remove=0",
    );
    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-1 clid=9 msg=hey is_remove=0",
    );
    wait_for(|| lookup_gate.lock().unwrap().contains_key(&40)).await;
    assert!(pub_sub.try_recv().is_err());

    lookup_gate
        .lock()
        .unwrap()
        .remove(&40)
        .unwrap()
        .send(())
        .unwrap();
    let req40 = match pub_sub.recv().await.unwrap() {
        PublishedStreamEvent::Request(req) => req,
        other => panic!("expected Request 40, got {other:?}"),
    };
    let req9 = match pub_sub.recv().await.unwrap() {
        PublishedStreamEvent::Request(req) => req,
        other => panic!("expected Request 9, got {other:?}"),
    };
    assert_eq!(req40.viewer().uid.as_deref(), Some("uid-40"));
    assert_eq!(req40.viewer().nickname.as_deref(), Some("Far40"));
    assert_eq!(req9.viewer().uid.as_deref(), Some("near-uid"));

    // Deny client 9 -> remembered by UID.
    req9.deny("busy").await.expect("denied");
    assert_eq!(req9.state(), JoinRequestState::Denied);
    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-1 clid=9 msg=again is_remove=0",
    );
    tokio::task::yield_now().await;
    assert!(pub_sub.try_recv().is_err());

    // Accept client 40 without m=audio -> succeeds + emits OfferWithoutAudio warning.
    let peer = req40
        .accept("v=0\r\nm=video 9", "")
        .await
        .expect("accepted");
    assert_eq!(pub_stream.viewers().len(), 1);
    let warning = wait_for_warning(&mut main_sub).await;
    assert_eq!(warning.code, StreamWarningCode::OfferWithoutAudio);
    assert_eq!(warning.client_id, 40);

    peer.send_offer("v=0\r\nm=video 9")
        .await
        .expect("offer sent");
    let warning2 = wait_for_warning(&mut main_sub).await;
    assert_eq!(warning2.code, StreamWarningCode::OfferWithoutAudio);

    pub_stream.stop(3).await.expect("stopped");
    assert!(pub_stream.ended());
    assert!(peer.closed());
    assert!(matches!(
        pub_sub.recv().await,
        Some(PublishedStreamEvent::Ended(StreamEnded {
            cause: StreamEndCause::Stopped,
            reason: 3
        }))
    ));
}

async fn wait_for_warning(sub: &mut EventCollector<StreamsEvent>) -> StreamWarning {
    for _ in 0..50 {
        match sub.try_recv() {
            Ok(StreamsEvent::Warning(w)) => return w,
            Ok(_) => continue,
            Err(_) => tokio::task::yield_now().await,
        }
    }
    panic!("expected OfferWithoutAudio warning");
}

#[tokio::test]
async fn watch_validates_transport_handles_5635_and_conditional_withdraw() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let join_gate: Arc<Mutex<Option<i32>>> = Arc::new(Mutex::new(None));
    let gate_ref = Arc::clone(&join_gate);

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, line| {
            let cmd = cmd.to_string();
            let line = line.to_string();
            let gate_ref = Arc::clone(&gate_ref);
            Box::pin(async move {
                if cmd == "joinstreamrequest" && line.contains("id=s-missing") {
                    tokio::spawn(async move {
                        client.resolve_stream_test_rc(
                            rc,
                            Some(Error::ServerError {
                                code: ErrorCode::StreamNotFound.code(),
                                server_message: "stream not found".to_string(),
                                extra_message: None,
                                failed_permission_id: None,
                                failed_permission: None,
                            }),
                        );
                    });
                } else if cmd == "joinstreamrequest" && line.contains("id=s-abort-sent") {
                    *gate_ref.lock().unwrap() = Some(rc);
                } else {
                    tokio::spawn(async move {
                        client.resolve_stream_test_rc(rc, None);
                    });
                }
                Ok(())
            })
        }),
    );

    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    // Unsupported transport rejected without sending.
    client.inject_stream_test_line(1, "notifystreamstarted id=s-sfu clid=5 name=SFU mode=2");
    wait_for(|| streams.get("s-sfu").is_some()).await;
    assert!(matches!(
        streams.watch("s-sfu", WatchOptions::default()).await,
        Err(StreamError::TransportUnsupported(
            StreamTransportUnsupportedError { transport: 2, .. }
        ))
    ));
    assert!(sent.lock().unwrap().is_empty());

    // 5635 maps to StreamEndedError and removes local stream entry.
    client.inject_stream_test_line(
        1,
        "notifystreamstarted id=s-missing clid=5 name=GoneSoon mode=1",
    );
    wait_for(|| streams.get("s-missing").is_some()).await;
    assert!(matches!(
        streams.watch("s-missing", WatchOptions::default()).await,
        Err(StreamError::Ended(_))
    ));
    assert!(streams.get("s-missing").is_none());

    // Pre-aborted watch does not even send joinstreamrequest.
    client.inject_stream_test_line(
        1,
        "notifystreamstarted id=s-abort-pre clid=5 name=Pre mode=1",
    );
    wait_for(|| streams.get("s-abort-pre").is_some()).await;
    let pre_abort = AbortSignal::new();
    pre_abort.abort_with_reason("pre-aborted");
    let pre_err = streams
        .watch(
            "s-abort-pre",
            WatchOptions {
                abort: Some(pre_abort),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        pre_err,
        StreamError::Aborted(Some(ref r)) if r == "pre-aborted"
    ));
    assert_eq!(pre_err.to_string(), "pre-aborted");
    assert!(
        !sent
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.contains("s-abort-pre"))
    );

    // Aborted after sending withdraws with is_remove=1.
    client.inject_stream_test_line(
        1,
        "notifystreamstarted id=s-abort-sent clid=5 name=Sent mode=1",
    );
    wait_for(|| streams.get("s-abort-sent").is_some()).await;
    let abort_sent = AbortSignal::new();
    let s2 = streams.clone();
    let sig = abort_sent.clone();
    let w_task = tokio::spawn(async move {
        s2.watch(
            "s-abort-sent",
            WatchOptions {
                abort: Some(sig),
                ..Default::default()
            },
        )
        .await
    });
    wait_for(|| join_gate.lock().unwrap().is_some()).await;
    abort_sent.abort_with_reason("changed my mind");
    let sent_err = w_task.await.unwrap().unwrap_err();
    assert!(matches!(
        sent_err,
        StreamError::Aborted(Some(ref r)) if r == "changed my mind"
    ));
    assert_eq!(sent_err.to_string(), "changed my mind");
    wait_for(|| {
        sent.lock().unwrap().iter().any(|c| {
            c.starts_with("joinstreamrequest id=s-abort-sent") && c.contains("is_remove=1")
        })
    })
    .await;
}

#[tokio::test]
async fn dispose_sends_best_effort_stop_and_leave_and_clears_state() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(|client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!("notifystreamstarted id=own-1 clid=1 name=Own mode=1 return_code={rc}"),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let pub_stream = streams.publish(PublishOptions::new("Own")).await.unwrap();
    client.inject_stream_test_line(1, "notifystreamstarted id=remote-1 clid=7 name=R mode=1");
    wait_for(|| streams.get("remote-1").is_some()).await;

    let s2 = streams.clone();
    let w = tokio::spawn(async move { s2.watch("remote-1", WatchOptions::default()).await });
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("joinstreamrequest id=remote-1"))
    })
    .await;
    client.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=remote-1 clid=7 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view = w.await.unwrap().unwrap();

    streams.dispose();
    assert!(pub_stream.ended());
    assert!(view.closed());
    assert!(streams.list().is_empty());
    assert!(matches!(
        streams.publish(PublishOptions::new("After")).await,
        Err(StreamError::Disposed)
    ));

    wait_for(|| {
        let log = sent.lock().unwrap();
        log.iter()
            .any(|c| c.starts_with("stopstream id=own-1 reason=0"))
            && log
                .iter()
                .any(|c| c.starts_with("joinstreamrequest id=remote-1 clid=7 msg= is_remove=1"))
    })
    .await;

    // Disconnect safety check: no errors reported on later disconnect.
    client.trigger_stream_test_disconnect(None);
}

#[tokio::test]
async fn watch_drop_guard_cleans_up_pending_entry_allows_reentry_and_leaves_only_when_sent() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let (pre_send_gate_tx, pre_send_gate_rx) = oneshot::channel::<()>();
    let pre_send_gate = Arc::new(tokio::sync::Mutex::new(Some(pre_send_gate_rx)));
    let join_sent_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let join_sent_ref = Arc::clone(&join_sent_count);
    let gate_ref = Arc::clone(&pre_send_gate);

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, line| {
            let cmd = cmd.to_string();
            let line = line.to_string();
            let gate_ref = Arc::clone(&gate_ref);
            let join_sent_ref = Arc::clone(&join_sent_ref);
            Box::pin(async move {
                if cmd == "joinstreamrequest" && line.contains("id=s-pre-drop") {
                    if let Some(rx) = gate_ref.lock().await.take() {
                        let _ = rx.await;
                        return Ok(());
                    }
                }
                if cmd == "joinstreamrequest"
                    && line.contains("id=s-post-drop")
                    && line.contains("is_remove=0")
                {
                    let n = join_sent_ref.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    if n == 0 {
                        // Keep the first join's error reply pending so select! drops it after send.
                        return Ok(());
                    }
                }
                tokio::spawn(async move {
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    // 1. Drop watch() before joinstreamrequest completes sending -> removes WatchEntry, no is_remove=1.
    client.inject_stream_test_line(
        1,
        "notifystreamstarted id=s-pre-drop clid=5 name=Pre mode=1",
    );
    wait_for(|| streams.get("s-pre-drop").is_some()).await;
    let pre_fut = streams.watch("s-pre-drop", WatchOptions::default());
    tokio::select! {
        _ = pre_fut => panic!("pre-send watch unexpectedly finished"),
        _ = wait_for(|| sent.lock().unwrap().iter().any(|c| c.contains("s-pre-drop"))) => {}
    }
    drop(pre_send_gate_tx);
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(
        !sent
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.contains("s-pre-drop") && c.contains("is_remove=1"))
    );
    // Re-entry must not fail with "already watching stream".
    let reenter_pre = {
        let s = streams.clone();
        tokio::spawn(async move { s.watch("s-pre-drop", WatchOptions::default()).await })
    };
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .filter(|c| c.contains("s-pre-drop") && c.contains("is_remove=0"))
            .count()
            == 2
    })
    .await;
    client.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=s-pre-drop clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view_pre = reenter_pre.await.unwrap().expect("re-entered watch");
    assert_eq!(view_pre.offer(), "v=0\r\nm=audio 9");

    // 2. Drop watch() after joinstreamrequest was sent -> sends is_remove=1 and allows re-entry.
    client.inject_stream_test_line(
        1,
        "notifystreamstarted id=s-post-drop clid=5 name=Post mode=1",
    );
    wait_for(|| streams.get("s-post-drop").is_some()).await;
    let post_fut = streams.watch("s-post-drop", WatchOptions::default());
    tokio::select! {
        _ = post_fut => panic!("post-send watch unexpectedly finished"),
        _ = wait_for(|| join_sent_count.load(std::sync::atomic::Ordering::Acquire) == 1) => {
            // Yield once so exec_command_parts finishes setting sent_flag before select! drops post_fut.
            tokio::task::yield_now().await;
        }
    }
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("joinstreamrequest id=s-post-drop") && c.contains("is_remove=1"))
    })
    .await;

    let reenter_post = {
        let s = streams.clone();
        tokio::spawn(async move { s.watch("s-post-drop", WatchOptions::default()).await })
    };
    wait_for(|| join_sent_count.load(std::sync::atomic::Ordering::Acquire) == 2).await;
    client.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=s-post-drop clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view_post = reenter_post
        .await
        .unwrap()
        .expect("re-entered watch after post-send drop");
    assert_eq!(view_post.offer(), "v=0\r\nm=audio 9");
}

#[tokio::test]
async fn watch_drop_after_accept_closes_unreturned_view_and_allows_reentry() {
    let (client, sent) = setup_connected_p2p_client(1);
    let streams = Streams::new(&client, StreamsOptions::default());
    client.inject_stream_test_line(1, "notifystreamstarted id=s-race clid=5 name=Race mode=1");
    wait_for(|| streams.get("s-race").is_some()).await;

    let mut fut = Box::pin(streams.watch("s-race", WatchOptions::default()));
    tokio::select! {
        biased;
        _ = &mut fut => panic!("watch finished early"),
        _ = async {
            wait_for(|| {
                sent.lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.starts_with("joinstreamrequest id=s-race"))
            })
            .await;
            client.inject_stream_test_line(
                1,
                "notifyrespondjoinstreamrequest id=s-race clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
            );
        } => {}
    }
    // Drop the future directly without polling it again to receive the view.
    drop(fut);
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("joinstreamrequest id=s-race") && c.contains("is_remove=1"))
    })
    .await;

    // Must be able to watch the stream again immediately.
    let s2 = streams.clone();
    let w2 = tokio::spawn(async move { s2.watch("s-race", WatchOptions::default()).await });
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("joinstreamrequest id=s-race") && c.contains("is_remove=0"))
            .count()
            == 2
    })
    .await;
    client.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=s-race clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view = w2
        .await
        .unwrap()
        .expect("re-watch after unreturned view drop");
    assert_eq!(view.offer(), "v=0\r\nm=audio 9");
}

#[tokio::test]
async fn viewer_peer_close_stays_local_and_sends_nothing() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));

    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!(
                                "notifystreamstarted id=pub-c clid=1 name=Close mode=1 return_code={rc}"
                            ),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=10 client_unique_identifier=u-10 client_nickname=V10",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new(&client, StreamsOptions::default());
    let pub_stream = streams.publish(PublishOptions::new("Close")).await.unwrap();
    let mut pub_sub = on_published(&pub_stream, ALL_PUBLISHED_EVENTS);

    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-c clid=10 msg= is_remove=0",
    );
    let req = match pub_sub.recv().await.unwrap() {
        PublishedStreamEvent::Request(r) => r,
        other => panic!("expected Request, got {other:?}"),
    };
    let peer = req.accept("v=0\r\nm=audio 9", "").await.unwrap();

    // close() is purely local and idempotent: the server has no viewer-kick command.
    let sent_before_close = sent.lock().unwrap().len();
    peer.close().await.unwrap();
    peer.close().await.unwrap();
    assert!(peer.closed());
    assert_eq!(sent.lock().unwrap().len(), sent_before_close);
    assert!(pub_stream.viewers().is_empty());
}

#[tokio::test]
async fn notifystreaminfo_mode_zero_sets_unknown_transport_and_watch_refuses_it() {
    let (client, sent) = setup_connected_p2p_client(1);
    let streams = Streams::new(&client, StreamsOptions::default());
    let mut sub = on_streams(&streams, ALL_STREAMS_EVENTS);

    client.inject_stream_test_line(1, "notifystreamstarted id=s-m0 clid=5 name=Mode mode=1");
    match recv_within(&mut sub).await {
        StreamsEvent::Started(info) => assert_eq!(info.transport, Some(StreamTransport::P2p)),
        other => panic!("expected Started, got {other:?}"),
    }

    client.inject_stream_test_line(1, "notifystreaminfo id=s-m0 mode=0");
    match recv_within(&mut sub).await {
        StreamsEvent::Updated(info) => {
            assert_eq!(info.transport, Some(StreamTransport::Unknown(0)))
        }
        other => panic!("expected Updated, got {other:?}"),
    }
    assert_eq!(
        streams.get("s-m0").unwrap().transport,
        Some(StreamTransport::Unknown(0))
    );
    assert!(matches!(
        streams.watch("s-m0", WatchOptions::default()).await,
        Err(StreamError::TransportUnsupported(
            StreamTransportUnsupportedError { transport: 0, .. }
        ))
    ));
    assert!(sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn published_stream_with_unsubscribed_join_request_has_no_arc_cycle() {
    let make_publisher = |id: &'static str| {
        let client = make_client();
        let sent = Arc::new(Mutex::new(Vec::new()));
        install_mock_server(
            &client,
            Arc::clone(&sent),
            Arc::new(move |client, cmd, rc, _line| {
                let cmd = cmd.to_string();
                Box::pin(async move {
                    tokio::spawn(async move {
                        if cmd == "setupstream" {
                            client.inject_stream_test_line(
                                1,
                                &format!("notifystreamstarted id={id} clid=1 name=NoLeak mode=1 return_code={rc}"),
                            );
                        }
                        client.resolve_stream_test_rc(rc, None);
                    });
                    Ok(())
                })
            }),
        );
        client.inject_stream_test_line(
            1,
            "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
        );
        client.set_stream_test_connected(1);
        client.inject_stream_test_line(
            1,
            "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
        );
        client.inject_stream_test_line(
            1,
            "notifycliententerview cid=1 clid=40 client_unique_identifier=u-40 client_nickname=V40",
        );
        client.inject_stream_test_line(1, "channellistfinished");
        client
    };

    // Case 1: stop() + drop(pub_stream) while Streams stays alive -> PublishedInner must drop.
    let client1 = make_publisher("pub-leak-1");
    let streams1 = Streams::new(&client1, StreamsOptions::default());
    let pub1 = streams1
        .publish(PublishOptions::new("NoLeak1"))
        .await
        .unwrap();
    let weak1 = Arc::downgrade(&pub1.inner);
    // Do NOT subscribe to pub1: request stays in both state.pending and hub.kept.
    client1.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-leak-1 clid=40 msg=hi is_remove=0",
    );
    pub1.stop(0).await.unwrap();
    drop(pub1);
    assert!(
        weak1.upgrade().is_none(),
        "PublishedInner leaked after stop() + drop with unsubscribed JoinRequest"
    );

    // Case 2: drop(pub_stream) + drop(streams) without stop()/dispose() -> PublishedInner must still drop,
    // even if an external JoinRequest handle is still held.
    let client2 = make_publisher("pub-leak-2");
    let streams2 = Streams::new(&client2, StreamsOptions::default());
    let pub2 = streams2
        .publish(PublishOptions::new("NoLeak2"))
        .await
        .unwrap();
    let weak2 = Arc::downgrade(&pub2.inner);
    let mut sub2 = on_published(&pub2, ALL_PUBLISHED_EVENTS);
    client2.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-leak-2 clid=40 msg=hi is_remove=0",
    );
    let req2 = match sub2.recv().await.unwrap() {
        PublishedStreamEvent::Request(r) => r,
        other => panic!("expected Request, got {other:?}"),
    };
    drop(sub2);
    drop(pub2);
    drop(streams2);
    assert!(
        weak2.upgrade().is_none(),
        "PublishedInner leaked after dropping Streams with held JoinRequest"
    );
    assert!(matches!(
        req2.accept("v=0\r\nm=audio 9", "").await,
        Err(StreamError::Disposed)
    ));
}

#[tokio::test]
async fn published_stream_stop_keeps_local_state_on_non_5635_server_error() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let stop_error_code = Arc::new(Mutex::new(Some(2568u32)));
    let code_ref = Arc::clone(&stop_error_code);
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(move |client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            let code_ref = Arc::clone(&code_ref);
            Box::pin(async move {
                let err_id = *code_ref.lock().unwrap();
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!("notifystreamstarted id=pub-err clid=1 name=ErrStop mode=1 return_code={rc}"),
                        );
                        client.resolve_stream_test_rc(rc, None);
                    } else if cmd == "stopstream" {
                        if let Some(code) = err_id {
                            client.resolve_stream_test_rc(
                                rc,
                                Some(Error::ServerError {
                                    code,
                                    server_message: "refused".to_string(),
                                    extra_message: None,
                                    failed_permission_id: None,
                                    failed_permission: None,
                                }),
                            );
                        } else {
                            client.resolve_stream_test_rc(rc, None);
                        }
                    } else {
                        client.resolve_stream_test_rc(rc, None);
                    }
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=20 client_unique_identifier=u-20 client_nickname=V20",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new(&client, StreamsOptions::default());
    let mut main_sub = on_streams(&streams, ALL_STREAMS_EVENTS);
    let pub_stream = streams
        .publish(PublishOptions::new("ErrStop"))
        .await
        .unwrap();
    let mut pub_sub = on_published(&pub_stream, ALL_PUBLISHED_EVENTS);

    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-err clid=20 msg= is_remove=0",
    );
    let req = match pub_sub.recv().await.unwrap() {
        PublishedStreamEvent::Request(r) => r,
        other => panic!("expected Request, got {other:?}"),
    };
    let peer = req.accept("v=0\r\nm=audio 9", "").await.unwrap();

    // Non-5635 failure leaves stream active locally (JS parity).
    let err = pub_stream.stop(2).await.unwrap_err();
    assert_eq!(err.server_error_code(), Some(2568));
    assert!(!pub_stream.ended());
    assert!(!peer.closed());
    assert_eq!(pub_stream.viewers().len(), 1);
    assert!(streams.get("pub-err").is_some());

    // 5635 (StreamNotFound) counts as already stopped and cleans up local state.
    *stop_error_code.lock().unwrap() = Some(5635);
    pub_stream.stop(2).await.expect("5635 counts as stopped");
    assert!(pub_stream.ended());
    assert!(peer.closed());
    assert!(pub_stream.viewers().is_empty());
    assert!(streams.get("pub-err").is_none());
    assert!(streams.list().is_empty());
    assert!(matches!(
        pub_sub.recv().await,
        Some(PublishedStreamEvent::Ended(StreamEnded {
            cause: StreamEndCause::Stopped,
            reason: 2
        }))
    ));
    let mut saw_stopped = false;
    while let Ok(ev) = main_sub.try_recv() {
        if matches!(
            ev,
            StreamsEvent::Stopped(StreamStoppedEvent {
                cause: StreamEndCause::Stopped,
                reason: 2,
                ..
            })
        ) {
            saw_stopped = true;
            break;
        }
    }
    assert!(saw_stopped);
}

#[tokio::test]
async fn client_enter_missing_streaming_flag_does_not_forget_unlike_explicit_zero() {
    let (client, _sent) = setup_connected_p2p_client(1);
    let streams = Streams::new_with_grace(
        &client,
        StreamsOptions::default(),
        Duration::from_millis(50),
    );
    let mut sub = on_streams(&streams, ALL_STREAMS_EVENTS);

    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    client.inject_stream_test_line(1, "notifystreamstarted id=s-omit clid=5 name=Omit mode=1");
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Started(_)
    ));

    // notifycliententerview omitting client_is_streaming must NOT trigger 2s forget.
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=5 client_nickname=PeerNoFlag",
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(streams.get("s-omit").is_some());

    // Explicit client_is_streaming=0 on notifyclientupdated after omitted enterview DOES trigger forget.
    client.inject_stream_test_line(1, "notifyclientupdated clid=5 client_is_streaming=0");
    wait_for(|| streams.get("s-omit").is_none()).await;
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Stopped(StreamStoppedEvent {
            cause: StreamEndCause::Gone,
            reason: 0,
            ..
        })
    ));

    // Also verify explicit client_is_streaming=0 directly on notifycliententerview triggers forget.
    client.inject_stream_test_line(1, "notifystreamstarted id=s-zero clid=6 name=Zero mode=1");
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Started(_)
    ));
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=6 client_nickname=PeerZero client_is_streaming=0",
    );
    wait_for(|| streams.get("s-zero").is_none()).await;
    assert!(matches!(
        recv_within(&mut sub).await,
        StreamsEvent::Stopped(StreamStoppedEvent {
            cause: StreamEndCause::Gone,
            reason: 0,
            ..
        })
    ));
}

#[tokio::test]
async fn duplicate_join_request_from_accepted_viewer_is_ignored_until_closed() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(|client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!(
                                "notifystreamstarted id=pub-reconn clid=1 name=Reconn mode=1 return_code={rc}"
                            ),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=40 client_unique_identifier=uid-40 client_nickname=Viewer40",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new(&client, StreamsOptions::default());
    let mut main_sub = on_streams(&streams, ALL_STREAMS_EVENTS);
    let pub_stream = streams
        .publish(PublishOptions::new("Reconn"))
        .await
        .expect("published");
    let mut pub_sub = on_published(&pub_stream, ALL_PUBLISHED_EVENTS);

    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-reconn clid=40 msg=first is_remove=0",
    );
    let req1 = match recv_within(&mut pub_sub).await {
        PublishedStreamEvent::Request(req) => req,
        other => panic!("expected first Request, got {other:?}"),
    };
    let peer1 = req1.accept("v=0\r\nm=audio 9", "").await.expect("accept 1");
    let mut peer1_sub = on_peer(&peer1, ALL_PEER_EVENTS);
    assert_eq!(pub_stream.viewers().len(), 1);

    // JS parity: a repeat notifyjoinstreamrequest from an already-accepted viewer is ignored.
    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-reconn clid=40 msg=dup-while-open is_remove=0",
    );
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(!peer1.closed());
    assert_eq!(pub_stream.viewers().len(), 1);
    assert!(pub_sub.try_recv().is_err());

    // Once the peer closes locally, a subsequent join request IS delivered as a fresh request.
    peer1.close().await.unwrap();
    assert!(matches!(
        recv_within(&mut peer1_sub).await,
        PeerEvent::Closed(PeerClosed {
            cause: PeerCloseCause::Closed,
            reason: None,
        })
    ));
    assert!(pub_stream.viewers().is_empty());

    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-reconn clid=40 msg=second is_remove=0",
    );
    let req2 = match recv_within(&mut pub_sub).await {
        PublishedStreamEvent::Request(req) => req,
        other => panic!("expected second Request, got {other:?}"),
    };
    assert_eq!(req2.message(), "second");
    assert_eq!(req2.state(), JoinRequestState::Pending);

    // Late signaling from old session while req2 is pending is ignored without error.
    client.inject_stream_test_line(
        1,
        r#"notifystreamsignaling id=pub-reconn clid=40 json={"cmd":"iceCandidate","args":{"sdp":"stale","mid":"0","mLine":0}}"#,
    );
    // Duplicate join request while req2 is still Pending remains ignored.
    client.inject_stream_test_line(
        1,
        "notifyjoinstreamrequest id=pub-reconn clid=40 msg=dup is_remove=0",
    );
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(pub_sub.try_recv().is_err());

    let peer2 = req2.accept("v=0\r\nm=audio 9", "").await.expect("accept 2");
    assert!(!peer2.closed());
    assert_eq!(pub_stream.viewers().len(), 1);
    let mut peer2_sub = on_peer(&peer2, ALL_PEER_EVENTS);

    client.inject_stream_test_line(
        1,
        r#"notifystreamsignaling id=pub-reconn clid=40 json={"cmd":"answer","args":{"answer":"v=ans2"}}"#,
    );
    assert!(matches!(
        recv_within(&mut peer2_sub).await,
        PeerEvent::Answer(sdp) if sdp == "v=ans2"
    ));
    assert!(peer1_sub.try_recv().is_err());
    while let Ok(ev) = main_sub.try_recv() {
        assert!(
            !matches!(ev, StreamsEvent::Error(_)),
            "unexpected error: {ev:?}"
        );
    }
}

#[tokio::test]
async fn self_streaming_cleared_triggers_gone_grace_matching_js() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(|client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!(
                                "notifystreamstarted id=own-live clid=1 name=OwnLive mode=1 return_code={rc}"
                            ),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    client.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=1 client_nickname=Self client_is_streaming=1",
    );
    client.inject_stream_test_line(1, "channellistfinished");

    let streams = Streams::new_with_grace(
        &client,
        StreamsOptions::default(),
        Duration::from_millis(50),
    );
    let mut sub = on_streams(&streams, ALL_STREAMS_EVENTS);
    let pub_stream = streams
        .publish(PublishOptions::new("OwnLive"))
        .await
        .expect("published");
    wait_for(|| streams.get("own-live").is_some()).await;

    // Clearing client_is_streaming=0 on self triggers the 2s gone grace timer and ends the published stream with Gone (JS parity).
    client.inject_stream_test_line(1, "notifyclientupdated clid=1 client_is_streaming=0");
    wait_for(|| streams.get("own-live").is_none()).await;
    assert!(pub_stream.ended());
    assert!(!streams.test_has_published("own-live"));

    let mut saw_gone = false;
    while let Ok(ev) = sub.try_recv() {
        if matches!(
            ev,
            StreamsEvent::Stopped(StreamStoppedEvent {
                ref info,
                cause: StreamEndCause::Gone,
                reason: 0,
            }) if info.id == "own-live"
        ) {
            saw_gone = true;
            break;
        }
    }
    assert!(saw_gone);
}

#[tokio::test]
async fn step7_js_parity_family_per_event_buffers_publish_drop_reset_and_warnings() {
    // 1. StreamsUnsupportedError carries ServerFamily and matches JS Display text.
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(&client, Arc::clone(&sent), default_responder());
    let streams = Streams::new(&client, StreamsOptions::default());
    let err = streams.publish(PublishOptions::new("X")).await.unwrap_err();
    match err {
        StreamError::Unsupported(u) => {
            assert_eq!(u.family, crate::ServerFamily::Unknown);
            assert!(u.to_string().contains("this is an unknown server"));
        }
        other => panic!("expected Unsupported, got {other:?}"),
    }

    client.inject_stream_test_line(1, "initserver aclid=1 virtualserver_version=3.13.8");
    client.set_stream_test_connected(1);
    let err_ts3 = streams.publish(PublishOptions::new("X")).await.unwrap_err();
    match err_ts3 {
        StreamError::Unsupported(u) => {
            assert_eq!(u.family, crate::ServerFamily::Ts3);
            assert!(u.to_string().contains("this is ts3 (3.13.8)"));
        }
        other => panic!("expected Unsupported, got {other:?}"),
    }
    streams.dispose();

    // 2. Per-event subscription on PeerEventName::Closed does NOT drain buffered Candidate events,
    //    StreamView::close() leaves, and disconnect clears closed_views AFTER ending views.
    let (client2, sent2) = setup_connected_p2p_client(1);
    let streams2 = Streams::new(&client2, StreamsOptions::default());
    client2.inject_stream_test_line(1, "notifystreamstarted id=s-buf clid=5 name=Buf mode=1");
    wait_for(|| streams2.get("s-buf").is_some()).await;
    let s2 = streams2.clone();
    let w = tokio::spawn(async move { s2.watch("s-buf", WatchOptions::default()).await });
    wait_for(|| {
        sent2
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("joinstreamrequest id=s-buf"))
    })
    .await;
    client2.inject_stream_test_line(
        1,
        r#"notifystreamsignaling id=s-buf clid=5 json={"cmd":"iceCandidate","args":{"sdp":"cand-1","mid":"0","mLine":0}}"#,
    );
    client2.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=s-buf clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let view = w.await.unwrap().unwrap();
    // Listen ONLY to Closed first; Candidate must remain buffered until a Candidate listener attaches.
    let mut closed_sub = on_peer(&view, &[PeerEventName::Closed]);
    assert!(closed_sub.try_recv().is_err());
    let mut cand_sub = on_peer(&view, &[PeerEventName::Candidate]);
    assert!(matches!(
        recv_within(&mut cand_sub).await,
        PeerEvent::Candidate(IceCandidate { candidate, .. }) if candidate == "cand-1"
    ));

    // Disconnect clears closed_views AFTER ending views so closed_views is empty.
    client2.trigger_stream_test_disconnect(None);
    assert!(matches!(
        recv_within(&mut closed_sub).await,
        PeerEvent::Closed(PeerClosed {
            cause: PeerCloseCause::Disconnected,
            reason: None,
        })
    ));
    assert!(!streams2.test_has_closed_views());

    // 3. PublishGuard stops an orphaned stream if the publish() future is dropped mid-await.
    let client3 = make_client();
    let sent3 = Arc::new(Mutex::new(Vec::new()));
    let setup_rc = Arc::new(Mutex::new(None::<i32>));
    let setup_rc_ref = Arc::clone(&setup_rc);
    install_mock_server(
        &client3,
        Arc::clone(&sent3),
        Arc::new(move |client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            let setup_rc_ref = Arc::clone(&setup_rc_ref);
            Box::pin(async move {
                if cmd == "setupstream" {
                    *setup_rc_ref.lock().unwrap() = Some(rc);
                } else {
                    tokio::spawn(async move {
                        client.resolve_stream_test_rc(rc, None);
                    });
                }
                Ok(())
            })
        }),
    );
    client3.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client3.set_stream_test_connected(1);
    let streams3 = Streams::new(&client3, StreamsOptions::default());
    {
        let pub_fut = streams3.publish(PublishOptions::new("Dropped"));
        tokio::select! {
            _ = pub_fut => panic!("publish should not resolve before server replies"),
            _ = wait_for(|| setup_rc.lock().unwrap().is_some()) => {}
        }
    }
    let rc = setup_rc.lock().unwrap().unwrap();
    client3.inject_stream_test_line(
        1,
        &format!("notifystreamstarted id=drop-orphan clid=1 name=Dropped mode=1 return_code={rc}"),
    );
    client3.resolve_stream_test_rc(rc, None);
    wait_for(|| {
        sent3
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("stopstream id=drop-orphan"))
    })
    .await;

    // 4. JoinRequest lowercase state message & ViewerPeer::send_offer warns even when closed.
    let (client4, _sent4) = setup_connected_p2p_client(1);
    client4.inject_stream_test_line(
        1,
        "channellist cid=1 pid=0 channel_order=0 channel_name=Default",
    );
    client4.inject_stream_test_line(
        1,
        "notifycliententerview cid=1 clid=40 client_unique_identifier=u-40 client_nickname=V40",
    );
    client4.inject_stream_test_line(1, "channellistfinished");
    let streams4 = Streams::new(&client4, StreamsOptions::default());
    let mut warn_sub = on_streams(&streams4, &[StreamsEventName::Warning]);
    let pub4 = streams4.test_adopt_published(StreamInfo {
        id: "p4".into(),
        client_id: 1,
        name: "P4".into(),
        source: Some(StreamSource::Screen),
        audio: false,
        bitrate: Some(1_500_000),
        accessibility: Some(StreamAccessibility::Public),
        transport: Some(StreamTransport::P2p),
        viewer_limit: Some(0),
        viewers: Some(0),
    });
    let mut pub4_sub = on_published(&pub4, ALL_PUBLISHED_EVENTS);
    client4.inject_stream_test_line(1, "notifyjoinstreamrequest id=p4 clid=40 msg= is_remove=0");
    let req = match recv_within(&mut pub4_sub).await {
        PublishedStreamEvent::Request(r) => r,
        other => panic!("expected Request, got {other:?}"),
    };
    let peer = req.accept("v=0\r\nm=audio 9", "").await.unwrap();
    let again_err = req.deny("late").await.unwrap_err();
    assert!(
        again_err
            .to_string()
            .contains("the request cannot be answered: it is accepted"),
        "unexpected error: {again_err}"
    );
    peer.close().await.unwrap();
    let closed_offer_err = peer.send_offer("v=0\r\nm=video 9").await.unwrap_err();
    assert!(closed_offer_err.to_string().contains("the peer is closed"));
    assert!(matches!(
        recv_within(&mut warn_sub).await,
        StreamsEvent::Warning(StreamWarning {
            code: StreamWarningCode::OfferWithoutAudio,
            ..
        })
    ));
}

#[tokio::test]
async fn started_listener_can_query_streams_list_and_get_during_publish_without_deadlock() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(|client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!(
                                "notifystreamstarted id=s-nodl clid=1 name=NoDeadlock mode=1 return_code={rc}"
                            ),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let seen_in_listener = Arc::new(Mutex::new(Vec::<String>::new()));
    let streams_for_cb = streams.clone();
    let seen_for_cb = Arc::clone(&seen_in_listener);
    let _unsub = streams.on(StreamsEventName::Started, move |ev| {
        if let StreamsEvent::Started(info) = ev {
            // Re-entrant calls into `streams.list()` and `streams.get()` must not deadlock.
            let list = streams_for_cb.list();
            let got = streams_for_cb.get(&info.id);
            if list.iter().any(|s| s.id == info.id) && got.is_some() {
                seen_for_cb.lock().unwrap().push(info.id);
            }
        }
    });

    // 1. Directly exercise `adopt()`'s own Started emission path (stream not yet in `infos`).
    let direct = streams.test_adopt_published(StreamInfo {
        id: "s-adopt".into(),
        client_id: 1,
        name: "DirectAdopt".into(),
        source: Some(StreamSource::Screen),
        audio: false,
        bitrate: Some(1_500_000),
        accessibility: Some(StreamAccessibility::Public),
        transport: Some(StreamTransport::P2p),
        viewer_limit: Some(0),
        viewers: Some(0),
    });

    // 2. Full `publish()` flow with re-entrant `Started` listener.
    let published = tokio::time::timeout(
        Duration::from_secs(2),
        streams.publish(PublishOptions::new("NoDeadlock")),
    )
    .await
    .expect("publish must not deadlock when Started listener queries streams")
    .expect("publish ok");

    assert_eq!(
        *seen_in_listener.lock().unwrap(),
        vec!["s-adopt".to_string(), published.id().to_string()]
    );
    direct.stop(0).await.unwrap();
    published.stop(0).await.unwrap();
    streams.dispose();
}

#[tokio::test]
async fn watch_validation_order_matches_js_exactly() {
    // Order: assert_usable -> known -> transport -> watching -> abort -> payload size.
    let (client, sent) = setup_connected_p2p_client(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let aborted = AbortSignal::new();
    aborted.abort_with_reason("stop-now");
    let huge_msg = "x".repeat(super::errors::MAX_COMMAND_LINE_BYTES + 100);

    // 1. Unknown id beats pre-aborted signal and oversized payload.
    assert!(matches!(
        streams
            .watch(
                "unknown-id",
                WatchOptions {
                    message: huge_msg.clone(),
                    abort: Some(aborted.clone()),
                    ..Default::default()
                },
            )
            .await,
        Err(StreamError::Ended(StreamEndedError { ref stream_id, .. })) if stream_id == "unknown-id"
    ));

    // 2. Non-P2P transport beats pre-aborted signal and oversized payload.
    client.inject_stream_test_line(1, "notifystreamstarted id=s-sfu clid=5 name=SFU mode=2");
    wait_for(|| streams.get("s-sfu").is_some()).await;
    assert!(matches!(
        streams
            .watch(
                "s-sfu",
                WatchOptions {
                    message: huge_msg.clone(),
                    abort: Some(aborted.clone()),
                    ..Default::default()
                },
            )
            .await,
        Err(StreamError::TransportUnsupported(
            StreamTransportUnsupportedError { transport: 2, .. }
        ))
    ));

    // 3. Already watching beats BOTH pre-aborted signal AND oversized payload!
    client.inject_stream_test_line(1, "notifystreamstarted id=s-live clid=5 name=Live mode=1");
    wait_for(|| streams.get("s-live").is_some()).await;
    let s2 = streams.clone();
    let w1 = tokio::spawn(async move { s2.watch("s-live", WatchOptions::default()).await });
    wait_for(|| {
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("joinstreamrequest id=s-live"))
    })
    .await;
    client.inject_stream_test_line(
        1,
        "notifyrespondjoinstreamrequest id=s-live clid=5 decision=1 offer=v=0\\r\\nm=audio\\s9 msg=",
    );
    let _view = w1.await.unwrap().expect("initial watch ok");

    let dup_err = streams
        .watch(
            "s-live",
            WatchOptions {
                message: huge_msg.clone(),
                abort: Some(aborted.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        dup_err
            .to_string()
            .contains("already watching stream s-live"),
        "expected already-watching error before abort/payload checks, got: {dup_err}"
    );

    // 4. Pre-aborted signal beats oversized payload (and preserves reason).
    client.inject_stream_test_line(1, "notifystreamstarted id=s-next clid=5 name=Next mode=1");
    wait_for(|| streams.get("s-next").is_some()).await;
    let abort_err = streams
        .watch(
            "s-next",
            WatchOptions {
                message: huge_msg.clone(),
                abort: Some(aborted.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        abort_err,
        StreamError::Aborted(Some(ref r)) if r == "stop-now"
    ));

    // 5. Oversized payload fails with PayloadTooLarge without sending.
    let sent_before = sent.lock().unwrap().len();
    let size_err = streams
        .watch(
            "s-next",
            WatchOptions {
                message: huge_msg,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(size_err, StreamError::PayloadTooLarge(_)));
    assert_eq!(sent.lock().unwrap().len(), sent_before);

    // 6. Disposed beats unknown id.
    streams.dispose();
    assert!(matches!(
        streams.watch("unknown-id", WatchOptions::default()).await,
        Err(StreamError::Disposed)
    ));
}

#[tokio::test]
async fn abort_signal_reason_is_preserved_across_publish_watch_and_command_options() {
    let (client, _sent) = setup_connected_p2p_client(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    // Pre-aborted publish with explicit reason vs without reason.
    let with_reason = AbortSignal::new();
    with_reason.abort_with_reason("caller cancelled");
    let mut opts = PublishOptions::new("Demo");
    opts.abort = Some(with_reason.clone());
    let err = streams.publish(opts).await.unwrap_err();
    assert!(matches!(
        err,
        StreamError::Aborted(Some(ref r)) if r == "caller cancelled"
    ));
    assert_eq!(err.to_string(), "caller cancelled");

    let no_reason = AbortSignal::new();
    no_reason.abort();
    let mut opts_no_reason = PublishOptions::new("Demo");
    opts_no_reason.abort = Some(no_reason);
    let err_no_reason = streams.publish(opts_no_reason).await.unwrap_err();
    assert!(matches!(err_no_reason, StreamError::Aborted(None)));
    assert_eq!(err_no_reason.to_string(), "operation aborted");

    // Pre-aborted CommandOptions on stop_with_options preserves reason.
    let pub_stream = streams.test_adopt_published(StreamInfo {
        id: "p-abort".into(),
        client_id: 1,
        name: "P".into(),
        source: Some(StreamSource::Screen),
        audio: false,
        bitrate: Some(1_500_000),
        accessibility: Some(StreamAccessibility::Public),
        transport: Some(StreamTransport::P2p),
        viewer_limit: Some(0),
        viewers: Some(0),
    });
    let stop_err = pub_stream
        .stop_with_options(&StreamStopOptions {
            reason: 0,
            command: crate::CommandOptions {
                signal: Some(with_reason),
                ..Default::default()
            },
        })
        .await
        .unwrap_err();
    assert!(matches!(
        stop_err,
        StreamError::Aborted(Some(ref r)) if r == "caller cancelled"
    ));
    streams.dispose();
}

#[tokio::test]
async fn operates_on_custom_streams_client_without_view_and_detaches_five_hooks_on_dispose() {
    use crate::core::command::{CommandExecutor, CommandOptions, CommandRequest};
    use crate::core::types::EventHandler;
    use crate::{
        ClientID, ClientInfo, ClientStatus, Event, EventName, ServerCapabilities, Unsubscribe,
    };

    type ListenerMap = HashMap<EventName, Vec<(u64, EventHandler)>>;

    struct FakeStreamsClient {
        status: Mutex<ClientStatus>,
        client_id: ClientID,
        caps: ServerCapabilities,
        listeners: Arc<Mutex<ListenerMap>>,
        next_id: Mutex<u64>,
        sent: Mutex<Vec<CommandRequest>>,
    }

    impl FakeStreamsClient {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                status: Mutex::new(ClientStatus::Connected),
                client_id: 1,
                caps: ServerCapabilities {
                    family: crate::ServerFamily::Ts6,
                    version: "6.0.0-beta13.1".to_string(),
                    uid_algorithm: crate::UidAlgorithm::Sha256,
                    extensions: vec![crate::client::capabilities::STREAM_P2P_EXTENSION.to_string()],
                    ..Default::default()
                },
                listeners: Arc::new(Mutex::new(HashMap::new())),
                next_id: Mutex::new(1),
                sent: Mutex::new(Vec::new()),
            })
        }

        fn emit(&self, name: EventName, event: Event) {
            let handlers: Vec<EventHandler> = self
                .listeners
                .lock()
                .unwrap()
                .get(&name)
                .map(|list| list.iter().map(|(_, h)| Arc::clone(h)).collect())
                .unwrap_or_default();
            for h in handlers {
                h(event.clone());
            }
        }

        fn listener_count(&self, name: EventName) -> usize {
            self.listeners
                .lock()
                .unwrap()
                .get(&name)
                .map_or(0, Vec::len)
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeStreamsClient {
        async fn send(
            &self,
            request: CommandRequest,
            _options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let cmd = request.command.clone();
            self.sent.lock().unwrap().push(request);
            match cmd.as_str() {
                "setupstream" => {
                    let mut row = HashMap::new();
                    row.insert("id".to_string(), "fake-stream-1".to_string());
                    row.insert("clid".to_string(), "1".to_string());
                    row.insert("name".to_string(), "mine".to_string());
                    row.insert("mode".to_string(), "1".to_string());
                    Ok(vec![row])
                }
                "clientgetuidfromclid" => {
                    let mut row = HashMap::new();
                    row.insert("clid".to_string(), "9".to_string());
                    row.insert("cluid".to_string(), "uid-from-server".to_string());
                    row.insert("nickname".to_string(), "Viewer9".to_string());
                    Ok(vec![row])
                }
                _ => Ok(Vec::new()),
            }
        }
    }

    impl StreamsClient for FakeStreamsClient {
        fn status(&self) -> ClientStatus {
            *self.status.lock().unwrap()
        }

        fn client_id(&self) -> ClientID {
            self.client_id
        }

        fn server_capabilities(&self) -> ServerCapabilities {
            self.caps.clone()
        }

        // Deliberately inherit default `view() -> None` to mirror JS `StreamsClient` without view.

        fn on(&self, event: EventName, listener: EventHandler) -> Unsubscribe {
            let id = {
                let mut next = self.next_id.lock().unwrap();
                let id = *next;
                *next += 1;
                id
            };
            self.listeners
                .lock()
                .unwrap()
                .entry(event)
                .or_default()
                .push((id, listener));
            let listeners = Arc::clone(&self.listeners);
            Unsubscribe::from_fn(move || {
                if let Some(list) = listeners.lock().unwrap().get_mut(&event) {
                    list.retain(|(entry_id, _)| *entry_id != id);
                }
            })
        }
    }

    let fake = FakeStreamsClient::new();
    let streams = Streams::from_client(fake.clone(), StreamsOptions::default());

    // Exactly the 5 JS events are hooked, and no others.
    let expected_hooks = [
        EventName::Notification,
        EventName::ClientEnter,
        EventName::ClientUpdated,
        EventName::ClientLeave,
        EventName::Disconnected,
    ];
    for name in expected_hooks {
        assert_eq!(fake.listener_count(name), 1, "expected 1 hook on {name:?}");
    }
    assert_eq!(fake.listeners.lock().unwrap().len(), 5);

    // Does not ask about itself or while status != Connected (matches JS streams.test.ts).
    fake.emit(
        EventName::ClientEnter,
        Event::ClientEnter(Box::new(crate::ClientEnterEvent {
            client: ClientInfo {
                id: 1,
                is_streaming: Some(true),
                ..Default::default()
            },
            from_channel_id: None,
            reason_id: None,
        })),
    );
    *fake.status.lock().unwrap() = ClientStatus::Connecting;
    fake.emit(
        EventName::ClientEnter,
        Event::ClientEnter(Box::new(crate::ClientEnterEvent {
            client: ClientInfo {
                id: 5,
                is_streaming: Some(true),
                ..Default::default()
            },
            from_channel_id: None,
            reason_id: None,
        })),
    );
    tokio::task::yield_now().await;
    assert!(fake.sent.lock().unwrap().is_empty());

    // Discovery via clientEnter works once connected, even without a view.
    *fake.status.lock().unwrap() = ClientStatus::Connected;
    fake.emit(
        EventName::ClientEnter,
        Event::ClientEnter(Box::new(crate::ClientEnterEvent {
            client: ClientInfo {
                id: 5,
                is_streaming: Some(true),
                ..Default::default()
            },
            from_channel_id: None,
            reason_id: None,
        })),
    );
    wait_for(|| {
        fake.sent
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.command == "requeststreaminfo")
    })
    .await;

    // Publishing sends setupstream with voice ResponseSpec attached, and join requests look up
    // viewer identity via clientgetuidfromclid because view() is None.
    let pub_stream = streams
        .publish(PublishOptions::new("mine"))
        .await
        .expect("publish ok");
    {
        let sent = fake.sent.lock().unwrap();
        let setup_req = sent
            .iter()
            .find(|r| r.command == "setupstream")
            .expect("setupstream sent");
        assert!(crate::core::command::get_voice_response(setup_req).is_some());
    }

    let mut pub_sub = on_published(&pub_stream, &[PublishedStreamEventName::Request]);
    let mut join_params = HashMap::new();
    join_params.insert("id".to_string(), pub_stream.id().to_string());
    join_params.insert("clid".to_string(), "9".to_string());
    join_params.insert("msg".to_string(), "hi".to_string());
    join_params.insert("is_remove".to_string(), "0".to_string());
    fake.emit(
        EventName::Notification,
        Event::Notification(crate::NotificationEvent {
            name: StreamNotificationName::JoinStreamRequest
                .as_str()
                .to_string(),
            params: join_params,
        }),
    );
    let req = match recv_within(&mut pub_sub).await {
        PublishedStreamEvent::Request(r) => r,
        other => panic!("expected Request, got {other:?}"),
    };
    assert_eq!(req.viewer().client_id, 9);
    assert_eq!(req.viewer().uid.as_deref(), Some("uid-from-server"));
    assert_eq!(req.viewer().nickname.as_deref(), Some("Viewer9"));

    // dispose() removes all 5 hooks cleanly.
    streams.dispose();
    for name in expected_hooks {
        assert_eq!(
            fake.listener_count(name),
            0,
            "expected hook on {name:?} removed after dispose"
        );
    }
}

#[tokio::test]
async fn panicking_streams_listener_does_not_stop_sibling_listeners() {
    let (client, _sent) = setup_connected_p2p_client(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let _bad = streams.on(StreamsEventName::Started, |_| {
        panic!("listener boom");
    });
    let seen_cb = Arc::clone(&seen);
    let _good = streams.on(StreamsEventName::Started, move |ev| {
        if let StreamsEvent::Started(info) = ev {
            seen_cb.lock().unwrap().push(info.id);
        }
    });

    client.inject_stream_test_line(1, "notifystreamstarted id=s-panic clid=5 name=Ok mode=1");
    wait_for(|| !seen.lock().unwrap().is_empty()).await;
    assert_eq!(*seen.lock().unwrap(), vec!["s-panic".to_string()]);
    // Let the asynchronously spawned panic task finish unwinding.
    tokio::task::yield_now().await;
    streams.dispose();
}

#[tokio::test]
async fn forget_and_advance_do_not_panic_outside_tokio_runtime() {
    let client = make_client();
    let sent = Arc::new(Mutex::new(Vec::new()));
    install_mock_server(
        &client,
        Arc::clone(&sent),
        Arc::new(|client, cmd, rc, _line| {
            let cmd = cmd.to_string();
            Box::pin(async move {
                tokio::spawn(async move {
                    if cmd == "setupstream" {
                        client.inject_stream_test_line(
                            1,
                            &format!(
                                "notifystreamstarted id=own-sync clid=1 name=SyncPub mode=1 return_code={rc}"
                            ),
                        );
                    }
                    client.resolve_stream_test_rc(rc, None);
                });
                Ok(())
            })
        }),
    );
    client.inject_stream_test_line(
        1,
        "initserver aclid=1 virtualserver_version=6.0.0 virtualserver_capability_extensions=STREAM_P2P",
    );
    client.set_stream_test_connected(1);
    let streams = Streams::new(&client, StreamsOptions::default());

    let pub_stream = streams
        .publish(PublishOptions::new("SyncPub"))
        .await
        .expect("publish stream");
    let pub_id = pub_stream.id().to_string();
    let requests = Arc::new(Mutex::new(Vec::<i32>::new()));
    let requests_cb = Arc::clone(&requests);
    let _sub = pub_stream.on(PublishedStreamEventName::Request, move |ev| {
        if let PublishedStreamEvent::Request(req) = ev {
            requests_cb.lock().unwrap().push(req.viewer().client_id);
        }
    });

    // Trigger remote stream announcement, then run synchronous notification callbacks on a plain
    // OS thread with no Tokio runtime context so both `forget()` and `advance()` execute outside Tokio.
    client.inject_stream_test_line(1, "notifystreamstarted id=s-sync clid=5 name=Sync mode=1");
    wait_for(|| streams.get("s-sync").is_some()).await;

    let client_bg = Arc::clone(&client);
    std::thread::spawn(move || {
        // 1. `clientLeave` triggers `forget()` on a thread with no Tokio runtime.
        client_bg
            .inject_stream_test_line(1, "notifyclientleftview cfid=1 ctid=0 reasonid=8 clid=5");
        // 2. Join request from unknown viewer clid=99 triggers `advance()` async lookup outside Tokio.
        client_bg.inject_stream_test_line(
            1,
            &format!("notifyjoinstreamrequest id={pub_id} clid=99 msg=hi is_remove=0"),
        );
    })
    .join()
    .expect("sync notification callbacks must not panic outside Tokio runtime");

    wait_for(|| !requests.lock().unwrap().is_empty()).await;
    assert_eq!(*requests.lock().unwrap(), vec![99]);
    streams.dispose();
}
