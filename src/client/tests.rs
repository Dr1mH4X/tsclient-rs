use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::command::parse_command;
use crate::transfer::FtNotification;
use crate::transport::PacketType;

use super::commands::exec_command_parts;
use super::events::{
    MAX_QUEUED_RAW_NOTIFICATIONS, MAX_QUEUED_SERIAL_EVENTS, SerialEventHandler,
    SerialRawNotificationHandler,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;

impl Client {
    pub(crate) fn process_packet_for_test(&self, sender: &PacketSender, p: Packet) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.process_packet(sender, p);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "open-protocol"))]
    pub(crate) fn install_open_protocol_test_transport(&self, seen_cmds: Arc<Mutex<Vec<String>>>) {
        let inner = Arc::downgrade(&self.inner);
        *self.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            seen_cmds.lock().unwrap().push(line.clone());
            let rc = line.split("return_code=").last().unwrap().parse().unwrap();
            if let Some(inner) = inner.upgrade() {
                inner.lock().unwrap().cmd_track.resolve(rc, None);
            }
            Box::pin(async { Ok(()) })
        });
    }

    #[cfg(all(test, feature = "open-protocol"))]
    pub(crate) fn inject_open_protocol_test_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn install_stream_test_handler<F>(&self, handler: F)
    where
        F: Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        *self.final_cmd_handler.lock().unwrap() = Arc::new(handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn inject_stream_test_line(&self, clid: i32, line: &str) {
        let sender = self.handler.lock().unwrap().create_packet_sender();
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            if line.trim_start().starts_with("initserver")
                && inner.status == ClientStatus::Disconnected
            {
                inner.status = ClientStatus::Connecting;
            }
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.defer_events = true;
            inner.handle_command_lines(line, &sender);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn set_stream_test_connected(&self, clid: i32) {
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.view.read().unwrap().status() == ViewStatus::Empty {
                inner.view.write().unwrap().reset();
            }
            inner.crypt.crypto_init_complete = true;
            inner.clid = clid;
            inner.view.write().unwrap().set_self_id(clid);
            inner.cmd_track.signal_welcome_complete();
            inner.defer_events = true;
            inner.mark_connected();
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn trigger_stream_test_disconnect(&self, err: Option<Error>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner
                .cmd_track
                .reset(err.clone().unwrap_or(Error::NotConnected));
            inner.defer_events = true;
            inner.handle_connection_closed(err);
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn trigger_stream_test_overflow(&self) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.defer_events = true;
            inner.dispatch_event(Event::NotificationOverflow {
                queue: "raw_notification".to_string(),
            });
        }
        Self::flush_deferred_events(&self.inner, &self.final_event_handler);
    }

    #[cfg(all(test, feature = "stream"))]
    pub(crate) fn resolve_stream_test_rc(&self, rc: i32, err: Option<Error>) {
        self.inner.lock().unwrap().cmd_track.resolve(rc, err);
    }
}

fn client_updated_event(id: i32) -> ClientUpdatedEvent {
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

#[tokio::test]
async fn timed_out_transfer_wait_unregisters_its_sender() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let (cftid, mut receiver) = client.inner.lock().unwrap().ft_track.register();
    assert!(matches!(
        client
            .wait_file_transfer(cftid, &mut receiver, Duration::ZERO)
            .await,
        Err(Error::FileTransferTimeout)
    ));
    assert_eq!(
        receiver.try_recv().unwrap_err(),
        oneshot::error::TryRecvError::Closed
    );

    let (next_id, mut next_receiver) = client.inner.lock().unwrap().ft_track.register();
    client.inner.lock().unwrap().ft_track.notify(
        cftid,
        FtNotification::Status(FileTransferStatusInfo {
            client_file_transfer_id: cftid,
            status: 1,
            message: String::new(),
        }),
    );
    assert_eq!(
        next_receiver.try_recv().unwrap_err(),
        oneshot::error::TryRecvError::Empty
    );
    client.inner.lock().unwrap().ft_track.notify(
        next_id,
        FtNotification::Status(FileTransferStatusInfo {
            client_file_transfer_id: next_id,
            status: 2,
            message: String::new(),
        }),
    );
    let notification = client
        .wait_file_transfer(next_id, &mut next_receiver, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(matches!(notification, FtNotification::Status(info) if info.status == 2));
}

#[test]
fn live_view_ignores_channellist_and_tracks_enter_and_update() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write().unwrap();
        view.reset();
        view.collect_channel(ChannelInfo {
            id: 7,
            name: "Live".to_string(),
            ..ChannelInfo::default()
        });
        view.finish();
    }

    let rev_after_live = client.view_revision();
    client.inner.lock().unwrap().handle_command_str(
        "notifycliententerview cfid=0 ctid=42 reasonid=0 clid=7 client_nickname=Alice \
         client_unique_identifier=uid client_type=0",
        &sender,
    );
    assert_eq!(client.client(7).expect("client").nickname, "Alice");
    let rev_after_enter = client.view_revision();
    assert!(rev_after_enter > rev_after_live);

    client
        .inner
        .lock()
        .unwrap()
        .handle_command_str("notifyclientupdated clid=7 client_nickname=Alicia", &sender);
    assert_eq!(client.client(7).expect("client").nickname, "Alicia");
    let rev_after_update = client.view_revision();
    assert!(rev_after_update > rev_after_enter);

    // A channellist row arriving in Live must be ignored: it must not touch the tree or advance the revision.
    client.inner.lock().unwrap().handle_command_str(
        "channellist cid=7 pid=0 channel_order=0 channel_name=Stale",
        &sender,
    );
    assert_eq!(client.channel(7).expect("channel").name, "Live");
    assert_eq!(client.view_revision(), rev_after_update);
}

#[tokio::test]
async fn view_waits_for_the_welcome_to_finish() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    assert_eq!(client.view_status(), ViewStatus::Empty);
    assert!(client.channels().is_empty());

    client.reset_for_connect();
    assert_eq!(client.view_status(), ViewStatus::Loading);
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
    }

    let waiter_client = Arc::clone(&client);
    let waiter = tokio::spawn(async move { waiter_client.wait_view_ready(None).await });
    tokio::task::yield_now().await;

    client.inner.lock().unwrap().handle_command_lines(
        "channellist cid=1 pid=0 channel_order=0 channel_name=Lobby",
        &sender,
    );
    // The channel tree is not exposed before the welcome stream finishes and the state is still Loading.
    assert_eq!(client.view_status(), ViewStatus::Loading);
    assert!(client.channels().is_empty());

    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("channellistfinished", &sender);
    waiter.await.expect("waiter task").expect("view ready");

    assert_eq!(client.view_status(), ViewStatus::Live);
    assert_eq!(client.channels().len(), 1);
    assert_eq!(client.channels()[0].name, "Lobby");
}

#[tokio::test]
async fn cancelled_waits_take_their_wakers_back() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    client.inner.lock().unwrap().status = ClientStatus::Connecting;
    let view_waiters = || client.view.read().unwrap().waiter_count();

    let signal = AbortSignal::new();
    let mut fut = Box::pin(client.wait_view_ready(Some(&signal)));
    poll_once(fut.as_mut()).await;
    assert_eq!(view_waiters(), 1);
    signal.abort();
    fut.await.expect_err("aborted");
    assert_eq!(view_waiters(), 0);
    // An already cancelled signal rejects immediately and does not change Empty.
    client
        .wait_view_ready(Some(&signal))
        .await
        .expect_err("already aborted");
    assert_eq!(client.view_status(), ViewStatus::Empty);

    let mut fut = Box::pin(client.wait_view_ready(None));
    poll_once(fut.as_mut()).await;
    assert_eq!(view_waiters(), 1);
    drop(fut);
    assert_eq!(view_waiters(), 0);

    let mut fut = Box::pin(client.wait_connected(None));
    poll_once(fut.as_mut()).await;
    assert_eq!(client.inner.lock().unwrap().connected_wakers.len(), 1);
    drop(fut);
    assert_eq!(client.inner.lock().unwrap().connected_wakers.len(), 0);
}

/// Poll `fut` exactly once, so a wait registers its waker without being
/// driven to completion.
async fn poll_once<F: Future>(mut fut: Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        let _ = fut.as_mut().poll(cx);
        std::task::Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn client_updates_and_group_events_follow_view_store_rules() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.view.write().unwrap().finish();
    }
    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_servergroups=6",
        &sender,
    );

    let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
    let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_client_updated(Arc::new(move |event| {
        if let Event::ClientUpdated(ev) = event {
            let _ = updated_tx.send(ev);
        }
    }));
    client.on_client_server_group_added(Arc::new(move |event| {
        if let Event::ClientServerGroupAdded(ev) = event {
            let _ = sg_tx.send(ev);
        }
    }));

    // 1. A known client update refreshes the roster and dispatches an event with current set.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=7 client_input_muted=1", &sender);
    let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("client updated event")
        .unwrap();
    assert_eq!(ev1.id, 7);
    assert_eq!(ev1.changes.input_muted, Patch::Set(true));
    let cur = ev1.current.expect("merged current");
    assert_eq!(cur.nickname, "Alice");
    assert_eq!(cur.input_muted, Some(true));

    // 2. notifyservergroupclientadded only dispatches the typed event and does not rewrite roster server_groups.
    let rev_before_sg = client.view_revision();
    client.inner.lock().unwrap().handle_command_lines(
        "notifyservergroupclientadded clid=7 sgid=8 name=Alice cluid=u7=",
        &sender,
    );
    let sg = tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
        .await
        .expect("server group event")
        .unwrap();
    assert_eq!(sg.client_id, 7);
    assert_eq!(sg.group_id, 8);
    assert_eq!(
        client.client(7).unwrap().server_groups.as_deref(),
        Some(&[6][..])
    );
    assert_eq!(client.view_revision(), rev_before_sg);

    // 3. An unknown client update does not insert or advance the revision, but still dispatches with current=None.
    let rev_before_unknown = client.view_revision();
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=99 client_input_muted=1", &sender);
    let ev_unknown = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("unknown client updated event")
        .unwrap();
    assert_eq!(ev_unknown.id, 99);
    assert_eq!(ev_unknown.changes.input_muted, Patch::Set(true));
    assert!(ev_unknown.current.is_none());
    assert!(client.client(99).is_none());
    assert_eq!(client.view_revision(), rev_before_unknown);
}

#[tokio::test]
async fn notifyclientupdated_updates_avatar_hash_and_skips_raw_notification() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.view.write().unwrap().finish();
    }
    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_flag_avatar=",
        &sender,
    );
    assert_eq!(client.client(7).unwrap().avatar_hash, None);

    let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_client_updated(Arc::new(move |event| {
        if let Event::ClientUpdated(ev) = event {
            let _ = updated_tx.send(ev);
        }
    }));
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    // 1. avatar_hash is added.
    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientupdated clid=7 client_flag_avatar=hash_one",
        &sender,
    );
    let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar added event timeout")
        .unwrap();
    assert_eq!(ev1.changes.avatar_hash, Patch::Set("hash_one".to_string()));
    assert_eq!(
        ev1.current.unwrap().avatar_hash.as_deref(),
        Some("hash_one")
    );

    // 2. A nickname-only update without client_flag_avatar -> Patch::Unchanged, keeping the old avatar_hash.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=7 client_nickname=Alice2", &sender);
    let ev2 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("nickname update event timeout")
        .unwrap();
    assert_eq!(ev2.changes.avatar_hash, Patch::Unchanged);
    let cur2 = ev2.current.unwrap();
    assert_eq!(cur2.nickname, "Alice2");
    assert_eq!(cur2.avatar_hash.as_deref(), Some("hash_one"));

    // 3. avatar_hash changes.
    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientupdated clid=7 client_flag_avatar=hash_two",
        &sender,
    );
    let ev3 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar changed event timeout")
        .unwrap();
    assert_eq!(ev3.changes.avatar_hash, Patch::Set("hash_two".to_string()));
    assert_eq!(
        ev3.current.unwrap().avatar_hash.as_deref(),
        Some("hash_two")
    );

    // 4. An empty client_flag_avatar= produces Patch::Clear and clears to None explicitly.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=7 client_flag_avatar=", &sender);
    let ev4 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar cleared event timeout")
        .unwrap();
    assert_eq!(ev4.changes.avatar_hash, Patch::Clear);
    assert_eq!(ev4.current.unwrap().avatar_hash, None);
    assert_eq!(client.client(7).unwrap().avatar_hash, None);

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(raw_rx.try_recv().is_err());
}

#[tokio::test]
async fn server_group_notifications_in_either_order_agree_with_invoker_groups() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.view.write().unwrap().finish();
    }

    let (msg_tx, mut msg_rx) = tokio::sync::mpsc::unbounded_channel();
    let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_text_message(Arc::new(move |ev| {
        if let Event::TextMessage(msg) = ev {
            let _ = msg_tx.send(msg.invoker_groups);
        }
    }));
    let sg_tx2 = sg_tx.clone();
    client.on_client_server_group_added(Arc::new(move |ev| {
        if let Event::ClientServerGroupAdded(g) = ev {
            let _ = sg_tx.send(("add", g.group_id));
        }
    }));
    client.on_client_server_group_removed(Arc::new(move |ev| {
        if let Event::ClientServerGroupRemoved(g) = ev {
            let _ = sg_tx2.send(("del", g.group_id));
        }
    }));

    let text =
        "notifytextmessage targetmode=2 msg=hi invokerid=30 invokername=n30 invokeruid=uid30";
    client.inner.lock().unwrap().handle_command_lines(
        &format!(
            "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=30 client_unique_identifier=uid30 client_nickname=n30 client_servergroups=8\n{text}"
        ),
        &sender,
    );
    let g0 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g0.as_deref(), Some(&[8][..]));

    // Order A: notifyservergroupclientadded, then notifyclientupdated.
    client.inner.lock().unwrap().handle_command_lines(
        &format!(
            "notifyservergroupclientadded sgid=6 clid=30 name=n30 cluid=uid30\n\
             notifyclientupdated clid=30 client_servergroups=6,8\n{text}"
        ),
        &sender,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ("add", 6)
    );
    let g1 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g1.as_deref(), Some(&[6, 8][..]));
    assert_eq!(
        client.client(30).unwrap().server_groups.as_deref(),
        Some(&[6, 8][..])
    );

    // Order B: notifyclientupdated, then notifyservergroupclientdeleted.
    client.inner.lock().unwrap().handle_command_lines(
        &format!(
            "notifyclientupdated clid=30 client_servergroups=8\n\
             notifyservergroupclientdeleted sgid=6 clid=30 name=n30 cluid=uid30\n{text}"
        ),
        &sender,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ("del", 6)
    );
    let g2 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g2.as_deref(), Some(&[8][..]));
    assert_eq!(
        client.client(30).unwrap().server_groups.as_deref(),
        Some(&[8][..])
    );
}

#[tokio::test]
async fn multi_row_enter_view_carries_target_channel_to_all_clients() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
    }

    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_nickname=Alice|clid=111 client_nickname=Bob|clid=112 client_nickname=Carol",
        &sender,
    );

    assert_eq!(client.client(110).expect("110").channel_id, 20);
    assert_eq!(client.client(111).expect("111").channel_id, 20);
    assert_eq!(client.client(112).expect("112").channel_id, 20);
}

#[tokio::test]
async fn serial_event_handlers_run_in_dispatch_order() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            let Event::ClientUpdated(ev) = event else {
                return;
            };
            std::thread::sleep(Duration::from_millis(2));
            seen.lock().unwrap().push(ev.id);
            if seen.lock().unwrap().len() == 3 {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialEventHandler::new(handler);
    for id in 1..=3 {
        serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
    }

    tokio::time::timeout(Duration::from_secs(1), done_rx)
        .await
        .expect("serial handlers did not finish")
        .ok();
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
}

#[tokio::test]
async fn slow_serial_handlers_drop_the_oldest_queued_updates() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            let Event::ClientUpdated(ev) = event else {
                return;
            };
            std::thread::sleep(Duration::from_millis(1));
            seen.lock().unwrap().push(ev.id);
            if seen.lock().unwrap().len() == MAX_QUEUED_SERIAL_EVENTS {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialEventHandler::new(handler);
    for id in 0..(MAX_QUEUED_SERIAL_EVENTS as i32 + 44) {
        serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
    }

    tokio::time::timeout(Duration::from_secs(10), done_rx)
        .await
        .expect("bounded queue did not drain")
        .ok();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), MAX_QUEUED_SERIAL_EVENTS);
    assert_eq!(seen[0], 44);
    assert_eq!(*seen.last().unwrap(), MAX_QUEUED_SERIAL_EVENTS as i32 + 43);
}

#[tokio::test]
async fn ordered_events_preserve_cross_type_fifo_survive_panic_and_avoid_deadlock() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        inner.view.write().unwrap().set_self_id(1);
        inner.view.write().unwrap().collect_channel(ChannelInfo {
            id: 1,
            name: "Lobby".into(),
            ..ChannelInfo::default()
        });
        inner.view.write().unwrap().finish();
    }

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let panic_once = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    // Each callback calls client.clients() / client.channels() / client.view_status() synchronously to prove there is no deadlock.
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let panic_once = Arc::clone(&panic_once);
        client.on_channel_created(Arc::new(move |ev| {
            if let Event::ChannelCreated(c) = ev {
                let count = probe.channels().len();
                log.lock()
                    .unwrap()
                    .push(format!("ch_created:{}:{count}", c.channel_id));
                if panic_once.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("intentional panic inside ordered dispatcher");
                }
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_enter(Arc::new(move |ev| {
            if let Event::ClientEnter(e) = ev {
                let present = probe.client(e.client.id).is_some();
                log.lock()
                    .unwrap()
                    .push(format!("enter:{}:{present}", e.client.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_moved(Arc::new(move |ev| {
            if let Event::ClientMoved(m) = ev {
                let _ = probe.clients();
                log.lock().unwrap().push(format!(
                    "move:{}:{}->{}",
                    m.id,
                    m.from_channel_id.unwrap_or(0),
                    m.target_channel_id
                ));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_updated(Arc::new(move |ev| {
            if let Event::ClientUpdated(u) = ev {
                let _ = probe.self_client();
                let _ = probe.view_status();
                log.lock().unwrap().push(format!("update:{}", u.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_leave(Arc::new(move |ev| {
            if let Event::ClientLeave(l) = ev {
                let present = probe.client(l.id).is_some();
                log.lock()
                    .unwrap()
                    .push(format!("leave:{}:{present}", l.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let done_tx = Arc::clone(&done_tx);
        client.on_view_changed(Arc::new(move |ev| {
            if let Event::ViewChanged(v) = ev {
                log.lock()
                    .unwrap()
                    .push(format!("view_changed:{}", v.revision));
                if let Some(tx) = done_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }));
    }

    // Interleave channel and client events inside one receive batch.
    client.inner.lock().unwrap().handle_command_lines(
        "notifychannelcreated cid=2 cpid=0 channel_order=1 channel_name=Room\\s2 invokerid=1\n\
         notifycliententerview cfid=0 ctid=1 reasonid=0 clid=30 client_nickname=Bob\n\
         notifyclientmoved clid=30 ctid=2 reasonid=0\n\
         notifyclientupdated clid=30 client_nickname=Bobby\n\
         notifyclientleftview clid=30 cfid=2 ctid=0 reasonid=8",
        &sender,
    );

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("ordered queue did not finish after panic")
        .expect("done channel");

    let entries = log.lock().unwrap().clone();
    assert_eq!(entries.len(), 6);
    assert_eq!(entries[0], "ch_created:2:2");
    assert!(entries[1].starts_with("enter:30:"));
    assert_eq!(entries[2], "move:30:1->2");
    assert_eq!(entries[3], "update:30");
    assert_eq!(entries[4], "leave:30:false");
    assert!(entries[5].starts_with("view_changed:"));
}

#[tokio::test]
async fn view_welcome_lifecycle_silent_loading_stale_and_reconnect() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "watcher".to_string(),
        ClientOptions::default(),
    );
    assert_eq!(client.view_status(), ViewStatus::Empty);
    assert_eq!(client.view_revision(), 0);
    assert!(client.self_client().is_none());

    client.reset_for_connect();
    assert_eq!(client.view_status(), ViewStatus::Loading);

    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    let tx_ready = events_tx.clone();
    client.on_view_ready(Arc::new(move |ev| {
        if let Event::ViewReady(v) = ev {
            let _ = tx_ready.send(("ready", v.revision));
        }
    }));
    client.on_view_changed(Arc::new(move |ev| {
        if let Event::ViewChanged(v) = ev {
            let _ = events_tx.send(("changed", v.revision));
        }
    }));

    let sender = client.handler.lock().unwrap().create_packet_sender();
    // initserver -> Connected, establishing aclid=12.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=12 acn=watcher virtualserver_name=Demo",
            &sender,
        );
    }
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.client_id(), 12);

    // Out-of-order channels and enterview during the welcome stream: the tree stays hidden and ViewChanged stays silent.
    client.inner.lock().unwrap().handle_command_lines(
        "channellist cid=2 pid=0 channel_order=1 channel_name=Alpha\n\
         channellist cid=1 pid=0 channel_order=0 channel_name=Lobby\n\
         channellist cid=6 pid=2 channel_order=5 channel_name=Alpha-2\n\
         channellist cid=5 pid=2 channel_order=0 channel_name=Alpha-1\n\
         notifycliententerview cfid=0 ctid=2 reasonid=0 clid=12 client_unique_identifier=selfuid client_nickname=watcher\n\
         notifycliententerview cfid=0 ctid=2 reasonid=0 clid=13 client_unique_identifier=peeruid client_nickname=peer",
        &sender,
    );
    assert_eq!(client.view_status(), ViewStatus::Loading);
    assert!(client.channels().is_empty());
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        events_rx.try_recv().is_err(),
        "ViewChanged must stay silent during Loading"
    );

    // channellistfinished -> finish() -> ViewReady -> welcome_complete.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("channellistfinished", &sender);

    let (kind, ready_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("ViewReady timeout")
        .unwrap();
    assert_eq!(kind, "ready");
    assert_eq!(client.view_status(), ViewStatus::Live);
    assert_eq!(client.view_revision(), ready_rev);
    assert_eq!(
        client.channels().iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![1, 2, 5, 6]
    );
    assert_eq!(
        client.children(0).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        client.children(2).iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![5, 6]
    );
    assert_eq!(
        client
            .channel_path(6)
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![2, 6]
    );
    assert_eq!(client.self_client().unwrap().id, 12);
    assert_eq!(client.channel_id(), 2);
    assert_eq!(client.clients_in(2).len(), 2);

    // Changes in Live dispatch ViewChanged and the revision increases monotonically.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=13 client_nickname=peer2", &sender);
    let (kind, live_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("live ViewChanged timeout")
        .unwrap();
    assert_eq!(kind, "changed");
    assert!(live_rev > ready_rev);

    // A disconnect switches to Stale, keeps the last data, and wait_view_ready returns NotConnected.
    client.inner.lock().unwrap().handle_connection_closed(None);
    let (kind, stale_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("stale ViewChanged timeout")
        .unwrap();
    assert_eq!(kind, "changed");
    assert!(stale_rev > live_rev);
    assert_eq!(client.view_status(), ViewStatus::Stale);
    assert_eq!(client.channels().len(), 4);
    assert_eq!(client.clients().len(), 2);
    assert_eq!(client.self_client().unwrap().id, 12);
    assert!(matches!(
        client.wait_view_ready(None).await,
        Err(Error::NotConnected)
    ));

    // Reconnect triggers reset_for_connect: old data clears, state returns to Loading, and the revision keeps increasing.
    client.reset_for_connect();
    assert_eq!(client.view_status(), ViewStatus::Loading);
    assert!(client.view_revision() > stale_rev);
    assert!(client.channels().is_empty());
    assert!(client.clients().is_empty());
    assert!(client.self_client().is_none());

    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=25 acn=watcher virtualserver_name=Demo2\n\
             channellist cid=1 pid=0 channel_order=0 channel_name=NewLobby\n\
             notifycliententerview cfid=0 ctid=1 reasonid=0 clid=25 client_nickname=watcher\n\
             channellistfinished",
            &sender,
        );
    }
    let (kind, second_ready_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("second ViewReady timeout")
        .unwrap();
    assert_eq!(kind, "ready");
    assert!(second_ready_rev > stale_rev);
    assert_eq!(client.self_client().unwrap().id, 25);
    assert_eq!(client.channels()[0].name, "NewLobby");
}

#[tokio::test]
async fn channellistfinished_is_ignored_before_connected_and_duplicate_is_noop() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "watcher".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
    }

    let ready_count = Arc::new(AtomicUsize::new(0));
    let ready_count_cb = Arc::clone(&ready_count);
    client.on_view_ready(Arc::new(move |_| {
        ready_count_cb.fetch_add(1, Ordering::SeqCst);
    }));

    // channellistfinished during Connecting (before initserver) must be ignored.
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("channellistfinished", &sender);
    assert_eq!(client.view_status(), ViewStatus::Loading);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(ready_count.load(Ordering::SeqCst), 0);

    // The first channellistfinished after connect fires ViewReady once; the second is ignored.
    client.inner.lock().unwrap().handle_command_lines(
        "initserver aclid=3 acn=watcher\nchannellistfinished\nchannellistfinished",
        &sender,
    );
    assert_eq!(client.view_status(), ViewStatus::Live);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(ready_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn self_identification_uses_only_aclid_and_syncs_nickname_on_enter_and_update() {
    // 1. A missing or invalid aclid must not fall back to the clid field.
    let no_aclid = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let sender0 = no_aclid.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = no_aclid.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver clid=99 virtualserver_name=NoAclid", &sender0);
    }
    assert_eq!(no_aclid.client_id(), 0);
    assert_eq!(no_aclid.status(), ClientStatus::Disconnected);

    // 2. Valid aclid=7: another client using the bot1 nickname must never overwrite the local clid; local enter/update sync the nickname.
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=7 virtualserver_name=Srv", &sender);
    }
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.current_nickname(), "bot");

    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=8 client_nickname=bot1",
        &sender,
    );
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.current_nickname(), "bot");

    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=bot2",
        &sender,
    );
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.channel_id(), 3);
    assert_eq!(client.current_nickname(), "bot2");

    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientupdated clid=7 client_nickname=bot_renamed",
        &sender,
    );
    assert_eq!(client.current_nickname(), "bot_renamed");
    assert_eq!(client.self_client().unwrap().nickname, "bot_renamed");
}

#[tokio::test]
async fn self_channel_kick_server_kick_and_server_ban_events_and_disconnect() {
    // A. A channel kick (reasonid=4) fires Kicked on ClientMoved without disconnecting; a later server kick (reasonid=5) fires Kicked on ClientLeave and disconnects.
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();

    let (kicked_tx, mut kicked_rx) = tokio::sync::mpsc::unbounded_channel();
    let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_kicked(Arc::new(move |ev| {
        if let Event::Kicked(k) = ev {
            let _ = kicked_tx.send(k);
        }
    }));
    client.on_disconnected(Arc::new(move |ev| {
        if let Event::Disconnected(disc) = ev {
            let _ = disc_tx.send(disc.error);
        }
    }));

    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=7\n\
             notifycliententerview cfid=0 ctid=2 reasonid=0 clid=7 client_nickname=bot\n\
             channellistfinished",
            &sender,
        );
    }

    // Channel kick (reasonid=4)
    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientmoved clid=7 cfid=2 ctid=1 reasonid=4 reasonmsg=moved\\sout invokerid=2 invokername=Mod invokeruid=mod=",
        &sender,
    );
    let ch_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
        .await
        .expect("channel kick timeout")
        .unwrap();
    assert_eq!(ch_kick.reason_id, 4);
    assert_eq!(ch_kick.reason_msg, "moved out");
    assert_eq!(ch_kick.invoker_id, 2);
    assert_eq!(ch_kick.invoker_name, "Mod");
    assert_eq!(ch_kick.invoker_uid, "mod=");
    assert_eq!(ch_kick.ban_duration_ms, None);
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.channel_id(), 1);
    assert!(disc_rx.try_recv().is_err());

    // Server kick (reasonid=5)
    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked\\sout invokerid=2 invokername=Mod invokeruid=mod=",
        &sender,
    );
    let srv_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
        .await
        .expect("server kick timeout")
        .unwrap();
    assert_eq!(srv_kick.reason_id, 5);
    assert_eq!(srv_kick.reason_msg, "kicked out");
    assert_eq!(srv_kick.ban_duration_ms, None);
    let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
        .await
        .expect("server kick disconnect timeout")
        .unwrap();
    assert!(matches!(
        disc_err,
        Some(Error::Removed(ref r)) if r.reason_id == 5 && r.reason_msg == "kicked out"
    ));
    assert_eq!(client.status(), ClientStatus::Disconnected);
    assert_eq!(client.view_status(), ViewStatus::Stale);

    // B. A ban (reasonid=6) with bantime fires Kicked and disconnects, and rejects a pending wait_view_ready.
    let mut banned_client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    banned_client.reset_for_connect();
    let banned_client = Arc::new(banned_client);
    let ban_sender = banned_client.handler.lock().unwrap().create_packet_sender();
    let (ban_kicked_tx, mut ban_kicked_rx) = tokio::sync::mpsc::unbounded_channel();
    banned_client.on_kicked(Arc::new(move |ev| {
        if let Event::Kicked(k) = ev {
            let _ = ban_kicked_tx.send(k);
        }
    }));
    {
        let mut inner = banned_client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=9\nnotifycliententerview cfid=0 ctid=1 reasonid=0 clid=9 client_nickname=bot",
            &ban_sender,
        );
    }
    let waiter_client = Arc::clone(&banned_client);
    let waiter = tokio::spawn(async move { waiter_client.wait_view_ready(None).await });
    tokio::task::yield_now().await;

    banned_client.inner.lock().unwrap().handle_command_lines(
        "notifyclientleftview clid=9 cfid=1 ctid=0 reasonid=6 reasonmsg=banned bantime=600 invokerid=2 invokername=Admin invokeruid=adm=",
        &ban_sender,
    );
    let ban_ev = tokio::time::timeout(Duration::from_secs(1), ban_kicked_rx.recv())
        .await
        .expect("ban kicked timeout")
        .unwrap();
    assert_eq!(ban_ev.reason_id, 6);
    assert_eq!(ban_ev.ban_duration_ms, Some(600_000));

    let wait_err = waiter.await.unwrap().expect_err("wait_view_ready rejected");
    assert!(matches!(
        wait_err,
        Error::Removed(ref r) if r.reason_id == 6 && r.ban_duration_ms == Some(600_000)
    ));
    assert_eq!(banned_client.status(), ClientStatus::Disconnected);
    assert_eq!(banned_client.view_status(), ViewStatus::Stale);
}

#[tokio::test]
async fn clid_zero_icon_clear_and_channel_group_changed_semantics() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.view.write().unwrap().finish();
    }

    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    let (upd_tx, mut upd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (cg_tx, mut cg_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_raw_notification(Arc::new(move |ev| {
        if let Event::RawNotification { name, .. } = ev {
            let _ = raw_tx.send(name);
        }
    }));
    client.on_client_updated(Arc::new(move |ev| {
        if let Event::ClientUpdated(u) = ev {
            let _ = upd_tx.send(u);
        }
    }));
    client.on_client_channel_group_changed(Arc::new(move |ev| {
        if let Event::ClientChannelGroupChanged(c) = ev {
            let _ = cg_tx.send(c);
        }
    }));

    // 1. clid=0 is dropped to RawNotification on enter / leave / move / update and never pollutes the roster.
    let rev0 = client.view_revision();
    for line in [
        "notifycliententerview clid=0 ctid=1 client_nickname=zero",
        "notifyclientleftview clid=0 ctid=0 reasonid=8",
        "notifyclientmoved clid=0 ctid=2 reasonid=0",
        "notifyclientupdated clid=0 client_nickname=zero2",
    ] {
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_lines(line, &sender);
    }
    for expected in [
        "notifycliententerview",
        "notifyclientleftview",
        "notifyclientmoved",
        "notifyclientupdated",
    ] {
        let got = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, expected);
    }
    assert!(client.clients().is_empty());
    assert_eq!(client.view_revision(), rev0);

    // 2. icon_id is set and cleared by 0 (Patch::Clear).
    client.inner.lock().unwrap().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=40 client_nickname=n40 client_icon_id=123",
        &sender,
    );
    assert_eq!(client.client(40).unwrap().icon_id, Some(123));

    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines("notifyclientupdated clid=40 client_icon_id=0", &sender);
    let u1 = tokio::time::timeout(Duration::from_secs(1), upd_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u1.changes.icon_id, Patch::Clear);
    assert_eq!(u1.current.unwrap().icon_id, None);
    assert_eq!(client.client(40).unwrap().icon_id, None);

    // 3. notifyclientchannelgroupchanged rewrites the roster only when cid matches the current channel.
    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientchannelgroupchanged cgid=8 cid=99 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
        &sender,
    );
    let cg1 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (cg1.client_id, cg1.channel_id, cg1.channel_group_id),
        (40, 99, 8)
    );
    assert_eq!(client.client(40).unwrap().channel_group_id, None);

    client.inner.lock().unwrap().handle_command_lines(
        "notifyclientchannelgroupchanged cgid=8 cid=3 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
        &sender,
    );
    let cg2 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (cg2.client_id, cg2.channel_id, cg2.channel_group_id),
        (40, 3, 8)
    );
    assert_eq!(client.client(40).unwrap().channel_group_id, Some(8));
}

#[tokio::test]
async fn subscription_and_client_query_apis_and_no_auto_subscribe() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_rec = Arc::clone(&sent);
    let inner = Arc::clone(&client.inner);
    let sender_for_mock = client.handler.lock().unwrap().create_packet_sender();

    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        sent_rec.lock().unwrap().push(line.clone());
        let rc: i32 = line
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();
        let mut inner = inner.lock().unwrap();
        if line.starts_with("channelsubscribe cid=99") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "2568".into(),
                    server_message: "insufficient client permissions".into(),
                    extra_message: None,
                }),
            );
        } else if line.starts_with("clientlist ") {
            inner.handle_command_lines(
                "clid=7 cid=3 client_database_id=12 client_nickname=Foo\\\\sBar\\sBaz client_type=0 client_unique_identifier=uid7 client_servergroups=6,8 client_icon_id=0 client_flag_avatar=",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientfind pattern=missing") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "512".into(),
                    server_message: "invalid clientID".into(),
                    extra_message: None,
                }),
            );
        } else if line.starts_with("clientfind pattern=empty") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "1281".into(),
                    server_message: "database empty result set".into(),
                    extra_message: None,
                }),
            );
        } else if line.starts_with("clientfind pattern=denied") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "2568".into(),
                    server_message: "insufficient client permissions".into(),
                    extra_message: None,
                }),
            );
        } else if line.starts_with("clientfind ") {
            inner.handle_command_lines(
                "clid=7 client_nickname=Alice\\sOne cid=3|clid=8 client_nickname=Alice\\sTwo",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientgetuidfromclid ") {
            inner.handle_command_lines("cluid=uid7= clid=7 nickname=Alice\\sOne", &sender_for_mock);
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientgetids cluid=none") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "1281".into(),
                    server_message: "database empty result set".into(),
                    extra_message: None,
                }),
            );
        } else if line.starts_with("clientgetids ") {
            inner.handle_command_lines(
                "cluid=uid7= clid=7 name=Alice\\sOne|cluid=uid7= clid=19 name=Alice\\sAlt",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else {
            inner.cmd_track.resolve(rc, None);
        }
        Box::pin(async { Ok(()) })
    });

    // 1. Finishing the welcome stream sends no subscribe command automatically.
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=1\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
            &sender,
        );
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(sent.lock().unwrap().is_empty());

    // 2. Channel subscribe/unsubscribe commands and their errors pass through unchanged.
    client.subscribe_channel(5).await.unwrap();
    assert!(
        sent.lock()
            .unwrap()
            .last()
            .unwrap()
            .starts_with("channelsubscribe cid=5 ")
    );
    client.unsubscribe_channel(5).await.unwrap();
    assert!(
        sent.lock()
            .unwrap()
            .last()
            .unwrap()
            .starts_with("channelunsubscribe cid=5 ")
    );
    client.subscribe_all_channels().await.unwrap();
    assert!(
        sent.lock()
            .unwrap()
            .last()
            .unwrap()
            .starts_with("channelsubscribeall ")
    );
    client.unsubscribe_all_channels().await.unwrap();
    assert!(
        sent.lock()
            .unwrap()
            .last()
            .unwrap()
            .starts_with("channelunsubscribeall ")
    );
    let sub_err = client.subscribe_channel(99).await.unwrap_err();
    assert!(matches!(sub_err, Error::ServerError { id, .. } if id == "2568"));

    // 3. list_clients honors ClientListOptions and no longer unescapes client_nickname twice.
    let listed = client
        .list_clients(ClientListOptions {
            uid: true,
            away: true,
            groups: true,
            icon: true,
            ..ClientListOptions::default()
        })
        .await
        .unwrap();
    let list_cmd = sent.lock().unwrap().last().unwrap().clone();
    assert!(list_cmd.starts_with("clientlist -uid -away -groups -icon "));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, 7);
    assert_eq!(listed[0].nickname, "Foo\\sBar Baz");
    assert_eq!(listed[0].uid.as_deref(), Some("uid7"));
    assert_eq!(listed[0].server_groups.as_deref(), Some(&[6, 8][..]));
    assert_eq!(listed[0].icon_id, None);
    assert_eq!(listed[0].avatar_hash, None);

    // 4. find_clients honors optional -cid / -chuid, returns an empty list for 512 / 1281, and passes other errors through.
    let found = client
        .find_clients(
            "Alice",
            ClientFindOptions {
                channel_id: true,
                channel_uid: true,
            },
        )
        .await
        .unwrap();
    assert!(
        sent.lock()
            .unwrap()
            .last()
            .unwrap()
            .starts_with("clientfind pattern=Alice -cid -chuid ")
    );
    assert_eq!(
        found,
        vec![
            ClientMatch {
                id: 7,
                nickname: "Alice One".into(),
                channel_id: Some(3),
                channel_uid: None,
            },
            ClientMatch {
                id: 8,
                nickname: "Alice Two".into(),
                channel_id: Some(3),
                channel_uid: None,
            },
        ]
    );
    assert!(
        client
            .find_clients("missing", ClientFindOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .find_clients("empty", ClientFindOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        client
            .find_clients("denied", ClientFindOptions::default())
            .await,
        Err(Error::ServerError { id, .. }) if id == "2568"
    ));

    // 5. get_client_uid_info_by_id and get_client_ids (including 1281 returning empty).
    let uid_info = client.get_client_uid_info_by_id(7).await.unwrap();
    assert_eq!(
        uid_info,
        ClientUidInfo {
            client_id: 7,
            uid: "uid7=".into(),
            nickname: "Alice One".into(),
            mytsid: String::new(),
        }
    );
    let matches = client.get_client_ids("uid7=").await.unwrap();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].id, 7);
    assert_eq!(matches[0].nickname, "Alice One");
    assert_eq!(matches[1].id, 19);
    assert_eq!(matches[1].nickname, "Alice Alt");
    assert!(client.get_client_ids("none").await.unwrap().is_empty());
}
#[test]
fn effective_permissions_update_and_revoke_without_polluting_commands() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
        let (rc, mut result) = inner.cmd_track.register_command("servergrouplist");
        inner.handle_command_str(
            "notifyclientneededpermissions permid=42 permvalue=75",
            &sender,
        );
        inner.handle_command_str("notifyservergrouplist sgid=6 name=Admin type=1", &sender);
        inner.cmd_track.resolve(rc, None);
        let rows = result.try_recv().unwrap().data;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["sgid"], "6");
    }
    assert_eq!(client.permission_value(42), Some(75));
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_str("notifyclientneededpermissions permid=42", &sender);
    assert_eq!(client.permission_value(42), None);
}
#[tokio::test]
async fn transfer_status_preserves_the_server_error_code() {
    for status in [781, 2568] {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |_| {
            let inner = Arc::clone(&inner);
            Box::pin(async move {
                let mut inner = inner.lock().unwrap();
                inner.cmd_track.resolve(1, None);
                inner.ft_track.notify(
                    1,
                    FtNotification::Status(FileTransferStatusInfo {
                        message: "fixture refusal".into(),
                        status,
                        client_file_transfer_id: 1,
                    }),
                );
                Ok(())
            })
        });
        let error = client
            .file_transfer_init_download(1, "/fixture", "")
            .await
            .unwrap_err();
        assert!(matches!(error,Error::ServerError{id,..} if id==status.to_string()));
    }
}

#[tokio::test]
async fn explicit_flood_refusal_retries_with_a_new_return_code() {
    for (id, extra, expected) in [
        ("524", Some("retry in 1ms"), 2),
        ("1024", Some("retry in 1ms"), 1),
        ("524", None, 1),
        ("524", Some("please wait 600 seconds"), 1),
    ] {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&sent);
        let inner = Arc::clone(&client.inner);
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
            let rc = line
                .split("return_code=")
                .last()
                .unwrap()
                .parse::<i32>()
                .unwrap();
            let mut sent = recorded.lock().unwrap();
            sent.push(rc);
            let error = (sent.len() == 1).then(|| Error::ServerError {
                id: id.into(),
                server_message: "refused".into(),
                extra_message: extra.map(str::to_string),
            });
            inner.lock().unwrap().cmd_track.resolve(rc, error);
            Box::pin(async { Ok(()) })
        });
        let result = client
            .exec_command("setclientchannelgroup cgid=1 cid=2 cldbid=3", 1000)
            .await;
        assert_eq!(sent.lock().unwrap().len(), expected);
        assert_eq!(result.is_ok(), expected == 2);
        if expected == 2 {
            let sent = sent.lock().unwrap();
            assert_ne!(sent[0], sent[1]);
        }
    }
}

#[tokio::test]
async fn command_deadline_includes_waiting_for_the_throttle() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.throttle.lock().await.hold(Duration::from_secs(1));
    *client.final_cmd_handler.lock().unwrap() =
        Arc::new(|_| panic!("timed out command must not be sent"));
    assert!(matches!(
        client.exec_command("clientinfo clid=1", 10).await,
        Err(Error::CommandTimeout { .. })
    ));
}

#[tokio::test]
async fn failed_send_does_not_block_the_next_notification_query() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .signal_welcome_complete();
    *client.final_cmd_handler.lock().unwrap() =
        Arc::new(|_| Box::pin(async { Err(Error::Teamspeak("send failed".into())) }));
    assert!(client.exec_command("servergrouplist", 1000).await.is_err());
    *client.final_cmd_handler.lock().unwrap() = Arc::new(|_| Box::pin(std::future::pending()));
    assert!(matches!(
        client.exec_command("servergrouplist", 10).await,
        Err(Error::CommandTimeout { .. })
    ));
    let inner = Arc::clone(&client.inner);
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.cmd_track.buffer_notification(
            "notifyfilelist",
            [("name".into(), "fixture".into())].into_iter().collect(),
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert_eq!(
        client
            .exec_command_with_response("ftgetfilelist cid=1 path=/", 1000)
            .await
            .unwrap()[0]["name"],
        "fixture"
    );
    assert!(
        client
            .exec_command("sendtextmessage msg=hi\\sreturn_code=1", 1000)
            .await
            .is_ok()
    );
    assert!(
        client
            .exec_command("servergrouplist return_code=123", 1000)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn disconnected_permissions_stay_empty_and_clearing_notifies_subscribers() {
    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_own_permissions_changed(Arc::new(move |_| {
        let _ = tx.send(());
    }));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.own_permissions.insert(42, 75);
        inner.status = ClientStatus::Disconnected;
        inner.reset_session_metadata();
        inner.handle_command_str(
            "notifyclientneededpermissions permid=42 permvalue=75",
            &sender,
        );
    }
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.permission_value(42), None);
    client.inner.lock().unwrap().own_permissions.insert(42, 75);
    client.reset_for_connect();
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.permission_value(42), None);
}

#[tokio::test]
async fn get_channel_info_parses_nameless_row_and_fills_channel_id() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        *recorded.lock().unwrap() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.handle_command_str(
            "channel_name=Lobby\\s1 pid=2 channel_order=5 channel_topic=Topic \
             channel_description=Rules\\sand\\sinfo channel_flag_password=1 \
             channel_maxclients=16 channel_flag_maxclients_unlimited=0 \
             channel_codec=4 channel_icon_id=-1",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let info = client.get_channel_info(42).await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .unwrap()
            .starts_with("channelinfo cid=42 return_code=")
    );
    assert_eq!(info.id, 42);
    assert_eq!(info.parent_id, 2);
    assert_eq!(info.order, 5);
    assert_eq!(info.name, "Lobby 1");
    assert_eq!(info.topic.as_deref(), Some("Topic"));
    assert_eq!(info.description.as_deref(), Some("Rules and info"));
    assert_eq!(info.password_protected, Some(true));
    assert_eq!(info.max_clients, Some(16));
    assert_eq!(info.is_max_clients_unlimited, Some(false));
    assert_eq!(info.codec, Some(4));
    assert_eq!(info.icon_id, Some(u32::MAX));
}

#[tokio::test]
async fn get_channel_description_matches_target_channel_and_preserves_directory() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
        let mut view = inner.view.write().unwrap();
        view.reset();
        view.collect_channel(ChannelInfo {
            id: 7,
            name: "Lobby".into(),
            topic: Some("Cached Topic".into()),
            ..ChannelInfo::default()
        });
        view.finish();
    }

    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().unwrap().create_packet_sender();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        *recorded.lock().unwrap() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Updated\\sTopic",
            &sender_for_cmd,
        );
        inner.handle_command_str(
            "notifychanneledited cid=8 reasonid=9 channel_description=Other\\schannel",
            &sender_for_cmd,
        );
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=9 channel_description=Channel\\srules\\nhere",
            &sender_for_cmd,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let desc = client.get_channel_description(7).await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .unwrap()
            .starts_with("channelgetdescription cid=7 return_code=")
    );
    assert_eq!(desc, "Channel rules\nhere");
    let channels = client.channels();
    assert_eq!(channels[0].topic.as_deref(), Some("Updated Topic"));
    assert_eq!(channels[0].description, None);

    let inner = Arc::clone(&client.inner);
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Only\\sTopic",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert!(client.get_channel_description(7).await.is_err());
}

#[tokio::test]
async fn plugin_command_dispatches_event() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_plugin_command(Arc::new(move |event| {
        if let Event::PluginCommand(ref ev) = event {
            let _ = tx.send(ev.clone());
        }
    }));

    client.inner.lock().unwrap().handle_command_str(
        "notifyplugincmd name=my_plugin data=hello\\sworld invokerid=42 invokername=Alice invokeruid=abc123=",
        &sender,
    );

    let received = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for plugin command event")
        .expect("event received");

    assert_eq!(received.name, "my_plugin");
    assert_eq!(received.data, "hello world");
    assert_eq!(received.invoker_id, 42);
    assert_eq!(received.invoker_name, "Alice");
    assert_eq!(received.invoker_uid, "abc123=");
}

#[tokio::test]
async fn channel_unsubscribe_drops_its_clients_before_the_event() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        {
            let mut view = inner.view.write().unwrap();
            view.reset();
            view.set_self_id(1);
            view.finish();
        }
        for (id, cid) in [(1, 5), (2, 5), (3, 6)] {
            inner.handle_command_str(
                &format!(
                    "notifycliententerview cfid=0 ctid={cid} reasonid=0 clid={id} client_nickname=n{id} \
                     client_unique_identifier=u{id} client_type=0"
                ),
                &sender,
            );
        }
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let probe = Arc::clone(&client);
    client.on_channel_unsubscribed(Arc::new(move |event| {
        let ids: Vec<i32> = probe.clients().iter().map(|c| c.id).collect();
        let _ = tx.send((event, ids));
    }));
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_str("notifychannelunsubscribed cid=5", &sender);
    let (event, ids) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for unsubscribe event")
        .expect("event received");
    assert!(matches!(event, Event::ChannelUnsubscribed(ev) if ev.channel_id == 5));
    assert_eq!(ids, [1, 3]);
}

#[tokio::test]
async fn banned_error_is_kept_as_disconnect_cause() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let mut inner = client.inner.lock().unwrap();
    inner.status = ClientStatus::Connected;
    inner.handle_error(
        &HashMap::from([
            ("id".to_string(), "3329".to_string()),
            (
                "msg".to_string(),
                "connection failed, you are banned".to_string(),
            ),
        ]),
        &sender,
    );
    assert!(inner.pending_disconnect);
    match inner.pending_disconnect_error.take() {
        Some(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
        other => panic!("expected ServerError cause, got {other:?}"),
    }
}

#[tokio::test]
async fn channel_notifications_dispatch_typed_events() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write().unwrap();
        view.reset();
        view.finish();
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    for register in [
        Client::on_channel_created,
        Client::on_channel_edited,
        Client::on_channel_moved,
        Client::on_channel_deleted,
        Client::on_channel_description_changed,
        Client::on_channel_password_changed,
    ] {
        let tx = tx.clone();
        register(
            &client,
            Arc::new(move |event| {
                let _ = tx.send(event);
            }),
        );
    }
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    let lines = [
        "notifychannelcreated cid=5 cpid=0 channel_order=0 channel_name=Room\\sA channel_flag_password=1 invokerid=3 invokername=Alice invokeruid=u1=",
        "notifychanneledited cid=5 reasonid=10 invokerid=3 invokername=Alice invokeruid=u1= channel_name=Room\\sB",
        "notifychanneledited cid=5 reasonid=9 channel_description=answer",
        "notifychannelmoved cid=5 cpid=0 order=0 reasonid=1 invokerid=3 invokername=Alice invokeruid=u1=",
        "notifychanneldescriptionchanged cid=5",
        "notifychannelpasswordchanged cid=5",
        "notifychanneldeleted cid=5 invokerid=0 invokername=Server invokeruid",
    ];
    let mut events = Vec::new();
    for line in lines {
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str(line, &sender);
        // Each kind has its own serial queue; wait per line to keep the order.
        if !line.contains("reasonid=9") {
            let event = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("timeout waiting for channel event")
                .expect("event received");
            events.push(event);
        }
    }

    match &events[0] {
        Event::ChannelCreated(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.parent_id, 0);
            assert_eq!(ev.channel.name, "Room A");
            assert_eq!(ev.channel.password_protected, Some(true));
            assert_eq!(ev.changes.name.as_deref(), Some("Room A"));
            assert_eq!(ev.changes.password_protected, Patch::Set(true));
            assert_eq!(ev.changes.parent_id, Some(0));
            assert_eq!(ev.invoker_id, 3);
            assert_eq!(ev.invoker_name, "Alice");
            assert_eq!(ev.invoker_uid, "u1=");
        }
        other => panic!("expected ChannelCreated, got {other:?}"),
    }
    match &events[1] {
        Event::ChannelEdited(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.reason_id, 10);
            assert_eq!(ev.changes.name.as_deref(), Some("Room B"));
            assert_eq!(ev.changes.topic, Patch::Unchanged);
            let current = ev.current.as_ref().expect("merged live channel");
            assert_eq!(current.name, "Room B");
            assert_eq!(current.password_protected, Some(true));
        }
        other => panic!("expected ChannelEdited, got {other:?}"),
    }
    match &events[2] {
        Event::ChannelMoved(ev) => {
            assert_eq!((ev.channel_id, ev.parent_id, ev.order), (5, 0, 0));
            assert_eq!(ev.reason_id, 1);
        }
        other => panic!("expected ChannelMoved, got {other:?}"),
    }
    assert!(matches!(
        &events[3],
        Event::ChannelDescriptionChanged(ev) if ev.channel_id == 5
    ));
    assert!(matches!(
        &events[4],
        Event::ChannelPasswordChanged(ev) if ev.channel_id == 5
    ));
    match &events[5] {
        Event::ChannelDeleted(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.invoker_id, 0);
            assert_eq!(ev.invoker_name, "Server");
            let previous = ev.previous.as_ref().expect("record before deletion");
            assert_eq!(previous.name, "Room B");
        }
        other => panic!("expected ChannelDeleted, got {other:?}"),
    }
    assert!(client.channels().is_empty());

    // Only the channelgetdescription answer stays on the raw catch-all.
    let raw = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw received");
    assert_eq!(raw, "notifychanneledited");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(raw_rx.try_recv().is_err());
}

#[tokio::test]
async fn send_plugin_command_executes_correct_command() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        *recorded.lock().unwrap() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    // 1. Client target with id (targetmode=2 target=15)
    crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "val 1",
        crate::types::PluginCommandTarget::Client,
        Some(15),
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=val\\s1 targetmode=2 target=15"));

    // 2. Channel target (targetmode=0)
    crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "hello",
        crate::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=0"));

    // 3. Server target (targetmode=1)
    crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "hello",
        crate::types::PluginCommandTarget::Server,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=1"));

    // 4. Escaping and empty payload
    crate::api::send_plugin_command(
        &client,
        "b2 plug",
        "a b|c/d",
        crate::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with("plugincmd name=b2\\splug data=a\\sb\\pc\\/d targetmode=0"));

    crate::api::send_plugin_command(
        &client,
        "plug",
        "",
        crate::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with("plugincmd name=plug data= targetmode=0"));

    // 5. Client target missing id -> error
    let err = crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::types::PluginCommandTarget::Client,
        None,
    )
    .await;
    assert!(err.is_err());

    // 6. Non-Client target with unexpected target_id -> error
    let err = crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::types::PluginCommandTarget::CurrentChannel,
        Some(10),
    )
    .await;
    assert!(err.is_err());

    let err = crate::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::types::PluginCommandTarget::Server,
        Some(10),
    )
    .await;
    assert!(err.is_err());
}

#[tokio::test]
async fn stream_signaling_and_multi_item_notifications_dispatch_raw_notification() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, items } = event {
            let _ = tx.send((name, items));
        }
    }));

    let sdp = "v=0\r\no=- 98765 2 IN IP4 127.0.0.1\r\ns=-\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\n";
    let json_payload = format!(
        r#"{{"cmd":"joinResponse","args":{{"decision":1,"offer":"{}"}}}}"#,
        sdp
    );
    let wire_line = crate::command::build_command_ordered(
        "notifystreamsignaling",
        &[("id", "stream-42"), ("clid", "7"), ("json", &json_payload)],
    );

    client
        .inner
        .lock()
        .unwrap()
        .handle_command_lines(&wire_line, &sender);

    let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw notification received");

    assert_eq!(name, "notifystreamsignaling");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].get("id").map(String::as_str), Some("stream-42"));
    assert_eq!(items[0].get("clid").map(String::as_str), Some("7"));
    assert_eq!(
        items[0].get("json").map(String::as_str),
        Some(json_payload.as_str())
    );

    // Multi-item notification separated by `|`
    client.inner.lock().unwrap().handle_command_lines(
        "notifystreaminfo id=s1 clid=10 name=Desktop\\sOne audio=1|id=s2 clid=11 name=Desktop\\sTwo audio=0",
        &sender,
    );

    let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for multi-item raw notification")
        .expect("multi-item raw notification received");

    assert_eq!(name, "notifystreaminfo");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].get("id").map(String::as_str), Some("s1"));
    assert_eq!(items[0].get("clid").map(String::as_str), Some("10"));
    assert_eq!(
        items[0].get("name").map(String::as_str),
        Some("Desktop One")
    );
    assert_eq!(items[0].get("audio").map(String::as_str), Some("1"));
    assert_eq!(items[1].get("id").map(String::as_str), Some("s2"));
    assert_eq!(items[1].get("clid").map(String::as_str), Some("11"));
    assert_eq!(
        items[1].get("name").map(String::as_str),
        Some("Desktop Two")
    );
    assert_eq!(items[1].get("audio").map(String::as_str), Some("0"));
}

#[tokio::test]
async fn send_raw_command_escapes_parameters_and_executes() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        *recorded.lock().unwrap() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let json_payload = "{\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\r\na=mid:0|1\r\n\"}}";
    client
        .send_raw_command(
            "streamsignaling",
            &[("id", "stream-1"), ("clid", "7"), ("json", json_payload)],
        )
        .await
        .expect("send_raw_command succeeded");

    let executed = seen_cmd.lock().unwrap().clone();
    assert!(executed.starts_with(
        "streamsignaling id=stream-1 clid=7 json={\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\\r\\na=mid:0\\p1\\r\\n\"}} return_code="
    ));
}

#[tokio::test]
async fn raw_notifications_maintain_strict_fifo_order() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            if let Event::RawNotification { items, .. } = event {
                let seq = items[0].get("seq").unwrap().parse::<i32>().unwrap();
                seen.lock().unwrap().push(seq);
                if seen.lock().unwrap().len() == 20 {
                    if let Some(done) = done_tx.lock().unwrap().take() {
                        let _ = done.send(());
                    }
                }
            }
        })
    };

    let mut serial = SerialRawNotificationHandler::new(handler, Arc::new(crate::types::NoopLogger));
    for i in 1..=20 {
        serial.enqueue(Event::RawNotification {
            name: "notifystreamsignaling".to_string(),
            items: vec![HashMap::from([("seq".to_string(), i.to_string())])],
        });
    }

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("raw notification FIFO did not finish")
        .ok();

    let expected: Vec<i32> = (1..=20).collect();
    assert_eq!(*seen.lock().unwrap(), expected);
}

#[tokio::test]
async fn raw_notification_queue_overflow_resets_and_emits_notification_overflow() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let events = Arc::clone(&events);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            // Introduce slight delay to allow backlog to form
            std::thread::sleep(Duration::from_millis(1));
            let is_overflow = matches!(event, Event::NotificationOverflow { .. });
            events.lock().unwrap().push(event);
            if is_overflow {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialRawNotificationHandler::new(handler, Arc::new(crate::types::NoopLogger));
    for i in 0..(MAX_QUEUED_RAW_NOTIFICATIONS + 10) {
        serial.enqueue(Event::RawNotification {
            name: "notifystream".to_string(),
            items: vec![HashMap::from([("idx".to_string(), i.to_string())])],
        });
    }

    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("overflow event received")
        .ok();

    let received = events.lock().unwrap();
    assert!(received.iter().any(
        |ev| matches!(ev, Event::NotificationOverflow { queue } if queue == "raw_notification")
    ));
}

#[tokio::test]
async fn send_raw_command_validates_cmd_key_and_nul() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));

    // 1. Invalid command name
    assert!(client.send_raw_command("", &[("k", "v")]).await.is_err());
    assert!(
        client
            .send_raw_command("cmd with space", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd=1", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd|pipe", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd\0nul", &[("k", "v")])
            .await
            .is_err()
    );

    // 2. Invalid parameter key
    assert!(
        client
            .send_raw_command("testcmd", &[("", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key with space", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key=bad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key|bad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key\nbad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key\0bad", "v")])
            .await
            .is_err()
    );

    // 3. NUL in parameter value
    assert!(
        client
            .send_raw_command("testcmd", &[("key", "val\0with_nul")])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn connection_info_request_sends_setconnectioninfo_and_emits_raw_notification() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.handle_command_str("notifyconnectioninforequest", &sender);
    }

    let sent = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
        .await
        .expect("timeout waiting for setconnectioninfo")
        .expect("setconnectioninfo sent");
    let parsed = parse_command(&sent).expect("valid setconnectioninfo command");
    assert_eq!(parsed.name, "setconnectioninfo");
    assert_eq!(parsed.params["connection_packets_sent_control"], "0");
    assert_eq!(parsed.params["connection_bytes_received_speech"], "0");
    assert!(!parsed.params.contains_key("connection_ping"));
    assert!(!sent.contains("packetloss"));

    let raw_name = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw notification received");
    assert_eq!(raw_name, "notifyconnectioninforequest");
}

#[tokio::test]
async fn server_info_tracks_initserver_edits_queries_and_disconnect() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    assert!(client.server_info().is_none());

    let (info_tx, mut info_rx) = tokio::sync::mpsc::unbounded_channel();
    let (edited_tx, mut edited_rx) = tokio::sync::mpsc::unbounded_channel();
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    let (connected_seen_info_tx, mut connected_seen_info_rx) =
        tokio::sync::mpsc::unbounded_channel();

    let client_for_conn = Arc::clone(&client);
    client.on_connected(Arc::new(move |_| {
        let _ = connected_seen_info_tx.send(client_for_conn.server_info());
    }));
    client.on_server_info_updated(Arc::new(move |event| {
        if let Event::ServerInfoUpdated(info) = event {
            let _ = info_tx.send(*info);
        }
    }));
    client.on_server_edited(Arc::new(move |event| {
        if let Event::ServerEdited(evt) = event {
            let _ = edited_tx.send(evt);
        }
    }));
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    let sender = client.handler.lock().unwrap().create_packet_sender();

    // 1. initserver writes the initial snapshot (without unique_identifier) and it is readable before on_connected.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_str(
            "initserver aclid=7 client_nickname=bot virtualserver_name=Alpha\\sServer \
             virtualserver_welcomemessage=Hello\\nWorld virtualserver_icon_id=-1528016466 \
             virtualserver_maxclients=32 virtualserver_hostbanner_gfx_url=\\shttps:\\/\\/example.com\\/b.png\\s \
             virtualserver_platform=Linux virtualserver_version=3.13.8\\s[Build:\\s1]",
            &sender,
        );
    }

    let connected_info =
        tokio::time::timeout(Duration::from_secs(1), connected_seen_info_rx.recv())
            .await
            .expect("connected handler timeout")
            .expect("connected handler payload")
            .expect("server_info available in on_connected");
    assert_eq!(connected_info.name, "Alpha Server");
    assert_eq!(connected_info.unique_identifier, "");
    assert_eq!(connected_info.welcome_message, "Hello\nWorld");
    assert_eq!(connected_info.icon_id, Some(2766950830));
    assert_eq!(connected_info.max_clients, Some(32));
    assert_eq!(
        connected_info.banner_image_url.as_deref(),
        Some("https://example.com/b.png")
    );
    assert_eq!(connected_info.platform, "Linux");
    assert_eq!(connected_info.version, "3.13.8 [Build: 1]");
    assert_eq!(connected_info.get_raw("aclid"), None);
    assert_eq!(connected_info.get_raw("client_nickname"), None);
    assert_eq!(
        crate::icon_file_name(connected_info.icon_id.unwrap()),
        "icon_2766950830"
    );
    assert_eq!(
        crate::classic_icon_path(connected_info.icon_id.unwrap()),
        "/icon_2766950830"
    );

    let first_evt = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("initserver ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(first_evt, connected_info);

    // 2. notifyserveredited partial update plus empty change (TS6 welcome-message edit).
    client.inner.lock().unwrap().handle_command_str(
        "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5= \
         virtualserver_name=Beta\\sServer virtualserver_icon_id=18446744072424443899",
        &sender,
    );
    let edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
        .await
        .expect("ServerEdited timeout")
        .unwrap();
    assert_eq!(edited.invoker_id, 5);
    assert_eq!(edited.invoker_name, "Admin One");
    assert_eq!(edited.invoker_uid, "uid5=");
    assert_eq!(
        edited.changes.get("virtualserver_name").map(String::as_str),
        Some("Beta Server")
    );

    let updated = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("edited ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(updated.name, "Beta Server");
    assert_eq!(updated.icon_id, Some(3009859579));
    assert_eq!(updated.welcome_message, "Hello\nWorld");

    // Repeated identical content no longer fires ServerInfoUpdated; empty changes still fire ServerEdited.
    client.inner.lock().unwrap().handle_command_str(
        "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5=",
        &sender,
    );
    let empty_edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
        .await
        .expect("empty ServerEdited timeout")
        .unwrap();
    assert!(empty_edited.changes.is_empty());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(info_rx.try_recv().is_err());

    // 3. notifyserverupdated merges non-counter fields and filters counters.
    client.inner.lock().unwrap().handle_command_str(
        "notifyserverupdated virtualserver_welcomemessage=New\\sWelcome \
         virtualserver_maxclients=64 virtualserver_clientsonline=9 virtualserver_uptime=420",
        &sender,
    );
    let after_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("notifyserverupdated ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_vars.name, "Beta Server");
    assert_eq!(after_vars.welcome_message, "New Welcome");
    assert_eq!(after_vars.max_clients, Some(64));
    assert_eq!(after_vars.get_raw("virtualserver_clientsonline"), None);
    assert_eq!(after_vars.get_raw("virtualserver_uptime"), None);

    // Counter-only changes do not dispatch ServerInfoUpdated.
    client.inner.lock().unwrap().handle_command_str(
        "notifyserverupdated virtualserver_clientsonline=10 virtualserver_uptime=425",
        &sender,
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(info_rx.try_recv().is_err());

    // 4. get_server_info (serverinfo) fills in unique_identifier; the return value keeps counters, the cache filters them.
    client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .signal_welcome_complete();
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().unwrap().create_packet_sender();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        *recorded.lock().unwrap() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock().unwrap();
        if line.starts_with("serverinfo ") {
            inner.handle_command_str(
                "virtualserver_unique_identifier=srvUID123= virtualserver_name=Beta\\sServer \
                 virtualserver_welcomemessage=New\\sWelcome virtualserver_icon_id=0 \
                 virtualserver_maxclients=64 virtualserver_clientsonline=11 \
                 virtualserver_uptime=500",
                &sender_for_cmd,
            );
        } else if line.starts_with("servergetvariables ") {
            inner.handle_command_str(
                "notifyserverupdated virtualserver_welcomemessage=From\\sVars \
                 virtualserver_clientsonline=12",
                &sender_for_cmd,
            );
        }
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let queried = client.get_server_info().await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .unwrap()
            .starts_with("serverinfo return_code=")
    );
    assert_eq!(queried.unique_identifier, "srvUID123=");
    assert_eq!(queried.icon_id, None);
    assert_eq!(queried.get_raw("virtualserver_uptime"), Some("500"));

    let after_query = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("serverinfo writeback ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_query.unique_identifier, "srvUID123=");
    assert_eq!(after_query.icon_id, None);
    assert_eq!(after_query.get_raw("virtualserver_uptime"), None);

    // 5. get_server_variables (servergetvariables) keeps the cached name/unique_identifier.
    let vars_info = client.get_server_variables().await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .unwrap()
            .starts_with("servergetvariables return_code=")
    );
    assert_eq!(vars_info.name, "Beta Server");
    assert_eq!(vars_info.unique_identifier, "srvUID123=");
    assert_eq!(vars_info.welcome_message, "From Vars");
    let after_get_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("get_server_variables ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_get_vars, vars_info);

    // Neither notifyserveredited nor notifyserverupdated falls through to RawNotification.
    assert!(raw_rx.try_recv().is_err());

    // 6. Disconnect clears the cache, and a late notifyserveredited cannot revive server_info().
    client.inner.lock().unwrap().handle_connection_closed(None);
    assert!(client.server_info().is_none());
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_str("notifyserveredited virtualserver_name=Late", &sender);
    assert!(client.server_info().is_none());
}

#[tokio::test]
async fn connection_info_request_is_ignored_when_not_connected() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });

    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_str("notifyconnectioninforequest", &sender);
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(cmd_rx.try_recv().is_err());
}

fn make_voice_packet(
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
        type_flagged: (p_type as u8) | crate::transport::PacketFlags::Unencrypted,
        id: 0,
        client_id: 0,
        generation_id: 0,
        data,
        received_at,
    }
}

#[tokio::test]
async fn voice_packet_parses_seq_whisper_received_at_and_empty_tail_frame() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().clid = 99;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd);
        }
    }));

    let base = std::time::Instant::now();
    let t1 = base + Duration::from_millis(10);
    let t2 = base + Duration::from_millis(20);
    let t3 = base + Duration::from_millis(30);
    {
        let mut inner = client.inner.lock().unwrap();
        // 1. Voice packet with audio payload
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1234, 7, 4, &[0xaa, 0xbb], t1),
        );
        // 2. VoiceWhisper packet
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::VoiceWhisper, 0xfffe, 8, 5, &[0xcc], t2),
        );
        // 3. 5-byte end-of-speech tail packet (0-byte audio data)
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1235, 7, 4, &[], t3),
        );
        // 4. Malformed (< 5 bytes) and self-echo (clid == 99) must be ignored
        inner.process_packet(
            &sender,
            Packet {
                type_flagged: (PacketType::Voice as u8)
                    | crate::transport::PacketFlags::Unencrypted,
                id: 0,
                client_id: 0,
                generation_id: 0,
                data: vec![0x12, 0x36, 0x00, 0x07],
                received_at: t3,
            },
        );
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1237, 99, 4, &[0xdd], t3),
        );
    }

    let mut got = Vec::new();
    for _ in 0..3 {
        let vd = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("voice event timeout")
            .expect("voice channel open");
        got.push(vd);
    }
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());

    assert_eq!(got[0].seq, 0x1234);
    assert_eq!(got[0].client_id, 7);
    assert_eq!(got[0].codec, 4);
    assert!(!got[0].whisper);
    assert_eq!(got[0].data.as_ref(), &[0xaa, 0xbb]);
    assert_eq!(got[0].received_at, t1);

    assert_eq!(got[1].seq, 0xfffe);
    assert_eq!(got[1].client_id, 8);
    assert_eq!(got[1].codec, 5);
    assert!(got[1].whisper);
    assert_eq!(got[1].data.as_ref(), &[0xcc]);
    assert_eq!(got[1].received_at, t2);

    assert_eq!(got[2].seq, 0x1235);
    assert_eq!(got[2].client_id, 7);
    assert_eq!(got[2].codec, 4);
    assert!(!got[2].whisper);
    assert!(got[2].data.is_empty());
    assert_eq!(got[2].received_at, t3);
}

#[tokio::test]
async fn voice_data_passes_through_event_middleware() {
    struct VoiceFilterMiddleware {
        seen: Arc<Mutex<Vec<u16>>>,
        client_probe: Arc<Mutex<Option<ClientStatus>>>,
        client_ref: Arc<Mutex<Option<Arc<Client>>>>,
    }
    impl EventMiddleware for VoiceFilterMiddleware {
        fn wrap(&self, next: EventHandler) -> EventHandler {
            let seen = Arc::clone(&self.seen);
            let client_probe = Arc::clone(&self.client_probe);
            let client_ref = Arc::clone(&self.client_ref);
            Arc::new(move |ev| match ev {
                Event::VoiceData(mut vd) => {
                    if let Some(client) = client_ref.lock().unwrap().as_ref() {
                        // Synchronous client APIs lock ClientInner; this must not deadlock.
                        let _ = client.client_id();
                        let _ = client.channel_id();
                        let _ = client.clients();
                        let _ = client.channels();
                        *client_probe.lock().unwrap() = Some(client.status());
                    }
                    seen.lock().unwrap().push(vd.seq);
                    if vd.seq == 1 {
                        return;
                    }
                    vd.codec = 99;
                    next(Event::VoiceData(vd));
                }
                other => next(other),
            })
        }
    }

    let mw_seen = Arc::new(Mutex::new(Vec::new()));
    let client_probe = Arc::new(Mutex::new(None));
    let client_ref = Arc::new(Mutex::new(None));
    let mut opts = ClientOptions::default();
    opts.event_middleware.push(Box::new(VoiceFilterMiddleware {
        seen: Arc::clone(&mw_seen),
        client_probe: Arc::clone(&client_probe),
        client_ref: Arc::clone(&client_ref),
    }));
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        opts,
    ));
    *client_ref.lock().unwrap() = Some(Arc::clone(&client));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let now = std::time::Instant::now();

    // Even before any on_voice_data listener is registered, middleware observes voiceData.
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 10, 7, 4, &[1], now),
    );
    assert_eq!(*mw_seen.lock().unwrap(), vec![10]);
    assert_eq!(
        *client_probe.lock().unwrap(),
        Some(ClientStatus::Disconnected)
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd);
        }
    }));

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], now),
    );
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 2, 7, 4, &[2], now),
    );

    let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("middleware voice event timeout")
        .expect("channel open");
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    assert_eq!(delivered.seq, 2);
    assert_eq!(delivered.codec, 99);
    assert_eq!(*mw_seen.lock().unwrap(), vec![10, 1, 2]);
    *client_ref.lock().unwrap() = None;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn voice_data_handlers_run_serially_in_arrival_order_and_drop_oldest_above_256() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let now = std::time::Instant::now();

    let seen = Arc::new(Mutex::new(Vec::<u16>::new()));
    let active = Arc::new(AtomicBool::new(false));
    let overlapped = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered_rx) = oneshot::channel();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let seen_cb = Arc::clone(&seen);
    let active_cb = Arc::clone(&active);
    let overlapped_cb = Arc::clone(&overlapped);
    let entered_tx_cb = Arc::clone(&entered_tx);
    let gate_cb = Arc::clone(&gate);
    let done_tx_cb = Arc::clone(&done_tx);
    let total = MAX_QUEUED_SERIAL_EVENTS as u16 + 44;

    client.on_voice_data(Arc::new(move |ev| {
        if active_cb.swap(true, Ordering::SeqCst) {
            overlapped_cb.store(true, Ordering::SeqCst);
        }
        if let Event::VoiceData(vd) = ev {
            if vd.seq == 0 {
                if let Some(tx) = entered_tx_cb.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let (lock, cvar) = &*gate_cb;
                let mut open = lock.lock().unwrap();
                while !*open {
                    open = cvar.wait(open).unwrap();
                }
            }
            let mut guard = seen_cb.lock().unwrap();
            guard.push(vd.seq);
            if guard.len() == 1 + MAX_QUEUED_SERIAL_EVENTS {
                if let Some(tx) = done_tx_cb.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }
        active_cb.store(false, Ordering::SeqCst);
    }));

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 0, 7, 4, &[1], now),
    );
    tokio::time::timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("first voice callback did not start")
        .unwrap();

    {
        let mut inner = client.inner.lock().unwrap();
        for seq in 1..=total {
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::Voice, seq, 7, 4, &[1], now),
            );
        }
    }
    // Give another worker thread an opportunity to run concurrently if dispatch were not serial.
    tokio::time::sleep(Duration::from_millis(10)).await;
    {
        let (lock, cvar) = &*gate;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("voice serial queue did not drain")
        .ok();

    assert!(!overlapped.load(Ordering::SeqCst));
    let got = seen.lock().unwrap();
    assert_eq!(got.len(), 1 + MAX_QUEUED_SERIAL_EVENTS);
    assert_eq!(got[0], 0);
    assert_eq!(got[1], 45);
    assert_eq!(*got.last().unwrap(), total);
    assert!(got[1..].windows(2).all(|w| w[0] + 1 == w[1]));
}

#[tokio::test]
async fn serial_event_handler_drops_captured_resources_when_client_drops() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let resource = Arc::new(());
    let weak_resource = Arc::downgrade(&resource);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    client.on_voice_data(Arc::new(move |ev| {
        let _keep = &resource;
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd.seq);
        }
    }));

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], std::time::Instant::now()),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(weak_resource.upgrade().is_some());

    drop(client);
    for _ in 0..20 {
        if weak_resource.upgrade().is_none() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(weak_resource.upgrade().is_none());
}

#[tokio::test]
async fn lifecycle_handlers_persist_across_reconnects_in_causal_order() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();

    let log_conn = Arc::clone(&log);
    let tx_conn = done_tx.clone();
    client.on_connected(Arc::new(move |_| {
        log_conn.lock().unwrap().push("connected");
        let _ = tx_conn.send(());
    }));
    let log_disc = Arc::clone(&log);
    client.on_disconnected(Arc::new(move |_| {
        log_disc.lock().unwrap().push("disconnected");
        let _ = done_tx.send(());
    }));

    client.mark_connected();
    client.inner.lock().unwrap().handle_connection_closed(None);
    client.mark_connected();
    client.inner.lock().unwrap().handle_connection_closed(None);

    for _ in 0..4 {
        tokio::time::timeout(Duration::from_secs(1), done_rx.recv())
            .await
            .expect("lifecycle timeout")
            .expect("channel open");
    }
    assert_eq!(
        *log.lock().unwrap(),
        vec!["connected", "disconnected", "connected", "disconnected"]
    );
}

#[tokio::test]
async fn cancelling_exec_command_via_select_unregisters_rc_and_keeps_next_query_clean() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (unsent_gate_tx, unsent_gate_rx) = tokio::sync::oneshot::channel::<()>();
    let unsent_gate_rx = Arc::new(tokio::sync::Mutex::new(Some(unsent_gate_rx)));
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        let unsent_gate_rx = Arc::clone(&unsent_gate_rx);
        Box::pin(async move {
            let _ = sent_tx.send(line.clone());
            if line.starts_with("clientdblist ")
                && let Some(rx) = unsent_gate_rx.lock().await.take()
            {
                let _ = rx.await;
            }
            Ok(())
        })
    });

    // 1. Sent command cancelled via select! while awaiting server response: must unregister(rc).
    let exec_fut = client.exec_command_with_response("banlist", 5_000);
    let rc_sent: i32 = tokio::select! {
        _ = exec_fut => panic!("first command unexpectedly completed"),
        line = sent_rx.recv() => line
            .expect("sent line")
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap(),
    };
    {
        let inner = client.inner.lock().unwrap();
        assert!(!inner.cmd_track.is_pending(rc_sent));
        assert!(inner.cmd_track.is_abandoned(rc_sent));
    }
    // Late server reply for the cancelled sent command is drained cleanly without leaking into later queries.
    {
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_str("notifybanlist banid=99", &sender);
        inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_sent}"), &sender);
        assert!(!inner.cmd_track.is_in_order(rc_sent));
        assert!(!inner.cmd_track.is_abandoned(rc_sent));
    }

    // 2. Unsent command cancelled during handler send: must discard_unsent(rc) from order.
    let unsent_fut = client.exec_command_with_response("clientdblist", 5_000);
    let rc_unsent: i32 = tokio::select! {
        _ = unsent_fut => panic!("unsent command unexpectedly completed"),
        line = sent_rx.recv() => line
            .expect("line")
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap(),
    };
    {
        let inner = client.inner.lock().unwrap();
        assert!(!inner.cmd_track.is_pending(rc_unsent));
        assert!(!inner.cmd_track.is_in_order(rc_unsent));
    }
    drop(unsent_gate_tx);

    // 3. Subsequent command still receives its own rows without interference from skipped/abandoned slots.
    let next_client = Arc::new(client);
    let c2 = Arc::clone(&next_client);
    let next_task = tokio::spawn(async move {
        c2.exec_command_with_response("servergrouplist", 5_000)
            .await
    });
    let next_line = sent_rx.recv().await.expect("next line");
    let rc_next: i32 = next_line
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    let sender = next_client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = next_client.inner.lock().unwrap();
        inner.handle_command_str("notifyservergrouplist sgid=9 name=Admin", &sender);
        inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_next}"), &sender);
    }
    let rows = next_task.await.unwrap().expect("next command succeeded");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("sgid").map(String::as_str), Some("9"));
}

#[tokio::test]
async fn cancelling_correlated_setupstream_via_select_clears_correlated_spec() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .signal_welcome_complete();
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let fut = exec_command_parts(
        &client.inner,
        &client.throttle,
        &client.final_cmd_handler,
        &*client.logger,
        "setupstream name=Test",
        5_000,
        None,
        None,
    );
    let rc: i32 = tokio::select! {
        _ = fut => panic!("setupstream unexpectedly completed"),
        line = sent_rx.recv() => {
            line.expect("sent line")
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .unwrap()
                .parse()
                .unwrap()
        }
    };
    let inner = client.inner.lock().unwrap();
    assert!(!inner.cmd_track.is_pending(rc));
    assert!(!inner.cmd_track.has_correlated_spec(rc));
}

fn build_s2c_init1_step3_datagram(level: u32) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(11 + 233);
    pkt.extend_from_slice(b"TS3INIT1");
    pkt.extend_from_slice(&101u16.to_be_bytes());
    pkt.push((PacketType::Init1 as u8) | crate::transport::PacketFlags::Unencrypted);
    let mut payload = vec![0u8; 233];
    payload[0] = 0x03;
    payload[64] = 2; // x = 2
    payload[128] = 7; // n = 7
    payload[129..133].copy_from_slice(&level.to_be_bytes());
    pkt.extend_from_slice(&payload);
    pkt
}

fn build_s2c_encrypted_datagram(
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
    let eax = crate::crypto::eax::EAX::new(&key).expect("eax");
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
async fn drain_until_client_silent(server: &tokio::net::UdpSocket, buf: &mut [u8]) {
    while tokio::time::timeout(Duration::from_millis(200), server.recv_from(buf))
        .await
        .is_ok()
    {}
}

fn decrypt_c2s_command_datagram(server_crypt: &mut Crypt, datagram: &[u8]) -> (u16, String) {
    assert!(datagram.len() >= 13);
    let tag = &datagram[..8];
    let header = &datagram[8..13];
    let ciphertext = &datagram[13..];
    let packet_id = u16::from_be_bytes([header[0], header[1]]);
    let ptype = header[4] & 0x0f;
    let (key, nonce) = server_crypt
        .get_key_nonce(false, packet_id, 0, ptype, false)
        .expect("c2s key/nonce");
    let eax = crate::crypto::eax::EAX::new(&key).expect("eax");
    let plaintext = eax
        .decrypt(&nonce, header, ciphertext, tag)
        .expect("decrypt c2s packet");
    (
        packet_id,
        String::from_utf8(plaintext).expect("utf8 command"),
    )
}

#[tokio::test]
async fn send_text_message_waits_for_server_error_acknowledgement() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let ok_task =
        tokio::spawn(async move { crate::api::send_text_message(&c1, 1, 0, "hello world").await });
    let line1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(line1.starts_with("sendtextmessage targetmode=1 target=0 msg=hello\\sworld "));
    let rc1: i32 = line1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .expect("send_text_message must attach return_code")
        .parse()
        .unwrap();
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client
        .inner
        .lock()
        .unwrap()
        .handle_command_str(&format!("error id=0 msg=ok return_code={rc1}"), &sender);
    ok_task.await.unwrap().expect("ok ack resolves Ok");

    let c2 = Arc::clone(&client);
    let err_task =
        tokio::spawn(async move { crate::api::send_text_message(&c2, 2, 5, "denied").await });
    let line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = line2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    client.inner.lock().unwrap().handle_command_str(
        &format!("error id=2568 msg=insufficient\\sclient\\spermissions return_code={rc2}"),
        &sender,
    );
    match err_task.await.unwrap() {
        Err(Error::ServerError { id, .. }) => assert_eq!(id, "2568"),
        other => panic!("expected ServerError 2568, got {other:?}"),
    }
}

#[tokio::test]
async fn send_voice_validates_connected_state_and_484_byte_frame_limit() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );

    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected)
    ));

    client.inner.lock().unwrap().status = ClientStatus::Connecting;
    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected)
    ));

    // Bind a real loopback UDP socket so PacketHandler has a live send_tx.
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().unwrap().start_with_socket(socket);
    client.inner.lock().unwrap().status = ClientStatus::Connected;

    let oversize = vec![0xabu8; crate::transport::MAX_VOICE_FRAME_SIZE + 1];
    assert!(matches!(
        client.send_voice(oversize, 4),
        Err(Error::VoiceFrameTooLarge {
            size: 485,
            max_size: 484
        })
    ));
    assert!(client.send_voice(Vec::new(), 4).is_ok());
    let max_frame = vec![0xcdu8; crate::transport::MAX_VOICE_FRAME_SIZE];
    assert!(client.send_voice(max_frame, 4).is_ok());

    client.handler.lock().unwrap().close();
}

#[tokio::test]
async fn voice_data_session_increments_across_reconnects() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    assert_eq!(client.session(), 0);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send((vd.session, vd.client_id, vd.seq));
        }
    }));

    client.mark_connected();
    assert_eq!(client.session(), 1);
    client.process_packet_for_test(
        &sender,
        make_voice_packet(
            PacketType::Voice,
            10,
            7,
            4,
            &[1, 2],
            std::time::Instant::now(),
        ),
    );
    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, (1, 7, 10));

    client.inner.lock().unwrap().handle_connection_closed(None);
    client.mark_connected();
    assert_eq!(client.session(), 2);
    client.process_packet_for_test(
        &sender,
        make_voice_packet(
            PacketType::Voice,
            10,
            7,
            4,
            &[3, 4],
            std::time::Instant::now(),
        ),
    );
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second, (2, 7, 10));
}

#[tokio::test]
async fn pre_init_commands_drop_forged_notifications_and_initserver_before_crypto_init() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_text_message(Arc::new(move |ev| {
        if let Event::TextMessage(m) = ev {
            let _ = tx.send(m.message);
        }
    }));
    let sender = client.handler.lock().unwrap().create_packet_sender();

    let (waker_id, connect_rx) = {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        assert!(!inner.crypt.crypto_init_complete);
        inner.handle_command_str(
            "notifytextmessage targetmode=2 msg=forged invokerid=5 invokername=Evil invokeruid=u=",
            &sender,
        );
        inner.handle_command_str("initserver aclid=7 acn=bot", &sender);
        inner.handle_command_str("channel_name=Forged", &sender);
        assert_eq!(inner.status, ClientStatus::Connecting);
        assert_eq!(inner.clid, 0);
        inner.register_connected_waker()
    };
    let _ = waker_id;

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(rx.try_recv().is_err());

    // `error` IS allowed pre-init and fails the connecting attempt immediately.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_str(
            "error id=3329 msg=connection\\sfailed,\\syou\\sare\\sbanned",
            &sender,
        );
        assert_eq!(inner.status, ClientStatus::Disconnected);
        assert!(!inner.pending_disconnect);
    }
    match connect_rx.await.unwrap() {
        Err(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
        other => panic!("expected ServerError 3329, got {other:?}"),
    }
}

#[tokio::test]
async fn connect_rejects_invalid_address_without_mutating_state_or_emitting_disconnected() {
    for bad in [
        "",
        "   ",
        "127.0.0.1:0",
        "127.0.0.1:70000",
        "[::1]:99999",
        "bad host:9987",
        "127.0.0.1:abc",
    ] {
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            bad.to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let disconnected = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&disconnected);
        client.on_disconnected(Arc::new(move |_| {
            d.store(true, Ordering::SeqCst);
        }));

        let err = client
            .connect()
            .await
            .expect_err("invalid address must fail");
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {bad:?}, got {err:?}"
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
        assert_eq!(client.session(), 0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!disconnected.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn connect_rejects_on_puzzle_too_hard_handshake_error_and_server_error_over_loopback_udp() {
    // 1. PuzzleTooHard when init1 step 3 level exceeds MAX_RSA_CHALLENGE_LEVEL.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(crate::crypto::MAX_RSA_CHALLENGE_LEVEL + 1);
            let _ = server.send_to(&step3, peer).await;
        });

        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(matches!(res, Err(Error::PuzzleTooHard(_))));
        assert_eq!(client.status(), ClientStatus::Disconnected);
        assert_eq!(client.session(), 0);
    }

    // 2. Malformed clientinitiv omega -> HandshakeError.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut server_crypt = Crypt::new(crate::crypto::generate_identity(0));
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();
            // Receive step 4
            let _ = server.recv_from(&mut buf).await.unwrap();
            // Reply with bad clientinitiv (dummy-encrypted S2C Command)
            let bad_iv = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                b"clientinitiv alpha=AAAAAAAAAAAAAA== beta=AAAAAAAAAAAAAA== omega=not-valid!!!",
                true,
            );
            server.send_to(&bad_iv, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(
            matches!(res, Err(Error::Handshake(_))),
            "expected Handshake error, got {res:?}"
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 3. Server error during handshake (e.g., invalid server password) -> ServerError.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut server_crypt = Crypt::new(crate::crypto::generate_identity(0));
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();
            let _ = server.recv_from(&mut buf).await.unwrap();
            let err_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                b"error id=1028 msg=invalid\\sserver\\spassword",
                true,
            );
            server.send_to(&err_pkt, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        match res {
            Err(Error::ServerError { id, .. }) => assert_eq!(id, "1028"),
            other => panic!("expected ServerError 1028, got {other:?}"),
        }
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 4. Malformed initserver missing aclid -> HandshakeError.
    {
        use base64::Engine;

        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let server_id = crate::crypto::generate_identity(0);
            let server_omega = server_id.public_key_base64().to_string();
            let mut server_crypt = Crypt::new(server_id);
            let mut buf = [0u8; 2048];

            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();

            let (n, _) = loop {
                let (n, p) = server.recv_from(&mut buf).await.unwrap();
                if n > 13 + 301 && buf[13 + 4] == 0x04 {
                    break (n, p);
                }
            };
            let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
            let parsed = crate::command::parse_command(cmd_str).unwrap();
            let alpha_b64 = parsed.params["alpha"].clone();
            let client_omega_b64 = parsed.params["omega"].clone();
            let alpha_bytes = base64::engine::general_purpose::STANDARD
                .decode(&alpha_b64)
                .unwrap();
            let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x24u8; 10]);

            let iv_cmd =
                format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
            let iv_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                iv_cmd.as_bytes(),
                true,
            );
            server.send_to(&iv_pkt, peer).await.unwrap();

            server_crypt.alpha_tmp = alpha_bytes;
            server_crypt
                .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
                .unwrap();

            // Wait for encrypted C2S clientinit
            loop {
                let (n, _) = server.recv_from(&mut buf).await.unwrap();
                if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                    break;
                }
            }
            let bad_initserver = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                1,
                0,
                b"initserver virtualserver_version=6.0.0 acn=bot",
                false,
            );
            server.send_to(&bad_initserver, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(matches!(res, Err(Error::Handshake(_))));
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }
}

#[tokio::test]
async fn connect_completes_ts6_handshake_parses_capabilities_sha256_uid_and_sends_no_auto_clientupdate()
 {
    use base64::Engine;

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (client_init_tx, client_init_rx) = oneshot::channel::<String>();
    let (extra_cmd_tx, mut extra_cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();

    let server_task = tokio::spawn(async move {
        let server_id = crate::crypto::generate_identity(0);
        let server_omega = server_id.public_key_base64().to_string();
        let mut server_crypt = Crypt::new(server_id);
        let mut buf = [0u8; 2048];

        // Receive Init1 step 0 and reply with step 3 (level=1).
        let (_, peer) = server.recv_from(&mut buf).await.unwrap();
        let step3 = build_s2c_init1_step3_datagram(1);
        server.send_to(&step3, peer).await.unwrap();

        // Receive Init1 step 4 carrying clientinitiv alpha=... omega=...
        let (n, _) = loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if n > 13 + 301 && buf[13 + 4] == 0x04 {
                break (n, p);
            }
        };
        let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
        let parsed = crate::command::parse_command(cmd_str).unwrap();
        let alpha_b64 = parsed.params["alpha"].clone();
        let client_omega_b64 = parsed.params["omega"].clone();
        let alpha_bytes = base64::engine::general_purpose::STANDARD
            .decode(&alpha_b64)
            .unwrap();
        let beta_bytes = [0x42u8; 10];
        let beta_b64 = base64::engine::general_purpose::STANDARD.encode(beta_bytes);

        // Send dummy-encrypted S2C clientinitiv (pid=0).
        let iv_cmd = format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
        let iv_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            iv_cmd.as_bytes(),
            true,
        );
        server.send_to(&iv_pkt, peer).await.unwrap();

        // Complete ECDH on server side to establish identical session keys.
        server_crypt.alpha_tmp = alpha_bytes;
        server_crypt
            .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
            .unwrap();

        // Wait for encrypted C2S clientinit (reassembling fragmented packets if needed).
        let mut client_init_cmd = String::new();
        let mut ack_seq: u16 = 0;
        let mut in_fragment = false;
        loop {
            let (n, _) = server.recv_from(&mut buf).await.unwrap();
            if n < 13 {
                continue;
            }
            let ptype = buf[12] & 0x0f;
            if ptype != PacketType::Command as u8 {
                continue;
            }
            let is_fragmented = (buf[12] & crate::transport::PacketFlags::Fragmented) != 0;
            let (pid, chunk) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
            let ack_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Ack,
                ack_seq,
                0,
                &pid.to_be_bytes(),
                false,
            );
            ack_seq = ack_seq.wrapping_add(1);
            server.send_to(&ack_pkt, peer).await.unwrap();
            client_init_cmd.push_str(&chunk);
            if !is_fragmented && !in_fragment {
                break;
            } else if is_fragmented && !in_fragment {
                in_fragment = true;
            } else if is_fragmented && in_fragment {
                break;
            }
        }
        let _ = client_init_tx.send(client_init_cmd);

        // Send TS6 initserver (pid=1).
        let initserver = "initserver virtualserver_version=6.0.0-beta3\\s[Build:\\s1750000000] \
            virtualserver_unique_identifier=serverUidTs6= virtualserver_id=1 \
            virtualserver_welcomemessage=Welcome\\sTS6 \
            virtualserver_hostmessage=Notice \
            virtualserver_hostmessage_mode=2 \
            virtualserver_capability_extensions=STREAM_P2P,extra \
            aclid=7 acn=bot";
        let init_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            1,
            0,
            initserver.as_bytes(),
            false,
        );
        server.send_to(&init_pkt, peer).await.unwrap();

        // Observe any further C2S Command packets for 150ms to verify no auto clientupdate.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(150);
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(deadline, server.recv_from(&mut buf)).await
        {
            if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                let (_, cmd) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                let _ = extra_cmd_tx.send(cmd);
            }
        }
    });

    let identity = crate::crypto::generate_identity(0);
    let expected_sha1_uid = identity.uid(crate::crypto::UidAlgorithm::Sha1);
    let expected_sha256_uid = identity.uid(crate::crypto::UidAlgorithm::Sha256);
    assert_ne!(expected_sha1_uid, expected_sha256_uid);

    let mut client = Client::new(
        identity,
        addr,
        "bot".to_string(),
        ClientOptions {
            server_password: Some("secret".to_string()),
            default_channel_password: Some("chanpass".to_string()),
            ..ClientOptions::default()
        },
    );
    // Before connect: unknown capabilities and SHA-1 fallback UID.
    assert_eq!(
        client.server_capabilities().family,
        crate::server_info::ServerFamily::Unknown
    );
    assert_eq!(client.uid(), expected_sha1_uid);

    // Ensure Client::connect() future is Send (can be spawned on multi-threaded runtime).
    fn assert_send<F: Future + Send>(f: F) -> F {
        f
    }
    tokio::time::timeout(Duration::from_secs(3), assert_send(client.connect()))
        .await
        .expect("connect timed out")
        .expect("TS6 handshake should succeed");

    // wait_connected returns immediately once connect() has resolved.
    client.wait_connected(None).await.unwrap();
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.session(), 1);

    let caps = client.server_capabilities();
    assert_eq!(caps.family, crate::server_info::ServerFamily::Ts6);
    assert_eq!(caps.major, 6);
    assert_eq!(caps.uid_algorithm, crate::crypto::UidAlgorithm::Sha256);
    assert_eq!(caps.server_id, 1);
    assert_eq!(caps.server_uid, "serverUidTs6=");
    assert_eq!(caps.welcome_message, "Welcome TS6");
    assert_eq!(caps.host_message, "Notice");
    assert_eq!(caps.host_message_mode, 2);
    assert!(caps.has_extension(crate::server_info::STREAM_P2P_EXTENSION));
    assert!(caps.supports_stream_p2p());
    assert_eq!(client.uid(), expected_sha256_uid);

    let sent_init = client_init_rx.await.unwrap();
    let parsed_init = crate::command::parse_command(&sent_init).unwrap();
    assert_eq!(parsed_init.name, "clientinit");
    assert_eq!(
        parsed_init
            .params
            .get("client_server_password")
            .map(String::as_str),
        Some(crate::helpers::hash_password("secret").as_str())
    );
    assert_eq!(
        parsed_init
            .params
            .get("client_default_channel_password")
            .map(String::as_str),
        Some(crate::helpers::hash_password("chanpass").as_str())
    );

    server_task.await.unwrap();
    assert_eq!(
        extra_cmd_rx.try_recv().ok(),
        None,
        "client must not auto-send clientupdate after initserver"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn disconnect_and_stalled_close_wake_pending_commands_with_real_error() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let pending =
        tokio::spawn(async move { c1.exec_command_with_response("banlist", 5_000).await });
    let sent_line = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc1: i32 = sent_line
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();

    client
        .inner
        .lock()
        .unwrap()
        .handle_connection_closed(Some(Error::ConnectionStalled));

    let err = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .expect("pending command must wake immediately on disconnect")
        .unwrap()
        .expect_err("expected ConnectionStalled error");
    assert!(matches!(err, Error::ConnectionStalled));

    // Re-open command tracker and verify return_code remains strictly monotonic.
    client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .signal_welcome_complete();
    let c2 = Arc::clone(&client);
    let next_task = tokio::spawn(async move {
        c2.exec_command_with_response("servergrouplist", 5_000)
            .await
    });
    let sent_line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = sent_line2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        rc2 > rc1,
        "return_code must stay strictly monotonic after reset"
    );
    client.inner.lock().unwrap().cmd_track.resolve(rc2, None);
    assert!(next_task.await.unwrap().is_ok());
}

#[tokio::test]
async fn view_groups_absorption_coalescing_and_list_apis() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        {
            let mut view = inner.view.write().unwrap();
            view.reset();
            view.set_self_id(1);
            view.finish();
        }
        inner.cmd_track.signal_welcome_complete();
    }

    assert!(!client.groups_loaded());
    assert!(client.server_groups().is_empty());
    assert!(client.channel_groups().is_empty());

    let (vc_tx, mut vc_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    client.on_view_changed(Arc::new(move |ev| {
        if let Event::ViewChanged(v) = ev {
            let _ = vc_tx.send(v.revision);
        }
    }));

    // Channel group list, client enter, and server group list arrive in one packet: ViewChanged fires once.
    let packet_text = concat!(
        "notifychannelgrouplist cgid=5 name=Channel\\sAdmin type=1 iconid=100 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=50 n_member_removep=50",
        "|cgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=0 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0\n",
        "notifycliententerview cfid=0 ctid=1 reasonid=0 clid=40 client_nickname=Bob client_unique_identifier=u40 client_type=0\n",
        "notifyservergrouplist sgid=6 name=Server\\sAdmin type=1 iconid=-1285107717 savedb=1 sortid=1 namemode=1 n_modifyp=75 n_member_addp=75 n_member_removep=75",
        "|sgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=2 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0"
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(packet_text, &sender);
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

    let rev = tokio::time::timeout(Duration::from_secs(1), vc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rev, client.view_revision());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        vc_rx.try_recv().is_err(),
        "same-packet updates coalesce into one ViewChanged"
    );

    assert!(client.groups_loaded());
    assert!(client.handle.groups_loaded());
    assert_eq!(client.server_groups().len(), 2);
    assert_eq!(client.handle.server_groups().len(), 2);
    assert_eq!(client.channel_groups().len(), 2);
    assert_eq!(client.handle.channel_groups().len(), 2);

    let sg6 = client.server_group(6).expect("sg6");
    assert_eq!(sg6.name, "Server Admin");
    assert_eq!(sg6.group_type, 1);
    assert_eq!(sg6.icon_id, Some(3_009_859_579));
    assert!(sg6.save_db);
    assert_eq!(sg6.sort_id, 1);
    assert_eq!(sg6.name_mode, 1);
    assert_eq!(sg6.modify_power, 75);
    assert_eq!(client.handle.server_group(6), Some(sg6));
    assert_eq!(client.server_group(8).unwrap().icon_id, None);
    assert_eq!(
        client.handle.channel_group(5).unwrap().name,
        "Channel Admin"
    );

    // Receiving an identical list again neither advances the revision nor fires ViewChanged.
    let before_rev = client.view_revision();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyservergrouplist sgid=6 name=Server\\sAdmin type=1 iconid=-1285107717 savedb=1 sortid=1 namemode=1 n_modifyp=75 n_member_addp=75 n_member_removep=75|sgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=2 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    assert_eq!(client.view_revision(), before_rev);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(vc_rx.try_recv().is_err());

    // list_channels / list_server_groups / list_channel_groups parse rows and tolerate an empty 1281 result.
    let inner_arc = Arc::clone(&client.inner);
    let sender_cmd = client.handler.lock().unwrap().create_packet_sender();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let rc: i32 = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner_arc.lock().unwrap();
        if line.starts_with("channellist ") {
            inner.handle_command_str(
                "channellist cid=1 cpid=0 channel_order=0 channel_name=Main channel_topic=Welcome channel_flag_default=1 channel_flag_permanent=1 channel_maxclients=-1 channel_flag_maxclients_unlimited=1 total_clients=3 seconds_empty=-1",
                &sender_cmd,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("servergrouplist ") {
            inner.handle_command_str(
                "notifyservergrouplist sgid=10 name=Mod type=1 iconid=55 savedb=1 sortid=3 namemode=0 n_modifyp=75 n_member_addp=60 n_member_removep=60",
                &sender_cmd,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("channelgrouplist ") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "1281".into(),
                    server_message: "database empty result set".into(),
                    extra_message: None,
                }),
            );
        }
        Box::pin(async { Ok(()) })
    });

    let channels = client
        .list_channels(ChannelListOptions::default())
        .await
        .unwrap();
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].topic.as_deref(), Some("Welcome"));
    assert_eq!(channels[0].description, None);
    assert_eq!(channels[0].is_default, Some(true));
    assert_eq!(channels[0].total_clients, Some(3));
    assert_eq!(channels[0].empty_for_ms, None);

    let sgs = client.list_server_groups().await.unwrap();
    assert_eq!(sgs.len(), 1);
    assert_eq!(sgs[0].id, 10);
    assert_eq!(sgs[0].name, "Mod");
    assert_eq!(sgs[0].icon_id, Some(55));
    // The response also refreshes the ViewStore cache.
    assert_eq!(client.server_group(10).unwrap().name, "Mod");

    // 1281 empty result returns an empty list.
    let cgs = client.list_channel_groups().await.unwrap();
    assert!(cgs.is_empty());
}

#[tokio::test]
async fn client_chat_composing_and_closed_dispatch_in_order_and_fallback_on_clid_zero() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().unwrap().create_packet_sender();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let tx_comp = tx.clone();
    client.on_client_chat_composing(Arc::new(move |ev| {
        if let Event::ClientChatComposing(e) = ev {
            let _ = tx_comp.send(format!("composing:{}:{}", e.client_id, e.uid));
        }
    }));
    let tx_closed = tx.clone();
    client.on_client_chat_closed(Arc::new(move |ev| {
        if let Event::ClientChatClosed(e) = ev {
            let _ = tx_closed.send(format!("closed:{}:{}", e.client_id, e.uid));
        }
    }));
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_raw_notification(Arc::new(move |ev| {
        if let Event::RawNotification { name, .. } = ev {
            let _ = raw_tx.send(name);
        }
    }));

    {
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientchatcomposing clid=12 cluid=uid12=\n\
             notifyclientchatclosed clid=12 cluid=uid12=\n\
             notifyclientchatcomposing clid=0 cluid=bad=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, "composing:12:uid12=");
    assert_eq!(second, "closed:12:uid12=");

    let raw = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw, "notifyclientchatcomposing");
}

#[tokio::test]
async fn client_options_custom_version_platform_meta_data_and_one_time_privilege_key() {
    let custom_sign = "A".repeat(86) + "==";
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "TS Bot".to_string(),
        ClientOptions {
            privilege_key: Some("abc DEF+/=".to_string()),
            meta_data: Some("{\"role\":\"bot\"}".to_string()),
            version: Some("3.6.3 [Build: 1701166057]".to_string()),
            platform: Some("Linux".to_string()),
            version_sign: Some(custom_sign.clone()),
            ..ClientOptions::default()
        },
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();

    // The first clientinit carries the full connection parameters and the one-shot privilege key, and does not clear privilege_key before initserver.
    let first_cmd = {
        let mut inner = client.inner.lock().unwrap();
        let cmd = crate::handshake::build_client_init_command(&inner);
        crate::handshake::send_client_init(&mut inner, &sender);
        assert_eq!(inner.client_init_options.privilege_key, "abc DEF+/=");
        cmd
    };
    let parsed_first = parse_command(&first_cmd).expect("valid first clientinit");
    assert_eq!(parsed_first.name, "clientinit");
    assert_eq!(
        parsed_first
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("abc DEF+/=")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("{\"role\":\"bot\"}")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.6.3 [Build: 1701166057]")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Linux")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_version_sign")
            .map(String::as_str),
        Some(custom_sign.as_str())
    );

    // After initserver succeeds the privilege key is consumed and cleared; later reconnects carry no privilege key but keep meta_data / version / platform.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=7", &sender);
        assert_eq!(inner.status, ClientStatus::Connected);
        assert!(inner.client_init_options.privilege_key.is_empty());
    }
    let second_cmd = {
        let inner = client.inner.lock().unwrap();
        assert!(inner.client_init_options.privilege_key.is_empty());
        crate::handshake::build_client_init_command(&inner)
    };
    let parsed_second = parse_command(&second_cmd).expect("valid second clientinit");
    assert_eq!(
        parsed_second
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("{\"role\":\"bot\"}")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.6.3 [Build: 1701166057]")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Linux")
    );

    // Default options fall back to the built-in Windows version, an empty token, and empty meta_data.
    let default_client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    );
    let default_cmd =
        crate::handshake::build_client_init_command(&default_client.inner.lock().unwrap());
    let parsed_default = parse_command(&default_cmd).expect("valid default clientinit");
    assert_eq!(
        parsed_default
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Windows")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.?.? [Build: 5680278000]")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("")
    );
}

#[tokio::test]
async fn privilege_key_survives_pre_initserver_failure_and_timeout_until_initserver_succeeds() {
    use base64::Engine;

    async fn accept_handshake_to_client_init(
        server: &tokio::net::UdpSocket,
        previous_peer: Option<std::net::SocketAddr>,
    ) -> (std::net::SocketAddr, Crypt, String, u16) {
        let server_id = crate::crypto::generate_identity(0);
        let server_omega = server_id.public_key_base64().to_string();
        let mut server_crypt = Crypt::new(server_id);
        let mut buf = [0u8; 2048];

        let peer = loop {
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            if previous_peer == Some(peer) {
                continue;
            }
            if n >= 18 && (buf[12] & 0x0f) == PacketType::Init1 as u8 && buf[17] == 0x00 {
                break peer;
            }
        };
        let step3 = build_s2c_init1_step3_datagram(1);
        server.send_to(&step3, peer).await.unwrap();

        let n = loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if p == peer
                && n > 13 + 301
                && (buf[12] & 0x0f) == PacketType::Init1 as u8
                && buf[17] == 0x04
            {
                break n;
            }
        };
        let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
        let parsed = crate::command::parse_command(cmd_str).unwrap();
        let alpha_b64 = parsed.params["alpha"].clone();
        let client_omega_b64 = parsed.params["omega"].clone();
        let alpha_bytes = base64::engine::general_purpose::STANDARD
            .decode(&alpha_b64)
            .unwrap();
        let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 10]);

        let iv_cmd = format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
        let iv_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            iv_cmd.as_bytes(),
            true,
        );
        server.send_to(&iv_pkt, peer).await.unwrap();

        server_crypt.alpha_tmp = alpha_bytes;
        server_crypt
            .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
            .unwrap();

        let mut client_init_cmd = String::new();
        let mut ack_seq: u16 = 0;
        let mut in_fragment = false;
        loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if p != peer || n < 13 || (buf[12] & 0x0f) != PacketType::Command as u8 {
                continue;
            }
            let is_fragmented = (buf[12] & crate::transport::PacketFlags::Fragmented) != 0;
            let (pid, chunk) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
            let ack_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Ack,
                ack_seq,
                0,
                &pid.to_be_bytes(),
                false,
            );
            ack_seq = ack_seq.wrapping_add(1);
            server.send_to(&ack_pkt, peer).await.unwrap();
            client_init_cmd.push_str(&chunk);
            if !is_fragmented && !in_fragment {
                break;
            } else if is_fragmented && !in_fragment {
                in_fragment = true;
            } else if is_fragmented && in_fragment {
                break;
            }
        }
        (peer, server_crypt, client_init_cmd, 1)
    }

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (attempt3_ready_tx, attempt3_ready_rx) = oneshot::channel::<()>();
    let (init_cmds_tx, init_cmds_rx) = oneshot::channel::<Vec<String>>();
    let (test_done_tx, test_done_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        let mut seen_init_cmds = Vec::new();

        // 1. Pre-initserver server error: clientinit #1 must carry privilege_key.
        let (peer1, mut crypt1, init1, seq1) = accept_handshake_to_client_init(&server, None).await;
        seen_init_cmds.push(init1);
        let err_pkt = build_s2c_encrypted_datagram(
            &mut crypt1,
            PacketType::Command,
            seq1,
            0,
            b"error id=1028 msg=invalid\\sserver\\spassword",
            false,
        );
        server.send_to(&err_pkt, peer1).await.unwrap();

        // 2. Pre-initserver timeout: clientinit #2 still carries privilege_key; withhold initserver.
        let (peer2, _crypt2, init2, _seq2) =
            accept_handshake_to_client_init(&server, Some(peer1)).await;
        seen_init_cmds.push(init2);

        // 3. Successful handshake: clientinit #3 still carries privilege_key; send initserver.
        let (peer3, mut crypt3, init3, seq3) =
            accept_handshake_to_client_init(&server, Some(peer2)).await;
        seen_init_cmds.push(init3);
        let init_pkt3 = build_s2c_encrypted_datagram(
            &mut crypt3,
            PacketType::Command,
            seq3,
            0,
            b"initserver aclid=7 virtualserver_version=3.13.7",
            false,
        );
        server.send_to(&init_pkt3, peer3).await.unwrap();

        // Wait until client finishes connect() and verifies Connected, then trigger server-stop reconnect.
        let _ = attempt3_ready_rx.await;
        let stop_pkt = build_s2c_encrypted_datagram(
            &mut crypt3,
            PacketType::Command,
            seq3 + 1,
            0,
            b"notifyclientleftview clid=7 cfid=0 ctid=0 reasonid=11 reasonmsg=stop",
            false,
        );
        server.send_to(&stop_pkt, peer3).await.unwrap();

        // 4. Automatic reconnect after initserver succeeded: clientinit #4 must have empty token.
        let (peer4, mut crypt4, init4, seq4) =
            accept_handshake_to_client_init(&server, Some(peer3)).await;
        seen_init_cmds.push(init4);
        let init_pkt4 = build_s2c_encrypted_datagram(
            &mut crypt4,
            PacketType::Command,
            seq4,
            0,
            b"initserver aclid=8 virtualserver_version=3.13.7",
            false,
        );
        server.send_to(&init_pkt4, peer4).await.unwrap();

        let _ = init_cmds_tx.send(seen_init_cmds);
        // Keep the server UDP socket bound until client verifies Connected and disconnects.
        let _ = test_done_rx.await;
    });

    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        addr,
        "Bot".to_string(),
        ClientOptions {
            privilege_key: Some("tok-123+/=".to_string()),
            meta_data: Some("persist-meta".to_string()),
            reconnect: Some(ReconnectOptions {
                initial_delay_ms: 15,
                max_delay_ms: 15,
                factor: 1.0,
                jitter: 0.0,
                max_attempts: 2,
                should_retry: None,
            }),
            ..ClientOptions::default()
        },
    );

    // 1. First connect() fails before initserver -> privilege_key retained.
    let err1 = tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("attempt 1 timed out")
        .expect_err("attempt 1 must fail with ServerError 1028");
    assert!(matches!(err1, Error::ServerError { ref id, .. } if id == "1028"));
    assert_eq!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key,
        "tok-123+/="
    );

    // 2. Second connect attempt times out before initserver -> privilege_key still retained.
    let err2 = tokio::time::timeout(
        Duration::from_secs(3),
        client
            .connect_context()
            .connect_once(false, Some(Duration::from_millis(120)), None),
    )
    .await
    .expect("attempt 2 outer timeout")
    .expect_err("attempt 2 must fail with ConnectionTimeout");
    assert!(matches!(err2, Error::ConnectionTimeout));
    assert_eq!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key,
        "tok-123+/="
    );

    // 3. Third connect() receives initserver -> succeeds and consumes privilege_key.
    tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("attempt 3 timed out")
        .expect("attempt 3 must succeed");
    assert_eq!(client.status(), ClientStatus::Connected);
    assert!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key
            .is_empty()
    );

    // 4. Trigger drop -> automatic reconnect must send empty client_default_token.
    let _ = attempt3_ready_tx.send(());
    let seen = tokio::time::timeout(Duration::from_secs(3), init_cmds_rx)
        .await
        .expect("reconnect handshake timed out")
        .unwrap();

    for _ in 0..100 {
        if client.status() == ClientStatus::Connected && client.session() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.session(), 2);

    assert_eq!(seen.len(), 4);
    for idx in 0..3 {
        let parsed = parse_command(&seen[idx]).expect("valid clientinit");
        assert_eq!(
            parsed
                .params
                .get("client_default_token")
                .map(String::as_str),
            Some("tok-123+/="),
            "attempt {} must still carry privilege_key",
            idx + 1
        );
    }
    let parsed4 = parse_command(&seen[3]).expect("valid reconnect clientinit");
    assert_eq!(
        parsed4
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed4.params.get("client_meta_data").map(String::as_str),
        Some("persist-meta")
    );

    client.disconnect().await.unwrap();
    let _ = test_done_tx.send(());
    server_task.await.unwrap();
}

#[tokio::test]
async fn inbound_loop_prioritizes_terminal_packet_over_close_signal() {
    // Repeat across many iterations: both packet_rx and close_rx are pre-loaded before polling;
    // `biased;` must deterministically process the terminal packet ahead of close_rx.
    for _ in 0..30 {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        let connect_rx = {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.packet_rx = packet_rx;
            inner.close_rx = close_rx;
            inner.register_connected_waker().1
        };

        packet_tx
            .send(Packet {
                type_flagged: PacketType::Command as u8,
                id: 0,
                client_id: 0,
                generation_id: 0,
                data: b"error id=1028 msg=invalid\\sserver\\spassword".to_vec(),
                received_at: std::time::Instant::now(),
            })
            .unwrap();
        close_tx
            .send(Some(Error::Teamspeak(
                "socket recv error: econnrefused".into(),
            )))
            .unwrap();

        let handle = Client::spawn_inbound_loop_parts(
            Arc::clone(&client.inner),
            Arc::clone(&client.final_event_handler),
            sender,
        );
        handle.await.unwrap();

        assert!(matches!(
            connect_rx.await.unwrap(),
            Err(Error::ServerError { ref id, .. }) if id == "1028"
        ));
    }

    // Also verify Connected state: a terminal kick in packet_rx beats close_rx and delivers RemovedError + Kicked.
    for _ in 0..30 {
        let client = Client::new(
            crate::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        );
        let (kicked_tx, mut kicked_rx) = mpsc::unbounded_channel();
        let (disc_tx, mut disc_rx) = mpsc::unbounded_channel();
        client.on_kicked(Arc::new(move |ev| {
            if let Event::Kicked(k) = ev {
                let _ = kicked_tx.send(k);
            }
        }));
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.error);
            }
        }));

        let sender = client.handler.lock().unwrap().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connected;
            inner.crypt.crypto_init_complete = true;
            inner.clid = 7;
            inner.packet_rx = packet_rx;
            inner.close_rx = close_rx;
        }

        packet_tx
            .send(Packet {
                type_flagged: PacketType::Command as u8,
                id: 1,
                client_id: 0,
                generation_id: 0,
                data: b"notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked invokerid=2 invokername=Admin invokeruid=adm=".to_vec(),
                received_at: std::time::Instant::now(),
            })
            .unwrap();
        close_tx
            .send(Some(Error::Teamspeak(
                "socket recv error: econnreset".into(),
            )))
            .unwrap();

        let handle = Client::spawn_inbound_loop_parts(
            Arc::clone(&client.inner),
            Arc::clone(&client.final_event_handler),
            sender,
        );
        handle.await.unwrap();

        let kicked = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
            .await
            .expect("kicked event timeout")
            .unwrap();
        assert_eq!(kicked.reason_id, 5);
        let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .expect("disconnected event timeout")
            .unwrap();
        assert!(matches!(
            disc_err,
            Some(Error::Removed(ref r)) if r.reason_id == 5 && r.reason_msg == "kicked"
        ));
    }
}

#[tokio::test]
async fn client_and_handle_send_whisper_and_group_whisper_enforce_state_and_targets() {
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();

    let client = Client::new(
        crate::crypto::generate_identity(0),
        sink_addr.clone(),
        "Bot".to_string(),
        ClientOptions::default(),
    );

    // 1. Disconnected client/handle rejects whisper and group whisper with NotConnected (even for empty targets).
    assert!(matches!(
        client.send_whisper(&[1, 2, 3], &WhisperTargets::default(), 5),
        Err(Error::NotConnected)
    ));
    assert!(matches!(
        client.send_group_whisper(
            &[1, 2, 3],
            GroupWhisperTarget::all_clients(GroupWhisperScope::AllChannels),
            5
        ),
        Err(Error::NotConnected)
    ));
    assert!(matches!(
        client
            .handle
            .send_whisper(&[1], &WhisperTargets::clients(vec![7]), 5),
        Err(Error::NotConnected)
    ));

    // 2. Connect UDP socket and mark connected to inspect transmitted wire datagrams on loopback.
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().unwrap().start_with_socket(socket);
    client.handler.lock().unwrap().set_client_id(0x0042);
    client.mark_connected();

    // Discard initial Init1 packet emitted by start_with_socket.
    let mut buf = [0u8; 4096];
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("init1 packet timeout")
        .unwrap();

    // Direct whisper via Client (channels + clients).
    client
        .send_whisper(
            &[0xde, 0xad],
            &WhisperTargets {
                clients: vec![7],
                channels: vec![12],
            },
            4,
        )
        .unwrap();
    let (n1, _) = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("direct whisper recv timeout")
        .unwrap();
    assert_eq!(buf[8 + 4], 0x81); // VoiceWhisper (1) | Unencrypted (0x80)
    assert_eq!(u16::from_be_bytes([buf[10], buf[11]]), 0x0042);
    let payload1 = &buf[13..n1];
    assert_eq!(u16::from_be_bytes([payload1[0], payload1[1]]), 0);
    assert_eq!(payload1[2], 4);
    assert_eq!(payload1[3], 1);
    assert_eq!(payload1[4], 1);
    assert_eq!(u64::from_be_bytes(payload1[5..13].try_into().unwrap()), 12);
    assert_eq!(u16::from_be_bytes([payload1[13], payload1[14]]), 7);
    assert_eq!(&payload1[15..], &[0xde, 0xad]);

    // Group whisper validation: ServerGroup requires target_id, AllClients rejects non-zero target_id.
    assert!(
        client
            .send_group_whisper(
                &[1],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::ServerGroup,
                    scope: GroupWhisperScope::AllChannels,
                    target_id: None,
                },
                5,
            )
            .is_err()
    );
    assert!(
        client
            .send_group_whisper(
                &[1],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::AllClients,
                    scope: GroupWhisperScope::AllChannels,
                    target_id: Some(9),
                },
                5,
            )
            .is_err()
    );

    // Group whisper via ClientHandle takes id=1 (previous invalid calls did not consume an id).
    client
        .handle
        .send_group_whisper(
            &[0xbe, 0xef],
            GroupWhisperTarget::server_group(GroupWhisperScope::ChannelFamily, 6),
            5,
        )
        .unwrap();
    let (n2, _) = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("group whisper recv timeout")
        .unwrap();
    assert_eq!(buf[8 + 4], 0xa1); // VoiceWhisper (1) | Unencrypted (0x80) | NewProtocol (0x20)
    let payload2 = &buf[13..n2];
    assert_eq!(u16::from_be_bytes([payload2[0], payload2[1]]), 1);
    assert_eq!(payload2[2], 5);
    assert_eq!(payload2[3], GroupWhisperType::ServerGroup as u8);
    assert_eq!(payload2[4], GroupWhisperScope::ChannelFamily as u8);
    assert_eq!(u64::from_be_bytes(payload2[5..13].try_into().unwrap()), 6);
    assert_eq!(&payload2[13..], &[0xbe, 0xef]);

    client.handler.lock().unwrap().close();
}

/// Complete a loopback handshake by installing a shared secret on `inner`/`handler` and sending
/// an encrypted `initserver` (+ optional extra lines) UDP datagram from `server` to `peer`.
async fn complete_loopback_handshake(
    inner: &Arc<Mutex<ClientInner>>,
    handler: &Arc<Mutex<PacketHandler>>,
    server: &tokio::net::UdpSocket,
    peer: std::net::SocketAddr,
    extra_lines: &str,
) -> Crypt {
    let mut shared = Crypt::new(crate::crypto::generate_identity(0));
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
async fn recv_init1_from_new_peer(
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
async fn connect_over_loopback(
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

#[tokio::test]
async fn reconnect_loop_reports_events_transitions_view_and_stops_on_disconnect() {
    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();

    let mut client = Client::new(
        crate::crypto::generate_identity(0),
        addr,
        "Bot".to_string(),
        ClientOptions {
            reconnect: Some(ReconnectOptions {
                initial_delay_ms: 25,
                max_delay_ms: 25,
                factor: 1.0,
                jitter: 0.0,
                max_attempts: 0,
                should_retry: None,
            }),
            ..Default::default()
        },
    );

    let (conn_tx, mut conn_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
    let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<(bool, bool)>();
    client.on_connected(Arc::new(move |ev| {
        if let Event::Connected(c) = ev {
            let _ = conn_tx.send(c.reconnected);
        }
    }));
    client.on_disconnected(Arc::new(move |ev| {
        if let Event::Disconnected(d) = ev {
            let _ = disc_tx.send((d.error.is_some(), d.will_reconnect));
        }
    }));

    // 1. Initial connect() -> ConnectedEvent { reconnected: false }, ViewStatus::Live.
    let peer1 = connect_over_loopback(
        &mut client,
        &server,
        None,
        "\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
    )
    .await;

    let first_reconnected = tokio::time::timeout(Duration::from_secs(1), conn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(!first_reconnected);
    client.wait_view_ready(None).await.unwrap();
    assert_eq!(client.view_status(), ViewStatus::Live);
    assert_eq!(client.channels().len(), 1);

    // 2. Simulate unexpected transport drop -> ViewStatus::Stale, Disconnected { error: Some, will_reconnect: true }.
    let close_tx = client.inner.lock().unwrap().close_tx.clone();
    let _ = close_tx.send(Some(Error::ConnectionTimeout));

    let (had_err, will_reconnect) = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(had_err);
    assert!(will_reconnect);
    assert_eq!(client.view_status(), ViewStatus::Stale);

    // 3. Reconnect loop opens a new UDP socket, resets view to Loading, and completes handshake -> reconnected: true.
    let peer2 = recv_init1_from_new_peer(&server, Some(peer1)).await;
    assert_eq!(client.view_status(), ViewStatus::Loading);
    complete_loopback_handshake(
        &client.inner,
        &client.handler,
        &server,
        peer2,
        "\nchannellist cid=2 pid=0 channel_order=0 channel_name=AfterReconnect\nchannellistfinished",
    )
    .await;

    let second_reconnected = tokio::time::timeout(Duration::from_secs(2), conn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second_reconnected);
    client.wait_view_ready(None).await.unwrap();
    assert_eq!(client.view_status(), ViewStatus::Live);
    assert_eq!(client.channels()[0].name, "AfterReconnect");

    // 4. Explicit disconnect() -> Disconnected { error: None, will_reconnect: false }, no reconnect follows.
    client.disconnect().await.unwrap();
    let (explicit_err, explicit_retry) =
        tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
    assert!(!explicit_err);
    assert!(!explicit_retry);
    assert_eq!(client.status(), ClientStatus::Disconnected);
}

#[tokio::test]
async fn reconnect_loop_cancels_backoff_immediately_on_disconnect_and_asks_should_retry_once() {
    // Part A: Explicit disconnect() during a 60s backoff sleep cancels immediately (< 500ms).
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 60_000,
                    max_delay_ms: 60_000,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 0,
                    should_retry: None,
                }),
                ..Default::default()
            },
        );
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.will_reconnect);
            }
        }));

        let _peer = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().unwrap().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionStalled));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap()
        );

        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_millis(500), client.disconnect())
            .await
            .expect("disconnect() must cancel 60s backoff immediately")
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(!client.inner.lock().unwrap().reconnecting);
    }

    // Part B: Custom should_retry returning false is invoked once and reports will_reconnect=false.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let asked = Arc::new(Mutex::new(Vec::<u32>::new()));
        let asked_cb = Arc::clone(&asked);
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 15,
                    max_delay_ms: 15,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 5,
                    should_retry: Some(Arc::new(move |_err, attempt| {
                        asked_cb.lock().unwrap().push(attempt);
                        false
                    })),
                }),
                ..Default::default()
            },
        );
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.will_reconnect);
            }
        }));

        let _peer = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().unwrap().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));
        let will_reconnect = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!will_reconnect);
        assert_eq!(*asked.lock().unwrap(), vec![1]);
        assert!(!client.inner.lock().unwrap().reconnecting);
    }
}

#[tokio::test]
async fn reconnect_loop_retries_immediate_drop_and_stops_on_manual_connect_or_max_attempts() {
    // Part A: Reconnect attempt connects and immediately drops in the same datagram (server shutdown reasonid=11) -> keeps retrying.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 20,
                    max_delay_ms: 20,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 0,
                    should_retry: None,
                }),
                ..Default::default()
            },
        );

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().unwrap().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));

        // Attempt 1 receives initserver + immediate server shutdown (reasonid=11) in one packet.
        let peer2 = recv_init1_from_new_peer(&server, Some(peer1)).await;
        complete_loopback_handshake(
            &client.inner,
            &client.handler,
            &server,
            peer2,
            "\nnotifyclientleftview clid=7 reasonid=11 reasonmsg=stop",
        )
        .await;

        // Loop must keep going and open a 3rd socket.
        let peer3 = recv_init1_from_new_peer(&server, Some(peer2)).await;
        complete_loopback_handshake(&client.inner, &client.handler, &server, peer3, "").await;
        for _ in 0..100 {
            if client.status() == ClientStatus::Connected
                && !client.inner.lock().unwrap().reconnecting
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(client.status(), ClientStatus::Connected);
        client.disconnect().await.unwrap();
    }

    // Part B: Manual connect() during backoff wait ends the reconnect loop cleanly without extra socket.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 120,
                    max_delay_ms: 120,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 0,
                    should_retry: None,
                }),
                ..Default::default()
            },
        );

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().unwrap().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));
        for _ in 0..50 {
            if client.status() == ClientStatus::Disconnected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(client.status(), ClientStatus::Disconnected);

        // Manually connect while reconnect loop is sleeping.
        let _peer2 = connect_over_loopback(&mut client, &server, Some(peer1), "").await;

        // Wait past the 120ms backoff; loop must exit without creating a 3rd connection.
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(client.status(), ClientStatus::Connected);
        assert!(!client.inner.lock().unwrap().reconnecting);
        client.disconnect().await.unwrap();
    }

    // Part C: Permanent refusal (RemovedError server kick reasonid=5) does NOT reconnect.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 15,
                    max_delay_ms: 15,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 3,
                    should_retry: None,
                }),
                ..Default::default()
            },
        );
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.will_reconnect);
            }
        }));

        let _peer1 = connect_over_loopback(
            &mut client,
            &server,
            None,
            "\nnotifyclientleftview clid=7 reasonid=5 reasonmsg=kicked invokerid=1 invokername=Admin",
        )
        .await;

        let will_reconnect = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(!will_reconnect);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!client.inner.lock().unwrap().reconnecting);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // Part D: Transient error (521) stops once max_attempts is exhausted and reports will_reconnect=false on the last failure.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::crypto::generate_identity(0),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    initial_delay_ms: 15,
                    max_delay_ms: 15,
                    factor: 1.0,
                    jitter: 0.0,
                    max_attempts: 2,
                    should_retry: None,
                }),
                ..Default::default()
            },
        );
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.will_reconnect);
            }
        }));

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;
        let close_tx = client.inner.lock().unwrap().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));

        // Initial drop -> will_reconnect = true (attempt 1 scheduled).
        assert!(
            tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap()
        );

        let mut last_peer = peer1;
        for attempt_idx in 1..=2 {
            let peer = recv_init1_from_new_peer(&server, Some(last_peer)).await;
            last_peer = peer;
            let mut dummy_crypt = Crypt::new(crate::crypto::generate_identity(0));
            let err_pkt = build_s2c_encrypted_datagram(
                &mut dummy_crypt,
                PacketType::Command,
                0,
                0,
                b"error id=521 msg=too\\smany\\sclones\\salready\\sconnected",
                true,
            );
            server.send_to(&err_pkt, peer).await.unwrap();
            let will_retry = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(will_retry, attempt_idx < 2);
        }

        for _ in 0..50 {
            if !client.inner.lock().unwrap().reconnecting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!client.inner.lock().unwrap().reconnecting);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }
}

#[tokio::test]
async fn client_inbound_syncs_own_clid_and_correlates_channelcreate_description_and_ft_status() {
    let client = Arc::new(Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=11\nchannellistfinished", &sender);
    }
    assert_eq!(client.client_id(), 11);

    // 1. channelcreate filters notifychannelcreated by own invokerid (11).
    let (rc_create, mut rx_create) = client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .register_command("channelcreate channel_name=Mine");
    {
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_lines(
            &format!(
                "notifychannelcreated cid=40 cpid=0 channel_name=Other invokerid=99 invokername=Other\n\
                 notifychannelcreated cid=41 cpid=0 channel_name=Mine invokerid=11 invokername=Bot\n\
                 error id=0 msg=ok return_code={rc_create}"
            ),
            &sender,
        );
    }
    let created = rx_create.try_recv().unwrap();
    assert_eq!(created.data.len(), 1);
    assert_eq!(created.data[0]["cid"], "41");

    // 2. channelgetdescription filters notifychanneledited by echoed cid.
    let (rc_desc, mut rx_desc) = client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .register_command("channelgetdescription cid=41");
    {
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_lines(
            &format!(
                "notifychanneledited cid=40 reasonid=9 channel_description=wrong\n\
                 notifychanneledited cid=41 reasonid=9 channel_description=right\n\
                 error id=0 msg=ok return_code={rc_desc}"
            ),
            &sender,
        );
    }
    let desc = rx_desc.try_recv().unwrap();
    assert_eq!(desc.data.len(), 1);
    assert_eq!(desc.data[0]["channel_description"], "right");

    // 3. ftinitupload turns delayed notifystatusfiletransfer (with extra_msg) into ServerError.
    let (rc_ft, mut rx_ft) = client
        .inner
        .lock()
        .unwrap()
        .cmd_track
        .register_command("ftinitupload clientftfid=7 name=/a.bin cid=0 size=16");
    {
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc_ft}"), &sender);
        assert!(rx_ft.try_recv().is_err());
        inner.handle_command_lines(
            "notifystatusfiletransfer clientftfid=7 status=2568 msg=insufficient\\sclient\\spermissions extra_msg=/a.bin",
            &sender,
        );
    }
    let ft = rx_ft.try_recv().unwrap();
    match ft.err {
        Some(Error::ServerError {
            id, extra_message, ..
        }) => {
            assert_eq!(id, "2568");
            assert_eq!(extra_message.as_deref(), Some("/a.bin"));
        }
        other => panic!("expected ServerError, got {other:?}"),
    }
}

#[tokio::test]
async fn batch_2_apis_error_fallbacks_group_recovery_view_coexistence_and_correlated_conn_info() {
    use crate::ErrorCode;
    use crate::types::{
        BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria, BanListOptions,
        BatchOptions, ChannelCreateProperties, ChannelGroupClientListOptions, ClientsKickOptions,
        ClientsMoveOptions, GroupType,
    };

    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sent: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let handler_ref = Arc::clone(&client.handler);

    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        sent_ref.lock().unwrap().push(cmd.clone());
        let rc = crate::command::parse_command(&cmd)
            .and_then(|c| c.params.get("return_code").cloned())
            .unwrap_or_default();
        let inner_ref = Arc::clone(&inner_ref);
        let handler_ref = Arc::clone(&handler_ref);
        tokio::spawn(async move {
            let sender = handler_ref.lock().unwrap().create_packet_sender();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("verifyserverpassword ") {
                if cmd.contains("5en6G6MezRroT3XKqkdPOmY") {
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("badperm") {
                    inner.handle_command_lines(
                        &format!("error id=2568 msg=denied return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!("error id=1028 msg=invalid\\sserver\\spassword return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("verifychannelpassword ") {
                if cmd.contains("cid=9 ") {
                    inner.handle_command_lines(
                        &format!("error id=768 msg=invalid\\schannelID return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("5en6G6MezRroT3XKqkdPOmY") {
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!("error id=781 msg=invalid\\schannel\\spassword return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("serverrequestconnectioninfo ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyserverconnectioninfo connection_connected_time=120 connection_ping=15.5 connection_packetloss_total=0.01 connection_packets_sent_total=99\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("channelfind ") {
                if cmd.contains("pattern=none768 ") {
                    inner.handle_command_lines(
                        &format!("error id=768 msg=invalid\\schannelID return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("pattern=empty1281 ") {
                    inner.handle_command_lines(
                        &format!("error id=1281 msg=database\\sempty return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("pattern=denied ") {
                    inner.handle_command_lines(
                        &format!("error id=2568 msg=denied return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "cid=12 channel_name=Music\\sRoom|cid=15 channel_name=Music\\s2\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("channelcreate ") {
                if cmd.contains("channel_name=Direct ") {
                    inner.handle_command_lines(
                        &format!(
                            "notifychannelcreated cid=41 cpid=0 channel_name=Other invokerid=99\n\
                             notifychannelcreated cid=42 cpid=0 channel_name=Direct invokerid=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    // Omit notifychannelcreated to exercise list_channels fallback recovery.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("channellist ") {
                inner.handle_command_lines(
                    &format!(
                        "cid=55 pid=0 channel_order=0 channel_name=Recovered\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("getconnectioninfo ") {
                // Deliver error BEFORE notifyconnectioninfo (TS6 concurrent ordering).
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
                inner.handle_command_lines(
                    "notifyconnectioninfo clid=99 connection_ping=99.0\n\
                     notifyconnectioninfo clid=7 connection_ping=22.5 connection_connected_time=5000 connection_idle_time=300 connection_client_ip=127.0.0.1 connection_client_port=40000",
                    &sender,
                );
            } else if cmd.starts_with("clientgetdbidfromuid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientdbidfromuid cluid=other= cldbid=999\n\
                         notifyclientdbidfromuid cluid=u7= cldbid=77\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("clientgetnamefromdbid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientnamefromdbid cldbid=77 cluid=u7= name=Alice\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("clientgetnamefromuid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientnamefromuid cldbid=77 cluid=u7= name=Alice\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupadd ") {
                if cmd.contains("name=VoiceList ") {
                    // Full voice list: both CommandTracker AND ViewStore must receive all rows.
                    inner.handle_command_lines(
                        &format!(
                            "notifyservergrouplist sgid=6 name=Admin type=1 iconid=0 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=75 n_member_removep=75|sgid=14 name=VoiceList type=1 iconid=0 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=75 n_member_removep=75\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    // Empty answer -> triggers list_server_groups fallback recovery.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("servergrouplist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyservergrouplist sgid=1 name=Fallback type=0 savedb=1|sgid=19 name=Fallback type=1 savedb=1|sgid=20 name=Fallback type=2 savedb=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupcopy ") {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            } else if cmd.starts_with("channelgroupadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelgrouplist cgid=5 name=Channel\\sAdmin type=1 savedb=1|cgid=21 name=Mods type=1 savedb=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupclientlist ")
                || cmd.starts_with("servergroupsbyclientid ")
                || cmd.starts_with("channelgroupclientlist ")
                || cmd.starts_with("banlist ")
                || cmd.starts_with("banfind ")
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty return_code={rc}"),
                    &sender,
                );
            } else if cmd.starts_with("banadd ") {
                if cmd.contains("uid=withid ") {
                    inner.handle_command_lines(
                        &format!("banid=88\nerror id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else {
                    // Voice protocol: no banid row on success.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("banclient ") {
                inner.handle_command_lines(
                    &format!("banid=31|banid=32\nerror id=0 msg=ok return_code={rc}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
        });
        Box::pin(async { Ok(()) })
    });

    // Complete handshake + welcome so cmd_track buffers inline responses and view is Live.
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.view.write().unwrap().reset();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=1\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
            &sender,
        );
    }
    assert_eq!(client.view_status(), ViewStatus::Live);

    // 1. Password verifications (1028 / 781 -> false, other errors propagated).
    assert!(client.verify_server_password("secret").await.unwrap());
    assert!(!client.verify_server_password("wrong").await.unwrap());
    assert!(client.verify_channel_password(3, "secret").await.unwrap());
    assert!(!client.verify_channel_password(3, "wrong").await.unwrap());
    assert!(
        client
            .verify_channel_password(9, "wrong")
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::ChannelInvalidID)
    );

    // 2. Server connection info (seconds -> ms).
    let srv_conn = client.get_server_connection_info().await.unwrap();
    assert_eq!(srv_conn.connected_time_ms, 120_000);
    assert_eq!(srv_conn.packets_sent, 99);
    assert!((srv_conn.ping_ms - 15.5).abs() < 1e-9);

    // 3. Channel find (768 & 1281 -> empty, 2568 -> Err) & create_channel (direct + fallback).
    assert_eq!(client.find_channels("Music").await.unwrap().len(), 2);
    assert!(client.find_channels("none768").await.unwrap().is_empty());
    assert!(client.find_channels("empty1281").await.unwrap().is_empty());
    assert!(
        client
            .find_channels("denied")
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::PermissionsClientInsufficient)
    );
    assert_eq!(
        client
            .create_channel(&ChannelCreateProperties::new("Direct"))
            .await
            .unwrap(),
        42
    );
    assert_eq!(
        client
            .create_channel(&ChannelCreateProperties::new("Recovered"))
            .await
            .unwrap(),
        55
    );

    // 4. Correlated get_client_connection_info (error arrived before notifyconnectioninfo) + lookups.
    let cli_conn = client.get_client_connection_info(7).await.unwrap();
    assert_eq!(cli_conn.id, 7);
    assert!((cli_conn.ping_ms - 22.5).abs() < 1e-9);
    assert_eq!(cli_conn.connected_time_ms, 5000);
    assert_eq!(cli_conn.port, Some(40000));
    assert_eq!(client.get_client_dbid_by_uid("u7=").await.unwrap(), 77);
    assert_eq!(
        client.get_client_name_by_dbid(77).await.unwrap().name,
        "Alice"
    );
    assert_eq!(
        client
            .get_client_name_by_uid("u7=")
            .await
            .unwrap()
            .database_id,
        77
    );

    // 5. Server/channel group creation: full notifyservergrouplist feeds BOTH command caller AND ViewStore!
    let created_sg = client
        .create_server_group("VoiceList", GroupType::Regular)
        .await
        .unwrap();
    assert_eq!(created_sg, 14);
    assert!(client.server_group(14).is_some());
    assert!(client.server_group(6).is_some());

    // Empty reply recovery picks exact type (Regular -> 19, not Template 1 or Query 20).
    let recovered_sg = client
        .create_server_group("Fallback", GroupType::Regular)
        .await
        .unwrap();
    assert_eq!(recovered_sg, 19);

    // copy_server_group onto existing target != 0 returns target directly without list fallback.
    let sent_before_copy = sent.lock().unwrap().len();
    assert_eq!(
        client
            .copy_server_group(6, 7, "Existing", GroupType::Regular)
            .await
            .unwrap(),
        7
    );
    assert_eq!(sent.lock().unwrap().len(), sent_before_copy + 1);

    let created_cg = client
        .create_channel_group("Mods", GroupType::Regular)
        .await
        .unwrap();
    assert_eq!(created_cg, 21);
    assert!(client.channel_group(21).is_some());

    // 6. 1281 empty fallbacks on group memberships and bans.
    assert!(
        client
            .list_server_group_clients(6, true)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .get_server_groups_by_client(77)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_group_clients(ChannelGroupClientListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_bans(BanListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .find_bans(&BanCriteria {
                ip: Some("1.2.3.4".into()),
                ..BanCriteria::default()
            })
            .await
            .unwrap()
            .is_empty()
    );

    // 7. Bans: add_ban returns None on voice & Some(id) when reported; ban_client / ban_clients parse multiple ids.
    assert_eq!(
        client
            .add_ban(&BanAddOptions {
                uid: Some("voice".into()),
                ..BanAddOptions::default()
            })
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        client
            .add_ban(&BanAddOptions {
                uid: Some("withid".into()),
                ..BanAddOptions::default()
            })
            .await
            .unwrap(),
        Some(88)
    );
    assert_eq!(
        client
            .ban_client(5, &BanClientOptions::default())
            .await
            .unwrap(),
        vec![31, 32]
    );
    assert_eq!(
        client
            .ban_clients(&[5, 6], &BanClientsOptions::default())
            .await
            .unwrap(),
        vec![31, 32]
    );

    // 8. Empty batch slices send zero commands.
    let count_before_empty = sent.lock().unwrap().len();
    client
        .move_clients(&[], 1, &ClientsMoveOptions::default())
        .await
        .unwrap();
    client
        .kick_clients(&[], KickReason::Channel, &ClientsKickOptions::default())
        .await
        .unwrap();
    client.mute_clients(&[]).await.unwrap();
    client.unmute_clients(&[]).await.unwrap();
    client
        .add_clients_to_server_group(6, &[], BatchOptions::default())
        .await
        .unwrap();
    client
        .remove_clients_from_server_group(6, &[], BatchOptions::default())
        .await
        .unwrap();
    assert!(
        client
            .ban_clients(&[], &BanClientsOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(sent.lock().unwrap().len(), count_before_empty);
}

#[tokio::test]
async fn batch3_file_browser_and_control_commands_end_to_end() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "files-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftgetfilelist ") {
                let cid = parsed.params.get("cid").map(String::as_str).unwrap_or("");
                let path = parsed.params.get("path").map(String::as_str).unwrap_or("");
                if cid == "99" {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=999 path=\\/ name=wrong.txt size=1 datetime=1 type=1\n\
                             notifyfilelist cid=5 path=\\/ name=docs size=0 datetime=1700000000 type=0|name=root.txt size=12 datetime=1700000000123 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/docs" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=5 path=\\/docs name=sub size=0 datetime=0 type=0|name=a.md size=20 datetime=1700000001 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/docs/sub" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=5 path=\\/docs\\/sub name=deep.bin size=99 datetime=1700000002000 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftgetfileinfo ") {
                if cmd.contains("|") {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfileinfo cid=5 name=\\/a.txt size=10 datetime=1700000000000000000|name=\\/b.txt size=20 datetime=1700000005\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfileinfo cid=5 name=\\/root.txt size=12 datetime=1700000000123000000\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftlist ") {
                if sent_ref
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|c| c.starts_with("ftlist "))
                    .count()
                    == 1
                {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfiletransferlist clid=3 path=\\/ name=up.bin size=100 sizedone=40 clientftfid=1 serverftfid=8 sender=1 status=1 current_speed=50 average_speed=40 runtime=3\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. list_files filters mismatched cid and falls back to [] on 1281.
    let entries = client
        .list_files(
            5,
            "/",
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].is_directory);
    assert_eq!(entries[0].name, "docs");
    assert!(!entries[1].is_directory);
    assert_eq!(entries[1].size, 12);
    assert_eq!(entries[1].modified_at_ms, Some(1_700_000_000_123));
    assert!(
        client
            .list_files(99, "/", &FileOptions::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 2. list_files_recursive respects DFS order, path joining, max_depth=2, and rejects 0.
    let shallow = client
        .list_files_recursive(
            5,
            "/",
            &FileTreeOptions {
                max_depth: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let shallow_paths: Vec<&str> = shallow.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        shallow_paths,
        vec!["/docs", "/docs/sub", "/docs/a.md", "/root.txt"]
    );

    let deep = client
        .list_files_recursive(5, "/", &FileTreeOptions::default())
        .await
        .unwrap();
    let deep_paths: Vec<&str> = deep.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        deep_paths,
        vec![
            "/docs",
            "/docs/sub",
            "/docs/sub/deep.bin",
            "/docs/a.md",
            "/root.txt"
        ]
    );
    assert!(
        client
            .list_files_recursive(
                5,
                "/",
                &FileTreeOptions {
                    max_depth: Some(0),
                    ..Default::default()
                },
            )
            .await
            .is_err()
    );

    // 3. get_file_info & batch get_file_infos.
    let single = client
        .get_file_info(5, "root.txt", &FileOptions::default())
        .await
        .unwrap();
    assert_eq!(single.size, 12);
    assert_eq!(single.modified_at_ms, Some(1_700_000_000_123));

    let batch = client
        .get_file_infos(
            5,
            &["a.txt".into(), "/b.txt".into()],
            &FileOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].size, 10);
    assert_eq!(batch[1].size, 20);
    assert!(
        client
            .get_file_infos(5, &[], &FileOptions::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 4. create_directory, rename_file (cross-channel), delete_file, stop_file_transfer, list_active_transfers.
    client
        .create_directory(
            5,
            "dir",
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .rename_file(
            5,
            "a.txt",
            "b.txt",
            &FileRenameOptions {
                password: Some("srcpw".into()),
                target_channel_id: Some(7),
                target_channel_password: Some("dstpw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .delete_file(
            5,
            &["a.txt".into(), "/b.txt".into()],
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .stop_file_transfer(
            8,
            &FileTransferStopOptions {
                remove_partial_file: true,
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    let active = client.list_active_transfers().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].server_file_transfer_id, 8);
    assert_eq!(active[0].runtime_ms, 3000);
    assert!(client.list_active_transfers().await.unwrap().is_empty());

    let log = sent.lock().unwrap();
    assert!(
        log.iter()
            .any(|c| c.starts_with("ftrenamefile ") && c.contains("tcid=7") && c.contains("tcpw="))
    );
    assert!(
        log.iter()
            .any(|c| c.starts_with("ftstop serverftfid=8 delete=1"))
    );
}

#[tokio::test]
async fn batch3_one_stop_upload_download_resume_cleanup_and_host_backfill() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "ft-bot".into(),
        ClientOptions::default(),
    );
    assert_eq!(client.address(), "127.0.0.1:9987");
    assert_eq!(client.remote_host(), None);
    // Disconnected client must not fall back to raw address() for file transfers.
    assert!(matches!(
        crate::transfer::resolve_transfer_host(&client, None, Some("0.0.0.0")),
        Err(Error::FileTransfer(_))
    ));
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.connected_host = Some("127.0.0.1".into());
        inner.cmd_track.signal_welcome_complete();
    }
    assert_eq!(client.remote_host().as_deref(), Some("127.0.0.1"));

    // Spawn a local TCP mock transfer server accepting upload (resume seekpos=5) and download (seekpos=4).
    let up_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    let up_server = tokio::spawn(async move {
        let (mut sock, _) = up_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8 + 6]; // "up-key00" (8) + " world" (6)
        sock.read_exact(&mut buf).await.unwrap();
        buf
    });

    let dn_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dn_port = dn_listener.local_addr().unwrap().port();
    let dn_server = tokio::spawn(async move {
        let (mut sock, _) = dn_listener.accept().await.unwrap();
        let mut key = [0u8; 8];
        sock.read_exact(&mut key).await.unwrap();
        assert_eq!(&key, b"dn-key00");
        sock.write_all(b"o world").await.unwrap();
    });

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftinitupload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let port = if name == "/unreachable.bin" {
                    1
                } else {
                    up_port
                };
                // Server reports wildcard ip=0.0.0.0 -> client must auto-fill client.remote_host() ("127.0.0.1").
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartupload clientftfid={cftid} serverftfid=15 ftkey=up-key00 port={port} seekpos=5 ip=0.0.0.0"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftgetfileinfo ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyfileinfo cid=2 name=\\/resume.txt size=11 datetime=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftinitdownload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let size = if name == "/huge.bin" { 10_000 } else { 11 };
                // Server reports wildcard ip=:: -> client must auto-fill client.remote_host() ("127.0.0.1").
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartdownload clientftfid={cftid} serverftfid=22 ftkey=dn-key00 port={dn_port} size={size} ip=::"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. One-stop resumed upload with auto-filled host & size verification.
    client
        .upload_file(
            2,
            "resume.txt",
            b"hello world",
            &crate::UploadFileOptions {
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(up_server.await.unwrap(), b"up-key00 world");

    // 2. One-stop resumed download with auto-filled host.
    let downloaded = client
        .download_file(
            2,
            "resume.txt",
            &crate::DownloadFileOptions {
                seek_position: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(downloaded, b"o world");
    dn_server.await.unwrap();

    // 3. Oversized download is rejected before dialing and sends ftstop cleanup (also verified via FileTransfer handle).
    let ft = crate::FileTransfer::new(
        &client,
        crate::FileTransferDefaults {
            max_size: Some(64),
            ..Default::default()
        },
    );
    let err = ft
        .download(2, "huge.bin", &crate::DownloadFileOptions::default())
        .await
        .expect_err("oversized download must fail");
    assert!(matches!(err, Error::FileTransfer(_)));

    // 4. Dial failure triggers best-effort ftstop cleanup.
    let dial_err = client
        .upload_file(
            2,
            "unreachable.bin",
            b"hello world",
            &crate::UploadFileOptions::default(),
        )
        .await
        .expect_err("closed port must fail");
    assert!(matches!(dial_err, Error::FileTransfer(_)));

    let cmds = sent.lock().unwrap();
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("ftstop serverftfid=22 delete=0"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("ftstop serverftfid=15 delete=0"))
    );
}

#[tokio::test]
async fn batch3_icons_and_avatars_end_to_end_with_optional_host() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "media-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.connected_host = Some("127.0.0.1".into());
        inner.cmd_track.signal_welcome_complete();
    }

    let icon_bytes = b"\x89PNG-icon-payload";
    let expected_icon_id = crate::icon_id_of(icon_bytes);
    let expected_icon_name = crate::classic_icon_path(expected_icon_id);

    let avatar_bytes = b"avatar-img-bytes";
    let expected_avatar_stored = crate::classic_avatar_path(&client.uid()).unwrap();

    let up_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    let up_task = tokio::spawn(async move {
        // Accept two uploads: icon then avatar.
        let mut received = Vec::new();
        for expected_len in [8 + icon_bytes.len(), 8 + avatar_bytes.len()] {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; expected_len];
            sock.read_exact(&mut buf).await.unwrap();
            received.push(buf);
        }
        received
    });

    let dn_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dn_port = dn_listener.local_addr().unwrap().port();
    let dn_task = tokio::spawn(async move {
        let (mut sock, _) = dn_listener.accept().await.unwrap();
        let mut key = [0u8; 8];
        sock.read_exact(&mut key).await.unwrap();
        sock.write_all(icon_bytes).await.unwrap();
    });

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    let icon_name_for_mock = expected_icon_name.clone();
    let avatar_name_for_mock = expected_avatar_stored.clone();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        let icon_name_for_mock = icon_name_for_mock.clone();
        let avatar_name_for_mock = avatar_name_for_mock.clone();
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftinitupload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartupload clientftfid={cftid} serverftfid=31 ftkey=medkey01 port={up_port} seekpos=0"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftgetfileinfo ") {
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let size = if name == icon_name_for_mock {
                    icon_bytes.len()
                } else {
                    assert_eq!(name, avatar_name_for_mock);
                    avatar_bytes.len()
                };
                let esc_name = crate::command::escape(&name).0;
                inner.handle_command_lines(
                    &format!(
                        "notifyfileinfo cid=0 name={esc_name} size={size} datetime=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftinitdownload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                if name == "/icon_777" {
                    inner.handle_command_lines(
                        &format!(
                            "error id=0 msg=ok return_code={rc}\n\
                             notifystatusfiletransfer clientftfid={cftid} status=2051 msg=file\\snot\\sfound"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=0 msg=ok return_code={rc}\n\
                             notifystartdownload clientftfid={cftid} serverftfid=32 ftkey=medkey02 port={dn_port} size={}",
                            icon_bytes.len()
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftdeletefile ") && cmd.contains("name=\\/avatar_") {
                inner.handle_command_lines(
                    &format!("error id=2054 msg=invalid\\sfile\\spath return_code={rc}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. upload_icon (auto-host) + size cap refusal + download_icon (found & missing 2051 -> None) + remove_icon.
    let too_big = client
        .upload_icon(
            icon_bytes,
            &crate::AvatarTransferOptions {
                max_size: Some(4),
                ..Default::default()
            },
        )
        .await
        .expect_err("over max_size icon must be refused locally");
    assert!(matches!(too_big, Error::FileTransfer(_)));

    let uploaded_id = client
        .upload_icon(icon_bytes, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(uploaded_id, expected_icon_id);

    let fetched_icon = client
        .download_icon(expected_icon_id, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(fetched_icon.as_deref(), Some(icon_bytes.as_slice()));
    dn_task.await.unwrap();

    assert_eq!(
        client
            .download_icon(777, &crate::AvatarTransferOptions::default())
            .await
            .unwrap(),
        None
    );
    client.remove_icon(expected_icon_id).await.unwrap();

    // 2. All 5 icon binding commands (set + clear).
    client.set_server_icon(Some(3_009_859_579)).await.unwrap();
    client
        .set_channel_icon(2, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_channel_icon(2, None).await.unwrap();
    client
        .set_server_group_icon(6, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_channel_group_icon(8, Some(42)).await.unwrap();
    client
        .set_client_icon(19, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_client_icon(19, Some(0)).await.unwrap();

    // 3. upload_avatar (auto-host + auto-uid) & remove_avatar (2054 -> false).
    let md5 = client
        .upload_avatar(avatar_bytes, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(md5.len(), 32);
    assert!(!client.remove_avatar().await.unwrap());

    let uploaded_payloads = up_task.await.unwrap();
    assert_eq!(&uploaded_payloads[0][8..], icon_bytes);
    assert_eq!(&uploaded_payloads[1][8..], avatar_bytes);

    let cmds = sent.lock().unwrap();
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("serveredit virtualserver_icon_id=3009859579"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channeladdperm cid=2 permsid=i_icon_id permvalue=-1285107717"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channeldelperm cid=2 permsid=i_icon_id"))
    );
    assert!(cmds.iter().any(|c| c.starts_with(
        "servergroupaddperm sgid=6 permsid=i_icon_id permvalue=-1285107717 permnegated=0 permskip=0"
    )));
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channelgroupaddperm cgid=8 permsid=i_icon_id permvalue=42"))
    );
    assert!(cmds.iter().any(|c| c.starts_with(
        "clientaddperm cldbid=19 permsid=i_icon_id permvalue=-1285107717 permskip=0"
    )));
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("clientdelperm cldbid=19 permsid=i_icon_id"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with(&format!("clientupdate client_flag_avatar={md5}")))
    );
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn batch3_s3_presigned_suite_end_to_end_against_loopback_http() {
    use base64::Engine as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Server without "s3" capability rejects every S3 call before sending any command.
    let no_s3 = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "no-s3".into(),
        ClientOptions::default(),
    );
    let sent_no_s3 = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_no_s3_ref = Arc::clone(&sent_no_s3);
    *no_s3.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        sent_no_s3_ref.lock().unwrap().push(cmd);
        Box::pin(async { Ok(()) })
    });
    assert!(matches!(
        no_s3.list_s3_files(1, &S3FileOptions::default()).await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .init_s3_file_upload(1, "/a", 1, &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .init_s3_file_download(1, "/a", &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .delete_s3_file(1, &["/a".into()], &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .rename_s3_file(1, "/a", "/b", &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .upload_s3_avatar(b"img", &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .download_s3_icon(1, &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(sent_no_s3.lock().unwrap().is_empty());

    // 2. Full TS6 S3 mock + loopback HTTP storage server.
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let http_port = listener.local_addr().unwrap().port();
    let storage_map = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let storage_for_http = Arc::clone(&storage_map);
    let http_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let store = Arc::clone(&storage_for_http);
            tokio::spawn(async move {
                let mut req_buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut content_len = 0usize;
                let mut header_end = None;
                loop {
                    let n = match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    req_buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&req_buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse::<usize>().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && req_buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let Some(end) = header_end else { return };
                let head = String::from_utf8_lossy(&req_buf[..end]);
                let first_line = head.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let raw_target = parts.next().unwrap_or("/");
                let path_only = raw_target
                    .split('?')
                    .next()
                    .unwrap_or(raw_target)
                    .to_string();
                let body = req_buf[end..end + content_len].to_vec();

                if method == "PUT" {
                    store.lock().unwrap().insert(path_only, body);
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nETag: \"etag-ok\"\r\nContent-Length: 0\r\n\r\n",
                        )
                        .await;
                } else if method == "GET" {
                    let maybe = store.lock().unwrap().get(&path_only).cloned();
                    match maybe {
                        Some(data) => {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                                data.len()
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                            let _ = sock.write_all(&data).await;
                        }
                        None => {
                            let xml = "<Error><Code>NoSuchKey</Code></Error>";
                            let resp = format!(
                                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n{xml}",
                                xml.len()
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                    }
                }
                let _ = sock.shutdown().await;
            });
        }
    });

    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "s3-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.capabilities = crate::parse_server_capabilities(&HashMap::from([
            ("virtualserver_version".into(), "6.0.0-beta13.1".into()),
            (
                "virtualserver_capability_extensions".into(),
                "FILETIME, s3".into(),
            ),
        ]));
        inner.cmd_track.signal_welcome_complete();
    }
    assert!(client.server_capabilities().supports_s3());

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let rows = crate::helpers::split_command_rows(&cmd);
            let parsed_last = crate::command::parse_command(rows.last().unwrap()).unwrap();
            let rc = parsed_last
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("s3ft_getpresignedurl ") {
                let key = parsed_last.params.get("key").cloned().unwrap_or_default();
                let url = format!("http://127.0.0.1:{http_port}{key}?sig=secret");
                let esc_key = crate::command::escape(&key).0;
                let esc_url = crate::command::escape(&url).0;
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notify_presigned_urls return_code={rc}|key={esc_key} url={esc_url}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_upload_done_notification ") {
                inner.handle_command_lines(
                    &format!("notify_s3ft_upload_done return_code={rc} success=1"),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_list_files ") {
                let json = r#"{"contents":[{"key":"docs/a.txt","last_modified":"2026-06-01T00:00:00Z","size":11}]}"#;
                let b64 = base64::engine::general_purpose::STANDARD.encode(json.as_bytes());
                let esc_b64 = crate::command::escape(&b64).0;
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notify_s3ft_file_list return_code={rc} b64_json={esc_b64}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_deletefile ") || cmd.starts_with("s3ft_deletefiles ") {
                let success = if cmd.contains("fail.txt") { "0" } else { "1" };
                inner.handle_command_lines(
                    &format!("notify_s3ft_delete return_code={rc} success={success}"),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_renamefile ") || cmd.starts_with("s3ft_renamefiles ") {
                let success = if cmd.contains("bad.txt") { "0" } else { "1" };
                inner.handle_command_lines(
                    &format!("notify_s3ft_rename return_code={rc} success={success}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    let allow_http_transfer = crate::S3TransferOptions {
        allow_insecure_http: Some(true),
        ..Default::default()
    };
    let allow_http_upload = crate::UploadS3FileOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };
    let allow_http_download = crate::DownloadS3FileOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };
    let allow_http_avatar = crate::S3AvatarOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };

    // Default options refuse http: presigned URLs from the mock server.
    assert!(matches!(
        client
            .upload_s3_file(
                1,
                "docs/a.txt",
                b"hello world",
                &crate::UploadS3FileOptions::default(),
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Upload,
            status: None,
            ..
        }))
    ));

    // Upload + list + download + seek download + writer download.
    client
        .upload_s3_file(1, "docs/a.txt", b"hello world", &allow_http_upload)
        .await
        .unwrap();

    let listed = client
        .list_s3_files(1, &S3FileOptions::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, "/docs/a.txt");
    assert_eq!(listed[0].size, 11);

    let full_dl = client
        .download_s3_file(1, "docs/a.txt", &allow_http_download)
        .await
        .unwrap();
    assert_eq!(full_dl, b"hello world");

    // 200 OK fallback skipping first 6 bytes when seek_position=6.
    let tail_dl = client
        .download_s3_file(
            1,
            "docs/a.txt",
            &crate::DownloadS3FileOptions {
                seek_position: 6,
                transfer: allow_http_transfer.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(tail_dl, b"world");

    // max_size cap refuses before buffering full body with Error::S3Transfer(Download).
    assert!(matches!(
        client
            .download_s3_file(
                1,
                "docs/a.txt",
                &crate::DownloadS3FileOptions {
                    max_size: Some(4),
                    transfer: allow_http_transfer.clone(),
                    ..Default::default()
                },
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));

    // Delete single + batch + failure.
    client
        .delete_s3_file(1, &["docs/a.txt".into()], &S3FileOptions::default())
        .await
        .unwrap();
    client
        .delete_s3_file(
            1,
            &["docs/a.txt".into(), "docs/b.txt".into()],
            &S3FileOptions::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .delete_s3_file(1, &["fail.txt".into()], &S3FileOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Delete,
            ..
        }))
    ));

    // Rename single + batch + failure.
    client
        .rename_s3_file(1, "a.txt", "b.txt", &S3FileOptions::default())
        .await
        .unwrap();
    client
        .rename_s3_files(
            1,
            &[S3FileRename {
                old_path: "a.txt".into(),
                new_path: "b.txt".into(),
            }],
            &S3FileOptions::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .rename_s3_file(1, "bad.txt", "b.txt", &S3FileOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Rename,
            ..
        }))
    ));

    // All 6 S3 avatar & icon functions (including TS6 /icons/icon_<id> object path).
    let av_md5 = client
        .upload_s3_avatar(b"s3-avatar", &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(av_md5.len(), 32);
    let av_bytes = client
        .download_s3_avatar(&client.uid(), &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(av_bytes.as_deref(), Some(b"s3-avatar".as_slice()));
    client.remove_s3_avatar(&allow_http_avatar).await.unwrap();

    let ico_id = client
        .upload_s3_icon(b"s3-icon", &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(ico_id, crate::icon_id_of(b"s3-icon"));
    let expected_s3_icon = crate::s3_icon_path(ico_id);
    assert_eq!(expected_s3_icon, format!("/icons/icon_{ico_id}"));
    assert!(
        storage_map.lock().unwrap().contains_key(&expected_s3_icon),
        "S3 icon must be uploaded to /icons/icon_<id>"
    );
    assert_eq!(
        client
            .download_s3_icon(ico_id, &allow_http_avatar)
            .await
            .unwrap()
            .as_deref(),
        Some(b"s3-icon".as_slice())
    );
    // 404 turns into Ok(None) for download_s3_icon (including icon_id 0).
    assert_eq!(
        client
            .download_s3_icon(999_999, &allow_http_avatar)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        client
            .download_s3_icon(0, &allow_http_avatar)
            .await
            .unwrap(),
        None
    );

    // S3Files bound handle inherits allow_insecure_http + max_size defaults and allows per-call override.
    let s3_handle = crate::S3Files::new(
        &client,
        crate::S3Defaults {
            allow_insecure_http: Some(true),
            max_size: Some(4),
            ..Default::default()
        },
    );
    // Per-call allow_insecure_http: Some(false) tightens a Some(true) handle default.
    assert!(matches!(
        s3_handle
            .download(
                1,
                "docs/a.txt",
                &crate::DownloadS3FileOptions {
                    transfer: crate::S3TransferOptions {
                        allow_insecure_http: Some(false),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));
    // defaults.max_size applies to S3Files::download_icon and S3Files::download_avatar.
    assert!(matches!(
        s3_handle
            .download_icon(ico_id, &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));
    assert!(matches!(
        s3_handle
            .download_avatar(&client.uid(), &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));

    client
        .remove_s3_icon(ico_id, &S3FileOptions::default())
        .await
        .unwrap();
    let esc_s3_icon = crate::command::escape(&expected_s3_icon).0;
    assert!(
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("s3ft_deletefile ") && c.contains(&format!("key={esc_s3_icon}")))
    );

    http_task.abort();
}

#[tokio::test]
async fn batch4_permissions_end_to_end() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "perm-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let empty_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reset_via_notify = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent_ref = Arc::clone(&sent);
    let empty_ref = Arc::clone(&empty_mode);
    let reset_ref = Arc::clone(&reset_via_notify);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());

    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let empty_ref = Arc::clone(&empty_ref);
        let reset_ref = Arc::clone(&reset_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            let clean = cmd
                .rsplit_once(" return_code=")
                .map(|(head, _)| head.to_string())
                .unwrap_or_else(|| cmd.clone());
            let rc = crate::command::parse_command(&cmd)
                .and_then(|c| c.params.get("return_code").cloned())
                .unwrap_or_default();
            sent_ref.lock().unwrap().push(clean.clone());
            let mut inner = inner_ref.lock().unwrap();

            let is_empty = empty_ref.load(std::sync::atomic::Ordering::Acquire);
            if is_empty
                && (clean == "permissionlist"
                    || clean.starts_with("permfind ")
                    || clean.starts_with("permoverview ")
                    || clean.starts_with("servergrouppermlist ")
                    || clean.starts_with("channelgrouppermlist ")
                    || clean.starts_with("channelpermlist ")
                    || clean.starts_with("clientpermlist ")
                    || clean.starts_with("channelclientpermlist "))
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
                return Ok(());
            }

            if clean == "permissionlist" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermissionlist group_id_end=0|permname=b_first permdesc=First|permname=i_second permdesc=Second\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permidgetbyname permsid=i_client_talk_power" {
                inner.handle_command_lines(
                    &format!(
                        "permsid=i_client_talk_power permid=204\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permidgetbyname permsid=missing_ok" {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            } else if clean == "permidgetbyname permsid=unknown_err" {
                inner.handle_command_lines(
                    &format!("error id=2562 msg=invalid\\spermission\\sID return_code={rc}"),
                    &sender,
                );
            } else if clean.starts_with("permidgetbyname permsid=a|permsid=b") {
                inner.handle_command_lines(
                    &format!(
                        "permsid=a permid=10|permsid=b permid=20\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("permfind ") {
                inner.handle_command_lines(
                    &format!(
                        "notifypermfind t=0 id1=6 id2=0 p=204|t=3 id1=2 id2=5 p=204\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=i_client_move_power" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=i_client_move_power permid=204 permvalue=75\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permid=204" {
                // TS3 voice protocol sends nameless row.
                inner.handle_command_lines(
                    &format!(
                        "permsid=i_client_move_power permid=204 permvalue=75\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=a_name|permsid=c_name" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=a_name permid=1 permvalue=10|permsid=c_name permid=3 permvalue=30\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permid=2|permid=4|permid=2" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=b_id permid=2 permvalue=20|permsid=d_id permid=4 permvalue=40|permsid=b_id permid=2 permvalue=20\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=short_a|permsid=short_b" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=short_a permid=1 permvalue=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("permoverview ") {
                inner.handle_command_lines(
                    &format!(
                        "notifypermoverview t=0 id1=6 id2=0 p=25 v=75 n=0 s=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permreset" {
                if reset_ref.load(std::sync::atomic::Ordering::Acquire) {
                    inner.handle_command_lines(
                        &format!(
                            "notifytokenadd token=reset-via-notify\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "token=reset-plain-token\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if clean.starts_with("servergrouppermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyservergrouppermlist sgid=99 permsid=wrong permvalue=1|\
                         sgid=6 permsid=i_icon_id permvalue=42 permnegated=1 permskip=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelgrouppermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelgrouppermlist cgid=4 permid=86 permvalue=50 permnegated=0 permskip=0\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelpermlist cid=2 permsid=i_channel_needed_join_power permvalue=25\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("clientpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientpermlist cldbid=3 permid=12 permvalue=5 permskip=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelclientpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelclientpermlist cid=2 cldbid=3 permsid=b_channel_join_permanent permvalue=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // Global queries & reset
    let cat = client.list_permissions().await.unwrap();
    assert_eq!(cat.len(), 2);
    assert_eq!(cat[0].id, 1);
    assert_eq!(cat[0].name, "b_first");
    assert_eq!(cat[1].id, 2);

    assert_eq!(
        client
            .get_permission_id_by_name("i_client_talk_power")
            .await
            .unwrap(),
        Some(204)
    );
    assert_eq!(
        client
            .get_permission_id_by_name("missing_ok")
            .await
            .unwrap(),
        None
    );
    assert!(
        client
            .get_permission_id_by_name("unknown_err")
            .await
            .unwrap_err()
            .is_server_error_code(crate::ErrorCode::PermissionInvalidPermID)
    );
    assert_eq!(
        client
            .get_permission_ids_by_name(&["a", "b"])
            .await
            .unwrap(),
        vec![
            crate::PermissionIdMapping {
                name: "a".into(),
                id: 10,
            },
            crate::PermissionIdMapping {
                name: "b".into(),
                id: 20,
            },
        ]
    );
    assert!(
        client
            .get_permission_ids_by_name::<&str>(&[])
            .await
            .unwrap()
            .is_empty()
    );

    let locs = client.find_permission(204u32).await.unwrap();
    assert_eq!(
        locs,
        vec![
            crate::PermissionLocation::ServerGroup {
                server_group_id: 6,
                permission_id: 204,
            },
            crate::PermissionLocation::ChannelGroup {
                channel_id: 2,
                channel_group_id: 5,
                permission_id: 204,
            },
        ]
    );

    let own_by_name = client
        .get_own_permission("i_client_move_power")
        .await
        .unwrap();
    assert_eq!(own_by_name.id, 204);
    assert_eq!(own_by_name.value, 75);
    let own_by_id = client.get_own_permission(204u32).await.unwrap();
    assert_eq!(own_by_id.name, "i_client_move_power");

    // Mixed get_own_permissions splits into 2 commands and restores caller order.
    let mixed = client
        .get_own_permissions(&[
            2u32.into(),
            "a_name".into(),
            4u32.into(),
            "c_name".into(),
            2u32.into(),
        ])
        .await
        .unwrap();
    assert_eq!(
        mixed.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["b_id", "a_name", "d_id", "c_name", "b_id"]
    );
    assert!(
        client
            .get_own_permissions(&["short_a".into(), "short_b".into()])
            .await
            .is_err()
    );

    let ov = client.get_permission_overview(1, 3).await.unwrap();
    assert_eq!(ov.len(), 1);
    assert_eq!(ov[0].value, 75);
    assert!(ov[0].skip);

    assert_eq!(
        client.reset_permissions().await.unwrap(),
        "reset-plain-token"
    );
    reset_via_notify.store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        client.reset_permissions().await.unwrap(),
        "reset-via-notify"
    );

    // All 5 entity permlists (with echo filtering verified on servergrouppermlist).
    let sg_perms = client
        .list_server_group_permissions(6, crate::PermissionListOptions { permsid: true })
        .await
        .unwrap();
    assert_eq!(sg_perms.len(), 1);
    assert_eq!(
        sg_perms[0].permission,
        crate::PermissionKey::from("i_icon_id")
    );
    assert!(sg_perms[0].negated && sg_perms[0].skip);

    assert_eq!(
        client
            .list_channel_group_permissions(4, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_channel_permissions(2, crate::PermissionListOptions { permsid: true })
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_client_permissions(3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_channel_client_permissions(2, 3, crate::PermissionListOptions { permsid: true })
            .await
            .unwrap()
            .len(),
        1
    );

    // Single & batch add/delete across all 6 entity/ByType kinds.
    client
        .add_server_group_permission(
            6,
            "i_client_talk_power",
            75,
            crate::ServerGroupPermissionOptions {
                negated: true,
                skip: false,
            },
        )
        .await
        .unwrap();
    client
        .add_server_group_permissions(
            6,
            &[crate::ServerGroupPermissionValue::new(
                "i_client_talk_power",
                75,
                false,
                true,
            )],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_server_group_permission(6, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_server_group_permissions(
            6,
            &["i_client_talk_power".into()],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .add_server_group_permission_by_type(
            crate::GroupAutoUpdateType::ServerAdmin,
            "i_client_talk_power",
            75,
            crate::ServerGroupPermissionOptions::default(),
        )
        .await
        .unwrap();
    client
        .add_server_group_permissions_by_type(
            crate::GroupAutoUpdateType::QueryGuest,
            &[crate::ServerGroupPermissionValue::new(
                7u32, 1, false, false,
            )],
        )
        .await
        .unwrap();
    client
        .delete_server_group_permission_by_type(crate::GroupAutoUpdateType::ServerAdmin, 7u32)
        .await
        .unwrap();
    client
        .delete_server_group_permissions_by_type(
            crate::GroupAutoUpdateType::QueryGuest,
            &[7u32.into()],
        )
        .await
        .unwrap();
    client
        .add_channel_group_permission(4, "i_client_talk_power", 50)
        .await
        .unwrap();
    client
        .add_channel_group_permissions(
            4,
            &[crate::PermissionValue::new("i_client_talk_power", 50)],
            BatchOptions::default(),
        )
        .await
        .unwrap();
    client
        .delete_channel_group_permission(4, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_channel_group_permissions(
            4,
            &["i_client_talk_power".into()],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client.add_channel_permission(2, 86u32, 10).await.unwrap();
    client
        .add_channel_permissions(
            2,
            &[crate::PermissionValue::new(86u32, 10)],
            BatchOptions::default(),
        )
        .await
        .unwrap();
    client.delete_channel_permission(2, 86u32).await.unwrap();
    client
        .delete_channel_permissions(2, &[86u32.into()])
        .await
        .unwrap();
    client
        .add_client_permission(
            3,
            "i_client_talk_power",
            20,
            crate::ClientPermissionOptions { skip: true },
        )
        .await
        .unwrap();
    client
        .add_client_permissions(
            3,
            &[crate::ClientPermissionValue::new(
                "i_client_talk_power",
                20,
                true,
            )],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_client_permission(3, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_client_permissions(3, &["i_client_talk_power".into()])
        .await
        .unwrap();
    client
        .add_channel_client_permission(2, 3, "i_client_talk_power", 30)
        .await
        .unwrap();
    client
        .add_channel_client_permissions(
            2,
            3,
            &[crate::PermissionValue::new("i_client_talk_power", 30)],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_channel_client_permission(2, 3, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_channel_client_permissions(2, 3, &["i_client_talk_power".into()])
        .await
        .unwrap();

    // 1281 empty fallbacks across every permission list / find / overview.
    empty_mode.store(true, std::sync::atomic::Ordering::Release);
    assert!(client.list_permissions().await.unwrap().is_empty());
    assert!(client.find_permission(204u32).await.unwrap().is_empty());
    assert!(
        client
            .get_permission_overview(1, 3)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_server_group_permissions(6, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_group_permissions(4, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_permissions(2, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_client_permissions(3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_client_permissions(2, 3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn batch4_client_db_paging_custom_properties_and_whoami_end_to_end() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "db-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let db_mode = Arc::new(Mutex::new(String::from("1281_end")));
    let sent_ref = Arc::clone(&sent);
    let db_mode_ref = Arc::clone(&db_mode);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());

    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let db_mode_ref = Arc::clone(&db_mode_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            let clean = cmd
                .rsplit_once(" return_code=")
                .map(|(head, _)| head.to_string())
                .unwrap_or_else(|| cmd.clone());
            let rc = crate::command::parse_command(&cmd)
                .and_then(|c| c.params.get("return_code").cloned())
                .unwrap_or_default();
            sent_ref.lock().unwrap().push(clean.clone());
            let mut inner = inner_ref.lock().unwrap();

            if clean.starts_with("clientdblist") {
                let mode = db_mode_ref.lock().unwrap().clone();
                match mode.as_str() {
                    "1281_end" => match clean.as_str() {
                        "clientdblist start=0 duration=2" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        "clientdblist start=2 duration=2" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=3 client_nickname=c3|cldbid=4 client_nickname=c4\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        _ => {
                            inner.handle_command_lines(
                                &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                                &sender,
                            );
                        }
                    },
                    "short_cap" => match clean.as_str() {
                        "clientdblist start=0 duration=100" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        "clientdblist start=2 duration=100" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=3 client_nickname=c3|cldbid=4 client_nickname=c4\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        _ => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=5 client_nickname=c5\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                    },
                    "stagnant" => {
                        inner.handle_command_lines(
                            &format!(
                                "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                 error id=0 msg=ok return_code={rc}"
                            ),
                            &sender,
                        );
                    }
                    "err_page2" => {
                        if clean.contains("start=0") {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        } else {
                            inner.handle_command_lines(
                                &format!("error id=2568 msg=insufficient\\sclient\\spermissions return_code={rc}"),
                                &sender,
                            );
                        }
                    }
                    _ => {
                        inner.handle_command_lines(
                            &format!(
                                "notifyclientdblist cldbid=3 client_nickname=admin client_login_name=svc count=42\n\
                                 error id=0 msg=ok return_code={rc}"
                            ),
                            &sender,
                        );
                    }
                }
            } else if clean == "clientdbfind pattern=Alice%" {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientdbfind cldbid=9|cldbid=12\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "clientdbfind pattern=nobody -uid" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "clientdbinfo cldbid=14" {
                inner.handle_command_lines(
                    &format!(
                        "client_unique_identifier=u14= client_nickname=Bob client_flag_avatar=abc client_total_bytes_uploaded=10\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "custominfo cldbid=1" {
                inner.handle_command_lines(
                    &format!(
                        "cldbid=1 ident=zz_a value=hello\\sworld|ident=zz_pipe value=a\\pb\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "custominfo cldbid=2" {
                inner.handle_command_lines(
                    &format!("error id=512 msg=invalid\\sclientID return_code={rc}"),
                    &sender,
                );
            } else if clean == "custominfo cldbid=3" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "customsearch ident=q pattern=%" {
                inner.handle_command_lines(
                    &format!(
                        "cldbid=13 ident=q value=a|cldbid=14 ident=q value=b\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "customsearch ident=none pattern=%" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "whoami" {
                inner.handle_command_lines(
                    &format!(
                        "virtualserver_status=online virtualserver_id=1 virtualserver_port=9987 client_id=42 client_channel_id=3 client_nickname=Bot client_database_id=9 virtualserver_uuid=ef59 client_origin_server_id=2\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "version" {
                inner.handle_command_lines(
                    &format!(
                        "version=6.0.0-beta13.1 build=12345 platform=Linux\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // Reject page_size == 0 before sending.
    assert!(
        client
            .iterate_client_database(crate::PagingOptions { page_size: 0 })
            .is_err()
    );
    assert!(sent.lock().unwrap().is_empty());

    // 1. Paging walks until 1281.
    let mut pager = client
        .iterate_client_database(crate::PagingOptions { page_size: 2 })
        .unwrap();
    let mut ids = Vec::new();
    while let Some(entry) = pager.next().await.unwrap() {
        ids.push(entry.database_id);
    }
    assert_eq!(ids, vec![1, 2, 3, 4]);

    // 2. Short first page (server capped to 2 despite page_size=100) keeps going and stops on page of len 1.
    *db_mode.lock().unwrap() = "short_cap".into();
    let all = client
        .list_all_client_database(crate::PagingOptions::default())
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|e| e.database_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );

    // 3. Stagnant server ignoring `start` stops after 2 requests instead of infinite looping.
    *db_mode.lock().unwrap() = "stagnant".into();
    let before = sent.lock().unwrap().len();
    let stagnant = client
        .list_all_client_database(crate::PagingOptions { page_size: 2 })
        .await
        .unwrap();
    assert_eq!(
        stagnant.iter().map(|e| e.database_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(sent.lock().unwrap().len() - before, 2);

    // 4. Non-1281 error propagates mid-walk.
    *db_mode.lock().unwrap() = "err_page2".into();
    let mut err_pager = client
        .iterate_client_database(crate::PagingOptions { page_size: 2 })
        .unwrap();
    assert_eq!(err_pager.next_page().await.unwrap().unwrap().len(), 2);
    assert!(
        err_pager
            .next_page()
            .await
            .unwrap_err()
            .is_server_error_code(crate::ErrorCode::PermissionsClientInsufficient)
    );

    // 5. list_client_database with -count + find / info / edit / delete.
    *db_mode.lock().unwrap() = "count".into();
    let counted = client
        .list_client_database(crate::ClientDatabasePageOptions {
            start: Some(0),
            limit: Some(10),
            count: true,
        })
        .await
        .unwrap();
    assert_eq!(counted[0].total_count, Some(42));
    assert_eq!(counted[0].login_name.as_deref(), Some("svc"));

    assert_eq!(
        client.find_client_database("Alice%").await.unwrap(),
        vec![9, 12]
    );
    assert!(
        client
            .find_client_database_by_uid("nobody")
            .await
            .unwrap()
            .is_empty()
    );
    let info = client.get_client_database_info(14).await.unwrap();
    assert_eq!(info.database_id, 14);
    assert_eq!(info.avatar_hash.as_deref(), Some("abc"));
    assert_eq!(info.total_bytes_uploaded, Some(10));
    client
        .edit_client_database(
            14,
            &crate::ClientDatabaseEditOptions {
                description: Some("note".into()),
            },
        )
        .await
        .unwrap();
    client.delete_client_database(14).await.unwrap();

    // 6. Custom properties (including 512 and 1281 empty fallbacks).
    client
        .set_custom_property(1, "zz_a", "hello world")
        .await
        .unwrap();
    client.delete_custom_property(1, "zz_a").await.unwrap();
    assert_eq!(
        client.get_custom_properties(1).await.unwrap(),
        vec![
            crate::CustomProperty {
                ident: "zz_a".into(),
                value: "hello world".into(),
            },
            crate::CustomProperty {
                ident: "zz_pipe".into(),
                value: "a|b".into(),
            },
        ]
    );
    assert!(client.get_custom_properties(2).await.unwrap().is_empty());
    assert!(client.list_custom_properties(3).await.unwrap().is_empty());
    assert_eq!(
        client.find_custom_property("q", "%").await.unwrap().len(),
        2
    );
    assert!(
        client
            .find_custom_property("none", "%")
            .await
            .unwrap()
            .is_empty()
    );

    // 7. who_am_i & get_version.
    let me = client.who_am_i().await.unwrap();
    assert_eq!(me.client_id, 42);
    assert_eq!(me.channel_id, 3);
    assert_eq!(me.database_id, 9);
    assert_eq!(me.server_uuid.as_deref(), Some("ef59"));
    assert_eq!(me.origin_server_id, 2);

    let ver = client.get_version().await.unwrap();
    assert_eq!(ver.version, "6.0.0-beta13.1");
    assert_eq!(ver.build, 12345);
    assert_eq!(ver.platform, "Linux");
}

#[tokio::test]
async fn batch4_credentials_temp_passwords_messages_complaints_and_log_end_to_end() {
    let client = Client::new(
        crate::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "cred-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let empty_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let empty_ref = Arc::clone(&empty_mode);
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());

    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let empty_ref = Arc::clone(&empty_ref);
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            let clean = cmd
                .rsplit_once(" return_code=")
                .map(|(head, _)| head.to_string())
                .unwrap_or_else(|| cmd.clone());
            let rc = crate::command::parse_command(&cmd)
                .and_then(|c| c.params.get("return_code").cloned())
                .unwrap_or_default();
            sent_ref.lock().unwrap().push(clean.clone());
            let mut inner = inner_ref.lock().unwrap();

            if empty_ref.load(std::sync::atomic::Ordering::Acquire)
                && (clean == "privilegekeylist"
                    || clean == "servertemppasswordlist"
                    || clean.starts_with("apikeylist")
                    || clean == "messagelist"
                    || clean.starts_with("complainlist")
                    || clean.starts_with("logview"))
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
                return Ok(());
            }

            if clean.starts_with("privilegekeyadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifytokenadd token=TOK-123\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "privilegekeylist" {
                inner.handle_command_lines(
                    &format!(
                        "notifytokenlist token=TOK-123 token_type=0 token_id1=6 token_id2=0 token_description=admin token_created=1700000000 token_customset=ident=a\\svalue=Sven\\\\sPaulsen\\\\p\\pident=b\\svalue=\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "servertemppasswordlist" {
                inner.handle_command_lines(
                    &format!(
                        "notifyservertemppasswordlist pw_clear=temp123 desc=guest nickname=Admin uid=adm= start=1700000000 end=1700003600 tcid=2 tcpw=chanpw\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("apikeyadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyapikeyadd apikey=SECRET-KEY id=3 sid=1 cldbid=8 scope=manage created_at=1792224713 expires_at=1792224713 time_left=unlimited custom_id=cid\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("apikeylist") {
                inner.handle_command_lines(
                    &format!(
                        "notifyapikeylist id=3 sid=1 cldbid=8 scope=read created_at=1792224713 expires_at=1792311113 time_left=86399|id=4 sid=1 cldbid=8 scope=manage created_at=1792224713 expires_at=1792224713 time_left=unlimited\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("clientsetserverquerylogin ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientserverqueryloginpassword client_login_password=+3ESzOM3\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "messagelist" {
                inner.handle_command_lines(
                    &format!(
                        "notifymessagelist msgid=5 cluid=u1= subject=Hi timestamp=1700000000 flag_read=0\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "messageget msgid=5" {
                inner.handle_command_lines(
                    &format!(
                        "notifymessage msgid=5 cluid=u1= subject=Hi message=Hello\\sworld timestamp=1700000000 flag_read=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("complainlist") {
                inner.handle_command_lines(
                    &format!(
                        "notifycomplainlist tcldbid=7 tname=Target fcldbid=3 fname=Reporter message=spam timestamp=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("logview ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyserverlog last_pos=14982 file_size=15302 l=line\\sone|l=line\\stwo\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // Privilege keys
    let custom_set = vec![
        crate::CustomProperty {
            ident: "a".into(),
            value: "Sven Paulsen|".into(),
        },
        crate::CustomProperty {
            ident: "b".into(),
            value: String::new(),
        },
    ];
    let tok = client
        .add_privilege_key(
            &crate::PrivilegeKeyOptions::server_group(6)
                .with_description("admin")
                .with_custom_set(custom_set.clone()),
        )
        .await
        .unwrap();
    assert_eq!(tok, "TOK-123");
    let keys = client.list_privilege_keys().await.unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].server_group_id, Some(6));
    assert_eq!(keys[0].custom_set, custom_set);
    client.use_privilege_key(&tok).await.unwrap();
    client.delete_privilege_key(&tok).await.unwrap();

    // Temp passwords
    client
        .add_temp_password(&crate::TempPasswordOptions {
            password: "temp123".into(),
            description: "guest".into(),
            duration_ms: 500,
            target_channel_id: Some(2),
            target_channel_password: Some("secret".into()),
        })
        .await
        .unwrap();
    assert!(
        sent.lock().unwrap().last().unwrap().contains(
            "pw=temp123 desc=guest duration=1 tcid=2 tcpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        )
    );
    let tps = client.list_temp_passwords().await.unwrap();
    assert_eq!(tps.len(), 1);
    assert_eq!(tps[0].password, "temp123");
    assert_eq!(tps[0].target_channel_password, "chanpw");
    client.delete_temp_password("temp123").await.unwrap();

    // API keys & query login
    let created = client
        .add_api_key(
            crate::ApiKeyScope::Manage,
            crate::ApiKeyOptions {
                lifetime_days: Some(0),
                owner_database_id: Some(8),
            },
        )
        .await
        .unwrap();
    assert_eq!(created.key, "SECRET-KEY");
    assert_eq!(created.expires_at_ms, None);
    assert_eq!(created.remaining_ms, None);
    let filtered = client
        .list_api_keys(crate::ApiKeyListOptions {
            owner: Some(crate::ApiKeyOwner::All),
            scope: Some(crate::ApiKeyScope::Manage),
            start: Some(0),
            limit: Some(10),
            count: false,
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, 4);
    client.delete_api_key(4).await.unwrap();
    assert_eq!(client.set_query_login("my bot").await.unwrap(), "+3ESzOM3");

    // Offline messages
    let msgs = client.list_messages().await.unwrap();
    assert_eq!(msgs.len(), 1);
    assert!(!msgs[0].is_read);
    let full_msg = client.get_message(5).await.unwrap();
    assert_eq!(full_msg.message, "Hello world");
    assert!(full_msg.is_read);
    client
        .send_offline_message("u1=", "Re: Hi", "Back soon")
        .await
        .unwrap();
    client
        .update_message_flag(5, crate::MessageFlags { read: true })
        .await
        .unwrap();
    client.delete_message(5).await.unwrap();

    // Complaints
    let comps = client
        .list_complaints(crate::ComplaintListOptions {
            target_client_db_id: Some(7),
        })
        .await
        .unwrap();
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].message, "spam");
    client.add_complaint(7, "spam").await.unwrap();
    client.delete_complaint(7, 3).await.unwrap();
    client.delete_all_complaints(7).await.unwrap();

    // Server log
    let log = client
        .view_log(crate::LogViewOptions {
            lines: Some(2),
            reverse: true,
            instance: false,
            begin_pos: Some(0),
        })
        .await
        .unwrap();
    assert_eq!(log.lines, vec!["line one", "line two"]);
    assert_eq!(log.last_position, 14_982);
    assert_eq!(log.file_size, 15_302);
    client
        .add_log(crate::LogLevel::Info, "bot started")
        .await
        .unwrap();

    // 1281 empty fallbacks across credentials, messages, complaints, and logview.
    empty_mode.store(true, std::sync::atomic::Ordering::Release);
    assert!(client.list_privilege_keys().await.unwrap().is_empty());
    assert!(client.list_temp_passwords().await.unwrap().is_empty());
    assert!(
        client
            .list_api_keys(crate::ApiKeyListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(client.list_messages().await.unwrap().is_empty());
    assert!(
        client
            .list_complaints(crate::ComplaintListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        client
            .view_log(crate::LogViewOptions::default())
            .await
            .unwrap(),
        crate::LogPage::default()
    );
}
