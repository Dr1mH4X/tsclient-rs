//! Diagnostics channels for outbound commands and incoming server lines
//! — mirrors `teamspeak-js/src/client/diagnostics.ts`.
//!
//! Messages carry only command names (never parameters, which may contain
//! password hashes or privilege keys) and incur a single atomic check when
//! no subscriber is registered.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;

/// Outbound command trace payload (mirrors JS `CommandTrace`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTrace {
    /// Command name such as `"clientlist"`.
    pub command: String,
    /// Client ID on the server (`0` before handshake).
    pub client_id: i32,
    /// Configured server address of the client.
    pub address: String,
}

/// Lifecycle phase of a traced outbound command (mirrors JS `tracingChannel`
/// `start`, `asyncEnd`, and `error` events).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandTraceEvent {
    Start(CommandTrace),
    AsyncEnd(CommandTrace),
    Error { trace: CommandTrace, error: String },
}

/// Inbound server command/notification trace payload (mirrors JS `IncomingTrace`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingTrace {
    /// Command/notification name such as `"notifytextmessage"`, or `""` for a data row.
    pub command: String,
    /// Client ID on the server (`0` before handshake).
    pub client_id: i32,
    /// Configured server address of the client.
    pub address: String,
}

/// Handle returned by diagnostics subscriptions; removes the subscriber on
/// [`Self::unsubscribe`] or when dropped.
#[must_use = "dropping a DiagnosticsSubscription unsubscribes immediately"]
pub struct DiagnosticsSubscription {
    unsubscribe_fn: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl DiagnosticsSubscription {
    pub fn unsubscribe(mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }
}

impl Drop for DiagnosticsSubscription {
    fn drop(&mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }
}

type CommandSubscriber = Arc<dyn Fn(&CommandTraceEvent) + Send + Sync>;
type IncomingSubscriber = Arc<dyn Fn(&IncomingTrace) + Send + Sync>;

/// Channel tracing outbound commands (`honeybbq:teamspeak:command`).
pub struct CommandChannel {
    next_id: AtomicU64,
    count: AtomicUsize,
    subscribers: RwLock<Vec<(u64, CommandSubscriber)>>,
}

impl CommandChannel {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            count: AtomicUsize::new(0),
            subscribers: RwLock::new(Vec::new()),
        }
    }

    pub fn has_subscribers(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }

    pub fn subscribe<F>(&'static self, listener: F) -> DiagnosticsSubscription
    where
        F: Fn(&CommandTraceEvent) + Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.subscribers.write();
            guard.push((id, Arc::new(listener)));
            self.count.store(guard.len(), Ordering::Release);
        }
        DiagnosticsSubscription {
            unsubscribe_fn: Some(Box::new(move || {
                let mut guard = self.subscribers.write();
                guard.retain(|(sub_id, _)| *sub_id != id);
                self.count.store(guard.len(), Ordering::Release);
            })),
        }
    }

    pub(crate) fn publish(&self, event: &CommandTraceEvent) {
        if !self.has_subscribers() {
            return;
        }
        let snapshot: Vec<CommandSubscriber> = {
            let guard = self.subscribers.read();
            guard.iter().map(|(_, sub)| Arc::clone(sub)).collect()
        };
        for sub in snapshot {
            let _ = catch_unwind(AssertUnwindSafe(|| sub(event)));
        }
    }
}

/// Channel publishing incoming server commands (`honeybbq:teamspeak:incoming`).
pub struct IncomingChannel {
    next_id: AtomicU64,
    count: AtomicUsize,
    subscribers: RwLock<Vec<(u64, IncomingSubscriber)>>,
}

impl IncomingChannel {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            count: AtomicUsize::new(0),
            subscribers: RwLock::new(Vec::new()),
        }
    }

    pub fn has_subscribers(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }

    pub fn subscribe<F>(&'static self, listener: F) -> DiagnosticsSubscription
    where
        F: Fn(&IncomingTrace) + Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.subscribers.write();
            guard.push((id, Arc::new(listener)));
            self.count.store(guard.len(), Ordering::Release);
        }
        DiagnosticsSubscription {
            unsubscribe_fn: Some(Box::new(move || {
                let mut guard = self.subscribers.write();
                guard.retain(|(sub_id, _)| *sub_id != id);
                self.count.store(guard.len(), Ordering::Release);
            })),
        }
    }

    pub(crate) fn publish(&self, trace: &IncomingTrace) {
        if !self.has_subscribers() {
            return;
        }
        let snapshot: Vec<IncomingSubscriber> = {
            let guard = self.subscribers.read();
            guard.iter().map(|(_, sub)| Arc::clone(sub)).collect()
        };
        for sub in snapshot {
            let _ = catch_unwind(AssertUnwindSafe(|| sub(trace)));
        }
    }
}

static COMMAND_CHANNEL: OnceLock<CommandChannel> = OnceLock::new();
static INCOMING_CHANNEL: OnceLock<IncomingChannel> = OnceLock::new();

/// Access the global outbound command diagnostics channel (`honeybbq:teamspeak:command`).
pub fn command_channel() -> &'static CommandChannel {
    COMMAND_CHANNEL.get_or_init(CommandChannel::new)
}

/// Access the global incoming line diagnostics channel (`honeybbq:teamspeak:incoming`).
pub fn incoming_channel() -> &'static IncomingChannel {
    INCOMING_CHANNEL.get_or_init(IncomingChannel::new)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use crate::CommandOptions;
    use crate::client::crypto::generate_identity_sync;
    use crate::client::{Client, ClientOptions, ClientStatus};
    use crate::core::errors::Error;

    use super::*;

    /// Serializes tests that inspect the process-global diagnostics channels so
    /// `has_subscribers()` assertions stay deterministic under parallel runs.
    static CHANNEL_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn mock_connected_client(
        addr: &str,
        clid: i32,
    ) -> (Arc<Client>, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let client = Arc::new(
            Client::new(
                generate_identity_sync(0).expect("level 0 identity"),
                addr.to_string(),
                "bot".to_string(),
                ClientOptions::default(),
            )
            .expect("valid client options"),
        );
        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        client.set_test_line_sink(move |line: String| {
            let _ = cmd_tx.send(line);
            Box::pin(async { Ok(()) })
        });
        {
            let mut inner = client.inner.lock();
            inner.crypt.crypto_init_complete = true;
            inner.status = ClientStatus::Connected;
            inner.mock_transport = true;
            inner.clid = clid;
        }
        (client, cmd_rx)
    }

    fn event_address(event: &CommandTraceEvent) -> &str {
        match event {
            CommandTraceEvent::Start(trace)
            | CommandTraceEvent::AsyncEnd(trace)
            | CommandTraceEvent::Error { trace, .. } => &trace.address,
        }
    }

    #[tokio::test]
    async fn incoming_channel_delivers_and_unsubscribes() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-incoming-unit.invalid:9987".to_string();
        let seen = Arc::new(Mutex::new(Vec::<IncomingTrace>::new()));
        let seen_c = Arc::clone(&seen);
        let addr_c = addr.clone();

        assert!(!incoming_channel().has_subscribers());
        let sub = incoming_channel().subscribe(move |trace| {
            if trace.address == addr_c {
                seen_c.lock().expect("lock").push(trace.clone());
            }
        });
        assert!(incoming_channel().has_subscribers());

        let expected = IncomingTrace {
            command: "notifytextmessage".into(),
            client_id: 7,
            address: addr.clone(),
        };
        incoming_channel().publish(&expected);
        assert_eq!(*seen.lock().expect("lock"), vec![expected.clone()]);

        sub.unsubscribe();
        assert!(!incoming_channel().has_subscribers());
        incoming_channel().publish(&IncomingTrace {
            command: "notifycliententerview".into(),
            client_id: 7,
            address: addr,
        });
        assert_eq!(*seen.lock().expect("lock"), vec![expected]);
    }

    #[tokio::test]
    async fn command_channel_delivers_lifecycle_events_and_drops_subscription() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-command-unit.invalid:9987".to_string();
        let seen_a = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let seen_b = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let seen_a_c = Arc::clone(&seen_a);
        let seen_b_c = Arc::clone(&seen_b);
        let addr_a = addr.clone();
        let addr_b = addr.clone();

        assert!(!command_channel().has_subscribers());
        let sub_a = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr_a {
                seen_a_c.lock().expect("lock").push(ev.clone());
            }
        });
        let sub_b = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr_b {
                seen_b_c.lock().expect("lock").push(ev.clone());
            }
        });
        assert!(command_channel().has_subscribers());

        let trace = CommandTrace {
            command: "clientlist".into(),
            client_id: 3,
            address: addr,
        };
        let start = CommandTraceEvent::Start(trace.clone());
        let end = CommandTraceEvent::AsyncEnd(trace.clone());
        let err = CommandTraceEvent::Error {
            trace,
            error: "server error".into(),
        };

        command_channel().publish(&start);
        drop(sub_a);
        assert!(command_channel().has_subscribers());

        command_channel().publish(&end);
        command_channel().publish(&err);
        sub_b.unsubscribe();
        assert!(!command_channel().has_subscribers());

        assert_eq!(*seen_a.lock().expect("lock"), vec![start.clone()]);
        assert_eq!(*seen_b.lock().expect("lock"), vec![start, end, err]);
    }

    #[tokio::test]
    async fn panicking_subscriber_is_isolated_and_reentrant_unsubscribe_does_not_deadlock() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-isolation.invalid:9987".to_string();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_c = Arc::clone(&seen);
        let addr_p = addr.clone();
        let addr_s = addr.clone();

        let _panic_sub = incoming_channel().subscribe(move |trace| {
            if trace.address == addr_p {
                panic!("boom");
            }
        });
        let slot: Arc<Mutex<Option<DiagnosticsSubscription>>> = Arc::new(Mutex::new(None));
        let slot_c = Arc::clone(&slot);
        let self_sub = incoming_channel().subscribe(move |trace| {
            if trace.address == addr_s {
                seen_c.lock().expect("lock").push(trace.command.clone());
                if let Some(sub) = slot_c.lock().expect("lock").take() {
                    sub.unsubscribe();
                }
            }
        });
        *slot.lock().expect("lock") = Some(self_sub);

        let trace = IncomingTrace {
            command: "notifyclientpoke".into(),
            client_id: 1,
            address: addr,
        };
        incoming_channel().publish(&trace);
        incoming_channel().publish(&trace);
        assert_eq!(*seen.lock().expect("lock"), vec!["notifyclientpoke"]);
    }

    #[tokio::test]
    async fn traces_command_by_name_never_with_parameters() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-exec-ok.invalid:9987";
        let (client, mut cmd_rx) = mock_connected_client(addr, 5);
        let sender = client.handler.lock().create_packet_sender();

        let traced = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let traced_c = Arc::clone(&traced);
        let sub = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr {
                traced_c.lock().expect("lock").push(ev.clone());
            }
        });

        let client_c = Arc::clone(&client);
        let answered = tokio::spawn(async move {
            client_c
                .exec_with_options(
                    "clientmove clid=5 cid=1 cpw=secret",
                    Some(CommandOptions {
                        timeout_ms: Some(1_000),
                        ..Default::default()
                    }),
                )
                .await
        });

        let sent = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
            .await
            .expect("command sent in time")
            .expect("command line");
        assert!(sent.starts_with("clientmove "));
        client
            .inner
            .lock()
            .handle_command_str("error id=0 msg=ok return_code=1", &sender);

        answered
            .await
            .expect("task joined")
            .expect("command succeeded");
        sub.unsubscribe();

        let expected_trace = CommandTrace {
            command: "clientmove".into(),
            client_id: 5,
            address: addr.to_string(),
        };
        let events = traced.lock().expect("lock").clone();
        assert_eq!(
            events,
            vec![
                CommandTraceEvent::Start(expected_trace.clone()),
                CommandTraceEvent::AsyncEnd(expected_trace),
            ]
        );
        assert!(!format!("{events:?}").contains("secret"));
    }

    #[tokio::test]
    async fn traces_command_error_without_parameters() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-exec-err.invalid:9987";
        let (client, mut cmd_rx) = mock_connected_client(addr, 5);
        let sender = client.handler.lock().create_packet_sender();

        let traced = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let traced_c = Arc::clone(&traced);
        let sub = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr {
                traced_c.lock().expect("lock").push(ev.clone());
            }
        });

        let client_c = Arc::clone(&client);
        let failed = tokio::spawn(async move {
            client_c
                .exec_with_options(
                    "clientmove clid=5 cid=1 cpw=secret",
                    Some(CommandOptions {
                        timeout_ms: Some(1_000),
                        ..Default::default()
                    }),
                )
                .await
        });

        let _ = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
            .await
            .expect("command sent in time")
            .expect("command line");
        client.inner.lock().handle_command_str(
            "error id=770 msg=already\\smember\\sof\\schannel return_code=1",
            &sender,
        );

        let err = failed
            .await
            .expect("task joined")
            .expect_err("command failed");
        sub.unsubscribe();

        let expected_trace = CommandTrace {
            command: "clientmove".into(),
            client_id: 5,
            address: addr.to_string(),
        };
        let events = traced.lock().expect("lock").clone();
        assert_eq!(
            events,
            vec![
                CommandTraceEvent::Start(expected_trace.clone()),
                CommandTraceEvent::Error {
                    trace: expected_trace,
                    error: err.to_string(),
                },
            ]
        );
        assert!(!format!("{events:?}").contains("secret"));
    }

    #[tokio::test]
    async fn dropping_inflight_command_future_does_not_fabricate_error() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-exec-drop.invalid:9987";
        let (client, mut cmd_rx) = mock_connected_client(addr, 5);

        let traced = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let traced_c = Arc::clone(&traced);
        let sub = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr {
                traced_c.lock().expect("lock").push(ev.clone());
            }
        });

        let mut fut = Box::pin(client.exec_with_options(
            "clientlist",
            Some(CommandOptions {
                timeout_ms: Some(5_000),
                ..Default::default()
            }),
        ));
        tokio::select! {
            _ = &mut fut => panic!("in-flight command should remain pending"),
            sent = cmd_rx.recv() => {
                assert!(sent.expect("command sent").starts_with("clientlist"));
            }
        }
        drop(fut);
        sub.unsubscribe();

        let events = traced.lock().expect("lock").clone();
        assert_eq!(
            events,
            vec![CommandTraceEvent::Start(CommandTrace {
                command: "clientlist".into(),
                client_id: 5,
                address: addr.to_string(),
            })]
        );
    }

    #[tokio::test]
    async fn explicitly_rejected_inflight_command_emits_error_event() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-exec-reject.invalid:9987";
        let (client, mut cmd_rx) = mock_connected_client(addr, 5);

        let traced = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
        let traced_c = Arc::clone(&traced);
        let sub = command_channel().subscribe(move |ev| {
            if event_address(ev) == addr {
                traced_c.lock().expect("lock").push(ev.clone());
            }
        });

        let client_c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            client_c
                .exec_with_options(
                    "clientlist",
                    Some(CommandOptions {
                        timeout_ms: Some(5_000),
                        ..Default::default()
                    }),
                )
                .await
        });

        let _ = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
            .await
            .expect("command sent in time")
            .expect("command line");
        client.inner.lock().cmd_track.reset(Error::not_connected());

        let err = task
            .await
            .expect("task joined")
            .expect_err("command rejected on reset");
        sub.unsubscribe();

        let expected_trace = CommandTrace {
            command: "clientlist".into(),
            client_id: 5,
            address: addr.to_string(),
        };
        let events = traced.lock().expect("lock").clone();
        assert_eq!(
            events,
            vec![
                CommandTraceEvent::Start(expected_trace.clone()),
                CommandTraceEvent::Error {
                    trace: expected_trace,
                    error: err.to_string(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn incoming_channel_publishes_notification_and_data_row_names_only() {
        let _guard = CHANNEL_TEST_LOCK.lock().await;
        let addr = "diag-incoming-client.invalid:9987";
        let (client, _cmd_rx) = mock_connected_client(addr, 9);
        let sender = client.handler.lock().create_packet_sender();

        let seen = Arc::new(Mutex::new(Vec::<IncomingTrace>::new()));
        let seen_c = Arc::clone(&seen);
        let sub = incoming_channel().subscribe(move |trace| {
            if trace.address == addr {
                seen_c.lock().expect("lock").push(trace.clone());
            }
        });

        {
            let mut inner = client.inner.lock();
            inner.handle_command_str("notifytextmessage targetmode=2 msg=secret", &sender);
            inner.handle_command_str("clid=1 cid=2 client_nickname=Alice", &sender);
        }
        sub.unsubscribe();

        let traces = seen.lock().expect("lock").clone();
        assert_eq!(
            traces,
            vec![
                IncomingTrace {
                    command: "notifytextmessage".into(),
                    client_id: 9,
                    address: addr.to_string(),
                },
                IncomingTrace {
                    command: String::new(),
                    client_id: 9,
                    address: addr.to_string(),
                },
            ]
        );
        assert!(!format!("{traces:?}").contains("secret"));
        assert!(!format!("{traces:?}").contains("Alice"));
    }
}
