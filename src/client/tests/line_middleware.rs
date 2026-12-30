//! Complete parity port of `teamspeak-js/src/client/line-middleware.test.ts`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::client::transport::PacketType;
use crate::core::command::{
    CommandLine, CommandOptions, CommandRequest, LineOptions, ResponseSpec, with_voice_response,
};
use crate::core::types::{CommandHandler, CommandMiddleware, LineMiddleware, LineSender};

use super::super::*;
use super::harness::{
    FakeSocket, abort_signal_timeout, connected_fake_client, decrypt_sent_commands,
    deliver_init_iv, deliver_session, make_fake_client, settle, until,
};

fn make_cmd_packet(text: &str) -> Packet {
    Packet {
        type_flagged: PacketType::Command as u8,
        id: 1,
        client_id: 0,
        generation_id: 0,
        data: text.as_bytes().to_vec(),
        received_at: std::time::Instant::now(),
    }
}

fn extract_rc(sent: &str) -> i32 {
    sent.split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .expect("sent line must include return_code")
        .parse()
        .expect("numeric return_code")
}

fn answer_line(client: &Client, sent: &str, error_id: &str, extra: &str) {
    let rc = extract_rc(sent);
    let sender = client.handler.lock().create_packet_sender();
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(&format!(
            "error id={error_id} msg=x{extra} return_code={rc}"
        )),
    );
}

fn install_wire_recorder(client: &Client) -> Arc<Mutex<Vec<String>>> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let sent_c = Arc::clone(&sent);
    client.set_test_line_sink(move |line: String| {
        sent_c.lock().push(line);
        Box::pin(async { Ok(()) })
    });
    sent
}

struct RecorderMiddleware {
    seen: Arc<Mutex<Vec<CommandLine>>>,
}

impl LineMiddleware for RecorderMiddleware {
    fn wrap(&self, next: LineSender) -> LineSender {
        let seen = Arc::clone(&self.seen);
        Arc::new(move |line: CommandLine, opts: LineOptions| {
            seen.lock().push(line.clone());
            next(line, opts)
        })
    }
}

struct TagMiddleware {
    name: &'static str,
    order: Arc<Mutex<Vec<String>>>,
}

impl LineMiddleware for TagMiddleware {
    fn wrap(&self, next: LineSender) -> LineSender {
        let name = self.name;
        let order = Arc::clone(&self.order);
        Arc::new(move |line: CommandLine, opts: LineOptions| {
            order.lock().push(format!("{name}:{}", line.name));
            next(line, opts)
        })
    }
}

#[tokio::test]
async fn line_middleware_passes_typed_raw_and_no_wait_in_order_with_escaped_text() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (client, _socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![
            Box::new(TagMiddleware {
                name: "outer",
                order: Arc::clone(&order),
            }),
            Box::new(TagMiddleware {
                name: "inner",
                order: Arc::clone(&order),
            }),
            Box::new(RecorderMiddleware {
                seen: Arc::clone(&seen),
            }),
        ],
        ..Default::default()
    })
    .await;
    let sent = install_wire_recorder(&client);

    let c1 = Arc::clone(&client);
    let typed = tokio::spawn(async move {
        c1.send(CommandRequest::new("whoami").param("a", "b c"), None)
            .await
    });
    let c2 = Arc::clone(&client);
    let raw = tokio::spawn(async move { c2.exec("clientlist").await });
    client
        .exec_no_wait("clientupdate client_away=1", None)
        .await
        .expect("exec_no_wait resolves immediately");

    until(|| sent.lock().len() == 3).await;
    let seen_lines = seen.lock().clone();
    let seen_names: Vec<&str> = seen_lines.iter().map(|l| l.name.as_str()).collect();
    assert!(seen_names.contains(&"whoami"));
    assert!(seen_names.contains(&"clientlist"));
    assert!(seen_names.contains(&"clientupdate"));

    // The typed command reaches middleware already escaped and without return_code yet.
    let whoami_seen = seen_lines
        .iter()
        .find(|l| l.name == "whoami")
        .expect("whoami seen");
    assert_eq!(whoami_seen.text, "whoami a=b\\sc");

    let recorded_order = order.lock().clone();
    let outer_idx = recorded_order
        .iter()
        .position(|s| s == "outer:whoami")
        .expect("outer:whoami");
    let inner_idx = recorded_order
        .iter()
        .position(|s| s == "inner:whoami")
        .expect("inner:whoami");
    assert!(outer_idx < inner_idx);

    let sent_snapshot = sent.lock().clone();
    for line in &sent_snapshot {
        if line.contains("return_code=") {
            answer_line(&client, line, "0", "");
        }
    }
    assert!(typed.await.expect("join").expect("typed ok").is_empty());
    assert!(raw.await.expect("join").expect("raw ok").is_empty());

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn line_middleware_can_refuse_exec_and_exec_no_wait_before_writing() {
    struct RejectMiddleware;
    impl LineMiddleware for RejectMiddleware {
        fn wrap(&self, _next: LineSender) -> LineSender {
            Arc::new(|_line, _opts| Box::pin(async { Err(Error::Teamspeak("no".into())) }))
        }
    }

    let (client, _socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(RejectMiddleware)],
        ..Default::default()
    })
    .await;
    let sent = install_wire_recorder(&client);

    let err1 = client.exec("whoami").await.expect_err("exec must fail");
    assert!(err1.to_string().contains("no"));
    let err2 = client
        .exec_no_wait("clientupdate", None)
        .await
        .expect_err("exec_no_wait must fail");
    assert!(err2.to_string().contains("no"));
    assert!(sent.lock().is_empty());

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn line_middleware_goodbye_bypasses_held_middleware_and_fails_waiting_lines() {
    struct HoldMiddleware {
        seen: Arc<Mutex<Vec<CommandLine>>>,
        release: Arc<tokio::sync::Notify>,
    }
    impl LineMiddleware for HoldMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            let seen = Arc::clone(&self.seen);
            let release = Arc::clone(&self.release);
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                seen.lock().push(line.clone());
                let next = Arc::clone(&next);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    release.notified().await;
                    next(line, opts).await
                })
            })
        }
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(tokio::sync::Notify::new());
    let (client, socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(HoldMiddleware {
            seen: Arc::clone(&seen),
            release: Arc::clone(&release),
        })],
        ..Default::default()
    })
    .await;
    socket.clear_sent();

    let c1 = Arc::clone(&client);
    let waiting = tokio::spawn(async move { c1.exec("whoami").await });
    let c2 = Arc::clone(&client);
    let waiting_no_wait = tokio::spawn(async move { c2.exec_no_wait("clientupdate", None).await });

    until(|| seen.lock().len() == 2).await;
    let seen_names: Vec<String> = seen.lock().iter().map(|l| l.name.clone()).collect();
    assert!(seen_names.contains(&"whoami".to_string()));
    assert!(seen_names.contains(&"clientupdate".to_string()));

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(20)),
        })
        .await
        .expect("disconnect");

    assert!(matches!(
        waiting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        waiting_no_wait.await.expect("join"),
        Err(Error::NotConnected(_))
    ));

    // Only `clientdisconnect` left on the wire, and it never went through `line_middleware`.
    let wire_cmds = decrypt_sent_commands(&client, &socket);
    assert_eq!(wire_cmds.len(), 1);
    assert!(wire_cmds[0].starts_with("clientdisconnect "));
    assert_eq!(seen.lock().len(), 2);
    release.notify_waiters();
}

#[tokio::test]
async fn line_middleware_aborts_held_signal_on_disconnect_and_never_writes_even_if_next_called() {
    struct WaitAbortThenForward {
        captured_signal: Arc<Mutex<Option<AbortSignal>>>,
        next_called: Arc<AtomicBool>,
    }
    impl LineMiddleware for WaitAbortThenForward {
        fn wrap(&self, next: LineSender) -> LineSender {
            let captured_signal = Arc::clone(&self.captured_signal);
            let next_called = Arc::clone(&self.next_called);
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                let next = Arc::clone(&next);
                let captured_signal = Arc::clone(&captured_signal);
                let next_called = Arc::clone(&next_called);
                Box::pin(async move {
                    if let Some(ref sig) = opts.signal {
                        *captured_signal.lock() = Some(sig.clone());
                        sig.wait_for_abort().await;
                    }
                    next_called.store(true, Ordering::SeqCst);
                    next(line, opts).await
                })
            })
        }
    }

    let captured_signal = Arc::new(Mutex::new(None));
    let next_called = Arc::new(AtomicBool::new(false));
    let (client, socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(WaitAbortThenForward {
            captured_signal: Arc::clone(&captured_signal),
            next_called: Arc::clone(&next_called),
        })],
        ..Default::default()
    })
    .await;
    socket.clear_sent();

    let c = Arc::clone(&client);
    let waiting = tokio::spawn(async move { c.exec("whoami").await });
    until(|| captured_signal.lock().is_some()).await;
    assert!(
        !captured_signal
            .lock()
            .as_ref()
            .expect("signal")
            .is_aborted()
    );

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(20)),
        })
        .await
        .expect("disconnect");

    assert!(matches!(
        waiting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
    assert!(
        captured_signal
            .lock()
            .as_ref()
            .expect("signal")
            .is_aborted()
    );
    let non_goodbye: Vec<String> = decrypt_sent_commands(&client, &socket)
        .into_iter()
        .filter(|l| !l.starts_with("clientdisconnect"))
        .collect();
    assert!(non_goodbye.is_empty());
}

#[tokio::test]
async fn line_middleware_refuses_line_handed_to_next_with_fresh_signal_after_disconnect_begins() {
    struct IgnoreAbortAndForward {
        entered: Arc<AtomicBool>,
        release: Arc<tokio::sync::Notify>,
    }
    impl LineMiddleware for IgnoreAbortAndForward {
        fn wrap(&self, next: LineSender) -> LineSender {
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            Arc::new(move |line: CommandLine, _opts: LineOptions| {
                let next = Arc::clone(&next);
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    entered.store(true, Ordering::SeqCst);
                    release.notified().await;
                    next(
                        line,
                        LineOptions {
                            signal: Some(AbortSignal::new()),
                            timeout_ms: Some(1_000),
                        },
                    )
                    .await
                })
            })
        }
    }

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let (client, socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(IgnoreAbortAndForward {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        })],
        ..Default::default()
    })
    .await;
    socket.clear_sent();

    let c = Arc::clone(&client);
    let waiting = tokio::spawn(async move { c.exec("whoami").await });
    until(|| entered.load(Ordering::SeqCst)).await;

    let c_disc = Arc::clone(&client);
    let leaving = tokio::spawn(async move {
        c_disc
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_timeout(40)),
            })
            .await
    });
    settle().await;
    release.notify_waiters();

    assert!(matches!(
        waiting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
    leaving.await.expect("join").expect("disconnect ok");

    let non_goodbye: Vec<String> = decrypt_sent_commands(&client, &socket)
        .into_iter()
        .filter(|l| !l.starts_with("clientdisconnect"))
        .collect();
    assert!(non_goodbye.is_empty());
}

#[tokio::test]
async fn line_middleware_timeout_bounds_hung_middleware_and_signal_carries_exact_reason() {
    struct CaptureSignalHang {
        signals: Arc<Mutex<Vec<AbortSignal>>>,
    }
    impl LineMiddleware for CaptureSignalHang {
        fn wrap(&self, _next: LineSender) -> LineSender {
            let signals = Arc::clone(&self.signals);
            Arc::new(move |_line, opts| {
                if let Some(sig) = opts.signal {
                    signals.lock().push(sig);
                }
                Box::pin(std::future::pending())
            })
        }
    }

    let signals = Arc::new(Mutex::new(Vec::new()));
    let (client, _socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(CaptureSignalHang {
            signals: Arc::clone(&signals),
        })],
        ..Default::default()
    })
    .await;

    // 1. Timeout bounds hung middleware promptly and aborts its signal with CommandTimeout text.
    let started = std::time::Instant::now();
    let timeout_err = client
        .exec_with_options(
            "whoami",
            Some(CommandOptions {
                timeout_ms: Some(30),
                ..Default::default()
            }),
        )
        .await
        .expect_err("timeout expected");
    assert!(matches!(timeout_err, Error::CommandTimeout { .. }));
    assert!(started.elapsed() < Duration::from_millis(500));

    // 2. Caller signal aborts middleware signal with caller's exact reason.
    let caller = AbortSignal::new();
    let c = Arc::clone(&client);
    let sig_c = caller.clone();
    let by_caller = tokio::spawn(async move {
        c.exec_with_options(
            "whoami",
            Some(CommandOptions {
                signal: Some(sig_c),
                timeout_ms: Some(5_000),
                ..Default::default()
            }),
        )
        .await
    });
    until(|| signals.lock().len() == 2).await;
    caller.abort_with_reason("stop");
    let caller_err = by_caller
        .await
        .expect("join")
        .expect_err("caller abort expected");
    assert_eq!(caller_err.to_string(), "stop");

    let captured = signals.lock().clone();
    assert_eq!(captured.len(), 2);
    assert!(captured[0].is_aborted());
    assert!(
        captured[0]
            .reason()
            .unwrap_or_default()
            .contains("command timeout")
    );
    assert!(captured[1].is_aborted());
    assert_eq!(captured[1].reason().as_deref(), Some("stop"));

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn line_middleware_fires_on_sent_only_after_middleware_releases() {
    struct HoldUntilRelease {
        entered: Arc<AtomicBool>,
        release: Arc<tokio::sync::Notify>,
    }
    impl LineMiddleware for HoldUntilRelease {
        fn wrap(&self, next: LineSender) -> LineSender {
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                let next = Arc::clone(&next);
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    entered.store(true, Ordering::SeqCst);
                    release.notified().await;
                    next(line, opts).await
                })
            })
        }
    }

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let (client, _socket) = connected_fake_client(ClientOptions {
        line_middleware: vec![Box::new(HoldUntilRelease {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        })],
        ..Default::default()
    })
    .await;
    let sent = install_wire_recorder(&client);

    let on_sent_count = Arc::new(AtomicUsize::new(0));
    let on_sent_cb = Arc::clone(&on_sent_count);
    let c = Arc::clone(&client);
    let pending = tokio::spawn(async move {
        c.exec_with_options(
            "whoami",
            Some(CommandOptions {
                on_sent: Some(Arc::new(move || {
                    on_sent_cb.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            }),
        )
        .await
    });

    until(|| entered.load(Ordering::SeqCst)).await;
    settle().await;
    assert_eq!(on_sent_count.load(Ordering::SeqCst), 0);
    assert!(sent.lock().is_empty());

    release.notify_waiters();
    until(|| sent.lock().len() == 1).await;
    assert_eq!(on_sent_count.load(Ordering::SeqCst), 1);

    let line0 = sent.lock()[0].clone();
    answer_line(&client, &line0, "0", "");
    pending.await.expect("join").expect("whoami ok");

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn handshake_clientinit_bypasses_line_middleware_and_setconnectioninfo_goes_through_it() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (client, sockets) = make_fake_client(ClientOptions {
        line_middleware: vec![Box::new(RecorderMiddleware {
            seen: Arc::clone(&seen),
        })],
        ..Default::default()
    });

    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
    let socket: Arc<FakeSocket> = Arc::clone(&sockets.lock()[0]);
    let omega = client.inner.lock().identity.public_key().to_string();
    deliver_init_iv(&client, &socket, &omega).await;
    deliver_session(
        &client,
        &socket,
        "initserver aclid=7 virtualserver_version=3.13.7",
    );
    connecting.await.expect("join").expect("handshake succeeds");
    settle().await;

    // `clientinit` went over the socket (more than just Init1), stayed out of middleware,
    // and nothing else (such as an automatic `clientupdate`) was sent after `initserver`.
    assert!(socket.sent_snapshot().len() > 1);
    assert!(seen.lock().is_empty());
    let wire_after_init = decrypt_sent_commands(&client, &socket);
    assert_eq!(wire_after_init.len(), 1);
    assert!(wire_after_init[0].starts_with("clientinit "));

    // `notifyconnectioninforequest` answers with `setconnectioninfo` THROUGH `line_middleware`.
    deliver_session(&client, &socket, "notifyconnectioninforequest");
    until(|| !seen.lock().is_empty()).await;
    assert_eq!(seen.lock()[0].name, "setconnectioninfo");

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn initserver_without_valid_aclid_fails_attempt_with_handshake_error() {
    for initserver in [
        "initserver virtualserver_version=3.13.7",
        "initserver aclid=0 virtualserver_version=3.13.7",
        "initserver aclid=x virtualserver_version=3.13.7",
    ] {
        let (client, sockets) = make_fake_client(ClientOptions::default());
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
        deliver_session(&client, &socket, initserver);

        let err = connecting
            .await
            .expect("join")
            .expect_err("invalid aclid must fail");
        assert!(
            matches!(err, Error::Handshake(_)),
            "expected HandshakeError for {initserver:?}, got {err:?}"
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }
}

#[tokio::test]
async fn with_voice_response_supports_inline_and_ends_command_correlated_specs() {
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
    let sender = client.handler.lock().create_packet_sender();
    client.process_packet_for_test(&sender, make_cmd_packet("channellistfinished"));
    let sent = install_wire_recorder(&client);

    // 1. Inline notification answer before `error`.
    let c1 = Arc::clone(&client);
    let inline_pending = tokio::spawn(async move {
        c1.send(
            with_voice_response(
                CommandRequest::new("custom_inline_cmd").param("x", "1"),
                ResponseSpec::inline(&["notify_custom_inline"]),
            ),
            None,
        )
        .await
    });
    until(|| sent.lock().len() == 1).await;
    client.process_packet_for_test(&sender, make_cmd_packet("notify_custom_inline foo=bar"));
    let first_sent = sent.lock()[0].clone();
    answer_line(&client, &first_sent, "0", "");
    assert_eq!(
        inline_pending.await.expect("join").expect("inline ok"),
        vec![HashMap::from([("foo".to_string(), "bar".to_string())])]
    );

    // 2. Correlated return_code answer with ends_command=true (resolves without trailing `error`).
    let c2 = Arc::clone(&client);
    let correlated_pending = tokio::spawn(async move {
        c2.send(
            with_voice_response(
                CommandRequest::new("custom_corr_cmd"),
                ResponseSpec::correlated(&["notify_custom_correlated"], "return_code", None, true),
            ),
            None,
        )
        .await
    });
    until(|| sent.lock().len() == 2).await;
    let rc = extract_rc(&sent.lock()[1]);
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(&format!(
            "notify_custom_correlated result=ok return_code={rc}"
        )),
    );
    assert_eq!(
        correlated_pending
            .await
            .expect("join")
            .expect("correlated ok"),
        vec![HashMap::from([
            ("result".to_string(), "ok".to_string()),
            ("return_code".to_string(), rc.to_string()),
        ])]
    );

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn with_voice_response_preserves_concurrent_specs_across_async_cloning_middlewares() {
    struct CloningCmdMiddleware;
    impl CommandMiddleware for CloningCmdMiddleware {
        fn wrap(&self, next: CommandHandler) -> CommandHandler {
            Arc::new(move |req: CommandRequest, opts: Option<CommandOptions>| {
                let next = Arc::clone(&next);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let mut cloned = CommandRequest::new(req.command);
                    cloned.params = req.params;
                    cloned.rows = req.rows;
                    cloned.passwords = req.passwords;
                    next(cloned, opts).await
                })
            })
        }
    }

    struct CloningLineMiddleware;
    impl LineMiddleware for CloningLineMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                let fresh_line = CommandLine {
                    name: line.name,
                    text: line.text,
                };
                let fresh_opts = LineOptions {
                    signal: opts.signal.clone(),
                    timeout_ms: opts.timeout_ms,
                };
                next(fresh_line, fresh_opts)
            })
        }
    }

    let (client, _socket) = connected_fake_client(ClientOptions {
        command_middleware: vec![Box::new(CloningCmdMiddleware)],
        line_middleware: vec![Box::new(CloningLineMiddleware)],
        ..Default::default()
    })
    .await;
    let sender = client.handler.lock().create_packet_sender();
    client.process_packet_for_test(&sender, make_cmd_packet("channellistfinished"));
    let sent = install_wire_recorder(&client);

    let c1 = Arc::clone(&client);
    let pending_a = tokio::spawn(async move {
        c1.send(
            with_voice_response(
                CommandRequest::new("custom_alpha"),
                ResponseSpec::correlated(&["notify_alpha"], "return_code", None, true),
            ),
            None,
        )
        .await
    });
    let c2 = Arc::clone(&client);
    let pending_b = tokio::spawn(async move {
        c2.send(
            with_voice_response(
                CommandRequest::new("custom_beta"),
                ResponseSpec::correlated(&["notify_beta"], "return_code", None, true),
            ),
            None,
        )
        .await
    });
    until(|| sent.lock().len() == 2).await;

    let lines = sent.lock().clone();
    let rc_a = extract_rc(
        lines
            .iter()
            .find(|l| l.starts_with("custom_alpha"))
            .expect("custom_alpha"),
    );
    let rc_b = extract_rc(
        lines
            .iter()
            .find(|l| l.starts_with("custom_beta"))
            .expect("custom_beta"),
    );

    // Answer out of order to verify zero cross-talk.
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(&format!("notify_beta tag=b return_code={rc_b}")),
    );
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(&format!("notify_alpha tag=a return_code={rc_a}")),
    );

    assert_eq!(
        pending_a.await.expect("join").expect("alpha ok"),
        vec![HashMap::from([
            ("tag".to_string(), "a".to_string()),
            ("return_code".to_string(), rc_a.to_string()),
        ])]
    );
    assert_eq!(
        pending_b.await.expect("join").expect("beta ok"),
        vec![HashMap::from([
            ("tag".to_string(), "b".to_string()),
            ("return_code".to_string(), rc_b.to_string()),
        ])]
    );

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn with_voice_response_does_not_leak_into_nested_send_or_rewritten_command() {
    type NestedHandle = tokio::task::JoinHandle<Result<Vec<HashMap<String, String>>, Error>>;

    struct NestedSendMiddleware {
        client_slot: Arc<Mutex<Option<Arc<Client>>>>,
        nested_handle: Arc<Mutex<Option<NestedHandle>>>,
    }
    impl CommandMiddleware for NestedSendMiddleware {
        fn wrap(&self, next: CommandHandler) -> CommandHandler {
            let client_slot = Arc::clone(&self.client_slot);
            let nested_handle = Arc::clone(&self.nested_handle);
            Arc::new(move |req: CommandRequest, opts: Option<CommandOptions>| {
                let next = Arc::clone(&next);
                let client_slot = Arc::clone(&client_slot);
                let nested_handle = Arc::clone(&nested_handle);
                Box::pin(async move {
                    if req.command == "custom_outer" {
                        if let Some(c) = client_slot.lock().clone() {
                            let handle = tokio::spawn(async move {
                                c.send(CommandRequest::new("custom_inner"), None).await
                            });
                            *nested_handle.lock() = Some(handle);
                        }
                    }
                    let mut cloned = CommandRequest::new(if req.command == "custom_rewrite_src" {
                        "custom_rewrite_dst".to_string()
                    } else {
                        req.command
                    });
                    cloned.params = req.params;
                    cloned.rows = req.rows;
                    cloned.passwords = req.passwords;
                    next(cloned, opts).await
                })
            })
        }
    }

    let client_slot = Arc::new(Mutex::new(None));
    let nested_handle = Arc::new(Mutex::new(None));
    let (client, _socket) = connected_fake_client(ClientOptions {
        command_middleware: vec![Box::new(NestedSendMiddleware {
            client_slot: Arc::clone(&client_slot),
            nested_handle: Arc::clone(&nested_handle),
        })],
        ..Default::default()
    })
    .await;
    *client_slot.lock() = Some(Arc::clone(&client));
    let sender = client.handler.lock().create_packet_sender();
    client.process_packet_for_test(&sender, make_cmd_packet("channellistfinished"));
    let sent = install_wire_recorder(&client);

    // 1. Nested client.send must NOT inherit outer's ResponseSpec.
    let c = Arc::clone(&client);
    let outer_pending = tokio::spawn(async move {
        c.send(
            with_voice_response(
                CommandRequest::new("custom_outer"),
                ResponseSpec::inline(&["notify_outer_only"]),
            ),
            None,
        )
        .await
    });
    until(|| sent.lock().len() == 2).await;

    let lines = sent.lock().clone();
    let inner_line = lines
        .iter()
        .find(|l| l.starts_with("custom_inner"))
        .expect("custom_inner")
        .clone();
    let outer_line = lines
        .iter()
        .find(|l| l.starts_with("custom_outer"))
        .expect("custom_outer")
        .clone();

    // Answer inner first: notify_outer_only must NOT be attributed to custom_inner.
    client.process_packet_for_test(&sender, make_cmd_packet("notify_outer_only from=inner"));
    answer_line(&client, &inner_line, "0", "");
    let nested_join = nested_handle.lock().take().expect("nested handle");
    assert!(
        nested_join
            .await
            .expect("join")
            .expect("inner ok")
            .is_empty()
    );

    // Answer outer: notify_outer_only IS attributed to custom_outer.
    client.process_packet_for_test(&sender, make_cmd_packet("notify_outer_only from=outer"));
    answer_line(&client, &outer_line, "0", "");
    assert_eq!(
        outer_pending.await.expect("join").expect("outer ok"),
        vec![HashMap::from([("from".to_string(), "outer".to_string())])]
    );

    // 2. Rewriting the command name in middleware drops the captured spec tied to the old name.
    let c2 = Arc::clone(&client);
    let rewritten_pending = tokio::spawn(async move {
        c2.send(
            with_voice_response(
                CommandRequest::new("custom_rewrite_src"),
                ResponseSpec::inline(&["notify_rewrite_only"]),
            ),
            None,
        )
        .await
    });
    until(|| sent.lock().len() == 3).await;
    let rewritten_line = sent.lock()[2].clone();
    assert!(rewritten_line.starts_with("custom_rewrite_dst "));
    client.process_packet_for_test(&sender, make_cmd_packet("notify_rewrite_only tag=x"));
    answer_line(&client, &rewritten_line, "0", "");
    assert!(
        rewritten_pending
            .await
            .expect("join")
            .expect("rewrite ok")
            .is_empty()
    );

    *client_slot.lock() = None;
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");
}
