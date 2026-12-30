//! Outbound command execution, command/line middleware chains, and voice transmit
//! — mirrors `teamspeak-js/src/client/client.ts`.

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;

use crate::client::command_tracker as commands;
use crate::client::transport::{PacketHandler, PacketType};
use crate::core::command::{
    CommandExecutor, CommandLine, CommandOptions, CommandRequest, LineOptions, OnSentCallback,
    ResponseSpec, encode_request,
};
use crate::core::events::{build_command_chain, build_line_chain};
use crate::core::types::{
    CommandHandler, CommandMiddleware, GroupWhisperTarget, LineMiddleware, LineSender, Logger,
    VoiceOptions, WhisperTargets,
};
use crate::{AbortSignal, Error};

use super::{Client, ClientInner};

#[derive(Default)]
struct SendCallContext {
    voice_response: Option<(String, ResponseSpec)>,
    on_sent: Option<OnSentCallback>,
    expected_epoch: Option<u64>,
}

tokio::task_local! {
    static SEND_CALL_CTX: Arc<Mutex<SendCallContext>>;
    static VOICE_RESPONSE_CTX: Option<(String, ResponseSpec)>;
}

pub(super) async fn send_through_line_chain(
    line_sender: &LineSender,
    cmd: String,
    options: Option<CommandOptions>,
    voice_response: Option<ResponseSpec>,
    expected_epoch: Option<u64>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    let opts = options.unwrap_or_default();
    let name = crate::core::command::parse_command(&cmd)
        .map(|p| p.name)
        .unwrap_or_default();
    let voice_response = voice_response.map(|spec| (name.clone(), spec));
    let line = CommandLine { name, text: cmd };
    let ctx = Arc::new(Mutex::new(SendCallContext {
        voice_response,
        on_sent: opts.on_sent,
        expected_epoch,
    }));
    SEND_CALL_CTX
        .scope(ctx, async {
            line_sender(
                line,
                LineOptions {
                    signal: opts.signal,
                    timeout_ms: opts.timeout_ms,
                },
            )
            .await
        })
        .await
}

pub(super) async fn send_no_wait_through_line_chain(
    line_no_wait_sender: &LineSender,
    cmd: String,
    signal: Option<&AbortSignal>,
) -> Result<(), Error> {
    let name = crate::core::command::parse_command(&cmd)
        .map(|p| p.name)
        .unwrap_or_default();
    let line = CommandLine { name, text: cmd };
    let ctx = Arc::new(Mutex::new(SendCallContext {
        voice_response: None,
        on_sent: None,
        expected_epoch: None,
    }));
    SEND_CALL_CTX
        .scope(ctx, async {
            let _ = line_no_wait_sender(
                line,
                LineOptions {
                    signal: signal.cloned(),
                    timeout_ms: None,
                },
            )
            .await?;
            Ok(())
        })
        .await
}

async fn send_wire_line(
    inner_arc: &Arc<Mutex<ClientInner>>,
    handler_arc: &Arc<Mutex<PacketHandler>>,
    wire: String,
) -> Result<(), Error> {
    #[cfg(test)]
    {
        let sink = inner_arc.lock().test_line_sink.clone();
        if let Some(sink) = sink {
            return sink(wire).await;
        }
    }
    let _ = inner_arc;
    handler_arc
        .lock()
        .send_packet(PacketType::Command, wire.into_bytes(), 0);
    Ok(())
}

async fn write_no_wait_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    handler_arc: &Arc<Mutex<PacketHandler>>,
    cmd: &str,
    on_sent: Option<OnSentCallback>,
    signal: Option<&AbortSignal>,
    session_down: Option<&AbortSignal>,
) -> Result<(), Error> {
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }
    if session_down.is_some_and(AbortSignal::is_aborted) {
        return Err(Error::not_connected());
    }
    if !inner_arc.lock().can_send(handler_arc, false) {
        return Err(Error::not_connected());
    }
    send_wire_line(inner_arc, handler_arc, cmd.to_string()).await?;
    if let Some(cb) = on_sent {
        cb();
    }
    Ok(())
}

impl Client {
    /// Build the answered-line chain (`#line` in `teamspeak-js`), bounded end-to-end by
    /// `timeout_ms`, caller `signal`, and `session_down`, and traced on `command_channel`.
    pub(super) fn build_line_sender_chain(
        middlewares: &[Box<dyn LineMiddleware>],
        inner_weak: Weak<Mutex<ClientInner>>,
        handler_arc: Arc<Mutex<PacketHandler>>,
        logger: Arc<dyn Logger>,
    ) -> LineSender {
        let inner_outer = inner_weak.clone();
        let handler_outer = Arc::clone(&handler_arc);
        let base: LineSender = Arc::new(move |line: CommandLine, options: LineOptions| {
            let inner_weak = inner_weak.clone();
            let handler_arc = Arc::clone(&handler_arc);
            let logger = Arc::clone(&logger);
            let (voice_response, on_sent, expected_epoch) = SEND_CALL_CTX
                .try_with(|ctx| {
                    let guard = ctx.lock();
                    let on_sent: Option<OnSentCallback> = if guard.on_sent.is_some() {
                        let ctx = Arc::clone(ctx);
                        Some(Arc::new(move || {
                            if let Some(cb) = ctx.lock().on_sent.take() {
                                cb();
                            }
                        }))
                    } else {
                        None
                    };
                    (guard.voice_response.clone(), on_sent, guard.expected_epoch)
                })
                .unwrap_or((None, None, None));
            Box::pin(async move {
                let Some(inner_arc) = inner_weak.upgrade() else {
                    return Err(Error::not_connected());
                };
                let session_down = inner_arc.lock().session_down.clone();
                let custom_spec = voice_response
                    .as_ref()
                    .and_then(|(cmd, spec)| (cmd == &line.name).then_some(spec));
                write_line_parts(
                    &inner_arc,
                    &handler_arc,
                    logger.as_ref(),
                    &line.text,
                    expected_epoch,
                    on_sent,
                    custom_spec,
                    options.signal.as_ref(),
                    Some(&session_down),
                )
                .await
            })
        });
        let chain = build_line_chain(middlewares, base);
        Arc::new(move |line: CommandLine, mut options: LineOptions| {
            let chain = Arc::clone(&chain);
            let inner_outer = inner_outer.clone();
            let handler_outer = Arc::clone(&handler_outer);
            Box::pin(async move {
                let Some(inner_arc) = inner_outer.upgrade() else {
                    return Err(Error::not_connected());
                };
                let trace_ctx = if crate::client::diagnostics::command_channel().has_subscribers() {
                    let (client_id, address) = {
                        let inner = inner_arc.lock();
                        (inner.clid, inner.addr.clone())
                    };
                    let trace = crate::client::diagnostics::CommandTrace {
                        command: line.name.clone(),
                        client_id,
                        address,
                    };
                    crate::client::diagnostics::command_channel().publish(
                        &crate::client::diagnostics::CommandTraceEvent::Start(trace.clone()),
                    );
                    Some(trace)
                } else {
                    None
                };
                let diag_guard = CommandDiagGuard { trace: trace_ctx };
                let outcome: Result<Vec<HashMap<String, String>>, Error> = async {
                    if let Some(ref sig) = options.signal
                        && sig.is_aborted()
                    {
                        return Err(Error::Teamspeak(
                            sig.reason().unwrap_or_else(|| "aborted".to_string()),
                        ));
                    }
                    let session_down = {
                        let inner = inner_arc.lock();
                        if !inner.can_send(&handler_outer, false) {
                            return Err(Error::not_connected());
                        }
                        inner.session_down.clone()
                    };
                    let cmd_name = line.name.clone();
                    let caller_signal = options.signal.take();
                    let line_signal = AbortSignal::new();
                    options.signal = Some(line_signal.clone());
                    let timeout_ms = options.timeout_ms.unwrap_or(10_000);
                    let fut = chain(line, options);
                    let user_abort = async {
                        match caller_signal.as_ref() {
                            Some(sig) => {
                                sig.wait_for_abort().await;
                                sig.reason().unwrap_or_else(|| "aborted".to_string())
                            }
                            None => std::future::pending().await,
                        }
                    };
                    let timeout_fut = async {
                        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
                        Error::CommandTimeout {
                            command: cmd_name.clone(),
                        }
                    };
                    tokio::select! {
                        biased;
                        reason = user_abort => {
                            line_signal.abort_with_reason(reason.clone());
                            Err(Error::Teamspeak(reason))
                        }
                        res = fut => res,
                        _ = session_down.wait_for_abort() => {
                            let cause = inner_arc
                                .lock()
                                .last_disconnect_error
                                .clone()
                                .unwrap_or(Error::not_connected());
                            line_signal.abort_with_reason(cause.to_string());
                            Err(cause)
                        }
                        err = timeout_fut => {
                            line_signal.abort_with_reason(err.to_string());
                            Err(err)
                        }
                    }
                }
                .await;
                diag_guard.finish(&outcome);
                outcome
            })
        })
    }

    /// Build the separate fire-and-forget line chain (`#lineNoWait` in `teamspeak-js`),
    /// bounded by caller `signal` and `session_down` with no timeout and no return code.
    pub(super) fn build_line_no_wait_sender_chain(
        middlewares: &[Box<dyn LineMiddleware>],
        inner_weak: Weak<Mutex<ClientInner>>,
        handler_arc: Arc<Mutex<PacketHandler>>,
    ) -> LineSender {
        let inner_outer = inner_weak.clone();
        let handler_outer = Arc::clone(&handler_arc);
        let base: LineSender = Arc::new(move |line: CommandLine, options: LineOptions| {
            let inner_weak = inner_weak.clone();
            let handler_arc = Arc::clone(&handler_arc);
            let on_sent = SEND_CALL_CTX
                .try_with(|ctx| {
                    if ctx.lock().on_sent.is_some() {
                        let ctx = Arc::clone(ctx);
                        Some(Arc::new(move || {
                            if let Some(cb) = ctx.lock().on_sent.take() {
                                cb();
                            }
                        }) as OnSentCallback)
                    } else {
                        None
                    }
                })
                .ok()
                .flatten();
            Box::pin(async move {
                let Some(inner_arc) = inner_weak.upgrade() else {
                    return Err(Error::not_connected());
                };
                let session_down = inner_arc.lock().session_down.clone();
                write_no_wait_parts(
                    &inner_arc,
                    &handler_arc,
                    &line.text,
                    on_sent,
                    options.signal.as_ref(),
                    Some(&session_down),
                )
                .await?;
                Ok(Vec::new())
            })
        });
        let chain = build_line_chain(middlewares, base);
        Arc::new(move |line: CommandLine, mut options: LineOptions| {
            let chain = Arc::clone(&chain);
            let inner_outer = inner_outer.clone();
            let handler_outer = Arc::clone(&handler_outer);
            Box::pin(async move {
                let Some(inner_arc) = inner_outer.upgrade() else {
                    return Err(Error::not_connected());
                };
                if let Some(ref sig) = options.signal
                    && sig.is_aborted()
                {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
                let session_down = {
                    let inner = inner_arc.lock();
                    if !inner.can_send(&handler_outer, false) {
                        return Err(Error::not_connected());
                    }
                    inner.session_down.clone()
                };
                let caller_signal = options.signal.take();
                let line_signal = AbortSignal::new();
                options.signal = Some(line_signal.clone());
                options.timeout_ms = None;
                let fut = chain(line, options);
                let user_abort = async {
                    match caller_signal.as_ref() {
                        Some(sig) => {
                            sig.wait_for_abort().await;
                            sig.reason().unwrap_or_else(|| "aborted".to_string())
                        }
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    biased;
                    reason = user_abort => {
                        line_signal.abort_with_reason(reason.clone());
                        Err(Error::Teamspeak(reason))
                    }
                    res = fut => res,
                    _ = session_down.wait_for_abort() => {
                        let cause = inner_arc
                            .lock()
                            .last_disconnect_error
                            .clone()
                            .unwrap_or(Error::not_connected());
                        line_signal.abort_with_reason(cause.to_string());
                        Err(cause)
                    }
                }
            })
        })
    }

    /// Build the typed command chain (`#send` in `teamspeak-js`): runs `command_middleware`
    /// BEFORE encoding, `line_middleware`, `return_code` allocation, or `CommandTracker` registration.
    pub(super) fn build_command_handler_chain(
        middlewares: &[Box<dyn CommandMiddleware>],
        line_sender: LineSender,
    ) -> CommandHandler {
        let base: CommandHandler = Arc::new(
            move |request: CommandRequest, options: Option<CommandOptions>| {
                let line_sender = Arc::clone(&line_sender);
                Box::pin(async move {
                    let voice_response = request.voice_response.clone().or_else(|| {
                        VOICE_RESPONSE_CTX
                            .try_with(Clone::clone)
                            .ok()
                            .flatten()
                            .filter(|(cmd, _)| cmd == &request.command)
                            .map(|(_, spec)| spec)
                    });
                    let text = encode_request(&request, crate::core::helpers::hash_password)?;
                    send_through_line_chain(&line_sender, text, options, voice_response, None).await
                })
            },
        );
        build_command_chain(middlewares, base)
    }

    // ---- Commands -------------------------------------------------------------

    /// Send a structured [`CommandRequest`] through `command_middleware` and `line_middleware`,
    /// mirroring `teamspeak-js` `Client.send`.
    pub async fn send(
        &self,
        request: CommandRequest,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        let captured = request
            .voice_response
            .clone()
            .map(|spec| (request.command.clone(), spec));
        VOICE_RESPONSE_CTX
            .scope(captured, (self.send_chain)(request, options))
            .await
    }

    /// Send a raw command line through `line_middleware` with default options,
    /// mirroring `teamspeak-js` `Client.exec`.
    pub async fn exec(&self, cmd: &str) -> Result<Vec<HashMap<String, String>>, Error> {
        self.exec_with_options(cmd, None).await
    }

    /// Send a raw command line through `line_middleware` with optional [`CommandOptions`],
    /// mirroring `teamspeak-js` `Client.exec(command, options)`.
    pub async fn exec_with_options(
        &self,
        cmd: &str,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        VOICE_RESPONSE_CTX
            .scope(
                None,
                send_through_line_chain(&self.line_sender, cmd.to_string(), options, None, None),
            )
            .await
    }

    /// Send a raw command line through `line_middleware` without waiting for an answer,
    /// mirroring `teamspeak-js` `Client.execNoWait`.
    pub async fn exec_no_wait(&self, cmd: &str, signal: Option<&AbortSignal>) -> Result<(), Error> {
        send_no_wait_through_line_chain(&self.line_no_wait_sender, cmd.to_string(), signal).await
    }

    // ---- Voice transmit -------------------------------------------------------

    /// Send one encoded audio frame to the current channel, mirroring `teamspeak-js` `Client.sendVoice`.
    pub fn send_voice(&self, data: Vec<u8>, codec: i32) -> Result<(), Error> {
        self.send_voice_with_options(data, codec, VoiceOptions {})
    }

    /// Send one encoded audio frame with reserved [`VoiceOptions`], matching JS `Client.sendVoice(data, codec, options)`.
    pub fn send_voice_with_options(
        &self,
        data: Vec<u8>,
        codec: i32,
        _options: VoiceOptions,
    ) -> Result<(), Error> {
        self.handle.send_voice(data, codec)
    }

    /// Send an unencrypted direct voice whisper to up to 255 channels and/or 32 clients,
    /// mirroring `teamspeak-js` `Client.sendWhisper`.
    pub fn send_whisper(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
    ) -> Result<(), Error> {
        self.send_whisper_with_options(data, targets, codec, VoiceOptions {})
    }

    /// Send a direct voice whisper with reserved [`VoiceOptions`], matching JS `Client.sendWhisper(data, targets, codec, options)`.
    pub fn send_whisper_with_options(
        &self,
        data: &[u8],
        targets: &WhisperTargets,
        codec: i32,
        _options: VoiceOptions,
    ) -> Result<(), Error> {
        self.handle.send_whisper(data, targets, codec)
    }

    /// Send an unencrypted group voice whisper (`NewProtocol | Unencrypted`),
    /// mirroring `teamspeak-js` `Client.sendGroupWhisper`.
    pub fn send_group_whisper(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
    ) -> Result<(), Error> {
        self.send_group_whisper_with_options(data, target, codec, VoiceOptions {})
    }

    /// Send a group voice whisper with reserved [`VoiceOptions`], matching JS `Client.sendGroupWhisper(data, target, codec, options)`.
    pub fn send_group_whisper_with_options(
        &self,
        data: &[u8],
        target: GroupWhisperTarget,
        codec: i32,
        _options: VoiceOptions,
    ) -> Result<(), Error> {
        self.handle.send_group_whisper(data, target, codec)
    }
}

struct CommandRegistrationGuard<'a> {
    inner: &'a Arc<Mutex<ClientInner>>,
    rc: Option<i32>,
}

impl<'a> CommandRegistrationGuard<'a> {
    fn new(inner: &'a Arc<Mutex<ClientInner>>) -> Self {
        Self { inner, rc: None }
    }

    fn set_registered(&mut self, rc: i32) {
        self.rc = Some(rc);
    }

    fn cleanup(&mut self) {
        if let Some(rc) = self.rc.take() {
            self.inner.lock().cmd_track.unregister(rc);
        }
    }
}

impl Drop for CommandRegistrationGuard<'_> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

struct CommandDiagGuard {
    trace: Option<crate::client::diagnostics::CommandTrace>,
}

impl CommandDiagGuard {
    fn finish(self, outcome: &Result<Vec<HashMap<String, String>>, Error>) {
        let Some(trace) = self.trace else {
            return;
        };
        match outcome {
            Ok(_) => crate::client::diagnostics::command_channel().publish(
                &crate::client::diagnostics::CommandTraceEvent::AsyncEnd(trace),
            ),
            Err(err) => crate::client::diagnostics::command_channel().publish(
                &crate::client::diagnostics::CommandTraceEvent::Error {
                    trace,
                    error: err.to_string(),
                },
            ),
        }
    }
}

async fn write_line_parts(
    inner_arc: &Arc<Mutex<ClientInner>>,
    handler_arc: &Arc<Mutex<PacketHandler>>,
    logger: &dyn Logger,
    cmd: &str,
    expected_epoch: Option<u64>,
    on_sent: Option<OnSentCallback>,
    custom_spec: Option<&ResponseSpec>,
    signal: Option<&AbortSignal>,
    session_down: Option<&AbortSignal>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(Error::Teamspeak(
            sig.reason().unwrap_or_else(|| "aborted".to_string()),
        ));
    }
    if session_down.is_some_and(AbortSignal::is_aborted) {
        return Err(Error::not_connected());
    }

    let parsed_cmd = crate::core::command::parse_command(cmd);
    let cmd_name = parsed_cmd
        .as_ref()
        .map(|p| p.name.clone())
        .unwrap_or_else(|| cmd.split_whitespace().next().unwrap_or("").to_string());

    let mut reg_guard = CommandRegistrationGuard::new(inner_arc);
    let (rc, rx) = {
        let mut inner = inner_arc.lock();
        if !inner.can_send(handler_arc, false) {
            return Err(Error::not_connected());
        }
        if expected_epoch.is_some_and(|exp| inner.connection_epoch != exp) {
            return Err(Error::Teamspeak(
                "connection epoch changed before command send".into(),
            ));
        }
        inner.cmd_track.register_command_with_spec(cmd, custom_spec)
    };
    reg_guard.set_registered(rc);

    let wire = commands::append_return_code(cmd, rc)?;
    logger.debug(
        &format!("command {cmd_name} awaiting response rc={rc}"),
        &[],
    );
    send_wire_line(inner_arc, handler_arc, wire).await?;
    // Fire `on_sent` synchronously right after sending the wire line, before awaiting the reply.
    if let Some(cb) = on_sent {
        cb();
    }

    let result = match signal {
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    return Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    ));
                }
                res = rx => res.map_err(|_| Error::Teamspeak("command channel closed".into()))?,
            }
        }
        None => rx
            .await
            .map_err(|_| Error::Teamspeak("command channel closed".into()))?,
    };
    reg_guard.cleanup();

    if let Some(error) = result.err {
        return Err(error);
    }
    // Sync `requested_nickname` after a successful `clientupdate` rename (JS parity).
    if cmd_name == "clientupdate"
        && let Some(renamed) = parsed_cmd
            .as_ref()
            .and_then(|p| p.params.get("client_nickname"))
    {
        inner_arc.lock().requested_nickname = renamed.clone();
    }
    Ok(result.data)
}

#[async_trait::async_trait]
impl CommandExecutor for Client {
    async fn send(
        &self,
        request: CommandRequest,
        options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        Client::send(self, request, options).await
    }
}
