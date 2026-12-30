//! Inbound packet loop, command routing, pre-init whitelist, notification dispatch, and removal/ban handling.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::Error;
use crate::client::command_tracker as commands;
use crate::client::connection_info::build_set_connection_info;
use crate::client::diagnostics::{IncomingTrace, incoming_channel};
use crate::client::trace::HandshakeStage;
use crate::client::transport::{Packet, PacketSender, PacketType};
use crate::client::view;
use crate::core::command::parse_command;
use crate::core::errors::{ErrorCode, HandshakeError, RemovedError};
use crate::core::helpers::split_command_rows;
use crate::core::notifications::{ClientRoster, NotificationResult, handle_notification};
use crate::core::types::{
    ClientChanges, ClientInfo, ClientStatus, DisconnectedEvent, Event, KickedEvent,
    NotificationEvent, ViewReadyEvent, VoiceData,
};

use super::{Client, ClientInner, LockRef};

/// Adapter exposing only the client-roster slice of [`view::ViewStore`] to [`handle_notification`].
struct ViewClientRoster<'a>(&'a mut view::ViewStore);

impl ClientRoster for ViewClientRoster<'_> {
    fn get_client(&self, id: i32) -> Option<ClientInfo> {
        self.0.client(id)
    }

    fn set_client(&mut self, _id: i32, client: ClientInfo) {
        self.0.enter_client(client);
    }

    fn remove_client(&mut self, id: i32) -> Option<ClientInfo> {
        self.0.leave_client(id)
    }

    fn move_client(&mut self, id: i32, channel_id: u64) -> Option<u64> {
        self.0.move_client(id, channel_id)
    }

    fn update_client(&mut self, id: i32, changes: &ClientChanges) {
        let _ = self.0.update_client(id, changes);
    }

    fn set_client_channel_group(
        &mut self,
        id: i32,
        channel_id: u64,
        channel_group_id: u64,
        inherited_channel_id: u64,
    ) {
        self.0
            .set_client_channel_group(id, channel_id, channel_group_id, inherited_channel_id);
    }
}

/// The only commands accepted before crypto init completes (when packets still use the public dummy key).
const PRE_INIT_COMMANDS: &[&str] = &["clientinitiv", "initivexpand2", "error"];

impl Client {
    /// Spawn the background inbound packet & connection-close processing task.
    pub(super) fn spawn_inbound_loop_parts(
        inner: Arc<Mutex<ClientInner>>,
        sender: PacketSender,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let (mut packet_rx, mut receive_error_rx, mut close_rx) = {
                let mut i = inner.lock();
                let (_, pr) = mpsc::unbounded_channel();
                let (_, rer) = mpsc::unbounded_channel();
                let (_, cr) = mpsc::unbounded_channel();
                let packet_rx = std::mem::replace(&mut i.packet_rx, pr);
                let receive_error_rx = std::mem::replace(&mut i.receive_error_rx, rer);
                let close_rx = std::mem::replace(&mut i.close_rx, cr);
                (packet_rx, receive_error_rx, close_rx)
            };
            let puzzle_abort = crate::core::types::AbortSignal::new();

            loop {
                tokio::select! {
                    biased;
                    Some(packet) = packet_rx.recv() => {
                        let mut async_puzzle: Option<(crate::client::crypto::Crypt, Vec<u8>, u32, u64)> = None;
                        let ended = {
                            let mut i = inner.lock();
                            i.defer_events = true;
                            if crate::client::transport::packet_type(&packet) == Some(PacketType::Init1)
                                && !i.crypt.crypto_init_complete
                                && packet.data.first() == Some(&3)
                            {
                                match crate::client::handshake::crypt_handshake::prepare_step3_challenge(
                                    &mut i.crypt,
                                    &packet.data,
                                ) {
                                    Ok(crate::client::handshake::crypt_handshake::Step3Preparation::Ignore) => {}
                                    Ok(crate::client::handshake::crypt_handshake::Step3Preparation::Cached(resp)) => {
                                        sender.set_crypt(i.crypt.clone());
                                        sender.send_packet(PacketType::Init1, resp, 0);
                                        if let Some(ref mut trace) = i.attempt_trace {
                                            trace.stage = HandshakeStage::PuzzleAnswered;
                                        }
                                    }
                                    Ok(crate::client::handshake::crypt_handshake::Step3Preparation::Solve { level }) => {
                                        if let Some(ref mut trace) = i.attempt_trace {
                                            trace.stage = HandshakeStage::PuzzleSolving;
                                        }
                                        async_puzzle = Some((i.crypt.clone(), packet.data.clone(), level, i.connection_epoch));
                                    }
                                    Err(err) => {
                                        ClientInner::handle_receive_error_locked(
                                            &mut LockRef::Guarded(&mut i),
                                            err,
                                            &sender,
                                        );
                                    }
                                }
                            } else {
                                ClientInner::process_packet_locked(
                                    &mut LockRef::Guarded(&mut i),
                                    &sender,
                                    packet,
                                );
                            }
                            i.status == ClientStatus::Disconnected && i.goodbye_answered.is_none()
                        };
                        Self::flush_deferred_events(&inner);
                        if let Some((crypt_snapshot, challenge_data, level, epoch)) = async_puzzle {
                            let inner_c = Arc::clone(&inner);
                            let sender_c = sender.clone();
                            let abort_c = puzzle_abort.clone();
                            tokio::spawn(async move {
                                let started = std::time::Instant::now();
                                let res = crypt_snapshot
                                    .solve_rsa_challenge_async(
                                        &challenge_data,
                                        1,
                                        level,
                                        Some(&abort_c),
                                    )
                                    .await;
                                let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
                                let mut need_flush = false;
                                {
                                    let mut i = inner_c.lock();
                                    if i.connection_epoch == epoch
                                        && !i.crypt.crypto_init_complete
                                        && i.status == ClientStatus::Connecting
                                    {
                                        i.crypt.solving_init1_challenge = false;
                                        match res {
                                            Ok(y) => {
                                                let resp = crate::client::handshake::crypt_handshake::finish_init1_step4_packet(
                                                    &mut i.crypt,
                                                    &challenge_data,
                                                    &y,
                                                    level,
                                                    duration_ms,
                                                );
                                                sender_c.set_crypt(i.crypt.clone());
                                                sender_c.send_packet(PacketType::Init1, resp, 0);
                                                if let Some(ref mut trace) = i.attempt_trace {
                                                    trace.stage = HandshakeStage::PuzzleAnswered;
                                                }
                                            }
                                            Err(err) => {
                                                if !abort_c.is_aborted() {
                                                    i.defer_events = true;
                                                    ClientInner::handle_receive_error_locked(
                                                        &mut LockRef::Guarded(&mut i),
                                                        err,
                                                        &sender_c,
                                                    );
                                                    need_flush = true;
                                                }
                                            }
                                        }
                                    }
                                }
                                if need_flush {
                                    Client::flush_deferred_events(&inner_c);
                                }
                            });
                        }
                        if ended {
                            puzzle_abort.abort();
                            break;
                        }
                    }
                    Some(err) = receive_error_rx.recv() => {
                        let ended = {
                            let mut i = inner.lock();
                            i.defer_events = true;
                            ClientInner::handle_receive_error_locked(
                                &mut LockRef::Guarded(&mut i),
                                err,
                                &sender,
                            );
                            i.status == ClientStatus::Disconnected && i.goodbye_answered.is_none()
                        };
                        Self::flush_deferred_events(&inner);
                        if ended {
                            puzzle_abort.abort();
                            break;
                        }
                    }
                    Some(err) = close_rx.recv() => {
                        puzzle_abort.abort();
                        {
                            let mut i = inner.lock();
                            i.defer_events = true;
                            ClientInner::handle_connection_closed_locked(
                                &mut LockRef::Guarded(&mut i),
                                err,
                            );
                        }
                        Self::flush_deferred_events(&inner);
                        break;
                    }
                    else => {
                        puzzle_abort.abort();
                        break;
                    }
                }
            }
        })
    }
}

impl ClientInner {
    // ---- Packet processing -------------------------------------------------------

    /// Handle a receive error reported by [`crate::client::transport::PacketHandler`],
    /// mirroring JS `Client.#handleReceiveError`.
    pub(super) fn handle_receive_error_locked(
        lock: &mut LockRef<'_, '_>,
        err: Error,
        sender: &PacketSender,
    ) {
        if lock.inner().status != ClientStatus::Connected {
            let handshake_err = match err {
                Error::Handshake(_) | Error::PuzzleTooHard(_) => err,
                other => Error::Handshake(HandshakeError::new(format!(
                    "the handshake failed on a malformed packet: {other}"
                ))),
            };
            Self::fail_connection_locked(lock, handshake_err, Some(sender));
            return;
        }
        let msg = err.to_string();
        lock.inner()
            .logger
            .debug("dropped a malformed packet", &[&msg]);
    }

    #[cfg(test)]
    pub(super) fn handle_receive_error(&mut self, err: Error, sender: &PacketSender) {
        Self::handle_receive_error_locked(&mut LockRef::Direct(self), err, sender);
    }

    pub(super) fn process_packet_locked(
        lock: &mut LockRef<'_, '_>,
        sender: &PacketSender,
        p: Packet,
    ) {
        let Some(p_type) = crate::client::transport::packet_type(&p) else {
            return;
        };
        match p_type {
            PacketType::Init1 => {
                let init1_res = {
                    let inner = lock.inner_mut();
                    if inner.crypt.crypto_init_complete {
                        return;
                    }
                    let step = p.data.first().copied().unwrap_or(0x7f);
                    match crate::client::handshake::process_init1(&mut inner.crypt, Some(&p.data)) {
                        Ok(Some(response)) => {
                            sender.set_crypt(inner.crypt.clone());
                            sender.send_packet(PacketType::Init1, response, 0);
                            if let Some(ref mut trace) = inner.attempt_trace {
                                trace.init1_step = if step == 0x7f { -1 } else { step as i16 };
                            }
                            Ok(())
                        }
                        Ok(None) => Ok(()),
                        Err(err) => Err(err),
                    }
                };
                if let Err(err) = init1_res {
                    Self::handle_receive_error_locked(lock, err, sender);
                }
            }
            PacketType::Voice | PacketType::VoiceWhisper if p.data.len() >= 5 => {
                lock.inner_mut().handle_voice_packet(
                    &p.data,
                    p_type == PacketType::VoiceWhisper,
                    p.received_at,
                );
            }
            PacketType::Command | PacketType::CommandLow if !p.data.is_empty() => {
                let s = String::from_utf8_lossy(&p.data);
                Self::handle_command_lines_locked(lock, &s, sender);
            }
            _ => {}
        }
    }

    #[cfg(test)]
    pub(super) fn process_packet(&mut self, sender: &PacketSender, p: Packet) {
        Self::process_packet_locked(&mut LockRef::Direct(self), sender, p);
    }

    fn handle_voice_packet(
        &mut self,
        payload: &[u8],
        whisper: bool,
        received_at: std::time::Instant,
    ) {
        if !self.event_handlers.has_voice_listeners() {
            return;
        }
        if self.voice_queue_full() {
            self.voice_drop_tracker.record();
            return;
        }

        if payload.len() < 5 {
            return;
        }

        let seq = u16::from_be_bytes([payload[0], payload[1]]);
        let client_id = u16::from_be_bytes([payload[2], payload[3]]) as i32;
        if client_id == self.clid {
            return;
        }

        let codec = payload[4] as i32;
        let data = bytes::Bytes::copy_from_slice(&payload[5..]);

        let voice_data = VoiceData {
            session: self.session_count,
            client_id,
            codec,
            data,
            seq,
            whisper,
            received_at,
        };

        self.dispatch_voice_data(voice_data);
    }

    pub(super) fn handle_command_lines_locked(
        lock: &mut LockRef<'_, '_>,
        s: &str,
        sender: &PacketSender,
    ) {
        if s.is_empty() {
            return;
        }
        let mut incoming_traces = Vec::new();
        for line in s.replace('\0', "\n").split('\n') {
            let trimmed = line.trim_end_matches('\r');
            if trimmed.is_empty() {
                continue;
            }
            Self::handle_command_str_locked(lock, trimmed, sender, &mut incoming_traces);
        }
        if !incoming_traces.is_empty() {
            lock.run_unlocked(|| {
                let channel = incoming_channel();
                for trace in &incoming_traces {
                    channel.publish(trace);
                }
            });
        }
    }

    #[cfg(test)]
    pub(super) fn handle_command_lines(&mut self, s: &str, sender: &PacketSender) {
        Self::handle_command_lines_locked(&mut LockRef::Direct(self), s, sender);
    }

    fn handle_command_str_locked(
        lock: &mut LockRef<'_, '_>,
        s: &str,
        sender: &PacketSender,
        incoming_traces: &mut Vec<IncomingTrace>,
    ) {
        let mut group_line: Option<(&'static str, Vec<HashMap<String, String>>)> = None;
        let parsed_cmds: Vec<_> = split_command_rows(s)
            .into_iter()
            .filter_map(|row| parse_command(&row))
            .collect();
        for cmd in parsed_cmds {
            // Before crypto init completes, packets only authenticate under the public
            // dummy key; accept only the handshake steps and server error lines.
            {
                let inner = lock.inner();
                if !inner.crypt.crypto_init_complete
                    && !PRE_INIT_COMMANDS.contains(&cmd.name.as_str())
                {
                    inner.logger.debug(
                        "dropped a command that arrived before crypto init",
                        &[&cmd.name],
                    );
                    continue;
                }

                if incoming_channel().has_subscribers() {
                    incoming_traces.push(IncomingTrace {
                        command: cmd.name.clone(),
                        client_id: inner.clid,
                        address: inner.addr.clone(),
                    });
                }
            }

            // A nameless row carries data only (e.g., command response row).
            if cmd.name.is_empty() {
                if !cmd.params.is_empty() {
                    lock.inner_mut().cmd_track.buffer(cmd.params);
                }
                continue;
            }

            // The server answers our goodbye by announcing that we left (not with an error line).
            {
                let inner = lock.inner_mut();
                if cmd.name == "notifyclientleftview"
                    && inner.clid != 0
                    && cmd.params.get("clid").map(String::as_str) == Some(&inner.clid.to_string())
                    && let Some(tx) = inner.goodbye_answered.take()
                {
                    let _ = tx.send(());
                }
            }

            if cmd.name.starts_with("notify") {
                let (leaving, result) = {
                    let inner = lock.inner_mut();
                    if inner.cmd_track.expects(&cmd.name) {
                        inner.cmd_track.set_own_client_id(inner.clid);
                        inner.cmd_track.buffer_named(&cmd.name, cmd.params.clone());
                        inner.cmd_track.offer_correlated(&cmd.name, &cmd.params);
                    }
                    if cmd.name == "notifyconnectioninforequest" {
                        inner.answer_connection_info_request(sender);
                    }
                    if cmd.name == "notifyservergrouplist" || cmd.name == "notifychannelgrouplist" {
                        let group_kind: &'static str = if cmd.name == "notifyservergrouplist" {
                            "notifyservergrouplist"
                        } else {
                            "notifychannelgrouplist"
                        };
                        if group_line
                            .as_ref()
                            .is_some_and(|(name, _)| *name != group_kind)
                            && let Some((name, rows)) = group_line.take()
                        {
                            inner.apply_group_line(name, &rows);
                        }
                        group_line
                            .get_or_insert_with(|| (group_kind, Vec::new()))
                            .1
                            .push(cmd.params.clone());
                    } else if cmd.name == "notifyserverupdated" {
                        inner.view.write().merge_server(&cmd.params);
                    }

                    // Capture any leaving client before `handle_notification` removes it,
                    // and release the ViewStore write lock before queuing events so callbacks
                    // can read the view without deadlocking.
                    let mut view = inner.view.write();
                    let leaving = (cmd.name == "notifyclientleftview")
                        .then(|| {
                            let clid = crate::core::helpers::parse_u16(
                                cmd.params.get("clid").map(String::as_str).unwrap_or(""),
                            );
                            view.client(clid)
                        })
                        .flatten();
                    let mut roster = ViewClientRoster(&mut view);
                    let result =
                        handle_notification(&cmd.name, &cmd.params, inner.clid, &mut roster);
                    (leaving, result)
                };

                match result {
                    NotificationResult::Unknown => {}
                    other => {
                        Self::process_notification_result_locked(lock, other, leaving, sender);
                    }
                }
                {
                    let inner = lock.inner_mut();
                    if inner.event_handlers.has_notification_listeners()
                        || inner.has_event_middlewares
                    {
                        inner.dispatch_event(Event::Notification(NotificationEvent {
                            name: cmd.name.clone(),
                            params: cmd.params.clone(),
                        }));
                    }
                }
                continue;
            }

            match cmd.name.as_str() {
                "clientinitiv" => {
                    if !lock.inner().crypt.crypto_init_complete {
                        if let Err(err) = crate::client::handshake::handle_handshake_init_iv(
                            lock,
                            sender,
                            &cmd.params,
                        ) {
                            Self::fail_connection_locked(lock, err, Some(sender));
                            return;
                        }
                    }
                }
                "initivexpand2" => {
                    if !lock.inner().crypt.crypto_init_complete {
                        if let Err(err) = crate::client::handshake::handle_handshake_expand2(
                            lock,
                            sender,
                            &cmd.params,
                        ) {
                            Self::fail_connection_locked(lock, err, Some(sender));
                            return;
                        }
                    }
                }
                "initserver" => {
                    if lock.inner().status == ClientStatus::Connecting
                        && lock.inner().crypt.crypto_init_complete
                    {
                        if let Err(err) =
                            crate::client::handshake::handle_init_server(lock, sender, &cmd.params)
                        {
                            Self::fail_connection_locked(lock, err, Some(sender));
                            return;
                        }
                    }
                }
                "channellist" => {
                    let inner = lock.inner_mut();
                    let welcome_done = inner.welcome_done
                        || inner.attempt_trace.as_ref().is_some_and(|t| t.welcome_done);
                    if !welcome_done {
                        if let Some(ref mut trace) = inner.attempt_trace {
                            trace.channels += 1;
                        }
                        if inner.status == ClientStatus::Connected {
                            inner
                                .view
                                .write()
                                .collect_channel(view::parse_channel(&cmd.params));
                        }
                    }
                }
                "channellistfinished" => {
                    let hook = {
                        let inner = lock.inner_mut();
                        let ready_rev = if inner.status == ClientStatus::Connected {
                            inner.view.write().finish()
                        } else {
                            None
                        };
                        if let Some(revision) = ready_rev {
                            inner.dispatch_event(Event::ViewReady(ViewReadyEvent { revision }));
                        }
                        inner.cmd_track.signal_welcome_complete();
                        inner.mark_welcome_done()
                    };
                    if let Some(hook) = hook {
                        lock.run_unlocked(hook);
                    }
                }
                "error" => {
                    Self::handle_error_locked(lock, &cmd.params, sender);
                }
                _ => {
                    lock.inner_mut()
                        .cmd_track
                        .buffer_named(&cmd.name, cmd.params);
                }
            }
        }
        if let Some((name, rows)) = group_line {
            lock.inner().apply_group_line(name, &rows);
        }
    }

    #[cfg(test)]
    pub(super) fn handle_command_str(&mut self, s: &str, sender: &PacketSender) {
        let mut incoming_traces = Vec::new();
        Self::handle_command_str_locked(
            &mut LockRef::Direct(self),
            s,
            sender,
            &mut incoming_traces,
        );
        let channel = incoming_channel();
        for trace in &incoming_traces {
            channel.publish(trace);
        }
    }

    fn apply_group_line(&self, name: &str, rows: &[HashMap<String, String>]) {
        let mut view = self.view.write();
        if name == "notifyservergrouplist" {
            let groups = rows
                .iter()
                .map(view::parse_server_group)
                .filter(|g| g.id != 0)
                .collect();
            view.set_server_groups(groups);
        } else {
            let groups = rows
                .iter()
                .map(view::parse_channel_group)
                .filter(|g| g.id != 0)
                .collect();
            view.set_channel_groups(groups);
        }
    }

    pub(super) fn handle_error_locked(
        lock: &mut LockRef<'_, '_>,
        params: &HashMap<String, String>,
        sender: &PacketSender,
    ) {
        let (err, status) = {
            let inner = lock.inner_mut();
            inner.cmd_track.set_own_client_id(inner.clid);
            let (err, rc) = commands::parse_server_error(params);
            match rc {
                Some(rc) => inner.cmd_track.resolve(rc, err.clone()),
                // No return_code: server is acknowledging an unsolicited command
                // (welcome-sequence channellist, no-RC commands like clientupdate, etc.).
                // Discard any rows buffered since the last resolved command.
                None => inner.cmd_track.on_untracked_reply(),
            }
            (err, inner.status)
        };

        // A server error before the handshake finishes fails the connection attempt immediately.
        if let Some(connect_err) = err.clone()
            && status == ClientStatus::Connecting
        {
            Self::fail_connection_locked(lock, connect_err, Some(sender));
            return;
        }

        // Banned while connected (code 3329): close immediately via removed-by-server path
        // without sending `clientdisconnect` (matching JS `#removedByServer`).
        if let Some(ref server_err) = err
            && server_err.server_error_code() == Some(ErrorCode::ConnectFailedBanned as u32)
            && status == ClientStatus::Connected
        {
            lock.inner()
                .logger
                .warn("banned by the server, closing the connection", &[]);
            Self::handle_connection_closed_locked(lock, Some(server_err.clone()));
            sender.close();
        }
    }

    #[cfg(test)]
    pub(super) fn handle_error(&mut self, params: &HashMap<String, String>, sender: &PacketSender) {
        Self::handle_error_locked(&mut LockRef::Direct(self), params, sender);
    }

    /// Someone asked the server for this client's connection info, and it asks
    /// us for the figures: answer with what this connection has measured. A
    /// failure is only logged, as the request is not one a caller made.
    fn answer_connection_info_request(&self, sender: &PacketSender) {
        if self.status != ClientStatus::Connected {
            return;
        }
        let line = build_set_connection_info(
            &sender.traffic_snapshot(),
            sender.round_trip(),
            sender.packet_loss(),
        );
        let Some(line_no_wait_sender) = self.line_no_wait_sender.clone() else {
            return;
        };
        let logger = Arc::clone(&self.logger);
        tokio::spawn(async move {
            if let Err(err) = crate::client::commands::send_no_wait_through_line_chain(
                &line_no_wait_sender,
                line,
                None,
            )
            .await
            {
                logger.debug(
                    &format!("could not answer a connection info request: {err}"),
                    &[],
                );
            }
        });
    }

    fn process_notification_result_locked(
        lock: &mut LockRef<'_, '_>,
        result: NotificationResult,
        leaving: Option<ClientInfo>,
        sender: &PacketSender,
    ) {
        match result {
            NotificationResult::ClientEnter { event } => {
                let inner = lock.inner_mut();
                if inner.clid != 0 && event.client.id == inner.clid {
                    inner.nickname = event.client.nickname.clone();
                }
                inner.dispatch_event(Event::ClientEnter(event));
            }
            NotificationResult::ClientLeave { mut event, is_self } => {
                let removed_cause = {
                    let inner = lock.inner_mut();
                    event.previous = leaving;
                    inner.dispatch_event(Event::ClientLeave(event.clone()));
                    if is_self {
                        if event.reason_id == 5 || event.reason_id == 6 {
                            inner.dispatch_event(Event::Kicked(KickedEvent {
                                reason_id: event.reason_id,
                                reason_msg: event.reason_msg.clone(),
                                invoker_id: event.invoker_id,
                                invoker_name: event.invoker_name.clone(),
                                invoker_uid: event.invoker_uid.clone(),
                                ban_duration_ms: (event.reason_id == 6)
                                    .then_some(event.ban_duration_ms)
                                    .flatten(),
                            }));
                        }
                        Some(Error::Removed(RemovedError::new(
                            event.reason_id,
                            event.reason_msg,
                            event.invoker_name,
                            event.ban_duration_ms,
                        )))
                    } else {
                        None
                    }
                };
                if let Some(cause) = removed_cause {
                    Self::handle_connection_closed_locked(lock, Some(cause));
                    sender.close();
                }
            }
            NotificationResult::ClientMoved { event } => {
                let inner = lock.inner_mut();
                let is_channel_kick =
                    inner.clid != 0 && event.id == inner.clid && event.reason_id == 4;
                inner.dispatch_event(Event::ClientMoved(event.clone()));
                if is_channel_kick {
                    inner.dispatch_event(Event::Kicked(KickedEvent {
                        reason_id: event.reason_id,
                        reason_msg: event.reason_msg,
                        invoker_id: event.invoker_id,
                        invoker_name: event.invoker_name,
                        invoker_uid: event.invoker_uid,
                        ban_duration_ms: None,
                    }));
                }
            }
            NotificationResult::ClientUpdated { event } => {
                let inner = lock.inner_mut();
                if inner.clid != 0 && event.id == inner.clid {
                    if let Some(ref nickname) = event.changes.nickname {
                        inner.nickname = nickname.clone();
                    }
                }
                inner.dispatch_event(Event::ClientUpdated(event));
            }
            NotificationResult::ClientServerGroupAdded { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ClientServerGroupAdded(event));
            }
            NotificationResult::ClientServerGroupRemoved { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ClientServerGroupRemoved(event));
            }
            NotificationResult::ClientChannelGroupChanged { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ClientChannelGroupChanged(event));
            }
            NotificationResult::TextMessage { message } => {
                lock.inner_mut().dispatch_event(Event::TextMessage(message));
            }
            NotificationResult::Poked { event } => {
                lock.inner_mut().dispatch_event(Event::Poked(event));
            }
            NotificationResult::PluginCommand { event } => {
                lock.inner_mut().dispatch_event(Event::PluginCommand(event));
            }
            NotificationResult::ServerEdited { event } => {
                let inner = lock.inner_mut();
                inner.view.write().patch_server(&event.changes);
                inner.dispatch_event(Event::ServerEdited(event));
            }
            NotificationResult::ChannelCreated { event } => {
                let inner = lock.inner_mut();
                {
                    let mut channel = view::build_created_channel(event.channel_id, &event.changes);
                    channel.parent_id = event.parent_id;
                    inner
                        .view
                        .write()
                        .apply_channel_created(channel, event.changes.order);
                }
                inner.dispatch_event(Event::ChannelCreated(event));
            }
            NotificationResult::ChannelEdited { event } => {
                let inner = lock.inner_mut();
                {
                    inner
                        .view
                        .write()
                        .apply_channel_edited(event.channel_id, &event.changes);
                }
                inner.dispatch_event(Event::ChannelEdited(event));
            }
            NotificationResult::ChannelMoved { event } => {
                let inner = lock.inner_mut();
                {
                    inner.view.write().apply_channel_moved(
                        event.channel_id,
                        event.parent_id,
                        event.order,
                    );
                }
                inner.dispatch_event(Event::ChannelMoved(event));
            }
            NotificationResult::ChannelDeleted { mut event } => {
                let inner = lock.inner_mut();
                event.previous = inner.view.write().apply_channel_deleted(event.channel_id);
                inner.dispatch_event(Event::ChannelDeleted(event));
            }
            NotificationResult::ChannelDescriptionChanged { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ChannelDescriptionChanged(event));
            }
            NotificationResult::ChannelPasswordChanged { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ChannelPasswordChanged(event));
            }
            NotificationResult::ChannelSubscribed { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ChannelSubscribed(event));
            }
            NotificationResult::ChannelUnsubscribed { event } => {
                let inner = lock.inner_mut();
                {
                    inner.view.write().drop_channel(event.channel_id);
                }
                inner.dispatch_event(Event::ChannelUnsubscribed(event));
            }
            NotificationResult::ClientChatComposing { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ClientChatComposing(event));
            }
            NotificationResult::ClientChatClosed { event } => {
                lock.inner_mut()
                    .dispatch_event(Event::ClientChatClosed(event));
            }
            NotificationResult::Unknown => {}
        }
    }

    pub(super) fn handle_connection_closed_locked(lock: &mut LockRef<'_, '_>, err: Option<Error>) {
        let was_connecting = {
            let inner = lock.inner_mut();
            if inner.status == ClientStatus::Disconnected {
                return;
            }
            // Nothing in flight can be answered any more; fail all tracked commands
            // and abort `session_down` with `NotConnected` (carrying `err` as cause)
            // in BOTH `Connecting` and `Connected` states (matching JS `client.ts:2223-2224`).
            let reset_err = match err.clone() {
                Some(cause) => Error::not_connected_with_cause(cause),
                None => Error::not_connected(),
            };
            inner.last_disconnect_error = Some(reset_err.clone());
            inner.cmd_track.reset(reset_err);
            inner.session_down.abort_with_reason("not connected");
            inner.status != ClientStatus::Connected
        };
        if was_connecting {
            let cause = err.unwrap_or_else(|| {
                Error::Teamspeak(
                    "connection closed before the TeamSpeak handshake completed".into(),
                )
            });
            Self::fail_connection_locked(lock, cause, None);
            return;
        }
        let (cause, session_end_hook) = {
            let inner = lock.inner_mut();
            inner.status = ClientStatus::Disconnected;
            inner.attempt_settled = true;
            inner.current_attempt_is_reconnect = false;
            inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
            {
                inner.view.write().end(err.clone());
            }
            inner.reset_session_metadata();
            let cause = err.unwrap_or_else(|| Error::Teamspeak("connection closed".into()));
            let session_end_hook = inner.end_session_trace(Some(cause.clone()));
            (cause, session_end_hook)
        };
        if let Some(hook) = session_end_hook {
            lock.run_unlocked(hook);
        }
        let inner = lock.inner_mut();
        inner.cached_retry_answer = None;
        let failure_id = inner.next_failure_id();
        let next_attempt = inner.loop_attempt + 1;
        let will_reconnect = inner.evaluate_will_reconnect(&cause, next_attempt, failure_id);
        inner.last_drop = Some((failure_id, cause.clone()));
        inner.emit_disconnected(DisconnectedEvent {
            error: Some(cause.clone()),
            will_reconnect,
        });
        inner.maybe_spawn_reconnect(failure_id, cause);
    }

    #[cfg(test)]
    pub(super) fn handle_connection_closed(&mut self, err: Option<Error>) {
        Self::handle_connection_closed_locked(&mut LockRef::Direct(self), err);
    }

    pub(crate) fn fail_connection_locked(
        lock: &mut LockRef<'_, '_>,
        err: Error,
        sender: Option<&PacketSender>,
    ) {
        let (attempt_failed_hook, wakers) = {
            let inner = lock.inner_mut();
            if inner.status == ClientStatus::Connected {
                return;
            }
            inner.attempt_settled = true;
            let client_ek_pending = sender.is_some_and(PacketSender::client_ek_pending);
            let attempt_failed_hook = inner.emit_attempt_failed(&err, client_ek_pending);
            inner.last_disconnect_error = Some(Error::not_connected());
            inner.cmd_track.reset(Error::not_connected());
            inner.connect_release_rx = None;
            if let Some(tx) = inner.connect_release_tx.take() {
                let _ = tx.send(true);
            }
            let wakers: Vec<_> = inner.connected_wakers.drain(..).map(|(_, w)| w).collect();
            if inner.status != ClientStatus::Disconnected {
                inner.status = ClientStatus::Disconnected;
                inner.current_attempt_is_reconnect = false;
                inner.connection_epoch = inner.connection_epoch.wrapping_add(1);
                inner.session_down.abort_with_reason("not connected");
                if let Some(sender) = sender {
                    sender.close();
                }
                {
                    inner.view.write().end(Some(err.clone()));
                }
                inner.reset_session_metadata();
                inner.cached_retry_answer = None;
                let failure_id = inner.next_failure_id();
                inner.last_attempt_failure_id = Some(failure_id);
                let will_reconnect = inner.reconnecting
                    && inner.evaluate_will_reconnect(&err, inner.loop_attempt + 1, failure_id);
                inner.emit_disconnected(DisconnectedEvent {
                    error: Some(err.clone()),
                    will_reconnect,
                });
            }
            (attempt_failed_hook, wakers)
        };
        if attempt_failed_hook.is_some() || !wakers.is_empty() {
            lock.run_unlocked(|| {
                if let Some(hook) = attempt_failed_hook {
                    hook();
                }
                for waker in wakers {
                    let _ = waker.send(Err(err.clone()));
                }
            });
        }
    }
}
