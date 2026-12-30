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
use crate::core::notifications::{NotificationResult, handle_notification};
use crate::core::types::{
    ClientStatus, DisconnectedEvent, Event, EventHandler, KickedEvent, NotificationEvent,
    ViewReadyEvent, VoiceData,
};
use crate::file::classic::transfer::FtNotification;

use super::{Client, ClientInner};

/// The only commands accepted before crypto init completes (when packets still use the public dummy key).
const PRE_INIT_COMMANDS: &[&str] = &["clientinitiv", "initivexpand2", "error"];

fn parse_strict_positive_u32(raw: &str) -> Option<u32> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u32>().ok().filter(|&id| id > 0)
}

fn parse_strict_i32(raw: &str) -> Option<i32> {
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i32>().ok()
}

#[derive(Default)]
struct PendingOwnPermissionsBatch {
    initial_values: HashMap<u32, Option<i32>>,
    notifications: Vec<NotificationEvent>,
}

impl Client {
    /// Spawn the background inbound packet & connection-close processing task.
    pub(super) fn spawn_inbound_loop_parts(
        inner: Arc<Mutex<ClientInner>>,
        final_event_handler: Arc<Mutex<EventHandler>>,
        sender: PacketSender,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let (mut packet_rx, mut close_rx) = {
                let mut i = inner.lock();
                let (_, pr) = mpsc::unbounded_channel();
                let (_, cr) = mpsc::unbounded_channel();
                let packet_rx = std::mem::replace(&mut i.packet_rx, pr);
                let close_rx = std::mem::replace(&mut i.close_rx, cr);
                (packet_rx, close_rx)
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
                                        i.fail_connection(err, Some(&sender));
                                    }
                                }
                            } else {
                                i.process_packet(&sender, packet);
                            }
                            i.status == ClientStatus::Disconnected && i.goodbye_answered.is_none()
                        };
                        Self::flush_deferred_events(&inner, &final_event_handler);
                        if let Some((crypt_snapshot, challenge_data, level, epoch)) = async_puzzle {
                            let inner_c = Arc::clone(&inner);
                            let ev_c = Arc::clone(&final_event_handler);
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
                                                    i.fail_connection(err, Some(&sender_c));
                                                    need_flush = true;
                                                }
                                            }
                                        }
                                    }
                                }
                                if need_flush {
                                    Client::flush_deferred_events(&inner_c, &ev_c);
                                }
                            });
                        }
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
                            i.handle_connection_closed(err);
                        }
                        Self::flush_deferred_events(&inner, &final_event_handler);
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

    pub(super) fn process_packet(&mut self, sender: &PacketSender, p: Packet) {
        let Some(p_type) = crate::client::transport::packet_type(&p) else {
            return;
        };
        match p_type {
            PacketType::Init1 => {
                if self.crypt.crypto_init_complete {
                    return;
                }
                let step = p.data.first().copied().unwrap_or(0x7f);
                match crate::client::handshake::process_init1(&mut self.crypt, Some(&p.data)) {
                    Ok(Some(response)) => {
                        sender.set_crypt(self.crypt.clone());
                        sender.send_packet(PacketType::Init1, response, 0);
                        if let Some(ref mut trace) = self.attempt_trace {
                            trace.init1_step = if step == 0x7f { -1 } else { step as i16 };
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        self.fail_connection(err, Some(sender));
                    }
                }
            }
            PacketType::Voice | PacketType::VoiceWhisper if p.data.len() >= 5 => {
                self.handle_voice_packet(
                    &p.data,
                    p_type == PacketType::VoiceWhisper,
                    p.received_at,
                );
            }
            PacketType::Command | PacketType::CommandLow if !p.data.is_empty() => {
                if let Ok(s) = String::from_utf8(p.data) {
                    self.handle_command_lines(&s, sender);
                }
            }
            _ => {}
        }
    }

    fn handle_voice_packet(
        &mut self,
        payload: &[u8],
        whisper: bool,
        received_at: std::time::Instant,
    ) {
        if self.event_handlers.voice_data.is_empty()
            && self.event_handlers.voice_iterators.is_empty()
            && self.event_middlewares.is_empty()
        {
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

        self.dispatch_event(Event::VoiceData(voice_data));
    }

    pub(super) fn handle_command_lines(&mut self, s: &str, sender: &PacketSender) {
        if s.is_empty() {
            return;
        }
        for line in s.replace('\0', "\n").split('\n') {
            let trimmed = line.trim_end_matches('\r');
            if trimmed.is_empty() {
                continue;
            }
            self.handle_command_str(trimmed, sender);
        }
        self.announce_view_changed();
    }

    pub(super) fn handle_command_str(&mut self, s: &str, sender: &PacketSender) {
        let mut raw_notification: Option<(String, Vec<HashMap<String, String>>)> = None;
        let mut group_line: Option<(&'static str, Vec<HashMap<String, String>>)> = None;
        let mut pending_own_perms: Option<PendingOwnPermissionsBatch> = None;
        let parsed_cmds: Vec<_> = split_command_rows(s)
            .into_iter()
            .filter_map(|row| parse_command(&row))
            .collect();
        if self.crypt.crypto_init_complete
            && let Some(first) = parsed_cmds.first()
            && first.name.starts_with("notify")
            && parsed_cmds.iter().all(|c| c.name == first.name)
        {
            self.cmd_track.set_own_client_id(self.clid);
            let rows: Vec<HashMap<String, String>> =
                parsed_cmds.iter().map(|c| c.params.clone()).collect();
            self.cmd_track.buffer_notification_rows(&first.name, &rows);
        }
        for cmd in parsed_cmds {
            // Before crypto init completes, packets only authenticate under the public
            // dummy key; accept only the handshake steps and server error lines.
            if !self.crypt.crypto_init_complete && !PRE_INIT_COMMANDS.contains(&cmd.name.as_str()) {
                self.logger.debug(
                    "dropped a command that arrived before crypto init",
                    &[&cmd.name],
                );
                continue;
            }

            if incoming_channel().has_subscribers() {
                incoming_channel().publish(&IncomingTrace {
                    command: cmd.name.clone(),
                    client_id: self.clid,
                    address: self.addr.clone(),
                });
            }

            if cmd.name != "notifyclientneededpermissions"
                && let Some(batch) = pending_own_perms.take()
            {
                self.flush_own_permissions_batch(batch);
            }

            // A nameless row carries data only (e.g., command response row).
            if cmd.name.is_empty() {
                if !cmd.params.is_empty() {
                    self.cmd_track.buffer(cmd.params);
                }
                continue;
            }

            // The server answers our goodbye by announcing that we left (not with an error line).
            if cmd.name == "notifyclientleftview"
                && self.clid != 0
                && cmd.params.get("clid").map(String::as_str) == Some(&self.clid.to_string())
                && let Some(tx) = self.goodbye_answered.take()
            {
                let _ = tx.send(());
            }

            if cmd.name.starts_with("notify") {
                if cmd.name == "notifyconnectioninforequest" {
                    self.answer_connection_info_request(sender);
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
                        self.apply_group_line(name, &rows);
                    }
                    group_line
                        .get_or_insert_with(|| (group_kind, Vec::new()))
                        .1
                        .push(cmd.params.clone());
                }
                if cmd.name == "notifyclientneededpermissions" {
                    let batch =
                        pending_own_perms.get_or_insert_with(PendingOwnPermissionsBatch::default);
                    if self.status != ClientStatus::Disconnected
                        && let Some(id) = cmd
                            .params
                            .get("permid")
                            .and_then(|v| parse_strict_positive_u32(v))
                    {
                        match cmd.params.get("permvalue").map(String::as_str) {
                            None | Some("") => {
                                batch
                                    .initial_values
                                    .entry(id)
                                    .or_insert_with(|| self.own_permissions.get(&id).copied());
                                self.own_permissions.remove(&id);
                            }
                            Some(raw) => {
                                if let Some(value) = parse_strict_i32(raw) {
                                    batch
                                        .initial_values
                                        .entry(id)
                                        .or_insert_with(|| self.own_permissions.get(&id).copied());
                                    self.own_permissions.insert(id, value);
                                }
                            }
                        }
                    }
                }

                // The write lock covers only the ViewStore state change and is released before the event queue, so a callback can read the view without deadlocking.
                let result = {
                    let mut view = self.view.write();
                    handle_notification(&cmd.name, &cmd.params, self.clid, &mut view)
                };

                match result {
                    NotificationResult::RawNotification { name, items } => {
                        raw_notification
                            .get_or_insert_with(|| (name, Vec::new()))
                            .1
                            .extend(items);
                    }
                    other => {
                        self.process_notification_result(other, sender);
                    }
                }
                if self.event_handlers.has_notification_listeners()
                    || !self.event_middlewares.is_empty()
                {
                    let notif = NotificationEvent {
                        name: cmd.name.clone(),
                        params: cmd.params.clone(),
                    };
                    if let Some(batch) = pending_own_perms.as_mut() {
                        batch.notifications.push(notif);
                    } else {
                        self.dispatch_event(Event::Notification(notif));
                    }
                }
                continue;
            }

            match cmd.name.as_str() {
                "clientinitiv" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) = crate::client::handshake::handle_handshake_init_iv(
                            self,
                            sender,
                            &cmd.params,
                        ) {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initivexpand2" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) = crate::client::handshake::handle_handshake_expand2(
                            self,
                            sender,
                            &cmd.params,
                        ) {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initserver" => {
                    if self.status == ClientStatus::Connecting && self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::client::handshake::handle_init_server(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "channellist" => {
                    if let Some(ref mut trace) = self.attempt_trace
                        && !trace.welcome_done
                    {
                        trace.channels += 1;
                    }
                    if let Some(channel) = view::parse_channel(&cmd.params) {
                        self.view.write().collect_channel(channel);
                    }
                    self.cmd_track
                        .buffer_named("channellist", cmd.params.clone());
                }
                "channellistfinished" => {
                    if self.status == ClientStatus::Connected {
                        let ready_rev = self.view.write().finish();
                        if let Some(revision) = ready_rev {
                            self.dispatch_event(Event::ViewReady(ViewReadyEvent { revision }));
                        }
                        self.cmd_track.signal_welcome_complete();
                        self.mark_welcome_done();
                    }
                }
                "error" => {
                    self.handle_error(&cmd.params, sender);
                }
                _ => {
                    if let Some((raw_k, raw_v)) = cmd.name.split_once('=') {
                        let k = crate::core::command::unescape(raw_k);
                        let v = crate::core::command::unescape(raw_v);
                        let mut p = HashMap::new();
                        p.insert(k, v);
                        p.extend(cmd.params);
                        self.cmd_track.buffer(p);
                    } else {
                        self.cmd_track.buffer_named(&cmd.name, cmd.params);
                    }
                }
            }
        }
        if let Some((name, rows)) = group_line {
            self.apply_group_line(name, &rows);
        }
        if let Some(batch) = pending_own_perms {
            self.flush_own_permissions_batch(batch);
        }
        if let Some((name, items)) = raw_notification {
            self.process_notification_result(
                NotificationResult::RawNotification { name, items },
                sender,
            );
        }
    }

    fn flush_own_permissions_batch(&mut self, batch: PendingOwnPermissionsBatch) {
        if self.status != ClientStatus::Disconnected {
            let changed = batch
                .initial_values
                .into_iter()
                .any(|(id, before)| self.own_permissions.get(&id).copied() != before);
            if changed {
                self.dispatch_event(Event::OwnPermissionsChanged);
            }
        }
        for notif in batch.notifications {
            self.dispatch_event(Event::Notification(notif));
        }
    }

    fn apply_group_line(&self, name: &str, rows: &[HashMap<String, String>]) {
        let mut view = self.view.write();
        if name == "notifyservergrouplist" {
            let groups = rows.iter().filter_map(view::parse_server_group).collect();
            view.set_server_groups(groups);
        } else {
            let groups = rows.iter().filter_map(view::parse_channel_group).collect();
            view.set_channel_groups(groups);
        }
    }

    pub(super) fn handle_error(&mut self, params: &HashMap<String, String>, sender: &PacketSender) {
        let (err, rc) = commands::parse_server_error(params);
        match rc {
            Some(rc) => self.cmd_track.resolve(rc, err.clone()),
            // Reply to a command sent without `return_code`: it contributed no
            // rows, so this must not drop a live command's rows.
            None => self.cmd_track.on_untracked_reply(),
        }

        // A server error before the handshake finishes fails the connection attempt immediately.
        if let Some(connect_err) = err.clone()
            && self.status == ClientStatus::Connecting
        {
            self.fail_connection(connect_err, Some(sender));
            return;
        }

        // Banned while connected (code 3329): close immediately via removed-by-server path
        // without sending `clientdisconnect` (matching JS `#removedByServer`).
        if let Some(ref server_err) = err
            && server_err.server_error_code() == Some(ErrorCode::ConnectFailedBanned as u32)
            && self.status == ClientStatus::Connected
        {
            self.logger
                .warn("banned by the server, closing the connection", &[]);
            self.handle_connection_closed(Some(server_err.clone()));
            sender.close();
        }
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
        let throttle = Arc::clone(&self.throttle);
        let final_cmd_handler = Arc::clone(&self.final_cmd_handler);
        let final_line_sender = self.final_line_sender.clone();
        let weak_inner = self.self_weak.clone();
        let logger = Arc::clone(&self.logger);
        tokio::spawn(async move {
            let send_result: Result<(), Error> = async {
                if let Some(line_sender) = final_line_sender {
                    crate::client::commands::send_no_wait_through_line_chain(
                        &line_sender,
                        line,
                        None,
                    )
                    .await?;
                    return Ok(());
                }
                throttle.lock().await.wait(None).await?;
                let still_connected = weak_inner
                    .upgrade()
                    .is_some_and(|inner| inner.lock().status == ClientStatus::Connected);
                if !still_connected {
                    return Err(Error::Teamspeak("not connected".into()));
                }
                let handler = final_cmd_handler.lock().clone();
                handler(line).await
            }
            .await;
            if let Err(err) = send_result {
                logger.debug(
                    &format!("could not answer a connection info request: {err}"),
                    &[],
                );
            }
        });
    }

    fn process_notification_result(&mut self, result: NotificationResult, sender: &PacketSender) {
        match result {
            NotificationResult::ClientEnter { event } => {
                if self.clid != 0 && event.client.id == self.clid {
                    self.nickname = event.client.nickname.clone();
                }
                self.dispatch_event(Event::ClientEnter(event));
            }
            NotificationResult::ClientLeave { event, is_self } => {
                self.dispatch_event(Event::ClientLeave(event.clone()));
                if is_self {
                    if event.reason_id == 5 || event.reason_id == 6 {
                        self.dispatch_event(Event::Kicked(KickedEvent {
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
                    let cause = Error::Removed(RemovedError::new(
                        event.reason_id,
                        event.reason_msg.clone(),
                        event.invoker_name.clone(),
                        event.ban_duration_ms,
                    ));
                    self.handle_connection_closed(Some(cause));
                    sender.close();
                }
            }
            NotificationResult::ClientMoved { event } => {
                let is_channel_kick =
                    self.clid != 0 && event.id == self.clid && event.reason_id == 4;
                self.dispatch_event(Event::ClientMoved(event.clone()));
                if is_channel_kick {
                    self.dispatch_event(Event::Kicked(KickedEvent {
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
                if self.clid != 0 && event.id == self.clid {
                    if let Some(ref nickname) = event.changes.nickname {
                        self.nickname = nickname.clone();
                    }
                }
                self.dispatch_event(Event::ClientUpdated(event));
            }
            NotificationResult::ClientServerGroupAdded { event } => {
                self.dispatch_event(Event::ClientServerGroupAdded(event));
            }
            NotificationResult::ClientServerGroupRemoved { event } => {
                self.dispatch_event(Event::ClientServerGroupRemoved(event));
            }
            NotificationResult::ClientChannelGroupChanged { event } => {
                self.dispatch_event(Event::ClientChannelGroupChanged(event));
            }
            NotificationResult::TextMessage { message } => {
                self.dispatch_event(Event::TextMessage(message));
            }
            NotificationResult::Poked { event } => {
                self.dispatch_event(Event::Poked(event));
            }
            NotificationResult::StartUpload { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Upload(info));
            }
            NotificationResult::StartDownload { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Download(info));
            }
            NotificationResult::FileTransferStatus { info } => {
                self.ft_track
                    .notify(info.client_file_transfer_id, FtNotification::Status(info));
            }
            NotificationResult::PluginCommand { event } => {
                self.dispatch_event(Event::PluginCommand(event));
            }
            NotificationResult::ServerEdited { event } => {
                let updated = self.update_server_info(&event.changes, true);
                self.dispatch_event(Event::ServerEdited(event));
                if let Some(info) = updated {
                    self.dispatch_event(Event::ServerInfoUpdated(Box::new(info)));
                }
            }
            NotificationResult::ServerUpdated { params } => {
                self.merge_server_info(&params, false);
            }
            NotificationResult::ChannelCreated { event } => {
                self.dispatch_event(Event::ChannelCreated(event));
            }
            NotificationResult::ChannelEdited { event } => {
                self.dispatch_event(Event::ChannelEdited(event));
            }
            NotificationResult::ChannelMoved { event } => {
                self.dispatch_event(Event::ChannelMoved(event));
            }
            NotificationResult::ChannelDeleted { event } => {
                self.dispatch_event(Event::ChannelDeleted(event));
            }
            NotificationResult::ChannelDescriptionChanged { event } => {
                self.dispatch_event(Event::ChannelDescriptionChanged(event));
            }
            NotificationResult::ChannelPasswordChanged { event } => {
                self.dispatch_event(Event::ChannelPasswordChanged(event));
            }
            NotificationResult::ChannelSubscribed { event } => {
                self.dispatch_event(Event::ChannelSubscribed(event));
            }
            NotificationResult::ChannelUnsubscribed { event } => {
                self.dispatch_event(Event::ChannelUnsubscribed(event));
            }
            NotificationResult::ClientChatComposing { event } => {
                self.dispatch_event(Event::ClientChatComposing(event));
            }
            NotificationResult::ClientChatClosed { event } => {
                self.dispatch_event(Event::ClientChatClosed(event));
            }
            NotificationResult::RawNotification { name, items } => {
                self.dispatch_event(Event::RawNotification { name, items });
            }
        }
    }

    pub(super) fn handle_connection_closed(&mut self, err: Option<Error>) {
        if self.status == ClientStatus::Disconnected {
            return;
        }
        if self.status == ClientStatus::Connecting {
            let cause = err.unwrap_or_else(|| {
                Error::Handshake(HandshakeError::new(
                    "connection closed before the TeamSpeak handshake completed",
                ))
            });
            self.fail_connection(cause, None);
            return;
        }
        self.status = ClientStatus::Disconnected;
        self.current_attempt_is_reconnect = false;
        self.connection_epoch = self.connection_epoch.wrapping_add(1);
        let reset_err = err.clone().unwrap_or(Error::NotConnected);
        self.last_disconnect_error = Some(reset_err.clone());
        self.session_down.abort_with_reason("not connected");
        self.cmd_track.reset(reset_err);
        {
            self.view.write().end(err.clone());
        }
        self.announce_view_changed();
        self.reset_session_metadata();
        let cause = err.unwrap_or_else(|| Error::Teamspeak("connection closed".into()));
        self.end_session_trace(Some(cause.clone()));
        self.cached_retry_answer = None;
        let next_attempt = self.loop_attempt + 1;
        let will_reconnect = self.evaluate_will_reconnect(&cause, next_attempt);
        self.last_drop = Some(cause.clone());
        self.emit_disconnected(DisconnectedEvent {
            error: Some(cause.clone()),
            will_reconnect,
        });
        if will_reconnect {
            self.maybe_spawn_reconnect(cause);
        }
    }

    pub(crate) fn fail_connection(&mut self, err: Error, sender: Option<&PacketSender>) {
        if self.status == ClientStatus::Connected {
            return;
        }
        let client_ek_pending = sender.is_some_and(PacketSender::client_ek_pending);
        self.emit_attempt_failed(&err, client_ek_pending);
        self.cmd_track.reset(err.clone());
        for (_, waker) in self.connected_wakers.drain(..) {
            let _ = waker.send(Err(err.clone()));
        }
        if self.status == ClientStatus::Disconnected {
            return;
        }
        self.status = ClientStatus::Disconnected;
        self.current_attempt_is_reconnect = false;
        self.connection_epoch = self.connection_epoch.wrapping_add(1);
        self.last_disconnect_error = Some(err.clone());
        self.session_down.abort_with_reason("not connected");
        if let Some(sender) = sender {
            sender.close();
        }
        {
            self.view.write().end(Some(err.clone()));
        }
        self.announce_view_changed();
        self.reset_session_metadata();
        self.cached_retry_answer = None;
        let will_reconnect =
            self.reconnecting && self.evaluate_will_reconnect(&err, self.loop_attempt + 1);
        self.emit_disconnected(DisconnectedEvent {
            error: Some(err),
            will_reconnect,
        });
    }
}
