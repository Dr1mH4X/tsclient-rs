//! Inbound packet loop, command routing, pre-init whitelist, notification dispatch, and removal/ban handling.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::Error;
use crate::command::parse_command;
use crate::commands;
use crate::connection_info::build_set_connection_info;
use crate::errors::{HandshakeError, RemovedError};
use crate::helpers::split_command_rows;
use crate::notifications::{NotificationResult, handle_notification};
use crate::transfer::FtNotification;
use crate::transport::{Packet, PacketSender, PacketType};
use crate::types::{
    ClientStatus, DisconnectedEvent, Event, EventHandler, KickedEvent, ViewReadyEvent, VoiceData,
};
use crate::view;

use super::{Client, ClientInner};

/// The only commands accepted before crypto init completes (when packets still use the public dummy key).
const PRE_INIT_COMMANDS: &[&str] = &["clientinitiv", "initivexpand2", "error"];

impl Client {
    /// Spawn the background inbound packet & connection-close processing task.
    pub(super) fn spawn_inbound_loop_parts(
        inner: Arc<Mutex<ClientInner>>,
        final_event_handler: Arc<Mutex<EventHandler>>,
        sender: PacketSender,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let (mut packet_rx, mut close_rx) = {
                let mut i = inner.lock().unwrap();
                let (_, pr) = mpsc::unbounded_channel();
                let (_, cr) = mpsc::unbounded_channel();
                let packet_rx = std::mem::replace(&mut i.packet_rx, pr);
                let close_rx = std::mem::replace(&mut i.close_rx, cr);
                (packet_rx, close_rx)
            };

            loop {
                tokio::select! {
                    biased;
                    Some(packet) = packet_rx.recv() => {
                        let (pending, ended) = {
                            let mut i = inner.lock().unwrap();
                            i.defer_events = true;
                            i.process_packet(&sender, packet);
                            let pending = if i.pending_disconnect {
                                i.pending_disconnect = false;
                                Some(i.pending_disconnect_error.take())
                            } else {
                                None
                            };
                            (pending, i.status == ClientStatus::Disconnected)
                        };
                        Self::flush_deferred_events(&inner, &final_event_handler);
                        if ended {
                            break;
                        }
                        if let Some(cause) = pending {
                            let was_connected = {
                                let mut i = inner.lock().unwrap();
                                if i.status == ClientStatus::Disconnected {
                                    None
                                } else {
                                    let was_connected = i.status == ClientStatus::Connected;
                                    i.status = ClientStatus::Disconnected;
                                    i.current_attempt_is_reconnect = false;
                                    i.connection_epoch = i.connection_epoch.wrapping_add(1);
                                    i.cmd_track.reset(cause.clone().unwrap_or(Error::NotConnected));
                                    i.defer_events = true;
                                    i.view.write().unwrap().end(cause.clone());
                                    i.announce_view_changed();
                                    i.reset_session_metadata();
                                    Some(was_connected)
                                }
                            };
                            Self::flush_deferred_events(&inner, &final_event_handler);
                            let Some(was_connected) = was_connected else {
                                break;
                            };
                            if was_connected {
                                let cmd_sender = sender.create_command_sender();
                                cmd_sender(b"clientdisconnect reasonmsg=Shutdown".to_vec());
                            }
                            sender.close();
                            {
                                let mut i = inner.lock().unwrap();
                                let retry_cause = cause
                                    .clone()
                                    .unwrap_or_else(|| Error::Teamspeak("connection closed".into()));
                                i.cached_retry_answer = None;
                                let next_attempt = i.loop_attempt + 1;
                                let will_reconnect =
                                    i.evaluate_will_reconnect(&retry_cause, next_attempt);
                                i.last_drop = Some(retry_cause.clone());
                                i.emit_disconnected(DisconnectedEvent {
                                    error: cause,
                                    will_reconnect,
                                });
                                if will_reconnect {
                                    i.maybe_spawn_reconnect(retry_cause);
                                }
                            }
                            break;
                        }
                    }
                    Some(err) = close_rx.recv() => {
                        {
                            let mut i = inner.lock().unwrap();
                            i.defer_events = true;
                            i.handle_connection_closed(err);
                        }
                        Self::flush_deferred_events(&inner, &final_event_handler);
                        break;
                    }
                    else => break,
                }
            }
        })
    }
}

impl ClientInner {
    // ---- Packet processing -------------------------------------------------------

    pub(super) fn process_packet(&mut self, sender: &PacketSender, p: Packet) {
        let Some(p_type) = crate::transport::packet_type(&p) else {
            return;
        };
        match p_type {
            PacketType::Init1 => {
                if self.crypt.crypto_init_complete {
                    return;
                }
                match crate::handshake::process_init1(&mut self.crypt, Some(&p.data)) {
                    Ok(Some(response)) => {
                        sender.set_crypt(self.crypt.clone());
                        sender.send_packet(PacketType::Init1, response, 0);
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
        if self.event_handlers.voice_data.is_empty() && self.event_middlewares.is_empty() {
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
                if cmd.name == "notifyclientneededpermissions"
                    && self.status != ClientStatus::Disconnected
                {
                    if let Some(id) = cmd.params.get("permid").and_then(|v| v.parse::<u32>().ok()) {
                        match cmd
                            .params
                            .get("permvalue")
                            .and_then(|v| v.parse::<i32>().ok())
                        {
                            Some(value) => {
                                self.own_permissions.insert(id, value);
                            }
                            None => {
                                self.own_permissions.remove(&id);
                            }
                        }
                    }
                    self.dispatch_event(Event::OwnPermissionsChanged);
                }

                // The write lock covers only the ViewStore state change and is released before the event queue, so a callback can read the view without deadlocking.
                let result = {
                    let mut view = self.view.write().unwrap();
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
                continue;
            }

            match cmd.name.as_str() {
                "clientinitiv" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_handshake_init_iv(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initivexpand2" => {
                    if !self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_handshake_expand2(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "initserver" => {
                    if self.status == ClientStatus::Connecting && self.crypt.crypto_init_complete {
                        if let Err(err) =
                            crate::handshake::handle_init_server(self, sender, &cmd.params)
                        {
                            self.fail_connection(err, Some(sender));
                            return;
                        }
                    }
                }
                "channellist" => {
                    if let Some(channel) = view::parse_channel(&cmd.params) {
                        self.view.write().unwrap().collect_channel(channel);
                    }
                    self.cmd_track.buffer(cmd.params.clone());
                }
                "channellistfinished" => {
                    if self.status == ClientStatus::Connected {
                        let ready_rev = self.view.write().unwrap().finish();
                        if let Some(revision) = ready_rev {
                            self.dispatch_event(Event::ViewReady(ViewReadyEvent { revision }));
                        }
                        self.cmd_track.signal_welcome_complete();
                    }
                }
                "error" => {
                    self.handle_error(&cmd.params, sender);
                }
                _ => {
                    let params = if cmd.name.contains('=') {
                        let eq_idx = cmd.name.find('=').unwrap();
                        let k = crate::command::unescape(&cmd.name[..eq_idx]);
                        let v = crate::command::unescape(&cmd.name[eq_idx + 1..]);
                        let mut p = HashMap::new();
                        p.insert(k, v);
                        p.extend(cmd.params);
                        p
                    } else {
                        cmd.params
                    };
                    self.cmd_track.buffer(params);
                }
            }
        }
        if let Some((name, rows)) = group_line {
            self.apply_group_line(name, &rows);
        }
        if let Some((name, items)) = raw_notification {
            self.process_notification_result(
                NotificationResult::RawNotification { name, items },
                sender,
            );
        }
    }

    fn apply_group_line(&self, name: &str, rows: &[HashMap<String, String>]) {
        let mut view = self.view.write().unwrap();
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
        let id = params.get("id").map(|s| s.as_str()).unwrap_or("0");
        let banned_error = (id == "3329").then(|| err.clone()).flatten();
        match rc {
            Some(rc) => self.cmd_track.resolve(rc, err.clone()),
            // Reply to a command sent without `return_code`: it contributed no
            // rows, so this must not drop a live command's rows.
            None => self.cmd_track.on_untracked_reply(),
        }

        // A server error before the handshake finishes fails the connection attempt immediately.
        if let Some(connect_err) = err
            && self.status == ClientStatus::Connecting
        {
            self.fail_connection(connect_err, Some(sender));
            return;
        }

        if id == "3329" && self.status == ClientStatus::Connected {
            self.pending_disconnect_error = banned_error;
            // JS: `setImmediate(() => this.disconnect().catch(() => {}))`
            // Defer the disconnect to after process_packet returns and the
            // inner lock is released. The bg task checks this flag.
            self.pending_disconnect = true;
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
        let weak_inner = self.self_weak.clone();
        let logger = Arc::clone(&self.logger);
        tokio::spawn(async move {
            let send_result: Result<(), Error> = async {
                throttle.lock().await.wait(None).await?;
                let still_connected = weak_inner
                    .upgrade()
                    .is_some_and(|inner| inner.lock().unwrap().status == ClientStatus::Connected);
                if !still_connected {
                    return Err(Error::Teamspeak("not connected".into()));
                }
                let handler = final_cmd_handler.lock().unwrap().clone();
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
        self.cmd_track.reset(reset_err);
        {
            self.view.write().unwrap().end(err.clone());
        }
        self.announce_view_changed();
        self.reset_session_metadata();
        let cause = err.unwrap_or_else(|| Error::Teamspeak("connection closed".into()));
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
        if let Some(sender) = sender {
            sender.close();
        }
        {
            self.view.write().unwrap().end(Some(err.clone()));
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
