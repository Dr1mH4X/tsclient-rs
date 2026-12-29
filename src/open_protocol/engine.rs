use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use crate::core::types::{PluginCommandEvent, PluginCommandTarget};

use super::codec::{
    InboundMessage, effective_identity, encode_commands_ack, encode_commands_req,
    encode_identity_ack, encode_identity_announce, encode_panel_ack, encode_panel_req,
    encode_query_message, parse_inbound_message, sanitize_bot_command_list,
    sanitize_sendable_web_panel,
};
use super::limiter::{
    AckRateLimiter, AnnounceAttemptMode, AnnounceDecision, AnnounceState, InflightCommands,
    ProbeQueue, QueryRateLimiter,
};
use super::types::{
    BotCommandList, CAP_CHAT_SLASH_COMMANDS, CAP_UI_WEB_PANEL, COMMANDS_PLUGIN, ClientKind,
    CooldownAction, EngineEffects, IDENTITY_PLUGIN, OpenProtocolConfig, OpenProtocolEvent,
    OutboundPluginCommand, PANEL_PLUGIN, PeerIdentity, SELF_ANNOUNCE_RETRY_DELAY, SendOutcome,
    SendReceipt, TimerRequest, TimerToken, WebPanelInfo,
};

const MAX_CACHED_PEERS: usize = 1024;

/// Pure synchronous, IO-free OpenProtocol engine; it can run inside a single-threaded actor or be driven by the async managed layer.
pub struct OpenProtocolEngine {
    config: OpenProtocolConfig,
    self_clid: Option<i32>,
    self_channel_id: u64,
    server_beacon_sent: bool,
    announce_state: AnnounceState,
    ack_limiter: AckRateLimiter,
    query_limiter: QueryRateLimiter,
    inflight_commands: InflightCommands,
    inflight_panels: InflightCommands,
    probe_queue: ProbeQueue,
    clid_to_uid: HashMap<i32, String>,
    cached_peer_order: VecDeque<String>,
    peer_identities: HashMap<String, PeerIdentity>,
    peer_commands: HashMap<String, BotCommandList>,
    peer_panels: HashMap<String, WebPanelInfo>,
}

impl OpenProtocolEngine {
    pub fn new(mut config: OpenProtocolConfig, now: Instant) -> Self {
        config.commands = config.commands.map(sanitize_bot_command_list);
        config.web_panel = config
            .web_panel
            .as_ref()
            .and_then(sanitize_sendable_web_panel);
        let query_cooldown = config.query_cooldown;
        let fetch_ttl = config.commands_fetch_ttl;
        let panel_fetch_ttl = config.panel_fetch_ttl;
        let probe_interval = config.probe_interval;
        let probe_initial_delay = config.probe_initial_delay;
        let max_auto_discover_peers = config.max_auto_discover_peers;
        Self {
            config,
            self_clid: None,
            self_channel_id: 0,
            server_beacon_sent: false,
            announce_state: AnnounceState::default(),
            ack_limiter: AckRateLimiter::new(now),
            query_limiter: QueryRateLimiter::new(query_cooldown),
            inflight_commands: InflightCommands::new(fetch_ttl),
            inflight_panels: InflightCommands::new(panel_fetch_ttl),
            probe_queue: ProbeQueue::new(
                probe_interval,
                probe_initial_delay,
                max_auto_discover_peers,
            ),
            clid_to_uid: HashMap::new(),
            cached_peer_order: VecDeque::new(),
            peer_identities: HashMap::new(),
            peer_commands: HashMap::new(),
            peer_panels: HashMap::new(),
        }
    }

    pub fn effective_identity(&self) -> PeerIdentity {
        effective_identity(
            &self.config.identity,
            self.config.commands.as_ref(),
            self.config.web_panel.as_ref(),
        )
    }

    pub fn local_commands(&self) -> Option<&BotCommandList> {
        self.config.commands.as_ref()
    }

    pub fn set_commands(&mut self, commands: Option<BotCommandList>) {
        self.config.commands = commands.map(sanitize_bot_command_list);
    }

    pub fn set_commands_and_announce(
        &mut self,
        commands: Option<BotCommandList>,
        now: Instant,
    ) -> EngineEffects {
        let prev_identity = self.effective_identity();
        self.set_commands(commands);
        let next_identity = self.effective_identity();
        if prev_identity != next_identity && self.self_channel_id != 0 {
            self.begin_announce(AnnounceAttemptMode::Normal, true, now)
        } else {
            EngineEffects::default()
        }
    }

    pub fn local_web_panel(&self) -> Option<&WebPanelInfo> {
        self.config.web_panel.as_ref()
    }

    pub fn set_web_panel(&mut self, web_panel: Option<WebPanelInfo>) {
        self.config.web_panel = web_panel.as_ref().and_then(sanitize_sendable_web_panel);
    }

    pub fn set_web_panel_and_announce(
        &mut self,
        web_panel: Option<WebPanelInfo>,
        now: Instant,
    ) -> EngineEffects {
        let prev_identity = self.effective_identity();
        self.set_web_panel(web_panel);
        let next_identity = self.effective_identity();
        if prev_identity != next_identity && self.self_channel_id != 0 {
            self.begin_announce(AnnounceAttemptMode::Normal, true, now)
        } else {
            EngineEffects::default()
        }
    }

    pub fn self_client_id(&self) -> Option<i32> {
        self.self_clid
    }

    pub fn set_self_client_id(&mut self, clid: Option<i32>) {
        self.self_clid = clid;
    }

    pub fn self_channel_id(&self) -> u64 {
        self.self_channel_id
    }

    pub fn peer_identity(&self, uid: &str) -> Option<&PeerIdentity> {
        self.peer_identities.get(uid)
    }

    pub fn peer_commands(&self, uid: &str) -> Option<&BotCommandList> {
        self.peer_commands.get(uid)
    }

    pub fn peer_web_panel(&self, uid: &str) -> Option<&WebPanelInfo> {
        self.peer_panels.get(uid)
    }

    pub fn peer_identities(&self) -> &HashMap<String, PeerIdentity> {
        &self.peer_identities
    }

    pub fn peer_commands_map(&self) -> &HashMap<String, BotCommandList> {
        &self.peer_commands
    }

    pub fn peer_web_panels_map(&self) -> &HashMap<String, WebPanelInfo> {
        &self.peer_panels
    }

    pub fn on_connected(&mut self, clid: i32, channel_id: u64, now: Instant) -> EngineEffects {
        self.self_clid = Some(clid);
        self.self_channel_id = channel_id;
        if channel_id == 0 {
            return EngineEffects::default();
        }
        let mut effects = if self.config.announce_on_join {
            self.begin_announce(AnnounceAttemptMode::Normal, true, now)
        } else {
            EngineEffects::default()
        };
        self.maybe_enqueue_server_beacon(&mut effects);
        effects
    }

    pub fn on_self_moved(&mut self, channel_id: u64, now: Instant) -> EngineEffects {
        if channel_id == 0 {
            self.self_channel_id = 0;
            return EngineEffects::default();
        }
        let mut effects = EngineEffects::default();
        if !(channel_id == self.self_channel_id && self.announce_state.has_attempted()) {
            self.self_channel_id = channel_id;
            if self.config.announce_on_join {
                effects = self.begin_announce(AnnounceAttemptMode::Normal, true, now);
            }
        }
        self.maybe_enqueue_server_beacon(&mut effects);
        effects
    }

    pub fn sync_directory_peers(
        &mut self,
        peers: &[(i32, &str, u64)],
        now: Instant,
    ) -> EngineEffects {
        for &(clid, uid, _) in peers {
            if clid > 0 && !uid.is_empty() && self.self_clid != Some(clid) {
                self.clid_to_uid.insert(clid, uid.to_string());
            }
        }
        let mut effects = EngineEffects::default();
        if !self.config.auto_discover_peers || self.self_clid.is_none() {
            return effects;
        }
        if let Some(timer) = self.probe_queue.sync_peers(
            self.self_clid,
            self.self_channel_id,
            peers,
            &self.peer_identities,
            now,
        ) {
            effects.timers.push(timer);
        }
        effects
    }

    pub fn on_peer_joined(&mut self, clid: i32, uid: &str, now: Instant) -> EngineEffects {
        if clid > 0 && !uid.is_empty() && self.self_clid != Some(clid) {
            self.clid_to_uid.insert(clid, uid.to_string());
        }
        let mut effects = EngineEffects::default();
        if !self.config.auto_discover_peers || self.self_clid.is_none() {
            return effects;
        }
        if let Some(timer) =
            self.probe_queue
                .enqueue_joined(clid, uid, self.self_clid, &self.peer_identities, now)
        {
            effects.timers.push(timer);
        }
        effects
    }

    pub fn on_peer_left(&mut self, clid: i32) {
        self.on_peer_left_with_reason(clid, None);
    }

    /// Handle a member leaving the view: always drop it from the probe queue; when `reason_id` is a whole-server leave
    /// (3=timeout, 5=server kick, 6=ban, 8=voluntary disconnect) and no other session of the identity is online, clear the cache.
    pub fn on_peer_left_with_reason(&mut self, clid: i32, reason_id: Option<i32>) {
        self.probe_queue.remove_clid(clid);
        if matches!(reason_id, Some(3 | 5 | 6 | 8))
            && let Some(uid) = self.clid_to_uid.remove(&clid)
            && !self.clid_to_uid.values().any(|other| other == &uid)
        {
            self.evict_peer_cache(&uid);
        }
    }

    pub fn announce_now(&mut self, now: Instant) -> EngineEffects {
        if self.self_channel_id == 0 {
            return EngineEffects::default();
        }
        self.begin_announce(AnnounceAttemptMode::Normal, true, now)
    }

    pub fn on_timer(&mut self, token: TimerToken, now: Instant) -> EngineEffects {
        match token {
            TimerToken::AnnounceTrailing => {
                if self.self_channel_id == 0 {
                    return EngineEffects::default();
                }
                self.begin_announce(AnnounceAttemptMode::Trailing, true, now)
            }
            TimerToken::AnnounceRetry { expected_seq } => {
                if self.self_channel_id != 0
                    && self.announce_state.should_run_failure_retry(expected_seq)
                {
                    self.begin_announce(AnnounceAttemptMode::Normal, false, now)
                } else {
                    EngineEffects::default()
                }
            }
            TimerToken::ProbeNext => self.step_probe_queue(now),
        }
    }

    pub fn on_plugin_command(
        &mut self,
        event: &PluginCommandEvent,
        resolved_uid: Option<&str>,
        now: Instant,
    ) -> EngineEffects {
        let mut effects = EngineEffects::default();
        if self.self_clid == Some(event.invoker_id) {
            return effects;
        }
        let Some(message) = parse_inbound_message(&event.name, &event.data) else {
            return effects;
        };

        let peer_uid = if !event.invoker_uid.is_empty() {
            event.invoker_uid.as_str()
        } else {
            resolved_uid.filter(|u| !u.is_empty()).unwrap_or("")
        };
        if !peer_uid.is_empty() && event.invoker_id > 0 {
            self.clid_to_uid
                .insert(event.invoker_id, peer_uid.to_string());
        }
        let cooldown_key = if !peer_uid.is_empty() {
            peer_uid.to_string()
        } else {
            format!("clid:{}", event.invoker_id)
        };

        match message {
            InboundMessage::IdentityAnnounce {
                identity: maybe_identity,
                noreply,
            } => {
                let mut is_bot = false;
                if let Some(identity) = maybe_identity {
                    is_bot = identity.client_type == ClientKind::Bot;
                    self.record_peer_identity(peer_uid, event.invoker_id, identity, &mut effects);
                }
                if !noreply && (!is_bot || self.config.reply_to_bots) {
                    self.enqueue_identity_ack(
                        &cooldown_key,
                        event.invoker_id,
                        CooldownAction::IdentityAnnounce,
                        now,
                        &mut effects,
                    );
                }
            }
            InboundMessage::IdentityQuery => {
                self.enqueue_identity_ack(
                    &cooldown_key,
                    event.invoker_id,
                    CooldownAction::IdentityQuery,
                    now,
                    &mut effects,
                );
            }
            InboundMessage::IdentityAnnounceAck(identity) => {
                self.record_peer_identity(peer_uid, event.invoker_id, identity, &mut effects);
            }
            InboundMessage::CommandsListReq => {
                if let Some(ref list) = self.config.commands
                    && let Some(data) = encode_commands_ack(list, event.invoker_id)
                    && self.ack_limiter.try_acquire(
                        &cooldown_key,
                        CooldownAction::CommandsList,
                        now,
                    )
                {
                    effects.outbound.push(OutboundPluginCommand {
                        plugin: COMMANDS_PLUGIN,
                        data,
                        target: PluginCommandTarget::Client,
                        target_id: Some(event.invoker_id),
                        receipt: SendReceipt::Ack {
                            peer: cooldown_key,
                            action: CooldownAction::CommandsList,
                            acquired_at: now,
                        },
                    });
                }
            }
            InboundMessage::CommandsListAck(list) => {
                if !peer_uid.is_empty() {
                    self.inflight_commands.complete(peer_uid);
                    if self.config.cache_peers {
                        self.peer_commands
                            .insert(peer_uid.to_string(), list.clone());
                        self.track_cached_peer(peer_uid);
                    }
                }
                effects.events.push(OpenProtocolEvent::PeerCommandsUpdated {
                    peer_uid: peer_uid.to_string(),
                    clid: event.invoker_id,
                    commands: list,
                });
            }
            InboundMessage::PanelGetReq => {
                if let Some(ref panel) = self.config.web_panel
                    && let Some(data) = encode_panel_ack(panel, event.invoker_id)
                    && self
                        .ack_limiter
                        .try_acquire(&cooldown_key, CooldownAction::PanelGet, now)
                {
                    effects.outbound.push(OutboundPluginCommand {
                        plugin: PANEL_PLUGIN,
                        data,
                        target: PluginCommandTarget::Client,
                        target_id: Some(event.invoker_id),
                        receipt: SendReceipt::Ack {
                            peer: cooldown_key,
                            action: CooldownAction::PanelGet,
                            acquired_at: now,
                        },
                    });
                }
            }
            InboundMessage::PanelGetAck(panel) => {
                if !peer_uid.is_empty() {
                    self.inflight_panels.complete(peer_uid);
                    if self.config.cache_peers {
                        self.peer_panels.insert(peer_uid.to_string(), panel.clone());
                        self.track_cached_peer(peer_uid);
                    }
                }
                effects.events.push(OpenProtocolEvent::PeerWebPanelUpdated {
                    peer_uid: peer_uid.to_string(),
                    clid: event.invoker_id,
                    panel,
                });
            }
        }

        effects
    }

    pub fn request_query_peer(
        &mut self,
        clid: i32,
        peer_uid: Option<&str>,
        now: Instant,
    ) -> EngineEffects {
        let mut effects = EngineEffects::default();
        if self.self_clid.is_none() || self.self_clid == Some(clid) {
            return effects;
        }
        let clean_uid = peer_uid.filter(|u| !u.is_empty());
        if let Some(uid) = clean_uid {
            self.probe_queue.mark_discovered(uid);
        }
        let key = clean_uid
            .map(str::to_string)
            .unwrap_or_else(|| format!("clid:{clid}"));
        if !self.query_limiter.try_acquire(&key, now) {
            return effects;
        }
        effects.outbound.push(OutboundPluginCommand {
            plugin: IDENTITY_PLUGIN,
            data: encode_query_message(),
            target: PluginCommandTarget::Client,
            target_id: Some(clid),
            receipt: SendReceipt::Query {
                peer: key,
                acquired_at: now,
            },
        });
        effects
    }

    pub fn request_fetch_commands(
        &mut self,
        clid: i32,
        peer_uid: &str,
        now: Instant,
    ) -> EngineEffects {
        let mut effects = EngineEffects::default();
        if self.self_clid.is_none()
            || self.self_clid == Some(clid)
            || peer_uid.is_empty()
            || self.peer_commands.contains_key(peer_uid)
            || !self.inflight_commands.try_begin(peer_uid, now)
        {
            return effects;
        }
        effects.outbound.push(OutboundPluginCommand {
            plugin: COMMANDS_PLUGIN,
            data: encode_commands_req(),
            target: PluginCommandTarget::Client,
            target_id: Some(clid),
            receipt: SendReceipt::CommandsFetch {
                peer_uid: peer_uid.to_string(),
                started_at: now,
            },
        });
        effects
    }

    pub fn request_fetch_web_panel(
        &mut self,
        clid: i32,
        peer_uid: &str,
        now: Instant,
    ) -> EngineEffects {
        let mut effects = EngineEffects::default();
        if self.self_clid.is_none()
            || self.self_clid == Some(clid)
            || peer_uid.is_empty()
            || self.peer_panels.contains_key(peer_uid)
            || !self.inflight_panels.try_begin(peer_uid, now)
        {
            return effects;
        }
        effects.outbound.push(OutboundPluginCommand {
            plugin: PANEL_PLUGIN,
            data: encode_panel_req(),
            target: PluginCommandTarget::Client,
            target_id: Some(clid),
            receipt: SendReceipt::PanelFetch {
                peer_uid: peer_uid.to_string(),
                started_at: now,
            },
        });
        effects
    }

    pub fn on_send_outcome(&mut self, receipt: SendReceipt, outcome: SendOutcome) -> EngineEffects {
        let mut effects = EngineEffects::default();
        let flood = match outcome {
            SendOutcome::Succeeded => {
                if matches!(receipt, SendReceipt::Announce { .. }) {
                    self.announce_state.record_success();
                }
                return effects;
            }
            SendOutcome::Failed { flood } => flood,
        };

        if flood && !self.probe_queue.is_halted() {
            self.probe_queue.halt_for_flood();
            effects.events.push(OpenProtocolEvent::ProbeHaltedByFlood);
        }

        match receipt {
            SendReceipt::Announce {
                attempt_at,
                seq_at_start,
                allow_failure_retry,
            } => {
                let should_retry = self
                    .announce_state
                    .rollback_failure(attempt_at, seq_at_start);
                if allow_failure_retry && should_retry && !flood {
                    effects.timers.push(TimerRequest {
                        delay: SELF_ANNOUNCE_RETRY_DELAY,
                        token: TimerToken::AnnounceRetry {
                            expected_seq: seq_at_start,
                        },
                    });
                }
            }
            SendReceipt::ServerBeacon => {}
            SendReceipt::Ack {
                peer,
                action,
                acquired_at,
            } => {
                self.ack_limiter.rollback(&peer, action, acquired_at);
            }
            SendReceipt::Query { peer, acquired_at } => {
                self.query_limiter.rollback(&peer, acquired_at);
            }
            SendReceipt::ProbeQuery {
                peer_uid,
                acquired_at,
            } => {
                if flood {
                    self.query_limiter.rollback(&peer_uid, acquired_at);
                }
            }
            SendReceipt::CommandsFetch {
                peer_uid,
                started_at,
            } => {
                self.inflight_commands.rollback(&peer_uid, started_at);
            }
            SendReceipt::PanelFetch {
                peer_uid,
                started_at,
            } => {
                self.inflight_panels.rollback(&peer_uid, started_at);
            }
        }
        effects
    }

    pub fn reset(&mut self, now: Instant) {
        self.self_clid = None;
        self.self_channel_id = 0;
        self.server_beacon_sent = false;
        self.clid_to_uid.clear();
        self.cached_peer_order.clear();
        self.peer_identities.clear();
        self.peer_commands.clear();
        self.peer_panels.clear();
        self.announce_state.reset();
        self.ack_limiter.reset(now);
        self.query_limiter.reset();
        self.inflight_commands.reset();
        self.inflight_panels.reset();
        self.probe_queue.reset();
    }

    fn maybe_enqueue_server_beacon(&mut self, effects: &mut EngineEffects) {
        if !self.config.server_announce_on_join
            || self.server_beacon_sent
            || self.self_channel_id == 0
        {
            return;
        }
        self.server_beacon_sent = true;
        let identity = self.effective_identity();
        if let Some(data) =
            encode_identity_announce(&identity, true, PluginCommandTarget::Server, None)
        {
            effects.outbound.push(OutboundPluginCommand {
                plugin: IDENTITY_PLUGIN,
                data,
                target: PluginCommandTarget::Server,
                target_id: None,
                receipt: SendReceipt::ServerBeacon,
            });
        }
    }

    fn step_probe_queue(&mut self, now: Instant) -> EngineEffects {
        let mut effects = EngineEffects::default();
        if !self.config.auto_discover_peers || self.self_clid.is_none() {
            return effects;
        }
        let (next, next_timer) = self.probe_queue.pop_next_ready(&self.peer_identities, now);
        if let Some(timer) = next_timer {
            effects.timers.push(timer);
        }
        if let Some((clid, uid)) = next
            && self.query_limiter.try_acquire(&uid, now)
        {
            effects.outbound.push(OutboundPluginCommand {
                plugin: IDENTITY_PLUGIN,
                data: encode_query_message(),
                target: PluginCommandTarget::Client,
                target_id: Some(clid),
                receipt: SendReceipt::ProbeQuery {
                    peer_uid: uid,
                    acquired_at: now,
                },
            });
        }
        effects
    }

    fn begin_announce(
        &mut self,
        mode: AnnounceAttemptMode,
        allow_failure_retry: bool,
        now: Instant,
    ) -> EngineEffects {
        let mut effects = EngineEffects::default();
        let identity = self.effective_identity();
        let Some(data) =
            encode_identity_announce(&identity, false, PluginCommandTarget::CurrentChannel, None)
        else {
            return effects;
        };

        match self.announce_state.try_begin(mode, now) {
            AnnounceDecision::SendNow {
                attempt_at,
                seq_at_start,
            } => {
                effects.outbound.push(OutboundPluginCommand {
                    plugin: IDENTITY_PLUGIN,
                    data,
                    target: PluginCommandTarget::CurrentChannel,
                    target_id: None,
                    receipt: SendReceipt::Announce {
                        attempt_at,
                        seq_at_start,
                        allow_failure_retry,
                    },
                });
            }
            AnnounceDecision::ScheduleTrailing { wait } => {
                effects.timers.push(TimerRequest {
                    delay: wait,
                    token: TimerToken::AnnounceTrailing,
                });
            }
            AnnounceDecision::AlreadyScheduled => {}
        }
        effects
    }

    fn enqueue_identity_ack(
        &mut self,
        cooldown_key: &str,
        invoker_id: i32,
        action: CooldownAction,
        now: Instant,
        effects: &mut EngineEffects,
    ) {
        let identity = self.effective_identity();
        let Some(data) = encode_identity_ack(&identity, invoker_id) else {
            return;
        };
        if !self.ack_limiter.try_acquire(cooldown_key, action, now) {
            return;
        }
        effects.outbound.push(OutboundPluginCommand {
            plugin: IDENTITY_PLUGIN,
            data,
            target: PluginCommandTarget::Client,
            target_id: Some(invoker_id),
            receipt: SendReceipt::Ack {
                peer: cooldown_key.to_string(),
                action,
                acquired_at: now,
            },
        });
    }

    fn record_peer_identity(
        &mut self,
        peer_uid: &str,
        clid: i32,
        identity: PeerIdentity,
        effects: &mut EngineEffects,
    ) {
        if !peer_uid.is_empty() {
            self.probe_queue.mark_discovered(peer_uid);
            if self.config.cache_peers {
                let changed = self.peer_identities.get(peer_uid) != Some(&identity);
                if changed || !identity.has_capability(CAP_CHAT_SLASH_COMMANDS) {
                    self.peer_commands.remove(peer_uid);
                }
                if changed || !identity.has_capability(CAP_UI_WEB_PANEL) {
                    self.peer_panels.remove(peer_uid);
                }
                self.peer_identities
                    .insert(peer_uid.to_string(), identity.clone());
                self.track_cached_peer(peer_uid);
            }
        }
        effects.events.push(OpenProtocolEvent::PeerIdentityUpdated {
            peer_uid: peer_uid.to_string(),
            clid,
            identity,
        });
    }

    fn track_cached_peer(&mut self, peer_uid: &str) {
        if !self.cached_peer_order.iter().any(|uid| uid == peer_uid) {
            self.cached_peer_order.push_back(peer_uid.to_string());
        }
        while self.cached_peer_order.len() > MAX_CACHED_PEERS {
            let Some(oldest) = self.cached_peer_order.pop_front() else {
                break;
            };
            self.peer_identities.remove(&oldest);
            self.peer_commands.remove(&oldest);
            self.peer_panels.remove(&oldest);
        }
    }

    fn evict_peer_cache(&mut self, peer_uid: &str) {
        self.peer_identities.remove(peer_uid);
        self.peer_commands.remove(peer_uid);
        self.peer_panels.remove(peer_uid);
        self.cached_peer_order.retain(|uid| uid != peer_uid);
        self.inflight_commands.complete(peer_uid);
        self.inflight_panels.complete(peer_uid);
        self.probe_queue.forget_uid(peer_uid);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::open_protocol::types::{BotCommand, CAP_CHAT_SLASH_COMMANDS};

    fn bot_config() -> OpenProtocolConfig {
        OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "TestBot", "1.0.0"))
            .with_commands(
                BotCommandList::new(vec![BotCommand::new("replay", "Replay voice")])
                    .with_prefix("!"),
            )
    }

    #[test]
    fn connected_and_duplicate_move_do_not_double_announce() {
        let t0 = Instant::now();
        let mut engine =
            OpenProtocolEngine::new(bot_config().with_server_announce_on_join(true), t0);

        let e1 = engine.on_connected(7, 5, t0);
        assert_eq!(e1.outbound.len(), 2);
        assert_eq!(e1.outbound[0].target, PluginCommandTarget::CurrentChannel);
        assert!(!e1.outbound[0].data.contains("noreply"));
        assert_eq!(e1.outbound[1].target, PluginCommandTarget::Server);
        assert!(e1.outbound[1].data.contains(r#""noreply":true"#));

        // A repeated notification in the same channel triggers no extra broadcast or server announce.
        let e2 = engine.on_self_moved(5, t0 + Duration::from_millis(100));
        assert!(e2.outbound.is_empty());
        assert!(e2.timers.is_empty());

        // An actual channel switch only schedules the same-channel trailing broadcast and does not resend the server-wide one-way announce.
        let e3 = engine.on_self_moved(6, t0 + Duration::from_millis(200));
        assert!(e3.outbound.is_empty());
        assert_eq!(e3.timers.len(), 1);
        assert_eq!(e3.timers[0].token, TimerToken::AnnounceTrailing);
    }

    #[test]
    fn announce_failure_schedules_single_retry_only() {
        let t0 = Instant::now();
        let mut engine = OpenProtocolEngine::new(bot_config(), t0);
        let e1 = engine.on_connected(7, 5, t0);
        let receipt = e1.outbound[0].receipt.clone();

        let retry = engine.on_send_outcome(receipt, SendOutcome::Failed { flood: false });
        assert_eq!(retry.timers.len(), 1);
        let TimerToken::AnnounceRetry { expected_seq } = retry.timers[0].token else {
            panic!("expected AnnounceRetry timer");
        };

        let e2 = engine.on_timer(
            TimerToken::AnnounceRetry { expected_seq },
            t0 + Duration::from_millis(500),
        );
        assert_eq!(e2.outbound.len(), 1);
        let second_failure = engine.on_send_outcome(
            e2.outbound[0].receipt.clone(),
            SendOutcome::Failed { flood: false },
        );
        assert!(second_failure.timers.is_empty());
    }

    #[test]
    fn noreply_announce_caches_without_ack_while_query_still_replies() {
        let t0 = Instant::now();
        let mut engine = OpenProtocolEngine::new(bot_config(), t0);
        engine.on_connected(7, 5, t0);

        let beacon = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: serde_json::json!({
                "v": 1,
                "action": "announce",
                "client_type": "flspeak",
                "app_name": "FlSpeak",
                "app_version": "0.1.14",
                "noreply": true
            })
            .to_string(),
            invoker_id: 21,
            invoker_name: "Alice".to_string(),
            invoker_uid: "alice-uid".to_string(),
        };
        let eff = engine.on_plugin_command(&beacon, None, t0);
        assert!(eff.outbound.is_empty());
        assert_eq!(
            engine
                .peer_identity("alice-uid")
                .map(|i| i.app_name.as_str()),
            Some("FlSpeak")
        );

        // Even a forged query payload carrying noreply: true must still get an announce_ack.
        let query = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"query","noreply":true}"#.to_string(),
            invoker_id: 21,
            invoker_name: "Alice".to_string(),
            invoker_uid: "alice-uid".to_string(),
        };
        let q_eff = engine.on_plugin_command(&query, None, t0);
        assert_eq!(q_eff.outbound.len(), 1);
        assert_eq!(q_eff.outbound[0].target, PluginCommandTarget::Client);
        assert_eq!(q_eff.outbound[0].target_id, Some(21));
    }

    #[test]
    fn self_echo_is_ignored_and_list_req_replies_with_ack() {
        let t0 = Instant::now();
        let mut engine = OpenProtocolEngine::new(bot_config(), t0);
        engine.on_connected(7, 5, t0);

        let self_event = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"announce","client_type":"bot"}"#.to_string(),
            invoker_id: 7,
            invoker_name: "TestBot".to_string(),
            invoker_uid: "self-uid".to_string(),
        };
        let self_effects = engine.on_plugin_command(&self_event, None, t0);
        assert!(self_effects.outbound.is_empty());
        assert!(self_effects.events.is_empty());

        let req_event = PluginCommandEvent {
            name: COMMANDS_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"list_req"}"#.to_string(),
            invoker_id: 42,
            invoker_name: "Alice".to_string(),
            invoker_uid: "alice-uid".to_string(),
        };
        let req_effects = engine.on_plugin_command(&req_event, None, t0);
        assert_eq!(req_effects.outbound.len(), 1);
        assert_eq!(req_effects.outbound[0].plugin, COMMANDS_PLUGIN);
        assert_eq!(req_effects.outbound[0].target, PluginCommandTarget::Client);
        assert_eq!(req_effects.outbound[0].target_id, Some(42));
        assert!(
            req_effects.outbound[0]
                .data
                .contains(r#""command_prefix":"!""#)
        );
    }

    #[test]
    fn cross_channel_probe_queue_cancels_on_announce_and_trips_on_flood() {
        let t0 = Instant::now();
        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"))
                .with_auto_discover_peers(true);
        let mut engine = OpenProtocolEngine::new(config, t0);
        engine.on_connected(3, 1, t0);

        let sync = engine.sync_directory_peers(
            &[
                (3, "self-uid", 1),
                (12, "bot-uid", 8),
                (13, "peer-a", 9),
                (14, "peer-b", 10),
            ],
            t0,
        );
        assert_eq!(sync.timers.len(), 1);
        assert_eq!(sync.timers[0].token, TimerToken::ProbeNext);

        // While queued, peer-a's noreply server announce updates the cache and removes it from the probe queue.
        let beacon = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"announce","client_type":"flspeak","app_name":"FlSpeak","app_version":"0.1.14","noreply":true}"#.to_string(),
            invoker_id: 13,
            invoker_name: "PeerA".to_string(),
            invoker_uid: "peer-a".to_string(),
        };
        let b_eff = engine.on_plugin_command(&beacon, None, t0 + Duration::from_millis(200));
        assert!(b_eff.outbound.is_empty());

        // First timer tick: probe bot-uid, skip the removed peer-a, then schedule peer-b.
        let t1 = t0 + Duration::from_millis(1500);
        let p1 = engine.on_timer(TimerToken::ProbeNext, t1);
        assert_eq!(p1.outbound.len(), 1);
        assert_eq!(p1.outbound[0].target_id, Some(12));
        assert_eq!(p1.timers.len(), 1);

        // Server flood error 524: trip the breaker and clear the queue; later timer ticks send nothing.
        let halt = engine.on_send_outcome(
            p1.outbound[0].receipt.clone(),
            SendOutcome::Failed { flood: true },
        );
        assert_eq!(halt.events, vec![OpenProtocolEvent::ProbeHaltedByFlood]);

        let p2 = engine.on_timer(TimerToken::ProbeNext, t1 + Duration::from_millis(900));
        assert!(p2.outbound.is_empty());
        assert!(p2.timers.is_empty());
    }

    #[test]
    fn peer_discovery_caching_query_cooldown_and_inflight_ttl() {
        let t0 = Instant::now();
        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"));
        let mut engine = OpenProtocolEngine::new(config, t0);
        engine.on_connected(3, 1, t0);

        let bot_announce = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: serde_json::json!({
                "v": 1,
                "action": "announce",
                "client_type": "bot",
                "app_name": "TeamSpeakClaw",
                "app_version": "0.5.0",
                "capabilities": [CAP_CHAT_SLASH_COMMANDS]
            })
            .to_string(),
            invoker_id: 12,
            invoker_name: "ClawBot".to_string(),
            invoker_uid: "bot-uid".to_string(),
        };
        let eff = engine.on_plugin_command(&bot_announce, None, t0);
        assert_eq!(eff.events.len(), 1);
        assert_eq!(
            engine.peer_identity("bot-uid").map(|i| i.app_name.as_str()),
            Some("TeamSpeakClaw")
        );

        let q1 = engine.request_query_peer(20, None, t0);
        assert_eq!(q1.outbound.len(), 1);
        let q2 = engine.request_query_peer(20, None, t0 + Duration::from_secs(5));
        assert!(q2.outbound.is_empty());
        let q3 = engine.request_query_peer(20, None, t0 + Duration::from_secs(31));
        assert_eq!(q3.outbound.len(), 1);

        let f1 = engine.request_fetch_commands(12, "bot-uid", t0);
        assert_eq!(f1.outbound.len(), 1);
        let f2 = engine.request_fetch_commands(12, "bot-uid", t0 + Duration::from_secs(5));
        assert!(f2.outbound.is_empty());
        let f3 = engine.request_fetch_commands(12, "bot-uid", t0 + Duration::from_secs(16));
        assert_eq!(f3.outbound.len(), 1);

        let list_ack = PluginCommandEvent {
            name: COMMANDS_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"list_ack","command_prefix":"!","commands":[{"name":"replay","desc":"Replay"}]}"#.to_string(),
            invoker_id: 12,
            invoker_name: "ClawBot".to_string(),
            invoker_uid: "bot-uid".to_string(),
        };
        let ack_eff = engine.on_plugin_command(&list_ack, None, t0 + Duration::from_secs(17));
        assert_eq!(ack_eff.events.len(), 1);
        assert!(engine.peer_commands("bot-uid").is_some());
        assert!(
            engine
                .request_fetch_commands(12, "bot-uid", t0 + Duration::from_secs(18))
                .outbound
                .is_empty()
        );
    }

    #[test]
    fn peer_leave_evicts_server_departures_but_keeps_view_exits_and_reannounces_on_cmd_change() {
        let t0 = Instant::now();
        let mut engine = OpenProtocolEngine::new(bot_config(), t0);
        engine.on_connected(3, 1, t0);

        let peer_announce = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: serde_json::json!({
                "v": 1,
                "action": "announce",
                "client_type": "bot",
                "app_name": "PeerBot",
                "app_version": "1.0.0",
                "capabilities": [CAP_CHAT_SLASH_COMMANDS]
            })
            .to_string(),
            invoker_id: 20,
            invoker_name: "PeerBot".to_string(),
            invoker_uid: "peer-uid".to_string(),
        };
        engine.on_plugin_command(&peer_announce, None, t0);
        let list_ack = PluginCommandEvent {
            name: COMMANDS_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"list_ack","commands":[{"name":"help"}]}"#.to_string(),
            invoker_id: 20,
            invoker_name: "PeerBot".to_string(),
            invoker_uid: "peer-uid".to_string(),
        };
        engine.on_plugin_command(&list_ack, None, t0);
        assert!(engine.peer_identity("peer-uid").is_some());
        assert!(engine.peer_commands("peer-uid").is_some());

        // Moving to an unsubscribed channel (reason 1) keeps cached identity & commands.
        engine.on_peer_left_with_reason(20, Some(1));
        assert!(engine.peer_identity("peer-uid").is_some());
        assert!(engine.peer_commands("peer-uid").is_some());

        // Leaving the server (reason 8) evicts both identity & command caches.
        engine.on_peer_left_with_reason(20, Some(8));
        assert!(engine.peer_identity("peer-uid").is_none());
        assert!(engine.peer_commands("peer-uid").is_none());

        // Removing slash commands while connected re-announces updated capability state.
        let eff = engine.set_commands_and_announce(None, t0 + Duration::from_secs(3));
        assert_eq!(eff.outbound.len(), 1);
        assert!(!eff.outbound[0].data.contains(CAP_CHAT_SLASH_COMMANDS));
    }

    #[test]
    fn web_panel_capability_sync_and_announce_transitions() {
        let t0 = Instant::now();
        // Invalid URL in initial config is dropped and never advertises ui:web_panel.
        let config = OpenProtocolConfig::new(
            PeerIdentity::new(ClientKind::Bot, "PanelBot", "1.0.0")
                .with_capabilities([CAP_UI_WEB_PANEL]),
        )
        .with_web_panel(WebPanelInfo::new("javascript:alert(1)"));
        let mut engine = OpenProtocolEngine::new(config, t0);
        assert!(engine.local_web_panel().is_none());
        assert!(!engine.effective_identity().has_capability(CAP_UI_WEB_PANEL));

        let conn = engine.on_connected(7, 5, t0);
        assert_eq!(conn.outbound.len(), 1);
        assert!(!conn.outbound[0].data.contains(CAP_UI_WEB_PANEL));

        // Setting another invalid panel produces no announcement.
        let invalid_eff = engine.set_web_panel_and_announce(
            Some(WebPanelInfo::new("file:///etc/passwd")),
            t0 + Duration::from_secs(3),
        );
        assert!(invalid_eff.outbound.is_empty());
        assert!(engine.local_web_panel().is_none());

        // Setting a <= 512-char URL that exceeds the TS3 wire budget neither retains local_web_panel
        // nor advertises ui:web_panel.
        let over_wire = WebPanelInfo::new(format!(
            "https://example.com{}",
            "/".repeat(super::super::types::MAX_PANEL_URL_CHARS - "https://example.com".len())
        ));
        let over_wire_eff =
            engine.set_web_panel_and_announce(Some(over_wire), t0 + Duration::from_secs(3));
        assert!(over_wire_eff.outbound.is_empty());
        assert!(engine.local_web_panel().is_none());
        assert!(!engine.effective_identity().has_capability(CAP_UI_WEB_PANEL));

        // Enabling a valid panel triggers announce with ui:web_panel.
        let enable_eff = engine.set_web_panel_and_announce(
            Some(WebPanelInfo::new("HTTPS://Panel.Example.Com/v1").with_title("  Bot\nPanel  ")),
            t0 + Duration::from_secs(4),
        );
        assert_eq!(enable_eff.outbound.len(), 1);
        assert!(enable_eff.outbound[0].data.contains(CAP_UI_WEB_PANEL));
        assert_eq!(
            engine.local_web_panel(),
            Some(&WebPanelInfo {
                url: "https://Panel.Example.Com/v1".to_string(),
                title: Some("BotPanel".to_string()),
            })
        );

        // Switching from one valid panel to another updates local state without re-announcing.
        let update_eff = engine.set_web_panel_and_announce(
            Some(WebPanelInfo::new("https://panel.example.com/v2").with_title("V2")),
            t0 + Duration::from_secs(8),
        );
        assert!(update_eff.outbound.is_empty());
        assert!(update_eff.timers.is_empty());
        assert_eq!(
            engine.local_web_panel().map(|p| p.url.as_str()),
            Some("https://panel.example.com/v2")
        );

        // Removing panel re-announces without ui:web_panel.
        let disable_eff = engine.set_web_panel_and_announce(None, t0 + Duration::from_secs(12));
        assert_eq!(disable_eff.outbound.len(), 1);
        assert!(!disable_eff.outbound[0].data.contains(CAP_UI_WEB_PANEL));
        assert!(engine.local_web_panel().is_none());
    }

    #[test]
    fn web_panel_get_req_reply_cooldown_bucket_and_rollback() {
        let t0 = Instant::now();
        let config = OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "PanelBot", "1.0"))
            .with_web_panel(
                WebPanelInfo::new("https://panel.example.com/bot").with_title("Bot Panel"),
            );
        let mut engine = OpenProtocolEngine::new(config, t0);
        engine.on_connected(7, 5, t0);

        // Self-echo is ignored for both get_req and get_ack.
        let self_req = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: encode_panel_req(),
            invoker_id: 7,
            invoker_name: "PanelBot".to_string(),
            invoker_uid: "self-uid".to_string(),
        };
        assert!(
            engine
                .on_plugin_command(&self_req, None, t0)
                .outbound
                .is_empty()
        );
        let self_ack = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"get_ack","url":"https://panel.example.com/bot"}"#.to_string(),
            invoker_id: 7,
            invoker_name: "PanelBot".to_string(),
            invoker_uid: "self-uid".to_string(),
        };
        assert!(
            engine
                .on_plugin_command(&self_ack, None, t0)
                .events
                .is_empty()
        );

        // Unsupported version or unknown action is ignored.
        for bad in [
            r#"{"v":2,"action":"get_req"}"#,
            r#"{"v":1,"action":"bogus"}"#,
        ] {
            let ev = PluginCommandEvent {
                name: PANEL_PLUGIN.to_string(),
                data: bad.to_string(),
                invoker_id: 42,
                invoker_name: "Alice".to_string(),
                invoker_uid: "alice-uid".to_string(),
            };
            assert!(engine.on_plugin_command(&ev, None, t0).outbound.is_empty());
        }

        // Valid get_req sends unicast get_ack and respects 5s PanelGet cooldown.
        let req = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: encode_panel_req(),
            invoker_id: 42,
            invoker_name: "Alice".to_string(),
            invoker_uid: "alice-uid".to_string(),
        };
        let r1 = engine.on_plugin_command(&req, None, t0);
        assert_eq!(r1.outbound.len(), 1);
        assert_eq!(r1.outbound[0].plugin, PANEL_PLUGIN);
        assert_eq!(r1.outbound[0].target, PluginCommandTarget::Client);
        assert_eq!(r1.outbound[0].target_id, Some(42));
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &r1.outbound[0].data),
            Some(InboundMessage::PanelGetAck(WebPanelInfo {
                url: "https://panel.example.com/bot".to_string(),
                title: Some("Bot Panel".to_string()),
            }))
        );

        // Within 5s cooldown -> suppressed.
        assert!(
            engine
                .on_plugin_command(&req, None, t0 + Duration::from_secs(4))
                .outbound
                .is_empty()
        );

        // Failed Ack rolls back per-peer cooldown, allowing immediate retry before 5s.
        engine.on_send_outcome(
            r1.outbound[0].receipt.clone(),
            SendOutcome::Failed { flood: false },
        );
        let r_retry = engine.on_plugin_command(&req, None, t0 + Duration::from_secs(1));
        assert_eq!(r_retry.outbound.len(), 1);

        // Succeeds again once 5s cooldown elapses.
        assert!(
            engine
                .on_plugin_command(&req, None, t0 + Duration::from_secs(5))
                .outbound
                .is_empty()
        );
        let r_after = engine.on_plugin_command(&req, None, t0 + Duration::from_secs(6));
        assert_eq!(r_after.outbound.len(), 1);

        // Global ACK token bucket caps bursts across distinct peers.
        let t_burst = t0 + Duration::from_secs(30);
        for i in 0..4 {
            let peer_req = PluginCommandEvent {
                name: PANEL_PLUGIN.to_string(),
                data: encode_panel_req(),
                invoker_id: 100 + i,
                invoker_name: format!("Peer{i}"),
                invoker_uid: format!("peer-{i}"),
            };
            assert_eq!(
                engine
                    .on_plugin_command(&peer_req, None, t_burst)
                    .outbound
                    .len(),
                1
            );
        }
        let fifth_req = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: encode_panel_req(),
            invoker_id: 105,
            invoker_name: "Peer5".to_string(),
            invoker_uid: "peer-5".to_string(),
        };
        assert!(
            engine
                .on_plugin_command(&fifth_req, None, t_burst)
                .outbound
                .is_empty()
        );

        // When no web_panel is configured, get_req produces no reply.
        engine.set_web_panel(None);
        assert!(
            engine
                .on_plugin_command(&fifth_req, None, t_burst + Duration::from_secs(10))
                .outbound
                .is_empty()
        );
    }

    #[test]
    fn web_panel_on_demand_fetch_inflight_ttl_rollback_and_flood() {
        let t0 = Instant::now();
        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"))
                .with_auto_discover_peers(true)
                .with_panel_fetch_ttl(Duration::from_secs(15));
        let mut engine = OpenProtocolEngine::new(config, t0);
        engine.on_connected(3, 1, t0);

        // Receiving a peer identity advertising ui:web_panel must NOT auto-fetch get_req.
        let bot_announce = PluginCommandEvent {
            name: IDENTITY_PLUGIN.to_string(),
            data: serde_json::json!({
                "v": 1,
                "action": "announce",
                "client_type": "bot",
                "app_name": "PanelBot",
                "app_version": "1.0.0",
                "capabilities": [CAP_UI_WEB_PANEL]
            })
            .to_string(),
            invoker_id: 12,
            invoker_name: "PanelBot".to_string(),
            invoker_uid: "bot-uid".to_string(),
        };
        let announce_eff = engine.on_plugin_command(&bot_announce, None, t0);
        assert!(
            announce_eff
                .outbound
                .iter()
                .all(|cmd| cmd.plugin != PANEL_PLUGIN)
        );

        // On-demand fetch sends unicast get_req and deduplicates while in-flight.
        let f1 = engine.request_fetch_web_panel(12, "bot-uid", t0);
        assert_eq!(f1.outbound.len(), 1);
        assert_eq!(f1.outbound[0].plugin, PANEL_PLUGIN);
        assert_eq!(f1.outbound[0].target, PluginCommandTarget::Client);
        assert_eq!(f1.outbound[0].target_id, Some(12));
        assert_eq!(
            parse_inbound_message(PANEL_PLUGIN, &f1.outbound[0].data),
            Some(InboundMessage::PanelGetReq)
        );
        assert!(
            engine
                .request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(5))
                .outbound
                .is_empty()
        );

        // Non-flood failure rolls back in-flight state immediately.
        let fail_eff = engine.on_send_outcome(
            f1.outbound[0].receipt.clone(),
            SendOutcome::Failed { flood: false },
        );
        assert!(fail_eff.events.is_empty());
        let f2 = engine.request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(6));
        assert_eq!(f2.outbound.len(), 1);

        // Flood 524 failure halts probing AND rolls back in-flight state.
        let flood_eff = engine.on_send_outcome(
            f2.outbound[0].receipt.clone(),
            SendOutcome::Failed { flood: true },
        );
        assert_eq!(
            flood_eff.events,
            vec![OpenProtocolEvent::ProbeHaltedByFlood]
        );
        let f3 = engine.request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(7));
        assert_eq!(f3.outbound.len(), 1);

        // TTL expiry allows retry when no ack arrives.
        assert!(
            engine
                .request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(21))
                .outbound
                .is_empty()
        );
        let f4 = engine.request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(22));
        assert_eq!(f4.outbound.len(), 1);

        // Inbound get_ack caches panel, emits PeerWebPanelUpdated, and suppresses further fetches.
        let ack_ev = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"get_ack","url":"https://panel.example.com/bot","title":"Bot UI"}"#.to_string(),
            invoker_id: 12,
            invoker_name: "PanelBot".to_string(),
            invoker_uid: "bot-uid".to_string(),
        };
        let ack_eff = engine.on_plugin_command(&ack_ev, None, t0 + Duration::from_secs(23));
        assert_eq!(
            ack_eff.events,
            vec![OpenProtocolEvent::PeerWebPanelUpdated {
                peer_uid: "bot-uid".to_string(),
                clid: 12,
                panel: WebPanelInfo {
                    url: "https://panel.example.com/bot".to_string(),
                    title: Some("Bot UI".to_string()),
                },
            }]
        );
        assert_eq!(
            engine.peer_web_panel("bot-uid").map(|p| p.url.as_str()),
            Some("https://panel.example.com/bot")
        );
        assert_eq!(engine.peer_web_panels_map().len(), 1);
        assert!(
            engine
                .request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(24))
                .outbound
                .is_empty()
        );
    }

    #[test]
    fn web_panel_cache_invalidation_eviction_and_reset() {
        let t0 = Instant::now();
        let mut engine = OpenProtocolEngine::new(
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14")),
            t0,
        );
        engine.on_connected(3, 1, t0);

        let make_identity_ev =
            |clid: i32, uid: &str, app_name: &str, app_ver: &str, caps: &[&str]| {
                PluginCommandEvent {
                    name: IDENTITY_PLUGIN.to_string(),
                    data: serde_json::json!({
                        "v": 1,
                        "action": "announce_ack",
                        "client_type": "bot",
                        "app_name": app_name,
                        "app_version": app_ver,
                        "capabilities": caps
                    })
                    .to_string(),
                    invoker_id: clid,
                    invoker_name: app_name.to_string(),
                    invoker_uid: uid.to_string(),
                }
            };
        let make_panel_ev = |clid: i32, uid: &str, url: &str| PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: serde_json::json!({
                "v": 1,
                "action": "get_ack",
                "url": url,
                "title": "Dashboard"
            })
            .to_string(),
            invoker_id: clid,
            invoker_name: "Bot".to_string(),
            invoker_uid: uid.to_string(),
        };

        // 1. Same identity re-received preserves cached panel.
        engine.on_plugin_command(
            &make_identity_ev(20, "peer-uid", "PanelBot", "1.0.0", &[CAP_UI_WEB_PANEL]),
            None,
            t0,
        );
        engine.on_plugin_command(
            &make_panel_ev(20, "peer-uid", "https://panel.example.com/1"),
            None,
            t0,
        );
        assert!(engine.peer_web_panel("peer-uid").is_some());

        engine.on_plugin_command(
            &make_identity_ev(20, "peer-uid", "PanelBot", "1.0.0", &[CAP_UI_WEB_PANEL]),
            None,
            t0 + Duration::from_secs(1),
        );
        assert!(engine.peer_web_panel("peer-uid").is_some());

        // 2. Identity app_version change invalidates cached panel.
        engine.on_plugin_command(
            &make_identity_ev(20, "peer-uid", "PanelBot", "1.1.0", &[CAP_UI_WEB_PANEL]),
            None,
            t0 + Duration::from_secs(2),
        );
        assert!(engine.peer_web_panel("peer-uid").is_none());

        // 3. Identity app_name change invalidates cached panel.
        engine.on_plugin_command(
            &make_panel_ev(20, "peer-uid", "https://panel.example.com/2"),
            None,
            t0 + Duration::from_secs(3),
        );
        assert!(engine.peer_web_panel("peer-uid").is_some());
        engine.on_plugin_command(
            &make_identity_ev(20, "peer-uid", "RenamedBot", "1.1.0", &[CAP_UI_WEB_PANEL]),
            None,
            t0 + Duration::from_secs(4),
        );
        assert!(engine.peer_web_panel("peer-uid").is_none());

        // 4. Identity dropping CAP_UI_WEB_PANEL invalidates cached panel.
        engine.on_plugin_command(
            &make_panel_ev(20, "peer-uid", "https://panel.example.com/3"),
            None,
            t0 + Duration::from_secs(5),
        );
        assert!(engine.peer_web_panel("peer-uid").is_some());
        engine.on_plugin_command(
            &make_identity_ev(20, "peer-uid", "RenamedBot", "1.1.0", &[]),
            None,
            t0 + Duration::from_secs(6),
        );
        assert!(engine.peer_web_panel("peer-uid").is_none());

        // 5. Server leave evicts panel cache and clears in-flight state; view exit keeps cache.
        engine.on_plugin_command(
            &make_panel_ev(20, "peer-uid", "https://panel.example.com/4"),
            None,
            t0 + Duration::from_secs(7),
        );
        engine.on_peer_left_with_reason(20, Some(1));
        assert!(engine.peer_web_panel("peer-uid").is_some());
        engine.on_peer_left_with_reason(20, Some(8));
        assert!(engine.peer_web_panel("peer-uid").is_none());

        // 6. MAX_CACHED_PEERS eviction drops the oldest peer's panel along with identity.
        for i in 0..=MAX_CACHED_PEERS {
            let uid = format!("cached-{i}");
            let clid = 1000 + i as i32;
            engine.on_plugin_command(
                &make_panel_ev(clid, &uid, &format!("https://panel.example.com/{i}")),
                None,
                t0 + Duration::from_secs(10),
            );
        }
        assert!(engine.peer_web_panel("cached-0").is_none());
        assert!(
            engine
                .peer_web_panel(&format!("cached-{MAX_CACHED_PEERS}"))
                .is_some()
        );

        // 7. Reset clears peer_panels and inflight_panels.
        let inflight_req =
            engine.request_fetch_web_panel(999, "pending-uid", t0 + Duration::from_secs(11));
        assert_eq!(inflight_req.outbound.len(), 1);
        engine.reset(t0 + Duration::from_secs(12));
        assert!(engine.peer_web_panels_map().is_empty());
        engine.on_connected(3, 1, t0 + Duration::from_secs(13));
        assert_eq!(
            engine
                .request_fetch_web_panel(999, "pending-uid", t0 + Duration::from_secs(13))
                .outbound
                .len(),
            1
        );
    }

    #[test]
    fn web_panel_with_cache_peers_disabled_and_web_panel_opt_builder() {
        let t0 = Instant::now();
        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"))
                .with_cache_peers(false)
                .with_web_panel_opt(Some(
                    WebPanelInfo::new("https://panel.example.com/opt").with_title("Opt"),
                ));
        let mut engine = OpenProtocolEngine::new(config, t0);
        assert_eq!(
            engine.local_web_panel().map(|p| p.url.as_str()),
            Some("https://panel.example.com/opt")
        );

        let cleared_cfg =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"))
                .with_web_panel(WebPanelInfo::new("https://panel.example.com/temp"))
                .with_web_panel_opt(None);
        assert!(cleared_cfg.web_panel.is_none());

        engine.on_connected(3, 1, t0);

        // Start an on-demand fetch and verify in-flight deduplication while pending.
        let f1 = engine.request_fetch_web_panel(12, "bot-uid", t0);
        assert_eq!(f1.outbound.len(), 1);
        assert!(
            engine
                .request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(1))
                .outbound
                .is_empty()
        );

        // Inbound get_ack emits PeerWebPanelUpdated, does not cache into peer_panels,
        // and clears in-flight state so a subsequent fetch sends immediately.
        let ack_ev = PluginCommandEvent {
            name: PANEL_PLUGIN.to_string(),
            data: r#"{"v":1,"action":"get_ack","url":"https://remote.example.com/ui","title":"Remote"}"#.to_string(),
            invoker_id: 12,
            invoker_name: "RemoteBot".to_string(),
            invoker_uid: "bot-uid".to_string(),
        };
        let ack_eff = engine.on_plugin_command(&ack_ev, None, t0 + Duration::from_secs(2));
        assert_eq!(
            ack_eff.events,
            vec![OpenProtocolEvent::PeerWebPanelUpdated {
                peer_uid: "bot-uid".to_string(),
                clid: 12,
                panel: WebPanelInfo {
                    url: "https://remote.example.com/ui".to_string(),
                    title: Some("Remote".to_string()),
                },
            }]
        );
        assert!(engine.peer_web_panel("bot-uid").is_none());
        assert!(engine.peer_web_panels_map().is_empty());

        let f2 = engine.request_fetch_web_panel(12, "bot-uid", t0 + Duration::from_secs(3));
        assert_eq!(f2.outbound.len(), 1);
    }
}
