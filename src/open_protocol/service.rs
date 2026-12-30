use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use tokio::sync::broadcast;

use crate::client::{Client, ClientStatus, ClientWeak};
use crate::core::types::{Event, EventName, ViewStatus};

use super::engine::OpenProtocolEngine;
use super::types::{
    BotCommandList, EngineEffects, OpenProtocolConfig, OpenProtocolEvent, PeerIdentity,
    SendOutcome, SendReceipt, TimerToken, WebPanelInfo,
};

struct ServiceState {
    epoch: u64,
    engine: OpenProtocolEngine,
    /// Last `(clid, uid, channel_id)` snapshot synced to the probe queue, keeping `on_view_changed` idempotent.
    last_synced_peers: Vec<(i32, String, u64)>,
}

/// One-line OpenProtocol handle for ordinary async applications (bots and clients).
pub struct OpenProtocolHandle {
    client: ClientWeak,
    state: Mutex<ServiceState>,
    events: broadcast::Sender<OpenProtocolEvent>,
}

impl OpenProtocolHandle {
    /// Mount OpenProtocol on a `Client`; callable before or after `connect()`.
    pub fn attach(client: &Client, config: OpenProtocolConfig) -> Arc<Self> {
        let (events, _) = broadcast::channel(64);
        let weak_client = client.weak_handle();
        let handle = Arc::new(Self {
            client: weak_client.clone(),
            state: Mutex::new(ServiceState {
                epoch: 0,
                engine: OpenProtocolEngine::new(config, Instant::now()),
                last_synced_peers: Vec::new(),
            }),
            events,
        });

        Self::register_handlers(client, &weak_client, &handle);

        if client.status() == ClientStatus::Connected {
            let clid = client.client_id();
            let channel_id = client.channel_id();
            if clid > 0 {
                handle.handle_connected(clid, channel_id);
            }
        }

        handle
    }

    pub fn effective_identity(&self) -> PeerIdentity {
        self.state.lock().engine.effective_identity()
    }

    pub fn local_commands(&self) -> Option<BotCommandList> {
        self.state.lock().engine.local_commands().cloned()
    }

    pub fn set_commands(self: &Arc<Self>, commands: Option<BotCommandList>) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard
                .engine
                .set_commands_and_announce(commands, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn local_web_panel(&self) -> Option<WebPanelInfo> {
        self.state.lock().engine.local_web_panel().cloned()
    }

    pub fn set_web_panel(self: &Arc<Self>, web_panel: Option<WebPanelInfo>) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard
                .engine
                .set_web_panel_and_announce(web_panel, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn announce(self: &Arc<Self>) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard.engine.announce_now(Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn query_peer(self: &Arc<Self>, clid: i32, peer_uid: Option<&str>) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard
                .engine
                .request_query_peer(clid, peer_uid, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn fetch_commands(self: &Arc<Self>, clid: i32, peer_uid: &str) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard
                .engine
                .request_fetch_commands(clid, peer_uid, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn fetch_web_panel(self: &Arc<Self>, clid: i32, peer_uid: &str) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard
                .engine
                .request_fetch_web_panel(clid, peer_uid, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    pub fn peer_identity(&self, uid: &str) -> Option<PeerIdentity> {
        self.state.lock().engine.peer_identity(uid).cloned()
    }

    pub fn peer_commands(&self, uid: &str) -> Option<BotCommandList> {
        self.state.lock().engine.peer_commands(uid).cloned()
    }

    pub fn peer_web_panel(&self, uid: &str) -> Option<WebPanelInfo> {
        self.state.lock().engine.peer_web_panel(uid).cloned()
    }

    pub fn all_peer_identities(&self) -> HashMap<String, PeerIdentity> {
        self.state.lock().engine.peer_identities().clone()
    }

    pub fn all_peer_commands(&self) -> HashMap<String, BotCommandList> {
        self.state.lock().engine.peer_commands_map().clone()
    }

    pub fn all_peer_web_panels(&self) -> HashMap<String, WebPanelInfo> {
        self.state.lock().engine.peer_web_panels_map().clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<OpenProtocolEvent> {
        self.events.subscribe()
    }

    fn register_handlers(client: &Client, weak_client: &ClientWeak, handle: &Arc<Self>) {
        let weak_handle = Arc::downgrade(handle);
        let client_ref = weak_client.clone();
        let _ = client.on(
            EventName::Connected,
            Arc::new(move |_| {
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                let Some(client) = client_ref.upgrade() else {
                    return;
                };
                if client.status() != ClientStatus::Connected {
                    return;
                }
                let clid = client.client_id();
                if clid > 0 {
                    handle.handle_connected(clid, client.channel_id());
                }
            }),
        );

        let sync_view = |client_ref: ClientWeak, weak_handle: std::sync::Weak<Self>| {
            Arc::new(move |event: Event| {
                if !matches!(event, Event::ViewReady(_) | Event::ViewChanged(_)) {
                    return;
                }
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                let Some(client) = client_ref.upgrade() else {
                    return;
                };
                let view = client.view();
                if view.status() != ViewStatus::Live {
                    return;
                }
                let clid = client.client_id();
                if clid <= 0 {
                    return;
                }
                let clients = view.clients();
                let channel_id = clients
                    .iter()
                    .find(|c| c.id == clid)
                    .map(|c| c.channel_id)
                    .unwrap_or_else(|| client.channel_id());
                let projected: Vec<(i32, String, u64)> = clients
                    .into_iter()
                    .map(|c| (c.id, c.uid.unwrap_or_default(), c.channel_id))
                    .collect();
                handle.handle_view_clients(clid, channel_id, projected);
            })
        };
        let _ = client.on(
            EventName::ViewReady,
            sync_view(weak_client.clone(), Arc::downgrade(handle)),
        );
        let _ = client.on(
            EventName::ViewChanged,
            sync_view(weak_client.clone(), Arc::downgrade(handle)),
        );

        let weak_handle = Arc::downgrade(handle);
        let _ = client.on(
            EventName::ClientEnter,
            Arc::new(move |event| {
                let Event::ClientEnter(ev) = event else {
                    return;
                };
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                handle.handle_peer_joined(ev.client.id, ev.client.uid.as_deref().unwrap_or(""));
            }),
        );

        let weak_handle = Arc::downgrade(handle);
        let _ = client.on(
            EventName::ClientLeave,
            Arc::new(move |event| {
                let Event::ClientLeave(ev) = event else {
                    return;
                };
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                handle
                    .state
                    .lock()
                    .engine
                    .on_peer_left_with_reason(ev.id, Some(ev.reason_id));
            }),
        );

        let weak_handle = Arc::downgrade(handle);
        let client_ref = weak_client.clone();
        let _ = client.on(
            EventName::ClientMoved,
            Arc::new(move |event| {
                let Event::ClientMoved(ev) = event else {
                    return;
                };
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                let Some(client) = client_ref.upgrade() else {
                    return;
                };
                let clid = client.client_id();
                if clid > 0 && ev.id == clid {
                    handle.handle_self_moved(clid, ev.target_channel_id);
                }
            }),
        );

        let plugin_handle = Arc::clone(handle);
        let client_ref = weak_client.clone();
        let _ = client.on(
            EventName::PluginCommand,
            Arc::new(move |event| {
                let Event::PluginCommand(ev) = event else {
                    return;
                };
                let handle = &plugin_handle;
                let client = client_ref.upgrade();
                let resolved_uid = if ev.invoker_uid.is_empty() {
                    client.as_ref().and_then(|c| {
                        c.view()
                            .client(ev.invoker_id)
                            .and_then(|peer| peer.uid)
                            .filter(|uid| !uid.is_empty())
                    })
                } else {
                    None
                };
                let live_clid = client.as_ref().map(|c| c.client_id()).filter(|&id| id > 0);
                let (epoch, effects) = {
                    let mut guard = handle.state.lock();
                    if guard.engine.self_client_id().is_none() && live_clid.is_some() {
                        guard.engine.set_self_client_id(live_clid);
                    }
                    let epoch = guard.epoch;
                    let effects = guard.engine.on_plugin_command(
                        &ev,
                        resolved_uid.as_deref(),
                        Instant::now(),
                    );
                    (epoch, effects)
                };
                handle.dispatch_effects(epoch, effects);
            }),
        );

        let weak_handle = Arc::downgrade(handle);
        let client_ref = weak_client.clone();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                if client_ref
                    .upgrade()
                    .is_some_and(|c| c.status() != ClientStatus::Disconnected)
                {
                    return;
                }
                let mut guard = handle.state.lock();
                guard.epoch = guard.epoch.wrapping_add(1);
                guard.last_synced_peers.clear();
                guard.engine.reset(Instant::now());
            }),
        );
    }

    fn handle_connected(self: &Arc<Self>, clid: i32, channel_id: u64) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard.engine.on_connected(clid, channel_id, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    fn handle_view_clients(
        self: &Arc<Self>,
        clid: i32,
        channel_id: u64,
        projected: Vec<(i32, String, u64)>,
    ) {
        let (epoch, ready_effects, probe_effects) = {
            let mut guard = self.state.lock();
            let now = Instant::now();
            let epoch = guard.epoch;
            let ready_effects = if guard.engine.self_client_id().is_none() {
                guard.engine.on_connected(clid, channel_id, now)
            } else if channel_id != 0 && guard.engine.self_channel_id() == 0 {
                guard.engine.on_self_moved(channel_id, now)
            } else {
                EngineEffects::default()
            };
            let probe_effects = if guard.last_synced_peers == projected {
                EngineEffects::default()
            } else {
                let peers: Vec<(i32, &str, u64)> = projected
                    .iter()
                    .map(|(id, uid, cid)| (*id, uid.as_str(), *cid))
                    .collect();
                let effects = guard.engine.sync_directory_peers(&peers, now);
                guard.last_synced_peers = projected;
                effects
            };
            (epoch, ready_effects, probe_effects)
        };
        self.dispatch_effects(epoch, ready_effects);
        self.dispatch_effects(epoch, probe_effects);
    }

    fn handle_peer_joined(self: &Arc<Self>, clid: i32, uid: &str) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            let epoch = guard.epoch;
            let effects = guard.engine.on_peer_joined(clid, uid, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    fn handle_self_moved(self: &Arc<Self>, clid: i32, channel_id: u64) {
        let (epoch, effects) = {
            let mut guard = self.state.lock();
            if guard.engine.self_client_id().is_none() {
                guard.engine.set_self_client_id(Some(clid));
            }
            let epoch = guard.epoch;
            let effects = guard.engine.on_self_moved(channel_id, Instant::now());
            (epoch, effects)
        };
        self.dispatch_effects(epoch, effects);
    }

    fn handle_timer(self: &Arc<Self>, epoch: u64, token: TimerToken) {
        let effects = {
            let mut guard = self.state.lock();
            if guard.epoch != epoch {
                return;
            }
            guard.engine.on_timer(token, Instant::now())
        };
        self.dispatch_effects(epoch, effects);
    }

    fn handle_send_outcome(
        self: &Arc<Self>,
        epoch: u64,
        receipt: SendReceipt,
        outcome: SendOutcome,
    ) {
        let effects = {
            let mut guard = self.state.lock();
            if guard.epoch != epoch {
                return;
            }
            guard.engine.on_send_outcome(receipt, outcome)
        };
        self.dispatch_effects(epoch, effects);
    }

    fn dispatch_effects(self: &Arc<Self>, epoch: u64, effects: EngineEffects) {
        for event in effects.events {
            let _ = self.events.send(event);
        }

        let expected_client_epoch = self.client.upgrade().map(|c| c.connection_epoch());
        for cmd in effects.outbound {
            let weak_client = self.client.clone();
            let weak_handle = Arc::downgrade(self);
            tokio::spawn(async move {
                let Some(client) = weak_client.upgrade() else {
                    return;
                };
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                let Some(client_epoch) = expected_client_epoch else {
                    return;
                };
                if handle.state.lock().epoch != epoch || client.connection_epoch() != client_epoch {
                    return;
                }
                let result = client
                    .send_plugin_command_for_epoch(cmd.plugin, &cmd.data, cmd.target, client_epoch)
                    .await;
                let Some(handle) = weak_handle.upgrade() else {
                    return;
                };
                if handle.state.lock().epoch != epoch {
                    return;
                }
                let outcome = SendOutcome::from_result(&result);
                if let Err(err) = result {
                    let _ = handle.events.send(OpenProtocolEvent::SendFailed {
                        plugin: cmd.plugin,
                        target: cmd.target,
                        error: err.to_string(),
                    });
                }
                handle.handle_send_outcome(epoch, cmd.receipt, outcome);
            });
        }

        for timer in effects.timers {
            let weak_handle = Arc::downgrade(self);
            tokio::spawn(async move {
                tokio::time::sleep(timer.delay).await;
                if let Some(handle) = weak_handle.upgrade() {
                    handle.handle_timer(epoch, timer.token);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::*;
    use crate::core::types::ClientOptions;
    use crate::open_protocol::types::{BotCommand, COMMANDS_PLUGIN, ClientKind, IDENTITY_PLUGIN};

    #[tokio::test]
    async fn handle_attaches_before_connect_and_answers_list_req() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "TestBot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");

        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "ExampleBot", "0.1.0"))
                .with_commands(
                    BotCommandList::new(vec![BotCommand::new("ping", "Ping bot")]).with_prefix("!"),
                );

        let handle = OpenProtocolHandle::attach(&client, config);
        assert!(
            handle
                .effective_identity()
                .has_capability(super::super::types::CAP_CHAT_SLASH_COMMANDS)
        );

        client.inject_open_protocol_test_line(
            7,
            r#"notifyplugincmd name=tsclient:commands data={"v":1,"action":"list_req"} invokerid=42 invokername=Alice invokeruid=alice-uid"#,
        );

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if !sent_cmds.lock().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("list_ack command sent");

        let lines = sent_cmds.lock().clone();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains(&format!("name={COMMANDS_PLUGIN}")));
        assert!(lines[0].contains("targetmode=2 target=42"));
        assert!(lines[0].contains("ping"));
    }

    #[tokio::test]
    async fn handle_caches_peer_identity_and_emits_broadcast_event() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "FlSpeak".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");

        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(sent_cmds);

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"));
        let handle = OpenProtocolHandle::attach(&client, config);
        let mut rx = handle.subscribe();

        client.inject_open_protocol_test_line(
            3,
            r#"notifyplugincmd name=tsclient:identity data={"v":1,"action":"announce_ack","client_type":"bot","app_name":"Claw","app_version":"0.5.0","capabilities":["chat:slash_commands"]} invokerid=12 invokername=Claw invokeruid=bot-uid"#,
        );

        let evt = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("event timeout")
            .expect("event received");
        assert!(matches!(
            evt,
            OpenProtocolEvent::PeerIdentityUpdated {
                ref peer_uid,
                clid: 12,
                ..
            } if peer_uid == "bot-uid"
        ));
        assert_eq!(
            handle.peer_identity("bot-uid").map(|i| i.app_name),
            Some("Claw".to_string())
        );
        assert_eq!(IDENTITY_PLUGIN, "tsclient:identity");

        let weak = Arc::downgrade(&handle);
        drop(handle);
        assert!(weak.upgrade().is_some());
        drop(client);
        for _ in 0..10 {
            if weak.upgrade().is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn handle_resets_across_multiple_disconnects_and_drops_stale_outbound_commands() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "FlSpeak".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"));
        let handle = OpenProtocolHandle::attach(&client, config);
        let mut rx = handle.subscribe();

        // Two full connect -> cache peer -> disconnect cycles: second disconnect must still reset!
        for _ in 0..2 {
            client.inject_open_protocol_test_line(
                7,
                r#"notifyplugincmd name=tsclient:identity data={"v":1,"action":"announce_ack","client_type":"bot","app_name":"Claw","app_version":"0.5.0"} invokerid=12 invokername=Claw invokeruid=bot-uid"#,
            );
            let evt = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("identity event timeout")
                .expect("event channel open");
            assert!(matches!(evt, OpenProtocolEvent::PeerIdentityUpdated { .. }));
            assert!(handle.peer_identity("bot-uid").is_some());

            client.enter_connecting_for_test();
            client.mark_connected();
            tokio::time::sleep(Duration::from_millis(20)).await;
            client.disconnect().await.unwrap();
            assert!(handle.peer_identity("bot-uid").is_none());
        }

        // Stale outbound command queued before a disconnect/epoch change must not be sent.
        sent_cmds.lock().clear();
        let stale_epoch = handle.state.lock().epoch;
        handle.query_peer(42, Some("stale-peer"));
        // Immediately invalidate epoch before the spawned outbound task sends.
        handle.state.lock().epoch += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(sent_cmds.lock().is_empty());

        // Silence unused variable warning while ensuring stale_epoch actually advanced.
        assert_ne!(handle.state.lock().epoch, stale_epoch);
    }

    #[tokio::test]
    async fn set_commands_reannounces_when_connected() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "ExampleBot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "ExampleBot", "0.1.0"));
        let handle = OpenProtocolHandle::attach(&client, config);
        handle.handle_connected(7, 5);

        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial announce");
        sent_cmds.lock().clear();

        handle.set_commands(Some(BotCommandList::new(vec![BotCommand::new(
            "ping", "Ping bot",
        )])));
        // Wait past debounce or flush if immediate; set_commands schedules trailing or sends immediately.
        tokio::time::timeout(Duration::from_secs(3), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("capability update announce");
        assert!(sent_cmds.lock()[0].contains("chat:slash_commands"));
    }

    #[tokio::test]
    async fn view_changed_peer_scan_is_idempotent_on_unrelated_updates_and_plugincmd_is_unfiltered()
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "FlSpeak".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"));
        let handle = OpenProtocolHandle::attach(&client, config);
        let mut rx = handle.subscribe();

        // 1. Welcome stream finished: discover the co-located client clid=20 and announce once.
        client.inject_open_protocol_test_line(
            7,
            "initserver aclid=7\n\
             notifycliententerview cfid=0 ctid=1 reasonid=0 clid=7 client_unique_identifier=self-uid client_nickname=FlSpeak\n\
             notifycliententerview cfid=0 ctid=1 reasonid=0 clid=20 client_unique_identifier=peer20-uid client_nickname=Peer20\n\
             channellistfinished",
        );

        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial peer sync announce");
        tokio::time::sleep(Duration::from_millis(30)).await;
        let initial_count = sent_cmds.lock().len();
        assert!(initial_count >= 1);

        // 2. An unrelated property update fires ViewChanged, but the co-located set is unchanged, so the probe stays idempotent.
        sent_cmds.lock().clear();
        client.inject_open_protocol_test_line(
            7,
            "notifyclientupdated clid=20 client_away=1 client_nickname=Peer20Away",
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(
            sent_cmds.lock().is_empty(),
            "unrelated property refresh must not re-probe peers"
        );

        // 3. Sender clid=88 is not in the ViewStore roster, yet the plugincmd is still received and processed without filtering.
        assert!(client.view().client(88).is_none());
        client.inject_open_protocol_test_line(
            7,
            r#"notifyplugincmd name=tsclient:identity data={"v":1,"action":"announce_ack","client_type":"bot","app_name":"HiddenBot","app_version":"1.0.0"} invokerid=88 invokername=HiddenBot invokeruid=hidden-uid"#,
        );
        let evt = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("unfiltered plugincmd event timeout")
            .expect("event received");
        assert!(matches!(
            evt,
            OpenProtocolEvent::PeerIdentityUpdated {
                ref peer_uid,
                clid: 88,
                ..
            } if peer_uid == "hidden-uid"
        ));
    }

    #[tokio::test]
    async fn handle_answers_panel_get_req_and_fetches_and_caches_peer_panel() {
        use super::super::types::{CAP_UI_WEB_PANEL, PANEL_PLUGIN};

        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "PanelBot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "PanelBot", "0.1.0"))
                .with_web_panel(
                    WebPanelInfo::new("https://panel.example.com/bot").with_title("Bot Dashboard"),
                );

        let handle = OpenProtocolHandle::attach(&client, config);
        assert!(handle.effective_identity().has_capability(CAP_UI_WEB_PANEL));
        assert_eq!(
            handle.local_web_panel(),
            Some(WebPanelInfo {
                url: "https://panel.example.com/bot".to_string(),
                title: Some("Bot Dashboard".to_string()),
            })
        );
        let mut rx = handle.subscribe();

        // 1. Inbound get_req automatically sends unicast get_ack back to invoker.
        client.inject_open_protocol_test_line(
            7,
            r#"notifyplugincmd name=tsclient:panel data={"v":1,"action":"get_req"} invokerid=42 invokername=Alice invokeruid=alice-uid"#,
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("get_ack command sent");

        let lines = sent_cmds.lock().clone();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains(&format!("name={PANEL_PLUGIN}")));
        assert!(lines[0].contains("targetmode=2 target=42"));
        assert!(lines[0].contains("get_ack"));
        assert!(lines[0].contains("panel.example.com"));
        assert!(lines[0].contains("Bot"));

        // 2. fetch_web_panel sends unicast get_req, and inbound get_ack updates cache + emits event.
        sent_cmds.lock().clear();
        handle.fetch_web_panel(55, "remote-bot-uid");
        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("get_req command sent");

        let req_lines = sent_cmds.lock().clone();
        assert_eq!(req_lines.len(), 1);
        assert!(req_lines[0].contains(&format!("name={PANEL_PLUGIN}")));
        assert!(req_lines[0].contains("targetmode=2 target=55"));
        assert!(req_lines[0].contains("get_req"));

        let ack_data = crate::core::command::escape(
            r#"{"v":1,"action":"get_ack","url":"https://remote.example.com/ui","title":"Remote Panel"}"#,
        );
        client.inject_open_protocol_test_line(
            7,
            &format!(
                "notifyplugincmd name=tsclient:panel data={} invokerid=55 invokername=RemoteBot invokeruid=remote-bot-uid",
                ack_data.0
            ),
        );
        let evt = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("panel event timeout")
            .expect("panel event received");
        assert_eq!(
            evt,
            OpenProtocolEvent::PeerWebPanelUpdated {
                peer_uid: "remote-bot-uid".to_string(),
                clid: 55,
                panel: WebPanelInfo {
                    url: "https://remote.example.com/ui".to_string(),
                    title: Some("Remote Panel".to_string()),
                },
            }
        );
        assert_eq!(
            handle.peer_web_panel("remote-bot-uid"),
            Some(WebPanelInfo {
                url: "https://remote.example.com/ui".to_string(),
                title: Some("Remote Panel".to_string()),
            })
        );
        assert_eq!(handle.all_peer_web_panels().len(), 1);

        // 3. Disconnect clears cached panels.
        client.enter_connecting_for_test();
        client.mark_connected();
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.disconnect().await.unwrap();
        assert!(handle.peer_web_panel("remote-bot-uid").is_none());
        assert!(handle.all_peer_web_panels().is_empty());
    }

    #[tokio::test]
    async fn set_web_panel_reannounces_on_capability_change_only() {
        use super::super::types::CAP_UI_WEB_PANEL;

        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "PanelBot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent_cmds = Arc::new(Mutex::new(Vec::<String>::new()));
        client.install_open_protocol_test_transport(Arc::clone(&sent_cmds));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::Bot, "PanelBot", "0.1.0"));
        let handle = OpenProtocolHandle::attach(&client, config);
        handle.handle_connected(7, 5);

        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial announce");
        assert!(!sent_cmds.lock()[0].contains(CAP_UI_WEB_PANEL));
        sent_cmds.lock().clear();

        // Adding a valid panel changes capabilities -> broadcasts announce with ui:web_panel.
        handle.set_web_panel(Some(
            WebPanelInfo::new("https://panel.example.com/v1").with_title("V1"),
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("panel capability announce");
        assert!(sent_cmds.lock()[0].contains(CAP_UI_WEB_PANEL));
        assert!(handle.effective_identity().has_capability(CAP_UI_WEB_PANEL));

        // Changing to another valid panel keeps capability identical -> no extra announce
        // even past the announce debounce window, and subsequent get_req serves the updated panel.
        sent_cmds.lock().clear();
        handle.set_web_panel(Some(
            WebPanelInfo::new("https://panel.example.com/v2").with_title("V2"),
        ));
        tokio::time::sleep(
            super::super::types::SELF_ANNOUNCE_DEBOUNCE + Duration::from_millis(200),
        )
        .await;
        assert!(
            sent_cmds.lock().is_empty(),
            "switching between two valid panels must not trigger an immediate or trailing announce"
        );
        assert_eq!(
            handle.local_web_panel().map(|p| p.url),
            Some("https://panel.example.com/v2".to_string())
        );

        client.inject_open_protocol_test_line(
            7,
            r#"notifyplugincmd name=tsclient:panel data={"v":1,"action":"get_req"} invokerid=42 invokername=Alice invokeruid=alice-uid"#,
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while sent_cmds.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("updated v2 get_ack sent");
        let lines = sent_cmds.lock().clone();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("v2"));
        assert!(lines[0].contains("V2"));
    }

    #[tokio::test]
    async fn fetch_web_panel_524_flood_halts_probing_and_rolls_back_inflight() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::core::command::{CommandLine, LineOptions};
        use crate::core::errors::{Error, ServerError};
        use crate::core::types::{LineMiddleware, LineSender};

        struct FailFirstWith524 {
            attempts: Arc<AtomicUsize>,
            seen: Arc<Mutex<Vec<String>>>,
        }

        impl LineMiddleware for FailFirstWith524 {
            fn wrap(&self, _next: LineSender) -> LineSender {
                let attempts = Arc::clone(&self.attempts);
                let seen = Arc::clone(&self.seen);
                Arc::new(move |line: CommandLine, _opts: LineOptions| {
                    seen.lock().push(line.text);
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        Box::pin(async {
                            Err(Error::from(ServerError::new(524, "client is flooding")))
                        })
                    } else {
                        Box::pin(async { Ok(Vec::new()) })
                    }
                })
            }
        }

        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "FlSpeak".to_string(),
            ClientOptions {
                line_middleware: vec![Box::new(FailFirstWith524 {
                    attempts: Arc::clone(&attempts),
                    seen: Arc::clone(&seen),
                })],
                ..Default::default()
            },
        )
        .expect("valid client options");
        client.install_open_protocol_test_transport(Arc::new(Mutex::new(Vec::new())));

        let config =
            OpenProtocolConfig::new(PeerIdentity::new(ClientKind::FlSpeak, "FlSpeak", "0.1.14"))
                .with_announce_on_join(false)
                .with_auto_discover_peers(true);
        let handle = OpenProtocolHandle::attach(&client, config);
        let mut rx = handle.subscribe();
        handle.handle_connected(3, 1);

        handle.fetch_web_panel(55, "bot-uid");

        let mut saw_send_failed = false;
        let mut saw_flood_halt = false;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !(saw_send_failed && saw_flood_halt) {
                match rx.recv().await.expect("event channel open") {
                    OpenProtocolEvent::SendFailed { plugin, .. }
                        if plugin == super::super::types::PANEL_PLUGIN =>
                    {
                        saw_send_failed = true;
                    }
                    OpenProtocolEvent::ProbeHaltedByFlood => {
                        saw_flood_halt = true;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("received SendFailed and ProbeHaltedByFlood");

        // In-flight entry was rolled back on 524, so retrying immediately sends a second get_req.
        handle.fetch_web_panel(55, "bot-uid");
        tokio::time::timeout(Duration::from_secs(1), async {
            while attempts.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("retried get_req sent after rollback");
        assert_eq!(seen.lock().len(), 2);
    }
}
