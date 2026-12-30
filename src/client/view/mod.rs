//! Server channel tree and online-client roster view, aligned with `teamspeak-js/src/client/view.ts`.

pub(crate) mod parse;

pub use parse::*;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::RwLock;
use tokio::sync::oneshot;

use crate::core::errors::Error;
use crate::core::types::{
    AbortSignal, ChannelChanges, ChannelGroup, ChannelInfo, ClientChanges, ClientInfo, Logger,
    ServerGroup, ViewStatus,
};

/// Live counters excluded from [`ViewServer::raw`] when merging `servergetvariables` / `notifyserverupdated`.
const VIEW_SERVER_COUNTERS: &[&str] = &[
    "virtualserver_clientsonline",
    "virtualserver_queryclientsonline",
    "virtualserver_channelsonline",
    "virtualserver_uptime",
    "virtualserver_client_connections",
    "virtualserver_query_client_connections",
    "virtualserver_month_bytes_downloaded",
    "virtualserver_month_bytes_uploaded",
    "virtualserver_total_bytes_downloaded",
    "virtualserver_total_bytes_uploaded",
    "virtualserver_total_packetloss_speech",
    "virtualserver_total_packetloss_keepalive",
    "virtualserver_total_packetloss_control",
    "virtualserver_total_packetloss_total",
    "virtualserver_total_ping",
];

/// Virtual server properties held by [`ServerView::server`] (mirrors JS `ViewServer`).
///
/// Populated from `initserver`, updated by `serverEdited` and `getServerVariables`,
/// retained when the view becomes [`ViewStatus::Stale`], and cleared on the next `connect()`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ViewServer {
    pub name: String,
    pub phonetic_name: String,
    pub icon_id: Option<u32>,
    pub banner_url: Option<String>,
    pub banner_image_url: Option<String>,
    pub banner_mode: Option<i64>,
    pub banner_interval_ms: Option<u64>,
    pub welcome_message: String,
    pub max_clients: Option<i64>,
    pub reserved_slots: Option<i64>,
    pub codec_encryption_mode: Option<i64>,
    pub host_message: String,
    pub host_message_mode: Option<i64>,
    pub host_button_tooltip: String,
    pub host_button_url: Option<String>,
    pub host_button_image_url: Option<String>,
    pub default_server_group: Option<u64>,
    pub default_channel_group: Option<u64>,
    pub default_channel_admin_group: Option<u64>,
    pub raw: HashMap<String, String>,
}

/// Matches JS `Number.MIN_SAFE_INTEGER` (`-(2^53 - 1)`).
const MIN_SAFE_INTEGER: i64 = -9_007_199_254_740_991;
/// Matches JS `Number.MAX_SAFE_INTEGER` (`2^53 - 1`).
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

fn parse_int_field(raw: &HashMap<String, String>, key: &str) -> Option<i64> {
    let value = raw.get(key)?;
    if value.is_empty() {
        return None;
    }
    let bytes = value.as_bytes();
    let digits = if bytes[0] == b'-' { &bytes[1..] } else { bytes };
    if digits.is_empty() || !digits.iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parsed = value.parse::<i64>().ok()?;
    (MIN_SAFE_INTEGER..=MAX_SAFE_INTEGER)
        .contains(&parsed)
        .then_some(parsed)
}

fn parse_seconds_ms(raw: &HashMap<String, String>, key: &str) -> Option<u64> {
    let seconds = parse_int_field(raw, key)?;
    u64::try_from(seconds).ok()?.checked_mul(1_000)
}

fn parse_optional_url(raw: &HashMap<String, String>, key: &str) -> Option<String> {
    let trimmed = raw.get(key)?.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn parse_group_id_field(raw: &HashMap<String, String>, key: &str) -> Option<u64> {
    let value = raw.get(key)?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parsed = value.parse::<u64>().ok()?;
    (parsed > 0).then_some(parsed)
}

pub(crate) fn build_view_server(raw: HashMap<String, String>) -> ViewServer {
    ViewServer {
        name: raw.get("virtualserver_name").cloned().unwrap_or_default(),
        phonetic_name: raw
            .get("virtualserver_name_phonetic")
            .cloned()
            .unwrap_or_default(),
        icon_id: crate::core::command::parse_icon_id(
            raw.get("virtualserver_icon_id").map(String::as_str),
        ),
        banner_url: parse_optional_url(&raw, "virtualserver_hostbanner_url"),
        banner_image_url: parse_optional_url(&raw, "virtualserver_hostbanner_gfx_url"),
        banner_mode: parse_int_field(&raw, "virtualserver_hostbanner_mode"),
        banner_interval_ms: parse_seconds_ms(&raw, "virtualserver_hostbanner_gfx_interval"),
        welcome_message: raw
            .get("virtualserver_welcomemessage")
            .cloned()
            .unwrap_or_default(),
        max_clients: parse_int_field(&raw, "virtualserver_maxclients"),
        reserved_slots: parse_int_field(&raw, "virtualserver_reserved_slots"),
        codec_encryption_mode: parse_int_field(&raw, "virtualserver_codec_encryption_mode"),
        host_message: raw
            .get("virtualserver_hostmessage")
            .cloned()
            .unwrap_or_default(),
        host_message_mode: parse_int_field(&raw, "virtualserver_hostmessage_mode"),
        host_button_tooltip: raw
            .get("virtualserver_hostbutton_tooltip")
            .cloned()
            .unwrap_or_default(),
        host_button_url: parse_optional_url(&raw, "virtualserver_hostbutton_url"),
        host_button_image_url: parse_optional_url(&raw, "virtualserver_hostbutton_gfx_url"),
        default_server_group: parse_group_id_field(&raw, "virtualserver_default_server_group"),
        default_channel_group: parse_group_id_field(&raw, "virtualserver_default_channel_group"),
        default_channel_admin_group: parse_group_id_field(
            &raw,
            "virtualserver_default_channel_admin_group",
        ),
        raw,
    }
}

/// Read-only view handle returned by [`crate::Client::view`] (mirrors JS `ServerView`).
#[derive(Clone)]
pub struct ServerView {
    store: Arc<RwLock<ViewStore>>,
}

struct ServerViewWaiterGuard {
    store: Arc<RwLock<ViewStore>>,
    id: u64,
}

impl Drop for ServerViewWaiterGuard {
    fn drop(&mut self) {
        self.store.write().remove_waiter(self.id);
    }
}

impl ServerView {
    pub(crate) fn new(store: Arc<RwLock<ViewStore>>) -> Self {
        Self { store }
    }

    pub fn status(&self) -> ViewStatus {
        self.store.read().status()
    }

    pub fn revision(&self) -> u64 {
        self.store.read().revision()
    }

    pub async fn when_ready(&self, signal: Option<&AbortSignal>) -> Result<(), Error> {
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }
        let (mut rx, _guard) = {
            let mut store = self.store.write();
            match store.status() {
                ViewStatus::Live => return Ok(()),
                ViewStatus::Stale => return Err(store.ended_error()),
                ViewStatus::Empty | ViewStatus::Loading => {
                    let (id, rx) = store.register_waiter();
                    let guard = ServerViewWaiterGuard {
                        store: Arc::clone(&self.store),
                        id,
                    };
                    (rx, guard)
                }
            }
        };
        match signal {
            Some(sig) => {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => Err(Error::Teamspeak(
                        sig.reason().unwrap_or_else(|| "aborted".to_string()),
                    )),
                    r = &mut rx => r.unwrap_or(Err(Error::not_connected())),
                }
            }
            None => rx.await.unwrap_or(Err(Error::not_connected())),
        }
    }

    pub fn channels(&self) -> Vec<ChannelInfo> {
        self.store.read().channels()
    }

    pub fn channel(&self, id: u64) -> Option<ChannelInfo> {
        self.store.read().channel(id)
    }

    pub fn children(&self, parent: u64) -> Vec<ChannelInfo> {
        self.store.read().children(parent)
    }

    pub fn path(&self, id: u64) -> Vec<ChannelInfo> {
        self.store.read().path(id)
    }

    pub fn clients(&self) -> Vec<ClientInfo> {
        self.store.read().clients()
    }

    pub fn client(&self, id: i32) -> Option<ClientInfo> {
        self.store.read().client(id)
    }

    pub fn clients_in(&self, channel_id: u64) -> Vec<ClientInfo> {
        self.store.read().clients_in(channel_id)
    }

    pub fn self_client(&self) -> Option<ClientInfo> {
        self.store.read().self_client()
    }

    pub fn server_groups(&self) -> Vec<ServerGroup> {
        self.store.read().server_groups()
    }

    pub fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.store.read().channel_groups()
    }

    pub fn groups_loaded(&self) -> bool {
        self.store.read().groups_loaded()
    }

    pub fn server(&self) -> ViewServer {
        self.store.read().server()
    }
}

/// View and roster state container: owns the channel tree, client roster, group definitions,
/// server properties, state machine, revision, and ready waiters.
#[derive(Default)]
pub(crate) struct ViewStore {
    logger: Option<Arc<dyn Logger>>,
    on_change: Option<Arc<dyn Fn() + Send + Sync>>,
    status: ViewStatus,
    revision: u64,
    announced: u64,
    self_clid: i32,
    channels: HashMap<u64, ChannelInfo>,
    children: HashMap<u64, Vec<u64>>,
    welcome_rows: Vec<ChannelInfo>,
    inconsistent: bool,
    clients: HashMap<i32, ClientInfo>,
    server_groups: Vec<ServerGroup>,
    channel_groups: Vec<ChannelGroup>,
    server_groups_seen: bool,
    channel_groups_seen: bool,
    server: ViewServer,
    ended_by: Option<Error>,
    waiters: Vec<(u64, oneshot::Sender<Result<(), Error>>)>,
    next_waiter_id: u64,
}

impl ViewStore {
    pub(crate) fn with_logger(logger: Arc<dyn Logger>) -> Self {
        Self {
            logger: Some(logger),
            ..Self::default()
        }
    }

    pub(crate) fn set_on_change(&mut self, on_change: Arc<dyn Fn() + Send + Sync>) {
        self.on_change = Some(on_change);
    }

    fn log_non_tree_channel_list(&self) {
        if let Some(logger) = &self.logger {
            logger.debug("the channel list is not a tree", &[]);
        } else {
            tracing::debug!("the channel list is not a tree");
        }
    }

    fn log_unplaceable_channel_event(&self, event: &str, channel_id: u64) {
        if let Some(logger) = &self.logger {
            let event_field = format!("event={event}");
            let channel_field = format!("channel={channel_id}");
            logger.debug(
                "a channel event could not be placed",
                &[&event_field, &channel_field],
            );
        } else {
            tracing::debug!(
                event,
                channel = channel_id,
                "a channel event could not be placed"
            );
        }
    }

    pub(crate) fn status(&self) -> ViewStatus {
        self.status
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn ended_error(&self) -> Error {
        self.ended_by.clone().unwrap_or(Error::not_connected())
    }

    pub(crate) fn set_self_id(&mut self, clid: i32) {
        self.self_clid = clid;
    }

    #[cfg(test)]
    pub(crate) fn inconsistent(&self) -> bool {
        self.inconsistent
    }

    #[cfg(test)]
    pub(crate) fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    pub(crate) fn register_waiter(&mut self) -> (u64, oneshot::Receiver<Result<(), Error>>) {
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        let (tx, rx) = oneshot::channel();
        self.waiters.push((id, tx));
        (id, rx)
    }

    pub(crate) fn remove_waiter(&mut self, id: u64) {
        self.waiters.retain(|(waiter_id, _)| *waiter_id != id);
    }

    fn bump(&mut self) {
        self.revision += 1;
        if !matches!(self.status, ViewStatus::Empty | ViewStatus::Loading)
            && let Some(ref on_change) = self.on_change
        {
            on_change();
        }
    }

    /// Change path #7: start a new connection, clear state left by the previous one, and enter `Loading`.
    pub(crate) fn reset(&mut self) {
        self.clients.clear();
        self.welcome_rows.clear();
        self.channels.clear();
        self.children.clear();
        self.server_groups.clear();
        self.channel_groups.clear();
        self.server_groups_seen = false;
        self.channel_groups_seen = false;
        self.server = ViewServer::default();
        self.inconsistent = false;
        self.self_clid = 0;
        self.ended_by = None;
        self.status = ViewStatus::Loading;
        self.bump();
    }

    /// Collect `channellist` rows during the welcome stream; the tree is not exposed until it finishes.
    pub(crate) fn collect_channel(&mut self, channel: ChannelInfo) {
        if self.status == ViewStatus::Loading {
            self.welcome_rows.push(channel);
        }
    }

    /// `channellistfinished` arrived: drop welcome-time static counts, build the channel tree, switch to `Live`, and wake waiters.
    pub(crate) fn finish(&mut self) -> Option<u64> {
        if self.status != ViewStatus::Loading {
            return None;
        }
        let mut rows = std::mem::take(&mut self.welcome_rows);
        for row in &mut rows {
            row.total_clients = None;
            row.total_family_clients = None;
        }
        self.build_channel_tree(rows);
        if self.inconsistent {
            self.log_non_tree_channel_list();
        }
        self.status = ViewStatus::Live;
        self.bump();
        self.announced = self.revision;
        for (_, tx) in self.waiters.drain(..) {
            let _ = tx.send(Ok(()));
        }
        Some(self.revision)
    }

    /// Report whether the view advanced; `Empty` and `Loading` stay silent so no `ViewChanged` precedes `ViewReady`.
    pub(crate) fn announce(&mut self) -> Option<u64> {
        if matches!(self.status, ViewStatus::Empty | ViewStatus::Loading) {
            return None;
        }
        if self.revision == self.announced {
            return None;
        }
        self.announced = self.revision;
        Some(self.revision)
    }

    /// Connection ended: switch to `Stale`, keep the last data, and wake every waiter with the disconnect reason.
    pub(crate) fn end(&mut self, error: Option<Error>) {
        if !matches!(self.status, ViewStatus::Loading | ViewStatus::Live) {
            return;
        }
        let cause = error.unwrap_or(Error::not_connected());
        self.status = ViewStatus::Stale;
        self.ended_by = Some(cause.clone());
        self.bump();
        for (_, tx) in self.waiters.drain(..) {
            let _ = tx.send(Err(cause.clone()));
        }
    }

    // ---- 7 roster write paths (all but reset live here) ----------------------------

    /// Change path #1: `notifycliententerview` inserts or replaces a client record.
    pub(crate) fn enter_client(&mut self, client: ClientInfo) {
        self.clients.insert(client.id, client);
        self.bump();
    }

    /// Change path #2: `notifyclientmoved` updates a known client's channel and returns the previous channel id (used to fill `from_channel_id` on TS3).
    pub(crate) fn move_client(&mut self, id: i32, channel_id: u64) -> Option<u64> {
        let existing = self.clients.get_mut(&id)?;
        let previous_channel_id = existing.channel_id;
        existing.channel_id = channel_id;
        self.bump();
        Some(previous_channel_id)
    }

    /// Change path #3: `notifyclientupdated` only updates known clients; an unknown client is not inserted and revision does not advance.
    pub(crate) fn update_client(&mut self, id: i32, changes: &ClientChanges) -> Option<ClientInfo> {
        let existing = self.clients.get(&id)?;
        let next = apply_client_changes(existing, changes);
        self.clients.insert(id, next.clone());
        self.bump();
        Some(next)
    }

    /// Change path #4: `notifyclientchannelgroupchanged` updates the channel group only when the target channel is the current channel.
    pub(crate) fn set_client_channel_group(
        &mut self,
        id: i32,
        channel_id: u64,
        channel_group_id: u64,
        inherited_channel_id: u64,
    ) {
        let Some(existing) = self.clients.get_mut(&id) else {
            return;
        };
        if existing.channel_id != channel_id {
            return;
        }
        existing.channel_group_id = Some(channel_group_id);
        existing.channel_group_inherited_channel_id = Some(inherited_channel_id);
        self.bump();
    }

    /// Change path #5: `notifyclientleftview` removes a client from the roster and returns the record before removal.
    pub(crate) fn leave_client(&mut self, id: i32) -> Option<ClientInfo> {
        let removed = self.clients.remove(&id)?;
        self.bump();
        Some(removed)
    }

    /// Change path #6: `notifychannelunsubscribed` removes every client in that channel except this client.
    pub(crate) fn drop_channel(&mut self, channel_id: u64) -> bool {
        let self_id = self.self_clid;
        let ids: Vec<i32> = self
            .clients
            .values()
            .filter(|c| c.channel_id == channel_id && c.id != self_id)
            .map(|c| c.id)
            .collect();
        if ids.is_empty() {
            return false;
        }
        for id in ids {
            if self.clients.remove(&id).is_some() {
                self.bump();
            }
        }
        true
    }

    // ---- Read-only view queries ---------------------------------------------------

    pub(crate) fn channels(&self) -> Vec<ChannelInfo> {
        ordered_channels_from_index(&self.channels, &self.children)
    }

    pub(crate) fn channel(&self, id: u64) -> Option<ChannelInfo> {
        self.channels.get(&id).cloned()
    }

    pub(crate) fn children(&self, parent_id: u64) -> Vec<ChannelInfo> {
        self.children
            .get(&parent_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.channels.get(id).cloned())
            .collect()
    }

    pub(crate) fn path(&self, id: u64) -> Vec<ChannelInfo> {
        let mut chain = Vec::new();
        let mut seen = HashSet::new();
        let mut current = id;
        while current != 0 && seen.insert(current) {
            let Some(channel) = self.channels.get(&current) else {
                break;
            };
            chain.push(channel.clone());
            current = channel.parent_id;
        }
        chain.reverse();
        chain
    }

    pub(crate) fn channel_before_deletion(&self, id: u64) -> Option<ChannelInfo> {
        (self.status == ViewStatus::Live)
            .then(|| self.channels.get(&id).cloned())
            .flatten()
    }

    pub(crate) fn clients(&self) -> Vec<ClientInfo> {
        let mut list: Vec<ClientInfo> = self.clients.values().cloned().collect();
        list.sort_by_key(|c| c.id);
        list
    }

    pub(crate) fn client(&self, id: i32) -> Option<ClientInfo> {
        self.clients.get(&id).cloned()
    }

    pub(crate) fn clients_in(&self, channel_id: u64) -> Vec<ClientInfo> {
        let mut list: Vec<ClientInfo> = self
            .clients
            .values()
            .filter(|c| c.channel_id == channel_id)
            .cloned()
            .collect();
        list.sort_by_key(|c| c.id);
        list
    }

    pub(crate) fn self_client(&self) -> Option<ClientInfo> {
        (self.self_clid != 0)
            .then(|| self.clients.get(&self.self_clid).cloned())
            .flatten()
    }

    // ---- Server and channel group caches (aligned with JS `serverGroups` / `channelGroups` / `groupsLoaded`) ----

    fn accepting(&self) -> bool {
        matches!(self.status, ViewStatus::Loading | ViewStatus::Live)
    }

    pub(crate) fn groups_loaded(&self) -> bool {
        self.server_groups_seen && self.channel_groups_seen
    }

    pub(crate) fn server_groups(&self) -> Vec<ServerGroup> {
        self.server_groups.clone()
    }

    pub(crate) fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.channel_groups.clone()
    }

    /// Replace the whole server group cache; skip `id == 0`, keep the first position of an id, and overwrite it with the last row.
    pub(crate) fn set_server_groups(&mut self, groups: Vec<ServerGroup>) {
        if !self.accepting() {
            return;
        }
        let was_loaded = self.groups_loaded();
        let mut next: Vec<ServerGroup> = Vec::with_capacity(groups.len());
        let mut next_index: HashMap<u64, usize> = HashMap::with_capacity(groups.len());
        for group in groups {
            if group.id == 0 {
                continue;
            }
            if let Some(&idx) = next_index.get(&group.id) {
                next[idx] = group;
            } else {
                let idx = next.len();
                next_index.insert(group.id, idx);
                next.push(group);
            }
        }
        self.server_groups_seen = true;
        let changed = self.server_groups != next;
        if changed {
            self.server_groups = next;
        }
        if changed || was_loaded != self.groups_loaded() {
            self.bump();
        }
    }

    /// Replace the whole channel group cache; same rules as [`Self::set_server_groups`].
    pub(crate) fn set_channel_groups(&mut self, groups: Vec<ChannelGroup>) {
        if !self.accepting() {
            return;
        }
        let was_loaded = self.groups_loaded();
        let mut next: Vec<ChannelGroup> = Vec::with_capacity(groups.len());
        let mut next_index: HashMap<u64, usize> = HashMap::with_capacity(groups.len());
        for group in groups {
            if group.id == 0 {
                continue;
            }
            if let Some(&idx) = next_index.get(&group.id) {
                next[idx] = group;
            } else {
                let idx = next.len();
                next_index.insert(group.id, idx);
                next.push(group);
            }
        }
        self.channel_groups_seen = true;
        let changed = self.channel_groups != next;
        if changed {
            self.channel_groups = next;
        }
        if changed || was_loaded != self.groups_loaded() {
            self.bump();
        }
    }

    pub(crate) fn server(&self) -> ViewServer {
        self.server.clone()
    }

    /// Seed server properties from `initserver` (retaining all `virtualserver_*` keys).
    pub(crate) fn seed_server(&mut self, params: &HashMap<String, String>) {
        self.merge_server_entries(params, true);
    }

    /// Apply announced `notifyserveredited` changes.
    pub(crate) fn patch_server(&mut self, changes: &HashMap<String, String>) {
        self.merge_server_entries(changes, true);
    }

    /// Merge `servergetvariables` / `notifyserverupdated` rows, excluding volatile live counters.
    pub(crate) fn merge_server(&mut self, params: &HashMap<String, String>) {
        self.merge_server_entries(params, false);
    }

    fn merge_server_entries(&mut self, params: &HashMap<String, String>, include_counters: bool) {
        if !self.accepting() {
            return;
        }
        let mut changed = false;
        let mut raw = self.server.raw.clone();
        for (key, value) in params {
            if !key.starts_with("virtualserver_") {
                continue;
            }
            if !include_counters && VIEW_SERVER_COUNTERS.contains(&key.as_str()) {
                continue;
            }
            if raw.get(key) != Some(value) {
                raw.insert(key.clone(), value.clone());
                changed = true;
            }
        }
        if changed {
            self.server = build_view_server(raw);
            self.bump();
        }
    }

    #[cfg(test)]
    #[allow(dead_code, reason = "helper for view unit tests")]
    pub(crate) fn mark_channel_inconsistent(&mut self) {
        if self.status == ViewStatus::Live {
            self.inconsistent = true;
            self.bump();
        }
    }

    pub(crate) fn apply_channel_created(
        &mut self,
        channel: ChannelInfo,
        after: Option<u64>,
    ) -> bool {
        if self.status != ViewStatus::Live {
            return false;
        }
        let channel_id = channel.id;
        let was_consistent = !self.inconsistent;
        let created = self.create_channel(channel, after);
        if was_consistent && self.inconsistent {
            self.log_unplaceable_channel_event("channelCreated", channel_id);
        }
        created
    }

    pub(crate) fn apply_channel_edited(
        &mut self,
        id: u64,
        changes: &ChannelChanges,
    ) -> Option<ChannelInfo> {
        if self.status != ViewStatus::Live {
            return None;
        }
        let was_consistent = !self.inconsistent;
        let edited = self.edit_channel(id, changes);
        if was_consistent && self.inconsistent {
            self.log_unplaceable_channel_event("channelEdited", id);
        }
        edited
    }

    pub(crate) fn apply_channel_moved(&mut self, id: u64, parent_id: u64, after: u64) -> bool {
        if self.status != ViewStatus::Live {
            return false;
        }
        let was_consistent = !self.inconsistent;
        let moved = self.move_channel(id, parent_id, after);
        if was_consistent && self.inconsistent {
            self.log_unplaceable_channel_event("channelMoved", id);
        }
        moved
    }

    pub(crate) fn apply_channel_deleted(&mut self, id: u64) -> Option<ChannelInfo> {
        if self.status != ViewStatus::Live {
            return None;
        }
        let was_consistent = !self.inconsistent;
        let previous = self.channel_before_deletion(id);
        self.remove_channel(id);
        if was_consistent && self.inconsistent {
            self.log_unplaceable_channel_event("channelDeleted", id);
        }
        previous
    }

    // ---- Channel tree maintenance (aligned with JS `ChannelTree`) ------------------

    fn build_channel_tree(&mut self, rows: Vec<ChannelInfo>) {
        self.channels.clear();
        self.children.clear();
        self.inconsistent = false;

        let mut arrival_ids: Vec<u64> = Vec::with_capacity(rows.len());
        for channel in rows {
            if channel.id == 0 {
                self.inconsistent = true;
                continue;
            }
            if self.channels.contains_key(&channel.id) {
                self.inconsistent = true;
            } else {
                arrival_ids.push(channel.id);
            }
            self.channels.insert(channel.id, channel);
        }

        let mut by_parent: HashMap<u64, Vec<u64>> = HashMap::new();
        for &id in &arrival_ids {
            let mut parent_id = self.channels[&id].parent_id;
            if parent_id != 0 && (parent_id == id || !self.channels.contains_key(&parent_id)) {
                self.inconsistent = true;
                parent_id = 0;
                if let Some(channel) = self.channels.get_mut(&id) {
                    channel.parent_id = 0;
                }
            }
            by_parent.entry(parent_id).or_default().push(id);
        }

        for (parent_id, siblings) in by_parent {
            let sorted = self.sort_siblings(&siblings);
            self.children.insert(parent_id, sorted);
        }

        let mut reachable = HashSet::new();
        self.mark_reachable(0, &mut reachable);
        for &id in &arrival_ids {
            if reachable.contains(&id) {
                continue;
            }
            self.inconsistent = true;
            let parent_id = self.channels[&id].parent_id;
            if let Some(siblings) = self.children.get_mut(&parent_id) {
                siblings.retain(|sibling| *sibling != id);
            }
            self.children.entry(0).or_default().push(id);
            if let Some(channel) = self.channels.get_mut(&id) {
                channel.parent_id = 0;
            }
            reachable.insert(id);
            self.mark_reachable(id, &mut reachable);
        }

        self.children.retain(|_, siblings| !siblings.is_empty());
        let parents: Vec<u64> = self.children.keys().copied().collect();
        for parent_id in parents {
            self.settle_channel_orders(parent_id);
        }
    }

    fn create_channel(&mut self, mut channel: ChannelInfo, after: Option<u64>) -> bool {
        let id = channel.id;
        if id == 0 {
            self.inconsistent = true;
            self.bump();
            return false;
        }
        if self.channels.contains_key(&id) {
            self.inconsistent = true;
            self.remove_channel_nodes(id);
        }
        let parent_id = self.parent_of(channel.parent_id);
        channel.parent_id = parent_id;
        self.channels.insert(id, channel);
        self.attach(parent_id, id, after);
        self.bump();
        true
    }

    fn edit_channel(&mut self, id: u64, changes: &ChannelChanges) -> Option<ChannelInfo> {
        let Some(current) = self.channels.get(&id) else {
            self.inconsistent = true;
            self.bump();
            return None;
        };
        let parent_id = current.parent_id;
        let current_order = current.order;
        let mut rest = changes.clone();
        rest.parent_id = None;
        rest.order = None;
        let mut next = apply_channel_changes(current, &rest);
        next.parent_id = parent_id;
        next.order = current_order;
        self.channels.insert(id, next);
        if let Some(after) = changes.order {
            self.detach(id);
            self.attach(parent_id, id, Some(after));
        }
        self.bump();
        self.channels.get(&id).cloned()
    }

    fn move_channel(&mut self, id: u64, parent_id: u64, after: u64) -> bool {
        let Some(current) = self.channels.get(&id) else {
            self.inconsistent = true;
            self.bump();
            return false;
        };
        let current_parent = current.parent_id;
        let current_order = current.order;
        let mut parent_id = self.parent_of(parent_id);
        if self.is_within(id, parent_id) {
            self.inconsistent = true;
            parent_id = current_parent;
        }
        self.detach(id);
        if let Some(channel) = self.channels.get_mut(&id) {
            channel.parent_id = parent_id;
        }
        self.attach(parent_id, id, Some(after));
        self.bump();
        let moved = &self.channels[&id];
        moved.parent_id != current_parent || moved.order != current_order
    }

    fn remove_channel(&mut self, id: u64) -> bool {
        let removed = self.remove_channel_nodes(id);
        self.bump();
        removed
    }

    fn remove_channel_nodes(&mut self, id: u64) -> bool {
        if !self.channels.contains_key(&id) {
            self.inconsistent = true;
            return false;
        }
        self.detach(id);
        let mut stack = vec![id];
        let mut removed = HashSet::new();
        while let Some(channel_id) = stack.pop() {
            if !removed.insert(channel_id) {
                continue;
            }
            if let Some(below) = self.children.remove(&channel_id) {
                self.inconsistent = true;
                stack.extend(below);
            }
            self.channels.remove(&channel_id);
        }
        true
    }

    fn parent_of(&mut self, parent_id: u64) -> u64 {
        if parent_id == 0 || self.channels.contains_key(&parent_id) {
            parent_id
        } else {
            self.inconsistent = true;
            0
        }
    }

    fn attach(&mut self, parent_id: u64, id: u64, after: Option<u64>) {
        let siblings = self.children.entry(parent_id).or_default();
        let at = match after {
            Some(0) => 0,
            Some(after) => match siblings.iter().position(|sibling| *sibling == after) {
                Some(index) => index + 1,
                None => {
                    self.inconsistent = true;
                    siblings.len()
                }
            },
            None => {
                self.inconsistent = true;
                siblings.len()
            }
        };
        siblings.insert(at, id);
        self.settle_channel_orders(parent_id);
    }

    fn detach(&mut self, id: u64) {
        let Some(parent_id) = self.channels.get(&id).map(|channel| channel.parent_id) else {
            return;
        };
        let empty = match self.children.get_mut(&parent_id) {
            Some(siblings) => {
                siblings.retain(|sibling| *sibling != id);
                siblings.is_empty()
            }
            None => return,
        };
        if empty {
            self.children.remove(&parent_id);
        } else {
            self.settle_channel_orders(parent_id);
        }
    }

    fn mark_reachable(&self, from: u64, reachable: &mut HashSet<u64>) {
        let mut stack = vec![from];
        while let Some(parent_id) = stack.pop() {
            for &id in self.children.get(&parent_id).into_iter().flatten() {
                if reachable.insert(id) {
                    stack.push(id);
                }
            }
        }
    }

    fn sort_siblings(&mut self, siblings: &[u64]) -> Vec<u64> {
        let ids: HashSet<u64> = siblings.iter().copied().collect();
        let mut after: HashMap<u64, Vec<u64>> = HashMap::new();
        for &id in siblings {
            let order = self.channels[&id].order;
            let named = order != 0 && ids.contains(&order);
            if order != 0 && !named {
                self.inconsistent = true;
            }
            after
                .entry(if named { order } else { 0 })
                .or_default()
                .push(id);
        }
        let mut out = Vec::with_capacity(siblings.len());
        let mut seen = HashSet::new();
        let follow = |start: u64, out: &mut Vec<u64>, seen: &mut HashSet<u64>| -> bool {
            let mut inconsistent = false;
            let mut stack: Vec<(u64, usize)> = Vec::new();
            let mut enter = |from: u64, stack: &mut Vec<(u64, usize)>| {
                if after.get(&from).is_some_and(|list| list.len() > 1) {
                    inconsistent = true;
                }
                stack.push((from, 0));
            };
            enter(start, &mut stack);
            while let Some((from, at)) = stack.last_mut() {
                let next = after.get(from).and_then(|list| list.get(*at)).copied();
                *at += 1;
                match next {
                    None => {
                        stack.pop();
                    }
                    Some(id) => {
                        if seen.insert(id) {
                            out.push(id);
                            enter(id, &mut stack);
                        }
                    }
                }
            }
            inconsistent
        };
        let mut inconsistent = follow(0, &mut out, &mut seen);
        for &id in siblings {
            if seen.contains(&id) {
                continue;
            }
            inconsistent = true;
            seen.insert(id);
            out.push(id);
            inconsistent |= follow(id, &mut out, &mut seen);
        }
        if inconsistent {
            self.inconsistent = true;
        }
        out
    }

    fn settle_channel_orders(&mut self, parent_id: u64) {
        let Some(children) = self.children.get(&parent_id).cloned() else {
            return;
        };
        let mut predecessor = 0;
        for channel_id in children {
            if let Some(channel) = self.channels.get_mut(&channel_id) {
                channel.order = predecessor;
                predecessor = channel_id;
            }
        }
    }

    fn is_within(&self, channel_id: u64, ancestor_id: u64) -> bool {
        let mut current = ancestor_id;
        for _ in 0..self.channels.len() {
            if current == channel_id {
                return true;
            }
            let Some(channel) = self.channels.get(&current) else {
                return false;
            };
            if channel.parent_id == 0 {
                return false;
            }
            current = channel.parent_id;
        }
        false
    }
}

/// Apply the 4 channel lifecycle notifications to a `ViewStore` in `Live` state.
#[cfg(test)]
pub(crate) fn apply_channel_notification(
    name: &str,
    params: &HashMap<String, String>,
    view: &mut ViewStore,
) -> bool {
    if view.status != ViewStatus::Live {
        return false;
    }
    let Some(id) = params
        .get("cid")
        .map(|value| crate::core::helpers::parse_u64(value))
    else {
        return false;
    };
    if id == 0 {
        return false;
    }

    match name {
        "notifychannelcreated" => {
            let changes = parse_channel_changes(params);
            let channel = build_created_channel(id, &changes);
            view.apply_channel_created(channel, changes.order)
        }
        "notifychanneledited" => {
            if params.get("reasonid").map(String::as_str) == Some("9")
                && !params.contains_key("invokerid")
            {
                return false;
            }
            let changes = parse_channel_changes(params);
            view.apply_channel_edited(id, &changes).is_some()
        }
        "notifychannelmoved" => {
            let parent_id = params
                .get("cpid")
                .map(|value| crate::core::helpers::parse_u64(value))
                .unwrap_or(0);
            let after = params
                .get("order")
                .map(|value| crate::core::helpers::parse_u64(value))
                .unwrap_or(0);
            view.apply_channel_moved(id, parent_id, after)
        }
        "notifychanneldeleted" => view.apply_channel_deleted(id).is_some(),
        _ => false,
    }
}

fn ordered_channels_from_index(
    channels: &HashMap<u64, ChannelInfo>,
    children: &HashMap<u64, Vec<u64>>,
) -> Vec<ChannelInfo> {
    let mut ordered = Vec::with_capacity(channels.len());
    let mut seen = HashSet::new();
    let mut stack: Vec<u64> = children
        .get(&0)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .rev()
        .collect();
    while let Some(channel_id) = stack.pop() {
        if !seen.insert(channel_id) {
            continue;
        }
        if let Some(channel) = channels.get(&channel_id) {
            ordered.push(channel.clone());
            if let Some(descendants) = children.get(&channel_id) {
                stack.extend(descendants.iter().rev().copied());
            }
        }
    }
    ordered
}

#[cfg(test)]
mod tests;
