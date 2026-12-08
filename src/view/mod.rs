//! Server channel tree and online-client roster view, aligned with `teamspeak-js/src/client/view.ts` and `core/api/parse.ts`

use std::collections::{HashMap, HashSet};

use tokio::sync::oneshot;

use crate::errors::Error;
use crate::helpers::parse_u64;
use crate::types::{
    ChannelChanges, ChannelGroup, ChannelInfo, ClientChanges, ClientInfo, Patch, ServerGroup,
    ViewStatus,
};

/// View and roster state container: owns the channel tree, client roster, group definitions, state machine, revision, and ready waiters.
#[derive(Default)]
pub(crate) struct ViewStore {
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
    server_group_index: HashMap<u64, usize>,
    channel_groups: Vec<ChannelGroup>,
    channel_group_index: HashMap<u64, usize>,
    server_groups_seen: bool,
    channel_groups_seen: bool,
    ended_by: Option<Error>,
    waiters: Vec<(u64, oneshot::Sender<Result<(), Error>>)>,
    next_waiter_id: u64,
}

impl ViewStore {
    pub(crate) fn status(&self) -> ViewStatus {
        self.status
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn ended_error(&self) -> Error {
        self.ended_by.clone().unwrap_or(Error::NotConnected)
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
    }

    /// Change path #7: start a new connection, clear state left by the previous one, and enter `Loading`.
    pub(crate) fn reset(&mut self) {
        self.clients.clear();
        self.welcome_rows.clear();
        self.channels.clear();
        self.children.clear();
        self.server_groups.clear();
        self.server_group_index.clear();
        self.channel_groups.clear();
        self.channel_group_index.clear();
        self.server_groups_seen = false;
        self.channel_groups_seen = false;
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
        let cause = error.unwrap_or(Error::NotConnected);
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

    pub(crate) fn server_group(&self, id: u64) -> Option<ServerGroup> {
        self.server_group_index
            .get(&id)
            .and_then(|&idx| self.server_groups.get(idx))
            .cloned()
    }

    pub(crate) fn channel_groups(&self) -> Vec<ChannelGroup> {
        self.channel_groups.clone()
    }

    pub(crate) fn channel_group(&self, id: u64) -> Option<ChannelGroup> {
        self.channel_group_index
            .get(&id)
            .and_then(|&idx| self.channel_groups.get(idx))
            .cloned()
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
            self.server_group_index = next_index;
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
            self.channel_group_index = next_index;
        }
        if changed || was_loaded != self.groups_loaded() {
            self.bump();
        }
    }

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
        self.create_channel(channel, after)
    }

    pub(crate) fn apply_channel_edited(
        &mut self,
        id: u64,
        changes: &ChannelChanges,
    ) -> Option<ChannelInfo> {
        if self.status != ViewStatus::Live {
            return None;
        }
        self.edit_channel(id, changes)
    }

    pub(crate) fn apply_channel_moved(&mut self, id: u64, parent_id: u64, after: u64) -> bool {
        if self.status != ViewStatus::Live {
            return false;
        }
        self.move_channel(id, parent_id, after)
    }

    pub(crate) fn apply_channel_deleted(&mut self, id: u64) -> Option<ChannelInfo> {
        if self.status != ViewStatus::Live {
            return None;
        }
        let previous = self.channel_before_deletion(id);
        self.remove_channel(id);
        previous
    }

    // ---- Channel tree maintenance (aligned with JS `ChannelTree`) ------------------

    fn build_channel_tree(&mut self, rows: Vec<ChannelInfo>) {
        self.channels.clear();
        self.children.clear();
        self.inconsistent = false;

        let mut arrival_ids: Vec<u64> = Vec::with_capacity(rows.len());
        for channel in rows {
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
        if self.channels.contains_key(&id) {
            self.inconsistent = true;
            self.remove_channel(id);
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
        if !self.channels.contains_key(&id) {
            self.inconsistent = true;
            self.bump();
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
        self.bump();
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

// ---- Channel rows, diff parsing, and group row parsing -------------------------

/// Parse one `channellist` row; returns `None` when `cid` is missing or 0.
pub fn parse_channel(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    let id = parse_u64(params.get("cid")?);
    if id == 0 {
        return None;
    }
    Some(parse_channel_info(id, params))
}

/// Parse one `channelinfo` row (`channelinfo` omits `cid`, so the caller passes it in).
pub fn parse_channel_info(id: u64, params: &HashMap<String, String>) -> ChannelInfo {
    let base = ChannelInfo {
        id,
        ..ChannelInfo::default()
    };
    let changes = parse_channel_changes(params);
    apply_channel_changes(&base, &changes)
}

const CREATED_CHANNEL_DEFAULTS: &[(&str, &str)] = &[
    ("channel_name", ""),
    ("channel_topic", ""),
    ("channel_codec", "4"),
    ("channel_codec_quality", "5"),
    ("channel_maxclients", "-1"),
    ("channel_maxfamilyclients", "-1"),
    ("channel_order", "0"),
    ("channel_flag_permanent", "0"),
    ("channel_flag_semi_permanent", "0"),
    ("channel_flag_default", "0"),
    ("channel_flag_password", "0"),
    ("channel_codec_latency_factor", "1"),
    ("channel_delete_delay", "0"),
    ("channel_flag_maxclients_unlimited", "1"),
    ("channel_flag_maxfamilyclients_unlimited", "1"),
    ("channel_flag_maxfamilyclients_inherited", "0"),
    ("channel_needed_talk_power", "0"),
    ("channel_forced_silence", "0"),
    ("channel_name_phonetic", ""),
    ("channel_icon_id", "0"),
    ("channel_banner_gfx_url", ""),
    ("channel_banner_mode", "0"),
];

pub(crate) fn build_created_channel(id: u64, changes: &ChannelChanges) -> ChannelInfo {
    let defaults: HashMap<String, String> = CREATED_CHANNEL_DEFAULTS
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    let base = parse_channel_info(id, &defaults);
    apply_channel_changes(&base, changes)
}

/// Parse only the channel attribute keys present in the row into [`ChannelChanges`]; clearable fields produce [`Patch::Clear`] for empty / 0 / negative values.
pub fn parse_channel_changes(params: &HashMap<String, String>) -> ChannelChanges {
    let mut c = ChannelChanges::default();

    if params.contains_key("pid") || params.contains_key("cpid") {
        let pid = params.get("pid").map(|v| parse_u64(v)).unwrap_or(0);
        let parent_id = if pid != 0 {
            pid
        } else {
            params.get("cpid").map(|v| parse_u64(v)).unwrap_or(0)
        };
        c.parent_id = Some(parent_id);
    }
    if let Some(v) = params.get("channel_order") {
        c.order = Some(parse_u64(v));
    }
    if let Some(v) = params.get("channel_name") {
        c.name = Some(v.clone());
    }
    if let Some(v) = params.get("channel_topic") {
        c.topic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_description") {
        c.description = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_flag_password") {
        c.password_protected = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_default") {
        c.is_default = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_permanent") {
        c.is_permanent = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_semi_permanent") {
        c.is_semi_permanent = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_codec") {
        c.codec = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_codec_quality") {
        c.codec_quality = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_maxclients") {
        c.max_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_maxfamilyclients") {
        c.max_family_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_flag_maxclients_unlimited") {
        c.is_max_clients_unlimited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_maxfamilyclients_unlimited") {
        c.is_max_family_clients_unlimited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_maxfamilyclients_inherited") {
        c.is_max_family_clients_inherited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("total_clients") {
        c.total_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("total_clients_family") {
        c.total_family_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_needed_subscribe_power") {
        c.needed_subscribe_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_needed_talk_power") {
        c.needed_talk_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_icon_id") {
        c.icon_id = match parse_nonzero_icon_id(v) {
            Some(id) => Patch::Set(id),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("channel_unique_identifier") {
        c.uid = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("channel_codec_latency_factor") {
        c.codec_latency_factor = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_codec_is_unencrypted") {
        c.is_unencrypted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_delete_delay") {
        c.delete_delay_ms = Patch::Set(parse_duration_secs_ms(v));
    }
    if let Some(v) = params.get("channel_name_phonetic") {
        c.name_phonetic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_forced_silence") {
        c.is_forced_silence = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_banner_gfx_url") {
        c.banner_url = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("channel_banner_mode") {
        c.banner_mode = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("seconds_empty") {
        c.empty_for_ms = match parse_empty_for_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("channel_storage_quota") {
        c.storage_quota = Patch::Set(parse_i64_num(v));
    }
    if let Some(v) = params.get("channel_filepath") {
        c.file_path = Patch::Set(v.clone());
    }

    c
}

/// Merge [`ChannelChanges`] into [`ChannelInfo`] without mutation and return a new record.
pub fn apply_channel_changes(entry: &ChannelInfo, changes: &ChannelChanges) -> ChannelInfo {
    let mut next = entry.clone();

    if let Some(v) = changes.parent_id {
        next.parent_id = v;
    }
    if let Some(v) = changes.order {
        next.order = v;
    }
    if let Some(v) = &changes.name {
        next.name = v.clone();
    }

    changes.topic.apply_to(&mut next.topic);
    changes.description.apply_to(&mut next.description);
    changes
        .password_protected
        .apply_to(&mut next.password_protected);
    changes.is_default.apply_to(&mut next.is_default);
    changes.is_permanent.apply_to(&mut next.is_permanent);
    changes
        .is_semi_permanent
        .apply_to(&mut next.is_semi_permanent);
    changes.codec.apply_to(&mut next.codec);
    changes.codec_quality.apply_to(&mut next.codec_quality);
    changes.max_clients.apply_to(&mut next.max_clients);
    changes
        .max_family_clients
        .apply_to(&mut next.max_family_clients);
    changes
        .is_max_clients_unlimited
        .apply_to(&mut next.is_max_clients_unlimited);
    changes
        .is_max_family_clients_unlimited
        .apply_to(&mut next.is_max_family_clients_unlimited);
    changes
        .is_max_family_clients_inherited
        .apply_to(&mut next.is_max_family_clients_inherited);
    changes.total_clients.apply_to(&mut next.total_clients);
    changes
        .total_family_clients
        .apply_to(&mut next.total_family_clients);
    changes
        .needed_subscribe_power
        .apply_to(&mut next.needed_subscribe_power);
    changes
        .needed_talk_power
        .apply_to(&mut next.needed_talk_power);
    changes.icon_id.apply_to(&mut next.icon_id);
    changes.uid.apply_to(&mut next.uid);
    changes
        .codec_latency_factor
        .apply_to(&mut next.codec_latency_factor);
    changes.is_unencrypted.apply_to(&mut next.is_unencrypted);
    changes.delete_delay_ms.apply_to(&mut next.delete_delay_ms);
    changes.name_phonetic.apply_to(&mut next.name_phonetic);
    changes
        .is_forced_silence
        .apply_to(&mut next.is_forced_silence);
    changes.banner_url.apply_to(&mut next.banner_url);
    changes.banner_mode.apply_to(&mut next.banner_mode);
    changes.empty_for_ms.apply_to(&mut next.empty_for_ms);
    changes.storage_quota.apply_to(&mut next.storage_quota);
    changes.file_path.apply_to(&mut next.file_path);

    next
}

/// Parse one `servergrouplist` / `notifyservergrouplist` row; returns `None` when `sgid` is missing or 0.
pub fn parse_server_group(params: &HashMap<String, String>) -> Option<ServerGroup> {
    let id = parse_u64(params.get("sgid")?);
    if id == 0 {
        return None;
    }
    Some(ServerGroup {
        id,
        name: params.get("name").cloned().unwrap_or_default(),
        group_type: params
            .get("type")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        icon_id: params.get("iconid").and_then(|v| parse_nonzero_icon_id(v)),
        save_db: params.get("savedb").map(|v| parse_flag(v)).unwrap_or(false),
        sort_id: params
            .get("sortid")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        name_mode: params
            .get("namemode")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        modify_power: params
            .get("n_modifyp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_add_power: params
            .get("n_member_addp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_remove_power: params
            .get("n_member_removep")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
    })
}

/// Parse one `channelgrouplist` / `notifychannelgrouplist` row; returns `None` when `cgid` is missing or 0.
pub fn parse_channel_group(params: &HashMap<String, String>) -> Option<ChannelGroup> {
    let id = parse_u64(params.get("cgid")?);
    if id == 0 {
        return None;
    }
    Some(ChannelGroup {
        id,
        name: params.get("name").cloned().unwrap_or_default(),
        group_type: params
            .get("type")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        icon_id: params.get("iconid").and_then(|v| parse_nonzero_icon_id(v)),
        save_db: params.get("savedb").map(|v| parse_flag(v)).unwrap_or(false),
        sort_id: params
            .get("sortid")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        name_mode: params
            .get("namemode")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        modify_power: params
            .get("n_modifyp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_add_power: params
            .get("n_member_addp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_remove_power: params
            .get("n_member_removep")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
    })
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
    let Some(id) = params.get("cid").map(|value| parse_u64(value)) else {
        return false;
    };
    if id == 0 {
        if matches!(
            name,
            "notifychannelcreated"
                | "notifychanneledited"
                | "notifychannelmoved"
                | "notifychanneldeleted"
        ) {
            view.mark_channel_inconsistent();
        }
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
                .map(|value| parse_u64(value))
                .unwrap_or(0);
            let after = params
                .get("order")
                .map(|value| parse_u64(value))
                .unwrap_or(0);
            view.apply_channel_moved(id, parent_id, after)
        }
        "notifychanneldeleted" => view.apply_channel_deleted(id).is_some(),
        _ => false,
    }
}

// ---- Client rows, diff parsing, and merging (aligned with JS `parseClient` / `parseClientChanges` / `applyClientChanges`) ----

/// Parse a full [`ClientInfo`] from a `clientlist` or `notifycliententerview` row; returns `None` when `clid` is missing or 0.
pub fn parse_client(params: &HashMap<String, String>) -> Option<ClientInfo> {
    let id = parse_client_id(params)?;
    let base = ClientInfo {
        id,
        ..ClientInfo::default()
    };
    let changes = parse_client_changes(params);
    Some(apply_client_changes(&base, &changes))
}

/// Parse only the client attribute keys present in the row into [`ClientChanges`]; clearable fields produce [`Patch::Clear`] for empty / 0 values.
pub fn parse_client_changes(params: &HashMap<String, String>) -> ClientChanges {
    let mut c = ClientChanges::default();

    if let Some(v) = params.get("client_nickname") {
        c.nickname = Some(v.clone());
    }
    if let Some(v) = params.get("client_type") {
        c.r#type = Some(parse_i32_num(v));
    }
    if let Some(v) = params.get("cid").or_else(|| params.get("ctid")) {
        c.channel_id = Some(parse_u64(v));
    }
    if let Some(v) = params.get("client_database_id") {
        c.database_id = Some(parse_u64(v));
    }

    if let Some(v) = params.get("client_unique_identifier") {
        c.uid = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_servergroups") {
        c.server_groups = Patch::Set(parse_server_groups(v));
    }
    if let Some(v) = params.get("client_away") {
        c.away = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_away_message") {
        c.away_message = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_is_recording") {
        c.is_recording = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_talker") {
        c.is_talker = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_channel_group_id") {
        c.channel_group_id = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_channel_group_inherited_channel_id") {
        c.channel_group_inherited_channel_id = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_created") {
        c.created_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_lastconnected") {
        c.last_connected_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_idle_time") {
        c.idle_time_ms = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_input_muted") {
        c.input_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_output_muted") {
        c.output_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_outputonly_muted") {
        c.output_only_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_input_hardware") {
        c.input_hardware = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_output_hardware") {
        c.output_hardware = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_channel_commander") {
        c.channel_commander = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_priority_speaker") {
        c.is_priority_speaker = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_talk_power") {
        c.talk_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_talk_request") {
        c.is_requesting_talk = Patch::Set(parse_flag(v));
        c.talk_requested_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_talk_request_msg") {
        c.talk_request_message = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_description") {
        c.description = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_meta_data") {
        c.meta_data = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_flag_avatar") {
        c.avatar_hash = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("client_icon_id") {
        c.icon_id = match parse_nonzero_icon_id(v) {
            Some(id) => Patch::Set(id),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_nickname_phonetic") {
        c.nickname_phonetic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_unread_messages") {
        c.unread_messages = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_needed_serverquery_view_power") {
        c.needed_serverquery_view_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_country") {
        c.country = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_version") {
        c.version = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_platform") {
        c.platform = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("connection_client_ip") {
        c.ip = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_badges") {
        c.badges = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_signed_badges") {
        c.signed_badges = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_myteamspeak_id") {
        c.myteamspeak_id = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_myteamspeak_avatar") {
        c.myteamspeak_avatar = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_integrations") {
        c.integrations = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_user_tag") {
        c.user_tag = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_is_streaming") {
        c.is_streaming = Patch::Set(parse_flag(v));
    }

    c
}

/// Merge [`ClientChanges`] into [`ClientInfo`] without mutation and return a new record.
pub fn apply_client_changes(entry: &ClientInfo, changes: &ClientChanges) -> ClientInfo {
    let mut next = entry.clone();

    if let Some(v) = &changes.nickname {
        next.nickname = v.clone();
    }
    if let Some(v) = changes.r#type {
        next.r#type = v;
    }
    if let Some(v) = changes.channel_id {
        next.channel_id = v;
    }
    if let Some(v) = changes.database_id {
        next.database_id = v;
    }

    changes.uid.apply_to(&mut next.uid);
    changes.server_groups.apply_to(&mut next.server_groups);
    changes.away.apply_to(&mut next.away);
    changes.away_message.apply_to(&mut next.away_message);
    changes.is_recording.apply_to(&mut next.is_recording);
    changes.is_talker.apply_to(&mut next.is_talker);
    changes
        .channel_group_id
        .apply_to(&mut next.channel_group_id);
    changes
        .channel_group_inherited_channel_id
        .apply_to(&mut next.channel_group_inherited_channel_id);
    changes.created_at_ms.apply_to(&mut next.created_at_ms);
    changes
        .last_connected_at_ms
        .apply_to(&mut next.last_connected_at_ms);
    changes.idle_time_ms.apply_to(&mut next.idle_time_ms);
    changes.input_muted.apply_to(&mut next.input_muted);
    changes.output_muted.apply_to(&mut next.output_muted);
    changes
        .output_only_muted
        .apply_to(&mut next.output_only_muted);
    changes.input_hardware.apply_to(&mut next.input_hardware);
    changes.output_hardware.apply_to(&mut next.output_hardware);
    changes
        .channel_commander
        .apply_to(&mut next.channel_commander);
    changes
        .is_priority_speaker
        .apply_to(&mut next.is_priority_speaker);
    changes.talk_power.apply_to(&mut next.talk_power);
    changes
        .is_requesting_talk
        .apply_to(&mut next.is_requesting_talk);
    changes
        .talk_requested_at_ms
        .apply_to(&mut next.talk_requested_at_ms);
    changes
        .talk_request_message
        .apply_to(&mut next.talk_request_message);
    changes.description.apply_to(&mut next.description);
    changes.meta_data.apply_to(&mut next.meta_data);
    changes.avatar_hash.apply_to(&mut next.avatar_hash);
    changes.icon_id.apply_to(&mut next.icon_id);
    changes
        .nickname_phonetic
        .apply_to(&mut next.nickname_phonetic);
    changes.unread_messages.apply_to(&mut next.unread_messages);
    changes
        .needed_serverquery_view_power
        .apply_to(&mut next.needed_serverquery_view_power);
    changes.country.apply_to(&mut next.country);
    changes.version.apply_to(&mut next.version);
    changes.platform.apply_to(&mut next.platform);
    changes.ip.apply_to(&mut next.ip);
    changes.badges.apply_to(&mut next.badges);
    changes.signed_badges.apply_to(&mut next.signed_badges);
    changes.myteamspeak_id.apply_to(&mut next.myteamspeak_id);
    changes
        .myteamspeak_avatar
        .apply_to(&mut next.myteamspeak_avatar);
    changes.integrations.apply_to(&mut next.integrations);
    changes.user_tag.apply_to(&mut next.user_tag);
    changes.is_streaming.apply_to(&mut next.is_streaming);

    next
}

// ---- Parsing helpers -----------------------------------------------------------

/// Channel and server icon parsing: an explicit `0` stays `Some(0)`; signed 32-bit and sign-extended 64-bit forms are accepted.
pub(crate) fn parse_icon_id(value: &str) -> Option<u32> {
    let value = value.trim().parse::<i128>().ok()?;
    const SIGN_EXTENDED_MIN: i128 = (u64::MAX as i128) - (1 << 31) + 1;
    let value = if (SIGN_EXTENDED_MIN..=u64::MAX as i128).contains(&value) {
        value - (1i128 << 64)
    } else {
        value
    };
    if !(-(1i128 << 31)..(1i128 << 32)).contains(&value) {
        return None;
    }
    Some(value as i64 as u32)
}

/// Client, channel, and group icon parsing: 0 and invalid values mean no icon (`None`), aligned with JS `parseIconID`.
fn parse_nonzero_icon_id(value: &str) -> Option<u32> {
    parse_icon_id(value).filter(|&id| id != 0)
}

fn parse_client_id(params: &HashMap<String, String>) -> Option<i32> {
    let raw = params.get("clid")?;
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let id = raw.parse::<u16>().ok().map(i32::from)?;
    (id != 0).then_some(id)
}

fn parse_i32_num(value: &str) -> i32 {
    if value.is_empty() {
        return 0;
    }
    if let Ok(v) = value.parse::<i32>() {
        return v;
    }
    match value.parse::<f64>() {
        Ok(v) if v.is_finite() => v as i32,
        _ => 0,
    }
}

fn parse_i64_num(value: &str) -> i64 {
    if value.is_empty() {
        return 0;
    }
    if let Ok(v) = value.parse::<i64>() {
        return v;
    }
    match value.parse::<f64>() {
        Ok(v) if v.is_finite() => v as i64,
        _ => 0,
    }
}

pub(crate) fn parse_duration_secs_ms(value: &str) -> u64 {
    let secs = parse_i64_num(value);
    if secs <= 0 {
        0
    } else {
        (secs as u64).saturating_mul(1000)
    }
}

fn parse_empty_for_ms(value: &str) -> Option<u64> {
    if value.is_empty() {
        return Some(0);
    }
    let secs = if let Ok(v) = value.parse::<i64>() {
        v
    } else if let Ok(v) = value.parse::<f64>()
        && v.is_finite()
    {
        v as i64
    } else {
        return Some(0);
    };
    if secs < 0 {
        None
    } else {
        Some((secs as u64).saturating_mul(1000))
    }
}

fn parse_flag(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    match value.parse::<f64>() {
        Ok(v) if !v.is_nan() => v != 0.0,
        _ => false,
    }
}

fn parse_server_groups(value: &str) -> Vec<u64> {
    if value.is_empty() {
        return Vec::new();
    }
    value
        .split(',')
        .filter_map(|token| {
            if token.is_empty() || token.len() > 20 || !token.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            token.parse::<u64>().ok()
        })
        .collect()
}

/// Parse a multi-unit Unix timestamp (seconds / milliseconds / microseconds / nanoseconds) into epoch milliseconds, aligned with JS `date()`.
pub(crate) fn parse_timestamp_ms(raw: &str) -> Option<i64> {
    const MAX_UNIX_SECONDS: i128 = 100_000_000_000;
    const MAX_UNIX_MILLIS: i128 = 100_000_000_000_000;
    const MAX_UNIX_MICROS: i128 = 100_000_000_000_000_000;

    if raw.is_empty() {
        return None;
    }
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = raw.parse::<i128>().ok()?;
    if value <= 0 {
        return None;
    }
    let ms = if value < MAX_UNIX_SECONDS {
        value * 1000
    } else if value < MAX_UNIX_MILLIS {
        value
    } else if value < MAX_UNIX_MICROS {
        value / 1000
    } else {
        value / 1_000_000
    };
    i64::try_from(ms).ok()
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
        }
        if let Some(descendants) = children.get(&channel_id) {
            stack.extend(descendants.iter().rev().copied());
        }
    }

    let mut leftovers: Vec<u64> = channels
        .keys()
        .copied()
        .filter(|channel_id| !seen.contains(channel_id))
        .collect();
    leftovers.sort_unstable();
    for channel_id in leftovers {
        if let Some(mut channel) = channels.get(&channel_id).cloned() {
            channel.parent_id = 0;
            ordered.push(channel);
        }
    }
    ordered
}

#[cfg(test)]
mod tests;
