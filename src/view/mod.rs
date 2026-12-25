//! Server channel tree and online-client roster view, aligned with `teamspeak-js/src/client/view.ts`.

mod parse;

pub use parse::*;

use std::collections::{HashMap, HashSet};

use tokio::sync::oneshot;

use crate::errors::Error;
use crate::types::{
    ChannelChanges, ChannelGroup, ChannelInfo, ClientChanges, ClientInfo, ServerGroup, ViewStatus,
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
        .map(|value| crate::helpers::parse_u64(value))
    else {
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
                .map(|value| crate::helpers::parse_u64(value))
                .unwrap_or(0);
            let after = params
                .get("order")
                .map(|value| crate::helpers::parse_u64(value))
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
