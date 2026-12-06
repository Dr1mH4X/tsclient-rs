//! Server directory rows and channel notifications.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;

use crate::types::{ChannelInfo, ClientInfo, DirectorySnapshot};

const MAX_DIRECTORY_ENTRIES: usize = u16::MAX as usize;
const MAX_DIRECTORY_BYTES: usize = 32 * 1024 * 1024;
/// Bound on clients with buffered welcome updates; past it the updates are
/// dropped and the affected flags stay stale until the next client update.
const MAX_PENDING_CLIENT_UPDATES: usize = 1024;

/// The bounded cache behind the live directory.
#[derive(Default)]
pub(crate) struct DirectoryCache {
    channels: HashMap<u64, ChannelInfo>,
    children: HashMap<u64, Vec<u64>>,
    clients: HashMap<i32, ClientInfo>,
    channel_bytes: usize,
    client_bytes: usize,
    welcome_complete: bool,
    truncated: bool,
    /// `notifyclientupdated` rows for clients the welcome has not introduced
    /// yet, coalesced to one patch per client: a `channelclientlist` row is a
    /// snapshot from before the rows were sent, so an update that arrives
    /// first carries newer state than the row that follows it; the row path
    /// replays the patch on insert. Dropped once the welcome finishes.
    pending_client_updates: HashMap<i32, HashMap<String, String>>,
    /// Server group adds/deletes for unknown welcome clients, coalesced per
    /// client to the last operation per group id. Replayed after the update
    /// patch.
    pending_group_ops: HashMap<i32, HashMap<String, bool>>,
    /// Clients a live event removed, welcome or live: a left view cannot be
    /// undone by a late `channelclientlist` row still in flight.
    departed_clients: HashSet<i32>,
    /// Welcome `channellist` ids in arrival order (JS `ViewStore.collect`):
    /// the tree is built from them once the welcome finishes.
    welcome_rows: Vec<u64>,
    /// JS `ChannelTree.consistent` negated: the rows were not a tree, or an
    /// event named a channel or sibling the tree does not hold. Once set it
    /// stays set until the directory is cleared.
    inconsistent: bool,
}

impl DirectoryCache {
    pub(crate) fn client(&self, id: i32) -> Option<&ClientInfo> {
        self.clients.get(&id)
    }

    pub(crate) fn channel(&self, id: u64) -> Option<&ChannelInfo> {
        self.channels.get(&id)
    }

    pub(crate) fn truncated(&self) -> bool {
        self.truncated
    }

    /// Buffer a `notifyclientupdated` row for a client the welcome has not
    /// introduced yet, so the client's `channelclientlist` row can replay it.
    /// Updates for an already buffered id always merge — the cap bounds
    /// distinct clients only; a dropped new id sets `truncated`, so the
    /// snapshot reports the loss.
    fn buffer_pending_client_update(&mut self, id: i32, params: &HashMap<String, String>) {
        if self.welcome_complete {
            return;
        }
        match self.pending_client_updates.get_mut(&id) {
            Some(patch) => patch.extend(params.clone()),
            None => {
                if self.pending_client_updates.len() >= MAX_PENDING_CLIENT_UPDATES {
                    self.truncated = true;
                    return;
                }
                self.pending_client_updates.insert(id, params.clone());
            }
        }
    }

    /// Remove and return the update patch buffered for `id`.
    pub(crate) fn take_pending_client_updates(
        &mut self,
        id: i32,
    ) -> Option<HashMap<String, String>> {
        self.pending_client_updates.remove(&id)
    }

    /// Buffer a server group add/delete for a client the welcome has not
    /// introduced yet; the last operation per group id wins.
    fn buffer_pending_group_op(&mut self, id: i32, sgid: String, add: bool) {
        if self.welcome_complete {
            return;
        }
        match self.pending_group_ops.get_mut(&id) {
            Some(ops) => {
                ops.insert(sgid, add);
            }
            None => {
                if self.pending_group_ops.len() >= MAX_PENDING_CLIENT_UPDATES {
                    self.truncated = true;
                    return;
                }
                self.pending_group_ops
                    .insert(id, HashMap::from([(sgid, add)]));
            }
        }
    }

    /// Remove and return the group operations buffered for `id`.
    pub(crate) fn take_pending_group_ops(&mut self, id: i32) -> HashMap<String, bool> {
        self.pending_group_ops.remove(&id).unwrap_or_default()
    }

    /// Drop buffered welcome state for a client whose payload is newer (an
    /// enterview) or that is gone (a left view).
    pub(crate) fn discard_pending_welcome_state(&mut self, id: i32) {
        self.pending_client_updates.remove(&id);
        self.pending_group_ops.remove(&id);
    }

    /// Whether a live event removed this client, so a late welcome row must
    /// not resurrect it.
    pub(crate) fn client_departed(&self, id: i32) -> bool {
        self.departed_clients.contains(&id)
    }

    pub(crate) fn insert_channel(&mut self, mut channel: ChannelInfo) -> bool {
        if self.welcome_complete {
            if channel.parent_id != 0
                && (channel.parent_id == channel.id
                    || !self.channels.contains_key(&channel.parent_id))
            {
                channel.parent_id = 0;
            }
        }
        let previous = self.channels.get(&channel.id);
        if previous.is_none() && self.channels.len() >= MAX_DIRECTORY_ENTRIES {
            self.truncated = true;
            return false;
        }
        let previous_bytes = previous.map_or(0, channel_size);
        let next_bytes = self.channel_bytes - previous_bytes + channel_size(&channel);
        if next_bytes > MAX_DIRECTORY_BYTES {
            self.truncated = true;
            return false;
        }
        if !self.welcome_complete {
            // JS `ChannelTree.from`: a channel listed twice keeps its first
            // position and takes the later row.
            if previous.is_some() {
                self.inconsistent = true;
            } else {
                self.welcome_rows.push(channel.id);
            }
        }
        if previous == Some(&channel) {
            return false;
        }
        let previous_parent = previous.map(|channel| channel.parent_id);
        let parent_id = channel.parent_id;
        let predecessor = channel.order;
        let channel_id = channel.id;
        self.channel_bytes = next_bytes;
        if !self.welcome_complete {
            // Welcome rows are only collected; `finish_welcome` builds the tree.
            self.channels.insert(channel_id, channel);
            return true;
        }
        if let Some(parent_id) = previous_parent {
            self.unindex_channel(parent_id, channel_id);
        }
        self.channels.insert(channel_id, channel);
        self.index_channel(parent_id, channel_id, predecessor);
        true
    }

    pub(crate) fn insert_client(&mut self, client: ClientInfo) -> bool {
        let previous = self.clients.get(&client.id);
        if previous.is_none() && self.clients.len() >= MAX_DIRECTORY_ENTRIES {
            self.truncated = true;
            return false;
        }
        let previous_bytes = previous.map_or(0, client_size);
        let next_bytes = self.client_bytes - previous_bytes + client_size(&client);
        if next_bytes > MAX_DIRECTORY_BYTES {
            self.truncated = true;
            return false;
        }
        if previous == Some(&client) {
            return false;
        }
        self.client_bytes = next_bytes;
        self.clients.insert(client.id, client);
        true
    }

    pub(crate) fn remove_client(&mut self, id: i32) -> bool {
        self.discard_pending_welcome_state(id);
        // A client seen leaving must not come back through a welcome or
        // query row still in flight; enterview reinsertion is unaffected.
        if self.departed_clients.len() < MAX_DIRECTORY_ENTRIES {
            self.departed_clients.insert(id);
        }
        let Some(client) = self.clients.remove(&id) else {
            return false;
        };
        self.client_bytes -= client_size(&client);
        true
    }

    pub(crate) fn move_client(&mut self, id: i32, channel_id: u64) -> bool {
        let Some(client) = self.clients.get_mut(&id) else {
            return false;
        };
        if client.channel_id == channel_id {
            return false;
        }
        client.channel_id = channel_id;
        true
    }

    /// JS `ChannelTree` `create`: a channel created twice replaces the
    /// earlier one; an unknown parent puts it at the top level; it goes after
    /// the sibling `after` names (0 for first, `None` or unknown for last).
    fn create_channel(&mut self, mut channel: ChannelInfo, after: Option<u64>) -> bool {
        let id = channel.id;
        let mut changed = false;
        if self.channels.contains_key(&id) {
            self.inconsistent = true;
            changed = self.remove_channel(id);
        }
        if self.channels.len() >= MAX_DIRECTORY_ENTRIES {
            self.truncated = true;
            return changed;
        }
        let next_bytes = self.channel_bytes + channel_size(&channel);
        if next_bytes > MAX_DIRECTORY_BYTES {
            self.truncated = true;
            return changed;
        }
        let parent_id = self.parent_of(channel.parent_id);
        channel.parent_id = parent_id;
        self.channel_bytes = next_bytes;
        self.channels.insert(id, channel);
        self.attach(parent_id, id, after);
        true
    }

    /// JS `ChannelTree` `edit`: the parent and the order are the tree's to
    /// keep, except that an edit carrying `order` is a move within the parent.
    fn edit_channel(
        &mut self,
        id: u64,
        after: Option<u64>,
        update: impl FnOnce(&mut ChannelInfo) -> bool,
    ) -> bool {
        let Some(current) = self.channels.get(&id) else {
            self.inconsistent = true;
            return false;
        };
        let current_bytes = channel_size(current);
        let parent_id = current.parent_id;
        let mut next = current.clone();
        let mut changed = update(&mut next);
        if changed {
            let next_bytes = self.channel_bytes - current_bytes + channel_size(&next);
            if next_bytes > MAX_DIRECTORY_BYTES {
                self.truncated = true;
                changed = false;
            } else {
                next.parent_id = parent_id;
                self.channel_bytes = next_bytes;
                self.channels.insert(id, next);
            }
        }
        if let Some(after) = after {
            let before = self.children.get(&parent_id).cloned();
            self.detach(id);
            self.attach(parent_id, id, Some(after));
            changed |= self.children.get(&parent_id) != before.as_ref();
        }
        changed
    }

    /// JS `ChannelTree` `move`: the channel leaves its parent and goes, with
    /// its subchannels, after `after` under `parent_id`. An unknown parent is
    /// the top level; a parent below the channel itself keeps the old parent.
    fn move_channel(&mut self, id: u64, parent_id: u64, after: u64) -> bool {
        let Some(current) = self.channels.get(&id) else {
            self.inconsistent = true;
            return false;
        };
        let current_parent = current.parent_id;
        let current_order = current.order;
        let mut parent_id = self.parent_of(parent_id);
        if self.is_within(id, parent_id) {
            // Under itself: the server never sends it.
            self.inconsistent = true;
            parent_id = current_parent;
        }
        self.detach(id);
        if let Some(channel) = self.channels.get_mut(&id) {
            channel.parent_id = parent_id;
        }
        self.attach(parent_id, id, Some(after));
        let moved = &self.channels[&id];
        moved.parent_id != current_parent || moved.order != current_order
    }

    /// JS `parentOf`: the parent an event names, or the top level when the
    /// tree has no such channel.
    fn parent_of(&mut self, parent_id: u64) -> u64 {
        if parent_id == 0 || self.channels.contains_key(&parent_id) {
            parent_id
        } else {
            self.inconsistent = true;
            0
        }
    }

    /// JS `insert`: put `id` under `parent_id` after `after` (0 for first);
    /// a predecessor that is not there, or none, puts it at the end.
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

    /// JS `detach`: take `id` out of its parent's list and settle the
    /// siblings behind it.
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

    fn update_client(&mut self, id: i32, update: impl FnOnce(&mut ClientInfo) -> bool) -> bool {
        let Some(current) = self.clients.get(&id) else {
            return false;
        };
        let mut next = current.clone();
        if !update(&mut next) {
            return false;
        }
        let next_bytes = self.client_bytes - client_size(current) + client_size(&next);
        if next_bytes > MAX_DIRECTORY_BYTES {
            self.truncated = true;
            return false;
        }
        self.client_bytes = next_bytes;
        self.clients.insert(id, next);
        true
    }

    /// JS `ChannelTree` `remove`: the server deletes subchannels first, so
    /// any still left would have no parent and go with it.
    fn remove_channel(&mut self, id: u64) -> bool {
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
            if let Some(channel) = self.channels.remove(&channel_id) {
                self.channel_bytes -= channel_size(&channel);
            }
        }
        true
    }

    /// JS `ViewStore.dropChannel`: the server stopped telling this client
    /// about a channel's clients and did not say they left, so forget them.
    /// This client's own record stays.
    pub(crate) fn drop_channel_clients(&mut self, channel_id: u64, self_id: i32) -> bool {
        let ids: Vec<i32> = self
            .clients
            .values()
            .filter(|client| client.channel_id == channel_id && client.id != self_id)
            .map(|client| client.id)
            .collect();
        for id in &ids {
            self.discard_pending_welcome_state(*id);
            if let Some(client) = self.clients.remove(id) {
                self.client_bytes -= client_size(&client);
            }
        }
        !ids.is_empty()
    }

    pub(crate) fn snapshot(&self) -> DirectorySnapshot {
        let mut clients: Vec<_> = self.clients.values().cloned().collect();
        clients.sort_by_key(|client| client.id);
        DirectorySnapshot {
            channels: ordered_channels_from_index(&self.channels, &self.children),
            clients,
            truncated: self.truncated,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.channels.clear();
        self.children.clear();
        self.clients.clear();
        self.channel_bytes = 0;
        self.client_bytes = 0;
        self.welcome_complete = false;
        self.truncated = false;
        self.pending_client_updates.clear();
        self.pending_group_ops.clear();
        self.departed_clients.clear();
        self.welcome_rows.clear();
        self.inconsistent = false;
    }

    /// The welcome's last row has arrived: build the tree as JS
    /// `ChannelTree.from` does, from the rows in arrival order.
    pub(crate) fn finish_welcome(&mut self) {
        let mut rows: Vec<u64> = std::mem::take(&mut self.welcome_rows)
            .into_iter()
            .filter(|id| self.channels.contains_key(id))
            .collect();
        // Channels seeded outside the welcome path follow, by id.
        let listed: HashSet<u64> = rows.iter().copied().collect();
        let mut rest: Vec<u64> = self
            .channels
            .keys()
            .copied()
            .filter(|id| !listed.contains(id))
            .collect();
        rest.sort_unstable();
        rows.extend(rest);

        // A parent that is not in the set, or is the channel itself, puts the
        // channel at the top level.
        let mut by_parent: HashMap<u64, Vec<u64>> = HashMap::new();
        for &id in &rows {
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
        self.children = HashMap::new();
        for (parent_id, siblings) in by_parent {
            let sorted = self.sort_siblings(&siblings);
            self.children.insert(parent_id, sorted);
        }

        // Channels that are their own ancestors are reachable from no
        // top-level channel: hang each at the top, in arrival order.
        let mut reachable = HashSet::new();
        self.mark_reachable(0, &mut reachable);
        for &id in &rows {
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
        self.welcome_complete = true;
        self.pending_client_updates.clear();
        self.pending_group_ops.clear();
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

    /// JS `sortSiblings`: order siblings by the predecessor each names. Any
    /// that cannot be reached from a first one (a missing, repeated or
    /// looping predecessor) follow, in arrival order.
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

    fn index_channel(&mut self, parent_id: u64, channel_id: u64, predecessor: u64) {
        {
            let siblings = self.children.entry(parent_id).or_default();
            let at = if predecessor == 0 {
                0
            } else {
                siblings
                    .iter()
                    .position(|sibling| *sibling == predecessor)
                    .map_or(siblings.len(), |index| index + 1)
            };
            siblings.insert(at, channel_id);
        }
        if self.welcome_complete {
            self.settle_channel_orders(parent_id);
        }
    }

    fn unindex_channel(&mut self, parent_id: u64, channel_id: u64) {
        let empty = if let Some(children) = self.children.get_mut(&parent_id) {
            children.retain(|sibling| *sibling != channel_id);
            children.is_empty()
        } else {
            false
        };
        if empty {
            self.children.remove(&parent_id);
        } else if self.welcome_complete {
            self.settle_channel_orders(parent_id);
        }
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

/// Parse one `channellist` row. Command values have already been unescaped.
pub fn parse_channel(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    parse_channel_row(params)
}

/// Parse one `channelinfo` row, using the requested `id` (`channelinfo` omits `cid`).
pub fn parse_channel_info(id: u64, params: &HashMap<String, String>) -> ChannelInfo {
    let parent_id = params
        .get("pid")
        .or_else(|| params.get("cpid"))
        .map(|value| parse_u64(value))
        .unwrap_or(0);
    parse_channel_fields(id, parent_id, params)
}

/// What a channel holds when nothing was said of a property: the server's
/// defaults, as the welcome's `channellist` would present a channel made with
/// only a name (JS `CREATED_CHANNEL_DEFAULTS`). A `notifychannelcreated`
/// carries just what the creator gave, so a created channel starts from these.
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

/// The record a `notifychannelcreated` describes: the server's defaults with
/// the notification over them. `None` for a row without a channel id.
pub(crate) fn parse_created_channel(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    let id = parse_u64(params.get("cid")?);
    if id == 0 {
        return None;
    }
    let mut row: HashMap<String, String> = CREATED_CHANNEL_DEFAULTS
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    row.extend(params.iter().map(|(k, v)| (k.clone(), v.clone())));
    // JS `parentID`: `pid`, or else `cpid`; 0 at the top level.
    let parent_id = match row.get("pid").map(|value| parse_u64(value)) {
        Some(pid) if pid != 0 => pid,
        _ => row.get("cpid").map(|value| parse_u64(value)).unwrap_or(0),
    };
    Some(parse_channel_fields(id, parent_id, &row))
}

fn parse_channel_row(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    let id = parse_u64(params.get("cid")?);
    if id == 0 {
        return None;
    }
    let parent = params.get("pid").or_else(|| params.get("cpid"));
    let parent_id = parent.map(|value| parse_u64(value)).unwrap_or(0);
    Some(parse_channel_fields(id, parent_id, params))
}

fn parse_channel_fields(id: u64, parent_id: u64, params: &HashMap<String, String>) -> ChannelInfo {
    ChannelInfo {
        id,
        parent_id,
        order: params
            .get("channel_order")
            .or_else(|| params.get("order"))
            .map(|value| parse_u64(value))
            .unwrap_or(0),
        name: params.get("channel_name").cloned().unwrap_or_default(),
        description: params
            .get("channel_description")
            .or_else(|| params.get("channel_topic"))
            .cloned()
            .unwrap_or_default(),
        password_protected: parse_bool(params.get("channel_flag_password")),
        max_clients: params
            .get("channel_maxclients")
            .and_then(|value| value.parse::<u16>().ok()),
        max_clients_limited: parse_bool(params.get("channel_flag_maxclients_unlimited"))
            .map(|unlimited| !unlimited),
        codec: params
            .get("channel_codec")
            .and_then(|value| value.parse::<i32>().ok()),
        icon_id: params
            .get("channel_icon_id")
            .and_then(|value| parse_icon_id(value)),
    }
}

/// Apply a channel notification to the live directory, as the JS view store
/// applies the four channel events to its `ChannelTree`. Nothing is applied
/// before the welcome finished: the tree is built from its rows then.
pub fn apply_channel_notification(
    name: &str,
    params: &HashMap<String, String>,
    directory: &mut DirectoryCache,
) -> bool {
    if !directory.welcome_complete {
        return false;
    }
    let Some(id) = params.get("cid").map(|value| parse_u64(value)) else {
        return false;
    };
    if id == 0 {
        // JS `ChannelTree.#change`: an event without a channel.
        if matches!(
            name,
            "notifychannelcreated"
                | "notifychanneledited"
                | "notifychannelmoved"
                | "notifychanneldeleted"
        ) {
            directory.inconsistent = true;
        }
        return false;
    }

    match name {
        "notifychannelcreated" => {
            let Some(channel) = parse_created_channel(params) else {
                return false;
            };
            let after = params.get("channel_order").map(|value| parse_u64(value));
            directory.create_channel(channel, after)
        }
        "notifychanneledited" => {
            if params.get("reasonid").map(String::as_str) == Some("9")
                && !params.contains_key("invokerid")
            {
                return false;
            }
            // An edit that carries `channel_order` is a move within the parent.
            let after = params.get("channel_order").map(|value| parse_u64(value));
            directory.edit_channel(id, after, |current| {
                let mut changed = false;
                if let Some(value) = params.get("channel_name") {
                    if current.name.as_str() != value {
                        current.name = value.clone();
                        changed = true;
                    }
                }
                if let Some(value) = params
                    .get("channel_topic")
                    .or_else(|| params.get("channel_description"))
                {
                    if current.description.as_str() != value {
                        current.description = value.clone();
                        changed = true;
                    }
                }
                if let Some(value) = parse_bool(params.get("channel_flag_password")) {
                    if current.password_protected != Some(value) {
                        current.password_protected = Some(value);
                        changed = true;
                    }
                }
                if let Some(value) = params
                    .get("channel_maxclients")
                    .and_then(|value| value.parse::<u16>().ok())
                {
                    if current.max_clients != Some(value) {
                        current.max_clients = Some(value);
                        changed = true;
                    }
                }
                if let Some(value) = parse_bool(params.get("channel_flag_maxclients_unlimited")) {
                    let limited = !value;
                    if current.max_clients_limited != Some(limited) {
                        current.max_clients_limited = Some(limited);
                        changed = true;
                    }
                }
                if let Some(value) = params
                    .get("channel_icon_id")
                    .and_then(|value| parse_icon_id(value))
                {
                    if current.icon_id != Some(value) {
                        current.icon_id = Some(value);
                        changed = true;
                    }
                }
                if let Some(value) = params
                    .get("channel_codec")
                    .and_then(|value| value.parse::<i32>().ok())
                {
                    if current.codec != Some(value) {
                        current.codec = Some(value);
                        changed = true;
                    }
                }
                changed
            })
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
            directory.move_channel(id, parent_id, after)
        }
        "notifychanneldeleted" => directory.remove_channel(id),
        _ => false,
    }
}

/// Parse one `channelclientlist` row.
pub fn parse_client(params: &HashMap<String, String>) -> Option<ClientInfo> {
    let id = parse_client_id(params)?;
    let server_groups = parse_server_groups(
        params
            .get("client_servergroups")
            .map(String::as_str)
            .unwrap_or(""),
    );
    Some(ClientInfo {
        id,
        nickname: params.get("client_nickname").cloned().unwrap_or_default(),
        uid: params
            .get("client_unique_identifier")
            .cloned()
            .unwrap_or_default(),
        channel_id: params
            .get("cid")
            .or_else(|| params.get("ctid"))
            .map(|value| parse_u64(value))
            .unwrap_or(0),
        r#type: params
            .get("client_type")
            .and_then(|value| value.parse::<i32>().ok())
            .unwrap_or(0),
        server_groups,
        away: parse_bool(params.get("client_away")),
        away_message: params.get("client_away_message").cloned(),
        input_muted: parse_bool(params.get("client_input_muted")),
        output_muted: parse_bool(params.get("client_output_muted")),
        channel_commander: parse_bool(params.get("client_is_channel_commander")),
        is_streaming: parse_bool(params.get("client_is_streaming")),
        avatar_hash: parse_avatar_hash(params.get("client_flag_avatar")),
    })
}

/// Apply the fields a `notifyclientupdated` row carries to a known client.
/// Returns the updated record when the entry changed, `None` otherwise —
/// unknown clients' `notifyclientupdated` rows are buffered for the welcome
/// replay instead of applied.
pub(crate) fn apply_client_notification(
    name: &str,
    params: &HashMap<String, String>,
    directory: &mut DirectoryCache,
) -> Option<ClientInfo> {
    let Some(id) = parse_client_id(params) else {
        return None;
    };
    if directory.client(id).is_none() {
        if name == "notifyclientupdated" {
            directory.buffer_pending_client_update(id, params);
        } else if name == "notifyservergroupclientadded" || name == "notifyservergroupclientdeleted"
        {
            if let Some(group_id) = params.get("sgid").filter(|value| !value.is_empty()) {
                directory.buffer_pending_group_op(
                    id,
                    group_id.clone(),
                    name == "notifyservergroupclientadded",
                );
            }
        }
        return None;
    }
    if name == "notifyservergroupclientadded" || name == "notifyservergroupclientdeleted" {
        let Some(group_id) = params.get("sgid").filter(|value| !value.is_empty()) else {
            return None;
        };
        let add = name == "notifyservergroupclientadded";
        let changed = directory.update_client(id, |current| {
            if add {
                if current.server_groups.iter().any(|group| group == group_id) {
                    return false;
                }
                current.server_groups.push(group_id.clone());
            } else {
                let before = current.server_groups.len();
                current.server_groups.retain(|group| group != group_id);
                if current.server_groups.len() == before {
                    return false;
                }
            }
            true
        });
        if !changed {
            return None;
        }
        return directory.client(id).cloned();
    }
    if name != "notifyclientupdated" {
        return None;
    }
    let server_groups = params
        .get("client_servergroups")
        .map(|value| parse_server_groups(value));
    let channel_id = params
        .get("cid")
        .or_else(|| params.get("ctid"))
        .map(|value| parse_u64(value));
    let client_type = params
        .get("client_type")
        .and_then(|value| value.parse::<i32>().ok());

    let changed = directory.update_client(id, |current| {
        let mut changed = false;
        if let Some(value) = params.get("client_nickname") {
            if current.nickname.as_str() != value {
                current.nickname = value.clone();
                changed = true;
            }
        }
        if let Some(value) = params.get("client_unique_identifier") {
            if current.uid.as_str() != value {
                current.uid = value.clone();
                changed = true;
            }
        }
        if let Some(value) = &server_groups {
            if current.server_groups != *value {
                current.server_groups = value.clone();
                changed = true;
            }
        }
        if let Some(value) = channel_id {
            if current.channel_id != value {
                current.channel_id = value;
                changed = true;
            }
        }
        if let Some(value) = client_type {
            if current.r#type != value {
                current.r#type = value;
                changed = true;
            }
        }
        if let Some(value) = parse_bool(params.get("client_away")) {
            if current.away != Some(value) {
                current.away = Some(value);
                changed = true;
            }
        }
        if let Some(value) = params.get("client_away_message") {
            if current.away_message.as_deref() != Some(value.as_str()) {
                current.away_message = Some(value.clone());
                changed = true;
            }
        }
        if let Some(value) = parse_bool(params.get("client_input_muted")) {
            if current.input_muted != Some(value) {
                current.input_muted = Some(value);
                changed = true;
            }
        }
        if let Some(value) = parse_bool(params.get("client_output_muted")) {
            if current.output_muted != Some(value) {
                current.output_muted = Some(value);
                changed = true;
            }
        }
        if let Some(value) = parse_bool(params.get("client_is_channel_commander")) {
            if current.channel_commander != Some(value) {
                current.channel_commander = Some(value);
                changed = true;
            }
        }
        if let Some(value) = parse_bool(params.get("client_is_streaming")) {
            if current.is_streaming != Some(value) {
                current.is_streaming = Some(value);
                changed = true;
            }
        }
        if let Some(value) = params.get("client_flag_avatar") {
            let next_hash = (!value.is_empty()).then(|| value.clone());
            if current.avatar_hash != next_hash {
                current.avatar_hash = next_hash;
                changed = true;
            }
        }
        changed
    });
    if changed {
        directory.client(id).cloned()
    } else {
        None
    }
}

pub(crate) fn parse_icon_id(value: &str) -> Option<u32> {
    let value = value.trim().parse::<i128>().ok()?;
    // notifychanneledited 发送的是有符号 32 位 id 零扩展到 64 位后的无符号值；
    // 查询协议则发送有符号或无符号的 32 位形式。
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

fn parse_u64(value: &str) -> u64 {
    value.parse().unwrap_or(0)
}

fn parse_client_id(params: &HashMap<String, String>) -> Option<i32> {
    let id = params
        .get("clid")
        .and_then(|value| value.parse::<u16>().ok())
        .map(i32::from)?;
    (id != 0).then_some(id)
}

fn parse_server_groups(value: &str) -> Vec<String> {
    if value.is_empty() {
        return Vec::new();
    }
    value.split(',').map(ToOwned::to_owned).collect()
}

pub(crate) fn parse_bool(value: Option<&String>) -> Option<bool> {
    match value.map(String::as_str) {
        Some("0") => Some(false),
        Some("1") => Some(true),
        _ => None,
    }
}

pub(crate) fn parse_avatar_hash(value: Option<&String>) -> Option<String> {
    value.filter(|s| !s.is_empty()).cloned()
}

fn channel_size(channel: &ChannelInfo) -> usize {
    size_of::<ChannelInfo>() + channel.name.len() + channel.description.len()
}

fn client_size(client: &ClientInfo) -> usize {
    size_of::<ClientInfo>()
        + client.nickname.len()
        + client.uid.len()
        + client
            .server_groups
            .iter()
            .map(|group| size_of::<String>() + group.len())
            .sum::<usize>()
        + client.away_message.as_deref().map_or(0, str::len)
        + client.avatar_hash.as_deref().map_or(0, str::len)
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
mod tests {
    use super::*;

    fn row(values: &[(&str, &str)]) -> HashMap<String, String> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[test]
    fn channellist_row_keeps_tree_order_topic_and_public_flags() {
        let channel = parse_channel(&row(&[
            ("cid", "42"),
            ("pid", "1"),
            ("channel_order", "17"),
            ("channel_name", "Lobby Room"),
            ("channel_topic", "A|B"),
            ("channel_flag_password", "1"),
            ("channel_maxclients", "25"),
            ("channel_flag_maxclients_unlimited", "0"),
            ("channel_codec", "5"),
        ]))
        .expect("channel");

        assert_eq!(channel.id, 42);
        assert_eq!(channel.parent_id, 1);
        assert_eq!(channel.order, 17);
        assert_eq!(channel.name, "Lobby Room");
        assert_eq!(channel.description, "A|B");
        assert_eq!(channel.password_protected, Some(true));
        assert_eq!(channel.max_clients, Some(25));
        assert_eq!(channel.max_clients_limited, Some(true));
        assert_eq!(channel.codec, Some(5));

        let info = parse_channel_info(
            42,
            &row(&[
                ("pid", "1"),
                ("channel_order", "17"),
                ("channel_name", "Lobby Room"),
                ("channel_topic", "A|B"),
                ("channel_description", "Full Description"),
            ]),
        );
        assert_eq!(info.id, 42);
        assert_eq!(info.parent_id, 1);
        assert_eq!(info.name, "Lobby Room");
        assert_eq!(info.description, "Full Description");
    }

    #[test]
    fn welcome_updates_coalesce_per_client() {
        let mut directory = DirectoryCache::default();
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[
                    ("clid", "7"),
                    ("client_input_muted", "1"),
                    ("client_away", "1")
                ]),
                &mut directory,
            )
            .is_none()
        );
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[
                    ("clid", "7"),
                    ("client_input_muted", "0"),
                    ("client_away_message", "brb")
                ]),
                &mut directory,
            )
            .is_none()
        );
        assert!(directory.client(7).is_none());

        let patch = directory.take_pending_client_updates(7).expect("patch");
        assert_eq!(patch.len(), 4); // clid + the three state keys
        assert_eq!(patch.get("clid").map(String::as_str), Some("7"));
        assert_eq!(
            patch.get("client_input_muted").map(String::as_str),
            Some("0")
        );
        assert_eq!(patch.get("client_away").map(String::as_str), Some("1"));
        assert_eq!(
            patch.get("client_away_message").map(String::as_str),
            Some("brb")
        );
        assert!(directory.take_pending_client_updates(7).is_none());

        // Non-update notifications for unknown clients are not buffered.
        assert!(
            apply_client_notification(
                "notifyclientmoved",
                &row(&[("clid", "7"), ("ctid", "3")]),
                &mut directory,
            )
            .is_none()
        );
        assert!(directory.take_pending_client_updates(7).is_none());

        // Once the welcome finishes, updates for unknown clients are dropped.
        directory.finish_welcome();
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "9"), ("client_away", "1")]),
                &mut directory,
            )
            .is_none()
        );
        assert!(directory.take_pending_client_updates(9).is_none());
    }

    #[test]
    fn pending_group_ops_coalesce_per_client() {
        let mut directory = DirectoryCache::default();
        // The last operation per group id wins; different ids are independent.
        assert!(
            apply_client_notification(
                "notifyservergroupclientadded",
                &row(&[("clid", "12"), ("sgid", "8")]),
                &mut directory,
            )
            .is_none()
        );
        assert!(
            apply_client_notification(
                "notifyservergroupclientdeleted",
                &row(&[("clid", "12"), ("sgid", "8")]),
                &mut directory,
            )
            .is_none()
        );
        assert!(
            apply_client_notification(
                "notifyservergroupclientadded",
                &row(&[("clid", "12"), ("sgid", "9")]),
                &mut directory,
            )
            .is_none()
        );

        let ops = directory.take_pending_group_ops(12);
        assert_eq!(ops.len(), 2);
        assert_eq!(ops.get("8"), Some(&false));
        assert_eq!(ops.get("9"), Some(&true));
        assert!(directory.take_pending_group_ops(12).is_empty());

        // Once the welcome finishes, buffered group operations are dropped.
        assert!(
            apply_client_notification(
                "notifyservergroupclientadded",
                &row(&[("clid", "13"), ("sgid", "8")]),
                &mut directory,
            )
            .is_none()
        );
        directory.finish_welcome();
        assert!(directory.take_pending_group_ops(13).is_empty());
    }

    #[test]
    fn pending_update_overflow_sets_truncated_but_keeps_buffered_clients() {
        let mut directory = DirectoryCache::default();
        for id in 1..=MAX_PENDING_CLIENT_UPDATES as i32 {
            let clid = id.to_string();
            assert!(
                apply_client_notification(
                    "notifyclientupdated",
                    &row(&[("clid", &clid), ("client_away", "1")]),
                    &mut directory,
                )
                .is_none()
            );
        }
        assert!(!directory.truncated());

        // A new id past the cap is dropped, and the snapshot reports the loss.
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "20000"), ("client_away", "1")]),
                &mut directory,
            )
            .is_none()
        );
        assert!(directory.take_pending_client_updates(20000).is_none());
        assert!(directory.truncated());

        // An already buffered id keeps merging past the cap.
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "1"), ("client_input_muted", "1")]),
                &mut directory,
            )
            .is_none()
        );
        let patch = directory.take_pending_client_updates(1).expect("patch");
        assert_eq!(
            patch.get("client_input_muted").map(String::as_str),
            Some("1")
        );
    }

    #[test]
    fn channel_events_wait_for_the_welcome_and_default_a_missing_parent() {
        let row = row(&[("cid", "42"), ("channel_name", "Lobby")]);
        assert_eq!(parse_channel(&row).expect("channel").parent_id, 0);

        // JS applies channel events to the view only once it is live.
        let mut directory = DirectoryCache::default();
        assert!(!apply_channel_notification(
            "notifychannelcreated",
            &row,
            &mut directory,
        ));
        assert!(directory.snapshot().channels.is_empty());

        // Live, a created channel without `cpid` sits at the top level and,
        // without `channel_order`, at the end of it.
        directory.finish_welcome();
        assert!(apply_channel_notification(
            "notifychannelcreated",
            &row,
            &mut directory,
        ));
        let channels = directory.snapshot().channels;
        assert_eq!(channels.len(), 1);
        assert_eq!((channels[0].id, channels[0].parent_id), (42, 0));
        // Server defaults fill what the notification left out.
        assert_eq!(channels[0].password_protected, Some(false));
        assert_eq!(channels[0].max_clients_limited, Some(false));
        assert_eq!(channels[0].codec, Some(4));
        assert_eq!(channels[0].icon_id, Some(0));
        assert!(directory.inconsistent);
    }

    #[test]
    fn channel_notifications_update_and_delete_live_rows() {
        let mut directory = DirectoryCache::default();
        assert!(
            directory.insert_channel(
                parse_channel(&row(&[
                    ("cid", "1"),
                    ("pid", "0"),
                    ("channel_name", "Lobby"),
                ]))
                .expect("channel"),
            )
        );
        directory.finish_welcome();

        assert!(apply_channel_notification(
            "notifychanneledited",
            &row(&[
                ("cid", "1"),
                ("channel_name", "New Lobby"),
                ("channel_topic", "new"),
                ("channel_order", "9"),
                ("cpid", "9"),
                ("channel_flag_password", "1"),
            ]),
            &mut directory,
        ));
        let channel = directory.channels.get(&1).expect("updated channel");
        assert_eq!(channel.name, "New Lobby");
        assert_eq!(channel.description, "new");
        // An unknown predecessor puts it last; `order` is derived from the
        // position, and the edit's `cpid` is ignored.
        assert_eq!(channel.order, 0);
        assert_eq!(channel.parent_id, 0);
        assert!(directory.inconsistent);
        assert_eq!(channel.password_protected, Some(true));

        assert!(!apply_channel_notification(
            "notifychanneledited",
            &row(&[
                ("cid", "1"),
                ("reasonid", "9"),
                ("channel_description", "fetched description"),
            ]),
            &mut directory,
        ));
        assert_eq!(directory.channels[&1].description, "new");

        // A move to an unknown parent goes to the top level; the move's
        // predecessor is `order` (absent is first).
        assert!(!apply_channel_notification(
            "notifychannelmoved",
            &row(&[("cid", "1"), ("cpid", "2"), ("channel_order", "4")]),
            &mut directory,
        ));
        assert_eq!(directory.channels[&1].parent_id, 0);
        assert_eq!(directory.channels[&1].order, 0);

        assert!(apply_channel_notification(
            "notifychanneldeleted",
            &row(&[("cid", "1")]),
            &mut directory,
        ));
        assert!(directory.snapshot().channels.is_empty());
    }

    // ---- Ported from teamspeak-js `channel-tree.test.ts` -------------------

    fn tree_row(channel: u64, parent: u64, order: u64) -> HashMap<String, String> {
        row(&[
            ("cid", &channel.to_string()),
            ("cpid", &parent.to_string()),
            ("channel_order", &order.to_string()),
            ("channel_name", &format!("c{channel}")),
        ])
    }

    fn tree_from(rows: &[(u64, u64, u64)]) -> DirectoryCache {
        let mut directory = DirectoryCache::default();
        for &(channel, parent, order) in rows {
            directory.insert_channel(parse_channel(&tree_row(channel, parent, order)).unwrap());
        }
        directory.finish_welcome();
        directory
    }

    /// Alpha(2) holds 5, 6, 7; the top level is 1, 2, 3, 4. The welcome sends
    /// 2 first, then the rest.
    fn start_tree() -> DirectoryCache {
        tree_from(&[
            (2, 0, 1),
            (1, 0, 0),
            (5, 2, 0),
            (6, 2, 5),
            (7, 2, 6),
            (3, 0, 2),
            (4, 0, 3),
        ])
    }

    fn shape(directory: &DirectoryCache) -> Vec<String> {
        directory
            .snapshot()
            .channels
            .iter()
            .map(|c| format!("{}<{}:{}", c.id, c.parent_id, c.order))
            .collect()
    }

    fn created(channel: u64, parent: u64, order: Option<u64>) -> HashMap<String, String> {
        let mut params = row(&[
            ("cid", &channel.to_string()),
            ("cpid", &parent.to_string()),
            ("channel_name", &format!("c{channel}")),
            ("invokerid", "1"),
        ]);
        if let Some(order) = order {
            params.insert("channel_order".into(), order.to_string());
        }
        params
    }

    fn moved(channel: u64, parent: u64, order: u64) -> HashMap<String, String> {
        row(&[
            ("cid", &channel.to_string()),
            ("cpid", &parent.to_string()),
            ("order", &order.to_string()),
            ("reasonid", "1"),
            ("invokerid", "1"),
        ])
    }

    fn apply(directory: &mut DirectoryCache, name: &str, params: HashMap<String, String>) {
        apply_channel_notification(name, &params, directory);
    }

    #[test]
    fn tree_from_orders_siblings_by_predecessor_whatever_order_the_rows_come_in() {
        let tree = start_tree();
        assert_eq!(
            shape(&tree),
            [
                "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3"
            ]
        );
        assert!(!tree.inconsistent);
    }

    #[test]
    fn tree_from_orders_a_long_chain_of_siblings_without_recursing() {
        let rows: Vec<(u64, u64, u64)> = (0..50_000u64).rev().map(|i| (i + 1, 0, i)).collect();
        let tree = tree_from(&rows);
        assert!(!tree.inconsistent);
        let ids: Vec<u64> = tree.snapshot().channels.iter().map(|c| c.id).collect();
        assert_eq!(ids, (1..=50_000u64).collect::<Vec<_>>());
    }

    #[test]
    fn tree_from_keeps_what_cannot_be_a_tree_and_says_so() {
        // A predecessor that is not a sibling, a missing parent, and a loop.
        let bad = tree_from(&[(1, 0, 9), (2, 8, 0), (3, 4, 0), (4, 3, 0)]);
        assert!(bad.inconsistent);
        let channels = bad.snapshot().channels;
        assert_eq!(channels.len(), 4);
        for channel in &channels {
            assert!(channel.parent_id == 0 || bad.channels.contains_key(&channel.parent_id));
        }
        // The loop is hung at the top in arrival order: 3 first, 4 under it.
        assert_eq!(bad.channels[&3].parent_id, 0);
        assert_eq!(bad.channels[&4].parent_id, 3);
        assert!(tree_from(&[(1, 0, 0), (1, 0, 0)]).inconsistent);
        assert!(tree_from(&[(1, 0, 0), (2, 0, 0)]).inconsistent);
    }

    #[test]
    fn tree_applies_each_server_operation_like_js() {
        let edited_order = |channel: u64, order: u64| {
            row(&[
                ("cid", &channel.to_string()),
                ("reasonid", "10"),
                ("invokerid", "1"),
                ("channel_order", &order.to_string()),
            ])
        };
        /// (case, notification, params, expected shape)
        type Case = (
            &'static str,
            &'static str,
            HashMap<String, String>,
            Vec<&'static str>,
        );
        let cases: Vec<Case> = vec![
            (
                "create after the last sibling",
                "notifychannelcreated",
                created(8, 0, Some(4)),
                vec![
                    "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3", "8<0:4",
                ],
            ),
            (
                "create after channel 1",
                "notifychannelcreated",
                created(9, 0, Some(1)),
                vec![
                    "1<0:0", "9<0:1", "2<0:9", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3",
                ],
            ),
            (
                "create first",
                "notifychannelcreated",
                created(10, 0, Some(0)),
                vec![
                    "10<0:0", "1<0:10", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3",
                ],
            ),
            (
                "create under a parent",
                "notifychannelcreated",
                created(11, 4, Some(0)),
                vec![
                    "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3", "11<4:0",
                ],
            ),
            (
                "move to another parent",
                "notifychannelmoved",
                moved(5, 0, 3),
                vec![
                    "1<0:0", "2<0:1", "6<2:0", "7<2:6", "3<0:2", "5<0:3", "4<0:5",
                ],
            ),
            (
                "move a channel with children",
                "notifychannelmoved",
                moved(2, 4, 0),
                vec![
                    "1<0:0", "3<0:1", "4<0:3", "2<4:0", "5<2:0", "6<2:5", "7<2:6",
                ],
            ),
            (
                "edit the order: a move within the parent",
                "notifychanneledited",
                edited_order(1, 3),
                vec![
                    "2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "1<0:3", "4<0:1",
                ],
            ),
            (
                "edit the order to first",
                "notifychanneledited",
                edited_order(4, 0),
                vec![
                    "4<0:0", "1<0:4", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2",
                ],
            ),
            (
                "delete a middle sibling",
                "notifychanneldeleted",
                row(&[("cid", "6")]),
                vec!["1<0:0", "2<0:1", "5<2:0", "7<2:5", "3<0:2", "4<0:3"],
            ),
            (
                "delete the first sibling",
                "notifychanneldeleted",
                row(&[("cid", "1")]),
                vec!["2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3"],
            ),
        ];
        for (case, name, params, expected) in cases {
            let mut tree = start_tree();
            apply(&mut tree, name, params);
            assert_eq!(shape(&tree), expected, "{case}");
            assert!(!tree.inconsistent, "{case}");
        }

        let mut tree = start_tree();
        for id in ["5", "6", "7", "2"] {
            apply(&mut tree, "notifychanneldeleted", row(&[("cid", id)]));
        }
        assert_eq!(shape(&tree), ["1<0:0", "3<0:1", "4<0:3"]);
        assert!(!tree.inconsistent);
    }

    #[test]
    fn tree_keeps_what_it_cannot_place_and_turns_inconsistent() {
        let mut bad_order = start_tree();
        apply(&mut bad_order, "notifychannelmoved", moved(5, 4, 99));
        assert_eq!(
            shape(&bad_order),
            [
                "1<0:0", "2<0:1", "6<2:0", "7<2:6", "3<0:2", "4<0:3", "5<4:0"
            ]
        );
        assert!(bad_order.inconsistent);

        let mut unknown_parent = start_tree();
        apply(
            &mut unknown_parent,
            "notifychannelcreated",
            created(9, 77, Some(0)),
        );
        assert_eq!(unknown_parent.channels[&9].parent_id, 0);
        assert!(unknown_parent.inconsistent);

        let mut no_order = start_tree();
        apply(&mut no_order, "notifychannelcreated", created(9, 0, None));
        assert_eq!(shape(&no_order).last().unwrap(), "9<0:4");
        assert!(no_order.inconsistent);

        let mut unknown = start_tree();
        apply(&mut unknown, "notifychanneldeleted", row(&[("cid", "99")]));
        assert_eq!(shape(&unknown), shape(&start_tree()));
        assert!(unknown.inconsistent);
    }

    #[test]
    fn tree_does_not_move_a_channel_under_itself_and_removes_orphans() {
        let mut looped = start_tree();
        apply(&mut looped, "notifychannelmoved", moved(2, 6, 0));
        assert!(looped.inconsistent);
        assert_eq!(looped.channels[&2].parent_id, 0);

        let mut orphans = start_tree();
        apply(&mut orphans, "notifychanneldeleted", row(&[("cid", "2")]));
        assert!(orphans.inconsistent);
        assert!(!orphans.channels.contains_key(&5));
        assert_eq!(orphans.channels.len(), 3);

        let mut twice = start_tree();
        apply(&mut twice, "notifychannelcreated", created(2, 0, Some(4)));
        assert!(twice.inconsistent);
    }

    #[test]
    fn unsubscribing_drops_the_channels_clients_but_not_self() {
        let mut directory = DirectoryCache::default();
        for (id, channel) in [(1, 5), (2, 5), (3, 6)] {
            directory.insert_client(
                parse_client(&row(&[
                    ("clid", &id.to_string()),
                    ("cid", &channel.to_string()),
                    ("client_nickname", &format!("n{id}")),
                    ("client_unique_identifier", &format!("u{id}")),
                ]))
                .unwrap(),
            );
        }
        assert!(directory.drop_channel_clients(5, 1));
        let ids: Vec<i32> = directory.snapshot().clients.iter().map(|c| c.id).collect();
        assert_eq!(ids, [1, 3]);
        assert!(!directory.drop_channel_clients(5, 1));
        assert!(!directory.client_departed(2));
    }

    #[test]
    fn deleting_a_channel_removes_every_descendant() {
        let mut directory = DirectoryCache::default();
        for (id, parent) in [(1, 0), (2, 1), (3, 2), (4, 0), (5, 0)] {
            assert!(
                directory.insert_channel(
                    parse_channel(&row(&[
                        ("cid", &id.to_string()),
                        ("pid", &parent.to_string()),
                    ]))
                    .expect("channel"),
                )
            );
        }
        directory.finish_welcome();
        assert!(apply_channel_notification(
            "notifychannelmoved",
            &row(&[("cid", "4"), ("cpid", "1")]),
            &mut directory,
        ));

        assert!(apply_channel_notification(
            "notifychanneldeleted",
            &row(&[("cid", "1")]),
            &mut directory,
        ));
        let snapshot = directory.snapshot();
        assert_eq!(
            snapshot
                .channels
                .iter()
                .map(|channel| channel.id)
                .collect::<Vec<_>>(),
            vec![5]
        );
        assert_eq!(
            directory.children.get(&0).map(Vec::as_slice),
            Some(&[5][..])
        );
    }

    #[test]
    fn channelclientlist_row_uses_the_channel_not_the_former_channel() {
        let client = parse_client(&row(&[
            ("clid", "7"),
            ("cid", "42"),
            ("client_nickname", "Alice"),
            ("client_unique_identifier", "uid"),
            ("client_servergroups", "6,9"),
            ("client_type", "0"),
        ]))
        .expect("client");

        assert_eq!(client.id, 7);
        assert_eq!(client.channel_id, 42);
        assert_eq!(client.server_groups, vec!["6", "9"]);
    }

    #[test]
    fn client_updates_preserve_fields_the_notification_omits() {
        let mut directory = DirectoryCache::default();
        assert!(
            directory.insert_client(
                parse_client(&row(&[
                    ("clid", "7"),
                    ("cid", "42"),
                    ("client_nickname", "Alice"),
                    ("client_unique_identifier", "uid"),
                    ("client_servergroups", "6,9"),
                    ("client_type", "0"),
                ]))
                .expect("client"),
            )
        );

        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_nickname", "Alicia")]),
                &mut directory,
            )
            .is_some()
        );
        let client = directory.client(7).expect("client");
        assert_eq!(client.nickname, "Alicia");
        assert_eq!(client.uid, "uid");
        assert_eq!(client.channel_id, 42);
        assert_eq!(client.server_groups, vec!["6", "9"]);
        assert_eq!(client.away, None);
        assert_eq!(client.input_muted, None);

        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_input_muted", "1")]),
                &mut directory,
            )
            .is_some()
        );
        let client = directory.client(7).expect("client");
        assert_eq!(client.input_muted, Some(true));
        assert_eq!(client.output_muted, None);
        assert_eq!(client.nickname, "Alicia");
        assert_eq!(client.channel_id, 42);

        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_input_muted", "0")]),
                &mut directory,
            )
            .is_some()
        );
        assert_eq!(
            directory.client(7).expect("client").input_muted,
            Some(false)
        );

        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_away", "1")]),
                &mut directory,
            )
            .is_some()
        );
        assert_eq!(directory.client(7).expect("client").away, Some(true));

        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_servergroups", "")]),
                &mut directory,
            )
            .is_some()
        );
        assert!(
            directory
                .client(7)
                .expect("client")
                .server_groups
                .is_empty()
        );

        assert!(
            apply_client_notification(
                "notifyservergroupclientadded",
                &row(&[("clid", "7"), ("sgid", "8")]),
                &mut directory,
            )
            .is_some()
        );
        assert!(
            apply_client_notification(
                "notifyservergroupclientadded",
                &row(&[("clid", "7"), ("sgid", "8")]),
                &mut directory,
            )
            .is_none()
        );
        assert_eq!(
            directory.client(7).expect("client").server_groups,
            vec!["8"]
        );
        assert!(
            apply_client_notification(
                "notifyservergroupclientdeleted",
                &row(&[("clid", "7"), ("sgid", "8")]),
                &mut directory,
            )
            .is_some()
        );
        assert!(
            directory
                .client(7)
                .expect("client")
                .server_groups
                .is_empty()
        );

        // A groups-only update leaves previously set flags alone.
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_servergroups", "6")]),
                &mut directory,
            )
            .is_some()
        );
        let client = directory.client(7).expect("client");
        assert_eq!(client.server_groups, vec!["6"]);
        assert_eq!(client.input_muted, Some(false));
        assert_eq!(client.away, Some(true));
    }

    #[test]
    fn snapshot_orders_channels_as_a_tree_and_clients_by_id() {
        let mut directory = DirectoryCache::default();
        for (id, parent, order) in [
            (6, 2, 5),
            (3, 0, 2),
            (5, 2, 0),
            (2, 0, 1),
            (7, 2, 6),
            (1, 0, 0),
        ] {
            assert!(
                directory.insert_channel(
                    parse_channel(&row(&[
                        ("cid", &id.to_string()),
                        ("pid", &parent.to_string()),
                        ("channel_order", &order.to_string()),
                    ]))
                    .expect("channel"),
                )
            );
        }
        for id in [9, 4, 7] {
            assert!(directory.insert_client(ClientInfo {
                id,
                nickname: format!("client-{id}"),
                uid: String::new(),
                channel_id: 1,
                r#type: 0,
                server_groups: Vec::new(),
                away: None,
                away_message: None,
                input_muted: None,
                output_muted: None,
                channel_commander: None,
                is_streaming: None,
                avatar_hash: None,
            }));
        }
        directory.finish_welcome();

        let snapshot = directory.snapshot();
        assert_eq!(
            snapshot
                .channels
                .iter()
                .map(|channel| channel.id)
                .collect::<Vec<_>>(),
            vec![1, 2, 5, 6, 7, 3]
        );
        assert_eq!(
            snapshot
                .clients
                .iter()
                .map(|client| client.id)
                .collect::<Vec<_>>(),
            vec![4, 7, 9]
        );
    }

    #[test]
    fn live_channel_creation_keeps_siblings_in_server_order() {
        let mut directory = DirectoryCache::default();
        for (id, order) in [(1, 0), (2, 1), (3, 2)] {
            assert!(
                directory.insert_channel(
                    parse_channel(&row(&[
                        ("cid", &id.to_string()),
                        ("pid", "0"),
                        ("channel_order", &order.to_string()),
                    ]))
                    .expect("channel"),
                )
            );
        }
        directory.finish_welcome();

        assert!(apply_channel_notification(
            "notifychannelcreated",
            &row(&[("cid", "4"), ("cpid", "0"), ("channel_order", "1"),]),
            &mut directory,
        ));
        let channels = directory.snapshot().channels;
        assert_eq!(
            channels
                .iter()
                .map(|channel| channel.id)
                .collect::<Vec<_>>(),
            vec![1, 4, 2, 3]
        );
        assert_eq!(
            channels
                .iter()
                .map(|channel| channel.order)
                .collect::<Vec<_>>(),
            vec![0, 1, 4, 2]
        );
    }

    #[test]
    fn directory_cache_rejects_entries_past_its_byte_budget() {
        let mut directory = DirectoryCache::default();
        let channel = ChannelInfo {
            id: 1,
            parent_id: 0,
            order: 0,
            name: String::new(),
            description: "x".repeat(MAX_DIRECTORY_BYTES),
            password_protected: None,
            max_clients: None,
            max_clients_limited: None,
            codec: None,
            icon_id: None,
        };

        assert!(!directory.insert_channel(channel));
        let snapshot = directory.snapshot();
        assert!(snapshot.channels.is_empty());
        assert!(snapshot.truncated);
    }

    #[test]
    fn channel_icons_keep_unsigned_signed_and_missing_ids() {
        for (wire, expected) in [
            ("0", Some(0)),
            ("4294967295", Some(u32::MAX)),
            ("-1", Some(u32::MAX)),
            ("-1285107717", Some(3009859579)),
            ("-2147483648", Some(2147483648)),
            ("18446744072424443899", Some(3009859579)),
            ("18446744071562067968", Some(2147483648)),
            ("4294967296", None),
            ("-2147483649", None),
            ("18446744071562067967", None),
            ("18446744073709551616", None),
            ("invalid", None),
        ] {
            let params = HashMap::from([
                ("cid".to_string(), "1".to_string()),
                ("channel_icon_id".to_string(), wire.to_string()),
            ]);
            assert_eq!(parse_channel(&params).expect("channel").icon_id, expected);
        }
        let params = HashMap::from([("cid".to_string(), "1".to_string())]);
        assert_eq!(parse_channel(&params).expect("channel").icon_id, None);
    }

    #[test]
    fn repeated_channel_creation_replaces_the_earlier_record() {
        let mut directory = DirectoryCache::default();
        directory.finish_welcome();
        let mut params = HashMap::from([
            ("cid".to_string(), "1".to_string()),
            ("cpid".to_string(), "0".to_string()),
            ("channel_name".to_string(), "before".to_string()),
            ("channel_icon_id".to_string(), "-1".to_string()),
        ]);
        assert!(apply_channel_notification(
            "notifychannelcreated",
            &params,
            &mut directory
        ));
        params.remove("channel_icon_id");
        params.insert("channel_name".to_string(), "after".to_string());
        assert!(apply_channel_notification(
            "notifychannelcreated",
            &params,
            &mut directory
        ));
        // JS: created twice, the later one replaces the earlier, starting
        // again from the server defaults.
        let channels = directory.snapshot().channels;
        assert_eq!(channels.len(), 1);
        assert_eq!(channels[0].name, "after");
        assert_eq!(channels[0].icon_id, Some(0));
        assert!(directory.inconsistent);
    }

    #[test]
    fn channel_icon_updates_preserve_omitted_values_and_clear_with_zero() {
        let mut directory = DirectoryCache::default();
        directory.finish_welcome();
        let mut params = HashMap::from([
            ("cid".to_string(), "1".to_string()),
            ("cpid".to_string(), "0".to_string()),
            ("channel_icon_id".to_string(), "-1".to_string()),
        ]);
        assert!(apply_channel_notification(
            "notifychannelcreated",
            &params,
            &mut directory
        ));
        assert_eq!(directory.snapshot().channels[0].icon_id, Some(u32::MAX));
        params.remove("channel_icon_id");
        assert!(!apply_channel_notification(
            "notifychanneledited",
            &params,
            &mut directory
        ));
        assert_eq!(directory.snapshot().channels[0].icon_id, Some(u32::MAX));
        params.insert("channel_icon_id".to_string(), "0".to_string());
        assert!(apply_channel_notification(
            "notifychanneledited",
            &params,
            &mut directory
        ));
        assert_eq!(directory.snapshot().channels[0].icon_id, Some(0));
        // The voice protocol's notifychanneledited sends the id sign-extended to 64 bits.
        params.insert(
            "channel_icon_id".to_string(),
            "18446744072424443899".to_string(),
        );
        assert!(apply_channel_notification(
            "notifychanneledited",
            &params,
            &mut directory
        ));
        assert_eq!(directory.snapshot().channels[0].icon_id, Some(3009859579));
    }

    #[test]
    fn client_is_streaming_parses_enter_and_updates_directory() {
        let map = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect()
        };
        let mut directory = DirectoryCache::default();
        let streaming = parse_client(&map(&[
            ("clid", "12"),
            ("cid", "3"),
            ("client_nickname", "Streamer"),
            ("client_is_streaming", "1"),
        ]))
        .expect("client parsed");
        assert_eq!(streaming.is_streaming, Some(true));
        assert!(directory.insert_client(streaming));

        let no_change = apply_client_notification(
            "notifyclientupdated",
            &map(&[("clid", "12"), ("client_is_streaming", "1")]),
            &mut directory,
        );
        assert!(no_change.is_none());

        let stopped = apply_client_notification(
            "notifyclientupdated",
            &map(&[("clid", "12"), ("client_is_streaming", "0")]),
            &mut directory,
        )
        .expect("is_streaming cleared");
        assert_eq!(stopped.is_streaming, Some(false));
        assert_eq!(directory.client(12).unwrap().is_streaming, Some(false));

        let absent_flag = parse_client(&map(&[("clid", "13"), ("cid", "3")]))
            .expect("client without flag parsed");
        assert_eq!(absent_flag.is_streaming, None);
    }

    #[test]
    fn parse_client_normalizes_avatar_hash_variants() {
        let with_hash = parse_client(&row(&[
            ("clid", "1"),
            ("cid", "1"),
            ("client_flag_avatar", "d41d8cd98f00b204e9800998ecf8427e"),
        ]))
        .expect("client");
        assert_eq!(
            with_hash.avatar_hash.as_deref(),
            Some("d41d8cd98f00b204e9800998ecf8427e")
        );

        let empty_hash = parse_client(&row(&[
            ("clid", "2"),
            ("cid", "1"),
            ("client_flag_avatar", ""),
        ]))
        .expect("client");
        assert_eq!(empty_hash.avatar_hash, None);

        let absent_hash = parse_client(&row(&[("clid", "3"), ("cid", "1")])).expect("client");
        assert_eq!(absent_hash.avatar_hash, None);
    }

    #[test]
    fn client_avatar_hash_updates_incrementally_and_preserves_when_omitted() {
        let mut directory = DirectoryCache::default();
        assert!(
            directory.insert_client(
                parse_client(&row(&[
                    ("clid", "7"),
                    ("cid", "1"),
                    ("client_nickname", "Alice"),
                ]))
                .expect("client"),
            )
        );
        assert_eq!(directory.client(7).unwrap().avatar_hash, None);

        // 1. 新增头像 hash
        let added = apply_client_notification(
            "notifyclientupdated",
            &row(&[("clid", "7"), ("client_flag_avatar", "hash_v1")]),
            &mut directory,
        )
        .expect("avatar added");
        assert_eq!(added.avatar_hash.as_deref(), Some("hash_v1"));
        assert_eq!(
            directory.client(7).unwrap().avatar_hash.as_deref(),
            Some("hash_v1")
        );

        // 2. 不带 client_flag_avatar 键的更新（如仅修改昵称/静音）保留原有 avatar_hash
        let renamed = apply_client_notification(
            "notifyclientupdated",
            &row(&[
                ("clid", "7"),
                ("client_nickname", "Alice2"),
                ("client_input_muted", "1"),
            ]),
            &mut directory,
        )
        .expect("client renamed");
        assert_eq!(renamed.nickname, "Alice2");
        assert_eq!(renamed.input_muted, Some(true));
        assert_eq!(renamed.avatar_hash.as_deref(), Some("hash_v1"));

        // 3. 相同 hash 重复下发不视为变更
        assert!(
            apply_client_notification(
                "notifyclientupdated",
                &row(&[("clid", "7"), ("client_flag_avatar", "hash_v1")]),
                &mut directory,
            )
            .is_none()
        );

        // 4. 变更 hash
        let changed = apply_client_notification(
            "notifyclientupdated",
            &row(&[("clid", "7"), ("client_flag_avatar", "hash_v2")]),
            &mut directory,
        )
        .expect("avatar changed");
        assert_eq!(changed.avatar_hash.as_deref(), Some("hash_v2"));

        // 5. 空值 client_flag_avatar= 显式清空为 None
        let cleared = apply_client_notification(
            "notifyclientupdated",
            &row(&[("clid", "7"), ("client_flag_avatar", "")]),
            &mut directory,
        )
        .expect("avatar cleared");
        assert_eq!(cleared.avatar_hash, None);
        assert_eq!(directory.client(7).unwrap().avatar_hash, None);
    }
}
