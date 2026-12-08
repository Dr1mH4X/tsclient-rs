//! 服务端频道树与在线客户端名册视图 —— 对齐 `teamspeak-js/src/client/view.ts` 与 `core/api/parse.ts`

use std::collections::{HashMap, HashSet};

use tokio::sync::oneshot;

use crate::errors::Error;
use crate::helpers::parse_u64;
use crate::types::{ChannelInfo, ClientChanges, ClientInfo, Patch, ViewStatus};

/// 视图与名册状态容器，统一管理频道树、客户端名册、状态机、版本号与就绪等待者。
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

    /// 变更路径 #7：发起新连接，清空上次连接留下的状态并进入 `Loading`。
    pub(crate) fn reset(&mut self) {
        self.clients.clear();
        self.welcome_rows.clear();
        self.channels.clear();
        self.children.clear();
        self.inconsistent = false;
        self.self_clid = 0;
        self.ended_by = None;
        self.status = ViewStatus::Loading;
        self.bump();
    }

    /// 欢迎流阶段收集 `channellist` 行；完成前不暴露频道树。
    pub(crate) fn collect_channel(&mut self, channel: ChannelInfo) {
        if self.status == ViewStatus::Loading {
            self.welcome_rows.push(channel);
        }
    }

    /// 收到 `channellistfinished`：构建频道树，切入 `Live`，唤醒所有就绪等待者。
    pub(crate) fn finish(&mut self) -> Option<u64> {
        if self.status != ViewStatus::Loading {
            return None;
        }
        let rows = std::mem::take(&mut self.welcome_rows);
        self.build_channel_tree(rows);
        self.status = ViewStatus::Live;
        self.bump();
        self.announced = self.revision;
        for (_, tx) in self.waiters.drain(..) {
            let _ = tx.send(Ok(()));
        }
        Some(self.revision)
    }

    /// 报告视图是否推进；`Empty` 与 `Loading` 阶段保持静默，确保 `ViewReady` 前不发 `ViewChanged`。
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

    /// 连接结束：切入 `Stale` 保留最后数据，唤醒所有等待者返回断线原因。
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

    // ---- 7 条名册写入路径（除 reset 外其余 6 条在此） ----------------------------

    /// 变更路径 #1：`notifycliententerview` 插入或替换客户端记录。
    pub(crate) fn enter_client(&mut self, client: ClientInfo) {
        self.clients.insert(client.id, client);
        self.bump();
    }

    /// 变更路径 #2：`notifyclientmoved` 更新已知客户端频道，返回移动前频道 id（用于 TS3 回填 `from_channel_id`）。
    pub(crate) fn move_client(&mut self, id: i32, channel_id: u64) -> Option<u64> {
        let existing = self.clients.get_mut(&id)?;
        let previous_channel_id = existing.channel_id;
        existing.channel_id = channel_id;
        self.bump();
        Some(previous_channel_id)
    }

    /// 变更路径 #3：`notifyclientupdated` 仅更新已知客户端；不在名册中则不插入、不推进 revision。
    pub(crate) fn update_client(&mut self, id: i32, changes: &ClientChanges) -> Option<ClientInfo> {
        let existing = self.clients.get(&id)?;
        let next = apply_client_changes(existing, changes);
        self.clients.insert(id, next.clone());
        self.bump();
        Some(next)
    }

    /// 变更路径 #4：`notifyclientchannelgroupchanged` 仅在目标频道等于当前频道时更新频道组。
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

    /// 变更路径 #5：`notifyclientleftview` 从名册移除客户端并返回离开前记录。
    pub(crate) fn leave_client(&mut self, id: i32) -> Option<ClientInfo> {
        let removed = self.clients.remove(&id)?;
        self.bump();
        Some(removed)
    }

    /// 变更路径 #6：`notifychannelunsubscribed` 移除该频道下除本端外的所有客户端。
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

    // ---- 视图只读查询 -----------------------------------------------------------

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

    // ---- 频道树维护（对齐 JS `ChannelTree`） -------------------------------------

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

    fn edit_channel(
        &mut self,
        id: u64,
        after: Option<u64>,
        update: impl FnOnce(&mut ChannelInfo) -> bool,
    ) -> bool {
        let Some(current) = self.channels.get(&id) else {
            self.inconsistent = true;
            self.bump();
            return false;
        };
        let parent_id = current.parent_id;
        let mut next = current.clone();
        let mut changed = update(&mut next);
        if changed {
            next.parent_id = parent_id;
            self.channels.insert(id, next);
        }
        if let Some(after) = after {
            let before = self.children.get(&parent_id).cloned();
            self.detach(id);
            self.attach(parent_id, id, Some(after));
            changed |= self.children.get(&parent_id) != before.as_ref();
        }
        self.bump();
        changed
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

// ---- 频道行与频道事件解析 -----------------------------------------------------

/// 解析单条 `channellist` 行。
pub fn parse_channel(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    let id = parse_u64(params.get("cid")?);
    if id == 0 {
        return None;
    }
    let parent_id = params
        .get("pid")
        .or_else(|| params.get("cpid"))
        .map(|value| parse_u64(value))
        .unwrap_or(0);
    Some(parse_channel_fields(id, parent_id, params))
}

/// 解析单条 `channelinfo` 行（`channelinfo` 省略 `cid`，由调用方传入）。
pub fn parse_channel_info(id: u64, params: &HashMap<String, String>) -> ChannelInfo {
    let parent_id = params
        .get("pid")
        .or_else(|| params.get("cpid"))
        .map(|value| parse_u64(value))
        .unwrap_or(0);
    parse_channel_fields(id, parent_id, params)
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
    let parent_id = match row.get("pid").map(|value| parse_u64(value)) {
        Some(pid) if pid != 0 => pid,
        _ => row
            .get("cpid")
            .map(|value| parse_u64(value))
            .unwrap_or(0),
    };
    Some(parse_channel_fields(id, parent_id, &row))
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
        password_protected: parse_bool_strict(params.get("channel_flag_password")),
        max_clients: params
            .get("channel_maxclients")
            .and_then(|value| value.parse::<u16>().ok()),
        max_clients_limited: parse_bool_strict(params.get("channel_flag_maxclients_unlimited"))
            .map(|unlimited| !unlimited),
        codec: params
            .get("channel_codec")
            .and_then(|value| value.parse::<i32>().ok()),
        icon_id: params
            .get("channel_icon_id")
            .and_then(|value| parse_icon_id(value)),
    }
}

/// 将 4 类频道生命周期通知应用到处于 `Live` 状态的 `ViewStore`。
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
            view.inconsistent = true;
            view.bump();
        }
        return false;
    }

    match name {
        "notifychannelcreated" => {
            let Some(channel) = parse_created_channel(params) else {
                return false;
            };
            let after = params
                .get("channel_order")
                .map(|value| parse_u64(value));
            view.create_channel(channel, after)
        }
        "notifychanneledited" => {
            if params.get("reasonid").map(String::as_str) == Some("9")
                && !params.contains_key("invokerid")
            {
                return false;
            }
            let after = params
                .get("channel_order")
                .map(|value| parse_u64(value));
            view.edit_channel(id, after, |current| {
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
                if let Some(value) = parse_bool_strict(params.get("channel_flag_password")) {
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
                if let Some(value) =
                    parse_bool_strict(params.get("channel_flag_maxclients_unlimited"))
                {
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
            view.move_channel(id, parent_id, after)
        }
        "notifychanneldeleted" => view.remove_channel(id),
        _ => false,
    }
}

// ---- 客户端行、差量解析与合并（对齐 JS `parseClient` / `parseClientChanges` / `applyClientChanges`） ----

/// 从 `clientlist` 行或 `notifycliententerview` 行解析完整 [`ClientInfo`]；`clid` 缺失或为 0 返回 `None`。
pub fn parse_client(params: &HashMap<String, String>) -> Option<ClientInfo> {
    let id = parse_client_id(params)?;
    let base = ClientInfo {
        id,
        ..ClientInfo::default()
    };
    let changes = parse_client_changes(params);
    Some(apply_client_changes(&base, &changes))
}

/// 仅解析行中实际出现的客户端属性键为 [`ClientChanges`]；支持清空的字段在置空/置 0 时产出 [`Patch::Clear`]。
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
        c.icon_id = match parse_client_icon_id(v) {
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

/// 不可变地将 [`ClientChanges`] 合并到 [`ClientInfo`]，返回新记录。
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

// ---- 解析辅助函数 -------------------------------------------------------------

/// 频道与服务器图标解析：保留明确的 `0` 为 `Some(0)`，兼容有符号 32 位与 64 位符号扩展形式。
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

/// 客户端图标解析：0 与非法值视作无图标（`None`），对齐 JS `parseIconID`。
fn parse_client_icon_id(value: &str) -> Option<u32> {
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

fn parse_flag(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    match value.parse::<f64>() {
        Ok(v) if !v.is_nan() => v != 0.0,
        _ => false,
    }
}

fn parse_bool_strict(value: Option<&String>) -> Option<bool> {
    match value.map(String::as_str) {
        Some("0") => Some(false),
        Some("1") => Some(true),
        _ => None,
    }
}

fn parse_server_groups(value: &str) -> Vec<u64> {
    if value.is_empty() {
        return Vec::new();
    }
    value
        .split(',')
        .filter_map(|token| {
            if token.is_empty()
                || token.len() > 20
                || !token.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            token.parse::<u64>().ok()
        })
        .collect()
}

/// 解析多单位 Unix 时间戳（秒 / 毫秒 / 微秒 / 纳秒）为 epoch 毫秒，对齐 JS `date()`。
fn parse_timestamp_ms(raw: &str) -> Option<i64> {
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
mod tests {
    use super::*;

    fn row(values: &[(&str, &str)]) -> HashMap<String, String> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    fn tree_row(channel: u64, parent: u64, order: u64) -> HashMap<String, String> {
        row(&[
            ("cid", &channel.to_string()),
            ("cpid", &parent.to_string()),
            ("channel_order", &order.to_string()),
            ("channel_name", &format!("c{channel}")),
        ])
    }

    fn tree_from(rows: &[(u64, u64, u64)]) -> ViewStore {
        let mut view = ViewStore::default();
        view.reset();
        for &(channel, parent, order) in rows {
            view.collect_channel(parse_channel(&tree_row(channel, parent, order)).unwrap());
        }
        view.finish();
        view
    }

    fn start_tree() -> ViewStore {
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

    fn shape(view: &ViewStore) -> Vec<String> {
        view.channels()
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

    fn apply(view: &mut ViewStore, name: &str, params: HashMap<String, String>) {
        apply_channel_notification(name, &params, view);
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
    fn view_lifecycle_status_revision_and_loading_silence() {
        let mut view = ViewStore::default();
        assert_eq!(view.status(), ViewStatus::Empty);
        assert_eq!(view.revision(), 0);
        assert_eq!(view.announce(), None);

        view.reset();
        assert_eq!(view.status(), ViewStatus::Loading);
        assert!(view.revision() > 0);
        // Loading 阶段 announce() 必须静默。
        assert_eq!(view.announce(), None);

        view.collect_channel(parse_channel(&tree_row(1, 0, 0)).unwrap());
        // 欢迎完成前不暴露频道树。
        assert!(view.channels().is_empty());
        assert_eq!(view.announce(), None);

        view.enter_client(parse_client(&row(&[("clid", "5"), ("ctid", "1")] )).unwrap());
        assert_eq!(view.announce(), None);

        let ready_rev = view.finish().expect("finish produces revision");
        assert_eq!(view.status(), ViewStatus::Live);
        assert_eq!(view.revision(), ready_rev);
        assert_eq!(view.channels().len(), 1);
        // finish 已对齐 announced，紧接着 announce() 返回 None。
        assert_eq!(view.announce(), None);
        // 重复 finish 返回 None。
        assert_eq!(view.finish(), None);

        // Live 期间修改名册会推进 revision 并可 announce。
        view.enter_client(parse_client(&row(&[("clid", "6"), ("ctid", "1")])).unwrap());
        let changed_rev = view.announce().expect("viewChanged revision");
        assert!(changed_rev > ready_rev);
        assert_eq!(view.announce(), None);

        // 断线切入 Stale，保留最后数据并可 announce。
        view.end(None);
        assert_eq!(view.status(), ViewStatus::Stale);
        assert_eq!(view.channels().len(), 1);
        assert_eq!(view.clients().len(), 2);
        let stale_rev = view.announce().expect("stale viewChanged");
        assert!(stale_rev > changed_rev);

        // 下次 connect 触发 reset，revision 单调递增不回退，清空数据并恢复静默。
        view.reset();
        assert_eq!(view.status(), ViewStatus::Loading);
        assert!(view.revision() > stale_rev);
        assert!(view.channels().is_empty());
        assert!(view.clients().is_empty());
        assert_eq!(view.announce(), None);
    }

    #[test]
    fn channel_events_wait_for_live_and_default_missing_parent() {
        let r = row(&[("cid", "42"), ("channel_name", "Lobby")]);
        let mut view = ViewStore::default();
        view.reset();
        assert!(!apply_channel_notification("notifychannelcreated", &r, &mut view));
        assert!(view.channels().is_empty());

        view.finish();
        assert!(apply_channel_notification("notifychannelcreated", &r, &mut view));
        let channels = view.channels();
        assert_eq!(channels.len(), 1);
        assert_eq!((channels[0].id, channels[0].parent_id), (42, 0));
        assert_eq!(channels[0].password_protected, Some(false));
        assert_eq!(channels[0].max_clients_limited, Some(false));
        assert_eq!(channels[0].codec, Some(4));
        assert_eq!(channels[0].icon_id, Some(0));
        assert!(view.inconsistent());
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
        assert!(!tree.inconsistent());
        assert_eq!(
            tree.path(6).iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![2, 6]
        );
        assert!(tree.path(99).is_empty());
        assert_eq!(
            tree.children(2).iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![5, 6, 7]
        );
    }

    #[test]
    fn tree_from_orders_a_long_chain_of_siblings_without_recursing() {
        let rows: Vec<(u64, u64, u64)> = (0..50_000u64).rev().map(|i| (i + 1, 0, i)).collect();
        let tree = tree_from(&rows);
        assert!(!tree.inconsistent());
        let ids: Vec<u64> = tree.channels().iter().map(|c| c.id).collect();
        assert_eq!(ids, (1..=50_000u64).collect::<Vec<_>>());
    }

    #[test]
    fn tree_from_keeps_what_cannot_be_a_tree_and_says_so() {
        let bad = tree_from(&[(1, 0, 9), (2, 8, 0), (3, 4, 0), (4, 3, 0)]);
        assert!(bad.inconsistent());
        let channels = bad.channels();
        assert_eq!(channels.len(), 4);
        assert_eq!(bad.channel(3).unwrap().parent_id, 0);
        assert_eq!(bad.channel(4).unwrap().parent_id, 3);
        assert!(tree_from(&[(1, 0, 0), (1, 0, 0)]).inconsistent());
        assert!(tree_from(&[(1, 0, 0), (2, 0, 0)]).inconsistent());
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
        type Case = (
            &'static str,
            &'static str,
            HashMap<String, String>,
            Vec<&'static str>,
        );
        let cases: Vec<Case> = vec![
            (
                "create after last",
                "notifychannelcreated",
                created(8, 0, Some(4)),
                vec![
                    "1<0:0", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3", "8<0:4",
                ],
            ),
            (
                "create after 1",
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
                "create under parent",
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
                "move with children",
                "notifychannelmoved",
                moved(2, 4, 0),
                vec![
                    "1<0:0", "3<0:1", "4<0:3", "2<4:0", "5<2:0", "6<2:5", "7<2:6",
                ],
            ),
            (
                "edit order within parent",
                "notifychanneledited",
                edited_order(1, 3),
                vec![
                    "2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "1<0:3", "4<0:1",
                ],
            ),
            (
                "edit order to first",
                "notifychanneledited",
                edited_order(4, 0),
                vec![
                    "4<0:0", "1<0:4", "2<0:1", "5<2:0", "6<2:5", "7<2:6", "3<0:2",
                ],
            ),
            (
                "delete middle",
                "notifychanneldeleted",
                row(&[("cid", "6")]),
                vec!["1<0:0", "2<0:1", "5<2:0", "7<2:5", "3<0:2", "4<0:3"],
            ),
            (
                "delete first",
                "notifychanneldeleted",
                row(&[("cid", "1")]),
                vec!["2<0:0", "5<2:0", "6<2:5", "7<2:6", "3<0:2", "4<0:3"],
            ),
        ];
        for (case, name, params, expected) in cases {
            let mut tree = start_tree();
            apply(&mut tree, name, params);
            assert_eq!(shape(&tree), expected, "{case}");
            assert!(!tree.inconsistent(), "{case}");
        }
    }

    #[test]
    fn tree_keeps_unplaceable_and_removes_orphans() {
        let mut bad_order = start_tree();
        apply(&mut bad_order, "notifychannelmoved", moved(5, 4, 99));
        assert_eq!(
            shape(&bad_order),
            [
                "1<0:0", "2<0:1", "6<2:0", "7<2:6", "3<0:2", "4<0:3", "5<4:0"
            ]
        );
        assert!(bad_order.inconsistent());

        let mut looped = start_tree();
        apply(&mut looped, "notifychannelmoved", moved(2, 6, 0));
        assert!(looped.inconsistent());
        assert_eq!(looped.channel(2).unwrap().parent_id, 0);

        let mut orphans = start_tree();
        apply(&mut orphans, "notifychanneldeleted", row(&[("cid", "2")]));
        assert!(orphans.inconsistent());
        assert!(orphans.channel(5).is_none());
        assert_eq!(orphans.channels().len(), 3);
    }

    #[test]
    fn unsubscribing_drops_channel_clients_but_keeps_self() {
        let mut view = ViewStore::default();
        view.reset();
        view.set_self_id(1);
        for (id, channel) in [(1, 5), (2, 5), (3, 6)] {
            view.enter_client(
                parse_client(&row(&[
                    ("clid", &id.to_string()),
                    ("cid", &channel.to_string()),
                    ("client_nickname", &format!("n{id}")),
                    ("client_unique_identifier", &format!("u{id}")),
                ]))
                .unwrap(),
            );
        }
        assert!(view.drop_channel(5));
        let ids: Vec<i32> = view.clients().iter().map(|c| c.id).collect();
        assert_eq!(ids, [1, 3]);
        assert_eq!(
            view.clients_in(5).iter().map(|c| c.id).collect::<Vec<_>>(),
            [1]
        );
        assert!(!view.drop_channel(5));
    }

    #[test]
    fn parse_client_all_fields_and_clear_semantics() {
        let full = parse_client(&row(&[
            ("clid", "40"),
            ("ctid", "3"),
            ("client_nickname", "Alice"),
            ("client_type", "0"),
            ("client_database_id", "12"),
            ("client_unique_identifier", "uid40"),
            ("client_servergroups", "6,8,bad"),
            ("client_away", "1"),
            ("client_away_message", "brb"),
            ("client_is_recording", "1"),
            ("client_is_talker", "0"),
            ("client_channel_group_id", "8"),
            ("client_channel_group_inherited_channel_id", "2"),
            ("client_created", "1700000000"),
            ("client_lastconnected", "1700001000000"),
            ("client_idle_time", "4500"),
            ("client_input_muted", "1"),
            ("client_output_muted", "0"),
            ("client_outputonly_muted", "1"),
            ("client_input_hardware", "1"),
            ("client_output_hardware", "1"),
            ("client_is_channel_commander", "1"),
            ("client_is_priority_speaker", "0"),
            ("client_talk_power", "75"),
            ("client_talk_request", "1700002000"),
            ("client_talk_request_msg", "please"),
            ("client_description", "hello"),
            ("client_meta_data", "meta"),
            ("client_flag_avatar", "md5hash"),
            ("client_icon_id", "-1285107717"),
            ("client_nickname_phonetic", "ah-lees"),
            ("client_unread_messages", "2"),
            ("client_needed_serverquery_view_power", "75"),
            ("client_country", "DE"),
            ("client_version", "6.0.0"),
            ("client_platform", "Linux"),
            ("connection_client_ip", "127.0.0.1"),
            ("client_badges", "badges"),
            ("client_signed_badges", "signed"),
            ("client_myteamspeak_id", "myts"),
            ("client_myteamspeak_avatar", "myavatar"),
            ("client_integrations", "int"),
            ("client_user_tag", "tag"),
            ("client_is_streaming", "1"),
        ]))
        .expect("client");

        assert_eq!(full.id, 40);
        assert_eq!(full.channel_id, 3);
        assert_eq!(full.database_id, 12);
        assert_eq!(full.uid.as_deref(), Some("uid40"));
        assert_eq!(full.server_groups.as_deref(), Some(&[6, 8][..]));
        assert_eq!(full.away, Some(true));
        assert_eq!(full.away_message.as_deref(), Some("brb"));
        assert_eq!(full.is_recording, Some(true));
        assert_eq!(full.is_talker, Some(false));
        assert_eq!(full.channel_group_id, Some(8));
        assert_eq!(full.channel_group_inherited_channel_id, Some(2));
        assert_eq!(full.created_at_ms, Some(1_700_000_000_000));
        assert_eq!(full.last_connected_at_ms, Some(1_700_001_000_000));
        assert_eq!(full.idle_time_ms, Some(4500));
        assert_eq!(full.input_muted, Some(true));
        assert_eq!(full.output_muted, Some(false));
        assert_eq!(full.output_only_muted, Some(true));
        assert_eq!(full.input_hardware, Some(true));
        assert_eq!(full.output_hardware, Some(true));
        assert_eq!(full.channel_commander, Some(true));
        assert_eq!(full.is_priority_speaker, Some(false));
        assert_eq!(full.talk_power, Some(75));
        assert_eq!(full.is_requesting_talk, Some(true));
        assert_eq!(full.talk_requested_at_ms, Some(1_700_002_000_000));
        assert_eq!(full.talk_request_message.as_deref(), Some("please"));
        assert_eq!(full.description.as_deref(), Some("hello"));
        assert_eq!(full.meta_data.as_deref(), Some("meta"));
        assert_eq!(full.avatar_hash.as_deref(), Some("md5hash"));
        assert_eq!(full.icon_id, Some(3_009_859_579));
        assert_eq!(full.nickname_phonetic.as_deref(), Some("ah-lees"));
        assert_eq!(full.unread_messages, Some(2));
        assert_eq!(full.needed_serverquery_view_power, Some(75));
        assert_eq!(full.country.as_deref(), Some("DE"));
        assert_eq!(full.version.as_deref(), Some("6.0.0"));
        assert_eq!(full.platform.as_deref(), Some("Linux"));
        assert_eq!(full.ip.as_deref(), Some("127.0.0.1"));
        assert_eq!(full.badges.as_deref(), Some("badges"));
        assert_eq!(full.signed_badges.as_deref(), Some("signed"));
        assert_eq!(full.myteamspeak_id.as_deref(), Some("myts"));
        assert_eq!(full.myteamspeak_avatar.as_deref(), Some("myavatar"));
        assert_eq!(full.integrations.as_deref(), Some("int"));
        assert_eq!(full.user_tag.as_deref(), Some("tag"));
        assert_eq!(full.is_streaming, Some(true));

        // 显式清空 icon_id=0、avatar=""、talk_request=0。
        let clear = parse_client_changes(&row(&[
            ("clid", "40"),
            ("client_icon_id", "0"),
            ("client_flag_avatar", ""),
            ("client_talk_request", "0"),
            ("client_servergroups", ""),
        ]));
        assert_eq!(clear.icon_id, Patch::Clear);
        assert_eq!(clear.avatar_hash, Patch::Clear);
        assert_eq!(clear.is_requesting_talk, Patch::Set(false));
        assert_eq!(clear.talk_requested_at_ms, Patch::Clear);
        assert_eq!(clear.server_groups, Patch::Set(Vec::new()));
        assert_eq!(clear.description, Patch::Unchanged);

        let cleared = apply_client_changes(&full, &clear);
        assert_eq!(cleared.icon_id, None);
        assert_eq!(cleared.avatar_hash, None);
        assert_eq!(cleared.is_requesting_talk, Some(false));
        assert_eq!(cleared.talk_requested_at_ms, None);
        assert_eq!(cleared.server_groups, Some(Vec::new()));
        // 未出现在变更里的字段保持原值。
        assert_eq!(cleared.description.as_deref(), Some("hello"));
        assert_eq!(cleared.talk_power, Some(75));
    }

    #[test]
    fn parse_client_rejects_zero_or_invalid_clid() {
        assert!(parse_client(&row(&[("clid", "0"), ("ctid", "1")])).is_none());
        assert!(parse_client(&row(&[("ctid", "1")])).is_none());
        assert!(parse_client(&row(&[("clid", "70000"), ("ctid", "1")])).is_none());
        assert!(parse_client(&row(&[("clid", "-1"), ("ctid", "1")])).is_none());
    }

    #[test]
    fn unknown_client_update_does_not_insert_or_bump_revision() {
        let mut view = ViewStore::default();
        view.reset();
        view.finish();
        let before = view.revision();
        let changes = parse_client_changes(&row(&[("clid", "77"), ("client_nickname", "ghost")]));
        assert!(view.update_client(77, &changes).is_none());
        assert!(view.client(77).is_none());
        assert_eq!(view.revision(), before);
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
    }
}
