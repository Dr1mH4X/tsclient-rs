//! Immutable channel tree with exact TeamSpeak sibling ordering
//! — mirrors `teamspeak-js/src/core/channel-tree.ts`.

use std::collections::{HashMap, HashSet};

use crate::client::view::parse::{apply_channel_changes, build_created_channel};
use crate::core::command::ids::ChannelID;
use crate::core::types::{
    ChannelChanges, ChannelCreatedEvent, ChannelDeletedEvent, ChannelEditedEvent,
    ChannelInfo, ChannelMovedEvent,
};

const TOP: ChannelID = 0;

struct Draft {
    channels: HashMap<ChannelID, ChannelInfo>,
    kids: HashMap<ChannelID, Vec<ChannelID>>,
    consistent: bool,
}

/// Immutable channel tree preserving TeamSpeak sibling order (`order` = previous sibling ID).
///
/// Mirrors `teamspeak-js`'s `ChannelTree`: `apply_created`, `apply_edited`,
/// `apply_moved`, and `apply_deleted` each return the updated tree without mutating `self`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelTree {
    channels: HashMap<ChannelID, ChannelInfo>,
    kids: HashMap<ChannelID, Vec<ChannelID>>,
    consistent: bool,
}

impl Default for ChannelTree {
    fn default() -> Self {
        Self::new()
    }
}

impl ChannelTree {
    /// Create an empty, consistent tree.
    pub fn new() -> Self {
        Self {
            channels: HashMap::new(),
            kids: HashMap::new(),
            consistent: true,
        }
    }

    /// Build a tree from an arbitrary channel list (e.g. `channellist` or `list_channels`).
    pub fn from_channels<I>(channels: I) -> Self
    where
        I: IntoIterator<Item = ChannelInfo>,
    {
        let mut draft = Draft {
            channels: HashMap::new(),
            kids: HashMap::new(),
            consistent: true,
        };
        let mut rows: Vec<ChannelInfo> = Vec::new();
        for channel in channels {
            if channel.id == TOP {
                draft.consistent = false;
                continue;
            }
            if draft.channels.contains_key(&channel.id) {
                draft.consistent = false;
                if let Some(slot) = rows.iter_mut().find(|r| r.id == channel.id) {
                    *slot = channel.clone();
                }
            } else {
                rows.push(channel.clone());
            }
            draft.channels.insert(channel.id, channel);
        }

        let mut by_parent: HashMap<ChannelID, Vec<ChannelInfo>> = HashMap::new();
        for channel in &rows {
            let mut parent = channel.parent_id;
            if parent != TOP && (parent == channel.id || !draft.channels.contains_key(&parent)) {
                draft.consistent = false;
                parent = TOP;
                if let Some(entry) = draft.channels.get_mut(&channel.id) {
                    entry.parent_id = TOP;
                }
            }
            by_parent.entry(parent).or_default().push(channel.clone());
        }
        for (parent, siblings) in by_parent {
            let sorted = sort_siblings(&siblings, &mut draft);
            draft.kids.insert(parent, sorted);
        }

        // Lift unreachable cycles to top level in input order.
        let mut reachable = HashSet::new();
        mark_reachable(&draft.kids, TOP, &mut reachable);
        for row in &rows {
            if reachable.contains(&row.id) {
                continue;
            }
            draft.consistent = false;
            let old_parent = draft.channels[&row.id].parent_id;
            if let Some(old) = draft.kids.get_mut(&old_parent) {
                old.retain(|&id| id != row.id);
            }
            draft.kids.entry(TOP).or_default().push(row.id);
            if let Some(entry) = draft.channels.get_mut(&row.id) {
                entry.parent_id = TOP;
            }
            reachable.insert(row.id);
            mark_reachable(&draft.kids, row.id, &mut reachable);
        }

        let parents: Vec<ChannelID> = draft.kids.keys().copied().collect();
        for parent in parents {
            let is_empty = draft.kids.get(&parent).is_none_or(Vec::is_empty);
            if is_empty {
                draft.kids.remove(&parent);
            } else if let Some(list) = draft.kids.get(&parent).cloned() {
                settle(&mut draft, &list);
            }
        }

        Self::from_draft(draft)
    }

    fn from_draft(draft: Draft) -> Self {
        Self {
            channels: draft.channels,
            kids: draft.kids,
            consistent: draft.consistent,
        }
    }

    /// Number of channels in the tree.
    pub fn size(&self) -> usize {
        self.channels.len()
    }

    /// Whether the tree is empty.
    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    /// Whether every row and event so far was placed without inconsistency.
    pub fn consistent(&self) -> bool {
        self.consistent
    }

    /// Look up a channel by ID.
    pub fn get(&self, id: ChannelID) -> Option<&ChannelInfo> {
        self.channels.get(&id)
    }

    /// Return direct children of `parent` (`None` or `Some(0)` = top-level) in sibling order.
    pub fn children(&self, parent: Option<ChannelID>) -> Vec<ChannelInfo> {
        let parent_id = parent.unwrap_or(TOP);
        self.kids
            .get(&parent_id)
            .map(|ids| {
                ids.iter()
                    .filter_map(|id| self.channels.get(id).cloned())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Return the channel and its ancestors, root first, ending with `id`.
    pub fn path(&self, id: ChannelID) -> Vec<ChannelInfo> {
        let mut out = Vec::new();
        let mut cursor = self.channels.get(&id);
        while let Some(channel) = cursor {
            if out.len() > self.channels.len() {
                break;
            }
            out.push(channel.clone());
            cursor = self.channels.get(&channel.parent_id);
        }
        out.reverse();
        out
    }

    /// Return all channels as a map reference.
    pub fn channels(&self) -> &HashMap<ChannelID, ChannelInfo> {
        &self.channels
    }

    /// Return a new tree after applying a [`ChannelCreatedEvent`].
    pub fn apply_created(&self, event: &ChannelCreatedEvent) -> Self {
        self.change(event.channel_id, |draft| create(draft, event))
    }

    /// Return a new tree after applying a [`ChannelEditedEvent`].
    pub fn apply_edited(&self, event: &ChannelEditedEvent) -> Self {
        self.change(event.channel_id, |draft| edit(draft, event))
    }

    /// Return a new tree after applying a [`ChannelMovedEvent`].
    pub fn apply_moved(&self, event: &ChannelMovedEvent) -> Self {
        self.change(event.channel_id, |draft| move_channel(draft, event))
    }

    /// Return a new tree after applying a [`ChannelDeletedEvent`].
    pub fn apply_deleted(&self, event: &ChannelDeletedEvent) -> Self {
        self.change(event.channel_id, |draft| remove(draft, event.channel_id))
    }

    fn change<F: FnOnce(&mut Draft)>(&self, channel_id: ChannelID, f: F) -> Self {
        let mut draft = Draft {
            channels: self.channels.clone(),
            kids: self.kids.clone(),
            consistent: self.consistent,
        };
        if channel_id == TOP {
            draft.consistent = false;
        } else {
            f(&mut draft);
        }
        Self::from_draft(draft)
    }
}

fn mark_reachable(
    kids: &HashMap<ChannelID, Vec<ChannelID>>,
    start: ChannelID,
    reachable: &mut HashSet<ChannelID>,
) {
    let mut stack = vec![start];
    while let Some(parent) = stack.pop() {
        if let Some(children) = kids.get(&parent) {
            for &id in children {
                if reachable.insert(id) {
                    stack.push(id);
                }
            }
        }
    }
}

fn sort_siblings(siblings: &[ChannelInfo], draft: &mut Draft) -> Vec<ChannelID> {
    let ids: HashSet<ChannelID> = siblings.iter().map(|c| c.id).collect();
    let mut after: HashMap<ChannelID, Vec<&ChannelInfo>> = HashMap::new();
    for channel in siblings {
        let named = channel.order != TOP && ids.contains(&channel.order);
        if channel.order != TOP && !named {
            draft.consistent = false;
        }
        let key = if named { channel.order } else { TOP };
        after.entry(key).or_default().push(channel);
    }

    let mut out = Vec::with_capacity(siblings.len());
    let mut seen = HashSet::with_capacity(siblings.len());

    let follow = |start: ChannelID,
                  after: &HashMap<ChannelID, Vec<&ChannelInfo>>,
                  seen: &mut HashSet<ChannelID>,
                  out: &mut Vec<ChannelID>,
                  consistent: &mut bool| {
        let mut stack: Vec<(ChannelID, usize)> = vec![(start, 0)];
        if after.get(&start).is_some_and(|l| l.len() > 1) {
            *consistent = false;
        }
        while let Some((from, idx)) = stack.last_mut() {
            let list = after.get(from);
            let next_ch = list.and_then(|l| l.get(*idx)).copied();
            *idx += 1;
            match next_ch {
                None => {
                    stack.pop();
                }
                Some(ch) => {
                    if seen.insert(ch.id) {
                        out.push(ch.id);
                        if after.get(&ch.id).is_some_and(|l| l.len() > 1) {
                            *consistent = false;
                        }
                        stack.push((ch.id, 0));
                    }
                }
            }
        }
    };

    follow(TOP, &after, &mut seen, &mut out, &mut draft.consistent);
    for channel in siblings {
        if seen.contains(&channel.id) {
            continue;
        }
        draft.consistent = false;
        seen.insert(channel.id);
        out.push(channel.id);
        follow(
            channel.id,
            &after,
            &mut seen,
            &mut out,
            &mut draft.consistent,
        );
    }
    out
}

fn settle(draft: &mut Draft, list: &[ChannelID]) {
    for (index, &id) in list.iter().enumerate() {
        let order = if index == 0 { TOP } else { list[index - 1] };
        if let Some(channel) = draft.channels.get_mut(&id) {
            if channel.order != order {
                channel.order = order;
            }
        }
    }
}

fn insert(draft: &mut Draft, parent: ChannelID, id: ChannelID, after: Option<ChannelID>) {
    let mut list = draft.kids.get(&parent).cloned().unwrap_or_default();
    let at = if after == Some(TOP) {
        0
    } else if let Some(prev) = after {
        if let Some(idx) = list.iter().position(|&x| x == prev) {
            idx + 1
        } else {
            draft.consistent = false;
            list.len()
        }
    } else {
        draft.consistent = false;
        list.len()
    };
    list.insert(at, id);
    settle(draft, &list);
    draft.kids.insert(parent, list);
}

fn detach(draft: &mut Draft, id: ChannelID) {
    let Some(parent_id) = draft.channels.get(&id).map(|c| c.parent_id) else {
        return;
    };
    let Some(list) = draft.kids.get(&parent_id).cloned() else {
        return;
    };
    let next: Vec<ChannelID> = list.into_iter().filter(|&s| s != id).collect();
    if next.is_empty() {
        draft.kids.remove(&parent_id);
    } else {
        settle(draft, &next);
        draft.kids.insert(parent_id, next);
    }
}

fn is_within(draft: &Draft, id: ChannelID, ancestor: ChannelID) -> bool {
    let mut cursor = draft.channels.get(&id);
    let mut steps = 0usize;
    while let Some(ch) = cursor {
        if ch.id == ancestor {
            return true;
        }
        steps += 1;
        if steps > draft.channels.len() {
            break;
        }
        cursor = draft.channels.get(&ch.parent_id);
    }
    false
}

fn parent_of(draft: &mut Draft, parent: ChannelID) -> ChannelID {
    if parent == TOP || draft.channels.contains_key(&parent) {
        parent
    } else {
        draft.consistent = false;
        TOP
    }
}

fn create(draft: &mut Draft, event: &ChannelCreatedEvent) {
    let id = event.channel_id;
    if draft.channels.contains_key(&id) {
        draft.consistent = false;
        remove(draft, id);
    }
    let parent_id = parent_of(draft, event.parent_id);
    let mut changes = event.changes.clone();
    changes.parent_id = Some(parent_id);
    let channel = build_created_channel(id, &changes);
    draft.channels.insert(id, channel);
    insert(draft, parent_id, id, event.changes.order);
}

fn edit(draft: &mut Draft, event: &ChannelEditedEvent) {
    let Some(existing) = draft.channels.get(&event.channel_id).cloned() else {
        draft.consistent = false;
        return;
    };
    let order = event.changes.order;
    let rest = ChannelChanges {
        parent_id: None,
        order: None,
        ..event.changes.clone()
    };
    let updated = apply_channel_changes(&existing, &rest);
    draft.channels.insert(existing.id, updated);
    if let Some(new_order) = order {
        detach(draft, existing.id);
        insert(draft, existing.parent_id, existing.id, Some(new_order));
    }
}

fn move_channel(draft: &mut Draft, event: &ChannelMovedEvent) {
    let Some(existing) = draft.channels.get(&event.channel_id).cloned() else {
        draft.consistent = false;
        return;
    };
    let mut parent_id = parent_of(draft, event.parent_id);
    if is_within(draft, parent_id, existing.id) {
        draft.consistent = false;
        parent_id = existing.parent_id;
    }
    detach(draft, existing.id);
    if let Some(ch) = draft.channels.get_mut(&existing.id) {
        ch.parent_id = parent_id;
    }
    insert(draft, parent_id, existing.id, Some(event.order));
}

fn remove(draft: &mut Draft, id: ChannelID) {
    if !draft.channels.contains_key(&id) {
        draft.consistent = false;
        return;
    }
    detach(draft, id);
    if let Some(below) = draft.kids.remove(&id) {
        draft.consistent = false;
        for child in below {
            remove(draft, child);
        }
    }
    draft.channels.remove(&id);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ch(id: u64, parent_id: u64, order: u64, name: &str) -> ChannelInfo {
        ChannelInfo {
            id,
            parent_id,
            order,
            name: name.to_string(),
            ..ChannelInfo::default()
        }
    }

    #[test]
    fn builds_ordered_tree_and_derives_sibling_order() {
        let tree = ChannelTree::from_channels([
            ch(2, 0, 1, "Second"),
            ch(1, 0, 0, "First"),
            ch(3, 1, 0, "Child"),
        ]);
        assert!(tree.consistent());
        assert_eq!(tree.size(), 3);
        let top: Vec<u64> = tree.children(None).into_iter().map(|c| c.id).collect();
        assert_eq!(top, vec![1, 2]);
        assert_eq!(tree.get(2).unwrap().order, 1);
        let path: Vec<u64> = tree.path(3).into_iter().map(|c| c.id).collect();
        assert_eq!(path, vec![1, 3]);
    }

    #[test]
    fn handles_cycles_and_zero_id_by_marking_inconsistent() {
        let tree = ChannelTree::from_channels([
            ch(0, 0, 0, "Zero"),
            ch(10, 11, 0, "A"),
            ch(11, 10, 0, "B"),
        ]);
        assert!(!tree.consistent());
        assert_eq!(tree.size(), 2);
        assert_eq!(tree.get(10).unwrap().parent_id, 0);
    }

    #[test]
    fn immutable_events_leave_original_tree_untouched() {
        let t0 = ChannelTree::from_channels([ch(1, 0, 0, "Lobby")]);
        let created = ChannelCreatedEvent {
            channel_id: 2,
            parent_id: 0,
            changes: ChannelChanges {
                name: Some("Room".into()),
                order: Some(1),
                ..ChannelChanges::default()
            },
            channel: ch(2, 0, 1, "Room"),
            invoker_id: 1,
            invoker_name: "Admin".into(),
            invoker_uid: "u".into(),
        };
        let t1 = t0.apply_created(&created);
        assert_eq!(t0.size(), 1);
        assert_eq!(t1.size(), 2);
        assert!(t1.consistent());
        assert_eq!(t1.children(None).len(), 2);

        let moved = ChannelMovedEvent {
            channel_id: 2,
            parent_id: 1,
            order: 0,
            reason_id: 10,
            invoker_id: 1,
            invoker_name: "Admin".into(),
            invoker_uid: "u".into(),
        };
        let t2 = t1.apply_moved(&moved);
        assert_eq!(t2.children(Some(1)).len(), 1);

        let deleted = ChannelDeletedEvent {
            channel_id: 1,
            previous: None,
            invoker_id: 1,
            invoker_name: "Admin".into(),
            invoker_uid: "u".into(),
        };
        let t3 = t2.apply_deleted(&deleted);
        assert_eq!(t3.size(), 0);
        assert!(!t3.consistent());
    }
}
