use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::Unsubscribe;

/// Maximum events kept per bucket while no subscriber is attached (aligned with the reference `MAX_KEPT = 256`).
pub(crate) const MAX_KEPT: usize = 256;

/// Typed event subscription receiver.
pub struct StreamSubscription<E> {
    rx: mpsc::UnboundedReceiver<E>,
}

impl<E> StreamSubscription<E> {
    /// Await the next event asynchronously; returns `None` once the publisher is dropped.
    pub async fn recv(&mut self) -> Option<E> {
        self.rx.recv().await
    }

    /// Try to read the next event without blocking.
    pub fn try_recv(&mut self) -> Result<E, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }
}

type BucketListener<E> = Arc<dyn Fn(E) + Send + Sync>;

struct EventHubInner<E> {
    next_seq: u64,
    next_listener_id: u64,
    kept: Vec<VecDeque<(u64, E)>>,
    all_subscribers: Vec<mpsc::UnboundedSender<E>>,
    bucket_subscribers: Vec<Vec<mpsc::UnboundedSender<E>>>,
    bucket_listeners: Vec<Vec<(u64, BucketListener<E>)>>,
}

/// Multicast event dispatcher that replays kept events to the first subscriber/listener per bucket
/// (up to [`MAX_KEPT`] per event class). Subscribing to one event bucket does not drain other buckets.
pub(crate) struct EventHub<E> {
    inner: Arc<Mutex<EventHubInner<E>>>,
    bucket_of: fn(&E) -> usize,
    keep_buckets: usize,
}

impl<E: Clone + Send + Sync + 'static> EventHub<E> {
    /// Create a hub with `total_buckets` event categories, where buckets `0..keep_buckets`
    /// buffer up to [`MAX_KEPT`] events while no listener covers that bucket.
    pub(crate) fn new(
        total_buckets: usize,
        keep_buckets: usize,
        bucket_of: fn(&E) -> usize,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(EventHubInner {
                next_seq: 0,
                next_listener_id: 1,
                kept: (0..keep_buckets).map(|_| VecDeque::new()).collect(),
                all_subscribers: Vec::new(),
                bucket_subscribers: (0..total_buckets).map(|_| Vec::new()).collect(),
                bucket_listeners: (0..total_buckets).map(|_| Vec::new()).collect(),
            })),
            bucket_of,
            keep_buckets,
        }
    }

    /// Send one event; returns the index of the bucket that dropped its oldest entry because nobody
    /// was subscribed to it and the buffer was full.
    pub(crate) fn emit(&self, event: E) -> Option<usize> {
        let bucket_idx = (self.bucket_of)(&event);
        let (listeners_to_call, overflowed) = {
            let mut inner = self.inner.lock().unwrap();
            inner.all_subscribers.retain(|tx| !tx.is_closed());
            if let Some(subs) = inner.bucket_subscribers.get_mut(bucket_idx) {
                subs.retain(|tx| !tx.is_closed());
            }

            let has_all = !inner.all_subscribers.is_empty();
            let has_bucket_sub = inner
                .bucket_subscribers
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty());
            let has_bucket_listener = inner
                .bucket_listeners
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty());

            if has_all || has_bucket_sub || has_bucket_listener {
                for tx in &inner.all_subscribers {
                    let _ = tx.send(event.clone());
                }
                if let Some(subs) = inner.bucket_subscribers.get(bucket_idx) {
                    for tx in subs {
                        let _ = tx.send(event.clone());
                    }
                }
                let listeners: Vec<BucketListener<E>> = inner
                    .bucket_listeners
                    .get(bucket_idx)
                    .map(|list| list.iter().map(|(_, cb)| Arc::clone(cb)).collect())
                    .unwrap_or_default();
                (listeners, None)
            } else if bucket_idx < self.keep_buckets {
                let seq = inner.next_seq;
                inner.next_seq += 1;
                let bucket = &mut inner.kept[bucket_idx];
                bucket.push_back((seq, event));
                let overflowed = if bucket.len() > MAX_KEPT {
                    bucket.pop_front();
                    Some(bucket_idx)
                } else {
                    None
                };
                return overflowed;
            } else {
                return None;
            }
        };

        for cb in listeners_to_call {
            let ev = event.clone();
            let _ = catch_unwind(AssertUnwindSafe(move || cb(ev)));
        }
        overflowed
    }

    /// Subscribe to all events; replays every kept bucket that had no active subscriber/listener.
    pub(crate) fn subscribe(&self) -> StreamSubscription<E> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().unwrap();
        inner.all_subscribers.retain(|s| !s.is_closed());
        for subs in &mut inner.bucket_subscribers {
            subs.retain(|s| !s.is_closed());
        }
        if inner.all_subscribers.is_empty() {
            let mut replay: Vec<(u64, E)> = Vec::new();
            for idx in 0..self.keep_buckets {
                let covered = !inner.bucket_subscribers[idx].is_empty()
                    || !inner.bucket_listeners[idx].is_empty();
                if !covered {
                    replay.extend(inner.kept[idx].drain(..));
                }
            }
            replay.sort_by_key(|(seq, _)| *seq);
            for (_, ev) in replay {
                let _ = tx.send(ev);
            }
        }
        inner.all_subscribers.push(tx);
        StreamSubscription { rx }
    }

    /// Subscribe to a single event bucket; only replays that bucket's buffered history (leaving other buckets untouched).
    pub(crate) fn subscribe_bucket(&self, bucket_idx: usize) -> StreamSubscription<E> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().unwrap();
        inner.all_subscribers.retain(|s| !s.is_closed());
        if let Some(subs) = inner.bucket_subscribers.get_mut(bucket_idx) {
            subs.retain(|s| !s.is_closed());
        }
        let had_listener = !inner.all_subscribers.is_empty()
            || inner
                .bucket_subscribers
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty())
            || inner
                .bucket_listeners
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty());
        if !had_listener && bucket_idx < self.keep_buckets {
            for (_, ev) in inner.kept[bucket_idx].drain(..) {
                let _ = tx.send(ev);
            }
        }
        if let Some(subs) = inner.bucket_subscribers.get_mut(bucket_idx) {
            subs.push(tx);
        }
        StreamSubscription { rx }
    }

    /// Register a callback for a single event bucket; only replays that bucket's buffered history and returns an [`Unsubscribe`] handle.
    pub(crate) fn on_bucket(&self, bucket_idx: usize, listener: BucketListener<E>) -> Unsubscribe {
        let replay: Vec<E>;
        let id: u64;
        {
            let mut inner = self.inner.lock().unwrap();
            inner.all_subscribers.retain(|s| !s.is_closed());
            if let Some(subs) = inner.bucket_subscribers.get_mut(bucket_idx) {
                subs.retain(|s| !s.is_closed());
            }
            let had_listener = !inner.all_subscribers.is_empty()
                || inner
                    .bucket_subscribers
                    .get(bucket_idx)
                    .is_some_and(|v| !v.is_empty())
                || inner
                    .bucket_listeners
                    .get(bucket_idx)
                    .is_some_and(|v| !v.is_empty());
            replay = if !had_listener && bucket_idx < self.keep_buckets {
                inner.kept[bucket_idx].drain(..).map(|(_, ev)| ev).collect()
            } else {
                Vec::new()
            };
            id = inner.next_listener_id;
            inner.next_listener_id = id.wrapping_add(1);
            if let Some(list) = inner.bucket_listeners.get_mut(bucket_idx) {
                list.push((id, Arc::clone(&listener)));
            }
        }
        for ev in replay {
            let cb = Arc::clone(&listener);
            let _ = catch_unwind(AssertUnwindSafe(move || cb(ev)));
        }
        let weak = Arc::downgrade(&self.inner);
        Unsubscribe::from_fn(move || {
            if let Some(inner) = weak.upgrade()
                && let Ok(mut guard) = inner.lock()
                && let Some(list) = guard.bucket_listeners.get_mut(bucket_idx)
            {
                list.retain(|(entry_id, _)| *entry_id != id);
            }
        })
    }
}
