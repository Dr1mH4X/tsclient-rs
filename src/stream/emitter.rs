use std::collections::VecDeque;
use std::sync::Mutex;

use tokio::sync::mpsc;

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

struct EventHubInner<E> {
    next_seq: u64,
    kept: Vec<VecDeque<(u64, E)>>,
    subscribers: Vec<mpsc::UnboundedSender<E>>,
}

/// Multicast event dispatcher that replays to the first subscriber (up to [`MAX_KEPT`] per event class).
pub(crate) struct EventHub<E> {
    inner: Mutex<EventHubInner<E>>,
    bucket_of: fn(&E) -> Option<usize>,
}

impl<E: Clone> EventHub<E> {
    pub(crate) fn new(num_buckets: usize, bucket_of: fn(&E) -> Option<usize>) -> Self {
        Self {
            inner: Mutex::new(EventHubInner {
                next_seq: 0,
                kept: (0..num_buckets).map(|_| VecDeque::new()).collect(),
                subscribers: Vec::new(),
            }),
            bucket_of,
        }
    }

    /// Send one event; returns the index of the bucket that dropped its oldest entry because nobody was subscribed and the buffer was full.
    pub(crate) fn emit(&self, event: E) -> Option<usize> {
        let mut inner = self.inner.lock().unwrap();
        inner.subscribers.retain(|tx| !tx.is_closed());
        if !inner.subscribers.is_empty() {
            for tx in &inner.subscribers {
                let _ = tx.send(event.clone());
            }
            return None;
        }
        let bucket_idx = (self.bucket_of)(&event)?;
        let seq = inner.next_seq;
        inner.next_seq += 1;
        let bucket = &mut inner.kept[bucket_idx];
        bucket.push_back((seq, event));
        if bucket.len() > MAX_KEPT {
            bucket.pop_front();
            return Some(bucket_idx);
        }
        None
    }

    /// Subscribe to the event stream; if this is the first active subscriber, replay the buffered history in enqueue order.
    pub(crate) fn subscribe(&self) -> StreamSubscription<E> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().unwrap();
        inner.subscribers.retain(|s| !s.is_closed());
        if inner.subscribers.is_empty() {
            let mut replay: Vec<(u64, E)> = Vec::new();
            for bucket in &mut inner.kept {
                replay.extend(bucket.drain(..));
            }
            replay.sort_by_key(|(seq, _)| *seq);
            for (_, ev) in replay {
                let _ = tx.send(ev);
            }
        }
        inner.subscribers.push(tx);
        StreamSubscription { rx }
    }
}
