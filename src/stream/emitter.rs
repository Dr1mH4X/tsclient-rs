use std::any::Any;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::Unsubscribe;

/// Maximum events kept per bucket while no listener is attached (aligned with the reference `MAX_KEPT = 256`).
pub(crate) const MAX_KEPT: usize = 256;

type BucketListener<E> = Arc<dyn Fn(E) + Send + Sync>;

struct EventHubInner<E> {
    next_listener_id: u64,
    kept: Vec<VecDeque<E>>,
    bucket_listeners: Vec<Vec<(u64, BucketListener<E>)>>,
}

/// Multicast event dispatcher mirroring `teamspeak-js`'s `Emitter`.
///
/// Events in buckets `0..keep_buckets` are held while nobody listens to that bucket (before the
/// first listener, and again after the last listener unsubscribes), up to [`MAX_KEPT`] per bucket,
/// and replayed in order to the next listener registered on that bucket.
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
                next_listener_id: 1,
                kept: (0..keep_buckets).map(|_| VecDeque::new()).collect(),
                bucket_listeners: (0..total_buckets).map(|_| Vec::new()).collect(),
            })),
            bucket_of,
            keep_buckets,
        }
    }

    /// Emit one event; returns the index of the bucket that dropped its oldest entry because
    /// nobody was listening to it and its buffer exceeded [`MAX_KEPT`].
    pub(crate) fn emit(&self, event: E) -> Option<usize> {
        let bucket_idx = (self.bucket_of)(&event);
        let listeners_to_call: Vec<BucketListener<E>> = {
            let mut inner = self.inner.lock();
            let has_listener = inner
                .bucket_listeners
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty());

            if has_listener {
                inner
                    .bucket_listeners
                    .get(bucket_idx)
                    .map(|list| list.iter().map(|(_, cb)| Arc::clone(cb)).collect())
                    .unwrap_or_default()
            } else if bucket_idx < self.keep_buckets {
                let bucket = &mut inner.kept[bucket_idx];
                bucket.push_back(event);
                if bucket.len() > MAX_KEPT {
                    bucket.pop_front();
                    return Some(bucket_idx);
                }
                return None;
            } else {
                return None;
            }
        };

        for cb in listeners_to_call {
            call_listener(&cb, event.clone());
        }
        None
    }

    /// Register a callback for a single event bucket; replays only that bucket's buffered history
    /// when it had no active listeners, and returns an [`Unsubscribe`] handle.
    pub(crate) fn on(&self, bucket_idx: usize, listener: BucketListener<E>) -> Unsubscribe {
        let (replay, id) = {
            let mut inner = self.inner.lock();
            let had_listener = inner
                .bucket_listeners
                .get(bucket_idx)
                .is_some_and(|v| !v.is_empty());
            let replay = if !had_listener && bucket_idx < self.keep_buckets {
                inner.kept[bucket_idx].drain(..).collect()
            } else {
                Vec::new()
            };
            let id = inner.next_listener_id;
            inner.next_listener_id = id.wrapping_add(1);
            if let Some(list) = inner.bucket_listeners.get_mut(bucket_idx) {
                list.push((id, Arc::clone(&listener)));
            }
            (replay, id)
        };
        for ev in replay {
            call_listener(&listener, ev);
        }
        let weak = Arc::downgrade(&self.inner);
        Unsubscribe::from_fn(move || {
            if let Some(inner) = weak.upgrade() {
                let mut guard = inner.lock();
                if let Some(list) = guard.bucket_listeners.get_mut(bucket_idx) {
                    list.retain(|(entry_id, _)| *entry_id != id);
                }
            }
        })
    }
}

/// Invoke a listener so that a panic neither stops sibling listeners nor unwinds the emitter,
/// while still propagating asynchronously (mirroring JS `queueMicrotask(() => { throw error; })`).
fn call_listener<E>(cb: &BucketListener<E>, ev: E) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || cb(ev))) {
        rethrow_panic_async(payload);
    }
}

fn rethrow_panic_async(payload: Box<dyn Any + Send>) {
    if let Ok(rt) = tokio::runtime::Handle::try_current() {
        drop(rt.spawn(async move {
            resume_unwind(payload);
        }));
    } else {
        drop(std::thread::spawn(move || {
            resume_unwind(payload);
        }));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Ev {
        Kept(usize),
        Plain(usize),
    }

    fn bucket(ev: &Ev) -> usize {
        match ev {
            Ev::Kept(_) => 0,
            Ev::Plain(_) => 1,
        }
    }

    #[test]
    fn keeps_events_for_the_first_listener() {
        let hub = EventHub::new(2, 1, bucket);
        hub.emit(Ev::Kept(1));
        hub.emit(Ev::Kept(2));
        let got = Arc::new(Mutex::new(Vec::new()));
        let got_cb = Arc::clone(&got);
        let _off = hub.on(
            0,
            Arc::new(move |ev| {
                if let Ev::Kept(n) = ev {
                    got_cb.lock().push(n);
                }
            }),
        );
        assert_eq!(*got.lock(), vec![1, 2]);
    }

    #[test]
    fn keeps_events_again_once_the_last_listener_unsubscribes() {
        let hub = EventHub::new(2, 1, bucket);
        let first = Arc::new(Mutex::new(Vec::new()));
        let first_cb = Arc::clone(&first);
        let off = hub.on(
            0,
            Arc::new(move |ev| {
                if let Ev::Kept(n) = ev {
                    first_cb.lock().push(n);
                }
            }),
        );
        hub.emit(Ev::Kept(1));
        off.unsubscribe();
        hub.emit(Ev::Kept(2));
        hub.emit(Ev::Kept(3));

        let second = Arc::new(Mutex::new(Vec::new()));
        let second_cb = Arc::clone(&second);
        let _off2 = hub.on(
            0,
            Arc::new(move |ev| {
                if let Ev::Kept(n) = ev {
                    second_cb.lock().push(n);
                }
            }),
        );
        assert_eq!(*first.lock(), vec![1]);
        assert_eq!(*second.lock(), vec![2, 3]);
    }

    #[test]
    fn does_not_keep_while_another_listener_remains() {
        let hub = EventHub::new(2, 1, bucket);
        let off_one = hub.on(0, Arc::new(|_| {}));
        let got = Arc::new(Mutex::new(Vec::new()));
        let got_cb = Arc::clone(&got);
        let _off_two = hub.on(
            0,
            Arc::new(move |ev| {
                if let Ev::Kept(n) = ev {
                    got_cb.lock().push(n);
                }
            }),
        );
        off_one.unsubscribe();
        hub.emit(Ev::Kept(1));
        assert_eq!(*got.lock(), vec![1]);
    }

    #[test]
    fn bounds_kept_events_after_last_listener_and_reports_overflow() {
        let hub = EventHub::new(2, 1, bucket);
        hub.on(0, Arc::new(|_| {})).unsubscribe();
        let mut dropped = 0usize;
        for i in 0..(MAX_KEPT + 3) {
            if hub.emit(Ev::Kept(i)) == Some(0) {
                dropped += 1;
            }
        }
        assert_eq!(dropped, 3);
        let got = Arc::new(Mutex::new(Vec::new()));
        let got_cb = Arc::clone(&got);
        let _off = hub.on(
            0,
            Arc::new(move |ev| {
                if let Ev::Kept(n) = ev {
                    got_cb.lock().push(n);
                }
            }),
        );
        let values = got.lock();
        assert_eq!(values.len(), MAX_KEPT);
        assert_eq!(values[0], 3);
    }

    #[test]
    fn never_keeps_an_event_outside_keep_buckets() {
        let hub = EventHub::new(2, 1, bucket);
        hub.on(1, Arc::new(|_| {})).unsubscribe();
        hub.emit(Ev::Plain(1));
        let got = Arc::new(Mutex::new(Vec::new()));
        let got_cb = Arc::clone(&got);
        let _off = hub.on(
            1,
            Arc::new(move |ev| {
                if let Ev::Plain(n) = ev {
                    got_cb.lock().push(n);
                }
            }),
        );
        assert!(got.lock().is_empty());
    }

    #[tokio::test]
    async fn panicking_listener_does_not_stop_siblings_and_propagates_asynchronously() {
        struct PanicPayload {
            dropped: Arc<AtomicBool>,
        }
        impl Drop for PanicPayload {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Release);
            }
        }

        let hub = EventHub::new(2, 1, bucket);
        let dropped = Arc::new(AtomicBool::new(false));
        let sibling_saw = Arc::new(AtomicUsize::new(0));
        let dropped_during_sibling = Arc::new(AtomicBool::new(true));

        let payload_dropped = Arc::clone(&dropped);
        let _off1 = hub.on(
            1,
            Arc::new(move |_| {
                std::panic::panic_any(PanicPayload {
                    dropped: Arc::clone(&payload_dropped),
                });
            }),
        );

        let sibling_saw_cb = Arc::clone(&sibling_saw);
        let dropped_check = Arc::clone(&dropped);
        let dropped_during_cb = Arc::clone(&dropped_during_sibling);
        let _off2 = hub.on(
            1,
            Arc::new(move |ev| {
                if let Ev::Plain(n) = ev {
                    dropped_during_cb
                        .store(dropped_check.load(Ordering::Acquire), Ordering::Release);
                    sibling_saw_cb.store(n, Ordering::Release);
                }
            }),
        );

        hub.emit(Ev::Plain(42));
        // Sibling ran synchronously, and the panic payload was handed to an async task rather than
        // dropped synchronously inside `emit`.
        assert_eq!(sibling_saw.load(Ordering::Acquire), 42);
        assert!(!dropped_during_sibling.load(Ordering::Acquire));

        // Yielding lets the spawned rethrow task run `resume_unwind` and finish unwinding.
        for _ in 0..20 {
            if dropped.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(dropped.load(Ordering::Acquire));
    }
}
