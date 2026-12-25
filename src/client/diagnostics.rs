//! Diagnostics channels for outbound commands and incoming server lines
//! — mirrors `teamspeak-js/src/client/diagnostics.ts`.
//!
//! Messages carry only command names (never parameters, which may contain
//! password hashes or privilege keys) and incur a single atomic check when
//! no subscriber is registered.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

/// Outbound command trace payload (mirrors JS `CommandTrace`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTrace {
    /// Command name such as `"clientlist"`.
    pub command: String,
    /// Client ID on the server (`0` before handshake).
    pub client_id: i32,
    /// Configured server address of the client.
    pub address: String,
}

/// Lifecycle phase of a traced outbound command.
#[derive(Debug, Clone)]
pub enum CommandTraceEvent {
    Start(CommandTrace),
    AsyncEnd {
        trace: CommandTrace,
        duration_ms: f64,
    },
    Error {
        trace: CommandTrace,
        error: String,
        duration_ms: f64,
    },
}

/// Inbound server command/notification trace payload (mirrors JS `IncomingTrace`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingTrace {
    /// Command/notification name such as `"notifytextmessage"`, or `""` for a data row.
    pub command: String,
    /// Client ID on the server (`0` before handshake).
    pub client_id: i32,
    /// Configured server address of the client.
    pub address: String,
}

/// Handle returned by diagnostics subscriptions; removes the subscriber on
/// [`Self::unsubscribe`] or when dropped.
pub struct DiagnosticsSubscription {
    unsubscribe_fn: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl DiagnosticsSubscription {
    pub fn unsubscribe(mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }
}

impl Drop for DiagnosticsSubscription {
    fn drop(&mut self) {
        if let Some(f) = self.unsubscribe_fn.take() {
            f();
        }
    }
}

type CommandSubscriber = Arc<dyn Fn(&CommandTraceEvent) + Send + Sync>;
type IncomingSubscriber = Arc<dyn Fn(&IncomingTrace) + Send + Sync>;

/// Channel tracing outbound commands (`honeybbq:teamspeak:command`).
pub struct CommandChannel {
    next_id: AtomicU64,
    count: AtomicUsize,
    subscribers: RwLock<Vec<(u64, CommandSubscriber)>>,
}

impl CommandChannel {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            count: AtomicUsize::new(0),
            subscribers: RwLock::new(Vec::new()),
        }
    }

    pub fn has_subscribers(&self) -> bool {
        self.count.load(Ordering::Relaxed) > 0
    }

    pub fn subscribe<F>(&'static self, listener: F) -> DiagnosticsSubscription
    where
        F: Fn(&CommandTraceEvent) + Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.subscribers.write().unwrap();
            guard.push((id, Arc::new(listener)));
            self.count.store(guard.len(), Ordering::Release);
        }
        DiagnosticsSubscription {
            unsubscribe_fn: Some(Box::new(move || {
                let mut guard = self.subscribers.write().unwrap();
                guard.retain(|(sub_id, _)| *sub_id != id);
                self.count.store(guard.len(), Ordering::Release);
            })),
        }
    }

    pub(crate) fn publish(&self, event: &CommandTraceEvent) {
        if !self.has_subscribers() {
            return;
        }
        let snapshot: Vec<CommandSubscriber> = {
            let guard = self.subscribers.read().unwrap();
            guard.iter().map(|(_, sub)| Arc::clone(sub)).collect()
        };
        for sub in snapshot {
            let _ = catch_unwind(AssertUnwindSafe(|| sub(event)));
        }
    }
}

/// Channel publishing incoming server commands (`honeybbq:teamspeak:incoming`).
pub struct IncomingChannel {
    next_id: AtomicU64,
    count: AtomicUsize,
    subscribers: RwLock<Vec<(u64, IncomingSubscriber)>>,
}

impl IncomingChannel {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            count: AtomicUsize::new(0),
            subscribers: RwLock::new(Vec::new()),
        }
    }

    pub fn has_subscribers(&self) -> bool {
        self.count.load(Ordering::Relaxed) > 0
    }

    pub fn subscribe<F>(&'static self, listener: F) -> DiagnosticsSubscription
    where
        F: Fn(&IncomingTrace) + Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.subscribers.write().unwrap();
            guard.push((id, Arc::new(listener)));
            self.count.store(guard.len(), Ordering::Release);
        }
        DiagnosticsSubscription {
            unsubscribe_fn: Some(Box::new(move || {
                let mut guard = self.subscribers.write().unwrap();
                guard.retain(|(sub_id, _)| *sub_id != id);
                self.count.store(guard.len(), Ordering::Release);
            })),
        }
    }

    pub(crate) fn publish(&self, trace: &IncomingTrace) {
        if !self.has_subscribers() {
            return;
        }
        let snapshot: Vec<IncomingSubscriber> = {
            let guard = self.subscribers.read().unwrap();
            guard.iter().map(|(_, sub)| Arc::clone(sub)).collect()
        };
        for sub in snapshot {
            let _ = catch_unwind(AssertUnwindSafe(|| sub(trace)));
        }
    }
}

static COMMAND_CHANNEL: OnceLock<CommandChannel> = OnceLock::new();
static INCOMING_CHANNEL: OnceLock<IncomingChannel> = OnceLock::new();

/// Access the global outbound command diagnostics channel (`honeybbq:teamspeak:command`).
pub fn command_channel() -> &'static CommandChannel {
    COMMAND_CHANNEL.get_or_init(CommandChannel::new)
}

/// Access the global incoming line diagnostics channel (`honeybbq:teamspeak:incoming`).
pub fn incoming_channel() -> &'static IncomingChannel {
    INCOMING_CHANNEL.get_or_init(IncomingChannel::new)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn diagnostics_channels_deliver_and_unsubscribe() {
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_c = Arc::clone(&seen);
        let sub = incoming_channel().subscribe(move |trace| {
            seen_c.lock().unwrap().push(trace.command.clone());
        });

        assert!(incoming_channel().has_subscribers());
        incoming_channel().publish(&IncomingTrace {
            command: "notifytextmessage".into(),
            client_id: 7,
            address: "127.0.0.1:9987".into(),
        });
        assert_eq!(*seen.lock().unwrap(), vec!["notifytextmessage".to_string()]);

        sub.unsubscribe();
        incoming_channel().publish(&IncomingTrace {
            command: "notifycliententerview".into(),
            client_id: 7,
            address: "127.0.0.1:9987".into(),
        });
        assert_eq!(*seen.lock().unwrap(), vec!["notifytextmessage".to_string()]);
    }
}
