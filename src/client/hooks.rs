//! Trace hook invocation with lazy payload construction and panic isolation
//! — mirrors `teamspeak-js/src/client/hooks.ts`.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;

/// Callback signature used by lifecycle trace hooks.
pub type TraceHook<I> = Arc<dyn Fn(&I) + Send + Sync>;

type PanicPayload = Box<dyn Any + Send + 'static>;

fn spawn_tokio_panic(
    handle: &tokio::runtime::Handle,
    payload: PanicPayload,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(async move {
        resume_unwind(payload);
    })
}

fn spawn_thread_panic(payload: PanicPayload) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("tsclient-hook-panic".into())
        .spawn(move || {
            resume_unwind(payload);
        })
}

/// Report a panic asynchronously on its own task or thread,
/// matching JS `queueMicrotask(() => { throw error; })`.
pub(crate) fn report_hook_panic(payload: PanicPayload) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        drop(spawn_tokio_panic(&handle, payload));
    } else {
        drop(spawn_thread_panic(payload));
    }
}

fn call_hook_with_reporter<I, B, R>(hook: Option<&TraceHook<I>>, build: B, report: R)
where
    B: FnOnce() -> I,
    R: FnOnce(PanicPayload),
{
    let Some(hook) = hook else {
        return;
    };
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
        let info = build();
        hook(&info);
    })) {
        report(payload);
    }
}

/// Invoke an optional trace hook with a lazily constructed info payload.
///
/// The builder closure is evaluated only when a hook is installed. If the hook
/// (or builder) panics, the caller is isolated and the panic unwind is resumed
/// asynchronously on a spawned Tokio task (or a dedicated thread when outside a
/// Tokio runtime), matching JS `queueMicrotask(() => { throw error; })`.
pub(crate) fn call_hook<I, B>(hook: Option<&TraceHook<I>>, build: B)
where
    B: FnOnce() -> I,
{
    call_hook_with_reporter(hook, build, report_hook_panic);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Mutex, mpsc};
    use std::thread::ThreadId;
    use std::time::Duration;

    use super::*;

    struct DropProbe {
        message: &'static str,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            let _ = self.message;
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct ThreadDropProbe {
        message: &'static str,
        tx: mpsc::Sender<(ThreadId, Option<String>, &'static str)>,
    }

    impl Drop for ThreadDropProbe {
        fn drop(&mut self) {
            let current = std::thread::current();
            let _ = self.tx.send((
                current.id(),
                current.name().map(ToOwned::to_owned),
                self.message,
            ));
        }
    }

    #[test]
    fn skips_builder_when_hook_absent() {
        let called = AtomicBool::new(false);
        call_hook::<u32, _>(None, || {
            called.store(true, Ordering::SeqCst);
            1
        });
        assert!(!called.load(Ordering::SeqCst));
    }

    #[test]
    fn panicking_hook_isolates_caller_and_forwards_payload() {
        let captured: Arc<Mutex<Option<PanicPayload>>> = Arc::new(Mutex::new(None));
        let second_value = Arc::new(AtomicU32::new(0));

        let panicking: TraceHook<u32> = Arc::new(|_| panic!("hook boom"));
        let second_slot = Arc::clone(&second_value);
        let subsequent: TraceHook<u32> = Arc::new(move |value| {
            second_slot.store(*value, Ordering::SeqCst);
        });

        let captured_slot = Arc::clone(&captured);
        call_hook_with_reporter(
            Some(&panicking),
            || 1,
            move |payload| {
                if let Ok(mut guard) = captured_slot.lock() {
                    *guard = Some(payload);
                }
            },
        );
        call_hook(Some(&subsequent), || 42);

        assert_eq!(second_value.load(Ordering::SeqCst), 42);
        let guard = captured.lock().expect("mutex not poisoned");
        let payload = guard.as_ref().expect("panic payload must be reported");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"hook boom"));
    }

    #[test]
    fn panicking_builder_is_isolated_and_forwards_payload() {
        let captured: Arc<Mutex<Option<PanicPayload>>> = Arc::new(Mutex::new(None));
        let noop: TraceHook<u32> = Arc::new(|_| {});

        let captured_slot = Arc::clone(&captured);
        call_hook_with_reporter(
            Some(&noop),
            || -> u32 { panic!("builder boom") },
            move |payload| {
                if let Ok(mut guard) = captured_slot.lock() {
                    *guard = Some(payload);
                }
            },
        );

        let guard = captured.lock().expect("mutex not poisoned");
        let payload = guard.as_ref().expect("builder panic must be reported");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"builder boom"));
    }

    #[tokio::test]
    async fn call_hook_propagates_panic_asynchronously_in_tokio_runtime() {
        let dropped = Arc::new(AtomicBool::new(false));
        let probe_dropped = Arc::clone(&dropped);
        let panicking: TraceHook<u32> = Arc::new(move |_| {
            std::panic::panic_any(DropProbe {
                message: "tokio hook boom",
                dropped: Arc::clone(&probe_dropped),
            });
        });

        let second_value = Arc::new(AtomicU32::new(0));
        let second_slot = Arc::clone(&second_value);
        let subsequent: TraceHook<u32> = Arc::new(move |value| {
            second_slot.store(*value, Ordering::SeqCst);
        });

        call_hook(Some(&panicking), || 1);
        call_hook(Some(&subsequent), || 77);

        // Caller continues immediately and the payload is queued onto a spawned task
        // rather than dropped synchronously inside call_hook.
        assert_eq!(second_value.load(Ordering::SeqCst), 77);
        assert!(
            !dropped.load(Ordering::SeqCst),
            "panic payload must not be synchronously discarded"
        );

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "spawned panic task should have run"
        );

        // Directly verify that spawn_tokio_panic resumes unwinding with the original payload.
        let handle = tokio::runtime::Handle::current();
        let join_err = spawn_tokio_panic(&handle, Box::new("tokio payload preserved"))
            .await
            .expect_err("spawned task must terminate with panic");
        assert!(join_err.is_panic());
        assert_eq!(
            join_err.into_panic().downcast_ref::<&str>(),
            Some(&"tokio payload preserved")
        );
    }

    #[test]
    fn call_hook_propagates_panic_asynchronously_outside_tokio_runtime() {
        let caller_tid = std::thread::current().id();
        let (tx, rx) = mpsc::channel();
        let panicking: TraceHook<u32> = Arc::new(move |_| {
            std::panic::panic_any(ThreadDropProbe {
                message: "thread hook boom",
                tx: tx.clone(),
            });
        });

        let second_value = Arc::new(AtomicU32::new(0));
        let second_slot = Arc::clone(&second_value);
        let subsequent: TraceHook<u32> = Arc::new(move |value| {
            second_slot.store(*value, Ordering::SeqCst);
        });

        call_hook(Some(&panicking), || 1);
        call_hook(Some(&subsequent), || 99);
        assert_eq!(second_value.load(Ordering::SeqCst), 99);

        let (drop_tid, thread_name, message) = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("panic payload should unwind on spawned thread");
        assert_ne!(drop_tid, caller_tid);
        assert_eq!(thread_name.as_deref(), Some("tsclient-hook-panic"));
        assert_eq!(message, "thread hook boom");

        // Directly verify that spawn_thread_panic resumes unwinding with the original payload.
        let join = spawn_thread_panic(Box::new("thread payload preserved"))
            .expect("spawning panic thread should succeed");
        let payload = join
            .join()
            .expect_err("spawned thread must terminate with panic");
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"thread payload preserved")
        );
    }
}
