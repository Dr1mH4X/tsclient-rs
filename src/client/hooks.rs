//! Trace hook invocation with lazy payload construction and panic isolation
//! — mirrors `teamspeak-js/src/client/hooks.ts`.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Callback signature used by lifecycle trace hooks.
pub type TraceHook<I> = Arc<dyn Fn(&I) + Send + Sync>;

/// Invoke an optional trace hook with a lazily constructed info payload.
///
/// The builder closure is evaluated only when a hook is installed, and any panic
/// inside the hook is caught so a failing observer cannot disrupt connection state.
pub(crate) fn call_hook<I, B>(hook: Option<&TraceHook<I>>, build: B)
where
    B: FnOnce() -> I,
{
    let Some(hook) = hook else {
        return;
    };
    let info = build();
    let _ = catch_unwind(AssertUnwindSafe(|| {
        hook(&info);
    }));
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn skips_builder_when_hook_absent_and_isolates_panics() {
        let called = AtomicBool::new(false);
        call_hook::<u32, _>(None, || {
            called.store(true, Ordering::SeqCst);
            1
        });
        assert!(!called.load(Ordering::SeqCst));

        let panicking: Arc<dyn Fn(&u32) + Send + Sync> = Arc::new(|_| panic!("boom"));
        call_hook(Some(&panicking), || {
            called.store(true, Ordering::SeqCst);
            42
        });
        assert!(called.load(Ordering::SeqCst));
    }
}
