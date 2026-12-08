//! Test-only fault-injection and durability-event hook for `hypercore-storage-rs`.
//!
//! Only compiled under `cfg(test)` or `feature = "fault-injection"`.

use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Backend durability boundary observed or faulted by [`install_hook`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendEvent {
    ConfigureSyncOnFlush { wal: bool, sync_on_flush: bool },
    WriteBatch,
    FlushWal { sync: bool },
    Flush,
    Compact { relocate_blobs: bool },
}

/// Action returned by a test hook for a [`BackendEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultAction {
    Continue,
    Fail,
}

type HookFn = Box<dyn FnMut(&BackendEvent) -> FaultAction>;

static ACTIVE_HOOKS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_HOOK: RefCell<Option<HookFn>> = const { RefCell::new(None) };
}

/// RAII guard that removes the thread-local durability hook on drop.
pub struct FaultGuard {
    prev: Option<HookFn>,
}

impl Drop for FaultGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        THREAD_HOOK.with(|slot| {
            *slot.borrow_mut() = prev;
        });
        ACTIVE_HOOKS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Installs a thread-local durability hook on the current thread until the returned guard drops.
pub fn install_hook<F>(hook: F) -> FaultGuard
where
    F: FnMut(&BackendEvent) -> FaultAction + 'static,
{
    ACTIVE_HOOKS.fetch_add(1, Ordering::Relaxed);
    let prev = THREAD_HOOK.with(|slot| slot.borrow_mut().replace(Box::new(hook)));
    FaultGuard { prev }
}

pub(crate) fn intercept(event: BackendEvent) -> crate::Result<()> {
    if ACTIVE_HOOKS.load(Ordering::Relaxed) == 0 {
        return Ok(());
    }
    let action = THREAD_HOOK.with(|slot| {
        let mut borrow = slot.borrow_mut();
        match borrow.as_mut() {
            Some(hook) => hook(&event),
            None => FaultAction::Continue,
        }
    });
    match action {
        FaultAction::Continue => Ok(()),
        FaultAction::Fail => Err(crate::Error::Rocks(format!(
            "injected durability fault at {event:?}"
        ))),
    }
}
