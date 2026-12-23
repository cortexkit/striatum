//! Give freed heap memory back to the operating system on Linux with glibc.
//!
//! glibc keeps the pages of freed blocks for later use. After a large
//! temporary reading that is tens of megabytes nothing will use again soon,
//! which matters on a small rented server.

/// Whether [`trim_memory`] does anything on this platform.
pub const TRIMS_MEMORY: bool = cfg!(all(target_os = "linux", target_env = "gnu"));

/// Return the free pages of every malloc arena to the system. `false` when it
/// was skipped, because another trim is running or ran less than five seconds
/// ago. It takes each arena's lock in turn and can take many milliseconds, so
/// call it from a background job's own thread, never while serving a request.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim_memory() -> bool {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    let Ok(mut last) = LAST.try_lock() else {
        return false;
    };
    let now = Instant::now();
    if last.is_some_and(|then| now.duration_since(then) < Duration::from_secs(5)) {
        return false;
    }
    *last = Some(now);
    // SAFETY: malloc_trim takes no pointers and is thread-safe in glibc.
    unsafe { libc::malloc_trim(0) };
    true
}

/// Other allocators give memory back on their own.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim_memory() -> bool {
    true
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod tests {
    #[test]
    fn a_trim_right_after_another_is_skipped() {
        assert!(super::trim_memory());
        assert!(!super::trim_memory());
    }
}
