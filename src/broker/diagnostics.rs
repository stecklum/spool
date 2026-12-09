use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);
type FailureKey = (&'static str, &'static str);

struct Window {
    started: Instant,
    repeated: u64,
}

fn windows() -> &'static Mutex<HashMap<FailureKey, Window>> {
    static WINDOWS: OnceLock<Mutex<HashMap<FailureKey, Window>>> = OnceLock::new();
    WINDOWS.get_or_init(Mutex::default)
}

// Callers provide fixed component and reason values, so the number of windows is bounded.
pub(super) fn warn(component: &'static str, reason: &'static str) {
    let now = Instant::now();
    let Ok(mut windows) = windows().lock() else {
        return;
    };
    let repeated = match windows.entry((component, reason)) {
        std::collections::hash_map::Entry::Vacant(entry) => {
            entry.insert(Window {
                started: now,
                repeated: 0,
            });
            None
        }
        std::collections::hash_map::Entry::Occupied(mut entry) => {
            let window = entry.get_mut();
            if now.saturating_duration_since(window.started) < WINDOW {
                window.repeated = window.repeated.saturating_add(1);
                return;
            }
            let repeated = window.repeated;
            *window = Window {
                started: now,
                repeated: 0,
            };
            Some(repeated)
        }
    };
    drop(windows);
    summarize((component, reason), repeated.unwrap_or_default());
    tracing::warn!(component, reason, "Broker operational failure");
}

pub(super) fn flush() {
    let now = Instant::now();
    let Ok(mut windows) = windows().lock() else {
        return;
    };
    let mut expired = Vec::new();
    windows.retain(|&key, window| {
        if now.saturating_duration_since(window.started) < WINDOW {
            return true;
        }
        if window.repeated > 0 {
            expired.push((key, window.repeated));
        }
        false
    });
    drop(windows);
    for (key, repeated) in expired {
        summarize(key, repeated);
    }
}

fn summarize((component, reason): FailureKey, occurrences: u64) {
    if occurrences > 0 {
        tracing::warn!(
            component,
            reason,
            occurrences,
            "Broker operational failures repeated"
        );
    }
}
