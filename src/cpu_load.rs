//! Processor load of this machine, all cores together.

use crate::cpu::Ticks;
use std::sync::Mutex;

static LAST: Mutex<Option<Ticks>> = Mutex::new(None);

/// Average load in percent since the previous call; `None` on the first call and without a reading.
pub fn load_since_last_call() -> Option<f64> {
    let (now, _) = Ticks::now()?;
    let before = LAST.lock().ok()?.replace(now)?;
    load(before, now)
}

fn load(before: Ticks, now: Ticks) -> Option<f64> {
    let idle = now.idle_share(before)?;
    Some(((1.0 - idle) * 1000.0).round() / 10.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_is_the_busy_share_and_unknown_after_a_restart_of_the_counters() {
        let t = |busy, total| Ticks {
            busy,
            idle: total - busy,
        };
        assert_eq!(load(t(100, 1_000), t(350, 2_000)), Some(25.0));
        assert_eq!(load(t(100, 1_000), t(100, 1_000)), None);
        assert_eq!(load(t(4_000, 9_000), t(10, 20)), None);
    }

    #[test]
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn this_machine_reports_its_ticks() {
        let (ticks, cpus) = Ticks::now().expect("no reading");
        assert!(cpus > 0);
        assert!(ticks.busy > 0 || ticks.idle > 0);
    }
}
