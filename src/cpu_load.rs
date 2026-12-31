//! Processor load of this machine, all cores together.

use std::sync::Mutex;

/// Busy and total processor time since boot, in ticks.
type Ticks = (u64, u64);

static LAST: Mutex<Option<Ticks>> = Mutex::new(None);

/// Average load in percent since the previous call; `None` on the first call and without a reading.
pub fn load_since_last_call() -> Option<f64> {
    let now = ticks()?;
    let before = LAST.lock().ok()?.replace(now)?;
    load(before, now)
}

fn load(before: Ticks, now: Ticks) -> Option<f64> {
    // macOS counts in 32 bits, so the counters start again after some weeks.
    let total = now.1.checked_sub(before.1).filter(|&t| t > 0)?;
    let busy = now.0.checked_sub(before.0).filter(|&b| b <= total)?;
    Some((busy as f64 / total as f64 * 1000.0).round() / 10.0)
}

#[cfg(target_os = "macos")]
fn ticks() -> Option<Ticks> {
    extern "C" {
        fn mach_host_self() -> u32;
        fn host_statistics(host: u32, flavor: i32, info: *mut u32, count: *mut u32) -> i32;
    }
    const HOST_CPU_LOAD_INFO: i32 = 3;
    static HOST: std::sync::LazyLock<u32> =
        std::sync::LazyLock::new(|| unsafe { mach_host_self() });
    // user, system, idle, nice
    let mut info = [0u32; 4];
    let mut count = info.len() as u32;
    let ok = unsafe { host_statistics(*HOST, HOST_CPU_LOAD_INFO, info.as_mut_ptr(), &mut count) };
    let [user, system, idle, nice] = info.map(u64::from);
    let busy = user + system + nice;
    (ok == 0).then_some((busy, busy + idle))
}

#[cfg(target_os = "linux")]
fn ticks() -> Option<Ticks> {
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let fields: Vec<u64> = stat
        .lines()
        .next()?
        .strip_prefix("cpu ")?
        .split_whitespace()
        .take(8)
        .filter_map(|v| v.parse().ok())
        .collect();
    // user nice system idle iowait irq softirq steal
    let total: u64 = fields.iter().sum();
    let idle = fields.get(3)? + fields.get(4)?;
    Some((total - idle, total))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn ticks() -> Option<Ticks> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_is_the_busy_share_and_unknown_after_a_restart_of_the_counters() {
        assert_eq!(load((100, 1_000), (350, 2_000)), Some(25.0));
        assert_eq!(load((100, 1_000), (100, 1_000)), None);
        assert_eq!(load((4_000, 9_000), (10, 20)), None);
    }

    #[test]
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn this_machine_reports_its_ticks() {
        let (busy, total) = ticks().expect("no reading");
        assert!(busy > 0 && total > busy);
    }
}
