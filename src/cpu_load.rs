//! Processor load of this machine, all cores together.

use crate::cpu::Ticks;
use std::sync::Mutex;

static LAST: Mutex<Option<Ticks>> = Mutex::new(None);

fn machine_ticks() -> Option<Ticks> {
    Ticks::now_all()
}

/// Average load in percent since the previous call; `None` on the first call and without a reading.
pub fn load_since_last_call() -> Option<f64> {
    let now = machine_ticks()?;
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
        let ticks = machine_ticks().expect("no reading");
        assert!(ticks.busy > 0 || ticks.idle > 0);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn linux_machine_load_ignores_cpu_affinity() {
        use std::os::unix::process::CommandExt;

        const CHILD_ENV: &str = "KEEL_TEST_PINNED_CPU_LOAD";
        let online = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        assert!(online >= 2, "expected at least 2 online CPUs, got {online}");

        if std::env::var_os(CHILD_ENV).is_none() {
            // Pin a child process so we never mutate the test runner's own affinity while
            // parallel tests read `/proc/self/status`.
            let mut orig: libc::cpu_set_t = unsafe { std::mem::zeroed() };
            let rc = unsafe {
                libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut orig)
            };
            assert_eq!(rc, 0, "sched_getaffinity failed");
            let first_cpu = (0..libc::CPU_SETSIZE as usize)
                .find(|&c| unsafe { libc::CPU_ISSET(c, &orig) })
                .expect("at least one allowed CPU");
            let mut pinned: libc::cpu_set_t = unsafe { std::mem::zeroed() };
            unsafe { libc::CPU_SET(first_cpu, &mut pinned) };

            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.env(CHILD_ENV, "1").args([
                "--exact",
                "cpu_load::tests::linux_machine_load_ignores_cpu_affinity",
                "--nocapture",
            ]);
            unsafe {
                cmd.pre_exec(move || {
                    if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &pinned)
                        != 0
                    {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let out = cmd.output().expect("spawn pinned child");
            assert!(
                out.status.success(),
                "pinned child failed:\n{}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            return;
        }

        let (before_one, cpus) = Ticks::now().expect("allowed ticks");
        assert_eq!(cpus, 1, "child process should be pinned to 1 CPU");
        let before_all = machine_ticks().expect("all ticks");

        std::thread::sleep(std::time::Duration::from_millis(200));

        let (after_one, _) = Ticks::now().expect("allowed ticks after");
        let after_all = machine_ticks().expect("all ticks after");

        let delta = |a: Ticks, b: Ticks| {
            u64::from(a.idle.wrapping_sub(b.idle)) + u64::from(a.busy.wrapping_sub(b.busy))
        };
        let delta_one = delta(after_one, before_one);
        let delta_all = delta(after_all, before_all);
        assert!(delta_one > 0, "expected ticks on pinned CPU");
        assert!(
            delta_all >= delta_one * 3 / 2,
            "expected all-CPU ticks ({delta_all}) to exceed single-CPU ticks ({delta_one})"
        );
    }
}
