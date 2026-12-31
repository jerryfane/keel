//! Receipts of attached `keel run` leases, driven through the real binary.

use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// One start scans every process of the host several times, which takes seconds under load.
const WAIT: Duration = Duration::from_secs(60);
const LEASE: &str = "keel-00000000000000a1";

struct Rig {
    tmp: tempfile::TempDir,
}

impl Rig {
    fn new() -> Rig {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().display().to_string();
        fs::write(
            tmp.path().join("keel.toml"),
            format!(
                r#"state_dir = "{root}/state"
lock_dir = "{root}/locks"
[[nodes]]
name = "gpu-1"
lock_target = "gpu-1"
kind = "linux-nvidia"
ssh_host = "gpu-1"
"#
            ),
        )
        .unwrap();
        Rig { tmp }
    }

    fn keel(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_keel"));
        cmd.arg("--config")
            .arg(self.tmp.path().join("keel.toml"))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd
    }

    fn run(&self, flags: &[&str], script: &str) -> Child {
        let mut args = vec!["run", "--node", "gpu-1", "--no-preflight", "--ram", "0"];
        args.extend(["--owner", "worker"]);
        args.extend(flags);
        args.extend(["--", "/bin/sh", "-c", script]);
        self.keel(&args).spawn().unwrap()
    }

    /// Exit code and parsed output of `keel receipt`.
    fn receipt(&self, args: &[&str]) -> (i32, Value) {
        let mut all = vec!["receipt"];
        all.extend(args);
        let out = self.keel(&all).stdout(Stdio::piped()).output().unwrap();
        let parsed = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
        (out.status.code().unwrap(), parsed)
    }

    fn only(&self, lease: &str) -> Value {
        let (code, out) = self.receipt(&[lease]);
        assert_eq!(code, 0, "{out}");
        assert_eq!(out["receipts"].as_array().unwrap().len(), 1, "{out}");
        assert_eq!(out["unreadable"].as_array().unwrap().len(), 0, "{out}");
        out["receipts"][0].clone()
    }

    fn wait_status(&self, lease: &str, want: &str) -> Value {
        wait_for(want, || {
            let (_, out) = self.receipt(&[lease]);
            (out["receipts"][0]["status"] == want).then(|| out["receipts"][0].clone())
        })
    }

    fn files(&self) -> Vec<PathBuf> {
        fs::read_dir(self.tmp.path().join("locks/receipts"))
            .map(|d| {
                d.map(|e| e.unwrap().path())
                    .filter(|p| p.extension().is_some_and(|x| x == "json"))
                    .collect()
            })
            .unwrap_or_default()
    }
}

fn wait_for<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(found) = probe() {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn signal(child: &Child, sig: i32) {
    assert_eq!(unsafe { libc::kill(child.id() as i32, sig) }, 0);
}

fn secs_between(from: &Value, to: &Value) -> i64 {
    let parse = |v: &Value| chrono::DateTime::parse_from_rfc3339(v.as_str().unwrap()).unwrap();
    (parse(to) - parse(from)).num_milliseconds() / 1000
}

#[test]
fn finished_run_records_grant_expiry_release_and_exit() {
    let rig = Rig::new();
    let flags = [
        "--lease-id",
        LEASE,
        "--max",
        "90s",
        "--timeout",
        "30s",
        "--job-key",
        "secret-key",
        "--tag",
        "campaign=qwen4",
        "--tag",
        "trial=17",
    ];
    let code = rig.run(&flags, "exit 7").wait().unwrap().code();
    assert_eq!(code, Some(7));
    let view = rig.only(LEASE);
    let r = &view["receipt"];
    assert_eq!(view["status"], "closed");
    assert_eq!(view["observed"], Value::Null);
    assert_eq!(r["owner"], "worker");
    assert_eq!(r["grant"]["targets"], serde_json::json!(["gpu-1"]));
    assert_eq!(r["grant"]["max_secs"], 90);
    let grant = &r["grant"];
    assert_eq!(
        secs_between(&grant["started_at"], &grant["lease_expires_at"]),
        90
    );
    assert_eq!(
        secs_between(&r["requested_at"], &r["queue_deadline_at"]),
        30
    );
    assert_eq!(r["end"]["reason"], "command_exited");
    assert_eq!(r["end"]["keel_exit_code"], 7);
    assert_eq!(r["end"]["command_exit_code"], 7);
    assert_eq!(r["end"]["leftover_processes"], false);
    assert!(secs_between(&grant["granted_at"], &r["end"]["released_at"]) >= 0);
    assert!(r["end"]["held_ms"].is_u64());
    assert_eq!(r["end"]["released_at"], r["end"]["locks_dropped_at"]);
    assert!(r["boot_id"].as_str().unwrap().len() >= 32);
    // Found by job key, without storing the key or the command.
    let raw = fs::read_to_string(&rig.files()[0]).unwrap();
    assert!(!raw.contains("secret-key") && !raw.contains("exit 7"));
    assert_eq!(rig.receipt(&["--job-key", "secret-key"]).0, 0);
    assert_eq!(rig.receipt(&["--job-key", "other"]).0, 1);
    assert_eq!(r["tags"]["trial"], "17");
    assert_eq!(rig.receipt(&["--tag", "campaign=qwen4"]).0, 0);
    assert_eq!(
        rig.receipt(&["--tag", "campaign=qwen4", "--tag", "trial=18"])
            .0,
        1
    );
}

#[test]
fn command_killed_by_a_signal_is_recorded_as_that_signal() {
    let rig = Rig::new();
    rig.run(&["--lease-id", LEASE], "kill -9 $$")
        .wait()
        .unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    assert_eq!(end["reason"], "command_exited");
    assert_eq!(end["command_signal"], 9);
    assert_eq!(end["command_exit_code"], Value::Null);
}

#[test]
fn interruption_while_running_closes_the_receipt() {
    let rig = Rig::new();
    let mut run = rig.run(&["--lease-id", LEASE], "exec sleep 60");
    let live = rig.wait_status(LEASE, "running");
    assert_eq!(live["observed"]["supervisor"], "alive");
    assert_eq!(live["receipt"]["end"], Value::Null);
    assert!(rig.keel(&["release", LEASE]).status().unwrap().success());
    assert_eq!(run.wait().unwrap().code(), Some(130));
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    assert_eq!(end["reason"], "interrupted");
    assert_eq!(end["keel_exit_code"], 130);
    assert_eq!(end["command_signal"], 15);
    assert!(end["released_at"].is_string());
}

#[test]
fn killed_supervisor_stays_unknown_and_nothing_backfills_an_end() {
    let rig = Rig::new();
    let mut run = rig.run(
        &["--lease-id", LEASE, "--job-key", "crash"],
        "exec sleep 60",
    );
    let live = rig.wait_status(LEASE, "running");
    let before = fs::read(&rig.files()[0]).unwrap();
    signal(&run, libc::SIGKILL);
    run.wait().unwrap();

    let view = rig.only(LEASE);
    assert_eq!(view["status"], "unknown");
    assert_eq!(view["observed"]["supervisor"], "gone");
    // The command survived its supervisor and still holds the lease.
    assert_eq!(view["observed"]["command"], "alive");
    assert_eq!(view["receipt"]["end"], Value::Null);

    let command = live["receipt"]["command"]["pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(command, libc::SIGKILL) }, 0);
    wait_for("command to vanish", || {
        (rig.only(LEASE)["observed"]["command"] == "gone").then_some(())
    });
    assert!(rig.keel(&["daemon", "--once"]).status().unwrap().success());
    // The next run with the same key and lease ID gets its own receipt.
    let again = ["--lease-id", LEASE, "--job-key", "crash"];
    assert!(rig.run(&again, "true").wait().unwrap().success());
    let (_, out) = rig.receipt(&[LEASE]);
    assert_eq!(out["receipts"][0]["status"], "closed");
    assert_eq!(out["receipts"][1]["status"], "unknown");
    assert!(
        rig.files().iter().any(|f| fs::read(f).unwrap() == before),
        "the unfinished receipt was changed"
    );
}

#[test]
fn queue_timeout_and_interruption_before_grant_have_no_grant_or_release() {
    let rig = Rig::new();
    let mut holder = rig.run(&["--lease-id", LEASE], "exec sleep 60");
    rig.wait_status(LEASE, "running");

    let late = "keel-00000000000000b1";
    let code = rig
        .run(&["--lease-id", late, "--timeout", "1s"], "true")
        .wait()
        .unwrap()
        .code();
    assert_eq!(code, Some(124));
    let stopped = "keel-00000000000000b2";
    let mut waiting = rig.run(&["--lease-id", stopped], "true");
    rig.wait_status(stopped, "requested");
    // Its signal handlers are in place before the receipt is written.
    signal(&waiting, libc::SIGTERM);
    assert_eq!(waiting.wait().unwrap().code(), Some(130));

    for (lease, reason) in [
        (late, "queue_timeout"),
        (stopped, "interrupted_before_grant"),
    ] {
        let r = rig.only(lease)["receipt"].clone();
        assert_eq!(r["end"]["reason"], reason);
        assert_eq!(r["grant"], Value::Null);
        assert_eq!(r["end"]["released_at"], Value::Null);
        assert_eq!(r["end"]["held_ms"], Value::Null);
    }
    signal(&holder, libc::SIGTERM);
    holder.wait().unwrap();
}

#[test]
fn reached_run_limit_is_a_lease_expiry() {
    let rig = Rig::new();
    let code = rig
        .run(&["--lease-id", LEASE, "--max", "1s"], "exec sleep 60")
        .wait()
        .unwrap()
        .code();
    assert_eq!(code, Some(124));
    let r = rig.only(LEASE)["receipt"].clone();
    assert_eq!(r["end"]["reason"], "lease_expired");
    assert!(r["end"]["held_ms"].as_u64().unwrap() >= 1000);
}

#[test]
fn command_that_cannot_start_is_granted_then_start_failed() {
    let rig = Rig::new();
    let args = [
        "run",
        "--node",
        "gpu-1",
        "--no-preflight",
        "--ram",
        "0",
        "--lease-id",
        LEASE,
        "--",
        "/nonexistent-command",
    ];
    assert!(!rig.keel(&args).status().unwrap().success());
    let r = rig.only(LEASE)["receipt"].clone();
    assert_eq!(r["end"]["reason"], "start_failed");
    assert!(r["grant"]["granted_at"].is_string());
    assert_eq!(r["grant"]["lease_expires_at"], Value::Null);
    assert!(r["end"]["released_at"].is_string());
}

/// A process that left the command's process group still holds the locks it inherited.
#[test]
fn detached_descendant_means_no_claimed_release() {
    let rig = Rig::new();
    let pid_file = rig.tmp.path().join("pid");
    // `setsid` is no macOS command; perl's is on both systems.
    let script = format!(
        "perl -MPOSIX -e 'exit if fork; setsid; open F, q(>), q({}); print F $$; close F; sleep 60'; \
         while [ ! -s '{}' ]; do sleep 0.05; done",
        pid_file.display(),
        pid_file.display()
    );
    rig.run(&["--lease-id", LEASE], &script).wait().unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    // The lease really is still held: the next run cannot get it.
    let next = rig.run(&["--timeout", "1s"], "true").wait().unwrap().code();
    let pid: i32 = fs::read_to_string(pid_file).unwrap().parse().unwrap();
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    assert_eq!(next, Some(124));
    assert_eq!(end["leftover_processes"], true);
    assert_eq!(end["released_at"], Value::Null);
    assert_eq!(end["held_ms"], Value::Null);
}

/// The next run takes the lease at once; that must not look like a leftover of the first.
#[test]
fn release_is_claimed_although_the_next_run_already_holds_the_lease() {
    let rig = Rig::new();
    let mut first = rig.run(&["--lease-id", LEASE], "exec sleep 60");
    rig.wait_status(LEASE, "running");
    let next = "keel-00000000000000a2";
    let mut second = rig.run(&["--lease-id", next], "exec sleep 60");
    rig.wait_status(next, "requested");
    signal(&first, libc::SIGTERM);
    first.wait().unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    assert_eq!(end["leftover_processes"], false);
    assert_eq!(end["released_at"], end["locks_dropped_at"]);
    rig.wait_status(next, "running");
    signal(&second, libc::SIGTERM);
    second.wait().unwrap();
}

/// Without GPU locks nothing is left to hold, whatever the command leaves behind.
#[test]
fn cpu_only_run_is_released_although_a_background_process_survives() {
    let rig = Rig::new();
    let script = "sleep 30 >/dev/null 2>&1 & echo $! > \"$0\"";
    let pid_file = rig.tmp.path().join("pid");
    let status = rig
        .keel(&["run", "--node", "gpu-1", "--no-preflight", "--ram", "0"])
        .args(["--gpu", "none", "--lease-id", LEASE])
        .args(["--", "/bin/sh", "-c", script])
        .arg(&pid_file)
        .status()
        .unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    let pid: i32 = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    assert!(status.success());
    assert_eq!(end["leftover_processes"], false);
    assert_eq!(end["released_at"], end["locks_dropped_at"]);
    assert!(end["held_ms"].is_u64());
}

/// The start notice can block for its three attempts of ten seconds each.
#[test]
fn command_is_recorded_before_the_start_notice_is_delivered() {
    let rig = Rig::new();
    let go = rig.tmp.path().join("go");
    let config = rig.tmp.path().join("keel.toml");
    let text = fs::read_to_string(&config).unwrap();
    let notifier = format!(
        "notify_targets = [\"worker\"]\nnotify_command = [\"/bin/sh\", \"-c\", \"until [ -e '{}' ]; do sleep 0.1; done\"]\n{text}",
        go.display()
    );
    fs::write(&config, notifier).unwrap();
    let begun = Instant::now();
    let mut run = rig.run(
        &["--lease-id", LEASE, "--notify", "worker"],
        "exec sleep 60",
    );
    let live = rig.wait_status(LEASE, "running");
    let waited = begun.elapsed();
    fs::write(&go, "").unwrap();
    signal(&run, libc::SIGTERM);
    run.wait().unwrap();
    assert!(waited < Duration::from_secs(29), "{waited:?}");
    assert!(live["receipt"]["command"]["pid"].is_u64(), "{live}");
}

#[test]
fn unverified_remote_command_means_no_claimed_release() {
    let rig = Rig::new();
    let config = rig.tmp.path().join("keel.toml");
    let text = fs::read_to_string(&config).unwrap();
    // A reserved name that never resolves: the remote end stays unknown.
    fs::write(
        &config,
        text.replace("ssh_host = \"gpu-1\"", "ssh_host = \"keel-test.invalid\""),
    )
    .unwrap();
    rig.run(&["--lease-id", LEASE, "--remote"], "true")
        .wait()
        .unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    assert_eq!(end["remote_unverified"], true);
    assert!(end["locks_dropped_at"].is_string());
    assert_eq!(end["released_at"], Value::Null);
    assert_eq!(end["held_ms"], Value::Null);
}

/// The command ends at once on SIGTERM, a process of its group two seconds later.
#[test]
fn command_end_is_not_delayed_by_the_rest_of_its_group() {
    let rig = Rig::new();
    let ready = rig.tmp.path().join("ready");
    let script = format!(
        "(trap 'sleep 2; exit' TERM; : > '{}'; sleep 60 & wait) & exec sleep 60",
        ready.display()
    );
    let mut run = rig.run(&["--lease-id", LEASE], &script);
    wait_for("the trap", || ready.exists().then_some(()));
    signal(&run, libc::SIGTERM);
    run.wait().unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    assert_eq!(end["command_signal"], 15);
    let lag = secs_between(&end["command_ended_at"], &end["locks_dropped_at"]);
    assert!(lag >= 1, "{end}");
}

#[test]
fn surviving_background_process_means_no_claimed_release() {
    let rig = Rig::new();
    let pid_file = rig.tmp.path().join("pid");
    let script = format!("sleep 60 & echo $! > '{}'", pid_file.display());
    rig.run(&["--lease-id", LEASE], &script).wait().unwrap();
    let end = rig.only(LEASE)["receipt"]["end"].clone();
    let pid: i32 = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    unsafe { libc::kill(pid, libc::SIGKILL) };
    assert_eq!(end["reason"], "command_exited");
    assert_eq!(end["leftover_processes"], true);
    assert!(end["locks_dropped_at"].is_string());
    assert_eq!(end["released_at"], Value::Null);
    assert_eq!(end["held_ms"], Value::Null);
}

#[test]
fn concurrent_and_duplicate_runs_keep_separate_receipts() {
    let rig = Rig::new();
    // Two waves of 4 concurrent runs reusing the same 4 lease IDs: upstream now rejects two
    // simultaneously active reservations with the same lease ID, so sequential reuse across
    // concurrent waves tests both parallel receipt creation and duplicate lease-ID separation.
    for _wave in 0..2 {
        let mut runs: Vec<Child> = (0..4)
            .map(|i| {
                let lease = format!("keel-{:016x}", 0xc0 + i);
                rig.run(&["--lease-id", &lease, "--gpu", "none"], "exit 0")
            })
            .collect();
        for run in &mut runs {
            assert!(run.wait().unwrap().success());
        }
    }
    assert_eq!(rig.files().len(), 8);
    for i in 0..4 {
        let (_, out) = rig.receipt(&[&format!("keel-{:016x}", 0xc0 + i)]);
        let found = out["receipts"].as_array().unwrap();
        assert_eq!(found.len(), 2, "{out}");
        assert_ne!(found[0]["receipt"]["run_id"], found[1]["receipt"]["run_id"]);
        assert!(found.iter().all(|r| r["status"] == "closed"));
    }

    // A refused duplicate job key leaves the first run's receipt alone and adds none.
    let mut first = rig.run(&["--lease-id", LEASE, "--job-key", "k"], "exec sleep 60");
    rig.wait_status(LEASE, "running");
    let second = rig.run(&["--job-key", "k"], "true").wait().unwrap();
    assert!(!second.success());
    assert_eq!(rig.files().len(), 9);
    assert_eq!(rig.only(LEASE)["status"], "running");
    signal(&first, libc::SIGTERM);
    first.wait().unwrap();
}

#[test]
fn a_list_says_when_it_is_incomplete_and_filters_by_owner_and_time() {
    let rig = Rig::new();
    for i in 0..3 {
        let lease = format!("keel-{:016x}", 0xd0 + i);
        rig.run(&["--lease-id", &lease, "--gpu", "none"], "true")
            .wait()
            .unwrap();
    }
    let (_, all) = rig.receipt(&["--owner", "worker"]);
    assert_eq!(all["matched"], 3);
    assert_eq!(all["truncated"], false);
    assert_eq!(all["pruned_through"], Value::Null);
    let (_, two) = rig.receipt(&["--limit", "2"]);
    assert_eq!(two["matched"], 3);
    assert_eq!(two["truncated"], true);
    assert_eq!(two["receipts"].as_array().unwrap().len(), 2);
    assert_eq!(rig.receipt(&["--owner", "other"]).0, 1);

    // `--since` includes its own moment, `--until` does not.
    let newest = all["receipts"][0]["receipt"]["requested_at"]
        .as_str()
        .unwrap();
    assert_eq!(rig.receipt(&["--since", newest]).1["matched"], 1);
    assert_eq!(rig.receipt(&["--until", newest]).1["matched"], 2);

    // A damaged file is named, also beyond the limit.
    let name = "keel-00000000000000d0.5-1.json";
    fs::write(rig.tmp.path().join("locks/receipts").join(name), "{").unwrap();
    let (_, damaged) = rig.receipt(&["--limit", "1"]);
    let unreadable = damaged["unreadable"].as_array().unwrap();
    assert_eq!(unreadable.len(), 1);
    assert!(unreadable[0].as_str().unwrap().starts_with(name));
}

#[test]
fn missing_history_is_not_found_and_an_unwritable_receipt_never_stops_a_run() {
    let rig = Rig::new();
    let (code, out) = rig.receipt(&[LEASE]);
    assert_eq!(code, 1);
    assert_eq!(out["receipts"], serde_json::json!([]));
    assert!(
        !rig.tmp.path().join("locks").exists(),
        "reading must not write"
    );
    fs::create_dir_all(rig.tmp.path().join("locks")).unwrap();
    fs::write(rig.tmp.path().join("locks/receipts"), "in the way").unwrap();
    assert!(rig
        .run(&["--lease-id", LEASE], "true")
        .wait()
        .unwrap()
        .success());
}

#[test]
fn enqueued_jobs_keep_their_own_record_and_get_no_receipt() {
    let rig = Rig::new();
    let args = [
        "enqueue",
        "--node",
        "gpu-1",
        "--no-preflight",
        "--ram",
        "0",
        "--",
        "/bin/sh",
        "-c",
        "exit 0",
    ];
    assert!(rig.keel(&args).status().unwrap().success());
    wait_for("the enqueued job to finish", || {
        let out = rig
            .keel(&["queue", "--history", "--json"])
            .stdout(Stdio::piped())
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .contains("\"completed\"")
            .then_some(())
    });
    assert!(rig.files().is_empty());
}
