//! A sample that shows GPU work outside Keel is checked again live before a run waits for it.
//! Real binary, real collector; only the macOS tools that read the hardware are replaced.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

struct Rig {
    tmp: tempfile::TempDir,
}

impl Rig {
    /// A Mac whose last sample shows a GPU at 90% without a lease.
    fn sampled_busy() -> Rig {
        let rig = Rig {
            tmp: tempfile::tempdir().unwrap(),
        };
        let root = rig.tmp.path().display().to_string();
        let hint = rig.worker();
        let hint = hint.file_name().unwrap().to_str().unwrap();
        fs::write(
            rig.path("keel.toml"),
            format!(
                r#"state_dir = "{root}/state"
lock_dir = "{root}/locks"
gpu_process_hints = ["{hint}"]
[[nodes]]
name = "mac-1"
lock_target = "mac-1"
kind = "macos"
"#
            ),
        )
        .unwrap();
        fs::create_dir(rig.path("bin")).unwrap();
        rig.tool("sysctl", "echo 274877906944");
        rig.tool(
            "vm_stat",
            r#"cat <<'E'
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                                  8472551.
Pages active:                                3952672.
Pages inactive:                              3933611.
Pages speculative:                             18306.
Pages wired down:                             400000.
Pages purgeable:                               10000.
File-backed pages:                           1000000.
Pages occupied by compressor:                      0.
E"#,
        );
        // Prints the first line of `util` and drops it, except for the last one.
        rig.tool(
            "ioreg",
            &format!(
                r#"f="{root}/util"; u=$(head -n 1 "$f")
if [ "$(wc -l < "$f")" -gt 1 ]; then tail -n +2 "$f" > "$f.new"; mv "$f.new" "$f"; fi
if [ "$u" = broken ]; then exit 1; fi
if [ "$u" = no-memory ]; then echo '"PerformanceStatistics" = {{"Device Utilization %"=3}}'; exit; fi
echo "\"PerformanceStatistics\" = {{\"Alloc system memory\"=1000,\"Device Utilization %\"=$u}}""#
            ),
        );
        rig.gpu(&["90"]);
        let out = rig.keel(&["collect", "--once"]);
        assert!(out.status.success(), "{out:?}");
        let state = fs::read_to_string(rig.path("state/state.json")).unwrap();
        let state: serde_json::Value = serde_json::from_str(&state).unwrap();
        assert_eq!(state["nodes"][0]["external_manual_busy"], true, "{state}");
        rig
    }

    /// A program that counts as GPU work by its name, which no other test uses.
    fn worker(&self) -> PathBuf {
        let unique = self.tmp.path().file_name().unwrap().to_str().unwrap();
        self.path(&format!("worker{unique}"))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    fn tool(&self, name: &str, body: &str) {
        let path = self.path("bin").join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn gpu(&self, readings: &[&str]) {
        fs::write(self.path("util"), readings.join("\n") + "\n").unwrap();
    }

    fn keel(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn command(&self, args: &[&str]) -> Command {
        let path = format!(
            "{}:{}",
            self.path("bin").display(),
            std::env::var("PATH").unwrap()
        );
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_keel"));
        cmd.env("PATH", path)
            .arg("--config")
            .arg(self.path("keel.toml"))
            .args(args);
        cmd
    }

    /// Whether a run gets the GPU within its queue timeout.
    fn runs(&self, gpu: &str) -> bool {
        let ran = self.path("ran");
        let _ = fs::remove_file(&ran);
        let out = self.keel(&[
            "run",
            "--owner",
            "next",
            "--node",
            "mac-1",
            "--ram",
            "0",
            "--gpu",
            gpu,
            "--timeout",
            "8",
            "--",
            "touch",
            ran.to_str().unwrap(),
        ]);
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.success(), ran.exists(), "{text}");
        if !ran.exists() {
            assert!(text.contains("external/manual GPU"), "{text}");
        }
        ran.exists()
    }
}

/// Two runs share the GPU: the worker of the first is not taken for work outside Keel, and the same
/// program started without Keel is.
#[test]
fn only_a_worker_without_a_lease_counts_as_outside_work() {
    let rig = Rig::sampled_busy();
    // A real program: Keel ignores shells, also when a script has the name it looks for.
    std::os::unix::fs::symlink("/bin/sleep", rig.worker()).unwrap();
    rig.gpu(&["3"]);
    let worker = rig.worker().display().to_string();
    let mut first = rig
        .command(&["run", "--owner", "first", "--node", "mac-1", "--ram", "0"])
        .args(["--gpu", "shared", "--timeout", "30", "--", &worker, "300"])
        .spawn()
        .unwrap();
    let sample = || {
        assert!(rig.keel(&["collect", "--once"]).status.success());
        let raw = fs::read_to_string(rig.path("state/state.json")).unwrap();
        serde_json::from_str::<serde_json::Value>(&raw).unwrap()["nodes"][0].clone()
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut node = sample();
    while node["compute_apps"][0]["leased"] != true && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
        node = sample();
    }
    assert_eq!(node["compute_apps"][0]["leased"], true, "{node}");
    assert_eq!(node["external_manual_busy"], false, "{node}");
    let shared = rig.runs("shared");

    let pid = first.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    first.wait().unwrap();
    assert!(shared, "the second run did not get the shared GPU");

    let mut outside = Command::new(rig.worker()).arg("300").spawn().unwrap();
    let node = sample();
    let ran = rig.runs("shared");
    outside.kill().unwrap();
    outside.wait().unwrap();
    assert_eq!(node["external_manual_busy"], true, "{node}");
    assert!(!ran);
}

#[test]
fn work_that_ended_after_the_sample_does_not_hold_the_next_run() {
    for gpu in ["shared", "exclusive"] {
        let rig = Rig::sampled_busy();
        rig.gpu(&["3"]);
        // Nothing takes a new sample here, so without a recheck the run times out.
        assert!(rig.runs(gpu), "{gpu}");
    }
}

#[test]
fn work_outside_keel_still_holds_the_next_run() {
    let rig = Rig::sampled_busy();
    assert!(!rig.runs("shared"), "GPU still busy");
    assert!(!rig.runs("exclusive"), "GPU still busy");
}

#[test]
fn a_short_pause_between_two_bursts_is_not_enough() {
    let rig = Rig::sampled_busy();
    rig.gpu(&["3", "3", "90"].repeat(20));
    assert!(!rig.runs("exclusive"));
}

/// GPU load next to a live lease could be that lease's own, so only a new sample may clear it.
#[test]
fn a_live_lease_does_not_hide_work_outside_keel() {
    let rig = Rig::sampled_busy();
    rig.gpu(&["3"]);
    let started = rig.path("started");
    let script = format!("touch '{}'; exec sleep 60", started.display());
    let mut first = rig
        .command(&[
            "run", "--owner", "first", "--node", "mac-1", "--ram", "0", "--gpu", "shared", "--",
            "sh", "-c", &script,
        ])
        .spawn()
        .unwrap();
    let asked = Instant::now();
    while !started.exists() {
        assert!(asked.elapsed().as_secs() < 25, "first run never started");
        std::thread::sleep(Duration::from_millis(50));
    }
    rig.gpu(&["90"]);
    let second = rig.runs("shared");
    unsafe { libc::kill(first.id() as i32, libc::SIGTERM) };
    first.wait().unwrap();
    assert!(!second);
}

#[test]
fn a_failed_reading_never_counts_as_free() {
    let rig = Rig::sampled_busy();
    for reading in ["broken", "no-memory"] {
        rig.gpu(&[reading]);
        assert!(!rig.runs("exclusive"), "{reading}");
    }
}
