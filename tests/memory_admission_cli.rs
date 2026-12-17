use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

struct Rig {
    temp: tempfile::TempDir,
    cfg: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let cfg = temp.path().join("keel.toml");
        fs::write(
            &cfg,
            format!(
                r#"state_dir = "{0}/state"
lock_dir = "{0}/locks"
[[nodes]]
name = "node-a"
ssh_host = "fixture-host"
resident_baseline_gb = 58.0
[[nodes]]
name = "node-b"
ssh_host = "fixture-host"
resident_baseline_gb = 58.0
"#,
                temp.path().display()
            ),
        )
        .unwrap();
        fs::create_dir(temp.path().join("state")).unwrap();
        Self { temp, cfg }
    }

    fn write_sample(&self, age: i64) {
        let sample = serde_json::json!({"samples":[{"at":chrono::Utc::now().timestamp()-age,
            "total_gb":275.0,"available_gb":217.0,"pressure":"normal"}], "reported":false});
        let path = self.temp.path().join("state/memory-node-a.json");
        fs::write(path.with_extension("tmp"), sample.to_string()).unwrap();
        fs::rename(path.with_extension("tmp"), path).unwrap();
    }

    fn keel(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_keel"));
        command
            .current_dir(self.temp.path())
            .arg("--config")
            .arg(&self.cfg)
            .args(args);
        command
    }

    fn hold(&self, node: &str, name: &str, ram: &str, key: Option<&str>) -> Child {
        let mut run = self.keel(&[
            "run",
            "--node",
            node,
            "--gpu",
            "none",
            "--no-preflight",
            "--ram",
            ram,
            "--timeout",
            "8s",
        ]);
        if let Some(k) = key {
            run.args(["--job-key", k]);
        }
        run.args(["--", "/bin/sh", "-c", "touch \"$1.started\"; for i in $(seq 1 150); do [ ! -f \"$1.go\" ] || exit 0; sleep 0.05; done; exit 99", "sh", name])
            .stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap()
    }

    fn started(&self, name: &str) -> bool {
        self.temp.path().join(format!("{name}.started")).exists()
    }

    fn allow_exit(&self, name: &str) {
        fs::write(self.temp.path().join(format!("{name}.go")), "").unwrap();
    }
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "condition never became true");
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn assert_duplicate(result: Output) {
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("duplicate job key"));
}

fn exists(dir: &Path, file: &str) -> bool {
    dir.join(file).exists()
}

#[test]
fn two_64_gb_runs_share_host_and_third_waits_for_a_release() {
    let rig = Rig::new();
    rig.write_sample(60);
    let stale = rig
        .keel(&[
            "run",
            "--node",
            "node-a",
            "--gpu",
            "none",
            "--no-preflight",
            "--ram",
            "64",
            "--timeout",
            "1s",
            "--",
            "/usr/bin/touch",
            "stale-started",
        ])
        .output()
        .unwrap();
    assert_eq!(stale.status.code(), Some(124));
    assert!(String::from_utf8_lossy(&stale.stderr).contains("stale memory telemetry"));
    assert!(!exists(rig.temp.path(), "stale-started"));

    rig.write_sample(0);
    let mut first = rig.hold("node-a", "first", "64", None);
    let mut second = rig.hold("node-b", "second", "64", None);
    wait_for(|| rig.started("first") && rig.started("second"));
    let mut third = rig.hold("node-b", "third", "64", None);
    wait_for(|| {
        let out = rig.keel(&["queue", "--json"]).output().unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
        rows.iter().filter(|row| row["state"] == "active").count() == 2
            && rows
                .iter()
                .any(|row| row["state"] == "queued" && row["ram_gb"] == 64.0)
    });
    assert!(!rig.started("third"));
    rig.allow_exit("first");
    assert!(first.wait().unwrap().success());
    wait_for(|| rig.started("third"));
    assert!(second.try_wait().unwrap().is_none());
    rig.allow_exit("second");
    rig.allow_exit("third");
    assert!(second.wait().unwrap().success());
    assert!(third.wait().unwrap().success());
}

#[test]
fn queued_and_orphaned_job_keys_refuse_resumes_then_become_reusable() {
    let rig = Rig::new();
    let run = [
        "run",
        "--node",
        "node-a",
        "--gpu",
        "none",
        "--no-preflight",
        "--job-key",
        "resume-one",
        "--",
        "/usr/bin/true",
    ];
    let enqueue = [
        "enqueue",
        "--node",
        "node-a",
        "--gpu",
        "none",
        "--no-preflight",
        "--ram",
        "1",
        "--job-key",
        "resume-one",
        "--",
        "/usr/bin/touch",
        "durable-started",
    ];
    let queued = rig.keel(&enqueue).output().unwrap();
    assert!(queued.status.success());
    assert!(!exists(rig.temp.path(), "durable-started"));
    assert_duplicate(rig.keel(&enqueue).output().unwrap());
    assert_duplicate(rig.keel(&run).output().unwrap());
    rig.write_sample(0);
    wait_for(|| exists(rig.temp.path(), "durable-started"));
    wait_for(|| rig.keel(&run).output().unwrap().status.success());

    let mut running = rig.hold("node-b", "orphan", "0", Some("resume-one"));
    wait_for(|| rig.started("orphan"));
    running.kill().unwrap();
    running.wait().unwrap();
    assert_duplicate(rig.keel(&run).output().unwrap());
    assert_duplicate(rig.keel(&enqueue).output().unwrap());
    rig.allow_exit("orphan");
    wait_for(|| rig.keel(&run).output().unwrap().status.success());
}
