use std::{fs, process::Command};

#[test]
fn corrupt_guest_fence_blocks_even_no_preflight_cpu_job_but_not_other_targets() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let cfg = root.join("keel.toml");
    fs::write(
        &cfg,
        format!(
            r#"state_dir="{0}/state"
lock_dir="{0}/locks"
[[nodes]]
name="gpu-node-1"
ssh_host="gpu-node-1"
[[nodes]]
name="other"
"#,
            root.display()
        ),
    )
    .unwrap();
    let state = root.join("locks/gpu-node-1/state");
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("guest-fence.json"), b"broken").unwrap();
    let run = |target: &str| {
        Command::new(env!("CARGO_BIN_EXE_keel"))
            .current_dir(root)
            .arg("--config")
            .arg(&cfg)
            .args([
                "run",
                "--node",
                target,
                "--no-preflight",
                "--gpu",
                "none",
                "--timeout",
                "1s",
                "--",
                "/usr/bin/touch",
                target,
            ])
            .output()
            .unwrap()
    };
    let blocked = run("gpu-node-1");
    assert_eq!(blocked.status.code(), Some(124));
    assert!(!root.join("gpu-node-1").exists());
    assert!(run("other").status.success());
    assert!(root.join("other").exists());
}
