use super::*;
use crate::queue::reserve_ram_atomic;

fn normal(at: i64, total: f64, available: f64) -> Sample {
    Sample::new(at, total, available, Pressure::Normal, Some(40_000_000_000))
}

#[cfg(target_os = "macos")]
#[test]
fn footprint_credit_includes_allocations_outside_rss() {
    let p = Process {
        pid: std::process::id(),
        ppid: 1,
        comm: "worker".into(),
        start_time: String::new(),
        rss_gb: 0.0,
    };
    assert!(credited_gb(&p) > p.rss_gb);
}

#[tokio::test]
async fn standby_collector_publishes_after_the_owner_exits() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = KeelConfig {
        state_dir: tmp.path().to_owned(),
        lock_dir: tmp.path().join("locks"),
        ..Default::default()
    };
    let node = &cfg.nodes[0];
    let path = host_sample_path(&cfg, node);
    let owner = locked_file(&path.with_extension("lock"), true, 0o644).unwrap();
    let standby = monitor(&cfg, node);
    tokio::pin!(standby);
    tokio::select! {
        biased;
        result = &mut standby => panic!("standby exited: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    assert!(!path.exists());
    drop(owner);
    tokio::select! {
        result = standby => panic!("standby exited: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(SAMPLE_SECS as u64 + 2)) => {}
    }
    assert!(load(&path).is_some_and(|guard| !guard.samples.is_empty()));
}

#[test]
fn proportional_floors_and_shared_host_reservations() {
    let tmp = tempfile::tempdir().unwrap();
    let node = |name: &str| NodeConfig {
        name: name.into(),
        lock_target: name.into(),
        resident_baseline_gb: 58.0,
        ..Default::default()
    };
    let cfg = KeelConfig {
        lock_dir: tmp.path().join("locks"),
        legacy_lock_dir: None,
        nodes: vec![node("gpu-a"), node("gpu-b")],
        ..Default::default()
    };
    for (total, floor) in [(275.0, 77.0), (128.0, 35.84), (32.0, 8.96)] {
        assert!((cfg.nodes[0].memory_floor(total) - floor).abs() < 1e-10);
    }
    let reserve = |target, id| {
        reserve_ram_atomic(&cfg, target, id, "test", 64.0, false, Some((275.0, 217.0)))
    };
    let first = reserve("gpu-a", "keel-0000000000000001").unwrap();
    let second = reserve("gpu-b", "keel-0000000000000002").unwrap();
    assert!(reserve("gpu-b", "keel-0000000000000003")
        .err()
        .unwrap()
        .contains("headroom"));
    drop(first);
    let third = reserve("gpu-b", "keel-0000000000000003").unwrap();
    drop((second, third));
    let overridden = NodeConfig {
        min_free_ram_pct: Some(50.0),
        min_free_ram_gb: Some(10.0),
        ..Default::default()
    };
    assert_eq!(overridden.memory_floor(128.0), 10.0);
}

#[test]
fn incident_replay_detects_initial_drop_records_once_and_requires_60_seconds() {
    let mut guard = Guard::default();
    let total = 274.88;
    let floor = NodeConfig::default().memory_floor(total);
    let data = [
        (0, 200.32),
        (5, 163.81),
        (10, 127.30),
        (15, 90.79),
        (20, 54.28),
    ];
    let dir = tempfile::tempdir().unwrap();
    let raw: String = (22..122)
        .map(|p| format!("{p} 1 8000000 Fri Dec 11 07:47:21 2026 /opt/hidden/python\n"))
        .collect();
    let all = parse_processes(&raw);
    for (t, avail) in data {
        if let Some(reason) = guard.observe(normal(t, total, avail), floor, 60) {
            assert_eq!((t, reason), (5, Hold::SharpDrop));
            write_receipt(dir.path(), "test-host", &guard, reason, floor, &all, &[]).unwrap();
            guard.reported = true;
        }
    }
    let receipt = fs::read_to_string(dir.path().join("memory-incidents.jsonl")).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&receipt).unwrap();
    assert_eq!(receipt.lines().count(), 1);
    assert!(!receipt.contains("/opt/hidden"));
    let trees = parsed["process_trees"].as_array().unwrap();
    assert_eq!(trees.len(), MAX_TREES);
    assert_eq!(trees[0]["root"]["comm"], "python");
    assert_eq!(parsed["samples"][1]["swap_out_gb_per_second"], 0.0);
    assert!(guard.fresh(20).is_err());
    for t in (25..85).step_by(5) {
        assert_eq!(guard.observe(normal(t, total, 210.0), floor, 60), None);
        assert!(guard.fresh(t).is_err());
    }
    assert_eq!(guard.observe(normal(85, total, 210.0), floor, 60), None);
    assert!(guard.fresh(85).is_ok());
    for t in (90..240).step_by(5) {
        guard.observe(normal(t, total, 210.0), floor, 60);
    }
    assert_eq!(guard.samples.len(), RING_CAP);
}

#[test]
fn linux_pressure_and_flat_swap_are_independent() {
    let mem = "MemTotal: 125000000 kB\nMemAvailable: 100000000 kB\nSwapTotal: 50000000 kB\nSwapFree: 1 kB\n";
    let mut guard = Guard::default();
    for t in (0..100).step_by(5) {
        let sample = linux_sample(
            t,
            mem,
            "pswpout 6000000\n",
            "full avg10=0.00 total=5000000\n",
            4096,
        )
        .unwrap();
        assert_eq!(guard.observe(sample, 35.84, 60), None);
        assert!(guard.fresh(t).is_ok());
    }
    let sample = linux_sample(100, mem, "pswpout 6000000\n", "full avg10=3.00\n", 4096).unwrap();
    assert_eq!(guard.observe(sample, 35.84, 60), Some(Hold::Pressure));
    let sample = linux_sample(105, mem, "pswpout 6100000\n", "full avg10=10.00\n", 4096).unwrap();
    assert_eq!(sample.pressure, Pressure::Critical);
    guard.observe(sample, 35.84, 60);
    assert!(
        guard
            .samples
            .back()
            .unwrap()
            .swap_out_gb_per_second
            .unwrap()
            > 0.0
    );
    let low = "MemTotal: 31250000 kB\nMemAvailable: 1000000 kB\n";
    assert_eq!(
        linux_sample(0, low, "", "", 4096).unwrap().pressure,
        Pressure::Warning
    );
    assert!(linux_sample(0, "MemTotal: 31250000 kB\n", "", "", 4096).is_none());
}

#[test]
fn stale_gap_restarts_cooldown_and_log_rotates() {
    let mut guard = Guard::default();
    guard.observe(normal(0, 32.0, 20.0), 8.96, 15);
    assert!(guard
        .fresh(MAX_SAMPLE_AGE + 1)
        .unwrap_err()
        .contains("stale"));
    assert!(guard.fresh(-1).is_err());
    for t in [15, 20, 25] {
        guard.observe(normal(t, 32.0, 20.0), 8.96, 15);
        assert!(guard.fresh(t).is_err());
    }
    guard.observe(normal(30, 32.0, 20.0), 8.96, 15);
    assert!(guard.fresh(30).is_ok());
    let dir = tempfile::tempdir().unwrap();
    for n in 1..=4 {
        append_receipt(dir.path(), format!("{{\"n\":{n}}}").into_bytes(), 12).unwrap();
    }
    assert_eq!(
        fs::read_to_string(dir.path().join("memory-incidents.jsonl")).unwrap(),
        "{\"n\":4}\n"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("memory-incidents.jsonl.1")).unwrap(),
        "{\"n\":3}\n"
    );
}

#[test]
fn pressure_during_probe_cannot_use_pre_spike_sample_for_recovery() {
    let mut guard = Guard::default();
    guard.accept_signal(Signal {
        at_ms: 10_500,
        hold: Hold::Pressure,
    });
    guard.observe(normal(10, 32.0, 25.0), 9.0, 5);
    guard.observe(normal(15, 32.0, 25.0), 9.0, 5);
    assert!(guard.fresh(15).is_err());
    guard.observe(normal(20, 32.0, 25.0), 9.0, 5);
    assert!(guard.fresh(20).is_ok());
}

#[test]
fn live_pressure_uses_strictest_sibling_floor_and_drop_scales_with_host() {
    let mut cfg = KeelConfig::default();
    cfg.nodes.push(NodeConfig {
        min_free_ram_pct: Some(40.0),
        ..Default::default()
    });
    for total in [16.0, 32.0, 128.0, 275.0] {
        let floor = host_floor(&cfg, &cfg.nodes[0], total);
        let mut guard = Guard::default();
        assert_eq!(
            guard.trigger(normal(0, total, total * 0.35), floor),
            Some(Hold::Headroom)
        );
        guard.observe(normal(0, total, total * 0.8), floor, 60);
        assert_eq!(
            guard.observe(normal(5, total, total * 0.67), floor, 60),
            Some(Hold::SharpDrop)
        );
    }
}

#[test]
fn pressure_seen_only_by_an_admission_still_latches() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = KeelConfig {
        state_dir: tmp.path().join("state"),
        lock_dir: tmp.path().join("locks"),
        ..Default::default()
    };
    let node = &cfg.nodes[0];
    let at = now();
    let mut guard = Guard::default();
    guard.observe(normal(at, 128.0, 100.0), 35.84, 60);
    let path = host_sample_path(&cfg, node);
    save(&path, &guard).unwrap();
    assert!(check_hold(&cfg, node).is_ok());
    publish_signal(&cfg, node, Hold::Pressure).unwrap();
    assert!(check_hold(&cfg, node).unwrap_err().contains("pressure"));
    let signal = pending_signal(&cfg, node, &guard).unwrap().unwrap();
    assert_eq!(guard.accept_signal(signal), Some(Hold::Pressure));
    for t in (at + 5..at + 65).step_by(5) {
        guard.observe(normal(t, 128.0, 100.0), 35.84, 60);
        assert!(guard.fresh(t).is_err());
    }
    guard.observe(normal(at + 65, 128.0, 100.0), 35.84, 60);
    assert!(guard.fresh(at + 65).is_ok());
    save(&path, &guard).unwrap();
    assert!(pending_signal(&cfg, node, &guard).unwrap().is_none());
}

#[test]
fn reused_lease_id_counts_surviving_orphan_ram_on_sibling_node() {
    let tmp = tempfile::tempdir().unwrap();
    let node = |name: &str| NodeConfig {
        name: name.into(),
        lock_target: name.into(),
        min_free_ram_gb: Some(20.0),
        ..Default::default()
    };
    let cfg = KeelConfig {
        lock_dir: tmp.path().join("locks"),
        legacy_lock_dir: None,
        nodes: vec![node("gpu-a"), node("gpu-b"), node("gpu-c")],
        ..Default::default()
    };
    let lease_id = "keel-00000000000000ac";
    let res_path = cfg
        .effective_lock_dir()
        .join("gpu-a/state/ram-reservations.json");
    fs::create_dir_all(res_path.parent().unwrap()).unwrap();

    // 1. Crashed supervisor on gpu-a with a surviving child holding 40 GB:
    // reusing the same lease_id on sibling node gpu-b must still count the orphan's 40 GB.
    let mut orphan = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let orphan_pid = orphan.id();
    let orphan_entry = crate::telemetry::ActiveLeaseEntry {
        lease_id: lease_id.into(),
        owner: "worker".into(),
        ram_gb: 40.0,
        gpu_mode: crate::scheduler::GpuMode::None,
        uses_gpu: false,
        pid: 999_999_999,
        birth: "dead".into(),
        child_pid: Some(orphan_pid),
        child_birth: Some(crate::telemetry::proc_birth(orphan_pid)),
        created_at: now(),
    };
    fs::write(&res_path, serde_json::to_vec(&[&orphan_entry]).unwrap()).unwrap();

    let err = reserve_ram_atomic(
        &cfg,
        "gpu-b",
        lease_id,
        "worker",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .err()
    .expect("surviving orphan RAM must be counted when reusing lease_id on sibling node");
    assert!(err.contains("headroom"), "unexpected error: {err}");

    // 2. When a reused lease_id IS admitted alongside a live orphan (two different PIDs, same
    // lease_id), a third run must count BOTH reservations, not deduplicate them by lease_id.
    let orphan_30 = crate::telemetry::ActiveLeaseEntry {
        ram_gb: 30.0,
        ..orphan_entry.clone()
    };
    fs::write(&res_path, serde_json::to_vec(&[&orphan_30]).unwrap()).unwrap();
    let reused_b = reserve_ram_atomic(
        &cfg,
        "gpu-b",
        lease_id,
        "worker",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .expect("reused lease_id fits alongside 30 GB orphan (60 GB < 80 GB usable)");
    let third_err = reserve_ram_atomic(
        &cfg,
        "gpu-c",
        "keel-00000000000000ad",
        "other",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .err()
    .expect("third run must count both live reservations sharing lease_id with different PIDs");
    assert!(
        third_err.contains("headroom"),
        "unexpected error: {third_err}"
    );
    drop(reused_b);

    let _ = orphan.kill();
    let _ = orphan.wait();

    // 3. Crashed supervisor with nothing left running: reusing the lease_id on gpu-b must work.
    let dead_entry = crate::telemetry::ActiveLeaseEntry {
        child_pid: None,
        child_birth: None,
        ..orphan_entry
    };
    fs::write(&res_path, serde_json::to_vec(&[&dead_entry]).unwrap()).unwrap();
    let recovered = reserve_ram_atomic(
        &cfg,
        "gpu-b",
        lease_id,
        "worker",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .expect("reuse after crash with no surviving command must succeed");
    drop(recovered);

    // 4. Normal run by the same supervisor across sibling nodes must not count its own RAM twice,
    // neither for itself nor for a third run.
    fs::remove_file(&res_path).unwrap();
    let own_a = reserve_ram_atomic(
        &cfg,
        "gpu-a",
        lease_id,
        "worker",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .expect("first sibling reservation");
    let own_b = reserve_ram_atomic(
        &cfg,
        "gpu-b",
        lease_id,
        "worker",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .expect("same supervisor reserving on sibling node must not double-count its own RAM");
    let third_ok = reserve_ram_atomic(
        &cfg,
        "gpu-c",
        "keel-00000000000000ae",
        "other",
        30.0,
        false,
        Some((100.0, 80.0)),
    )
    .expect("sibling entries of the same supervisor PID must be counted once for a third run");
    drop((own_a, own_b, third_ok));
}
