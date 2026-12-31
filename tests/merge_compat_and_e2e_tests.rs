use chrono::{TimeZone, Utc};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use keel::config::{KeelConfig, NodeConfig, NodeKind, Priority};
use keel::cpu::{CpuPool, CpuRequest, CpuSnapshot};
use keel::jobs::{waiter_liveness, JobRecord, Liveness};
use keel::queue::{run_lease, GpuMode, RunOptions, TicketMeta};
use keel::receipts::{self, Filter, Liveness as ReceiptLiveness, RunStatus, WaitCause};
use keel::status::format_status_compact;
use keel::telemetry::{
    collect_once, is_lease_pid_alive, open_keel_db, proc_birth, ActiveLeaseEntry, KeelState,
    NodeSnapshot, WorthItSummary,
};
use keel::web::start_web_server;
use rusqlite::params;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn stamp(epoch: i64) -> String {
    Utc.timestamp_opt(epoch, 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%S.000Z")
        .to_string()
}

/// Space-separated UTC `/bin/ps lstart` string as 2c0ce252 wrote on Linux and macOS.
fn legacy_ps_lstart(pid: u32) -> String {
    let out = Command::new("/bin/ps")
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .output()
        .expect("ps lstart failed");
    assert!(out.status.success(), "ps lstart exited non-zero");
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn base_run_opts(target: &str, owner: &str, cpu: CpuRequest, cmd: Vec<String>) -> RunOptions {
    RunOptions {
        targets: vec![target.into()],
        auto_place: false,
        ram_gb: 0.0,
        cpu,
        gpu_mode: GpuMode::None,
        priority: Priority::P1,
        max_secs: 60,
        timeout_secs: 15,
        yield_grace_secs: 5,
        tags: Default::default(),
        owner: owner.into(),
        job_key: None,
        lease_id: None,
        notify: None,
        remote: false,
        interruptible: false,
        no_preflight: true,
        cmd,
    }
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> Value {
    let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
    let reply = client
        .get(format!("http://{addr}{path}").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(reply.status(), 200, "GET {path}");
    let body = reply.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

#[test]
fn old_2c0ce252_state_tickets_receipts_and_lstart_load_in_merged() {
    let dir = TempDir::new().unwrap();
    let cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            kind: NodeKind::LinuxNvidia,
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };

    let now = Utc::now().timestamp();
    let pid = std::process::id();
    let old_lstart = legacy_ps_lstart(pid);
    assert!(
        old_lstart.contains(' '),
        "expected space-separated ps lstart, got: {old_lstart}"
    );
    let new_birth = proc_birth(pid);
    if cfg!(target_os = "linux") {
        assert!(
            new_birth.contains(':') && !new_birth.contains(' '),
            "expected boot_id:ticks on Linux, got: {new_birth}"
        );
    }

    // 1. Old KeelState JSON (2c0ce252: no `cpu` field on NodeSnapshot).
    let old_state_json = json!({
        "timestamp_utc": stamp(now),
        "timestamp_epoch": now,
        "pause_windows": {},
        "pause_window_until": {},
        "thermal": {},
        "nodes": [{
            "name": "local",
            "lock_target": "local",
            "short_name": "LOC",
            "role": "Local",
            "reachable": true,
            "ram_total_gb": 64.0,
            "ram_used_gb": 16.0,
            "ram_available_gb": 48.0,
            "gpu_util_pct": 0.0,
            "gpu_temp_c": null,
            "gpu_power_w": null,
            "gpu_vram_used_gb": null,
            "gpu_vram_total_gb": null,
            "gpu_index": null,
            "metal_alloc_gb": null,
            "compute_apps": [],
            "external_manual_busy": false,
            "external_manual_reason": null,
            "active_lease": null,
            "notes": []
        }],
        "services": [],
        "queue_total": 0,
        "worth_it_24h": serde_json::to_value(WorthItSummary::default()).unwrap()
    });
    let parsed_state: KeelState = serde_json::from_value(old_state_json).unwrap();
    assert_eq!(parsed_state.nodes.len(), 1);
    assert!(parsed_state.nodes[0].cpu.is_none());

    // 2. Old TicketMeta JSON (2c0ce252: no `cpu` field).
    let old_ticket_json = json!({
        "ticket": "0001-1-1-aaaa1111.json",
        "lease_id": "keel-0000000000000001",
        "seq": 1,
        "priority": "p1",
        "owner": "legacy-owner",
        "target": "local",
        "gpu_mode": "exclusive",
        "ram_gb": 4.0,
        "pid": pid,
        "uid": unsafe { libc::getuid() },
        "user": "tester",
        "birth": old_lstart,
        "created_at": now as f64,
        "interruptible": false,
        "auto_place": false,
        "cmd": ["/bin/true"]
    });
    let parsed_ticket: TicketMeta = serde_json::from_value(old_ticket_json).unwrap();
    assert_eq!(parsed_ticket.cpu, CpuRequest::Cores(0));

    // 3. Old JobRecord JSON (2c0ce252: no `cpu` field, space-separated `waiter_birth`).
    let old_job_json = json!({
        "version": 1,
        "lease_id": "keel-0000000000000002",
        "owner": "legacy-owner",
        "targets": ["local"],
        "auto_place": false,
        "job_key_hash": null,
        "notify_target": null,
        "gpu_mode": "none",
        "ram_gb": 0.0,
        "priority": "p1",
        "max_secs": 60,
        "timeout_secs": 60,
        "remote": false,
        "interruptible": false,
        "no_preflight": true,
        "cmd": ["/bin/true"],
        "cwd": "/tmp",
        "env": {},
        "config_path": null,
        "keel_bin": "/usr/local/bin/keel",
        "uid": unsafe { libc::getuid() },
        "state": "queued",
        "submitted_at": now,
        "expires_at": null,
        "attempt": 1,
        "started_at": null,
        "finished_at": null,
        "exit_code": null,
        "detail": null,
        "waiter_pid": pid,
        "waiter_birth": old_lstart,
        "spawned_at": now,
        "child_pid": null,
        "updated_at": now
    });
    let mut parsed_job: JobRecord = serde_json::from_value(old_job_json).unwrap();
    assert_eq!(parsed_job.cpu, CpuRequest::Cores(0));
    assert_eq!(waiter_liveness(&parsed_job, now), Liveness::Alive);
    // Mismatched legacy lstart must be detected as dead (proves test fails on real fault).
    parsed_job.waiter_birth = "Mon Jan  1 00:00:00 1990".into();
    assert_eq!(waiter_liveness(&parsed_job, now), Liveness::Dead);

    // 4. Old ActiveLeaseEntry JSON with legacy lstart birth vs new birth format.
    let old_entry_json = json!({
        "lease_id": "keel-0000000000000003",
        "pid": pid,
        "owner": "legacy-owner",
        "ram_gb": 2.0,
        "gpu_mode": "shared",
        "uses_gpu": true,
        "birth": old_lstart,
        "child_pid": null,
        "child_birth": null,
        "created_at": now
    });
    let parsed_entry: ActiveLeaseEntry = serde_json::from_value(old_entry_json).unwrap();
    assert!(is_lease_pid_alive(parsed_entry.pid, &parsed_entry.birth));
    assert!(!is_lease_pid_alive(
        parsed_entry.pid,
        "Mon Jan  1 00:00:00 1990"
    ));
    assert!(is_lease_pid_alive(pid, &new_birth));
    assert!(!is_lease_pid_alive(
        pid,
        "00000000-0000-0000-0000-000000000000:1"
    ));

    // 5. Old 2c0ce252 receipt JSON loads cleanly in merged receipts::find.
    let receipts_dir = cfg.effective_lock_dir().join("receipts");
    fs::create_dir_all(&receipts_dir).unwrap();
    let old_receipt = json!({
        "schema": "keel.attached-run-receipt/1",
        "keel_version": "0.1.0",
        "lease_id": "keel-0000000000000004",
        "run_id": format!("{}-{}", now * 1000, pid),
        "uid": unsafe { libc::getuid() },
        "boot_id": null,
        "owner": "legacy-owner",
        "job_key_sha256": null,
        "tags": {},
        "state": "closed",
        "requested_at": stamp(now - 30),
        "queue_deadline_at": null,
        "request": {
            "targets": ["local"],
            "auto_place": false,
            "gpu_mode": "none",
            "ram_gb": 0.0,
            "priority": "p1",
            "interruptible": false,
            "remote": false,
            "max_secs": 60,
            "queue_timeout_secs": 60
        },
        "waited_for": null,
        "grant": {
            "granted_at": stamp(now - 25),
            "targets": ["local"],
            "gpu_mode": "none",
            "ram_gb": 0.0,
            "max_secs": 60,
            "started_at": stamp(now - 25),
            "lease_expires_at": stamp(now + 35)
        },
        "supervisor": { "pid": pid, "birth": old_lstart },
        "command": null,
        "end": {
            "reason": "command_exited",
            "detail": "exit 0",
            "keel_exit_code": 0,
            "command_exit_code": 0,
            "command_signal": null,
            "command_ended_at": stamp(now - 20),
            "locks_dropped_at": stamp(now - 20),
            "released_at": stamp(now - 20),
            "leftover_processes": false,
            "remote_unverified": false,
            "held_ms": 5000,
            "closed_at": stamp(now - 20)
        }
    });
    fs::write(
        receipts_dir.join(format!("keel-0000000000000004.{}-{}.json", now * 1000, pid)),
        old_receipt.to_string(),
    )
    .unwrap();
    let report = receipts::find(&cfg, &Filter::default(), 10).unwrap();
    assert!(report.unreadable.is_empty(), "{:?}", report.unreadable);
    assert_eq!(report.receipts.len(), 1);
    assert_eq!(report.receipts[0].receipt.lease_id, "keel-0000000000000004");
}

#[test]
fn missing_cpu_reading_falls_back_to_reservation_budget_and_omits_status_cores() {
    let dir = TempDir::new().unwrap();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            cpu_cores: Some(8),
            min_free_cpu_cores: Some(0),
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    // Missing CpuReading on a remote node returns None instead of fabricating cores.
    let remote = NodeConfig {
        name: "remote-a".into(),
        lock_target: "remote-a".into(),
        ssh_host: Some("remote-a".into()),
        ..NodeConfig::default()
    };
    assert!(CpuPool::new(&cfg, &remote, None).is_none());

    // Compact status omits the CPU cores segment when NodeSnapshot.cpu is None.
    let state = KeelState {
        timestamp_utc: stamp(Utc::now().timestamp()),
        timestamp_epoch: Utc::now().timestamp(),
        pause_windows: HashMap::new(),
        pause_window_until: HashMap::new(),
        thermal: HashMap::new(),
        nodes: vec![NodeSnapshot {
            name: "local".into(),
            lock_target: "local".into(),
            short_name: Some("LOC".into()),
            role: "Local".into(),
            reachable: true,
            ram_total_gb: Some(64.0),
            ram_used_gb: Some(16.0),
            ram_available_gb: Some(48.0),
            gpu_util_pct: None,
            gpu_temp_c: None,
            gpu_power_w: None,
            gpu_vram_used_gb: None,
            gpu_vram_total_gb: None,
            gpu_index: None,
            host_group: None,
            cpu: None,
            metal_alloc_gb: None,
            compute_apps: Vec::new(),
            external_manual_busy: false,
            external_manual_reason: None,
            active_lease: None,
            notes: Vec::new(),
        }],
        services: Vec::new(),
        queue_total: 0,
        worth_it_24h: WorthItSummary::default(),
        macserve: None,
    };
    let compact = format_status_compact(&state);
    assert!(
        !compact.contains("cores free"),
        "missing cpu reading must not fabricate core counts:\n{compact}"
    );
}

#[test]
fn mixed_cpu_and_gpu_jobs_share_core_budget_and_non_cpu_defaults_unchanged() {
    let dir = TempDir::new().unwrap();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            cpu_cores: Some(2),
            min_free_cpu_cores: Some(0),
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    // 2 cores - 0 reserve = 2 schedulable cores (works in 2+ CPU containers too).
    // Job 1: GPU exclusive + 1 CPU core, holds until gate file exists.
    let gate = dir.path().join("release-gpu-job");
    let started_gpu = dir.path().join("started-gpu");
    let started_cpu = dir.path().join("started-cpu");
    let started_waiter = dir.path().join("started-waiter");

    let cfg1 = cfg.clone();
    let gate1 = gate.clone();
    let sg1 = started_gpu.clone();
    let t_gpu = std::thread::spawn(move || {
        let mut opts = base_run_opts(
            "local",
            "gpu-plus-cpu",
            CpuRequest::Cores(1),
            vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "printf '%s' \"$KEEL_ALLOCATED_CPUS\" > '{}'; while [ ! -f '{}' ]; do /bin/sleep 0.05; done",
                    sg1.display(),
                    gate1.display()
                ),
            ],
        );
        opts.gpu_mode = GpuMode::Exclusive;
        run_lease(&cfg1, &opts).unwrap()
    });

    // Wait for GPU+CPU job to start.
    for _ in 0..100 {
        if started_gpu.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(fs::read_to_string(&started_gpu).unwrap(), "1");

    // Job 2: GPU none + 1 CPU core runs CONCURRENTLY with the exclusive GPU job (1 + 1 = 2/2).
    let cfg2 = cfg.clone();
    let gate2 = gate.clone();
    let sc2 = started_cpu.clone();
    let t_cpu = std::thread::spawn(move || {
        let opts = base_run_opts(
            "local",
            "cpu-only",
            CpuRequest::Cores(1),
            vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "printf '%s' \"$KEEL_ALLOCATED_CPUS\" > '{}'; while [ ! -f '{}' ]; do /bin/sleep 0.05; done",
                    sc2.display(),
                    gate2.display()
                ),
            ],
        );
        run_lease(&cfg2, &opts).unwrap()
    });

    for _ in 0..100 {
        if started_cpu.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(fs::read_to_string(&started_cpu).unwrap(), "1");

    // Job 3: GPU none + 1 CPU core MUST wait because all 2 schedulable cores are held.
    let cfg3 = cfg.clone();
    let sw3 = started_waiter.clone();
    let t_waiter = std::thread::spawn(move || {
        let opts = base_run_opts(
            "local",
            "cpu-waiter",
            CpuRequest::Cores(1),
            vec![
                "/bin/sh".into(),
                "-c".into(),
                format!("printf 'ran' > '{}'", sw3.display()),
            ],
        );
        run_lease(&cfg3, &opts).unwrap()
    });

    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !started_waiter.exists(),
        "third 1-core job must wait while 2/2 schedulable cores are leased"
    );

    // Control: old-style GPU-none job WITHOUT --cpu runs immediately without waiting on CPU budget
    // and without KEEL_ALLOCATED_CPUS set.
    let env_out = dir.path().join("no-cpu-env");
    let opts_legacy = base_run_opts(
        "local",
        "legacy-no-cpu",
        CpuRequest::Cores(0),
        vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "printf '%s' \"${{KEEL_ALLOCATED_CPUS:-unset}}\" > '{}'",
                env_out.display()
            ),
        ],
    );
    assert_eq!(run_lease(&cfg, &opts_legacy).unwrap(), 0);
    assert_eq!(fs::read_to_string(&env_out).unwrap(), "unset");
    assert!(!started_waiter.exists());

    // Release the two holders -> waiter runs and exits 0.
    fs::write(&gate, "go").unwrap();
    assert_eq!(t_gpu.join().unwrap(), 0);
    assert_eq!(t_cpu.join().unwrap(), 0);
    assert_eq!(t_waiter.join().unwrap(), 0);
    assert_eq!(fs::read_to_string(&started_waiter).unwrap(), "ran");
}

#[tokio::test]
async fn combined_e2e_cpu_job_receipt_measured_load_and_page_data() {
    let dir = TempDir::new().unwrap();
    let now = Utc::now().timestamp();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            short_name: Some("LOC".into()),
            cpu_cores: Some(8),
            min_free_cpu_cores: Some(0),
            ..NodeConfig::default()
        }],
        batch_view_path: None,
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    // Seed synthetic telemetry:
    // - bucket A (now - 180): measured CPU 37.5%, GPU 4.0%, RAM 12/64 GB
    // - bucket B (now - 60): mixed-data control: GPU NULL, no cpu_samples row (must stay null, not 0)
    // - bucket C (now - 10): latest measured CPU 37.5% for `now.cpu_pct`
    let conn = open_keel_db(&cfg.db_path(), None).unwrap();
    conn.execute(
        "INSERT INTO telemetry_samples \
         (ts_epoch,node,ram_total_gb,ram_used_gb,ram_avail_gb,gpu_util_pct,external_busy,idle_model_ram_gb) \
         VALUES (?1,'local',64.0,12.0,52.0,4.0,0,0.0)",
        params![now - 180],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO cpu_samples (ts_epoch,node,cpu_pct) VALUES (?1,'local',37.5)",
        params![now - 180],
    )
    .unwrap();
    // Mixed-data control: RAM present, GPU missing, no cpu_samples row in this minute bucket.
    conn.execute(
        "INSERT INTO telemetry_samples \
         (ts_epoch,node,ram_total_gb,ram_used_gb,ram_avail_gb,gpu_util_pct,external_busy,idle_model_ram_gb) \
         VALUES (?1,'local',64.0,14.0,50.0,NULL,0,0.0)",
        params![now - 60],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO telemetry_samples \
         (ts_epoch,node,ram_total_gb,ram_used_gb,ram_avail_gb,gpu_util_pct,external_busy,idle_model_ram_gb) \
         VALUES (?1,'local',64.0,13.0,51.0,5.0,0,0.0)",
        params![now - 10],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO cpu_samples (ts_epoch,node,cpu_pct) VALUES (?1,'local',37.5)",
        params![now - 10],
    )
    .unwrap();
    drop(conn);

    // Seed state.json with reserved-core snapshot distinct from measured CPU % (37.5% vs 2/8 reserved).
    let cpu_snap = CpuSnapshot {
        cores: 8,
        free: 4,
        reserved: 2,
        idle: Some(4.5),
        load_1m: Some(2.1),
        sampled_at: now,
    };
    let state = KeelState {
        timestamp_utc: stamp(now),
        timestamp_epoch: now,
        pause_windows: HashMap::new(),
        pause_window_until: HashMap::new(),
        thermal: HashMap::new(),
        nodes: vec![NodeSnapshot {
            name: "local".into(),
            lock_target: "local".into(),
            short_name: Some("LOC".into()),
            role: "Local".into(),
            reachable: true,
            ram_total_gb: Some(64.0),
            ram_used_gb: Some(13.0),
            ram_available_gb: Some(51.0),
            gpu_util_pct: Some(5.0),
            gpu_temp_c: None,
            gpu_power_w: None,
            gpu_vram_used_gb: None,
            gpu_vram_total_gb: None,
            gpu_index: None,
            host_group: None,
            cpu: Some(cpu_snap.clone()),
            metal_alloc_gb: None,
            compute_apps: Vec::new(),
            external_manual_busy: false,
            external_manual_reason: None,
            active_lease: None,
            notes: Vec::new(),
        }],
        services: Vec::new(),
        queue_total: 0,
        worth_it_24h: WorthItSummary::default(),
        macserve: None,
    };
    fs::write(
        cfg.state_json_path(),
        serde_json::to_vec_pretty(&state).unwrap(),
    )
    .unwrap();

    // Run 1: job with --cpu 2 under synthetic load sample.
    let alloc_file = dir.path().join("alloc-cpu-job");
    let opts_cpu = base_run_opts(
        "local",
        "e2e-cpu-job",
        CpuRequest::Cores(2),
        vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "printf '%s' \"$KEEL_ALLOCATED_CPUS\" > '{}'",
                alloc_file.display()
            ),
        ],
    );
    assert_eq!(run_lease(&cfg, &opts_cpu).unwrap(), 0);
    assert_eq!(fs::read_to_string(&alloc_file).unwrap(), "2");

    // Control: old-style job without --cpu.
    let legacy_file = dir.path().join("alloc-legacy-job");
    let opts_old = base_run_opts(
        "local",
        "e2e-old-style-job",
        CpuRequest::Cores(0),
        vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "printf '%s' \"${{KEEL_ALLOCATED_CPUS:-unset}}\" > '{}'",
                legacy_file.display()
            ),
        ],
    );
    assert_eq!(run_lease(&cfg, &opts_old).unwrap(), 0);
    assert_eq!(fs::read_to_string(&legacy_file).unwrap(), "unset");

    // Verify receipts exist for both runs, with cpu recorded only for the --cpu run.
    let receipt_report = receipts::find(&cfg, &Filter::default(), 20).unwrap();
    assert!(
        receipt_report.unreadable.is_empty(),
        "{:?}",
        receipt_report.unreadable
    );
    assert_eq!(receipt_report.receipts.len(), 2);
    let cpu_receipt = receipt_report
        .receipts
        .iter()
        .find(|v| v.receipt.owner == "e2e-cpu-job")
        .expect("cpu receipt");
    assert_eq!(cpu_receipt.receipt.request.cpu, Some(CpuRequest::Cores(2)));
    assert_eq!(
        cpu_receipt.receipt.grant.as_ref().and_then(|g| g.cpu),
        Some(2)
    );
    let old_receipt = receipt_report
        .receipts
        .iter()
        .find(|v| v.receipt.owner == "e2e-old-style-job")
        .expect("old-style receipt");
    assert_eq!(old_receipt.receipt.request.cpu, None);
    assert_eq!(old_receipt.receipt.grant.as_ref().and_then(|g| g.cpu), None);

    // Case A: batch view feed absent.
    let server_absent = start_web_server(Arc::new(cfg.clone()), "127.0.0.1:0", false)
        .await
        .unwrap();
    let api_state = http_get(server_absent.bound_addr, "/api/state").await;
    let page_absent = http_get(server_absent.bound_addr, "/data?hours=6").await;
    server_absent.shutdown().await;

    // Reserved cores on /api/state (and status) are separate from measured cpu_pct on /data.
    assert_eq!(api_state["nodes"][0]["cpu"]["cores"], 8);
    assert_eq!(api_state["nodes"][0]["cpu"]["reserved"], 2);
    assert_eq!(api_state["nodes"][0]["cpu"]["free"], 4);
    let compact = format_status_compact(&state);
    assert!(compact.contains("CPU: 4/8 cores free"), "{compact}");

    assert_eq!(page_absent["now"]["cpu_pct"], 37.5);
    assert!(page_absent["now"].get("batch").is_none());
    let series_cpu = page_absent["report"]["series"]["cpu"].as_array().unwrap();
    let series_gpu = page_absent["report"]["series"]["gpu"].as_array().unwrap();
    let cpu_measured_points = series_cpu
        .iter()
        .filter(|v| v.as_f64() == Some(37.5))
        .count();
    let cpu_missing_points = series_cpu.iter().filter(|v| v.is_null()).count();
    let gpu_missing_points = series_gpu.iter().filter(|v| v.is_null()).count();
    assert!(
        cpu_measured_points >= 1,
        "expected measured 37.5% CPU point"
    );
    assert!(
        cpu_missing_points >= 1 && gpu_missing_points >= 1,
        "mixed-data control: missing readings must remain null, not 0"
    );

    let runs = page_absent["report"]["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    let projects: Vec<&str> = runs.iter().filter_map(|r| r["project"].as_str()).collect();
    assert!(projects.contains(&"e2e-cpu-job"), "{runs:?}");
    assert!(projects.contains(&"e2e-old-style-job"), "{runs:?}");
    assert!(runs
        .iter()
        .all(|r| r["result"] == "ok" && r["source"] == "keel"));

    // Case B: batch view feed stale (generated 1 hour ago, beyond 10-minute freshness window).
    let stale_path = dir.path().join("batch-view-stale.json");
    let stale_batch = json!({
        "schema": "fleetup.batch-view/1",
        "generated_at": stamp(now - 3600),
        "hosts": [{
            "name": "batch-a",
            "state": "open",
            "cpus_total": 12.0,
            "cpus_used": 2.0,
            "mem_total_gb": 40.0,
            "mem_used_gb": 8.0,
            "jobs_running": 1,
            "jobs_waiting": 0,
            "sampled_at": stamp(now - 3600)
        }]
    });
    fs::write(&stale_path, stale_batch.to_string()).unwrap();

    let mut cfg_stale = cfg.clone();
    cfg_stale.batch_view_path = Some(stale_path);
    let server_stale = start_web_server(Arc::new(cfg_stale), "127.0.0.1:0", false)
        .await
        .unwrap();
    let page_stale = http_get(server_stale.bound_addr, "/data?hours=6").await;
    server_stale.shutdown().await;

    assert_eq!(page_stale["now"]["cpu_pct"], 37.5);
    assert_eq!(page_stale["now"]["batch"]["ok"], false);
    assert_eq!(
        page_stale["now"]["batch"]["hosts"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        page_stale["report"]["runs"].as_array().unwrap().len(),
        2,
        "runs must still render when batch view feed is stale"
    );

    if let Ok(out_path) = std::env::var("KEEL_E2E_PROOF_OUT") {
        let summary = json!({
            "proof": "combined_e2e_cpu_job_receipt_measured_load_and_page_data",
            "receipts_count": receipt_report.receipts.len(),
            "receipts_unreadable": receipt_report.unreadable.len(),
            "cpu_job_allocated_env": fs::read_to_string(&alloc_file).unwrap(),
            "old_style_job_allocated_env": fs::read_to_string(&legacy_file).unwrap(),
            "measured_cpu_pct": page_absent["now"]["cpu_pct"],
            "reserved_cores_snapshot": api_state["nodes"][0]["cpu"],
            "status_compact_line": compact.lines().next().unwrap_or(""),
            "series_cpu_measured_points": cpu_measured_points,
            "series_cpu_missing_points": cpu_missing_points,
            "series_gpu_missing_points": gpu_missing_points,
            "page_runs_count": runs.len(),
            "page_run_projects": projects,
            "batch_absent_present": page_absent["now"].get("batch").is_some(),
            "batch_stale_ok": page_stale["now"]["batch"]["ok"],
            "batch_stale_hosts_count": page_stale["now"]["batch"]["hosts"].as_array().unwrap().len(),
            "batch_stale_runs_count": page_stale["report"]["runs"].as_array().unwrap().len()
        });
        fs::write(&out_path, serde_json::to_string_pretty(&summary).unwrap()).unwrap();
    }
}

#[test]
fn legacy_unfinished_receipt_with_live_pid_is_reported_alive() {
    let dir = TempDir::new().unwrap();
    let now = Utc::now().timestamp();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    let pid = std::process::id();
    let old_lstart = legacy_ps_lstart(pid);
    let receipts_dir = cfg.effective_lock_dir().join("receipts");
    fs::create_dir_all(&receipts_dir).unwrap();
    let running_receipt = json!({
        "schema": "keel.attached-run-receipt/1",
        "keel_version": "0.1.0",
        "lease_id": "keel-0000000000000014",
        "run_id": format!("{}-{}", now * 1000, pid),
        "uid": unsafe { libc::getuid() },
        "boot_id": null,
        "owner": "legacy-live-owner",
        "job_key_sha256": null,
        "tags": {},
        "state": "running",
        "requested_at": stamp(now - 30),
        "queue_deadline_at": null,
        "request": {
            "targets": ["local"],
            "auto_place": false,
            "gpu_mode": "none",
            "ram_gb": 0.0,
            "priority": "p1",
            "interruptible": false,
            "remote": false,
            "max_secs": 60,
            "queue_timeout_secs": 60
        },
        "waited_for": null,
        "grant": {
            "granted_at": stamp(now - 25),
            "targets": ["local"],
            "gpu_mode": "none",
            "ram_gb": 0.0,
            "max_secs": 60,
            "started_at": stamp(now - 25),
            "lease_expires_at": stamp(now + 35)
        },
        "supervisor": { "pid": pid, "birth": old_lstart },
        "command": { "pid": pid, "birth": old_lstart },
        "end": null
    });
    fs::write(
        receipts_dir.join(format!("keel-0000000000000014.{}-{}.json", now * 1000, pid)),
        running_receipt.to_string(),
    )
    .unwrap();

    let report = receipts::find(&cfg, &Filter::default(), 10).unwrap();
    assert!(report.unreadable.is_empty(), "{:?}", report.unreadable);
    assert_eq!(report.receipts.len(), 1);
    let view = &report.receipts[0];
    assert_eq!(view.status, RunStatus::Running);
    let obs = view.observed.as_ref().expect("observed liveness");
    assert_eq!(obs.supervisor, ReceiptLiveness::Alive);
    assert_eq!(obs.command, Some(ReceiptLiveness::Alive));
}

#[tokio::test]
async fn collector_persists_cpu_samples_on_second_tick() {
    let dir = TempDir::new().unwrap();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    collect_once(&cfg, true).await.unwrap();
    // Ensure at least one kernel tick elapses before the second sample.
    let spin_until = Instant::now() + Duration::from_millis(40);
    while Instant::now() < spin_until {
        std::hint::black_box(0u64.wrapping_add(1));
    }
    collect_once(&cfg, true).await.unwrap();

    let conn = open_keel_db(&cfg.db_path(), None).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM cpu_samples WHERE node = 'local' AND cpu_pct >= 0.0 AND cpu_pct <= 100.0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        count >= 1,
        "expected collector to write at least one cpu_samples row, got {count}"
    );
}

#[test]
fn timeout_and_sigint_right_after_acquire_close_receipt_not_granted() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().display().to_string();
    let cfg_path = dir.path().join("keel.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"state_dir = "{root}/state"
lock_dir = "{root}/locks"
[[nodes]]
name = "local"
lock_target = "local"
kind = "linux-nvidia"
"#
        ),
    )
    .unwrap();
    let bin_dir = dir.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    // 1. Timeout right after acquire: fake nvidia-smi sleeps 0.35s per call (4 calls = 1.4s > 1s).
    let nvsmi = bin_dir.join("nvidia-smi");
    fs::write(
        &nvsmi,
        r#"#!/bin/sh
sleep 0.35
case "$*" in
  *query-compute-apps*) exit 0 ;;
  *) echo "Test GPU, 0, 35, 20, 100, 24576" ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&nvsmi, fs::Permissions::from_mode(0o755)).unwrap();

    let lease_timeout = "keel-00000000000000c1";
    let status_timeout = Command::new(env!("CARGO_BIN_EXE_keel"))
        .env("PATH", &path_env)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--node",
            "local",
            "--ram",
            "0",
            "--timeout",
            "1s",
            "--lease-id",
            lease_timeout,
            "--owner",
            "worker",
            "--",
            "/bin/sh",
            "-c",
            "echo ran",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status_timeout.code(), Some(124));

    let out = Command::new(env!("CARGO_BIN_EXE_keel"))
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "receipt",
            lease_timeout,
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
    let r = &parsed["receipts"][0];
    assert_eq!(r["status"], "closed", "{r}");
    assert_eq!(r["receipt"]["state"], "closed", "{r}");
    assert!(r["receipt"]["grant"].is_null(), "{r}");
    assert_eq!(r["receipt"]["end"]["reason"], "queue_timeout", "{r}");
    assert_eq!(r["receipt"]["end"]["keel_exit_code"], 124, "{r}");

    // 2. SIGINT right after acquire: fake nvidia-smi touches a ready file on call 3 (inside live
    // recheck, after flock) and sleeps so SIGINT lands before try_acquire returns Ready.
    let counter_file = dir.path().join("nvsmi-count");
    let ready_file = dir.path().join("nvsmi-ready");
    fs::write(
        &nvsmi,
        format!(
            r#"#!/bin/sh
c=0
if [ -f "{counter}" ]; then c=$(cat "{counter}"); fi
c=$((c + 1))
printf '%s' "$c" > "{counter}"
if [ "$c" -eq 3 ]; then
  : > "{ready}"
  sleep 0.5
fi
case "$*" in
  *query-compute-apps*) exit 0 ;;
  *) echo "Test GPU, 0, 35, 20, 100, 24576" ;;
esac
"#,
            counter = counter_file.display(),
            ready = ready_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&nvsmi, fs::Permissions::from_mode(0o755)).unwrap();

    let lease_sigint = "keel-00000000000000c2";
    let mut child = Command::new(env!("CARGO_BIN_EXE_keel"))
        .env("PATH", &path_env)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--node",
            "local",
            "--ram",
            "0",
            "--lease-id",
            lease_sigint,
            "--owner",
            "worker",
            "--",
            "/bin/sh",
            "-c",
            "sleep 5",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready_file.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for nvsmi call 3"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    unsafe {
        libc::kill(child.id() as i32, libc::SIGINT);
    }
    let status_sigint = child.wait().unwrap();
    assert_eq!(status_sigint.code(), Some(130));

    let out = Command::new(env!("CARGO_BIN_EXE_keel"))
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "receipt",
            lease_sigint,
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
    let r = &parsed["receipts"][0];
    assert_eq!(r["status"], "closed", "{r}");
    assert_eq!(r["receipt"]["state"], "closed", "{r}");
    assert!(r["receipt"]["grant"].is_null(), "{r}");
    assert_eq!(
        r["receipt"]["end"]["reason"], "interrupted_before_grant",
        "{r}"
    );
    assert_eq!(r["receipt"]["end"]["keel_exit_code"], 130, "{r}");
}

#[test]
fn lease_id_reused_after_crash_succeeds_but_two_live_runs_are_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().display().to_string();
    let cfg_path = dir.path().join("keel.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"state_dir = "{root}/state"
lock_dir = "{root}/locks"
[[nodes]]
name = "local"
lock_target = "local"
"#
        ),
    )
    .unwrap();

    let lease_id = "keel-00000000000000aa";
    let waiter_path = dir
        .path()
        .join("locks/waiters")
        .join(format!("{lease_id}.json"));
    let started_file = dir.path().join("first-started");

    // 1. Start a live run with --lease-id and verify a second concurrent run is refused.
    let mut first = Command::new(env!("CARGO_BIN_EXE_keel"))
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--node",
            "local",
            "--gpu",
            "none",
            "--ram",
            "0",
            "--lease-id",
            lease_id,
            "--owner",
            "worker",
            "--",
            "/bin/sh",
            "-c",
            &format!(": > '{}'; sleep 30", started_file.display()),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(15);
    while !started_file.exists() || !waiter_path.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for first run");
        std::thread::sleep(Duration::from_millis(20));
    }

    let dup = Command::new(env!("CARGO_BIN_EXE_keel"))
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--node",
            "local",
            "--gpu",
            "none",
            "--ram",
            "0",
            "--lease-id",
            lease_id,
            "--owner",
            "worker",
            "--",
            "/bin/sh",
            "-c",
            "echo dup",
        ])
        .output()
        .unwrap();
    assert!(
        !dup.status.success(),
        "second live run with same lease-id must fail"
    );
    let dup_err = String::from_utf8_lossy(&dup.stderr);
    assert!(
        dup_err.contains("already has a waiter"),
        "unexpected stderr: {dup_err}"
    );

    // 2. Kill the first supervisor with SIGKILL so its waiter file is left behind, then reuse
    // the same --lease-id without a daemon tick -> must succeed.
    unsafe {
        libc::kill(first.id() as i32, libc::SIGKILL);
    }
    let _ = first.wait();
    assert!(
        waiter_path.exists(),
        "SIGKILL should leave the stale waiter record on disk"
    );

    let after_crash = Command::new(env!("CARGO_BIN_EXE_keel"))
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--node",
            "local",
            "--gpu",
            "none",
            "--ram",
            "0",
            "--lease-id",
            lease_id,
            "--owner",
            "worker",
            "--",
            "/bin/sh",
            "-c",
            "echo recovered",
        ])
        .output()
        .unwrap();
    assert!(
        after_crash.status.success(),
        "rerun after crash failed: {}",
        String::from_utf8_lossy(&after_crash.stderr)
    );
}

#[test]
fn cpu_wait_records_cpu_cause_and_request_grant_in_receipt() {
    let dir = TempDir::new().unwrap();
    let mut cfg = KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![NodeConfig {
            name: "local".into(),
            lock_target: "local".into(),
            cpu_cores: Some(1),
            min_free_cpu_cores: Some(0),
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();

    let gate = dir.path().join("cpu-gate");
    let holder_started = dir.path().join("holder-started");
    let holder_cfg = cfg.clone();
    let holder_gate = gate.clone();
    let holder_started_clone = holder_started.clone();
    let t_holder = std::thread::spawn(move || {
        let opts = base_run_opts(
            "local",
            "cpu-holder",
            CpuRequest::Cores(1),
            vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    ": > '{}'; while [ ! -f '{}' ]; do sleep 0.05; done",
                    holder_started_clone.display(),
                    holder_gate.display()
                ),
            ],
        );
        run_lease(&holder_cfg, &opts).unwrap()
    });

    let deadline = Instant::now() + Duration::from_secs(15);
    while !holder_started.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for cpu holder"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let waiter_cfg = cfg.clone();
    let t_waiter = std::thread::spawn(move || {
        let mut opts = base_run_opts(
            "local",
            "cpu-waiter",
            CpuRequest::Cores(1),
            vec!["/bin/sh".into(), "-c".into(), "true".into()],
        );
        opts.lease_id = Some("keel-00000000000000bb".into());
        run_lease(&waiter_cfg, &opts).unwrap()
    });

    // Let the waiter observe the CPU budget wait before releasing the holder.
    std::thread::sleep(Duration::from_millis(500));
    fs::write(&gate, "go").unwrap();

    assert_eq!(t_holder.join().unwrap(), 0);
    assert_eq!(t_waiter.join().unwrap(), 0);

    let report = receipts::find(&cfg, &Filter::default(), 20).unwrap();
    assert!(report.unreadable.is_empty(), "{:?}", report.unreadable);
    let waiter = report
        .receipts
        .iter()
        .find(|v| v.receipt.lease_id == "keel-00000000000000bb")
        .expect("waiter receipt");
    assert_eq!(waiter.receipt.request.cpu, Some(CpuRequest::Cores(1)));
    assert_eq!(waiter.receipt.grant.as_ref().and_then(|g| g.cpu), Some(1));
    assert_eq!(waiter.receipt.waited_for, Some(WaitCause::Cpu));
}
