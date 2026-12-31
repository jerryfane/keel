use chrono::{SecondsFormat, TimeZone, Utc};
use keel::config::{KeelConfig, Priority};
use keel::macserve_view::{load_for_config, read_view_file, MACSERVE_VIEW_SCHEMA};
use keel::queue::{format_job_history, list_job_history, run_lease, GpuMode, RunOptions};
use keel::status::{format_status_compact, format_status_wide};
use keel::telemetry::{KeelState, NodeSnapshot, WorthItSummary};
use keel::web::render_snapshot_html;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use tempfile::TempDir;

fn iso(epoch: i64) -> String {
    Utc.timestamp_opt(epoch, 0)
        .single()
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn test_cfg(dir: &TempDir, view_path: Option<PathBuf>) -> KeelConfig {
    let state_dir = dir.path().join("state");
    let lock_dir = dir.path().join("locks");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&lock_dir).unwrap();
    let mut cfg = KeelConfig {
        state_dir,
        lock_dir,
        macserve_view_path: view_path,
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();
    cfg
}

fn test_state(now: i64) -> KeelState {
    KeelState {
        timestamp_utc: iso(now),
        timestamp_epoch: now,
        pause_windows: HashMap::new(),
        pause_window_until: HashMap::new(),
        thermal: HashMap::new(),
        nodes: vec![NodeSnapshot {
            name: "studio".into(),
            lock_target: "studio".into(),
            short_name: Some("STUDIO".into()),
            role: "Mac Studio".into(),
            reachable: true,
            ram_total_gb: Some(256.0),
            ram_used_gb: Some(64.0),
            ram_available_gb: Some(192.0),
            gpu_util_pct: Some(12.0),
            gpu_temp_c: Some(45.0),
            gpu_power_w: Some(32.0),
            gpu_vram_used_gb: None,
            gpu_vram_total_gb: None,
            gpu_index: None,
            host_group: None,
            cpu: None,
            metal_alloc_gb: Some(24.0),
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
    }
}

#[test]
fn unset_macserve_view_path_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;
    let cfg = test_cfg(&dir, None);
    assert!(load_for_config(&cfg, now).is_none());

    let state = test_state(now);
    let compact = format_status_compact(&state);
    assert!(!compact.contains("CI:"));
    let json = serde_json::to_string(&state).unwrap();
    assert!(!json.contains("macserve"));
    let html = render_snapshot_html(&cfg, &state);
    assert!(!html.contains("CI on this Mac"));
}

#[test]
fn fresh_view_renders_status_queue_json_and_web() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800; // 2026-12-23T18:00:00Z
    let view_path = dir.path().join("macserve-view.json");
    let payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 20),
        "ok": true,
        "paused": false,
        "pause_reason": null,
        "running": [
            {
                "repo": "themartianapp/noted",
                "pr": 412,
                "kind": "simulator_ui_test",
                "shard": "smoke",
                "started_at": iso(now - 480)
            }
        ],
        "queued": [
            {
                "repo": "jerryfane/herdrup",
                "pr": null,
                "kind": "unit_test",
                "shard": "core",
                "created_at": iso(now - 2520)
            }
        ],
        "oldest_wait_s": 2520,
        "linux_slot_held": false,
        "next_image_block": {
            "start": iso(now + 3600),
            "end": iso(now + 9000)
        }
    });
    fs::write(&view_path, serde_json::to_string(&payload).unwrap()).unwrap();

    let cfg = test_cfg(&dir, Some(view_path.clone()));
    let ci = load_for_config(&cfg, now).unwrap();
    assert!(ci.is_ok());
    assert_eq!(ci.running_count, 1);
    assert_eq!(ci.queued_count, 1);
    assert_eq!(ci.running[0].repo, "noted");
    assert_eq!(ci.queued[0].repo, "herdrup");
    assert_eq!(
        ci.format_queue_line(),
        "CI: 1 running, 1 waiting, oldest 42 min"
    );

    let mut state = test_state(now);
    state.macserve = Some(ci);

    let compact = format_status_compact(&state);
    assert!(compact.contains("CI: 1 running, 1 waiting, oldest 42 min"));
    assert!(compact.contains("noted #412"));
    assert!(!compact.contains("themartianapp/noted"));
    assert!(compact.contains("8m"));

    let wide = format_status_wide(&state);
    assert!(wide.contains("CI: 1 running, 1 waiting, oldest 42 min"));
    assert!(wide.contains("image block: in 1h (1h 30m)"));

    let json: serde_json::Value = serde_json::to_value(&state).unwrap();
    assert_eq!(json["macserve"]["status"], "ok");
    assert_eq!(json["macserve"]["running"][0]["repo"], "noted");

    let html = render_snapshot_html(&cfg, &state);
    assert!(html.contains("CI on this Mac"));
    assert!(html.contains("noted"));
    assert!(html.contains("herdrup"));
    assert!(!html.contains("themartianapp/noted"));
    assert!(!html.contains("jerryfane/herdrup"));
    assert!(html.contains("Next image block"));
    assert!(html.contains("Exclusive window"));
}

#[test]
fn stale_missing_broken_and_ok_false_show_unknown_never_idle() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;

    // 1. Missing file
    let missing = dir.path().join("does-not-exist.json");
    let snap_missing = read_view_file(&missing, now);
    assert!(!snap_missing.is_ok());
    assert_eq!(snap_missing.status, "unknown");
    assert_eq!(
        snap_missing.format_queue_line(),
        "CI: unknown (last seen never)"
    );
    assert!(!snap_missing
        .format_queue_line()
        .to_ascii_lowercase()
        .contains("idle"));

    // 2. Broken JSON
    let broken = dir.path().join("broken.json");
    fs::write(&broken, "{not valid json").unwrap();
    let snap_broken = read_view_file(&broken, now);
    assert!(!snap_broken.is_ok());
    assert_eq!(
        snap_broken.format_queue_line(),
        "CI: unknown (last seen never)"
    );

    // 3. Stale (> 90 s)
    let stale = dir.path().join("stale.json");
    let stale_payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 185),
        "ok": true,
        "paused": false,
        "running": [],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": false
    });
    fs::write(&stale, serde_json::to_string(&stale_payload).unwrap()).unwrap();
    let snap_stale = read_view_file(&stale, now);
    assert!(!snap_stale.is_ok());
    assert_eq!(
        snap_stale.format_queue_line(),
        "CI: unknown (last seen 3m ago)"
    );
    assert!(!snap_stale
        .format_queue_line()
        .to_ascii_lowercase()
        .contains("idle"));

    // 4. ok: false (even if fresh)
    let bad_ok = dir.path().join("ok_false.json");
    let bad_payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 12),
        "ok": false,
        "reason": "macserve unreadable",
        "paused": false,
        "running": [],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": false
    });
    fs::write(&bad_ok, serde_json::to_string(&bad_payload).unwrap()).unwrap();
    let snap_bad = read_view_file(&bad_ok, now);
    assert!(!snap_bad.is_ok());
    assert_eq!(
        snap_bad.format_queue_line(),
        "CI: unknown (last seen 12s ago)"
    );

    // Verify web page also renders "CI: unknown (last seen ...)" and never "idle"
    let cfg = test_cfg(&dir, Some(stale));
    let mut state = test_state(now);
    state.macserve = Some(snap_stale);
    let html = render_snapshot_html(&cfg, &state);
    assert!(html.contains("CI on this Mac"));
    assert!(html.contains("CI: unknown (last seen 3m ago)"));
}

#[test]
fn empty_ci_shows_zero_running_zero_waiting_never_idle() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;
    let path = dir.path().join("empty.json");
    let payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 5),
        "ok": true,
        "paused": false,
        "pause_reason": null,
        "running": [],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": false,
        "next_image_block": null
    });
    fs::write(&path, serde_json::to_string(&payload).unwrap()).unwrap();

    let cfg = test_cfg(&dir, Some(path));
    let ci = load_for_config(&cfg, now).unwrap();
    assert!(ci.is_ok());
    assert_eq!(ci.format_queue_line(), "CI: 0 running, 0 waiting");
    assert!(!ci.format_queue_line().to_ascii_lowercase().contains("idle"));

    let mut state = test_state(now);
    state.macserve = Some(ci);
    let html = render_snapshot_html(&cfg, &state);
    assert!(html.contains("0 running, 0 waiting"));
    assert!(!html.contains("CI: idle"));
}

#[test]
fn handles_200_jobs_cleanly() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;
    let path = dir.path().join("many.json");
    let running: Vec<_> = (0..5)
        .map(|i| {
            serde_json::json!({
                "repo": format!("org/app-{i}"),
                "pr": i + 10,
                "kind": "unit_test",
                "shard": format!("s{i}"),
                "started_at": iso(now - 60 * (i as i64 + 1))
            })
        })
        .collect();
    let queued: Vec<_> = (0..195)
        .map(|i| {
            serde_json::json!({
                "repo": format!("org/repo-{i}"),
                "pr": i + 100,
                "kind": "build",
                "shard": null,
                "created_at": iso(now - 30 * (i as i64 + 1))
            })
        })
        .collect();
    let payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 10),
        "ok": true,
        "paused": false,
        "running": running,
        "queued": queued,
        "oldest_wait_s": 5850,
        "linux_slot_held": false
    });
    fs::write(&path, serde_json::to_string(&payload).unwrap()).unwrap();

    let cfg = test_cfg(&dir, Some(path));
    let ci = load_for_config(&cfg, now).unwrap();
    assert!(ci.is_ok());
    assert_eq!(ci.running_count, 5);
    assert_eq!(ci.queued_count, 195);
    assert_eq!(
        ci.format_queue_line(),
        "CI: 5 running, 195 waiting, oldest 97 min"
    );

    let mut state = test_state(now);
    state.macserve = Some(ci);
    let html = render_snapshot_html(&cfg, &state);
    assert!(html.contains("+ 170 more waiting"));
}

#[test]
fn web_page_escapes_repo_and_shard_names() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;
    let path = dir.path().join("xss.json");
    let payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 5),
        "ok": true,
        "paused": false,
        "running": [
            {
                "repo": "evil/<script>alert(1)</script>",
                "pr": 7,
                "kind": "unit_test",
                "shard": "<img src=x onerror=alert(2)>",
                "started_at": iso(now - 30)
            }
        ],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": false
    });
    fs::write(&path, serde_json::to_string(&payload).unwrap()).unwrap();

    let cfg = test_cfg(&dir, Some(path));
    let ci = load_for_config(&cfg, now).unwrap();
    let mut state = test_state(now);
    state.macserve = Some(ci);
    let html = render_snapshot_html(&cfg, &state);
    assert!(!html.contains("<script>alert(1)</script>"));
    assert!(!html.contains("<img src=x onerror=alert(2)>"));
    assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert!(html.contains("&lt;img src=x onerror=alert(2)&gt;"));
}

#[test]
fn queue_history_includes_attached_runs_marked_as_attached() {
    let dir = TempDir::new().unwrap();
    let cfg = test_cfg(&dir, None);

    let code = run_lease(
        &cfg,
        &RunOptions {
            targets: vec!["local".into()],
            auto_place: false,
            ram_gb: 0.0,
            cpu: keel::cpu::CpuRequest::default(),
            gpu_mode: GpuMode::None,
            priority: Priority::P1,
            max_secs: 60,
            timeout_secs: 30,
            yield_grace_secs: 5,
            tags: Default::default(),
            owner: "phobos-test".into(),
            job_key: None,
            lease_id: None,
            notify: None,
            remote: false,
            interruptible: false,
            no_preflight: true,
            cmd: vec!["true".into()],
        },
    )
    .unwrap();
    assert_eq!(code, 0);

    let hist = list_job_history(&cfg, 20);
    assert_eq!(hist.len(), 1, "expected attached run in queue history");
    assert!(hist[0].attached);
    assert_eq!(hist[0].owner, "phobos-test");
    assert_eq!(hist[0].exit_code, Some(0));

    let table = format_job_history(&hist);
    assert!(
        table.contains("attached"),
        "table should mark run as attached:\n{table}"
    );
    assert!(table.contains("phobos-test"));
}

#[test]
fn pause_reason_is_classified_and_exclusive_window_shows_remaining_age() {
    let dir = TempDir::new().unwrap();
    let now = 1_798_048_800;
    let path = dir.path().join("excl.json");
    let payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 5),
        "ok": true,
        "paused": true,
        "pause_reason": "exclusive window",
        "exclusive_window_until": iso(now + 1080),
        "running": [],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": true,
        "next_image_block": {
            "start": iso(now - 600),
            "end": iso(now + 4800)
        }
    });
    fs::write(&path, serde_json::to_string(&payload).unwrap()).unwrap();

    let cfg = test_cfg(&dir, Some(path));
    let ci = load_for_config(&cfg, now).unwrap();
    assert!(ci.is_ok());
    assert_eq!(ci.pause_reason.as_deref(), Some("exclusive window"));
    assert_eq!(ci.format_exclusive_window(now), "active (18m left)");
    assert_eq!(ci.format_image_block(now), "now (1h 20m left)");

    // Raw text in pause_reason is normalized to "other"
    let raw_path = dir.path().join("raw_pause.json");
    let raw_payload = serde_json::json!({
        "schema": MACSERVE_VIEW_SCHEMA,
        "written_at": iso(now - 5),
        "ok": true,
        "paused": true,
        "pause_reason": "SECRET RAW OPERATOR NOTE",
        "running": [],
        "queued": [],
        "oldest_wait_s": null,
        "linux_slot_held": true
    });
    fs::write(&raw_path, serde_json::to_string(&raw_payload).unwrap()).unwrap();
    let raw_ci = read_view_file(&raw_path, now);
    assert_eq!(raw_ci.pause_reason.as_deref(), Some("other"));
    assert!(!serde_json::to_string(&raw_ci)
        .unwrap()
        .contains("SECRET RAW OPERATOR NOTE"));
}
