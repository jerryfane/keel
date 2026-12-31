use chrono::{TimeZone, Utc};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use keel::config::{KeelConfig, NodeConfig};
use keel::receipts::WaitCause;
use keel::telemetry::open_keel_db;
use keel::web::start_web_server;
use rusqlite::params;
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

fn stamp(epoch: i64) -> String {
    Utc.timestamp_opt(epoch, 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%S.000Z")
        .to_string()
}

fn config(dir: &TempDir) -> KeelConfig {
    let node = |name: &str| NodeConfig {
        name: name.into(),
        lock_target: name.into(),
        ..NodeConfig::default()
    };
    KeelConfig {
        state_dir: dir.path().to_path_buf(),
        lock_dir: dir.path().join("locks"),
        nodes: vec![node("mac")],
        private_caller_patterns: vec!["secret".into()],
        ci_runs_path: Some(dir.path().join("ci-runs.json")),
        macserve_view_path: Some(dir.path().join("ci-now.json")),
        ..KeelConfig::default()
    }
}

/// A closed receipt that ran from `start` to `end` and ended with `code`.
fn receipt(dir: &Path, owner: &str, asked: i64, start: i64, end: i64, code: i32) {
    let lease = "keel-0123456789abcdef";
    let run = format!("{}-77", asked * 1000);
    let request = json!({"targets": ["mac"], "auto_place": false, "gpu_mode": "shared",
        "ram_gb": 8.0, "priority": "p1", "interruptible": false, "remote": false,
        "max_secs": 600, "queue_timeout_secs": 0});
    let body = json!({
        "schema": "keel.attached-run-receipt/1", "keel_version": "t", "lease_id": lease,
        "run_id": run, "uid": unsafe { libc::getuid() }, "boot_id": null, "owner": owner,
        "job_key_sha256": null, "tags": {"campaign": "hidden-tag"}, "state": "closed",
        "requested_at": stamp(asked), "queue_deadline_at": null, "request": request,
        "waited_for": "another_run",
        "grant": {"granted_at": stamp(start), "targets": ["mac"], "gpu_mode": "shared",
            "ram_gb": 8.0, "max_secs": 600, "started_at": stamp(start),
            "lease_expires_at": stamp(start + 600)},
        "supervisor": {"pid": 77, "birth": ""}, "command": null,
        "end": {"reason": "command_exited", "detail": "hidden detail", "keel_exit_code": code,
            "command_exit_code": code, "command_signal": null, "command_ended_at": stamp(end),
            "locks_dropped_at": stamp(end), "released_at": stamp(end),
            "leftover_processes": false, "remote_unverified": false, "held_ms": 1,
            "closed_at": stamp(end)},
    });
    fs::write(dir.join(format!("{lease}.{run}.json")), body.to_string()).unwrap();
}

async fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
    let reply = client
        .get(format!("http://{addr}{path}").parse().unwrap())
        .await
        .unwrap();
    assert_eq!(reply.status(), 200, "GET {path}");
    let body = reply.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn the_report_shows_load_and_runs_and_nothing_private() {
    let dir = TempDir::new().unwrap();
    let cfg = config(&dir);
    let receipts = dir.path().join("locks/receipts");
    fs::create_dir_all(&receipts).unwrap();
    let now = Utc::now().timestamp();

    // Two hours at 50 % and 2 % in turn: half of it busy.
    let conn = open_keel_db(&cfg.db_path(), None).unwrap();
    for ts in (now - 7_200..now).step_by(15) {
        let gpu = if ts % 60 < 30 { 50.0 } else { 2.0 };
        conn.execute(
            "INSERT INTO telemetry_samples (ts_epoch,node,ram_used_gb,ram_total_gb,gpu_util_pct,\
             idle_model_ram_gb) VALUES (?1,'mac',64,256,?2,20)",
            params![ts, gpu],
        )
        .unwrap();
        conn.execute("INSERT INTO cpu_samples VALUES (?1,'mac',30)", [ts])
            .unwrap();
    }
    let day = 86_400;
    receipt(
        &receipts,
        "long",
        now - 10 * day,
        now - 10 * day,
        now - 3_600,
        0,
    );
    receipt(
        &receipts,
        "over",
        now - 10 * day - 1,
        now - 10 * day,
        now - day,
        0,
    );
    receipt(&receipts, "builder", now - 900, now - 800, now - 600, 0);
    receipt(&receipts, "secret/job", now - 500, now - 499, now - 400, 3);
    let ci = |state: &str, start: Value, end: Value| {
        json!(["app", "build", "ipad", now - 300, start, end, state])
    };
    let file = json!({"schema": "keel.ci-runs/1", "generated_at": stamp(now), "since": now - 9_000,
        "runs": [ci("failed", json!(now - 290), json!(now - 200)), ci("queued", json!(null), json!(null))]});
    fs::write(dir.path().join("ci-runs.json"), file.to_string()).unwrap();
    let file = json!({"schema": "keel.macserve-view/1", "written_at": stamp(now), "ok": true,
        "paused": false, "pause_reason": null, "queued": [],
        "running": [{"repo": "org/secret-app", "kind": "build", "started_at": stamp(now - 60)}]});
    fs::write(dir.path().join("ci-now.json"), file.to_string()).unwrap();

    let server = start_web_server(Arc::new(cfg), "127.0.0.1:0", false)
        .await
        .unwrap();
    let raw = get(server.bound_addr, "/data?hours=6").await;
    for hidden in ["hidden", "secret/job", "keel-0123", "lease_id", "pid"] {
        assert!(!raw.contains(hidden), "{hidden} is shown");
    }
    let report = &serde_json::from_str::<Value>(&raw).unwrap()["report"];
    let runs: Vec<_> = report["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["project"].as_str().unwrap(),
                r["result"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        runs,
        [
            ("long", "ok"),
            ("builder", "ok"),
            ("secret (private)", "failed"),
            ("app", "failed"),
            ("app", "waiting"),
        ]
    );
    let first = &report["runs"][1];
    assert_eq!(first["asked"], now - 900);
    assert_eq!(first["start"], now - 800);
    assert_eq!(first["end"], now - 600);
    assert_eq!(first["cause"], "another_run");

    let mean = |key: &str| {
        let known: Vec<f64> = report["series"][key]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_f64)
            .collect();
        known.iter().sum::<f64>() / known.len() as f64
    };
    assert!((mean("gpu") - 26.0).abs() < 0.5);
    assert!((mean("gpu_busy") - 0.5).abs() < 0.02);
    assert_eq!(mean("cpu"), 30.0);
    assert_eq!(mean("idle_model"), 20.0);
    assert_eq!(report["since"]["ci"], now - 9_000);

    let page = get(server.bound_addr, "/").await;
    assert!(page.contains(r#"id="app""#));
    assert!(!page.contains("http://www.w3.org/1999") && !page.contains("https://"));
    let live = get(server.bound_addr, "/data?now").await;
    let live = serde_json::from_str::<Value>(&live).unwrap();
    assert!(live["report"].is_null());
    assert_eq!(live["now"]["ci"]["running"][0]["repo"], "secret (private)");
    server.shutdown().await;
}

#[test]
fn usage_page_names_every_wait_cause() {
    let html = include_str!("../src/insights.html");
    let line = html
        .lines()
        .find(|l| l.trim_start().starts_with("const CAUSES = {"))
        .expect("CAUSES object missing from insights.html");
    let body = line
        .split_once('{')
        .and_then(|(_, rest)| rest.rsplit_once('}'))
        .map(|(inside, _)| inside)
        .expect("malformed CAUSES object in insights.html");
    let keys: std::collections::HashSet<&str> = body
        .split(',')
        .filter_map(|entry| {
            entry
                .split_once(':')
                .map(|(k, _)| k.trim().trim_matches(['\'', '"']))
        })
        .collect();
    let all_causes = [
        WaitCause::AnotherRun,
        WaitCause::OutsideWork,
        WaitCause::Memory,
        WaitCause::Cpu,
        WaitCause::PauseWindow,
        WaitCause::Heat,
        WaitCause::Machine,
    ];
    for cause in all_causes {
        let expected_key = match cause {
            WaitCause::AnotherRun => "another_run",
            WaitCause::OutsideWork => "outside_work",
            WaitCause::Memory => "memory",
            WaitCause::Cpu => "cpu",
            WaitCause::PauseWindow => "pause_window",
            WaitCause::Heat => "heat",
            WaitCause::Machine => "machine",
        };
        let serialized = serde_json::to_value(cause).unwrap();
        assert_eq!(serialized.as_str(), Some(expected_key));
        assert!(
            keys.contains(expected_key),
            "usage page CAUSES is missing key '{expected_key}' (found: {keys:?})"
        );
    }
}

#[test]
fn waiting_run_key_does_not_depend_on_start_time() {
    let html = include_str!("../src/insights.html");
    let line = html
        .lines()
        .find(|l| l.trim_start().starts_with("const idOf ="))
        .expect("idOf missing from insights.html");
    assert!(
        !line.contains(".start"),
        "idOf must not include r.start or focus on a waiting run is lost when it starts: {line}"
    );
}
