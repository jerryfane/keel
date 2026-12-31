//! Batch servers booked elsewhere: shown as sent, and never as idle when nothing is known.

use chrono::{SecondsFormat, TimeZone, Utc};
use keel::batch_view::{
    parse_view, read_view_file, BatchHostState, BatchView, BATCH_VIEW_SCHEMA, MAX_FRESH_SECS,
};
use keel::config::KeelConfig;
use keel::telemetry::{KeelState, WorthItSummary};
use keel::web::render_snapshot_html;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;

const NOW: i64 = 1_798_200_000;

fn iso(epoch: i64) -> String {
    Utc.timestamp_opt(epoch, 0)
        .single()
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn host(name: &str, now: i64) -> Value {
    json!({
        "name": name, "state": "open", "cpus_total": 12, "cpus_used": 2.25,
        "mem_total_gb": 40, "mem_used_gb": 2.0, "jobs_running": 1, "jobs_waiting": 0,
        "sampled_at": iso(now - 20),
    })
}

fn view(now: i64, hosts: Vec<Value>) -> Value {
    json!({"schema": BATCH_VIEW_SCHEMA, "generated_at": iso(now - 10), "hosts": hosts})
}

fn parse(v: &Value) -> BatchView {
    parse_view(&v.to_string(), NOW)
}

#[test]
fn hosts_are_shown_as_sent_and_missing_values_stay_missing() {
    let mut partial = host("netcup", NOW);
    partial["state"] = json!("closed");
    partial["reason"] = json!("kept free until 18:45");
    partial["cpus_used"] = Value::Null;
    partial.as_object_mut().unwrap().remove("jobs_waiting");
    let mut open = host("hetzner2", NOW);
    open["reason"] = json!("not of an open host");
    let got = parse(&view(NOW, vec![open, partial]));
    assert!(got.ok);
    assert_eq!(got.age_secs, Some(10));
    let (a, b) = (&got.hosts[0], &got.hosts[1]);
    assert_eq!(
        (a.name.as_str(), a.state),
        ("hetzner2", BatchHostState::Open)
    );
    assert_eq!((a.cpus_used, a.cpus_total), (Some(2.25), Some(12.0)));
    assert_eq!((a.jobs_running, a.jobs_waiting), (Some(1), Some(0)));
    assert_eq!(a.age_secs, Some(20));
    assert_eq!(b.state, BatchHostState::Closed);
    assert_eq!((b.cpus_used, b.jobs_waiting), (None, None));
    assert_eq!(a.reason, None);
    assert_eq!(b.reason.as_deref(), Some("kept free until 18:45"));
    assert_eq!(b.cpus_total, Some(12.0));
}

#[test]
fn stale_or_unusable_data_is_unknown_and_carries_no_numbers() {
    for sampled in [
        json!(iso(NOW - MAX_FRESH_SECS - 1)),
        json!(iso(NOW + 3_600)),
        json!("yesterday"),
        Value::Null,
    ] {
        let mut h = host("netcup", NOW);
        h["sampled_at"] = sampled;
        let got = parse(&view(NOW, vec![h]));
        assert_eq!(got.hosts[0].state, BatchHostState::Unknown);
        assert_eq!(got.hosts[0].cpus_total, None);
        assert_eq!(got.hosts[0].jobs_running, None);
    }

    let mut stale = view(NOW, vec![host("netcup", NOW)]);
    stale["generated_at"] = json!(iso(NOW - MAX_FRESH_SECS - 1));
    let got = parse(&stale);
    assert!(!got.ok && got.hosts.is_empty());
    assert_eq!(got.age_secs, Some(MAX_FRESH_SECS + 1));

    let mut other = view(NOW, vec![host("netcup", NOW)]);
    other["schema"] = json!("fleetup.batch-view/2");
    assert!(!parse(&other).ok);
    assert!(!parse_view("", NOW).ok);

    let dir = tempfile::tempdir().unwrap();
    assert!(!read_view_file(&dir.path().join("none.json"), NOW).ok);
    let big = dir.path().join("big.json");
    fs::write(&big, " ".repeat(600 * 1024)).unwrap();
    assert!(!read_view_file(&big, NOW).ok);
}

/// Whatever arrives, the parser neither panics nor shows a number that was not sent or an open
/// server whose reading is missing or old.
#[test]
fn seeded_damaged_views_never_show_invented_numbers() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % below as u64) as usize
    };
    let odd = [
        Value::Null,
        json!(-1),
        json!(0),
        json!(1e308),
        json!(u64::MAX),
        json!("12"),
        json!([]),
        json!("\u{0}<b>x</b>"),
        json!(iso(NOW + 10_000)),
        json!("9999-12-31T23:59:59Z"),
        json!("0000-01-01T00:00:00Z"),
    ];
    let fields = [
        "name",
        "state",
        "cpus_total",
        "cpus_used",
        "mem_total_gb",
        "mem_used_gb",
        "jobs_running",
        "jobs_waiting",
        "sampled_at",
    ];
    let mut usable = 0;
    for _ in 0..500 {
        let mut h = host("hetzner2", NOW);
        for _ in 0..=next(2) {
            let field = fields[next(fields.len())];
            if next(4) == 0 {
                h.as_object_mut().unwrap().remove(field);
            } else {
                h[field] = odd[next(odd.len())].clone();
            }
        }
        let mut text = view(NOW, vec![h.clone()]).to_string();
        if next(5) == 0 {
            text.truncate(next(text.len()));
        }
        let got = parse_view(&text, NOW);
        for shown in &got.hosts {
            usable += 1;
            for (field, value) in [
                ("cpus_total", shown.cpus_total),
                ("cpus_used", shown.cpus_used),
                ("mem_total_gb", shown.mem_total_gb),
                ("mem_used_gb", shown.mem_used_gb),
                ("jobs_running", shown.jobs_running.map(|n| n as f64)),
                ("jobs_waiting", shown.jobs_waiting.map(|n| n as f64)),
            ] {
                if let Some(value) = value {
                    assert_eq!(h[field].as_f64(), Some(value), "{field} in {h}");
                    assert!(value >= 0.0);
                    assert_ne!(shown.state, BatchHostState::Unknown);
                }
            }
            if shown.state != BatchHostState::Unknown {
                assert!(shown.age_secs.is_some_and(|age| age <= MAX_FRESH_SECS));
            }
            assert!(!shown.name.chars().any(char::is_control));
        }
    }
    assert!(
        usable > 100,
        "the damage must not hide every host: {usable}"
    );
}

#[test]
fn page_marks_the_servers_as_managed_elsewhere_and_tokens_as_not_measured() {
    let dir = tempfile::tempdir().unwrap();
    let now = Utc::now().timestamp();
    let path = dir.path().join("batch.json");
    let mut evil = host("<b>netcup</b>", now);
    evil["cpus_used"] = Value::Null;
    evil["state"] = json!("closed");
    evil["reason"] = json!("kept <i>free</i>");
    evil["jobs_running"] = json!(7);
    evil["jobs_waiting"] = Value::Null;
    fs::write(
        &path,
        view(now, vec![host("hetzner2", now), evil]).to_string(),
    )
    .unwrap();
    let mut cfg = KeelConfig {
        state_dir: dir.path().into(),
        lock_dir: dir.path().join("locks"),
        batch_view_path: Some(path.clone()),
        ..KeelConfig::default()
    };
    let state = KeelState {
        timestamp_utc: iso(now),
        timestamp_epoch: now,
        pause_windows: HashMap::new(),
        pause_window_until: HashMap::new(),
        thermal: HashMap::new(),
        nodes: vec![],
        services: vec![],
        queue_total: 0,
        worth_it_24h: WorthItSummary::default(),
        macserve: None,
    };
    let html = render_snapshot_html(&cfg, &state);
    for want in [
        "managed by fleetup's router",
        "Keel books nothing on these servers",
        "hetzner2",
        "2.3 of 12 CPUs",
        "2 of 40 GB",
        "1 running · 0 waiting",
        "7 running<",
        "&lt;b&gt;netcup",
        "closed for new jobs: kept &lt;i&gt;free",
        "12 CPUs, use unknown",
        "not measured",
        "Last 7 days: no direct runs recorded",
    ] {
        assert!(html.contains(want), "{want} missing");
    }

    fs::remove_file(&path).unwrap();
    let html = render_snapshot_html(&cfg, &state);
    assert!(html.contains("unknown (no data)"));
    assert!(!html.contains("0 running"));

    cfg.batch_view_path = None;
    assert!(!render_snapshot_html(&cfg, &state).contains("Batch servers"));
}

fn routing(now: i64) -> Value {
    json!({
        "schema": "fleetup.batch-routing/1", "generated_at": iso(now - 30),
        "from": iso(now - 86_430), "to": iso(now - 30), "chooser": "current",
        "jobs": {"ok": 160, "failed": 30, "no_slot": 6, "stopped": null},
        "wait_min": {"n": 0, "median": null, "p90": null, "max": null},
        "total_min": {"n": 69, "median": 2.5, "p90": -1},
        "size": null,
        "waited": [
            {"host": "netcup", "reason": "memory_full", "jobs": 19, "minutes": 49},
            {"host": "netcup", "reason": "<b>new</b>", "jobs": 1, "minutes": 2},
        ],
        "no_slot": [
            {"cause": "capacity", "short_wait": true, "jobs": 2},
            {"cause": "brand_new", "short_wait": null, "jobs": 4},
        ],
        "waiting_now": {"jobs": 0, "oldest_min": null, "starving": 0},
        "prediction": {"mode": "shadow"},
    })
}

#[test]
fn routing_figures_are_shown_as_sent_and_unknown_codes_become_other() {
    let mut h = host("netcup", NOW);
    h["idle"] =
        json!({"cpus": 6.4, "usable_cpus": 0.0, "blocked_cpus": 6.4, "blocked_by": "cpu_pressure"});
    let mut v = view(NOW, vec![h]);
    v["routing"] = routing(NOW);
    let got = parse(&v);
    let idle = got.hosts[0].idle.as_ref().unwrap();
    assert_eq!(idle.blocked_cpus, Some(6.4));
    assert_eq!(idle.blocked_by.as_deref(), Some("cpu_pressure"));
    assert_eq!(idle.blocked_by_text.as_deref(), Some("server too busy"));

    let r = got.routing.unwrap();
    assert!(r.ok);
    assert!(r.ends_now);
    assert_eq!((r.from, r.to), (Some(NOW - 86_430), Some(NOW - 30)));
    let f = r.figures;
    let jobs = f.jobs.unwrap();
    assert_eq!((jobs.ok, jobs.stopped), (Some(160), None));
    let (wait, total) = (f.wait_min.unwrap(), f.total_min.unwrap());
    assert_eq!((wait.n, wait.median), (Some(0), None));
    assert_eq!(total.median, Some(2.5));
    let waited = f.waited.unwrap();
    let reason_codes: Vec<_> = waited.iter().map(|w| w.reason.as_str()).collect();
    let reason_texts: Vec<_> = waited
        .iter()
        .map(|w| w.reason_text.as_deref().unwrap())
        .collect();
    assert_eq!(reason_codes, ["memory_full", "other"]);
    assert_eq!(reason_texts, ["all memory taken", "other reason"]);
    let no_slot = f.no_slot.unwrap();
    let cause_codes: Vec<_> = no_slot.iter().map(|n| n.cause.as_str()).collect();
    let cause_texts: Vec<_> = no_slot
        .iter()
        .map(|n| n.cause_text.as_deref().unwrap())
        .collect();
    assert_eq!(cause_codes, ["unknown", "capacity"]);
    assert_eq!(cause_texts, ["reason not recorded", "everything was full"]);
}

#[test]
fn unusable_routing_figures_are_unknown_and_leave_the_hosts_alone() {
    let mut cases = vec![json!("text"), json!({}), json!([1])];
    for (key, bad) in [
        ("generated_at", json!(iso(NOW - 1_201))),
        ("generated_at", json!(iso(NOW + 3_600))),
        ("schema", json!("fleetup.batch-routing/2")),
        ("to", json!(iso(NOW - 90_000))),
        ("from", json!("yesterday")),
        ("waited", json!([{"host": 3}])),
        ("jobs", json!({"ok": "many"})),
    ] {
        let mut r = routing(NOW);
        r[key] = bad;
        cases.push(r);
    }
    for case in cases {
        let mut h = host("netcup", NOW);
        h["idle"] = json!("damaged");
        let mut v = view(NOW, vec![h]);
        v["routing"] = case.clone();
        let got = parse(&v);
        assert_eq!(got.hosts[0].jobs_running, Some(1), "{case}");
        assert_eq!(got.hosts[0].idle, None);
        let r = got.routing.unwrap();
        assert!(!r.ok, "{case}");
        assert_eq!(r.figures, Default::default(), "{case}");
    }
    assert_eq!(
        parse(&view(NOW, vec![host("netcup", NOW)])).routing,
        None,
        "a writer without routing figures is no fault"
    );
}

#[test]
fn routing_future_window_end_is_unusable() {
    let mut r = routing(NOW);
    r["from"] = json!(iso(NOW - 3_600));
    r["to"] = json!(iso(NOW + 3_600));
    let mut v = view(NOW, vec![host("netcup", NOW)]);
    v["routing"] = r;
    let got = parse(&v).routing.unwrap();
    assert!(!got.ok, "a future window end must be rejected");
    assert!(!got.ends_now);
}

#[test]
fn routing_old_window_marks_ends_now_false() {
    let mut r = routing(NOW);
    r["from"] = json!(iso(NOW - 40 * 86_400));
    r["to"] = json!(iso(NOW - 39 * 86_400));
    let mut v = view(NOW, vec![host("netcup", NOW)]);
    v["routing"] = r;
    let got = parse(&v).routing.unwrap();
    assert!(got.ok);
    assert!(
        !got.ends_now,
        "a window ending 39 days ago does not end now"
    );
}

#[test]
fn waited_rows_are_sorted_by_minutes_descending_before_truncating() {
    let mut r = routing(NOW);
    let mut rows: Vec<Value> = (0..41)
        .map(|i| {
            json!({
                "host": format!("h{i}"),
                "reason": "memory_full",
                "jobs": i + 1,
                "minutes": i + 1,
            })
        })
        .collect();
    rows.push(json!({"host": "h_zero", "reason": "disk", "jobs": 3, "minutes": 0}));
    rows.push(json!({"host": "h_unknown", "reason": "disk", "jobs": 9, "minutes": null}));
    r["waited"] = Value::Array(rows);
    let mut no_slot: Vec<Value> = (0..41)
        .map(|i| json!({"cause": "capacity", "short_wait": false, "jobs": i + 1}))
        .collect();
    no_slot.push(json!({"cause": "lock", "short_wait": false, "jobs": 0}));
    no_slot.push(json!({"cause": "maintenance", "short_wait": false, "jobs": null}));
    r["no_slot"] = Value::Array(no_slot);
    let mut v = view(NOW, vec![host("netcup", NOW)]);
    v["routing"] = r;
    let got = parse(&v).routing.unwrap();
    assert!(got.ok);
    let waited = got.figures.waited.unwrap();
    assert_eq!(waited.len(), 40);
    assert_eq!(waited[0].host, "h40");
    assert_eq!(waited[0].minutes, Some(41.0));
    assert_eq!(waited[39].host, "h1");
    assert_eq!(waited[39].minutes, Some(2.0));
    assert_eq!(got.waited_omitted, 2);
    assert_eq!(got.waited_omitted_unknown, 1);
    let no_slot = got.figures.no_slot.unwrap();
    assert_eq!(no_slot.len(), 40);
    assert_eq!(no_slot[0].jobs, Some(41));
    assert_eq!(no_slot[39].jobs, Some(2));
    assert_eq!(got.no_slot_omitted, 2);
    assert_eq!(got.no_slot_omitted_unknown, 1);
}

#[test]
fn omitted_rows_keep_numeric_totals_for_older_pages() {
    let mut r = routing(NOW);
    let mut rows: Vec<Value> = (0..41)
        .map(|i| {
            json!({
                "host": format!("h{i}"),
                "reason": "memory_full",
                "jobs": i + 1,
                "minutes": i + 1,
            })
        })
        .collect();
    rows.push(json!({"host": "h_unknown", "reason": "disk", "jobs": 9, "minutes": null}));
    r["waited"] = Value::Array(rows);
    let mut no_slot: Vec<Value> = (0..41)
        .map(|i| json!({"cause": "capacity", "short_wait": false, "jobs": i + 1}))
        .collect();
    no_slot.push(json!({"cause": "maintenance", "short_wait": false, "jobs": null}));
    r["no_slot"] = Value::Array(no_slot);
    let mut v = view(NOW, vec![host("netcup", NOW)]);
    v["routing"] = r;

    let got = parse(&v).routing.unwrap();
    let wire = serde_json::to_value(&got).unwrap();
    assert_eq!(
        wire["waited_omitted"],
        json!(2),
        "waited_omitted must stay a number for open pages across upgrades: {wire}"
    );
    assert_eq!(
        wire["waited_omitted_unknown"],
        json!(1),
        "waited_omitted_unknown must be sent for open pages across upgrades: {wire}"
    );
    assert_eq!(
        wire["no_slot_omitted"],
        json!(2),
        "no_slot_omitted must stay a number for open pages across upgrades: {wire}"
    );
    assert_eq!(
        wire["no_slot_omitted_unknown"],
        json!(1),
        "no_slot_omitted_unknown must be sent for open pages across upgrades: {wire}"
    );
    let wire_obj = wire.as_object().unwrap();
    assert!(
        !wire_obj.contains_key("waited_cut"),
        "waited_cut must not be sent alongside waited_omitted: {wire}"
    );
    assert!(
        !wire_obj.contains_key("no_slot_cut"),
        "no_slot_cut must not be sent alongside no_slot_omitted: {wire}"
    );

    let mut small = view(NOW, vec![host("netcup", NOW)]);
    small["routing"] = routing(NOW);
    let small_wire = serde_json::to_value(parse(&small).routing.unwrap()).unwrap();
    let obj = small_wire.as_object().unwrap();
    for key in [
        "waited_omitted",
        "waited_omitted_unknown",
        "no_slot_omitted",
        "no_slot_omitted_unknown",
        "waited_cut",
        "no_slot_cut",
    ] {
        assert!(!obj.contains_key(key), "unexpected {key} when nothing cut");
    }
}
