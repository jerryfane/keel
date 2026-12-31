//! Usage page of a single machine: is it free, who uses it, who waits, when is it quiet.
//!
//! The page itself is static; its numbers come from `/data`. What may be shown is listed here field
//! by field: project, kind of job, times and sizes, never a command, path, prompt or lease ID.

use crate::batch_view::BatchView;
use crate::config::{mask_caller_label, KeelConfig};
use crate::macserve_view::{expand_tilde, parse_rfc3339_epoch, sanitize_short, CiJobView};
use crate::queue::GpuMode;
use crate::receipts::{self, EndReason, Receipt};
use crate::web::{open_db_read_only, WebStateResponse};
use chrono::Utc;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

pub const PAGE: &str = include_str!("insights.html");
pub const CI_RUNS_SCHEMA: &str = "keel.ci-runs/1";
/// GPU load from which a sample counts as busy; screen drawing alone stays below.
pub const GPU_BUSY_PCT: f64 = 10.0;

const HOUR: i64 = 3_600;
const HEAT_SECS: i64 = 30 * 24 * HOUR;
const MAX_CI_BYTES: u64 = 4 << 20;
const MAX_CI_RUNS: usize = 20_000;

/// The ranges the page offers, each with the width of one point of the chart.
const RANGES: [(u32, i64); 4] = [(6, 60), (24, 60), (168, 300), (720, 1_200)];

pub fn parse_range(query: Option<&str>) -> u32 {
    let hours = query
        .unwrap_or_default()
        .split('&')
        .find_map(|pair| pair.strip_prefix("hours=")?.parse().ok());
    RANGES
        .iter()
        .map(|&(h, _)| h)
        .find(|&h| Some(h) == hours)
        .unwrap_or(24)
}

/// One run, from Keel's receipts or from the CI file. Times are epoch seconds.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Run {
    /// Stable per-run ID (absent for sources that do not carry one).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// `keel` or `ci`.
    pub source: &'static str,
    pub project: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part: Option<String>,
    pub asked: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<i64>,
    /// `waiting`, `running`, `ok`, `failed`, `timeout`, `refused`, `stopped` or `unknown`.
    pub result: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_gb: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu: Option<GpuMode>,
    /// When the run is stopped at the latest.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub until: Option<i64>,
    /// What it waited for longest, one of `receipts::WaitCause`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<receipts::WaitCause>,
}

fn keel_run(r: &Receipt, alive: bool, private: &[String]) -> Option<Run> {
    let grant = r.grant.as_ref();
    let time = |s: &String| parse_rfc3339_epoch(s);
    let result = match &r.end {
        None if !alive => "unknown",
        None if grant.is_none() => "waiting",
        None => "running",
        Some(end) => match end.reason {
            EndReason::CommandExited if end.command_exit_code == Some(0) => "ok",
            EndReason::CommandExited | EndReason::StartFailed | EndReason::WaitError => "failed",
            EndReason::LeaseExpired => "timeout",
            EndReason::QueueTimeout | EndReason::QueueError => "refused",
            EndReason::Interrupted
            | EndReason::InterruptedBeforeGrant
            | EndReason::Yielded
            | EndReason::PauseWindowClosed => "stopped",
        },
    };
    Some(Run {
        id: (!r.run_id.is_empty()).then(|| r.run_id.clone()),
        source: "keel",
        project: sanitize_short(&mask_caller_label(&r.owner, private).0, 48),
        kind: String::new(),
        part: None,
        asked: time(&r.requested_at)?,
        start: grant.and_then(|g| time(&g.granted_at)),
        end: r
            .end
            .as_ref()
            .and_then(|e| time(e.released_at.as_ref().unwrap_or(&e.closed_at))),
        result,
        ram_gb: Some(r.request.ram_gb),
        gpu: Some(r.request.gpu_mode),
        until: grant
            .and_then(|g| g.lease_expires_at.as_ref())
            .and_then(time),
        cause: r.waited_for,
    })
}

#[derive(Deserialize)]
struct RawCiFile {
    schema: String,
    generated_at: String,
    since: i64,
    runs: Vec<RawCiRun>,
}

/// One CI job: project, kind, part, asked, start and end (epoch seconds), state.
#[derive(Deserialize)]
struct RawCiRun(
    String,
    String,
    Option<String>,
    i64,
    Option<i64>,
    Option<i64>,
    String,
);

struct CiRuns {
    since: i64,
    written: i64,
    runs: Vec<Run>,
}

fn ci_project(repo: &str, private: &[String]) -> String {
    sanitize_short(&mask_caller_label(repo, private).0, 48)
}

fn read_ci_runs(path: &Path, private: &[String]) -> Option<CiRuns> {
    let mut raw = String::new();
    File::open(path)
        .ok()?
        .take(MAX_CI_BYTES)
        .read_to_string(&mut raw)
        .ok()?;
    let file: RawCiFile = serde_json::from_str(&raw).ok()?;
    if file.schema != CI_RUNS_SCHEMA {
        return None;
    }
    let runs = file
        .runs
        .into_iter()
        .take(MAX_CI_RUNS)
        .map(|RawCiRun(project, kind, part, asked, start, end, state)| {
            let result = match (state.as_str(), start) {
                ("succeeded", _) => "ok",
                ("failed", _) => "failed",
                ("timed_out", _) => "timeout",
                ("cancelled" | "interrupted", _) => "stopped",
                ("queued", _) | ("preparing" | "running", None) => "waiting",
                ("preparing" | "running", Some(_)) => "running",
                _ => "unknown",
            };
            Run {
                id: None,
                source: "ci",
                project: ci_project(&project, private),
                kind: sanitize_short(&kind, 48),
                part: part.map(|p| sanitize_short(&p, 48)),
                asked,
                start,
                end,
                result,
                ram_gb: None,
                gpu: None,
                until: None,
                cause: None,
            }
        })
        .collect();
    Some(CiRuns {
        since: file.since,
        written: parse_rfc3339_epoch(&file.generated_at)?,
        runs,
    })
}

/// Averages per point; `None` where nothing was recorded.
#[derive(Debug, Default, Serialize)]
struct Series {
    start: i64,
    step: i64,
    gpu: Vec<Option<f64>>,
    gpu_peak: Vec<Option<f64>>,
    /// Share of the samples with the GPU at `GPU_BUSY_PCT` or more, 0 to 1.
    gpu_busy: Vec<Option<f64>>,
    cpu: Vec<Option<f64>>,
    ram: Vec<Option<f64>>,
    /// Memory of models that answered nothing at that time.
    idle_model: Vec<Option<f64>>,
}

type Row = (i64, [Option<f64>; 5]);

fn samples(conn: &Connection, node: &str, from: i64, step: i64) -> rusqlite::Result<Vec<Row>> {
    conn.prepare_cached(
        "SELECT ts_epoch / ?1, ROUND(AVG(gpu_util_pct), 1), ROUND(MAX(gpu_util_pct), 0), \
         ROUND(AVG(gpu_util_pct >= ?4), 3), ROUND(AVG(ram_used_gb), 1), \
         ROUND(AVG(idle_model_ram_gb), 1) \
         FROM telemetry_samples WHERE ts_epoch >= ?2 AND node = ?3 GROUP BY 1",
    )?
    .query_map(params![step, from, node, GPU_BUSY_PCT], |r| {
        Ok((
            r.get(0)?,
            [r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?],
        ))
    })?
    .collect()
}

fn cpu_samples(
    conn: &Connection,
    node: &str,
    from: i64,
    step: i64,
) -> rusqlite::Result<Vec<(i64, Option<f64>)>> {
    conn.prepare_cached(
        "SELECT ts_epoch / ?1, ROUND(AVG(cpu_pct), 1) FROM cpu_samples \
         WHERE ts_epoch >= ?2 AND node = ?3 GROUP BY 1",
    )?
    .query_map(params![step, from, node], |r| Ok((r.get(0)?, r.get(1)?)))?
    .collect()
}

fn series(conn: &Connection, node: &str, from: i64, to: i64, step: i64) -> Series {
    let first = from / step;
    let len = (to / step - first + 1).max(0) as usize;
    let empty = || vec![None; len];
    let mut out = Series {
        start: first * step,
        step,
        gpu: empty(),
        gpu_peak: empty(),
        gpu_busy: empty(),
        cpu: empty(),
        ram: empty(),
        idle_model: empty(),
    };
    let place = |bucket: i64| usize::try_from(bucket - first).ok().filter(|&i| i < len);
    for (bucket, [gpu, peak, busy, ram, idle]) in
        samples(conn, node, first * step, step).unwrap_or_default()
    {
        let Some(i) = place(bucket) else { continue };
        out.gpu[i] = gpu;
        out.gpu_peak[i] = peak;
        out.gpu_busy[i] = busy;
        out.ram[i] = ram;
        out.idle_model[i] = idle;
    }
    for (bucket, cpu) in cpu_samples(conn, node, first * step, step).unwrap_or_default() {
        if let Some(i) = place(bucket) {
            out.cpu[i] = cpu;
        }
    }
    out
}

fn first_sample(conn: &Connection, table: &str) -> Option<i64> {
    conn.query_row(&format!("SELECT MIN(ts_epoch) FROM {table}"), [], |r| {
        r.get(0)
    })
    .ok()?
}

/// Since when each kind of record exists; `None` when there is none.
#[derive(Debug, Default, Serialize)]
struct Since {
    load: Option<i64>,
    cpu: Option<i64>,
    keel: Option<i64>,
    ci: Option<i64>,
}

#[derive(Debug, Serialize)]
struct Report {
    hours: u32,
    from: i64,
    to: i64,
    since: Since,
    ram_total_gb: Option<f64>,
    gpu_busy_pct: f64,
    /// The chosen range and the equally long one before it.
    series: Series,
    /// Hour by hour for the last 30 days.
    hourly: Series,
    runs: Vec<Run>,
    /// Receipts that could not be read; their runs are missing above.
    unreadable: usize,
    ci_written: Option<i64>,
}

fn report(cfg: &KeelConfig, hours: u32) -> Report {
    let step = RANGES
        .iter()
        .find(|&&(h, _)| h == hours)
        .map_or(60, |&(_, s)| s);
    let to = Utc::now().timestamp();
    let from = to - i64::from(hours) * HOUR;
    let earliest = from - i64::from(hours) * HOUR;
    let node = cfg.nodes.first().map_or("", |n| n.name.as_str());

    let mut out = Report {
        hours,
        from,
        to,
        since: Since::default(),
        ram_total_gb: None,
        gpu_busy_pct: GPU_BUSY_PCT,
        series: Series::default(),
        hourly: Series::default(),
        runs: Vec::new(),
        unreadable: 0,
        ci_written: None,
    };
    if let Ok(Some(conn)) = open_db_read_only(&cfg.db_path()) {
        out.since.load = first_sample(&conn, "telemetry_samples");
        out.since.cpu = first_sample(&conn, "cpu_samples");
        out.ram_total_gb = conn
            .query_row(
                "SELECT ram_total_gb FROM telemetry_samples WHERE node = ?1 \
                 ORDER BY ts_epoch DESC LIMIT 1",
                [node],
                |r| r.get(0),
            )
            .unwrap_or(None);
        let known = out.since.load.unwrap_or(to);
        out.series = series(&conn, node, earliest.max(known), to, step);
        out.hourly = series(&conn, node, (to - HEAT_SECS).max(known), to, HOUR);
    }
    let reaches = |r: &Run| r.end.is_none_or(|end| end >= earliest);
    let private = &cfg.private_caller_patterns;
    if let Ok(found) = receipts::since(cfg, earliest) {
        out.since.keel = found.from;
        out.unreadable = found.unreadable;
        out.runs.extend(
            found
                .receipts
                .iter()
                .filter_map(|(r, alive)| keel_run(r, *alive, private)),
        );
    }
    if let Some(path) = &cfg.ci_runs_path {
        if let Some(ci) = read_ci_runs(&expand_tilde(path), private) {
            out.since.ci = Some(ci.since);
            out.ci_written = Some(ci.written);
            out.runs.extend(ci.runs.into_iter().filter(reaches));
        }
    }
    out.runs.sort_by_key(|r| r.asked);
    out
}

type ReportCache = Mutex<HashMap<(PathBuf, u32), (Instant, Arc<str>)>>;
static REPORTS: LazyLock<ReportCache> = LazyLock::new(Default::default);

/// The report of one range as JSON. The page asks once a minute; however many are open, the
/// machine computes it once per interval.
fn cached_report(cfg: &KeelConfig, hours: u32) -> Arc<str> {
    let ttl = Duration::from_secs(if hours > 168 { 240 } else { 50 });
    let key = (cfg.db_path(), hours);
    let mut map = REPORTS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, json)) = map.get(&key).filter(|(at, _)| at.elapsed() < ttl) {
        return Arc::clone(json);
    }
    let json: Arc<str> = serde_json::to_string(&report(cfg, hours))
        .unwrap_or_else(|_| "null".into())
        .into();
    map.insert(key, (Instant::now(), Arc::clone(&json)));
    json
}

/// The state of this moment.
#[derive(Debug, Serialize)]
struct Now<'a> {
    epoch: i64,
    /// When the machine was last measured.
    measured: i64,
    machine: &'a str,
    reachable: bool,
    gpu_pct: Option<f64>,
    cpu_pct: Option<f64>,
    ram_free_gb: Option<f64>,
    ram_total_gb: Option<f64>,
    /// Someone uses the GPU without telling Keel.
    outside: bool,
    /// Keel runs that run or wait now.
    runs: Vec<Run>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ci: Option<NowCi>,
    models: Vec<NowModel<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch: Option<&'a BatchView>,
}

#[derive(Debug, Serialize)]
struct NowCi {
    known: bool,
    paused: bool,
    /// CI keeps the machine free for one run until then.
    reserved_until: Option<i64>,
    /// Start and end of the next time set aside for image work.
    next_images: Option<(i64, i64)>,
    running: Vec<CiJobView>,
    waiting: Vec<CiJobView>,
}

#[derive(Debug, Serialize)]
struct NowModel<'a> {
    name: &'a str,
    healthy: bool,
    answering: usize,
}

fn now_json(cfg: &KeelConfig, state: &WebStateResponse) -> String {
    let node = state.nodes.first();
    let measured = state.timestamp_epoch;
    let cpu_pct = open_db_read_only(&cfg.db_path())
        .ok()
        .flatten()
        .and_then(|conn| {
            conn.query_row(
                "SELECT cpu_pct FROM cpu_samples WHERE ts_epoch >= ?1 ORDER BY ts_epoch DESC LIMIT 1",
                [measured - 60],
                |r| r.get(0),
            )
            .ok()
        });
    let runs = receipts::open(cfg)
        .iter()
        .filter_map(|r| keel_run(r, true, &cfg.private_caller_patterns))
        .collect();
    // Named as in the report, so that the page can match the two.
    let masked = |jobs: &[CiJobView]| {
        jobs.iter()
            .map(|job| CiJobView {
                repo: ci_project(&job.repo, &cfg.private_caller_patterns),
                ..job.clone()
            })
            .collect()
    };
    let now = Now {
        epoch: state.server_epoch,
        measured,
        machine: node.map_or("", |n| n.short_name.as_deref().unwrap_or(&n.name)),
        reachable: node.is_some_and(|n| n.reachable),
        gpu_pct: node.and_then(|n| n.gpu_util_pct),
        cpu_pct,
        ram_free_gb: node.and_then(|n| n.ram_available_gb),
        ram_total_gb: node.and_then(|n| n.ram_total_gb),
        outside: node.is_some_and(|n| n.external_manual_busy),
        runs,
        ci: state.macserve.as_ref().map(|ci| NowCi {
            known: ci.is_ok(),
            paused: ci.paused,
            reserved_until: ci.exclusive_window_until_epoch,
            next_images: ci
                .next_image_block
                .as_ref()
                .map(|b| (b.start_epoch, b.end_epoch)),
            running: masked(&ci.running),
            waiting: masked(&ci.queued),
        }),
        models: state
            .services
            .iter()
            .map(|s| NowModel {
                name: &s.name,
                healthy: s.healthy,
                answering: s.running,
            })
            .collect(),
        batch: state.batch.as_ref(),
    };
    serde_json::to_string(&now).unwrap_or_else(|_| "null".into())
}

/// Answer of `/data`: always the present state, and with `hours` also the report of that range.
pub fn data_json(cfg: &KeelConfig, query: Option<&str>, state: &WebStateResponse) -> String {
    let now = now_json(cfg, state);
    if query == Some("now") {
        return format!(r#"{{"now":{now}}}"#);
    }
    let report = cached_report(cfg, parse_range(query));
    format!(r#"{{"now":{now},"report":{report}}}"#)
}
