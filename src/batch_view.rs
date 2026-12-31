//! Read-only view of batch servers that another scheduler books (`fleetup.batch-view/1`).
//!
//! Keel shows these machines and books nothing on them. The file is written elsewhere and copied
//! here; a missing, invalid, or stale file (or host sample) is reported as `unknown`, and a value
//! that was not sent stays absent instead of becoming 0. The file format is in `docs/batch-view.md`.

use crate::config::KeelConfig;
use crate::macserve_view::{expand_tilde, parse_rfc3339_epoch, read_bounded, sanitize_short};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

pub const BATCH_VIEW_SCHEMA: &str = "fleetup.batch-view/1";
/// The writer renews the file every 2 minutes and asks readers to distrust it after 10.
pub const MAX_FRESH_SECS: i64 = 600;
pub const ROUTING_SCHEMA: &str = "fleetup.batch-routing/1";
/// The routing figures are renewed less often than the view that carries them.
pub const ROUTING_MAX_FRESH_SECS: i64 = 1_200;
/// Why a host did not take a job at some moment; any other code becomes `other reason`.
const HOST_REASONS: &[(&str, &str)] = &[
    ("cpu_full", "all processors taken"),
    ("memory_full", "all memory taken"),
    ("host_memory", "server itself short of memory"),
    ("cpu_pressure", "server too busy"),
    ("disk", "disk too full"),
    ("line", "room kept for an older job"),
    ("closed", "closed for new jobs"),
    ("unreachable", "not reachable"),
    ("docker", "Docker not ready"),
    ("wrong_arch", "wrong kind of processor"),
    ("missing_feature", "something the job needs is missing"),
    ("too_large", "the job is too large for it"),
    ("not_allowed", "the job may only run elsewhere"),
];
/// Why a job found no place at all; any other code becomes `reason not recorded`.
const NO_SLOT_CAUSES: &[(&str, &str)] = &[
    ("capacity", "everything was full"),
    ("pinning", "the job may only run on certain servers"),
    ("locality", "its files are only on one server"),
    ("lock", "another job held what it needed"),
    ("maintenance", "maintenance"),
    ("never_fits", "too large for every server"),
];
/// More rows than this are no list for people.
const MAX_ROWS: usize = 40;
/// Clocks of the two machines may differ a little; more than this is not a usable time.
const MAX_AHEAD_SECS: i64 = 60;

#[derive(Deserialize)]
struct RawHost {
    name: String,
    state: String,
    cpus_total: Option<f64>,
    cpus_used: Option<f64>,
    mem_total_gb: Option<f64>,
    mem_used_gb: Option<f64>,
    jobs_running: Option<u64>,
    jobs_waiting: Option<u64>,
    reason: Option<String>,
    sampled_at: Option<String>,
    /// Read on its own, so that a damaged extra never hides the host.
    idle: Option<Value>,
}

#[derive(Deserialize)]
struct RawView {
    schema: String,
    generated_at: String,
    hosts: Vec<RawHost>,
    routing: Option<Value>,
}

#[derive(Deserialize)]
struct RawRouting {
    schema: String,
    generated_at: String,
    from: String,
    to: String,
    #[serde(flatten)]
    figures: RoutingFigures,
}

/// Processors of the batch share that no job uses now.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdleCpus {
    /// Free on paper, but no job may take them now, because of `blocked_by`.
    pub blocked_cpus: Option<f64>,
    pub blocked_by: Option<String>,
    /// Plain wording for `blocked_by` (the code stays in `blocked_by` for older open pages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by_text: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JobEnds {
    pub ok: Option<u64>,
    pub failed: Option<u64>,
    pub no_slot: Option<u64>,
    pub stopped: Option<u64>,
}

/// Minutes, measured on `n` jobs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Spread {
    pub n: Option<u64>,
    pub median: Option<f64>,
    pub p90: Option<f64>,
    pub max: Option<f64>,
}

/// Median duration in minutes (only the usual time is shown).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TotalMin {
    pub median: Option<f64>,
}

/// A job counts once per host and reason, so rows must never be added up.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitedRow {
    pub host: String,
    pub reason: String,
    /// Plain wording for `reason` (the code stays in `reason` for older open pages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_text: Option<String>,
    pub jobs: Option<u64>,
    pub minutes: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NoSlotRow {
    pub cause: String,
    /// Plain wording for `cause` (the code stays in `cause` for older open pages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause_text: Option<String>,
    /// The caller allowed less than 5 minutes; a remark, not a cause.
    pub short_wait: Option<bool>,
    pub jobs: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitingNow {
    pub jobs: Option<u64>,
    pub oldest_min: Option<f64>,
    /// Waiting for more than 60 minutes.
    pub starving: Option<u64>,
}

/// What the other scheduler reports about placing its jobs. Absent stays absent.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RoutingFigures {
    pub jobs: Option<JobEnds>,
    pub wait_min: Option<Spread>,
    pub total_min: Option<TotalMin>,
    pub waited: Option<Vec<WaitedRow>>,
    pub no_slot: Option<Vec<NoSlotRow>>,
    pub waiting_now: Option<WaitingNow>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct OmittedRows {
    total: usize,
    unknown: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoutingView {
    /// False when the figures are unusable or stale; `figures` is then empty.
    pub ok: bool,
    pub age_secs: Option<i64>,
    /// The time the figures cover.
    pub from: Option<i64>,
    pub to: Option<i64>,
    /// True when `to` lies within the freshness window of now.
    pub ends_now: bool,
    pub figures: RoutingFigures,
    /// `waited` rows dropped by the row limit (known zeros are removed first).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub waited_omitted: usize,
    /// How many of `waited_omitted` had unknown minutes.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub waited_omitted_unknown: usize,
    /// `no_slot` rows dropped by the row limit (known zeros are removed first).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub no_slot_omitted: usize,
    /// How many of `no_slot_omitted` had unknown job counts.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub no_slot_omitted_unknown: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchHostState {
    /// Takes new jobs.
    Open,
    /// Its scheduler accepts no new job now, for example under high load; running ones go on.
    Closed,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchHostView {
    pub name: String,
    pub state: BatchHostState,
    /// The share set aside for batch jobs, not the whole server; the same holds for memory.
    pub cpus_total: Option<f64>,
    pub cpus_used: Option<f64>,
    pub mem_total_gb: Option<f64>,
    pub mem_used_gb: Option<f64>,
    pub jobs_running: Option<u64>,
    pub jobs_waiting: Option<u64>,
    /// Why a closed host takes no new jobs, in the writer's words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Age of the last reading of this host.
    pub age_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle: Option<IdleCpus>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchView {
    /// False when the file is missing, invalid, or stale; `hosts` is then empty.
    pub ok: bool,
    pub age_secs: Option<i64>,
    pub reason: Option<String>,
    pub hosts: Vec<BatchHostView>,
    /// Absent when the writer sends no routing figures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing: Option<RoutingView>,
}

fn unknown(age_secs: Option<i64>, reason: &str) -> BatchView {
    BatchView {
        ok: false,
        age_secs,
        reason: Some(reason.into()),
        hosts: Vec::new(),
        routing: None,
    }
}

fn amount(v: Option<f64>) -> Option<f64> {
    v.filter(|v| v.is_finite() && *v >= 0.0)
}

/// Normalized code (for older pages) and plain wording for `code`.
fn known_entry(
    code: &str,
    known: &[(&str, &str)],
    fallback_code: &str,
    fallback_text: &str,
) -> (String, String) {
    known
        .iter()
        .find_map(|&(k, text)| (k == code).then_some((k, text)))
        .map_or_else(
            || (fallback_code.into(), fallback_text.into()),
            |(k, text)| (k.into(), text.into()),
        )
}

fn idle_view(raw: Value) -> Option<IdleCpus> {
    let idle: IdleCpus = serde_json::from_value(raw).ok()?;
    let (blocked_by, blocked_by_text) = match idle.blocked_by {
        Some(r) => {
            let (code, text) = known_entry(&r, HOST_REASONS, "other", "other reason");
            (Some(code), Some(text))
        }
        None => (None, None),
    };
    Some(IdleCpus {
        blocked_cpus: amount(idle.blocked_cpus),
        blocked_by,
        blocked_by_text,
    })
}

/// Drops rows with a known zero, truncates to `MAX_ROWS`, and counts what was cut.
fn cut_rows<T>(
    rows: &mut Vec<T>,
    keep: impl Fn(&T) -> bool,
    is_unknown: impl Fn(&T) -> bool,
) -> OmittedRows {
    rows.retain(keep);
    if rows.len() <= MAX_ROWS {
        return OmittedRows::default();
    }
    let unknown = rows[MAX_ROWS..].iter().filter(|r| is_unknown(r)).count();
    let total = rows.len() - MAX_ROWS;
    rows.truncate(MAX_ROWS);
    OmittedRows { total, unknown }
}

fn routing_view(raw: Value, now_epoch: i64) -> RoutingView {
    let unusable = |age_secs| RoutingView {
        ok: false,
        age_secs,
        from: None,
        to: None,
        ends_now: false,
        figures: RoutingFigures::default(),
        waited_omitted: 0,
        waited_omitted_unknown: 0,
        no_slot_omitted: 0,
        no_slot_omitted_unknown: 0,
    };
    let Ok(raw) = serde_json::from_value::<RawRouting>(raw) else {
        return unusable(None);
    };
    let age_secs = age_of(&raw.generated_at, now_epoch);
    let (from, to) = (parse_rfc3339_epoch(&raw.from), parse_rfc3339_epoch(&raw.to));
    let to_age = age_of(&raw.to, now_epoch);
    if raw.schema != ROUTING_SCHEMA
        || age_secs.is_none_or(|age| age > ROUTING_MAX_FRESH_SECS)
        || to_age.is_none()
        || !matches!((from, to), (Some(from), Some(to)) if from < to)
    {
        return unusable(age_secs);
    }
    let ends_now = to_age.is_some_and(|age| age <= ROUTING_MAX_FRESH_SECS);
    let mut figures = raw.figures;
    if let Some(spread) = &mut figures.wait_min {
        spread.median = amount(spread.median);
        spread.p90 = amount(spread.p90);
        spread.max = amount(spread.max);
    }
    if let Some(total) = &mut figures.total_min {
        total.median = amount(total.median);
    }
    let waited_cut = figures
        .waited
        .as_mut()
        .map(|rows| {
            for row in rows.iter_mut() {
                row.host = sanitize_short(&row.host, 32);
                let (code, text) = known_entry(&row.reason, HOST_REASONS, "other", "other reason");
                row.reason = code;
                row.reason_text = Some(text);
                row.minutes = amount(row.minutes);
            }
            rows.sort_by(|a, b| match (a.minutes, b.minutes) {
                (Some(x), Some(y)) => y.total_cmp(&x),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            });
            cut_rows(
                rows,
                |r| r.minutes.is_none_or(|m| m > 0.0),
                |r| r.minutes.is_none(),
            )
        })
        .unwrap_or_default();
    let no_slot_cut = figures
        .no_slot
        .as_mut()
        .map(|rows| {
            rows.sort_by_key(|a| std::cmp::Reverse(a.jobs));
            let omitted = cut_rows(rows, |r| r.jobs.is_none_or(|j| j > 0), |r| r.jobs.is_none());
            for row in rows {
                let (code, text) =
                    known_entry(&row.cause, NO_SLOT_CAUSES, "unknown", "reason not recorded");
                row.cause = code;
                row.cause_text = Some(text);
            }
            omitted
        })
        .unwrap_or_default();
    if let Some(waiting) = &mut figures.waiting_now {
        waiting.oldest_min = amount(waiting.oldest_min);
    }
    RoutingView {
        ok: true,
        age_secs,
        from,
        to,
        ends_now,
        figures,
        waited_omitted: waited_cut.total,
        waited_omitted_unknown: waited_cut.unknown,
        no_slot_omitted: no_slot_cut.total,
        no_slot_omitted_unknown: no_slot_cut.unknown,
    }
}

/// Age of `stamp`, or `None` when it is no time or lies in the future.
fn age_of(stamp: &str, now_epoch: i64) -> Option<i64> {
    let age = now_epoch.saturating_sub(parse_rfc3339_epoch(stamp)?);
    (age >= -MAX_AHEAD_SECS).then_some(age.max(0))
}

fn host_view(raw: RawHost, now_epoch: i64) -> Option<BatchHostView> {
    let name = sanitize_short(&raw.name, 32);
    if name.is_empty() {
        return None;
    }
    let age_secs = raw
        .sampled_at
        .as_deref()
        .and_then(|at| age_of(at, now_epoch));
    let state = match raw.state.as_str() {
        "open" => BatchHostState::Open,
        "closed" => BatchHostState::Closed,
        _ => BatchHostState::Unknown,
    };
    if state == BatchHostState::Unknown || age_secs.is_none_or(|age| age > MAX_FRESH_SECS) {
        return Some(BatchHostView {
            name,
            state: BatchHostState::Unknown,
            cpus_total: None,
            cpus_used: None,
            mem_total_gb: None,
            mem_used_gb: None,
            jobs_running: None,
            jobs_waiting: None,
            reason: None,
            age_secs,
            idle: None,
        });
    }
    Some(BatchHostView {
        name,
        state,
        cpus_total: amount(raw.cpus_total),
        cpus_used: amount(raw.cpus_used),
        mem_total_gb: amount(raw.mem_total_gb),
        mem_used_gb: amount(raw.mem_used_gb),
        jobs_running: raw.jobs_running,
        jobs_waiting: raw.jobs_waiting,
        reason: raw
            .reason
            .filter(|_| state == BatchHostState::Closed)
            .map(|r| sanitize_short(&r, 80))
            .filter(|r| !r.is_empty()),
        age_secs,
        idle: raw.idle.and_then(idle_view),
    })
}

/// The view named by `batch_view_path`; `None` when that is unset.
pub fn load_for_config(cfg: &KeelConfig, now_epoch: i64) -> Option<BatchView> {
    let path = cfg.batch_view_path.as_deref()?;
    Some(read_view_file(&expand_tilde(path), now_epoch))
}

pub fn read_view_file(path: &Path, now_epoch: i64) -> BatchView {
    match read_bounded(path) {
        Ok(text) => parse_view(&text, now_epoch),
        Err(reason) => unknown(None, reason),
    }
}

pub fn parse_view(text: &str, now_epoch: i64) -> BatchView {
    let Ok(raw) = serde_json::from_str::<RawView>(text) else {
        return unknown(None, "invalid view json");
    };
    if raw.schema != BATCH_VIEW_SCHEMA {
        return unknown(None, "unsupported view schema");
    }
    let Some(age) = age_of(&raw.generated_at, now_epoch) else {
        return unknown(None, "invalid generated_at");
    };
    if age > MAX_FRESH_SECS {
        return unknown(Some(age), "stale view");
    }
    BatchView {
        ok: true,
        age_secs: Some(age),
        reason: None,
        hosts: raw
            .hosts
            .into_iter()
            .filter_map(|host| host_view(host, now_epoch))
            .collect(),
        routing: raw.routing.map(|routing| routing_view(routing, now_epoch)),
    }
}
