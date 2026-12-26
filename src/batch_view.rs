//! Read-only view of batch servers that another scheduler books (`fleetup.batch-view/1`).
//!
//! Keel shows these machines and books nothing on them. The file is written elsewhere and copied
//! here; a missing, invalid, or stale file (or host sample) is reported as `unknown`, and a value
//! that was not sent stays absent instead of becoming 0. The file format is in `docs/batch-view.md`.

use crate::config::KeelConfig;
use crate::macserve_view::{expand_tilde, parse_rfc3339_epoch, read_bounded, sanitize_short};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const BATCH_VIEW_SCHEMA: &str = "fleetup.batch-view/1";
/// The writer renews the file every 2 minutes and asks readers to distrust it after 10.
pub const MAX_FRESH_SECS: i64 = 600;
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
}

#[derive(Deserialize)]
struct RawView {
    schema: String,
    generated_at: String,
    hosts: Vec<RawHost>,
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
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchView {
    /// False when the file is missing, invalid, or stale; `hosts` is then empty.
    pub ok: bool,
    pub age_secs: Option<i64>,
    pub reason: Option<String>,
    pub hosts: Vec<BatchHostView>,
}

fn unknown(age_secs: Option<i64>, reason: &str) -> BatchView {
    BatchView {
        ok: false,
        age_secs,
        reason: Some(reason.into()),
        hosts: Vec::new(),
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
        });
    }
    let amount = |v: Option<f64>| v.filter(|v| v.is_finite() && *v >= 0.0);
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
    }
}
