//! Read-only macserve CI view (`keel.macserve-view/1`).
//!
//! Reads the JSON snapshot written by the dev2306 feeder (`studio-view-feed.sh`) on each
//! status, queue, or web request. Missing, invalid, `ok: false`, or stale (> 90 s) files are
//! reported as `unknown` (never `idle`), and Keel works identically when `macserve_view_path`
//! is unset.

use crate::config::KeelConfig;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

pub const MACSERVE_VIEW_SCHEMA: &str = "keel.macserve-view/1";
pub const MAX_FRESH_SECS: i64 = 90;
const MAX_VIEW_BYTES: u64 = 512 * 1024;

#[derive(Debug, Clone, Deserialize)]
struct RawImageBlock {
    start: String,
    end: String,
}

#[derive(Debug, Clone, Deserialize)]
struct RawCiJob {
    repo: String,
    #[serde(default)]
    pr: Option<u64>,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    shard: Option<String>,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    created_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct RawMacserveView {
    schema: String,
    written_at: String,
    ok: bool,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    pause_reason: Option<String>,
    #[serde(default)]
    exclusive_window_until: Option<String>,
    #[serde(default)]
    running: Vec<RawCiJob>,
    #[serde(default)]
    queued: Vec<RawCiJob>,
    #[serde(default)]
    oldest_wait_s: Option<u64>,
    #[serde(default)]
    linux_slot_held: bool,
    #[serde(default)]
    next_image_block: Option<RawImageBlock>,
}

/// One CI job sanitized for display (repo without owner prefix, age instead of timestamp).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiJobView {
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr: Option<u64>,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_secs: Option<i64>,
}

/// Next (or active) scheduled image block window as UTC epoch bounds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageBlockView {
    pub start_epoch: i64,
    pub end_epoch: i64,
}

/// Evaluated macserve CI view attached to `KeelState` and `WebStateResponse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MacserveViewSnapshot {
    pub schema: String,
    /// `"ok"` when fresh (<= 90 s) and `ok == true`; `"unknown"` otherwise.
    pub status: String,
    pub ok: bool,
    pub fresh: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_window_until_epoch: Option<i64>,
    pub running_count: usize,
    pub queued_count: usize,
    pub running: Vec<CiJobView>,
    pub queued: Vec<CiJobView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_wait_s: Option<u64>,
    pub linux_slot_held: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_image_block: Option<ImageBlockView>,
}

impl MacserveViewSnapshot {
    pub fn is_ok(&self) -> bool {
        self.status == "ok" && self.ok && self.fresh
    }

    pub fn format_unknown_line(&self) -> String {
        match self.age_secs {
            Some(age) => format!("CI: unknown (last seen {} ago)", format_age_short(age)),
            None => "CI: unknown (last seen never)".to_string(),
        }
    }

    /// One-line summary for `keel queue` and `keel status` headers.
    pub fn format_queue_line(&self) -> String {
        if !self.is_ok() {
            return self.format_unknown_line();
        }
        let mut line = format!(
            "CI: {} running, {} waiting",
            self.running_count, self.queued_count
        );
        if self.queued_count > 0 {
            if let Some(wait_s) = self.oldest_wait_s {
                if wait_s >= 60 {
                    line.push_str(&format!(", oldest {} min", wait_s / 60));
                } else {
                    line.push_str(&format!(", oldest {wait_s}s"));
                }
            }
        }
        line
    }

    /// Human-readable relative description of the next (or active) image block.
    pub fn format_image_block(&self, now_epoch: i64) -> String {
        let Some(blk) = &self.next_image_block else {
            return "none".to_string();
        };
        if now_epoch >= blk.start_epoch && now_epoch < blk.end_epoch {
            let left = (blk.end_epoch - now_epoch).max(0);
            format!("now ({} left)", format_age_short(left))
        } else if blk.start_epoch > now_epoch {
            let until = blk.start_epoch - now_epoch;
            let dur = (blk.end_epoch - blk.start_epoch).max(0);
            format!("in {} ({})", format_age_short(until), format_age_short(dur))
        } else {
            "none".to_string()
        }
    }

    /// Human-readable exclusive window status (no requester names, ages/durations only).
    pub fn format_exclusive_window(&self, now_epoch: i64) -> String {
        if self.pause_reason.as_deref() != Some("exclusive window") {
            return "none".to_string();
        }
        if let Some(until) = self.exclusive_window_until_epoch {
            let left = until - now_epoch;
            if left > 0 {
                return format!("active ({} left)", format_age_short(left));
            }
        }
        "active".to_string()
    }
}

/// Strip owner prefix from `owner/repo` and drop control characters.
pub fn strip_repo_owner(raw: &str) -> String {
    let trimmed = raw.trim();
    let tail = trimmed.split_once('/').map_or(trimmed, |(_, repo)| repo);
    let clean: String = tail.chars().filter(|c| !c.is_control()).take(64).collect();
    if clean.is_empty() {
        "unknown".to_string()
    } else {
        clean
    }
}

pub(crate) fn sanitize_short(raw: &str, max_len: usize) -> String {
    raw.trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(max_len)
        .collect()
}

fn normalize_pause_class(paused: bool, raw: Option<&str>) -> Option<String> {
    if !paused {
        return None;
    }
    let class = match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("sitting") => "sitting",
        Some("exclusive window") => "exclusive window",
        _ => "other",
    };
    Some(class.to_string())
}

pub(crate) fn parse_rfc3339_epoch(s: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(s.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc).timestamp())
}

/// Compact age/duration string: `45s`, `8m`, `1h 12m`, `2d 3h`.
pub fn format_age_short(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m", s / 60)
    } else if s < 86_400 {
        let h = s / 3600;
        let m = (s % 3600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h {m}m")
        }
    } else {
        let d = s / 86_400;
        let h = (s % 86_400) / 3600;
        if h == 0 {
            format!("{d}d")
        } else {
            format!("{d}d {h}h")
        }
    }
}

fn unknown_snapshot(
    written_at: Option<String>,
    age_secs: Option<i64>,
    reason: Option<String>,
) -> MacserveViewSnapshot {
    MacserveViewSnapshot {
        schema: MACSERVE_VIEW_SCHEMA.to_string(),
        status: "unknown".to_string(),
        ok: false,
        fresh: false,
        written_at,
        age_secs,
        reason,
        paused: false,
        pause_reason: None,
        exclusive_window_until_epoch: None,
        running_count: 0,
        queued_count: 0,
        running: Vec::new(),
        queued: Vec::new(),
        oldest_wait_s: None,
        linux_slot_held: false,
        next_image_block: None,
    }
}

pub(crate) fn expand_tilde(path: &Path) -> PathBuf {
    if let Some(s) = path.to_str() {
        if let Some(rest) = s.strip_prefix("~/") {
            if let Some(home) = std::env::var_os("HOME") {
                return PathBuf::from(home).join(rest);
            }
        }
    }
    path.to_path_buf()
}

/// The text of a view file, or why it cannot be used.
pub(crate) fn read_bounded(path: &Path) -> Result<String, &'static str> {
    let file = File::open(path).map_err(|_| "view file missing")?;
    let mut buf = String::new();
    let read_bytes = file
        .take(MAX_VIEW_BYTES + 1)
        .read_to_string(&mut buf)
        .map_err(|_| "view file unreadable")?;
    if read_bytes as u64 > MAX_VIEW_BYTES {
        return Err("view file too large");
    }
    Ok(buf)
}

/// Load the macserve view if `macserve_view_path` is configured; returns `None` when unset.
pub fn load_for_config(cfg: &KeelConfig, now_epoch: i64) -> Option<MacserveViewSnapshot> {
    let path = cfg.macserve_view_path.as_deref()?;
    let resolved = expand_tilde(path);
    Some(read_view_file(&resolved, now_epoch))
}

/// Read and validate a `keel.macserve-view/1` file at `path`. Never returns an error;
/// any missing, unreadable, broken, `ok: false`, or stale (> 90 s) file yields `status: "unknown"`.
pub fn read_view_file(path: &Path, now_epoch: i64) -> MacserveViewSnapshot {
    let buf = match read_bounded(path) {
        Ok(buf) => buf,
        Err(reason) => return unknown_snapshot(None, None, Some(reason.into())),
    };
    let Ok(raw) = serde_json::from_str::<RawMacserveView>(&buf) else {
        return unknown_snapshot(None, None, Some("invalid view json".into()));
    };
    if raw.schema != MACSERVE_VIEW_SCHEMA {
        return unknown_snapshot(None, None, Some("unsupported view schema".into()));
    }
    let Some(written_epoch) = parse_rfc3339_epoch(&raw.written_at) else {
        return unknown_snapshot(None, None, Some("invalid written_at".into()));
    };

    let age = now_epoch.saturating_sub(written_epoch).max(0);
    let fresh = age <= MAX_FRESH_SECS;

    if !raw.ok {
        let reason = raw
            .reason
            .as_deref()
            .map(|r| sanitize_short(r, 80))
            .filter(|r| !r.is_empty())
            .or_else(|| Some("macserve error".into()));
        return unknown_snapshot(Some(raw.written_at), Some(age), reason);
    }

    if !fresh {
        return unknown_snapshot(Some(raw.written_at), Some(age), Some("stale view".into()));
    }

    let running: Vec<CiJobView> = raw
        .running
        .into_iter()
        .map(|j| {
            let ts = j
                .started_at
                .as_deref()
                .or(j.created_at.as_deref())
                .and_then(parse_rfc3339_epoch);
            let age_secs = ts.map(|t| now_epoch.saturating_sub(t).max(0));
            let kind = sanitize_short(&j.kind, 48);
            CiJobView {
                repo: strip_repo_owner(&j.repo),
                pr: j.pr,
                kind: if kind.is_empty() {
                    "job".to_string()
                } else {
                    kind
                },
                shard: j
                    .shard
                    .as_deref()
                    .map(|s| sanitize_short(s, 48))
                    .filter(|s| !s.is_empty()),
                age_secs,
            }
        })
        .collect();

    let mut computed_oldest: Option<u64> = None;
    let queued: Vec<CiJobView> = raw
        .queued
        .into_iter()
        .map(|j| {
            let ts = j
                .created_at
                .as_deref()
                .or(j.started_at.as_deref())
                .and_then(parse_rfc3339_epoch);
            let age_secs = ts.map(|t| now_epoch.saturating_sub(t).max(0));
            if let Some(a) = age_secs {
                let a_u = a as u64;
                computed_oldest = Some(computed_oldest.map_or(a_u, |prev| prev.max(a_u)));
            }
            let kind = sanitize_short(&j.kind, 48);
            CiJobView {
                repo: strip_repo_owner(&j.repo),
                pr: j.pr,
                kind: if kind.is_empty() {
                    "job".to_string()
                } else {
                    kind
                },
                shard: j
                    .shard
                    .as_deref()
                    .map(|s| sanitize_short(s, 48))
                    .filter(|s| !s.is_empty()),
                age_secs,
            }
        })
        .collect();

    let oldest_wait_s = if queued.is_empty() {
        None
    } else {
        raw.oldest_wait_s.or(computed_oldest)
    };

    let pause_reason = normalize_pause_class(raw.paused, raw.pause_reason.as_deref());
    let exclusive_window_until_epoch = if pause_reason.as_deref() == Some("exclusive window") {
        raw.exclusive_window_until
            .as_deref()
            .and_then(parse_rfc3339_epoch)
    } else {
        None
    };

    let next_image_block = raw.next_image_block.and_then(|b| {
        let start_epoch = parse_rfc3339_epoch(&b.start)?;
        let end_epoch = parse_rfc3339_epoch(&b.end)?;
        (end_epoch > start_epoch).then_some(ImageBlockView {
            start_epoch,
            end_epoch,
        })
    });

    MacserveViewSnapshot {
        schema: raw.schema,
        status: "ok".to_string(),
        ok: true,
        fresh: true,
        written_at: Some(raw.written_at),
        age_secs: Some(age),
        reason: None,
        paused: raw.paused,
        pause_reason,
        exclusive_window_until_epoch,
        running_count: running.len(),
        queued_count: queued.len(),
        running,
        queued,
        oldest_wait_s,
        linux_slot_held: raw.linux_slot_held,
        next_image_block,
    }
}
