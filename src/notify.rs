//! Lease notifications: rendering, delivery, an append-only audit log, and a durable
//! redelivery outbox so a notice that could not be handed to its owner is retried by
//! `keel daemon` instead of being lost.

use crate::config::{sanitize_notify_token, KeelConfig};
use crate::queue::{is_valid_lease_id, run_cmd_with_timeout_env};
use crate::scheduler::{GpuMode, NotifyEvent};
use crate::telemetry::{atomic_write, resolve_lock_gid, safe_group_perms};
use chrono::{TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Test and library hook `(target, subject, body)` used instead of `notify_command`.
pub type NotifyHook<'a> = &'a dyn Fn(&str, &str, &str) -> Result<(), String>;

/// Set to any value other than empty or `0` to log notices without running `notify_command`.
pub const DRY_RUN_ENV: &str = "KEEL_NOTIFY_DRY_RUN";
pub const MAX_NOTIFY_ATTEMPTS: u32 = 3;

const NOTIFY_CMD_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_PAUSE: Duration = Duration::from_millis(150);
const OUTBOX_MAX_AGE_SECS: i64 = 24 * 3600;
const OUTBOX_BASE_BACKOFF_SECS: i64 = 30;
const OUTBOX_MAX_BACKOFF_SECS: i64 = 900;
const OUTBOX_MAX_SENDS_PER_FLUSH: usize = 8;
const DEAD_LETTER_RETENTION_SECS: i64 = 7 * 86_400;
const AUDIT_LOG_MAX_BYTES: u64 = 5_000_000;
const MAX_ERROR_CHARS: usize = 300;
const MAX_DETAIL_CHARS: usize = 96;

/// Who a notice is about and where it goes.
#[derive(Debug, Clone, Copy)]
pub struct NoticeContext<'a> {
    pub lease_id: &'a str,
    pub targets: &'a [String],
    pub owner: &'a str,
    pub gpu_mode: GpuMode,
    pub ram_gb: f64,
    pub notify_target: &'a str,
}

/// A fully rendered notice: everything `notify_command` needs, safe to persist and resend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderedNotice {
    pub lease_id: String,
    pub event: String,
    pub target: String,
    pub subject: String,
    pub body: String,
    pub targets: String,
    pub gpu_mode: String,
    pub ram_gb: String,
    pub owner: String,
    pub exit_code: String,
}

/// What happened to one notice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    Delivered {
        attempts: u32,
    },
    /// `KEEL_NOTIFY_DRY_RUN` was set: logged, nothing sent.
    DryRun,
    /// Could not be delivered now; saved in the outbox for `keel daemon` to retry.
    Deferred {
        error: String,
    },
    /// Could not be delivered and will not be retried.
    Failed {
        error: String,
    },
}

impl Delivery {
    pub fn is_delivered(&self) -> bool {
        matches!(self, Delivery::Delivered { .. })
    }

    pub fn describe(&self) -> String {
        match self {
            Delivery::Delivered { attempts } => format!("delivered (attempt {attempts})"),
            Delivery::DryRun => "dry-run (not sent)".into(),
            Delivery::Deferred { error } => {
                format!("NOT delivered, saved for retry by keel daemon ({error})")
            }
            Delivery::Failed { error } => format!("NOT delivered ({error})"),
        }
    }
}

/// Reduce free text to a single safe token for a notice (blocks prompt and flag injection).
fn sanitize_detail(raw: &str, private_patterns: &[String]) -> String {
    let low = raw.to_ascii_lowercase();
    for pat in private_patterns {
        let p = pat.trim().to_ascii_lowercase();
        if !p.is_empty() && low.contains(&p) {
            return format!("{p}-private");
        }
    }
    let mut out = String::with_capacity(raw.len().min(MAX_DETAIL_CHARS));
    for c in raw.chars() {
        let mapped = if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '/') {
            c
        } else if c.is_whitespace() || matches!(c, '-' | ':' | ',' | '(' | ')') {
            '-'
        } else {
            continue;
        };
        if mapped == '-' && (out.is_empty() || out.ends_with('-')) {
            continue;
        }
        out.push(mapped);
        if out.len() >= MAX_DETAIL_CHARS {
            break;
        }
    }
    let trimmed = out.trim_end_matches('-');
    if trimmed.is_empty() {
        "unspecified".into()
    } else {
        trimmed.to_string()
    }
}

fn clean_error(raw: &str) -> String {
    let mut out = String::new();
    for word in raw.split(|c: char| c.is_whitespace() || c.is_control()) {
        if word.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
        if out.chars().count() >= MAX_ERROR_CHARS {
            break;
        }
    }
    out.chars().take(MAX_ERROR_CHARS).collect()
}

/// Validate the destination and render subject and body for `event`.
pub fn render_notice(
    cfg: &KeelConfig,
    ctx: &NoticeContext<'_>,
    event: &NotifyEvent,
) -> Result<RenderedNotice, String> {
    if !is_valid_lease_id(ctx.lease_id) || !cfg.is_allowed_notify_target(ctx.notify_target) {
        return Err("refused invalid notify payload".into());
    }
    if ctx.targets.is_empty() || !ctx.targets.iter().all(|t| cfg.is_known_target(t)) {
        return Err("refused notify with unknown targets".into());
    }
    let id = ctx.lease_id;
    let targets = ctx.targets.join(",");
    let ram = format!("{:.1}", ctx.ram_gb);
    let gpu = ctx.gpu_mode.as_str();
    let owner = sanitize_notify_token(ctx.owner, &cfg.private_caller_patterns);
    let detail = |d: &str| sanitize_detail(d, &cfg.private_caller_patterns);
    let (subject, body) = match event {
        NotifyEvent::Started => (
            format!("Keel lease started: {id}"),
            format!("Lease {id} started on [{targets}] ({gpu}, {ram} GB, owner={owner})."),
        ),
        NotifyEvent::Completed { exit_code } => (
            format!("Keel lease finished: {id} (exit {exit_code})"),
            format!(
                "Lease {id} finished on [{targets}] with exit code {exit_code} ({gpu}, {ram} GB, owner={owner})."
            ),
        ),
        NotifyEvent::Failed { detail: d } => (
            format!("Keel lease failed: {id}"),
            format!(
                "Lease {id} failed on [{targets}] (owner={owner}, reason={}).",
                detail(d)
            ),
        ),
        NotifyEvent::Cancelled { detail: d } => (
            format!("Keel lease cancelled: {id}"),
            format!(
                "Lease {id} was cancelled on [{targets}] (owner={owner}, reason={}).",
                detail(d)
            ),
        ),
        NotifyEvent::Expired { detail: d } => (
            format!("Keel lease expired: {id}"),
            format!(
                "Lease {id} expired in the queue on [{targets}] and did not run (owner={owner}, reason={}).",
                detail(d)
            ),
        ),
        NotifyEvent::Requeued { attempt } => (
            format!("Keel lease requeued: {id} (attempt {attempt})"),
            format!(
                "Lease {id} lost its waiter and was put back in the queue on [{targets}] (attempt {attempt}, owner={owner}). It keeps its place in line."
            ),
        ),
    };
    Ok(RenderedNotice {
        lease_id: id.to_string(),
        event: event.as_str().to_string(),
        target: ctx.notify_target.to_string(),
        subject,
        body,
        targets,
        gpu_mode: gpu.to_string(),
        ram_gb: ram,
        owner,
        exit_code: match event {
            NotifyEvent::Completed { exit_code } => exit_code.to_string(),
            _ => String::new(),
        },
    })
}

fn run_notify_command(cfg: &KeelConfig, n: &RenderedNotice, body: &str) -> Result<(), String> {
    let rendered: Vec<String> = cfg
        .notify_command
        .iter()
        .map(|arg| {
            arg.replace("{target}", &n.target)
                .replace("{subject}", &n.subject)
                .replace("{body}", body)
                .replace("{lease_id}", &n.lease_id)
                .replace("{event}", &n.event)
                .replace("{targets}", &n.targets)
                .replace("{gpu_mode}", &n.gpu_mode)
                .replace("{ram_gb}", &n.ram_gb)
                .replace("{owner}", &n.owner)
                .replace("{exit_code}", &n.exit_code)
        })
        .collect();
    let Some((program, args)) = rendered.split_first() else {
        return Err("notify_command is not configured in keel.toml".into());
    };
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = run_cmd_with_timeout_env(
        program,
        &arg_refs,
        NOTIFY_CMD_TIMEOUT,
        &cfg.notify_clear_env,
    )?;
    if out.status.success() {
        return Ok(());
    }
    let code = out
        .status
        .code()
        .map_or_else(|| "signal".to_string(), |c| c.to_string());
    Err(format!(
        "notify_command exited {code}: {}",
        clean_error(&String::from_utf8_lossy(&out.stderr))
    ))
}

fn send_once(
    cfg: &KeelConfig,
    n: &RenderedNotice,
    body: &str,
    hook: Option<NotifyHook<'_>>,
) -> Result<(), String> {
    match hook {
        Some(h) => h(&n.target, &n.subject, body),
        None => run_notify_command(cfg, n, body),
    }
    .map_err(|e| clean_error(&e))
}

pub fn dry_run_enabled() -> bool {
    std::env::var(DRY_RUN_ENV).is_ok_and(|v| !v.is_empty() && v != "0")
}

fn audit_log_path(cfg: &KeelConfig) -> PathBuf {
    cfg.state_dir.join("notify.log")
}

/// Append one JSON line to `<state_dir>/notify.log`. Never records notice bodies.
fn audit(cfg: &KeelConfig, n: &RenderedNotice, outcome: &str, attempts: u32, error: Option<&str>) {
    let path = audit_log_path(cfg);
    if fs::metadata(&path).is_ok_and(|m| m.len() > AUDIT_LOG_MAX_BYTES) {
        let _ = fs::rename(&path, path.with_extension("log.1"));
    }
    let line = serde_json::json!({
        "ts": Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "lease_id": n.lease_id,
        "event": n.event,
        "target": n.target,
        "outcome": outcome,
        "attempts": attempts,
        "error": error,
    });
    let shared = cfg.lock_group.is_some();
    let mode = if shared { 0o660 } else { 0o600 };
    let _ = fs::create_dir_all(&cfg.state_dir);
    let existed = path.exists();
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(mode)
        .open(&path)
    {
        if !existed && shared {
            safe_group_perms(&path, mode, resolve_lock_gid(cfg.lock_group.as_deref()));
        }
        // One write per line: appends from the daemon and from waiters must not interleave.
        let _ = f.write_all(format!("{line}\n").as_bytes());
    }
}

/// Render and deliver one notice, record the outcome, and save it for retry if delivery failed.
pub fn notify(
    cfg: &KeelConfig,
    ctx: &NoticeContext<'_>,
    event: &NotifyEvent,
    hook: Option<NotifyHook<'_>>,
) -> Delivery {
    let notice = match render_notice(cfg, ctx, event) {
        Ok(n) => n,
        Err(error) => {
            let stub = RenderedNotice {
                lease_id: sanitize_notify_token(ctx.lease_id, &[]),
                event: event.as_str().to_string(),
                target: sanitize_notify_token(ctx.notify_target, &[]),
                subject: String::new(),
                body: String::new(),
                targets: String::new(),
                gpu_mode: String::new(),
                ram_gb: String::new(),
                owner: String::new(),
                exit_code: String::new(),
            };
            audit(cfg, &stub, "refused", 0, Some(&error));
            return Delivery::Failed { error };
        }
    };
    if hook.is_none() {
        if dry_run_enabled() {
            audit(cfg, &notice, "dry-run", 0, None);
            return Delivery::DryRun;
        }
        if cfg.notify_command.is_empty() {
            let error = "notify_command is not configured in keel.toml".to_string();
            audit(cfg, &notice, "failed", 0, Some(&error));
            return Delivery::Failed { error };
        }
    }
    let mut last_err = String::new();
    for attempt in 1..=MAX_NOTIFY_ATTEMPTS {
        match send_once(cfg, &notice, &notice.body, hook) {
            Ok(()) => {
                audit(cfg, &notice, "delivered", attempt, None);
                return Delivery::Delivered { attempts: attempt };
            }
            Err(e) => {
                last_err = e;
                if attempt < MAX_NOTIFY_ATTEMPTS {
                    std::thread::sleep(RETRY_PAUSE);
                }
            }
        }
    }
    // A hook lives only in this process, so only `notify_command` notices can be retried later.
    if hook.is_none() {
        match save_to_outbox(cfg, &notice, &last_err) {
            Ok(()) => {
                audit(
                    cfg,
                    &notice,
                    "deferred",
                    MAX_NOTIFY_ATTEMPTS,
                    Some(&last_err),
                );
                return Delivery::Deferred { error: last_err };
            }
            Err(e) => last_err = format!("{last_err}; outbox unavailable: {e}"),
        }
    }
    audit(cfg, &notice, "failed", MAX_NOTIFY_ATTEMPTS, Some(&last_err));
    Delivery::Failed { error: last_err }
}

// ---------------------------------------------------------------------------
// Durable Redelivery Outbox
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OutboxEntry {
    notice: RenderedNotice,
    created_at: i64,
    attempts: u32,
    next_attempt_at: i64,
    last_error: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OutboxReport {
    /// Lease IDs whose saved notice was delivered on this pass.
    pub delivered: Vec<String>,
    /// Lease IDs whose saved notice was given up on (kept as a `.dead` file and logged).
    pub abandoned: Vec<String>,
    /// Notices still waiting for a later retry.
    pub pending: usize,
}

pub fn outbox_dir(cfg: &KeelConfig) -> PathBuf {
    cfg.state_dir.join("notify-outbox")
}

fn backoff_secs(attempts: u32) -> i64 {
    OUTBOX_BASE_BACKOFF_SECS
        .saturating_mul(1i64 << attempts.min(10))
        .min(OUTBOX_MAX_BACKOFF_SECS)
}

fn save_to_outbox(cfg: &KeelConfig, notice: &RenderedNotice, error: &str) -> Result<(), String> {
    let dir = outbox_dir(cfg);
    fs::create_dir_all(&dir).map_err(|e| format!("mkdir {}: {e}", dir.display()))?;
    let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    let now = Utc::now();
    let entry = OutboxEntry {
        notice: notice.clone(),
        created_at: now.timestamp(),
        attempts: 0,
        next_attempt_at: now.timestamp() + backoff_secs(0),
        last_error: error.to_string(),
    };
    // Time-ordered names: a later flush resends a job's notices in the order they happened.
    let name = format!(
        "{:020}-{}-{}.json",
        now.timestamp_nanos_opt().unwrap_or_default().max(0),
        notice.lease_id,
        notice.event
    );
    let body = serde_json::to_string(&entry).map_err(|e| format!("outbox json: {e}"))?;
    atomic_write(&dir.join(name), body.as_bytes(), 0o600)
}

fn owned_regular_file(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|m| m.file_type().is_file() && m.uid() == unsafe { libc::getuid() })
}

fn abandon(cfg: &KeelConfig, path: &Path, entry: &OutboxEntry, reason: &str) {
    eprintln!(
        "[keel daemon] {}: giving up on undelivered '{}' notice to {} ({reason})",
        entry.notice.lease_id, entry.notice.event, entry.notice.target
    );
    audit(
        cfg,
        &entry.notice,
        "abandoned",
        entry.attempts,
        Some(reason),
    );
    let _ = fs::rename(path, path.with_extension("dead"));
}

/// Retry saved notices that are due. Called by `keel daemon` under its single-instance lock.
pub fn flush_outbox(cfg: &KeelConfig, now: i64, hook: Option<NotifyHook<'_>>) -> OutboxReport {
    let mut report = OutboxReport::default();
    let Ok(entries) = fs::read_dir(outbox_dir(cfg)) else {
        return report;
    };
    let mut due: Vec<(PathBuf, OutboxEntry)> = Vec::new();
    for dirent in entries.flatten() {
        let path = dirent.path();
        if !owned_regular_file(&path) {
            continue;
        }
        match path.extension().and_then(|e| e.to_str()) {
            Some("dead") => {
                let expired = fs::metadata(&path)
                    .is_ok_and(|m| now.saturating_sub(m.mtime()) > DEAD_LETTER_RETENTION_SECS);
                if expired {
                    let _ = fs::remove_file(&path);
                }
            }
            Some("json") => {
                let parsed = fs::read_to_string(&path)
                    .ok()
                    .and_then(|raw| serde_json::from_str::<OutboxEntry>(&raw).ok());
                match parsed {
                    Some(entry) => due.push((path, entry)),
                    None => {
                        let _ = fs::rename(&path, path.with_extension("dead"));
                    }
                }
            }
            _ => {}
        }
    }
    due.sort_by(|(a, _), (b, _)| a.file_name().cmp(&b.file_name()));
    if hook.is_none() && dry_run_enabled() {
        report.pending = due.len();
        return report;
    }
    let mut sends = 0usize;
    // A later event for the same lease must not overtake an earlier notice that is still
    // deferred (or that failed again on this pass).
    let mut blocked_leases = HashSet::new();
    for (path, mut entry) in due {
        let n = &entry.notice;
        if !is_valid_lease_id(&n.lease_id) || !cfg.is_allowed_notify_target(&n.target) {
            abandon(cfg, &path, &entry, "target no longer allowlisted");
            report.abandoned.push(entry.notice.lease_id);
            continue;
        }
        if now.saturating_sub(entry.created_at) > OUTBOX_MAX_AGE_SECS {
            let reason = format!("undeliverable for 24h: {}", entry.last_error);
            abandon(cfg, &path, &entry, &reason);
            report.abandoned.push(entry.notice.lease_id);
            continue;
        }
        if blocked_leases.contains(&n.lease_id)
            || now < entry.next_attempt_at
            || sends >= OUTBOX_MAX_SENDS_PER_FLUSH
        {
            blocked_leases.insert(n.lease_id.clone());
            report.pending += 1;
            continue;
        }
        sends += 1;
        let when = Utc
            .timestamp_opt(entry.created_at, 0)
            .single()
            .map(|t| t.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_default();
        let body = format!("{} (Delayed notice; the event happened at {when}.)", n.body);
        match send_once(cfg, n, &body, hook) {
            Ok(()) => {
                entry.attempts += 1;
                audit(cfg, n, "redelivered", entry.attempts, None);
                eprintln!(
                    "[keel daemon] {}: delivered delayed '{}' notice to {}",
                    n.lease_id, n.event, n.target
                );
                let _ = fs::remove_file(&path);
                report.delivered.push(entry.notice.lease_id);
            }
            Err(e) => {
                entry.attempts += 1;
                entry.next_attempt_at = now + backoff_secs(entry.attempts);
                entry.last_error = e;
                if let Ok(body) = serde_json::to_string(&entry) {
                    let _ = atomic_write(&path, body.as_bytes(), 0o600);
                }
                report.pending += 1;
                blocked_leases.insert(n.lease_id.clone());
            }
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detail_is_reduced_to_one_safe_token() {
        assert_eq!(
            sanitize_detail("queue wait exceeded --timeout (30m)", &[]),
            "queue-wait-exceeded-timeout-30m"
        );
        assert_eq!(
            sanitize_detail("x; rm -rf / && echo `id` $(whoami) \"q\"", &[]),
            "x-rm-rf-/-echo-id-whoami-q"
        );
        assert_eq!(sanitize_detail("  \n\t ", &[]), "unspecified");
        assert!(sanitize_detail(&"a".repeat(500), &[]).len() <= MAX_DETAIL_CHARS);
    }

    #[test]
    fn errors_are_single_line_and_bounded() {
        let cleaned = clean_error("line one\nline two\r\n\tindented\u{7}bell");
        assert_eq!(cleaned, "line one line two indented bell");
        assert!(clean_error(&"word ".repeat(400)).chars().count() <= MAX_ERROR_CHARS);
    }

    #[test]
    fn backoff_grows_then_caps() {
        assert_eq!(backoff_secs(0), 30);
        assert_eq!(backoff_secs(1), 60);
        assert_eq!(backoff_secs(3), 240);
        assert_eq!(backoff_secs(5), OUTBOX_MAX_BACKOFF_SECS);
        assert_eq!(backoff_secs(u32::MAX), OUTBOX_MAX_BACKOFF_SECS);
    }
}
