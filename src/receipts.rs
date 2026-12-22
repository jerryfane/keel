//! Receipts for attached `keel run` leases.
//!
//! An attached run used to leave nothing behind once it exited. Its supervisor (the `keel run`
//! process) now writes one receipt per run and updates it at each step it performs itself:
//! requested, granted, running, closed. The full contract is in `docs/run-receipts.md`.
//!
//! A receipt only states what the supervisor did or saw. When a supervisor dies, its receipt
//! stays unfinished on disk forever: readers report the run as `unknown` and nothing, including
//! `keel daemon`, ever fills in an end for it. A receipt that cannot be written never stops a run.

use crate::config::{KeelConfig, Priority};
use crate::queue::{ensure_subdir, is_valid_lease_id};
use crate::scheduler::GpuMode;
use crate::telemetry::{atomic_write, proc_birth, proc_identity};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Instant;

pub const RECEIPTS_DIR: &str = "receipts";
pub const RECEIPT_SCHEMA: &str = "keel.attached-run-receipt/1";
/// Receipts older than this are deleted when the same account starts another attached run.
pub const RETENTION_MS: i64 = 30 * 86_400_000;
/// At most this many receipts are kept per account; the oldest go first.
pub const MAX_RECEIPTS: usize = 2_000;

const MAX_RECEIPT_BYTES: u64 = 64 * 1024;
const MAX_DETAIL_CHARS: usize = 500;
const MAX_TAGS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptState {
    Requested,
    Granted,
    Running,
    Closed,
}

/// Why a run ended, as decided by the supervisor at the moment it acted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    /// Never granted: no lease within `--timeout`.
    QueueTimeout,
    /// Never granted: the supervisor was signalled while waiting (`keel release`, Ctrl-C, …).
    InterruptedBeforeGrant,
    /// Never granted: the queue refused the run.
    QueueError,
    /// Granted, but the command could not be started.
    StartFailed,
    /// The command ended by itself.
    CommandExited,
    /// The supervisor was signalled while the command ran (`keel release`, Ctrl-C, …).
    Interrupted,
    /// The lease reached its expiry (`grant.max_secs`).
    LeaseExpired,
    /// Stopped for higher-priority work (`--interruptible`).
    Yielded,
    /// The machine's pause window closed.
    PauseWindowClosed,
    /// The operating system could not report on the command.
    WaitError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessRef {
    pub pid: u32,
    /// Start time reported by `ps`; empty when it could not be read.
    pub birth: String,
}

impl ProcessRef {
    pub fn of(pid: u32) -> Self {
        Self {
            pid,
            birth: proc_birth(pid),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub targets: Vec<String>,
    /// `targets` are candidates; the granted one is in `grant.targets`.
    pub auto_place: bool,
    pub gpu_mode: GpuMode,
    pub ram_gb: f64,
    pub priority: Priority,
    pub interruptible: bool,
    pub remote: bool,
    /// `--max`; 0 means no limit.
    pub max_secs: u64,
    /// `--timeout`, the limit on waiting in the queue; 0 means no limit.
    pub queue_timeout_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Grant {
    pub granted_at: String,
    pub targets: Vec<String>,
    pub gpu_mode: GpuMode,
    pub ram_gb: f64,
    /// The run limit actually granted (a pause window can shorten `--max`); 0 means no limit.
    pub max_secs: u64,
    /// When the command was running and the run limit began to count.
    pub started_at: Option<String>,
    /// `started_at + max_secs`; null before the start or when there is no limit.
    pub lease_expires_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct End {
    pub reason: EndReason,
    pub detail: Option<String>,
    /// What `keel run` exited with; null when it reported an error instead.
    pub keel_exit_code: Option<i32>,
    /// The command's own exit status, only when the supervisor collected it.
    pub command_exit_code: Option<i32>,
    pub command_signal: Option<i32>,
    /// When the supervisor saw the command end.
    pub command_ended_at: Option<String>,
    /// When the lease was given up; null without a grant or with `leftover_processes`.
    pub released_at: Option<String>,
    /// Processes of the command were still alive after the supervisor let go. They inherited the
    /// lease's locks, so the lease can still be held.
    pub leftover_processes: bool,
    /// Grant to release on the monotonic clock; null whenever `released_at` is.
    pub held_ms: Option<u64>,
    pub closed_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub schema: String,
    pub keel_version: String,
    pub lease_id: String,
    /// Unique per run, also when a caller reuses a `--lease-id`.
    pub run_id: String,
    pub uid: u32,
    pub owner: String,
    /// SHA-256 of `--job-key`.
    pub job_key_sha256: Option<String>,
    /// The caller's `--tag NAME=VALUE` labels, such as a campaign or trial. Keel gives them no
    /// meaning.
    pub tags: BTreeMap<String, String>,
    pub state: ReceiptState,
    pub requested_at: String,
    /// `requested_at + queue_timeout_secs`; null when the wait has no limit. Not a lease expiry.
    pub queue_deadline_at: Option<String>,
    pub request: Request,
    pub grant: Option<Grant>,
    pub supervisor: ProcessRef,
    pub command: Option<ProcessRef>,
    pub end: Option<End>,
}

fn stamp(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// `t + secs`, or `None` for "no limit" and for limits beyond the calendar.
fn after(t: DateTime<Utc>, secs: u64) -> Option<String> {
    let delta = TimeDelta::try_seconds(i64::try_from(secs).ok().filter(|s| *s > 0)?)?;
    t.checked_add_signed(delta).map(stamp)
}

/// `NAME=VALUE` pairs from `--tag`, each name once.
pub fn parse_tags(raw: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut tags = BTreeMap::new();
    for pair in raw {
        let (name, value) = pair
            .split_once('=')
            .ok_or_else(|| format!("--tag '{pair}' is not NAME=VALUE"))?;
        let name_ok = (1..=32).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
        if !name_ok {
            return Err(format!(
                "--tag name '{name}' must be 1–32 of a-z, 0-9, '_' and '-'"
            ));
        }
        if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
            return Err(format!(
                "--tag {name} needs a value of 1–256 bytes with no control characters"
            ));
        }
        if tags.insert(name.to_string(), value.to_string()).is_some() {
            return Err(format!("--tag {name} is given twice"));
        }
    }
    if tags.len() > MAX_TAGS {
        return Err(format!("at most {MAX_TAGS} --tag labels are allowed"));
    }
    Ok(tags)
}

pub(crate) struct NewReceipt {
    pub lease_id: String,
    pub owner: String,
    pub job_key_sha256: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub request: Request,
}

/// How a run ended, before the lease is given up.
pub(crate) struct Ending {
    pub reason: EndReason,
    pub detail: Option<String>,
    pub keel_exit_code: Option<i32>,
    pub command_exit_code: Option<i32>,
    pub command_signal: Option<i32>,
    ended_at: Option<DateTime<Utc>>,
}

impl Ending {
    /// The run ended without a command having run.
    pub fn without_command(reason: EndReason, keel_exit_code: Option<i32>, detail: &str) -> Self {
        Self {
            reason,
            detail: Some(detail.chars().take(MAX_DETAIL_CHARS).collect()),
            keel_exit_code,
            command_exit_code: None,
            command_signal: None,
            ended_at: None,
        }
    }

    /// The command just ended or was stopped.
    pub fn of_command(
        reason: EndReason,
        keel_exit_code: i32,
        status: Option<std::process::ExitStatus>,
    ) -> Self {
        use std::os::unix::process::ExitStatusExt;
        Self {
            reason,
            detail: None,
            keel_exit_code: Some(keel_exit_code),
            command_exit_code: status.and_then(|s| s.code()),
            command_signal: status.and_then(|s| s.signal()),
            ended_at: Some(Utc::now()),
        }
    }
}

/// The supervisor's handle on its own receipt.
pub(crate) struct ReceiptWriter {
    path: PathBuf,
    receipt: Receipt,
    granted: Option<Instant>,
}

impl ReceiptWriter {
    /// Start a receipt; `None` (with a warning) when it cannot be written.
    pub fn create(cfg: &KeelConfig, new: NewReceipt) -> Option<Self> {
        let lease_id = new.lease_id.clone();
        Self::try_create(cfg, new)
            .map_err(|e| eprintln!("[keel] {lease_id}: warning: no run receipt ({e})"))
            .ok()
    }

    fn try_create(cfg: &KeelConfig, new: NewReceipt) -> Result<Self, String> {
        let (root, group) = (cfg.effective_lock_dir(), cfg.lock_group.as_deref());
        let dir = ensure_subdir(root, group, RECEIPTS_DIR, 0o1775, true)?;
        let now = Utc::now();
        let uid = unsafe { libc::getuid() };
        prune(&dir, uid, now.timestamp_millis());
        prune_partial_writes(&dir, uid);
        let pid = std::process::id();
        let run_id = format!("{}-{pid}", now.timestamp_millis());
        let writer = Self {
            path: dir.join(format!("{}.{run_id}.json", new.lease_id)),
            receipt: Receipt {
                schema: RECEIPT_SCHEMA.into(),
                keel_version: env!("CARGO_PKG_VERSION").into(),
                lease_id: new.lease_id,
                run_id,
                uid,
                owner: new.owner,
                job_key_sha256: new.job_key_sha256,
                tags: new.tags,
                state: ReceiptState::Requested,
                requested_at: stamp(now),
                queue_deadline_at: after(now, new.request.queue_timeout_secs),
                request: new.request,
                grant: None,
                supervisor: ProcessRef::of(pid),
                command: None,
                end: None,
            },
            granted: None,
        };
        writer.write()?;
        Ok(writer)
    }

    fn write(&self) -> Result<(), String> {
        let mut raw = serde_json::to_vec_pretty(&self.receipt).map_err(|e| e.to_string())?;
        raw.push(b'\n');
        atomic_write(&self.path, &raw, 0o600)
    }

    fn save(&self) {
        if let Err(e) = self.write() {
            eprintln!(
                "[keel] {}: warning: run receipt not updated ({e})",
                self.receipt.lease_id
            );
        }
    }

    /// The lease was just acquired. Written before the command starts.
    pub fn granted(&mut self, targets: &[String], max_secs: u64) {
        self.granted = Some(Instant::now());
        self.receipt.grant = Some(Grant {
            granted_at: stamp(Utc::now()),
            targets: targets.to_vec(),
            gpu_mode: self.receipt.request.gpu_mode,
            ram_gb: self.receipt.request.ram_gb,
            max_secs,
            started_at: None,
            lease_expires_at: None,
        });
        self.receipt.state = ReceiptState::Granted;
        self.save();
    }

    /// The command runs since `at`, from when its run limit counts.
    pub fn running(&mut self, command_pid: u32, at: DateTime<Utc>) {
        if let Some(grant) = &mut self.receipt.grant {
            grant.started_at = Some(stamp(at));
            grant.lease_expires_at = after(at, grant.max_secs);
        }
        self.receipt.command = Some(ProcessRef::of(command_pid));
        self.receipt.state = ReceiptState::Running;
        self.save();
    }

    /// Close the receipt. Call it only after the lease's locks were dropped.
    pub fn close(mut self, ending: Ending, leftover_processes: bool) {
        let now = Utc::now();
        let held = self.granted.filter(|_| !leftover_processes);
        self.receipt.end = Some(End {
            reason: ending.reason,
            detail: ending.detail,
            keel_exit_code: ending.keel_exit_code,
            command_exit_code: ending.command_exit_code,
            command_signal: ending.command_signal,
            command_ended_at: ending.ended_at.map(stamp),
            released_at: held.map(|_| stamp(now)),
            leftover_processes,
            held_ms: held.map(|t| t.elapsed().as_millis() as u64),
            closed_at: stamp(now),
        });
        self.receipt.state = ReceiptState::Closed;
        self.save();
    }
}

/// `<lease_id>.<epoch_ms>-<pid>.json` → lease ID and creation time.
fn parse_name(name: &str) -> Option<(&str, i64)> {
    let (lease_id, run_id) = name.strip_suffix(".json")?.split_once('.')?;
    let (ms, pid) = run_id.split_once('-')?;
    pid.parse::<u32>().ok()?;
    is_valid_lease_id(lease_id).then_some((lease_id, ms.parse().ok()?))
}

/// This account's receipt files, newest first.
fn list(dir: &Path, uid: u32) -> Result<Vec<(i64, PathBuf)>, String> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("read {}: {e}", dir.display())),
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read {}: {e}", dir.display()))?;
        let name = entry.file_name();
        let Some((_, ms)) = name.to_str().and_then(parse_name) else {
            continue;
        };
        match entry.metadata() {
            Ok(meta) if meta.uid() == uid => files.push((ms, entry.path())),
            Ok(_) => {}
            // Pruned by another run since the directory was listed.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("stat {}: {e}", entry.path().display())),
        }
    }
    files.sort_unstable_by(|a, b| Reverse(a).cmp(&Reverse(b)));
    Ok(files)
}

fn read(path: &Path, uid: u32) -> Result<Receipt, String> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| e.to_string())?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() || meta.uid() != uid || meta.len() > MAX_RECEIPT_BYTES {
        return Err("not a receipt file of this account".into());
    }
    let mut raw = String::new();
    file.read_to_string(&mut raw).map_err(|e| e.to_string())?;
    let receipt: Receipt = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    if receipt.schema != RECEIPT_SCHEMA {
        return Err(format!("unsupported schema '{}'", receipt.schema));
    }
    let name = format!("{}.{}.json", receipt.lease_id, receipt.run_id);
    if path.file_name().and_then(|n| n.to_str()) != Some(&name) {
        return Err("receipt does not match its file name".into());
    }
    Ok(receipt)
}

/// Remove what a run killed in the middle of a write left behind.
fn prune_partial_writes(dir: &Path, uid: u32) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let partial = name
            .to_str()
            .and_then(|n| n.strip_prefix('.')?.split_once(".tmp."))
            .is_some_and(|(target, _)| parse_name(target).is_some());
        let old = |meta: fs::Metadata| {
            let age = meta.modified().ok().and_then(|t| t.elapsed().ok());
            meta.uid() == uid && age.is_some_and(|age| age.as_secs() > 86_400)
        };
        if partial && entry.metadata().is_ok_and(old) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Delete this account's receipts past the age or count limit, never one of a live run.
fn prune(dir: &Path, uid: u32, now_ms: i64) {
    let Ok(files) = list(dir, uid) else { return };
    for (i, (ms, path)) in files.iter().enumerate() {
        // The receipt about to be written needs a place too.
        if now_ms.saturating_sub(*ms) <= RETENTION_MS && i + 1 < MAX_RECEIPTS {
            continue;
        }
        let live = read(path, uid).is_ok_and(|r| {
            r.state != ReceiptState::Closed && probe(&r.supervisor) != Liveness::Gone
        });
        if !live {
            let _ = fs::remove_file(path);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Liveness {
    Alive,
    Gone,
    Unverifiable,
}

/// Compares PID and start time, so a reused PID counts as gone. A failed probe is no evidence.
fn probe(process: &ProcessRef) -> Liveness {
    let exists = || {
        (unsafe { libc::kill(process.pid as i32, 0) }) == 0
            || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    };
    if process.pid <= 1 {
        return Liveness::Unverifiable;
    }
    if !exists() {
        return Liveness::Gone;
    }
    match proc_identity(process.pid) {
        Some((_, comm, _)) if comm.contains("<defunct>") => Liveness::Gone,
        Some(_) if process.birth.is_empty() => Liveness::Unverifiable,
        Some((_, _, birth)) if birth == process.birth => Liveness::Alive,
        Some(_) => Liveness::Gone,
        None if exists() => Liveness::Unverifiable,
        None => Liveness::Gone,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Requested,
    Granted,
    Running,
    Closed,
    /// Unfinished, and its supervisor is gone or cannot be verified. How or when the run ended,
    /// and whether the lease was released, is not known.
    Unknown,
}

/// What the reader saw while reading; never part of the stored receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Observed {
    pub at: String,
    pub supervisor: Liveness,
    pub command: Option<Liveness>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReceiptView {
    pub status: RunStatus,
    /// Only for unfinished receipts.
    pub observed: Option<Observed>,
    pub receipt: Receipt,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReceiptReport {
    pub receipts: Vec<ReceiptView>,
    /// Matching files that could not be read as receipts, with the reason.
    pub unreadable: Vec<String>,
}

fn view(path: &Path, uid: u32) -> Result<ReceiptView, String> {
    let mut receipt = read(path, uid)?;
    let mut observed = None;
    if receipt.state != ReceiptState::Closed {
        let supervisor = probe(&receipt.supervisor);
        // A supervisor that closed its receipt and exited between the read and the probe did not
        // vanish: read again before calling the run unknown.
        if supervisor != Liveness::Alive {
            receipt = read(path, uid)?;
        }
        if receipt.state != ReceiptState::Closed {
            observed = Some(Observed {
                at: stamp(Utc::now()),
                supervisor,
                command: receipt.command.as_ref().map(probe),
            });
        }
    }
    let status = match (receipt.state, &observed) {
        (ReceiptState::Closed, _) => RunStatus::Closed,
        (_, Some(o)) if o.supervisor != Liveness::Alive => RunStatus::Unknown,
        (ReceiptState::Requested, _) => RunStatus::Requested,
        (ReceiptState::Granted, _) => RunStatus::Granted,
        (ReceiptState::Running, _) => RunStatus::Running,
    };
    Ok(ReceiptView {
        status,
        observed,
        receipt,
    })
}

/// Read-only: this account's receipts, newest first, optionally of one lease or one job key, or
/// with all of the given tags.
pub fn find(
    cfg: &KeelConfig,
    lease_id: Option<&str>,
    job_key: Option<&str>,
    tags: &BTreeMap<String, String>,
    limit: usize,
) -> Result<ReceiptReport, String> {
    if let Some(id) = lease_id.filter(|id| !is_valid_lease_id(id)) {
        return Err(format!("invalid lease ID '{id}'"));
    }
    let key = job_key.map(crate::job_key::hash).transpose()?;
    let uid = unsafe { libc::getuid() };
    let dir = cfg.effective_lock_dir().join(RECEIPTS_DIR);
    let mut report = ReceiptReport {
        receipts: Vec::new(),
        unreadable: Vec::new(),
    };
    for (_, path) in list(&dir, uid)? {
        if report.receipts.len() >= limit {
            break;
        }
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if lease_id.is_some_and(|id| parse_name(name).is_none_or(|(have, _)| have != id)) {
            continue;
        }
        // Neither the key nor the tags of a receipt ever change.
        let wanted = |r: &Receipt| {
            (key.is_none() || r.job_key_sha256 == key)
                && tags.iter().all(|(k, v)| r.tags.get(k) == Some(v))
        };
        match read(&path, uid).and_then(|r| wanted(&r).then(|| view(&path, uid)).transpose()) {
            Ok(None) => {}
            Ok(Some(v)) => report.receipts.push(v),
            Err(_) if !path.exists() => {} // Pruned meanwhile.
            Err(e) => report.unreadable.push(format!("{name}: {e}")),
        }
    }
    Ok(report)
}

#[cfg(test)]
#[path = "receipts_tests.rs"]
mod tests;
