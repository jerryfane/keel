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
use crate::cpu::CpuRequest;
use crate::lease_holders::LeaseHolders;
use crate::macserve_view::parse_rfc3339_epoch;
use crate::memory::locked_file;
use crate::queue::{ensure_subdir, is_valid_lease_id};
use crate::scheduler::{DeferReason, GpuMode};
use crate::telemetry::{
    atomic_write_fast, atomic_write_target, atomic_write_unflushed, proc_birth, proc_identity_for,
};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

pub const RECEIPTS_DIR: &str = "receipts";
pub const RECEIPT_SCHEMA: &str = "keel.attached-run-receipt/1";
/// Receipts older than this are deleted when the same account starts another attached run.
pub const RETENTION_MS: i64 = 62 * 86_400_000;
/// At most this many receipts are kept per account; the oldest go first.
pub const MAX_RECEIPTS: usize = 10_000;

const MAX_RECEIPT_BYTES: u64 = 64 * 1024;
const MAX_DETAIL_CHARS: usize = 500;
const MAX_TAGS: usize = 16;
/// How long a closing run waits for just-killed processes to vanish.
const LEFTOVER_WAIT: Duration = Duration::from_millis(100);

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

/// What kept a run from its lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitCause {
    /// Another run had the GPU, or was ahead in the queue.
    AnotherRun,
    /// Work on the GPU that Keel does not know.
    OutsideWork,
    /// Not enough free memory, or memory not measured.
    Memory,
    /// Not enough free CPU cores, or CPU load too high.
    Cpu,
    PauseWindow,
    /// The GPU was too warm.
    Heat,
    /// The machine could not be reached or is fenced.
    Machine,
}

impl WaitCause {
    pub const ALL: [Self; 7] = [
        Self::AnotherRun,
        Self::OutsideWork,
        Self::Memory,
        Self::Cpu,
        Self::PauseWindow,
        Self::Heat,
        Self::Machine,
    ];

    /// Causes known to older `keel.attached-run-receipt/1` readers (before `cpu` was added).
    fn is_legacy(self) -> bool {
        !matches!(self, Self::Cpu)
    }
}

impl From<&DeferReason> for WaitCause {
    fn from(reason: &DeferReason) -> Self {
        match reason {
            DeferReason::FencedRemoteScope { .. } | DeferReason::NodeUnreachable { .. } => {
                Self::Machine
            }
            DeferReason::ExternalManualBusy { .. } => Self::OutsideWork,
            DeferReason::PauseWindowClosed { .. } => Self::PauseWindow,
            DeferReason::GpuBusy { .. } | DeferReason::QueuedBehind { .. } => Self::AnotherRun,
            DeferReason::RamBudgetExceeded { .. } | DeferReason::TelemetryUnavailable { .. } => {
                Self::Memory
            }
            DeferReason::ThermalHold { .. } => Self::Heat,
        }
    }
}

fn deserialize_opt_wait_cause<'de, D>(deserializer: D) -> Result<Option<WaitCause>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::value::{Error as ValueError, StringDeserializer};
    let raw: Option<String> = Option::deserialize(deserializer)?;
    Ok(raw.and_then(|s| WaitCause::deserialize(StringDeserializer::<ValueError>::new(s)).ok()))
}

/// How long a waiting run was held by each cause.
#[derive(Default)]
pub(crate) struct WaitLog {
    now: Option<(WaitCause, Instant)>,
    held: Vec<(WaitCause, Duration)>,
}

impl WaitLog {
    pub fn held_by(&mut self, cause: Option<WaitCause>) {
        let at = Instant::now();
        self.settle(at);
        self.now = cause.map(|cause| (cause, at));
    }

    fn settle(&mut self, at: Instant) {
        let Some((cause, since)) = self.now.take() else {
            return;
        };
        let time = at.duration_since(since);
        match self.held.iter_mut().find(|(c, _)| *c == cause) {
            Some((_, total)) => *total += time,
            None => self.held.push((cause, time)),
        }
    }

    /// The cause that held the run longest.
    pub fn longest(&mut self) -> Option<WaitCause> {
        self.settle(Instant::now());
        self.held.iter().max_by_key(|(_, t)| *t).map(|(c, _)| *c)
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuRequest>,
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
    /// Read right after the lease was acquired, before the command starts.
    pub granted_at: String,
    pub targets: Vec<String>,
    pub gpu_mode: GpuMode,
    pub ram_gb: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<u32>,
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
    /// When the supervisor dropped its own locks; null without a grant.
    pub locks_dropped_at: Option<String>,
    /// When nothing held the lease any more: `locks_dropped_at` if no process of the command had
    /// left then, otherwise when the last one was seen gone. Null without a grant or with
    /// `leftover_processes`.
    pub released_at: Option<String>,
    /// Processes of the command were still alive after the supervisor let go. They inherited the
    /// lease's locks, so the lease can still be held.
    pub leftover_processes: Option<bool>,
    /// The end of the `--remote` command could not be verified; Keel fenced its target.
    pub remote_unverified: bool,
    /// Grant to release on the monotonic clock; null whenever `released_at` is.
    pub held_ms: Option<u64>,
    pub closed_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "ReceiptWire", into = "ReceiptWire")]
pub struct Receipt {
    pub schema: String,
    pub keel_version: String,
    pub lease_id: String,
    /// Unique per run, also when a caller reuses a `--lease-id`.
    pub run_id: String,
    pub uid: u32,
    /// The system's boot session; null when it could not be read.
    pub boot_id: Option<String>,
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
    /// What the run waited for longest; absent when it did not wait, when the reason was not
    /// known, and in receipts of older versions.
    pub waited_for: Option<WaitCause>,
    pub grant: Option<Grant>,
    pub supervisor: ProcessRef,
    pub command: Option<ProcessRef>,
    pub end: Option<End>,
}

/// Wire representation of `Receipt`: legacy wait causes go in `waited_for`, while newer causes
/// such as `cpu` go in `wait_cause` so older binaries ignore the unknown field instead of
/// rejecting the receipt.
#[derive(Serialize, Deserialize)]
struct ReceiptWire {
    schema: String,
    keel_version: String,
    lease_id: String,
    run_id: String,
    uid: u32,
    boot_id: Option<String>,
    owner: String,
    job_key_sha256: Option<String>,
    tags: BTreeMap<String, String>,
    state: ReceiptState,
    requested_at: String,
    queue_deadline_at: Option<String>,
    request: Request,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_wait_cause"
    )]
    waited_for: Option<WaitCause>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_wait_cause"
    )]
    wait_cause: Option<WaitCause>,
    grant: Option<Grant>,
    supervisor: ProcessRef,
    command: Option<ProcessRef>,
    end: Option<End>,
}

impl From<Receipt> for ReceiptWire {
    fn from(r: Receipt) -> Self {
        let (waited_for, wait_cause) = match r.waited_for {
            Some(c) if c.is_legacy() => (Some(c), None),
            Some(c) => (None, Some(c)),
            None => (None, None),
        };
        Self {
            schema: r.schema,
            keel_version: r.keel_version,
            lease_id: r.lease_id,
            run_id: r.run_id,
            uid: r.uid,
            boot_id: r.boot_id,
            owner: r.owner,
            job_key_sha256: r.job_key_sha256,
            tags: r.tags,
            state: r.state,
            requested_at: r.requested_at,
            queue_deadline_at: r.queue_deadline_at,
            request: r.request,
            waited_for,
            wait_cause,
            grant: r.grant,
            supervisor: r.supervisor,
            command: r.command,
            end: r.end,
        }
    }
}

impl From<ReceiptWire> for Receipt {
    fn from(w: ReceiptWire) -> Self {
        Self {
            schema: w.schema,
            keel_version: w.keel_version,
            lease_id: w.lease_id,
            run_id: w.run_id,
            uid: w.uid,
            boot_id: w.boot_id,
            owner: w.owner,
            job_key_sha256: w.job_key_sha256,
            tags: w.tags,
            state: w.state,
            requested_at: w.requested_at,
            queue_deadline_at: w.queue_deadline_at,
            request: w.request,
            waited_for: w.wait_cause.or(w.waited_for),
            grant: w.grant,
            supervisor: w.supervisor,
            command: w.command,
            end: w.end,
        }
    }
}

fn stamp(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Identifies the running system since its last boot.
fn boot_id() -> Option<String> {
    #[cfg(target_os = "macos")]
    let raw = {
        let mut buf = [0u8; 64];
        let mut len = buf.len();
        let ok = unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        } == 0;
        ok.then(|| String::from_utf8_lossy(&buf[..len.min(64)]).into_owned())
    };
    #[cfg(not(target_os = "macos"))]
    let raw = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok();
    raw.map(|id| id.trim_matches(['\0', '\n', ' ']).to_string())
        .filter(|id| !id.is_empty())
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

/// A command's exit status and when the supervisor collected it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ended {
    pub status: ExitStatus,
    at: DateTime<Utc>,
}

impl Ended {
    pub fn now(status: ExitStatus) -> Self {
        Self {
            status,
            at: Utc::now(),
        }
    }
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
    pub fn of_command(reason: EndReason, keel_exit_code: i32, end: Option<Ended>) -> Self {
        Self {
            reason,
            detail: None,
            keel_exit_code: Some(keel_exit_code),
            command_exit_code: end.and_then(|e| e.status.code()),
            command_signal: end.and_then(|e| e.status.signal()),
            ended_at: end.map(|e| e.at),
        }
    }
}

type Moment = (Instant, DateTime<Utc>);

fn moment() -> Moment {
    (Instant::now(), Utc::now())
}

/// What became of the lease.
pub(crate) enum Release {
    NotGranted,
    Dropped {
        /// The supervisor dropped its own locks.
        at: Moment,
        /// Nothing held the lease any more; `None` when that was not seen.
        released: Option<Moment>,
        /// Whether a process still held the inherited locks; `None` when it could not be checked.
        leftovers: Option<bool>,
        remote_unverified: bool,
    },
}

impl Release {
    /// The locks were just dropped and no process had inherited them.
    pub fn released_now() -> Self {
        let now = moment();
        Self::Dropped {
            at: now,
            released: Some(now),
            leftovers: Some(false),
            remote_unverified: false,
        }
    }

    /// The locks were just dropped; `holders` tells whether a process of the command still has them.
    pub fn after_drop(holders: &mut LeaseHolders, remote_verified: bool) -> Self {
        let at = moment();
        let (gone, seen) = match holders.gone_within(Duration::ZERO) {
            Some(false) => (holders.gone_within(LEFTOVER_WAIT), moment()),
            known => (known, at),
        };
        Self::Dropped {
            at,
            released: (gone == Some(true) && remote_verified).then_some(seen),
            leftovers: gone.map(|gone| !gone),
            remote_unverified: !remote_verified,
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
                boot_id: boot_id(),
                owner: new.owner,
                job_key_sha256: new.job_key_sha256,
                tags: new.tags,
                state: ReceiptState::Requested,
                requested_at: stamp(now),
                queue_deadline_at: after(now, new.request.queue_timeout_secs),
                request: new.request,
                waited_for: None,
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
        // Never keep the lease waiting for the disk: steps a system crash undoes read as unknown.
        let write = match self.receipt.state {
            ReceiptState::Requested | ReceiptState::Closed => atomic_write_fast,
            ReceiptState::Granted | ReceiptState::Running => atomic_write_unflushed,
        };
        write(&self.path, &raw, 0o600)
    }

    fn save(&self) {
        if let Err(e) = self.write() {
            eprintln!(
                "[keel] {}: warning: run receipt not updated ({e})",
                self.receipt.lease_id
            );
        }
    }

    /// Saved with the grant or the end that follows.
    pub fn waited_for(&mut self, cause: Option<WaitCause>) {
        self.receipt.waited_for = cause;
    }

    /// The lease was just acquired. Written before the command starts.
    pub fn granted(&mut self, targets: &[String], max_secs: u64, cpu: Option<u32>) {
        self.granted = Some(Instant::now());
        self.receipt.grant = Some(Grant {
            granted_at: stamp(Utc::now()),
            targets: targets.to_vec(),
            gpu_mode: self.receipt.request.gpu_mode,
            ram_gb: self.receipt.request.ram_gb,
            cpu,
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

    pub fn close(mut self, ending: Ending, release: Release) {
        let (dropped, released, leftovers, remote_unverified) = match release {
            Release::NotGranted => (None, None, None, false),
            Release::Dropped {
                at,
                released,
                leftovers,
                remote_unverified,
            } => (Some(at), released, leftovers, remote_unverified),
        };
        self.receipt.end = Some(End {
            reason: ending.reason,
            detail: ending.detail,
            keel_exit_code: ending.keel_exit_code,
            command_exit_code: ending.command_exit_code,
            command_signal: ending.command_signal,
            command_ended_at: ending.ended_at.map(stamp),
            locks_dropped_at: dropped.map(|(_, at)| stamp(at)),
            released_at: released.map(|(_, at)| stamp(at)),
            leftover_processes: leftovers,
            remote_unverified,
            held_ms: released
                .zip(self.granted)
                .map(|((end, _), start)| end.duration_since(start).as_millis() as u64),
            closed_at: stamp(Utc::now()),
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
            .and_then(atomic_write_target)
            .is_some_and(|target| parse_name(target).is_some());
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
///
/// Remembers how far it got before it deletes, so that a reader can tell a deleted receipt from
/// one that never existed.
fn prune(dir: &Path, uid: u32, now_ms: i64) {
    // Someone else is pruning right now: nothing to do.
    let Ok(_lock) = locked_file(&dir.join(format!(".prune-{uid}.lock")), true, 0o600) else {
        return;
    };
    let Ok(files) = list(dir, uid) else { return };
    let Ok(mut through) = pruned_through(dir, uid) else {
        return;
    };
    for (i, (ms, path)) in files.iter().enumerate() {
        // The receipt about to be written needs a place too.
        if now_ms.saturating_sub(*ms) <= RETENTION_MS && i + 1 < MAX_RECEIPTS {
            continue;
        }
        let live = read(path, uid).is_ok_and(|r| {
            r.state != ReceiptState::Closed && probe(&r.supervisor) != Liveness::Gone
        });
        if live {
            continue;
        }
        if through.is_none_or(|t| *ms > t) {
            let mark = pruned_path(dir, uid);
            if atomic_write_fast(&mark, format!("{ms}\n").as_bytes(), 0o600).is_err() {
                return;
            }
            through = Some(*ms);
        }
        let _ = fs::remove_file(path);
    }
}

fn pruned_path(dir: &Path, uid: u32) -> PathBuf {
    dir.join(format!(".pruned-{uid}"))
}

/// Creation time of the newest receipt ever pruned for this account.
fn pruned_through(dir: &Path, uid: u32) -> Result<Option<i64>, String> {
    let path = pruned_path(dir, uid);
    match fs::read_to_string(&path) {
        Ok(raw) => match raw.trim().parse() {
            Ok(ms) => Ok(Some(ms)),
            Err(e) => Err(format!("{}: {e}", path.display())),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("{}: {e}", path.display())),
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
    match proc_identity_for(process.pid, &process.birth) {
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
    /// Readable receipts that fit the filter, including those beyond the limit.
    pub matched: usize,
    /// More receipts matched than are listed.
    pub truncated: bool,
    /// Retention deleted at least one receipt requested at this time and none requested later;
    /// null when it never deleted any.
    pub pruned_through: Option<String>,
    pub receipts: Vec<ReceiptView>,
    /// Files that could be a match but could not be read as receipts, with the reason.
    pub unreadable: Vec<String>,
}

/// Which receipts to list; an empty filter lists all.
#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub lease_id: Option<String>,
    pub job_key: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub owner: Option<String>,
    /// Requested at or after this time.
    pub since: Option<DateTime<Utc>>,
    /// Requested before this time.
    pub until: Option<DateTime<Utc>>,
}

fn view(path: &Path, uid: u32, mut receipt: Receipt) -> Result<ReceiptView, String> {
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

/// Counts of the attached runs of the last 7 days, without any run's details.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeekSummary {
    /// False when the receipts could not be read; the counts then mean nothing.
    pub readable: bool,
    /// Start of the time the receipts cover; `None` without any receipt.
    pub from_epoch: Option<i64>,
    /// The receipts cover all 7 days.
    pub full_week: bool,
    pub runs: usize,
    /// Runs that waited longer than `LONG_WAIT_SECS`, whether they got their lease or not.
    pub long_waits: usize,
    pub longest_wait_secs: i64,
    /// Runs the queue refused, or that reached their queue timeout.
    pub refused: usize,
    /// Runs without a grant or an end: still waiting, or their supervisor died. How long they
    /// waited is not recorded.
    pub undecided: usize,
    /// Damaged receipts, also those with an unusable time, not counted above.
    pub unreadable: usize,
}

/// Shorter waits are not worth a line: Keel samples the machine only every few seconds.
pub const LONG_WAIT_SECS: i64 = 60;

/// Reads receipts only, without probing any process, so a page can afford it.
pub fn week(cfg: &KeelConfig, now: DateTime<Utc>) -> Result<WeekSummary, String> {
    let uid = unsafe { libc::getuid() };
    let dir = cfg.effective_lock_dir().join(RECEIPTS_DIR);
    let since = (now - chrono::TimeDelta::days(7)).timestamp_millis();
    let files = list(&dir, uid)?;
    // Everything up to `pruned_through` may be gone, so a receipt that survived from that time is
    // not counted; without pruning, the oldest receipt is the start of the records.
    let pruned = pruned_through(&dir, uid)?;
    let start = pruned.or(files.last().map(|(ms, _)| *ms));
    let mut sum = WeekSummary {
        readable: true,
        full_week: start.is_some_and(|ms| ms <= since),
        from_epoch: start.map(|ms| ms.max(since) / 1000),
        ..WeekSummary::default()
    };
    let counted = |ms: i64| ms >= since && pruned.is_none_or(|p| ms > p);
    for (_, path) in files.iter().take_while(|(ms, _)| counted(*ms)) {
        let receipt = match read(path, uid) {
            Ok(receipt) => receipt,
            Err(_) => {
                // Pruned meanwhile is not damaged.
                sum.unreadable += usize::from(path.exists());
                continue;
            }
        };
        let waited_until = match (&receipt.grant, &receipt.end) {
            (Some(grant), _) => Some(&grant.granted_at),
            (None, Some(end)) => Some(&end.closed_at),
            (None, None) => {
                sum.undecided += 1;
                None
            }
        };
        if let Some(until) = waited_until {
            let time = |s: &str| DateTime::parse_from_rfc3339(s).ok();
            let Some((until, asked)) = time(until).zip(time(&receipt.requested_at)) else {
                sum.unreadable += 1;
                continue;
            };
            let wait = (until - asked).num_seconds();
            sum.long_waits += usize::from(wait > LONG_WAIT_SECS);
            sum.longest_wait_secs = sum.longest_wait_secs.max(wait);
        }
        sum.runs += 1;
        sum.refused += usize::from(
            receipt.grant.is_none()
                && receipt.end.is_some_and(|end| {
                    matches!(end.reason, EndReason::QueueTimeout | EndReason::QueueError)
                }),
        );
    }
    Ok(sum)
}

/// Runs of this account and whether each still runs or waits.
pub(crate) struct Since {
    pub receipts: Vec<(Arc<Receipt>, bool)>,
    /// Start of the time the receipts cover; `None` without any receipt.
    pub from: Option<i64>,
    pub unreadable: usize,
}

type ClosedReceipts = Mutex<HashMap<PathBuf, Arc<Receipt>>>;
static CLOSED: LazyLock<ClosedReceipts> = LazyLock::new(Default::default);

/// A receipt file; closed ones never change and are read only once.
fn read_once(path: &Path, uid: u32) -> Result<Arc<Receipt>, String> {
    if let Some(known) = CLOSED.lock().ok().and_then(|c| c.get(path).cloned()) {
        return Ok(known);
    }
    let receipt = Arc::new(read(path, uid)?);
    if receipt.state == ReceiptState::Closed {
        if let Ok(mut closed) = CLOSED.lock() {
            closed.insert(path.to_path_buf(), Arc::clone(&receipt));
        }
    }
    Ok(receipt)
}

/// Runs that were asked for since `epoch`, ended after it, or still go on.
pub(crate) fn since(cfg: &KeelConfig, epoch: i64) -> Result<Since, String> {
    select(cfg, |asked, r, alive| {
        asked >= epoch * 1000
            || alive
            || r.end.as_ref().is_some_and(|e| {
                let at = e.released_at.as_ref().unwrap_or(&e.closed_at);
                parse_rfc3339_epoch(at).is_some_and(|t| t >= epoch)
            })
    })
}

/// The receipts `keep` wants, by time asked for (epoch milliseconds), content and liveness.
fn select(cfg: &KeelConfig, keep: impl Fn(i64, &Receipt, bool) -> bool) -> Result<Since, String> {
    let uid = unsafe { libc::getuid() };
    let dir = cfg.effective_lock_dir().join(RECEIPTS_DIR);
    let files = list(&dir, uid)?;
    let pruned = pruned_through(&dir, uid)?;
    let mut out = Since {
        receipts: Vec::new(),
        from: pruned
            .or(files.last().map(|(ms, _)| *ms))
            .map(|ms| ms / 1000),
        unreadable: 0,
    };
    for (asked, path) in &files {
        match read_once(path, uid) {
            Ok(r) => {
                let alive =
                    r.state != ReceiptState::Closed && probe(&r.supervisor) != Liveness::Gone;
                if keep(*asked, &r, alive) {
                    out.receipts.push((r, alive));
                }
            }
            Err(_) => out.unreadable += usize::from(path.exists()),
        }
    }
    if let Ok(mut closed) = CLOSED.lock() {
        if closed.len() > files.len() {
            closed.retain(|path, _| path.exists());
        }
    }
    Ok(out)
}

/// Runs that go on or wait now, newest first.
pub(crate) fn open(cfg: &KeelConfig) -> Vec<Arc<Receipt>> {
    let found = select(cfg, |_, _, alive| alive).map_or(Vec::new(), |s| s.receipts);
    found.into_iter().map(|(r, _)| r).collect()
}

/// Read-only: this account's receipts that fit the filter, newest first.
pub fn find(cfg: &KeelConfig, filter: &Filter, limit: usize) -> Result<ReceiptReport, String> {
    let lease_id = filter.lease_id.as_deref();
    if let Some(id) = lease_id.filter(|id| !is_valid_lease_id(id)) {
        return Err(format!("invalid lease ID '{id}'"));
    }
    let key = filter
        .job_key
        .as_deref()
        .map(crate::job_key::hash)
        .transpose()?;
    // Neither of these ever changes within a receipt.
    let wanted = |r: &Receipt| {
        (key.is_none() || r.job_key_sha256 == key)
            && filter.owner.as_ref().is_none_or(|o| r.owner == *o)
            && filter.tags.iter().all(|(k, v)| r.tags.get(k) == Some(v))
    };
    let uid = unsafe { libc::getuid() };
    let dir = cfg.effective_lock_dir().join(RECEIPTS_DIR);
    let mut report = ReceiptReport {
        matched: 0,
        truncated: false,
        pruned_through: None,
        receipts: Vec::new(),
        unreadable: Vec::new(),
    };
    for (ms, path) in list(&dir, uid)? {
        // The file name carries the exact time of `requested_at`.
        if filter.since.is_some_and(|t| ms < t.timestamp_millis())
            || filter.until.is_some_and(|t| ms >= t.timestamp_millis())
        {
            continue;
        }
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if lease_id.is_some_and(|id| parse_name(name).is_none_or(|(have, _)| have != id)) {
            continue;
        }
        match read(&path, uid) {
            Ok(r) if !wanted(&r) => continue,
            Ok(_) if report.receipts.len() >= limit => {
                report.matched += 1;
                report.truncated = true;
                continue;
            }
            Ok(r) => match view(&path, uid, r) {
                Ok(v) => {
                    report.matched += 1;
                    report.receipts.push(v);
                    continue;
                }
                Err(e) => report.unreadable.push(format!("{name}: {e}")),
            },
            Err(e) => report.unreadable.push(format!("{name}: {e}")),
        }
        // Not damaged, but pruned meanwhile; `pruned_through` tells.
        if !path.exists() {
            report.unreadable.pop();
        }
    }
    // Read last, so it covers everything pruned while listing.
    report.pruned_through = pruned_through(&dir, uid)?
        .and_then(DateTime::from_timestamp_millis)
        .map(stamp);
    Ok(report)
}

#[cfg(test)]
#[path = "receipts_tests.rs"]
mod tests;
