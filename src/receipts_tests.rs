use super::*;

fn sample(lease_id: &str, run_id: &str, state: ReceiptState, supervisor: ProcessRef) -> Receipt {
    Receipt {
        schema: RECEIPT_SCHEMA.into(),
        keel_version: "test".into(),
        lease_id: lease_id.into(),
        run_id: run_id.into(),
        uid: unsafe { libc::getuid() },
        boot_id: None,
        owner: "worker".into(),
        job_key_sha256: None,
        tags: BTreeMap::new(),
        state,
        requested_at: "2026-01-01T00:00:00.000Z".into(),
        queue_deadline_at: None,
        request: Request {
            targets: vec!["gpu-1".into()],
            auto_place: false,
            gpu_mode: GpuMode::Exclusive,
            ram_gb: 0.0,
            cpu: None,
            priority: Priority::P2,
            interruptible: false,
            remote: false,
            max_secs: 0,
            queue_timeout_secs: 0,
        },
        waited_for: None,
        grant: None,
        supervisor,
        command: None,
        end: None,
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
}

#[test]
fn week_counts_waits_and_refusals_and_says_how_far_back_the_records_go() {
    const DAY: i64 = 86_400_000;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = KeelConfig {
        lock_dir: tmp.path().into(),
        ..KeelConfig::default()
    };
    let uid = unsafe { libc::getuid() };
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let at = |ms: i64| stamp(DateTime::from_timestamp_millis(ms).unwrap());
    assert_eq!(
        week(&cfg, now).unwrap(),
        WeekSummary {
            readable: true,
            ..WeekSummary::default()
        }
    );

    let dir = tmp.path().join(RECEIPTS_DIR);
    fs::create_dir_all(&dir).unwrap();
    let mut n = 0u64;
    // A run without a grant is closed 70 s after its request.
    let mut put = |asked: i64, waited_secs: Option<i64>, reason: Option<EndReason>| {
        n += 1;
        let lease = format!("keel-{n:016x}");
        let run_id = format!("{asked}-{n}");
        let me = ProcessRef::of(std::process::id());
        let mut r = sample(&lease, &run_id, ReceiptState::Closed, me);
        r.requested_at = at(asked);
        r.grant = waited_secs.map(|s| Grant {
            granted_at: at(asked + s * 1000),
            targets: vec!["gpu-1".into()],
            gpu_mode: GpuMode::Exclusive,
            ram_gb: 0.0,
            cpu: None,
            max_secs: 0,
            started_at: None,
            lease_expires_at: None,
        });
        r.end = reason.map(|reason| End {
            reason,
            detail: None,
            keel_exit_code: None,
            command_exit_code: None,
            command_signal: None,
            command_ended_at: None,
            locks_dropped_at: None,
            released_at: None,
            leftover_processes: None,
            remote_unverified: false,
            held_ms: None,
            closed_at: at(asked + 70_000),
        });
        fs::write(
            dir.join(format!("{lease}.{run_id}.json")),
            serde_json::to_string(&r).unwrap(),
        )
        .unwrap();
    };
    let first = now_ms - 3 * DAY;
    put(first, Some(0), Some(EndReason::CommandExited));
    put(now_ms - DAY, Some(60), Some(EndReason::CommandExited));
    put(now_ms - DAY, Some(61), Some(EndReason::LeaseExpired));
    put(now_ms - DAY, Some(937), None);
    put(now_ms - DAY, None, Some(EndReason::QueueError));
    put(now_ms - DAY, None, Some(EndReason::QueueTimeout));
    // Given up by its caller, or still waiting: neither is a refusal.
    put(now_ms - DAY, None, Some(EndReason::InterruptedBeforeGrant));
    put(now_ms, None, None);
    fs::write(
        dir.join(format!("keel-00000000000000ff.{now_ms}-9.json")),
        "{",
    )
    .unwrap();
    let mut want = WeekSummary {
        readable: true,
        from_epoch: Some(first / 1000),
        full_week: false,
        runs: 8,
        // Two granted ones, and the three that gave up after 70 s.
        long_waits: 5,
        longest_wait_secs: 937,
        refused: 2,
        undecided: 1,
        unreadable: 1,
    };
    assert_eq!(week(&cfg, now).unwrap(), want);

    // Pruned inside the week: the counts start there, not at the oldest receipt left.
    let pruned = now_ms - 2 * DAY;
    fs::write(pruned_path(&dir, uid), pruned.to_string()).unwrap();
    want.from_epoch = Some(pruned / 1000);
    want.runs = 7;
    assert_eq!(week(&cfg, now).unwrap(), want);
    want.runs = 8;
    fs::remove_file(pruned_path(&dir, uid)).unwrap();

    // An older run is not counted, but proves that the records cover the week.
    put(now_ms - 8 * DAY, Some(5_000), None);
    want.from_epoch = Some((now_ms - 7 * DAY) / 1000);
    want.full_week = true;
    assert_eq!(week(&cfg, now).unwrap(), want);

    // A damaged time is a damaged record, not a wait of 0 seconds.
    let granted = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            fs::read_to_string(path).is_ok_and(|raw| raw.contains(&at(now_ms - DAY + 60_000)))
        })
        .unwrap();
    let raw = fs::read_to_string(&granted).unwrap();
    fs::write(&granted, raw.replace(&at(now_ms - DAY + 60_000), "")).unwrap();
    want.runs -= 1;
    want.unreadable += 1;
    assert_eq!(week(&cfg, now).unwrap(), want);

    fs::write(pruned_path(&dir, uid), "broken").unwrap();
    assert!(week(&cfg, now).is_err(), "unreadable records are no zero");
}

/// Retention keeps exactly the newest receipts inside both limits, plus every live run.
#[test]
fn seeded_retention_keeps_recent_and_live_receipts_only() {
    let uid = unsafe { libc::getuid() };
    let live = ProcessRef::of(std::process::id());
    let reused_pid = ProcessRef {
        pid: live.pid,
        birth: "Thu Jan  1 00:00:00 1970".into(),
    };
    let now_ms = 1_800_000_000_000;
    for seed in 1..=300u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let dir = tempfile::tempdir().unwrap();
        let mut want = Vec::new();
        let mut newest_pruned = None;
        for i in 0..rng.next(7) {
            // Ages around the limit, including the exact boundary and clock steps backwards.
            let age = match rng.next(5) {
                0 => RETENTION_MS,
                1 => RETENTION_MS + 1,
                2 => -(rng.next(1_000_000) as i64),
                3 => RETENTION_MS + 1 + rng.next(1_000_000_000) as i64,
                _ => rng.next(RETENTION_MS as u64) as i64,
            };
            let lease = format!("keel-{:016x}", rng.next(u64::MAX));
            let run_id = format!("{}-{i}", now_ms - age);
            let (state, who) = match rng.next(3) {
                0 => (ReceiptState::Closed, &live),
                1 => (ReceiptState::Running, &reused_pid),
                _ => (ReceiptState::Running, &live),
            };
            let is_live = state == ReceiptState::Running && who == &live;
            let name = format!("{lease}.{run_id}.json");
            let raw = serde_json::to_vec(&sample(&lease, &run_id, state, who.clone())).unwrap();
            fs::write(dir.path().join(&name), raw).unwrap();
            if age <= RETENTION_MS || is_live {
                want.push(name);
            } else {
                newest_pruned = newest_pruned.max(Some(now_ms - age));
            }
        }
        fs::write(dir.path().join("not-a-receipt.json"), "x").unwrap();
        want.push("not-a-receipt.json".into());
        prune(dir.path(), uid, now_ms);
        assert_eq!(
            pruned_through(dir.path(), uid).unwrap(),
            newest_pruned,
            "seed {seed}"
        );
        let mut have: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|name| !name.starts_with(".prune"))
            .collect();
        have.sort();
        want.sort();
        assert_eq!(have, want, "seed {seed}");
    }
}

#[test]
fn count_limit_drops_the_oldest_and_leaves_room_for_the_new_receipt() {
    let uid = unsafe { libc::getuid() };
    let dir = tempfile::tempdir().unwrap();
    for i in 0..MAX_RECEIPTS + 5 {
        let name = format!("keel-0000000000000001.{}-1.json", 1_000_000 + i);
        fs::write(dir.path().join(name), "").unwrap();
    }
    // A cleanup is skipped while another holds its lock, and a child that a parallel test is just
    // starting can hold this one for a moment.
    let prune_to_limit = || {
        for _ in 0..200 {
            prune(dir.path(), uid, 1_000_000);
            if list(dir.path(), uid).unwrap().len() < MAX_RECEIPTS {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    prune_to_limit();
    let left = list(dir.path(), uid).unwrap();
    assert_eq!(left.len(), MAX_RECEIPTS - 1);
    assert_eq!(left.last().unwrap().0, 1_000_006);
    assert_eq!(pruned_through(dir.path(), uid).unwrap(), Some(1_000_005));
    // A later, smaller cleanup never moves the mark back.
    fs::write(dir.path().join("keel-0000000000000001.5-1.json"), "").unwrap();
    prune_to_limit();
    assert_eq!(list(dir.path(), uid).unwrap().len(), MAX_RECEIPTS - 1);
    assert_eq!(pruned_through(dir.path(), uid).unwrap(), Some(1_000_005));
}

/// Damaged receipt files are reported or skipped, never shown as a run and never a panic.
#[test]
fn seeded_damaged_receipts_are_never_accepted_as_another_run() {
    let uid = unsafe { libc::getuid() };
    let dir = tempfile::tempdir().unwrap();
    let (lease, run_id) = ("keel-00000000000000aa", "1800000000000-7");
    let path = dir.path().join(format!("{lease}.{run_id}.json"));
    let dead = ProcessRef {
        pid: std::process::id(),
        birth: "Thu Jan  1 00:00:00 1970".into(),
    };
    let good = serde_json::to_vec(&sample(lease, run_id, ReceiptState::Running, dead)).unwrap();
    fs::write(&path, &good).unwrap();
    let read_back = read(&path, uid).unwrap();
    let status = view(&path, uid, read_back).unwrap().status;
    assert_eq!(status, RunStatus::Unknown);
    for seed in 1..=300u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut raw = good.clone();
        match rng.next(3) {
            0 => raw.truncate(rng.next(raw.len() as u64) as usize),
            1 => {
                let at = rng.next(raw.len() as u64) as usize;
                raw[at] = rng.next(256) as u8;
            }
            _ => raw.extend((0..=rng.next(4)).map(|_| rng.next(256) as u8)),
        }
        fs::write(&path, &raw).unwrap();
        if let Ok(r) = read(&path, uid) {
            assert_eq!((r.lease_id.as_str(), r.run_id.as_str()), (lease, run_id));
            assert_eq!(r.schema, RECEIPT_SCHEMA, "seed {seed}");
        }
    }
}

#[test]
fn tags_are_checked_and_never_silently_dropped() {
    let parse = |raw: &[&str]| parse_tags(&raw.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    let good = parse(&["campaign=qwen4", "trial=a=b c"]).unwrap();
    assert_eq!(good["campaign"], "qwen4");
    assert_eq!(good["trial"], "a=b c");
    let long = format!("a={}", "x".repeat(257));
    for bad in [
        "campaign",
        "=x",
        "a=",
        "A=x",
        "a b=x",
        "a=x\ny",
        long.as_str(),
    ] {
        assert!(parse(&[bad]).is_err(), "{bad:?}");
    }
    assert!(parse(&["a=1", "a=2"]).is_err());
    let many: Vec<String> = (0..=MAX_TAGS).map(|i| format!("t{i}=x")).collect();
    assert!(parse_tags(&many[1..]).is_ok());
    assert!(parse_tags(&many).is_err());
}

#[test]
fn expiry_has_no_value_for_no_limit_or_an_impossible_date() {
    let t = Utc::now();
    assert_eq!(after(t, 0), None);
    assert_eq!(after(t, u64::MAX), None);
    assert_eq!(after(t, 60), Some(stamp(t + TimeDelta::seconds(60))));
}

#[test]
fn cpu_wait_cause_is_readable_by_old_and_new_readers() {
    #[derive(Debug, PartialEq, Eq, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum OldWaitCause {
        AnotherRun,
        OutsideWork,
        Memory,
        PauseWindow,
        Heat,
        Machine,
    }

    #[derive(Debug, Deserialize)]
    struct OldReceipt {
        #[serde(default)]
        waited_for: Option<OldWaitCause>,
    }

    let mut r = sample(
        "keel-0123456789abcdef",
        "1000-1",
        ReceiptState::Closed,
        ProcessRef {
            pid: 1,
            birth: String::new(),
        },
    );
    r.waited_for = Some(WaitCause::Cpu);
    let raw = serde_json::to_string(&r).unwrap();

    // Older binaries only know the original 6 WaitCause variants and ignore unknown fields.
    let old: OldReceipt =
        serde_json::from_str(&raw).expect("old reader must accept receipt with CPU wait cause");
    assert_eq!(old.waited_for, None);

    // New reader still recovers WaitCause::Cpu.
    let roundtrip: Receipt = serde_json::from_str(&raw).unwrap();
    assert_eq!(roundtrip.waited_for, Some(WaitCause::Cpu));

    // Legacy causes remain in waited_for for old readers.
    r.waited_for = Some(WaitCause::AnotherRun);
    let legacy_raw = serde_json::to_string(&r).unwrap();
    let old_legacy: OldReceipt = serde_json::from_str(&legacy_raw).unwrap();
    assert_eq!(old_legacy.waited_for, Some(OldWaitCause::AnotherRun));
    let new_legacy: Receipt = serde_json::from_str(&legacy_raw).unwrap();
    assert_eq!(new_legacy.waited_for, Some(WaitCause::AnotherRun));

    // Receipts already written with `"waited_for": "cpu"` still load as WaitCause::Cpu.
    let mut v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    v.as_object_mut().unwrap().remove("wait_cause");
    v["waited_for"] = serde_json::json!("cpu");
    let pre_fix: Receipt = serde_json::from_value(v.clone()).unwrap();
    assert_eq!(pre_fix.waited_for, Some(WaitCause::Cpu));

    // Unknown future causes load as None instead of making the receipt unreadable.
    v["waited_for"] = serde_json::json!("future_cause");
    let future_waited: Receipt = serde_json::from_value(v.clone()).unwrap();
    assert_eq!(future_waited.waited_for, None);
    v.as_object_mut().unwrap().remove("waited_for");
    v["wait_cause"] = serde_json::json!("future_cause");
    let future_cause: Receipt = serde_json::from_value(v).unwrap();
    assert_eq!(future_cause.waited_for, None);
}

#[test]
fn defer_reason_maps_every_variant_to_its_wait_cause() {
    let cases = [
        (
            DeferReason::FencedRemoteScope {
                target: "gpu-1".into(),
                detail: "fenced".into(),
            },
            WaitCause::Machine,
        ),
        (
            DeferReason::NodeUnreachable {
                target: "gpu-1".into(),
            },
            WaitCause::Machine,
        ),
        (
            DeferReason::ExternalManualBusy {
                target: "gpu-1".into(),
                detail: "external".into(),
            },
            WaitCause::OutsideWork,
        ),
        (
            DeferReason::PauseWindowClosed {
                target: "gpu-1".into(),
                detail: "paused".into(),
            },
            WaitCause::PauseWindow,
        ),
        (
            DeferReason::GpuBusy {
                target: "gpu-1".into(),
            },
            WaitCause::AnotherRun,
        ),
        (
            DeferReason::QueuedBehind {
                target: "gpu-1".into(),
                ahead_owner: "other".into(),
            },
            WaitCause::AnotherRun,
        ),
        (
            DeferReason::RamBudgetExceeded {
                target: "gpu-1".into(),
                detail: "ram".into(),
            },
            WaitCause::Memory,
        ),
        (
            DeferReason::TelemetryUnavailable {
                target: "gpu-1".into(),
            },
            WaitCause::Memory,
        ),
        (
            DeferReason::ThermalHold {
                target: "gpu-1".into(),
                detail: "hot".into(),
            },
            WaitCause::Heat,
        ),
    ];
    for (reason, expected) in &cases {
        // Exhaustive check so adding a DeferReason variant forces adding a row above.
        match reason {
            DeferReason::FencedRemoteScope { .. }
            | DeferReason::NodeUnreachable { .. }
            | DeferReason::ExternalManualBusy { .. }
            | DeferReason::PauseWindowClosed { .. }
            | DeferReason::GpuBusy { .. }
            | DeferReason::QueuedBehind { .. }
            | DeferReason::RamBudgetExceeded { .. }
            | DeferReason::TelemetryUnavailable { .. }
            | DeferReason::ThermalHold { .. } => {}
        }
        assert_eq!(WaitCause::from(reason), *expected, "{reason:?}");
    }
}
