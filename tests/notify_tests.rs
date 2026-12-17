//! Notification delivery rules, exercised through an in-process hook so nothing is ever sent
//! to a real recipient.

use keel::config::{KeelConfig, NodeConfig, NodeKind};
use keel::notify::{flush_outbox, notify, render_notice, Delivery, NoticeContext};
use keel::queue::{GpuMode, NotifyEvent};
use std::cell::RefCell;
use std::fs;

const LEASE: &str = "keel-0123456789abcdef";

fn test_cfg(dir: &tempfile::TempDir) -> KeelConfig {
    // These tests assert real delivery decisions; a developer's dry-run switch would mute them.
    std::env::remove_var(keel::notify::DRY_RUN_ENV);
    let mut cfg = KeelConfig {
        state_dir: dir.path().join("state"),
        lock_dir: dir.path().join("locks"),
        notify_targets: vec!["worker:a".into()],
        private_caller_patterns: vec!["secret-agent".into()],
        nodes: vec![NodeConfig {
            name: "gpu-1".into(),
            lock_target: "gpu-1".into(),
            kind: NodeKind::LinuxNvidia,
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();
    cfg
}

fn ctx<'a>(targets: &'a [String], owner: &'a str, notify_target: &'a str) -> NoticeContext<'a> {
    NoticeContext {
        lease_id: LEASE,
        targets,
        owner,
        gpu_mode: GpuMode::Exclusive,
        ram_gb: 48.0,
        notify_target,
    }
}

fn audit_log(cfg: &KeelConfig) -> String {
    fs::read_to_string(cfg.state_dir.join("notify.log")).unwrap_or_default()
}

#[test]
fn transient_refusal_is_retried_and_the_delivery_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let calls = RefCell::new(Vec::new());
    let hook = |to: &str, subject: &str, _body: &str| {
        calls.borrow_mut().push(format!("{to}|{subject}"));
        if calls.borrow().len() < 3 {
            Err("recipient busy".to_string())
        } else {
            Ok(())
        }
    };
    let outcome = notify(
        &cfg,
        &ctx(&targets, "worker-a", "worker:a"),
        &NotifyEvent::Started,
        Some(&hook),
    );
    assert_eq!(outcome, Delivery::Delivered { attempts: 3 });
    assert_eq!(calls.borrow().len(), 3);
    assert_eq!(
        calls.borrow()[0],
        format!("worker:a|Keel lease started: {LEASE}")
    );
    let audit = audit_log(&cfg);
    assert!(audit.contains("\"outcome\":\"delivered\"") && audit.contains("\"attempts\":3"));
    assert!(
        !audit.contains("48.0 GB"),
        "the audit log must not store notice bodies"
    );
}

#[test]
fn permanent_refusal_is_reported_and_audited_never_silent() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let attempts = RefCell::new(0u32);
    let hook = |_: &str, _: &str, _: &str| {
        *attempts.borrow_mut() += 1;
        Err("refused: sender is the recipient\nsecond line".to_string())
    };
    let outcome = notify(
        &cfg,
        &ctx(&targets, "worker-a", "worker:a"),
        &NotifyEvent::Completed { exit_code: 0 },
        Some(&hook),
    );
    assert_eq!(*attempts.borrow(), 3);
    match outcome {
        Delivery::Failed { error } => {
            assert_eq!(error, "refused: sender is the recipient second line")
        }
        other => panic!("expected a reported failure, got {other:?}"),
    }
    let audit = audit_log(&cfg);
    assert_eq!(audit.lines().count(), 1, "one audit line per notice");
    assert!(audit.contains("\"outcome\":\"failed\"") && audit.contains("\"event\":\"completed\""));
}

#[test]
fn unlisted_or_malformed_destinations_are_refused_before_anything_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let unknown_targets = vec!["not-a-node".to_string()];
    let sent = RefCell::new(0u32);
    let hook = |_: &str, _: &str, _: &str| {
        *sent.borrow_mut() += 1;
        Ok(())
    };
    for (targets, dest) in [
        (&targets, "worker:stranger"),
        (&targets, "--to=worker:a"),
        (&targets, "worker:a; rm -rf /"),
        (&unknown_targets, "worker:a"),
    ] {
        let outcome = notify(
            &cfg,
            &ctx(targets, "worker-a", dest),
            &NotifyEvent::Started,
            Some(&hook),
        );
        assert!(matches!(outcome, Delivery::Failed { .. }), "{dest}");
    }
    assert_eq!(*sent.borrow(), 0);
    assert_eq!(
        audit_log(&cfg).matches("\"outcome\":\"refused\"").count(),
        4
    );
}

#[test]
fn notice_text_cannot_smuggle_flags_newlines_or_private_callers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let hostile = "boom\n--to worker:evil --body \"$(cat ~/.ssh/id_rsa)\" `id`";
    for event in [
        NotifyEvent::Failed {
            detail: hostile.into(),
        },
        NotifyEvent::Cancelled {
            detail: hostile.into(),
        },
        NotifyEvent::Expired {
            detail: hostile.into(),
        },
    ] {
        let notice = render_notice(&cfg, &ctx(&targets, "--owner\nx", "worker:a"), &event).unwrap();
        for text in [&notice.subject, &notice.body, &notice.owner] {
            assert!(!text.contains('\n') && !text.contains('`') && !text.contains('$'));
            assert!(!text.contains(" --") && !text.contains('"'));
        }
        assert!(!notice.owner.starts_with('-'));
    }
    let private = render_notice(
        &cfg,
        &ctx(&targets, "secret-agent/job-7", "worker:a"),
        &NotifyEvent::Failed {
            detail: "secret-agent/job-7 crashed in /private/path".into(),
        },
    )
    .unwrap();
    assert!(!private.body.contains("job-7") && !private.body.contains("/private/path"));
}

#[test]
fn every_way_out_of_the_queue_has_its_own_event_and_subject() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let cases = [
        (NotifyEvent::Started, "started", "Keel lease started: "),
        (
            NotifyEvent::Completed { exit_code: 7 },
            "completed",
            "Keel lease finished: ",
        ),
        (
            NotifyEvent::Failed { detail: "x".into() },
            "failed",
            "Keel lease failed: ",
        ),
        (
            NotifyEvent::Cancelled { detail: "x".into() },
            "cancelled",
            "Keel lease cancelled: ",
        ),
        (
            NotifyEvent::Expired { detail: "x".into() },
            "expired",
            "Keel lease expired: ",
        ),
        (
            NotifyEvent::Requeued { attempt: 2 },
            "requeued",
            "Keel lease requeued: ",
        ),
    ];
    for (event, name, subject) in cases {
        let notice = render_notice(&cfg, &ctx(&targets, "worker-a", "worker:a"), &event).unwrap();
        assert_eq!(notice.event, name);
        assert!(notice.subject.starts_with(&format!("{subject}{LEASE}")));
        assert!(notice.body.contains("owner=worker-a") && notice.body.contains("[gpu-1]"));
    }
    let done = render_notice(
        &cfg,
        &ctx(&targets, "worker-a", "worker:a"),
        &NotifyEvent::Completed { exit_code: 7 },
    )
    .unwrap();
    assert_eq!(done.exit_code, "7");
    assert!(done.body.contains("48.0 GB") && !done.body.contains("GiB"));
}

#[test]
fn missing_notify_command_is_a_reported_failure_with_nothing_left_to_retry() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_cfg(&dir);
    let targets = vec!["gpu-1".to_string()];
    let outcome = notify(
        &cfg,
        &ctx(&targets, "worker-a", "worker:a"),
        &NotifyEvent::Started,
        None,
    );
    match outcome {
        Delivery::Failed { error } => assert!(error.contains("notify_command is not configured")),
        other => panic!("expected a reported failure, got {other:?}"),
    }
    assert!(!cfg.state_dir.join("notify-outbox").exists());
    let report = flush_outbox(&cfg, chrono::Utc::now().timestamp(), None);
    assert!(report.delivered.is_empty() && report.pending == 0);
}

#[test]
fn delayed_completion_waits_for_an_earlier_started_notice() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_cfg(&dir);
    cfg.notify_command = vec!["/usr/bin/false".into()];
    let targets = vec!["gpu-1".to_string()];
    let context = ctx(&targets, "worker-a", "worker:a");
    assert!(matches!(
        notify(&cfg, &context, &NotifyEvent::Started, None),
        Delivery::Deferred { .. }
    ));
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert!(matches!(
        notify(
            &cfg,
            &context,
            &NotifyEvent::Completed { exit_code: 0 },
            None
        ),
        Delivery::Deferred { .. }
    ));
    let outbox = cfg.state_dir.join("notify-outbox");
    let mut entries: Vec<_> = fs::read_dir(&outbox).unwrap().map(Result::unwrap).collect();
    entries.sort_by_key(|entry| entry.file_name());
    assert_eq!(entries.len(), 2);
    let now = chrono::Utc::now().timestamp();
    for (index, entry) in entries.iter().enumerate() {
        let mut saved: serde_json::Value =
            serde_json::from_slice(&fs::read(entry.path()).unwrap()).unwrap();
        assert_eq!(
            saved["notice"]["event"],
            if index == 0 { "started" } else { "completed" }
        );
        saved["next_attempt_at"] = (if index == 0 { now + 3600 } else { now - 1 }).into();
        fs::write(entry.path(), serde_json::to_vec(&saved).unwrap()).unwrap();
    }
    let sent = RefCell::new(Vec::new());
    let deliver = |_: &str, subject: &str, _: &str| {
        sent.borrow_mut().push(subject.to_string());
        Ok(())
    };
    let early = flush_outbox(&cfg, now, Some(&deliver));
    assert!(early.delivered.is_empty());
    assert_eq!(early.pending, 2);
    assert!(
        sent.borrow().is_empty(),
        "completion overtook the delayed start"
    );

    let mut saved: serde_json::Value =
        serde_json::from_slice(&fs::read(entries[0].path()).unwrap()).unwrap();
    saved["next_attempt_at"] = (now - 1).into();
    fs::write(entries[0].path(), serde_json::to_vec(&saved).unwrap()).unwrap();
    let ready = flush_outbox(&cfg, now, Some(&deliver));
    assert_eq!(ready.delivered.len(), 2);
    assert_eq!(ready.pending, 0);
    assert!(sent.borrow()[0].contains("started"));
    assert!(sent.borrow()[1].contains("finished"));
}
