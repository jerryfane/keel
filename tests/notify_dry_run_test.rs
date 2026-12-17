//! `KEEL_NOTIFY_DRY_RUN` is process-wide, so this test lives alone in its own binary.

use keel::config::{KeelConfig, NodeConfig, NodeKind};
use keel::notify::{notify, Delivery, NoticeContext, DRY_RUN_ENV};
use keel::queue::{GpuMode, NotifyEvent};
use std::fs;

#[test]
fn dry_run_logs_the_notice_and_never_runs_the_notify_command() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("notifier-ran");
    let mut cfg = KeelConfig {
        state_dir: dir.path().join("state"),
        lock_dir: dir.path().join("locks"),
        notify_targets: vec!["worker-a".into()],
        notify_command: vec!["/usr/bin/touch".into(), ran.to_string_lossy().into_owned()],
        nodes: vec![NodeConfig {
            name: "gpu-1".into(),
            lock_target: "gpu-1".into(),
            kind: NodeKind::LinuxNvidia,
            ..NodeConfig::default()
        }],
        ..KeelConfig::default()
    };
    cfg.normalize().unwrap();
    let targets = vec!["gpu-1".to_string()];
    let ctx = NoticeContext {
        lease_id: "keel-0123456789abcdef",
        targets: &targets,
        owner: "worker-a",
        gpu_mode: GpuMode::Exclusive,
        ram_gb: 48.0,
        notify_target: "worker-a",
    };

    std::env::set_var(DRY_RUN_ENV, "1");
    assert_eq!(
        notify(&cfg, &ctx, &NotifyEvent::Started, None),
        Delivery::DryRun
    );
    assert!(!ran.exists(), "dry run must not execute notify_command");
    let audit = fs::read_to_string(cfg.state_dir.join("notify.log")).unwrap();
    assert!(audit.contains("\"outcome\":\"dry-run\""));

    std::env::set_var(DRY_RUN_ENV, "0");
    assert_eq!(
        notify(&cfg, &ctx, &NotifyEvent::Started, None),
        Delivery::Delivered { attempts: 1 }
    );
    assert!(ran.exists());
}
