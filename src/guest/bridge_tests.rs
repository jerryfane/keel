use super::super::tests::{request, TEST_OWNER, TEST_TARGET};
use super::*;
use crate::config::NodeConfig;
use serde_json::json;
fn config(root: &Path) -> KeelConfig {
    let mut cfg = KeelConfig {
        state_dir: root.join("state"),
        lock_dir: root.join("locks"),
        nodes: vec![NodeConfig {
            name: TEST_TARGET.into(),
            ssh_host: Some(TEST_TARGET.into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    cfg.normalize().unwrap();
    queue::ensure_target_layout(cfg.effective_lock_dir(), None, TEST_TARGET).unwrap();
    cfg
}
fn telemetry(cfg: &KeelConfig, age: i64) {
    save(
        &cfg.state_json_path(),
        &telemetry::KeelState {
            timestamp_utc: "".into(),
            timestamp_epoch: now() - age,
            pause_windows: Default::default(),
            pause_window_until: Default::default(),
            thermal: Default::default(),
            nodes: vec![telemetry::NodeSnapshot {
                name: TEST_TARGET.into(),
                lock_target: TEST_TARGET.into(),
                reachable: true,
                ..Default::default()
            }],
            services: vec![],
            queue_total: 0,
            worth_it_24h: Default::default(),
            macserve: None,
        },
    )
    .unwrap();
    save(&cfg.state_dir.join(format!("memory-{TEST_TARGET}.json")),&json!({"samples":[{"at":now(),"total_gb":128.0,"available_gb":100.0,"pressure":"normal"}],"reported":false})).unwrap();
}
fn offer(job: &Request) -> Offer {
    Offer {
        pending: Some(job.clone()),
        active: None,
        cleaned: None,
    }
}
#[test]
fn real_keel_flock_and_ram_lease_lost_bridge_fences_all_until_exact_receipt() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(tmp.path());
    let mut controller = Bridge::new(TEST_TARGET, TEST_OWNER);
    let job = request();
    telemetry(&cfg, 90);
    assert!(controller.poll(&cfg, offer(&job)).unwrap().state == State::Unknown);
    assert!(queue::list_queue(&cfg).unwrap().is_empty());
    telemetry(&cfg, 0);
    let lock = memory::locked_file(
        &cfg.lock_dir.join(TEST_TARGET).join("active.lock"),
        true,
        0o600,
    )
    .unwrap();
    let waiting = controller.poll(&cfg, offer(&job)).unwrap();
    assert!(waiting.grant.is_none());
    assert_eq!(waiting.position, Some(1));
    let rows = queue::list_queue(&cfg).unwrap();
    assert_eq!(rows[0].owner, TEST_OWNER);
    assert_eq!(rows[0].priority, "P2");
    assert_eq!(rows[0].targets, [TEST_TARGET]);
    assert_eq!(rows[0].gpu_mode, GpuMode::Exclusive);
    // Not only closed: a test forking in parallel shares the lock until its exec.
    use std::os::fd::AsRawFd;
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
    let grant = controller.poll(&cfg, offer(&job)).unwrap().grant.unwrap();
    assert!(grant.accepts(&job, now(), TEST_OWNER, TEST_TARGET));
    assert_eq!(
        queue::read_reservation_entries(&cfg.lock_dir, TEST_TARGET).unwrap()[0].lease_id,
        grant.lease
    );
    assert!(
        telemetry::probe_file_flocked(&cfg.lock_dir.join(TEST_TARGET).join("active.lock")).unwrap()
    );
    drop(controller);
    assert!(queue::read_reservation_entries(&cfg.lock_dir, TEST_TARGET)
        .unwrap()
        .is_empty());
    for mode in [GpuMode::Exclusive, GpuMode::Shared, GpuMode::None] {
        assert!(queue::preflight_check(&cfg, &[TEST_TARGET.into()], 0.0, mode, None).is_err());
    }
    let mut stale = grant.clone();
    stale.generation = nonce().unwrap();
    assert!(confirm(&cfg, TEST_TARGET, TEST_OWNER, Some(&stale)).is_err());
    assert!(confirm(&cfg, TEST_TARGET, TEST_OWNER, None).is_err());
    assert!(check_fence(&cfg, TEST_TARGET).is_err());
    assert!(check_fence(&cfg, "other").is_ok());
    confirm(&cfg, TEST_TARGET, TEST_OWNER, Some(&grant)).unwrap();
    queue::preflight_check(&cfg, &[TEST_TARGET.into()], 0.0, GpuMode::Exclusive, None).unwrap();
}
#[test]
fn cpu_grant_has_no_gpu_and_clean_receipt_releases_it() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(tmp.path());
    telemetry(&cfg, 0);
    let mut controller = Bridge::new(TEST_TARGET, TEST_OWNER);
    let mut job = request();
    job.kind = Kind::Cpu;
    let g = controller.poll(&cfg, offer(&job)).unwrap().grant.unwrap();
    assert_eq!(queue::list_queue(&cfg).unwrap()[0].gpu_mode, GpuMode::None);
    assert!(
        !telemetry::probe_file_flocked(&cfg.lock_dir.join(TEST_TARGET).join("active.lock"))
            .unwrap()
    );
    controller
        .poll(
            &cfg,
            Offer {
                active: None,
                pending: None,
                cleaned: Some(g),
            },
        )
        .unwrap();
    assert!(queue::list_queue(&cfg).unwrap().is_empty());
    assert!(check_fence(&cfg, TEST_TARGET).is_ok());
}
