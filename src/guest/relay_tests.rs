use super::super::tests::{grant, TEST_OWNER, TEST_TARGET};
use super::*;
use serde_json::json;
fn payload() -> serde_json::Value {
    json!({"op":"run","request_id":nonce().unwrap(),"argv":["python3","test.py"],"workspace":"my/code","kind":"gpu","ram_gb":8,"seconds":30})
}
fn spec() -> Spec {
    let Verb::Run(s) = serde_json::from_value(payload()).unwrap() else {
        unreachable!()
    };
    s
}
#[test]
fn only_four_closed_verbs_and_no_control_fields() {
    assert!(matches!(
        serde_json::from_str::<Verb>(r#"{"op":"status"}"#),
        Ok(Verb::Status { .. })
    ));
    assert!(matches!(
        serde_json::from_str::<Verb>(r#"{"op":"cancel","handle":"a"}"#),
        Ok(Verb::Cancel { .. })
    ));
    let mut p = payload();
    p["op"] = json!("enqueue");
    assert!(matches!(
        serde_json::from_value::<Verb>(p),
        Ok(Verb::Enqueue(_))
    ));
    assert!(serde_json::from_str::<Verb>(r#"{"op":"release"}"#).is_err());
    assert!(serde_json::from_str::<Verb>(r#"{"op":"status","logs":true}"#).is_err());
    for key in [
        "owner",
        "gpu",
        "priority",
        "queue_timeout",
        "image",
        "device",
        "mount",
        "network",
        "node",
        "shell",
        "env",
        "lease_id",
    ] {
        let mut p = payload();
        p[key] = json!("override");
        assert!(serde_json::from_value::<Verb>(p).is_err(), "{key}");
    }
    let mut p = payload();
    p["argv"] = json!("echo bad");
    assert!(serde_json::from_value::<Verb>(p).is_err());
}
#[test]
fn reject_traversal_and_executable_or_flag_injection() {
    for path in [
        "", "/etc", ".", "../src", "a/../b", "x//y", "a,b", "a\\b", "a;echo", "a\0b",
    ] {
        let mut s = spec();
        s.workspace = path.into();
        assert!(s.job(now()).is_err());
    }
    for exe in [
        "",
        "--privileged",
        "x;id",
        "$(id)",
        "sh -c whoami",
        "bad\0exe",
    ] {
        let mut s = spec();
        s.argv[0] = exe.into();
        assert!(s.job(now()).is_err());
    }
}
#[test]
fn one_active_one_queued_and_generation_bound_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let mut db = Ledger::default();
    let first = spec();
    let id = first.request_id.clone();
    let g = grant(
        db.submit(first, false, TEST_OWNER, TEST_TARGET)
            .unwrap()
            .clone(),
    );
    assert!(db.submit(spec(), true, TEST_OWNER, TEST_TARGET).is_err());
    db.activate(g.clone(), TEST_OWNER, TEST_TARGET).unwrap();
    let next = grant(
        db.submit(spec(), true, TEST_OWNER, TEST_TARGET)
            .unwrap()
            .clone(),
    );
    assert!(db.activate(next, TEST_OWNER, TEST_TARGET).is_err());
    assert!(db.submit(spec(), false, TEST_OWNER, TEST_TARGET).is_err());
    db.persist(root.path(), DEFAULT_LEDGER).unwrap();
    let mut db = load::<Ledger>(&root.path().join(DEFAULT_LEDGER))
        .unwrap()
        .unwrap();
    let handle = &g.job.handle;
    assert_eq!(
        &db.lookup(&id, TEST_OWNER, TEST_TARGET).unwrap().job.handle,
        handle
    );
    assert!(db.can_cancel_active(handle, &g, TEST_OWNER, TEST_TARGET));
    assert!(!db.can_cancel_active(&nonce().unwrap(), &g, TEST_OWNER, TEST_TARGET));
    let a = db.active.as_mut().unwrap();
    a.grant.generation = nonce().unwrap();
    assert!(!db.can_cancel_active(handle, &g, TEST_OWNER, TEST_TARGET));
    db.active.as_mut().unwrap().grant = g.clone();
    db.active.as_mut().unwrap().record.owner = "other".into();
    assert!(!db.can_cancel_active(handle, &g, TEST_OWNER, TEST_TARGET));
}
#[tokio::test]
async fn socket_stream_is_local_and_disconnect_revokes_run() {
    let (a, b) = UnixStream::pair().unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let task = tokio::spawn(client(a, tx));
    let mut socket = BufReader::new(b);
    send(socket.get_mut(), &payload()).await.unwrap();
    let (op, tx) = rx.recv().await.unwrap();
    assert!(matches!(op, Verb::Run(_)));
    output(&Some(tx.clone()), b"OK").unwrap();
    let msg: serde_json::Value = receive(&mut socket).await.unwrap();
    assert_eq!(msg, json!({"stdout":[79,75]}));
    drop(socket);
    timeout(Duration::from_secs(2), tx.closed()).await.unwrap();
    task.await.unwrap().unwrap();
}
