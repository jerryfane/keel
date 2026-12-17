use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderMap, HeaderName, HeaderValue, CONNECTION};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use keel::config::{
    CallerIdentity, CallerRule, GatewayConfig, ListenerConfig, Priority, QueueCaps,
};
use keel::gateway::{
    start_gateway, start_gateway_with_tick, strip_hop_by_hop_headers, AdmissionController,
    GatewayStats,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct MockBackend {
    addr: SocketAddr,
    max_active_seen: Arc<AtomicUsize>,
    max_large_seen: Arc<AtomicUsize>,
    seen_tags: Arc<Mutex<Vec<String>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockBackend {
    async fn start(response_canary: Option<String>) -> Self {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let active_now = Arc::new(AtomicUsize::new(0));
        let max_active_seen = Arc::new(AtomicUsize::new(0));
        let active_large_now = Arc::new(AtomicUsize::new(0));
        let max_large_seen = Arc::new(AtomicUsize::new(0));
        let seen_tags = Arc::new(Mutex::new(Vec::new()));

        let a_c = Arc::clone(&active_now);
        let m_c = Arc::clone(&max_active_seen);
        let al_c = Arc::clone(&active_large_now);
        let ml_c = Arc::clone(&max_large_seen);
        let tags_c = Arc::clone(&seen_tags);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = tcp.accept().await else {
                    break;
                };
                let a = Arc::clone(&a_c);
                let m = Arc::clone(&m_c);
                let al = Arc::clone(&al_c);
                let ml = Arc::clone(&ml_c);
                let tags = Arc::clone(&tags_c);
                let resp_secret = response_canary.clone();

                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let a = Arc::clone(&a);
                        let m = Arc::clone(&m);
                        let al = Arc::clone(&al);
                        let ml = Arc::clone(&ml);
                        let tags = Arc::clone(&tags);
                        let resp_secret = resp_secret.clone();
                        async move {
                            let delay_ms: u64 = req
                                .headers()
                                .get("x-mock-delay-ms")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(50);
                            let tag = req
                                .headers()
                                .get("x-req-tag")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("untagged")
                                .to_string();
                            let cl = req
                                .headers()
                                .get("content-length")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|s| s.parse::<u64>().ok());
                            let is_large = cl.map(|n| n >= 114_688).unwrap_or(true);

                            let cur = a.fetch_add(1, Ordering::SeqCst) + 1;
                            m.fetch_max(cur, Ordering::SeqCst);
                            if is_large {
                                let cl_now = al.fetch_add(1, Ordering::SeqCst) + 1;
                                ml.fetch_max(cl_now, Ordering::SeqCst);
                            }
                            tags.lock().unwrap().push(tag.clone());

                            let _ = req.into_body().collect().await;
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

                            if is_large {
                                al.fetch_sub(1, Ordering::SeqCst);
                            }
                            a.fetch_sub(1, Ordering::SeqCst);

                            let payload = if let Some(secret) = resp_secret {
                                format!(
                                    "data: {{\"tag\":\"{tag}\",\"text\":\"{secret}\"}}\n\ndata: [DONE]\n\n"
                                )
                            } else {
                                format!("data: {{\"tag\":\"{tag}\"}}\n\ndata: [DONE]\n\n")
                            };

                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/event-stream")
                                    .header("connection", "x-upstream-hop")
                                    .header("x-upstream-hop", "should-strip")
                                    .header("proxy-connection", "keep-alive")
                                    .body(Full::new(Bytes::from(payload)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        Self {
            addr,
            max_active_seen,
            max_large_seen,
            seen_tags,
            handle,
        }
    }
}

impl Drop for MockBackend {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn test_gateway_config(upstream: SocketAddr) -> GatewayConfig {
    let mut keys = HashMap::new();
    keys.insert(
        "test-p0-key".to_string(),
        CallerRule {
            label: "owner-laptop".to_string(),
            priority: Priority::P0,
            may_escalate: true,
            suppress_size_log: false,
        },
    );
    GatewayConfig {
        name: "test-cluster-llm".to_string(),
        upstream: format!("http://{upstream}"),
        listeners: vec![
            ListenerConfig {
                bind: "127.0.0.1:0".to_string(),
                default_priority: Priority::P1,
                force_priority: None,
                default_label: None,
                ip_rules: HashMap::new(),
            },
            ListenerConfig {
                bind: "127.0.0.1:0".to_string(),
                default_priority: Priority::P2,
                force_priority: Some(Priority::P2),
                default_label: Some("batch-indexer".to_string()),
                ip_rules: HashMap::new(),
            },
        ],
        max_in_flight: 4,
        p0_reserved_lanes: 1,
        p1_max_lanes: 2,
        p2_day_max_lanes: 2,
        p2_night_max_lanes: 3,
        night_start_hour: 1,
        night_end_hour: 7,
        p0_idle_burst_secs: 1200,
        large_prefill_bytes: 114_688,
        max_concurrent_large_prefills: 2,
        treat_chunked_as_large: true,
        private_caller_patterns: vec!["private-agent".to_string()],
        queue_caps: QueueCaps {
            p0: 4,
            p1: 8,
            p2: 32,
        },
        api_keys: keys,
        ..GatewayConfig::default()
    }
}

fn ident(label: &str, p: Priority) -> CallerIdentity {
    CallerIdentity {
        label: label.to_string(),
        priority: p,
        suppress_size_log: false,
    }
}

#[tokio::test]
async fn p0_jumps_ahead_of_10_p2_and_uses_reserved_lane() {
    let backend = MockBackend::start(None).await;
    let ctrl = AdmissionController::new(test_gateway_config(backend.addr), Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway(ctrl).await.unwrap();
    let main_addr = gw.bound_addrs[0];
    let batch_addr = gw.bound_addrs[1];
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    let mut p2_handles = Vec::new();
    for i in 0..10 {
        let c = client.clone();
        p2_handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri(format!("http://{batch_addr}/v1/chat/completions"))
                .header("x-mock-delay-ms", "200")
                .header("x-req-tag", format!("p2-{i}"))
                .body(Full::new(Bytes::from(r#"{"messages":[]}"#)))
                .unwrap();
            let resp = c.request(req).await.unwrap();
            let status = resp.status();
            let _ = resp.into_body().collect().await;
            status
        }));
    }

    tokio::time::sleep(Duration::from_millis(60)).await;
    let mid_stats = gw.controller.stats();
    assert_eq!(mid_stats.active_by_priority.p2, 2);
    assert_eq!(mid_stats.queued_by_priority.p2, 8);

    let p0_start = Instant::now();
    let p0_req = Request::builder()
        .method("POST")
        .uri(format!("http://{main_addr}/v1/chat/completions"))
        .header("authorization", "Bearer test-p0-key")
        .header("x-mock-delay-ms", "40")
        .header("x-req-tag", "p0-interactive")
        .body(Full::new(Bytes::from(r#"{"messages":[]}"#)))
        .unwrap();
    let p0_resp = client.request(p0_req).await.unwrap();
    assert_eq!(p0_resp.status(), StatusCode::OK);
    assert!(p0_resp.headers().get("x-upstream-hop").is_none());
    assert!(p0_resp.headers().get("proxy-connection").is_none());
    let _ = p0_resp.into_body().collect().await;
    assert!(p0_start.elapsed() < Duration::from_millis(160));

    for h in p2_handles {
        assert_eq!(h.await.unwrap(), StatusCode::OK);
    }
    assert!(backend.max_active_seen.load(Ordering::SeqCst) <= 4);
    let tags = backend.seen_tags.lock().unwrap().clone();
    let p0_idx = tags.iter().position(|t| t == "p0-interactive").unwrap();
    assert!(p0_idx <= 3, "P0 did not jump ahead: {tags:?}");
    gw.shutdown().await;
}

#[tokio::test]
async fn p2_overflow_returns_429_with_retry_after() {
    let backend = MockBackend::start(None).await;
    let mut cfg = test_gateway_config(backend.addr);
    cfg.p2_day_max_lanes = 1;
    cfg.queue_caps.p2 = 2;

    let ctrl = AdmissionController::new(cfg, Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway(ctrl).await.unwrap();
    let batch_addr = gw.bound_addrs[1];
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    let mut handles = Vec::new();
    for i in 0..8 {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri(format!("http://{batch_addr}/v1/chat/completions"))
                .header("x-mock-delay-ms", "180")
                .header("x-req-tag", format!("ov-{i}"))
                .body(Full::new(Bytes::from("{}")))
                .unwrap();
            let resp = c.request(req).await.unwrap();
            let status = resp.status();
            let retry = resp.headers().get("retry-after").is_some();
            let _ = resp.into_body().collect().await;
            (status, retry)
        }));
    }

    let mut ok = 0;
    let mut rejected = 0;
    for h in handles {
        let (st, has_retry) = h.await.unwrap();
        if st == StatusCode::OK {
            ok += 1;
        } else if st == StatusCode::TOO_MANY_REQUESTS {
            assert!(has_retry);
            rejected += 1;
        }
    }
    assert_eq!(ok, 3);
    assert_eq!(rejected, 5);
    assert_eq!(gw.controller.stats().totals.rejected_429, 5);
    gw.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torture_timeout_vs_grant_race_leaks_zero_lanes() {
    let mut cfg = GatewayConfig {
        p2_day_max_lanes: 1,
        ..GatewayConfig::default()
    };
    cfg.wait_timeouts_secs.p2 = 1;
    let ctrl = AdmissionController::new(cfg, Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));

    for wave in 0..4 {
        let holder = ctrl
            .acquire(&ident("batch", Priority::P2), false)
            .await
            .unwrap();
        let mut waiters = Vec::new();
        for i in 0..25 {
            let c = Arc::clone(&ctrl);
            waiters.push(tokio::spawn(async move {
                let res = c
                    .acquire(&ident(&format!("w-{wave}-{i}"), Priority::P2), false)
                    .await;
                if let Ok(guard) = res {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    drop(guard);
                }
            }));
        }
        let rel = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(998 + wave * 3));
            drop(holder);
        });
        rel.join().unwrap();
        for w in waiters {
            w.await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            ctrl.stats().active_total,
            0,
            "LANE LEAKED after timeout-vs-grant race wave {wave}!"
        );
    }
    let fresh = tokio::time::timeout(
        Duration::from_millis(200),
        ctrl.acquire(&ident("after-race", Priority::P2), false),
    )
    .await
    .expect("fresh P2 timed out — lane was leaked!")
    .expect("fresh P2 rejected");
    drop(fresh);
    assert_eq!(ctrl.stats().active_total, 0);
}

#[tokio::test]
async fn p2_large_prefills_never_starve_p0_large_prefill_and_decode_frees_prefill_slot() {
    let ctrl = AdmissionController::new(GatewayConfig::default(), Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));

    let g1 = ctrl
        .acquire(&ident("batch-1", Priority::P2), true)
        .await
        .unwrap();
    let c2 = Arc::clone(&ctrl);
    let p2_second =
        tokio::spawn(async move { c2.acquire(&ident("batch-2", Priority::P2), true).await.ok() });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(ctrl.stats().active_large_prefills, 1);

    let p0 = tokio::time::timeout(
        Duration::from_millis(200),
        ctrl.acquire(&ident("owner-laptop", Priority::P0), true),
    )
    .await
    .expect("P0 large prefill starved by P2!")
    .unwrap();
    assert_eq!(ctrl.stats().active_large_prefills, 2);

    ctrl.mark_prefill_done(g1.id());
    drop(p0);
    let g2 = tokio::time::timeout(Duration::from_millis(200), p2_second)
        .await
        .expect("P2 #2 did not wake after prefill finished")
        .unwrap()
        .unwrap();
    drop((g1, g2));
    assert_eq!(ctrl.stats().active_total, 0);
}

#[tokio::test]
async fn work_conserving_p2_under_p1_cap_and_night_flip_wakes_queued_p2() {
    let backend = MockBackend::start(None).await;
    let ctrl = AdmissionController::new(test_gateway_config(backend.addr), Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway_with_tick(Arc::clone(&ctrl), Duration::from_millis(40))
        .await
        .unwrap();

    let p1a = ctrl
        .acquire(&ident("p1-a", Priority::P1), false)
        .await
        .unwrap();
    let p1b = ctrl
        .acquire(&ident("p1-b", Priority::P1), false)
        .await
        .unwrap();
    let c_p1 = Arc::clone(&ctrl);
    let p1c_task =
        tokio::spawn(async move { c_p1.acquire(&ident("p1-c", Priority::P1), false).await.ok() });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let p2_ok = tokio::time::timeout(
        Duration::from_millis(200),
        ctrl.acquire(&ident("p2-free", Priority::P2), false),
    )
    .await
    .expect("P2 stalled behind P1 cap even though lane 3 was free!")
    .unwrap();
    drop((p1a, p1b, p2_ok));
    let _ = p1c_task.await;

    let b1 = ctrl
        .acquire(&ident("p2-1", Priority::P2), false)
        .await
        .unwrap();
    let b2 = ctrl
        .acquire(&ident("p2-2", Priority::P2), false)
        .await
        .unwrap();
    let c_b3 = Arc::clone(&ctrl);
    let b3_task = tokio::spawn(async move {
        c_b3.acquire(&ident("p2-3", Priority::P2), false)
            .await
            .is_ok()
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(ctrl.stats().queued_by_priority.p2, 1);

    ctrl.set_hour_override(Some(3));
    let woke = tokio::time::timeout(Duration::from_millis(300), b3_task)
        .await
        .expect("queued P2 did not wake on night cap flip!")
        .unwrap();
    assert!(woke);
    drop((b1, b2));
    gw.shutdown().await;
}

#[tokio::test]
async fn queued_200kb_client_disconnect_never_hits_upstream() {
    let backend = MockBackend::start(None).await;
    let mut cfg = test_gateway_config(backend.addr);
    cfg.p2_day_max_lanes = 1;
    let ctrl = AdmissionController::new(cfg, Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway(ctrl).await.unwrap();
    let batch_addr = gw.bound_addrs[1];

    let holder = tokio::spawn(async move {
        let mut s = tokio::net::TcpStream::connect(batch_addr).await.unwrap();
        s.write_all(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nX-Req-Tag: holder\r\nX-Mock-Delay-Ms: 450\r\nContent-Length: 2\r\n\r\n{}").await.unwrap();
        let mut buf = [0u8; 512];
        let _ = s.read(&mut buf).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    for (tag, len) in [("ghost-small", 2usize), ("ghost-200kb", 200_000usize)] {
        let mut s = tokio::net::TcpStream::connect(batch_addr).await.unwrap();
        let head = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nX-Req-Tag: {tag}\r\nContent-Length: {len}\r\n\r\n"
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let body = vec![b'a'; len];
        let _ = tokio::time::timeout(Duration::from_millis(150), s.write_all(&body)).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(s);
    }

    holder.await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    let seen = backend.seen_tags.lock().unwrap().clone();
    assert!(
        !seen.iter().any(|t| t.starts_with("ghost-")),
        "disconnected queued ghost hit upstream! seen={seen:?}"
    );
    assert!(gw.controller.stats().totals.disconnects_while_queued >= 2);
    gw.shutdown().await;
}

#[tokio::test]
async fn chunked_post_without_content_length_respects_large_prefill_stagger() {
    let backend = MockBackend::start(None).await;
    let ctrl = AdmissionController::new(test_gateway_config(backend.addr), Some(Arc::new(|_| {})));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway(ctrl).await.unwrap();
    let main_addr = gw.bound_addrs[0];

    let mut handles = Vec::new();
    for i in 0..4 {
        handles.push(tokio::spawn(async move {
            let mut s = tokio::net::TcpStream::connect(main_addr).await.unwrap();
            let raw = format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer test-p0-key\r\nTransfer-Encoding: chunked\r\nX-Req-Tag: chunk-{i}\r\nX-Mock-Delay-Ms: 140\r\nConnection: close\r\n\r\n2\r\n{{}}\r\n0\r\n\r\n"
            );
            s.write_all(raw.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            let _ = s.read_to_end(&mut resp).await;
            String::from_utf8_lossy(&resp).contains("200 OK")
        }));
    }
    for h in handles {
        assert!(h.await.unwrap());
    }
    assert!(
        backend.max_large_seen.load(Ordering::SeqCst) <= 2,
        "chunked POSTs bypassed large-prefill stagger!"
    );
    gw.shutdown().await;
}

#[tokio::test]
async fn upstream_timeout_slowloris_stats_acl_and_bounded_cardinality() {
    let hung_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hung_addr = hung_tcp.local_addr().unwrap();
    let hung_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = hung_tcp.accept().await {
            held.push(s);
        }
    });

    let mut cfg = test_gateway_config(hung_addr);
    cfg.upstream_header_timeout_secs = 1;
    cfg.header_read_timeout_secs = 1;
    cfg.max_tracked_callers = 8;
    cfg.stats_allowed_ips = vec!["192.0.2.50".to_string()];

    let ctrl = AdmissionController::new(cfg, Some(Arc::new(|_| {})));
    let gw = start_gateway(ctrl).await.unwrap();
    let main_addr = gw.bound_addrs[0];
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    for path in ["/keel/stats", "/fleet/stats"] {
        let stats_resp = client
            .request(
                Request::builder()
                    .method("GET")
                    .uri(format!("http://{main_addr}{path}"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stats_resp.status(), StatusCode::FORBIDDEN);
    }

    let t0 = Instant::now();
    let resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .body(Full::new(Bytes::from("{}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(t0.elapsed() < Duration::from_secs(3));
    let st = gw.controller.stats();
    assert_eq!(st.active_total, 0);
    assert_eq!(st.totals.upstream_errors, 1);
    assert_eq!(st.totals.disconnects_mid_stream, 0);

    let mut slow = tokio::net::TcpStream::connect(main_addr).await.unwrap();
    slow.write_all(b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 64];
    let read_res = tokio::time::timeout(Duration::from_secs(3), slow.read(&mut buf))
        .await
        .expect("slowloris connection was NOT closed by header_read_timeout!");
    assert!(matches!(read_res, Ok(0) | Err(_)));

    for i in 0..50 {
        let _ = gw
            .controller
            .acquire(&ident(&format!("bot-{i}"), Priority::P0), false)
            .await;
    }
    assert!(gw.controller.stats().totals.by_caller.len() <= 9);
    assert!(gw.controller.stats().totals.by_caller.contains_key("other"));

    let mut hm = HeaderMap::new();
    hm.insert(
        CONNECTION,
        HeaderValue::from_static("keep-alive, x-secret-hop"),
    );
    hm.insert(
        HeaderName::from_static("x-secret-hop"),
        HeaderValue::from_static("1"),
    );
    hm.insert(
        HeaderName::from_static("proxy-connection"),
        HeaderValue::from_static("keep-alive"),
    );
    hm.insert(
        HeaderName::from_static("x-keel-caller"),
        HeaderValue::from_static("test"),
    );
    hm.insert(
        HeaderName::from_static("x-fleet-priority"),
        HeaderValue::from_static("p0"),
    );
    strip_hop_by_hop_headers(&mut hm, true);
    assert!(hm.is_empty());

    hung_task.abort();
    gw.shutdown().await;
}

#[tokio::test]
async fn zero_content_privacy_canary_and_configurable_caller_masking() {
    let canaries = [
        "CANARY_SECRET_ALPHA_9182",
        "CANARY_SECRET_BRAVO_7364",
        "CANARY_SECRET_CHARLIE_5541",
        "CANARY_SECRET_DELTA_2099",
        "CANARY_SECRET_ECHO_8831",
        "CANARY_SECRET_FOXTROT_6420",
        "CANARY_SECRET_GOLF_3107",
        "CANARY_SECRET_HOTEL_4759",
    ];
    let resp_secret = format!("{}|{}|{}", canaries[4], canaries[5], canaries[6]);
    let backend = MockBackend::start(Some(resp_secret.clone())).await;

    let mut cfg = test_gateway_config(backend.addr);
    cfg.api_keys.insert(
        canaries[7].to_string(),
        CallerRule {
            label: "private-agent-secret-project".to_string(),
            priority: Priority::P1,
            may_escalate: false,
            suppress_size_log: true,
        },
    );

    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logs_c = Arc::clone(&logs);
    let sink = Arc::new(move |line: &str| {
        logs_c.lock().unwrap().push(line.to_string());
    });

    let ctrl = AdmissionController::new(cfg, Some(sink));
    ctrl.set_hour_override(Some(14));
    let gw = start_gateway(ctrl).await.unwrap();
    let main_addr = gw.bound_addrs[0];
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();

    let req_body = format!(
        r#"{{"messages":[{{"role":"user","content":"{} {} {} {}"}}]}}"#,
        canaries[0], canaries[1], canaries[2], canaries[3]
    );
    let resp = client
        .request(
            Request::builder()
                .method("POST")
                .uri(format!("http://{main_addr}/v1/chat/completions"))
                .header("authorization", format!("Bearer {}", canaries[7]))
                .header("x-mock-delay-ms", "20")
                .body(Full::new(Bytes::from(req_body)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let streamed = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&streamed).contains(&resp_secret));

    let stats_resp = client
        .request(
            Request::builder()
                .method("GET")
                .uri(format!("http://{main_addr}/keel/stats"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stats_resp.status(), StatusCode::OK);
    let stats_json =
        String::from_utf8_lossy(&stats_resp.into_body().collect().await.unwrap().to_bytes())
            .to_string();
    let parsed_stats: GatewayStats = serde_json::from_str(&stats_json).unwrap();

    let all_logs = logs.lock().unwrap().join("\n");
    assert!(!all_logs.is_empty());
    for secret in &canaries {
        assert!(!all_logs.contains(secret), "PRIVACY LEAK in logs: {secret}");
        assert!(
            !stats_json.contains(secret),
            "PRIVACY LEAK in stats: {secret}"
        );
    }
    assert!(all_logs.contains("caller=private-agent (private)"));
    assert!(!all_logs.contains("private-agent-secret-project"));
    assert!(!all_logs.contains("req_bytes="));
    assert!(parsed_stats
        .totals
        .by_caller
        .contains_key("private-agent (private)"));
    gw.shutdown().await;
}
