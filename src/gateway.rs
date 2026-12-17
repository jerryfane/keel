use crate::config::{CallerIdentity, GatewayConfig, ListenerConfig, Priority};
use chrono::{Timelike, Utc};
use http_body_util::Full;
use hyper::body::{Body, Bytes, Frame, Incoming};
use hyper::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE,
    HOST, RETRY_AFTER,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::os::unix::io::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Semaphore};

const TTFT_RING_CAPACITY: usize = 512;

/// Optional sink for metadata-only request logs (zero prompt/response content).
pub type LogSink = Arc<dyn Fn(&str) + Send + Sync>;

/// Live snapshot returned by `GET /keel/stats`. Strictly metadata — zero prompt or response content.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayStats {
    pub gateway_name: String,
    pub upstream: String,
    pub uptime_secs: u64,
    pub max_in_flight: usize,
    pub p0_reserved_lanes: usize,
    pub effective_p2_cap: usize,
    pub active_total: usize,
    pub active_by_priority: PriorityCounts,
    pub active_large_prefills: usize,
    pub queued_total: usize,
    pub queued_by_priority: PriorityCounts,
    pub active_callers: Vec<ActiveSlotInfo>,
    pub totals: GatewayTotals,
    pub ttft_ms: LatencyPercentiles,
    pub wait_ms: LatencyPercentiles,
    pub last_p0_activity_secs_ago: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PriorityCounts {
    pub p0: usize,
    pub p1: usize,
    pub p2: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveSlotInfo {
    pub caller: String,
    pub priority: Priority,
    pub elapsed_ms: u64,
    pub large_prefill: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CallerTotals {
    pub requests: u64,
    pub active: usize,
    pub avg_ttft_ms: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GatewayTotals {
    pub requests_total: u64,
    pub completed_ok: u64,
    pub errors_5xx: u64,
    pub upstream_errors: u64,
    pub rejected_429: u64,
    pub rejected_503: u64,
    pub wait_timeouts: u64,
    pub disconnects_while_queued: u64,
    pub disconnects_mid_stream: u64,
    pub bytes_out_total: u64,
    pub by_caller: HashMap<String, CallerTotals>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencyPercentiles {
    pub p50: f64,
    pub p95: f64,
    pub samples: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOutcome {
    Ok,
    ClientDrop,
    UpstreamError,
}

impl StreamOutcome {
    fn as_str(self) -> &'static str {
        match self {
            StreamOutcome::Ok => "ok",
            StreamOutcome::ClientDrop => "client_drop",
            StreamOutcome::UpstreamError => "upstream_error",
        }
    }
}

struct ActiveLease {
    id: u64,
    caller_key: String,
    caller_display: String,
    priority: Priority,
    started_at: Instant,
    large_prefill: bool,
}

struct WaiterEntry {
    id: u64,
    caller_key: String,
    caller_display: String,
    priority: Priority,
    suppress_size_log: bool,
    large_prefill: bool,
    enqueued_at: Instant,
    tx: oneshot::Sender<SlotGuard>,
}

struct CallerAgg {
    requests: u64,
    active: usize,
    ttft_sum_ms: f64,
    ttft_count: u64,
}

struct SchedulerState {
    next_id: u64,
    started_at: Instant,
    last_p0_at: Option<Instant>,
    active: Vec<ActiveLease>,
    /// Three strict-FIFO class queues (P0, P1, P2).
    q_p0: VecDeque<WaiterEntry>,
    q_p1: VecDeque<WaiterEntry>,
    q_p2: VecDeque<WaiterEntry>,
    ttft_samples_ms: VecDeque<f64>,
    wait_samples_ms: VecDeque<f64>,
    requests_total: u64,
    completed_ok: u64,
    errors_5xx: u64,
    upstream_errors: u64,
    rejected_429: u64,
    rejected_503: u64,
    wait_timeouts: u64,
    disconnects_while_queued: u64,
    disconnects_mid_stream: u64,
    bytes_out_total: u64,
    by_caller: HashMap<String, CallerAgg>,
}

impl SchedulerState {
    fn new() -> Self {
        Self {
            next_id: 1,
            started_at: Instant::now(),
            last_p0_at: None,
            active: Vec::new(),
            q_p0: VecDeque::new(),
            q_p1: VecDeque::new(),
            q_p2: VecDeque::new(),
            ttft_samples_ms: VecDeque::with_capacity(TTFT_RING_CAPACITY),
            wait_samples_ms: VecDeque::with_capacity(TTFT_RING_CAPACITY),
            requests_total: 0,
            completed_ok: 0,
            errors_5xx: 0,
            upstream_errors: 0,
            rejected_429: 0,
            rejected_503: 0,
            wait_timeouts: 0,
            disconnects_while_queued: 0,
            disconnects_mid_stream: 0,
            bytes_out_total: 0,
            by_caller: HashMap::new(),
        }
    }

    fn queue_mut(&mut self, p: Priority) -> &mut VecDeque<WaiterEntry> {
        match p {
            Priority::P0 => &mut self.q_p0,
            Priority::P1 => &mut self.q_p1,
            Priority::P2 => &mut self.q_p2,
        }
    }

    fn count_active(&self) -> (usize, usize, usize, usize, usize) {
        let mut p0 = 0;
        let mut p1 = 0;
        let mut p2 = 0;
        let mut large_total = 0;
        let mut large_non_p0 = 0;
        for a in &self.active {
            match a.priority {
                Priority::P0 => p0 += 1,
                Priority::P1 => p1 += 1,
                Priority::P2 => p2 += 1,
            }
            if a.large_prefill {
                large_total += 1;
                if a.priority != Priority::P0 {
                    large_non_p0 += 1;
                }
            }
        }
        (p0, p1, p2, large_total, large_non_p0)
    }

    fn count_queued(&self) -> PriorityCounts {
        PriorityCounts {
            p0: self.q_p0.len(),
            p1: self.q_p1.len(),
            p2: self.q_p2.len(),
        }
    }

    fn caller_bucket(&self, cfg: &GatewayConfig, label: &str) -> String {
        if self.by_caller.contains_key(label) || self.by_caller.len() < cfg.max_tracked_callers {
            label.to_string()
        } else {
            "other".to_string()
        }
    }

    fn effective_p2_cap(&self, cfg: &GatewayConfig, now: Instant, local_hour: u32) -> usize {
        let non_p0_ceiling = cfg.max_in_flight.saturating_sub(cfg.p0_reserved_lanes);
        let is_night = if cfg.night_start_hour <= cfg.night_end_hour {
            local_hour >= cfg.night_start_hour && local_hour < cfg.night_end_hour
        } else {
            local_hour >= cfg.night_start_hour || local_hour < cfg.night_end_hour
        };
        let p0_idle = match self.last_p0_at {
            None => now.duration_since(self.started_at).as_secs() >= cfg.p0_idle_burst_secs,
            Some(t) => now.duration_since(t).as_secs() >= cfg.p0_idle_burst_secs,
        };
        let raw = if is_night || p0_idle {
            cfg.p2_night_max_lanes
        } else {
            cfg.p2_day_max_lanes
        };
        raw.min(non_p0_ceiling)
    }

    fn can_admit(
        &self,
        cfg: &GatewayConfig,
        priority: Priority,
        large_prefill: bool,
        now: Instant,
        local_hour: u32,
    ) -> bool {
        if self.active.len() >= cfg.max_in_flight {
            return false;
        }
        let (_p0, p1, p2, large_total, large_non_p0) = self.count_active();
        if large_prefill {
            if large_total >= cfg.max_concurrent_large_prefills {
                return false;
            }
            if priority != Priority::P0
                && cfg.max_concurrent_large_prefills >= 2
                && cfg.p0_reserved_lanes > 0
            {
                let non_p0_large_cap = cfg.max_concurrent_large_prefills - 1;
                if large_non_p0 >= non_p0_large_cap {
                    return false;
                }
            }
        }
        let non_p0_ceiling = cfg.max_in_flight.saturating_sub(cfg.p0_reserved_lanes);
        match priority {
            Priority::P0 => true,
            Priority::P1 => {
                if cfg.max_in_flight > 1 && (p1 + p2) >= non_p0_ceiling {
                    return false;
                }
                p1 < cfg.p1_max_lanes
            }
            Priority::P2 => {
                if cfg.max_in_flight > 1 && (p1 + p2) >= non_p0_ceiling {
                    return false;
                }
                let cap = self.effective_p2_cap(cfg, now, local_hour);
                p2 < cap
            }
        }
    }

    fn push_sample(ring: &mut VecDeque<f64>, val: f64) {
        if ring.len() >= TTFT_RING_CAPACITY {
            ring.pop_front();
        }
        ring.push_back(val);
    }

    fn percentiles(ring: &VecDeque<f64>) -> LatencyPercentiles {
        let n = ring.len();
        if n == 0 {
            return LatencyPercentiles::default();
        }
        let mut sorted: Vec<f64> = ring.iter().copied().collect();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let idx = |pct: f64| -> f64 {
            let pos = ((n as f64 - 1.0) * pct).round() as usize;
            sorted[pos.min(n - 1)]
        };
        LatencyPercentiles {
            p50: (idx(0.50) * 10.0).round() / 10.0,
            p95: (idx(0.95) * 10.0).round() / 10.0,
            samples: n,
        }
    }
}

/// Shared priority admission controller.
pub struct AdmissionController {
    cfg: GatewayConfig,
    state: Mutex<SchedulerState>,
    hour_override: Mutex<Option<u32>>,
    log_sink: LogSink,
}

/// RAII slot guard carried inside the oneshot channel from the instant a lane is granted.
/// Dropping it anywhere (timeout, cancel, panic, mid-stream abort, normal EOF) releases the lane.
pub struct SlotGuard {
    ctrl: Arc<AdmissionController>,
    id: u64,
    caller_key: String,
    caller_display: String,
    priority: Priority,
    enqueued_at: Instant,
    granted_at: Instant,
    suppress_size_log: bool,
    released: bool,
}

impl SlotGuard {
    pub fn id(&self) -> u64 {
        self.id
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        self.ctrl.release_slot(self.id);
    }

    fn disarm(&mut self) {
        self.released = true;
    }
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// Removes a queued waiter immediately if the awaiting future is cancelled/dropped.
struct WaiterGuard {
    ctrl: Arc<AdmissionController>,
    id: u64,
    priority: Priority,
    settled: bool,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if !self.settled {
            self.ctrl.remove_waiter(self.id, self.priority, true);
        }
    }
}

#[derive(Debug)]
pub enum AcquireError {
    QueueFull {
        status: StatusCode,
        retry_after: u64,
    },
    Timeout {
        status: StatusCode,
        retry_after: u64,
    },
    ClientDisconnected,
}

impl AdmissionController {
    pub fn new(cfg: GatewayConfig, log_sink: Option<LogSink>) -> Arc<Self> {
        let mut normalized = cfg;
        normalized.normalize_secrets();
        let sink: LogSink = log_sink.unwrap_or_else(|| {
            Arc::new(|line: &str| {
                eprintln!("{line}");
            })
        });
        Arc::new(Self {
            cfg: normalized,
            state: Mutex::new(SchedulerState::new()),
            hour_override: Mutex::new(None),
            log_sink: sink,
        })
    }

    /// Override effective clock hour (useful for deterministic day/night tests).
    pub fn set_hour_override(&self, hour: Option<u32>) {
        *self
            .hour_override
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = hour;
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, SchedulerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn current_hour(&self) -> u32 {
        if let Some(h) = *self
            .hour_override
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return h;
        }
        let utc_hour = Utc::now().hour() as i32;
        (utc_hour + self.cfg.tz_offset_hours).rem_euclid(24) as u32
    }

    pub fn config(&self) -> &GatewayConfig {
        &self.cfg
    }

    pub fn log_event(
        &self,
        caller: &str,
        prio: Priority,
        status: u16,
        outcome: &str,
        detail: &str,
    ) {
        let ts = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let line = if detail.is_empty() {
            format!(
                "{ts} gateway={} caller={caller} prio={prio} status={status} outcome={outcome}",
                self.cfg.name
            )
        } else {
            format!(
                "{ts} gateway={} caller={caller} prio={prio} status={status} outcome={outcome} {detail}",
                self.cfg.name
            )
        };
        (self.log_sink)(&line);
    }

    /// Called periodically by the gateway ticker so time-based P2 cap increases wake queued waiters.
    pub fn tick_dispatch(self: &Arc<Self>) {
        let mut st = self.lock_state();
        self.dispatch_locked(&mut st);
    }

    /// Clear the `large_prefill` flag as soon as the first response byte arrives (decode begins).
    pub fn mark_prefill_done(self: &Arc<Self>, id: u64) {
        let mut st = self.lock_state();
        if let Some(lease) = st.active.iter_mut().find(|a| a.id == id) {
            if lease.large_prefill {
                lease.large_prefill = false;
                self.dispatch_locked(&mut st);
            }
        }
    }

    pub fn stats(&self) -> GatewayStats {
        let now = Instant::now();
        let hour = self.current_hour();
        let st = self.lock_state();
        let (p0, p1, p2, active_large, _) = st.count_active();
        let queued = st.count_queued();
        let active_callers = st
            .active
            .iter()
            .map(|a| ActiveSlotInfo {
                caller: a.caller_display.clone(),
                priority: a.priority,
                elapsed_ms: now.duration_since(a.started_at).as_millis() as u64,
                large_prefill: a.large_prefill,
            })
            .collect();
        let by_caller = st
            .by_caller
            .iter()
            .map(|(k, v)| {
                let avg = if v.ttft_count > 0 {
                    ((v.ttft_sum_ms / v.ttft_count as f64) * 10.0).round() / 10.0
                } else {
                    0.0
                };
                (
                    k.clone(),
                    CallerTotals {
                        requests: v.requests,
                        active: v.active,
                        avg_ttft_ms: avg,
                    },
                )
            })
            .collect();
        GatewayStats {
            gateway_name: self.cfg.name.clone(),
            upstream: self.cfg.upstream.clone(),
            uptime_secs: now.duration_since(st.started_at).as_secs(),
            max_in_flight: self.cfg.max_in_flight,
            p0_reserved_lanes: self.cfg.p0_reserved_lanes,
            effective_p2_cap: st.effective_p2_cap(&self.cfg, now, hour),
            active_total: st.active.len(),
            active_by_priority: PriorityCounts { p0, p1, p2 },
            active_large_prefills: active_large,
            queued_total: queued.p0 + queued.p1 + queued.p2,
            queued_by_priority: queued,
            active_callers,
            totals: GatewayTotals {
                requests_total: st.requests_total,
                completed_ok: st.completed_ok,
                errors_5xx: st.errors_5xx,
                upstream_errors: st.upstream_errors,
                rejected_429: st.rejected_429,
                rejected_503: st.rejected_503,
                wait_timeouts: st.wait_timeouts,
                disconnects_while_queued: st.disconnects_while_queued,
                disconnects_mid_stream: st.disconnects_mid_stream,
                bytes_out_total: st.bytes_out_total,
                by_caller,
            },
            ttft_ms: SchedulerState::percentiles(&st.ttft_samples_ms),
            wait_ms: SchedulerState::percentiles(&st.wait_samples_ms),
            last_p0_activity_secs_ago: st.last_p0_at.map(|t| now.duration_since(t).as_secs()),
        }
    }

    pub async fn acquire(
        self: &Arc<Self>,
        caller: &CallerIdentity,
        large_prefill: bool,
    ) -> Result<SlotGuard, AcquireError> {
        self.acquire_with_peer_fd(caller, large_prefill, None).await
    }

    /// Single unified admission path: push to class FIFO queue, immediately dispatch, then await
    /// with atomic timeout/disconnect handling (zero lane leaks, zero same-class bypass).
    async fn acquire_with_peer_fd(
        self: &Arc<Self>,
        caller: &CallerIdentity,
        large_prefill: bool,
        peer_fd: Option<RawFd>,
    ) -> Result<SlotGuard, AcquireError> {
        let now = Instant::now();
        let (waiter_id, mut rx) = {
            let mut st = self.lock_state();
            st.requests_total += 1;
            if caller.priority == Priority::P0 {
                st.last_p0_at = Some(now);
            }
            let caller_key = st.caller_bucket(&self.cfg, &caller.label);
            let entry = st.by_caller.entry(caller_key.clone()).or_insert(CallerAgg {
                requests: 0,
                active: 0,
                ttft_sum_ms: 0.0,
                ttft_count: 0,
            });
            entry.requests += 1;

            let q_len = st.queue_mut(caller.priority).len();
            if q_len >= self.cfg.queue_caps.for_priority(caller.priority) {
                let status = if caller.priority == Priority::P0 {
                    st.rejected_503 += 1;
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    st.rejected_429 += 1;
                    StatusCode::TOO_MANY_REQUESTS
                };
                return Err(AcquireError::QueueFull {
                    status,
                    retry_after: self.cfg.retry_after_secs.for_priority(caller.priority),
                });
            }

            let id = st.next_id;
            st.next_id += 1;
            let (tx, rx) = oneshot::channel();
            st.queue_mut(caller.priority).push_back(WaiterEntry {
                id,
                caller_key,
                caller_display: caller.label.clone(),
                priority: caller.priority,
                suppress_size_log: caller.suppress_size_log,
                large_prefill,
                enqueued_at: now,
                tx,
            });
            self.dispatch_locked(&mut st);
            (id, rx)
        };

        if let Ok(guard) = rx.try_recv() {
            return Ok(guard);
        }

        let mut waiter_guard = WaiterGuard {
            ctrl: Arc::clone(self),
            id: waiter_id,
            priority: caller.priority,
            settled: false,
        };

        let timeout_dur =
            Duration::from_secs(self.cfg.wait_timeouts_secs.for_priority(caller.priority));
        let deadline = tokio::time::sleep(timeout_dur);
        tokio::pin!(deadline);

        let mut poll_tick = tokio::time::interval(Duration::from_millis(25));
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;
                res = &mut rx => {
                    waiter_guard.settled = true;
                    return match res {
                        Ok(guard) => Ok(guard),
                        Err(_) => Err(AcquireError::Timeout {
                            status: StatusCode::SERVICE_UNAVAILABLE,
                            retry_after: self.cfg.retry_after_secs.for_priority(caller.priority),
                        }),
                    };
                }
                _ = &mut deadline => {
                    waiter_guard.settled = true;
                    let removed = self.remove_waiter(waiter_id, caller.priority, false);
                    if !removed {
                        if let Ok(guard) = rx.try_recv() {
                            return Ok(guard);
                        }
                    }
                    let mut st = self.lock_state();
                    st.wait_timeouts += 1;
                    let status = if caller.priority == Priority::P0 {
                        st.rejected_503 += 1;
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        st.rejected_429 += 1;
                        StatusCode::TOO_MANY_REQUESTS
                    };
                    return Err(AcquireError::Timeout {
                        status,
                        retry_after: self.cfg.retry_after_secs.for_priority(caller.priority),
                    });
                }
                _ = poll_tick.tick(), if peer_fd.is_some() => {
                    if let Some(fd) = peer_fd {
                        if peer_socket_closed(fd) {
                            waiter_guard.settled = true;
                            let removed = self.remove_waiter(waiter_id, caller.priority, true);
                            if !removed {
                                drop(rx);
                                let mut st = self.lock_state();
                                st.disconnects_while_queued += 1;
                            }
                            return Err(AcquireError::ClientDisconnected);
                        }
                    }
                }
            }
        }
    }

    fn remove_waiter(&self, id: u64, priority: Priority, count_disconnect: bool) -> bool {
        let mut st = self.lock_state();
        let q = st.queue_mut(priority);
        let before = q.len();
        q.retain(|w| w.id != id);
        let removed = q.len() < before;
        if removed && count_disconnect {
            st.disconnects_while_queued += 1;
        }
        removed
    }

    fn release_slot(self: &Arc<Self>, id: u64) {
        let mut st = self.lock_state();
        if let Some(pos) = st.active.iter().position(|a| a.id == id) {
            let removed = st.active.remove(pos);
            if let Some(c) = st.by_caller.get_mut(&removed.caller_key) {
                c.active = c.active.saturating_sub(1);
            }
            if removed.priority == Priority::P0 {
                st.last_p0_at = Some(Instant::now());
            }
        }
        self.dispatch_locked(&mut st);
    }

    fn dispatch_locked(self: &Arc<Self>, st: &mut SchedulerState) {
        let now = Instant::now();
        let hour = self.current_hour();

        for prio in [Priority::P0, Priority::P1, Priority::P2] {
            let mut idx = 0;
            while idx < st.queue_mut(prio).len() {
                if st.queue_mut(prio)[idx].tx.is_closed() {
                    st.queue_mut(prio).remove(idx);
                    st.disconnects_while_queued += 1;
                    continue;
                }
                let large = st.queue_mut(prio)[idx].large_prefill;
                if st.can_admit(&self.cfg, prio, large, now, hour) {
                    let waiter = st.queue_mut(prio).remove(idx).expect("checked index");
                    let guard = SlotGuard {
                        ctrl: Arc::clone(self),
                        id: waiter.id,
                        caller_key: waiter.caller_key.clone(),
                        caller_display: waiter.caller_display.clone(),
                        priority: waiter.priority,
                        enqueued_at: waiter.enqueued_at,
                        granted_at: now,
                        suppress_size_log: waiter.suppress_size_log,
                        released: false,
                    };
                    match waiter.tx.send(guard) {
                        Ok(()) => {
                            if waiter.priority == Priority::P0 {
                                st.last_p0_at = Some(now);
                            }
                            st.active.push(ActiveLease {
                                id: waiter.id,
                                caller_key: waiter.caller_key.clone(),
                                caller_display: waiter.caller_display,
                                priority: waiter.priority,
                                started_at: now,
                                large_prefill: waiter.large_prefill,
                            });
                            if let Some(c) = st.by_caller.get_mut(&waiter.caller_key) {
                                c.active += 1;
                            }
                        }
                        Err(mut returned_guard) => {
                            returned_guard.disarm();
                            st.disconnects_while_queued += 1;
                        }
                    }
                } else if !large {
                    break;
                } else {
                    idx += 1;
                }
            }
        }
    }

    fn record_completion(
        &self,
        caller_key: &str,
        status: u16,
        wait_ms: f64,
        ttft_ms: Option<f64>,
        bytes_out: u64,
        outcome: StreamOutcome,
    ) {
        let mut st = self.lock_state();
        st.bytes_out_total = st.bytes_out_total.saturating_add(bytes_out);
        SchedulerState::push_sample(&mut st.wait_samples_ms, wait_ms);
        if let Some(t) = ttft_ms {
            SchedulerState::push_sample(&mut st.ttft_samples_ms, t);
            if let Some(c) = st.by_caller.get_mut(caller_key) {
                c.ttft_sum_ms += t;
                c.ttft_count += 1;
            }
        }
        match outcome {
            StreamOutcome::ClientDrop => st.disconnects_mid_stream += 1,
            StreamOutcome::UpstreamError => {
                st.upstream_errors += 1;
                st.errors_5xx += 1;
            }
            StreamOutcome::Ok => {
                if status >= 500 {
                    st.errors_5xx += 1;
                } else {
                    st.completed_ok += 1;
                }
            }
        }
    }
}

/// Detect peer TCP close/RST while queued without reading or buffering any request body bytes.
#[cfg(target_os = "macos")]
fn peer_socket_closed(fd: RawFd) -> bool {
    unsafe {
        let kq = libc::kqueue();
        if kq < 0 {
            return false;
        }
        let change = libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let mut ev: libc::kevent = std::mem::zeroed();
        let ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let n = libc::kevent(kq, &change, 1, &mut ev, 1, &ts);
        libc::close(kq);
        n > 0 && (ev.flags & libc::EV_EOF) != 0
    }
}

#[cfg(target_os = "linux")]
fn peer_socket_closed(fd: RawFd) -> bool {
    unsafe {
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR,
            revents: 0,
        };
        let n = libc::poll(&mut pfd, 1, 0);
        n > 0 && (pfd.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR)) != 0
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn peer_socket_closed(_fd: RawFd) -> bool {
    false
}

/// Zero-copy SSE streaming response body that enforces idle timeouts, clears `large_prefill`
/// on first byte, and tracks metadata without ever buffering or inspecting payload bytes.
pub struct TrackedBody {
    inner: Incoming,
    guard: Option<SlotGuard>,
    status: u16,
    req_bytes: Option<u64>,
    resp_bytes: u64,
    first_byte_at: Option<Instant>,
    idle_timeout: Duration,
    idle_sleep: Pin<Box<tokio::time::Sleep>>,
    finished: bool,
}

impl TrackedBody {
    fn finalize(&mut self, outcome: StreamOutcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(mut guard) = self.guard.take() {
            let now = Instant::now();
            let wait_ms = guard
                .granted_at
                .duration_since(guard.enqueued_at)
                .as_secs_f64()
                * 1000.0;
            let ttft_ms = self
                .first_byte_at
                .map(|t| t.duration_since(guard.granted_at).as_secs_f64() * 1000.0);
            let total_ms = now.duration_since(guard.enqueued_at).as_millis() as u64;

            guard.ctrl.record_completion(
                &guard.caller_key,
                self.status,
                wait_ms,
                ttft_ms,
                self.resp_bytes,
                outcome,
            );

            let ttft_str = ttft_ms
                .map(|v| format!("{v:.1}"))
                .unwrap_or_else(|| "-".to_string());
            let size_part = if guard.suppress_size_log {
                String::new()
            } else {
                format!(
                    " req_bytes={} resp_bytes={}",
                    self.req_bytes
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".to_string()),
                    self.resp_bytes
                )
            };
            let detail =
                format!("wait_ms={wait_ms:.1} ttft_ms={ttft_str} total_ms={total_ms}{size_part}");
            guard.ctrl.log_event(
                &guard.caller_display,
                guard.priority,
                self.status,
                outcome.as_str(),
                &detail,
            );
            guard.release();
        }
    }
}

impl Body for TrackedBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Pending => {
                if self.idle_sleep.as_mut().poll(cx).is_ready() {
                    self.finalize(StreamOutcome::UpstreamError);
                    return Poll::Ready(Some(Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "upstream stream idle timeout",
                    )))));
                }
                Poll::Pending
            }
            Poll::Ready(Some(Ok(frame))) => {
                let next_deadline = tokio::time::Instant::now() + self.idle_timeout;
                self.idle_sleep.as_mut().reset(next_deadline);
                if let Some(data) = frame.data_ref() {
                    if !data.is_empty() {
                        if self.first_byte_at.is_none() {
                            self.first_byte_at = Some(Instant::now());
                            if let Some(g) = &self.guard {
                                g.ctrl.mark_prefill_done(g.id);
                            }
                        }
                        self.resp_bytes = self.resp_bytes.saturating_add(data.len() as u64);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.finalize(StreamOutcome::UpstreamError);
                Poll::Ready(Some(Err(Box::new(err))))
            }
            Poll::Ready(None) => {
                self.finalize(StreamOutcome::Ok);
                Poll::Ready(None)
            }
        }
    }
}

impl Drop for TrackedBody {
    fn drop(&mut self) {
        if !self.finished {
            self.finalize(StreamOutcome::ClientDrop);
        }
    }
}

pub enum GatewayBody {
    Streaming(TrackedBody),
    Passthrough(Incoming),
    Static(Full<Bytes>),
}

impl Body for GatewayBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            GatewayBody::Streaming(b) => Pin::new(b).poll_frame(cx),
            GatewayBody::Passthrough(b) => match Pin::new(b).poll_frame(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(Ok(f))) => Poll::Ready(Some(Ok(f))),
                Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(Box::new(e)))),
                Poll::Ready(None) => Poll::Ready(None),
            },
            GatewayBody::Static(b) => match Pin::new(b).poll_frame(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(Ok(f))) => Poll::Ready(Some(Ok(f))),
                Poll::Ready(Some(Err(never))) => match never {},
                Poll::Ready(None) => Poll::Ready(None),
            },
        }
    }
}

fn json_response(
    status: StatusCode,
    body: String,
    retry_after: Option<u64>,
) -> Response<GatewayBody> {
    let mut builder = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json");
    if let Some(sec) = retry_after {
        builder = builder.header(RETRY_AFTER, sec.to_string());
    }
    builder
        .body(GatewayBody::Static(Full::new(Bytes::from(body))))
        .expect("static response build failed")
}

fn is_bypass_metadata_path(method: &Method, path: &str) -> bool {
    if *method != Method::GET {
        return false;
    }
    let clean = path.trim_end_matches('/');
    matches!(clean, "/health" | "/metrics" | "/v1/models")
}

fn build_upstream_uri(base: &str, path_and_query: &str) -> Result<Uri, String> {
    let trimmed = base.trim_end_matches('/');
    let full = format!("{trimmed}{path_and_query}");
    full.parse::<Uri>()
        .map_err(|e| format!("invalid upstream URI '{full}': {e}"))
}

/// RFC 7230 §6.1 hop-by-hop header stripping on both request and response paths,
/// including `Proxy-Connection` and any headers nominated inside `Connection:`.
pub fn strip_hop_by_hop_headers(headers: &mut HeaderMap, strip_keel_headers: bool) {
    let mut nominated: Vec<HeaderName> = Vec::new();
    for val in headers.get_all(CONNECTION) {
        if let Ok(s) = val.to_str() {
            for token in s.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                if let Ok(name) = HeaderName::from_bytes(token.as_bytes()) {
                    nominated.push(name);
                }
            }
        }
    }
    for name in nominated {
        headers.remove(&name);
    }
    const HOP: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    ];
    for name in HOP {
        headers.remove(*name);
    }
    if strip_keel_headers {
        headers.remove("x-keel-caller");
        headers.remove("x-keel-priority");
        headers.remove("x-fleet-caller");
        headers.remove("x-fleet-priority");
    }
}

async fn handle_request(
    req: Request<Incoming>,
    peer_ip: IpAddr,
    peer_fd: RawFd,
    listener: Arc<ListenerConfig>,
    ctrl: Arc<AdmissionController>,
    client: Client<HttpConnector, Incoming>,
) -> Result<Response<GatewayBody>, hyper::Error> {
    let path = req.uri().path();
    let method = req.method().clone();
    let clean_path = path.trim_end_matches('/');

    // Local metadata stats endpoint (restricted to allowlisted IPs; zero slot consumed).
    if method == Method::GET && matches!(clean_path, "/keel/stats" | "/fleet/stats") {
        if !ctrl.cfg.is_stats_allowed(peer_ip) {
            return Ok(json_response(
                StatusCode::FORBIDDEN,
                r#"{"error":"stats endpoint restricted"}"#.to_string(),
                None,
            ));
        }
        let stats = ctrl.stats();
        let body = serde_json::to_string_pretty(&stats).unwrap_or_else(|_| "{}".to_string());
        return Ok(json_response(StatusCode::OK, body, None));
    }
    if method == Method::GET && matches!(clean_path, "/keel/healthz" | "/fleet/healthz") {
        return Ok(json_response(
            StatusCode::OK,
            r#"{"status":"ok"}"#.to_string(),
            None,
        ));
    }

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/")
        .to_string();

    let upstream_uri = match build_upstream_uri(&ctrl.cfg.upstream, &path_and_query) {
        Ok(u) => u,
        Err(_) => {
            return Ok(json_response(
                StatusCode::BAD_GATEWAY,
                r#"{"error":"invalid upstream configuration"}"#.to_string(),
                None,
            ));
        }
    };

    // Read-only health/metrics/models bypass compute slot admission so telemetry never stalls.
    if is_bypass_metadata_path(&method, path) {
        let (mut parts, body) = req.into_parts();
        parts.uri = upstream_uri.clone();
        strip_hop_by_hop_headers(&mut parts.headers, true);
        if let Some(authority) = upstream_uri.authority() {
            if let Ok(val) = HeaderValue::from_str(authority.as_str()) {
                parts.headers.insert(HOST, val);
            }
        }
        let upstream_req = Request::from_parts(parts, body);
        let bypass_timeout = Duration::from_secs(ctrl.cfg.connect_timeout_secs.max(5));
        return match tokio::time::timeout(bypass_timeout, client.request(upstream_req)).await {
            Ok(Ok(resp)) => {
                let (mut rparts, rbody) = resp.into_parts();
                strip_hop_by_hop_headers(&mut rparts.headers, false);
                Ok(Response::from_parts(
                    rparts,
                    GatewayBody::Passthrough(rbody),
                ))
            }
            Ok(Err(_)) | Err(_) => Ok(json_response(
                StatusCode::BAD_GATEWAY,
                r#"{"error":"upstream unreachable"}"#.to_string(),
                Some(2),
            )),
        };
    }

    // Extract strictly non-content metadata headers before moving request body untouched.
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let x_caller = req
        .headers()
        .get(HeaderName::from_static("x-keel-caller"))
        .or_else(|| req.headers().get(HeaderName::from_static("x-fleet-caller")))
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let x_priority = req
        .headers()
        .get(HeaderName::from_static("x-keel-priority"))
        .or_else(|| {
            req.headers()
                .get(HeaderName::from_static("x-fleet-priority"))
        })
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let content_length = req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let caller = ctrl.cfg.resolve_caller(
        peer_ip,
        &listener,
        auth_header.as_deref(),
        x_caller.as_deref(),
        x_priority.as_deref(),
    );
    let is_mutating = matches!(method, Method::POST | Method::PUT | Method::PATCH);
    let large_prefill = match content_length {
        Some(len) => len >= ctrl.cfg.large_prefill_bytes,
        None => is_mutating && ctrl.cfg.treat_chunked_as_large,
    };

    // Acquire priority slot (with live TCP disconnect watching for arbitrary body sizes).
    let guard = match ctrl
        .acquire_with_peer_fd(&caller, large_prefill, Some(peer_fd))
        .await
    {
        Ok(g) => g,
        Err(AcquireError::ClientDisconnected) => {
            ctrl.log_event(
                &caller.label,
                caller.priority,
                499,
                "client_drop_queued",
                "",
            );
            return Ok(json_response(
                StatusCode::REQUEST_TIMEOUT,
                r#"{"error":"client disconnected while queued"}"#.to_string(),
                None,
            ));
        }
        Err(AcquireError::QueueFull {
            status,
            retry_after,
        }) => {
            ctrl.log_event(
                &caller.label,
                caller.priority,
                status.as_u16(),
                "queue_full",
                &format!("retry_after={retry_after}"),
            );
            let body = format!(
                r#"{{"error":"keel gateway busy","priority":"{}","retry_after_secs":{}}}"#,
                caller.priority, retry_after
            );
            return Ok(json_response(status, body, Some(retry_after)));
        }
        Err(AcquireError::Timeout {
            status,
            retry_after,
        }) => {
            ctrl.log_event(
                &caller.label,
                caller.priority,
                status.as_u16(),
                "wait_timeout",
                &format!("retry_after={retry_after}"),
            );
            let body = format!(
                r#"{{"error":"keel gateway wait timeout","priority":"{}","retry_after_secs":{}}}"#,
                caller.priority, retry_after
            );
            return Ok(json_response(status, body, Some(retry_after)));
        }
    };

    // Forward streaming request body directly to upstream without buffering or inspecting.
    let (mut parts, body) = req.into_parts();
    parts.uri = upstream_uri.clone();
    strip_hop_by_hop_headers(&mut parts.headers, true);
    if let Some(authority) = upstream_uri.authority() {
        if let Ok(val) = HeaderValue::from_str(authority.as_str()) {
            parts.headers.insert(HOST, val);
        }
    }
    let upstream_req = Request::from_parts(parts, body);
    let header_timeout = Duration::from_secs(ctrl.cfg.upstream_header_timeout_secs);

    match tokio::time::timeout(header_timeout, client.request(upstream_req)).await {
        Ok(Ok(resp)) => {
            let status = resp.status().as_u16();
            let (mut rparts, rbody) = resp.into_parts();
            strip_hop_by_hop_headers(&mut rparts.headers, false);
            let idle_timeout = Duration::from_secs(ctrl.cfg.upstream_idle_timeout_secs);
            let tracked = TrackedBody {
                inner: rbody,
                guard: Some(guard),
                status,
                req_bytes: content_length,
                resp_bytes: 0,
                first_byte_at: None,
                idle_timeout,
                idle_sleep: Box::pin(tokio::time::sleep(idle_timeout)),
                finished: false,
            };
            Ok(Response::from_parts(
                rparts,
                GatewayBody::Streaming(tracked),
            ))
        }
        Ok(Err(_)) => {
            let wait_ms = guard
                .granted_at
                .duration_since(guard.enqueued_at)
                .as_secs_f64()
                * 1000.0;
            let total_ms = Instant::now().duration_since(guard.enqueued_at).as_millis() as u64;
            ctrl.record_completion(
                &guard.caller_key,
                502,
                wait_ms,
                None,
                0,
                StreamOutcome::UpstreamError,
            );
            ctrl.log_event(
                &guard.caller_display,
                guard.priority,
                502,
                "upstream_error",
                &format!("wait_ms={wait_ms:.1} total_ms={total_ms}"),
            );
            drop(guard);
            Ok(json_response(
                StatusCode::BAD_GATEWAY,
                r#"{"error":"upstream connection failed"}"#.to_string(),
                Some(2),
            ))
        }
        Err(_) => {
            let wait_ms = guard
                .granted_at
                .duration_since(guard.enqueued_at)
                .as_secs_f64()
                * 1000.0;
            let total_ms = Instant::now().duration_since(guard.enqueued_at).as_millis() as u64;
            ctrl.record_completion(
                &guard.caller_key,
                504,
                wait_ms,
                None,
                0,
                StreamOutcome::UpstreamError,
            );
            ctrl.log_event(
                &guard.caller_display,
                guard.priority,
                504,
                "upstream_timeout",
                &format!("wait_ms={wait_ms:.1} total_ms={total_ms}"),
            );
            drop(guard);
            Ok(json_response(
                StatusCode::GATEWAY_TIMEOUT,
                r#"{"error":"upstream response header timeout"}"#.to_string(),
                Some(5),
            ))
        }
    }
}

/// Handle to a running gateway (used by CLI and integration tests).
pub struct RunningGateway {
    pub bound_addrs: Vec<SocketAddr>,
    pub controller: Arc<AdmissionController>,
    shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningGateway {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        for h in self.handles.drain(..) {
            let _ = tokio::time::timeout(Duration::from_secs(16), h).await;
        }
    }
}

/// Bind and start all configured listeners on one shared `AdmissionController`.
pub async fn start_gateway(ctrl: Arc<AdmissionController>) -> Result<RunningGateway, String> {
    start_gateway_with_tick(ctrl, Duration::from_secs(5)).await
}

pub async fn start_gateway_with_tick(
    ctrl: Arc<AdmissionController>,
    dispatch_tick_interval: Duration,
) -> Result<RunningGateway, String> {
    if ctrl.cfg.listeners.is_empty() {
        return Err("gateway requires at least one listener".to_string());
    }

    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    connector.set_connect_timeout(Some(Duration::from_secs(ctrl.cfg.connect_timeout_secs)));
    let client: Client<HttpConnector, Incoming> = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(30))
        .build(connector);

    let conn_limit = Arc::new(Semaphore::new(ctrl.cfg.max_connections.max(16)));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut bound_addrs = Vec::new();
    let mut handles = Vec::new();

    {
        let ctrl_t = Arc::clone(&ctrl);
        let mut rx_t = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(dispatch_tick_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = rx_t.changed() => {
                        if *rx_t.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        ctrl_t.tick_dispatch();
                    }
                }
            }
        }));
    }

    for listener_cfg in ctrl.cfg.listeners.clone() {
        let tcp = TcpListener::bind(&listener_cfg.bind)
            .await
            .map_err(|e| format!("failed binding {}: {e}", listener_cfg.bind))?;
        let local_addr = tcp
            .local_addr()
            .map_err(|e| format!("failed reading local addr: {e}"))?;
        bound_addrs.push(local_addr);

        let lcfg = Arc::new(listener_cfg);
        let ctrl_c = Arc::clone(&ctrl);
        let client_c = client.clone();
        let sem_c = Arc::clone(&conn_limit);
        let mut rx = shutdown_rx.clone();

        let handle = tokio::spawn(async move {
            let graceful = GracefulShutdown::new();
            loop {
                tokio::select! {
                    _ = rx.changed() => {
                        if *rx.borrow() {
                            break;
                        }
                    }
                    accepted = tcp.accept() => {
                        let (stream, peer) = match accepted {
                            Ok(v) => v,
                            Err(_) => {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                continue;
                            }
                        };
                        let Ok(conn_permit) = Arc::clone(&sem_c).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let peer_fd = stream.as_raw_fd();
                        #[cfg(target_os = "linux")]
                        unsafe {
                            let rcvbuf: libc::c_int = 512 * 1024;
                            libc::setsockopt(
                                peer_fd,
                                libc::SOL_SOCKET,
                                libc::SO_RCVBUF,
                                (&rcvbuf as *const libc::c_int).cast(),
                                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                            );
                        }
                        let io = TokioIo::new(stream);
                        let lcfg_req = Arc::clone(&lcfg);
                        let ctrl_req = Arc::clone(&ctrl_c);
                        let client_req = client_c.clone();
                        let hdr_timeout = Duration::from_secs(ctrl_c.cfg.header_read_timeout_secs);

                        let svc = service_fn(move |req| {
                            handle_request(
                                req,
                                peer.ip(),
                                peer_fd,
                                Arc::clone(&lcfg_req),
                                Arc::clone(&ctrl_req),
                                client_req.clone(),
                            )
                        });
                        let conn = http1::Builder::new()
                            .timer(TokioTimer::new())
                            .header_read_timeout(hdr_timeout)
                            .keep_alive(true)
                            .serve_connection(io, svc);
                        let fut = graceful.watch(conn);
                        tokio::spawn(async move {
                            let _ = fut.await;
                            drop(conn_permit);
                        });
                    }
                }
            }
            let _ = tokio::time::timeout(Duration::from_secs(15), graceful.shutdown()).await;
        });
        handles.push(handle);
    }

    Ok(RunningGateway {
        bound_addrs,
        controller: ctrl,
        shutdown_tx: Some(shutdown_tx),
        handles,
    })
}

/// Run gateway until SIGINT/SIGTERM with graceful drain.
pub async fn run_gateway_cli(cfg: GatewayConfig) -> Result<(), String> {
    let ctrl = AdmissionController::new(cfg, None);
    let running = start_gateway(ctrl).await?;
    let addrs: Vec<String> = running.bound_addrs.iter().map(|a| a.to_string()).collect();
    eprintln!(
        "[keel gateway] {} listening on [{}] -> {} (max_slots={}, p0_reserved={}, tz=UTC{:+})",
        running.controller.cfg.name,
        addrs.join(", "),
        running.controller.cfg.upstream,
        running.controller.cfg.max_in_flight,
        running.controller.cfg.p0_reserved_lanes,
        running.controller.cfg.tz_offset_hours,
    );

    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|e| format!("signal handler error: {e}"))?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }

    eprintln!("[keel gateway] draining active streams and shutting down gracefully");
    running.shutdown().await;
    Ok(())
}
