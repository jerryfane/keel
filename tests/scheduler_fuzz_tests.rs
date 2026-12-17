//! Seeded, deterministic crash-simulator fuzz suite for the pure scheduler core.
//!
//! A zero-external-dependency xorshift64* PRNG drives a full environment simulation
//! around `scheduler::decide`: heterogeneous clusters (one Apple Silicon Mac node plus
//! two to three remote Linux/NVIDIA GPU nodes), randomized hostile fault injection at
//! every tick (SIGKILL owner crashes, lease TTL expiry, SSH/network partitions, orphaned
//! remote scopes, external/manual GPU jobs, pause-window flapping and boundary races,
//! legacy pure-FIFO `gpu-lock` tickets and kernel flocks, P2->P1 priority aging, and live
//! free-RAM pressure), followed by a fault-free drain phase.
//!
//! Seven hard invariants are asserted on every tick of every scenario:
//!   1. GPU mutual exclusion (never two exclusive, never exclusive+shared on one target)
//!   2. RAM budget integrity (declared cap + live-free check per grant)
//!   3. Gang atomicity and zero deadlock (all-or-nothing multi-target grants)
//!   4. Fail-closed remote fencing (unreachable/fenced targets never granted)
//!   5. External/manual GPU protection (zero GPU grants while externally busy)
//!   6. Pause-window enforcement (no admission when closed/short; early close stops leases)
//!   7. Zero lost jobs (exactly one terminal decision per queued job per tick; every valid
//!      job is granted after faults clear, impossible jobs die with a deterministic fatal)
//!
//! Every failure prints the exact scenario seed. Reproduce one seed verbosely with:
//!   KEEL_FUZZ_SEED=<seed> cargo test --test scheduler_fuzz_tests fuzz_single_seed_repro -- --nocapture
//!
//! Note on scope: `no_preflight` requests are an explicit operator override that skips
//! preflight admission checks (reachability, external/manual GPU, pause window). Production
//! idealizes those fields out of the snapshot for such requests (see `build_target_node_state`),
//! so invariants 4c/5/6 are asserted for preflight-enabled requests, while remote fencing
//! (invariant 4a/4b) applies unconditionally because the scheduler enforces it before the
//! `no_preflight` branch.

use keel::config::Priority;
use keel::scheduler::{
    decide, Action, ActiveLease, ClusterSnapshot, DeferReason, FatalReason, FenceReason, GpuMode,
    NodeState, PauseWindowState, QueuedRequest, RemoteFence, RemoteScopeSnapshot,
    PAUSE_WINDOW_MIN_REMAINING_SECS, PAUSE_WINDOW_STOP_BUFFER_SECS,
};
use std::collections::BTreeMap;

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64* + splitmix64 seed derivation). No crates.
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // Never zero (xorshift degenerates); stir the seed once.
        Rng(splitmix64(seed) | 1)
    }
    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    #[inline]
    fn below(&mut self, n: u64) -> u64 {
        debug_assert!(n > 0);
        self.next_u64() % n
    }
    #[inline]
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    #[inline]
    fn range(&mut self, lo: u64, hi_incl: u64) -> u64 {
        lo + self.below(hi_incl - lo + 1)
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn scenario_seed(master: u64, index: u64) -> u64 {
    splitmix64(master.wrapping_add(index.wrapping_mul(0xD1B5_4A32_D192_ED03)))
}

// ---------------------------------------------------------------------------
// Environment truth model
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct SimNode {
    name: String,
    is_remote: bool,
    total: f64,
    margin: f64,
    baseline: f64,
    wired_cap: Option<f64>,
    free_avail: f64,
    window_configured: bool,
    window_open: bool,
    window_until: Option<u64>,
    reachable: bool,
    unreachable_ticks: u8,
    ext_busy: bool,
    ext_ticks: u8,
    legacy_excl: bool,
    legacy_shared: bool,
    legacy_ticks: u8,
    telemetry_ok: bool,
    telemetry_bad_ticks: u8,
}

struct SimScope {
    host: String,
    unit: String,
    orphaned: bool,
    reaping: u8, // >0: reap in progress, ticks left until scope verified dead
}

struct SimLease {
    lease_id: String,
    ticket: Option<String>,
    targets: Vec<String>,
    owner: String,
    priority: Priority,
    gpu_mode: GpuMode,
    ram_gb: f64,
    interruptible: bool,
    started_at: u64,
    remaining: i64,
    max_until: Option<u64>,
    owner_alive: bool,
    stopping: u8,        // >0: stop/yield signal honored, ticks left until gone
    dead_ticks: u8,      // owner dead: ticks left until the local lease file vanishes
    split_entries: bool, // emulate production's per-target duplicate lease entries
    scope: Option<SimScope>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum JobKind {
    Valid,
    UnknownTarget,
    NegativeRam,
    EmptyTargets,
    ImpossibleRam,
}

impl JobKind {
    fn expect_fatal(self) -> bool {
        !matches!(self, JobKind::Valid)
    }
}

struct SimJob {
    req: QueuedRequest,
    kind: JobKind,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Granted,
    Fatal,
}

struct StandaloneFence {
    target: String,
    reason_lease: String,
    host: String,
    unit: String,
    corrupt: bool,
    ticks_left: u8,
}

#[derive(Default)]
struct Stats {
    scenarios: u64,
    ticks: u64,
    faults: u64,
    jobs: u64,
    grants: u64,
    defers: u64,
    fatals: u64,
    reaps: u64,
    stops: u64,
    yields: u64,
    promotes: u64,
    drain_ticks: u64,
}

impl Stats {
    fn merge(&mut self, o: &Stats) {
        self.scenarios += o.scenarios;
        self.ticks += o.ticks;
        self.faults += o.faults;
        self.jobs += o.jobs;
        self.grants += o.grants;
        self.defers += o.defers;
        self.fatals += o.fatals;
        self.reaps += o.reaps;
        self.stops += o.stops;
        self.yields += o.yields;
        self.promotes += o.promotes;
        self.drain_ticks += o.drain_ticks;
    }
}

// ---------------------------------------------------------------------------
// Simulator
// ---------------------------------------------------------------------------

struct Sim {
    seed: u64,
    rng: Rng,
    now: u64,
    tick: u64,
    nodes: Vec<SimNode>,
    leases: Vec<SimLease>,
    pending: Vec<SimJob>,
    fences: Vec<StandaloneFence>,
    outcomes: BTreeMap<String, Outcome>,
    jobs_minted: u64,
    seq: u64,
    verbose: bool,
    stats: Stats,
}

macro_rules! inv {
    ($cond:expr, $sim:expr, $snap:expr, $actions:expr, $($fmt:tt)*) => {
        if !$cond {
            panic!(
                "INVARIANT VIOLATION seed={} tick={} now={}: {}\nactions={:?}\nsnapshot_nodes={:?}\nqueued={:?}",
                $sim.seed, $sim.tick, $sim.now,
                format!($($fmt)*),
                $actions, $snap.nodes, $snap.queued,
            );
        }
    };
}

impl Sim {
    fn log(&mut self, msg: &str) {
        if self.verbose {
            println!(
                "[seed={} tick={} now={}] {}",
                self.seed, self.tick, self.now, msg
            );
        }
    }

    fn node_idx(&self, name: &str) -> usize {
        self.nodes
            .iter()
            .position(|n| n.name == name)
            .expect("node exists")
    }

    // -- scenario setup -----------------------------------------------------

    fn new(seed: u64, verbose: bool) -> Self {
        let mut rng = Rng::new(seed);
        let mut nodes = Vec::new();

        // Apple Silicon Mac node (local): unified memory, wired cap, big safety margin.
        let mac_total = *[(64.0f64), 96.0, 128.0].get(rng.below(3) as usize).unwrap();
        let mac_margin = *[16.0f64, 24.0, 8.0].get(rng.below(3) as usize).unwrap();
        let mac_baseline = *[0.0f64, 8.0, 16.0].get(rng.below(3) as usize).unwrap();
        let wired = if rng.chance(70) {
            Some(mac_total * 0.75)
        } else {
            None
        };
        nodes.push(SimNode {
            name: "mac-a".into(),
            is_remote: false,
            total: mac_total,
            margin: mac_margin,
            baseline: mac_baseline,
            wired_cap: wired,
            free_avail: mac_total - mac_baseline,
            window_configured: rng.chance(40),
            window_open: false,
            window_until: None,
            reachable: true,
            unreachable_ticks: 0,
            ext_busy: false,
            ext_ticks: 0,
            legacy_excl: false,
            legacy_shared: false,
            legacy_ticks: 0,
            telemetry_ok: true,
            telemetry_bad_ticks: 0,
        });

        // 2-3 remote Linux/NVIDIA GPU nodes.
        let gpu_count = rng.range(2, 3);
        for i in 1..=gpu_count {
            let total = *[64.0f64, 128.0, 256.0].get(rng.below(3) as usize).unwrap();
            nodes.push(SimNode {
                name: format!("gpu-{i}"),
                is_remote: true,
                total,
                margin: 8.0,
                baseline: 0.0,
                wired_cap: None,
                free_avail: total,
                window_configured: rng.chance(30),
                window_open: false,
                window_until: None,
                reachable: true,
                unreachable_ticks: 0,
                ext_busy: false,
                ext_ticks: 0,
                legacy_excl: false,
                legacy_shared: false,
                legacy_ticks: 0,
                telemetry_ok: true,
                telemetry_bad_ticks: 0,
            });
        }

        // Some pause windows start open.
        for n in &mut nodes {
            if n.window_configured && rng.chance(50) {
                n.window_open = true;
                n.window_until = Some(10_000 + rng.range(200, 7200));
            }
        }

        Sim {
            seed,
            rng,
            now: 10_000,
            tick: 0,
            nodes,
            leases: Vec::new(),
            pending: Vec::new(),
            fences: Vec::new(),
            outcomes: BTreeMap::new(),
            jobs_minted: 0,
            seq: 0,
            verbose,
            stats: Stats::default(),
        }
    }

    // -- job generation ------------------------------------------------------

    fn mint_job(&mut self, force_legacy: bool) {
        let kind_roll = self.rng.below(1000);
        let kind = if kind_roll < 20 {
            JobKind::UnknownTarget
        } else if kind_roll < 28 {
            JobKind::NegativeRam
        } else if kind_roll < 33 {
            JobKind::EmptyTargets
        } else if kind_roll < 68 {
            JobKind::ImpossibleRam
        } else {
            JobKind::Valid
        };

        self.jobs_minted += 1;
        self.seq += 1;
        let lease_id = format!("j{}-{}", self.jobs_minted, self.seq);
        let seq = self.seq;

        // Targets.
        let node_names: Vec<String> = self.nodes.iter().map(|n| n.name.clone()).collect();
        let mut targets: Vec<String> = match kind {
            JobKind::EmptyTargets => Vec::new(),
            JobKind::UnknownTarget => vec!["node-x".into()],
            _ => {
                let width = match self.rng.below(100) {
                    r if r < 60 => 1,
                    r if r < 85 => 2,
                    r if r < 95 => 3,
                    _ => 4,
                }
                .min(node_names.len() as u64);
                let mut pool = node_names.clone();
                let mut picked = Vec::new();
                for _ in 0..width {
                    let i = self.rng.below(pool.len() as u64) as usize;
                    picked.push(pool.swap_remove(i));
                }
                picked
            }
        };
        if kind == JobKind::ImpossibleRam && !targets.iter().any(|t| t == "mac-a") {
            // Static RAM impossibility is only enforceable on the local node.
            if targets.is_empty() || self.rng.chance(50) {
                targets.push("mac-a".into());
            } else {
                targets[0] = "mac-a".into();
            }
        }
        if kind == JobKind::UnknownTarget && self.rng.chance(40) {
            targets.push("mac-a".into()); // mixed known/unknown gang
        }

        // Priority (legacy priority-less tickets force global pure FIFO).
        let priority = if force_legacy || self.rng.chance(7) {
            None
        } else {
            match self.rng.below(100) {
                r if r < 15 => Some(Priority::P0),
                r if r < 60 => Some(Priority::P1),
                _ => Some(Priority::P2),
            }
        };

        let gpu_mode = match self.rng.below(100) {
            r if r < 45 => GpuMode::Exclusive,
            r if r < 75 => GpuMode::Shared,
            _ => GpuMode::None,
        };

        // RAM sizing: mostly zero or satisfiable; ImpossibleRam is statically impossible.
        let mut ram_gb = 0.0f64;
        let wants_ram = match gpu_mode {
            GpuMode::None => self.rng.chance(60),
            _ => self.rng.chance(45),
        };
        if wants_ram || kind == JobKind::ImpossibleRam || kind == JobKind::NegativeRam {
            let local_min_fit = targets
                .iter()
                .filter_map(|t| self.nodes.iter().find(|n| &n.name == t && !n.is_remote))
                .map(|n| {
                    let mut cap = n.total - n.margin;
                    if gpu_mode != GpuMode::None {
                        if let Some(w) = n.wired_cap {
                            cap = cap.min(w);
                        }
                    }
                    cap - n.baseline
                })
                .fold(f64::INFINITY, f64::min);
            let pick = *[2.0f64, 4.0, 8.0, 16.0, 24.0, 32.0]
                .get(self.rng.below(6) as usize)
                .unwrap();
            ram_gb = match kind {
                JobKind::NegativeRam => -4.0,
                JobKind::ImpossibleRam => {
                    // Beyond total - margin (and any wired cap) on every local target: can never fit.
                    let base = if local_min_fit.is_finite() {
                        local_min_fit
                    } else {
                        8.0
                    };
                    base + 16.0
                }
                _ => {
                    if local_min_fit.is_finite() && local_min_fit > 6.0 {
                        pick.min((local_min_fit - 4.0).max(2.0))
                    } else {
                        2.0
                    }
                }
            };
        }

        let max_secs = if self.rng.chance(15) {
            0
        } else {
            self.rng.range(60, 7200)
        };
        let ticket = format!(
            "{seq:020}-{}-501-{:08x}.json",
            100 + (seq % 900),
            (seq.wrapping_mul(2_654_435_761)) as u32
        );
        let interruptible =
            matches!(priority, Some(Priority::P2)) && self.rng.chance(70) || self.rng.chance(15);

        self.pending.push(SimJob {
            req: QueuedRequest {
                lease_id: lease_id.clone(),
                ticket,
                seq,
                targets,
                owner: format!("owner-{}", self.jobs_minted % 7),
                priority,
                gpu_mode,
                ram_gb,
                interruptible,
                created_at: self.now,
                max_secs,
                no_preflight: self.rng.chance(8),
                notify_target: if self.rng.chance(10) {
                    Some("alerts/gpu-ops".into())
                } else {
                    None
                },
            },
            kind,
        });
        self.stats.jobs += 1;
    }

    // -- fault injection ------------------------------------------------------

    fn inject_faults(&mut self, chaos: bool) {
        if !chaos {
            return;
        }
        // Job arrivals.
        if self.rng.chance(50) {
            self.mint_job(false);
            self.stats.faults += 1;
        }
        if self.rng.chance(12) {
            self.mint_job(false);
            self.stats.faults += 1;
        }
        if self.rng.chance(4) {
            self.mint_job(true); // legacy pure-FIFO gpu-lock ticket
            self.stats.faults += 1;
        }

        // Owner crashes (SIGKILL) and orphan flips.
        if !self.leases.is_empty() && self.rng.chance(7) {
            let i = self.rng.below(self.leases.len() as u64) as usize;
            if self.leases[i].owner_alive {
                self.leases[i].owner_alive = false;
                self.leases[i].dead_ticks = 1;
                let id = self.leases[i].lease_id.clone();
                self.log(&format!("FAULT sigkill owner of {id}"));
                self.stats.faults += 1;
            }
        }
        if self.rng.chance(3) {
            for lease in &mut self.leases {
                if let Some(scope) = &mut lease.scope {
                    if !scope.orphaned && self.rng.chance(30) {
                        scope.orphaned = true;
                        self.stats.faults += 1;
                        break;
                    }
                }
            }
        }

        // SSH disconnect / network partition on remote nodes.
        if self.rng.chance(6) {
            let remotes: Vec<usize> = self
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, n)| n.is_remote && n.reachable)
                .map(|(i, _)| i)
                .collect();
            if !remotes.is_empty() {
                let i = remotes[self.rng.below(remotes.len() as u64) as usize];
                self.nodes[i].reachable = false;
                self.nodes[i].unreachable_ticks = self.rng.range(2, 6) as u8;
                let name = self.nodes[i].name.clone();
                self.log(&format!("FAULT network partition on {name}"));
                self.stats.faults += 1;
            }
        }

        // External/manual unleased GPU processes.
        if self.rng.chance(6) {
            let i = self.rng.below(self.nodes.len() as u64) as usize;
            self.nodes[i].ext_busy = true;
            self.nodes[i].ext_ticks = self.rng.range(2, 8) as u8;
            self.stats.faults += 1;
        }

        // Legacy kernel flock holders (active.lock) appearing out of band.
        if self.rng.chance(4) {
            let i = self.rng.below(self.nodes.len() as u64) as usize;
            if self.rng.chance(60) {
                self.nodes[i].legacy_excl = true;
                self.nodes[i].legacy_shared = false;
            } else {
                self.nodes[i].legacy_shared = true;
                self.nodes[i].legacy_excl = false;
            }
            self.nodes[i].legacy_ticks = self.rng.range(2, 5) as u8;
            self.stats.faults += 1;
        }

        // Pause-window chaos: open/close/boundary races.
        for i in 0..self.nodes.len() {
            if !self.nodes[i].window_configured {
                continue;
            }
            if self.nodes[i].window_open {
                if self.rng.chance(4) {
                    // Slammed shut early, mid-run.
                    self.nodes[i].window_open = false;
                    self.nodes[i].window_until = None;
                    self.stats.faults += 1;
                } else if self.rng.chance(3) {
                    // Deadline moved into a boundary-race position.
                    let race = *[1u64, 29, 30, 31, 59, 60, 61, 90]
                        .get(self.rng.below(8) as usize)
                        .unwrap();
                    self.nodes[i].window_until = Some(self.now + race);
                    self.stats.faults += 1;
                }
            } else if self.rng.chance(5) {
                self.nodes[i].window_open = true;
                self.nodes[i].window_until = match self.rng.below(100) {
                    r if r < 10 => None, // missing explicit deadline (fail-closed path)
                    r if r < 30 => Some(
                        self.now + *[45u64, 59, 61, 90].get(self.rng.below(4) as usize).unwrap(),
                    ),
                    _ => Some(self.now + self.rng.range(300, 5400)),
                };
                self.stats.faults += 1;
            }
            if self.rng.chance(1) {
                // Window probe starts failing entirely.
                self.nodes[i].window_configured = false;
                self.stats.faults += 1;
            }
        }

        // RAM pressure: external noise walking live free RAM up/down.
        for n in &mut self.nodes {
            if n.is_remote {
                continue;
            }
            let delta = self.rng.range(0, 8) as f64;
            if self.rng.chance(50) {
                n.free_avail = (n.free_avail - delta).max(1.0);
            } else {
                n.free_avail = (n.free_avail + delta).min(n.total);
            }
        }
        if self.rng.chance(5) {
            // Big external process suddenly eating RAM.
            let locals: Vec<usize> = self
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, n)| !n.is_remote)
                .map(|(i, _)| i)
                .collect();
            if !locals.is_empty() {
                let i = locals[self.rng.below(locals.len() as u64) as usize];
                let bite = self.rng.range(8, 32) as f64;
                self.nodes[i].free_avail = (self.nodes[i].free_avail - bite).max(0.5);
                self.stats.faults += 1;
            }
        }

        // Telemetry glitches.
        if self.rng.chance(3) {
            let locals: Vec<usize> = self
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, n)| !n.is_remote)
                .map(|(i, _)| i)
                .collect();
            if !locals.is_empty() {
                let i = locals[self.rng.below(locals.len() as u64) as usize];
                self.nodes[i].telemetry_ok = false;
                self.nodes[i].telemetry_bad_ticks = self.rng.range(1, 2) as u8;
                self.stats.faults += 1;
            }
        }

        // Standalone orphaned/unreadable remote scopes found by the scanner.
        if self.rng.chance(3) {
            let remotes: Vec<String> = self
                .nodes
                .iter()
                .filter(|n| n.is_remote)
                .map(|n| n.name.clone())
                .collect();
            if !remotes.is_empty() {
                let target = remotes[self.rng.below(remotes.len() as u64) as usize].clone();
                let lid = format!("ghost-{}", self.rng.below(1000));
                self.fences.push(StandaloneFence {
                    target,
                    reason_lease: lid.clone(),
                    host: "gpu-host".into(),
                    unit: format!("keel-scope-{lid}"),
                    corrupt: self.rng.chance(25),
                    ticks_left: self.rng.range(1, 4) as u8,
                });
                self.stats.faults += 1;
            }
        }
    }

    // -- environment progression ----------------------------------------------

    fn advance_environment(&mut self, chaos: bool) {
        // Lease lifetimes.
        let mut removed = Vec::new();
        for (i, lease) in self.leases.iter_mut().enumerate() {
            if lease.stopping > 0 {
                lease.stopping -= 1;
                if lease.stopping == 0 {
                    removed.push(i);
                    continue;
                }
            }
            if !lease.owner_alive {
                if let Some(scope) = &mut lease.scope {
                    if scope.reaping > 0 {
                        scope.reaping -= 1;
                        if scope.reaping == 0 {
                            removed.push(i); // scope verified dead; lease entry purged
                            continue;
                        }
                    }
                } else if lease.dead_ticks > 0 {
                    lease.dead_ticks -= 1;
                    if lease.dead_ticks == 0 {
                        removed.push(i); // local lease file of a dead owner vanishes
                        continue;
                    }
                }
            } else if let Some(scope) = &mut lease.scope {
                if scope.reaping > 0 {
                    scope.reaping -= 1;
                    if scope.reaping == 0 {
                        removed.push(i);
                        continue;
                    }
                }
            }
        }
        for i in removed.into_iter().rev() {
            let l = self.leases.remove(i);
            self.log(&format!("lease {} purged from lock state", l.lease_id));
        }

        // Timed fault recovery.
        for n in &mut self.nodes {
            if !n.reachable && n.unreachable_ticks > 0 {
                n.unreachable_ticks -= 1;
                if n.unreachable_ticks == 0 {
                    n.reachable = true;
                }
            }
            if n.ext_busy && n.ext_ticks > 0 {
                n.ext_ticks -= 1;
                if n.ext_ticks == 0 {
                    n.ext_busy = false;
                }
            }
            if (n.legacy_excl || n.legacy_shared) && n.legacy_ticks > 0 {
                n.legacy_ticks -= 1;
                if n.legacy_ticks == 0 {
                    n.legacy_excl = false;
                    n.legacy_shared = false;
                }
            }
            if !n.telemetry_ok && n.telemetry_bad_ticks > 0 {
                n.telemetry_bad_ticks -= 1;
                if n.telemetry_bad_ticks == 0 {
                    n.telemetry_ok = true;
                }
            }
        }
        for f in &mut self.fences {
            if f.ticks_left > 0 {
                f.ticks_left -= 1;
            }
        }
        self.fences.retain(|f| f.ticks_left > 0);

        // Window deadlines passing naturally close the window.
        for n in &mut self.nodes {
            if n.window_configured && n.window_open {
                if let Some(u) = n.window_until {
                    if self.now >= u {
                        n.window_open = false;
                        n.window_until = None;
                    }
                }
            }
        }

        self.inject_faults(chaos);
    }

    fn finish_leases_by_time(&mut self, dt: u64) {
        let mut done = Vec::new();
        for (i, lease) in self.leases.iter_mut().enumerate() {
            if lease.stopping == 0 && lease.owner_alive {
                lease.remaining -= dt as i64;
                if lease.remaining <= 0 {
                    done.push(i);
                }
            }
        }
        for i in done.into_iter().rev() {
            let l = self.leases.remove(i);
            self.log(&format!("lease {} completed naturally", l.lease_id));
        }
    }

    // -- snapshot construction --------------------------------------------------

    fn build_snapshot(&mut self) -> ClusterSnapshot {
        let nodes: Vec<NodeState> = self
            .nodes
            .iter()
            .map(|n| {
                let pause_window = if !n.window_configured {
                    PauseWindowState::NoneConfigured
                } else if self.rng.chance(2) {
                    PauseWindowState::Unknown // probe failure
                } else if n.window_open {
                    PauseWindowState::Open {
                        until_epoch: n.window_until,
                    }
                } else {
                    PauseWindowState::Closed
                };
                NodeState {
                    target: n.name.clone(),
                    is_remote: n.is_remote,
                    reachable: n.reachable,
                    ram_total_gb: if n.is_remote || n.telemetry_ok {
                        Some(n.total)
                    } else {
                        None
                    },
                    ram_available_gb: if n.is_remote {
                        Some(n.total)
                    } else if n.telemetry_ok {
                        Some(n.free_avail)
                    } else {
                        None
                    },
                    ram_safety_margin_gb: n.margin,
                    resident_baseline_gb: n.baseline,
                    gpu_wired_limit_gb: n.wired_cap,
                    external_manual_busy: n.ext_busy,
                    external_manual_reason: if n.ext_busy {
                        Some(format!("external/manual GPU job active on {}", n.name))
                    } else {
                        None
                    },
                    pause_window,
                    active_lock_exclusive: n.legacy_excl,
                    active_lock_shared: n.legacy_shared,
                    thermal_hold: None,
                }
            })
            .collect();

        let mut active_leases = Vec::new();
        for lease in &self.leases {
            let scope = lease.scope.as_ref().map(|s| RemoteScopeSnapshot {
                host: s.host.clone(),
                unit: s.unit.clone(),
                orphaned: s.orphaned,
            });
            if lease.split_entries && lease.targets.len() > 1 {
                // Production emits one single-target entry per target for multi-target leases.
                for t in &lease.targets {
                    active_leases.push(ActiveLease {
                        lease_id: lease.lease_id.clone(),
                        ticket: lease.ticket.clone(),
                        targets: vec![t.clone()],
                        owner: lease.owner.clone(),
                        priority: lease.priority,
                        gpu_mode: lease.gpu_mode,
                        ram_gb: lease.ram_gb,
                        interruptible: lease.interruptible,
                        started_at: lease.started_at,
                        max_until: lease.max_until,
                        owner_alive: lease.owner_alive,
                        remote_scope: scope.clone(),
                    });
                }
            } else {
                active_leases.push(ActiveLease {
                    lease_id: lease.lease_id.clone(),
                    ticket: lease.ticket.clone(),
                    targets: lease.targets.clone(),
                    owner: lease.owner.clone(),
                    priority: lease.priority,
                    gpu_mode: lease.gpu_mode,
                    ram_gb: lease.ram_gb,
                    interruptible: lease.interruptible,
                    started_at: lease.started_at,
                    max_until: lease.max_until,
                    owner_alive: lease.owner_alive,
                    remote_scope: scope,
                });
            }
        }

        let remote_fences: Vec<RemoteFence> = self
            .fences
            .iter()
            .map(|f| RemoteFence {
                target: f.target.clone(),
                reason: if f.corrupt {
                    FenceReason::UnreadableOrCorrupt {
                        detail: format!("corrupt scope json for {}", f.unit),
                    }
                } else {
                    match self.rng.below(3) {
                        0 => FenceReason::DeadOwner {
                            lease_id: f.reason_lease.clone(),
                            host: f.host.clone(),
                            unit: f.unit.clone(),
                        },
                        1 => FenceReason::Orphaned {
                            lease_id: f.reason_lease.clone(),
                            host: f.host.clone(),
                            unit: f.unit.clone(),
                        },
                        _ => FenceReason::Expired {
                            lease_id: f.reason_lease.clone(),
                            host: f.host.clone(),
                            unit: f.unit.clone(),
                        },
                    }
                },
            })
            .collect();

        let legacy_flock_present = self.nodes.iter().any(|n| n.legacy_excl || n.legacy_shared);
        ClusterSnapshot {
            nodes,
            active_leases,
            queued: self.pending.iter().map(|j| j.req.clone()).collect(),
            remote_fences,
            legacy_fifo_mode: legacy_flock_present && self.rng.chance(50),
        }
    }

    // -- invariant checking ------------------------------------------------------

    fn check_invariants(&self, snap: &ClusterSnapshot, actions: &[Action]) {
        // Index grants and terminal decisions.
        let mut grants: Vec<(&String, &Vec<String>, GpuMode, f64, u64)> = Vec::new();
        let mut terminal_count: BTreeMap<&str, u32> = BTreeMap::new();
        let mut stopped: Vec<&str> = Vec::new();
        for a in actions {
            match a {
                Action::Grant {
                    lease_id,
                    targets,
                    gpu_mode,
                    ram_gb,
                    effective_max_secs,
                } => {
                    grants.push((lease_id, targets, *gpu_mode, *ram_gb, *effective_max_secs));
                    *terminal_count.entry(lease_id.as_str()).or_insert(0) += 1;
                }
                Action::Defer { lease_id, .. } | Action::RejectFatal { lease_id, .. } => {
                    *terminal_count.entry(lease_id.as_str()).or_insert(0) += 1;
                }
                Action::StopRunning { lease_id, .. } => stopped.push(lease_id.as_str()),
                _ => {}
            }
        }

        // Invariant 7a (zero silent drops): exactly one terminal decision per queued job.
        for q in &snap.queued {
            let c = terminal_count
                .get(q.lease_id.as_str())
                .copied()
                .unwrap_or(0);
            inv!(
                c == 1,
                self, snap, actions,
                "invariant 7 (zero lost jobs): queued lease {} got {c} terminal decisions (expected exactly 1)",
                q.lease_id
            );
        }

        // Invariant 7b: valid jobs are never fatally rejected; invalid jobs never granted.
        for job in &self.pending {
            let fatal = actions.iter().any(|a| matches!(a, Action::RejectFatal { lease_id, .. } if *lease_id == job.req.lease_id));
            if fatal {
                inv!(
                    job.kind.expect_fatal(),
                    self,
                    snap,
                    actions,
                    "invariant 7: valid job {} (kind {:?}) was fatally rejected",
                    job.req.lease_id,
                    job.kind
                );
            }
            let granted = actions.iter().any(
                |a| matches!(a, Action::Grant { lease_id, .. } if *lease_id == job.req.lease_id),
            );
            if granted {
                inv!(
                    !job.kind.expect_fatal(),
                    self,
                    snap,
                    actions,
                    "invariant 7: invalid job {} (kind {:?}) was granted",
                    job.req.lease_id,
                    job.kind
                );
            }
        }

        // Pre-compute pre-existing occupancy per target from the snapshot.
        let node_by_name: BTreeMap<&str, &NodeState> =
            snap.nodes.iter().map(|n| (n.target.as_str(), n)).collect();
        let mut pre_excl: BTreeMap<&str, u32> = BTreeMap::new();
        let mut pre_shared: BTreeMap<&str, u32> = BTreeMap::new();
        let mut pre_declared: BTreeMap<&str, f64> = BTreeMap::new();
        for n in &snap.nodes {
            if n.active_lock_exclusive {
                *pre_excl.entry(n.target.as_str()).or_insert(0) += 1;
            }
            if n.active_lock_shared {
                *pre_shared.entry(n.target.as_str()).or_insert(0) += 1;
            }
        }
        for a in &snap.active_leases {
            if !a.owner_alive {
                continue; // dead owners release resources; the scheduler ignores them too
            }
            for t in &a.targets {
                match a.gpu_mode {
                    GpuMode::Exclusive => *pre_excl.entry(t.as_str()).or_insert(0) += 1,
                    GpuMode::Shared => *pre_shared.entry(t.as_str()).or_insert(0) += 1,
                    GpuMode::None => {}
                }
                if a.ram_gb.is_finite() && a.ram_gb > 0.0 {
                    *pre_declared.entry(t.as_str()).or_insert(0.0) += a.ram_gb;
                }
            }
        }

        // Per-grant checks.
        let mut tick_excl: BTreeMap<&str, u32> = BTreeMap::new();
        let mut tick_shared: BTreeMap<&str, u32> = BTreeMap::new();
        let mut tick_declared: BTreeMap<&str, f64> = BTreeMap::new();
        for (lease_id, targets, gpu_mode, ram_gb, effective_max_secs) in &grants {
            let job = self
                .pending
                .iter()
                .find(|j| &j.req.lease_id == *lease_id)
                .expect("grant for known job");
            let req = &job.req;

            // Invariant 3 (gang atomicity): grant targets are exactly the full sorted request set.
            let mut expect = req.targets.clone();
            expect.sort();
            expect.dedup();
            inv!(
                **targets == expect,
                self, snap, actions,
                "invariant 3 (gang atomicity): grant for {lease_id} covered {:?} but request needs {:?} (partial grant)",
                targets, expect
            );

            for t in targets.iter() {
                let node = node_by_name
                    .get(t.as_str())
                    .copied()
                    .expect("granted target must be a known node");
                let tk = t.as_str();

                // Invariant 1 (GPU mutual exclusion): a grant must never create a conflict.
                if *gpu_mode != GpuMode::None {
                    let pe = pre_excl.get(tk).copied().unwrap_or(0)
                        + tick_excl.get(tk).copied().unwrap_or(0);
                    let ps = pre_shared.get(tk).copied().unwrap_or(0)
                        + tick_shared.get(tk).copied().unwrap_or(0);
                    match gpu_mode {
                        GpuMode::Exclusive => {
                            inv!(
                                pe == 0 && ps == 0,
                                self, snap, actions,
                                "invariant 1 (GPU mutual exclusion): exclusive grant {lease_id} on {t} with pre-existing excl={pe} shared={ps}"
                            );
                        }
                        GpuMode::Shared => {
                            inv!(
                                pe == 0,
                                self, snap, actions,
                                "invariant 1 (GPU mutual exclusion): shared grant {lease_id} on {t} while exclusive held ({pe})"
                            );
                        }
                        GpuMode::None => {}
                    }
                }
                match gpu_mode {
                    GpuMode::Exclusive => *tick_excl.entry(tk).or_insert(0) += 1,
                    GpuMode::Shared => *tick_shared.entry(tk).or_insert(0) += 1,
                    GpuMode::None => {}
                }
                if *ram_gb > 0.0 {
                    *tick_declared.entry(tk).or_insert(0.0) += ram_gb;
                }

                // Invariant 4a (fail-closed fencing): explicit remote fences are absolute.
                inv!(
                    !snap.remote_fences.iter().any(|f| &f.target == t),
                    self, snap, actions,
                    "invariant 4 (fail-closed fencing): grant {lease_id} on explicitly fenced target {t}"
                );
                // Invariant 4b: targets of dead-owner/orphaned/expired remote scopes stay fenced.
                for a in &snap.active_leases {
                    let expired = a.max_until.is_some_and(|u| self.now >= u);
                    if a.targets.iter().any(|at| at == t)
                        && a.remote_scope.is_some()
                        && (!a.owner_alive
                            || a.remote_scope.as_ref().is_some_and(|s| s.orphaned)
                            || expired)
                    {
                        inv!(
                            false,
                            self, snap, actions,
                            "invariant 4 (fail-closed fencing): grant {lease_id} on {t} fenced by unverified remote scope of lease {}",
                            a.lease_id
                        );
                    }
                }
                if !req.no_preflight {
                    // Invariant 4c: unreachable nodes are never admitted (preflight path).
                    inv!(
                        node.reachable,
                        self,
                        snap,
                        actions,
                        "invariant 4 (fail-closed): grant {lease_id} on unreachable target {t}"
                    );
                    // Invariant 5 (external/manual GPU protection).
                    if *gpu_mode != GpuMode::None {
                        inv!(
                            !node.external_manual_busy,
                            self, snap, actions,
                            "invariant 5 (external GPU protection): GPU grant {lease_id} on {t} while external/manual busy"
                        );
                    }
                    // Invariant 6 (pause-window enforcement).
                    if node.pause_window != PauseWindowState::NoneConfigured {
                        match node.pause_window {
                            PauseWindowState::Open {
                                until_epoch: Some(until),
                            } => {
                                inv!(
                                    until > self.now,
                                    self, snap, actions,
                                    "invariant 6 (pause window): grant {lease_id} on {t} with expired deadline"
                                );
                                let remaining = until - self.now;
                                inv!(
                                    remaining >= PAUSE_WINDOW_MIN_REMAINING_SECS,
                                    self, snap, actions,
                                    "invariant 6 (pause window): grant {lease_id} on {t} with only {remaining}s remaining (< {PAUSE_WINDOW_MIN_REMAINING_SECS}s)"
                                );
                                let safe_cap = remaining
                                    .saturating_sub(PAUSE_WINDOW_STOP_BUFFER_SECS)
                                    .max(1);
                                inv!(
                                    effective_max_secs <= &safe_cap,
                                    self, snap, actions,
                                    "invariant 6 (pause window): grant {lease_id} on {t} effective {effective_max_secs}s exceeds safe cap {safe_cap}s"
                                );
                            }
                            ref other => {
                                inv!(
                                    false,
                                    self, snap, actions,
                                    "invariant 6 (pause window): grant {lease_id} on {t} while window state is {other:?}"
                                );
                            }
                        }
                    }
                }

                // Invariant 2b (live-free RAM): the instantaneous check holds per grant on local nodes.
                if !node.is_remote && *ram_gb > 0.0 {
                    if let Some(avail) = node.ram_available_gb {
                        let live_free_ok = avail >= ram_gb + node.ram_safety_margin_gb;
                        inv!(
                            live_free_ok,
                            self, snap, actions,
                            "invariant 2 (RAM live-free): grant {lease_id} on {t} with {avail} GB available < {} needed",
                            ram_gb + node.ram_safety_margin_gb
                        );
                    }
                }
            }
        }

        // Invariant 1b: same-tick grants never conflict with each other.
        for (tk, e) in &tick_excl {
            inv!(
                *e + pre_excl.get(*tk).copied().unwrap_or(0) <= 1,
                self,
                snap,
                actions,
                "invariant 1 (GPU mutual exclusion): {} exclusive holders coexisting on {tk}",
                e + pre_excl.get(*tk).copied().unwrap_or(0)
            );
            let s = tick_shared.get(*tk).copied().unwrap_or(0)
                + pre_shared.get(*tk).copied().unwrap_or(0);
            inv!(
                *e == 0 || s == 0,
                self, snap, actions,
                "invariant 1 (GPU mutual exclusion): exclusive and shared coexist on {tk} (excl={e} shared={s})"
            );
        }

        // Invariant 2a (RAM declared budget): baseline + declared never exceeds total - margin.
        for n in &snap.nodes {
            if n.is_remote {
                continue;
            }
            let Some(total) = n.ram_total_gb else {
                continue;
            };
            let declared = pre_declared.get(n.target.as_str()).copied().unwrap_or(0.0)
                + tick_declared.get(n.target.as_str()).copied().unwrap_or(0.0);
            let cap = total - n.ram_safety_margin_gb;
            let declared_budget_ok = n.resident_baseline_gb + declared <= cap + 1e-9;
            inv!(
                declared_budget_ok,
                self,
                snap,
                actions,
                "invariant 2 (RAM budget): {} declared {} + baseline {} exceeds cap {} on {}",
                n.target,
                declared,
                n.resident_baseline_gb,
                cap,
                n.target
            );
        }

        // Invariant 6b (early close / deadline enforcement): running leases on bad windows are stopped.
        for a in &snap.active_leases {
            if !a.owner_alive {
                continue;
            }
            for t in &a.targets {
                let Some(node) = node_by_name.get(t.as_str()).copied() else {
                    continue;
                };
                let bad = match node.pause_window {
                    PauseWindowState::NoneConfigured => false,
                    PauseWindowState::Open {
                        until_epoch: Some(u),
                    } => self.now.saturating_add(PAUSE_WINDOW_STOP_BUFFER_SECS) >= u,
                    PauseWindowState::Open { until_epoch: None }
                    | PauseWindowState::Closed
                    | PauseWindowState::Unknown => true,
                };
                if bad {
                    inv!(
                        stopped.contains(&a.lease_id.as_str()),
                        self, snap, actions,
                        "invariant 6 (pause window enforcement): active lease {} on {t} not stopped despite bad window {:?}",
                        a.lease_id, node.pause_window
                    );
                    break;
                }
            }
        }

        // Invariant 3b (yield sanity): yields only target interruptible P2 holders, requested by P0/P1.
        for a in actions {
            if let Action::YieldP2 {
                target,
                holder_lease_id,
                requested_by,
                ..
            } = a
            {
                let holder = snap
                    .active_leases
                    .iter()
                    .find(|x| &x.lease_id == holder_lease_id);
                inv!(
                    holder.is_some_and(|h| h.priority == Priority::P2 && h.interruptible && h.owner_alive),
                    self, snap, actions,
                    "invariant 3: yield of non-interruptible/non-P2 holder {holder_lease_id} on {target}"
                );
                if let Some(req_job) = self
                    .pending
                    .iter()
                    .find(|j| &j.req.lease_id == requested_by)
                {
                    let global_legacy =
                        snap.legacy_fifo_mode || snap.queued.iter().any(|q| q.priority.is_none());
                    let eff = keel::scheduler::effective_priority(
                        req_job.req.priority,
                        req_job.req.created_at,
                        self.now,
                        global_legacy,
                    );
                    inv!(
                        matches!(eff, Priority::P0 | Priority::P1),
                        self,
                        snap,
                        actions,
                        "invariant 3: yield requested by non-P0/P1 job {requested_by}"
                    );
                }
            }
        }
    }

    // -- action application -------------------------------------------------------

    fn apply_actions(&mut self, actions: &[Action], drain: bool) {
        for a in actions {
            match a {
                Action::Grant {
                    lease_id,
                    targets,
                    gpu_mode,
                    ram_gb,
                    effective_max_secs,
                } => {
                    self.stats.grants += 1;
                    let Some(pos) = self
                        .pending
                        .iter()
                        .position(|j| &j.req.lease_id == lease_id)
                    else {
                        panic!(
                            "INVARIANT VIOLATION seed={} tick={}: grant for unknown lease {lease_id}",
                            self.seed, self.tick
                        );
                    };
                    let job = self.pending.remove(pos);
                    let req = job.req;
                    // Simulated run duration: a random slice of the budget, sometimes overrun past TTL.
                    let overruns = self.rng.chance(25);
                    let duration = if *effective_max_secs == 0 {
                        self.rng.range(30, 300) as i64
                    } else if overruns {
                        (*effective_max_secs + self.rng.range(30, 240)).max(30) as i64
                    } else {
                        (self.rng.range(20, 100) * effective_max_secs / 100).max(20) as i64
                    };
                    // In the fault-free drain phase jobs finish quickly so convergence stays bounded;
                    // real durations are a chaos-phase concern, correctness does not depend on them.
                    let duration = if drain { duration.min(90) } else { duration };
                    let max_until = if *effective_max_secs > 0 && self.rng.chance(55) {
                        Some(self.now + effective_max_secs)
                    } else if *effective_max_secs == 0 && self.rng.chance(10) {
                        Some(self.now + self.rng.range(60, 600))
                    } else {
                        None
                    };
                    let has_remote = targets
                        .iter()
                        .any(|t| self.nodes[self.node_idx(t)].is_remote);
                    let scope = if has_remote && self.rng.chance(85) {
                        Some(SimScope {
                            host: "gpu-host".into(),
                            unit: format!("keel-scope-{lease_id}"),
                            orphaned: false,
                            reaping: 0,
                        })
                    } else {
                        None
                    };
                    self.leases.push(SimLease {
                        lease_id: lease_id.clone(),
                        ticket: Some(req.ticket.clone()),
                        targets: targets.clone(),
                        owner: req.owner.clone(),
                        priority: req.priority.unwrap_or(Priority::P1),
                        gpu_mode: *gpu_mode,
                        ram_gb: *ram_gb,
                        interruptible: req.interruptible,
                        started_at: self.now,
                        remaining: duration,
                        max_until,
                        owner_alive: true,
                        stopping: 0,
                        dead_ticks: 0,
                        split_entries: self.rng.chance(50),
                        scope,
                    });
                    self.outcomes.insert(lease_id.clone(), Outcome::Granted);
                }
                Action::StopRunning { lease_id, .. } => {
                    self.stats.stops += 1;
                    if let Some(l) = self.leases.iter_mut().find(|l| &l.lease_id == lease_id) {
                        if l.stopping == 0 {
                            l.stopping = self.rng.range(1, 2) as u8;
                        }
                    }
                }
                Action::YieldP2 {
                    holder_lease_id, ..
                } => {
                    self.stats.yields += 1;
                    if let Some(l) = self
                        .leases
                        .iter_mut()
                        .find(|l| &l.lease_id == holder_lease_id)
                    {
                        if l.stopping == 0 {
                            l.stopping = 1;
                        }
                    }
                }
                Action::ReapRemoteScope { lease_id, .. } => {
                    self.stats.reaps += 1;
                    if let Some(l) = self.leases.iter_mut().find(|l| &l.lease_id == lease_id) {
                        if let Some(scope) = &mut l.scope {
                            if scope.reaping == 0 {
                                scope.reaping = self.rng.range(1, 3) as u8;
                            }
                        } else {
                            // Reaped lease with no modeled scope: purge soon.
                            l.dead_ticks = l.dead_ticks.max(1);
                        }
                    }
                }
                Action::RejectFatal { lease_id, .. } => {
                    self.stats.fatals += 1;
                    if let Some(pos) = self
                        .pending
                        .iter()
                        .position(|j| j.req.lease_id == *lease_id)
                    {
                        self.pending.remove(pos);
                        self.outcomes.insert(lease_id.clone(), Outcome::Fatal);
                    }
                }
                Action::Defer { .. } => self.stats.defers += 1,
                Action::PromoteAging { .. } => self.stats.promotes += 1,
                Action::Notify { .. } | Action::FailClosedRemote { .. } => {}
            }
        }
    }

    // -- drain phase ---------------------------------------------------------------

    fn enter_drain(&mut self) {
        // Faults clear: partitions heal, external jobs finish, legacy flocks release,
        // telemetry recovers, windows open wide, free RAM recovers.
        for n in &mut self.nodes {
            n.reachable = true;
            n.unreachable_ticks = 0;
            n.ext_busy = false;
            n.ext_ticks = 0;
            n.legacy_excl = false;
            n.legacy_shared = false;
            n.legacy_ticks = 0;
            n.telemetry_ok = true;
            n.telemetry_bad_ticks = 0;
            if n.window_configured {
                n.window_open = true;
                n.window_until = Some(self.now + 100_000);
            }
            n.free_avail = n.total - n.baseline;
        }
        self.fences.clear();
        // Dead-owner leases are purged quickly once operators can reach the nodes again.
        for l in &mut self.leases {
            if !l.owner_alive {
                l.dead_ticks = 1;
                if let Some(scope) = &mut l.scope {
                    scope.reaping = 1;
                    scope.orphaned = false;
                }
            }
            // Shorten remaining work so the drain converges.
            l.remaining = l.remaining.min(90);
        }
    }

    // -- main loop -------------------------------------------------------------------

    fn run(&mut self) {
        let chaos_ticks = self.rng.range(50, 120);
        let mut phase_chaos = true;
        let mut drain_tick = 0u64;
        let drain_cap = 400u64;

        loop {
            self.tick += 1;
            let dt = if phase_chaos {
                self.rng.range(5, 90)
            } else {
                60
            };
            self.now += dt;
            self.stats.ticks += 1;
            if !phase_chaos {
                drain_tick += 1;
                self.stats.drain_ticks += 1;
            }

            self.finish_leases_by_time(dt);
            self.advance_environment(phase_chaos);

            if phase_chaos && self.tick >= chaos_ticks {
                phase_chaos = false;
                self.enter_drain();
                // Guarantee final-phase coverage: if the queue is empty, seed a few fresh jobs.
                if self.pending.is_empty() {
                    for _ in 0..3 {
                        self.mint_job(false);
                    }
                }
            }

            let snap = self.build_snapshot();
            let actions = decide(&snap, self.now);
            // Determinism: identical snapshot must yield identical actions.
            if self.tick.is_multiple_of(7) {
                let again = decide(&snap, self.now);
                inv!(
                    again == actions,
                    self,
                    &snap,
                    &actions,
                    "invariant 0 (determinism): decide() not reproducible on identical snapshot"
                );
            }
            self.check_invariants(&snap, &actions);
            self.apply_actions(&actions, !phase_chaos);

            if !phase_chaos {
                if self.pending.is_empty() {
                    break;
                }
                if drain_tick >= drain_cap {
                    let leftover: Vec<String> = self
                        .pending
                        .iter()
                        .map(|j| {
                            format!(
                                "{}(kind={:?},prio={:?},gpu={},ram={},targets={:?},no_preflight={})",
                                j.req.lease_id, j.kind, j.req.priority, j.req.gpu_mode, j.req.ram_gb, j.req.targets, j.req.no_preflight
                            )
                        })
                        .collect();
                    panic!(
                        "INVARIANT VIOLATION seed={} tick={} now={}: invariant 7 (zero lost jobs / progress): \
                         {} jobs never resolved after {} fault-free drain ticks: {}\nactive leases: {:?}\nnodes: {:?}",
                        self.seed, self.tick, self.now,
                        leftover.len(), drain_tick,
                        leftover.join(", "),
                        self.leases.iter().map(|l| format!("{}:{}:{}:rem{}", l.lease_id, l.gpu_mode, l.targets.join("+"), l.remaining)).collect::<Vec<_>>(),
                        self.nodes.iter().map(|n| format!("{}:excl{}shr{}ext{}reach{}", n.name, n.legacy_excl, n.legacy_shared, n.ext_busy, n.reachable)).collect::<Vec<_>>(),
                    );
                }
            }
        }

        // Final invariant 7 audit: every minted job reached exactly one terminal outcome.
        assert_eq!(
            self.outcomes.len() as u64,
            self.jobs_minted,
            "seed={} invariant 7: {} jobs minted but {} outcomes recorded",
            self.seed,
            self.jobs_minted,
            self.outcomes.len()
        );
        self.stats.scenarios += 1;
    }
}

// ---------------------------------------------------------------------------
// Batch runner (parallel across scenario seeds; each seed fully deterministic)
// ---------------------------------------------------------------------------

fn run_batch(master: u64, start: u64, count: u64) -> Stats {
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(16);
    let chunk = count.div_ceil(threads as u64);
    let mut handles = Vec::new();
    for w in 0..threads as u64 {
        let lo = start + w * chunk;
        let hi = (lo + chunk).min(start + count);
        if lo >= hi {
            continue;
        }
        handles.push(std::thread::spawn(move || {
            let mut stats = Stats::default();
            for index in lo..hi {
                let seed = scenario_seed(master, index);
                let mut sim = Sim::new(seed, false);
                sim.run();
                stats.merge(&sim.stats);
            }
            stats
        }));
    }
    let mut total = Stats::default();
    for h in handles {
        let s = h
            .join()
            .expect("fuzz worker panicked — see invariant output above");
        total.merge(&s);
    }
    total
}

fn report(label: &str, seeds: u64, stats: &Stats, elapsed: std::time::Duration) {
    println!(
        "{label}: {seeds} seeds, {} scenarios, {} ticks ({} drain), {} faults injected, \
         {} jobs, {} grants, {} defers, {} fatals, {} reaps, {} stops, {} yields, {} aging-promotes \
         in {:.2?}",
        stats.scenarios, stats.ticks, stats.drain_ticks, stats.faults, stats.jobs, stats.grants,
        stats.defers, stats.fatals, stats.reaps, stats.stops, stats.yields, stats.promotes, elapsed
    );
}

const MASTER_SEED: u64 = 0x5EED_0000_0000_0001u64;

fn fuzz_range(label: &str, start: u64, count: u64) {
    let t0 = std::time::Instant::now();
    let stats = run_batch(MASTER_SEED, start, count);
    report(label, count, &stats, t0.elapsed());
}

/// 12,000+ seeded scenarios total across the four batch tests below.
#[test]
fn fuzz_crash_simulator_batch_a() {
    fuzz_range("batch-a", 0, 3_000);
}

#[test]
fn fuzz_crash_simulator_batch_b() {
    fuzz_range("batch-b", 3_000, 3_000);
}

#[test]
fn fuzz_crash_simulator_batch_c() {
    fuzz_range("batch-c", 6_000, 3_000);
}

#[test]
fn fuzz_crash_simulator_batch_d() {
    fuzz_range("batch-d", 9_000, 3_500);
}

/// Single-seed verbose reproducer: KEEL_FUZZ_SEED=<n> cargo test fuzz_single_seed_repro -- --nocapture
#[test]
fn fuzz_single_seed_repro() {
    let seed = std::env::var("KEEL_FUZZ_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_else(|| scenario_seed(MASTER_SEED, 0));
    let mut sim = Sim::new(seed, true);
    sim.run();
    println!("single-seed repro complete for seed {seed}");
}

// ---------------------------------------------------------------------------
// Pinpointed deterministic regression probes (hand-built exact scenarios)
// ---------------------------------------------------------------------------

/// Boundary race: a window with exactly 60s remaining admits (>= 60 minimum),
/// while 59s remaining must defer.
#[test]
fn pause_window_boundary_race_exact_60_vs_59() {
    let mut node = NodeState::healthy_local("mac-a", 128.0, 100.0);
    node.pause_window = PauseWindowState::Open {
        until_epoch: Some(1060),
    };
    let mkq = |id: &str| QueuedRequest {
        lease_id: id.into(),
        ticket: format!("{id}.json"),
        seq: 1,
        targets: vec!["mac-a".into()],
        owner: "owner-a".into(),
        priority: Some(Priority::P1),
        gpu_mode: GpuMode::Exclusive,
        ram_gb: 0.0,
        interruptible: false,
        created_at: 1000,
        max_secs: 600,
        no_preflight: false,
        notify_target: None,
    };
    let snap = ClusterSnapshot {
        nodes: vec![node.clone()],
        queued: vec![mkq("w60")],
        ..ClusterSnapshot::default()
    };
    // exactly 60s remaining: admitted, capped to 60 - 30 = 30s
    let acts = decide(&snap, 1000);
    assert!(acts.iter().any(
        |a| matches!(a, Action::Grant { lease_id, effective_max_secs: 30, .. } if lease_id == "w60")
    ));

    node.pause_window = PauseWindowState::Open {
        until_epoch: Some(1059),
    };
    let snap2 = ClusterSnapshot {
        nodes: vec![node],
        queued: vec![mkq("w59")],
        ..ClusterSnapshot::default()
    };
    let acts2 = decide(&snap2, 1000);
    assert!(acts2.iter().any(|a| matches!(a, Action::Defer { lease_id, reason: DeferReason::PauseWindowClosed { .. }, .. } if lease_id == "w59")));
}

/// Gang atomicity under half-blocked contention: the gang either takes everything or nothing.
#[test]
fn gang_atomicity_no_partial_grants() {
    let mut q = Vec::new();
    for (i, (id, targets)) in [
        ("gang-ab", vec!["gpu-1", "gpu-2"]),
        ("solo-a", vec!["gpu-1"]),
    ]
    .iter()
    .enumerate()
    {
        q.push(QueuedRequest {
            lease_id: (*id).into(),
            ticket: format!("{id}.json"),
            seq: i as u64 + 1,
            targets: targets.iter().map(|s| (*s).into()).collect(),
            owner: format!("owner-{id}"),
            priority: Some(Priority::P1),
            gpu_mode: GpuMode::Exclusive,
            ram_gb: 0.0,
            interruptible: false,
            created_at: 100,
            max_secs: 300,
            no_preflight: false,
            notify_target: None,
        });
    }
    // gpu-2 already exclusively held by an active lease: gang must not partially take gpu-1.
    let mut nodes = vec![
        NodeState::healthy_local("gpu-1", 64.0, 50.0),
        NodeState::healthy_local("gpu-2", 64.0, 50.0),
    ];
    nodes[1].active_lock_exclusive = true;
    let snap = ClusterSnapshot {
        nodes,
        queued: q,
        ..ClusterSnapshot::default()
    };
    for act in decide(&snap, 200) {
        if let Action::Grant {
            lease_id, targets, ..
        } = act
        {
            assert_eq!(
                lease_id, "solo-a",
                "only the solo job on the free node may grant"
            );
            assert_eq!(targets, vec!["gpu-1".to_string()]);
        }
    }
}

/// Statically impossible RAM requests must never starve valid jobs behind them.
/// Regression probe for the head-of-line reservation starvation mechanism:
/// an impossible high-priority job defers on RAM every tick but its head-of-line
/// reservation blocks every later GPU job on the same target forever.
#[test]
fn impossible_ram_never_starves_valid_jobs() {
    let mut nodes = vec![NodeState::healthy_local("mac-a", 64.0, 60.0)];
    nodes[0].ram_safety_margin_gb = 16.0;
    let mk = |id: &str, prio, ram: f64, seq: u64| QueuedRequest {
        lease_id: id.into(),
        ticket: format!("{id}.json"),
        seq,
        targets: vec!["mac-a".into()],
        owner: format!("owner-{id}"),
        priority: Some(prio),
        gpu_mode: GpuMode::Exclusive,
        ram_gb: ram,
        interruptible: false,
        created_at: 100,
        max_secs: 300,
        no_preflight: false,
        notify_target: None,
    };
    // 200 GB can never fit in 64 - 16 = 48 GB; it must not block the valid 4 GB job behind it.
    let snap = ClusterSnapshot {
        nodes,
        queued: vec![
            mk("huge-p0", Priority::P0, 200.0, 1),
            mk("small-p1", Priority::P1, 4.0, 2),
        ],
        ..ClusterSnapshot::default()
    };
    let acts = decide(&snap, 200);
    assert!(
        acts.iter().any(|a| matches!(a, Action::Grant { lease_id, .. } if lease_id == "small-p1"))
            || acts.iter().any(|a| matches!(a, Action::RejectFatal { lease_id, reason: FatalReason::InvalidRequest { .. } } if lease_id == "huge-p0")),
        "valid job must not starve behind a statically impossible RAM request: {acts:?}"
    );
}

/// Exact-seed regression for the invariant-7 starvation bug found by this fuzzer.
///
/// Before the fix, these seeds violated invariant 7 (zero lost jobs): statically
/// impossible RAM requests deferred forever with no fatal outcome, and their
/// head-of-line GPU reservations starved every valid job queued behind them:
///   - seed 17605546550825757757: one lone impossible job never resolved at all
///     (drain stuck with zero active leases on a healthy cluster)
///   - seed 11046830319333509529: a valid P0 exclusive gang starved behind
///     impossible reservations with zero active leases (legacy FIFO collapse)
///   - seed 3365224612459438092 / 2472576127131946439: GPU jobs whose RAM could
///     never fit under the Mac GPU wired-memory cap starved entire valid queues
///
/// Root cause: `evaluate_queued_request` had no static impossibility rejection, so
/// `RamBudgetExceeded` defers repeated forever while `blocked_by` reservations
/// (re-created every single tick because deferral always precedes any grant)
/// blocked every later GPU request on the same targets. Fixed in `src/scheduler.rs`
/// by rejecting requests whose RAM can never fit (`requested + baseline + margin > total`,
/// or `requested + baseline > wired cap` for GPU jobs) with `FatalReason::InvalidRequest`.
///
/// These scenarios now complete their full chaos + drain cycles with zero violations.
#[test]
fn regression_seeds_impossible_ram_starvation() {
    for seed in [
        17605546550825757757u64,
        11046830319333509529,
        3365224612459438092,
        2472576127131946439,
    ] {
        let mut sim = Sim::new(seed, false);
        sim.run(); // panics with full detail if any invariant is violated
    }
}
