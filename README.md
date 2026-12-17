# Keel

**Keep local GPUs, RAM, and model servers from colliding—across any Apple Silicon Mac or Linux NVIDIA machine.**

I built Keel as a single Rust binary to govern my local compute machines without heavy cluster orchestrators. See free memory, live model slots, and who owns each GPU in one view. Put interactive chat ahead of background agents and batch jobs, and queue heavy GPU or RAM runs without OOM crashes or stale locks.

![Rust](https://img.shields.io/badge/Rust-b7410e?style=flat-square) ![macOS + Linux](https://img.shields.io/badge/macOS_%2B_Linux-0969da?style=flat-square) ![Zero prompt logging](https://img.shields.io/badge/zero_prompt_logging-15803d?style=flat-square) ![Experimental](https://img.shields.io/badge/experimental-b45309?style=flat-square)

[Quickstart](#quickstart) · [Example output](#example-output) · [Architecture](#architecture) · [How it works](#how-it-works) · [Privacy, safety, and limits](#privacy-safety-and-limits)

| I want to… | Use | What you get |
|---|---|---|
| Check free RAM, GPUs, and model slots | `keel status`<br>`keel dashboard`<br>`keel web` | A phone-friendly summary in GB (`--wide` for a desktop table, `--json` for scripts), an offline dark-mode HTML snapshot, or a live strictly read-only Fleet Console (`127.0.0.1:18910`) |
| Keep interactive chat fast under agent or batch load | `keel gateway` | A priority streaming HTTP/1.1 + SSE proxy (`P0` interactive, `P1` agents, `P2` batch) in front of any OpenAI-compatible server |
| Run heavy GPU or RAM jobs without collisions | `keel run`<br>`keel enqueue` | Kernel-enforced single, multi-GPU, or gang locks, `--node auto` placement, host RAM budgets, cross-user VRAM detection, and crash-safe remote cleanup |

Runs entirely on your machines. No account, nothing uploaded, zero prompt or response logging. Works on a single machine (one Apple Silicon Mac or one Linux NVIDIA box) or any mix of Macs and Linux NVIDIA servers (RTX, A100/H100, multi-GPU hosts, or unified-memory NVIDIA boxes) over SSH. **This is early, experimental software.**

## Quickstart

Requires Rust 1.88+ on macOS or Linux:

```sh
git clone https://github.com/plotarmordev/keel.git
cd keel
cargo build --release
```

The release binary is at `target/release/keel` (~6 MB on disk, ~5–12 MB RAM at runtime):

```sh
./target/release/keel status --live
```

To configure multiple machines, copy the starter config and edit it:

```sh
mkdir -p ~/.config/keel
cp examples/keel.example.toml ~/.config/keel/keel.toml
```

Run the test suite:

```sh
cargo test
```

### Set up with a coding agent

Paste this into Claude Code, Codex, Cursor, or whichever coding agent you use:

```text
Help me set up Keel on my machine(s): https://github.com/plotarmordev/keel
Read its README.md and examples/keel.example.toml first, and follow them.

1. Build `keel` from source with `cargo build --release` (or check if Rust is installed first).
2. Ask me which machines I want to track (my local Mac or Linux box, plus any remote
   Linux NVIDIA machines reachable over SSH), any custom gang groups I want (like `all-gpus`),
   and any local OpenAI-compatible model server URLs I want monitored.
3. Write a clean `~/.config/keel/keel.toml` based on `examples/keel.example.toml` (keep my local
   config out of git).
4. Run `keel status --live` and show me the result in plain words: free RAM in GB, GPU
   activity, and whether each configured server is healthy.
5. Only if I ask, help me put `keel gateway` in front of a model server using
   `examples/gateway.toml` or set up background `keel collect` / `keel daemon`.

Don't restart, stop, or reconfigure any running model servers yourself.
```

## Example output

A mixed Apple Silicon Mac + two Linux NVIDIA servers (`keel status`):

```text
Keel: 268.4/384.0 GB free | Queue: 1
  MAC          68/192 GB (124 free)    14% GPU          free
  GPU1         24/64 GB (40 free)      88% 395W 69°C    bench-worker (+1 q)
  GPU2         24/128 GB (104 free)    0% 18W 38°C      free
  svc qwen-32b-q4        :8080 1/4 (q 0 · P0:1 P1:0 P2:0) · cache 74%
  svc llama-70b-fp8      :8000 3/4 (q 2 · P0:0 P1:1 P2:2) · cache 81%
24h (24.0h cov): MAC 38% · GPU1 71% · GPU2 19% | tok 4.82M | idle 112.4 GB·h
```

If someone starts a manual job outside Keel (for example, an interactive CUDA script over SSH or an unleased Metal benchmark on a Mac), Keel flags it on the next probe (15 s by default, or right away with `--live`) and blocks automated jobs from colliding with it:

```text
ALERT: external/manual GPU activity active (automated jobs blocked)
  GPU1         41/64 GB (23 free)      97% 430W 74°C    external/manual
```

## Architecture

Keel keeps all state on local disk (no external database, broker, or control plane):

- **Telemetry collector (`keel collect`)**: samples host memory every 5 s (`memory-<host>.json`) and GPU/service state every 15 s (`state.json` + SQLite WAL history in `keel.db`).
- **Scheduler & lock directory (`keel run`, `keel enqueue`)**: pure priority scheduler backed by POSIX `flock` lockfiles and atomic JSON tickets under `<lock_dir>/<target>/`.
- **Supervisor daemon (`keel daemon`)**: reaps orphaned remote `systemd --user` scopes, restarts lost durable-queue waiters, and flushes deferred notification outbox entries.
- **Read-only Fleet Console (`keel web`, `keel dashboard`)**: server-rendered HTML + JSON endpoints (`/api/state`, `/api/history`) backed strictly by local state files and read-only SQLite queries.
- **Priority inference gateway (`keel gateway`)**: standalone Tokio + Hyper HTTP/1.1 + SSE streaming proxy with strict priority lane reservations and large-prefill staggering.
- **Optional guest sandbox adapter (`keel guest`)**: outbound-SSH bridge and Linux forced-command relay for single-tenant disposable container execution.

## How it works

Keel is **device-agnostic** and **model-agnostic**. Configure machines, groups, services, and hooks in `~/.config/keel/keel.toml` (see [examples/keel.example.toml](examples/keel.example.toml)).

### 1. Live status and Fleet Console (`keel status`, `keel collect`, `keel dashboard`, `keel web`)

- **Any Apple Silicon Mac** (`kind = "macos"`): reads unified memory via `sysctl` + `vm_stat`, Metal activity via `ioreg`, and optional process hints.
- **Any Linux NVIDIA box** (`kind = "linux-nvidia"`): reads `/proc/meminfo`, `nvidia-smi`, and per-PID `/proc/<pid>/cgroup`—either locally on a standalone Linux machine or over multiplexed SSH for remote boxes.
- **Per-GPU isolation & external VRAM detection**: set `gpu_index = 0` (or `gpu_pci_bus_id = "00000000:01:00.0"`) on multi-GPU hosts so telemetry, preflight checks, and `CUDA_VISIBLE_DEVICES` all bind to the exact same GPU. Keel also checks `memory.used` and `memory.total` and fails closed when unattributed VRAM exceeds `external_gpu_mem_mb` (default `2000`, set `0` to disable), catching cross-user GPU jobs even when `nvidia-smi --query-compute-apps` hides other users' PIDs.
- **Any OpenAI-compatible server**: auto-discovers the loaded model via `/v1/models`, reads `/health`, `/metrics`, and `/keel/stats`, and tracks 24-hour utilization and idle model RAM in SQLite (WAL mode). All sizes are reported in decimal **GB / MB / TB**.
- **Strictly read-only Fleet Console (`keel web`)**: serves one self-contained, phone-friendly page rendered on the server (`GET`/`HEAD` only, loopback `127.0.0.1:18910` by default, zero external assets, strict CSP). Per machine it shows GPU %, power, temperature, free and total RAM, and who holds it now (a lease owner, `external/manual`, `resident service`, or `free`), with utilization bars and a GPU/RAM sparkline for the last 6 hours, 24 hours, or 7 days.

### 2. Priority streaming gateway (`keel gateway`)

Sit `keel gateway` in front of vLLM, SGLang, llama.cpp, MLX, Ollama, or any other OpenAI-compatible server:

- **Three strict priority classes (`P0` > `P1` > `P2`)**: reserves dedicated lanes for interactive traffic (`P0`), caps automated agents (`P1`), and expands background batch jobs (`P2`) automatically overnight or when `P0` is idle.
- **Dual-port isolation**: run an interactive/agent listener (e.g. `:8888`) and a forced-batch listener (e.g. `:8889`) backed by the same concurrency controller.
- **Large-prefill stagger**: prevents concurrent large prompts (or chunked requests) from stalling interactive time-to-first-token, freeing the prefill slot as soon as the first token streams.
- **Zero body inspection**: streams HTTP/1.1 + SSE untouched. Request/response bodies are never buffered or logged; API keys are hashed in memory with SHA-256.

See [examples/gateway.toml](examples/gateway.toml).

### 3. Crash-safe queue, leases, and memory guard (`keel run`, `keel enqueue`, `keel daemon`)

- **Single & gang locks**: acquire one machine (`--node gpu-node-1`) or any user-defined group (`--gang all-gpus`) using kernel `flock` in canonical sorted, all-or-nothing non-blocking order. If a process dies or receives `SIGKILL`, the OS releases its local lock automatically.
- **Auto placement (`--node auto`, alias `any`)**: run on whichever configured machine satisfies `--ram`/`--gpu` right now, freest first (fewest live leases, then most free RAM). `--kind linux-nvidia` or `--kind macos` narrows the candidates, and `--remote` keeps only machines with an `ssh_host`. Machines with a busy lock, a closed pause window, unattributed GPU use, or a failed preflight are skipped. When none is free, the lease waits in every candidate's queue and starts on the first one that frees; `keel queue` shows it as `auto:<candidates>` until then. The command receives `KEEL_SELECTED_NODE` (and `KEEL_SELECTED_SSH_HOST` when the machine has one); with `--remote` it runs on the selected machine.
- **Device-agnostic host RAM guard**: declare a job's peak memory with `--ram` (decimal GB). `keel collect` samples macOS and Linux hosts every 5 seconds; new RAM reservations wait if telemetry is stale, OS memory pressure rises (macOS VM pressure or Linux PSI / low `MemAvailable`), or free RAM drops by 12% of the host's detected total in 15 seconds. After a hold, the host must stay at normal pressure with restored headroom for 60 seconds. By default Keel keeps 28% of detected host RAM free across all GPU targets sharing a host (`min_free_ram_pct`, `min_free_ram_gb`, and `memory_cooldown_secs` can override per node). `--no-preflight` does not bypass the RAM gate.
- **Memory incident logs**: `memory-incidents.jsonl` in `state_dir` (or node `memory_log_dir`) records one bounded entry per hold episode (process-tree RSS, lease IDs, and recent RAM, pressure, and swap-out rates). Current and rotated logs are capped at 1 MB each, with zero command lines or environment variables collected.
- **Crash-safe remote scopes (`--remote`)**: launches remote Linux jobs inside `systemd-run --user --scope` and verifies the remote scope has stopped before releasing the lock. If a local runner crashes, `keel daemon` fences the target and reaps the orphaned remote scope.
- **Durable non-blocking queue**: `keel enqueue` persists a job record to disk, starts a detached waiter in the unified priority queue, and returns a lease ID. If the waiter dies or the host restarts before launch, `keel daemon` starts a new waiter without losing queue position. Every terminal outcome (finished, failed, cancelled with `keel release`, expired after `--timeout`) is written to the job log, delivered via `notify_command`, and visible in `keel why <id>` and `keel queue --history` for seven days.
- **Duplicate protection (`--job-key`)**: pass a stable opaque `--job-key` when retrying. Within the same account and lock directory, a queued or still-running job with that key is refused until it exits.
- **Reliable notifications (`--notify`)**: runs your configured `notify_command` via direct `exec` (no shell) with `notify_clear_env` stripped, audits outcomes in `<state_dir>/notify.log`, and retries deferred deliveries via `keel daemon` for up to 24 hours. Set `KEEL_NOTIFY_DRY_RUN=1` to log notices without executing `notify_command`.

```sh
# Exclusive local run with a 48 GB RAM budget and 2-hour max TTL
keel run --node mac-workstation --ram 48 --gpu exclusive --max 2h -- ./bench.sh

# Non-blocking background job on a remote GPU with start/finish notification
keel enqueue --node gpu-node-1 --remote --prio p2 --notify worker-a -- python3 eval.py

# Any free NVIDIA machine; the command learns where it landed
keel run --node auto --kind linux-nvidia --ram 8 -- sh -c 'ssh "$KEEL_SELECTED_SSH_HOST" ./job.sh'
```

### 4. Thermal guard (`[thermal]`)

Optional and off by default. Set GPU temperature thresholds in `keel.toml` to keep new GPU work off a hot machine:

- **Warn** at `warn_c`: `keel status`, the status card, and the web console highlight the machine and its temperature.
- **Hold** at `hold_c`: new GPU leases (`--gpu exclusive` and `--gpu shared`) wait in the queue until the GPU cools to `resume_c` (default: 5 °C below `hold_c`).
- **Per-machine overrides**: `[thermal.nodes.<name>]` overrides shared values for one node.
- **Operator guidance**: `advice` is displayed with warnings and holds (for example, a power cap hint).

The guard uses temperatures recorded by `keel collect` or `keel daemon`. A hold survives missing samples for up to 15 minutes before failing open. Removing `[thermal]` disables enforcement immediately. It never stops already-running jobs, never holds `--gpu none` jobs, and `--no-preflight` skips it.

```toml
[thermal]
warn_c = 82.0
hold_c = 85.0
resume_c = 76.0
advice = "stagger heavy jobs across nodes"
```

### 5. Restricted Linux guest adapter (`keel guest`, opt-in / experimental)

For single-tenant isolated jobs on a dedicated Linux NVIDIA host, `keel guest` pairs an outbound SSH bridge on the controller (`keel guest bridge --target gpu-node-1` or `[guest]` in `keel.toml`) with a forced-command Linux relay (`keel guest relay`) and an independent 1-second memory/worker watchdog (`keel guest watchdog`).

- **Configuration**: root-owned `/etc/keel-guest.toml` on the Linux host specifies `mapped_uid` (>= 65536), `image` (pinned local Docker image ID `sha256:<64 hex>` with no declared volumes), `target` (matching the configured node name), and optional `owner` (default `"guest"`), `socket` (default `"/run/keel-guest/guest.sock"`), `ledger` (default `"guest.json"`), and `floor_kb` (default `16000000`).
- **Isolation**: the SSH channel carries only resource requests and lease capabilities—never guest `argv`, paths, or output. The relay binds the local Unix socket (`0660`, verified via `SO_PEERCRED` against `mapped_uid`), copies only bounded regular files from `/srv/keel-guest/workspace` (512 MB, 8192 entries, no symlinks or hard links), and runs disposable `--network=none --read-only --cap-drop=ALL` containers using NVIDIA CDI GPU 0.
- **Socket protocol**: send one newline-terminated JSON object per connection (max 16384 bytes) to the configured socket, keeping the connection open for replies (`run`, `enqueue`, `status`, `cancel`):

```json
{"op":"run","request_id":"0123456789abcdef0123456789abcdef","kind":"gpu","ram_gb":8,"seconds":60,"workspace":"project","argv":["python3","test.py"]}
```

> **Experimental status**: macOS and Linux builds plus unit and admission-fence tests pass, while live Linux multi-user GPU isolation, watchdog deadman timing, and crash-recovery checks should be tested end-to-end on your own host before exposing the guest socket to untrusted users. The 1-second memory watchdog cannot guarantee recovery from a GPU driver hang or instantaneous allocation spike.

## Privacy, safety, and limits

| Question | Short answer |
|---|---|
| Where does my data go? | Nowhere. Everything runs locally on your machines and private network |
| Are prompts or model outputs logged? | Never. The gateway streams bodies untouched and records only timing, byte counts (suppressible per caller), and status codes |
| What hardware is supported? | Any Apple Silicon Mac (macOS) and any Linux machine with NVIDIA GPUs (RTX, A100/H100, multi-GPU servers, or unified-memory NVIDIA systems), local or over SSH |
| Does it support Windows? | Not yet—Keel relies on POSIX `flock`, Unix signals, and `systemd` user scopes on Linux |
| Will it touch my running model servers? | No. Monitoring is read-only; the gateway is opt-in and never restarts or reconfigures backends |

**Current limits:**

- Host RAM admission gates read live memory on local machines and cgroup-scoped remote memory when `keel collect` runs; remote commands launched outside `systemd --user` scopes keep their full declared RAM reserved until exit.
- `--remote` requires passwordless SSH and an active `systemd --user` session on the target Linux machine.
- Queue recovery needs `keel daemon` running as the account that queued the job. A restarted waiter inherits the job's working directory and only the environment variable names listed in `job_env_keep`. Per-job logs under `<state_dir>/jobs/` are not auto-pruned yet.
- Keep your local `keel.toml`, API keys, and private IP rules out of Git (`.gitignore` already excludes `*.local.toml` and `.env*`).
- The thermal guard only holds new GPU leases; already-running jobs keep running, and machines without GPU temperature telemetry (such as Apple Silicon) are never held.

[Example cluster config](examples/keel.example.toml) · [Example gateway config](examples/gateway.toml) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache 2.0 license](LICENSE)
