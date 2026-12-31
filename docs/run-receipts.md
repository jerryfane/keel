# Attached run receipts

The usage page is built from these receipts; see [usage-page.md](usage-page.md).

Schema: `keel.attached-run-receipt/1`

Every `keel run` writes one receipt. The writer is the `keel run` process itself (the
supervisor), which also holds the lease. `keel enqueue` jobs do not get one: their record is
in `keel queue --history --json`.

## Reading

```sh
keel receipt keel-0123456789abcdef    # the runs of one lease
keel receipt --job-key eval           # runs started with this job key
keel receipt --tag campaign=qwen4     # runs with this label; repeat --tag to require several
keel receipt --owner bench --since 2026-01-31T18:00:00Z --until 2026-02-01T06:00:00Z
keel receipt --limit 5                # the newest runs
```

Reading changes nothing. The output is JSON, newest run first:

- `receipts[].receipt`: the stored receipt (a legacy `"waited_for": "cpu"` is normalized to `"wait_cause": "cpu"`).
- `receipts[].status`: `requested`, `granted`, `running`, `closed` or `unknown`.
- `receipts[].observed`: only for unfinished receipts. What this read saw: whether the supervisor
  and the command are `alive`, `gone` or `unverifiable`. It is not stored.
- `matched`: how many readable receipts fit the filter, including those beyond `--limit` (20 by
  default). `truncated` is true when some of them are not listed.
- `pruned_through`: retention deleted at least one receipt requested at this time and none requested
  later. Null when it never deleted any.
- `unreadable`: files that could not be read as receipts. With `--job-key`, `--tag` or `--owner` it
  can name files of other runs, because these fields could not be checked.

`--since` includes its own moment, `--until` does not. Both compare with `requested_at`.

### Accounting for every run of a campaign

Tags are optional, so a run can lack them. List the campaign's whole period by `--owner` and time,
and compare it with the tagged runs. The list is complete only if `truncated` is false, `unreadable`
is empty and `pruned_through` is null or before the period. Even then it cannot show runs that have
no receipt (see [below](#what-is-unknown-stays-unknown)), so compare it with your own log of
attempts.

The exit code is 0 when at least one receipt was found, otherwise 1. You only see receipts of
your own account in the configured lock directory.

## Fields

| Field | Meaning |
| --- | --- |
| `lease_id`, `run_id` | The lease, and this run of it. A reused `--lease-id` gives a second receipt and never overwrites the first. |
| `owner`, `uid`, `job_key_sha256` | Who asked. The job is bound by the SHA-256 of `--job-key`, null without one. The command line is never stored. |
| `boot_id` | The boot session of the machine: `kern.bootsessionuuid` on macOS, `/proc/sys/kernel/random/boot_id` on Linux. |
| `tags` | Labels given with `keel run --tag NAME=VALUE`, such as a campaign, trial or attempt. Keel gives them no meaning. Up to 16, each name once. |
| `request` | What was asked, including `cpu` (`--cpu`, when given), `max_secs` (`--max`) and `queue_timeout_secs` (`--timeout`). 0 means no limit. |
| `requested_at`, `queue_deadline_at` | When the run asked, and until when it would wait in the queue. **This is not a lease expiry.** |
| `waited_for`, `wait_cause` | What kept the run waiting longest, when it waited. Legacy causes are stored in `waited_for`; newer causes such as `cpu` are stored in `wait_cause` so older binaries ignore the unknown field. Read `wait_cause` first, and `waited_for` otherwise. |
| `grant` | Null until the lease was acquired. Then the targets, GPU mode, RAM, CPU cores (when reserved) and run limit actually granted. A pause window can make `grant.max_secs` shorter than `request.max_secs`. |
| `grant.granted_at` | Read from the clock right after the lease was acquired, before the command starts. |
| `grant.started_at` | Read right after the command was started. The run limit counts from here, not from `granted_at`. |
| `grant.lease_expires_at` | `started_at` plus `grant.max_secs`. Null before the start and when there is no limit. |
| `supervisor`, `command` | PID and start time of both processes. |
| `end` | Null until the supervisor closed the receipt. |
| `end.reason` | See below. |
| `end.keel_exit_code` | What `keel run` exited with; null when it reported an error instead. |
| `end.command_exit_code`, `end.command_signal` | The command's own status, only when the supervisor collected it. With `--remote` this is the status of the local `ssh` process. |
| `end.command_ended_at` | When the supervisor collected the command's exit status. It normally looks ten times a second, so the command ended at most about 0.1 s earlier. It cannot look while a remote pause-window check (up to 12 s) blocks it; then the time can be that much late. Null when it got no status. |
| `end.locks_dropped_at` | Read right after the supervisor dropped its own locks. Null without a grant. |
| `end.released_at` | When nothing held the lease any more. Equal to `locks_dropped_at` when no other process had the lease's locks at that moment. If the two differ, the last such process let go somewhere between the two times. Null without a grant, with leftover processes, when that could not be checked, and with `remote_unverified`. |
| `end.held_ms` | From `granted_at` to `released_at` on the monotonic clock. Null whenever `released_at` is. |
| `end.leftover_processes` | True when a process started by the command still held the lease's inherited locks, also one that detached itself. The lease is then still held. Always false with `--gpu none`: such a run has no locks to inherit, so surviving processes do not hold it. A surviving process can still hold the `--job-key`. Null without a grant or when it could not be checked. |
| `end.remote_unverified` | True when Keel could not verify that the `--remote` command stopped, for example after a network failure. It can still be running, and Keel fences the target. `reason` then only describes the local `ssh` process. |

### End reasons

| Reason | Granted | Meaning |
| --- | --- | --- |
| `queue_timeout` | no | No lease within `--timeout` |
| `interrupted_before_grant` | no | Signalled while waiting |
| `queue_error` | no | The queue refused the run |
| `start_failed` | yes | The command could not be started |
| `command_exited` | yes | The command ended by itself |
| `interrupted` | yes | Signalled while running |
| `lease_expired` | yes | The run limit was reached |
| `yielded` | yes | Stopped for higher-priority work |
| `pause_window_closed` | yes | The machine's pause window closed |
| `wait_error` | yes | The operating system could not report on the command |

`keel release` signals the supervisor of an attached run, exactly like Ctrl-C. The receipt cannot
tell the two apart, so both are `interrupted`.

## Clocks

- All times ending in `_at` are UTC wall-clock times of the machine running `keel run`, in RFC 3339
  with milliseconds. A clock correction can make them jump.
- Keel enforces both limits on the monotonic clock, not on the wall clock. `lease_expires_at` and
  `queue_deadline_at` are the wall-clock times these limits were due when they were written.
  Sleep and clock corrections move the real moment.
- `held_ms` is measured on the monotonic clock. Time asleep is not counted.
- Each time is read when the step happens and never derived from another one, except the two due
  times above.

## What is unknown stays unknown

- An unfinished receipt whose supervisor is gone (killed, crash, power loss) reads as `unknown`.
  Nothing ever adds an end to it, also not `keel daemon`. Do not treat the last known time, the
  expiry or the time of reading as a release. If `observed.command` is `alive`, the command is still
  running and still holds the lease.
- After a power loss or a system crash the last steps can be missing or the file can be unreadable. An `unknown`
  receipt without a grant is therefore not proof that nothing was granted.
- Runs from before this feature have no receipt, and none is created for them.
- A receipt that cannot be written never stops a run or changes its exit code. Keel prints a
  warning. No receipt is therefore not proof that there was no run.
- Keel sees remaining holders through a pipe that the command inherits together with the locks.
  This assumes that a process keeps or closes its inherited files together. One that closes only
  the pipe and keeps a lock file is not seen, and `released_at` is then wrong.
- When processes are left behind, `keel run` waits up to 0.1 s for them before it exits. Its own
  locks are already dropped then.
- A run refused before it entered the queue (bad arguments, duplicate `--job-key`) has no receipt.
- Receipts are ordinary files of the submitting account (mode 0600), not signed. They are evidence
  against mistakes, not against someone with that account.

## Retention

Receipts are kept for 62 days and at most 10,000 per account. Starting an attached run deletes what
is over a limit, oldest first, but never the receipt of a live run. They are in
`<lock_dir>/receipts/`. Copy what you need for longer.

## Compatibility

Receipts are an addition. The queue, tickets, job records, `keel why` and `keel queue` are
unchanged, and an older Keel ignores the directory. Readers must ignore fields they do not know. A
changed meaning gets a new schema number. Newer wait causes such as `cpu` are stored in
`wait_cause` instead of `waited_for` so older binaries still load the receipt (ignoring the unknown
field), and unknown wait causes are read as none.
