# Batch view

`batch_view_path` in the config names a JSON file about servers that another scheduler books. The web
page lists them under "Batch servers". Keel only shows them: it never queues or reserves anything there.
Without the setting, the section is absent.

```json
{
  "schema": "fleetup.batch-view/1",
  "generated_at": "2026-12-25T12:00:00Z",
  "hosts": [
    {
      "name": "batch-1",
      "state": "open",
      "cpus_total": 12, "cpus_used": 2.3,
      "mem_total_gb": 40, "mem_used_gb": 2,
      "jobs_running": 1, "jobs_waiting": 0,
      "sampled_at": "2026-12-25T11:59:50Z"
    }
  ]
}
```

- `state` is `open` (takes new jobs) or `closed` (takes none now); anything else is shown as unknown.
- `reason` is optional: why a closed host takes no new jobs, in a few plain words (at most 80
  characters), for example `kept free for a timing test until 18:45`.
- CPUs and memory are the share set aside for batch jobs, not the whole server.
- A number that is absent or null is shown as unknown, never as 0.
- The writer replaces the file as a whole, every 2 minutes. After 10 minutes without a new
  `generated_at`, the whole section is unknown; the same holds per host for `sampled_at`.
- `idle` per host is optional: `{"blocked_cpus": 6.4, "blocked_by": "cpu_pressure"}`,
  free processors that no job may take now, and why. Other keys are ignored.
- A file over 512 KiB, a damaged file, or another `schema` is unknown too.

## Routing figures

The optional top-level `routing` says how the other scheduler placed its jobs:

```json
"routing": {
  "schema": "fleetup.batch-routing/1",
  "generated_at": "2026-12-25T12:00:00Z",
  "from": "2026-12-24T12:00:00Z", "to": "2026-12-25T12:00:00Z",
  "jobs": {"ok": 160, "failed": 30, "no_slot": 6, "stopped": 4},
  "wait_min": {"n": 69, "median": 0.2, "p90": 3.6, "max": 11.6},
  "total_min": {"median": 2.5},
  "waited": [{"host": "batch-1", "reason": "memory_full", "jobs": 19, "minutes": 49}],
  "no_slot": [{"cause": "capacity", "short_wait": true, "jobs": 2}],
  "waiting_now": {"jobs": 0, "oldest_min": null, "starving": 0}
}
```

- `wait_min` runs from the request until the job starts, `total_min` (only `median` is shown) until
  its results are back. Absent or null figures are shown as unknown, never as 0 or "none measured
  yet", and never hide a known figure beside them; "No waiting time measured yet" appears only when
  `wait_min.n` is 0.
- In `waited` a job counts once per host and reason: never add the rows up. Rows are sorted by
  `minutes` descending (`no_slot` by `jobs` descending) before being capped at 40.
- `short_wait` marks jobs whose caller allowed less than 5 minutes. `starving` jobs wait over 60 minutes.
- An unknown `reason` or `blocked_by` is shown as "other reason", an unknown `cause` as "reason not recorded".
- After 20 minutes without a new `routing.generated_at`, when `routing.to` lies in the future, or
  when `routing` is damaged, only these figures are unknown; the hosts stay. When `routing.to` is
  more than 20 minutes old, the page titles the section with the window's start and end instead of
  "last ...".
- Other keys are ignored.
