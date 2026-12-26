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
- A file over 512 KiB, a damaged file, or another `schema` is unknown too.
