# Usage page

`keel web` shows the usage page at `/` when the config has exactly one node: who uses the machine now,
how well it was used, by whom, who waited, when it is quiet, and which time was lost. With several
nodes, `/` stays the console, and the console is always at `/console`.

The range is in the address (`/?hours=6`, `24`, `168` or `720`), zoom and project filter behind the `#`.
Dates and hours are Dubai time, whatever the viewer's own time zone.

## What the numbers mean

- **In use**: time with at least one Keel run or CI job running. Overlapping runs count once.
- **Graphics busy**: time with a graphics load of 10 % or more. Drawing the screen stays below that.
- **Hours of a project**: time with at least one of its runs going on; the hint also gives the sum.
- **Wait**: from asking to starting. The reason of a wait is recorded by `keel run` since this version;
  older runs show the runs that were active meanwhile, marked as an estimate.
- **Probably until**: the usual (median) duration of the same job, never a promise.
- Something that was not measured is left out or hatched, never shown as 0.

Keel runs come from the [run receipts](run-receipts.md), load from the telemetry store. Both are kept
for 62 days. Processor load is recorded by `keel collect` since this version.

## CI jobs

`ci_runs_path` names a JSON file with the jobs of a CI service, written by something else:

```json
{
  "schema": "keel.ci-runs/1",
  "generated_at": "2026-12-26T11:06:40Z",
  "since": 1797120000,
  "runs": [
    ["my-app", "test", "iphone app", 1798269000, 1798269060, 1798269600, "succeeded"]
  ]
}
```

`since` is the time from which the list is complete. One entry is
`[project, kind, part, asked, started, finished, state]`. Times are epoch seconds, and
`part`, `started` and `finished` may be null. States: `queued`, `preparing`, `running`, `succeeded`,
`failed`, `timed_out`, `cancelled`, `interrupted`; anything else is shown as unknown. The writer
replaces the file as a whole. At most 4 MiB and 20,000 jobs are read; a damaged file or another
`schema` hides the CI jobs.

## Data

`GET /data?now` answers the present state (the page asks every 5 seconds), `GET /data?hours=24` the
runs and load of a range. Answers for a range are computed once and kept for 50 seconds, for 30 days
4 minutes. Neither contains command lines, paths or lease labels beyond the project name. A Keel run
carries its run ID, which is the time it was asked for and the process ID of its `keel run`.
