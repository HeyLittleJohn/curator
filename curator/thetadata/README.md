# ThetaData backfill

ThetaData lives in the curator package and is invoked as:

```bash
uv run curator theta --help
```

`curator theta plan` queues jobs. `curator theta backfill --start --end` and `curator theta load-day --date` download them. Quotes, OHLC, and first-order greeks use the job interval (60s for calendar DTE 0-5, 900s otherwise) inside a default window of 125 listed strikes on each side of ATM. ATM is the listed strike nearest the median put-call forward at the first bar of that response; the chain center is used when the open has no two-sided strike. `underlying_price` is not an input. `--strike-range all` keeps the full chain. Open interest and EOD always keep the full chain and, when a session has more than one selected expiration, one `expiration=*` request covers that session. The progress row uses the latest expiration as its key and stores the covered expirations. Near-dated 1-minute quotes also coalesce into one `expiration=*` request per session with `max_dte` set to the farthest covered calendar DTE when more than one near-dated expiration is pending; this is enabled by default and controlled by `THETADATA_BULK_1M_QUOTES`. One-minute OHLC and greeks stay one expiration. Fifteen-minute quotes, OHLC, and greeks stay one expiration unless `THETADATA_BULK_15M_QUOTES`, `THETADATA_BULK_15M_OHLC`, or `THETADATA_BULK_15M_GREEKS` is set; those default off. Output is counts and `pg_total_relation_size` bytes, plus a projection from 2022-05-16 that scales those measurements by NYSE session count. Those row counts are the sum of `theta.progress.row_count` for done and failed jobs in the range. `--exact-counts` scans the fact tables instead. Insert batches default to 50000 rows (`--batch-size`, `THETADATA_BATCH_SIZE`). Schema migrations are a separate Alembic chain from the repository-root history (head `34551fa734e8`):

```bash
uv run curator theta db upgrade
uv run curator theta db current
uv run curator theta db downgrade base
uv run curator theta db upgrade --sql
```

The URL comes from `--database-url` or `THETADATA_DATABASE_URL` and is not printed. Tables live in schema `theta` inside the `markets` database. `theta.alembic_version_theta` is the only version table this chain writes.

v3 timestamps are zone-less America/New_York wall times. `curator.thetadata.time.parse_thetadata_timestamp` applies DST and returns a timestamptz value. Strikes are `numeric(12, 3)`, not floats. `quotes` is partitioned by Eastern month on `ts`. A load that includes quotes creates any missing month for the range, and the next three months, once before workers start. Months that already exist are not locked. `underlying_price` is stored for greeks and IV only and is not the SPX spot source.

The Python backfill uses curator's aiomultiprocess pool: one uvloop event loop per worker process, and child concurrency 1. `--workers` defaults to 8. In-flight HTTP requests share one gate created in the parent's spawn context and installed in every worker. The gate starts at 4, the Options Standard account cap, and can be lowered. It probes one slot higher, up to `THETADATA_API_CONCURRENCY_MAX` (default 8), only after a window of completions shows a higher request rate without latency rising more than 20 percent. A 429, a timeout, or a failed probe brings it back down, and the sustained cap stays at 4 until that proof. The HTTP slot is released before the body is parsed and before the database write, so the extra workers keep the account busy. A lock file (`THETADATA_LOCK_PATH`, default `/tmp/curator-theta.lock`) stops a second backfill or nightly on the same machine from starting and doubling that cap. The client streams CSV or NDJSON for Options Standard endpoints only: option expirations, strikes, contracts, quote, OHLC, open interest, EOD, and first-order greeks with IV. `greeks/all`, second- and third-order greeks, and `trade_greeks` raise a subscription error before any request is sent.

## Planner

```bash
uv run curator theta plan --start YYYY-MM-DD --end YYYY-MM-DD [--dataset quotes] [--max-dte 5]
```

The command prints counts only. Expirations come from `option/list/expirations?symbol=SPXW`. Sessions are NYSE trading days from `pandas_market_calendars`, including half days and excluding holidays. Nothing before 2022-05-16 is planned: an earlier start is clamped to that floor, and a range that ends before it is refused.

A job is one dataset, one session, and one listed expiration selected to match VolSignals 3D. Calendar DTE 0 through 40 keeps every listed expiration. Weekly Fridays that are not the third Friday are kept through 50. Monthlies (the third Friday, or the Thursday before it when that Friday is an NYSE holiday), quarterlies (those monthlies in March, June, September, and December), and end-of-month (the last listed weekday expiration of the month) are kept through 183, plus the next one of those dates through 220. Dates are never invented. Quotes, OHLC, and first-order greeks use 60-second bars when calendar DTE is 0 through 5 and 900-second bars otherwise. Open interest and EOD are daily, store no interval, and cover the full strike chain. `--max-dte` is an optional extra cap. `--near-dte`, `--weekly-dte`, `--standard-dte`, and `--roll-in-dte` override the windows.

`backfill` keeps about two sessions planned ahead of the one it is downloading, newest session first, so a multi-year range is not queued before the latest session downloads. `--order oldest` walks forward. `nightly` stays oldest-first inside its lookback. A failed job stores sanitized failure text on `theta.progress.error`. A job that exceeds `THETADATA_JOB_TIMEOUT` (default 900 seconds) is requeued once, then failed with reason `timeout`. Failures log a sanitized traceback under `~/curator/.logs/`; `--debug` prints it.

The live expiration list has returned 2305 dates from 2012-06-01 through 2089-06-30. That last date is decades past listed SPXW series and is treated as a ThetaData placeholder. Expirations more than 10 years of 366 days after the plan end are counted as placeholders and dropped. That horizon is not a `max_dte` cap. Dates before the first session simply have negative DTE and produce no jobs.

`theta.progress` is the queue. Statuses are `pending`, `running`, `done`, `failed`, and `empty`. Resume skips `done` and `empty`. Planning a day whose jobs are all finished writes nothing and queues nothing. `failed` rows are requeued. `running` rows older than one hour are reset to `pending` on resume. `interval_s` is stored per job so a later cutoff change does not rewrite a finished row. Claiming is one statement: `UPDATE ... WHERE status = 'pending' ... FOR UPDATE SKIP LOCKED ... RETURNING`. Two worker processes cannot take the same job. The claimed record is a picklable `PlanJob` for the aiomultiprocess pool.

## Backfill order

`curator theta backfill` loads the newest NYSE session first and keeps the next session planned while that work is still in flight. The walk stops at the 2022-05-16 floor. `--order oldest` restores the forward walk. An interrupted run resumes at the newest unfinished session, skipping sessions that are already done or empty.

The claim statement orders by session date, then the shorter bar, then expiration, then dataset. `newest` is `date DESC, interval_s ASC NULLS LAST, expiration DESC, dataset DESC`. A 1-minute chain is claimed before a 15-minute chain, and a daily row sorts last. `oldest` keeps that interval direction: `date ASC, interval_s ASC NULLS LAST, expiration ASC, dataset ASC`. It is not the reverse of newest. `ix_progress_claim` is still `(date, expiration, dataset)`; the new order does not match that index exactly, and the sort of the pending rows is applied after `RETURNING`. A claim that spans dates can include the tail of one session and the head of the next. It cannot skip ahead to an older session while a newer one still has a pending job.

`load-day` is one session. `nightly` keeps the forward walk over its lookback.

Without `THETADATA_DATABASE_URL` the queue stays in memory. With a URL, rows are written to `theta.progress` and the URL is not printed. Apply `curator theta db upgrade` before the first persisted plan.

## Nightly

```bash
uv run curator theta nightly [--lookback 10] [--wait]
```

The command plans today and any unfinished NYSE sessions in the lookback, then loads them oldest session first. The default lookback is 10 sessions and never starts before 2022-05-16. Before 17:15 America/New_York it exits 0. `--wait` sleeps until then. Weekends and NYSE holidays exit 0. A finished window makes no requests and writes nothing. Job failures exit non-zero. The run holds the same lock file and uses the same worker pool and shared request gate as `backfill`. Counts only. The systemd user timer and the enable steps are in `docs/theta-nightly.md`.

## Request timeouts

Full-chain history (`option/history/ohlc` with every strike) can sit silent for 40-50 seconds before the first byte. A single contract is about a second. The client uses a connect timeout, a per-read timeout, and a total timeout for the whole attempt. A body that keeps trickling is cut off at the total. A job that is still running when `job_timeout` elapses is requeued once and then failed, so one hung stream does not idle the other workers.

| Setting | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `api_connect_timeout` | `THETADATA_API_CONNECT_TIMEOUT` | 10 seconds | Time to open the TCP connection |
| `api_read_timeout` | `THETADATA_API_READ_TIMEOUT` | 120 seconds | Time to wait for the next bytes |
| `api_total_timeout` | `THETADATA_API_TOTAL_TIMEOUT` | 300 seconds | Time for one whole attempt, including a trickling body |
| `job_timeout` | `THETADATA_JOB_TIMEOUT` | 900 seconds | Wall clock for one claimed job, including retries and the database write |
| `api_timeout` | `THETADATA_API_TIMEOUT` | unset | Legacy read timeout. Used only when `THETADATA_API_READ_TIMEOUT` is not set |
| `plan_ahead` | `THETADATA_PLAN_AHEAD` | 2 | Sessions kept planned while earlier sessions are still downloading |
| `api_concurrency_max` | `THETADATA_API_CONCURRENCY_MAX` | 8 | Highest HTTP concurrency a measured probe may try |
| `api_concurrency_window` | `THETADATA_API_CONCURRENCY_WINDOW` | 50 | Completed requests between gate decisions |
| `api_concurrency_latency_ratio` | `THETADATA_API_CONCURRENCY_LATENCY_RATIO` | 1.2 | Probe is rejected when median latency grows by more than this |
| `api_concurrency_cooldown` | `THETADATA_API_CONCURRENCY_COOLDOWN` | 30 seconds | Wait after a 429, a timeout, or a rejected probe before raising the cap |

`api_max_retries` (`THETADATA_API_MAX_RETRIES`, default 3) is how many times a read timeout, disconnect, or transient HTTP status is tried again after the first attempt. The delay ceiling starts at `api_backoff_base` (`THETADATA_API_BACKOFF_BASE`, default 0.25 seconds) and doubles until `api_backoff_cap` (`THETADATA_API_BACKOFF_CAP`, default 8 seconds). Each wait is chosen at random between 0 and that ceiling.

A failed job stores the scrubbed reason on `theta.progress.error`. The text is `timeout`, `http_<status>` (such as `http_500`), or the exception class name, then a colon and a short message. A finished row and a requeued row clear the column. The same job is logged at error level with `root`, `date`, `dataset`, `expiration`, `endpoint`, `reason`, and the message. `load-day`, `backfill`, and `nightly` print that breakdown next to the failure count:

```text
jobs_failed=3
failure_reasons=http_500:1,timeout:2
```
