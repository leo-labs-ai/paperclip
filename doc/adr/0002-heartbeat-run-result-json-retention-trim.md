# ADR 0002 — `heartbeat_runs.result_json` retention: trim oversized outputs in place

- Status: Accepted
- Date: 2026-08-20
- Related: ADR 0001 (run-log lifecycle) — the sibling decision for the *file* side of the same data

## Context

`heartbeat_runs.result_json` is the structured result of an agent run: session
bookkeeping, retry timestamps, summary fields, and — for adapters that capture
them — the run's `stdout` and `stderr` as plain strings.

Measured on production (Postgres 17.10), `heartbeat_runs` is **7,455 MB, of which
7,328 MB (98%) is the TOAST heap**. The table itself is small — **16,986 rows in
3,142 main-heap pages** — so essentially all of its size is output blobs hanging
off it. **4,714 runs older than 30 days hold 4,239 MB** of oversized
`result_json`: **58% of the TOAST heap in 28% of the rows**. The largest single
row is 4,123 kB.

Note the shape carefully, because it differs from the run-log problem ADR 0001
solved. This is not a handful of outlier tenants — better than one run in four,
across the whole history, carries an oversized result. Verbose output is the
norm, not the exception, so a rule that only caught outliers would not help.

The important asymmetry: **the API has never served those blobs.**
`heartbeatRunSafeResultJsonColumn` already projects any row over
`HEARTBEAT_RUN_SAFE_RESULT_JSON_MAX_BYTES` (64 KiB) down to
`left(stdout, HEARTBEAT_RUN_RESULT_OUTPUT_MAX_CHARS)` (4,096 chars) and the same
for `stderr`, and hands back only a whitelist of the remaining fields. The bytes
are stored, backed up, and paid for, but never read.

## Decision

A periodic in-process sweeper (`services/heartbeat-result-retention.ts`) makes
the **stored** row match what readers have always seen, for runs past
`retentionDays` (default 30). It rewrites `stdout`/`stderr` to the same
`keepOutputChars` prefix the API projection uses, and stamps the row with
`truncated` / `truncationReason: 'retention_trimmed'` / `originalSizeBytes` /
`stdoutTruncated` / `stderrTruncated` / `retentionTrimmedAt`.

**Trim, do not null.** `result_json` is not display-only. Several live code paths
read individual keys with no age bound: `resolveExplicitResumeSessionOverride`
reads `.sessionId` for an arbitrary `resumeFromRunId`; the recovery service reads
`.retryNotBefore` / `.transientRetryNotBefore` / `.providerQuotaRetryNotBefore`;
run-liveness reads `.stdout` / `.stderr`; activity and feedback read the summary
fields. Nulling the column would break every one of those, and the damage would
be **self-concealing** — a nulled row stops matching `result_json IS NOT NULL`,
so it never reappears in a re-run of the selector that would have found it.
Trimming preserves every key; only two string values get shorter. A trimmed row
also drops back under the API's size gate, so readers see *more* of it than
before (the whole object rather than the oversized-row whitelist).

**The selector never touches the TOAST payload.** Candidates are chosen with
`pg_column_size(result_json) > maxBytes`, which reads the TOAST *pointer* in the
main heap tuple. Any `->>` on the column instead forces a full detoast +
decompress of every row the scan considers: measured on production, the identical
200-row page took **0.749 s** with the size predicate and **36.778 s** with a
`->>` predicate (49x). The "is there anything actually trimmable here" test
therefore lives in the UPDATE, which only touches ids the selector already
returned.

**Forward-only `(created_at, id)` cursor, carried as exact text.** A row can be
oversized for a reason this sweeper cannot fix — bulk in some field that is
neither `stdout` nor `stderr`. Such a row is selected, not modified, and stays a
candidate. With a plain `LIMIT` the sweep would re-select the same page forever;
ordering by `(created_at, id)` and walking past the last row seen guarantees
progress with no marker column and no `->>` predicate. Those rows are reported as
**`residue`** (`examined - trimmed`); a persistently non-zero residue means
something else in `result_json` has grown large and needs its own look.

The cursor timestamp is selected as `created_at::text` and bound straight back
as an opaque token. **It must never pass through a JavaScript `Date`.**
`created_at` is `defaultNow()`, so stored values carry microseconds — 1,997 of
2,000 sampled production rows have a non-zero sub-millisecond component. A `Date`
holds only milliseconds and `toISOString()` truncates rather than rounds, so a
round-tripped cursor always lands slightly *before* the row it came from. Row
comparison settles on the first element, so `(created_at, id) > (truncated, id)`
is true for that very row: it returns at the head of every subsequent page, the
loop never sees an empty page, and the sweep runs to `itemLimit` — 2,000 full
sequential scans — while trimming nothing. That is not an edge case but the
design's own steady state, since once the backlog clears every remaining
candidate is residue. It also poisons `residue` itself, which would report
`itemLimit` rather than the true count and make the signal below meaningless.
A real-Postgres test seeds rows through the schema default and asserts they carry
microseconds before paging them, so the fixture cannot quietly stop testing this.

**`jsonb_set_lax`, not `jsonb_set`.** `jsonb_set` is STRICT: a NULL `new_value`
makes it return NULL for the **whole** document (`create_if_missing = false`
governs the path, not a null value), which would wipe the session and retry
bookkeeping. Each field is rewritten only when it is genuinely an over-long
string; otherwise the `case` yields NULL and
`jsonb_set_lax(..., false, 'return_target')` leaves the document untouched. An
outer `coalesce(..., h.result_json)` is a second belt for the same failure.

**`updated_at` is preserved deliberately.** This is storage maintenance, not a
change to the run. Bumping it would reorder every "recently updated" view and
make months-old runs look freshly active.

**The stamp has to stay honest, because it is all that is left.** Two details
follow from that. `originalSizeBytes` records the *logical* size
(`octet_length(result_json::text)`), not `pg_column_size` — the API projection
stamps that key from `pg_column_size`, but its value is ephemeral and the row
behind it is intact, whereas this one is the durable record of what was
destroyed, and the compressed stored size can read an order of magnitude smaller
than the text that was actually there. And `stdoutTruncated` / `stderrTruncated`
are OR'd with any value already on the document, so a producer that had already
marked the output truncated cannot be downgraded to `false` by this sweeper —
writing "this output is complete" over something that was already cut short is
the one lie this metadata must never tell.

**Knobs** (env, resolved in `config.ts`; the sweeper reads one resolved config):

- `PAPERCLIP_RUN_RESULT_RETENTION_ENABLED` — set to `false` to stop the sweeper.
  On by default, because the growth it prevents is unbounded and it only trims
  output the API has never served; the switch exists because the rewrite is
  irreversible, and an operator who wants those tails kept must be able to stop
  it without editing code. Compared with `=== "false"` rather than `!== "true"`,
  so a typo'd value leaves retention running rather than silently off.
- `PAPERCLIP_RUN_RESULT_RETENTION_DAYS` (default 30) — runs younger than this are
  never touched.
- `PAPERCLIP_RUN_RESULT_RETENTION_INTERVAL_MS` (default 24h; first sweep ~60s
  after boot, staggered against the run-log archiver's ~2 min).
- `PAPERCLIP_RUN_RESULT_RETENTION_BATCH_SIZE` (default 200 candidate rows per
  batch, clamped to 5,000). The ceiling is not tidiness. The trim binds one
  query parameter per id and PostgreSQL caps a statement at 65,535 of them, so a
  larger batch makes every trim throw; the cursor is function-local, so the
  throw discards it and the next tick restarts from the beginning and fails at
  the same point. Unclamped, an operator impatient with the backlog setting this
  to `100000` would not get a fast sweeper but a permanently wedged one — an
  error in the log every 24h, nothing trimmed, and the table still growing.
- `PAPERCLIP_RUN_RESULT_RETENTION_ITEM_LIMIT` (default 2000 batches per sweep) —
  bounds one sweep, not the backlog.

The size gate and the output cap are **not** configurable. They are pinned to
`HEARTBEAT_RUN_SAFE_RESULT_JSON_MAX_BYTES` and
`HEARTBEAT_RUN_RESULT_OUTPUT_MAX_CHARS` so the stored row and the served row
cannot disagree about what "oversized" means. A unit test asserts the headroom
invariant: worst-case trimmed size must stay under the gate, or every trimmed row
would remain a permanent candidate. Note the units differ — the cap counts
*characters* (`left`/`length`) while the gate counts *bytes* (`pg_column_size`) —
so the worst case assumes every kept character is a 4-byte one:
`2 x 4096 x 4 + 512 = 33,280` bytes against a 65,536 byte gate, a 1.97x margin.
That is pessimistic twice over, since the gate measures the compressed stored
size while the calculation counts raw bytes.

## Consequences

- **The trimmed tail is gone for good.** For runs past the window whose archived
  log is also gone (`log_store = 'missing'`, ~6,100 runs today) there is no other
  copy of `stdout`/`stderr` beyond the first 4,096 characters. This is the
  deliberate trade, and it is why the default window is generous and the cap
  matches what the API would have shown anyway.
- **Space returns to the free space map, not to the operating system.** The TOAST
  heap is insert-ordered with live recent data at the tail, so a plain `VACUUM`
  makes the freed pages reusable but does not shrink the files. Actually
  returning the ~4 GB to the filesystem needs `pg_repack` or `VACUUM FULL`, which
  is a separate, scheduled, owner-approved operation. The sweeper stops the
  growth and makes the space reusable; it does not by itself reduce disk usage.
- **The selector is a sequential scan.** All thirteen indexes on `heartbeat_runs`
  are company-scoped; none is on `created_at` alone. Plain `EXPLAIN` gives Seq
  Scan + Sort, total cost 3670.86, est 3414 rows, over a 3,142-page / 16,986-row
  main heap — about 0.75 s. Acceptable for a daily job: with an exact cursor the
  steady state is one scan per batch and residue rows are walked past rather than
  re-paged. No index was added because `pg_column_size` is not indexable and
  `CREATE INDEX CONCURRENTLY` cannot run inside a migration transaction.
- **The first sweep rewrites the whole backlog in one burst.** Each batch is its
  own autocommit transaction, and there is no pause between them. At the measured
  averages the 4,239 MB backlog is ~24 back-to-back batches — several GB of TOAST
  chunk deletions, all WAL-logged, with a full-page image per first-touched page
  under `full_page_writes`, plus that much dead tuple for autovacuum to chase.
  **Do the first pass throttled**: set
  `PAPERCLIP_RUN_RESULT_RETENTION_ITEM_LIMIT=3` (600 rows per sweep) and raise it
  once WAL and replication lag look boring. Steady state after that is a handful
  of rows a day and this does not arise again.
- **Overlapping sweeps are suppressed within a process, not across processes.** A
  tick that fires while the previous sweep is still walking returns
  `skipped: 'already_running'`. Two server replicas sweeping at once is still
  correct — the second blocks on the row lock, then re-evaluates the `WHERE`
  against the committed version under `READ COMMITTED` and updates nothing — but
  it duplicates the sequential scans and the lock waits. Cheap enough to accept;
  if that changes, an advisory lock is the fix.
- **Rows the sweeper cannot help are visible, not silent.** `residue` is logged
  every sweep. It is the signal that some *other* field has become the bulk, which
  would need its own decision rather than a wider trim here.

## Alternatives rejected

- **Null `result_json` past the window.** Cheapest write and the largest reclaim,
  but it breaks resume, retry scheduling, and run-liveness for older runs, and the
  breakage hides itself (see above). Not worth it for the extra few hundred bytes
  per row.
- **Delete old rows.** `heartbeat_runs` is the run history the UI, activity feed,
  and billing views read. The rows are small; the *outputs* are the problem.
- **Archive the outputs to S3 alongside the run logs (extend ADR 0001).** The full
  `stdout`/`stderr` for these runs is already in the run log, which already has a
  cold tier. Adding a second, differently-keyed copy of the same bytes would grow
  total storage to protect a tail nothing reads.
- **An expression index on `pg_column_size(result_json)`.** Not indexable, and even
  a `created_at` index would help only the ordering, not the size filter, which
  must still be evaluated per row. A ~0.75 s daily scan does not justify a
  fourteenth index on a hot table.
- **`VACUUM FULL` / `pg_repack` alone.** Reclaims today's bloat and nothing else:
  without a retention rule the table is back at 7 GB in a few months. The two are
  complementary — this ADR stops the growth, a repack recovers the historical
  bloat.
