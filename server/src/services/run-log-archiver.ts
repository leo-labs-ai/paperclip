import { createReadStream, promises as fs } from "node:fs";
import type { Readable } from "node:stream";
import path from "node:path";
import { and, asc, eq, exists, inArray, isNotNull, or, sql } from "drizzle-orm";
import { createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import type { Config } from "../config.js";
import { HttpError } from "../errors.js";
import { logger } from "../middleware/logger.js";
import {
  prepareRunLogArchiveSource,
  removeRunLogArchiveObject,
  resolveRunLogBasePath,
  runLogArchiveStagingPath,
  type RunLogArchiveSource,
} from "./run-log-store.js";
import {
  createDrizzleDurableObjectMetadataStore,
  createObjectStore,
  type ObjectStore,
} from "../storage/object-store.js";
import { getRunLogArchiveStorageProvider } from "../storage/index.js";

/**
 * Run-log cold-archive sweeper.
 *
 * Steps 1+2 gave us compress-on-complete (~88x) + a per-run size cap. Step 3
 * closes the lifecycle: keep the (now tiny) compressed logs hot for
 * `hotRetentionDays`, then move older *terminal* runs to object storage keyed
 * `<companyId>/run-logs/<agentId>/<runId>.ndjson.gz`, commit verified integrity
 * metadata, flip the DB tier pointer to `s3`, and delete the hot copy. A per-company fairness
 * budget archives a noisy tenant's oldest terminal runs early so one company
 * cannot starve the shared volume between age sweeps. Both passes obey one rule,
 * `runLogMayBeArchived`.
 *
 * The sweeper is dependency-injected so it can be exercised against fakes; the
 * production wiring (`createRunLogArchiverFromRuntime`) binds it to Drizzle, the
 * storage provider, and the on-disk run-log tree.
 */

const TERMINAL_STATUSES = ["succeeded", "failed", "timed_out", "cancelled"] as const;
/** A finished run may still write to its log for a while, for example a late diagnostic line. */
const MIN_HOURS_SINCE_FINISH = 24;
/** Coordinator phases of a native run whose result is settled. */
const SETTLED_COORDINATOR_PHASES = ["committed", "applied"] as const;
const MS_PER_DAY = 24 * 60 * 60 * 1000;
const GZIP_CONTENT_TYPE = "application/gzip";

/**
 * Cap on failed archive attempts per sweep. Failures do NOT consume the
 * per-sweep itemLimit budget (so a burst of failures can't starve the age
 * pass), but we still bound them here so a persistently-stuck row cannot make
 * the sweep hot-loop over the same rows indefinitely.
 */
const MAX_ARCHIVE_FAILURES_PER_SWEEP = 25;

/** A heartbeat run row projected down to just what the archiver reasons about. */
export interface HeartbeatRunLogRow {
  id: string;
  companyId: string;
  agentId: string;
  status: string;
  finishedAt: Date | null;
  logStore: string | null;
  logRef: string | null;
}

/** DB port: every method applies the archive rule (`runLogMayBeArchived`). */
export interface RunLogArchiverDb {
  /** Archivable runs that finished before `cutoff`, oldest first, without `excludeIds`. */
  selectAgeArchivable(cutoff: Date, limit: number, excludeIds?: string[]): Promise<HeartbeatRunLogRow[]>;
  /** The same for one company, ignoring the hot-retention cutoff. */
  selectCompanyArchivableOldestFirst(companyId: string, limit: number, excludeIds?: string[]): Promise<HeartbeatRunLogRow[]>;
  /**
   * Conditionally flip a run's tier pointer to `s3` and repoint its logRef at
   * the object key — ONLY if the rule still allows it. Returns the number of
   * rows updated: 0 means another worker moved it or the run changed during the
   * upload, so the caller must NOT delete the local file.
   */
  markArchivedToS3(runId: string, objectKey: string, now: Date): Promise<number>;
  /**
   * Conditionally mark a run's log tier `missing` — ONLY if the rule still
   * allows it, because a `missing` log can no longer be written. Used when the hot file backing the row is definitively gone
   * (e.g. purged during an ENOSPC incident): the row would otherwise be
   * re-selected every sweep and burn the failure budget forever, stalling the
   * whole sweeper. `logRef` is left intact for forensics. Returns the affected-
   * row count (0 = another worker moved it or the run changed).
   */
  markMissing(runId: string, now: Date): Promise<number>;
  /** False once the run's log was deleted, or the run itself. */
  hasLog(runId: string): Promise<boolean>;
}

/** Durable object-storage port for immutable, company-scoped run-log archives. */
export interface RunLogArchiverStorage {
  put(input: {
    companyId: string;
    objectKey: string;
    // Streamed (not buffered) so a large capped gz isn't held whole in RAM.
    body: Buffer | Readable;
    contentType: string;
    contentLength: number;
    sha256: string;
  }): Promise<void>;
  /** Delete an uploaded object, also one whose metadata was never saved. */
  remove(objectKey: string): Promise<void>;
}

/** Filesystem port over the on-disk run-log tree. */
export interface RunLogArchiverFs {
  /** Resolve the gzipped log for a logRef, ready to upload, without changing the log itself. */
  prepareArchiveSource(logRef: string): Promise<RunLogArchiveSource>;
  /** Unlink an uploaded file and prune now-empty agent/company dirs (best-effort). */
  removeArchivedFile(absPath: string): Promise<void>;
  /** Sum on-disk (compressed) run-log bytes per companyId by walking the base dir. */
  computeCompanyHotBytes(): Promise<Map<string, number>>;
}

export interface RunLogArchiverConfig {
  mode: "auto" | "off" | "s3";
  /**
   * True when the archive leg has usable object storage: the app-wide provider
   * is s3 (`auto` mode) or forced `s3` mode has a bucket configured.
   */
  storageEnabled: boolean;
  hotRetentionDays: number;
  companyBudgetBytes: number;
  /** Max archive actions attempted per sweep (fairness + age combined). */
  itemLimit: number;
}

export interface RunLogArchiverDeps {
  db: RunLogArchiverDb;
  storage: RunLogArchiverStorage;
  files: RunLogArchiverFs;
  config: RunLogArchiverConfig;
  now: () => Date;
  log?: Pick<typeof logger, "info" | "warn" | "error">;
}

export interface RunLogSweepResult {
  skipped: boolean;
  reason?: "mode_off" | "storage_unavailable" | "already_running";
  examined: number;
  ageArchived: number;
  fairnessArchived: number;
  /** Rows whose hot file was definitively gone → marked `missing` (not a failure). */
  missing: number;
  failed: number;
}

export interface RunLogArchiver {
  runSweep(): Promise<RunLogSweepResult>;
}

export function resolveRunLogArchiverConfig(config: Config): RunLogArchiverConfig {
  const storageEnabled =
    config.runLogArchiveMode === "s3"
      ? config.storageS3Bucket.trim().length > 0
      : config.storageProvider === "s3";
  return {
    mode: config.runLogArchiveMode,
    storageEnabled,
    hotRetentionDays: config.runLogHotRetentionDays,
    companyBudgetBytes: config.runLogCompanyBudgetBytes,
    itemLimit: config.runLogSweepItemLimit,
  };
}

export function createRunLogArchiver(deps: RunLogArchiverDeps): RunLogArchiver {
  const log = deps.log ?? logger;
  // Overlap guard: sweeps run on a timer and can be slow (many uploads). If the
  // previous sweep hasn't finished, a new tick must no-op rather than double-
  // archive rows or race the same files.
  let sweeping = false;

  /**
   * Definitively-gone signal: `prepareArchiveSource` throws `notFound`
   * (HttpError 404) when nothing backs the ref on disk. Anything else
   * (IO/perms/gzip failure) is transient and must be retried, not marked dead.
   */
  function isMissingFileError(err: unknown): boolean {
    return err instanceof HttpError && err.status === 404;
  }

  /** Mark a dead row `missing` so it leaves the candidate pool. true = handled. */
  async function markMissingSafe(row: HeartbeatRunLogRow): Promise<boolean> {
    try {
      return (await deps.db.markMissing(row.id, deps.now())) > 0;
    } catch (err) {
      log.warn({ err, runId: row.id }, "run-log archive: failed to mark row 'missing'; will retry");
      return false;
    }
  }

  /**
   * After an upload the run was not switched to. If its log was deleted in the
   * meantime, that deletion ran too early to find the object, so remove it here:
   * a run without a log is never switched. Otherwise the object stays, because
   * another worker may be about to switch the run to it; deleting the log later
   * removes it too.
   */
  async function removeUploadOfDeletedLog(runId: string, objectKey: string): Promise<void> {
    try {
      if (await deps.db.hasLog(runId)) return;
      await deps.storage.remove(objectKey);
    } catch (err) {
      log.warn({ err, runId, objectKey }, "run-log archive: could not remove the uploaded copy of a deleted log");
    }
  }

  /**
   * Archive a single run end-to-end: gzip-if-needed → upload → head-verify →
   * flip DB tier → delete local. NEVER throws: a single run must not abort the
   * sweep. Outcomes:
   *  - `archived`: uploaded + verified + row flipped to s3 (`freed` = bytes)
   *  - `missing`:  hot file definitively gone → row marked `missing` so it
   *                leaves the candidate pool; does NOT count as a failure
   *  - `no_room`:  the volume cannot hold the compressed copy → row stays
   *                `local_file`; does NOT count as a failure, because the logs that
   *                are already compressed can still go and make room
   *  - `failed`:   transient problem → row stays `local_file`, retried next sweep
   */
  async function archiveOne(
    row: HeartbeatRunLogRow,
  ): Promise<{ outcome: "archived" | "missing" | "no_room" | "failed"; freed: number }> {
    if (!row.logRef) {
      // A local_file row with no ref can never resolve — mark it missing so it
      // cannot stall the sweep. (Selection filters these out, but be safe.)
      return { outcome: (await markMissingSafe(row)) ? "missing" : "failed", freed: 0 };
    }

    let source: RunLogArchiveSource;
    try {
      source = await deps.files.prepareArchiveSource(row.logRef);
    } catch (err) {
      if (isMissingFileError(err)) {
        const marked = await markMissingSafe(row);
        log.warn(
          { runId: row.id, logRef: row.logRef },
          marked
            ? "run-log archive: hot file gone; marked row 'missing' so it leaves the sweep"
            : "run-log archive: hot file gone but mark failed; will retry next sweep",
        );
        return { outcome: marked ? "missing" : "failed", freed: 0 };
      }
      if ((err as NodeJS.ErrnoException | null)?.code === "ENOSPC") {
        log.warn(
          { runId: row.id, logRef: row.logRef },
          "run-log archive: no room on the volume to compress this log; skipping the run in this sweep",
        );
        return { outcome: "no_room", freed: 0 };
      }
      log.warn(
        { err, runId: row.id, logRef: row.logRef },
        "run-log archive: source prepare failed (transient); will retry next sweep",
      );
      return { outcome: "failed", freed: 0 };
    }

    // Stream the gz straight from disk instead of buffering it in RAM: a
    // capped run can still be hundreds of MB compressed if incompressible.
    const body = createReadStream(source.absPath);
    // A read error after the upload settled must not crash the process.
    body.on("error", () => undefined);
    try {
      // The durable store performs conditional upload, version/checksum HEAD
      // verification, and metadata commit before this call returns.
      await deps.storage.put({
        companyId: row.companyId,
        objectKey: source.objectKey,
        body,
        contentType: GZIP_CONTENT_TYPE,
        contentLength: source.bytes,
        sha256: source.sha256,
      });

      // Ask the rule again: the run may have changed during the upload. Once the
      // row says `s3` the run can no longer write to this log, so the local file
      // may go. 0 rows updated means no: keep the file.
      const updated = await deps.db.markArchivedToS3(row.id, source.objectKey, deps.now());
      if (updated === 0) {
        log.warn(
          { runId: row.id, objectKey: source.objectKey },
          "run-log archive: run changed or was moved during the upload; keeping local copy",
        );
        await removeUploadOfDeletedLog(row.id, source.objectKey);
        return { outcome: "failed", freed: 0 };
      }
      await deps.files.removeArchivedFile(source.canonicalGzPath);
      log.info(
        { runId: row.id, companyId: row.companyId, objectKey: source.objectKey, bytes: source.bytes },
        "run-log archived to cold storage",
      );
      return { outcome: "archived", freed: source.bytes };
    } catch (err) {
      log.warn(
        { err, runId: row.id, logRef: row.logRef },
        "run-log archive: upload/flip failed; keeping local copy, will retry next sweep",
      );
      await removeUploadOfDeletedLog(row.id, source.objectKey);
      return { outcome: "failed", freed: 0 };
    } finally {
      body.destroy();
      await source.cleanup();
    }
  }

  async function runSweep(): Promise<RunLogSweepResult> {
    const result: RunLogSweepResult = {
      skipped: false,
      examined: 0,
      ageArchived: 0,
      fairnessArchived: 0,
      missing: 0,
      failed: 0,
    };

    if (sweeping) {
      result.skipped = true;
      result.reason = "already_running";
      log.info({}, "run-log archiver: sweep already in progress; skipping this tick");
      return result;
    }

    if (deps.config.mode === "off" || !deps.config.storageEnabled) {
      const reason = deps.config.mode === "off" ? "mode_off" : "storage_unavailable";
      result.skipped = true;
      result.reason = reason;
      log.info(
        { mode: deps.config.mode, storageEnabled: deps.config.storageEnabled, reason },
        "run-log archiver: archiving disabled; no-op sweep (hot files age out via infra janitor backstop)",
      );
      return result;
    }

    sweeping = true;
    try {
      // Budget of SUCCESSFUL archive actions for this whole sweep, shared across
      // both passes. Only successes consume it — a failed attempt must not eat
      // the budget (that would let a run of failures starve the age pass);
      // failures are bounded separately by MAX_ARCHIVE_FAILURES_PER_SWEEP.
      let budget = deps.config.itemLimit;
      const failureCapReached = () => result.failed >= MAX_ARCHIVE_FAILURES_PER_SWEEP;
      // Runs that stayed local in this sweep: they are not picked again in it.
      const stayed = new Set<string>();
      let noRoom = 0;
      /**
       * The rows of `select`. When some had no room for their compressed copy, ask
       * again without them, so they do not use up the limit of the query and the logs
       * that are already compressed still get their turn.
       */
      async function* candidates(select: (excludeIds: string[]) => Promise<HeartbeatRunLogRow[]>) {
        let before: number;
        do {
          before = noRoom;
          yield* await select([...stayed]);
        } while (noRoom > before);
      }

      // ---- Fairness pass: over-budget companies first, ignoring hot retention. ----
      try {
        const companyBytes = await deps.files.computeCompanyHotBytes();
        for (const [companyId, initialBytes] of companyBytes) {
          if (initialBytes <= deps.config.companyBudgetBytes) continue;

          let bytes = initialBytes;
          // With no archive action left, one row is enough to tell whether the
          // company needs the warning below; the loop then archives nothing.
          const select = (excludeIds: string[]) => deps.db.selectCompanyArchivableOldestFirst(
            companyId, budget > 0 && !failureCapReached() ? budget : 1, excludeIds);
          let found = false;
          try {
            for await (const row of candidates(select)) {
              found = true;
              if (bytes <= deps.config.companyBudgetBytes || budget <= 0 || failureCapReached()) break;
              result.examined += 1;
              const r = await archiveOne(row);
              if (r.outcome === "archived") {
                bytes -= r.freed;
                budget -= 1;
                result.fairnessArchived += 1;
              } else if (r.outcome === "missing") {
                result.missing += 1;
              } else {
                stayed.add(row.id);
                if (r.outcome === "no_room") noRoom += 1;
                else result.failed += 1;
              }
            }
          } catch (err) {
            log.error({ err, companyId }, "run-log archiver: lookup failed for an over-budget company; going on with the next one");
            continue;
          }
          if (!found) {
            log.warn(
              { companyId, bytes, budgetBytes: deps.config.companyBudgetBytes },
              "run-log archiver: company is over its run-log budget but no log may be archived yet; keeping all files",
            );
          }
        }
      } catch (err) {
        log.error({ err }, "run-log archiver: fairness pass failed");
      }

      // ---- Age pass: terminal runs older than the hot-retention window. ----
      try {
        if (budget > 0 && !failureCapReached()) {
          const cutoff = new Date(deps.now().getTime() - deps.config.hotRetentionDays * MS_PER_DAY);
          for await (const row of candidates((excludeIds) => deps.db.selectAgeArchivable(cutoff, budget, excludeIds))) {
            if (budget <= 0 || failureCapReached()) break;
            result.examined += 1;
            const r = await archiveOne(row);
            if (r.outcome === "archived") {
              budget -= 1;
              result.ageArchived += 1;
            } else if (r.outcome === "missing") {
              result.missing += 1;
            } else {
              stayed.add(row.id);
              if (r.outcome === "no_room") noRoom += 1;
              else result.failed += 1;
            }
          }
        }
      } catch (err) {
        log.error({ err }, "run-log archiver: age pass failed");
      }

      if (failureCapReached()) {
        log.warn(
          { failed: result.failed },
          "run-log archiver: failure cap reached; ending sweep early to avoid hot-looping",
        );
      }

      if (
        result.ageArchived > 0 ||
        result.fairnessArchived > 0 ||
        result.missing > 0 ||
        result.failed > 0
      ) {
        log.info(
          { ...result },
          "run-log archiver sweep complete",
        );
      }
      return result;
    } finally {
      sweeping = false;
    }
  }

  return { runSweep };
}

// ---------------------------------------------------------------------------
// Production adapters
// ---------------------------------------------------------------------------

type Db = ReturnType<typeof createDb>;

/**
 * The one rule for "may this run's log leave the local disk": the run finished
 * at least a day ago and can never resume. It lists what is known to be safe, so
 * a run whose state is unknown keeps its log.
 *
 * A native run is over once its coordinator committed or applied the result.
 * `terminal_failure` is not enough: restart recovery also gives up like that when
 * it could not confirm that the executor stopped, and a workspace export retry can
 * set such a run running again. The legacy workspace migration marker does not
 * certify a stop either.
 */
function runLogMayBeArchived(db: Db) {
  return and(
    eq(heartbeatRuns.logStore, "local_file"),
    isNotNull(heartbeatRuns.logRef),
    inArray(heartbeatRuns.status, [...TERMINAL_STATUSES]),
    // No finish time compares as null, which is a no.
    sql`${heartbeatRuns.finishedAt} < now() - ${MIN_HOURS_SINCE_FINISH} * interval '1 hour'`,
    or(
      eq(heartbeatRuns.runtimeMode, "legacy"),
      and(
        eq(heartbeatRuns.runtimeMode, "native"),
        exists(
          db
            .select({ runId: nativeRunFinalizations.runId })
            .from(nativeRunFinalizations)
            .where(and(
              eq(nativeRunFinalizations.runId, heartbeatRuns.id),
              inArray(nativeRunFinalizations.phase, [...SETTLED_COORDINATOR_PHASES]),
            )),
        ),
      ),
    ),
  );
}

/**
 * Not one of `runIds`, bound as one array parameter however long the list is: a
 * parameter per id would reach the driver's limit when many runs have no room.
 */
function runIsNotIn(runIds: string[]) {
  return sql`${heartbeatRuns.id} <> all(${`{${runIds.join(",")}}`}::uuid[])`;
}

/** Drizzle-backed DB port. */
export function createDrizzleRunLogArchiverDb(db: Db): RunLogArchiverDb {
  const mayBeArchived = runLogMayBeArchived(db);
  const columns = {
    id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status,
    finishedAt: heartbeatRuns.finishedAt,
    logStore: heartbeatRuns.logStore,
    logRef: heartbeatRuns.logRef,
  } as const;

  return {
    selectAgeArchivable(cutoff, limit, excludeIds = []) {
      // postgres-js binds raw `sql` template parameters without Drizzle's
      // column-aware serialization (that only applies to typed column values,
      // e.g. `.set({ updatedAt: now })`). Handing it a bare `Date` here fails
      // at bind time ("argument must be of type string ... Received an
      // instance of Date") because postgres-js has no type/OID context to
      // encode it. Cast an ISO string instead — the same pattern already used
      // for heartbeatRuns timestamp comparisons in issues.ts.
      const cutoffIso = cutoff.toISOString();
      return db
        .select(columns)
        .from(heartbeatRuns)
        .where(and(
          mayBeArchived,
          sql`${heartbeatRuns.finishedAt} < ${cutoffIso}::timestamptz`,
          runIsNotIn(excludeIds),
        ))
        .orderBy(asc(heartbeatRuns.finishedAt))
        .limit(limit);
    },

    selectCompanyArchivableOldestFirst(companyId, limit, excludeIds = []) {
      return db
        .select(columns)
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), mayBeArchived, runIsNotIn(excludeIds)))
        .orderBy(asc(heartbeatRuns.finishedAt))
        .limit(limit);
    },

    async markArchivedToS3(runId, objectKey, now) {
      // `.returning()` yields one row per update, so its length is the
      // affected-row count.
      const updated = await db
        .update(heartbeatRuns)
        .set({ logStore: "s3", logRef: objectKey, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, runId), mayBeArchived))
        .returning({ id: heartbeatRuns.id });
      return updated.length;
    },

    async markMissing(runId, now) {
      // logRef is intentionally left untouched so a purged run is still traceable.
      const updated = await db
        .update(heartbeatRuns)
        .set({ logStore: "missing", updatedAt: now })
        .where(and(eq(heartbeatRuns.id, runId), mayBeArchived))
        .returning({ id: heartbeatRuns.id });
      return updated.length;
    },

    async hasLog(runId) {
      const rows = await db
        .select({ id: heartbeatRuns.id })
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, runId), isNotNull(heartbeatRuns.logRef)));
      return rows.length > 0;
    },
  };
}

/** Filesystem port over the real run-log tree at `baseDir`. */
export function createNodeRunLogArchiverFs(baseDir: string): RunLogArchiverFs {
  async function pruneEmptyParents(absPath: string): Promise<void> {
    // Walk up (agent dir, then company dir), rmdir while empty, never past baseDir.
    let dir = path.dirname(absPath);
    const stop = path.resolve(baseDir);
    while (path.resolve(dir) !== stop && path.resolve(dir).startsWith(stop + path.sep)) {
      try {
        await fs.rmdir(dir);
      } catch {
        // Non-empty or already gone: stop climbing.
        break;
      }
      dir = path.dirname(dir);
    }
  }

  return {
    prepareArchiveSource: (logRef) => prepareRunLogArchiveSource(baseDir, logRef),

    async removeArchivedFile(absPath) {
      await fs.unlink(absPath).catch(() => undefined);
      // A raw log is uploaded from a staged copy: drop the raw file and that copy too.
      if (absPath.endsWith(".gz")) {
        await fs.unlink(absPath.slice(0, -".gz".length)).catch(() => undefined);
        await fs.unlink(runLogArchiveStagingPath(absPath)).catch(() => undefined);
      }
      await pruneEmptyParents(absPath);
    },

    async computeCompanyHotBytes() {
      const totals = new Map<string, number>();
      const companyDirs = await fs.readdir(baseDir, { withFileTypes: true }).catch(() => []);
      for (const companyEntry of companyDirs) {
        // Company folders are named after the company id; anything else here is not ours.
        if (!companyEntry.isDirectory() || !isUuidLike(companyEntry.name)) continue;
        const companyId = companyEntry.name;
        const companyDir = path.join(baseDir, companyId);
        let sum = 0;
        const agentDirs = await fs.readdir(companyDir, { withFileTypes: true }).catch(() => []);
        for (const agentEntry of agentDirs) {
          if (!agentEntry.isDirectory()) continue;
          const agentDir = path.join(companyDir, agentEntry.name);
          const files = await fs.readdir(agentDir, { withFileTypes: true }).catch(() => []);
          for (const fileEntry of files) {
            if (!fileEntry.isFile()) continue;
            const stat = await fs.stat(path.join(agentDir, fileEntry.name)).catch(() => null);
            if (stat) sum += stat.size;
          }
        }
        totals.set(companyId, sum);
      }
      return totals;
    },
  };
}

/** Adapt the shared durable object store to the archiver's narrow storage port. */
export function createObjectStoreRunLogArchiverStorage(
  store: ObjectStore,
  remove: RunLogArchiverStorage["remove"],
): RunLogArchiverStorage {
  return {
    remove,
    async put(input) {
      await store.put({
        companyId: input.companyId,
        kind: "run_log",
        objectKey: input.objectKey,
        body: input.body,
        contentType: input.contentType,
        contentLength: input.contentLength,
        sha256: input.sha256,
        // The key is fixed per run, so the next sweep can adopt a kept upload.
        keepUnverifiedUpload: true,
      });
    },
  };
}

/** Production wiring: bind the archiver to Drizzle, durable object storage, and disk. */
export function createRunLogArchiverFromRuntime(db: Db, config: Config): RunLogArchiver {
  const baseDir = resolveRunLogBasePath();
  const provider = getRunLogArchiveStorageProvider();
  const objectStore = createObjectStore({
    provider,
    metadata: createDrizzleDurableObjectMetadataStore(db),
  });
  return createRunLogArchiver({
    db: createDrizzleRunLogArchiverDb(db),
    storage: createObjectStoreRunLogArchiverStorage(objectStore, (objectKey) => removeRunLogArchiveObject({ objectKey })),
    files: createNodeRunLogArchiverFs(baseDir),
    config: resolveRunLogArchiverConfig(config),
    now: () => new Date(),
  });
}
