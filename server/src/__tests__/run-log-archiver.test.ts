import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import { Readable } from "node:stream";
import { buffer as readStreamToBuffer } from "node:stream/consumers";
import os from "node:os";
import path from "node:path";
import { gzipSync, gunzipSync } from "node:zlib";
import { eq } from "drizzle-orm";
import {
  createDrizzleRunLogArchiverDb,
  createNodeRunLogArchiverFs,
  createObjectStoreRunLogArchiverStorage,
  createRunLogArchiver,
  resolveRunLogArchiverConfig,
  type HeartbeatRunLogRow,
  type RunLogArchiverConfig,
  type RunLogArchiverDb,
  type RunLogArchiverStorage,
} from "../services/run-log-archiver.ts";
import { composeRunLogStore, createDurableRunLogStore } from "../services/run-log-store.ts";
import { loadConfig } from "../config.ts";
import { getRunLogArchiveStorageProvider, getStorageProvider } from "../storage/index.ts";
import { createDrizzleDurableObjectMetadataStore, createObjectStore } from "../storage/object-store.ts";
import type { StorageProvider } from "../storage/types.ts";
import {
  agents,
  companies,
  completionContracts,
  createDb,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const NOW = new Date("2026-07-08T10:00:00.000Z");
const MS_PER_DAY = 24 * 60 * 60 * 1000;
const daysAgo = (n: number) => new Date(NOW.getTime() - n * MS_PER_DAY);

// The over-budget pass only looks at folders named after a company id.
const COMPANY_1 = "11111111-1111-4111-8111-111111111111";
const COMPANY_2 = "22222222-2222-4222-8222-222222222222";

const TERMINAL = new Set(["succeeded", "failed", "timed_out", "cancelled"]);
const silentLog = { info: () => {}, warn: () => {}, error: () => {} };

let base: string;

beforeEach(async () => {
  base = await fs.mkdtemp(path.join(os.tmpdir(), "run-log-archiver-"));
});

afterEach(async () => {
  await fs.rm(base, { recursive: true, force: true });
});

function cfg(over: Partial<RunLogArchiverConfig> = {}): RunLogArchiverConfig {
  return {
    mode: "auto",
    storageEnabled: true,
    hotRetentionDays: 30,
    companyBudgetBytes: 5 * 1024 * 1024 * 1024,
    itemLimit: 200,
    ...over,
  };
}

function makeRow(over: Partial<HeartbeatRunLogRow> & Pick<HeartbeatRunLogRow, "id" | "logRef">): HeartbeatRunLogRow {
  return {
    companyId: "company-1",
    agentId: "agent-1",
    status: "succeeded",
    finishedAt: daysAgo(40),
    logStore: "local_file",
    ...over,
  };
}

/** In-memory DB port. Mutates the provided rows array on markArchivedToS3. */
function fakeDb(rows: HeartbeatRunLogRow[]): RunLogArchiverDb {
  const completedAt = (r: HeartbeatRunLogRow) => r.finishedAt ?? new Date(0);
  const eligible = (r: HeartbeatRunLogRow) =>
    r.logStore === "local_file" && !!r.logRef && TERMINAL.has(r.status);
  return {
    async selectAgeArchivable(cutoff, limit) {
      return rows
        .filter((r) => eligible(r) && completedAt(r) < cutoff)
        .sort((a, b) => completedAt(a).getTime() - completedAt(b).getTime())
        .slice(0, limit)
        .map((r) => ({ ...r }));
    },
    async selectCompanyArchivableOldestFirst(companyId, limit) {
      return rows
        .filter((r) => r.companyId === companyId && eligible(r))
        .sort((a, b) => completedAt(a).getTime() - completedAt(b).getTime())
        .slice(0, limit)
        .map((r) => ({ ...r }));
    },
    async markArchivedToS3(runId, objectKey) {
      // Conditional flip: only local_file rows move. Returns affected-row count.
      const r = rows.find((x) => x.id === runId);
      if (r && r.logStore === "local_file") {
        r.logStore = "s3";
        r.logRef = objectKey;
        return 1;
      }
      return 0;
    },
    async markMissing(runId) {
      // Conditional on local_file (mirrors markArchivedToS3); logRef untouched.
      const r = rows.find((x) => x.id === runId);
      if (r && r.logStore === "local_file") {
        r.logStore = "missing";
        return 1;
      }
      return 0;
    },
    async hasLog(runId) {
      return rows.some((r) => r.id === runId && r.logRef !== null);
    },
  };
}

interface FakeStorage extends RunLogArchiverStorage {
  objects: Map<string, Buffer>;
}

function fakeStorage(over?: Partial<RunLogArchiverStorage>): FakeStorage {
  const objects = new Map<string, Buffer>();
  return {
    objects,
    put: vi.fn(async ({ objectKey, body }) => {
      // The archiver streams the gz rather than buffering it. Consume the stream
      // so the stored object is byte-for-byte the upload.
      const buf = body instanceof Readable ? await readStreamToBuffer(body) : Buffer.from(body);
      objects.set(objectKey, buf);
    }),
    async remove(objectKey) { objects.delete(objectKey); },
    ...over,
  };
}

/** Write a gzipped run-log to disk under baseDir; return its posix logRef. */
async function seedGzLog(companyId: string, agentId: string, runId: string, content: string): Promise<string> {
  const relDir = path.join(companyId, agentId);
  await fs.mkdir(path.join(base, relDir), { recursive: true });
  const rel = path.join(relDir, `${runId}.ndjson.gz`);
  await fs.writeFile(path.join(base, rel), gzipSync(Buffer.from(content, "utf8")));
  return rel.split(path.sep).join("/");
}

const exists = async (rel: string) =>
  fs
    .stat(path.join(base, rel))
    .then(() => true)
    .catch(() => false);

describe("run-log-archiver archive flow", () => {
  it("archives an eligible old run: exact key, head-verified, DB flipped, local gone, dirs cleaned", async () => {
    const content = "line one\nline two\nline three\n";
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", content);
    const rows = [makeRow({ id: "run-1", logRef, finishedAt: daysAgo(40) })];

    const db = fakeDb(rows);
    const storage = fakeStorage();
    const files = createNodeRunLogArchiverFs(base);
    const archiver = createRunLogArchiver({ db, storage, files, config: cfg(), now: () => NOW, log: silentLog });

    const res = await archiver.runSweep();

    expect(res.skipped).toBe(false);
    expect(res.ageArchived).toBe(1);
    expect(res.failed).toBe(0);

    const expectedKey = "company-1/run-logs/agent-1/run-1.ndjson.gz";
    expect(storage.put).toHaveBeenCalledTimes(1);
    const uploaded = storage.objects.get(expectedKey)!;
    expect(storage.put).toHaveBeenCalledWith(expect.objectContaining({
      companyId: "company-1",
      objectKey: expectedKey,
      contentLength: uploaded.length,
      sha256: createHash("sha256").update(uploaded).digest("hex"),
    }));
    expect(storage.objects.has(expectedKey)).toBe(true);
    // Uploaded object decompresses to the original content.
    expect(gunzipSync(storage.objects.get(expectedKey)!).toString("utf8")).toBe(content);

    // DB row flipped to the s3 tier + new logRef.
    expect(rows[0]!.logStore).toBe("s3");
    expect(rows[0]!.logRef).toBe(expectedKey);

    // Local file removed and now-empty parent dirs pruned.
    expect(await exists(logRef)).toBe(false);
    expect(await exists("company-1/agent-1")).toBe(false);
    expect(await exists("company-1")).toBe(false);
  });

  it("verification failure keeps the local file and leaves the DB unchanged", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef })];
    const storage = fakeStorage({
      put: vi.fn(async () => {
        throw new Error("durable object verification failed");
      }),
    });
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg(),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();

    expect(res.ageArchived).toBe(0);
    expect(res.failed).toBe(1);
    expect(rows[0]!.logStore).toBe("local_file");
    expect(rows[0]!.logRef).toBe(logRef);
    expect(await exists(logRef)).toBe(true);
  });

  it("durable-store failure is swallowed: local kept, sweep continues", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef })];
    const storage = fakeStorage({
      put: vi.fn(async () => {
        throw new Error("network blip");
      }),
    });
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg(),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.failed).toBe(1);
    expect(rows[0]!.logStore).toBe("local_file");
    expect(await exists(logRef)).toBe(true);
  });
});

describe("run-log-archiver object store adapter", () => {
  it("asks the store to keep an upload it could not verify or commit", async () => {
    const put = vi.fn(async () => ({}) as never);
    const storage = createObjectStoreRunLogArchiverStorage({ put } as never, async () => undefined);
    await storage.put({
      companyId: "company-1",
      objectKey: "company-1/run-logs/agent-1/run-1.ndjson.gz",
      body: Buffer.from("gz"),
      contentType: "application/gzip",
      contentLength: 2,
      sha256: "0".repeat(64),
    });
    expect(put).toHaveBeenCalledWith(expect.objectContaining({ kind: "run_log", keepUnverifiedUpload: true }));
  });
});

describe("run-log-archiver age gate", () => {
  it("leaves a recent terminal run alone and never touches a running run", async () => {
    const recentRef = await seedGzLog("company-1", "agent-1", "recent", "recent output\n");
    // A huge running run: not terminal → must never be archived, regardless of size.
    const runningRef = await seedGzLog("company-1", "agent-1", "running", "x".repeat(10_000));
    const rows = [
      makeRow({ id: "recent", logRef: recentRef, status: "succeeded", finishedAt: daysAgo(5) }),
      makeRow({ id: "running", logRef: runningRef, status: "running", finishedAt: null }),
    ];

    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      // Budget high so only the age gate is in play.
      config: cfg({ companyBudgetBytes: 1024 * 1024 * 1024 }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();

    expect(res.ageArchived).toBe(0);
    expect(res.fairnessArchived).toBe(0);
    expect(storage.put).not.toHaveBeenCalled();
    expect(rows.every((r) => r.logStore === "local_file")).toBe(true);
    expect(await exists(recentRef)).toBe(true);
    expect(await exists(runningRef)).toBe(true);
  });
});

describe("run-log-archiver fairness budget", () => {
  it("archives an over-budget company's oldest terminal runs until under budget; skips running; leaves other companies", async () => {
    const content = "same size payload for every run so gz sizes match\n";
    // company-1: 3 terminal (all recent → age gate would skip) + 1 running.
    const oldest = await seedGzLog(COMPANY_1, "agent-1", "t-oldest", content);
    const middle = await seedGzLog(COMPANY_1, "agent-1", "t-middle", content);
    const newest = await seedGzLog(COMPANY_1, "agent-1", "t-newest", content);
    const running = await seedGzLog(COMPANY_1, "agent-1", "r-running", content);
    // company-2: one terminal run, well under budget → untouched.
    const other = await seedGzLog(COMPANY_2, "agent-9", "t-other", content);

    const oneSize = (await fs.stat(path.join(base, oldest))).size;

    const rows = [
      makeRow({ id: "t-oldest", companyId: COMPANY_1, logRef: oldest, finishedAt: daysAgo(3) }),
      makeRow({ id: "t-middle", companyId: COMPANY_1, logRef: middle, finishedAt: daysAgo(2) }),
      makeRow({ id: "t-newest", companyId: COMPANY_1, logRef: newest, finishedAt: daysAgo(1) }),
      makeRow({ id: "r-running", companyId: COMPANY_1, logRef: running, status: "running", finishedAt: null }),
      makeRow({ id: "t-other", companyId: COMPANY_2, agentId: "agent-9", logRef: other, finishedAt: daysAgo(1) }),
    ];

    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      // company-1 holds 4 files (4*oneSize). Budget = 2*oneSize forces archiving
      // the 2 oldest terminal runs (running is skipped) to get down to 2*oneSize.
      // Retention high so the age pass archives nothing.
      config: cfg({ companyBudgetBytes: 2 * oneSize, hotRetentionDays: 3650 }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();

    expect(res.fairnessArchived).toBe(2);
    expect(res.ageArchived).toBe(0);

    // Oldest two terminal runs archived.
    expect(rows.find((r) => r.id === "t-oldest")!.logStore).toBe("s3");
    expect(rows.find((r) => r.id === "t-middle")!.logStore).toBe("s3");
    // Newest terminal + running left hot; running never archived.
    expect(rows.find((r) => r.id === "t-newest")!.logStore).toBe("local_file");
    expect(rows.find((r) => r.id === "r-running")!.logStore).toBe("local_file");
    expect(await exists(running)).toBe(true);
    expect(await exists(newest)).toBe(true);

    // Other company untouched.
    expect(rows.find((r) => r.id === "t-other")!.logStore).toBe("local_file");
    expect(await exists(other)).toBe(true);
  });
});

describe("run-log-archiver failure budgeting (Fix 4)", () => {
  it("fairness-pass failures do not consume budget, so the age pass isn't starved", async () => {
    // Budget of 1. A stuck (fail-to-archive) over-budget company would, under
    // the old logic, spend the whole budget on its failure and leave the age
    // pass with nothing. Failures must not consume budget, so the older
    // age-archivable run in another company still gets archived this sweep.
    const content = "payload for sizing\n";
    const stuck1 = await seedGzLog(COMPANY_1, "agent-1", "stuck-1", content);
    const stuck2 = await seedGzLog(COMPANY_1, "agent-1", "stuck-2", content);
    const oneSize = (await fs.stat(path.join(base, stuck1))).size;
    const ageRef = await seedGzLog(COMPANY_2, "agent-2", "age-1", content);

    const rows = [
      makeRow({ id: "stuck-1", companyId: COMPANY_1, logRef: stuck1, finishedAt: daysAgo(1) }),
      makeRow({ id: "stuck-2", companyId: COMPANY_1, logRef: stuck2, finishedAt: daysAgo(1) }),
      makeRow({ id: "age-1", companyId: COMPANY_2, agentId: "agent-2", logRef: ageRef, finishedAt: daysAgo(40) }),
    ];

    const storage = fakeStorage();
    const okPut = storage.put;
    // company-1 uploads always verify-fail; company-2 verifies normally.
    storage.put = vi.fn(async (input) => {
      if (input.companyId === COMPANY_1) {
        throw new Error("durable object verification failed");
      }
      return okPut(input);
    });

    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      // Budget 1; company budget = oneSize so company-1 (2*oneSize) is over and
      // company-2 (oneSize) is not, keeping company-2 out of the fairness pass.
      config: cfg({ itemLimit: 1, companyBudgetBytes: oneSize }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.failed).toBe(1); // the stuck company-1 fairness attempt
    expect(res.ageArchived).toBe(1); // company-2 still archived despite the failure
    expect(rows.find((r) => r.id === "age-1")!.logStore).toBe("s3");
    expect(await exists(stuck1)).toBe(true);
    expect(await exists(ageRef)).toBe(false);
  });

  it("stops after the per-sweep failure cap to avoid hot-looping", async () => {
    const rows: HeartbeatRunLogRow[] = [];
    for (let i = 0; i < 30; i += 1) {
      const ref = await seedGzLog("company-1", "agent-1", `r${i}`, `payload ${i}\n`);
      rows.push(makeRow({ id: `r${i}`, logRef: ref, finishedAt: daysAgo(40 + i) }));
    }
    const storage = fakeStorage({
      put: vi.fn(async () => {
        throw new Error("durable object verification failed");
      }),
    });
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg({ itemLimit: 1000, companyBudgetBytes: 1024 * 1024 * 1024 }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.failed).toBe(25);
    expect(res.examined).toBe(25);
  });
});

describe("run-log-archiver missing-file rows (stall fix)", () => {
  it("marks a row 'missing' when its hot file is gone, without counting a failure", async () => {
    // DB row points at a logRef with nothing on disk (purged during ENOSPC).
    const rows = [
      makeRow({ id: "gone", logRef: "company-1/agent-1/gone.ndjson.gz", finishedAt: daysAgo(40) }),
    ];
    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg(),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.missing).toBe(1);
    expect(res.failed).toBe(0);
    expect(res.ageArchived).toBe(0);
    expect(storage.put).not.toHaveBeenCalled();
    expect(rows[0]!.logStore).toBe("missing");

    // It leaves the candidate pool: a follow-up sweep examines nothing.
    const res2 = await archiver.runSweep();
    expect(res2.examined).toBe(0);
    expect(res2.missing).toBe(0);
  });

  it("a burst of missing rows never trips the failure cap and still archives a valid run", async () => {
    const rows: HeartbeatRunLogRow[] = [];
    // 26 dead rows (> MAX_ARCHIVE_FAILURES_PER_SWEEP=25), all older than the good
    // one so they are selected first by the oldest-first age query.
    for (let i = 0; i < 26; i += 1) {
      rows.push(
        makeRow({
          id: `gone-${i}`,
          logRef: `company-1/agent-1/gone-${i}.ndjson.gz`,
          finishedAt: daysAgo(60 - i),
        }),
      );
    }
    // A real, younger (but still past retention) run that MUST archive this sweep.
    const goodRef = await seedGzLog("company-1", "agent-1", "good", "real payload\n");
    rows.push(makeRow({ id: "good", logRef: goodRef, finishedAt: daysAgo(31) }));

    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      // High company budget so only the age pass is in play.
      config: cfg({ companyBudgetBytes: 1024 * 1024 * 1024 }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.missing).toBe(26);
    expect(res.failed).toBe(0);
    expect(res.ageArchived).toBe(1);
    expect(rows.find((r) => r.id === "good")!.logStore).toBe("s3");
  });
});

describe("run-log-archiver overlap + conditional flip (Fix 5)", () => {
  it("no-ops a concurrent sweep while one is already running", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef, finishedAt: daysAgo(40) })];
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage: fakeStorage(),
      files: createNodeRunLogArchiverFs(base),
      config: cfg(),
      now: () => NOW,
      log: silentLog,
    });

    // The second call starts before the first resolves → guarded no-op.
    const [r1, r2] = await Promise.all([archiver.runSweep(), archiver.runSweep()]);
    const [running, skipped] = r1.skipped ? [r2, r1] : [r1, r2];
    expect(skipped.skipped).toBe(true);
    expect(skipped.reason).toBe("already_running");
    expect(running.ageArchived).toBe(1);

    // Guard resets: a later sweep runs normally again (row already s3 now → no-op).
    const r3 = await archiver.runSweep();
    expect(r3.skipped).toBe(false);
  });

  it("conditional flip: 0 rows updated (raced) keeps the local file and does not delete", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef, finishedAt: daysAgo(40) })];
    const db = fakeDb(rows);
    // Simulate another worker winning the race: the conditional UPDATE matches 0.
    db.markArchivedToS3 = vi.fn(async () => 0);
    const archiver = createRunLogArchiver({
      db,
      storage: fakeStorage(),
      files: createNodeRunLogArchiverFs(base),
      config: cfg(),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    // Uploaded, but the flip found no local_file row → local copy left intact.
    expect(res.ageArchived).toBe(0);
    expect(await exists(logRef)).toBe(true);
    expect(rows[0]!.logStore).toBe("local_file");
  });
});

describe("run-log-archiver disabled", () => {
  it("no-ops when storage is unavailable (auto + local_disk provider)", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef })];
    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg({ mode: "auto", storageEnabled: false }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();

    expect(res.skipped).toBe(true);
    expect(res.reason).toBe("storage_unavailable");
    expect(storage.put).not.toHaveBeenCalled();
    expect(rows[0]!.logStore).toBe("local_file");
    expect(await exists(logRef)).toBe(true);
  });

  it("no-ops when mode is off even if storage is available", async () => {
    const logRef = await seedGzLog("company-1", "agent-1", "run-1", "payload\n");
    const rows = [makeRow({ id: "run-1", logRef })];
    const storage = fakeStorage();
    const archiver = createRunLogArchiver({
      db: fakeDb(rows),
      storage,
      files: createNodeRunLogArchiverFs(base),
      config: cfg({ mode: "off", storageEnabled: true }),
      now: () => NOW,
      log: silentLog,
    });

    const res = await archiver.runSweep();
    expect(res.skipped).toBe(true);
    expect(res.reason).toBe("mode_off");
    expect(storage.put).not.toHaveBeenCalled();
  });
});

describe("forced s3 archive mode (local_disk primary storage)", () => {
  const ENV_KEYS = [
    "PAPERCLIP_RUN_LOG_ARCHIVE",
    "PAPERCLIP_STORAGE_PROVIDER",
    "PAPERCLIP_STORAGE_S3_BUCKET",
  ] as const;
  let saved: Record<string, string | undefined>;

  beforeEach(() => {
    saved = Object.fromEntries(ENV_KEYS.map((k) => [k, process.env[k]]));
  });

  afterEach(() => {
    for (const k of ENV_KEYS) {
      if (saved[k] === undefined) delete process.env[k];
      else process.env[k] = saved[k];
    }
  });

  it("parses PAPERCLIP_RUN_LOG_ARCHIVE=s3 into forced mode", () => {
    process.env.PAPERCLIP_RUN_LOG_ARCHIVE = "s3";
    expect(loadConfig().runLogArchiveMode).toBe("s3");
  });

  it("activates the sweep even when the app-wide provider is local_disk", () => {
    process.env.PAPERCLIP_RUN_LOG_ARCHIVE = "s3";
    process.env.PAPERCLIP_STORAGE_S3_BUCKET = "paperclip";
    delete process.env.PAPERCLIP_STORAGE_PROVIDER; // defaults to local_disk
    const config = loadConfig();
    expect(config.storageProvider).toBe("local_disk");
    const resolved = resolveRunLogArchiverConfig(config);
    expect(resolved.mode).toBe("s3");
    expect(resolved.storageEnabled).toBe(true);
  });

  it("stays disabled in forced mode when no bucket is configured", () => {
    process.env.PAPERCLIP_RUN_LOG_ARCHIVE = "s3";
    process.env.PAPERCLIP_STORAGE_S3_BUCKET = "   ";
    const resolved = resolveRunLogArchiverConfig(loadConfig());
    expect(resolved.storageEnabled).toBe(false);
  });

  it("returns a dedicated s3 provider (not the local_disk app provider) when forced", () => {
    process.env.PAPERCLIP_RUN_LOG_ARCHIVE = "s3";
    process.env.PAPERCLIP_STORAGE_S3_BUCKET = "paperclip";
    delete process.env.PAPERCLIP_STORAGE_PROVIDER;
    expect(getRunLogArchiveStorageProvider()).not.toBe(getStorageProvider());
  });

  it("delegates to the app provider when not forced (auto mode)", () => {
    process.env.PAPERCLIP_RUN_LOG_ARCHIVE = "auto";
    delete process.env.PAPERCLIP_STORAGE_PROVIDER;
    expect(getRunLogArchiveStorageProvider()).toBe(getStorageProvider());
  });
});

// Regression: production hit `TypeError [ERR_INVALID_ARG_TYPE]: The "string"
// argument must be of type string or an instance of Buffer or ArrayBuffer.
// Received an instance of Date` from postgres-js during the age pass. The
// fake-DB-backed tests above exercise the sweep's control flow but never the
// real Drizzle/postgres-js adapter, so they can't catch a parameter-binding
// bug like this — it needs a real Postgres round-trip. `selectAgeArchivable`
// takes a `Date` cutoff at the port boundary (unchanged), so this also guards
// against a future edit re-introducing a bare `Date` into a raw `sql` template.
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres run-log-archiver DB adapter tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("createDrizzleRunLogArchiverDb.selectAgeArchivable (real Postgres)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeEach(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-run-log-archiver-");
    db = createDb(database.connectionString);
  });

  afterEach(async () => {
    await database.cleanup();
  });

  // One company + agent per test (not per run): `companies.issuePrefix`
  // defaults to "PAP" and has a unique index, so inserting several companies
  // in one test via defaults would collide. Multiple runs against a single
  // agent is also the realistic shape (one agent produces many heartbeat runs).
  async function seedCompanyAndAgent(): Promise<{ companyId: string; agentId: string }> {
    const [company] = await db.insert(companies).values({ name: "co-1" }).returning({ id: companies.id });
    const [agent] = await db
      .insert(agents)
      .values({ companyId: company!.id, name: "agent-1" })
      .returning({ id: agents.id });
    return { companyId: company!.id, agentId: agent!.id };
  }

  async function seedRun(over: {
    id: string;
    companyId: string;
    agentId: string;
    status: string;
    finishedAt: Date | null;
    logStore: string | null;
    logRef: string | null;
  }) {
    await db.insert(heartbeatRuns).values({
      id: over.id,
      companyId: over.companyId,
      agentId: over.agentId,
      status: over.status,
      finishedAt: over.finishedAt,
      logStore: over.logStore,
      logRef: over.logRef,
    });
  }

  it("binds a Date cutoff without throwing and returns rows older than it", async () => {
    const { companyId, agentId } = await seedCompanyAndAgent();
    const oldRunId = "11111111-1111-1111-1111-111111111111";
    const freshRunId = "22222222-2222-2222-2222-222222222222";
    await seedRun({
      id: oldRunId,
      companyId,
      agentId,
      status: "succeeded",
      finishedAt: daysAgo(40),
      logStore: "local_file",
      logRef: "co/agent/old.ndjson.gz",
    });
    await seedRun({
      id: freshRunId,
      companyId,
      agentId,
      status: "succeeded",
      finishedAt: daysAgo(2),
      logStore: "local_file",
      logRef: "co/agent/fresh.ndjson.gz",
    });

    const archiverDb = createDrizzleRunLogArchiverDb(db);
    // A plain `Date` — exactly what runSweep() computes and passes at the port
    // boundary. Before the fix this threw at bind time inside postgres-js.
    const cutoff = daysAgo(30);
    const rows = await archiverDb.selectAgeArchivable(cutoff, 10);

    expect(rows.map((r) => r.id)).toEqual([oldRunId]);
    expect(rows[0]!.logRef).toBe("co/agent/old.ndjson.gz");
  });

  it("excludes non-terminal, non-local_file, and null-logRef rows from the age query", async () => {
    const { companyId, agentId } = await seedCompanyAndAgent();
    await seedRun({
      id: "33333333-3333-3333-3333-333333333333",
      companyId,
      agentId,
      status: "running",
      finishedAt: null,
      logStore: "local_file",
      logRef: "co/agent/running.ndjson.gz",
    });
    await seedRun({
      id: "44444444-4444-4444-4444-444444444444",
      companyId,
      agentId,
      status: "succeeded",
      finishedAt: daysAgo(40),
      logStore: "s3",
      logRef: "co/agent/already-archived.ndjson.gz",
    });
    await seedRun({
      id: "55555555-5555-5555-5555-555555555555",
      companyId,
      agentId,
      status: "succeeded",
      finishedAt: daysAgo(40),
      logStore: "local_file",
      logRef: null,
    });

    const archiverDb = createDrizzleRunLogArchiverDb(db);
    const rows = await archiverDb.selectAgeArchivable(daysAgo(30), 10);
    expect(rows).toEqual([]);
  });

  it("excludes any number of runs with the same number of query parameters", async () => {
    const { companyId, agentId } = await seedCompanyAndAgent();
    const skipped = "66666666-6666-4666-8666-666666666661";
    const wanted = "66666666-6666-4666-8666-666666666662";
    for (const id of [skipped, wanted]) {
      await seedRun({
        id, companyId, agentId, status: "succeeded", finishedAt: daysAgo(40),
        logStore: "local_file", logRef: `co/agent/${id}.ndjson`,
      });
    }
    const archiverDb = createDrizzleRunLogArchiverDb(db);
    // More ids than the driver accepts parameters in one query (65,534).
    const many = [skipped, ...Array.from({ length: 70_000 }, () => randomUUID())];
    const selects = {
      age: (excludeIds: string[]) => archiverDb.selectAgeArchivable(daysAgo(30), 10, excludeIds),
      company: (excludeIds: string[]) => archiverDb.selectCompanyArchivableOldestFirst(companyId, 10, excludeIds),
    };
    for (const select of Object.values(selects)) {
      const parameters = (excludeIds: string[]) =>
        (select(excludeIds) as unknown as { toSQL(): { params: unknown[] } }).toSQL().params.length;
      expect(parameters(many)).toBe(parameters([]));
      expect((await select([])).map((row) => row.id).sort()).toEqual([skipped, wanted]);
      expect((await select(many)).map((row) => row.id)).toEqual([wanted]);
    }
  });
});

// "May this log be archived" is a database condition, so these tests run whole
// sweeps against a real Postgres. Ages use the real clock: the rule asks the database's.
describeEmbeddedPostgres("run-log-archiver rule (real Postgres)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeEach(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-run-log-archiver-rule-");
    db = createDb(database.connectionString);
  });

  afterEach(async () => {
    await database.cleanup();
  });

  const RUN_ID = "77777777-7777-7777-7777-777777777777";
  const hoursAgo = (n: number) => new Date(Date.now() - n * 60 * 60 * 1000);
  const PASSES = {
    age: cfg(),
    "over budget": cfg({ companyBudgetBytes: 0, hotRetentionDays: 3650 }),
  };

  interface Seed {
    status?: string;
    finishedAt?: Date | null;
    /** Set for a native run: its coordinator's phase, or null for no coordinator row. */
    phase?: string | null;
    savedResult?: boolean;
    migrated?: boolean;
    runtimeMode?: string;
  }

  /** One run that finished 40 days ago, unless told otherwise, with a raw log on disk. */
  async function seed(over: Seed = {}) {
    const [company] = await db.insert(companies).values({ name: "co-1" }).returning({ id: companies.id });
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "agent-1" }).returning({ id: agents.id });
    const agentId = agent!.id;
    const [task] = await db.insert(issues).values({ companyId, title: "task" }).returning({ id: issues.id });
    const issueId = task!.id;
    const logRef = `${companyId}/${agentId}/${RUN_ID}.ndjson`;
    await fs.mkdir(path.join(base, companyId, agentId), { recursive: true });
    await fs.writeFile(path.join(base, logRef), "before\n");

    const native = over.phase !== undefined;
    const contractId = "88888888-8888-8888-8888-888888888888";
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {}, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: RUN_ID, companyId, agentId, status: over.status ?? "failed",
      finishedAt: over.finishedAt === undefined ? hoursAgo(40 * 24) : over.finishedAt,
      updatedAt: hoursAgo(40 * 24), logStore: "local_file", logRef,
      ...(over.runtimeMode ? { runtimeMode: over.runtimeMode } : {}),
      ...(native
        ? { runtimeMode: "native", nativeIssueId: issueId, completionContractId: contractId, completionContractSha256: contractId }
        : {}),
      ...(over.migrated ? { runnerProfileJson: { legacyWorkspaceRecoveryMigration: { schema: "test" } } } : {}),
    });
    let resultId: string | null = null;
    if (over.savedResult) {
      const [result] = await db.insert(nativeRunResults).values({
        companyId, issueId, runId: RUN_ID, completionContractId: contractId, serverFingerprint: "test",
        schemaStatus: "accepted", resultJson: {}, canonicalSha256: "test",
      }).returning({ id: nativeRunResults.id });
      resultId = result!.id;
    }
    if (over.phase) {
      await db.insert(nativeRunFinalizations).values({ runId: RUN_ID, companyId, issueId, phase: over.phase, resultId });
    }
    return { companyId, logRef };
  }

  function archiver(config: RunLogArchiverConfig, over: {
    storage?: RunLogArchiverStorage;
    log?: typeof silentLog;
    files?: Partial<ReturnType<typeof createNodeRunLogArchiverFs>>;
  } = {}) {
    return createRunLogArchiver({
      db: createDrizzleRunLogArchiverDb(db), storage: over.storage ?? fakeStorage(),
      files: { ...createNodeRunLogArchiverFs(base), ...over.files },
      config, now: () => new Date(), log: over.log ?? silentLog,
    });
  }

  /** The one name a raw log is compressed under, beside the log. */
  const STAGED = `${RUN_ID}.ndjson.archive.tmp`;

  /** Storage that runs `during` once the first upload is stored, before the archiver goes on. */
  function interruptedStorage(during: () => Promise<unknown>): FakeStorage {
    const storage = fakeStorage();
    const put = storage.put;
    let first = true;
    storage.put = async (input) => {
      await put(input);
      if (first) await during();
      first = false;
    };
    return storage;
  }

  const readRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, RUN_ID)))[0]!;
  /** The log's text, from whichever of its two local files is there; null when neither is. */
  const readLocal = async (logRef: string) =>
    (await exists(logRef))
      ? fs.readFile(path.join(base, logRef), "utf8")
      : (await exists(`${logRef}.gz`)) ? gunzipSync(await fs.readFile(path.join(base, `${logRef}.gz`))).toString("utf8") : null;

  it("keeps a diagnostic line that is written just after the run finished", async () => {
    const { logRef } = await seed({ finishedAt: hoursAgo(0) });
    const storage = fakeStorage();
    await archiver(PASSES["over budget"], { storage }).runSweep();
    expect(await readLocal(logRef)).toBe("before\n");
    await fs.appendFile(path.join(base, logRef), "late diagnostic\n");

    expect(await readLocal(logRef)).toBe("before\nlate diagnostic\n");
    expect((await readRun()).logStore).toBe("local_file");
    expect(storage.objects.size).toBe(0);
  });

  it.each([
    { pass: "age", hours: 23, archived: false },
    { pass: "age", hours: 25, archived: true },
    { pass: "over budget", hours: 23, archived: false },
    { pass: "over budget", hours: 25, archived: true },
  ] as const)("$pass pass: a run that finished $hours hours ago is archived: $archived", async ({ pass, hours, archived }) => {
    const { logRef } = await seed({ finishedAt: hoursAgo(hours) });
    await archiver({ ...PASSES[pass], ...(pass === "age" ? { hotRetentionDays: 0 } : {}) }).runSweep();
    expect((await readRun()).logStore).toBe(archived ? "s3" : "local_file");
    expect(await readLocal(logRef)).toBe(archived ? null : "before\n");
  });

  it.each(["age", "over budget"] as const)("%s pass: keeps the log of a run without a finish time", async (pass) => {
    const { logRef } = await seed({ finishedAt: null });
    await archiver(PASSES[pass]).runSweep();
    expect((await readRun()).logStore).toBe("local_file");
    expect(await readLocal(logRef)).toBe("before\n");
  });

  it.each([
    { run: "legacy", seed: {}, archived: true },
    { run: "native, committed", seed: { phase: "committed", savedResult: true }, archived: true },
    { run: "native, applied", seed: { phase: "applied", savedResult: true }, archived: true },
    // Restart recovery gives up like this without proof that the executor stopped.
    { run: "native, given up without a result", seed: { phase: "terminal_failure" }, archived: false },
    // The migration marker does not certify that the executor stopped either.
    { run: "native, migrated while it waited for a retry", seed: { phase: "retryable_failure", migrated: true }, archived: false },
    { run: "native, migrated while restart recovery could take it", seed: { phase: "observed", migrated: true }, archived: false },
    { run: "native, waiting for a retry", seed: { phase: "retryable_failure" }, archived: false },
    { run: "native, open to restart recovery", seed: { phase: "observed" }, archived: false },
    // The workspace export retry sets such a run to running again.
    { run: "native, given up with a saved result", seed: { phase: "terminal_failure", savedResult: true }, archived: false },
    { run: "native, migrated, given up with a saved result", seed: { phase: "terminal_failure", savedResult: true, migrated: true }, archived: false },
    { run: "native, still finalizing", seed: { phase: "workspace_finalizing", savedResult: true }, archived: false },
    { run: "native, in a phase this code does not know", seed: { phase: "something_new", migrated: true }, archived: false },
    { run: "native, without a coordinator", seed: { phase: null }, archived: false },
    { run: "in a runtime mode this code does not know", seed: { runtimeMode: "something_new" }, archived: false },
  ] as { run: string; seed: Seed; archived: boolean }[])("old run ($run) is archived: $archived, in both passes", async ({ seed: over, archived }) => {
    const { logRef } = await seed(over);
    for (const pass of Object.values(PASSES)) {
      await archiver(pass).runSweep();
      expect((await readRun()).logStore).toBe(archived ? "s3" : "local_file");
      expect(await readLocal(logRef)).toBe(archived ? null : "before\n");
      // Give the second pass the same start as the first.
      await db.update(heartbeatRuns).set({ logStore: "local_file", logRef }).where(eq(heartbeatRuns.id, RUN_ID));
      await fs.mkdir(path.dirname(path.join(base, logRef)), { recursive: true });
      await fs.writeFile(path.join(base, logRef), "before\n");
    }
  });

  it.each([
    { change: "resumed", set: () => ({ status: "running", finishedAt: null }) },
    { change: "resumed and finished again", set: () => ({ status: "succeeded", finishedAt: new Date() }) },
  ].flatMap((c) => (["age", "over budget"] as const).map((pass) => ({ ...c, pass }))))(
    "$pass pass: keeps the local log of a run that was $change during the upload",
    async ({ set, pass }) => {
      const { logRef } = await seed();
      const storage = interruptedStorage(() => db.update(heartbeatRuns).set(set()).where(eq(heartbeatRuns.id, RUN_ID)));
      const res = await archiver(PASSES[pass], { storage }).runSweep();

      expect(storage.objects.size).toBe(1);
      expect(res).toMatchObject({ ageArchived: 0, fairnessArchived: 0, failed: 1 });
      expect(await readRun()).toMatchObject({ logStore: "local_file", logRef });
      expect(await readLocal(logRef)).toBe("before\n");
    },
  );

  it.each(["retryable_failure", "terminal_failure"])("keeps the local log of a run whose coordinator became %s during the upload", async (phase) => {
    const { logRef } = await seed({ phase: "committed" });
    const storage = interruptedStorage(() =>
      db.update(nativeRunFinalizations).set({ phase }).where(eq(nativeRunFinalizations.runId, RUN_ID)));
    await archiver(PASSES.age, { storage }).runSweep();
    expect(storage.objects.size).toBe(1);
    expect((await readRun()).logStore).toBe("local_file");
    expect(await readLocal(logRef)).toBe("before\n");
  });

  it("keeps the uploaded object when another worker archived the run during the upload", async () => {
    const { logRef } = await seed();
    const objectKey = `${logRef.replace("/", "/run-logs/")}.gz`;
    const storage = interruptedStorage(() =>
      db.update(heartbeatRuns).set({ logStore: "s3", logRef: objectKey }).where(eq(heartbeatRuns.id, RUN_ID)));
    await archiver(PASSES.age, { storage }).runSweep();
    expect([...storage.objects.keys()]).toEqual([objectKey]);
    expect(await readRun()).toMatchObject({ logStore: "s3", logRef: objectKey });
  });

  it("does not mark a log missing when its run was resumed since it was selected", async () => {
    const { logRef } = await seed();
    await fs.unlink(path.join(base, logRef));
    const files = createNodeRunLogArchiverFs(base);
    const res = await archiver(PASSES.age, {
      files: {
        async prepareArchiveSource(ref) {
          await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, RUN_ID));
          return files.prepareArchiveSource(ref);
        },
      },
    }).runSweep();
    expect((await readRun()).logStore).toBe("local_file");
    expect(res).toMatchObject({ missing: 0, failed: 1 });
  });

  it("compresses a raw log beside it under one fixed name and leaves the growing log alone", async () => {
    const { logRef } = await seed();
    const rawPath = path.join(base, logRef);
    const tmp = await fs.mkdtemp(path.join(base, "tmp-"));
    vi.stubEnv("TMPDIR", tmp);
    try {
      const files = createNodeRunLogArchiverFs(base);
      let during: string[] = [];
      await archiver(PASSES.age, {
        files: {
          async prepareArchiveSource(ref) {
            const source = await files.prepareArchiveSource(ref);
            during = await fs.readdir(path.dirname(rawPath));
            await fs.appendFile(rawPath, "after the resume\n");
            await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, RUN_ID));
            return source;
          },
        },
      }).runSweep();
      expect(during.sort()).toEqual([path.basename(logRef), STAGED]);
      expect(await fs.readdir(path.dirname(rawPath))).toEqual([path.basename(logRef)]);
      expect(await fs.readFile(rawPath, "utf8")).toBe("before\nafter the resume\n");
      expect(await fs.readdir(tmp)).toEqual([]);
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it("overwrites what an interrupted archive try left behind", async () => {
    const { logRef } = await seed();
    const dir = path.dirname(path.join(base, logRef));
    await fs.writeFile(path.join(dir, STAGED), "half of an older and much longer compressed file".repeat(10));
    const storage = fakeStorage();
    expect(await archiver(PASSES.age, { storage }).runSweep()).toMatchObject({ ageArchived: 1, failed: 0 });
    expect([...storage.objects.values()].map((bytes) => gunzipSync(bytes).toString("utf8"))).toEqual(["before\n"]);
    // Nothing is left, so the folders went too.
    expect(await fs.readdir(base)).toEqual([]);
  });

  it("deletes what an interrupted archive try left behind together with the log", async () => {
    const { logRef } = await seed();
    // A worker that stops here never calls the cleanup.
    await createNodeRunLogArchiverFs(base).prepareArchiveSource(logRef);
    const dir = path.dirname(path.join(base, logRef));
    expect((await fs.readdir(dir)).sort()).toEqual([path.basename(logRef), STAGED]);

    const logs = composeRunLogStore(createDurableRunLogStore({ basePath: base }), null);
    await logs.remove!({ store: "local_file", logRef });
    expect(await fs.readdir(dir)).toEqual([]);
  });

  it.each(["before", "while"])("skips a run with one line when the volume is full %s its log is compressed", async (moment) => {
    const { logRef } = await seed();
    const warn = vi.fn();
    const storage = fakeStorage();
    const statfs = vi.spyOn(fs, "statfs").mockResolvedValue({ bavail: moment === "before" ? 0 : 1000, bsize: 1 } as never);
    try {
      // Both passes select this run.
      const res = await archiver({ ...PASSES["over budget"], hotRetentionDays: 0 }, {
        storage, log: { ...silentLog, warn },
        ...(moment === "while" ? { files: {
          async prepareArchiveSource() { throw Object.assign(new Error("no space left on device"), { code: "ENOSPC" }); },
        } } : {}),
      }).runSweep();
      expect(res).toMatchObject({ ageArchived: 0, fairnessArchived: 0, missing: 0, failed: 0 });
    } finally {
      statfs.mockRestore();
    }
    expect(warn.mock.calls).toEqual([[{ runId: RUN_ID, logRef }, expect.stringContaining("no room")]]);
    expect(await fs.readdir(path.dirname(path.join(base, logRef)))).toEqual([path.basename(logRef)]);
    expect((await readRun()).logStore).toBe("local_file");
    expect(storage.objects.size).toBe(0);
  });

  it("does not call a log missing when it cannot be read", async () => {
    const { companyId } = await seed();
    // A path below a symlink loop fails with ELOOP, not ENOENT.
    await fs.symlink("loop", path.join(base, companyId, "loop"));
    await db.update(heartbeatRuns).set({ logRef: `${companyId}/loop/run.ndjson` }).where(eq(heartbeatRuns.id, RUN_ID));
    expect(await archiver(PASSES.age).runSweep()).toMatchObject({ missing: 0, failed: 1 });
    expect((await readRun()).logStore).toBe("local_file");
  });

  it("keeps every log and says so once when an over-budget company has only young runs", async () => {
    const { companyId, logRef } = await seed({ finishedAt: hoursAgo(2) });
    const warn = vi.fn();
    const storage = fakeStorage();
    const res = await archiver(PASSES["over budget"], { storage, log: { ...silentLog, warn } }).runSweep();

    expect(res).toMatchObject({ examined: 0, fairnessArchived: 0, missing: 0, failed: 0 });
    expect(await readLocal(logRef)).toBe("before\n");
    expect(storage.objects.size).toBe(0);
    expect(warn.mock.calls).toEqual([
      [{ companyId, bytes: "before\n".length, budgetBytes: 0 }, expect.stringContaining("over its run-log budget")],
    ]);
  });

  it("still reports a later over-budget company once the item limit is used up", async () => {
    const { companyId } = await seed();
    const [later] = await db.insert(companies).values({ name: "co-2", issuePrefix: "LATER" }).returning({ id: companies.id });
    const [agent] = await db.insert(agents).values({ companyId: later!.id, name: "agent-2" }).returning({ id: agents.id });
    const addRun = (id: string, finishedAt: Date) => db.insert(heartbeatRuns).values({
      id, companyId: later!.id, agentId: agent!.id, status: "failed", finishedAt, logStore: "local_file",
      logRef: `${later!.id}/${agent!.id}/${id}.ndjson`,
    });
    await addRun("99999999-9999-9999-9999-999999999991", hoursAgo(2));
    const warn = vi.fn();
    const storage = fakeStorage();
    const sweep = () => archiver({ ...PASSES["over budget"], itemLimit: 1 }, {
      storage, log: { ...silentLog, warn },
      files: { computeCompanyHotBytes: async () => new Map([[companyId, 7], [later!.id, 9]]) },
    }).runSweep();

    expect(await sweep()).toMatchObject({ examined: 1, fairnessArchived: 1 });
    expect(warn.mock.calls).toEqual([
      [{ companyId: later!.id, bytes: 9, budgetBytes: 0 }, expect.stringContaining("over its run-log budget")],
    ]);

    // With a log that may go, the later company only has to wait for its turn: no warning, no archive.
    await addRun("99999999-9999-9999-9999-999999999992", hoursAgo(48));
    await db.update(heartbeatRuns).set({ logStore: "local_file" }).where(eq(heartbeatRuns.id, RUN_ID));
    const { logRef } = await readRun();
    const localRef = logRef!.replace("/run-logs/", "/").replace(/\.gz$/, "");
    await db.update(heartbeatRuns).set({ logRef: localRef }).where(eq(heartbeatRuns.id, RUN_ID));
    await fs.mkdir(path.dirname(path.join(base, localRef)), { recursive: true });
    await fs.writeFile(path.join(base, localRef), "before\n");
    warn.mockClear();
    expect(await sweep()).toMatchObject({ examined: 1, fairnessArchived: 1 });
    expect(warn).not.toHaveBeenCalled();
    expect(storage.objects.size).toBe(1);
  });

  it("ignores folders that are not company ids", async () => {
    const { companyId } = await seed({ finishedAt: hoursAgo(2) });
    await fs.mkdir(path.join(base, "backup", "agent"), { recursive: true });
    await fs.writeFile(path.join(base, "backup", "agent", "old.ndjson"), "copy of a log\n");
    expect([...await createNodeRunLogArchiverFs(base).computeCompanyHotBytes()]).toEqual([[companyId, "before\n".length]]);
  });

  it("still reports a later over-budget company when the lookup for an earlier one fails", async () => {
    const { companyId } = await seed({ finishedAt: hoursAgo(2) });
    const warn = vi.fn();
    const error = vi.fn();
    // Postgres refuses this id, so the real lookup fails.
    await archiver(PASSES["over budget"], {
      log: { ...silentLog, warn, error },
      files: { computeCompanyHotBytes: async () => new Map([["not-a-company", 9], [companyId, 7]]) },
    }).runSweep();
    expect(error.mock.calls).toEqual([
      [{ err: expect.anything(), companyId: "not-a-company" }, expect.stringContaining("lookup failed")],
    ]);
    expect(warn.mock.calls).toEqual([
      [{ companyId, bytes: 7, budgetBytes: 0 }, expect.stringContaining("over its run-log budget")],
    ]);
  });

  it.each(["age", "over budget"] as const)("%s pass: a compressed log still goes when more raw logs than the item limit do not fit", async (pass) => {
    const { companyId, logRef } = await seed();
    const dir = path.dirname(path.join(base, logRef));
    const agentId = path.basename(dir);
    const add = async (n: number, days: number, name: string, content: string | Buffer) => {
      const id = `99999999-9999-4999-8999-${String(n).padStart(12, "0")}`;
      await fs.writeFile(path.join(dir, `${id}${name}`), content);
      await db.insert(heartbeatRuns).values({
        id, companyId, agentId, status: "failed", finishedAt: hoursAgo(days * 24),
        logStore: "local_file", logRef: `${companyId}/${agentId}/${id}${name}`,
      });
      return id;
    };
    // 30 raw logs, all older than the compressed one.
    for (let n = 1; n < 30; n += 1) await add(n, 40 + n, ".ndjson", "raw\n");
    const compressed = await add(30, 35, ".ndjson.gz", gzipSync("small\n"));

    const warn = vi.fn();
    const storage = fakeStorage();
    const statfs = vi.spyOn(fs, "statfs").mockResolvedValue({ bavail: 0, bsize: 1 } as never);
    try {
      expect(await archiver({ ...PASSES[pass], itemLimit: 25 }, { storage, log: { ...silentLog, warn } }).runSweep())
        .toMatchObject({ examined: 31, ageArchived: pass === "age" ? 1 : 0, fairnessArchived: pass === "age" ? 0 : 1, failed: 0 });
    } finally {
      statfs.mockRestore();
    }
    expect([...storage.objects.keys()]).toEqual([expect.stringContaining(compressed)]);
    // Each raw log was tried once.
    expect(new Set(warn.mock.calls.map(([fields]) => fields.runId)).size).toBe(30);
    expect(warn).toHaveBeenCalledTimes(30);
  });

  // Known limit: an upload that was refused at the switch stays under the run's one
  // object key, and the store never overwrites a key. Such a log stays on the local disk.
  it("keeps the local log when an older upload of a since-grown log holds its key", async () => {
    const { logRef } = await seed();
    const objects = new Map<string, { bytes: Buffer; checksumSha256?: string }>();
    const provider: StorageProvider = {
      id: "s3",
      backendId: "memory",
      shared: true,
      async putObject({ objectKey, body, checksumSha256 }) {
        const bytes = body instanceof Readable ? await readStreamToBuffer(body) : body;
        if (objects.has(objectKey)) throw Object.assign(new Error("Object already exists"), { status: 409 });
        objects.set(objectKey, { bytes, checksumSha256 });
        return {};
      },
      async headObject({ objectKey }) {
        const object = objects.get(objectKey);
        return object
          ? { exists: true, contentLength: object.bytes.length, checksumSha256: object.checksumSha256 }
          : { exists: false };
      },
      async getObject() { throw new Error("not used"); },
      async deleteObject({ objectKey }) { objects.delete(objectKey); },
    };
    const store = createObjectStoreRunLogArchiverStorage(createObjectStore({
      provider, metadata: createDrizzleDurableObjectMetadataStore(db), log: silentLog,
    }), async () => { throw new Error("not used"); });
    let uploads = 0;
    const storage: RunLogArchiverStorage = {
      ...store,
      async put(input) {
        await store.put(input);
        if (++uploads > 1) return;
        await fs.appendFile(path.join(base, logRef), "after the resume\n");
        await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, RUN_ID));
      },
    };
    const sweep = () => archiver(PASSES["over budget"], { storage }).runSweep();

    expect(await sweep()).toMatchObject({ fairnessArchived: 0, failed: 1 });
    await db.update(heartbeatRuns).set({ finishedAt: hoursAgo(48) }).where(eq(heartbeatRuns.id, RUN_ID));
    expect(await sweep()).toMatchObject({ examined: 1, fairnessArchived: 0, failed: 1 });
    expect(objects.size).toBe(1);
    expect(await readRun()).toMatchObject({ logStore: "local_file", logRef });
    expect(await readLocal(logRef)).toBe("before\nafter the resume\n");
  });
});
