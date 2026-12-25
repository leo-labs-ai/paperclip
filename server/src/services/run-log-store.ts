import { constants, createReadStream, createWriteStream, promises as fs } from "node:fs";
import path from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { createGzip, createGunzip } from "node:zlib";
import { pipeline } from "node:stream/promises";
import { addAbortSignal, pipeline as connectStreams } from "node:stream";
import type { Readable } from "node:stream";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import type { StorageProvider } from "../storage/types.js";
import type { ObjectJournalIOPriority } from "./object-byte-journal.js";
import { createObjectRunLogStore } from "./object-run-log-store.js";
import { resolveRunEvidenceStorage } from "./run-evidence-storage.js";

import { notFound } from "../errors.js";
import { resolvePaperclipInstanceRoot } from "../home-paths.js";
import { logger } from "../middleware/logger.js";
import {
  getRunLogArchiveObjectStore,
  getRunLogArchiveStorageProvider,
} from "../storage/index.js";

/**
 * Storage tier a run-log currently lives in.
 *  - `local_file`: hot copy on the shared volume (may be raw `.ndjson` or `.ndjson.gz`).
 *  - `s3`: cold copy archived to object storage; `logRef` is the full S3 object key.
 *  - `missing`: hot copy is gone and was never archived (e.g. purged during an
 *    ENOSPC incident). Reads 404; the archiver sets this so dead rows leave the
 *    sweep candidate pool instead of burning the failure budget every sweep.
 * The DB column is the source of truth; the archiver flips it local_file → s3
 * (or local_file → missing when the hot file has vanished).
 */
export type RunLogStoreType = "local_file" | "s3" | "missing" | "s3_segments" | "s3_archive";

/** Object-key namespace for archived run-logs: `<companyId>/run-logs/<agentId>/<runId>.ndjson.gz`. */
export const RUN_LOG_OBJECT_NAMESPACE = "run-logs";

/** Minimal storage surface the store needs to stream an archived (s3) run-log back. */
export interface RunLogS3Reader {
  getObject(input: { objectKey: string; signal?: AbortSignal }): Promise<{ stream: Readable }>;
  deleteObject?(input: { objectKey: string; signal?: AbortSignal }): Promise<void>;
}

export interface CreateRunLogStoreOptions {
  /** When set, `read()` can resolve archived `store: "s3"` handles. */
  s3Reader?: RunLogS3Reader | null;
}

export interface DurableRunLogStoreOptions extends CreateRunLogStoreOptions {
  basePath: string;
  // Mirrors active and finalized logs to object storage. This is separate from
  // the fork's cold-archive reader, which serves compressed archived handles.
  s3?: {
    provider: StorageProvider;
    keyPrefix?: string;
    inflightMirrorMs?: number;
  };
}

export function isRunLogStoreType(value: unknown): value is RunLogStoreType {
  return value === "s3" || value === "missing" || value === "local_file" || value === "s3_segments" || value === "s3_archive";
}

export interface RunLogHandle {
  store: RunLogStoreType;
  logRef: string;
  attemptId?: string;
  initialBytes?: number;
  initialSequence?: number;
  initialSourceCursor?: number;
  /** Exact immutable prefix has a durable source-coverage proof, not just a max cursor. */
  initialSourcePrefixVerified?: boolean;
}

export interface RunLogReadOptions {
  offset?: number;
  limitBytes?: number;
  /** Include the start of the first NDJSON record when reading a log tail. */
  alignStartToRecord?: boolean;
  signal?: AbortSignal;
  priority?: ObjectJournalIOPriority;
}

export interface RunLogReadResult {
  content: string;
  nextOffset?: number;
}

interface RunLogByteRange {
  bytes: Buffer;
  nextOffset?: number;
}

export interface RunLogFinalizeSummary {
  /** Byte length of the ORIGINAL, uncompressed log content; null if writes did not settle. */
  bytes: number | null;
  /** sha256 of the ORIGINAL, uncompressed log content; null if writes did not settle. */
  sha256?: string | null;
  compressed: boolean;
  /** Final relative logRef to persist — `.ndjson.gz` when compressed, else `.ndjson`. */
  logRef: string;
}

export interface RunLogBeginInput {
  companyId: string;
  agentId: string;
  runId: string;
  // Set only when persisted run lifecycle state proves no earlier attempt
  // began this log, so no durable prefix can exist to restore. Omitted means
  // the run may be a retry or recovery and the durable mirror is checked.
  newRun?: boolean;

  assertWriterAuthority?: () => Promise<void>;
  previousStore?: RunLogStoreType;
  signal?: AbortSignal;
}

export interface RunLogStore {
  begin(input: RunLogBeginInput): Promise<RunLogHandle>;
  append(
    handle: RunLogHandle,
    event: { stream: "stdout" | "stderr" | "system"; chunk: string; ts: string; seq?: number; sourceCursor?: number;
      /** Caller proved this is ordered canonical output or a non-native diagnostic. */
      preservesSourceCoverage?: boolean },
  ): Promise<number>;
  enqueue?(
    handle: RunLogHandle,
    event: Parameters<RunLogStore["append"]>[1],
  ): Promise<{ committed: Promise<number> }>;
  flush?(handle: RunLogHandle): Promise<void>;
  /** Record the caller's complete ordered source-prefix proof without changing log bytes. */
  recordVerifiedSourcePrefix?(handle: RunLogHandle, sourceCursor: number): Promise<void>;
  finalize(handle: RunLogHandle, options?: { computeDigest?: boolean }): Promise<RunLogFinalizeSummary>;
  read(handle: RunLogHandle, opts?: RunLogReadOptions): Promise<RunLogReadResult>;
  remove?(handle: RunLogHandle, signal?: AbortSignal): Promise<void>;
  // Optional so existing fakes/fixtures keep compiling: uploads every dirty
  // in-flight mirror immediately (graceful-shutdown path). No-op when the
  // in-flight mirror is not enabled.
  flushInflightMirrors?(): Promise<void>;
}

function safeSegments(...segments: string[]) {
  return segments.map((segment) => segment.replace(/[^a-zA-Z0-9._-]/g, "_"));
}

function normalizeKeyPrefix(prefix: string | undefined): string {
  if (!prefix) return "";
  return prefix.trim().split("/").filter(Boolean).join("/");
}

function attachAbortSignal(stream: Readable, signal?: AbortSignal): Readable {
  return signal ? addAbortSignal(signal, stream) : stream;
}

function resolveWithin(basePath: string, relativePath: string) {
  const resolved = path.resolve(basePath, relativePath);
  const base = path.resolve(basePath) + path.sep;
  if (!resolved.startsWith(base) && resolved !== path.resolve(basePath)) {
    throw new Error("Invalid log path");
  }
  return resolved;
}

/**
 * Compression is on by default. Set `PAPERCLIP_RUN_LOG_COMPRESS=0` (or `false`)
 * to keep completed run-logs as raw `.ndjson`. Read at finalize time so tests
 * and operators can toggle it without a restart.
 */
function compressionEnabled(): boolean {
  const raw = process.env.PAPERCLIP_RUN_LOG_COMPRESS;
  if (raw == null) return true;
  const normalized = raw.trim().toLowerCase();
  return normalized !== "0" && normalized !== "false" && normalized !== "no" && normalized !== "off";
}

const DEFAULT_RUN_LOG_MAX_BYTES = 512 * 1024 * 1024; // 512 MiB

/**
 * Per-run cap on persisted (uncompressed) log bytes, so a single runaway run
 * cannot fill the shared volume between daily sweeps. Set
 * `PAPERCLIP_RUN_LOG_MAX_BYTES` to override; unset/invalid/<=0 falls back to
 * the 512 MiB default. Read per call so tests/operators can retune without a
 * restart.
 */
function runLogMaxBytes(): number {
  const raw = process.env.PAPERCLIP_RUN_LOG_MAX_BYTES;
  if (raw == null) return DEFAULT_RUN_LOG_MAX_BYTES;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) return DEFAULT_RUN_LOG_MAX_BYTES;
  return parsed;
}

const RUN_LOG_TRUNCATION_STREAM = "system" as const;

interface RunLogCapState {
  writtenBytes: number;
  truncated: boolean;
}

/**
 * Range-read a gzip stream. offset/limitBytes semantics are over the
 * UNCOMPRESSED byte stream. The whole payload is never buffered: the first
 * `offset` decompressed bytes are discarded, up to `limitBytes` bytes are
 * collected, then the pipeline is destroyed early. `nextOffset` is set only
 * when the underlying stream still had data past what we returned.
 *
 * `source` is any Readable of gzip bytes — a local `createReadStream` for the
 * hot tier, or an S3 object stream for the cold tier — so both tiers share one
 * decompression + slicing implementation.
 *
 * nextOffset divergence from the raw path: when the decompressed stream ends at
 * (or before) what we returned, `nextOffset` is left undefined — i.e. "done".
 * readFileRange instead clamps and can return nextOffset === size so a live tail
 * keeps polling. That is intentional: a finalized `.gz` is immutable, so "no
 * more bytes" is terminal and there is nothing to poll for. An offset at/beyond
 * uncompressed EOF therefore yields `{ content: "", nextOffset: undefined }`.
 */
export async function readGunzipRange(
  source: Readable,
  offset: number,
  limitBytes: number,
): Promise<RunLogReadResult> {
  const { bytes, nextOffset } = await readGunzipBytes(source, offset, limitBytes);
  return { content: bytes.toString("utf8"), nextOffset };
}

async function readGunzipBytes(source: Readable, offset: number, limitBytes: number): Promise<RunLogByteRange> {
  if (limitBytes <= 0) {
    source.destroy();
    return { bytes: Buffer.alloc(0), nextOffset: offset };
  }

  let skipped = 0; // uncompressed bytes discarded so far (up to offset)
  let collected = 0; // uncompressed bytes retained (up to limitBytes)
  let hasMore = false; // stream produced data beyond what we returned
  const chunks: Buffer[] = [];

  const gunzip = createGunzip();

  await new Promise<void>((resolve, reject) => {
    let finished = false;
    const finish = (err?: Error) => {
      if (finished) return;
      finished = true;
      // Stop the pipeline early once we have enough; ignore late errors.
      source.destroy();
      gunzip.destroy();
      if (err) reject(err);
      else resolve();
    };

    source.on("error", finish);
    gunzip.on("error", finish);
    gunzip.on("end", () => finish());

    gunzip.on("data", (raw: Buffer) => {
      let buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);

      // Discard bytes before `offset`.
      if (skipped < offset) {
        const toSkip = Math.min(offset - skipped, buf.length);
        skipped += toSkip;
        buf = buf.subarray(toSkip);
        if (buf.length === 0) return;
      }

      if (collected >= limitBytes) {
        // Already full; any further byte means there is more data.
        hasMore = true;
        finish();
        return;
      }

      const remaining = limitBytes - collected;
      if (buf.length <= remaining) {
        chunks.push(buf);
        collected += buf.length;
      } else {
        chunks.push(buf.subarray(0, remaining));
        collected += remaining;
        hasMore = true;
        finish();
      }
    });

    source.pipe(gunzip);
  });

  const bytes = Buffer.concat(chunks);
  const nextOffset = hasMore ? offset + collected : undefined;
  return { bytes, nextOffset };
}

/**
 * Stream-gzip `srcAbs` → `destAbs` crash-safely (tmp → rename). Does NOT unlink
 * the source; callers decide when the raw file is safe to remove. Used by
 * finalize (compress-on-complete).
 */
export async function gzipFileToGz(srcAbs: string, destAbs: string): Promise<void> {
  const tmpAbs = `${destAbs}.${randomUUID()}.tmp`;
  try {
    await pipeline(createReadStream(srcAbs), createGzip(), createWriteStream(tmpAbs, { flags: "wx", mode: 0o600 }));
    await fs.rename(tmpAbs, destAbs);
  } catch (err) {
    await fs.unlink(tmpAbs).catch(() => undefined);
    throw err;
  }
}

async function gunzipFileToRaw(srcAbs: string, destAbs: string): Promise<void> {
  const tmpAbs = `${destAbs}.${randomUUID()}.tmp`;
  try {
    await pipeline(createReadStream(srcAbs), createGunzip(), createWriteStream(tmpAbs, { flags: "wx", mode: 0o600 }));
    await fs.link(tmpAbs, destAbs);
    await fs.rm(srcAbs, { force: true });
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code !== "EEXIST" && !(code === "ENOENT" && await fs.stat(destAbs).catch(() => null))) throw error;
  } finally {
    await fs.rm(tmpAbs, { force: true });
  }
}

/** Absolute base dir the default run-log store reads/writes (env-overridable). */
export function resolveRunLogBasePath(): string {
  return process.env.RUN_LOG_BASE_PATH ?? path.resolve(resolvePaperclipInstanceRoot(), "data", "run-logs");
}

function toPosixKey(relPath: string): string {
  return relPath.split(path.sep).join("/");
}

async function sha256File(filePath: string): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    const hash = createHash("sha256");
    const stream = createReadStream(filePath);
    stream.on("data", (chunk) => hash.update(chunk));
    stream.on("error", reject);
    stream.on("end", () => resolve(hash.digest("hex")));
  });
}

/**
 * Where a raw run log is compressed for its upload: beside the log, under one name
 * per run. A copy that an interrupted try left behind is overwritten by the next
 * try and removed together with the log. No reader ever looks at this name.
 */
export function runLogArchiveStagingPath(localLogPath: string): string {
  return `${localLogPath.replace(/\.ndjson(?:\.gz)?$/, "")}.ndjson.archive.tmp`;
}

/** Compress `srcAbs` to `destAbs`, replacing it; size and hash are those of the bytes written. */
async function gzipForArchive(srcAbs: string, destAbs: string): Promise<{ bytes: number; sha256: string }> {
  const [{ size }, disk] = await Promise.all([fs.stat(srcAbs), fs.statfs(path.dirname(destAbs))]);
  // Running logs share this volume: do not start what could fill it.
  if (disk.bavail * disk.bsize < size) {
    throw Object.assign(new Error("No room to compress the run log"), { code: "ENOSPC" });
  }
  const hash = createHash("sha256");
  let bytes = 0;
  await pipeline(
    createReadStream(srcAbs),
    createGzip(),
    async function* (chunks: AsyncIterable<Buffer>) {
      for await (const chunk of chunks) {
        hash.update(chunk);
        bytes += chunk.length;
        yield chunk;
      }
    },
    createWriteStream(destAbs, { mode: 0o600 }),
  );
  return { bytes, sha256: hash.digest("hex") };
}

export interface RunLogArchiveSource {
  /** Absolute path to the gzip file to upload: the stored `.gz`, or the staged copy of a raw log. */
  absPath: string;
  /** Absolute path of the log's `.gz` in the run-log tree; it need not exist. */
  canonicalGzPath: string;
  /** Relative path (posix) under the base dir, e.g. `<companyId>/<agentId>/<runId>.ndjson.gz`. */
  relPath: string;
  /** Company-scoped durable key: `<companyId>/run-logs/<agentId>/<runId>.ndjson.gz`. */
  objectKey: string;
  /** Compressed size in bytes. */
  bytes: number;
  /** SHA-256 of the exact compressed bytes uploaded. */
  sha256: string;
  /** Remove the staged copy, if there is one. Call this on every exit. */
  cleanup(): Promise<void>;
}

/** Whether a file is there. Only "no such file" means no; any other error is thrown. */
async function fileExists(absPath: string): Promise<boolean> {
  try {
    await fs.stat(absPath);
    return true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return false;
    throw err;
  }
}

/**
 * Resolve the local file backing a run-log `logRef` as a gzip file, ready for
 * cold-archive upload, with the same drift tolerance as the read path. This never
 * changes the log itself: a raw `.ndjson` is compressed to a staged copy beside it,
 * because a resumed run may be appending to it. Throws `notFound` when nothing backs
 * the ref on disk, and an `ENOSPC` error when the volume has no room for the copy.
 */
export async function prepareRunLogArchiveSource(
  basePath: string,
  logRef: string,
): Promise<RunLogArchiveSource> {
  const direct = resolveWithin(basePath, logRef);
  const isGz = logRef.endsWith(".gz");
  const canonicalGzPath = isGz ? direct : `${direct}.gz`;
  // The exact ref first, then its raw or compressed sibling.
  let found = direct;
  if (!(await fileExists(direct))) {
    if (!logRef.endsWith(".ndjson") && !logRef.endsWith(".ndjson.gz")) throw notFound("Run log not found");
    found = resolveWithin(basePath, isGz ? logRef.slice(0, -".gz".length) : `${logRef}.gz`);
    if (!(await fileExists(found))) throw notFound("Run log not found");
  }

  const relPath = toPosixKey(path.relative(basePath, canonicalGzPath));
  const [companyId, ...companyRelativePath] = relPath.split("/");
  if (!companyId || companyRelativePath.length === 0) {
    throw new Error("Invalid company-scoped run-log path");
  }

  const staged = found === canonicalGzPath ? null : runLogArchiveStagingPath(direct);
  const cleanup = async () => {
    if (staged) await fs.rm(staged, { force: true }).catch(() => undefined);
  };
  try {
    const content = staged
      ? await gzipForArchive(found, staged)
      : { bytes: (await fs.stat(found)).size, sha256: await sha256File(found) };
    return {
      absPath: staged ?? found,
      canonicalGzPath,
      relPath,
      objectKey: `${companyId}/${RUN_LOG_OBJECT_NAMESPACE}/${companyRelativePath.join("/")}`,
      ...content,
      cleanup,
    };
  } catch (err) {
    await cleanup();
    throw err;
  }
}

export function createDurableRunLogStore(options: DurableRunLogStoreOptions): RunLogStore {
  const { basePath, s3 } = options;
  const s3Reader = options.s3Reader;
  const s3Prefix = normalizeKeyPrefix(s3?.keyPrefix);
  const inflightMirrorMs = s3?.inflightMirrorMs && s3.inflightMirrorMs > 0 ? s3.inflightMirrorMs : 0;

  function s3Key(logRef: string): string {
    return s3Prefix ? `${s3Prefix}/${logRef}` : logRef;
  }

  interface InflightMirrorEntry {
    dirty: boolean;
    lastMirrorAt: number;
    timer: NodeJS.Timeout | null;
    upload: Promise<boolean> | null;
  }
  const inflightMirrors = new Map<string, InflightMirrorEntry>();

  function mirrorInflightNow(logRef: string, entry: InflightMirrorEntry): Promise<boolean> {
    entry.dirty = false;
    const upload = (async () => {
      const absPath = resolveWithin(basePath, logRef);
      const stat = await fs.stat(absPath);
      if (stat.size === 0) return true;
      await s3!.provider.putObject({
        objectKey: s3Key(logRef),
        body: createReadStream(absPath, { start: 0, end: stat.size - 1 }),
        contentType: "application/x-ndjson",
        contentLength: stat.size,
      });
      return true;
    })().catch((err) => {
      logger.warn({ err, objectKey: s3Key(logRef) }, "run-log: failed to mirror in-flight log");
      entry.dirty = true;
      return false;
    }).finally(() => {
      entry.lastMirrorAt = Date.now();
      entry.upload = null;
      if (entry.dirty) scheduleInflightMirror(logRef, entry);
    });
    entry.upload = upload;
    return upload;
  }

  function scheduleInflightMirror(logRef: string, entry: InflightMirrorEntry): void {
    if (inflightMirrors.get(logRef) !== entry || entry.timer || entry.upload) return;
    const delay = Math.max(0, inflightMirrorMs - (Date.now() - entry.lastMirrorAt));
    entry.timer = setTimeout(() => {
      entry.timer = null;
      void mirrorInflightNow(logRef, entry);
    }, delay);
    entry.timer.unref?.();
  }

  function noteInflightAppend(logRef: string): void {
    if (!s3 || inflightMirrorMs <= 0) return;
    let entry = inflightMirrors.get(logRef);
    if (!entry) {
      entry = { dirty: false, lastMirrorAt: Date.now(), timer: null, upload: null };
      inflightMirrors.set(logRef, entry);
    }
    entry.dirty = true;
    scheduleInflightMirror(logRef, entry);
  }

  async function retireInflightMirror(logRef: string): Promise<void> {
    const entry = inflightMirrors.get(logRef);
    if (!entry) return;
    inflightMirrors.delete(logRef);
    if (entry.timer) {
      clearTimeout(entry.timer);
      entry.timer = null;
    }
    if (entry.upload) await entry.upload;
  }

  // logRef -> cap-tracking state. Cleared in finalize(); reseeded from disk
  // (fs.stat) the first time an unknown logRef is appended to, so a server
  // restart mid-run doesn't lose the running total.
  const capState = new Map<string, RunLogCapState>();
  // Close append admission per handle at finalize, then drain accepted disk
  // writes before hashing/compressing. A later retry can reuse the same logRef.
  const closingHandles = new WeakSet<RunLogHandle>();
  const abandonedHandles = new WeakSet<RunLogHandle>();
  const pendingAppends = new WeakMap<RunLogHandle, Set<Promise<void>>>();
  const appendAfterFinalizeWarned = new WeakSet<RunLogHandle>();

  async function ensureDir(relativeDir: string) {
    const dir = resolveWithin(basePath, relativeDir);
    await fs.mkdir(dir, { recursive: true });
  }

  async function getCapState(logRef: string, absPath: string): Promise<RunLogCapState> {
    const existing = capState.get(logRef);
    if (existing) return existing;
    const stat = await fs.stat(absPath).catch(() => null);
    const writtenBytes = stat?.size ?? 0;
    // Restart seeding: a run already at/over the cap had its truncation marker
    // written by the previous instance (or the file is already over cap). Seed
    // `truncated: true` so we silently drop further appends instead of writing a
    // SECOND marker. Only a live crossing of the cap (below) writes the marker.
    const seeded: RunLogCapState = {
      writtenBytes,
      truncated: writtenBytes >= runLogMaxBytes(),
    };
    capState.set(logRef, seeded);
    return seeded;
  }

  async function readLocalRange(
    filePath: string,
    offset: number,
    limitBytes: number,
    signal?: AbortSignal,
  ): Promise<RunLogByteRange | null> {
    signal?.throwIfAborted();
    const start = Math.max(0, offset);
    // Read one extra byte to discover whether another page exists. A single
    // abortable stream avoids an uncancellable stat before opening the file.
    const chunks: Buffer[] = [];
    try {
      const stream = createReadStream(filePath, { start, end: start + limitBytes, signal });
      for await (const chunk of stream) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      }
    } catch (err) {
      signal?.throwIfAborted();
      // A missing file, including deletion before open, falls back to S3.
      if ((err as NodeJS.ErrnoException | null)?.code === "ENOENT") return null;
      throw err;
    }
    signal?.throwIfAborted();
    const bytes = Buffer.concat(chunks);
    const nextOffset = bytes.length > limitBytes ? start + limitBytes : undefined;
    return { bytes: bytes.subarray(0, limitBytes), nextOffset };
  }

  async function readS3Range(
    logRef: string,
    offset: number,
    limitBytes: number,
    signal?: AbortSignal,
  ): Promise<RunLogByteRange> {
    signal?.throwIfAborted();
    if (!s3) throw notFound("Run log not found");
    const objectKey = s3Key(logRef);
    const head = await s3.provider.headObject({ objectKey, signal });
    signal?.throwIfAborted();
    if (!head.exists) throw notFound("Run log not found");

    const total = head.contentLength ?? 0;
    const start = Math.max(0, Math.min(offset, total));
    const end = Math.min(start + limitBytes - 1, total - 1);
    if (total === 0 || start > end) return { bytes: Buffer.alloc(0), nextOffset: start < total ? start : undefined };

    const result = await s3.provider.getObject({ objectKey, range: { start, end }, signal });
    signal?.throwIfAborted();
    const stream = attachAbortSignal(result.stream, signal);
    const chunks: Buffer[] = [];
    for await (const chunk of stream) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    signal?.throwIfAborted();
    const nextOffset = end + 1 < total ? end + 1 : undefined;
    return { bytes: Buffer.concat(chunks), nextOffset };
  }

  /**
   * Resolve which file backs a logRef, tolerating drift between the DB row's
   * ref and what is on disk:
   *  - exact path if present
   *  - `.ndjson` ref → try `.ndjson.gz` (legacy rows + the compress crash window)
   *  - `.ndjson.gz` ref → try raw `.ndjson` (gzip-failure fallback)
   * Returns null when no local copy exists so the durable reader can try S3.
   */
  async function readLocalLog(logRef: string, start: number, length: number, signal?: AbortSignal) {
    const candidates = [logRef];
    if (logRef.endsWith(".ndjson")) candidates.push(`${logRef}.gz`);
    if (logRef.endsWith(".ndjson.gz")) candidates.push(logRef.slice(0, -3));
    for (const candidate of candidates) {
      const file = resolveWithin(basePath, candidate);
      if (candidate.endsWith(".gz")) {
        try {
          return await readGunzipBytes(createReadStream(file, { signal }), start, length);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
      } else {
        const range = await readLocalRange(file, start, length, signal);
        if (range) return range;
      }
    }
    return null;
  }

  return {
    async begin(input) {
      const [companyId, agentId] = safeSegments(input.companyId, input.agentId);
      const runId = safeSegments(input.runId)[0]!;
      const relDir = path.join(companyId, agentId);
      const relPath = path.join(relDir, `${runId}.ndjson`);
      await ensureDir(relDir);

      const absPath = resolveWithin(basePath, relPath);
      await retireInflightMirror(relPath);
      const rawExists = await fs.stat(absPath).then(() => true, () => false);
      const gzPath = `${absPath}.gz`;
      if (!rawExists && await fs.stat(gzPath).catch(() => null)) {
        // A retry may reopen a previously finalized run. Restore the compressed
        // prefix before appending so every attempt remains in chronological order.
        await gunzipFileToRaw(gzPath, absPath);
      } else if (!rawExists && s3 && input.newRun !== true) {
        const head = await s3.provider.headObject({ objectKey: s3Key(relPath) });
        if (head.exists) {
          const temporary = `${absPath}.${randomUUID()}.restore`;
          try {
            const object = await s3.provider.getObject({ objectKey: s3Key(relPath) });
            await pipeline(object.stream, createWriteStream(temporary, { flags: "wx", mode: 0o600 }));
            if (typeof head.contentLength === "number" && (await fs.stat(temporary)).size !== head.contentLength) {
              throw new Error("Durable run log restore returned an incomplete prefix");
            }
            await fs.link(temporary, absPath).catch((err: NodeJS.ErrnoException) => {
              if (err.code !== "EEXIST") throw err;
            });
          } finally {
            await fs.rm(temporary, { force: true });
          }
        }
      }
      const file = await fs.open(absPath, "a", 0o600);
      await file.close();
      return { store: "local_file", logRef: relPath, attemptId: randomUUID() };
    },

    async append(handle, event) {
      if (handle.store !== "local_file") return 0;
      if (closingHandles.has(handle)) {
        if (!appendAfterFinalizeWarned.has(handle)) {
          appendAfterFinalizeWarned.add(handle);
          logger.warn({ logRef: handle.logRef }, "run-log: append after finalize ignored");
        }
        return 0;
      }

      const operation = (async () => {
        const absPath = resolveWithin(basePath, handle.logRef);
        const state = await getCapState(handle.logRef, absPath);
        if (state.truncated) return 0;

        const line = JSON.stringify({
          ts: event.ts,
          ...(handle.attemptId ? { attemptId: handle.attemptId } : {}),
          stream: event.stream,
          chunk: event.chunk,
          ...(typeof event.seq === "number" && Number.isFinite(event.seq) ? { seq: event.seq } : {}),
        });
        const persisted = `${line}\n`;
        const persistedBytes = Buffer.byteLength(persisted, "utf8");
        const capBytes = runLogMaxBytes();

        if (state.writtenBytes + persistedBytes > capBytes) {
          state.truncated = true;
          const marker = `${JSON.stringify({
            ts: event.ts,
            stream: RUN_LOG_TRUNCATION_STREAM,
            chunk: `[run-log truncated: size cap ${capBytes} bytes reached; further output dropped]`,
          })}\n`;
          await fs.appendFile(absPath, marker, "utf8");
          state.writtenBytes += Buffer.byteLength(marker, "utf8");
          if (!closingHandles.has(handle)) noteInflightAppend(handle.logRef);
          return 0;
        }

        await fs.appendFile(absPath, persisted, "utf8");
        state.writtenBytes += persistedBytes;
        if (!closingHandles.has(handle)) noteInflightAppend(handle.logRef);
        return persistedBytes;
      })();
      let pending = pendingAppends.get(handle);
      if (!pending) {
        pending = new Set();
        pendingAppends.set(handle, pending);
      }
      const settled = operation.then(() => undefined, () => undefined);
      pending.add(settled);
      try {
        return await operation;
      } finally {
        pending.delete(settled);
      }
    },

    async finalize(handle) {
      closingHandles.add(handle);
      if (handle.store !== "local_file") {
        return { bytes: 0, compressed: false, logRef: handle.logRef };
      }
      const pending = pendingAppends.get(handle);
      if (abandonedHandles.has(handle)) return { bytes: null, sha256: null, compressed: false, logRef: handle.logRef };
      if (pending?.size) {
        let timer: NodeJS.Timeout | undefined;
        const drained = await Promise.race([
          Promise.all([...pending]).then(() => true),
          new Promise<boolean>((resolve) => {
            timer = setTimeout(() => resolve(false), 3_000);
            timer.unref?.();
          }),
        ]);
        if (timer) clearTimeout(timer);
        if (!drained) {
          abandonedHandles.add(handle);
          logger.warn({ logRef: handle.logRef }, "run-log: pending writes did not settle; final size and hash are unknown");
          void retireInflightMirror(handle.logRef).catch(() => undefined);
          return { bytes: null, sha256: null, compressed: false, logRef: handle.logRef };
        }
      }
      await retireInflightMirror(handle.logRef);
      capState.delete(handle.logRef);
      const absPath = resolveWithin(basePath, handle.logRef);
      const stat = await fs.stat(absPath).catch(() => null);
      if (!stat) throw notFound("Run log not found");

      // bytes/sha256 always describe the ORIGINAL uncompressed content.
      const rawBytes = stat.size;
      const rawSha256 = await sha256File(absPath);

      if (s3) {
        try {
          await s3.provider.putObject({
            objectKey: s3Key(handle.logRef),
            body: createReadStream(absPath),
            contentType: "application/x-ndjson",
            contentLength: stat.size,
          });
        } catch (err) {
          logger.warn({ err, objectKey: s3Key(handle.logRef) }, "run-log: failed to mirror finalized log");
        }
      }

      const uncompressedSummary: RunLogFinalizeSummary = {
        bytes: rawBytes,
        sha256: rawSha256,
        compressed: false,
        logRef: handle.logRef,
      };

      if (!compressionEnabled()) {
        return uncompressedSummary;
      }

      const gzRef = `${handle.logRef}.gz`;
      const gzAbs = resolveWithin(basePath, gzRef);

      // Crash-safe ordering: write tmp → rename → unlink raw. On any failure,
      // clean up the tmp and keep the raw file. finalize must never lose the
      // log or throw just because gzip failed.
      try {
        await gzipFileToGz(absPath, gzAbs);
        await fs.unlink(absPath).catch((unlinkErr) => {
          // Compressed copy is durable; a leftover raw file is harmless (read()
          // prefers the exact ref, which is now the .gz).
          logger.warn(
            { err: unlinkErr, logRef: handle.logRef },
            "run-log: failed to unlink raw file after compression",
          );
        });
        return {
          bytes: rawBytes,
          sha256: rawSha256,
          compressed: true,
          logRef: gzRef,
        };
      } catch (err) {
        logger.warn(
          { err, logRef: handle.logRef },
          "run-log: compression failed; leaving raw log uncompressed",
        );
        return uncompressedSummary;
      }
    },

    async read(handle, opts) {
      opts?.signal?.throwIfAborted();
      const offset = Math.max(0, opts?.offset ?? 0);
      const limitBytes = opts?.limitBytes ?? 256_000;
      if (handle.store !== "local_file" && handle.store !== "s3") throw notFound("Run log not found");
      const readRange = async (start: number, length: number) => {
        if (handle.store === "s3") {
          if (!s3Reader) throw notFound("Run log not found");
          const { stream } = await s3Reader.getObject({ objectKey: handle.logRef, signal: opts?.signal });
          return readGunzipBytes(attachAbortSignal(stream, opts?.signal), start, length);
        }
        return await readLocalLog(handle.logRef, start, length, opts?.signal)
          ?? await readS3Range(handle.logRef.replace(/\.gz$/, ""), start, length, opts?.signal);
      };
      const result = await readRange(offset, limitBytes);
      if (!opts?.alignStartToRecord || offset === 0 || result.bytes.length === 0) {
        return { content: result.bytes.toString("utf8"), nextOffset: result.nextOffset };
      }
      // Walk back only to the preceding record boundary. Keep bytes intact
      // until decoding so a tail beginning inside UTF-8 text is not corrupted.
      const parts = [result.bytes];
      let before = offset;
      while (before > 0) {
        const start = Math.max(0, before - 32_000);
        const prefix = await readRange(start, before - start);
        if (prefix.bytes.length !== before - start) throw new Error("Run log changed while reading its tail");
        const boundary = prefix.bytes.lastIndexOf(10);
        parts.unshift(prefix.bytes.subarray(boundary + 1));
        if (boundary >= 0) break;
        before = start;
      }
      return {
        content: Buffer.concat(parts).toString("utf8"),
        nextOffset: result.nextOffset ?? offset + result.bytes.length,
      };
    },

    async remove(handle, signal) {
      if (handle.store === "s3") {
        if (!s3Reader?.deleteObject) throw new Error("Cold run log removal is unavailable");
        await s3Reader.deleteObject({ objectKey: handle.logRef, signal });
        return;
      }
      if (handle.store !== "local_file") throw new Error("Invalid local run log backend");
      signal?.throwIfAborted();
      await retireInflightMirror(handle.logRef);
      await fs.rm(resolveWithin(basePath, handle.logRef), { force: true });
      await fs.rm(resolveWithin(basePath, `${handle.logRef}.gz`), { force: true });
      await fs.rm(runLogArchiveStagingPath(resolveWithin(basePath, handle.logRef)), { force: true });
      if (s3) await s3.provider.deleteObject({ objectKey: s3Key(handle.logRef), signal, allVersions: true });
      // The archiver may have uploaded a copy and then refused to switch the run to it.
      await s3Reader?.deleteObject?.({ objectKey: runLogArchiveKey(handle.logRef), signal });
    },

    async flushInflightMirrors() {
      if (!s3 || inflightMirrorMs <= 0) return;
      const flushEntry = async (logRef: string, entry: InflightMirrorEntry) => {
        for (;;) {
          if (entry.timer) {
            clearTimeout(entry.timer);
            entry.timer = null;
          }
          if (entry.upload) {
            await entry.upload;
            continue;
          }
          if (!entry.dirty) return;
          const uploaded = await mirrorInflightNow(logRef, entry);
          if (!uploaded) {
            if (entry.timer) {
              clearTimeout(entry.timer);
              entry.timer = null;
            }
            return;
          }
        }
      };
      await Promise.all([...inflightMirrors].map(([logRef, entry]) => flushEntry(logRef, entry)));
    },
  };
}

/** Backward-compatible constructor name for fork callers and existing fixtures. */
export function createLocalFileRunLogStore(
  basePath: string,
  options?: CreateRunLogStoreOptions,
): RunLogStore {
  return createDurableRunLogStore({ basePath, ...options });
}

// Build the run-log S3 mirror from dedicated RUN_LOG_S3_* env. Deliberately
// separate from PAPERCLIP_STORAGE_PROVIDER so enabling durable run logs does
// NOT redirect the product's workspace/file storage (smaller blast radius).
// Unset RUN_LOG_S3_BUCKET -> no mirror -> local-only (safe degrade). Creds come
// from the standard AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY chain.
export function resolveRunLogS3(): DurableRunLogStoreOptions["s3"] {
  const bucket = process.env.RUN_LOG_S3_BUCKET?.trim();
  if (!bucket) return undefined;
  const provider = createS3StorageProvider({
    bucket,
    region: process.env.RUN_LOG_S3_REGION?.trim() || "us-east-1",
    endpoint: process.env.RUN_LOG_S3_ENDPOINT?.trim() || undefined,
    forcePathStyle: process.env.RUN_LOG_S3_FORCE_PATH_STYLE
      ? process.env.RUN_LOG_S3_FORCE_PATH_STYLE === "true"
      : true,
  });
  const inflightSeconds = Number.parseFloat(process.env.RUN_LOG_S3_INFLIGHT_MIRROR_SECONDS ?? "");
  return {
    provider,
    keyPrefix: process.env.RUN_LOG_S3_PREFIX?.trim() || "run-logs",
    inflightMirrorMs:
      Number.isFinite(inflightSeconds) && inflightSeconds > 0 ? Math.round(inflightSeconds * 1000) : undefined,
  };
}

/** The cold-archive key of the run whose local log is `logRef`, raw or compressed. */
function runLogArchiveKey(logRef: string): string {
  return `${logRef.replace(/\.ndjson(?:\.gz)?$/, "").replace("/", `/${RUN_LOG_OBJECT_NAMESPACE}/`)}.ndjson.gz`;
}

export function runLogBaseRef(handle: RunLogHandle): string {
  const ref = handle.store === "s3" ? handle.logRef.replace(/^([^/]+)\/run-logs\//, "$1/") : handle.logRef;
  const base = ["local_file", "missing", "s3"].includes(handle.store) ? ref.replace(/\.ndjson(?:\.gz)?$/, "") : ref.replace(/\.archive$/, "");
  if (!/^[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+$/.test(base) || base.split("/").some(part => part === "." || part === "..")) throw new Error("Invalid run log reference");
  if (handle.store === "s3" && handle.logRef !== runLogArchiveKey(base)) throw new Error("Invalid cold run log reference");
  return base;
}

export function composeRunLogStore(local: RunLogStore, external: RunLogStore | null): RunLogStore {
  const writer = external ?? local;
  function writable(handle: RunLogHandle) {
    if (handle.store === "s3_archive" || handle.store === "s3" || handle.store === "missing") throw new Error("Historical run log archives are read-only");
    if (handle.store === "local_file") return local;
    if (!external) throw new Error("Object run log storage is not configured");
    return external;
  }
  return {
    begin: input => {
      if (input.previousStore === "s3_archive" || input.previousStore === "s3" || input.previousStore === "missing") throw new Error("Historical run log archives are read-only");
      if (input.previousStore === "local_file") return local.begin(input);
      if (input.previousStore === "s3_segments") {
        if (!external) throw new Error("Object run log storage is not configured");
        return external.begin(input);
      }
      return writer.begin(input);
    },
    append: (handle, event) => writable(handle).append(handle, event),
    enqueue: (handle, event) => {
      const store = writable(handle);
      return store.enqueue?.(handle, event) ?? Promise.resolve({ committed: store.append(handle, event) });
    },
    flush: async handle => { await writable(handle).flush?.(handle); },
    recordVerifiedSourcePrefix: async (handle, cursor) => { await writable(handle).recordVerifiedSourcePrefix?.(handle, cursor); },
    finalize: (handle, options) => writable(handle).finalize(handle, options),
    read: (handle, opts) => {
      if (handle.store === "s3_segments" || handle.store === "s3_archive") {
        if (!external) throw new Error("Object run log storage is not configured");
        return external.read(handle, opts);
      }
      return local.read(handle, opts);
    },
    remove: async (handle, signal) => {
      if (!local.remove) throw new Error("Run log removal is unavailable");
      const base = runLogBaseRef(handle);
      if (handle.store === "s3") await local.remove(handle, signal);
      if (external?.remove) {
        await external.remove({ store: "s3_segments", logRef: base }, signal);
        await external.remove({ store: "s3_archive", logRef: `${base}.archive` }, signal);
      } else if (handle.store === "s3_segments" || handle.store === "s3_archive") {
        throw new Error("Object run log storage is not configured");
      }
      await local.remove({ store: "local_file", logRef: `${base}.ndjson` }, signal);
    },
    flushInflightMirrors: async () => { await Promise.all([local.flushInflightMirrors?.(), external?.flushInflightMirrors?.()]); },
  };
}

/** Delete a cold run-log object, also one whose metadata was never saved. */
export async function removeRunLogArchiveObject(input: { objectKey: string; signal?: AbortSignal }): Promise<void> {
  const store = getRunLogArchiveObjectStore();
  const metadata = await store?.find(input.objectKey);
  if (store && metadata) await store.delete(metadata, { signal: input.signal, allVersions: true });
  else await getRunLogArchiveStorageProvider().deleteObject({ ...input, allVersions: true });
}

let cachedStore: RunLogStore | null = null;

export function getRunLogStore() {
  if (cachedStore) return cachedStore;
  const basePath = resolveRunLogBasePath();
  // s3Reader defers provider resolution to read time, so a local_disk-only
  // instance never eagerly builds an S3 client, and archived (s3-tier) runs are
  // still transparently readable when object storage is configured.
  const local = createDurableRunLogStore({
    basePath,
    s3: resolveRunLogS3(),
    s3Reader: {
      deleteObject: removeRunLogArchiveObject,
      async getObject(input) {
        const objectStore = getRunLogArchiveObjectStore();
        const metadata = await objectStore?.find(input.objectKey);
        if (objectStore?.shared) {
          if (!metadata) throw notFound("Run log not found");
          const stream = await objectStore.get(metadata, input.signal);
          return { stream: attachAbortSignal(stream, input.signal) };
        }
        return getRunLogArchiveStorageProvider().getObject({ objectKey: input.objectKey, signal: input.signal });
      },
    },
  });
  const s3 = resolveRunEvidenceStorage();
  const external = s3 ? createObjectRunLogStore({
    provider: s3.provider, keyPrefix: s3.keyPrefix || "run-logs",
    assertWriterAuthority: async input => {
      if (!input.assertWriterAuthority) throw new Error("Object run logs require admitted writer authority");
      await input.assertWriterAuthority();
    },
  }) : null;
  cachedStore = composeRunLogStore(local, external);
  return cachedStore;
}

export async function flushInFlightRunLogMirrors(): Promise<void> {
  await cachedStore?.flushInflightMirrors?.();
}


export async function openLegacyRunLogForMigration(logRef: string, options: { requireCanonicalLocalFile?: boolean } = {}) {
  const basePath = process.env.RUN_LOG_BASE_PATH ?? path.resolve(resolvePaperclipInstanceRoot(), "data", "run-logs");
  const base = options.requireCanonicalLocalFile ? await fs.realpath(basePath) : basePath;
  const requested = resolveWithin(base, logRef);
  let file = requested;
  if (logRef.endsWith(".ndjson") || logRef.endsWith(".ndjson.gz")) {
    try { await fs.lstat(requested); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      file = logRef.endsWith(".gz") ? requested.slice(0, -3) : `${requested}.gz`;
    }
  }
  const compressed = file.endsWith(".gz");
  const sourceStream = (source: Readable) => compressed ? connectStreams(source, createGunzip(), () => {}) : source;
  async function assertSameSource() {
    if (requested !== file && await fs.lstat(requested).then(() => true, error => {
      if (error.code === "ENOENT") return false;
      throw error;
    })) throw new Error("legacy_log_source_changed");
  }
  if (options.requireCanonicalLocalFile) {
    if (await fs.realpath(file) !== file) throw new Error("native_log_archive_source_alias");
    const descriptor = await fs.open(file, constants.O_RDONLY | constants.O_NOFOLLOW);
    try {
      const stat = await descriptor.stat();
      if (!stat.isFile() || stat.nlink !== 1) throw new Error("native_log_archive_source_not_private");
      return {
        stream: sourceStream(descriptor.createReadStream({ highWaterMark: 4 * 1024 * 1024 })), bytes: compressed ? undefined : stat.size, source: "local" as const,
        async assertUnchanged() {
          await assertSameSource();
          const current = await fs.lstat(file);
          if (await fs.realpath(file) !== file || !current.isFile() || current.nlink !== 1
            || current.dev !== stat.dev || current.ino !== stat.ino || current.size !== stat.size
            || current.mtimeMs !== stat.mtimeMs || current.ctimeMs !== stat.ctimeMs)
            throw new Error("legacy_log_source_changed");
        },
      };
    } catch (error) { await descriptor.close(); throw error; }
  }
  try {
    const stat = await fs.stat(file);
    if (!stat.isFile()) throw new Error("Legacy run log is not a regular file");
    return {
      stream: sourceStream(createReadStream(file)), bytes: compressed ? undefined : stat.size, source: "local" as const,
      async assertUnchanged() {
        await assertSameSource();
        const current = await fs.stat(file);
        if (current.dev !== stat.dev || current.ino !== stat.ino || current.size !== stat.size ||
          current.mtimeMs !== stat.mtimeMs || current.ctimeMs !== stat.ctimeMs) {
          throw new Error("legacy_log_source_changed");
        }
      },
    };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  const config = resolveRunLogS3();
  if (!config) throw notFound("Legacy run log not found");
  const key = `${config.keyPrefix?.replace(/\/+$/, "") || "run-logs"}/${logRef.replace(/\.ndjson\.gz$/, ".ndjson")}`;
  const object = await config.provider.getObject({ objectKey: key, signal: AbortSignal.timeout(30_000) });
  return { stream: object.stream, bytes: object.contentLength, source: "mirror" as const };
}
