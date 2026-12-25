import { createHash } from "node:crypto";
import { pipeline, Readable, Transform } from "node:stream";
import { and, eq } from "drizzle-orm";
import {
  durableObjects,
  type Db,
  type DurableObjectKind,
  type DurableObjectStatus,
} from "@paperclipai/db";
import { isDefiniteInsertRejection } from "../db-errors.js";
import { logger } from "../middleware/logger.js";
import { cleanupStorageFailure, STORAGE_FAILURE_CLEANUP_MS } from "./failure-cleanup.js";
import type { StorageProvider } from "./types.js";

export type { DurableObjectKind, DurableObjectStatus };

export interface DurableObjectMetadata {
  id: string;
  companyId: string | null;
  kind: DurableObjectKind;
  provider: string;
  backendId: string;
  objectKey: string;
  contentType: string;
  byteSize: number;
  sha256: string;
  version: string | null;
  etag: string | null;
  status: DurableObjectStatus;
  corruptionReason: string | null;
  verifiedAt: Date;
}

export interface DurableObjectMetadataStore {
  commit(input: Omit<DurableObjectMetadata, "id" | "status" | "corruptionReason">): Promise<DurableObjectMetadata>;
  find(backendId: string, objectKey: string): Promise<DurableObjectMetadata | null>;
  markCorrupt(id: string, reason: string): Promise<void>;
  markDeleted(id: string): Promise<void>;
}

export interface ObjectStorePutInput {
  companyId: string | null;
  kind: DurableObjectKind;
  objectKey: string;
  contentType: string;
  body: Buffer | Readable;
  signal?: AbortSignal;
  contentLength: number;
  sha256: string;
  /**
   * Keep the uploaded object when its check or its metadata commit fails. Set this
   * only when a later put uses the same key and can adopt the object. By default the
   * upload is removed, because nothing would ever find an object under a random key,
   * unless the commit failed in a way that may still have stored the row.
   */
  keepUnverifiedUpload?: boolean;
}

function assertKeyScope(input: Pick<ObjectStorePutInput, "companyId" | "objectKey">): void {
  const expected = input.companyId ? `${input.companyId}/` : "system/";
  if (!input.objectKey.startsWith(expected)) {
    throw new Error(`Durable object key must start with ${expected}`);
  }
}

function sha256Base64(hex: string): string {
  return Buffer.from(hex, "hex").toString("base64");
}

function createIntegrityStream(
  source: Readable,
  metadata: DurableObjectMetadata,
  markCorrupt: (reason: string) => Promise<void>,
): Readable {
  const hash = createHash("sha256");
  let bytes = 0;
  const verifier = new Transform({
    transform(chunk, _encoding, callback) {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      bytes += buffer.length;
      hash.update(buffer);
      callback(null, buffer);
    },
    flush(callback) {
      const sha256 = hash.digest("hex");
      if (bytes === metadata.byteSize && sha256 === metadata.sha256) {
        callback();
        return;
      }
      void markCorrupt("read_integrity_mismatch")
        .catch(() => undefined)
        .finally(() => callback(new Error("Durable object integrity check failed")));
    },
  });
  pipeline(source, verifier, () => {});
  return verifier;
}

export interface ObjectStore {
  shared: boolean;
  put(input: ObjectStorePutInput): Promise<DurableObjectMetadata>;
  find(objectKey: string): Promise<DurableObjectMetadata | null>;
  get(metadata: DurableObjectMetadata, signal?: AbortSignal): Promise<Readable>;
  delete(metadata: DurableObjectMetadata, options?: { signal?: AbortSignal; allVersions?: boolean }): Promise<void>;
}

export function createObjectStore(deps: {
  provider: StorageProvider;
  metadata: DurableObjectMetadataStore;
  log?: Pick<typeof logger, "warn">;
}): ObjectStore {
  const log = deps.log ?? logger;
  const warnUncommitted = (err: unknown, input: ObjectStorePutInput, message: string) =>
    log.warn(
      {
        err,
        companyId: input.companyId,
        kind: input.kind,
        backendId: deps.provider.backendId,
        objectKey: input.objectKey,
        bytes: input.contentLength,
      },
      message,
    );
  const removeUpload = async (input: ObjectStorePutInput, version: string | undefined) => {
    let removed = false;
    let failure: unknown = new Error(`Storage delete timed out after ${STORAGE_FAILURE_CLEANUP_MS} ms`);
    await cleanupStorageFailure(async (signal) => {
      try {
        await deps.provider.deleteObject({ objectKey: input.objectKey, version, signal });
        removed = true;
      } catch (err) {
        if (!signal.aborted) failure = err;
      }
    });
    if (!removed) {
      warnUncommitted(failure, input,
        "durable object uploaded but not committed, and could not be removed; it may stay in storage without a metadata row");
    }
  };
  const settleUncommitted = async (err: unknown, input: ObjectStorePutInput, version: string | undefined) => {
    if (input.keepUnverifiedUpload) {
      warnUncommitted(err, input, "durable object uploaded but not committed; kept so a later put of the same key can adopt it");
    } else {
      await removeUpload(input, version);
    }
  };

  return {
    shared: deps.provider.shared,

    async put(input: ObjectStorePutInput): Promise<DurableObjectMetadata> {
      assertKeyScope(input);
      if (!deps.provider.shared) {
        throw new Error("Durable objects require a shared storage provider");
      }

      const checksumSha256 = sha256Base64(input.sha256);
      let upload;
      try {
        upload = await deps.provider.putObject({
          objectKey: input.objectKey,
          body: input.body,
          contentType: input.contentType,
          contentLength: input.contentLength,
          checksumSha256,
          ifNoneMatch: true,
          signal: input.signal,
        });
        if (!upload) throw new Error("Durable storage provider did not return an upload receipt");
      } catch (error) {
        const status = typeof error === "object" && error !== null && "status" in error
          ? (error as { status?: unknown }).status
          : undefined;
        if (status !== 409) throw error;

        // Conditional create lost the race, or a prior attempt uploaded bytes
        // then failed before metadata commit. Adopt the backend object only
        // when HEAD length/checksum match this put; otherwise keep failing.
        // Without orphan adoption, run-log archive sweeps hot-loop forever on
        // "Object already exists" after a PG blip mid-commit (prod: 25x/30m).
        const existing = await deps.metadata.find(deps.provider.backendId, input.objectKey);
        const head = await deps.provider.headObject({
          objectKey: input.objectKey,
          version: existing?.version ?? undefined,
          signal: input.signal,
        });
        if (
          !head.exists ||
          head.contentLength !== input.contentLength ||
          (head.checksumSha256 && head.checksumSha256 !== checksumSha256)
        ) {
          if (existing) {
            throw new Error("Durable object retry verification failed");
          }
          throw error;
        }

        if (
          existing?.status === "committed" &&
          existing.companyId === input.companyId &&
          existing.kind === input.kind &&
          existing.contentType === input.contentType &&
          existing.byteSize === input.contentLength &&
          existing.sha256 === input.sha256
        ) {
          return existing;
        }

        if (existing != null) {
          // Row exists but does not match this put (corrupt/deleted/different
          // content). Do not invent a second metadata row under the unique key.
          throw error;
        }

        return await deps.metadata.commit({
          companyId: input.companyId,
          kind: input.kind,
          provider: deps.provider.id,
          backendId: deps.provider.backendId,
          objectKey: input.objectKey,
          contentType: input.contentType,
          byteSize: input.contentLength,
          sha256: input.sha256,
          version: head.version ?? null,
          etag: head.etag ?? null,
          verifiedAt: new Date(),
        });
      }

      // With keepUnverifiedUpload another writer may already have adopted this object,
      // so it is removed only when it is provably wrong.
      const head = await deps.provider.headObject({
        objectKey: input.objectKey,
        version: upload.version,
        signal: input.signal,
      }).catch(async (err: unknown) => {
        await settleUncommitted(err, input, upload.version);
        throw err;
      });
      const mismatch = !head.exists || head.contentLength !== input.contentLength
        ? "length"
        : head.checksumSha256 && head.checksumSha256 !== checksumSha256 ? "checksum" : null;
      if (mismatch) {
        if (head.exists) await removeUpload(input, head.version ?? upload.version);
        throw new Error(`Durable object verification failed: ${mismatch} mismatch`);
      }

      return await deps.metadata.commit({
        companyId: input.companyId,
        kind: input.kind,
        provider: deps.provider.id,
        backendId: deps.provider.backendId,
        objectKey: input.objectKey,
        contentType: input.contentType,
        byteSize: input.contentLength,
        sha256: input.sha256,
        version: head.version ?? upload.version ?? null,
        etag: head.etag ?? upload.etag ?? null,
        verifiedAt: new Date(),
      }).catch(async (err: unknown) => {
        if (input.keepUnverifiedUpload || isDefiniteInsertRejection(err)) {
          await settleUncommitted(err, input, head.version ?? upload.version);
        } else {
          // The row may exist although the call failed. An orphan object is harmless;
          // a row without its object is a lost backup.
          warnUncommitted(err, input, "durable object uploaded, and its metadata row may have been stored; object kept");
        }
        throw err;
      });
    },

    async find(objectKey: string): Promise<DurableObjectMetadata | null> {
      return deps.metadata.find(deps.provider.backendId, objectKey);
    },

    async get(metadata: DurableObjectMetadata, signal?: AbortSignal): Promise<Readable> {
      if (metadata.backendId !== deps.provider.backendId) {
        throw new Error("Durable object belongs to a different storage backend");
      }
      if (metadata.status !== "committed") {
        throw new Error(`Durable object is ${metadata.status}`);
      }
      const result = await deps.provider.getObject({
        objectKey: metadata.objectKey,
        version: metadata.version ?? undefined,
        signal,
      });
      return createIntegrityStream(
        result.stream,
        metadata,
        (reason) => deps.metadata.markCorrupt(metadata.id, reason),
      );
    },

    async delete(metadata: DurableObjectMetadata, options): Promise<void> {
      if (metadata.backendId !== deps.provider.backendId) {
        throw new Error("Durable object belongs to a different storage backend");
      }
      if (metadata.status === "deleted" && !options?.allVersions) return;
      await deps.provider.deleteObject({
        objectKey: metadata.objectKey,
        version: metadata.version ?? undefined,
        ...options,
      });
      await deps.metadata.markDeleted(metadata.id);
    },
  };
}

export function createDrizzleDurableObjectMetadataStore(db: Db): DurableObjectMetadataStore {
  return {
    async commit(input) {
      const [row] = await db.insert(durableObjects).values(input).returning();
      if (!row) throw new Error("Failed to commit durable object metadata");
      return row;
    },

    async find(backendId, objectKey) {
      const [row] = await db
        .select()
        .from(durableObjects)
        .where(and(eq(durableObjects.backendId, backendId), eq(durableObjects.objectKey, objectKey)))
        .limit(1);
      return row ?? null;
    },

    async markCorrupt(id, reason) {
      await db
        .update(durableObjects)
        .set({
          status: "corrupt",
          corruptionReason: reason,
          updatedAt: new Date(),
        })
        .where(eq(durableObjects.id, id));
    },

    async markDeleted(id) {
      await db
        .update(durableObjects)
        .set({
          status: "deleted",
          corruptionReason: null,
          updatedAt: new Date(),
        })
        .where(eq(durableObjects.id, id));
    },
  };
}
