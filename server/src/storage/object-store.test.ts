import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { buffer } from "node:stream/consumers";
import { describe, expect, it, vi } from "vitest";
import { STORAGE_FAILURE_CLEANUP_MS } from "./failure-cleanup.js";
import { createObjectStore, type DurableObjectMetadataStore } from "./object-store.js";
import { createStorageService } from "./service.js";
import type { StorageProvider } from "./types.js";

function sha256(input: Buffer): string {
  return createHash("sha256").update(input).digest("hex");
}

async function readerDrain(result: ReturnType<ReturnType<typeof createStorageService>["getObject"]>): Promise<void> {
  const object = await result;
  await buffer(object.stream);
}

/** A driver failure as Drizzle throws it: the code is only on the cause. */
function failedInsert(code: string, message: string): Error {
  return new Error(`Failed query: ${message}`, { cause: Object.assign(new Error(message), { code }) });
}

function fixture(overrides: Partial<StorageProvider> = {}) {
  const objects = new Map<string, Buffer>();
  const provider: StorageProvider = {
    id: "s3",
    backendId: "s3:test:paperclip:",
    shared: true,
    async putObject(input) {
      if (input.ifNoneMatch && objects.has(input.objectKey)) {
        throw Object.assign(new Error("exists"), { status: 409 });
      }
      const body = input.body instanceof Readable ? await buffer(input.body) : input.body;
      objects.set(input.objectKey, body);
      return { etag: "etag-1", version: "v1", checksumSha256: input.checksumSha256 };
    },
    async getObject(input) {
      const body = objects.get(input.objectKey);
      if (!body) throw new Error("missing");
      return { stream: Readable.from(body), contentLength: body.length, version: "v1" };
    },
    async headObject(input) {
      const body = objects.get(input.objectKey);
      return body
        ? { exists: true, contentLength: body.length, etag: "etag-1", version: "v1" }
        : { exists: false };
    },
    async deleteObject(input) {
      objects.delete(input.objectKey);
    },
    ...overrides,
  };

  const rows: Array<Awaited<ReturnType<DurableObjectMetadataStore["commit"]>>> = [];
  const metadata: DurableObjectMetadataStore = {
    async commit(input) {
      const row = {
        ...input,
        id: `object-${rows.length + 1}`,
        status: "committed" as const,
        corruptionReason: null,
      };
      rows.push(row);
      return row;
    },
    async find(backendId, objectKey) {
      return rows.find((row) => row.backendId === backendId && row.objectKey === objectKey) ?? null;
    },
    markCorrupt: vi.fn(async (id, reason) => {
      const row = rows.find((candidate) => candidate.id === id);
      if (row) {
        row.status = "corrupt";
        row.corruptionReason = reason;
      }
    }),
    markDeleted: vi.fn(async (id) => {
      const row = rows.find((candidate) => candidate.id === id);
      if (row) {
        row.status = "deleted";
        row.corruptionReason = null;
      }
    }),
  };
  return { store: createObjectStore({ provider, metadata }), provider, metadata, objects, rows };
}

describe("durable object store", () => {
  it("uploads, verifies, then commits integrity metadata", async () => {
    const { store, rows } = fixture();
    const body = Buffer.from("shared bytes");
    const committed = await store.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body: Readable.from(body),
      contentLength: body.length,
      sha256: sha256(body),
    });

    expect(committed.status).toBe("committed");
    expect(committed.byteSize).toBe(body.length);
    expect(committed.sha256).toBe(sha256(body));
    expect(committed.version).toBe("v1");
    expect(committed.backendId).toBe("s3:test:paperclip:");
    expect(rows).toHaveLength(1);
  });

  it("does not publish metadata and removes bytes when verification fails", async () => {
    const deleteObject = vi.fn(async () => {});
    const { store, rows } = fixture({
      async headObject() {
        return { exists: true, contentLength: 999, version: "v1" };
      },
      deleteObject,
    });
    const body = Buffer.from("shared bytes");

    await expect(store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/asset-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("length mismatch");
    expect(rows).toHaveLength(0);
    expect(deleteObject).toHaveBeenCalledWith({
      objectKey: "company-1/assets/asset-1",
      version: "v1",
      signal: expect.any(AbortSignal),
    });
  });

  it("rejects a checksum mismatch before publishing metadata", async () => {
    const { store, rows } = fixture({
      async headObject() {
        return {
          exists: true,
          contentLength: Buffer.byteLength("shared bytes"),
          checksumSha256: Buffer.alloc(32, 1).toString("base64"),
          version: "v1",
        };
      },
    });
    const body = Buffer.from("shared bytes");

    await expect(store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/asset-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("checksum mismatch");
    expect(rows).toHaveLength(0);
  });

  it("lets an independent service instance read committed bytes", async () => {
    const first = fixture();
    const writer = createStorageService(first.provider, first.store);
    const stored = await writer.putFile({
      companyId: "company-1",
      durableKind: "asset",
      namespace: "assets",
      originalFilename: "artifact.bin",
      contentType: "application/octet-stream",
      body: Buffer.from("shared bytes"),
    });
    const secondStore = createObjectStore({ provider: first.provider, metadata: first.metadata });
    const reader = createStorageService(first.provider, secondStore);

    expect(stored.durableObject).toBeDefined();
    const object = await reader.getObject("company-1", stored.objectKey);
    expect(await buffer(object.stream)).toEqual(Buffer.from("shared bytes"));
  });

  it("pins range reads to the committed backend version", async () => {
    const first = fixture();
    const getObject = vi.fn(first.provider.getObject);
    const provider = { ...first.provider, getObject };
    const store = createObjectStore({ provider, metadata: first.metadata });
    const writer = createStorageService(provider, store);
    const stored = await writer.putFile({
      companyId: "company-1",
      durableKind: "asset",
      namespace: "assets",
      originalFilename: "artifact.bin",
      contentType: "application/octet-stream",
      body: Buffer.from("shared bytes"),
    });

    await readerDrain(writer.getObject("company-1", stored.objectKey, { range: { start: 0, end: 5 } }));
    expect(getObject).toHaveBeenCalledWith({
      objectKey: stored.objectKey,
      version: "v1",
      range: { start: 0, end: 5 },
    });
  });

  it("returns matching committed metadata when a conditional retry finds the object", async () => {
    const { store } = fixture();
    const body = Buffer.from("shared bytes");
    const input = {
      companyId: "company-1",
      kind: "run_log" as const,
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    };
    const committed = await store.put(input);

    await expect(store.put(input)).resolves.toEqual(committed);
  });

  it("adopts an orphan backend object on 409 when metadata was never committed", async () => {
    const body = Buffer.from("shared bytes");
    const checksumSha256 = Buffer.from(sha256(body), "hex").toString("base64");
    const { store, rows, objects } = fixture({
      async putObject() {
        throw Object.assign(new Error("exists"), { status: 409 });
      },
      async headObject() {
        return {
          exists: true,
          contentLength: body.length,
          checksumSha256,
          etag: "etag-orphan",
          version: "v-orphan",
        };
      },
    });
    objects.set("company-1/run-logs/run-orphan.ndjson.gz", body);

    const committed = await store.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-orphan.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    });

    expect(committed.status).toBe("committed");
    expect(committed.version).toBe("v-orphan");
    expect(committed.etag).toBe("etag-orphan");
    expect(committed.sha256).toBe(sha256(body));
    expect(rows).toHaveLength(1);
  });

  it("still rejects a 409 orphan when HEAD length does not match the put", async () => {
    const body = Buffer.from("shared bytes");
    const { store, rows } = fixture({
      async putObject() {
        throw Object.assign(new Error("exists"), { status: 409 });
      },
      async headObject() {
        return { exists: true, contentLength: 999, version: "v1" };
      },
    });

    await expect(store.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-orphan.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toMatchObject({ status: 409 });
    expect(rows).toHaveLength(0);
  });

  it("does not treat a non-conflict upload error as an idempotent retry", async () => {
    const { store } = fixture({
      async putObject() {
        throw new Error("network unavailable");
      },
    });
    const body = Buffer.from("shared bytes");

    await expect(store.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("network unavailable");
  });

  it("rejects a conditional retry when the committed backend bytes no longer verify", async () => {
    const first = fixture();
    const body = Buffer.from("shared bytes");
    const input = {
      companyId: "company-1",
      kind: "run_log" as const,
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    };
    await first.store.put(input);
    const corruptRetry = createObjectStore({
      provider: {
        ...first.provider,
        async headObject() {
          return { exists: true, contentLength: 999, version: "v1" };
        },
      },
      metadata: first.metadata,
    });

    await expect(corruptRetry.put(input)).rejects.toThrow("retry verification failed");
  });

  it("keeps an uploaded object when metadata commit fails, so the next put adopts it", async () => {
    const deleteObject = vi.fn(async () => {});
    const { provider, objects } = fixture({ deleteObject });
    const body = Buffer.from("shared bytes");
    const warn = vi.fn();
    const failing = createObjectStore({
      provider,
      log: { warn },
      metadata: {
        commit: async () => { throw new Error("database unavailable"); },
        find: async () => null,
        markCorrupt: async () => {},
        markDeleted: async () => {},
      },
    });

    await expect(failing.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
      keepUnverifiedUpload: true,
    })).rejects.toThrow("database unavailable");
    expect(deleteObject).not.toHaveBeenCalled();
    expect(objects.get("company-1/run-logs/run-1.ndjson.gz")).toEqual(body);
    expect(warn).toHaveBeenCalledOnce();
    expect(warn).toHaveBeenCalledWith(
      expect.objectContaining({ objectKey: "company-1/run-logs/run-1.ndjson.gz", bytes: body.length }),
      expect.stringContaining("not committed; kept"),
    );
  });

  it("keeps an opted-in upload when the check after it cannot run", async () => {
    const deleteObject = vi.fn(async () => {});
    const { provider, metadata, objects, rows } = fixture({
      async headObject() { throw new Error("check timed out"); },
      deleteObject,
    });
    const warn = vi.fn();
    const body = Buffer.from("shared bytes");

    await expect(createObjectStore({ provider, metadata, log: { warn } }).put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
      keepUnverifiedUpload: true,
    })).rejects.toThrow("check timed out");
    expect(deleteObject).not.toHaveBeenCalled();
    expect(objects.get("company-1/run-logs/run-1.ndjson.gz")).toEqual(body);
    expect(rows).toHaveLength(0);
    expect(warn).toHaveBeenCalledWith(expect.anything(), expect.stringContaining("not committed; kept"));
  });

  it.each([
    { step: "check", kind: "asset" as const, companyId: "company-1", objectKey: "company-1/assets/random-1" },
    { step: "commit", kind: "database_backup" as const, companyId: null, objectKey: "system/database-backups/random-1.sql.gz" },
  ])("removes a $kind upload by default when its $step fails", async ({ step, kind, companyId, objectKey }) => {
    const { provider, metadata, objects } = fixture();
    const fail = async () => { throw failedInsert("23514", `${step} unavailable`); };
    const warn = vi.fn();
    const store = createObjectStore({
      provider: step === "check" ? { ...provider, headObject: fail } : provider,
      metadata: step === "commit" ? { ...metadata, commit: fail } : metadata,
      log: { warn },
    });
    const body = Buffer.from("shared bytes");

    await expect(store.put({
      companyId,
      kind,
      objectKey,
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow(`${step} unavailable`);
    expect(objects.has(objectKey)).toBe(false);
    expect(warn).not.toHaveBeenCalled();
  });

  it.each(["CONNECTION_CLOSED", "ECONNRESET", "08006", "57P01", "23505"])(
    "keeps a backup object when its row was stored but the commit rejects with %s",
    async (code) => {
      const deleteObject = vi.fn(async () => {});
      const { provider, metadata, rows } = fixture({ deleteObject });
      const failure = failedInsert(code, "commit answer lost");
      const warn = vi.fn();
      const store = createObjectStore({
        provider,
        metadata: { ...metadata, commit: async (row) => { await metadata.commit(row); throw failure; } },
        log: { warn },
      });
      const body = Buffer.from("manifest");
      const objectKey = "system/database-backups/random-1.sql.gz.manifest.json";

      await expect(store.put({
        companyId: null,
        kind: "database_backup",
        objectKey,
        contentType: "application/json",
        body,
        contentLength: body.length,
        sha256: sha256(body),
      })).rejects.toBe(failure);
      expect(deleteObject).not.toHaveBeenCalled();
      expect(rows).toHaveLength(1);
      const stored = await store.find(objectKey);
      expect(await buffer(await store.get(stored!))).toEqual(body);
      expect(warn).toHaveBeenCalledOnce();
      expect(warn).toHaveBeenCalledWith(
        expect.objectContaining({ err: failure, objectKey }),
        expect.stringContaining("may have been stored"),
      );
    },
  );

  it("does not delete an object that the check says is absent", async () => {
    const deleteObject = vi.fn(async () => {});
    const { provider, metadata, rows } = fixture({
      async headObject() { return { exists: false }; },
      deleteObject,
    });
    const body = Buffer.from("expected");

    await expect(createObjectStore({ provider, metadata }).put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/random-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("Durable object verification failed");
    expect(deleteObject).not.toHaveBeenCalled();
    expect(rows).toHaveLength(0);
  });

  it("says an upload may be left behind when its removal fails too", async () => {
    const { provider, metadata } = fixture({
      async deleteObject() { throw new Error("storage unavailable"); },
    });
    const warn = vi.fn();
    const store = createObjectStore({
      provider,
      metadata: { ...metadata, commit: async () => { throw failedInsert("23514", "row rejected"); } },
      log: { warn },
    });
    const body = Buffer.from("shared bytes");

    await expect(store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/random-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("row rejected");
    expect(warn).toHaveBeenCalledOnce();
    expect(warn).toHaveBeenCalledWith(
      expect.objectContaining({ objectKey: "company-1/assets/random-1" }),
      expect.stringContaining("could not be removed"),
    );
  });

  it.each([
    { step: "check", message: "check unavailable" },
    { step: "mismatch", message: "length mismatch" },
    { step: "commit", message: "commit unavailable" },
  ])("reports the $step failure when the removal never settles", async ({ step, message }) => {
    vi.useFakeTimers();
    try {
      const deleteObject = vi.fn<StorageProvider["deleteObject"]>(() => new Promise(() => {}));
      const { provider, metadata } = fixture({ deleteObject });
      const fail = async () => { throw failedInsert("23514", `${step} unavailable`); };
      if (step === "check") provider.headObject = fail;
      if (step === "mismatch") provider.headObject = async () => ({ exists: true, contentLength: 999, version: "v1" });
      if (step === "commit") metadata.commit = fail;
      const warn = vi.fn();
      const body = Buffer.from("shared bytes");
      let outcome: unknown = "pending";
      void createObjectStore({ provider, metadata, log: { warn } }).put({
        companyId: null,
        kind: "database_backup",
        objectKey: "system/database-backups/random-1.sql.gz",
        contentType: "application/gzip",
        body,
        contentLength: body.length,
        sha256: sha256(body),
      }).catch((err: unknown) => { outcome = err; });

      await vi.advanceTimersByTimeAsync(STORAGE_FAILURE_CLEANUP_MS - 1);
      expect(deleteObject).toHaveBeenCalledOnce();
      expect(outcome).toBe("pending");
      await vi.advanceTimersByTimeAsync(1);

      expect(outcome).toMatchObject({ message: expect.stringContaining(message) });
      expect(deleteObject.mock.calls[0]?.[0].signal?.aborted).toBe(true);
      expect(warn).toHaveBeenCalledOnce();
      expect(warn).toHaveBeenCalledWith(
        expect.objectContaining({ err: expect.objectContaining({ message: expect.stringContaining("timed out") }) }),
        expect.stringContaining("could not be removed"),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not remove an object that another writer adopted during the upload check", async () => {
    const body = Buffer.from("shared bytes");
    const input = {
      companyId: "company-1",
      kind: "run_log" as const,
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body,
      contentLength: body.length,
      sha256: sha256(body),
      keepUnverifiedUpload: true,
    };
    const first = fixture();
    const commit = vi.fn(first.metadata.commit)
      .mockRejectedValueOnce(new Error("duplicate key value violates unique constraint"));
    const other = createObjectStore({ provider: first.provider, metadata: first.metadata });
    const slow = createObjectStore({
      provider: {
        ...first.provider,
        async headObject(request) {
          await other.put(input);
          return first.provider.headObject(request);
        },
      },
      metadata: { ...first.metadata, commit },
    });

    await expect(slow.put(input)).rejects.toThrow("unique constraint");
    expect(first.rows).toHaveLength(1);
    expect(first.objects.get(input.objectKey)).toEqual(body);
  });

  it("deletes the committed version before tombstoning its metadata", async () => {
    const first = fixture();
    const deleteObject = vi.fn(first.provider.deleteObject);
    const provider = { ...first.provider, deleteObject };
    const store = createObjectStore({ provider, metadata: first.metadata });
    const service = createStorageService(provider, store);
    const stored = await service.putFile({
      companyId: "company-1",
      durableKind: "asset",
      namespace: "assets",
      originalFilename: "artifact.bin",
      contentType: "application/octet-stream",
      body: Buffer.from("shared bytes"),
    });

    await service.deleteObject("company-1", stored.objectKey);

    expect(deleteObject).toHaveBeenCalledWith({
      objectKey: stored.objectKey,
      version: "v1",
    });
    expect(stored.durableObject?.status).toBe("deleted");
    await expect(service.getObject("company-1", stored.objectKey)).rejects.toThrow("Durable object is deleted");
  });

  it("does not tombstone metadata when backend deletion fails", async () => {
    const first = fixture();
    const provider = {
      ...first.provider,
      async deleteObject() {
        throw new Error("storage unavailable");
      },
    };
    const store = createObjectStore({ provider, metadata: first.metadata });
    const body = Buffer.from("shared bytes");
    const committed = await store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/asset-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    });

    await expect(store.delete(committed)).rejects.toThrow("storage unavailable");
    expect(committed.status).toBe("committed");
  });

  it("marks an object corrupt when streamed bytes fail integrity verification", async () => {
    const { store, rows, objects, metadata } = fixture();
    const original = Buffer.from("good bytes");
    const committed = await store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/asset-1",
      contentType: "application/octet-stream",
      body: original,
      contentLength: original.length,
      sha256: sha256(original),
    });
    objects.set(committed.objectKey, Buffer.from("bad bytes!"));

    const stream = await store.get(committed);
    await expect(buffer(stream)).rejects.toThrow("integrity check failed");
    expect(metadata.markCorrupt).toHaveBeenCalledWith(committed.id, "read_integrity_mismatch");
    expect(rows[0].status).toBe("corrupt");
  });

  it("rejects replica-local providers and keys outside their tenant scope", async () => {
    const local = fixture({ id: "local_disk", shared: false });
    const body = Buffer.from("bytes");
    await expect(local.store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-1/assets/asset-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("shared storage provider");

    const shared = fixture();
    await expect(shared.store.put({
      companyId: "company-1",
      kind: "asset",
      objectKey: "company-2/assets/asset-1",
      contentType: "application/octet-stream",
      body,
      contentLength: body.length,
      sha256: sha256(body),
    })).rejects.toThrow("company-1/");
  });
});
