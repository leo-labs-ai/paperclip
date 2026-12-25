import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectVersionsCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { buffer } from "node:stream/consumers";
import { beforeEach, describe, expect, it, vi } from "vitest";

const send = vi.hoisted(() => vi.fn());

vi.mock("@aws-sdk/client-s3", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@aws-sdk/client-s3")>();
  return {
    ...actual,
    S3Client: class extends actual.S3Client {
      send = send;
    },
  };
});

import { createObjectStore, type DurableObjectMetadata, type DurableObjectMetadataStore } from "./object-store.js";
import { createS3StorageProvider } from "./s3-provider.js";

const R2_ENDPOINT = "https://account-1.r2.cloudflarestorage.com";

function provider(endpoint = "https://objects.example.test") {
  return createS3StorageProvider({
    bucket: "paperclip",
    region: "test-1",
    endpoint,
    prefix: "prod",
    forcePathStyle: true,
  });
}

/** Returns a version id with every answer, but answers 501 to any request that names or lists versions. */
function fakeR2() {
  const objects = new Map<string, Buffer>();
  send.mockImplementation(async (
    command: PutObjectCommand | HeadObjectCommand | GetObjectCommand | DeleteObjectCommand | ListObjectVersionsCommand,
  ) => {
    if (command instanceof ListObjectVersionsCommand || ("VersionId" in command.input && command.input.VersionId)) {
      throw Object.assign(new Error("UnknownError"), { name: "Unknown", $metadata: { httpStatusCode: 501 } });
    }
    const key = command.input.Key!;
    if (command instanceof PutObjectCommand) {
      if (command.input.IfNoneMatch === "*" && objects.has(key)) {
        throw Object.assign(new Error("precondition failed"), {
          name: "PreconditionFailed",
          $metadata: { httpStatusCode: 412 },
        });
      }
      objects.set(key, await buffer(command.input.Body as Readable));
      return { ETag: '"etag-1"', VersionId: "r2-version-1" };
    }
    if (command instanceof DeleteObjectCommand) {
      objects.delete(key);
      return {};
    }
    const body = objects.get(key);
    if (!body) throw Object.assign(new Error("not found"), { name: "NotFound", $metadata: { httpStatusCode: 404 } });
    return {
      ETag: '"etag-1"',
      ContentLength: body.length,
      VersionId: "r2-version-1",
      ...(command instanceof GetObjectCommand ? { Body: Readable.from([body]) } : {}),
    };
  });
  return objects;
}

function metadataStore() {
  const rows: DurableObjectMetadata[] = [];
  const metadata: DurableObjectMetadataStore = {
    async commit(input) {
      const row = { ...input, id: `object-${rows.length + 1}`, status: "committed" as const, corruptionReason: null };
      rows.push(row);
      return row;
    },
    async find(backendId, objectKey) {
      return rows.find((row) => row.backendId === backendId && row.objectKey === objectKey) ?? null;
    },
    async markCorrupt() {},
    async markDeleted() {},
  };
  return { metadata, rows };
}

describe("S3 storage provider", () => {
  beforeEach(() => {
    send.mockReset();
  });

  it("maps conditional checksum uploads and returns backend identity metadata", async () => {
    send.mockResolvedValue({
      ETag: '"etag-1"',
      VersionId: "version-1",
      ChecksumSHA256: "checksum",
    });
    const storage = provider();

    const result = await storage.putObject({
      objectKey: "company-1/assets/object-1",
      body: Buffer.from("bytes"),
      contentType: "application/octet-stream",
      contentLength: 5,
      checksumSha256: "checksum",
      ifNoneMatch: true,
    });

    expect(storage.backendId).toBe("s3:https://objects.example.test:paperclip:prod");
    expect(send.mock.calls[0]?.[0]).toBeInstanceOf(PutObjectCommand);
    expect(send.mock.calls[0]?.[0].input).toMatchObject({
      Bucket: "paperclip",
      Key: "prod/company-1/assets/object-1",
      ChecksumSHA256: "checksum",
      IfNoneMatch: "*",
    });
    expect(result).toEqual({
      etag: '"etag-1"',
      version: "version-1",
      checksumSha256: "checksum",
    });
  });

  it("maps conditional conflicts to an HTTP conflict", async () => {
    send.mockRejectedValue(Object.assign(new Error("precondition failed"), {
      name: "PreconditionFailed",
      $metadata: { httpStatusCode: 412 },
    }));

    await expect(provider().putObject({
      objectKey: "company-1/assets/object-1",
      body: Buffer.from("bytes"),
      contentType: "application/octet-stream",
      contentLength: 5,
      ifNoneMatch: true,
    })).rejects.toMatchObject({ status: 409 });
  });

  it("pins reads, heads, and deletes to the requested version", async () => {
    send
      .mockResolvedValueOnce({ Body: { arrayBuffer: async () => Buffer.from("bytes") }, VersionId: "version-1" })
      .mockResolvedValueOnce({ ContentLength: 5, VersionId: "version-1" })
      .mockResolvedValueOnce({});
    const storage = provider();

    await storage.getObject({ objectKey: "company-1/assets/object-1", version: "version-1" });
    await storage.headObject({ objectKey: "company-1/assets/object-1", version: "version-1" });
    await storage.deleteObject({ objectKey: "company-1/assets/object-1", version: "version-1" });

    expect(send.mock.calls[0]?.[0]).toBeInstanceOf(GetObjectCommand);
    expect(send.mock.calls[0]?.[0].input).toMatchObject({ VersionId: "version-1" });
    expect(send.mock.calls[1]?.[0]).toBeInstanceOf(HeadObjectCommand);
    expect(send.mock.calls[1]?.[0].input).toMatchObject({ VersionId: "version-1", ChecksumMode: "ENABLED" });
    expect(send.mock.calls[2]?.[0]).toBeInstanceOf(DeleteObjectCommand);
    expect(send.mock.calls[2]?.[0].input).toMatchObject({ VersionId: "version-1" });
  });

  it("stores, reads and deletes a durable object on R2 without naming a version", async () => {
    const objects = fakeR2();
    const { metadata, rows } = metadataStore();
    const store = createObjectStore({ provider: provider(R2_ENDPOINT), metadata });
    const body = Buffer.from("run log bytes");

    const committed = await store.put({
      companyId: "company-1",
      kind: "run_log",
      objectKey: "company-1/run-logs/run-1.ndjson.gz",
      contentType: "application/gzip",
      body: Readable.from([body]),
      contentLength: body.length,
      sha256: createHash("sha256").update(body).digest("hex"),
    });

    expect(committed).toMatchObject({ status: "committed", version: null, etag: '"etag-1"' });
    expect(rows).toHaveLength(1);
    expect(await buffer(await store.get(committed))).toEqual(body);
    await store.delete(committed);
    expect(objects.size).toBe(0);
  });

  it("reads, heads and deletes on R2 without a version, even when the caller holds one", async () => {
    const objects = fakeR2();
    const body = Buffer.from("run log bytes");
    objects.set("prod/company-1/run-logs/run-1.ndjson.gz", body);
    const storage = provider(R2_ENDPOINT);
    const input = { objectKey: "company-1/run-logs/run-1.ndjson.gz", version: "version-from-another-store" };

    const read = await storage.getObject(input);
    expect(await buffer(read.stream)).toEqual(body);
    expect(read.version).toBeUndefined();
    const head = await storage.headObject(input);
    expect(head).toMatchObject({ exists: true, contentLength: body.length });
    expect(head.version).toBeUndefined();
    await storage.deleteObject(input);
    expect(objects.size).toBe(0);
  });

  it("deletes all versions on R2 with one plain delete of the exact key", async () => {
    const objects = fakeR2();
    objects.set("prod/company-1/run-logs/run-1.ndjson.gz", Buffer.from("a"));
    objects.set("prod/company-1/run-logs/run-1.ndjson.gz.other", Buffer.from("b"));

    await provider(R2_ENDPOINT).deleteObject({ objectKey: "company-1/run-logs/run-1.ndjson.gz", allVersions: true });

    expect([...objects.keys()]).toEqual(["prod/company-1/run-logs/run-1.ndjson.gz.other"]);
    expect(send).toHaveBeenCalledTimes(1);
  });

  it.each([
    ["https://account-1.r2.cloudflarestorage.com", undefined],
    ["https://account-1.r2.cloudflarestorage.com.", undefined],
    ["https://account-1.eu.r2.cloudflarestorage.com", undefined],
    ["https://s3.us-east-1.amazonaws.com", "version-1"],
    ["https://r2.cloudflarestorage.com.example.test", "version-1"],
  ])("reports the upload version for %s as %s", async (endpoint, version) => {
    send.mockResolvedValue({ ETag: '"etag-1"', VersionId: "version-1" });

    const result = await provider(endpoint).putObject({
      objectKey: "company-1/assets/object-1",
      body: Buffer.from("bytes"),
      contentType: "application/octet-stream",
      contentLength: 5,
    });

    expect(result).toMatchObject({ etag: '"etag-1"' });
    expect(result?.version).toBe(version);
  });
});
