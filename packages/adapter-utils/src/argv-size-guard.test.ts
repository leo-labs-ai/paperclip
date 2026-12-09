import { describe, expect, it } from "vitest";
import {
  MAX_ARGV_STRING_BYTES,
  describeOversizedArgvEntry,
  findOversizedArgvEntry,
  runChildProcess,
} from "./server-utils.js";

describe("argv size guard", () => {
  it("flags an argument at or over the Linux per-string limit", () => {
    const big = "x".repeat(MAX_ARGV_STRING_BYTES);
    expect(findOversizedArgvEntry(["--mode", "json", big], "linux")).toEqual({
      index: 2,
      bytes: MAX_ARGV_STRING_BYTES,
    });
  });

  it("counts bytes, not characters", () => {
    const multibyte = "é".repeat(MAX_ARGV_STRING_BYTES / 2 - 1); // 2 bytes each, just under
    expect(findOversizedArgvEntry([multibyte], "linux")).toBeNull();
    expect(findOversizedArgvEntry([multibyte + "éé"], "linux")?.bytes).toBeGreaterThan(MAX_ARGV_STRING_BYTES);
  });

  it("leaves normal arguments and other platforms alone", () => {
    expect(findOversizedArgvEntry(["-p", "hello"], "linux")).toBeNull();
    expect(findOversizedArgvEntry(["x".repeat(MAX_ARGV_STRING_BYTES * 2)], "darwin")).toBeNull();
  });

  it("names the failure as E2BIG so retry classification treats it as permanent", () => {
    const message = describeOversizedArgvEntry("pi", { index: 3, bytes: 200_000 });
    expect(message).toMatch(/E2BIG/);
    expect(message).toMatch(/Argument 3 is 200000 bytes/);
  });

  it("rejects before spawning an oversized argument", async () => {
    const original = Object.getOwnPropertyDescriptor(process, "platform")!;
    Object.defineProperty(process, "platform", { value: "linux" });
    try {
      await expect(
      runChildProcess("run-argv-guard", "true", ["x".repeat(MAX_ARGV_STRING_BYTES + 1)], {
        cwd: process.cwd(),
        env: {},
        timeoutSec: 5,
        graceSec: 1,
        onLog: async () => {},
      }),
      ).rejects.toThrow(/E2BIG/);
    } finally {
      Object.defineProperty(process, "platform", original);
    }
  });
});
