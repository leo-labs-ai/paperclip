import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const smoke = readFileSync(new URL("../../../docker/runner-image/Dockerfile.smoke", import.meta.url), "utf8");

it("builds the Runner inline for fork images", () => {
  const workflow = readFileSync(new URL("../../../.github/workflows/docker.yml", import.meta.url), "utf8");
  const resolver = workflow.split("\n  runner_image:\n")[1].split("\n  source_verification:\n")[0];
  expect(resolver).toMatch(/^    if: .*github\.repository == 'paperclipai\/paperclip' && github\.repository_id == '1170821064'$/m);
  expect(workflow).toContain("build-contexts: ${{ needs.runner_image.outputs.build_contexts }}");
});

describe("Runner image smoke matrix", () => {
  it("runs the daemon on every consumer base, each pinned by digest", () => {
    const bases = [...smoke.matchAll(/^FROM (\S+) AS (\S+)$/gm)].map((match) => match[1]).filter((base) => base !== "scratch");
    expect(bases.map((base) => base.slice(0, base.indexOf("@")))).toEqual([
      "debian:bookworm-slim",
      "debian:trixie-slim",
      "node:24-trixie-slim",
      "python:3.13-slim-trixie",
      "daytonaio/sandbox:0.8.0",
    ]);
    for (const base of bases) expect(base).toMatch(/@sha256:[0-9a-f]{64}$/);
    expect(smoke.match(/^RUN paperclip-runnerd --build-metadata /gm)).toHaveLength(bases.length);
    // The final stage reads a result from every base, so none can be skipped.
    expect(smoke.slice(smoke.indexOf("FROM scratch AS smoke")).match(/^COPY --from=smoke-/gm)).toHaveLength(bases.length);
  });

  it("reads the Runner image only the way a consumer may", () => {
    const copies = [...smoke.matchAll(/^COPY --from=runner-artifacts (.+)$/gm)].map((match) => match[1]);
    expect(new Set(copies)).toEqual(new Set(["/paperclip-runnerd /usr/local/bin/paperclip-runnerd"]));
    expect(smoke).not.toMatch(/^FROM runner-artifacts/m);
  });
});
