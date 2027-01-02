import assert from "node:assert/strict";
import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { documentationInput } from "../../.github/scripts/ci-inputs.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const overviewPath = "doc/plans/2026-07-12-paperclip-active-active-reforge.md";
const indexPath = "doc/plans/2026-07-12-active-active-executor-plans.md";
const slicePaths = [
  "doc/plans/2026-07-12-active-active-001-external-postgresql-advisory-locked-migrations.md",
  "doc/plans/2026-07-12-active-active-002-shared-object-storage-adapters.md",
  "doc/plans/2026-07-12-active-active-003-fenced-durable-heartbeat-run-ownership.md",
  "doc/plans/2026-07-12-active-active-004-atomic-plugin-job-claims.md",
  "doc/plans/2026-07-12-active-active-005-durable-event-outbox-fanout.md",
  "doc/plans/2026-07-12-active-active-006-remote-shared-workspace-execution-adapters.md",
  "doc/plans/2026-07-12-active-active-007-leader-controlled-backups-recovery.md",
  "doc/plans/2026-07-12-active-active-008-terminal-session-routing-broker.md",
  "doc/plans/2026-07-12-active-active-009-multi-replica-canary-rollout.md",
];
const allPlanPaths = [overviewPath, indexPath, ...slicePaths];
const datedPlanPattern = /^doc\/plans\/\d{4}-\d{2}-\d{2}-[a-z0-9-]+\.md$/;
const retiredPathPattern = /(?<!doc\/)plans\/(?:README\.md|00[1-9]-[^\s`)]+)/;
const requiredSliceHeadings = [
  "## Executor preamble",
  "## Status metadata",
  "## Goal",
  "## Evidence and design",
  "## In scope",
  "## Out of scope",
  "## Commands",
  "## Git workflow",
  "## Implementation steps",
  "## Test plan",
  "## Done criteria",
  "## STOP conditions",
  "## Maintenance notes",
];

function readRepoFile(relPath) {
  return readFileSync(path.join(repoRoot, relPath), "utf8");
}

function collectWorkspaceScripts() {
  const scripts = new Set();
  const packageDirs = ["server", "ui", "cli"];
  for (const dir of ["packages", "packages/adapters", "packages/plugins"]) {
    const absDir = path.join(repoRoot, dir);
    if (!existsSync(absDir)) continue;
    for (const entry of readdirSync(absDir, { withFileTypes: true })) {
      if (entry.isDirectory()) packageDirs.push(path.join(dir, entry.name));
    }
  }
  for (const dir of packageDirs) {
    const pkgFile = path.join(repoRoot, dir, "package.json");
    if (!existsSync(pkgFile)) continue;
    const pkg = JSON.parse(readFileSync(pkgFile, "utf8"));
    for (const name of Object.keys(pkg.scripts ?? {})) scripts.add(name);
  }
  return scripts;
}

function extractRelativeLinks(markdown) {
  const links = [];
  for (const match of markdown.matchAll(/\[[^\]]+\]\(([^)\n]+)\)/g)) {
    const target = match[1].trim().split(/\s+/, 1)[0].replace(/^<|>$/g, "");
    if (/^(?:[a-z][a-z\d+.-]*:|#)/i.test(target)) continue;
    links.push(target);
  }
  return links;
}

function extractPnpmCommands(markdown) {
  const commands = [];
  for (const match of markdown.matchAll(/`([^`\n]*\bpnpm\b[^`\n]*)`/g)) {
    for (const part of match[1].split(/\s*(?:&&|\|\||;)\s*/)) {
      const trimmed = part.trim();
      if (trimmed.startsWith("pnpm ")) commands.push(trimmed);
    }
  }
  return commands;
}

function collectExistingPlanFiles() {
  const files = allPlanPaths.filter((relPath) => existsSync(path.join(repoRoot, relPath)));
  const legacyDir = path.join(repoRoot, "plans");
  if (existsSync(legacyDir)) {
    for (const entry of readdirSync(legacyDir, { withFileTypes: true })) {
      if (entry.isFile() && entry.name.endsWith(".md")) {
        files.push(`plans/${entry.name}`);
      }
    }
  }
  return files.sort();
}

test("active-active plans live exclusively at canonical dated doc/plans paths", () => {
  assert.equal(existsSync(path.join(repoRoot, "plans")), false, "top-level plans/ directory must be removed");
  for (const relPath of allPlanPaths) {
    assert.match(relPath, datedPlanPattern, `expected dated canonical path: ${relPath}`);
    assert.equal(existsSync(path.join(repoRoot, relPath)), true, `missing canonical plan: ${relPath}`);
    assert.equal(documentationInput(relPath), "historical", `expected CI historical doc classification: ${relPath}`);
  }
});

test("all relative links resolve cleanly and no retired plans/ paths remain", () => {
  const overviewLinks = new Set();
  const indexLinks = new Set();

  for (const relPath of allPlanPaths) {
    const text = readRepoFile(relPath);
    assert.doesNotMatch(text, retiredPathPattern, `retired top-level plans/ path in ${relPath}`);

    const absDir = path.dirname(path.join(repoRoot, relPath));
    for (const target of extractRelativeLinks(text)) {
      assert.equal(target.startsWith("/"), false, `absolute link not allowed in ${relPath}: ${target}`);
      const cleanTarget = decodeURIComponent(target.split(/[?#]/, 1)[0]);
      const resolved = path.resolve(absDir, cleanTarget);
      const resolvedRel = path.relative(repoRoot, resolved).split(path.sep).join("/");
      assert.equal(resolvedRel.startsWith(".."), false, `link escapes repository root in ${relPath}: ${target}`);
      assert.equal(existsSync(resolved) && statSync(resolved).isFile(), true, `broken relative link in ${relPath}: ${target}`);
      if (relPath === overviewPath) overviewLinks.add(resolvedRel);
      if (relPath === indexPath) indexLinks.add(resolvedRel);
    }
  }

  assert.equal(overviewLinks.has(indexPath), true, "overview must link to canonical executor index");
  assert.equal(indexLinks.has(overviewPath), true, "executor index must link to canonical overview");
  for (const slicePath of slicePaths) {
    assert.equal(overviewLinks.has(slicePath), true, `overview missing link to ${slicePath}`);
    assert.equal(indexLinks.has(slicePath), true, `executor index missing link to ${slicePath}`);
  }
});

test("every pnpm command referenced in the active-active plans is supported", () => {
  const rootPkg = JSON.parse(readRepoFile("package.json"));
  const rootScripts = new Set(Object.keys(rootPkg.scripts ?? {}));
  const workspaceScripts = collectWorkspaceScripts();
  const planFiles = collectExistingPlanFiles();
  assert.equal(planFiles.length, allPlanPaths.length, "expected all 11 active-active plan documents");

  for (const relPath of planFiles) {
    const text = readRepoFile(relPath);
    const commands = extractPnpmCommands(text);
    if (slicePaths.includes(relPath)) {
      assert.ok(commands.length > 0, `expected at least one pnpm command in ${relPath}`);
    }
    for (const command of commands) {
      const tokens = command.split(/\s+/);
      if (tokens[1] === "-r") {
        assert.equal(
          workspaceScripts.has(tokens[2]),
          true,
          `unsupported recursive pnpm script in ${relPath}: ${command}`,
        );
      } else if (tokens[1] === "run") {
        assert.equal(
          rootScripts.has(tokens[2]),
          true,
          `unsupported root pnpm script in ${relPath}: ${command}`,
        );
      } else {
        assert.equal(
          rootScripts.has(tokens[1]),
          true,
          `unsupported root pnpm script in ${relPath}: ${command}`,
        );
      }
    }
  }
});

test("active-active plans retain July baseline metadata, TODO status, and STOP gates", () => {
  const overview = readRepoFile(overviewPath);
  assert.match(overview, /\*\*Date:\*\* 2026-07-12/);
  assert.match(overview, /\*\*Baseline:\*\* `9cb229ec9`/);
  assert.match(overview, /Do not simply set `replicas=2`\./);

  const index = readRepoFile(indexPath);
  assert.match(index, /\*\*Baseline:\*\* `9cb229ec9`/);
  assert.match(index, /\*\*Planned at:\*\* 2026-07-12/);
  assert.match(index, /Never enable HA by only setting `replicas=2`\./);
  assert.match(index, /STOP means no rollout and no dependent plan\./);

  for (const slicePath of slicePaths) {
    const text = readRepoFile(slicePath);
    for (const heading of requiredSliceHeadings) {
      assert.equal(text.includes(`\n${heading}\n`), true, `missing heading ${heading} in ${slicePath}`);
    }
    assert.match(text, /- \*\*Status:\*\* TODO\b/, `expected TODO status in ${slicePath}`);
    assert.match(text, /- \*\*Planned at:\*\* 2026-07-12\b/, `expected planned date in ${slicePath}`);
    assert.match(text, /- \*\*Baseline:\*\* `9cb229ec9`/, `expected baseline in ${slicePath}`);
  }
});

test("link, retired-path, and pnpm command parsers catch regressions", () => {
  assert.deepEqual(
    extractRelativeLinks("[a](doc.md#sec) [b](other.md \"title\") [c](https://example.com) [d](#local)"),
    ["doc.md#sec", "other.md"],
  );
  assert.deepEqual(
    extractPnpmCommands("`pnpm test:run && pnpm db:migrate` and `pnpm test:run-run-runtime-status`"),
    ["pnpm test:run", "pnpm db:migrate", "pnpm test:run-run-runtime-status"],
  );
  assert.match("See `plans/README.md`", retiredPathPattern);
  assert.match("[003](../../plans/003-fenced-durable-heartbeat-run-ownership.md)", retiredPathPattern);
  assert.doesNotMatch("doc/plans/2026-07-12-active-active-executor-plans.md", retiredPathPattern);
  assert.doesNotMatch("doc/plans/2026-07-12-active-active-003-fenced-durable-heartbeat-run-ownership.md", retiredPathPattern);
});
