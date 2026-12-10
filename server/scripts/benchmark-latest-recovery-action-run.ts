import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { and, desc, eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";

import { latestRecoveryActionRun } from "../src/services/recovery/disposition-repair-run.js";

// Baseline: latestRecoveryActionRun at 8ab01332314dcc6053ad2ffab84c45e881b35627.
function baseline(db: ReturnType<typeof createDb>, companyId: string, actionId: string) {
  return db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    sql`${heartbeatRuns.contextSnapshot} ->> 'recoveryActionId' = ${actionId}`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
}

const ps = promisify(execFile);
async function rssKiB(pid: number) {
  const { stdout } = await ps("ps", ["-o", "rss=", "-p", String(pid)]);
  const kib = Number(stdout.trim());
  assert.ok(kib > 0, "ps must return a positive RSS sample");
  return kib;
}

assert.ok(!process.env.PAPERCLIP_TEST_POSTGRES_ADMIN_URL, "Benchmark requires fresh local embedded Postgres");
const keepAlive = setInterval(() => {}, 1000);
try {
  const database = await startEmbeddedPostgresTestDatabase("recovery-action-run-bench-");
  try {
    const db = createDb(database.connectionString);
    const companyId = randomUUID(), agentId = randomUUID(), actionId = randomUUID(), miss = randomUUID();
    const runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Synthetic recovery", issuePrefix: "BENCH" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Fixture", adapterType: "codex_local" });
    // Incompressible synthetic strings. Every context toasts; every 100th context is larger.
    await db.$client.unsafe(`INSERT INTO heartbeat_runs (company_id, agent_id, status, created_at, context_snapshot)
      SELECT $1::uuid, $2::uuid, 'failed', '2026-01-01'::timestamptz + n * interval '1 second',
        jsonb_build_object('prompt', CASE WHEN n % 100 = 0 THEN $3::text ELSE $4::text END)
      FROM generate_series(1, 46319) n`, [companyId, agentId, randomBytes(27 * 1024).toString("base64"), randomBytes(3 * 1024).toString("base64")]);
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "failed", errorCode: "process_lost", createdAt: new Date("2026-01-01"),
      contextSnapshot: { recoveryActionId: actionId, retryReason: "issue_disposition_repair", dispositionRepairAttempt: 2,
        dispositionRepairFingerprint: "fixture", legacyDispositionEpisode: { id: "fixture-episode", attempt: 1, maxAttempts: 2 },
        handoffRequired: false, prompt: randomBytes(384 * 1024).toString("base64") },
      resultJson: { output: randomBytes(3 * 1024 * 1024).toString("base64") },
    });
    await db.$client.unsafe("ANALYZE heartbeat_runs");
    const [fixture] = await db.$client.unsafe(`SELECT current_setting('server_version') AS postgres,
      count(*)::int AS rows, max(pg_column_size(context_snapshot)) AS max_context_bytes,
      max(pg_column_size(result_json)) AS max_result_bytes,
      pg_total_relation_size('heartbeat_runs')::int AS relation_bytes FROM heartbeat_runs`);
    console.log(JSON.stringify({ fixture }));

    const indexName = "heartbeat_runs_company_recovery_action_created_idx";
    // Remove only the index in this disposable database. Reapply the actual
    // concurrent DDL over the populated fixture to measure the build time.
    await db.$client.unsafe(`DROP INDEX "${indexName}"`);
    const migration = await readFile(new URL("../../packages/db/src/migrations/0508_known_tony_stark.sql", import.meta.url), "utf8");
    let baselineHit: typeof heartbeatRuns.$inferSelect | undefined;
    for (const variant of ["baseline", "indexed"] as const) {
      if (variant === "indexed") {
        const started = performance.now();
        await db.$client.unsafe(migration);
        console.log(JSON.stringify({ indexBuildMs: performance.now() - started }));
        await db.$client.unsafe("ANALYZE heartbeat_runs");
      }
      for (const [scenario, action] of [["hit", actionId], ["miss", miss]] as const) {
        const client = createDb(database.connectionString, { maxConnections: 1 });
        try {
          const [{ pid }] = await client.$client<{ pid: number }[]>`SELECT pg_backend_pid() AS pid`;
          const query = variant === "baseline"
            ? baseline(client, companyId, action)
            : latestRecoveryActionRun(client, { companyId, id: action });
          const compiled = query.toSQL();
          const rssBeforeKiB = await rssKiB(pid);
          let sampling = true;
          let rssPeakKiB = rssBeforeKiB;
          let rssSamples = 0;
          const sampler = (async () => {
            while (sampling) {
              rssPeakKiB = Math.max(rssPeakKiB, await rssKiB(pid));
              rssSamples++;
              await delay(5);
            }
          })();
          const samplesMs: number[] = [];
          try {
            for (let i = 0; i < 7; i++) {
              const start = performance.now();
              await query;
              const elapsed = performance.now() - start;
              if (i >= 2) samplesMs.push(elapsed);
            }
            rssPeakKiB = Math.max(rssPeakKiB, await rssKiB(pid));
          } finally {
            sampling = false;
            await sampler;
          }
          const [row] = await query;
          assert.equal(row?.id, scenario === "hit" ? runId : undefined);
          if (row && variant === "baseline") {
            assert.ok("resultJson" in row && row.resultJson);
            baselineHit = row;
          } else if (row) {
            assert.ok(baselineHit);
            const { id, agentId, status, errorCode, continuationAttempt, contextSnapshot } = baselineHit;
            assert.deepEqual(row, { id, agentId, status, errorCode, continuationAttempt,
              contextSnapshot: {
                retryReason: contextSnapshot?.retryReason,
                dispositionRepairAttempt: contextSnapshot?.dispositionRepairAttempt,
                dispositionRepairFingerprint: contextSnapshot?.dispositionRepairFingerprint,
                legacyDispositionEpisode: contextSnapshot?.legacyDispositionEpisode ?? null,
                wakeReason: null, handoffRequired: contextSnapshot?.handoffRequired, source: null, livenessContinuationAttempt: null,
                handoffAttempt: null, livenessContinuationSourceRunId: null,
              },
            });
          }
          const [explain] = await client.$client.unsafe(
            `EXPLAIN (ANALYZE, BUFFERS, SERIALIZE TEXT, FORMAT JSON) ${compiled.sql}`, compiled.params as never[],
          );
          if (variant === "indexed") {
            const [generic] = await client.$client.unsafe<{ "QUERY PLAN": [{ Plan: { Plans: [{ "Index Name": string }] } }] }[]>(
              `EXPLAIN (GENERIC_PLAN, FORMAT JSON) ${compiled.sql}`,
            );
            assert.equal(generic["QUERY PLAN"][0].Plan.Plans[0]["Index Name"], indexName);
          }
          console.log(JSON.stringify({ variant, scenario, samplesMs, rssBeforeKiB, rssPeakKiB, rssSamples, explain }));
        } finally {
          await client.$client.end();
        }
      }
    }
  } finally {
    await database.cleanup();
  }
} finally {
  clearInterval(keepAlive);
}
