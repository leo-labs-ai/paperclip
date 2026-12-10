import { sql } from "drizzle-orm";
import { index, integer, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { heartbeatRuns } from "./heartbeat_runs.js";
import { issues } from "./issues.js";

/**
 * Durable intent to move a routine execution issue to a terminal status after
 * its run finished. The row exists before the first write attempt, so a failed
 * or interrupted write is retried by a worker instead of being forgotten.
 * `state` is `open` (retry due), `resolved`, `needs_attention` (the write was
 * refused, so a retry cannot succeed) or `given_up` (retry window exhausted).
 */
export const runDispositionOutbox = pgTable(
  "run_disposition_outbox",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    runId: uuid("run_id").notNull().references(() => heartbeatRuns.id, { onDelete: "cascade" }),
    issueId: uuid("issue_id").notNull().references(() => issues.id, { onDelete: "cascade" }),
    targetStatus: text("target_status").notNull(),
    state: text("state").notNull().default("open"),
    completedAt: timestamp("completed_at", { withTimezone: true }).notNull(),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }).notNull().defaultNow(),
    lastError: text("last_error"),
    lastErrorStatus: integer("last_error_status"),
    resolution: text("resolution"),
    resolvedAt: timestamp("resolved_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    runUq: uniqueIndex("run_disposition_outbox_run_uq").on(table.runId),
    openDueIdx: index("run_disposition_outbox_open_due_idx")
      .on(table.nextAttemptAt, table.id)
      .where(sql`${table.state} = 'open'`),
    companyIssueIdx: index("run_disposition_outbox_company_issue_idx").on(table.companyId, table.issueId),
  }),
);
