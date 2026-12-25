import { describe, expect, it } from "vitest";
import { isDefiniteInsertRejection, isUniqueViolation } from "../db-errors.js";

const CONSTRAINT = "issues_open_routine_execution_uq";

describe("isUniqueViolation", () => {
  it("matches a bare postgres.js unique violation", () => {
    expect(isUniqueViolation({ code: "23505", constraint_name: CONSTRAINT }, CONSTRAINT)).toBe(true);
  });

  it("matches the node-postgres constraint field", () => {
    expect(isUniqueViolation({ code: "23505", constraint: CONSTRAINT }, CONSTRAINT)).toBe(true);
  });

  it("matches the error Drizzle wraps around the driver failure", () => {
    const wrapped = new Error("Failed query: update \"issues\" set \"execution_run_id\" = $1");
    (wrapped as { cause?: unknown }).cause = { code: "23505", constraint_name: CONSTRAINT };
    expect(isUniqueViolation(wrapped, CONSTRAINT)).toBe(true);
  });

  it("falls back to the driver message when the constraint name is not surfaced", () => {
    expect(isUniqueViolation({
      cause: {
        code: "23505",
        message: `duplicate key value violates unique constraint "${CONSTRAINT}"`,
      },
    }, CONSTRAINT)).toBe(true);
  });

  it("matches any unique violation when no constraint is named", () => {
    expect(isUniqueViolation({ cause: { code: "23505" } })).toBe(true);
  });

  it("ignores a unique violation on a different constraint", () => {
    expect(isUniqueViolation({ cause: { code: "23505", constraint_name: "issues_identifier_idx" } }, CONSTRAINT))
      .toBe(false);
  });

  it("ignores errors that are not unique violations", () => {
    expect(isUniqueViolation({ cause: { code: "23503", constraint_name: CONSTRAINT } }, CONSTRAINT)).toBe(false);
    expect(isUniqueViolation(new Error("boom"), CONSTRAINT)).toBe(false);
    expect(isUniqueViolation(null, CONSTRAINT)).toBe(false);
    expect(isUniqueViolation(undefined, CONSTRAINT)).toBe(false);
  });

  it("stops walking a self-referential cause chain", () => {
    const looped: { cause?: unknown } = {};
    looped.cause = looped;
    expect(isUniqueViolation(looped, CONSTRAINT)).toBe(false);
  });
});

describe("isDefiniteInsertRejection", () => {
  it.each(["22001", "23502", "23503", "23514", "42501", "42P01"])("accepts %s, also behind a cause", (code) => {
    expect(isDefiniteInsertRejection({ code })).toBe(true);
    expect(isDefiniteInsertRejection(new Error("Failed query", { cause: { code } }))).toBe(true);
  });

  it.each(["23505", "08006", "40003", "57014", "57P01", "CONNECTION_CLOSED", "ECONNRESET", "EPIPE"])(
    "does not accept %s",
    (code) => expect(isDefiniteInsertRejection(new Error("Failed query", { cause: { code } }))).toBe(false),
  );

  it("does not accept an error without a code", () => {
    expect(isDefiniteInsertRejection(new Error("Failed to commit durable object metadata"))).toBe(false);
    expect(isDefiniteInsertRejection(undefined)).toBe(false);
  });
});
