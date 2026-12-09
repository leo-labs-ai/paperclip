import { describe, expect, it } from "vitest";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import {
  EXECUTION_CONTINUATION_MESSAGES_MAX_BYTES,
  boundExecutionContinuationMessages,
  renderPaperclipWakePrompt,
} from "./server-utils.js";
import { createPromptContextFixture } from "./test-fixtures/prompt-context.js";

const MAX_ARG_STRLEN = 131_072;
const bounded = { maxContinuationMessagesBytes: EXECUTION_CONTINUATION_MESSAGES_MAX_BYTES };

function message(index: number, bodyChars: number) {
  return {
    id: `comment-${String(index).padStart(4, "0")}`,
    authorType: "user",
    authorId: "user-1",
    body: `m${index} `.padEnd(bodyChars, "x"),
    createdAt: "2026-12-03T00:00:00.000Z",
    updatedAt: "2026-12-03T00:00:00.000Z",
    deleted: false,
    sourceTrust: "human",
  };
}

function wakeWith(messages: ExecutionContinuationEnvelope["messages"], resumeDelta?: ExecutionContinuationEnvelope["resumeDelta"]) {
  const fixture = createPromptContextFixture();
  const executionContinuation: ExecutionContinuationEnvelope = {
    ...fixture.executionContinuation,
    messages,
    ...(resumeDelta ? { resumeDelta } : { resumeDelta: undefined }),
    coverage: { kind: "full_task_history", throughCommentId: messages.at(-1)?.id ?? null, summaryThroughCommentId: null },
  };
  return { ...fixture.paperclipWake, comments: [], executionContinuation };
}

describe("execution continuation prompt bound", () => {
  it("renders a 300k-character continuation under the cap and keeps the newest messages", () => {
    const messages = Array.from({ length: 150 }, (_, index) => message(index, 2_000));
    expect(JSON.stringify(messages).length).toBeGreaterThan(300_000);

    const prompt = renderPaperclipWakePrompt(wakeWith(messages), bounded);

    expect(Buffer.byteLength(prompt, "utf8")).toBeLessThan(EXECUTION_CONTINUATION_MESSAGES_MAX_BYTES + 16 * 1024);
    expect(Buffer.byteLength(prompt, "utf8")).toBeLessThan(MAX_ARG_STRLEN);
    expect(prompt).toContain("comment-0149");
    expect(prompt).not.toContain("comment-0000");
    const omitted = Number(/(\d+) earlier messages omitted/.exec(prompt)?.[1]);
    expect(omitted).toBeGreaterThan(100);
    // Newest messages win: the kept ones are exactly the tail, in order.
    const kept = messages.filter((m) => prompt.includes(m.id));
    expect(kept).toHaveLength(messages.length - omitted);
    expect(kept.map((m) => m.id)).toEqual(messages.slice(omitted).map((m) => m.id));
  });

  it("bounds the resume delta of a resumed session the same way", () => {
    const messages = Array.from({ length: 150 }, (_, index) => message(index, 2_000));
    const prompt = renderPaperclipWakePrompt(wakeWith(messages.slice(0, 3), { baseRunId: "prior-run", messages }), { resumedSession: true, ...bounded });
    expect(Buffer.byteLength(prompt, "utf8")).toBeLessThan(MAX_ARG_STRLEN);
    expect(prompt).toContain("comment-0149");
    expect(prompt).not.toContain("comment-0000");
    expect(prompt).toMatch(/\d+ earlier changed messages omitted/);
  });

  it("keeps the full history when the adapter does not ask for a cap (ACP and native carriers)", () => {
    const messages = Array.from({ length: 150 }, (_, index) => message(index, 2_000));
    const prompt = renderPaperclipWakePrompt(wakeWith(messages));
    expect(prompt).toContain("comment-0000");
    expect(prompt).toContain("comment-0149");
    expect(prompt).not.toContain("omitted");
  });

  it("keeps the start of a single message that alone is over the cap", () => {
    const huge = { ...message(1, 300_000), body: `HEAD-MARK ${"y".repeat(300_000)}` };
    const bounded = boundExecutionContinuationMessages({ ...wakeWith([message(0, 100), huge]).executionContinuation });
    expect(bounded.messages).toHaveLength(1);
    expect(bounded.omittedEarlierMessages).toBe(1);
    expect(bounded.messages[0]!.body.startsWith("HEAD-MARK")).toBe(true);
    expect(bounded.messages[0]!.body.endsWith("[message truncated]")).toBe(true);
    expect(Buffer.byteLength(JSON.stringify(bounded.messages), "utf8")).toBeLessThanOrEqual(EXECUTION_CONTINUATION_MESSAGES_MAX_BYTES);
  });

  it("keeps a single oversized message under the cap even when JSON escaping expands it", () => {
    const escapeHeavy = { ...message(1, 10), body: `HEAD ${"\"\n\\".repeat(150_000)}` };
    const bounded = boundExecutionContinuationMessages({ ...wakeWith([message(0, 100), escapeHeavy]).executionContinuation });
    expect(bounded.messages).toHaveLength(1);
    expect(Buffer.byteLength(JSON.stringify(bounded.messages), "utf8")).toBeLessThanOrEqual(EXECUTION_CONTINUATION_MESSAGES_MAX_BYTES);
  });

  it("leaves a small continuation untouched: same object, byte-identical prompt, no omission note", () => {
    const messages = Array.from({ length: 12 }, (_, index) => message(index, 400));
    const wake = wakeWith(messages);
    expect(boundExecutionContinuationMessages(wake.executionContinuation)).toBe(wake.executionContinuation);
    const prompt = renderPaperclipWakePrompt(wake, bounded);
    expect(prompt).not.toContain("omitted");
    expect(prompt).toContain("History is complete through the coverage cursor. Prefer source messages over summaries.");
    for (const m of messages) expect(prompt).toContain(m.id);
    expect(prompt).not.toContain("omittedEarlierMessages");
  });
});
