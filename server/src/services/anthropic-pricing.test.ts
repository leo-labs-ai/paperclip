import { describe, expect, it } from "vitest";
import type { AdapterUsageCheckpoint } from "@paperclipai/adapter-utils";
import { priceAnthropicReceipt } from "./anthropic-pricing.js";

const receipt: AdapterUsageCheckpoint = { complete: true, usageBasis: "per_run", provider: "anthropic", biller: "anthropic",
  billingType: "metered_api", model: "claude-sonnet-5", costUsd: null, costStatus: "unpriced",
  usage: { inputTokens: 22462, cachedInputTokens: 208218, cacheWriteTokens: 22450, outputTokens: 2450 } };
describe("complete Anthropic receipt pricing", () => {
  it("prices Opus 5.5 cache writes at the one-hour upper rate", () => {
    const priced = priceAnthropicReceipt({ ...receipt, model: "claude-opus-5-5" });
    expect(priced.costUsdExact).toBe("0.270291600");
    expect(priced.pricingProvenance).toMatchObject({ version: "anthropic-standard-2026-10-12", inputCentsPerMillion: "400", cachedInputCentsPerMillion: "20", cacheWriteCentsPerMillion: "800", outputCentsPerMillion: "2000" });
    expect(priced.costStatus).toBe("estimated");
  });
  it.each([
    ["claude-sonnet-5-5", "0.135145800", "anthropic-standard-2026-10-07"],
    ["claude-sonnet-5-6", "0.135145800", "anthropic-standard-2026-12-25"],
    ["claude-opus-5-6", "0.270291600", "anthropic-standard-2026-12-25"],
    ["claude-fable-5-2", "0.498939600", "anthropic-standard-2026-11-09"],
    ["claude-mythos-5-2", "0.498939600", "anthropic-standard-2026-11-09"],
  ])("prices %s from its published rate card", (model, costUsdExact, version) => {
    const priced = priceAnthropicReceipt({ ...receipt, model });
    expect(priced.costUsdExact).toBe(costUsdExact);
    expect(priced.pricingProvenance).toMatchObject({ version });
  });
  it("prices a Haiku 5.5 run at base rates only while its whole prompt total fits under 100K tokens", () => {
    const small = priceAnthropicReceipt({ ...receipt, model: "claude-haiku-5-5",
      usage: { inputTokens: 5000, cachedInputTokens: 40000, cacheWriteTokens: 1000, outputTokens: 2000 } });
    expect(small.costUsdExact).toBe("0.002000000");
    expect(small.pricingProvenance).toMatchObject({ inputCentsPerMillion: "10", outputCentsPerMillion: "50" });
    expect(small.pricingProvenance?.evidence).not.toContain("long-context");

    const large = priceAnthropicReceipt({ ...receipt, model: "claude-haiku-5-5" });
    expect(large.costUsdExact).toBe("0.038991900");
    expect(large.pricingProvenance).toMatchObject({ inputCentsPerMillion: "50", cachedInputCentsPerMillion: "5", cacheWriteCentsPerMillion: "100", outputCentsPerMillion: "250" });
    expect(large.pricingProvenance?.evidence).toContain("long-context upper rates used");
  });
  it.each([
    [100_000, "10"],
    [100_001, "50"],
  ])("switches Haiku 5.5 to long-context rates only above 100K prompt tokens, cache writes included (%i)", (promptTokens, inputCentsPerMillion) => {
    const priced = priceAnthropicReceipt({ ...receipt, model: "claude-haiku-5-5",
      usage: { inputTokens: promptTokens - 60_000, cachedInputTokens: 60_000, cacheWriteTokens: 30_000, outputTokens: 10 } });
    expect(priced.pricingProvenance).toMatchObject({ inputCentsPerMillion });
  });
  it("prices complete counters conservatively and labels their provenance as an estimate", () => {
    const priced = priceAnthropicReceipt(receipt);
    expect(priced.costUsdExact).toBe("0.155967600");
    expect(priced.costStatus).toBe("estimated");
    expect(priced.pricingProvenance).toMatchObject({ source: "rate_card", version: "anthropic-standard-2026-10-07" });
    expect(priced.pricingProvenance?.evidence).toContain("one-hour upper rate");
    expect(priced.usage).toBe(receipt.usage);
    expect(receipt.costStatus).toBe("unpriced");
  });
  it("keeps a producer's lower-bound note in the rate-card provenance", () => {
    const priced = priceAnthropicReceipt({ ...receipt, pricingProvenance: { source: "unknown", evidence: "observed usage is a lower bound" } });
    expect(priced.pricingProvenance).toMatchObject({ source: "rate_card" });
    expect(priced.pricingProvenance?.evidence).toMatch(/one-hour upper rate used; not an invoice; observed usage is a lower bound$/);
  });
  it.each([
    { complete: false }, { billingType: "unknown" }, { billingType: "subscription_included" },
    { provider: "unknown" }, { biller: "aws_bedrock" }, { model: "claude-sonnet-latest" }, { model: "constructor" }, { model: "toString" }, { model: "__proto__" },
    { usageBasis: "session_cumulative" }, { costUsd: 0.12 }, { costUsdExact: "0.12" }, { cacheAdjustedCostUsd: 0.12 },
    { pricingContext: { serviceTier: "priority" } }, { usageByModel: [{ model: "other", usage: { inputTokens: 1, outputTokens: 1 }, costUsd: 1 }] },
    { usage: undefined }, { usage: { inputTokens: 1, outputTokens: 1 } },
    { usage: { inputTokens: 1, outputTokens: 1, cacheWriteTokens: 2, cachedInputTokens: 0 } },
  ] as Partial<AdapterUsageCheckpoint>[])("preserves incomplete, incompatible or already priced receipts: %j", override => {
    const original = { ...receipt, ...override };
    expect(priceAnthropicReceipt(original)).toBe(original);
  });
});
