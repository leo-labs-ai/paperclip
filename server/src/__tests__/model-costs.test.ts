import { describe, expect, it } from "vitest";
import {
  CLAWROUTER_CLAUDE_FABLE_5_2_PRICING,
  CLAWROUTER_CLAUDE_HAIKU_5_5_PRICING,
  CLAWROUTER_CLAUDE_MYTHOS_5_2_PRICING,
  CLAWROUTER_CLAUDE_OPUS_5_5_PRICING,
  CLAWROUTER_CLAUDE_SONNET_5_5_PRICING,
  CLAWROUTER_GPT_5_6_TERRA_PRICING,
  CLAWROUTER_GPT_6_LUNA_PRICING,
  CLAWROUTER_GPT_6_SOL_PRICING,
  normalizeModelCostCents,
  resolveCostEventCostCents,
  resolveModelCostCents,
} from "../services/model-costs.ts";

describe("normalizeModelCostCents", () => {
  it("keeps reported model-equivalent cost for subscription-backed usage", () => {
    expect(normalizeModelCostCents(1.74)).toBe(174);
  });

  it("rounds reported model cost to cents", () => {
    expect(normalizeModelCostCents(0.005)).toBe(1);
    expect(normalizeModelCostCents(0.004)).toBe(0);
  });

  it("ignores missing, invalid, and negative costs", () => {
    expect(normalizeModelCostCents(null)).toBe(0);
    expect(normalizeModelCostCents(undefined)).toBe(0);
    expect(normalizeModelCostCents(Number.NaN)).toBe(0);
    expect(normalizeModelCostCents(-1)).toBe(0);
  });
});

describe("resolveModelCostCents", () => {
  it("prefers reported cost from the runtime or proxy", () => {
    expect(
      resolveModelCostCents({
        costUsd: 1.74,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/claude-opus-5-5-200k",
        inputTokens: 1_000_000,
        cachedInputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(174);
  });

  it.each([
    ["clawrouter/claude-fable-5-2", CLAWROUTER_CLAUDE_FABLE_5_2_PRICING, "anthropic-claude-fable-5-2-standard-2026-11-09"],
    ["clawrouter/claude-mythos-5-2", CLAWROUTER_CLAUDE_MYTHOS_5_2_PRICING, "anthropic-claude-mythos-5-2-standard-2026-11-09"],
  ])("prices %s at the published $8 / $0.20 / $40 rate card", (model, pricing, pricingRef) => {
    expect(pricing).toMatchObject({
      pricingRef,
      effectiveAt: "2026-11-09",
      rates: { inputMicrosPerMillion: 8_000_000, cachedInputMicrosPerMillion: 200_000, outputMicrosPerMillion: 40_000_000, cacheWriteMultiplier: 2 },
    });
    expect(
      resolveModelCostCents({
        costUsd: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model,
        inputTokens: 1_000_000,
        cachedInputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(4_820);
  });

  it("estimates missing ClawRouter Opus costs from underlying model pricing", () => {
    expect(
      resolveModelCostCents({
        costUsd: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/claude-opus-5-5-200k",
        inputTokens: 454,
        cachedInputTokens: 9_093_372,
        outputTokens: 138_628,
      }),
    ).toBe(459);
  });

  it("keeps estimating retired Claude ids that ClawRouter still serves", () => {
    const usage = {
      costUsd: 0,
      billingType: "subscription_included" as const,
      provider: "clawrouter",
      inputTokens: 1_000_000,
      outputTokens: 1_000_000,
    };
    expect(resolveModelCostCents({ ...usage, model: "clawrouter/claude-sonnet-5-200k" })).toBe(1200);
    expect(resolveModelCostCents({ ...usage, model: "clawrouter/claude-opus-5-200k" })).toBe(3000);
    expect(resolveModelCostCents({ ...usage, model: "clawrouter/claude-haiku-4-5" })).toBe(600);
  });

  it("estimates Sonnet and OpenAI-compatible models by normalized model id", () => {
    expect(
      resolveModelCostCents({
        billingType: "subscription_included",
        provider: "claude-bridge",
        model: "claude-sonnet-5-5",
        inputTokens: 1_000_000,
        cachedInputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(1210);
    expect(
      resolveModelCostCents({
        billingType: "subscription_included",
        provider: "openai-codex",
        model: "openai-codex/gpt-5.5",
        inputTokens: 1_000_000,
        cachedInputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(3050);
  });

  it("leaves metered or unknown zero-cost models unpriced", () => {
    expect(
      resolveModelCostCents({
        billingType: "metered_api",
        provider: "clawrouter",
        model: "clawrouter/claude-opus-5-5-200k",
        inputTokens: 1_000_000,
        cachedInputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(0);
    expect(
      resolveModelCostCents({
        billingType: "subscription_included",
        provider: "local",
        model: "unknown-free-model",
        inputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(0);
  });
});

describe("resolveCostEventCostCents", () => {
  it("keeps non-zero reported cost cents", () => {
    expect(
      resolveCostEventCostCents({
        costCents: 174,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/claude-opus-5-5-200k",
        inputTokens: 1_000_000,
        outputTokens: 1_000_000,
      }),
    ).toBe(174);
  });

  it("fills zero subscription cost cents for known models", () => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/claude-opus-5-5-200k",
        inputTokens: 454,
        cachedInputTokens: 9_093_372,
        outputTokens: 138_628,
      }),
    ).toBe(459);
  });
});

describe("fleet model rate coverage (fork)", () => {
  const tokens = { inputTokens: 1_000_000, cachedInputTokens: 0, outputTokens: 1_000_000 };

  it.each([
    "clawrouter/claude-sonnet-5-5-200k",
    "clawrouter/claude-haiku-5-5-100k",
    "clawrouter/gpt-5.6-terra",
    "clawrouter/gpt-5.6-sol",
  ])("estimates non-zero subscription cost for %s", (model) => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model,
        ...tokens,
      }),
    ).toBeGreaterThan(0);
  });

  it("prices each gpt-5.6 variant at its own published tier", () => {
    // luna < terra < sol; a single shared rate over-bills the cheaper tiers.
    const cost = (model: string) =>
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model,
        inputTokens: 1_000_000,
        cachedInputTokens: 0,
        outputTokens: 1_000_000,
      });
    expect(cost("clawrouter/gpt-5.6-luna")).toBe(700);
    expect(cost("clawrouter/gpt-5.6-terra")).toBe(1400);
    expect(cost("clawrouter/gpt-5.6-sol")).toBe(3500);
    expect(cost("clawrouter/gpt-5.6-terra-pro")).toBe(1400);
  });

  it.each([
    ["clawrouter/gpt-6-sol-200k", 140],
    ["clawrouter/gpt-6-luna-200k", 7],
    ["clawrouter/claude-opus-5-5-200k", 280],
    ["clawrouter/claude-sonnet-5-5-200k", 140],
    ["clawrouter/claude-haiku-5-5-100k", 7],
  ])("prices a short-context request for %s", (model, expectedCostCents) => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model,
        inputTokens: 200_000,
        cachedInputTokens: 0,
        outputTokens: 100_000,
      }),
    ).toBe(expectedCostCents);
  });

  it.each([
    ["clawrouter/gpt-6-sol-200k", 20, 250],
    ["clawrouter/gpt-6-luna-200k", 1, 13],
    ["clawrouter/claude-opus-5-5-200k", 20, 800],
    ["clawrouter/claude-sonnet-5-5-200k", 10, 400],
    ["clawrouter/claude-haiku-5-5-100k", 1, 20],
  ])("prices cached reads and cache writes for %s", (model, cachedCostCents, writeCostCents) => {
    const estimate = (cachedInputTokens: number, cacheCreationInputTokens: number) =>
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model,
        inputTokens: 0,
        cachedInputTokens,
        cacheCreationInputTokens,
        outputTokens: 0,
      });
    expect(estimate(1_000_000, 0)).toBe(cachedCostCents);
    expect(estimate(0, 1_000_000)).toBe(writeCostCents);
  });

  it("pins GPT-6 and Claude 5.5 fallback pricing to official sources", () => {
    expect(CLAWROUTER_GPT_6_SOL_PRICING).toMatchObject({
      pricingRef: "openai-gpt-6-sol-standard-2026-09-22",
      effectiveAt: "2026-09-22",
      rates: {
        inputMicrosPerMillion: 2_000_000,
        cachedInputMicrosPerMillion: 200_000,
        outputMicrosPerMillion: 10_000_000,
        cacheWriteMultiplier: 1.25,
      },
    });
    expect(CLAWROUTER_GPT_6_LUNA_PRICING).toMatchObject({
      pricingRef: "openai-gpt-6-luna-standard-2026-09-22",
      effectiveAt: "2026-09-22",
      rates: {
        inputMicrosPerMillion: 100_000,
        cachedInputMicrosPerMillion: 10_000,
        outputMicrosPerMillion: 500_000,
        cacheWriteMultiplier: 1.25,
      },
    });
    expect(CLAWROUTER_CLAUDE_OPUS_5_5_PRICING).toMatchObject({
      pricingRef: "anthropic-claude-opus-5-5-standard-2026-09-22",
      effectiveAt: "2026-09-22",
      rates: {
        inputMicrosPerMillion: 4_000_000,
        cachedInputMicrosPerMillion: 200_000,
        outputMicrosPerMillion: 20_000_000,
        cacheWriteMultiplier: 2,
      },
    });
    expect(CLAWROUTER_CLAUDE_SONNET_5_5_PRICING).toMatchObject({
      pricingRef: "anthropic-claude-sonnet-5-5-standard-2026-10-07",
      effectiveAt: "2026-10-07",
      rates: {
        inputMicrosPerMillion: 2_000_000,
        cachedInputMicrosPerMillion: 100_000,
        outputMicrosPerMillion: 10_000_000,
        cacheWriteMultiplier: 2,
      },
    });
    expect(CLAWROUTER_CLAUDE_HAIKU_5_5_PRICING).toMatchObject({
      pricingRef: "anthropic-claude-haiku-5-5-standard-2026-10-07",
      effectiveAt: "2026-10-07",
      rates: {
        inputMicrosPerMillion: 100_000,
        cachedInputMicrosPerMillion: 10_000,
        outputMicrosPerMillion: 500_000,
        cacheWriteMultiplier: 2,
      },
    });
  });

  it("pins the Terra fallback to the official July 30, 2026 pricing", () => {
    expect(CLAWROUTER_GPT_5_6_TERRA_PRICING).toMatchObject({
      pricingRef: "openai-gpt-5.6-terra-standard-2026-07-30",
      effectiveAt: "2026-07-30",
      rates: {
        inputMicrosPerMillion: 2_000_000,
        cachedInputMicrosPerMillion: 200_000,
        outputMicrosPerMillion: 12_000_000,
        cacheWriteMultiplier: 1.25,
      },
    });
    expect(CLAWROUTER_GPT_5_6_TERRA_PRICING.sources).toEqual([
      "https://developers.openai.com/api/docs/models/gpt-5.6-terra/",
      "https://developers.openai.com/api/docs/pricing/",
    ]);
  });

  it("prices one million cached Terra input tokens at 20 cents", () => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/gpt-5.6-terra",
        inputTokens: 0,
        cachedInputTokens: 1_000_000,
        outputTokens: 0,
      }),
    ).toBe(20);
  });

  it("prices one million Terra cache-write tokens at 250 cents", () => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "subscription_included",
        provider: "clawrouter",
        model: "clawrouter/gpt-5.6-terra",
        inputTokens: 0,
        cacheCreationInputTokens: 1_000_000,
        outputTokens: 0,
      }),
    ).toBe(250);
  });

  it("prices uncached input for gpt-5.6 instead of netting it against cached tokens", () => {
    // clawrouter reports cached tokens separately; netting them out would zero the
    // uncached input whenever cached > input, which is the common case.
    const withInput = resolveCostEventCostCents({
      costCents: 0,
      billingType: "subscription_included",
      provider: "clawrouter",
      model: "clawrouter/gpt-5.6-terra",
      inputTokens: 200_000,
      cachedInputTokens: 1_000_000,
      outputTokens: 0,
    });
    const withoutInput = resolveCostEventCostCents({
      costCents: 0,
      billingType: "subscription_included",
      provider: "clawrouter",
      model: "clawrouter/gpt-5.6-terra",
      inputTokens: 0,
      cachedInputTokens: 1_000_000,
      outputTokens: 0,
    });
    expect(withInput).toBeGreaterThan(withoutInput);
  });

  it("still records zero when the billing type is unknown", () => {
    expect(
      resolveCostEventCostCents({
        costCents: 0,
        billingType: "unknown",
        provider: "clawrouter",
        model: "clawrouter/gpt-5.6-terra",
        ...tokens,
      }),
    ).toBe(0);
  });
});

describe("cache-write pricing", () => {
  const claudeBase = {
    costUsd: 0,
    billingType: "subscription_included" as const,
    provider: "clawrouter",
    model: "clawrouter/claude-sonnet-5-5",
    inputTokens: 0,
    cachedInputTokens: 0,
    outputTokens: 0,
  };

  it("bills Anthropic cache writes at the 1h (2x input) premium", () => {
    // 1M cache-write tokens on Sonnet 5.5: $2/1M input x 2 = $4 = 400 cents.
    expect(
      resolveModelCostCents({ ...claudeBase, cacheCreationInputTokens: 1_000_000 }),
    ).toBe(400);
  });

  it("prices a cache write above the same volume of fresh input", () => {
    const write = resolveModelCostCents({
      ...claudeBase,
      cacheCreationInputTokens: 1_000_000,
    });
    const fresh = resolveModelCostCents({ ...claudeBase, inputTokens: 1_000_000 });
    const read = resolveModelCostCents({ ...claudeBase, cachedInputTokens: 1_000_000 });
    expect(write).toBeGreaterThan(fresh);
    expect(fresh).toBeGreaterThan(read);
  });

  it("charges nothing for cache writes on the OpenAI lane", () => {
    expect(
      resolveModelCostCents({
        ...claudeBase,
        model: "clawrouter/gpt-5.6-sol",
        cacheCreationInputTokens: 1_000_000,
      }),
    ).toBe(0);
  });
});

describe("cached-token input semantics", () => {
  const base = {
    costUsd: 0,
    billingType: "subscription_included" as const,
    provider: "clawrouter",
    model: "clawrouter/gpt-5.5",
    inputTokens: 1_000_000,
    cachedInputTokens: 400_000,
    outputTokens: 0,
  };

  it("lets a source declare that input excludes cached reads", () => {
    // gpt-5.5's table entry assumes direct-OpenAI semantics (cached folded into
    // input) and nets the cached count out. The OpenClaw gateway reports them
    // separately, so netting out would discount 400k tokens that were never
    // counted: $5/1M x 1M + $0.5/1M x 400k = $5.20, not $3.20.
    expect(resolveModelCostCents({ ...base, cachedTokensIncludedInInput: false })).toBe(520);
  });

  it("still nets cached tokens out when the source bundles them", () => {
    expect(resolveModelCostCents({ ...base, cachedTokensIncludedInInput: true })).toBe(320);
  });

  it("does not bill a bundled cache write twice on a cache-write-priced model", () => {
    // Claude models carry a cache-write multiplier. A caller declaring the
    // bundled shape means input already contains both cache buckets, so a
    // write must be priced once at the write rate -- not also at the input rate.
    //
    // 1M input total = 600k true input + 200k cached read + 200k cache write.
    // $2/1M x 600k + $0.10/1M x 200k + $4/1M x 200k = $1.20 + $0.02 + $0.80 = $2.02.
    const cost = resolveModelCostCents({
      ...base,
      model: "clawrouter/claude-sonnet-5-5",
      inputTokens: 1_000_000,
      cachedInputTokens: 200_000,
      cacheCreationInputTokens: 200_000,
      cachedTokensIncludedInInput: true,
    });
    // Without subtracting the write bucket the 200k would also be billed at the
    // input rate, inflating this to 242.
    expect(cost).toBe(202);
  });
});
