import { centsToUsd, unitsToCents, usdToUnits } from "@paperclipai/shared";
import type { AdapterUsageCheckpoint } from "@paperclipai/adapter-utils";

type RateCard = {
  /** USD per million tokens: input, cache read, one-hour cache write, output. */
  rates: readonly string[];
  version: string;
  /** Rates for every request whose prompt exceeds `thresholdTokens`. */
  longContext?: { thresholdTokens: number; rates: readonly string[] };
};

const RATE_CARDS: Record<string, RateCard> = {
  "claude-sonnet-5": { rates: ["2", "0.2", "4", "10"], version: "anthropic-standard-2026-10-07" },
  "claude-sonnet-5-5": { rates: ["2", "0.1", "4", "10"], version: "anthropic-standard-2026-10-07" },
  "claude-sonnet-5-6": { rates: ["2", "0.1", "4", "10"], version: "anthropic-standard-2026-12-25" },
  "claude-opus-5-5": { rates: ["4", "0.2", "8", "20"], version: "anthropic-standard-2026-10-12" },
  "claude-opus-5-6": { rates: ["4", "0.2", "8", "20"], version: "anthropic-standard-2026-12-25" },
  "claude-haiku-5-5": {
    rates: ["0.1", "0.01", "0.2", "0.5"],
    version: "anthropic-standard-2026-10-07",
    longContext: { thresholdTokens: 100_000, rates: ["0.5", "0.05", "1", "2.5"] },
  },
  "claude-fable-5-2": { rates: ["8", "0.2", "16", "40"], version: "anthropic-standard-2026-11-09" },
  "claude-mythos-5-2": { rates: ["8", "0.2", "16", "40"], version: "anthropic-standard-2026-11-09" },
};

/** A complete token receipt can receive an explicit estimate, never an invoice
 * claim. ACP aggregates cache writes without TTL; conservatively price them at
 * the documented one-hour rate rather than silently assume five-minute writes. */
export function priceAnthropicReceipt(receipt: AdapterUsageCheckpoint): AdapterUsageCheckpoint {
  const card = receipt.model && Object.hasOwn(RATE_CARDS, receipt.model) ? RATE_CARDS[receipt.model] : undefined;
  if (!receipt.complete || !receipt.usage || receipt.usageBasis !== "per_run"
    || receipt.provider !== "anthropic" || receipt.biller !== "anthropic"
    || !["api", "metered_api"].includes(receipt.billingType ?? "")
    || !card || receipt.usageByModel?.length
    || receipt.costUsd != null || receipt.costUsdExact != null || receipt.cacheAdjustedCostUsd != null
    || (receipt.pricingContext?.serviceTier && !["standard", "default"].includes(receipt.pricingContext.serviceTier))) return receipt;
  const usage = receipt.usage;
  if (usage.cacheWriteTokens === undefined || usage.cachedInputTokens === undefined) return receipt;
  const counts = [usage.inputTokens - usage.cacheWriteTokens, usage.cachedInputTokens, usage.cacheWriteTokens, usage.outputTokens];
  if (counts.some(count => !Number.isSafeInteger(count) || count < 0)) return receipt;
  // A per-run receipt cannot show each request's prompt size. Only a run whose
  // whole prompt total fits under the threshold provably stayed on base rates.
  const longContext = card.longContext && usage.inputTokens + usage.cachedInputTokens > card.longContext.thresholdTokens
    ? card.longContext : undefined;
  const rates = longContext?.rates ?? card.rates;
  const numerator = counts.reduce((total, count, index) => total + BigInt(count) * usdToUnits(rates[index]), 0n);
  return { ...receipt, costUsdExact: centsToUsd(unitsToCents((numerator + 500_000n) / 1_000_000n)), costStatus: "estimated",
    pricingProvenance: {
      source: "rate_card", version: card.version,
      evidence: "https://platform.claude.com/docs/en/about-claude/pricing; standard global API pricing assumed; cache-write TTL unavailable, one-hour upper rate used; not an invoice"
        + (longContext ? `; run prompt total exceeds ${longContext.thresholdTokens} tokens, long-context upper rates used` : "")
        + (receipt.pricingProvenance?.evidence ? `; ${receipt.pricingProvenance.evidence}` : ""),
      inputCentsPerMillion: (usdToUnits(rates[0]) / 10_000_000n).toString(),
      cachedInputCentsPerMillion: (usdToUnits(rates[1]) / 10_000_000n).toString(),
      cacheWriteCentsPerMillion: (usdToUnits(rates[2]) / 10_000_000n).toString(),
      outputCentsPerMillion: (usdToUnits(rates[3]) / 10_000_000n).toString(), serviceTier: "standard",
    },
  };
}
