export const MODEL_PRICING_VERSION = "provider-list-prices-2026-09-22-gpt6-opus55" as const;

interface TokenRatesUsdPerMillion {
  input: number;
  cachedInput: number;
  output: number;
}

// Versioned OpenAI API list prices, not the customer's actual invoice or Codex-plan debit.
// Source: https://developers.openai.com/api/docs/models
const RATES: Readonly<Record<string, TokenRatesUsdPerMillion>> = Object.freeze({
  "gpt-5.4-mini": { input: 0.75, cachedInput: 0.075, output: 4.5 },
  "gpt-5.5": { input: 5, cachedInput: 0.5, output: 30 },
  "gpt-5.6-sol": { input: 5, cachedInput: 0.5, output: 30 },
  "gpt-5.6-terra": { input: 2, cachedInput: 0.2, output: 12 },
  "gpt-5.6-luna": { input: 0.2, cachedInput: 0.02, output: 1.2 },
  "gpt-6-sol": { input: 2, cachedInput: 0.2, output: 10 },
  "gpt-6-sol-200k": { input: 2, cachedInput: 0.2, output: 10 },
  "clawrouter/gpt-6-sol-200k": { input: 2, cachedInput: 0.2, output: 10 },
  "gpt-6-luna": { input: 0.1, cachedInput: 0.01, output: 0.5 },
  "gpt-6-luna-200k": { input: 0.1, cachedInput: 0.01, output: 0.5 },
  "clawrouter/gpt-6-luna-200k": { input: 0.1, cachedInput: 0.01, output: 0.5 },
  "claude-opus-5-5": { input: 4, cachedInput: 0.2, output: 20 },
  "claude-opus-5-5-200k": { input: 4, cachedInput: 0.2, output: 20 },
  "clawrouter/claude-opus-5-5-200k": { input: 4, cachedInput: 0.2, output: 20 },
  // Qualified Anthropic direct profile. Actual invoice discounts are intentionally excluded.
  "claude-sonnet-5": { input: 2, cachedInput: 0.2, output: 10 },
  // Amazon Bedrock global cross-region list price for Claude Sonnet 4.6.
  "global.anthropic.claude-sonnet-4-6": { input: 3, cachedInput: 0.3, output: 15 },
  // Anthropic list price, https://platform.claude.com/docs/en/about-claude/pricing (2026-12-20).
  "claude-sonnet-5-5": { input: 2, cachedInput: 0.1, output: 10 },
  "claude-sonnet-5-6": { input: 2, cachedInput: 0.1, output: 10 },
  "claude-opus-5-6": { input: 4, cachedInput: 0.2, output: 20 },
  "claude-opus-5-6-200k": { input: 4, cachedInput: 0.2, output: 20 },
  "clawrouter/claude-opus-5-6-200k": { input: 4, cachedInput: 0.2, output: 20 },
  // Assumes Bedrock global matches the Anthropic list price, as it did for Sonnet 4.6;
  // regional endpoints carry a 10% premium and are not priced here.
  "global.anthropic.claude-sonnet-5-5": { input: 2, cachedInput: 0.1, output: 10 },
  // OpenRouter catalog snapshot: https://openrouter.ai/api/v1/models (2026-09-07).
  // Routing can change the invoice rate; callers retain provider-reported cost too.
  "openrouter/anthropic/claude-sonnet-5": { input: 2, cachedInput: 0.2, output: 10 },
  "openrouter/qwen/qwen3.8-max-0902": { input: 2, cachedInput: 0.25, output: 6 },
  "openrouter/google/gemini-3.8-flash": { input: 0.75, cachedInput: 0.075, output: 3.75 },
  "openrouter/z-ai/glm-5.3": { input: 1.4, cachedInput: 0.14, output: 4.4 },
  "openrouter/deepseek/deepseek-v4-flash-0731": { input: 0.14, cachedInput: 0.028, output: 0.28 },
  "openrouter/openai/gpt-6-astra": { input: 10, cachedInput: 1, output: 50 },
});

export interface EstimatedModelCost {
  estimatedCostNanodollars: number;
  pricingVersion: typeof MODEL_PRICING_VERSION;
  ratesUsdPerMillionTokens: TokenRatesUsdPerMillion;
}

export function estimateModelCostNanodollars(
  model: string,
  usage: { inputTokens: number; cachedInputTokens: number; outputTokens: number },
): EstimatedModelCost {
  const rates = RATES[model];
  if (rates === undefined) throw new Error(`model pricing unavailable for ${model}`);
  const uncachedInput = Math.max(0, usage.inputTokens - usage.cachedInputTokens);
  const estimatedCostNanodollars = Math.round(
    uncachedInput * rates.input * 1_000
      + usage.cachedInputTokens * rates.cachedInput * 1_000
      + usage.outputTokens * rates.output * 1_000,
  );
  return { estimatedCostNanodollars, pricingVersion: MODEL_PRICING_VERSION, ratesUsdPerMillionTokens: { ...rates } };
}
