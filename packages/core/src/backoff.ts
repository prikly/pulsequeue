import type { RetryPolicy } from "./types.js";

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  maxAttempts: 5,
  baseDelayMs: 500,
  maxDelayMs: 60_000,
  strategy: "exponential_full_jitter",
};

/**
 * Resolves a partial retry policy against safe defaults and validates invariants.
 */
export function resolveRetryPolicy(partial?: Partial<RetryPolicy>): RetryPolicy {
  const merged: RetryPolicy = {
    ...DEFAULT_RETRY_POLICY,
    ...partial,
  };

  if (!Number.isInteger(merged.maxAttempts) || merged.maxAttempts < 1) {
    throw new RangeError("maxAttempts must be an integer >= 1");
  }
  if (merged.baseDelayMs < 0 || merged.maxDelayMs < 0) {
    throw new RangeError("Retry delays must be non-negative");
  }
  if (merged.maxDelayMs < merged.baseDelayMs) {
    throw new RangeError("maxDelayMs must be >= baseDelayMs");
  }

  return merged;
}

/**
 * Returns whether another execution attempt is permitted after `currentAttempt` fails.
 */
export function canRetryJob(currentAttempt: number, policy: RetryPolicy): boolean {
  if (!Number.isInteger(currentAttempt) || currentAttempt < 1) {
    throw new RangeError("currentAttempt must be an integer >= 1");
  }
  return currentAttempt < policy.maxAttempts;
}

/**
 * Computes the next retry delay in milliseconds.
 * Full-jitter exponential backoff distributes retries uniformly in [0, min(maxDelayMs, base * 2^(attempt - 1))]
 * to avoid synchronized retry storms across worker fleets.
 */
export function computeRetryDelayMs(
  attempt: number,
  policy: RetryPolicy,
  randomFn: () => number = Math.random
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new RangeError("attempt must be an integer >= 1");
  }

  if (policy.strategy === "fixed") {
    return Math.min(policy.baseDelayMs, policy.maxDelayMs);
  }

  const exponent = Math.min(attempt - 1, 30);
  const ceiling = Math.min(policy.maxDelayMs, policy.baseDelayMs * Math.pow(2, exponent));
  const sample = Math.min(1, Math.max(0, randomFn()));
  return Math.floor(sample * ceiling);
}

/**
 * Returns the UTC Date at which a retried job becomes eligible for pickup.
 */
export function computeNextAttemptAt(
  attempt: number,
  policy: RetryPolicy,
  now: Date = new Date(),
  randomFn: () => number = Math.random
): Date {
  const delayMs = computeRetryDelayMs(attempt, policy, randomFn);
  return new Date(now.getTime() + delayMs);
}
