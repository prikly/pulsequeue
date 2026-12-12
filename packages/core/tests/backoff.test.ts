import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  canRetryJob,
  computeNextAttemptAt,
  computeRetryDelayMs,
  DEFAULT_RETRY_POLICY,
  resolveRetryPolicy,
} from "../src/backoff.js";

describe("PulseQueue retry & backoff engine", () => {
  it("resolves partial retry policies against safe defaults", () => {
    const policy = resolveRetryPolicy({ maxAttempts: 3 });
    assert.equal(policy.maxAttempts, 3);
    assert.equal(policy.baseDelayMs, DEFAULT_RETRY_POLICY.baseDelayMs);
    assert.equal(policy.strategy, "exponential_full_jitter");
  });

  it("rejects invalid retry policy bounds", () => {
    assert.throws(() => resolveRetryPolicy({ maxAttempts: 0 }), RangeError);
    assert.throws(() => resolveRetryPolicy({ baseDelayMs: 5000, maxDelayMs: 1000 }), RangeError);
  });

  it("checks retry budget accurately before DLQ promotion", () => {
    const policy = resolveRetryPolicy({ maxAttempts: 3 });
    assert.equal(canRetryJob(1, policy), true);
    assert.equal(canRetryJob(2, policy), true);
    assert.equal(canRetryJob(3, policy), false);
  });

  it("computes bounded exponential backoff with full jitter", () => {
    const policy = resolveRetryPolicy({
      baseDelayMs: 100,
      maxDelayMs: 1000,
      strategy: "exponential_full_jitter",
    });

    // Attempt 1 ceiling = 100ms, sample 0.5 -> 50ms
    assert.equal(computeRetryDelayMs(1, policy, () => 0.5), 50);
    // Attempt 3 ceiling = 400ms, sample 1.0 -> 400ms
    assert.equal(computeRetryDelayMs(3, policy, () => 1), 400);
    // Attempt 10 clamped at maxDelayMs = 1000ms
    assert.equal(computeRetryDelayMs(10, policy, () => 1), 1000);
  });

  it("supports fixed delay strategy and future timestamp calculation", () => {
    const policy = resolveRetryPolicy({
      baseDelayMs: 250,
      maxDelayMs: 1000,
      strategy: "fixed",
    });
    const now = new Date("2026-12-12T10:00:00.000Z");
    const next = computeNextAttemptAt(2, policy, now);
    assert.equal(next.toISOString(), "2026-12-12T10:00:00.250Z");
  });
});
