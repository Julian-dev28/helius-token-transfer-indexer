/** Retryable HTTP-ish error carrying a status code, so callers can special-case 429 vs 5xx. */
export class HttpError extends Error {
  constructor(message: string, public readonly status: number) {
    super(message);
    this.name = 'HttpError';
  }
}

/**
 * Marks an error as definitely not worth retrying -- an application-level
 * rejection (bad params, "address not found") rather than a transport
 * failure. withRetry()'s default policy treats any non-HttpError as
 * transient and retries it, which is the right default for e.g. a thrown
 * TypeError from a flaky fetch, but wrong for an error a caller already
 * knows is permanent: retrying it just burns the rate-limit budget on a
 * request that will never succeed.
 */
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NonRetryableError';
  }
}

export interface RetryOptions {
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  /** Injectable for tests (fake timers) and for callers that want a custom delay strategy. Defaults to a real setTimeout-based sleep. */
  sleep?: (ms: number) => Promise<void>;
  /** Injectable source of randomness for jitter, so tests can assert exact delays instead of a range. Defaults to Math.random. */
  random?: () => number;
  /** Called once per retry (not on the final, non-retried failure) with the attempt index and the computed delay, so tests can observe backoff decisions without mocking timers. */
  onRetry?: (info: { attempt: number; delayMs: number; error: unknown }) => void;
  /** AbortSignal checked before each attempt and before each sleep; an already-aborted signal stops retrying immediately with the signal's reason. */
  signal?: AbortSignal;
}

export class AbortError extends Error {
  constructor(reason?: unknown) {
    super(reason instanceof Error ? reason.message : 'retry aborted');
    this.name = 'AbortError';
  }
}

/**
 * Exponential backoff with full jitter (AWS's recommended formula: a random
 * delay between 0 and the capped exponential value, not the exponential
 * value plus a small jitter on top). Full jitter avoids every worker in a
 * fleet retrying in lockstep after a shared rate-limit window resets, which
 * is exactly the failure mode N parallel backfill workers hitting the same
 * Helius rate limit would otherwise cause.
 */
export async function withRetry<T>(fn: () => Promise<T>, opts: RetryOptions = {}): Promise<T> {
  const maxAttempts = opts.maxAttempts ?? 6;
  const baseDelayMs = opts.baseDelayMs ?? 250;
  const maxDelayMs = opts.maxDelayMs ?? 15_000;
  const sleepFn = opts.sleep ?? sleep;
  const randomFn = opts.random ?? Math.random;
  const signal = opts.signal;

  const checkAborted = () => {
    if (signal?.aborted) throw new AbortError(signal.reason);
  };

  let lastError: unknown;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    checkAborted();
    try {
      return await fn();
    } catch (err) {
      lastError = err;
      const retryable = err instanceof HttpError
        ? err.status === 429 || err.status >= 500
        : !(err instanceof NonRetryableError);
      if (!retryable || attempt === maxAttempts - 1) throw err;

      const cap = Math.min(maxDelayMs, baseDelayMs * 2 ** attempt);
      const delayMs = randomFn() * cap;
      opts.onRetry?.({ attempt, delayMs, error: err });
      checkAborted();
      await sleepFn(delayMs);
    }
  }
  throw lastError;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Simple token-bucket limiter so one worker's request rate stays under a
 * known ceiling instead of relying on 429s + backoff as the only control.
 * Backoff handles the plan's rate limit being hit anyway (a neighboring
 * worker, a burst); this keeps a well-behaved worker from causing it.
 */
/** Clock injected into RateLimiter so tests can drive it with fake time instead of wall-clock sleeps. */
export interface Clock {
  now(): number;
  sleep(ms: number): Promise<void>;
}

const realClock: Clock = { now: () => Date.now(), sleep };

export class RateLimiter {
  private tokens: number;
  private readonly capacity: number;
  private readonly refillPerMs: number;
  private lastRefill: number;
  private readonly clock: Clock;

  constructor(requestsPerSecond: number, clock: Clock = realClock) {
    this.capacity = Math.max(1, requestsPerSecond);
    this.tokens = this.capacity;
    this.refillPerMs = requestsPerSecond / 1000;
    this.clock = clock;
    this.lastRefill = clock.now();
  }

  private refill(): void {
    const now = this.clock.now();
    const elapsed = now - this.lastRefill;
    this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.refillPerMs);
    this.lastRefill = now;
  }

  async acquire(): Promise<void> {
    for (;;) {
      this.refill();
      if (this.tokens >= 1) {
        this.tokens -= 1;
        return;
      }
      const deficit = 1 - this.tokens;
      await this.clock.sleep(deficit / this.refillPerMs);
    }
  }
}
