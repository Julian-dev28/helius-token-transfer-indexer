import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AbortError, HttpError, NonRetryableError, RateLimiter, withRetry, sleep } from '../../src/retry.js';

describe('withRetry', () => {
  it('returns the result on first success without retrying', async () => {
    const fn = vi.fn().mockResolvedValue('ok');
    const result = await withRetry(fn, { sleep: async () => {} });
    expect(result).toBe('ok');
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('retries a 429 HttpError and eventually succeeds', async () => {
    const fn = vi
      .fn()
      .mockRejectedValueOnce(new HttpError('rate limited', 429))
      .mockResolvedValueOnce('ok');
    const sleepCalls: number[] = [];
    const result = await withRetry(fn, {
      sleep: async (ms) => {
        sleepCalls.push(ms);
      },
      random: () => 0.5,
    });
    expect(result).toBe('ok');
    expect(fn).toHaveBeenCalledTimes(2);
    expect(sleepCalls).toHaveLength(1);
  });

  it('retries a 5xx HttpError', async () => {
    const fn = vi.fn().mockRejectedValueOnce(new HttpError('oops', 503)).mockResolvedValueOnce('ok');
    const result = await withRetry(fn, { sleep: async () => {} });
    expect(result).toBe('ok');
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it('does NOT retry a 4xx HttpError other than 429', async () => {
    const err = new HttpError('bad request', 400);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(withRetry(fn, { sleep: async () => {} })).rejects.toBe(err);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('404 is not retried', async () => {
    const err = new HttpError('not found', 404);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(withRetry(fn, { sleep: async () => {} })).rejects.toBe(err);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('a NonRetryableError is never retried, even though it is not an HttpError', async () => {
    const err = new NonRetryableError('bad params, will never succeed');
    const fn = vi.fn().mockRejectedValue(err);
    await expect(withRetry(fn, { maxAttempts: 5, sleep: async () => {} })).rejects.toBe(err);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('a plain (non-HttpError) network error IS retried -- treated as transient', async () => {
    const fn = vi
      .fn()
      .mockRejectedValueOnce(new TypeError('fetch failed'))
      .mockResolvedValueOnce('ok');
    const result = await withRetry(fn, { sleep: async () => {} });
    expect(result).toBe('ok');
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it('stops after maxAttempts and throws the last error', async () => {
    const err = new HttpError('still failing', 500);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(withRetry(fn, { maxAttempts: 3, sleep: async () => {} })).rejects.toBe(err);
    expect(fn).toHaveBeenCalledTimes(3);
  });

  it('maxAttempts=0 means the loop body never runs: fn is never called and the (unset) lastError is thrown', async () => {
    const fn = vi.fn();
    let caught: unknown = 'not thrown';
    try {
      await withRetry(fn, { maxAttempts: 0, sleep: async () => {} });
    } catch (err) {
      caught = err;
    }
    expect(fn).not.toHaveBeenCalled();
    expect(caught).toBeUndefined(); // lastError was never assigned
  });

  it('maxAttempts=1 means no retries at all, even for a retryable error', async () => {
    const err = new HttpError('x', 500);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(withRetry(fn, { maxAttempts: 1, sleep: async () => {} })).rejects.toBe(err);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('exponential growth: delay cap doubles each attempt up to maxDelayMs', async () => {
    const caps: number[] = [];
    const err = new HttpError('x', 500);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(
      withRetry(fn, {
        maxAttempts: 5,
        baseDelayMs: 100,
        maxDelayMs: 100_000,
        random: () => 1, // delay === cap exactly, so we can read the cap directly
        sleep: async (ms) => {
          caps.push(ms);
        },
      }),
    ).rejects.toBe(err);
    // attempt 0 -> cap 100, attempt 1 -> 200, attempt 2 -> 400, attempt 3 -> 800
    expect(caps).toEqual([100, 200, 400, 800]);
  });

  it('delay is capped at maxDelayMs once the exponential value exceeds it', async () => {
    const caps: number[] = [];
    const err = new HttpError('x', 500);
    const fn = vi.fn().mockRejectedValue(err);
    await expect(
      withRetry(fn, {
        maxAttempts: 6,
        baseDelayMs: 1000,
        maxDelayMs: 3000,
        random: () => 1,
        sleep: async (ms) => {
          caps.push(ms);
        },
      }),
    ).rejects.toBe(err);
    // 1000, 2000, 4000->capped 3000, 8000->capped 3000, 16000->capped 3000
    expect(caps).toEqual([1000, 2000, 3000, 3000, 3000]);
  });

  it('jitter: delay is always within [0, cap) across many random draws', async () => {
    const draws = [0, 0.1, 0.25, 0.5, 0.75, 0.999, 0.0001];
    for (const r of draws) {
      const seen: number[] = [];
      const err = new HttpError('x', 500);
      const fn = vi.fn().mockRejectedValueOnce(err).mockResolvedValueOnce('ok');
      await withRetry(fn, {
        baseDelayMs: 1000,
        maxDelayMs: 1000,
        random: () => r,
        sleep: async (ms) => {
          seen.push(ms);
        },
      });
      expect(seen[0]).toBeGreaterThanOrEqual(0);
      expect(seen[0]).toBeLessThanOrEqual(1000);
      expect(seen[0]).toBeCloseTo(r * 1000, 6);
    }
  });

  it('calls onRetry with attempt index and delay, but not on the final failed attempt', async () => {
    const err = new HttpError('x', 500);
    const fn = vi.fn().mockRejectedValue(err);
    const onRetry = vi.fn();
    await expect(withRetry(fn, { maxAttempts: 3, sleep: async () => {}, onRetry })).rejects.toBe(err);
    expect(onRetry).toHaveBeenCalledTimes(2); // attempts 0 and 1 retry; attempt 2 is final, no retry callback
    expect(onRetry.mock.calls[0]![0]).toMatchObject({ attempt: 0 });
    expect(onRetry.mock.calls[1]![0]).toMatchObject({ attempt: 1 });
  });

  it('abort via AbortSignal stops retrying with AbortError, without calling fn again', async () => {
    const controller = new AbortController();
    const err = new HttpError('x', 500);
    let calls = 0;
    const fn = vi.fn(async () => {
      calls += 1;
      if (calls === 1) {
        controller.abort('stop');
        throw err;
      }
      throw new Error('should not be called again');
    });
    await expect(
      withRetry(fn, { maxAttempts: 5, sleep: async () => {}, signal: controller.signal }),
    ).rejects.toBeInstanceOf(AbortError);
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('an already-aborted signal stops before the first attempt', async () => {
    const controller = new AbortController();
    controller.abort('pre-aborted');
    const fn = vi.fn();
    await expect(withRetry(fn, { signal: controller.signal })).rejects.toBeInstanceOf(AbortError);
    expect(fn).not.toHaveBeenCalled();
  });

  it('AbortError carries the original Error reason\'s message when the reason is an Error', async () => {
    const controller = new AbortController();
    controller.abort(new Error('upstream said stop'));
    const fn = vi.fn();
    await expect(withRetry(fn, { signal: controller.signal })).rejects.toThrow('upstream said stop');
  });

  it('AbortError falls back to a generic message when the reason is not an Error', async () => {
    const controller = new AbortController();
    controller.abort('a plain string reason');
    const fn = vi.fn();
    await expect(withRetry(fn, { signal: controller.signal })).rejects.toThrow('retry aborted');
  });

  it('real sleep() with fake timers actually waits approximately the requested duration', async () => {
    vi.useFakeTimers();
    try {
      let resolved = false;
      const p = sleep(1000).then(() => {
        resolved = true;
      });
      await vi.advanceTimersByTimeAsync(500);
      expect(resolved).toBe(false);
      await vi.advanceTimersByTimeAsync(600);
      await p;
      expect(resolved).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('end-to-end with real fake-timer sleep: default withRetry() backs off and succeeds', async () => {
    vi.useFakeTimers();
    try {
      const err = new HttpError('x', 429);
      const fn = vi.fn().mockRejectedValueOnce(err).mockResolvedValueOnce('ok');
      const promise = withRetry(fn, { baseDelayMs: 250, maxDelayMs: 15_000 });
      await vi.advanceTimersByTimeAsync(250);
      const result = await promise;
      expect(result).toBe('ok');
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('RateLimiter', () => {
  it('allows up to `capacity` requests immediately with no sleep', async () => {
    let now = 0;
    const sleepFn = vi.fn(async () => {});
    const limiter = new RateLimiter(3, { now: () => now, sleep: sleepFn });
    await limiter.acquire();
    await limiter.acquire();
    await limiter.acquire();
    expect(sleepFn).not.toHaveBeenCalled();
  });

  it('blocks and sleeps once capacity is exhausted, then proceeds after the clock advances', async () => {
    let now = 0;
    const sleeps: number[] = [];
    const clock = {
      now: () => now,
      sleep: vi.fn(async (ms: number) => {
        sleeps.push(ms);
        now += ms; // simulate time actually passing while "asleep"
      }),
    };
    const limiter = new RateLimiter(2, clock); // 2 req/s => refill 1 token per 500ms
    await limiter.acquire();
    await limiter.acquire();
    // third call: 0 tokens left, must wait for a refill
    await limiter.acquire();
    expect(clock.sleep).toHaveBeenCalledTimes(1);
    expect(sleeps[0]).toBeCloseTo(500, 0);
  });

  it('refills over time: after waiting a full second, capacity tokens are available again', async () => {
    let now = 0;
    const limiter = new RateLimiter(5, { now: () => now, sleep: async () => {} });
    for (let i = 0; i < 5; i++) await limiter.acquire();
    now += 1000; // one full second later, refill to capacity
    for (let i = 0; i < 5; i++) await limiter.acquire(); // should not block
  });

  it('constructor defaults to the real clock when none is injected (no crash, basic acquire works)', async () => {
    const limiter = new RateLimiter(50);
    await limiter.acquire();
  });

  it('requestsPerSecond < 1 is floored to a capacity of at least 1', async () => {
    let now = 0;
    const limiter = new RateLimiter(0, { now: () => now, sleep: async () => {} });
    await limiter.acquire(); // must not throw / hang forever on a zero-capacity bucket
  });
});
