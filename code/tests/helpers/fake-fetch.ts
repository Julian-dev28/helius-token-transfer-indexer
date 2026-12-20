// A scripted stand-in for the global `fetch`, for retry.ts/backfill-worker.ts
// integration tests that need to prove retry-on-429 behavior end to end
// without a network call. Node 22's global `Response` (undici) is used
// directly, so the fake responses behave exactly like real fetch() results
// (status, ok, json()).
export type FetchScriptEntry = Response | (() => Response) | Error;

export function sequencedFetch(responses: FetchScriptEntry[]): typeof fetch {
  let i = 0;
  const calls: unknown[] = [];
  const fn = (async (...args: Parameters<typeof fetch>) => {
    calls.push(args);
    if (i >= responses.length) {
      throw new Error(`sequencedFetch: no more responses scripted (call ${i + 1})`);
    }
    const entry = responses[i++]!;
    if (entry instanceof Error) throw entry;
    return typeof entry === 'function' ? entry() : entry;
  }) as typeof fetch & { calls: unknown[] };
  fn.calls = calls;
  return fn;
}

export function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}
