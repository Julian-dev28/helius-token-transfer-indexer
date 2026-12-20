import type { BackfillHttpClient, GetTransactionsForAddressResult } from '../../src/backfill-worker.js';

export interface QueueHttpClientCall {
  mint: string;
  paginationToken: string | null;
}

export interface QueueHttpClient extends BackfillHttpClient {
  calls: QueueHttpClientCall[];
}

/**
 * A BackfillHttpClient that hands out pre-scripted pages in order, one per
 * call, regardless of the pagination token it's asked for (tests build the
 * pages to already line up with what backfillMint() will pass). Throws if
 * asked for more pages than were scripted, which turns an accidental
 * infinite pagination loop in the code under test into a fast failure
 * instead of a hang.
 */
export function createQueueHttpClient(pages: GetTransactionsForAddressResult[]): QueueHttpClient {
  const calls: QueueHttpClientCall[] = [];
  let index = 0;
  return {
    calls,
    async fetchPage(mint, paginationToken) {
      calls.push({ mint, paginationToken });
      if (index >= pages.length) {
        throw new Error(`createQueueHttpClient: no more pages scripted (call ${index + 1})`);
      }
      return pages[index++]!;
    },
  };
}

/** One BackfillHttpClient per mint, each with its own page queue -- for "parallel per-mint workers don't interfere" tests. */
export function createPerMintQueueHttpClient(
  pagesByMint: Record<string, GetTransactionsForAddressResult[]>,
): (symbol: string, mint: string) => QueueHttpClient {
  const clients = new Map<string, QueueHttpClient>();
  return (_symbol: string, mint: string) => {
    let client = clients.get(mint);
    if (!client) {
      client = createQueueHttpClient(pagesByMint[mint] ?? []);
      clients.set(mint, client);
    }
    return client;
  };
}
