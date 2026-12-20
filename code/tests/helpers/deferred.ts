export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (err: unknown) => void;
}

export function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (err: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** True if `promise` has not settled after letting pending microtasks drain. Use to assert a handler is still awaiting a slow dependency (backpressure). */
export async function isPending(promise: Promise<unknown>): Promise<boolean> {
  const sentinel = Symbol('pending');
  const result = await Promise.race([promise.then(() => 'settled' as const).catch(() => 'settled' as const), Promise.resolve(sentinel)]);
  return result === sentinel;
}
