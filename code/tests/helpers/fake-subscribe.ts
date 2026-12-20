// A controllable stand-in for `helius-laserstream`'s `subscribe()`, matching
// its real signature (SubscribeFn in src/streaming-consumer.ts) so it can be
// injected via StreamingConsumerOptions.subscribeFn. Lets tests drive the
// consumer's onData/onError callbacks directly -- emitting updates, forcing
// errors, inspecting exactly what config/request was built -- without a
// network connection.
import type { LaserstreamConfig, StreamHandle, SubscribeRequest, SubscribeUpdate } from 'helius-laserstream';
import type { SubscribeFn } from '../../src/streaming-consumer.js';

export class FakeLaserStream {
  capturedConfig?: LaserstreamConfig;
  capturedRequest?: SubscribeRequest;
  cancelled = false;
  writes: SubscribeRequest[] = [];

  private onData?: (update: SubscribeUpdate) => Promise<void> | void;
  private onErrorHandler?: (error: Error) => Promise<void> | void;

  /** Bind this as `options.subscribeFn` on startStreamingConsumer(). */
  subscribeFn: SubscribeFn = async (config, request, onData, onError) => {
    this.capturedConfig = config;
    this.capturedRequest = request;
    this.onData = onData;
    this.onErrorHandler = onError;
    const handle: StreamHandle = {
      id: 'fake-stream',
      cancel: () => {
        this.cancelled = true;
      },
      write: async (req: SubscribeRequest) => {
        this.writes.push(req);
      },
    };
    return handle;
  };

  /** Delivers one update to the consumer's onData handler and returns/throws exactly what that handler does -- the same promise shape the real SDK would await. */
  async emit(update: SubscribeUpdate): Promise<void> {
    if (!this.onData) throw new Error('fake stream: subscribeFn has not been called yet');
    await this.onData(update);
  }

  /** Delivers an error to the consumer's onError handler, same contract as emit(). */
  async emitError(error: Error): Promise<void> {
    if (!this.onErrorHandler) throw new Error('fake stream: subscribeFn has not been called yet');
    await this.onErrorHandler(error);
  }
}
