import type { SdkMessage } from "../metadata.js";
import type { AsyncQueue } from "../transport/queue.js";

/**
 * Reads a subscription and keeps only the latest message.
 */
export class LatestMessageReceiver {
  private lastValue?: SdkMessage;

  constructor(private readonly receiver: AsyncQueue<SdkMessage>) {}

  /**
   * Returns the inner queue.
   */
  intoInner(): AsyncQueue<SdkMessage> {
    return this.receiver;
  }

  /**
   * Waits for a new message and returns the latest one from the queue.
   */
  async recvLatest(): Promise<SdkMessage | undefined> {
    const first = await this.receiver.recv();
    if (!first) {
      return undefined;
    }
    return this.keepLatestFrom(first);
  }

  /**
   * Reads without waiting and returns the latest new message.
   */
  pollLatest(): SdkMessage | undefined {
    const first = this.receiver.tryRecv();
    if (!first) {
      return undefined;
    }
    return this.keepLatestFrom(first);
  }

  /**
   * Reads without waiting or returns the saved message.
   */
  pollLatestOrCached(): SdkMessage | undefined {
    return this.pollLatest() ?? this.lastValue;
  }

  /**
   * Returns the last saved message.
   */
  last(): SdkMessage | undefined {
    return this.lastValue;
  }

  private keepLatestFrom(first: SdkMessage): SdkMessage {
    let latest = first;
    while (true) {
      const message = this.receiver.tryRecv();
      if (!message) {
        break;
      }
      latest = message;
    }
    this.lastValue = latest;
    return latest;
  }
}
