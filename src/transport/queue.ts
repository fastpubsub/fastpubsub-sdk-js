/**
 * Small async queue for subscription messages.
 *
 * `subscribe` returns this queue. You can read one message with `recv()`
 * or use `for await`.
 *
 * @example
 * ```ts
 * const queue = await client.subscribe("tenant_1", "public.#");
 *
 * for await (const message of queue) {
 *   console.log(message.channel, message.payload);
 * }
 * ```
 */
export class AsyncQueue<T> implements AsyncIterable<T> {
  private readonly capacity: number;
  private readonly items: T[];
  private readonly waiters: Array<(value: IteratorResult<T>) => void>;
  private closed: boolean;

  constructor(capacity = 256) {
    this.capacity = Math.max(1, capacity);
    this.items = [];
    this.waiters = [];
    this.closed = false;
  }

  /**
   * Adds an item to the queue.
   *
   * Returns `false` when the queue is closed or full.
   */
  push(item: T): boolean {
    if (this.closed) {
      return false;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: item, done: false });
      return true;
    }
    if (this.items.length >= this.capacity) {
      return false;
    }
    this.items.push(item);
    return true;
  }

  /**
   * Reads one item without waiting.
   */
  tryRecv(): T | undefined {
    return this.items.shift();
  }

  /**
   * Waits for one item.
   */
  recv(): Promise<T | undefined> {
    const item = this.items.shift();
    if (item !== undefined) {
      return Promise.resolve(item);
    }
    if (this.closed) {
      return Promise.resolve(undefined);
    }
    return new Promise((resolve) => {
      this.waiters.push((result) => {
        resolve(result.done ? undefined : result.value);
      });
    });
  }

  /**
   * Closes the queue and wakes all readers.
   */
  close(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift();
      waiter?.({ value: undefined as T, done: true });
    }
  }

  /**
   * Returns the current number of items in the queue.
   */
  len(): number {
    return this.items.length;
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    while (true) {
      const item = await this.recv();
      if (item === undefined) {
        break;
      }
      yield item;
    }
  }
}
