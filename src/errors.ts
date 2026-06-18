/**
 * Base SDK error.
 *
 * The code is stable enough for simple checks in user code.
 */
export class FastPubSubError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = new.target.name;
    this.code = code;
  }
}

/**
 * Error from HTTP helper calls.
 */
export class ApiError extends FastPubSubError {
  constructor(code: string, message: string) {
    super(code, message);
  }
}

/**
 * Error from edge discovery.
 */
export class DiscoveryError extends FastPubSubError {
  constructor(code: string, message: string) {
    super(code, message);
  }
}

/**
 * Error while building a client.
 */
export class BuildError extends FastPubSubError {
  constructor(message: string) {
    super("build_error", message);
  }
}

/**
 * Error from publish calls.
 */
export class PublishError extends FastPubSubError {
  constructor(message: string) {
    super("publish_error", message);
  }
}

/**
 * Error from the transport layer.
 */
export class TransportError extends FastPubSubError {
  constructor(code: string, message: string) {
    super(code, message);
  }
}

/**
 * Error from filters.
 */
export class FilterError extends FastPubSubError {
  constructor(code: string, message: string) {
    super(code, message);
  }
}

/**
 * Error from metadata encoding.
 */
export class MetaEncodeError extends FastPubSubError {
  constructor(message: string) {
    super("meta_encode_error", message);
  }
}

/**
 * Error from metadata decoding.
 */
export class MetaDecodeError extends FastPubSubError {
  constructor(message: string) {
    super("meta_decode_error", message);
  }
}

/**
 * Error from latest state sync helpers.
 */
export class StateSyncError extends FastPubSubError {
  constructor(message: string) {
    super("state_sync_error", message);
  }
}
