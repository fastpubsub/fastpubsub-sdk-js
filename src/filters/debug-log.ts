import { utf8Decode } from "../bytes.js";
import { FilterError } from "../errors.js";
import type { Filter, FilterInboundResult, RouteContext } from "./core.js";

/**
 * Debug log filter options.
 */
export interface DebugLogOptions {
  readonly inbound?: boolean;
  readonly outbound?: boolean;
  readonly writeHex?: boolean;
  readonly formatJson?: boolean;
}

/**
 * Custom debug log writer function.
 *
 * In a browser, pass a writer to send records to the console or UI.
 */
export type DebugLogWriter = (record: string) => void | Promise<void>;

/**
 * `DebugLogFilter` constructor options.
 */
export interface DebugLogFilterInit {
  readonly path?: string;
  readonly options?: DebugLogOptions;
  readonly writer?: DebugLogWriter;
}

/**
 * Pass-through filter that writes readable payload logs.
 *
 * The filter does not change the payload. It is only for debugging and diagnostics.
 * Do not put it on a hot production path without a clear reason.
 *
 * @example
 * ```ts
 * const client = await createWebSocket("globaltest", "AT_token")
 *   .addFilter("tenant_1", "public.", DebugLogFilter.withOptions("debug.log", {
 *     inbound: true,
 *     outbound: true,
 *     writeHex: true
 *   }))
 *   .build();
 * ```
 *
 * @example
 * ```ts
 * const filter = new DebugLogFilter({
 *   writer: (record) => console.debug(record)
 * });
 * ```
 */
export class DebugLogFilter implements Filter {
  readonly path: string | undefined;
  readonly options: Required<DebugLogOptions>;
  private readonly writer: DebugLogWriter | undefined;

  constructor(init: string | DebugLogFilterInit) {
    if (typeof init === "string") {
      this.path = init;
      this.options = defaultDebugLogOptions();
      this.writer = undefined;
      return;
    }
    this.path = init.path;
    this.options = { ...defaultDebugLogOptions(), ...init.options };
    this.writer = init.writer;
  }

  /**
   * Creates a filter that writes to a Node.js file.
   */
  static withOptions(path: string, options: DebugLogOptions): DebugLogFilter {
    return new DebugLogFilter({ path, options });
  }

  async outbound(ctx: RouteContext, payload: Uint8Array): Promise<Uint8Array[]> {
    if (this.options.outbound) {
      await this.writeMessage("outbound", ctx, payload);
    }
    return [payload];
  }

  async inbound(ctx: RouteContext, payload: Uint8Array): Promise<FilterInboundResult> {
    if (this.options.inbound) {
      await this.writeMessage("inbound", ctx, payload);
    }
    return { payloads: [payload], messages: [] };
  }

  private async writeMessage(direction: "inbound" | "outbound", ctx: RouteContext, payload: Uint8Array): Promise<void> {
    const text = payloadToText(payload, this.options.formatJson);
    let record = "";
    record += "---\n";
    record += `time_ms=${Date.now()}\n`;
    record += `direction=${direction}\n`;
    record += `tenant=${ctx.tenant}\n`;
    record += `channel=${ctx.channel}\n`;
    record += `bytes=${payload.length}\n`;
    record += `format=${text.format}\n`;
    record += "payload_start\n";
    record += text.body;
    if (!record.endsWith("\n")) {
      record += "\n";
    }
    record += "payload_end\n";
    if (this.options.writeHex && text.format !== "hex") {
      record += `hex=${bytesToHex(payload)}\n`;
    }

    if (this.writer) {
      await this.writer(record);
      return;
    }
    if (!this.path) {
      console.debug(record);
      return;
    }
    await appendFile(this.path, record);
  }
}

function defaultDebugLogOptions(): Required<DebugLogOptions> {
  return { inbound: true, outbound: true, writeHex: false, formatJson: true };
}

function payloadToText(payload: Uint8Array, formatJson: boolean): { format: string; body: string } {
  try {
    const body = utf8Decode(payload);
    if (formatJson) {
      try {
        return { format: "json", body: JSON.stringify(JSON.parse(body), null, 2) };
      } catch {
        // This is not JSON. Write it as plain UTF-8 text.
      }
    }
    return { format: "utf8", body };
  } catch {
    return { format: "hex", body: bytesToHex(payload) };
  }
}

function bytesToHex(payload: Uint8Array): string {
  let out = "";
  for (const byte of payload) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

async function appendFile(path: string, record: string): Promise<void> {
  try {
    const fs = await import("node:fs/promises");
    await fs.appendFile(path, record);
  } catch (error) {
    throw new FilterError("debug_log_failed", error instanceof Error ? error.message : "failed to write debug log");
  }
}
