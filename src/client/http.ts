import { ApiError } from "../errors.js";

export interface HttpClientConfig {
  readonly fetchImpl?: typeof fetch;
  readonly timeoutMs?: number;
}

export interface ParsedProxy {
  readonly url: string;
  readonly username?: string;
  readonly password?: string;
}

/**
 * Builds a URL from API base and path.
 */
export function apiUrl(apiBase: string, path: string): string {
  const base = apiBase.endsWith("/") ? apiBase : `${apiBase}/`;
  return new URL(path.replace(/^\/+/, ""), base).toString();
}

/**
 * Runs fetch with a timeout.
 */
export async function fetchWithTimeout(
  url: string,
  init: RequestInit = {},
  config: HttpClientConfig = {},
  defaultTimeoutMs = 5000
): Promise<Response> {
  const fetchImpl = config.fetchImpl ?? globalThis.fetch;
  if (!fetchImpl) {
    throw new ApiError("fetch_missing", "fetch is not available in this runtime");
  }
  const controller = new AbortController();
  const externalSignal = init.signal;
  const abortFromCaller = () => controller.abort();
  if (externalSignal?.aborted) {
    controller.abort();
  } else {
    externalSignal?.addEventListener("abort", abortFromCaller, { once: true });
  }
  const timeout = setTimeout(() => controller.abort(), config.timeoutMs ?? defaultTimeoutMs);
  try {
    return await fetchImpl(url, { ...init, signal: controller.signal });
  } catch (error) {
    throw new ApiError("network_error", error instanceof Error ? error.message : String(error));
  } finally {
    clearTimeout(timeout);
    externalSignal?.removeEventListener("abort", abortFromCaller);
  }
}

/**
 * Reads a response body as text and checks status.
 */
export async function expectOkText(response: Response): Promise<string> {
  const body = await response.text();
  if (!response.ok) {
    throw new ApiError("unexpected_status", `HTTP ${response.status}: ${body}`);
  }
  return body;
}
