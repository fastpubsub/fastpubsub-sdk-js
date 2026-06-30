import { ApiError, DiscoveryError } from "../errors.js";
import { apiUrl, expectOkText, fetchWithTimeout, type HttpClientConfig } from "./http.js";

export interface PingTiming {
  readonly apiBase: string;
  readonly durationMs: number;
}

export interface PingManyResult {
  readonly timings: PingTiming[];
}

export interface EdgeCandidate {
  readonly id: string;
  readonly apiBase: string;
  readonly wsEndpoint: string;
  readonly wtEndpoint?: string;
  readonly region?: string;
}

export interface SelectedEdge {
  readonly candidate: EdgeCandidate;
  readonly pingMs: number;
}

/**
 * Bounds for fast edge selection. Bootstrap should return candidates ordered by
 * its geographic hint, so probing four of them avoids waiting on a distant or
 * unhealthy edge without normally changing the selected region.
 */
export interface EdgeSelectionOptions {
  /** Maximum bootstrap candidates to probe. Default: 4. */
  readonly maxCandidates?: number;
  /** Timeout of each warm-up or measured edge /ping request. Default: 1000 ms. */
  readonly pingTimeoutMs?: number;
  /** Time to collect competing pings after the first measured success. Default: 200 ms. */
  readonly selectionWindowMs?: number;
}

const DEFAULT_MAX_CANDIDATES = 4;
const DEFAULT_PING_TIMEOUT_MS = 1000;
const DEFAULT_SELECTION_WINDOW_MS = 200;

/**
 * Bootstrap API URL.
 */
export function defaultBootstrapUrl(overlay: string): string {
  return `https://${overlay}.fastpubsub.workers.dev/`;
}

/**
 * Checks API availability without authorization.
 */
export async function ping(apiBase: string, config: HttpClientConfig = {}): Promise<void> {
  await pingWithOptions(apiBase, config, config.timeoutMs ?? 3000);
}

/**
 * Pings many API base URLs and returns up to three fastest successful results.
 * An unavailable edge no longer makes an otherwise healthy result fail.
 */
export async function pingMany(apiBases: readonly string[], config: HttpClientConfig = {}): Promise<PingManyResult> {
  const settled = await Promise.allSettled(
    apiBases.map(async (apiBase) => {
      const durationMs = await measureSecondPing(apiBase, config, config.timeoutMs ?? 3000);
      return { apiBase, durationMs };
    })
  );
  const timings = settled
    .filter((result): result is PromiseFulfilledResult<PingTiming> => result.status === "fulfilled")
    .map((result) => result.value)
    .sort((a, b) => a.durationMs - b.durationMs);
  if (timings.length === 0) {
    throw new DiscoveryError("no_reachable_edges", "no edge ping succeeded");
  }
  return { timings: timings.slice(0, 3) };
}

/**
 * Pings all API base URLs and returns the fastest one.
 */
export async function pingFastest(apiBases: readonly string[], config: HttpClientConfig = {}): Promise<PingTiming> {
  if (apiBases.length === 0) {
    throw new ApiError("unexpected_body", "no base URLs for ping");
  }
  const result = await pingMany(apiBases, config);
  const fastest = result.timings[0];
  if (!fastest) {
    throw new ApiError("unexpected_body", "no ping completed");
  }
  return fastest;
}

/**
 * Downloads edge candidates from bootstrap.
 */
export async function fetchEdgeCandidates(
  overlay: string,
  bootstrapUrl = defaultBootstrapUrl(overlay),
  config: HttpClientConfig = {}
): Promise<EdgeCandidate[]> {
  const response = await fetchWithTimeout(cacheBustedUrl(bootstrapUrl, "_fps_bootstrap"), getInit(), config, 5000);
  const body = await expectOkText(response);
  const parsed = JSON.parse(body) as { edges?: Array<string | { host?: string }> };
  const edges = parsed.edges ?? [];
  const candidates = edges.map((edge) => {
    const host = typeof edge === "string" ? edge : edge.host;
    if (!host) {
      throw new ApiError("unexpected_body", body);
    }
    return edgeCandidateFromHost(host);
  });
  if (candidates.length === 0) {
    throw new DiscoveryError("no_candidates", "no edge candidates");
  }
  return candidates;
}

/**
 * Selects the fastest available edge without waiting for every candidate's
 * timeout. Each candidate gets one warm-up ping, then the measured ping. After
 * the first measured success the SDK briefly collects competitors, then aborts
 * outstanding probes and chooses the fastest completed measurement.
 */
export async function selectFastestEdge(
  candidates: readonly EdgeCandidate[],
  config: HttpClientConfig = {},
  options: EdgeSelectionOptions = {}
): Promise<SelectedEdge> {
  if (candidates.length === 0) {
    throw new DiscoveryError("no_candidates", "no edge candidates");
  }
  const probeCandidates = candidates.slice(0, normalizeMaxCandidates(options.maxCandidates));
  const timings = await probeCandidatesWithinBudget(probeCandidates, config, options);
  const fastest = timings[0];
  if (!fastest) {
    throw new DiscoveryError("no_reachable_edges", "no edge ping succeeded");
  }
  const candidate = probeCandidates.find((item) => item.apiBase === fastest.apiBase);
  if (!candidate) {
    throw new DiscoveryError("candidate_not_found", "candidate not found after ping");
  }
  return { candidate, pingMs: fastest.durationMs };
}

async function probeCandidatesWithinBudget(
  candidates: readonly EdgeCandidate[],
  config: HttpClientConfig,
  options: EdgeSelectionOptions
): Promise<PingTiming[]> {
  const pingTimeoutMs = normalizePositiveMs(options.pingTimeoutMs, config.timeoutMs ?? DEFAULT_PING_TIMEOUT_MS);
  const selectionWindowMs = normalizeNonNegativeMs(options.selectionWindowMs, DEFAULT_SELECTION_WINDOW_MS);
  const controllers = candidates.map(() => new AbortController());
  const timings: PingTiming[] = [];

  return new Promise<PingTiming[]>((resolve, reject) => {
    let completed = 0;
    let finished = false;
    let selectionTimer: ReturnType<typeof setTimeout> | undefined;

    const finish = () => {
      if (finished) {
        return;
      }
      finished = true;
      if (selectionTimer !== undefined) {
        clearTimeout(selectionTimer);
      }
      for (const controller of controllers) {
        controller.abort();
      }
      timings.sort((a, b) => a.durationMs - b.durationMs);
      if (timings.length > 0) {
        resolve(timings);
      } else {
        reject(new DiscoveryError("no_reachable_edges", "no edge ping succeeded"));
      }
    };

    candidates.forEach((candidate, index) => {
      const controller = controllers[index];
      if (!controller) {
        return;
      }
      void measureSecondPing(candidate.apiBase, config, pingTimeoutMs, controller.signal)
        .then((durationMs) => {
          timings.push({ apiBase: candidate.apiBase, durationMs });
          if (timings.length === 1) {
            if (selectionWindowMs === 0) {
              finish();
            } else {
              selectionTimer = setTimeout(finish, selectionWindowMs);
            }
          }
        })
        .catch(() => {
          // One unhealthy edge is expected; only fail if every probe failed.
        })
        .finally(() => {
          completed += 1;
          if (completed === candidates.length) {
            finish();
          }
        });
    });
  });
}

async function measureSecondPing(
  apiBase: string,
  config: HttpClientConfig,
  timeoutMs: number,
  signal?: AbortSignal
): Promise<number> {
  await pingWithOptions(apiBase, config, timeoutMs, signal);
  const started = nowMs();
  await pingWithOptions(apiBase, config, timeoutMs, signal);
  return nowMs() - started;
}

async function pingWithOptions(
  apiBase: string,
  config: HttpClientConfig,
  timeoutMs: number,
  signal?: AbortSignal
): Promise<void> {
  const response = await fetchWithTimeout(pingUrl(apiBase), getInit(signal), { ...config, timeoutMs }, timeoutMs);
  const body = await expectOkText(response);
  if (body.trim() !== "pong") {
    throw new ApiError("unexpected_body", body);
  }
}

function pingUrl(apiBase: string): string {
  return cacheBustedUrl(apiUrl(apiBase, "ping"), "_fps_ping");
}

function cacheBustedUrl(input: string, paramName: string): string {
  const url = new URL(input);
  url.searchParams.set(paramName, `${Date.now()}-${Math.random().toString(36).slice(2)}`);
  return url.toString();
}

function getInit(signal?: AbortSignal): RequestInit {
  return {
    method: "GET",
    ...(signal ? { signal } : {})
  };
}

function edgeCandidateFromHost(rawHost: string): EdgeCandidate {
  const host = rawHost.trim().replace(/\/+$/, "");
  const idPart = host.split(".")[0] || host;
  return {
    id: `edge-${idPart}`,
    apiBase: `https://${host}`,
    wsEndpoint: `wss://${host}/ws`,
    wtEndpoint: `https://${host}/wt`,
    region: idPart.toUpperCase()
  };
}

function normalizeMaxCandidates(value: number | undefined): number {
  if (value === undefined) {
    return DEFAULT_MAX_CANDIDATES;
  }
  return Math.max(1, Math.floor(value));
}

function normalizePositiveMs(value: number | undefined, fallback: number): number {
  return value === undefined ? fallback : Math.max(1, Math.floor(value));
}

function normalizeNonNegativeMs(value: number | undefined, fallback: number): number {
  return value === undefined ? fallback : Math.max(0, Math.floor(value));
}

function nowMs(): number {
  return typeof performance !== "undefined" ? performance.now() : Date.now();
}

export const default_bootstrap_url = defaultBootstrapUrl;
export const ping_many = pingMany;
export const ping_fastest = pingFastest;
export const fetch_edge_candidates = fetchEdgeCandidates;
export const select_fastest_edge = selectFastestEdge;
