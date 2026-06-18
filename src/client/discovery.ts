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
 * Bootstrap API URL.
 */
export function defaultBootstrapUrl(overlay: string): string {
  return `https://${overlay}.fastpubsub.workers.dev/`;
}

/**
 * Checks API availability without authorization.
 */
export async function ping(apiBase: string, config: HttpClientConfig = {}): Promise<void> {
  const response = await fetchWithTimeout(apiUrl(apiBase, "ping"), { method: "GET" }, config, 3000);
  const body = await expectOkText(response);
  if (body.trim() !== "pong") {
    throw new ApiError("unexpected_body", body);
  }
}

/**
 * Pings many API base URLs and returns up to three fastest successful results.
 */
export async function pingMany(apiBases: readonly string[], config: HttpClientConfig = {}): Promise<PingManyResult> {
  const results = await Promise.all(
    apiBases.map(async (apiBase) => {
      const started = nowMs();
      await ping(apiBase, config);
      return { apiBase, durationMs: nowMs() - started };
    })
  );
  results.sort((a, b) => a.durationMs - b.durationMs);
  return { timings: results.slice(0, 3) };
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
  const response = await fetchWithTimeout(bootstrapUrl, { method: "GET" }, config, 5000);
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
 * Selects the fastest edge by REST ping.
 */
export async function selectFastestEdge(candidates: readonly EdgeCandidate[], config: HttpClientConfig = {}): Promise<SelectedEdge> {
  if (candidates.length === 0) {
    throw new DiscoveryError("no_candidates", "no edge candidates");
  }
  const fastest = await pingFastest(
    candidates.map((candidate) => candidate.apiBase),
    config
  );
  const candidate = candidates.find((item) => item.apiBase === fastest.apiBase);
  if (!candidate) {
    throw new DiscoveryError("candidate_not_found", "candidate was not found after ping");
  }
  return { candidate, pingMs: fastest.durationMs };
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

function nowMs(): number {
  return typeof performance !== "undefined" ? performance.now() : Date.now();
}

export const default_bootstrap_url = defaultBootstrapUrl;
export const ping_many = pingMany;
export const ping_fastest = pingFastest;
export const fetch_edge_candidates = fetchEdgeCandidates;
export const select_fastest_edge = selectFastestEdge;
