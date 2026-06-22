import { DiscoveryError } from "../errors.js";
import {
  createWebSocket,
  createWebTransport,
  type FastPubSubBuilder,
  type ResolvedTransportEndpoint
} from "./client.js";
import {
  createAccessToken,
  type CreateAccessTokenRequestJson,
  type CreateAccessTokenResponse
} from "./access-token.js";
import {
  defaultBootstrapUrl,
  fetchEdgeCandidates,
  ping,
  selectFastestEdge,
  type EdgeCandidate,
  type EdgeSelectionOptions,
  type SelectedEdge
} from "./discovery.js";
import type { HttpClientConfig } from "./http.js";
import type { WebSocketTransport } from "../transport/websocket.js";
import type { WebTransport } from "../transport/webtransport.js";

const DEFAULT_CACHE_TTL_MS = 30 * 60_000;
const EDGE_CACHE_PREFIX = "fastpubsub-sdk:edge:v1:";

/** A persisted edge selection, suitable for reuse on the next app start. */
export interface EdgeSelectionCacheEntry {
  readonly selected: SelectedEdge;
  readonly savedAtMs: number;
}

/** Optional storage implementation for edge selections. */
export interface EdgeSelectionCache {
  get(overlay: string): Promise<EdgeSelectionCacheEntry | undefined>;
  set(overlay: string, entry: EdgeSelectionCacheEntry): Promise<void>;
  remove(overlay: string): Promise<void>;
}

/**
 * Small in-memory cache for Node.js, workers, and tests. Browser windows use
 * localStorage automatically when it is available.
 */
export class MemoryEdgeSelectionCache implements EdgeSelectionCache {
  private readonly entries = new Map<string, EdgeSelectionCacheEntry>();

  async get(overlay: string): Promise<EdgeSelectionCacheEntry | undefined> {
    return this.entries.get(overlay);
  }

  async set(overlay: string, entry: EdgeSelectionCacheEntry): Promise<void> {
    this.entries.set(overlay, entry);
  }

  async remove(overlay: string): Promise<void> {
    this.entries.delete(overlay);
  }
}

/** Options for one full discovery + edge selection attempt. */
export interface ResolveEdgeOptions extends EdgeSelectionOptions {
  /** Prefer a still-fresh cached edge and fall back to full discovery on failure. */
  readonly cache?: "disabled" | "prefer";
  /** Maximum age of a cached selection. Default: 30 minutes. */
  readonly cacheTtlMs?: number;
  /** Replace the current in-memory selection and skip any cached fast path. */
  readonly forceRefresh?: boolean;
  /** Custom persistence, useful for Web Workers or application-specific storage. */
  readonly edgeCache?: EdgeSelectionCache;
}

const memoryCache = new MemoryEdgeSelectionCache();

/**
 * Session used before the transport is built.
 */
export class FastPubSubSession {
  private candidatesValue: EdgeCandidate[] = [];
  private selectedEdgeValue?: SelectedEdge;

  constructor(
    readonly overlay: string,
    private readonly httpConfig: HttpClientConfig = {},
    private readonly bootstrapUrl: string = defaultBootstrapUrl(overlay)
  ) {}

  /**
   * Downloads edge candidates.
   */
  async discoverEdges(): Promise<EdgeCandidate[]> {
    this.candidatesValue = await fetchEdgeCandidates(this.overlay, this.bootstrapUrl, this.httpConfig);
    return [...this.candidatesValue];
  }

  /**
   * Selects the nearest edge by ping. Does not consult persistent cache.
   */
  async selectNearestEdge(options: EdgeSelectionOptions = {}): Promise<SelectedEdge> {
    if (this.candidatesValue.length === 0) {
      await this.discoverEdges();
    }
    this.selectedEdgeValue = await selectFastestEdge(this.candidatesValue, this.httpConfig, options);
    return this.selectedEdgeValue;
  }

  /**
   * Runs discovery and fast edge selection.
   *
   * With `{ cache: "prefer" }`, a validated cached edge skips bootstrap and
   * the multi-edge probe. Failed or stale entries transparently fall back to
   * a full selection.
   */
  async resolveEdge(options: ResolveEdgeOptions = {}): Promise<SelectedEdge> {
    if (this.selectedEdgeValue && !options.forceRefresh) {
      return this.selectedEdgeValue;
    }

    const cacheMode = options.cache ?? "disabled";
    const edgeCache = options.edgeCache ?? defaultEdgeCache();
    if (cacheMode === "prefer" && !options.forceRefresh) {
      const cached = await readFreshCacheEntry(edgeCache, this.overlay, options.cacheTtlMs);
      if (cached) {
        try {
          const started = nowMs();
          await ping(cached.selected.candidate.apiBase, {
            ...this.httpConfig,
            timeoutMs: options.pingTimeoutMs ?? this.httpConfig.timeoutMs ?? 1000
          });
          this.selectedEdgeValue = {
            candidate: cached.selected.candidate,
            pingMs: nowMs() - started
          };
          this.candidatesValue = [cached.selected.candidate];
          return this.selectedEdgeValue;
        } catch {
          await removeCacheEntry(edgeCache, this.overlay);
        }
      }
    }

    await this.discoverEdges();
    const selected = await this.selectNearestEdge(options);
    if (cacheMode === "prefer") {
      await writeCacheEntry(edgeCache, this.overlay, { selected, savedAtMs: Date.now() });
    }
    return selected;
  }

  /**
   * Returns the selected edge.
   */
  selectedEdge(): SelectedEdge | undefined {
    return this.selectedEdgeValue;
  }

  /**
   * Returns selected REST base URL.
   */
  apiBase(): string {
    const selected = this.selectedEdgeValue;
    if (!selected) {
      throw new DiscoveryError("no_edge_selected", "edge is not selected, call resolveEdge");
    }
    return selected.candidate.apiBase;
  }

  /**
   * Creates an access token on an automatically selected edge.
   *
   * This is primarily useful for trusted Node.js/backend applications. Browser
   * applications should request an access token from their own backend instead
   * of exposing a master token.
   */
  async createAccessToken(
    masterToken: string,
    request: CreateAccessTokenRequestJson,
    options: ResolveEdgeOptions = {}
  ): Promise<CreateAccessTokenResponse> {
    const selected = this.selectedEdgeValue ?? (await this.resolveEdge({ cache: "prefer", ...options }));
    return createAccessToken(selected.candidate.apiBase, masterToken, request, this.httpConfig);
  }

  /**
   * Creates a WebSocket builder. If no edge is selected yet, `build()` resolves
   * one automatically with the validated cache fast path enabled.
   */
  webSocket(accessToken: string): FastPubSubBuilder<WebSocketTransport> {
    return createWebSocket(this.overlay, accessToken)
      .resolveEndpoint(() => this.resolveTransportEndpoint("websocket"))
      .httpConfig(this.httpConfig);
  }

  /**
   * Creates a WebTransport builder. Edge resolution is deferred until `build()`.
   */
  webTransport(accessToken: string): FastPubSubBuilder<WebTransport> {
    return createWebTransport(this.overlay, accessToken)
      .resolveEndpoint(() => this.resolveTransportEndpoint("webtransport"))
      .httpConfig(this.httpConfig);
  }

  private async resolveTransportEndpoint(
    transport: "websocket" | "webtransport"
  ): Promise<ResolvedTransportEndpoint> {
    const selected = this.selectedEdgeValue ?? (await this.resolveEdge({ cache: "prefer" }));
    return {
      endpoint:
        transport === "websocket"
          ? selected.candidate.wsEndpoint
          : (selected.candidate.wtEndpoint ?? selected.candidate.apiBase),
      apiBase: selected.candidate.apiBase
    };
  }
}

/**
 * Opens a session for one overlay.
 */
export function open(overlay: string, config: HttpClientConfig = {}): FastPubSubSession {
  return new FastPubSubSession(overlay, config);
}

function defaultEdgeCache(): EdgeSelectionCache {
  try {
    if (typeof localStorage !== "undefined") {
      return localStorageEdgeCache;
    }
  } catch {
    // Access to localStorage can be blocked by browser privacy settings.
  }
  return memoryCache;
}

const localStorageEdgeCache: EdgeSelectionCache = {
  async get(overlay) {
    try {
      const raw = localStorage.getItem(`${EDGE_CACHE_PREFIX}${overlay}`);
      if (!raw) {
        return undefined;
      }
      const entry = JSON.parse(raw) as EdgeSelectionCacheEntry;
      return isCacheEntry(entry) ? entry : undefined;
    } catch {
      return undefined;
    }
  },
  async set(overlay, entry) {
    try {
      localStorage.setItem(`${EDGE_CACHE_PREFIX}${overlay}`, JSON.stringify(entry));
    } catch {
      // The cache is an optional fast path, not a reason to fail discovery.
    }
  },
  async remove(overlay) {
    try {
      localStorage.removeItem(`${EDGE_CACHE_PREFIX}${overlay}`);
    } catch {
      // Ignore storage failures.
    }
  }
};

function isCacheEntry(value: unknown): value is EdgeSelectionCacheEntry {
  if (!value || typeof value !== "object") {
    return false;
  }
  const entry = value as EdgeSelectionCacheEntry;
  const candidate = entry.selected?.candidate;
  return (
    typeof entry.savedAtMs === "number" &&
    typeof entry.selected?.pingMs === "number" &&
    typeof candidate?.id === "string" &&
    typeof candidate.apiBase === "string" &&
    typeof candidate.wsEndpoint === "string"
  );
}

async function readFreshCacheEntry(
  edgeCache: EdgeSelectionCache,
  overlay: string,
  ttlMs: number | undefined
): Promise<EdgeSelectionCacheEntry | undefined> {
  try {
    const entry = await edgeCache.get(overlay);
    const maxAgeMs = Math.max(0, ttlMs ?? DEFAULT_CACHE_TTL_MS);
    if (!entry || Date.now() - entry.savedAtMs > maxAgeMs) {
      if (entry) {
        await edgeCache.remove(overlay);
      }
      return undefined;
    }
    return entry;
  } catch {
    return undefined;
  }
}

async function writeCacheEntry(edgeCache: EdgeSelectionCache, overlay: string, entry: EdgeSelectionCacheEntry): Promise<void> {
  try {
    await edgeCache.set(overlay, entry);
  } catch {
    // The selected edge is still valid if the optional cache cannot be written.
  }
}

async function removeCacheEntry(edgeCache: EdgeSelectionCache, overlay: string): Promise<void> {
  try {
    await edgeCache.remove(overlay);
  } catch {
    // Ignore cache cleanup failures.
  }
}

function nowMs(): number {
  return typeof performance !== "undefined" ? performance.now() : Date.now();
}
