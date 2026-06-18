import { DiscoveryError } from "../errors.js";
import { createWebSocket, createWebTransport, type FastPubSubBuilder } from "./client.js";
import {
  defaultBootstrapUrl,
  fetchEdgeCandidates,
  selectFastestEdge,
  type EdgeCandidate,
  type SelectedEdge
} from "./discovery.js";
import type { HttpClientConfig } from "./http.js";
import type { WebSocketTransport } from "../transport/websocket.js";
import type { WebTransport } from "../transport/webtransport.js";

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
   * Selects the nearest edge by ping.
   */
  async selectNearestEdge(): Promise<SelectedEdge> {
    if (this.candidatesValue.length === 0) {
      await this.discoverEdges();
    }
    this.selectedEdgeValue = await selectFastestEdge(this.candidatesValue, this.httpConfig);
    return this.selectedEdgeValue;
  }

  /**
   * Runs discovery and edge selection.
   */
  async resolveEdge(): Promise<SelectedEdge> {
    await this.discoverEdges();
    return this.selectNearestEdge();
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
   * Creates a WebSocket builder from the selected edge.
   */
  webSocket(accessToken: string): FastPubSubBuilder<WebSocketTransport> {
    const selected = this.selectedEdgeValue;
    if (!selected) {
      throw new DiscoveryError("no_edge_selected", "edge is not selected, call resolveEdge");
    }
    return createWebSocket(this.overlay, accessToken)
      .endpoint(selected.candidate.wsEndpoint)
      .apiBase(selected.candidate.apiBase)
      .httpConfig(this.httpConfig);
  }

  /**
   * Creates a WebTransport builder from the selected edge.
   */
  webTransport(accessToken: string): FastPubSubBuilder<WebTransport> {
    const selected = this.selectedEdgeValue;
    if (!selected) {
      throw new DiscoveryError("no_edge_selected", "edge is not selected, call resolveEdge");
    }
    return createWebTransport(this.overlay, accessToken)
      .endpoint(selected.candidate.wtEndpoint ?? selected.candidate.apiBase)
      .apiBase(selected.candidate.apiBase)
      .httpConfig(this.httpConfig);
  }
}

/**
 * Opens a session for one overlay.
 */
export function open(overlay: string, config: HttpClientConfig = {}): FastPubSubSession {
  return new FastPubSubSession(overlay, config);
}
