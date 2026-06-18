import { ApiError } from "../errors.js";
import { apiUrl, expectOkText, fetchWithTimeout, type HttpClientConfig } from "./http.js";
import { DEFAULT_NOW_MARGIN_SECS, parseExpiresAtInputClamp } from "./expires-at.js";

export interface TenantGrantJson {
  tenant_ids: string[];
  allow_channels_pub: string[];
  allow_channels_sub: string[];
}

export interface TokenRightsJson {
  tenant_grants: TenantGrantJson[];
  allow_ip_masks: string[];
  allow_regions: string[];
  allowed_ws_origin: string[];
  expires_at: string;
}

export interface CreateAccessTokenRequestJson {
  right: TokenRightsJson;
  created_by: string;
  description?: string;
}

export interface CreateAccessTokenResponse {
  readonly token: string;
}

/**
 * Rights for one or more tenants.
 */
export class TenantGrant {
  readonly tenantIds: string[];
  readonly allowChannelsPub: string[];
  readonly allowChannelsSub: string[];

  constructor(tenantIds: string[], allowChannelsPub: string[] = [], allowChannelsSub: string[] = []) {
    this.tenantIds = tenantIds;
    this.allowChannelsPub = allowChannelsPub;
    this.allowChannelsSub = allowChannelsSub;
  }

  /**
   * Sets publish channel patterns.
   */
  allowPub(channels: string[]): TenantGrant {
    return new TenantGrant(this.tenantIds, channels, this.allowChannelsSub);
  }

  /**
   * Sets subscribe channel patterns.
   */
  allowSub(channels: string[]): TenantGrant {
    return new TenantGrant(this.tenantIds, this.allowChannelsPub, channels);
  }

  /**
   * Converts this grant to API JSON.
   */
  toJson(): TenantGrantJson {
    return {
      tenant_ids: this.tenantIds,
      allow_channels_pub: this.allowChannelsPub,
      allow_channels_sub: this.allowChannelsSub
    };
  }
}

/**
 * Step-by-step builder for token request JSON.
 */
export class CreateAccessTokenBuilder {
  private createdByValue = "";
  private descriptionValue: string | undefined;
  private expiresAtValue = "";
  private tenantGrantsValue: TenantGrant[] = [];
  private allowIpMasksValue: string[] = [];
  private allowRegionsValue: string[] = [];
  private allowedWsOriginValue: string[] = [];
  private nowMarginSecsValue = DEFAULT_NOW_MARGIN_SECS;

  /**
   * Sets who creates the token.
   */
  createdBy(value: string): this {
    this.createdByValue = value;
    return this;
  }

  /**
   * Sets optional description.
   */
  description(value: string): this {
    this.descriptionValue = value;
    return this;
  }

  /**
   * Sets expiration. Accepts RFC3339, +1h, +30m, or max.
   */
  expiresAt(value: string): this {
    this.expiresAtValue = parseExpiresAtInputClamp(value, this.nowMarginSecsValue);
    return this;
  }

  /**
   * Sets expiration in seconds from now.
   */
  expiresInSeconds(value: number): this {
    this.expiresAtValue = parseExpiresAtInputClamp(`+${Math.max(0, value)}s`, this.nowMarginSecsValue);
    return this;
  }

  /**
   * Sets the margin used for relative expiration.
   */
  nowMarginSecs(value: number): this {
    this.nowMarginSecsValue = Math.max(0, value);
    return this;
  }

  /**
   * Adds one tenant grant.
   */
  addTenantGrant(grant: TenantGrant): this {
    this.tenantGrantsValue.push(grant);
    return this;
  }

  /**
   * Sets allowed IP masks.
   */
  allowIpMasks(values: string[]): this {
    this.allowIpMasksValue = values;
    return this;
  }

  /**
   * Sets allowed regions.
   */
  allowRegions(values: string[]): this {
    this.allowRegionsValue = values;
    return this;
  }

  /**
   * Sets allowed WebSocket origins.
   */
  allowedWsOrigin(values: string[]): this {
    this.allowedWsOriginValue = values;
    return this;
  }

  /**
   * Builds the request object.
   */
  build(): CreateAccessTokenRequestJson {
    const request: CreateAccessTokenRequestJson = {
      right: {
        tenant_grants: this.tenantGrantsValue.map((grant) => grant.toJson()),
        allow_ip_masks: this.allowIpMasksValue,
        allow_regions: this.allowRegionsValue,
        allowed_ws_origin: this.allowedWsOriginValue,
        expires_at: this.expiresAtValue
      },
      created_by: this.createdByValue
    };
    if (this.descriptionValue !== undefined) {
      request.description = this.descriptionValue;
    }
    validateCreateAccessTokenRequest(request);
    return request;
  }
}

/**
 * Validates a token request object.
 */
export function validateCreateAccessTokenRequest(request: CreateAccessTokenRequestJson): void {
  if (request.created_by.trim().length === 0) {
    throw new ApiError("missing_created_by", "created_by is missing");
  }
  if (request.right.expires_at.trim().length === 0) {
    throw new ApiError("missing_expires_at", "expires_at is missing");
  }
  if (request.right.tenant_grants.length === 0) {
    throw new ApiError("no_tenant_grants", "at least one tenant grant is required");
  }
  if (Number.isNaN(new Date(request.right.expires_at).getTime())) {
    throw new ApiError("invalid_expires_at", "expires_at must be RFC3339");
  }
}

/**
 * Creates an access token.
 */
export async function createAccessToken(
  apiBase: string,
  masterToken: string,
  request: CreateAccessTokenRequestJson,
  config: HttpClientConfig = {}
): Promise<CreateAccessTokenResponse> {
  validateCreateAccessTokenRequest(request);
  const response = await fetchWithTimeout(
    apiUrl(apiBase, "v1/get-token"),
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${masterToken}`,
        "Content-Type": "application/json"
      },
      body: JSON.stringify(request)
    },
    config,
    5000
  );
  const body = await expectOkText(response);
  const parsed = JSON.parse(body) as Partial<CreateAccessTokenResponse>;
  if (!parsed.token || typeof parsed.token !== "string") {
    throw new ApiError("unexpected_body", body);
  }
  return { token: parsed.token };
}

export const create_access_token = createAccessToken;
