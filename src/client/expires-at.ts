import { ApiError } from "../errors.js";

export const MAX_TOKEN_TTL_HOURS = 24;
export const DEFAULT_NOW_MARGIN_SECS = 1;
export const MAX_TOKEN_TTL_MARGIN_SECS = DEFAULT_NOW_MARGIN_SECS;

/**
 * Returns UTC now minus a small margin.
 */
export function utcNowWithMargin(nowMarginSecs = DEFAULT_NOW_MARGIN_SECS): Date {
  return new Date(Date.now() - Math.max(0, nowMarginSecs) * 1000);
}

/**
 * Returns the maximum token time.
 */
export function expiresAtMaxTtl(nowMarginSecs = DEFAULT_NOW_MARGIN_SECS): Date {
  return new Date(utcNowWithMargin(nowMarginSecs).getTime() + MAX_TOKEN_TTL_HOURS * 3600 * 1000);
}

/**
 * Returns now plus seconds, clamped to max TTL.
 */
export function expiresAtAfterSeconds(seconds: number, nowMarginSecs = DEFAULT_NOW_MARGIN_SECS): Date {
  const value = new Date(utcNowWithMargin(nowMarginSecs).getTime() + Math.max(0, seconds) * 1000);
  const max = expiresAtMaxTtl(nowMarginSecs);
  return value > max ? max : value;
}

/**
 * Formats UTC date for token JSON.
 */
export function formatExpiresAtRfc3339Z(date: Date): string {
  return date.toISOString().replace(/\.\d{3}Z$/, "Z");
}

/**
 * Parses user input into ISO UTC.
 */
export function parseExpiresAtInput(input: string, nowMarginSecs = DEFAULT_NOW_MARGIN_SECS): string {
  const date = parseExpiresAtDate(input, nowMarginSecs);
  const max = expiresAtMaxTtl(nowMarginSecs);
  if (date > max) {
    throw new ApiError("ttl_too_long", `expiration is after maximum TTL ${MAX_TOKEN_TTL_HOURS}h`);
  }
  return formatExpiresAtRfc3339Z(date);
}

/**
 * Parses user input into ISO UTC and clamps long TTL.
 */
export function parseExpiresAtInputClamp(input: string, nowMarginSecs = DEFAULT_NOW_MARGIN_SECS): string {
  const date = parseExpiresAtDate(input, nowMarginSecs);
  const max = expiresAtMaxTtl(nowMarginSecs);
  return formatExpiresAtRfc3339Z(date > max ? max : date);
}

function parseExpiresAtDate(input: string, nowMarginSecs: number): Date {
  const trimmed = input.trim();
  if (trimmed.length === 0) {
    throw new ApiError("invalid_expires_at", "expiration string is empty");
  }
  const lower = trimmed.toLowerCase();
  if (lower === "max" || lower === "max_ttl" || lower === "24h") {
    return expiresAtMaxTtl(nowMarginSecs);
  }
  const relative = parseRelative(lower, nowMarginSecs);
  if (relative) {
    return relative;
  }
  const absolute = parseAbsolute(trimmed);
  if (absolute) {
    return absolute;
  }
  throw new ApiError("invalid_expires_at", `expected RFC3339, date YYYY-MM-DD, +1h/+30m, or max; got: ${input}`);
}

function parseRelative(input: string, nowMarginSecs: number): Date | undefined {
  const body = input.startsWith("+") ? input.slice(1) : input;
  const match = /^(\d+)\s*([a-z]*)$/.exec(body);
  if (!match) {
    return undefined;
  }
  const amount = Number(match[1]);
  const unit = match[2] ?? "";
  const factor = unitToSeconds(unit);
  if (factor === undefined) {
    return undefined;
  }
  return expiresAtAfterSeconds(amount * factor, nowMarginSecs);
}

function unitToSeconds(unit: string): number | undefined {
  if (unit === "" || unit === "s" || unit === "sec" || unit === "secs" || unit === "second" || unit === "seconds") {
    return 1;
  }
  if (unit === "m" || unit === "min" || unit === "mins" || unit === "minute" || unit === "minutes") {
    return 60;
  }
  if (unit === "h" || unit === "hr" || unit === "hrs" || unit === "hour" || unit === "hours") {
    return 3600;
  }
  return undefined;
}

function parseAbsolute(input: string): Date | undefined {
  const normalized = /^\d{4}-\d{2}-\d{2}$/.test(input) ? `${input}T23:59:59Z` : input;
  const withZone = /z$|[+-]\d{2}:\d{2}$/i.test(normalized) ? normalized : `${normalized}Z`;
  const date = new Date(withZone);
  return Number.isNaN(date.getTime()) ? undefined : date;
}
