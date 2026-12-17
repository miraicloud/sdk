/**
 * Shared MiraiCloud platform configuration service (`MiraiCloudConfig`) and
 * base URL helpers used across all chains and services in `@miraicloud/sdk`.
 */

import { Context, Layer, type Redacted } from "effect";

/** Default production HTTP base URL for MiraiCloud APIs. */
export const DEFAULT_BASE_URL = "https://api.mirai.cloud";

/** Default production WebSocket base URL for MiraiCloud streaming APIs. */
export const DEFAULT_WS_BASE_URL = "wss://api.mirai.cloud";

const trimTrailingSlashes = (url: string): string => url.replace(/\/+$/, "");

/**
 * Derive a WebSocket base URL (`wss://` / `ws://`) from an HTTP(S) or WS(S)
 * base URL, stripping any trailing slashes.
 */
export const deriveWsBaseUrl = (baseUrl: string): string => {
  const trimmed = trimTrailingSlashes(baseUrl);
  if (/^https:\/\//i.test(trimmed)) {
    return `wss://${trimmed.slice("https://".length)}`;
  }
  if (/^http:\/\//i.test(trimmed)) {
    return `ws://${trimmed.slice("http://".length)}`;
  }
  return trimmed;
};

/** Runtime platform configuration held by the `MiraiCloudConfig` Effect service. */
export interface MiraiCloudConfigShape {
  /** MiraiCloud API key (`mc1_...`), stored as `Redacted.Redacted<string>` so it is never leaked in logs. */
  readonly apiKey: Redacted.Redacted<string>;
  /** HTTP(S) base URL (default `"https://api.mirai.cloud"`, without trailing slash). */
  readonly baseUrl: string;
  /** WebSocket base URL (derived from `baseUrl` unless explicitly overridden, without trailing slash). */
  readonly wsBaseUrl: string;
}

/** User-facing input accepted by `MiraiCloudConfig.layer(...)` and `MiraiCloud.layer(...)`. */
export interface MiraiCloudConfigInput {
  readonly apiKey: Redacted.Redacted<string>;
  readonly baseUrl?: string | undefined;
  readonly wsBaseUrl?: string | undefined;
}

/** Effect v4 service tag for shared MiraiCloud platform configuration. */
export class MiraiCloudConfig extends Context.Service<MiraiCloudConfig, MiraiCloudConfigShape>()(
  "@miraicloud/sdk/MiraiCloudConfig",
) {
  static readonly layer = (input: MiraiCloudConfigInput): Layer.Layer<MiraiCloudConfig> => {
    const baseUrl = trimTrailingSlashes(input.baseUrl ?? DEFAULT_BASE_URL);
    const wsBaseUrl =
      input.wsBaseUrl !== undefined ? trimTrailingSlashes(input.wsBaseUrl) : deriveWsBaseUrl(baseUrl);
    return Layer.succeed(MiraiCloudConfig, {
      apiKey: input.apiKey,
      baseUrl,
      wsBaseUrl,
    });
  };
}
