/**
 * Effect v4 `SuiStreamConfig` service, WebSocket factory abstraction, URL
 * builder, and default exponential-backoff-with-jitter reconnect `Schedule`.
 */

import { Context, type Duration, Effect, Layer, type Redacted, Result, Schedule } from "effect";
import { DEFAULT_WS_BASE_URL, MiraiCloudConfig } from "../../config.js";
import { streamUrl } from "./control.js";
import { isRetryableError, type SuiStreamError } from "./errors.js";
import type { ConnectOptions } from "./types.js";

/** WebSocket path for MiraiCloud unified Sui mainnet streaming. */
export const DEFAULT_SUI_STREAM_PATH = "/v1/sui/mainnet/stream";

/** Default production WebSocket endpoint for MiraiCloud unified Sui mainnet streaming. */
export const DEFAULT_SUI_STREAM_ENDPOINT = `${DEFAULT_WS_BASE_URL}${DEFAULT_SUI_STREAM_PATH}`;

/** Minimal event payload shape accepted by `WebSocketLike` listeners (compatible with DOM `Event` and test doubles). */
export interface WebSocketEventLike {
  readonly data?: unknown;
  readonly code?: number | undefined;
  readonly reason?: string | undefined;
  readonly wasClean?: boolean | undefined;
  readonly message?: string | undefined;
  readonly error?: unknown;
}

/** Minimal WebSocket contract compatible with Bun, Node.js, browsers, Workers, and test doubles. */
export interface WebSocketLike {
  readonly readyState: number;
  binaryType: string;
  send(data: string | Uint8Array | ArrayBuffer): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: string, listener: (event: WebSocketEventLike) => void): void;
  removeEventListener(type: string, listener: (event: WebSocketEventLike) => void): void;
}

export interface WebSocketFactoryOptions {
  readonly headers: Readonly<Record<string, string>>;
}

/** Injectable factory for constructing a WebSocket connection (for DI / testing / custom runtimes). */
export type WebSocketFactory = (
  url: string,
  options: WebSocketFactoryOptions,
) => WebSocketLike | Promise<WebSocketLike>;

/** How the API key is presented during the WebSocket upgrade. */
export type AuthMode = "auto" | "header" | "query";

/** Runtime configuration held by the `SuiStreamConfig` Effect service. */
export interface SuiStreamConfigShape {
  /** WebSocket endpoint URL (defaults to `wss://api.mirai.cloud/v1/sui/mainnet/stream`). */
  readonly endpoint: string;
  /** MiraiCloud API key (`mc1_...`), stored as `Redacted.Redacted<string>` so it is never leaked in logs. */
  readonly apiKey: Redacted.Redacted<string>;
  /**
   * How to transmit `apiKey`:
   * - `"auto"` (default): `Authorization: Bearer <key>` header in Bun/Node, `?api_key=<key>` in browsers.
   * - `"header"`: always `Authorization: Bearer <key>`.
   * - `"query"`: always `?api_key=<key>`.
   */
  readonly authMode?: AuthMode | undefined;
  /** Custom Effect `Schedule` for auto-reconnecting `SuiStream.stream(...)`. */
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SuiStreamError> | undefined;
  /** Optional periodic keepalive ping interval (`{ op: "ping", id }`) run in a scoped background fiber. */
  readonly pingInterval?: Duration.Input | undefined;
  /** Optional WebSocket factory for dependency injection and testing. */
  readonly webSocketFactory?: WebSocketFactory | undefined;
}

/** User-facing config input accepted by `SuiStreamConfig.layer(...)` and `SuiStream.layerLive(...)`. */
export interface SuiStreamConfigInput {
  readonly endpoint?: string | undefined;
  readonly apiKey: Redacted.Redacted<string>;
  readonly authMode?: AuthMode | undefined;
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SuiStreamError> | undefined;
  readonly pingInterval?: Duration.Input | undefined;
  readonly webSocketFactory?: WebSocketFactory | undefined;
}

/** Optional per-service overrides when deriving `SuiStreamConfig` from `MiraiCloudConfig`. */
export interface SuiStreamConfigOverrides {
  readonly endpoint?: string | undefined;
  readonly authMode?: AuthMode | undefined;
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SuiStreamError> | undefined;
  readonly pingInterval?: Duration.Input | undefined;
  readonly webSocketFactory?: WebSocketFactory | undefined;
}

// Capping before jitter keeps long-running retries staggered. Capping again
// afterwards keeps positive jitter within the advertised maximum.
const retryLimit = Schedule.spaced("30 seconds");
const backoff = Schedule.min([Schedule.exponential("250 millis"), retryLimit]);

/**
 * Default reconnect schedule: exponential backoff starting at 250ms (factor 2),
 * capped at 30 seconds, jittered, retrying only transient transport/close errors
 * (never retrying terminal auth/quota close codes `4401`, `4403`, `4429`).
 */
export const defaultReconnectSchedule: Schedule.Schedule<Duration.Duration, SuiStreamError> =
  Schedule.min([Schedule.jittered(backoff), retryLimit]).pipe(
    Schedule.setInputType<SuiStreamError>(),
    Schedule.while(({ input }) => isRetryableError(input)),
  );

const isServerRuntime = (): boolean => {
  const g = globalThis as {
    readonly Bun?: unknown;
    readonly Deno?: unknown;
    readonly process?: { readonly versions?: { readonly node?: string } };
  };
  return (
    g.Bun !== undefined ||
    g.Deno !== undefined ||
    (g.process?.versions?.node !== undefined && typeof window === "undefined")
  );
};

/** Build the WebSocket connection URL with initial subscription query parameters. */
export const buildStreamUrl = (
  endpoint: string,
  options?: ConnectOptions,
  queryApiKey?: string,
): string => Result.getOrThrow(streamUrl(endpoint, options, queryApiKey)).href;

// SDK factories can accept headers even when the browser's WebSocket cannot.
const useQueryAuth = (mode: AuthMode = "auto", customFactory = false) =>
  mode === "query" || (mode === "auto" && !customFactory && !isServerRuntime());

/** Default platform WebSocket factory (uses `{ headers }` in Bun/Node, query fallback in browsers). */
export const makeDefaultWebSocketFactory =
  (authMode: AuthMode = "auto"): WebSocketFactory =>
  (url, { headers }) => {
    if (!useQueryAuth(authMode)) {
      const WsCtor = WebSocket as unknown as new (
        url: string,
        init?: { readonly headers?: Readonly<Record<string, string>> },
      ) => WebSocketLike;
      return new WsCtor(url, { headers });
    }
    return new WebSocket(url) as unknown as WebSocketLike;
  };

/** Resolve whether `api_key` must be placed on the query string for the active config. */
export const shouldUseQueryApiKey = (config: SuiStreamConfigShape): boolean =>
  useQueryAuth(config.authMode, config.webSocketFactory !== undefined);

/** Effect v4 service tag for `SuiStream` configuration. */
export class SuiStreamConfig extends Context.Service<SuiStreamConfig, SuiStreamConfigShape>()(
  "@miraicloud/sdk/sui/stream/SuiStreamConfig",
) {
  static readonly layer = (input: SuiStreamConfigInput): Layer.Layer<SuiStreamConfig> =>
    Layer.succeed(SuiStreamConfig, {
      ...input,
      endpoint: input.endpoint ?? DEFAULT_SUI_STREAM_ENDPOINT,
    });

  /**
   * Derive `SuiStreamConfig` from shared `MiraiCloudConfig` (`apiKey` and
   * `${wsBaseUrl}/v1/sui/mainnet/stream`), with optional per-service overrides.
   */
  static readonly fromPlatform = (
    overrides?: SuiStreamConfigOverrides,
  ): Layer.Layer<SuiStreamConfig, never, MiraiCloudConfig> =>
    Layer.effect(
      SuiStreamConfig,
      Effect.map(MiraiCloudConfig, (platform) => ({
        ...overrides,
        endpoint: overrides?.endpoint ?? `${platform.wsBaseUrl}${DEFAULT_SUI_STREAM_PATH}`,
        apiKey: platform.apiKey,
      })),
    );
}
