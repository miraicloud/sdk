/**
 * Canonical Effect v4 `SuiStream` service for MiraiCloud's unified 4-channel
 * Sui Mainnet stream (`wss://api.mirai.cloud/v1/sui/mainnet/stream`).
 *
 * - `connect(options)`: scoped WebSocket session (`Scope.Scope` owns socket +
 *   keepalive fiber lifecycle) with decoded `events` `Stream` and live control
 *   methods (`subscribe`, `unsubscribe`, `ping`, `close`).
 * - `stream(options)`: auto-reconnecting `Stream` using Effect `Schedule`
 *   (exponential backoff with jitter, automatic re-subscribe on reconnect).
 * - `certifiedCheckpoints()`, `executedCheckpoints()`, `consensusBlocks(filter?)`,
 *   `executedTransactions(filter?)`, `executedEvents()`:
 *   ergonomic typed single-channel `Stream`s.
 */

import {
  Cause,
  Context,
  Deferred,
  Duration,
  Effect,
  Exit,
  Layer,
  Queue,
  Redacted,
  type Scope,
  Stream,
} from "effect";
import type { MiraiCloudConfig } from "../../config.js";
import { ZstdDecompressor, type ZstdDecompressorShape } from "../../zstd.js";
import {
  buildStreamUrl,
  defaultReconnectSchedule,
  makeDefaultWebSocketFactory,
  shouldUseQueryApiKey,
  SuiStreamConfig,
  type SuiStreamConfigInput,
  type SuiStreamConfigOverrides,
  type SuiStreamConfigShape,
  type WebSocketEventLike,
  type WebSocketLike,
} from "./config.js";
import {
  SuiStreamClosedError,
  SuiStreamConnectionError,
  type SuiStreamError,
  SuiStreamServerError,
} from "./errors.js";
import type {
  CertifiedCheckpointEvent,
  Channel,
  ConsensusBatchEvent,
  ConsensusFilter,
  ConnectOptions,
  ExecutedCheckpointEvent,
  ExecutedEventItem,
  ExecutedTransactionsFilter,
  ExecutedTxBatchEvent,
  StreamOptions,
  SubscribeOptions,
  SuiStreamEvent,
} from "./types.js";
import { decodeBinaryFrame, decodeTextFrame, flattenExecutedEvents } from "./wire.js";

const WS_CONNECTING = 0;
const WS_OPEN = 1;

/** Live scoped WebSocket session returned by `SuiStream.connect(...)`. */
export interface SuiStreamSession {
  /** Decoded event stream for this connection. Ends cleanly on `close()`, fails on unexpected disconnect or decode error. */
  readonly events: Stream.Stream<SuiStreamEvent, SuiStreamError>;
  /** Replace active channels and optional consensus filters (`{ op: "subscribe", ... }`). */
  readonly subscribe: (options: SubscribeOptions) => Effect.Effect<void, SuiStreamError>;
  /** Remove listed channels, or omit `channels` to unsubscribe from all (`{ op: "unsubscribe", ... }`). */
  readonly unsubscribe: (channels?: ReadonlyArray<Channel>) => Effect.Effect<void, SuiStreamError>;
  /** Send a keepalive ping (`{ op: "ping", id }`). */
  readonly ping: (id?: string | number) => Effect.Effect<void, SuiStreamError>;
  /** Cleanly close the WebSocket and end the `events` stream. */
  readonly close: (code?: number, reason?: string) => Effect.Effect<void>;
}

/** Shape of the `SuiStream` Effect v4 service. */
export interface SuiStreamShape {
  /** Open a scoped WebSocket session. Closing the `Scope` tears down the socket and keepalive fibers. */
  readonly connect: (
    options?: ConnectOptions,
  ) => Effect.Effect<SuiStreamSession, SuiStreamError, Scope.Scope>;

  /** Auto-reconnecting event stream using Effect `Schedule` (re-subscribes automatically on reconnect). */
  readonly stream: (options?: StreamOptions) => Stream.Stream<SuiStreamEvent, SuiStreamError>;

  /** Typed auto-reconnecting stream of decoded `"certified_checkpoints"` events. */
  readonly certifiedCheckpoints: () => Stream.Stream<CertifiedCheckpointEvent, SuiStreamError>;

  /** Typed auto-reconnecting stream of decoded `"executed_checkpoints"` events. */
  readonly executedCheckpoints: () => Stream.Stream<ExecutedCheckpointEvent, SuiStreamError>;

  /** Typed auto-reconnecting stream of decoded `"consensus_blocks"` batches with optional server-side filters. */
  readonly consensusBlocks: (filter?: ConsensusFilter) => Stream.Stream<ConsensusBatchEvent, SuiStreamError>;

  /** Typed auto-reconnecting stream of decoded `"executed_transactions"` batches with optional server-side filters. */
  readonly executedTransactions: (
    filter?: ExecutedTransactionsFilter,
  ) => Stream.Stream<ExecutedTxBatchEvent, SuiStreamError>;

  /**
   * Typed auto-reconnecting stream of flattened Move events (`ExecutedEventItem`)
   * from `"executed_transactions"` with `hasEvents: true` (zero latency loss vs `SubscribeEvents`).
   */
  readonly executedEvents: () => Stream.Stream<ExecutedEventItem, SuiStreamError>;
}

type RawIncoming =
  | { readonly _tag: "Text"; readonly text: string }
  | { readonly _tag: "Binary"; readonly bytes: Uint8Array }
  | { readonly _tag: "Blob"; readonly blob: Blob };

const extractCloseInfo = (
  event: unknown,
): { readonly code?: number | undefined; readonly reason?: string | undefined; readonly wasClean?: boolean | undefined } => {
  if (typeof event !== "object" || event === null) return {};
  const e = event as { readonly code?: unknown; readonly reason?: unknown; readonly wasClean?: unknown };
  return {
    code: typeof e.code === "number" ? e.code : undefined,
    reason: typeof e.reason === "string" ? e.reason : undefined,
    wasClean: typeof e.wasClean === "boolean" ? e.wasClean : undefined,
  };
};

const extractErrorMessage = (event: unknown): string => {
  if (event instanceof Error) return event.message;
  if (typeof event === "object" && event !== null) {
    const e = event as { readonly message?: unknown; readonly error?: unknown };
    if (typeof e.message === "string" && e.message !== "") return e.message;
    if (e.error instanceof Error) return e.error.message;
  }
  return "WebSocket transport error";
};

const HTTP_STATUS_RE = /(?:status(?:\s+code)?|server\s+response|HTTP)[:\s]+([1-5]\d{2})\b/i;

const readNumericStatus = (obj: unknown): number | undefined => {
  if (typeof obj !== "object" || obj === null) return undefined;
  const o = obj as { readonly status?: unknown; readonly statusCode?: unknown; readonly error?: unknown };
  for (const candidate of [o.status, o.statusCode]) {
    if (typeof candidate === "number" && Number.isInteger(candidate) && candidate >= 100 && candidate <= 599) {
      return candidate;
    }
  }
  if (o.error !== undefined && o.error !== obj) {
    return readNumericStatus(o.error);
  }
  return undefined;
};

const extractHttpStatus = (event: unknown, message: string): number | undefined => {
  const direct = readNumericStatus(event);
  if (direct !== undefined) return direct;
  const match = HTTP_STATUS_RE.exec(message);
  if (match?.[1] !== undefined) {
    const parsed = Number(match[1]);
    if (Number.isInteger(parsed) && parsed >= 100 && parsed <= 599) return parsed;
  }
  return undefined;
};

const scrubSecret = (text: string, secret: string): string => {
  if (secret === "") return text;
  let out = text.replaceAll(secret, "<redacted>");
  const encoded = encodeURIComponent(secret);
  if (encoded !== secret) {
    out = out.replaceAll(encoded, "<redacted>");
  }
  return out;
};

const decodeIncoming = (
  raw: RawIncoming,
  zstd: ZstdDecompressorShape,
  failOnServerError: boolean,
): Effect.Effect<SuiStreamEvent, SuiStreamError> => {
  if (raw._tag === "Text") {
    return Effect.flatMap(decodeTextFrame(raw.text), (event) => {
      if (failOnServerError && event._tag === "ServerError") {
        return Effect.fail(new SuiStreamServerError({ code: event.code, message: event.message }));
      }
      return Effect.succeed(event);
    });
  }
  if (raw._tag === "Binary") {
    return decodeBinaryFrame(raw.bytes).pipe(Effect.provideService(ZstdDecompressor, zstd));
  }
  return Effect.tryPromise({
    try: async () => new Uint8Array(await raw.blob.arrayBuffer()),
    catch: (cause) =>
      new SuiStreamConnectionError({
        message: `failed to read binary WebSocket Blob: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause,
      }),
  }).pipe(
    Effect.flatMap((bytes) =>
      decodeBinaryFrame(bytes).pipe(Effect.provideService(ZstdDecompressor, zstd)),
    ),
  );
};

const makeConnect = (config: SuiStreamConfigShape, zstd: ZstdDecompressorShape) =>
  Effect.fn("SuiStream.connect")(function* (
    options?: ConnectOptions,
  ): Effect.fn.Return<SuiStreamSession, SuiStreamError, Scope.Scope> {
      const apiKey = Redacted.value(config.apiKey);
      const useQueryKey = shouldUseQueryApiKey(config);
      const url = buildStreamUrl(config.endpoint, options, useQueryKey ? apiKey : undefined);
      const safeUrl = buildStreamUrl(config.endpoint, options);
      const factory = config.webSocketFactory ?? makeDefaultWebSocketFactory(config.authMode);
      const headers: Readonly<Record<string, string>> =
        apiKey !== "" && !useQueryKey ? { Authorization: `Bearer ${apiKey}` } : {};

      const ws = yield* Effect.tryPromise({
        try: async () => factory(url, { headers }),
        catch: (cause) => {
          const rawMsg = cause instanceof Error ? cause.message : String(cause);
          return new SuiStreamConnectionError({
            message: `failed to create WebSocket connection: ${scrubSecret(rawMsg, apiKey)}`,
            url: safeUrl,
            code: extractHttpStatus(cause, rawMsg),
            cause,
          });
        },
      });

      try {
        ws.binaryType = "arraybuffer";
      } catch {
        // Some custom WebSocket shims expose read-only binaryType.
      }

      const rawQueue = yield* Queue.unbounded<RawIncoming, SuiStreamError | Cause.Done>();
      const opened = yield* Deferred.make<void, SuiStreamError>();
      let isOpen = ws.readyState === WS_OPEN;
      let intentionalClose = false;
      let cleanedUp = false;

      const onMessage = (event: WebSocketEventLike) => {
        if (cleanedUp) return;
        const data = event?.data;
        if (typeof data === "string") {
          Queue.offerUnsafe(rawQueue, { _tag: "Text", text: data });
          return;
        }
        if (data instanceof ArrayBuffer) {
          Queue.offerUnsafe(rawQueue, { _tag: "Binary", bytes: new Uint8Array(data) });
          return;
        }
        if (ArrayBuffer.isView(data)) {
          Queue.offerUnsafe(rawQueue, {
            _tag: "Binary",
            bytes: new Uint8Array(data.buffer, data.byteOffset, data.byteLength),
          });
          return;
        }
        if (typeof Blob !== "undefined" && data instanceof Blob) {
          Queue.offerUnsafe(rawQueue, { _tag: "Blob", blob: data });
        }
      };

      const onOpen = () => {
        isOpen = true;
        Deferred.doneUnsafe(opened, Exit.void);
      };

      const onClose = (event: WebSocketEventLike) => {
        if (intentionalClose || cleanedUp) {
          Queue.endUnsafe(rawQueue);
          return;
        }
        const info = extractCloseInfo(event);
        if (!isOpen) {
          Deferred.doneUnsafe(
            opened,
            Exit.fail(
              new SuiStreamConnectionError({
                message: `WebSocket closed during handshake (code ${info.code ?? "unknown"}${info.reason ? `: ${info.reason}` : ""})`,
                url: safeUrl,
                code: info.code,
                cause: event,
              }),
            ),
          );
          return;
        }
        const reasonPart = info.reason ? `: ${info.reason}` : "";
        const codePart = info.code !== undefined ? ` (code ${info.code})` : "";
        Queue.failCauseUnsafe(
          rawQueue,
          Cause.fail(
            new SuiStreamClosedError({
              message: `SuiStream WebSocket closed${codePart}${reasonPart}`,
              code: info.code,
              reason: info.reason,
              wasClean: info.wasClean,
            }),
          ),
        );
      };

      const onError = (event: WebSocketEventLike) => {
        if (intentionalClose || cleanedUp) return;
        const rawMsg = extractErrorMessage(event);
        const scrubbedMsg = scrubSecret(rawMsg, apiKey);
        const httpStatus = !isOpen ? extractHttpStatus(event, rawMsg) : undefined;
        const err = new SuiStreamConnectionError({
          message: isOpen ? scrubbedMsg : `WebSocket handshake failed: ${scrubbedMsg}`,
          url: safeUrl,
          code: httpStatus,
          cause: event,
        });
        if (!isOpen) {
          Deferred.doneUnsafe(opened, Exit.fail(err));
          return;
        }
        Queue.failCauseUnsafe(rawQueue, Cause.fail(err));
      };

      const cleanupSocket = (code = 1000, reason = "scope closed") => {
        if (cleanedUp) return;
        cleanedUp = true;
        intentionalClose = true;
        ws.removeEventListener("open", onOpen);
        ws.removeEventListener("message", onMessage);
        ws.removeEventListener("close", onClose);
        ws.removeEventListener("error", onError);
        Queue.endUnsafe(rawQueue);
        if (ws.readyState === WS_CONNECTING || ws.readyState === WS_OPEN) {
          try {
            ws.close(code, reason);
          } catch {
            // ignore close errors during teardown
          }
        }
      };

      // Attach all listeners synchronously before awaiting open so zero frames or close/error events can race.
      ws.addEventListener("message", onMessage);
      ws.addEventListener("close", onClose);
      ws.addEventListener("error", onError);

      // Register scope finalizer BEFORE awaiting open so interruption during handshake still closes the socket.
      yield* Effect.addFinalizer(() => Effect.sync(() => cleanupSocket(1000, "scope closed")));

      if (ws.readyState === WS_OPEN) {
        isOpen = true;
      } else if (ws.readyState === WS_CONNECTING) {
        ws.addEventListener("open", onOpen);
        yield* Deferred.await(opened);
        ws.removeEventListener("open", onOpen);
      } else {
        return yield* new SuiStreamConnectionError({
          message: `WebSocket is not open (readyState=${ws.readyState})`,
          url: safeUrl,
        });
      }

      const sendJson = (payload: Record<string, unknown>): Effect.Effect<void, SuiStreamError> =>
        Effect.suspend<void, SuiStreamError, never>(() => {
          if (cleanedUp || intentionalClose || ws.readyState !== WS_OPEN) {
            return Effect.fail(
              new SuiStreamClosedError({
                message: "cannot send control message: SuiStream WebSocket is not open",
              }),
            );
          }
          return Effect.try({
            try: () => {
              ws.send(JSON.stringify(payload));
            },
            catch: (cause) =>
              new SuiStreamConnectionError({
                message: `failed to send WebSocket control message: ${scrubSecret(cause instanceof Error ? cause.message : String(cause), apiKey)}`,
                url: safeUrl,
                cause,
              }),
          });
        });

      const subscribe = (opts: SubscribeOptions): Effect.Effect<void, SuiStreamError> => {
        const msg: Record<string, unknown> = {
          op: "subscribe",
          channels: [...opts.channels],
        };
        if (opts.nonEmpty !== undefined) msg.non_empty = opts.nonEmpty;
        if (opts.authors !== undefined) {
          msg.authors = opts.authors === null ? null : [...opts.authors];
        }
        if (opts.hasEvents !== undefined) msg.has_events = opts.hasEvents;
        return sendJson(msg);
      };

      const unsubscribe = (channels?: ReadonlyArray<Channel>): Effect.Effect<void, SuiStreamError> =>
        sendJson(
          channels === undefined
            ? { op: "unsubscribe" }
            : { op: "unsubscribe", channels: [...channels] },
        );

      const ping = (id?: string | number): Effect.Effect<void, SuiStreamError> =>
        sendJson({ op: "ping", id: id ?? Date.now() });

      const close = (code = 1000, reason = "client closed"): Effect.Effect<void> =>
        Effect.sync(() => cleanupSocket(code, reason));

      // Optional scoped keepalive ping fiber (1x interval cadence). Automatically interrupted when Scope closes.
      if (config.pingInterval !== undefined) {
        const interval = Duration.fromInputUnsafe(config.pingInterval);
        if (Duration.isFinite(interval) && Duration.toMillis(interval) > 0) {
          yield* Effect.forkScoped(
            Effect.sleep(interval).pipe(
              Effect.andThen(Effect.ignore(ping())),
              Effect.forever,
            ),
          );
        }
      }

      const failOnServerError = options?.failOnServerError ?? false;
      const events: Stream.Stream<SuiStreamEvent, SuiStreamError> = Stream.fromQueue(rawQueue).pipe(
        Stream.mapEffect((raw) => decodeIncoming(raw, zstd, failOnServerError)),
      );

      return {
        events,
        subscribe,
        unsubscribe,
        ping,
        close,
      } satisfies SuiStreamSession;
  });

const makeSuiStream = (config: SuiStreamConfigShape, zstd: ZstdDecompressorShape): SuiStreamShape => {
  const connect = makeConnect(config, zstd);

  const stream = (options?: StreamOptions): Stream.Stream<SuiStreamEvent, SuiStreamError> => {
    const schedule = options?.reconnectSchedule ?? config.reconnectSchedule ?? defaultReconnectSchedule;
    return Stream.unwrap(Effect.map(connect(options), (session) => session.events)).pipe(
      Stream.retry(schedule),
    );
  };

  const certifiedCheckpoints = (): Stream.Stream<CertifiedCheckpointEvent, SuiStreamError> =>
    stream({
      channels: ["certified_checkpoints"],
      failOnServerError: true,
    }).pipe(Stream.filter((e): e is CertifiedCheckpointEvent => e._tag === "CertifiedCheckpoint"));

  const executedCheckpoints = (): Stream.Stream<ExecutedCheckpointEvent, SuiStreamError> =>
    stream({
      channels: ["executed_checkpoints"],
      failOnServerError: true,
    }).pipe(Stream.filter((e): e is ExecutedCheckpointEvent => e._tag === "ExecutedCheckpoint"));

  const consensusBlocks = (
    filter?: ConsensusFilter,
  ): Stream.Stream<ConsensusBatchEvent, SuiStreamError> =>
    stream({
      channels: ["consensus_blocks"],
      nonEmpty: filter?.nonEmpty,
      authors: filter?.authors,
      failOnServerError: true,
    }).pipe(Stream.filter((e): e is ConsensusBatchEvent => e._tag === "ConsensusBatch"));

  const executedTransactions = (
    filter?: ExecutedTransactionsFilter,
  ): Stream.Stream<ExecutedTxBatchEvent, SuiStreamError> =>
    stream({
      channels: ["executed_transactions"],
      hasEvents: filter?.hasEvents,
      failOnServerError: true,
    }).pipe(Stream.filter((e): e is ExecutedTxBatchEvent => e._tag === "ExecutedTxBatch"));

  const executedEvents = (): Stream.Stream<ExecutedEventItem, SuiStreamError> =>
    executedTransactions({ hasEvents: true }).pipe(
      Stream.flatMap((batch) => Stream.fromArray(flattenExecutedEvents(batch))),
    );

  return {
    connect,
    stream,
    certifiedCheckpoints,
    executedCheckpoints,
    consensusBlocks,
    executedTransactions,
    executedEvents,
  };
};

/** Effect v4 service for MiraiCloud's unified 4-channel Sui Mainnet live stream. */
export class SuiStream extends Context.Service<SuiStream, SuiStreamShape>()(
  "@miraicloud/sdk/sui/stream/SuiStream",
) {
  /** Composable layer requiring `SuiStreamConfig` and `ZstdDecompressor`. */
  static readonly layer: Layer.Layer<SuiStream, never, SuiStreamConfig | ZstdDecompressor> =
    Layer.effect(
      SuiStream,
      Effect.gen(function* () {
        const config = yield* SuiStreamConfig;
        const zstd = yield* ZstdDecompressor;
        return makeSuiStream(config, zstd);
      }),
    );

  /**
   * Platform-composed layer deriving `SuiStreamConfig` from shared `MiraiCloudConfig`
   * and using the shared `ZstdDecompressor` service.
   */
  static readonly layerFromPlatform = (
    overrides?: SuiStreamConfigOverrides,
  ): Layer.Layer<SuiStream, never, MiraiCloudConfig | ZstdDecompressor> =>
    SuiStream.layer.pipe(Layer.provide(SuiStreamConfig.fromPlatform(overrides)));

  /** Standalone batteries-included layer with `SuiStreamConfig` and `ZstdDecompressor.layerNative`. */
  static readonly layerLive = (config: SuiStreamConfigInput): Layer.Layer<SuiStream> =>
    SuiStream.layer.pipe(
      Layer.provide(SuiStreamConfig.layer(config)),
      Layer.provide(ZstdDecompressor.layerNative),
    );
}

// Re-export helpers for direct functional usage alongside `SuiStream.layer` / `SuiStream.layerLive`.
export const layer = SuiStream.layer;
export const layerFromPlatform = SuiStream.layerFromPlatform;
export const layerLive = SuiStream.layerLive;
export type { WebSocketEventLike, WebSocketLike };
