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
  Clock,
  Context,
  Duration,
  Effect,
  Exit,
  Filter,
  Layer,
  Option,
  Schedule,
  Scope,
  Stream,
} from "effect";
import { Socket } from "effect/socket";
import type { MiraiCloudConfig } from "../../config.js";
import { ZstdDecompressor, type ZstdDecompressorShape } from "../../zstd.js";
import {
  defaultReconnectSchedule,
  SuiStreamConfig,
  type SuiStreamConfigInput,
  type SuiStreamConfigOverrides,
  type SuiStreamConfigShape,
  type WebSocketEventLike,
  type WebSocketLike,
} from "./config.js";
import { type SuiStreamError, SuiStreamProtocolError, SuiStreamServerError } from "./errors.js";
import { executedEventItems } from "./events.js";
import { openSocket } from "./socket.js";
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
import { decodeBinaryFrame } from "./wire.js";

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

const openSession = Effect.fnUntraced(function* (
  scope: Scope.Closeable,
  config: SuiStreamConfigShape,
  zstd: ZstdDecompressorShape,
  options?: ConnectOptions,
): Effect.fn.Return<SuiStreamSession, SuiStreamError, Scope.Scope> {
  const { frames, send } = yield* openSocket(config, options);
  const ping = (id?: string | number) =>
    id === undefined
      ? Clock.currentTimeMillis.pipe(Effect.flatMap((id) => send({ op: "ping", id })))
      : send({ op: "ping", id });

  const interval = Duration.fromInput(config.pingInterval ?? Duration.zero);
  if (Option.isSome(interval) && Duration.isFinite(interval.value) && Duration.isPositive(interval.value)) {
    yield* ping().pipe(Effect.ignore, Effect.schedule(Schedule.spaced(interval.value)), Effect.forkScoped);
  }

  const events = frames.pipe(
    Stream.mapEffect(
      Effect.fnUntraced(function* (frame) {
        if (typeof frame === "string") return yield* new SuiStreamProtocolError({ message: "expected a binary WebSocket frame" });
        const event = yield* decodeBinaryFrame(frame);
        if (options?.failOnServerError && event._tag === "ServerError") {
          return yield* new SuiStreamServerError({ code: event.code, message: event.message });
        }
        return event;
      }),
    ),
    Stream.provideService(ZstdDecompressor, zstd),
  );

  return {
    events,
    subscribe: (opts) => send({ ...opts, op: "subscribe" }),
    unsubscribe: (channels) => send({ op: "unsubscribe", channels }),
    ping,
    close: (code = 1000, reason = "client closed") =>
      Scope.close(scope, Exit.succeed(new Socket.CloseEvent(code, reason))),
  };
});

const makeConnect = (config: SuiStreamConfigShape, zstd: ZstdDecompressorShape) =>
  Effect.fn("SuiStream.connect")(function* (options?: ConnectOptions) {
    // Each session can close independently, including during an interrupted handshake.
    const scope = yield* Scope.fork(yield* Effect.scope);
    return yield* openSession(scope, config, zstd, options).pipe(
      Scope.provide(scope),
      Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
    );
  });

const tagged = Filter.tagged<SuiStreamEvent>();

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
    }).pipe(Stream.filterMap(tagged("CertifiedCheckpoint")));

  const executedCheckpoints = (): Stream.Stream<ExecutedCheckpointEvent, SuiStreamError> =>
    stream({
      channels: ["executed_checkpoints"],
      failOnServerError: true,
    }).pipe(Stream.filterMap(tagged("ExecutedCheckpoint")));

  const consensusBlocks = (
    filter?: ConsensusFilter,
  ): Stream.Stream<ConsensusBatchEvent, SuiStreamError> =>
    stream({
      channels: ["consensus_blocks"],
      nonEmpty: filter?.nonEmpty,
      authors: filter?.authors,
      failOnServerError: true,
    }).pipe(Stream.filterMap(tagged("ConsensusBatch")));

  const executedTransactions = (
    filter?: ExecutedTransactionsFilter,
  ): Stream.Stream<ExecutedTxBatchEvent, SuiStreamError> =>
    stream({
      channels: ["executed_transactions"],
      hasEvents: filter?.hasEvents,
      failOnServerError: true,
    }).pipe(Stream.filterMap(tagged("ExecutedTxBatch")));

  const executedEvents = (): Stream.Stream<ExecutedEventItem, SuiStreamError> =>
    executedTransactions({ hasEvents: true }).pipe(
      Stream.map(executedEventItems),
      Stream.flattenIterable,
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
    Layer.effect(SuiStream, Effect.zipWith(SuiStreamConfig, ZstdDecompressor, makeSuiStream));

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
    SuiStream.layer.pipe(Layer.provide([SuiStreamConfig.layer(config), ZstdDecompressor.layerNative]));
}

// Re-export helpers for direct functional usage alongside `SuiStream.layer` / `SuiStream.layerLive`.
export const layer = SuiStream.layer;
export const layerFromPlatform = SuiStream.layerFromPlatform;
export const layerLive = SuiStream.layerLive;
export type { WebSocketEventLike, WebSocketLike };
