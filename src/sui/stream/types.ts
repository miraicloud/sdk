/**
 * Canonical decoded event, channel, and subscription option types for
 * `@miraicloud/sdk/sui/stream`.
 */

import type { GrpcTypes } from "@mysten/sui/grpc";
import type { Schedule } from "effect";
import type { SignedBlock } from "./bcs.js";
import type { SuiStreamError } from "./errors.js";

/** Official `@mysten/sui` protobuf `sui.rpc.v2.SubscribeCheckpointsResponse`. */
export type SubscribeCheckpointsResponse = GrpcTypes.SubscribeCheckpointsResponse;

/** Official `@mysten/sui` protobuf `sui.rpc.v2.Checkpoint`. */
export type Checkpoint = GrpcTypes.Checkpoint;

/** Official `@mysten/sui` protobuf `sui.rpc.v2.SubscribeTransactionsResponse`. */
export type SubscribeTransactionsResponse = GrpcTypes.SubscribeTransactionsResponse;

/** Official `@mysten/sui` protobuf `sui.rpc.v2.ExecutedTransaction`. */
export type ExecutedTransaction = GrpcTypes.ExecutedTransaction;

/** Official `@mysten/sui` protobuf `sui.rpc.v2.Watermark`. */
export type Watermark = GrpcTypes.Watermark;

/** Official `@mysten/sui` protobuf `sui.rpc.v2.Event`. */
export type Event = GrpcTypes.Event;

/** All 4 customer-facing ASCII channel names on `/v1/sui/mainnet/stream`. */
export const ALL_CHANNELS = [
  "certified_checkpoints",
  "executed_checkpoints",
  "consensus_blocks",
  "executed_transactions",
] as const;

export type Channel = (typeof ALL_CHANNELS)[number];

export type CheckpointChannel = "certified_checkpoints" | "executed_checkpoints";

export const isChannel = (value: unknown): value is Channel =>
  value === "certified_checkpoints" ||
  value === "executed_checkpoints" ||
  value === "consensus_blocks" ||
  value === "executed_transactions";

/** Server acknowledgment emitted after initial `?channels=...`, `subscribe`, or `unsubscribe`. */
export interface SubscribedEvent {
  readonly _tag: "Subscribed";
  readonly channels: ReadonlyArray<Channel>;
  readonly compression: "zstd";
}

/** Shared decoded checkpoint payload + wire metadata for certified & executed channels. */
export interface CheckpointEventBase {
  readonly seq: bigint;
  readonly hubMs: number;
  readonly origin: number;
  readonly compressedBytes: number;
  readonly rawBytes: number;
  /** Full decoded `@mysten/sui` protobuf `SubscribeCheckpointsResponse`. */
  readonly response: SubscribeCheckpointsResponse;
  /** Convenience accessor for `response.checkpoint`. */
  readonly checkpoint: Checkpoint | undefined;
}

/** Decoded checkpoint from `"certified_checkpoints"`. */
export interface CertifiedCheckpointEvent extends CheckpointEventBase {
  readonly _tag: "CertifiedCheckpoint";
}

/** Decoded checkpoint from `"executed_checkpoints"`. */
export interface ExecutedCheckpointEvent extends CheckpointEventBase {
  readonly _tag: "ExecutedCheckpoint";
}

/** Union of certified and executed checkpoint events. */
export type CheckpointEvent = CertifiedCheckpointEvent | ExecutedCheckpointEvent;

/** Single decoded Mysticeti consensus block inside a `ConsensusBatchEvent`. */
export interface ConsensusBlockEvent {
  readonly epoch: bigint;
  readonly round: number;
  readonly author: number;
  readonly txCount: number;
  readonly timestampMs: bigint;
  readonly hasTxs: boolean;
  readonly origin: number;
  readonly digest: Uint8Array;
  readonly digestHex: string;
  readonly compressedBytes: number;
  readonly rawBytes: number;
  /** Fully BCS-decoded Mysticeti `SignedBlock` (`Block::V1 | V2 | V3`). */
  readonly block: SignedBlock;
}

/** Micro-batched consensus blocks (`1..=20` entries) from `"consensus_blocks"`. */
export interface ConsensusBatchEvent {
  readonly _tag: "ConsensusBatch";
  readonly batchSeq: number;
  readonly emitMs: number;
  readonly blocks: ReadonlyArray<ConsensusBlockEvent>;
}

/** Single decoded executed transaction (or watermark tick) inside an `ExecutedTxBatchEvent`. */
export interface ExecutedTxEvent {
  readonly checkpoint: bigint;
  readonly watermarkCheckpoint: bigint;
  readonly eventCount: number;
  readonly hasEvents: boolean;
  readonly isWatermarkTick: boolean;
  readonly origin: number;
  /** 32-byte raw Sui transaction digest (all zeroes on `isWatermarkTick === true`). */
  readonly digest: Uint8Array;
  /** Lowercase hex encoding of `digest`. */
  readonly digestHex: string;
  readonly compressedLen: number;
  readonly rawLen: number;
  /** Full decoded `@mysten/sui` protobuf `sui.rpc.v2.SubscribeTransactionsResponse`. */
  readonly response: SubscribeTransactionsResponse;
  /** Convenience accessor for `response.transaction` (`undefined` on watermark ticks). */
  readonly transaction: ExecutedTransaction | undefined;
  /** Convenience accessor for `response.watermark`. */
  readonly watermark: Watermark | undefined;
  /** Convenience slice of `response.transaction?.events?.events ?? []`. */
  readonly events: ReadonlyArray<Event>;
}

/** Micro-batched executed transactions (`1..=64` entries) from `"executed_transactions"`. */
export interface ExecutedTxBatchEvent {
  readonly _tag: "ExecutedTxBatch";
  readonly channel: "executed_transactions";
  readonly batchSeq: number;
  readonly emitMs: number;
  readonly transactions: ReadonlyArray<ExecutedTxEvent>;
}

/** Flattened typed Move event yielded by `SuiStream.executedEvents()`. */
export interface ExecutedEventItem {
  readonly checkpoint: bigint;
  readonly watermarkCheckpoint: bigint;
  /** Raw 32-byte Sui transaction digest from the wire header. */
  readonly txDigest: Uint8Array;
  /** Lowercase hex encoding of `txDigest`. */
  readonly txDigestHex: string;
  /** Zero-based index of this event within `transaction.events.events`. */
  readonly eventIndex: number;
  /** Decoded `@mysten/sui` protobuf `sui.rpc.v2.Event`. */
  readonly event: Event;
  /** Enclosing decoded `@mysten/sui` protobuf `sui.rpc.v2.ExecutedTransaction`. */
  readonly transaction: ExecutedTransaction;
}

/** Server keepalive response (`{ op: "pong", ... }`). */
export interface PongEvent {
  readonly _tag: "Pong";
  readonly ts?: number | undefined;
  readonly id?: string | number | undefined;
}

/** Non-fatal server error frame (`{ op: "error", code, message }`). */
export interface ServerErrorEvent {
  readonly _tag: "ServerError";
  readonly code: string;
  readonly message: string;
}

/** Discriminated union of all events emitted on a `SuiStream` connection. */
export type SuiStreamEvent =
  | SubscribedEvent
  | CertifiedCheckpointEvent
  | ExecutedCheckpointEvent
  | ConsensusBatchEvent
  | ExecutedTxBatchEvent
  | PongEvent
  | ServerErrorEvent;

/** Optional server-side filter for the `"consensus_blocks"` channel. */
export interface ConsensusFilter {
  /** When `true`, drops empty blocks (`tx_count == 0`) at the server relay. */
  readonly nonEmpty?: boolean | undefined;
  /** Forward only blocks authored by these validator authority indices (`0..65535`). */
  readonly authors?: ReadonlyArray<number> | undefined;
}

/** Optional server-side filter for the `"executed_transactions"` channel. */
export interface ExecutedTransactionsFilter {
  /** When `true`, forwards only transactions emitting at least one Move event (plus watermark ticks) via `has_events=1`. */
  readonly hasEvents?: boolean | undefined;
}

/** Payload for a live `subscribe` control frame (replaces active channel set). */
export interface SubscribeOptions {
  readonly channels: ReadonlyArray<Channel>;
  readonly nonEmpty?: boolean | undefined;
  /** Pass `null` or `[]` to clear an active author filter. */
  readonly authors?: ReadonlyArray<number> | null | undefined;
  /** For `executed_transactions`: forward only transactions with Move events (`has_events`). */
  readonly hasEvents?: boolean | undefined;
}

/** Options when opening a scoped WebSocket connection via `SuiStream.connect`. */
export interface ConnectOptions {
  /** Initial channels subscribed via URL query parameters (`?channels=...`). Omit to start idle. */
  readonly channels?: ReadonlyArray<Channel> | undefined;
  /** Initial `non_empty` filter for `consensus_blocks`. */
  readonly nonEmpty?: boolean | undefined;
  /** Initial `authors` filter for `consensus_blocks`. */
  readonly authors?: ReadonlyArray<number> | undefined;
  /** Initial `has_events` filter for `executed_transactions` (`?has_events=1`). */
  readonly hasEvents?: boolean | undefined;
  /**
   * When `true`, server `{ op: "error", code, message }` frames fail the event
   * stream with `SuiStreamServerError` instead of emitting `ServerErrorEvent`.
   * Default `false` on `connect`/`stream`; `true` on typed channel streams.
   */
  readonly failOnServerError?: boolean | undefined;
}

/** Options for an auto-reconnecting `SuiStream.stream` pipeline. */
export interface StreamOptions extends ConnectOptions {
  /** Override the `SuiStreamConfig.reconnectSchedule` for this stream. */
  readonly reconnectSchedule?: Schedule.Schedule<unknown, SuiStreamError> | undefined;
}
