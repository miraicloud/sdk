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

/** All 3 customer-facing ASCII channel names on `/v1/sui/mainnet/stream`. */
export const ALL_CHANNELS = [
  "certified_checkpoints",
  "executed_checkpoints",
  "consensus_blocks",
] as const;

export type Channel = (typeof ALL_CHANNELS)[number];

export type CheckpointChannel = "certified_checkpoints" | "executed_checkpoints";

export const isChannel = (value: unknown): value is Channel =>
  value === "certified_checkpoints" ||
  value === "executed_checkpoints" ||
  value === "consensus_blocks";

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
  | PongEvent
  | ServerErrorEvent;

/** Optional server-side filter for the `"consensus_blocks"` channel. */
export interface ConsensusFilter {
  /** When `true`, drops empty blocks (`tx_count == 0`) at the server relay. */
  readonly nonEmpty?: boolean | undefined;
  /** Forward only blocks authored by these validator authority indices (`0..65535`). */
  readonly authors?: ReadonlyArray<number> | undefined;
}

/** Payload for a live `subscribe` control frame (replaces active channel set). */
export interface SubscribeOptions {
  readonly channels: ReadonlyArray<Channel>;
  readonly nonEmpty?: boolean | undefined;
  /** Pass `null` or `[]` to clear an active author filter. */
  readonly authors?: ReadonlyArray<number> | null | undefined;
}

/** Options when opening a scoped WebSocket connection via `SuiStream.connect`. */
export interface ConnectOptions {
  /** Initial channels subscribed via URL query parameters (`?channels=...`). Omit to start idle. */
  readonly channels?: ReadonlyArray<Channel> | undefined;
  /** Initial `non_empty` filter for `consensus_blocks`. */
  readonly nonEmpty?: boolean | undefined;
  /** Initial `authors` filter for `consensus_blocks`. */
  readonly authors?: ReadonlyArray<number> | undefined;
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
