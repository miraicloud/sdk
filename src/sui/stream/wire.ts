/**
 * Exact customer-facing binary data and control wire decoder for
 * `wss://api.mirai.cloud/v1/sui/mainnet/stream`.
 *
 * Mirrors `api/chains/sui/services/v1/sui-stream/src/wire.ts` and
 * `subscriber-core.ts` byte-for-byte.
 */

import { GrpcTypes } from "@mysten/sui/grpc";
import { Effect, Iterable } from "effect";
import { decodeControlFrame } from "./control.js";
import { bytesToHex, decodeSignedBlock } from "./bcs.js";
import { SuiStreamDecodeError, SuiStreamDecompressionError, SuiStreamProtocolError } from "./errors.js";
import {
  type CertifiedCheckpointEvent,
  type Channel,
  type SuiStreamEvent,
  type CheckpointChannel,
  type ConsensusBatchEvent,
  type ConsensusBlockEvent,
  type ExecutedCheckpointEvent,
  type ExecutedTxBatchEvent,
  type ExecutedTxEvent,
  ALL_CHANNELS,
} from "./types.js";
import { ZstdDecompressor } from "../../zstd.js";

export const WIRE_VERSION = 1;
export const FLAG_ZSTD = 0x01;
export const FLAG_HAS_TXS = 0x02;
export const FLAG_HAS_EVENTS = 0x02;
export const FLAG_WATERMARK_TICK = 0x04;

export const CHECKPOINT_BODY_HEADER_BYTES = 22;
export const CONSENSUS_CUSTOMER_BODY_HEADER_BYTES = 14;
export const CONSENSUS_BLOCK_HEADER_BYTES = 64;
export const CONSENSUS_MAX_BATCH_COUNT = 20;
export const EXECUTED_TX_CUSTOMER_BODY_HEADER_BYTES = 14;
export const EXECUTED_TX_HEADER_BYTES = 56;
export const EXECUTED_TX_MAX_BATCH_COUNT = 64;

// Match the fixed ASCII prefix directly. Return the canonical channel
// string without allocating a decoded string or byte view for every frame.
function frameChannel(buf: Uint8Array): Channel | undefined {
  outer: for (const channel of ALL_CHANNELS) {
    if (buf[1] !== channel.length) continue;
    for (let i = 0; i < channel.length; i++) {
      if (buf[i + 2] !== channel.charCodeAt(i)) continue outer;
    }
    return channel;
  }
  return undefined;
}

/** RFC 8878 standalone zstd frame magic. */
export const isZstdFrame = (buf: Uint8Array, offset = 0): boolean =>
  Number.isInteger(offset) &&
  offset >= 0 &&
  buf[offset] === 0x28 && buf[offset + 1] === 0xb5 && buf[offset + 2] === 0x2f && buf[offset + 3] === 0xfd;

export interface RawCheckpointFrame {
  readonly _tag: "RawCheckpointFrame";
  readonly channel: CheckpointChannel;
  readonly flags: number;
  readonly origin: number;
  readonly seq: bigint;
  readonly hubMs: number;
  readonly payload: Uint8Array;
}

export interface RawConsensusBlockEntry {
  readonly epoch: bigint;
  readonly round: number;
  readonly author: number;
  readonly txCount: number;
  readonly timestampMs: bigint;
  readonly flags: number;
  readonly hasTxs: boolean;
  readonly origin: number;
  readonly reserved: number;
  readonly digest: Uint8Array;
  readonly payload: Uint8Array;
}

export interface RawConsensusBatchFrame {
  readonly _tag: "RawConsensusBatchFrame";
  readonly channel: "consensus_blocks";
  readonly batchSeq: number;
  readonly emitMs: number;
  readonly entries: ReadonlyArray<RawConsensusBlockEntry>;
}

export interface RawExecutedTxEntry {
  readonly checkpoint: bigint;
  readonly watermarkCheckpoint: bigint;
  readonly eventCount: number;
  readonly flags: number;
  readonly hasEvents: boolean;
  readonly isWatermarkTick: boolean;
  readonly origin: number;
  readonly digest: Uint8Array;
  readonly payload: Uint8Array;
}

export interface RawExecutedTxBatchFrame {
  readonly _tag: "RawExecutedTxBatchFrame";
  readonly channel: "executed_transactions";
  readonly batchSeq: number;
  readonly emitMs: number;
  readonly entries: ReadonlyArray<RawExecutedTxEntry>;
}

export type RawBinaryFrame = RawCheckpointFrame | RawConsensusBatchFrame | RawExecutedTxBatchFrame;

/** Parse and strictly validate a raw customer-facing data frame without decompressing payloads. */
export const parseBinaryFrame = Effect.fnUntraced(function* (
  buf: Uint8Array,
): Effect.fn.Return<RawBinaryFrame, SuiStreamProtocolError> {
  if (buf.byteLength < 2) {
    return yield* new SuiStreamProtocolError({
      message: `binary frame too short for wire prefix (${buf.byteLength} bytes)`,
    });
  }
  if (buf[0] !== WIRE_VERSION) {
    return yield* new SuiStreamProtocolError({
      message: `unsupported wire version ${buf[0]} (expected ${WIRE_VERSION})`,
    });
  }
  const bodyOffset = 2 + buf[1]!;
  if (buf.byteLength < bodyOffset) {
    return yield* new SuiStreamProtocolError({
      message: `binary frame truncated in channel name prefix (need ${bodyOffset} bytes, have ${buf.byteLength})`,
    });
  }
  const channel = frameChannel(buf);
  if (!channel) return yield* new SuiStreamProtocolError({ message: "unknown binary frame channel" });
  const invalid = (message: string) => new SuiStreamProtocolError({ message, channel });

  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  if (channel === "certified_checkpoints" || channel === "executed_checkpoints") {
    const headerEnd = bodyOffset + CHECKPOINT_BODY_HEADER_BYTES;
    if (buf.byteLength < headerEnd) {
      return yield* invalid(
        `checkpoint frame truncated in 22-byte header (have ${buf.byteLength}, need >= ${headerEnd})`,
      );
    }
    const flags = buf[bodyOffset]!;
    if ((flags & FLAG_ZSTD) === 0) {
      return yield* invalid(`checkpoint frame missing mandatory FLAG_ZSTD (flags=0x${flags.toString(16)})`);
    }
    const payloadLen = dv.getUint32(bodyOffset + 18, true);
    if (headerEnd + payloadLen !== buf.byteLength) {
      return yield* invalid(
        `checkpoint frame length mismatch: header declares ${payloadLen} payload bytes (total ${headerEnd + payloadLen}), got ${buf.byteLength}`,
      );
    }
    const payload = buf.subarray(headerEnd);
    if (!isZstdFrame(payload)) {
      return yield* invalid(`checkpoint frame payload is not a valid zstd frame (len=${payloadLen})`);
    }
    return {
      _tag: "RawCheckpointFrame",
      channel,
      flags,
      origin: buf[bodyOffset + 1]!,
      seq: dv.getBigUint64(bodyOffset + 2, true),
      hubMs: Number(dv.getBigUint64(bodyOffset + 10, true)),
      payload,
    };
  }

  const consensus = channel === "consensus_blocks";
  const batch = consensus ? "consensus" : channel;
  const batchSize = consensus ? CONSENSUS_CUSTOMER_BODY_HEADER_BYTES : EXECUTED_TX_CUSTOMER_BODY_HEADER_BYTES;
  const maxCount = consensus ? CONSENSUS_MAX_BATCH_COUNT : EXECUTED_TX_MAX_BATCH_COUNT;
  const entrySize = consensus ? CONSENSUS_BLOCK_HEADER_BYTES : EXECUTED_TX_HEADER_BYTES;
  let offset = bodyOffset + batchSize;
  if (buf.byteLength < offset) {
    return yield* invalid(
      `${batch} batch frame truncated in ${batchSize}-byte header (have ${buf.byteLength}, need >= ${offset})`,
    );
  }
  const count = dv.getUint16(bodyOffset, true);
  if (count < 1 || count > maxCount) {
    return yield* invalid(`${batch} batch count ${count} out of range 1..=${maxCount}`);
  }
  const batchSeq = dv.getUint32(bodyOffset + 2, true);
  const emitMs = Number(dv.getBigUint64(bodyOffset + 6, true));

  // Entries are variable length. Advance the cursor sequentially, validating all
  // framing before any decompressor or payload decoder is invoked.
  const readEntries = <A>(fields: (start: number, flags: number) => A) =>
    Effect.forEach(
      Iterable.range(0, count - 1),
      Effect.fnUntraced(function* (i) {
        const start = offset;
        const payloadStart = start + entrySize;
        if (payloadStart > buf.byteLength) {
          return yield* invalid(`${batch} batch truncated at entry ${i}/${count} header`);
        }
        const label = `${consensus ? "consensus block" : channel} entry ${i}`;
        const flagOffset = start + (consensus ? 24 : 18);
        const flags = buf[flagOffset]!;
        if ((flags & FLAG_ZSTD) === 0) {
          return yield* invalid(`${label} missing mandatory FLAG_ZSTD (flags=0x${flags.toString(16)})`);
        }
        // The last 36 bytes of both headers are the payload length and digest.
        const payloadLen = dv.getUint32(payloadStart - 36, true);
        offset = payloadStart + payloadLen;
        if (offset > buf.byteLength) {
          return yield* invalid(`${label} payload truncated (need ${offset}, have ${buf.byteLength})`);
        }
        const payload = buf.subarray(payloadStart, offset);
        if (!isZstdFrame(payload)) {
          return yield* invalid(`${label} payload is not a valid zstd frame (len=${payloadLen})`);
        }
        if (i === count - 1 && offset !== buf.byteLength) {
          return yield* invalid(`${batch} batch frame has ${buf.byteLength - offset} trailing byte(s)`);
        }
        return {
          ...fields(start, flags),
          flags,
          origin: buf[flagOffset + 1]!,
          digest: buf.slice(payloadStart - 32, payloadStart),
          payload,
        };
      }),
      { concurrency: 1 },
    );

  if (channel === "consensus_blocks") {
    const entries = yield* readEntries((start, flags) => ({
      epoch: dv.getBigUint64(start, true),
      round: dv.getUint32(start + 8, true),
      author: dv.getUint16(start + 12, true),
      txCount: dv.getUint16(start + 14, true),
      timestampMs: dv.getBigUint64(start + 16, true),
      hasTxs: (flags & FLAG_HAS_TXS) !== 0,
      reserved: dv.getUint16(start + 26, true),
    }));
    return { _tag: "RawConsensusBatchFrame", channel, batchSeq, emitMs, entries };
  }
  const entries = yield* readEntries((start, flags) => ({
    checkpoint: dv.getBigUint64(start, true),
    watermarkCheckpoint: dv.getBigUint64(start + 8, true),
    eventCount: dv.getUint16(start + 16, true),
    hasEvents: (flags & FLAG_HAS_EVENTS) !== 0,
    isWatermarkTick: (flags & FLAG_WATERMARK_TICK) !== 0,
  }));
  return { _tag: "RawExecutedTxBatchFrame", channel, batchSeq, emitMs, entries };
});

const decodeProtobuf = <A>(
  type: { readonly typeName: string; fromBinary(bytes: Uint8Array): A },
  raw: Uint8Array,
  channel: Channel,
): Effect.Effect<A, SuiStreamDecodeError> =>
  Effect.try({
    try: () => type.fromBinary(raw),
    catch: (cause) =>
      new SuiStreamDecodeError({
        message: `failed to decode ${type.typeName.split(".").at(-1)} protobuf: ${cause instanceof Error ? cause.message : String(cause)}`,
        channel,
        format: "protobuf",
        cause,
      }),
  });

/** Decode a binary control or decompress and decode a data frame. */
export const decodeBinaryFrame: (
  buf: Uint8Array,
) => Effect.Effect<
  SuiStreamEvent,
  SuiStreamProtocolError | SuiStreamDecompressionError | SuiStreamDecodeError,
  ZstdDecompressor
> = Effect.fn("SuiStream.decodeBinaryFrame")(function* (buf: Uint8Array) {
  if ((buf[0] ?? 0) >= 0x80) return yield* decodeControlFrame(buf);
  const zstd = yield* ZstdDecompressor;
  const frame = yield* parseBinaryFrame(buf);
  const decompress = (payload: Uint8Array) =>
    zstd.decompress(payload, frame.channel).pipe(
      Effect.mapError(
        (err) =>
          new SuiStreamDecompressionError({
            message: err.message,
            channel: frame.channel,
            cause: err.cause ?? err,
          }),
      ),
    );

  if (frame._tag === "RawCheckpointFrame") {
    const raw = yield* decompress(frame.payload);
    const response = yield* decodeProtobuf(GrpcTypes.SubscribeCheckpointsResponse, raw, frame.channel);
    const base = {
      seq: frame.seq,
      hubMs: frame.hubMs,
      origin: frame.origin,
      compressedBytes: frame.payload.byteLength,
      rawBytes: raw.byteLength,
      response,
      checkpoint: response.checkpoint,
    };
    if (frame.channel === "certified_checkpoints") {
      return { _tag: "CertifiedCheckpoint", ...base } satisfies CertifiedCheckpointEvent;
    }
    return { _tag: "ExecutedCheckpoint", ...base } satisfies ExecutedCheckpointEvent;
  }

  if (frame._tag === "RawConsensusBatchFrame") {
    const blocks = yield* Effect.forEach(
      frame.entries,
      Effect.fnUntraced(function* (entry) {
        const rawBcs = yield* decompress(entry.payload);
        const block = yield* decodeSignedBlock(rawBcs, frame.channel);
        let hex: string | undefined;
        return {
          epoch: entry.epoch,
          round: entry.round,
          author: entry.author,
          txCount: entry.txCount,
          timestampMs: entry.timestampMs,
          hasTxs: entry.hasTxs,
          origin: entry.origin,
          digest: entry.digest,
          get digestHex(): string { return hex ??= bytesToHex(this.digest); },
          compressedBytes: entry.payload.byteLength,
          rawBytes: rawBcs.byteLength,
          block,
        } satisfies ConsensusBlockEvent;
      }),
    );

    return {
      _tag: "ConsensusBatch",
      batchSeq: frame.batchSeq,
      emitMs: frame.emitMs,
      blocks,
    } satisfies ConsensusBatchEvent;
  }

  const transactions = yield* Effect.forEach(
    frame.entries,
    Effect.fnUntraced(function* (entry) {
      const raw = yield* decompress(entry.payload);
      const response = yield* decodeProtobuf(GrpcTypes.SubscribeTransactionsResponse, raw, frame.channel);
      let hex: string | undefined;
      return {
        checkpoint: entry.checkpoint,
        watermarkCheckpoint: entry.watermarkCheckpoint,
        eventCount: entry.eventCount,
        hasEvents: entry.hasEvents,
        isWatermarkTick: entry.isWatermarkTick,
        origin: entry.origin,
        digest: entry.digest,
        get digestHex(): string { return hex ??= bytesToHex(this.digest); },
        compressedLen: entry.payload.byteLength,
        rawLen: raw.byteLength,
        response,
        transaction: response.transaction,
        watermark: response.watermark,
        events: response.transaction?.events?.events ?? [],
      } satisfies ExecutedTxEvent;
    }),
  );

  return {
    _tag: "ExecutedTxBatch",
    channel: "executed_transactions",
    batchSeq: frame.batchSeq,
    emitMs: frame.emitMs,
    transactions,
  } satisfies ExecutedTxBatchEvent;
});

export { decodeControlFrame };
export { encodeControlFrame, type ClientControl, type ServerControl } from "./control-frame.js";
export { flattenExecutedEvents } from "./events.js";
