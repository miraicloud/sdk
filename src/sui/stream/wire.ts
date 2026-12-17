/**
 * Exact customer-facing binary and JSON control wire decoder for
 * `wss://api.mirai.cloud/v1/sui/mainnet/stream`.
 *
 * Mirrors `api/chains/sui/services/v1/sui-stream/src/wire.ts` and
 * `subscriber-core.ts` byte-for-byte.
 */

import { GrpcTypes } from "@mysten/sui/grpc";
import { Effect } from "effect";
import { bytesToHex, decodeSignedBlock } from "./bcs.js";
import {
  SuiStreamDecodeError,
  SuiStreamDecompressionError,
  SuiStreamProtocolError,
} from "./errors.js";
import {
  type CertifiedCheckpointEvent,
  type Channel,
  type CheckpointChannel,
  type ConsensusBatchEvent,
  type ConsensusBlockEvent,
  type ExecutedCheckpointEvent,
  type ExecutedEventItem,
  type ExecutedTxBatchEvent,
  type ExecutedTxEvent,
  isChannel,
  type PongEvent,
  type ServerErrorEvent,
  type SubscribedEvent,
} from "./types.js";
import { ZstdDecompressor, type ZstdError } from "../../zstd.js";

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

const asciiBytes = (s: string): Uint8Array => {
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
};

const CHANNEL_NAME_BYTES: Readonly<Record<Channel, Uint8Array>> = {
  certified_checkpoints: asciiBytes("certified_checkpoints"),
  executed_checkpoints: asciiBytes("executed_checkpoints"),
  consensus_blocks: asciiBytes("consensus_blocks"),
  executed_transactions: asciiBytes("executed_transactions"),
};

const bytesEqualAt = (buf: Uint8Array, offset: number, expected: Uint8Array): boolean => {
  if (buf.byteLength < offset + expected.byteLength) return false;
  for (let i = 0; i < expected.byteLength; i++) {
    if (buf[offset + i] !== expected[i]) return false;
  }
  return true;
};

/** RFC 8878 standalone zstd frame magic (`0xFD2FB528` LE -> `28 B5 2F FD`). */
export const isZstdFrame = (buf: Uint8Array, offset = 0): boolean =>
  buf.byteLength >= offset + 4 &&
  buf[offset] === 0x28 &&
  buf[offset + 1] === 0xb5 &&
  buf[offset + 2] === 0x2f &&
  buf[offset + 3] === 0xfd;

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

export type RawBinaryFrame =
  | RawCheckpointFrame
  | RawConsensusBatchFrame
  | RawExecutedTxBatchFrame;

const decodeAsciiChannel = (buf: Uint8Array): { readonly channel: Channel; readonly bodyOffset: number } | SuiStreamProtocolError => {
  if (buf.byteLength < 2) {
    return new SuiStreamProtocolError({
      message: `binary frame too short for wire prefix (${buf.byteLength} bytes)`,
    });
  }
  const version = buf[0]!;
  if (version !== WIRE_VERSION) {
    return new SuiStreamProtocolError({
      message: `unsupported wire version ${version} (expected ${WIRE_VERSION})`,
    });
  }
  const len = buf[1]!;
  if (buf.byteLength < 2 + len) {
    return new SuiStreamProtocolError({
      message: `binary frame truncated in channel name prefix (need ${2 + len} bytes, have ${buf.byteLength})`,
    });
  }
  if (
    len === CHANNEL_NAME_BYTES.certified_checkpoints.byteLength &&
    bytesEqualAt(buf, 2, CHANNEL_NAME_BYTES.certified_checkpoints)
  ) {
    return { channel: "certified_checkpoints", bodyOffset: 2 + len };
  }
  if (
    len === CHANNEL_NAME_BYTES.executed_checkpoints.byteLength &&
    bytesEqualAt(buf, 2, CHANNEL_NAME_BYTES.executed_checkpoints)
  ) {
    return { channel: "executed_checkpoints", bodyOffset: 2 + len };
  }
  if (
    len === CHANNEL_NAME_BYTES.consensus_blocks.byteLength &&
    bytesEqualAt(buf, 2, CHANNEL_NAME_BYTES.consensus_blocks)
  ) {
    return { channel: "consensus_blocks", bodyOffset: 2 + len };
  }
  if (
    len === CHANNEL_NAME_BYTES.executed_transactions.byteLength &&
    bytesEqualAt(buf, 2, CHANNEL_NAME_BYTES.executed_transactions)
  ) {
    return { channel: "executed_transactions", bodyOffset: 2 + len };
  }
  const rawName = new TextDecoder().decode(buf.subarray(2, 2 + len));
  return new SuiStreamProtocolError({
    message: `unknown binary frame channel "${rawName}"`,
    channel: rawName,
  });
};

/** Parse and strictly validate a raw customer-facing binary frame without decompressing payloads. */
export const parseBinaryFrame = (buf: Uint8Array): Effect.Effect<RawBinaryFrame, SuiStreamProtocolError> => {
  const prefix = decodeAsciiChannel(buf);
  if (prefix instanceof SuiStreamProtocolError) {
    return Effect.fail(prefix);
  }
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const { channel, bodyOffset } = prefix;

  if (channel === "certified_checkpoints" || channel === "executed_checkpoints") {
    const headerEnd = bodyOffset + CHECKPOINT_BODY_HEADER_BYTES;
    if (buf.byteLength < headerEnd) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `checkpoint frame truncated in 22-byte header (have ${buf.byteLength}, need >= ${headerEnd})`,
          channel,
        }),
      );
    }
    const flags = buf[bodyOffset]!;
    if ((flags & FLAG_ZSTD) === 0) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `checkpoint frame missing mandatory FLAG_ZSTD (flags=0x${flags.toString(16)})`,
          channel,
        }),
      );
    }
    const origin = buf[bodyOffset + 1]!;
    const seq = dv.getBigUint64(bodyOffset + 2, true);
    const hubMs = Number(dv.getBigUint64(bodyOffset + 10, true));
    const payloadLen = dv.getUint32(bodyOffset + 18, true);
    if (headerEnd + payloadLen !== buf.byteLength) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `checkpoint frame length mismatch: header declares ${payloadLen} payload bytes (total ${headerEnd + payloadLen}), got ${buf.byteLength}`,
          channel,
        }),
      );
    }
    if (payloadLen < 4 || !isZstdFrame(buf, headerEnd)) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `checkpoint frame payload is not a valid zstd frame (len=${payloadLen})`,
          channel,
        }),
      );
    }
    return Effect.succeed({
      _tag: "RawCheckpointFrame",
      channel,
      flags,
      origin,
      seq,
      hubMs,
      payload: buf.subarray(headerEnd),
    });
  }

  if (channel === "consensus_blocks") {
    const batchHeaderEnd = bodyOffset + CONSENSUS_CUSTOMER_BODY_HEADER_BYTES;
    if (buf.byteLength < batchHeaderEnd) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `consensus batch frame truncated in 14-byte header (have ${buf.byteLength}, need >= ${batchHeaderEnd})`,
          channel,
        }),
      );
    }
    const count = dv.getUint16(bodyOffset, true);
    if (count < 1 || count > CONSENSUS_MAX_BATCH_COUNT) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `consensus batch count ${count} out of range 1..=${CONSENSUS_MAX_BATCH_COUNT}`,
          channel,
        }),
      );
    }
    const batchSeq = dv.getUint32(bodyOffset + 2, true);
    const emitMs = Number(dv.getBigUint64(bodyOffset + 6, true));
    const entries: RawConsensusBlockEntry[] = [];
    let off = batchHeaderEnd;

    for (let i = 0; i < count; i++) {
      if (off + CONSENSUS_BLOCK_HEADER_BYTES > buf.byteLength) {
        return Effect.fail(
          new SuiStreamProtocolError({
            message: `consensus batch truncated at entry ${i}/${count} header`,
            channel,
          }),
        );
      }
      const flags = buf[off + 24]!;
      if ((flags & FLAG_ZSTD) === 0) {
        return Effect.fail(
          new SuiStreamProtocolError({
            message: `consensus block entry ${i} missing mandatory FLAG_ZSTD (flags=0x${flags.toString(16)})`,
            channel,
          }),
        );
      }
      const payloadLen = dv.getUint32(off + 28, true);
      const entryEnd = off + CONSENSUS_BLOCK_HEADER_BYTES + payloadLen;
      if (entryEnd > buf.byteLength) {
        return Effect.fail(
          new SuiStreamProtocolError({
            message: `consensus block entry ${i} payload truncated (need ${entryEnd}, have ${buf.byteLength})`,
            channel,
          }),
        );
      }
      if (payloadLen < 4 || !isZstdFrame(buf, off + CONSENSUS_BLOCK_HEADER_BYTES)) {
        return Effect.fail(
          new SuiStreamProtocolError({
            message: `consensus block entry ${i} payload is not a valid zstd frame (len=${payloadLen})`,
            channel,
          }),
        );
      }
      entries.push({
        epoch: dv.getBigUint64(off, true),
        round: dv.getUint32(off + 8, true),
        author: dv.getUint16(off + 12, true),
        txCount: dv.getUint16(off + 14, true),
        timestampMs: dv.getBigUint64(off + 16, true),
        flags,
        hasTxs: (flags & FLAG_HAS_TXS) !== 0,
        origin: buf[off + 25]!,
        reserved: dv.getUint16(off + 26, true),
        digest: buf.slice(off + 32, off + 64),
        payload: buf.subarray(off + CONSENSUS_BLOCK_HEADER_BYTES, entryEnd),
      });
      off = entryEnd;
    }

    if (off !== buf.byteLength) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `consensus batch frame has ${buf.byteLength - off} trailing byte(s)`,
          channel,
        }),
      );
    }

    return Effect.succeed({
      _tag: "RawConsensusBatchFrame",
      channel,
      batchSeq,
      emitMs,
      entries,
    });
  }

  // channel === "executed_transactions"
  const batchHeaderEnd = bodyOffset + EXECUTED_TX_CUSTOMER_BODY_HEADER_BYTES;
  if (buf.byteLength < batchHeaderEnd) {
    return Effect.fail(
      new SuiStreamProtocolError({
        message: `executed_transactions batch frame truncated in 14-byte header (have ${buf.byteLength}, need >= ${batchHeaderEnd})`,
        channel,
      }),
    );
  }
  const count = dv.getUint16(bodyOffset, true);
  if (count < 1 || count > EXECUTED_TX_MAX_BATCH_COUNT) {
    return Effect.fail(
      new SuiStreamProtocolError({
        message: `executed_transactions batch count ${count} out of range 1..=${EXECUTED_TX_MAX_BATCH_COUNT}`,
        channel,
      }),
    );
  }
  const batchSeq = dv.getUint32(bodyOffset + 2, true);
  const emitMs = Number(dv.getBigUint64(bodyOffset + 6, true));
  const entries: RawExecutedTxEntry[] = [];
  let off = batchHeaderEnd;

  for (let i = 0; i < count; i++) {
    if (off + EXECUTED_TX_HEADER_BYTES > buf.byteLength) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `executed_transactions batch truncated at entry ${i}/${count} header`,
          channel,
        }),
      );
    }
    const flags = buf[off + 18]!;
    if ((flags & FLAG_ZSTD) === 0) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `executed_transactions entry ${i} missing mandatory FLAG_ZSTD (flags=0x${flags.toString(16)})`,
          channel,
        }),
      );
    }
    const payloadLen = dv.getUint32(off + 20, true);
    const payloadStart = off + EXECUTED_TX_HEADER_BYTES;
    const entryEnd = payloadStart + payloadLen;
    if (entryEnd > buf.byteLength) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `executed_transactions entry ${i} payload truncated (need ${entryEnd}, have ${buf.byteLength})`,
          channel,
        }),
      );
    }
    if (payloadLen < 4 || !isZstdFrame(buf, payloadStart)) {
      return Effect.fail(
        new SuiStreamProtocolError({
          message: `executed_transactions entry ${i} payload is not a valid zstd frame (len=${payloadLen})`,
          channel,
        }),
      );
    }
    entries.push({
      checkpoint: dv.getBigUint64(off, true),
      watermarkCheckpoint: dv.getBigUint64(off + 8, true),
      eventCount: dv.getUint16(off + 16, true),
      flags,
      hasEvents: (flags & FLAG_HAS_EVENTS) !== 0,
      isWatermarkTick: (flags & FLAG_WATERMARK_TICK) !== 0,
      origin: buf[off + 19]!,
      digest: buf.slice(off + 24, off + 56),
      payload: buf.subarray(payloadStart, entryEnd),
    });
    off = entryEnd;
  }

  if (off !== buf.byteLength) {
    return Effect.fail(
      new SuiStreamProtocolError({
        message: `executed_transactions batch frame has ${buf.byteLength - off} trailing byte(s)`,
        channel,
      }),
    );
  }

  return Effect.succeed({
    _tag: "RawExecutedTxBatchFrame",
    channel,
    batchSeq,
    emitMs,
    entries,
  });
};

const decodeProtobufCheckpoint = (
  raw: Uint8Array,
  channel: CheckpointChannel,
): Effect.Effect<GrpcTypes.SubscribeCheckpointsResponse, SuiStreamDecodeError> =>
  Effect.try({
    try: () => GrpcTypes.SubscribeCheckpointsResponse.fromBinary(raw),
    catch: (cause) =>
      new SuiStreamDecodeError({
        message: `failed to decode SubscribeCheckpointsResponse protobuf: ${cause instanceof Error ? cause.message : String(cause)}`,
        channel,
        format: "protobuf",
        cause,
      }),
  });

const decodeProtobufTransaction = (
  raw: Uint8Array,
): Effect.Effect<GrpcTypes.SubscribeTransactionsResponse, SuiStreamDecodeError> =>
  Effect.try({
    try: () => GrpcTypes.SubscribeTransactionsResponse.fromBinary(raw),
    catch: (cause) =>
      new SuiStreamDecodeError({
        message: `failed to decode SubscribeTransactionsResponse protobuf: ${cause instanceof Error ? cause.message : String(cause)}`,
        channel: "executed_transactions",
        format: "protobuf",
        cause,
      }),
  });

/** Flatten all Move events emitted across an `ExecutedTxBatchEvent` (skipping watermark ticks and zero-event txs). */
export const flattenExecutedEvents = (batch: ExecutedTxBatchEvent): ReadonlyArray<ExecutedEventItem> => {
  const items: ExecutedEventItem[] = [];
  for (const tx of batch.transactions) {
    if (tx.transaction === undefined || tx.events.length === 0) continue;
    const transaction = tx.transaction;
    for (let i = 0; i < tx.events.length; i++) {
      const event = tx.events[i]!;
      items.push({
        checkpoint: tx.checkpoint,
        watermarkCheckpoint: tx.watermarkCheckpoint,
        txDigest: tx.digest,
        txDigestHex: tx.digestHex,
        eventIndex: event.eventIndex ?? i,
        event,
        transaction,
      });
    }
  }
  return items;
};

const mapZstdError =
  (channel: Channel) =>
  (err: ZstdError): SuiStreamDecompressionError =>
    new SuiStreamDecompressionError({
      message: err.message,
      channel,
      cause: err.cause ?? err,
    });

/** Parse, zstd-decompress, and fully decode a customer-facing binary frame into typed structs. */
export const decodeBinaryFrame: (
  buf: Uint8Array,
) => Effect.Effect<
  CertifiedCheckpointEvent | ExecutedCheckpointEvent | ConsensusBatchEvent | ExecutedTxBatchEvent,
  SuiStreamProtocolError | SuiStreamDecompressionError | SuiStreamDecodeError,
  ZstdDecompressor
> = Effect.fn("SuiStream.decodeBinaryFrame")(function* (buf: Uint8Array) {
  const zstd = yield* ZstdDecompressor;
  const frame = yield* parseBinaryFrame(buf);

  if (frame._tag === "RawCheckpointFrame") {
    const raw = yield* zstd
      .decompress(frame.payload, frame.channel)
      .pipe(Effect.mapError(mapZstdError(frame.channel)));
    const response = yield* decodeProtobufCheckpoint(raw, frame.channel);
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
    const blocks: ConsensusBlockEvent[] = [];
    for (const entry of frame.entries) {
      const rawBcs = yield* zstd
        .decompress(entry.payload, frame.channel)
        .pipe(Effect.mapError(mapZstdError(frame.channel)));
      const block = yield* decodeSignedBlock(rawBcs, frame.channel);
      blocks.push({
        epoch: entry.epoch,
        round: entry.round,
        author: entry.author,
        txCount: entry.txCount,
        timestampMs: entry.timestampMs,
        hasTxs: entry.hasTxs,
        origin: entry.origin,
        digest: entry.digest,
        digestHex: bytesToHex(entry.digest),
        compressedBytes: entry.payload.byteLength,
        rawBytes: rawBcs.byteLength,
        block,
      });
    }

    return {
      _tag: "ConsensusBatch",
      batchSeq: frame.batchSeq,
      emitMs: frame.emitMs,
      blocks,
    } satisfies ConsensusBatchEvent;
  }

  const transactions: ExecutedTxEvent[] = [];
  for (const entry of frame.entries) {
    const raw = yield* zstd
      .decompress(entry.payload, frame.channel)
      .pipe(Effect.mapError(mapZstdError(frame.channel)));
    const response = yield* decodeProtobufTransaction(raw);
    transactions.push({
      checkpoint: entry.checkpoint,
      watermarkCheckpoint: entry.watermarkCheckpoint,
      eventCount: entry.eventCount,
      hasEvents: entry.hasEvents,
      isWatermarkTick: entry.isWatermarkTick,
      origin: entry.origin,
      digest: entry.digest,
      digestHex: bytesToHex(entry.digest),
      compressedLen: entry.payload.byteLength,
      rawLen: raw.byteLength,
      response,
      transaction: response.transaction,
      watermark: response.watermark,
      events: response.transaction?.events?.events ?? [],
    });
  }

  return {
    _tag: "ExecutedTxBatch",
    channel: "executed_transactions",
    batchSeq: frame.batchSeq,
    emitMs: frame.emitMs,
    transactions,
  } satisfies ExecutedTxBatchEvent;
});

/** Parse a server JSON control frame (`subscribed`, `pong`, `error`). */
export const decodeTextFrame: (
  text: string,
) => Effect.Effect<
  SubscribedEvent | PongEvent | ServerErrorEvent,
  SuiStreamProtocolError | SuiStreamDecodeError
> = Effect.fn("SuiStream.decodeTextFrame")(function* (text: string) {
  const parsed = yield* Effect.try({
    try: () => JSON.parse(text) as unknown,
    catch: (cause) =>
      new SuiStreamDecodeError({
        message: `failed to parse server JSON control frame: ${cause instanceof Error ? cause.message : String(cause)}`,
        format: "json",
        cause,
      }),
  });

  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return yield* new SuiStreamProtocolError({
      message: "server control frame must be a JSON object",
    });
  }

  const obj = parsed as Record<string, unknown>;
  const op = obj.op;

  if (op === "subscribed") {
    if (!Array.isArray(obj.channels) || !obj.channels.every(isChannel)) {
      return yield* new SuiStreamProtocolError({
        message: `invalid "channels" in server subscribed frame`,
        detail: text,
      });
    }
    if (obj.compression !== "zstd") {
      return yield* new SuiStreamProtocolError({
        message: `unexpected compression "${String(obj.compression)}" in server subscribed frame (expected "zstd")`,
        detail: text,
      });
    }
    return {
      _tag: "Subscribed",
      channels: obj.channels,
      compression: "zstd",
    } satisfies SubscribedEvent;
  }

  if (op === "pong") {
    const id =
      typeof obj.id === "number" || typeof obj.id === "string"
        ? obj.id
        : undefined;
    const ts =
      typeof obj.ts === "number"
        ? obj.ts
        : typeof obj.id === "number"
          ? obj.id
          : undefined;
    return {
      _tag: "Pong",
      ...(ts !== undefined ? { ts } : {}),
      ...(id !== undefined ? { id } : {}),
    } satisfies PongEvent;
  }

  if (op === "error") {
    const code = typeof obj.code === "string" ? obj.code : "SERVER_ERROR";
    const message = typeof obj.message === "string" ? obj.message : "unknown server error";
    return {
      _tag: "ServerError",
      code,
      message,
    } satisfies ServerErrorEvent;
  }

  return yield* new SuiStreamProtocolError({
    message: `unknown server control op "${String(op)}"`,
    detail: text,
  });
});
