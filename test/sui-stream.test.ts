/**
 * Comprehensive unit + local Bun WebSocket E2E test suite for `@miraicloud/sdk/sui/stream`.
 */

import { describe, expect, test } from "bun:test";
import { GrpcTypes } from "@mysten/sui/grpc";
import {
  Cause,
  Duration,
  Effect,
  Exit,
  Fiber,
  Layer,
  Random,
  Redacted,
  Schedule,
  Scope,
  Stream,
} from "effect";
import { Socket } from "effect/socket";
import { TestClock } from "effect/testing";
import * as RootSdk from "../src/index.js";
import * as SuiSdk from "../src/sui/index.js";
import {
  ALL_CHANNELS,
  type BlockVersion,
  buildStreamUrl,
  bytesToHex,
  decodeBinaryFrame,
  decodeSignedBlock,
  decodeSignedBlockSync,
  decodeTextFrame,
  DEFAULT_SUI_STREAM_ENDPOINT,
  defaultReconnectSchedule,
  FLAG_HAS_EVENTS,
  FLAG_HAS_TXS,
  FLAG_WATERMARK_TICK,
  FLAG_ZSTD,
  flattenExecutedEvents,
  parseBinaryFrame,
  SuiStream,
  SuiStreamClosedError,
  SuiStreamConfig,
  SuiStreamConnectionError,
  type SuiStreamError,
  type SuiStreamEvent,
  SuiStreamServerError,
  type WebSocketEventLike,
  type WebSocketLike,
  WIRE_VERSION,
  ZstdDecompressor,
} from "../src/sui/stream/index.js";

// ---- Test binary & BCS encoders (matching sui-tree/consensus/core/src/block.rs & api/chains/sui/services/v1/sui-stream/src/wire.ts) ----

const pushUleb128 = (out: number[], v: number): void => {
  let n = v >>> 0;
  while (n >= 0x80) {
    out.push((n & 0x7f) | 0x80);
    n >>>= 7;
  }
  out.push(n);
};

const pushU16LE = (out: number[], v: number): void => {
  out.push(v & 0xff, (v >>> 8) & 0xff);
};

const pushU32LE = (out: number[], v: number): void => {
  out.push(v & 0xff, (v >>> 8) & 0xff, (v >>> 16) & 0xff, (v >>> 24) & 0xff);
};

const pushU64LE = (out: number[], v: bigint): void => {
  const buf = new ArrayBuffer(8);
  new DataView(buf).setBigUint64(0, v, true);
  const u8 = new Uint8Array(buf);
  for (let i = 0; i < 8; i++) out.push(u8[i]!);
};

interface TestBlockRef {
  readonly round: number;
  readonly author: number;
  readonly digest: Uint8Array;
}

interface TestSignedBlockSpec {
  readonly version: BlockVersion;
  readonly epoch: bigint;
  readonly round: number;
  readonly author: number;
  readonly timestampMs: bigint;
  readonly ancestors?: ReadonlyArray<TestBlockRef>;
  readonly transactions?: ReadonlyArray<Uint8Array>;
  readonly transactionVotes?: ReadonlyArray<{ readonly blockRef: TestBlockRef; readonly rejects: ReadonlyArray<number> }>;
  readonly transactionVotesCutoffRound?: number;
  readonly commitVotes?: ReadonlyArray<{ readonly index: number; readonly digest: Uint8Array }>;
  readonly misbehaviorReports?: ReadonlyArray<{ readonly target: number; readonly blockRef: TestBlockRef }>;
  readonly signature?: Uint8Array;
}

const pushBlockRef = (out: number[], ref: TestBlockRef): void => {
  pushU32LE(out, ref.round);
  pushU32LE(out, ref.author);
  for (const b of ref.digest) out.push(b);
};

const encodeSignedBlockBcs = (spec: TestSignedBlockSpec): Uint8Array => {
  const out: number[] = [];
  const variant = spec.version === "V1" ? 0 : spec.version === "V2" ? 1 : 2;
  pushUleb128(out, variant);
  pushU64LE(out, spec.epoch);
  pushU32LE(out, spec.round);
  pushU32LE(out, spec.author);
  pushU64LE(out, spec.timestampMs);

  const ancestors = spec.ancestors ?? [];
  pushUleb128(out, ancestors.length);
  for (const a of ancestors) pushBlockRef(out, a);

  const txs = spec.transactions ?? [];
  pushUleb128(out, txs.length);
  for (const tx of txs) {
    pushUleb128(out, tx.byteLength);
    for (const b of tx) out.push(b);
  }

  if (spec.version === "V2" || spec.version === "V3") {
    const votes = spec.transactionVotes ?? [];
    pushUleb128(out, votes.length);
    for (const v of votes) {
      pushBlockRef(out, v.blockRef);
      pushUleb128(out, v.rejects.length);
      for (const r of v.rejects) pushU16LE(out, r);
    }
  }
  if (spec.version === "V3") {
    pushU32LE(out, spec.transactionVotesCutoffRound ?? 0);
  }

  const commitVotes = spec.commitVotes ?? [];
  pushUleb128(out, commitVotes.length);
  for (const cv of commitVotes) {
    pushU32LE(out, cv.index);
    for (const b of cv.digest) out.push(b);
  }

  const reports = spec.misbehaviorReports ?? [];
  pushUleb128(out, reports.length);
  for (const rep of reports) {
    pushU32LE(out, rep.target);
    pushUleb128(out, 0); // MisbehaviorProof::InvalidBlock
    pushBlockRef(out, rep.blockRef);
  }

  const sig = spec.signature ?? new Uint8Array(64).fill(0xab);
  pushUleb128(out, sig.byteLength);
  for (const b of sig) out.push(b);

  return new Uint8Array(out);
};

const encodeCustomerCheckpointFrame = (
  channel: "certified_checkpoints" | "executed_checkpoints",
  seq: bigint,
  hubMs: number,
  origin: number,
  compressedPayload: Uint8Array,
  flags = FLAG_ZSTD,
): Uint8Array => {
  const chBytes = new TextEncoder().encode(channel);
  const bodyOff = 2 + chBytes.byteLength;
  const headerBytes = bodyOff + 22;
  const out = new Uint8Array(headerBytes + compressedPayload.byteLength);
  const dv = new DataView(out.buffer);
  out[0] = WIRE_VERSION;
  out[1] = chBytes.byteLength;
  out.set(chBytes, 2);
  out[bodyOff] = flags;
  out[bodyOff + 1] = origin;
  dv.setBigUint64(bodyOff + 2, seq, true);
  dv.setBigUint64(bodyOff + 10, BigInt(hubMs), true);
  dv.setUint32(bodyOff + 18, compressedPayload.byteLength, true);
  out.set(compressedPayload, headerBytes);
  return out;
};

interface TestConsensusWireEntry {
  readonly epoch: bigint;
  readonly round: number;
  readonly author: number;
  readonly txCount: number;
  readonly timestampMs: bigint;
  readonly origin: number;
  readonly digest: Uint8Array;
  readonly compressedPayload: Uint8Array;
  readonly flags?: number;
}

const encodeCustomerConsensusBatchFrame = (
  batchSeq: number,
  emitMs: number,
  entries: ReadonlyArray<TestConsensusWireEntry>,
): Uint8Array => {
  const chBytes = new TextEncoder().encode("consensus_blocks");
  const bodyOff = 2 + chBytes.byteLength; // 18
  let total = bodyOff + 14;
  for (const e of entries) total += 64 + e.compressedPayload.byteLength;
  const out = new Uint8Array(total);
  const dv = new DataView(out.buffer);
  out[0] = WIRE_VERSION;
  out[1] = chBytes.byteLength;
  out.set(chBytes, 2);
  dv.setUint16(bodyOff, entries.length, true);
  dv.setUint32(bodyOff + 2, batchSeq, true);
  dv.setBigUint64(bodyOff + 6, BigInt(emitMs), true);
  let off = bodyOff + 14;
  for (const e of entries) {
    dv.setBigUint64(off, e.epoch, true);
    dv.setUint32(off + 8, e.round, true);
    dv.setUint16(off + 12, e.author, true);
    dv.setUint16(off + 14, e.txCount, true);
    dv.setBigUint64(off + 16, e.timestampMs, true);
    out[off + 24] = e.flags ?? (FLAG_ZSTD | (e.txCount > 0 ? FLAG_HAS_TXS : 0));
    out[off + 25] = e.origin;
    dv.setUint16(off + 26, 0, true);
    dv.setUint32(off + 28, e.compressedPayload.byteLength, true);
    out.set(e.digest, off + 32);
    out.set(e.compressedPayload, off + 64);
    off += 64 + e.compressedPayload.byteLength;
  }
  return out;
};

const makeCheckpointProtoBytes = (seq: bigint, digest: string, epoch = 750n): Uint8Array => {
  const msg = GrpcTypes.SubscribeCheckpointsResponse.create({
    cursor: seq,
    checkpoint: {
      sequenceNumber: seq,
      digest,
      summary: {
        epoch,
        sequenceNumber: seq,
        totalNetworkTransactions: seq * 10n,
      },
    },
  });
  return GrpcTypes.SubscribeCheckpointsResponse.toBinary(msg);
};

interface TestExecutedTxWireEntry {
  readonly checkpoint: bigint;
  readonly watermarkCheckpoint: bigint;
  readonly eventCount: number;
  readonly origin: number;
  readonly digest: Uint8Array;
  readonly compressedPayload: Uint8Array;
  readonly flags?: number;
}

const encodeCustomerExecutedTxBatchFrame = (
  batchSeq: number,
  emitMs: number,
  entries: ReadonlyArray<TestExecutedTxWireEntry>,
  countOverride?: number,
): Uint8Array => {
  const chBytes = new TextEncoder().encode("executed_transactions");
  const bodyOff = 2 + chBytes.byteLength; // 23
  let total = bodyOff + 14;
  for (const e of entries) total += 56 + e.compressedPayload.byteLength;
  const out = new Uint8Array(total);
  const dv = new DataView(out.buffer);
  out[0] = WIRE_VERSION;
  out[1] = chBytes.byteLength;
  out.set(chBytes, 2);
  dv.setUint16(bodyOff, countOverride ?? entries.length, true);
  dv.setUint32(bodyOff + 2, batchSeq, true);
  dv.setBigUint64(bodyOff + 6, BigInt(emitMs), true);
  let off = bodyOff + 14;
  for (const e of entries) {
    dv.setBigUint64(off, e.checkpoint, true);
    dv.setBigUint64(off + 8, e.watermarkCheckpoint, true);
    dv.setUint16(off + 16, e.eventCount, true);
    out[off + 18] = e.flags ?? (FLAG_ZSTD | (e.eventCount > 0 ? FLAG_HAS_EVENTS : 0));
    out[off + 19] = e.origin;
    dv.setUint32(off + 20, e.compressedPayload.byteLength, true);
    out.set(e.digest, off + 24);
    out.set(e.compressedPayload, off + 56);
    off += 56 + e.compressedPayload.byteLength;
  }
  return out;
};

const makeExecutedTxProtoBytes = (
  checkpoint: bigint,
  watermarkCheckpoint: bigint,
  txDigest?: string,
  events: ReadonlyArray<{ readonly packageId: string; readonly module: string; readonly eventType: string; readonly eventIndex?: number }> = [],
): Uint8Array => {
  const msg = GrpcTypes.SubscribeTransactionsResponse.create({
    watermark: {
      checkpoint: watermarkCheckpoint,
      cursor: new Uint8Array([1, 2, 3, 4]),
    },
    ...(txDigest !== undefined
      ? {
          transaction: {
            digest: txDigest,
            checkpoint,
            transactionIndex: 3n,
            ...(events.length > 0
              ? {
                  events: {
                    events: events.map((ev) => ({
                      packageId: ev.packageId,
                      module: ev.module,
                      eventType: ev.eventType,
                      ...(ev.eventIndex !== undefined ? { eventIndex: ev.eventIndex } : {}),
                    })),
                  },
                }
              : {}),
          },
        }
      : {}),
  });
  return GrpcTypes.SubscribeTransactionsResponse.toBinary(msg);
};

// ---- 1. BCS SignedBlock tests ----

describe("SignedBlock BCS decoder (Block::V1, V2, V3)", () => {
  test("decodes V1, V2, and V3 blocks (empty and multi-tx, commit votes, transaction votes, cutoff round, misbehavior reports)", async () => {
    const ancestors: TestBlockRef[] = [
      { round: 99, author: 0, digest: new Uint8Array(32).fill(0x11) },
      { round: 99, author: 1, digest: new Uint8Array(32).fill(0x22) },
      { round: 98, author: 2, digest: new Uint8Array(32).fill(0x33) },
    ];
    const tx1 = new TextEncoder().encode("sui-tx-payload-alpha");
    const tx2 = new TextEncoder().encode("sui-tx-payload-beta-longer");
    const commitDigest = new Uint8Array(32).fill(0xcd);
    const reportDigest = new Uint8Array(32).fill(0xee);
    const sig = new Uint8Array(64).fill(0x7f);

    for (const version of ["V1", "V2", "V3"] as const) {
      // Empty block
      const emptyBcs = encodeSignedBlockBcs({
        version,
        epoch: 1234n,
        round: 100,
        author: 7,
        timestampMs: 1_760_000_000_123n,
        ancestors,
        transactions: [],
        signature: sig,
      });
      const empty = await Effect.runPromise(decodeSignedBlock(emptyBcs));
      expect(empty.version).toBe(version);
      expect(empty.epoch).toBe(1234n);
      expect(empty.round).toBe(100);
      expect(empty.author).toBe(7);
      expect(empty.timestampMs).toBe(1_760_000_000_123n);
      expect(empty.ancestors).toHaveLength(3);
      expect(empty.ancestors[0]!.digestHex).toBe("11".repeat(32));
      expect(empty.transactions).toHaveLength(0);
      expect(empty.commitVotes).toHaveLength(0);
      expect(empty.misbehaviorReports).toHaveLength(0);
      expect(empty.signature).toEqual(sig);
      expect(empty.rawBcs).toEqual(emptyBcs);

      // Rich multi-tx block with votes & reports
      const richBcs = encodeSignedBlockBcs({
        version,
        epoch: 1234n,
        round: 101,
        author: 12,
        timestampMs: 1_760_000_000_456n,
        ancestors,
        transactions: [tx1, tx2],
        transactionVotes: [{ blockRef: ancestors[0]!, rejects: [0, 3, 65535] }],
        transactionVotesCutoffRound: 95,
        commitVotes: [{ index: 4200, digest: commitDigest }],
        misbehaviorReports: [{ target: 9, blockRef: { round: 97, author: 9, digest: reportDigest } }],
        signature: sig,
      });
      const rich = await Effect.runPromise(decodeSignedBlock(richBcs));
      expect(rich.version).toBe(version);
      expect(rich.transactions).toHaveLength(2);
      expect(rich.transactions[0]!.data).toEqual(tx1);
      expect(rich.transactions[1]!.data).toEqual(tx2);
      expect(rich.commitVotes).toHaveLength(1);
      expect(rich.commitVotes[0]!.index).toBe(4200);
      expect(rich.commitVotes[0]!.digestHex).toBe("cd".repeat(32));
      expect(rich.misbehaviorReports).toHaveLength(1);
      expect(rich.misbehaviorReports[0]!.target).toBe(9);
      expect(rich.misbehaviorReports[0]!.proof._tag).toBe("InvalidBlock");
      expect(rich.misbehaviorReports[0]!.proof.blockRef.digestHex).toBe("ee".repeat(32));

      if (version === "V1") {
        expect(rich.transactionVotes).toHaveLength(0);
        expect(rich.transactionVotesCutoffRound).toBe(0);
      } else if (version === "V2") {
        expect(rich.transactionVotes).toHaveLength(1);
        expect(rich.transactionVotes[0]!.rejects).toEqual([0, 3, 65535]);
        expect(rich.transactionVotesCutoffRound).toBe(0);
      } else {
        expect(rich.transactionVotes).toHaveLength(1);
        expect(rich.transactionVotes[0]!.rejects).toEqual([0, 3, 65535]);
        expect(rich.transactionVotesCutoffRound).toBe(95);
      }
    }
  });

  test("decodes multi-byte ULEB128 (>127 ancestors) accurately", async () => {
    const ancestors: TestBlockRef[] = Array.from({ length: 150 }, (_, i) => ({
      round: 500,
      author: i,
      digest: new Uint8Array(32).fill(i & 0xff),
    }));
    const raw = encodeSignedBlockBcs({
      version: "V3",
      epoch: 1332n,
      round: 501,
      author: 5,
      timestampMs: 1_800_000_000_000n,
      ancestors,
      transactions: [new Uint8Array([1, 2, 3])],
      transactionVotesCutoffRound: 490,
    });
    const decoded = await Effect.runPromise(decodeSignedBlock(raw));
    expect(decoded.ancestors).toHaveLength(150);
    expect(decoded.ancestors[149]!.author).toBe(149);
    expect(decoded.ancestors[149]!.digestHex).toBe((149).toString(16).padStart(2, "0").repeat(32));
    expect(decoded.transactions).toHaveLength(1);
    expect(decoded.transactionVotesCutoffRound).toBe(490);
  });

  test("rejects malformed, truncated, non-canonical ULEB128, and trailing-byte BCS with SuiStreamDecodeError", async () => {
    const valid = encodeSignedBlockBcs({
      version: "V2",
      epoch: 1n,
      round: 1,
      author: 0,
      timestampMs: 1000n,
    });
    const withTrailing = new Uint8Array(valid.byteLength + 1);
    withTrailing.set(valid, 0);
    withTrailing[valid.byteLength] = 0xff;

    const badCases: Uint8Array[] = [
      new Uint8Array([]),
      new Uint8Array([3, 0, 0, 0]), // unknown variant 3
      new Uint8Array([0x80, 0x00]), // non-canonical ULEB128
      new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x10]), // ULEB128 u32 overflow
      valid.subarray(0, 10), // truncated header
      withTrailing, // trailing garbage
    ];

    expect(decodeSignedBlockSync(valid)).toEqual(Effect.runSync(decodeSignedBlock(valid)));
    for (const bad of badCases) {
      expect(() => decodeSignedBlockSync(bad)).toThrow();
      const res = await Effect.runPromise(Effect.result(decodeSignedBlock(bad)));
      expect(res._tag).toBe("Failure");
      if (res._tag === "Failure") {
        expect(res.failure._tag).toBe("SuiStreamDecodeError");
        expect(res.failure.format).toBe("bcs");
      }
    }
  });
});

// ---- 2. Binary & Text wire frame decoding tests ----

describe("Wire frame decoding (all 4 channels + zstd + protobuf + BCS)", () => {
  test("decodes certified_checkpoints and executed_checkpoints through real Bun.zstdCompressSync -> ZstdDecompressor.layerNative -> SubscribeCheckpointsResponse.fromBinary", async () => {
    for (const channel of ["certified_checkpoints", "executed_checkpoints"] as const) {
      const seq = channel === "certified_checkpoints" ? 987654321n : 987654322n;
      const digest = channel === "certified_checkpoints" ? "CertDigestBase58" : "ExecDigestBase58";
      const rawProto = makeCheckpointProtoBytes(seq, digest, 888n);
      const compressed = Bun.zstdCompressSync(rawProto);
      const frame = encodeCustomerCheckpointFrame(channel, seq, 1_760_000_001_000, 3, compressed);

      const event = await Effect.runPromise(
        decodeBinaryFrame(frame).pipe(Effect.provide(ZstdDecompressor.layerNative)),
      );

      expect(event._tag).toBe(channel === "certified_checkpoints" ? "CertifiedCheckpoint" : "ExecutedCheckpoint");
      if (event._tag === "CertifiedCheckpoint" || event._tag === "ExecutedCheckpoint") {
        expect(event.seq).toBe(seq);
        expect(event.hubMs).toBe(1_760_000_001_000);
        expect(event.origin).toBe(3);
        expect(event.compressedBytes).toBe(compressed.byteLength);
        expect(event.rawBytes).toBe(rawProto.byteLength);
        expect(event.response.cursor).toBe(seq);
        expect(event.checkpoint?.sequenceNumber).toBe(seq);
        expect(event.checkpoint?.digest).toBe(digest);
        expect(event.checkpoint?.summary?.epoch).toBe(888n);
      }
    }
  });

  test("decodes consensus_blocks multi-block batch with real zstd and V1/V2/V3 SignedBlock payloads", async () => {
    const b1Raw = encodeSignedBlockBcs({
      version: "V1",
      epoch: 888n,
      round: 5000,
      author: 2,
      timestampMs: 1_760_000_002_000n,
      transactions: [],
    });
    const b2Raw = encodeSignedBlockBcs({
      version: "V3",
      epoch: 888n,
      round: 5001,
      author: 14,
      timestampMs: 1_760_000_002_100n,
      transactions: [new Uint8Array([0xde, 0xad, 0xbe, 0xef]), new Uint8Array([0xca, 0xfe])],
      transactionVotesCutoffRound: 4990,
    });
    const d1 = new Uint8Array(32).fill(0xaa);
    const d2 = new Uint8Array(32).fill(0xbb);
    const c1 = Bun.zstdCompressSync(b1Raw);
    const c2 = Bun.zstdCompressSync(b2Raw);

    const frame = encodeCustomerConsensusBatchFrame(77, 1_760_000_002_150, [
      { epoch: 888n, round: 5000, author: 2, txCount: 0, timestampMs: 1_760_000_002_000n, origin: 1, digest: d1, compressedPayload: c1 },
      { epoch: 888n, round: 5001, author: 14, txCount: 2, timestampMs: 1_760_000_002_100n, origin: 4, digest: d2, compressedPayload: c2 },
    ]);

    const event = await Effect.runPromise(
      decodeBinaryFrame(frame).pipe(Effect.provide(ZstdDecompressor.layerNative)),
    );

    expect(event._tag).toBe("ConsensusBatch");
    if (event._tag === "ConsensusBatch") {
      expect(event.batchSeq).toBe(77);
      expect(event.emitMs).toBe(1_760_000_002_150);
      expect(event.blocks).toHaveLength(2);

      const first = event.blocks[0]!;
      expect(first.hasTxs).toBe(false);
      expect(first.txCount).toBe(0);
      expect(first.author).toBe(2);
      expect(first.digestHex).toBe(bytesToHex(d1));
      expect(first.block.version).toBe("V1");
      expect(first.block.transactions).toHaveLength(0);

      const second = event.blocks[1]!;
      expect(second.hasTxs).toBe(true);
      expect(second.txCount).toBe(2);
      expect(second.author).toBe(14);
      expect(second.origin).toBe(4);
      expect(second.compressedBytes).toBe(c2.byteLength);
      expect(second.rawBytes).toBe(b2Raw.byteLength);
      expect(second.digestHex).toBe(bytesToHex(d2));
      expect(second.block.version).toBe("V3");
      expect(second.block.transactions).toHaveLength(2);
      expect(second.block.transactions[0]!.data).toEqual(new Uint8Array([0xde, 0xad, 0xbe, 0xef]));
      expect(second.block.transactionVotesCutoffRound).toBe(4990);
    }
  });

  test("decodes executed_transactions batch with real zstd, SubscribeTransactionsResponse protobuf, events, and watermark ticks", async () => {
    expect(ALL_CHANNELS).toEqual([
      "certified_checkpoints",
      "executed_checkpoints",
      "consensus_blocks",
      "executed_transactions",
    ]);

    const tx1Raw = makeExecutedTxProtoBytes(90_001n, 90_000n, "TxDigestWithEvents1", [
      { packageId: "0x2", module: "coin", eventType: "0x2::coin::Mint", eventIndex: 0 },
      { packageId: "0x2", module: "swap", eventType: "0x2::swap::Filled", eventIndex: 1 },
    ]);
    const tx2Raw = makeExecutedTxProtoBytes(90_001n, 90_000n, "TxDigestNoEvents2", []);
    const tickRaw = makeExecutedTxProtoBytes(90_002n, 90_002n, undefined, []);

    const d1 = new Uint8Array(32).fill(0x11);
    const d2 = new Uint8Array(32).fill(0x22);
    const dZero = new Uint8Array(32);

    const c1 = Bun.zstdCompressSync(tx1Raw);
    const c2 = Bun.zstdCompressSync(tx2Raw);
    const cTick = Bun.zstdCompressSync(tickRaw);

    const frame = encodeCustomerExecutedTxBatchFrame(303, 1_760_000_005_000, [
      {
        checkpoint: 90_001n,
        watermarkCheckpoint: 90_000n,
        eventCount: 2,
        origin: 1,
        digest: d1,
        compressedPayload: c1,
        flags: FLAG_ZSTD | FLAG_HAS_EVENTS,
      },
      {
        checkpoint: 90_001n,
        watermarkCheckpoint: 90_000n,
        eventCount: 0,
        origin: 2,
        digest: d2,
        compressedPayload: c2,
        flags: FLAG_ZSTD,
      },
      {
        checkpoint: 90_002n,
        watermarkCheckpoint: 90_002n,
        eventCount: 0,
        origin: 3,
        digest: dZero,
        compressedPayload: cTick,
        flags: FLAG_ZSTD | FLAG_WATERMARK_TICK,
      },
    ]);

    // Verify exact 23-byte channel prefix `[1, 21, "executed_transactions"]`.
    expect(frame[0]).toBe(1);
    expect(frame[1]).toBe(21);
    expect(new TextDecoder().decode(frame.subarray(2, 23))).toBe("executed_transactions");

    const event = await Effect.runPromise(
      decodeBinaryFrame(frame).pipe(Effect.provide(ZstdDecompressor.layerNative)),
    );

    expect(event._tag).toBe("ExecutedTxBatch");
    if (event._tag === "ExecutedTxBatch") {
      expect(event.channel).toBe("executed_transactions");
      expect(event.batchSeq).toBe(303);
      expect(event.emitMs).toBe(1_760_000_005_000);
      expect(event.transactions).toHaveLength(3);

      const first = event.transactions[0]!;
      expect(first.checkpoint).toBe(90_001n);
      expect(first.watermarkCheckpoint).toBe(90_000n);
      expect(first.eventCount).toBe(2);
      expect(first.hasEvents).toBe(true);
      expect(first.isWatermarkTick).toBe(false);
      expect(first.origin).toBe(1);
      expect(first.digest).toEqual(d1);
      expect(first.digestHex).toBe(bytesToHex(d1));
      expect(first.compressedLen).toBe(c1.byteLength);
      expect(first.rawLen).toBe(tx1Raw.byteLength);
      expect(first.transaction?.digest).toBe("TxDigestWithEvents1");
      expect(first.watermark?.checkpoint).toBe(90_000n);
      expect(first.events).toHaveLength(2);
      expect(first.events[0]!.module).toBe("coin");
      expect(first.events[1]!.eventType).toBe("0x2::swap::Filled");

      const second = event.transactions[1]!;
      expect(second.hasEvents).toBe(false);
      expect(second.isWatermarkTick).toBe(false);
      expect(second.eventCount).toBe(0);
      expect(second.events).toHaveLength(0);
      expect(second.transaction?.digest).toBe("TxDigestNoEvents2");

      const tick = event.transactions[2]!;
      expect(tick.checkpoint).toBe(90_002n);
      expect(tick.watermarkCheckpoint).toBe(90_002n);
      expect(tick.hasEvents).toBe(false);
      expect(tick.isWatermarkTick).toBe(true);
      expect(tick.digest).toEqual(dZero);
      expect(tick.transaction).toBeUndefined();
      expect(tick.watermark?.checkpoint).toBe(90_002n);
      expect(tick.events).toHaveLength(0);

      // flattenExecutedEvents skips zero-event tx and watermark tick.
      const flat = flattenExecutedEvents(event);
      expect(flat).toHaveLength(2);
      expect(flat[0]!.checkpoint).toBe(90_001n);
      expect(flat[0]!.watermarkCheckpoint).toBe(90_000n);
      expect(flat[0]!.txDigest).toEqual(d1);
      expect(flat[0]!.eventIndex).toBe(0);
      expect(flat[0]!.event.module).toBe("coin");
      expect(flat[0]!.transaction.digest).toBe("TxDigestWithEvents1");
      expect(flat[1]!.eventIndex).toBe(1);
      expect(flat[1]!.event.module).toBe("swap");
    }
  });

  test("rejects malformed, uncompressed, out-of-range count, trailing-byte, and bad-protobuf executed_transactions frames", async () => {
    const validPayload = Bun.zstdCompressSync(makeExecutedTxProtoBytes(10n, 10n, "TxOk"));
    const d = new Uint8Array(32).fill(0xaa);

    // 1. Missing FLAG_ZSTD -> SuiStreamProtocolError
    const noZstd = encodeCustomerExecutedTxBatchFrame(1, 1000, [
      { checkpoint: 10n, watermarkCheckpoint: 10n, eventCount: 0, origin: 0, digest: d, compressedPayload: validPayload, flags: 0x00 },
    ]);
    const r1 = await Effect.runPromise(decodeBinaryFrame(noZstd).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result));
    expect(r1._tag === "Failure" && r1.failure._tag).toBe("SuiStreamProtocolError");

    // 2. Uncompressed raw bytes (bad zstd magic) -> SuiStreamProtocolError
    const rawUncompressed = encodeCustomerExecutedTxBatchFrame(1, 1000, [
      { checkpoint: 10n, watermarkCheckpoint: 10n, eventCount: 0, origin: 0, digest: d, compressedPayload: new Uint8Array([1, 2, 3, 4, 5]), flags: FLAG_ZSTD },
    ]);
    const r2 = await Effect.runPromise(decodeBinaryFrame(rawUncompressed).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result));
    expect(r2._tag === "Failure" && r2.failure._tag).toBe("SuiStreamProtocolError");

    // 3. Batch count 0 and 65 (>64) -> SuiStreamProtocolError
    const zeroCount = encodeCustomerExecutedTxBatchFrame(1, 1000, [], 0);
    const overCount = encodeCustomerExecutedTxBatchFrame(1, 1000, [], 65);
    for (const bad of [zeroCount, overCount]) {
      const r = await Effect.runPromise(decodeBinaryFrame(bad).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result));
      expect(r._tag === "Failure" && r.failure._tag).toBe("SuiStreamProtocolError");
    }

    // 4. Trailing byte after valid entry -> SuiStreamProtocolError
    const validFrame = encodeCustomerExecutedTxBatchFrame(1, 1000, [
      { checkpoint: 10n, watermarkCheckpoint: 10n, eventCount: 0, origin: 0, digest: d, compressedPayload: validPayload, flags: FLAG_ZSTD },
    ]);
    const withTrailing = new Uint8Array(validFrame.byteLength + 1);
    withTrailing.set(validFrame, 0);
    withTrailing[validFrame.byteLength] = 0x99;
    const rTrailing = await Effect.runPromise(decodeBinaryFrame(withTrailing).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result));
    expect(rTrailing._tag === "Failure" && rTrailing.failure._tag).toBe("SuiStreamProtocolError");

    // 5. Valid zstd compressing invalid protobuf -> SuiStreamDecodeError
    const badProto = encodeCustomerExecutedTxBatchFrame(1, 1000, [
      { checkpoint: 10n, watermarkCheckpoint: 10n, eventCount: 0, origin: 0, digest: d, compressedPayload: Bun.zstdCompressSync(new Uint8Array([0x00, 0x00, 0xff])), flags: FLAG_ZSTD },
    ]);
    const rProto = await Effect.runPromise(decodeBinaryFrame(badProto).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result));
    expect(rProto._tag).toBe("Failure");
    if (rProto._tag === "Failure") {
      expect(rProto.failure._tag).toBe("SuiStreamDecodeError");
      if (rProto.failure._tag === "SuiStreamDecodeError") {
        expect(rProto.failure.channel).toBe("executed_transactions");
        expect(rProto.failure.format).toBe("protobuf");
      }
    }
  });

  test("ZstdDecompressor.layerCustom works with async decoders and wraps errors in SuiStreamDecompressionError", async () => {
    const rawProto = makeCheckpointProtoBytes(55n, "CustomZstdDigest");
    const compressed = Bun.zstdCompressSync(rawProto);
    const frame = encodeCustomerCheckpointFrame("executed_checkpoints", 55n, 1_760_000_000_000, 0, compressed);

    let calls = 0;
    const ok = await Effect.runPromise(
      decodeBinaryFrame(frame).pipe(
        Effect.provide(
          ZstdDecompressor.layerCustom(async (bytes) => {
            calls++;
            return Bun.zstdDecompressSync(bytes);
          }),
        ),
      ),
    );
    expect(calls).toBe(1);
    expect(ok._tag).toBe("ExecutedCheckpoint");

    const failed = await Effect.runPromise(
      decodeBinaryFrame(frame).pipe(
        Effect.provide(
          ZstdDecompressor.layerCustom(() => {
            throw new Error("wasm boom");
          }),
        ),
        Effect.catchTag("SuiStreamDecompressionError", (e) => Effect.succeed(e)),
      ),
    );
    expect(failed._tag).toBe("SuiStreamDecompressionError");
    if (failed._tag === "SuiStreamDecompressionError") {
      expect(failed.channel).toBe("executed_checkpoints");
      expect(failed.message).toContain("wasm boom");
    }
  });

  test("rejects wire protocol violations, corrupt zstd payloads, and corrupt protobuf payloads with distinct tagged errors", async () => {
    // 1. Bad wire version -> SuiStreamProtocolError
    const badVersion = await Effect.runPromise(
      decodeBinaryFrame(new Uint8Array([2, 3, 97, 98, 99])).pipe(
        Effect.provide(ZstdDecompressor.layerNative),
        Effect.result,
      ),
    );
    expect(badVersion._tag).toBe("Failure");
    if (badVersion._tag === "Failure") expect(badVersion.failure._tag).toBe("SuiStreamProtocolError");

    // 2. Missing FLAG_ZSTD -> SuiStreamProtocolError
    const compressed = Bun.zstdCompressSync(makeCheckpointProtoBytes(1n, "d"));
    const noZstdFlag = encodeCustomerCheckpointFrame("certified_checkpoints", 1n, 1000, 0, compressed, 0x00);
    const flagRes = await Effect.runPromise(
      decodeBinaryFrame(noZstdFlag).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result),
    );
    expect(flagRes._tag).toBe("Failure");
    if (flagRes._tag === "Failure") expect(flagRes.failure._tag).toBe("SuiStreamProtocolError");

    // 3. Valid zstd magic bytes followed by garbage -> SuiStreamDecompressionError
    const fakeZstd = new Uint8Array([0x28, 0xb5, 0x2f, 0xfd, 0xff, 0xff, 0xff, 0xff]);
    const badZstdFrame = encodeCustomerCheckpointFrame("certified_checkpoints", 2n, 1000, 0, fakeZstd);
    const zstdRes = await Effect.runPromise(
      decodeBinaryFrame(badZstdFrame).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result),
    );
    expect(zstdRes._tag).toBe("Failure");
    if (zstdRes._tag === "Failure") expect(zstdRes.failure._tag).toBe("SuiStreamDecompressionError");

    // 4. Valid zstd compressing invalid protobuf wire tag 0 (field 0 is illegal in protobuf) -> SuiStreamDecodeError
    const badProtoZstd = Bun.zstdCompressSync(new Uint8Array([0x00, 0x00, 0xff, 0xff]));
    const badProtoFrame = encodeCustomerCheckpointFrame("executed_checkpoints", 3n, 1000, 0, badProtoZstd);
    const protoRes = await Effect.runPromise(
      decodeBinaryFrame(badProtoFrame).pipe(Effect.provide(ZstdDecompressor.layerNative), Effect.result),
    );
    expect(protoRes._tag).toBe("Failure");
    if (protoRes._tag === "Failure") {
      expect(protoRes.failure._tag).toBe("SuiStreamDecodeError");
      if (protoRes.failure._tag === "SuiStreamDecodeError") {
        expect(protoRes.failure.format).toBe("protobuf");
      }
    }
  });

  test("binary frame parsing is lazy, repeatable, and rejects every truncated prefix", () => {
    const frame = encodeCustomerCheckpointFrame(
      "certified_checkpoints",
      55n,
      1000,
      1,
      Bun.zstdCompressSync(makeCheckpointProtoBytes(55n, "test")),
    );
    const parse = parseBinaryFrame(frame);
    frame[0] = 42;
    expect(Effect.runSync(Effect.result(parse))._tag).toBe("Failure");
    frame[0] = WIRE_VERSION;
    expect(Effect.runSync(parse)).toMatchObject({ channel: "certified_checkpoints", seq: 55n });
    for (let end = 0; end < frame.length; end++) {
      const result = Effect.runSync(Effect.result(parseBinaryFrame(frame.subarray(0, end))));
      expect(result._tag === "Failure" && result.failure._tag).toBe("SuiStreamProtocolError");
    }
  });

  test("control schemas validate acknowledgments and tolerate missing or malformed optional metadata", () => {
    for (const raw of [
      "[]",
      "null",
      "false",
      "{}",
      '{"op":"subscribed","channels":["unknown"],"compression":"zstd"}',
      '{"op":"subscribed","channels":[],"compression":"gzip"}',
      '{"op":"subscribed","compression":"zstd"}',
    ]) {
      const result = Effect.runSync(Effect.result(decodeTextFrame(raw)));
      expect(result._tag === "Failure" && result.failure._tag).toBe("SuiStreamProtocolError");
    }
    expect(Effect.runSync(decodeTextFrame('{"op":"pong","id":12,"ts":false}'))).toEqual({
      _tag: "Pong",
      id: 12,
      ts: 12,
    });
    expect(Effect.runSync(decodeTextFrame('{"op":"pong","id":{},"extra":true}'))).toEqual({ _tag: "Pong" });
    expect(Effect.runSync(decodeTextFrame('{"op":"error","code":42,"message":null}'))).toEqual({
      _tag: "ServerError",
      code: "SERVER_ERROR",
      message: "unknown server error",
    });
  });

  test("decodes server JSON control frames (subscribed, pong, error) and rejects invalid JSON/ops", async () => {
    const sub = await Effect.runPromise(
      decodeTextFrame(JSON.stringify({ op: "subscribed", channels: ["consensus_blocks"], compression: "zstd" })),
    );
    expect(sub).toEqual({ _tag: "Subscribed", channels: ["consensus_blocks"], compression: "zstd" });

    const pongId = await Effect.runPromise(decodeTextFrame(JSON.stringify({ op: "pong", id: 1760000000000 })));
    expect(pongId).toEqual({ _tag: "Pong", ts: 1760000000000, id: 1760000000000 });

    const pongTs = await Effect.runPromise(decodeTextFrame(JSON.stringify({ op: "pong", ts: 12345 })));
    expect(pongTs).toEqual({ _tag: "Pong", ts: 12345 });

    const err = await Effect.runPromise(
      decodeTextFrame(JSON.stringify({ op: "error", code: "INVALID_CHANNEL", message: "bad channel" })),
    );
    expect(err).toEqual({ _tag: "ServerError", code: "INVALID_CHANNEL", message: "bad channel" });

    const badJson = await Effect.runPromise(Effect.result(decodeTextFrame("{not-json")));
    expect(badJson._tag === "Failure" && badJson.failure._tag).toBe("SuiStreamDecodeError");

    const badOp = await Effect.runPromise(Effect.result(decodeTextFrame(JSON.stringify({ op: "mystery" }))));
    expect(badOp._tag === "Failure" && badOp.failure._tag).toBe("SuiStreamProtocolError");
  });

  test("buildStreamUrl builds exact query parameters and defaults endpoint", () => {
    expect(DEFAULT_SUI_STREAM_ENDPOINT).toBe("wss://api.mirai.cloud/v1/sui/mainnet/stream");
    const url = buildStreamUrl(
      DEFAULT_SUI_STREAM_ENDPOINT,
      {
        channels: ["certified_checkpoints", "consensus_blocks", "executed_transactions"],
        nonEmpty: true,
        authors: [0, 12],
        hasEvents: true,
      },
      undefined,
    );
    const parsed = new URL(url);
    expect(parsed.pathname).toBe("/v1/sui/mainnet/stream");
    expect(parsed.searchParams.get("channels")).toBe("certified_checkpoints,consensus_blocks,executed_transactions");
    expect(parsed.searchParams.get("non_empty")).toBe("1");
    expect(parsed.searchParams.get("authors")).toBe("0,12");
    expect(parsed.searchParams.get("has_events")).toBe("1");
    expect(parsed.searchParams.get("api_key")).toBeNull();

    const override = new URL(
      buildStreamUrl(
        DEFAULT_SUI_STREAM_ENDPOINT + "?keep=one&keep=two&channels=old&api_key=old#fragment",
        { channels: [], authors: [], hasEvents: false },
        "key +/=",
      ),
    );
    expect(override.searchParams.getAll("keep")).toEqual(["one", "two"]);
    expect(override.searchParams.getAll("channels")).toEqual([""]);
    expect(override.searchParams.getAll("api_key")).toEqual(["key +/="]);
    expect(override.searchParams.has("authors")).toBe(false);
    expect(override.hash).toBe("#fragment");

    const urlWithoutEvents = buildStreamUrl(
      DEFAULT_SUI_STREAM_ENDPOINT,
      { channels: ["executed_transactions"], hasEvents: false },
      undefined,
    );
    expect(new URL(urlWithoutEvents).searchParams.get("has_events")).toBeNull();
  });
});

// ---- 3. Local Bun WebSocket E2E tests ----

class TestSocket implements WebSocketLike {
  binaryType = "arraybuffer";
  readonly sent: string[] = [];
  readonly closes: Array<[number | undefined, string | undefined]> = [];
  readonly listeners = new Map<string, Set<(event: WebSocketEventLike) => void>>();

  constructor(public readyState = 1) {}

  addEventListener(type: string, listener: (event: WebSocketEventLike) => void) {
    const set = this.listeners.get(type) ?? new Set();
    set.add(listener);
    this.listeners.set(type, set);
  }
  removeEventListener(type: string, listener: (event: WebSocketEventLike) => void) {
    this.listeners.get(type)?.delete(listener);
  }
  emit(type: string, event: WebSocketEventLike) {
    for (const listener of this.listeners.get(type) ?? []) listener(event);
  }
  send(data: string | Uint8Array | ArrayBuffer) {
    this.sent.push(String(data));
  }
  close(code?: number, reason?: string) {
    this.closes.push([code, reason]);
    this.readyState = 3;
    this.emit("close", { code, reason, wasClean: true });
  }
}

describe("SuiStream E2E against local Bun WebSocket server", () => {
  test("SuiStream.connect: scoped lifecycle, auth header, live subscribe/unsubscribe/ping, all 3 channels, and clean Scope teardown", async () => {
    const receivedAuthHeaders: (string | null)[] = [];
    const receivedUrls: string[] = [];
    const receivedControls: Record<string, unknown>[] = [];
    let serverClosedCount = 0;

    const certFrame = encodeCustomerCheckpointFrame(
      "certified_checkpoints",
      1001n,
      1_760_000_010_000,
      1,
      Bun.zstdCompressSync(makeCheckpointProtoBytes(1001n, "CertDigest1001")),
    );
    const execFrame = encodeCustomerCheckpointFrame(
      "executed_checkpoints",
      1002n,
      1_760_000_010_050,
      2,
      Bun.zstdCompressSync(makeCheckpointProtoBytes(1002n, "ExecDigest1002")),
    );
    const consensusFrame = encodeCustomerConsensusBatchFrame(9, 1_760_000_010_080, [
      {
        epoch: 900n,
        round: 777,
        author: 12,
        txCount: 1,
        timestampMs: 1_760_000_010_070n,
        origin: 3,
        digest: new Uint8Array(32).fill(0x55),
        compressedPayload: Bun.zstdCompressSync(
          encodeSignedBlockBcs({
            version: "V3",
            epoch: 900n,
            round: 777,
            author: 12,
            timestampMs: 1_760_000_010_070n,
            transactions: [new Uint8Array([9, 8, 7])],
            transactionVotesCutoffRound: 770,
          }),
        ),
      },
    ]);

    const server = Bun.serve<{ url: string }>({
      port: 0,
      fetch(req, srv) {
        receivedAuthHeaders.push(req.headers.get("authorization"));
        receivedUrls.push(req.url);
        if (srv.upgrade(req, { data: { url: req.url } })) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          const url = new URL(ws.data.url);
          const ch = url.searchParams.get("channels")?.split(",").filter(Boolean) ?? [];
          if (ch.length > 0) {
            ws.send(JSON.stringify({ op: "subscribed", channels: ch, compression: "zstd" }));
          }
          ws.sendBinary(certFrame);
        },
        message(ws, raw) {
          const msg = JSON.parse(String(raw)) as Record<string, unknown>;
          receivedControls.push(msg);
          if (msg.op === "subscribe") {
            ws.send(JSON.stringify({ op: "subscribed", channels: msg.channels, compression: "zstd" }));
            ws.sendBinary(execFrame);
            ws.sendBinary(consensusFrame);
          } else if (msg.op === "unsubscribe") {
            ws.send(JSON.stringify({ op: "subscribed", channels: [], compression: "zstd" }));
          } else if (msg.op === "ping") {
            ws.send(JSON.stringify({ op: "pong", id: msg.id }));
          }
        },
        close() {
          serverClosedCount++;
        },
      },
    });

    try {
      const endpoint = `ws://127.0.0.1:${server.port}/v1/sui/mainnet/stream`;
      const collected = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const sui = yield* SuiStream;
            const session = yield* sui.connect({ channels: ["certified_checkpoints"] });

            yield* session.subscribe({
              channels: ["executed_checkpoints", "consensus_blocks"],
              nonEmpty: true,
              authors: [12],
            });
            yield* session.ping(4242);
            yield* session.unsubscribe();

            const events = yield* session.events.pipe(Stream.take(6), Stream.runCollect);
            return [...events];
          }),
        ).pipe(
          Effect.provide(
            SuiStream.layerLive({
              endpoint,
              apiKey: Redacted.make("mc1_test_key_123"),
              pingInterval: Duration.seconds(10),
            }),
          ),
        ),
      );

      // Wait briefly for server close callback after Scope exit.
      await Effect.runPromise(Effect.sleep("30 millis"));

      expect(receivedAuthHeaders).toEqual(["Bearer mc1_test_key_123"]);
      expect(new URL(receivedUrls[0]!).searchParams.get("channels")).toBe("certified_checkpoints");
      expect(serverClosedCount).toBe(1);

      expect(receivedControls).toEqual([
        { op: "subscribe", channels: ["executed_checkpoints", "consensus_blocks"], non_empty: true, authors: [12] },
        { op: "ping", id: 4242 },
        { op: "unsubscribe" },
      ]);

      expect(collected.map((e) => e._tag)).toEqual([
        "Subscribed",
        "CertifiedCheckpoint",
        "Subscribed",
        "ExecutedCheckpoint",
        "ConsensusBatch",
        "Pong",
      ]);

      const certEv = collected[1]!;
      expect(certEv._tag === "CertifiedCheckpoint" && certEv.checkpoint?.digest).toBe("CertDigest1001");
      const execEv = collected[3]!;
      expect(execEv._tag === "ExecutedCheckpoint" && execEv.checkpoint?.digest).toBe("ExecDigest1002");
      const consEv = collected[4]!;
      expect(consEv._tag === "ConsensusBatch" && consEv.blocks[0]!.block.round).toBe(777);
      const pongEv = collected[5]!;
      expect(pongEv._tag === "Pong" && pongEv.ts).toBe(4242);
    } finally {
      server.stop(true);
    }
  });

  test("SuiStream typed channel streams: certifiedCheckpoints(), executedCheckpoints(), and consensusBlocks(filter)", async () => {
    const seenQueries: string[] = [];

    const server = Bun.serve<{ url: string }>({
      port: 0,
      fetch(req, srv) {
        seenQueries.push(new URL(req.url).search);
        if (srv.upgrade(req, { data: { url: req.url } })) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          const params = new URL(ws.data.url).searchParams;
          const channels = (params.get("channels") ?? "").split(",").filter(Boolean);
          ws.send(JSON.stringify({ op: "subscribed", channels, compression: "zstd" }));
          if (channels.includes("certified_checkpoints")) {
            ws.sendBinary(
              encodeCustomerCheckpointFrame(
                "certified_checkpoints",
                501n,
                1_760_000_020_000,
                0,
                Bun.zstdCompressSync(makeCheckpointProtoBytes(501n, "Cert501")),
              ),
            );
          }
          if (channels.includes("executed_checkpoints")) {
            ws.sendBinary(
              encodeCustomerCheckpointFrame(
                "executed_checkpoints",
                502n,
                1_760_000_020_010,
                1,
                Bun.zstdCompressSync(makeCheckpointProtoBytes(502n, "Exec502")),
              ),
            );
          }
          if (channels.includes("consensus_blocks")) {
            ws.sendBinary(
              encodeCustomerConsensusBatchFrame(1, 1_760_000_020_020, [
                {
                  epoch: 901n,
                  round: 88,
                  author: 7,
                  txCount: 1,
                  timestampMs: 1_760_000_020_015n,
                  origin: 0,
                  digest: new Uint8Array(32).fill(0x22),
                  compressedPayload: Bun.zstdCompressSync(
                    encodeSignedBlockBcs({
                      version: "V2",
                      epoch: 901n,
                      round: 88,
                      author: 7,
                      timestampMs: 1_760_000_020_015n,
                      transactions: [new Uint8Array([1, 2])],
                    }),
                  ),
                },
              ]),
            );
          }
        },
        message() {},
      },
    });

    try {
      const layer = SuiStream.layerLive({
        endpoint: `ws://127.0.0.1:${server.port}/v1/sui/mainnet/stream`,
        apiKey: Redacted.make("mc1_typed_streams"),
      });

      const [cert, exec, cons] = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          const c = yield* sui.certifiedCheckpoints().pipe(Stream.take(1), Stream.runCollect);
          const e = yield* sui.executedCheckpoints().pipe(Stream.take(1), Stream.runCollect);
          const b = yield* sui
            .consensusBlocks({ nonEmpty: true, authors: [0, 7] })
            .pipe(Stream.take(1), Stream.runCollect);
          return [[...c][0]!, [...e][0]!, [...b][0]!] as const;
        }).pipe(Effect.provide(layer)),
      );

      expect(cert._tag).toBe("CertifiedCheckpoint");
      expect(cert.seq).toBe(501n);
      expect(cert.checkpoint?.digest).toBe("Cert501");

      expect(exec._tag).toBe("ExecutedCheckpoint");
      expect(exec.seq).toBe(502n);
      expect(exec.checkpoint?.digest).toBe("Exec502");

      expect(cons._tag).toBe("ConsensusBatch");
      expect(cons.blocks[0]!.block.version).toBe("V2");
      expect(cons.blocks[0]!.author).toBe(7);

      expect(seenQueries).toEqual([
        "?channels=certified_checkpoints",
        "?channels=executed_checkpoints",
        "?channels=consensus_blocks&non_empty=1&authors=0%2C7",
      ]);
    } finally {
      server.stop(true);
    }
  });

  test("SuiStream executedTransactions(filter), executedEvents(), and live has_events subscribe control", async () => {
    const seenQueries: string[] = [];
    const seenControls: Record<string, unknown>[] = [];

    const txDigestA = new Uint8Array(32).fill(0xa1);
    const txDigestB = new Uint8Array(32).fill(0xb2);
    const zeroDigest = new Uint8Array(32);

    const txBatchFrame = encodeCustomerExecutedTxBatchFrame(44, 1_760_000_099_000, [
      {
        checkpoint: 700_001n,
        watermarkCheckpoint: 700_000n,
        eventCount: 2,
        origin: 1,
        digest: txDigestA,
        compressedPayload: Bun.zstdCompressSync(
          makeExecutedTxProtoBytes(700_001n, 700_000n, "DigestA", [
            { packageId: "0x2", module: "dex", eventType: "0x2::dex::Swap", eventIndex: 0 },
            { packageId: "0x2", module: "dex", eventType: "0x2::dex::Fee", eventIndex: 1 },
          ]),
        ),
        flags: FLAG_ZSTD | FLAG_HAS_EVENTS,
      },
      {
        checkpoint: 700_001n,
        watermarkCheckpoint: 700_000n,
        eventCount: 0,
        origin: 1,
        digest: txDigestB,
        compressedPayload: Bun.zstdCompressSync(makeExecutedTxProtoBytes(700_001n, 700_000n, "DigestB", [])),
        flags: FLAG_ZSTD,
      },
      {
        checkpoint: 700_002n,
        watermarkCheckpoint: 700_002n,
        eventCount: 0,
        origin: 1,
        digest: zeroDigest,
        compressedPayload: Bun.zstdCompressSync(makeExecutedTxProtoBytes(700_002n, 700_002n, undefined, [])),
        flags: FLAG_ZSTD | FLAG_WATERMARK_TICK,
      },
    ]);

    const server = Bun.serve<{ url: string }>({
      port: 0,
      fetch(req, srv) {
        seenQueries.push(new URL(req.url).search);
        if (srv.upgrade(req, { data: { url: req.url } })) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          const params = new URL(ws.data.url).searchParams;
          const channels = (params.get("channels") ?? "").split(",").filter(Boolean);
          if (channels.length > 0) {
            ws.send(JSON.stringify({ op: "subscribed", channels, compression: "zstd" }));
            if (channels.includes("executed_transactions")) {
              ws.sendBinary(txBatchFrame);
            }
          }
        },
        message(ws, raw) {
          const msg = JSON.parse(String(raw)) as Record<string, unknown>;
          seenControls.push(msg);
          if (msg.op === "subscribe") {
            ws.send(JSON.stringify({ op: "subscribed", channels: msg.channels, compression: "zstd" }));
            ws.sendBinary(txBatchFrame);
          }
        },
      },
    });

    try {
      const layer = SuiStream.layerLive({
        endpoint: `ws://127.0.0.1:${server.port}/v1/sui/mainnet/stream`,
        apiKey: Redacted.make("mc1_exec_tx_test"),
      });

      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          const batch1 = yield* sui.executedTransactions().pipe(Stream.take(1), Stream.runCollect);
          const batch2 = yield* sui
            .executedTransactions({ hasEvents: true })
            .pipe(Stream.take(1), Stream.runCollect);
          const flatEvents = yield* sui.executedEvents().pipe(Stream.take(2), Stream.runCollect);

          const liveEvents = yield* Effect.scoped(
            Effect.gen(function* () {
              const session = yield* sui.connect();
              yield* session.subscribe({ channels: ["executed_transactions"], hasEvents: true });
              yield* session.subscribe({ channels: ["executed_transactions"], hasEvents: false });
              const collected = yield* session.events.pipe(Stream.take(2), Stream.runCollect);
              return [...collected];
            }),
          );

          return {
            batch1: [...batch1][0]!,
            batch2: [...batch2][0]!,
            flatEvents: [...flatEvents],
            liveEvents,
          };
        }).pipe(Effect.provide(layer)),
      );

      expect(result.batch1._tag).toBe("ExecutedTxBatch");
      expect(result.batch1.channel).toBe("executed_transactions");
      expect(result.batch1.batchSeq).toBe(44);
      expect(result.batch1.transactions).toHaveLength(3);
      expect(result.batch1.transactions[2]!.isWatermarkTick).toBe(true);

      expect(result.batch2._tag).toBe("ExecutedTxBatch");
      expect(result.batch2.transactions[0]!.hasEvents).toBe(true);
      expect(result.batch2.transactions[0]!.events).toHaveLength(2);

      expect(result.flatEvents).toHaveLength(2);
      expect(result.flatEvents[0]!.checkpoint).toBe(700_001n);
      expect(result.flatEvents[0]!.watermarkCheckpoint).toBe(700_000n);
      expect(result.flatEvents[0]!.txDigest).toEqual(txDigestA);
      expect(result.flatEvents[0]!.eventIndex).toBe(0);
      expect(result.flatEvents[0]!.event.eventType).toBe("0x2::dex::Swap");
      expect(result.flatEvents[0]!.transaction.digest).toBe("DigestA");
      expect(result.flatEvents[1]!.eventIndex).toBe(1);
      expect(result.flatEvents[1]!.event.eventType).toBe("0x2::dex::Fee");

      expect(result.liveEvents.map((e) => e._tag)).toEqual(["Subscribed", "ExecutedTxBatch"]);
      expect(seenQueries).toEqual([
        "?channels=executed_transactions",
        "?channels=executed_transactions&has_events=1",
        "?channels=executed_transactions&has_events=1",
        "",
      ]);
      expect(seenControls).toEqual([
        { op: "subscribe", channels: ["executed_transactions"], has_events: true },
        { op: "subscribe", channels: ["executed_transactions"], has_events: false },
      ]);
    } finally {
      server.stop(true);
    }
  });

  test("SuiStream.stream auto-reconnects via Schedule on transient disconnect (1013 Lagging) and re-subscribes", async () => {
    let connectionCount = 0;

    const server = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          connectionCount++;
          const seq = BigInt(2000 + connectionCount);
          ws.send(JSON.stringify({ op: "subscribed", channels: ["executed_checkpoints"], compression: "zstd" }));
          ws.sendBinary(
            encodeCustomerCheckpointFrame(
              "executed_checkpoints",
              seq,
              1_760_000_030_000 + connectionCount,
              0,
              Bun.zstdCompressSync(makeCheckpointProtoBytes(seq, `ReconnectDigest${connectionCount}`)),
            ),
          );
          if (connectionCount === 1) {
            // Force a lagging close on first connection so Stream.retry reconnects.
            setTimeout(() => ws.close(1013, "lagging receiver"), 10);
          }
        },
        message() {},
      },
    });

    try {
      const events = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          return yield* sui
            .stream({
              channels: ["executed_checkpoints"],
              reconnectSchedule: Schedule.exponential(Duration.millis(15), 2).pipe(
                Schedule.jittered,
                Schedule.while(({ attempt }) => attempt <= 3),
              ),
            })
            .pipe(
              Stream.filter((e) => e._tag === "ExecutedCheckpoint"),
              Stream.take(2),
              Stream.runCollect,
            );
        }).pipe(
          Effect.provide(
            SuiStream.layerLive({
              endpoint: `ws://127.0.0.1:${server.port}/v1/sui/mainnet/stream`,
              apiKey: Redacted.make("mc1_reconnect_test"),
            }),
          ),
        ),
      );

      const list = [...events];
      expect(connectionCount).toBe(2);
      expect(list).toHaveLength(2);
      expect(list[0]!._tag === "ExecutedCheckpoint" && list[0]!.seq).toBe(2001n);
      expect(list[1]!._tag === "ExecutedCheckpoint" && list[1]!.seq).toBe(2002n);
    } finally {
      server.stop(true);
    }
  });

  test("default reconnect schedule does NOT retry terminal auth close (4401) and surfaces SuiStreamClosedError / SuiStreamServerError via catchTag", async () => {
    let authAttempts = 0;

    const server = Bun.serve<{ path: string }>({
      port: 0,
      fetch(req, srv) {
        const path = new URL(req.url).pathname;
        if (srv.upgrade(req, { data: { path } })) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          if (ws.data.path === "/auth-fail") {
            authAttempts++;
            ws.close(4401, "Unauthorized");
          } else if (ws.data.path === "/server-err") {
            ws.send(
              JSON.stringify({
                op: "error",
                code: "FORBIDDEN_CHANNEL",
                message: 'channel "consensus_blocks" is not enabled',
              }),
            );
          }
        },
        message() {},
      },
    });

    try {
      // 1. Terminal 4401 close fails immediately without retrying and is caught by Stream.catchTag
      const caughtClosed = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          return yield* sui.stream({ channels: ["certified_checkpoints"] }).pipe(
            Stream.catchTag("SuiStreamClosedError", (e) => Stream.make({ caught: e._tag, code: e.code } as const)),
            Stream.runCollect,
          );
        }).pipe(
          Effect.provide(
            SuiStream.layerLive({
              endpoint: `ws://127.0.0.1:${server.port}/auth-fail`,
              apiKey: Redacted.make("mc1_revoked"),
            }),
          ),
        ),
      );
      expect(authAttempts).toBe(1);
      expect([...caughtClosed]).toEqual([{ caught: "SuiStreamClosedError", code: 4401 }]);

      // 2. Typed channel stream surfaces server error frame as SuiStreamServerError via Stream.catchTag
      const caughtServerErr = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          return yield* sui.consensusBlocks().pipe(
            Stream.catchTag("SuiStreamServerError", (e) =>
              Stream.make({ caught: e._tag, code: e.code, message: e.message } as const),
            ),
            Stream.runCollect,
          );
        }).pipe(
          Effect.provide(
            SuiStream.layerLive({
              endpoint: `ws://127.0.0.1:${server.port}/server-err`,
              apiKey: Redacted.make("mc1_forbidden_channel"),
            }),
          ),
        ),
      );
      expect([...caughtServerErr]).toEqual([
        {
          caught: "SuiStreamServerError",
          code: "FORBIDDEN_CHANNEL",
          message: 'channel "consensus_blocks" is not enabled',
        },
      ]);
    } finally {
      server.stop(true);
    }
  });

  test("session.close() ends stream cleanly and rejects subsequent sends with SuiStreamClosedError; custom webSocketFactory DI works", async () => {
    const mockWs = new TestSocket();
    let capturedHeaders: Readonly<Record<string, string>> = {};
    const customLayer = SuiStream.layer.pipe(
      Layer.provide(
        SuiStreamConfig.layer({
          apiKey: Redacted.make("mc1_di_key"),
          webSocketFactory: (_url, opts) => {
            capturedHeaders = opts.headers;
            return mockWs;
          },
        }),
      ),
      Layer.provide(ZstdDecompressor.layerNative),
    );

    const out = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          const session = yield* sui.connect();

          // Inject a non-fatal server error frame and verify it emits as ServerErrorEvent by default
          mockWs.emit("message", { data: JSON.stringify({ op: "error", code: "UNKNOWN_OP", message: "bad op" }) });
          yield* session.close();

          const drained = yield* Stream.runCollect(session.events);
          const sendAfterClose = yield* Effect.result(session.ping(1));
          return { drained: [...drained], sendAfterClose };
        }),
      ).pipe(Effect.provide(customLayer)),
    );

    expect(capturedHeaders.Authorization).toBe("Bearer mc1_di_key");
    expect(out.drained).toEqual([{ _tag: "ServerError", code: "UNKNOWN_OP", message: "bad op" }]);
    expect(out.sendAfterClose._tag).toBe("Failure");
    if (out.sendAfterClose._tag === "Failure") {
      expect(out.sendAfterClose.failure).toBeInstanceOf(SuiStreamClosedError);
    }
    expect(mockWs.sent).toEqual([]);
  });

  test("reconnect delays keep varying within the 30 second cap", () => {
    const delays = Effect.runSync(
      Effect.gen(function* () {
        const step = yield* Schedule.toStep(defaultReconnectSchedule);
        const retry = step(0, new SuiStreamConnectionError({ message: "try again" }));
        return yield* Effect.replicateEffect(
          Effect.map(retry, ([, delay]) => Duration.toMillis(delay)),
          14,
        );
      }).pipe(Random.withSeed(10)),
    );
    expect(delays[0]).toBeGreaterThanOrEqual(200);
    expect(delays[0]).toBeLessThanOrEqual(300);
    expect(Math.max(...delays)).toBe(30_000);
    expect(Math.min(...delays.slice(8))).toBeLessThan(30_000);
  });

  test("connect uses the Effect WebSocketConstructor service and respects explicit factory overrides", async () => {
    const created: Array<[string, Socket.WebSocketConstructorOptions | undefined]> = [];
    const constructor = Layer.succeed(Socket.WebSocketConstructor, (url, options) => {
      created.push([url, options]);
      return new TestSocket();
    });
    const config = { apiKey: Redacted.make("test key") };
    const connect = SuiStream.use((sui) => sui.connect()).pipe(Effect.scoped);
    const custom = new TestSocket();
    await Effect.runPromise(
      Effect.all([
        connect.pipe(Effect.provide(SuiStream.layerLive({ ...config, authMode: "header" }))),
        connect.pipe(Effect.provide(SuiStream.layerLive({ ...config, authMode: "query" }))),
        connect.pipe(Effect.provide(SuiStream.layerLive({ ...config, webSocketFactory: () => custom }))),
      ]).pipe(Effect.provide(constructor)),
    );
    expect(created).toEqual([
      [DEFAULT_SUI_STREAM_ENDPOINT, { headers: { Authorization: "Bearer test key" } }],
      [DEFAULT_SUI_STREAM_ENDPOINT + "?api_key=test+key", undefined],
    ]);
    expect(custom.closes).toEqual([[1000, "scope closed"]]);
  });

  test("closing a shared session releases all fibers waiting for a frame", async () => {
    const ws = new TestSocket();
    await Effect.runPromise(
      Effect.gen(function* () {
        const session = yield* SuiStream.use((sui) => sui.connect());
        const consume = session.events.pipe(Stream.runCollect, Effect.forkChild({ startImmediately: true }));
        const first = yield* consume;
        const second = yield* consume;
        yield* session.close();
        expect(yield* Fiber.join(first)).toEqual([]);
        expect(yield* Fiber.join(second)).toEqual([]);
      }).pipe(
        Effect.scoped,
        Effect.timeout("1 second"),
        Effect.provide(SuiStream.layerLive({ apiKey: Redacted.make("key"), webSocketFactory: () => ws })),
      ),
    );
  });

  test("keepalive and default ping IDs follow the Effect clock and stop on explicit close", async () => {
    const ws = new TestSocket();
    await Effect.runPromise(
      Effect.gen(function* () {
        const sui = yield* SuiStream;
        const session = yield* sui.connect();
        const ping = session.ping();
        yield* TestClock.adjust("9 millis");
        expect(ws.sent).toEqual([]);
        yield* ping;
        yield* TestClock.adjust("21 millis");
        yield* session.subscribe({ channels: [], authors: null, nonEmpty: false, hasEvents: false });
        yield* session.unsubscribe(["consensus_blocks"]);
        yield* session.close(4000, "done");
        yield* session.close();
        yield* TestClock.adjust("1 second");
        expect(ws.sent.map((s) => JSON.parse(s))).toEqual([
          { op: "ping", id: 9 },
          { op: "ping", id: 10 },
          { op: "ping", id: 20 },
          { op: "ping", id: 30 },
          { op: "subscribe", channels: [], authors: null, non_empty: false, has_events: false },
          { op: "unsubscribe", channels: ["consensus_blocks"] },
        ]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          SuiStream.layerLive({
            apiKey: Redacted.make("key"),
            pingInterval: "10 millis",
            webSocketFactory: () => ws,
          }),
        ),
        Effect.provide(TestClock.layer()),
      ),
    );
    expect(ws.closes).toEqual([[4000, "done"]]);
  });

  test("interrupting a handshake closes only its socket before the caller scope exits", async () => {
    const pending = new TestSocket(0);
    const open = new TestSocket();
    const sockets = [open, pending];
    await Effect.runPromise(
      Effect.gen(function* () {
        const sui = yield* SuiStream;
        const session = yield* sui.connect();
        const connecting = yield* sui.connect().pipe(Effect.forkChild({ startImmediately: true }));
        expect(pending.listeners.get("open")?.size).toBe(1);
        yield* Fiber.interrupt(connecting);
        expect(pending.listeners.get("open")?.size).toBe(0);
        expect(pending.listeners.get("message")?.size).toBe(0);
        expect(pending.closes).toEqual([[1000, "scope closed"]]);
        yield* session.ping("still open");
        expect(open.closes).toEqual([]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          SuiStream.layerLive({ apiKey: Redacted.make("key"), webSocketFactory: () => sockets.shift()! }),
        ),
      ),
    );
    expect(open.closes).toEqual([[1000, "scope closed"]]);
    expect(pending.closes).toHaveLength(1);
  });

  test("a socket returned by an interrupted async factory is released", async () => {
    const ws = new TestSocket();
    const pending = Promise.withResolvers<WebSocketLike>();
    await Effect.runPromise(
      Effect.gen(function* () {
        const sui = yield* SuiStream;
        const connecting = yield* sui.connect().pipe(Effect.forkChild({ startImmediately: true }));
        yield* Fiber.interrupt(connecting);
        pending.resolve(ws);
        yield* Effect.yieldNow;
        expect(ws.closes).toEqual([[1000, "scope closed"]]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          SuiStream.layerLive({ apiKey: Redacted.make("key"), webSocketFactory: () => pending.promise }),
        ),
      ),
    );
  });

  test("custom byte views, Blobs and text drain in order before an unexpected close", async () => {
    const ws = new TestSocket();
    Object.defineProperty(ws, "binaryType", { value: "blob", writable: false });
    const bytes = encodeCustomerCheckpointFrame(
      "executed_checkpoints",
      42n,
      1000,
      0,
      Bun.zstdCompressSync(makeCheckpointProtoBytes(42n, "digest")),
    );
    const padded = new Uint8Array(bytes.length + 10);
    padded.set(bytes, 3);
    await Effect.runPromise(
      Effect.gen(function* () {
        const session = yield* SuiStream.use((sui) => sui.connect());
        ws.emit("message", { data: new DataView(padded.buffer, 3, bytes.length) });
        ws.emit("message", { data: new Blob([new Uint8Array(bytes)]) });
        ws.emit("message", { data: '{"op":"pong","id":"ok"}' });
        ws.close(4403, "forbidden");
        const tags: string[] = [];
        const result = yield* session.events.pipe(
          Stream.runForEach((event) => Effect.sync(() => tags.push(event._tag))),
          Effect.result,
        );
        expect(tags).toEqual(["ExecutedCheckpoint", "ExecutedCheckpoint", "Pong"]);
        expect(result._tag === "Failure" && result.failure).toMatchObject({
          _tag: "SuiStreamClosedError",
          code: 4403,
          reason: "forbidden",
          wasClean: true,
        });
      }).pipe(
        Effect.scoped,
        Effect.provide(
          SuiStream.layerLive({ apiKey: Redacted.make("key"), webSocketFactory: async () => ws }),
        ),
      ),
    );
  });

  test("periodic pingInterval runs at 1x cadence in Scope and stops when Scope closes", async () => {
    const pingTimes: number[] = [];

    const server = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open() {},
        message(ws, raw) {
          const msg = JSON.parse(String(raw)) as { op?: string; id?: number };
          if (msg.op === "ping") {
            pingTimes.push(performance.now());
            ws.send(JSON.stringify({ op: "pong", id: msg.id }));
          }
        },
      },
    });

    try {
      const intervalMs = 40;
      const scope = await Effect.runPromise(Scope.make());
      const pongs = await Effect.runPromise(
        Effect.gen(function* () {
          const sui = yield* SuiStream;
          const session = yield* sui.connect().pipe(Scope.provide(scope));
          return yield* session.events.pipe(
            Stream.filter((e) => e._tag === "Pong"),
            Stream.take(3),
            Stream.runCollect,
          );
        }).pipe(
          Effect.provide(
            SuiStream.layerLive({
              endpoint: `ws://127.0.0.1:${server.port}/v1/sui/mainnet/stream`,
              apiKey: Redacted.make("mc1_ping_test"),
              pingInterval: Duration.millis(intervalMs),
            }),
          ),
        ),
      );

      expect([...pongs]).toHaveLength(3);
      expect(pingTimes).toHaveLength(3);
      const gap1 = pingTimes[1]! - pingTimes[0]!;
      const gap2 = pingTimes[2]! - pingTimes[1]!;
      // 1x cadence (~40ms), strictly well below the buggy 2x cadence (~80ms)
      expect(gap1).toBeGreaterThanOrEqual(intervalMs * 0.7);
      expect(gap1).toBeLessThan(intervalMs * 1.75);
      expect(gap2).toBeGreaterThanOrEqual(intervalMs * 0.7);
      expect(gap2).toBeLessThan(intervalMs * 1.75);

      await Effect.runPromise(Scope.close(scope, Exit.void));
      const countAtClose = pingTimes.length;
      await Effect.runPromise(Effect.sleep(Duration.millis(intervalMs * 2.5)));
      expect(pingTimes.length).toBe(countAtClose);
    } finally {
      server.stop(true);
    }
  });

  test("invalid endpoints and nested HTTP rejections fail through the typed stream without retry", async () => {
    const config = { apiKey: Redacted.make("key") };
    const failure = SuiStream.use((sui) => Stream.runDrain(sui.stream())).pipe(Effect.flip);
    const invalid = await Effect.runPromise(
      failure.pipe(Effect.provide(SuiStream.layerLive({ ...config, endpoint: "invalid" }))),
    );
    expect(invalid).toBeInstanceOf(SuiStreamConnectionError);

    let calls = 0;
    const rejected = await Effect.runPromise(
      failure.pipe(
        Effect.provide(
          SuiStream.layerLive({
            ...config,
            webSocketFactory: async () => {
              calls++;
              throw { status: 0, error: { statusCode: 403 }, message: "forbidden" };
            },
          }),
        ),
      ),
    );
    expect(calls).toBe(1);
    expect(rejected).toMatchObject({ _tag: "SuiStreamConnectionError", code: 403 });
  });

  test("HTTP 401, 403, and 429 upgrade rejections fail fast with SuiStreamConnectionError.code and zero retries", async () => {
    const counts: Record<number, number> = { 401: 0, 403: 0, 429: 0 };

    const server = Bun.serve({
      port: 0,
      fetch(req) {
        const status = Number(new URL(req.url).pathname.slice(1));
        if (status === 401 || status === 403 || status === 429) {
          counts[status] = (counts[status] ?? 0) + 1;
          return new Response(`refused ${status}`, { status });
        }
        return new Response("not found", { status: 404 });
      },
      websocket: {
        message() {},
      },
    });

    try {
      for (const status of [401, 403, 429] as const) {
        const caught = await Effect.runPromise(
          Effect.gen(function* () {
            const sui = yield* SuiStream;
            return yield* sui.stream({ channels: ["certified_checkpoints"] }).pipe(
              Stream.catchTag("SuiStreamConnectionError", (e) =>
                Stream.make({ tag: e._tag, code: e.code } as const),
              ),
              Stream.runCollect,
            );
          }).pipe(
            Effect.provide(
              SuiStream.layerLive({
                endpoint: `ws://127.0.0.1:${server.port}/${status}`,
                apiKey: Redacted.make("mc1_http_refused"),
              }),
            ),
          ),
        );

        expect(counts[status]).toBe(1);
        expect([...caught]).toEqual([{ tag: "SuiStreamConnectionError", code: status }]);
      }
    } finally {
      server.stop(true);
    }
  });

  test("Effect cause formatting redacts original authenticated factory errors", async () => {
    const secret = "my key+/=";
    const cause = new Error(`failed with Bearer ${secret}`);
    const exit = await Effect.runPromiseExit(
      SuiStream.use((sui) => sui.connect()).pipe(
        Effect.scoped,
        Effect.provide(
          SuiStream.layerLive({
            apiKey: Redacted.make(secret),
            authMode: "query",
            webSocketFactory: (url) => {
              cause.message += ` at ${url}`;
              throw cause;
            },
          }),
        ),
      ),
    );
    expect(Exit.isFailure(exit)).toBe(true);
    if (Exit.isFailure(exit)) {
      const message = Cause.pretty(exit.cause);
      expect(message).toContain("<redacted>");
      expect(message).not.toContain(secret);
      expect(message).not.toContain("my+key%2B%2F%3D");
      const error = Cause.squash(exit.cause);
      expect(error).toBeInstanceOf(SuiStreamConnectionError);
      if (error instanceof SuiStreamConnectionError) {
        expect(Redacted.isRedacted(error.cause) && Redacted.value(error.cause)).toBe(cause);
      }
    }
  });

  test("authMode: 'query' scrubs raw and URL-encoded apiKey from SuiStreamConnectionError.message", async () => {
    const secret = "mc1_super_secret+key/with=chars";
    const encodedSecret = encodeURIComponent(secret);
    let attempts = 0;

    const customLayer = SuiStream.layer.pipe(
      Layer.provide(
        SuiStreamConfig.layer({
          endpoint: "wss://api.mirai.cloud/v1/sui/mainnet/stream",
          apiKey: Redacted.make(secret),
          authMode: "query",
          webSocketFactory: (url) => {
            attempts++;
            const ws = new TestSocket(0);
            queueMicrotask(() => ws.emit("error", {
              message: `WebSocket connection to '${url}' failed (raw=${secret}): Unexpected server response: 401`,
            }));
            return ws;
          },
        }),
      ),
      Layer.provide(ZstdDecompressor.layerNative),
    );

    const err = await Effect.runPromise(
      Effect.gen(function* () {
        const sui = yield* SuiStream;
        return yield* sui.stream({ channels: ["consensus_blocks"] }).pipe(
          Stream.catchTag("SuiStreamConnectionError", (e) => Stream.make(e)),
          Stream.runCollect,
        );
      }).pipe(Effect.provide(customLayer)),
    );

    const [connErr] = [...err];
    expect(attempts).toBe(1);
    expect(connErr?._tag).toBe("SuiStreamConnectionError");
    if (connErr?._tag === "SuiStreamConnectionError") {
      expect(connErr.code).toBe(401);
      expect(connErr.url).toBe("wss://api.mirai.cloud/v1/sui/mainnet/stream?channels=consensus_blocks");
      expect(connErr.message).not.toContain(secret);
      expect(connErr.message).not.toContain(encodedSecret);
      expect(connErr.message).toContain("<redacted>");
    }
  });

  test("root @miraicloud/sdk and @miraicloud/sdk/sui expose unified platform & SuiStream services", () => {
    expect(RootSdk.SuiStream).toBe(SuiStream);
    expect(RootSdk.SuiStreamConfig).toBe(SuiStreamConfig);
    expect(RootSdk.ZstdDecompressor).toBe(ZstdDecompressor);
    expect(RootSdk.Sui.SuiStream).toBe(SuiStream);
    expect(RootSdk.Sui.Stream.SuiStream).toBe(SuiStream);
    expect(RootSdk.Sui.SuiStreamConnectionError).toBe(SuiStreamConnectionError);
    expect(RootSdk.Sui.SuiStreamServerError).toBe(SuiStreamServerError);
    expect(SuiSdk.SuiStream).toBe(SuiStream);
    expect(SuiSdk.Stream.SuiStreamConfig).toBe(SuiStreamConfig);
    // Compile-time type check that SuiStreamEvent & SuiStreamError unions are exported cleanly.
    const _ev: SuiStreamEvent = { _tag: "Pong", ts: 1 };
    const _err: SuiStreamError = new SuiStreamConnectionError({ message: "test" });
    expect(_ev._tag).toBe("Pong");
    expect(_err._tag).toBe("SuiStreamConnectionError");
  });
});
