/**
 * Canonical BCS decoder for Sui Mysticeti consensus `SignedBlock`
 * (`Block::V1`, `Block::V2`, `Block::V3`).
 *
 * Byte-for-byte layout verified against `consensus/core/src/block.rs`:
 * - `SignedBlock { inner: Block, signature: Bytes }`
 * - `Block`: enum `{ V1 = 0, V2 = 1, V3 = 2 }` (canonical ULEB128 discriminant)
 * - `BlockV1`: `epoch(u64), round(u32), author(u32), timestamp_ms(u64), ancestors(Vec<BlockRef>), transactions(Vec<Transaction>), commit_votes(Vec<CommitVote>), misbehavior_reports(Vec<MisbehaviorReport>)`
 * - `BlockV2`: inserts `transaction_votes(Vec<BlockTransactionVotes>)` before `commit_votes`
 * - `BlockV3`: inserts `transaction_votes(Vec<BlockTransactionVotes>)` + `transaction_votes_cutoff_round(u32)` before `commit_votes`
 */

import { Effect, Iterable, Result, Schema } from "effect";
import { Hex } from "effect/encoding";
import { SuiStreamDecodeError } from "./errors.js";

const BlockVariant = Schema.Literals([0, 1, 2]).transform(["V1", "V2", "V3"]);
const decodeBlockVariant = Schema.decodeUnknownResult(BlockVariant);

/** Mysticeti consensus `Block` enum variant. */
export type BlockVersion = typeof BlockVariant.Type;

/** Reference to a block in the Mysticeti DAG (`consensus_types::block::BlockRef`). */
export interface BlockRef {
  readonly round: number;
  readonly author: number;
  readonly digest: Uint8Array;
  readonly digestHex: string;
}

/** Raw serialized Sui transaction inside a consensus block (`consensus_core::block::Transaction`). */
export interface ConsensusTransaction {
  readonly data: Uint8Array;
}

/** Explicit reject votes against transactions in a referenced block (`BlockTransactionVotes`). */
export interface BlockTransactionVotes {
  readonly blockRef: BlockRef;
  readonly rejects: ReadonlyArray<number>;
}

/** Vote on a committed sub-DAG (`CommitVote` = `CommitRef`). */
export interface CommitVote {
  readonly index: number;
  readonly digest: Uint8Array;
  readonly digestHex: string;
}

/** Proof attached to a validator misbehavior report (`MisbehaviorProof`). */
export type MisbehaviorProof = {
  readonly _tag: "InvalidBlock";
  readonly blockRef: BlockRef;
};

/** Report of misbehavior by another validator (`MisbehaviorReport`). */
export interface MisbehaviorReport {
  readonly target: number;
  readonly proof: MisbehaviorProof;
}

/** Decoded Mysticeti `SignedBlock` matching `consensus/core/src/block.rs`. */
export interface SignedBlock {
  readonly version: BlockVersion;
  readonly epoch: bigint;
  readonly round: number;
  readonly author: number;
  readonly timestampMs: bigint;
  readonly ancestors: ReadonlyArray<BlockRef>;
  readonly transactions: ReadonlyArray<ConsensusTransaction>;
  readonly transactionVotes: ReadonlyArray<BlockTransactionVotes>;
  readonly transactionVotesCutoffRound: number;
  readonly commitVotes: ReadonlyArray<CommitVote>;
  readonly misbehaviorReports: ReadonlyArray<MisbehaviorReport>;
  readonly signature: Uint8Array;
  readonly rawBcs: Uint8Array;
}

/** Lowercase hex string encoding of a byte slice. */
export const bytesToHex: (bytes: Uint8Array) => string = Hex.encode;

type Decoded<A> = Result.Result<A, Error>;

const invalid = (message: string) => Result.fail(new Error(message));

// The BCS layout and canonical ULEB128 rules are specific to Sui. Keep the
// cursor local to one parse, shared by the synchronous and Effect entry points.
const parseSignedBlock = (rawBcs: Uint8Array): Decoded<SignedBlock> =>
  Result.gen(function* () {
    let offset = 0;
    const remaining = () => rawBcs.byteLength - offset;

    const read = <A>(size: number, label: string, decode: (start: number) => A): Decoded<A> => {
      if (size > remaining()) {
        return invalid(
          `BCS truncated while reading ${label}: need ${size} bytes at offset ${offset}, have ${remaining()}`,
        );
      }
      const value = decode(offset);
      offset += size;
      return Result.succeed(value);
    };

    const uleb128 = (): Decoded<number> => {
      let value = 0;
      for (let shift = 0; shift <= 28; shift += 7) {
        if (remaining() === 0) return invalid(`truncated BCS ULEB128 at offset ${offset}`);
        const byte = rawBcs[offset++]!;
        if (shift === 28 && byte > 0x0f) return invalid(`BCS ULEB128 u32 overflow at offset ${offset - 1}`);
        if (shift > 0 && byte === 0)
          return invalid(`non-canonical BCS ULEB128 encoding at offset ${offset - 1}`);
        value |= (byte & 0x7f) << shift;
        if (byte < 0x80) return Result.succeed(value >>> 0);
      }
      return invalid("BCS ULEB128 exceeds 5 bytes");
    };

    const variant = yield* uleb128();
    const version = yield* Result.mapError(
      decodeBlockVariant(variant),
      () => new Error(`unsupported consensus Block BCS variant ${variant}`),
    );

    const view = new DataView(rawBcs.buffer, rawBcs.byteOffset, rawBcs.byteLength);
    const u16 = () => read(2, "u16", (start) => view.getUint16(start, true));
    const u32 = () => read(4, "u32", (start) => view.getUint32(start, true));
    const u64 = () => read(8, "u64", (start) => view.getBigUint64(start, true));
    const fixed = (size: number, label: string) =>
      read(size, label, (start) => rawBcs.slice(start, start + size));
    const bytes = (label: string) => Result.flatMap(uleb128(), (size) => fixed(size, label));

    const vector = <A>(label: string, item: () => Decoded<A>): Decoded<ReadonlyArray<A>> =>
      Result.flatMap(uleb128(), (length) => {
        // Every vector element in this layout consumes at least one byte.
        if (length > remaining()) {
          return invalid(
            `BCS vector "${label}" length ${length} exceeds remaining ${remaining()} bytes at offset ${offset}`,
          );
        }
        return Result.all(Iterable.take(Iterable.makeBy(item), length));
      });

    const blockRef = (): Decoded<BlockRef> =>
      Result.gen(function* () {
        const round = yield* u32();
        const author = yield* u32();
        const digest = yield* fixed(32, "BlockDigest");
        let hex: string | undefined;
        return { round, author, digest, get digestHex(): string { return hex ??= bytesToHex(digest); } };
      });

    const transaction = (): Decoded<ConsensusTransaction> =>
      Result.map(bytes("Transaction.data"), (data) => ({ data }));

    const votes = (): Decoded<BlockTransactionVotes> =>
      Result.gen(function* () {
        return {
          blockRef: yield* blockRef(),
          rejects: yield* vector("BlockTransactionVotes.rejects", u16),
        };
      });

    const commitVote = (): Decoded<CommitVote> =>
      Result.gen(function* () {
        const index = yield* u32();
        const digest = yield* fixed(32, "CommitDigest");
        let hex: string | undefined;
        return { index, digest, get digestHex(): string { return hex ??= bytesToHex(digest); } };
      });

    const report = (): Decoded<MisbehaviorReport> =>
      Result.gen(function* () {
        const target = yield* u32();
        const proof = yield* uleb128();
        if (proof !== 0) return yield* invalid(`unsupported MisbehaviorProof BCS variant ${proof}`);
        return { target, proof: { _tag: "InvalidBlock" as const, blockRef: yield* blockRef() } };
      });

    const block = {
      version,
      epoch: yield* u64(),
      round: yield* u32(),
      author: yield* u32(),
      timestampMs: yield* u64(),
      ancestors: yield* vector("ancestors", blockRef),
      transactions: yield* vector("transactions", transaction),
      transactionVotes: version === "V1" ? [] : yield* vector("transaction_votes", votes),
      transactionVotesCutoffRound: version === "V3" ? yield* u32() : 0,
      commitVotes: yield* vector("commit_votes", commitVote),
      misbehaviorReports: yield* vector("misbehavior_reports", report),
      signature: yield* bytes("SignedBlock.signature"),
      rawBcs,
    };
    if (remaining() !== 0) {
      return yield* invalid(
        `trailing ${remaining()} byte(s) after SignedBlock BCS payload (read ${offset} of ${rawBcs.byteLength})`,
      );
    }
    return block;
  });

/** Synchronous BCS decode of a canonical Mysticeti `SignedBlock` (throws on invalid BCS). */
export const decodeSignedBlockSync = (rawBcs: Uint8Array): SignedBlock =>
  Result.getOrThrow(parseSignedBlock(rawBcs));

/** Effectful BCS decode of a canonical Mysticeti `SignedBlock`. */
export const decodeSignedBlock = (
  rawBcs: Uint8Array,
  channel = "consensus_blocks",
): Effect.Effect<SignedBlock, SuiStreamDecodeError> =>
  Effect.suspend(() => Effect.fromResult(parseSignedBlock(rawBcs))).pipe(
    Effect.mapError(
      (cause) =>
        new SuiStreamDecodeError({
          message: `failed to decode consensus SignedBlock BCS: ${cause.message}`,
          channel,
          format: "bcs",
          cause,
        }),
    ),
  );
