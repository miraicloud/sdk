/**
 * Zero-dependency canonical BCS decoder for Sui Mysticeti consensus `SignedBlock`
 * (`Block::V1`, `Block::V2`, `Block::V3`).
 *
 * Byte-for-byte layout verified against `consensus/core/src/block.rs`:
 * - `SignedBlock { inner: Block, signature: Bytes }`
 * - `Block`: enum `{ V1 = 0, V2 = 1, V3 = 2 }` (canonical ULEB128 discriminant)
 * - `BlockV1`: `epoch(u64), round(u32), author(u32), timestamp_ms(u64), ancestors(Vec<BlockRef>), transactions(Vec<Transaction>), commit_votes(Vec<CommitVote>), misbehavior_reports(Vec<MisbehaviorReport>)`
 * - `BlockV2`: inserts `transaction_votes(Vec<BlockTransactionVotes>)` before `commit_votes`
 * - `BlockV3`: inserts `transaction_votes(Vec<BlockTransactionVotes>)` + `transaction_votes_cutoff_round(u32)` before `commit_votes`
 */

import { Effect } from "effect";
import { SuiStreamDecodeError } from "./errors.js";

/** Mysticeti consensus `Block` enum variant. */
export type BlockVersion = "V1" | "V2" | "V3";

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

const HEX = "0123456789abcdef";

/** Lowercase hex string encoding of a byte slice (zero external deps). */
export const bytesToHex = (bytes: Uint8Array): string => {
  let out = "";
  for (let i = 0; i < bytes.byteLength; i++) {
    const b = bytes[i]!;
    out += HEX[b >>> 4]! + HEX[b & 0x0f]!;
  }
  return out;
};

class BcsReader {
  private readonly view: DataView;
  private offset = 0;

  constructor(private readonly bytes: Uint8Array) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  get remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  get position(): number {
    return this.offset;
  }

  private ensure(n: number, label: string): void {
    if (n < 0 || this.offset + n > this.bytes.byteLength) {
      throw new Error(
        `BCS truncated while reading ${label}: need ${n} bytes at offset ${this.offset}, have ${this.remaining}`,
      );
    }
  }

  readU16(): number {
    this.ensure(2, "u16");
    const v = this.view.getUint16(this.offset, true);
    this.offset += 2;
    return v;
  }

  readU32(): number {
    this.ensure(4, "u32");
    const v = this.view.getUint32(this.offset, true);
    this.offset += 4;
    return v;
  }

  readU64(): bigint {
    this.ensure(8, "u64");
    const v = this.view.getBigUint64(this.offset, true);
    this.offset += 8;
    return v;
  }

  readFixedBytes(len: number, label: string): Uint8Array {
    this.ensure(len, label);
    const slice = this.bytes.slice(this.offset, this.offset + len);
    this.offset += len;
    return slice;
  }

  /** Canonical BCS ULEB128 u32 (at most 5 bytes, rejects non-canonical trailing zeros and overflow). */
  readUleb128(): number {
    let value = 0;
    let shift = 0;
    for (let byteIdx = 0; byteIdx < 5; byteIdx++) {
      if (this.offset >= this.bytes.byteLength) {
        throw new Error(`truncated BCS ULEB128 at offset ${this.offset}`);
      }
      const b = this.bytes[this.offset++]!;
      if (byteIdx === 4 && b > 0x0f) {
        throw new Error(`BCS ULEB128 u32 overflow at offset ${this.offset - 1}`);
      }
      if (byteIdx > 0 && b === 0) {
        throw new Error(`non-canonical BCS ULEB128 encoding at offset ${this.offset - 1}`);
      }
      value = (value | ((b & 0x7f) << shift)) >>> 0;
      if (b < 0x80) {
        return value;
      }
      shift += 7;
    }
    throw new Error("BCS ULEB128 exceeds 5 bytes");
  }

  readBytes(label: string): Uint8Array {
    const len = this.readUleb128();
    return this.readFixedBytes(len, label);
  }

  readVec<T>(label: string, readItem: () => T): T[] {
    const len = this.readUleb128();
    if (len > this.remaining && len > 0) {
      // Every non-ZST BCS element consumes at least 1 byte.
      throw new Error(
        `BCS vector "${label}" length ${len} exceeds remaining ${this.remaining} bytes at offset ${this.offset}`,
      );
    }
    const items = new Array<T>(len);
    for (let i = 0; i < len; i++) {
      items[i] = readItem();
    }
    return items;
  }
}

const readBlockRef = (r: BcsReader): BlockRef => {
  const round = r.readU32();
  const author = r.readU32();
  const digest = r.readFixedBytes(32, "BlockDigest");
  return { round, author, digest, digestHex: bytesToHex(digest) };
};

const readTransaction = (r: BcsReader): ConsensusTransaction => ({
  data: r.readBytes("Transaction.data"),
});

const readBlockTransactionVotes = (r: BcsReader): BlockTransactionVotes => {
  const blockRef = readBlockRef(r);
  const rejects = r.readVec("BlockTransactionVotes.rejects", () => r.readU16());
  return { blockRef, rejects };
};

const readCommitVote = (r: BcsReader): CommitVote => {
  const index = r.readU32();
  const digest = r.readFixedBytes(32, "CommitDigest");
  return { index, digest, digestHex: bytesToHex(digest) };
};

const readMisbehaviorReport = (r: BcsReader): MisbehaviorReport => {
  const target = r.readU32();
  const variant = r.readUleb128();
  if (variant !== 0) {
    throw new Error(`unsupported MisbehaviorProof BCS variant ${variant}`);
  }
  const blockRef = readBlockRef(r);
  return {
    target,
    proof: { _tag: "InvalidBlock", blockRef },
  };
};

/** Synchronous BCS decode of a canonical Mysticeti `SignedBlock` (throws on invalid BCS). */
export const decodeSignedBlockSync = (rawBcs: Uint8Array): SignedBlock => {
  const r = new BcsReader(rawBcs);
  const variant = r.readUleb128();
  let version: BlockVersion;
  if (variant === 0) version = "V1";
  else if (variant === 1) version = "V2";
  else if (variant === 2) version = "V3";
  else throw new Error(`unsupported consensus Block BCS variant ${variant}`);

  const epoch = r.readU64();
  const round = r.readU32();
  const author = r.readU32();
  const timestampMs = r.readU64();
  const ancestors = r.readVec("ancestors", () => readBlockRef(r));
  const transactions = r.readVec("transactions", () => readTransaction(r));

  let transactionVotes: ReadonlyArray<BlockTransactionVotes> = [];
  let transactionVotesCutoffRound = 0;

  if (version === "V2" || version === "V3") {
    transactionVotes = r.readVec("transaction_votes", () => readBlockTransactionVotes(r));
  }
  if (version === "V3") {
    transactionVotesCutoffRound = r.readU32();
  }

  const commitVotes = r.readVec("commit_votes", () => readCommitVote(r));
  const misbehaviorReports = r.readVec("misbehavior_reports", () => readMisbehaviorReport(r));
  const signature = r.readBytes("SignedBlock.signature");

  if (r.remaining !== 0) {
    throw new Error(`trailing ${r.remaining} byte(s) after SignedBlock BCS payload (read ${r.position} of ${rawBcs.byteLength})`);
  }

  return {
    version,
    epoch,
    round,
    author,
    timestampMs,
    ancestors,
    transactions,
    transactionVotes,
    transactionVotesCutoffRound,
    commitVotes,
    misbehaviorReports,
    signature,
    rawBcs,
  };
};

/** Effect-wrapped BCS decode of a canonical Mysticeti `SignedBlock`. */
export const decodeSignedBlock = (
  rawBcs: Uint8Array,
  channel = "consensus_blocks",
): Effect.Effect<SignedBlock, SuiStreamDecodeError> =>
  Effect.try({
    try: () => decodeSignedBlockSync(rawBcs),
    catch: (cause) =>
      new SuiStreamDecodeError({
        message: `failed to decode consensus SignedBlock BCS: ${cause instanceof Error ? cause.message : String(cause)}`,
        channel,
        format: "bcs",
        cause,
      }),
  });
