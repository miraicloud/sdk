//! Exact canonical BCS decoder for Sui Mysticeti consensus [`SignedBlock`] (`Block::V1`, `V2`, `V3`).
//!
//! Layout verified directly against Sui `consensus/core/src/block.rs`, `consensus/core/src/commit.rs`,
//! `consensus/types/src/block.rs`, and `crates/sui-types/src/messages_consensus.rs`:
//! - `SignedBlock { inner: Block, signature: Bytes }`
//! - `Block`: ULEB128 enum discriminant `0 = V1`, `1 = V2`, `2 = V3`
//! - Common prefix (`V1`, `V2`, `V3`):
//!   - `epoch: u64` (8 B LE)
//!   - `round: u32` (4 B LE)
//!   - `author: u32` (`AuthorityIndex`, 4 B LE)
//!   - `timestamp_ms: u64` (8 B LE)
//!   - `ancestors: Vec<BlockRef>` (`BlockRef = round(u32) + author(u32) + digest([u8; 32])`, 40 B each)
//!   - `transactions: Vec<Transaction>` (`Transaction { data: Bytes }`)
//! - Version-specific tail:
//!   - `V1`: `commit_votes: Vec<CommitVote>`, `misbehavior_reports: Vec<MisbehaviorReport>`
//!   - `V2`: `transaction_votes: Vec<BlockTransactionVotes>`, `commit_votes`, `misbehavior_reports`
//!   - `V3`: `transaction_votes: Vec<BlockTransactionVotes>`, `transaction_votes_cutoff_round: u32`, `commit_votes`, `misbehavior_reports`
//! - `signature: Bytes`

use blake2::digest::consts::U32;
use blake2::{Blake2b, Digest};
use bytes::Bytes;

use crate::error::StreamError;

/// Exact BCS byte width of a [`BlockRef`]: `round (4) + author (4) + digest (32)`.
pub const BCS_BLOCK_REF_BYTES: usize = 40;

/// Exact BCS byte width of a [`CommitVote`]: `index (4) + digest (32)`.
pub const BCS_COMMIT_VOTE_BYTES: usize = 36;

/// Mysticeti `Block` schema version discriminant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BlockVersion {
    /// `Block::V1` (BCS enum variant `0`).
    V1,
    /// `Block::V2` (BCS enum variant `1`, adds `transaction_votes`).
    V2,
    /// `Block::V3` (BCS enum variant `2`, adds `transaction_votes_cutoff_round`).
    V3,
}

impl BlockVersion {
    /// Numeric version (`1`, `2`, or `3`).
    #[inline]
    pub const fn as_u8(self) -> u8 {
        match self {
            BlockVersion::V1 => 1,
            BlockVersion::V2 => 2,
            BlockVersion::V3 => 3,
        }
    }
}

/// Reference to a Mysticeti consensus block (`consensus_types::block::BlockRef`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlockRef {
    pub round: u32,
    pub author: u32,
    pub digest: [u8; 32],
}

/// Vote on a consensus commit (`consensus_core::commit::CommitVote` / `CommitRef`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommitVote {
    pub index: u32,
    pub digest: [u8; 32],
}

/// Reject votes for transactions in a referenced ancestor block (`BlockTransactionVotes`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockTransactionVotes {
    pub block_ref: BlockRef,
    pub rejects: Vec<u16>,
}

/// Proof attached to a [`MisbehaviorReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MisbehaviorProof {
    InvalidBlock(BlockRef),
}

/// Report of authority misbehavior embedded in a consensus block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MisbehaviorReport {
    pub target: u32,
    pub proof: MisbehaviorProof,
}

/// Discriminant of Sui `ConsensusTransactionKind` (`sui_types::messages_consensus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConsensusTransactionKind {
    CertifiedTransaction,
    CheckpointSignature,
    EndOfPublish,
    CapabilityNotification,
    NewJwkFetched,
    RandomnessStateUpdate,
    RandomnessDkgMessage,
    RandomnessDkgConfirmation,
    CapabilityNotificationV2,
    UserTransaction,
    ExecutionTimeObservation,
    CheckpointSignatureV2,
    UserTransactionV2,
    UpdateTransactionDenyConfig,
    /// Forward-compatible fallback for newer Sui variants or non-standard opaque payloads.
    Unknown(Option<u32>),
}

impl ConsensusTransactionKind {
    #[inline]
    pub const fn from_variant(variant: u32) -> Self {
        match variant {
            0 => Self::CertifiedTransaction,
            1 => Self::CheckpointSignature,
            2 => Self::EndOfPublish,
            3 => Self::CapabilityNotification,
            4 => Self::NewJwkFetched,
            5 => Self::RandomnessStateUpdate,
            6 => Self::RandomnessDkgMessage,
            7 => Self::RandomnessDkgConfirmation,
            8 => Self::CapabilityNotificationV2,
            9 => Self::UserTransaction,
            10 => Self::ExecutionTimeObservation,
            11 => Self::CheckpointSignatureV2,
            12 => Self::UserTransactionV2,
            13 => Self::UpdateTransactionDenyConfig,
            other => Self::Unknown(Some(other)),
        }
    }
}

/// Transaction payload carried inside a Mysticeti consensus block (`consensus_core::block::Transaction`).
///
/// Sui wraps each consensus message in `ConsensusTransaction { tracking_id: [u8; 8], kind: ConsensusTransactionKind }`.
/// Both the parsed [`ConsensusTransactionKind`] and the exact raw BCS bytes are preserved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsensusTransaction {
    /// 8-byte Sui consensus tracking ID if `data` starts with a valid `ConsensusTransaction` header.
    pub tracking_id: Option<[u8; 8]>,
    /// Parsed `ConsensusTransactionKind` discriminant (never fails block decoding on unknown future variants).
    pub kind: ConsensusTransactionKind,
    /// Byte offset into `data` immediately after `tracking_id` + kind ULEB128 discriminant, if parsed.
    payload_offset: usize,
    /// Raw serialized transaction bytes from the Mysticeti block.
    pub data: Bytes,
}

impl ConsensusTransaction {
    /// Construct a [`ConsensusTransaction`] from raw block transaction bytes, parsing the Sui
    /// `ConsensusTransaction` header (`tracking_id: [u8; 8]` + ULEB128 kind discriminant) when present.
    pub fn from_raw(data: Bytes) -> Self {
        if data.len() >= 9 {
            let mut tracking_id = [0u8; 8];
            tracking_id.copy_from_slice(&data[..8]);
            if let Ok((variant, next_pos)) = read_uleb128_u32(&data, 8) {
                return Self {
                    tracking_id: Some(tracking_id),
                    kind: ConsensusTransactionKind::from_variant(variant),
                    payload_offset: next_pos,
                    data,
                };
            }
        }
        Self {
            tracking_id: None,
            kind: ConsensusTransactionKind::Unknown(None),
            payload_offset: 0,
            data,
        }
    }

    /// Returns `true` if this consensus transaction carries a user transaction
    /// (`UserTransaction`, `UserTransactionV2`, or legacy `CertifiedTransaction`).
    #[inline]
    pub const fn is_user_transaction(&self) -> bool {
        matches!(
            self.kind,
            ConsensusTransactionKind::UserTransaction
                | ConsensusTransactionKind::UserTransactionV2
                | ConsensusTransactionKind::CertifiedTransaction
        )
    }

    /// Returns the inner BCS payload bytes following `tracking_id` and `kind`, if the
    /// `ConsensusTransaction` header was recognized.
    #[inline]
    pub fn payload_bytes(&self) -> Option<&[u8]> {
        if self.tracking_id.is_some() {
            self.data.get(self.payload_offset..)
        } else {
            None
        }
    }
}

/// Fully typed BCS-decoded Mysticeti `SignedBlock` (`Block::{V1, V2, V3}` + `signature`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedBlock {
    /// Block schema version (`V1`, `V2`, or `V3`).
    pub version: BlockVersion,
    /// Consensus epoch number.
    pub epoch: u64,
    /// Consensus DAG round number.
    pub round: u32,
    /// Authority index (`AuthorityIndex(u32)`) of the block author.
    pub author: u32,
    /// Block proposal timestamp in Unix milliseconds.
    pub timestamp_ms: u64,
    /// References to ancestor blocks in previous rounds.
    pub ancestors: Vec<BlockRef>,
    /// Transactions included in this block.
    pub transactions: Vec<ConsensusTransaction>,
    /// Explicit reject votes on transactions in referenced blocks (`V2` and `V3`; empty for `V1`).
    pub transaction_votes: Vec<BlockTransactionVotes>,
    /// Highest round without implicit accept votes (`Some(round)` for `V3`; `None` for `V1`/`V2`).
    pub transaction_votes_cutoff_round: Option<u32>,
    /// Votes on consensus commits observed by the author.
    pub commit_votes: Vec<CommitVote>,
    /// Reports of misbehavior by other authorities.
    pub misbehavior_reports: Vec<MisbehaviorReport>,
    /// Protocol key signature bytes over the inner `Block` intent digest.
    pub signature: Bytes,
    /// Exact raw canonical BCS bytes of the `SignedBlock`.
    pub raw_bcs: Bytes,
}

impl SignedBlock {
    /// Decode a canonical BCS-encoded Mysticeti `SignedBlock` (supporting `V1`, `V2`, and `V3`).
    pub fn decode_bcs(raw_bcs: Bytes) -> Result<Self, StreamError> {
        let mut cursor = BcsCursor::new(&raw_bcs);

        let variant = cursor.read_uleb128_u32()?;
        let version = match variant {
            0 => BlockVersion::V1,
            1 => BlockVersion::V2,
            2 => BlockVersion::V3,
            other => {
                return Err(StreamError::BcsDecode(format!(
                    "unsupported consensus Block BCS variant {other}"
                )));
            }
        };

        let epoch = cursor.read_u64_le()?;
        let round = cursor.read_u32_le()?;
        let author = cursor.read_u32_le()?;
        let timestamp_ms = cursor.read_u64_le()?;

        let ancestor_count = cursor.read_vec_len(BCS_BLOCK_REF_BYTES)?;
        let mut ancestors = Vec::with_capacity(ancestor_count);
        for _ in 0..ancestor_count {
            ancestors.push(cursor.read_block_ref()?);
        }

        // Each Transaction has at least a 1-byte ULEB128 length prefix.
        let tx_count = cursor.read_vec_len(1)?;
        let mut transactions = Vec::with_capacity(tx_count);
        for _ in 0..tx_count {
            let tx_bytes = cursor.read_bytes(&raw_bcs)?;
            transactions.push(ConsensusTransaction::from_raw(tx_bytes));
        }

        let (transaction_votes, transaction_votes_cutoff_round) = match version {
            BlockVersion::V1 => (Vec::new(), None),
            BlockVersion::V2 => (cursor.read_transaction_votes()?, None),
            BlockVersion::V3 => {
                let votes = cursor.read_transaction_votes()?;
                let cutoff = cursor.read_u32_le()?;
                (votes, Some(cutoff))
            }
        };

        let commit_vote_count = cursor.read_vec_len(BCS_COMMIT_VOTE_BYTES)?;
        let mut commit_votes = Vec::with_capacity(commit_vote_count);
        for _ in 0..commit_vote_count {
            let index = cursor.read_u32_le()?;
            let digest = cursor.read_fixed_32()?;
            commit_votes.push(CommitVote { index, digest });
        }

        // Each MisbehaviorReport is target(4) + enum_tag(>=1) + BlockRef(40) = 45 B minimum.
        let report_count = cursor.read_vec_len(4 + 1 + BCS_BLOCK_REF_BYTES)?;
        let mut misbehavior_reports = Vec::with_capacity(report_count);
        for _ in 0..report_count {
            let target = cursor.read_u32_le()?;
            let proof_variant = cursor.read_uleb128_u32()?;
            let proof = match proof_variant {
                0 => MisbehaviorProof::InvalidBlock(cursor.read_block_ref()?),
                other => {
                    return Err(StreamError::BcsDecode(format!(
                        "unsupported MisbehaviorProof BCS variant {other}"
                    )));
                }
            };
            misbehavior_reports.push(MisbehaviorReport { target, proof });
        }

        let signature = cursor.read_bytes(&raw_bcs)?;

        if cursor.remaining() != 0 {
            return Err(StreamError::BcsDecode(format!(
                "trailing {} unconsumed byte(s) after SignedBlock",
                cursor.remaining()
            )));
        }

        Ok(Self {
            version,
            epoch,
            round,
            author,
            timestamp_ms,
            ancestors,
            transactions,
            transaction_votes,
            transaction_votes_cutoff_round,
            commit_votes,
            misbehavior_reports,
            signature,
            raw_bcs,
        })
    }

    /// Compute the canonical 32-byte Sui consensus `BlockDigest` (unkeyed Blake2b-256 over `raw_bcs`),
    /// matching `VerifiedBlock::compute_digest` in `consensus/core/src/block.rs`.
    pub fn compute_digest(&self) -> [u8; 32] {
        compute_block_digest(&self.raw_bcs)
    }

    /// Construct a [`BlockRef`] for this block using its computed canonical digest.
    pub fn block_ref(&self) -> BlockRef {
        BlockRef {
            round: self.round,
            author: self.author,
            digest: self.compute_digest(),
        }
    }
}

/// Compute the canonical 32-byte Sui consensus `BlockDigest`: unkeyed Blake2b-256 over raw BCS `SignedBlock`.
#[inline]
pub fn compute_block_digest(signed_block_bcs: &[u8]) -> [u8; 32] {
    let mut hasher = Blake2b::<U32>::new();
    hasher.update(signed_block_bcs);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

struct BcsCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> BcsCursor<'a> {
    #[inline]
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], StreamError> {
        if len > self.remaining() {
            return Err(StreamError::BcsDecode(format!(
                "unexpected EOF at offset {}: need {len} byte(s), have {}",
                self.pos,
                self.remaining()
            )));
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.buf[start..self.pos])
    }

    #[inline]
    fn read_u16_le(&mut self) -> Result<u16, StreamError> {
        let s = self.read_slice(2)?;
        Ok(u16::from_le_bytes([s[0], s[1]]))
    }

    #[inline]
    fn read_u32_le(&mut self) -> Result<u32, StreamError> {
        let s = self.read_slice(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    #[inline]
    fn read_u64_le(&mut self) -> Result<u64, StreamError> {
        let s = self.read_slice(8)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    #[inline]
    fn read_fixed_32(&mut self) -> Result<[u8; 32], StreamError> {
        let s = self.read_slice(32)?;
        let mut out = [0u8; 32];
        out.copy_from_slice(s);
        Ok(out)
    }

    #[inline]
    fn read_uleb128_u32(&mut self) -> Result<u32, StreamError> {
        let (val, next) = read_uleb128_u32(self.buf, self.pos)?;
        self.pos = next;
        Ok(val)
    }

    #[inline]
    fn read_vec_len(&mut self, min_elem_bytes: usize) -> Result<usize, StreamError> {
        let len = self.read_uleb128_u32()? as usize;
        let min_bytes = len
            .checked_mul(min_elem_bytes)
            .ok_or_else(|| StreamError::BcsDecode("BCS vector length overflow".into()))?;
        if min_bytes > self.remaining() {
            return Err(StreamError::BcsDecode(format!(
                "BCS vector length {len} exceeds remaining {} byte(s)",
                self.remaining()
            )));
        }
        Ok(len)
    }

    #[inline]
    fn read_bytes(&mut self, backing: &Bytes) -> Result<Bytes, StreamError> {
        let len = self.read_vec_len(1)?;
        let start = self.pos;
        let end = start + len;
        self.pos = end;
        Ok(backing.slice(start..end))
    }

    #[inline]
    fn read_block_ref(&mut self) -> Result<BlockRef, StreamError> {
        let round = self.read_u32_le()?;
        let author = self.read_u32_le()?;
        let digest = self.read_fixed_32()?;
        Ok(BlockRef {
            round,
            author,
            digest,
        })
    }

    fn read_transaction_votes(&mut self) -> Result<Vec<BlockTransactionVotes>, StreamError> {
        // Each BlockTransactionVotes is BlockRef (40 B) + rejects ULEB128 len (>=1 B) = 41 B minimum.
        let count = self.read_vec_len(BCS_BLOCK_REF_BYTES + 1)?;
        let mut votes = Vec::with_capacity(count);
        for _ in 0..count {
            let block_ref = self.read_block_ref()?;
            let reject_count = self.read_vec_len(2)?;
            let mut rejects = Vec::with_capacity(reject_count);
            for _ in 0..reject_count {
                rejects.push(self.read_u16_le()?);
            }
            votes.push(BlockTransactionVotes { block_ref, rejects });
        }
        Ok(votes)
    }
}

/// Decode a canonical BCS ULEB128-encoded `u32` (at most 5 bytes, rejecting non-canonical trailing zeros).
#[inline]
pub(crate) fn read_uleb128_u32(buf: &[u8], mut pos: usize) -> Result<(u32, usize), StreamError> {
    let mut value = 0u32;
    let mut shift = 0u32;
    for byte_idx in 0..5 {
        if pos >= buf.len() {
            return Err(StreamError::BcsDecode(format!(
                "truncated BCS ULEB128 at offset {pos}"
            )));
        }
        let b = buf[pos];
        pos += 1;
        if byte_idx == 4 && b > 0x0f {
            return Err(StreamError::BcsDecode("BCS ULEB128 u32 overflow".into()));
        }
        if byte_idx > 0 && b == 0 {
            return Err(StreamError::BcsDecode(
                "non-canonical BCS ULEB128 encoding".into(),
            ));
        }
        value |= u32::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Ok((value, pos));
        }
        shift += 7;
    }
    Err(StreamError::BcsDecode(
        "BCS ULEB128 exceeds 5 bytes".into(),
    ))
}
