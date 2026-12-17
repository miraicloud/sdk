use sui_rpc::proto::sui::rpc::v2::{Checkpoint, SubscribeCheckpointsResponse};

use super::bcs_block::SignedBlock;
use super::config::Channel;

/// Decoded checkpoint frame delivered on `"certified_checkpoints"` or `"executed_checkpoints"`.
#[derive(Debug, Clone, PartialEq)]
pub struct CheckpointEvent {
    /// Checkpoint sequence number from the binary wire header.
    pub seq: u64,
    /// Hub emission timestamp in Unix milliseconds.
    pub hub_ms: u64,
    /// Upstream origin identifier byte.
    pub origin: u8,
    /// Compressed zstd payload size in bytes as received on the wire.
    pub compressed_len: usize,
    /// Uncompressed protobuf payload size in bytes after zstd decompression.
    pub raw_len: usize,
    /// Decoded Sui RPC v2 `SubscribeCheckpointsResponse` protobuf message.
    pub response: SubscribeCheckpointsResponse,
}

impl CheckpointEvent {
    /// Convenience accessor returning the inner `Checkpoint` protobuf message, if present.
    #[inline]
    pub fn checkpoint(&self) -> Option<&Checkpoint> {
        self.response.checkpoint.as_ref()
    }
}

/// Decoded Mysticeti consensus block entry within a [`ConsensusBatchEvent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsensusBlockEvent {
    /// Consensus epoch from the 64-byte wire block header.
    pub epoch: u64,
    /// Consensus DAG round from the 64-byte wire block header.
    pub round: u32,
    /// Validator authority index from the 64-byte wire block header.
    pub author: u16,
    /// Transaction count reported in the 64-byte wire block header (clamped to `u16::MAX`).
    pub tx_count: u16,
    /// Block proposal timestamp in Unix milliseconds.
    pub timestamp_ms: u64,
    /// Whether `FLAG_HAS_TXS` (`0x02`) was set in the wire header.
    pub has_txs: bool,
    /// Upstream origin identifier byte.
    pub origin: u8,
    /// 32-byte canonical Blake2b-256 `BlockDigest` from the wire header.
    pub digest: [u8; 32],
    /// Compressed zstd payload size in bytes as received on the wire.
    pub compressed_len: usize,
    /// Uncompressed BCS payload size in bytes after zstd decompression.
    pub raw_len: usize,
    /// Fully typed BCS-decoded Mysticeti `SignedBlock`.
    pub block: SignedBlock,
}

/// Decoded batch of Mysticeti consensus blocks delivered on `"consensus_blocks"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsensusBatchEvent {
    /// Monotonic batch sequence number emitted by the consensus hub.
    pub batch_seq: u32,
    /// Hub batch emission timestamp in Unix milliseconds.
    pub emit_ms: u64,
    /// Decoded consensus blocks in this batch (1..=20).
    pub blocks: Vec<ConsensusBlockEvent>,
}

/// Typed event yielded by [`super::SuiStream`].
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum StreamEvent {
    /// Subscription acknowledgement emitted after connect or live `subscribe`/`unsubscribe`.
    Subscribed {
        channels: Vec<Channel>,
        compression: String,
    },
    /// Certified (finalized) checkpoint from `"certified_checkpoints"`.
    CertifiedCheckpoint(CheckpointEvent),
    /// Fast-path executed checkpoint from `"executed_checkpoints"`.
    ExecutedCheckpoint(CheckpointEvent),
    /// Batch of Mysticeti consensus blocks from `"consensus_blocks"`.
    ConsensusBatch(ConsensusBatchEvent),
    /// Server pong response to a client ping.
    Pong { ts: Option<u64> },
    /// Application-level JSON error frame sent by the server (`{"op":"error",...}`).
    ServerError { code: String, message: String },
}
