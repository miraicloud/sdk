use sui_rpc::proto::sui::rpc::v2::{
    Checkpoint, Event, ExecutedTransaction, SubscribeCheckpointsResponse,
    SubscribeTransactionsResponse, Watermark,
};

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

/// Flattened Move event reference yielded by [`ExecutedTxEvent::event_items`] and
/// [`ExecutedTxBatchEvent::events`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutedEventItem<'a> {
    /// Checkpoint sequence number containing the transaction.
    pub checkpoint: u64,
    /// Progress watermark checkpoint from the transaction wire header.
    pub watermark_checkpoint: u64,
    /// 32-byte raw Sui transaction digest from the wire header.
    pub tx_digest: [u8; 32],
    /// Zero-based index of this event within its transaction's event list.
    pub event_index: usize,
    /// Decoded Sui RPC v2 `Event` protobuf message.
    pub event: &'a Event,
    /// Enclosing decoded Sui RPC v2 `ExecutedTransaction` protobuf message.
    pub transaction: &'a ExecutedTransaction,
}

/// Decoded executed transaction (or watermark tick) entry within an [`ExecutedTxBatchEvent`].
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutedTxEvent {
    /// Checkpoint sequence number from the 56-byte wire transaction header.
    pub checkpoint: u64,
    /// Watermark checkpoint sequence number from the 56-byte wire transaction header.
    pub watermark_checkpoint: u64,
    /// Number of Move events emitted by this transaction (clamped to `u16::MAX`; 0 on watermark ticks).
    pub event_count: u16,
    /// Whether `FLAG_HAS_EVENTS` (`0x02`) was set in the wire header.
    pub has_events: bool,
    /// Whether `FLAG_WATERMARK_TICK` (`0x04`) was set in the wire header.
    pub is_watermark_tick: bool,
    /// Upstream origin identifier byte.
    pub origin: u8,
    /// 32-byte raw Sui transaction digest (all zeroes when `is_watermark_tick` is `true`).
    pub digest: [u8; 32],
    /// Compressed zstd payload size in bytes as received on the wire.
    pub compressed_len: usize,
    /// Uncompressed protobuf payload size in bytes after zstd decompression.
    pub raw_len: usize,
    /// Full decoded Sui RPC v2 `SubscribeTransactionsResponse` protobuf message.
    pub response: SubscribeTransactionsResponse,
}

impl ExecutedTxEvent {
    /// Convenience accessor returning the inner `ExecutedTransaction`, if present
    /// (`None` on watermark ticks).
    #[inline]
    pub fn transaction(&self) -> Option<&ExecutedTransaction> {
        self.response.transaction.as_ref()
    }

    /// Convenience accessor returning the inner `Watermark`, if present.
    #[inline]
    pub fn watermark(&self) -> Option<&Watermark> {
        self.response.watermark.as_ref()
    }

    /// Convenience slice of Move `Event`s emitted by this transaction (empty slice when none).
    #[inline]
    pub fn events(&self) -> &[Event] {
        self.response
            .transaction
            .as_ref()
            .and_then(|tx| tx.events.as_ref())
            .map(|ev| ev.events.as_slice())
            .unwrap_or(&[])
    }

    /// Iterate Move events emitted by this transaction paired with checkpoint and transaction context.
    pub fn event_items(&self) -> impl Iterator<Item = ExecutedEventItem<'_>> {
        let checkpoint = self.checkpoint;
        let watermark_checkpoint = self.watermark_checkpoint;
        let tx_digest = self.digest;
        self.transaction().into_iter().flat_map(move |tx| {
            tx.events
                .as_ref()
                .map(|ev| ev.events.as_slice())
                .unwrap_or(&[])
                .iter()
                .enumerate()
                .map(move |(idx, event)| ExecutedEventItem {
                    checkpoint,
                    watermark_checkpoint,
                    tx_digest,
                    event_index: event.event_index.map(|i| i as usize).unwrap_or(idx),
                    event,
                    transaction: tx,
                })
        })
    }
}

/// Decoded batch of executed Sui transactions delivered on `"executed_transactions"`.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutedTxBatchEvent {
    /// Monotonic batch sequence number emitted by the relay.
    pub batch_seq: u32,
    /// Hub batch emission timestamp in Unix milliseconds.
    pub emit_ms: u64,
    /// Decoded executed transactions (and/or watermark ticks) in this batch (1..=64).
    pub transactions: Vec<ExecutedTxEvent>,
}

impl ExecutedTxBatchEvent {
    /// Iterate all Move events across every transaction in this batch (skipping watermark ticks
    /// and zero-event transactions).
    pub fn events(&self) -> impl Iterator<Item = ExecutedEventItem<'_>> {
        self.transactions.iter().flat_map(ExecutedTxEvent::event_items)
    }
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
    /// Batch of executed Sui transactions (and/or watermark ticks) from `"executed_transactions"`.
    ExecutedTxBatch(ExecutedTxBatchEvent),
    /// Server pong response to a client ping.
    Pong { ts: Option<u64> },
    /// Application-level JSON error frame sent by the server (`{"op":"error",...}`).
    ServerError { code: String, message: String },
}
