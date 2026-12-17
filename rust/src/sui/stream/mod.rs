//! Typed async Rust client for MiraiCloud's unified 4-channel Sui Mainnet stream
//! (`wss://api.mirai.cloud/v1/sui/mainnet/stream`).
//!
//! Multiplexes all four self-describing zstd-compressed Sui channels over a single WebSocket:
//! - [`Channel::CertifiedCheckpoints`] (`"certified_checkpoints"`) — decoded into
//!   [`sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`]
//! - [`Channel::ExecutedCheckpoints`] (`"executed_checkpoints"`) — decoded into
//!   [`sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`]
//! - [`Channel::ConsensusBlocks`] (`"consensus_blocks"`) — decoded into typed Mysticeti
//!   [`SignedBlock`] (`BlockVersion::{V1, V2, V3}`)
//! - [`Channel::ExecutedTransactions`] (`"executed_transactions"`) — decoded into
//!   [`sui_rpc::proto::sui::rpc::v2::SubscribeTransactionsResponse`]

pub mod bcs_block;
pub mod client;
pub mod config;
pub mod error;
pub mod event;
pub mod wire;

pub use bcs_block::{
    BlockRef, BlockTransactionVotes, BlockVersion, CommitVote, ConsensusTransaction,
    ConsensusTransactionKind, MisbehaviorProof, MisbehaviorReport, SignedBlock,
    compute_block_digest,
};
pub use client::{StreamHandle, SuiStream, SuiStreamBuilder, SuiStreamClient};
pub use config::{
    Channel, DEFAULT_ENDPOINT, DEFAULT_MAX_DECOMPRESSED_BYTES, DEFAULT_PING_INTERVAL,
    ReconnectConfig, StreamConfig, StreamConfigBuilder,
};
pub use error::StreamError;
pub use event::{
    CheckpointEvent, ConsensusBatchEvent, ConsensusBlockEvent, ExecutedEventItem,
    ExecutedTxBatchEvent, ExecutedTxEvent, StreamEvent,
};
pub use sui_rpc;
pub use wire::FrameDecoder;
