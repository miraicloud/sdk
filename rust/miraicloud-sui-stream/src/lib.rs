//! Typed async Rust SDK for MiraiCloud's unified Sui live stream
//! (`wss://api.mirai.cloud/v1/sui/mainnet/stream`).
//!
//! Multiplexes all three self-describing zstd-compressed Sui channels over a single WebSocket:
//! - [`Channel::CertifiedCheckpoints`] (`"certified_checkpoints"`) — decoded into
//!   [`sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`]
//! - [`Channel::ExecutedCheckpoints`] (`"executed_checkpoints"`) — decoded into
//!   [`sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`]
//! - [`Channel::ConsensusBlocks`] (`"consensus_blocks"`) — decoded into typed Mysticeti
//!   [`SignedBlock`] (`BlockVersion::{V1, V2, V3}`)
//!
//! # Quick Start
//!
//! ```no_run
//! use miraicloud_sui_stream::{Channel, StreamConfig, StreamEvent, SuiStreamClient};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = StreamConfig::new("mc1_your_api_key")
//!     .channels([Channel::CertifiedCheckpoints, Channel::ConsensusBlocks])
//!     .non_empty(true);
//!
//! let (mut stream, handle) = SuiStreamClient::connect(config).await?;
//!
//! while let Some(event) = stream.next().await {
//!     match event? {
//!         StreamEvent::CertifiedCheckpoint(cp) => {
//!             println!("certified checkpoint #{}", cp.seq);
//!         }
//!         StreamEvent::ConsensusBatch(batch) => {
//!             println!("consensus batch #{} ({} blocks)", batch.batch_seq, batch.blocks.len());
//!         }
//!         _ => {}
//!     }
//! }
//!
//! handle.close().await?;
//! # Ok(())
//! # }
//! ```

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
pub use client::{StreamHandle, SuiStream, SuiStreamClient};
pub use config::{
    Channel, DEFAULT_ENDPOINT, DEFAULT_MAX_DECOMPRESSED_BYTES, DEFAULT_PING_INTERVAL,
    ReconnectConfig, StreamConfig, StreamConfigBuilder,
};
pub use error::StreamError;
pub use event::{CheckpointEvent, ConsensusBatchEvent, ConsensusBlockEvent, StreamEvent};
pub use sui_rpc;
pub use wire::FrameDecoder;
