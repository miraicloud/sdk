# `miraicloud-sui-stream`

Typed async Rust SDK for MiraiCloud's unified Sui live stream (`wss://api.mirai.cloud/v1/sui/mainnet/stream`).

## Features

- **All 3 multiplexed channels over one WebSocket:**
  - `Channel::CertifiedCheckpoints` (`"certified_checkpoints"`) — decoded into `sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`
  - `Channel::ExecutedCheckpoints` (`"executed_checkpoints"`) — decoded into `sui_rpc::proto::sui::rpc::v2::SubscribeCheckpointsResponse`
  - `Channel::ConsensusBlocks` (`"consensus_blocks"`) — decoded into typed Mysticeti `SignedBlock` (`BlockVersion::{V1, V2, V3}`)
- **Mandatory zstd decompression** using a single reused `zstd_safe::DCtx` with a bounded scratch buffer.
- **Automatic reconnect & live re-subscribe** with capped exponential backoff preserving the latest live channels and filters (`non_empty`, `authors`).
- **Live stream control** via cloneable `StreamHandle` (`subscribe`, `subscribe_with_filters`, `unsubscribe`, `unsubscribe_all`, `ping`, `close`).
- **Rustls TLS** (`tokio-tungstenite` + `ring` + `webpki-roots`), zero OpenSSL dependency.

## Quick Start

```rust
use miraicloud_sui_stream::{Channel, StreamConfig, StreamEvent, SuiStreamClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("MIRAICLOUD_API_KEY")?;

    let config = StreamConfig::new(api_key)
        .channels([
            Channel::CertifiedCheckpoints,
            Channel::ExecutedCheckpoints,
            Channel::ConsensusBlocks,
        ])
        .non_empty(true);

    let (mut stream, handle) = SuiStreamClient::connect(config).await?;

    while let Some(event) = stream.next().await {
        match event? {
            StreamEvent::Subscribed { channels, compression } => {
                println!("subscribed: {channels:?} ({compression})");
            }
            StreamEvent::CertifiedCheckpoint(cp) => {
                let tx_count = cp
                    .checkpoint()
                    .map(|c| c.transactions.len())
                    .unwrap_or(0);
                println!("certified checkpoint #{} ({tx_count} txs)", cp.seq);
            }
            StreamEvent::ExecutedCheckpoint(cp) => {
                println!("executed checkpoint #{} ({} -> {} B)", cp.seq, cp.compressed_len, cp.raw_len);
            }
            StreamEvent::ConsensusBatch(batch) => {
                for entry in &batch.blocks {
                    println!(
                        "consensus {:?} epoch={} round={} author={} txs={} ancestors={}",
                        entry.block.version,
                        entry.epoch,
                        entry.round,
                        entry.author,
                        entry.block.transactions.len(),
                        entry.block.ancestors.len(),
                    );
                }
            }
            StreamEvent::Pong { ts } => println!("pong ts={ts:?}"),
            StreamEvent::ServerError { code, message } => {
                eprintln!("server error [{code}]: {message}");
            }
        }
    }

    let _ = handle.close().await;
    Ok(())
}
```

## Running the Example

```bash
MIRAICLOUD_API_KEY="mc1_..." cargo run -p miraicloud-sui-stream --example watch
```

Optional environment variables supported by `examples/watch.rs`:

- `MIRAICLOUD_API_KEY` (required): MiraiCloud API key (`mc1_...`)
- `MIRAICLOUD_STREAM_ENDPOINT`: custom WebSocket URL (defaults to `wss://api.mirai.cloud/v1/sui/mainnet/stream`)
- `MIRAICLOUD_CHANNELS`: comma-separated channels (defaults to `certified_checkpoints,executed_checkpoints,consensus_blocks`)
- `MIRAICLOUD_NON_EMPTY`: `1` or `true` to filter `consensus_blocks` to non-empty blocks
- `MIRAICLOUD_AUTHORS`: comma-separated validator author indices (e.g. `0,12,42`)
