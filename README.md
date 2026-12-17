# MiraiCloud SDKs

Official **Rust** (`miraicloud-sui-stream`) and **Effect v4 TypeScript** (`@miraicloud/sdk`) SDKs for [mirai.cloud](https://mirai.cloud).

Full streaming protocol documentation: [mirai.cloud/chains/sui/stream](https://mirai.cloud/chains/sui/stream).

## Unified Sui Live Stream

Both SDKs connect to `wss://api.mirai.cloud/v1/sui/mainnet/stream` and multiplex all 3 mandatory-`zstd` little-endian binary channels over a single WebSocket with fully typed decoded structs, automatic reconnect, and live filter updates:

| Channel | Payload Type |
|---|---|
| `certified_checkpoints` | Protobuf `SubscribeCheckpointsResponse` (`@mysten/sui` / `sui-rpc`) |
| `executed_checkpoints` | Protobuf `SubscribeCheckpointsResponse` (`@mysten/sui` / `sui-rpc`) |
| `consensus_blocks` | BCS-decoded Mysticeti `SignedBlock` (`V1`, `V2`, `V3`) |

---

## TypeScript (`@miraicloud/sdk`)

Built on **Effect v4 (`effect@^4.2.0`)** and **`@mysten/sui@^2.36.0`**. Zero external zstd dependency on Bun and Node.js `>=22.15` (with pluggable `ZstdDecompressor.layerCustom` for browsers and Cloudflare Workers).

### Install

```sh
bun add @miraicloud/sdk effect @mysten/sui
# or
npm install @miraicloud/sdk effect @mysten/sui
```

### Usage

Both `@miraicloud/sdk` and `@miraicloud/sdk/sui-stream` export the full typed Sui stream client:

```ts
import { Console, Effect, Redacted, Stream } from "effect";
import { SuiStream } from "@miraicloud/sdk/sui-stream";

const program = Effect.gen(function* () {
  const sui = yield* SuiStream;

  yield* sui
    .stream({
      channels: ["certified_checkpoints", "executed_checkpoints", "consensus_blocks"],
      nonEmpty: true,
    })
    .pipe(
      Stream.runForEach((event) => {
        switch (event._tag) {
          case "CertifiedCheckpoint":
          case "ExecutedCheckpoint":
            return Console.log(event._tag, event.seq, event.checkpoint?.digest);
          case "ConsensusBatch":
            return Console.log(
              "ConsensusBatch",
              event.batchSeq,
              event.blocks.length,
              event.blocks[0]?.block.transactions.length ?? 0,
            );
          case "Subscribed":
            return Console.log("Subscribed:", event.channels);
          case "Pong":
            return Console.log("Pong:", event.ts);
          case "ServerError":
            return Console.warn("ServerError:", event.code, event.message);
        }
      }),
    );
}).pipe(
  Effect.provide(
    SuiStream.layerLive({
      apiKey: Redacted.make(process.env.MIRAICLOUD_API_KEY!),
    }),
  ),
);

await Effect.runPromise(program);
```

For scoped live control sessions (`session.subscribe`, `session.unsubscribe`, `session.ping`) that clean up automatically when the `Scope` closes, use `sui.connect(...)`. For browsers or Cloudflare Workers, compose `SuiStream.layer` with `ZstdDecompressor.layerCustom(fn)`.

---

## Rust (`miraicloud-sui-stream`)

Typed async Rust SDK using `tokio-tungstenite` + `rustls` (zero OpenSSL dependency), reused `zstd_safe::DCtx` decompression, `sui-rpc` protobuf decoding, and full BCS Mysticeti `SignedBlock` (`V1`/`V2`/`V3`) decoding.

### Install

Add to your `Cargo.toml`:

```toml
[dependencies]
miraicloud-sui-stream = { git = "https://github.com/miraicloud/sdk" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

### Usage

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
                let tx_count = cp.checkpoint().map(|c| c.transactions.len()).unwrap_or(0);
                println!("certified checkpoint #{} ({tx_count} txs)", cp.seq);
            }
            StreamEvent::ExecutedCheckpoint(cp) => {
                println!("executed checkpoint #{} ({} -> {} B)", cp.seq, cp.compressed_len, cp.raw_len);
            }
            StreamEvent::ConsensusBatch(batch) => {
                for entry in &batch.blocks {
                    println!(
                        "consensus {:?} epoch={} round={} author={} txs={}",
                        entry.block.version,
                        entry.epoch,
                        entry.round,
                        entry.author,
                        entry.block.transactions.len(),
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

Run the included CLI example:

```sh
MIRAICLOUD_API_KEY="mc1_..." cargo run -p miraicloud-sui-stream --example watch
```

See [rust/miraicloud-sui-stream/README.md](rust/miraicloud-sui-stream/README.md) for all configuration options and environment variables.

## Development

```sh
# TypeScript
bun install
bun run check

# Rust
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
