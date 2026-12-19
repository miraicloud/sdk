# mirai.cloud SDK

Official **TypeScript** (`@miraicloud/sdk`, canonical Effect 4.2) and **Rust** (`miraicloud`) platform SDKs for [mirai.cloud](https://mirai.cloud).

Structured around a shared platform core (redacted API key auth, base URL / WebSocket URL resolution, and shared `zstd` decompression) with modular per-chain and per-service namespaces so upcoming chains and products slot cleanly alongside Sui.

| Module | TypeScript | Rust (`miraicloud` feature) | Docs |
|---|---|---|---|
| Platform core | `@miraicloud/sdk`, `@miraicloud/sdk/config`, `@miraicloud/sdk/zstd` | `miraicloud` (core, `--no-default-features`) | [mirai.cloud](https://mirai.cloud) |
| Sui Unified Live Stream | `@miraicloud/sdk/sui/stream` (`@miraicloud/sdk/sui`) | `miraicloud::sui::stream` (`sui-stream`, default; `sui`) | [mirai.cloud/chains/sui/stream](https://mirai.cloud/chains/sui/stream) |

---

## TypeScript (`@miraicloud/sdk`)

Built on **Effect v4 (`effect@^4.2.0`)**. Zero external `zstd` dependency on Bun (`Bun.zstdDecompressSync`) and Node.js `>=22.15` (`node:zlib`), with pluggable `ZstdDecompressor.layerCustom(fn)` for browsers and Cloudflare Workers. `@mysten/sui` is an optional peer dependency needed only when using Sui modules.

### Install

```sh
bun add @miraicloud/sdk effect @mysten/sui
# or
npm install @miraicloud/sdk effect @mysten/sui
```

### Usage (Unified Platform Layer + Sui Stream)

```ts
import { Console, Effect, Redacted, Stream } from "effect";
import { MiraiCloud } from "@miraicloud/sdk";
import { SuiStream } from "@miraicloud/sdk/sui/stream";

const program = Effect.gen(function* () {
  const sui = yield* SuiStream;

  yield* sui
    .stream({
      channels: [
        "consensus_blocks",
        "executed_checkpoints",
        "certified_checkpoints",
        "executed_transactions",
      ],
      nonEmpty: true,
      hasEvents: true,
    })
    .pipe(
      Stream.runForEach((event) => {
        switch (event._tag) {
          case "ConsensusBatch": {
            const first = event.blocks[0];
            return Console.log(
              "consensus",
              event.batchSeq,
              first?.block.version,
              first?.round,
              first?.block.transactions.length,
            );
          }
          case "ExecutedCheckpoint":
            return Console.log("executed", event.seq, event.checkpoint?.digest);
          case "CertifiedCheckpoint":
            return Console.log("certified", event.seq, event.checkpoint?.digest);
          case "ExecutedTxBatch":
            return Console.log(
              "executed_txs",
              event.batchSeq,
              event.transactions.length,
            );
          case "Subscribed":
            return Console.log("subscribed", event.channels);
          case "ServerError":
            return Console.warn("server error", event.code, event.message);
          case "Pong":
            return Effect.void;
        }
      }),
    );
}).pipe(
  Effect.provide(
    MiraiCloud.layer({
      apiKey: Redacted.make(process.env.MIRAICLOUD_API_KEY!),
    }),
  ),
);

await Effect.runPromise(program);
```

For ergonomic real-time Move event streaming (zero latency loss vs `SubscribeEvents`), use `sui.executedEvents()`, which subscribes to `"executed_transactions"` with `hasEvents: true` and flattens each batch into typed `ExecutedEventItem`s:

```ts
const events = sui.executedEvents().pipe(
  Stream.runForEach((item) =>
    Console.log(item.checkpoint, item.eventIndex, item.event.eventType, item.transaction.digest),
  ),
);
```

### Effect services and errors

To inject a WebSocket implementation, provide `Socket.WebSocketConstructor` from `effect/socket` to the Effect program running `connect` or consuming the stream. An explicit `webSocketFactory` takes precedence. With neither configured, the SDK uses the runtime's WebSocket.

Set `authMode: "query"` when using `Socket.layerWebSocketConstructorGlobal` on Bun or Node.js. This layer rejects custom headers.

For authenticated connections the SDK wraps the underlying `SuiStreamConnectionError.cause` in `Redacted` because transport errors can contain credentials. Use the error's `code` and `message` for logging.

### Subpath Exports

- `@miraicloud/sdk` — `MiraiCloud`, `MiraiCloudConfig`, `DEFAULT_BASE_URL`, `DEFAULT_WS_BASE_URL`, `deriveWsBaseUrl`, `ZstdDecompressor`, `ZstdError`, `Sui` namespace, and `SuiStream` convenience re-export.
- `@miraicloud/sdk/config` — `MiraiCloudConfig`, `DEFAULT_BASE_URL`, `DEFAULT_WS_BASE_URL`, `deriveWsBaseUrl` (no chain peer deps).
- `@miraicloud/sdk/zstd` — Shared `ZstdDecompressor` (`layerNative`, `layerCustom`) and `ZstdError` (no chain peer deps).
- `@miraicloud/sdk/sui` — Sui namespace (`Stream`, `SuiStream`, `SuiStreamConfig`, types, and tagged errors).
- `@miraicloud/sdk/sui/stream` — `SuiStream` (`layer`, `layerFromPlatform`, `layerLive`), `SuiStreamConfig` (`layer`, `fromPlatform`), typed channel streams (`consensusBlocks`, `executedCheckpoints`, `certifiedCheckpoints`, `executedTransactions`, `executedEvents`), scoped live control (`connect`), wire/BCS decoders, and tagged errors.

---

## Rust (`miraicloud`)

Unified async Rust platform crate with redacted `ApiKey`, modular Cargo features (`default = ["sui-stream"]`, `sui = ["sui-stream"]`), `rustls` TLS (zero OpenSSL dependency), reused `zstd_safe::DCtx` decompression, `sui-rpc` protobuf checkpoint & executed-transaction decoding, and full BCS Mysticeti `SignedBlock` (`V1`/`V2`/`V3`) decoding.

### Install

Add to your `Cargo.toml`:

```toml
[dependencies]
miraicloud = { git = "https://github.com/miraicloud/sdk" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

To compile only the shared platform core without chain modules:

```toml
miraicloud = { git = "https://github.com/miraicloud/sdk", default-features = false }
```

### Usage (Unified `MiraiCloud` Client + Sui Stream)

```rust
use miraicloud::MiraiCloud;
use miraicloud::sui::stream::{Channel, StreamEvent};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = MiraiCloud::new(std::env::var("MIRAICLOUD_API_KEY")?);

    let (mut stream, handle) = client
        .sui()
        .stream([
            Channel::ConsensusBlocks,
            Channel::ExecutedCheckpoints,
            Channel::CertifiedCheckpoints,
            Channel::ExecutedTransactions,
        ])
        .non_empty(true)
        .has_events(true)
        .connect()
        .await?;

    while let Some(event) = stream.next().await {
        match event? {
            StreamEvent::ConsensusBatch(batch) => {
                for blk in &batch.blocks {
                    println!(
                        "consensus {:?} epoch={} round={} author={} txs={}",
                        blk.block.version,
                        blk.epoch,
                        blk.round,
                        blk.author,
                        blk.block.transactions.len(),
                    );
                }
            }
            StreamEvent::ExecutedCheckpoint(cp) => {
                let txs = cp.checkpoint().map(|c| c.transactions.len()).unwrap_or(0);
                println!("executed checkpoint #{} ({txs} txs)", cp.seq);
            }
            StreamEvent::CertifiedCheckpoint(cp) => {
                let txs = cp.checkpoint().map(|c| c.transactions.len()).unwrap_or(0);
                println!("certified checkpoint #{} ({txs} txs)", cp.seq);
            }
            StreamEvent::ExecutedTxBatch(batch) => {
                for item in batch.events() {
                    println!(
                        "event cp={} idx={} type={:?}",
                        item.checkpoint, item.event_index, item.event.event_type
                    );
                }
            }
            StreamEvent::Subscribed { channels, .. } => println!("subscribed: {channels:?}"),
            StreamEvent::ServerError { code, message } => {
                eprintln!("server error [{code}]: {message}");
            }
            StreamEvent::Pong { .. } => {}
        }
    }

    let _ = handle.close().await;
    Ok(())
}
```

Run the included Sui stream CLI example:

```sh
MIRAICLOUD_API_KEY="mc1_..." cargo run -p miraicloud --example sui_stream
```

Supported example env vars: `MIRAICLOUD_API_KEY` (required), `MIRAICLOUD_BASE_URL`, `MIRAICLOUD_WS_BASE_URL`, `MIRAICLOUD_STREAM_ENDPOINT`, `MIRAICLOUD_CHANNELS` (CSV), `MIRAICLOUD_NON_EMPTY` (`1`/`true`), `MIRAICLOUD_AUTHORS` (CSV), `MIRAICLOUD_HAS_EVENTS` (`1`/`true`).

---

## Unified Sui Live Stream Channels

Stream controls and data use binary WebSocket frames. See the [control layout](https://docs.mirai.cloud/sui/wire-protocol/#control). Raw TypeScript clients can use `encodeControlFrame`, `decodeControlFrame` and `parseBinaryFrame` to inspect data headers before decompression. Both SDKs decode Move event contents and object BCS as bytes. Rendered JSON and Display are omitted.

Both SDKs connect to `{wsBaseUrl}/v1/sui/mainnet/stream` (default `wss://api.mirai.cloud/v1/sui/mainnet/stream`) and multiplex all 4 mandatory-`zstd` little-endian binary channels over a single WebSocket with automatic reconnect and live filter updates:

| Channel | Payload Type |
|---|---|
| `certified_checkpoints` | Protobuf `SubscribeCheckpointsResponse` (`@mysten/sui` / `sui-rpc`) |
| `executed_checkpoints` | Protobuf `SubscribeCheckpointsResponse` (`@mysten/sui` / `sui-rpc`) |
| `consensus_blocks` | BCS-decoded Mysticeti `SignedBlock` (`V1`, `V2`, `V3`) |
| `executed_transactions` | Protobuf `SubscribeTransactionsResponse` (`@mysten/sui` / `sui-rpc`) |

---

## Development

```sh
# TypeScript
bun install
bun run check

# Rust (default features & core-only)
cargo test --workspace
cargo test --workspace --no-default-features
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --no-default-features --all-targets -- -D warnings
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
