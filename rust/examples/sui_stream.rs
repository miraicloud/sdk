use std::env;
use std::str::FromStr;

use miraicloud::MiraiCloud;
use miraicloud::sui::stream::{Channel, StreamEvent};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let api_key = env::var("MIRAICLOUD_API_KEY")
        .map_err(|_| "set MIRAICLOUD_API_KEY (e.g. mc1_...) before running this example")?;

    let mut client = MiraiCloud::new(api_key);
    if let Ok(base_url) = env::var("MIRAICLOUD_BASE_URL")
        && !base_url.trim().is_empty()
    {
        client = client.with_base_url(base_url);
    }
    if let Ok(ws_base_url) = env::var("MIRAICLOUD_WS_BASE_URL")
        && !ws_base_url.trim().is_empty()
    {
        client = client.with_ws_base_url(ws_base_url);
    }

    let channels: Vec<Channel> = match env::var("MIRAICLOUD_CHANNELS") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .map(Channel::from_str)
            .collect::<Result<Vec<_>, _>>()?,
        _ => Channel::ALL.to_vec(),
    };

    let non_empty = matches!(
        env::var("MIRAICLOUD_NON_EMPTY").as_deref(),
        Ok("1" | "true" | "TRUE")
    );

    let authors: Vec<u16> = match env::var("MIRAICLOUD_AUTHORS") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .map(|s| s.trim().parse::<u16>())
            .collect::<Result<Vec<_>, _>>()?,
        _ => Vec::new(),
    };

    let has_events = matches!(
        env::var("MIRAICLOUD_HAS_EVENTS").as_deref(),
        Ok("1" | "true" | "TRUE")
    );

    let mut builder = client
        .sui()
        .stream(channels)
        .non_empty(non_empty)
        .authors(authors)
        .has_events(has_events);

    if let Ok(endpoint) = env::var("MIRAICLOUD_STREAM_ENDPOINT")
        && !endpoint.trim().is_empty()
    {
        builder = builder.endpoint(endpoint);
    }

    let (mut stream, handle) = builder.connect().await?;
    println!("connected; press Ctrl-C to stop");

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                println!("shutting down...");
                let _ = handle.close().await;
                break;
            }
            item = stream.next() => {
                let Some(event) = item else {
                    println!("stream ended");
                    break;
                };
                match event? {
                    StreamEvent::Subscribed { channels, compression } => {
                        println!("subscribed: channels={channels:?} compression={compression}");
                    }
                    StreamEvent::CertifiedCheckpoint(cp) => {
                        let tx_count = cp.checkpoint().map(|c| c.transactions.len()).unwrap_or(0);
                        println!(
                            "[certified] seq={} origin={} hub_ms={} txs={} ({} -> {} B)",
                            cp.seq, cp.origin, cp.hub_ms, tx_count, cp.compressed_len, cp.raw_len
                        );
                    }
                    StreamEvent::ExecutedCheckpoint(cp) => {
                        let tx_count = cp.checkpoint().map(|c| c.transactions.len()).unwrap_or(0);
                        println!(
                            "[executed]  seq={} origin={} hub_ms={} txs={} ({} -> {} B)",
                            cp.seq, cp.origin, cp.hub_ms, tx_count, cp.compressed_len, cp.raw_len
                        );
                    }
                    StreamEvent::ConsensusBatch(batch) => {
                        println!(
                            "[consensus] batch_seq={} emit_ms={} blocks={}",
                            batch.batch_seq, batch.emit_ms, batch.blocks.len()
                        );
                        for blk in &batch.blocks {
                            let user_txs = blk
                                .block
                                .transactions
                                .iter()
                                .filter(|tx| tx.is_user_transaction())
                                .count();
                            println!(
                                "  {:?} epoch={} round={} author={} txs={} (user={}) ancestors={} ({} -> {} B)",
                                blk.block.version,
                                blk.epoch,
                                blk.round,
                                blk.author,
                                blk.tx_count,
                                user_txs,
                                blk.block.ancestors.len(),
                                blk.compressed_len,
                                blk.raw_len,
                            );
                        }
                    }
                    StreamEvent::ExecutedTxBatch(batch) => {
                        println!(
                            "[executed_txs] batch_seq={} emit_ms={} entries={}",
                            batch.batch_seq,
                            batch.emit_ms,
                            batch.transactions.len()
                        );
                        for tx in &batch.transactions {
                            if tx.is_watermark_tick {
                                println!(
                                    "  [watermark] checkpoint={} watermark_checkpoint={} ({} -> {} B)",
                                    tx.checkpoint,
                                    tx.watermark_checkpoint,
                                    tx.compressed_len,
                                    tx.raw_len,
                                );
                            } else {
                                let digest = tx
                                    .transaction()
                                    .and_then(|t| t.digest.as_deref())
                                    .unwrap_or("<no-digest>");
                                println!(
                                    "  tx={} checkpoint={} watermark={} events={} ({} -> {} B)",
                                    digest,
                                    tx.checkpoint,
                                    tx.watermark_checkpoint,
                                    tx.events().len(),
                                    tx.compressed_len,
                                    tx.raw_len,
                                );
                            }
                        }
                    }
                    StreamEvent::Pong { ts } => {
                        println!("[pong] ts={ts:?}");
                    }
                    StreamEvent::ServerError { code, message } => {
                        eprintln!("[server error] {code}: {message}");
                    }
                }
            }
        }
    }

    Ok(())
}
