use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use miraicloud::MiraiCloud;
use miraicloud::sui::stream::wire::{
    FLAG_HAS_EVENTS, FLAG_HAS_TXS, FLAG_WATERMARK_TICK, FLAG_ZSTD, WIRE_VERSION,
};
use miraicloud::sui::stream::{
    BlockVersion, Channel, ReconnectConfig, StreamConfig, StreamError, StreamEvent,
    SuiStreamClient, compute_block_digest,
};
use prost::Message as _;
use serde_json::{Value, json};
use sui_rpc::proto::sui::rpc::v2::{
    Checkpoint, Event, ExecutedTransaction, SubscribeCheckpointsResponse,
    SubscribeTransactionsResponse, TransactionEvents, Watermark,
};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

fn zstd_compress(raw: &[u8]) -> Vec<u8> {
    let mut dst = vec![0u8; zstd_safe::compress_bound(raw.len())];
    let n = zstd_safe::compress(&mut dst, raw, 1).expect("zstd compress");
    dst.truncate(n);
    dst
}

fn make_checkpoint_frame(channel: Channel, seq: u64, hub_ms: u64, origin: u8) -> Vec<u8> {
    let mut cp = Checkpoint::default();
    cp.sequence_number = Some(seq);
    cp.digest = Some(format!("{}-{seq}", channel.as_str()));
    let mut resp = SubscribeCheckpointsResponse::default();
    resp.cursor = Some(seq);
    resp.checkpoint = Some(cp);

    let payload = zstd_compress(&resp.encode_to_vec());
    let ch = channel.as_str().as_bytes();
    let mut out = Vec::with_capacity(2 + ch.len() + 22 + payload.len());
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.push(FLAG_ZSTD);
    out.push(origin);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&hub_ms.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

fn make_v3_consensus_batch_frame(
    batch_seq: u32,
    epoch: u64,
    round: u32,
    author: u16,
    cutoff_round: u32,
) -> Vec<u8> {
    let tx_bytes = [1, 2, 3, 4, 5, 6, 7, 8, 12, 0xca, 0xfe];
    let mut bcs = Vec::new();
    bcs.push(2); // Block::V3
    bcs.extend_from_slice(&epoch.to_le_bytes());
    bcs.extend_from_slice(&round.to_le_bytes());
    bcs.extend_from_slice(&u32::from(author).to_le_bytes());
    bcs.extend_from_slice(&1_750_000_000_999u64.to_le_bytes());
    bcs.push(0); // ancestors
    bcs.push(1); // 1 tx
    bcs.push(tx_bytes.len() as u8);
    bcs.extend_from_slice(&tx_bytes);
    bcs.push(0); // transaction_votes
    bcs.extend_from_slice(&cutoff_round.to_le_bytes());
    bcs.push(0); // commit_votes
    bcs.push(0); // misbehavior_reports
    bcs.push(4); // signature len
    bcs.extend_from_slice(&[9, 8, 7, 6]);

    let digest = compute_block_digest(&bcs);
    let payload = zstd_compress(&bcs);

    let ch = Channel::ConsensusBlocks.as_str().as_bytes();
    let mut out = Vec::new();
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.extend_from_slice(&1u16.to_le_bytes()); // count = 1
    out.extend_from_slice(&batch_seq.to_le_bytes());
    out.extend_from_slice(&1_750_000_001_000u64.to_le_bytes());

    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&round.to_le_bytes());
    out.extend_from_slice(&author.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // tx_count
    out.extend_from_slice(&1_750_000_000_999u64.to_le_bytes());
    out.push(FLAG_ZSTD | FLAG_HAS_TXS);
    out.push(5); // origin
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&digest);
    out.extend_from_slice(&payload);
    out
}

fn make_executed_tx_batch_frame(batch_seq: u32, checkpoint: u64) -> Vec<u8> {
    let mut ev = Event::default();
    ev.package_id = Some("0x2".into());
    ev.module = Some("amm".into());
    ev.event_type = Some("0x2::amm::Swap".into());
    ev.event_index = Some(0);

    let mut tx_events = TransactionEvents::default();
    tx_events.events = vec![ev];

    let mut tx = ExecutedTransaction::default();
    tx.digest = Some(format!("ExecTx-{checkpoint}"));
    tx.checkpoint = Some(checkpoint);
    tx.events = Some(tx_events);

    let mut wm = Watermark::default();
    wm.checkpoint = Some(checkpoint.saturating_sub(1));

    let mut resp1 = SubscribeTransactionsResponse::default();
    resp1.transaction = Some(tx);
    resp1.watermark = Some(wm);
    let payload1 = zstd_compress(&resp1.encode_to_vec());

    let mut wm_tick = Watermark::default();
    wm_tick.checkpoint = Some(checkpoint);
    let mut resp2 = SubscribeTransactionsResponse::default();
    resp2.watermark = Some(wm_tick);
    let payload2 = zstd_compress(&resp2.encode_to_vec());

    let ch = Channel::ExecutedTransactions.as_str().as_bytes();
    let mut out = Vec::new();
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.extend_from_slice(&2u16.to_le_bytes()); // count = 2 (tx + watermark tick)
    out.extend_from_slice(&batch_seq.to_le_bytes());
    out.extend_from_slice(&1_750_000_002_000u64.to_le_bytes());

    // Entry 1: tx with event
    out.extend_from_slice(&checkpoint.to_le_bytes());
    out.extend_from_slice(&checkpoint.saturating_sub(1).to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.push(FLAG_ZSTD | FLAG_HAS_EVENTS);
    out.push(6); // origin
    out.extend_from_slice(&(payload1.len() as u32).to_le_bytes());
    out.extend_from_slice(&[0x42u8; 32]);
    out.extend_from_slice(&payload1);

    // Entry 2: watermark tick
    out.extend_from_slice(&checkpoint.to_le_bytes());
    out.extend_from_slice(&checkpoint.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.push(FLAG_ZSTD | FLAG_WATERMARK_TICK);
    out.push(6); // origin
    out.extend_from_slice(&(payload2.len() as u32).to_le_bytes());
    out.extend_from_slice(&[0u8; 32]);
    out.extend_from_slice(&payload2);
    out
}

#[tokio::test]
async fn e2e_all_four_channels_live_control_and_automatic_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let expected_key = "mc1_e2e_secret_key";
    let connect_count = Arc::new(AtomicUsize::new(0));
    let seen_uris: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_subscribes: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));

    let server_count = Arc::clone(&connect_count);
    let server_uris = Arc::clone(&seen_uris);
    let server_subscribes = Arc::clone(&seen_subscribes);

    let server = tokio::spawn(async move {
        for expected_conn in 1..=2usize {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut captured_uri = String::new();
            let mut auth_ok = false;

            let ws = accept_hdr_async(tcp, |req: &Request, resp: Response| {
                captured_uri = req.uri().to_string();
                auth_ok = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some(&format!("Bearer {expected_key}"));
                if !auth_ok {
                    let mut err_resp = ErrorResponse::new(Some("unauthorized".into()));
                    *err_resp.status_mut() = http::StatusCode::UNAUTHORIZED;
                    return Err(err_resp);
                }
                Ok(resp)
            })
            .await
            .unwrap();

            assert!(auth_ok);
            server_count.fetch_add(1, Ordering::SeqCst);
            server_uris.lock().await.push(captured_uri.clone());

            let (mut tx, mut rx) = ws.split();

            // Parse initial channels from query string and send subscribed ack
            let parsed = url::Url::parse(&format!("ws://localhost{captured_uri}")).unwrap();
            let initial_channels: Vec<String> = parsed
                .query_pairs()
                .find(|(k, _)| k == "channels")
                .map(|(_, v)| {
                    v.split(',')
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();

            tx.send(Message::Text(
                json!({
                    "op": "subscribed",
                    "channels": initial_channels,
                    "compression": "zstd"
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();

            if expected_conn == 1 {
                // Stream all 4 channels on connection #1!
                tx.send(Message::Binary(
                    make_checkpoint_frame(Channel::CertifiedCheckpoints, 1001, 10_000, 1).into(),
                ))
                .await
                .unwrap();
                tx.send(Message::Binary(
                    make_checkpoint_frame(Channel::ExecutedCheckpoints, 1002, 10_050, 2).into(),
                ))
                .await
                .unwrap();
                tx.send(Message::Binary(
                    make_v3_consensus_batch_frame(7, 99, 500, 12, 480).into(),
                ))
                .await
                .unwrap();
                tx.send(Message::Binary(
                    make_executed_tx_batch_frame(11, 200_001).into(),
                ))
                .await
                .unwrap();

                // Process live client control frames: ping -> subscribe -> unsubscribe -> drop socket!
                while let Some(Ok(msg)) = rx.next().await {
                    if let Message::Text(text) = msg {
                        let v: Value = serde_json::from_str(&text).unwrap();
                        match v.get("op").and_then(Value::as_str) {
                            Some("ping") => {
                                let id = v.get("id").cloned();
                                let pong = match id {
                                    Some(id) => json!({ "op": "pong", "id": id }),
                                    None => json!({ "op": "pong" }),
                                };
                                tx.send(Message::Text(pong.to_string().into()))
                                    .await
                                    .unwrap();
                            }
                            Some("subscribe") => {
                                server_subscribes.lock().await.push(v.clone());
                                let channels = v["channels"].clone();
                                tx.send(Message::Text(
                                    json!({
                                        "op": "subscribed",
                                        "channels": channels,
                                        "compression": "zstd"
                                    })
                                    .to_string()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                            }
                            Some("unsubscribe") => {
                                tx.send(Message::Text(
                                    json!({
                                        "op": "subscribed",
                                        "channels": ["consensus_blocks", "executed_transactions"],
                                        "compression": "zstd"
                                    })
                                    .to_string()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                                // Simulate abrupt network drop after unsubscribe ack to test reconnect!
                                drop(tx);
                                break;
                            }
                            _ => {}
                        }
                    }
                }
            } else {
                // Connection #2 (automatic reconnect!): emit one more executed_tx batch and wait for client close.
                tx.send(Message::Binary(
                    make_executed_tx_batch_frame(12, 200_002).into(),
                ))
                .await
                .unwrap();
                while let Some(Ok(msg)) = rx.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let config = StreamConfig::new(expected_key)
        .endpoint(format!("ws://{addr}/v1/sui/mainnet/stream"))
        .channels(Channel::ALL)
        .non_empty(true)
        .authors([12, 42])
        .has_events(false)
        .ping_interval(None)
        .reconnect(
            ReconnectConfig::default()
                .initial_delay(Duration::from_millis(25))
                .max_delay(Duration::from_millis(100)),
        );

    let (mut stream, handle) = SuiStreamClient::connect(config).await.unwrap();

    // Verify SuiStream implements futures_core::Stream + Unpin.
    fn assert_stream<S: futures_core::Stream<Item = Result<StreamEvent, StreamError>> + Unpin>(
        _: &S,
    ) {
    }
    assert_stream(&stream);

    // 1. Initial subscribed ack (consumed via futures_util::StreamExt::next)
    let ev = StreamExt::next(&mut stream).await.unwrap().unwrap();
    assert_eq!(
        ev,
        StreamEvent::Subscribed {
            channels: Channel::ALL.to_vec(),
            compression: "zstd".into(),
        }
    );

    // 2. Certified checkpoint
    match stream.next().await.unwrap().unwrap() {
        StreamEvent::CertifiedCheckpoint(cp) => {
            assert_eq!(cp.seq, 1001);
            assert_eq!(cp.origin, 1);
            assert_eq!(cp.checkpoint().and_then(|c| c.sequence_number), Some(1001));
        }
        other => panic!("expected CertifiedCheckpoint, got {other:?}"),
    }

    // 3. Executed checkpoint
    match stream.next().await.unwrap().unwrap() {
        StreamEvent::ExecutedCheckpoint(cp) => {
            assert_eq!(cp.seq, 1002);
            assert_eq!(cp.origin, 2);
            assert_eq!(cp.checkpoint().and_then(|c| c.sequence_number), Some(1002));
        }
        other => panic!("expected ExecutedCheckpoint, got {other:?}"),
    }

    // 4. Consensus V3 batch
    match stream.next().await.unwrap().unwrap() {
        StreamEvent::ConsensusBatch(batch) => {
            assert_eq!(batch.batch_seq, 7);
            assert_eq!(batch.blocks.len(), 1);
            assert_eq!(batch.blocks[0].block.version, BlockVersion::V3);
            assert_eq!(batch.blocks[0].block.transaction_votes_cutoff_round, Some(480));
            assert!(batch.blocks[0].block.transactions[0].is_user_transaction());
        }
        other => panic!("expected ConsensusBatch, got {other:?}"),
    }

    // 5. Executed transactions batch (with event + watermark tick)
    match stream.next().await.unwrap().unwrap() {
        StreamEvent::ExecutedTxBatch(batch) => {
            assert_eq!(batch.batch_seq, 11);
            assert_eq!(batch.transactions.len(), 2);
            assert!(batch.transactions[0].has_events);
            assert!(!batch.transactions[0].is_watermark_tick);
            assert_eq!(batch.transactions[0].events().len(), 1);
            assert!(batch.transactions[1].is_watermark_tick);
            assert!(batch.transactions[1].transaction().is_none());
            let items: Vec<_> = batch.events().collect();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].checkpoint, 200_001);
            assert_eq!(items[0].event.module.as_deref(), Some("amm"));
        }
        other => panic!("expected ExecutedTxBatch, got {other:?}"),
    }

    // 6. Live ping/pong
    handle.ping_with_ts(123_456_789).await.unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        StreamEvent::Pong {
            ts: Some(123_456_789)
        }
    );

    // 7. Live subscribe_with_filters (change to executed + consensus + executed_tx, non_empty=false, authors=[7], has_events=true)
    handle
        .subscribe_with_filters(
            [
                Channel::ExecutedCheckpoints,
                Channel::ConsensusBlocks,
                Channel::ExecutedTransactions,
            ],
            Some(false),
            Some(vec![7]),
            Some(true),
        )
        .await
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        StreamEvent::Subscribed {
            channels: vec![
                Channel::ExecutedCheckpoints,
                Channel::ConsensusBlocks,
                Channel::ExecutedTransactions,
            ],
            compression: "zstd".into(),
        }
    );

    // 8. Live unsubscribe executed_checkpoints -> server drops socket -> client automatically reconnects!
    handle
        .unsubscribe([Channel::ExecutedCheckpoints])
        .await
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        StreamEvent::Subscribed {
            channels: vec![Channel::ConsensusBlocks, Channel::ExecutedTransactions],
            compression: "zstd".into(),
        }
    );

    // 9. After automatic reconnect, client receives fresh Subscribed ack + batch_seq=12!
    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        StreamEvent::Subscribed {
            channels: vec![Channel::ConsensusBlocks, Channel::ExecutedTransactions],
            compression: "zstd".into(),
        }
    );
    match stream.next().await.unwrap().unwrap() {
        StreamEvent::ExecutedTxBatch(batch) => {
            assert_eq!(batch.batch_seq, 12);
            assert_eq!(batch.transactions[0].checkpoint, 200_002);
        }
        other => panic!("expected post-reconnect ExecutedTxBatch, got {other:?}"),
    }

    // 10. Graceful close stops stream cleanly without further reconnects
    handle.close().await.unwrap();
    assert!(stream.next().await.is_none());

    server.await.unwrap();
    assert_eq!(connect_count.load(Ordering::SeqCst), 2);

    // Verify live subscribe control JSON included has_events=true.
    let subs = seen_subscribes.lock().await;
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0]["has_events"], Value::Bool(true));

    // Verify reconnect URL reflected the LATEST live subscription state (consensus_blocks,executed_transactions, authors=7, has_events=1, non_empty=false)!
    let uris = seen_uris.lock().await;
    assert_eq!(uris.len(), 2);
    assert!(uris[0].contains("channels=certified_checkpoints%2Cexecuted_checkpoints%2Cconsensus_blocks%2Cexecuted_transactions"));
    assert!(uris[0].contains("non_empty=1"));
    assert!(uris[0].contains("authors=12%2C42"));
    assert!(!uris[0].contains("has_events=1"));
    assert_eq!(
        uris[1],
        "/v1/sui/mainnet/stream?channels=consensus_blocks%2Cexecuted_transactions&authors=7&has_events=1"
    );
}

#[tokio::test]
async fn e2e_http_401_maps_to_auth_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let _ = accept_hdr_async(tcp, |_req: &Request, _resp: Response| {
            let mut err_resp = ErrorResponse::new(Some("invalid API key".into()));
            *err_resp.status_mut() = http::StatusCode::UNAUTHORIZED;
            Err(err_resp)
        })
        .await;
    });

    let config = StreamConfig::new("mc1_bad_key")
        .endpoint(format!("ws://{addr}/v1/sui/mainnet/stream"))
        .channels([Channel::CertifiedCheckpoints]);

    let res = SuiStreamClient::connect(config).await;
    assert!(matches!(res, Err(StreamError::Auth(msg)) if msg.contains("401")));
    server.await.unwrap();
}

#[tokio::test]
async fn e2e_close_4429_and_http_429_terminate_without_reconnecting() {
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    // 1. WS close code 4429 must yield terminal StreamError::Auth and NOT trigger reconnect.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        accepts_server.fetch_add(1, Ordering::SeqCst);
        let mut ws = accept_hdr_async(tcp, |_req: &Request, resp: Response| Ok(resp))
            .await
            .unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(4429u16),
            reason: "quota exceeded".into(),
        })))
        .await
        .unwrap();
    });

    let config = StreamConfig::new("mc1_quota_key")
        .endpoint(format!("ws://{addr}/v1/sui/mainnet/stream"))
        .channels([Channel::CertifiedCheckpoints])
        .ping_interval(None)
        .reconnect(
            ReconnectConfig::default()
                .initial_delay(Duration::from_millis(20))
                .max_delay(Duration::from_millis(50)),
        );

    let (mut stream, _handle) = SuiStreamClient::connect(config).await.unwrap();
    let err = stream.next().await.unwrap().unwrap_err();
    assert!(matches!(err, StreamError::Auth(ref msg) if msg.contains("4429")));
    // Stream must terminate immediately with no reconnect attempt.
    assert!(stream.next().await.is_none());
    server.await.unwrap();
    assert_eq!(accepts.load(Ordering::SeqCst), 1);

    // 2. HTTP 429 on upgrade maps to terminal StreamError::Auth.
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let server2 = tokio::spawn(async move {
        let (tcp, _) = listener2.accept().await.unwrap();
        let _ = accept_hdr_async(tcp, |_req: &Request, _resp: Response| {
            let mut err_resp = ErrorResponse::new(Some("too many concurrent streams".into()));
            *err_resp.status_mut() = http::StatusCode::TOO_MANY_REQUESTS;
            Err(err_resp)
        })
        .await;
    });

    let config2 = StreamConfig::new("mc1_quota_key")
        .endpoint(format!("ws://{addr2}/v1/sui/mainnet/stream"))
        .channels([Channel::CertifiedCheckpoints]);

    let res2 = SuiStreamClient::connect(config2).await;
    assert!(matches!(res2, Err(StreamError::Auth(msg)) if msg.contains("429")));
    server2.await.unwrap();
}

#[tokio::test]
async fn e2e_miraicloud_platform_client_sui_stream_builder() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let seen_uri = Arc::new(Mutex::new(String::new()));
    let seen_auth = Arc::new(Mutex::new(String::new()));
    let uri_clone = seen_uri.clone();
    let auth_clone = seen_auth.clone();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(tcp, |req: &Request, resp: Response| {
            *uri_clone.try_lock().unwrap() = req.uri().to_string();
            if let Some(auth) = req.headers().get("authorization") {
                *auth_clone.try_lock().unwrap() = auth.to_str().unwrap_or_default().to_owned();
            }
            Ok(resp)
        })
        .await
        .unwrap();

        ws.send(Message::Text(
            json!({
                "op": "subscribed",
                "channels": ["consensus_blocks", "certified_checkpoints"],
                "compression": "zstd"
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Binary(
            make_checkpoint_frame(Channel::CertifiedCheckpoints, 42, 1_760_000_000_000, 1).into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
    });

    let client = MiraiCloud::new("mc1_platform_e2e").with_base_url(format!("http://{addr}/"));
    let (mut stream, handle) = client
        .sui()
        .stream([Channel::ConsensusBlocks, Channel::CertifiedCheckpoints])
        .non_empty(true)
        .reconnect(ReconnectConfig::disabled())
        .ping_interval(None)
        .connect()
        .await
        .unwrap();

    let ev1 = stream.next().await.unwrap().unwrap();
    assert!(matches!(ev1, StreamEvent::Subscribed { .. }));
    let ev2 = stream.next().await.unwrap().unwrap();
    assert!(matches!(ev2, StreamEvent::CertifiedCheckpoint(cp) if cp.seq == 42));

    handle.close().await.unwrap();
    server.await.unwrap();

    assert_eq!(
        *seen_uri.lock().await,
        "/v1/sui/mainnet/stream?channels=consensus_blocks%2Ccertified_checkpoints&non_empty=1"
    );
    assert_eq!(*seen_auth.lock().await, "Bearer mc1_platform_e2e");
}
