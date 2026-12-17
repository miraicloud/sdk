use std::time::Duration;

use miraicloud::sui::stream::wire::{
    FLAG_HAS_EVENTS, FLAG_HAS_TXS, FLAG_WATERMARK_TICK, FLAG_ZSTD, WIRE_VERSION,
    decode_checkpoint_frame, decode_consensus_batch_frame, decode_executed_tx_batch_frame,
    decode_frame_prefix,
};
use miraicloud::sui::stream::{
    BlockVersion, Channel, FrameDecoder, ReconnectConfig, StreamConfig, StreamError, StreamEvent,
    compute_block_digest,
};
use prost::Message as _;
use sui_rpc::proto::sui::rpc::v2::{
    Checkpoint, CheckpointSummary, Event, ExecutedTransaction, SubscribeCheckpointsResponse,
    SubscribeTransactionsResponse, TransactionEvents, Watermark,
};

fn zstd_compress(raw: &[u8]) -> Vec<u8> {
    let bound = zstd_safe::compress_bound(raw.len());
    let mut dst = vec![0u8; bound];
    let n = zstd_safe::compress(&mut dst, raw, 1).expect("zstd compress");
    dst.truncate(n);
    dst
}

fn zstd_compress_unknown_content_size(raw: &[u8]) -> Vec<u8> {
    // Stream compression with an initial flush before ZSTD_e_end produces a valid zstd frame
    // whose header carries CONTENTSIZE_UNKNOWN.
    let mut cctx = zstd_safe::CCtx::create();
    cctx.set_parameter(zstd_safe::CParameter::ContentSizeFlag(false))
        .expect("disable content size flag");
    let mut out = Vec::new();
    let mut chunk = vec![0u8; 4096];
    let mut in_buf = zstd_safe::InBuffer::around(raw);
    loop {
        let mut out_buf = zstd_safe::OutBuffer::around(&mut chunk);
        let remaining = cctx
            .compress_stream2(
                &mut out_buf,
                &mut in_buf,
                zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_end,
            )
            .expect("zstd streaming compress");
        out.extend_from_slice(out_buf.as_slice());
        if remaining == 0 && in_buf.pos() == raw.len() {
            break;
        }
    }
    assert_eq!(
        zstd_safe::get_frame_content_size(&out).unwrap(),
        None,
        "expected streaming frame with CONTENTSIZE_UNKNOWN"
    );
    out
}

fn encode_checkpoint_wire_frame(
    channel: Channel,
    flags: u8,
    origin: u8,
    seq: u64,
    hub_ms: u64,
    zstd_payload: &[u8],
) -> Vec<u8> {
    let ch = channel.as_str().as_bytes();
    let mut out = Vec::with_capacity(2 + ch.len() + 22 + zstd_payload.len());
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.push(flags);
    out.push(origin);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&hub_ms.to_le_bytes());
    out.extend_from_slice(&(zstd_payload.len() as u32).to_le_bytes());
    out.extend_from_slice(zstd_payload);
    out
}

fn encode_minimal_v2_signed_block(
    epoch: u64,
    round: u32,
    author: u32,
    timestamp_ms: u64,
    txs: &[&[u8]],
) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(1); // Block::V2
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&round.to_le_bytes());
    out.extend_from_slice(&author.to_le_bytes());
    out.extend_from_slice(&timestamp_ms.to_le_bytes());
    out.push(0); // 0 ancestors
    out.push(txs.len() as u8);
    for tx in txs {
        out.push(tx.len() as u8);
        out.extend_from_slice(tx);
    }
    out.push(0); // transaction_votes
    out.push(0); // commit_votes
    out.push(0); // misbehavior_reports
    out.push(4); // signature len
    out.extend_from_slice(&[0xaa, 0xbb, 0xcc, 0xdd]);
    out
}

struct TestBlockEntry {
    epoch: u64,
    round: u32,
    author: u16,
    tx_count: u16,
    ts_ms: u64,
    flags: u8,
    origin: u8,
    digest: [u8; 32],
    payload: Vec<u8>,
}

fn encode_consensus_batch_wire_frame(
    batch_seq: u32,
    emit_ms: u64,
    entries: &[TestBlockEntry],
) -> Vec<u8> {
    let ch = Channel::ConsensusBlocks.as_str().as_bytes();
    let mut out = Vec::new();
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&batch_seq.to_le_bytes());
    out.extend_from_slice(&emit_ms.to_le_bytes());

    for e in entries {
        out.extend_from_slice(&e.epoch.to_le_bytes());
        out.extend_from_slice(&e.round.to_le_bytes());
        out.extend_from_slice(&e.author.to_le_bytes());
        out.extend_from_slice(&e.tx_count.to_le_bytes());
        out.extend_from_slice(&e.ts_ms.to_le_bytes());
        out.push(e.flags);
        out.push(e.origin);
        out.extend_from_slice(&0u16.to_le_bytes()); // reserved
        out.extend_from_slice(&(e.payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&e.digest);
        out.extend_from_slice(&e.payload);
    }
    out
}

struct TestExecutedTxEntry {
    checkpoint: u64,
    watermark_checkpoint: u64,
    event_count: u16,
    flags: u8,
    origin: u8,
    digest: [u8; 32],
    payload: Vec<u8>,
}

fn encode_executed_tx_batch_wire_frame(
    batch_seq: u32,
    emit_ms: u64,
    entries: &[TestExecutedTxEntry],
    count_override: Option<u16>,
) -> Vec<u8> {
    let ch = Channel::ExecutedTransactions.as_str().as_bytes();
    let mut out = Vec::new();
    out.push(WIRE_VERSION);
    out.push(ch.len() as u8);
    out.extend_from_slice(ch);
    out.extend_from_slice(&count_override.unwrap_or(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&batch_seq.to_le_bytes());
    out.extend_from_slice(&emit_ms.to_le_bytes());

    for e in entries {
        out.extend_from_slice(&e.checkpoint.to_le_bytes());
        out.extend_from_slice(&e.watermark_checkpoint.to_le_bytes());
        out.extend_from_slice(&e.event_count.to_le_bytes());
        out.push(e.flags);
        out.push(e.origin);
        out.extend_from_slice(&(e.payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&e.digest);
        out.extend_from_slice(&e.payload);
    }
    out
}

#[test]
fn decode_certified_and_executed_checkpoint_frames_with_real_zstd_and_protobuf() {
    let mut decoder = FrameDecoder::default();

    // 1. Certified checkpoint with known-size zstd frame
    let mut cert_summary = CheckpointSummary::default();
    cert_summary.epoch = Some(777);
    cert_summary.sequence_number = Some(500_001);
    let mut cert_cp = Checkpoint::default();
    cert_cp.sequence_number = Some(500_001);
    cert_cp.digest = Some("cert-digest-500001".into());
    cert_cp.summary = Some(cert_summary);
    let mut cert_resp = SubscribeCheckpointsResponse::default();
    cert_resp.cursor = Some(500_001);
    cert_resp.checkpoint = Some(cert_cp);

    let cert_raw = cert_resp.encode_to_vec();
    let cert_zstd = zstd_compress(&cert_raw);
    let cert_frame = encode_checkpoint_wire_frame(
        Channel::CertifiedCheckpoints,
        FLAG_ZSTD,
        4,
        500_001,
        1_750_000_000_100,
        &cert_zstd,
    );

    // Exact prefix offset matches wire.ts (`2 + 21 = 23`).
    let prefix = decode_frame_prefix(&cert_frame).unwrap();
    assert_eq!(prefix.version, 1);
    assert_eq!(prefix.channel, Channel::CertifiedCheckpoints);
    assert_eq!(prefix.body_offset, 23);
    assert_eq!(decode_checkpoint_frame(&cert_frame).unwrap().seq, 500_001);

    let event = decoder.decode_binary_frame(&cert_frame).unwrap();
    match event {
        StreamEvent::CertifiedCheckpoint(ev) => {
            assert_eq!(ev.seq, 500_001);
            assert_eq!(ev.hub_ms, 1_750_000_000_100);
            assert_eq!(ev.origin, 4);
            assert_eq!(ev.compressed_len, cert_zstd.len());
            assert_eq!(ev.raw_len, cert_raw.len());
            assert_eq!(ev.response.cursor, Some(500_001));
            assert_eq!(
                ev.checkpoint().and_then(|c| c.digest.as_deref()),
                Some("cert-digest-500001")
            );
            assert_eq!(
                ev.checkpoint()
                    .and_then(|c| c.summary.as_ref())
                    .and_then(|s| s.epoch),
                Some(777)
            );
        }
        other => panic!("expected CertifiedCheckpoint, got {other:?}"),
    }

    // 2. Executed checkpoint with unknown-content-size streaming zstd frame (reusing same DCtx!)
    let mut exec_cp = Checkpoint::default();
    exec_cp.sequence_number = Some(500_003);
    exec_cp.digest = Some("exec-digest-500003".into());
    let mut exec_resp = SubscribeCheckpointsResponse::default();
    exec_resp.cursor = Some(500_003);
    exec_resp.checkpoint = Some(exec_cp);

    let exec_raw = exec_resp.encode_to_vec();
    let exec_zstd = zstd_compress_unknown_content_size(&exec_raw);
    let exec_frame = encode_checkpoint_wire_frame(
        Channel::ExecutedCheckpoints,
        FLAG_ZSTD,
        7,
        500_003,
        1_750_000_000_250,
        &exec_zstd,
    );

    // Exact prefix offset matches wire.ts (`2 + 20 = 22`).
    let exec_prefix = decode_frame_prefix(&exec_frame).unwrap();
    assert_eq!(exec_prefix.channel, Channel::ExecutedCheckpoints);
    assert_eq!(exec_prefix.body_offset, 22);

    let event2 = decoder.decode_binary_frame(&exec_frame).unwrap();
    match event2 {
        StreamEvent::ExecutedCheckpoint(ev) => {
            assert_eq!(ev.seq, 500_003);
            assert_eq!(ev.origin, 7);
            assert_eq!(ev.compressed_len, exec_zstd.len());
            assert_eq!(ev.raw_len, exec_raw.len());
            assert_eq!(
                ev.checkpoint().and_then(|c| c.sequence_number),
                Some(500_003)
            );
        }
        other => panic!("expected ExecutedCheckpoint, got {other:?}"),
    }
}

#[test]
fn decode_consensus_batch_wire_frame_matches_wire_ts_layout() {
    let mut decoder = FrameDecoder::default();

    let b1_raw = encode_minimal_v2_signed_block(88, 1200, 12, 1_750_000_000_300, &[]);
    let b1_digest = compute_block_digest(&b1_raw);
    let b1_zstd = zstd_compress(&b1_raw);

    let tx_payload = [0, 0, 0, 0, 0, 0, 0, 1, 12, 0xde, 0xad, 0xbe, 0xef];
    let b2_raw =
        encode_minimal_v2_signed_block(88, 1201, 2047, 1_750_000_000_350, &[&tx_payload[..]]);
    let b2_digest = compute_block_digest(&b2_raw);
    let b2_zstd = zstd_compress(&b2_raw);

    let frame = encode_consensus_batch_wire_frame(
        42,
        1_750_000_000_400,
        &[
            TestBlockEntry {
                epoch: 88,
                round: 1200,
                author: 12,
                tx_count: 0,
                ts_ms: 1_750_000_000_300,
                flags: FLAG_ZSTD,
                origin: 2,
                digest: b1_digest,
                payload: b1_zstd.clone(),
            },
            TestBlockEntry {
                epoch: 88,
                round: 1201,
                author: 2047,
                tx_count: 1,
                ts_ms: 1_750_000_000_350,
                flags: FLAG_ZSTD | FLAG_HAS_TXS,
                origin: 3,
                digest: b2_digest,
                payload: b2_zstd.clone(),
            },
        ],
    );

    // Exact prefix offset matches wire.ts (`2 + 16 = 18`).
    let prefix = decode_frame_prefix(&frame).unwrap();
    assert_eq!(prefix.channel, Channel::ConsensusBlocks);
    assert_eq!(prefix.body_offset, 18);

    let raw_batch = decode_consensus_batch_frame(&frame).unwrap();
    assert_eq!(raw_batch.batch_seq, 42);
    assert_eq!(raw_batch.entries.len(), 2);

    let event = decoder.decode_binary_frame(&frame).unwrap();
    match event {
        StreamEvent::ConsensusBatch(batch) => {
            assert_eq!(batch.batch_seq, 42);
            assert_eq!(batch.emit_ms, 1_750_000_000_400);
            assert_eq!(batch.blocks.len(), 2);

            let first = &batch.blocks[0];
            assert_eq!(first.epoch, 88);
            assert_eq!(first.round, 1200);
            assert_eq!(first.author, 12);
            assert_eq!(first.tx_count, 0);
            assert!(!first.has_txs);
            assert_eq!(first.origin, 2);
            assert_eq!(first.digest, b1_digest);
            assert_eq!(first.compressed_len, b1_zstd.len());
            assert_eq!(first.raw_len, b1_raw.len());
            assert_eq!(first.block.version, BlockVersion::V2);
            assert_eq!(first.block.compute_digest(), b1_digest);

            let second = &batch.blocks[1];
            assert_eq!(second.author, 2047);
            assert_eq!(second.tx_count, 1);
            assert!(second.has_txs);
            assert_eq!(second.block.transactions.len(), 1);
            assert!(second.block.transactions[0].is_user_transaction());
            assert_eq!(second.block.compute_digest(), b2_digest);
        }
        other => panic!("expected ConsensusBatch, got {other:?}"),
    }
}

#[test]
fn decode_executed_transactions_batch_with_real_zstd_prost_events_and_watermark_ticks() {
    assert_eq!(
        Channel::ALL,
        [
            Channel::CertifiedCheckpoints,
            Channel::ExecutedCheckpoints,
            Channel::ConsensusBlocks,
            Channel::ExecutedTransactions,
        ]
    );
    assert_eq!(
        "executed_transactions".parse::<Channel>().unwrap(),
        Channel::ExecutedTransactions
    );

    let mut decoder = FrameDecoder::default();

    // Entry 1: ExecutedTransaction with 2 Move events (known-size zstd)
    let mut ev0 = Event::default();
    ev0.package_id = Some("0x2".into());
    ev0.module = Some("coin".into());
    ev0.event_type = Some("0x2::coin::Mint".into());
    ev0.event_index = Some(0);

    let mut ev1 = Event::default();
    ev1.package_id = Some("0x2".into());
    ev1.module = Some("dex".into());
    ev1.event_type = Some("0x2::dex::Swap".into());
    ev1.event_index = Some(1);

    let mut tx_events = TransactionEvents::default();
    tx_events.events = vec![ev0, ev1];

    let mut tx1 = ExecutedTransaction::default();
    tx1.digest = Some("TxDigestBase58A".into());
    tx1.checkpoint = Some(800_001);
    tx1.events = Some(tx_events);

    let mut wm1 = Watermark::default();
    wm1.checkpoint = Some(800_000);

    let mut resp1 = SubscribeTransactionsResponse::default();
    resp1.transaction = Some(tx1);
    resp1.watermark = Some(wm1);
    let raw1 = resp1.encode_to_vec();
    let zstd1 = zstd_compress(&raw1);
    let digest1 = [0x11u8; 32];

    // Entry 2: Watermark tick (no transaction, zeroed digest, unknown-size streaming zstd reusing DCtx!)
    let mut wm2 = Watermark::default();
    wm2.checkpoint = Some(800_002);
    let mut resp2 = SubscribeTransactionsResponse::default();
    resp2.watermark = Some(wm2);
    let raw2 = resp2.encode_to_vec();
    let zstd2 = zstd_compress_unknown_content_size(&raw2);

    let frame = encode_executed_tx_batch_wire_frame(
        91,
        1_760_000_007_000,
        &[
            TestExecutedTxEntry {
                checkpoint: 800_001,
                watermark_checkpoint: 800_000,
                event_count: 2,
                flags: FLAG_ZSTD | FLAG_HAS_EVENTS,
                origin: 2,
                digest: digest1,
                payload: zstd1.clone(),
            },
            TestExecutedTxEntry {
                checkpoint: 800_002,
                watermark_checkpoint: 800_002,
                event_count: 0,
                flags: FLAG_ZSTD | FLAG_WATERMARK_TICK,
                origin: 3,
                digest: [0u8; 32],
                payload: zstd2.clone(),
            },
        ],
        None,
    );

    // Exact prefix offset: `[1, 21, "executed_transactions"]` -> body_offset == 23.
    let prefix = decode_frame_prefix(&frame).unwrap();
    assert_eq!(prefix.version, 1);
    assert_eq!(prefix.channel, Channel::ExecutedTransactions);
    assert_eq!(prefix.body_offset, 23);

    let raw_batch = decode_executed_tx_batch_frame(&frame).unwrap();
    assert_eq!(raw_batch.batch_seq, 91);
    assert_eq!(raw_batch.emit_ms, 1_760_000_007_000);
    assert_eq!(raw_batch.entries.len(), 2);

    let event = decoder.decode_binary_frame(&frame).unwrap();
    match event {
        StreamEvent::ExecutedTxBatch(batch) => {
            assert_eq!(batch.batch_seq, 91);
            assert_eq!(batch.emit_ms, 1_760_000_007_000);
            assert_eq!(batch.transactions.len(), 2);

            let first = &batch.transactions[0];
            assert_eq!(first.checkpoint, 800_001);
            assert_eq!(first.watermark_checkpoint, 800_000);
            assert_eq!(first.event_count, 2);
            assert!(first.has_events);
            assert!(!first.is_watermark_tick);
            assert_eq!(first.origin, 2);
            assert_eq!(first.digest, digest1);
            assert_eq!(first.compressed_len, zstd1.len());
            assert_eq!(first.raw_len, raw1.len());
            assert_eq!(
                first.transaction().and_then(|t| t.digest.as_deref()),
                Some("TxDigestBase58A")
            );
            assert_eq!(first.watermark().and_then(|w| w.checkpoint), Some(800_000));
            assert_eq!(first.events().len(), 2);
            assert_eq!(first.events()[0].module.as_deref(), Some("coin"));
            assert_eq!(first.events()[1].event_type.as_deref(), Some("0x2::dex::Swap"));

            let tick = &batch.transactions[1];
            assert_eq!(tick.checkpoint, 800_002);
            assert_eq!(tick.watermark_checkpoint, 800_002);
            assert_eq!(tick.event_count, 0);
            assert!(!tick.has_events);
            assert!(tick.is_watermark_tick);
            assert_eq!(tick.digest, [0u8; 32]);
            assert_eq!(tick.compressed_len, zstd2.len());
            assert_eq!(tick.raw_len, raw2.len());
            assert!(tick.transaction().is_none());
            assert_eq!(tick.watermark().and_then(|w| w.checkpoint), Some(800_002));
            assert!(tick.events().is_empty());

            // Batch-level flattened event iterator skips watermark ticks.
            let flat: Vec<_> = batch.events().collect();
            assert_eq!(flat.len(), 2);
            assert_eq!(flat[0].checkpoint, 800_001);
            assert_eq!(flat[0].watermark_checkpoint, 800_000);
            assert_eq!(flat[0].tx_digest, digest1);
            assert_eq!(flat[0].event_index, 0);
            assert_eq!(flat[0].event.module.as_deref(), Some("coin"));
            assert_eq!(flat[0].transaction.digest.as_deref(), Some("TxDigestBase58A"));
            assert_eq!(flat[1].event_index, 1);
            assert_eq!(flat[1].event.module.as_deref(), Some("dex"));
        }
        other => panic!("expected ExecutedTxBatch, got {other:?}"),
    }
}

#[test]
fn wire_decoder_enforces_mandatory_zstd_and_bounds() {
    let mut decoder = FrameDecoder::new(2048);

    // 1. Missing FLAG_ZSTD on checkpoint frame -> Decompress error
    let cp_zstd = zstd_compress(&SubscribeCheckpointsResponse::default().encode_to_vec());
    let no_flag_frame = encode_checkpoint_wire_frame(
        Channel::CertifiedCheckpoints,
        0x00, // missing FLAG_ZSTD
        1,
        10,
        1000,
        &cp_zstd,
    );
    assert!(matches!(
        decoder.decode_binary_frame(&no_flag_frame),
        Err(StreamError::Decompress(_))
    ));

    // 2. Non-zstd magic payload -> Decompress error
    let bad_magic_frame = encode_checkpoint_wire_frame(
        Channel::ExecutedCheckpoints,
        FLAG_ZSTD,
        1,
        10,
        1000,
        b"not-zstd-bytes",
    );
    assert!(matches!(
        decoder.decode_binary_frame(&bad_magic_frame),
        Err(StreamError::Decompress(_))
    ));

    // 3. Payload exceeding max_decompressed_bytes -> Decompress error
    let big_raw = vec![0x42u8; 4096];
    let big_zstd = zstd_compress(&big_raw);
    let big_frame = encode_checkpoint_wire_frame(
        Channel::CertifiedCheckpoints,
        FLAG_ZSTD,
        1,
        11,
        1000,
        &big_zstd,
    );
    assert!(matches!(
        decoder.decode_binary_frame(&big_frame),
        Err(StreamError::Decompress(_))
    ));

    // 4. Unknown channel or wrong version -> Protocol error
    assert!(matches!(
        decoder.decode_binary_frame(&[2, 16, b'c']),
        Err(StreamError::Protocol(_))
    ));
    assert!(matches!(
        decoder.decode_binary_frame(&[1, 3, b'f', b'o', b'o']),
        Err(StreamError::Protocol(_))
    ));

    // 5. Consensus batch count 0 -> Protocol error
    let zero_batch = encode_consensus_batch_wire_frame(1, 1000, &[]);
    assert!(matches!(
        decoder.decode_binary_frame(&zero_batch),
        Err(StreamError::Protocol(_))
    ));

    // 6. Executed transactions wire validation (missing FLAG_ZSTD, bad magic, count 0/65, trailing bytes)
    let tx_zstd = zstd_compress(&SubscribeTransactionsResponse::default().encode_to_vec());
    let tx_no_flag = encode_executed_tx_batch_wire_frame(
        1,
        1000,
        &[TestExecutedTxEntry {
            checkpoint: 10,
            watermark_checkpoint: 10,
            event_count: 0,
            flags: 0x00,
            origin: 0,
            digest: [0u8; 32],
            payload: tx_zstd.clone(),
        }],
        None,
    );
    assert!(matches!(
        decoder.decode_binary_frame(&tx_no_flag),
        Err(StreamError::Decompress(_))
    ));

    let tx_bad_magic = encode_executed_tx_batch_wire_frame(
        1,
        1000,
        &[TestExecutedTxEntry {
            checkpoint: 10,
            watermark_checkpoint: 10,
            event_count: 0,
            flags: FLAG_ZSTD,
            origin: 0,
            digest: [0u8; 32],
            payload: b"not-zstd-payload".to_vec(),
        }],
        None,
    );
    assert!(matches!(
        decoder.decode_binary_frame(&tx_bad_magic),
        Err(StreamError::Decompress(_))
    ));

    let tx_zero_count = encode_executed_tx_batch_wire_frame(1, 1000, &[], Some(0));
    let tx_over_count = encode_executed_tx_batch_wire_frame(1, 1000, &[], Some(65));
    assert!(matches!(
        decoder.decode_binary_frame(&tx_zero_count),
        Err(StreamError::Protocol(_))
    ));
    assert!(matches!(
        decoder.decode_binary_frame(&tx_over_count),
        Err(StreamError::Protocol(_))
    ));

    let mut tx_with_trailing = encode_executed_tx_batch_wire_frame(
        1,
        1000,
        &[TestExecutedTxEntry {
            checkpoint: 10,
            watermark_checkpoint: 10,
            event_count: 0,
            flags: FLAG_ZSTD,
            origin: 0,
            digest: [0u8; 32],
            payload: tx_zstd,
        }],
        None,
    );
    tx_with_trailing.push(0xfe);
    assert!(matches!(
        decoder.decode_binary_frame(&tx_with_trailing),
        Err(StreamError::Protocol(_))
    ));
}

#[test]
fn decode_json_control_frames_and_validate_config() {
    let sub = FrameDecoder::decode_text_frame(
        r#"{"op":"subscribed","channels":["certified_checkpoints","consensus_blocks"],"compression":"zstd"}"#,
    )
    .unwrap();
    assert_eq!(
        sub,
        StreamEvent::Subscribed {
            channels: vec![Channel::CertifiedCheckpoints, Channel::ConsensusBlocks],
            compression: "zstd".into(),
        }
    );

    assert_eq!(
        FrameDecoder::decode_text_frame(r#"{"op":"pong","id":1750000000123}"#).unwrap(),
        StreamEvent::Pong {
            ts: Some(1_750_000_000_123)
        }
    );
    assert_eq!(
        FrameDecoder::decode_text_frame(r#"{"op":"pong","ts":999}"#).unwrap(),
        StreamEvent::Pong { ts: Some(999) }
    );
    assert_eq!(
        FrameDecoder::decode_text_frame(r#"{"op":"pong"}"#).unwrap(),
        StreamEvent::Pong { ts: None }
    );

    assert_eq!(
        FrameDecoder::decode_text_frame(
            r#"{"op":"error","code":"FORBIDDEN_CHANNEL","message":"not enabled"}"#
        )
        .unwrap(),
        StreamEvent::ServerError {
            code: "FORBIDDEN_CHANNEL".into(),
            message: "not enabled".into(),
        }
    );

    assert!(matches!(
        FrameDecoder::decode_text_frame(r#"{"op":"unknown_op"}"#),
        Err(StreamError::Protocol(_))
    ));

    // Config validation
    assert!(matches!(
        StreamConfig::builder().build(),
        Err(StreamError::InvalidConfig(_))
    ));
    assert!(matches!(
        StreamConfig::new("").validate(),
        Err(StreamError::InvalidConfig(_))
    ));
    assert!(matches!(
        StreamConfig::new("mc1_ok")
            .endpoint("https://api.mirai.cloud/v1/sui/mainnet/stream")
            .validate(),
        Err(StreamError::InvalidConfig(_))
    ));
    assert!(matches!(
        StreamConfig::new("mc1_ok")
            .ping_interval(Some(Duration::ZERO))
            .validate(),
        Err(StreamError::InvalidConfig(_))
    ));

    let valid = StreamConfig::builder()
        .api_key("mc1_valid")
        .channels([
            Channel::CertifiedCheckpoints,
            Channel::CertifiedCheckpoints,
            Channel::ExecutedTransactions,
        ])
        .non_empty(true)
        .authors([12, 0, 12])
        .has_events(true)
        .reconnect(
            ReconnectConfig::default()
                .initial_delay(Duration::from_millis(50))
                .max_delay(Duration::from_secs(2)),
        )
        .build()
        .unwrap();
    assert_eq!(
        valid.channels,
        vec![Channel::CertifiedCheckpoints, Channel::ExecutedTransactions]
    );
    assert_eq!(valid.authors, vec![12, 0]);
    assert!(valid.has_events);
    assert_eq!(
        valid.reconnect.delay_for_attempt(1),
        Duration::from_millis(50)
    );
    assert_eq!(
        valid.reconnect.delay_for_attempt(2),
        Duration::from_millis(100)
    );
    assert_eq!(
        valid.reconnect.delay_for_attempt(20),
        Duration::from_secs(2)
    );

    // Debug formatting must redact api_key on both StreamConfig and StreamConfigBuilder.
    let secret = "mc1_super_secret_do_not_log_987654";
    let builder = StreamConfig::builder().api_key(secret);
    let builder_dbg = format!("{builder:?}");
    assert!(!builder_dbg.contains(secret));
    assert!(builder_dbg.contains("<redacted>"));

    let cfg = builder.build().unwrap();
    let cfg_dbg = format!("{cfg:?}");
    assert!(!cfg_dbg.contains(secret));
    assert!(cfg_dbg.contains("<redacted>"));
}
