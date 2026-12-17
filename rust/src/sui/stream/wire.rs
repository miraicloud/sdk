//! Exact customer binary wire format and reusable zstd frame decoder for MiraiCloud's unified Sui stream.
//!
//! Matches `api/chains/sui/services/v1/sui-stream/src/wire.ts`:
//! - Common prefix on every binary frame: `[version=1: u8 | channel_len: u8 | channel_ascii]`
//! - Checkpoint frame (`"certified_checkpoints"` | `"executed_checkpoints"`):
//!   `prefix + flags(1) + origin(1) + seq(8 LE) + hub_ms(8 LE) + payload_len(4 LE) + zstd_payload`
//! - Consensus batch frame (`"consensus_blocks"`):
//!   `prefix(18B) + count(2 LE) + batch_seq(4 LE) + emit_ms(8 LE) + count × (64B LE header + zstd_payload)`
//! - Executed transactions batch frame (`"executed_transactions"`):
//!   `prefix(23B) + count(2 LE) + batch_seq(4 LE) + emit_ms(8 LE) + count × (56B LE header + zstd_payload)`
//! - Mandatory zstd compression (`flags & 0x01 != 0` and RFC 8878 magic `28 B5 2F FD`).

use bytes::Bytes;
use prost::Message as _;
use serde_json::Value;
use sui_rpc::proto::sui::rpc::v2::{SubscribeCheckpointsResponse, SubscribeTransactionsResponse};
use zstd_safe::{DCtx, InBuffer, OutBuffer, ResetDirective, get_error_name, get_frame_content_size};

use super::bcs_block::SignedBlock;
use super::config::{Channel, DEFAULT_MAX_DECOMPRESSED_BYTES};
use super::error::StreamError;
use super::event::{
    CheckpointEvent, ConsensusBatchEvent, ConsensusBlockEvent, ExecutedTxBatchEvent,
    ExecutedTxEvent, StreamEvent,
};

/// Customer wire protocol version byte.
pub const WIRE_VERSION: u8 = 1;

/// Mandatory compression flag bit on checkpoint frames, consensus block entries, and executed tx entries.
pub const FLAG_ZSTD: u8 = 0x01;

/// Set on consensus block header `flags` when `tx_count > 0`.
pub const FLAG_HAS_TXS: u8 = 0x02;

/// Set on executed transaction header `flags` when `event_count > 0`.
pub const FLAG_HAS_EVENTS: u8 = 0x02;

/// Set on executed transaction header `flags` for watermark-only progress ticks (no transaction).
pub const FLAG_WATERMARK_TICK: u8 = 0x04;

/// Checkpoint body header size after `[version, channel_len, channel_ascii]`:
/// `flags(1) + origin(1) + seq(8) + hub_ms(8) + payload_len(4) = 22` bytes.
pub const CHECKPOINT_BODY_HEADER_BYTES: usize = 22;

/// Consensus customer body header size after `[1, 16, "consensus_blocks"]`:
/// `count(2) + batch_seq(4) + emit_ms(8) = 14` bytes.
pub const CONSENSUS_CUSTOMER_BODY_HEADER_BYTES: usize = 14;

/// Per-block header size inside a consensus batch frame (64 bytes LE).
pub const CONSENSUS_BLOCK_HEADER_BYTES: usize = 64;

/// Maximum number of consensus blocks allowed in a single batch frame.
pub const CONSENSUS_MAX_BATCH_COUNT: usize = 20;

/// Executed transactions customer body header size after `[1, 21, "executed_transactions"]`:
/// `count(2) + batch_seq(4) + emit_ms(8) = 14` bytes.
pub const EXECUTED_TX_CUSTOMER_BODY_HEADER_BYTES: usize = 14;

/// Per-transaction header size inside an executed transactions batch frame (56 bytes LE).
pub const EXECUTED_TX_HEADER_BYTES: usize = 56;

/// Maximum number of executed transaction entries allowed in a single batch frame.
pub const EXECUTED_TX_MAX_BATCH_COUNT: usize = 64;

/// RFC 8878 zstd frame magic (`0xFD2FB528` little-endian).
pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// Retained scratch capacity cap between frames to prevent permanent RSS bloat after rare large frames.
const RETAINED_SCRATCH_CAP: usize = 8 * 1024 * 1024;

/// Returns `true` if `bytes` starts with the 4-byte RFC 8878 zstd frame magic.
#[inline]
pub fn is_zstd_frame(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[..4] == ZSTD_MAGIC
}

/// Decoded common prefix `[version=1, channel_len, ...channel_ascii]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FramePrefix {
    pub version: u8,
    pub channel: Channel,
    pub body_offset: usize,
}

/// Decode and strictly validate the common `[version=1, channel_len, channel_ascii]` frame prefix.
pub fn decode_frame_prefix(frame: &[u8]) -> Result<FramePrefix, StreamError> {
    if frame.len() < 2 {
        return Err(StreamError::Protocol(format!(
            "binary frame too short for prefix ({} bytes)",
            frame.len()
        )));
    }
    let version = frame[0];
    if version != WIRE_VERSION {
        return Err(StreamError::Protocol(format!(
            "unsupported wire version {version} (expected {WIRE_VERSION})"
        )));
    }
    let channel_len = usize::from(frame[1]);
    let body_offset = 2 + channel_len;
    if frame.len() < body_offset {
        return Err(StreamError::Protocol(format!(
            "binary frame truncated in channel name: need {body_offset} bytes, have {}",
            frame.len()
        )));
    }
    let channel = Channel::from_wire_bytes(&frame[2..body_offset]).ok_or_else(|| {
        let name = String::from_utf8_lossy(&frame[2..body_offset]);
        StreamError::Protocol(format!("unknown binary frame channel \"{name}\""))
    })?;
    Ok(FramePrefix {
        version,
        channel,
        body_offset,
    })
}

/// Zero-copy parsed customer checkpoint frame before zstd decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawCheckpointFrame<'a> {
    pub version: u8,
    pub channel: Channel,
    pub flags: u8,
    pub origin: u8,
    pub seq: u64,
    pub hub_ms: u64,
    pub payload: &'a [u8],
}

/// Decode and strictly validate a customer-facing `"certified_checkpoints"` or `"executed_checkpoints"` frame.
pub fn decode_checkpoint_frame(frame: &[u8]) -> Result<RawCheckpointFrame<'_>, StreamError> {
    let prefix = decode_frame_prefix(frame)?;
    match prefix.channel {
        Channel::CertifiedCheckpoints | Channel::ExecutedCheckpoints => {}
        other => {
            return Err(StreamError::Protocol(format!(
                "expected checkpoint channel, got \"{}\"",
                other.as_str()
            )));
        }
    }
    decode_checkpoint_body(prefix, frame)
}

fn decode_checkpoint_body(
    prefix: FramePrefix,
    frame: &[u8],
) -> Result<RawCheckpointFrame<'_>, StreamError> {
    let body_off = prefix.body_offset;
    let header_end = body_off + CHECKPOINT_BODY_HEADER_BYTES;
    if frame.len() < header_end {
        return Err(StreamError::Protocol(format!(
            "checkpoint frame truncated in 22-byte header (have {} bytes, need at least {header_end})",
            frame.len()
        )));
    }

    let flags = frame[body_off];
    if (flags & FLAG_ZSTD) == 0 {
        return Err(StreamError::Decompress(format!(
            "checkpoint frame missing mandatory FLAG_ZSTD (flags=0x{flags:02x})"
        )));
    }
    let origin = frame[body_off + 1];
    let seq = read_u64_le(frame, body_off + 2);
    let hub_ms = read_u64_le(frame, body_off + 10);
    let payload_len = read_u32_le(frame, body_off + 18) as usize;

    let expected_end = header_end
        .checked_add(payload_len)
        .ok_or_else(|| StreamError::Protocol("checkpoint payload_len overflow".into()))?;
    if expected_end != frame.len() {
        return Err(StreamError::Protocol(format!(
            "checkpoint frame length mismatch: header declares {payload_len} payload bytes (total {expected_end}), got {} bytes",
            frame.len()
        )));
    }
    let payload = &frame[header_end..];
    if !is_zstd_frame(payload) {
        return Err(StreamError::Decompress(
            "checkpoint payload does not start with valid zstd frame magic".into(),
        ));
    }

    Ok(RawCheckpointFrame {
        version: prefix.version,
        channel: prefix.channel,
        flags,
        origin,
        seq,
        hub_ms,
        payload,
    })
}

/// Zero-copy parsed consensus block entry inside a customer batch frame before zstd decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawConsensusBlockEntry<'a> {
    pub epoch: u64,
    pub round: u32,
    pub author: u16,
    pub tx_count: u16,
    pub timestamp_ms: u64,
    pub flags: u8,
    pub origin: u8,
    pub reserved: u16,
    pub digest: [u8; 32],
    pub payload: &'a [u8],
}

/// Zero-copy parsed customer `"consensus_blocks"` batch frame before zstd decompression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawConsensusBatch<'a> {
    pub version: u8,
    pub batch_seq: u32,
    pub emit_ms: u64,
    pub entries: Vec<RawConsensusBlockEntry<'a>>,
}

/// Decode and strictly validate a customer-facing `"consensus_blocks"` batch frame.
pub fn decode_consensus_batch_frame(frame: &[u8]) -> Result<RawConsensusBatch<'_>, StreamError> {
    let prefix = decode_frame_prefix(frame)?;
    if prefix.channel != Channel::ConsensusBlocks {
        return Err(StreamError::Protocol(format!(
            "expected consensus_blocks channel, got \"{}\"",
            prefix.channel.as_str()
        )));
    }
    decode_consensus_batch_body(prefix, frame)
}

fn decode_consensus_batch_body(
    prefix: FramePrefix,
    frame: &[u8],
) -> Result<RawConsensusBatch<'_>, StreamError> {
    let body_off = prefix.body_offset;
    let header_end = body_off + CONSENSUS_CUSTOMER_BODY_HEADER_BYTES;
    if frame.len() < header_end {
        return Err(StreamError::Protocol(format!(
            "consensus batch frame truncated in 14-byte batch header (have {} bytes, need at least {header_end})",
            frame.len()
        )));
    }

    let count = usize::from(read_u16_le(frame, body_off));
    if !(1..=CONSENSUS_MAX_BATCH_COUNT).contains(&count) {
        return Err(StreamError::Protocol(format!(
            "invalid consensus batch count {count} (expected 1..={CONSENSUS_MAX_BATCH_COUNT})"
        )));
    }
    let batch_seq = read_u32_le(frame, body_off + 2);
    let emit_ms = read_u64_le(frame, body_off + 6);

    let mut entries = Vec::with_capacity(count);
    let mut off = header_end;
    for idx in 0..count {
        if off + CONSENSUS_BLOCK_HEADER_BYTES > frame.len() {
            return Err(StreamError::Protocol(format!(
                "consensus batch truncated at entry {idx} header (offset {off}, len {})",
                frame.len()
            )));
        }
        let flags = frame[off + 24];
        if (flags & FLAG_ZSTD) == 0 {
            return Err(StreamError::Decompress(format!(
                "consensus block entry {idx} missing mandatory FLAG_ZSTD (flags=0x{flags:02x})"
            )));
        }
        let payload_len = read_u32_le(frame, off + 28) as usize;
        let payload_start = off + CONSENSUS_BLOCK_HEADER_BYTES;
        let payload_end = payload_start
            .checked_add(payload_len)
            .ok_or_else(|| StreamError::Protocol("consensus block payload_len overflow".into()))?;
        if payload_end > frame.len() {
            return Err(StreamError::Protocol(format!(
                "consensus batch truncated at entry {idx} payload (need {payload_end}, len {})",
                frame.len()
            )));
        }
        let payload = &frame[payload_start..payload_end];
        if !is_zstd_frame(payload) {
            return Err(StreamError::Decompress(format!(
                "consensus block entry {idx} payload does not start with valid zstd frame magic"
            )));
        }

        let mut digest = [0u8; 32];
        digest.copy_from_slice(&frame[off + 32..off + 64]);

        entries.push(RawConsensusBlockEntry {
            epoch: read_u64_le(frame, off),
            round: read_u32_le(frame, off + 8),
            author: read_u16_le(frame, off + 12),
            tx_count: read_u16_le(frame, off + 14),
            timestamp_ms: read_u64_le(frame, off + 16),
            flags,
            origin: frame[off + 25],
            reserved: read_u16_le(frame, off + 26),
            digest,
            payload,
        });
        off = payload_end;
    }

    if off != frame.len() {
        return Err(StreamError::Protocol(format!(
            "consensus batch has {} trailing byte(s) after {count} entries",
            frame.len() - off
        )));
    }

    Ok(RawConsensusBatch {
        version: prefix.version,
        batch_seq,
        emit_ms,
        entries,
    })
}

/// Zero-copy parsed executed transaction entry inside a customer batch frame before zstd decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawExecutedTxEntry<'a> {
    pub checkpoint: u64,
    pub watermark_checkpoint: u64,
    pub event_count: u16,
    pub flags: u8,
    pub origin: u8,
    pub digest: [u8; 32],
    pub payload: &'a [u8],
}

/// Zero-copy parsed customer `"executed_transactions"` batch frame before zstd decompression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawExecutedTxBatch<'a> {
    pub version: u8,
    pub batch_seq: u32,
    pub emit_ms: u64,
    pub entries: Vec<RawExecutedTxEntry<'a>>,
}

/// Decode and strictly validate a customer-facing `"executed_transactions"` batch frame.
pub fn decode_executed_tx_batch_frame(frame: &[u8]) -> Result<RawExecutedTxBatch<'_>, StreamError> {
    let prefix = decode_frame_prefix(frame)?;
    if prefix.channel != Channel::ExecutedTransactions {
        return Err(StreamError::Protocol(format!(
            "expected executed_transactions channel, got \"{}\"",
            prefix.channel.as_str()
        )));
    }
    decode_executed_tx_batch_body(prefix, frame)
}

fn decode_executed_tx_batch_body(
    prefix: FramePrefix,
    frame: &[u8],
) -> Result<RawExecutedTxBatch<'_>, StreamError> {
    let body_off = prefix.body_offset;
    let header_end = body_off + EXECUTED_TX_CUSTOMER_BODY_HEADER_BYTES;
    if frame.len() < header_end {
        return Err(StreamError::Protocol(format!(
            "executed_transactions batch frame truncated in 14-byte batch header (have {} bytes, need at least {header_end})",
            frame.len()
        )));
    }

    let count = usize::from(read_u16_le(frame, body_off));
    if !(1..=EXECUTED_TX_MAX_BATCH_COUNT).contains(&count) {
        return Err(StreamError::Protocol(format!(
            "invalid executed_transactions batch count {count} (expected 1..={EXECUTED_TX_MAX_BATCH_COUNT})"
        )));
    }
    let batch_seq = read_u32_le(frame, body_off + 2);
    let emit_ms = read_u64_le(frame, body_off + 6);

    let mut entries = Vec::with_capacity(count);
    let mut off = header_end;
    for idx in 0..count {
        if off + EXECUTED_TX_HEADER_BYTES > frame.len() {
            return Err(StreamError::Protocol(format!(
                "executed_transactions batch truncated at entry {idx} header (offset {off}, len {})",
                frame.len()
            )));
        }
        let flags = frame[off + 18];
        if (flags & FLAG_ZSTD) == 0 {
            return Err(StreamError::Decompress(format!(
                "executed_transactions entry {idx} missing mandatory FLAG_ZSTD (flags=0x{flags:02x})"
            )));
        }
        let payload_len = read_u32_le(frame, off + 20) as usize;
        let payload_start = off + EXECUTED_TX_HEADER_BYTES;
        let payload_end = payload_start
            .checked_add(payload_len)
            .ok_or_else(|| StreamError::Protocol("executed_transactions payload_len overflow".into()))?;
        if payload_end > frame.len() {
            return Err(StreamError::Protocol(format!(
                "executed_transactions batch truncated at entry {idx} payload (need {payload_end}, len {})",
                frame.len()
            )));
        }
        let payload = &frame[payload_start..payload_end];
        if !is_zstd_frame(payload) {
            return Err(StreamError::Decompress(format!(
                "executed_transactions entry {idx} payload does not start with valid zstd frame magic"
            )));
        }

        let mut digest = [0u8; 32];
        digest.copy_from_slice(&frame[off + 24..off + 56]);

        entries.push(RawExecutedTxEntry {
            checkpoint: read_u64_le(frame, off),
            watermark_checkpoint: read_u64_le(frame, off + 8),
            event_count: read_u16_le(frame, off + 16),
            flags,
            origin: frame[off + 19],
            digest,
            payload,
        });
        off = payload_end;
    }

    if off != frame.len() {
        return Err(StreamError::Protocol(format!(
            "executed_transactions batch has {} trailing byte(s) after {count} entries",
            frame.len() - off
        )));
    }

    Ok(RawExecutedTxBatch {
        version: prefix.version,
        batch_seq,
        emit_ms,
        entries,
    })
}

/// Reusable `zstd_safe::DCtx` with a bounded scratch buffer.
pub struct ZstdDecoder {
    dctx: DCtx<'static>,
    scratch: Vec<u8>,
    stream_chunk: Vec<u8>,
    max_decompressed_bytes: usize,
}

// `zstd_safe::DCtx<'static>` wraps an exclusive `*mut ZSTD_DCtx` used by a single owner at a time;
// it is safe to move across threads (no thread-local state in libzstd decompression contexts).
// SAFETY: `DCtx` is never aliased; `ZstdDecoder` only exposes `&mut self` methods.
unsafe impl Send for ZstdDecoder {}

impl ZstdDecoder {
    /// Create a new reusable zstd decoder enforcing `max_decompressed_bytes`.
    pub fn new(max_decompressed_bytes: usize) -> Self {
        Self {
            dctx: DCtx::create(),
            scratch: Vec::with_capacity(64 * 1024),
            stream_chunk: vec![0u8; 64 * 1024],
            max_decompressed_bytes,
        }
    }

    /// Decompress a single standalone zstd frame into the internal scratch buffer and return a slice.
    pub fn decompress(&mut self, src: &[u8]) -> Result<&[u8], StreamError> {
        if !is_zstd_frame(src) {
            return Err(StreamError::Decompress(
                "payload does not start with zstd frame magic".into(),
            ));
        }

        // Trim retained scratch buffer if a previous rare frame grew past the steady-state cap.
        if self.scratch.capacity() > RETAINED_SCRATCH_CAP {
            self.scratch = Vec::with_capacity(RETAINED_SCRATCH_CAP.min(self.max_decompressed_bytes));
        }
        self.scratch.clear();

        match get_frame_content_size(src) {
            Ok(Some(content_size)) => {
                let expected = usize::try_from(content_size).map_err(|_| {
                    StreamError::Decompress(format!(
                        "zstd frame content size {content_size} exceeds address space"
                    ))
                })?;
                if expected > self.max_decompressed_bytes {
                    return Err(StreamError::Decompress(format!(
                        "zstd frame content size {expected} exceeds max_decompressed_bytes ({})",
                        self.max_decompressed_bytes
                    )));
                }
                self.scratch.resize(expected, 0);
                let written = self
                    .dctx
                    .decompress(&mut self.scratch[..expected], src)
                    .map_err(|code| {
                        StreamError::Decompress(format!(
                            "zstd decompress failed: {}",
                            get_error_name(code)
                        ))
                    })?;
                self.scratch.truncate(written);
                Ok(&self.scratch)
            }
            Ok(None) => self.decompress_streaming(src),
            Err(_) => Err(StreamError::Decompress(
                "invalid zstd frame header".into(),
            )),
        }
    }

    fn decompress_streaming(&mut self, src: &[u8]) -> Result<&[u8], StreamError> {
        self.dctx
            .reset(ResetDirective::SessionOnly)
            .map_err(|code| {
                StreamError::Decompress(format!("zstd reset failed: {}", get_error_name(code)))
            })?;

        let mut in_buf = InBuffer::around(src);
        loop {
            let mut out_buf = OutBuffer::around(&mut self.stream_chunk);
            let remaining_hint = self
                .dctx
                .decompress_stream(&mut out_buf, &mut in_buf)
                .map_err(|code| {
                    StreamError::Decompress(format!(
                        "zstd streaming decompress failed: {}",
                        get_error_name(code)
                    ))
                })?;

            let produced = out_buf.as_slice();
            if !produced.is_empty() {
                let next_len = self
                    .scratch
                    .len()
                    .checked_add(produced.len())
                    .ok_or_else(|| StreamError::Decompress("decompressed size overflow".into()))?;
                if next_len > self.max_decompressed_bytes {
                    return Err(StreamError::Decompress(format!(
                        "decompressed payload exceeds max_decompressed_bytes ({})",
                        self.max_decompressed_bytes
                    )));
                }
                self.scratch.extend_from_slice(produced);
            }

            if remaining_hint == 0 {
                if in_buf.pos() != src.len() {
                    return Err(StreamError::Decompress(format!(
                        "trailing {} byte(s) after zstd frame",
                        src.len() - in_buf.pos()
                    )));
                }
                return Ok(&self.scratch);
            }

            if in_buf.pos() == src.len() && produced.is_empty() {
                return Err(StreamError::Decompress(
                    "truncated zstd frame before end-of-frame marker".into(),
                ));
            }
        }
    }
}

/// Stateful decoder for MiraiCloud unified Sui stream binary & JSON frames.
///
/// Reuses a single [`ZstdDecoder`] (`zstd_safe::DCtx` + bounded scratch buffer) across all frames.
pub struct FrameDecoder {
    zstd: ZstdDecoder,
}

impl Default for FrameDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_DECOMPRESSED_BYTES)
    }
}

impl FrameDecoder {
    /// Create a new [`FrameDecoder`] with a maximum decompressed frame payload size.
    pub fn new(max_decompressed_bytes: usize) -> Self {
        Self {
            zstd: ZstdDecoder::new(max_decompressed_bytes),
        }
    }

    /// Decode a customer-facing binary WebSocket frame into a typed [`StreamEvent`].
    pub fn decode_binary_frame(&mut self, frame: &[u8]) -> Result<StreamEvent, StreamError> {
        let prefix = decode_frame_prefix(frame)?;
        match prefix.channel {
            Channel::CertifiedCheckpoints | Channel::ExecutedCheckpoints => {
                let raw = decode_checkpoint_body(prefix, frame)?;
                let compressed_len = raw.payload.len();
                let decompressed = self.zstd.decompress(raw.payload)?;
                let raw_len = decompressed.len();
                let response = SubscribeCheckpointsResponse::decode(decompressed)?;
                let event = CheckpointEvent {
                    seq: raw.seq,
                    hub_ms: raw.hub_ms,
                    origin: raw.origin,
                    compressed_len,
                    raw_len,
                    response,
                };
                match prefix.channel {
                    Channel::CertifiedCheckpoints => Ok(StreamEvent::CertifiedCheckpoint(event)),
                    Channel::ExecutedCheckpoints => Ok(StreamEvent::ExecutedCheckpoint(event)),
                    Channel::ConsensusBlocks | Channel::ExecutedTransactions => unreachable!(),
                }
            }
            Channel::ConsensusBlocks => {
                let batch = decode_consensus_batch_body(prefix, frame)?;
                let mut blocks = Vec::with_capacity(batch.entries.len());
                for entry in batch.entries {
                    let compressed_len = entry.payload.len();
                    let decompressed = self.zstd.decompress(entry.payload)?;
                    let raw_len = decompressed.len();
                    let raw_bcs = Bytes::copy_from_slice(decompressed);
                    let block = SignedBlock::decode_bcs(raw_bcs)?;
                    blocks.push(ConsensusBlockEvent {
                        epoch: entry.epoch,
                        round: entry.round,
                        author: entry.author,
                        tx_count: entry.tx_count,
                        timestamp_ms: entry.timestamp_ms,
                        has_txs: (entry.flags & FLAG_HAS_TXS) != 0,
                        origin: entry.origin,
                        digest: entry.digest,
                        compressed_len,
                        raw_len,
                        block,
                    });
                }
                Ok(StreamEvent::ConsensusBatch(ConsensusBatchEvent {
                    batch_seq: batch.batch_seq,
                    emit_ms: batch.emit_ms,
                    blocks,
                }))
            }
            Channel::ExecutedTransactions => {
                let batch = decode_executed_tx_batch_body(prefix, frame)?;
                let mut transactions = Vec::with_capacity(batch.entries.len());
                for entry in batch.entries {
                    let compressed_len = entry.payload.len();
                    let decompressed = self.zstd.decompress(entry.payload)?;
                    let raw_len = decompressed.len();
                    let response = SubscribeTransactionsResponse::decode(decompressed)?;
                    transactions.push(ExecutedTxEvent {
                        checkpoint: entry.checkpoint,
                        watermark_checkpoint: entry.watermark_checkpoint,
                        event_count: entry.event_count,
                        has_events: (entry.flags & FLAG_HAS_EVENTS) != 0,
                        is_watermark_tick: (entry.flags & FLAG_WATERMARK_TICK) != 0,
                        origin: entry.origin,
                        digest: entry.digest,
                        compressed_len,
                        raw_len,
                        response,
                    });
                }
                Ok(StreamEvent::ExecutedTxBatch(ExecutedTxBatchEvent {
                    batch_seq: batch.batch_seq,
                    emit_ms: batch.emit_ms,
                    transactions,
                }))
            }
        }
    }

    /// Decode a JSON text WebSocket control frame (`subscribed`, `pong`, `error`) into a [`StreamEvent`].
    pub fn decode_text_frame(text: &str) -> Result<StreamEvent, StreamError> {
        let value: Value = serde_json::from_str(text).map_err(|e| {
            StreamError::Protocol(format!("invalid JSON control frame from server: {e}"))
        })?;
        let obj = value.as_object().ok_or_else(|| {
            StreamError::Protocol("server JSON control frame must be an object".into())
        })?;
        let op = obj.get("op").and_then(Value::as_str).ok_or_else(|| {
            StreamError::Protocol("server JSON control frame missing string \"op\"".into())
        })?;

        match op {
            "subscribed" => {
                let raw_channels = obj
                    .get("channels")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        StreamError::Protocol(
                            "\"subscribed\" frame missing array \"channels\"".into(),
                        )
                    })?;
                let mut channels = Vec::with_capacity(raw_channels.len());
                for ch in raw_channels {
                    let name = ch.as_str().ok_or_else(|| {
                        StreamError::Protocol(
                            "\"subscribed\" frame contains non-string channel entry".into(),
                        )
                    })?;
                    let parsed = Channel::from_wire_name(name).ok_or_else(|| {
                        StreamError::Protocol(format!(
                            "\"subscribed\" frame contains unknown channel \"{name}\""
                        ))
                    })?;
                    channels.push(parsed);
                }
                let compression = obj
                    .get("compression")
                    .and_then(Value::as_str)
                    .unwrap_or("zstd")
                    .to_owned();
                Ok(StreamEvent::Subscribed {
                    channels,
                    compression,
                })
            }
            "pong" => {
                let ts = obj
                    .get("ts")
                    .or_else(|| obj.get("id"))
                    .and_then(Value::as_u64);
                Ok(StreamEvent::Pong { ts })
            }
            "error" => {
                let code = obj
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or("UNKNOWN")
                    .to_owned();
                let message = obj
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                Ok(StreamEvent::ServerError { code, message })
            }
            other => Err(StreamError::Protocol(format!(
                "unknown server control op \"{other}\""
            ))),
        }
    }
}

#[inline]
fn read_u16_le(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}

#[inline]
fn read_u32_le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline]
fn read_u64_le(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        b[off],
        b[off + 1],
        b[off + 2],
        b[off + 3],
        b[off + 4],
        b[off + 5],
        b[off + 6],
        b[off + 7],
    ])
}
