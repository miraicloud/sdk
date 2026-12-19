use thiserror::Error;

/// Errors returned by the MiraiCloud Sui Stream client, frame decoders, and control handles.
#[derive(Debug, Error)]
pub enum StreamError {
    /// Failed to establish a TCP/TLS/WebSocket connection or reconnect attempts were exhausted.
    #[error("connection error: {0}")]
    Connect(String),

    /// Underlying WebSocket transport error.
    #[error("websocket error: {0}")]
    WebSocket(#[from] Box<tokio_tungstenite::tungstenite::Error>),

    /// Wire framing or binary control protocol violation.
    #[error("protocol error: {0}")]
    Protocol(String),

    /// Zstd decompression error (including missing zstd flag/magic or exceeding max payload limit).
    #[error("zstd decompression error: {0}")]
    Decompress(String),

    /// Protobuf decoding error for `SubscribeCheckpointsResponse` or `SubscribeTransactionsResponse`.
    #[error("protobuf decode error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),

    /// BCS decoding error for Mysticeti consensus `SignedBlock`.
    #[error("BCS decode error: {0}")]
    BcsDecode(String),

    /// The stream or control handle has been closed.
    #[error("stream closed")]
    Closed,

    /// Authentication or authorization failure (e.g. HTTP 401/403 or auth close code).
    #[error("authentication error: {0}")]
    Auth(String),

    /// Invalid client configuration provided to [`super::StreamConfig`].
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
}

impl From<tokio_tungstenite::tungstenite::Error> for StreamError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(err))
    }
}
