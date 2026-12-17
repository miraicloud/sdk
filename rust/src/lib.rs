//! Official Rust SDK for [mirai.cloud](https://mirai.cloud).
//!
//! Provides a unified [`MiraiCloud`] platform client with modular chain and
//! product modules controlled via Cargo features:
//!
//! - `sui-stream` (enabled by default; also aliased by `sui`): unified
//!   4-channel Sui Mainnet WebSocket stream (`wss://api.mirai.cloud/v1/sui/mainnet/stream`)
//!   with mandatory `zstd` decompression, `sui-rpc` protobuf checkpoint & executed-transaction
//!   decoding, and BCS Mysticeti `SignedBlock` (`V1`/`V2`/`V3`) decoding.
//!
//! # Quick Start
//!
//! ```no_run
//! # #[cfg(feature = "sui-stream")]
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use miraicloud::MiraiCloud;
//! use miraicloud::sui::stream::{Channel, StreamEvent};
//!
//! let client = MiraiCloud::new(std::env::var("MIRAICLOUD_API_KEY")?);
//! let (mut stream, handle) = client
//!     .sui()
//!     .stream([
//!         Channel::ConsensusBlocks,
//!         Channel::ExecutedCheckpoints,
//!         Channel::CertifiedCheckpoints,
//!     ])
//!     .non_empty(true)
//!     .connect()
//!     .await?;
//!
//! while let Some(event) = stream.next().await {
//!     match event? {
//!         StreamEvent::ConsensusBatch(batch) => {
//!             println!("consensus batch #{} ({} blocks)", batch.batch_seq, batch.blocks.len());
//!         }
//!         StreamEvent::ExecutedCheckpoint(cp) => {
//!             println!("executed checkpoint #{}", cp.seq);
//!         }
//!         StreamEvent::CertifiedCheckpoint(cp) => {
//!             println!("certified checkpoint #{}", cp.seq);
//!         }
//!         _ => {}
//!     }
//! }
//!
//! let _ = handle.close().await;
//! # Ok(())
//! # }
//! ```

use std::fmt;

pub mod auth;
#[cfg(feature = "sui-stream")]
pub mod sui;

pub use auth::{ApiKey, DEFAULT_BASE_URL, DEFAULT_WS_BASE_URL, derive_ws_base_url};

/// Unified MiraiCloud platform client holding shared credentials and base endpoints.
#[derive(Clone)]
pub struct MiraiCloud {
    api_key: ApiKey,
    base_url: String,
    ws_base_url: String,
    ws_base_url_explicit: bool,
}

impl MiraiCloud {
    /// Create a new [`MiraiCloud`] client targeting production endpoints
    /// (`https://api.mirai.cloud` / `wss://api.mirai.cloud`).
    pub fn new(api_key: impl Into<ApiKey>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_owned(),
            ws_base_url: DEFAULT_WS_BASE_URL.to_owned(),
            ws_base_url_explicit: false,
        }
    }

    /// Override the HTTP(S) base URL.
    ///
    /// Unless [`Self::with_ws_base_url`] has been explicitly called, the
    /// WebSocket base URL is automatically derived via [`derive_ws_base_url`].
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        let trimmed = base_url.into().trim_end_matches('/').to_owned();
        if !self.ws_base_url_explicit {
            self.ws_base_url = derive_ws_base_url(&trimmed);
        }
        self.base_url = trimmed;
        self
    }

    /// Explicitly override the WebSocket base URL (e.g. `wss://api.mirai.cloud`
    /// or `ws://127.0.0.1:8787`).
    pub fn with_ws_base_url(mut self, ws_base_url: impl Into<String>) -> Self {
        self.ws_base_url = ws_base_url.into().trim_end_matches('/').to_owned();
        self.ws_base_url_explicit = true;
        self
    }

    /// Access the client's redacted [`ApiKey`].
    #[inline]
    pub fn api_key(&self) -> &ApiKey {
        &self.api_key
    }

    /// Configured HTTP(S) base URL (without trailing slash).
    #[inline]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Configured WebSocket base URL (without trailing slash).
    #[inline]
    pub fn ws_base_url(&self) -> &str {
        &self.ws_base_url
    }

    /// Access MiraiCloud's Sui product APIs (streaming, etc.).
    #[cfg(feature = "sui-stream")]
    #[inline]
    pub fn sui(&self) -> sui::SuiClient<'_> {
        sui::SuiClient::new(self)
    }
}

impl fmt::Debug for MiraiCloud {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MiraiCloud")
            .field("api_key", &self.api_key)
            .field("base_url", &self.base_url)
            .field("ws_base_url", &self.ws_base_url)
            .finish()
    }
}
