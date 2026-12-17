//! MiraiCloud Sui product modules.

pub mod stream;

use crate::MiraiCloud;
use stream::{Channel, SuiStreamBuilder};

/// Default WebSocket path for MiraiCloud's unified Sui Mainnet stream.
pub const DEFAULT_MAINNET_STREAM_PATH: &str = "/v1/sui/mainnet/stream";

/// Scoped handle for MiraiCloud Sui services, created via [`MiraiCloud::sui`].
#[derive(Debug, Clone, Copy)]
pub struct SuiClient<'a> {
    client: &'a MiraiCloud,
}

impl<'a> SuiClient<'a> {
    #[inline]
    pub(crate) fn new(client: &'a MiraiCloud) -> Self {
        Self { client }
    }

    /// Resolved WebSocket endpoint URL for this client (`{ws_base_url}/v1/sui/mainnet/stream`).
    pub fn stream_endpoint(&self) -> String {
        format!("{}{DEFAULT_MAINNET_STREAM_PATH}", self.client.ws_base_url())
    }

    /// Start building a unified Sui Mainnet live stream connection pre-populated
    /// with this client's API key, derived stream endpoint, and requested `channels`.
    pub fn stream(&self, channels: impl IntoIterator<Item = Channel>) -> SuiStreamBuilder {
        let config = stream::StreamConfig::new(self.client.api_key().expose_secret())
            .endpoint(self.stream_endpoint())
            .channels(channels);
        SuiStreamBuilder::from_config(config)
    }
}
