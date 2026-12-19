use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use url::Url;

use super::error::StreamError;

/// Default MiraiCloud unified Sui mainnet WebSocket stream endpoint.
pub const DEFAULT_ENDPOINT: &str = "wss://api.mirai.cloud/v1/sui/mainnet/stream";

/// Default upper bound for a single zstd-decompressed frame payload (64 MiB).
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Default periodic keepalive ping interval.
pub const DEFAULT_PING_INTERVAL: Duration = Duration::from_secs(20);

/// Channel names multiplexed over MiraiCloud's unified Sui stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Channel {
    /// Certified (finalized) Sui checkpoints (`"certified_checkpoints"`).
    CertifiedCheckpoints = 0,
    /// Fast-path executed Sui checkpoints (`"executed_checkpoints"`).
    ExecutedCheckpoints = 1,
    /// Raw Mysticeti consensus blocks (`"consensus_blocks"`).
    ConsensusBlocks = 2,
    /// Executed Sui transactions (`"executed_transactions"`).
    ExecutedTransactions = 3,
}

impl Channel {
    /// All supported channels in canonical wire order.
    pub const ALL: [Channel; 4] = [
        Channel::CertifiedCheckpoints,
        Channel::ExecutedCheckpoints,
        Channel::ConsensusBlocks,
        Channel::ExecutedTransactions,
    ];

    /// Exact ASCII wire name used in URL query parameters and binary prefixes.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Channel::CertifiedCheckpoints => "certified_checkpoints",
            Channel::ExecutedCheckpoints => "executed_checkpoints",
            Channel::ConsensusBlocks => "consensus_blocks",
            Channel::ExecutedTransactions => "executed_transactions",
        }
    }

    /// Parse a channel from its exact ASCII wire name.
    #[inline]
    pub fn from_wire_name(name: &str) -> Option<Self> {
        match name {
            "certified_checkpoints" => Some(Channel::CertifiedCheckpoints),
            "executed_checkpoints" => Some(Channel::ExecutedCheckpoints),
            "consensus_blocks" => Some(Channel::ConsensusBlocks),
            "executed_transactions" => Some(Channel::ExecutedTransactions),
            _ => None,
        }
    }

    /// Parse a channel from its exact ASCII wire bytes.
    #[inline]
    pub fn from_wire_bytes(bytes: &[u8]) -> Option<Self> {
        match bytes {
            b"certified_checkpoints" => Some(Channel::CertifiedCheckpoints),
            b"executed_checkpoints" => Some(Channel::ExecutedCheckpoints),
            b"consensus_blocks" => Some(Channel::ConsensusBlocks),
            b"executed_transactions" => Some(Channel::ExecutedTransactions),
            _ => None,
        }
    }
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Channel {
    type Err = StreamError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_wire_name(s.trim()).ok_or_else(|| {
            StreamError::InvalidConfig(format!(
                "unknown channel \"{s}\" (expected certified_checkpoints, executed_checkpoints, consensus_blocks, or executed_transactions)"
            ))
        })
    }
}

/// Capped exponential backoff reconnection policy.
#[derive(Debug, Clone, PartialEq)]
pub struct ReconnectConfig {
    /// Whether to automatically reconnect and re-subscribe after transient drops.
    pub enabled: bool,
    /// Initial backoff delay before the first reconnect attempt.
    pub initial_delay: Duration,
    /// Maximum capped backoff delay between attempts.
    pub max_delay: Duration,
    /// Exponential backoff multiplier (must be >= 1.0).
    pub multiplier: f64,
    /// Maximum number of consecutive reconnect attempts (`None` = unlimited).
    pub max_attempts: Option<u32>,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            initial_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(15),
            multiplier: 2.0,
            max_attempts: None,
        }
    }
}

impl ReconnectConfig {
    /// Disable automatic reconnection.
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// Enable or disable automatic reconnection.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Set the initial reconnect delay.
    pub fn initial_delay(mut self, delay: Duration) -> Self {
        self.initial_delay = delay;
        self
    }

    /// Set the maximum capped reconnect delay.
    pub fn max_delay(mut self, delay: Duration) -> Self {
        self.max_delay = delay;
        self
    }

    /// Set the exponential multiplier (must be >= 1.0).
    pub fn multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Cap consecutive reconnect attempts (`None` = retry indefinitely).
    pub fn max_attempts(mut self, max_attempts: Option<u32>) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Compute the deterministic base delay for 1-indexed `attempt` (capped at `max_delay`).
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let exp = attempt.saturating_sub(1).min(30) as i32;
        let factor = self.multiplier.powi(exp);
        let secs = self.initial_delay.as_secs_f64() * factor;
        let max_secs = self.max_delay.as_secs_f64();
        if !secs.is_finite() || secs >= max_secs {
            self.max_delay
        } else {
            Duration::from_secs_f64(secs)
        }
    }

    pub(crate) fn validate(&self) -> Result<(), StreamError> {
        if !self.enabled {
            return Ok(());
        }
        if self.initial_delay.is_zero() {
            return Err(StreamError::InvalidConfig(
                "reconnect.initial_delay must be greater than zero".into(),
            ));
        }
        if self.max_delay < self.initial_delay {
            return Err(StreamError::InvalidConfig(
                "reconnect.max_delay must be >= reconnect.initial_delay".into(),
            ));
        }
        if !self.multiplier.is_finite() || self.multiplier < 1.0 {
            return Err(StreamError::InvalidConfig(
                "reconnect.multiplier must be a finite number >= 1.0".into(),
            ));
        }
        Ok(())
    }
}

/// Configuration for [`super::SuiStreamClient::connect`].
#[derive(Clone)]
pub struct StreamConfig {
    /// MiraiCloud API key (sent via `Authorization: Bearer <api_key>`).
    pub api_key: String,
    /// WebSocket stream URL (defaults to [`DEFAULT_ENDPOINT`]).
    pub endpoint: String,
    /// Initial channels to subscribe to on connect (may be empty if subscribing dynamically later).
    pub channels: Vec<Channel>,
    /// For `consensus_blocks`: deliver only blocks containing at least one transaction (`?non_empty=1`).
    pub non_empty: bool,
    /// For `consensus_blocks`: optional validator authority index allowlist (`?authors=0,12`).
    pub authors: Vec<u16>,
    /// For `executed_transactions`: deliver only transactions emitting at least one Move event
    /// (plus watermark ticks) (`?has_events=1`).
    pub has_events: bool,
    /// Automatic reconnection & re-subscription policy (enabled by default).
    pub reconnect: ReconnectConfig,
    /// Optional periodic client binary keepalive ping interval (defaults to 20s).
    pub ping_interval: Option<Duration>,
    /// Upper bound on a single zstd-decompressed frame payload (defaults to 64 MiB).
    pub max_decompressed_bytes: usize,
}

impl StreamConfig {
    /// Start building a [`StreamConfig`] with the given API key and production defaults.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            endpoint: DEFAULT_ENDPOINT.to_owned(),
            channels: Vec::new(),
            non_empty: false,
            authors: Vec::new(),
            has_events: false,
            reconnect: ReconnectConfig::default(),
            ping_interval: Some(DEFAULT_PING_INTERVAL),
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
        }
    }

    /// Create an explicit [`StreamConfigBuilder`].
    pub fn builder() -> StreamConfigBuilder {
        StreamConfigBuilder::default()
    }

    /// Override the WebSocket endpoint URL.
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// Set the initial subscribed channels (deduplicated, preserving order).
    pub fn channels(mut self, channels: impl IntoIterator<Item = Channel>) -> Self {
        self.channels = dedup_channels(channels);
        self
    }

    /// Add a single channel to the initial subscription set.
    pub fn channel(mut self, channel: Channel) -> Self {
        if !self.channels.contains(&channel) {
            self.channels.push(channel);
        }
        self
    }

    /// Filter `consensus_blocks` to non-empty blocks (`tx_count > 0`).
    pub fn non_empty(mut self, non_empty: bool) -> Self {
        self.non_empty = non_empty;
        self
    }

    /// Filter `consensus_blocks` to blocks produced by the given validator authority indices.
    pub fn authors(mut self, authors: impl IntoIterator<Item = u16>) -> Self {
        self.authors = dedup_authors(authors);
        self
    }

    /// Filter `executed_transactions` to transactions emitting at least one Move event (`?has_events=1`).
    pub fn has_events(mut self, has_events: bool) -> Self {
        self.has_events = has_events;
        self
    }

    /// Configure automatic reconnection behavior.
    pub fn reconnect(mut self, reconnect: ReconnectConfig) -> Self {
        self.reconnect = reconnect;
        self
    }

    /// Configure periodic keepalive ping interval (`None` disables automatic pings).
    pub fn ping_interval(mut self, interval: Option<Duration>) -> Self {
        self.ping_interval = interval;
        self
    }

    /// Set the maximum allowed decompressed payload size in bytes.
    pub fn max_decompressed_bytes(mut self, max_bytes: usize) -> Self {
        self.max_decompressed_bytes = max_bytes;
        self
    }

    /// Validate configuration parameters prior to connecting.
    pub fn validate(&self) -> Result<(), StreamError> {
        if self.api_key.trim().is_empty() {
            return Err(StreamError::InvalidConfig(
                "api_key must not be empty".into(),
            ));
        }
        let parsed = Url::parse(&self.endpoint).map_err(|e| {
            StreamError::InvalidConfig(format!("invalid endpoint URL \"{}\": {e}", self.endpoint))
        })?;
        match parsed.scheme() {
            "ws" | "wss" => {}
            other => {
                return Err(StreamError::InvalidConfig(format!(
                    "endpoint scheme must be ws or wss, got \"{other}\""
                )));
            }
        }
        if parsed.host_str().is_none() {
            return Err(StreamError::InvalidConfig(
                "endpoint URL must include a host".into(),
            ));
        }
        if let Some(interval) = self.ping_interval
            && interval.is_zero()
        {
            return Err(StreamError::InvalidConfig(
                "ping_interval must be greater than zero when set".into(),
            ));
        }
        if self.max_decompressed_bytes < 1024 {
            return Err(StreamError::InvalidConfig(
                "max_decompressed_bytes must be at least 1024 bytes".into(),
            ));
        }
        self.reconnect.validate()?;
        Ok(())
    }

    /// Build the WebSocket handshake URL with subscription query parameters applied.
    pub(crate) fn build_ws_url(
        &self,
        channels: &[Channel],
        non_empty: bool,
        authors: &[u16],
        has_events: bool,
    ) -> Result<Url, StreamError> {
        let mut url = Url::parse(&self.endpoint).map_err(|e| {
            StreamError::InvalidConfig(format!("invalid endpoint URL \"{}\": {e}", self.endpoint))
        })?;

        // Preserve any non-subscription query parameters on the configured endpoint.
        let preserved: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(k, _)| {
                k != "channels" && k != "non_empty" && k != "authors" && k != "has_events"
            })
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();

        {
            let mut pairs = url.query_pairs_mut();
            pairs.clear();
            for (k, v) in preserved {
                pairs.append_pair(&k, &v);
            }
            if !channels.is_empty() {
                let joined = channels
                    .iter()
                    .map(|c| c.as_str())
                    .collect::<Vec<_>>()
                    .join(",");
                pairs.append_pair("channels", &joined);
            }
            if non_empty {
                pairs.append_pair("non_empty", "1");
            }
            if !authors.is_empty() {
                let joined = authors
                    .iter()
                    .map(u16::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                pairs.append_pair("authors", &joined);
            }
            if has_events {
                pairs.append_pair("has_events", "1");
            }
        }

        if url.query() == Some("") {
            url.set_query(None);
        }
        Ok(url)
    }
}

impl fmt::Debug for StreamConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamConfig")
            .field("api_key", &"<redacted>")
            .field("endpoint", &self.endpoint)
            .field("channels", &self.channels)
            .field("non_empty", &self.non_empty)
            .field("authors", &self.authors)
            .field("has_events", &self.has_events)
            .field("reconnect", &self.reconnect)
            .field("ping_interval", &self.ping_interval)
            .field("max_decompressed_bytes", &self.max_decompressed_bytes)
            .finish()
    }
}

/// Builder for [`StreamConfig`].
#[derive(Clone)]
pub struct StreamConfigBuilder {
    api_key: Option<String>,
    endpoint: String,
    channels: Vec<Channel>,
    non_empty: bool,
    authors: Vec<u16>,
    has_events: bool,
    reconnect: ReconnectConfig,
    ping_interval: Option<Duration>,
    max_decompressed_bytes: usize,
}

impl Default for StreamConfigBuilder {
    fn default() -> Self {
        Self {
            api_key: None,
            endpoint: DEFAULT_ENDPOINT.to_owned(),
            channels: Vec::new(),
            non_empty: false,
            authors: Vec::new(),
            has_events: false,
            reconnect: ReconnectConfig::default(),
            ping_interval: Some(DEFAULT_PING_INTERVAL),
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
        }
    }
}

impl StreamConfigBuilder {
    /// Set the MiraiCloud API key (required).
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Override the WebSocket endpoint URL (defaults to [`DEFAULT_ENDPOINT`]).
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// Set the initial subscribed channels.
    pub fn channels(mut self, channels: impl IntoIterator<Item = Channel>) -> Self {
        self.channels = dedup_channels(channels);
        self
    }

    /// Add a single channel to the initial subscription set.
    pub fn channel(mut self, channel: Channel) -> Self {
        if !self.channels.contains(&channel) {
            self.channels.push(channel);
        }
        self
    }

    /// Filter `consensus_blocks` to non-empty blocks (`tx_count > 0`).
    pub fn non_empty(mut self, non_empty: bool) -> Self {
        self.non_empty = non_empty;
        self
    }

    /// Filter `consensus_blocks` to specific validator authority indices.
    pub fn authors(mut self, authors: impl IntoIterator<Item = u16>) -> Self {
        self.authors = dedup_authors(authors);
        self
    }

    /// Filter `executed_transactions` to transactions emitting at least one Move event (`?has_events=1`).
    pub fn has_events(mut self, has_events: bool) -> Self {
        self.has_events = has_events;
        self
    }

    /// Set the reconnection policy.
    pub fn reconnect(mut self, reconnect: ReconnectConfig) -> Self {
        self.reconnect = reconnect;
        self
    }

    /// Set the periodic keepalive ping interval (`None` disables automatic pings).
    pub fn ping_interval(mut self, ping_interval: Option<Duration>) -> Self {
        self.ping_interval = ping_interval;
        self
    }

    /// Set the maximum decompressed frame payload size in bytes.
    pub fn max_decompressed_bytes(mut self, max_bytes: usize) -> Self {
        self.max_decompressed_bytes = max_bytes;
        self
    }

    /// Validate and construct [`StreamConfig`].
    pub fn build(self) -> Result<StreamConfig, StreamError> {
        let api_key = self
            .api_key
            .ok_or_else(|| StreamError::InvalidConfig("api_key is required".into()))?;
        let config = StreamConfig {
            api_key,
            endpoint: self.endpoint,
            channels: self.channels,
            non_empty: self.non_empty,
            authors: self.authors,
            has_events: self.has_events,
            reconnect: self.reconnect,
            ping_interval: self.ping_interval,
            max_decompressed_bytes: self.max_decompressed_bytes,
        };
        config.validate()?;
        Ok(config)
    }
}

impl fmt::Debug for StreamConfigBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted_key = self.api_key.as_ref().map(|_| "<redacted>");
        f.debug_struct("StreamConfigBuilder")
            .field("api_key", &redacted_key)
            .field("endpoint", &self.endpoint)
            .field("channels", &self.channels)
            .field("non_empty", &self.non_empty)
            .field("authors", &self.authors)
            .field("has_events", &self.has_events)
            .field("reconnect", &self.reconnect)
            .field("ping_interval", &self.ping_interval)
            .field("max_decompressed_bytes", &self.max_decompressed_bytes)
            .finish()
    }
}

pub(crate) fn dedup_channels(channels: impl IntoIterator<Item = Channel>) -> Vec<Channel> {
    let mut out = Vec::new();
    for ch in channels {
        if !out.contains(&ch) {
            out.push(ch);
        }
    }
    out
}

pub(crate) fn dedup_authors(authors: impl IntoIterator<Item = u16>) -> Vec<u16> {
    let mut out = Vec::new();
    for author in authors {
        if !out.contains(&author) {
            out.push(author);
        }
    }
    out
}
