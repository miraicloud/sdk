//! Shared authentication primitives and base URL helpers for the MiraiCloud Rust SDK.

use std::fmt;

/// Default production HTTP base URL for MiraiCloud APIs.
pub const DEFAULT_BASE_URL: &str = "https://api.mirai.cloud";

/// Default production WebSocket base URL for MiraiCloud streaming APIs.
pub const DEFAULT_WS_BASE_URL: &str = "wss://api.mirai.cloud";

/// Derive a WebSocket base URL (`wss://` / `ws://`) from an HTTP(S) or WS(S)
/// base URL, stripping any trailing slashes.
pub fn derive_ws_base_url(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    if let Some(rest) = strip_scheme_ignore_ascii_case(trimmed, "https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = strip_scheme_ignore_ascii_case(trimmed, "http://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_owned()
    }
}

fn strip_scheme_ignore_ascii_case<'a>(input: &'a str, scheme: &str) -> Option<&'a str> {
    let prefix = input.get(..scheme.len())?;
    if prefix.eq_ignore_ascii_case(scheme) {
        Some(&input[scheme.len()..])
    } else {
        None
    }
}

/// Cloneable MiraiCloud API key (`mc1_...`) whose [`fmt::Debug`] implementation
/// is always redacted (`"<redacted>"`) so secrets never leak in logs or errors.
#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl ApiKey {
    /// Wrap a raw API key string.
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    /// Explicitly access the raw API key string for outbound authorization headers.
    #[inline]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Returns `true` if the underlying API key string is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<String> for ApiKey {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ApiKey {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}
