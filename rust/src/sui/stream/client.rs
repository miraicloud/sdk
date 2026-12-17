use std::pin::Pin;
use std::sync::Once;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_core::Stream;
use futures_util::{SinkExt, StreamExt};
use http::StatusCode;
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Map, Value, json};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use tracing::{debug, warn};

use super::config::{Channel, ReconnectConfig, StreamConfig, dedup_authors, dedup_channels};
use super::error::StreamError;
use super::event::StreamEvent;
use super::wire::FrameDecoder;

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Outbound event buffer capacity between the WebSocket driver task and [`SuiStream`].
const EVENT_CHANNEL_CAPACITY: usize = 256;
/// Control command buffer capacity between [`StreamHandle`] and the WebSocket driver task.
const CONTROL_CHANNEL_CAPACITY: usize = 64;
/// Maximum WebSocket frame/message size (64 MiB, safely above MiraiCloud's 32 MiB DO ceiling).
const WS_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

static RUSTLS_INIT: Once = Once::new();

#[allow(deprecated)]
fn ensure_rustls_provider() {
    RUSTLS_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct SubscriptionState {
    channels: Vec<Channel>,
    non_empty: bool,
    authors: Vec<u16>,
    has_events: bool,
}

impl SubscriptionState {
    fn from_config(config: &StreamConfig) -> Self {
        Self {
            channels: dedup_channels(config.channels.iter().copied()),
            non_empty: config.non_empty,
            authors: dedup_authors(config.authors.iter().copied()),
            has_events: config.has_events,
        }
    }

    fn apply_subscribe(
        &mut self,
        channels: Vec<Channel>,
        non_empty: Option<bool>,
        authors: Option<Vec<u16>>,
        has_events: Option<bool>,
    ) {
        self.channels = dedup_channels(channels);
        if let Some(ne) = non_empty {
            self.non_empty = ne;
        }
        if let Some(a) = authors {
            self.authors = dedup_authors(a);
        }
        if let Some(he) = has_events {
            self.has_events = he;
        }
    }

    fn apply_unsubscribe(&mut self, channels: Option<&[Channel]>) {
        match channels {
            None => self.channels.clear(),
            Some(remove) => {
                self.channels.retain(|c| !remove.contains(c));
            }
        }
    }
}

#[derive(Debug)]
enum ControlCommand {
    Subscribe {
        channels: Vec<Channel>,
        non_empty: Option<bool>,
        authors: Option<Vec<u16>>,
        has_events: Option<bool>,
    },
    Unsubscribe {
        channels: Option<Vec<Channel>>,
    },
    Ping {
        ts: u64,
    },
    Close,
}

impl ControlCommand {
    fn to_json_text(&self) -> Option<String> {
        match self {
            ControlCommand::Subscribe {
                channels,
                non_empty,
                authors,
                has_events,
            } => {
                let mut obj = Map::new();
                obj.insert("op".into(), Value::String("subscribe".into()));
                obj.insert(
                    "channels".into(),
                    Value::Array(
                        channels
                            .iter()
                            .map(|c| Value::String(c.as_str().into()))
                            .collect(),
                    ),
                );
                if let Some(ne) = non_empty {
                    obj.insert("non_empty".into(), Value::Bool(*ne));
                }
                if let Some(list) = authors {
                    if list.is_empty() {
                        obj.insert("authors".into(), Value::Null);
                    } else {
                        obj.insert(
                            "authors".into(),
                            Value::Array(list.iter().map(|&a| Value::from(a)).collect()),
                        );
                    }
                }
                if let Some(he) = has_events {
                    obj.insert("has_events".into(), Value::Bool(*he));
                }
                Some(Value::Object(obj).to_string())
            }
            ControlCommand::Unsubscribe { channels } => match channels {
                Some(list) => Some(
                    json!({
                        "op": "unsubscribe",
                        "channels": list.iter().map(|c| c.as_str()).collect::<Vec<_>>(),
                    })
                    .to_string(),
                ),
                None => Some(json!({ "op": "unsubscribe" }).to_string()),
            },
            ControlCommand::Ping { ts } => Some(json!({ "op": "ping", "id": ts }).to_string()),
            ControlCommand::Close => None,
        }
    }
}

/// Chainable builder returned by [`crate::sui::SuiClient::stream`], pre-populated
/// with the platform client's API key and derived stream endpoint.
#[derive(Debug, Clone)]
pub struct SuiStreamBuilder {
    config: StreamConfig,
}

impl SuiStreamBuilder {
    /// Wrap an existing [`StreamConfig`].
    pub fn from_config(config: StreamConfig) -> Self {
        Self { config }
    }

    /// Override the WebSocket endpoint URL.
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.config = self.config.endpoint(endpoint);
        self
    }

    /// Replace the initial subscribed channels (deduplicated, preserving order).
    pub fn channels(mut self, channels: impl IntoIterator<Item = Channel>) -> Self {
        self.config = self.config.channels(channels);
        self
    }

    /// Add a single channel to the initial subscription set.
    pub fn channel(mut self, channel: Channel) -> Self {
        self.config = self.config.channel(channel);
        self
    }

    /// Filter `consensus_blocks` to non-empty blocks (`tx_count > 0`).
    pub fn non_empty(mut self, non_empty: bool) -> Self {
        self.config = self.config.non_empty(non_empty);
        self
    }

    /// Filter `consensus_blocks` to blocks produced by the given validator authority indices.
    pub fn authors(mut self, authors: impl IntoIterator<Item = u16>) -> Self {
        self.config = self.config.authors(authors);
        self
    }

    /// Filter `executed_transactions` to transactions emitting at least one Move event (`?has_events=1`).
    pub fn has_events(mut self, has_events: bool) -> Self {
        self.config = self.config.has_events(has_events);
        self
    }

    /// Configure automatic reconnection behavior.
    pub fn reconnect(mut self, reconnect: ReconnectConfig) -> Self {
        self.config = self.config.reconnect(reconnect);
        self
    }

    /// Configure periodic keepalive ping interval (`None` disables automatic pings).
    pub fn ping_interval(mut self, interval: Option<Duration>) -> Self {
        self.config = self.config.ping_interval(interval);
        self
    }

    /// Set the maximum allowed decompressed payload size in bytes.
    pub fn max_decompressed_bytes(mut self, max_bytes: usize) -> Self {
        self.config = self.config.max_decompressed_bytes(max_bytes);
        self
    }

    /// Inspect the underlying [`StreamConfig`].
    #[inline]
    pub fn config(&self) -> &StreamConfig {
        &self.config
    }

    /// Consume the builder and return the underlying [`StreamConfig`].
    #[inline]
    pub fn into_config(self) -> StreamConfig {
        self.config
    }

    /// Connect to the MiraiCloud unified Sui stream and return the async
    /// [`SuiStream`] paired with a cloneable [`StreamHandle`].
    pub async fn connect(self) -> Result<(SuiStream, StreamHandle), StreamError> {
        SuiStreamClient::connect(self.config).await
    }
}

/// Entry point for establishing a MiraiCloud unified Sui stream connection.
pub struct SuiStreamClient;

impl SuiStreamClient {
    /// Validate `config`, perform the initial authenticated WebSocket handshake, and return
    /// an async [`SuiStream`] paired with a cloneable [`StreamHandle`] for live control.
    pub async fn connect(config: StreamConfig) -> Result<(SuiStream, StreamHandle), StreamError> {
        config.validate()?;
        ensure_rustls_provider();

        let state = SubscriptionState::from_config(&config);
        let ws = open_ws(&config, &state).await?;

        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let (cmd_tx, cmd_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);

        tokio::spawn(run_driver(config, state, ws, cmd_rx, event_tx));

        Ok((SuiStream { rx: event_rx }, StreamHandle { tx: cmd_tx }))
    }
}

/// Async stream of decoded [`StreamEvent`] items from MiraiCloud's unified Sui stream.
///
/// Implements [`futures_core::Stream`] and [`Unpin`]. Dropping `SuiStream` cleanly shuts down
/// the background WebSocket connection.
pub struct SuiStream {
    rx: mpsc::Receiver<Result<StreamEvent, StreamError>>,
}

impl SuiStream {
    /// Await the next decoded [`StreamEvent`] (or terminal error) without requiring `StreamExt`.
    pub async fn next(&mut self) -> Option<Result<StreamEvent, StreamError>> {
        self.rx.recv().await
    }
}

impl Stream for SuiStream {
    type Item = Result<StreamEvent, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Cloneable control handle for sending live `subscribe`, `unsubscribe`, `ping`, and `close`
/// commands over an active [`SuiStream`] session.
#[derive(Clone)]
pub struct StreamHandle {
    tx: mpsc::Sender<ControlCommand>,
}

impl StreamHandle {
    /// Replace the active channel subscription set (preserving existing channel filters).
    pub async fn subscribe(
        &self,
        channels: impl IntoIterator<Item = Channel>,
    ) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Subscribe {
                channels: dedup_channels(channels),
                non_empty: None,
                authors: None,
                has_events: None,
            })
            .await
            .map_err(|_| StreamError::Closed)
    }

    /// Replace the active channel subscription set and optionally update `consensus_blocks`
    /// (`non_empty`, `authors`) and `executed_transactions` (`has_events`) filters.
    ///
    /// Pass `authors: Some(vec![])` to clear a previously set validator author allowlist
    /// (serialized on the wire as `"authors": null`), or `None` to leave any filter unchanged.
    pub async fn subscribe_with_filters(
        &self,
        channels: impl IntoIterator<Item = Channel>,
        non_empty: Option<bool>,
        authors: Option<Vec<u16>>,
        has_events: Option<bool>,
    ) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Subscribe {
                channels: dedup_channels(channels),
                non_empty,
                authors: authors.map(dedup_authors),
                has_events,
            })
            .await
            .map_err(|_| StreamError::Closed)
    }

    /// Unsubscribe from one or more channels.
    pub async fn unsubscribe(
        &self,
        channels: impl IntoIterator<Item = Channel>,
    ) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Unsubscribe {
                channels: Some(dedup_channels(channels)),
            })
            .await
            .map_err(|_| StreamError::Closed)
    }

    /// Unsubscribe from all currently active channels while keeping the WebSocket open.
    pub async fn unsubscribe_all(&self) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Unsubscribe { channels: None })
            .await
            .map_err(|_| StreamError::Closed)
    }

    /// Send a JSON `{"op":"ping","id":<unix_ms>}` keepalive message.
    pub async fn ping(&self) -> Result<(), StreamError> {
        self.ping_with_ts(now_unix_ms()).await
    }

    /// Send a JSON `{"op":"ping","id":ts}` message with an explicit caller-supplied timestamp/ID.
    pub async fn ping_with_ts(&self, ts: u64) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Ping { ts })
            .await
            .map_err(|_| StreamError::Closed)
    }

    /// Gracefully close the WebSocket stream and disable further reconnection attempts.
    pub async fn close(&self) -> Result<(), StreamError> {
        self.tx
            .send(ControlCommand::Close)
            .await
            .map_err(|_| StreamError::Closed)
    }
}

async fn open_ws(
    config: &StreamConfig,
    state: &SubscriptionState,
) -> Result<WsStream, StreamError> {
    let url = config.build_ws_url(
        &state.channels,
        state.non_empty,
        &state.authors,
        state.has_events,
    )?;
    let mut request = url.as_str().into_client_request()?;

    let auth_header = HeaderValue::from_str(&format!("Bearer {}", config.api_key)).map_err(|e| {
        StreamError::InvalidConfig(format!("api_key contains invalid HTTP header bytes: {e}"))
    })?;
    request.headers_mut().insert(AUTHORIZATION, auth_header);

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(WS_MAX_MESSAGE_BYTES);
    ws_cfg.max_frame_size = Some(WS_MAX_MESSAGE_BYTES);

    match connect_async_with_config(request, Some(ws_cfg), true).await {
        Ok((ws, _response)) => Ok(ws),
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
            let status = resp.status();
            let body = resp
                .body()
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            let detail = if body.is_empty() {
                format!("HTTP {status}")
            } else {
                format!("HTTP {status}: {body}")
            };
            if matches!(
                status,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
            ) {
                Err(StreamError::Auth(detail))
            } else {
                Err(StreamError::Connect(detail))
            }
        }
        Err(err) => Err(StreamError::Connect(err.to_string())),
    }
}

enum SessionExit {
    UserClosed,
    ReceiverDropped,
    Fatal(StreamError),
    Disconnected(Option<StreamError>),
}

async fn run_driver(
    config: StreamConfig,
    mut state: SubscriptionState,
    initial_ws: WsStream,
    mut cmd_rx: mpsc::Receiver<ControlCommand>,
    event_tx: mpsc::Sender<Result<StreamEvent, StreamError>>,
) {
    let mut decoder = FrameDecoder::new(config.max_decompressed_bytes);
    let mut current_ws = Some(initial_ws);
    let mut reconnect_attempt: u32 = 0;
    let mut handle_alive = true;

    loop {
        let ws = match current_ws.take() {
            Some(ws) => ws,
            None => {
                if !config.reconnect.enabled {
                    return;
                }
                reconnect_attempt = reconnect_attempt.saturating_add(1);
                if let Some(max) = config.reconnect.max_attempts
                    && reconnect_attempt > max
                {
                    let _ = event_tx
                        .send(Err(StreamError::Connect(format!(
                            "exhausted {max} reconnect attempt(s)"
                        ))))
                        .await;
                    return;
                }

                let delay = config.reconnect.delay_for_attempt(reconnect_attempt);
                debug!(
                    attempt = reconnect_attempt,
                    delay_ms = delay.as_millis() as u64,
                    "scheduling MiraiCloud Sui stream reconnect"
                );

                // Wait out backoff while still accepting Close or subscription state updates.
                let sleep = tokio::time::sleep(delay);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        biased;
                        _ = event_tx.closed() => return,
                        cmd = cmd_rx.recv(), if handle_alive => {
                            match cmd {
                                Some(ControlCommand::Close) => return,
                                None => {
                                    handle_alive = false;
                                }
                                Some(ControlCommand::Subscribe { channels, non_empty, authors, has_events }) => {
                                    state.apply_subscribe(channels, non_empty, authors, has_events);
                                }
                                Some(ControlCommand::Unsubscribe { channels }) => {
                                    state.apply_unsubscribe(channels.as_deref());
                                }
                                Some(ControlCommand::Ping { .. }) => {}
                            }
                        }
                        () = &mut sleep => break,
                    }
                }

                match open_ws(&config, &state).await {
                    Ok(ws) => {
                        reconnect_attempt = 0;
                        ws
                    }
                    Err(StreamError::Auth(msg)) => {
                        let _ = event_tx.send(Err(StreamError::Auth(msg))).await;
                        return;
                    }
                    Err(err) => {
                        warn!(attempt = reconnect_attempt, error = %err, "reconnect attempt failed");
                        continue;
                    }
                }
            }
        };

        let exit = run_session(
            ws,
            &config,
            &mut state,
            &mut decoder,
            &mut cmd_rx,
            &mut handle_alive,
            &event_tx,
        )
        .await;

        match exit {
            SessionExit::UserClosed | SessionExit::ReceiverDropped => return,
            SessionExit::Fatal(err) => {
                let _ = event_tx.send(Err(err)).await;
                return;
            }
            SessionExit::Disconnected(err) => {
                if !config.reconnect.enabled {
                    if let Some(e) = err {
                        let _ = event_tx.send(Err(e)).await;
                    }
                    return;
                }
                if let Some(e) = &err {
                    warn!(error = %e, "Sui stream disconnected; will reconnect");
                } else {
                    debug!("Sui stream closed by peer; will reconnect");
                }
                // Loop around to reconnect with backoff and latest `state`.
            }
        }
    }
}

async fn run_session(
    mut ws: WsStream,
    config: &StreamConfig,
    state: &mut SubscriptionState,
    decoder: &mut FrameDecoder,
    cmd_rx: &mut mpsc::Receiver<ControlCommand>,
    handle_alive: &mut bool,
    event_tx: &mpsc::Sender<Result<StreamEvent, StreamError>>,
) -> SessionExit {
    let mut ping_interval = config.ping_interval.map(|dur| {
        let mut iv = tokio::time::interval_at(Instant::now() + dur, dur);
        iv.set_missed_tick_behavior(MissedTickBehavior::Delay);
        iv
    });

    loop {
        tokio::select! {
            biased;
            _ = event_tx.closed() => {
                let _ = ws.close(None).await;
                return SessionExit::ReceiverDropped;
            }
            cmd = cmd_rx.recv(), if *handle_alive => {
                match cmd {
                    Some(ControlCommand::Close) => {
                        let _ = ws.close(None).await;
                        return SessionExit::UserClosed;
                    }
                    None => {
                        *handle_alive = false;
                    }
                    Some(cmd) => {
                        let wire_text = cmd.to_json_text();
                        match cmd {
                            ControlCommand::Subscribe { channels, non_empty, authors, has_events } => {
                                state.apply_subscribe(channels, non_empty, authors, has_events);
                            }
                            ControlCommand::Unsubscribe { channels } => {
                                state.apply_unsubscribe(channels.as_deref());
                            }
                            ControlCommand::Ping { .. } | ControlCommand::Close => {}
                        }
                        if let Some(text) = wire_text
                            && let Err(err) = ws.send(Message::Text(text.into())).await
                        {
                            return SessionExit::Disconnected(Some(StreamError::from(err)));
                        }
                    }
                }
            }
            _ = next_ping_tick(&mut ping_interval) => {
                let payload = json!({ "op": "ping", "id": now_unix_ms() }).to_string();
                if let Err(err) = ws.send(Message::Text(payload.into())).await {
                    return SessionExit::Disconnected(Some(StreamError::from(err)));
                }
            }
            msg = ws.next() => {
                if let Some(exit) = handle_ws_message(msg, &mut ws, decoder, event_tx).await {
                    return exit;
                }
            }
        }
    }
}

async fn next_ping_tick(interval: &mut Option<tokio::time::Interval>) {
    match interval {
        Some(iv) => {
            iv.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn handle_ws_message(
    msg: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ws: &mut WsStream,
    decoder: &mut FrameDecoder,
    event_tx: &mpsc::Sender<Result<StreamEvent, StreamError>>,
) -> Option<SessionExit> {
    match msg {
        Some(Ok(Message::Binary(bytes))) => match decoder.decode_binary_frame(&bytes) {
            Ok(event) => {
                if event_tx.send(Ok(event)).await.is_err() {
                    return Some(SessionExit::ReceiverDropped);
                }
                None
            }
            Err(err) => {
                if event_tx.send(Err(err)).await.is_err() {
                    return Some(SessionExit::ReceiverDropped);
                }
                None
            }
        },
        Some(Ok(Message::Text(text))) => match FrameDecoder::decode_text_frame(&text) {
            Ok(event) => {
                if event_tx.send(Ok(event)).await.is_err() {
                    return Some(SessionExit::ReceiverDropped);
                }
                None
            }
            Err(err) => {
                if event_tx.send(Err(err)).await.is_err() {
                    return Some(SessionExit::ReceiverDropped);
                }
                None
            }
        },
        Some(Ok(Message::Ping(payload))) => {
            if let Err(err) = ws.send(Message::Pong(payload)).await {
                return Some(SessionExit::Disconnected(Some(StreamError::from(err))));
            }
            None
        }
        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => None,
        Some(Ok(Message::Close(frame))) => {
            if let Some(cf) = frame {
                let code: u16 = cf.code.into();
                if matches!(code, 4401 | 4403 | 4429) {
                    return Some(SessionExit::Fatal(StreamError::Auth(format!(
                        "server closed stream with terminal code {code}: {}",
                        cf.reason
                    ))));
                }
            }
            Some(SessionExit::Disconnected(None))
        }
        Some(Err(err)) => Some(SessionExit::Disconnected(Some(StreamError::from(err)))),
        None => Some(SessionExit::Disconnected(None)),
    }
}
