use miraicloud::{ApiKey, DEFAULT_BASE_URL, DEFAULT_WS_BASE_URL, MiraiCloud, derive_ws_base_url};

#[test]
fn api_key_debug_is_redacted() {
    let secret = "mc1_super_secret_token_98765";
    let key_from_str: ApiKey = secret.into();
    let key_from_string: ApiKey = secret.to_owned().into();

    assert_eq!(key_from_str, key_from_string);
    assert_eq!(key_from_str.expose_secret(), secret);
    assert!(!key_from_str.is_empty());

    let dbg = format!("{key_from_str:?}");
    assert_eq!(dbg, "<redacted>");
    assert!(!dbg.contains(secret));

    let client = MiraiCloud::new(secret);
    let client_dbg = format!("{client:?}");
    assert!(client_dbg.contains("<redacted>"));
    assert!(!client_dbg.contains(secret));
}

#[test]
fn derive_ws_base_url_handles_schemes_and_trailing_slashes() {
    assert_eq!(DEFAULT_BASE_URL, "https://api.mirai.cloud");
    assert_eq!(DEFAULT_WS_BASE_URL, "wss://api.mirai.cloud");

    assert_eq!(
        derive_ws_base_url("https://api.mirai.cloud"),
        "wss://api.mirai.cloud"
    );
    assert_eq!(
        derive_ws_base_url("https://api.mirai.cloud///"),
        "wss://api.mirai.cloud"
    );
    assert_eq!(
        derive_ws_base_url("http://127.0.0.1:8787/"),
        "ws://127.0.0.1:8787"
    );
    assert_eq!(
        derive_ws_base_url("HTTPS://staging.mirai.cloud/"),
        "wss://staging.mirai.cloud"
    );
    assert_eq!(
        derive_ws_base_url("wss://custom.mirai.cloud/"),
        "wss://custom.mirai.cloud"
    );
    assert_eq!(
        derive_ws_base_url("ws://localhost:9000/"),
        "ws://localhost:9000"
    );
}

#[test]
fn miraicloud_client_base_url_and_ws_override() {
    let default_client = MiraiCloud::new("mc1_abc");
    assert_eq!(default_client.base_url(), "https://api.mirai.cloud");
    assert_eq!(default_client.ws_base_url(), "wss://api.mirai.cloud");

    let local_client = MiraiCloud::new("mc1_local").with_base_url("http://127.0.0.1:8080/");
    assert_eq!(local_client.base_url(), "http://127.0.0.1:8080");
    assert_eq!(local_client.ws_base_url(), "ws://127.0.0.1:8080");

    let explicit_ws = MiraiCloud::new("mc1_explicit")
        .with_base_url("https://api.mirai.cloud/")
        .with_ws_base_url("wss://stream.mirai.cloud/");
    assert_eq!(explicit_ws.base_url(), "https://api.mirai.cloud");
    assert_eq!(explicit_ws.ws_base_url(), "wss://stream.mirai.cloud");

    // Calling with_base_url after with_ws_base_url preserves the explicit ws_base_url.
    let order_independent = MiraiCloud::new("mc1_order")
        .with_ws_base_url("wss://ws-only.mirai.cloud/")
        .with_base_url("https://http-only.mirai.cloud/");
    assert_eq!(order_independent.base_url(), "https://http-only.mirai.cloud");
    assert_eq!(
        order_independent.ws_base_url(),
        "wss://ws-only.mirai.cloud"
    );
}

#[cfg(feature = "sui-stream")]
#[test]
fn sui_stream_builder_inherits_platform_config_and_redacts_debug() {
    use std::time::Duration;

    use miraicloud::sui::stream::{Channel, ReconnectConfig};

    let secret = "mc1_builder_secret_42";
    let client = MiraiCloud::new(secret).with_base_url("https://staging.mirai.cloud/");
    assert_eq!(
        client.sui().stream_endpoint(),
        "wss://staging.mirai.cloud/v1/sui/mainnet/stream"
    );

    let builder = client
        .sui()
        .stream([
            Channel::ConsensusBlocks,
            Channel::ExecutedCheckpoints,
            Channel::ExecutedTransactions,
        ])
        .non_empty(true)
        .authors([0, 12, 0])
        .has_events(true)
        .reconnect(ReconnectConfig::disabled())
        .ping_interval(Some(Duration::from_secs(10)));

    let dbg = format!("{builder:?}");
    assert!(dbg.contains("<redacted>"));
    assert!(!dbg.contains(secret));

    let cfg = builder.into_config();
    assert_eq!(cfg.api_key, secret);
    assert_eq!(
        cfg.endpoint,
        "wss://staging.mirai.cloud/v1/sui/mainnet/stream"
    );
    assert_eq!(
        cfg.channels,
        vec![
            Channel::ConsensusBlocks,
            Channel::ExecutedCheckpoints,
            Channel::ExecutedTransactions,
        ]
    );
    assert!(cfg.non_empty);
    assert_eq!(cfg.authors, vec![0, 12]);
    assert!(cfg.has_events);
    assert!(!cfg.reconnect.enabled);
    assert_eq!(cfg.ping_interval, Some(Duration::from_secs(10)));
}
