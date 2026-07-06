//! End-to-end tests that boot the server on an ephemeral port and drive it over
//! real TCP / WebSocket connections.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use axon::{bootstrap, build_router, AuthConfig, Config, Principal, Scope};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

async fn start(config: Config) -> SocketAddr {
    let state = bootstrap(config);
    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    addr
}

async fn http_get(addr: SocketAddr, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = head.lines().next().unwrap_or("").to_string();
    (status, body.to_string())
}

async fn read_welcome(ws: &mut tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<TcpStream>,
>) -> String {
    loop {
        if let Some(Ok(Message::Text(t))) = ws.next().await {
            let v: serde_json::Value = serde_json::from_str(&t).unwrap();
            if v["topic"] == "session.welcome" {
                return v["payload"]["session_id"].as_str().unwrap().to_string();
            }
        }
    }
}

async fn read_topic(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
    topic: &str,
) -> serde_json::Value {
    loop {
        if let Some(Ok(Message::Text(t))) = ws.next().await {
            let v: serde_json::Value = serde_json::from_str(&t).unwrap();
            if v["topic"] == topic {
                return v;
            }
        }
    }
}

#[tokio::test]
async fn health_and_metrics_endpoints_work() {
    let addr = start(Config::default()).await;

    let (status, body) = http_get(addr, "/health").await;
    assert!(status.contains("200"), "health status: {status}");
    assert!(body.contains("\"status\":\"ok\""));

    let (status, body) = http_get(addr, "/metrics").await;
    assert!(status.contains("200"));
    assert!(body.contains("axon_connections_total"));
}

#[tokio::test]
async fn welcome_and_cross_session_routing() {
    let addr = start(Config::default()).await;
    let url = format!("ws://{addr}/ws");

    let (mut a, _) = connect_async(&url).await.unwrap();
    let (mut b, _) = connect_async(&url).await.unwrap();
    let _ida = read_welcome(&mut a).await;
    let _idb = read_welcome(&mut b).await;

    a.send(Message::Text(r#"{"topic":"chat.created","body":"hola"}"#.into()))
        .await
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(2), read_topic(&mut b, "chat.created"))
        .await
        .expect("b should receive the routed event");
    assert_eq!(got["payload"]["body"], "hola");
}

#[tokio::test]
async fn auth_rejects_without_token_and_accepts_with() {
    let mut cfg = Config::default();
    let mut tokens = HashMap::new();
    tokens.insert(
        "s3cret".to_string(),
        Principal::new("alice", "acme", [Scope::Publish]),
    );
    cfg.auth = AuthConfig::Tokens(tokens);
    let addr = start(cfg).await;

    // Missing token: the upgrade handshake must fail.
    assert!(connect_async(format!("ws://{addr}/ws")).await.is_err());

    // Correct token via query param: succeeds and we get a welcome.
    let (mut ws, _) = connect_async(format!("ws://{addr}/ws?token=s3cret"))
        .await
        .expect("authorized upgrade should succeed");
    let id = read_welcome(&mut ws).await;
    assert!(!id.is_empty());
}
