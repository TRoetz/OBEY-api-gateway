//! Integration tests for the F-001 DNS-rebinding defense: in `LoopbackOpen`
//! mode (loopback bind + no admin credentials — the default desktop posture)
//! the admin panel refuses requests whose `Host` header is not machine-local.
//!
//! A browser page that DNS-rebounds its own domain to 127.0.0.1 arrives
//! exactly as the refused case: a loopback connection carrying the rebinding
//! domain as `Host`, served same-origin with no CORS restriction. Legitimate
//! loopback clients (browser, tray, CLI tools) always address the gateway as
//! 127.0.0.0/8, `localhost` or `[::1]`.

use ai_gateway::config::{Config, EnforcementMode};
use ai_gateway::gateway::GatewayServer;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use crate::common;

async fn build_app(temp: &tempfile::TempDir) -> axum::Router {
    let mut config: Config = serde_yaml::from_str(
        "server:\n  host: 127.0.0.1\n  port: 8080\nproviders:\n  - name: p\n    type: openai\n    base_url: http://localhost\n    timeout_seconds: 30\nmodel_groups:\n  - name: g\n    models:\n      - provider: p\n        model: gpt-4o\n",
    )
    .unwrap();
    config.logging.database_path =
        temp.path().join("logs.db").to_string_lossy().into_owned();
    config.virtual_keys.database_path =
        temp.path().join("keys.db").to_string_lossy().into_owned();
    config.virtual_keys.enforcement = EnforcementMode::Disabled;
    common::isolate_databases(&mut config);
    let server = GatewayServer::new(config, None).await.unwrap();
    server.build_router()
}

#[tokio::test]
async fn loopback_open_admin_accepts_machine_local_hosts() {
    let temp = tempfile::tempdir().unwrap();
    let app = build_app(&temp).await;

    for host in ["127.0.0.1:8080", "localhost:8080", "[::1]:8080", "127.0.2.5:80"] {
        let req = Request::get("/admin/security-status")
            .header("host", host)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "host {host} should be accepted");
    }

    // Missing Host header: HTTP/1.0-style and in-process requests carry none
    // and stay allowed — a browser rebinding attack always sends Host.
    let req = Request::get("/admin/security-status")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn loopback_open_admin_refuses_rebinding_hosts() {
    let temp = tempfile::tempdir().unwrap();
    let app = build_app(&temp).await;

    // The rebinding shape: loopback connection, attacker domain as Host.
    for host in [
        "attacker.example.com",
        "attacker.example.com:8080",
        "evil.test",
        "localhost.attacker.com",
    ] {
        let req = Request::get("/admin/security-status")
            .header("host", host)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "host {host} should be refused");
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["type"], "forbidden_host");
    }

    // Writes are refused identically — the takeover path (PUT config) dies
    // at the same check.
    let req = Request::put("/admin/config")
        .header("host", "attacker.example.com")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}