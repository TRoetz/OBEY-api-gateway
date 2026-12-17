//! Integration tests for ADR 0004 load-aware sticky routing.
//!
//! Covers:
//! - An LB-enabled group sticks a conversation to the backend that first
//!   served it (pinning rides the sticky cache).
//! - A dead (breaker-open) sticky backend is bypassed: the request is
//!   served by a healthy backend and the pin re-attaches to it.
//! - LB-disabled groups keep plain priority routing (regression guard).
//! - Non-positive weights fail config validation.
//!
//! Exercises the full gateway HTTP surface via `tower::ServiceExt::oneshot()`
//! with wiremock providers — no real ports bound, isolated SQLite databases.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;
use wiremock::matchers::{method as wm_method, path as wm_path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use ai_gateway::config::*;
use ai_gateway::gateway::GatewayServer;

use crate::common;

// ---------------------------------------------------------------------------
// Helpers (mirrors of the prompt_cache_routing rig)
// ---------------------------------------------------------------------------

/// Minimal valid Config: cache-aware routing OFF (LB stickiness must work
/// standalone), retry OFF (failover goes straight to the next candidate),
/// and a caller-chosen breaker failure threshold.
fn lb_config(failure_threshold: u32) -> Config {
    Config {
        prompt_library: Default::default(),
        security: Default::default(),
        cache_aware_routing: CacheAwareRouting {
            enabled: false,
            stickiness_ttl_seconds: 300,
            default_cache_min_tokens: 1,
            cost_sort_hit_rate: 0.8,
        },
        server: ServerConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            request_timeout_seconds: 30,
            max_request_size_mb: 10,
        },
        tls: None,
        admin: AdminConfig::default(),
        dashboard: DashboardConfig::default(),
        cors: CorsConfig::default(),
        providers: vec![],
        model_groups: vec![],
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold,
            ..CircuitBreakerConfig::default()
        },
        retry: RetryConfig {
            max_retries_per_provider: 0,
            ..RetryConfig::default()
        },
        logging: LoggingConfig::default(),
        semantic_cache: None,
        exact_cache: ExactCacheConfig::default(),
        prometheus: None,
        context: ContextConfig::default(),
        compression: Default::default(),
        memory: None,
        first_launch_completed: false,
        tray: TrayConfig::default(),
        codex_instructions_url: None,
        streaming: None,
        virtual_keys: Default::default(),
        loop_detection: Default::default(),
        guardrails: None,
        tool_compression: Default::default(),
        smart_routing: Default::default(),
        structured_output: None,
        xhigh_models_allowlist: Default::default(),
        reasoning_models_allowlist: Default::default(),
        codex_search: None,
        web_search: None,
        reasoning_compat: Default::default(),
        webhooks: Default::default(),
        opentelemetry: Default::default(),
        model_deprecations: Default::default(),
        performance_alerts: Default::default(),
        usage_anomaly_alerts: Default::default(),
        config_history: Default::default(),
        updates: Default::default(),
    }
}

fn provider(name: &str, uri: &str) -> Provider {
    Provider {
        name: name.to_string(),
        provider_type: "openai".to_string(),
        base_url: Some(uri.to_string()),
        api_key_env: None,
        api_key_encrypted: None,
        api_secret_env: None,
        api_secret_encrypted: None,
        auth_method: None,
        resolved_api_key: None,
        resolved_api_secret: None,
        region: None,
        timeout_seconds: 30,
        ttfb_timeout_seconds: None,
        total_timeout_seconds: None,
        buffered_upstream_streaming: None,
        disable_parallel_tool_calls: false,
        rate_limit_max_wait_ms: None,
        max_connections: 10,
        rate_limit_per_minute: 0,
        custom_headers: Default::default(),
        user_agent: None,
        connection_pool: ProviderConnectionPoolConfig::default(),
        budget: None,
        manual_models: vec![],
        global_inference_profile: false,
        cross_region_inference: false,
        custom_vpc_endpoint: false,
        prompt_caching: false,
        compression: None,
        memory: None,
        reasoning: true,
        codex_base_url_override: None,
        codex_model_override: None,
        instructions_override: None,
        max_rate_limit_cooldown_seconds: None,
    }
}

fn model(provider_name: &str, model_name: &str, priority: u32) -> ProviderModel {
    ProviderModel {
        provider: provider_name.to_string(),
        model: model_name.to_string(),
        priority,
        cost_per_million_input_tokens: 1.0,
        cost_per_million_output_tokens: 1.0,
        cost_per_million_cache_read_input_tokens: None,
        cost_per_million_cache_creation_input_tokens: None,
        cache_min_tokens: None,
        cache_support: None,
        structured_output_passthrough: None,
        tier: None,
        context_window: 0,
        specializations: vec![],
        cost_per_million_reasoning_tokens: None,
        reasoning_family: None,
        reasoning_parameter: None,
        deprecation_date: None,
        replacement_model: None,
    }
}

/// Two equal-priority, equal-cost backends in one group.
fn lb_group(lb: Option<LoadBalancingConfig>) -> ModelGroup {
    ModelGroup {
        load_balancing: lb,
        name: "lb-group".to_string(),
        version_fallback_enabled: false,
        compression: None,
        structured_output: None,
        memory: None,
        max_output_tokens: None,
        models: vec![
            model("primary", "m-primary", 1),
            model("backup", "m-backup", 1),
        ],
    }
}

fn lb_on() -> LoadBalancingConfig {
    LoadBalancingConfig {
        enabled: true,
        weights: Default::default(),
    }
}

/// A multi-turn chat request whose prefix (system + first exchange) stays
/// stable across calls — the newest user turn is the conversation tail.
fn chat_request(group: &str, turn: &str) -> Body {
    Body::from(
        serde_json::to_string(&serde_json::json!({
            "model": group,
            "messages": [
                {"role": "system", "content": "You are terse but thorough."},
                {"role": "user", "content": "first question"},
                {"role": "assistant", "content": "first answer"},
                {"role": "user", "content": turn}
            ]
        }))
        .unwrap(),
    )
}

async fn post_chat(app: axum::Router, turn: &str) -> (StatusCode, serde_json::Value) {
    let req = Request::post("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(chat_request("lb-group", turn))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
    )
}

fn ok_body() -> serde_json::Value {
    serde_json::json!({
        "id": "chatcmpl-lb-test",
        "object": "chat.completion",
        "created": 1700000000_i64,
        "model": "gpt-4",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
    })
}

/// Mount a mock chat-completions endpoint returning `usage` JSON.
async fn mount_completion_mock(server: &MockServer, usage: serde_json::Value, expect: u64) {
    let body = serde_json::json!({
        "id": "chatcmpl-lb-test",
        "object": "chat.completion",
        "created": 1700000000_i64,
        "model": "gpt-4",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok"},
            "finish_reason": "stop"
        }],
        "usage": usage
    });
    Mock::given(wm_method("POST"))
        .and(wm_path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(expect)
        .mount(server)
        .await;
}

fn plain_usage() -> serde_json::Value {
    serde_json::json!({"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15})
}

/// The `chat_request` body as a parsed request, with `turn` as the
/// conversation tail — used to compute the same prefix hash the routing
/// path saw (prefix excludes the newest user turn).
fn prefix_probe_request(turn: &str) -> ai_gateway::models::openai::OpenAIRequest {
    let body = serde_json::to_string(&serde_json::json!({
        "model": "lb-group",
        "messages": [
            {"role": "system", "content": "You are terse but thorough."},
            {"role": "user", "content": "first question"},
            {"role": "assistant", "content": "first answer"},
            {"role": "user", "content": turn}
        ]
    }))
    .unwrap();
    serde_json::from_str(&body).expect("probe request must deserialize")
}

// ---------------------------------------------------------------------------
// ADR 0004: stickiness + load-aware selection
// ---------------------------------------------------------------------------

/// With both backends idle and equal weights, the first candidate serves
/// the request and pins the conversation prefix; a follow-up turn with the
/// same prefix stays on that backend (sticky promotion beats the load sort).
#[tokio::test]
async fn lb_enabled_group_sticks_conversation_to_first_backend() {
    let primary = MockServer::start().await;
    let backup = MockServer::start().await;

    let mut config = lb_config(3);
    config.providers = vec![
        provider("primary", &primary.uri()),
        provider("backup", &backup.uri()),
    ];
    config.model_groups = vec![lb_group(Some(lb_on()))];
    common::isolate_databases(&mut config);
    let server = GatewayServer::new(config, None).await.unwrap();
    let app = server.build_router();

    mount_completion_mock(&primary, plain_usage(), 2).await;
    // expect(0): a no-assertion server-limited mock — any hit here fails
    // the received-request count below.
    mount_completion_mock(&backup, plain_usage(), 0).await;

    let (status, _) = post_chat(app.clone(), "turn one question").await;
    assert_eq!(status, StatusCode::OK);

    let pinned = server
        .state
        .router
        .sticky_entry_for_request(&prefix_probe_request("turn two question"));
    let pinned = pinned.as_ref().map(|e| (e.provider_id.as_str(), e.model_id.as_str()));
    assert_eq!(
        pinned,
        Some(("primary", "m-primary")),
        "the first turn must pin the conversation to the least-loaded (first) backend"
    );

    // Same conversation prefix: sticky promotion keeps it on `primary`.
    let (status, _) = post_chat(app, "turn two question").await;
    assert_eq!(status, StatusCode::OK);

    assert_eq!(primary.received_requests().await.unwrap().len(), 2);
    assert_eq!(backup.received_requests().await.unwrap().len(), 0);
}

/// Regression guard: an LB-disabled group ignores load state entirely and
/// keeps plain priority routing (both turns on the priority-1 backend).
#[tokio::test]
async fn lb_disabled_group_keeps_plain_priority_routing() {
    let primary = MockServer::start().await;
    let backup = MockServer::start().await;

    let mut config = lb_config(3);
    config.providers = vec![
        provider("primary", &primary.uri()),
        provider("backup", &backup.uri()),
    ];
    config.model_groups = vec![lb_group(None)];
    common::isolate_databases(&mut config);
    let server = GatewayServer::new(config, None).await.unwrap();
    let app = server.build_router();

    mount_completion_mock(&primary, plain_usage(), 2).await;
    mount_completion_mock(&backup, plain_usage(), 0).await;

    let (status, _) = post_chat(app.clone(), "turn one question").await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = post_chat(app, "turn two question").await;
    assert_eq!(status, StatusCode::OK);

    assert_eq!(primary.received_requests().await.unwrap().len(), 2);
    assert_eq!(backup.received_requests().await.unwrap().len(), 0);
}

/// A pinned backend whose breaker is open is bypassed: the health gate
/// drops it from the candidates, the pin cannot promote, and load-aware
/// ordering serves the conversation from the healthy backend. The pin
/// re-attaches to the healthy backend (exactly one re-pin).
#[tokio::test]
async fn lb_sticky_bypasses_backend_whose_breaker_is_open() {
    let primary = MockServer::start().await;
    let backup = MockServer::start().await;

    let mut config = lb_config(1); // a single 500 opens the breaker
    config.providers = vec![
        provider("primary", &primary.uri()),
        provider("backup", &backup.uri()),
    ];
    config.model_groups = vec![lb_group(Some(lb_on()))];
    common::isolate_databases(&mut config);
    let server = GatewayServer::new(config, None).await.unwrap();
    let app = server.build_router();

    // Turn 1 pins the conversation to `primary`; afterwards `primary` dies.
    Mock::given(wm_method("POST"))
        .and(wm_path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok_body()))
        .up_to_n_times(1)
        .named("primary ok once")
        .mount(&primary)
        .await;
    Mock::given(wm_method("POST"))
        .and(wm_path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(500).set_body_string("upstream boom"))
        .named("primary dead")
        .mount(&primary)
        .await;
    mount_completion_mock(&backup, plain_usage(), 2).await;

    let (status, _) = post_chat(app.clone(), "turn one question").await;
    assert_eq!(status, StatusCode::OK);

    // A different conversation (no pin, zero load → first candidate) hits
    // `primary`, 500s and opens its breaker; the request fails over.
    let (status, _) = post_chat(app.clone(), "rotten prefix turn").await;
    assert_eq!(status, StatusCode::OK, "failover to backup must succeed");

    // The pinned conversation asks again: `primary` is filtered by the
    // health gate, so the pin cannot promote and the healthy backend
    // serves the request.
    let (status, _) = post_chat(app, "turn two question").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "healthy backend must serve the pinned conversation"
    );

    // primary: turn 1 (200) + rotten (500) = 2 requests;
    // backup: rotten failover + turn two = 2 requests.
    assert_eq!(primary.received_requests().await.unwrap().len(), 2);
    assert_eq!(backup.received_requests().await.unwrap().len(), 2);
    assert_eq!(
        server.state.metrics.snapshot().sticky_repins_total,
        1,
        "the pinned conversation re-attaches to the healthy backend exactly once"
    );
}

/// Config validation rejects non-positive LB weights (they would poison
/// the effective-load comparator).
#[test]
fn lb_weight_must_be_positive() {
    let mut config = lb_config(3);
    config.providers = vec![provider("primary", "http://127.0.0.1:9/v1")];
    config.model_groups = vec![lb_group(Some(LoadBalancingConfig {
        enabled: true,
        weights: [("primary".to_string(), 0.0)].into_iter().collect(),
    }))];
    let errs = config.validate().unwrap_err();
    assert!(
        errs.iter()
            .any(|e| format!("{e:?}").contains("load_balancing.weights.primary")),
        "non-positive weight must fail validation, got {errs:?}"
    );
}