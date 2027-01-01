#![forbid(unsafe_code)]

use axum::{
    Json, Router,
    body::Body,
    http::{HeaderValue, Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{process::Command, sync::Arc, time::Duration};
use tokio::sync::{Notify, mpsc};
use tower::ServiceExt;

use a2a_gateway::config::{
    AgentTarget, AuthConfig, GatewayConfig, RateLimitConfig, TelemetryConfig,
};
use a2a_gateway::{GatewayState, build_router};

/// Spin up a real local mock A2A upstream server on an ephemeral port.
async fn spawn_mock_agent() -> String {
    let app = Router::new()
        .route(
            "/.well-known/agent-card.json",
            get(|| async {
                Json(json!({
                    "name": "mock-extract-agent",
                    "version": "1.0.0",
                    "capabilities": { "streaming": true },
                    "skills": [
                        {
                            "id": "extract_entities",
                            "name": "Extract Entities",
                            "description": "Structured extraction powered by langextract-core",
                            "tags": ["nlp", "extraction"]
                        }
                    ]
                }))
            }),
        )
        .route(
            "/",
            post(|Json(payload): Json<Value>| async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                if method == "SendStreamingMessage" {
                    let sse = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"status\":\"working\"}}\n\n\
                               data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"status\":\"completed\"}}\n\n";
                    let mut resp = Response::new(Body::from(sse));
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    return resp;
                }
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": payload.get("id").cloned().unwrap_or(Value::Null),
                    "result": {
                        "echoMethod": method,
                        "ok": true
                    }
                }))
                .into_response()
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

fn test_config(upstream_url: &str, jsonl_path: Option<std::path::PathBuf>) -> GatewayConfig {
    GatewayConfig {
        agents: vec![AgentTarget {
            id: "extractor".to_string(),
            url: format!("{upstream_url}/"),
            card_url: Some(format!("{upstream_url}/.well-known/agent-card.json")),
            fallback_skills: vec![],
        }],
        telemetry: TelemetryConfig { jsonl_path },
        ..GatewayConfig::default()
    }
}

#[tokio::test]
async fn health_and_aggregated_agent_card_discover_upstream_skills() {
    let upstream = spawn_mock_agent().await;
    let state = GatewayState::new(test_config(&upstream, None));
    state.registry.refresh_cards(&state.client).await;
    let app = build_router(state);

    let live = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/live")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live.status(), StatusCode::OK);

    let ready = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    let ready_json: Value =
        serde_json::from_slice(&ready.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ready_json["healthyAgents"], 1);

    let card_resp = app
        .oneshot(
            Request::builder()
                .uri("/.well-known/agent-card.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(card_resp.status(), StatusCode::OK);
    let card: Value =
        serde_json::from_slice(&card_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(card["capabilities"]["streaming"], true);
    assert_eq!(card["skills"][0]["id"], "extractor:extract_entities");
}

#[tokio::test]
async fn healthz_returns_json_without_auth() {
    let upstream = spawn_mock_agent().await;
    let mut config = test_config(&upstream, None);
    config.auth = AuthConfig {
        bearer_tokens: vec!["test-token".to_string()],
    };
    let app = build_router(GatewayState::new(config));

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["status"], "live");
}

#[tokio::test]
async fn rejects_non_json_content_type_before_proxying() {
    let upstream = spawn_mock_agent().await;
    let app = build_router(GatewayState::new(test_config(&upstream, None)));

    for ct in [
        Some("text/plain"),
        Some("application/x-www-form-urlencoded"),
        None,
    ] {
        let mut req = Request::builder()
            .method("POST")
            .uri("/agents/extractor")
            .header("a2a-version", "1.0");
        if let Some(ct) = ct {
            req = req.header("content-type", ct);
        }
        let resp = app
            .clone()
            .oneshot(
                req.body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendMessage"}"#,
                ))
                .unwrap(),
            )
            .await
            .unwrap();
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error"]["code"], -32005, "ct={ct:?}");
    }
}

async fn post_with_content_type(app: &axum::Router, ct: &str) -> Value {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/agents/extractor")
                .header("a2a-version", "1.0")
                .header("content-type", ct)
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn accepts_json_media_types_with_parameters() {
    let upstream = spawn_mock_agent().await;
    let app = build_router(GatewayState::new(test_config(&upstream, None)));

    for ct in [
        "application/json; charset=utf-8",
        "application/a2a+json; charset=utf-8",
        "APPLICATION/A2A+JSON;charset=UTF-8",
    ] {
        let body = post_with_content_type(&app, ct).await;
        assert_ne!(body["error"]["code"], -32005, "ct={ct:?} was rejected");
    }
}

#[tokio::test]
async fn rejects_non_json_media_types_even_with_parameters() {
    let upstream = spawn_mock_agent().await;
    let app = build_router(GatewayState::new(test_config(&upstream, None)));

    for ct in [
        "text/plain; charset=utf-8",
        "application/x-www-form-urlencoded; charset=utf-8",
        "multipart/form-data; boundary=x",
        "text/json; charset=utf-8",
    ] {
        let body = post_with_content_type(&app, ct).await;
        assert_eq!(body["error"]["code"], -32005, "ct={ct:?}");
    }
}

#[tokio::test]
async fn proxies_unary_and_sse_and_records_zero_pii_telemetry() {
    let upstream = spawn_mock_agent().await;
    let tmp = std::env::temp_dir().join(format!("a2a-gw-telemetry-{}.jsonl", std::process::id()));
    let _ = std::fs::remove_file(&tmp);

    let app = build_router(GatewayState::new(test_config(&upstream, Some(tmp.clone()))));

    // Unary JSON-RPC call
    let unary_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/acme/agents/extractor")
                .header("content-type", "application/json; charset=utf-8")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":42,"method":"SendMessage","params":{"secret":"do-not-log"}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unary_resp.status(), StatusCode::OK);
    assert!(!unary_resp.headers().contains_key(RECEIPT_HEADER));
    let unary_json: Value =
        serde_json::from_slice(&unary_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(unary_json["result"]["echoMethod"], "SendMessage");

    // SSE streaming call
    let sse_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/agents/extractor")
                .header("content-type", "application/a2a+json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendStreamingMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert_eq!(
        sse_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/event-stream"
    );
    let sse_text = String::from_utf8(
        sse_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("\"status\":\"working\""));
    assert!(sse_text.contains("\"status\":\"completed\""));

    // Verify zero-PII JSONL telemetry file
    let raw = std::fs::read_to_string(&tmp).unwrap();
    let _ = std::fs::remove_file(&tmp);
    assert!(
        !raw.contains("do-not-log"),
        "PII/payload must never be logged"
    );
    let lines: Vec<Value> = raw
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["tenant"], "acme");
    assert_eq!(lines[1]["tenant"], "default");
    assert_eq!(lines[0]["meta"]["streaming"], false);
    assert_eq!(lines[1]["meta"]["streaming"], true);
    for line in lines {
        assert_eq!(line.as_object().unwrap().len(), 8);
        assert_eq!(line["schema"], "mizan.event.v1");
        assert_eq!(line["tool"], "a2a-gateway");
        assert_eq!(line["event"], "a2a_gateway_request");
        assert!(line["ts_ms"].as_u64().unwrap() > 0);
        assert!(line["latency_ms"].is_u64());
        assert_eq!(line["ok"], true);
        assert_eq!(line["meta"]["status"], 200);
        assert!(line["meta"]["bytes_in"].as_u64().unwrap() > 0);
        assert!(line["meta"]["bytes_out"].is_u64());
    }
    assert!(!raw.contains("SendMessage"));
}

const RECEIPT_HEADER: &str = "x-maqam-receipt-sha256";
const RECEIPT_REQUEST: &str = r#"{"jsonrpc":"2.0","id":42,"method":"SendMessage","params":{"email":"receipt-test@example.invalid"}}"#;
const EXPECTED_RECEIPT: &str = "65054462a6197db768161629610ac54e3ab6aba703d576120575eda503c844bf";

async fn proxy_request(app: Router, payload: &'static str) -> Response {
    app.oneshot(
        Request::post("/agents/extractor")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload))
            .unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn proof_config_attaches_deterministic_unary_receipts() {
    let upstream = spawn_mock_agent().await;
    let mut config = test_config(&upstream, None);
    config.proof = toml::from_str(r#"url = "http://127.0.0.1:1""#).unwrap();
    assert!(!config.proof.async_stamp);
    assert_eq!(config.proof.timeout_ms, 1500);
    let app = build_router(GatewayState::new(config));
    for _ in 0..2 {
        let response = proxy_request(app.clone(), RECEIPT_REQUEST).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[RECEIPT_HEADER], EXPECTED_RECEIPT);
    }
    let response = proxy_request(
        app,
        r#"{"jsonrpc":"2.0","id":1,"method":"SendStreamingMessage"}"#,
    )
    .await;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    assert!(!response.headers().contains_key(RECEIPT_HEADER));
}

#[tokio::test]
async fn proof_env_overrides_enable_receipts() {
    const CHILD: &str = "A2A_PROOF_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Set overrides on an isolated process to avoid racing other tests.
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "proof_env_overrides_enable_receipts"])
            .env(CHILD, "1")
            .env("MAQAM_PROOF_ASYNC_STAMP", "1")
            .env("MAQAM_PROOF_URL", "http://127.0.0.1:1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let upstream = spawn_mock_agent().await;
    let state = GatewayState::new(test_config(&upstream, None));
    assert_eq!(
        state.config.proof.url.as_deref(),
        Some("http://127.0.0.1:1")
    );
    assert!(state.config.proof.async_stamp);
    let response = proxy_request(build_router(state), RECEIPT_REQUEST).await;
    assert_eq!(response.headers()[RECEIPT_HEADER], EXPECTED_RECEIPT);
}

#[tokio::test]
async fn proof_async_stamp_posts_only_the_digest_in_background() {
    let upstream = spawn_mock_agent().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let respond = Arc::new(Notify::new());
    let respond_to_stamp = Arc::clone(&respond);
    let proof = Router::new().route(
        "/v1/stamps",
        post(move |Json(payload): Json<Value>| async move {
            tx.send(payload).await.unwrap();
            respond_to_stamp.notified().await;
            StatusCode::CREATED
        }),
    );
    tokio::spawn(async move { axum::serve(listener, proof).await.unwrap() });

    let mut config = test_config(&upstream, None);
    config.proof.url = Some(format!("http://{addr}/"));
    config.proof.async_stamp = true;
    config.proof.timeout_ms = 10_000;
    let app = build_router(GatewayState::new(config));

    let deadline = Duration::from_secs(3);
    let response = tokio::time::timeout(deadline, proxy_request(app, RECEIPT_REQUEST))
        .await
        .expect("gateway waited for the stamp response");
    assert_eq!(response.headers()[RECEIPT_HEADER], EXPECTED_RECEIPT);
    let stamp = tokio::time::timeout(deadline, rx.recv())
        .await
        .expect("background stamp was not sent")
        .unwrap();
    respond.notify_one();
    assert_eq!(
        stamp,
        json!({
            "digest_sha256": EXPECTED_RECEIPT,
            "kind": "a2a-jsonrpc-receipt",
            "tool": "a2a-gateway",
        })
    );
}

#[tokio::test]
async fn enforces_bearer_auth_and_per_tenant_rate_limit() {
    let upstream = spawn_mock_agent().await;
    let token = format!("synthetic-gw-{}", "token-01");
    let mut cfg = test_config(&upstream, None);
    cfg.auth = AuthConfig {
        bearer_tokens: vec![token.clone()],
    };
    cfg.rate_limit = RateLimitConfig {
        burst: 1,
        requests_per_sec: 0.0,
    };
    let app = build_router(GatewayState::new(cfg));

    // Missing token -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/agents/extractor")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // First valid call -> 200
    let ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tenant-a/agents/extractor")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    // A different tenant has its own bucket -> 200
    let other_tenant = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tenant-b/agents/extractor")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":2,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(other_tenant.status(), StatusCode::OK);

    // Second call for same tenant with burst=1 -> 429
    let limited = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tenant-a/agents/extractor")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":3,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        limited.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    assert_eq!(limited.headers().get(header::RETRY_AFTER).unwrap(), "1");
    let limited_body: Value =
        serde_json::from_slice(&limited.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        limited_body,
        json!({ "error": "rate_limit_exceeded", "tenant": "tenant-a" })
    );
}

#[tokio::test]
async fn mcp_v2_server_discover_exposes_registered_a2a_skills() {
    let upstream = spawn_mock_agent().await;
    let state = GatewayState::new(test_config(&upstream, None));
    state.registry.refresh_cards(&state.client).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":7,"method":"server/discover"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["result"]["protocolVersion"], "2026-07-28");
    assert_eq!(body["result"]["_meta"]["cacheScope"], "public");
    assert_eq!(
        body["result"]["tools"][0]["name"],
        "extractor__extract_entities"
    );
}

#[tokio::test]
async fn failed_proxy_call_marks_agent_unhealthy_and_updates_ready() {
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let state = GatewayState::new(test_config(&format!("http://{dead_addr}"), None));
    let app = build_router(state);

    let proxy_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/agents/extractor")
                .header(header::CONTENT_TYPE, "application/json")
                .header("a2a-version", "1.0")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(proxy_resp.status(), StatusCode::BAD_GATEWAY);

    let ready_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = ready_resp.into_body().collect().await.unwrap().to_bytes();
    let ready_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ready_json["healthyAgents"], 0);

    let card_resp = app
        .oneshot(
            Request::builder()
                .uri("/.well-known/agent-card.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(card_resp.status(), StatusCode::OK);
    let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
    let card_json: Value = serde_json::from_slice(&card_bytes).unwrap();
    assert_eq!(card_json["skills"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn periodic_health_loop_recovers_late_starting_agent() {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let state = GatewayState::new(test_config(&format!("http://{addr}"), None));
    state.registry.refresh_cards(&state.client).await;
    assert_eq!(state.registry.healthy_count().await, 0);

    let loop_handle = state
        .registry
        .spawn_health_check_loop(state.client.clone(), Duration::from_millis(30));

    let late_app = Router::new().route(
        "/.well-known/agent-card.json",
        get(|| async {
            Json(json!({
                "name": "late-agent",
                "version": "1.0.0",
                "capabilities": { "streaming": false },
                "skills": [
                    {
                        "id": "late_skill",
                        "name": "Late Skill",
                        "description": "Recovered by periodic refresh",
                        "tags": ["recovery"]
                    }
                ]
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, late_app).await.unwrap();
    });

    let app = build_router(state.clone());
    let mut became_ready = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if state.registry.healthy_count().await == 1 {
            became_ready = true;
            break;
        }
    }
    assert!(became_ready, "agent did not recover within 1.6s");

    let ready_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_resp.status(), StatusCode::OK);

    let card_resp = app
        .oneshot(
            Request::builder()
                .uri("/.well-known/agent-card.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
    let card_json: Value = serde_json::from_slice(&card_bytes).unwrap();
    assert_eq!(card_json["skills"][0]["id"], "extractor:late_skill");

    loop_handle.abort();
    server_handle.abort();
}
