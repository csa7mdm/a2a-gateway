use axum::{
    Json, Router,
    body::Body,
    http::{HeaderValue, Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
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
    assert_eq!(lines[0]["rpc_method"], "SendMessage");
    assert_eq!(lines[1]["streaming"], true);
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

    // Second call for same tenant with burst=1 -> 429
    let limited = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tenant-a/agents/extractor")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":2,"method":"SendMessage"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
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
