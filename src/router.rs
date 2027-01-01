use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Instant;

use crate::config::GatewayConfig;
use crate::proof::{ProofHook, sha256};
use crate::registry::AgentRegistry;
use crate::security::{TenantRateLimiter, check_bearer_auth, is_json_content_type};
use crate::telemetry::{ProxyMeta, TelemetryEvent, TelemetrySink, now_unix_ms};

const JSONRPC_CONTENT_TYPE_NOT_SUPPORTED: i32 = -32005;
const JSONRPC_METHOD_NOT_FOUND: i32 = -32601;
const JSONRPC_INTERNAL_ERROR: i32 = -32603;

#[derive(Clone)]
pub struct GatewayState {
    pub config: Arc<GatewayConfig>,
    pub registry: AgentRegistry,
    pub client: reqwest::Client,
    pub rate_limiter: Arc<TenantRateLimiter>,
    pub telemetry: TelemetrySink,
    proof: Option<ProofHook>,
}

impl GatewayState {
    pub fn new(mut config: GatewayConfig) -> Self {
        config.proof.apply_env();
        let proof = ProofHook::new(&config.proof);
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(config.upstream_timeout_ms))
            .build()
            .expect("failed to build reqwest client");
        let registry = AgentRegistry::from_config(&config);
        let rate_limiter = Arc::new(TenantRateLimiter::new(&config.rate_limit));
        let telemetry = TelemetrySink::new(config.telemetry.jsonl_path.clone());
        Self {
            config: Arc::new(config),
            registry,
            client,
            rate_limiter,
            telemetry,
            proof,
        }
    }
}

pub fn build_router(state: GatewayState) -> Router {
    let max_body = state.config.max_body_bytes;
    Router::new()
        .route("/healthz", get(health_live))
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        .route("/.well-known/agent-card.json", get(get_agent_card))
        .route("/agents/{agent_id}", post(proxy_agent_default_tenant))
        .route("/{tenant}/agents/{agent_id}", post(proxy_agent_with_tenant))
        .route("/mcp", post(handle_mcp_v2))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state)
}

async fn health_live() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "live" })))
}

async fn health_ready(State(state): State<GatewayState>) -> impl IntoResponse {
    let total = state.registry.list().await.len();
    let healthy = state.registry.healthy_count().await;
    if total > 0 && healthy == 0 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "degraded", "healthyAgents": healthy, "totalAgents": total })),
        );
    }
    (
        StatusCode::OK,
        Json(json!({ "status": "ready", "healthyAgents": healthy, "totalAgents": total })),
    )
}

async fn get_agent_card(State(state): State<GatewayState>) -> impl IntoResponse {
    let card = state.registry.aggregated_agent_card().await;
    let mut resp = (StatusCode::OK, Json(card)).into_response();
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    resp
}

async fn proxy_agent_default_tenant(
    State(state): State<GatewayState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    proxy_agent_inner(state, "default".to_string(), agent_id, headers, body).await
}

async fn proxy_agent_with_tenant(
    State(state): State<GatewayState>,
    Path((tenant, agent_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    proxy_agent_inner(state, tenant, agent_id, headers, body).await
}

async fn proxy_agent_inner(
    state: GatewayState,
    tenant: String,
    agent_id: String,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let started = Instant::now();
    let bytes_in = body.len();

    if !check_bearer_auth(&headers, &state.config.auth) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }

    if !is_json_content_type(&headers) {
        return jsonrpc_error(
            StatusCode::OK,
            JSONRPC_CONTENT_TYPE_NOT_SUPPORTED,
            "Content-Type must be application/json or application/a2a+json",
        );
    }

    if let Err(retry_after) = state.rate_limiter.try_allow(&tenant) {
        let mut response = (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "rate_limit_exceeded", "tenant": tenant })),
        )
            .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from(retry_after));
        return response;
    }

    let Some(agent) = state.registry.get(&agent_id).await else {
        return jsonrpc_error(
            StatusCode::NOT_FOUND,
            JSONRPC_METHOD_NOT_FOUND,
            &format!("unknown agent: {agent_id}"),
        );
    };

    let a2a_version = headers
        .get("a2a-version")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("1.0");

    let mut req_builder = state
        .client
        .post(&agent.target.url)
        .header(header::CONTENT_TYPE, "application/json")
        .header("a2a-version", a2a_version)
        .header("x-a2a-tenant", &tenant);

    if let Some(ext) = headers.get("a2a-extensions").and_then(|v| v.to_str().ok()) {
        req_builder = req_builder.header("a2a-extensions", ext);
    }

    let request_hash = state.proof.as_ref().map(|_| sha256(&body));
    let upstream_resp = match req_builder.body(body).send().await {
        Ok(resp) => resp,
        Err(err) => {
            state.registry.mark_unhealthy(&agent_id).await;
            let latency_ms = started.elapsed().as_millis() as u64;
            state
                .telemetry
                .record(TelemetryEvent {
                    ts_ms: now_unix_ms(),
                    tenant,
                    latency_ms,
                    ok: false,
                    meta: ProxyMeta {
                        status: StatusCode::BAD_GATEWAY.as_u16(),
                        streaming: false,
                        bytes_in,
                        bytes_out: 0,
                    },
                })
                .await;
            return jsonrpc_error(
                StatusCode::BAD_GATEWAY,
                JSONRPC_INTERNAL_ERROR,
                &format!("upstream unavailable: {err}"),
            );
        }
    };

    let status = StatusCode::from_u16(upstream_resp.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let content_type = upstream_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let is_sse = content_type
        .to_ascii_lowercase()
        .starts_with("text/event-stream");

    if is_sse {
        let latency_ms = started.elapsed().as_millis() as u64;
        state
            .telemetry
            .record(TelemetryEvent {
                ts_ms: now_unix_ms(),
                tenant,
                latency_ms,
                ok: status.is_success(),
                meta: ProxyMeta {
                    status: status.as_u16(),
                    streaming: true,
                    bytes_in,
                    bytes_out: 0,
                },
            })
            .await;

        let stream = upstream_resp
            .bytes_stream()
            .map_err(|e| std::io::Error::other(e.to_string()));
        let mut resp = Response::new(Body::from_stream(stream));
        *resp.status_mut() = status;
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        return resp;
    }

    let resp_bytes = upstream_resp.bytes().await;
    let complete = resp_bytes.is_ok();
    let resp_bytes = resp_bytes.unwrap_or_default();
    let bytes_out = resp_bytes.len();
    let latency_ms = started.elapsed().as_millis() as u64;

    state
        .telemetry
        .record(TelemetryEvent {
            ts_ms: now_unix_ms(),
            tenant,
            latency_ms,
            ok: status.is_success() && complete,
            meta: ProxyMeta {
                status: status.as_u16(),
                streaming: false,
                bytes_in,
                bytes_out,
            },
        })
        .await;

    let mut response_headers = HeaderMap::new();
    if let Ok(ct) = HeaderValue::from_str(&content_type) {
        response_headers.insert(header::CONTENT_TYPE, ct);
    }
    if let (Some(proof), Some(request_hash)) = (&state.proof, request_hash)
        && complete
        && is_json_content_type(&response_headers)
    {
        proof.attach(&mut response_headers, request_hash, &resp_bytes);
    }
    let mut resp = Response::new(Body::from(resp_bytes));
    *resp.status_mut() = status;
    *resp.headers_mut() = response_headers;
    resp
}

/// Lightweight stateless MCP 2.0 (2026-07-28 spec) discovery facade exposing
/// registered A2A agent skills via `server/discover` and `tools/list`.
async fn handle_mcp_v2(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !check_bearer_auth(&headers, &state.config.auth) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    if !is_json_content_type(&headers) {
        return jsonrpc_error(
            StatusCode::OK,
            JSONRPC_CONTENT_TYPE_NOT_SUPPORTED,
            "Content-Type must be application/json",
        );
    }

    let Ok(req) = serde_json::from_slice::<Value>(&body) else {
        return jsonrpc_error(StatusCode::OK, -32700, "invalid JSON payload");
    };
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");

    let agents = state.registry.list().await;
    let mut tools = Vec::new();
    for agent in agents.into_iter().filter(|a| a.healthy) {
        for skill in agent.skills {
            tools.push(json!({
                "name": format!("{}__{}", agent.target.id, skill.id),
                "description": skill.description,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "text": { "type": "string", "description": "User message text" }
                    },
                    "required": ["text"]
                },
                "_meta": {
                    "a2aAgentId": agent.target.id,
                    "a2aSkillId": skill.id,
                    "a2aEndpoint": format!("{}/agents/{}", state.config.public_url.trim_end_matches('/'), agent.target.id)
                }
            }));
        }
    }

    match method {
        "server/discover" => (
            StatusCode::OK,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2026-07-28",
                    "serverInfo": {
                        "name": state.config.name,
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "capabilities": {
                        "tools": { "listChanged": false },
                        "tasks": { "async": true }
                    },
                    "tools": tools,
                    "_meta": {
                        "cacheScope": "public",
                        "ttlMs": 30000
                    }
                }
            })),
        )
            .into_response(),
        "tools/list" => (
            StatusCode::OK,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": tools,
                    "_meta": {
                        "cacheScope": "public",
                        "ttlMs": 30000
                    }
                }
            })),
        )
            .into_response(),
        _ => (
            StatusCode::OK,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": JSONRPC_METHOD_NOT_FOUND,
                    "message": format!("unsupported MCP method: {method}")
                }
            })),
        )
            .into_response(),
    }
}

fn jsonrpc_error(status: StatusCode, code: i32, message: &str) -> Response {
    (
        status,
        Json(json!({
            "jsonrpc": "2.0",
            "id": Value::Null,
            "error": {
                "code": code,
                "message": message
            }
        })),
    )
        .into_response()
}
