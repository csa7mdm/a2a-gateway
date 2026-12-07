#![forbid(unsafe_code)]

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use langextract_core::{align_snippets, chunk_text, clean_text};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;
use tracing_subscriber::EnvFilter;

const MAX_STORED_TASKS: usize = 512;

#[derive(Default)]
struct TaskStore {
    map: HashMap<String, Value>,
    order: VecDeque<String>,
}

#[derive(Clone)]
struct AgentState {
    public_url: String,
    tasks: Arc<Mutex<TaskStore>>,
    seq: Arc<AtomicU64>,
}

impl AgentState {
    fn new(public_url: String) -> Self {
        Self {
            public_url,
            tasks: Arc::new(Mutex::new(TaskStore::default())),
            seq: Arc::new(AtomicU64::new(1)),
        }
    }

    fn next_task_id(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        format!("lx-task-{n:06}")
    }

    fn store_task(&self, id: String, task: Value) {
        let mut guard = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.map.contains_key(&id) {
            guard.order.push_back(id.clone());
        }
        guard.map.insert(id, task);
        while guard.order.len() > MAX_STORED_TASKS {
            if let Some(evicted) = guard.order.pop_front() {
                guard.map.remove(&evicted);
            }
        }
    }

    fn get_task(&self, id: &str) -> Option<Value> {
        let guard = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        guard.map.get(id).cloned()
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let bind = std::env::var("LANGEXTRACT_AGENT_BIND").unwrap_or_else(|_| "127.0.0.1:9001".into());
    let public_url =
        std::env::var("LANGEXTRACT_AGENT_URL").unwrap_or_else(|_| format!("http://{bind}"));

    let state = AgentState::new(public_url);
    let app = Router::new()
        .route("/health/live", get(health_live))
        .route("/.well-known/agent-card.json", get(agent_card))
        .route("/", post(handle_jsonrpc))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .unwrap_or_else(|e| {
            eprintln!("failed to bind {bind}: {e}");
            std::process::exit(1);
        });
    tracing::info!(addr = %bind, "langextract-agent (A2A v1.0) listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .expect("server error");
}

async fn health_live() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({ "status": "live", "engine": "langextract-core-0.3.0" })),
    )
}

async fn agent_card(State(state): State<AgentState>) -> impl IntoResponse {
    Json(json!({
        "name": "langextract-agent",
        "description": "Zero-LLM-cost deterministic text cleaning, chunking, and snippet grounding powered by langextract-core (Rust, 153.8x faster than Python)",
        "version": env!("CARGO_PKG_VERSION"),
        "supportedInterfaces": [
            {
                "url": format!("{}/", state.public_url.trim_end_matches('/')),
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0"
            }
        ],
        "capabilities": {
            "streaming": true,
            "pushNotifications": false,
            "extendedAgentCard": false
        },
        "defaultInputModes": ["text/plain", "application/json"],
        "defaultOutputModes": ["application/json"],
        "skills": [
            {
                "id": "clean_and_chunk",
                "name": "Clean & Chunk Text",
                "description": "Strip ANSI codes, normalize whitespace, and split text into line- and byte-indexed overlapping chunks.",
                "tags": ["nlp", "chunking", "rag", "rust", "langextract"]
            },
            {
                "id": "align_snippets",
                "name": "Ground & Align Snippets",
                "description": "Align extracted snippets back to exact source character and line offsets (exact + fuzzy fallback).",
                "tags": ["grounding", "alignment", "citations", "rust", "langextract"]
            }
        ]
    }))
}

async fn handle_jsonrpc(State(state): State<AgentState>, Json(req): Json<Value>) -> Response {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    match method {
        "SendMessage" => {
            let (task_id, task) = execute_langextract(&state, &params);
            state.store_task(task_id, task.clone());
            (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "task": task }
                })),
            )
                .into_response()
        }
        "SendStreamingMessage" => {
            let (task_id, task) = execute_langextract(&state, &params);
            state.store_task(task_id.clone(), task.clone());
            let working_evt = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "statusUpdate": {
                        "taskId": task_id,
                        "status": { "state": "TASK_STATE_WORKING" }
                    }
                }
            });
            let done_evt = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "task": task }
            });
            let sse = format!("data: {working_evt}\n\ndata: {done_evt}\n\n");
            let mut resp = Response::new(Body::from(sse));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            resp
        }
        "GetTask" => {
            let task_id = params.get("id").and_then(Value::as_str).unwrap_or("");
            match state.get_task(task_id) {
                Some(task) => (
                    StatusCode::OK,
                    Json(json!({ "jsonrpc": "2.0", "id": id, "result": task })),
                )
                    .into_response(),
                None => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32001, "message": format!("task not found: {task_id}") }
                    })),
                )
                    .into_response(),
            }
        }
        "CancelTask" => {
            let task_id = params.get("id").and_then(Value::as_str).unwrap_or("");
            match state.get_task(task_id) {
                Some(mut task) => {
                    if let Some(status) = task.get_mut("status").and_then(Value::as_object_mut) {
                        status.insert("state".into(), json!("TASK_STATE_CANCELED"));
                    }
                    state.store_task(task_id.to_string(), task.clone());
                    (
                        StatusCode::OK,
                        Json(json!({ "jsonrpc": "2.0", "id": id, "result": task })),
                    )
                        .into_response()
                }
                None => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32001, "message": format!("task not found: {task_id}") }
                    })),
                )
                    .into_response(),
            }
        }
        _ => (
            StatusCode::OK,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            })),
        )
            .into_response(),
    }
}

fn execute_langextract(state: &AgentState, params: &Value) -> (String, Value) {
    let started = Instant::now();
    let task_id = state.next_task_id();
    let context_id = params
        .pointer("/message/contextId")
        .and_then(Value::as_str)
        .unwrap_or("ctx-default")
        .to_string();

    let text = extract_text(params);
    let max_chars = params
        .pointer("/metadata/maxChars")
        .and_then(Value::as_u64)
        .unwrap_or(400) as usize;
    let overlap = params
        .pointer("/metadata/overlap")
        .and_then(Value::as_u64)
        .unwrap_or(40) as usize;
    let snippets: Vec<String> = params
        .pointer("/metadata/snippets")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();

    let cleaned = clean_text(&text);
    let chunks_json: Vec<Value> = chunk_text(
        &cleaned.text,
        max_chars.max(1),
        overlap.min(max_chars.saturating_sub(1)),
    )
    .map(|res| {
        res.chunks
            .into_iter()
            .map(|c| {
                json!({
                    "id": c.id,
                    "startLine": c.start_line,
                    "endLine": c.end_line,
                    "startByte": c.start_byte,
                    "endByte": c.end_byte,
                    "text": c.text
                })
            })
            .collect()
    })
    .unwrap_or_default();

    let alignments_json: Vec<Value> = if snippets.is_empty() {
        Vec::new()
    } else {
        align_snippets(&cleaned.text, &snippets)
            .matches
            .into_iter()
            .map(|m| {
                json!({
                    "snippet": m.snippet,
                    "matched": m.matched,
                    "method": m.method,
                    "startLine": m.start_line,
                    "endLine": m.end_line,
                    "startChar": m.start_char,
                    "endChar": m.end_char
                })
            })
            .collect()
    };

    let elapsed_us = started.elapsed().as_micros() as u64;

    let artifact_data = json!({
        "engine": "langextract-core 0.3.0",
        "elapsedUs": elapsed_us,
        "linesIn": cleaned.lines_in,
        "linesOut": cleaned.lines_out,
        "chunkCount": chunks_json.len(),
        "chunks": chunks_json,
        "alignments": alignments_json
    });

    let task = json!({
        "id": task_id,
        "contextId": context_id,
        "status": {
            "state": "TASK_STATE_COMPLETED"
        },
        "artifacts": [
            {
                "artifactId": format!("{task_id}-art-1"),
                "name": "langextract-result",
                "parts": [
                    {
                        "data": artifact_data,
                        "mediaType": "application/json"
                    }
                ]
            }
        ]
    });

    (task_id, task)
}

fn extract_text(params: &Value) -> String {
    if let Some(parts) = params.pointer("/message/parts").and_then(Value::as_array) {
        let joined: Vec<&str> = parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect();
        if !joined.is_empty() {
            return joined.join("\n");
        }
    }
    params
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}
