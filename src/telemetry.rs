use serde::Serialize;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;

/// Zero-PII structured telemetry record for Mizan analytics.
///
/// Intentionally excludes message bodies, prompts, tokens, headers, and IP addresses.
#[derive(Debug, Clone, Serialize)]
pub struct TelemetryEvent {
    pub ts_ms: u128,
    pub route: String,
    pub tenant: String,
    pub agent_id: String,
    pub rpc_method: Option<String>,
    pub status: u16,
    pub streaming: bool,
    pub latency_ms: u64,
    pub bytes_in: usize,
    pub bytes_out: usize,
}

/// Non-blocking JSONL + tracing emitter for Mizan zero-PII telemetry.
#[derive(Clone)]
pub struct TelemetrySink {
    jsonl_path: Option<PathBuf>,
}

impl TelemetrySink {
    pub fn new(jsonl_path: Option<PathBuf>) -> Self {
        Self { jsonl_path }
    }

    pub async fn record(&self, event: TelemetryEvent) {
        tracing::info!(
            route = %event.route,
            tenant = %event.tenant,
            agent_id = %event.agent_id,
            rpc_method = ?event.rpc_method,
            status = event.status,
            streaming = event.streaming,
            latency_ms = event.latency_ms,
            bytes_in = event.bytes_in,
            bytes_out = event.bytes_out,
            "a2a_gateway_request"
        );

        let Some(path) = &self.jsonl_path else {
            return;
        };
        let Ok(mut line) = serde_json::to_string(&event) else {
            return;
        };
        line.push('\n');

        if let Ok(mut file) = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await
        {
            let _ = file.write_all(line.as_bytes()).await;
        }
    }
}

pub fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}
