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
    pub tenant: String,
    pub latency_ms: u64,
    pub ok: bool,
    pub meta: ProxyMeta,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProxyMeta {
    pub status: u16,
    pub streaming: bool,
    pub bytes_in: usize,
    pub bytes_out: usize,
}

const EVENT: &str = "a2a_gateway_request";

/// Asynchronous JSONL and tracing emitter for Mizan zero-PII telemetry.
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
            tenant = %event.tenant,
            status = event.meta.status,
            streaming = event.meta.streaming,
            latency_ms = event.latency_ms,
            ok = event.ok,
            bytes_in = event.meta.bytes_in,
            bytes_out = event.meta.bytes_out,
            EVENT
        );

        let Some(path) = &self.jsonl_path else {
            return;
        };
        #[derive(Serialize)]
        struct Row {
            schema: &'static str,
            tool: &'static str,
            event: &'static str,
            #[serde(flatten)]
            data: TelemetryEvent,
        }

        let Ok(mut line) = serde_json::to_string(&Row {
            schema: "mizan.event.v1",
            tool: "a2a-gateway",
            event: EVENT,
            data: event,
        }) else {
            return;
        };
        line.push('\n');

        if let Ok(mut file) = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await
            && file.write_all(line.as_bytes()).await.is_ok()
        {
            let _ = file.flush().await;
        }
    }
}

pub fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}
