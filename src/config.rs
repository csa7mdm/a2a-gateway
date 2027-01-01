use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Top-level configuration for `a2a-gateway`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayConfig {
    /// Socket address to bind (e.g. `127.0.0.1:8090`).
    #[serde(default = "default_bind")]
    pub bind: String,

    /// Public base URL advertised in the aggregated Agent Card.
    #[serde(default = "default_public_url")]
    pub public_url: String,

    /// Gateway Agent Card name.
    #[serde(default = "default_gateway_name")]
    pub name: String,

    /// Gateway Agent Card description.
    #[serde(default = "default_gateway_description")]
    pub description: String,

    /// Maximum request body size in bytes (matches a2a-rs / a2a-go 10 MiB limit).
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,

    /// Upstream request timeout in milliseconds.
    #[serde(default = "default_upstream_timeout_ms")]
    pub upstream_timeout_ms: u64,

    /// Periodic upstream agent card / health refresh interval in milliseconds (0 disables).
    #[serde(default = "default_health_check_interval_ms")]
    pub health_check_interval_ms: u64,

    /// Optional bearer token authentication.
    #[serde(default)]
    pub auth: AuthConfig,

    /// Per-tenant rate limiting.
    #[serde(default)]
    pub rate_limit: RateLimitConfig,

    /// Mizan zero-PII telemetry configuration.
    #[serde(default)]
    pub telemetry: TelemetryConfig,

    /// Optional Maqam Proof receipts.
    #[serde(default)]
    pub proof: ProofConfig,

    /// Registered upstream A2A agents.
    #[serde(default)]
    pub agents: Vec<AgentTarget>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthConfig {
    /// If non-empty, callers must supply `Authorization: Bearer <token>`
    /// matching one of these tokens (constant-time compared).
    #[serde(default)]
    pub bearer_tokens: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    /// Maximum burst tokens per tenant bucket (0 disables rate limiting).
    #[serde(default = "default_burst")]
    pub burst: u32,
    /// Refill rate in requests per second per tenant.
    #[serde(default = "default_rps")]
    pub requests_per_sec: f64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            burst: default_burst(),
            requests_per_sec: default_rps(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelemetryConfig {
    /// Optional path to append zero-PII JSONL telemetry records for Mizan.
    #[serde(default)]
    pub jsonl_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ProofConfig {
    pub url: Option<String>,
    pub async_stamp: bool,
    pub timeout_ms: u64,
}

impl Default for ProofConfig {
    fn default() -> Self {
        Self {
            url: None,
            async_stamp: false,
            timeout_ms: 1500,
        }
    }
}

impl ProofConfig {
    pub(crate) fn apply_env(&mut self) {
        if let Ok(url) = std::env::var("MAQAM_PROOF_URL") {
            self.url = Some(url);
        }
        self.url = self
            .url
            .take()
            .map(|url| url.trim().to_owned())
            .filter(|url| !url.is_empty());
        self.async_stamp |= std::env::var("MAQAM_PROOF_ASYNC_STAMP").as_deref() == Ok("1");
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTarget {
    /// Stable URL-safe identifier (routed at `/agents/{id}` and `/{tenant}/agents/{id}`).
    pub id: String,
    /// Upstream JSON-RPC endpoint URL (e.g. `http://127.0.0.1:9001/`).
    pub url: String,
    /// Optional explicit Agent Card URL; defaults to `{origin}/.well-known/agent-card.json`.
    #[serde(default)]
    pub card_url: Option<String>,
    /// Optional static skill descriptors used when upstream card has not been fetched yet.
    #[serde(default)]
    pub fallback_skills: Vec<SkillSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SkillSummary {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            public_url: default_public_url(),
            name: default_gateway_name(),
            description: default_gateway_description(),
            max_body_bytes: default_max_body_bytes(),
            upstream_timeout_ms: default_upstream_timeout_ms(),
            health_check_interval_ms: default_health_check_interval_ms(),
            auth: AuthConfig::default(),
            rate_limit: RateLimitConfig::default(),
            telemetry: TelemetryConfig::default(),
            proof: ProofConfig::default(),
            agents: Vec::new(),
        }
    }
}

impl GatewayConfig {
    pub fn from_toml_file(path: &std::path::Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&raw)?)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config file: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
}

fn default_bind() -> String {
    "127.0.0.1:8090".to_string()
}

fn default_public_url() -> String {
    "http://127.0.0.1:8090".to_string()
}

fn default_gateway_name() -> String {
    "a2a-gateway".to_string()
}

fn default_gateway_description() -> String {
    "Lean Rust A2A Edge Gateway with Mizan telemetry and MCP 2.0 discovery".to_string()
}

fn default_max_body_bytes() -> usize {
    10 * 1024 * 1024
}

fn default_upstream_timeout_ms() -> u64 {
    30_000
}

fn default_health_check_interval_ms() -> u64 {
    15_000
}

fn default_burst() -> u32 {
    60
}

fn default_rps() -> f64 {
    10.0
}
