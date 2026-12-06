use axum::http::{HeaderMap, header};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use crate::config::{AuthConfig, RateLimitConfig};

/// Accept `application/json` and `application/*+json` (including `application/a2a+json`),
/// case-insensitively and ignoring parameters such as `; charset=utf-8`.
///
/// Rejecting non-JSON media types up front blocks browser cross-origin `text/plain`
/// and `application/x-www-form-urlencoded` CORS simple requests from driving agents.
pub fn is_json_content_type(headers: &HeaderMap) -> bool {
    let Some(value) = headers.get(header::CONTENT_TYPE) else {
        return false;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    let media_type = value.split(';').next().unwrap_or("").trim();
    let Some((ty, subtype)) = media_type.split_once('/') else {
        return false;
    };
    if !ty.eq_ignore_ascii_case("application") {
        return false;
    }
    subtype.eq_ignore_ascii_case("json")
        || (subtype.len() > "+json".len()
            && subtype[subtype.len() - "+json".len()..].eq_ignore_ascii_case("+json"))
}

/// Constant-time byte slice equality to prevent timing leaks on bearer tokens.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Validate `Authorization: Bearer <token>` when `bearer_tokens` is non-empty.
pub fn check_bearer_auth(headers: &HeaderMap, auth: &AuthConfig) -> bool {
    if auth.bearer_tokens.is_empty() {
        return true;
    }
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(token) = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))
    else {
        return false;
    };
    let mut matched = false;
    for expected in &auth.bearer_tokens {
        if ct_eq(token.as_bytes(), expected.as_bytes()) {
            matched = true;
        }
    }
    matched
}

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

/// Lightweight per-tenant token-bucket rate limiter.
pub struct TenantRateLimiter {
    burst: f64,
    rps: f64,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl TenantRateLimiter {
    pub fn new(cfg: &RateLimitConfig) -> Self {
        Self {
            burst: cfg.burst as f64,
            rps: cfg.requests_per_sec.max(0.0),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Consume 1 token for `tenant`; returns `false` when rate-limited.
    pub fn allow(&self, tenant: &str) -> bool {
        if self.burst <= 0.0 {
            return true;
        }
        let now = Instant::now();
        let mut map = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let bucket = map.entry(tenant.to_owned()).or_insert_with(|| Bucket {
            tokens: self.burst,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rps).min(self.burst);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}
