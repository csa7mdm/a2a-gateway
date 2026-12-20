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

/// Hard cap on the number of buckets kept in the map.
///
/// The tenant name is the caller-chosen `{tenant}` path segment, so without a cap the
/// map grows with every distinct name a caller sends and is never reclaimed.
const MAX_BUCKETS: usize = 10_000;

/// Buckets examined when the map is at the cap. Constant work per eviction, so the
/// cap cannot be turned into an O(n) scan on every request.
const EVICTION_SAMPLE: usize = 128;

/// Longest tenant key stored verbatim. Longer names share one bucket instead of
/// pinning an unbounded string per entry.
const MAX_TENANT_KEY_LEN: usize = 128;

/// Key used for tenant names longer than `MAX_TENANT_KEY_LEN`.
const OVERSIZED_TENANT_KEY: &str = "<oversized-tenant>";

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
        let key = if tenant.len() > MAX_TENANT_KEY_LEN {
            OVERSIZED_TENANT_KEY
        } else {
            tenant
        };
        let mut map = self.buckets.lock().unwrap_or_else(|e| e.into_inner());

        // Fast path: no allocation for a tenant that already has a bucket.
        if let Some(bucket) = map.get_mut(key) {
            return self.consume(bucket, now);
        }

        if map.len() >= MAX_BUCKETS {
            Self::evict_one(&mut map, now, self.burst, self.rps);
        }
        let mut bucket = Bucket {
            tokens: self.burst,
            last_refill: now,
        };
        let allowed = self.consume(&mut bucket, now);
        map.insert(key.to_owned(), bucket);
        allowed
    }

    fn consume(&self, bucket: &mut Bucket, now: Instant) -> bool {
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

    /// Drop one bucket to make room. A bucket that has refilled to full is preferred,
    /// because a full bucket is indistinguishable from a fresh one and dropping it
    /// cannot let a tenant escape its limit. Only when every sampled bucket is short
    /// of full does the oldest sampled entry go, which resets that tenant's allowance.
    fn evict_one(map: &mut HashMap<String, Bucket>, now: Instant, burst: f64, rps: f64) {
        let victim = {
            let mut full: Option<&String> = None;
            let mut oldest: Option<(&String, Instant)> = None;
            for (key, bucket) in map.iter().take(EVICTION_SAMPLE) {
                let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
                let refilled = (bucket.tokens + elapsed * rps).min(burst);
                if refilled >= burst {
                    full = Some(key);
                    break;
                }
                if oldest.is_none_or(|(_, last)| bucket.last_refill < last) {
                    oldest = Some((key, bucket.last_refill));
                }
            }
            full.or(oldest.map(|(key, _)| key)).cloned()
        };
        if let Some(key) = victim {
            map.remove(&key);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.buckets.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn limiter(burst: u32, rps: f64) -> TenantRateLimiter {
        TenantRateLimiter::new(&RateLimitConfig {
            burst,
            requests_per_sec: rps,
        })
    }

    #[test]
    fn bucket_map_stays_bounded_under_a_tenant_name_flood() {
        let limiter = limiter(5, 1.0);
        for i in 0..50_000 {
            limiter.allow(&format!("tenant-{i}"));
        }
        assert!(
            limiter.len() <= MAX_BUCKETS,
            "the bucket map grew to {} entries",
            limiter.len()
        );

        for i in 0..1_000 {
            limiter.allow(&format!("{}-{i}", "x".repeat(MAX_TENANT_KEY_LEN * 4)));
        }
        assert!(
            limiter.len() <= MAX_BUCKETS,
            "oversized tenant names grew the bucket map to {} entries",
            limiter.len()
        );
    }

    #[test]
    fn tenant_that_keeps_sending_is_still_limited_after_a_flood() {
        let limiter = limiter(2, 0.0);
        assert!(limiter.allow("victim"));
        assert!(limiter.allow("victim"));
        assert!(!limiter.allow("victim"));

        for i in 0..50_000 {
            limiter.allow(&format!("flood-{i}"));
            assert!(
                !limiter.allow("victim"),
                "a tenant that keeps sending was let through at flood {i}"
            );
        }
    }

    #[test]
    fn a_refilled_bucket_is_evicted_without_denying_a_fresh_allowance() {
        let limiter = limiter(2, 1_000.0);
        for i in 0..MAX_BUCKETS {
            limiter.allow(&format!("tenant-{i}"));
        }
        // Every bucket has refilled to full, so the next insert must drop a full one.
        std::thread::sleep(Duration::from_millis(20));
        let before: Vec<String> = limiter
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();

        assert!(limiter.allow("newcomer"));
        assert_eq!(limiter.len(), MAX_BUCKETS, "the map grew past the cap");

        let after: Vec<String> = limiter
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        let evicted: Vec<&String> = before.iter().filter(|k| !after.contains(k)).collect();
        assert_eq!(evicted.len(), 1, "exactly one bucket should be evicted");
        // The tenant whose full bucket was dropped still gets its fresh allowance.
        assert!(
            limiter.allow(evicted[0]),
            "a tenant lost its allowance after its refilled bucket was evicted"
        );
    }
}
