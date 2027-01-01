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

/// Minimum Retry-After delay, also used when `requests_per_sec = 0.0` disables
/// refill and an exhausted bucket never recovers.
const MIN_RETRY_AFTER_SECS: u64 = 1;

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
        self.try_allow(tenant).is_ok()
    }

    /// Consume 1 token for `tenant`; when rate-limited, returns the number of
    /// seconds to wait before retrying.
    pub fn try_allow(&self, tenant: &str) -> Result<(), u64> {
        self.try_allow_at(tenant, Instant::now())
    }

    fn try_allow_at(&self, tenant: &str, now: Instant) -> Result<(), u64> {
        if self.burst <= 0.0 {
            return Ok(());
        }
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
        let result = self.consume(&mut bucket, now);
        map.insert(key.to_owned(), bucket);
        result
    }

    fn consume(&self, bucket: &mut Bucket, now: Instant) -> Result<(), u64> {
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rps).min(self.burst);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            Err(self.retry_after_secs(bucket.tokens))
        }
    }

    fn retry_after_secs(&self, tokens: f64) -> u64 {
        if self.rps <= 0.0 {
            return MIN_RETRY_AFTER_SECS;
        }
        let wait = ((1.0 - tokens) / self.rps).ceil();
        (wait as u64).max(MIN_RETRY_AFTER_SECS)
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
    use std::time::{Duration, Instant};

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

    #[test]
    fn token_bucket_exhausts_burst_and_refills() {
        let limiter = limiter(2, 0.5);
        let t0 = Instant::now();

        assert_eq!(limiter.try_allow_at("acme", t0), Ok(()));
        assert_eq!(limiter.try_allow_at("acme", t0), Ok(()));
        assert_eq!(limiter.try_allow_at("acme", t0), Err(2));
        assert_eq!(limiter.try_allow_at("other", t0), Ok(()));

        assert_eq!(
            limiter.try_allow_at("acme", t0 + Duration::from_secs(1)),
            Err(1)
        );
        assert_eq!(
            limiter.try_allow_at("acme", t0 + Duration::from_secs(2)),
            Ok(())
        );
        assert_eq!(
            limiter.try_allow_at("acme", t0 + Duration::from_secs(2)),
            Err(2)
        );

        let later = t0 + Duration::from_secs(60);
        assert_eq!(limiter.try_allow_at("acme", later), Ok(()));
        assert_eq!(limiter.try_allow_at("acme", later), Ok(()));
        assert_eq!(limiter.try_allow_at("acme", later), Err(2));
    }

    #[test]
    fn zero_refill_rate_uses_one_second_retry_after_fallback() {
        let zero_refill = limiter(1, 0.0);
        let t0 = Instant::now();

        assert_eq!(zero_refill.try_allow_at("acme", t0), Ok(()));
        assert_eq!(zero_refill.try_allow_at("acme", t0), Err(1));
        assert_eq!(
            zero_refill.try_allow_at("acme", t0 + Duration::from_secs(3_600)),
            Err(1)
        );

        let disabled = limiter(0, 0.0);
        for _ in 0..5 {
            assert_eq!(disabled.try_allow_at("acme", t0), Ok(()));
        }
    }

    #[test]
    fn json_content_type_accepts_json_and_plus_json_variants() {
        for valid in [
            "application/json",
            "application/json; charset=utf-8",
            "APPLICATION/A2A+JSON",
            "application/problem+json; charset=utf-8",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, valid.parse().unwrap());
            assert!(
                is_json_content_type(&headers),
                "expected valid JSON media type: {valid}"
            );
        }
    }

    #[test]
    fn json_content_type_rejects_missing_and_non_json_variants() {
        assert!(!is_json_content_type(&HeaderMap::new()));
        for invalid in [
            "text/plain",
            "application/x-www-form-urlencoded",
            "text/json",
            "application/+json",
            "application/json+xml",
            "application",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, invalid.parse().unwrap());
            assert!(
                !is_json_content_type(&headers),
                "expected rejected media type: {invalid}"
            );
        }
    }

    #[test]
    fn check_bearer_auth_enforces_scheme_length_and_token_match() {
        let open_cfg = AuthConfig {
            bearer_tokens: vec![],
        };
        assert!(check_bearer_auth(&HeaderMap::new(), &open_cfg));

        let cfg = AuthConfig {
            bearer_tokens: vec!["secret-one".to_string(), "secret-two".to_string()],
        };
        assert!(!check_bearer_auth(&HeaderMap::new(), &cfg));

        for bad in [
            "Basic c2VjcmV0LW9uZQ==",
            "Token secret-one",
            "Bearer wrong-token",
            "Bearer secret-on",
            "Bearer secret-one1",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::AUTHORIZATION, bad.parse().unwrap());
            assert!(
                !check_bearer_auth(&headers, &cfg),
                "expected rejected auth header: {bad}"
            );
        }

        for good in ["Bearer secret-one", "bearer secret-two"] {
            let mut headers = HeaderMap::new();
            headers.insert(header::AUTHORIZATION, good.parse().unwrap());
            assert!(
                check_bearer_auth(&headers, &cfg),
                "expected accepted auth header: {good}"
            );
        }
    }
}
