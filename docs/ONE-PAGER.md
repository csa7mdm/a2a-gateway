# a2a-gateway — One-Pager

## Problem
Enterprise AI teams adopting Google's **A2A v1.0** and **MCP 2.0** protocols face heavy JVM/Go/Node API gateways (`250–800 MB` RAM) and exposed localhost/edge CSRF attack surfaces.

## Solution
`a2a-gateway` is a lean, zero-bloat **Rust** A2A v1.0 + stateless MCP 2.0 edge gateway engineered for Always-Free edge VMs (`e2-micro`), enforcing strict `application/json` CSRF defenses (`-32005`), constant-time Bearer auth, per-tenant rate limiting, zero-copy SSE streaming, and zero-PII JSONL telemetry.

## Verified Proof
- **Throughput & Footprint:** `973.6 RPS`, `8.99 ms` p50 latency, `< 13.5 MB` RAM.
- **Traction:** `17★`, `2` forks, `605` views (`516` unique), Show HN, published on `crates.io`, and 2 upstream Linux Foundation `a2aproject/a2a-rs` PRs (`#624`, `#625`).
- **Supply-Chain Security:** OpenSSF Scorecard + CodeQL Rust SAST + SHA-pinned CI + SLSA build provenance attestations.
