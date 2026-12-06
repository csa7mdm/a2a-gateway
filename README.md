# a2a-gateway

Lean, production-grade Rust A2A Edge Gateway designed for low-memory VMs (such as GCP Always Free `e2-micro`), with strict JSON media-type / CORS CSRF defense, zero-copy SSE streaming passthrough, per-tenant token-bucket rate limiting, Mizan zero-PII JSONL telemetry, and a stateless MCP 2.0 (`2026-07-28`) discovery facade.

## Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health/live` | Liveness probe |
| `GET /health/ready` | Readiness probe (reports healthy upstream agent count) |
| `GET /.well-known/agent-card.json` | Aggregated A2A v1.0 Agent Card merging healthy upstream skills |
| `POST /agents/{agent_id}` | JSON-RPC 2.0 & SSE proxy (default tenant) |
| `POST /{tenant}/agents/{agent_id}` | Multi-tenant JSON-RPC 2.0 & SSE proxy |
| `POST /mcp` | Stateless MCP 2.0 (`2026-07-28`) `server/discover` & `tools/list` facade |

## Quickstart

```bash
cp a2a-gateway.example.toml a2a-gateway.local.toml
cargo run --release -- a2a-gateway.local.toml
```

## Verification

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```
