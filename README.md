# a2a-gateway

[![CI](https://github.com/csa7mdm/a2a-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/csa7mdm/a2a-gateway/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/a2a-gateway.svg)](https://crates.io/crates/a2a-gateway)
[![Crates.io downloads](https://img.shields.io/crates/d/a2a-gateway.svg)](https://crates.io/crates/a2a-gateway)
[![GitHub stars](https://img.shields.io/github/stars/csa7mdm/a2a-gateway.svg)](https://github.com/csa7mdm/a2a-gateway/stargazers)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/csa7mdm/a2a-gateway)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/csa7mdm/a2a-gateway/badge)](https://scorecard.dev/viewer/?uri=github.com/csa7mdm/a2a-gateway)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18983/badge)](https://www.bestpractices.dev/projects/18983)

Lean, production-grade **Rust A2A (Agent2Agent v1.0) Edge Gateway** engineered for low-memory VMs (such as GCP Always Free `e2-micro`), featuring:

- **Strict Edge Media-Type / CSRF Defense:** Enforces `application/json` or `application/*+json` (including `application/a2a+json`) before body parsing, blocking cross-origin `text/plain` and form-encoded CORS simple requests with JSON-RPC `-32005` (`CONTENT_TYPE_NOT_SUPPORTED`).
- **Constant-Time Auth & Per-Tenant Rate Limiting:** Optional Bearer token verification + lightweight token-bucket rate limiter per tenant (`/{tenant}/agents/{agent_id}`).
- **Dynamic Agent Discovery & Aggregated Card:** Discovers upstream `/.well-known/agent-card.json` endpoints and serves a deterministic aggregated A2A v1.0 Agent Card.
- **Zero-Copy SSE Streaming Passthrough:** Proxies `SendStreamingMessage` / `text/event-stream` responses chunk-by-chunk with no buffering.
- **Zero-PII Mizan Telemetry:** Emits structured JSONL metrics (`ts_ms`, `tenant`, `agent_id`, `rpc_method`, `status`, `streaming`, `latency_ms`, `bytes_in`, `bytes_out`) — never logs message bodies, prompts, headers, or IP addresses.
- **Stateless MCP 2.0 (`2026-07-28`) Discovery Facade:** Exposes registered healthy A2A skills via `POST /mcp` (`server/discover` and `tools/list`) with `cacheScope` and `ttlMs`.
- **Optional `langextract-agent` Binary (`--features langextract-agent`):** Ships a zero-LLM-cost A2A v1.0 agent powered by [`langextract-core`](https://crates.io/crates/langextract-core) for deterministic text cleaning, chunking, and snippet grounding.

## Real Production Benchmark (GCP Always Free `e2-micro`, 1 GB RAM)

Measured live on `mizan-cloud-prod` (`e2-micro`, `us-central1`, 300 concurrent `SendMessage` JSON-RPC requests at concurrency=10, full round-trip `a2a-gateway` -> `langextract-agent` -> `langextract-core 0.3.0` + JSONL telemetry):

| Metric | Measured Value |
|---|---:|
| **Throughput** | **973.6 RPS** (`300 reqs` in `0.308s`) |
| **End-to-End Latency (p50 / p95 / p99)** | **8.99 ms / 18.24 ms / 25.21 ms** |
| **`langextract-core` Compute (p50 / p95 / p99)** | **25 us / 41 us / 71 us** |
| **`a2a-gateway` RSS (idle / post-bench)** | **5.4 MB / 6.5 MB** |
| **`langextract-agent` RSS (idle / post-bench)** | **4.0 MB / 6.8 MB** |
| **Combined Stack Memory** | **< 13.5 MB RSS** |

## Live Demo (Try It Now)

```bash
# 1. Aggregated A2A v1.0 Agent Card
curl -s https://a2a.35-209-222-203.sslip.io/.well-known/agent-card.json

# 2. Stateless MCP 2.0 (2026-07-28) Discovery
curl -s -X POST https://a2a.35-209-222-203.sslip.io/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"server/discover"}'

# 3. Live A2A v1.0 SendMessage (clean, chunk & ground snippets via langextract-core)
curl -s -X POST https://a2a.35-209-222-203.sslip.io/agents/langextract \
  -H "Content-Type: application/json" \
  -H "A2A-Version: 1.0" \
  -d '{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"demo-1","role":"ROLE_USER","parts":[{"text":"Rust A2A Edge Gateway runs in 5.4 MB RSS on GCP e2-micro."}]},"metadata":{"maxChars":120,"overlap":10,"snippets":["5.4 MB RSS"]}}}'
```

## Install & Run

```bash
# Install from crates.io
cargo install a2a-gateway

# Or build with the optional LangExtract A2A v1.0 agent
cargo install a2a-gateway --features langextract-agent

# Run with config
cp a2a-gateway.example.toml a2a-gateway.local.toml
a2a-gateway a2a-gateway.local.toml
```

> **Running `a2a-gateway` in front of your agents?** If the sub-14 MB RSS footprint or A2A + MCP discovery helped your deployment, a [GitHub star](https://github.com/csa7mdm/a2a-gateway/stargazers) helps other edge-agent builders find it (and [open an issue](https://github.com/csa7mdm/a2a-gateway/issues/new) if an upstream agent card behaves unexpectedly).

### Docker Compose quickstart

A minimal Compose stack (gateway plus two sample `langextract-agent`
instances, zero-PII telemetry on) lives in
[`deploy/docker-compose.yml`](deploy/docker-compose.yml):

```bash
docker compose -f deploy/docker-compose.yml up --build
curl -s http://localhost:8090/health/ready
curl -s http://localhost:8090/.well-known/agent-card.json
```

The gateway config for the stack is
[`deploy/a2a-gateway.compose.toml`](deploy/a2a-gateway.compose.toml);
point its `[[agents]]` entries at your own A2A agents to front them
instead of the samples. It is unauthenticated for local use only.

## Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health/live` | Liveness probe |
| `GET /health/ready` | Readiness probe (reports healthy upstream agent count) |
| `GET /.well-known/agent-card.json` | Aggregated A2A v1.0 Agent Card merging healthy upstream skills |
| `POST /agents/{agent_id}` | JSON-RPC 2.0 & SSE proxy (default tenant) |
| `POST /{tenant}/agents/{agent_id}` | Multi-tenant JSON-RPC 2.0 & SSE proxy |
| `POST /mcp` | Stateless MCP 2.0 (`2026-07-28`) `server/discover` & `tools/list` facade |

## Verification

```bash
cargo test --all-targets --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --check
```

---

## Maqam & Mizan Open-Source Ecosystem

Part of the zero-bloat, production-hardened AI infrastructure suite built by [Ahmed Mustafa (`csa7mdm`)](https://github.com/csa7mdm):

| Project | Role | Measured Proof |
|---|---|---|
| [**a2a-gateway**](https://github.com/csa7mdm/a2a-gateway) | Rust A2A v1.0 + MCP 2.0 edge gateway | `973.6 RPS` in `13.5 MB` RAM · OpenSSF Scorecard |
| [**langextract-core**](https://github.com/csa7mdm/langextract-core) | Zero-unsafe Rust/PyO3 drop-in for `google/langextract` | `153.8x` faster (`15.35s -> 99.8ms`) · `360 KB` |
| [**maqam-proof**](https://github.com/csa7mdm/maqam-proof) | Zero-knowledge RFC 3161 / OTS / C2PA proof engine | `55,944 RPS` SQLite WAL · `92.4 KB` WASM |
| [**mizan (`mizan-os`)**](https://github.com/csa7mdm/mizan) | Local-first 5-agent control plane & SQLite FTS5 MCP hub | `94%` prefix token cut · `1,142` npm/wk |
| [**maqam-pulse**](https://github.com/csa7mdm/maqam-pulse) | Pure-Rust zero-dep Windows monitor + Cloudflare MCP hub | `565 KB` binary (`0` crates) |
| [**DotNetDevMCP**](https://github.com/csa7mdm/DotNetDevMCP) | Roslyn compiler-level MCP server for .NET solutions | `1,564` NuGet downloads · `.NET 10` |
| [**Safy**](https://claude.ai/directory/connectors/safy) | Official Claude Connector + RTL budgeting PWA | `#16 / 3,055` Finance MCPs on Serverdex |

<!-- maqam-suite:start -->
---

## Part of the Maqam Local-First Suite

> If **`a2a-gateway`** saved you time, tokens, or debugging hours, a **Star** helps other engineers discover it.

| Tool | What It Solves | Quickstart |
| :--- | :--- | :--- |
| [mizan](https://github.com/csa7mdm/mizan) | 94% fewer prefix tokens across 5 AI coding agents (Node 24 + SQLite FTS5 MCP) | `npx mizan-os` |
| [a2a-gateway](https://github.com/csa7mdm/a2a-gateway) *(this repo)* | 973.6 RPS in 13.5 MB RAM Rust A2A v1.0 + MCP 2.0 edge gateway | `cargo install a2a-gateway` |
| [DotNetDevMCP](https://github.com/csa7mdm/DotNetDevMCP) | 32 Roslyn compiler-backed .NET 10 tools for AI coding agents | `dotnet tool install -g DotNetDevMCP` |
| [langextract-core](https://github.com/csa7mdm/langextract-core) | 153x faster zero-unsafe Rust source grounding (Arabic + CJK) | `pip install langextract-core` |
| [maqam-proof](https://github.com/csa7mdm/maqam-proof) | Offline zero-knowledge Proof-of-Creation (Rust + WASM + RFC 3161) | [maqam.dev](https://maqam.dev) |
| [maqam-pulse](https://github.com/csa7mdm/maqam-pulse) | 801 KB pure-Rust zero-crate Win11 calm monitor & WASAPI spectrum | [Releases](https://github.com/csa7mdm/maqam-pulse/releases) |
| [rust-dev-mcp](https://github.com/csa7mdm/rust-dev-mcp) | 331.5 KB pure-Rust zero-dep MCP server for Rust codebases | `cargo install rust-dev-mcp` |

Built in Cairo by [Ahmed Mustafa](https://github.com/csa7mdm) · [maqam.dev](https://maqam.dev)
<!-- maqam-suite:end -->
