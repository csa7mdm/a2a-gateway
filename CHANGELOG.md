# Changelog

Notable changes in each release of a2a-gateway. Versions follow [Semantic Versioning](https://semver.org/).

## Unreleased

- Dependency updates, including `toml` 1.2 (#4) and `tower-http` 0.7 (#3).

## [0.2.2] - 2027-01-01

### Security

- Added `Retry-After` header to `429` rate-limit responses with token-bucket tests (#43), contributed by `@shiwng`.
- Added mutation-killer unit tests for `is_json_content_type` and `check_bearer_auth` guards (#42).

### Fixed

- Mark upstream agents unhealthy immediately on `502` connect failures and run a periodic background `refresh_cards` loop so `/health/ready`, the aggregated Agent Card, and MCP `tools/list` stay in sync (#42, fixes `#32`, reported by `@rxolve`).

## [0.2.1] - 2026-12-20

### Security

- Fixed memory exhaustion in the per-tenant rate limiter ([GHSA-2wr4-wjwg-pqr4](https://github.com/csa7mdm/a2a-gateway/security/advisories/GHSA-2wr4-wjwg-pqr4)). The limiter kept one entry for every tenant name a caller sent and never removed any. It now holds at most 10,000 entries and limits the length of stored names (#23). Reported and fixed by Lakshitha Dananjaya (@devsoniclk). Please upgrade from 0.1.0 or 0.2.0.
- Tenant names are reduced to safe characters before they are written to logs (#9).

### Added

- Docker Compose quickstart with two sample agents (#22), by @kanalia7355.
- `/healthz` as another address for the health check (#13).
- Optional receipts: a SHA-256 digest of each request and response in the `X-Maqam-Receipt-Sha256` header. Off by default (#9).
- Signed build provenance attestations for release files (#6).

### Changed

- Telemetry lines now use the `mizan.event.v1` format (#9). Update any tool that reads the old fields.

## [0.2.0] - 2026-12-06

### Added

- Optional `langextract-agent` binary, behind the feature of the same name. It cleans, chunks and grounds text over A2A without calling a language model.
- A systemd unit for that agent.

## [0.1.0] - 2026-12-06

First release.

- Proxy for the Agent2Agent protocol (JSON-RPC 2.0), with streaming responses.
- Agent discovery and one combined agent card.
- Optional Bearer token check and a rate limit for each tenant.
- Requests that are not JSON are refused before they reach an agent.
- MCP discovery endpoint.
- Telemetry without message bodies, headers or IP addresses.

[0.2.1]: https://github.com/csa7mdm/a2a-gateway/releases/tag/v0.2.1
[0.2.0]: https://github.com/csa7mdm/a2a-gateway/releases/tag/v0.2.0
[0.1.0]: https://github.com/csa7mdm/a2a-gateway/releases/tag/v0.1.0
