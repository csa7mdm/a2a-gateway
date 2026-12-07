# Security Policy

## Supported Versions

Security fixes are applied to the latest minor release on `main` (`0.2.x`).

## Reporting a Vulnerability

Please report security issues privately using GitHub Security Advisories (`Security -> Advisories -> Report a vulnerability`) or by emailing `cs.a7md.m@gmail.com`.

- Do not open public GitHub issues for suspected vulnerabilities.
- Include reproduction steps, affected endpoint/JSON-RPC method, and impact.
- You will receive an acknowledgement within 48 hours and a remediation timeline once reproduced.

## Security Design Invariants

- Strict `application/json` and `application/*+json` media-type enforcement before body parsing (`-32005` CSRF simple-request defense).
- Constant-time Bearer token verification and per-tenant token-bucket rate limiting.
- Zero-PII structured telemetry (no prompts, request bodies, auth headers, or IP addresses logged).
