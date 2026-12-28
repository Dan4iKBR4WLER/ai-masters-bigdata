# Proposal: HW1 Reproducible Docker Health Service

## Why

HW1 establishes a minimal, reproducible containerized HTTP service built from the repository root so that any clean checkout builds offline without external network access, starts rapidly, and responds reliably to health probes.

## What Changes

- Adds repository-root artifacts required for a reproducible container build: `Dockerfile`, a single pinned dependency lock file, the HTTP service source code, and `README.md` with standalone build and run commands.
- Pins every container base image (`FROM`, except `FROM scratch`) and external stage source (`COPY --from=...`) by immutable 64-hex SHA-256 digest while ensuring the final runtime stage uses a Python base image and omits `# syntax=...` directives.
- Guarantees offline Docker image builds without network access using either pre-cached `requirements.lock` / `uv.lock` dependencies or a zero-external-dependency build.
- Exposes an HTTP service listening on container port `8080` across all interfaces (`0.0.0.0`) that starts quickly and responds to `GET /health` within 2 seconds with HTTP `200` and a valid top-level JSON object containing `"status": "ok"`.

## Out of Scope

- Choice of a specific web framework or HTTP library (left to the implementer).
- Business-logic endpoints beyond `GET /health`, multi-container orchestration, databases, caches, ML pipelines, or monitoring stacks.

## Impact

- Self-contained Docker image built with context `.` from a clean repository commit and verified via `docker build`, detached `docker run` publishing port `8080`, and `GET /health`.
