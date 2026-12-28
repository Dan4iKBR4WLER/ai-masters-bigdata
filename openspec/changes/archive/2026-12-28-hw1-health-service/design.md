# Design: HW1 Reproducible Docker Health Service

This document captures non-mandatory implementation guidance. All mandatory observable behavior is specified in `specs/health-service/spec.md`.

## Recommended Runtime and Offline Build Strategy

- **Base image**: pin a Python 3.12 runtime image by digest (for example, `python:3.12-slim@sha256:<64-hex-digest>` obtained via `docker inspect --format '{{index .RepoDigests 0}}' python:3.12-slim`).
- **HTTP server implementation**: the HTTP library choice is open to the implementer. Using the Python standard library (`http.server`) minimizes image size, starts well within the 2-second cold-start budget, and requires no external packages during offline builds. A lightweight framework pinned in `requirements.lock` or `uv.lock` is also valid if startup stays well under 2 seconds.
- **Network binding**: bind the server to `0.0.0.0:8080` inside the container (not `127.0.0.1:8080`) so published host ports (`-p 127.0.0.1::8080` or `--publish 8080:8080`) forward requests cleanly, and declare `EXPOSE 8080`.
- **Lock file with zero external dependencies**: even when using only the Python standard library, keep a minimal valid lock file in the repository root (such as `uv.lock` containing `version = 1` or a minimal `requirements.lock`).
- **Using `uv.lock` with external packages**: include `COPY --from=ghcr.io/astral-sh/uv@sha256:<64-hex-digest> /uv /usr/local/bin/uv` so offline builds install from pre-cached packages without network access.
- **Optional Compose**: a Compose file may be added for local convenience, while root `Dockerfile`, `docker build`, and `docker run` remain the required interface.
