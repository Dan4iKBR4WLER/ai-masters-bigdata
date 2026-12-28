# health-service Specification

## Purpose

TBD - created by archiving change hw1-health-service. Update Purpose after archive.

## Requirements

### Requirement: Repository root deliverables and clean commit reproducibility
HW1 SHALL place `Dockerfile`, a pinned dependency lock file, the service source code, and `README.md` in the repository root so that a clean checkout of the submitted commit on branch `main` builds without missing files.

#### Scenario: Clean checkout contains all required root artifacts
- **WHEN** a fresh working tree is checked out from the submitted commit on branch `main`
- **THEN** the repository root contains `Dockerfile`, the HTTP service source code, `README.md`, and at least one allowed dependency lock file
- **AND** every file referenced by `COPY` or `ADD` instructions in `Dockerfile` is committed in that revision so `docker build --tag hw1 .` succeeds without missing-file errors.

### Requirement: Digest-pinned Dockerfile with Python final stage and no custom syntax
`Dockerfile` SHALL pin every non-`scratch` `FROM` image and every external `COPY --from=<image>` image by 64-character SHA-256 digest, SHALL use a Python base image in the final stage, and SHALL NOT declare `# syntax=...`.

#### Scenario: Single-stage or multi-stage Dockerfile digest enforcement
- **WHEN** `Dockerfile` is inspected statically before building
- **THEN** it contains at least one `FROM` instruction and has no `# syntax=...` parser directive in its header so the built-in Docker build frontend is used
- **AND** every `FROM` instruction (supporting optional `--platform=...`, other than `FROM scratch`) and every external `COPY --from=<image>` pins its image as `<image>@sha256:<64 hex characters>` rather than a mutable tag alone
- **AND** the final runtime stage uses a Python base image (such as `python:3.12-slim@sha256:...`).

### Requirement: Pinned dependency lock file and offline image build
The repository root SHALL contain a dependency lock file from the allowed list, and the Docker image SHALL build cleanly with network access disabled within 600 seconds.

#### Scenario: Allowed lock file formats and zero-dependency case
- **WHEN** the repository root is checked for dependency locking
- **THEN** it contains a lock file from the allowed set: `uv.lock`, `poetry.lock`, `Pipfile.lock`, `requirements.lock`, `package-lock.json`, `npm-shrinkwrap.json`, `pnpm-lock.yaml`, `yarn.lock`, `Cargo.lock`, or `go.sum`
- **AND** if the service uses only the Python standard library, a valid minimal lock file (for example, `uv.lock` with `version = 1`) is still present in the repository root.

#### Scenario: Offline build completes within build budget
- **WHEN** `docker build --network=none --label <run_label> --tag <image> .` runs from the repository root
- **THEN** the build succeeds within 600 seconds without downloading external images or packages over the network
- **AND** if `uv.lock` is used to install locked packages, `Dockerfile` includes `COPY --from=ghcr.io/astral-sh/uv@sha256:<64-hex-digest> /uv /usr/local/bin/uv` to consume pre-cached packages; if `requirements.lock` is used, dependencies install from the pre-cached environment; if another allowed lock file is used, the build requires no external package downloads.

### Requirement: Fast container startup and HTTP health endpoint contract
When launched detached with port `8080` published, the container SHALL stay running, bind `0.0.0.0:8080`, and answer `GET /health` within 2 seconds of launch with HTTP `200` and a valid JSON object containing `"status": "ok"`.

#### Scenario: Detached container serves GET /health within 2 seconds
- **WHEN** the built image is launched with `docker run --detach --publish 127.0.0.1::8080 <image>` and the mapped host port is queried via `docker port <container> 8080/tcp`
- **THEN** the container stays alive in the foreground, exposes TCP port `8080` bound to `0.0.0.0` (not container-local `127.0.0.1`), and begins serving requests immediately
- **AND** `GET http://127.0.0.1:<host_port>/health` completes within 2 seconds (measured from initial probe against the newly launched container, not image build time) with HTTP status `200`
- **AND** the response body is at most `65536` bytes and is a single strictly valid top-level JSON object (no trailing non-whitespace characters) containing exactly one `"status"` key with string value `"ok"` (additional valid JSON keys are permitted).

### Requirement: README standalone build and run commands
`README.md` in the repository root SHALL include standalone lines for the standard `docker build` command with context `.` and the `docker run` command publishing port `8080`.

#### Scenario: README documents line-anchored build and run commands
- **WHEN** `README.md` in the repository root is inspected
- **THEN** it contains a standalone line beginning with `docker build` (optional leading whitespace) and ending with build context `.` (for example, `docker build --tag hw1 .`)
- **AND** it contains a standalone line beginning with `docker run` (optional leading whitespace) that publishes port `8080` (for example, `docker run --publish 8080:8080 hw1`)
- **AND** running those commands builds the image from the repository root and exposes `GET /health` on port `8080`.
