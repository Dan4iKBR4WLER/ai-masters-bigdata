# Tasks: HW1 Reproducible Docker Health Service

## 1. Service Implementation
- [ ] Implement an HTTP service in the repository root (HTTP library of choice) binding to `0.0.0.0` on port `8080` with fast startup.
- [ ] Implement `GET /health` returning HTTP `200` and a top-level JSON object (`<= 65536` bytes) containing `"status": "ok"` within 2 seconds of container start.

## 2. Reproducible Container and Dependencies
- [ ] Add a pinned dependency lock file in the repository root from the allowed list (`uv.lock`, `poetry.lock`, `Pipfile.lock`, `requirements.lock`, `package-lock.json`, `npm-shrinkwrap.json`, `pnpm-lock.yaml`, `yarn.lock`, `Cargo.lock`, or `go.sum`), including a minimal lock file when using only the standard library.
- [ ] Write a root `Dockerfile` with build context `.`, omitting `# syntax=...`, pinning every non-`scratch` `FROM` and external `COPY --from=...` image by `@sha256:<64-hex>`, declaring port `8080`, and using a Python base image in the final stage.
- [ ] Verify offline build (`docker build --network=none --tag hw1 .`) succeeds within 600 seconds (including digest-pinned `COPY --from=ghcr.io/astral-sh/uv@sha256:... /uv /usr/local/bin/uv` if installing locked packages from `uv.lock`).

## 3. Documentation
- [ ] Document standalone `docker build` (ending with `.`) and `docker run` (publishing port `8080`) commands in the root `README.md`.

## 4. Verification
- [ ] Verify clean checkout build, detached launch (`docker run --detach --publish 127.0.0.1::8080`), `GET /health` returning HTTP `200` and valid top-level JSON `{"status":"ok"}` within 2 seconds, and clean removal of test containers and images.
- [ ] Validate the OpenSpec package strictly (`openspec list` shows only `hw1-health-service`; `openspec validate hw1-health-service --strict --no-interactive`).
