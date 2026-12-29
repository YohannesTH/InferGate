# InferGate

Step 11: a FastAPI gateway with load balancing, health-based replica management, SSE streaming, bounded queues, request deadlines, safe retries, API-key rate limits, Prometheus/Grafana metrics, Docker Compose, and Kubernetes manifests.

## Setup

Install [uv](https://docs.astral.sh/uv/), then run from the project directory:

```bash
uv sync
```

The `.python-version` file selects Python 3.11. `uv sync` creates `.venv` and installs the application and test dependencies.

## Run the tests

```bash
uv run pytest
```

The tests exercise gateway-to-backend HTTP forwarding, load balancing, health checks, SSE streaming, scheduler queueing, timeout/overload responses, safe retries, authentication, per-key rate limits, Prometheus metrics, Docker Compose configuration, and Kubernetes manifests using `httpx` ASGI transport and YAML parsing, so they do not need running servers or a GPU.

## Run with Docker Compose

Build and start the gateway, two mock backends, Prometheus, and Grafana:

```bash
docker compose up --build -d
```

Access the services:

- Gateway: `http://127.0.0.1:18000`
- Prometheus: `http://127.0.0.1:9090`
- Grafana: `http://127.0.0.1:3000`

The gateway is published on host port `18000` to avoid a common conflict on port `8000`; change the Compose port mapping if you prefer another host port. Grafana allows anonymous **Viewer** access for local development only. The default gateway keys are dummy development keys (`sk-test` and `sk-admin`); override `API_KEYS` through the environment or `.env` for other local setups.

Example authenticated request through Compose:

```bash
curl http://127.0.0.1:18000/v1/chat/completions \
  -H 'Authorization: Bearer sk-test' \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-model","messages":[{"role":"user","content":"Hello"}]}'
```

Useful commands:

```bash
docker compose logs -f gateway
docker compose down
```

Compose uses service DNS names: the gateway calls `mock-backend-1:8001` and `mock-backend-2:8001`, Prometheus scrapes `gateway:8000`, and Grafana reads `http://prometheus:9090`. The mock backends are not published to host ports.

## Run on Kubernetes

The `kubernetes/` manifests and root `kustomization.yaml` deploy the `infergate` namespace with two mock backends, one gateway, Prometheus, and Grafana. The root kustomization reuses the existing monitoring configuration files and generates the required ConfigMaps and development Secret.

For a local [kind](https://kind.sigs.k8s.io/) cluster, build and load the application image, then apply the manifests:

```bash
docker build -t infergate:latest .
kind load docker-image infergate:latest
kubectl apply -k .
kubectl -n infergate rollout status deployment/gateway
kubectl -n infergate rollout status deployment/prometheus
kubectl -n infergate rollout status deployment/grafana
```

For another cluster, push `infergate:latest` to a registry accessible by that cluster and update the Python Deployment image fields. The manifests use `imagePullPolicy: IfNotPresent` for local development.

Preview the rendered resources without applying them:

```bash
kubectl kustomize .
```

Expose services locally with separate terminal commands:

```bash
kubectl -n infergate port-forward service/gateway 8000:8000
kubectl -n infergate port-forward service/prometheus 9090:9090
kubectl -n infergate port-forward service/grafana 3000:3000
```

The gateway is then available at `http://127.0.0.1:8000`; use the same Bearer authentication header as in the Compose example.

The root kustomization contains dummy development API keys. For non-development use, replace the `secretGenerator` entry with a separately managed `infergate-secrets` Secret and do not commit real credentials. These are development manifests without persistent volumes, production RBAC, or autoscaling policies.

The gateway defaults to one replica because its scheduler, rate limiter, and metrics are per pod. Scaling gateway pods multiplies those local limits; strict global limits require shared state or an external rate limiter. The two mock backends have separate Deployments and Services so the gateway can balance between them.

## Run without Docker Compose

Run these commands in three separate terminals from the project directory.

Terminal 1 — mock backend replica on port 8001:

```bash
uv run uvicorn app.mock_backend:app --host 127.0.0.1 --port 8001
```

Terminal 2 — second mock backend replica on port 8002:

```bash
uv run uvicorn app.mock_backend:app --host 127.0.0.1 --port 8002
```

Terminal 3 — public gateway on port 8000:

```bash
API_KEYS=sk-test:60,sk-admin:120 MOCK_BACKEND_URLS=http://127.0.0.1:8001,http://127.0.0.1:8002 uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
```

`MOCK_BACKEND_URLS` is a comma-separated list of backend replica URLs. If it is unset, the gateway uses `MOCK_BACKEND_URL` for single-replica compatibility, defaulting to `http://127.0.0.1:8001`.

Each mock backend exposes `GET /health`. The gateway checks all replicas at startup and then periodically. These settings can be changed when starting the gateway:

```bash
HEALTH_CHECK_INTERVAL_SECONDS=2 HEALTH_CHECK_TIMEOUT_SECONDS=1 API_KEYS=sk-test:60,sk-admin:120 MOCK_BACKEND_URLS=http://127.0.0.1:8001,http://127.0.0.1:8002 uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
```

A failed health check removes a replica from new request routing. A later successful check restores it. If no healthy replicas remain, the chat endpoint returns HTTP 503.

## Authentication and per-key rate limits

`API_KEYS` is required at gateway startup. It is a comma-separated list of `key:requests_per_minute` entries, for example:

```bash
API_KEYS=sk-test:60,sk-admin:120
```

The keys above are dummy development credentials. Clients must send:

```text
Authorization: Bearer <api-key>
```

Missing or invalid credentials return HTTP 401. Each key has an independent fixed 60-second rate-limit window. Exceeding that key's limit returns HTTP 429 without affecting other keys. The limit counts client requests, not backend retries. The mock backend is an internal development service and should remain on a private network.

## Overload protection and timeouts

The gateway has one global scheduler per process:

- `MAX_IN_FLIGHT_REQUESTS` limits active requests across all replicas; default `100`.
- `MAX_QUEUED_REQUESTS` limits the FIFO waiting queue; default `100`. A value of `0` disables waiting.
- `REQUEST_TIMEOUT_SECONDS` sets the request deadline; default `30` seconds.

For example:

```bash
MAX_IN_FLIGHT_REQUESTS=10 MAX_QUEUED_REQUESTS=20 REQUEST_TIMEOUT_SECONDS=5 MAX_RETRIES=2 API_KEYS=sk-test:60,sk-admin:120 MOCK_BACKEND_URLS=http://127.0.0.1:8001,http://127.0.0.1:8002 uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Requests beyond the active limit wait in the bounded queue. If the queue is full, the gateway returns HTTP 429. If the deadline expires while waiting for capacity or receiving the backend response, it returns HTTP 504. The deadline covers queue waiting plus backend response startup; non-streaming requests include the full backend response. Established SSE streams are allowed to finish or disconnect and hold their scheduler capacity until then. Health checks retain their separate `HEALTH_CHECK_TIMEOUT_SECONDS` setting.

## Safe retries

`MAX_RETRIES` sets the number of retries after the initial attempt; default `2` (up to three total attempts). Retries are immediate and share the original request deadline.

Only transient transport failures and backend HTTP 500, 502, 503, and 504 responses are retried. The gateway does not retry local HTTP 429/503 states, request validation errors, invalid backend responses, or non-retryable backend statuses.

Non-streaming responses are returned only after a valid backend response arrives. For streaming, the gateway buffers the first backend chunk before returning the response. Retries are allowed only before that first chunk is committed for delivery; once streaming starts, a later failure is not retried, preventing duplicate output.

For Docker Compose, the public API is available at `http://127.0.0.1:18000`. For the non-Docker commands above, use `http://127.0.0.1:8000`.

## Example non-streaming request

```bash
curl http://127.0.0.1:18000/v1/chat/completions \
  -H 'Authorization: Bearer sk-test' \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "mock-model",
    "messages": [
      {"role": "user", "content": "Hello"}
    ]
  }'
```

The mock response content is `Mock response to: Hello`.

## Example streaming request

```bash
curl -N http://127.0.0.1:18000/v1/chat/completions \
  -H 'Authorization: Bearer sk-test' \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "mock-model",
    "messages": [
      {"role": "user", "content": "Hello"}
    ],
    "stream": true
  }'
```

The response uses `text/event-stream`. Each `data:` event contains a `chat.completion.chunk` JSON object with a `delta`; the first delta includes the assistant role. The final chunk has `finish_reason: "stop"`, followed by:

```text
data: [DONE]
```

The mock backend emits fixed-size content chunks so streaming can be tested without a model or GPU.

## Metrics and Grafana

The gateway exposes `GET /metrics` for Prometheus:

```bash
curl http://127.0.0.1:18000/metrics
```

Metrics include chat request counts and response-status labels, time to response headers, active and queued scheduler requests, and replica health. Metrics are local to each gateway process; scrape every gateway replica when running multiple gateways. Streaming duration measures time to response headers, not the full body lifetime.

For Compose, `prometheus/prometheus.yml` scrapes `gateway:8000` through the Compose network. If Prometheus runs directly on the host instead of in Compose, change the target to `127.0.0.1:8000` for the non-Docker gateway or `host.docker.internal:18000` for the published Compose gateway.

Grafana provisioning is included:

- `grafana/provisioning/datasources/prometheus.yml` configures the `prometheus` datasource.
- `grafana/provisioning/dashboards/dashboard.yml` loads dashboards from `/var/lib/grafana/dashboards`.
- `grafana/dashboards/infergate.json` defines request rate, 5xx rate, p95 response-header latency, active/queued requests, and replica-health panels.

Compose mounts these provisioning files and uses the service name `prometheus` for the datasource. Grafana is available at `http://127.0.0.1:3000` with anonymous Viewer access for local development. For a directly running Grafana/Prometheus setup, change the datasource URL to `http://127.0.0.1:9090`.

## Current scope

- The gateway and mock backends run as separate FastAPI services.
- The gateway uses a shared async `httpx.AsyncClient` and closes it during application shutdown.
- Each request is assigned to a healthy replica with the fewest in-flight requests; equal-load replicas use round-robin tie-breaking.
- A global bounded FIFO scheduler limits active requests and queued requests.
- Queue saturation returns HTTP 429; expired request deadlines return HTTP 504.
- Transient backend failures are retried within the original deadline, but never after streaming output is committed.
- Bearer API-key authentication and independent per-key fixed-window rate limits are enforced at the gateway.
- Prometheus metrics and a provisioned Grafana dashboard are included.
- `Dockerfile` and `docker-compose.yml` run the gateway, two mock replicas, Prometheus, and Grafana.
- Kubernetes manifests and root Kustomize configuration deploy the same application and monitoring stack.
- Streaming requests hold scheduler and load-balancer capacity until the response finishes or disconnects, with idempotent cleanup.
- Health checks automatically remove and restore replicas.
- Supports non-streaming chat completions and SSE streaming with `system`, `user`, and `assistant` messages.
- Returns HTTP 502 when the selected backend request fails or returns an invalid response, and HTTP 503 when no healthy replica is available.
- Does not yet include a real vLLM backend.
