# PulseGuard — Real-Time API Traffic Anomaly & Guardrail System

PulseGuard is a production-grade, 3-service real-time API traffic anomaly detection and guardrail microservices monorepo designed to keep ML/DL inference strictly off the synchronous hot path.

## End-to-End Architecture Flow

```
Client / API Gateway
   │
   ├──(async ingest)──▶ api-telemetry-service (:8081, Java 21 / Spring Boot)
   │                       ├── 1. Validates payload & checks Redis SET NX EX on pulseguard:idemp:{event_id}
   │                       ├── 2. Skips duplicate retries (200 OK, deduplicated=true)
   │                       └── 3. Publishes unique events to Kafka topic `api.telemetry.v1`
   │                              (partitioned by `tenant_id`, acks=all, enable.idempotence=true)
   │                                      │
   │                                      ▼
   │                      anomaly-scorer (:8000, Python 3.12 / PyTorch -> ONNX Runtime CPU)
   │                       ├── 4. Consumes `api.telemetry.v1` and updates per-tenant Redis sliding
   │                       │      window (`pulseguard:win:{tenant_id}`) & 16-token call sequence
   │                       ├── 5. Runs CPU ONNX Transformer encoder + reconstruction error head
   │                       └── 6. Writes `pulseguard:risk:{tenant_id}` (JSON, TTL=15s) & refreshes
   │                              `pulseguard:scorer:heartbeat` (TTL=6s, every 1.0s)
   │
   └──(sync <2ms)─────▶ guardrail-policy-service (:8082, Java 21 / Spring Boot / Resilience4j)
                           ├── 7. Single Redis MGET (`pulseguard:risk:{tenant_id}` + `pulseguard:scorer:heartbeat`)
                           ├── 8. Combines ML risk score with 10s local sliding-window velocity/error rules
                           ├── 9. Returns {decision: ALLOW|THROTTLE|BLOCK, risk_score, source, model_version, reason}
                           └──10. Trips Resilience4j `redisRiskStore` Circuit Breaker on Redis/scorer failure
                                  and degrades cleanly to `FALLBACK_LOCAL_RULES`
```

## Repository Layout

- [docker-compose.yml](./docker-compose.yml) — Kafka 3.8.0 (KRaft mode, no ZooKeeper), Redis 7.4, Prometheus, and all 3 services with health checks
- [.env.example](./.env.example) — Documented environment defaults aligned with Docker Compose and service configurations
- [contracts/](./contracts/README.md) — Shared JSON Schemas (`api.telemetry.v1`, `tenant-risk-state.v1`, `guardrail-evaluate.v1`) and Redis keyspace conventions
- [infra/prometheus/prometheus.yml](./infra/prometheus/prometheus.yml) — Prometheus scrape configuration for all 3 services
- [services/api-telemetry-service/](./services/api-telemetry-service) — Java 21 telemetry ingestion service (`POST /v1/telemetry`)
- [services/anomaly-scorer/](./services/anomaly-scorer) — Synthetic traffic generator, PyTorch Transformer vs. `IsolationForest` offline `train.py`, ONNX exporter, and CPU Kafka consumer worker
- [services/guardrail-policy-service/](./services/guardrail-policy-service) — Java 21 synchronous policy evaluator (`POST /v1/evaluate`) with Resilience4j circuit breaker
- [scripts/benchmark.py](./scripts/benchmark.py) — End-to-end load, attack detection, and `anomaly-scorer` kill/fallback benchmark
- [.github/workflows/ci.yml](./.github/workflows/ci.yml) — GitHub Actions CI running Java Maven tests and Python ONNX/pytest suites

## Failure Modes & Graceful Degradation

| Failure Mode | Detection Mechanism | System Behavior | Recovery |
|---|---|---|---|
| **Duplicate telemetry retries** | Redis `SET pulseguard:idemp:{event_id} 1 NX EX 3600` | `api-telemetry-service` returns `200 OK` (`deduplicated: true`) and skips Kafka publish so sliding windows are not double-counted. If Kafka send fails after acquiring the key, the key is released so caller retries succeed. | Automatic per-event (`TTL=3600s`) |
| **Redis unavailable / timeout** | Lettuce command timeout (`200ms`) throws inside Resilience4j `redisRiskStore` | `api-telemetry-service` returns `503 Service Unavailable` to avoid un-deduplicated writes. `guardrail-policy-service` trips `redisRiskStore` to `OPEN` (after >=10 calls and >=50% failure rate in a 20-call window) and serves `FALLBACK_LOCAL_RULES` (`model_version: deterministic-fallback-v1`). Live normal requests receive `ALLOW`. | `redisRiskStore` waits `5000ms` in `OPEN`, probes `3` calls in `HALF_OPEN`, and closes automatically when Redis recovers. |
| **`anomaly-scorer` killed / stalled** | `pulseguard:scorer:heartbeat` (`TTL=6s`, refreshed every `1.0s`) expires or becomes older than `20000ms` | `RedisRiskReader` throws `ScorerUnavailableException`, tripping `redisRiskStore` to `OPEN` and routing `POST /v1/evaluate` to `FALLBACK_LOCAL_RULES` without blocking legitimate traffic. | Automatically transitions `OPEN -> HALF_OPEN -> CLOSED` once `anomaly-scorer` restarts and refreshes `pulseguard:scorer:heartbeat`. |
| **Stale per-tenant risk TTL** | `pulseguard:risk:{tenant_id}` expires after `RISK_TTL_SECONDS=15` (before `risk-staleness-ms=20000`) | If `pulseguard:scorer:heartbeat` is fresh, an expired or idle tenant's missing/older risk key returns `Optional.empty()` and evaluates cleanly against local sliding-window rules (`source: ML_AND_RULES`, `model_version: none-cold-start`) without tripping the global circuit breaker. | Refreshed on the tenant's next telemetry event. |
| **`FALLBACK_LOCAL_RULES` behavior** | In-memory per-tenant 10s ring buffer (`LocalSlidingWindowGuard`) | Evaluates deterministic RPS (`throttle >= 30.0`, `block >= 80.0`) and error-rate (`throttle >= 0.45`, `block >= 0.80` with `>= 5` samples) rules in memory so extreme floods are still throttled/blocked while normal traffic stays `ALLOW`. | Seamless return to `ML_AND_RULES` once `redisRiskStore` closes. |

## Configuration

Copy [.env.example](./.env.example) to `.env` if you want to customize ports, TTLs, thresholds, or Resilience4j settings (Docker Compose uses the same defaults automatically when `.env` is absent):

```bash
cp .env.example .env
```

## Runbook: Tests, Stack, Benchmark & Metrics

### 1. Run Unit Tests Locally (Per Service)

**`api-telemetry-service` (Java 21):**
```bash
cd services/api-telemetry-service
mvn test
```

**`guardrail-policy-service` (Java 21):**
```bash
cd services/guardrail-policy-service
mvn test
```

**`anomaly-scorer` (Python 3.12 — trains ONNX model + runs pytest & parity checks):**
```bash
cd services/anomaly-scorer
pip install -r requirements.txt
python train.py --artifact-dir ./artifacts --epochs 18
python -m pytest -q
```

### 2. Start the Full Stack (Docker Compose)

```bash
docker compose up --build -d
docker compose ps
```

### 3. Run End-to-End Benchmark & Fault-Injection Verification

```bash
python scripts/benchmark.py
```

`scripts/benchmark.py` verifies Redis `SET NX EX` idempotency, sends normal diurnal and attack traffic (credential stuffing, endpoint enumeration, 5xx floods), kills `anomaly-scorer` mid-run to verify `FALLBACK_LOCAL_RULES` and `resilience4j_circuitbreaker_state{state="open"} 1.0`, restarts `anomaly-scorer`, and reports measured p50/p95/p99 latencies and throughput.

### 4. Inspect Health & Prometheus Metrics

- **Service Health**:
  - `curl http://localhost:8081/actuator/health` (`api-telemetry-service`)
  - `curl http://localhost:8000/health` (`anomaly-scorer`)
  - `curl http://localhost:8082/actuator/health` (`guardrail-policy-service`)
- **Prometheus Scrape Endpoints**:
  - `curl http://localhost:8081/actuator/prometheus` (`telemetry_events_ingested_total`, `telemetry_events_deduplicated_total`, `telemetry_kafka_publish_failures_total`, `telemetry_ingest_latency_seconds`)
  - `curl http://localhost:8000/metrics` (`anomaly_scorer_events_total`, `anomaly_scorer_errors_total`, `anomaly_scorer_inference_seconds`, `anomaly_scorer_risk_score`, `anomaly_scorer_ready`)
  - `curl http://localhost:8082/actuator/prometheus` (`guardrail_decisions_total`, `guardrail_evaluate_latency_seconds`, `guardrail_risk_score`, `guardrail_fallback_invocations_total`, `guardrail_circuitbreaker_transitions_total`, `resilience4j_circuitbreaker_state`)
- **Prometheus UI / Targets**: `http://localhost:9090/targets`
