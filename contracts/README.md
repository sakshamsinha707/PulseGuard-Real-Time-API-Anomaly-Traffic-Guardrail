# PulseGuard Shared Contracts & Redis Key Conventions

## 1. Kafka Topic: `api.telemetry.v1`
- Partition key: `tenant_id` (ensures per-tenant ordering in Kafka partitions and downstream sliding-window state).
- Payload schema: [api.telemetry.v1.schema.json](./api.telemetry.v1.schema.json)
- Delivery guarantees: Producer configured with `acks=all`, `enable.idempotence=true`, retries enabled. Ingestion enforces Redis `SET NX EX` idempotency on `event_id`.

## 2. Redis Keyspace
| Key Pattern | Writer | Reader | TTL | Value Format |
|---|---|---|---|---|
| `pulseguard:idemp:{event_id}` | `api-telemetry-service` | `api-telemetry-service` | `3600s` (configurable) | `"1"` (`SET key 1 NX EX ttl`) |
| `pulseguard:win:{tenant_id}` | `anomaly-scorer` | `anomaly-scorer` | `120s` | Sorted Set (score = `timestamp_ms`, member = compact JSON/pipe event tuple) |
| `pulseguard:seq:{tenant_id}` | `anomaly-scorer` | `anomaly-scorer` | `120s` | List of recent discrete call-sequence token IDs (trimmed to last 16) |
| `pulseguard:risk:{tenant_id}` | `anomaly-scorer` | `guardrail-policy-service` | `20s` (configurable) | JSON matching [tenant-risk-state.v1.schema.json](./tenant-risk-state.v1.schema.json) |
| `pulseguard:scorer:heartbeat` | `anomaly-scorer` | `guardrail-policy-service` | `5s` (refreshed every `1.5s`) | Epoch milliseconds string |

## 3. Guardrail Synchronous Policy Contract
- Endpoint: `POST /v1/evaluate` on `guardrail-policy-service`
- Schema: [guardrail-evaluate.v1.schema.json](./guardrail-evaluate.v1.schema.json)
- Decisions: `ALLOW`, `THROTTLE`, `BLOCK`
