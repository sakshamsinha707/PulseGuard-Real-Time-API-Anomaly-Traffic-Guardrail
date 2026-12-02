#!/usr/bin/env python3
"""End-to-end traffic, attack, and fault-injection benchmark for PulseGuard."""

from __future__ import annotations

import argparse
import concurrent.futures
import http.client
import json
import random
import re
import subprocess
import threading
import time
import urllib.request
import uuid
from collections import Counter
from typing import Any


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def wait_for_health(url: str, name: str, timeout_s: float = 90.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if 200 <= resp.status < 300:
                    print(f"[health] {name} UP ({url})")
                    return
        except Exception:
            pass
        time.sleep(1.5)
    raise RuntimeError(f"Timed out waiting for {name} at {url}")


class KeepAliveClient:
    """Thread-local persistent HTTP/1.1 client for low-overhead latency measurement."""

    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.local = threading.local()

    def _conn(self) -> http.client.HTTPConnection:
        conn = getattr(self.local, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=10.0)
            self.local.conn = conn
        return conn

    def post_json(self, path: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any], float]:
        body = json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json", "Connection": "keep-alive"}
        t0 = time.perf_counter()
        for attempt in range(2):
            conn = self._conn()
            try:
                conn.request("POST", path, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                dt_ms = (time.perf_counter() - t0) * 1000.0
                parsed = json.loads(raw.decode("utf-8")) if raw else {}
                return resp.status, parsed, dt_ms
            except (http.client.HTTPException, OSError):
                conn.close()
                self.local.conn = None
                if attempt == 1:
                    raise
        raise RuntimeError("Unreachable")


def verify_idempotency(telemetry_client: KeepAliveClient) -> None:
    eid = f"idemp-check-{uuid.uuid4().hex}"
    payload = {
        "event_id": eid,
        "tenant_id": "tenant-idemp-check",
        "endpoint_group": "health",
        "method": "GET",
        "status_code": 200,
        "latency_ms": 4.2,
        "request_bytes": 0,
        "response_bytes": 64,
        "timestamp_ms": int(time.time() * 1000),
    }
    s1, b1, _ = telemetry_client.post_json("/v1/telemetry", payload)
    s2, b2, _ = telemetry_client.post_json("/v1/telemetry", payload)
    assert s1 == 202 and b1.get("deduplicated") is False, f"Unexpected first response: {s1} {b1}"
    assert s2 == 200 and b2.get("deduplicated") is True, f"Unexpected duplicate response: {s2} {b2}"
    print("[check] Redis SET NX EX idempotency verified (202 new -> 200 deduplicated)")


def run_concurrent_telemetry(
    client: KeepAliveClient,
    events: list[dict[str, Any]],
    workers: int,
) -> tuple[list[float], float, Counter]:
    latencies: list[float] = []
    statuses: Counter = Counter()
    t0 = time.perf_counter()

    def send_one(ev: dict[str, Any]) -> tuple[int, float]:
        status, _, dt_ms = client.post_json("/v1/telemetry", ev)
        return status, dt_ms

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for status, dt_ms in pool.map(send_one, events):
            statuses[status] += 1
            latencies.append(dt_ms)

    elapsed = time.perf_counter() - t0
    rps = len(events) / max(elapsed, 1e-6)
    return latencies, rps, statuses


def run_concurrent_evaluate(
    client: KeepAliveClient,
    requests: list[dict[str, Any]],
    workers: int,
) -> tuple[list[float], float, Counter, Counter]:
    latencies: list[float] = []
    decisions: Counter = Counter()
    sources: Counter = Counter()
    t0 = time.perf_counter()

    def eval_one(req: dict[str, Any]) -> tuple[str, str, float]:
        status, body, dt_ms = client.post_json("/v1/evaluate", req)
        if status != 200:
            raise RuntimeError(f"/v1/evaluate returned {status}: {body}")
        return str(body["decision"]), str(body["source"]), dt_ms

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for dec, src, dt_ms in pool.map(eval_one, requests):
            decisions[dec] += 1
            sources[src] += 1
            latencies.append(dt_ms)

    elapsed = time.perf_counter() - t0
    rps = len(requests) / max(elapsed, 1e-6)
    return latencies, rps, decisions, sources


def build_normal_events(n: int, num_tenants: int = 25) -> list[dict[str, Any]]:
    rng = random.Random(42)
    now_ms = int(time.time() * 1000)
    endpoints = ["catalog", "search", "orders", "users", "billing"]
    events = []
    for i in range(n):
        ep = rng.choice(endpoints)
        method = "GET" if ep in ("catalog", "search") else rng.choice(["GET", "POST"])
        events.append(
            {
                "event_id": f"norm-{uuid.uuid4().hex}",
                "tenant_id": f"tenant-norm-{(i % num_tenants) + 1}",
                "endpoint_group": ep,
                "method": method,
                "status_code": 200,
                "latency_ms": round(rng.uniform(6.0, 45.0), 2),
                "request_bytes": rng.randint(64, 512),
                "response_bytes": rng.randint(256, 4096),
                "timestamp_ms": now_ms + i,
            }
        )
    return events


def build_attack_events() -> list[dict[str, Any]]:
    now_ms = int(time.time() * 1000)
    events: list[dict[str, Any]] = []
    for i in range(55):
        events.append(
            {
                "event_id": f"atk-cred-{uuid.uuid4().hex}",
                "tenant_id": "tenant-attack-cred",
                "endpoint_group": "auth",
                "method": "POST",
                "status_code": 401 if i % 5 != 0 else 403,
                "latency_ms": 22.0,
                "request_bytes": 280,
                "response_bytes": 180,
                "timestamp_ms": now_ms + i * 25,
            }
        )
    for i in range(50):
        events.append(
            {
                "event_id": f"atk-enum-{uuid.uuid4().hex}",
                "tenant_id": "tenant-attack-enum",
                "endpoint_group": f"probe_{i % 24}",
                "method": "GET",
                "status_code": 404,
                "latency_ms": 11.0,
                "request_bytes": 0,
                "response_bytes": 240,
                "timestamp_ms": now_ms + i * 30,
            }
        )
    for i in range(55):
        events.append(
            {
                "event_id": f"atk-flood-{uuid.uuid4().hex}",
                "tenant_id": "tenant-attack-flood",
                "endpoint_group": "orders",
                "method": "POST",
                "status_code": 503 if i % 2 == 0 else 500,
                "latency_ms": 780.0,
                "request_bytes": 2048,
                "response_bytes": 256,
                "timestamp_ms": now_ms + i * 25,
            }
        )
    return events


def fetch_prometheus_text(url: str) -> str:
    with urllib.request.urlopen(url, timeout=3.0) as resp:
        return resp.read().decode("utf-8")


def parse_prom_histogram_quantiles(prom_text: str, metric_name: str) -> tuple[int, dict[str, float]]:
    """Computes approximate p50/p95/p99 (in ms) from Prometheus cumulative histogram buckets."""
    buckets: list[tuple[float, float]] = []
    pattern = re.compile(rf'^{re.escape(metric_name)}_bucket\{{[^}}]*le="([^"]+)"[^}}]*\}}\s+([0-9eE.+\-]+)$')
    for line in prom_text.splitlines():
        m = pattern.match(line.strip())
        if m:
            le_str, val_str = m.group(1), m.group(2)
            le = float("inf") if le_str == "+Inf" else float(le_str)
            buckets.append((le, float(val_str)))
    buckets.sort(key=lambda x: x[0])
    if not buckets:
        return 0, {}
    total = buckets[-1][1]
    if total <= 0:
        return 0, {}

    out: dict[str, float] = {}
    for label, q in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99)):
        target = total * q
        prev_le = 0.0
        prev_cnt = 0.0
        for le, cnt in buckets:
            if cnt >= target:
                if le == float("inf"):
                    out[label] = prev_le * 1000.0
                else:
                    frac = (target - prev_cnt) / max(cnt - prev_cnt, 1e-9)
                    out[label] = (prev_le + frac * (le - prev_le)) * 1000.0
                break
            prev_le = le
            prev_cnt = cnt
    return int(total), out


def print_latency_summary(label: str, latencies: list[float], rps: float) -> None:
    s = sorted(latencies)
    print(
        f"  {label:<28} count={len(s):<5} rps={rps:8.1f} "
        f"p50={percentile(s, 50):6.2f}ms  p95={percentile(s, 95):6.2f}ms  p99={percentile(s, 99):6.2f}ms"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseGuard end-to-end benchmark & fault-injection test")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--telemetry-port", type=int, default=8081)
    parser.add_argument("--guardrail-port", type=int, default=8082)
    parser.add_argument("--scorer-port", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--normal-events", type=int, default=600)
    parser.add_argument("--eval-requests", type=int, default=1200)
    parser.add_argument("--skip-fault-injection", action="store_true")
    parser.add_argument("--no-restore", action="store_true")
    args = parser.parse_args()

    wait_for_health(f"http://{args.host}:{args.telemetry_port}/actuator/health", "api-telemetry-service")
    wait_for_health(f"http://{args.host}:{args.guardrail_port}/actuator/health", "guardrail-policy-service")
    wait_for_health(f"http://{args.host}:{args.scorer_port}/health", "anomaly-scorer")

    telemetry_client = KeepAliveClient(args.host, args.telemetry_port)
    guardrail_client = KeepAliveClient(args.host, args.guardrail_port)

    # Warm up Kafka producer metadata & JVM JIT before checks/measurements
    telemetry_client.post_json(
        "/v1/telemetry",
        {
            "event_id": f"warmup-{uuid.uuid4().hex}",
            "tenant_id": "tenant-warmup",
            "endpoint_group": "health",
            "method": "GET",
            "status_code": 200,
            "latency_ms": 2.0,
            "request_bytes": 0,
            "response_bytes": 64,
            "timestamp_ms": int(time.time() * 1000),
        },
    )

    verify_idempotency(telemetry_client)

    # Warm up JIT & connection pools before measurement
    warmup_evals = [
        {"tenant_id": "tenant-warmup", "endpoint_group": "health", "method": "GET"}
        for _ in range(250)
    ]
    run_concurrent_evaluate(guardrail_client, warmup_evals, workers=8)

    print("\n=== Phase 1: Normal Diurnal Traffic ===")
    normal_events = build_normal_events(args.normal_events, num_tenants=25)
    tel_lats, tel_rps, tel_statuses = run_concurrent_telemetry(telemetry_client, normal_events, args.workers)
    time.sleep(2.0)  # allow async Kafka -> ONNX scorer -> Redis risk update

    eval_reqs_normal = [
        {"tenant_id": f"tenant-norm-{(i % 25) + 1}", "endpoint_group": "catalog", "method": "GET"}
        for i in range(args.eval_requests)
    ]
    eval_lats_p1, eval_rps_p1, dec_p1, src_p1 = run_concurrent_evaluate(
        guardrail_client, eval_reqs_normal, args.workers
    )
    print_latency_summary("POST /v1/telemetry", tel_lats, tel_rps)
    print_latency_summary("POST /v1/evaluate (normal)", eval_lats_p1, eval_rps_p1)
    print(f"  Telemetry HTTP statuses: {dict(tel_statuses)}")
    print(f"  Phase 1 decisions={dict(dec_p1)} sources={dict(src_p1)}")
    assert src_p1.get("FALLBACK_LOCAL_RULES", 0) == 0, f"Unexpected fallback during Phase 1: {src_p1}"

    print("\n=== Phase 2: Attack Traffic Detection (Cred Stuffing / Enumeration / 5xx Flood) ===")
    attack_events = build_attack_events()
    atk_lats, atk_rps, _ = run_concurrent_telemetry(telemetry_client, attack_events, args.workers)
    print_latency_summary("POST /v1/telemetry (attack)", atk_lats, atk_rps)

    attack_tenants = ["tenant-attack-cred", "tenant-attack-enum", "tenant-attack-flood"]
    detected: dict[str, dict[str, Any]] = {}
    deadline = time.time() + 8.0
    while time.time() < deadline and len(detected) < len(attack_tenants):
        for tid in attack_tenants:
            if tid in detected:
                continue
            _, body, _ = guardrail_client.post_json(
                "/v1/evaluate", {"tenant_id": tid, "endpoint_group": "auth", "method": "POST"}
            )
            if body.get("decision") in ("THROTTLE", "BLOCK"):
                detected[tid] = body
        if len(detected) < len(attack_tenants):
            time.sleep(0.4)

    for tid in attack_tenants:
        print(f"  {tid}: {detected.get(tid)}")
    assert len(detected) == len(attack_tenants), f"Not all attacks detected: {detected}"

    eval_reqs_mixed = [
        {
            "tenant_id": attack_tenants[i % 3] if i % 4 == 0 else f"tenant-norm-{(i % 25) + 1}",
            "endpoint_group": "orders",
            "method": "POST",
        }
        for i in range(args.eval_requests)
    ]
    eval_lats_p2, eval_rps_p2, dec_p2, src_p2 = run_concurrent_evaluate(
        guardrail_client, eval_reqs_mixed, args.workers
    )
    print_latency_summary("POST /v1/evaluate (mixed)", eval_lats_p2, eval_rps_p2)
    print(f"  Phase 2 decisions={dict(dec_p2)} sources={dict(src_p2)}")
    assert src_p2.get("FALLBACK_LOCAL_RULES", 0) == 0, f"Unexpected fallback during Phase 2: {src_p2}"

    if not args.skip_fault_injection:
        print("\n=== Phase 3: Fault Injection (kill anomaly-scorer -> circuit breaker fallback) ===")
        subprocess.run(["docker", "compose", "kill", "anomaly-scorer"], check=True)
        print("  Killed anomaly-scorer container; waiting 7.0s for heartbeat TTL expiry...")
        time.sleep(7.0)

        fallback_reqs = [
            {"tenant_id": f"tenant-norm-{(i % 25) + 1}", "endpoint_group": "orders", "method": "GET"}
            for i in range(600)
        ]
        eval_lats_p3, eval_rps_p3, dec_p3, src_p3 = run_concurrent_evaluate(
            guardrail_client, fallback_reqs, args.workers
        )
        print_latency_summary("POST /v1/evaluate (fallback)", eval_lats_p3, eval_rps_p3)
        print(f"  Phase 3 decisions={dict(dec_p3)} sources={dict(src_p3)}")

        assert src_p3.get("FALLBACK_LOCAL_RULES", 0) > 0, "Expected FALLBACK_LOCAL_RULES source during outage"
        assert dec_p3.get("ALLOW", 0) > 0, "Expected normal requests to be ALLOWed during outage"

        prom_text = fetch_prometheus_text(f"http://{args.host}:{args.guardrail_port}/actuator/prometheus")
        cb_open_lines = [
            line for line in prom_text.splitlines()
            if line.startswith("resilience4j_circuitbreaker_state") and 'state="open"' in line
        ]
        print(f"  Prometheus CB open metric: {cb_open_lines}")
        assert any(line.endswith("1.0") for line in cb_open_lines), "Circuit breaker did not report OPEN state"

        srv_count, srv_q = parse_prom_histogram_quantiles(prom_text, "guardrail_evaluate_latency_seconds")
        print(
            f"  Server-side /v1/evaluate (Prometheus histogram, n={srv_count}): "
            f"p50={srv_q.get('p50', 0):.2f}ms  p95={srv_q.get('p95', 0):.2f}ms  p99={srv_q.get('p99', 0):.2f}ms"
        )

        if not args.no_restore:
            print("  Restarting anomaly-scorer container...")
            subprocess.run(["docker", "compose", "start", "anomaly-scorer"], check=True)
            wait_for_health(f"http://{args.host}:{args.scorer_port}/health", "anomaly-scorer", timeout_s=45.0)
            time.sleep(5.5)  # allow CB wait-duration (5s) + half-open -> closed recovery
            run_concurrent_evaluate(
                guardrail_client,
                [{"tenant_id": "tenant-norm-1", "endpoint_group": "health", "method": "GET"} for _ in range(10)],
                workers=2,
            )
            prom_after = fetch_prometheus_text(f"http://{args.host}:{args.guardrail_port}/actuator/prometheus")
            cb_closed = [
                line for line in prom_after.splitlines()
                if line.startswith("resilience4j_circuitbreaker_state") and 'state="closed"' in line
            ]
            print(f"  Prometheus CB recovered metric: {cb_closed}")

    print("\nALL BENCHMARK & FAULT-INJECTION CHECKS PASSED.")


if __name__ == "__main__":
    main()
