"""Kafka consumer worker running ONNX Runtime scoring off the synchronous hot path."""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import redis
from confluent_kafka import Consumer, KafkaError
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from anomaly_scorer.scorer import HEARTBEAT_KEY, OnnxAnomalyScorer, RedisWindowTracker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("anomaly_scorer.worker")

EVENTS_SCORED = Counter("anomaly_scorer_events_total", "Total telemetry events scored")
SCORING_ERRORS = Counter("anomaly_scorer_errors_total", "Total errors in scoring pipeline")
INFERENCE_LATENCY = Histogram(
    "anomaly_scorer_inference_seconds",
    "ONNX scoring + Redis window update latency",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1),
)
RISK_SCORE_HIST = Histogram(
    "anomaly_scorer_risk_score",
    "Distribution of computed tenant anomaly risk scores",
    buckets=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0),
)
WORKER_READY = Gauge("anomaly_scorer_ready", "1 when worker is ready and consuming")


def start_http_server(port: int, ready_flag: dict[str, bool]) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/health":
                status = 200 if ready_flag.get("ready", False) else 503
                body = json.dumps({"status": "UP" if status == 200 else "STARTING"}).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/metrics":
                data = generate_latest()
                self.send_response(200)
                self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server


def main() -> None:
    artifact_dir = Path(os.environ.get("ARTIFACT_DIR", "/app/artifacts"))
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    kafka_topic = os.environ.get("KAFKA_TOPIC", "api.telemetry.v1")
    kafka_group = os.environ.get("KAFKA_GROUP_ID", "pulseguard-anomaly-scorer")
    redis_host = os.environ.get("REDIS_HOST", "localhost")
    redis_port = int(os.environ.get("REDIS_PORT", "6379"))
    window_seconds = int(os.environ.get("WINDOW_SECONDS", "60"))
    risk_ttl_seconds = int(os.environ.get("RISK_TTL_SECONDS", "20"))
    heartbeat_interval = float(os.environ.get("HEARTBEAT_INTERVAL_SECONDS", "1.5"))
    heartbeat_ttl = int(os.environ.get("HEARTBEAT_TTL_SECONDS", "5"))
    metrics_port = int(os.environ.get("METRICS_PORT", "8000"))

    ready_flag = {"ready": False}
    http_server = start_http_server(metrics_port, ready_flag)
    logger.info("HTTP /health and /metrics listening on :%d", metrics_port)

    scorer = OnnxAnomalyScorer(artifact_dir)
    logger.info("Loaded ONNX model version=%s", scorer.model_version)

    redis_client = redis.Redis(
        host=redis_host,
        port=redis_port,
        socket_connect_timeout=2.0,
        socket_timeout=2.0,
        retry_on_timeout=True,
    )
    redis_client.ping()
    tracker = RedisWindowTracker(
        redis_client=redis_client,
        scorer=scorer,
        window_seconds=window_seconds,
        risk_ttl_seconds=risk_ttl_seconds,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": kafka_bootstrap,
            "group.id": kafka_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([kafka_topic])

    stop_event = threading.Event()

    def _handle_sig(signum: int, frame: Any) -> None:
        logger.info("Received signal %s, shutting down...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    def heartbeat_loop() -> None:
        while not stop_event.is_set():
            try:
                redis_client.set(HEARTBEAT_KEY, str(int(time.time() * 1000)), ex=heartbeat_ttl)
            except Exception as exc:
                logger.warning("Failed to update scorer heartbeat: %s", exc)
            stop_event.wait(heartbeat_interval)

    hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    hb_thread.start()

    ready_flag["ready"] = True
    WORKER_READY.set(1)
    logger.info("anomaly-scorer worker consuming topic=%s bootstrap=%s", kafka_topic, kafka_bootstrap)

    try:
        while not stop_event.is_set():
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.warning("Kafka consumer error: %s", msg.error())
                    SCORING_ERRORS.inc()
                continue

            start_t = time.perf_counter()
            try:
                event = json.loads(msg.value().decode("utf-8"))
                result = tracker.process_event(event)
                EVENTS_SCORED.inc()
                RISK_SCORE_HIST.observe(result.risk_score)
            except Exception as exc:
                SCORING_ERRORS.inc()
                logger.exception("Failed scoring message: %s", exc)
            finally:
                INFERENCE_LATENCY.observe(time.perf_counter() - start_t)
    finally:
        WORKER_READY.set(0)
        ready_flag["ready"] = False
        consumer.close()
        http_server.shutdown()
        sys.exit(0)


if __name__ == "__main__":
    main()
