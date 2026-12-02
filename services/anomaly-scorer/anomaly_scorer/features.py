"""Deterministic sequence tokenization and sliding-window feature engineering."""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

import numpy as np

SEQ_LEN = 16

ENDPOINT_GROUPS = [
    "auth",
    "users",
    "orders",
    "payments",
    "search",
    "admin",
    "billing",
    "catalog",
    "webhooks",
    "health",
    "other",
]
ENDPOINT_TO_ID = {name: idx for idx, name in enumerate(ENDPOINT_GROUPS)}

METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH", "OTHER"]
METHOD_TO_ID = {name: idx for idx, name in enumerate(METHODS)}

STATUS_BUCKETS = ["2xx", "3xx", "401_403", "404", "429", "4xx_other", "5xx"]
STATUS_TO_ID = {name: idx for idx, name in enumerate(STATUS_BUCKETS)}

# 0 = PAD, 1 = UNK, 2.. = (endpoint, method, status_bucket)
VOCAB_SIZE = 2 + len(ENDPOINT_GROUPS) * len(METHODS) * len(STATUS_BUCKETS)

FEATURE_NAMES = [
    "rps_log1p",
    "unique_endpoints_ratio",
    "unique_endpoint_count_norm",
    "error_4xx_rate",
    "error_401_403_rate",
    "error_404_rate",
    "error_5xx_rate",
    "auth_endpoint_ratio",
    "post_ratio",
    "get_ratio",
    "latency_mean_log1p",
    "latency_p95_log1p",
    "req_bytes_mean_log1p",
    "resp_bytes_mean_log1p",
]
NUM_WINDOW_FEATURES = len(FEATURE_NAMES)


def status_to_bucket(status_code: int) -> str:
    if 200 <= status_code < 300:
        return "2xx"
    if 300 <= status_code < 400:
        return "3xx"
    if status_code in (401, 403):
        return "401_403"
    if status_code == 404:
        return "404"
    if status_code == 429:
        return "429"
    if 400 <= status_code < 500:
        return "4xx_other"
    return "5xx"


def normalize_endpoint(endpoint_group: str) -> str:
    ep = (endpoint_group or "other").strip().lower()
    if ep in ENDPOINT_TO_ID:
        return ep
    # Map dynamic/unknown enum paths like /api/v1/item_42 -> other
    for known in ENDPOINT_GROUPS[:-1]:
        if ep.startswith(known):
            return known
    return "other"


def encode_event_token(event: Mapping[str, Any]) -> int:
    ep = normalize_endpoint(str(event.get("endpoint_group", "other")))
    method = str(event.get("method", "OTHER")).upper()
    if method not in METHOD_TO_ID:
        method = "OTHER"
    status_bucket = status_to_bucket(int(event.get("status_code", 200)))

    ep_id = ENDPOINT_TO_ID[ep]
    m_id = METHOD_TO_ID[method]
    s_id = STATUS_TO_ID[status_bucket]
    return 2 + (ep_id * len(METHODS) * len(STATUS_BUCKETS)) + (m_id * len(STATUS_BUCKETS)) + s_id


def extract_window_features(
    events: Sequence[Mapping[str, Any]],
    window_seconds: float = 60.0,
) -> tuple[np.ndarray, dict[str, float]]:
    """Computes the fixed-size window feature vector and diagnostic summary."""
    count = len(events)
    if count == 0:
        zero_vec = np.zeros(NUM_WINDOW_FEATURES, dtype=np.float32)
        return zero_vec, {
            "count": 0.0,
            "rps": 0.0,
            "error_rate": 0.0,
            "error_401_403_rate": 0.0,
            "error_404_rate": 0.0,
            "error_5xx_rate": 0.0,
            "unique_endpoints": 0.0,
            "latency_p95": 0.0,
        }

    # Effective span in seconds (bounded so single burst seconds are captured without div-by-zero)
    timestamps = [float(e.get("timestamp_ms", 0)) for e in events]
    span_sec = max(1.0, min(window_seconds, (max(timestamps) - min(timestamps)) / 1000.0 + 1.0))
    # Use full window rate blended with burst span so sudden bursts stand out immediately
    rps = max(count / window_seconds, count / max(span_sec, 5.0))

    raw_endpoints = [str(e.get("endpoint_group", "other")).strip().lower() for e in events]
    unique_ep_count = len(set(raw_endpoints))
    unique_ep_ratio = unique_ep_count / float(count)

    statuses = [int(e.get("status_code", 200)) for e in events]
    c_4xx = sum(1 for s in statuses if 400 <= s < 500)
    c_401_403 = sum(1 for s in statuses if s in (401, 403))
    c_404 = sum(1 for s in statuses if s == 404)
    c_5xx = sum(1 for s in statuses if 500 <= s < 600)

    auth_count = sum(1 for ep in raw_endpoints if normalize_endpoint(ep) == "auth")
    methods = [str(e.get("method", "GET")).upper() for e in events]
    post_count = sum(1 for m in methods if m == "POST")
    get_count = sum(1 for m in methods if m == "GET")

    latencies = np.array([max(0.0, float(e.get("latency_ms", 0.0))) for e in events], dtype=np.float64)
    req_bytes = np.array([max(0.0, float(e.get("request_bytes", 0.0))) for e in events], dtype=np.float64)
    resp_bytes = np.array([max(0.0, float(e.get("response_bytes", 0.0))) for e in events], dtype=np.float64)

    lat_mean = float(np.mean(latencies))
    lat_p95 = float(np.percentile(latencies, 95))
    req_mean = float(np.mean(req_bytes))
    resp_mean = float(np.mean(resp_bytes))

    vec = np.array(
        [
            math.log1p(rps),
            unique_ep_ratio,
            min(1.0, unique_ep_count / 25.0),
            c_4xx / float(count),
            c_401_403 / float(count),
            c_404 / float(count),
            c_5xx / float(count),
            auth_count / float(count),
            post_count / float(count),
            get_count / float(count),
            math.log1p(lat_mean),
            math.log1p(lat_p95),
            math.log1p(req_mean),
            math.log1p(resp_mean),
        ],
        dtype=np.float32,
    )

    stats = {
        "count": float(count),
        "rps": float(rps),
        "error_rate": float((c_4xx + c_5xx) / float(count)),
        "error_401_403_rate": float(c_401_403 / float(count)),
        "error_404_rate": float(c_404 / float(count)),
        "error_5xx_rate": float(c_5xx / float(count)),
        "unique_endpoints": float(unique_ep_count),
        "latency_p95": lat_p95,
    }
    return vec, stats


def build_sequence_tensors(tokens: Sequence[int], seq_len: int = SEQ_LEN) -> tuple[np.ndarray, np.ndarray]:
    """Pads or truncates a token list to fixed length (right-aligned most recent tokens)."""
    trimmed = list(tokens[-seq_len:])
    pad_len = seq_len - len(trimmed)
    seq_tokens = np.array(([0] * pad_len) + trimmed, dtype=np.int64)
    seq_mask = np.array(([0.0] * pad_len) + ([1.0] * len(trimmed)), dtype=np.float32)
    return seq_tokens, seq_mask


def derive_reason_tags(
    risk_score: float,
    recon_error: float,
    stats: Mapping[str, float],
    recon_threshold: float = 0.85,
) -> list[str]:
    """Derives human-readable reason tags explaining an anomaly score."""
    tags: list[str] = []
    if stats.get("error_401_403_rate", 0.0) >= 0.30:
        tags.append("HIGH_401_403_BURST")
    if stats.get("error_404_rate", 0.0) >= 0.30 or stats.get("unique_endpoints", 0.0) >= 12.0:
        tags.append("ENDPOINT_ENUMERATION")
    if stats.get("error_5xx_rate", 0.0) >= 0.20:
        tags.append("HIGH_5XX_FLOOD")
    if stats.get("error_rate", 0.0) >= 0.45 and "HIGH_401_403_BURST" not in tags and "HIGH_5XX_FLOOD" not in tags:
        tags.append("HIGH_4XX_FLOOD")
    if stats.get("rps", 0.0) >= 6.0:
        tags.append("TRAFFIC_VELOCITY_SPIKE")
    if stats.get("latency_p95", 0.0) >= 450.0:
        tags.append("LATENCY_ANOMALY")
    if recon_error >= recon_threshold and risk_score >= 0.5:
        tags.append("SEQUENCE_RECON_ANOMALY")

    if not tags:
        if risk_score >= 0.5:
            tags.append("ANOMALOUS_SEQUENCE_PATTERN")
        else:
            tags.append("NORMAL")
    return tags
