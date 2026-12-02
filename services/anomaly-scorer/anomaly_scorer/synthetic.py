"""Realistic synthetic API traffic generator for offline training & evaluation."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np

from anomaly_scorer.features import (
    SEQ_LEN,
    build_sequence_tensors,
    encode_event_token,
    extract_window_features,
)

SCENARIO_NORMAL = "normal"
SCENARIO_CRED_STUFFING = "credential_stuffing"
SCENARIO_ENUMERATION = "endpoint_enumeration"
SCENARIO_ERROR_FLOOD = "error_flood"


@dataclass
class WindowDataset:
    seq_tokens: np.ndarray        # [N, SEQ_LEN] int64
    seq_mask: np.ndarray          # [N, SEQ_LEN] float32
    window_features: np.ndarray   # [N, D_WIN] float32
    labels: np.ndarray            # [N] int64 (0=normal, 1=anomaly)
    scenarios: list[str]          # [N] scenario name


def _generate_normal_window(rng: np.random.Generator, base_ts_ms: int, hour_of_day: float) -> list[dict[str, Any]]:
    # Smooth diurnal wave between 0.35x (night) and 2.1x (peak business hours)
    diurnal = 1.2 + 0.85 * math.sin((hour_of_day - 8.0) * math.pi / 12.0)
    # 12% of normal windows simulate noisy legitimate retries/batch traffic or mild client errors
    is_noisy_normal = rng.random() < 0.12
    n_events = int(np.clip(rng.poisson(lam=max(8.0, (38.0 if is_noisy_normal else 24.0) * diurnal)), 6, 110))

    endpoints = ["catalog", "search", "users", "orders", "payments", "auth", "billing", "health"]
    ep_probs = [0.24, 0.22, 0.14, 0.14, 0.08, 0.08, 0.06, 0.04]
    methods_by_ep = {
        "catalog": (["GET"], [1.0]),
        "search": (["GET", "POST"], [0.85, 0.15]),
        "users": (["GET", "PUT", "PATCH"], [0.75, 0.15, 0.10]),
        "orders": (["GET", "POST"], [0.55, 0.45]),
        "payments": (["POST", "GET"], [0.80, 0.20]),
        "auth": (["POST", "GET"], [0.75, 0.25]),
        "billing": (["GET", "POST"], [0.70, 0.30]),
        "health": (["GET"], [1.0]),
    }

    events: list[dict[str, Any]] = []
    ts_offsets = np.sort(rng.uniform(0, 60_000, size=n_events))
    for offset in ts_offsets:
        ep = str(rng.choice(endpoints, p=ep_probs))
        m_list, m_prob = methods_by_ep[ep]
        method = str(rng.choice(m_list, p=m_prob))
        r = rng.random()
        p_ok = 0.84 if is_noisy_normal else 0.945
        p_4xx = 0.96 if is_noisy_normal else 0.985
        if r < p_ok:
            status = int(rng.choice([200, 201, 204], p=[0.80, 0.15, 0.05]))
        elif r < p_4xx:
            status = int(rng.choice([400, 401, 404], p=[0.4, 0.25, 0.35]))
        else:
            status = 500
        latency = float(np.clip(rng.lognormal(mean=2.9, sigma=0.55), 3.0, 350.0))
        req_b = int(rng.integers(120, 2200)) if method in ("POST", "PUT", "PATCH") else int(rng.integers(0, 256))
        resp_b = int(rng.integers(250, 12000))
        events.append(
            {
                "endpoint_group": ep,
                "method": method,
                "status_code": status,
                "latency_ms": latency,
                "request_bytes": req_b,
                "response_bytes": resp_b,
                "timestamp_ms": base_ts_ms + int(offset),
            }
        )
    return events


def _generate_cred_stuffing_window(rng: np.random.Generator, base_ts_ms: int) -> list[dict[str, Any]]:
    # Focused or low-and-slow credential-stuffing burst hitting POST /auth with elevated 401/403
    is_stealth = rng.random() < 0.25
    n_events = int(rng.integers(18, 45)) if is_stealth else int(rng.integers(45, 160))
    span_ms = int(rng.integers(25_000, 55_000)) if is_stealth else int(rng.integers(6_000, 25_000))
    ts_offsets = np.sort(rng.uniform(0, span_ms, size=n_events))
    events: list[dict[str, Any]] = []
    for offset in ts_offsets:
        is_noise = rng.random() < (0.25 if is_stealth else 0.08)
        ep = "catalog" if is_noise else "auth"
        method = "GET" if is_noise else "POST"
        status = 200 if is_noise else int(rng.choice([401, 403, 429, 200], p=[0.55, 0.20, 0.12, 0.13]))
        latency = float(np.clip(rng.lognormal(mean=3.1, sigma=0.4), 5.0, 250.0))
        events.append(
            {
                "endpoint_group": ep,
                "method": method,
                "status_code": status,
                "latency_ms": latency,
                "request_bytes": int(rng.integers(180, 420)),
                "response_bytes": int(rng.integers(120, 600)),
                "timestamp_ms": base_ts_ms + int(offset),
            }
        )
    return events


def _generate_enumeration_window(rng: np.random.Generator, base_ts_ms: int) -> list[dict[str, Any]]:
    # Scraping / probing across many distinct paths/endpoints with elevated 404s
    n_events = int(rng.integers(40, 140))
    span_ms = int(rng.integers(8_000, 35_000))
    ts_offsets = np.sort(rng.uniform(0, span_ms, size=n_events))
    probe_groups = [f"probe_{i}" for i in range(rng.integers(14, 32))] + ["admin", "users", "catalog", "webhooks"]
    events: list[dict[str, Any]] = []
    for offset in ts_offsets:
        ep = str(rng.choice(probe_groups))
        method = str(rng.choice(["GET", "HEAD"], p=[0.85, 0.15]))
        status = int(rng.choice([404, 403, 200], p=[0.65, 0.15, 0.20]))
        latency = float(np.clip(rng.lognormal(mean=2.5, sigma=0.45), 2.0, 180.0))
        events.append(
            {
                "endpoint_group": ep,
                "method": method,
                "status_code": status,
                "latency_ms": latency,
                "request_bytes": int(rng.integers(0, 180)),
                "response_bytes": int(rng.integers(150, 28000)),
                "timestamp_ms": base_ts_ms + int(offset),
            }
        )
    return events


def _generate_error_flood_window(rng: np.random.Generator, base_ts_ms: int) -> list[dict[str, Any]]:
    # 4xx/5xx flood with latency degradation
    n_events = int(rng.integers(45, 150))
    span_ms = int(rng.integers(8_000, 30_000))
    ts_offsets = np.sort(rng.uniform(0, span_ms, size=n_events))
    endpoints = ["orders", "payments", "search", "billing", "users"]
    events: list[dict[str, Any]] = []
    is_5xx_heavy = rng.random() < 0.6
    for offset in ts_offsets:
        ep = str(rng.choice(endpoints))
        method = str(rng.choice(["POST", "GET", "PUT"], p=[0.5, 0.35, 0.15]))
        if is_5xx_heavy:
            status = int(rng.choice([500, 502, 503, 504, 200], p=[0.30, 0.22, 0.25, 0.13, 0.10]))
            latency = float(np.clip(rng.lognormal(mean=5.8, sigma=0.6), 80.0, 4000.0))
        else:
            status = int(rng.choice([400, 422, 429, 200], p=[0.40, 0.30, 0.18, 0.12]))
            latency = float(np.clip(rng.lognormal(mean=3.3, sigma=0.5), 5.0, 450.0))
        events.append(
            {
                "endpoint_group": ep,
                "method": method,
                "status_code": status,
                "latency_ms": latency,
                "request_bytes": int(rng.integers(256, 8192)),
                "response_bytes": int(rng.integers(128, 1200)),
                "timestamp_ms": base_ts_ms + int(offset),
            }
        )
    return events


def generate_window_dataset(
    n_normal: int = 1800,
    n_per_attack: int = 250,
    seed: int = 42,
) -> WindowDataset:
    rng = np.random.default_rng(seed)
    base_ts = 1_700_000_000_000

    seq_tokens_list: list[np.ndarray] = []
    seq_mask_list: list[np.ndarray] = []
    win_feat_list: list[np.ndarray] = []
    labels_list: list[int] = []
    scenarios: list[str] = []

    def add_window(events: list[dict[str, Any]], label: int, scenario: str) -> None:
        feat, _ = extract_window_features(events, window_seconds=60.0)
        tokens = [encode_event_token(e) for e in events[-SEQ_LEN:]]
        st, sm = build_sequence_tensors(tokens, seq_len=SEQ_LEN)
        seq_tokens_list.append(st)
        seq_mask_list.append(sm)
        win_feat_list.append(feat)
        labels_list.append(label)
        scenarios.append(scenario)

    for i in range(n_normal):
        hour = float((i * 24.0 / max(1, n_normal)) % 24.0)
        events = _generate_normal_window(rng, base_ts + i * 60_000, hour)
        add_window(events, 0, SCENARIO_NORMAL)

    for i in range(n_per_attack):
        add_window(_generate_cred_stuffing_window(rng, base_ts + i * 60_000), 1, SCENARIO_CRED_STUFFING)
        add_window(_generate_enumeration_window(rng, base_ts + i * 60_000), 1, SCENARIO_ENUMERATION)
        add_window(_generate_error_flood_window(rng, base_ts + i * 60_000), 1, SCENARIO_ERROR_FLOOD)

    perm = rng.permutation(len(labels_list))
    return WindowDataset(
        seq_tokens=np.stack(seq_tokens_list)[perm],
        seq_mask=np.stack(seq_mask_list)[perm],
        window_features=np.stack(win_feat_list)[perm],
        labels=np.array(labels_list, dtype=np.int64)[perm],
        scenarios=[scenarios[idx] for idx in perm],
    )
