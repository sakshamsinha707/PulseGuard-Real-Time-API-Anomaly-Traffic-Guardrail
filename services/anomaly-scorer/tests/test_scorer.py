"""Unit and ONNX parity tests for anomaly-scorer."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
import torch

from anomaly_scorer.features import (
    NUM_WINDOW_FEATURES,
    SEQ_LEN,
    build_sequence_tensors,
    derive_reason_tags,
    encode_event_token,
    extract_window_features,
)
from anomaly_scorer.model import PulseGuardTransformerAE
from anomaly_scorer.scorer import OnnxAnomalyScorer, RedisWindowTracker
from anomaly_scorer.synthetic import generate_window_dataset
from train import train_and_export


class FakePipeline:
    def __init__(self, store: FakeRedis) -> None:
        self.store = store
        self.ops: list[Any] = []

    def zadd(self, key: str, mapping: dict[str, float]) -> FakePipeline:
        self.ops.append(("zadd", key, mapping))
        return self

    def zremrangebyscore(self, key: str, min_s: Any, max_s: float) -> FakePipeline:
        self.ops.append(("zrem", key, max_s))
        return self

    def zrange(self, key: str, start: int, end: int) -> FakePipeline:
        self.ops.append(("zrange", key, start, end))
        return self

    def expire(self, key: str, ttl: int) -> FakePipeline:
        self.ops.append(("expire", key, ttl))
        return self

    def rpush(self, key: str, val: str) -> FakePipeline:
        self.ops.append(("rpush", key, val))
        return self

    def ltrim(self, key: str, start: int, end: int) -> FakePipeline:
        self.ops.append(("ltrim", key, start, end))
        return self

    def lrange(self, key: str, start: int, end: int) -> FakePipeline:
        self.ops.append(("lrange", key, start, end))
        return self

    def execute(self) -> list[Any]:
        out: list[Any] = []
        for op in self.ops:
            kind = op[0]
            if kind == "zadd":
                _, k, mapping = op
                zset = self.store.zsets.setdefault(k, {})
                zset.update(mapping)
                out.append(len(mapping))
            elif kind == "zrem":
                _, k, max_s = op
                zset = self.store.zsets.get(k, {})
                to_del = [m for m, sc in zset.items() if sc <= max_s]
                for m in to_del:
                    del zset[m]
                out.append(len(to_del))
            elif kind == "zrange":
                _, k, start, end = op
                zset = self.store.zsets.get(k, {})
                items = [m for m, _ in sorted(zset.items(), key=lambda kv: kv[1])]
                if start < 0:
                    items = items[start:]
                out.append([m.encode("utf-8") for m in items])
            elif kind == "expire":
                _, k, ttl = op
                self.store.ttls[k] = ttl
                out.append(True)
            elif kind == "rpush":
                _, k, val = op
                lst = self.store.lists.setdefault(k, [])
                lst.append(val)
                out.append(len(lst))
            elif kind == "ltrim":
                _, k, start, end = op
                lst = self.store.lists.get(k, [])
                if start < 0:
                    self.store.lists[k] = lst[start:]
                out.append(True)
            elif kind == "lrange":
                _, k, _, _ = op
                out.append([v.encode("utf-8") for v in self.store.lists.get(k, [])])
        return out


class FakeRedis:
    def __init__(self) -> None:
        self.zsets: dict[str, dict[str, float]] = {}
        self.lists: dict[str, list[str]] = {}
        self.kv: dict[str, str] = {}
        self.ttls: dict[str, int] = {}

    def pipeline(self, transaction: bool = False) -> FakePipeline:
        return FakePipeline(self)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        if ex is not None:
            self.ttls[key] = ex
        return True


def test_feature_extraction_and_sequence_padding() -> None:
    events = [
        {
            "endpoint_group": "auth",
            "method": "POST",
            "status_code": 401,
            "latency_ms": 22.0,
            "request_bytes": 300,
            "response_bytes": 180,
            "timestamp_ms": 1_700_000_000_000 + i * 200,
        }
        for i in range(10)
    ]
    vec, stats = extract_window_features(events, window_seconds=60.0)
    assert vec.shape == (NUM_WINDOW_FEATURES,)
    assert stats["error_401_403_rate"] == 1.0

    tokens = [encode_event_token(e) for e in events]
    st, sm = build_sequence_tensors(tokens, seq_len=SEQ_LEN)
    assert st.shape == (SEQ_LEN,)
    assert sm.shape == (SEQ_LEN,)
    assert int(sm.sum()) == 10
    assert np.all(st[:6] == 0)


def test_reason_tag_derivation() -> None:
    tags = derive_reason_tags(
        risk_score=0.92,
        recon_error=1.5,
        stats={"error_401_403_rate": 0.75, "error_404_rate": 0.0, "error_5xx_rate": 0.0, "error_rate": 0.75, "rps": 8.0, "unique_endpoints": 1.0, "latency_p95": 40.0},
    )
    assert "HIGH_401_403_BURST" in tags
    assert "TRAFFIC_VELOCITY_SPIKE" in tags
    assert "SEQUENCE_RECON_ANOMALY" in tags


def test_synthetic_dataset_and_onnx_training_parity(tmp_path: Path) -> None:
    ds = generate_window_dataset(n_normal=60, n_per_attack=15, seed=7)
    assert ds.seq_tokens.shape[1] == SEQ_LEN
    assert ds.window_features.shape[1] == NUM_WINDOW_FEATURES
    assert set(ds.labels.tolist()) == {0, 1}

    manifest = train_and_export(artifact_dir=tmp_path, epochs=8, seed=123)
    assert (tmp_path / "anomaly_model.onnx").exists()
    assert (tmp_path / "model_manifest.json").exists()

    assert manifest["parity"]["verified"] is True
    assert manifest["parity"]["max_abs_diff"] < 1e-4

    onnx_metrics = manifest["metrics"]["transformer_onnx"]
    iso_metrics = manifest["metrics"]["isolation_forest_baseline"]
    assert onnx_metrics["roc_auc"] > 0.90
    assert onnx_metrics["pr_auc"] > 0.85
    assert iso_metrics["roc_auc"] > 0.75


def test_torch_onnx_direct_parity(tmp_path: Path) -> None:
    model = PulseGuardTransformerAE()
    model.eval()
    st = torch.randint(0, 50, (4, SEQ_LEN), dtype=torch.int64)
    sm = torch.ones((4, SEQ_LEN), dtype=torch.float32)
    wf = torch.randn((4, NUM_WINDOW_FEATURES), dtype=torch.float32)

    with torch.no_grad():
        pt_scores, pt_recon = model(st, sm, wf)

    onnx_path = tmp_path / "parity.onnx"
    torch.onnx.export(
        model,
        (st, sm, wf),
        str(onnx_path),
        input_names=["seq_tokens", "seq_mask", "window_features"],
        output_names=["anomaly_score", "recon_error"],
        dynamic_axes={
            "seq_tokens": {0: "batch"},
            "seq_mask": {0: "batch"},
            "window_features": {0: "batch"},
            "anomaly_score": {0: "batch"},
            "recon_error": {0: "batch"},
        },
        opset_version=17,
    )
    sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    ort_scores, ort_recon = sess.run(
        ["anomaly_score", "recon_error"],
        {"seq_tokens": st.numpy(), "seq_mask": sm.numpy(), "window_features": wf.numpy()},
    )
    assert np.allclose(pt_scores.numpy(), ort_scores, atol=1e-4)
    assert np.allclose(pt_recon.numpy(), ort_recon, atol=1e-4)


def test_redis_window_tracker_end_to_end(tmp_path: Path) -> None:
    train_and_export(artifact_dir=tmp_path, epochs=8, seed=99)
    scorer = OnnxAnomalyScorer(tmp_path)
    fake_redis = FakeRedis()
    tracker = RedisWindowTracker(
        redis_client=fake_redis,
        scorer=scorer,
        window_seconds=60,
        risk_ttl_seconds=20,
    )

    base_ts = 1_700_000_000_000
    # Feed a credential stuffing burst
    last_result = None
    for i in range(25):
        last_result = tracker.process_event(
            {
                "event_id": f"attack-{i}",
                "tenant_id": "tenant-bad",
                "endpoint_group": "auth",
                "method": "POST",
                "status_code": 401,
                "latency_ms": 25.0,
                "request_bytes": 240,
                "response_bytes": 160,
                "timestamp_ms": base_ts + i * 100,
            },
            now_ms=base_ts + i * 100,
        )

    assert last_result is not None
    assert last_result.risk_score > 0.5
    assert "HIGH_401_403_BURST" in last_result.reason_tags
    saved = json.loads(fake_redis.kv["pulseguard:risk:tenant-bad"])
    assert saved["model_version"] == "pg-transformer-v1.0.0"
    assert fake_redis.ttls["pulseguard:risk:tenant-bad"] == 20
    assert len(fake_redis.lists["pulseguard:seq:tenant-bad"]) == SEQ_LEN
