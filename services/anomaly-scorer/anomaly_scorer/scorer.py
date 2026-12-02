"""ONNX Runtime CPU scorer and Redis sliding-window state manager."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import onnxruntime as ort

from anomaly_scorer.features import (
    SEQ_LEN,
    build_sequence_tensors,
    derive_reason_tags,
    encode_event_token,
    extract_window_features,
)

WIN_KEY_PREFIX = "pulseguard:win:"
SEQ_KEY_PREFIX = "pulseguard:seq:"
RISK_KEY_PREFIX = "pulseguard:risk:"
HEARTBEAT_KEY = "pulseguard:scorer:heartbeat"


@dataclass
class ScoringResult:
    tenant_id: str
    risk_score: float
    recon_error: float
    reason_tags: list[str]
    model_version: str
    updated_at_ms: int
    window_event_count: int
    error_rate: float
    rps: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "risk_score": round(self.risk_score, 6),
            "recon_error": round(self.recon_error, 6),
            "reason_tags": self.reason_tags,
            "model_version": self.model_version,
            "updated_at_ms": self.updated_at_ms,
            "window_event_count": self.window_event_count,
            "error_rate": round(self.error_rate, 6),
            "rps": round(self.rps, 6),
        }


class OnnxAnomalyScorer:
    """Fast CPU ONNX Runtime inference wrapper."""

    def __init__(self, artifact_dir: Path) -> None:
        manifest_path = artifact_dir / "model_manifest.json"
        if not manifest_path.exists():
            raise FileNotFoundError(f"Missing model manifest at {manifest_path}")
        self.manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.model_version: str = self.manifest["model_version"]
        self.seq_len: int = int(self.manifest.get("seq_len", SEQ_LEN))
        self.recon_threshold: float = float(
            self.manifest.get("thresholds", {}).get("normal_recon_p95", 0.85)
        )

        onnx_path = artifact_dir / self.manifest["onnx_file"]
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = 1
        opts.inter_op_num_threads = 1
        self.session = ort.InferenceSession(
            str(onnx_path),
            sess_options=opts,
            providers=["CPUExecutionProvider"],
        )

    def score_window(
        self,
        events: list[Mapping[str, Any]],
        tokens: list[int],
        window_seconds: float = 60.0,
    ) -> tuple[float, float, list[str], dict[str, float]]:
        win_vec, stats = extract_window_features(events, window_seconds=window_seconds)
        seq_tokens, seq_mask = build_sequence_tensors(tokens, seq_len=self.seq_len)

        scores, recons = self.session.run(
            ["anomaly_score", "recon_error"],
            {
                "seq_tokens": seq_tokens[np.newaxis, :],
                "seq_mask": seq_mask[np.newaxis, :],
                "window_features": win_vec[np.newaxis, :],
            },
        )
        risk_score = float(np.clip(scores[0], 0.0, 1.0))
        recon_error = float(max(0.0, recons[0]))
        tags = derive_reason_tags(
            risk_score=risk_score,
            recon_error=recon_error,
            stats=stats,
            recon_threshold=self.recon_threshold,
        )
        return risk_score, recon_error, tags, stats


class RedisWindowTracker:
    """Maintains per-tenant sliding windows and sequence token buffers in Redis."""

    def __init__(
        self,
        redis_client: Any,
        scorer: OnnxAnomalyScorer,
        window_seconds: int = 60,
        risk_ttl_seconds: int = 20,
        max_window_events: int = 300,
    ) -> None:
        self.redis = redis_client
        self.scorer = scorer
        self.window_seconds = window_seconds
        self.risk_ttl_seconds = risk_ttl_seconds
        self.max_window_events = max_window_events

    def process_event(self, event: Mapping[str, Any], now_ms: int | None = None) -> ScoringResult:
        tenant_id = str(event["tenant_id"])
        event_ts = int(event.get("timestamp_ms") or (now_ms or int(time.time() * 1000)))
        current_ms = int(now_ms if now_ms is not None else max(int(time.time() * 1000), event_ts))
        cutoff_ms = current_ms - (self.window_seconds * 1000)

        win_key = f"{WIN_KEY_PREFIX}{tenant_id}"
        seq_key = f"{SEQ_KEY_PREFIX}{tenant_id}"
        risk_key = f"{RISK_KEY_PREFIX}{tenant_id}"

        compact_member = json.dumps(
            {
                "u": event.get("event_id") or uuid.uuid4().hex,
                "ep": str(event.get("endpoint_group", "other")),
                "m": str(event.get("method", "GET")),
                "s": int(event.get("status_code", 200)),
                "l": float(event.get("latency_ms", 0.0)),
                "rq": int(event.get("request_bytes", 0)),
                "rs": int(event.get("response_bytes", 0)),
                "t": event_ts,
            },
            separators=(",", ":"),
        )
        token_id = encode_event_token(event)
        state_ttl = max(self.window_seconds * 2, 120)

        pipe = self.redis.pipeline(transaction=False)
        pipe.zadd(win_key, {compact_member: event_ts})
        pipe.zremrangebyscore(win_key, "-inf", cutoff_ms)
        pipe.zrange(win_key, -self.max_window_events, -1)
        pipe.expire(win_key, state_ttl)
        pipe.rpush(seq_key, str(token_id))
        pipe.ltrim(seq_key, -self.scorer.seq_len, -1)
        pipe.lrange(seq_key, 0, -1)
        pipe.expire(seq_key, state_ttl)
        results = pipe.execute()

        raw_members = results[2] or []
        raw_tokens = results[6] or []

        window_events: list[dict[str, Any]] = []
        for item in raw_members:
            text = item.decode("utf-8") if isinstance(item, bytes) else str(item)
            rec = json.loads(text)
            window_events.append(
                {
                    "endpoint_group": rec["ep"],
                    "method": rec["m"],
                    "status_code": rec["s"],
                    "latency_ms": rec["l"],
                    "request_bytes": rec["rq"],
                    "response_bytes": rec["rs"],
                    "timestamp_ms": rec["t"],
                }
            )

        tokens = [int(t.decode("utf-8") if isinstance(t, bytes) else t) for t in raw_tokens]

        risk_score, recon_error, tags, stats = self.scorer.score_window(
            events=window_events,
            tokens=tokens,
            window_seconds=float(self.window_seconds),
        )

        result = ScoringResult(
            tenant_id=tenant_id,
            risk_score=risk_score,
            recon_error=recon_error,
            reason_tags=tags,
            model_version=self.scorer.model_version,
            updated_at_ms=int(time.time() * 1000),
            window_event_count=int(stats["count"]),
            error_rate=float(stats["error_rate"]),
            rps=float(stats["rps"]),
        )
        self.redis.set(risk_key, json.dumps(result.to_dict()), ex=self.risk_ttl_seconds)
        return result
