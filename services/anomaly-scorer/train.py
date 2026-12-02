"""Offline reproducible training, evaluation, ONNX export, and manifest generation."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
import torch
import torch.nn as nn
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from torch.utils.data import DataLoader, TensorDataset

from anomaly_scorer.features import FEATURE_NAMES, NUM_WINDOW_FEATURES, SEQ_LEN, VOCAB_SIZE
from anomaly_scorer.model import PulseGuardTransformerAE
from anomaly_scorer.synthetic import (
    SCENARIO_CRED_STUFFING,
    SCENARIO_ENUMERATION,
    SCENARIO_ERROR_FLOOD,
    WindowDataset,
    generate_window_dataset,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("anomaly_scorer.train")


def set_seed(seed: int) -> None:
    np.random.seed(seed)
    torch.manual_seed(seed)


def find_best_f1_threshold(y_true: np.ndarray, scores: np.ndarray) -> float:
    best_f1 = -1.0
    tied_thresholds: list[float] = []
    for thr in np.linspace(0.20, 0.85, 66):
        preds = (scores >= thr).astype(np.int64)
        score = float(f1_score(y_true, preds, zero_division=0))
        if score > best_f1 + 1e-6:
            best_f1 = score
            tied_thresholds = [float(thr)]
        elif abs(score - best_f1) <= 1e-6:
            tied_thresholds.append(float(thr))
    return round(float(np.median(tied_thresholds)) if tied_thresholds else 0.5, 4)


def compute_metrics(
    y_true: np.ndarray,
    scores: np.ndarray,
    threshold: float,
    scenarios: list[str] | None = None,
) -> dict[str, Any]:
    preds = (scores >= threshold).astype(np.int64)
    metrics: dict[str, Any] = {
        "roc_auc": round(float(roc_auc_score(y_true, scores)), 6),
        "pr_auc": round(float(average_precision_score(y_true, scores)), 6),
        "threshold": round(float(threshold), 4),
        "precision": round(float(precision_score(y_true, preds, zero_division=0)), 6),
        "recall": round(float(recall_score(y_true, preds, zero_division=0)), 6),
        "f1": round(float(f1_score(y_true, preds, zero_division=0)), 6),
    }
    if scenarios is not None:
        per_scenario: dict[str, float] = {}
        sc_arr = np.array(scenarios)
        for sc in (SCENARIO_CRED_STUFFING, SCENARIO_ENUMERATION, SCENARIO_ERROR_FLOOD):
            mask = sc_arr == sc
            if np.any(mask):
                per_scenario[f"{sc}_recall"] = round(float(np.mean(preds[mask] == 1)), 6)
        metrics["per_scenario_recall"] = per_scenario
    return metrics


def evaluate_isolation_forest(
    train_ds: WindowDataset,
    val_ds: WindowDataset,
    test_ds: WindowDataset,
    mean: np.ndarray,
    std: np.ndarray,
    seed: int,
) -> dict[str, Any]:
    normal_mask = train_ds.labels == 0
    x_train_norm = (train_ds.window_features[normal_mask] - mean) / std
    x_val = (val_ds.window_features - mean) / std
    x_test = (test_ds.window_features - mean) / std

    iso = IsolationForest(
        n_estimators=150,
        contamination=0.05,
        random_state=seed,
        n_jobs=-1,
    )
    iso.fit(x_train_norm)

    # Higher score => more anomalous
    val_raw = -iso.decision_function(x_val)
    test_raw = -iso.decision_function(x_test)

    # Min-max scale onto [0, 1] using validation bounds for threshold selection
    lo, hi = float(np.percentile(val_raw, 1)), float(np.percentile(val_raw, 99))
    val_scores = np.clip((val_raw - lo) / max(hi - lo, 1e-6), 0.0, 1.0)
    test_scores = np.clip((test_raw - lo) / max(hi - lo, 1e-6), 0.0, 1.0)

    thr = find_best_f1_threshold(val_ds.labels, val_scores)
    return compute_metrics(test_ds.labels, test_scores, thr, test_ds.scenarios)


def train_and_export(
    artifact_dir: Path,
    model_version: str = "pg-transformer-v1.0.0",
    epochs: int = 18,
    batch_size: int = 64,
    lr: float = 1.5e-3,
    seed: int = 42,
) -> dict[str, Any]:
    set_seed(seed)
    artifact_dir.mkdir(parents=True, exist_ok=True)

    logger.info("Generating synthetic train/val/test traffic windows...")
    train_ds = generate_window_dataset(n_normal=1600, n_per_attack=220, seed=seed)
    val_ds = generate_window_dataset(n_normal=450, n_per_attack=70, seed=seed + 101)
    test_ds = generate_window_dataset(n_normal=600, n_per_attack=100, seed=seed + 202)

    # Fit normalization strictly on normal training windows
    normal_train_feats = train_ds.window_features[train_ds.labels == 0]
    feat_mean = np.mean(normal_train_feats, axis=0).astype(np.float32)
    feat_std = np.maximum(np.std(normal_train_feats, axis=0), 1e-4).astype(np.float32)

    iso_metrics = evaluate_isolation_forest(train_ds, val_ds, test_ds, feat_mean, feat_std, seed)
    logger.info("Baseline IsolationForest test metrics: %s", json.dumps(iso_metrics))

    model = PulseGuardTransformerAE(
        vocab_size=VOCAB_SIZE,
        seq_len=SEQ_LEN,
        num_window_features=NUM_WINDOW_FEATURES,
    )
    model.set_normalization(torch.from_numpy(feat_mean), torch.from_numpy(feat_std))

    train_loader = DataLoader(
        TensorDataset(
            torch.from_numpy(train_ds.seq_tokens),
            torch.from_numpy(train_ds.seq_mask),
            torch.from_numpy(train_ds.window_features),
            torch.from_numpy(train_ds.labels).float(),
        ),
        batch_size=batch_size,
        shuffle=True,
    )

    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    bce_loss_fn = nn.BCEWithLogitsLoss()

    best_val_pr_auc = -1.0
    best_state: dict[str, torch.Tensor] | None = None

    for epoch in range(1, epochs + 1):
        model.train()
        total_loss = 0.0
        for st, sm, wf, y in train_loader:
            optimizer.zero_grad()
            logits, recon_err = model.forward_logits(st, sm, wf)
            bce = bce_loss_fn(logits, y)
            # Encourage low reconstruction error on normal traffic windows
            normal_mask = y < 0.5
            recon_loss = torch.mean(recon_err[normal_mask]) if torch.any(normal_mask) else torch.tensor(0.0)
            loss = bce + 0.25 * recon_loss
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=2.0)
            optimizer.step()
            total_loss += float(loss.item()) * len(y)

        model.eval()
        with torch.no_grad():
            val_scores, _ = model(
                torch.from_numpy(val_ds.seq_tokens),
                torch.from_numpy(val_ds.seq_mask),
                torch.from_numpy(val_ds.window_features),
            )
            val_np = val_scores.numpy()
            val_pr_auc = float(average_precision_score(val_ds.labels, val_np))
            val_roc_auc = float(roc_auc_score(val_ds.labels, val_np))

        if val_pr_auc >= best_val_pr_auc:
            best_val_pr_auc = val_pr_auc
            best_state = {k: v.detach().clone() for k, v in model.state_dict().items()}

        if epoch == 1 or epoch % 5 == 0 or epoch == epochs:
            logger.info(
                "Epoch %02d/%02d | loss=%.4f | val_roc_auc=%.4f | val_pr_auc=%.4f",
                epoch,
                epochs,
                total_loss / len(train_ds.labels),
                val_roc_auc,
                val_pr_auc,
            )

    assert best_state is not None
    model.load_state_dict(best_state)
    model.eval()

    with torch.no_grad():
        val_scores_t, val_recon_t = model(
            torch.from_numpy(val_ds.seq_tokens),
            torch.from_numpy(val_ds.seq_mask),
            torch.from_numpy(val_ds.window_features),
        )
        test_scores_t, _ = model(
            torch.from_numpy(test_ds.seq_tokens),
            torch.from_numpy(test_ds.seq_mask),
            torch.from_numpy(test_ds.window_features),
        )

    val_scores_np = val_scores_t.numpy()
    val_recon_np = val_recon_t.numpy()
    normal_val_recon = val_recon_np[val_ds.labels == 0]
    recon_p95 = float(np.percentile(normal_val_recon, 95))

    best_thr = find_best_f1_threshold(val_ds.labels, val_scores_np)
    torch_test_metrics = compute_metrics(test_ds.labels, test_scores_t.numpy(), best_thr, test_ds.scenarios)
    logger.info("PyTorch Transformer test metrics: %s", json.dumps(torch_test_metrics))

    onnx_path = artifact_dir / "anomaly_model.onnx"
    dummy_st = torch.from_numpy(test_ds.seq_tokens[:2])
    dummy_sm = torch.from_numpy(test_ds.seq_mask[:2])
    dummy_wf = torch.from_numpy(test_ds.window_features[:2])

    torch.onnx.export(
        model,
        (dummy_st, dummy_sm, dummy_wf),
        str(onnx_path),
        input_names=["seq_tokens", "seq_mask", "window_features"],
        output_names=["anomaly_score", "recon_error"],
        dynamic_axes={
            "seq_tokens": {0: "batch_size"},
            "seq_mask": {0: "batch_size"},
            "window_features": {0: "batch_size"},
            "anomaly_score": {0: "batch_size"},
            "recon_error": {0: "batch_size"},
        },
        opset_version=17,
        do_constant_folding=True,
    )
    logger.info("Exported ONNX model to %s", onnx_path)

    # Verify ONNX Runtime parity against PyTorch on the full test set
    sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    ort_scores, ort_recon = sess.run(
        ["anomaly_score", "recon_error"],
        {
            "seq_tokens": test_ds.seq_tokens,
            "seq_mask": test_ds.seq_mask,
            "window_features": test_ds.window_features,
        },
    )
    max_parity_diff = float(np.max(np.abs(ort_scores - test_scores_t.numpy())))
    onnx_test_metrics = compute_metrics(test_ds.labels, ort_scores, best_thr, test_ds.scenarios)
    logger.info(
        "ONNX Runtime parity verified | max_abs_diff=%.8f | onnx_test_metrics=%s",
        max_parity_diff,
        json.dumps(onnx_test_metrics),
    )

    manifest: dict[str, Any] = {
        "model_version": model_version,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "onnx_file": onnx_path.name,
        "seq_len": SEQ_LEN,
        "vocab_size": VOCAB_SIZE,
        "feature_names": FEATURE_NAMES,
        "thresholds": {
            "anomaly_threshold": best_thr,
            "throttle_threshold": round(max(0.45, best_thr * 0.85), 4),
            "block_threshold": round(min(0.95, max(0.75, best_thr * 1.15)), 4),
            "normal_recon_p95": round(recon_p95, 6),
        },
        "parity": {
            "max_abs_diff": max_parity_diff,
            "verified": bool(max_parity_diff < 1e-4),
        },
        "metrics": {
            "transformer_onnx": onnx_test_metrics,
            "transformer_pytorch": torch_test_metrics,
            "isolation_forest_baseline": iso_metrics,
        },
    }

    manifest_path = artifact_dir / "model_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    logger.info("Wrote model manifest to %s", manifest_path)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Train PulseGuard Transformer ONNX anomaly scorer")
    parser.add_argument(
        "--artifact-dir",
        type=Path,
        default=Path(os.environ.get("ARTIFACT_DIR", "artifacts")),
    )
    parser.add_argument("--model-version", type=str, default="pg-transformer-v1.0.0")
    parser.add_argument("--epochs", type=int, default=18)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    train_and_export(
        artifact_dir=args.artifact_dir,
        model_version=args.model_version,
        epochs=args.epochs,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
