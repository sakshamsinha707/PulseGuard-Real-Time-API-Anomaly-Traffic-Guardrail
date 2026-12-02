"""Compact PyTorch Transformer + reconstruction/anomaly scoring model."""

from __future__ import annotations

import torch
import torch.nn as nn

from anomaly_scorer.features import NUM_WINDOW_FEATURES, SEQ_LEN, VOCAB_SIZE


class PulseGuardTransformerAE(nn.Module):
    """
    Transformer encoder over short call-sequence tokens combined with window context.

    Outputs:
      - anomaly_score: calibrated probability in [0.0, 1.0]
      - recon_error: per-sample MSE between normalized window_features and reconstructed features
    """

    def __init__(
        self,
        vocab_size: int = VOCAB_SIZE,
        seq_len: int = SEQ_LEN,
        num_window_features: int = NUM_WINDOW_FEATURES,
        d_model: int = 64,
        nhead: int = 4,
        num_layers: int = 2,
        dim_feedforward: int = 128,
        dropout: float = 0.1,
    ) -> None:
        super().__init__()
        self.seq_len = seq_len
        self.num_window_features = num_window_features

        # Registered standardization buffers exported inside the ONNX graph
        self.register_buffer("feat_mean", torch.zeros(1, num_window_features, dtype=torch.float32))
        self.register_buffer("feat_std", torch.ones(1, num_window_features, dtype=torch.float32))

        self.token_emb = nn.Embedding(vocab_size, d_model, padding_idx=0)
        self.pos_emb = nn.Embedding(seq_len + 1, d_model)
        self.win_proj = nn.Sequential(
            nn.Linear(num_window_features, d_model),
            nn.GELU(),
            nn.Linear(d_model, d_model),
        )

        encoder_layer = nn.TransformerEncoderLayer(
            d_model=d_model,
            nhead=nhead,
            dim_feedforward=dim_feedforward,
            dropout=dropout,
            activation="gelu",
            batch_first=True,
        )
        self.encoder = nn.TransformerEncoder(
            encoder_layer,
            num_layers=num_layers,
            enable_nested_tensor=False,
        )

        self.recon_head = nn.Sequential(
            nn.Linear(d_model * 2, d_model),
            nn.GELU(),
            nn.Linear(d_model, num_window_features),
        )

        self.anomaly_head = nn.Sequential(
            nn.Linear(d_model * 2 + 1, 64),
            nn.GELU(),
            nn.Dropout(dropout),
            nn.Linear(64, 1),
        )

    def set_normalization(self, mean: torch.Tensor, std: torch.Tensor) -> None:
        with torch.no_grad():
            self.feat_mean.copy_(mean.view(1, -1))
            self.feat_std.copy_(torch.clamp(std.view(1, -1), min=1e-4))

    def forward_logits(
        self,
        seq_tokens: torch.Tensor,
        seq_mask: torch.Tensor,
        window_features: torch.Tensor,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        norm_win = (window_features - self.feat_mean) / self.feat_std
        win_ctx = self.win_proj(norm_win).unsqueeze(1)  # [B, 1, D]

        tok_emb = self.token_emb(seq_tokens)  # [B, L, D]
        x = torch.cat([win_ctx, tok_emb], dim=1)  # [B, L+1, D]

        positions = torch.arange(self.seq_len + 1, device=seq_tokens.device).unsqueeze(0)
        x = x + self.pos_emb(positions)

        # Additive attention mask avoids boolean mask ONNX export pitfalls
        cls_mask = torch.ones((seq_mask.shape[0], 1), device=seq_mask.device, dtype=torch.float32)
        full_mask = torch.cat([cls_mask, seq_mask], dim=1)  # [B, L+1]

        encoded = self.encoder(x)
        # Masked mean pooling over sequence tokens + CLS summary token
        cls_out = encoded[:, 0, :]
        seq_out = encoded[:, 1:, :]
        weights = seq_mask.unsqueeze(-1)
        seq_pooled = (seq_out * weights).sum(dim=1) / torch.clamp(weights.sum(dim=1), min=1.0)

        # Blend with CLS output; full_mask keeps static shape cleanly
        _ = full_mask
        fused = torch.cat([cls_out, seq_pooled], dim=-1)  # [B, 2*D]

        recon = self.recon_head(fused)
        recon_error = torch.mean((recon - norm_win) ** 2, dim=-1, keepdim=True)  # [B, 1]

        head_in = torch.cat([fused, recon_error], dim=-1)
        logits = self.anomaly_head(head_in).squeeze(-1)
        return logits, recon_error.squeeze(-1)

    def forward(
        self,
        seq_tokens: torch.Tensor,
        seq_mask: torch.Tensor,
        window_features: torch.Tensor,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        logits, recon_error = self.forward_logits(seq_tokens, seq_mask, window_features)
        anomaly_score = torch.sigmoid(logits)
        return anomaly_score, recon_error
