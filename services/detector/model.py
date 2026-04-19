"""Anomaly detection model.

Two detectors run in parallel:

1. StatisticalDetector — maintains rolling mean/std per feature, flags any
   window where |z-score| > threshold on any feature. Interpretable: we
   can tell the user *which* feature spiked.

2. IsolationForestDetector — warms up by buffering WARMUP_WINDOWS feature
   vectors, then fits IsolationForest. Scores subsequent windows; flags
   if anomaly score is below the contamination-implied cutoff. Catches
   subtle multivariate drift that no single feature reveals.

A window is anomalous if EITHER detector fires. The alert payload carries
which detectors fired and why, so downstream consumers can prioritize.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Literal

import numpy as np
from features import FEATURE_NAMES
from sklearn.ensemble import IsolationForest

DetectorName = Literal["statistical", "isolation_forest"]


@dataclass
class AnomalyResult:
    is_anomaly: bool
    detectors_fired: list[DetectorName]
    reasons: list[str]  # human-readable, e.g. "error_rate z=4.2"
    iforest_score: float | None = None


class StatisticalDetector:
    """Rolling z-score detector with Welford-style updates.

    Uses a fixed-size rolling window (deque) of past feature vectors; per
    window, recomputes mean/std cheaply on the deque contents. Not as
    numerically optimal as true streaming stats, but clearer to read and
    plenty fast at our scale.
    """

    def __init__(self, window_size: int = 120, z_threshold: float = 3.0):
        self.window_size = window_size
        self.z_threshold = z_threshold
        self._history: deque[np.ndarray] = deque(maxlen=window_size)

    def update_and_score(self, fv: np.ndarray) -> tuple[bool, list[str]]:
        # Need some history before z-score is meaningful.
        if len(self._history) < 20:
            self._history.append(fv)
            return False, []

        arr = np.stack(list(self._history))
        mean = arr.mean(axis=0)
        std = arr.std(axis=0, ddof=1)
        # Avoid division by zero for features that are currently constant.
        std_safe = np.where(std < 1e-6, 1e-6, std)
        z = (fv - mean) / std_safe

        reasons = []
        for i, name in enumerate(FEATURE_NAMES):
            if abs(z[i]) > self.z_threshold:
                reasons.append(f"{name} z={z[i]:+.2f}")

        self._history.append(fv)
        return bool(reasons), reasons


class IsolationForestDetector:
    """Isolation Forest with a warmup phase, then periodic refits."""

    def __init__(
        self,
        warmup_windows: int = 60,
        refit_every: int = 180,
        contamination: float = 0.05,
        buffer_size: int = 1000,
    ):
        self.warmup_windows = warmup_windows
        self.refit_every = refit_every
        self.contamination = contamination
        self._buffer: deque[np.ndarray] = deque(maxlen=buffer_size)
        self._model: IsolationForest | None = None
        self._since_fit = 0

    @property
    def is_ready(self) -> bool:
        return self._model is not None

    def _fit(self) -> None:
        X = np.stack(list(self._buffer))
        self._model = IsolationForest(
            n_estimators=100,
            contamination=self.contamination,
            random_state=42,
        )
        self._model.fit(X)
        self._since_fit = 0

    def update_and_score(self, fv: np.ndarray) -> tuple[bool, float | None, str]:
        """Return (is_anomaly, score, reason_if_any)."""
        self._buffer.append(fv)

        # Warmup: accumulate, no scoring yet.
        if not self.is_ready:
            if len(self._buffer) >= self.warmup_windows:
                self._fit()
            return False, None, ""

        # Periodic refit on the rolling buffer.
        self._since_fit += 1
        if self._since_fit >= self.refit_every:
            self._fit()

        # decision_function: higher = more normal. predict: -1 = anomaly.
        score = float(self._model.decision_function(fv.reshape(1, -1))[0])
        pred = int(self._model.predict(fv.reshape(1, -1))[0])
        if pred == -1:
            return True, score, f"iforest score={score:+.3f}"
        return False, score, ""


class CombinedDetector:
    """Runs both detectors, combines their verdicts."""

    def __init__(
        self,
        z_threshold: float = 3.0,
        warmup_windows: int = 60,
        refit_every: int = 180,
        contamination: float = 0.05,
    ):
        self.stat = StatisticalDetector(z_threshold=z_threshold)
        self.iforest = IsolationForestDetector(
            warmup_windows=warmup_windows,
            refit_every=refit_every,
            contamination=contamination,
        )

    def score(self, fv: np.ndarray) -> AnomalyResult:
        stat_fired, stat_reasons = self.stat.update_and_score(fv)
        if_fired, if_score, if_reason = self.iforest.update_and_score(fv)

        fired: list[DetectorName] = []
        reasons: list[str] = []
        if stat_fired:
            fired.append("statistical")
            reasons.extend(stat_reasons)
        if if_fired:
            fired.append("isolation_forest")
            reasons.append(if_reason)

        return AnomalyResult(
            is_anomaly=bool(fired),
            detectors_fired=fired,
            reasons=reasons,
            iforest_score=if_score,
        )
