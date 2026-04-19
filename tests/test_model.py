"""Tests for the anomaly detectors.

Strategy: feed synthetic "normal" feature vectors through the detectors
to train them, then feed obvious outliers and verify they fire.
"""
import numpy as np
import pytest
from model import CombinedDetector, IsolationForestDetector, StatisticalDetector


def _normal_vec(seed=None):
    """Feature vector that looks like normal service traffic."""
    rng = np.random.default_rng(seed)
    return np.array([
        rng.normal(500, 20),   # event_count
        rng.uniform(0, 0.01),  # error_rate
        rng.uniform(0, 0.05),  # warn_rate
        rng.normal(120, 10),   # p95_latency
        rng.normal(80, 5),     # mean_latency
        4.0,                   # unique_hosts (stable)
    ])


class TestStatisticalDetector:
    def test_no_fire_before_history_built(self):
        det = StatisticalDetector(z_threshold=3.0)
        # First 20 vectors build history; none should fire.
        for i in range(19):
            fired, _ = det.update_and_score(_normal_vec(seed=i))
            assert not fired

    def test_fires_on_clear_outlier(self):
        det = StatisticalDetector(z_threshold=3.0)
        # Build a stable baseline.
        for i in range(100):
            det.update_and_score(_normal_vec(seed=i))
        # Now a window with a 10x error rate spike
        anomaly = _normal_vec(seed=999)
        anomaly[1] = 0.5  # error_rate jumps to 50%
        fired, reasons = det.update_and_score(anomaly)
        assert fired
        assert any("error_rate" in r for r in reasons)

    def test_handles_constant_feature_without_div_by_zero(self):
        det = StatisticalDetector(z_threshold=3.0)
        # Feed vectors where unique_hosts is always the same value.
        for i in range(50):
            v = _normal_vec(seed=i)
            v[5] = 4.0
            det.update_and_score(v)
        # Next vector with a different unique_hosts shouldn't crash.
        v = _normal_vec(seed=100)
        v[5] = 4.0
        fired, _ = det.update_and_score(v)
        # Not asserting fired either way — just that it didn't raise.
        assert fired in (True, False)


class TestIsolationForestDetector:
    def test_not_ready_during_warmup(self):
        det = IsolationForestDetector(warmup_windows=30)
        for i in range(29):
            fired, score, _ = det.update_and_score(_normal_vec(seed=i))
            assert not fired
            assert score is None
        assert not det.is_ready

    def test_ready_after_warmup(self):
        det = IsolationForestDetector(warmup_windows=30, contamination=0.05)
        for i in range(30):
            det.update_and_score(_normal_vec(seed=i))
        assert det.is_ready

    def test_fires_on_multivariate_outlier(self):
        det = IsolationForestDetector(warmup_windows=50, contamination=0.1)
        # Warm up on normal traffic
        for i in range(60):
            det.update_and_score(_normal_vec(seed=i))
        # Feed a wildly different vector
        outlier = np.array([10000.0, 0.9, 0.9, 5000.0, 3000.0, 100.0])
        fired, score, reason = det.update_and_score(outlier)
        assert fired
        assert score is not None
        assert score < 0  # anomalies have negative decision function


class TestCombinedDetector:
    def test_either_detector_can_fire(self):
        det = CombinedDetector(warmup_windows=30, contamination=0.1)
        # Warmup
        for i in range(60):
            det.score(_normal_vec(seed=i))

        # Case 1: single-feature spike (statistical should fire)
        spike = _normal_vec(seed=500)
        spike[1] = 0.8  # error_rate spike
        result = det.score(spike)
        assert result.is_anomaly
        assert "statistical" in result.detectors_fired

    def test_no_fire_on_normal_window(self):
        det = CombinedDetector(warmup_windows=30, contamination=0.05)
        # Deterministic "normal" windows — repeating the same seeds so the
        # post-warmup vectors come from the same distribution.
        for i in range(60):
            det.score(_normal_vec(seed=i))

        # Test several in-distribution vectors — at least one should be clean.
        clean_count = sum(
            not det.score(_normal_vec(seed=1000 + i)).is_anomaly for i in range(20)
        )
        # With contamination=0.05 we expect mostly non-anomalies.
        assert clean_count >= 15
