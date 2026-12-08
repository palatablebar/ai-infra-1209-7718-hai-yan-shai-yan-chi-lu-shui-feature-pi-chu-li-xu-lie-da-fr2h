"""Temporal leakage counterfactual testing, PR-AUC/F1/ECE computation, and empty-bucket guards."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from saltpan_brine_feats.brine_stream_guard.service import guard_brine_stream
from saltpan_brine_feats.evap_welford_stat.service import fit_historical_pan_stats

from .contracts import OutageDetectionReport, TemporalLeakageProbeResult


def compare_future_counterfactual(
    base_records: Sequence[Mapping[str, Any]],
    future_mutated_records: Sequence[Mapping[str, Any]],
    cutoff_ts: int,
    eps: float = 1e-8,
) -> TemporalLeakageProbeResult:
    """Verify historical Welford baselines remain bit-identical when future records/labels change."""
    part_base = guard_brine_stream(base_records, cutoff_ts)
    part_mut = guard_brine_stream(future_mutated_records, cutoff_ts)

    stats_base = fit_historical_pan_stats(part_base.safe_observations, cutoff_ts, eps=eps)
    stats_mut = fit_historical_pan_stats(part_mut.safe_observations, cutoff_ts, eps=eps)

    max_mean_diff = 0.0
    max_var_diff = 0.0
    all_stages = set(stats_base.keys()) | set(stats_mut.keys())
    for stage in all_stages:
        if stage not in stats_base or stage not in stats_mut:
            max_mean_diff = float("inf")
            max_var_diff = float("inf")
            break
        sb = stats_base[stage]
        sm = stats_mut[stage]
        for attr in ("baume_stat", "temp_stat", "evap_index_stat"):
            a = getattr(sb, attr)
            b = getattr(sm, attr)
            max_mean_diff = max(max_mean_diff, abs(a.mean - b.mean))
            max_var_diff = max(max_var_diff, abs(a.variance - b.variance))

    verified = (max_mean_diff == 0.0) and (max_var_diff == 0.0)
    status = "ZERO_LEAKAGE_VERIFIED" if verified else "TEMPORAL_LEAKAGE_DETECTED"
    return TemporalLeakageProbeResult(
        cutoff_ts=cutoff_ts,
        zero_leakage_verified=verified,
        max_baseline_mean_diff=max_mean_diff,
        max_baseline_var_diff=max_var_diff,
        blocked_future_items=len(part_mut.blocked_records),
        status_code=status,
    )


def _compute_ece(pairs: Sequence[tuple[float, bool]], num_bins: int = 5) -> float:
    if not pairs:
        return 0.0
    total = len(pairs)
    ece = 0.0
    for b in range(num_bins):
        lo = b / num_bins
        hi = (b + 1) / num_bins
        bucket = [
            (p, 1.0 if y else 0.0)
            for p, y in pairs
            if (p >= lo and (p < hi or (b == num_bins - 1 and p <= hi)))
        ]
        if not bucket:
            continue
        conf_avg = sum(p for p, _ in bucket) / len(bucket)
        acc_avg = sum(y for _, y in bucket) / len(bucket)
        ece += (len(bucket) / total) * abs(conf_avg - acc_avg)
    return ece


def _compute_pr_auc(pairs: Sequence[tuple[float, bool]]) -> float:
    total_pos = sum(1 for _, y in pairs if y)
    if total_pos == 0:
        return 0.0
    ranked = sorted(pairs, key=lambda item: (-item[0], not item[1]))
    tp = 0
    fp = 0
    prev_recall = 0.0
    auc = 0.0
    for _prob, is_pos in ranked:
        if is_pos:
            tp += 1
        else:
            fp += 1
        recall = tp / total_pos
        precision = tp / (tp + fp)
        auc += (recall - prev_recall) * precision
        prev_recall = recall
    return auc


def probe_outage_recall_and_ece(
    probe_cases: Sequence[Mapping[str, Any]],
    prob_threshold: float = 0.5,
) -> OutageDetectionReport:
    """Compute precision, recall, F1, PR-AUC, and ECE with explicit empty-outage-bucket safety."""
    if not probe_cases:
        return OutageDetectionReport(
            total_samples=0,
            positive_outage_count=0,
            status_code="EMPTY_PROBE_INPUT",
            precision=0.0,
            recall=0.0,
            f1_score=0.0,
            pr_auc=0.0,
            ece_score=0.0,
            warnings=("NO_SAMPLES_PROVIDED",),
        )

    pairs: list[tuple[float, bool]] = []
    for row in probe_cases:
        prob = min(1.0, max(0.0, float(row.get("predicted_outage_prob", 0.0))))
        label = bool(row.get("is_true_outage_or_ood", False))
        pairs.append((prob, label))

    pos_count = sum(1 for _, y in pairs if y)
    ece = _compute_ece(pairs)

    if pos_count == 0:
        return OutageDetectionReport(
            total_samples=len(pairs),
            positive_outage_count=0,
            status_code="EMPTY_OUTAGE_BUCKET",
            precision=0.0,
            recall=0.0,
            f1_score=0.0,
            pr_auc=0.0,
            ece_score=ece,
            warnings=("NO_POSITIVE_OUTAGE_CASES",),
        )

    tp = sum(1 for p, y in pairs if p >= prob_threshold and y)
    fp = sum(1 for p, y in pairs if p >= prob_threshold and not y)
    fn = sum(1 for p, y in pairs if p < prob_threshold and y)

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0.0 else 0.0
    pr_auc = _compute_pr_auc(pairs)

    return OutageDetectionReport(
        total_samples=len(pairs),
        positive_outage_count=pos_count,
        status_code="EVALUATED",
        precision=precision,
        recall=recall,
        f1_score=f1,
        pr_auc=pr_auc,
        ece_score=ece,
    )


def evaluate_outage_calibration(
    probe_cases: Sequence[Mapping[str, Any]],
    raw_logits: Sequence[float] | None = None,
    temperature: float = 1.0,
) -> dict[str, Any]:
    """Compare raw vs temperature-calibrated outage probabilities and report ECE reduction."""
    report = probe_outage_recall_and_ece(probe_cases)
    result: dict[str, Any] = {
        "status_code": report.status_code,
        "total_samples": report.total_samples,
        "positive_outage_count": report.positive_outage_count,
        "ece_score": report.ece_score,
        "pr_auc": report.pr_auc,
        "f1_score": report.f1_score,
    }
    if raw_logits is not None and len(raw_logits) == len(probe_cases) and temperature > 0.0:
        import math

        raw_pairs: list[tuple[float, bool]] = []
        cal_pairs: list[tuple[float, bool]] = []
        for logit, row in zip(raw_logits, probe_cases):
            label = bool(row.get("is_true_outage_or_ood", False))
            raw_p = 1.0 / (1.0 + math.exp(-max(-60.0, min(60.0, float(logit)))))
            cal_p = 1.0 / (1.0 + math.exp(-max(-60.0, min(60.0, float(logit) / temperature))))
            raw_pairs.append((raw_p, label))
            cal_pairs.append((cal_p, label))
        result["raw_ece"] = _compute_ece(raw_pairs)
        result["calibrated_ece"] = _compute_ece(cal_pairs)
    return result
