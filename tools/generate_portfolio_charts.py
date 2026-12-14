"""Generate 300-DPI light-theme benchmark figures from committed metric artifacts.

Reads:
  - ml/models/station_risk_metrics.json
  - docs/phases/detector_comparison_multiscenario.csv
  - docs/phases/degradation_curve.csv

Writes:
  - docs/assets/model_b_bayes_audit.png
  - docs/assets/detector_crn_benchmark.png
  - docs/assets/sensor_gap_degradation.png
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "docs" / "assets"
METRICS_JSON = ROOT / "ml" / "models" / "station_risk_metrics.json"
DETECTOR_CSV = ROOT / "docs" / "phases" / "detector_comparison_multiscenario.csv"
DEGRADATION_CSV = ROOT / "docs" / "phases" / "degradation_curve.csv"

PURPLE = "#A100FF"
INK = "#1A1A1A"
MUTED = "#6B7280"
ORANGE = "#E8590C"
GREEN = "#1E8E3E"
GRID = "#E5E7EB"


def _style_ax(ax: plt.Axes) -> None:
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color(MUTED)
    ax.spines["bottom"].set_color(MUTED)
    ax.tick_params(colors=INK, labelsize=9)
    ax.grid(axis="x", color=GRID, linestyle="--", linewidth=0.8, alpha=0.8)
    ax.set_axisbelow(True)


def plot_model_b_bayes_audit() -> None:
    raw = json.loads(METRICS_JSON.read_text(encoding="utf-8"))
    model = raw["model"]
    prev = raw["previous_model_for_comparison"]
    po = raw["partial_observability_eval"]
    single = raw["single_feature_baseline_cycle_time_z"]

    inst_cnt = po["station_count"] - po["dark_station_count"]
    labels = [
        "Bayes-Optimal Ceiling (Oracle Risk)",
        "Monotone Logistic + Platt (Shipped)",
        f"Masked Dark-Station Eval ({inst_cnt}/{po['station_count']} sens.)",
        "Monotone XGBoost (Superseded)",
        "Single-Feature Baseline (cycle_time_z)",
        "No-Skill Base Rate (0.84% Test Pos.)",
    ]
    values = [
        model["ceiling_pr_auc"],
        model["pr_auc"],
        po["pr_auc_inferred"],
        prev["pr_auc"],
        single["pr_auc"],
        model["no_skill_pr_auc"],
    ]
    colors = [INK, PURPLE, "#7B2CBF", ORANGE, "#64748B", "#CBD5E1"]

    fig, ax = plt.subplots(figsize=(8.6, 4.2), dpi=300)
    y = np.arange(len(labels))[::-1]
    bars = ax.barh(y, values, color=colors, height=0.58)
    ax.set_yticks(y, labels)
    ax.set_xlabel(
        "PR-AUC on Unseen Config E (36,711 rows, 0.84% positive)", fontsize=9.5, color=INK
    )
    ax.set_title(
        "Model B Rare-Event Defect Risk: 97.5% of Bayes-Optimal PR-AUC Ceiling",
        fontsize=11.5,
        fontweight="bold",
        color=INK,
        pad=10,
    )
    ax.set_xlim(0, max(values) * 1.28)
    _style_ax(ax)

    for bar, val in zip(bars, values, strict=True):
        pct = 100.0 * val / model["ceiling_pr_auc"]
        ax.text(
            val + 0.0015,
            bar.get_y() + bar.get_height() / 2,
            f"{val:.4f} ({pct:.1f}%)",
            va="center",
            ha="left",
            fontsize=8.5,
            color=INK,
        )

    fig.tight_layout()
    fig.savefig(ASSETS / "model_b_bayes_audit.png", dpi=300)
    plt.close(fig)


def plot_detector_crn_benchmark() -> None:
    with DETECTOR_CSV.open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))

    by_det_station: dict[tuple[str, str], list[int]] = defaultdict(list)
    by_det_all: dict[str, list[int]] = defaultdict(list)
    for r in rows:
        det = r["detector"]
        st = r["scenario_station"]
        hit = 1 if r["top1_correct"].strip().lower() == "true" else 0
        by_det_station[(det, st)].append(hit)
        by_det_all[det].append(hit)

    detectors = sorted(
        by_det_all.keys(),
        key=lambda d: sum(by_det_all[d]) / len(by_det_all[d]),
        reverse=True,
    )
    pretty = {
        "busy_ratio": "Busy Ratio",
        "active_period": "Active Period (APM)",
        "active_period_normalized": "Active Period (Norm.)",
        "turning_point": "Turning Point",
        "queue_length": "Queue Length",
        "arrow": "Arrow Method",
        "utilization": "Utilization",
    }

    stations = ["S05", "S17", "S25"]
    x = np.arange(len(detectors))
    w = 0.25

    fig, ax = plt.subplots(figsize=(9.2, 4.4), dpi=300)
    palette = ["#334155", PURPLE, ORANGE]
    for idx, st in enumerate(stations):
        accs = [
            100.0 * sum(by_det_station[(d, st)]) / max(1, len(by_det_station[(d, st)]))
            for d in detectors
        ]
        ax.bar(x + (idx - 1) * w, accs, width=w, label=f"Ground Truth = {st}", color=palette[idx])

    overall = [100.0 * sum(by_det_all[d]) / len(by_det_all[d]) for d in detectors]
    for xi, ov in zip(x, overall, strict=True):
        ax.text(
            xi, 105, f"Avg {ov:.1f}%", ha="center", va="bottom",
            fontsize=8, fontweight="bold", color=INK,
        )

    ax.set_xticks(x, [pretty.get(d, d) for d in detectors], rotation=18, ha="right")
    ax.set_ylabel("Top-1 Identification Accuracy (%)", fontsize=9.5, color=INK)
    ax.set_ylim(0, 118)
    ax.set_title(
        "7 Bottleneck Detectors Across 30 CRN Trials (S05, S17, S25): Point Stats Fail at S25",
        fontsize=11,
        fontweight="bold",
        color=INK,
        pad=10,
    )
    ax.grid(axis="y", color=GRID, linestyle="--", linewidth=0.8, alpha=0.8)
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(frameon=False, loc="upper right", fontsize=8.5)

    fig.tight_layout()
    fig.savefig(ASSETS / "detector_crn_benchmark.png", dpi=300)
    plt.close(fig)


def plot_sensor_gap_degradation() -> None:
    with DEGRADATION_CSV.open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))

    cov = [int(r["coverage_pct"]) for r in rows]
    graph_err = [100.0 * float(r["mean_relative_error"]) for r in rows]
    prior_err = [100.0 * float(r["prior_only_mean_relative_error"]) for r in rows]
    improv = [float(r["improvement_over_prior_pct"]) for r in rows]

    fig, ax = plt.subplots(figsize=(8.4, 4.1), dpi=300)
    ax.plot(
        cov, prior_err, marker="s", linestyle="--", color=MUTED,
        linewidth=2.0, label="Zone-Prior Baseline",
    )
    ax.plot(
        cov, graph_err, marker="o", color=PURPLE,
        linewidth=2.6, label="Harmonic Extension (Ours)",
    )
    ax.fill_between(cov, graph_err, prior_err, color=PURPLE, alpha=0.10)

    for c, ge, imp in zip(cov, graph_err, improv, strict=True):
        ax.annotate(
            f"-{imp:.1f}% err",
            (c, ge),
            textcoords="offset points",
            xytext=(0, -14),
            ha="center",
            fontsize=8,
            color=GREEN,
            fontweight="bold",
        )

    ax.invert_xaxis()
    ax.set_xlabel("Instrumented Station Coverage (%)", fontsize=9.5, color=INK)
    ax.set_ylabel("Mean Relative Cycle-Time Error (%)", fontsize=9.5, color=INK)
    ax.set_ylim(3.5, 8.8)
    ax.set_title(
        "Harmonic Graph Inference vs. Zone-Prior Baseline (90% -> 40% Sensor Coverage)",
        fontsize=11,
        fontweight="bold",
        color=INK,
        pad=10,
    )
    ax.grid(True, color=GRID, linestyle="--", linewidth=0.8, alpha=0.8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(frameon=False, loc="upper left", fontsize=9)

    fig.tight_layout()
    fig.savefig(ASSETS / "sensor_gap_degradation.png", dpi=300)
    plt.close(fig)


def main() -> None:
    ASSETS.mkdir(parents=True, exist_ok=True)
    plot_model_b_bayes_audit()
    plot_detector_crn_benchmark()
    plot_sensor_gap_degradation()
    print(f"Generated 3 charts in {ASSETS}")


if __name__ == "__main__":
    main()
