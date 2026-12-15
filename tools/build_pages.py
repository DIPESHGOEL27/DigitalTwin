"""Build a standalone static GitHub Pages bundle under `_site/`.

Exports real pre-recorded snapshots, RunMeta, Model B metrics, degradation curve,
SPC charts, sensor placement rankings, and defect genealogy traces from all three
LineTwin backends (`simpy_line30`, `simpy_biw_dag`, `mes_historian_replay`), copies
`web/*` + `docs/assets/*.png`, and wires `web/pages_shim.js` into `_site/index.html`
so the full 4-persona dashboard works interactively on GitHub Pages with zero
Python server.
"""

from __future__ import annotations

import asyncio
import csv
import json
import re
import shutil
from pathlib import Path

from twin.contracts import SIM_DT, BottleneckVerdict, ControlCommand
from twin.diagnostic.bottleneck import StationView, diagnose
from twin.diagnostic.genealogy import list_defect_candidates, trace_genealogy
from twin.diagnostic.rolling_horizon import fork_and_predict
from twin.economics import QC_LAG_UNITS, REWORK_COST_DELTA_USD
from twin.replay.mes_adapter import MESEventLogSource
from twin.risk.scorer import MODELS_DIR
from twin.runtime import TwinRuntimeManager
from twin.sim.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = ROOT / "web"
DOCS_ASSETS = ROOT / "docs" / "assets"
SITE_DIR = ROOT / "_site"

WARMUP_TICKS = 340
KEEP_FRAMES = 48


async def _record_simpy_source(
    source_id: str,
    scenario_path: Path,
    *,
    seed: int = 1,
    perturb_station: str | None = None,
) -> dict:
    eng = Engine(scenario_path, seed=seed)
    assert eng.run_meta is not None
    # Override source_info to match TwinRuntimeManager registry metadata
    rt_sources = TwinRuntimeManager(ROOT / "scenarios" / "line30.yaml").list_sources()
    runtime_sources = {s.source_id: s for s in rt_sources}
    meta = eng.run_meta.model_copy(update={"source_info": runtime_sources[source_id]})

    snapshots: list[dict] = []
    start_keep = WARMUP_TICKS - KEEP_FRAMES + 1
    predicted_bv: BottleneckVerdict | None = None

    for tk in range(1, WARMUP_TICKS + 1):
        if perturb_station and tk == start_keep + 12:
            await eng.control_queue.put(
                ControlCommand(station_id=perturb_station, cycle_time_multiplier=2.1)
            )
            eng._drain_control_queue()
        if perturb_station and tk == start_keep + 32:
            await eng.control_queue.put(
                ControlCommand(station_id=perturb_station, cycle_time_multiplier=1.0)
            )
            eng._drain_control_queue()

        eng.tick = tk
        eng.seq = tk
        eng.env.run(until=tk * SIM_DT)
        eng._compute_inference()
        inferred_ct = {sid: res.value for sid, res in eng._last_inference.items()}
        eng._feature_extractor.sample_tick(eng.line.stations, inferred_cycle_times=inferred_ct)
        eng._record_spc_samples()
        if tk % eng._ticks_per_risk_score == 0:
            eng._update_spc()
            if eng._risk_scorer is not None:
                eng._update_risk_scores()
        if tk >= start_keep and (tk == start_keep or tk % 8 == 0):
            predicted_bv = fork_and_predict(eng.line, horizon_s=1800.0)
        eng._predicted_bottleneck = predicted_bv

        if tk >= start_keep:
            stations = [eng._station_snapshot(sid) for sid in eng.config.station_ids]
            views = [
                StationView.from_station(eng.line.stations[sid]) for sid in eng.config.station_ids
            ]
            verdict = diagnose(views)
            sink = eng.line.stations[(eng.config.topo_order or eng.config.station_ids)[-1]]
            sim_t = eng.env.now
            throughput_uph = (sink.units_completed * 3600.0 / sim_t) if sim_t > 0 else 0.0
            wip = sum(len(s.in_buf.items) for s in eng.line.stations.values())

            snap_dict = {
                "schema_version": meta.schema_version,
                "run_id": eng.run_id,
                "tick": tk,
                "seq": tk,
                "sim_time_s": sim_t,
                "status": "running",
                "fault_detail": None,
                "stations": [s.model_dump(mode="json") for s in stations],
                "bottleneck": verdict.model_dump(mode="json"),
                "predicted_bottleneck": (
                    predicted_bv.model_dump(mode="json") if predicted_bv else None
                ),
                "line_throughput_uph": throughput_uph,
                "wip": wip,
                "real_time_factor": 1.0,
                "lag_s": 0.0,
                "tick_compute_ms": 1.2,
            }
            snapshots.append(snap_dict)

    dark_sorted = sorted(eng.config.dark_stations)
    placements = {
        str(b): eng.sensor_placement_ranking(b) for b in range(1, max(1, len(dark_sorted)) + 1)
    }
    candidates = list_defect_candidates(eng.line.events, limit=10)
    traces = {}
    for c in candidates:
        res = trace_genealogy(eng.line.events, c.unit_id)
        traces[str(c.unit_id)] = {
            "defect_unit_id": res.defect_unit_id,
            "origin_station_id": res.origin_station_id,
            "origin_z_score": round(res.origin_z_score, 3),
            "confidence": round(res.confidence, 3),
            "path": res.path,
            "affected_unit_ids": res.affected_unit_ids,
            "origin_realigned_time_s": round(res.origin_realigned_time_s, 2),
        }

    return {
        "run_meta": meta.model_dump(mode="json"),
        "snapshots": snapshots,
        "dark_stations": dark_sorted,
        "sensor_placement_by_budget": placements,
        "genealogy_candidates": [
            {
                "unit_id": c.unit_id,
                "peak_z_score": round(c.peak_z_score, 3),
                "peak_station_id": c.peak_station_id,
            }
            for c in candidates
        ],
        "genealogy_traces": traces,
        "spc_summaries": eng.all_spc_summaries(),
        "spc_details": {sid: eng.spc_detail(sid) for sid in eng.config.station_ids},
    }


async def _record_mes_source() -> dict:
    mes = MESEventLogSource(
        ROOT / "fixtures" / "mes_shift_log.csv",
        ROOT / "scenarios" / "line30.yaml",
        loop=False,
        real_dt=0.0,
    )
    rt_sources = TwinRuntimeManager(ROOT / "scenarios" / "line30.yaml").list_sources()
    runtime_sources = {s.source_id: s for s in rt_sources}
    assert mes.run_meta is not None
    meta = mes.run_meta.model_copy(update={"source_info": runtime_sources["mes_historian_replay"]})

    all_snaps = []
    async for snap in mes.frames():
        all_snaps.append(snap.model_dump(mode="json"))
        if mes.tick >= WARMUP_TICKS:
            break
    await mes.close()

    kept = all_snaps[-KEEP_FRAMES:] if len(all_snaps) > KEEP_FRAMES else all_snaps
    dark_sorted = sorted(mes.config.dark_stations)
    placements = {
        str(b): mes.sensor_placement_ranking(b) for b in range(1, max(1, len(dark_sorted)) + 1)
    }
    candidates = list_defect_candidates(mes.events, limit=10)
    traces = {}
    for c in candidates:
        res = trace_genealogy(mes.events, c.unit_id)
        traces[str(c.unit_id)] = {
            "defect_unit_id": res.defect_unit_id,
            "origin_station_id": res.origin_station_id,
            "origin_z_score": round(res.origin_z_score, 3),
            "confidence": round(res.confidence, 3),
            "path": res.path,
            "affected_unit_ids": res.affected_unit_ids,
            "origin_realigned_time_s": round(res.origin_realigned_time_s, 2),
        }

    return {
        "run_meta": meta.model_dump(mode="json"),
        "snapshots": kept,
        "dark_stations": dark_sorted,
        "sensor_placement_by_budget": placements,
        "genealogy_candidates": [
            {
                "unit_id": c.unit_id,
                "peak_z_score": round(c.peak_z_score, 3),
                "peak_station_id": c.peak_station_id,
            }
            for c in candidates
        ],
        "genealogy_traces": traces,
        "spc_summaries": mes.all_spc_summaries(),
        "spc_details": {sid: mes.spc_detail(sid) for sid in mes.config.station_ids},
    }


def _build_static_config_json(api_dir: Path) -> None:
    (api_dir / "economics_config.json").write_text(
        json.dumps(
            {
                "qc_lag_units": QC_LAG_UNITS,
                "rework_cost_delta_usd": REWORK_COST_DELTA_USD,
            }
        ),
        encoding="utf-8",
    )

    thresh_file = MODELS_DIR / "station_risk_threshold.txt"
    thresh = (
        float(thresh_file.read_text(encoding="utf-8").strip()) if thresh_file.exists() else None
    )
    (api_dir / "risk_threshold.json").write_text(
        json.dumps({"threshold": thresh}), encoding="utf-8"
    )

    metrics_file = MODELS_DIR / "station_risk_metrics.json"
    if metrics_file.exists():
        raw_m = json.loads(metrics_file.read_text(encoding="utf-8"))
        metrics_payload = {
            "metrics": raw_m.get("model"),
            "lift_over_baseline_pct": raw_m.get("lift_over_baseline_pct"),
            "single_feature_baseline_cycle_time_z": raw_m.get(
                "single_feature_baseline_cycle_time_z"
            ),
            "partial_observability_eval": raw_m.get("partial_observability_eval"),
        }
    else:
        metrics_payload = {"metrics": None}
    (api_dir / "model_metrics.json").write_text(json.dumps(metrics_payload), encoding="utf-8")

    curve_path = ROOT / "docs" / "phases" / "degradation_curve.csv"
    if curve_path.exists():
        with curve_path.open(encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        curve_payload = {
            "points": [
                {
                    "coverage_pct": int(r["coverage_pct"]),
                    "n_dark": int(r["n_dark"]),
                    "graph_error": float(r["mean_relative_error"]),
                    "prior_only_error": float(r["prior_only_mean_relative_error"]),
                    "improvement_pct": float(r["improvement_over_prior_pct"]),
                }
                for r in rows
            ]
        }
    else:
        curve_payload = {"points": None}
    (api_dir / "degradation_curve.json").write_text(json.dumps(curve_payload), encoding="utf-8")

    rt = TwinRuntimeManager(ROOT / "scenarios" / "line30.yaml")
    (api_dir / "sources.json").write_text(
        json.dumps(
            {
                "active_source_id": "simpy_line30",
                "sources": [s.model_dump(mode="json") for s in rt.list_sources()],
            }
        ),
        encoding="utf-8",
    )


def _patch_index_html(site_index: Path) -> None:
    html = site_index.read_text(encoding="utf-8")
    banner = (
        '<div style="background:var(--purple-tint);border-bottom:1px solid var(--purple-line);'
        'padding:6px 18px;font-size:11.5px;color:var(--ink);display:flex;flex-wrap:wrap;'
        'gap:8px;justify-content:space-between;align-items:center;">'
        '<span><b>GitHub Pages Static Demo</b> &mdash; streaming pre-recorded SimPy &amp; MES '
        'frames (Apply triggers a client-side preview; run locally via <code>uv</code> or Docker '
        'for the full SimPy engine).</span>'
        '<a href="https://github.com/DIPESHGOEL27/DigitalTwin" target="_blank" '
        'rel="noopener noreferrer" style="color:var(--purple);font-weight:600;'
        'text-decoration:none;">View GitHub Repo &rarr;</a></div>'
    )
    marker = '<div class="proof" id="proof-strip">'
    html = html.replace(marker, f"{banner}\n  {marker}")
    html = re.sub(
        r'(<script\s+src="app\.js[^"]*"></script>)',
        r'<script src="pages_shim.js?v=1"></script>\n\1',
        html,
    )
    site_index.write_text(html, encoding="utf-8")


async def _build_async() -> None:
    if SITE_DIR.exists():
        shutil.rmtree(SITE_DIR)
    shutil.copytree(WEB_DIR, SITE_DIR)
    if DOCS_ASSETS.is_dir():
        shutil.copytree(DOCS_ASSETS, SITE_DIR / "assets", dirs_exist_ok=True)
    (SITE_DIR / ".nojekyll").write_text("", encoding="utf-8")

    api_dir = SITE_DIR / "static_api"
    api_dir.mkdir(parents=True, exist_ok=True)
    _build_static_config_json(api_dir)

    serial_bundle = await _record_simpy_source(
        "simpy_line30", ROOT / "scenarios" / "line30.yaml", seed=1, perturb_station="S20"
    )
    dag_bundle = await _record_simpy_source(
        "simpy_biw_dag", ROOT / "scenarios" / "line_dag_biw.yaml", seed=1, perturb_station="T09"
    )
    mes_bundle = await _record_mes_source()

    (api_dir / "source_simpy_line30.json").write_text(
        json.dumps(serial_bundle), encoding="utf-8"
    )
    (api_dir / "source_simpy_biw_dag.json").write_text(json.dumps(dag_bundle), encoding="utf-8")
    (api_dir / "source_mes_historian_replay.json").write_text(
        json.dumps(mes_bundle), encoding="utf-8"
    )

    _patch_index_html(SITE_DIR / "index.html")
    print(f"Built static GitHub Pages bundle cleanly in {SITE_DIR}")


def main() -> None:
    asyncio.run(_build_async())


if __name__ == "__main__":
    main()
