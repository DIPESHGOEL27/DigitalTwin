# LineTwin V2 — Full Platform Extension & Portfolio Flagship Design Spec

**Date:** 2026-12-14  
**Repository:** `c:\Users\Dipesh_Goel\Digital_Twin`  
**Status:** Prepared for review (follows `brainstorming` → `writing-plans` workflow; no production source modified yet)

---

## 1. Purpose & Portfolio Positioning

Transform **LineTwin** from an Accenture Innovation Challenge Round 2 prototype into an industry-grade, portfolio-flagship **Digital Shadow & Predictive Assembly Twin** with:

1. **Zero internal contradictions:** Closes the #1 architectural gap named in `docs/LIMITATIONS.md` where Model B reads simulator ground truth on dark stations while the UI labels them `INFERRED`.
2. **Real-world industrial layout realism:** Generalizes the hardcoded 30-station serial chain into an arbitrary directed assembly graph (**parallel stations, feeder merges, and bounded rework loops**) across SimPy, graph inference, risk scoring, genealogy, and the live UI.
3. **Real shop-floor data ingestion:** Implements an authentic, **zero-SimPy** Tier-0 PLC/MES timestamp-log `TelemetrySource` adapter (`MESEventLogSource`) alongside live **X-mR Statistical Process Control**, unified behind a runtime **Multi-Source & Topology Switcher UI**.
4. **Portfolio & executive readiness:** Repairs broken verification checks (`smoke_frontend.js`, `demo.py --check`, stale `172` HTML text), packages a one-command Docker runtime, generates reproducible benchmark plots directly matching the candidate's verified resume metrics, and delivers an industry case study + 3-minute pitch package.

---

## 2. Hard Invariants & Honesty Constraints (Non-Negotiable)

Every implementation phase must preserve all existing repository rules:

- **Runtime Import Boundary (`tests/test_server_import_hygiene.py`):** `src/twin/` must never import `pandas`, `ucimlrepo`, `matplotlib`, `imblearn`, or `ml` at top level. Offline charting and training stay in `tools/` and `ml/`.
- **Source-Agnostic & Read-Only Boundary (`tests/test_source_agnostic.py`, `src/twin/sources.py`):** `TelemetrySource` remains strictly read-only (`frames()`, `close()` — zero `write` methods). Every diagnostic, graph, SPC, genealogy, and risk module executes in an isolated process with `"simpy" not in sys.modules`.
- **Backward Compatibility of `scenarios/line30.yaml`:** When a YAML scenario omits `topology:` / `edges:`, `LineConfig`, `Line`, and `harmonic_extension()` construct the identical serial chain `S01 -> ... -> S30` with identical PCG64 RNG stream offsets, leaving all 184 existing tests bit-for-bit reproducible.
- **Resume Metric Preservation (`docs/CITATIONS.md`, `docs/DATA.md`, `ml/models/station_risk_metrics.json`):**
  - Keep existing full-observability `config E (UNSEEN)` evaluation (`PR-AUC = 0.0799` vs. Bayes-optimal ceiling `0.0819` = `97.5%`, `0.58%`-calibrated target prevalence, `+77.7%` lift over `cycle_time_z`, `39.1%` precision at threshold `0.17`, `ROC-AUC 0.837`) and the `18%` isotonic calibration collapse benchmark (`2,942` scores -> `79` buckets on `143` positives).
  - Keep the 7-detector CRN benchmark over 30 trials (`Busy Ratio 90.0%`, deployed `Active Period 86.7%`).
  - Add dark-station partial-observability evaluation and DAG/SPC results **alongside** these baselines rather than overwriting or conflating them.
- **Honesty Ledger (`docs/CITATIONS.md`, `docs/LIMITATIONS.md`):** Never restore retracted claims (no quantitative Future Factories V2 / PyScrew calibration, no forbidden Mendi `87.56%`/`6.01%` numbers, no "production deployed" or ungrounded savings claims). Economic exposure remains explicitly labeled `synthetic — uncalibrated`.

---

## 3. Architecture Overview (4 Subsystems)

### 3.1 Subsystem A — Inference-Wired Defect Risk & Partial-Observability Evaluation
- **Inference-first tick order (`src/twin/sim/engine.py`):** Execute `_compute_inference()` *before* updating Model B's cycle-time statistics and features.
- **Dark-station masking (`src/twin/risk/features.py`):** `FeatureExtractor.sample_tick(stations, effective_cycle_times=...)` and `features_for(..., effective_cycle_time_s=...)` accept inferred cycle times for stations in `dark_stations` and observed `last_cycle_time_s` for instrumented stations — never reading `Station.last_cycle_time_s` for dark stations.
- **Honest risk provenance (`src/twin/risk/scorer.py`):** `StationRiskScorer.score(..., source=..., confidence=..., sensor_share=...)` emits `ValueSource.OBSERVED` (`confidence=1.0`, `sensor_share=None`) on instrumented stations and `ValueSource.INFERRED` (`confidence=sensor_share`, `sensor_share=inference.sensor_share`) on dark stations.
- **Partial-observability benchmark (`tools/train_station_risk.py`):** Evaluate the trained logistic model on `config E` under **both** arms:
  1. `model` (full 30/30 observability — preserves `97.5%` ceiling comparison);
  2. `partial_observability_eval` (masking the 8 dark stations in `scenarios/line30.yaml` and supplying `harmonic_extension` cycle-time features vs. zone-prior fallback).

### 3.2 Subsystem B — Arbitrary DAG Assembly Topology (Parallel Lanes, Merges, Bounded Rework)
- **Contract (`src/twin/contracts.py`, `SCHEMA_VERSION = "0.3.0"`):**
  - `EdgeSpec(src, dst, kind: Literal["serial", "parallel", "merge", "rework"], rework_prob=0.0, max_visits=2)`
  - `RunMeta.edges: list[EdgeSpec] = Field(default_factory=list)`
  - `UnitEvent.visit_number: int = Field(default=1, ge=1)`, `UnitEvent.reworked_from: str | None = None`
- **Scenario Parsing & Topological Validation (`src/twin/sim/line.py`):**
  - `LineConfig` supports optional `stations:` + `edges:` blocks alongside legacy `zones:` ranges.
  - Validates that `kind != "rework"` edges form a **DAG** (raises `ValueError` on unintended cycles); computes deterministic topological ordering `topo_order` for condition-field propagation and ordered risk scoring (`upstream_risk_ewma` aggregates predecessor stations via `max` across incoming forward edges).
- **Deadlock-Free SimPy Routing (`src/twin/sim/station.py`, `src/twin/sim/line.py`):**
  - Keep `Station(..., out_buf=...)` backward-compatible for single-edge callers and unit tests.
  - Add multi-lane output routing (`out_bufs: list[simpy.Store]`) picking the least-loaded non-full downstream buffer (`min(available, key=lambda b: len(b.items))`). When all parallel lanes are full, enter `StationState.BLOCKED` and wait on shared `slot_freed` events triggered whenever any downstream station consumes an item via `in_buf.get()`, preventing both duplicate-part `AnyOf` bugs and busy-waiting.
  - **Bounded Rework Loop & Cyclic-Deadlock Guard:** A QC/inspection station with a `rework` edge rolls an isolated `rework_rng` stream. When triggered and `part.visits[target] < max_visits`, it attempts non-blocking delivery into the rework bay/target station's bounded `rework_spur` (or increments `rework_overflow_scrap` if saturated) so rework feedback loops can never cyclically deadlock the assembly line.
- **Generalized Graph Inference (`src/twin/graph/inference.py`, `placement.py`):**
  - `harmonic_extension(..., edges: list[tuple[str, str]] | None = None)`: builds asymmetric adjacency weights `W[dst, src] += w_down`, `W[src, dst] += w_up` across arbitrary DAG forward edges, maintaining strict diagonal dominance for `lam > 0`, exact mean recovery at `lam = 0`, and exact partition-of-unity `sensor_share`.
- **Industry Scenario (`scenarios/line_dag_biw.yaml`):**
  - 16-station automotive **Body-in-White & Final Trim** topology featuring dual parallel robotic weld cells (`S03A` / `S03B`), a sub-assembly feeder merge (`S04F -> S05M`), paint curing (`S06P-S08P`), final fastening (`S09T-S11T`), QC inspection (`S12Q`), and a bounded rework spur (`S12Q -> S13R -> S10T`), with 4 dark stations (`25%`).

### 3.3 Subsystem C — Live X-mR SPC, Tier-0 MES Historian Adapter & Source Switcher UI
- **Live Statistical Process Control (`src/twin/diagnostic/spc.py`, `sim/engine.py`, `api/routes.py`):**
  - Maintain a sliding cycle-time buffer per station (`60` points) and compute `SpcSummary` at `1 Hz` on instrumented stations (`established=False` / omitted violations on dark stations so SPC never claims statistical control limits over smoothed inferred values).
  - Expose `GET /api/twin/spc` and `GET /api/twin/spc/{station_id}` returning full chart points + `UCL / CL / LCL / mR_bar / mR_UCL / violations`.
  - Render SPC status + limits in the Floor Supervisor Station Detail bar and emit rate-limited rising-edge SPC rule alerts in the Alerts drawer.
- **Tier-0 MES Historian Log Source (`src/twin/replay/mes_adapter.py`, `src/twin/sources.py`):**
  - Pure-Python, **zero-SimPy** `MESEventLogSource(TelemetrySource)`: ingests standard shop-floor CSV/JSONL completion logs (`unit_id, variant, station_id, zone, entered_at_s, exited_at_s, defect_flag`) alongside a scenario topology YAML.
  - Reconstructs per-tick (`SIM_DT = 7.5s`) station occupancy (`WORKING` vs. `IDLE/STARVED/BLOCKED` from inter-station transfer gaps & WIP counts), Active Period histories, X-mR SPC series, harmonic-extension inferred cycle times on uninstrumented stations, Model B defect risk + exact logit drivers, and `UnitEvent` genealogy logs.
  - Shipped with `fixtures/mes_shift_log.csv` (generated offline via `tools/gen_mes_fixture.py` representing a realistic recorded shift with progressive wear drift + brief fault + escaped defects).
- **Unified Runtime & Switcher UI (`src/twin/runtime.py`, `api/routes.py`, `web/`):**
  - `TwinRuntimeManager` decouples FastAPI/SSE from direct `Engine` ownership, managing `SimPyRunner` (serial or DAG scenario) and `TelemetryStreamRunner` (`MESEventLogSource`, `ReplaySource`) cleanly behind one `ConflationBus`.
  - Endpoints: `GET /api/twin/sources`, `POST /api/twin/source` (`{"source_id": ...}` bumps `bus.generation` and re-announces `run_meta` + `edges` + `source_info` over open SSE connections).
  - Masthead `<select id="mh-source">` selector + provenance pill (`SIMPY LIVE` vs. `MES HISTORIAN · ZERO-SIMPY`), disabling perturbation controls cleanly when a read-only historian source is active.
  - Dual-mode Floor Map in `web/app.js`: renders crisp 3-zone grid for serial topologies and an **auto-laid-out SVG DAG node-edge canvas** (parallel branches, merges, dashed purple/amber rework arcs) whenever `run_meta.edges` is non-serial.

### 3.4 Subsystem D — Tooling Repair, Packaging, Visual Benchmarks & Portfolio Storytelling
- **Broken Check Fixes:**
  - `tools/gen_fixture.py` populates `active_period_elapsed_s` & `spc` summaries so `node tools/smoke_frontend.js --fixture` passes 100%.
  - `tools/demo.py --check` distinguishes identical-commit git checkout jitter from real source edits and verifies all regenerated artifacts cleanly.
  - `web/index.html` replaces stale `172` text with live/accurate metrics.
- **Containerization:** Multi-stage `Dockerfile` (Python 3.12 + `uv`, builds trained Model B artifacts, exposes port `8000`, `/healthz` check), `.dockerignore`, and `docker-compose.yml`.
- **Reproducible Visual Charts (`tools/generate_portfolio_charts.py` -> `docs/assets/`):**
  1. `model_b_bayes_audit.png` (Bayes ceiling vs. Monotone Logistic vs. XGBoost vs. Isotonic Collapse vs. Dark-Masked Eval)
  2. `detector_crn_benchmark.png` (7 bottleneck detectors across 3 scenarios showing S25 point-statistic collapse)
  3. `sensor_gap_degradation.png` (Harmonic inference vs. zone-prior baseline across 90%->40% coverage)
- **Portfolio Docs & Pitch:** Overhauled flagship `README.md`, `docs/CASE_STUDY.md`, `docs/PORTFOLIO_PITCH.md`, plus synced `docs/REQUIREMENTS.md` and `docs/LIMITATIONS.md`.
