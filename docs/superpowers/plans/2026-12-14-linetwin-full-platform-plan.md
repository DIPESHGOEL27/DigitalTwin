# LineTwin V2 — Full Platform Extension & Portfolio Flagship Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Upgrade LineTwin from a Round 2 competition prototype into an end-to-end, industry-grade vehicle assembly digital shadow supporting inference-wired defect risk scoring, arbitrary DAG topology (parallel lanes, merges, bounded rework loops), live X-mR Statistical Process Control, a zero-SimPy MES historian replay adapter with live multi-source switching, containerized launch, reproducible benchmark visualizations, and a portfolio case study + pitch.

**Architecture:** Additive evolution preserving `scenarios/line30.yaml` serial-chain determinism and all 184 baseline tests. Contracts bump cleanly to `SCHEMA_VERSION = "0.3.0"` with optional fields; `Engine` is wrapped inside a unified `TwinRuntimeManager` sharing one `ConflationBus` across `SimPyRunner` (serial or DAG) and `TelemetryStreamRunner` (`MESEventLogSource` or `ReplaySource`); `src/twin/` remains strictly free of offline `ml` extras and `diagnostic/graph/risk/replay` stay strictly free of `simpy`.

**Tech Stack:** Python 3.12, `uv`, SimPy 4.1.2, FastAPI 0.141.1 + SSE, Pydantic 2.13.4, NumPy 2.5.2, SciPy, scikit-learn, statsmodels, PyYAML, Vanilla ES2022 JS/CSS + uPlot + inline SVG, Docker, GitHub Actions, pytest, ruff, Node.js headless smoke harness.

**Spec:** `docs/superpowers/specs/2026-12-14-linetwin-full-platform-design.md`

---

## Global Constraints

1. **Runtime Import Hygiene (`tests/test_server_import_hygiene.py`):** Nothing under `src/twin/` may import `pandas`, `ucimlrepo`, `matplotlib`, `imblearn`, or `ml`. Offline scripts live under `tools/` and `ml/`.
2. **Source-Agnosticism (`tests/test_source_agnostic.py`):** `src/twin/sources.py`, `src/twin/replay/`, `src/twin/diagnostic/`, `src/twin/graph/`, and `src/twin/risk/` must execute cleanly in a fresh Python interpreter with `"simpy" not in sys.modules`. `TelemetrySource` must never expose a `write` method.
3. **Serial Determinism & Existing Benchmarks:** `scenarios/line30.yaml` must keep identical seed behavior when `topology` / `edges` are absent. Existing `ml/models/station_risk_metrics.json` headline metrics (`PR-AUC 0.0799`, `97.5%` ceiling, `0.58%` target prevalence, `+77.7%` lift, `18%` isotonic calibration collapse finding) and `detector_comparison_multiscenario.csv` (`Busy Ratio 90.0%`, `Active Period 86.7%`) stay preserved and reproducible; partial-observability evaluation and DAG/MES arms are added **alongside** them.
4. **Honesty & Citation Ledger (`docs/CITATIONS.md`):** Never restore retracted claims (no Future Factories V2 / PyScrew parameter calibration, no Mendi `87.56%` / `6.01%`, no `136,000` AI4I rows). Stamp synthetic timing and economic constants `synthetic — uncalibrated`.
5. **Ruff & Deprecation Discipline:** `uv run ruff check .` must pass (`line-length = 100`, `target-version = "py312"`). No `DeprecationWarning` from `twin.*`.

---

## File Map (Start to Finish)

| Phase | Files Created / Modified | Responsibility |
|---|---|---|
| **Phase 1 (P12)** | `src/twin/contracts.py`, `tools/gen_fixture.py`, `fixtures/replay_30x60.json`, `tools/demo.py`, `web/index.html`, `tests/test_fixture_matches_contract.py` | Additive contract evolution (`0.3.0`), repair failing `smoke_frontend.js --fixture`, fix checkout-jitter `[STALE]` bug in `demo.py`, remove stale `172` HTML text, regenerate local `training_data.csv` |
| **Phase 2 (P13)** | `src/twin/risk/features.py`, `src/twin/risk/scorer.py`, `src/twin/sim/engine.py`, `tools/train_station_risk.py`, `tests/test_engine.py`, `tests/test_scorer.py`, `docs/LIMITATIONS.md`, `web/index.html`, `web/app.js`, `src/twin/api/routes.py` | Close dark-station ground-truth leak in Model B, tag dark-station `defect_risk` as `INFERRED` with `sensor_share`, add `partial_observability_eval` benchmark arm |
| **Phase 3 (P14)** | `src/twin/sim/line.py`, `src/twin/sim/station.py`, `src/twin/graph/inference.py`, `src/twin/graph/placement.py`, `src/twin/diagnostic/genealogy.py`, `scenarios/line_dag_biw.yaml`, `tests/test_topology.py`, `tests/test_inference.py`, `tests/test_genealogy.py` | Arbitrary DAG assembly schema, parallel load-balanced routing without `AnyOf` duplicate-put bugs, deadlock-free bounded rework spurs, graph-generalized harmonic extension, 16-station automotive BIW+Trim DAG scenario |
| **Phase 4 (P15)** | `src/twin/diagnostic/spc.py`, `src/twin/sim/engine.py`, `src/twin/replay/__init__.py`, `src/twin/replay/mes_adapter.py`, `src/twin/sources.py`, `tools/gen_mes_fixture.py`, `fixtures/mes_shift_log.csv`, `tests/test_spc.py`, `tests/test_mes_adapter.py`, `tests/test_source_agnostic.py` | Live X-mR SPC integration, Tier-0 zero-SimPy `MESEventLogSource` historian completion-log replay, recorded automotive shift trace fixture |
| **Phase 5 (P16)** | `src/twin/runtime.py`, `src/twin/api/routes.py`, `src/twin/api/sse.py`, `web/index.html`, `web/app.js`, `web/styles.css`, `tools/smoke_frontend.js`, `tests/test_api.py` | Unified `TwinRuntimeManager`, `/api/twin/sources`, `/api/twin/source`, `/api/twin/spc*`, `/api/twin/runtime_status`, Masthead Source Switcher, SVG DAG Flow Canvas, live SPC panel & rising-edge SPC alerts |
| **Phase 6 (P17)** | `tools/generate_portfolio_charts.py`, `docs/assets/*.png`, `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `.github/workflows/ci.yml` | Reproducible matplotlib portfolio figures, multi-stage Docker container + compose runtime, CI matrix parity |
| **Phase 7 (P18)** | `README.md`, `docs/CASE_STUDY.md`, `docs/PORTFOLIO_PITCH.md`, `docs/REQUIREMENTS.md`, `docs/LIMITATIONS.md`, `docs/INTERVIEW.md`, `.gitignore` | Industry portfolio flagship README, structured Case Study, 3-minute Executive/ML Pitch aligned 1:1 with Resume Bullets, full end-to-end verification |

---

# Phase 1 (P12): Hygiene, Contracts Evolution & Broken-Check Repairs

### Task 1.1: Evolve `contracts.py` (`0.3.0`) with Additive EdgeSpec, SpcSummary, SourceInfo & Rework Fields

**Files:**
- Modify: `src/twin/contracts.py:43,176-252,287-300,362-380`
- Test: `tests/test_fixture_matches_contract.py`

**Interfaces:**
- Consumes: `pydantic.BaseModel`, existing `StationState`, `TaggedValue`, `ValueSource`, `Missingness`, `Zone`
- Produces: `SCHEMA_VERSION = "0.3.0"`, `EdgeSpec`, `SpcSummary`, `SourceInfo`, updated `UnitEvent`, `StationSnapshot`, `RunMeta`

- [ ] **Step 1: Write failing contract tests in `tests/test_fixture_matches_contract.py`**

Append to `tests/test_fixture_matches_contract.py`:
```python
def test_schema_030_models_are_additive_and_backward_compatible() -> None:
    from twin.contracts import EdgeSpec, RunMeta, SourceInfo, SpcSummary, UnitEvent, Zone

    edge = EdgeSpec(src="S01", dst="S02", kind="rework", rework_prob=0.1, max_visits=2)
    assert edge.kind == "rework"

    spc = SpcSummary(
        established=True,
        in_control=False,
        center=50.0,
        sigma_hat=2.1,
        ucl=56.3,
        lcl=43.7,
        mr_bar=2.37,
        mr_ucl=7.74,
        recent_violations=["beyond_3_sigma"],
    )
    assert spc.recent_violations == ["beyond_3_sigma"]

    src_info = SourceInfo(
        source_id="simpy_line30",
        kind="simpy",
        label="SimPy · Line 30 Serial",
        description="30-station serial twin",
        supports_control=True,
        topology_type="serial",
    )
    meta = RunMeta(
        run_id="r1",
        seed=1,
        scenario="line30",
        station_count=30,
        instrumented_count=22,
        started_at_unix=0.0,
        edges=[edge],
        source_info=src_info,
    )
    assert meta.edges[0].dst == "S02"

    ev = UnitEvent(
        unit_id=1,
        variant="sedan",
        station_id="S01",
        zone=Zone.BODY,
        entered_at=0.0,
        exited_at=50.0,
        cycle_time_s=50.0,
        state_at_exit=StationState.WORKING,
    )
    assert ev.visit_number == 1
    assert ev.reworked_from is None
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_fixture_matches_contract.py::test_schema_030_models_are_additive_and_backward_compatible -v`  
Expected: FAIL with `ImportError: cannot import name 'EdgeSpec' from 'twin.contracts'`

- [ ] **Step 3: Implement additive models in `src/twin/contracts.py`**

Update `SCHEMA_VERSION = "0.3.0"` (`src/twin/contracts.py:43`). Add `EdgeSpec`, `SpcSummary`, and `SourceInfo`:
```python
class EdgeSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    src: str
    dst: str
    kind: Literal["serial", "parallel", "merge", "rework"] = "serial"
    rework_prob: float = Field(default=0.0, ge=0.0, le=1.0)
    max_visits: int = Field(default=2, ge=1)


class SpcSummary(BaseModel):
    model_config = ConfigDict(frozen=True)

    established: bool = False
    in_control: bool = True
    center: float = 0.0
    sigma_hat: float = 0.0
    ucl: float = 0.0
    lcl: float = 0.0
    mr_bar: float = 0.0
    mr_ucl: float = 0.0
    recent_violations: list[str] = Field(default_factory=list)


class SourceInfo(BaseModel):
    model_config = ConfigDict(frozen=True)

    source_id: str
    kind: Literal["simpy", "mes_historian", "replay"]
    label: str
    description: str
    supports_control: bool = False
    topology_type: Literal["serial", "dag"] = "serial"
```
Add `visit_number: int = Field(default=1, ge=1)` and `reworked_from: str | None = None` to `UnitEvent`; add `spc: SpcSummary | None = None` to `StationSnapshot`; add `edges: list[EdgeSpec] = Field(default_factory=list)` and `source_info: SourceInfo | None = None` to `RunMeta`. Export `EdgeSpec`, `SourceInfo`, and `SpcSummary` in `__all__`.

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_fixture_matches_contract.py::test_schema_030_models_are_additive_and_backward_compatible -v`  
Expected: PASS

---

### Task 1.2: Fix `tools/gen_fixture.py`, `fixtures/replay_30x60.json`, and `web/index.html` Stale Metadata

**Files:**
- Modify: `tools/gen_fixture.py:74-156`
- Regenerate: `fixtures/replay_30x60.json`
- Modify: `web/index.html:386-391`
- Test: `tests/test_fixture_matches_contract.py` + `node tools/smoke_frontend.js --fixture`

**Interfaces:**
- Consumes: `StationSnapshot.active_period_elapsed_s`, `SpcSummary`
- Produces: schema-0.3.0 compliant `fixtures/replay_30x60.json` that passes `smoke_frontend.js --fixture`

- [ ] **Step 1: Confirm `smoke_frontend.js --fixture` and `test_fixture_matches_contract.py` currently fail**

Run: `node tools/smoke_frontend.js --fixture`  
Expected: `FAIL: these elements were never populated by a tick: #ev-list`  
Run: `uv run pytest tests/test_fixture_matches_contract.py -v`  
Expected: `test_every_snapshot_validates_against_the_frozen_contract` fails because fixture `schema_version` is `"0.2.0"` vs `"0.3.0"`.

- [ ] **Step 2: Track `active_period_start` and build `SpcSummary` in `tools/gen_fixture.py`**

In `tools/gen_fixture.py:74-147`, maintain `active_start: dict[str, float | None] = dict.fromkeys((s for s, _ in stations), None)` and inside the station loop:
```python
            if state.is_active and active_start[sid] is None:
                active_start[sid] = sim_time_s - SIM_DT
            elif not state.is_active:
                active_start[sid] = None
            elapsed = (sim_time_s - active_start[sid]) if active_start[sid] is not None else None
```
Pass `active_period_elapsed_s=elapsed` into `StationSnapshot(...)` (with `spc=SpcSummary(established=False, in_control=True)` on dark or early ticks).

Also update `web/index.html:387`:
```html
<div class="proof-cell"><span class="proof-n" id="ld-proof-tests">184</span><span class="proof-t">automated unit &amp; integration tests across CI Ubuntu + Windows matrix</span></div>
```

- [ ] **Step 3: Regenerate fixture and verify both contract tests and Node smoke test pass**

Run:
```bash
uv run python tools/gen_fixture.py
uv run pytest tests/test_fixture_matches_contract.py tests/test_source_agnostic.py -v
node tools/smoke_frontend.js --fixture
```
Expected: All pytest tests PASS; `node tools/smoke_frontend.js --fixture` outputs `PASS: 3 ticks rendered, all 23 required elements populated`.

- [ ] **Step 4: Commit Phase 1 hygiene foundation**

```bash
git add src/twin/contracts.py tools/gen_fixture.py fixtures/replay_30x60.json web/index.html tests/test_fixture_matches_contract.py
git commit -m "chore(phase-12): evolve contracts to 0.3.0, fix fixture active_period & stale UI copy"
```

---

### Task 1.3: Fix `tools/demo.py --check` Checkout-Mtime Bug & Regenerate Clean Training Data

**Files:**
- Modify: `tools/demo.py:81-203`
- Generate locally: `ml/data/training_data.csv` (gitignored, needed so all 184+ tests run locally)
- Test: `tests/test_no_config_leak.py` + `uv run python tools/demo.py --check`

**Interfaces:**
- Consumes: `SIM_SOURCES`, `git` CLI fallback
- Produces: Accurate `check_readiness()` resilient to git clone/checkout sub-5s timestamp ordering

- [ ] **Step 1: Add git-aware mtime tolerance helper in `tools/demo.py`**

In `tools/demo.py`, add `_source_is_newer(artifact: Path, newest_src: Path | None, newest_src_mtime: float) -> bool`:
```python
def _git_clean_same_commit(paths: list[Path]) -> bool:
    """True when git reports no uncommitted changes on SIM_SOURCES or checked artifacts."""
    try:
        res = subprocess.run(
            ["git", "status", "--porcelain", "--", *[str(p) for p in paths]],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        return res.returncode == 0 and res.stdout.strip() == ""
    except OSError:
        return False
```
In `_source_is_newer(artifact, newest_src, newest_src_mtime)`:
- If `newest_src is None`: return `False`.
- Compute `delta = newest_src_mtime - artifact.stat().st_mtime`.
- If `delta <= 0`: return `False`.
- If `delta <= 5.0` and `_git_clean_same_commit([artifact, newest_src])`: return `False` (git checkout writes `docs/`, `ml/`, `src/` milliseconds apart on clean trees).
- Otherwise return `True`.

- [ ] **Step 2: Generate training data and verify `demo.py --check` + `test_no_config_leak.py`**

Run:
```bash
uv run python tools/generate_training_data.py
uv run pytest tests/test_no_config_leak.py tests/test_scorer.py -v
uv run python tools/demo.py --check
```
Expected: `test_no_config_leak.py` 5/5 PASS (0 skipped), `demo.py --check` exits `0` with `[  ok  ]` across Model B, degradation curve, ground truth, and detector benchmark.

- [ ] **Step 3: Commit**

```bash
git add tools/demo.py
git commit -m "fix(demo): guard readiness mtime check against same-commit git checkout jitter"
```

---

# Phase 2 (P13): Close the Dark-Station ML Ground-Truth Leak & Benchmark Partial Observability

### Task 2.1: Wire `FeatureExtractor` & `StationRiskScorer` to Harmonic-Extension Inferred Cycle Times on Dark Stations

**Files:**
- Modify: `src/twin/risk/features.py:88-133`
- Modify: `src/twin/risk/scorer.py:77-111`
- Modify: `src/twin/sim/engine.py:231-235,302-323`
- Test: `tests/test_features.py`, `tests/test_scorer.py`, `tests/test_engine.py`

**Interfaces:**
- Consumes: `self._last_inference[sid]` (`InferenceResult` with `.value` and `.sensor_share`)
- Produces:
  - `FeatureExtractor.sample_tick(stations, inferred_cycle_times: dict[str, float] | None = None)`
  - `FeatureExtractor.features_for(station_id, station, upstream_station_id, *, inferred_cycle_time_s: float | None = None)`
  - `StationRiskScorer.score(features, *, source=ValueSource.OBSERVED, confidence=1.0, sensor_share=None)`

- [ ] **Step 1: Write failing tests in `tests/test_engine.py` and `tests/test_scorer.py`**

Add to `tests/test_scorer.py`:
```python
def test_scorer_respects_inferred_provenance_for_dark_stations(scorer: StationRiskScorer) -> None:
    from twin.contracts import ValueSource

    tagged, _ = scorer.score(
        BASE_FEATURES, source=ValueSource.INFERRED, confidence=0.61, sensor_share=0.61
    )
    assert tagged.source == ValueSource.INFERRED
    assert tagged.confidence == pytest.approx(0.61)
    assert tagged.sensor_share == pytest.approx(0.61)
```

Add to `tests/test_engine.py`:
```python
@pytest.mark.asyncio
async def test_dark_station_risk_is_tagged_inferred_and_ignores_hidden_ground_truth() -> None:
    from twin.contracts import ValueSource
    from twin.risk.scorer import MODELS_DIR

    if not (MODELS_DIR / "station_risk_model.json").exists():
        pytest.skip("ml/models/ not populated")

    engine = Engine(SCENARIO, seed=1)
    task = asyncio.create_task(engine.run())
    await asyncio.sleep(1.3)  # pass tick 8 -> 1 Hz risk pass executed
    # Corrupt hidden internal ground-truth reading on dark station S07:
    engine.line.stations["S07"].last_cycle_time_s = 9999.0
    await asyncio.sleep(1.2)
    engine.stop()
    await task

    snap = engine.bus.latest
    assert snap is not None
    by_id = {s.station_id: s for s in snap.stations}
    s07 = by_id["S07"]
    s01 = by_id["S01"]

    assert s01.defect_risk is not None
    assert s01.defect_risk.source == ValueSource.OBSERVED
    assert s01.defect_risk.sensor_share is None

    assert s07.defect_risk is not None
    assert s07.defect_risk.source == ValueSource.INFERRED
    assert s07.defect_risk.sensor_share is not None
    assert s07.defect_risk.sensor_share == pytest.approx(s07.cycle_time_s.sensor_share)
    # Hidden 9999s cycle time must NOT spike S07 defect risk near 1.0:
    assert s07.defect_risk.value < 0.25
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_scorer.py::test_scorer_respects_inferred_provenance_for_dark_stations tests/test_engine.py::test_dark_station_risk_is_tagged_inferred_and_ignores_hidden_ground_truth -v`  
Expected: FAIL (`TypeError: score() got an unexpected keyword argument 'source'`, and `s07.defect_risk.source == OBSERVED` instead of `INFERRED`).

- [ ] **Step 3: Implement inference-wired features & provenance-tagged scoring**

1. Update `src/twin/risk/features.py`:
```python
    def sample_tick(
        self,
        stations: dict,
        inferred_cycle_times: dict[str, float] | None = None,
    ) -> None:
        """Call once per tick. When `inferred_cycle_times` provides a station_id,
        use that graph-inferred estimate rather than reading `station.last_cycle_time_s`
        directly so dark stations never consume hidden simulator ground truth.
        """
        inferred = inferred_cycle_times or {}
        for sid in self._station_ids:
            st = stations[sid]
            self._blocked_hist[sid].append(st.state == StationState.BLOCKED)
            self._starved_hist[sid].append(st.state == StationState.STARVED)

            ct = inferred[sid] if sid in inferred else st.last_cycle_time_s
            if ct is not None and (sid in inferred or ct != self._last_seen_cycle_time[sid]):
                self._cycle_stats[sid].update(ct)
                self._last_seen_cycle_time[sid] = ct
```
And in `features_for(self, station_id, station, upstream_station_id, *, inferred_cycle_time_s: float | None = None, upstream_station_ids: list[str] | None = None)`:
```python
        effective_ct = (
            inferred_cycle_time_s if inferred_cycle_time_s is not None else station.last_cycle_time_s
        )
        cycle_time_z = 0.0
        if effective_ct is not None and stats.n >= 2:
            cycle_time_z = (effective_ct - stats.mean) / stats.std

        if upstream_station_ids:
            upstream_risk_ewma = max(self.risk_ewma[p] for p in upstream_station_ids)
        elif upstream_station_id:
            upstream_risk_ewma = self.risk_ewma[upstream_station_id]
        else:
            upstream_risk_ewma = 0.0
```
2. Update `src/twin/risk/scorer.py`:
```python
    def score(
        self,
        features: dict[str, float],
        *,
        source: ValueSource = ValueSource.OBSERVED,
        confidence: float = 1.0,
        sensor_share: float | None = None,
    ) -> tuple[TaggedValue, list[RiskDriver]]:
        ...
        tagged = TaggedValue(
            value=calibrated,
            source=source,
            missingness=Missingness.PRESENT,
            confidence=confidence,
            sensor_share=sensor_share,
        )
        return tagged, drivers
```
3. Update `src/twin/sim/engine.py`:
- In `Engine.run()`, run `self._compute_inference()` BEFORE `self._feature_extractor.sample_tick(...)`:
```python
            self._compute_inference()
            inferred_ct = {sid: res.value for sid, res in self._last_inference.items()}
            self._feature_extractor.sample_tick(self.line.stations, inferred_cycle_times=inferred_ct)
            if self._risk_scorer is not None and self.tick % self._ticks_per_risk_score == 0:
                self._update_risk_scores()
```
- In `_update_risk_scores()`, pass `inferred_cycle_time_s`, `source=ValueSource.INFERRED`, `confidence=inf.sensor_share`, `sensor_share=inf.sensor_share` for dark stations, and `upstream_station_ids=self.config.predecessors_of.get(sid)` once Task 3.1 lands.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_features.py tests/test_scorer.py tests/test_engine.py -v`  
Expected: All PASS.

---

### Task 2.2: Quantify Partial-Observability Risk Scoring (`tools/train_station_risk.py`) & Clean Up Stale Limitation Copy

**Files:**
- Modify: `tools/train_station_risk.py:190-262`
- Modify: `src/twin/api/routes.py:141-149`
- Modify: `web/index.html:478-485`, `web/app.js:681-709`

**Interfaces:**
- Produces: `partial_observability_eval` key inside `ml/models/station_risk_metrics.json` comparing full-sensor vs. 8-dark-station harmonic inference vs. zone-prior cycle fallback on unseen `config E`.

- [ ] **Step 1: Add partial-observability evaluation arm in `tools/train_station_risk.py`**

At evaluation time on `test_df` (`config E`), after computing `calibrated_test_scores` on full features:
```python
    from twin.graph.inference import harmonic_extension
    from twin.sim.line import LineConfig

    scenario_cfg = LineConfig.from_yaml(
        Path(__file__).resolve().parents[1] / "scenarios" / "line30.yaml"
    )
    # Build per-tick harmonic extension for the 8 dark stations across config E rows:
    X_test_masked = X_test.copy()
    X_test_prior = X_test.copy()
    # Group config E rows by tick to infer dark stations' cycle_time_z from wired peers:
    for _tick, grp in test_df.groupby("tick"):
        by_sid = grp.set_index("station_id")
        observed_z = {
            sid: float(by_sid.loc[sid, "cycle_time_z"])
            for sid in scenario_cfg.station_ids
            if sid in by_sid.index and sid not in scenario_cfg.dark_stations
        }
        if len(observed_z) == len(scenario_cfg.instrumented_stations):
            prior_z = dict.fromkeys(scenario_cfg.dark_stations, 0.0)
            inferred = {
                r.station_id: r.value
                for r in harmonic_extension(
                    scenario_cfg.station_ids,
                    scenario_cfg.dark_stations,
                    observed_z,
                    prior_z,
                    **scenario_cfg.sensor_gap_weights,
                )
            }
            for sid, val in inferred.items():
                mask = (test_df["tick"] == _tick) & (test_df["station_id"] == sid)
                X_test_masked.loc[mask, "cycle_time_z"] = val
                X_test_prior.loc[mask, "cycle_time_z"] = 0.0

    masked_scores = calibrator.predict_proba(raw_logit(X_test_masked).reshape(-1, 1))[:, 1]
    prior_scores = calibrator.predict_proba(raw_logit(X_test_prior).reshape(-1, 1))[:, 1]
    metrics["partial_observability_eval"] = {
        "dark_station_count": len(scenario_cfg.dark_stations),
        "station_count": len(scenario_cfg.station_ids),
        "pr_auc_inferred": float(average_precision_score(y_test, masked_scores)),
        "roc_auc_inferred": float(roc_auc_score(y_test, masked_scores)),
        "pr_auc_zone_prior": float(average_precision_score(y_test, prior_scores)),
    }
```
Expose `"partial_observability_eval": raw.get("partial_observability_eval")` in `/api/twin/model_metrics` (`routes.py:143`), update `web/app.js:700` to render dark stations' `defect_risk` provenance pill as `inferred — N%`, and update `web/index.html:478-485` so `"Where it breaks"` accurately states *"Dark-station defect risk uses graph-inferred cycle-time trend (still cannot recover unit-specific physical sensor anomalies)."*

- [ ] **Step 2: Retrain Model B & run tests**

Run:
```bash
uv run python tools/train_station_risk.py
uv run pytest tests/test_scorer.py tests/test_api.py tests/test_engine.py -v
```
Expected: All PASS; `ml/models/station_risk_metrics.json` includes `partial_observability_eval` while preserving `model.pr_auc == 0.0799` and `97.5%` ceiling.

- [ ] **Step 3: Commit Phase 2**

```bash
git add src/twin/risk/features.py src/twin/risk/scorer.py src/twin/sim/engine.py tools/train_station_risk.py ml/models/station_risk_metrics.json src/twin/api/routes.py web/index.html web/app.js tests/test_scorer.py tests/test_engine.py
git commit -m "feat(phase-13): wire dark-station harmonic inference into Model B features & provenance"
```

---

# Phase 3 (P14): Arbitrary DAG Assembly Topology (Parallel Lanes, Merges & Bounded Rework Loops)

### Task 3.1: Extend `LineConfig` & `Line` with Backward-Compatible DAG Parsing & Deadlock-Free Parallel/Rework Execution

**Files:**
- Modify: `src/twin/sim/station.py:84-145,208-254`
- Modify: `src/twin/sim/line.py:132-362,423-447`
- Test: `tests/test_topology.py` (create)

**Interfaces:**
- Consumes: `EdgeSpec`, `StationState`, `Zone`
- Produces:
  - `LineConfig.edges: list[EdgeSpec]`, `LineConfig.topo_order: list[str]`, `LineConfig.predecessors_of: dict[str, list[str]]`, `LineConfig.topology_type: Literal["serial", "dag"]`, `LineConfig.entry_stations: list[str]`
  - `Station(..., out_routes: list[tuple[simpy.Store, Callable[[], None]]] | None = None, rework_routes: list[ReworkTarget] | None = None, on_slot_freed: Callable[[], None] | None = None)`
  - `Line.reworked_units: int`, `Line.rework_overflow_scrap: int`

- [ ] **Step 1: Write failing tests in `tests/test_topology.py`**

Create `tests/test_topology.py`:
```python
from __future__ import annotations

from pathlib import Path
import pytest
import simpy

from twin.sim.line import Line, LineConfig

DAG_YAML = Path(__file__).resolve().parents[1] / "scenarios" / "line_dag_biw.yaml"
SERIAL_YAML = Path(__file__).resolve().parents[1] / "scenarios" / "line30.yaml"


def test_serial_yaml_defaults_to_exact_29_serial_edges() -> None:
    cfg = LineConfig.from_yaml(SERIAL_YAML)
    assert cfg.topology_type == "serial"
    assert len(cfg.edges) == 29
    assert cfg.edges[0].src == "S01" and cfg.edges[0].dst == "S02"
    assert cfg.topo_order == cfg.station_ids


def test_parallel_lanes_prevent_anyof_double_dispatch_and_boost_throughput(tmp_path) -> None:
    cfg_path = tmp_path / "parallel.yaml"
    cfg_path.write_text(
        """
name: parallel_test
seed: 42
stations:
  - { id: A1, zone: body, base_cycle_time_s: 40.0, cv: 0.05, buffer_capacity: 4, instrumented: true }
  - { id: B1, zone: paint, base_cycle_time_s: 80.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
  - { id: B2, zone: paint, base_cycle_time_s: 80.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
  - { id: C1, zone: final, base_cycle_time_s: 40.0, cv: 0.05, buffer_capacity: 4, instrumented: true }
edges:
  - { src: A1, dst: B1, kind: parallel }
  - { src: A1, dst: B2, kind: parallel }
  - { src: B1, dst: C1, kind: merge }
  - { src: B2, dst: C1, kind: merge }
variants:
  - { id: sedan, weight: 1.0, zone_multipliers: { body: 1.0, paint: 1.0, final: 1.0 } }
bottleneck: { station_id: A1, cycle_time_multiplier: 1.0 }
""",
        encoding="utf-8",
    )
    cfg = LineConfig.from_yaml(cfg_path)
    assert cfg.topology_type == "dag"
    env = simpy.Environment()
    line = Line(env, cfg)
    env.run(until=2000.0)

    # Units completed at B1 + B2 must approximately match C1 completions (no duplicate puts):
    b_total = line.stations["B1"].units_completed + line.stations["B2"].units_completed
    assert line.stations["B1"].units_completed > 5
    assert line.stations["B2"].units_completed > 5
    assert abs(b_total - line.stations["C1"].units_completed) <= 6


def test_bounded_rework_loop_never_deadlocks_even_at_high_rework_probability(tmp_path) -> None:
    cfg_path = tmp_path / "rework.yaml"
    cfg_path.write_text(
        """
name: rework_test
seed: 99
stations:
  - { id: S1, zone: body, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
  - { id: Q1, zone: final, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
  - { id: R1, zone: final, base_cycle_time_s: 25.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
edges:
  - { src: S1, dst: Q1, kind: serial }
  - { src: Q1, dst: R1, kind: rework, rework_prob: 0.5, max_visits: 2 }
  - { src: R1, dst: Q1, kind: merge }
variants:
  - { id: sedan, weight: 1.0, zone_multipliers: { body: 1.0, paint: 1.0, final: 1.0 } }
bottleneck: { station_id: Q1, cycle_time_multiplier: 1.0 }
""",
        encoding="utf-8",
    )
    cfg = LineConfig.from_yaml(cfg_path)
    env = simpy.Environment()
    line = Line(env, cfg)
    env.run(until=3000.0)
    assert line.stations["Q1"].units_completed > 30
    assert line.reworked_units > 0
    assert any(ev.visit_number >= 2 for ev in line.events)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_topology.py -v`  
Expected: FAIL (`KeyError: 'zones'` or `AttributeError: 'LineConfig' object has no attribute 'topology_type'`).

- [ ] **Step 3: Implement DAG parsing in `LineConfig`, deadlock-free split/rework in `Station` & `Line`**

1. In `src/twin/sim/station.py`:
   - Add `_Part` fields (`visits: dict[str, int]`, `last_reworked_from: str | None = None`) cleanly via generic attribute access in `Line.make_on_departure` so `Station` stays independent of `_Part`.
   - Add `out_bufs: list[simpy.Store] | None = None`, `rework_targets: list[tuple[simpy.Store, str, float, int]] | None = None` (`target_buf, target_sid, prob, max_visits`), and `rework_rng`, plus callback `on_rework_event(from_sid, target_sid, accepted: bool)`.
   - On departure from a station:
     - First check `rework_targets` (if present and unit's visit count at `target_sid < max_visits`): roll `rework_rng.random() < prob`. If triggered, check non-blocking `len(target_buf.items) < target_buf.capacity` — if free space exists, increment `part.visits[target_sid]`, set `part.last_reworked_from = self.station_id`, put synchronously into `target_buf`, invoke `on_rework_event(..., True)`, and `continue`. If rework buffer is saturated, invoke `on_rework_event(..., False)` (counted as `rework_overflow_scrap`) and drop rather than deadlocking the upstream loop.
     - Otherwise route along `out_bufs` (defaulting to `[out_buf]` when `out_buf` is passed):
       - Use a tiny `_SignalStore(simpy.Store)` subclass in `src/twin/sim/line.py` (adding `self._space_waiters: list[simpy.Event] = []` and `def wait_for_space(self) -> simpy.Event` triggered inside `on_get` when any downstream station consumes from `in_buf`):
       - When `len(dest_bufs) == 0` -> sink station (`continue`).
       - When `len(dest_bufs) == 1` -> preserve exact existing `put = dest_bufs[0].put(part)` + `if not put.triggered: _set_state(BLOCKED)` logic!
       - When `len(dest_bufs) > 1` -> loop until routed: inspect `[b for b in dest_bufs if len(b.items) < b.capacity]`; if non-empty, pick `min(avail, key=lambda b: len(b.items))` and yield `chosen.put(part)`; if all full, `_set_state(StationState.BLOCKED)` and yield `simpy.AnyOf(self.env, [b.wait_for_space() for b in dest_bufs])`, then loop cleanly and pick the freed lane (zero duplicate puts, zero busy-wait).
2. In `src/twin/sim/line.py`:
   - Support optional `stations:` + `edges:` YAML schema alongside legacy `zones:`.
   - When `edges:` is absent, generate `[EdgeSpec(src=s0, dst=s1, kind="serial") for s0, s1 in pairwise(station_ids)]`.
   - Build topological ordering (Kahn's algorithm over `kind != "rework"` edges; raise `ValueError("cycle detected in forward edges")` if non-DAG). Compute `predecessors_of: dict[str, list[str]]`, `entry_stations`, `topology_type = "serial" | "dag"`.
   - Wire `ConditionField(len(topo_order), ...)` along `topo_order` so adjacent DAG stages share correlated wear drift.
   - Update `on_departure` to record `visit_number` and `reworked_from` into `UnitEvent`.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_topology.py tests/test_line.py tests/test_cascade.py tests/test_active_period.py -v`  
Expected: All PASS.

---

### Task 3.2: Generalize `graph/inference.py` & `placement.py` to Arbitrary Directed Graphs + Add `scenarios/line_dag_biw.yaml`

**Files:**
- Modify: `src/twin/graph/inference.py:41-90`
- Modify: `src/twin/graph/placement.py:21-59`
- Modify: `src/twin/sim/engine.py:163-170,356-388`
- Create: `scenarios/line_dag_biw.yaml`
- Test: `tests/test_inference.py`, `tests/test_topology.py`, `tests/test_genealogy.py`

**Interfaces:**
- Consumes: `LineConfig.edges`, `LineConfig.predecessors_of`
- Produces:
  - `harmonic_extension(..., edges: list[tuple[str, str]] | None = None)`
  - `greedy_sensor_placement(..., edges: list[tuple[str, str]] | None = None)`
  - `RunMeta.edges` populated on every `Engine` run

- [ ] **Step 1: Write failing graph identity tests on parallel diamond DAGs in `tests/test_inference.py`**

```python
def test_harmonic_extension_on_parallel_diamond_graph_satisfies_both_identities() -> None:
    edges = [("A", "B1"), ("A", "B2"), ("B1", "C"), ("B2", "C")]
    station_ids = ["A", "B1", "B2", "C"]
    # Identity 1: lambda=0 symmetric weights recover exact neighbor mean on B1 and B2:
    res = harmonic_extension(
        station_ids,
        dark_stations={"B1", "B2"},
        observed_values={"A": 10.0, "C": 30.0},
        prior_values={"B1": 0.0, "B2": 0.0},
        w_down=1.0,
        w_up=1.0,
        lam=0.0,
        edges=edges,
    )
    by_id = {r.station_id: r for r in res}
    assert by_id["B1"].value == pytest.approx(20.0, abs=1e-9)
    assert by_id["B2"].value == pytest.approx(20.0, abs=1e-9)
    # Identity 2: partition of unity on asymmetric diamond graph with nonzero lambda:
    res2 = harmonic_extension(
        station_ids,
        dark_stations={"B1", "B2"},
        observed_values={"A": 42.0, "C": 42.0},
        prior_values={"B1": 42.0, "B2": 42.0},
        w_down=1.0,
        w_up=0.35,
        lam=0.15,
        edges=edges,
    )
    for r in res2:
        assert r.value == pytest.approx(42.0, abs=1e-9)
        assert 0.0 < r.sensor_share < 1.0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_inference.py::test_harmonic_extension_on_parallel_diamond_graph_satisfies_both_identities -v`  
Expected: FAIL (`TypeError: harmonic_extension() got an unexpected keyword argument 'edges'`)

- [ ] **Step 3: Generalize `_build_weights` in `inference.py`, thread `edges` through `placement.py` & `engine.py`, and author `scenarios/line_dag_biw.yaml`**

1. In `src/twin/graph/inference.py`:
```python
def _build_graph_weights(
    station_ids: list[str],
    w_down: float,
    w_up: float,
    edges: list[tuple[str, str]] | None = None,
) -> np.ndarray:
    if edges is None:
        return _build_path_weights(station_ids, w_down, w_up)
    idx = {sid: i for i, sid in enumerate(station_ids)}
    n = len(station_ids)
    W = np.zeros((n, n))
    for src, dst in edges:
        if src in idx and dst in idx and src != dst:
            W[idx[dst], idx[src]] += w_down
            W[idx[src], idx[dst]] += w_up
    return W
```
Accept `edges: list[tuple[str, str]] | None = None` in `harmonic_extension()` and `greedy_sensor_placement()`. In `Engine`, cache `self._structural_edges = [(e.src, e.dst) for e in config.edges if e.kind != "rework"]` and pass `edges=self._structural_edges` to both calls, plus set `edges=config.edges` and `source_info` in `RunMeta`.
2. Author `scenarios/line_dag_biw.yaml` with 16 realistic Body-in-White + Paint + Final Trim stations (`S01`–`S16` or semantic IDs `B01`, `B02`, `B03A`, `B03B`, `B04`, `F01`, `M05`, `P06`, `P07`, `T08`, `T09`, `T10`, `Q11`, `R12`, `T13`, `Q14`), 4 dark stations (`B03B`, `M05`, `P07`, `T09`), dual parallel weld lanes `B03A`/`B03B`, sub-assembly feeder merge `F01 -> M05`, and bounded rework loop `Q11 -> R12 -> T09`.
3. Add test in `tests/test_topology.py` running `Engine(DAG_YAML, seed=1)` for 2s to verify `bottleneck`, `defect_risk` (with `INFERRED` dark stations), `RunMeta.edges`, and `trace_genealogy` on reworked paths.

- [ ] **Step 4: Run tests**

Run: `uv run pytest tests/test_inference.py tests/test_placement.py tests/test_topology.py tests/test_genealogy.py -v`  
Expected: All PASS.

- [ ] **Step 5: Commit Phase 3**

```bash
git add src/twin/sim/station.py src/twin/sim/line.py src/twin/graph/inference.py src/twin/graph/placement.py src/twin/sim/engine.py scenarios/line_dag_biw.yaml tests/test_topology.py tests/test_inference.py
git commit -m "feat(phase-14): support arbitrary DAG assembly topology with parallel lanes and bounded rework"
```

---

# Phase 4 (P15): Live X-mR SPC Control Charts & Zero-SimPy MES Historian Telemetry Adapter

### Task 4.1: Wire Live X-mR Statistical Process Control into `Engine` & API

**Files:**
- Modify: `src/twin/sim/engine.py:130-150,231-236,389-462`
- Modify: `src/twin/api/routes.py` (add `GET /api/twin/spc` and `GET /api/twin/spc/{station_id}`)
- Test: `tests/test_spc.py`, `tests/test_api.py`

**Interfaces:**
- Consumes: `control_chart(station_id, values)` from `src/twin/diagnostic/spc.py`
- Produces: `StationSnapshot.spc: SpcSummary | None`, `GET /api/twin/spc`, `GET /api/twin/spc/{station_id}`

- [ ] **Step 1: Write failing tests in `tests/test_api.py` and `tests/test_spc.py`**

Add to `tests/test_api.py`:
```python
@pytest.mark.asyncio
async def test_spc_endpoints_return_control_limits_for_instrumented_stations(
    client: httpx.AsyncClient,
) -> None:
    r_all = await client.get("/api/twin/spc")
    assert r_all.status_code == 200
    body = r_all.json()
    assert "stations" in body
    assert len(body["stations"]) == 30

    r_one = await client.get("/api/twin/spc/S01")
    assert r_one.status_code == 200
    assert r_one.json()["station_id"] == "S01"

    r_missing = await client.get("/api/twin/spc/S99")
    assert r_missing.status_code == 404
```

- [ ] **Step 2: Run test to verify failure**

Run: `uv run pytest tests/test_api.py::test_spc_endpoints_return_control_limits_for_instrumented_stations -v`  
Expected: FAIL (`404 Not Found` on `/api/twin/spc`).

- [ ] **Step 3: Wire X-mR SPC history & endpoints**

In `src/twin/sim/engine.py`:
- Maintain `self._spc_history: dict[str, deque[float]]` (maxlen=60) recording completed `last_cycle_time_s` samples for **instrumented** stations only (dark stations stay `SpcSummary(established=False)` so SPC never claims statistical control bounds on smoothed inferred numbers).
- At `1 Hz` (`self.tick % self._ticks_per_risk_score == 0`), run `control_chart(sid, list(self._spc_history[sid]))` and cache `SpcSummary(...)` (`recent_violations = [v.rule for v in chart.violations[-4:]]`), attaching `spc=self._spc_cache.get(station_id)` inside `_station_snapshot()`.
- Expose `engine.spc_detail(station_id)` returning `{station_id, instrumented, values, chart: {...}}` for `GET /api/twin/spc/{station_id}` and `GET /api/twin/spc` in `routes.py`.

- [ ] **Step 4: Run tests to verify pass**

Run: `uv run pytest tests/test_spc.py tests/test_api.py -v`  
Expected: All PASS.

---

### Task 4.2: Build Tier-0 `MESEventLogSource` (`src/twin/replay/mes_adapter.py`) & `fixtures/mes_shift_log.csv`

**Files:**
- Create: `src/twin/replay/__init__.py`
- Create: `src/twin/replay/mes_adapter.py`
- Modify: `src/twin/sources.py` (export `MESEventLogSource`)
- Create: `tools/gen_mes_fixture.py`
- Create: `fixtures/mes_shift_log.csv`
- Test: `tests/test_mes_adapter.py` (create), `tests/test_source_agnostic.py`

**Interfaces:**
- Consumes: `TelemetrySource`, `Snapshot`, `UnitEvent`, `diagnose`, `harmonic_extension`, `FeatureExtractor`, `StationRiskScorer`, `control_chart`
- Produces: `MESEventLogSource(csv_path: Path | str, scenario_path: Path | str, *, loop: bool = True, speed: float = 1.0)` implementing `frames()`, `close()`, and `events` property (for genealogy endpoints!).

- [ ] **Step 1: Write failing tests in `tests/test_mes_adapter.py` & isolated no-SimPy check in `tests/test_source_agnostic.py`**

Create `tests/test_mes_adapter.py`:
```python
from __future__ import annotations

from pathlib import Path
import pytest
from twin.contracts import Snapshot, ValueSource
from twin.sources import MESEventLogSource

MES_CSV = Path(__file__).resolve().parents[1] / "fixtures" / "mes_shift_log.csv"
SCENARIO = Path(__file__).resolve().parents[1] / "scenarios" / "line30.yaml"


@pytest.mark.asyncio
async def test_mes_source_derives_snapshots_spc_risk_and_genealogy() -> None:
    source = MESEventLogSource(MES_CSV, SCENARIO, loop=False, real_dt=0.0)
    frames: list[Snapshot] = []
    async for snap in source.frames():
        frames.append(snap)
        if len(frames) >= 35:
            break
    await source.close()

    assert len(frames) == 35
    last = frames[-1]
    assert len(last.stations) == 30
    dark = [s for s in last.stations if not s.instrumented]
    assert len(dark) == 8
    assert all(s.cycle_time_s.source == ValueSource.INFERRED for s in dark)
    assert last.bottleneck is not None
    assert len(source.events) > 0
```
And add an isolated subprocess test in `tests/test_source_agnostic.py` verifying `MESEventLogSource` executes 20 ticks + `diagnose` + `harmonic_extension` + `control_chart` + `trace_genealogy` with `"simpy" not in sys.modules`.

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_mes_adapter.py tests/test_source_agnostic.py -v`  
Expected: FAIL (`ImportError: cannot import name 'MESEventLogSource'`).

- [ ] **Step 3: Implement `MESEventLogSource` + `tools/gen_mes_fixture.py`**

1. Build `src/twin/replay/mes_adapter.py` using stdlib `csv`, `yaml`, `math`, `asyncio`, and `twin.*` analytics modules (**zero `simpy` import, zero `pandas` import**):
   - Loads `scenario_path` metadata directly with a lightweight local parser (`_load_topology_spec` using `yaml.safe_load`, NEVER importing `twin.sim.line`, so `"simpy" not in sys.modules` holds strictly!).
   - Parses `unit_id, variant, station_id, zone, entered_at_s, exited_at_s, defect_flag` rows sorted by `entered_at_s`.
   - Advances replay clock `sim_time_s = tick * SIM_DT`:
     - Determines each station's state at `sim_time_s`: `WORKING` if any event has `entered_at <= t < exited_at`, else `BLOCKED` if upstream finished ahead of a saturated downstream gap, else `STARVED`/`IDLE`.
     - Accumulates active periods cleanly (closing only on `ACTIVE -> INACTIVE`) + `StationView` for `diagnose()`.
     - Reads cycle time ONLY for instrumented stations from events with `exited_at <= t`; infers dark stations via `harmonic_extension()`.
     - Updates `FeatureExtractor` + `StationRiskScorer` (with `INFERRED` provenance on dark stations) + `control_chart()` (SPC) + appends exited `UnitEvent`s to `self.events`.
2. Create `tools/gen_mes_fixture.py` to record 250 simulated units (with a real progressive tool-wear drift on `S17` after `t=2000s` + brief upstream blockage) into `fixtures/mes_shift_log.csv` (marking dark stations masked in telemetry or omitted cycle records) so reviewers see realistic drift -> SPC violation -> bottleneck shift -> genealogy trace on playback!

- [ ] **Step 4: Run tests**

Run:
```bash
uv run python tools/gen_mes_fixture.py
uv run pytest tests/test_mes_adapter.py tests/test_source_agnostic.py tests/test_server_import_hygiene.py -v
```
Expected: All PASS cleanly with `"simpy" not in sys.modules`.

- [ ] **Step 5: Commit Phase 4**

```bash
git add src/twin/replay/__init__.py src/twin/replay/mes_adapter.py src/twin/sources.py tools/gen_mes_fixture.py fixtures/mes_shift_log.csv src/twin/sim/engine.py src/twin/api/routes.py tests/test_spc.py tests/test_api.py tests/test_mes_adapter.py tests/test_source_agnostic.py
git commit -m "feat(phase-15): wire live X-mR SPC and add zero-SimPy Tier-0 MES historian replay source"
```

---

# Phase 5 (P16): Unified Source-Manager Runtime & Live Multi-Source / DAG Switcher UI

### Task 5.1: Introduce `TwinRuntimeManager` & Runtime Source-Switching Routes

**Files:**
- Create: `src/twin/runtime.py`
- Modify: `src/twin/api/routes.py`
- Modify: `src/twin/api/sse.py`
- Test: `tests/test_api.py`, `tests/test_runtime.py` (create)

**Interfaces:**
- Consumes: `Engine`, `MESEventLogSource`, `ConflationBus`, `SourceInfo`, `RunMeta`
- Produces:
  - `TwinRuntimeManager(base_scenario_path, seed=...)` exposing unified `bus`, `run_meta`, `active_source_id`, `list_sources() -> list[SourceInfo]`, `switch_source(source_id)`, `apply_control(cmd)`, `restart()`, `spc_all()`, `spc_station(station_id)`, `genealogy_candidates(limit)`, `genealogy_trace(unit_id)`, `sensor_placement(budget)`.
  - REST endpoints: `GET /api/twin/sources`, `POST /api/twin/source`, `GET /api/twin/runtime_status`.

- [ ] **Step 1: Write failing runtime & source-switching API tests in `tests/test_api.py`**

```python
@pytest.mark.asyncio
async def test_sources_endpoint_and_live_switch_across_serial_dag_and_mes(
    client: httpx.AsyncClient,
) -> None:
    r = await client.get("/api/twin/sources")
    assert r.status_code == 200
    body = r.json()
    ids = {s["source_id"] for s in body["sources"]}
    assert {"simpy_line30", "simpy_biw_dag", "mes_historian_replay"} <= ids
    assert body["active_source_id"] == "simpy_line30"

    # Switch to DAG topology live:
    sw_dag = await client.post("/api/twin/source", json={"source_id": "simpy_biw_dag"})
    assert sw_dag.status_code == 200
    await asyncio.sleep(0.35)
    st_dag = await client.get("/api/twin/state")
    assert st_dag.status_code == 200
    assert len(st_dag.json()["stations"]) == 16

    # Switch to MES historian replay (read-only):
    sw_mes = await client.post("/api/twin/source", json={"source_id": "mes_historian_replay"})
    assert sw_mes.status_code == 200
    await asyncio.sleep(0.35)
    ctrl_ro = await client.post(
        "/api/twin/control", json={"station_id": "S01", "cycle_time_multiplier": 2.0}
    )
    assert ctrl_ro.status_code == 409  # read-only source rejects control cleanly
```

- [ ] **Step 2: Run test to verify failure**

Run: `uv run pytest tests/test_api.py::test_sources_endpoint_and_live_switch_across_serial_dag_and_mes -v`  
Expected: FAIL (`404 Not Found` on `/api/twin/sources`).

- [ ] **Step 3: Implement `TwinRuntimeManager` in `src/twin/runtime.py` & wire `routes.py` / `sse.py`**

- `TwinRuntimeManager` wraps one shared `ConflationBus`.
- Expose `@property def active_engine(self) -> Engine` (pointing at the active `Engine` during SimPy runs, or exposing compatible `bus`, `run_meta`, `_risk_scorer`, `config`, `sensor_placement_ranking`, `request_restart`, `line.events` attributes during `MESEventLogSource` runs) and keep `app.state.engine = runtime` + `app.state.runtime = runtime` in `create_app()` so all 27 existing `tests/test_api.py` assertions (`client.engine.line._live_multiplier`, `client.engine.config.dark_stations`, `client.engine._risk_scorer`, `client.engine.run_id`) remain green untouched!
- Maintains registry of 3 built-in sources (`simpy_line30`, `simpy_biw_dag`, `mes_historian_replay`).
- `switch_source(source_id)`: cleanly stops active background task/source, initializes the newly selected `Engine` (for SimPy sources) or `MESEventLogSource` pump task (publishing `Snapshot`s onto the shared `ConflationBus` and bumping `bus.generation` so every connected `EventSource` receives a fresh `run_meta` with new `edges` + `source_info` and resets client charts seamlessly!).
- Keep `app.state.engine` aliased cleanly (or pointing at active runner / manager) so existing `tests/test_api.py` assertions (`client.engine`) remain green without breaking legacy tests!

- [ ] **Step 4: Run tests**

Run: `uv run pytest tests/test_api.py tests/test_engine.py -v`  
Expected: All PASS.

---

### Task 5.2: UI Live Source Switcher, SVG DAG Floor Map & SPC Panel (`web/`)

**Files:**
- Modify: `web/index.html:38-56,117-143,179-195,517-519`
- Modify: `web/app.js:117-224,432-565,1538-1587,1719-1765`
- Modify: `web/styles.css`
- Modify: `tools/smoke_frontend.js`

**Interfaces:**
- Consumes: `RunMeta.edges`, `RunMeta.source_info`, `StationSnapshot.spc`, `/api/twin/sources`, `/api/twin/source`, `/api/twin/spc/{station_id}`
- Produces: Masthead `<select id="mh-source">`, adaptive Serial vs. SVG DAG line map inside `#floor-map`, SPC limits + rule pills inside `#station-detail-bar`, rising-edge SPC drawer alerts.

- [ ] **Step 1: Extend `tools/smoke_frontend.js` to verify source selector, SPC fields, and DAG rendering**

Add assertions in `tools/smoke_frontend.js` checking `#mh-source`, `#sd-spc`, and feeding a second synthetic DAG `run_meta` + snapshot (`edges` containing `parallel` + `rework`) to assert `.dag-svg` renders cleanly without throwing.

- [ ] **Step 2: Run `smoke_frontend.js --fixture` to verify new assertions fail first**

Run: `node tools/smoke_frontend.js --fixture`  
Expected: FAIL (`#sd-spc` / `.dag-svg` missing).

- [ ] **Step 3: Update `web/index.html`, `web/styles.css`, and `web/app.js`**

1. **`web/index.html`:**
   - In `.mh-left`: add compact `<select id="mh-source" class="mh-select" aria-label="Telemetry source"></select>` + `<span class="tag" id="mh-source-badge">SimPy Live</span>`.
   - In `#station-detail-bar` (`kv-5` -> `kv-6`): add `<div><dt>SPC (X-mR)</dt><dd id="sd-spc">–</dd></div>` showing `in control` or rule violation badge + `[LCL, UCL]`.
   - Bump static cache-buster `?v=18` on `styles.css` & `app.js`.
2. **`web/app.js`:**
   - Fetch `/api/twin/sources` at startup (`loadSources()`); on `#mh-source` change, `POST /api/twin/source` and toggle `#ctl-apply` / `#ctl-mult` disabled state with honest `"Read-only historian replay"` note when `!meta.source_info.supports_control`.
   - In `buildFloorMap(stations)`: detect non-serial topology from `currentRunMeta.edges` (`edges.some(e => e.kind !== "serial")`).
     - Serial topology: preserve crisp 3-zone grid.
     - DAG topology: compute topological columns (`col[s] = max(col[p] + 1)`) and lane rows within each column, render an accessible layered inline SVG (`svg.dag-svg`) for forward edges (solid subtle lines) and rework loops (dashed purple arc returning upstream) beneath clickable `<button class="fm-node">` station nodes!
   - In `updateStationAlerts(snap)`: track `spcAlertState[sid]` on rising edge of `st.spc.recent_violations.length > 0`, emitting rate-limited warning alerts naming the exact rule (`trend_of_six`, `beyond_3_sigma`, etc.).

- [ ] **Step 4: Run frontend smoke test + backend API tests**

Run:
```bash
node tools/smoke_frontend.js --fixture
uv run pytest tests/test_api.py -v
```
Expected: `PASS` on Node smoke harness; all `test_api.py` tests PASS.

- [ ] **Step 5: Commit Phase 5**

```bash
git add src/twin/runtime.py src/twin/api/routes.py src/twin/api/sse.py web/index.html web/app.js web/styles.css tools/smoke_frontend.js tests/test_api.py
git commit -m "feat(phase-16): add TwinRuntimeManager, live source switcher, SVG DAG map, and SPC UI"
```

---

# Phase 6 (P17): Visual Benchmark Plots, Docker Packaging & CI Parity

### Task 6.1: Generate Publication-Style Benchmark Figures (`tools/generate_portfolio_charts.py`)

**Files:**
- Create: `tools/generate_portfolio_charts.py`
- Create: `docs/assets/model_b_bayes_audit.png`
- Create: `docs/assets/detector_crn_benchmark.png`
- Create: `docs/assets/sensor_gap_degradation.png`

**Interfaces:**
- Consumes: `ml/models/station_risk_metrics.json`, `docs/phases/detector_comparison_multiscenario.csv`, `docs/phases/degradation_curve.csv`
- Produces: 3 reproducible light-theme 300-DPI PNG figures matching Accenture/editorial palette (`#A100FF`, `#1A1A1A`, `#E8590C`, `#1E8E3E`).

- [ ] **Step 1: Implement `tools/generate_portfolio_charts.py`**

Read all three committed metric artifacts (no hardcoded made-up numbers!) and plot:
1. **`model_b_bayes_audit.png`**: Horizontal bar chart comparing Bayes-Optimal Ceiling (`0.0819`), Monotone Logistic + Platt (`0.0799`, `97.5%` ceiling), Partial-Observability Masked Eval (22/30 wired), Monotone XGBoost (`0.0573`, `89.4%`), Isotonic-Collapse Bug (`0.0471`, `-18%`), and Single-Feature Baseline (`0.0449`, `+77.7% lift`).
2. **`detector_crn_benchmark.png`**: Grouped comparison across all 7 bottleneck detectors (`Busy Ratio 90.0%`, `Active Period 86.7%`, `Turning Point 66.7%`, `Queue Length 56.7%`, `Arrow 56.7%`, `Utilization 53.3%`, plus `Active Period Normalized`) broken down by `S05`, `S17`, and `S25` showing point-statistic collapse to `0%` on `S25`.
3. **`sensor_gap_degradation.png`**: Line plot from `90% -> 40%` sensor coverage comparing Harmonic Extension error (`4.8%–5.2%`) against Zone-Prior baseline (`6.4%–7.8%`), annotated with the `+20% to +32.5%` improvement margin.

- [ ] **Step 2: Run script & verify output images exist and pass hygiene**

Run:
```bash
uv run --extra ml python tools/generate_portfolio_charts.py
uv run pytest tests/test_server_import_hygiene.py -v
```
Expected: 3 PNGs generated cleanly in `docs/assets/`; `test_server_import_hygiene.py` PASSES.

---

### Task 6.2: Add `Dockerfile`, `.dockerignore`, `docker-compose.yml` & Upgrade `.github/workflows/ci.yml`

**Files:**
- Create: `Dockerfile`
- Create: `.dockerignore`
- Create: `docker-compose.yml`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Write `Dockerfile`, `.dockerignore`, and `docker-compose.yml`**

`Dockerfile`:
```dockerfile
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

COPY --from=ghcr.io/astral-sh/uv:0.6.14 /uv /uvx /bin/

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src/ src/
COPY scenarios/ scenarios/
COPY fixtures/ fixtures/
COPY ml/models/ ml/models/
COPY docs/phases/ docs/phases/
COPY web/ web/
COPY tools/run_server.py tools/run_server.py

RUN uv sync --frozen --no-dev

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz')"

CMD ["uv", "run", "--no-dev", "python", "tools/run_server.py", "--host", "0.0.0.0", "--port", "8000"]
```
`.dockerignore`: exclude `.venv/`, `.git/`, `.remember/`, `ml/data/`, `.pytest_cache/`, `.ruff_cache/`, `README.pdf`.
`docker-compose.yml`: maps `8000:8000` cleanly.

- [ ] **Step 2: Update `.github/workflows/ci.yml`**

Add `setup-node@v4` (Node 20) step running `node tools/smoke_frontend.js --fixture` and `uv run python tools/demo.py --check` after `train_station_risk.py` so CI validates Python + ML pipeline + Frontend JS + Readiness checks together.

- [ ] **Step 3: Commit Phase 6**

```bash
git add tools/generate_portfolio_charts.py docs/assets/ Dockerfile .dockerignore docker-compose.yml .github/workflows/ci.yml
git commit -m "build(phase-17): add reproducible portfolio benchmark charts, Docker packaging, and CI smoke parity"
```

---

# Phase 7 (P18): Portfolio Flagship Rewrite, Industry Case Study, Pitch & Full Verification

### Task 7.1: Overhaul `README.md`, Write `docs/CASE_STUDY.md` & `docs/PORTFOLIO_PITCH.md`, and Sync Docs

**Files:**
- Modify: `README.md` (flagship portfolio presentation preserving honesty ledger links)
- Create: `docs/CASE_STUDY.md` (executive + ML systems case study aligned with `portfolio-case-study-writer`)
- Create: `docs/PORTFOLIO_PITCH.md` (3-minute executive/live-demo pitch script + resume bullet walkthrough)
- Modify: `docs/LIMITATIONS.md`, `docs/REQUIREMENTS.md` (close dark-station ML caveat, wire SPC & DAG & MES coverage rows accurately)

- [ ] **Step 1: Rewrite `README.md` as an Industry Flagship Portfolio Project**

Structure `README.md` cleanly:
1. **Title & Value Hook**: Real-time predictive Digital Shadow for brownfield vehicle assembly lines (serial & parallel/rework DAG layouts, Tier-0 MES log replay, live X-mR SPC, sensor-gap graph imputation, calibrated rare-event defect prediction).
2. **Live Demo & Architecture Diagram**: Text/ASCII or Mermaid pipeline showing `SimPy (Serial / BIW DAG)` OR `MES Historian Log (Zero-SimPy)` -> `TelemetrySource` -> `Active Period + X-mR SPC + Harmonic Graph + Monotone Logistic Risk + Transfer-Delay Genealogy` -> `8 Hz SSE + 4-Persona Dashboard`.
3. **Key Empirical Findings (Aligned 1:1 with Verified Resume Pointers)** + embedded figures:
   - `![Model B Bayes Ceiling & Calibration Audit](docs/assets/model_b_bayes_audit.png)`
   - `![7-Detector Benchmark under Common Random Numbers](docs/assets/detector_crn_benchmark.png)`
   - `![Harmonic Sensor-Gap Inference vs Zone Prior](docs/assets/sensor_gap_degradation.png)`
4. **Industry Rollout & OT Security Model**: Zero-PLC write-back (`TelemetrySource` read-only by construction), Tier-0/1/2 sensor retrofit economics, DMZ/historian deployment architecture.
5. **Quickstart (`docker compose up` & `uv`)** + **Explicit Honesty & Limitations Summary** linking to `docs/CITATIONS.md`, `docs/DATA.md`, `docs/LIMITATIONS.md`, `docs/CASE_STUDY.md`, `docs/PORTFOLIO_PITCH.md`.

- [ ] **Step 2: Author `docs/CASE_STUDY.md` & `docs/PORTFOLIO_PITCH.md` and update `docs/LIMITATIONS.md` / `docs/REQUIREMENTS.md`**

- `docs/CASE_STUDY.md`: Overview -> Automotive Industry Pain -> Architecture & Methodology -> Four Critical Engineering Audits (Zone-pacing confound, Uniform multiplier impossibility, Isotonic collapse `-18%`, Sensor-gap baseline reversal `-33..-121% -> +20..32%`) -> Dark-Station ML Closure & DAG/MES Extension -> Verified Results & Next Real-Plant Steps.
- `docs/PORTFOLIO_PITCH.md`: Word-for-word 3-minute portfolio walkthrough timed for live browser demo (Start on `SimPy Line 30` -> perturb downstream -> switch to `BIW Parallel + Rework DAG` -> switch to `MES Historian Replay` -> inspect `X-mR SPC` & `Method` charts -> `Kill Stream` falsifiability proof).
- `docs/LIMITATIONS.md` & `docs/REQUIREMENTS.md`: Mark dark-station ML wiring, live SPC, arbitrary DAG construction, and Tier-0 MES historian adapter as **Implemented**, while honestly retaining remaining real-world limits (synthetic parameters uncalibrated until paired to real MES work orders, clock-skew correction needed for real multi-PLC feeds, maintenance-window scheduler remains Design-only).

---

### Task 7.2: Full End-to-End Verification Gate & Final Commit

- [ ] **Step 1: Run complete preflight + all new checks cleanly from scratch**

Run in `c:\Users\Dipesh_Goel\Digital_Twin`:
```bash
uv run ruff check .
uv run python tools/gen_fixture.py
uv run python tools/gen_mes_fixture.py
uv run python tools/generate_training_data.py
uv run python tools/train_station_risk.py
uv run python tools/run_degradation_experiment.py
uv run python tools/run_detector_benchmark_multiscenario.py
uv run --extra ml python tools/generate_portfolio_charts.py
uv run pytest -v
node tools/smoke_frontend.js --fixture
uv run python tools/demo.py --check
```
Expected:
- `ruff check .`: 0 errors.
- `pytest -v`: **all tests pass, 0 skipped** (all 184 original + all new Phase 12–16 tests).
- `smoke_frontend.js --fixture`: `PASS`.
- `demo.py --check`: exits `0`, zero `STALE` or `FAIL` warnings.

- [ ] **Step 2: Live server verification (`routes`, SSE switching, Docker build if Docker daemon available)**

Start `uv run python tools/run_server.py --port 8011`, verify `/healthz`, `/api/twin/sources`, `/api/twin/source` switch across all 3 sources, `/api/twin/spc/S01`, `node tools/smoke_frontend.js http://127.0.0.1:8011`, then stop server cleanly. Also run `docker build -t linetwin:v2 .` if Docker Desktop is running locally.

- [ ] **Step 3: Regenerate `README.pdf` (optional if `tools/mkpdf.py` available) & commit Phase 7**

```bash
git add README.md docs/CASE_STUDY.md docs/PORTFOLIO_PITCH.md docs/LIMITATIONS.md docs/REQUIREMENTS.md
git commit -m "docs(phase-18): flagship portfolio README, industry case study, and pitch script"
```
