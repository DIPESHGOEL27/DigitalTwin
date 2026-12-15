# Case Study: LineTwin — Predictive Digital Shadow for Brownfield Automotive Assembly

## 1. Executive Summary
Brownfield vehicle assembly lines face two coupled operational failures:
1. **Cascading micro-stoppages:** A 15-second slowdown at one station rapidly fills upstream finite buffers (`BLOCKED`) and starves downstream stations (`STARVED`), masking which station is the true constraint.
2. **Escaped defects under partial instrumentation:** Legacy manual or semi-automated stations often lack torque/vision sensors. Without cross-station context, defects escape downstream for dozens of units before end-of-line QC inspection.

**LineTwin** solves both without requiring PLC write access or full-line sensor retrofits by combining discrete-event simulation, directed-graph harmonic inference, Statistical Process Control (X-mR SPC), and monotone-constrained rare-event defect prediction behind a source-agnostic `TelemetrySource` contract.

---

## 2. System Architecture
- **Dual Topology Support:** Backward-compatible serial lines (`scenarios/line30.yaml`) and arbitrary forward DAGs (`scenarios/line_dag_biw.yaml`) with parallel lane balancing (`_SignalStore`) and bounded rework spurs (`max_visits`).
- **Zero-SimPy Tier-0 Historian Adapter:** `MESEventLogSource` (`src/twin/replay/mes_adapter.py`) consumes timestamped MES event logs (`unit_id, variant, station_id, zone, entered_at_s, exited_at_s, defect_flag`) without importing `simpy`, proving architectural separation between telemetry ingestion and diagnostic analytics.
- **Unified Runtime Switcher:** `TwinRuntimeManager` (`src/twin/runtime.py`) swaps live SimPy engines and read-only MES replay streams seamlessly over one `ConflationBus`, automatically resetting client charts via `bus.generation` and `run_meta`.

---

## 3. Four Engineering Audits That Shaped the System

### Audit 1: Zone-Pacing Confound & Arrival Slack
Early simulation runs fed `S01` at exact line-rate saturation (`1.00×`), making `S01` immune to starvation and causing naive detectors to misidentify `S01` as the bottleneck. Introducing `ARRIVAL_SLACK_FACTOR = 1.08` eliminated the artifact and exposed genuine downstream constraints.

### Audit 2: Uniform Variant Multipliers Could Not Shift Bottlenecks
A single scalar multiplier per vehicle variant scaled every station identically, making shifting-bottleneck claims unsatisfiable. Replacing it with per-zone multipliers (`variant_zone_multiplier`) enabled genuine bottleneck migration across Body, Paint, and Final Trim.

### Audit 3: Silent 18% PR-AUC Loss from Isotonic Calibration
On `0.58%`-prevalence synthetic assembly data (`143` positives in calibration), isotonic regression collapsed `2,942` distinct monotone XGBoost scores into `79` step buckets, destroying ranking precision (`-18%` PR-AUC). Switching to **monotone non-negative logistic regression + Platt sigmoid scaling** preserved rank order and achieved **`0.0799` PR-AUC** (**`97.5%`** of the `0.0819` Bayes-optimal oracle ceiling) on unseen **Config E**.

### Audit 4: Smoothing & Dark-Station Loop Closure
Feeding noisy single-unit lognormal draws (`cv` up to `0.28`) into `harmonic_extension` made inference worse than zone priors (`-33%` to `-121%`). Feeding rolling recent cycle-time means inverted the result to **+20.0% to +32.5%** lower error across 90%–40% coverage. In v2, Model B's live risk features for dark stations are wired directly to those inferred estimates and tagged `ValueSource.INFERRED` (measuring **`0.0706` PR-AUC** / **`0.8180` ROC-AUC** on Config E when masking the 8 dark stations).

---

## 4. Benchmark Summary
- **Defect Risk (Unseen Config E, `n=36,711`):** `0.0799` PR-AUC (`97.5%` Bayes ceiling, `+77.7%` over `cycle_time_z` baseline, `0.8375` ROC-AUC); masked dark-station eval (`22/30` wired): `0.0706` PR-AUC (`0.8180` ROC-AUC).
- **Bottleneck Detection (30 CRN trials across `S05`, `S17`, `S25`):** Busy Ratio `90.0%`, Active Period `86.7%`, vs. Utilization `53.3%` and Arrow/Queue `56.7%` (which collapse to `0%` on `S25`).
- **Sensor-Gap Graph Inference (90% → 40% coverage):** `20.0%–32.5%` relative error reduction over zone-prior baseline.
