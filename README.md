# LineTwin — Real-Time Predictive Digital Shadow for Brownfield Vehicle Assembly

**LineTwin** is a real-time, read-only Digital Shadow & predictive analytics platform for brownfield automotive assembly lines. It turns sparse PLC/MES timestamp streams into live bottleneck attribution, statistical process control (X-mR SPC), Laplacian sensor-gap inference at uninstrumented stations, calibrated rare-event defect risk scoring, and transfer-delay defect genealogy—across both **serial lines** and **parallel/rework DAG topologies**.

> **Live Interactive Demo (GitHub Pages):** **[https://dipeshgoel27.github.io/DigitalTwin/](https://dipeshgoel27.github.io/DigitalTwin/)** — Explore the 4-persona dashboard live in your browser across **SimPy 30-Station Serial**, **SimPy 16-Station BIW DAG**, and **MES Historian Log** *(static build replaying authentic pre-recorded Python SimPy/MES snapshots with client-side perturbation preview; run locally via `uv` or Docker for the full real-time SimPy solver)*.
>
> **Full HD Demo Recording (MP4):** **[Watch / Download `linetwin-v2-demo.mp4`](https://github.com/DIPESHGOEL27/DigitalTwin/releases/download/v2.0.0/linetwin-v2-demo.mp4)** *(1918×880 H.264, 96s walkthrough via [Release `v2.0.0`](https://github.com/DIPESHGOEL27/DigitalTwin/releases/tag/v2.0.0))*
>
> **Zero-PLC Write-Back by Construction:** `TelemetrySource` has no write path to shop-floor control logic. The twin supports live SimPy simulation (`simpy_line30`, `simpy_biw_dag`) and zero-SimPy historical MES event-log playback (`mes_historian_replay`) behind one shared `ConflationBus` and 8 Hz SSE stream.

---

## Live Demo Walkthrough

[![LineTwin Live Interactive Walkthrough](docs/assets/demo_walkthrough.gif)](https://github.com/DIPESHGOEL27/DigitalTwin/releases/download/v2.0.0/linetwin-v2-demo.mp4)

*Walkthrough highlights (`96s` full capture in [`linetwin-v2-demo.mp4`](https://github.com/DIPESHGOEL27/DigitalTwin/releases/download/v2.0.0/linetwin-v2-demo.mp4)): live `line30` Floor Supervisor telemetry & bottleneck attribution (`S17`) → client perturbation at `S20` (`2.0×`) with live response & risk curves → 16-station BIW parallel/rework SVG DAG (`M05`) → read-only MES historian shift log replay (`S20 → S13`) → Method Audit.*

---

## Architecture & Live Data Pipeline

```
  ┌─────────────────────────────────────────────────────────────────────┐
  │                        Telemetry Sources                            │
  │  1. SimPy Live: 30-Station Serial (scenarios/line30.yaml)           │
  │  2. SimPy Live: 16-Station BIW Parallel/Rework DAG                  │
  │  3. MES Historian Log: Zero-SimPy CSV Replay (mes_shift_log.csv)    │
  └───────────────────────────────┬─────────────────────────────────────┘
                                  │  TwinRuntimeManager (ConflationBus)
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │                     Source-Agnostic Analytics                       │
  │  • Bottleneck Detection: Active Period Method + Tukey-Kramer        │
  │  • Sensor-Gap Graph: Harmonic Extension (dark-station inference)    │
  │  • Statistical Process Control: 1 Hz X-mR Charts (Nelson 1–4)       │
  │  • Rare-Event Defect Risk: Monotone Logistic + Platt Calibration    │
  │  • Root-Cause Genealogy: Transfer-Delay Realignment (UnitEvent)     │
  └───────────────────────────────┬─────────────────────────────────────┘
                                  │  8 Hz SSE (run_meta + Snapshot)
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │              4-Persona Dashboard (Vanilla JS + uPlot + SVG)         │
  │  Floor Supervisor · Plant Manager · Leadership ROI · Method Audit   │
  └─────────────────────────────────────────────────────────────────────┘
```

---

## Key Empirical Findings (Verified & Reproducible)

### 1. Rare-Event Defect Risk: 97.5% of Bayes-Optimal PR-AUC Ceiling
Evaluated on unseen line configuration **Config E** (`36,711` rows, `0.84%` positive; trained on `0.55%` prevalence):
- **Monotone-Constrained Logistic Regression + Platt Scaling** reaches **`0.0799` PR-AUC** (**`97.5%`** of the `0.0819` Bayes-optimal oracle ceiling, **`9.5×`** no-skill, **`+77.7%`** over single-feature `cycle_time_z` baseline), outperforming monotone XGBoost (`0.0573` PR-AUC).
- **Root-Cause Calibration Audit:** Isotonic calibration on `143` positives collapsed `2,942` distinct XGBoost scores into `79` step buckets, silently dropping PR-AUC by `18%` (`0.0573 -> 0.0471` before Platt fix).
- **Closed Dark-Station Loop:** Model B's live risk features for the 8 uninstrumented stations are wired to `harmonic_extension` inferred cycle times and tagged `ValueSource.INFERRED` with exact `sensor_share` confidence. On masked partial-observability evaluation (`22/30` wired on Config E), Model B achieves **`0.0706` PR-AUC** (**`0.8180` ROC-AUC**).

![Model B Bayes Ceiling & Calibration Audit](docs/assets/model_b_bayes_audit.png)

### 2. Bottleneck Attribution: 7 Detectors Across 30 CRN Trials
Benchmarked 7 detectors across `S05`, `S17`, and `S25` over 30 seeded Common Random Numbers (CRN) trials against sensitivity-derived ground truth:
- **Active Period Method (`86.7%`)** and **Busy Ratio (`90.0%`)** stay accurate across upstream, mid-line, and downstream bottlenecks, whereas point-statistic baselines (`Utilization`, `Arrow Method`, `Queue Length`) collapse to `0%` on downstream `S25` (`53.3%–56.7%` overall).

![7-Detector Benchmark under Common Random Numbers](docs/assets/detector_crn_benchmark.png)

### 3. Sensor-Gap Graph Inference: +20% to +32.5% Over Zone Prior
Evaluated from `90%` down to `40%` sensor coverage (`docs/phases/degradation_curve.csv`):
- Directed Laplacian harmonic extension (`w_down=1.0`, `w_up=0.35`, `λ=0.15`) generalizes cleanly to both serial chains and parallel/merge DAGs, reducing cycle-time estimation error by **20.0%–32.5%** vs. zone-prior fallback while exposing an exact partition-of-unity `sensor_share` confidence tag.

![Harmonic Sensor-Gap Inference vs Zone Prior](docs/assets/sensor_gap_degradation.png)

---

## Industry Rollout & OT Security Model

| Tier | Shop-Floor Footprint | LineTwin Capability | PLC Write Risk |
|---|---|---|---|
| **Tier 0** | Existing MES completion timestamps (`CSV` / historian export) | Zero-SimPy `MESEventLogSource` playback, APM bottleneck, X-mR SPC, Model B risk, genealogy | **Zero** (offline/read-only) |
| **Tier 1** | Partial photo-eye / cycle-completion sensors (e.g., 22/30 stations) | Live harmonic inference + `INFERRED` provenance + greedy sensor placement (`greedy_sensor_placement`) | **Zero** (DMZ unidirectional read) |
| **Tier 2** | Multi-lane BIW / Paint / Final Trim DAG with rework loops | Parallel least-loaded routing, bounded rework tracking, live 8 Hz SSE & operator alerting | **Zero** (`TelemetrySource` read-only ABC) |

---

## Quickstart

### Option A: Local (`uv`)
```bash
git clone https://github.com/DIPESHGOEL27/DigitalTwin.git
cd DigitalTwin
uv sync --all-extras
uv run python tools/generate_training_data.py
uv run python tools/train_station_risk.py
uv run python tools/run_server.py --port 8000
```
Open `http://127.0.0.1:8000` and switch live between **SimPy 30-Station Serial**, **SimPy 16-Station BIW DAG**, and **MES Historian Log** using the masthead source selector.

### Option B: Docker Compose
```bash
docker compose up --build
```

### Verification Suite
```bash
uv run ruff check .
uv run pytest -v                        # 198 passed, 0 skipped
node tools/smoke_frontend.js --fixture  # Serial + SVG DAG smoke
uv run python tools/demo.py --check     # Model, degradation, ground truth & CRN gates
```

---

## Documentation & Honesty Ledger

Every synthetic assumption, model limitation, and scope boundary is documented explicitly rather than hidden:
- [**Case Study**](docs/CASE_STUDY.md) — End-to-end engineering narrative, failure audits, and industrial architecture
- [**3-Minute Portfolio Pitch**](docs/PORTFOLIO_PITCH.md) — Timed live-demo walkthrough & technical interview guide
- [**Citations & Provenance**](docs/CITATIONS.md) — Public benchmarks vs. `synthetic — uncalibrated` ledger
- [**Data & Model Comparison**](docs/DATA.md) — Monotone Logistic vs. XGBoost, isotonic collapse audit, held-out config split
- [**Limitations**](docs/LIMITATIONS.md) & [**Requirements Matrix**](docs/REQUIREMENTS.md) — Full scope & verification ledger
