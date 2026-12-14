# 3-Minute Live Demo & Portfolio Pitch Script

## 0:00 – 0:45 | The Problem & Live Falsifiability Proof (`SimPy Live — 30-Station Serial`)
- **Action:** Open `http://127.0.0.1:8000` on the **Floor Supervisor** view. Point to the live-proof strip (`tick`, `seq`, `sim`, `rtf`).
- **Say:** *"LineTwin is a real-time, read-only Digital Shadow for vehicle assembly. Notice 8 of our 30 stations are marked 'No sensor'—in real brownfield plants, manual stations lack telemetry. Watch how we prove this isn't a canned animation: I'll slow down `S20` to `2.5×`."*
- **Action:** Inject `S20 = 2.5×`. Show upstream buffer saturation (`BLOCKED`), downstream `STARVED`, and **Current Constraint** shifting dynamically via the Active Period Method. Click **Kill stream** briefly to prove the UI freezes cleanly, then **Resume**.

## 0:45 – 1:35 | Parallel/Rework DAGs & Closed-Loop Dark-Station Risk (`SimPy Live — 16-Station BIW DAG`)
- **Action:** Use the masthead source selector to switch live to **`SimPy Live — 16-Station BIW DAG`**.
- **Say:** *"Real assembly plants aren't single serial chains—they have parallel weld lanes, feeder merges, and rework spurs. Switching sources mid-session re-announces the graph over the same SSE stream and renders the live SVG DAG—including dashed purple rework loops."*
- **Action:** Click a dark station (`B03B` or `M05`) to inspect `#station-detail-bar` (`Source: inferred`, `Confidence: N% sensor-derived`). Switch to **Defect Risk** and point out the `inferred — N%` tag on dark stations.
- **Say:** *"Rather than training a black-box tree, we benchmarked monotone logistic regression + Platt scaling against XGBoost—hitting 97.5% of the Bayes-optimal PR-AUC ceiling at 0.58% prevalence after catching an 18% silent PR-AUC drop from isotonic bucket collapse."*

## 1:35 – 2:25 | Zero-SimPy MES Historian Replay & Live X-mR SPC (`MES Historian Log`)
- **Action:** Switch the masthead selector to **`MES Historian Log (Shift CSV)`**.
- **Say:** *"Our analytics layer never imports `simpy`. Here we're replaying a historical MES CSV log through the exact same Active Period, X-mR SPC, harmonic graph, and genealogy pipeline—and notice the perturbation controls automatically lock to Read-Only Replay."*
- **Action:** Click an instrumented station (e.g., `S17`) to show live X-mR SPC bounds `[LCL–UCL]` and open the **Alerts** drawer showing rising-edge SPC Nelson-rule alerts.

## 2:25 – 3:00 | Method Audit, Sensor ROI & Closing
- **Action:** Click **Method** tab and **Leadership** tab.
- **Say:** *"Every claim is backed by reproducible audits: 7 bottleneck detectors across 30 CRN trials picking our 86.7% Active Period detector, graceful sensor-gap degradation curves, and greedy sensor placement telling plant leadership which dark station to instrument next—with zero PLC write-back."*
