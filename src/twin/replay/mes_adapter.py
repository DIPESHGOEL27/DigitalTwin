"""Tier-0 MES historian / CSV shift-log replay adapter (zero SimPy, zero Pandas).

Implements `TelemetrySource` over a chronological table of unit passage events
(`unit_id,variant,station_id,zone,entered_at_s,exited_at_s,defect_flag`).
Reconstructs station states, active periods, cycle times, harmonic-extension
inferred values for dark stations, Model B defect risk scores, X-mR SPC charts,
and `UnitEvent` genealogy records using the exact same downstream analytics
modules as the live SimPy engine.
"""

from __future__ import annotations

import asyncio
import csv
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path

import yaml

from twin.contracts import (
    REAL_DT,
    SIM_DT,
    BottleneckVerdict,
    EdgeSpec,
    Missingness,
    RiskDriver,
    RunMeta,
    Snapshot,
    SourceInfo,
    SpcSummary,
    StationSnapshot,
    StationState,
    TaggedValue,
    UnitEvent,
    ValueSource,
    Zone,
)
from twin.diagnostic.bottleneck import StationView, diagnose
from twin.diagnostic.spc import control_chart
from twin.graph.inference import InferenceResult, harmonic_extension
from twin.graph.placement import greedy_sensor_placement
from twin.risk.features import FeatureExtractor
from twin.risk.scorer import ModelNotTrainedError, StationRiskScorer
from twin.sources import TelemetrySource


@dataclass(frozen=True)
class _MESRow:
    unit_id: int
    variant: str
    station_id: str
    zone: Zone
    entered_at_s: float
    exited_at_s: float
    defect_flag: int


@dataclass(frozen=True)
class _TopologySpec:
    name: str
    station_ids: list[str]
    zone_of: dict[str, Zone]
    base_cycle_time_of: dict[str, float]
    buffer_capacity_of: dict[str, int]
    dark_stations: set[str]
    instrumented_stations: set[str]
    edges: list[EdgeSpec]
    structural_edges: list[tuple[str, str]]
    predecessors_of: dict[str, list[str]]
    topo_order: list[str]
    topology_type: str
    sensor_gap_weights: dict[str, float]


@dataclass
class _DummyBuf:
    items: list[int] = field(default_factory=list)


@dataclass
class _ReplayStation:
    station_id: str
    state: StationState = StationState.IDLE
    last_cycle_time_s: float | None = None
    units_completed: int = 0
    in_buf: _DummyBuf = field(default_factory= _DummyBuf)
    time_in_state: dict[StationState, float] = field(
        default_factory=lambda: dict.fromkeys(StationState, 0.0)
    )
    active_periods: list[tuple[float, float]] = field(default_factory=list)
    active_period_start: float | None = None


def _load_topology_spec(scenario_path: Path) -> _TopologySpec:
    with scenario_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    station_ids: list[str] = []
    zone_of: dict[str, Zone] = {}
    base_cycle_time_of: dict[str, float] = {}
    buffer_capacity_of: dict[str, int] = {}
    dark_stations: set[str] = set(raw.get("dark_stations") or [])

    if "stations" in raw:
        for scfg in raw["stations"]:
            sid = str(scfg["id"])
            station_ids.append(sid)
            zone_of[sid] = Zone(scfg["zone"])
            base_cycle_time_of[sid] = float(scfg["base_cycle_time_s"])
            buffer_capacity_of[sid] = int(scfg["buffer_capacity"])
            if not scfg.get("instrumented", True):
                dark_stations.add(sid)
    else:
        for zone_name, zcfg in raw["zones"].items():
            zone = Zone(zone_name)
            lo, hi = zcfg["station_range"]
            for n in range(lo, hi + 1):
                sid = f"S{n:02d}"
                station_ids.append(sid)
                zone_of[sid] = zone
                base_cycle_time_of[sid] = float(zcfg["base_cycle_time_s"])
                buffer_capacity_of[sid] = int(zcfg["buffer_capacity"])
        station_ids.sort(key=lambda s: int(s[1:]))

    raw_edges = raw.get("edges")
    if raw_edges:
        edges = [EdgeSpec(**e) for e in raw_edges]
        topology_type = (
            "serial"
            if all(e.kind == "serial" for e in edges)
            and [(e.src, e.dst) for e in edges] == list(pairwise(station_ids))
            else "dag"
        )
    else:
        edges = [EdgeSpec(src=s0, dst=s1, kind="serial") for s0, s1 in pairwise(station_ids)]
        topology_type = "serial"

    fwd_adj: dict[str, list[str]] = {sid: [] for sid in station_ids}
    predecessors_of: dict[str, list[str]] = {sid: [] for sid in station_ids}
    in_deg: dict[str, int] = dict.fromkeys(station_ids, 0)
    structural_edges: list[tuple[str, str]] = []
    for e in edges:
        if e.kind != "rework" and e.src in fwd_adj and e.dst in fwd_adj:
            fwd_adj[e.src].append(e.dst)
            predecessors_of[e.dst].append(e.src)
            in_deg[e.dst] += 1
            structural_edges.append((e.src, e.dst))

    q: deque[str] = deque(sid for sid in station_ids if in_deg[sid] == 0)
    topo_order: list[str] = []
    while q:
        sid = q.popleft()
        topo_order.append(sid)
        for nxt in fwd_adj[sid]:
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                q.append(nxt)
    if len(topo_order) != len(station_ids):
        topo_order = list(station_ids)

    sgw_raw = raw.get("sensor_gap_weights") or {}
    sensor_gap_weights = {
        "w_down": float(sgw_raw.get("w_down", 1.0)),
        "w_up": float(sgw_raw.get("w_up", 0.35)),
        "lam": float(sgw_raw.get("lambda", 0.15)),
    }

    return _TopologySpec(
        name=str(raw["name"]),
        station_ids=station_ids,
        zone_of=zone_of,
        base_cycle_time_of=base_cycle_time_of,
        buffer_capacity_of=buffer_capacity_of,
        dark_stations=dark_stations,
        instrumented_stations=set(station_ids) - dark_stations,
        edges=edges,
        structural_edges=structural_edges,
        predecessors_of=predecessors_of,
        topo_order=topo_order,
        topology_type=topology_type,
        sensor_gap_weights=sensor_gap_weights,
    )


def _load_mes_rows(csv_path: Path, valid_stations: set[str]) -> list[_MESRow]:
    rows: list[_MESRow] = []
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for rec in reader:
            sid = rec["station_id"].strip()
            if sid not in valid_stations:
                continue
            rows.append(
                _MESRow(
                    unit_id=int(rec["unit_id"]),
                    variant=rec["variant"].strip(),
                    station_id=sid,
                    zone=Zone(rec["zone"].strip()),
                    entered_at_s=float(rec["entered_at_s"]),
                    exited_at_s=float(rec["exited_at_s"]),
                    defect_flag=int(rec.get("defect_flag", 0) or 0),
                )
            )
    rows.sort(key=lambda r: (r.entered_at_s, r.exited_at_s, r.unit_id))
    return rows


class MESEventLogSource(TelemetrySource):
    """Zero-SimPy TelemetrySource replaying an MES historian CSV shift log."""

    def __init__(
        self,
        csv_path: Path | str,
        scenario_path: Path | str,
        *,
        loop: bool = True,
        speed: float = 1.0,
        real_dt: float = REAL_DT,
    ) -> None:
        self._csv_path = Path(csv_path)
        self._scenario_path = Path(scenario_path)
        self._loop = loop
        self._speed = max(0.1, float(speed))
        self._real_dt = max(0.0, float(real_dt))
        self._closed = False

        self.config = _load_topology_spec(self._scenario_path)
        self._rows = _load_mes_rows(self._csv_path, set(self.config.station_ids))
        self._rows_by_station: dict[str, list[_MESRow]] = {
            sid: [] for sid in self.config.station_ids
        }
        for r in self._rows:
            self._rows_by_station[r.station_id].append(r)

        try:
            self._risk_scorer: StationRiskScorer | None = StationRiskScorer()
        except ModelNotTrainedError:
            self._risk_scorer = None

        self._ticks_per_risk_score = max(1, round(1.0 / REAL_DT))
        self._reset_state()

    def _reset_state(self) -> None:
        self.tick = 0
        self.seq = 0
        self.run_id = str(uuid.uuid4())
        self.events: list[UnitEvent] = []
        self._emitted_row_idx = 0
        self._stations: dict[str, _ReplayStation] = {
            sid: _ReplayStation(station_id=sid) for sid in self.config.station_ids
        }
        self._recent_cycles: dict[str, deque[float]] = {
            sid: deque(maxlen=20) for sid in self.config.station_ids
        }
        self._last_completed_idx: dict[str, int] = dict.fromkeys(self.config.station_ids, 0)
        self._spc_history: dict[str, deque[float]] = {
            sid: deque(maxlen=60) for sid in self.config.station_ids
        }
        self._spc_cache: dict[str, SpcSummary] = {
            sid: SpcSummary(established=False) for sid in self.config.station_ids
        }
        self._feature_extractor = FeatureExtractor(
            self.config.station_ids, self.config.buffer_capacity_of, sample_dt=SIM_DT
        )
        self._risk_cache: dict[str, tuple[TaggedValue, list[RiskDriver], int]] = {}
        self._last_inference: dict[str, InferenceResult] = {}
        self._max_time_s = max((r.exited_at_s for r in self._rows), default=SIM_DT)
        self.run_meta = RunMeta(
            run_id=self.run_id,
            seed=0,
            scenario=f"{self.config.name} (MES Log)",
            station_count=len(self.config.station_ids),
            instrumented_count=len(self.config.instrumented_stations),
            started_at_unix=time.time(),
            edges=self.config.edges,
            source_info=SourceInfo(
                source_id="mes_historian",
                kind="mes_historian",
                label=f"MES Historian ({self._csv_path.name})",
                description="Zero-SimPy historical MES event-log playback",
                supports_control=False,
                topology_type=self.config.topology_type,  # type: ignore[arg-type]
            ),
        )

    def _advance_tick(self) -> Snapshot:
        self.tick += 1
        self.seq += 1
        t = self.tick * SIM_DT
        t_prev = (self.tick - 1) * SIM_DT

        # Emit completed UnitEvents in chronological exit order
        pending_events: list[_MESRow] = []
        for sid in self.config.station_ids:
            srows = self._rows_by_station[sid]
            idx = self._last_completed_idx[sid]
            while idx < len(srows) and srows[idx].exited_at_s <= t:
                r = srows[idx]
                ct = max(0.01, r.exited_at_s - r.entered_at_s)
                st = self._stations[sid]
                st.units_completed += 1
                if sid in self.config.instrumented_stations:
                    st.last_cycle_time_s = ct
                    self._recent_cycles[sid].append(ct)
                    self._spc_history[sid].append(ct)
                pending_events.append(r)
                idx += 1
            self._last_completed_idx[sid] = idx

        pending_events.sort(key=lambda r: (r.exited_at_s, r.unit_id))
        for r in pending_events:
            self.events.append(
                UnitEvent(
                    unit_id=r.unit_id,
                    variant=r.variant,
                    station_id=r.station_id,
                    zone=r.zone,
                    entered_at=r.entered_at_s,
                    exited_at=r.exited_at_s,
                    cycle_time_s=max(0.01, r.exited_at_s - r.entered_at_s),
                    transfer_delay_s=4.0,
                    state_at_exit=StationState.WORKING,
                )
            )

        # Update station states + queue depth estimates at timestamp t
        for sid in self.config.station_ids:
            st = self._stations[sid]
            working_now = any(
                r.entered_at_s <= t < r.exited_at_s for r in self._rows_by_station[sid]
            )
            preds = self.config.predecessors_of.get(sid, [])
            waiting_count = 0
            if preds:
                for p in preds:
                    for r in self._rows_by_station[p]:
                        if r.exited_at_s <= t and not any(
                            dr.unit_id == r.unit_id and dr.entered_at_s <= t
                            for dr in self._rows_by_station[sid]
                        ):
                            waiting_count += 1
            cap = self.config.buffer_capacity_of[sid]
            st.in_buf.items = list(range(min(cap, waiting_count)))

            if working_now:
                new_state = StationState.WORKING
            elif waiting_count >= cap:
                new_state = StationState.BLOCKED
            elif self.tick > 1:
                new_state = StationState.STARVED
            else:
                new_state = StationState.IDLE

            st.time_in_state[new_state] += SIM_DT
            if new_state.is_active:
                if st.active_period_start is None:
                    st.active_period_start = t_prev
            elif st.active_period_start is not None:
                st.active_periods.append((st.active_period_start, t))
                st.active_period_start = None
            st.state = new_state

        # Harmonic extension inference for dark stations
        observed, prior = self._observed_and_prior()
        inf_results = harmonic_extension(
            self.config.station_ids,
            self.config.dark_stations,
            observed,
            prior,
            edges=self.config.structural_edges,
            **self.config.sensor_gap_weights,
        )
        self._last_inference = {r.station_id: r for r in inf_results}
        inferred_ct = {sid: r.value for sid, r in self._last_inference.items()}

        self._feature_extractor.sample_tick(self._stations, inferred_cycle_times=inferred_ct)
        if self.tick % self._ticks_per_risk_score == 0:
            self._update_spc()
            if self._risk_scorer is not None:
                self._update_risk_scores()

        station_snaps = [self._station_snapshot(sid, t) for sid in self.config.station_ids]
        views = [StationView.from_station(self._stations[sid]) for sid in self.config.station_ids]
        bottleneck: BottleneckVerdict = diagnose(views)
        sink_id = self.config.topo_order[-1]
        sink_completed = self._stations[sink_id].units_completed
        throughput_uph = (sink_completed * 3600.0 / t) if t > 0 else 0.0

        return Snapshot(
            run_id=self.run_id,
            tick=self.tick,
            seq=self.seq,
            sim_time_s=t,
            real_time_factor=self._speed,
            tick_compute_ms=0.5,
            lag_s=0.0,
            status="running",
            stations=station_snaps,
            bottleneck=bottleneck,
            predicted_bottleneck=None,
            line_throughput_uph=throughput_uph,
            wip=sum(len(self._stations[s].in_buf.items) for s in self.config.station_ids),
        )

    def _observed_and_prior(self) -> tuple[dict[str, float], dict[str, float]]:
        observed: dict[str, float] = {}
        prior: dict[str, float] = {}
        for sid in self.config.station_ids:
            base = self.config.base_cycle_time_of[sid]
            if sid in self.config.instrumented_stations:
                hist = self._recent_cycles[sid]
                observed[sid] = (sum(hist) / len(hist)) if hist else base
            else:
                prior[sid] = base
        return observed, prior

    def _update_spc(self) -> None:
        for sid in self.config.station_ids:
            if sid not in self.config.instrumented_stations:
                self._spc_cache[sid] = SpcSummary(established=False)
                continue
            chart = control_chart(sid, list(self._spc_history[sid]))
            self._spc_cache[sid] = SpcSummary(
                established=chart.established,
                in_control=chart.in_control,
                center=round(chart.center, 3),
                sigma_hat=round(chart.sigma_hat, 3),
                ucl=round(chart.ucl, 3),
                lcl=round(chart.lcl, 3),
                mr_bar=round(chart.mr_bar, 3),
                mr_ucl=round(chart.mr_ucl, 3),
                recent_violations=[v.rule for v in chart.violations[-4:]],
            )

    def _update_risk_scores(self) -> None:
        assert self._risk_scorer is not None
        for i, sid in enumerate(self.config.topo_order):
            preds = self.config.predecessors_of.get(sid) or (
                [self.config.topo_order[i - 1]] if i > 0 else []
            )
            upstream = preds[0] if preds else None
            is_dark = sid in self.config.dark_stations
            inf = self._last_inference.get(sid) if is_dark else None
            inferred_ct = (
                inf.value
                if inf is not None
                else (self.config.base_cycle_time_of[sid] if is_dark else None)
            )
            feats = self._feature_extractor.features_for(
                sid,
                self._stations[sid],
                upstream,
                inferred_cycle_time_s=inferred_ct,
                upstream_station_ids=preds,
            )
            if is_dark:
                share = inf.sensor_share if inf is not None else 0.0
                tagged, drivers = self._risk_scorer.score(
                    feats,
                    source=ValueSource.INFERRED,
                    confidence=share,
                    sensor_share=share,
                )
            else:
                tagged, drivers = self._risk_scorer.score(feats)
            self._feature_extractor.update_risk_ewma(sid, tagged.value)
            self._risk_cache[sid] = (tagged, drivers, self.tick)

    def _station_snapshot(self, sid: str, sim_time_s: float) -> StationSnapshot:
        st = self._stations[sid]
        instrumented = sid in self.config.instrumented_stations
        if instrumented:
            has_val = st.last_cycle_time_s is not None
            cycle_time = TaggedValue(
                value=st.last_cycle_time_s,
                source=ValueSource.OBSERVED,
                missingness=Missingness.PRESENT if has_val else Missingness.MISSING,
                confidence=1.0,
                staleness_s=0.0,
            )
        else:
            inf = self._last_inference.get(sid)
            if inf is not None:
                cycle_time = TaggedValue(
                    value=inf.value,
                    source=ValueSource.INFERRED,
                    missingness=Missingness.PRESENT,
                    confidence=inf.sensor_share,
                    staleness_s=0.0,
                    sensor_share=inf.sensor_share,
                )
            else:
                cycle_time = TaggedValue(
                    value=None,
                    source=ValueSource.OBSERVED,
                    missingness=Missingness.MISSING,
                    confidence=0.0,
                    staleness_s=sim_time_s,
                )

        total_time = sum(st.time_in_state.values())
        throughput = (3600.0 / st.last_cycle_time_s) if st.last_cycle_time_s else 0.0
        cached = self._risk_cache.get(sid)
        return StationSnapshot(
            station_id=sid,
            zone=self.config.zone_of[sid],
            instrumented=instrumented,
            state=st.state,
            queue_depth=len(st.in_buf.items),
            buffer_capacity=self.config.buffer_capacity_of[sid],
            cycle_time_s=cycle_time,
            throughput_uph=throughput,
            units_completed=st.units_completed,
            defect_risk=cached[0] if cached else None,
            risk_drivers=cached[1] if cached else [],
            risk_updated_tick=cached[2] if cached else None,
            time_in_state=(
                {s: v / total_time for s, v in st.time_in_state.items()} if total_time else {}
            ),
            active_period_elapsed_s=(
                max(0.0, sim_time_s - st.active_period_start)
                if st.active_period_start is not None
                else None
            ),
            spc=self._spc_cache.get(sid),
        )

    def sensor_placement_ranking(self, budget: int) -> list[str]:
        observed, prior = self._observed_and_prior()
        return greedy_sensor_placement(
            self.config.station_ids,
            self.config.dark_stations,
            observed,
            prior,
            budget,
            weights=self.config.sensor_gap_weights,
            edges=self.config.structural_edges,
        )

    def spc_detail(self, station_id: str) -> dict:
        if station_id not in self._stations:
            raise KeyError(station_id)
        instrumented = station_id in self.config.instrumented_stations
        values = list(self._spc_history[station_id]) if instrumented else []
        chart = control_chart(station_id, values) if instrumented else None
        return {
            "station_id": station_id,
            "instrumented": instrumented,
            "values": [round(v, 3) for v in values],
            "chart": (
                {
                    "established": chart.established,
                    "in_control": chart.in_control,
                    "center": round(chart.center, 3),
                    "sigma_hat": round(chart.sigma_hat, 3),
                    "ucl": round(chart.ucl, 3),
                    "lcl": round(chart.lcl, 3),
                    "mr_bar": round(chart.mr_bar, 3),
                    "mr_ucl": round(chart.mr_ucl, 3),
                    "violations": [
                        {"rule": v.rule, "index": v.index, "detail": v.detail}
                        for v in chart.violations
                    ],
                }
                if chart is not None
                else None
            ),
        }

    def all_spc_summaries(self) -> dict[str, dict]:
        return {
            sid: self._spc_cache.get(sid, SpcSummary(established=False)).model_dump()
            for sid in self.config.station_ids
        }

    async def frames(self) -> AsyncIterator[Snapshot]:
        while not self._closed:
            if self.tick * SIM_DT >= self._max_time_s:
                if self._loop:
                    self._reset_state()
                else:
                    return
            yield self._advance_tick()
            if self._real_dt > 0.0:
                await asyncio.sleep(self._real_dt / self._speed)

    async def close(self) -> None:
        self._closed = True


__all__ = ["MESEventLogSource"]
