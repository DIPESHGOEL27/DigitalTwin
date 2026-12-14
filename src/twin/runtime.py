"""Unified runtime source manager (`TwinRuntimeManager`) for live SimPy
simulations and zero-SimPy MES historian replay sources.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from pathlib import Path

from twin.contracts import ControlCommand, RunMeta, SourceInfo
from twin.replay.mes_adapter import MESEventLogSource
from twin.sim.engine import ConflationBus, Engine

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DAG_SCENARIO = ROOT / "scenarios" / "line_dag_biw.yaml"
DEFAULT_MES_CSV = ROOT / "fixtures" / "mes_shift_log.csv"
DEFAULT_MES_SCENARIO = ROOT / "scenarios" / "line30.yaml"


class ReadOnlySourceError(RuntimeError):
    """Raised when a control command targets a read-only telemetry source."""


@dataclass
class _MESLineProxy:
    events: list


class TwinRuntimeManager:
    """Manages the active telemetry source behind one shared `ConflationBus`."""

    def __init__(
        self,
        base_scenario_path: Path | str,
        *,
        seed: int | None = None,
        dag_scenario_path: Path | str = DEFAULT_DAG_SCENARIO,
        mes_csv_path: Path | str = DEFAULT_MES_CSV,
        mes_scenario_path: Path | str = DEFAULT_MES_SCENARIO,
    ) -> None:
        self._base_scenario_path = Path(base_scenario_path)
        self._seed = seed
        self._dag_scenario_path = Path(dag_scenario_path)
        self._mes_csv_path = Path(mes_csv_path)
        self._mes_scenario_path = Path(mes_scenario_path)

        self.bus = ConflationBus()
        self.active_source_id: str = "simpy_line30"
        self._engine: Engine | None = Engine(self._base_scenario_path, seed=self._seed)
        self._engine.bus = self.bus
        self._mes_source: MESEventLogSource | None = None
        self._task: asyncio.Task[None] | None = None
        self._switch_lock = asyncio.Lock()

    def list_sources(self) -> list[SourceInfo]:
        sources: list[SourceInfo] = [
            SourceInfo(
                source_id="simpy_line30",
                kind="simpy",
                label="SimPy Live — 30-Station Serial",
                description="Interactive 30-station serial vehicle assembly simulation",
                supports_control=True,
                topology_type="serial",
            )
        ]
        if self._dag_scenario_path.exists():
            sources.append(
                SourceInfo(
                    source_id="simpy_biw_dag",
                    kind="simpy",
                    label="SimPy Live — 16-Station BIW DAG",
                    description=(
                        "Body-in-White + Paint + Final Trim DAG with parallel lanes and rework"
                    ),
                    supports_control=True,
                    topology_type="dag",
                )
            )
        if self._mes_csv_path.exists():
            sources.append(
                SourceInfo(
                    source_id="mes_historian_replay",
                    kind="mes_historian",
                    label="MES Historian Log (Shift CSV)",
                    description="Zero-SimPy historical MES event-log playback (read-only)",
                    supports_control=False,
                    topology_type="serial",
                )
            )
        return sources

    @property
    def active_runner(self) -> Engine | MESEventLogSource:
        if self._engine is not None:
            return self._engine
        assert self._mes_source is not None
        return self._mes_source

    @property
    def line(self):
        if self._engine is not None:
            return self._engine.line
        assert self._mes_source is not None
        return _MESLineProxy(events=self._mes_source.events)

    @property
    def config(self):
        return self.active_runner.config

    @property
    def _risk_scorer(self):
        return self.active_runner._risk_scorer

    @property
    def run_meta(self) -> RunMeta | None:
        return self.active_runner.run_meta

    @property
    def run_id(self) -> str:
        return self.active_runner.run_id

    @property
    def tick(self) -> int:
        return self.active_runner.tick

    @property
    def supports_control(self) -> bool:
        meta = self.run_meta
        if meta and meta.source_info is not None:
            return meta.source_info.supports_control
        return self._engine is not None

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        if self._engine is not None:
            self._task = asyncio.create_task(self._engine.run())
        elif self._mes_source is not None:
            self._task = asyncio.create_task(self._pump_mes(self._mes_source))

    async def stop(self) -> None:
        if self._engine is not None:
            self._engine.stop()
        if self._mes_source is not None:
            await self._mes_source.close()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _pump_mes(self, source: MESEventLogSource) -> None:
        async for snap in source.frames():
            await self.bus.publish(snap)

    async def switch_source(self, source_id: str) -> SourceInfo:
        available = {s.source_id: s for s in self.list_sources()}
        if source_id not in available:
            raise KeyError(source_id)

        async with self._switch_lock:
            await self.stop()
            await self.bus.reset_generation()
            self._engine = None
            self._mes_source = None

            if source_id == "simpy_line30":
                eng = Engine(self._base_scenario_path, seed=self._seed)
                eng.bus = self.bus
                self._engine = eng
                self._task = asyncio.create_task(eng.run())
            elif source_id == "simpy_biw_dag":
                eng = Engine(self._dag_scenario_path, seed=self._seed)
                eng.bus = self.bus
                self._engine = eng
                self._task = asyncio.create_task(eng.run())
            elif source_id == "mes_historian_replay":
                mes = MESEventLogSource(
                    self._mes_csv_path, self._mes_scenario_path, loop=True, speed=1.0
                )
                self._mes_source = mes
                self._task = asyncio.create_task(self._pump_mes(mes))

            self.active_source_id = source_id
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.bus.wait_for_next(-1), timeout=2.0)
            return available[source_id]

    async def put_control(self, cmd: ControlCommand) -> int:
        if not self.supports_control or self._engine is None:
            raise ReadOnlySourceError(
                f"source {self.active_source_id!r} is read-only and does not accept control"
            )
        if cmd.station_id not in self._engine.config.station_ids:
            raise KeyError(cmd.station_id)
        await self._engine.control_queue.put(cmd)
        return self._engine.tick + 1

    def request_restart(self) -> None:
        if self._engine is not None:
            self._engine.request_restart()
        elif self._mes_source is not None:
            self._mes_source._reset_state()

    def sensor_placement_ranking(self, budget: int) -> list[str]:
        return self.active_runner.sensor_placement_ranking(budget)

    def spc_detail(self, station_id: str) -> dict:
        return self.active_runner.spc_detail(station_id)

    def all_spc_summaries(self) -> dict[str, dict]:
        return self.active_runner.all_spc_summaries()


__all__ = ["ReadOnlySourceError", "TwinRuntimeManager"]
