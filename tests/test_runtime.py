from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from twin.contracts import ControlCommand
from twin.runtime import ReadOnlySourceError, TwinRuntimeManager

ROOT = Path(__file__).resolve().parents[1]
SCENARIO_30 = ROOT / "scenarios" / "line30.yaml"


@pytest.mark.asyncio
async def test_runtime_manager_switches_between_serial_dag_and_mes_cleanly() -> None:
    rt = TwinRuntimeManager(SCENARIO_30, seed=1)
    try:
        sources = {s.source_id: s for s in rt.list_sources()}
        assert {"simpy_line30", "simpy_biw_dag", "mes_historian_replay"} <= set(sources)
        assert rt.active_source_id == "simpy_line30"
        assert rt.supports_control is True

        await rt.start()
        snap1 = await asyncio.wait_for(rt.bus.wait_for_next(-1), timeout=3.0)
        assert len(snap1.stations) == 30
        gen_before = rt.bus.generation

        # Control works on live SimPy source
        ack_tick = await rt.put_control(ControlCommand(station_id="S05", cycle_time_multiplier=2.0))
        assert ack_tick >= 1

        # Switch to 16-station BIW DAG
        info_dag = await rt.switch_source("simpy_biw_dag")
        assert info_dag.topology_type == "dag"
        assert rt.active_source_id == "simpy_biw_dag"
        assert rt.bus.generation > gen_before

        snap_dag = await asyncio.wait_for(
            rt.bus.wait_for_next(999999, last_generation=gen_before), timeout=3.0
        )
        assert len(snap_dag.stations) == 16
        assert rt.run_meta is not None
        assert len(rt.run_meta.edges) == 17

        # Switch to read-only MES historian replay
        gen_dag = rt.bus.generation
        info_mes = await rt.switch_source("mes_historian_replay")
        assert info_mes.supports_control is False
        assert rt.supports_control is False
        assert rt.bus.generation > gen_dag

        with pytest.raises(ReadOnlySourceError):
            await rt.put_control(ControlCommand(station_id="S01", cycle_time_multiplier=2.0))

        with pytest.raises(KeyError):
            await rt.switch_source("nonexistent_source")

        spc = rt.spc_detail("S01")
        assert spc["station_id"] == "S01"
        assert "S01" in rt.all_spc_summaries()
        picks = rt.sensor_placement_ranking(2)
        assert len(picks) == 2
    finally:
        await rt.stop()
