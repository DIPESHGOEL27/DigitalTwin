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


def test_parallel_lanes_prevent_anyof_double_dispatch_and_boost_throughput(
    tmp_path: Path,
) -> None:
    cfg_path = tmp_path / "parallel.yaml"
    cfg_path.write_text(
        """
name: parallel_test
seed: 42
stations:
  - { id: A1, zone: body, base_cycle_time_s: 40.0, cv: 0.05, buffer_capacity: 4 }
  - { id: B1, zone: paint, base_cycle_time_s: 80.0, cv: 0.05, buffer_capacity: 2 }
  - { id: B2, zone: paint, base_cycle_time_s: 80.0, cv: 0.05, buffer_capacity: 2 }
  - { id: C1, zone: final, base_cycle_time_s: 40.0, cv: 0.05, buffer_capacity: 4 }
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

    b_total = line.stations["B1"].units_completed + line.stations["B2"].units_completed
    assert line.stations["B1"].units_completed > 5
    assert line.stations["B2"].units_completed > 5
    assert abs(b_total - line.stations["C1"].units_completed) <= 6


def test_bounded_rework_loop_never_deadlocks_even_at_high_rework_probability(
    tmp_path: Path,
) -> None:
    cfg_path = tmp_path / "rework.yaml"
    cfg_path.write_text(
        """
name: rework_test
seed: 99
stations:
  - { id: S1, zone: body, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2 }
  - { id: Q1, zone: final, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2 }
  - { id: R1, zone: final, base_cycle_time_s: 25.0, cv: 0.05, buffer_capacity: 2 }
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


def test_forward_cycle_raises_value_error(tmp_path: Path) -> None:
    cfg_path = tmp_path / "cycle.yaml"
    cfg_path.write_text(
        """
name: cycle_test
seed: 1
stations:
  - { id: A, zone: body, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
  - { id: B, zone: body, base_cycle_time_s: 20.0, cv: 0.05, buffer_capacity: 2, instrumented: true }
edges:
  - { src: A, dst: B, kind: serial }
  - { src: B, dst: A, kind: serial }
variants:
  - { id: sedan, weight: 1.0, zone_multipliers: { body: 1.0, paint: 1.0, final: 1.0 } }
bottleneck: { station_id: A, cycle_time_multiplier: 1.0 }
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="cycle"):
        LineConfig.from_yaml(cfg_path)


async def test_dag_biw_scenario_runs_end_to_end_with_inferred_dark_stations() -> None:
    import asyncio

    from twin.contracts import ValueSource
    from twin.sim.engine import Engine

    engine = Engine(DAG_YAML, seed=1)
    assert engine.run_meta is not None
    assert len(engine.run_meta.edges) == 17
    assert engine.run_meta.station_count == 16

    task = asyncio.create_task(engine.run())
    try:
        await asyncio.sleep(2.2)
    finally:
        engine.stop()
        await asyncio.wait_for(task, timeout=2.0)

    snap = engine.bus.latest
    assert snap is not None
    by_id = {s.station_id: s for s in snap.stations}
    for dark_sid in engine.config.dark_stations:
        assert by_id[dark_sid].cycle_time_s.source == ValueSource.INFERRED
        assert by_id[dark_sid].defect_risk is not None
        assert by_id[dark_sid].defect_risk.source == ValueSource.INFERRED
    assert snap.bottleneck.station_id in set(engine.config.station_ids)
