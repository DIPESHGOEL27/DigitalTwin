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
