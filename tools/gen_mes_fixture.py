"""Generate a deterministic MES historian CSV shift log (`fixtures/mes_shift_log.csv`)
from `scenarios/line30.yaml` with a progressive tool-wear drift on S17 after t=2000s.
"""

from __future__ import annotations

import csv
from pathlib import Path

import simpy

from twin.sim.line import Line, LineConfig

ROOT = Path(__file__).resolve().parents[1]
SCENARIO = ROOT / "scenarios" / "line30.yaml"
OUT_CSV = ROOT / "fixtures" / "mes_shift_log.csv"


def main() -> None:
    cfg = LineConfig.from_yaml(SCENARIO)
    env = simpy.Environment()
    line = Line(env, cfg)

    # First 2000s nominal, then inject S17 degradation for SPC / bottleneck shift
    env.run(until=2000.0)
    line.set_cycle_time_multiplier("S17", 1.45)
    env.run(until=5500.0)

    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    kept_events = [ev for ev in line.events if ev.unit_id < 250]
    with OUT_CSV.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "unit_id",
                "variant",
                "station_id",
                "zone",
                "entered_at_s",
                "exited_at_s",
                "defect_flag",
            ]
        )
        for ev in kept_events:
            is_s17_anom = ev.station_id == "S17" and ev.exited_at >= 2000.0
            defect = 1 if (is_s17_anom and ev.cycle_time_s > 95.0) else 0
            writer.writerow(
                [
                    ev.unit_id,
                    ev.variant,
                    ev.station_id,
                    ev.zone.value,
                    f"{ev.entered_at:.3f}",
                    f"{ev.exited_at:.3f}",
                    defect,
                ]
            )
    print(f"Wrote {len(kept_events)} MES rows to {OUT_CSV}")


if __name__ == "__main__":
    main()
