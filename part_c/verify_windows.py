"""Part C, step 3: check raw telemetry readings and their 2 Hz cadence.

Usage:
    python part_c/verify_windows.py                  (part_c/output/combined.csv)
    python part_c/verify_windows.py FILE [FILE ...]

Column names are mapped in make_plots.py.
Exits with code 1 if any file fails.
"""
import argparse
import sys
from pathlib import Path

import make_plots as plots

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
TARGET_HZ = 2.0
MAX_GAP_SECONDS = 0.75
RANGES = {         # Allowed (low, high) for each value.
    "height": (0, 300),
    "battery": (0, 100),
    "pitch": (-90, 90),
    "roll": (-180, 180),
    "yaw": (-180, 180),
}
SIMULATED = {"flight_11", "flight_12"}  # Made by simulate_sample(), not flown.
# ---------------------------------------------------------------------------


def verify(path):
    """Check each continuous recording run independently for the target cadence."""
    data = plots.load(path)
    failures, warnings = [], []

    # Earlier versions added an empty shutdown marker to flush Spark windows.
    # It has no sensor readings and is not a real sample; ignore it for cadence.
    empty_markers = data[list(plots.VALUES)].isna().all(axis=1)
    marker_count = int(empty_markers.sum())
    if marker_count:
        data = data.loc[~empty_markers].copy()
        warnings.append(f"ignored {marker_count} empty shutdown marker(s) from an older run")
    if data.empty:
        return 0, 0.0, 0, ["no sensor readings to verify"], []

    duplicates = int(data["seconds"].duplicated().sum())
    if duplicates:
        failures.append(f"{duplicates} duplicate reading timestamp(s)")

    # A long pause means these rows came from separate flights/test runs. Do
    # not count the downtime between runs against the 2 Hz sampling rate.
    intervals = data["seconds"].diff()
    run_ids = intervals.gt(MAX_GAP_SECONDS).cumsum()
    rates = []
    for _, run in data.groupby(run_ids, sort=False):
        if len(run) < 2:
            warnings.append("one recording run has fewer than two readings")
            continue
        run_intervals = run["seconds"].diff().dropna()
        if (run_intervals <= 0).any():
            failures.append("reading timestamps are not strictly increasing within a run")
            continue
        elapsed = run["seconds"].iloc[-1] - run["seconds"].iloc[0]
        rate = (len(run) - 1) / elapsed if elapsed > 0 else 0.0
        rates.append(rate)
        if rate < TARGET_HZ * 0.9:
            failures.append(f"observed {rate:.2f} readings/s in a recording run; expected about {TARGET_HZ:g}")

    observed = sum(len(run) - 1 for _, run in data.groupby(run_ids, sort=False) if len(run) > 1)
    elapsed = sum(
        run["seconds"].iloc[-1] - run["seconds"].iloc[0]
        for _, run in data.groupby(run_ids, sort=False) if len(run) > 1
    )
    rate = observed / elapsed if elapsed > 0 else 0.0
    if not rates:
        failures.append("at least one run needs two timestamped readings to check 2 Hz")

    for key, (low, high) in RANGES.items():
        values = data[key].dropna()
        bad = values[(values < low) | (values > high)]
        if len(bad):
            failures.append(f"{len(bad)} {key} value(s) outside {low} to {high} "
                            f"(found {bad.min():g} to {bad.max():g})")
        if values.empty:
            failures.append(f"no {key} values at all")
        elif len(values) < len(data):
            warnings.append(f"{len(data) - len(values)} of {len(data)} {key} readings missing")
    return len(data), rate, len(rates), failures, warnings


def main():
    parser = argparse.ArgumentParser(description="Verify raw telemetry readings.")
    parser.add_argument("files", nargs="*", type=Path, help=f"default: {plots.DEFAULT_INPUT}")
    files = parser.parse_args().files or [plots.DEFAULT_INPUT]

    counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    simulated = []
    print(f"Verification (raw readings, target {TARGET_HZ:g} Hz)")
    for path in files:
        tag = ""
        if path.stem in SIMULATED:
            simulated.append(path.stem)
            tag = " [SIMULATED]"
        try:
            rows, rate, runs, failures, warnings = verify(path)
            size = f"{rows} readings across {runs} run(s), {rate:.2f} Hz"
        except (OSError, ValueError) as error:
            size, failures, warnings = "not checked", [str(error)], []
        status = "FAIL" if failures else "WARN" if warnings else "PASS"
        counts[status] += 1
        print(f"{status}  {path.name}{tag}: {size}")
        for message in failures:
            print(f"      FAIL: {message}")
        for message in warnings:
            print(f"      warn: {message}")

    print("\nSUMMARY: " + ", ".join(f"{n} {name}" for name, n in counts.items()))
    if simulated:
        print(f"Simulated, not real flights: {', '.join(simulated)}")
    sys.exit(1 if counts["FAIL"] else 0)


if __name__ == "__main__":
    main()
