"""Part C, step 3: check that the windowed data looks reasonable.

Usage:
    python part_c/verify_windows.py                  (part_c/output/combined.csv)
    python part_c/verify_windows.py FILE [FILE ...]

Column names and raw/Spark mode come from the config block in make_plots.py.
Exits with code 1 if any file fails.
"""
import argparse
import sys
from pathlib import Path

import make_plots as plots

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
STEP_SECONDS = 10  # spark_streaming.py: 10 s tumbling windows (no slide).
TOLERANCE_SECONDS = 0.001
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
    """Return (row count, window count, failures, warnings)."""
    data = plots.load(path)
    raw_mode = plots.WINDOW_SECONDS is not None
    failures, warnings = [], []

    # Raw logs are grouped into windows here, so duplicates are repeated readings.
    duplicates = int(data["seconds"].duplicated().sum())
    if duplicates:
        what = "timestamp(s)" if raw_mode else "window start(s)"
        failures.append(f"{duplicates} duplicate {what}")

    if raw_mode:
        data["window"] = (data["seconds"] // STEP_SECONDS).astype(int)
    else:
        data["window"] = (data["seconds"] / STEP_SECONDS).round().astype(int)
        offset = (data["seconds"] - data["window"] * STEP_SECONDS).abs()
        misaligned = int((offset > TOLERANCE_SECONDS).sum())
        if misaligned:
            failures.append(f"{misaligned} window start(s) not on a {STEP_SECONDS} s step")
        if "end" in data:
            length = (data["end"] - data["time"]).dt.total_seconds()
            wrong = int(((length - STEP_SECONDS).abs() > TOLERANCE_SECONDS).sum())
            if wrong:
                failures.append(f"{wrong} window(s) not {STEP_SECONDS} s long "
                                f"(found {length.min():g} to {length.max():g} s)")

    present = set(data["window"])
    missing = [n for n in range(max(present) + 1) if n not in present]
    if missing:
        shown = ", ".join(f"{n * STEP_SECONDS:g}s" for n in missing[:5])
        more = ", ..." if len(missing) > 5 else ""
        failures.append(f"{len(missing)} missing window(s) at {shown}{more}")

    for key, (low, high) in RANGES.items():
        values = data[key].dropna()
        bad = values[(values < low) | (values > high)]
        if len(bad):
            failures.append(f"{len(bad)} {key} value(s) outside {low} to {high} "
                            f"(found {bad.min():g} to {bad.max():g})")
        empty = int((data.groupby("window")[key].count() == 0).sum())
        if empty == len(present):
            failures.append(f"no {key} values at all")
        elif empty:
            warnings.append(f"{empty} of {len(present)} windows have no {key}")

    lost = int(data["height"].isna().sum())
    if lost and raw_mode:
        warnings.append(f"{lost} of {len(data)} height readings missing")
    return len(data), len(present), failures, warnings


def main():
    parser = argparse.ArgumentParser(description="Verify the windowed data.")
    parser.add_argument("files", nargs="*", type=Path, help=f"default: {plots.DEFAULT_INPUT}")
    files = parser.parse_args().files or [plots.DEFAULT_INPUT]

    counts = {"PASS": 0, "WARN": 0, "FAIL": 0}
    simulated = []
    print(f"Verification ({STEP_SECONDS} s windows)")
    for path in files:
        tag = ""
        if path.stem in SIMULATED:
            simulated.append(path.stem)
            tag = " [SIMULATED]"
        try:
            rows, windows, failures, warnings = verify(path)
            size = f"{rows} rows, {windows} windows"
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
