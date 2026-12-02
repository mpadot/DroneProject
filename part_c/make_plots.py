"""Part C, step 2: make the five PNG plots from the Spark window averages.

Usage:
    python part_c/make_plots.py                  (part_c/output/combined.csv)
    python part_c/make_plots.py FILE [FILE ...]

Plots are saved in part_c/output/plots/<file name>/.
"""
import argparse
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# CONFIG: column names written by spark_streaming.py.
# ---------------------------------------------------------------------------
COLUMNS = {
    "time": "start_time",  # Window start
    "end": "end_time",     # Window end (None if absent)
    "height": "avg_height",
    "battery": "avg_battery",
    "pitch": "avg_pitch",
    "roll": "avg_roll",
    "yaw": "avg_yaw",
}
WINDOW_SECONDS = None  # Spark output is already windowed. Raw logs: e.g. 2.
TIME_UNIT = "s"        # Only used if times are numbers (the producer uses epoch
                       # seconds). Spark writes text timestamps, so it is unused.
MISSING_VALUE = 999.9  # Sensor "no reading" code.
# ---------------------------------------------------------------------------

ROOT = Path(__file__).resolve().parent
DEFAULT_INPUT = ROOT / "output" / "combined.csv"
PLOTS = ROOT / "output" / "plots"
BLUE, INK, GRID = "#257de0", "#191919", "#e7e7e7"
VALUES = ("height", "battery", "pitch", "roll", "yaw")
PLOT_SPECS = [  # (key, title, y-axis label)
    ("height", "Average height", "Average height (cm)"),
    ("battery", "Average battery", "Average battery (%)"),
    ("pitch", "Average pitch", "Average pitch (degrees)"),
    ("roll", "Average roll", "Average roll (degrees)"),
    ("yaw", "Average yaw", "Average yaw (degrees)"),
]


def parse_times(values):
    if pd.api.types.is_numeric_dtype(values):
        return pd.to_datetime(values, unit=TIME_UNIT, utc=True, errors="coerce")
    return pd.to_datetime(values, utc=True, format="ISO8601", errors="coerce")


def load(path):
    raw = pd.read_csv(path)
    wanted = {key: name for key, name in COLUMNS.items() if name is not None}
    absent = sorted({name for name in wanted.values() if name not in raw.columns})
    if absent:
        raise ValueError(f"missing column(s) {absent}; found {list(raw.columns)}")
    if raw.empty:
        raise ValueError("no rows")

    data = pd.DataFrame(index=raw.index)
    for key in VALUES:
        values = pd.to_numeric(raw[wanted[key]], errors="coerce")
        data[key] = values.mask(np.isclose(values, MISSING_VALUE))
    for key in ("time", "end"):
        if key in wanted:
            data[key] = parse_times(raw[wanted[key]])
            if data[key].isna().any():
                raise ValueError(f"{data[key].isna().sum()} unreadable {wanted[key]} value(s)")
    data["seconds"] = (data["time"] - data["time"].min()).dt.total_seconds()
    return data.sort_values("seconds", kind="stable").reset_index(drop=True)


def windowed(data, key):
    """Return (window start times, values); NaN where a window has no reading."""
    if WINDOW_SECONDS is None:
        return data["time"], data[key]
    window = (data["seconds"] // WINDOW_SECONDS).astype(int)
    values = data[key].groupby(window).mean().reindex(range(window.max() + 1))
    starts = data["time"].min() + pd.to_timedelta(values.index * WINDOW_SECONDS, unit="s")
    return starts, values


def plot(data, key, title, ylabel, number, name, folder):
    fig, ax = plt.subplots(figsize=(10, 5.5), constrained_layout=True)
    x, y = windowed(data, key)
    ax.plot(x, y, color=BLUE, linewidth=2, marker="o", markersize=8)
    ax.set_title(f"{title}: {name}", color=INK, fontsize=14, loc="left")
    ax.set_xlabel("Window start time (UTC)", color=INK)
    ax.set_ylabel(ylabel, color=INK)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S", tz="UTC"))
    ax.grid(True, color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    if key == "height":
        ax.set_ylim(bottom=0)
    elif key == "battery":
        ax.set_ylim(0, 100)

    notes = [f"{len(y)} windows" if WINDOW_SECONDS is None else f"{WINDOW_SECONDS} s windows"]
    empty = int(y.isna().sum())
    if empty:
        notes.append(f"{empty} with no value")
    ax.annotate(", ".join(notes), (1, 1.015), xycoords="axes fraction",
                ha="right", va="bottom", fontsize=9, color=INK)
    fig.savefig(folder / f"{number}_avg_{key}.png", dpi=150)
    plt.close(fig)


def make_plots(path):
    data = load(path)
    folder = PLOTS / path.stem
    folder.mkdir(parents=True, exist_ok=True)
    for number, (key, title, ylabel) in enumerate(PLOT_SPECS, start=1):
        plot(data, key, title, ylabel, number, path.stem, folder)
    print(f"{path.name}: {len(data)} rows, 5 plots saved to {folder}")


def main():
    parser = argparse.ArgumentParser(description="Make the Part C plots.")
    parser.add_argument("files", nargs="*", type=Path, help=f"default: {DEFAULT_INPUT}")
    files = parser.parse_args().files or [DEFAULT_INPUT]
    failed = False
    for path in files:
        try:
            make_plots(path)
        except (OSError, ValueError) as error:
            failed = True
            print(f"ERROR: {path.name}: {error}", file=sys.stderr)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
