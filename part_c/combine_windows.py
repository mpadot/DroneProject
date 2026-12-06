"""Part C, step 1: combine Spark's raw reading CSV part files into one sorted CSV.

Usage:
    python part_c/combine_windows.py SPARK_OUTPUT_FOLDER [--time-column NAME]

Rows are never dropped or changed here, so verification sees Spark's real output.
"""
import argparse
import json
import sys
from pathlib import Path

import pandas as pd

TIME_COLUMNS = ["timestamp", "start_time", "window_start", "window.start", "start", "window_start_time", "window_time"]
DEFAULT_OUTPUT = Path(__file__).resolve().parent / "output" / "combined.csv"


def committed_names(folder):
    """File names Spark committed, or None if there is no streaming metadata.

    After a crash, uncommitted files can remain in the folder and would add
    duplicate rows.
    """
    metadata = folder / "_spark_metadata"
    if not metadata.is_dir():
        return None
    names = set()
    for log in metadata.iterdir():
        if log.name.startswith(".") or not log.is_file():
            continue
        for line in log.read_text(encoding="utf-8").splitlines():
            if line.startswith("{"):
                names.add(json.loads(line)["path"].rsplit("/", 1)[-1])
    return names


def find_part_files(folder):
    files = [
        path for path in sorted(folder.rglob("part-*.csv"))
        if not any(p.startswith(("_", ".")) for p in path.relative_to(folder).parts)
        and path.stat().st_size > 0
    ]
    committed = committed_names(folder)
    if committed is not None:
        skipped = [p for p in files if p.name not in committed]
        if skipped:
            print(f"Skipping {len(skipped)} uncommitted file(s).")
        files = [p for p in files if p.name in committed]
    return files


def combine(folder, time_column=None):
    if not folder.is_dir():
        raise ValueError(f"Folder not found: {folder}")
    files = find_part_files(folder)
    if not files:
        raise ValueError(f"No non-empty part-*.csv files in {folder}")

    frames = []
    for path in files:
        # Read as text so values are written back exactly as Spark wrote them.
        frame = pd.read_csv(path, dtype=str, keep_default_na=False)
        if frames and set(frame.columns) != set(frames[0].columns):
            raise ValueError(
                f"{path.name} has different columns: {list(frame.columns)}; "
                f"expected {list(frames[0].columns)}. Did Spark write headers?"
            )
        frames.append(frame)
    data = pd.concat(frames, ignore_index=True)
    if data.empty:
        raise ValueError("The Spark files contain headers but no rows.")

    if time_column is None:
        time_column = next((c for c in TIME_COLUMNS if c in data.columns), None)
    if time_column not in data.columns:
        raise ValueError(
            f"No timestamp column found in {list(data.columns)}. "
            "Use --time-column, and check that Spark wrote headers."
        )

    # Epoch numbers or timestamps; UTC makes mixed offsets sort correctly.
    times = pd.to_numeric(data[time_column], errors="coerce")
    if times.isna().any():
        times = pd.to_datetime(data[time_column], utc=True, format="ISO8601", errors="coerce")
    if times.isna().any():
        raise ValueError(f"{times.isna().sum()} row(s) have an unreadable {time_column}.")
    order = times.sort_values(kind="stable").index
    return data.loc[order].reset_index(drop=True), len(files), time_column


def main():
    parser = argparse.ArgumentParser(description="Combine Spark telemetry CSVs.")
    parser.add_argument("folder", type=Path, help="Spark output folder")
    parser.add_argument("--time-column", help="timestamp column (default: detect)")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    try:
        data, count, time_column = combine(args.folder, args.time_column)
    except ValueError as error:
        sys.exit(f"ERROR: {error}")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    data.to_csv(args.output, index=False)
    print(f"Combined {count} file(s), {len(data)} row(s), sorted by {time_column}.")
    print(f"Columns: {', '.join(data.columns)}")
    print(f"Saved to {args.output}")


if __name__ == "__main__":
    main()
