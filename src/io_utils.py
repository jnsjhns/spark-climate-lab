# src/io_utils.py
import csv
import io
import os
import shutil
import sys
from datetime import datetime

OUTPUT_DIR = "output"


def to_csv_line(row):
    """Serialize a row as CSV, rounding floating-point values to three decimals."""
    buf = io.StringIO()
    values = [round(v, 3) if isinstance(v, float) else v for v in row]
    csv.writer(buf, lineterminator="").writerow(values)
    return buf.getvalue()

def iter_header(header, lines):
    """Yield a CSV header before the rows in a partition."""
    yield header
    yield from lines

def save_csv(sc, rows, header, name, subdir="", run_tag=""):
    """Write rows as one CSV file with a header under the output directory.

    RDD output is coalesced to one part file, then moved from a temporary
    Spark output directory to its final filename.
    """
    out_dir = os.path.join(OUTPUT_DIR, subdir, run_tag) if run_tag else os.path.join(OUTPUT_DIR, subdir)
    os.makedirs(out_dir, exist_ok=True)
    tmp = os.path.join(out_dir, "_tmp_" + name)
    final = os.path.join(out_dir, name + ".csv")
    shutil.rmtree(tmp, ignore_errors=True)

    if isinstance(rows, list):
        rows = sc.parallelize(rows, 1)

    (rows.map(to_csv_line)
    .coalesce(1)
    .mapPartitions(lambda lines: iter_header(header, lines))
    .saveAsTextFile(tmp))

    shutil.move(os.path.join(tmp, "part-00000"), final)
    shutil.rmtree(tmp, ignore_errors=True)


def write_text(name, lines, subdir="", run_tag=""):
    """Write lines to a text report under the output directory."""
    out_dir = os.path.join(OUTPUT_DIR, subdir, run_tag) if run_tag else os.path.join(OUTPUT_DIR, subdir)
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, name), "w") as fh:
        fh.write("\n".join(lines) + "\n")


def append_runtime(analysis, run_tag, runtime_seconds, cache_mode):
    """Append a runtime row and migrate the earlier four-column CSV schema.

    The cache mode is added to old rows as `MEMORY_AND_DISK`; unexpected
    headers or malformed legacy rows raise an error.
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    path = os.path.join(OUTPUT_DIR, "runtime.csv")
    write_header = not os.path.exists(path) or os.path.getsize(path) == 0
    columns = [
        "timestamp", "analysis", "run_tag", "runtime_seconds", "cache_mode"
    ]

    if not write_header:
        with open(path, newline="", encoding="utf-8") as runtime_file:
            rows = list(csv.reader(runtime_file))

        old_columns = columns[:-1]
        if rows[0] == old_columns:
            migrated_path = path + ".tmp"
            with open(
                migrated_path, "w", newline="", encoding="utf-8"
            ) as runtime_file:
                writer = csv.writer(runtime_file)
                writer.writerow(columns)
                for row in rows[1:]:
                    if len(row) != len(old_columns):
                        raise ValueError(
                            f"Invalid runtime row in {path}: expected "
                            f"{len(old_columns)} columns, got {len(row)}"
                        )
                    writer.writerow(row + ["MEMORY_AND_DISK"])
            os.replace(migrated_path, path)
        elif rows[0] != columns:
            raise ValueError(f"Unexpected runtime CSV header in {path}: {rows[0]}")

    with open(path, "a", newline="", encoding="utf-8") as runtime_file:
        writer = csv.writer(runtime_file)
        if write_header:
            writer.writerow(columns)
        writer.writerow([
            datetime.now().astimezone().isoformat(timespec="seconds"),
            analysis,
            run_tag,
            f"{runtime_seconds:.2f}",
            cache_mode,
        ])


def wait_for_enter(prompt):
    """Wait for Enter, using `/dev/tty` when standard input is not a terminal.

    Raise an error if no interactive terminal is available for the UI wait.
    """
    if sys.stdin.isatty():
        input(prompt)
        return

    try:
        with open("/dev/tty", "r") as terminal:
            print(prompt, end="", flush=True)
            terminal.readline()
    except OSError as exc:
        raise RuntimeError(
            "Keeping the Spark UI open requires an interactive terminal."
        ) from exc