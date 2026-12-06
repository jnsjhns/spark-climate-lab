# src/io_utils.py
import csv
import io
import os
import shutil
import sys
from datetime import datetime

OUTPUT_DIR = "output"


def to_csv_line(row):
    buf = io.StringIO()
    values = [round(v, 3) if isinstance(v, float) else v for v in row]
    csv.writer(buf, lineterminator="").writerow(values)
    return buf.getvalue()

def iter_header(header, lines):
    yield header
    yield from lines

def save_csv(sc, rows, header, name, subdir="", run_tag=""):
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
    out_dir = os.path.join(OUTPUT_DIR, subdir, run_tag) if run_tag else os.path.join(OUTPUT_DIR, subdir)
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, name), "w") as fh:
        fh.write("\n".join(lines) + "\n")


def append_runtime(analysis, run_tag, runtime_seconds):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    path = os.path.join(OUTPUT_DIR, "runtime.csv")
    write_header = not os.path.exists(path) or os.path.getsize(path) == 0

    with open(path, "a", newline="", encoding="utf-8") as runtime_file:
        writer = csv.writer(runtime_file)
        if write_header:
            writer.writerow(
                ["timestamp", "analysis", "run_tag", "runtime_seconds"]
            )
        writer.writerow([
            datetime.now().astimezone().isoformat(timespec="seconds"),
            analysis,
            run_tag,
            f"{runtime_seconds:.2f}",
        ])


def wait_for_enter(prompt):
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