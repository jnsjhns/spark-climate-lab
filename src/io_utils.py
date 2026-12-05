# src/io_utils.py
import csv
import io
import os
import shutil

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