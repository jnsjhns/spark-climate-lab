import argparse
import os

from io_utils import write_text


def build_combined_summary(run_tag):
    """Combine the temperature and precipitation summary and validation files.

    Raises `FileNotFoundError` if any report for the requested run tag is
    missing, and returns the combined content as lines.
    """
    reports = [
        ("TEMPERATURE SUMMARY", os.path.join(
            "output", "temperature", run_tag, "summary_temperature.txt"
        )),
        ("TEMPERATURE VALIDATION", os.path.join(
            "output", "temperature", run_tag, "validation_temperature.txt"
        )),
        ("PRECIPITATION SUMMARY", os.path.join(
            "output", "precipitation", run_tag, "summary.txt"
        )),
        ("PRECIPITATION VALIDATION", os.path.join(
            "output", "precipitation", run_tag, "validation.txt"
        )),
    ]

    missing = [path for _, path in reports if not os.path.isfile(path)]
    if missing:
        raise FileNotFoundError(
            "Cannot build combined summary; missing reports:\n"
            + "\n".join(f"- {path}" for path in missing)
        )

    lines = [f"COMBINED ANALYSIS SUMMARY ({run_tag})"]
    for title, path in reports:
        with open(path, encoding="utf-8") as report:
            content = report.read().strip()
        lines.extend(["", title, "=" * len(title), content])

    return lines


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cores", type=int, default=4, choices=[0, 1, 2, 4])
    parser.add_argument("--years", type=int, default=3, choices=[1, 2, 3])
    args = parser.parse_args()

    core_tag = "all" if args.cores == 0 else str(args.cores)
    run_tag = f"local{core_tag}_{args.years}y"
    summary = build_combined_summary(run_tag)
    output_name = f"summary_{run_tag}.txt"
    write_text(output_name, summary)
    print(f"Combined summary saved to output/{output_name}")