from pathlib import Path


ANALYSES = ("temperature", "precipitation", "extremes")


def make_summary(output_dir="output"):
    output_path = Path(output_dir)
    summaries = [
        (name, output_path / name / "summary.txt")
        for name in ANALYSES
    ]

    missing = [str(path) for _, path in summaries if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            "Cannot create the main summary; missing analysis summaries: "
            + ", ".join(missing)
        )

    sections = []
    for name, path in summaries:
        content = path.read_text(encoding="utf-8").strip()
        if not content:
            raise ValueError(f"Analysis summary is empty: {path}")
        sections.append(f"## {name.upper()}\n\n{content}")

    destination = output_path / "summary.txt"
    destination.write_text(
        "SPARK CLIMATE ANALYSIS SUMMARY (GSOD 2022-2024)\n\n"
        + "\n\n".join(sections)
        + "\n",
        encoding="utf-8",
    )
    return destination


if __name__ == "__main__":
    print(f"Created {make_summary()}")
