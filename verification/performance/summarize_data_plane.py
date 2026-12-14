"""Summarize measured Kafka value bytes without conflating transport or retention."""
import argparse
import csv
import json
from pathlib import Path


def fields(line):
    return dict(word.split("=", 1) for word in line.split()[1:] if "=" in word)


def summarize(directory):
    report = {"run": directory.name, "topics": {}, "changelogs": {}, "uncovered": {}, "partition_progress": {}}
    for line in (directory / "driver.log").read_text(encoding="utf-8-sig").splitlines():
        if line.startswith("B1_ALL_PHASES "):
            report["source_values"] = fields(line)
        elif line.startswith("B1_TOPIC "):
            item = fields(line)
            report["topics"][item.pop("name")] = item
        elif line.startswith("B2R_CHANGELOG "):
            item = fields(line)
            if "store" in item:
                report["changelogs"][item.pop("store")] = item
        elif line.startswith("B2R_UNCOVERED "):
            item = fields(line)
            report["uncovered"][item["reason"]] = int(item["count"])
        elif line.startswith("B2R_PARTITION "):
            item = fields(line)
            report["partition_progress"][item["stage_partition"]] = int(item["records"])
        elif line.startswith(("B1_SOURCE ", "B1_ANALYTICAL_QUOTES ", "B2A_POST_RESTORE ", "B1_SQL_CHECK ",
                              "B1_ADMISSIONS ", "B2A_ADMISSIONS ", "B2B_MARKET ")):
            report[line.partition(" ")[0].lower()] = fields(line)
        elif line.startswith(("B1_LATENCY ", "B1_OUTPUT ", "B1_OUTCOME ", "B1_BACKLOG ", "B2A_CORRECTION ")):
            report.setdefault(line.partition(" ")[0].lower(), []).append(fields(line))
    source_bytes = int(report["source_values"]["source_value_bytes"])
    core = {"journal", "context", "shard-input", "progress"}
    value_bytes = sum(int(value["value_bytes"]) for name, value in report["topics"].items()
                      if name.split(".")[-1] in core)
    report["four_stage_value_bytes_per_source_value_byte"] = value_bytes / source_bytes if source_bytes else None
    report["complete_changelog_value_bytes"] = sum(int(value["value_bytes"]) for value in report["changelogs"].values()
                                                  if value["complete"] == "true")
    resources = directory / "resource.csv"
    if resources.is_file():
        samples = {}
        with resources.open(newline="", encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream):
                samples.setdefault(row["role"], []).append((float(row["cpu_ms"]), int(row["rss_bytes"])))
        report["sampled_resources"] = {
            role: {"sample_count": len(rows), "cpu_seconds": (rows[-1][0] - rows[0][0]) / 1000,
                   "peak_rss_bytes": max(rss for _, rss in rows)}
            for role, rows in samples.items()
        }
    for log in sorted([*directory.glob("worker*.log"), *directory.glob("restore.log")]):
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith(("B1_TIMER ", "B1_JVM ")):
                report.setdefault(line.partition(" ")[0].lower(), []).append(fields(line))
    launcher = directory.with_suffix(".log")
    if launcher.is_file():
        with launcher.open("rb") as stream:
            utf16 = stream.read(2) in (b"\xff\xfe", b"\xfe\xff")
        for line in launcher.read_text(encoding="utf-16" if utf16 else "utf-8-sig").splitlines():
            if line.startswith(("B1_CONFIG ", "B1_EXIT ", "B1_RESTORE_READY ", "B2B_ASSIGNMENT ")):
                report.setdefault(line.partition(" ")[0].lower(), []).append(fields(line))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps([summarize(directory) for directory in args.runs], indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
