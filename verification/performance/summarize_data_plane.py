"""Summarize measured Kafka value bytes without conflating transport or retention."""
import argparse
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
        elif line.startswith(("B1_SOURCE ", "B1_ANALYTICAL_QUOTES ", "B2A_POST_RESTORE ")):
            report[line.partition(" ")[0].lower()] = fields(line)
    source_bytes = int(report["source_values"]["source_value_bytes"])
    core = {"journal", "context", "shard-input", "progress"}
    value_bytes = sum(int(value["value_bytes"]) for name, value in report["topics"].items()
                      if name.split(".")[-1] in core)
    report["four_stage_value_bytes_per_source_value_byte"] = value_bytes / source_bytes if source_bytes else None
    report["complete_changelog_value_bytes"] = sum(int(value["value_bytes"]) for value in report["changelogs"].values()
                                                  if value["complete"] == "true")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps([summarize(directory) for directory in args.runs], indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
