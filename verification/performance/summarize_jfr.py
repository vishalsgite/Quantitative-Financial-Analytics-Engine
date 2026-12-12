"""Summarize jfr print --json output without storing thread names or filesystem paths."""
import json
import sys
from collections import Counter
from pathlib import Path


def events(path):
    # jfr print indents each top-level event at four spaces. Read one event at a time.
    chunks = []
    with path.open("rb") as source:
        encoding = "utf-16" if source.read(2) in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"
    with path.open(encoding=encoding) as source:
        for line in source:
            if line.startswith("    \"events\": [{"):
                chunks = ["{"]
            elif chunks and line.lstrip().startswith("}, {") and line.startswith("    }, {"):
                yield json.loads("".join(chunks) + "}")
                chunks = ["{"]
            elif chunks and line.startswith("    }]"):
                yield json.loads("".join(chunks) + "}")
                return
            elif chunks:
                chunks.append(line)


def duration(value):
    return float(value[2:-1]) * 1000 if value and value.startswith("PT") and value.endswith("S") else 0.0


def role(name):
    if "StreamThread" in name:
        return "streams-client" if ("producer" in name or "restore" in name) else "streams-task"
    if name.startswith(("kafka-", "data-plane-", "raft-", "quorum", "executor-")):
        return "embedded-broker"
    if name == "main":
        return "test-driver"
    return "other"


def main(path):
    counts = Counter()
    cpu = Counter()
    cpu_layers = Counter()
    tasks = Counter()
    alloc = Counter()
    stalls = Counter()
    start, end = sys.argv[2:4] if len(sys.argv) >= 4 else ("", "~")
    for event in events(path):
        values = event["values"]
        time = values["startTime"]
        if not start <= time <= end:
            continue
        event_name = event["type"]
        counts[event_name] += 1
        thread = values.get("sampledThread") or values.get("eventThread") or {}
        owner = role(thread.get("javaName") or "")
        frames = [node["method"]["type"]["name"].replace("/", ".")
                  for node in (values.get("stackTrace") or {}).get("frames", [])]
        if event_name == "jdk.ExecutionSample":
            cpu[owner] += 1
            if frames:
                cpu_layers[owner, ".".join(frames[0].split(".")[:3])] += 1
            for component in ("Ingress", "Router", "ContextOwner", "ShardOwner"):
                if any(f"ShadowTopology${component}" in frame for frame in frames):
                    tasks[component] += 1
        elif event_name == "jdk.ObjectAllocationSample":
            allocated_type = (values.get("objectClass") or {}).get("name", "?")
            alloc[owner, allocated_type] += values.get("weight", 0)
        else:
            stalls[owner, event_name] += duration(values.get("duration"))
    if not counts:
        raise SystemExit("no JFR events matched the filter")
    for name, values in (("event_count", counts), ("cpu_samples", cpu), ("top_frame_packages", cpu_layers),
                         ("task_frames", tasks), ("sampled_allocation_weight_bytes", alloc),
                         ("sum_event_durations_ms", stalls)):
        print(f"{name}: {values.most_common(15)}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
