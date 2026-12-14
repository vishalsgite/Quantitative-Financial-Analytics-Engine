"""Execute component feasibility checks over the same synthetic canonical corpus."""

import argparse
import os
from pathlib import Path
import subprocess


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def java(directory, launcher, *arguments):
    args_file = directory / "java.args"
    args_file.write_text("\n".join('"' + str(arg).replace("\\", "/") + '"' for arg in arguments),
                         encoding="utf-8")
    subprocess.run([launcher, "@" + str(args_file)], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qfae-classpath", required=True, type=Path)
    parser.add_argument("--flink-classpath", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    classes = work / "classes"
    classes.mkdir()
    qfae = os.pathsep.join(str(ROOT / item) for item in ("target/classes", "target/test-classes"))
    qfae += os.pathsep + args.qfae_classpath.read_text(encoding="utf-8-sig").strip()
    cp = os.pathsep.join((str(classes), qfae))
    corpus = work / "synthetic.ndjson"
    java(work, "javac", "--release", 21, "-cp", cp, "-d", classes, HERE / "TimelineCorpus.java")
    java(work, "java", "-cp", cp, "com.qfae.ingestion.shadow.TimelineCorpus", corpus)
    env = dict(os.environ, CARGO_TARGET_DIR=str(work / "rust-target"))
    subprocess.run(["cargo", "run", "--locked", "--offline", "--release", "--manifest-path",
                    str(HERE / "rust-timeline/Cargo.toml"), "--", str(corpus), str(work / "rust-replay.ndjson")],
                   env=env, check=True)
    cp += os.pathsep + args.flink_classpath.read_text(encoding="utf-8-sig").strip()
    java(work, "javac", "--release", 21, "-cp", cp, "-d", classes, HERE / "FlinkTimelineProbe.java")
    java(work, "java", "--add-opens=java.base/java.util=ALL-UNNAMED", "-cp", cp,
         "FlinkTimelineProbe", corpus)


if __name__ == "__main__":
    main()
