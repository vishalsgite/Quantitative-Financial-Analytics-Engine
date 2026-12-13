"""Run the pinned MBDC ingress diagnostic with a disposable loopback broker."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile


MBDC_REVISION = "785257ec08adb97628bc7aacd681244799f97bad"


def quoted(value: str) -> str:
    return '"' + value.replace("\\", "/").replace('"', '\\"') + '"'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mbdc-repository", required=True, type=Path)
    parser.add_argument("--record-jfr", action="store_true")
    args = parser.parse_args()
    repo = args.mbdc_repository.resolve(strict=True)
    mvn = shutil.which("mvn")
    if mvn is None:
        parser.error("Maven must be on PATH")
    work = Path(tempfile.mkdtemp(prefix="qfae-mbdc-capacity-"))
    source = work / "source"
    archive = work / "mbdc-source.zip"
    classes = work / "harness"
    classes.mkdir()
    print(f"Evidence directory {work}", flush=True)
    subprocess.run(["git", "-C", str(repo), "archive", "--format=zip",
                    f"--output={archive}", MBDC_REVISION], check=True)
    with zipfile.ZipFile(archive) as zipped:
        zipped.extractall(source)
    subprocess.run([mvn, "-o", "-B", "-ntp", "-Dmdep.includeScope=test",
                    "-DskipTests", "-Dmdep.outputFile=target/capacity-cp.txt",
                    "test-compile", "dependency:build-classpath"], cwd=source, check=True)
    dependencies = (source / "target/capacity-cp.txt").read_text(encoding="utf-8").strip()
    classpath = f"{source / 'target/classes'}{os.pathsep}{dependencies}"
    harness = Path(__file__).resolve().with_name("MbdcIngressCapacity.java")
    (work / "compile.args").write_text(
        f"--release 21\n-d {quoted(str(classes))}\n-cp {quoted(classpath)}\n{quoted(str(harness))}\n",
        encoding="utf-8",
    )
    subprocess.run(["javac", "@compile.args"], cwd=work, check=True)
    (work / "logback.xml").write_text('<configuration><root level="OFF"/></configuration>', encoding="utf-8")
    flags = ["-Xms256m", "-Xmx1g", "-Duser.timezone=UTC", "-Dlogback.configurationFile=logback.xml"]
    if args.record_jfr:
        flags.append("-XX:StartFlightRecording=settings=profile,filename=capacity.jfr")
    flags.extend(["-cp", quoted(f"{classes}{os.pathsep}{classpath}"), "MbdcIngressCapacity"])
    (work / "run.args").write_text("\n".join(flags) + "\n", encoding="utf-8")
    log = work / "capacity.log"
    with log.open("w", encoding="utf-8") as output:
        result = subprocess.run(["java", "@run.args"], cwd=work, stdout=output, stderr=subprocess.STDOUT)
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith(("CAPACITY ", "READBACK ", "WINDOW ")):
            print(line)
    if result.returncode:
        print(f"Capacity harness failed with exit {result.returncode}. Inspect {log}")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
