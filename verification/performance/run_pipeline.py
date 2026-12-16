"""Launch separate process roles for the synthetic Kafka/SQL benchmark."""
import argparse
import csv
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import uuid


ROOT = Path(__file__).resolve().parents[2]
MAIN = "com.qfae.ingestion.shadow.ShadowPerformance"
HEAPS = {"broker": 640, "setup": 192, "worker": 512, "restore": 512, "projector": 256, "driver": 384}


def settings():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--classpath-file", type=Path, required=True, help="Maven dependency:build-classpath output")
    parser.add_argument("--output", type=Path, help="new directory for local-only measurement artifacts")
    parser.add_argument("--jdbc", default="", help="disposable loopback qfae_chain_test database; omit for Kafka-only")
    parser.add_argument("--workload", choices=["W01", "W03", "W04"], default="W01")
    for name, initial in [("rate", 1000), ("warm", 4), ("steady", 10), ("drain", 28), ("seed", 102),
                          ("partitions", 2), ("threads", 2), ("expiries", 2), ("strikes", 3), ("underlyings", 2),
                          ("cadence", 3), ("skew", 65), ("duplicate-every", 0), ("correction-every", 0),
                          ("vix-every", 0), ("bucket-width", 100),
                          ("restore-timeout", 95)]:
        parser.add_argument("--" + name, type=int, default=initial)
    parser.add_argument("--workers", type=int, choices=[1, 2, 4], default=1)
    parser.add_argument("--prepare-replicas", action="store_true",
                        help="prepare and pin an empty Streams group before enrolling workers")
    parser.add_argument("--exact-domains", action="store_true",
                        help="exercise exact expiry placement and shard-scoped proof")
    parser.add_argument("--observation-codec", choices=["json", "smile"], default="json",
                        help="benchmark-only codec for private journal, context and routed observation values")
    parser.add_argument("--mix", default="75,10,10,5")
    parser.add_argument("--hot-shard", action="store_true")
    parser.add_argument("--logging", choices=["default", "warn"], default="warn")
    parser.add_argument("--jfr", action="store_true", help="profile worker and broker with JFR")
    parser.add_argument("--audit-state", action="store_true",
                        help="profile processor service time and read committed changelog values after the trial")
    parser.add_argument("--sample-interval", type=float, default=3,
                        help="seconds between resource samples, or zero to disable")
    parser.add_argument("--restart-after", type=float, default=0,
                        help="hard-stop only the harness-owned worker this many seconds after the writer schedule starts")
    parser.add_argument("--runtime-recovery", action="store_true",
                        help="exercise the production worker startup retry instead of waiting in the harness")
    parser.add_argument("--volatility-certification", action="store_true",
                        help="run the candle attestor and its checkpoint store with the quote workload")
    parser.add_argument("--source-only", action="store_true",
                        help="calibrate the paced driver and read-committed source without analytical workers")
    parser.add_argument("--projector-restart-after", type=float, default=0,
                        help="restart only the harness-owned SQL projector during the offer")
    parser.add_argument("--projector-outage", type=float, default=8,
                        help="seconds to leave the SQL projector stopped before replacement")
    return parser.parse_args()


def resource_probe(children):
    """Read cumulative counters. Unsupported counters remain unavailable."""
    if os.name == "nt":
        ids = ",".join(str(process.pid) for process in children.values() if process.poll() is None)
        if not ids:
            return {}
        command = ("Get-Process -Id " + ids
                   + " -ErrorAction SilentlyContinue | ForEach-Object { "
                     "'{0},{1},{2},{3}' -f $_.Id, $_.TotalProcessorTime.TotalMilliseconds,"
                     " $_.WorkingSet64, $_.PrivateMemorySize64 }")
        measured = subprocess.run(["powershell", "-NoProfile", "-Command", command],
                                  capture_output=True, text=True, timeout=5, check=False)
        return {int(p): [cpu, resident, private] for p, cpu, resident, private in
                (values.strip().split(",") for values in measured.stdout.splitlines()
                 if re.fullmatch(r"\d+,[\d.]+,\d+,\d+", values.strip()))}
    result = {}
    for process in children.values():
        try:
            fields = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
            cpu = 1000 * (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
            result[process.pid] = [cpu, int(fields[21]) * os.sysconf("SC_PAGE_SIZE"), ""]
        except FileNotFoundError:
            continue
    return result


def main():
    args = settings()
    if args.sample_interval < 0:
        raise ValueError("sample interval must be nonnegative")
    if args.rate * (args.warm + args.steady) > 50_000:
        raise ValueError("the diagnostic driver's in-memory verification ledger is capped at 50,000 scheduled records")
    if args.workers > args.partitions or (args.workers > 1 and not args.prepare_replicas):
        raise ValueError("replicas require at least one shard partition each and prepared group offsets")
    if args.volatility_certification and not args.jdbc:
        raise ValueError("volatility certification requires the disposable PostgreSQL fixture")
    if args.source_only and (args.jdbc or args.volatility_certification or args.restart_after or args.projector_restart_after):
        raise ValueError("source calibration runs without analytical workers or outage injection")
    if args.projector_restart_after and (not args.jdbc or args.projector_outage < 0):
        raise ValueError("projector recovery requires the disposable PostgreSQL fixture")
    java = java_executable()
    directory = Path(tempfile.mkdtemp(prefix="qfae-b1-")) if args.output is None else args.output.resolve()
    if args.output is not None:
        directory.mkdir(parents=True, exist_ok=False)
    namespace = "qfae-shadow-b1-" + uuid.uuid4().hex[:12]
    cp = os.pathsep.join(str(p) for p in (ROOT / "target/classes", ROOT / "target/test-classes"))
    cp += os.pathsep + args.classpath_file.read_text(encoding="utf-8-sig").strip()
    properties = ["-Duser.timezone=UTC"]
    for name, value in vars(args).items():
        if name in {"classpath_file", "output", "logging", "jfr", "restart_after", "sample_interval"}:
            continue
        if isinstance(value, bool):
            value = str(value).lower()
        properties.append(f"-Dbench.{name.replace('_', '-')}={value}")
    if args.logging == "warn":
        logger = directory / "logger.xml"
        logger.write_text('<configuration><root level="WARN"/></configuration>', encoding="ascii")
        properties.append(f"-Dlogback.configurationFile={logger}")

    children = {}
    started = time.monotonic()
    outcomes = {}

    def launch(role):
        capacity = HEAPS["worker"] if role.startswith("worker-") else HEAPS[role]
        vm = ["-Xms64m", f"-Xmx{capacity}m", "-XX:+UseG1GC", "-XX:ActiveProcessorCount=4"]
        if args.jfr and (role in {"broker", "worker", "restore"} or role.startswith("worker-")):
            vm.append(f"-XX:StartFlightRecording=filename={directory.as_posix()}/{role}.jfr,settings=profile,dumponexit=true")
        with (directory / f"{role}.log").open("wb") as stdout:
            children[role] = subprocess.Popen([java, *vm, *properties, "-cp", cp,
                                               MAIN, role, str(directory), namespace],
                                              cwd=ROOT, stdout=stdout, stderr=subprocess.STDOUT)
        return children[role]

    def ready(role, bound=60):
        deadline = time.monotonic() + bound
        while time.monotonic() < deadline:
            if (directory / f"{role}.ready").is_file():
                return
            code = children[role].poll()
            if code is not None:
                raise RuntimeError(f"{role} exited {code}; see {role}.log")
            time.sleep(0.15)
        raise TimeoutError(f"{role} not ready within {bound}s")

    worker_roles = [] if args.source_only else ["worker", *(f"worker-{index}" for index in range(2, args.workers + 1))]
    try:
        print(f"B1_RUN output={directory} namespace={namespace}", flush=True)
        print(f"B1_CONFIG workload={args.workload} rate={args.rate} warm_s={args.warm} steady_s={args.steady} "
              f"drain_s={args.drain} seed={args.seed} partitions={args.partitions} threads_per_worker={args.threads} "
              f"workers={args.workers} prepared={args.prepare_replicas} exact_domains={args.exact_domains} vix_every={args.vix_every} "
              f"bucket_width={args.bucket_width} observation_codec={args.observation_codec} "
              f"expiries={args.expiries} strikes={args.strikes} underlyings={args.underlyings} skew={args.skew} hot_shard={args.hot_shard} "
              f"logging={args.logging} jfr={args.jfr} resource_sample_s={args.sample_interval} "
              f"sql={bool(args.jdbc)} source_only={args.source_only} restart_after_s={args.restart_after} "
              f"runtime_recovery={args.runtime_recovery}", flush=True)
        launch("broker")
        ready("broker")
        if launch("setup").wait(timeout=155) != 0:
            raise RuntimeError("setup failed; see setup.log")
        for role in worker_roles:
            launch(role)
        for role in worker_roles:
            ready(role)
        if args.jdbc:
            launch("projector")
            ready("projector")
        driver = launch("driver")
        restart = None
        interrupted_at = None
        projector_restart = None
        projector_stopped = None
        projector_replaced = False
        next_sample = 0
        with (directory / "resource.csv").open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(["elapsed_s", "role", "cpu_ms", "rss_bytes", "private_bytes"])
            deadline = time.monotonic() + args.warm + args.steady + args.drain + 130
            while driver.poll() is None:
                now = time.monotonic()
                if now > deadline:
                    raise TimeoutError("driver exceeded run bound")
                if args.restart_after and restart is None and (directory / "load.start").exists():
                    restart = now + args.restart_after
                if restart is not None and now >= restart and "restore" not in children:
                    children["worker"].kill()
                    children["worker"].wait(timeout=10)
                    interrupted_at = now
                    print(f"B1_RESTART interruption_s={now-started:.3f} fresh_local_state=true", flush=True)
                    launch("restore")
                if interrupted_at is not None and (directory / "restore.ready").is_file():
                    print(f"B1_RESTORE_READY elapsed_since_interruption_s={now-interrupted_at:.3f}", flush=True)
                    interrupted_at = None
                if args.projector_restart_after and projector_restart is None and (directory / "load.start").exists():
                    projector_restart = now + args.projector_restart_after
                if projector_restart is not None and now >= projector_restart and projector_stopped is None and not projector_replaced:
                    children["projector"].kill()
                    children["projector"].wait(timeout=10)
                    (directory / "projector.ready").unlink()
                    (directory / "projector.log").rename(directory / "projector-before-outage.log")
                    projector_stopped = now
                    print(f"F3_PROJECTOR_INTERRUPTED at_s={now-started:.3f}", flush=True)
                if projector_stopped is not None and now >= projector_stopped + args.projector_outage and not projector_replaced:
                    launch("projector")
                    projector_replaced = True
                if projector_replaced and projector_stopped is not None and (directory / "projector.ready").is_file():
                    print(f"F3_PROJECTOR_READY elapsed_s={now-projector_stopped:.3f}", flush=True)
                    projector_stopped = None
                for role, process in children.items():
                    expected_exit = (role in {"driver", "setup"} or (role == "worker" and "restore" in children)
                                     or (role == "projector" and projector_stopped is not None and not projector_replaced))
                    if not expected_exit and process.poll() is not None:
                        raise RuntimeError(f"{role} exited {process.returncode}; see {role}.log")
                if args.sample_interval and now >= next_sample:
                    try:
                        measured = resource_probe(children)
                    except subprocess.TimeoutExpired:
                        measured = {}
                    for role, process in children.items():
                        if process.pid in measured:
                            writer.writerow([f"{now-started:.3f}", role, *measured[process.pid]])
                    output.flush()
                    next_sample = now + args.sample_interval
                time.sleep(.15)
            if driver.returncode:
                raise RuntimeError(f"driver exited {driver.returncode}; see driver.log")
            if args.restart_after and not (directory / "restore.ready").is_file():
                raise RuntimeError("restored worker did not reach UP before the observation deadline")
            if args.projector_restart_after and not (projector_replaced and (directory / "projector.ready").is_file()):
                raise RuntimeError("replacement projector did not reach readiness before the observation deadline")
    finally:
        # Stop only processes this launcher created. Give Kafka/Streams time to flush diagnostics.
        for role in ["driver", "projector", "restore", *reversed(worker_roles), "setup", "broker"]:
            process = children.get(role)
            if process is None:
                continue
            (directory / f"{role}.stop").touch()
            try:
                outcomes[role] = process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                outcomes[role] = process.wait(timeout=10)
        print("B1_EXIT " + " ".join(f"{role}={code}" for role, code in outcomes.items()), flush=True)
    for role in ("setup", "driver", *worker_roles, "restore", "projector"):
        path = directory / f"{role}.log"
        if path.exists():
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith(("B1_", "B2A_", "B2R_", "B2B_", "F3_")):
                    print(line)
    failed = {role: code for role, code in outcomes.items()
              if code and not (role == "worker" and "restore" in outcomes)}
    if failed:
        raise RuntimeError(f"unexpected process exit codes: {failed}")


def java_executable():
    executable = shutil.which("java")
    if executable is None:
        raise FileNotFoundError("JDK 21 java must be on PATH")
    if os.name == "nt":
        # Oracle's PATH shim can remain alive as the parent of the real JVM.
        # Launch the JDK executable directly so the sampled PID owns the heap and CPU time.
        details = subprocess.run([executable, "-XshowSettings:properties", "-version"],
                                 capture_output=True, text=True, timeout=15, check=True)
        home = re.search(r"^\s*java\.home = (.+)$", details.stderr, re.MULTILINE)
        if home is None:
            raise RuntimeError("Cannot identify the JVM behind the PATH launcher")
        executable = str(Path(home[1].strip()) / "bin" / "java.exe")
    return executable


if __name__ == "__main__":
    main()
