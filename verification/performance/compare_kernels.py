"""Build and compare isolated scalar price probes on Windows MinGW or Linux."""
import csv
import random
import subprocess
import sys
import tempfile
from decimal import Decimal as D
from math import isfinite, nextafter, inf
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent))
from batch2_oracle import price


def fixture():
    rng = random.Random(102)
    for i in range(512):
        model = 76 if i % 3 == 0 else 0
        sign = 1 if i % 2 == 0 else -1
        # Bound standardized moneyness for the existing Decimal CDF series.
        yield model, sign, rng.randint(25850, 26150), 26000, ".01917808219178082", ".065", ".01", ".23"
    yield 76, 1, 101, 100, 0, ".07", 0, ".24"
    yield 0, -1, 99, 100, ".4", "-.01", ".032", 0
    for model in (0, 76):
        for sign in (1, -1):
            yield model, sign, 101, 100, ".4", "-.01", ".032", ".24"
            yield model, sign, 100, 100, ".00000001", ".12", ".032", ".24"
            yield model, sign, 100, nextafter(100.0, inf), 1, 0, 0, "1e-16"
            yield model, sign, 15, 100, 1, 0, 0, ".30"
            yield model, sign, 340, 100, 1, 0, 0, ".30"


def reference(row):
    model, sign, x, k, t, r, q, v = row
    x, k, t, r, q, v = [D(value) if isinstance(value, float) else D(str(value))
                         for value in (x, k, t, r, q, v)]
    if t == 0 or v == 0:
        x *= (-t * (r if model == 76 else q)).exp()
        k *= (-t * r).exp()
        return float(max(0, sign * (x - k))), "EXPIRY_PAYOFF" if t == 0 else "ZERO_VOLATILITY"
    return float(price(x, t, r, v, k, q, sign, model == 76)), "INTERIOR"


def run(*args):
    return subprocess.check_output([str(arg) for arg in args], text=True).strip()


def main(work):
    build = ROOT / "target/classes"
    java_cp = f"{work}{';' if sys.platform == 'win32' else ':'}{build}"
    run("javac", "-cp", build, "-d", work, HERE / "KernelProbe.java")
    cpp = work / "cpp_probe.exe"
    rust = work / "rust_probe.exe"
    run("g++", "-std=c++20", "-O3", "-fno-fast-math", "-ffp-contract=off", HERE / "kernel_probe.cpp", "-o", cpp)
    run("rustc", "--edition=2024", "-C", "opt-level=3", HERE / "kernel_probe.rs", "-o", rust)
    rows = list(fixture())
    fixture_path = work / "prices.csv"
    with fixture_path.open("w", newline="") as out:
        csv.writer(out).writerows(rows)
    expected = list(map(reference, rows))
    probes = {"java": ["java", "-cp", java_cp, "KernelProbe"], "rust": [rust], "cpp": [cpp]}
    for name, command in probes.items():
        observed = [line.split(",") for line in run(*command, fixture_path, "values").splitlines()]
        absolute, relative = [], []
        disagreements = []
        for i, ((target, status), (value, actual_status)) in enumerate(zip(expected, observed, strict=True)):
            value = float(value)
            error = abs(target - value)
            absolute.append(error)
            if target != 0:
                relative.append(error / abs(target))
            # Stricter exploratory budget than the ordinary finite production price gate.
            # The adjacent-coordinate case is also reported with absolute and relative error.
            if actual_status != status or not isfinite(value) or error > max(1e-10, 1e-11 * abs(target)):
                disagreements.append(i)
        adjacent_error = max(abs(expected[i][0] - float(observed[i][0]))
                             for i, row in enumerate(rows) if row[-1] == "1e-16")
        print(f"{name} cases={len(rows)} budget_disagreements={disagreements} max_abs={max(absolute):.8g} "
              f"max_rel_nonzero={max(relative):.8g} adjacent_abs={adjacent_error:.8g}", flush=True)
        if disagreements:
            raise AssertionError("price or status exceeded the declared comparison budget")
    for group in (1, 64, 512):
        for order in (list(probes), list(reversed(probes)), ["rust", "cpp", "java"]):
            for name in order:
                print(run(*probes[name], fixture_path, group), flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="qfae-kernel-probe-") as temporary:
        main(Path(temporary))
