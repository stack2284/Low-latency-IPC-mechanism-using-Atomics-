#!/usr/bin/env python3
"""Run all IPC benchmarks 5 times and print a Markdown table of medians."""

import os
import pathlib
import platform
import re
import statistics
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
BUILD_DIR = ROOT / "build"
RUNS = 5
TIMEOUT_SECONDS = 30.0

RTT_BENCHMARKS = [
    ("Baseline (sleep poll)", BUILD_DIR / "baseline_producer", BUILD_DIR / "baseline_consumer", 200),
    ("Process-Shared Mutex", BUILD_DIR / "mutex_producer", BUILD_DIR / "mutex_consumer", 10000),
    ("Atomic Ping-Pong", BUILD_DIR / "atomic_ping", BUILD_DIR / "atomic_pong", 100000),
]

RING_BENCHMARKS = [
    (
        "Ring Buffer (unpadded, CACHE_LINE_SIZE=0)",
        BUILD_DIR / "ring_producer_unpadded",
        BUILD_DIR / "ring_consumer_unpadded",
        10000000,
    ),
    (
        "Ring Buffer (padded, CACHE_LINE_SIZE=128)",
        BUILD_DIR / "ring_producer",
        BUILD_DIR / "ring_consumer",
        10000000,
    ),
]


def get_cpu_model():
    system = platform.system()
    if system == "Darwin":
        try:
            out = subprocess.check_output(
                ["sysctl", "-n", "machdep.cpu.brand_string"], text=True
            ).strip()
            if out:
                return out
        except Exception:
            pass
    elif system == "Linux":
        try:
            with open("/proc/cpuinfo", "r", encoding="utf-8") as fh:
                for line in fh:
                    if line.startswith("model name"):
                        return line.split(":", 1)[1].strip()
        except Exception:
            pass
    return platform.processor() or platform.machine()


def get_compiler_version():
    cxx = os.environ.get("CXX", "c++")
    try:
        out = subprocess.check_output([cxx, "--version"], text=True, stderr=subprocess.STDOUT)
        return out.splitlines()[0].strip()
    except Exception as exc:
        return f"{cxx} (version unavailable: {exc})"


def run_once(prod_bin, cons_bin, count):
    with tempfile.TemporaryDirectory(prefix="ipc_bench_") as tmpdir:
        count_arg = str(count)
        prod = subprocess.Popen(
            [str(prod_bin), count_arg],
            cwd=tmpdir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        cons = subprocess.Popen(
            [str(cons_bin), count_arg],
            cwd=tmpdir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            prod_out, prod_err = prod.communicate(timeout=TIMEOUT_SECONDS)
            cons_out, cons_err = cons.communicate(timeout=TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            for proc in (prod, cons):
                if proc.poll() is None:
                    proc.kill()
            prod.communicate()
            cons.communicate()
            raise RuntimeError(f"Benchmark timed out: {prod_bin.name}")

        if prod.returncode != 0 or cons.returncode != 0:
            raise RuntimeError(
                f"Benchmark failed ({prod_bin.name}): prod_rc={prod.returncode}, cons_rc={cons.returncode}\n"
                f"prod stderr: {prod_err}\ncons stderr: {cons_err}"
            )
        return prod_out


def main():
    all_bins = []
    for _, prod_bin, cons_bin, _ in RTT_BENCHMARKS + RING_BENCHMARKS:
        all_bins.extend([prod_bin, cons_bin])
    for bin_path in all_bins:
        if not bin_path.exists():
            print(f"Missing binary: {bin_path}. Run `make all` first.", file=sys.stderr)
            return 1

    rtt_results = []
    for name, prod_bin, cons_bin, count in RTT_BENCHMARKS:
        p50s = []
        p99s = []
        for _ in range(RUNS):
            out = run_once(prod_bin, cons_bin, count)
            m50 = re.search(r"p50 RTT:\s*(\d+)\s*ns", out)
            m99 = re.search(r"p99 RTT:\s*(\d+)\s*ns", out)
            if not m50 or not m99:
                raise RuntimeError(f"Could not parse RTT metrics for {name}: {out!r}")
            p50s.append(int(m50.group(1)))
            p99s.append(int(m99.group(1)))
        rtt_results.append((name, count, statistics.median(p50s), statistics.median(p99s)))

    ring_results = []
    for name, prod_bin, cons_bin, count in RING_BENCHMARKS:
        rates = []
        for _ in range(RUNS):
            out = run_once(prod_bin, cons_bin, count)
            m_rate = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*msgs/sec", out)
            if not m_rate:
                raise RuntimeError(f"Could not parse throughput for {name}: {out!r}")
            rates.append(float(m_rate.group(1)))
        ring_results.append((name, count, statistics.median(rates)))

    machine = f"{platform.system()} {platform.release()} ({platform.machine()}), {get_cpu_model()}, {os.cpu_count()} cores"
    compiler = get_compiler_version()

    print("## IPC Benchmark Results")
    print()
    print(f"- **Machine:** {machine}")
    print(f"- **Compiler:** `{compiler}`")
    print(f"- **Runs per benchmark:** {RUNS} (medians reported)")
    print()
    print("### Round-Trip Latency (Ping-Pong)")
    print()
    print("| Benchmark | Round Trips | Median p50 RTT (ns) | Median p99 RTT (ns) |")
    print("| :--- | ---: | ---: | ---: |")
    for name, count, med_p50, med_p99 in rtt_results:
        print(f"| {name} | {count:,} | {med_p50:,.0f} | {med_p99:,.0f} |")
    print()
    print("### Streaming Throughput (SPSC Ring Buffer)")
    print()
    print("| Variant | Messages | Median Throughput (msgs/sec) | Median Throughput (M msgs/sec) |")
    print("| :--- | ---: | ---: | ---: |")
    for name, count, med_rate in ring_results:
        print(f"| {name} | {count:,} | {med_rate:,.0f} | {med_rate / 1_000_000.0:.2f} |")

    return 0


if __name__ == "__main__":
    sys.exit(main())
