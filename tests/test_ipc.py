#!/usr/bin/env python3
"""Integration tests for all C++ IPC demos (standard library only)."""

import pathlib
import re
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
BUILD_DIR = ROOT / "build"
TIMEOUT_SECONDS = 15.0

PAIRS = [
    {
        "name": "baseline",
        "producer": BUILD_DIR / "baseline_producer",
        "consumer": BUILD_DIR / "baseline_consumer",
        "ipc_file": "baseline_ipc_file",
        "count": 20,
        "kind": "rtt",
        "prod_count_re": r"\(20 round trips\)",
        "cons_count_re": r"completed 20 round trips",
    },
    {
        "name": "mutex",
        "producer": BUILD_DIR / "mutex_producer",
        "consumer": BUILD_DIR / "mutex_consumer",
        "ipc_file": "mutex_ipc_file",
        "count": 200,
        "kind": "rtt",
        "prod_count_re": r"\(200 round trips\)",
        "cons_count_re": r"completed 200 round trips",
    },
    {
        "name": "atomic",
        "producer": BUILD_DIR / "atomic_ping",
        "consumer": BUILD_DIR / "atomic_pong",
        "ipc_file": "atomic_ipc_file",
        "count": 1000,
        "kind": "rtt",
        "prod_count_re": r"\(1000 iterations\)",
        "cons_count_re": r"completed 1000 round trips",
    },
    {
        "name": "ring_padded",
        "producer": BUILD_DIR / "ring_producer",
        "consumer": BUILD_DIR / "ring_consumer",
        "ipc_file": "ring_ipc_file",
        "count": 10000,
        "kind": "ring",
        "prod_count_re": r"Sent 10000 messages in .+ msgs/sec",
        "cons_count_re": r"verified 10000 messages",
    },
    {
        "name": "ring_unpadded",
        "producer": BUILD_DIR / "ring_producer_unpadded",
        "consumer": BUILD_DIR / "ring_consumer_unpadded",
        "ipc_file": "ring_ipc_file",
        "count": 10000,
        "kind": "ring",
        "prod_count_re": r"Sent 10000 messages in .+ msgs/sec",
        "cons_count_re": r"verified 10000 messages",
    },
]


def run_pair(
    prod_cmd,
    cons_cmd,
    cwd,
    start_order,
    ipc_file,
    stale_bytes=None,
    prod_stdin=None,
    timeout=TIMEOUT_SECONDS,
):
    ipc_path = pathlib.Path(cwd) / ipc_file
    if stale_bytes is not None:
        ipc_path.write_bytes(stale_bytes)

    prod_kwargs = {
        "cwd": cwd,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
    }
    if prod_stdin is not None:
        prod_kwargs["stdin"] = subprocess.PIPE

    cons_kwargs = {
        "cwd": cwd,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
    }

    if start_order == "producer_first":
        prod = subprocess.Popen(prod_cmd, **prod_kwargs)
        time.sleep(0.05)
        cons = subprocess.Popen(cons_cmd, **cons_kwargs)
    elif start_order == "consumer_first":
        cons = subprocess.Popen(cons_cmd, **cons_kwargs)
        time.sleep(0.05)
        prod = subprocess.Popen(prod_cmd, **prod_kwargs)
    else:
        raise ValueError(f"Unknown start_order: {start_order}")

    deadline = time.monotonic() + timeout
    try:
        rem = max(0.1, deadline - time.monotonic())
        prod_out, prod_err = prod.communicate(input=prod_stdin, timeout=rem)
        rem = max(0.1, deadline - time.monotonic())
        cons_out, cons_err = cons.communicate(timeout=rem)
    except subprocess.TimeoutExpired:
        for proc in (prod, cons):
            if proc.poll() is None:
                proc.kill()
        prod_out, prod_err = prod.communicate()
        cons_out, cons_err = cons.communicate()
        raise AssertionError(
            f"Timed out after {timeout}s ({start_order})\n"
            f"prod rc={prod.returncode} stdout={prod_out!r} stderr={prod_err!r}\n"
            f"cons rc={cons.returncode} stdout={cons_out!r} stderr={cons_err!r}"
        )

    return prod.returncode, prod_out, prod_err, cons.returncode, cons_out, cons_err


def verify_pair(spec, start_order, stale_bytes=None):
    label = f"{spec['name']} ({start_order}" + (", stale" if stale_bytes is not None else "") + ")"
    with tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec['name']}_") as tmpdir:
        count_arg = str(spec["count"])
        prod_rc, prod_out, prod_err, cons_rc, cons_out, cons_err = run_pair(
            [str(spec["producer"]), count_arg],
            [str(spec["consumer"]), count_arg],
            cwd=tmpdir,
            start_order=start_order,
            ipc_file=spec["ipc_file"],
            stale_bytes=stale_bytes,
        )

        if prod_rc != 0 or cons_rc != 0:
            raise AssertionError(
                f"{label} failed: prod_rc={prod_rc}, cons_rc={cons_rc}\n"
                f"prod stdout: {prod_out}\nprod stderr: {prod_err}\n"
                f"cons stdout: {cons_out}\ncons stderr: {cons_err}"
            )

        if not re.search(spec["prod_count_re"], prod_out):
            raise AssertionError(f"{label}: unexpected producer stdout: {prod_out!r}")
        if not re.search(spec["cons_count_re"], cons_out):
            raise AssertionError(f"{label}: unexpected consumer stdout: {cons_out!r}")

        if spec["kind"] == "rtt":
            if not re.search(r"p50 RTT:\s*\d+\s*ns", prod_out):
                raise AssertionError(f"{label}: missing p50 RTT in stdout: {prod_out!r}")
            if not re.search(r"p99 RTT:\s*\d+\s*ns", prod_out):
                raise AssertionError(f"{label}: missing p99 RTT in stdout: {prod_out!r}")
        elif spec["kind"] == "ring":
            non_empty_lines = [line for line in prod_out.splitlines() if line.strip()]
            if len(non_empty_lines) != 1:
                raise AssertionError(
                    f"{label}: ring producer must print one line, got {len(non_empty_lines)}: {prod_out!r}"
                )

        ipc_path = pathlib.Path(tmpdir) / spec["ipc_file"]
        if ipc_path.exists():
            raise AssertionError(f"{label}: IPC file {ipc_path} was not cleaned up")

    print(f"PASS: {label}")


def verify_interactive(name, prod_bin, cons_bin, ipc_file):
    label = f"{name} (--interactive)"
    with tempfile.TemporaryDirectory(prefix=f"ipc_test_{name}_interactive_") as tmpdir:
        prod_rc, prod_out, prod_err, cons_rc, cons_out, cons_err = run_pair(
            [str(prod_bin), "--interactive"],
            [str(cons_bin), "--interactive"],
            cwd=tmpdir,
            start_order="producer_first",
            ipc_file=ipc_file,
            prod_stdin="\n\n\n",
        )
        if prod_rc != 0 or cons_rc != 0:
            raise AssertionError(
                f"{label} failed: prod_rc={prod_rc}, cons_rc={cons_rc}\n"
                f"prod stdout: {prod_out}\nprod stderr: {prod_err}\n"
                f"cons stdout: {cons_out}\ncons stderr: {cons_err}"
            )
        if "Consumer finished (3 messages)" not in cons_out:
            raise AssertionError(f"{label}: unexpected consumer stdout: {cons_out!r}")
    print(f"PASS: {label}")


def main():
    for spec in PAIRS:
        for bin_path in (spec["producer"], spec["consumer"]):
            if not bin_path.exists():
                print(f"Missing binary: {bin_path}. Run `make all` first.", file=sys.stderr)
                return 1

    stale_payload = b"stale ipc file contents from earlier run\x00" * 16

    for spec in PAIRS:
        verify_pair(spec, "producer_first")
        verify_pair(spec, "consumer_first")
        verify_pair(spec, "producer_first", stale_bytes=stale_payload)
        verify_pair(spec, "consumer_first", stale_bytes=stale_payload)

    verify_interactive(
        "baseline",
        BUILD_DIR / "baseline_producer",
        BUILD_DIR / "baseline_consumer",
        "baseline_ipc_file",
    )
    verify_interactive(
        "mutex",
        BUILD_DIR / "mutex_producer",
        BUILD_DIR / "mutex_consumer",
        "mutex_ipc_file",
    )

    print("All IPC tests passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
