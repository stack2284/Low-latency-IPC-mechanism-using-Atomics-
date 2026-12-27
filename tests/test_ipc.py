#!/usr/bin/env python3
"""Integration tests for all C++ IPC demos (standard library only)."""

import contextlib
import os
import pathlib
import re
import struct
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
        "count": 50000,
        "kind": "ring",
        "prod_count_re": r"Sent 50000 messages in .+ msgs/sec",
        "cons_count_re": r"verified 50000 messages",
    },
    {
        "name": "ring_unpadded",
        "producer": BUILD_DIR / "ring_producer_unpadded",
        "consumer": BUILD_DIR / "ring_consumer_unpadded",
        "ipc_file": "ring_ipc_file",
        "count": 50000,
        "kind": "ring",
        "prod_count_re": r"Sent 50000 messages in .+ msgs/sec",
        "cons_count_re": r"verified 50000 messages",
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


def capture_live_shm_snapshot(spec):
    """Start producer briefly to capture an exact-size SHM image, then kill it so its PID is dead."""
    with tempfile.TemporaryDirectory(prefix=f"ipc_snap_{spec['name']}_") as tmpdir:
        ipc_path = pathlib.Path(tmpdir) / spec["ipc_file"]
        proc = subprocess.Popen(
            [str(spec["producer"]), str(spec["count"])],
            cwd=tmpdir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        communicated = False
        try:
            deadline = time.monotonic() + 5.0
            while not ipc_path.exists():
                if proc.poll() is not None:
                    out, err = proc.communicate()
                    communicated = True
                    raise AssertionError(
                        f"{spec['name']}: producer exited before creating IPC file "
                        f"(rc={proc.returncode}, stdout={out!r}, stderr={err!r})"
                    )
                if time.monotonic() >= deadline:
                    raise AssertionError(f"{spec['name']}: timed out waiting for IPC file snapshot")
                time.sleep(0.005)
            data = ipc_path.read_bytes()
        finally:
            if not communicated:
                if proc.poll() is None:
                    proc.kill()
                proc.communicate()

        if len(data) < 12:
            raise AssertionError(f"{spec['name']}: unexpected SHM snapshot size {len(data)}")
        recorded_pid = struct.unpack("=i", data[8:12])[0]
        if recorded_pid != proc.pid:
            raise AssertionError(
                f"{spec['name']}: expected producer_pid {proc.pid} at offset 8, got {recorded_pid}"
            )
        return data


def verify_pair(spec, start_order, stale_bytes=None, stale_label="stale"):
    label = (
        f"{spec['name']} ({start_order}"
        + (f", {stale_label}" if stale_bytes is not None else "")
        + ")"
    )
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
        ipc_path = pathlib.Path(tmpdir) / ipc_file
        if ipc_path.exists():
            raise AssertionError(f"{label}: IPC file {ipc_path} was not cleaned up")
    print(f"PASS: {label}")


def verify_count_mismatch(spec, start_order):
    label = f"{spec['name']} (count_mismatch, {start_order})"
    with tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec['name']}_mismatch_") as tmpdir:
        prod_count = str(spec["count"])
        cons_count = str(spec["count"] + 1)
        prod_rc, prod_out, prod_err, cons_rc, cons_out, cons_err = run_pair(
            [str(spec["producer"]), prod_count],
            [str(spec["consumer"]), cons_count],
            cwd=tmpdir,
            start_order=start_order,
            ipc_file=spec["ipc_file"],
            timeout=5.0,
        )
        if prod_rc == 0 or cons_rc == 0:
            raise AssertionError(
                f"{label}: expected both processes to fail, got prod_rc={prod_rc}, cons_rc={cons_rc}\n"
                f"prod stdout={prod_out!r} stderr={prod_err!r}\n"
                f"cons stdout={cons_out!r} stderr={cons_err!r}"
            )
        if not prod_err.strip():
            raise AssertionError(f"{label}: expected non-empty producer stderr")
        if "Count mismatch" not in cons_err:
            raise AssertionError(f"{label}: expected 'Count mismatch' in consumer stderr: {cons_err!r}")
        ipc_path = pathlib.Path(tmpdir) / spec["ipc_file"]
        if ipc_path.exists():
            raise AssertionError(f"{label}: IPC file {ipc_path} was not cleaned up")
    print(f"PASS: {label}")


def verify_mode_mismatch(
    name, prod_bin, cons_bin, ipc_file, prod_args, cons_args, start_order, prod_stdin=None
):
    label = f"{name} (mode_mismatch {prod_args} vs {cons_args}, {start_order})"
    with tempfile.TemporaryDirectory(prefix=f"ipc_test_{name}_modemismatch_") as tmpdir:
        prod_rc, prod_out, prod_err, cons_rc, cons_out, cons_err = run_pair(
            [str(prod_bin)] + prod_args,
            [str(cons_bin)] + cons_args,
            cwd=tmpdir,
            start_order=start_order,
            ipc_file=ipc_file,
            prod_stdin=prod_stdin,
            timeout=5.0,
        )
        if prod_rc == 0 or cons_rc == 0:
            raise AssertionError(
                f"{label}: expected both processes to fail, got prod_rc={prod_rc}, cons_rc={cons_rc}\n"
                f"prod stdout={prod_out!r} stderr={prod_err!r}\n"
                f"cons stdout={cons_out!r} stderr={cons_err!r}"
            )
        if not prod_err.strip():
            raise AssertionError(f"{label}: expected non-empty producer stderr")
        if "Mode mismatch" not in cons_err:
            raise AssertionError(f"{label}: expected 'Mode mismatch' in consumer stderr: {cons_err!r}")
        ipc_path = pathlib.Path(tmpdir) / ipc_file
        if ipc_path.exists():
            raise AssertionError(f"{label}: IPC file {ipc_path} was not cleaned up")
    print(f"PASS: {label}")


def verify_invalid_args(specs):
    for spec in specs:
        for role, bin_path in (("producer", spec["producer"]), ("consumer", spec["consumer"])):
            with tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec['name']}_badarg_") as tmpdir:
                proc = subprocess.run(
                    [str(bin_path), " -1"],
                    cwd=tmpdir,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    timeout=5.0,
                )
                if proc.returncode == 0 or not proc.stderr.strip():
                    raise AssertionError(
                        f"{spec['name']} {role} accepted leading-space negative: "
                        f"rc={proc.returncode} stdout={proc.stdout!r} stderr={proc.stderr!r}"
                    )
    print("PASS: invalid leading-whitespace negative argument rejected by all binaries")


def verify_peer_never_arrives(specs, snapshots):
    """Run all single-peer startup-timeout checks in parallel so total wait stays ~10s."""
    cases = []
    with contextlib.ExitStack() as stack:
        for spec in specs:
            prod_dir = stack.enter_context(
                tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec['name']}_prod_alone_")
            )
            cases.append(
                {
                    "label": f"{spec['name']} (producer alone, peer never arrives)",
                    "cmd": [str(spec["producer"]), str(spec["count"])],
                    "cwd": prod_dir,
                    "ipc_file": spec["ipc_file"],
                    "expect_cleanup": True,
                    "err_substr": "timed out",
                }
            )

            cons_dir = stack.enter_context(
                tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec['name']}_cons_alone_")
            )
            cases.append(
                {
                    "label": f"{spec['name']} (consumer alone, peer never arrives)",
                    "cmd": [str(spec["consumer"]), str(spec["count"])],
                    "cwd": cons_dir,
                    "ipc_file": spec["ipc_file"],
                    "expect_cleanup": False,
                    "err_substr": "failed waiting for",
                }
            )

        # Also verify consumer alone refuses to attach to same-sized stale files (dead PID / bad magic).
        for spec_name, stale_key in (("mutex", "dead_pid"), ("ring_padded", "bad_magic")):
            spec = next(s for s in specs if s["name"] == spec_name)
            stale_dir = stack.enter_context(
                tempfile.TemporaryDirectory(prefix=f"ipc_test_{spec_name}_cons_stale_{stale_key}_")
            )
            (pathlib.Path(stale_dir) / spec["ipc_file"]).write_bytes(snapshots[spec_name][stale_key])
            cases.append(
                {
                    "label": f"{spec_name} (consumer alone, same-sized stale {stale_key})",
                    "cmd": [str(spec["consumer"]), str(spec["count"])],
                    "cwd": stale_dir,
                    "ipc_file": spec["ipc_file"],
                    "expect_cleanup": False,
                    "err_substr": "failed waiting for",
                }
            )

        procs = []
        for case in cases:
            proc = subprocess.Popen(
                case["cmd"],
                cwd=case["cwd"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append((case, proc))

        deadline = time.monotonic() + TIMEOUT_SECONDS
        communicated = set()
        try:
            for case, proc in procs:
                rem = max(0.1, deadline - time.monotonic())
                out, err = proc.communicate(timeout=rem)
                communicated.add(proc)
                if proc.returncode == 0:
                    raise AssertionError(
                        f"{case['label']}: expected non-zero exit, got 0\n"
                        f"stdout={out!r} stderr={err!r}"
                    )
                if case["err_substr"] not in err.lower():
                    raise AssertionError(
                        f"{case['label']}: expected {case['err_substr']!r} in stderr: {err!r}"
                    )
                if case["expect_cleanup"]:
                    ipc_path = pathlib.Path(case["cwd"]) / case["ipc_file"]
                    if ipc_path.exists():
                        raise AssertionError(
                            f"{case['label']}: IPC file {ipc_path} was not cleaned up"
                        )
                print(f"PASS: {case['label']}")
        except subprocess.TimeoutExpired:
            raise AssertionError(f"Peer-never-arrives batch timed out after {TIMEOUT_SECONDS}s")
        finally:
            for _, proc in procs:
                if proc not in communicated:
                    if proc.poll() is None:
                        proc.kill()
                    proc.communicate()


def main():
    for spec in PAIRS:
        for bin_path in (spec["producer"], spec["consumer"]):
            if not bin_path.exists():
                print(f"Missing binary: {bin_path}. Run `make all` first.", file=sys.stderr)
                return 1

    stale_payload = b"stale ipc file contents from earlier run\x00" * 16
    snapshots = {}

    for spec in PAIRS:
        dead_pid_bytes = capture_live_shm_snapshot(spec)
        bad_magic_bytes = b"\x00" * 8 + struct.pack("=i", os.getpid()) + dead_pid_bytes[12:]
        snapshots[spec["name"]] = {
            "dead_pid": dead_pid_bytes,
            "bad_magic": bad_magic_bytes,
        }

        verify_pair(spec, "producer_first")
        verify_pair(spec, "consumer_first")
        verify_pair(spec, "producer_first", stale_bytes=stale_payload, stale_label="stale-wrong-size")
        verify_pair(spec, "consumer_first", stale_bytes=stale_payload, stale_label="stale-wrong-size")
        verify_pair(spec, "consumer_first", stale_bytes=dead_pid_bytes, stale_label="stale-dead-pid")
        verify_pair(spec, "consumer_first", stale_bytes=bad_magic_bytes, stale_label="stale-bad-magic")
        verify_count_mismatch(spec, "producer_first")
        verify_count_mismatch(spec, "consumer_first")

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

    for name, prod_bin, cons_bin, ipc_file in (
        ("baseline", BUILD_DIR / "baseline_producer", BUILD_DIR / "baseline_consumer", "baseline_ipc_file"),
        ("mutex", BUILD_DIR / "mutex_producer", BUILD_DIR / "mutex_consumer", "mutex_ipc_file"),
    ):
        verify_mode_mismatch(
            name, prod_bin, cons_bin, ipc_file, ["--interactive"], ["10"], "producer_first", prod_stdin=""
        )
        verify_mode_mismatch(
            name, prod_bin, cons_bin, ipc_file, ["--interactive"], [], "consumer_first", prod_stdin=""
        )
        verify_mode_mismatch(
            name, prod_bin, cons_bin, ipc_file, ["10"], ["--interactive"], "producer_first"
        )

    verify_invalid_args(PAIRS)
    verify_peer_never_arrives(PAIRS, snapshots)

    print("All IPC tests passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
