# Low-Latency C++ Inter-Process Communication (IPC)

## What it is

This repository implements and benchmarks four single-machine inter-process communication (IPC) methods in C++, each communicating through a file-backed `mmap` shared-memory region. It progresses from a sleep-polled flag baseline, to a process-shared POSIX mutex and condition variables, to a lock-free atomic ping-pong slot pair, to a single-producer single-consumer (SPSC) lock-free ring buffer. All four pairs share a file-publication startup handshake, check sequence numbers at runtime, and are covered by Python standard-library test and benchmark scripts.

## How it works

All four producers create a temporary file with a process ID suffix, size it with `ftruncate`, map it with `mmap` (`MAP_SHARED`), initialize its fields, store a magic value with release semantics, and publish it with `rename`. Consumers poll for the file, verify its size, magic value, producer PID liveness (`kill(pid, 0)`), and inode/device identity (plus `cache_line_size` in the ring buffer), validate the requested count (and interactive mode where supported) before claiming `consumer_ready` via `compare_exchange_strong`, and signal an error flag on mismatch or sequence error so neither peer hangs.

- **Baseline (`baseline/`):** Uses `std::atomic<bool>` `req_ready` and `ack_ready` flags with `release`/`acquire` ordering and a `uint64_t` payload. Both processes poll with `std::this_thread::sleep_for`. Supports `--interactive`.
- **Process-Shared Mutex (`Process-Shared Mutex/`):** Uses one `pthread_mutex_t` and two `pthread_cond_t` (`cond_req`, `cond_ack`) initialized with `PTHREAD_PROCESS_SHARED`. Both sides synchronize under the mutex and block in `pthread_cond_wait` rather than polling. Supports `--interactive`.
- **Atomic Ping-Pong (`atomic/`):** Uses two directional `SPSC_Slot` channels (`ping_to_pong` and `pong_to_ping`), each holding a `Message` (`seq`, `timestamp`) and `std::atomic<bool> ready`, aligned to `CACHE_LINE_SIZE` (default `128`). Both processes busy-wait with `acquire` loads and clear or publish `ready` with `release` stores after accessing the message, avoiding syscalls inside the loop.
- **SPSC Ring Buffer (`Atomic Full Ring Buffer/`):** Uses a fixed power-of-two array indexed by monotonic `head` (producer-owned) and `tail` (consumer-owned) atomics. The producer checks `head - tail` before writing and times until `tail` reaches the full message count. The consumer checks every value against its expected sequence index and sets `consumer_error` on a mismatch or count mismatch. Built both padded (`CACHE_LINE_SIZE=128`, applying `alignas(128)` to the control section, `head`, `tail`, and `buffer`) and unpadded (`CACHE_LINE_SIZE=0`).

## Quick start

Commands from `Makefile` (compiled with `-O3 -g -Wall -Wextra -pthread`, plus `-lrt` on Linux):

```bash
make all                # build all binaries into build/
make baseline           # build/baseline_producer, build/baseline_consumer
make mutex              # build/mutex_producer, build/mutex_consumer
make atomic_pingpong    # build/atomic_ping, build/atomic_pong
make atomic_ringbuffer  # padded (CACHE_LINE_SIZE=128) and unpadded (CACHE_LINE_SIZE=0) ring binaries
make test               # run tests/test_ipc.py (depends on all)
make bench              # run scripts/bench.py (depends on all)
make clean              # remove build/ and ./*_ipc_file*
```

Override `CXX`, `PYTHON`, or `CACHE_LINE_SIZE` on the command line (for example, `make atomic_ringbuffer CACHE_LINE_SIZE=128`).

## Tests

`make test` runs `tests/test_ipc.py` using only the Python standard library. It covers all five binary pairs (`baseline`, `mutex`, `atomic`, `ring_padded`, `ring_unpadded`) across both start orders (`producer_first` and `consumer_first`), ring wraparound above `RING_SIZE` (`50000` messages), wrong-sized and same-sized stale IPC files (bad magic and dead producer PID), `--interactive` runs and mode mismatches for `baseline` and `mutex`, mismatched counts, invalid leading-whitespace negative arguments, and single-peer startup timeouts when the peer never arrives. Each check runs in a temporary directory and confirms exit codes, expected output, and IPC file cleanup.

## Benchmark

Command: `make bench` (runs `scripts/bench.py`).
Machine: Apple M4 Pro, 14 cores, Apple clang 21, macOS, 2026-12-27.
Results are medians of 5 runs.

| Benchmark | Round Trips | Median p50 RTT (ns) | Median p99 RTT (ns) |
| :--- | ---: | ---: | ---: |
| Baseline (sleep poll) | 200 | 1,266,250 | 2,543,792 |
| Process-Shared Mutex | 10,000 | 7,167 | 11,834 |
| Atomic Ping-Pong | 100,000 | 125 | 167 |

| Variant | Messages | Median Throughput (msgs/sec) | Median Throughput (M msgs/sec) |
| :--- | ---: | ---: | ---: |
| Ring Buffer (unpadded, CACHE_LINE_SIZE=0) | 10,000,000 | 31,128,744 | 31.13 |
| Ring Buffer (padded, CACHE_LINE_SIZE=128) | 10,000,000 | 21,939,997 | 21.94 |

## How to read the numbers

- Baseline latency is dominated by its sleep interval, not by shared-memory access cost.
- Process-Shared Mutex blocks in the kernel via `pthread_cond_wait` and wakes via `pthread_cond_signal`; its RTT sits in microseconds. Atomic Ping-Pong busy-waits in user space with no syscalls in the loop, so its RTT sits in nanoseconds at the cost of active CPU usage.
- Ring buffer timing starts after the consumer handshake and stops only after the consumer has drained all messages (`tail` reaches `count`).
- The old claim that cache-line padding makes the ring buffer 1.53x faster is not reproduced here. In 4 separate benchmark runs on this machine, the padded ring (`CACHE_LINE_SIZE=128`) was always slower (21.9 to 22.0 M msgs/s) than the unpadded one (`CACHE_LINE_SIZE=0`, 28.9 to 31.1 M msgs/s). No proven cause is claimed for this difference.

## Project layout

```text
Makefile                       Build, test, bench, and clean targets
baseline/                      ipc_common.h, producer.cpp, consumer.cpp
Process-Shared Mutex/          ipc_common.h, producer.cpp, consumer.cpp
atomic/                        ipc_common.h, ping.cpp, pong.cpp
Atomic Full Ring Buffer/       ipc_common_ring.h, producer_ring.cpp, consumer_ring.cpp
tests/test_ipc.py              Integration tests (standard library only)
scripts/bench.py               Median-of-5 benchmark runner
LICENSE                        MIT License
```

## Known limits

- Single-machine, single-producer/single-consumer only.
- No CPU pinning on macOS, and the code sets no CPU affinity on any platform, so core placement varies across runs.
- `atomic/` and `Atomic Full Ring Buffer/` busy-wait continuously while running.
- IPC file paths are relative to the current working directory (`./baseline_ipc_file`, `./mutex_ipc_file`, `./atomic_ipc_file`, `./ring_ipc_file`). Both processes must share a working directory, and concurrent pairs of the same type cannot share one.
- Normal exit unlinks the IPC file, but a killed or crashed producer can leave it on disk until overwritten or removed with `make clean`.
- `scripts/bench.py` reports medians of 5 runs without warmup runs, dispersion, or confidence intervals.
- Compilation requires lock-free `std::atomic<uint64_t>`, `std::atomic<int32_t>`, and `std::atomic<bool>`.
- None of the four main send/receive loops have an overall timeout after startup (only the ring producer's drain wait and the mutex producer's `consumer_done` wait time out).

## Earlier results (not reproduced)

The previous version of this README reported the numbers below on a **MacBook Pro (Apple M4, 14 Cores)** (compiler version, date, and run count were not recorded). They are kept for context only and are not reproduced by the current code.

| Benchmark | Earlier Result | Earlier Comparison |
| :--- | ---: | :--- |
| Naive (`bool` + `sleep`) | ~2,100,000 ns (2.1 ms) | 1x (baseline) |
| Mutex (`pthread_mutex_t`) | ~15,000 ns (15.0 µs) | ~140x faster |
| Lock-Free (Single Slot) | ~700 ns (0.7 µs) | ~3,000x faster |
| Ring Buffer (unoptimized, `-O3`) | ~17 M msgs/sec | 1.0x (baseline) |
| Ring Buffer (cache padded, `-O3`) | ~26 M msgs/sec | ~1.53x faster |

Fixed since that version: a race in the atomic ping-pong handshake (now two separate directional slots cleared only after reading), startup races (atomic temp-file rename publication, magic sentinel, PID liveness and inode checks, and `consumer_ready` compare-exchange), and a `Makefile` that did not run.

## Licence

MIT License. See [LICENSE](LICENSE).
