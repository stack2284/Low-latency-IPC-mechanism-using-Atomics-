# Low-Latency C++ Inter-Process Communication (IPC)

This project explores, implements, and benchmarks four different methods for Inter-Process Communication (IPC) on a single machine. The goal is to demonstrate the progressive journey from a simple, "naive" implementation to a highly-optimized, lock-free ring buffer.

The project proves that by understanding low-level OS and CPU architecture, we can achieve massive performance gains, moving from **millisecond-level latency** down to **nanoseconds**, and from low throughput to **over 26 million messages per second**.

---

## 🎯 Core Concepts Demonstrated

* **IPC:** Methods for separate processes to share data.
* **Memory-Mapped Files (`mmap`):** The core mechanism for creating a shared memory region backed by a file.
* **System Calls:** Expensive kernel requests (like `pthread_mutex_lock`) that we aim to eliminate.
* **Concurrency & Race Conditions:** Understanding why naive `bool` flags fail.
* **Mutexes (`pthread_mutex_t`):** The "safe but slow" OS-level solution using `PTHREAD_PROCESS_SHARED` to lock between processes.
* **Condition Variables (`pthread_cond_t`):** The "doorbell" mechanism to efficiently wait for data without burning 100% CPU.
* **Lock-Free Programming:** Using `std::atomic` to manage state without kernel locks.
* **Memory Ordering:** The `std::memory_order_release` and `std::memory_order_acquire` handshake, which forms a "lock-free mutex" at the hardware level.
* **SPSC Queue:** The "Single-Producer, Single-Consumer" design, which is the fastest queue model.
* **Cache-Line "False Sharing":** A deep hardware-level performance bug where two cores fight over the same cache line.
* **Cache-Line Padding (`alignas(128)`):** The fix for false sharing, which forces variables onto separate cache lines.

---

## 📂 Project Structure

This project is broken into four distinct "steps," each in its own folder. Each step builds upon the last.

* **`/baseline/`**
    * **Method:** A simple `bool` flag in shared memory (Step 1).
    * **Test:** A "ping-pong" benchmark.
    * **Problem:** This code is broken. It has critical race conditions (memory reordering) and is extremely slow, relying on `sleep()` to yield, which adds milliseconds of latency.

* **`/Process-Shared Mutex/`**
    * **Method:** A "safe but slow" implementation (Step 2) using a process-shared `pthread_mutex_t` and `pthread_cond_t`.
    * **Test:** A "ping-pong" latency benchmark.
    * **Pros:** 100% process-safe. The consumer waits efficiently (0% CPU) using `pthread_cond_wait`.
    * **Cons:** Every operation (`lock`, `wait`, `signal`, `unlock`) is a system call, which is a major performance bottleneck.

* **`/atomic/`**
    * **Method:** A "fast latency" lock-free implementation (Step 3). Replaces the mutex/condition with a single `std::atomic<bool>` flag.
    * **Test:** A "ping-pong" latency benchmark.
    * **Pros:** **Zero system calls** in the main loop. Uses the `release/acquire` memory ordering handshake to ensure safety.
    * **Cons:** It's a "blocking" single-slot queue. The producer cannot send a new message until the consumer has finished with the last one.

* **`/Atomic Full Ring Buffer/`**
    * **Method:** A "high throughput" lock-free SPSC ring buffer (Step 4).
    * **Test:** A "streaming" benchmark measuring millions of messages per second.
    * **Pros:** The "production-grade" solution. It's a non-blocking queue that allows the producer to "burst" thousands of messages.
    * **Optimization:** Uses `alignas(128)` to pad the atomic `head` and `tail` variables onto separate cache lines, fixing the "false sharing" performance bug.

---

## 🛠️ How to Build and Run

A master `Makefile` is provided in the root directory to build all versions. The `-O3` optimization flag is essential for all performance-critical code.

```bash
# To build all 4 versions of the project
make all

# To remove all compiled executables
make clean
```

## 📊 Performance Results


Benchmark 1: Round-Trip Latency (Ping-Pong)

This test measures the time for a single message to go from "ping" to "pong" and back. Lower is better.


Benchmarks were run on a **MacBook Pro (Apple M4, 14 Cores)**.

### Benchmark 1: Round-Trip Latency (Ping-Pong)

This test measures the time for a single message to go from "ping" to "pong" and back. **Lower is better.**

| IPC Method | Median RTT (p50) | Performance Improvement |
| :--- | :--- | :--- |
| 1. Naive (`bool` + `sleep`) | `~2,100,000 ns` (2.1 ms) | `1x` (Baseline) |
| 2. Mutex (`pthread_mutex_t`) | `~15,000 ns` (15.0 µs) | `~140x faster` |
| 3. Lock-Free (Single Slot) | `~700 ns` (0.7 µs) | **`~3,000x` faster** |

**Latency Analysis:**
The `pthread_mutex_t` version was slow because every round-trip required multiple system calls (microseconds). The lock-free version eliminated *all* system calls from the loop, replacing them with a nanosecond-level `release/acquire` hardware handshake.

### Benchmark 2: Streaming Throughput (Ring Buffer)

This test measures how many messages per second can be streamed from producer to consumer using the SPSC ring buffer. **Higher is better.**

| Ring Buffer Version | Flags | Throughput (Millions of Msgs/sec) | Performance |
| :--- | :--- | :--- | :--- |
| **Unoptimized (False Sharing)** | `-O3` | **~17 Million msgs/sec** | `1.0x` (Baseline) |
| **Optimized (Cache Padded)** | `-O3` | **~26 Million msgs/sec** | **`~1.53x` faster** |