#include <algorithm>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <new>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "ipc_common.h"

inline uint64_t now_ns() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

int main(int argc, char* argv[]) {
    uint64_t count = DEFAULT_ATOMIC_COUNT;
    if (argc > 2) {
        std::cerr << "Usage: " << argv[0] << " [count]" << std::endl;
        return 1;
    }
    if (argc == 2 && !parse_positive_uint64(argv[1], count)) {
        std::cerr << "Invalid count: " << argv[1] << std::endl;
        return 1;
    }

    std::string tmp_path = std::string(MMAP_FILE_PATH) + ".tmp." + std::to_string(getpid());
    unlink(tmp_path.c_str());

    int fd = open(tmp_path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd == -1) {
        perror("open failed");
        return 1;
    }
    if (ftruncate(fd, sizeof(SharedMemory)) == -1) {
        perror("ping: ftruncate failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    void* ptr = mmap(nullptr, sizeof(SharedMemory), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    SharedMemory* shm = new (ptr) SharedMemory();
    shm->producer_pid.store(static_cast<int32_t>(getpid()), std::memory_order_relaxed);
    shm->consumer_ready.store(false, std::memory_order_relaxed);
    shm->error.store(false, std::memory_order_relaxed);
    shm->target_count = count;
    shm->ping_to_pong.ready.store(false, std::memory_order_relaxed);
    shm->pong_to_ping.ready.store(false, std::memory_order_relaxed);
    // Write magic last with release semantics before publishing the file
    shm->initialized.store(ATOMIC_MAGIC, std::memory_order_release);

    if (std::rename(tmp_path.c_str(), MMAP_FILE_PATH) != 0) {
        perror("rename failed");
        munmap(ptr, sizeof(SharedMemory));
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(STARTUP_TIMEOUT_MS);
    while (!shm->consumer_ready.load(std::memory_order_acquire)) {
        if (shm->error.load(std::memory_order_acquire)) {
            std::cerr << "Ping aborting: pong reported startup error" << std::endl;
            unlink(MMAP_FILE_PATH);
            shm->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SharedMemory));
            close(fd);
            return 1;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "Ping timed out waiting for pong" << std::endl;
            unlink(MMAP_FILE_PATH);
            shm->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SharedMemory));
            close(fd);
            return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::vector<int64_t> latencies;
    latencies.reserve(static_cast<size_t>(count));

    for (uint64_t i = 0; i < count; ++i) {
        // Wait until outgoing slot is cleared by pong (acquire) before writing
        while (shm->ping_to_pong.ready.load(std::memory_order_acquire)) {
            if (shm->error.load(std::memory_order_acquire)) {
                std::cerr << "Ping aborting: pong reported error" << std::endl;
                munmap(ptr, sizeof(SharedMemory));
                close(fd);
                unlink(MMAP_FILE_PATH);
                return 1;
            }
        }
        uint64_t time_start = now_ns();
        shm->ping_to_pong.msg.seq = i;
        shm->ping_to_pong.msg.timestamp = time_start;
        shm->ping_to_pong.ready.store(true, std::memory_order_release);

        // Wait until pong publishes the reply (acquire)
        while (!shm->pong_to_ping.ready.load(std::memory_order_acquire)) {
            if (shm->error.load(std::memory_order_acquire)) {
                std::cerr << "Ping aborting: pong reported error" << std::endl;
                munmap(ptr, sizeof(SharedMemory));
                close(fd);
                unlink(MMAP_FILE_PATH);
                return 1;
            }
        }
        Message reply = shm->pong_to_ping.msg;
        // Clear incoming ready with release only after reading the message
        shm->pong_to_ping.ready.store(false, std::memory_order_release);
        uint64_t time_end = now_ns();

        if (reply.seq != i) {
            std::cerr << "Ping sequence mismatch: expected " << i << ", got " << reply.seq
                      << std::endl;
            shm->error.store(true, std::memory_order_release);
            munmap(ptr, sizeof(SharedMemory));
            close(fd);
            unlink(MMAP_FILE_PATH);
            return 1;
        }

        latencies.push_back(static_cast<int64_t>(time_end - time_start));
    }

    std::sort(latencies.begin(), latencies.end());

    size_t n = latencies.size();
    int64_t sum = std::accumulate(latencies.begin(), latencies.end(), int64_t{0});
    int64_t avg = sum / static_cast<int64_t>(n);
    int64_t min_ns = latencies[0];
    int64_t max_ns = latencies.back();
    int64_t p50 = latencies[(n - 1) * 50 / 100];
    int64_t p99 = latencies[(n - 1) * 99 / 100];
    int64_t p999 = latencies[(n - 1) * 999 / 1000];

    std::cout << "--- Lock-Free IPC Benchmark (" << count << " iterations) ---" << std::endl;
    std::cout << "Avg RTT: " << avg << " ns" << std::endl;
    std::cout << "Min RTT: " << min_ns << " ns" << std::endl;
    std::cout << "p50 RTT: " << p50 << " ns (Median)" << std::endl;
    std::cout << "p99 RTT: " << p99 << " ns" << std::endl;
    std::cout << "p999 RTT: " << p999 << " ns" << std::endl;
    std::cout << "Max RTT: " << max_ns << " ns" << std::endl;

    munmap(ptr, sizeof(SharedMemory));
    close(fd);
    unlink(MMAP_FILE_PATH);
    return 0;
}
