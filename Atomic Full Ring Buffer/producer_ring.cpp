#include <chrono>
#include <cstdio>
#include <iomanip>
#include <iostream>
#include <new>
#include <string>
#include <thread>

#include "ipc_common_ring.h"

int main(int argc, char* argv[]) {
    uint64_t count = DEFAULT_RING_COUNT;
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
    if (ftruncate(fd, sizeof(SPSC_RingBuffer)) == -1) {
        perror("ftruncate failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }
    void* ptr = mmap(nullptr, sizeof(SPSC_RingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    SPSC_RingBuffer* ring = new (ptr) SPSC_RingBuffer();
    ring->producer_pid.store(static_cast<int32_t>(getpid()), std::memory_order_relaxed);
    ring->consumer_ready.store(false, std::memory_order_relaxed);
    ring->consumer_error.store(false, std::memory_order_relaxed);
    ring->target_count = count;
    ring->cache_line_size = static_cast<uint64_t>(CACHE_LINE_SIZE);
    ring->head.store(0, std::memory_order_relaxed);
    ring->tail.store(0, std::memory_order_relaxed);
    // Write magic last with release semantics before publishing the file
    ring->initialized.store(RING_MAGIC, std::memory_order_release);

    if (std::rename(tmp_path.c_str(), MMAP_FILE_PATH) != 0) {
        perror("rename failed");
        munmap(ptr, sizeof(SPSC_RingBuffer));
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(STARTUP_TIMEOUT_MS);
    while (!ring->consumer_ready.load(std::memory_order_acquire)) {
        if (ring->consumer_error.load(std::memory_order_acquire)) {
            std::cerr << "Ring producer aborting: consumer reported startup error" << std::endl;
            unlink(MMAP_FILE_PATH);
            ring->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SPSC_RingBuffer));
            close(fd);
            return 1;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "Ring producer timed out waiting for consumer" << std::endl;
            unlink(MMAP_FILE_PATH);
            ring->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SPSC_RingBuffer));
            close(fd);
            return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    auto start_time = std::chrono::steady_clock::now();

    uint64_t sent = 0;
    while (sent < count) {
        uint64_t current_head = ring->head.load(std::memory_order_relaxed);
        uint64_t current_tail = ring->tail.load(std::memory_order_acquire);
        if (current_head - current_tail >= RING_SIZE) {
            if (ring->consumer_error.load(std::memory_order_acquire)) {
                std::cerr << "Ring producer aborting: consumer reported error" << std::endl;
                munmap(ptr, sizeof(SPSC_RingBuffer));
                close(fd);
                unlink(MMAP_FILE_PATH);
                return 1;
            }
            continue;
        }
        uint64_t index = current_head & (RING_SIZE - 1);
        ring->buffer[index].data = sent;
        ring->head.store(current_head + 1, std::memory_order_release);
        sent++;
    }

    // Wait for consumer to drain all messages before stopping the timer
    auto drain_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(STARTUP_TIMEOUT_MS);
    uint64_t spins = 0;
    while (ring->tail.load(std::memory_order_acquire) < count) {
        if (ring->consumer_error.load(std::memory_order_acquire)) {
            std::cerr << "Ring producer aborting: consumer reported error" << std::endl;
            munmap(ptr, sizeof(SPSC_RingBuffer));
            close(fd);
            unlink(MMAP_FILE_PATH);
            return 1;
        }
        if ((++spins & 0xFFFF) == 0 && std::chrono::steady_clock::now() >= drain_deadline) {
            std::cerr << "Ring producer timed out waiting for consumer to drain" << std::endl;
            munmap(ptr, sizeof(SPSC_RingBuffer));
            close(fd);
            unlink(MMAP_FILE_PATH);
            return 1;
        }
    }

    auto end_time = std::chrono::steady_clock::now();
    double seconds = std::chrono::duration<double>(end_time - start_time).count();
    double msgs_per_sec = (seconds > 0.0) ? (static_cast<double>(count) / seconds) : 0.0;

    std::cout << "Sent " << count << " messages in " << seconds << " s ("
              << std::fixed << std::setprecision(2) << msgs_per_sec << " msgs/sec, "
              << (msgs_per_sec / 1'000'000.0) << " M msgs/sec)" << std::endl;

    munmap(ptr, sizeof(SPSC_RingBuffer));
    close(fd);
    unlink(MMAP_FILE_PATH);
    return 0;
}
