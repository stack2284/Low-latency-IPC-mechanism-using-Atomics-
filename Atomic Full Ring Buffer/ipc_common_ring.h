#pragma once

#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

#ifndef CACHE_LINE_SIZE
#define CACHE_LINE_SIZE 128
#endif

#if CACHE_LINE_SIZE > 0
#define CACHE_ALIGN alignas(CACHE_LINE_SIZE)
#else
#define CACHE_ALIGN
#endif

static constexpr const char* MMAP_FILE_PATH = "./ring_ipc_file";
static constexpr uint64_t RING_MAGIC = 0x4950435F52494E47ULL;
static constexpr uint64_t DEFAULT_RING_COUNT = 10000000;
static constexpr int STARTUP_TIMEOUT_MS = 10000;

struct Message {
    uint64_t data;
};

// The size of the ring buffer. Must be a power of 2 for fast modulo (head & (RING_SIZE - 1)).
static constexpr uint64_t RING_SIZE = 16384;
static_assert((RING_SIZE & (RING_SIZE - 1)) == 0, "RING_SIZE must be a power of 2");

struct CACHE_ALIGN SPSC_RingBuffer {
    // --- Control / Startup Section ---
    CACHE_ALIGN std::atomic<uint64_t> initialized;
    std::atomic<int32_t> producer_pid;
    std::atomic<bool> consumer_ready;
    std::atomic<bool> consumer_error;
    uint64_t target_count;
    uint64_t cache_line_size;

    // --- Producer-Only Section ---
    CACHE_ALIGN std::atomic<uint64_t> head;

    // --- Consumer-Only Section ---
    CACHE_ALIGN std::atomic<uint64_t> tail;

    // --- Ring Buffer Storage (aligned away from tail to avoid false sharing) ---
    CACHE_ALIGN Message buffer[RING_SIZE];
};

enum class AttachResult {
    Ok,
    WaitFailed,
    CountMismatch,
};

static_assert(std::atomic<uint64_t>::is_always_lock_free, "atomic<uint64_t> must be lock-free");
static_assert(std::atomic<int32_t>::is_always_lock_free, "atomic<int32_t> must be lock-free");
static_assert(std::atomic<bool>::is_always_lock_free, "atomic<bool> must be lock-free");

inline bool parse_positive_uint64(const char* str, uint64_t& out) {
    if (str == nullptr || !std::isdigit(static_cast<unsigned char>(str[0]))) {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    unsigned long long val = std::strtoull(str, &end, 10);
    if (errno != 0 || end == str || *end != '\0' || val == 0) {
        return false;
    }
    out = static_cast<uint64_t>(val);
    return true;
}

inline bool is_process_alive(int32_t pid) {
    if (pid <= 0) {
        return false;
    }
    if (kill(static_cast<pid_t>(pid), 0) == 0) {
        return true;
    }
    return errno == EPERM;
}

inline AttachResult wait_for_producer(
    const char* path,
    int timeout_ms,
    bool has_count,
    uint64_t expected_count,
    int& out_fd,
    SPSC_RingBuffer*& out_ptr,
    uint64_t& out_producer_count) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        int fd = open(path, O_RDWR);
        if (fd != -1) {
            struct stat st {};
            if (fstat(fd, &st) == 0 && st.st_size >= 0 &&
                static_cast<size_t>(st.st_size) == sizeof(SPSC_RingBuffer)) {
                void* ptr = mmap(nullptr, sizeof(SPSC_RingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
                if (ptr != MAP_FAILED) {
                    auto* ring = static_cast<SPSC_RingBuffer*>(ptr);
                    uint64_t magic = ring->initialized.load(std::memory_order_acquire);
                    int32_t pid = ring->producer_pid.load(std::memory_order_acquire);
                    struct stat path_st {};
                    bool same_file = (stat(path, &path_st) == 0 &&
                                      path_st.st_ino == st.st_ino &&
                                      path_st.st_dev == st.st_dev);
                    if (magic == RING_MAGIC &&
                        ring->cache_line_size == static_cast<uint64_t>(CACHE_LINE_SIZE) &&
                        is_process_alive(pid) &&
                        same_file) {
                        if (!ring->consumer_ready.load(std::memory_order_acquire)) {
                            uint64_t prod_count = ring->target_count;
                            if (has_count && prod_count != 0 && expected_count != prod_count) {
                                out_producer_count = prod_count;
                                ring->consumer_error.store(true, std::memory_order_release);
                                munmap(ptr, sizeof(SPSC_RingBuffer));
                                close(fd);
                                return AttachResult::CountMismatch;
                            }
                            bool expected = false;
                            if (ring->consumer_ready.compare_exchange_strong(
                                    expected, true, std::memory_order_acq_rel)) {
                                out_fd = fd;
                                out_ptr = ring;
                                out_producer_count = prod_count;
                                return AttachResult::Ok;
                            }
                        }
                    }
                    munmap(ptr, sizeof(SPSC_RingBuffer));
                }
            }
            close(fd);
        } else if (errno != ENOENT) {
            return AttachResult::WaitFailed;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    errno = ETIMEDOUT;
    return AttachResult::WaitFailed;
}
