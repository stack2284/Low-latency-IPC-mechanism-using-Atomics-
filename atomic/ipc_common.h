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

static constexpr const char* MMAP_FILE_PATH = "./atomic_ipc_file";
static constexpr uint64_t ATOMIC_MAGIC = 0x4950435F41544F4DULL;
static constexpr uint64_t DEFAULT_ATOMIC_COUNT = 100000;
static constexpr int STARTUP_TIMEOUT_MS = 10000;

struct Message {
    uint64_t seq;
    uint64_t timestamp;
};

// Pad each directional channel onto its own cache line to prevent false sharing.
struct alignas(CACHE_LINE_SIZE) SPSC_Slot {
    Message msg;
    std::atomic<bool> ready;
};

struct alignas(CACHE_LINE_SIZE) SharedMemory {
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> initialized;
    std::atomic<int32_t> producer_pid;
    std::atomic<bool> consumer_ready;
    std::atomic<bool> error;
    uint64_t target_count;

    alignas(CACHE_LINE_SIZE) SPSC_Slot ping_to_pong;
    alignas(CACHE_LINE_SIZE) SPSC_Slot pong_to_ping;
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
    SharedMemory*& out_ptr,
    uint64_t& out_producer_count) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        int fd = open(path, O_RDWR);
        if (fd != -1) {
            struct stat st {};
            if (fstat(fd, &st) == 0 && st.st_size >= 0 &&
                static_cast<size_t>(st.st_size) == sizeof(SharedMemory)) {
                void* ptr = mmap(nullptr, sizeof(SharedMemory), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
                if (ptr != MAP_FAILED) {
                    auto* shm = static_cast<SharedMemory*>(ptr);
                    uint64_t magic = shm->initialized.load(std::memory_order_acquire);
                    int32_t pid = shm->producer_pid.load(std::memory_order_acquire);
                    struct stat path_st {};
                    bool same_file = (stat(path, &path_st) == 0 &&
                                      path_st.st_ino == st.st_ino &&
                                      path_st.st_dev == st.st_dev);
                    if (magic == ATOMIC_MAGIC && is_process_alive(pid) && same_file) {
                        if (!shm->consumer_ready.load(std::memory_order_acquire)) {
                            uint64_t prod_count = shm->target_count;
                            if (has_count && prod_count != 0 && expected_count != prod_count) {
                                out_producer_count = prod_count;
                                shm->error.store(true, std::memory_order_release);
                                munmap(ptr, sizeof(SharedMemory));
                                close(fd);
                                return AttachResult::CountMismatch;
                            }
                            bool expected = false;
                            if (shm->consumer_ready.compare_exchange_strong(
                                    expected, true, std::memory_order_acq_rel)) {
                                out_fd = fd;
                                out_ptr = shm;
                                out_producer_count = prod_count;
                                return AttachResult::Ok;
                            }
                        }
                    }
                    munmap(ptr, sizeof(SharedMemory));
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
