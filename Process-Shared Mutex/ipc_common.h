#pragma once

#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

static constexpr const char* MMAP_FILE_PATH = "./mutex_ipc_file";
static constexpr uint64_t MUTEX_MAGIC = 0x4950435F4D555445ULL;
static constexpr uint64_t DEFAULT_MUTEX_COUNT = 10000;
static constexpr int STARTUP_TIMEOUT_MS = 10000;

struct SharedData {
    std::atomic<uint64_t> initialized;
    std::atomic<int32_t> producer_pid;
    std::atomic<bool> consumer_ready;
    std::atomic<bool> consumer_done;
    std::atomic<bool> consumer_error;
    bool interactive;
    uint64_t target_count;

    pthread_mutex_t mutex;
    pthread_cond_t cond_req;
    pthread_cond_t cond_ack;
    bool new_data;
    bool ack_ready;
    bool done;
    bool producer_error;
    uint64_t number;
};

enum class AttachResult {
    Ok,
    WaitFailed,
    ModeMismatch,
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
    bool expected_interactive,
    bool has_count,
    uint64_t expected_count,
    int& out_fd,
    SharedData*& out_ptr,
    bool& out_producer_interactive,
    uint64_t& out_producer_count) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        int fd = open(path, O_RDWR);
        if (fd != -1) {
            struct stat st {};
            if (fstat(fd, &st) == 0 && st.st_size >= 0 &&
                static_cast<size_t>(st.st_size) == sizeof(SharedData)) {
                void* ptr = mmap(nullptr, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
                if (ptr != MAP_FAILED) {
                    auto* shared = static_cast<SharedData*>(ptr);
                    uint64_t magic = shared->initialized.load(std::memory_order_acquire);
                    int32_t pid = shared->producer_pid.load(std::memory_order_acquire);
                    struct stat path_st {};
                    bool same_file = (stat(path, &path_st) == 0 &&
                                      path_st.st_ino == st.st_ino &&
                                      path_st.st_dev == st.st_dev);
                    if (magic == MUTEX_MAGIC && is_process_alive(pid) && same_file) {
                        if (!shared->consumer_ready.load(std::memory_order_acquire)) {
                            bool prod_interactive = shared->interactive;
                            uint64_t prod_count = shared->target_count;
                            if (expected_interactive != prod_interactive) {
                                out_producer_interactive = prod_interactive;
                                out_producer_count = prod_count;
                                shared->consumer_error.store(true, std::memory_order_release);
                                munmap(ptr, sizeof(SharedData));
                                close(fd);
                                return AttachResult::ModeMismatch;
                            }
                            if (!expected_interactive && has_count && prod_count != 0 &&
                                expected_count != prod_count) {
                                out_producer_interactive = prod_interactive;
                                out_producer_count = prod_count;
                                shared->consumer_error.store(true, std::memory_order_release);
                                munmap(ptr, sizeof(SharedData));
                                close(fd);
                                return AttachResult::CountMismatch;
                            }
                            bool expected = false;
                            if (shared->consumer_ready.compare_exchange_strong(
                                    expected, true, std::memory_order_acq_rel)) {
                                out_fd = fd;
                                out_ptr = shared;
                                out_producer_interactive = prod_interactive;
                                out_producer_count = prod_count;
                                return AttachResult::Ok;
                            }
                        }
                    }
                    munmap(ptr, sizeof(SharedData));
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
