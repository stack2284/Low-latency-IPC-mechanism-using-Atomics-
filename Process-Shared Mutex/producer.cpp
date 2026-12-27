#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <new>
#include <string>
#include <thread>
#include <vector>

#include "ipc_common.h"

namespace {

bool check_pthread(int rc, const char* fn) {
    if (rc != 0) {
        std::cerr << fn << " failed: " << std::strerror(rc) << std::endl;
        return false;
    }
    return true;
}

bool init_sync_primitives(SharedData* shared_data) {
    pthread_mutexattr_t mutex_attr;
    if (!check_pthread(pthread_mutexattr_init(&mutex_attr), "pthread_mutexattr_init")) {
        return false;
    }
    if (!check_pthread(pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED),
                       "pthread_mutexattr_setpshared")) {
        pthread_mutexattr_destroy(&mutex_attr);
        return false;
    }
    int rc = pthread_mutex_init(&shared_data->mutex, &mutex_attr);
    int destroy_rc = pthread_mutexattr_destroy(&mutex_attr);
    if (!check_pthread(rc, "pthread_mutex_init")) {
        return false;
    }
    if (!check_pthread(destroy_rc, "pthread_mutexattr_destroy")) {
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }

    pthread_condattr_t cond_attr;
    if (!check_pthread(pthread_condattr_init(&cond_attr), "pthread_condattr_init")) {
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }
    if (!check_pthread(pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED),
                       "pthread_condattr_setpshared")) {
        pthread_condattr_destroy(&cond_attr);
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }
    int req_rc = pthread_cond_init(&shared_data->cond_req, &cond_attr);
    int ack_rc = (req_rc == 0) ? pthread_cond_init(&shared_data->cond_ack, &cond_attr) : 0;
    int cond_destroy_rc = pthread_condattr_destroy(&cond_attr);

    if (!check_pthread(req_rc, "pthread_cond_init(cond_req)")) {
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }
    if (!check_pthread(ack_rc, "pthread_cond_init(cond_ack)")) {
        pthread_cond_destroy(&shared_data->cond_req);
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }
    if (!check_pthread(cond_destroy_rc, "pthread_condattr_destroy")) {
        pthread_cond_destroy(&shared_data->cond_ack);
        pthread_cond_destroy(&shared_data->cond_req);
        pthread_mutex_destroy(&shared_data->mutex);
        return false;
    }
    return true;
}

void destroy_sync_primitives(SharedData* shared_data) {
    check_pthread(pthread_cond_destroy(&shared_data->cond_ack), "pthread_cond_destroy(cond_ack)");
    check_pthread(pthread_cond_destroy(&shared_data->cond_req), "pthread_cond_destroy(cond_req)");
    check_pthread(pthread_mutex_destroy(&shared_data->mutex), "pthread_mutex_destroy");
}

bool wait_consumer_done(SharedData* shared_data, int timeout_ms) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (!shared_data->consumer_done.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

void abort_before_loop(SharedData* shared_data, int fd) {
    unlink(MMAP_FILE_PATH);
    shared_data->initialized.store(0, std::memory_order_release);
    bool expected = false;
    if (shared_data->consumer_ready.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel)) {
        destroy_sync_primitives(shared_data);
    } else {
        if (check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
            shared_data->producer_error = true;
            check_pthread(pthread_cond_signal(&shared_data->cond_req), "pthread_cond_signal");
            check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock");
        }
        if (wait_consumer_done(shared_data, 2000)) {
            destroy_sync_primitives(shared_data);
        }
    }
    munmap(shared_data, sizeof(SharedData));
    close(fd);
}

}  // namespace

int main(int argc, char* argv[]) {
    bool interactive = false;
    uint64_t count = DEFAULT_MUTEX_COUNT;

    if (argc > 2) {
        std::cerr << "Usage: " << argv[0] << " [count | --interactive]" << std::endl;
        return 1;
    }
    if (argc == 2) {
        if (std::strcmp(argv[1], "--interactive") == 0) {
            interactive = true;
            count = 0;
        } else if (!parse_positive_uint64(argv[1], count)) {
            std::cerr << "Invalid argument: " << argv[1] << std::endl;
            std::cerr << "Usage: " << argv[0] << " [count | --interactive]" << std::endl;
            return 1;
        }
    }

    std::string tmp_path = std::string(MMAP_FILE_PATH) + ".tmp." + std::to_string(getpid());
    unlink(tmp_path.c_str());

    int fd = open(tmp_path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd == -1) {
        perror("open failed");
        return 1;
    }

    if (ftruncate(fd, sizeof(SharedData)) == -1) {
        perror("ftruncate failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    void* ptr = mmap(nullptr, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    SharedData* shared_data = new (ptr) SharedData();
    if (!init_sync_primitives(shared_data)) {
        munmap(ptr, sizeof(SharedData));
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    shared_data->producer_pid.store(static_cast<int32_t>(getpid()), std::memory_order_relaxed);
    shared_data->consumer_ready.store(false, std::memory_order_relaxed);
    shared_data->consumer_done.store(false, std::memory_order_relaxed);
    shared_data->consumer_error.store(false, std::memory_order_relaxed);
    shared_data->interactive = interactive;
    shared_data->target_count = count;
    shared_data->new_data = false;
    shared_data->ack_ready = false;
    shared_data->done = false;
    shared_data->producer_error = false;
    shared_data->number = 0;
    // Write magic last with release semantics before publishing the file
    shared_data->initialized.store(MUTEX_MAGIC, std::memory_order_release);

    if (std::rename(tmp_path.c_str(), MMAP_FILE_PATH) != 0) {
        perror("rename failed");
        destroy_sync_primitives(shared_data);
        munmap(ptr, sizeof(SharedData));
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    int exit_code = 0;

    if (interactive) {
        std::cout << "_____________________________________________________" << std::endl;
        std::cout << "Producer started (interactive). Waiting for consumer..." << std::endl;
        std::cout << "_____________________________________________________" << std::endl;
        while (!shared_data->consumer_ready.load(std::memory_order_acquire)) {
            if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                std::cerr << "Producer aborting: consumer reported startup error" << std::endl;
                abort_before_loop(shared_data, fd);
                return 1;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        std::cout << "Consumer connected. Press Enter to send (Ctrl-D to quit)." << std::endl;

        std::string line;
        while (std::getline(std::cin, line)) {
            if (!check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
                exit_code = 1;
                break;
            }
            while (shared_data->new_data &&
                   !shared_data->consumer_error.load(std::memory_order_acquire)) {
                if (!check_pthread(pthread_cond_wait(&shared_data->cond_ack, &shared_data->mutex),
                                   "pthread_cond_wait")) {
                    pthread_mutex_unlock(&shared_data->mutex);
                    exit_code = 1;
                    break;
                }
            }
            if (exit_code != 0) {
                break;
            }
            if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                pthread_mutex_unlock(&shared_data->mutex);
                std::cerr << "Producer aborting: consumer reported error" << std::endl;
                exit_code = 1;
                break;
            }
            shared_data->number++;
            shared_data->new_data = true;
            std::cout << "Producer sent: " << shared_data->number << std::endl;
            if (!check_pthread(pthread_cond_signal(&shared_data->cond_req), "pthread_cond_signal")) {
                pthread_mutex_unlock(&shared_data->mutex);
                exit_code = 1;
                break;
            }
            if (!check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock")) {
                exit_code = 1;
                break;
            }
        }

        if (exit_code == 0 && shared_data->consumer_error.load(std::memory_order_acquire)) {
            std::cerr << "Producer aborting: consumer reported error" << std::endl;
            exit_code = 1;
        }

        if (check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
            if (exit_code == 0) {
                shared_data->done = true;
            } else {
                shared_data->producer_error = true;
            }
            check_pthread(pthread_cond_signal(&shared_data->cond_req), "pthread_cond_signal");
            check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock");
        }

        if (wait_consumer_done(shared_data, 2000)) {
            destroy_sync_primitives(shared_data);
        }
        munmap(ptr, sizeof(SharedData));
        close(fd);
        unlink(MMAP_FILE_PATH);
        return exit_code;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(STARTUP_TIMEOUT_MS);
    while (!shared_data->consumer_ready.load(std::memory_order_acquire)) {
        if (shared_data->consumer_error.load(std::memory_order_acquire)) {
            std::cerr << "Producer aborting: consumer reported startup error" << std::endl;
            abort_before_loop(shared_data, fd);
            return 1;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "Producer timed out waiting for consumer" << std::endl;
            abort_before_loop(shared_data, fd);
            return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::vector<int64_t> latencies;
    latencies.reserve(static_cast<size_t>(count));

    for (uint64_t i = 1; i <= count; ++i) {
        auto t0 = std::chrono::steady_clock::now();

        if (!check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
            exit_code = 1;
            break;
        }
        if (shared_data->consumer_error.load(std::memory_order_acquire)) {
            pthread_mutex_unlock(&shared_data->mutex);
            std::cerr << "Producer aborting: consumer reported error" << std::endl;
            exit_code = 1;
            break;
        }
        shared_data->number = i;
        shared_data->new_data = true;
        if (!check_pthread(pthread_cond_signal(&shared_data->cond_req), "pthread_cond_signal")) {
            pthread_mutex_unlock(&shared_data->mutex);
            exit_code = 1;
            break;
        }
        while (!shared_data->ack_ready &&
               !shared_data->consumer_error.load(std::memory_order_acquire)) {
            if (!check_pthread(pthread_cond_wait(&shared_data->cond_ack, &shared_data->mutex),
                               "pthread_cond_wait")) {
                pthread_mutex_unlock(&shared_data->mutex);
                exit_code = 1;
                break;
            }
        }
        if (exit_code != 0) {
            break;
        }
        if (shared_data->consumer_error.load(std::memory_order_acquire)) {
            pthread_mutex_unlock(&shared_data->mutex);
            std::cerr << "Producer aborting: consumer reported error" << std::endl;
            exit_code = 1;
            break;
        }
        shared_data->ack_ready = false;
        if (!check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock")) {
            exit_code = 1;
            break;
        }

        auto t1 = std::chrono::steady_clock::now();
        int64_t rtt_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
        latencies.push_back(rtt_ns);
    }

    if (exit_code != 0 && !shared_data->consumer_error.load(std::memory_order_acquire)) {
        if (check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
            shared_data->producer_error = true;
            check_pthread(pthread_cond_signal(&shared_data->cond_req), "pthread_cond_signal");
            check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock");
        }
    }

    if (exit_code == 0) {
        std::sort(latencies.begin(), latencies.end());
        size_t n = latencies.size();
        int64_t p50 = latencies[(n - 1) * 50 / 100];
        int64_t p99 = latencies[(n - 1) * 99 / 100];

        std::cout << "Process-Shared Mutex IPC benchmark (" << count << " round trips)" << std::endl;
        std::cout << "p50 RTT: " << p50 << " ns" << std::endl;
        std::cout << "p99 RTT: " << p99 << " ns" << std::endl;
    }

    if (wait_consumer_done(shared_data, 2000)) {
        destroy_sync_primitives(shared_data);
    }
    munmap(ptr, sizeof(SharedData));
    close(fd);
    unlink(MMAP_FILE_PATH);
    return exit_code;
}
