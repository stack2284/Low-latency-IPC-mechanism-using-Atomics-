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

int main(int argc, char* argv[]) {
    bool interactive = false;
    uint64_t count = DEFAULT_BASELINE_COUNT;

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
    shared_data->producer_pid.store(static_cast<int32_t>(getpid()), std::memory_order_relaxed);
    shared_data->consumer_ready.store(false, std::memory_order_relaxed);
    shared_data->consumer_error.store(false, std::memory_order_relaxed);
    shared_data->done.store(false, std::memory_order_relaxed);
    shared_data->interactive = interactive;
    shared_data->target_count = count;
    shared_data->req_ready.store(false, std::memory_order_relaxed);
    shared_data->ack_ready.store(false, std::memory_order_relaxed);
    shared_data->number = 0;
    // Write magic last with release semantics before publishing the file
    shared_data->initialized.store(BASELINE_MAGIC, std::memory_order_release);

    if (std::rename(tmp_path.c_str(), MMAP_FILE_PATH) != 0) {
        perror("rename failed");
        munmap(ptr, sizeof(SharedData));
        close(fd);
        unlink(tmp_path.c_str());
        return 1;
    }

    // Wait for consumer to connect
    if (interactive) {
        std::cout << "_____________________________________________________" << std::endl;
        std::cout << "Producer started (interactive). Waiting for consumer..." << std::endl;
        std::cout << "_____________________________________________________" << std::endl;
        while (!shared_data->consumer_ready.load(std::memory_order_acquire)) {
            if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                std::cerr << "Producer aborting: consumer reported startup error" << std::endl;
                unlink(MMAP_FILE_PATH);
                shared_data->initialized.store(0, std::memory_order_release);
                munmap(ptr, sizeof(SharedData));
                close(fd);
                return 1;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        std::cout << "Consumer connected. Press Enter to send a number (Ctrl-D to quit)." << std::endl;

        uint64_t sent = 0;
        std::string line;
        while (std::getline(std::cin, line)) {
            while (shared_data->req_ready.load(std::memory_order_acquire)) {
                if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                    std::cerr << "Producer aborting: consumer reported error" << std::endl;
                    shared_data->done.store(true, std::memory_order_release);
                    munmap(ptr, sizeof(SharedData));
                    close(fd);
                    unlink(MMAP_FILE_PATH);
                    return 1;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            shared_data->number = ++sent;
            std::cout << "Producer sent: " << sent << std::endl;
            shared_data->req_ready.store(true, std::memory_order_release);
        }

        while (shared_data->req_ready.load(std::memory_order_acquire)) {
            if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                std::cerr << "Producer aborting: consumer reported error" << std::endl;
                shared_data->done.store(true, std::memory_order_release);
                munmap(ptr, sizeof(SharedData));
                close(fd);
                unlink(MMAP_FILE_PATH);
                return 1;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        shared_data->done.store(true, std::memory_order_release);

        munmap(ptr, sizeof(SharedData));
        close(fd);
        unlink(MMAP_FILE_PATH);
        return 0;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(STARTUP_TIMEOUT_MS);
    while (!shared_data->consumer_ready.load(std::memory_order_acquire)) {
        if (shared_data->consumer_error.load(std::memory_order_acquire)) {
            std::cerr << "Producer aborting: consumer reported startup error" << std::endl;
            unlink(MMAP_FILE_PATH);
            shared_data->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SharedData));
            close(fd);
            return 1;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "Producer timed out waiting for consumer" << std::endl;
            unlink(MMAP_FILE_PATH);
            shared_data->initialized.store(0, std::memory_order_release);
            munmap(ptr, sizeof(SharedData));
            close(fd);
            return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::vector<int64_t> latencies;
    latencies.reserve(static_cast<size_t>(count));

    for (uint64_t i = 1; i <= count; ++i) {
        auto t0 = std::chrono::steady_clock::now();
        shared_data->number = i;
        shared_data->req_ready.store(true, std::memory_order_release);

        while (!shared_data->ack_ready.load(std::memory_order_acquire)) {
            if (shared_data->consumer_error.load(std::memory_order_acquire)) {
                std::cerr << "Producer aborting: consumer reported error" << std::endl;
                munmap(ptr, sizeof(SharedData));
                close(fd);
                unlink(MMAP_FILE_PATH);
                return 1;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto t1 = std::chrono::steady_clock::now();
        shared_data->ack_ready.store(false, std::memory_order_release);

        int64_t rtt_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
        latencies.push_back(rtt_ns);
    }

    std::sort(latencies.begin(), latencies.end());
    size_t n = latencies.size();
    int64_t p50 = latencies[(n - 1) * 50 / 100];
    int64_t p99 = latencies[(n - 1) * 99 / 100];

    std::cout << "Baseline IPC benchmark (" << count << " round trips)" << std::endl;
    std::cout << "p50 RTT: " << p50 << " ns" << std::endl;
    std::cout << "p99 RTT: " << p99 << " ns" << std::endl;

    munmap(ptr, sizeof(SharedData));
    close(fd);
    unlink(MMAP_FILE_PATH);
    return 0;
}
