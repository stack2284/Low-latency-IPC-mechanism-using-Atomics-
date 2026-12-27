#include <chrono>
#include <cstring>
#include <iostream>
#include <thread>

#include "ipc_common.h"

int main(int argc, char* argv[]) {
    bool arg_interactive = false;
    bool has_count = false;
    uint64_t arg_count = 0;

    if (argc > 2) {
        std::cerr << "Usage: " << argv[0] << " [count | --interactive]" << std::endl;
        return 1;
    }
    if (argc == 2) {
        if (std::strcmp(argv[1], "--interactive") == 0) {
            arg_interactive = true;
        } else if (parse_positive_uint64(argv[1], arg_count)) {
            has_count = true;
        } else {
            std::cerr << "Invalid argument: " << argv[1] << std::endl;
            std::cerr << "Usage: " << argv[0] << " [count | --interactive]" << std::endl;
            return 1;
        }
    }

    int fd = -1;
    SharedData* shared_data = nullptr;
    bool producer_interactive = false;
    uint64_t producer_count = 0;
    AttachResult attach = wait_for_producer(
        MMAP_FILE_PATH,
        STARTUP_TIMEOUT_MS,
        arg_interactive,
        has_count,
        arg_count,
        fd,
        shared_data,
        producer_interactive,
        producer_count);
    if (attach == AttachResult::ModeMismatch) {
        std::cerr << "Mode mismatch: consumer requested "
                  << (arg_interactive ? "interactive" : "benchmark")
                  << " mode, producer configured "
                  << (producer_interactive ? "interactive" : "benchmark")
                  << " mode" << std::endl;
        return 1;
    }
    if (attach == AttachResult::CountMismatch) {
        std::cerr << "Count mismatch: consumer expected " << arg_count
                  << ", producer configured " << producer_count << std::endl;
        return 1;
    }
    if (attach != AttachResult::Ok) {
        std::cerr << "Consumer failed waiting for producer (" << MMAP_FILE_PATH
                  << "): " << std::strerror(errno) << std::endl;
        return 1;
    }

    bool interactive = arg_interactive;
    if (interactive) {
        std::cout << "Consumer started (interactive). Waiting for data..." << std::endl;
        uint64_t received = 0;
        while (true) {
            if (shared_data->req_ready.load(std::memory_order_acquire)) {
                uint64_t num = shared_data->number;
                shared_data->req_ready.store(false, std::memory_order_release);
                received++;
                std::cout << "Consumer received: " << num << std::endl;
            } else if (shared_data->done.load(std::memory_order_acquire)) {
                break;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        std::cout << "Consumer finished (" << received << " messages)" << std::endl;
        munmap(shared_data, sizeof(SharedData));
        close(fd);
        return 0;
    }

    uint64_t count = has_count ? arg_count : producer_count;

    for (uint64_t i = 1; i <= count; ++i) {
        while (!shared_data->req_ready.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        uint64_t num = shared_data->number;
        shared_data->req_ready.store(false, std::memory_order_release);
        if (num != i) {
            std::cerr << "Sequence mismatch: expected " << i << ", got " << num << std::endl;
            shared_data->consumer_error.store(true, std::memory_order_release);
            munmap(shared_data, sizeof(SharedData));
            close(fd);
            return 1;
        }
        shared_data->ack_ready.store(true, std::memory_order_release);
    }

    std::cout << "Consumer completed " << count << " round trips" << std::endl;

    munmap(shared_data, sizeof(SharedData));
    close(fd);
    return 0;
}
