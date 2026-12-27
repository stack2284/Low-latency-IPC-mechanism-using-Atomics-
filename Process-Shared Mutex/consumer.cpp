#include <cstring>
#include <iostream>

#include "ipc_common.h"

namespace {

bool check_pthread(int rc, const char* fn) {
    if (rc != 0) {
        std::cerr << fn << " failed: " << std::strerror(rc) << std::endl;
        return false;
    }
    return true;
}

}  // namespace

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
    int exit_code = 0;

    if (interactive) {
        std::cout << "Consumer started (interactive). Waiting for data..." << std::endl;
        uint64_t received = 0;
        while (true) {
            if (!check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
                shared_data->consumer_error.store(true, std::memory_order_release);
                exit_code = 1;
                break;
            }
            while (!shared_data->new_data && !shared_data->done && !shared_data->producer_error) {
                if (!check_pthread(pthread_cond_wait(&shared_data->cond_req, &shared_data->mutex),
                                   "pthread_cond_wait")) {
                    shared_data->consumer_error.store(true, std::memory_order_release);
                    pthread_cond_signal(&shared_data->cond_ack);
                    pthread_mutex_unlock(&shared_data->mutex);
                    exit_code = 1;
                    break;
                }
            }
            if (exit_code != 0) {
                break;
            }
            if (shared_data->producer_error) {
                pthread_mutex_unlock(&shared_data->mutex);
                std::cerr << "Consumer aborting: producer reported error" << std::endl;
                exit_code = 1;
                break;
            }
            if (!shared_data->new_data && shared_data->done) {
                if (!check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock")) {
                    shared_data->consumer_error.store(true, std::memory_order_release);
                    exit_code = 1;
                }
                break;
            }
            uint64_t num = shared_data->number;
            shared_data->new_data = false;
            if (!check_pthread(pthread_cond_signal(&shared_data->cond_ack), "pthread_cond_signal")) {
                shared_data->consumer_error.store(true, std::memory_order_release);
                pthread_mutex_unlock(&shared_data->mutex);
                exit_code = 1;
                break;
            }
            if (!check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock")) {
                shared_data->consumer_error.store(true, std::memory_order_release);
                exit_code = 1;
                break;
            }
            received++;
            std::cout << "Consumer received: " << num << std::endl;
        }

        if (exit_code == 0) {
            std::cout << "Consumer finished (" << received << " messages)" << std::endl;
        }
        shared_data->consumer_done.store(true, std::memory_order_release);
        munmap(shared_data, sizeof(SharedData));
        close(fd);
        return exit_code;
    }

    uint64_t count = has_count ? arg_count : producer_count;

    for (uint64_t i = 1; i <= count; ++i) {
        if (!check_pthread(pthread_mutex_lock(&shared_data->mutex), "pthread_mutex_lock")) {
            shared_data->consumer_error.store(true, std::memory_order_release);
            exit_code = 1;
            break;
        }
        while (!shared_data->new_data && !shared_data->producer_error) {
            if (!check_pthread(pthread_cond_wait(&shared_data->cond_req, &shared_data->mutex),
                               "pthread_cond_wait")) {
                shared_data->consumer_error.store(true, std::memory_order_release);
                pthread_cond_signal(&shared_data->cond_ack);
                pthread_mutex_unlock(&shared_data->mutex);
                exit_code = 1;
                break;
            }
        }
        if (exit_code != 0) {
            break;
        }
        if (shared_data->producer_error) {
            pthread_mutex_unlock(&shared_data->mutex);
            std::cerr << "Consumer aborting: producer reported error" << std::endl;
            exit_code = 1;
            break;
        }
        uint64_t num = shared_data->number;
        shared_data->new_data = false;
        if (num != i) {
            shared_data->consumer_error.store(true, std::memory_order_release);
            check_pthread(pthread_cond_signal(&shared_data->cond_ack), "pthread_cond_signal");
            pthread_mutex_unlock(&shared_data->mutex);
            std::cerr << "Sequence mismatch: expected " << i << ", got " << num << std::endl;
            exit_code = 1;
            break;
        }
        shared_data->ack_ready = true;
        if (!check_pthread(pthread_cond_signal(&shared_data->cond_ack), "pthread_cond_signal")) {
            shared_data->consumer_error.store(true, std::memory_order_release);
            pthread_mutex_unlock(&shared_data->mutex);
            exit_code = 1;
            break;
        }
        if (!check_pthread(pthread_mutex_unlock(&shared_data->mutex), "pthread_mutex_unlock")) {
            shared_data->consumer_error.store(true, std::memory_order_release);
            exit_code = 1;
            break;
        }
    }

    if (exit_code == 0) {
        std::cout << "Consumer completed " << count << " round trips" << std::endl;
    }

    shared_data->consumer_done.store(true, std::memory_order_release);
    munmap(shared_data, sizeof(SharedData));
    close(fd);
    return exit_code;
}
