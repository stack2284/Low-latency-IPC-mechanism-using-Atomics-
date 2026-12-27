#include <cstring>
#include <iostream>

#include "ipc_common.h"

int main(int argc, char* argv[]) {
    bool has_count = false;
    uint64_t arg_count = 0;

    if (argc > 2) {
        std::cerr << "Usage: " << argv[0] << " [count]" << std::endl;
        return 1;
    }
    if (argc == 2) {
        if (!parse_positive_uint64(argv[1], arg_count)) {
            std::cerr << "Invalid count: " << argv[1] << std::endl;
            return 1;
        }
        has_count = true;
    }

    int fd = -1;
    SharedMemory* shm = nullptr;
    uint64_t producer_count = 0;
    AttachResult attach = wait_for_producer(
        MMAP_FILE_PATH,
        STARTUP_TIMEOUT_MS,
        has_count,
        arg_count,
        fd,
        shm,
        producer_count);
    if (attach == AttachResult::CountMismatch) {
        std::cerr << "Count mismatch: pong expected " << arg_count
                  << ", ping configured " << producer_count << std::endl;
        return 1;
    }
    if (attach != AttachResult::Ok) {
        std::cerr << "Pong failed waiting for ping (" << MMAP_FILE_PATH
                  << "): " << std::strerror(errno) << std::endl;
        return 1;
    }

    uint64_t count = has_count ? arg_count : producer_count;

    for (uint64_t i = 0; i < count; ++i) {
        // Wait until incoming ping is published (acquire)
        while (!shm->ping_to_pong.ready.load(std::memory_order_acquire)) {
            if (shm->error.load(std::memory_order_acquire)) {
                std::cerr << "Pong aborting: ping reported error" << std::endl;
                munmap(shm, sizeof(SharedMemory));
                close(fd);
                return 1;
            }
        }
        Message incoming = shm->ping_to_pong.msg;
        // Clear incoming ready with release only after reading the message
        shm->ping_to_pong.ready.store(false, std::memory_order_release);

        if (incoming.seq != i) {
            std::cerr << "Pong sequence mismatch: expected " << i << ", got " << incoming.seq
                      << std::endl;
            shm->error.store(true, std::memory_order_release);
            munmap(shm, sizeof(SharedMemory));
            close(fd);
            return 1;
        }

        // Wait until outgoing slot is cleared by ping (acquire) before writing
        while (shm->pong_to_ping.ready.load(std::memory_order_acquire)) {
            if (shm->error.load(std::memory_order_acquire)) {
                std::cerr << "Pong aborting: ping reported error" << std::endl;
                munmap(shm, sizeof(SharedMemory));
                close(fd);
                return 1;
            }
        }
        shm->pong_to_ping.msg = incoming;
        shm->pong_to_ping.ready.store(true, std::memory_order_release);
    }

    std::cout << "Pong completed " << count << " round trips" << std::endl;

    munmap(shm, sizeof(SharedMemory));
    close(fd);
    return 0;
}
