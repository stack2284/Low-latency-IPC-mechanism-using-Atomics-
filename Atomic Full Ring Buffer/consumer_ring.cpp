#include <cstring>
#include <iostream>

#include "ipc_common_ring.h"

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
    SPSC_RingBuffer* ring = nullptr;
    uint64_t producer_count = 0;
    AttachResult attach = wait_for_producer(
        MMAP_FILE_PATH,
        STARTUP_TIMEOUT_MS,
        has_count,
        arg_count,
        fd,
        ring,
        producer_count);
    if (attach == AttachResult::CountMismatch) {
        std::cerr << "Count mismatch: consumer expected " << arg_count
                  << ", producer configured " << producer_count << std::endl;
        return 1;
    }
    if (attach != AttachResult::Ok) {
        std::cerr << "Ring consumer failed waiting for producer (" << MMAP_FILE_PATH
                  << "): " << std::strerror(errno) << std::endl;
        return 1;
    }

    uint64_t count = has_count ? arg_count : producer_count;

    uint64_t next_to_read = 0;
    while (next_to_read < count) {
        uint64_t current_head = ring->head.load(std::memory_order_acquire);
        if (next_to_read == current_head) {
            continue;
        }
        uint64_t index = next_to_read & (RING_SIZE - 1);
        uint64_t data = ring->buffer[index].data;
        if (data != next_to_read) {
            std::cerr << "Sequence mismatch: expected " << next_to_read
                      << ", got " << data << std::endl;
            ring->consumer_error.store(true, std::memory_order_release);
            munmap(ring, sizeof(SPSC_RingBuffer));
            close(fd);
            return 1;
        }
        next_to_read++;
        ring->tail.store(next_to_read, std::memory_order_release);
    }

    std::cout << "Consumer verified " << next_to_read << " messages" << std::endl;

    munmap(ring, sizeof(SPSC_RingBuffer));
    close(fd);
    return 0;
}
