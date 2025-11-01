#include <iostream>
#include <unistd.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <thread>
#include <chrono>
#include "ipc_common_ring.h"

int main() {

    int fd = open(MMAP_FILE_PATH, O_RDWR, 0666);
    if (fd == -1) { perror("open failed. Is producer running?"); return 1; }
    void* ptr = mmap(0, sizeof(SPSC_RingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) { perror("mmap failed"); return 1; }
    
    SPSC_RingBuffer* ring = static_cast<SPSC_RingBuffer*>(ptr);

    std::cout << "[Consumer] Connected to ring buffer." << std::endl;
    uint64_t next_to_read = 0;

    ring->tail.store(0, std::memory_order_release);
    while (true) {
        uint64_t current_head = ring->head.load(std::memory_order_acquire);
        if (next_to_read == current_head) {
            continue; 
        }
        uint64_t index = next_to_read & (RING_SIZE - 1); 
        uint64_t data = ring->buffer[index].data;
        next_to_read++;
        ring->tail.store(next_to_read, std::memory_order_release);
    }

    return 0 ; 
}