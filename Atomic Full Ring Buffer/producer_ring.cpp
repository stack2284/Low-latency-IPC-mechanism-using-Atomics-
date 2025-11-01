#include <iostream>
#include <unistd.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <thread>
#include <chrono>
#include "ipc_common_ring.h"

int main()
{
    unlink(MMAP_FILE_PATH);
    int fd = open(MMAP_FILE_PATH, O_CREAT | O_RDWR, 0666);
    if (fd == -1)
    {
        perror("open failed");
        return 1;
    }
    if (ftruncate(fd, sizeof(SPSC_RingBuffer)) == -1)
    {
        perror("ftruncate failed");
        return 1;
    }
    void *ptr = mmap(0, sizeof(SPSC_RingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED)
    {
        perror("mmap failed");
        return 1;
    }

    SPSC_RingBuffer *ring = static_cast<SPSC_RingBuffer *>(ptr);

    ring->head.store(0, std::memory_order_relaxed);
    // ring->tail.store(0, std::memory_order_relaxed);
    ring->tail.store(UINT64_MAX, std::memory_order_relaxed);

    std::cout << "____________________________________________________________" << std ::endl;
    std::cout << "[Producer] Ring buffer started. Waiting for consumer..." << std::endl;
    std::cout << "____________________________________________________________" << std ::endl;

    // Wait for consumer to "catch up" by reading the tail
    while (ring->tail.load(std::memory_order_relaxed) == UINT64_MAX)
    {
        // You can run './consumer_ring' in another terminal
    }
    std::cout << "____________________________________________________________" << std ::endl;
    std::cout << "[Producer] Consumer connected! Starting benchmark..." << std::endl;
    std::cout << "____________________________________________________________" << std ::endl;

    uint64_t msg_count = 0;
    auto start_time = std::chrono::high_resolution_clock::now();

    while (true)
    {

        uint64_t current_head = ring->head.load(std::memory_order_relaxed);
        uint64_t current_tail = ring->tail.load(std::memory_order_acquire);
        if (current_head - current_tail >= RING_SIZE)
        {
            continue;
        }
        uint64_t index = current_head & (RING_SIZE - 1);
        ring->buffer[index].data = msg_count;
        ring->head.store(current_head + 1, std::memory_order_release);

        msg_count++;

        if (msg_count % 10'000'000 == 0)
        {
            auto end_time = std::chrono::high_resolution_clock::now();
            std::chrono::duration<double> duration = end_time - start_time;
            double msgs_per_sec = msg_count / duration.count();
            std::cout << "Sent 10M msgs. Throughput: "
                      << (msgs_per_sec / 1'000'000.0) << " Million msgs/sec" << std::endl;

            // Reset for next batch
            msg_count = 0;
            start_time = std::chrono::high_resolution_clock::now();
        }
    }

    // not comming here ever 
    unlink(MMAP_FILE_PATH);
    close(fd); 
    munmap(ptr , sizeof(SPSC_RingBuffer)); 
    return 0;
}