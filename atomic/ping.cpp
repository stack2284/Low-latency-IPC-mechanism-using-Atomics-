#include <iostream>
#include <unistd.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <thread>
#include "ipc_common.h"
#include <vector>   
#include <numeric>  
#include <algorithm>
#include <chrono>
inline uint64_t now_ns() {
    return std::chrono::high_resolution_clock::now().time_since_epoch().count();
}

int main() {
    std :: cout << "ping" << std :: endl; 
    unlink(MMAP_FILE_PATH); 
    int fd = open(MMAP_FILE_PATH, O_CREAT | O_RDWR , 0666);
    if (fd == -1) {
        perror("open failed. Is the producer (ping) running?");
        return 1;
    }
    if (ftruncate(fd, sizeof(SharedMemory)) == -1) {
        perror("ping: ftruncate failed");
        return 1;
    }

    void* ptr = mmap(0, sizeof(SharedMemory), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        return 1;
    }
    SharedMemory* shm = static_cast<SharedMemory*>(ptr);


    shm->ping_to_pong.ready.store(false);
    shm->pong_to_ping.ready.store(false);


    std :: cout << "_____________________________________________________________" << std :: endl;
    std::cout << "PING benchmark started. Run PONG in another terminal..." << std::endl;
    std::cout << "Waiting 5 seconds for PONG to start..." << std::endl;
    std :: cout << "_____________________________________________________________" << std :: endl;
    std::this_thread::sleep_for(std::chrono::seconds(5));


    const long long  N_ITERATIONS = 1'000'000; 

    std::vector<long> latencies;
    latencies.reserve(N_ITERATIONS);

    for (int i = 0; i < N_ITERATIONS; ++i) {
        uint64_t time_start = now_ns();
        shm->ping_to_pong.msg.timestamp = time_start;
        shm->ping_to_pong.ready.store(true, std::memory_order_release);
        while (!shm->pong_to_ping.ready.load(std::memory_order_acquire)) {
            // Busy-wait
        }
        uint64_t time_end = now_ns();
        long round_trip_ns = time_end - time_start;
        latencies.push_back(round_trip_ns);
        shm->pong_to_ping.ready.store(false, std::memory_order_relaxed);    
    }
    std::sort(latencies.begin(), latencies.end());

    long sum = std::accumulate(latencies.begin(), latencies.end(), 0L);
    long avg = sum / latencies.size();
    long min = latencies[0];
    long max = latencies.back();
    long p50 = latencies[latencies.size() / 2]; // Median
    long p99 = latencies[static_cast<int>(latencies.size() * 0.99)];
    long p999 = latencies[static_cast<int>(latencies.size() * 0.999)];

    std::cout << "--- Lock-Free IPC Benchmark (1M iterations) ---" << std::endl;
    std::cout << "Avg RTT: " << avg << " ns" << std::endl;
    std::cout << "Min RTT: " << min << " ns" << std::endl;
    std::cout << "p50 RTT: " << p50 << " ns (Median)" << std::endl;
    std::cout << "p99 RTT: " << p99 << " ns" << std::endl;
    std::cout << "p999 RTT: " << p999 << " ns" << std::endl;
    std::cout << "Max RTT: " << max << " ns" << std::endl;

    munmap(ptr, sizeof(SharedMemory));
    close(fd);
    unlink(MMAP_FILE_PATH);

    return 0; 
}