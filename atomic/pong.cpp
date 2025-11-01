#include <iostream>
#include <unistd.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <thread>
#include "ipc_common.h"

int main(){

    int fd = open(MMAP_FILE_PATH ,  O_RDWR , 0666); 
    if(fd == -1){
        perror("open failed. Is the producer (ping) running?");    
        return 1; 
    }


    void* ptr = mmap(0, sizeof(SharedMemory), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        return 1;
    }
    SharedMemory* shm = static_cast<SharedMemory*>(ptr);


    std::cout << "______________________________________" << std::endl; 
    std::cout << "PONG server started. Waiting for pings..." << std::endl; 
    std::cout << "______________________________________" << std::endl;


    while (true)
    {
        while (!shm->ping_to_pong.ready.load(std::memory_order_acquire)) {
            // This is a busy-wait
            // 100% CPU burn 
        }
        shm->pong_to_ping.msg = shm->ping_to_pong.msg;
        shm->pong_to_ping.ready.store(true, std::memory_order_release);
        shm->ping_to_pong.ready.store(false, std::memory_order_relaxed);
    }
    
    munmap(ptr, sizeof(SharedMemory));
    close(fd);

    return 0 ;
}