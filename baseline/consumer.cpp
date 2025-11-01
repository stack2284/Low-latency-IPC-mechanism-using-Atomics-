#include<iostream> 
#include<unistd.h> 
#include<sys/mman.h> 
#include <fcntl.h>
#include <thread>
#include <chrono>
#include "ipc_common.h"

int main(){

    int shm_fd = shm_open(SHM_NAME , O_RDWR , 0666); 
    if (shm_fd == -1) {
        perror("shm_open failed. Is the producer running?");
        return 1;
    }

    void *ptr  = mmap(0 , sizeof(SharedData) , PROT_READ | PROT_WRITE , MAP_SHARED , shm_fd , 0) ; 
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        return 1;
    }
    SharedData* shared_data = static_cast<SharedData*>(ptr);
    std::cout << "Consumer started. Waiting for data..." << std::endl;

    while (true)
    {
        if (shared_data->ready)
        {
            int num = shared_data->number; 
            shared_data->ready = false; 
            std :: cout << "Consumer recieved " << num << std :: endl; 
        }
        // To prevent this loop from burning Cpu we sleep
        std :: this_thread :: sleep_for(std :: chrono :: milliseconds(1)); 
    }

    munmap(ptr, sizeof(SharedData));
    close(shm_fd);
    return 0 ; 

    


}