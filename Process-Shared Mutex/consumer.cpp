#include <iostream>
#include <unistd.h>
#include <sys/mman.h>
#include <fcntl.h>
#include "ipc_common.h"

int main(){
    // ---Open Shared Memory ---
    int fd = open(MMAP_FILE_PATH, O_RDWR, 0666);
    if (fd == -1) {
        perror("shm_open failed. Is the producer running?");
        return 1;
    }
    void* ptr = mmap(0, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        return 1;
    }
    SharedData* shared_data = static_cast<SharedData*>(ptr);


    std::cout << "______________________________________" << std::endl; 
    std::cout << "Consumer started. Waiting for data..." << std::endl; 
    std::cout << "______________________________________" << std::endl; 

    while (true)
    {
        pthread_mutex_lock(&shared_data->mutex);
        while (!shared_data->new_data)
        {
            pthread_cond_wait(&shared_data->cond , &shared_data->mutex) ;
        }
        int num = shared_data->number;
        std::cout << "Consumer received: " << num << std::endl;
        shared_data->new_data = false; 
        pthread_mutex_unlock(&shared_data->mutex); 
    }
    munmap(ptr , sizeof(SharedData)); 
    close(fd); 

}