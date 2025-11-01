#include<iostream>
#include<unistd.h> 
#include<sys/mman.h>
#include<fcntl.h>
#include<thread> 
#include "ipc_common.h"

int main(){

    unlink(MMAP_FILE_PATH);

    int fd = open(MMAP_FILE_PATH , O_CREAT | O_RDWR , 0666); 

    if (fd == -1) {
        perror("open failed");
        return 1;
    }
    if (ftruncate(fd, sizeof(SharedData)) == -1) {
        perror("ftruncate failed");
        return 1;
    }
    void* ptr = mmap(0, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {
        perror("mmap failed");
        return 1;
    }
    SharedData* shared_data = static_cast<SharedData*>(ptr);
    
    /*
    here pthread_mutexattr_t mutex_attr;  is how we want our own mutex ti be
    so we are settign up mutex charachterstics rather than mutexes

    */
    pthread_mutexattr_t mutex_attr; 
    pthread_mutexattr_init(&mutex_attr); 
    pthread_mutexattr_setpshared(&mutex_attr , PTHREAD_PROCESS_SHARED); 


    // Initialize the mutex
    pthread_mutex_init(&shared_data->mutex , &mutex_attr); 

    /*
    same for conditional attribute 
    */
    pthread_condattr_t cond_attr;
    pthread_condattr_init(&cond_attr);
    pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED);

    pthread_cond_init(&shared_data->cond, &cond_attr);

    shared_data->new_data = false;
    shared_data->number = 0;

    std :: cout << "_____________________________________________________"<< std :: endl; 
    std::cout << "Producer started. Press Enter to send..." << std::endl;
    std::cout << "Run the consumer in another terminal." << std::endl;
    std :: cout << "_____________________________________________________"<< std :: endl; 

    while (true)
    {
        std :: cin.get(); 

        pthread_mutex_lock(&shared_data->mutex); 

        shared_data->number++; 
        shared_data->new_data = true ; 
        std :: cout << "Producer sent : " << shared_data->number << std :: endl; 
        pthread_cond_signal(&shared_data->cond);
        pthread_mutex_unlock(&shared_data->mutex);
    }
    pthread_mutex_destroy(&shared_data->mutex);
    pthread_cond_destroy(&shared_data->cond);
    munmap(ptr, sizeof(SharedData));
    close(fd);
    shm_unlink(MMAP_FILE_PATH);

}
