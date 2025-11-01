#include<iostream> 
#include<string> 
#include<unistd.h> 
#include<sys/mman.h> 
#include<fcntl.h> 
#include "ipc_common.h" 

int main(){
    
    shm_unlink(SHM_NAME);
    // seting up plus error while opening or allocating memory
    int shm_fd = shm_open(SHM_NAME , O_CREAT | O_RDWR , 0666); 
    if(shm_fd == -1){
        perror("shm_open failed"); 
        return 1 ; 
    }

    if(ftruncate(shm_fd , sizeof(SharedData)) == -1){
        perror("ftruncate failed") ; 
        return 1 ; 
    }

    void *ptr = mmap(0 , sizeof(SharedData) , PROT_READ | PROT_WRITE , MAP_SHARED , shm_fd , 0); 
    if(ptr == MAP_FAILED) {
        perror("mmap failed") ;
        return 1 ; 
    }
    // Cast the void pointer to struct
    SharedData* shared_data = static_cast<SharedData*>(ptr); 
    shared_data->ready  = false ; 
    shared_data->number = 0 ;


    std :: cout << "_____________________________________________________" << std :: endl; 
    std :: cout << "Producer started. Press Enter to send a new number." << std :: endl; 
    std::cout << "Run the consumer in another terminal." << std::endl;
    std :: cout << "_____________________________________________________" << std :: endl; 



    while(1){
        std :: cin.get();
        shared_data->ready = false; 
        shared_data->number++;
        std :: cout << "Producer sent: " << shared_data->number << std::endl;
        shared_data->ready = true;
    }

    // memory unmapping 
    munmap(ptr, sizeof(SharedData));
    close(shm_fd);
    shm_unlink(SHM_NAME);
    return 0 ; 
}
