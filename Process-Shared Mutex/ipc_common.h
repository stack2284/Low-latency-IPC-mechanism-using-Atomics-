#pragma once 
#include<pthread.h>

const char * MMAP_FILE_PATH = "./my_ipc_file"; 

struct SharedData {
    /*
    Mutex: protects access to the data
    Condition Variable: Signaling
    */
    pthread_mutex_t mutex ;
    pthread_cond_t cond; 
    bool new_data ; 
    int number;
};