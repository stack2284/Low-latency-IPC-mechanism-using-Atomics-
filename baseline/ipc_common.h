#pragma once 
//name of shared memory object.
const char * SHM_NAME = "/my_ipc_shm"; 

struct SharedData {
    bool ready = 0 ; 
    int number;
};
