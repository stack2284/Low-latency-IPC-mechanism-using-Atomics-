#pragma once 
#include<atomic> 
#include<cstdint> 

const char* MMAP_FILE_PATH = "./my_ipc_file";

struct Message{
    uint64_t timestamp ;
};

// Put the 8-byte member (msg) first, so it's aligned to
// an 8-byte boundary (offset 0).
struct alignas(8) SPSC_Slot{
    Message msg ; 
    std :: atomic<bool> ready ; 

};



struct SharedMemory {
    SPSC_Slot ping_to_pong;
    SPSC_Slot pong_to_ping;
};