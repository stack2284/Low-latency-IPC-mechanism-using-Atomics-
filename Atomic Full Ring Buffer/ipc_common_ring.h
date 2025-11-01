#pragma once
#include <atomic>
#include <cstdint>


#define CACHE_LINE_SIZE 128
/*
False Sharing
use this for non padding version 
slows the process as we need to reload cache everytime 
*/
// #define CACHE_LINE_SIZE 0

const char* MMAP_FILE_PATH = "./my_ipc_file_ring";

struct Message {
    uint64_t data;
};


// The size of the ring buffer. Must be a power of 2
// for the fast modulo (head & (SIZE - 1))
const uint64_t RING_SIZE = 16384;

struct alignas(CACHE_LINE_SIZE) SPSC_RingBuffer {

    // --- Producer-Only Section ---
    // The head is padded to be on its own cache line
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> head;
    // --- Consumer-Only Section ---
    // The tail is padded to be on its own cache line
    alignas(CACHE_LINE_SIZE) std::atomic<uint64_t> tail;
    
    //buffer 
    Message buffer[RING_SIZE];

};