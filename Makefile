# Master Makefile
CXX ?= c++
PYTHON ?= python3
CXXFLAGS = -std=c++17 -O3 -g -Wall -Wextra
LDFLAGS = -pthread
CACHE_LINE_SIZE ?= 128

UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Linux)
  LDFLAGS += -lrt
endif

.PHONY: all baseline mutex atomic_pingpong atomic_ringbuffer test bench clean

all: baseline mutex atomic_pingpong atomic_ringbuffer

build:
	mkdir -p build

# --- 1. Baseline (from baseline/) ---
baseline: build/baseline_producer build/baseline_consumer

build/baseline_producer: baseline/producer.cpp baseline/ipc_common.h | build
	$(CXX) $(CXXFLAGS) baseline/producer.cpp -o $@ $(LDFLAGS)

build/baseline_consumer: baseline/consumer.cpp baseline/ipc_common.h | build
	$(CXX) $(CXXFLAGS) baseline/consumer.cpp -o $@ $(LDFLAGS)

# --- 2. Process-Shared Mutex (from Process-Shared Mutex/) ---
mutex: build/mutex_producer build/mutex_consumer

build/mutex_producer: Process-Shared\ Mutex/producer.cpp Process-Shared\ Mutex/ipc_common.h | build
	$(CXX) $(CXXFLAGS) "Process-Shared Mutex/producer.cpp" -o $@ $(LDFLAGS)

build/mutex_consumer: Process-Shared\ Mutex/consumer.cpp Process-Shared\ Mutex/ipc_common.h | build
	$(CXX) $(CXXFLAGS) "Process-Shared Mutex/consumer.cpp" -o $@ $(LDFLAGS)

# --- 3. Atomic Ping-Pong (from atomic/) ---
atomic_pingpong: build/atomic_ping build/atomic_pong

build/atomic_ping: atomic/ping.cpp atomic/ipc_common.h | build
	$(CXX) $(CXXFLAGS) atomic/ping.cpp -o $@ $(LDFLAGS)

build/atomic_pong: atomic/pong.cpp atomic/ipc_common.h | build
	$(CXX) $(CXXFLAGS) atomic/pong.cpp -o $@ $(LDFLAGS)

# --- 4. Atomic Ring Buffer (from Atomic Full Ring Buffer/) ---
atomic_ringbuffer: build/ring_producer build/ring_consumer build/ring_producer_unpadded build/ring_consumer_unpadded

build/ring_producer: Atomic\ Full\ Ring\ Buffer/producer_ring.cpp Atomic\ Full\ Ring\ Buffer/ipc_common_ring.h | build
	$(CXX) $(CXXFLAGS) -DCACHE_LINE_SIZE=$(CACHE_LINE_SIZE) "Atomic Full Ring Buffer/producer_ring.cpp" -o $@ $(LDFLAGS)

build/ring_consumer: Atomic\ Full\ Ring\ Buffer/consumer_ring.cpp Atomic\ Full\ Ring\ Buffer/ipc_common_ring.h | build
	$(CXX) $(CXXFLAGS) -DCACHE_LINE_SIZE=$(CACHE_LINE_SIZE) "Atomic Full Ring Buffer/consumer_ring.cpp" -o $@ $(LDFLAGS)

build/ring_producer_unpadded: Atomic\ Full\ Ring\ Buffer/producer_ring.cpp Atomic\ Full\ Ring\ Buffer/ipc_common_ring.h | build
	$(CXX) $(CXXFLAGS) -DCACHE_LINE_SIZE=0 "Atomic Full Ring Buffer/producer_ring.cpp" -o $@ $(LDFLAGS)

build/ring_consumer_unpadded: Atomic\ Full\ Ring\ Buffer/consumer_ring.cpp Atomic\ Full\ Ring\ Buffer/ipc_common_ring.h | build
	$(CXX) $(CXXFLAGS) -DCACHE_LINE_SIZE=0 "Atomic Full Ring Buffer/consumer_ring.cpp" -o $@ $(LDFLAGS)

# --- Test & Benchmark Targets ---
test: all
	$(PYTHON) tests/test_ipc.py

bench: all
	CXX="$(CXX)" $(PYTHON) scripts/bench.py

# --- Clean Target (build/ and generated IPC files only) ---
clean:
	rm -rf build
	rm -f ./*_ipc_file*
