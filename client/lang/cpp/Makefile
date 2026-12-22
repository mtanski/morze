CXX      := g++
CXXFLAGS := -std=c++20 -O3 -Wall -Wextra -Werror -fno-exceptions -Iinclude -I../ffi/include
LDFLAGS  := ../../../target/release/libmorze_ffi.a -lisal -lpthread -ldl -lm
BUILD    := build

.PHONY: all clean

all: $(BUILD)/e2e_cpp $(BUILD)/append_bench

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/e2e_cpp: tests/e2e_cpp.cpp include/morze.hpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

$(BUILD)/append_bench: bench/append_bench.cpp include/morze.hpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

clean:
	rm -rf $(BUILD)
