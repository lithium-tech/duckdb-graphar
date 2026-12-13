#include "utils/benchmark.hpp"

#include <iostream>

namespace duckdb {

ScopedTimer::ScopedTimer(const char* name) : start(std::chrono::steady_clock::now()), name(name) {}

void ScopedTimer::print() const {
    const auto end = std::chrono::steady_clock::now();
    const auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    std::cout << name << ": " << duration << "us" << std::endl;
}
}  // namespace duckdb
