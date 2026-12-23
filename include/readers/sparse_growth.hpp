#pragma once

#include <cstddef>
#include <cstdint>

namespace duckdb::graphar_scan {

// A rehash retains the old allocation while allocating slots for at least size entries.
template <class Sparse>
bool PromoteBeforeGrowth(const Sparse& sparse, std::size_t size, std::uint64_t dense_slots) {
    if (size <= sparse.max_load()) return false;
    const auto capacity = sparse.bucket_count();
    return capacity >= dense_slots || size >= dense_slots - capacity;
}

}  // namespace duckdb::graphar_scan
