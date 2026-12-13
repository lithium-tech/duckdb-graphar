#pragma once

#include "readers/adjacency_ranges.hpp"

namespace duckdb::graphar_scan {

// Independent eager reference for the resumable physical producer. Test-only.
// Ranges must arrive in (vertex_chunk, offset) order.
template <class Check>
inline void AppendReferenceRange(std::vector<ChunkTask>& tasks, int64_t vertex_chunk, int64_t chunk_size, int64_t begin,
                        int64_t end, Check check) {
    auto remaining = CheckedRangeLength(begin, end);
    while (remaining > 0) {
        check();
        const auto edge_chunk = begin / chunk_size;
        const auto local_begin = begin % chunk_size;
        const auto count = std::min(remaining, chunk_size - local_begin);
        const auto local_end = local_begin + count;
        if (tasks.empty() || tasks.back().vertex_chunk != vertex_chunk || tasks.back().edge_chunk != edge_chunk) {
            tasks.push_back({vertex_chunk, edge_chunk, {}});
        }
        auto& ranges = tasks.back().ranges;
        if (!ranges.empty() && local_begin <= ranges.back().second) {
            ranges.back().second = std::max(ranges.back().second, local_end);
        } else {
            ranges.emplace_back(local_begin, local_end);
        }
        begin += count;
        remaining -= count;
    }
}

inline void AppendReferenceRange(std::vector<ChunkTask>& tasks, int64_t vertex_chunk, int64_t chunk_size, int64_t begin,
                        int64_t end) {
    AppendReferenceRange(tasks, vertex_chunk, chunk_size, begin, end, [] {});
}

}  // namespace duckdb::graphar_scan
