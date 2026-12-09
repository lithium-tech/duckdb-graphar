#pragma once

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

using RowRange = std::pair<int64_t, int64_t>;

// Half-open row ranges relative to one physical edge chunk.
struct ChunkTask {
    int64_t vertex_chunk;
    int64_t edge_chunk;
    std::vector<RowRange> ranges;
};

inline int64_t CheckedRangeLength(int64_t begin, int64_t end) {
    if (begin < 0 || end < begin) {
        throw std::invalid_argument("Invalid GraphAr adjacency range");
    }
    return end - begin;
}

// Ranges must arrive in (vertex_chunk, offset) order.
inline void AppendRange(std::vector<ChunkTask>& tasks, int64_t vertex_chunk, int64_t chunk_size,
                        int64_t begin, int64_t end) {
    auto remaining = CheckedRangeLength(begin, end);
    while (remaining > 0) {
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

// Monotone cursor; emitted positions are relative to the window.
template <class Emit>
inline void SelectWindow(const std::vector<RowRange>& ranges, size_t& cursor, int64_t begin, int64_t end,
                         Emit emit) {
    while (cursor < ranges.size() && ranges[cursor].second <= begin) {
        ++cursor;
    }
    for (size_t i = cursor; i < ranges.size() && ranges[i].first < end; ++i) {
        const auto lo = std::max(begin, ranges[i].first);
        const auto hi = std::min(end, ranges[i].second);
        if (lo < hi) {
            emit(lo - begin, hi - begin);
        }
        if (ranges[i].second <= end) {
            cursor = i + 1;
        }
    }
}

} // namespace duckdb::graphar_scan
