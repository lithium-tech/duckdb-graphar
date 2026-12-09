#pragma once

#include "readers/adjacency_ranges.hpp"

#include <limits>

namespace duckdb::graphar_scan {

// Conservative, normalized half-open VID intervals; unknown predicates use Full().
class VidRanges {
public:
    static constexpr int64_t limit = std::numeric_limits<int64_t>::max();
    VidRanges() = default;
    explicit VidRanges(std::vector<RowRange> input) {
        std::sort(input.begin(), input.end());
        for (const auto& range : input) Append(range.first, range.second);
    }
    static VidRanges Full() { return VidRanges({{0, limit}}); }
    bool IsFull() const { return ranges.size() == 1 && ranges[0] == RowRange{0, limit}; }
    bool Empty() const { return ranges.empty(); }
    const std::vector<RowRange>& Ranges() const { return ranges; }
    uint64_t Count() const {
        uint64_t result = 0;
        for (const auto& r : ranges) result += r.second - r.first;
        return result;
    }
    void Intersect(const VidRanges& other) {
        VidRanges result;
        size_t i = 0, j = 0;
        while (i < ranges.size() && j < other.ranges.size()) {
            result.Append(std::max(ranges[i].first, other.ranges[j].first),
                          std::min(ranges[i].second, other.ranges[j].second));
            if (ranges[i].second < other.ranges[j].second)
                ++i;
            else
                ++j;
        }
        ranges = std::move(result.ranges);
    }
    // Emit partition-local intervals in ascending chunk order.
    template <class Emit>
    void ForEachChunk(int64_t vertex_count, int64_t chunk_size, Emit emit) const {
        std::vector<RowRange> local;
        int64_t current = -1;
        for (const auto& r : ranges) {
            auto pos = r.first;
            const auto end = std::min(r.second, vertex_count);
            while (pos < end) {
                const auto chunk = pos / chunk_size;
                if (chunk != current) {
                    if (!local.empty()) emit(current, local);
                    local.clear();
                    current = chunk;
                }
                const auto start = pos % chunk_size;
                const auto count = std::min(end - pos, chunk_size - start);
                local.emplace_back(start, start + count);
                pos += count;
            }
        }
        if (!local.empty()) emit(current, local);
    }

private:
    void Append(int64_t lo, int64_t hi) {
        lo = std::max<int64_t>(0, lo);
        if (lo >= hi) return;
        if (!ranges.empty() && lo <= ranges.back().second) {
            ranges.back().second = std::max(ranges.back().second, hi);
        } else {
            ranges.emplace_back(lo, hi);
        }
    }
    std::vector<RowRange> ranges;
};

}  // namespace duckdb::graphar_scan
