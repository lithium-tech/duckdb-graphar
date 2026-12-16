#pragma once

#include "readers/adjacency_ranges.hpp"

#include <limits>

namespace duckdb::graphar_scan {

// Conservative, normalized half-open VID intervals; unknown predicates use Full().
class VidRanges {
public:
    static constexpr int64_t limit = std::numeric_limits<int64_t>::max();
    VidRanges() = default;
    VidRanges(const VidRanges&) = delete;
    VidRanges& operator=(const VidRanges&) = delete;
    VidRanges(VidRanges&&) = default;
    VidRanges& operator=(VidRanges&&) = default;
    explicit VidRanges(RowRanges&& input) : ranges(std::move(input)) {
        std::sort(ranges.begin(), ranges.end());
        size_t used = 0;
        for (auto range : ranges) {
            range.first = std::max<int64_t>(0, range.first);
            if (range.first >= range.second) continue;
            if (used && range.first <= ranges[used - 1].second) {
                ranges[used - 1].second = std::max(ranges[used - 1].second, range.second);
            } else {
                ranges[used++] = range;
            }
        }
        if (used != ranges.size()) {
            ranges.resize(used);
            // Release the original input capacity after coalescing; shrink_to_fit is non-binding.
            ranges.shrink_to_fit();
        }
    }
    static VidRanges Full(std::pmr::memory_resource* memory = std::pmr::get_default_resource()) {
        return VidRanges(RowRanges({{0, limit}}, memory));
    }
    bool IsFull() const { return ranges.size() == 1 && ranges[0] == RowRange{0, limit}; }
    bool Empty() const { return ranges.empty(); }
    const RowRanges& Ranges() const { return ranges; }
    uint64_t Count() const {
        uint64_t result = 0;
        for (const auto& r : ranges) result += r.second - r.first;
        return result;
    }
    void Intersect(VidRanges&& other) {
        if (this != &other && IsFull() && ranges.get_allocator() == other.ranges.get_allocator()) {
            ranges = std::move(other.ranges);
            return;
        }
        Intersect(static_cast<const VidRanges&>(other));
    }
    void Intersect(const VidRanges& other) {
        if (other.IsFull() || this == &other) return;
        if (IsFull()) {
            ranges.assign(other.ranges.begin(), other.ranges.end());
            return;
        }
        VidRanges result{RowRanges(ranges.get_allocator().resource())};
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
    RowRanges ranges;
};

// Reserve partition descriptors in physical order without copying the underlying VID intervals.
// Only Reserve mutates the global cursor; NextRange advances a reserved descriptor independently.
class VidPartitions {
public:
    struct Selection {
        int64_t chunk;
        size_t first;
        size_t last;
    };

    VidPartitions(VidRanges domain, int64_t vertex_count, int64_t chunk_size)
        : domain(std::move(domain)), vertex_count(vertex_count), chunk_size(chunk_size) {
        int64_t previous = -1;
        for (const auto& range : this->domain.Ranges()) {
            const auto end = std::min(range.second, vertex_count);
            if (range.first >= end) break;
            rows += end - range.first;
            const auto first = std::max(previous + 1, range.first / chunk_size);
            const auto last = (end - 1) / chunk_size;
            if (first <= last) count += last - first + 1;
            previous = last;
        }
    }

    int64_t Count() const { return count; }
    int64_t RowCount() const { return rows; }

    Selection Reserve() {
        const auto& ranges = domain.Ranges();
        const auto chunk = std::max(position, ranges[next_range].first) / chunk_size;
        const auto first = next_range;
        const auto end = chunk * chunk_size + Width(chunk);
        if (ranges[next_range].second <= end) {
            ++next_range;
            // Skip a long run of intervals inside one partition without holding the queue lock for a linear scan.
            if (next_range < ranges.size() && ranges[next_range].second <= end) {
                next_range = std::upper_bound(ranges.begin() + next_range, ranges.end(), end,
                                              [](int64_t row, const RowRange& range) { return row < range.second; }) -
                             ranges.begin();
            }
        }
        const auto last = next_range + (next_range < ranges.size() && ranges[next_range].first < end);
        position = end;
        return {chunk, first, last};
    }

    int64_t Width(int64_t chunk) const { return std::min(vertex_count - chunk * chunk_size, chunk_size); }

    bool NextRange(Selection& selected, RowRange& range) const {
        if (selected.first == selected.last) return false;
        const auto base = selected.chunk * chunk_size;
        const auto end = base + Width(selected.chunk);
        const auto& input = domain.Ranges()[selected.first++];
        range = {std::max(base, input.first) - base, std::min(end, input.second) - base};
        return true;
    }

private:
    const VidRanges domain;
    const int64_t vertex_count;
    const int64_t chunk_size;
    int64_t count = 0;
    int64_t rows = 0;
    int64_t position = 0;
    size_t next_range = 0;
};

}  // namespace duckdb::graphar_scan
