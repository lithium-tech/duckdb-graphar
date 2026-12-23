#pragma once

#include "readers/adjacency_ranges.hpp"

#include <limits>
#include <span>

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
        if (used == 1 && ranges.front() == full_range) {
            RowRanges empty(ranges.get_allocator());
            ranges.swap(empty);
            full = true;
        } else if (used != ranges.size()) {
            ranges.resize(used);
            // Avoid retaining capacity for discarded ranges.
            ranges.shrink_to_fit();
        }
    }
    static VidRanges Full(std::pmr::memory_resource* memory = std::pmr::get_default_resource()) {
        VidRanges result{RowRanges(memory)};
        result.full = true;
        return result;
    }
    bool IsFull() const { return full; }
    bool Empty() const { return !full && ranges.empty(); }
    std::span<const RowRange> Ranges() const {
        return full ? std::span<const RowRange>(&full_range, 1) : std::span<const RowRange>(ranges);
    }
    uint64_t Count() const {
        uint64_t result = 0;
        for (const auto& r : Ranges()) result += r.second - r.first;
        return result;
    }
    void Intersect(VidRanges&& other) {
        if (other.IsFull()) return;
        if (IsFull()) {
            ranges = std::move(other.ranges);
            full = false;
            return;
        }
        ranges = IntersectRanges(ranges, other.ranges);
    }

private:
    static constexpr RowRange full_range{0, limit};
    RowRanges ranges;
    bool full = false;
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
    std::span<const RowRange> Ranges() const { return domain.Ranges(); }

    Selection Reserve() {
        const auto ranges = domain.Ranges();
        const auto chunk = std::max(position, ranges[next_range].first) / chunk_size;
        const auto first = next_range;
        const auto end = Base(chunk) + Width(chunk);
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

    int64_t Base(int64_t chunk) const { return chunk * chunk_size; }
    int64_t Width(int64_t chunk) const { return std::min(vertex_count - Base(chunk), chunk_size); }

    bool NextRange(Selection& selected, RowRange& range) const {
        if (selected.first == selected.last) return false;
        const auto base = Base(selected.chunk);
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
