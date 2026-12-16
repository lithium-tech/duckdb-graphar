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

// Resume membership evaluation one vector-sized batch at a time. Coalesce surviving VIDs
// across batch boundaries so an all-pass interval still maps to a single CSR range.
class VidRangeRefinement {
public:
    void Reset(RowRange range) {
        position = range.first;
        end = range.second;
        batch.clear();
        next = 0;
    }

    bool Empty() const { return position == end && next == batch.size(); }

    template <class Select>
    bool Next(int64_t batch_size, RowRange& range, Select select) {
        auto available = [&] {
            while (next == batch.size() && position < end) {
                batch.clear();
                next = 0;
                const auto begin = position;
                position += std::min(batch_size, end - position);
                select(begin, position, [&](RowRange selected) { batch.push_back(selected); });
            }
            return next != batch.size();
        };
        if (!available()) return false;
        range = batch[next++];
        while (available() && batch[next].first == range.second) range.second = batch[next++].second;
        return true;
    }

private:
    int64_t position = 0;
    int64_t end = 0;
    std::vector<RowRange> batch;
    size_t next = 0;
};

}  // namespace duckdb::graphar_scan
