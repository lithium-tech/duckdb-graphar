#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory_resource>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

using RowRange = std::pair<int64_t, int64_t>;
using RowRanges = std::pmr::vector<RowRange>;

// Half-open ranges within a physical chunk (vertex or edge), or a logical row partition when no files are read.
// Logical partitions use edge_chunk only as a task subdivision index, never as a physical path.
struct ChunkTask {
    int64_t vertex_chunk;
    int64_t edge_chunk;
    RowRanges ranges;
};

inline int64_t CheckedRangeLength(int64_t begin, int64_t end) {
    if (begin < 0 || end < begin) {
        throw std::invalid_argument("Invalid GraphAr adjacency range");
    }
    return end - begin;
}

// A resumable partition cursor. Pull supplies ordered partition-relative ranges on demand.
// Retain at most one mapped range beyond the next physical file, even for a huge CSR run.
class PhysicalPartition {
public:
    PhysicalPartition(int64_t chunk, int64_t chunk_size) : chunk(chunk), chunk_size(chunk_size) {}
    PhysicalPartition(int64_t chunk, int64_t chunk_size, int64_t rows)
        : chunk(chunk), chunk_size(chunk_size), current{0, rows}, exhausted(true) {}

    void SetMemoryResource(std::pmr::memory_resource* resource) { memory = resource; }

    bool Empty() const { return exhausted && current.first == current.second; }

    PhysicalPartition& Files() { return *this; }

    // A known range that reaches the next file boundary needs no further mapping or I/O.
    bool CanAdvanceInline() const {
        return exhausted || current.second - current.first >= chunk_size - current.first % chunk_size;
    }

    // Exact for a full partition, a lower bound for a selective producer.
    uint64_t FileCount() const {
        return emitted + (current.first == current.second
                              ? 0
                              : (current.second - 1) / chunk_size - current.first / chunk_size + 1);
    }

    std::optional<ChunkTask> NextFile() {
        return NextFile([](RowRange&) { return false; });
    }

    template <class Pull>
    std::optional<ChunkTask> NextFile(Pull pull) {
        auto refill = [&] {
            while (current.first == current.second && !exhausted) {
                exhausted = !pull(current);
                if (exhausted)
                    current = {0, 0};
                else
                    CheckedRangeLength(current.first, current.second);
            }
            return current.first != current.second;
        };
        if (!refill()) return std::nullopt;
        const auto file = current.first / chunk_size;
        ChunkTask task{chunk, file, RowRanges(memory)};
        do {
            const auto begin = current.first % chunk_size;
            const auto count = std::min(current.second - current.first, chunk_size - begin);
            const auto end = begin + count;
            if (!task.ranges.empty() && task.ranges.back().second == begin)
                task.ranges.back().second = end;
            else
                task.ranges.emplace_back(begin, end);
            current.first += count;
            // Ordered ranges cannot contribute to this file beyond its end. Do not pull ahead.
            if (end == chunk_size) break;
        } while (refill() && current.first / chunk_size == file);
        ++emitted;
        return task;
    }

private:
    const int64_t chunk;
    const int64_t chunk_size;
    RowRange current{0, 0};
    uint64_t emitted = 0;
    bool exhausted = false;
    std::pmr::memory_resource* memory = std::pmr::get_default_resource();
};

inline void AddLogicalRows(int64_t& total, int64_t rows) {
    if (rows > std::numeric_limits<int64_t>::max() - total)
        throw std::overflow_error("GraphAr adjacency cardinality overflow");
    total += rows;
}

// The metadata-only scan knows exact total cardinality, without building any physical tasks.
inline int64_t LogicalTaskSize(int64_t rows, size_t workers) {
    if (!rows) return 1;
    const auto threads = static_cast<int64_t>(std::min<uint64_t>(std::max<size_t>(1, workers), rows));
    return rows / threads + (rows % threads != 0);
}

// Trim only after windows have been coalesced. Keep their internal gaps and batch origins.
inline void TrimWindows(RowRanges& windows, const RowRanges& ranges) {
    size_t r = 0, out = 0;
    for (auto window : windows) {
        while (r < ranges.size() && ranges[r].second <= window.first) ++r;
        auto end = window.first;
        while (r < ranges.size() && ranges[r].first < window.second) {
            end = std::min(window.second, ranges[r].second);
            if (ranges[r].second > window.second) break;
            ++r;
        }
        if (end > window.first) windows[out++] = {window.first, end};
    }
    windows.resize(out);
}

// The scan processes whole vector windows, including gaps within a window.
inline RowRanges CoverWindows(const RowRanges& ranges, int64_t width) {
    RowRanges result(ranges.get_allocator().resource());
    if (ranges.empty()) return result;
    const auto limit = ranges.back().second;
    for (const auto& range : ranges) {
        const auto begin = result.empty() ? range.first : std::max(range.first, result.back().second);
        if (range.second <= begin) continue;
        const auto length = range.second - begin;
        const auto padding = (width - length % width) % width;
        const auto end = range.second + std::min(padding, limit - range.second);
        if (!result.empty() && result.back().second == begin)
            result.back().second = end;
        else
            result.emplace_back(begin, end);
    }
    TrimWindows(result, ranges);
    return result;
}

// The visitor returns false when no further row groups are needed.
template <class Visit>
inline void VisitIntersectingRowGroups(const RowRanges& ranges, const RowRanges& groups, int64_t start, Visit visit) {
    size_t r = 0;
    while (r < ranges.size() && ranges[r].second <= start) ++r;
    if (r == ranges.size() || groups.empty()) return;
    // Row groups have ordered physical ends. Jump over gaps between requested ranges,
    // not just the initial prefix. Adjacent groups still use a linear walk.
    size_t g = 0;
    while (g < groups.size() && r < ranges.size()) {
        while (r < ranges.size() && ranges[r].second <= groups[g].first) ++r;
        if (r == ranges.size()) return;
        const auto first_row = std::max(ranges[r].first, start);
        if (groups[g].second <= first_row) {
            // Exponentially bracket the gap before binary search. This keeps small
            // gaps cheap even in files containing many row groups.
            const auto remaining = groups.size() - g;
            size_t lo = 1, hi = 1;
            while (hi < remaining && groups[g + hi].second <= first_row) {
                lo = hi + 1;
                hi += std::min(hi, remaining - hi);
            }
            g = std::upper_bound(groups.begin() + g + lo, groups.begin() + g + hi, first_row,
                                 [](int64_t row, const RowRange& group) { return row < group.second; }) -
                groups.begin();
            continue;
        }
        if (groups[g].first < groups[g].second && !visit(g)) return;
        ++g;
    }
}

inline std::pmr::vector<size_t> IntersectingRowGroups(const RowRanges& ranges, const RowRanges& groups,
                                                      int64_t start = 0) {
    std::pmr::vector<size_t> selected(ranges.get_allocator().resource());
    VisitIntersectingRowGroups(ranges, groups, start, [&](size_t index) {
        selected.push_back(index);
        return true;
    });
    return selected;
}

inline bool HasMultipleIntersectingRowGroups(const RowRanges& ranges, const RowRanges& groups) {
    if (groups.size() <= 1) return false;
    size_t count = 0;
    VisitIntersectingRowGroups(ranges, groups, 0, [&](size_t) { return ++count < 2; });
    return count == 2;
}

// Only shared row-group boundaries can split a task without duplicating decoding.
inline RowRanges CommonRowGroups(const RowRanges& left, const RowRanges& right) {
    RowRanges result(left.get_allocator().resource());
    if (left.empty() || right.empty()) return result;
    int64_t begin = 0;
    const auto end = std::min(left.back().second, right.back().second);
    size_t i = 0, j = 0;
    while (i < left.size() && j < right.size()) {
        const auto a = left[i].second;
        const auto b = right[j].second;
        if (a == b && a > begin) {
            result.emplace_back(begin, a);
            begin = a;
        }
        if (a <= b) ++i;
        if (b <= a) ++j;
    }
    if (begin < end) result.emplace_back(begin, end);
    return result;
}

inline RowRanges IntersectRanges(const RowRanges& left, const RowRanges& right) {
    RowRanges result(left.get_allocator().resource());
    size_t i = 0, j = 0;
    while (i < left.size() && j < right.size()) {
        const auto lo = std::max(left[i].first, right[j].first);
        const auto hi = std::min(left[i].second, right[j].second);
        if (lo < hi) {
            if (!result.empty() && result.back().second == lo)
                result.back().second = hi;
            else
                result.emplace_back(lo, hi);
        }
        const auto a = left[i].second;
        const auto b = right[j].second;
        if (a <= b) ++i;
        if (b <= a) ++j;
    }
    return result;
}

// Split only at physical row-group boundaries, not at arbitrary row offsets.
// An empty result means the caller retains the original task.
inline std::vector<ChunkTask> SplitTask(const ChunkTask& task, const RowRanges& groups, size_t workers) {
    if (workers <= 1) return {};
    const auto selected = IntersectingRowGroups(task.ranges, groups);
    if (selected.size() <= 1) return {};
    const auto per_task = selected.size() / workers + (selected.size() % workers != 0);
    std::vector<ChunkTask> result;
    size_t r = 0;
    for (size_t g = 0; g < selected.size(); g += per_task) {
        const auto end_group = std::min(g + per_task, selected.size()) - 1;
        const auto begin = groups[selected[g]].first;
        const auto end = groups[selected[end_group]].second;
        ChunkTask part{task.vertex_chunk, task.edge_chunk, RowRanges(task.ranges.get_allocator().resource())};
        while (r < task.ranges.size() && task.ranges[r].second <= begin) ++r;
        for (size_t i = r; i < task.ranges.size() && task.ranges[i].first < end; ++i) {
            const auto lo = std::max(begin, task.ranges[i].first);
            const auto hi = std::min(end, task.ranges[i].second);
            if (lo < hi) part.ranges.emplace_back(lo, hi);
        }
        result.push_back(std::move(part));
    }
    return result;
}

// Monotone cursor; emitted positions are relative to the window.
template <class Emit>
inline void SelectWindow(const RowRanges& ranges, size_t& cursor, int64_t begin, int64_t end, Emit emit) {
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

}  // namespace duckdb::graphar_scan
