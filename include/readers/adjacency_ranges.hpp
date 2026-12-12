#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

using RowRange = std::pair<int64_t, int64_t>;

// Half-open ranges within a physical chunk (vertex or edge), or a logical row partition when no files are read.
// Logical partitions use edge_chunk only as a task subdivision index, never as a physical path.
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
template <class Check>
inline void AppendRange(std::vector<ChunkTask>& tasks, int64_t vertex_chunk, int64_t chunk_size, int64_t begin,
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

inline void AppendRange(std::vector<ChunkTask>& tasks, int64_t vertex_chunk, int64_t chunk_size, int64_t begin,
                        int64_t end) {
    AppendRange(tasks, vertex_chunk, chunk_size, begin, end, [] {});
}

// Balance non-empty logical partitions (one [0, rows) range each), without physical file boundaries.
template <class Check>
inline void SplitLogicalTasks(std::vector<ChunkTask>& tasks, size_t workers, Check check) {
    if (tasks.empty()) return;
    int64_t total_rows = 0;
    int64_t largest = 0;
    for (const auto& task : tasks) {
        check();
        const auto rows = task.ranges.front().second;
        if (rows > std::numeric_limits<int64_t>::max() - total_rows)
            throw std::overflow_error("GraphAr adjacency cardinality overflow");
        total_rows += rows;
        largest = std::max(largest, rows);
    }
    if (workers <= 1) return;
    const auto threads = static_cast<int64_t>(std::min<uint64_t>(workers, total_rows));
    const auto per_task = total_rows / threads + (total_rows % threads != 0);
    if (largest <= per_task) return;

    std::vector<ChunkTask> split;
    split.reserve(tasks.size());
    for (auto& task : tasks) {
        check();
        const auto rows = task.ranges.front().second;
        if (rows <= per_task)
            split.push_back(std::move(task));
        else
            AppendRange(split, task.vertex_chunk, per_task, 0, rows, check);
    }
    tasks = std::move(split);
}

// Trim only after windows have been coalesced. Keep their internal gaps and batch origins.
inline void TrimWindows(std::vector<RowRange>& windows, const std::vector<RowRange>& ranges) {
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
inline std::vector<RowRange> CoverWindows(const std::vector<RowRange>& ranges, int64_t width) {
    std::vector<RowRange> result;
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
inline void VisitIntersectingRowGroups(const std::vector<RowRange>& ranges, const std::vector<RowRange>& groups,
                                       int64_t start, Visit visit) {
    size_t r = 0;
    while (r < ranges.size() && ranges[r].second <= start) ++r;
    if (r == ranges.size() || groups.empty()) return;
    // Row groups have ordered physical ends. Skip the prefix before the first requested row.
    const auto first_row = std::max(ranges[r].first, start);
    size_t g = 0;
    if (groups.front().second <= first_row) {
        const auto first_group =
            std::upper_bound(groups.begin(), groups.end(), first_row,
                             [](int64_t row, const RowRange& group) { return row < group.second; });
        g = first_group - groups.begin();
    }
    for (; g < groups.size() && r < ranges.size(); ++g) {
        while (r < ranges.size() && ranges[r].second <= groups[g].first) ++r;
        if (r < ranges.size() && groups[g].first < groups[g].second &&
            std::max(ranges[r].first, start) < groups[g].second && !visit(g))
            return;
    }
}

inline std::vector<size_t> IntersectingRowGroups(const std::vector<RowRange>& ranges,
                                                 const std::vector<RowRange>& groups, int64_t start = 0) {
    std::vector<size_t> selected;
    VisitIntersectingRowGroups(ranges, groups, start, [&](size_t index) {
        selected.push_back(index);
        return true;
    });
    return selected;
}

inline bool HasMultipleIntersectingRowGroups(const std::vector<RowRange>& ranges, const std::vector<RowRange>& groups) {
    if (groups.size() <= 1) return false;
    size_t count = 0;
    VisitIntersectingRowGroups(ranges, groups, 0, [&](size_t) { return ++count < 2; });
    return count == 2;
}

// Only shared row-group boundaries can split a task without duplicating decoding.
inline std::vector<RowRange> CommonRowGroups(const std::vector<RowRange>& left, const std::vector<RowRange>& right) {
    if (left.empty() || right.empty()) return {};
    std::vector<RowRange> result;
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

inline std::vector<RowRange> IntersectRanges(const std::vector<RowRange>& left, const std::vector<RowRange>& right) {
    std::vector<RowRange> result;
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
inline std::vector<ChunkTask> SplitTask(const ChunkTask& task, const std::vector<RowRange>& groups, size_t workers) {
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
        ChunkTask part{task.vertex_chunk, task.edge_chunk, {}};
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
inline void SelectWindow(const std::vector<RowRange>& ranges, size_t& cursor, int64_t begin, int64_t end, Emit emit) {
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
