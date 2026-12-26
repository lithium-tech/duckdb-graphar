#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory_resource>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

using RowRange = std::pair<int64_t, int64_t>;
using RowRanges = std::pmr::vector<RowRange>;

// Bounded lookahead over an ordered range producer. Do not pull ahead when
// the current range can use the existing reader.
class CsrRangeBatch {
public:
    explicit CsrRangeBatch(std::pmr::memory_resource* memory) : ranges(memory) {}

    template <class Pull, class Limit>
    std::span<const RowRange> Next(Pull pull, Limit batch_limit) {
        if (index < ranges.size()) return std::span<const RowRange>(ranges).subspan(index++);
        ranges.clear();
        index = 0;
        if (exhausted) return {};
        const auto next = pull();
        if (!next) {
            exhausted = true;
            return {};
        }
        first = *next;
        const size_t limit = batch_limit(first);
        if (limit <= 1) return std::span<const RowRange>(&first, 1);
        auto following = pull();
        if (!following) {
            exhausted = true;
            return std::span<const RowRange>(&first, 1);
        }
        ranges.push_back(first);
        ranges.push_back(*following);
        while (ranges.size() < limit) {
            following = pull();
            if (!following) {
                exhausted = true;
                break;
            }
            ranges.push_back(*following);
        }
        index = 1;
        return ranges;
    }

    bool Done(bool producer_done = false) const { return (exhausted || producer_done) && index == ranges.size(); }

    void Release() {
        RowRanges(ranges.get_allocator()).swap(ranges);
        index = 0;
    }

private:
    RowRange first;
    RowRanges ranges;
    size_t index = 0;
    bool exhausted = false;
};

// Half-open ranges within a physical chunk (vertex or edge), or a logical row partition when no files are read.
// Logical partitions use edge_chunk only as a task subdivision index, never as a physical path.
struct ChunkTask {
    int64_t vertex_chunk;
    int64_t edge_chunk;
    RowRanges ranges;
    // Exact physical file length, when established without opening another file.
    std::optional<int64_t> file_rows = std::nullopt;
};

// A resumable partition cursor. Pull supplies ordered partition-relative ranges on demand.
// Retain at most one mapped range beyond the next physical file, even for a huge CSR run.
class PhysicalPartition {
public:
    PhysicalPartition(int64_t chunk, int64_t chunk_size, std::pmr::memory_resource* memory)
        : chunk(chunk), chunk_size(chunk_size), memory(memory) {}
    PhysicalPartition(int64_t chunk, int64_t chunk_size, int64_t rows, std::pmr::memory_resource* memory)
        : PhysicalPartition(chunk, chunk_size, RowRange{0, rows}, true, memory) {}
    PhysicalPartition(int64_t chunk, int64_t chunk_size, RowRange range, bool exact_partition_end,
                      std::pmr::memory_resource* memory)
        : chunk(chunk),
          chunk_size(chunk_size),
          current(range),
          exhausted(true),
          known_partition_end(exact_partition_end),
          memory(memory) {}

    bool Empty() const { return exhausted && current.first == current.second; }

    // The producer has established that no further ranges exist. The current
    // range may still span additional physical files. If its endpoint is
    // the final partition offset, it also establishes the exact partition length.
    void FinishRanges(bool exact_partition_end = false) {
        exhausted = true;
        known_partition_end = exact_partition_end;
    }

    PhysicalPartition& Files() { return *this; }

    // A known range that reaches the next file boundary needs no further mapping or I/O.
    bool CanAdvanceInline() const {
        return exhausted || current.second - current.first >= chunk_size - current.first % chunk_size;
    }

    // Exact for a full partition, a lower bound for a selective producer.
    uint64_t FileCount() const { return emitted + RemainingFiles(); }

    // Lower bound on files still to be emitted, excluding the file already returned.
    uint64_t LastRows() const { return last_rows; }
    uint64_t KnownNextRows() const {
        return std::min(current.second - current.first, chunk_size - current.first % chunk_size);
    }

    uint64_t RemainingFiles() const {
        return current.first == current.second ? 0 : (current.second - 1) / chunk_size - current.first / chunk_size + 1;
    }

    std::optional<ChunkTask> NextFile() {
        return NextFile([](RowRange&) { return false; });
    }

    template <class Pull>
    std::optional<ChunkTask> NextFile(Pull pull) {
        auto refill = [&] {
            while (current.first == current.second && !exhausted) {
                if (!pull(current)) {
                    FinishRanges();
                    current = {0, 0};
                }
            }
            return current.first != current.second;
        };
        last_rows = 0;
        if (!refill()) return std::nullopt;
        const auto file = current.first / chunk_size;
        ChunkTask task{chunk, file, RowRanges(memory)};
        do {
            if (known_partition_end) task.file_rows = std::min(chunk_size, current.second - file * chunk_size);
            const auto begin = current.first % chunk_size;
            const auto count = std::min(current.second - current.first, chunk_size - begin);
            const auto end = begin + count;
            if (!task.ranges.empty() && task.ranges.back().second == begin)
                task.ranges.back().second = end;
            else
                task.ranges.emplace_back(begin, end);
            current.first += count;
            last_rows += static_cast<uint64_t>(count);
            // Ordered ranges cannot contribute to this file beyond its end. Do not pull ahead.
            if (end == chunk_size) {
                task.file_rows = chunk_size;
                break;
            }
        } while (refill() && current.first / chunk_size == file);
        ++emitted;
        return task;
    }

private:
    const int64_t chunk;
    const int64_t chunk_size;
    RowRange current{0, 0};
    uint64_t emitted = 0;
    uint64_t last_rows = 0;
    bool exhausted = false;
    bool known_partition_end = false;
    std::pmr::memory_resource* const memory;
};

// Subdivide known logical work without exceeding the worker count.
inline int64_t LogicalTaskSize(int64_t rows, size_t workers, int64_t minimum = 1) {
    if (!rows) return minimum;
    const auto threads = static_cast<int64_t>(std::min<uint64_t>(std::max<size_t>(1, workers), rows));
    return std::max(minimum, rows / threads + (rows % threads != 0));
}

// The visitor returns false when no further row groups are needed.
template <class Visit>
inline void VisitIntersectingRowGroups(std::span<const RowRange> ranges, const RowRanges& groups, int64_t start,
                                       Visit visit) {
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

// Physical geometry is contiguous and ordered when available. Coverage is
// required before it can restrict a task's original selection.
inline bool RowGroupsCover(std::span<const RowRange> ranges, const RowRanges& groups) {
    return ranges.empty() || (!groups.empty() && groups.front().first <= ranges.front().first &&
                              ranges.back().second <= groups.back().second);
}

inline bool HasMultipleIntersectingRowGroups(const RowRanges& ranges, const RowRanges& groups) {
    if (groups.size() <= 1 || !RowGroupsCover(ranges, groups)) return false;
    size_t count = 0;
    VisitIntersectingRowGroups(ranges, groups, 0, [&](size_t) { return ++count < 2; });
    return count == 2;
}

// Tighten the native row-group floor only if at least one complete
// undecoded group belongs to the original candidate plan.
inline std::optional<size_t> SkippedCandidateGroupTarget(const RowRanges& ranges, const RowRanges& groups,
                                                         int64_t decoded_end, int64_t position) {
    if (groups.empty() || position <= decoded_end) return std::nullopt;
    const auto first = std::lower_bound(groups.begin(), groups.end(), decoded_end,
                                        [](const RowRange& group, int64_t row) { return group.first < row; });
    const auto target = std::upper_bound(groups.begin(), groups.end(), position,
                                         [](int64_t row, const RowRange& group) { return row < group.second; });
    if (first == groups.end() || target == groups.end() || first >= target || first->first >= target->first)
        return std::nullopt;
    const auto candidate = std::upper_bound(ranges.begin(), ranges.end(), first->first,
                                            [](int64_t row, const RowRange& range) { return row < range.second; });
    if (candidate == ranges.end() || candidate->first >= target->first) return std::nullopt;
    return static_cast<size_t>(target - groups.begin());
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
    if (workers <= 1 || !RowGroupsCover(task.ranges, groups)) return {};
    const auto selected = IntersectingRowGroups(task.ranges, groups);
    if (selected.size() <= 1) return {};
    // Common physical group width approximates decoding work. Compare the
    // weighted cuts with equal-group cuts before materializing any ranges.
    auto weight = [&](size_t i) {
        const auto& group = groups[selected[i]];
        return static_cast<uint64_t>(group.second - group.first);
    };
    const auto parts = std::min(workers, selected.size());
    const auto per_task = selected.size() / parts + (selected.size() % parts != 0);
    std::pmr::vector<size_t> equal_cuts(task.ranges.get_allocator().resource());
    uint64_t equal_peak = 0, total = 0;
    for (size_t g = 0; g < selected.size();) {
        const auto end = g + std::min(per_task, selected.size() - g);
        uint64_t rows = 0;
        while (g < end) rows += weight(g++);
        equal_peak = std::max(equal_peak, rows);
        total += rows;
        equal_cuts.push_back(end);
    }
    std::pmr::vector<size_t> weighted_cuts(task.ranges.get_allocator().resource());
    uint64_t weighted_peak = 0, remaining = total;
    for (size_t g = 0; g < selected.size();) {
        const auto left = parts - weighted_cuts.size();
        const auto target = remaining / left + (remaining % left != 0);
        auto rows = weight(g++);
        while (g + left <= selected.size()) {
            const auto next = weight(g);
            if (left > 1 && (rows >= target || (next > target - rows && next - (target - rows) > target - rows))) break;
            rows += next;
            ++g;
        }
        remaining -= rows;
        weighted_peak = std::max(weighted_peak, rows);
        weighted_cuts.push_back(g);
    }
    const auto& cuts = weighted_peak < equal_peak ? weighted_cuts : equal_cuts;
    std::vector<ChunkTask> result;
    result.reserve(cuts.size());
    size_t r = 0, g = 0;
    for (const auto cut : cuts) {
        const auto begin = groups[selected[g]].first;
        const auto end = groups[selected[cut - 1]].second;
        ChunkTask part{task.vertex_chunk, task.edge_chunk, RowRanges(task.ranges.get_allocator().resource()),
                       task.file_rows};
        while (r < task.ranges.size() && task.ranges[r].second <= begin) ++r;
        for (size_t i = r; i < task.ranges.size() && task.ranges[i].first < end; ++i) {
            const auto lo = std::max(begin, task.ranges[i].first);
            const auto hi = std::min(end, task.ranges[i].second);
            if (lo < hi) part.ranges.emplace_back(lo, hi);
        }
        result.push_back(std::move(part));
        g = cut;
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
