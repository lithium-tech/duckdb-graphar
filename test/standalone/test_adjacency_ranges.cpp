#include "readers/adjacency_ranges.hpp"
#include "readers/full_scan_queue.hpp"
#include "readers/vid_ranges.hpp"

#include <atomic>
#include <barrier>
#include <chrono>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>

#define CHECK(condition)                                        \
    do {                                                        \
        if (!(condition)) throw std::runtime_error(#condition); \
    } while (false)

using namespace duckdb::graphar_scan;
using Key = std::pair<int64_t, int64_t>;

static std::vector<ChunkTask> SplitOrKeep(ChunkTask task, const std::vector<RowRange>& groups, size_t workers) {
    auto parts = SplitTask(task, groups, workers);
    if (parts.empty()) parts.push_back(std::move(task));
    return parts;
}

// Reference the pre-optimization physical batching, independently of CoverWindows/TrimWindows.
static std::vector<RowRange> ReferenceWindows(const std::vector<RowRange>& ranges, int64_t width) {
    std::vector<RowRange> windows;
    size_t cursor = 0;
    auto position = ranges.front().first;
    while (cursor < ranges.size()) {
        position = std::max(position, ranges[cursor].first);
        const auto end = position + std::min(width, ranges.back().second - position);
        if (!windows.empty() && windows.back().second == position)
            windows.back().second = end;
        else
            windows.emplace_back(position, end);
        SelectWindow(ranges, cursor, position, end, [](auto, auto) {});
        position = end;
    }
    return windows;
}

static std::vector<std::vector<int64_t>> CandidateBatches(const std::vector<RowRange>& ranges,
                                                          const std::vector<RowRange>& windows, int64_t width) {
    std::vector<std::vector<int64_t>> batches;
    if (ranges.empty()) return batches;
    size_t r = 0, w = 0;
    auto position = ranges.front().first;
    while (r < ranges.size()) {
        position = std::max(position, ranges[r].first);
        while (w < windows.size() && windows[w].second <= position) ++w;
        CHECK(w < windows.size() && windows[w].first <= position);
        const auto end = position + std::min(width, windows[w].second - position);
        auto& batch = batches.emplace_back();
        SelectWindow(ranges, r, position, end, [&](auto lo, auto hi) {
            for (auto i = lo; i < hi; ++i) batch.push_back(position + i);
        });
        CHECK(!batch.empty());
        position = end;
    }
    return batches;
}

static void CheckLogicalBalance(const std::vector<int64_t>& rows, size_t workers) {
    std::vector<ChunkTask> tasks;
    int64_t total = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i]) tasks.push_back({static_cast<int64_t>(i), 0, {{0, rows[i]}}});
        total += rows[i];
    }
    const auto partitions = tasks.size();
    SplitLogicalTasks(tasks, workers, [] {});
    if (!total) {
        CHECK(tasks.empty());
        return;
    }
    const auto threads = static_cast<int64_t>(std::min<uint64_t>(workers, total));
    const auto target = total / threads + (total % threads != 0);
    std::vector<int64_t> seen(rows.size(), 0), next_chunk(rows.size(), 0);
    int64_t previous_partition = -1;
    for (const auto& task : tasks) {
        CHECK(task.vertex_chunk >= previous_partition);
        CHECK(task.vertex_chunk >= 0 && static_cast<size_t>(task.vertex_chunk) < rows.size());
        const auto i = static_cast<size_t>(task.vertex_chunk);
        CHECK(task.edge_chunk == next_chunk[i]++);
        CHECK(task.ranges.size() == 1);
        CHECK(task.ranges.front().first == 0);
        const auto count = task.ranges.front().second;
        CHECK(count == std::min(target, rows[i] - seen[i]));
        CHECK(count > 0);
        seen[i] += count;
        previous_partition = task.vertex_chunk;
    }
    CHECK(seen == rows);
    CHECK(tasks.size() <= partitions + workers - 1);
}

int main() {
    // Logical tasks have no file boundaries. A heavy partition must split even if all workers have tasks.
    CheckLogicalBalance({6000000, 40000, 40000, 40000}, 4);
    CheckLogicalBalance({40000, 40000, 40000, 6000000}, 4);
    CheckLogicalBalance({6000000, 40000, 40000, 40000}, 1);
    CheckLogicalBalance({1, 0, 0, 1}, 32);
    CheckLogicalBalance({0, 0}, 4);
    CheckLogicalBalance({}, 4);
    CheckLogicalBalance({6000000}, 32);
    CheckLogicalBalance({100, 100, 100, 100}, 4);
    CheckLogicalBalance({std::numeric_limits<int64_t>::max() - 10, 10}, 32);
    for (size_t workers : {1, 4}) {
        std::vector<ChunkTask> tasks{{0, 0, {{0, std::numeric_limits<int64_t>::max()}}}, {1, 0, {{0, 1}}}};
        bool overflow = false;
        try {
            SplitLogicalTasks(tasks, workers, [] {});
        } catch (const std::overflow_error& e) {
            overflow = true;
            CHECK(std::string(e.what()) == "GraphAr adjacency cardinality overflow");
        }
        CHECK(overflow);
        CHECK(tasks.size() == 2);
        CHECK(tasks[0].ranges == std::vector<RowRange>({{0, std::numeric_limits<int64_t>::max()}}));
        CHECK(tasks[1].ranges == std::vector<RowRange>({{0, 1}}));
    }
    std::mt19937_64 balance_random(0x4c4f474943414cULL);
    for (int trial = 0; trial < 10000; ++trial) {
        std::vector<int64_t> rows(1 + balance_random() % 128);
        for (auto& count : rows) count = static_cast<int64_t>(balance_random() % 6000001);
        CheckLogicalBalance(rows, 1 + balance_random() % 64);
    }
    std::cout << "10000 randomized logical partition layouts and boundary cases passed\n";
    std::mt19937_64 random(0x47524150484152ULL);
    for (int trial = 0; trial < 4000; ++trial) {
        const int64_t chunk_size = 1 + random() % 64;
        const int64_t vertex_chunks = 1 + random() % 6;
        std::vector<ChunkTask> tasks;
        std::map<Key, std::set<int64_t>> expected;
        for (int64_t vertex_chunk = 0; vertex_chunk < vertex_chunks; ++vertex_chunk) {
            int64_t offset = 0;
            const int64_t num_vertices = 1 + random() % 40;
            for (int64_t vertex = 0; vertex < num_vertices; ++vertex) {
                const int64_t degree = random() % 5 == 0 ? 0 : random() % (chunk_size * 3);
                if (random() % 3 != 0) {
                    AppendRange(tasks, vertex_chunk, chunk_size, offset, offset + degree);
                    for (auto i = offset; i < offset + degree; ++i) {
                        expected[{vertex_chunk, i / chunk_size}].insert(i % chunk_size);
                    }
                }
                offset += degree;
            }
        }
        std::map<Key, std::set<int64_t>> actual;
        for (const auto& task : tasks) {
            const Key key{task.vertex_chunk, task.edge_chunk};
            CHECK(!actual.contains(key));
            size_t cursor = 0;
            for (int64_t pos = 0; pos < chunk_size;) {
                const int64_t end = std::min<int64_t>(chunk_size, pos + 1 + random() % 17);
                SelectWindow(task.ranges, cursor, pos, end, [&](int64_t lo, int64_t hi) {
                    for (auto i = lo; i < hi; ++i) {
                        CHECK(i >= 0 && i < end - pos);
                        CHECK(actual[key].insert(pos + i).second);
                    }
                });
                pos = end;
            }
            CHECK(cursor == task.ranges.size());
            // Physical groups may have different boundaries from vector windows.
            std::vector<RowRange> groups;
            for (int64_t pos = 0; pos < chunk_size;) {
                auto end = std::min<int64_t>(chunk_size, pos + 1 + random() % 13);
                groups.emplace_back(pos, end);
                pos = end;
            }
            const int64_t width = 1 + random() % 17;
            auto covered = CoverWindows(task.ranges, width);
            std::set<int64_t> expected_window_rows, covered_rows;
            for (const auto& range : covered)
                for (auto r = range.first; r < range.second; ++r) covered_rows.insert(r);
            size_t r = 0;
            auto pos = task.ranges.front().first;
            while (r < task.ranges.size()) {
                pos = std::max(pos, task.ranges[r].first);
                auto end = std::min(task.ranges.back().second, pos + width);
                for (auto row = pos; row < end; ++row) expected_window_rows.insert(row);
                SelectWindow(task.ranges, r, pos, end, [](auto, auto) {});
                pos = end;
            }
            CHECK(std::includes(expected_window_rows.begin(), expected_window_rows.end(), covered_rows.begin(),
                                covered_rows.end()));
            CHECK(CandidateBatches(task.ranges, covered, width) ==
                  CandidateBatches(task.ranges, ReferenceWindows(task.ranges, width), width));
            std::set<int64_t> split_rows;
            std::set<size_t> split_groups;
            for (const auto& part : SplitOrKeep(task, groups, 1 + random() % 5)) {
                for (const auto& range : part.ranges)
                    for (auto row = range.first; row < range.second; ++row) CHECK(split_rows.insert(row).second);
                for (auto group : IntersectingRowGroups(CoverWindows(part.ranges, width), groups))
                    CHECK(split_groups.insert(group).second);
            }
            CHECK(split_rows == expected.at(key));
            std::vector<RowRange> other_groups;
            for (int64_t start = 0; start < chunk_size;) {
                auto end = std::min<int64_t>(chunk_size, start + 1 + random() % 11);
                other_groups.emplace_back(start, end);
                start = end;
            }
            const auto common = CommonRowGroups(groups, other_groups);
            CHECK(HasMultipleIntersectingRowGroups(task.ranges, groups) ==
                  (IntersectingRowGroups(task.ranges, groups).size() > 1));
            CHECK(HasMultipleIntersectingRowGroups(task.ranges, common) ==
                  (IntersectingRowGroups(task.ranges, common).size() > 1));
            if (!HasMultipleIntersectingRowGroups(task.ranges, groups)) {
                CHECK(SplitTask(task, common, 4).empty());
            }
            std::set<size_t> first_groups, second_groups;
            split_rows.clear();
            for (const auto& part : SplitOrKeep(task, common, 1 + random() % 5)) {
                for (auto range : part.ranges)
                    for (auto row = range.first; row < range.second; ++row) CHECK(split_rows.insert(row).second);
                for (auto group : IntersectingRowGroups(part.ranges, groups)) CHECK(first_groups.insert(group).second);
                for (auto group : IntersectingRowGroups(part.ranges, other_groups))
                    CHECK(second_groups.insert(group).second);
            }
            CHECK(split_rows == expected.at(key));
            // Remove whole physical groups; the remaining windows must not cross a rejected group.
            std::vector<RowRange> kept;
            std::set<int64_t> allowed;
            for (auto group : groups) {
                if (random() % 2 == 0) continue;
                kept.push_back(group);
                for (auto row = group.first; row < group.second; ++row) allowed.insert(row);
            }
            const auto pruned = IntersectRanges(task.ranges, kept);
            const auto windows = IntersectRanges(covered, kept);
            std::set<int64_t> wanted, got;
            for (auto row : expected.at(key))
                if (allowed.contains(row)) wanted.insert(row);
            size_t selected_range = 0, window = 0;
            for (int64_t position = pruned.empty() ? 0 : pruned.front().first; selected_range < pruned.size();) {
                position = std::max(position, pruned[selected_range].first);
                while (window < windows.size() && windows[window].second <= position) ++window;
                CHECK(window < windows.size() && windows[window].first <= position);
                const auto end = std::min(windows[window].second, position + width);
                for (auto row = position; row < end; ++row) CHECK(allowed.contains(row));
                SelectWindow(pruned, selected_range, position, end, [&](auto lo, auto hi) {
                    for (auto row = lo; row < hi; ++row) CHECK(got.insert(position + row).second);
                });
                position = end;
            }
            CHECK(got == wanted);
        }
        CHECK(actual == expected);
    }
    std::vector<ChunkTask> tasks;
    AppendRange(tasks, 0, 100, 80, 230);
    AppendRange(tasks, 0, 100, 230, 230);
    AppendRange(tasks, 0, 100, 230, 300);
    CHECK(tasks.size() == 3);
    CHECK(tasks[0].ranges == std::vector<RowRange>({{80, 100}}));
    CHECK(tasks[1].ranges == std::vector<RowRange>({{0, 100}}));
    CHECK(tasks[2].ranges == std::vector<RowRange>({{0, 100}}));

    const std::vector<int64_t> counts{0, 230, 0, 100, 1};
    FullScanQueue<ChunkTask> full(counts.size(), 100, 1, false);
    auto unsplit = [](ChunkTask task, uint64_t) { return std::vector<ChunkTask>{std::move(task)}; };
    uint64_t task_id;
    std::vector<ChunkTask> expected_full;
    for (size_t i = 0; i < counts.size(); ++i) AppendRange(expected_full, i, 100, 0, counts[i]);
    ChunkTask next;
    size_t index = 0;
    size_t reads = 0;
    while (full.Next(
        [&](int64_t chunk) {
            ++reads;
            return counts.at(chunk);
        },
        unsplit, next, task_id)) {
        CHECK(index < expected_full.size());
        const auto& expected = expected_full[index++];
        CHECK(next.vertex_chunk == expected.vertex_chunk && next.edge_chunk == expected.edge_chunk);
        CHECK(next.ranges == expected.ranges);
        if (index == 1) CHECK(reads == 2);
    }
    CHECK(index == expected_full.size() && reads == counts.size());

    // Both partition loads must enter concurrently; neither can hold the dispatcher lock.
    FullScanQueue<ChunkTask> concurrent(2, 100, 4, true);
    std::barrier loaded(2);
    std::atomic<int> calls{0};
    std::mutex result_lock;
    std::map<Key, std::set<int64_t>> parallel_rows;
    std::map<uint64_t, std::pair<Key, RowRange>> task_ids;
    auto worker = [&] {
        ChunkTask task;
        uint64_t id;
        while (concurrent.Next(
            [&](int64_t) {
                ++calls;
                loaded.arrive_and_wait();
                return int64_t{80};
            },
            [](ChunkTask physical, uint64_t workers) { return SplitOrKeep(physical, {{0, 40}, {40, 80}}, workers); },
            task, id)) {
            std::lock_guard<std::mutex> guard(result_lock);
            CHECK(task_ids.emplace(id, std::make_pair(Key{task.vertex_chunk, task.edge_chunk}, task.ranges.front()))
                      .second);
            for (auto range : task.ranges)
                for (auto row = range.first; row < range.second; ++row)
                    CHECK((parallel_rows[{task.vertex_chunk, task.edge_chunk}].insert(row).second));
        }
    };
    std::thread a(worker), b(worker), c(worker), d(worker);
    a.join();
    b.join();
    c.join();
    d.join();
    CHECK(calls == 2 && task_ids.size() == 4 && parallel_rows.size() == 2);
    for (const auto& entry : parallel_rows) CHECK(entry.second.size() == 80);
    for (uint64_t id = 0; id < 4; ++id) {
        CHECK(task_ids.at(id).first == Key(static_cast<int64_t>(id / 2), 0));
        CHECK(task_ids.at(id).second ==
              RowRange(static_cast<int64_t>(id % 2 * 40), static_cast<int64_t>((id % 2 + 1) * 40)));
    }

    // Force a later count or file preparation to finish while its predecessor is still loading.
    for (bool split : {false, true}) {
        FullScanQueue<ChunkTask> ordered(split ? 1 : 2, 100, 4, split);
        std::promise<void> entered, successor, release;
        auto first_entered = entered.get_future();
        auto second_entered = successor.get_future();
        auto released = release.get_future();
        auto load = [&](int64_t chunk) {
            if (!split) {
                if (chunk == 0) {
                    entered.set_value();
                    released.wait();
                } else
                    successor.set_value();
            }
            return split ? int64_t{200} : int64_t{80};
        };
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            if (physical.edge_chunk == 0) {
                entered.set_value();
                released.wait();
            } else
                successor.set_value();
            return SplitOrKeep(physical, {{0, 50}, {50, 100}}, workers);
        };
        auto next_task = [&] {
            ChunkTask task;
            uint64_t id;
            CHECK(ordered.Next(load, prepare, task, id));
            return std::make_pair(id, task);
        };
        auto first = std::async(std::launch::async, next_task);
        first_entered.wait();
        auto second = std::async(std::launch::async, next_task);
        second_entered.wait();
        const bool returned_early = second.wait_for(std::chrono::milliseconds(30)) == std::future_status::ready;
        release.set_value();
        auto a_result = first.get();
        auto b_result = second.get();
        CHECK(!returned_early);
        std::vector<std::pair<uint64_t, ChunkTask>> ordered_tasks;
        ordered_tasks.push_back(std::move(a_result));
        ordered_tasks.push_back(std::move(b_result));
        ChunkTask task;
        uint64_t id;
        while (ordered.Next(load, prepare, task, id)) ordered_tasks.emplace_back(id, std::move(task));
        std::sort(ordered_tasks.begin(), ordered_tasks.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        CHECK(ordered_tasks.size() == (split ? 4 : 2));
        for (size_t i = 0; i < ordered_tasks.size(); ++i) {
            CHECK(ordered_tasks[i].first == i);
            const auto& part = ordered_tasks[i].second;
            if (split) {
                CHECK(part.vertex_chunk == 0 && part.edge_chunk == static_cast<int64_t>(i / 2));
                CHECK(part.ranges == std::vector<RowRange>(
                                         {{static_cast<int64_t>(i % 2 * 50), static_cast<int64_t>((i % 2 + 1) * 50)}}));
            } else {
                CHECK(part.vertex_chunk == static_cast<int64_t>(i) && part.edge_chunk == 0);
            }
        }
    }

    VidRanges domain({{-5, 2}, {1, 4}, {8, 11}, {10, 15}, {20, VidRanges::limit}});
    domain.Intersect(VidRanges({{1, 10}, {12, 21}}));
    CHECK(domain.Ranges() == std::vector<RowRange>({{1, 4}, {8, 10}, {12, 15}, {20, 21}}));
    std::map<int64_t, std::vector<RowRange>> partitions;
    domain.ForEachChunk(14, 4, [&](int64_t chunk, const std::vector<RowRange>& local) {
        CHECK(partitions.emplace(chunk, local).second);
    });
    CHECK(partitions.size() == 3);
    CHECK(partitions[0] == std::vector<RowRange>({{1, 4}}));
    CHECK(partitions[2] == std::vector<RowRange>({{0, 2}}));
    CHECK(partitions[3] == std::vector<RowRange>({{0, 2}}));
    // Reject corrupt endpoints before calculating a signed range length.
    bool invalid_range_rejected = false;
    try {
        CheckedRangeLength(std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max());
    } catch (const std::invalid_argument&) {
        invalid_range_rejected = true;
    }
    CHECK(invalid_range_rejected);
    CHECK(SplitTask({0, 0, {{0, 1}}}, {{0, 1}}, 4).empty());
    CHECK(SplitTask({0, 0, {{0, 2}}}, {{0, 1}, {1, 2}}, 1).empty());
    CHECK(!HasMultipleIntersectingRowGroups({}, {{0, 10}, {10, 20}}));
    CHECK(!HasMultipleIntersectingRowGroups({{1, 2}}, {}));
    CHECK(!HasMultipleIntersectingRowGroups({{1, 2}, {7, 9}}, {{0, 10}, {10, 20}}));
    CHECK(HasMultipleIntersectingRowGroups({{1, 2}, {19, 20}}, {{0, 10}, {10, 20}}));
    const std::vector<RowRange> padded_ranges{{0, 1}, {4096, 4097}};
    const std::vector<RowRange> padded_groups{{0, 1024}, {1024, 2048}, {2048, 3072}, {3072, 4096}, {4096, 5120}};
    CHECK(IntersectingRowGroups(ReferenceWindows(padded_ranges, 2048), padded_groups).size() == 3);
    CHECK(IntersectingRowGroups(CoverWindows(padded_ranges, 2048), padded_groups) == std::vector<size_t>({0, 4}));
    CHECK(IntersectingRowGroups({{0, 100}, {150, 200}}, {{0, 50}, {50, 100}, {100, 150}, {150, 200}}, 75) ==
          std::vector<size_t>({1, 3}));
    // Compare the physical row-group search against an independent intersection oracle.
    // Empty row groups have no physical rows, but their indices must still be preserved.
    const std::vector<RowRange> empty_groups{{0, 0}, {0, 5}, {5, 5}, {5, 10}, {10, 10}};
    CHECK(IntersectingRowGroups({{0, 10}}, empty_groups, 5) == std::vector<size_t>({3}));
    CHECK(IntersectingRowGroups({{0, 10}}, empty_groups, 10).empty());
    CHECK(IntersectingRowGroups({}, empty_groups).empty());
    CHECK(IntersectingRowGroups({{0, 10}}, {}).empty());
    std::vector<RowRange> many_groups;
    for (int64_t i = 0; i < 65536; ++i) many_groups.emplace_back(i * 16, (i + 1) * 16);
    CHECK(IntersectingRowGroups({{65534 * 16, 65536 * 16}}, many_groups, 65535 * 16) == std::vector<size_t>({65535}));
    CHECK(IntersectingRowGroups({{65536 * 16, 65536 * 16 + 1}}, many_groups).empty());
    CHECK(!HasMultipleIntersectingRowGroups({{65535 * 16, 65536 * 16}}, many_groups));
    CHECK(HasMultipleIntersectingRowGroups({{65534 * 16, 65536 * 16}}, many_groups));
    // Use a separate seed so the existing batching regression sequence is unchanged.
    std::mt19937_64 search_random(0x524f5747524f5550ULL);
    for (int trial = 0; trial < 10000; ++trial) {
        std::vector<RowRange> groups, ranges;
        int64_t end = 0;
        for (size_t i = 0, n = search_random() % 128; i < n; ++i) {
            const auto next = end + static_cast<int64_t>(search_random() % 32);
            groups.emplace_back(end, next);
            end = next;
        }
        for (int64_t pos = 0; pos < end;) {
            pos += static_cast<int64_t>(search_random() % 64);
            if (pos >= end) break;
            const auto next = std::min(end, pos + 1 + static_cast<int64_t>(search_random() % 16));
            ranges.emplace_back(pos, next);
            pos = next + 1;
        }
        const auto start = static_cast<int64_t>(search_random() % (end + 1));
        std::vector<size_t> expected, unclipped;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& group = groups[i];
            for (const auto& range : ranges) {
                if (std::max(range.first, group.first) < std::min(range.second, group.second)) {
                    unclipped.push_back(i);
                    break;
                }
            }
            for (const auto& range : ranges) {
                if (std::max({start, range.first, group.first}) < std::min(range.second, group.second)) {
                    expected.push_back(i);
                    break;
                }
            }
        }
        CHECK(IntersectingRowGroups(ranges, groups, start) == expected);
        CHECK(IntersectingRowGroups(ranges, groups) == unclipped);
        CHECK(HasMultipleIntersectingRowGroups(ranges, groups) == (unclipped.size() > 1));
    }
    std::cout << "10000 randomized physical row-group searches passed\n";
    size_t comparisons = 0;
    for (int trial = 0; trial < 10000; ++trial) {
        const int64_t length = 1 + random() % 512;
        const int64_t width = 1 + random() % 100;
        std::vector<RowRange> ranges, groups, kept;
        for (int64_t p = 0; p < length;) {
            p += random() % 12;
            if (p >= length) break;
            const auto end = std::min(length, p + 1 + static_cast<int64_t>(random() % 30));
            ranges.emplace_back(p, end);
            p = end + 1;
        }
        if (ranges.empty()) continue;
        for (int64_t p = 0; p < length;) {
            const auto end = std::min(length, p + 1 + static_cast<int64_t>(random() % 40));
            groups.emplace_back(p, end);
            if (random() % 2) kept.emplace_back(p, end);
            p = end;
        }
        const auto intersecting = std::count_if(groups.begin(), groups.end(), [&](const RowRange& group) {
            return std::any_of(ranges.begin(), ranges.end(), [&](const RowRange& range) {
                return range.first < group.second && group.first < range.second;
            });
        });
        CHECK(HasMultipleIntersectingRowGroups(ranges, groups) == (intersecting > 1));
        const auto before = ReferenceWindows(ranges, width);
        const auto after = CoverWindows(ranges, width);
        auto check = [&](const auto& candidates, const auto& original, const auto& trimmed) {
            CHECK(CandidateBatches(candidates, original, width) == CandidateBatches(candidates, trimmed, width));
            const auto a = IntersectingRowGroups(original, groups);
            const auto b = IntersectingRowGroups(trimmed, groups);
            CHECK(std::includes(a.begin(), a.end(), b.begin(), b.end()));
            ++comparisons;
        };
        check(ranges, before, after);
        // Match NativeParquetCursor's clipping without copying the window vector in production.
        const auto start = static_cast<int64_t>(random() % length);
        auto clipped = IntersectRanges(after, {{start, length}});
        CHECK(IntersectingRowGroups(clipped, groups) == IntersectingRowGroups(after, groups, start));
        const auto candidates = IntersectRanges(ranges, kept);
        if (candidates.empty()) continue;
        const auto orig_pruned = IntersectRanges(before, kept);
        auto new_pruned = IntersectRanges(after, kept);
        TrimWindows(new_pruned, candidates);
        check(candidates, orig_pruned, new_pruned);
        for (const auto& part : SplitOrKeep({0, 0, candidates}, groups, 1 + random() % 8)) {
            const std::vector<RowRange> extent{{part.ranges.front().first, part.ranges.back().second}};
            const auto orig_split = IntersectRanges(orig_pruned, extent);
            auto new_split = IntersectRanges(new_pruned, extent);
            TrimWindows(new_split, part.ranges);
            check(part.ranges, orig_split, new_split);
        }
    }
    std::cout << comparisons << " randomized candidate-batch and row-group comparisons passed\n";
    std::cout << "4000 randomized CSR layouts and VID domain boundary cases passed\n";
}
