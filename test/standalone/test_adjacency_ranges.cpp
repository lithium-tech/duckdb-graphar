#include "readers/adjacency_frontier.hpp"
#include "readers/adjacency_ranges.hpp"
#include "readers/partition_scan_queue.hpp"
#include "readers/vid_ranges.hpp"
#include "reference_ranges.hpp"
#include "tracking_memory.hpp"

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

static std::vector<ChunkTask> SplitOrKeep(ChunkTask task, const RowRanges& groups, size_t workers) {
    auto parts = SplitTask(task, groups, workers);
    if (parts.empty()) parts.push_back(std::move(task));
    return parts;
}

// Enumerate the candidate rows emitted in bounded physical batches.
static std::vector<int64_t> CandidateRows(const RowRanges& ranges, int64_t width) {
    std::vector<int64_t> rows;
    if (ranges.empty()) return rows;
    size_t cursor = 0;
    auto position = ranges.front().first;
    while (cursor < ranges.size()) {
        position = std::max(position, ranges[cursor].first);
        const auto end = position + std::min(width, ranges.back().second - position);
        const auto before = rows.size();
        SelectWindow(ranges, cursor, position, end, [&](auto lo, auto hi) {
            for (auto i = lo; i < hi; ++i) rows.push_back(position + i);
        });
        CHECK(rows.size() > before);
        CHECK(rows.size() - before <= static_cast<size_t>(width));
        position = end;
    }
    return rows;
}

static void CheckLogicalBalance(const std::vector<int64_t>& rows, size_t workers) {
    constexpr int64_t minimum = 2048;
    for (size_t i = 0; i < rows.size(); ++i) {
        const auto target = LogicalTaskSize(rows[i], workers, minimum);
        CHECK(target >= minimum);
        PhysicalPartition part(i, target, rows[i], std::pmr::get_default_resource());
        int64_t seen = 0, next_chunk = 0;
        while (auto task = part.NextFile()) {
            CHECK(task->vertex_chunk == static_cast<int64_t>(i));
            CHECK(task->edge_chunk == next_chunk++);
            CHECK(task->ranges == RowRanges({{0, std::min(target, rows[i] - seen)}}));
            seen += task->ranges.front().second;
        }
        CHECK(seen == rows[i]);
        CHECK(static_cast<size_t>(next_chunk) <= workers);
    }
}

static void CheckKnownPhysicalRange() {
    // The singleton metadata-only fallback retains the original file
    // coordinates when coalescing cannot reduce task count.
    constexpr int64_t width = 17;
    for (bool exact_end : {false, true}) {
        for (RowRange range :
             {RowRange{0, 0}, RowRange{1, 2}, RowRange{17, 18}, RowRange{13, 69}, RowRange{16, 68}, RowRange{51, 51}}) {
            PhysicalPartition lazy(2, width, std::pmr::get_default_resource());
            PhysicalPartition known(2, width, range, exact_end, std::pmr::get_default_resource());
            bool supplied = false;
            auto pull = [&](RowRange& result) {
                if (supplied) return false;
                supplied = true;
                result = range;
                lazy.FinishRanges(exact_end);
                return true;
            };
            while (true) {
                auto expected = lazy.NextFile(pull);
                auto actual = known.NextFile();
                CHECK(bool(expected) == bool(actual));
                if (!expected) break;
                CHECK(expected->vertex_chunk == actual->vertex_chunk);
                CHECK(expected->edge_chunk == actual->edge_chunk);
                CHECK(expected->ranges == actual->ranges);
                CHECK(expected->file_rows == actual->file_rows);
            }
            CHECK(known.Empty());
        }
    }
}

static void CheckCsrLookahead() {
    std::mt19937_64 random(0x4353524241544348ULL);
    for (int trial = 0; trial < 4000; ++trial) {
        TrackingMemory memory;
        {
            RowRanges input;
            int64_t position = 0;
            for (size_t n = random() % 256; n > 0; --n) {
                const auto begin = position + 1 + static_cast<int64_t>(random() % 20);
                position = begin + 1 + static_cast<int64_t>(random() % 32);
                input.emplace_back(begin, position);
            }
            CsrRangeBatch batch(&memory);
            size_t consumed = 0, pulled = 0;
            auto pull = [&]() -> std::optional<RowRange> {
                if (pulled == input.size()) return std::nullopt;
                return input[pulled++];
            };
            while (true) {
                const auto limit = size_t{1} + random() % 32;
                const auto ranges = batch.Next(pull, [&](RowRange first) {
                    CHECK(first == input[consumed]);
                    return limit;
                });
                if (ranges.empty()) break;
                CHECK(consumed + ranges.size() <= input.size());
                CHECK(std::equal(ranges.begin(), ranges.end(), input.begin() + consumed));
                CHECK(pulled == consumed + ranges.size());
                ++consumed;
                CHECK(batch.Done(pulled == input.size()) == (consumed == input.size()));
            }
            CHECK(consumed == input.size());
            batch.Release();
            CHECK(memory.live == 0);
        }
        CHECK(memory.live == 0);
    }
    std::cout << "4000 bounded CSR lookahead comparisons passed\n";
}

// A controlled producer can publish peers before the first file completes.
// This models available independent work, not the DuckDB scheduler.
struct PlanningProbe {
    using Request = std::atomic<size_t>*;
    bool Park(Request request) {
        if (!request) return false;
        ++*request;
        return true;
    }
    void Wake(std::unique_lock<std::mutex>&) {}
};

static void CheckSkewedWork() {
    RowRanges groups;
    for (int64_t i = 0; i < 1024; i += 64) groups.emplace_back(i, i + 64);
    auto prepare = [&](ChunkTask physical, uint64_t workers) {
        return SplitOrKeep(std::move(physical), groups, workers);
    };
    // Two waves of uniform work already saturate all workers. Do not split.
    PartitionScanQueue<ChunkTask> uniform(64, 1024, 32, true, std::pmr::get_default_resource(), true);
    ChunkTask task;
    uint64_t id;
    size_t tasks = 0;
    while (uniform.Next([](int64_t) { return int64_t{1024}; }, prepare, task, id, [] {}) ==
           PartitionAcquireResult::READY) {
        CHECK(task.ranges == RowRanges({{0, 1024}}));
        if (++tasks % 32 == 0)
            for (size_t i = 0; i < 32; ++i) uniform.Complete();
    }
    CHECK(tasks == 64);

    // Skew observed in already prepared peers can justify splitting even
    // when the number of unreserved partitions exceeds the worker count.
    PartitionScanQueue<ChunkTask, PhysicalPartition, PlanningProbe> skewed(64, 1024, 32, true,
                                                                           std::pmr::get_default_resource(), true);
    std::atomic<size_t> parked{0};
    std::promise<void> entered;
    auto started = entered.get_future();
    auto next = [&](ChunkTask& output, uint64_t& task_id, bool block, bool first) {
        return skewed.Next([](int64_t chunk) { return chunk; },
                           [&](int64_t chunk) {
                               if (first && chunk == 0) {
                                   entered.set_value();
                                   const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
                                   while (parked.load() != 31) {
                                       if (std::chrono::steady_clock::now() > deadline)
                                           throw std::runtime_error("peer preparation did not complete");
                                       std::this_thread::yield();
                                   }
                               }
                               return PhysicalPartition(chunk, 1024, chunk == 0 ? 1024 : 1,
                                                        std::pmr::get_default_resource());
                           },
                           [](PhysicalPartition& part) { return part.NextFile(); }, prepare, output, task_id, [] {},
                           block ? &parked : nullptr);
    };
    auto first = std::async(std::launch::async, [&] { return next(task, id, false, true); });
    started.get();
    std::vector<std::future<PartitionAcquireResult>> peers;
    for (size_t i = 0; i < 31; ++i) {
        peers.push_back(std::async(std::launch::async, [&] {
            ChunkTask other;
            uint64_t other_id;
            return next(other, other_id, true, false);
        }));
    }
    for (auto& peer : peers) CHECK(peer.get() == PartitionAcquireResult::BLOCKED);
    CHECK(first.get() == PartitionAcquireResult::READY);
    std::vector<int64_t> rows(64);
    size_t heavy_parts = 0;
    do {
        if (task.vertex_chunk == 0) ++heavy_parts;
        for (const auto& range : task.ranges) rows[task.vertex_chunk] += range.second - range.first;
        skewed.Complete();
    } while (next(task, id, false, false) == PartitionAcquireResult::READY);
    CHECK(heavy_parts > 1 && heavy_parts <= 32);
    CHECK(rows[0] == 1024);
    CHECK(std::all_of(rows.begin() + 1, rows.end(), [](auto count) { return count == 1; }));

    // A final heavy file arrives before the earlier small tasks complete.
    // Both known-count and selective producers must expose their last file
    // when the final range ends exactly at a physical chunk boundary.
    struct SelectivePartition {
        int64_t chunk;
        PhysicalPartition files;
        CsrRangeBatch batch;
        std::optional<ChunkVertices::RangeCursor> vids;
        SelectivePartition(int64_t chunk, std::optional<uint64_t> dense_begin)
            : chunk(chunk),
              files(chunk, 1024, std::pmr::get_default_resource()),
              batch(std::pmr::get_default_resource()) {
            ChunkVertices vertices(65536);
            if (chunk == 31 && dense_begin) {
                for (auto vid = *dense_begin; vid < *dense_begin + 4096; ++vid) vertices.Insert(vid);
            } else {
                vertices.Insert(0);
            }
            vids.emplace(std::move(vertices));
        }
        PhysicalPartition& Files() { return files; }
    };
    auto check_tail = [&](auto& tail, auto next_tail) {
        for (int64_t i = 0; i < 31; ++i) {
            CHECK(next_tail() == PartitionAcquireResult::READY);
            CHECK(task.vertex_chunk == i && task.ranges == RowRanges({{0, 1}}));
        }
        CHECK(next_tail() == PartitionAcquireResult::READY);
        CHECK(task.vertex_chunk == 31);
        for (size_t i = 0; i < 31; ++i) tail.Complete();
        size_t parts = 0;
        int64_t rows = 0;
        do {
            CHECK(task.vertex_chunk == 31);
            ++parts;
            for (const auto& range : task.ranges) {
                CHECK(range.first == rows);
                rows = range.second;
            }
            CHECK(task.file_rows == 1024);
            tail.Complete();
        } while (next_tail() == PartitionAcquireResult::READY);
        CHECK(parts > 1 && parts <= std::min<size_t>(32, groups.size()) && rows == 1024);
        return parts;
    };
    PartitionScanQueue<ChunkTask> tail(32, 1024, 32, true, std::pmr::get_default_resource(), true);
    const auto tail_parts = check_tail(tail, [&] {
        return tail.Next([](int64_t chunk) { return chunk == 31 ? int64_t{1024} : int64_t{1}; }, prepare, task, id,
                         [] {});
    });
    auto check_selective_tail = [&](std::optional<uint64_t> dense_begin) {
        PartitionScanQueue<ChunkTask, SelectivePartition> selective_tail(32, 1024, 32, true,
                                                                         std::pmr::get_default_resource(), true);
        return check_tail(selective_tail, [&] {
            return selective_tail.Next([](int64_t chunk) { return chunk; },
                                       [&](int64_t chunk) { return SelectivePartition(chunk, dense_begin); },
                                       [](SelectivePartition& part) {
                                           return part.files.NextFile([&](RowRange& range) {
                                               const auto ranges = part.batch.Next(
                                                   [&]() -> std::optional<RowRange> {
                                                       const auto next = part.vids->Next([] {});
                                                       if (!next) return std::nullopt;
                                                       return RowRange{static_cast<int64_t>(next->first),
                                                                       static_cast<int64_t>(next->second)};
                                                   },
                                                   [](RowRange) { return size_t{1}; });
                                               if (ranges.empty()) return false;
                                               range = {0, part.chunk == 31 ? int64_t{1024} : int64_t{1}};
                                               if (part.batch.Done(part.vids->Exhausted())) {
                                                   part.files.FinishRanges();
                                                   part.batch.Release();
                                               }
                                               return true;
                                           });
                                       },
                                       prepare, task, id, [] {});
        });
    };
    const auto selective_tail_parts = check_selective_tail(std::nullopt);
    const auto dense_early = check_selective_tail(0);
    const auto dense_late = check_selective_tail(65536 - 4096);

    // Knowing the producer is done does not discard the remainder of a
    // mapped range that spans several edge chunks.
    PhysicalPartition spanning(0, 1024, std::pmr::get_default_resource());
    const auto first_file = spanning.NextFile([&](RowRange& range) {
        range = {7, 2050};
        spanning.FinishRanges();
        return true;
    });
    CHECK(first_file && first_file->edge_chunk == 0 && first_file->ranges == RowRanges({{7, 1024}}));
    CHECK(first_file->file_rows == 1024);
    CHECK(!spanning.Empty());
    const auto second = spanning.NextFile();
    CHECK(second && second->edge_chunk == 1 && second->ranges == RowRanges({{0, 1024}}));
    CHECK(!spanning.Empty());
    const auto last = spanning.NextFile();
    CHECK(last && last->edge_chunk == 2 && last->ranges == RowRanges({{0, 2}}));
    CHECK(!last->file_rows);
    CHECK(spanning.Empty());
    CHECK(!spanning.NextFile());

    // Full-partition counts describe the last short file exactly; a selective
    // producer may establish that same end through its final CSR endpoint.
    PhysicalPartition full(0, 1024, 2050, std::pmr::get_default_resource());
    CHECK(full.NextFile()->file_rows == 1024);
    CHECK(full.NextFile()->file_rows == 1024);
    CHECK(full.NextFile()->file_rows == 2);
    PhysicalPartition suffix(0, 1024, std::pmr::get_default_resource());
    const auto short_file = suffix.NextFile([&](RowRange& range) {
        range = {2049, 2050};
        suffix.FinishRanges(true);
        return true;
    });
    CHECK(short_file && short_file->file_rows == 2 && short_file->ranges == RowRanges({{1, 2}}));
    CHECK(suffix.Empty());
    const auto weighted = SplitTask({0, 0, {{0, 1000}}}, {{0, 700}, {700, 800}, {800, 900}, {900, 1000}}, 2);
    CHECK(weighted.size() == 2);
    CHECK(std::max(weighted[0].ranges.front().second, 1000 - weighted[1].ranges.front().first) == 700);
    const auto unequal =
        SplitTask({0, 0, {{0, 5600}}},
                  {{0, 200}, {200, 600}, {600, 2200}, {2200, 2300}, {2300, 2400}, {2400, 4000}, {4000, 5600}}, 4);
    CHECK(unequal.size() == 4);
    for (const auto& part : unequal) CHECK(part.ranges.back().second - part.ranges.front().first <= 1700);
    std::cout << "Shared split budget: uniform 64 tasks, observed heavy file " << heavy_parts
              << " tasks, terminal heavy file " << tail_parts << " tasks, selective terminal file "
              << selective_tail_parts << " tasks, dense early/late " << dense_early << "/" << dense_late << " tasks\n";
}

static void CheckLogicalBudget(size_t partitions, int64_t rows, size_t workers, size_t expected_tasks) {
    const auto limit = std::numeric_limits<int64_t>::max();
    PartitionScanQueue<ChunkTask> queue(partitions, limit, workers, true, std::pmr::get_default_resource(), true);
    ChunkTask task;
    uint64_t id;
    size_t tasks = 0;
    int64_t total = 0;
    auto prepare = [&](ChunkTask physical, uint64_t parallelism) {
        const auto count = physical.ranges.front().second;
        PhysicalPartition part(physical.vertex_chunk, LogicalTaskSize(count, parallelism, 2048), count,
                               std::pmr::get_default_resource());
        std::vector<ChunkTask> result;
        while (auto next = part.NextFile()) result.push_back(std::move(*next));
        return result;
    };
    while (queue.Next([&](int64_t) { return rows; }, prepare, task, id, [] {}) == PartitionAcquireResult::READY) {
        total += task.ranges.front().second;
        if (++tasks % workers == 0)
            for (size_t i = 0; i < workers; ++i) queue.Complete();
    }
    for (size_t i = 0; i < tasks % workers; ++i) queue.Complete();
    CHECK(tasks <= expected_tasks);
    CHECK(tasks >= partitions && (partitions != 1 || workers == 1 || tasks > 1));
    CHECK(total == static_cast<int64_t>(partitions) * rows);
}

static void CheckLateGroupGeometry() {
    std::mt19937_64 random(0x4c41544547524f55ULL);
    for (size_t trial = 0; trial < 10000; ++trial) {
        RowRanges groups, ranges;
        int64_t end = 0;
        for (size_t n = 1 + random() % 32; n; --n) {
            const auto start = end;
            end += static_cast<int64_t>(random() % 12);
            groups.emplace_back(start, end);
        }
        if (!end) continue;
        for (int64_t row = 0; row < end; ++row) {
            if (random() % 3) continue;
            if (!ranges.empty() && ranges.back().second == row)
                ++ranges.back().second;
            else
                ranges.emplace_back(row, row + 1);
        }
        const auto decoded_end = static_cast<int64_t>(random() % end);
        const auto position = decoded_end + static_cast<int64_t>(random() % (end - decoded_end));
        const auto target = std::find_if(groups.begin(), groups.end(), [&](RowRange group) {
            return group.first <= position && position < group.second;
        });
        bool expected = false;
        for (auto group = groups.begin(); group != target; ++group) {
            if (group->first < decoded_end || group->first == group->second) continue;
            for (const auto& range : ranges)
                if (range.first < group->second && group->first < range.second) expected = true;
        }
        const auto result = SkippedCandidateGroupTarget(ranges, groups, decoded_end, position);
        CHECK(result.has_value() == expected);
        if (result) CHECK(*result == static_cast<size_t>(target - groups.begin()));
    }
    std::cout << "10000 late physical group comparisons passed\n";
}

static void CheckPartitionPlanning() {
    std::mt19937_64 random(0x504152544954494fULL);
    for (int trial = 0; trial < 10000; ++trial) {
        const int64_t vertex_count = random() % 512;
        const int64_t vertex_size = 1 + random() % 64;
        const int64_t edge_size = 1 + random() % 128;
        RowRanges input;
        std::map<int64_t, std::vector<int64_t>> wanted_vids;
        for (size_t i = 0, n = random() % 64; i < n; ++i) {
            const int64_t begin = static_cast<int64_t>(random() % 600) - 30;
            const auto end = begin + static_cast<int64_t>(random() % 50);
            input.emplace_back(begin, end);
        }
        // Independent per-VID oracle, including overlapping, negative and out-of-domain ranges.
        for (int64_t vid = 0; vid < vertex_count; ++vid) {
            if (std::any_of(input.begin(), input.end(), [&](RowRange r) { return r.first <= vid && vid < r.second; })) {
                wanted_vids[vid / vertex_size].push_back(vid % vertex_size);
            }
        }
        VidPartitions selection(VidRanges(std::move(input)), vertex_count, vertex_size);
        CHECK(selection.Count() == static_cast<int64_t>(wanted_vids.size()));
        int64_t rows = 0;
        for (const auto& entry : wanted_vids) rows += entry.second.size();
        CHECK(selection.RowCount() == rows);
        std::vector<VidPartitions::Selection> reservations;
        for (int64_t i = 0; i < selection.Count(); ++i) reservations.push_back(selection.Reserve());
        auto expected = wanted_vids.begin();
        for (auto reserved : reservations) {
            CHECK(reserved.chunk == expected->first);
            std::vector<int64_t> vids;
            std::vector<int64_t> offsets{0};
            for (int64_t i = 0; i < selection.Width(reserved.chunk); ++i) {
                offsets.push_back(offsets.back() + static_cast<int64_t>(random() % (3 * edge_size + 1)));
            }
            PhysicalPartition partition(reserved.chunk, edge_size, std::pmr::get_default_resource());
            std::vector<ChunkTask> eager;
            auto input_cursor = reserved;
            RowRange range;
            while (selection.NextRange(input_cursor, range)) {
                for (auto vid = range.first; vid < range.second; ++vid) vids.push_back(vid);
                AppendReferenceRange(eager, reserved.chunk, edge_size, offsets.at(range.first),
                                     offsets.at(range.second));
            }
            CHECK(vids == expected->second);
            ++expected;
            auto pull = [&](RowRange& physical) {
                RowRange range;
                if (!selection.NextRange(reserved, range)) return false;
                physical = {offsets.at(range.first), offsets.at(range.second)};
                return true;
            };
            for (const auto& task : eager) {
                const auto next = partition.NextFile(pull);
                CHECK(next.has_value());
                CHECK(next->vertex_chunk == task.vertex_chunk && next->edge_chunk == task.edge_chunk);
                CHECK(next->ranges == task.ranges);
                if (next->file_rows) {
                    CHECK(*next->file_rows == std::min(edge_size, offsets.back() - next->edge_chunk * edge_size));
                }
            }
            CHECK(!partition.NextFile(pull));
            CHECK(partition.Empty());
            CHECK(partition.FileCount() == eager.size());
        }
        CHECK(expected == wanted_vids.end());
    }
    // Boundary cases without enumerating the entire physical plan.
    const auto limit = std::numeric_limits<int64_t>::max();
    VidPartitions all(VidRanges::Full(), limit, 1);
    CHECK(all.Count() == limit);
    CHECK(all.Reserve().chunk == 0);
    CHECK(all.Reserve().chunk == 1);
    VidPartitions tail(VidRanges({{limit - 3, limit}}), limit, 2);
    CHECK(tail.Count() == 2);
    const auto first = tail.Reserve();
    const auto last = tail.Reserve();
    CHECK(first.chunk == (limit - 3) / 2);
    CHECK(last.chunk == (limit - 1) / 2);
    auto last_cursor = last;
    RowRange tail_range;
    CHECK(tail.NextRange(last_cursor, tail_range) && tail_range == RowRange(0, 1));
    CHECK(!tail.NextRange(last_cursor, tail_range));

    PhysicalPartition large(0, 1, limit, std::pmr::get_default_resource());
    CHECK(large.FileCount() == static_cast<uint64_t>(limit));
    CHECK(large.NextFile()->edge_chunk == 0);
    CHECK(large.NextFile()->edge_chunk == 1);
    PhysicalPartition end(0, 100, std::pmr::get_default_resource());
    bool pulled = false;
    auto pull_end = [&](RowRange& range) {
        if (pulled) return false;
        pulled = true;
        range = {limit - 2, limit};
        return true;
    };
    CHECK(end.NextFile(pull_end)->ranges == RowRanges({{limit % 100 - 2, limit % 100}}));
    CHECK(end.FileCount() == 1);
    CHECK(end.Empty());

    // A million fragmented VID ranges in one partition: read only the first file plus one lookahead.
    PhysicalPartition fragmented(0, 100, std::pmr::get_default_resource());
    int64_t mapped = 0;
    auto pull_fragment = [&](RowRange& range) {
        if (mapped == 1000000) return false;
        range = {mapped * 2, mapped * 2 + 1};
        ++mapped;
        return true;
    };
    const auto f1 = fragmented.NextFile(pull_fragment);
    CHECK(f1->ranges.size() == 50 && mapped == 51);
    const auto f2 = fragmented.NextFile(pull_fragment);
    CHECK(f2->edge_chunk == 1 && f2->ranges.size() == 50 && mapped == 101);
    // One long CSR range never pulls the following VID until the long run has been consumed.
    PhysicalPartition supernode(0, 100, std::pmr::get_default_resource());
    size_t pulls = 0;
    auto pull_supernode = [&](RowRange& range) {
        ++pulls;
        if (pulls != 1) return false;
        range = {0, 6000000};
        return true;
    };
    CHECK(supernode.NextFile(pull_supernode)->edge_chunk == 0);
    CHECK(supernode.NextFile(pull_supernode)->edge_chunk == 1);
    CHECK(pulls == 1 && supernode.FileCount() == 60000);
    std::cout << "10000 randomized selective partition mappings and large-domain boundaries passed\n";
}

static void CheckSelectiveQueue() {
    // Later mappings may complete first; publication must still follow physical order.
    VidPartitions selection(VidRanges({{1, 5}, {8, 11}, {13, 17}, {21, 22}, {35, 40}}), 40, 4);
    struct SelectedPartition {
        explicit SelectedPartition(VidPartitions::Selection selected)
            : files(selected.chunk, 5, std::pmr::get_default_resource()), selected(selected) {}
        PhysicalPartition& Files() { return files; }
        PhysicalPartition files;
        VidPartitions::Selection selected;
    };
    PartitionScanQueue<ChunkTask, SelectedPartition> queue(selection.Count(), 5, 4, false,
                                                           std::pmr::get_default_resource());
    std::map<uint64_t, ChunkTask> actual;
    std::vector<ChunkTask> expected;
    const RowRanges input{{1, 5}, {8, 11}, {13, 17}, {21, 22}, {35, 40}};
    for (int64_t vid = 0; vid < 40; ++vid) {
        if (std::any_of(input.begin(), input.end(), [&](RowRange r) { return r.first <= vid && vid < r.second; })) {
            // Some selected partitions have no edges.
            if (vid / 4 != 2) AppendReferenceRange(expected, vid / 4, 5, (vid % 4) * 7, (vid % 4 + 1) * 7);
        }
    }
    std::mutex result_lock;
    auto reserve = [&](int64_t) { return selection.Reserve(); };
    auto read = [](VidPartitions::Selection part) { return SelectedPartition(part); };
    auto advance = [&](SelectedPartition& part) {
        return part.files.NextFile([&](RowRange& physical) {
            if (part.selected.chunk == 2) return false;
            RowRange range;
            if (!selection.NextRange(part.selected, range)) return false;
            physical = {range.first * 7, range.second * 7};
            return true;
        });
    };
    auto prepare = [](ChunkTask task, uint64_t) { return std::vector<ChunkTask>{std::move(task)}; };
    auto run = [&] {
        ChunkTask task;
        uint64_t id;
        while (queue.Next(reserve, read, advance, prepare, task, id, [] {}) == PartitionAcquireResult::READY) {
            std::lock_guard<std::mutex> guard(result_lock);
            CHECK(actual.emplace(id, std::move(task)).second);
        }
    };
    auto a = std::async(std::launch::async, run);
    auto b = std::async(std::launch::async, run);
    auto c = std::async(std::launch::async, run);
    auto d = std::async(std::launch::async, run);
    a.get();
    b.get();
    c.get();
    d.get();
    CHECK(actual.size() == expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        const auto& task = actual.at(i);
        CHECK(task.vertex_chunk == expected[i].vertex_chunk && task.edge_chunk == expected[i].edge_chunk);
        CHECK(task.ranges == expected[i].ranges);
    }

    // A LIMIT-like consumer must not map later partitions or expand a huge adjacency in advance.
    PartitionScanQueue<ChunkTask> lazy(1000000000, 1, 1, false, std::pmr::get_default_resource());
    size_t mapped = 0;
    ChunkTask task;
    uint64_t id;
    CHECK(lazy.Next(
              [&](int64_t chunk) {
                  ++mapped;
                  CHECK(chunk == 0);
                  return int64_t{6000000};
              },
              prepare, task, id, [] {}) == PartitionAcquireResult::READY);
    CHECK(mapped == 1 && id == 0 && task.edge_chunk == 0);
    CHECK(lazy.Next(
              [&](int64_t) {
                  ++mapped;
                  return int64_t{0};
              },
              prepare, task, id, [] {}) == PartitionAcquireResult::READY);
    CHECK(mapped == 1 && id == 1 && task.edge_chunk == 1);

    struct Resuming {
        explicit Resuming(int64_t chunk) : files(chunk, 100, std::pmr::get_default_resource()) {}
        PhysicalPartition& Files() { return files; }
        PhysicalPartition files;
        size_t pulls = 0;
    };
    auto reserve_resume = [](int64_t chunk) { return chunk; };
    auto read_resume = [](int64_t chunk) { return Resuming(chunk); };
    // A long mapped adjacency is handed out without re-entering the mapping callback for every file.
    PartitionScanQueue<ChunkTask, Resuming> known(1, 100, 4, false, std::pmr::get_default_resource());
    size_t advances = 0;
    auto advance_known = [&](Resuming& part) {
        ++advances;
        return part.files.NextFile([&](RowRange& range) {
            if (part.pulls++ != 0) return false;
            range = {0, 6000000};
            return true;
        });
    };
    for (uint64_t i = 0; i < 1000; ++i) {
        CHECK(known.Next(reserve_resume, read_resume, advance_known, prepare, task, id, [] {}) ==
              PartitionAcquireResult::READY);
        CHECK(id == i && task.edge_chunk == static_cast<int64_t>(i));
    }
    CHECK(advances == 1);

    PartitionScanQueue<ChunkTask> pruned(1, 100, 4, true, std::pmr::get_default_resource());
    auto split_pruned = [](ChunkTask physical, uint64_t workers) {
        if (physical.edge_chunk == 0) return std::vector<ChunkTask>{};
        return SplitOrKeep(std::move(physical), {{0, 50}, {50, 100}}, workers);
    };
    CHECK(pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}) ==
          PartitionAcquireResult::READY);
    CHECK(id == 0 && task.edge_chunk == 1 && task.ranges == RowRanges({{0, 50}}));
    CHECK(pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}) ==
          PartitionAcquireResult::READY);
    CHECK(id == 1 && task.edge_chunk == 1 && task.ranges == RowRanges({{50, 100}}));
    CHECK(pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}) ==
          PartitionAcquireResult::EXHAUSTED);
    std::cout << "selective queue order, early stop and pruning passed\n";
}

// A registration is not exhaustion: its producer must wake the parked caller
// on publication.
struct ParkingWitness {
    using Request = std::promise<void>*;
    bool Park(Request request) {
        if (!request) return false;
        CHECK(!parked);
        parked = request;
        return true;
    }
    void Wake(std::unique_lock<std::mutex>& guard) {
        if (auto* callback = std::exchange(parked, nullptr)) {
            guard.unlock();
            callback->set_value();
            guard.lock();
        }
    }
    Request parked = nullptr;
};

static void CheckQueueParking() {
    PartitionScanQueue<ChunkTask, PhysicalPartition, ParkingWitness> queue(1, 100, 2, false,
                                                                           std::pmr::get_default_resource());
    std::promise<void> entered, release, wake;
    auto started = entered.get_future();
    auto released = release.get_future();
    auto notified = wake.get_future();
    auto prepare = [](ChunkTask, uint64_t) -> std::vector<ChunkTask> { throw std::runtime_error("unexpected split"); };
    auto next = [&](bool producer) {
        ChunkTask task;
        uint64_t id = 0;
        return queue.Next(
            [&](int64_t) -> int64_t {
                CHECK(producer);
                entered.set_value();
                released.wait();
                return 1;
            },
            prepare, task, id, [] {}, producer ? nullptr : &wake);
    };
    auto producer = std::async(std::launch::async, next, true);
    const auto entered_status = started.wait_for(std::chrono::seconds(5));
    std::future<PartitionAcquireResult> consumer;
    try {
        consumer = std::async(std::launch::async, next, false);
    } catch (...) {
        release.set_value();
        throw;
    }
    const auto parked_status = consumer.wait_for(std::chrono::seconds(5));
    release.set_value();
    CHECK(producer.get() == PartitionAcquireResult::READY);
    CHECK(consumer.get() == PartitionAcquireResult::BLOCKED);
    CHECK(entered_status == std::future_status::ready && parked_status == std::future_status::ready);
    CHECK(notified.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    CHECK(next(false) == PartitionAcquireResult::EXHAUSTED);
    std::cout << "Queue parks until publication and resumes\n";
}

static void CheckPlanningMemory() {
    TrackingMemory memory;
    {
        RowRanges input({{10, 13}, {-1, 2}, {1, 5}, {8, 8}, {12, 14}}, &memory);
        VidRanges domain(std::move(input));
        CHECK(std::ranges::equal(domain.Ranges(), RowRanges({{0, 5}, {10, 14}})));
        const auto allocations = memory.allocations.load();
        auto full = VidRanges::Full(&memory);
        CHECK(full.IsFull() && !full.Empty() && full.CountWithin(VidRanges::limit) == VidRanges::limit);
        CHECK(memory.allocations == allocations);
        full.Intersect(std::move(domain));
        CHECK(std::ranges::equal(full.Ranges(), RowRanges({{0, 5}, {10, 14}})));
        CHECK(memory.live > 0);
        full.Intersect(VidRanges({{2, 11}}));
        CHECK(std::ranges::equal(full.Ranges(), RowRanges({{2, 5}, {10, 11}})));
        VidPartitions selected(std::move(full), 16, 8);
        CHECK(selected.Count() == 2 && selected.RowCount() == 4);
    }
    CHECK(memory.live == 0);
    {
        PartitionScanQueue<ChunkTask> queue(1, 256, 4, true, &memory);
        ChunkTask task{0, 0, RowRanges(&memory)};
        uint64_t task_id = 0;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            auto pruned = IntersectRanges(physical.ranges, {{0, 256}});
            auto indices = IntersectingRowGroups(pruned, {{0, 128}, {128, 256}});
            CHECK(indices == std::pmr::vector<size_t>({0, 1}));
            return SplitTask(physical, {{0, 64}, {64, 128}, {128, 192}, {192, 256}}, workers);
        };
        int64_t rows = 0;
        while (queue.Next([](int64_t) { return 256; }, prepare, task, task_id, [] {}) ==
               PartitionAcquireResult::READY) {
            CHECK(memory.live > 0);
            for (const auto& range : task.ranges) rows += range.second - range.first;
        }
        CHECK(rows == 256);
    }
    CHECK(memory.live == 0);
    std::cout << "Planning resource propagation and release passed\n";
}

// Simulated published filter masks include false positives. Check the
// extension's resumable VID selection and CSR task preparation, not DuckDB.
static void CheckRuntimeMembership() {
    std::mt19937_64 random(0x4a4f494e564944ULL);
    for (int trial = 0; trial < 4000; ++trial) {
        const int64_t width = 64 + random() % 960;
        const int64_t batch_size = 8 + random() % 57;
        const int64_t file_size = 17 + random() % 31;
        std::vector<int64_t> offsets(width + 1);
        std::vector<bool> prefix(width), bloom(width), candidates(width), selected(width);
        const bool has_prefix = trial % 3 != 0, has_bloom = trial % 4 != 0;
        for (int64_t vid = 0; vid < width; ++vid) {
            offsets[vid + 1] = offsets[vid] + random() % (trial % 3 ? 9 : 97);
            prefix[vid] = !has_prefix || random() % (trial % 2 ? 3 : 23) == 0;
            bloom[vid] = !has_bloom || random() % (trial % 3 ? 31 : 2) == 0;
            candidates[vid] = prefix[vid] && bloom[vid];
        }
        RowRanges original;
        for (int64_t pos = random() % 12; pos < width;) {
            auto end = std::min(width, pos + 1 + static_cast<int64_t>(random() % 150));
            original.emplace_back(pos, end);
            for (auto v = pos; v < end; ++v) selected[v] = true;
            pos = end + 1 + random() % 19;
        }
        auto classify = [&](RowRange r, VidMembershipProof proof) {
            if (trial % 5 == 0) return VidMembershipMatch::UNKNOWN;
            const bool check_prefix = proof != VidMembershipProof::BLOOM;
            const bool check_bloom = proof != VidMembershipProof::PREFIX;
            const auto width = r.second - r.first;
            const auto prefix_matches =
                check_prefix ? std::count(prefix.begin() + r.first, prefix.begin() + r.second, true) : width;
            const auto bloom_matches =
                check_bloom ? std::count(bloom.begin() + r.first, bloom.begin() + r.second, true) : width;
            if (!prefix_matches || !bloom_matches) return VidMembershipMatch::NONE;
            const bool complete = (check_prefix || !has_prefix) && (check_bloom || !has_bloom);
            return complete && prefix_matches == width && bloom_matches == width ? VidMembershipMatch::ALL
                                                                                 : VidMembershipMatch::UNKNOWN;
        };
        size_t index = 0, probes = 0;
        int64_t mapped_end = 0;
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        auto pull = [&]() -> std::optional<RowRange> {
            if (index == original.size()) return std::nullopt;
            return original[index++];
        };
        auto probe = [&](RowRange r, RowRanges& out, bool) {
            ++probes;
            auto count = std::count(candidates.begin() + r.first, candidates.begin() + r.second, true);
            if (count == r.second - r.first) return false;
            for (auto v = r.first; v < r.second; ++v)
                if (candidates[v]) {
                    if (!out.empty() && out.back().second == v)
                        ++out.back().second;
                    else
                        out.emplace_back(v, v + 1);
                }
            return true;
        };
        auto next = [&]() {
            return cursor.Next(
                pull, classify,
                [&](RowRange r) {
                    return NarrowVidRange(
                        r, 2 * batch_size,
                        [&](RowRange half) {
                            return classify(half, VidMembershipProof::PREFIX) == VidMembershipMatch::NONE;
                        },
                        [] {});
                },
                probe, [&](RowRange) { return trial % 7 != 0; }, [] {}, batch_size, file_size,
                [&](RowRange r, std::span<const RowRange> upcoming) {
                    // No speculative CSR replay, including when a block is
                    // rejected for excessive physical fragmentation.
                    CHECK(r.first >= mapped_end && r.first <= r.second && r.second <= width);
                    for (auto v = r.first; v < r.second; ++v) CHECK(selected[v]);
                    CHECK(std::is_sorted(upcoming.begin(), upcoming.end()));
                    mapped_end = r.second;
                    return RowRange{offsets[r.first], offsets[r.second]};
                },
                [&](RowRange) { return random() % 2 == 0; });
        };
        PhysicalPartition files(0, file_size, std::pmr::get_default_resource());
        std::vector<bool> actual(offsets.back());
        int64_t previous = 0;
        while (auto task = files.NextFile([&](RowRange& out) {
            const auto r = next();
            if (!r) return false;
            CHECK(r->first >= previous && r->first <= r->second && r->second <= offsets.back());
            previous = r->second;
            out = *r;
            if (cursor.Exhausted(index == original.size())) {
                if (cursor.EndsAt(width)) CHECK(r->second == offsets.back());
                files.FinishRanges(cursor.EndsAt(width));
            }
            return true;
        })) {
            if (task->file_rows)
                CHECK(*task->file_rows == std::min(file_size, offsets.back() - task->edge_chunk * file_size));
            for (auto r : task->ranges)
                for (auto row = r.first; row < r.second; ++row) {
                    const auto global = task->edge_chunk * file_size + row;
                    CHECK(global < offsets.back() && !actual[global]);
                    actual[global] = true;
                }
        }
        for (int64_t v = 0; v < width; ++v)
            for (auto row = offsets[v]; row < offsets[v + 1]; ++row) {
                CHECK(!actual[row] || selected[v]);
                CHECK(!selected[v] || !candidates[v] || actual[row]);
            }
        CHECK(cursor.Exhausted(index == original.size()));
        if (trial % 7 == 0) CHECK(probes == 0);
    }

    // Layout planning must compare physical partition coverage for unordered
    // scans, not just the number of individual VID candidates.
    VidRanges fragmented(RowRanges{{0, 1}, {100, 101}, {200, 201}, {299, 300}});
    CHECK(fragmented.CountWithin(300) == 4);
    CHECK(fragmented.PartitionCoverage(300, 100) == 300);
    CHECK(fragmented.PartitionCoverage(250, 100) == 250);
    CHECK(fragmented.PartitionCoverage(0, 100) == 0);
    CHECK(!fragmented.SampleWindows(300, 8));
    const auto sample = VidRanges::Full().SampleWindows(1048576, 2048);
    CHECK(sample && sample->front() == (RowRange{0, 2048}) && sample->back() == (RowRange{1046528, 1048576}));
    int64_t sample_matches = 0;
    for (const auto& range : *sample) {
        CHECK(range.second - range.first == 2048);
        for (auto v = range.first; v < range.second; ++v) sample_matches += v % 32 == 0;
    }
    CHECK(sample_matches == 192);
    // Coarse prefix narrowing is independent of fine admission. A low-degree
    // partition should not read its entire edge relation after a proof.
    {
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        bool pulled = false;
        auto classify = [](RowRange r) {
            return r.first >= 4096    ? VidMembershipMatch::NONE
                   : r.second <= 4096 ? VidMembershipMatch::ALL
                                      : VidMembershipMatch::UNKNOWN;
        };
        auto next = cursor.Next(
            [&]() -> std::optional<RowRange> {
                if (pulled) return std::nullopt;
                pulled = true;
                return RowRange{0, 1048576};
            },
            [&](RowRange r, VidMembershipProof) { return classify(r); },
            [&](RowRange r) {
                return NarrowVidRange(
                    r, 4096, [&](RowRange half) { return classify(half) == VidMembershipMatch::NONE; }, [] {});
            },
            [](RowRange, RowRanges&, bool) {
                throw std::runtime_error("unexpected fine probe");
                return false;
            },
            [](RowRange) { return false; }, [] {}, 2048, 65536, [](RowRange r, std::span<const RowRange>) { return r; },
            [](RowRange) { return false; });
        CHECK(next == (RowRange{0, 4096}));
        CHECK(cursor.Exhausted(true));
    }
    // In a degree-skewed block, 50% rejected VID can mean almost no rejected
    // edges. Keep one physical interval instead of 1024 fragmented runs.
    {
        constexpr int64_t width = 2048;
        RowRanges candidates, rows;
        std::vector<int64_t> offsets(width + 1);
        for (int64_t v = 0; v < width; ++v) {
            offsets[v + 1] = offsets[v] + (v % 2 == 0 ? 1000 : 1);
            if (v % 2 == 0) candidates.emplace_back(v, v + 1);
        }
        int64_t previous = 0;
        const auto result =
            MapMembershipBlock({0, width}, candidates, rows, 65536, [&](RowRange r, std::span<const RowRange>) {
                CHECK(r.first >= previous);
                previous = r.second;
                return RowRange{offsets[r.first], offsets[r.second]};
            });
        CHECK(!result.refined && result.includes_end && rows.size() == 1 && rows.front() == (RowRange{0, 1025024}));
    }
    // A useful file-skipping gap must not pay for unrelated small gaps.
    {
        constexpr int64_t width = 2048, file_size = 65536;
        RowRanges candidates, rows;
        std::vector<int64_t> offsets(width + 1);
        for (int64_t vid = 0; vid < width; ++vid) {
            offsets[vid + 1] = offsets[vid] + (vid == 0 ? file_size : vid % 2 ? 1000 : 3);
            if (vid % 2) candidates.emplace_back(vid, vid + 1);
        }
        int64_t previous = 0;
        const auto result =
            MapMembershipBlock({0, width}, candidates, rows, file_size, [&](RowRange range, std::span<const RowRange>) {
                CHECK(range.first >= previous);
                previous = range.second;
                return RowRange{offsets[range.first], offsets[range.second]};
            });
        CHECK(result.refined && result.includes_end && rows.size() == 1);
        CHECK(rows.front() == (RowRange{file_size, offsets.back()}));
    }
    // Coarse CSR mapping must expose its own two endpoints even when no
    // subsequent coarse interval can be buffered (cold reader, EOF or fine).
    for (bool lookahead : {false, true})
        for (bool fine : {false, true}) {
            VidMembershipRanges cursor(std::pmr::get_default_resource());
            int pulled = 0;
            const RowRange first{100, 8000};
            const auto next = cursor.Next(
                [&]() -> std::optional<RowRange> {
                    if (pulled++ == 0) return first;
                    if (fine && pulled == 2) return RowRange{9000, 12000};
                    return std::nullopt;
                },
                [&](RowRange range, VidMembershipProof proof) {
                    CHECK(proof == VidMembershipProof::PREFIX);
                    return range == first ? VidMembershipMatch::ALL : VidMembershipMatch::UNKNOWN;
                },
                [](RowRange range) { return range; },
                [](RowRange range, RowRanges& out, bool) {
                    out.emplace_back(range.first, range.first + 1);
                    return true;
                },
                [](RowRange) { return true; }, [] {}, 2048, 65536,
                [&](RowRange range, std::span<const RowRange> upcoming) {
                    CHECK(range == first && upcoming.size() == 1 && upcoming.front() == first);
                    return range;
                },
                [&](RowRange) { return lookahead; });
            CHECK(next == first);
        }
    // A single excluded high-degree vertex can justify refinement even when
    // almost all VIDs match. The physical decision uses the actual CSR span.
    {
        constexpr int64_t width = 2048, excluded = width / 2;
        RowRanges candidates{{0, excluded}, {excluded + 1, width}}, rows;
        auto offset = [](int64_t vid) { return vid * 4 + (vid > excluded ? 1000000 - 4 : 0); };
        const auto result =
            MapMembershipBlock({0, width}, candidates, rows, 65536, [&](RowRange range, std::span<const RowRange>) {
                return RowRange{offset(range.first), offset(range.second)};
            });
        CHECK(result.refined && result.includes_end && rows.size() == 2);
        CHECK(rows.front() == (RowRange{0, offset(excluded)}));
        CHECK(rows.back() == (RowRange{offset(excluded + 1), offset(width)}));
    }
    // Coarse short static intervals do not invoke the vector executor, even
    // if their membership is uncertain. Maintain lookahead and coordinates.
    {
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        int64_t i = 0, rows = 0;
        auto next = [&] {
            return cursor.Next(
                [&]() -> std::optional<RowRange> {
                    if (i == 100000) return std::nullopt;
                    const auto start = 3 * i++;
                    return RowRange{start, start + 2};
                },
                [](RowRange, VidMembershipProof) { return VidMembershipMatch::UNKNOWN; }, [](RowRange r) { return r; },
                [](RowRange, RowRanges&, bool) {
                    throw std::runtime_error("short interval probed");
                    return false;
                },
                [](RowRange) { return true; }, [] {}, 2048, 65536,
                [](RowRange r, std::span<const RowRange>) { return r; }, [](RowRange) { return true; });
        };
        while (auto range = next()) rows += range->second - range->first;
        CHECK(rows == 200000 && cursor.Exhausted(true));
    }
    // The initial short range can use a complete membership statistics
    // proof. Ranges that may be vector-probed must not enumerate Bloom keys
    // through statistics first, including the retained tail after backoff.
    {
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        size_t index = 0, full_checks = 0, probes = 0;
        const std::array<RowRange, 2> input{{{0, 2}, {100, 4200}}};
        auto next = [&] {
            return cursor.Next(
                [&]() -> std::optional<RowRange> {
                    if (index == input.size()) return std::nullopt;
                    return input[index++];
                },
                [&](RowRange range, VidMembershipProof proof) {
                    if (proof != VidMembershipProof::PREFIX) {
                        CHECK(range == input[0]);
                        ++full_checks;
                        return VidMembershipMatch::NONE;
                    }
                    return VidMembershipMatch::UNKNOWN;
                },
                [](RowRange range) { return range; },
                [&](RowRange, RowRanges&, bool) {
                    ++probes;
                    return false;
                },
                [](RowRange) { return true; }, [] {}, 2048, 65536,
                [](RowRange range, std::span<const RowRange>) { return range; }, [](RowRange) { return false; });
        };
        CHECK(next() == input[1]);
        CHECK(!next());
        CHECK(full_checks == 1 && probes > 0);
    }
    // When fine admission fails, bounded Bloom proof must not be lost.
    // Never repeat prefix evaluation or run Bloom statistics before a probe.
    for (const int64_t width : {2047, 2048, 2049, 65536})
        for (bool admit : {false, true}) {
            constexpr int64_t batch = 2048;
            VidMembershipRanges cursor(std::pmr::get_default_resource());
            bool pulled = false;
            size_t prefix_checks = 0, bloom_checks = 0, full_checks = 0, probes = 0, maps = 0;
            const auto next = cursor.Next(
                [&]() -> std::optional<RowRange> {
                    if (pulled) return std::nullopt;
                    pulled = true;
                    return RowRange{0, width};
                },
                [&](RowRange range, VidMembershipProof proof) {
                    CHECK(range == (RowRange{0, width}));
                    switch (proof) {
                        case VidMembershipProof::PREFIX:
                            ++prefix_checks;
                            return VidMembershipMatch::UNKNOWN;
                        case VidMembershipProof::BLOOM:
                            ++bloom_checks;
                            return VidMembershipMatch::NONE;
                        case VidMembershipProof::ALL:
                            ++full_checks;
                            return VidMembershipMatch::NONE;
                    }
                    throw std::runtime_error("unexpected membership proof");
                },
                [](RowRange range) { return range; },
                [&](RowRange, RowRanges&, bool) {
                    ++probes;
                    return true;  // no surviving VID, so no CSR mapping
                },
                [&](RowRange) { return admit; }, [] {}, batch, 65536,
                [&](RowRange range, std::span<const RowRange>) {
                    ++maps;
                    return range;  // one edge per VID
                },
                [](RowRange) { return false; });
            if (width < batch) {
                CHECK(!next && full_checks == 1 && !prefix_checks && !bloom_checks && !probes && !maps);
            } else if (admit) {
                CHECK(!next && prefix_checks == 1 && !full_checks && !bloom_checks && probes && !maps);
            } else if (width == batch) {
                CHECK(!next && prefix_checks == 1 && bloom_checks == 1 && !full_checks && !probes && !maps);
            } else {
                CHECK(next == (RowRange{0, width}) && prefix_checks == 1 && !full_checks && !bloom_checks && !probes &&
                      maps == 1);
            }
            CHECK(cursor.Exhausted(true));
        }
    // Prefix narrowing can make a previously broad range eligible for a
    // bounded Bloom proof even though no vector probe will run.
    {
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        bool pulled = false;
        size_t prefix_checks = 0, bloom_checks = 0;
        const auto next = cursor.Next(
            [&]() -> std::optional<RowRange> {
                if (pulled) return std::nullopt;
                pulled = true;
                return RowRange{0, 4097};
            },
            [&](RowRange range, VidMembershipProof proof) {
                if (proof == VidMembershipProof::PREFIX) {
                    CHECK(range == (RowRange{0, 4097}));
                    ++prefix_checks;
                    return VidMembershipMatch::UNKNOWN;
                }
                CHECK(proof == VidMembershipProof::BLOOM && range == (RowRange{0, 2048}));
                ++bloom_checks;
                return VidMembershipMatch::NONE;
            },
            [](RowRange) { return RowRange{0, 2048}; },
            [](RowRange, RowRanges&, bool) -> bool { throw std::runtime_error("unexpected probe"); },
            [](RowRange) { return false; }, [] {}, 2048, 65536,
            [](RowRange, std::span<const RowRange>) -> RowRange { throw std::runtime_error("unexpected CSR mapping"); },
            [](RowRange) { return false; });
        CHECK(!next && prefix_checks == 1 && bloom_checks == 1 && cursor.Exhausted(true));
    }
    // A dense first block must not disable later refinement. A completely
    // dense Bloom-like range, conversely, must remain one count-based range
    // with a bounded number of probes rather than a CSR range per block.
    for (bool dense : {false, true}) {
        constexpr int64_t width = 65536, batch = 2048;
        VidMembershipRanges cursor(std::pmr::get_default_resource());
        bool pulled = false;
        size_t probes = 0, maps = 0;
        int64_t rows = 0, previous = 0;
        auto next = [&] {
            return cursor.Next(
                [&]() -> std::optional<RowRange> {
                    if (pulled) return std::nullopt;
                    pulled = true;
                    return RowRange{0, width};
                },
                [](RowRange, VidMembershipProof) { return VidMembershipMatch::UNKNOWN; }, [](RowRange r) { return r; },
                [&](RowRange r, RowRanges& out, bool) {
                    ++probes;
                    if (dense || r.first < batch) return false;
                    for (auto v = r.first; v < r.second; ++v)
                        if (v % 32 == 0) out.emplace_back(v, v + 1);
                    return true;
                },
                [](RowRange) { return true; }, [] {}, batch, 65536,
                [&](RowRange r, std::span<const RowRange>) {
                    CHECK(r.first >= previous);
                    previous = r.second;
                    ++maps;
                    return RowRange{r.first * 4, r.second * 4};
                },
                [](RowRange) { return true; });
        };
        while (auto range = next()) rows += range->second - range->first;
        CHECK(cursor.Exhausted(true));
        if (dense) {
            CHECK(rows == width * 4 && maps == 1 && probes < 10);
        } else {
            CHECK(rows == 16128 && probes == 32);
        }
    }
    CHECK(NarrowVidRange(
              {0, 4096}, 64, [](RowRange r) { return r.second <= 4000 || r.first > 4000; }, [] {}) ==
          (RowRange{3968, 4032}));
    std::cout << "4000 runtime membership / CSR physical task comparisons and targeted work bounds passed\n";
}

int main() {
    CheckRuntimeMembership();
    CheckPlanningMemory();
    CheckQueueParking();
    CheckPartitionPlanning();
    CheckSelectiveQueue();
    CheckCsrLookahead();
    CheckKnownPhysicalRange();
    CheckSkewedWork();
    CheckLateGroupGeometry();
    CheckLogicalBudget(1, 1048576, 32, 32);
    CheckLogicalBudget(64, 33554432, 32, 64);
    // Logical tasks are subdivided independently, without a global count pass.
    CheckLogicalBalance({6000000, 40000, 40000, 40000}, 4);
    CheckLogicalBalance({40000, 40000, 40000, 6000000}, 4);
    CheckLogicalBalance({6000000, 40000, 40000, 40000}, 1);
    CheckLogicalBalance({1, 0, 0, 1}, 32);
    CheckLogicalBalance({0, 0}, 4);
    CheckLogicalBalance({}, 4);
    CheckLogicalBalance({6000000}, 32);
    CheckLogicalBalance({100, 100, 100, 100}, 4);
    CheckLogicalBalance({std::numeric_limits<int64_t>::max(), 10}, 32);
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
                    AppendReferenceRange(tasks, vertex_chunk, chunk_size, offset, offset + degree);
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
            RowRanges groups;
            for (int64_t pos = 0; pos < chunk_size;) {
                auto end = std::min<int64_t>(chunk_size, pos + 1 + random() % 13);
                groups.emplace_back(pos, end);
                pos = end;
            }
            const int64_t width = 1 + random() % 17;
            const auto& wanted_rows = expected.at(key);
            CHECK(CandidateRows(task.ranges, width) == std::vector<int64_t>(wanted_rows.begin(), wanted_rows.end()));
            std::set<int64_t> split_rows;
            std::set<size_t> split_groups;
            for (const auto& part : SplitOrKeep(task, groups, 1 + random() % 5)) {
                for (const auto& range : part.ranges)
                    for (auto row = range.first; row < range.second; ++row) CHECK(split_rows.insert(row).second);
                for (auto group : IntersectingRowGroups(part.ranges, groups)) CHECK(split_groups.insert(group).second);
            }
            CHECK(split_rows == expected.at(key));
            RowRanges other_groups;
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
            // Compare pruning with the independent set of retained physical rows.
            RowRanges kept;
            std::set<int64_t> allowed;
            for (auto group : groups) {
                if (random() % 2 == 0) continue;
                kept.push_back(group);
                for (auto row = group.first; row < group.second; ++row) allowed.insert(row);
            }
            const auto pruned = IntersectRanges(task.ranges, kept);
            std::vector<int64_t> wanted;
            for (auto row : expected.at(key))
                if (allowed.contains(row)) wanted.push_back(row);
            CHECK(CandidateRows(pruned, width) == wanted);
        }
        CHECK(actual == expected);
    }
    std::vector<ChunkTask> tasks;
    AppendReferenceRange(tasks, 0, 100, 80, 230);
    AppendReferenceRange(tasks, 0, 100, 230, 230);
    AppendReferenceRange(tasks, 0, 100, 230, 300);
    CHECK(tasks.size() == 3);
    CHECK(tasks[0].ranges == RowRanges({{80, 100}}));
    CHECK(tasks[1].ranges == RowRanges({{0, 100}}));
    CHECK(tasks[2].ranges == RowRanges({{0, 100}}));

    const std::vector<int64_t> counts{0, 230, 0, 100, 1};
    PartitionScanQueue<ChunkTask> full(counts.size(), 100, 1, false, std::pmr::get_default_resource());
    auto unsplit = [](ChunkTask task, uint64_t) { return std::vector<ChunkTask>{std::move(task)}; };
    uint64_t task_id;
    std::vector<ChunkTask> expected_full;
    for (size_t i = 0; i < counts.size(); ++i) AppendReferenceRange(expected_full, i, 100, 0, counts[i]);
    ChunkTask next;
    size_t index = 0;
    size_t reads = 0;
    while (full.Next(
               [&](int64_t chunk) {
                   ++reads;
                   return counts.at(chunk);
               },
               unsplit, next, task_id, [] {}) == PartitionAcquireResult::READY) {
        CHECK(index < expected_full.size());
        const auto& expected = expected_full[index++];
        CHECK(next.vertex_chunk == expected.vertex_chunk && next.edge_chunk == expected.edge_chunk);
        CHECK(next.ranges == expected.ranges);
        if (index == 1) CHECK(reads == 2);
    }
    CHECK(index == expected_full.size() && reads == counts.size());

    // Both partition loads must enter concurrently; neither can hold the dispatcher lock.
    PartitionScanQueue<ChunkTask> concurrent(2, 100, 4, true, std::pmr::get_default_resource());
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
                   [](ChunkTask physical, uint64_t workers) {
                       return SplitOrKeep(physical, {{0, 40}, {40, 80}}, workers);
                   },
                   task, id, [] {}) == PartitionAcquireResult::READY) {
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
        PartitionScanQueue<ChunkTask> ordered(split ? 1 : 2, 100, 4, split, std::pmr::get_default_resource());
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
            CHECK(ordered.Next(load, prepare, task, id, [] {}) == PartitionAcquireResult::READY);
            return std::make_pair(id, task);
        };
        auto first = std::async(std::launch::async, next_task);
        const auto started = first_entered.wait_for(std::chrono::seconds(5));
        std::future<std::pair<uint64_t, ChunkTask>> second;
        try {
            second = std::async(std::launch::async, next_task);
        } catch (...) {
            release.set_value();
            throw;
        }
        const auto later = second_entered.wait_for(std::chrono::seconds(5));
        const bool returned_early = second.wait_for(std::chrono::milliseconds(30)) == std::future_status::ready;
        release.set_value();
        auto a_result = first.get();
        auto b_result = second.get();
        CHECK(started == std::future_status::ready && later == std::future_status::ready);
        CHECK(!returned_early);
        std::vector<std::pair<uint64_t, ChunkTask>> ordered_tasks;
        ordered_tasks.push_back(std::move(a_result));
        ordered_tasks.push_back(std::move(b_result));
        ChunkTask task;
        uint64_t id;
        while (ordered.Next(load, prepare, task, id, [] {}) == PartitionAcquireResult::READY)
            ordered_tasks.emplace_back(id, std::move(task));
        std::sort(ordered_tasks.begin(), ordered_tasks.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        CHECK(ordered_tasks.size() == (split ? 4 : 2));
        for (size_t i = 0; i < ordered_tasks.size(); ++i) {
            CHECK(ordered_tasks[i].first == i);
            const auto& part = ordered_tasks[i].second;
            if (split) {
                CHECK(part.vertex_chunk == 0 && part.edge_chunk == static_cast<int64_t>(i / 2));
                CHECK(part.ranges ==
                      RowRanges({{static_cast<int64_t>(i % 2 * 50), static_cast<int64_t>((i % 2 + 1) * 50)}}));
            } else {
                CHECK(part.vertex_chunk == static_cast<int64_t>(i) && part.edge_chunk == 0);
            }
        }
    }

    VidRanges domain({{-5, 2}, {1, 4}, {8, 11}, {10, 15}, {20, VidRanges::limit}});
    domain.Intersect(VidRanges({{1, 10}, {12, 21}}));
    CHECK(std::ranges::equal(domain.Ranges(), RowRanges({{1, 4}, {8, 10}, {12, 15}, {20, 21}})));
    std::map<int64_t, RowRanges> partitions;
    VidPartitions selected(std::move(domain), 14, 4);
    CHECK(selected.Count() == 3);
    for (int64_t i = 0; i < selected.Count(); ++i) {
        const auto reservation = selected.Reserve();
        CHECK(partitions.emplace(reservation.chunk, RowRanges{}).second);
        auto cursor = reservation;
        RowRange range;
        while (selected.NextRange(cursor, range)) partitions.at(reservation.chunk).push_back(range);
    }
    CHECK(partitions.size() == 3);
    CHECK(partitions[0] == RowRanges({{1, 4}}));
    CHECK(partitions[2] == RowRanges({{0, 2}}));
    CHECK(partitions[3] == RowRanges({{0, 2}}));
    CHECK(SplitTask({0, 0, {{0, 1}}}, {{0, 1}}, 4).empty());
    CHECK(SplitTask({0, 0, {{0, 2}}}, {{0, 1}, {1, 2}}, 1).empty());
    // Optional geometry may only restrict work when it covers every requested row.
    const RowRanges prefix_groups{{0, 256}, {256, 512}};
    for (const auto& ranges : {RowRanges{{0, 1024}}, RowRanges{{0, 1}, {1023, 1024}}}) {
        CHECK(!RowGroupsCover(ranges, prefix_groups));
        CHECK(!HasMultipleIntersectingRowGroups(ranges, prefix_groups));
        auto parts = SplitOrKeep({0, 0, ranges, 1024}, prefix_groups, 4);
        CHECK(parts.size() == 1 && parts.front().ranges == ranges && parts.front().file_rows == 1024);
    }
    CHECK(RowGroupsCover(RowRanges{{0, 512}}, prefix_groups));
    CHECK(!HasMultipleIntersectingRowGroups({}, {{0, 10}, {10, 20}}));
    CHECK(!HasMultipleIntersectingRowGroups({{1, 2}}, {}));
    CHECK(!HasMultipleIntersectingRowGroups({{1, 2}, {7, 9}}, {{0, 10}, {10, 20}}));
    CHECK(HasMultipleIntersectingRowGroups({{1, 2}, {19, 20}}, {{0, 10}, {10, 20}}));
    const RowRanges separated_ranges{{0, 1}, {4096, 4097}};
    const RowRanges fixed_groups{{0, 1024}, {1024, 2048}, {2048, 3072}, {3072, 4096}, {4096, 5120}};
    CHECK(IntersectingRowGroups(separated_ranges, fixed_groups) == std::pmr::vector<size_t>({0, 4}));
    const RowRanges fragmented{{0, 1}, {3072, 3074}};
    CHECK(IntersectingRowGroups(fragmented, fixed_groups) == std::pmr::vector<size_t>({0, 3}));
    CHECK(CandidateRows(fragmented, 4096) == std::vector<int64_t>({0, 3072, 3073}));
    CHECK(IntersectingRowGroups({{0, 100}, {150, 200}}, {{0, 50}, {50, 100}, {100, 150}, {150, 200}}, 75) ==
          std::pmr::vector<size_t>({1, 3}));
    // Compare the physical row-group search against an independent intersection oracle.
    // Empty row groups have no physical rows, but their indices must still be preserved.
    const RowRanges empty_groups{{0, 0}, {0, 5}, {5, 5}, {5, 10}, {10, 10}};
    CHECK(IntersectingRowGroups({{0, 10}}, empty_groups, 5) == std::pmr::vector<size_t>({3}));
    CHECK(IntersectingRowGroups({{0, 10}}, empty_groups, 10).empty());
    CHECK(IntersectingRowGroups({}, empty_groups).empty());
    CHECK(IntersectingRowGroups({{0, 10}}, {}).empty());
    RowRanges many_groups;
    for (int64_t i = 0; i < 65536; ++i) many_groups.emplace_back(i * 16, (i + 1) * 16);
    CHECK(IntersectingRowGroups({{65534 * 16, 65536 * 16}}, many_groups, 65535 * 16) ==
          std::pmr::vector<size_t>({65535}));
    CHECK(IntersectingRowGroups({{65536 * 16, 65536 * 16 + 1}}, many_groups).empty());
    CHECK(!HasMultipleIntersectingRowGroups({{65535 * 16, 65536 * 16}}, many_groups));
    CHECK(HasMultipleIntersectingRowGroups({{65534 * 16, 65536 * 16}}, many_groups));
    const RowRanges sparse_windows{{0, 1}, {32768 * 16, 32768 * 16 + 1}, {65535 * 16, 65536 * 16}};
    CHECK(IntersectingRowGroups(sparse_windows, many_groups) == std::pmr::vector<size_t>({0, 32768, 65535}));
    CHECK(IntersectingRowGroups(sparse_windows, many_groups, 1) == std::pmr::vector<size_t>({32768, 65535}));
    size_t visited = 0;
    VisitIntersectingRowGroups(sparse_windows, many_groups, 0, [&](size_t index) {
        CHECK(index == 0);
        ++visited;
        return false;
    });
    CHECK(visited == 1);
    // Sample row-group geometry independently.
    std::mt19937_64 search_random(0x524f5747524f5550ULL);
    for (int trial = 0; trial < 10000; ++trial) {
        RowRanges groups, ranges;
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
        std::pmr::vector<size_t> expected, unclipped;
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
        RowRanges ranges, groups, kept;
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
        auto check = [&](const RowRanges& candidates) {
            std::vector<int64_t> expected_rows;
            for (int64_t row = 0; row < length; ++row) {
                if (std::any_of(candidates.begin(), candidates.end(),
                                [&](RowRange range) { return range.first <= row && row < range.second; }))
                    expected_rows.push_back(row);
            }
            CHECK(CandidateRows(candidates, width) == expected_rows);
            std::pmr::vector<size_t> expected_groups;
            for (size_t g = 0; g < groups.size(); ++g) {
                auto row = std::lower_bound(expected_rows.begin(), expected_rows.end(), groups[g].first);
                if (row != expected_rows.end() && *row < groups[g].second) expected_groups.push_back(g);
            }
            CHECK(IntersectingRowGroups(candidates, groups) == expected_groups);
            ++comparisons;
        };
        check(ranges);
        const auto start = static_cast<int64_t>(random() % length);
        auto clipped = IntersectRanges(ranges, {{start, length}});
        CHECK(IntersectingRowGroups(clipped, groups) == IntersectingRowGroups(ranges, groups, start));
        const auto candidates = IntersectRanges(ranges, kept);
        if (candidates.empty()) continue;
        check(candidates);
        std::vector<int64_t> split_rows;
        std::set<size_t> split_groups;
        for (const auto& part : SplitOrKeep({0, 0, candidates}, groups, 1 + random() % 8)) {
            check(part.ranges);
            auto rows = CandidateRows(part.ranges, width);
            split_rows.insert(split_rows.end(), rows.begin(), rows.end());
            for (auto group : IntersectingRowGroups(part.ranges, groups)) CHECK(split_groups.insert(group).second);
        }
        CHECK(split_rows == CandidateRows(candidates, width));
    }
    std::cout << comparisons << " randomized candidate-row and row-group comparisons passed\n";
    std::cout << "4000 randomized CSR layouts and VID domain boundary cases passed\n";
}
