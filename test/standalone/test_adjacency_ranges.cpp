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

// Reference the pre-optimization physical batching, independently of CoverWindows/TrimWindows.
static RowRanges ReferenceWindows(const RowRanges& ranges, int64_t width) {
    RowRanges windows;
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

static std::vector<std::vector<int64_t>> CandidateBatches(const RowRanges& ranges, const RowRanges& windows,
                                                          int64_t width) {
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
    int64_t total = 0;
    size_t partitions = 0;
    for (auto count : rows) {
        AddLogicalRows(total, count);
        partitions += count != 0;
    }
    const auto target = LogicalTaskSize(total, workers);
    if (!total) {
        CHECK(target == 1);
        return;
    }
    const auto threads = static_cast<int64_t>(std::min<uint64_t>(workers, total));
    CHECK(target == total / threads + (total % threads != 0));
    size_t tasks = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        PhysicalPartition part(i, target, rows[i], std::pmr::get_default_resource());
        int64_t seen = 0, next_chunk = 0;
        while (auto task = part.NextFile()) {
            CHECK(task->vertex_chunk == static_cast<int64_t>(i));
            CHECK(task->edge_chunk == next_chunk++);
            CHECK(task->ranges == RowRanges({{0, std::min(target, rows[i] - seen)}}));
            seen += task->ranges.front().second;
            ++tasks;
        }
        CHECK(seen == rows[i]);
    }
    CHECK(tasks <= partitions + workers - 1);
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
        while (queue.Next(reserve, read, advance, prepare, task, id, [] {})) {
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
        prepare, task, id, [] {}));
    CHECK(mapped == 1 && id == 0 && task.edge_chunk == 0);
    CHECK(lazy.Next(
        [&](int64_t) {
            ++mapped;
            return int64_t{0};
        },
        prepare, task, id, [] {}));
    CHECK(mapped == 1 && id == 1 && task.edge_chunk == 1);

    // Mapping failures must be published to a worker waiting on an earlier partition.
    PartitionScanQueue<ChunkTask> failing(2, 100, 2, false, std::pmr::get_default_resource());
    std::promise<void> entered, successor, release;
    auto first_entered = entered.get_future();
    auto second_entered = successor.get_future();
    auto released = release.get_future();
    auto load = [&](int64_t chunk) -> int64_t {
        if (chunk == 0) {
            entered.set_value();
            released.wait();
            throw std::runtime_error("mapping failed");
        }
        successor.set_value();
        return 10;
    };
    auto fail = [&] {
        ChunkTask next;
        uint64_t next_id;
        try {
            failing.Next(load, prepare, next, next_id, [] {});
        } catch (const std::runtime_error& e) {
            return std::string(e.what()) == "mapping failed";
        }
        return false;
    };
    auto failure1 = std::async(std::launch::async, fail);
    const auto started = first_entered.wait_for(std::chrono::seconds(5));
    auto failure2 = std::async(std::launch::async, fail);
    const auto later = second_entered.wait_for(std::chrono::seconds(5));
    release.set_value();
    CHECK(failure1.get());
    CHECK(failure2.get());
    CHECK(started == std::future_status::ready && later == std::future_status::ready);
    CHECK(fail());
    // Fail while resuming a previously published partition, not just during its first load.
    struct Resuming {
        explicit Resuming(int64_t chunk) : files(chunk, 100, std::pmr::get_default_resource()), chunk(chunk) {}
        PhysicalPartition& Files() { return files; }
        PhysicalPartition files;
        int64_t chunk;
        size_t pulls = 0;
    };
    PartitionScanQueue<ChunkTask, Resuming> resume(2, 100, 2, false, std::pmr::get_default_resource());
    std::promise<void> resuming, later_ready, unblock;
    auto resumed = resuming.get_future();
    auto later_prepared = later_ready.get_future();
    auto unblocked = unblock.get_future();
    auto reserve_resume = [](int64_t chunk) { return chunk; };
    auto read_resume = [](int64_t chunk) { return Resuming(chunk); };
    auto advance_resume = [&](Resuming& part) {
        return part.files.NextFile([&](RowRange& range) {
            if (part.pulls++ == 0) {
                range = {0, 100};
                if (part.chunk == 1) later_ready.set_value();
                return true;
            }
            if (part.chunk == 0) {
                resuming.set_value();
                unblocked.wait();
                throw std::runtime_error("resume failed");
            }
            return false;
        });
    };
    CHECK(resume.Next(reserve_resume, read_resume, advance_resume, prepare, task, id, [] {}));
    CHECK(id == 0 && task.vertex_chunk == 0);
    auto resume_fail = [&] {
        ChunkTask next;
        uint64_t next_id;
        try {
            resume.Next(reserve_resume, read_resume, advance_resume, prepare, next, next_id, [] {});
        } catch (const std::runtime_error& e) {
            return std::string(e.what()) == "resume failed";
        }
        return false;
    };
    auto first_resume = std::async(std::launch::async, resume_fail);
    const auto resume_started = resumed.wait_for(std::chrono::seconds(5));
    auto second_resume = std::async(std::launch::async, resume_fail);
    const auto later_started = later_prepared.wait_for(std::chrono::seconds(5));
    unblock.set_value();
    CHECK(first_resume.get());
    CHECK(second_resume.get());
    CHECK(resume_started == std::future_status::ready && later_started == std::future_status::ready);
    CHECK(resume_fail());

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
        CHECK(known.Next(reserve_resume, read_resume, advance_known, prepare, task, id, [] {}));
        CHECK(id == i && task.edge_chunk == static_cast<int64_t>(i));
    }
    CHECK(advances == 1);

    PartitionScanQueue<ChunkTask> pruned(1, 100, 4, true, std::pmr::get_default_resource());
    auto split_pruned = [](ChunkTask physical, uint64_t workers) {
        if (physical.edge_chunk == 0) return std::vector<ChunkTask>{};
        return SplitOrKeep(std::move(physical), {{0, 50}, {50, 100}}, workers);
    };
    CHECK(pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}));
    CHECK(id == 0 && task.edge_chunk == 1 && task.ranges == RowRanges({{0, 50}}));
    CHECK(pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}));
    CHECK(id == 1 && task.edge_chunk == 1 && task.ranges == RowRanges({{50, 100}}));
    CHECK(!pruned.Next([](int64_t) { return int64_t{200}; }, split_pruned, task, id, [] {}));
    std::cout << "selective queue order, early stop, pruning and concurrent initial/resume failures passed\n";
}

template <bool InlineAdvance>
static void CheckQueueCancellation() {
    TrackingMemory memory;
    PartitionScanQueue<ChunkTask> queue(1, 100, 2, true, &memory);
    std::atomic<bool> cancelled{false};
    std::promise<void> entered, waiting, release;
    auto entered_future = entered.get_future();
    auto waiting_future = waiting.get_future();
    auto released = release.get_future();
    auto pause = [&] {
        entered.set_value();
        released.wait();
    };
    const auto read = [&](int64_t chunk) {
        if constexpr (InlineAdvance) {
            pause();
            return PhysicalPartition(chunk, 100, 10, &memory);
        } else {
            return PhysicalPartition(chunk, 100, &memory);
        }
    };
    const auto advance = [&](PhysicalPartition& part) {
        bool mapped = false;
        auto task = part.NextFile([&](RowRange& range) {
            if (mapped) return false;
            mapped = true;
            range = {3, 7};
            return true;
        });
        CHECK(task && task->ranges == RowRanges({{3, 7}}));
        CHECK(memory.live > 0);
        pause();
        return task;
    };
    const auto prepare = [](ChunkTask, uint64_t) -> std::vector<ChunkTask> {
        throw std::runtime_error("unexpected preparation after cancellation");
    };
    auto next = [&](bool waiter) {
        ChunkTask task;
        uint64_t id;
        try {
            queue.template Next<InlineAdvance>([](int64_t chunk) { return chunk; }, read, advance, prepare, task, id,
                                               [&] {
                                                   if (std::exchange(waiter, false)) waiting.set_value();
                                                   if (cancelled) throw std::runtime_error("cancelled");
                                               });
        } catch (const std::runtime_error& e) {
            return std::string(e.what()) == "cancelled";
        }
        return false;
    };
    auto producer = std::async(std::launch::async, next, false);
    auto started = entered_future.wait_for(std::chrono::seconds(5));
    std::future<bool> consumer;
    try {
        consumer = std::async(std::launch::async, next, true);
    } catch (...) {
        release.set_value();
        throw;
    }
    auto blocked = waiting_future.wait_for(std::chrono::seconds(5));
    // The producer cannot publish until release; the consumer must not return a task.
    const auto pending = consumer.wait_for(interruption_poll_interval);
    cancelled = true;
    auto stopped = consumer.wait_for(std::chrono::seconds(5));
    release.set_value();
    CHECK(consumer.get());
    CHECK(producer.get());
    CHECK(started == std::future_status::ready && blocked == std::future_status::ready);
    CHECK(pending == std::future_status::timeout && stopped == std::future_status::ready);
    cancelled = false;
    CHECK(next(false));
    CHECK(memory.live == 0);
    std::cout << "Queue cancellation during read/mapping, waiting consumer and terminal failure passed\n";
}

static void CheckPlanningMemory() {
    TrackingMemory memory;
    {
        RowRanges input({{10, 13}, {-1, 2}, {1, 5}, {8, 8}, {12, 14}}, &memory);
        VidRanges domain(std::move(input));
        CHECK(domain.Ranges().get_allocator().resource() == &memory);
        CHECK(domain.Ranges() == RowRanges({{0, 5}, {10, 14}}));
        auto full = VidRanges::Full(&memory);
        full.Intersect(std::move(domain));
        CHECK(full.Ranges().get_allocator().resource() == &memory);
        CHECK(full.Ranges() == RowRanges({{0, 5}, {10, 14}}));
        full.Intersect(VidRanges({{2, 11}}));
        CHECK(full.Ranges() == RowRanges({{2, 5}, {10, 11}}));
        CHECK(full.Ranges().get_allocator().resource() == &memory);
        auto indices = IntersectingRowGroups(full.Ranges(), {{0, 8}, {8, 16}});
        CHECK(indices.get_allocator().resource() == &memory);
        CHECK(indices == std::pmr::vector<size_t>({0, 1}));
    }
    CHECK(memory.live == 0);
    {
        PartitionScanQueue<ChunkTask> queue(1, 256, 4, true, &memory);
        ChunkTask task{0, 0, RowRanges(&memory)};
        uint64_t task_id = 0;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            CHECK(physical.ranges.get_allocator().resource() == &memory);
            auto windows = CoverWindows(physical.ranges, 4);
            CHECK(windows.get_allocator().resource() == &memory);
            auto pruned = IntersectRanges(windows, {{0, 256}});
            CHECK(pruned.get_allocator().resource() == &memory);
            return SplitTask(physical, {{0, 64}, {64, 128}, {128, 192}, {192, 256}}, workers);
        };
        int64_t rows = 0;
        while (queue.Next([](int64_t) { return 256; }, prepare, task, task_id, [] {})) {
            CHECK(task.ranges.get_allocator().resource() == &memory);
            CHECK(memory.live > 0);
            for (const auto& range : task.ranges) rows += range.second - range.first;
        }
        CHECK(rows == 256);
    }
    CHECK(memory.live == 0);
    std::cout << "Planning resource propagation and release passed\n";
}

int main() {
    CheckPlanningMemory();
    CheckQueueCancellation<true>();
    CheckQueueCancellation<false>();
    CheckPartitionPlanning();
    CheckSelectiveQueue();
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
    {
        auto total = std::numeric_limits<int64_t>::max();
        bool overflow = false;
        try {
            AddLogicalRows(total, 1);
        } catch (const std::overflow_error& e) {
            overflow = true;
            CHECK(std::string(e.what()) == "GraphAr adjacency cardinality overflow");
        }
        CHECK(overflow && total == std::numeric_limits<int64_t>::max());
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
            // Remove whole physical groups; the remaining windows must not cross a rejected group.
            RowRanges kept;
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
        unsplit, next, task_id, [] {})) {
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
            [](ChunkTask physical, uint64_t workers) { return SplitOrKeep(physical, {{0, 40}, {40, 80}}, workers); },
            task, id, [] {})) {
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
            CHECK(ordered.Next(load, prepare, task, id, [] {}));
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
        while (ordered.Next(load, prepare, task, id, [] {})) ordered_tasks.emplace_back(id, std::move(task));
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
    CHECK(domain.Ranges() == RowRanges({{1, 4}, {8, 10}, {12, 15}, {20, 21}}));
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
    const RowRanges padded_ranges{{0, 1}, {4096, 4097}};
    const RowRanges padded_groups{{0, 1024}, {1024, 2048}, {2048, 3072}, {3072, 4096}, {4096, 5120}};
    CHECK(IntersectingRowGroups(ReferenceWindows(padded_ranges, 2048), padded_groups).size() == 3);
    CHECK(IntersectingRowGroups(CoverWindows(padded_ranges, 2048), padded_groups) == std::pmr::vector<size_t>({0, 4}));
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
    // Use a separate seed so the existing batching regression sequence is unchanged.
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
            const RowRanges extent{{part.ranges.front().first, part.ranges.back().second}};
            const auto orig_split = IntersectRanges(orig_pruned, extent);
            auto new_split = IntersectRanges(new_pruned, extent);
            TrimWindows(new_split, part.ranges);
            check(part.ranges, orig_split, new_split);
        }
    }
    std::cout << comparisons << " randomized candidate-batch and row-group comparisons passed\n";
    std::cout << "4000 randomized CSR layouts and VID domain boundary cases passed\n";
}
