#include "readers/adjacency_frontier.hpp"
#include "readers/adjacency_parents.hpp"
#include "readers/adjacency_ranges.hpp"
#include "readers/vid_ranges.hpp"
#include "tracking_memory.hpp"

#include <barrier>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>

#define CHECK(condition)                                        \
    do {                                                        \
        if (!(condition)) throw std::runtime_error(#condition); \
    } while (false)

using namespace duckdb::graphar_scan;
using Edge = std::tuple<int64_t, int64_t, int64_t>;

static std::vector<int64_t> Enumerate(const ChunkFrontier& frontier, uint64_t width) {
    std::vector<int64_t> result;
    ChunkFrontier::Reader reader(frontier);
    for (size_t i = 0; i < frontier.ChunkCount(); ++i) {
        const auto [chunk, vertices] = reader.Next();
        ChunkVertices::RangeCursor cursor(*vertices);
        uint64_t previous_end = 0;
        bool first = true;
        while (auto range = cursor.Next([] {})) {
            const auto [begin, end] = *range;
            CHECK(begin < end && end <= width);
            CHECK(first || previous_end < begin);
            first = false;
            previous_end = end;
            for (auto v = begin; v < end; ++v) result.push_back(static_cast<int64_t>(chunk * width + v));
        }
        CHECK(!first);
    }
    CHECK(frontier.Empty() == result.empty());
    return result;
}

static void CheckPhaseBarrier() {
    // Queue exhaustion may be observed while an earlier acquisition has not published its task yet.
    RootPhaseBarrier delayed;
    CHECK(delayed.Reserve());
    CHECK(delayed.Reserve());
    CHECK(!delayed.Acquired(false));
    CHECK(!delayed.Reserve());
    CHECK(!delayed.Acquired(true));
    CHECK(delayed.Complete());

    RootPhaseBarrier parked;
    CHECK(parked.Reserve() && parked.Reserve());
    CHECK(!parked.Acquired(false));
    CHECK(parked.Parked());
    RootPhaseBarrier retry;
    CHECK(retry.Reserve() && !retry.Parked() && retry.Reserve());
    CHECK(retry.Acquired(false));

    std::mt19937_64 random(0x42415252494552ULL);
    for (int trial = 0; trial < 10000; ++trial) {
        RootPhaseBarrier phase;
        const auto tasks = random() % 100;
        size_t issued = 0, acquiring = 0, outstanding = 0, transitions = 0;
        bool exhausted = false;
        while (transitions == 0) {
            const auto event = random() % 3;
            bool ready = false;
            if (event == 0 && !exhausted && acquiring < 8) {
                CHECK(phase.Reserve());
                ++acquiring;
            } else if (event == 1 && acquiring) {
                --acquiring;
                const bool task = issued < tasks;
                if (task) {
                    ++issued;
                    ++outstanding;
                } else {
                    exhausted = true;
                }
                ready = phase.Acquired(task);
            } else if (event == 2 && outstanding) {
                --outstanding;
                ready = phase.Complete();
            } else {
                continue;
            }
            CHECK(ready == (exhausted && acquiring == 0 && outstanding == 0));
            transitions += ready;
            if (exhausted) CHECK(!phase.Reserve());
        }
        CHECK(issued == tasks && transitions == 1);
    }
    std::cout << "10000 randomized root phase barrier interleavings passed\n";
}

static void CheckFrontierMemory() {
    TrackingMemory memory;
    {
        // A sparse chunk has no map node or bitmap to mask a lost memory resource.
        ChunkVertices sparse(1ULL << 24, &memory);
        constexpr uint64_t count = 4096;
        for (uint64_t i = 0; i < count; ++i) sparse.Insert(i * 3);
        CHECK(memory.live > 0);
        // Account sparse storage in blocks, not one resource allocation per VID.
        CHECK(memory.allocations < count);
        ChunkVertices::RangeCursor cursor(sparse);
        for (uint64_t i = 0; i < count; ++i) {
            CHECK(cursor.Next([] {}) == ChunkVertices::RangeCursor::Range(i * 3, i * 3 + 1));
        }
        CHECK(!cursor.Next([] {}));
    }
    CHECK(memory.live == 0);
    {
        constexpr int64_t width = 65536;
        ChunkFrontier left(width, &memory), right(width, &memory);
        ChunkFrontier::Inserter a(left), b(right);
        for (int64_t i = 0; i < 600; ++i) {
            CHECK(a.Insert(i));
            CHECK(b.Insert(i + 600));
        }
        CHECK(b.Insert(width + 1));
        left.Merge(std::move(right), [] {});
        CHECK(right.Empty());
        std::vector<int64_t> expected;
        for (int64_t i = 0; i < 1200; ++i) expected.push_back(i);
        expected.push_back(width + 1);
        CHECK(Enumerate(left, width) == expected);
    }
    CHECK(memory.live == 0);
    {
        constexpr int64_t width = 193;
        ChunkFrontier frontier(width, &memory, width);
        ChunkFrontier::Inserter insert(frontier);
        CHECK(insert.Insert(width - 1));
        CHECK(Enumerate(frontier, width) == std::vector<int64_t>{width - 1});
    }
    CHECK(memory.live == 0);
    std::cout << "Frontier resource propagation, merge and release passed\n";
}

static void CheckConcurrentMerge() {
    constexpr int64_t width = 65537;
    constexpr int workers = 8;
    for (int trial = 0; trial < 32; ++trial) {
        TrackingMemory memory;
        {
            ChunkFrontier result(width, &memory);
            std::set<int64_t> expected;
            std::vector<std::unique_ptr<ChunkFrontier>> sources;
            for (int worker = 0; worker < workers; ++worker) {
                auto source = std::make_unique<ChunkFrontier>(width, &memory);
                ChunkFrontier::Inserter insert(*source);
                for (int64_t i = 0; i < 1500; ++i) {
                    // Shared dense and sparse chunks, partially overlapping IDs, and disjoint chunks.
                    for (auto v : {i + worker * 100, width + (i % 40) * 7 + worker,
                                   (worker + 2) * width + (i * 13 + trial) % width}) {
                        CHECK(insert.Insert(v));
                        expected.insert(v);
                    }
                }
                sources.push_back(std::move(source));
            }
            std::barrier start(workers);
            std::vector<std::future<void>> merges;
            merges.reserve(workers);
            try {
                for (int worker = 0; worker < workers; ++worker) {
                    merges.emplace_back(std::async(std::launch::async, [&, worker] {
                        start.arrive_and_wait();
                        result.Merge(std::move(*sources[worker]), [] {});
                    }));
                }
            } catch (...) {
                // Release launched workers if a later launch fails.
                for (size_t worker = merges.size(); worker < workers; ++worker) start.arrive_and_drop();
                throw;
            }
            for (auto& merge : merges) merge.get();
            for (auto& source : sources) CHECK(source->Empty());
            CHECK(Enumerate(result, width) == std::vector<int64_t>(expected.begin(), expected.end()));
        }
        CHECK(memory.live == 0);
    }
    std::cout << "32 concurrent 8-worker resource-backed frontier merges passed\n";
}

static void CheckParents() {
    TrackingMemory memory;
    {
        constexpr int64_t domain = 1000000003;
        AdjacencyParents parents(domain, 1000000, &memory);
        CHECK(parents.Find(domain - 1) == AdjacencyParents::missing);
        CHECK(parents.Insert(0, 0));
        CHECK(parents.Insert(domain - 1, 0));
        CHECK(parents.Insert(domain - 2, domain - 1));
        CHECK(!parents.Insert(domain - 1, domain - 2));
        CHECK(parents.Find(domain - 1) == 0);
        CHECK(parents.Find(domain - 2) == domain - 1);
        CHECK(parents.Find(domain - 3) == AdjacencyParents::missing);
        CHECK(memory.live < 1000000 * sizeof(int64_t));
    }
    CHECK(memory.live == 0);
    {
        constexpr int64_t width = 64, domain = 64 * width + 5;
        AdjacencyParents parents(domain, width, &memory);
        // Grow the outer map while retaining both sparse and dense chunks.
        for (int64_t id = 0; id < domain; ++id) {
            CHECK(parents.Find(id) == AdjacencyParents::missing);
            if ((id / width) % 2 != 0 && id % width != 0) continue;
            CHECK(parents.Insert(id, domain - 1 - id));
            CHECK(!parents.Insert(id, id));
        }
        for (int64_t id = 0; id < domain; ++id) {
            const auto expected =
                (id / width) % 2 == 0 || id % width == 0 ? domain - 1 - id : AdjacencyParents::missing;
            CHECK(parents.Find(id) == expected);
        }
    }
    CHECK(memory.live == 0);
}

static void CheckRangeCompletion() {
    // Dense ranges can finish before the end of the last bitmap word.
    ChunkVertices dense(65);
    for (uint64_t id = 0; id < 64; ++id) dense.Insert(id);
    ChunkVertices::RangeCursor dense_cursor(dense);
    CHECK(!dense_cursor.Exhausted());
    CHECK(dense_cursor.Next([] {}) == ChunkVertices::RangeCursor::Range(0, 64));
    CHECK(dense_cursor.Exhausted());
    CHECK(!dense_cursor.Next([] {}));

    for (uint64_t begin : {uint64_t{0}, uint64_t{32767}, uint64_t{65536 - 4096}}) {
        ChunkVertices chunk(65536);
        for (auto vid = begin; vid < begin + 4096; ++vid) chunk.Insert(vid);
        {
            ChunkVertices::RangeCursor borrowed(chunk);
            CHECK(borrowed.Next([] {}) == ChunkVertices::RangeCursor::Range(begin, begin + 4096));
            CHECK(borrowed.Exhausted());
            CHECK(!borrowed.Next([] {}));
        }
        ChunkVertices::RangeCursor owned(std::move(chunk));
        CHECK(owned.Next([] {}) == ChunkVertices::RangeCursor::Range(begin, begin + 4096));
        CHECK(owned.Exhausted());
        CHECK(!owned.Next([] {}));
    }

    ChunkVertices sparse(1 << 20);
    sparse.Insert(1);
    sparse.Insert(4);
    ChunkVertices::RangeCursor sparse_cursor(std::move(sparse));
    CHECK(!sparse_cursor.Exhausted());
    CHECK(sparse_cursor.Next([] {}) == ChunkVertices::RangeCursor::Range(1, 2));
    CHECK(!sparse_cursor.Exhausted());
    CHECK(sparse_cursor.Next([] {}) == ChunkVertices::RangeCursor::Range(4, 5));
    CHECK(sparse_cursor.Exhausted());
}

static void CheckIntersectionCancellation() {
    // One dense producer range can yield many disjoint selections, none of
    // which has an edge. A physical acquisition must remain interruptible.
    constexpr int64_t count = 100000;
    RowRanges intervals;
    for (int64_t i = 0; i < count; ++i) intervals.emplace_back(2 * i, 2 * i + 1);
    VidRanges domain(std::move(intervals));
    VidRangeIntersection intersection;
    PhysicalPartition partition(0, 1024, std::pmr::get_default_resource());
    size_t pulls = 0, checks = 0, consumed = 0;
    struct Cancelled {};
    auto pull = [&]() -> std::optional<RowRange> {
        if (++pulls == 1) return RowRange{0, 2 * count};
        return std::nullopt;
    };
    bool interrupted = false;
    try {
        partition.NextFile([&](RowRange& physical) {
            auto selected = intersection.Next(pull, 0, domain, [&] {
                if (++checks == 2048) throw Cancelled{};
            });
            if (!selected) return false;
            ++consumed;
            physical = {0, 0};  // zero-degree CSR ranges
            return true;
        });
    } catch (const Cancelled&) {
        interrupted = true;
    }
    CHECK(interrupted && pulls == 1 && consumed < count);

    // The full-domain path delegates interruption to the producer, without
    // a second periodic-check loop on unfiltered traversal.
    VidRangeIntersection unfiltered;
    pulls = checks = 0;
    auto full = VidRanges::Full();
    CHECK(unfiltered.Next(pull, 0, full, [&] { ++checks; }) == RowRange(0, 2 * count));
    CHECK(!unfiltered.Next(pull, 0, full, [&] { ++checks; }));
    CHECK(pulls == 2 && checks == 0);
}

static void CheckDomainCoverage() {
    for (uint64_t width : {uint64_t{1}, uint64_t{63}, uint64_t{64}, uint64_t{65}, uint64_t{1024}}) {
        const auto domain = width * 2 + 1;
        ChunkFrontier roots(width, std::pmr::get_default_resource(), domain);
        ChunkFrontier::Inserter insert(roots);
        for (uint64_t id = 1; id < domain; ++id) {
            CHECK(insert.Insert(id));
            CHECK(insert.Insert(id));
        }
        CHECK(!roots.CoversDomain([] {}));
        CHECK(insert.Insert(0));
        CHECK(roots.CoversDomain([] {}));
    }
}

int main() {
    CheckParents();
    CheckFrontierMemory();
    CheckConcurrentMerge();
    CheckPhaseBarrier();
    CheckDomainCoverage();
    CheckIntersectionCancellation();
    CheckRangeCompletion();
    std::mt19937_64 rng(0x484f505343414eULL);
    for (int trial = 0; trial < 1000; ++trial) {
        const uint64_t width = 1 + rng() % 2048;
        ChunkFrontier a(width), b(width), excluded(width);
        std::set<int64_t> expected;
        {
            ChunkFrontier::Inserter insert_a(a), insert_b(b);
            for (int i = 0; i < 1000; ++i) {
                int64_t v = rng() % (width * 10);
                CHECK(insert_a.Insert(v));
                expected.insert(v);
                v = rng() % (width * 10);
                CHECK(insert_b.Insert(v));
                expected.insert(v);
            }
        }
        a.Merge(std::move(b), [] {});
        {
            ChunkFrontier::Inserter insert(excluded);
            for (int i = 0; i < 100; ++i) {
                int64_t v = rng() % (width * 10);
                CHECK(insert.Insert(v));
                expected.erase(v);
            }
        }
        a.Exclude(excluded, [] {});
        auto actual = Enumerate(a, width);
        CHECK(actual == std::vector<int64_t>(expected.begin(), expected.end()));
        ChunkFrontier::Membership membership(a);
        for (int i = 0; i < 100; ++i) {
            const int64_t v = rng() % (width * 10);
            CHECK(membership.Contains(v) == expected.contains(v));
            CHECK(a.Contains(v) == expected.contains(v));
        }
    }
    for (int trial = 0; trial < 2000; ++trial) {
        const int64_t n = 1 + rng() % 100;
        const int64_t vertex_size = 1 + rng() % 70;
        const int64_t edge_size = 1 + rng() % 40;
        const bool incoming = rng() % 2;
        auto from = [&](const Edge& e) { return incoming ? std::get<1>(e) : std::get<0>(e); };
        auto to = [&](const Edge& e) { return incoming ? std::get<0>(e) : std::get<1>(e); };
        std::vector<std::vector<Edge>> files((n + vertex_size - 1) / vertex_size);
        RowRanges offsets(n);
        std::vector<Edge> all;
        for (int64_t v = 0; v < n; ++v) {
            auto& file = files[v / vertex_size];
            const int64_t begin = file.size();
            const auto degree = rng() % 5 == 0 ? 0 : rng() % 60;
            for (size_t j = 0; j < degree; ++j) {
                const int64_t neighbor = rng() % n;
                Edge e{incoming ? neighbor : v, incoming ? v : neighbor, rng() % 5};
                file.push_back(e);
                all.push_back(e);
            }
            offsets[v] = {begin, file.size()};
        }
        ChunkFrontier roots(vertex_size, std::pmr::get_default_resource(), n);
        ChunkFrontier next(vertex_size, std::pmr::get_default_resource(), n), mask(vertex_size);
        std::set<int64_t> excluded;
        {
            ChunkFrontier::Inserter insert(mask);
            for (size_t i = 0, k = rng() % 20; i < k; ++i) {
                const int64_t v = rng() % n;
                CHECK(insert.Insert(v));
                excluded.insert(v);
            }
        }
        std::set<int64_t> root_set;
        {
            ChunkFrontier::Inserter insert(roots);
            for (size_t i = 0, k = rng() % 20; i < k; ++i) {
                const int64_t v = rng() % n;
                if (!mask.Contains(v)) CHECK(insert.Insert(v));
                if (!excluded.contains(v)) root_set.insert(v);
            }
        }
        // Independently vary traversal and result VID constraints. This exercises
        // phase elimination, including coverage by roots plus exclusions, and
        // the production range intersection before CSR mapping.
        auto make_domain = [&]() {
            if (rng() % 3 == 0) return VidRanges::Full();
            RowRanges ranges;
            for (int64_t v = 0; v < n; ++v) {
                if (rng() % 3 == 0) ranges.emplace_back(v, v + 1);
            }
            return VidRanges(std::move(ranges));
        };
        const auto root_domain = make_domain();
        const auto output_domain = make_domain();
        auto second_domain = root_domain.Copy(std::pmr::get_default_resource());
        second_domain.Intersect(output_domain.Copy(std::pmr::get_default_resource()));
        const auto required = second_domain.CountWithin(n);
        const auto covered = roots.CountInRanges(second_domain.Ranges(), n, [] {}) +
                             mask.CountInRanges(second_domain.Ranges(), n, [] {});
        uint64_t expected_covered = 0;
        for (int64_t v = 0; v < n; ++v) {
            if (second_domain.Intersects(v, v + 1) && (root_set.contains(v) || excluded.contains(v)))
                ++expected_covered;
        }
        CHECK(covered == expected_covered);
        const bool single_phase = covered == required;
        const auto threshold = static_cast<int64_t>(rng() % 6);
        const auto output_threshold = static_cast<int64_t>(rng() % 6);
        auto passes = [&](const Edge& e) { return std::get<2>(e) >= threshold && !mask.Contains(to(e)); };
        auto output_passes = [&](const Edge& e) {
            return output_domain.Intersects(from(e), from(e) + 1) && std::get<2>(e) >= output_threshold;
        };
        auto eligible = [&](const Edge& e) {
            return std::get<2>(e) >= threshold && !excluded.contains(from(e)) && !excluded.contains(to(e)) &&
                   root_domain.Intersects(from(e), from(e) + 1);
        };
        std::multiset<Edge> got, wanted;
        auto expand = [&](ChunkFrontier& f, bool first) {
            std::vector<ChunkTask> tasks;
            // Use the production resumable cursors, including destructive frontier reservation.
            auto plan_chunk = [&](uint64_t chunk, ChunkVertices::RangeCursor vids) {
                PhysicalPartition files(chunk, edge_size, std::pmr::get_default_resource());
                VidRangeIntersection intersection;
                const auto base = static_cast<int64_t>(chunk * vertex_size);
                auto pull = [&](RowRange& physical) {
                    auto range = intersection.Next(
                        [&]() -> std::optional<RowRange> {
                            auto next = vids.Next([] {});
                            if (!next) return std::nullopt;
                            return RowRange{static_cast<int64_t>(next->first), static_cast<int64_t>(next->second)};
                        },
                        base, first && !single_phase ? root_domain : second_domain, [] {});
                    if (!range) return false;
                    physical = {offsets.at(base + range->first).first, offsets.at(base + range->second - 1).second};
                    return true;
                };
                while (auto task = files.NextFile(pull)) tasks.push_back(std::move(*task));
            };
            if (first) {
                ChunkFrontier::Reader reader(f);
                for (size_t i = 0; i < f.ChunkCount(); ++i) {
                    const auto [chunk, vertices] = reader.Next();
                    plan_chunk(chunk, ChunkVertices::RangeCursor(*vertices));
                }
            } else {
                while (!f.Empty()) {
                    auto [chunk, vertices] = f.TakeFirst();
                    plan_chunk(chunk, ChunkVertices::RangeCursor(std::move(vertices)));
                }
            }
            std::shuffle(tasks.begin(), tasks.end(), rng);
            for (const auto& task : tasks) {
                ChunkFrontier local(vertex_size, std::pmr::get_default_resource(), n);
                {
                    ChunkFrontier::Inserter insert(local);
                    const auto base = task.edge_chunk * edge_size;
                    const auto& file = files[task.vertex_chunk];
                    size_t cursor = 0;
                    auto pos = task.ranges.front().first;
                    while (cursor < task.ranges.size()) {
                        pos = std::max(pos, task.ranges[cursor].first);
                        const auto end = std::min<int64_t>(task.ranges.back().second, pos + 7);
                        SelectWindow(task.ranges, cursor, pos, end, [&](int64_t lo, int64_t hi) {
                            for (auto r = lo; r < hi; ++r) {
                                const auto& e = file.at(base + pos + r);
                                if (!passes(e)) continue;
                                if (first && !single_phase) CHECK(insert.Insert(to(e)));
                                if (output_passes(e)) got.insert(e);
                            }
                        });
                        pos = end;
                    }
                }
                if (first && !single_phase) next.Merge(std::move(local), [] {});
            }
        };
        expand(roots, true);
        if (!single_phase) {
            next.Exclude(roots, [] {});
            expand(next, false);
        }
        auto expanded = root_set;
        for (const auto& e : all)
            if (root_set.contains(from(e)) && eligible(e)) expanded.insert(to(e));
        for (const auto& e : all)
            if (expanded.contains(from(e)) && eligible(e) && output_passes(e)) wanted.insert(e);
        CHECK(got == wanted);
    }
    // Explicitly exercise all four sparse/dense combinations and complete exclusion.
    for (bool dense_left : {false, true}) {
        for (bool dense_right : {false, true}) {
            constexpr uint64_t width = 4097;
            ChunkFrontier left(width), right(width);
            std::set<int64_t> a, b;
            {
                ChunkFrontier::Inserter insert_left(left), insert_right(right);
                for (int64_t v = 0; v < (dense_left ? 200 : 3); ++v) {
                    CHECK(insert_left.Insert(v));
                    a.insert(v);
                }
                for (int64_t v = 1; v < (dense_right ? 300 : 4); ++v) {
                    CHECK(insert_right.Insert(v));
                    b.insert(v);
                }
                CHECK(insert_left.Insert(width + 5));
                CHECK(insert_right.Insert(width + 5));
            }
            a.insert(width + 5);
            b.insert(width + 5);
            ChunkFrontier difference(width);
            {
                ChunkFrontier::Inserter insert(difference);
                for (auto v : a) CHECK(insert.Insert(v));
            }
            difference.Exclude(right, [] {});
            auto expected = a;
            for (auto v : b) expected.erase(v);
            CHECK(Enumerate(difference, width) == std::vector<int64_t>(expected.begin(), expected.end()));
            left.Merge(std::move(right), [] {});
            CHECK(right.Empty());
            a.insert(b.begin(), b.end());
            CHECK(Enumerate(left, width) == std::vector<int64_t>(a.begin(), a.end()));
            ChunkFrontier same(width);
            {
                ChunkFrontier::Inserter insert(same);
                for (auto v : a) CHECK(insert.Insert(v));
            }
            left.Exclude(same, [] {});
            CHECK(left.Empty());
            CHECK(Enumerate(left, width).empty());
        }
    }
    // Dense runs cross machine-word boundaries and a partial final word.
    ChunkFrontier full(193);
    {
        ChunkFrontier::Inserter insert(full);
        for (int64_t v = 0; v < 193; ++v) CHECK(insert.Insert(v));
    }
    size_t runs = 0;
    ChunkFrontier::Reader full_reader(full);
    const auto [full_chunk, full_vertices] = full_reader.Next();
    CHECK(full_chunk == 0);
    ChunkVertices::RangeCursor full_cursor(*full_vertices);
    while (auto range = full_cursor.Next([] {})) {
        CHECK(range->first == 0 && range->second == 193);
        ++runs;
    }
    CHECK(runs == 1);
    ChunkFrontier high(64);
    {
        ChunkFrontier::Inserter insert(high);
        for (auto v : {INT64_MAX - 1, INT64_MAX, INT64_MIN, int64_t{-1}}) CHECK(insert.Insert(v));
    }
    const std::vector<int64_t> high_expected{INT64_MAX - 1, INT64_MAX, INT64_MIN, -1};
    CHECK(Enumerate(high, 64) == high_expected);
    std::vector<int64_t> consumed;
    while (!high.Empty()) {
        auto [chunk, vertices] = high.TakeFirst();
        ChunkVertices::RangeCursor cursor(std::move(vertices));
        while (auto range = cursor.Next([] {})) {
            for (auto v = range->first; v < range->second; ++v)
                consumed.push_back(static_cast<int64_t>(chunk * 64 + v));
        }
    }
    CHECK(consumed == high_expected && high.Empty());
    std::cout << "1000 frontier layouts, 2000 directed/reversed predicate-aware two-hop graphs, "
                 "and sparse/dense range, set and consumption boundaries passed\n";
}
