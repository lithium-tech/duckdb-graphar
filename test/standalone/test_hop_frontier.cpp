#include "readers/adjacency_frontier.hpp"
#include "readers/adjacency_ranges.hpp"

#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <tuple>

#define CHECK(condition)                                        \
    do {                                                        \
        if (!(condition)) throw std::runtime_error(#condition); \
    } while (false)

using namespace duckdb::graphar_scan;
using Edge = std::tuple<int64_t, int64_t, int64_t>;

int main() {
    std::mt19937_64 rng(0x484f505343414eULL);
    for (int trial = 0; trial < 1000; ++trial) {
        const uint64_t width = 1 + rng() % 2048;
        ChunkFrontier a(width), b(width), excluded(width);
        std::set<int64_t> expected;
        {
            ChunkFrontier::Inserter insert_a(a), insert_b(b);
            for (int i = 0; i < 1000; ++i) {
                int64_t v = rng() % (width * 10);
                insert_a.Insert(v);
                expected.insert(v);
                v = rng() % (width * 10);
                insert_b.Insert(v);
                expected.insert(v);
            }
        }
        a.Merge(std::move(b));
        for (int i = 0; i < 100; ++i) {
            int64_t v = rng() % (width * 10);
            excluded.Insert(v);
            expected.erase(v);
        }
        a.Exclude(excluded);
        std::vector<int64_t> actual;
        a.ForEach([&](int64_t v) { actual.push_back(v); });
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
        std::vector<RowRange> offsets(n);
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
        ChunkFrontier roots(vertex_size), next(vertex_size), mask(vertex_size);
        std::set<int64_t> excluded;
        for (size_t i = 0, k = rng() % 20; i < k; ++i) {
            const int64_t v = rng() % n;
            mask.Insert(v);
            excluded.insert(v);
        }
        std::set<int64_t> root_set;
        for (size_t i = 0, k = rng() % 20; i < k; ++i) {
            const int64_t v = rng() % n;
            if (!mask.Contains(v)) roots.Insert(v);
            if (!excluded.contains(v)) root_set.insert(v);
        }
        const auto threshold = static_cast<int64_t>(rng() % 6);
        auto passes = [&](const Edge& e) { return std::get<2>(e) >= threshold && !mask.Contains(to(e)); };
        auto eligible = [&](const Edge& e) {
            return std::get<2>(e) >= threshold && !excluded.contains(from(e)) && !excluded.contains(to(e));
        };
        std::multiset<Edge> got, wanted;
        auto expand = [&](const ChunkFrontier& f, bool first) {
            std::vector<ChunkTask> tasks;
            f.ForEach([&](int64_t v) {
                AppendRange(tasks, v / vertex_size, edge_size, offsets[v].first, offsets[v].second);
            });
            std::shuffle(tasks.begin(), tasks.end(), rng);
            for (const auto& task : tasks) {
                ChunkFrontier local(vertex_size);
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
                            got.insert(e);
                            if (first) local.Insert(to(e));
                        }
                    });
                    pos = end;
                }
                if (first) next.Merge(std::move(local));
            }
        };
        expand(roots, true);
        next.Exclude(roots);
        expand(next, false);
        auto expanded = root_set;
        for (const auto& e : all)
            if (root_set.contains(from(e)) && eligible(e)) expanded.insert(to(e));
        for (const auto& e : all)
            if (expanded.contains(from(e)) && eligible(e)) wanted.insert(e);
        CHECK(got == wanted);
    }
    ChunkFrontier high(64);
    high.Insert(INT64_MAX - 1);
    high.ForEach([](int64_t v) { CHECK(v == INT64_MAX - 1); });
    std::cout << "1000 frontier layouts, 2000 directed/reversed and masked two-hop graphs, and sparse/dense boundaries passed\n";
}
