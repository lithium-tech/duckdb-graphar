#include "readers/adjacency_ranges.hpp"
#include "readers/vid_ranges.hpp"

#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <set>
#include <stdexcept>

#define CHECK(condition)                                        \
    do {                                                        \
        if (!(condition)) throw std::runtime_error(#condition); \
    } while (false)

using namespace duckdb::graphar_scan;
using Key = std::pair<int64_t, int64_t>;

int main() {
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
    std::cout << "4000 randomized CSR layouts and VID domain boundary cases passed\n";
}
