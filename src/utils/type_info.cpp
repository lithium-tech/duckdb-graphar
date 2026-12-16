#include "utils/type_info.hpp"

#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/common/exception.hpp>

#include <graphar/reader_util.h>

#include <limits>

namespace duckdb {
namespace {
int64_t ReadCount(graphar::Result<graphar::IdType> result) {
    if (result.has_error()) throw IOException(result.status().message());
    const auto count = result.value();
    if (count < 0) throw IOException("Negative GraphAr count");
    return count;
}
}  // namespace

int64_t GraphArCounts::VertexCount() {
    std::call_once(vertices.once, [&] {
        int64_t count = 0;
        {
            GraphArLibraryScope timer(GraphArPoint::ReadCountFile);
            count =
                ReadCount(graphar::util::GetVertexNum(prefix, std::get<std::shared_ptr<graphar::VertexInfo>>(info)));
        }
        std::lock_guard<std::mutex> guard(lock);
        vertices.value = count;
        total = count;
    });
    return vertices.value;
}

int64_t GraphArCounts::VertexCount(graphar::AdjListType adjacency) {
    LayoutCounts* layout;
    {
        std::lock_guard<std::mutex> guard(lock);
        layout = &layouts[adjacency];
    }
    std::call_once(layout->vertices.once, [&] {
        const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
        const auto size = adjacency == graphar::AdjListType::ordered_by_source ||
                                  adjacency == graphar::AdjListType::unordered_by_source
                              ? edge->GetSrcChunkSize()
                              : edge->GetDstChunkSize();
        if (size <= 0) throw IOException("Invalid GraphAr chunk size");
        int64_t count = 0;
        {
            GraphArLibraryScope timer(GraphArPoint::ReadCountFile);
            count = ReadCount(graphar::util::GetVertexNum(prefix, edge, adjacency));
        }
        std::lock_guard<std::mutex> guard(lock);
        layout->vertices.value = count;
        layout->partitions = count / size + (count % size != 0);
        if (!layout->partitions) total = 0;
    });
    return layout->vertices.value;
}

int64_t GraphArCounts::EdgeCount(graphar::AdjListType adjacency, int64_t chunk) {
    VertexCount(adjacency);
    LayoutCounts* layout;
    CountEntry* entry;
    {
        std::lock_guard<std::mutex> guard(lock);
        layout = &layouts.at(adjacency);
        // Entries live for the snapshot; rehashing does not invalidate references to them.
        entry = &layout->edges.try_emplace(chunk).first->second;
    }
    std::call_once(entry->once, [&] {
        int64_t count = 0;
        {
            GraphArLibraryScope timer(GraphArPoint::ReadCountFile);
            count = ReadCount(graphar::util::GetEdgeNum(prefix, std::get<std::shared_ptr<graphar::EdgeInfo>>(info),
                                                        adjacency, chunk));
        }
        std::lock_guard<std::mutex> guard(lock);
        if (count > std::numeric_limits<int64_t>::max() - layout->rows)
            throw IOException("GraphAr edge count exceeds BIGINT");
        entry->value = count;
        layout->rows += count;
        if (++layout->loaded == layout->partitions) total = layout->rows;
    });
    return entry->value;
}

std::optional<int64_t> GraphArCounts::KnownTotal() {
    std::lock_guard<std::mutex> guard(lock);
    return total;
}

std::optional<int64_t> GraphArCounts::KnownOrSinglePartitionTotal() {
    if (auto count = KnownTotal()) return count;
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    // One partition gives an exact cardinality with at most two count-file reads.
    for (auto adjacency : all_adj_list_types) {
        if (!edge->HasAdjacentListType(adjacency)) continue;
        const auto count = VertexCount(adjacency);
        const auto size = adjacency == graphar::AdjListType::ordered_by_source ||
                                  adjacency == graphar::AdjListType::unordered_by_source
                              ? edge->GetSrcChunkSize()
                              : edge->GetDstChunkSize();
        if (count == 0) return 0;
        if (count <= size) return EdgeCount(adjacency, 0);
        break;
    }
    return KnownTotal();
}

}  // namespace duckdb
