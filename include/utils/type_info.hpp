#pragma once

#include "readers/scan_memory.hpp"

#include <graphar/graph_info.h>

#include <boost/container_hash/hash.hpp>

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <variant>

namespace graphar {
class FileSystem;
}  // namespace graphar

namespace duckdb {

class ClientContext;

using TypeInfoPtr = std::variant<std::shared_ptr<graphar::VertexInfo>, std::shared_ptr<graphar::EdgeInfo>>;

inline const graphar::PropertyGroupVector& GetPropertyGroups(const TypeInfoPtr& type_info) {
    return std::visit([](const auto& t) -> const graphar::PropertyGroupVector& { return t->GetPropertyGroups(); },
                      type_info);
}

// Counts belong to a read-only GraphAr snapshot, not to a process-wide path cache.
// The lock protects publication of completed counts, never filesystem I/O.
class GraphArCounts {
    static constexpr int64_t sample_budget = 4;

    struct Stratum {
        int64_t end = 0;  // exclusive partition index
        int64_t loaded_vertices = 0;
        int64_t sample = -1;
        int64_t next_probe = -1;  // continuation after a failed rejection sample
    };

    struct LayoutCounts {
        explicit LayoutCounts(std::pmr::memory_resource* memory) : edges(memory) {}
        std::optional<int64_t> vertices;
        std::pmr::unordered_map<int64_t, int64_t> edges;
        int64_t partitions = 0;
        int64_t width = 0;
        Stratum strata[sample_budget];
        int64_t loaded = 0;
        int64_t rows = 0;
    };

public:
    GraphArCounts(Allocator& allocator, TypeInfoPtr info, std::string prefix);
    using EdgeKey = std::tuple<std::string, std::string, std::string>;
    using EdgeTotals = std::unordered_map<EdgeKey, std::optional<int64_t>, boost::hash<EdgeKey>>;
    GraphArCounts(Allocator& allocator, TypeInfoPtr info, const graphar::GraphInfo& graph,
                  const EdgeTotals* totals = nullptr);
    static EdgeTotals ReadEdgeTotals(const graphar::GraphInfo& graph);

    // Counts are shared by the snapshot; filesystem configuration belongs to the operation.
    class Reader {
    public:
        Reader(ClientContext& context, GraphArCounts& counts);
        int64_t VertexCount();
        int64_t VertexCount(graphar::AdjListType adjacency);
        // chunk belongs to the vertex partition domain of adjacency.
        int64_t EdgeCount(graphar::AdjListType adjacency, int64_t chunk);

    private:
        LayoutCounts& GetLayout(graphar::AdjListType adjacency);
        int64_t ReadCount(graphar::Result<std::string> relative);
        ClientContext& context;
        GraphArCounts& counts;
        const bool use_arrow;
        std::mutex filesystem_lock;
        std::shared_ptr<graphar::FileSystem> arrow_fs;
        std::string arrow_prefix;
    };

    static int64_t ReadVertexCount(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& vertex,
                                   std::string prefix);
    int64_t VertexCount(ClientContext& context);
    // Endpoint domain for a full edge relation, not its observed distinct count.
    std::optional<int64_t> VertexCount(ClientContext& context, const graphar::GraphInfo& graph, bool source);
    std::optional<int64_t> KnownTotal(bool verified_only = false);
    // Planning estimate and whether it is exact (computed from a complete layout).
    // Bounded count sampling reuses snapshot counts; estimates never replace the physical total.
    std::pair<std::optional<int64_t>, bool> EdgeTotal(ClientContext& context);

private:
    TypeInfoPtr info;
    std::string prefix;
    std::mutex lock;
    // Vertex relations and homogeneous edges use slot zero; heterogeneous edges use both.
    std::optional<int64_t> vertices[2];
    std::optional<int64_t> total;
    bool total_verified = false;
    graphar_scan::ScanMemoryResource memory;
    std::pmr::map<graphar::AdjListType, LayoutCounts> layouts;
};

}  // namespace duckdb
