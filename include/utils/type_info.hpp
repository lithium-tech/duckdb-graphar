#pragma once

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
class GraphArCounts {
public:
    GraphArCounts(TypeInfoPtr info, std::string prefix);
    using EdgeKey = std::tuple<std::string, std::string, std::string>;
    using EdgeTotals = std::unordered_map<EdgeKey, std::optional<int64_t>, boost::hash<EdgeKey>>;
    GraphArCounts(TypeInfoPtr info, const graphar::GraphInfo& graph, const EdgeTotals* totals = nullptr);
    static EdgeTotals ReadEdgeTotals(const graphar::GraphInfo& graph);

    // One reader per count-consuming operation. Cached counts remain snapshot-scoped;
    // the reader owns only the I/O configuration and resources of this operation.
    class Reader {
    public:
        Reader(ClientContext& context, GraphArCounts& counts);
        int64_t VertexCount();
        int64_t VertexCount(graphar::AdjListType adjacency);
        // chunk belongs to the vertex partition domain of adjacency.
        int64_t EdgeCount(graphar::AdjListType adjacency, int64_t chunk);

    private:
        int64_t ReadCount(graphar::Result<std::string> relative);
        ClientContext& context;
        GraphArCounts& counts;
        const bool use_arrow;
        std::mutex filesystem_lock;
        std::shared_ptr<graphar::FileSystem> arrow_fs;
        std::string arrow_prefix;
    };

    int64_t VertexCount(ClientContext& context);
    std::optional<int64_t> KnownTotal();
    // A completed layout certifies the total against partition counts, not against data files.
    std::optional<graphar::AdjListType> KnownTotalLayout();
    // At most one layout vertex count and one partition edge count during cold planning.
    std::optional<int64_t> EdgeTotal(ClientContext& context);

private:
    struct CountEntry {
        std::once_flag once;
        int64_t value = 0;
    };
    struct LayoutCounts {
        CountEntry vertices;
        std::unordered_map<int64_t, CountEntry> edges;
        int64_t partitions = 0;
        int64_t loaded = 0;
        int64_t rows = 0;
    };
    TypeInfoPtr info;
    std::string prefix;
    std::mutex lock;
    CountEntry vertices;
    std::optional<int64_t> total;
    std::optional<graphar::AdjListType> total_layout;
    std::map<graphar::AdjListType, LayoutCounts> layouts;
};

}  // namespace duckdb
