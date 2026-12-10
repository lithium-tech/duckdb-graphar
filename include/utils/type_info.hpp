#pragma once

#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"

#include <graphar/graph_info.h>

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <variant>

namespace duckdb {

using TypeInfoPtr = std::variant<std::shared_ptr<graphar::VertexInfo>, std::shared_ptr<graphar::EdgeInfo>>;

static const graphar::PropertyGroupVector& GetPropertyGroups(TypeInfoPtr& type_info) {
    return std::visit([&](auto& t) -> const graphar::PropertyGroupVector& { return t->GetPropertyGroups(); },
                      type_info);
}

static std::string GetVertexTypeName(TypeInfoPtr& type_info, const std::string& column_name) {
    return std::visit(
        [&](auto& t) {
            if constexpr (requires { t->GetSrcType(); }) {
                if (column_name == SRC_GID_COLUMN) {
                    return t->GetSrcType();
                } else {
                    return t->GetDstType();
                }
            } else {
                return t->GetType();
            }
        },
        type_info);
}

// Counts belong to a read-only GraphAr snapshot, not to a process-wide path cache.
class GraphArCounts {
public:
    GraphArCounts(TypeInfoPtr info, std::string prefix) : info(std::move(info)), prefix(std::move(prefix)) {
        if (!this->prefix.empty() && this->prefix.back() != '/') this->prefix += '/';
    }
    int64_t VertexCount();
    int64_t VertexCount(graphar::AdjListType adjacency);
    int64_t EdgeCount(graphar::AdjListType adjacency, int64_t chunk);
    std::optional<int64_t> KnownTotal();
    std::optional<int64_t> KnownOrSinglePartitionTotal();

private:
    struct CountEntry {
        std::once_flag once;
        int64_t value = 0;
    };
    struct LayoutCounts {
        CountEntry vertices;
        std::unordered_map<int64_t, std::shared_ptr<CountEntry>> edges;
        int64_t partitions = 0;
        int64_t loaded = 0;
        int64_t rows = 0;
    };
    TypeInfoPtr info;
    std::string prefix;
    std::mutex lock;
    CountEntry vertices;
    std::optional<int64_t> total;
    std::map<graphar::AdjListType, LayoutCounts> layouts;
};

class GetCountClass {
public:
    static int64_t GetCount(const TypeInfoPtr& type_info, const std::string& graph_prefix) {
        return GraphArCounts(type_info, graph_prefix).VertexCount();
    }
};

}  // namespace duckdb
