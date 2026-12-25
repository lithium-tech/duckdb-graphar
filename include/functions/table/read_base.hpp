#pragma once

#include "usage_analytics/system_info.h"
#include "usage_analytics/usage_analytics.h"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"
#include "utils/type_info.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/storage/statistics/numeric_stats.hpp>

#include <boost/json/array.hpp>

#include <algorithm>
#include <filesystem>
#include <optional>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace duckdb {

template <typename ReadFinal>
class ReadBase;

class ReadVertices;
class ReadEdges;

class HopBase;
class ReadHop;
class ReadHopFiltered;

struct ColumnStats {
    std::optional<std::pair<int64_t, int64_t>> min_max;
    bool is_nullable = true;

    unique_ptr<BaseStatistics> ToStatistics(const LogicalType& type) const {
        auto stats = BaseStatistics::CreateUnknown(type);
        if (min_max) {
            NumericStats::SetMin(stats, Value::Numeric(type, min_max->first));
            NumericStats::SetMax(stats, Value::Numeric(type, min_max->second));
        }
        if (!is_nullable) stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
        return stats.ToUnique();
    }
};

class ReadBindData : public TableFunctionData {
public:
    // Catalog entries borrow the database allocator; executable bindings retain its owner.
    explicit ReadBindData(Allocator& allocator) : allocator(allocator) {}
    explicit ReadBindData(ClientContext& context) : allocator(BufferAllocator::Get(context)), database(context.db) {}
    ReadBindData(const ReadBindData& other, ClientContext& context) : ReadBindData(other) { database = context.db; }
    ReadBindData(const ReadBindData&) = default;
    ReadBindData& operator=(const ReadBindData&) = delete;
    virtual ~ReadBindData() = default;
    unique_ptr<FunctionData> Copy() const override {
        if (!database) throw InternalException("GraphAr catalog bindings must be copied with a client context");
        return make_uniq<ReadBindData>(*this);
    }
    bool Equals(const FunctionData& other_p) const override {
        const auto& other = other_p.Cast<ReadBindData>();
        return graph_info == other.graph_info && type_info == other.type_info &&
               flatten_prop_names == other.flatten_prop_names && flatten_prop_types == other.flatten_prop_types;
    }
    const vector<std::string>& GetFlattenPropNames() const { return flatten_prop_names; }
    const vector<LogicalType>& GetFlattenPropTypes() const { return flatten_prop_types; }
    const std::shared_ptr<graphar::GraphInfo>& GetGraphInfo() const { return graph_info; }

    GraphArCounts& GetCounts() const { return *counts; }
    const TypeInfoPtr& GetTypeInfo() const { return type_info; }

    unique_ptr<BaseStatistics> GetStatistics(column_t column_index) const {
        if (column_index >= column_stats.size()) return nullptr;
        return column_stats[column_index].ToStatistics(flatten_prop_types[column_index]);
    }

    void LoadStatistics();
    static void LoadStatistics(const std::string& yaml, const std::unordered_map<std::string, ReadBindData*>& bindings);

    //! Timed points of the planning callbacks, which get a const bind data.
    mutable GraphArTimings timings;

    virtual std::string GetTableName() const { return table_name_; }
    void SetTableName(std::string table_name) { this->table_name_ = std::move(table_name); }

private:
    vector<std::string> flatten_prop_names;
    vector<LogicalType> flatten_prop_types;
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::string table_name_;
    std::string function_name;

    TypeInfoPtr type_info;
    Allocator& allocator;
    // Destroy allocator-dependent state before releasing the executable binding's database.
    shared_ptr<DatabaseInstance> database;
    std::shared_ptr<GraphArCounts> counts;
    std::vector<ColumnStats> column_stats;

    template <typename ReadFinal>
    friend class ReadBase;
    friend class ReadVertices;
    friend class ReadEdges;

    friend class HopBase;
    friend class ReadHop;
    friend class ReadHopFiltered;
};

template <typename ReadFinal>
class ReadBase {
public:
    static void SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info, TypeInfoPtr type_info,
                            ReadBindData& bind_data, string function_name, vector<string> id_columns,
                            const GraphArCounts::EdgeTotals* totals = nullptr) {
        GraphArTimingScope timer(GraphArPoint::SetBindData);
        const auto& prefix = graph_info->GetPrefix();
        if (!prefix.starts_with("s3://") && std::filesystem::path(prefix).is_relative()) {
            throw IOException(
                "Using relative path as prefix is not supported. Please use an absolute path or just remove this "
                "field.");
        }
        const auto& groups = GetPropertyGroups(type_info);
        auto names = std::move(id_columns);
        bind_data.flatten_prop_types.assign(names.size(), LogicalType::BIGINT);
        constexpr bool has_statistics = std::is_same_v<ReadFinal, ReadVertices> || std::is_same_v<ReadFinal, ReadEdges>;
        if constexpr (has_statistics) {
            bind_data.column_stats.clear();
            bind_data.column_stats.resize(names.size());
            for (auto& stats : bind_data.column_stats) stats.is_nullable = false;
        }
        for (const auto& group : groups) {
            for (const auto& property : group->GetProperties()) {
                names.push_back(property.name);
                auto type = GraphArFunctions::graphArT2duckT(property.type->ToTypeName());
                if (property.cardinality != graphar::Cardinality::SINGLE) type = LogicalType::LIST(type);
                bind_data.flatten_prop_types.push_back(std::move(type));
                if constexpr (has_statistics) {
                    bind_data.column_stats.emplace_back().is_nullable = property.is_nullable;
                }
            }
        }

        bind_data.function_name = std::move(function_name);
        bind_data.flatten_prop_names = std::move(names);
        // A catalog hop already holds the table snapshot's counts.
        if (!bind_data.counts) {
            bind_data.counts = std::make_shared<GraphArCounts>(bind_data.allocator, type_info, *graph_info, totals);
        }
        bind_data.type_info = std::move(type_info);
        bind_data.graph_info = std::move(graph_info);
    }

    static unique_ptr<BaseStatistics> GetStatistics(ClientContext& context, const FunctionData* bind_data,
                                                    column_t column_index) {
        auto& read_bind_data = bind_data->Cast<ReadBindData>();
        GraphArPlanStageScope stage(read_bind_data.timings, GraphArPoint::Statistics, context);
        return read_bind_data.GetStatistics(column_index);
    }

    static void EmitScanEvent(ClientContext& context, const ReadBindData& bind_data) noexcept {
        usage_analytics::EmitEvent(context, analytics::usage_analytics::EventCode::Event, [&](auto& payload) {
            payload["function"] = bind_data.function_name;
            boost::json::array params;
            if (const auto* vertex = std::get_if<std::shared_ptr<graphar::VertexInfo>>(&bind_data.type_info)) {
                params.push_back(boost::json::value((*vertex)->GetType()));
            } else {
                const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(bind_data.type_info);
                params.push_back(boost::json::value(edge->GetSrcType()));
                params.push_back(boost::json::value(edge->GetEdgeType()));
                params.push_back(boost::json::value(edge->GetDstType()));
            }
            payload["params"] = std::move(params);
            const auto table_name = bind_data.GetTableName();
            if (!table_name.empty()) {
                payload["table"] = table_name;
            }
        });
    }

    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(ReadFinal::GetFunction()); }
};
}  // namespace duckdb
