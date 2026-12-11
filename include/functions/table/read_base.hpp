#pragma once

#include "functions/function_base.hpp"
#include "readers/base_reader.hpp"
#include "readers/duck_arrow_chunk_reader.hpp"
#include "readers/duck_chunk_reader.hpp"
#include "readers/duck_read_edges_reader.hpp"
#include "usage_analytics/system_info.h"
#include "usage_analytics/usage_analytics.h"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"
#include "utils/type_info.hpp"
#include "utils/vid_filter.hpp"

#include <arrow/c/bridge.h>

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/planner/expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/storage/statistics/numeric_stats.hpp>

#include <graphar/api/arrow_reader.h>
#include <graphar/api/high_level_reader.h>
#include <graphar/arrow/chunk_reader.h>
#include <graphar/expression.h>
#include <graphar/fwd.h>
#include <graphar/graph_info.h>
#include <graphar/reader_util.h>

#include <algorithm>
#include <cctype>
#include <cxxabi.h>
#include <filesystem>
#include <iostream>
#include <limits>
#include <mini-yaml/yaml/Yaml.hpp>
#include <optional>
#include <sstream>
#include <unordered_map>
#include <variant>

namespace graphar {
using TSVidsChunkReader = ThreadSafeReader<VidsChunkReader>;
}

namespace duckdb {

using BaseReaderPtr = std::variant<
    std::shared_ptr<graphar::TSVertexPropertyChunkInfoReader>, std::shared_ptr<graphar::TSAdjListChunkInfoReader>,
    std::shared_ptr<graphar::TSAdjListPropertyChunkInfoReader>,
    std::shared_ptr<graphar::TSVertexPropertyArrowChunkReader>, std::shared_ptr<graphar::TSAdjListArrowChunkReader>,
    std::shared_ptr<graphar::TSAdjListPropertyArrowChunkReader>, std::shared_ptr<graphar::TSVidsChunkReader>>;

using ReaderPtr = std::variant<
    std::shared_ptr<graphar::DuckVertexPropertyArrowChunkReader>, std::shared_ptr<graphar::DuckAdjListArrowChunkReader>,
    std::shared_ptr<graphar::DuckAdjListPropertyArrowChunkReader>,
    std::shared_ptr<graphar::DuckVertexPropertyChunkReader>, std::shared_ptr<graphar::DuckAdjListChunkReader>,
    std::shared_ptr<graphar::DuckAdjListPropertyChunkReader>, std::shared_ptr<graphar::DuckReadEdgesChunkReader>>;

template <typename SomeReader>
BaseReaderPtr ConvertBaseReader(graphar::Result<std::shared_ptr<SomeReader>> maybe_reader,
                                std::shared_ptr<graphar::SharedChunkCounter> counter = nullptr) {
    if (maybe_reader.has_error()) {
        throw InternalException("Error converting reader: " + maybe_reader.error().message());
    }
    return std::make_shared<graphar::ThreadSafeReader<SomeReader>>(std::move(maybe_reader.value()), counter);
}

template <typename SomeReader>
ReaderPtr ConvertReader(graphar::Result<std::shared_ptr<SomeReader>> maybe_reader) {
    if (maybe_reader.has_error()) {
        throw InternalException("Error converting reader: " + maybe_reader.error().message());
    }
    return maybe_reader.value();
}

static graphar::GetChunkFinalResult GetChunk(ReaderPtr& reader, int64_t num_rows) {
    DUCKDB_GRAPHAR_LOG_TRACE("GetChunk");
    GraphArTimingScope timer(GraphArPoint::GetChunk);
    return std::visit(
        [&num_rows](auto& r) -> graphar::GetChunkFinalResult {
            auto maybe_chunk = r->GetChunk(num_rows);
            if (maybe_chunk.has_error()) {
                throw InternalException("Error getting chunk: " + maybe_chunk.status().message());
            }
            return std::move(maybe_chunk.value());
        },
        reader);
}

static void FilterByRangeVertex(BaseReaderPtr& reader, std::pair<int64_t, int64_t> vid_range,
                                const std::string& filter_column, std::shared_ptr<graphar::VertexInfo> vertex_info) {
    GraphArTimingScope timer(GraphArPoint::FilterByRange);
    return std::visit(
        [&](auto& r) {
            if constexpr (requires { r->FilterByRangeVertex(vid_range, filter_column, vertex_info); }) {
                r->FilterByRangeVertex(vid_range, filter_column, vertex_info);
            } else {
                throw InternalException("FilterByRangeVertex not implemented for this reader");
            }
        },
        reader);
}

static void FilterByRangeEdge(BaseReaderPtr& reader, const std::pair<int64_t, int64_t>& vid_range,
                              const std::string& filter_column, std::shared_ptr<graphar::EdgeInfo> edge_info,
                              const std::string& prefix) {
    GraphArTimingScope timer(GraphArPoint::FilterByRange);
    return std::visit(
        [&](auto& r) {
            if constexpr (requires { r->FilterByRangeEdge(vid_range, filter_column, edge_info, prefix); }) {
                r->FilterByRangeEdge(vid_range, filter_column, edge_info, prefix);
            } else {
                throw InternalException("FilterByRangeEdge not implemented for this reader");
            }
        },
        reader);
}

static bool IsNullPtr(BaseReaderPtr& reader) {
    return std::visit([&](auto& r) { return (r == nullptr); }, reader);
}

static bool IsNullPtr(ReaderPtr& reader) {
    return std::visit([&](auto& r) { return (r == nullptr); }, reader);
}

static bool CheckIfNewFileNeeded(ReaderPtr& reader) {
    GraphArTimingScope timer(GraphArPoint::CheckNewFile);
    return std::visit([&](auto& r) { return r->CheckIfNewFileNeeded(); }, reader);
}
static void AcquirePathUnderLock(ReaderPtr& reader) {
    GraphArTimingScope timer(GraphArPoint::AcquirePath);
    std::visit([&](auto& r) { r->AcquirePathUnderLock(); }, reader);
}

static std::string DemangleTypeName(const char* mangled) {
    static thread_local std::unordered_map<std::string, std::string> cache;
    std::string key(mangled);
    auto it = cache.find(key);
    if (it != cache.end()) {
        return it->second;
    }
    int status = 0;
    char* demangled = abi::__cxa_demangle(mangled, nullptr, nullptr, &status);
    std::string result = (status == 0 && demangled) ? std::string(demangled) : mangled;
    if (demangled) {
        free(demangled);
    }
    cache.insert_or_assign(key, result);
    return result;
}

static std::string GetReaderName(ReaderPtr& reader) {
    return std::visit([&](auto& r) { return DemangleTypeName(typeid(r).name()); }, reader);
}

static std::string GetReaderName(BaseReaderPtr& reader) {
    return std::visit([&](auto& r) { return DemangleTypeName(typeid(r).name()); }, reader);
}

static void CopyVidFrom(ReaderPtr& readerSrc, ReaderPtr& readerDst) {
    std::visit(
        [&readerSrc](auto& dst_ptr) {
            std::visit(
                [&dst_ptr](auto& src_ptr) {
                    if constexpr (requires { dst_ptr->CopyVidFrom(*src_ptr); }) {
                        dst_ptr->CopyVidFrom(*src_ptr);
                    } else {
                        DUCKDB_GRAPHAR_LOG_DEBUG(
                            "CopyVidFrom not support reader type: " + DemangleTypeName(typeid(dst_ptr).name()) + '\n' +
                            DemangleTypeName(typeid(src_ptr).name()));
                    }
                },
                readerSrc);
        },
        readerDst);
}

static idx_t GetRowsNum(ReaderPtr& reader) {
    GraphArTimingScope timer(GraphArPoint::GetRowsNum);
    return std::visit([&](auto& r) { return r->GetRowsNum(); }, reader);
}

static void Reset(ReaderPtr& reader) {
    DUCKDB_GRAPHAR_LOG_TRACE("Reset function");

    return std::visit(
        [&](auto& r) {
            if constexpr (requires { r->Reset(); }) {
                r->Reset();
            } else {
                throw InternalException("Reset not implemented for this reader: " + DemangleTypeName(typeid(r).name()));
            }
        },
        reader);
}

static idx_t ReserveRowsToRead(ReaderPtr& reader) {
    return std::visit(
        [&](auto& r) {
            if constexpr (requires { r->ReserveRowsToRead(); }) {
                return r->ReserveRowsToRead();
            } else {
                return idx_t(0);
            }
        },
        reader);
}

static void SelectColumns(ReaderPtr& reader, std::vector<column_t> proj_columns) {
    return std::visit([&](auto& r) { r->SelectColumns(proj_columns); }, reader);
}

template <typename ReadFinal>
class ReadBase;

class ReadVertices;
class ReadEdges;

class HopBase;
class ReadHop;
class ReadHopFiltered;

class HopBaseGlobalTableFunctionState;
class ReadHopGlobalTableFunctionState;
class ReadHopFilteredGlobalTableFunctionState;

struct ColumnStats {
    bool has_min_max = false;
    Value min_val;
    Value max_val;
    bool is_nullable = true;
};

class ReadBindData : public GraphArBindData {
public:
    ReadBindData() = default;
    virtual ~ReadBindData() = default;
    vector<std::string> GetParams() { return params; }
    const vector<std::string>& GetFlattenPropNames() const { return flatten_prop_names; }
    const vector<std::string>& GetFlattenPropTypes() const { return flatten_prop_types; }
    const std::shared_ptr<graphar::GraphInfo>& GetGraphInfo() const { return graph_info; }
    const std::unordered_map<std::string, ColumnStats>& GetStatsMap() const { return stats_map; }

    virtual std::string GetTableName() const { return table_name_; }
    void SetTableName(std::string table_name) { this->table_name_ = std::move(table_name); }

private:
    vector<vector<std::string>> prop_names;
    vector<std::string> flatten_prop_names;
    vector<vector<std::string>> prop_types;
    vector<std::string> flatten_prop_types;
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::string table_name_;
    std::string function_name;
    vector<std::string> params;
    graphar::PropertyGroupVector pgs;
    idx_t id_columns_num = 0;
    idx_t pg_for_id = 0;

    vector<std::pair<graphar::IdType, graphar::IdType>> vid_ranges;
    std::string filter_column;

    TypeInfoPtr type_info;
    std::unordered_map<std::string, ColumnStats> stats_map;

    template <typename ReadFinal>
    friend class ReadBase;
    friend class ReadVertices;
    friend class ReadEdges;

    friend class HopBase;
    friend class ReadHop;
    friend class ReadHopFiltered;
};

class ReadBaseGlobalTableFunctionState : public GraphArGlobalState {
public:
    ReadBaseGlobalTableFunctionState() = default;
    ReadBaseGlobalTableFunctionState(ReadBaseGlobalTableFunctionState& gstate) {
        params = gstate.params;
        pgs = gstate.pgs;
        prop_names = gstate.prop_names;
        prop_types = gstate.prop_types;
        total_props_num = gstate.total_props_num;
        base_readers = gstate.base_readers;
        type_info = gstate.type_info;
        graph_info = gstate.graph_info;
        filter_range = gstate.filter_range;
        filter_column = gstate.filter_column;
        function_name = gstate.function_name;
        column_ids = gstate.column_ids;
        global_projected_inds = gstate.global_projected_inds;
        local_projected_inds = gstate.local_projected_inds;
        id_columns_num = gstate.id_columns_num;
    }

    idx_t MaxThreads() const override { return MAX_THREADS; }
    std::mutex lock;

protected:
    vector<std::string> params;
    graphar::PropertyGroupVector pgs;
    vector<vector<std::string>> prop_names;
    vector<vector<std::string>> prop_types;
    std::atomic<idx_t> chunk_count = 0;
    idx_t total_props_num = 0;
    vector<vector<BaseReaderPtr>> base_readers;

    TypeInfoPtr type_info;
    std::shared_ptr<graphar::GraphInfo> graph_info;

    std::pair<int64_t, int64_t> filter_range = {-1, -1};
    std::string filter_column;
    std::string function_name;
    std::atomic<int64_t> total_rows = 0;
    vector<column_t> column_ids;
    vector<vector<column_t>> global_projected_inds;
    vector<vector<column_t>> local_projected_inds;
    idx_t id_columns_num = 0;

    template <typename ReadFinal>
    friend class ReadBase;
    friend class ReadVertices;
    friend class ReadEdges;

    friend class HopBase;
    friend class ReadHopFiltered;
};

class ReadBaseLocalTableFunctionState : public GraphArLocalState {
public:
    ReadBaseLocalTableFunctionState() = default;
    ReadBaseLocalTableFunctionState(ReadBaseLocalTableFunctionState& lstate_ptr) {
        readers = lstate_ptr.readers;
        file_reader = lstate_ptr.file_reader;
        cur_chunks = std::move(lstate_ptr.cur_chunks);
        cur_chunk_id = lstate_ptr.cur_chunk_id;
    }

private:
    vector<ReaderPtr> readers;
    std::shared_ptr<DuckParquetFileReader> file_reader;
    vector<unique_ptr<DataChunk>> cur_chunks;
    idx_t cur_chunk_id = 0;

    template <typename ReadFinal>
    friend class ReadBase;
    friend class ReadVertices;
    friend class ReadEdges;

    friend class ReadHop;
    friend class ReadHopFiltered;
};

template <typename ReadFinal>
class ReadBase {
private:
    static bool IsValidInteger(const std::string& s) {
        if (s.empty()) return false;
        size_t start = 0;
        if (s[0] == '-' || s[0] == '+') start = 1;
        if (start >= s.size()) return false;
        for (size_t i = start; i < s.size(); i++) {
            if (!std::isdigit(static_cast<unsigned char>(s[i]))) return false;
        }
        return true;
    }

    template <typename T>
    static bool TryParseFiniteFloatingPoint(const std::string& s, T& out) {
        if (s.empty()) return false;

        const char* start = s.c_str();
        char* end = nullptr;

        if constexpr (std::is_same_v<T, float>) {
            out = std::strtof(start, &end);
        } else if constexpr (std::is_same_v<T, double>) {
            out = std::strtod(start, &end);
        } else {
            static_assert(std::is_same_v<T, float> || std::is_same_v<T, double>);
        }

        return end != start && *end == '\0' && std::isfinite(out);
    }

    template <typename T>
    static bool ValidateAndConvertIntegerStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                               Value& out_max, Value (*creator)(T)) {
        if (!IsValidInteger(min_str) || !IsValidInteger(max_str)) return false;
        int64_t min_val = std::stoll(min_str);
        int64_t max_val = std::stoll(max_str);
        if (min_val > max_val) return false;
        if (min_val < std::numeric_limits<T>::min() || min_val > std::numeric_limits<T>::max()) return false;
        if (max_val < std::numeric_limits<T>::min() || max_val > std::numeric_limits<T>::max()) return false;
        out_min = creator(static_cast<T>(min_val));
        out_max = creator(static_cast<T>(max_val));
        return true;
    }

    template <typename T>
    static bool ValidateAndConvertFloatStats(const std::string& min_str, const std::string& max_str, Value& out_min,
                                             Value& out_max, Value (*creator)(T)) {
        T min_val;
        T max_val;

        if (!TryParseFiniteFloatingPoint(min_str, min_val) || !TryParseFiniteFloatingPoint(max_str, max_val)) {
            return false;
        }

        if (min_val > max_val) return false;

        out_min = creator(min_val);
        out_max = creator(max_val);
        return true;
    }

    static bool ValidateAndConvertStats(const std::string& min_str, const std::string& max_str,
                                        const LogicalType& duck_type, Value& out_min, Value& out_max) {
        if (min_str.empty() || max_str.empty()) {
            return false;
        }

        try {
            switch (duck_type.id()) {
                case LogicalTypeId::TINYINT:
                    return ValidateAndConvertIntegerStats<int8_t>(min_str, max_str, out_min, out_max, Value::TINYINT);
                case LogicalTypeId::SMALLINT:
                    return ValidateAndConvertIntegerStats<int16_t>(min_str, max_str, out_min, out_max, Value::SMALLINT);
                case LogicalTypeId::INTEGER:
                    return ValidateAndConvertIntegerStats<int32_t>(min_str, max_str, out_min, out_max, Value::INTEGER);
                case LogicalTypeId::BIGINT:
                    return ValidateAndConvertIntegerStats<int64_t>(min_str, max_str, out_min, out_max, Value::BIGINT);
                case LogicalTypeId::FLOAT:
                    return ValidateAndConvertFloatStats<float>(min_str, max_str, out_min, out_max, Value::FLOAT);
                case LogicalTypeId::DOUBLE:
                    return ValidateAndConvertFloatStats<double>(min_str, max_str, out_min, out_max, Value::DOUBLE);
                default:
                    return false;
            }
        } catch (const std::exception&) {
            return false;
        }
    }

public:
    static void SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info, TypeInfoPtr type_info,
                            unique_ptr<ReadBindData>& bind_data, string function_name, idx_t id_columns_num = 0,
                            idx_t pg_for_id = 0, vector<string> id_columns = {}) {
        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::SetBindData");
        GraphArTimingScope timer(GraphArPoint::SetBindData);

        const auto& prefix = graph_info->GetPrefix();
        if (!prefix.starts_with("s3://") && std::filesystem::path(prefix).is_relative()) {
            throw IOException(
                "Using relative path as prefix is not supported. Please use an absolute path or just remove this "
                "field.");
        }
        bind_data->pgs = GetPropertyGroups(type_info);
        DUCKDB_GRAPHAR_LOG_DEBUG("pgs size " + std::to_string(bind_data->pgs.size()));
        bind_data->prop_types.resize(bind_data->pgs.size() + pg_for_id);
        bind_data->prop_names.resize(bind_data->prop_types.size());

        idx_t total_props_num = id_columns.size();
        for (idx_t i = 0; i < bind_data->pgs.size(); ++i) {
            int prop_num = bind_data->pgs[i]->GetProperties().size();
            total_props_num += prop_num;
            bind_data->prop_names[i + pg_for_id].reserve(prop_num);
            bind_data->prop_types[i + pg_for_id].reserve(prop_num);
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("total_props_num: " + std::to_string(total_props_num));

        vector<std::string> names;
        names.reserve(total_props_num);
        bind_data->flatten_prop_types.reserve(total_props_num);

        for (auto& id_column : id_columns) {
            names.push_back(id_column);
            bind_data->prop_types[0].emplace_back("int64");
            bind_data->flatten_prop_types.emplace_back("int64");
            bind_data->prop_names[0].emplace_back(id_column);
        }

        for (idx_t i = 0; i < bind_data->pgs.size(); ++i) {
            for (auto p : bind_data->pgs[i]->GetProperties()) {
                auto type_name = std::move(p.type->ToTypeName());
                names.emplace_back(p.name);
                bind_data->prop_types[i + pg_for_id].emplace_back(type_name);
                bind_data->flatten_prop_types.emplace_back(type_name);
                bind_data->prop_names[i + pg_for_id].emplace_back(p.name);
            }
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("Bind data filled");

        bind_data->function_name = function_name;
        bind_data->flatten_prop_names = std::move(names);
        bind_data->id_columns_num = id_columns_num;
        bind_data->pg_for_id = pg_for_id;
        bind_data->type_info = type_info;
        if (std::holds_alternative<std::shared_ptr<graphar::VertexInfo>>(type_info)) {
            auto vertex_info = *std::get_if<std::shared_ptr<graphar::VertexInfo>>(&type_info);
            bind_data->params = {vertex_info->GetType()};
        } else {
            auto edge_info = *std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&type_info);
            bind_data->params = {edge_info->GetSrcType(), edge_info->GetEdgeType(), edge_info->GetDstType()};
        }

        bind_data->graph_info = graph_info;

        // 1. Evaluate Nullability for all collected columns
        for (const auto& col_name : bind_data->flatten_prop_names) {
            ColumnStats c_stats;
            // ID columns are never null
            if (std::find(id_columns.begin(), id_columns.end(), col_name) != id_columns.end()) {
                c_stats.is_nullable = false;
            } else {
                if (std::holds_alternative<std::shared_ptr<graphar::VertexInfo>>(type_info)) {
                    auto v_info = std::get<std::shared_ptr<graphar::VertexInfo>>(type_info);
                    c_stats.is_nullable = v_info->IsNullableKey(col_name);
                } else if (std::holds_alternative<std::shared_ptr<graphar::EdgeInfo>>(type_info)) {
                    auto e_info = std::get<std::shared_ptr<graphar::EdgeInfo>>(type_info);
                    c_stats.is_nullable = e_info->IsNullableKey(col_name);
                }
            }
            bind_data->stats_map[col_name] = c_stats;
        }

        // 2. Parse YAML from Extra Info for statistics (Min/Max values)
        const auto& extra_info = graph_info->GetExtraInfo();
        if (extra_info.find("statistics") != extra_info.end()) {
            GraphArTimingScope parse_timer(GraphArPoint::ParseStatistics);
            std::string table_name_key;
            if (bind_data->params.size() == 1) {
                table_name_key = bind_data->params[0];  // Vertex: Label
            } else if (bind_data->params.size() == 3) {
                table_name_key = bind_data->params[0] + "_" + bind_data->params[1] + "_" +
                                 bind_data->params[2];  // Edge: src_edge_dst
            }

            try {
                Yaml::Node root;
                Yaml::Parse(root, extra_info.at("statistics"));

                for (auto table_it = root.Begin(); table_it != root.End(); table_it++) {
                    auto& table_node = (*table_it).second;

                    for (auto map_it = table_node.Begin(); map_it != table_node.End(); map_it++) {
                        std::string table_name = (*map_it).first;

                        if (table_name == table_name_key) {
                            auto& columns_node = (*map_it).second;
                            for (auto column_it = columns_node.Begin(); column_it != columns_node.End(); column_it++) {
                                std::string column_name = (*column_it).first;

                                if (bind_data->stats_map.find(column_name) != bind_data->stats_map.end()) {
                                    auto& column_node = (*column_it).second;
                                    bool has_min = false, has_max = false;
                                    std::string min_val, max_val;

                                    for (auto stat_it = column_node.Begin(); stat_it != column_node.End(); stat_it++) {
                                        if ((*stat_it).first == "min") {
                                            min_val = (*stat_it).second.As<std::string>();
                                            has_min = true;
                                        } else if ((*stat_it).first == "max") {
                                            max_val = (*stat_it).second.As<std::string>();
                                            has_max = true;
                                        }
                                    }

                                    if (has_min && has_max) {
                                        auto it = std::find(bind_data->flatten_prop_names.begin(),
                                                            bind_data->flatten_prop_names.end(), column_name);
                                        if (it != bind_data->flatten_prop_names.end()) {
                                            idx_t col_idx = it - bind_data->flatten_prop_names.begin();
                                            auto duck_type = GraphArFunctions::graphArT2duckT(
                                                bind_data->flatten_prop_types[col_idx]);
                                            Value typed_min, typed_max;
                                            if (ValidateAndConvertStats(min_val, max_val, duck_type, typed_min,
                                                                        typed_max)) {
                                                bind_data->stats_map[column_name].has_min_max = true;
                                                bind_data->stats_map[column_name].min_val = typed_min;
                                                bind_data->stats_map[column_name].max_val = typed_max;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } catch (const std::exception& e) {
                DUCKDB_GRAPHAR_LOG_DEBUG("Failed to parse YAML statistics: " + std::string(e.what()));
            }
        }

        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::SetBindData finished");
    }

    static unique_ptr<FunctionData> Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names) {
        return ReadFinal::Bind(context, input, return_types, names);
    }

    static BaseReaderPtr GetBaseReader(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate, idx_t ind,
                                       const std::string& filter_column,
                                       std::shared_ptr<graphar::SharedChunkCounter> counter = nullptr) {
        return ReadFinal::GetBaseReader(context, gstate, ind, filter_column, counter);
    }

    static void SetFilter(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate, idx_t ind,
                          const vector<std::pair<int64_t, int64_t>>& vid_ranges, const std::string& filter_column) {
        return ReadFinal::SetFilter(context, gstate, ind, vid_ranges, filter_column);
    }

    static ReaderPtr GetReader(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate,
                               ReadBaseLocalTableFunctionState& lstate, idx_t ind, const std::string& filter_column) {
        return ReadFinal::GetReader(context, gstate, lstate, ind, filter_column);
    }

    static const vector<std::pair<graphar::IdType, graphar::IdType>>& GetVidRanges(const ReadBindData& bind_data) {
        return bind_data.vid_ranges;
    }

    static unique_ptr<BaseStatistics> GetStatistics(ClientContext& context, const FunctionData* bind_data,
                                                    column_t column_index) {
        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::GetStatistics");
        auto& read_bind_data = bind_data->Cast<ReadBindData>();
        GraphArStageScope stage(read_bind_data.timings, GraphArPoint::Statistics, context);

        if (column_index < 0 || column_index >= read_bind_data.GetFlattenPropTypes().size()) {
            return nullptr;
        }

        auto duck_type = GraphArFunctions::graphArT2duckT(read_bind_data.GetFlattenPropTypes()[column_index]);
        auto column_name = read_bind_data.GetFlattenPropNames()[column_index];

        auto& stats_map = read_bind_data.GetStatsMap();
        if (stats_map.find(column_name) == stats_map.end()) {
            return BaseStatistics::CreateUnknown(duck_type).ToUnique();
        }

        auto& c_stats = stats_map.at(column_name);
        auto stats = BaseStatistics::CreateUnknown(duck_type);

        if (c_stats.has_min_max && duck_type.IsNumeric()) {
            stats = NumericStats::CreateEmpty(duck_type);
            NumericStats::SetMin(stats, c_stats.min_val);
            NumericStats::SetMax(stats, c_stats.max_val);
        }

        // 2. Apply explicit nullability marker
        if (!c_stats.is_nullable) {
            stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
        }

        return stats.ToUnique();
    }

    static unique_ptr<GlobalTableFunctionState> Init(ClientContext& context, TableFunctionInitInput& input) {
        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::Init");
        auto gstate_ptr = make_uniq<ReadBaseGlobalTableFunctionState>();
        GraphArStageScope stage(gstate_ptr->timings, GraphArPoint::Init, context);
        InitState(context, input, *gstate_ptr);
        return gstate_ptr;
    }

    //! Fills a new global state. Wrappers that use a derived state call this
    //! inside their own stage.init scope.
    static void InitState(ClientContext& context, TableFunctionInitInput& input,
                          ReadBaseGlobalTableFunctionState& gstate) {
        auto& bind_data_ref = input.bind_data->Cast<ReadBindData>();
        const auto table_name = bind_data_ref.GetTableName();
        auto bind_data = input.bind_data->Cast<ReadBindData>();

        DUCKDB_GRAPHAR_LOG_DEBUG("Init global state");

        gstate.function_name = bind_data.function_name;
        gstate.id_columns_num = bind_data.id_columns_num;
        gstate.pgs = bind_data.pgs;
        gstate.column_ids = input.column_ids;
        gstate.filter_column = bind_data.filter_column;
        gstate.type_info = bind_data.type_info;
        gstate.graph_info = bind_data.graph_info;
        gstate.params = bind_data.params;

        {
            GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
            boost::json::object payload;
            payload["function"] = bind_data.function_name;
            boost::json::array params;
            for (const auto& param : bind_data.params) {
                params.push_back(boost::json::value(param));
            }
            payload["params"] = std::move(params);
            if (!table_name.empty()) {
                payload["table"] = table_name;
            }
            analytics::usage_analytics::AddSystemInfo(payload);
            usage_analytics::EnsureInitialized(context);
            auto& tracker = analytics::usage_analytics::Tracker::GetInstance();
            const auto process_id = std::string(tracker.common_fields().at("process_id").as_string());
            tracker.emit(
                analytics::usage_analytics::MakeQuerySession(process_id, usage_analytics::GetActiveQueryId(context)),
                analytics::usage_analytics::EventCode::Event, std::move(payload));
        }

        const auto prop_types_size = bind_data.prop_types.size();
        vector<idx_t> columns_pref_num(prop_types_size + 1);
        columns_pref_num[0] = 0;
        for (idx_t i = 0; i < prop_types_size; i++) {
            columns_pref_num[i + 1] = columns_pref_num[i] + bind_data.prop_types[i].size();
        }

        const auto& filter_column = gstate.filter_column;

        gstate.prop_names = std::move(bind_data.prop_names);
        gstate.prop_types = std::move(bind_data.prop_types);
        vector<vector<column_t>> local_projected_inds(prop_types_size);
        gstate.global_projected_inds.resize(prop_types_size);
        gstate.base_readers.resize(prop_types_size);

        auto& vid_ranges = bind_data.vid_ranges;
        const bool has_filter = filter_column != "";
        const idx_t num_ranges = has_filter ? vid_ranges.size() : 1;

        std::optional<GraphArTimingScope> readers_timer(std::in_place, GraphArPoint::CreateBaseReaders);
        if (gstate.column_ids.empty() ||
            gstate.column_ids.size() == 1 && gstate.column_ids[0] == COLUMN_IDENTIFIER_ROW_ID) {
            DUCKDB_GRAPHAR_LOG_DEBUG("Returning any column");
            local_projected_inds[0].emplace_back(0);
            gstate.base_readers[0].resize(num_ranges);
            auto counter = has_filter ? std::make_shared<graphar::SharedChunkCounter>() : nullptr;
            for (idx_t r = 0; r < num_ranges; ++r) {
                gstate.base_readers[0][r] = GetBaseReader(context, gstate, 0, filter_column, counter);
            }
            gstate.global_projected_inds[0].emplace_back(0);
        } else {
            DUCKDB_GRAPHAR_LOG_DEBUG("Returning specific columns");
            for (idx_t column_i = 0; column_i < gstate.column_ids.size(); ++column_i) {
                const auto& column_id = gstate.column_ids[column_i];
                const auto i = std::upper_bound(columns_pref_num.begin(), columns_pref_num.end(), column_id) -
                               columns_pref_num.begin() - 1;
                auto projected_ind = column_id - columns_pref_num[i];
                if (!bind_data.pg_for_id && i > 0) {
                    projected_ind += bind_data.id_columns_num;
                }
                local_projected_inds[i].emplace_back(projected_ind);
                gstate.global_projected_inds[i].emplace_back(column_i);
            }

            for (idx_t i = 0; i < prop_types_size; ++i) {
                if (local_projected_inds[i].empty()) {
                    continue;
                }
                gstate.base_readers[i].resize(num_ranges);
                auto counter = has_filter ? std::make_shared<graphar::SharedChunkCounter>() : nullptr;
                for (idx_t r = 0; r < num_ranges; ++r) {
                    gstate.base_readers[i][r] = GetBaseReader(context, gstate, i, filter_column, counter);
                }
            }
        }
        readers_timer.reset();

        DUCKDB_GRAPHAR_LOG_DEBUG("readers num: " + std::to_string(gstate.base_readers.size()));

        if (has_filter) {
            DUCKDB_GRAPHAR_LOG_TRACE("Filters found");
            GraphArTimingScope filter_timer(GraphArPoint::SetFilter);
            // The upper bound for a valid vid is the vertex count of the filtered
            // type, not the edge count. For edge tables pick the src/dst vertex type.
            const auto& prefix = bind_data.GetGraphInfo()->GetPrefix();
            int64_t vertex_num = 0;
            if (filter_column == GID_COLUMN_INTERNAL) {
                vertex_num = GetCountClass::GetCount(gstate.type_info, prefix);
            } else {
                auto edge_info = *std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&gstate.type_info);
                vertex_num =
                    (filter_column == SRC_GID_COLUMN)
                        ? GetCountClass::GetCount(gstate.graph_info->GetVertexInfo(edge_info->GetSrcType()), prefix)
                        : GetCountClass::GetCount(gstate.graph_info->GetVertexInfo(edge_info->GetDstType()), prefix);
            }
            graphar::IdType zero = 0;
            for (idx_t r = 0; r < num_ranges; ++r) {
                vid_ranges[r].first = std::max(zero, vid_ranges[r].first);
                vid_ranges[r].second = std::min(vertex_num, vid_ranges[r].second);
                if (vid_ranges[r].first >= vid_ranges[r].second) {
                    throw IOException("Invalid filter range: " + std::to_string(vid_ranges[r].first) + " > " +
                                      std::to_string(vid_ranges[r].second));
                }
            }
            for (idx_t ind = 0; ind < prop_types_size; ++ind) {
                if (gstate.base_readers[ind].empty() || IsNullPtr(gstate.base_readers[ind][0])) {
                    continue;
                }
                SetFilter(context, gstate, ind, vid_ranges, filter_column);
            }
        }

        gstate.local_projected_inds = std::move(local_projected_inds);

        DUCKDB_GRAPHAR_LOG_DEBUG("::Init Done");
    }

    static unique_ptr<LocalTableFunctionState> InitLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                         GlobalTableFunctionState* gstate_ptr) {
        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::LocalInit");
        auto& gstate = gstate_ptr->Cast<ReadBaseGlobalTableFunctionState>();
        GraphArStageScope stage(gstate.timings, GraphArPoint::InitLocal, context.client);
        auto lstate_ptr = make_uniq<ReadBaseLocalTableFunctionState>();
        InitLocalState(context, gstate, *lstate_ptr);
        return lstate_ptr;
    }

    //! Fills a new local state. Wrappers that use a derived state call this
    //! inside their own stage.init_local scope.
    static void InitLocalState(ExecutionContext& context, ReadBaseGlobalTableFunctionState& gstate,
                               ReadBaseLocalTableFunctionState& lstate) {
        {
            GraphArTimingScope connection_timer(GraphArPoint::CreateConnection);
            lstate.file_reader =
                std::make_shared<DuckParquetFileReader>(std::make_shared<Connection>(*context.client.db));
        }
        const auto prop_types_size = gstate.prop_types.size();
        lstate.cur_chunks.resize(prop_types_size);
        lstate.readers.resize(prop_types_size);

        GraphArTimingScope readers_timer(GraphArPoint::CreateReaders);
        for (idx_t i = 0; i < prop_types_size; ++i) {
            if (gstate.local_projected_inds[i].empty()) {
                continue;
            }
            lstate.readers[i] = std::move(GetReader(context.client, gstate, lstate, i, gstate.filter_column));
            SelectColumns(lstate.readers[i], gstate.local_projected_inds[i]);
        }
    }

    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
        DUCKDB_GRAPHAR_LOG_TRACE("ReadBase::Execute");

        ReadBaseGlobalTableFunctionState& gstate = input.global_state->Cast<ReadBaseGlobalTableFunctionState>();
        ReadBaseLocalTableFunctionState& lstate = input.local_state->Cast<ReadBaseLocalTableFunctionState>();
        GraphArStageScope stage(gstate.timings, GraphArPoint::Execute, context);

        DUCKDB_GRAPHAR_LOG_DEBUG("Chunk " + std::to_string(gstate.chunk_count) + ": Begin iteration");

        bool needs_new_file = false;
        for (auto& reader : lstate.readers) {
            if (IsNullPtr(reader)) continue;
            if (CheckIfNewFileNeeded(reader)) {
                needs_new_file = true;
            }
        }

        if (needs_new_file) {
            GraphArTimedLock guard(gstate.lock);
            for (auto& reader : lstate.readers) {
                if (IsNullPtr(reader)) continue;
                AcquirePathUnderLock(reader);
            }
        }

        idx_t num_rows = STANDARD_VECTOR_SIZE;
        for (auto& reader : lstate.readers) {
            if (IsNullPtr(reader)) continue;
            num_rows = std::min(num_rows, GetRowsNum(reader));
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("num rows final: " + std::to_string(num_rows));

        if (num_rows > 0) {
            bool chunk_id_set = false;
            for (idx_t i = 0; i < lstate.readers.size(); i++) {
                if (IsNullPtr(lstate.readers[i])) {
                    continue;
                }
                auto gc_result_final = GetChunk(lstate.readers[i], num_rows);
                lstate.cur_chunks[i] = std::move(gc_result_final.first);

                if (!chunk_id_set) {
                    lstate.cur_chunk_id = gc_result_final.second;
                    chunk_id_set = true;
                } else if (lstate.cur_chunk_id != gc_result_final.second) {
                    throw InternalException("Desynchronization error: Property Groups returned different chunk IDs!");
                }

                for (idx_t j = 0; j < lstate.cur_chunks[i]->ColumnCount(); j++) {
                    output.data[gstate.global_projected_inds[i][j]].Reference(lstate.cur_chunks[i]->data[j]);
                }
            }
        }

        output.SetChildCardinality(num_rows);
        gstate.total_rows += num_rows;
        DUCKDB_GRAPHAR_LOG_DEBUG("Size of chunk: " + std::to_string(num_rows) +
                                 " Total size: " + std::to_string(gstate.total_rows))
        gstate.chunk_count++;
    }

    template <typename ValidateFunc>
    static void PushdownComplexFilterImpl(ClientContext& context, ReadBindData& read_bind_data,
                                          vector<unique_ptr<Expression>>& filters, ValidateFunc validate_and_extract) {
        if (!read_bind_data.vid_ranges.empty()) {
            return;
        }
        VidFilterPushdownResult pushdown;
        {
            GraphArTimingScope extract_timer(GraphArPoint::ExtractVids);
            pushdown = ExtractVidFilterPushdown(context, filters, validate_and_extract);
        }
        if (pushdown.consumed) {
            read_bind_data.filter_column = pushdown.matched_column;
            int64_t vertex_num = 0;
            const auto& graph_info = read_bind_data.GetGraphInfo();
            if (read_bind_data.filter_column == GID_COLUMN_INTERNAL) {
                auto vertex_info = *std::get_if<std::shared_ptr<graphar::VertexInfo>>(&read_bind_data.type_info);
                vertex_num = GetCountClass::GetCount(read_bind_data.type_info, graph_info->GetPrefix());
            } else {
                auto edge_info = *std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&read_bind_data.type_info);
                vertex_num = (read_bind_data.filter_column == SRC_GID_COLUMN)
                                 ? GetCountClass::GetCount(graph_info->GetVertexInfo(edge_info->GetSrcType()),
                                                           graph_info->GetPrefix())
                                 : GetCountClass::GetCount(graph_info->GetVertexInfo(edge_info->GetDstType()),
                                                           graph_info->GetPrefix());
            }
            for (const auto& vid : pushdown.vids) {
                if (0 <= vid && vid < vertex_num) {
                    read_bind_data.vid_ranges.push_back({vid, vid + 1});
                }
            }
        }
    }

    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(ReadFinal::GetFunction()); }
    static TableFunction GetFunction() { return ReadFinal::GetFunction(); }
    static TableFunction GetScanFunction() { return ReadFinal::GetScanFunction(); }
    static OperatorPartitionData GetPartitionData(ClientContext& context, TableFunctionGetPartitionInput& input) {
        auto& lstate = input.local_state->Cast<ReadBaseLocalTableFunctionState>();
        return OperatorPartitionData(lstate.cur_chunk_id);
    }

    static std::string GetFunctionName() { return ReadFinal::GetFunctionName(); }
};
}  // namespace duckdb
