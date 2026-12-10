#include "functions/table/read_edges.hpp"

#include "readers/edge_table_scan.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"

#include <arrow/c/bridge.h>

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/storage/statistics/node_statistics.hpp>

#include <graphar/api/arrow_reader.h>
#include <graphar/api/high_level_reader.h>
#include <graphar/arrow/chunk_reader.h>
#include <graphar/expression.h>
#include <graphar/fwd.h>

#include <set>

namespace duckdb {
//-------------------------------------------------------------------
// GetBindData
//-------------------------------------------------------------------
void ReadEdges::SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info,
                            std::shared_ptr<graphar::EdgeInfo> edge_info, unique_ptr<ReadBindData>& bind_data) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadEdges::SetBindData");
    if (edge_info->GetSrcChunkSize() <= 0 || edge_info->GetDstChunkSize() <= 0 || edge_info->GetChunkSize() <= 0) {
        throw BinderException("Invalid GraphAr chunk size");
    }
    ReadBase::SetBindData(graph_info, edge_info, bind_data, GetFunctionName(), {SRC_GID_COLUMN, DST_GID_COLUMN});
}
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadEdges::Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names) {
    bool time_logging = GraphArSettings::is_time_logging(context);

    ScopedTimer t("Bind");

    DUCKDB_GRAPHAR_LOG_TRACE("ReadEdges::Bind Parse parameters");

    const auto file_path = StringValue::Get(input.inputs[0]);
    const std::string src_type = StringValue::Get(input.named_parameters.at("src"));
    const std::string dst_type = StringValue::Get(input.named_parameters.at("dst"));
    const std::string e_type = StringValue::Get(input.named_parameters.at("type"));

    DUCKDB_GRAPHAR_LOG_DEBUG(src_type + "--" + e_type + "->" + dst_type + "\nLoad Graph Info and Edge Info");

    auto bind_data = make_uniq<ReadBindData>();
    DUCKDB_GRAPHAR_LOG_DEBUG("file path " + file_path);
    auto maybe_graph_info = graphar::GraphInfo::Load(file_path);
    if (maybe_graph_info.has_error()) {
        throw IOException("Failed to load graph info from path: %s", file_path);
    }
    auto graph_info = maybe_graph_info.value();

    auto edge_info = graph_info->GetEdgeInfo(src_type, e_type, dst_type);
    if (!edge_info) {
        throw BinderException("Edges of this type are not found");
    }

    DUCKDB_GRAPHAR_LOG_DEBUG("Fill bind data");

    SetBindData(graph_info, edge_info, bind_data);
    bind_data->SetTableName(file_path);

    names = StringsToIdentifiers(bind_data->flatten_prop_names);
    std::transform(bind_data->flatten_prop_types.begin(), bind_data->flatten_prop_types.end(),
                   std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });

    DUCKDB_GRAPHAR_LOG_DEBUG("Bind finish");
    if (time_logging) {
        t.print();
    }

    return bind_data;
}
//-------------------------------------------------------------------
// GetStatistics
//-------------------------------------------------------------------
unique_ptr<BaseStatistics> ReadEdges::GetStatistics(ClientContext& context, const FunctionData* bind_data,
                                                    column_t column_index) {
    return ReadBase<ReadEdges>::GetStatistics(context, bind_data, column_index);
}
//-------------------------------------------------------------------
// Cardinality
//-------------------------------------------------------------------
unique_ptr<NodeStatistics> ReadEdges::Cardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bd = bind_data->Cast<ReadBindData>();
    auto count = bd.GetCounts()->KnownOrSinglePartitionTotal();
    if (!count) return nullptr;
    return make_uniq<NodeStatistics>(*count, *count);
}
//-------------------------------------------------------------------
// Execution-time scan (also used by attached GraphAr edge tables)
//-------------------------------------------------------------------
unique_ptr<GlobalTableFunctionState> ReadEdges::InitScan(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadBindData>();
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(bind.type_info);
    vector<LogicalType> types;
    for (const auto& type : bind.flatten_prop_types) types.push_back(GraphArFunctions::graphArT2duckT(type));
    EmitScanEvent(context, bind);
    return make_uniq<graphar_scan::EdgeTableScanGlobal>(context, edge, bind.graph_info->GetPrefix(), types,
                                                        bind.flatten_prop_names, bind.GetCounts(),
                                                        graphar_scan::BuildEdgeScanSpec(*edge, input));
}

unique_ptr<LocalTableFunctionState> ReadEdges::InitScanLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                             GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::GraphScanLocal>(context, global->Cast<graphar_scan::EdgeTableScanGlobal>());
}

void ReadEdges::ExecuteScan(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::GraphScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::EdgeTableScanGlobal>(), input, output);
}

OperatorPartitionData ReadEdges::GetScanPartitionData(ClientContext&, TableFunctionGetPartitionInput& input) {
    return OperatorPartitionData(input.local_state->Cast<graphar_scan::GraphScanLocal>().TaskId());
}

static void InitFunction(TableFunction& read_edges) {
    read_edges.init_global = ReadEdges::InitScan;
    read_edges.init_local = ReadEdges::InitScanLocal;
    read_edges.filter_pushdown = true;
    read_edges.filter_prune = true;
    read_edges.projection_pushdown = true;
    read_edges.statistics = ReadEdges::GetStatistics;
    read_edges.cardinality = ReadEdges::Cardinality;
    read_edges.get_partition_data = ReadEdges::GetScanPartitionData;
    read_edges.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_edges.get_virtual_columns = graphar_scan::ScanVirtualColumns;
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunction ReadEdges::GetFunction() {
    TableFunction read_edges(Identifier(GetFunctionName()), {LogicalType::VARCHAR}, ExecuteScan, Bind);
    InitFunction(read_edges);

    read_edges.GetSignature().AddKeywordOnly("src", LogicalType::VARCHAR);
    read_edges.GetSignature().AddKeywordOnly("dst", LogicalType::VARCHAR);
    read_edges.GetSignature().AddKeywordOnly("type", LogicalType::VARCHAR);

    return read_edges;
}
//-------------------------------------------------------------------
// GetScanFunction
//-------------------------------------------------------------------
TableFunction ReadEdges::GetScanFunction() {
    TableFunction read_edges("", {}, ExecuteScan, Bind);
    InitFunction(read_edges);

    return read_edges;
}
}  // namespace duckdb
