#include "functions/table/read_vertices.hpp"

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
#include <graphar/filesystem.h>
#include <graphar/fwd.h>

#include <set>

namespace duckdb {
//-------------------------------------------------------------------
// GetBindData
//-------------------------------------------------------------------
void ReadVertices::SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info,
                               std::shared_ptr<graphar::VertexInfo> vertex_info, unique_ptr<ReadBindData>& bind_data) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadVertices::SetBindData");
    if (vertex_info->GetChunkSize() <= 0) throw BinderException("Invalid GraphAr chunk size");
    ReadBase::SetBindData(graph_info, vertex_info, bind_data, GetFunctionName(), {GID_COLUMN_INTERNAL});
}
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadVertices::Bind(ClientContext& context, TableFunctionBindInput& input,
                                            vector<LogicalType>& return_types, vector<Identifier>& names) {
    bool time_logging = GraphArSettings::is_time_logging(context);

    ScopedTimer t("Bind");

    DUCKDB_GRAPHAR_LOG_DEBUG("ReadVertices::Bind Parse parameters");

    const auto file_path = StringValue::Get(input.inputs[0]);
    const std::string v_type = StringValue::Get(input.named_parameters.at("type"));

    DUCKDB_GRAPHAR_LOG_DEBUG("Get type " + v_type + '\n' + "Load Graph Info and Vertex Info");

    auto bind_data = make_uniq<ReadBindData>();
    auto maybe_graph_info = graphar::GraphInfo::Load(file_path);
    if (maybe_graph_info.has_error()) {
        throw IOException("Failed to load graph info from path: %s", file_path);
    }
    auto graph_info = maybe_graph_info.value();

    auto vertex_info = graph_info->GetVertexInfo(v_type);

    if (!vertex_info) {
        throw BinderException("No vertices of this type");
    }

    DUCKDB_GRAPHAR_LOG_DEBUG("Fill bind data");

    SetBindData(graph_info, vertex_info, bind_data);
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
unique_ptr<BaseStatistics> ReadVertices::GetStatistics(ClientContext& context, const FunctionData* bind_data,
                                                       column_t column_index) {
    return ReadBase<ReadVertices>::GetStatistics(context, bind_data, column_index);
}
//-------------------------------------------------------------------
// Cardinality
//-------------------------------------------------------------------
unique_ptr<NodeStatistics> ReadVertices::Cardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bd = bind_data->Cast<ReadBindData>();
    auto count = bd.GetCounts()->VertexCount();
    return make_uniq<NodeStatistics>(count, count);
}
unique_ptr<GlobalTableFunctionState> ReadVertices::InitScan(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadBindData>();
    const auto& vertex = std::get<std::shared_ptr<graphar::VertexInfo>>(bind.type_info);
    vector<LogicalType> types;
    for (const auto& type : bind.flatten_prop_types) types.push_back(GraphArFunctions::graphArT2duckT(type));
    EmitScanEvent(context, bind);
    return make_uniq<graphar_scan::VertexTableScanGlobal>(context, vertex, bind.graph_info->GetPrefix(), types,
                                                          bind.flatten_prop_names, bind.GetCounts(),
                                                          graphar_scan::BuildScanSpec(input, 1));
}

unique_ptr<LocalTableFunctionState> ReadVertices::InitScanLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                                GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::GraphScanLocal>(context, global->Cast<graphar_scan::VertexTableScanGlobal>());
}

void ReadVertices::ExecuteScan(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::GraphScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::VertexTableScanGlobal>(), input, output);
}

OperatorPartitionData ReadVertices::GetScanPartitionData(ClientContext&, TableFunctionGetPartitionInput& input) {
    return OperatorPartitionData(input.local_state->Cast<graphar_scan::GraphScanLocal>().TaskId());
}

static void InitFunction(TableFunction& read_vertices) {
    read_vertices.init_global = ReadVertices::InitScan;
    read_vertices.init_local = ReadVertices::InitScanLocal;
    read_vertices.filter_pushdown = true;
    read_vertices.filter_prune = true;
    read_vertices.projection_pushdown = true;
    read_vertices.statistics = ReadVertices::GetStatistics;
    read_vertices.cardinality = ReadVertices::Cardinality;
    read_vertices.get_partition_data = ReadVertices::GetScanPartitionData;
    read_vertices.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_vertices.get_virtual_columns = graphar_scan::ScanVirtualColumns;
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunction ReadVertices::GetFunction() {
    TableFunction read_vertices(Identifier(GetFunctionName()), {LogicalType::VARCHAR}, ExecuteScan, Bind);
    InitFunction(read_vertices);

    read_vertices.GetSignature().AddKeywordOnly("type", LogicalType::VARCHAR);

    return read_vertices;
}
//-------------------------------------------------------------------
// GetScanFunction
//-------------------------------------------------------------------
TableFunction ReadVertices::GetScanFunction() {
    TableFunction read_vertices("", {}, ExecuteScan, Bind);
    InitFunction(read_vertices);

    return read_vertices;
}
}  // namespace duckdb