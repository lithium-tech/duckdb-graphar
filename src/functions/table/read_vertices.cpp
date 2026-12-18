#include "functions/table/read_vertices.hpp"

#include "readers/edge_table_scan.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/storage/statistics/node_statistics.hpp>

#include <algorithm>
#include <iterator>
#include <optional>
#include <utility>

namespace duckdb {
//-------------------------------------------------------------------
// GetBindData
//-------------------------------------------------------------------
void ReadVertices::SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info,
                               std::shared_ptr<graphar::VertexInfo> vertex_info, ReadBindData& bind_data) {
    ReadBase::SetBindData(std::move(graph_info), std::move(vertex_info), bind_data, GetFunctionName(),
                          {GID_COLUMN_INTERNAL});
}
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadVertices::Bind(ClientContext& context, TableFunctionBindInput& input,
                                            vector<LogicalType>& return_types, vector<Identifier>& names) {
    const auto file_path = StringValue::Get(input.inputs[0]);
    const std::string v_type = StringValue::Get(input.named_parameters.at("type"));

    auto bind_data = make_uniq<ReadBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    auto graph_info = LoadGraphInfo(file_path, context);

    auto vertex_info = graph_info->GetVertexInfo(v_type);

    if (!vertex_info) {
        throw BinderException("No vertices of this type");
    }

    SetBindData(std::move(graph_info), std::move(vertex_info), *bind_data);
    bind_data->LoadStatistics();
    bind_data->SetTableName(file_path);

    names = StringsToIdentifiers(bind_data->flatten_prop_names);
    std::transform(bind_data->flatten_prop_types.begin(), bind_data->flatten_prop_types.end(),
                   std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });

    return bind_data;
}
//-------------------------------------------------------------------
// Cardinality
//-------------------------------------------------------------------
unique_ptr<NodeStatistics> ReadVertices::Cardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bd = bind_data->Cast<ReadBindData>();
    GraphArStageScope stage(bd.timings, GraphArPoint::Cardinality, context);
    auto count = bd.GetCounts()->VertexCount(context);
    return make_uniq<NodeStatistics>(count, count);
}
unique_ptr<GlobalTableFunctionState> ReadVertices::InitScan(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadBindData>();
    const auto& vertex = std::get<std::shared_ptr<graphar::VertexInfo>>(bind.type_info);
    vector<LogicalType> types;
    for (const auto& type : bind.flatten_prop_types) types.push_back(GraphArFunctions::graphArT2duckT(type));
    GraphArInitScope init(context);
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        EmitScanEvent(context, bind);
    }
    auto global = make_uniq<graphar_scan::VertexTableScanGlobal>(context, vertex, bind.graph_info->GetPrefix(), types,
                                                                 bind.flatten_prop_names, bind.GetCounts(),
                                                                 graphar_scan::BuildScanSpec(context, input, 1));
    init.CopyTo(global->timings);
    return global;
}

unique_ptr<LocalTableFunctionState> ReadVertices::InitScanLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                                GlobalTableFunctionState* global) {
    auto& scan = global->Cast<graphar_scan::VertexTableScanGlobal>();
    GraphArStageScope stage(scan.timings, GraphArPoint::InitLocal, context.client);
    return make_uniq<graphar_scan::GraphScanLocal>(context, scan);
}

void ReadVertices::ExecuteScan(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& global = input.global_state->Cast<graphar_scan::VertexTableScanGlobal>();
    GraphArStageScope stage(global.timings, GraphArPoint::Execute, context);
    input.local_state->Cast<graphar_scan::GraphScanLocal>().Execute(context, global, input, output);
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
    read_vertices.get_metrics = GraphArGetScanMetrics;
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
