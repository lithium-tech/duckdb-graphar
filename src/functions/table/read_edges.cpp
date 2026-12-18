#include "functions/table/read_edges.hpp"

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
void ReadEdges::SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info,
                            std::shared_ptr<graphar::EdgeInfo> edge_info, ReadBindData& bind_data,
                            const GraphArCounts::EdgeTotals* totals) {
    ReadBase::SetBindData(std::move(graph_info), std::move(edge_info), bind_data, GetFunctionName(),
                          {SRC_GID_COLUMN, DST_GID_COLUMN}, totals);
}
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadEdges::Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names) {
    const auto file_path = StringValue::Get(input.inputs[0]);
    const std::string src_type = StringValue::Get(input.named_parameters.at("src"));
    const std::string dst_type = StringValue::Get(input.named_parameters.at("dst"));
    const std::string e_type = StringValue::Get(input.named_parameters.at("type"));

    auto bind_data = make_uniq<ReadBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    auto graph_info = LoadGraphInfo(file_path, context);

    auto edge_info = GetExactEdgeInfo(*graph_info, src_type, e_type, dst_type);
    if (!edge_info) {
        throw BinderException("Edges of this type are not found");
    }

    SetBindData(std::move(graph_info), std::move(edge_info), *bind_data);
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
unique_ptr<NodeStatistics> ReadEdges::Cardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bd = bind_data->Cast<ReadBindData>();
    GraphArStageScope stage(bd.timings, GraphArPoint::Cardinality, context);
    const auto& counts = bd.GetCounts();
    const auto count = counts->EdgeTotal(context);
    if (!count) return make_uniq<NodeStatistics>();
    // Only a completed physical layout establishes a cardinality bound.
    if (!counts->KnownTotalLayout()) return make_uniq<NodeStatistics>(*count);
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
    GraphArInitScope init(context);
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        EmitScanEvent(context, bind);
    }
    auto spec = graphar_scan::BuildEdgeScanSpec(context, *edge, input, bind.GetCounts()->KnownTotalLayout());
    auto global = make_uniq<graphar_scan::EdgeTableScanGlobal>(
        context, edge, bind.graph_info->GetPrefix(), types, bind.flatten_prop_names, bind.GetCounts(), std::move(spec));
    init.CopyTo(global->timings);
    return global;
}

unique_ptr<LocalTableFunctionState> ReadEdges::InitScanLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                             GlobalTableFunctionState* global) {
    auto& scan = global->Cast<graphar_scan::EdgeTableScanGlobal>();
    GraphArStageScope stage(scan.timings, GraphArPoint::InitLocal, context.client);
    return make_uniq<graphar_scan::GraphScanLocal>(context, scan);
}

void ReadEdges::ExecuteScan(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& global = input.global_state->Cast<graphar_scan::EdgeTableScanGlobal>();
    GraphArStageScope stage(global.timings, GraphArPoint::Execute, context);
    input.local_state->Cast<graphar_scan::GraphScanLocal>().Execute(context, global, input, output);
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
    read_edges.get_metrics = GraphArGetScanMetrics;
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
