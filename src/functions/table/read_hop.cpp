#include "functions/table/read_hop.hpp"

#include "readers/adjacency_scan.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"

#include <arrow/c/bridge.h>

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>

#include <graphar/api/arrow_reader.h>
#include <graphar/api/high_level_reader.h>
#include <graphar/arrow/chunk_reader.h>
#include <graphar/expression.h>
#include <graphar/fwd.h>

#include <iostream>

namespace duckdb {
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadHop::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHop::BindGraphPath");

    auto bind_data = make_uniq<ReadHopBindData>();

    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                               vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHop::BindEdgePath");

    auto bind_data = make_uniq<ReadHopBindData>();
    HopBase::SetBindDataByEdgePath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHop::BindEdgeCatalog");

    auto bind_data = make_uniq<ReadHopBindData>();

    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                             unique_ptr<ReadHopBindData> bind_data, vector<LogicalType>& return_types,
                                             vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("ReadHop::FinishBind");

    HopBase::SetTwoHopBindData(input, *bind_data);

    auto graph_info = bind_data->graph_info;
    auto edge_info = bind_data->edge_info;
    unique_ptr<ReadBindData> base_bind_data = std::move(bind_data);
    ReadBase::SetBindData(graph_info, edge_info, base_bind_data, GetFunctionName(),
                          {SRC_GID_COLUMN, DST_GID_COLUMN});
    bind_data.reset(static_cast<ReadHopBindData*>(base_bind_data.release()));

    names = StringsToIdentifiers(bind_data->GetFlattenPropNames());
    const auto& fpt = bind_data->GetFlattenPropTypes();
    std::transform(fpt.begin(), fpt.end(), std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });


    return std::move(bind_data);
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet ReadHop::GetFunctions() {
    TableFunctionSet read_hop((Identifier(GetFunctionName())));

    // Graph-path overload: read_hop(path.yaml, src=..., dst=..., type=..., [vids|vid]).
    TableFunction read_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(read_hop_graph_path);
    read_hop_graph_path.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_hop.AddFunction(read_hop_graph_path);

    // Edge-path overload: read_hop(edgePath=edge.yaml, [vids|vid]).
    TableFunction read_hop_edge_path("", {}, Execute, BindEdgePath);
    SetEdgePathTableFunctionParams(read_hop_edge_path);
    read_hop_edge_path.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_hop.AddFunction(read_hop_edge_path);

    // Edge-path/catalog overload: read_hop(edge.yaml, [vids|vid]) or read_hop(table, catalog=..., [vids|vid]).
    TableFunction read_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop_edge_catalog);
    read_hop_edge_catalog.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    read_hop.AddFunction(read_hop_edge_catalog);

    return read_hop;
}
//-------------------------------------------------------------------
// GetScanFunction
//-------------------------------------------------------------------
TableFunction ReadHop::GetScanFunction() {
    TableFunction read_hop("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop);
    read_hop.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    return read_hop;
}
//-------------------------------------------------------------------
// Init
//-------------------------------------------------------------------
unique_ptr<GlobalTableFunctionState> ReadHop::InitWrapper(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadHopBindData>();
    EmitScanEvent(context, bind);
    vector<LogicalType> types;
    for (const auto& type : bind.GetFlattenPropTypes()) types.push_back(GraphArFunctions::graphArT2duckT(type));
    return make_uniq<graphar_scan::HopScanGlobal>(context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(),
                                                  bind.Adjacency(), bind.vids, bind.excluded_vids, types,
                                                  bind.GetFlattenPropNames(), input.column_ids, vector<column_t>{}, nullptr);
}

unique_ptr<LocalTableFunctionState> ReadHop::InitLocalWrapper(ExecutionContext& context, TableFunctionInitInput&,
                                                              GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::HopScanLocal>(context, global->Cast<graphar_scan::HopScanGlobal>());
}

void ReadHop::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::HopScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::HopScanGlobal>(), input, output);
}

}  // namespace duckdb
