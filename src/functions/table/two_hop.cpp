#include "functions/table/two_hop.hpp"

#include "functions/table/hop_base.hpp"
#include "readers/adjacency_scan.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"
#include "utils/pua_init.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/common/vector_size.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>

#include <graphar/api/high_level_reader.h>
#include <graphar/graph_info.h>

#include <iostream>

namespace duckdb {
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> TwoHop::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                               vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::BindGraphPath");

    auto bind_data = make_uniq<TwoHopBindData>();
    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                              vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::BindEdgePath");

    auto bind_data = make_uniq<TwoHopBindData>();
    HopBase::SetBindDataByEdgePath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                 vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::BindEdgeCatalog");

    auto bind_data = make_uniq<TwoHopBindData>();
    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                            unique_ptr<TwoHopBindData> bind_data, vector<LogicalType>& return_types,
                                            vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::FinishBind");

    HopBase::SetTwoHopBindData(input, *bind_data);

    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(SRC_GID_COLUMN));
    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(DST_GID_COLUMN));

    return std::move(bind_data);
}
//-------------------------------------------------------------------
// Init
//-------------------------------------------------------------------
unique_ptr<GlobalTableFunctionState> TwoHop::Init(ClientContext& context, TableFunctionInitInput& input) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::Init");

    const auto& bind = input.bind_data->Cast<TwoHopBindData>();
    usage_analytics::EmitGraphOperationEvent(context, GetFunctionName(), bind.GetTableName());
    return make_uniq<graphar_scan::HopScanGlobal>(context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(),
                                                  bind.Adjacency(), bind.vids, bind.excluded_vids,
                                                  vector<LogicalType>{LogicalType::BIGINT, LogicalType::BIGINT},
                                                  vector<std::string>{SRC_GID_COLUMN, DST_GID_COLUMN}, input.column_ids,
                                                  vector<column_t>{}, nullptr, true);
}

unique_ptr<LocalTableFunctionState> TwoHop::InitLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                      GlobalTableFunctionState* global) {
    return make_uniq<graphar_scan::HopScanLocal>(context, global->Cast<graphar_scan::HopScanGlobal>());
}

void TwoHop::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    input.local_state->Cast<graphar_scan::HopScanLocal>().Execute(
        context, input.global_state->Cast<graphar_scan::HopScanGlobal>(), input, output);
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet TwoHop::GetFunctions() {
    TableFunctionSet two_hop((Identifier(GetFunctionName())));

    TableFunction two_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(two_hop_graph_path);
    two_hop_graph_path.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    two_hop.AddFunction(two_hop_graph_path);

    TableFunction two_hop_edge_path("", {}, Execute, BindEdgePath);
    SetEdgePathTableFunctionParams(two_hop_edge_path);
    two_hop_edge_path.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    two_hop.AddFunction(two_hop_edge_path);

    TableFunction two_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(two_hop_edge_catalog);
    two_hop_edge_catalog.get_metrics = graphar_scan::GraphScanLocal::GetMetrics;
    two_hop.AddFunction(two_hop_edge_catalog);

    return two_hop;
}
}  // namespace duckdb