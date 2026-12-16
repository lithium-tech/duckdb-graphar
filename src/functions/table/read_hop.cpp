#include "functions/table/read_hop.hpp"

#include "readers/adjacency_scan.hpp"
#include "readers/scan_spec.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <algorithm>
#include <iterator>

namespace duckdb {
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> ReadHop::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<ReadHopBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);

    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                               vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<ReadHopBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByEdgePath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<ReadHopBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);

    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> ReadHop::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                             unique_ptr<ReadHopBindData> bind_data, vector<LogicalType>& return_types,
                                             vector<Identifier>& names) {
    HopBase::SetTwoHopBindData(input, *bind_data);

    ReadBase::SetBindData(bind_data->graph_info, bind_data->edge_info, *bind_data, GetFunctionName(),
                          {SRC_GID_COLUMN, DST_GID_COLUMN});

    names = StringsToIdentifiers(bind_data->GetFlattenPropNames());
    const auto& fpt = bind_data->GetFlattenPropTypes();
    std::transform(fpt.begin(), fpt.end(), std::back_inserter(return_types),
                   [](const auto& return_type) { return GraphArFunctions::graphArT2duckT(return_type); });

    return std::move(bind_data);
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------

void ReadHop::SetTableFunctionParamsCommon(TableFunction& fun) {
    fun.init_global = InitWrapper;
    fun.init_local = InitLocalWrapper;
    graphar_scan::HopScanGlobal::SetCommonParameters(fun);
    fun.filter_pushdown = false;
}

TableFunctionSet ReadHop::GetFunctions() {
    TableFunctionSet read_hop((Identifier(GetFunctionName())));

    // Graph-path overload: read_hop(path.yaml, src=..., dst=..., type=..., [vids|vid]).
    TableFunction read_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(read_hop_graph_path);
    read_hop.AddFunction(read_hop_graph_path);

    // Edge-path overload: read_hop(edgePath=edge.yaml, [vids|vid]).
    TableFunction read_hop_edge_path("", {}, Execute, BindEdgePath);
    SetEdgePathTableFunctionParams(read_hop_edge_path);
    read_hop.AddFunction(read_hop_edge_path);

    // Edge-path/catalog overload: read_hop(edge.yaml, [vids|vid]) or read_hop(table, catalog=..., [vids|vid]).
    TableFunction read_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(read_hop_edge_catalog);
    read_hop.AddFunction(read_hop_edge_catalog);

    return read_hop;
}

//-------------------------------------------------------------------
// Init
//-------------------------------------------------------------------
unique_ptr<GlobalTableFunctionState> ReadHop::InitWrapper(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<ReadHopBindData>();
    vector<LogicalType> types;
    for (const auto& type : bind.GetFlattenPropTypes()) types.push_back(GraphArFunctions::graphArT2duckT(type));
    GraphArInitScope init(context);
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        EmitScanEvent(context, bind);
    }
    auto state = make_uniq<graphar_scan::HopScanGlobal>(
        context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(), bind.Adjacency(), *bind.GetCounts(), bind.vids,
        bind.excluded_vids, types, bind.GetFlattenPropNames(), input.column_ids, vector<column_t>{}, nullptr);
    init.CopyTo(state->timings);
    return state;
}

unique_ptr<LocalTableFunctionState> ReadHop::InitLocalWrapper(ExecutionContext& context, TableFunctionInitInput&,
                                                              GlobalTableFunctionState* global) {
    auto& scan = global->Cast<graphar_scan::HopScanGlobal>();
    GraphArStageScope stage(scan.timings, GraphArPoint::InitLocal, context.client);
    return make_uniq<graphar_scan::GraphScanLocal>(context, scan);
}

void ReadHop::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& global = input.global_state->Cast<graphar_scan::HopScanGlobal>();
    GraphArStageScope stage(global.timings, GraphArPoint::Execute, context);
    global.Execute(context, input, output);
}

}  // namespace duckdb
