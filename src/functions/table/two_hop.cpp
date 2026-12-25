#include "functions/table/two_hop.hpp"

#include "readers/adjacency_scan.hpp"
#include "readers/scan_spec.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"

namespace duckdb {
//-------------------------------------------------------------------
// Bind
//-------------------------------------------------------------------
unique_ptr<FunctionData> TwoHop::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                               vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<TwoHopBindData>(context);
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                              vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<TwoHopBindData>(context);
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByEdgePath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                 vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<TwoHopBindData>(context);
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                            unique_ptr<TwoHopBindData> bind_data, vector<LogicalType>& return_types,
                                            vector<Identifier>& names) {
    HopBase::SetTwoHopBindData(context, input, *bind_data);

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
    const auto& bind = input.bind_data->Cast<TwoHopBindData>();
    GraphArInitScope init(context);
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        usage_analytics::EmitGraphOperationEvent(context, GetFunctionName(), [&] { return bind.GetTableName(); });
    }
    auto state = make_uniq<graphar_scan::HopScanGlobal>(
        context, bind.edge_info, bind.GetGraphInfo()->GetPrefix(), bind.Adjacency(), bind.GetCounts(), bind.GetVids(),
        bind.GetExcludedVids(), vector<LogicalType>{LogicalType::BIGINT, LogicalType::BIGINT},
        vector<std::string>{SRC_GID_COLUMN, DST_GID_COLUMN}, input.column_ids, vector<column_t>{}, nullptr, true);
    init.CopyTo(state->timings);
    return state;
}

unique_ptr<LocalTableFunctionState> TwoHop::InitLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                      GlobalTableFunctionState* global) {
    auto& scan = global->Cast<graphar_scan::HopScanGlobal>();
    GraphArStageScope stage(scan.timings, GraphArPoint::InitLocal, context.client);
    return make_uniq<graphar_scan::GraphScanLocal>(context, scan);
}

void TwoHop::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& global = input.global_state->Cast<graphar_scan::HopScanGlobal>();
    GraphArStageScope stage(global.timings, GraphArPoint::Execute, context);
    global.Execute(context, input, output);
}

void TwoHop::SetTableFunctionParamsCommon(TableFunction& fun) {
    fun.init_global = Init;
    fun.init_local = InitLocal;
    graphar_scan::HopScanGlobal::SetCommonParameters<TwoHopBindData>(fun);
}

//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet TwoHop::GetFunctions() {
    TableFunctionSet two_hop((Identifier(GetFunctionName())));

    TableFunction two_hop_graph_path("", {}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(two_hop_graph_path);
    two_hop.AddFunction(two_hop_graph_path);

    TableFunction two_hop_edge_path("", {}, Execute, BindEdgePath);
    SetEdgePathTableFunctionParams(two_hop_edge_path);
    two_hop.AddFunction(two_hop_edge_path);

    TableFunction two_hop_edge_catalog("", {}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(two_hop_edge_catalog);
    two_hop.AddFunction(two_hop_edge_catalog);

    return two_hop;
}
}  // namespace duckdb