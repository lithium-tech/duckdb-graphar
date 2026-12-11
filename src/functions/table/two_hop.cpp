#include "functions/table/two_hop.hpp"

#include "functions/table/hop_base.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_schema_entry.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/global_log_manager.hpp"
#include "utils/profile_metrics.hpp"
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
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByGraphPath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                              vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::BindEdgePath");
    auto bind_data = make_uniq<TwoHopBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByEdgePath(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                 vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::BindEdgeCatalog");
    auto bind_data = make_uniq<TwoHopBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    HopBase::SetBindDataByEdgeTable(context, input, *bind_data);
    return FinishBind(context, input, std::move(bind_data), return_types, names);
}

unique_ptr<FunctionData> TwoHop::FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                            unique_ptr<TwoHopBindData> bind_data, vector<LogicalType>& return_types,
                                            vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::FinishBind");

    HopBase::SetBindDataVids(input, *bind_data);

    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(SRC_GID_COLUMN));
    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(DST_GID_COLUMN));
    bind_data->dst_column_idx = 1;

    return std::move(bind_data);
}
//-------------------------------------------------------------------
// Init
//-------------------------------------------------------------------
unique_ptr<GlobalTableFunctionState> TwoHop::Init(ClientContext& context, TableFunctionInitInput& input) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::Init");
    auto gstate_ptr = make_uniq<TwoHopGlobalTableFunctionState>();
    auto& gstate = *gstate_ptr;
    GraphArStageScope stage(gstate.timings, GraphArPoint::Init, context);

    auto bind_data = input.bind_data->Cast<TwoHopBindData>();
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        usage_analytics::EmitGraphOperationEvent(context, "two_hop", bind_data.GetTableName());
    }

    {
        GraphArTimingScope hop_timer(GraphArPoint::HopState);
        HopBase::SetGlobalState(bind_data, gstate);
    }

    gstate.edge_info_prefix = bind_data.GetGraphInfo()->GetPrefix();

    return gstate_ptr;
}
//-------------------------------------------------------------------
// InitLocal
//-------------------------------------------------------------------
unique_ptr<LocalTableFunctionState> TwoHop::InitLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                      GlobalTableFunctionState* gstate_ptr) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::LocalStateInit");

    TwoHopGlobalTableFunctionState& gstate = gstate_ptr->Cast<TwoHopGlobalTableFunctionState>();
    GraphArStageScope stage(gstate.timings, GraphArPoint::InitLocal, context.client);
    auto lstate_ptr = make_uniq<TwoHopLocalTableFunctionState>(gstate.edge_info, gstate.edge_info_prefix, context);
    auto& lstate = *lstate_ptr;

    GraphArTimingScope vertex_timer(GraphArPoint::NextVertex);
    lstate.MoveReader(gstate);

    return lstate_ptr;
}
//-------------------------------------------------------------------
// Execute
//-------------------------------------------------------------------
void TwoHop::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    DUCKDB_GRAPHAR_LOG_TRACE("TwoHop::Execute");

    auto& gstate = input.global_state->Cast<TwoHopGlobalTableFunctionState>();
    auto& lstate = input.local_state->Cast<TwoHopLocalTableFunctionState>();
    GraphArStageScope stage(gstate.timings, GraphArPoint::Execute, context);

    while (lstate.in_progress) {
        std::unique_ptr<DataChunk> data = std::move(lstate.reader->read());
        if (data != nullptr) {
            output.Reference(*data);
            if (lstate.cur_idx < gstate.next_hop_idx) {
                GraphArTimedLock guard(gstate.lock);
                GraphArTimingScope collect_timer(GraphArPoint::CollectDst);
                for (idx_t i = 0; i < data->size(); ++i) {
                    auto dst = data->GetValue(gstate.dst_column_idx, i).GetValue<int64_t>();
                    if (!gstate._vertexes.contains(dst)) {
                        gstate.vertexes.push(dst);
                        gstate._vertexes.insert(dst);
                    }
                }
            }
            return;
        }
        DUCKDB_GRAPHAR_LOG_DEBUG("Vertex finished " + std::to_string(lstate.reader->GetVertex()));
        GraphArTimingScope vertex_timer(GraphArPoint::NextVertex);
        lstate.MoveReader(gstate);
    }
    output.SetChildCardinality(0);
    DUCKDB_GRAPHAR_LOG_DEBUG("Empty Execute");
}
//-------------------------------------------------------------------
// GetFunction
//-------------------------------------------------------------------
TableFunctionSet TwoHop::GetFunctions() {
    TableFunctionSet two_hop((Identifier(GetFunctionName())));

    TableFunction two_hop_graph_path({}, Execute, BindGraphPath);
    SetGraphPathTableFunctionParams(two_hop_graph_path);
    two_hop.AddFunction(two_hop_graph_path);

    TableFunction two_hop_edge_path({}, Execute, BindEdgePath);
    SetEdgePathTableFunctionParams(two_hop_edge_path);
    two_hop.AddFunction(two_hop_edge_path);

    TableFunction two_hop_edge_catalog({}, Execute, BindEdgeCatalog);
    SetEdgeCatalogTableFunctionParams(two_hop_edge_catalog);
    two_hop.AddFunction(two_hop_edge_catalog);

    return two_hop;
}
}  // namespace duckdb