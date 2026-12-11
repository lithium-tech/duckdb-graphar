#include "functions/table/graphar_info.hpp"

#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"

#include <cstdint>

namespace duckdb {

unique_ptr<FunctionData> GraphArInfo::Bind(ClientContext& context, TableFunctionBindInput& input,
                                           vector<LogicalType>& return_types, vector<Identifier>& names) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArInfo::Bind");

    auto bind_data = make_uniq<GraphArInfoBindData>();
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);

    names.emplace_back("extension_commit");
    return_types.emplace_back(GraphArFunctions::graphArT2duckT("string"));
    names.emplace_back("build_timestamp");
    return_types.emplace_back(GraphArFunctions::graphArT2duckT("timestamp_tz"));
    return std::move(bind_data);
}

unique_ptr<GlobalTableFunctionState> GraphArInfo::Init(ClientContext& context, TableFunctionInitInput& input) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArInfo::Init");

    auto data = make_uniq<GraphArVersionData>();
    GraphArStageScope stage(data->timings, GraphArPoint::Init, context);

    GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
    usage_analytics::EmitGraphOperationEvent(context, "graphar_info");
    return data;
}

void GraphArInfo::Execute(ClientContext& context, TableFunctionInput& data_p, DataChunk& output) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArInfo::Execute");

    auto& data = data_p.global_state->Cast<GraphArVersionData>();
    GraphArStageScope stage(data.timings, GraphArPoint::Execute, context);
    if (data.finished.exchange(true, std::memory_order_relaxed)) {
        return;
    }
    output.SetChildCardinality(1);

#ifdef EXTENSION_GIT_COMMIT_HASH
    output.data[0].SetValue(0, Value(EXTENSION_GIT_COMMIT_HASH));
#else
    output.data[0].SetValue(0, Value(GraphArFunctions::graphArT2duckT("string"));
#endif

#ifdef EXTENSION_BUILD_TIMESTAMP
    output.data[1].SetValue(0, Value(EXTENSION_BUILD_TIMESTAMP));
#else
    output.data[1].SetValue(0, Value(GraphArFunctions::graphArT2duckT("timestamp_tz")));
#endif
}

TableFunctionSet GraphArInfo::GetFunctions() {
    TableFunction information_f(Identifier(GetFunctionName()), {}, Execute, Bind, Init);
    information_f.get_metrics = GraphArGetMetrics;
    return TableFunctionSet(information_f);
}

}  // namespace duckdb
