#include "functions/function_base.hpp"

namespace duckdb {

void GraphArGetMetrics(TableFunctionGetMetricsInput& input) {
    auto& metrics = input.operator_metrics;
    if (input.bind_data) {
        input.bind_data->Cast<GraphArBindData>().timings.WriteTo(metrics);
    }
    if (input.global_state) {
        auto &gstate = input.global_state->Cast<GraphArGlobalState>();
        gstate.timings.WriteTo(metrics);
        metrics.AddExtraInfo(GraphArMetrics::EXECUTE_COUNT_METRIC,
                             std::to_string(gstate.execute_count.load(std::memory_order_relaxed)));
        metrics.AddExtraInfo(GraphArMetrics::INIT_LOCAL_COUNT_METRIC,
                             std::to_string(gstate.init_local_count.load(std::memory_order_relaxed)));
    }
    if (input.local_state) {
        input.local_state->Cast<GraphArLocalState>().timings.WriteTo(metrics);
    }
}

}  // namespace duckdb