#include "functions/function_base.hpp"

namespace duckdb {

void GraphArGetMetrics(TableFunctionGetMetricsInput& input) {
    auto& metrics = input.operator_metrics;
    if (input.bind_data) {
        input.bind_data->Cast<GraphArBindData>().timings.WriteTo(metrics);
    }
    if (input.global_state) {
        input.global_state->Cast<GraphArGlobalState>().timings.WriteTo(metrics);
    }
    if (input.local_state) {
        input.local_state->Cast<GraphArLocalState>().timings.WriteTo(metrics);
    }
}

}  // namespace duckdb