#include "functions/function_base.hpp"
#include "readers/edge_scan.hpp"

#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/main/profiler/metric_info.hpp>

#include <cstdio>

namespace duckdb {

static std::string FormatSeconds(int64_t nanos) {
    char buffer[32];
    std::snprintf(buffer, sizeof(buffer), "%.6f", static_cast<double>(nanos) / 1e9);
    return buffer;
}

void GraphArTimingTotals::WriteTo(OperatorMetrics& metrics) const {
    for (size_t i = 0; i < GraphArMetrics::POINT_COUNT; i++) {
        if (calls[i] == 0) {
            continue;
        }
        const std::string key = GraphArMetrics::POINT_KEYS[i];
        metrics.AddExtraInfo(key, FormatSeconds(nanos[i]));
        metrics.AddExtraInfo(key + GraphArMetrics::CALLS_SUFFIX, std::to_string(calls[i]));
    }
}

void GraphArGetMetrics(TableFunctionGetMetricsInput& input) {
    // Bind-time and run-time points live in different objects and are summed,
    // as the operator keeps only one value per key.
    GraphArTimingTotals totals;
    if (auto bind_data = dynamic_cast<const GraphArBindData*>(input.bind_data.get())) {
        bind_data->timings.AddTo(totals);
    }
    if (auto global_state = dynamic_cast<const GraphArGlobalState*>(input.global_state.get())) {
        global_state->timings.AddTo(totals);
    }
    totals.WriteTo(input.operator_metrics);
}

void GraphArGetScanMetrics(TableFunctionGetMetricsInput& input) {
    if (input.local_state) {
        graphar_scan::GraphScanLocal::GetMetrics(input);
    }
    GraphArGetMetrics(input);
}

void GraphArRegisterMetrics(ExtensionLoader& loader) {
    loader.RegisterMetric({GraphArMetrics::ATTACH_METRIC, "double", "Time spent attaching a GraphAr graph", "seconds"});
    loader.RegisterMetric({GraphArMetrics::LOAD_TABLES_METRIC, "double",
                           "Time spent creating the tables of an attached GraphAr graph", "seconds"});
}

}  // namespace duckdb
