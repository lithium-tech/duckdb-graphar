#include "functions/function_base.hpp"
#include "readers/edge_scan.hpp"

#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/main/profiler/metric_info.hpp>

#include <cstdio>

namespace GraphArMetrics {
namespace {

std::array<std::string, POINT_COUNT> MakeMetrics(const char* suffix) {
    std::array<std::string, POINT_COUNT> result;
    for (size_t i = 0; i < POINT_COUNT; i++) {
        result[i] = std::string("graphar.") + POINT_KEYS[i] + suffix;
    }
    return result;
}

}  // namespace

const std::string& TimeMetric(size_t point) {
    static const auto names = MakeMetrics("");
    return names[point];
}

const std::string& CountMetric(size_t point) {
    static const auto names = MakeMetrics(CALLS_SUFFIX);
    return names[point];
}

}  // namespace GraphArMetrics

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

void GraphArTimings::CopyFrom(const GraphArTimings& other) {
    for (size_t i = 0; i < cells.size(); i++) {
        cells[i].nanos.store(other.cells[i].nanos.load(std::memory_order_relaxed), std::memory_order_relaxed);
        cells[i].calls.store(other.cells[i].calls.load(std::memory_order_relaxed), std::memory_order_relaxed);
    }
    enabled.store(other.Enabled(), std::memory_order_relaxed);
    // The copy goes on where the original stopped, so nothing is reported twice.
    reported_nanos = other.reported_nanos;
    reported_calls = other.reported_calls;
}

void GraphArTimings::ReportTo(ClientContext& context) {
    std::lock_guard<std::mutex> guard(reporting);
    auto& profiler = QueryProfiler::Get(context);
    for (size_t i = 0; i < cells.size(); i++) {
        const auto calls = cells[i].calls.load(std::memory_order_relaxed);
        if (calls == reported_calls[i]) {
            continue;
        }
        const auto nanos = cells[i].nanos.load(std::memory_order_relaxed);
        profiler.AddToMetricCounter(GraphArMetrics::CountMetric(i), calls - reported_calls[i]);
        profiler.AddToMetricTiming(GraphArMetrics::TimeMetric(i), nanos - reported_nanos[i]);
        reported_calls[i] = calls;
        reported_nanos[i] = nanos;
    }
}

void GraphArGetMetrics(TableFunctionGetMetricsInput& input) {
    // Bind-time and run-time points live in different objects and are summed,
    // as the operator keeps only one value per key.
    GraphArTimingTotals totals;
    if (auto bind_data = dynamic_cast<const GraphArBindData*>(input.bind_data.get())) {
        bind_data->timings.AddTo(totals);
        bind_data->timings.ReportTo(input.context);
    }
    if (auto global_state = dynamic_cast<GraphArGlobalState*>(input.global_state.get())) {
        global_state->timings.AddTo(totals);
        global_state->timings.ReportTo(input.context);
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
    loader.RegisterMetric({GraphArMetrics::CATALOG_METRIC, "double",
                           "Time spent looking up entries of attached GraphAr graphs", "seconds"});
    for (size_t i = 0; i < GraphArMetrics::POINT_COUNT; i++) {
        const std::string key = GraphArMetrics::POINT_KEYS[i];
        loader.RegisterMetric({GraphArMetrics::TimeMetric(i), "double", "Time of the GraphAr point " + key, "seconds"});
        loader.RegisterMetric({GraphArMetrics::CountMetric(i), "uint64", "Calls of the GraphAr point " + key, "calls"});
    }
}

}  // namespace duckdb
