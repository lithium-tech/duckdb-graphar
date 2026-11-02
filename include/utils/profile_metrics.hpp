#pragma once

#include <duckdb/function/table_function.hpp>
#include <duckdb/main/profiler/profiling_utils.hpp>

#include <chrono>

namespace GraphArMetrics {

enum class Phase { SetBindData, Bind, Init, InitLocal, Execute };

inline std::string PhaseToString(Phase phase) {
    switch (phase) {
        case Phase::SetBindData:
            return "stage.set_bind_data";
        case Phase::Bind:
            return "stage.bind";
        case Phase::Init:
            return "stage.init";
        case Phase::InitLocal:
            return "stage.init_local";
        case Phase::Execute:
            return "stage.execute";
        default:
            return "stage.unknown";
    }
}

// Extra-info key under which the total number of Execute invocations is
// reported by GraphArGetMetrics.
inline constexpr const char *EXECUTE_COUNT_METRIC = "execute_count";
// Extra-info key under which the total number of InitLocal invocations is
// reported by GraphArGetMetrics.
inline constexpr const char *INIT_LOCAL_COUNT_METRIC = "init_local_count";
}  // namespace GraphArMetrics

namespace duckdb {

struct GraphArTimings {
    unordered_map<GraphArMetrics::Phase, double> stage_timings;

    void Record(GraphArMetrics::Phase phase, double seconds) {
        if (seconds < 0) {
            seconds = 0;
        }
        stage_timings[phase] += seconds;
    }

    void WriteTo(OperatorMetrics& metrics) const {
        for (auto& [phase, value] : stage_timings) {
            metrics.AddExtraInfo(GraphArMetrics::PhaseToString(phase), std::to_string(value));
        }
    }
};

class GraphArTimingScope {
public:
    GraphArTimingScope(GraphArTimings& timings, GraphArMetrics::Phase phase)
        : timings(timings), phase(phase), start(std::chrono::steady_clock::now()) {}
    ~GraphArTimingScope() {
        auto end = std::chrono::steady_clock::now();
        timings.Record(phase, std::chrono::duration<double>(end - start).count());
    }

private:
    GraphArTimings& timings;
    GraphArMetrics::Phase phase;
    std::chrono::steady_clock::time_point start;
};

void GraphArGetMetrics(TableFunctionGetMetricsInput& input);

}  // namespace duckdb