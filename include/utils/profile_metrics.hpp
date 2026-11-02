#pragma once

#include <chrono>

#include <duckdb/function/table_function.hpp>
#include <duckdb/main/profiler/profiling_utils.hpp>

namespace GraphArMetrics {

enum class Phase { SetBindData, Bind, Init, InitLocal, Execute };

std::string PhaseToString(Phase phase) {
	switch (phase) {
	case Phase::SetBindData:
		return "set_bind_data";
	case Phase::Bind:
		return "bind";
	case Phase::Init:
		return "init";
	case Phase::InitLocal:
		return "init_local";
	case Phase::Execute:
		return "execute";
	default:
		return "unknown";
	}
}
} // namespace GraphArMetrics

namespace duckdb {


struct GraphArTimings {
	unordered_map<GraphArMetrics::Phase, double> stage_timings;

	void Record(GraphArMetrics::Phase phase, double seconds) {
		if (seconds < 0) {
			seconds = 0;
		}
		stage_timings[phase] += seconds;
	}

	void WriteTo(OperatorMetrics &metrics) const {
		for (auto &[phase, value] : stage_timings) {
			metrics.AddExtraInfo(GraphArMetrics::PhaseToString(phase), std::to_string(value));
		}
	}
};

class GraphArTimingScope {
public:
	GraphArTimingScope(GraphArTimings &timings, GraphArMetrics::Phase phase)
	    : timings(timings), phase(phase), start(std::chrono::steady_clock::now()) {
	}
	~GraphArTimingScope() {
		auto end = std::chrono::steady_clock::now();
		timings.Record(phase, std::chrono::duration<double>(end - start).count());
	}

private:
	GraphArTimings &timings;
	GraphArMetrics::Phase phase;
	std::chrono::steady_clock::time_point start;
};

void GraphArReadGetMetrics(TableFunctionGetMetricsInput &input);

} // namespace duckdb