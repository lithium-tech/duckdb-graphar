#include "functions/table/read_base.hpp"
#include "utils/profile_metrics.hpp"

namespace duckdb {

void GraphArReadGetMetrics(TableFunctionGetMetricsInput &input) {
	auto &metrics = input.operator_metrics;
	if (input.bind_data) {
		input.bind_data->Cast<ReadBindData>().timings.WriteTo(metrics);
	}
	if (input.global_state) {
		input.global_state->Cast<ReadBaseGlobalTableFunctionState>().timings.WriteTo(metrics);
	}
}

} // namespace duckdb