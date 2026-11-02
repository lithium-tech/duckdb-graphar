#pragma once

#include "utils/profile_metrics.hpp"

#include <duckdb/function/table_function.hpp>

namespace duckdb {

struct GraphArBindData : public TableFunctionData {
    GraphArTimings timings;
};

struct GraphArGlobalState : public GlobalTableFunctionState {
    GraphArTimings timings;
};

struct GraphArLocalState : public LocalTableFunctionState {
    GraphArTimings timings;
};

}  // namespace duckdb