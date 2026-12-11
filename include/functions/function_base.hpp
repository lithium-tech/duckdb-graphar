#pragma once

#include "utils/profile_metrics.hpp"

#include <duckdb/function/table_function.hpp>

namespace duckdb {

struct GraphArBindData : public TableFunctionData {
    //! Points timed while planning: Bind, filter pushdown, statistics,
    //! cardinality. Those callbacks get a const bind data.
    mutable GraphArTimings timings;
};

struct GraphArGlobalState : public GlobalTableFunctionState {
    //! Points timed while running: Init, InitLocal and Execute of every thread.
    GraphArTimings timings;
};

struct GraphArLocalState : public LocalTableFunctionState {};

}  // namespace duckdb
