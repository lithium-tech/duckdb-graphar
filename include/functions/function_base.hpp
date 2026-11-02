#pragma once

#include "utils/profile_metrics.hpp"

#include <duckdb/function/table_function.hpp>

#include <atomic>

namespace duckdb {

struct GraphArBindData : public TableFunctionData {
    GraphArTimings timings;
};

struct GraphArGlobalState : public GlobalTableFunctionState {
    GraphArTimings timings;
    //! Total number of times the table function's Execute was invoked. Written
    //! from several worker threads in parallel, so it is atomic.
    std::atomic<idx_t> execute_count = 0;
    //! Total number of times the table function's InitLocal was invoked. Also
    //! written from several worker threads in parallel, so it is atomic.
    std::atomic<idx_t> init_local_count = 0;
};

struct GraphArLocalState : public LocalTableFunctionState {
    GraphArTimings timings;
};

}  // namespace duckdb