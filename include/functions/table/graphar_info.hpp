#pragma once

#include "utils/profile_metrics.hpp"

#include <duckdb/function/function_set.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <atomic>

namespace duckdb {

class GraphArVersionData : public GlobalTableFunctionState {
public:
    GraphArVersionData() = default;

    std::atomic<bool> finished{false};
    //! Timed points of init and execute; the function has no bind data.
    GraphArTimings timings;
};

class GraphArInfo : public TableFunction {
public:
    static unique_ptr<FunctionData> Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<GlobalTableFunctionState> Init(ClientContext& context, TableFunctionInitInput& input);
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static TableFunctionSet GetFunctions();
    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunctions()); }
};

}  // namespace duckdb
