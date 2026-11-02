#pragma once

#include <duckdb/function/table_function.hpp>

#include "utils/profile_metrics.hpp"

#include <atomic>
#include <duckdb.hpp>

namespace duckdb {

class GraphArInfoBindData : public TableFunctionData {
public:
    GraphArTimings timings;
};

class GraphArVersionData : public GlobalTableFunctionState {
public:
    GraphArVersionData() = default;

    GraphArTimings timings;

    std::atomic<bool> finished{false};
};

class GraphArInfo : public TableFunction {
public:
    static unique_ptr<FunctionData> Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<GlobalTableFunctionState> Init(ClientContext& context, TableFunctionInitInput& input);
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static TableFunctionSet GetFunctions();
    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunctions()); }
    static std::string GetFunctionName() { return "graphar_info"; }
};

}  // namespace duckdb
