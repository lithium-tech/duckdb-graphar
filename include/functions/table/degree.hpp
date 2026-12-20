#pragma once

#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

namespace duckdb {

struct Degree {
    static unique_ptr<FunctionData> Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<GlobalTableFunctionState> InitGlobal(ClientContext& context, TableFunctionInitInput& input);
    static unique_ptr<LocalTableFunctionState> InitLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                         GlobalTableFunctionState* global);
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static void Register(ExtensionLoader& loader);
    static TableFunction GetFunction();
};

}  // namespace duckdb
