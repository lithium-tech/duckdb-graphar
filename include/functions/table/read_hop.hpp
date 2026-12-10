#pragma once

#include "functions/table/hop_base.hpp"
#include "functions/table/read_base.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow/arrow_duck_schema.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <graphar/api/high_level_reader.h>
#include <graphar/arrow/chunk_reader.h>
#include <graphar/graph_info.h>

#include <cassert>
#include <cxxabi.h>

namespace duckdb {

class ReadHopBindData final : public HopBaseBindData {
public:
    unique_ptr<FunctionData> Copy() const override { return make_uniq<ReadHopBindData>(*this); }
    bool Equals(const FunctionData& other) const override { return SameTraversal(other.Cast<ReadHopBindData>()); }
};

class ReadHop : public ReadBase<ReadHop> {
public:
    static unique_ptr<FunctionData> BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                                 vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                    vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                               unique_ptr<ReadHopBindData> bind_data, vector<LogicalType>& return_types,
                                               vector<Identifier>& names);
    static TableFunctionSet GetFunctions();
    static TableFunction GetScanFunction();
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static unique_ptr<GlobalTableFunctionState> InitWrapper(ClientContext& context, TableFunctionInitInput& input);
    static unique_ptr<LocalTableFunctionState> InitLocalWrapper(ExecutionContext& context,
                                                                TableFunctionInitInput& input,
                                                                GlobalTableFunctionState* gstate_ptr);

    static void SetTableFunctionParamsCommon(TableFunction& fun) {
        fun.init_global = InitWrapper;
        fun.init_local = InitLocalWrapper;
        fun.filter_pushdown = false;
        fun.projection_pushdown = true;
    }
    static void SetGraphPathTableFunctionParams(TableFunction& fun) {
        SetTableFunctionParamsCommon(fun);
        HopBase::SetGraphPathFunctionParams(fun);
    }
    static void SetEdgePathTableFunctionParams(TableFunction& fun) {
        SetTableFunctionParamsCommon(fun);
        HopBase::SetEdgePathFunctionParams(fun);
    }
    static void SetEdgeCatalogTableFunctionParams(TableFunction& fun) {
        SetTableFunctionParamsCommon(fun);
        HopBase::SetEdgeCatalogFunctionParams(fun);
    }
    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunctions()); }

    static std::string GetFunctionName() { return "read_hop"; }
};
}  // namespace duckdb
