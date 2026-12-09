#pragma once

#include "functions/table/hop_base.hpp"
#include "utils/func.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <graphar/api/high_level_reader.h>
#include <graphar/graph_info.h>

namespace duckdb {
class TwoHopBindData final : public HopBaseBindData {
public:
    unique_ptr<FunctionData> Copy() const override {
        return make_uniq<TwoHopBindData>(*this);
    }
    bool Equals(const FunctionData& other_p) const override {
        const auto& other = other_p.Cast<TwoHopBindData>();
        return GetGraphInfo() == other.GetGraphInfo() && edge_info == other.edge_info &&
               vids == other.vids && direction_type == other.direction_type;
    }
};

class TwoHop {
public:
    static unique_ptr<FunctionData> BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> BindEdgePath(ClientContext& context, TableFunctionBindInput& input,
                                                 vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                    vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                               unique_ptr<TwoHopBindData> bind_data, vector<LogicalType>& return_types,
                                               vector<Identifier>& names);
    static unique_ptr<GlobalTableFunctionState> Init(ClientContext& context, TableFunctionInitInput& input);
    static unique_ptr<LocalTableFunctionState> InitLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                         GlobalTableFunctionState* gstate_ptr);
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);

    static TableFunctionSet GetFunctions();
    static void SetTableFunctionParamsCommon(TableFunction& fun) {
        fun.init_global = Init;
        fun.init_local = InitLocal;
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

    static std::string GetFunctionName() { return "two_hop"; }
};

}  // namespace duckdb
