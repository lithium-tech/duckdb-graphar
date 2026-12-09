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

class ReadHopFilteredBindData : public HopBaseBindData {
public:
    // Original arguments are needed to rebind the serialized plan.
    vector<Value> bind_inputs;
    named_argument_map_t bind_named_parameters;
    vector<column_t> predicate_columns;
    unique_ptr<Expression> predicate;

    bool HasExplicitFilter() const {
        const auto it = bind_named_parameters.find("edge_filter");
        return it != bind_named_parameters.end() && !it->second.IsNull();
    }

    unique_ptr<FunctionData> Copy() const override;
    bool Equals(const FunctionData& other) const override;
};

class ReadHopFiltered : public ReadBase<ReadHopFiltered> {
public:
    static unique_ptr<FunctionData> BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> BindEdgeCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                    vector<LogicalType>& return_types, vector<Identifier>& names);
    static unique_ptr<FunctionData> FinishBind(ClientContext& context, TableFunctionBindInput& input,
                                               unique_ptr<ReadHopFilteredBindData> bind_data,
                                               vector<LogicalType>& return_types, vector<Identifier>& names);

    static void PushdownComplexFilter(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
                                      vector<unique_ptr<Expression>>& filters);

    static void Serialize(Serializer& serializer, optional_ptr<FunctionData> bind_data,
                          const BoundTableFunction& function);
    static unique_ptr<FunctionData> Deserialize(Deserializer& deserializer, BoundTableFunction& function);

    static TableFunctionSet GetFunctions();
    static TableFunction GetScanFunction();
    static void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static unique_ptr<GlobalTableFunctionState> InitWrapper(ClientContext& context, TableFunctionInitInput& input);
    static unique_ptr<LocalTableFunctionState> InitLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                         GlobalTableFunctionState* gstate_ptr);
    static void SetTableFunctionParamsCommon(TableFunction& fun) {
        fun.init_global = InitWrapper;
        fun.init_local = InitLocal;
        fun.filter_pushdown = false;
        fun.projection_pushdown = true;
        fun.pushdown_complex_filter = PushdownComplexFilter;
        fun.GetSignature().AddKeywordOnly("edge_filter", LogicalType::VARCHAR, Value());
        fun.SetSerializeCallback(Serialize);
        fun.SetDeserializeCallback(Deserialize);
    }
    static void SetGraphPathTableFunctionParams(TableFunction& fun) {
        HopBase::SetGraphPathFunctionParams(fun);
        SetTableFunctionParamsCommon(fun);
    }
    static void SetEdgePathTableFunctionParams(TableFunction& fun) {
        HopBase::SetEdgePathFunctionParams(fun);
        SetTableFunctionParamsCommon(fun);
    }
    static void SetEdgeCatalogTableFunctionParams(TableFunction& fun) {
        HopBase::SetEdgeCatalogFunctionParams(fun);
        SetTableFunctionParamsCommon(fun);
    }
    static void Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunctions()); }

    static std::string GetFunctionName() { return "read_hop_filtered"; }
};
}  // namespace duckdb
