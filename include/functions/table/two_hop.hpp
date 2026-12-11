#pragma once

#include "functions/table/hop_base.hpp"
#include "readers/low_edge_reader.hpp"
#include "utils/func.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <graphar/api/high_level_reader.h>
#include <graphar/graph_info.h>

namespace duckdb {
class TwoHopBindData final : public HopBaseBindData {
    friend class TwoHop;
};

class TwoHopGlobalTableFunctionState : public HopBaseGlobalTableFunctionState {
private:
    std::string edge_info_prefix;

    friend class TwoHop;
};

class TwoHopLocalTableFunctionState : public GraphArLocalState {
public:
    TwoHopLocalTableFunctionState(const std::shared_ptr<graphar::EdgeInfo> edge_info,
                                  const std::string& edge_info_prefix, ExecutionContext& context) {
        DUCKDB_GRAPHAR_LOG_TRACE("TwoHopLocalTableFunctionState");
        {
            GraphArTimingScope readers_timer(GraphArPoint::CreateReaders);
            reader =
                make_uniq<LowEdgeReaderByVertex>(edge_info, edge_info_prefix, graphar::AdjListType::ordered_by_source);
        }
        GraphArTimingScope connection_timer(GraphArPoint::CreateConnection);
        reader->conn = make_uniq<Connection>(*context.client.db);
    }

    void MoveReader(TwoHopGlobalTableFunctionState& gstate) {
        DUCKDB_GRAPHAR_LOG_TRACE("TwoHopLocalTableFunctionState::MoveReader");
        GraphArTimedLock lock(gstate.lock);

        DUCKDB_GRAPHAR_LOG_DEBUG(
            "TwoHopLocalTableFunctionState::MoveReader - vertexes size=" + std::to_string(gstate.vertexes.size()) +
            " cur_idx=" + std::to_string(cur_idx) + " gstate.cur_idx=" + std::to_string(gstate.cur_idx) +
            " next_hop_idx=" + std::to_string(gstate.next_hop_idx));

        if (!gstate.vertexes.empty()) {
            cur_idx = gstate.cur_idx++;
            auto vid = gstate.vertexes.front();
            DUCKDB_GRAPHAR_LOG_DEBUG("TwoHopLocalTableFunctionState::MoveReader - processing vid=" +
                                     std::to_string(vid));
            reader->SetVertex(vid);
            gstate.vertexes.pop();
            in_progress = true;
        } else {
            DUCKDB_GRAPHAR_LOG_DEBUG("TwoHopLocalTableFunctionState::MoveReader - no more vertexes, finishing");
            in_progress = false;
        }
    }

    std::unique_ptr<LowEdgeReaderByVertex> reader;
    bool in_progress = false;
    size_t cur_idx = 0;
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
        fun.get_metrics = GraphArGetMetrics;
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
