#pragma once

#include "functions/table/read_base.hpp"

#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>

#include <graphar/graph_info.h>
#include <graphar/high-level/graph_reader.h>

#include <duckdb.hpp>

namespace duckdb {

struct ShortestPathBindData : public ReadBindData {
    ShortestPathBindData() : ReadBindData() {}

    std::string table_name;

    std::string GetTableName() const override { return table_name; }

    graphar::IdType start_id = 0;
    graphar::IdType end_id = 0;
    std::shared_ptr<graphar::EdgeInfo> edge_info;
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::shared_ptr<graphar::VertexInfo> vertex_info;
};

struct ShortestPathGlobalState : public GlobalTableFunctionState {
    ShortestPathGlobalState() : GlobalTableFunctionState() {}

    GraphArTimings timings;

    std::shared_ptr<graphar::EdgesCollection> forward_edges;
    std::shared_ptr<graphar::EdgesCollection> backward_edges;
    graphar::IdType start_id;
    graphar::IdType end_id;
    bool path_found;
    std::vector<graphar::IdType> path;
    idx_t current_step;
};

class ShortestPath {
public:
    // Graph-path overload: shortest_path(start, end, path.yaml, src=, type=, dst=).
    static unique_ptr<FunctionData> BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                  vector<LogicalType>& return_types, vector<Identifier>& names);
    // Catalog overload: shortest_path(start, end, table_name).
    static unique_ptr<FunctionData> BindCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                vector<LogicalType>& return_types, vector<Identifier>& names);

    static unique_ptr<GlobalTableFunctionState> InitGlobal(ClientContext& context, TableFunctionInitInput& input);

    static void Function(ClientContext& context, TableFunctionInput& data_p, DataChunk& output);

    static TableFunction GetFunction();
    static TableFunctionSet GetFunctions();

    static void Register(ExtensionLoader& loader);
    static std::string constexpr GetFunctionName() { return "shortest_path"; }
};

}  // namespace duckdb
