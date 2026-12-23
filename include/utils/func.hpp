#pragma once

#include <arrow/table.h>

#include <duckdb/common/types.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/function/table/arrow/arrow_duck_schema.hpp>

#include <graphar/graph_info.h>
#include <graphar/types.h>

#include <array>

namespace duckdb {

const std::string GID_COLUMN_INTERNAL = "_graphArVertexIndex";
const std::string SRC_GID_COLUMN = "_graphArSrcIndex";
const std::string DST_GID_COLUMN = "_graphArDstIndex";
inline constexpr std::array all_adj_list_types = {
    graphar::AdjListType::ordered_by_source, graphar::AdjListType::ordered_by_dest,
    graphar::AdjListType::unordered_by_source, graphar::AdjListType::unordered_by_dest};

struct GraphArFunctions {
    static LogicalType graphArT2duckT(const std::string& name);
};

std::shared_ptr<graphar::EdgeInfo> GetExactEdgeInfo(const graphar::GraphInfo& graph, const std::string& src,
                                                    const std::string& type, const std::string& dst);
std::string GetEdgeTableName(const graphar::EdgeInfo& edge);

// Reuse the physical schema mapping across table slices.
void InitializeArrowTableSchema(const arrow::Table& table, ArrowTableSchema& schema, ClientContext& context);
// Convert the requested leading columns of an already projected table.
void ConvertArrowTableToDataChunk(const arrow::Table& table, DataChunk& output, idx_t column_count,
                                  ClientContext& context, const ArrowTableSchema& schema);

//! Loads the graph info YAML (and the vertex/edge YAMLs it points to), timed as
//! bind.load_graph_info. Throws IOException on failure.
std::shared_ptr<graphar::GraphInfo> LoadGraphInfo(const std::string& path, ClientContext& context);

}  // namespace duckdb
