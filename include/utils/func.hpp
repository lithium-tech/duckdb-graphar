#pragma once

#include <arrow/table.h>

#include <duckdb/common/types.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/function/table/arrow/arrow_duck_schema.hpp>

#include <graphar/types.h>

namespace duckdb {

const std::string GID_COLUMN_INTERNAL = "_graphArVertexIndex";
const std::string SRC_GID_COLUMN = "_graphArSrcIndex";
const std::string DST_GID_COLUMN = "_graphArDstIndex";
const std::vector<graphar::AdjListType> all_adj_list_types = {
    graphar::AdjListType::ordered_by_source, graphar::AdjListType::ordered_by_dest,
    graphar::AdjListType::unordered_by_source, graphar::AdjListType::unordered_by_dest};

struct GraphArFunctions {
    static LogicalType graphArT2duckT(const std::string& name);

    template <typename Info>
    static std::string GetNameFromInfo(const Info& info);
};

// Reuse the physical schema mapping across table slices.
void InitializeArrowTableSchema(const arrow::Table& table, ArrowTableSchema& schema, ClientContext& context);
void ConvertArrowTableToDataChunk(const arrow::Table& table, DataChunk& output, const std::vector<column_t>& column_ids,
                                  ClientContext& context, const ArrowTableSchema& schema);

}  // namespace duckdb
