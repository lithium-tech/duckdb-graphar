#pragma once

#include "readers/offset_reader.hpp"
#include "utils/global_log_manager.hpp"

#include <arrow/api.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/scalar.h>

#include <duckdb/common/identifier.hpp>
#include <duckdb/common/types.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table/arrow/arrow_type_info.hpp>
#include <duckdb/function/table/arrow/enum/arrow_type_info_type.hpp>
#include <duckdb/planner/extension_callback.hpp>

#include <graphar/api/arrow_reader.h>
#include <graphar/reader_util.h>
#include <graphar/types.h>

#include <iostream>
#include <math.h>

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
