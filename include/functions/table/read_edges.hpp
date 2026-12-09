#pragma once

#include "functions/table/read_base.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/function/table/arrow/arrow_duck_schema.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <graphar/api/high_level_reader.h>
#include <graphar/arrow/chunk_reader.h>
#include <graphar/graph_info.h>

#include <cassert>

namespace duckdb {
class ReadEdges : public ReadBase<ReadEdges> {
public:
    static void SetBindData(std::shared_ptr<graphar::GraphInfo> graph_info,
                            std::shared_ptr<graphar::EdgeInfo> edge_info, unique_ptr<ReadBindData>& bind_data);
    static unique_ptr<FunctionData> Bind(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& return_types, vector<Identifier>& names);

    static BaseReaderPtr GetBaseReader(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate, idx_t ind,
                                       const std::string& filter_column,
                                       std::shared_ptr<graphar::SharedChunkCounter> counter = nullptr);
    static void SetFilter(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate, idx_t ind,
                          const vector<std::pair<int64_t, int64_t>>& vid_ranges, const std::string& filter_column);
    static ReaderPtr GetReader(ClientContext& context, ReadBaseGlobalTableFunctionState& gstate,
                               ReadBaseLocalTableFunctionState& lstate, idx_t ind, const std::string& filter_column);

    static unique_ptr<BaseStatistics> GetStatistics(ClientContext& context, const FunctionData* bind_data,
                                                    column_t column_index);
    static unique_ptr<NodeStatistics> Cardinality(ClientContext& context, const FunctionData* bind_data);

    static unique_ptr<GlobalTableFunctionState> InitScan(ClientContext& context, TableFunctionInitInput& input);
    static unique_ptr<LocalTableFunctionState> InitScanLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                             GlobalTableFunctionState* global);
    static void ExecuteScan(ClientContext& context, TableFunctionInput& input, DataChunk& output);
    static OperatorPartitionData GetScanPartitionData(ClientContext& context, TableFunctionGetPartitionInput& input);

    static TableFunction GetFunction();
    static TableFunction GetScanFunction();

    static std::string GetFunctionName() { return "read_edges"; }
};
}  // namespace duckdb
