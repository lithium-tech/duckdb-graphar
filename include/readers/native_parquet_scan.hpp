#pragma once

#include "readers/adjacency_ranges.hpp"

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/function/partition_stats.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/profiler/profiling_node.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/table_filter_set.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/storage_index.hpp>

#include <algorithm>
#include <memory>
#include <optional>

namespace duckdb::graphar_scan {

// The registered single-file function is also the reader used by read_parquet.
inline shared_ptr<const TableFunction> ParquetFunction(ClientContext& context) {
    const QualifiedName name("system", "main", "read_single_parquet_file");
    auto entry = Catalog::GetEntry<TableFunctionCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
    if (!entry) {
        Catalog::TryAutoLoad(context, "parquet");
        entry = Catalog::GetEntry<TableFunctionCatalogEntry>(context, name, OnEntryNotFound::THROW_EXCEPTION);
    }
    return entry->functions.functions.front();
}

class NativeParquetFile {
public:
    NativeParquetFile(ClientContext& context, const shared_ptr<const TableFunction>& definition,
                      const std::string& path, const std::vector<std::string>& projected_names)
        : function(definition) {
        vector<Value> inputs{Value(path)};
        named_argument_map_t named;
        vector<LogicalType> input_types, file_types;
        vector<Identifier> input_names, file_names;
        TableFunctionRef ref;
        function.SetCallArguments(inputs, named);
        TableFunctionBindInput input(inputs, named, input_types, input_names, nullptr, nullptr, function, ref);
        bind_data = function.GetBindCallback()(context, input, file_types, file_names);
        for (const auto& name : projected_names) {
            auto it = std::find(file_names.begin(), file_names.end(), Identifier(name));
            if (it == file_names.end()) throw IOException("GraphAr column '%s' is absent from %s", name, path);
            auto index = static_cast<column_t>(it - file_names.begin());
            columns.push_back(index);
            types.push_back(file_types[index]);
        }
        for (const auto& entry : function.get_virtual_columns(context, nullptr)) {
            if (entry.second.name == "file_row_number") row_number = entry.first;
            if (entry.second.name == "file_row_group_number") row_group_number = entry.first;
        }
        if (row_number == COLUMN_IDENTIFIER_ROW_ID || row_group_number == COLUMN_IDENTIFIER_ROW_ID) {
            throw NotImplementedException("DuckDB Parquet reader does not expose physical row and row-group numbers");
        }
        GetPartitionStatsInput stats_input(function, bind_data.get());
        partition_stats = function.get_partition_stats(context, stats_input);
        for (const auto& part : partition_stats) {
            // Some files do not expose exact partition statistics.
            if (!part.row_start.IsValid() || part.count_type != CountType::COUNT_EXACT) {
                row_groups.clear();
                break;
            }
            const auto start = static_cast<int64_t>(part.row_start.GetIndex());
            row_groups.emplace_back(start, start + static_cast<int64_t>(part.count));
        }
    }

    bool PruneRanges(ClientContext& context, idx_t projection, const LogicalType& logical_type,
                     const ExpressionFilter& filter, std::vector<RowRange>& ranges,
                     std::vector<RowRange>& windows) const {
        // Parquet min/max alone do not describe NaN or a conversion to another logical type.
        const auto& type = types[projection];
        if (row_groups.empty() || type != logical_type || type.IsNested() ||
            type.InternalType() == PhysicalType::FLOAT || type.InternalType() == PhysicalType::DOUBLE)
            return false;
        if (filter.expr->IsVolatile() || filter.expr->CanThrow()) return false;
        const auto selected = IntersectingRowGroups(ranges, row_groups);
        std::vector<RowRange> kept;
        bool rejected = false;
        for (auto index : selected) {
            const auto& part = partition_stats[index];
            auto stats = part.partition_row_group
                             ? part.partition_row_group->GetColumnStatistics(StorageIndex(columns[projection]))
                             : nullptr;
            if (stats && stats->GetType() == type) {
                const auto check = filter.CheckStatistics(context, *stats);
                if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
                    check == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
                    rejected = true;
                    continue;
                }
            }
            const auto& group = row_groups[index];
            if (!kept.empty() && kept.back().second == group.first)
                kept.back().second = group.second;
            else
                kept.push_back(group);
        }
        if (!rejected) return false;
        ranges = IntersectRanges(ranges, kept);
        windows = IntersectRanges(windows, kept);
        return true;
    }

    BoundTableFunction function;
    unique_ptr<FunctionData> bind_data;
    vector<column_t> columns;
    vector<LogicalType> types;
    std::vector<RowRange> row_groups;
    vector<PartitionStatistics> partition_stats;
    column_t row_number = COLUMN_IDENTIFIER_ROW_ID;
    column_t row_group_number = COLUMN_IDENTIFIER_ROW_ID;
};

class NativeParquetCursor {
public:
    NativeParquetCursor(ExecutionContext& execution, std::shared_ptr<NativeParquetFile> file,
                        const std::vector<RowRange>& windows, int64_t start)
        : file(std::move(file)), types(this->file->types) {
        auto& context = execution.client;
        auto columns = this->file->columns;
        columns.push_back(this->file->row_number);
        types.push_back(LogicalType::BIGINT);
        TableFilterSet filters;
        vector<MultiFileGlobalIndex> filter_indices;
        const auto groups = IntersectingRowGroups(windows, this->file->row_groups, start);
        const auto row_index = ProjectionIndex(this->file->columns.size());
        if (start > 0) {
            filters.PushFilter(row_index, ExpressionFilter::CreateComparisonFilter(
                                              ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(start)));
        }
        if (this->file->row_groups.empty() || windows.back().second < this->file->row_groups.back().second) {
            filters.PushFilter(row_index, ExpressionFilter::CreateComparisonFilter(
                                              ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(windows.back().second)));
        }
        if (filters.HasFilter(row_index)) filter_indices.emplace_back(row_index.GetIndex());
        if (!groups.empty() && groups.size() < this->file->row_groups.size()) {
            const auto index = columns.size();
            columns.push_back(this->file->row_group_number);
            types.push_back(LogicalType::UBIGINT);
            vector<Value> values;
            for (auto group : groups) values.push_back(Value::UBIGINT(group));
            auto expression = ExpressionFilter::CreateInExpression(
                make_uniq<BoundReferenceExpression>(LogicalType::UBIGINT, 0), std::move(values));
            filters.PushFilter(ProjectionIndex(index), make_uniq<ExpressionFilter>(std::move(expression)));
            filter_indices.emplace_back(index);
        }
        if (!this->file->row_groups.empty()) planned_groups = groups.size();
        TableFunctionInitInput init(this->file->bind_data.get(), std::move(columns), {},
                                    filter_indices.empty() ? nullptr : &filters);
        TableFunctionFileInitInput file_input;
        file_input.filter_global_indices = &filter_indices;
        init.multi_file_input = &file_input;
        global = this->file->function.init_global(context, init);
        local = this->file->function.init_local(execution, init, global.get());
    }

    void Fetch(ClientContext& context, DataChunk& output) {
        output.Reset();
        TableFunctionInput input(file->bind_data.get(), local.get(), global.get());
        input.results_execution_mode = AsyncResultsExecutionMode::SYNCHRONOUS;
        file->function.function(context, input, output);
    }

    void GetMetrics(ClientContext& context, OperatorMetrics& metrics) {
        OperatorMetrics native_metrics;
        TableFunctionGetMetricsInput input(context, file->bind_data.get(), local.get(), global.get(), native_metrics);
        file->function.get_metrics(input);
        metrics.row_groups_scanned += native_metrics.row_groups_scanned;
        const auto planned = planned_groups.value_or(native_metrics.total_row_groups_to_scan);
        // The native planned count is cumulative, unlike the drained scanned count.
        if (planned > reported_groups) {
            metrics.total_row_groups_to_scan += planned - reported_groups;
            reported_groups = planned;
        }
    }

    int64_t FirstRow(DataChunk& output) const { return BigIntValue::Get(output.GetValue(file->columns.size(), 0)); }

    const std::shared_ptr<NativeParquetFile> file;
    vector<LogicalType> types;

private:
    std::optional<idx_t> planned_groups;
    idx_t reported_groups = 0;
    unique_ptr<GlobalTableFunctionState> global;
    unique_ptr<LocalTableFunctionState> local;
};

struct ScanTask : ChunkTask {
    ScanTask() = default;
    explicit ScanTask(ChunkTask task) : ChunkTask(std::move(task)) {}
    std::vector<std::shared_ptr<NativeParquetFile>> parquet_files;
    std::vector<RowRange> scan_windows;
};

}  // namespace duckdb::graphar_scan
