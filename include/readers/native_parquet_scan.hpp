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
#include <duckdb/planner/expression/bound_between_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/filter/table_filter_functions.hpp>
#include <duckdb/planner/table_filter_set.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/storage_index.hpp>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <span>

namespace duckdb::graphar_scan {

// Bind one physical file in the executing query context.
inline shared_ptr<const TableFunction> ParquetFunction(ClientContext& context) {
    const QualifiedName name("system", "main", "read_single_parquet_file");
    auto entry = Catalog::GetEntry<TableFunctionCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
    if (!entry) {
        Catalog::TryAutoLoad(context, "parquet");
        entry = Catalog::GetEntry<TableFunctionCatalogEntry>(context, name, OnEntryNotFound::THROW_EXCEPTION);
    }
    return entry->functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
}

class NativeParquetFile {
public:
    enum class Purpose { DATA, CSR_SELECTIVE, CSR_SEQUENTIAL };

    NativeParquetFile(ClientContext& context, const shared_ptr<const TableFunction>& definition,
                      const std::string& path, const std::vector<std::string>& projected_names, Purpose purpose,
                      std::pmr::memory_resource* memory, std::optional<int64_t> file_rows = std::nullopt,
                      bool need_geometry = true)
        : function(definition), row_count(file_rows), row_groups(memory) {
        // The single-file bind accepts a literal path, not a glob.
        vector<Value> inputs{Value(path)};
        named_argument_map_t named;
        vector<LogicalType> input_types, file_types;
        vector<Identifier> input_names, file_names;
        TableFunctionRef ref;
        function.SetCallArguments(inputs, named);
        TableFunctionBindInput input(inputs, named, input_types, input_names, nullptr, nullptr, function, ref);
        bind_data = function.GetBindCallback()(context, input, file_types, file_names);
        if (purpose != Purpose::DATA) {
            if (file_types.size() != 1 || file_types[0] != LogicalType::BIGINT) {
                throw IOException("GraphAr offset file must contain one INT64 column");
            }
            columns.push_back(0);
            types.push_back(LogicalType::BIGINT);
        }
        for (const auto& name : projected_names) {
            auto it = std::find(file_names.begin(), file_names.end(), Identifier(name));
            if (it == file_names.end()) throw IOException("GraphAr column '%s' is absent from %s", name, path);
            auto index = static_cast<column_t>(it - file_names.begin());
            columns.push_back(index);
            types.push_back(file_types[index]);
        }
        for (const auto& entry : function.get_virtual_columns(context, bind_data.get())) {
            if (entry.second.name == "file_row_number") row_number = entry.first;
            if (entry.second.name == "file_row_group_number") row_group_number = entry.first;
        }
        if (row_number == COLUMN_IDENTIFIER_ROW_ID || row_group_number == COLUMN_IDENTIFIER_ROW_ID) {
            throw NotImplementedException("DuckDB Parquet reader does not expose physical row and row-group numbers");
        }
        // Sequential degree needs neither a row-group index nor column statistics.
        if (purpose == Purpose::CSR_SEQUENTIAL || !need_geometry) return;
        PrepareGeometry(context, purpose == Purpose::DATA);
    }

    // Lazy geometry is only requested for an unsplit file owned by the
    // executing task. Shared split metadata was prepared before publication.
    void PrepareGeometry(ClientContext& context, bool keep_statistics) {
        if (geometry_prepared) return;
        geometry_prepared = true;
        GetPartitionStatsInput stats_input(function, bind_data.get());
        partition_stats = function.get_partition_stats(context, stats_input);
        row_groups.reserve(partition_stats.size());
        uint64_t end = 0;
        for (const auto& part : partition_stats) {
            // Some files do not expose exact partition statistics.
            if (!part.row_start.IsValid() || part.count_type != CountType::COUNT_EXACT) {
                RowRanges(row_groups.get_allocator()).swap(row_groups);
                break;
            }
            const auto start = part.row_start.GetIndex();
            constexpr auto limit = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
            if (start != end || start > limit || part.count > limit - start) {
                throw IOException("Invalid GraphAr Parquet row-group coordinates");
            }
            end = start + part.count;
            row_groups.emplace_back(static_cast<int64_t>(start), static_cast<int64_t>(end));
        }
        if (!row_groups.empty()) row_count = static_cast<int64_t>(end);
        // CSR cursors only need copied physical coordinates, not borrowed column statistics.
        if (!keep_statistics || row_groups.empty()) partition_stats = vector<PartitionStatistics>();
    }

    // Return a proof only for the surviving ranges, using the same statistics
    // pass that establishes rejection. The caller decides proof stability.
    bool PruneRanges(ClientContext& context, idx_t projection, const LogicalType& logical_type,
                     const ExpressionFilter& filter, RowRanges& ranges, bool prove) const {
        // Parquet min/max alone do not describe NaN or a conversion to another logical type.
        const auto& type = types[projection];
        if (partition_stats.empty() || !RowGroupsCover(ranges, row_groups) || type != logical_type || type.IsNested() ||
            type.InternalType() == PhysicalType::FLOAT || type.InternalType() == PhysicalType::DOUBLE)
            return false;
        // A stable truth-proof candidate has already passed these checks
        // during scan planning. Other filters still need the pruning guard.
        if (!prove && (filter.expr->IsVolatile() || filter.expr->CanThrow())) return false;
        RowRanges kept(ranges.get_allocator().resource());
        std::optional<int64_t> rejected_end;
        bool all_true = prove;
        VisitIntersectingRowGroups(ranges, row_groups, 0, [&](size_t index) {
            const auto& part = partition_stats[index];
            auto stats = part.partition_row_group
                             ? part.partition_row_group->GetColumnStatistics(StorageIndex(columns[projection]))
                             : nullptr;
            if (stats && stats->GetType() == type) {
                const auto check = filter.CheckStatistics(context, *stats);
                if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
                    check == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
                    const auto& group = row_groups[index];
                    const auto begin = rejected_end.value_or(ranges.front().first);
                    // Gaps in the candidates need not split kept intervals:
                    // the final intersection restores the original selection.
                    if (begin < group.first) kept.emplace_back(begin, group.first);
                    rejected_end = group.second;
                    return true;
                }
                all_true &= check == FilterPropagateResult::FILTER_ALWAYS_TRUE;
            } else {
                all_true = false;
            }
            return true;
        });
        // Without a rejected group, retain the original ranges without any
        // temporary allocations. Otherwise append the surviving suffix.
        if (rejected_end) {
            if (*rejected_end < ranges.back().second) kept.emplace_back(*rejected_end, ranges.back().second);
            ranges = IntersectRanges(ranges, kept);
        }
        return all_true;
    }

    // The single-file bind retains its metadata reader and synchronizes the one-time
    // handoff of its initial scan reader. Subsequent scans reuse the bound metadata;
    // each has independent global/local state. Partition statistics borrow the
    // metadata reader, not the transferred scan reader, and outlive all cursors.
    BoundTableFunction function;
    unique_ptr<FunctionData> bind_data;
    vector<column_t> columns;
    vector<LogicalType> types;
    std::optional<int64_t> row_count;
    RowRanges row_groups;
    vector<PartitionStatistics> partition_stats;
    column_t row_number = COLUMN_IDENTIFIER_ROW_ID;
    column_t row_group_number = COLUMN_IDENTIFIER_ROW_ID;

private:
    bool geometry_prepared = false;
};

class NativeParquetCursor {
public:
    NativeParquetCursor(ExecutionContext& execution, std::shared_ptr<NativeParquetFile> file,
                        std::span<const RowRange> ranges, int64_t start, bool forward_pruning = false,
                        const std::vector<idx_t>* projection = nullptr)
        : file(std::move(file)) {
        auto& context = execution.client;
        vector<column_t> columns;
        if (projection) {
            for (auto index : *projection) {
                columns.push_back(this->file->columns[index]);
                types.push_back(this->file->types[index]);
            }
        } else {
            columns = this->file->columns;
            types = this->file->types;
        }
        data_columns = columns.size();
        columns.push_back(this->file->row_number);
        types.push_back(LogicalType::BIGINT);

        TableFilterSet filters;
        vector<MultiFileGlobalIndex> filter_indices;
        const auto row_index = ProjectionIndex(data_columns);
        if (start > 0) {
            filters.PushFilter(row_index, ExpressionFilter::CreateComparisonFilter(
                                              ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(start)));
        }
        // An empty range list denotes an unbounded sequential offset scan.
        // Otherwise omit the upper bound only when exact metadata proves it unnecessary.
        if (!ranges.empty() && (!this->file->row_count || ranges.back().second != *this->file->row_count)) {
            filters.PushFilter(row_index, ExpressionFilter::CreateComparisonFilter(
                                              ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(ranges.back().second)));
        }
        if (filters.HasFilter(row_index)) filter_indices.emplace_back(row_index.GetIndex());
        const auto& row_groups = this->file->row_groups;
        std::optional<idx_t> group_projection;
        if (!ranges.empty() && RowGroupsCover(ranges, row_groups)) {
            // A full-file range needs no row-group index vector or IN filter.
            // Empty groups must not contribute to the selected group count.
            if (ranges.size() == 1 && start <= row_groups.front().first &&
                ranges.front().first <= row_groups.front().first && ranges.front().second >= row_groups.back().second &&
                std::all_of(row_groups.begin(), row_groups.end(),
                            [](const RowRange& group) { return group.first < group.second; })) {
                planned_groups = row_groups.size();
            } else {
                // Keep consecutive selections as endpoints. Emit completed runs directly
                // into native predicates, without materializing another array of group IDs.
                size_t first = 0, last = 0, count = 0;
                vector<Value> values;
                vector<unique_ptr<Expression>> runs;
                auto append_run = [&] {
                    // BETWEEN has four expression nodes; allow one extra OR node.
                    // Keep short runs in one IN expression, rather than a larger tree.
                    if (last - first + 1 > 5) {
                        runs.push_back(BoundBetweenExpression::Create(
                            make_uniq<BoundReferenceExpression>(LogicalType::UBIGINT, 0),
                            make_uniq<BoundConstantExpression>(Value::UBIGINT(first)),
                            make_uniq<BoundConstantExpression>(Value::UBIGINT(last)), true, true));
                    } else {
                        for (auto group = first; group <= last; ++group) values.push_back(Value::UBIGINT(group));
                    }
                };
                VisitIntersectingRowGroups(ranges, row_groups, start, [&](size_t group) {
                    if (!count) {
                        first = group;
                    } else if (group - last != 1) {
                        append_run();
                        first = group;
                    }
                    last = group;
                    ++count;
                    return true;
                });
                planned_groups = count;
                if (count && count < row_groups.size()) {
                    const auto index = columns.size();
                    group_projection = index;
                    columns.push_back(this->file->row_group_number);
                    types.push_back(LogicalType::UBIGINT);
                    if (values.empty() && runs.empty()) {
                        if (count == 1) {
                            filters.PushFilter(ProjectionIndex(index),
                                               ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL,
                                                                                        Value::UBIGINT(first)));
                        } else {
                            filters.PushFilter(ProjectionIndex(index), ExpressionFilter::CreateComparisonFilter(
                                                                           ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                                                                           Value::UBIGINT(first)));
                            filters.PushFilter(ProjectionIndex(index),
                                               ExpressionFilter::CreateComparisonFilter(
                                                   ExpressionType::COMPARE_LESSTHANOREQUALTO, Value::UBIGINT(last)));
                        }
                    } else {
                        append_run();
                        if (!values.empty()) {
                            runs.push_back(ExpressionFilter::CreateInExpression(
                                make_uniq<BoundReferenceExpression>(LogicalType::UBIGINT, 0), std::move(values)));
                        }
                        filters.PushFilter(ProjectionIndex(index),
                                           make_uniq<ExpressionFilter>(BoundConjunctionExpression::Create(
                                               ExpressionType::CONJUNCTION_OR, std::move(runs))));
                    }
                    filter_indices.emplace_back(index);
                }
            }
        }
        // The optional dynamic filter is a statistics-only, monotone lower bound
        // on row-group ordinals. DuckDB rechecks dynamic filters before reading
        // a group. Keep the original static CSR predicate and the same reader.
        // A complete group can be skipped between requested rows only if
        // at least three rows (and, when known, three groups) are in the plan.
        if (forward_pruning && !ranges.empty() && ranges.back().second - start > 2 &&
            (!planned_groups || *planned_groups > 2)) {
            if (!group_projection) {
                group_projection = columns.size();
                columns.push_back(this->file->row_group_number);
                types.push_back(LogicalType::UBIGINT);
                filter_indices.emplace_back(*group_projection);
            }
            forward_floor =
                make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::UBIGINT(0));
            forward_floor->SetValue(Value::UBIGINT(0));
            filters.PushFilter(
                ProjectionIndex(*group_projection),
                make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
                    CreateDynamicFilterExpression(forward_floor, LogicalType::UBIGINT), LogicalType::UBIGINT)));
        }
        TableFunctionInitInput init(this->file->bind_data.get(), std::move(columns), {},
                                    filter_indices.empty() ? nullptr : &filters);
        TableFunctionFileInitInput file_input;
        file_input.filter_global_indices = &filter_indices;
        init.multi_file_input = &file_input;
        global = this->file->function.init_global(context, init);
        local = this->file->function.init_local(execution, init, global.get());
    }

    void SkipRejectedGroups(ClientContext& context, const RowRanges& ranges, int64_t decoded_end, int64_t position) {
        if (!forward_floor || position <= decoded_end) return;
        file->PrepareGeometry(context, false);
        if (!RowGroupsCover(ranges, file->row_groups)) return;
        const auto target = SkippedCandidateGroupTarget(ranges, file->row_groups, decoded_end, position);
        if (target) forward_floor->SetValue(Value::UBIGINT(*target));
    }

    int64_t Fetch(ClientContext& context, DataChunk& output) {
        output.Reset();
        TableFunctionInput input(file->bind_data.get(), local.get(), global.get());
        input.results_execution_mode = AsyncResultsExecutionMode::SYNCHRONOUS;
        file->function.function(context, input, output);
        // A graph group cursor represents a contiguous run in a physical file. Only physical
        // row/row-group predicates are passed down; arbitrary property filters are evaluated above.
        if (!output.size()) return -1;
        const auto first = BigIntValue::Get(output.GetValue(data_columns, 0));
        const auto last = BigIntValue::Get(output.GetValue(data_columns, output.size() - 1));
        if (first < 0 || last < first || static_cast<uint64_t>(last - first) != output.size() - 1) {
            throw IOException("Non-contiguous GraphAr physical Parquet batch");
        }
        return first;
    }

    void GetMetrics(ClientContext& context, OperatorMetrics& metrics) {
        OperatorMetrics native_metrics;
        TableFunctionGetMetricsInput input(context, file->bind_data.get(), local.get(), global.get(), native_metrics);
        file->function.get_metrics(input);
        metrics.row_groups_scanned += native_metrics.row_groups_scanned;
        metrics.bytes_scanned += native_metrics.bytes_scanned;
        // The single-file callback drains bytes but the multi-file wrapper normally
        // marks the metric as supported. This adapter invokes that callback directly.
        metrics.bytes_scanned_reported = true;
        const auto planned = planned_groups.value_or(native_metrics.total_row_groups_to_scan);
        // The native planned count is cumulative, unlike the drained scanned count.
        if (planned > reported_groups) {
            metrics.total_row_groups_to_scan += planned - reported_groups;
            reported_groups = planned;
        }
    }

    const std::shared_ptr<NativeParquetFile> file;
    vector<LogicalType> types;

private:
    idx_t data_columns = 0;
    shared_ptr<DynamicFilterData> forward_floor;
    std::optional<idx_t> planned_groups;
    idx_t reported_groups = 0;
    unique_ptr<GlobalTableFunctionState> global;
    unique_ptr<LocalTableFunctionState> local;
};

struct ScanTask : ChunkTask {
    explicit ScanTask(std::pmr::memory_resource* memory) : ChunkTask{0, 0, RowRanges(memory)} {}
    explicit ScanTask(ChunkTask task) : ChunkTask(std::move(task)) {}
    std::vector<std::shared_ptr<NativeParquetFile>> parquet_files;
    // Allocated only for tasks with a stable truth proof. The optional
    // projections index the original group/Parquet metadata columns.
    std::vector<uint8_t> proven_filters;
    std::vector<std::vector<idx_t>> projections;
    bool Proven(idx_t index) const { return !proven_filters.empty() && proven_filters[index]; }
    bool pruned = false;
};

}  // namespace duckdb::graphar_scan
