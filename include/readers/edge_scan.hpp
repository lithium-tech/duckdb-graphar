#pragma once

#include "functions/function_base.hpp"
#include "readers/adjacency_frontier.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"
#include "readers/scan_memory.hpp"
#include "readers/scan_spec.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/type_info.hpp"

#include <arrow/api.h>
#include <arrow/compute/api.h>

#include <duckdb/common/exception.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/query_result_stream.hpp>
#include <duckdb/parser/keyword_helper.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/table/column_segment.hpp>

#include <graphar/filesystem.h>
#include <graphar/graph_info.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <sstream>

namespace duckdb {
namespace graphar_scan {

// Projection from one physical file into the shared scan DataChunk.
struct GroupProjection {
    std::shared_ptr<graphar::PropertyGroup> property_group;  // null = topology
    graphar::FileType file_type;
    std::vector<column_t> columns;
    std::vector<std::string> names;
    vector<idx_t> destinations;
    std::vector<idx_t> filter_indices;
    std::vector<std::pair<idx_t, unique_ptr<ExpressionFilter>>> traversal_filters;
    bool use_duck = false;
    bool predicate_group = false;
    bool frontier_only = false;
    std::string sql;
};

class GraphScanLayout {
public:
    GraphScanLayout(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                    const std::string& graph_prefix, graphar::AdjListType layout, const vector<LogicalType>& types,
                    const vector<std::string>& names, const vector<column_t>& output_columns,
                    const vector<column_t>& predicate_columns, const Expression* filter, bool need_frontier,
                    bool topology_only = false, std::shared_ptr<ScanMemoryResource> scan_memory = nullptr)
        : memory(scan_memory ? std::move(scan_memory) : std::make_shared<ScanMemoryResource>(context)),
          edge_info(info),
          prefix(graph_prefix),
          adjacency(layout),
          vertex_chunk_size(layout == graphar::AdjListType::ordered_by_source ||
                                    layout == graphar::AdjListType::unordered_by_source
                                ? info->GetSrcChunkSize()
                                : info->GetDstChunkSize()) {
        InitializeProjection(types, output_columns, predicate_columns, filter, need_frontier);
        AddGroup(context, 0, 2, nullptr, info->GetAdjacentList(layout)->GetFileType(), names, predicate_columns.size(),
                 topology_only);
        AddProperties(context, info->GetPropertyGroups(), 2, types.size(), names, predicate_columns.size());
        if (predicate && !predicate->IsVolatile() && !predicate->CanThrow()) AddTraversalFilters(*predicate);
    }

    GraphScanLayout(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& info,
                    const std::string& graph_prefix, const vector<LogicalType>& types, const vector<std::string>& names,
                    const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                    const Expression* filter, std::shared_ptr<ScanMemoryResource> scan_memory = nullptr)
        : memory(scan_memory ? std::move(scan_memory) : std::make_shared<ScanMemoryResource>(context)),
          vertex_info(info),
          prefix(graph_prefix),
          vertex_chunk_size(info->GetChunkSize()) {
        InitializeProjection(types, output_columns, predicate_columns, filter, false);
        AddProperties(context, info->GetPropertyGroups(), 1, types.size(), names, predicate_columns.size());
        if (predicate && !predicate->IsVolatile() && !predicate->CanThrow()) AddTraversalFilters(*predicate);
    }

    void InitializeOffsets(ClientContext& context) {
        offset_function = OffsetReader::ResolveNativeFunction(
            context, edge_info->GetAdjacentList(adjacency)->GetFileType(), parquet_function);
    }

    std::string LayoutName() const {
        if (vertex_info) return "vertex";
        switch (adjacency) {
            case graphar::AdjListType::ordered_by_source:
                return "ordered_by_source";
            case graphar::AdjListType::ordered_by_dest:
                return "ordered_by_dest";
            case graphar::AdjListType::unordered_by_source:
                return "unordered_by_source";
            case graphar::AdjListType::unordered_by_dest:
                return "unordered_by_dest";
        }
        return "unknown";
    }

    std::string BackendName() const {
        std::string name;
        for (const auto& group : groups) {
            const std::string backend = !group.use_duck                                 ? "Arrow"
                                        : group.file_type == graphar::FileType::PARQUET ? "native Parquet"
                                                                                        : "DuckDB CSV";
            if (name.empty())
                name = backend;
            else if (name != backend)
                return "mixed";
        }
        return name.empty() ? "metadata" : name;
    }

    graphar::Result<std::string> GetGroupPath(const GroupProjection& group, const ChunkTask& task) const {
        if (vertex_info) return vertex_info->GetFilePath(group.property_group, task.vertex_chunk);
        if (group.property_group) {
            return edge_info->GetPropertyFilePath(group.property_group, adjacency, task.vertex_chunk, task.edge_chunk);
        }
        return edge_info->GetAdjListFilePath(task.vertex_chunk, task.edge_chunk, adjacency);
    }

    std::shared_ptr<NativeParquetFile> OpenParquet(ClientContext& context, const GroupProjection& group,
                                                   const ChunkTask& task) const {
        auto path = GetGroupPath(group, task);
        if (path.has_error()) throw IOException(path.status().message());
        auto file = std::make_shared<NativeParquetFile>(context, parquet_function, prefix + path.value(), group.names,
                                                        NativeParquetFile::Purpose::DATA, memory.get());
        if (task.ranges.back().second > file->row_count) {
            throw IOException("GraphAr physical chunk ended before its CSR range");
        }
        return file;
    }

    bool GroupActive(const GroupProjection& group, bool root_task) const {
        return root_task || !group.frontier_only || excluded != nullptr;
    }

    bool CanSplitFile(bool root_task = false) const {
        bool active = false;
        for (const auto& group : groups) {
            if (!GroupActive(group, root_task)) continue;
            active = true;
            if (!group.use_duck || group.file_type != graphar::FileType::PARQUET) return false;
        }
        return active;
    }

    const std::shared_ptr<NativeParquetFile>& GetParquet(ClientContext& context, ScanTask& task, idx_t index) const {
        if (task.parquet_files.empty()) task.parquet_files.resize(groups.size());
        auto& file = task.parquet_files[index];
        if (!file) file = OpenParquet(context, groups[index], task);
        return file;
    }

    void PruneTask(ClientContext& context, ScanTask& task, bool root_task) const {
        if (!task.scan_windows.empty()) return;
        GraphArTimingScope timer(GraphArPoint::PruneTask);
        task.scan_windows = CoverWindows(task.ranges, STANDARD_VECTOR_SIZE);
        bool pruned = false;
        for (idx_t i = 0; i < groups.size() && !task.ranges.empty(); ++i) {
            const auto& group = groups[i];
            if (!GroupActive(group, root_task) || !group.use_duck || group.file_type != graphar::FileType::PARQUET ||
                (group.filter_indices.empty() && group.traversal_filters.empty()))
                continue;
            const auto& file = GetParquet(context, task, i);
            for (auto j : group.filter_indices) {
                const auto& native = native_filters[j];
                const auto projection = std::find(group.destinations.begin(), group.destinations.end(), native.column) -
                                        group.destinations.begin();
                pruned |= file->PruneRanges(context, projection, scan_types[native.column], *native.filter, task.ranges,
                                            task.scan_windows);
                if (task.ranges.empty()) break;
            }
            for (const auto& filter : group.traversal_filters) {
                if (task.ranges.empty()) break;
                pruned |= file->PruneRanges(context, filter.first, scan_types[group.destinations[filter.first]],
                                            *filter.second, task.ranges, task.scan_windows);
            }
        }
        if (pruned) TrimWindows(task.scan_windows, task.ranges);
    }

    std::vector<ScanTask> PrepareTask(ClientContext& context, ChunkTask physical, idx_t parallelism,
                                      bool root_task = false) const {
        GraphArTimingScope timer(GraphArPoint::PrepareTask);
        std::vector<ScanTask> result;
        context.InterruptCheck();
        ScanTask task(std::move(physical));
        if (task.ranges.empty()) return result;
        const bool split_files = parallelism > 1 && CanSplitFile(root_task);
        // A single candidate row cannot benefit from splitting; leave pruning to the scan worker.
        if (split_files && task.ranges.back().second - task.ranges.front().first > 1) {
            PruneTask(context, task, root_task);
            if (task.ranges.empty()) return result;
            RowRanges common(memory.get());
            const RowRanges* boundaries = nullptr;
            bool can_split = task.ranges.back().second - task.ranges.front().first > 1;
            // Already opened predicate files may rule out splitting without more metadata I/O.
            for (bool opened : {true, false}) {
                for (idx_t i = 0; can_split && i < groups.size(); ++i) {
                    if (!GroupActive(groups[i], root_task)) continue;
                    const bool has_file = !task.parquet_files.empty() && task.parquet_files[i] != nullptr;
                    if (has_file != opened) continue;
                    const auto& file_groups = GetParquet(context, task, i)->row_groups;
                    // Borrow the first file's boundaries; the task retains its Parquet bind data.
                    if (!boundaries) {
                        boundaries = &file_groups;
                    } else {
                        common = CommonRowGroups(*boundaries, file_groups);
                        boundaries = &common;
                    }
                    // Intersecting boundaries can only coarsen the partition of a valid physical chunk.
                    can_split = HasMultipleIntersectingRowGroups(task.ranges, *boundaries);
                }
            }
            // CanSplitFile guarantees an active group, so a splittable task has boundaries.
            auto parts = can_split ? SplitTask(task, *boundaries, parallelism) : std::vector<ChunkTask>{};
            if (!parts.empty()) {
                for (auto& part : parts) {
                    result.emplace_back(std::move(part));
                    auto& split = result.back();
                    split.parquet_files = task.parquet_files;
                    split.scan_windows =
                        IntersectRanges(task.scan_windows, {{split.ranges.front().first, split.ranges.back().second}});
                    TrimWindows(split.scan_windows, split.ranges);
                }
                return result;
            }
        }
        result.push_back(std::move(task));
        return result;
    }

    void SetNativeFilters(std::vector<NativeFilter> filters) {
        native_filters = std::move(filters);
        for (idx_t i = 0; i < native_filters.size(); ++i) {
            const auto col = native_filters[i].column;
            if (vid_index == col || empty_index == col) {
                generated_filters.push_back(i);
                continue;
            }
            for (auto& group : groups) {
                if (std::find(group.destinations.begin(), group.destinations.end(), col) != group.destinations.end()) {
                    group.filter_indices.push_back(i);
                    break;
                }
            }
        }
    }

    const std::shared_ptr<ScanMemoryResource> memory;
    const std::shared_ptr<graphar::EdgeInfo> edge_info;
    const std::shared_ptr<graphar::VertexInfo> vertex_info;
    std::string prefix;
    const graphar::AdjListType adjacency = graphar::AdjListType::ordered_by_source;
    const int64_t vertex_chunk_size;
    vector<column_t> scan_columns;
    vector<LogicalType> scan_types;
    vector<idx_t> output_mapping;
    std::optional<idx_t> vid_index;
    std::optional<idx_t> empty_index;
    idx_t next_vertex_index = 0;
    std::unique_ptr<ChunkFrontier> excluded;
    std::vector<GroupProjection> groups;
    shared_ptr<const TableFunction> parquet_function;
    shared_ptr<const TableFunction> offset_function;
    unique_ptr<Expression> predicate;
    std::vector<NativeFilter> native_filters;
    std::vector<idx_t> generated_filters;
    std::atomic<idx_t> profiled_row_groups_to_scan{0};

private:
    std::optional<idx_t> frontier_column;

    void AddTraversalFilters(const Expression& expression) {
        if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
            for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren())
                AddTraversalFilters(*child);
            return;
        }
        if (!BoundComparisonExpression::IsComparison(expression)) return;
        const auto& comparison = expression.Cast<BoundFunctionExpression>();
        const auto& left = BoundComparisonExpression::Left(comparison);
        const auto& right = BoundComparisonExpression::Right(comparison);
        const auto* ref = &left;
        const auto* constant = &right;
        if (left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) std::swap(ref, constant);
        if (ref->GetExpressionClass() != ExpressionClass::BOUND_REF ||
            constant->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT)
            return;
        const auto column = ref->Cast<BoundReferenceExpression>().Index();
        for (auto& group : groups) {
            auto it = std::find(group.destinations.begin(), group.destinations.end(), column);
            if (it == group.destinations.end()) continue;
            auto expr = expression.Copy();
            auto& copy = expr->Cast<BoundFunctionExpression>();
            auto& copy_ref = ref == &left ? BoundComparisonExpression::LeftMutable(copy)
                                          : BoundComparisonExpression::RightMutable(copy);
            copy_ref->Cast<BoundReferenceExpression>().IndexMutable() = 0;
            group.traversal_filters.emplace_back(it - group.destinations.begin(),
                                                 make_uniq<ExpressionFilter>(std::move(expr)));
            break;
        }
    }

    void InitializeProjection(const vector<LogicalType>& types, const vector<column_t>& output_columns,
                              const vector<column_t>& predicate_columns, const Expression* filter, bool need_frontier) {
        if (!prefix.empty() && prefix.back() != '/') prefix += '/';
        if (filter) predicate = filter->Copy();
        // Bound predicate references index the prefix of scan_columns.
        scan_columns = predicate_columns;
        for (auto col : output_columns) output_mapping.push_back(AddColumn(scan_columns, col));
        if (need_frontier) {
            const column_t next_column = adjacency == graphar::AdjListType::ordered_by_dest ? 0 : 1;
            const auto prior_columns = scan_columns.size();
            next_vertex_index = AddColumn(scan_columns, next_column);
            if (next_vertex_index == prior_columns) frontier_column = next_vertex_index;
        }
        for (idx_t i = 0; i < scan_columns.size(); ++i) {
            const auto col = scan_columns[i];
            if (col == COLUMN_IDENTIFIER_EMPTY) {
                empty_index = i;
                scan_types.push_back(LogicalType::BOOLEAN);
            } else {
                if (vertex_info && col == 0) vid_index = i;
                scan_types.push_back(types[col]);
            }
        }
    }

    void AddProperties(ClientContext& context, const graphar::PropertyGroupVector& properties, idx_t begin,
                       idx_t type_count, const vector<std::string>& names, idx_t predicate_count) {
        for (const auto& pg : properties) {
            if (begin >= type_count) break;
            const auto end = begin + pg->GetProperties().size();
            AddGroup(context, begin, end, pg, pg->GetFileType(), names, predicate_count, false);
            begin = end;
        }
    }

    void AddGroup(ClientContext& context, idx_t begin, idx_t end,
                  const std::shared_ptr<graphar::PropertyGroup>& property_group, graphar::FileType file_type,
                  const vector<std::string>& names, idx_t predicate_count, bool topology_only) {
        GroupProjection group;
        group.property_group = property_group;
        group.file_type = file_type;
        for (idx_t i = 0; i < scan_columns.size(); ++i) {
            const auto col = scan_columns[i];
            if (col >= begin && col < end) {
                group.columns.push_back(col - begin);
                group.names.push_back(names[col]);
                group.destinations.push_back(i);
                group.predicate_group = group.predicate_group || i < predicate_count;
            }
        }
        if (group.columns.empty()) return;
        group.frontier_only =
            frontier_column && group.destinations.size() == 1 && group.destinations.front() == *frontier_column;
        // two_hop historically supported DuckDB CSV scans as well.
        group.use_duck = topology_only && file_type == graphar::FileType::CSV &&
                                 GraphArSettings::internal_reader_type(context) == "duckdb"
                             ? true
                             : GraphArSettings::use_duck_reader(context, file_type == graphar::FileType::PARQUET);
        if (group.use_duck && file_type == graphar::FileType::PARQUET) {
            if (!parquet_function) parquet_function = ParquetFunction(context);
        } else if (group.use_duck) {
            std::ostringstream sql;
            sql << "SELECT ";
            for (idx_t i = 0; i < group.columns.size(); ++i) {
                if (i) sql << ", ";
                sql << KeywordHelper::WriteQuotedAndEscaped(group.names[i], '"');
            }
            sql << " FROM read_csv($1, header=true) LIMIT $3 OFFSET $2";
            group.sql = sql.str();
        }
        groups.push_back(std::move(group));
    }
};

// Cursors use absolute file-row coordinates, independent of batch boundaries.
class GroupCursor {
public:
    GroupCursor(ExecutionContext& execution, const GraphScanLayout& global, const GroupProjection& group,
                ScanTask& task, idx_t group_index, int64_t start, std::unique_ptr<Connection>& connection,
                std::shared_ptr<graphar::FileSystem>& filesystem, std::string& fs_prefix)
        : group(group), stream_position(start) {
        auto& context = execution.client;
        if (group.use_duck && group.file_type == graphar::FileType::PARQUET) {
            native = std::make_unique<NativeParquetCursor>(execution, global.GetParquet(context, task, group_index),
                                                           task.scan_windows, start);
            current = make_uniq<DataChunk>();
            current->Initialize(context, native->types);
            current_offset = current->size();
            return;
        }
        auto relative_path = global.GetGroupPath(group, task);
        if (relative_path.has_error()) throw IOException(relative_path.status().message());
        const auto end = task.ranges.back().second;
        if (group.use_duck) {
            if (!connection) {
                connection = std::make_unique<Connection>(*context.db);
                // GraphAr property groups require physical row order, even if the outer session disables it.
                auto configured = connection->Query("SET SESSION preserve_insertion_order = true");
                configured->ThrowIfError();
            }
            vector<Value> parameters{Value(global.prefix + relative_path.value()), Value::BIGINT(start),
                                     Value::BIGINT(end - start)};
            auto submitted = connection->Submit(group.sql, parameters);
            submitted->ThrowIfError();
            stream = make_uniq<QueryResultStream<>>(std::move(submitted));
        } else {
            if (!filesystem) {
                auto fs = GraphArLibraryCall(GraphArPoint::OpenFileSystem, [&] {
                    return graphar::FileSystemFromUriOrPath(global.prefix, &fs_prefix);
                });
                if (fs.has_error()) throw IOException(fs.status().message());
                filesystem = fs.value();
            }
            graphar::util::FilterOptions options;
            auto names = group.names;
            options.columns = std::ref(names);
            auto table = GraphArLibraryCall(GraphArPoint::ReadFile, [&] {
                return filesystem->ReadFileToTable(fs_prefix + relative_path.value(), group.file_type, options);
            });
            context.InterruptCheck();
            if (table.has_error()) throw IOException(table.status().message());
            arrow_table = table.value();
            // Arrow Slice() may truncate an out-of-range slice.
            if (arrow_table->num_rows() < end) {
                throw IOException("GraphAr physical chunk ended before its CSR range");
            }
            for (idx_t i = 0; i < group.columns.size(); ++i) {
                auto type = arrow_table->column(i)->type();
                if (group.property_group) {
                    const auto& property = group.property_group->GetProperties()[group.columns[i]];
                    type = graphar::DataType::DataTypeToArrowDataType(property.type);
                    if (property.cardinality != graphar::Cardinality::SINGLE) type = arrow::list(type);
                }
                arrow_types.push_back(std::move(type));
            }
        }
    }

    void Read(ClientContext& context, DataChunk& target, int64_t position, idx_t count,
              const SelectionVector* selection = nullptr, idx_t selected = 0) {
        if (!selection) selected = count;
        if (arrow_table) {
            auto window = arrow_table->Slice(position, count);
            if (selection && selection->get_index(selected - 1) - selection->get_index(0) + 1 == selected) {
                window = window->Slice(selection->get_index(0), selected);
            } else if (selection) {
                arrow::Int64Builder builder;
                for (idx_t i = 0; i < selected; ++i) {
                    auto status = builder.Append(selection->get_index(i));
                    if (!status.ok()) throw IOException(status.ToString());
                }
                auto indices = builder.Finish();
                if (!indices.ok()) throw IOException(indices.status().ToString());
                auto taken = arrow::compute::Take(arrow::Datum(window), arrow::Datum(indices.ValueUnsafe()));
                if (!taken.ok()) throw IOException(taken.status().ToString());
                window = taken.ValueUnsafe().table();
            }
            for (idx_t i = 0; i < arrow_types.size(); ++i) {
                const auto& column = window->column(i);
                if (column->type()->Equals(arrow_types[i])) continue;
                auto cast = arrow::compute::Cast(arrow::Datum(column), arrow_types[i]);
                if (!cast.ok()) throw IOException(cast.status().ToString());
                auto cast_table = window->SetColumn(i, window->field(i)->WithType(arrow_types[i]),
                                                    cast.ValueUnsafe().chunked_array());
                if (!cast_table.ok()) throw IOException(cast_table.status().ToString());
                window = cast_table.ValueUnsafe();
            }
            if (!arrow_schema_initialized) {
                InitializeArrowTableSchema(*window, arrow_schema, context);
                arrow_schema_initialized = true;
            }
            converted.Reset();
            ConvertArrowTableToDataChunk(*window, converted, group.columns.size(), context, arrow_schema);
            Reference(context, target, converted, 0, selected, nullptr, selected);
            return;
        }

        if (AvailableAt(context, position) >= count) {
            Reference(context, target, *current, current_offset, count, selection, selected);
            Advance(count);
            return;
        }
        // Assemble projected data only. Native row coordinates are needed by AvailableAt(), not by the output.
        if (!combined) {
            auto types = current->GetTypes();
            types.resize(group.columns.size());
            combined = make_uniq<DataChunk>();
            combined->Initialize(context, types);
        } else {
            combined->Reset();
        }
        DataChunk slice;
        slice.InitializeEmpty(combined->GetTypes());
        while (combined->size() < count) {
            const auto n = std::min<idx_t>(count - combined->size(), AvailableAt(context, position + combined->size()));
            for (idx_t i = 0; i < group.columns.size(); ++i) {
                slice.data[i].Slice(current->data[i], current_offset, current_offset + n);
            }
            slice.SetChildCardinality(n);
            combined->Append(slice);
            Advance(n);
        }
        Reference(context, target, *combined, 0, count, selection, selected);
    }

    void GetMetrics(ClientContext& context, OperatorMetrics& metrics) {
        if (native) native->GetMetrics(context, metrics);
    }

private:
    idx_t AvailableAt(ClientContext& context, int64_t position) {
        while (!current || current_offset == current->size() ||
               position - stream_position >= static_cast<int64_t>(current->size() - current_offset)) {
            if (current) stream_position += current->size() - current_offset;
            context.InterruptCheck();
            {
                GraphArTimingScope fetch_timer(GraphArPoint::Fetch);
                if (native) {
                    const auto first = native->Fetch(context, *current);
                    if (current->size()) stream_position = first;
                } else {
                    current = stream->Fetch();
                    if (stream->HasError()) throw IOException(stream->GetError());
                }
            }
            context.InterruptCheck();
            current_offset = 0;
            if (!current || current->size() == 0) {
                throw IOException("GraphAr physical chunk ended before its CSR range");
            }
        }
        if (position < stream_position) throw IOException("GraphAr physical row is missing from its file");
        Advance(position - stream_position);
        return current->size() - current_offset;
    }

    void Advance(idx_t count) {
        current_offset += count;
        stream_position += count;
    }

    void Reference(ClientContext& context, DataChunk& target, const DataChunk& source, idx_t offset, idx_t count,
                   const SelectionVector* selection, idx_t selected) const {
        for (idx_t i = 0; i < group.columns.size(); ++i) {
            auto& out = target.data[group.destinations[i]];
            Vector slice(source.data[i], offset, offset + count);
            if (selection) slice.Slice(*selection, selected);
            if (out.GetType() == slice.GetType()) {
                out.Reference(slice);
            } else {
                VectorOperations::Cast(context, slice, out, selected);
            }
        }
    }

    const GroupProjection& group;
    int64_t stream_position;
    idx_t current_offset = 0;
    std::unique_ptr<NativeParquetCursor> native;
    unique_ptr<QueryResultStream<>> stream;
    unique_ptr<DataChunk> current;
    unique_ptr<DataChunk> combined;
    std::shared_ptr<arrow::Table> arrow_table;
    ArrowTableSchema arrow_schema;
    bool arrow_schema_initialized = false;
    std::vector<std::shared_ptr<arrow::DataType>> arrow_types;
    DataChunk converted;
};

class GraphScanLocal final : public LocalTableFunctionState {
public:
    GraphScanLocal(ExecutionContext& execution, GraphScanLayout& global)
        : execution(execution),
          layout(global),
          memory(global.memory),
          layout_name(global.LayoutName()),
          backend_name(global.BackendName()),
          connections(global.groups.size()),
          cursors(global.groups.size()),
          task(memory.get()),
          neighbors(global.vertex_chunk_size, memory.get()) {}

    template <class Global>
    void Execute(ClientContext& context, Global& global, TableFunctionInput& input, DataChunk& output) {
        while (true) {
            if (!has_task) {
                context.InterruptCheck();
                bool acquired;
                {
                    GraphArTimingScope acquire_timer(GraphArPoint::AcquireTask);
                    acquired = global.Acquire(context, task, input, task_id);
                }
                if (!acquired) {
                    output.SetChildCardinality(0);
                    return;
                }
                StartTask(context, global);
            }
            if (ReadTask<false>(context, global, output)) return;
            ResetTask(context);
        }
    }

private:
    friend class HopScanGlobal;

    void StartTask(ClientContext& context, GraphScanLayout& global) {
        GraphArTimingScope timer(GraphArPoint::StartTask);
        global.PruneTask(context, task, root_task);
        range_index = 0;
        window_index = 0;
        has_task = true;
        if (task.ranges.empty()) return;
        // Workers without a task need no vector buffers or expression executor.
        if (!initialized) {
            scan.Initialize(context, global.scan_types);
            initialized = true;
            candidate_selection.Initialize(STANDARD_VECTOR_SIZE);
            if (global.excluded) mask_selection.Initialize(STANDARD_VECTOR_SIZE);
            for (const auto& filter : global.native_filters) {
                native_states.push_back(TableFilterState::Initialize(context, *filter.filter));
            }
            if (global.predicate) {
                filter_selection.Initialize(STANDARD_VECTOR_SIZE);
                predicate = global.predicate->Copy();
                executor = make_uniq<ExpressionExecutor>(context, *predicate);
            }
        }
        position = task.ranges.front().first;
    }

    bool TaskDone() const { return range_index == task.ranges.size(); }

    template <bool detached_output>
    bool ReadTask(ClientContext& context, GraphScanLayout& global, DataChunk& output) {
        GraphArTimingScope timer(GraphArPoint::ReadTask);
        while (!TaskDone()) {
            // Rejected windows do not return control to DuckDB for cancellation.
            context.InterruptCheck();
            // Do not evaluate predicates outside the CSR selection.
            position = std::max(position, task.ranges[range_index].first);
            while (task.scan_windows[window_index].second <= position) ++window_index;
            const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, task.scan_windows[window_index].second - position);
            idx_t selected = 0;
            SelectWindow(task.ranges, range_index, position, position + count, [&](int64_t lo, int64_t hi) {
                if (lo == 0 && hi == static_cast<int64_t>(count)) {
                    selected = count;
                } else {
                    for (auto i = lo; i < hi; ++i) candidate_selection.set_index(selected++, i);
                }
            });
            scan.Reset();
            if (global.vid_index) {
                scan.data[*global.vid_index].Sequence(task.vertex_chunk * global.vertex_chunk_size + position, 1,
                                                      count);
            }
            if (global.empty_index) {
                scan.data[*global.empty_index].Reference(Value::BOOLEAN(false), count_t(count));
            }
            metrics.rows_scanned += selected;
            auto read_group = [&](idx_t i, const SelectionVector* selection = nullptr, idx_t size = 0) {
                if (!cursors[i]) {
                    GraphArTimingScope open_timer(GraphArPoint::OpenFile);
                    cursors[i] = std::make_unique<GroupCursor>(execution, global, global.groups[i], task, i, position,
                                                               connections[i], filesystem, fs_prefix);
                }
                GraphArTimingScope read_timer(GraphArPoint::ReadChunk);
                cursors[i]->Read(context, scan, position, count, selection, size);
            };
            const SelectionVector* selection = &candidate_selection;
            const bool has_filters = executor || !native_states.empty() || global.excluded;
            if (has_filters) {
                SelectionVector native_selection;
                if (selected != count) native_selection.Initialize(candidate_selection);
                auto apply_filter = [&](idx_t j) {
                    GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                    ColumnSegment::FilterSelection(native_selection, scan.data[global.native_filters[j].column],
                                                   *native_states[j], count, selected);
                };
                for (auto j : global.generated_filters) {
                    if (!selected) break;
                    apply_filter(j);
                }
                for (idx_t i = 0; i < global.groups.size() && selected; ++i) {
                    const auto& group = global.groups[i];
                    if (!global.GroupActive(group, root_task) || !group.predicate_group) continue;
                    read_group(i);
                    if (global.excluded && !group.property_group) {
                        UnifiedVectorFormat endpoints;
                        scan.data[global.next_vertex_index].ToUnifiedFormat(endpoints);
                        const auto* values = UnifiedVectorFormat::GetData<int64_t>(endpoints);
                        ChunkFrontier::Membership membership(*global.excluded);
                        idx_t kept = 0;
                        {
                            GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                            for (idx_t j = 0; j < selected; ++j) {
                                const auto row = selected == count ? j : native_selection.get_index(j);
                                const auto index = endpoints.sel->get_index(row);
                                if (!endpoints.validity.RowIsValid(index)) {
                                    throw IOException("GraphAr traversal endpoint cannot be NULL");
                                }
                                if (!membership.Contains(values[index])) mask_selection.set_index(kept++, row);
                            }
                        }
                        selected = kept;
                        native_selection.Initialize(mask_selection);
                    }
                    for (auto j : group.filter_indices) {
                        if (!selected) break;
                        apply_filter(j);
                    }
                }
                if (selected && executor) {
                    scan.SetChildCardinality(count);
                    GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                    selected = executor->SelectExpression(scan, filter_selection,
                                                          selected == count ? nullptr : &native_selection, selected);
                    selection = &filter_selection;
                } else if (selected != count) {
                    // Keep native_selection's buffer alive for final slicing.
                    result_selection.Initialize(native_selection);
                    selection = &result_selection;
                }
            }
            if (selected) {
                if (selected != count) {
                    if (global.vid_index) scan.data[*global.vid_index].Slice(*selection, selected);
                    if (global.empty_index) scan.data[*global.empty_index].Slice(*selection, selected);
                    if (has_filters) {
                        for (const auto& group : global.groups) {
                            if (global.GroupActive(group, root_task) && group.predicate_group) {
                                for (auto col : group.destinations) scan.data[col].Slice(*selection, selected);
                            }
                        }
                    }
                }
                for (idx_t i = 0; i < global.groups.size(); ++i) {
                    const auto& group = global.groups[i];
                    if (global.GroupActive(group, root_task) && (!has_filters || !group.predicate_group)) {
                        read_group(i, selected == count ? nullptr : selection, selected);
                    }
                }
                scan.SetChildCardinality(selected);
            }
            position += count;
            if (!selected) continue;

            if (root_task) {
                GraphArTimingScope collect_timer(GraphArPoint::CollectNeighbors);
                UnifiedVectorFormat dst;
                scan.data[global.next_vertex_index].ToUnifiedFormat(dst);
                // GraphAr writer validation does not guarantee non-NULL endpoint IDs.
                if (!global.excluded && dst.validity.CanHaveNull()) {
                    for (idx_t i = 0; i < selected; ++i) {
                        if (!dst.validity.RowIsValid(dst.sel->get_index(i))) {
                            throw IOException("GraphAr traversal endpoint cannot be NULL");
                        }
                    }
                }
                const auto* values = UnifiedVectorFormat::GetData<int64_t>(dst);
                ChunkFrontier::Inserter insert(neighbors);
                for (idx_t i = 0; i < selected; ++i) {
                    const auto index = dst.sel->get_index(i);
                    insert.Insert(values[index]);
                }
            }
            for (idx_t i = 0; i < global.output_mapping.size(); ++i) {
                auto& source = scan.data[global.output_mapping[i]];
                if constexpr (detached_output) {
                    // A shared root reader can resume while the previous output is still in the pipeline.
                    VectorOperations::Copy(source, output.data[i], selected, 0, 0);
                } else {
                    output.data[i].Reference(source);
                }
            }
            output.SetChildCardinality(selected);
            return true;
        }
        return false;
    }

public:
    VidMembershipPruner& PlanningMembership(const std::vector<const Expression*>& expressions) {
        if (!planning_membership) planning_membership.emplace(expressions);
        return *planning_membership;
    }

    // A complete vertex partition is represented by its count; partial ranges use CSR endpoints.
    RowRange MapEdgeRange(ClientContext& context, GraphArCounts::Reader& counts, int64_t chunk, int64_t width,
                          RowRange range, std::optional<PlanningCsrOffsetChunk>& offsets) {
        if (range == RowRange{0, width}) return {0, counts.EdgeCount(layout.adjacency, chunk)};
        if (!offsets) {
            if (!planning_offsets) {
                planning_offsets = std::make_unique<OffsetReader>(layout.edge_info, layout.prefix, layout.adjacency,
                                                                  layout.offset_function, layout.memory.get());
            }
            offsets.emplace(planning_offsets->ReadPlanningChunk(context, chunk * layout.vertex_chunk_size));
        }
        return offsets->GetRange(range.first, range.second - range.first, metrics);
    }

    idx_t TaskId() const { return task_id; }

    static void GetMetrics(TableFunctionGetMetricsInput& input) {
        if (!input.local_state) return;
        auto& state = input.local_state->Cast<GraphScanLocal>();
        auto& result = input.operator_metrics;
        result.AddExtraInfo("GraphAr layout", state.layout_name);
        result.AddExtraInfo("GraphAr reader", state.backend_name);
        state.CollectMetrics(input.context);
        result.rows_scanned += state.metrics.rows_scanned;
        result.row_groups_scanned += state.metrics.row_groups_scanned;
        result.bytes_scanned += state.metrics.bytes_scanned;
        result.bytes_scanned_reported |= state.metrics.bytes_scanned_reported;
        // DuckDB merges this metric across workers by maximum, not by sum.
        const auto groups = state.metrics.total_row_groups_to_scan;
        result.total_row_groups_to_scan =
            state.layout.profiled_row_groups_to_scan.fetch_add(groups, std::memory_order_relaxed) + groups;
        state.metrics.ResetMetrics();
    }

private:
    void CollectMetrics(ClientContext& context) {
        for (auto& cursor : cursors) {
            if (cursor) cursor->GetMetrics(context, metrics);
        }
    }

    void TransferMetrics(ClientContext& context, GraphScanLocal& target) {
        CollectMetrics(context);
        target.metrics.rows_scanned += metrics.rows_scanned;
        target.metrics.row_groups_scanned += metrics.row_groups_scanned;
        target.metrics.bytes_scanned += metrics.bytes_scanned;
        target.metrics.bytes_scanned_reported |= metrics.bytes_scanned_reported;
        target.metrics.total_row_groups_to_scan += metrics.total_row_groups_to_scan;
        metrics.ResetMetrics();
    }

    void ResetTask(ClientContext& context) {
        GraphArTimingScope timer(GraphArPoint::ResetTask);
        CollectMetrics(context);
        if (initialized) scan.Reset();
        for (auto& cursor : cursors) cursor.reset();
        task = ScanTask(memory.get());
        has_task = false;
    }

    ExecutionContext execution;
    GraphScanLayout& layout;
    const std::shared_ptr<ScanMemoryResource> memory;
    std::string layout_name;
    std::string backend_name;
    OperatorMetrics metrics;
    // Selective planning is performed by the same DuckDB workers as scanning.
    std::optional<VidMembershipPruner> planning_membership;
    std::unique_ptr<OffsetReader> planning_offsets;
    // Only the explicit DuckDB CSV compatibility path uses a connection.
    std::vector<std::unique_ptr<Connection>> connections;
    std::shared_ptr<graphar::FileSystem> filesystem;
    std::string fs_prefix;
    std::vector<std::unique_ptr<GroupCursor>> cursors;
    ScanTask task;
    idx_t task_id = 0;
    bool initialized = false;
    bool has_task = false;
    bool root_task = false;
    int64_t position = 0;
    size_t range_index = 0;
    size_t window_index = 0;
    SelectionVector candidate_selection;
    SelectionVector filter_selection;
    SelectionVector mask_selection;
    SelectionVector result_selection;
    vector<unique_ptr<TableFilterState>> native_states;
    DataChunk scan;
    ChunkFrontier neighbors;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
};

}  // namespace graphar_scan
}  // namespace duckdb
