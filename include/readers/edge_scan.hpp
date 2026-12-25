#pragma once

#include "readers/adjacency_frontier.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"
#include "readers/partition_scan_queue.hpp"
#include "readers/scan_memory.hpp"
#include "readers/scan_spec.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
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
#include <string_view>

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
    unique_ptr<Expression> traversal_predicate;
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
                    const vector<column_t>& predicate_columns, unique_ptr<Expression> filter, bool need_frontier,
                    bool topology_only = false, std::shared_ptr<ScanMemoryResource> scan_memory = nullptr)
        : memory(scan_memory ? std::move(scan_memory) : std::make_shared<ScanMemoryResource>(context)),
          edge_info(info),
          prefix(graph_prefix),
          adjacency(layout),
          vertex_chunk_size(layout == graphar::AdjListType::ordered_by_source ||
                                    layout == graphar::AdjListType::unordered_by_source
                                ? info->GetSrcChunkSize()
                                : info->GetDstChunkSize()) {
        InitializeProjection(types, output_columns, predicate_columns, std::move(filter), need_frontier);
        AddGroup(context, 0, 2, nullptr, info->GetAdjacentList(layout)->GetFileType(), names, predicate_columns.size(),
                 topology_only);
        AddProperties(context, info->GetPropertyGroups(), 2, types.size(), names, predicate_columns.size());
        if (predicate && !predicate->IsVolatile() && !predicate->CanThrow()) {
            AddTraversalFilters(*predicate);
            if (need_frontier && std::count_if(groups.begin(), groups.end(),
                                               [](const auto& group) { return group.predicate_group; }) > 1) {
                auto original = std::move(predicate);
                PlanTraversal(*original);
                if (!staged_predicates) predicate = std::move(original);
            }
        }
    }

    GraphScanLayout(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& info,
                    const std::string& graph_prefix, const vector<LogicalType>& types, const vector<std::string>& names,
                    const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                    unique_ptr<Expression> filter, std::shared_ptr<ScanMemoryResource> scan_memory = nullptr)
        : memory(scan_memory ? std::move(scan_memory) : std::make_shared<ScanMemoryResource>(context)),
          vertex_info(info),
          prefix(graph_prefix),
          vertex_chunk_size(info->GetChunkSize()) {
        InitializeProjection(types, output_columns, predicate_columns, std::move(filter), false);
        AddProperties(context, info->GetPropertyGroups(), 1, types.size(), names, predicate_columns.size());
        if (predicate && !predicate->IsVolatile() && !predicate->CanThrow()) AddTraversalFilters(*predicate);
    }

    void InitializeOffsets(ClientContext& context) {
        offset_function = OffsetReader::ResolveNativeFunction(
            context, edge_info->GetAdjacentList(adjacency)->GetFileType(), parquet_function);
    }

    const char* LayoutName() const {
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

    const char* BackendName() const {
        std::string_view name;
        for (const auto& group : groups) {
            const std::string_view backend = !group.use_duck                                 ? "Arrow"
                                             : group.file_type == graphar::FileType::PARQUET ? "native Parquet"
                                                                                             : "DuckDB CSV";
            if (name.empty())
                name = backend;
            else if (name != backend)
                return "mixed";
        }
        return name.empty() ? "metadata" : name.data();
    }

    graphar::Result<std::string> GetGroupPath(const GroupProjection& group, const ChunkTask& task) const {
        if (vertex_info) return vertex_info->GetFilePath(group.property_group, task.vertex_chunk);
        if (group.property_group) {
            return edge_info->GetPropertyFilePath(group.property_group, adjacency, task.vertex_chunk, task.edge_chunk);
        }
        return edge_info->GetAdjListFilePath(task.vertex_chunk, task.edge_chunk, adjacency);
    }

    std::shared_ptr<NativeParquetFile> OpenParquet(ClientContext& context, const GroupProjection& group,
                                                   const ChunkTask& task, bool need_geometry) const {
        // Timed wherever it is triggered: pruning, splitting, probing a batch boundary or reading.
        GraphArTimingScope timer(GraphArPoint::OpenFile);
        auto path = GetGroupPath(group, task);
        if (path.has_error()) throw IOException(path.status().message());
        return std::make_shared<NativeParquetFile>(context, parquet_function, prefix + path.value(), group.names,
                                                   NativeParquetFile::Purpose::DATA, memory.get(), task.file_rows,
                                                   need_geometry);
    }

    void CompleteTask() {}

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

    const std::shared_ptr<NativeParquetFile>& GetParquet(ClientContext& context, ScanTask& task, idx_t index,
                                                         bool need_geometry = true) const {
        if (task.parquet_files.empty()) task.parquet_files.resize(groups.size());
        auto& file = task.parquet_files[index];
        if (!file) file = OpenParquet(context, groups[index], task, need_geometry);
        return file;
    }

    // Prune before sharing Parquet metadata between split tasks.
    void PruneTask(ClientContext& context, ScanTask& task, bool root_task) const {
        if (task.pruned) return;
        GraphArTimingScope timer(GraphArPoint::PruneTask);
        task.pruned = true;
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
                file->PruneRanges(context, projection, scan_types[native.column], *native.filter, task.ranges);
                if (task.ranges.empty()) break;
            }
            for (const auto& filter : group.traversal_filters) {
                if (task.ranges.empty()) break;
                file->PruneRanges(context, filter.first, scan_types[group.destinations[filter.first]], *filter.second,
                                  task.ranges);
            }
        }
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
                    split.pruned = true;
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
    bool staged_predicates = false;
    std::vector<NativeFilter> native_filters;
    std::vector<idx_t> generated_filters;
    std::atomic<idx_t> profiled_row_groups_to_scan{0};
    //! Timed points of init and execute, shared by every worker of the scan.
    GraphArTimings timings;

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

    // A non-throwing, deterministic conjunction permits rejecting a row as
    // soon as one conjunct is not TRUE. Keep multi-group terms (including OR)
    // intact, and evaluate each extracted term exactly once using DuckDB.
    void PlanTraversal(const Expression& expression) {
        if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
            for (const auto& child : expression.Cast<BoundConjunctionExpression>().GetChildren()) PlanTraversal(*child);
            return;
        }
        auto term = expression.Copy();
        std::optional<idx_t> owner;
        bool independent = true;
        ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
            term, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                for (idx_t i = 0; i < groups.size(); ++i) {
                    const auto& destinations = groups[i].destinations;
                    if (std::find(destinations.begin(), destinations.end(), ref.Index()) == destinations.end())
                        continue;
                    if (owner && *owner != i) independent = false;
                    owner = i;
                    return;
                }
                independent = false;
            });
        auto* destination = &predicate;
        if (independent && owner) {
            auto& group = groups[*owner];
            ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                term, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                    ref.IndexMutable() = std::find(group.destinations.begin(), group.destinations.end(), ref.Index()) -
                                         group.destinations.begin();
                });
            destination = &group.traversal_predicate;
            staged_predicates = true;
        }
        if (*destination) {
            *destination = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
                                                                 std::move(*destination), std::move(term));
        } else {
            *destination = std::move(term);
        }
    }

    void InitializeProjection(const vector<LogicalType>& types, const vector<column_t>& output_columns,
                              const vector<column_t>& predicate_columns, unique_ptr<Expression> filter,
                              bool need_frontier) {
        if (!prefix.empty() && prefix.back() != '/') prefix += '/';
        predicate = std::move(filter);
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
        // Explicit DuckDB mode also supports CSV topology in two_hop.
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
            sql << " FROM read_csv($1, header=true, parallel=false) LIMIT $3 OFFSET $2";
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
                std::shared_ptr<graphar::FileSystem>& filesystem, std::string& fs_prefix, bool can_skip)
        : group(group), ranges(task.ranges), stream_position(start) {
        auto& context = execution.client;
        if (group.use_duck && group.file_type == graphar::FileType::PARQUET) {
            // Splitting and pruning request metadata before execution. A full
            // unsplit scan does not need to construct a second row-group index.
            const bool full_scan = start == 0 && task.file_rows && task.ranges.size() == 1 &&
                                   task.ranges.front() == RowRange{0, *task.file_rows};
            native = std::make_unique<NativeParquetCursor>(
                execution, global.GetParquet(context, task, group_index, !full_scan), task.ranges, start, can_skip);
            current = make_uniq<DataChunk>();
            current->Initialize(BufferAllocator::Get(context), native->types);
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
                filesystem = std::move(fs).value();
            }
            graphar::util::FilterOptions options;
            auto names = group.names;
            options.columns = std::ref(names);
            auto table = GraphArLibraryCall(GraphArPoint::ReadFile, [&] {
                return filesystem->ReadFileToTable(fs_prefix + relative_path.value(), group.file_type, options);
            });
            context.InterruptCheck();
            if (table.has_error()) throw IOException(table.status().message());
            arrow_table = std::move(table).value();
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
        // Selections are in physical row order. A contiguous subset is itself a window.
        if (!selection) {
            selected = count;
        } else if (selection->get_index(selected - 1) - selection->get_index(0) + 1 == selected) {
            position += selection->get_index(0);
            count = selected;
            selection = nullptr;
        }
        if (arrow_table) {
            auto window = arrow_table->Slice(position, count);
            if (selection) {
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

        const auto first = selection ? selection->get_index(0) : 0;
        const auto last = selection ? selection->get_index(selected - 1) : count - 1;
        const auto available = AvailableAt(context, position + first);
        const auto extent = last - first + 1;
        if (available >= extent) {
            if (selection && current_offset != first) {
                auto& relative = RelativeSelection();
                for (idx_t i = 0; i < selected; ++i) {
                    relative.set_index(i, current_offset + selection->get_index(i) - first);
                }
                selection = &relative;
            }
            Reference(context, target, *current, current_offset, extent, selection, selected);
            Advance(extent);
            return;
        }
        // Gather only requested rows. Gaps can include whole row groups that the native reader skips.
        if (!combined) {
            auto types = current->GetTypes();
            types.resize(group.columns.size());
            combined = make_uniq<DataChunk>();
            combined->Initialize(BufferAllocator::Get(context), types);
        } else {
            combined->Reset();
        }
        idx_t written = 0;
        while (written < selected) {
            const auto begin = selection ? selection->get_index(written) : written;
            const auto n = std::min<idx_t>(last - begin + 1, AvailableAt(context, position + begin));
            auto copied = n;
            const SelectionVector* indices = nullptr;
            if (selection) {
                copied = 0;
                while (written + copied < selected && selection->get_index(written + copied) < begin + n) {
                    ++copied;
                }
                if (copied != n) {
                    auto& relative = RelativeSelection();
                    for (idx_t i = 0; i < copied; ++i) {
                        relative.set_index(i, current_offset + selection->get_index(written + i) - begin);
                    }
                    indices = &relative;
                }
            }
            // Append projected columns directly: native batches also contain virtual row coordinates.
            for (idx_t i = 0; i < group.columns.size(); ++i) {
                auto& out = combined->data[i];
                const auto& source = current->data[i];
                if (indices) {
                    out.Append(source, *indices, copied, VectorAppendMode::ERROR_ON_NO_SPACE);
                } else if (current_offset) {
                    Vector slice(source, current_offset, current_offset + n);
                    out.Append(slice, n, VectorAppendMode::ERROR_ON_NO_SPACE);
                } else {
                    out.Append(source, n, VectorAppendMode::ERROR_ON_NO_SPACE);
                }
            }
            written += copied;
            Advance(n);
        }
        combined->CheckCardinality(written);
        Reference(context, target, *combined, 0, selected, nullptr, selected);
    }

    void GetMetrics(ClientContext& context, OperatorMetrics& metrics) {
        if (native) native->GetMetrics(context, metrics);
    }

private:
    friend class GraphScanLocal;

    SelectionVector& RelativeSelection() {
        if (!relative_selection) {
            relative_selection.emplace();
            relative_selection->Initialize(STANDARD_VECTOR_SIZE);
        }
        return *relative_selection;
    }

    idx_t AvailableAt(ClientContext& context, int64_t position) {
        if (native) {
            const auto decoded_end = stream_position + static_cast<int64_t>(current->size() - current_offset);
            native->SkipRejectedGroups(context, ranges, decoded_end, position);
        }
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
            auto slice = selection ? Vector(source.data[i], *selection, selected)
                                   : Vector(source.data[i], offset, offset + count);
            if (out.GetType() == slice.GetType()) {
                out.Reference(slice);
            } else {
                VectorOperations::Cast(context, slice, out, selected);
            }
        }
    }

    const GroupProjection& group;
    const RowRanges& ranges;
    int64_t stream_position;
    idx_t current_offset = 0;
    std::unique_ptr<NativeParquetCursor> native;
    unique_ptr<QueryResultStream<>> stream;
    unique_ptr<DataChunk> current;
    unique_ptr<DataChunk> combined;
    std::optional<SelectionVector> relative_selection;
    std::shared_ptr<arrow::Table> arrow_table;
    ArrowTableSchema arrow_schema;
    bool arrow_schema_initialized = false;
    std::vector<std::shared_ptr<arrow::DataType>> arrow_types;
    DataChunk converted;
};

class GraphScanLocal final : public LocalTableFunctionState {
public:
    GraphScanLocal(ExecutionContext& execution, GraphScanLayout& global, std::optional<uint64_t> domain = std::nullopt)
        : execution(execution),
          layout(global),
          memory(global.memory),
          layout_name(global.LayoutName()),
          backend_name(global.BackendName()),
          connections(global.groups.size()),
          cursors(global.groups.size()),
          task(memory.get()),
          neighbors(global.vertex_chunk_size, memory.get(), domain) {}

    template <class Global>
    void Execute(ClientContext& context, Global& global, TableFunctionInput& input, DataChunk& output) {
        while (true) {
            if (!has_task) {
                context.InterruptCheck();
                PartitionAcquireResult result;
                {
                    GraphArTimingScope acquire_timer(GraphArPoint::AcquireTask);
                    result = global.Acquire(context, task, input, task_id);
                }
                if (result != PartitionAcquireResult::READY) {
                    if (result == PartitionAcquireResult::BLOCKED) input.async_result = AsyncResultType::BLOCKED;
                    output.SetChildCardinality(0);
                    return;
                }
                StartTask(context, global);
            }
            if (ReadTask<false>(context, global, output)) return;
            ResetTask(context);
            global.CompleteTask();
        }
    }

private:
    friend class HopScanGlobal;

    struct TraversalStage {
        unique_ptr<Expression> predicate;
        unique_ptr<ExpressionExecutor> executor;
        DataChunk input;
    };

    struct LoadedRows {
        SelectionVector physical;
        idx_t size = 0;
    };

    void StartTask(ClientContext& context, GraphScanLayout& global) {
        GraphArTimingScope timer(GraphArPoint::StartTask);
        global.PruneTask(context, task, root_task);
        range_index = 0;
        has_task = true;
        if (task.ranges.empty()) return;
        // Workers without a task need no vector buffers or expression executor.
        if (!initialized) {
            scan.Initialize(BufferAllocator::Get(context), global.scan_types);
            initialized = true;
            candidate_selection.Initialize(STANDARD_VECTOR_SIZE);
            if (global.excluded) mask_selection.Initialize(STANDARD_VECTOR_SIZE);
            for (const auto& filter : global.native_filters) {
                native_states.push_back(TableFilterState::Initialize(context, *filter.filter));
            }
            if (global.predicate || global.staged_predicates || !native_states.empty() || global.excluded)
                loaded_rows.resize(global.groups.size());
            if (global.staged_predicates) traversal_stages.resize(global.groups.size());
            // Evaluate independent mandatory conditions before groups used
            // only by the residual expression. Exclusion topology is first.
            for (bool early : {true, false}) {
                for (idx_t i = 0; i < global.groups.size(); ++i) {
                    const auto& group = global.groups[i];
                    if (!group.predicate_group) continue;
                    const bool independent = group.traversal_predicate || !group.filter_indices.empty() ||
                                             (global.excluded && !group.property_group);
                    if (independent == early) predicate_order.push_back(i);
                }
            }
            for (idx_t i = 0; i < global.groups.size(); ++i) {
                const auto& group = global.groups[i];
                if (!group.traversal_predicate) continue;
                auto stage = std::make_unique<TraversalStage>();
                stage->predicate = group.traversal_predicate->Copy();
                stage->executor = make_uniq<ExpressionExecutor>(context, *stage->predicate);
                vector<LogicalType> types;
                for (auto col : group.destinations) types.push_back(global.scan_types[col]);
                stage->input.InitializeEmpty(types);
                traversal_stages[i] = std::move(stage);
            }
            if (global.predicate || global.staged_predicates) filter_selection.Initialize(STANDARD_VECTOR_SIZE);
            if (global.predicate) {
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
            // Rejected batches do not return control to DuckDB for cancellation.
            context.InterruptCheck();
            position = std::max(position, task.ranges[range_index].first);
            const bool has_filters = executor || global.staged_predicates || !native_states.empty() || global.excluded;
            scan.Reset();
            const auto first_group = predicate_order.empty() ? global.groups.size() : predicate_order.front();
            auto get_cursor = [&](idx_t i, int64_t first) -> GroupCursor& {
                if (!cursors[i]) {
                    cursors[i] = std::make_unique<GroupCursor>(
                        execution, global, global.groups[i], task, i, first, connections[i], filesystem, fs_prefix,
                        has_filters && (i != first_group || !global.generated_filters.empty()));
                }
                return *cursors[i];
            };
            auto end = position + std::min<int64_t>(STANDARD_VECTOR_SIZE, task.ranges.back().second - position);
            const auto first_end = task.ranges[range_index].second;
            if (first_end < end) {
                const auto next = task.ranges[range_index + 1].first;
                if (next < end) {
                    // Only streams needed at this stage can constrain the candidate batch.
                    // Output-only files must not fragment predicate evaluation before late materialization.
                    const bool staged = global.staged_predicates || !native_states.empty() || global.excluded;
                    for (idx_t i = 0; i < task.parquet_files.size(); ++i) {
                        if (staged && i != first_group) continue;
                        const auto& file = task.parquet_files[i];
                        const auto& projection = global.groups[i];
                        if (!file || file->row_groups.empty() || !global.GroupActive(projection, root_task) ||
                            (has_filters && !projection.predicate_group))
                            continue;
                        const auto& groups = file->row_groups;
                        const auto group =
                            std::upper_bound(groups.begin(), groups.end(), position,
                                             [](int64_t row, const RowRange& range) { return row < range.second; });
                        if (group == groups.end()) continue;
                        end = std::max(first_end, std::min(end, group->second));
                        if (next >= end) break;
                    }
                    if (next < end && global.generated_filters.empty()) {
                        // The first required group would be read anyway. Use its actual decoder batch
                        // boundary, without opening late property groups or reading ahead of generated filters.
                        for (idx_t i = 0; i < global.groups.size(); ++i) {
                            const auto& group = global.groups[i];
                            if ((staged && i != first_group) || !global.GroupActive(group, root_task) ||
                                (has_filters && !group.predicate_group))
                                continue;
                            if (group.use_duck && group.file_type == graphar::FileType::PARQUET) {
                                const auto available = get_cursor(i, position).AvailableAt(context, position);
                                end = std::max(first_end, std::min(end, position + static_cast<int64_t>(available)));
                            }
                            break;
                        }
                    }
                }
                if (next >= end) end = first_end;
            }
            const auto count = static_cast<idx_t>(end - position);
            idx_t candidates = 0;
            SelectWindow(task.ranges, range_index, position, position + count, [&](int64_t lo, int64_t hi) {
                if (lo == 0 && hi == static_cast<int64_t>(count)) {
                    candidates = count;
                } else {
                    for (auto i = lo; i < hi; ++i) candidate_selection.set_index(candidates++, i);
                }
            });
            const bool sparse = candidates != count;
            const SelectionVector* physical = sparse ? &candidate_selection : nullptr;
            if (global.vid_index) {
                auto& vid = scan.data[*global.vid_index];
                vid.Sequence(task.vertex_chunk * global.vertex_chunk_size + position, 1, count);
                if (sparse) vid.Slice(candidate_selection, candidates);
            }
            if (global.empty_index) {
                scan.data[*global.empty_index].Reference(Value::BOOLEAN(false), count_t(candidates));
            }
            metrics.rows_scanned += candidates;
            auto read_group = [&](idx_t i, const SelectionVector* selection, idx_t size) {
                const auto first = selection ? position + selection->get_index(0) : position;
                // Includes creating the cursor: the Arrow backend reads its whole file there.
                GraphArTimingScope read_timer(GraphArPoint::ReadChunk);
                get_cursor(i, first).Read(context, scan, position, count, selection, size);
            };
            idx_t selected = candidates;
            SelectionVector native_selection;
            SelectionVector stage_physical;
            bool unaligned = false;
            auto row_at = [](const SelectionVector* rows, idx_t i) -> idx_t {
                return rows && rows->IsSet() ? rows->get_index(i) : i;
            };
            auto remember = [&](LoadedRows& loaded) {
                loaded.physical = SelectionVector();
                if (physical) loaded.physical.Initialize(*physical);
                loaded.size = candidates;
            };
            auto compact = [&](const SelectionVector& logical) {
                if (!selected) return;
                if (selected == candidates) {
                    native_selection = SelectionVector();
                    return;
                }
                // The native executor may return OR matches in a different
                // order. Subsequent physical reads must stay monotone.
                SelectionVector next(selected);
                for (idx_t i = 0; i < selected; ++i) next.set_index(i, row_at(physical, logical.get_index(i)));
                for (idx_t i = 1; i < selected; ++i) {
                    if (next.get_index(i - 1) <= next.get_index(i)) continue;
                    next.Sort(selected);
                    break;
                }
                stage_physical = std::move(next);
                physical = &stage_physical;
                candidates = selected;
                unaligned = true;
                native_selection = SelectionVector();
            };
            // Each loaded group remembers its own physical row mapping.
            // Align it at most once before a residual expression and once
            // for the final output, not after every independent predicate.
            auto align = [&](LoadedRows& loaded, const auto& columns) {
                if (!loaded.size || loaded.size == candidates) return;
                SelectionVector relative(candidates);
                idx_t source = 0;
                for (idx_t i = 0; i < candidates; ++i) {
                    const auto row = row_at(physical, i);
                    while (row_at(&loaded.physical, source) < row) ++source;
                    relative.set_index(i, source);
                }
                for (auto col : columns) scan.data[col].Slice(relative, candidates);
                remember(loaded);
            };
            LoadedRows generated;
            auto align_loaded = [&] {
                if (!unaligned) return;
                // Generated columns share the original candidate mapping.
                if (global.vid_index && global.empty_index) {
                    const idx_t cols[]{*global.vid_index, *global.empty_index};
                    align(generated, cols);
                } else if (global.vid_index || global.empty_index) {
                    const idx_t cols[]{global.vid_index ? *global.vid_index : *global.empty_index};
                    align(generated, cols);
                }
                for (idx_t i = 0; i < global.groups.size(); ++i) align(loaded_rows[i], global.groups[i].destinations);
                unaligned = false;
            };
            if (has_filters) {
                if (global.vid_index || global.empty_index) remember(generated);
                auto apply_filter = [&](idx_t j) {
                    GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                    ColumnSegment::FilterSelection(native_selection, scan.data[global.native_filters[j].column],
                                                   *native_states[j], candidates, selected);
                };
                for (auto j : global.generated_filters) {
                    if (!selected) break;
                    apply_filter(j);
                }
                compact(native_selection);
                for (auto i : predicate_order) {
                    if (!selected) break;
                    const auto& group = global.groups[i];
                    if (!global.GroupActive(group, root_task)) continue;
                    read_group(i, physical, candidates);
                    remember(loaded_rows[i]);
                    if (global.excluded && !group.property_group) {
                        UnifiedVectorFormat endpoints;
                        scan.data[global.next_vertex_index].ToUnifiedFormat(endpoints);
                        const auto* values = UnifiedVectorFormat::GetData<int64_t>(endpoints);
                        ChunkFrontier::Membership membership(*global.excluded);
                        // Previous stages have compacted the candidates. This group
                        // was read in that coordinate space, before its own filters.
                        idx_t kept = 0;
                        {
                            GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                            for (idx_t j = 0; j < selected; ++j) {
                                const auto index = endpoints.sel->get_index(j);
                                if (!membership.Contains(values[index])) mask_selection.set_index(kept++, j);
                            }
                        }
                        selected = kept;
                        native_selection.Initialize(mask_selection);
                    }
                    for (auto j : group.filter_indices) {
                        if (!selected) break;
                        apply_filter(j);
                    }
                    auto* stage = traversal_stages.empty() ? nullptr : traversal_stages[i].get();
                    if (selected && stage) {
                        for (idx_t j = 0; j < group.destinations.size(); ++j)
                            stage->input.data[j].Reference(scan.data[group.destinations[j]]);
                        stage->input.SetChildCardinality(candidates);
                        {
                            GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                            selected = stage->executor->SelectExpression(
                                stage->input, filter_selection, selected == candidates ? nullptr : &native_selection,
                                selected);
                        }
                        // The executor's input is a view, not another owner of decoder buffers.
                        for (auto& col : stage->input.data) col.SetBuffer({});
                        compact(filter_selection);
                    } else {
                        compact(native_selection);
                    }
                }
                if (selected && executor) {
                    align_loaded();
                    scan.SetChildCardinality(candidates);
                    {
                        GraphArTimingScope filter_timer(GraphArPoint::ApplyFilters);
                        selected = executor->SelectExpression(scan, filter_selection, nullptr, candidates);
                    }
                    compact(filter_selection);
                }
                if (selected) align_loaded();
            }
            if (selected) {
                for (idx_t i = 0; i < global.groups.size(); ++i) {
                    const auto& group = global.groups[i];
                    if (global.GroupActive(group, root_task) && (!has_filters || !group.predicate_group)) {
                        read_group(i, physical, selected);
                    }
                }
                scan.SetChildCardinality(selected);
            }
            for (auto& loaded : loaded_rows) loaded = LoadedRows{};
            position += count;
            if (!selected) continue;

            if (root_task) {
                GraphArTimingScope collect_timer(GraphArPoint::CollectNeighbors);
                UnifiedVectorFormat dst;
                scan.data[global.next_vertex_index].ToUnifiedFormat(dst);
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
                          RowRange range, std::optional<PlanningCsrOffsetChunk>& offsets,
                          std::span<const RowRange> upcoming = {}) {
        if (range == RowRange{0, width}) return {0, counts.EdgeCount(layout.adjacency, chunk)};
        if (!offsets) {
            if (!planning_offsets) {
                planning_offsets = std::make_unique<OffsetReader>(layout.edge_info, layout.prefix, layout.adjacency,
                                                                  layout.offset_function, layout.memory.get());
            }
            offsets.emplace(planning_offsets->ReadPlanningChunk(context, chunk * layout.vertex_chunk_size));
        }
        return offsets->GetRange(range.first, range.second - range.first, metrics, upcoming);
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

    //! get_metrics of a function on this scanner: the reader metrics above, then
    //! the timings of its bind data and of its scan.
    template <class BindData, class Global>
    static void GetScanMetrics(TableFunctionGetMetricsInput& input) {
        GetMetrics(input);
        auto* bind = input.bind_data ? &input.bind_data->Cast<BindData>().timings : nullptr;
        auto* run = input.global_state ? &input.global_state->Cast<Global>().timings : nullptr;
        GraphArReportTimings(input, bind, run);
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
        for (auto& loaded : loaded_rows) loaded = LoadedRows{};
        for (auto& cursor : cursors) cursor.reset();
        task = ScanTask(memory.get());
        has_task = false;
    }

    ExecutionContext execution;
    GraphScanLayout& layout;
    const std::shared_ptr<ScanMemoryResource> memory;
    const char* const layout_name;
    const char* const backend_name;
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
    SelectionVector candidate_selection;
    SelectionVector filter_selection;
    SelectionVector mask_selection;
    vector<unique_ptr<TableFilterState>> native_states;
    std::vector<idx_t> predicate_order;
    std::vector<LoadedRows> loaded_rows;
    std::vector<std::unique_ptr<TraversalStage>> traversal_stages;
    DataChunk scan;
    ChunkFrontier neighbors;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
};

}  // namespace graphar_scan
}  // namespace duckdb
