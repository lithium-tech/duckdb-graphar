#pragma once

#include "readers/adjacency_frontier.hpp"
#include "readers/native_parquet_scan.hpp"
#include "readers/offset_reader.hpp"
#include "readers/partition_scan_queue.hpp"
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
    std::vector<idx_t> output_filter_indices;
    unique_ptr<Expression> traversal_predicate;
    bool use_duck = false;
    bool predicate_group = false;
    bool output_predicate_group = false;
    bool residual_group = false;
    bool output_residual_group = false;
    std::string sql;
};

class GraphScanLayout {
public:
    // Empty traversal has a valid local-state/metrics layout but no tasks,
    // projections, or readers.
    GraphScanLayout(std::shared_ptr<ScanMemoryResource> resource, graphar::AdjListType layout, int64_t chunk_size)
        : memory(std::move(resource)), adjacency(layout), vertex_chunk_size(chunk_size) {}

    GraphScanLayout(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                    const std::string& graph_prefix, graphar::AdjListType layout, const vector<LogicalType>& types,
                    const vector<std::string>& names, ScanSpec& spec, bool need_frontier, bool topology_only = false,
                    bool hop = false, bool prune_output = true,
                    std::shared_ptr<const ChunkFrontier> exclusions = nullptr,
                    std::optional<int64_t> known_anchor = std::nullopt)
        : memory(spec.memory),
          edge_info(info),
          prefix(graph_prefix),
          adjacency(layout),
          vertex_chunk_size(layout == graphar::AdjListType::ordered_by_source ||
                                    layout == graphar::AdjListType::unordered_by_source
                                ? info->GetSrcChunkSize()
                                : info->GetDstChunkSize()),
          excluded(std::move(exclusions)),
          output_pruning(prune_output),
          constant_anchor(known_anchor) {
        InitializeProjection(types, spec, need_frontier, hop);
        AddGroup(context, 0, 2, nullptr, info->GetAdjacentList(layout)->GetFileType(), names, topology_only);
        AddProperties(context, info->GetPropertyGroups(), 2, types.size(), names);
        FinishProjection(std::move(spec.native_filters), hop);
        if (hop && predicate && spec.traversal_safe &&
            std::count_if(groups.begin(), groups.end(), [](const auto& group) { return group.predicate_group; }) > 1) {
            auto original = std::move(predicate);
            PlanTraversal(*original);
            if (!staged_predicates) predicate = std::move(original);
        }
    }

    GraphScanLayout(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& info,
                    const std::string& graph_prefix, const vector<LogicalType>& types, const vector<std::string>& names,
                    ScanSpec& spec)
        : memory(spec.memory), vertex_info(info), prefix(graph_prefix), vertex_chunk_size(info->GetChunkSize()) {
        InitializeProjection(types, spec, false, false);
        AddProperties(context, info->GetPropertyGroups(), 1, types.size(), names);
        FinishProjection(std::move(spec.native_filters), false);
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
        auto path = GetGroupPath(group, task);
        if (path.has_error()) throw IOException(path.status().message());
        return std::make_shared<NativeParquetFile>(context, parquet_function, prefix + path.value(), group.names,
                                                   NativeParquetFile::Purpose::DATA, memory.get(), task.file_rows,
                                                   need_geometry);
    }

    void CompleteTask() {}

    bool GroupActive(const ScanTask& task, idx_t index) const {
        return task.projections.empty() || !task.projections[index].empty();
    }

    bool PredicateGroupActive(const ScanTask& task, idx_t index, bool output) const {
        if (!GroupActive(task, index)) return false;
        const auto& group = groups[index];
        if (task.proven_filters.empty()) return output ? group.output_predicate_group : group.predicate_group;
        if (output ? group.output_residual_group : group.residual_group) return true;
        const auto& filters = output ? group.output_filter_indices : group.filter_indices;
        return std::any_of(filters.begin(), filters.end(), [&](idx_t i) { return !task.Proven(i); });
    }

    bool CanSplitFile() const {
        if (groups.empty()) return false;
        for (const auto& group : groups) {
            if (!group.use_duck || group.file_type != graphar::FileType::PARQUET) return false;
        }
        return true;
    }

    const std::shared_ptr<NativeParquetFile>& GetParquet(ClientContext& context, ScanTask& task, idx_t index,
                                                         bool need_geometry = true) const {
        if (task.parquet_files.empty()) task.parquet_files.resize(groups.size());
        auto& file = task.parquet_files[index];
        if (!file) file = OpenParquet(context, groups[index], task, need_geometry);
        return file;
    }

    // Prune before sharing Parquet metadata between split tasks. The root
    // layout never uses output predicates to reject traversal candidates.
    void PruneTask(ClientContext& context, ScanTask& task) const {
        if (task.pruned) return;
        task.pruned = true;
        if (native_filters.empty()) return;
        bool may_reduce_projection = false;
        for (idx_t i = 0; i < groups.size() && !task.ranges.empty(); ++i) {
            const auto& group = groups[i];
            if (!group.use_duck || group.file_type != graphar::FileType::PARQUET ||
                (group.filter_indices.empty() && (!output_pruning || group.output_filter_indices.empty())))
                continue;
            const auto& file = GetParquet(context, task, i);
            auto prune = [&](const auto& indices) {
                for (auto j : indices) {
                    const auto& native = native_filters[j];
                    if (file->PruneRanges(context, native.group_projection, scan_types[native.column], *native.filter,
                                          task.ranges, native.stable)) {
                        if (task.proven_filters.empty()) task.proven_filters.resize(native_filters.size(), 0);
                        task.proven_filters[j] = 1;
                        may_reduce_projection |= !required_columns[native.column];
                    }
                    if (task.ranges.empty()) break;
                }
            };
            prune(group.filter_indices);
            if (output_pruning && !task.ranges.empty()) prune(group.output_filter_indices);
        }
        if (task.ranges.empty() || !may_reduce_projection) return;
        auto required = required_columns;
        for (idx_t i = 0; i < native_filters.size(); ++i) {
            if (!task.Proven(i)) required[native_filters[i].column] = true;
        }
        bool reduced = false;
        for (const auto& group : groups) {
            for (auto col : group.destinations) reduced |= !required[col];
        }
        if (!reduced) return;
        task.projections.resize(groups.size());
        for (idx_t i = 0; i < groups.size(); ++i) {
            const auto& group = groups[i];
            for (idx_t j = 0; j < group.destinations.size(); ++j) {
                if (required[group.destinations[j]]) task.projections[i].push_back(j);
            }
            if (task.projections[i].empty()) task.parquet_files[i].reset();
        }
    }

    std::vector<ScanTask> PrepareTask(ClientContext& context, ChunkTask physical, idx_t parallelism) const {
        std::vector<ScanTask> result;
        context.InterruptCheck();
        ScanTask task(std::move(physical));
        if (task.ranges.empty()) return result;
        // The queue invokes physical preparation only for a splittable
        // layout with a budget greater than one. Logical tasks have their
        // own preparation path.
        // A single candidate row cannot benefit from splitting; leave pruning to the scan worker.
        if (task.ranges.back().second - task.ranges.front().first > 1) {
            PruneTask(context, task);
            if (task.ranges.empty()) return result;
            RowRanges common(memory.get());
            const RowRanges* boundaries = nullptr;
            bool can_split = task.ranges.back().second - task.ranges.front().first > 1;
            // Already opened predicate files may rule out splitting without more metadata I/O.
            for (bool opened : {true, false}) {
                for (idx_t i = 0; can_split && i < groups.size(); ++i) {
                    if (!GroupActive(task, i)) continue;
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
            // Proofs can eliminate all projected groups after CanSplitFile.
            auto parts = can_split && boundaries ? SplitTask(task, *boundaries, parallelism) : std::vector<ChunkTask>{};
            if (!parts.empty()) {
                for (auto& part : parts) {
                    result.emplace_back(std::move(part));
                    auto& split = result.back();
                    split.parquet_files = task.parquet_files;
                    split.proven_filters = task.proven_filters;
                    split.projections = task.projections;
                    split.pruned = true;
                }
                return result;
            }
        }
        result.push_back(std::move(task));
        return result;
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
    std::shared_ptr<const ChunkFrontier> excluded;
    std::vector<GroupProjection> groups;
    shared_ptr<const TableFunction> parquet_function;
    shared_ptr<const TableFunction> offset_function;
    unique_ptr<Expression> predicate;
    unique_ptr<Expression> output_predicate;
    const bool output_pruning = true;
    const std::optional<int64_t> constant_anchor;
    std::optional<idx_t> anchor_index;
    vector<idx_t> generated_columns;
    bool staged_predicates = false;
    std::vector<NativeFilter> native_filters;
    std::vector<idx_t> generated_filters;
    std::vector<idx_t> output_generated_filters;
    std::atomic<idx_t> profiled_row_groups_to_scan{0};

private:
    vector<bool> required_columns;
    vector<bool> early_columns;
    vector<bool> late_columns;

    void FinishProjection(std::vector<NativeFilter> filters, bool hop) {
        native_filters = std::move(filters);
        for (idx_t i = 0; i < native_filters.size(); ++i) {
            auto& filter = native_filters[i];
            const auto col = filter.column;
            const bool late = hop && !filter.traversal;
            if (vid_index == col || empty_index == col || anchor_index == col) {
                (late ? output_generated_filters : generated_filters).push_back(i);
                continue;
            }
            for (auto& group : groups) {
                const auto position = std::find(group.destinations.begin(), group.destinations.end(), col);
                if (position != group.destinations.end()) {
                    filter.group_projection = position - group.destinations.begin();
                    (late ? group.output_filter_indices : group.filter_indices).push_back(i);
                    (late ? group.output_predicate_group : group.predicate_group) = true;
                    break;
                }
            }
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

    void InitializeProjection(const vector<LogicalType>& types, ScanSpec& spec, bool need_frontier, bool hop) {
        if (!prefix.empty() && prefix.back() != '/') prefix += '/';
        if (hop) {
            predicate = std::move(spec.traversal_filter);
            output_predicate = std::move(spec.multi_filter);
        } else {
            predicate = std::move(spec.multi_filter);
        }
        scan_columns = spec.predicate_columns;
        for (auto col : spec.output_columns) output_mapping.push_back(AddColumn(scan_columns, col));
        if (need_frontier || excluded) {
            const column_t next_column = adjacency == graphar::AdjListType::ordered_by_dest ? 0 : 1;
            next_vertex_index = AddColumn(scan_columns, next_column);
        }
        const column_t anchor = adjacency == graphar::AdjListType::ordered_by_dest ? 1 : 0;
        for (idx_t i = 0; i < scan_columns.size(); ++i) {
            const auto col = scan_columns[i];
            if (col == COLUMN_IDENTIFIER_EMPTY) {
                empty_index = i;
                generated_columns.push_back(i);
                scan_types.push_back(LogicalType::BOOLEAN);
            } else {
                if (vertex_info && col == 0) {
                    vid_index = i;
                    generated_columns.push_back(i);
                } else if (constant_anchor && col == anchor) {
                    anchor_index = i;
                    generated_columns.push_back(i);
                }
                scan_types.push_back(types[col]);
            }
        }
        required_columns.resize(scan_columns.size(), false);
        early_columns.resize(scan_columns.size(), false);
        late_columns.resize(scan_columns.size(), false);
        for (auto col : output_mapping) required_columns[col] = true;
        auto mark = [&](unique_ptr<Expression>& expr, vector<bool>& cols) {
            if (!expr) return;
            ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                expr, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                    required_columns[ref.Index()] = true;
                    cols[ref.Index()] = true;
                });
        };
        mark(predicate, early_columns);
        mark(output_predicate, late_columns);
        if (need_frontier || excluded) {
            required_columns[next_vertex_index] = true;
            if (excluded) early_columns[next_vertex_index] = true;
        }
    }

    void AddProperties(ClientContext& context, const graphar::PropertyGroupVector& properties, idx_t begin,
                       idx_t type_count, const vector<std::string>& names) {
        for (const auto& pg : properties) {
            if (begin >= type_count) break;
            const auto end = begin + pg->GetProperties().size();
            AddGroup(context, begin, end, pg, pg->GetFileType(), names, false);
            begin = end;
        }
    }

    void AddGroup(ClientContext& context, idx_t begin, idx_t end,
                  const std::shared_ptr<graphar::PropertyGroup>& property_group, graphar::FileType file_type,
                  const vector<std::string>& names, bool topology_only) {
        GroupProjection group;
        group.property_group = property_group;
        group.file_type = file_type;
        for (idx_t i = 0; i < scan_columns.size(); ++i) {
            const auto col = scan_columns[i];
            if (col >= begin && col < end && anchor_index != i) {
                group.columns.push_back(col - begin);
                group.names.push_back(names[col]);
                group.destinations.push_back(i);
                group.predicate_group = group.predicate_group || early_columns[i];
                group.output_predicate_group = group.output_predicate_group || late_columns[i];
            }
        }
        if (group.columns.empty()) return;
        group.residual_group = group.predicate_group;
        group.output_residual_group = group.output_predicate_group;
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
        : group(group),
          ranges(task.ranges),
          projection(task.projections.empty() ? nullptr : &task.projections[group_index]),
          stream_position(start) {
        auto& context = execution.client;
        if (group.use_duck && group.file_type == graphar::FileType::PARQUET) {
            // Splitting and pruning request metadata before execution. A full
            // unsplit scan does not need to construct a second row-group index.
            const bool full_scan = start == 0 && task.file_rows && task.ranges.size() == 1 &&
                                   task.ranges.front() == RowRange{0, *task.file_rows};
            native = std::make_unique<NativeParquetCursor>(execution,
                                                           global.GetParquet(context, task, group_index, !full_scan),
                                                           task.ranges, start, can_skip, projection);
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
                auto fs = graphar::FileSystemFromUriOrPath(global.prefix, &fs_prefix);
                if (fs.has_error()) throw IOException(fs.status().message());
                filesystem = std::move(fs).value();
            }
            graphar::util::FilterOptions options;
            auto names = group.names;
            options.columns = std::ref(names);
            auto table = filesystem->ReadFileToTable(fs_prefix + relative_path.value(), group.file_type, options);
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
            types.resize(ColumnCount());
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
            for (idx_t i = 0; i < ColumnCount(); ++i) {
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
            if (native) {
                const auto first = native->Fetch(context, *current);
                if (current->size()) stream_position = first;
            } else {
                current = stream->Fetch();
                if (stream->HasError()) throw IOException(stream->GetError());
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
        for (idx_t i = 0; i < ColumnCount(); ++i) {
            auto& out = target.data[group.destinations[projection ? (*projection)[i] : i]];
            auto slice = selection ? Vector(source.data[i], *selection, selected)
                                   : Vector(source.data[i], offset, offset + count);
            if (out.GetType() == slice.GetType()) {
                out.Reference(slice);
            } else {
                VectorOperations::Cast(context, slice, out, selected);
            }
        }
    }

    idx_t ColumnCount() const { return projection ? projection->size() : group.columns.size(); }

    const GroupProjection& group;
    const RowRanges& ranges;
    const std::vector<idx_t>* const projection;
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
                const auto result = global.Acquire(context, task, input, task_id);
                if (result != PartitionAcquireResult::READY) {
                    if (result == PartitionAcquireResult::BLOCKED) input.async_result = AsyncResultType::BLOCKED;
                    output.SetChildCardinality(0);
                    return;
                }
                StartTask(context, layout);
            }
            if (ReadTask<false>(context, layout, output)) return;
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
        vector<idx_t> columns;
    };

    struct LoadedRows {
        SelectionVector physical;
        idx_t size = 0;
    };

    void StartTask(ClientContext& context, GraphScanLayout& global) {
        global.PruneTask(context, task);
        range_index = 0;
        has_task = true;
        if (task.ranges.empty()) return;
        // Workers without a task need no vector buffers or expression executor.
        if (!initialized) {
            scan.Initialize(BufferAllocator::Get(context), global.scan_types);
            initialized = true;
            candidate_selection.Initialize(STANDARD_VECTOR_SIZE);
            if (global.excluded) mask_selection.Initialize(STANDARD_VECTOR_SIZE);
            native_states.resize(global.native_filters.size());
            if (global.predicate || global.output_predicate || global.staged_predicates || !native_states.empty() ||
                global.excluded) {
                loaded_rows.resize(global.groups.size());
            }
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
                vector<LogicalType> types;
                ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
                    stage->predicate, [&](BoundReferenceExpression& ref, unique_ptr<Expression>&) {
                        const auto col = group.destinations[ref.Index()];
                        const auto pos = std::find(stage->columns.begin(), stage->columns.end(), col);
                        if (pos == stage->columns.end()) {
                            ref.IndexMutable() = stage->columns.size();
                            stage->columns.push_back(col);
                            types.push_back(global.scan_types[col]);
                        } else {
                            ref.IndexMutable() = pos - stage->columns.begin();
                        }
                    });
                stage->executor = make_uniq<ExpressionExecutor>(context, *stage->predicate);
                stage->input.InitializeEmpty(types);
                traversal_stages[i] = std::move(stage);
            }
            for (idx_t i = 0; i < global.groups.size(); ++i) {
                if (global.groups[i].output_predicate_group) output_order.push_back(i);
            }
            if (global.predicate || global.output_predicate || global.staged_predicates)
                filter_selection.Initialize(STANDARD_VECTOR_SIZE);
            if (global.predicate) {
                predicate = global.predicate->Copy();
                executor = make_uniq<ExpressionExecutor>(context, *predicate);
            }
            if (global.output_predicate) {
                output_predicate = global.output_predicate->Copy();
                output_executor = make_uniq<ExpressionExecutor>(context, *output_predicate);
            }
        }
        task_has_filters = executor || output_executor || global.staged_predicates || global.excluded;
        for (idx_t i = 0; i < global.native_filters.size() && !task_has_filters; ++i)
            task_has_filters = !task.Proven(i);
        first_group = global.groups.size();
        if (task_has_filters) {
            for (auto i : predicate_order) {
                if (global.PredicateGroupActive(task, i, false)) {
                    first_group = i;
                    break;
                }
            }
            if (first_group == global.groups.size() && !executor) {
                if (root_task) {
                    first_group = 0;  // The topology group supplies the frontier.
                } else {
                    for (auto i : output_order) {
                        if (global.PredicateGroupActive(task, i, true)) {
                            first_group = i;
                            break;
                        }
                    }
                }
            }
        }
        position = task.ranges.front().first;
    }

    bool TaskDone() const { return range_index == task.ranges.size(); }

    template <bool detached_output>
    bool ReadTask(ClientContext& context, GraphScanLayout& global, DataChunk& output) {
        while (!TaskDone()) {
            // Rejected batches do not return control to DuckDB for cancellation.
            context.InterruptCheck();
            position = std::max(position, task.ranges[range_index].first);
            const bool has_filters = task_has_filters;
            scan.Reset();
            auto get_cursor = [&](idx_t i, int64_t first) -> GroupCursor& {
                if (!cursors[i]) {
                    cursors[i] = std::make_unique<GroupCursor>(
                        execution, global, global.groups[i], task, i, first, connections[i], filesystem, fs_prefix,
                        has_filters && (i != first_group || !global.generated_filters.empty() ||
                                        !global.output_generated_filters.empty()));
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
                    const bool staged = has_filters && (global.staged_predicates || !native_states.empty() ||
                                                        global.excluded || output_executor || root_task);
                    for (idx_t i = 0; i < task.parquet_files.size(); ++i) {
                        if (staged && i != first_group) continue;
                        const auto& file = task.parquet_files[i];
                        if (!file || file->row_groups.empty() || !global.GroupActive(task, i) ||
                            (has_filters && !global.PredicateGroupActive(task, i, false) &&
                             !global.PredicateGroupActive(task, i, true)))
                            continue;
                        const auto& groups = file->row_groups;
                        const auto group =
                            std::upper_bound(groups.begin(), groups.end(), position,
                                             [](int64_t row, const RowRange& range) { return row < range.second; });
                        if (group == groups.end()) continue;
                        end = std::max(first_end, std::min(end, group->second));
                        if (next >= end) break;
                    }
                    if (next < end && global.generated_filters.empty() && global.output_generated_filters.empty()) {
                        // The first required group would be read anyway. Use its actual decoder batch
                        // boundary, without opening late property groups or reading ahead of generated filters.
                        for (idx_t i = 0; i < global.groups.size(); ++i) {
                            const auto& group = global.groups[i];
                            if ((staged && i != first_group) || !global.GroupActive(task, i) ||
                                (has_filters && !global.PredicateGroupActive(task, i, false) &&
                                 !global.PredicateGroupActive(task, i, true)))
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
            if (global.anchor_index) {
                scan.data[*global.anchor_index].Reference(Value::BIGINT(*global.constant_anchor), count_t(candidates));
            }
            metrics.rows_scanned += candidates;
            auto read_group = [&](idx_t i, const SelectionVector* selection, idx_t size) {
                const auto first = selection ? position + selection->get_index(0) : position;
                get_cursor(i, first).Read(context, scan, position, count, selection, size);
            };
            idx_t selected = candidates;
            SelectionVector native_selection;
            SelectionVector stage_physical;
            bool unaligned = false;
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
                for (idx_t i = 0; i < selected; ++i) {
                    const auto row = logical.get_index(i);
                    next.set_index(i, physical ? physical->get_index(row) : row);
                }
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
            auto align = [&](LoadedRows& loaded, const auto& visit_columns) {
                if (!loaded.size || loaded.size == candidates) return;
                // Complete windows already use physical indices. Only an earlier
                // sparse selection needs a new vector of relative indices.
                SelectionVector relative(*physical);
                if (loaded.physical.IsSet()) {
                    relative.Initialize(candidates);
                    idx_t source = 0;
                    for (idx_t i = 0; i < candidates; ++i) {
                        const auto row = physical->get_index(i);
                        while (loaded.physical.get_index(source) < row) ++source;
                        relative.set_index(i, source);
                    }
                }
                visit_columns([&](idx_t col) { scan.data[col].Slice(relative, candidates); });
                remember(loaded);
            };
            auto visit_group = [&](idx_t i, const auto& visit) {
                const auto& destinations = global.groups[i].destinations;
                if (task.projections.empty()) {
                    for (auto col : destinations) visit(col);
                } else {
                    for (auto j : task.projections[i]) visit(destinations[j]);
                }
            };
            auto align_group = [&](idx_t i) {
                align(loaded_rows[i], [&](const auto& visit) { visit_group(i, visit); });
            };
            LoadedRows generated;
            auto align_generated = [&] {
                align(generated, [&](const auto& visit) {
                    for (auto col : global.generated_columns) visit(col);
                });
            };
            auto align_loaded = [&] {
                if (!unaligned) return;
                align_generated();
                for (idx_t i = 0; i < global.groups.size(); ++i) align_group(i);
                unaligned = false;
            };
            auto insert_neighbors = [&] {
                UnifiedVectorFormat dst;
                scan.data[global.next_vertex_index].ToUnifiedFormat(dst);
                const auto* values = UnifiedVectorFormat::GetData<int64_t>(dst);
                ChunkFrontier::Inserter insert(neighbors);
                for (idx_t i = 0; i < selected; ++i) insert.Insert(values[dst.sel->get_index(i)]);
            };
            if (has_filters) {
                if (!global.generated_columns.empty()) remember(generated);
                auto apply_filter = [&](idx_t j) {
                    if (task.Proven(j)) return;
                    if (!native_states[j]) {
                        native_states[j] = TableFilterState::Initialize(context, *global.native_filters[j].filter);
                    }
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
                    if (!global.PredicateGroupActive(task, i, false)) continue;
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
                        for (idx_t j = 0; j < selected; ++j) {
                            const auto index = endpoints.sel->get_index(j);
                            if (!membership.Contains(values[index])) mask_selection.set_index(kept++, j);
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
                        for (idx_t j = 0; j < stage->columns.size(); ++j)
                            stage->input.data[j].Reference(scan.data[stage->columns[j]]);
                        stage->input.SetChildCardinality(candidates);
                        selected = stage->executor->SelectExpression(
                            stage->input, filter_selection, selected == candidates ? nullptr : &native_selection,
                            selected);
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
                    selected = executor->SelectExpression(scan, filter_selection, nullptr, candidates);
                    compact(filter_selection);
                }
                if (selected && (root_task || output_executor || !output_order.empty() ||
                                 !global.output_generated_filters.empty())) {
                    align_loaded();
                    // The internal predicate and exclusions alone determine
                    // traversal eligibility. The output selection may only
                    // remove rows after these neighbors have been recorded.
                    if (root_task) {
                        if (!loaded_rows[0].size) {
                            read_group(0, physical, candidates);
                            remember(loaded_rows[0]);
                        }
                        insert_neighbors();
                    }
                    for (auto j : global.output_generated_filters) {
                        if (!selected) break;
                        apply_filter(j);
                    }
                    compact(native_selection);
                    for (auto i : output_order) {
                        if (!selected) break;
                        if (!global.PredicateGroupActive(task, i, true)) continue;
                        if (loaded_rows[i].size)
                            align_group(i);
                        else {
                            read_group(i, physical, candidates);
                            remember(loaded_rows[i]);
                        }
                        for (auto j : global.groups[i].output_filter_indices) {
                            if (!selected) break;
                            apply_filter(j);
                        }
                        compact(native_selection);
                    }
                    if (selected && output_executor) {
                        align_loaded();
                        scan.SetChildCardinality(candidates);
                        selected = output_executor->SelectExpression(scan, filter_selection, nullptr, candidates);
                        compact(filter_selection);
                    }
                }
                if (selected) {
                    align_loaded();
                    for (idx_t i = 0; i < global.groups.size(); ++i) {
                        if (global.GroupActive(task, i) && !loaded_rows[i].size) read_group(i, physical, selected);
                    }
                    scan.SetChildCardinality(selected);
                }
                for (auto& loaded : loaded_rows) loaded = LoadedRows{};
            } else if (selected) {
                for (idx_t i = 0; i < global.groups.size(); ++i) {
                    if (global.GroupActive(task, i)) read_group(i, physical, selected);
                }
                scan.SetChildCardinality(selected);
                if (root_task) insert_neighbors();
            }
            position += count;
            if (!selected) continue;

            for (idx_t i = 0; i < global.output_mapping.size(); ++i) {
                const auto column = global.output_mapping[i];
                auto& source = scan.data[column];
                if constexpr (detached_output) {
                    // The generated anchor owns a constant buffer, replaced (not
                    // overwritten) by Reference(Value) on the next batch. Only
                    // this buffer can be shared with a detached root output.
                    if (global.anchor_index == column)
                        output.data[i].Reference(source);
                    else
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

    // Coarse prefix narrowing has already run. A complete partition would
    // otherwise use its exact edge count, so do not open offsets for a fine
    // probe unless the count can amortize vertex-level work. Actual edge
    // savings are tested after bounded monotone mapping. Short intervals
    // never reach this guard; no extra count is read for partial intervals.
    bool AdmitEdgeMembership(GraphArCounts::Reader& counts, int64_t chunk, int64_t width, RowRange range,
                             std::optional<int64_t>& full_count) const {
        if (layout.groups.empty()) return false;
        if (range != RowRange{0, width}) return true;
        full_count = counts.EdgeCount(layout.adjacency, chunk);
        return *full_count / 2 >= width && *full_count >= STANDARD_VECTOR_SIZE;
    }

    // A complete vertex partition is represented by its count; partial ranges use CSR endpoints.
    RowRange MapEdgeRange(ClientContext& context, GraphArCounts::Reader& counts, int64_t chunk, int64_t width,
                          RowRange range, std::optional<PlanningCsrOffsetChunk>& offsets,
                          std::span<const RowRange> upcoming = {}, std::optional<int64_t> full_count = std::nullopt) {
        if (range == RowRange{0, width})
            return {0, full_count ? *full_count : counts.EdgeCount(layout.adjacency, chunk)};
        if (!offsets) {
            if (!planning_offsets) {
                planning_offsets = std::make_unique<OffsetReader>(layout.edge_info, layout.prefix, layout.adjacency,
                                                                  layout.offset_function, layout.memory.get());
            }
            offsets.emplace(planning_offsets->ReadPlanningChunk(context, chunk * layout.vertex_chunk_size));
        }
        return offsets->GetRange(range.first, range.second - range.first, metrics, upcoming);
    }

    template <class Pull, class Check>
    std::optional<RowRange> NextMembershipEdgeRange(ClientContext& context, GraphArCounts::Reader& counts,
                                                    int64_t chunk, int64_t width, int64_t base,
                                                    const std::vector<const Expression*>& expressions,
                                                    VidMembershipRanges& ranges,
                                                    std::optional<PlanningCsrOffsetChunk>& offsets,
                                                    std::optional<int64_t>& full_count, Pull pull, Check check) {
        return PlanningMembership(expressions)
            .Next(
                context, ranges, base, pull,
                [&](RowRange range) { return AdmitEdgeMembership(counts, chunk, width, range, full_count); }, check,
                layout.edge_info->GetChunkSize(),
                [&](RowRange range, std::span<const RowRange> upcoming) {
                    // The count also supplies the last offset when a fine block
                    // needs its endpoint to decide whether to retain a coarse range.
                    if (range == RowRange{width, width} && full_count) return RowRange{*full_count, *full_count};
                    return MapEdgeRange(context, counts, chunk, width, range, offsets, upcoming, full_count);
                },
                [&](RowRange range) { return offsets && offsets->NeedsLookahead(range.second); });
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
        if (std::string_view(target.backend_name) == "metadata")
            target.backend_name = backend_name;
        else if (std::string_view(backend_name) != "metadata" && std::string_view(target.backend_name) != backend_name)
            target.backend_name = "mixed";
        target.metrics.rows_scanned += metrics.rows_scanned;
        target.metrics.row_groups_scanned += metrics.row_groups_scanned;
        target.metrics.bytes_scanned += metrics.bytes_scanned;
        target.metrics.bytes_scanned_reported |= metrics.bytes_scanned_reported;
        target.metrics.total_row_groups_to_scan += metrics.total_row_groups_to_scan;
        metrics.ResetMetrics();
    }

    void ResetTask(ClientContext& context) {
        CollectMetrics(context);
        if (initialized) scan.Reset();
        // ReadTask releases loaded-row mappings before returning or continuing.
        for (auto& cursor : cursors) cursor.reset();
        task = ScanTask(memory.get());
        has_task = false;
    }

    ExecutionContext execution;
    GraphScanLayout& layout;
    const std::shared_ptr<ScanMemoryResource> memory;
    const char* const layout_name;
    const char* backend_name;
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
    bool task_has_filters = false;
    idx_t first_group = 0;
    int64_t position = 0;
    size_t range_index = 0;
    SelectionVector candidate_selection;
    SelectionVector filter_selection;
    SelectionVector mask_selection;
    vector<unique_ptr<TableFilterState>> native_states;
    std::vector<idx_t> predicate_order;
    std::vector<idx_t> output_order;
    std::vector<LoadedRows> loaded_rows;
    std::vector<std::unique_ptr<TraversalStage>> traversal_stages;
    DataChunk scan;
    ChunkFrontier neighbors;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
    unique_ptr<Expression> output_predicate;
    unique_ptr<ExpressionExecutor> output_executor;
};

}  // namespace graphar_scan
}  // namespace duckdb
