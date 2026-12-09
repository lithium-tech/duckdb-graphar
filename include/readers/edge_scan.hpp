#pragma once

#include "readers/adjacency_ranges.hpp"
#include "readers/adjacency_frontier.hpp"
#include "utils/benchmark.hpp"
#include "utils/func.hpp"

#include <arrow/compute/api.h>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/query_result_stream.hpp>
#include <duckdb/parallel/interrupt.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <graphar/reader_util.h>

#include <algorithm>
#include <functional>
#include <mutex>
#include <sstream>

namespace duckdb {
namespace graphar_scan {

// Projection from one physical file into the shared scan DataChunk.
struct GroupProjection {
    std::shared_ptr<graphar::PropertyGroup> property_group; // null = topology
    graphar::FileType file_type;
    std::vector<column_t> columns;
    std::vector<std::string> names;
    vector<idx_t> destinations;
    std::vector<idx_t> filter_indices;
    bool use_duck = false;
    bool predicate_group = false;
    std::string sql;
};

inline idx_t AddColumn(vector<column_t>& columns, column_t column) {
    const auto it = std::find(columns.begin(), columns.end(), column);
    if (it != columns.end()) {
        return it - columns.begin();
    }
    columns.push_back(column);
    return columns.size() - 1;
}

class EdgeScanLayout {
public:
    enum class AcquireResult { TASK, BLOCKED, FINISHED };
    struct NativeFilter {
        idx_t column;
        // Owned by PhysicalTableScan for the lifetime of the scan state.
        const TableFilter* filter;
    };

    EdgeScanLayout(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                   const std::string& graph_prefix, graphar::AdjListType layout,
                   const vector<LogicalType>& types, const vector<std::string>& names,
                   const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                   const Expression* filter, bool need_frontier, bool topology_only = false)
        : edge_info(info), prefix(graph_prefix), scan_columns(predicate_columns), adjacency(layout) {
        if (!prefix.empty() && prefix.back() != '/') {
            prefix += '/';
        }
        if (filter) {
            predicate = filter->Copy();
        }
        // Bound predicate references index the prefix of scan_columns.
        for (auto col : output_columns) {
            output_mapping.push_back(AddColumn(scan_columns, col));
        }
        if (need_frontier) dst_index = AddColumn(scan_columns, 1);
        for (auto col : scan_columns) {
            scan_types.push_back(types[col]);
        }

        const auto reader_mode = GraphArSettings::internal_reader_type(context);
        auto add_group = [&](idx_t begin, idx_t end, const std::shared_ptr<graphar::PropertyGroup>& property_group,
                             graphar::FileType file_type) {
            GroupProjection group;
            group.property_group = property_group;
            group.file_type = file_type;
            for (idx_t i = 0; i < scan_columns.size(); ++i) {
                const auto col = scan_columns[i];
                if (col >= begin && col < end) {
                    group.columns.push_back(col - begin);
                    group.names.push_back(names[col]);
                    group.destinations.push_back(i);
                    group.predicate_group = group.predicate_group || i < predicate_columns.size();
                }
            }
            if (!group.columns.empty()) {
                // two_hop historically supported DuckDB CSV scans as well.
                if (topology_only && file_type == graphar::FileType::CSV && reader_mode == "duckdb") {
                    group.use_duck = true;
                } else {
                    group.use_duck = GraphArSettings::use_duck_reader(context, file_type == graphar::FileType::PARQUET);
                }
                if (group.use_duck) {
                    std::ostringstream sql;
                    sql << "SELECT ";
                    for (idx_t i = 0; i < group.columns.size(); ++i) {
                        if (i) sql << ", ";
                        sql << '#' << group.columns[i] + 1;
                    }
                    if (file_type == graphar::FileType::CSV) {
                        sql << " FROM read_csv($1, header=true) LIMIT $3 OFFSET $2";
                    } else {
                        sql << " FROM read_parquet($1, file_row_number=true)"
                               " WHERE file_row_number >= $2 AND file_row_number < $3";
                    }
                    group.sql = sql.str();
                }
                groups.push_back(std::move(group));
            }
        };
        add_group(0, 2, nullptr, edge_info->GetAdjacentList(adjacency)->GetFileType());
        idx_t begin = 2;
        for (const auto& pg : edge_info->GetPropertyGroups()) {
            if (begin >= types.size()) {
                break;
            }
            const auto end = begin + pg->GetProperties().size();
            add_group(begin, end, pg, pg->GetFileType());
            begin = end;
        }
    }

    void SetNativeFilters(std::vector<NativeFilter> filters) {
        native_filters = std::move(filters);
        for (auto& group : groups) {
            for (idx_t i = 0; i < native_filters.size(); ++i) {
                if (std::find(group.destinations.begin(), group.destinations.end(), native_filters[i].column) !=
                    group.destinations.end()) group.filter_indices.push_back(i);
            }
        }
    }

    const std::shared_ptr<graphar::EdgeInfo> edge_info;
    std::string prefix;
    vector<column_t> scan_columns;
    vector<LogicalType> scan_types;
    vector<idx_t> output_mapping;
    idx_t dst_index = 0;
    std::vector<GroupProjection> groups;
    unique_ptr<Expression> predicate;
    std::vector<NativeFilter> native_filters;
    const graphar::AdjListType adjacency;
};

// Cursors use absolute file-row coordinates, independent of batch boundaries.
class GroupCursor {
public:
    GroupCursor(ClientContext& context, const EdgeScanLayout& global, const GroupProjection& group,
                const ChunkTask& task, int64_t start,
                std::unique_ptr<Connection>& connection,
                std::shared_ptr<graphar::FileSystem>& filesystem, std::string& fs_prefix)
        : group(group), stream_position(start) {
        auto relative_path = group.property_group
                                 ? global.edge_info->GetPropertyFilePath(group.property_group, global.adjacency,
                                                                        task.vertex_chunk, task.edge_chunk)
                                 : global.edge_info->GetAdjListFilePath(task.vertex_chunk, task.edge_chunk,
                                                                       global.adjacency);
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
                                     Value::BIGINT(group.file_type == graphar::FileType::CSV ? end - start : end)};
            auto submitted = connection->Submit(group.sql, parameters);
            submitted->ThrowIfError();
            stream = make_uniq<QueryResultStream<>>(std::move(submitted));
        } else {
            if (!filesystem) {
                auto fs = graphar::FileSystemFromUriOrPath(global.prefix, &fs_prefix);
                if (fs.has_error()) throw IOException(fs.status().message());
                filesystem = fs.value();
            }
            graphar::util::FilterOptions options;
            auto names = group.names;
            options.columns = std::ref(names);
            auto table = filesystem->ReadFileToTable(fs_prefix + relative_path.value(), group.file_type, options);
            context.InterruptCheck();
            if (table.has_error()) throw IOException(table.status().message());
            arrow_table = table.value();
            // Arrow Slice() may truncate an out-of-range slice.
            if (arrow_table->num_rows() < end) {
                throw IOException("GraphAr physical chunk ended before its CSR range");
            }
            // The low-level read bypasses GraphAr's schema-aware property reader.
            if (group.property_group) {
                const auto& properties = group.property_group->GetProperties();
                for (idx_t i = 0; i < group.columns.size(); ++i) {
                    const auto& property = properties[group.columns[i]];
                    auto type = graphar::DataType::DataTypeToArrowDataType(property.type);
                    if (property.cardinality != graphar::Cardinality::SINGLE) {
                        type = arrow::list(type);
                    }
                    const auto& column = arrow_table->column(i);
                    if (column->type()->Equals(type)) continue;
                    auto cast = arrow::compute::Cast(arrow::Datum(column), type);
                    if (!cast.ok()) throw IOException(cast.status().ToString());
                    auto cast_table = arrow_table->SetColumn(i, arrow_table->field(i)->WithType(type),
                                                             cast.ValueUnsafe().chunked_array());
                    if (!cast_table.ok()) throw IOException(cast_table.status().ToString());
                    arrow_table = cast_table.ValueUnsafe();
                }
            }
            InitializeArrowTableSchema(*arrow_table, arrow_schema, context);
            for (idx_t i = 0; i < group.columns.size(); ++i) arrow_columns.push_back(i);
        }
    }

    void Read(ClientContext& context, DataChunk& target, int64_t position, idx_t count) {
        if (arrow_table) {
            converted.Reset();
            ConvertArrowTableToDataChunk(*arrow_table->Slice(position, count), converted, arrow_columns, context,
                                         arrow_schema);
            Reference(context, target, converted, 0, count);
            return;
        }

        while (stream_position < position) {
            const auto skip = std::min<idx_t>(position - stream_position, Available(context));
            Advance(skip);
        }
        if (Available(context) >= count) {
            Reference(context, target, *current, current_offset, count);
            Advance(count);
            return;
        }
        // Assemble one physical window across differing vector boundaries.
        if (!combined) {
            combined = make_uniq<DataChunk>();
            combined->Initialize(context, current->GetTypes());
        } else {
            combined->Reset();
        }
        DataChunk slice;
        slice.InitializeEmpty(current->GetTypes());
        while (combined->size() < count) {
            const auto n = std::min<idx_t>(count - combined->size(), Available(context));
            slice.Slice(*current, current_offset, current_offset + n);
            combined->Append(slice);
            Advance(n);
        }
        Reference(context, target, *combined, 0, count);
    }

private:
    idx_t Available(ClientContext& context) {
        if (!current || current_offset == current->size()) {
            context.InterruptCheck();
            current = stream->Fetch();
            context.InterruptCheck();
            current_offset = 0;
            if (stream->HasError()) throw IOException(stream->GetError());
            if (!current || current->size() == 0) {
                throw IOException("GraphAr physical chunk ended before its CSR range");
            }
        }
        return current->size() - current_offset;
    }

    void Advance(idx_t count) {
        current_offset += count;
        stream_position += count;
    }

    void Reference(ClientContext& context, DataChunk& target, const DataChunk& source,
                   idx_t offset, idx_t count) const {
        for (idx_t i = 0; i < group.columns.size(); ++i) {
            auto& out = target.data[group.destinations[i]];
            Vector slice(source.data[i], offset, offset + count);
            if (out.GetType() == slice.GetType()) out.Reference(slice);
            else VectorOperations::Cast(context, slice, out, count);
        }
    }

    const GroupProjection& group;
    int64_t stream_position;
    idx_t current_offset = 0;
    unique_ptr<QueryResultStream<>> stream;
    unique_ptr<DataChunk> current;
    unique_ptr<DataChunk> combined;
    std::shared_ptr<arrow::Table> arrow_table;
    ArrowTableSchema arrow_schema;
    std::vector<column_t> arrow_columns;
    DataChunk converted;
};

class EdgeScanLocal final : public LocalTableFunctionState {
public:
    explicit EdgeScanLocal(const EdgeScanLayout& global)
        : connections(global.groups.size()), cursors(global.groups.size()),
          neighbors(global.edge_info->GetSrcChunkSize()) {
    }

    template <class Global>
    void Execute(ClientContext& context, Global& global, TableFunctionInput& input, DataChunk& output) {
        while (true) {
            // Rejected windows do not return control to DuckDB for cancellation.
            context.InterruptCheck();
            if (!has_task) {
                const auto acquired = global.Acquire(task, root_task, input, task_id);
                if (acquired != EdgeScanLayout::AcquireResult::TASK) {
                    output.SetChildCardinality(0);
                    if (acquired == EdgeScanLayout::AcquireResult::BLOCKED) {
                        input.async_result = SourceResultType::BLOCKED;
                    }
                    return;
                }
                // Parked workers need no vector buffers or expression executor.
                if (scan.ColumnCount() == 0) {
                    scan.Initialize(context, global.scan_types);
                    candidate_selection.Initialize(STANDARD_VECTOR_SIZE);
                    for (const auto& filter : global.native_filters) {
                        native_states.push_back(TableFilterState::Initialize(context, *filter.filter));
                    }
                    if (global.predicate) {
                        filter_selection.Initialize(STANDARD_VECTOR_SIZE);
                        predicate = global.predicate->Copy();
                        executor = make_uniq<ExpressionExecutor>(context, *predicate);
                    }
                }
                has_task = true;
                range_index = 0;
                position = task.ranges.front().first;
            }
            if (range_index == task.ranges.size()) {
                for (auto& cursor : cursors) cursor.reset();
                global.Complete(context, root_task, neighbors);
                has_task = false;
                continue;
            }
            // Do not evaluate predicates outside the CSR selection.
            position = std::max(position, task.ranges[range_index].first);
            const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, task.ranges.back().second - position);
            idx_t selected = 0;
            SelectWindow(task.ranges, range_index, position, position + count, [&](int64_t lo, int64_t hi) {
                if (lo == 0 && hi == static_cast<int64_t>(count)) {
                    selected = count;
                } else {
                    for (auto i = lo; i < hi; ++i) candidate_selection.set_index(selected++, i);
                }
            });
            scan.Reset();
            auto read_group = [&](idx_t i) {
                if (!cursors[i]) {
                    cursors[i] = std::make_unique<GroupCursor>(context, global, global.groups[i], task, position,
                                                               connections[i], filesystem, fs_prefix);
                }
                cursors[i]->Read(context, scan, position, count);
            };
            const SelectionVector* selection = &candidate_selection;
            const bool has_filters = executor || !native_states.empty();
            if (has_filters) {

                SelectionVector native_selection;
                if (selected != count) native_selection.Initialize(candidate_selection);
                for (idx_t i = 0; i < global.groups.size() && selected; ++i) {
                    const auto& group = global.groups[i];
                    if (!group.predicate_group) continue;
                    read_group(i);
                    for (auto j : group.filter_indices) {
                        if (!selected) break;
                        ColumnSegment::FilterSelection(native_selection, scan.data[global.native_filters[j].column],
                                                       *native_states[j], count, selected);
                    }
                }
                if (selected && executor) {
                    scan.SetChildCardinality(count);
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
                for (idx_t i = 0; i < global.groups.size(); ++i) {
                    if (!has_filters || !global.groups[i].predicate_group) read_group(i);
                }
                scan.SetChildCardinality(count);
                if (selected != count) scan.Slice(*selection, selected);
            }
            position += count;
            if (!selected) continue;

            if (root_task) {
                UnifiedVectorFormat dst;
                scan.data[global.dst_index].ToUnifiedFormat(dst);
                // GraphAr writer validation does not guarantee non-NULL destination IDs.
                if (dst.validity.CanHaveNull()) {
                    for (idx_t i = 0; i < selected; ++i) {
                        if (!dst.validity.RowIsValid(dst.sel->get_index(i))) {
                            throw IOException("GraphAr destination vertex index cannot be NULL");
                        }
                    }
                }
                const auto* values = UnifiedVectorFormat::GetData<int64_t>(dst);
                for (idx_t i = 0; i < selected; ++i) {
                    const auto index = dst.sel->get_index(i);
                    neighbors.Insert(values[index]);
                }
            }
            for (idx_t i = 0; i < global.output_mapping.size(); ++i) {
                output.data[i].Reference(scan.data[global.output_mapping[i]]);
            }
            output.SetChildCardinality(selected);
            return;
        }
    }

    idx_t TaskId() const { return task_id; }

private:
    // Each stream requires its own connection, which must outlive the cursor.
    std::vector<std::unique_ptr<Connection>> connections;
    std::shared_ptr<graphar::FileSystem> filesystem;
    std::string fs_prefix;
    std::vector<std::unique_ptr<GroupCursor>> cursors;
    ChunkTask task;
    idx_t task_id = 0;
    bool has_task = false;
    bool root_task = false;
    int64_t position = 0;
    size_t range_index = 0;
    SelectionVector candidate_selection;
    SelectionVector filter_selection;
    SelectionVector result_selection;
    vector<unique_ptr<TableFilterState>> native_states;
    DataChunk scan;
    ChunkFrontier neighbors;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
};

} // namespace graphar_scan
} // namespace duckdb
