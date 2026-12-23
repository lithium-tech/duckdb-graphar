#include "functions/table/degree.hpp"

#include "readers/offset_reader.hpp"
#include "readers/scan_spec.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"
#include "utils/type_info.hpp"

#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/statistics/node_statistics.hpp>
#include <duckdb/storage/table/column_segment.hpp>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <numeric>
#include <optional>

namespace duckdb {
namespace {

struct DegreeBindData final : TableFunctionData {
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::shared_ptr<graphar::EdgeInfo> edge_info;
    int64_t vertex_count = 0;
    bool has_src = false;
    bool has_dst = false;
    //! Timed points of bind and cardinality, which get a const bind data.
    mutable GraphArTimings timings;

    unique_ptr<FunctionData> Copy() const override { return make_uniq<DegreeBindData>(*this); }
    bool Equals(const FunctionData& other_p) const override {
        const auto& other = other_p.Cast<DegreeBindData>();
        return graph_info == other.graph_info && edge_info == other.edge_info;
    }
};

struct DegreeScanState final : GlobalTableFunctionState {
    explicit DegreeScanState(std::shared_ptr<graphar_scan::ScanMemoryResource> memory) : memory(std::move(memory)) {}

    idx_t MaxThreads() const override { return max_threads; }

    std::shared_ptr<graphar_scan::ScanMemoryResource> memory;
    std::optional<graphar_scan::VidPartitions> partitions;
    std::mutex partition_lock;
    int64_t next_partition = 0;
    idx_t max_threads = 1;
    vector<column_t> columns;
    vector<idx_t> output_mapping;
    vector<LogicalType> types;
    idx_t predicate_count = 0;
    std::optional<idx_t> vid_index;
    // nullopt: unused column; nullptr: Arrow; otherwise: native Parquet.
    std::optional<shared_ptr<const TableFunction>> reader_functions[2];
    std::vector<graphar_scan::NativeFilter> native_filters;
    unique_ptr<Expression> predicate;
    int64_t vertex_count = 0;
    bool runtime_membership = false;
    std::atomic<idx_t> reported_groups{0};
    //! Timed points of init and execute, shared by every worker.
    GraphArTimings timings;
};

struct DegreeScanLocal final : LocalTableFunctionState {
    explicit DegreeScanLocal(DegreeScanState& global) : memory(global.memory) {}

    std::shared_ptr<graphar_scan::ScanMemoryResource> memory;
    std::optional<graphar_scan::VidPartitions::Selection> partition;
    idx_t task_id = 0;
    int64_t position = 0;
    int64_t end = 0;
    std::optional<OffsetReader> readers[2];
    vector<std::pair<idx_t, unique_ptr<TableFilterState>>> vid_filters;
    vector<std::pair<idx_t, unique_ptr<TableFilterState>>> filters;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
    SelectionVector predicate_selection;
    DataChunk scan;
    OperatorMetrics metrics;
    bool initialized = false;
};

bool SelectiveChunk(const DegreeScanState& state, const OffsetReader& reader, int64_t vid) {
    if (state.runtime_membership) return true;
    const auto base = vid - vid % reader.vertex_chunk_size;
    const auto end = base + std::min(reader.vertex_chunk_size, state.vertex_count - base);
    const auto ranges = state.partitions->Ranges();
    const auto range = std::upper_bound(ranges.begin(), ranges.end(), base,
                                        [](int64_t row, const graphar_scan::RowRange& r) { return row < r.second; });
    // A single contiguous range (including a suffix) can stream from its first
    // requested row. Reserve group-selective access for disjoint ranges.
    return range != ranges.end() && range->first < end && range + 1 != ranges.end() && (range + 1)->first < end;
}

void ReadDegrees(ClientContext& context, const DegreeScanState& global, DegreeScanLocal& state, OffsetReader& reader,
                 int64_t start, idx_t count, int64_t* output) {
    GraphArTimingScope timer(GraphArPoint::ReadDegrees);
    while (count) {
        reader.OpenTable(context, start, [&] { return SelectiveChunk(global, reader, start); });
        const auto local = start % reader.vertex_chunk_size;
        const auto size = std::min<idx_t>(count, reader.vertex_chunk_size - local);
        reader.ReadDegreesInCurrentTable(local, size, output, state.metrics);
        start += size;
        output += size;
        count -= size;
    }
}

void ReadColumn(ClientContext& context, const DegreeScanState& global, DegreeScanLocal& state, idx_t index,
                idx_t count) {
    const auto column = global.columns[index];
    auto& target = state.scan.data[index];
    if (column == 0) return;
    if (column == COLUMN_IDENTIFIER_EMPTY) {
        target.Reference(Value::BOOLEAN(false), count_t(count));
        return;
    }
    auto& reader = state.readers[column - 1];
    if (!reader) {
        target.Reference(Value(LogicalType::BIGINT), count_t(count));
        return;
    }
    UnifiedVectorFormat vids;
    state.scan.data[*global.vid_index].ToUnifiedFormat(vids);
    const auto* values = UnifiedVectorFormat::GetData<int64_t>(vids);
    auto* out = FlatVector::GetDataMutable<int64_t>(target);
    for (idx_t pos = 0; pos < count;) {
        const auto start = values[vids.sel->get_index(pos)];
        idx_t end = pos + 1;
        while (end < count && values[vids.sel->get_index(end)] == start + static_cast<int64_t>(end - pos)) ++end;
        ReadDegrees(context, global, state, *reader, start, end - pos, out + pos);
        pos = end;
    }
}

void ApplyFilters(DegreeScanLocal& state, const vector<std::pair<idx_t, unique_ptr<TableFilterState>>>& filters,
                  SelectionVector& selection, idx_t count, idx_t& selected) {
    for (const auto& filter : filters) {
        if (!selected) break;
        ColumnSegment::FilterSelection(selection, state.scan.data[filter.first], *filter.second, count, selected);
    }
}

unique_ptr<NodeStatistics> DegreeCardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bind = bind_data->Cast<DegreeBindData>();
    GraphArPlanStageScope stage(bind.timings, GraphArPoint::Cardinality, context);
    const auto count = bind.vertex_count;
    return make_uniq<NodeStatistics>(count, count);
}

}  // namespace

unique_ptr<FunctionData> Degree::Bind(ClientContext& context, TableFunctionBindInput& input,
                                      vector<LogicalType>& return_types, vector<Identifier>& names) {
    const auto file_path = StringValue::Get(input.inputs[0]);
    const std::string src_type = StringValue::Get(input.named_parameters.at("src"));
    const std::string dst_type = StringValue::Get(input.named_parameters.at("dst"));
    const std::string e_type = StringValue::Get(input.named_parameters.at("type"));

    auto bind_data = make_uniq<DegreeBindData>();
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    bind_data->graph_info = LoadGraphInfo(file_path, context);

    auto& edge_info = bind_data->edge_info;
    edge_info = GetExactEdgeInfo(*bind_data->graph_info, src_type, e_type, dst_type);
    if (!edge_info) {
        throw BinderException("Edges of this type are not found");
    }

    bind_data->has_src = edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_source);
    // The result is indexed by the source VID domain, not the destination domain.
    bind_data->has_dst = edge_info->GetSrcType() == edge_info->GetDstType() &&
                         edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_dest);

    const auto& prefix = bind_data->graph_info->GetPrefix();
    auto src_vertex_info = bind_data->graph_info->GetVertexInfo(edge_info->GetSrcType());
    if (!src_vertex_info) {
        throw BinderException("Source vertex type not found");
    }
    bind_data->vertex_count = GraphArCounts::ReadVertexCount(context, src_vertex_info, prefix);

    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(GID_COLUMN_INTERNAL));
    return_types.push_back(LogicalType::BIGINT);
    names.push_back("out_degree");
    return_types.push_back(LogicalType::BIGINT);
    names.push_back("in_degree");

    {
        GraphArTimingScope analytics_timer(GraphArPoint::BindUsageAnalytics);
        usage_analytics::EmitGraphOperationEvent(context, "degree", [&]() -> const auto& { return file_path; });
    }

    return bind_data;
}

unique_ptr<GlobalTableFunctionState> Degree::InitGlobal(ClientContext& context, TableFunctionInitInput& input) {
    const auto& bind = input.bind_data->Cast<DegreeBindData>();
    auto spec = graphar_scan::BuildScanSpec(context, input, 1);
    auto state = make_uniq<DegreeScanState>(spec.memory);
    GraphArStageScope stage(state->timings, GraphArPoint::Init, context);
    state->vertex_count = bind.vertex_count;
    state->runtime_membership = !spec.membership[0].empty();
    auto domain = std::move(spec.domains[0]);
    domain.Intersect(graphar_scan::VidRanges(graphar_scan::RowRanges({{0, bind.vertex_count}}, state->memory.get())));
    if (domain.Empty()) return state;
    state->columns = std::move(spec.predicate_columns);
    state->predicate_count = state->columns.size();
    for (auto col : spec.output_columns) {
        state->output_mapping.push_back(graphar_scan::AddColumn(state->columns, col));
    }
    const auto workers = context.db->NumberOfThreads();
    bool serial = workers <= 1;
    int64_t partition_size = 0;
    shared_ptr<const TableFunction> parquet_function;
    for (auto col : state->columns) {
        if ((col == 1 && bind.has_src) || (col == 2 && bind.has_dst)) {
            const auto adjacency =
                col == 1 ? graphar::AdjListType::ordered_by_source : graphar::AdjListType::ordered_by_dest;
            const auto width = col == 1 ? bind.edge_info->GetSrcChunkSize() : bind.edge_info->GetDstChunkSize();
            auto definition = OffsetReader::ResolveNativeFunction(
                context, bind.edge_info->GetAdjacentList(adjacency)->GetFileType(), parquet_function);
            if (definition) {
                parquet_function = definition;
            } else {
                // The SDK materializes an entire offset file outside DuckDB's memory budget.
                serial = true;
            }
            state->reader_functions[col - 1].emplace(std::move(definition));
            // Align tasks to the largest active layout. A chunk of the smaller layout
            // intersects at most two tasks; a common multiple can collapse all parallelism.
            partition_size = std::max(partition_size, width);
        }
    }
    if (state->reader_functions[0] || state->reader_functions[1] ||
        std::find(state->columns.begin(), state->columns.end(), 0) != state->columns.end()) {
        state->vid_index = graphar_scan::AddColumn(state->columns, 0);
    }
    for (auto col : state->columns) {
        state->types.push_back(col == COLUMN_IDENTIFIER_EMPTY ? LogicalType::BOOLEAN : LogicalType::BIGINT);
    }
    state->native_filters = std::move(spec.native_filters);
    state->predicate = std::move(spec.multi_filter);
    if (serial) {
        partition_size = bind.vertex_count;
    } else if (!partition_size) {
        partition_size = graphar_scan::LogicalTaskSize(bind.vertex_count, workers);
    }
    // Group small tasks without splitting a chunk of the largest active layout.
    if (partition_size < STANDARD_VECTOR_SIZE) {
        const auto width = static_cast<int64_t>(STANDARD_VECTOR_SIZE);
        partition_size *= width / partition_size + (width % partition_size != 0);
    }
    state->partitions.emplace(std::move(domain), bind.vertex_count, partition_size);
    state->max_threads = std::max<idx_t>(1, std::min<idx_t>(state->partitions->Count(), workers));
    return state;
}

unique_ptr<LocalTableFunctionState> Degree::InitLocal(ExecutionContext& context, TableFunctionInitInput&,
                                                      GlobalTableFunctionState* global) {
    auto& scan = global->Cast<DegreeScanState>();
    GraphArStageScope stage(scan.timings, GraphArPoint::InitLocal, context.client);
    return make_uniq<DegreeScanLocal>(scan);
}

void Degree::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& global = input.global_state->Cast<DegreeScanState>();
    auto& state = input.local_state->Cast<DegreeScanLocal>();
    GraphArStageScope stage(global.timings, GraphArPoint::Execute, context);
    while (global.partitions) {
        context.InterruptCheck();
        if (!state.partition || (state.position == state.end && state.partition->first == state.partition->last)) {
            std::lock_guard<std::mutex> guard(global.partition_lock);
            if (global.next_partition == global.partitions->Count()) break;
            state.partition = global.partitions->Reserve();
            state.task_id = global.next_partition++;
            state.position = state.end = 0;
        }
        if (!state.initialized) {
            // Each worker creates its readers on its first call.
            GraphArTimingScope readers_timer(GraphArPoint::CreateReaders);
            const auto& bind = input.bind_data->Cast<DegreeBindData>();
            for (idx_t i = 0; i < 2; ++i) {
                if (!global.reader_functions[i]) continue;
                const auto adjacency =
                    i == 0 ? graphar::AdjListType::ordered_by_source : graphar::AdjListType::ordered_by_dest;
                state.readers[i].emplace(bind.edge_info, bind.graph_info->GetPrefix(), adjacency,
                                         *global.reader_functions[i], state.memory.get());
            }
            state.scan.Initialize(BufferAllocator::Get(context), global.types);
            for (const auto& filter : global.native_filters) {
                auto& filters = global.columns[filter.column] == 0 ? state.vid_filters : state.filters;
                filters.emplace_back(filter.column, TableFilterState::Initialize(context, *filter.filter));
            }
            if (global.predicate) {
                state.predicate = global.predicate->Copy();
                state.executor = make_uniq<ExpressionExecutor>(context, *state.predicate);
                state.predicate_selection.Initialize(STANDARD_VECTOR_SIZE);
            }
            state.initialized = true;
        }
        state.scan.Reset();
        idx_t count = 0;
        while (count < STANDARD_VECTOR_SIZE) {
            if (state.position == state.end) {
                graphar_scan::RowRange range;
                if (!global.partitions->NextRange(*state.partition, range)) break;
                const auto base = global.partitions->Base(state.partition->chunk);
                state.position = base + range.first;
                state.end = base + range.second;
            }
            const auto size = std::min<idx_t>(STANDARD_VECTOR_SIZE - count, state.end - state.position);
            if (global.vid_index) {
                auto* values = FlatVector::GetDataMutable<int64_t>(state.scan.data[*global.vid_index]) + count;
                std::iota(values, values + size, state.position);
            }
            count += size;
            state.position += size;
        }
        if (!count) continue;
        state.scan.SetChildCardinality(count);
        idx_t selected = count;
        SelectionVector vid_selection;
        ApplyFilters(state, state.vid_filters, vid_selection, count, selected);
        if (!selected) continue;
        if (selected != count) {
            state.scan.data[*global.vid_index].Slice(vid_selection, selected);
            count = selected;
            state.scan.SetChildCardinality(count);
        }
        for (idx_t i = 0; i < global.predicate_count; ++i) ReadColumn(context, global, state, i, count);
        SelectionVector selection;
        ApplyFilters(state, state.filters, selection, count, selected);
        const SelectionVector* result = &selection;
        if (selected && state.executor) {
            selected = state.executor->SelectExpression(state.scan, state.predicate_selection,
                                                        selected == count ? nullptr : &selection, selected);
            result = &state.predicate_selection;
        }
        if (!selected) continue;
        if (selected != count) {
            for (idx_t i = 0; i < global.predicate_count; ++i) state.scan.data[i].Slice(*result, selected);
            if (global.vid_index && *global.vid_index >= global.predicate_count) {
                state.scan.data[*global.vid_index].Slice(*result, selected);
            }
            state.scan.SetChildCardinality(selected);
        }
        for (idx_t i = global.predicate_count; i < global.columns.size(); ++i) {
            ReadColumn(context, global, state, i, selected);
        }
        for (idx_t i = 0; i < global.output_mapping.size(); ++i) {
            output.data[i].Reference(state.scan.data[global.output_mapping[i]]);
        }
        output.SetChildCardinality(selected);
        return;
    }
    // Degree values are copied into the output vectors. No result borrows CSR storage.
    for (auto& reader : state.readers) reader.reset();
    output.SetChildCardinality(0);
}

TableFunction Degree::GetFunction() {
    TableFunction degree(Identifier("degree"), {LogicalType::VARCHAR}, Execute, Bind, InitGlobal);
    degree.cardinality = DegreeCardinality;
    degree.init_local = InitLocal;
    degree.get_partition_data = [](ClientContext&, TableFunctionGetPartitionInput& input) {
        return OperatorPartitionData(input.local_state->Cast<DegreeScanLocal>().task_id);
    };
    // The DuckDB metrics of the offset files first, then the timings.
    degree.get_metrics = [](TableFunctionGetMetricsInput& input) {
        if (!input.local_state || !input.global_state) return;
        auto& state = input.local_state->Cast<DegreeScanLocal>();
        auto& global = input.global_state->Cast<DegreeScanState>();
        auto& result = input.operator_metrics;
        result.row_groups_scanned += state.metrics.row_groups_scanned;
        result.bytes_scanned += state.metrics.bytes_scanned;
        result.bytes_scanned_reported |= state.metrics.bytes_scanned_reported;
        const auto groups = state.metrics.total_row_groups_to_scan;
        result.total_row_groups_to_scan = global.reported_groups.fetch_add(groups, std::memory_order_relaxed) + groups;
        state.metrics.ResetMetrics();
        GraphArReportTimings(input, &input.bind_data->Cast<DegreeBindData>().timings, &global.timings);
    };
    degree.filter_pushdown = true;
    degree.filter_prune = true;
    degree.projection_pushdown = true;
    degree.get_virtual_columns = graphar_scan::ScanVirtualColumns;
    degree.GetSignature().AddKeywordOnly("src", LogicalType::VARCHAR);
    degree.GetSignature().AddKeywordOnly("dst", LogicalType::VARCHAR);
    degree.GetSignature().AddKeywordOnly("type", LogicalType::VARCHAR);
    return degree;
}

void Degree::Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunction()); }

}  // namespace duckdb
