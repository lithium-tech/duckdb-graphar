#include "functions/table/degree.hpp"

#include "functions/function_base.hpp"
#include "readers/offset_reader.hpp"
#include "readers/scan_spec.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"
#include "utils/type_info.hpp"

#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/statistics/node_statistics.hpp>
#include <duckdb/storage/table/column_segment.hpp>

#include <algorithm>
#include <numeric>
#include <optional>

namespace duckdb {
namespace {

struct DegreeBindData final : GraphArBindData {
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::shared_ptr<graphar::EdgeInfo> edge_info;
    int64_t vertex_count = 0;
    bool has_src = false;
    bool has_dst = false;

    unique_ptr<FunctionData> Copy() const override { return make_uniq<DegreeBindData>(*this); }
    bool Equals(const FunctionData& other_p) const override {
        const auto& other = other_p.Cast<DegreeBindData>();
        return graph_info == other.graph_info && edge_info == other.edge_info;
    }
};

struct DegreeScanState final : GraphArGlobalState {
    explicit DegreeScanState(std::shared_ptr<graphar_scan::ScanMemoryResource> memory)
        : memory(std::move(memory)), domain(graphar_scan::RowRanges(this->memory.get())) {}

    std::shared_ptr<graphar_scan::ScanMemoryResource> memory;
    graphar_scan::VidRanges domain;
    size_t range_index = 0;
    int64_t position = 0;
    vector<column_t> columns;
    vector<idx_t> output_mapping;
    idx_t predicate_count = 0;
    std::optional<idx_t> vid_index;
    std::unique_ptr<OffsetReader> readers[2];
    vector<std::pair<idx_t, unique_ptr<TableFilterState>>> vid_filters;
    vector<std::pair<idx_t, unique_ptr<TableFilterState>>> filters;
    unique_ptr<Expression> predicate;
    unique_ptr<ExpressionExecutor> executor;
    SelectionVector predicate_selection;
    DataChunk scan;
    int64_t vertex_count = 0;
    bool runtime_membership = false;
    OperatorMetrics metrics;
    idx_t reported_groups = 0;
};

bool SelectiveChunk(const DegreeScanState& state, const OffsetReader& reader, int64_t vid) {
    if (state.runtime_membership) return true;
    const auto base = vid - vid % reader.vertex_chunk_size;
    const auto end = base + std::min(reader.vertex_chunk_size, state.vertex_count - base);
    const auto& ranges = state.domain.Ranges();
    const auto range = std::upper_bound(ranges.begin(), ranges.end(), base,
                                        [](int64_t row, const graphar_scan::RowRange& r) { return row < r.second; });
    return range == ranges.end() || range->first > base || range->second < end;
}

void ReadDegrees(ClientContext& context, DegreeScanState& state, OffsetReader& reader, int64_t start, idx_t count,
                 int64_t* output) {
    GraphArTimingScope timer(GraphArPoint::ReadDegrees);
    while (count) {
        reader.OpenTable(context, start, SelectiveChunk(state, reader, start));
        const auto local = start % reader.vertex_chunk_size;
        const auto size = std::min<idx_t>(count, reader.vertex_chunk_size - local);
        reader.ReadDegreesInCurrentTable(local, size, output, state.metrics);
        start += size;
        output += size;
        count -= size;
    }
}

void ReadColumn(ClientContext& context, DegreeScanState& state, idx_t index, idx_t count) {
    const auto column = state.columns[index];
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
    state.scan.data[*state.vid_index].ToUnifiedFormat(vids);
    const auto* values = UnifiedVectorFormat::GetData<int64_t>(vids);
    auto* out = FlatVector::GetDataMutable<int64_t>(target);
    for (idx_t pos = 0; pos < count;) {
        const auto start = values[vids.sel->get_index(pos)];
        idx_t end = pos + 1;
        while (end < count && values[vids.sel->get_index(end)] == start + static_cast<int64_t>(end - pos)) ++end;
        ReadDegrees(context, state, *reader, start, end - pos, out + pos);
        pos = end;
    }
}

void ApplyFilters(DegreeScanState& state, const vector<std::pair<idx_t, unique_ptr<TableFilterState>>>& filters,
                  SelectionVector& selection, idx_t count, idx_t& selected) {
    for (const auto& filter : filters) {
        if (!selected) break;
        ColumnSegment::FilterSelection(selection, state.scan.data[filter.first], *filter.second, count, selected);
    }
}

unique_ptr<NodeStatistics> DegreeCardinality(ClientContext& context, const FunctionData* bind_data) {
    auto& bind = bind_data->Cast<DegreeBindData>();
    GraphArStageScope stage(bind.timings, GraphArPoint::Cardinality, context);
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
    GraphArStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    bind_data->graph_info = LoadGraphInfo(file_path, context);

    auto edge_info = GetExactEdgeInfo(*bind_data->graph_info, src_type, e_type, dst_type);
    if (!edge_info) {
        throw BinderException("Edges of this type are not found");
    }
    bind_data->edge_info = edge_info;

    bind_data->has_src = edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_source);
    // The result is indexed by the source VID domain, not the destination domain.
    bind_data->has_dst = edge_info->GetSrcType() == edge_info->GetDstType() &&
                         edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_dest);

    const auto prefix = bind_data->graph_info->GetPrefix();
    auto src_vertex_info = bind_data->graph_info->GetVertexInfo(edge_info->GetSrcType());
    if (!src_vertex_info) {
        throw BinderException("Source vertex type not found");
    }
    bind_data->vertex_count = GraphArCounts(src_vertex_info, prefix).VertexCount(context);

    return_types.push_back(LogicalType::BIGINT);
    names.push_back(Identifier(GID_COLUMN_INTERNAL));
    return_types.push_back(LogicalType::BIGINT);
    names.push_back("out_degree");
    return_types.push_back(LogicalType::BIGINT);
    names.push_back("in_degree");

    {
        GraphArTimingScope analytics_timer(GraphArPoint::BindUsageAnalytics);
        usage_analytics::EmitGraphOperationEvent(context, "degree", file_path);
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
    state->domain = std::move(spec.domains[0]);
    state->domain.Intersect(
        graphar_scan::VidRanges(graphar_scan::RowRanges({{0, bind.vertex_count}}, state->memory.get())));
    if (state->domain.Empty()) return state;
    state->position = state->domain.Ranges().front().first;
    state->columns = std::move(spec.predicate_columns);
    state->predicate_count = state->columns.size();
    for (auto col : spec.output_columns) {
        state->output_mapping.push_back(graphar_scan::AddColumn(state->columns, col));
    }
    {
        GraphArTimingScope readers_timer(GraphArPoint::CreateReaders);
        shared_ptr<const TableFunction> parquet_function;
        for (auto col : state->columns) {
            if ((col == 1 && bind.has_src) || (col == 2 && bind.has_dst)) {
                const auto adjacency =
                    col == 1 ? graphar::AdjListType::ordered_by_source : graphar::AdjListType::ordered_by_dest;
                auto definition = OffsetReader::ResolveNativeFunction(
                    context, bind.edge_info->GetAdjacentList(adjacency)->GetFileType(), parquet_function);
                if (definition) parquet_function = definition;
                state->readers[col - 1] =
                    std::make_unique<OffsetReader>(bind.edge_info, bind.graph_info->GetPrefix(), adjacency,
                                                   std::move(definition), state->memory.get());
            }
        }
    }
    if (state->readers[0] || state->readers[1] ||
        std::find(state->columns.begin(), state->columns.end(), 0) != state->columns.end()) {
        state->vid_index = graphar_scan::AddColumn(state->columns, 0);
    }
    vector<LogicalType> types;
    for (auto col : state->columns) {
        types.push_back(col == COLUMN_IDENTIFIER_EMPTY ? LogicalType::BOOLEAN : LogicalType::BIGINT);
    }
    state->scan.Initialize(context, types);
    for (const auto& filter : spec.native_filters) {
        auto& filters = state->columns[filter.column] == 0 ? state->vid_filters : state->filters;
        filters.emplace_back(filter.column, TableFilterState::Initialize(context, *filter.filter));
    }
    state->predicate = std::move(spec.multi_filter);
    if (state->predicate) {
        state->executor = make_uniq<ExpressionExecutor>(context, *state->predicate);
        state->predicate_selection.Initialize(STANDARD_VECTOR_SIZE);
    }
    return state;
}

void Degree::Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
    auto& state = input.global_state->Cast<DegreeScanState>();
    GraphArStageScope stage(state.timings, GraphArPoint::Execute, context);
    const auto& ranges = state.domain.Ranges();
    while (state.range_index < ranges.size()) {
        context.InterruptCheck();
        state.scan.Reset();
        idx_t count = 0;
        while (count < STANDARD_VECTOR_SIZE && state.range_index < ranges.size()) {
            const auto& range = ranges[state.range_index];
            const auto start = state.position;
            const auto size = std::min<idx_t>(STANDARD_VECTOR_SIZE - count, range.second - start);
            if (state.vid_index) {
                auto* values = FlatVector::GetDataMutable<int64_t>(state.scan.data[*state.vid_index]) + count;
                std::iota(values, values + size, start);
            }
            count += size;
            state.position += size;
            if (state.position == range.second && ++state.range_index < ranges.size()) {
                state.position = ranges[state.range_index].first;
            }
        }
        state.scan.SetChildCardinality(count);
        idx_t selected = count;
        SelectionVector vid_selection;
        ApplyFilters(state, state.vid_filters, vid_selection, count, selected);
        if (!selected) continue;
        if (selected != count) {
            state.scan.data[*state.vid_index].Slice(vid_selection, selected);
            count = selected;
            state.scan.SetChildCardinality(count);
        }
        for (idx_t i = 0; i < state.predicate_count; ++i) ReadColumn(context, state, i, count);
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
            for (idx_t i = 0; i < state.predicate_count; ++i) state.scan.data[i].Slice(*result, selected);
            if (state.vid_index && *state.vid_index >= state.predicate_count) {
                state.scan.data[*state.vid_index].Slice(*result, selected);
            }
            state.scan.SetChildCardinality(selected);
        }
        for (idx_t i = state.predicate_count; i < state.columns.size(); ++i) ReadColumn(context, state, i, selected);
        for (idx_t i = 0; i < state.output_mapping.size(); ++i) {
            output.data[i].Reference(state.scan.data[state.output_mapping[i]]);
        }
        output.SetChildCardinality(selected);
        return;
    }
    output.SetChildCardinality(0);
}

TableFunction Degree::GetFunction() {
    TableFunction degree(Identifier("degree"), {LogicalType::VARCHAR}, Execute, Bind, InitGlobal);
    degree.cardinality = DegreeCardinality;
    // The DuckDB metrics of the offset files first, then the timings.
    degree.get_metrics = [](TableFunctionGetMetricsInput& input) {
        if (!input.global_state) return;
        auto& state = input.global_state->Cast<DegreeScanState>();
        auto& result = input.operator_metrics;
        result.row_groups_scanned += state.metrics.row_groups_scanned;
        result.bytes_scanned += state.metrics.bytes_scanned;
        result.bytes_scanned_reported |= state.metrics.bytes_scanned_reported;
        state.reported_groups += state.metrics.total_row_groups_to_scan;
        result.total_row_groups_to_scan = state.reported_groups;
        state.metrics.ResetMetrics();
        GraphArGetMetrics(input);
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
