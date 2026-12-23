#include "functions/table/shortest_path.hpp"

#include "functions/table/read_base.hpp"
#include "readers/adjacency_parents.hpp"
#include "readers/scan_memory.hpp"
#include "storage/graphar_catalog.hpp"
#include "storage/graphar_table_entry.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"
#include "utils/pua_init.hpp"

#include <duckdb/common/named_parameter_map.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/parser/qualified_name.hpp>
#include <duckdb/planner/binder.hpp>

#include <graphar/high-level/graph_reader.h>

#include <algorithm>
#include <deque>
#include <limits>
#include <numeric>
#include <optional>
#include <queue>

namespace duckdb {
namespace {

struct ShortestPathBindData final : TableFunctionData {
    std::string table_name;
    graphar::IdType start_id = 0;
    graphar::IdType end_id = 0;
    std::shared_ptr<graphar::EdgeInfo> edge_info;
    std::shared_ptr<graphar::GraphInfo> graph_info;
    std::shared_ptr<graphar::VertexInfo> vertex_info;
    //! Timed points of bind, which gets a const bind data afterwards.
    mutable GraphArTimings timings;

    unique_ptr<FunctionData> Copy() const override { return make_uniq<ShortestPathBindData>(*this); }
    bool Equals(const FunctionData& other_p) const override {
        const auto& other = other_p.Cast<ShortestPathBindData>();
        return start_id == other.start_id && end_id == other.end_id && graph_info == other.graph_info &&
               edge_info == other.edge_info && vertex_info == other.vertex_info;
    }
};

struct ShortestPathGlobalState final : GlobalTableFunctionState {
    explicit ShortestPathGlobalState(ClientContext& context) : memory(context), path(&memory) {}
    graphar_scan::ScanMemoryResource memory;
    std::pmr::vector<graphar::IdType> path;
    idx_t current_step = 0;
    //! Timed points of init (the search) and execute.
    GraphArTimings timings;
};

void ShortestPathMetrics(TableFunctionGetMetricsInput& input) {
    auto* bind = input.bind_data ? &input.bind_data->Cast<ShortestPathBindData>().timings : nullptr;
    auto* run = input.global_state ? &input.global_state->Cast<ShortestPathGlobalState>().timings : nullptr;
    GraphArReportTimings(input, bind, run);
}

}  // namespace

unique_ptr<FunctionData> ShortestPath::BindGraphPath(ClientContext& context, TableFunctionBindInput& input,
                                                     vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<ShortestPathBindData>();
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    bind_data->start_id = input.inputs[0].GetValue<graphar::IdType>();
    bind_data->end_id = input.inputs[1].GetValue<graphar::IdType>();

    // Graph-path signature: file_path + named params (src, type, dst).
    const auto file_path = StringValue::Get(input.inputs[2]);
    const auto src_type = StringValue::Get(input.named_parameters.at("src"));
    const auto e_type = StringValue::Get(input.named_parameters.at("type"));
    const auto dst_type = StringValue::Get(input.named_parameters.at("dst"));

    // Load graph info from YAML path directly (no catalog lookup)
    bind_data->graph_info = LoadGraphInfo(file_path, context);
    bind_data->table_name = file_path;

    // Get edge info by type names
    auto& edge_info = bind_data->edge_info;
    edge_info = GetExactEdgeInfo(*bind_data->graph_info, src_type, e_type, dst_type);
    if (!edge_info) {
        throw BinderException("Edges of this type are not found: " + src_type + "_" + e_type + "_" + dst_type);
    }

    const auto& src_vtype = edge_info->GetSrcType();
    const auto& dst_vtype = edge_info->GetDstType();
    if (src_vtype != dst_vtype) {
        throw InvalidInputException(
            "Shortest path requires same vertex type for source and destination. "
            "Got src=" +
            src_vtype + ", dst=" + dst_vtype);
    }
    if (!edge_info->IsDirected()) {
        throw InvalidInputException(
            "Shortest path algorithm only supports directed graphs. "
            "Edge type '" +
            edge_info->GetEdgeType() + "' is undirected.");
    }
    bind_data->vertex_info = bind_data->graph_info->GetVertexInfo(src_vtype);
    if (!bind_data->vertex_info) {
        throw InvalidInputException("Failed to get vertex info for type: " + src_vtype);
    }

    return_types = {LogicalType::BIGINT, LogicalType::BIGINT};
    names = {"step_number", "_graphArVertexIndex"};

    return std::move(bind_data);
}

unique_ptr<FunctionData> ShortestPath::BindCatalog(ClientContext& context, TableFunctionBindInput& input,
                                                   vector<LogicalType>& return_types, vector<Identifier>& names) {
    auto bind_data = make_uniq<ShortestPathBindData>();
    GraphArPlanStageScope stage(bind_data->timings, GraphArPoint::Bind, context);
    bind_data->start_id = input.inputs[0].GetValue<graphar::IdType>();
    bind_data->end_id = input.inputs[1].GetValue<graphar::IdType>();

    {
        // Catalog signature: table_name - use catalog lookup
        GraphArTimingScope lookup_timer(GraphArPoint::CatalogLookup);
        auto table_name = input.inputs[2].GetValue<string>();

        auto qname = QualifiedName::Parse(table_name);
        auto catalog_name = qname.Catalog();
        auto schema_name = qname.Schema();
        Binder::BindSchemaOrCatalog(context, catalog_name, schema_name);

        auto& entry = Catalog::GetEntry(context, CatalogType::TABLE_ENTRY, qname);

        if (entry.ParentCatalog().GetCatalogType() != GraphArCatalog::TYPE) {
            throw BinderException("Table '%s' is not in a GraphAr catalog", table_name);
        }
        if (entry.type != CatalogType::TABLE_ENTRY) {
            throw BinderException("Table '%s' is not an edge table", table_name);
        }
        auto& table_entry = entry.Cast<GraphArTableEntry>();
        const auto& table_info = table_entry.GetReadBindData();
        const auto& type_info = table_info.GetTypeInfo();

        if (!std::holds_alternative<std::shared_ptr<graphar::EdgeInfo>>(type_info)) {
            throw InvalidInputException("Table '" + table_name + "' is not an edge table.");
        }

        bind_data->edge_info = std::get<std::shared_ptr<graphar::EdgeInfo>>(type_info);
        bind_data->graph_info = table_info.GetGraphInfo();
        bind_data->table_name = table_info.GetTableName();

        const auto& src_type = bind_data->edge_info->GetSrcType();
        const auto& dst_type = bind_data->edge_info->GetDstType();
        if (src_type != dst_type) {
            throw InvalidInputException(
                "Shortest path requires same vertex type for source and destination. "
                "Got src=" +
                src_type + ", dst=" + dst_type);
        }
        if (!bind_data->edge_info->IsDirected()) {
            throw InvalidInputException(
                "Shortest path algorithm only supports directed graphs. "
                "Edge type '" +
                bind_data->edge_info->GetEdgeType() + "' is undirected.");
        }
        bind_data->vertex_info = bind_data->graph_info->GetVertexInfo(src_type);
        if (bind_data->vertex_info == nullptr) {
            throw InvalidInputException("Failed to get vertex info for type: " + src_type);
        }
    }

    return_types = {LogicalType::BIGINT, LogicalType::BIGINT};
    names = {"step_number", "_graphArVertexIndex"};

    return std::move(bind_data);
}

unique_ptr<GlobalTableFunctionState> ShortestPath::InitGlobal(ClientContext& context, TableFunctionInitInput& input) {
    auto global_state = make_uniq<ShortestPathGlobalState>(context);
    const auto& bind_data = input.bind_data->Cast<ShortestPathBindData>();
    GraphArStageScope stage(global_state->timings, GraphArPoint::Init, context);
    {
        GraphArTimingScope analytics_timer(GraphArPoint::InitUsageAnalytics);
        usage_analytics::EmitGraphOperationEvent(context, "shortest_path",
                                                 [&]() -> const auto& { return bind_data.table_name; });
    }

    if (!bind_data.edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_source) ||
        !bind_data.edge_info->HasAdjacentListType(graphar::AdjListType::ordered_by_dest)) {
        throw InvalidInputException("Shortest path requires ordered_by_source and ordered_by_dest adjacency lists");
    }

    const auto vertex_count =
        GraphArCounts::ReadVertexCount(context, bind_data.vertex_info, bind_data.graph_info->GetPrefix());

    if (bind_data.start_id < 0 || bind_data.end_id < 0 || bind_data.start_id >= vertex_count ||
        bind_data.end_id >= vertex_count) {
        return std::move(global_state);
    }

    if (bind_data.start_id == bind_data.end_id) {
        global_state->path = {bind_data.start_id};
    } else {
        std::optional<GraphArLibraryScope> collections_timer(std::in_place, GraphArPoint::EdgesCollection);
        auto forward_edges_result = graphar::EdgesCollection::Make(
            bind_data.graph_info, bind_data.edge_info->GetSrcType(), bind_data.edge_info->GetEdgeType(),
            bind_data.edge_info->GetDstType(), graphar::AdjListType::ordered_by_source);

        if (forward_edges_result.has_error()) {
            throw InvalidInputException(
                "Failed to create forward edges collection for: " + bind_data.edge_info->GetSrcType() + "--" +
                bind_data.edge_info->GetEdgeType() + "->" + bind_data.edge_info->GetDstType());
        }

        auto backward_edges_result = graphar::EdgesCollection::Make(
            bind_data.graph_info, bind_data.edge_info->GetSrcType(), bind_data.edge_info->GetEdgeType(),
            bind_data.edge_info->GetDstType(), graphar::AdjListType::ordered_by_dest);

        if (backward_edges_result.has_error()) {
            throw InvalidInputException(
                "Failed to create backward edges collection for: " + bind_data.edge_info->GetSrcType() + "--" +
                bind_data.edge_info->GetEdgeType() + "->" + bind_data.edge_info->GetDstType());
        }

        auto forward_edges = std::move(forward_edges_result).value();
        auto backward_edges = std::move(backward_edges_result).value();
        collections_timer.reset();

        // Bidirectional BFS: search from both start and end
        auto* memory = &global_state->memory;
        const auto chunk_size = bind_data.vertex_info->GetChunkSize();
        graphar_scan::AdjacencyParents parent_forward(vertex_count, chunk_size, memory);
        graphar_scan::AdjacencyParents parent_backward(vertex_count, chunk_size, memory);

        std::queue<graphar::IdType, std::pmr::deque<graphar::IdType>> q_forward{
            std::pmr::deque<graphar::IdType>(memory)};
        std::queue<graphar::IdType, std::pmr::deque<graphar::IdType>> q_backward{
            std::pmr::deque<graphar::IdType>(memory)};

        q_forward.push(bind_data.start_id);
        q_backward.push(bind_data.end_id);
        // Both roots have already been validated against vertex_count.
        (void)parent_forward.Insert(bind_data.start_id, bind_data.start_id);
        (void)parent_backward.Insert(bind_data.end_id, bind_data.end_id);

        graphar::IdType meeting_vertex = std::numeric_limits<graphar::IdType>::max();
        bool found = false;

        std::optional<GraphArTimingScope> bfs_timer(std::in_place, GraphArPoint::Bfs);
        // Alternate between forward and backward search
        while (!q_forward.empty() && !q_backward.empty() && !found) {
            // Expand forward frontier (level by level)
            auto forward_level_size = q_forward.size();
            for (idx_t i = 0; i < forward_level_size && !found; i++) {
                context.InterruptCheck();
                auto curr = q_forward.front();
                q_forward.pop();

                // Use find_src to get iterator for edges from curr
                auto forward_iter = GraphArLibraryCall(
                    GraphArPoint::BfsFind, [&] { return forward_edges->find_src(curr, forward_edges->begin()); });

                if (GraphArLibraryCall(GraphArPoint::BfsFind, [&] { return forward_iter != forward_edges->end(); })) {
                    idx_t scanned = 0;
                    do {
                        if (++scanned == STANDARD_VECTOR_SIZE) {
                            context.InterruptCheck();
                            scanned = 0;
                        }
                        auto dst = GraphArLibraryCall(GraphArPoint::BfsReadEndpoint,
                                                      [&] { return forward_iter.destination(); });
                        if (!parent_forward.Insert(dst, curr)) continue;
                        if (parent_backward.Find(dst) != graphar_scan::AdjacencyParents::missing) {
                            meeting_vertex = dst;
                            found = true;
                            break;
                        }
                        q_forward.push(dst);
                    } while (GraphArLibraryCall(GraphArPoint::BfsNextEdge, [&] { return forward_iter.next_src(); }));
                }
            }

            if (found) break;

            // Expand backward frontier (level by level)
            auto backward_level_size = q_backward.size();
            for (idx_t i = 0; i < backward_level_size && !found; i++) {
                context.InterruptCheck();
                auto curr = q_backward.front();
                q_backward.pop();

                // Use find_dst to get iterator for edges to curr
                auto backward_iter = GraphArLibraryCall(
                    GraphArPoint::BfsFind, [&] { return backward_edges->find_dst(curr, backward_edges->begin()); });

                if (GraphArLibraryCall(GraphArPoint::BfsFind, [&] { return backward_iter != backward_edges->end(); })) {
                    idx_t scanned = 0;
                    do {
                        if (++scanned == STANDARD_VECTOR_SIZE) {
                            context.InterruptCheck();
                            scanned = 0;
                        }
                        auto src =
                            GraphArLibraryCall(GraphArPoint::BfsReadEndpoint, [&] { return backward_iter.source(); });
                        if (!parent_backward.Insert(src, curr)) continue;
                        if (parent_forward.Find(src) != graphar_scan::AdjacencyParents::missing) {
                            meeting_vertex = src;
                            found = true;
                            break;
                        }
                        q_backward.push(src);
                    } while (GraphArLibraryCall(GraphArPoint::BfsNextEdge, [&] { return backward_iter.next_dst(); }));
                }
            }
        }
        bfs_timer.reset();

        if (found) {
            // Reconstruct path: start -> meeting_vertex (forward) + meeting_vertex -> end (backward)
            auto& forward_path = global_state->path;
            auto curr = meeting_vertex;
            while (curr != bind_data.start_id) {
                if (forward_path.size() % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                forward_path.push_back(curr);
                curr = parent_forward.Find(curr);
            }
            forward_path.push_back(bind_data.start_id);
            std::reverse(forward_path.begin(), forward_path.end());

            curr = meeting_vertex;
            while (curr != bind_data.end_id) {
                if (forward_path.size() % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                curr = parent_backward.Find(curr);
                forward_path.push_back(curr);
            }
        }
    }

    return std::move(global_state);
}

void ShortestPath::Function(ClientContext& context, TableFunctionInput& data_p, DataChunk& output) {
    auto& state = data_p.global_state->Cast<ShortestPathGlobalState>();
    GraphArStageScope stage(state.timings, GraphArPoint::Execute, context);
    if (state.current_step == state.path.size()) {
        output.SetChildCardinality(0);
        return;
    }
    const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, state.path.size() - state.current_step);
    auto* steps = FlatVector::GetDataMutable<int64_t>(output.data[0]);
    auto* vertices = FlatVector::GetDataMutable<int64_t>(output.data[1]);
    std::iota(steps, steps + count, static_cast<int64_t>(state.current_step));
    std::copy_n(state.path.begin() + state.current_step, count, vertices);
    state.current_step += count;
    output.SetChildCardinality(count);
}

TableFunction ShortestPath::GetFunction() {
    // Graph-path overload: shortest_path(start, end, graph_path, src=..., type=..., dst=...).
    TableFunction func(Identifier("shortest_path"), {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
                       Function, BindGraphPath, InitGlobal);
    func.GetSignature().AddKeywordOnly("src", LogicalType::VARCHAR);
    func.GetSignature().AddKeywordOnly("type", LogicalType::VARCHAR);
    func.GetSignature().AddKeywordOnly("dst", LogicalType::VARCHAR);
    func.get_metrics = ShortestPathMetrics;
    return func;
}

TableFunctionSet ShortestPath::GetFunctions() {
    // Supports two signatures:
    // 1. shortest_path(start_id, end_id, edge_table_name) - uses catalog lookup
    // 2. shortest_path(start_id, end_id, graph_path, src=..., type=..., dst=...) - uses YAML path
    TableFunctionSet set(Identifier("shortest_path"));
    set.AddFunction(GetFunction());
    TableFunction func_catalog("", {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR}, Function,
                               BindCatalog, InitGlobal);
    func_catalog.get_metrics = ShortestPathMetrics;
    set.AddFunction(func_catalog);
    return set;
}

void ShortestPath::Register(ExtensionLoader& loader) { loader.RegisterFunction(GetFunctions()); }

}  // namespace duckdb
