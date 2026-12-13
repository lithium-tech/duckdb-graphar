#pragma once

#include "readers/edge_scan.hpp"
#include "readers/partition_scan_queue.hpp"
#include "readers/scan_spec.hpp"
#include "utils/type_info.hpp"

#include <tuple>

namespace duckdb::graphar_scan {

inline bool IsSourceLayout(graphar::AdjListType layout) {
    return layout == graphar::AdjListType::ordered_by_source || layout == graphar::AdjListType::unordered_by_source;
}
inline bool IsOrderedLayout(graphar::AdjListType layout) {
    return layout == graphar::AdjListType::ordered_by_source || layout == graphar::AdjListType::ordered_by_dest;
}

inline ScanSpec BuildEdgeScanSpec(const graphar::EdgeInfo& info, const TableFunctionInitInput& input) {
    auto spec = BuildScanSpec(input, 2);
    bool found = false;
    auto score = [&](graphar::AdjListType layout) {
        const auto col = IsSourceLayout(layout) ? 0 : 1;
        return std::make_tuple(spec.domains[col].Count(), spec.membership[col].empty(), !IsOrderedLayout(layout));
    };
    for (auto layout : all_adj_list_types) {
        if (!info.HasAdjacentListType(layout)) continue;
        if (!found || score(layout) < score(spec.adjacency)) {
            spec.adjacency = layout;
            found = true;
        }
    }
    if (!found) throw IOException("GraphAr edge has no adjacency layout");
    return spec;
}

// A reserved table partition owns only its current CSR chunk, the membership refinement batch,
// and the physical file cursor. Any worker may resume it, exclusively, outside the queue lock.
struct TablePartition {
    TablePartition(int64_t chunk, int64_t size, int64_t rows) : files(chunk, size, rows), selected{chunk, 0, 0} {}
    TablePartition(VidPartitions::Selection selected, int64_t size) : files(selected.chunk, size), selected(selected) {}

    PhysicalPartition& Files() { return files; }

    PhysicalPartition files;
    VidPartitions::Selection selected;
    std::optional<CsrOffsetChunk> offsets;
    int64_t previous_end = 0;
    // One conservative VID interval and its physical bounds during runtime-filter refinement.
    RowRange candidate;
    RowRange physical;
    int64_t selected_end = 0;
    VidRangeRefinement refinement;
    bool refining = false;
};

class EdgeTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    EdgeTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                        const std::string& graph_prefix, const vector<LogicalType>& types,
                        const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, spec.adjacency, types, names, spec.output_columns,
                          spec.predicate_columns, spec.multi_filter.get(), false),
          counts(counts),
          edge_chunk_size(info->GetChunkSize()) {
        SetNativeFilters(std::move(spec.native_filters));
        if (spec.domains[0].Empty() || spec.domains[1].Empty()) return;
        const auto vertex_count = counts->VertexCount(adjacency);
        const auto endpoint = IsSourceLayout(adjacency) ? 0 : 1;
        auto& domain = spec.domains[endpoint];
        membership_expressions = std::move(spec.membership[endpoint]);
        const auto workers = context.db->NumberOfThreads();
        auto partitions = vertex_count / vertex_chunk_size + (vertex_count % vertex_chunk_size != 0);
        if (!domain.IsFull() || !membership_expressions.empty()) {
            selection.emplace(std::move(domain), vertex_count, vertex_chunk_size);
            partitions = selection->Count();
        }
        if (!partitions) return;
        queue.emplace(partitions, groups.empty() && !selection ? VidRanges::limit : edge_chunk_size, workers,
                      CanSplitFile());
        max_threads = workers;
    }

    idx_t MaxThreads() const override { return max_threads; }

    AcquireResult Acquire(ClientContext& context, ScanTask& task, bool& root_task, TableFunctionInput& input,
                          idx_t& task_id) {
        root_task = false;
        if (!queue) return AcquireResult::FINISHED;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            return PrepareTask(context, std::move(physical), workers);
        };
        bool acquired;
        if (selection) {
            auto& local = input.local_state->Cast<GraphScanLocal>();
            acquired = queue->Next([&](int64_t) { return selection->Reserve(); },
                                   [&](auto selected) { return ReadPartition(context, local, selected); },
                                   [&](TablePartition& part) { return NextFile(context, local, part); }, prepare, task,
                                   task_id);
        } else {
            acquired = queue->Next(
                [&](int64_t chunk) {
                    context.InterruptCheck();
                    return counts->EdgeCount(adjacency, chunk);
                },
                prepare, task, task_id);
        }
        return acquired ? AcquireResult::TASK : AcquireResult::FINISHED;
    }

    void Complete(ClientContext&, bool, ChunkFrontier&) {}

private:
    TablePartition ReadPartition(ClientContext& context, GraphScanLocal& local, VidPartitions::Selection selected) {
        context.InterruptCheck();
        if (IsOrderedLayout(adjacency)) return TablePartition(selected, edge_chunk_size);
        // Unordered layouts can only prune entire vertex partitions.
        const auto base = selected.chunk * vertex_chunk_size;
        auto& membership = local.PlanningMembership(context, membership_expressions);
        const auto rows = membership.CheckRange(context, base, base + selection->Width(selected.chunk)) ==
                                  FilterPropagateResult::FILTER_ALWAYS_FALSE
                              ? 0
                              : counts->EdgeCount(adjacency, selected.chunk);
        return TablePartition(selected.chunk, edge_chunk_size, rows);
    }

    std::optional<ChunkTask> NextFile(ClientContext& context, GraphScanLocal& local, TablePartition& part) {
        context.InterruptCheck();
        if (!IsOrderedLayout(adjacency)) return part.files.NextFile();
        const auto base = part.selected.chunk * vertex_chunk_size;
        const auto width = selection->Width(part.selected.chunk);
        auto& membership = local.PlanningMembership(context, membership_expressions);
        auto map_range = [&](RowRange range) {
            if (!part.offsets) part.offsets.emplace(local.PlanningOffsets().ReadChunk(base));
            return part.offsets->GetRange(range.first, range.second - range.first);
        };
        idx_t work = 0;
        auto pull = [&](RowRange& result) {
            while (true) {
                if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                if (part.refining) {
                    RowRange refined;
                    if (part.refinement.Next(STANDARD_VECTOR_SIZE, refined, [&](int64_t lo, int64_t hi, auto emit) {
                            membership.Select(context, base + lo, base + hi, [&](int64_t begin, int64_t end) {
                                emit(RowRange{begin - base, end - base});
                            });
                        })) {
                        result = refined == part.candidate ? part.physical : map_range(refined);
                        if (result.first < part.selected_end || result.second > part.physical.second)
                            throw IOException("Invalid GraphAr adjacency range order");
                        part.selected_end = result.second;
                        if (part.refinement.Empty()) {
                            part.refining = false;
                            if (part.selected.first == part.selected.last) part.offsets.reset();
                        }
                        return true;
                    }
                    part.refining = false;
                }
                RowRange range;
                if (!selection->NextRange(part.selected, range)) {
                    part.offsets.reset();
                    return false;
                }
                const auto check = membership.CheckRange(context, base + range.first, base + range.second);
                if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE) continue;
                const auto physical = range == RowRange{0, width}
                                          ? RowRange{0, counts->EdgeCount(adjacency, part.selected.chunk)}
                                          : map_range(range);
                if (physical.first < part.previous_end) throw IOException("Invalid GraphAr adjacency range order");
                part.previous_end = physical.second;
                if (check == FilterPropagateResult::NO_PRUNING_POSSIBLE &&
                    range.second - range.first < physical.second - physical.first) {
                    part.candidate = range;
                    part.physical = physical;
                    part.selected_end = physical.first;
                    part.refinement.Reset(range);
                    part.refining = true;
                    continue;
                }
                result = physical;
                if (part.selected.first == part.selected.last) part.offsets.reset();
                return true;
            }
        };
        return part.files.NextFile(pull);
    }

    const std::shared_ptr<GraphArCounts> counts;
    const int64_t edge_chunk_size;
    std::optional<VidPartitions> selection;
    std::vector<const Expression*> membership_expressions;
    std::optional<PartitionScanQueue<ScanTask, TablePartition>> queue;
    idx_t max_threads = 1;
};

class VertexTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    VertexTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& info,
                          const std::string& graph_prefix, const vector<LogicalType>& types,
                          const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, types, names, spec.output_columns, spec.predicate_columns,
                          spec.multi_filter.get()) {
        SetNativeFilters(std::move(spec.native_filters));
        if (spec.domains[0].Empty()) return;
        vertex_count = counts->VertexCount();
        auto& domain = spec.domains[0];
        membership_expressions = std::move(spec.membership[0]);
        auto partitions = vertex_count / vertex_chunk_size + (vertex_count % vertex_chunk_size != 0);
        if (!domain.IsFull() || !membership_expressions.empty()) {
            selection.emplace(std::move(domain), vertex_count, vertex_chunk_size);
            partitions = selection->Count();
        }
        if (!partitions) return;
        const auto workers = context.db->NumberOfThreads();
        const bool split_file = CanSplitFile();
        queue.emplace(partitions, vertex_chunk_size, workers, split_file);
        max_threads = split_file ? (selection ? std::min<idx_t>(selection->RowCount(), workers) : workers)
                                 : std::min<idx_t>(partitions, workers);
    }

    idx_t MaxThreads() const override { return max_threads; }

    AcquireResult Acquire(ClientContext& context, ScanTask& task, bool& root_task, TableFunctionInput& input,
                          idx_t& task_id) {
        root_task = false;
        if (!queue) return AcquireResult::FINISHED;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            return PrepareTask(context, std::move(physical), workers);
        };
        bool acquired;
        if (selection) {
            auto& local = input.local_state->Cast<GraphScanLocal>();
            acquired = queue->Next([&](int64_t) { return selection->Reserve(); },
                                   [&](auto selected) { return TablePartition(selected, vertex_chunk_size); },
                                   [&](TablePartition& part) { return NextFile(context, local, part); }, prepare, task,
                                   task_id);
        } else {
            acquired = queue->Next(
                [&](int64_t chunk) { return std::min(vertex_count - chunk * vertex_chunk_size, vertex_chunk_size); },
                prepare, task, task_id);
        }
        return acquired ? AcquireResult::TASK : AcquireResult::FINISHED;
    }

    void Complete(ClientContext&, bool, ChunkFrontier&) {}

private:
    std::optional<ChunkTask> NextFile(ClientContext& context, GraphScanLocal& local, TablePartition& part) {
        context.InterruptCheck();
        const auto base = part.selected.chunk * vertex_chunk_size;
        auto& membership = local.PlanningMembership(context, membership_expressions);
        idx_t work = 0;
        return part.files.NextFile([&](RowRange& range) {
            while (selection->NextRange(part.selected, range)) {
                if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                if (membership.CheckRange(context, base + range.first, base + range.second) !=
                    FilterPropagateResult::FILTER_ALWAYS_FALSE)
                    return true;
            }
            return false;
        });
    }

    int64_t vertex_count = 0;
    std::optional<VidPartitions> selection;
    std::vector<const Expression*> membership_expressions;
    std::optional<PartitionScanQueue<ScanTask, TablePartition>> queue;
    idx_t max_threads = 1;
};

}  // namespace duckdb::graphar_scan
