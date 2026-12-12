#pragma once

#include "readers/edge_scan.hpp"
#include "readers/full_scan_queue.hpp"
#include "readers/offset_reader.hpp"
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

class EdgeTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    EdgeTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                        const std::string& graph_prefix, const vector<LogicalType>& types,
                        const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, spec.adjacency, types, names, spec.output_columns,
                          spec.predicate_columns, spec.multi_filter.get(), false) {
        SetNativeFilters(std::move(spec.native_filters));
        if (spec.domains[0].Empty() || spec.domains[1].Empty()) return;
        const auto vertex_chunk_size = IsSourceLayout(adjacency) ? info->GetSrcChunkSize() : info->GetDstChunkSize();
        const auto edge_chunk_size = info->GetChunkSize();
        const auto vertex_count = counts->VertexCount(adjacency);
        const auto endpoint = IsSourceLayout(adjacency) ? 0 : 1;
        const auto& domain = spec.domains[endpoint];
        VidMembershipPruner membership(context, spec.membership[endpoint]);
        if (domain.IsFull() && membership.Empty()) {
            const auto partitions = vertex_count / vertex_chunk_size + (vertex_count % vertex_chunk_size != 0);
            full_scan.emplace(partitions, groups.empty() ? VidRanges::limit : edge_chunk_size,
                              context.db->NumberOfThreads(), CanSplitFile());
            full_counts = counts;
            max_threads = partitions ? context.db->NumberOfThreads() : 1;
            return;
        }
        std::vector<ChunkTask> tasks;
        std::unique_ptr<OffsetReader> offsets;
        idx_t work = 0;
        auto interrupt = [&] {
            if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
        };
        domain.ForEachChunk(vertex_count, vertex_chunk_size, [&](int64_t chunk, const std::vector<RowRange>& ranges) {
            context.InterruptCheck();
            const auto base = chunk * vertex_chunk_size;
            const auto width = std::min(vertex_count - base, vertex_chunk_size);
            if (!IsOrderedLayout(adjacency)) {
                // Unordered layouts can only prune entire vertex partitions.
                if (membership.CheckRange(context, base, base + width) == FilterPropagateResult::FILTER_ALWAYS_FALSE)
                    return;
                AppendRange(tasks, chunk, edge_chunk_size, 0, counts->EdgeCount(adjacency, chunk), interrupt);
                return;
            }
            bool offsets_opened = false;
            auto map_range = [&](int64_t lo, int64_t hi) -> RowRange {
                if (!offsets_opened) {
                    if (!offsets) offsets = std::make_unique<OffsetReader>(info, prefix, adjacency);
                    offsets->OpenTable(base);
                    offsets_opened = true;
                }
                return offsets->GetRangeInCurrentTable(lo, hi - lo);
            };
            int64_t previous_end = 0;
            for (const auto& range : ranges) {
                interrupt();
                const auto check = membership.CheckRange(context, base + range.first, base + range.second);
                if (check == FilterPropagateResult::FILTER_ALWAYS_FALSE) continue;
                RowRange physical;
                if (range == RowRange{0, width}) {
                    physical = {0, counts->EdgeCount(adjacency, chunk)};
                } else {
                    physical = map_range(range.first, range.second);
                }
                // CSR mapping and EdgeCount already validate the range length.
                if (physical.first < previous_end) throw IOException("Invalid GraphAr adjacency range order");
                previous_end = physical.second;
                if (check == FilterPropagateResult::NO_PRUNING_POSSIBLE &&
                    range.second - range.first < physical.second - physical.first) {
                    RowRange pending{-1, -1};
                    auto selected_end = physical.first;
                    auto flush = [&] {
                        if (pending.first < 0) return;
                        const auto selected = pending == range ? physical : map_range(pending.first, pending.second);
                        if (selected.first < selected_end || selected.second > physical.second)
                            throw IOException("Invalid GraphAr adjacency range order");
                        selected_end = selected.second;
                        AppendRange(tasks, chunk, edge_chunk_size, selected.first, selected.second, interrupt);
                    };
                    membership.Select(context, base + range.first, base + range.second, [&](int64_t lo, int64_t hi) {
                        lo -= base;
                        hi -= base;
                        if (pending.second == lo)
                            pending.second = hi;
                        else {
                            flush();
                            pending = {lo, hi};
                        }
                    });
                    flush();
                } else {
                    AppendRange(tasks, chunk, edge_chunk_size, physical.first, physical.second, interrupt);
                }
            }
        });
        offsets.reset();
        prepared_tasks = PrepareTasks(context, std::move(tasks), context.db->NumberOfThreads());
        max_threads = std::max<idx_t>(1, std::min<idx_t>(prepared_tasks.size(), context.db->NumberOfThreads()));
    }
    idx_t MaxThreads() const override { return max_threads; }

    AcquireResult Acquire(ClientContext& context, ScanTask& task, bool& root_task, TableFunctionInput&,
                          idx_t& task_id) {
        root_task = false;
        if (full_scan) {
            return full_scan->Next(
                       [&](int64_t chunk) {
                           context.InterruptCheck();
                           return full_counts->EdgeCount(adjacency, chunk);
                       },
                       [&](ChunkTask physical, uint64_t workers) {
                           std::vector<ChunkTask> tasks;
                           tasks.push_back(std::move(physical));
                           return PrepareTasks(context, std::move(tasks), workers);
                       },
                       task, task_id)
                       ? AcquireResult::TASK
                       : AcquireResult::FINISHED;
        }
        std::lock_guard<std::mutex> guard(lock);
        if (next_task == prepared_tasks.size()) return AcquireResult::FINISHED;
        task_id = next_task;
        task = std::move(prepared_tasks[next_task++]);
        return AcquireResult::TASK;
    }
    void Complete(ClientContext&, bool, ChunkFrontier&) {}

private:
    std::mutex lock;
    std::optional<FullScanQueue<ScanTask>> full_scan;
    std::shared_ptr<GraphArCounts> full_counts;
    std::vector<ScanTask> prepared_tasks;
    idx_t next_task = 0;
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
        VidMembershipPruner membership(context, spec.membership[0]);
        if (spec.domains[0].IsFull() && membership.Empty()) {
            const auto partitions = vertex_count / vertex_chunk_size + (vertex_count % vertex_chunk_size != 0);
            full_scan.emplace(partitions, vertex_chunk_size, context.db->NumberOfThreads(), CanSplitFile());
            max_threads = CanSplitFile() && partitions
                              ? context.db->NumberOfThreads()
                              : std::max<idx_t>(1, std::min<idx_t>(partitions, context.db->NumberOfThreads()));
            return;
        }
        std::vector<ChunkTask> tasks;
        spec.domains[0].ForEachChunk(
            vertex_count, vertex_chunk_size, [&](int64_t chunk, const std::vector<RowRange>& ranges) {
                context.InterruptCheck();
                const auto base = chunk * vertex_chunk_size;
                std::vector<RowRange> selected;
                for (const auto& range : ranges) {
                    if (membership.CheckRange(context, base + range.first, base + range.second) !=
                        FilterPropagateResult::FILTER_ALWAYS_FALSE)
                        selected.push_back(range);
                }
                if (!selected.empty()) tasks.push_back({chunk, 0, std::move(selected)});
            });
        prepared_tasks = PrepareTasks(context, std::move(tasks), context.db->NumberOfThreads());
        max_threads = std::max<idx_t>(1, std::min<idx_t>(prepared_tasks.size(), context.db->NumberOfThreads()));
    }
    idx_t MaxThreads() const override { return max_threads; }

    AcquireResult Acquire(ClientContext& context, ScanTask& task, bool& root_task, TableFunctionInput&,
                          idx_t& task_id) {
        root_task = false;
        if (full_scan) {
            return full_scan->Next(
                       [&](int64_t chunk) {
                           return std::min(vertex_count - chunk * vertex_chunk_size, vertex_chunk_size);
                       },
                       [&](ChunkTask physical, uint64_t workers) {
                           std::vector<ChunkTask> tasks;
                           tasks.push_back(std::move(physical));
                           return PrepareTasks(context, std::move(tasks), workers);
                       },
                       task, task_id)
                       ? AcquireResult::TASK
                       : AcquireResult::FINISHED;
        }
        std::lock_guard<std::mutex> guard(lock);
        if (next_task == prepared_tasks.size()) return AcquireResult::FINISHED;
        task_id = next_task;
        task = std::move(prepared_tasks[next_task++]);
        return AcquireResult::TASK;
    }
    void Complete(ClientContext&, bool, ChunkFrontier&) {}

private:
    std::mutex lock;
    std::optional<FullScanQueue<ScanTask>> full_scan;
    int64_t vertex_count = 0;
    std::vector<ScanTask> prepared_tasks;
    idx_t next_task = 0;
    idx_t max_threads = 1;
};

}  // namespace duckdb::graphar_scan
