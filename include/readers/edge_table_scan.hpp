#pragma once

#include "readers/edge_scan.hpp"
#include "readers/native_partition_wait.hpp"
#include "readers/partition_scan_queue.hpp"
#include "readers/scan_spec.hpp"
#include "utils/type_info.hpp"

#include <optional>
#include <tuple>

namespace duckdb::graphar_scan {

inline bool IsSourceLayout(graphar::AdjListType layout) {
    return layout == graphar::AdjListType::ordered_by_source || layout == graphar::AdjListType::unordered_by_source;
}
inline bool IsOrderedLayout(graphar::AdjListType layout) {
    return layout == graphar::AdjListType::ordered_by_source || layout == graphar::AdjListType::ordered_by_dest;
}

inline ScanSpec BuildEdgeScanSpec(ClientContext& context, const graphar::EdgeInfo& info,
                                  const TableFunctionInitInput& input) {
    auto spec = BuildScanSpec(context, input, 2);
    bool found = false;
    std::optional<uint64_t> domain_counts[2];
    auto score = [&](graphar::AdjListType layout) {
        const auto col = IsSourceLayout(layout) ? 0 : 1;
        if (!domain_counts[col]) domain_counts[col] = spec.domains[col].Count();
        return std::make_tuple(*domain_counts[col], spec.membership[col].empty(), !IsOrderedLayout(layout));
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

// A reserved table partition owns only its current CSR chunk and physical file cursor.
// Any worker may resume it, exclusively, outside the queue lock.
struct TablePartition {
    TablePartition(int64_t chunk, int64_t size, int64_t rows, std::pmr::memory_resource* memory)
        : files(chunk, size, rows, memory), selected{chunk, 0, 0}, batch(memory) {}
    TablePartition(VidPartitions::Selection selected, int64_t size, std::pmr::memory_resource* memory)
        : files(selected.chunk, size, memory), selected(selected), batch(memory) {}

    PhysicalPartition& Files() { return files; }

    PhysicalPartition files;
    VidPartitions::Selection selected;
    CsrRangeBatch batch;
    std::optional<PlanningCsrOffsetChunk> offsets;
};

class EdgeTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    EdgeTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                        const std::string& graph_prefix, const vector<LogicalType>& types,
                        const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, spec.adjacency, types, names, spec.output_columns,
                          spec.predicate_columns, std::move(spec.multi_filter), false, false, spec.memory),
          counts(counts),
          count_reader(context, *counts),
          edge_chunk_size(info->GetChunkSize()) {
        SetNativeFilters(std::move(spec.native_filters));
        if (spec.domains[0].Empty() || spec.domains[1].Empty()) return;
        const auto vertex_count = count_reader.VertexCount(adjacency);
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
        if (selection && IsOrderedLayout(adjacency)) InitializeOffsets(context);
        queue.emplace(partitions, groups.empty() && !selection ? VidRanges::limit : edge_chunk_size, workers,
                      CanSplitFile(), memory.get());
        max_threads = workers;
    }

    idx_t MaxThreads() const override { return max_threads; }

    PartitionAcquireResult Acquire(ClientContext& context, ScanTask& task, TableFunctionInput& input, idx_t& task_id) {
        if (!queue) return PartitionAcquireResult::EXHAUSTED;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            return PrepareTask(context, std::move(physical), workers);
        };
        PartitionAcquireResult acquired;
        if (selection) {
            auto& local = input.local_state->Cast<GraphScanLocal>();
            acquired = queue->Next([&](int64_t) { return selection->Reserve(); },
                                   [&](auto selected) { return ReadPartition(context, local, selected); },
                                   [&](TablePartition& part) { return NextFile(context, local, part); }, prepare, task,
                                   task_id, [&] { context.BlockingInterruptCheck(); }, &input);
        } else {
            acquired = queue->Next(
                [&](int64_t chunk) {
                    context.InterruptCheck();
                    return count_reader.EdgeCount(adjacency, chunk);
                },
                prepare, task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
        }
        return acquired;
    }

private:
    TablePartition ReadPartition(ClientContext& context, GraphScanLocal& local, VidPartitions::Selection selected) {
        context.InterruptCheck();
        if (IsOrderedLayout(adjacency)) return TablePartition(selected, edge_chunk_size, memory.get());
        // Unordered layouts can only prune entire vertex partitions.
        const auto base = selected.chunk * vertex_chunk_size;
        auto& membership = local.PlanningMembership(membership_expressions);
        const auto rows = membership.CheckRange(context, base, base + selection->Width(selected.chunk)) ==
                                  FilterPropagateResult::FILTER_ALWAYS_FALSE
                              ? 0
                              : count_reader.EdgeCount(adjacency, selected.chunk);
        return TablePartition(selected.chunk, edge_chunk_size, rows, memory.get());
    }

    std::optional<ChunkTask> NextFile(ClientContext& context, GraphScanLocal& local, TablePartition& part) {
        context.InterruptCheck();
        if (!IsOrderedLayout(adjacency)) return part.files.NextFile();
        const auto base = part.selected.chunk * vertex_chunk_size;
        const auto width = selection->Width(part.selected.chunk);
        auto& membership = local.PlanningMembership(membership_expressions);
        idx_t work = 0;
        auto next = [&]() -> std::optional<RowRange> {
            RowRange range;
            while (selection->NextRange(part.selected, range)) {
                if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                // Prune only intervals whose rejection is proven.
                if (membership.CheckRange(context, base + range.first, base + range.second) ==
                    FilterPropagateResult::FILTER_ALWAYS_FALSE)
                    continue;
                return range;
            }
            return std::nullopt;
        };
        return part.files.NextFile([&](RowRange& result) {
            const auto ranges = part.batch.Next(next, [&](RowRange first) {
                return part.offsets && part.offsets->NeedsLookahead(first.second) ? STANDARD_VECTOR_SIZE : 1;
            });
            if (ranges.empty()) return false;
            result = local.MapEdgeRange(context, count_reader, part.selected.chunk, width, ranges.front(), part.offsets,
                                        ranges);
            if (part.batch.Done(part.selected.first == part.selected.last)) {
                part.files.FinishRanges(ranges.front().second == width);
                part.offsets.reset();
                part.batch.Release();
            }
            return true;
        });
    }

    const std::shared_ptr<GraphArCounts> counts;
    GraphArCounts::Reader count_reader;
    const int64_t edge_chunk_size;
    std::optional<VidPartitions> selection;
    std::vector<const Expression*> membership_expressions;
    std::optional<PartitionScanQueue<ScanTask, TablePartition, NativePartitionWait>> queue;
    idx_t max_threads = 1;
};

class VertexTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    VertexTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& info,
                          const std::string& graph_prefix, const vector<LogicalType>& types,
                          const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, types, names, spec.output_columns, spec.predicate_columns,
                          std::move(spec.multi_filter), spec.memory) {
        SetNativeFilters(std::move(spec.native_filters));
        if (spec.domains[0].Empty()) return;
        vertex_count = counts->VertexCount(context);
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
        queue.emplace(partitions, vertex_chunk_size, workers, split_file, memory.get());
        max_threads = split_file ? (selection ? std::min<idx_t>(selection->RowCount(), workers) : workers)
                                 : std::min<idx_t>(partitions, workers);
    }

    idx_t MaxThreads() const override { return max_threads; }

    PartitionAcquireResult Acquire(ClientContext& context, ScanTask& task, TableFunctionInput& input, idx_t& task_id) {
        if (!queue) return PartitionAcquireResult::EXHAUSTED;
        auto prepare = [&](ChunkTask physical, uint64_t workers) {
            return PrepareTask(context, std::move(physical), workers);
        };
        PartitionAcquireResult acquired;
        if (selection) {
            auto& local = input.local_state->Cast<GraphScanLocal>();
            acquired =
                queue->Next([&](int64_t) { return selection->Reserve(); },
                            [&](auto selected) { return TablePartition(selected, vertex_chunk_size, memory.get()); },
                            [&](TablePartition& part) { return NextFile(context, local, part); }, prepare, task,
                            task_id, [&] { context.BlockingInterruptCheck(); }, &input);
        } else {
            acquired = queue->Next(
                [&](int64_t chunk) { return std::min(vertex_count - chunk * vertex_chunk_size, vertex_chunk_size); },
                prepare, task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
        }
        return acquired;
    }

private:
    std::optional<ChunkTask> NextFile(ClientContext& context, GraphScanLocal& local, TablePartition& part) {
        context.InterruptCheck();
        const auto base = part.selected.chunk * vertex_chunk_size;
        auto& membership = local.PlanningMembership(membership_expressions);
        idx_t work = 0;
        auto task = part.files.NextFile([&](RowRange& range) {
            while (selection->NextRange(part.selected, range)) {
                if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                if (membership.CheckRange(context, base + range.first, base + range.second) !=
                    FilterPropagateResult::FILTER_ALWAYS_FALSE)
                    return true;
            }
            return false;
        });
        if (task) task->file_rows = selection->Width(part.selected.chunk);
        return task;
    }

    int64_t vertex_count = 0;
    std::optional<VidPartitions> selection;
    std::vector<const Expression*> membership_expressions;
    std::optional<PartitionScanQueue<ScanTask, TablePartition, NativePartitionWait>> queue;
    idx_t max_threads = 1;
};

}  // namespace duckdb::graphar_scan
