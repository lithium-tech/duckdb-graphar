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

inline ScanSpec BuildEdgeScanSpec(ClientContext& context, const graphar::EdgeInfo& info, GraphArCounts& counts,
                                  const TableFunctionInitInput& input) {
    auto spec = BuildScanSpec(context, input, 2);
    std::optional<graphar::AdjListType> representative[2];
    for (auto layout : all_adj_list_types) {
        if (!info.HasAdjacentListType(layout)) continue;
        const auto col = IsSourceLayout(layout) ? 0 : 1;
        if (!representative[col] || IsOrderedLayout(layout)) representative[col] = layout;
    }
    if (!representative[0] && !representative[1]) throw IOException("GraphAr edge has no adjacency layout");
    if (!representative[0] || !representative[1]) {
        spec.adjacency = representative[0] ? *representative[0] : *representative[1];
        return spec;
    }
    const bool ordered[] = {IsOrderedLayout(*representative[0]), IsOrderedLayout(*representative[1])};
    const bool membership = !spec.membership[0].empty() || !spec.membership[1].empty();
    const bool constrained[] = {!spec.domains[0].IsFull(), !spec.domains[1].IsFull()};
    // The unfiltered path and a single static restriction between ordered
    // layouts need no alternative count read. Compare normalized physical
    // coverage when both static domains compete, or when unordered layouts or
    // runtime restrictions need physical bounds.
    int preferred = ordered[1] && !ordered[0] ? 1 : 0;
    spec.adjacency = *representative[preferred];
    if (spec.domains[0].Empty() || spec.domains[1].Empty()) return spec;
    if (!membership && (!constrained[0] && !constrained[1])) return spec;
    if (!membership && ordered[0] && ordered[1] && constrained[0] != constrained[1]) {
        spec.adjacency = *representative[constrained[1] ? 1 : 0];
        return spec;
    }
    const bool same_type = info.GetSrcType() == info.GetDstType();

    GraphArCounts::Reader reader(context, counts);
    int64_t bounds[2];
    bounds[preferred] = reader.VertexCount(spec.adjacency);
    bounds[1 - preferred] = same_type ? bounds[preferred] : reader.VertexCount(*representative[1 - preferred]);
    const int64_t chunk_sizes[] = {info.GetSrcChunkSize(), info.GetDstChunkSize()};
    std::optional<VidMembershipPruner> pruners[2];
    long double coverage[2]{};
    for (int col = 0; col < 2; ++col) {
        auto& domain = spec.domains[col];
        auto& expressions = spec.membership[col];
        const auto intervals = domain.Ranges();
        RowRange range{intervals.front().first, std::min(intervals.back().second, bounds[col])};
        if (range.first >= range.second) {
            domain = VidRanges(RowRanges(spec.memory.get()));
            return spec;
        }
        if (!expressions.empty()) {
            pruners[col].emplace(expressions);
            auto& pruner = *pruners[col];
            const auto proof = !ordered[col] || range.second - range.first < STANDARD_VECTOR_SIZE
                                   ? VidMembershipProof::ALL
                                   : VidMembershipProof::PREFIX;
            const auto match = pruner.Classify(context, range.first, range.second, proof);
            if (match == VidMembershipMatch::NONE) {
                domain = VidRanges(RowRanges(spec.memory.get()));
                return spec;
            }
            if (match == VidMembershipMatch::ALL) {
                // The published filter accepts the complete bounded domain.
                // Keep its residual SQL filter, but no planning probe is needed.
                expressions.clear();
                pruners[col].reset();
            } else {
                const auto narrowed = pruner.Narrow(context, 0, range);
                if (narrowed != range) domain.Intersect(VidRanges(RowRanges({narrowed}, spec.memory.get())));
            }
        }
        const auto candidates =
            ordered[col] ? domain.CountWithin(bounds[col]) : domain.PartitionCoverage(bounds[col], chunk_sizes[col]);
        if (!candidates) {
            domain = VidRanges(RowRanges(spec.memory.get()));
            return spec;
        }
        // A fraction of the endpoint domain, or of its touched partitions
        // for unordered layouts. This is a ranking proxy, not edge counts.
        coverage[col] = static_cast<long double>(candidates) / bounds[col];
    }
    auto score = [&](int col) { return std::make_tuple(coverage[col], !ordered[col], spec.membership[col].empty()); };
    preferred = score(1) < score(0) ? 1 : 0;
    const auto alternative = 1 - preferred;
    // Coverage is an upper bound on candidate VIDs, not edge cost. A
    // materially more selective alternative may justify a wider bound.
    // Probe the alternative first, and only compare with a sampled preferred
    // membership if it is itself uncertain and can be sampled usefully.
    // An unordered unknown cannot be compared with a VID-density sample.
    if (ordered[alternative] && pruners[alternative] && (!pruners[preferred] || ordered[preferred])) {
        const auto sample =
            pruners[alternative]->SampleSelectivity(context, spec.domains[alternative], bounds[alternative]);
        if (sample && coverage[alternative] * *sample * 2 < coverage[preferred]) {
            std::optional<long double> estimate = coverage[preferred];
            if (pruners[preferred]) {
                const auto other =
                    pruners[preferred]->SampleSelectivity(context, spec.domains[preferred], bounds[preferred]);
                if (other)
                    *estimate *= *other;
                else
                    estimate.reset();
            }
            if (estimate && coverage[alternative] * *sample * 2 < *estimate) preferred = alternative;
        }
    }
    spec.adjacency = *representative[preferred];
    return spec;
}

inline ScanSpec& ConsumeOrderedVidFilters(ScanSpec& spec) {
    if (IsOrderedLayout(spec.adjacency)) spec.ConsumeVidFilters(IsSourceLayout(spec.adjacency) ? 0 : 1);
    return spec;
}

inline std::optional<int64_t> KnownOrderedEndpoint(const ScanSpec& spec) {
    if (!IsOrderedLayout(spec.adjacency)) return std::nullopt;
    return spec.domains[IsSourceLayout(spec.adjacency) ? 0 : 1].Singleton();
}

// A reserved table partition owns only its current CSR chunk and physical file cursor.
// Any worker may resume it, exclusively, outside the queue lock.
struct TablePartition {
    TablePartition(int64_t chunk, int64_t size, int64_t rows, std::pmr::memory_resource* memory)
        : files(chunk, size, rows, memory), selected{chunk, 0, 0}, batch(memory) {}
    TablePartition(VidPartitions::Selection selected, int64_t size, std::pmr::memory_resource* memory)
        : files(selected.chunk, size, memory), selected(selected), batch(memory) {}
    TablePartition(int64_t chunk, int64_t size, RowRange range, bool exact_partition_end,
                   std::pmr::memory_resource* memory)
        : files(chunk, size, range, exact_partition_end, memory), selected{chunk, 0, 0}, batch(memory) {}

    PhysicalPartition& Files() { return files; }

    PhysicalPartition files;
    VidPartitions::Selection selected;
    CsrRangeBatch batch;
    std::optional<PlanningCsrOffsetChunk> offsets;
    std::optional<VidMembershipRanges> membership_ranges;
    std::optional<int64_t> full_count;
};

class EdgeTableScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    EdgeTableScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                        const std::string& graph_prefix, const vector<LogicalType>& types,
                        const vector<std::string>& names, const std::shared_ptr<GraphArCounts>& counts, ScanSpec spec)
        : GraphScanLayout(context, info, graph_prefix, spec.adjacency, types, names, ConsumeOrderedVidFilters(spec),
                          false, false, false, true, nullptr, KnownOrderedEndpoint(spec)),
          counts(counts),
          count_reader(context, *counts),
          edge_chunk_size(info->GetChunkSize()) {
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
        singleton_metadata = groups.empty() && constant_anchor && membership_expressions.empty();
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
        if (IsOrderedLayout(adjacency)) {
            if (singleton_metadata) {
                // The selected anchor is a singleton. Map its one CSR range,
                // exactly as the regular producer would, before the first task.
                const auto begin = *constant_anchor - selection->Base(selected.chunk);
                const RowRange range{begin, begin + 1};
                const auto width = selection->Width(selected.chunk);
                std::optional<PlanningCsrOffsetChunk> offsets;
                const auto physical = local.MapEdgeRange(context, count_reader, selected.chunk, width, range, offsets,
                                                         std::span<const RowRange>(&range, 1));
                const auto rows = physical.second - physical.first;
                if (rows) {
                    const auto physical_tasks =
                        (physical.second - 1) / edge_chunk_size - physical.first / edge_chunk_size + 1;
                    // No physical column is read. Coalesce only when the
                    // existing logical task size reduces descriptors without
                    // reducing the number of workers that can consume them.
                    const auto logical_size = LogicalTaskSize(rows, max_threads, STANDARD_VECTOR_SIZE);
                    const auto logical_tasks = (rows - 1) / logical_size + 1;
                    if (logical_tasks < physical_tasks &&
                        static_cast<uint64_t>(logical_tasks) >= std::min<uint64_t>(max_threads, physical_tasks))
                        return TablePartition(selected.chunk, logical_size, rows, memory.get());
                }
                return TablePartition(selected.chunk, edge_chunk_size, physical, range.second == width, memory.get());
            }
            return TablePartition(selected, edge_chunk_size, memory.get());
        }
        // Unordered layouts can only prune entire vertex partitions.
        const auto base = selected.chunk * vertex_chunk_size;
        const bool rejected =
            !membership_expressions.empty() &&
            local.PlanningMembership(membership_expressions)
                    .Classify(context, base, base + selection->Width(selected.chunk)) == VidMembershipMatch::NONE;
        const auto rows = rejected ? 0 : count_reader.EdgeCount(adjacency, selected.chunk);
        return TablePartition(selected.chunk, edge_chunk_size, rows, memory.get());
    }

    std::optional<ChunkTask> NextFile(ClientContext& context, GraphScanLocal& local, TablePartition& part) {
        context.InterruptCheck();
        if (!IsOrderedLayout(adjacency) || singleton_metadata) return part.files.NextFile();
        const auto base = part.selected.chunk * vertex_chunk_size;
        const auto width = selection->Width(part.selected.chunk);
        idx_t work = 0;
        auto pull = [&]() -> std::optional<RowRange> {
            RowRange range;
            if (!selection->NextRange(part.selected, range)) return std::nullopt;
            if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
            return range;
        };
        if (!membership_expressions.empty()) {
            return part.files.NextFile([&](RowRange& result) {
                if (!part.membership_ranges) part.membership_ranges.emplace(memory.get());
                const auto next = local.NextMembershipEdgeRange(
                    context, count_reader, part.selected.chunk, width, base, membership_expressions,
                    *part.membership_ranges, part.offsets, part.full_count, pull, [&] { context.InterruptCheck(); });
                if (!next) return false;
                result = *next;
                if (part.membership_ranges->Exhausted(part.selected.first == part.selected.last)) {
                    part.files.FinishRanges(part.membership_ranges->EndsAt(width));
                    part.offsets.reset();
                    part.membership_ranges.reset();
                }
                return true;
            });
        }
        return part.files.NextFile([&](RowRange& result) {
            const auto ranges = part.batch.Next(pull, [&](RowRange first) {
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
    bool singleton_metadata = false;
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
        : GraphScanLayout(context, info, graph_prefix, types, names, spec.ConsumeVidFilters(0)) {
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
        idx_t work = 0;
        auto task = part.files.NextFile([&](RowRange& range) {
            while (selection->NextRange(part.selected, range)) {
                if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                if (membership_expressions.empty()) return true;
                auto& membership = local.PlanningMembership(membership_expressions);
                const auto match = membership.Classify(context, base + range.first, base + range.second);
                if (match == VidMembershipMatch::NONE) continue;
                // Vertex VIDs are generated and filtered before any property
                // data is read. Do not duplicate that vector-level filtering.
                // Prefix range proofs can still eliminate whole large spans.
                if (match == VidMembershipMatch::UNKNOWN && !groups.empty())
                    range = membership.Narrow(context, base, range);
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
