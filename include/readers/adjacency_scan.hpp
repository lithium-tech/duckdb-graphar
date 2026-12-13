#pragma once

#include "readers/edge_scan.hpp"
#include "readers/partition_scan_queue.hpp"
#include "utils/type_info.hpp"

#include <duckdb/parallel/interrupt.hpp>

#include <atomic>
#include <stdexcept>

namespace duckdb::graphar_scan {

class HopScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    HopScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                  const std::string& graph_prefix, graphar::AdjListType adjacency, GraphArCounts& counts,
                  const std::vector<graphar::IdType>& root_ids, const std::vector<graphar::IdType>& excluded_ids,
                  const vector<LogicalType>& types, const vector<std::string>& names,
                  const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                  const Expression* filter, bool topology_only = false)
        : GraphScanLayout(context, info, graph_prefix, adjacency, types, names, output_columns, predicate_columns,
                          filter, true, topology_only),
          roots(vertex_chunk_size),
          frontier(vertex_chunk_size),
          edge_chunk_size(info->GetChunkSize()),
          workers(context.db->NumberOfThreads()) {
        if (!root_ids.empty() && !excluded_ids.empty()) {
            excluded = std::make_unique<ChunkFrontier>(vertex_chunk_size);
            ChunkFrontier::Inserter insert(*excluded);
            idx_t checked = 0;
            for (auto vid : excluded_ids) {
                if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                insert.Insert(vid);
            }
            // Topology must be filtered before opening output property groups.
            for (auto& group : groups) {
                if (!group.property_group) group.predicate_group = true;
            }
        }
        // Validate non-excluded roots before inserting them, even if LIMIT never reads their partitions.
        ChunkFrontier::Inserter insert(roots);
        idx_t checked = 0;
        for (auto vid : root_ids) {
            if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
            if (excluded && excluded->Contains(vid)) continue;
            if (roots.Empty()) vertex_count = counts.VertexCount(adjacency);
            if (vid < 0 || vid >= vertex_count)
                throw IOException("Invalid GraphAr vertex index " + std::to_string(vid));
            insert.Insert(vid);
        }
        if (roots.Empty()) {
            phase.store(Phase::SECOND, std::memory_order_relaxed);
            return;
        }
        max_threads = workers;
        root_reader.emplace(roots);
        queue.emplace(roots.ChunkCount(), edge_chunk_size, workers, CanSplitFile(true));
        metadata_only =
            std::none_of(groups.begin(), groups.end(), [&](const auto& group) { return GroupActive(group, false); });
    }

    static void SetCommonParameters(TableFunction& fun) {
        fun.projection_pushdown = true;
        fun.get_metrics = GraphScanLocal::GetMetrics;
        fun.get_virtual_columns = ScanVirtualColumns;
    }

    // A single root task can generate many second-hop tasks.
    idx_t MaxThreads() const override { return max_threads; }

    AcquireResult Acquire(ClientContext& context, ScanTask& task, bool& root_task, TableFunctionInput& input,
                          idx_t& task_id) {
        // After publication the second-phase queue is immutable except for its own dispatcher lock.
        if (phase.load(std::memory_order_acquire) != Phase::SECOND) {
            std::unique_lock<std::mutex> guard(lock);
            while (phase.load(std::memory_order_relaxed) != Phase::SECOND) {
                if (barrier.Reserve()) {
                    const bool roots_phase = phase.load(std::memory_order_relaxed) == Phase::ROOTS;
                    guard.unlock();
                    const bool acquired = roots_phase ? NextPhysical(context, input, task, task_id, true)
                                                      : NextCount(context, input, task, task_id);
                    guard.lock();
                    bool transition = barrier.Acquired(acquired);
                    if (acquired && roots_phase) {
                        root_task = true;
                        return AcquireResult::TASK;
                    }
                    if (acquired) {
                        // The count queue publishes ordered IDs, even if workers acquire the phase lock out of order.
                        if (task_id >= logical_counts.size()) logical_counts.resize(task_id + 1);
                        const auto rows = task.ranges.front().second;
                        try {
                            AddLogicalRows(logical_total, rows);
                        } catch (const std::overflow_error& e) {
                            throw IOException("%s", e.what());
                        }
                        logical_counts[task_id] = {task.vertex_chunk, rows};
                        task = ScanTask{};
                        transition = barrier.Complete();
                    }
                    if (transition) PublishNextPhase(guard);
                    continue;
                }
                if (input.interrupt_state && input.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
                    waiting.push_back(*input.interrupt_state);
                    return AcquireResult::BLOCKED;
                }
                return AcquireResult::FINISHED;
            }
        }
        root_task = false;
        if (!queue) return AcquireResult::FINISHED;
        const bool acquired =
            metadata_only ? NextLogical(context, task, task_id) : NextPhysical(context, input, task, task_id, false);
        return acquired ? AcquireResult::TASK : AcquireResult::FINISHED;
    }

    void Complete(ClientContext&, bool root_task, ChunkFrontier& neighbors) {
        if (!root_task) return;
        std::unique_lock<std::mutex> guard(lock);
        frontier.Merge(std::move(neighbors));
        if (barrier.Complete()) PublishNextPhase(guard);
    }

private:
    enum class Phase { ROOTS, COUNTS, SECOND };

    struct Selection {
        uint64_t chunk;
        const ChunkVertices* borrowed = nullptr;
        std::optional<ChunkVertices> owned;
    };

    struct HopPartition {
        HopPartition(int64_t chunk, int64_t size, int64_t rows) : files(chunk, size, rows), chunk(chunk) {}
        HopPartition(Selection selected, int64_t size)
            : files(static_cast<int64_t>(selected.chunk), size), chunk(selected.chunk) {
            if (selected.borrowed)
                vids.emplace(*selected.borrowed);
            else
                vids.emplace(std::move(*selected.owned));
        }
        PhysicalPartition& Files() { return files; }

        PhysicalPartition files;
        uint64_t chunk;
        std::optional<ChunkVertices::RangeCursor> vids;
        std::optional<ChunkVertices::RangeCursor::Range> next_vid;
        std::optional<CsrOffsetChunk> offsets;
        int64_t previous_end = 0;
    };

    Selection Reserve(bool root_phase) {
        if (root_phase) {
            const auto [chunk, vertices] = root_reader->Next();
            return {chunk, vertices, std::nullopt};
        }
        auto [chunk, vertices] = frontier.TakeFirst();
        return {chunk, nullptr, std::move(vertices)};
    }

    template <class Check>
    bool PullRange(OffsetReader& reader, HopPartition& part, RowRange& result, Check check) const {
        if (!part.vids) return false;
        if (!part.next_vid) part.next_vid = part.vids->Next(check);
        if (!part.next_vid) {
            part.vids.reset();
            part.offsets.reset();
            return false;
        }
        const auto [begin, end] = *part.next_vid;
        const auto width = static_cast<uint64_t>(vertex_chunk_size);
        const auto base = part.chunk * width;
        const auto domain = static_cast<uint64_t>(std::max<int64_t>(0, vertex_count));
        const auto available = base < domain ? std::min(width, domain - base) : 0;
        if (end > available) {
            const auto invalid = static_cast<int64_t>(base + std::max(begin, available));
            throw IOException("Invalid GraphAr vertex index " + std::to_string(invalid));
        }
        if (!part.offsets) part.offsets.emplace(reader.ReadChunk(static_cast<int64_t>(base)));
        result = part.offsets->GetRange(static_cast<int64_t>(begin), static_cast<int64_t>(end - begin));
        if (result.first < part.previous_end) throw IOException("Invalid GraphAr adjacency range order");
        part.previous_end = result.second;
        // One VID-range lookahead releases the offset table and consumed frontier even if the last CSR run spans many
        // files.
        part.next_vid = part.vids->Next(check);
        if (!part.next_vid) {
            part.vids.reset();
            part.offsets.reset();
        }
        return true;
    }

    bool NextPhysical(ClientContext& context, TableFunctionInput& input, ScanTask& task, idx_t& task_id,
                      bool root_phase) {
        auto& local = input.local_state->Cast<GraphScanLocal>();
        return queue->Next(
            [&](int64_t) { return Reserve(root_phase); },
            [&](Selection selected) { return HopPartition(std::move(selected), edge_chunk_size); },
            [&](HopPartition& part) {
                context.InterruptCheck();
                auto& reader = local.PlanningOffsets();
                idx_t work = 0;
                auto check = [&] {
                    if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                };
                return part.files.NextFile([&](RowRange& range) { return PullRange(reader, part, range, check); });
            },
            [&](ChunkTask physical, uint64_t parallelism) {
                return PrepareTask(context, std::move(physical), parallelism, root_phase);
            },
            task, task_id);
    }

    // Metadata-only scans need exact global cardinality before balancing. Use the same workers and
    // queue for a count-only pass, producing one compact count per non-empty partition, not a physical plan.
    bool NextCount(ClientContext& context, TableFunctionInput& input, ScanTask& task, idx_t& task_id) {
        auto& local = input.local_state->Cast<GraphScanLocal>();
        return queue->Next<true>([&](int64_t) { return Reserve(false); },
                                 [&](Selection selected) {
                                     context.InterruptCheck();
                                     HopPartition part(std::move(selected), edge_chunk_size);
                                     auto& reader = local.PlanningOffsets();
                                     idx_t work = 0;
                                     auto check = [&] {
                                         if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                                     };
                                     int64_t rows = 0;
                                     RowRange range;
                                     while (PullRange(reader, part, range, check)) {
                                         // Disjoint, validated ranges in one partition sum to at most the last offset.
                                         rows += range.second - range.first;
                                     }
                                     return HopPartition(static_cast<int64_t>(part.chunk), VidRanges::limit, rows);
                                 },
                                 [](HopPartition& part) { return part.files.NextFile(); },
                                 [&](ChunkTask physical, uint64_t parallelism) {
                                     return PrepareTask(context, std::move(physical), parallelism);
                                 },
                                 task, task_id);
    }

    bool NextLogical(ClientContext& context, ScanTask& task, idx_t& task_id) {
        return queue->Next<true>([&](int64_t index) { return logical_counts[index]; },
                                 [&](RowRange count) {
                                     context.InterruptCheck();
                                     return HopPartition(count.first, logical_size, count.second);
                                 },
                                 [](HopPartition& part) { return part.files.NextFile(); },
                                 [&](ChunkTask physical, uint64_t parallelism) {
                                     return PrepareTask(context, std::move(physical), parallelism);
                                 },
                                 task, task_id);
    }

    void PublishNextPhase(std::unique_lock<std::mutex>& guard) {
        // No producer or task of the previous phase remains in flight. Other workers can only park.
        const bool roots_phase = phase.load(std::memory_order_relaxed) == Phase::ROOTS;
        guard.unlock();
        queue.reset();
        auto next_phase = Phase::SECOND;
        if (roots_phase) {
            root_reader.reset();
            frontier.Exclude(roots);
            roots = ChunkFrontier(vertex_chunk_size);
            if (!frontier.Empty()) {
                if (metadata_only) {
                    next_phase = Phase::COUNTS;
                    queue.emplace(frontier.ChunkCount(), VidRanges::limit, workers, false);
                } else {
                    queue.emplace(frontier.ChunkCount(), edge_chunk_size, workers, CanSplitFile());
                }
            }
        } else {
            logical_size = LogicalTaskSize(logical_total, workers);
            if (!logical_counts.empty()) queue.emplace(logical_counts.size(), logical_size, workers, false);
        }
        // As before, DuckDB cancels parked tasks if planning throws.
        guard.lock();
        barrier = RootPhaseBarrier{};
        phase.store(next_phase, std::memory_order_release);
        vector<InterruptState> wake;
        wake.swap(waiting);
        guard.unlock();
        for (auto& interrupt : wake) interrupt.Callback();
        guard.lock();
    }

    std::mutex lock;
    RootPhaseBarrier barrier;
    int64_t vertex_count = 0;
    std::atomic<Phase> phase{Phase::ROOTS};
    idx_t max_threads = 1;
    bool metadata_only = false;
    ChunkFrontier roots;
    ChunkFrontier frontier;
    const int64_t edge_chunk_size;
    const idx_t workers;
    std::optional<ChunkFrontier::Reader> root_reader;
    std::optional<PartitionScanQueue<ScanTask, HopPartition>> queue;
    std::vector<RowRange> logical_counts;
    int64_t logical_size = 1;
    int64_t logical_total = 0;
    vector<InterruptState> waiting;
};

}  // namespace duckdb::graphar_scan
