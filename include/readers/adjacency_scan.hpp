#pragma once

#include "readers/edge_scan.hpp"
#include "readers/native_partition_wait.hpp"
#include "readers/partition_scan_queue.hpp"
#include "utils/type_info.hpp"

#include <duckdb/parallel/interrupt.hpp>
#include <duckdb/parallel/thread_context.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <limits>
#include <span>

namespace duckdb::graphar_scan {

class HopScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    HopScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                  const std::string& graph_prefix, graphar::AdjListType adjacency, GraphArCounts& counts,
                  std::span<const graphar::IdType> root_ids, std::span<const graphar::IdType> excluded_ids,
                  const vector<LogicalType>& types, const vector<std::string>& names,
                  const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                  const Expression* filter, bool topology_only = false)
        : GraphScanLayout(context, info, graph_prefix, adjacency, types, names, output_columns, predicate_columns,
                          filter ? filter->Copy() : nullptr, true, topology_only),
          count_reader(context, counts),
          edge_chunk_size(info->GetChunkSize()),
          workers(context.db->NumberOfThreads()) {
        if (!root_ids.empty() && !excluded_ids.empty()) {
            excluded = std::make_unique<ChunkFrontier>(vertex_chunk_size, memory.get());
            ChunkFrontier::Inserter insert(*excluded);
            idx_t checked = 0;
            for (auto vid : excluded_ids) {
                if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                insert.Insert(vid);  // The exclusion mask has no domain bound.
            }
            // Topology must be filtered before opening output property groups.
            for (auto& group : groups) {
                if (!group.property_group) group.predicate_group = true;
            }
        }
        // Validate non-excluded roots before inserting them, even if LIMIT never reads their partitions.
        std::optional<ChunkFrontier::Inserter> insert;
        idx_t checked = 0;
        for (auto vid : root_ids) {
            if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
            if (excluded && excluded->Contains(vid)) continue;
            if (!roots) {
                vertex_count = count_reader.VertexCount(adjacency);
                roots.emplace(vertex_chunk_size, memory.get(), vertex_count);
                frontier.emplace(vertex_chunk_size, memory.get(), vertex_count);
                insert.emplace(*roots);
            }
            if (!insert->Insert(vid)) throw IOException("Invalid GraphAr vertex index " + std::to_string(vid));
        }
        if (!roots) {
            phase.store(Phase::SECOND, std::memory_order_relaxed);
            return;
        }
        max_threads = workers;
        metadata_only =
            std::none_of(groups.begin(), groups.end(), [&](const auto& group) { return GroupActive(group, false); });
        // With all vertices already roots, no second frontier can exist. The
        // normal output/predicate projection suffices, even for filtered hops.
        if (!excluded && root_ids.size() >= static_cast<uint64_t>(vertex_count) &&
            roots->CoversDomain([&] { context.InterruptCheck(); })) {
            full_domain = true;
            const auto partitions = roots->ChunkCount();
            roots.reset();
            frontier.reset();
            queue.emplace(partitions, edge_chunk_size, workers, metadata_only || CanSplitFile(), memory.get(), true);
            phase.store(Phase::SECOND, std::memory_order_relaxed);
            return;
        }
        InitializeOffsets(context);
        root_reader.emplace(*roots);
        queue.emplace(roots->ChunkCount(), edge_chunk_size, workers, CanSplitFile(true), memory.get(), true);
    }

    //! BindData: the bind data of the hop function, which carries its planning timings.
    template <class BindData>
    static void SetCommonParameters(TableFunction& fun) {
        fun.projection_pushdown = true;
        fun.get_metrics = GraphScanLocal::GetScanMetrics<BindData, HopScanGlobal>;
        fun.get_virtual_columns = ScanVirtualColumns;
    }

    // A single root task can generate many second-hop tasks.
    idx_t MaxThreads() const override { return max_threads; }

    void Execute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
        auto& local = input.local_state->Cast<GraphScanLocal>();
        if (phase.load(std::memory_order_acquire) != Phase::SECOND) {
            try {
                if (ExecuteRoots(context, local, input, output)) return;
            } catch (...) {
                PhaseLock guard(waiting.lock);
                if (!failure) failure = std::current_exception();
                Wake(guard);
                throw;
            }
        }
        local.Execute(context, *this, input, output);
    }

    void CompleteTask() { queue->Complete(); }

    // Only the second phase uses pipeline-local, resumable physical tasks.
    PartitionAcquireResult Acquire(ClientContext& context, ScanTask& task, TableFunctionInput& input, idx_t& task_id) {
        if (!queue) return PartitionAcquireResult::EXHAUSTED;
        if (full_domain) return NextFull(context, input, task, task_id);
        return metadata_only ? NextLogical(context, input, task, task_id)
                             : NextPhysical(context, input, task, task_id, false);
    }

private:
    enum class Phase { ROOTS, SECOND };
    using PhaseLock = annotated_unique_lock<annotated_mutex>;

    // A root cursor belongs to the scan, not to the pipeline task that emitted its previous vector.
    // Its native reader context must have the same lifetime as the cursor.
    struct RootScan {
        RootScan(ClientContext& context, GraphScanLayout& layout, int64_t vertex_count)
            : thread(context), execution(context, thread, nullptr), scan(execution, layout, vertex_count) {}
        ThreadContext thread;
        ExecutionContext execution;
        GraphScanLocal scan;
    };

    // The DuckDB blocking state owns the registrations. Take them while the phase state is locked,
    // then invoke callbacks outside the lock, exactly once for each registration.
    void Wake(PhaseLock& guard) {
        phase_changed.notify_all();
        auto tasks = waiting.TakeBlockedTasks();
        if (tasks.empty()) return;
        guard.unlock();
        for (auto& task : tasks) task.Callback();
        guard.lock();
    }

    void CheckFailure() const {
        if (failure) std::rethrow_exception(failure);
    }

    // True means rows or BLOCKED; false means SECOND. An empty synchronous
    // result would retire a DuckDB source worker before the second phase.
    bool ExecuteRoots(ClientContext& context, GraphScanLocal& local, TableFunctionInput& input, DataChunk& output) {
        context.InterruptCheck();
        PhaseLock guard(waiting.lock);
        while (true) {
            CheckFailure();
            const auto current = phase.load(std::memory_order_relaxed);
            if (current == Phase::SECOND) return false;
            if (!ready_roots.empty()) {
                auto reader = std::move(ready_roots.back());
                ready_roots.pop_back();
                guard.unlock();
                if (ScanRoot(context, local, output, std::move(reader))) return true;
                guard.lock();
                continue;
            }
            if (barrier.Reserve()) {
                guard.unlock();
                ScanTask task(memory.get());
                idx_t task_id;
                const auto result = [&] {
                    // The root phase plans its tasks here, outside the second-phase scan loop.
                    GraphArTimingScope acquire_timer(GraphArPoint::AcquireTask);
                    return NextPhysical(context, input, task, task_id, true);
                }();
                guard.lock();
                CheckFailure();
                // A parked reservation is not evidence that the queue is exhausted.
                // A concurrent worker may have completed the barrier meanwhile.
                if (result == PartitionAcquireResult::BLOCKED) {
                    input.async_result = AsyncResultType::BLOCKED;
                    if (barrier.Parked()) PublishNextPhase(context, guard);
                    output.SetChildCardinality(0);
                    return true;
                }
                const bool acquired = result == PartitionAcquireResult::READY;
                const bool transition = barrier.Acquired(acquired);
                if (acquired) {
                    std::unique_ptr<RootScan> reader;
                    if (!idle_roots.empty()) {
                        reader = std::move(idle_roots.back());
                        idle_roots.pop_back();
                    }
                    guard.unlock();
                    if (!reader) reader = std::make_unique<RootScan>(context, *this, vertex_count);
                    reader->scan.task = std::move(task);
                    reader->scan.root_task = true;
                    reader->scan.StartTask(context, *this);
                    if (ScanRoot(context, local, output, std::move(reader))) return true;
                    guard.lock();
                    continue;
                }
                if (transition) PublishNextPhase(context, guard);
                continue;
            }
            // Every outstanding root is either available above or executing a source callback now.
            // Its callback publishes the continuation or completes the task before returning to the sink,
            // including on failure. Waiting never depends on a future invocation by a pipeline task.
            output.SetChildCardinality(0);
            if (input.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR && input.interrupt_state &&
                input.interrupt_state->CanCallback() && waiting.BlockTask(*input.interrupt_state)) {
                input.async_result = AsyncResultType::BLOCKED;
                return true;
            }
            // No callback can be registered in synchronous mode. An active
            // acquisition, root reader or phase transition will notify us;
            // periodically check interruption if that I/O has not completed.
            context.BlockingInterruptCheck();
            phase_changed.wait_for(guard, interruption_poll_interval);
        }
    }

    bool ScanRoot(ClientContext& context, GraphScanLocal& local, DataChunk& output, std::unique_ptr<RootScan> reader) {
        auto& scan = reader->scan;
        const bool emitted = scan.ReadTask<true>(context, *this, output);
        const bool done = scan.TaskDone();
        if (done) scan.ResetTask(context);
        scan.TransferMetrics(context, local);
        // The outstanding task is not completed until its frontier is merged.
        // Destination chunks can merge concurrently; the phase lock is only
        // used for task publication and the barrier, not for VID processing.
        if (done) {
            frontier->Merge(std::move(scan.neighbors), [&] { context.InterruptCheck(); });
            queue->Complete();
        }
        PhaseLock guard(waiting.lock);
        CheckFailure();
        if (done) {
            idle_roots.push_back(std::move(reader));
            if (barrier.Complete()) PublishNextPhase(context, guard);
        } else {
            ready_roots.push_back(std::move(reader));
            // Wake before returning output: a downstream LIMIT may never call this worker again.
            Wake(guard);
        }
        return emitted;
    }

    struct Selection {
        uint64_t chunk;
        const ChunkVertices* borrowed = nullptr;
        std::optional<ChunkVertices> owned;
    };

    struct HopPartition {
        HopPartition(int64_t chunk, int64_t size, int64_t rows, std::pmr::memory_resource* memory)
            : files(chunk, size, rows, memory), chunk(chunk), batch(memory) {}
        HopPartition(Selection selected, int64_t size, std::pmr::memory_resource* memory)
            : files(static_cast<int64_t>(selected.chunk), size, memory), chunk(selected.chunk), batch(memory) {
            if (selected.borrowed)
                vids.emplace(*selected.borrowed);
            else
                vids.emplace(std::move(*selected.owned));
        }
        PhysicalPartition& Files() { return files; }

        PhysicalPartition files;
        uint64_t chunk;
        std::optional<ChunkVertices::RangeCursor> vids;
        CsrRangeBatch batch;
        std::optional<PlanningCsrOffsetChunk> offsets;
    };

    Selection Reserve(bool root_phase) {
        if (root_phase) {
            const auto [chunk, vertices] = root_reader->Next();
            return {chunk, vertices, std::nullopt};
        }
        auto [chunk, vertices] = frontier->TakeFirst();
        return {chunk, nullptr, std::move(vertices)};
    }

    template <class Check>
    bool PullRange(ClientContext& context, GraphScanLocal& local, HopPartition& part, RowRange& result, Check check) {
        if (!part.vids) return false;
        const auto ranges = part.batch.Next(
            [&]() -> std::optional<RowRange> {
                const auto next = part.vids->Next(check);
                if (!next) return std::nullopt;
                return RowRange{static_cast<int64_t>(next->first), static_cast<int64_t>(next->second)};
            },
            [&](RowRange first) {
                return part.offsets && part.offsets->NeedsLookahead(first.second) ? STANDARD_VECTOR_SIZE : 1;
            });
        if (ranges.empty()) {
            part.vids.reset();
            part.offsets.reset();
            return false;
        }
        const auto width = static_cast<uint64_t>(vertex_chunk_size);
        const auto base = part.chunk * width;
        const auto available = std::min(width, static_cast<uint64_t>(vertex_count) - base);
        result = local.MapEdgeRange(context, count_reader, static_cast<int64_t>(part.chunk),
                                    static_cast<int64_t>(available), ranges.front(), part.offsets, ranges);
        if (part.batch.Done(part.vids->Exhausted())) {
            part.files.FinishRanges(ranges.front().second == static_cast<int64_t>(available));
            part.vids.reset();
            part.offsets.reset();
            part.batch.Release();
        }
        return true;
    }

    PartitionAcquireResult NextPhysical(ClientContext& context, TableFunctionInput& input, ScanTask& task,
                                        idx_t& task_id, bool root_phase) {
        auto& local = input.local_state->Cast<GraphScanLocal>();
        return queue->Next(
            [&](int64_t) { return Reserve(root_phase); },
            [&](Selection selected) { return HopPartition(std::move(selected), edge_chunk_size, memory.get()); },
            [&](HopPartition& part) {
                context.InterruptCheck();
                idx_t work = 0;
                auto check = [&] {
                    if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                };
                return part.files.NextFile(
                    [&](RowRange& range) { return PullRange(context, local, part, range, check); });
            },
            [&](ChunkTask physical, uint64_t parallelism) {
                return PrepareTask(context, std::move(physical), parallelism, root_phase);
            },
            task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
    }

    // A logical partition is initially one task; the same queue budget that
    // governs physical splitting can subdivide it without an edge file size.
    std::vector<ScanTask> PrepareLogicalTask(ChunkTask physical, uint64_t parallelism) const {
        GraphArTimingScope timer(GraphArPoint::PrepareTask);
        std::vector<ScanTask> result;
        const auto rows = physical.ranges.front().second;
        const auto size = LogicalTaskSize(rows, parallelism, STANDARD_VECTOR_SIZE);
        PhysicalPartition part(physical.vertex_chunk, size, rows, memory.get());
        while (auto task = part.NextFile()) result.emplace_back(std::move(*task));
        return result;
    }

    PartitionAcquireResult NextLogical(ClientContext& context, TableFunctionInput& input, ScanTask& task,
                                       idx_t& task_id) {
        auto& local = input.local_state->Cast<GraphScanLocal>();
        return queue->Next<true>([&](int64_t) { return Reserve(false); },
                                 [&](Selection selected) {
                                     context.InterruptCheck();
                                     HopPartition part(std::move(selected), edge_chunk_size, memory.get());
                                     idx_t work = 0;
                                     auto check = [&] {
                                         if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                                     };
                                     int64_t rows = 0;
                                     RowRange range;
                                     while (PullRange(context, local, part, range, check)) {
                                         // Disjoint CSR ranges in a partition sum to at most its final offset.
                                         rows += range.second - range.first;
                                     }
                                     return HopPartition(static_cast<int64_t>(part.chunk),
                                                         std::numeric_limits<int64_t>::max(), rows, memory.get());
                                 },
                                 [](HopPartition& part) { return part.files.NextFile(); },
                                 [&](ChunkTask physical, uint64_t parallelism) {
                                     return PrepareLogicalTask(std::move(physical), parallelism);
                                 },
                                 task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
    }

    PartitionAcquireResult NextFull(ClientContext& context, TableFunctionInput& input, ScanTask& task, idx_t& task_id) {
        return queue->Next<true>([](int64_t chunk) { return chunk; },
                                 [&](int64_t chunk) {
                                     context.InterruptCheck();
                                     const auto rows = count_reader.EdgeCount(adjacency, chunk);
                                     return HopPartition(
                                         chunk, metadata_only ? std::numeric_limits<int64_t>::max() : edge_chunk_size,
                                         rows, memory.get());
                                 },
                                 [](HopPartition& part) { return part.files.NextFile(); },
                                 [&](ChunkTask physical, uint64_t parallelism) {
                                     return metadata_only ? PrepareLogicalTask(std::move(physical), parallelism)
                                                          : PrepareTask(context, std::move(physical), parallelism);
                                 },
                                 task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
    }

    void PublishNextPhase(ClientContext& context, PhaseLock& guard) {
        // Only the worker observing the completed barrier can enter this transition.
        // No acquisition, ready root, or executing root remains. Until phase publication,
        // other workers see an exhausted barrier and cannot access the retired readers or queue.
        guard.unlock();
        context.BlockingInterruptCheck();
        queue.reset();
        idle_roots.clear();
        root_reader.reset();
        frontier->Exclude(*roots, [&] { context.InterruptCheck(); });
        roots.reset();
        if (!frontier->Empty()) {
            queue.emplace(frontier->ChunkCount(), edge_chunk_size, workers, metadata_only || CanSplitFile(),
                          memory.get(), true);
        }
        guard.lock();
        CheckFailure();
        context.BlockingInterruptCheck();
        phase.store(Phase::SECOND, std::memory_order_release);
        Wake(guard);
    }

    StateWithBlockableTasks waiting;
    std::condition_variable_any phase_changed;
    std::exception_ptr failure;
    std::vector<std::unique_ptr<RootScan>> ready_roots;
    std::vector<std::unique_ptr<RootScan>> idle_roots;
    RootPhaseBarrier barrier;
    int64_t vertex_count = 0;
    std::atomic<Phase> phase{Phase::ROOTS};
    idx_t max_threads = 1;
    bool metadata_only = false;
    bool full_domain = false;
    GraphArCounts::Reader count_reader;
    std::optional<ChunkFrontier> roots;
    std::optional<ChunkFrontier> frontier;
    const int64_t edge_chunk_size;
    const idx_t workers;
    std::optional<ChunkFrontier::Reader> root_reader;
    std::optional<PartitionScanQueue<ScanTask, HopPartition, NativePartitionWait>> queue;
};

}  // namespace duckdb::graphar_scan
