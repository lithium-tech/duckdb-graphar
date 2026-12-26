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

class HopScanGlobal final : public GlobalTableFunctionState {
public:
    HopScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                  const std::string& graph_prefix, graphar::AdjListType adjacency, GraphArCounts& counts,
                  std::span<const graphar::IdType> root_ids, std::span<const graphar::IdType> excluded_ids,
                  const vector<LogicalType>& types, const vector<std::string>& names,
                  const TableFunctionInitInput& input, const vector<column_t>& predicate_columns,
                  const Expression* filter, bool topology_only = false)
        : memory(std::make_shared<ScanMemoryResource>(context)),
          adjacency(adjacency),
          vertex_chunk_size(adjacency == graphar::AdjListType::ordered_by_source ? info->GetSrcChunkSize()
                                                                                 : info->GetDstChunkSize()),
          count_reader(context, counts),
          root_domain(VidRanges::Full(memory.get())),
          second_domain(VidRanges::Full(memory.get())),
          edge_chunk_size(info->GetChunkSize()),
          workers(context.db->NumberOfThreads()) {
        const column_t anchor = adjacency == graphar::AdjListType::ordered_by_source ? 0 : 1;
        // Unlike an edge table scan, traversal has a fixed physical anchor.
        auto spec = BuildScanSpec(context, input, 2, memory, true, anchor);
        bool empty = false;
        root_domain = AddTraversalPredicate(context, spec, anchor, predicate_columns, filter, empty);
        const bool safe = spec.traversal_safe;
        second_domain = root_domain.Copy(memory.get());
        // Output restrictions cannot suppress evaluations of a potentially
        // throwing or volatile traversal expression, even in the final phase.
        if (safe) {
            second_domain.Intersect(std::move(spec.domains[anchor]));
            membership_expressions = std::move(spec.membership[anchor]);
        }

        std::shared_ptr<ChunkFrontier> excluded;
        if (!root_ids.empty() && !excluded_ids.empty()) {
            excluded = std::make_shared<ChunkFrontier>(vertex_chunk_size, memory.get());
            ChunkFrontier::Inserter insert(*excluded);
            idx_t checked = 0;
            for (auto vid : excluded_ids) {
                if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                insert.Insert(vid);  // The exclusion mask has no domain bound.
            }
        }
        // A proven empty scan still validates every non-excluded input VID,
        // but needs neither root membership nor physical projections.
        auto finish_empty = [&] {
            roots.reset();
            root_domain = VidRanges::Full(memory.get());
            second_domain = VidRanges::Full(memory.get());
            membership_expressions = std::vector<const Expression*>{};
            layout = std::make_unique<GraphScanLayout>(memory, adjacency, vertex_chunk_size);
            phase.store(Phase::SECOND, std::memory_order_relaxed);
        };
        idx_t checked = 0;
        auto check = [&] {
            if (checked++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
        };
        size_t first = 0;
        for (; first < root_ids.size(); ++first) {
            check();
            if (!excluded || !excluded->Contains(root_ids[first])) break;
        }
        if (first == root_ids.size()) {
            finish_empty();
            return;
        }
        vertex_count = count_reader.VertexCount(adjacency);
        // second_domain is a subset of root_domain, including when output
        // restrictions cannot be applied to traversal.
        const auto second_singleton = second_domain.Singleton();
        // An excluded singleton cannot be emitted by either phase. Reuse
        // validation-only execution before allocating any root membership.
        const auto required = empty || (second_singleton && excluded && excluded->Contains(*second_singleton))
                                  ? uint64_t{0}
                                  : second_domain.CountWithin(vertex_count);
        if (!required) {
            for (auto vid : root_ids.subspan(first)) {
                check();
                if (excluded && excluded->Contains(vid)) continue;
                if (vid < 0 || vid >= vertex_count)
                    throw IOException("Invalid GraphAr vertex index " + std::to_string(vid));
            }
            finish_empty();
            return;
        }
        roots = std::make_unique<ChunkFrontier>(vertex_chunk_size, memory.get(), vertex_count);
        std::optional<int64_t> root_anchor = root_ids[first];
        {
            ChunkFrontier::Inserter insert(*roots);
            if (!insert.Insert(*root_anchor))
                throw IOException("Invalid GraphAr vertex index " + std::to_string(*root_anchor));
            for (auto vid : root_ids.subspan(first + 1)) {
                check();
                if (excluded && excluded->Contains(vid)) continue;
                if (root_anchor && *root_anchor != vid) root_anchor.reset();
                if (!insert.Insert(vid)) throw IOException("Invalid GraphAr vertex index " + std::to_string(vid));
            }
        }
        const auto root_singleton = root_domain.Singleton();
        if ((root_anchor && !root_domain.IsFull() && !root_domain.Intersects(*root_anchor, *root_anchor + 1)) ||
            (root_singleton && !roots->Contains(*root_singleton))) {
            finish_empty();
            return;
        }
        // R and X are disjoint in the vertex domain. If they cover every
        // eligible second-hop anchor, no second-phase output is possible.
        // The input lengths give a cheap necessary bound; count only the
        // existing sparse members or bitmap words when coverage is possible.
        bool single_phase = false;
        const auto input_bound = std::min<uint64_t>(root_ids.size(), vertex_count);
        const auto exclusion_bound = std::min<uint64_t>(excluded_ids.size(), vertex_count);
        if (required <= input_bound + exclusion_bound) {
            if (second_domain.IsFull() && !excluded) {
                single_phase = roots->CoversDomain(check);
                // A published output membership still needs physical selection.
                // Reuse the final-phase producer rather than scanning every
                // partition on the unconditional count-based path.
                full_domain = single_phase && membership_expressions.empty();
            } else if (second_singleton) {
                // An excluded singleton was handled before building roots.
                // All remaining input roots have now been validated.
                single_phase = roots->Contains(*second_singleton);
                if (single_phase && !root_anchor) {
                    // No second frontier needs the original membership now.
                    // Reserve only the selected root, not every root partition.
                    roots = std::make_unique<ChunkFrontier>(vertex_chunk_size, memory.get(), vertex_count);
                    ChunkFrontier::Inserter(*roots).Insert(*second_singleton);
                }
            } else {
                const auto covered = roots->CountInRanges(second_domain.Ranges(), vertex_count, check);
                single_phase = covered == required ||
                               (excluded && required - covered ==
                                                excluded->CountInRanges(second_domain.Ranges(), vertex_count, check));
            }
        }

        // Singleton roots are already established by validation and
        // deduplication; no CSR lookup is needed to reconstruct their anchor.
        const auto known_root = root_singleton ? root_singleton : root_anchor;
        const auto known_second = second_singleton ? second_singleton : single_phase ? root_anchor : std::nullopt;
        if (!single_phase) {
            auto root_spec = spec.CopyProjection();
            root_spec.ConsumeVidFilters(anchor, false);
            root_layout =
                std::make_unique<GraphScanLayout>(context, info, graph_prefix, adjacency, types, names, root_spec, true,
                                                  topology_only, true, false, excluded, known_root);
        }
        // Exact output VID terms can only be consumed by a phase that used
        // the output restriction in its physical selection.
        spec.ConsumeVidFilters(anchor, safe);
        layout = std::make_unique<GraphScanLayout>(context, info, graph_prefix, adjacency, types, names, spec, false,
                                                   topology_only, true, safe, excluded, known_second);
        max_threads = workers;
        metadata_only = layout->groups.empty();
        if (single_phase) {
            phase.store(Phase::SECOND, std::memory_order_relaxed);
            const auto partitions = roots->ChunkCount();
            if (full_domain)
                roots.reset();
            else {
                // A single-phase traversal consumes the selected roots just
                // like the ordinary final phase; no detached root reader.
                frontier = std::move(roots);
                layout->InitializeOffsets(context);
            }
            queue.emplace(partitions, edge_chunk_size, workers, metadata_only || layout->CanSplitFile(), memory.get(),
                          true);
            return;
        }
        layout->InitializeOffsets(context);
        frontier = std::make_unique<ChunkFrontier>(vertex_chunk_size, memory.get(), vertex_count);
        root_reader.emplace(*roots);
        queue.emplace(roots->ChunkCount(), edge_chunk_size, workers, root_layout->CanSplitFile(), memory.get(), true);
    }

    GraphScanLayout& Layout() const { return *layout; }

    static void SetCommonParameters(TableFunction& fun) {
        fun.projection_pushdown = true;
        fun.filter_pushdown = true;
        fun.filter_prune = true;
        fun.get_metrics = GraphScanLocal::GetMetrics;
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
                const auto result = NextPhysical(context, input, task, task_id, true);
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
                    if (!reader) reader = std::make_unique<RootScan>(context, *root_layout, vertex_count);
                    reader->scan.task = std::move(task);
                    reader->scan.root_task = true;
                    reader->scan.StartTask(context, *root_layout);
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
        const bool emitted = scan.ReadTask<true>(context, *root_layout, output);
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
        HopPartition(Selection selected, int64_t size, std::pmr::memory_resource* memory, bool intersects)
            : files(static_cast<int64_t>(selected.chunk), size, memory), chunk(selected.chunk), batch(memory) {
            if (!intersects) return;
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
        VidRangeIntersection intersection;
        std::optional<PlanningCsrOffsetChunk> offsets;
        std::optional<VidMembershipRanges> membership_ranges;
        std::optional<int64_t> full_count;
    };

    Selection Reserve(bool root_phase) {
        if (root_phase) {
            const auto [chunk, vertices] = root_reader->Next();
            return {chunk, vertices, std::nullopt};
        }
        auto [chunk, vertices] = frontier->TakeFirst();
        return {chunk, nullptr, std::move(vertices)};
    }

    bool IntersectsPartition(uint64_t chunk, const VidRanges& domain) const {
        if (domain.IsFull()) return true;
        const auto base = static_cast<int64_t>(chunk * static_cast<uint64_t>(vertex_chunk_size));
        return domain.Intersects(base, base + std::min(vertex_chunk_size, vertex_count - base));
    }

    template <class Check>
    bool PullRange(ClientContext& context, GraphScanLocal& local, HopPartition& part, RowRange& result, Check check,
                   const VidRanges& domain, bool root_phase) {
        if (!part.vids) return false;
        const auto width = static_cast<uint64_t>(vertex_chunk_size);
        const auto base = part.chunk * width;
        const auto available = std::min(width, static_cast<uint64_t>(vertex_count) - base);
        auto pull = [&]() -> std::optional<RowRange> {
            return part.intersection.Next(
                [&]() -> std::optional<RowRange> {
                    const auto next = part.vids->Next(check);
                    if (!next) return std::nullopt;
                    return RowRange{static_cast<int64_t>(next->first), static_cast<int64_t>(next->second)};
                },
                static_cast<int64_t>(base), domain, check);
        };
        // Never let an output membership filter determine root neighbors.
        if (!root_phase && !membership_expressions.empty()) {
            if (!part.membership_ranges) part.membership_ranges.emplace(memory.get());
            const auto next = local.NextMembershipEdgeRange(
                context, count_reader, static_cast<int64_t>(part.chunk), static_cast<int64_t>(available),
                static_cast<int64_t>(base), membership_expressions, *part.membership_ranges, part.offsets,
                part.full_count, pull, [&] { context.InterruptCheck(); });
            if (!next) {
                part.vids.reset();
                part.offsets.reset();
                part.membership_ranges.reset();
                return false;
            }
            result = *next;
            if (part.membership_ranges->Exhausted(part.intersection.Exhausted(part.vids->Exhausted()))) {
                part.files.FinishRanges(part.membership_ranges->EndsAt(static_cast<int64_t>(available)));
                part.vids.reset();
                part.offsets.reset();
                part.membership_ranges.reset();
            }
            return true;
        }
        const auto ranges = part.batch.Next(pull, [&](RowRange first) {
            return part.offsets && part.offsets->NeedsLookahead(first.second) ? STANDARD_VECTOR_SIZE : 1;
        });
        if (ranges.empty()) {
            part.vids.reset();
            part.offsets.reset();
            return false;
        }
        result = local.MapEdgeRange(context, count_reader, static_cast<int64_t>(part.chunk),
                                    static_cast<int64_t>(available), ranges.front(), part.offsets, ranges);
        if (part.batch.Done(part.intersection.Exhausted(part.vids->Exhausted()))) {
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
            [&](Selection selected) {
                const bool intersects = IntersectsPartition(selected.chunk, root_phase ? root_domain : second_domain);
                return HopPartition(std::move(selected), edge_chunk_size, memory.get(), intersects);
            },
            [&](HopPartition& part) {
                context.InterruptCheck();
                idx_t work = 0;
                auto check = [&] {
                    if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                };
                return part.files.NextFile([&](RowRange& range) {
                    return PullRange(context, local, part, range, check, root_phase ? root_domain : second_domain,
                                     root_phase);
                });
            },
            [&](ChunkTask physical, uint64_t parallelism) {
                return (root_phase ? *root_layout : *layout).PrepareTask(context, std::move(physical), parallelism);
            },
            task, task_id, [&] { context.BlockingInterruptCheck(); }, &input);
    }

    // A logical partition is initially one task; the same queue budget that
    // governs physical splitting can subdivide it without an edge file size.
    std::vector<ScanTask> PrepareLogicalTask(ChunkTask physical, uint64_t parallelism) const {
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
                                     const bool intersects = IntersectsPartition(selected.chunk, second_domain);
                                     HopPartition part(std::move(selected), edge_chunk_size, memory.get(), intersects);
                                     idx_t work = 0;
                                     auto check = [&] {
                                         if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
                                     };
                                     int64_t rows = 0;
                                     RowRange range;
                                     while (PullRange(context, local, part, range, check, second_domain, false)) {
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
        return queue->Next<true>(
            [](int64_t chunk) { return chunk; },
            [&](int64_t chunk) {
                context.InterruptCheck();
                const auto rows = count_reader.EdgeCount(adjacency, chunk);
                return HopPartition(chunk, metadata_only ? std::numeric_limits<int64_t>::max() : edge_chunk_size, rows,
                                    memory.get());
            },
            [](HopPartition& part) { return part.files.NextFile(); },
            [&](ChunkTask physical, uint64_t parallelism) {
                return metadata_only ? PrepareLogicalTask(std::move(physical), parallelism)
                                     : layout->PrepareTask(context, std::move(physical), parallelism);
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
        root_layout.reset();
        root_reader.reset();
        frontier->Exclude(*roots, [&] { context.InterruptCheck(); });
        roots.reset();
        if (!frontier->Empty()) {
            queue.emplace(frontier->ChunkCount(), edge_chunk_size, workers, metadata_only || layout->CanSplitFile(),
                          memory.get(), true);
        }
        guard.lock();
        CheckFailure();
        context.BlockingInterruptCheck();
        phase.store(Phase::SECOND, std::memory_order_release);
        Wake(guard);
    }

    const std::shared_ptr<ScanMemoryResource> memory;
    const graphar::AdjListType adjacency;
    const int64_t vertex_chunk_size;
    std::unique_ptr<GraphScanLayout> layout;
    std::unique_ptr<GraphScanLayout> root_layout;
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
    std::unique_ptr<ChunkFrontier> roots;
    std::unique_ptr<ChunkFrontier> frontier;
    VidRanges root_domain;
    VidRanges second_domain;
    std::vector<const Expression*> membership_expressions;
    const int64_t edge_chunk_size;
    const idx_t workers;
    std::optional<ChunkFrontier::Reader> root_reader;
    std::optional<PartitionScanQueue<ScanTask, HopPartition, NativePartitionWait>> queue;
};

}  // namespace duckdb::graphar_scan
