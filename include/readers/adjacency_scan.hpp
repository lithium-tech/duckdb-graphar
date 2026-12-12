#pragma once

#include "readers/edge_scan.hpp"
#include "readers/offset_reader.hpp"

#include <duckdb/parallel/interrupt.hpp>

#include <graphar/reader_util.h>

#include <stdexcept>

namespace duckdb::graphar_scan {

class HopScanGlobal final : public GlobalTableFunctionState, public GraphScanLayout {
public:
    HopScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                  const std::string& graph_prefix, graphar::AdjListType adjacency,
                  const std::vector<graphar::IdType>& root_ids, const std::vector<graphar::IdType>& excluded_ids,
                  const vector<LogicalType>& types, const vector<std::string>& names,
                  const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                  const Expression* filter, bool topology_only = false)
        : GraphScanLayout(context, info, graph_prefix, adjacency, types, names, output_columns, predicate_columns,
                          filter, true, topology_only),
          roots(vertex_chunk_size),
          frontier(vertex_chunk_size) {
        if (!excluded_ids.empty()) {
            excluded = std::make_unique<ChunkFrontier>(vertex_chunk_size);
            for (auto vid : excluded_ids) excluded->Insert(vid);
            // Topology must be filtered before opening output property groups.
            for (auto& group : groups) {
                if (!group.property_group) group.predicate_group = true;
            }
        }
        for (auto vid : root_ids) {
            if (!excluded || !excluded->Contains(vid)) roots.Insert(vid);
        }
        if (roots.Empty()) {
            first_phase = false;
            return;
        }
        auto count = graphar::util::GetVertexNum(prefix, edge_info, adjacency);
        if (count.has_error()) throw IOException(count.status().message());
        vertex_count = count.value();
        offsets = std::make_unique<OffsetReader>(edge_info, prefix, adjacency);
        tasks = Plan(context, roots, true);
        remaining_roots = tasks.size();
        max_threads = tasks.empty() ? 1 : context.db->NumberOfThreads();
        if (tasks.empty()) {
            first_phase = false;
            roots = ChunkFrontier(vertex_chunk_size);
            offsets.reset();
        }
    }

    static void SetCommonParameters(TableFunction& fun) {
        fun.projection_pushdown = true;
        fun.get_metrics = GraphScanLocal::GetMetrics;
        fun.get_virtual_columns = ScanVirtualColumns;
    }

    // A single root task can generate many second-hop tasks.
    idx_t MaxThreads() const override { return max_threads; }

    std::vector<ScanTask> Plan(ClientContext& context, ChunkFrontier& vids, bool root_phase) {
        std::vector<ChunkTask> result;
        const bool metadata_only = !root_phase && std::none_of(groups.begin(), groups.end(), [&](const auto& group) {
            return GroupActive(group, false);
        });
        const auto width = static_cast<uint64_t>(vertex_chunk_size);
        const auto edge_chunk_size = edge_info->GetChunkSize();
        idx_t work = 0;
        auto check = [&] {
            if (work++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
        };
        auto plan_chunk = [&](uint64_t chunk, const ChunkVertices& vertices) {
            context.InterruptCheck();
            // VID input is signed, but frontier coordinates are unsigned (including invalid negative IDs).
            const auto base = chunk * width;
            const auto domain = static_cast<uint64_t>(std::max<int64_t>(0, vertex_count));
            const auto available = base < domain ? std::min(width, domain - base) : 0;
            bool opened = false;
            int64_t rows = 0;
            int64_t previous_end = 0;
            vertices.ForEachRange(
                [&](uint64_t begin, uint64_t end) {
                    check();
                    if (end > available) {
                        const auto invalid = static_cast<int64_t>(base + std::max(begin, available));
                        throw IOException("Invalid GraphAr vertex index " + std::to_string(invalid));
                    }
                    if (!opened) {
                        offsets->OpenTable(static_cast<int64_t>(base));
                        opened = true;
                    }
                    const auto range =
                        offsets->GetRangeInCurrentTable(static_cast<int64_t>(begin), static_cast<int64_t>(end - begin));
                    if (range.first < previous_end) throw IOException("Invalid GraphAr adjacency range order");
                    previous_end = range.second;
                    if (metadata_only) {
                        // Disjoint, validated ranges in one partition sum to at most the last offset.
                        rows += range.second - range.first;
                    } else {
                        AppendRange(result, static_cast<int64_t>(chunk), edge_chunk_size, range.first, range.second,
                                    check);
                    }
                },
                check);
            // No physical coordinates are observed when all groups are inactive, even with a row predicate.
            if (rows) result.push_back({static_cast<int64_t>(chunk), 0, {{0, rows}}});
        };
        if (root_phase) {
            vids.ForEachChunk(plan_chunk);
        } else {
            vids.ConsumeChunks(plan_chunk);
            offsets.reset();
        }
        const auto workers = context.db->NumberOfThreads();
        if (metadata_only) {
            try {
                SplitLogicalTasks(result, workers, check);
            } catch (const std::overflow_error& e) {
                throw IOException("%s", e.what());
            }
        }
        return PrepareTasks(context, std::move(result), workers, root_phase);
    }

    AcquireResult Acquire(ClientContext&, ScanTask& task, bool& root_task, TableFunctionInput& input, idx_t& task_id) {
        std::lock_guard<std::mutex> guard(lock);
        if (next_task < tasks.size()) {
            task_id = next_task;
            task = std::move(tasks[next_task++]);
            root_task = first_phase;
            return AcquireResult::TASK;
        }
        if (first_phase && input.interrupt_state &&
            input.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
            waiting.push_back(*input.interrupt_state);
            return AcquireResult::BLOCKED;
        }
        return AcquireResult::FINISHED;
    }

    void Complete(ClientContext& context, bool root_task, ChunkFrontier& neighbors) {
        if (!root_task) return;
        std::unique_lock<std::mutex> guard(lock);
        frontier.Merge(std::move(neighbors));
        if (--remaining_roots != 0) return;
        // The last root worker owns the frontier until phase two is published.
        guard.unlock();
        frontier.Exclude(roots);
        roots = ChunkFrontier(vertex_chunk_size);
        // DuckDB cancels parked tasks if planning throws.
        auto next = Plan(context, frontier, false);
        guard.lock();
        tasks = std::move(next);
        next_task = 0;
        first_phase = false;
        vector<InterruptState> wake;
        wake.swap(waiting);
        guard.unlock();
        for (auto& interrupt : wake) interrupt.Callback();
    }

private:
    std::mutex lock;
    std::vector<ScanTask> tasks;
    size_t next_task = 0;
    size_t remaining_roots = 0;
    idx_t max_threads = 1;
    int64_t vertex_count = 0;
    bool first_phase = true;
    ChunkFrontier roots;
    ChunkFrontier frontier;
    std::unique_ptr<OffsetReader> offsets;
    vector<InterruptState> waiting;
};

}  // namespace duckdb::graphar_scan
