#pragma once

#include "readers/edge_scan.hpp"
#include "readers/offset_reader.hpp"

namespace duckdb::graphar_scan {

class HopScanGlobal final : public GlobalTableFunctionState, public EdgeScanLayout {
public:
    HopScanGlobal(ClientContext& context, const std::shared_ptr<graphar::EdgeInfo>& info,
                  const std::string& graph_prefix, const std::vector<graphar::IdType>& root_ids,
                  const vector<LogicalType>& types, const vector<std::string>& names,
                  const vector<column_t>& output_columns, const vector<column_t>& predicate_columns,
                  const Expression* filter, bool topology_only = false)
        : EdgeScanLayout(context, info, graph_prefix, graphar::AdjListType::ordered_by_source, types, names,
                         output_columns, predicate_columns, filter, true, topology_only),
          roots(info->GetSrcChunkSize()),
          frontier(info->GetSrcChunkSize()) {
        offsets = std::make_unique<OffsetReader>(edge_info, prefix, adjacency);
        for (auto vid : root_ids) {
            roots.Insert(vid);
        }
        tasks = Plan(context, roots);
        remaining_roots = tasks.size();
        max_threads = tasks.empty() ? 1 : context.db->NumberOfThreads();
        if (tasks.empty()) first_phase = false;
    }

    // A single root task can generate many second-hop tasks.
    idx_t MaxThreads() const override { return max_threads; }

    std::vector<ChunkTask> Plan(ClientContext& context, const ChunkFrontier& vids) {
        std::vector<ChunkTask> result;
        int64_t current_chunk = -1;
        idx_t planned = 0;
        vids.ForEach([&](int64_t vid) {
            if (planned++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
            // A negative chunk can collide with the unopened-reader sentinel (-1).
            if (vid < 0) {
                throw IOException("Invalid GraphAr vertex index " + std::to_string(vid));
            }
            const auto chunk = vid / offsets->vertex_chunk_size;
            if (chunk != current_chunk) {
                context.InterruptCheck();
                offsets->OpenTable(vid);
                current_chunk = chunk;
            }
            const auto range = offsets->GetOffsetInCurrentTable(vid % offsets->vertex_chunk_size);
            AppendRange(result, chunk, edge_info->GetChunkSize(), range.first, range.second);
        });
        return result;
    }

    AcquireResult Acquire(ChunkTask& task, bool& root_task, TableFunctionInput& input, idx_t& task_id) {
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
        // DuckDB cancels parked tasks if planning throws.
        auto next = Plan(context, frontier);
        frontier = ChunkFrontier(edge_info->GetSrcChunkSize());
        roots = ChunkFrontier(edge_info->GetSrcChunkSize());
        offsets.reset();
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
    std::vector<ChunkTask> tasks;
    size_t next_task = 0;
    size_t remaining_roots = 0;
    idx_t max_threads = 1;
    bool first_phase = true;
    ChunkFrontier roots;
    ChunkFrontier frontier;
    std::unique_ptr<OffsetReader> offsets;
    vector<InterruptState> waiting;
};

using HopScanLocal = EdgeScanLocal;

}  // namespace duckdb::graphar_scan
