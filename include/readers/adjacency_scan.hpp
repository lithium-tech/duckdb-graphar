#pragma once

#include "readers/edge_scan.hpp"
#include "readers/offset_reader.hpp"

#include <duckdb/parallel/interrupt.hpp>

#include <graphar/reader_util.h>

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
            groups.front().predicate_group = true;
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
        tasks = Plan(context, roots);
        remaining_roots = tasks.size();
        max_threads = tasks.empty() ? 1 : context.db->NumberOfThreads();
        if (tasks.empty()) first_phase = false;
    }

    // A single root task can generate many second-hop tasks.
    idx_t MaxThreads() const override { return max_threads; }

    std::vector<ScanTask> Plan(ClientContext& context, const ChunkFrontier& vids) {
        std::vector<ChunkTask> result;
        int64_t current_chunk = -1;
        idx_t planned = 0;
        vids.ForEach([&](int64_t vid) {
            if (planned++ % STANDARD_VECTOR_SIZE == 0) context.InterruptCheck();
            if (vid < 0 || vid >= vertex_count) {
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
        return PrepareTasks(context, std::move(result), context.db->NumberOfThreads());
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
        // DuckDB cancels parked tasks if planning throws.
        auto next = Plan(context, frontier);
        frontier = ChunkFrontier(vertex_chunk_size);
        roots = ChunkFrontier(vertex_chunk_size);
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

using HopScanLocal = GraphScanLocal;

}  // namespace duckdb::graphar_scan
