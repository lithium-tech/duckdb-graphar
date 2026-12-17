#include "utils/type_info.hpp"

#include "utils/benchmark.hpp"
#include "utils/func.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parallel/task_executor.hpp>

#include <graphar/filesystem.h>

#include <boost/json/parse.hpp>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <utility>

namespace duckdb {

GraphArCounts::EdgeTotals GraphArCounts::ReadEdgeTotals(const graphar::GraphInfo& graph) {
    EdgeTotals totals;
    const auto& extra_info = graph.GetExtraInfo();
    const auto metadata = extra_info.find("graphar_duck.edge_counts.v1");
    if (metadata == extra_info.end()) return totals;
    boost::system::error_code error;
    const auto parsed = boost::json::parse(metadata->second, error);
    if (error || !parsed.is_array()) return totals;
    for (const auto& value : parsed.as_array()) {
        if (!value.is_array()) continue;
        const auto& record = value.as_array();
        if (record.size() < 3 || !record[0].is_string() || !record[1].is_string() || !record[2].is_string()) continue;
        auto key = std::make_tuple(std::string(record[0].as_string()), std::string(record[1].as_string()),
                                   std::string(record[2].as_string()));
        std::optional<int64_t> count;
        if (record.size() == 4 && record[3].is_int64() && record[3].as_int64() >= 0) count = record[3].as_int64();
        auto [it, inserted] = totals.try_emplace(std::move(key), count);
        // Never trust a duplicated identity, even when both records carry the same count.
        if (!inserted) it->second.reset();
    }
    return totals;
}

GraphArCounts::GraphArCounts(TypeInfoPtr info, const graphar::GraphInfo& graph, const EdgeTotals* totals)
    : GraphArCounts(std::move(info), graph.GetPrefix()) {
    const auto* edge = std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&this->info);
    if (!edge) return;
    EdgeTotals local_totals;
    if (!totals) {
        local_totals = ReadEdgeTotals(graph);
        totals = &local_totals;
    }
    const auto it = totals->find(std::make_tuple((*edge)->GetSrcType(), (*edge)->GetEdgeType(), (*edge)->GetDstType()));
    if (it != totals->end()) total = it->second;
}

GraphArCounts::Reader::Reader(ClientContext& context, GraphArCounts& counts)
    : context(context), counts(counts), use_arrow(GraphArSettings::internal_reader_type(context) == "arrow") {}

int64_t GraphArCounts::Reader::ReadCount(graphar::Result<std::string> relative) {
    if (relative.has_error()) throw IOException(relative.status().message());
    context.BlockingInterruptCheck();
    int64_t count = 0;
    if (use_arrow) {
        graphar::FileSystem* filesystem;
        {
            // Publish the operation's filesystem and resolved prefix together. No file read holds this lock.
            std::lock_guard<std::mutex> guard(filesystem_lock);
            if (!arrow_fs) {
                std::string resolved_prefix;
                auto fs = graphar::FileSystemFromUriOrPath(counts.prefix, &resolved_prefix);
                if (fs.has_error()) throw IOException(fs.status().message());
                arrow_prefix = std::move(resolved_prefix);
                arrow_fs = fs.value();
            }
            filesystem = arrow_fs.get();
        }
        auto bytes = filesystem->ReadFileToValue<std::string>(arrow_prefix + relative.value());
        if (bytes.has_error()) throw IOException(bytes.status().message());
        if (bytes.value().size() != sizeof(count)) throw IOException("Invalid GraphAr count file length");
        std::memcpy(&count, bytes.value().data(), sizeof(count));
    } else {
        auto& filesystem = FileSystem::GetFileSystem(context);
        auto handle = filesystem.OpenFile(counts.prefix + relative.value(), FileFlags::FILE_FLAGS_READ);
        if (handle->GetFileSize() != sizeof(count)) throw IOException("Invalid GraphAr count file length");
        handle->Read(&count, sizeof(count), 0);
    }
    context.BlockingInterruptCheck();
    if (count < 0) throw IOException("Negative GraphAr count");
    return count;
}

class GraphArCounts::EdgeCountTask final : public BaseExecutorTask {
public:
    EdgeCountTask(TaskExecutor& executor, ClientContext& context, GraphArCounts& counts, Reader& reader,
                  graphar::AdjListType adjacency, std::atomic<uint64_t>& next, uint64_t partitions)
        : BaseExecutorTask(executor),
          context(context),
          counts(counts),
          reader(reader),
          adjacency(adjacency),
          next(next),
          partitions(partitions) {}

    static void ReadCounts(ClientContext& context, GraphArCounts& counts, Reader& reader,
                           graphar::AdjListType adjacency, std::atomic<uint64_t>& next, uint64_t partitions,
                           TaskExecutor* executor = nullptr) {
        while (true) {
            if (executor && (executor->HasError() || executor->IsCancelled())) return;
            context.BlockingInterruptCheck();
            if (counts.KnownTotal()) return;
            const auto chunk = next.fetch_add(1, std::memory_order_relaxed);
            if (chunk >= partitions) return;
            reader.EdgeCount(adjacency, static_cast<int64_t>(chunk));
        }
    }

    void ExecuteTask() override { ReadCounts(context, counts, reader, adjacency, next, partitions, &executor); }
    string TaskType() const override { return "GraphArEdgeCountTask"; }

private:
    ClientContext& context;
    GraphArCounts& counts;
    Reader& reader;
    graphar::AdjListType adjacency;
    std::atomic<uint64_t>& next;
    uint64_t partitions;
};

int64_t GraphArCounts::VertexCount(ClientContext& context) { return Reader(context, *this).VertexCount(); }

int64_t GraphArCounts::Reader::VertexCount() {
    std::call_once(counts.vertices.once, [&] {
        const auto& vertex = std::get<std::shared_ptr<graphar::VertexInfo>>(counts.info);
        const auto count = ReadCount(vertex->GetVerticesNumFilePath());
        std::lock_guard<std::mutex> guard(counts.lock);
        counts.vertices.value = count;
        counts.total = count;
    });
    context.BlockingInterruptCheck();
    return counts.vertices.value;
}

int64_t GraphArCounts::Reader::VertexCount(graphar::AdjListType adjacency) {
    LayoutCounts* layout;
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        layout = &counts.layouts[adjacency];
    }
    std::call_once(layout->vertices.once, [&] {
        const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
        const auto size = adjacency == graphar::AdjListType::ordered_by_source ||
                                  adjacency == graphar::AdjListType::unordered_by_source
                              ? edge->GetSrcChunkSize()
                              : edge->GetDstChunkSize();
        if (size <= 0) throw IOException("Invalid GraphAr chunk size");
        const auto count = ReadCount(edge->GetVerticesNumFilePath(adjacency));
        std::lock_guard<std::mutex> guard(counts.lock);
        const auto partitions = count / size + (count % size != 0);
        if (!partitions && counts.total && *counts.total != 0) {
            throw IOException("GraphAr edge total does not match partition counts");
        }
        layout->vertices.value = count;
        layout->partitions = partitions;
        if (!partitions) {
            counts.total = 0;
            if (!counts.total_layout) counts.total_layout = adjacency;
        }
    });
    context.BlockingInterruptCheck();
    return layout->vertices.value;
}

int64_t GraphArCounts::Reader::EdgeCount(graphar::AdjListType adjacency, int64_t chunk) {
    VertexCount(adjacency);
    LayoutCounts* layout;
    CountEntry* entry;
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        layout = &counts.layouts.at(adjacency);
        if (chunk < 0 || chunk >= layout->partitions) throw IOException("Invalid GraphAr edge partition");
        // Entries live for the snapshot; rehashing does not invalidate references to them.
        entry = &layout->edges.try_emplace(chunk).first->second;
    }
    std::call_once(entry->once, [&] {
        const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
        const auto count = ReadCount(edge->GetEdgesNumFilePath(chunk, adjacency));
        std::lock_guard<std::mutex> guard(counts.lock);
        if (count > std::numeric_limits<int64_t>::max() - layout->rows)
            throw IOException("GraphAr edge count exceeds BIGINT");
        const auto rows = layout->rows + count;
        const bool complete = layout->loaded + 1 == layout->partitions;
        if (counts.total && (rows > *counts.total || (complete && rows != *counts.total))) {
            throw IOException("GraphAr edge total does not match partition counts");
        }
        // Publish only after all checks: call_once retries a throwing callable.
        entry->value = count;
        layout->rows = rows;
        ++layout->loaded;
        if (complete) {
            counts.total = rows;
            if (!counts.total_layout) counts.total_layout = adjacency;
        }
    });
    context.BlockingInterruptCheck();
    return entry->value;
}

std::optional<int64_t> GraphArCounts::KnownTotal() {
    std::lock_guard<std::mutex> guard(lock);
    return total;
}

std::optional<graphar::AdjListType> GraphArCounts::KnownTotalLayout() {
    std::lock_guard<std::mutex> guard(lock);
    return total_layout;
}

int64_t GraphArCounts::EdgeTotal(ClientContext& context) {
    if (auto count = KnownTotal()) return *count;
    context.BlockingInterruptCheck();
    Reader reader(context, *this);
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    std::optional<graphar::AdjListType> best;
    int64_t partitions = 0;
    int64_t missing = std::numeric_limits<int64_t>::max();
    // All layouts hold the same edges; pick the one with the fewest count files left to read.
    for (auto adjacency : all_adj_list_types) {
        if (!edge->HasAdjacentListType(adjacency)) continue;
        context.BlockingInterruptCheck();
        reader.VertexCount(adjacency);
        std::lock_guard<std::mutex> guard(lock);
        if (total) return *total;
        const auto& layout = layouts.at(adjacency);
        const auto remaining = layout.partitions - layout.loaded;
        if (!best || remaining < missing) {
            best = adjacency;
            partitions = layout.partitions;
            missing = remaining;
        }
        // No non-empty unfinished layout can require fewer reads.
        if (missing == 1) break;
    }
    if (!best) throw IOException("GraphAr edge has no adjacency layout");
    // EdgeCount coalesces concurrent readers per entry and publishes the total
    // once a layout is complete; the lock is not held across I/O.
    const auto workers = static_cast<int64_t>(
        std::min<uint64_t>(std::max<idx_t>(1, context.db->NumberOfThreads()), static_cast<uint64_t>(missing)));
    std::atomic<uint64_t> next{0};
    if (workers <= 1) {
        EdgeCountTask::ReadCounts(context, *this, reader, *best, next, partitions);
    } else {
        TaskExecutor executor(context);
        for (int64_t worker = 0; worker < workers; ++worker) {
            executor.ScheduleTask(make_uniq<EdgeCountTask>(executor, context, *this, reader, *best, next, partitions));
        }
        executor.WorkOnTasks();
    }
    context.BlockingInterruptCheck();
    if (auto count = KnownTotal()) return *count;
    throw InternalException("GraphAr edge total was not published");
}

}  // namespace duckdb
