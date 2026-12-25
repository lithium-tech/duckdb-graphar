#include "utils/type_info.hpp"

#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/client_context.hpp>

#include <graphar/filesystem.h>

#include <boost/json/parse.hpp>

#include <limits>
#include <utility>

namespace duckdb {

namespace {

void NormalizeCountPrefix(std::string& prefix) {
    if (!prefix.empty() && prefix.back() != '/') prefix += '/';
}

bool UseArrowCounts(ClientContext& context, const TypeInfoPtr& info) {
    const auto mode = GraphArSettings::internal_reader_type(context);
    if (mode != "auto") return mode == "arrow";
    for (const auto& group : GetPropertyGroups(info)) {
        if (group && group->GetFileType() == graphar::FileType::PARQUET) return false;
    }
    if (const auto* edge = std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&info)) {
        for (auto adjacency : all_adj_list_types) {
            const auto list = (*edge)->GetAdjacentList(adjacency);
            if (list && list->GetFileType() == graphar::FileType::PARQUET) return false;
        }
    }
    return true;
}

int64_t ReadCountFile(ClientContext& context, const std::string& path, graphar::FileSystem* arrow_fs = nullptr) {
    int64_t count = 0;
    if (arrow_fs) {
        GraphArLibraryScope timer(GraphArPoint::ReadCountFile);
        auto result = arrow_fs->ReadFileToValue<graphar::IdType>(path);
        if (result.has_error()) throw IOException(result.status().message());
        count = result.value();
    } else {
        // DuckDB's own file system reads the count: not a call into the library.
        GraphArTimingScope timer(GraphArPoint::ReadCountFile);
        auto& filesystem = FileSystem::GetFileSystem(context);
        auto handle = filesystem.OpenFile(path, FileFlags::FILE_FLAGS_READ);
        handle->Read(&count, sizeof(count), 0);
    }
    context.BlockingInterruptCheck();
    return count;
}

}  // namespace

GraphArCounts::GraphArCounts(Allocator& allocator, TypeInfoPtr info, std::string prefix)
    : info(std::move(info)), prefix(std::move(prefix)), memory(allocator), layouts(&memory) {
    NormalizeCountPrefix(this->prefix);
}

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

GraphArCounts::GraphArCounts(Allocator& allocator, TypeInfoPtr info, const graphar::GraphInfo& graph,
                             const EdgeTotals* totals)
    : GraphArCounts(allocator, std::move(info), graph.GetPrefix()) {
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
    : context(context), counts(counts), use_arrow(UseArrowCounts(context, counts.info)) {}

int64_t GraphArCounts::Reader::ReadCount(graphar::Result<std::string> relative) {
    if (relative.has_error()) throw IOException(relative.status().message());
    context.BlockingInterruptCheck();
    if (!use_arrow) return ReadCountFile(context, counts.prefix + relative.value());

    graphar::FileSystem* filesystem;
    {
        // Publish the operation's filesystem and resolved prefix together. No file read holds this lock.
        std::lock_guard<std::mutex> guard(filesystem_lock);
        if (!arrow_fs) {
            std::string resolved_prefix;
            auto fs = GraphArLibraryCall(GraphArPoint::OpenFileSystem, [&] {
                return graphar::FileSystemFromUriOrPath(counts.prefix, &resolved_prefix);
            });
            if (fs.has_error()) throw IOException(fs.status().message());
            arrow_prefix = std::move(resolved_prefix);
            arrow_fs = std::move(fs).value();
        }
        filesystem = arrow_fs.get();
    }
    return ReadCountFile(context, arrow_prefix + relative.value(), filesystem);
}

int64_t GraphArCounts::ReadVertexCount(ClientContext& context, const std::shared_ptr<graphar::VertexInfo>& vertex,
                                       std::string prefix) {
    const TypeInfoPtr info(vertex);
    NormalizeCountPrefix(prefix);
    const bool use_arrow = UseArrowCounts(context, info);
    auto relative = vertex->GetVerticesNumFilePath();
    if (relative.has_error()) throw IOException(relative.status().message());
    context.BlockingInterruptCheck();
    if (!use_arrow) return ReadCountFile(context, prefix + relative.value());

    std::string resolved_prefix;
    auto fs = GraphArLibraryCall(GraphArPoint::OpenFileSystem,
                                 [&] { return graphar::FileSystemFromUriOrPath(prefix, &resolved_prefix); });
    if (fs.has_error()) throw IOException(fs.status().message());
    return ReadCountFile(context, resolved_prefix + relative.value(), fs.value().get());
}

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

GraphArCounts::LayoutCounts& GraphArCounts::Reader::GetLayout(graphar::AdjListType adjacency) {
    LayoutCounts* layout;
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        layout = &counts.layouts.try_emplace(adjacency, &counts.memory).first->second;
    }
    std::call_once(layout->vertices.once, [&] {
        const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
        const auto size = adjacency == graphar::AdjListType::ordered_by_source ||
                                  adjacency == graphar::AdjListType::unordered_by_source
                              ? edge->GetSrcChunkSize()
                              : edge->GetDstChunkSize();
        const auto count = ReadCount(edge->GetVerticesNumFilePath(adjacency));
        const auto partitions = count / size + (count % size != 0);
        if (!partitions) {
            std::lock_guard<std::mutex> guard(counts.lock);
            counts.total = 0;
            counts.total_verified = true;
        }
        // The once flag publishes immutable layout geometry to subsequent readers.
        layout->vertices.value = count;
        layout->partitions = partitions;
    });
    context.BlockingInterruptCheck();
    return *layout;
}

int64_t GraphArCounts::Reader::VertexCount(graphar::AdjListType adjacency) {
    return GetLayout(adjacency).vertices.value;
}

int64_t GraphArCounts::Reader::EdgeCount(graphar::AdjListType adjacency, int64_t chunk) {
    auto& layout = GetLayout(adjacency);
    CountEntry* entry;
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        // Node addresses survive rehash; entries remain valid for the snapshot lifetime.
        entry = &layout.edges.try_emplace(chunk).first->second;
    }
    std::call_once(entry->once, [&] {
        const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
        const auto count = ReadCount(edge->GetEdgesNumFilePath(chunk, adjacency));
        std::lock_guard<std::mutex> guard(counts.lock);
        if (count > std::numeric_limits<int64_t>::max() - layout.rows)
            throw IOException("GraphAr edge count exceeds BIGINT");
        const auto rows = layout.rows + count;
        const bool complete = layout.loaded + 1 == layout.partitions;
        entry->value = count;
        layout.rows = rows;
        ++layout.loaded;
        if (complete) {
            counts.total = rows;
            counts.total_verified = true;
        }
    });
    context.BlockingInterruptCheck();
    return entry->value;
}

std::optional<int64_t> GraphArCounts::KnownTotal() {
    std::lock_guard<std::mutex> guard(lock);
    return total;
}

std::pair<std::optional<int64_t>, bool> GraphArCounts::EdgeTotal(ClientContext& context) {
    {
        std::lock_guard<std::mutex> guard(lock);
        if (total) return {total, total_verified};
    }
    Reader reader(context, *this);
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    // Do not enumerate partition counts merely to estimate a multi-partition relation.
    for (auto adjacency : all_adj_list_types) {
        if (!edge->HasAdjacentListType(adjacency)) continue;
        reader.VertexCount(adjacency);
        {
            std::lock_guard<std::mutex> guard(lock);
            if (total || layouts.at(adjacency).partitions != 1) return {total, total_verified};
        }
        reader.EdgeCount(adjacency, 0);
        std::lock_guard<std::mutex> guard(lock);
        return {total, total_verified};
    }
    throw IOException("GraphAr edge has no adjacency layout");
}

}  // namespace duckdb
