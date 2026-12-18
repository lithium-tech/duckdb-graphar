#include "utils/type_info.hpp"

#include "utils/benchmark.hpp"
#include "utils/func.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/exception/binder_exception.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/client_context.hpp>

#include <graphar/filesystem.h>

#include <boost/json/parse.hpp>

#include <cstring>
#include <limits>
#include <utility>

namespace duckdb {

GraphArCounts::GraphArCounts(TypeInfoPtr info, std::string prefix) : info(std::move(info)), prefix(std::move(prefix)) {
    if (const auto* edge = std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&this->info)) {
        if ((*edge)->GetChunkSize() <= 0 || (*edge)->GetSrcChunkSize() <= 0 || (*edge)->GetDstChunkSize() <= 0) {
            throw BinderException("Invalid GraphAr chunk size");
        }
    } else if (std::get<std::shared_ptr<graphar::VertexInfo>>(this->info)->GetChunkSize() <= 0) {
        throw BinderException("Invalid GraphAr chunk size");
    }
    if (!this->prefix.empty() && this->prefix.back() != '/') this->prefix += '/';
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
    : context(context), counts(counts), use_arrow([&] {
          const auto mode = GraphArSettings::internal_reader_type(context);
          if (mode != "auto") return mode == "arrow";
          for (const auto& group : GetPropertyGroups(counts.info)) {
              if (group && group->GetFileType() == graphar::FileType::PARQUET) return false;
          }
          if (const auto* edge = std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&counts.info)) {
              for (auto adjacency : all_adj_list_types) {
                  const auto list = (*edge)->GetAdjacentList(adjacency);
                  if (list && list->GetFileType() == graphar::FileType::PARQUET) return false;
              }
          }
          return true;
      }()) {}

int64_t GraphArCounts::Reader::ReadCount(graphar::Result<std::string> relative) {
    if (relative.has_error()) throw IOException(relative.status().message());
    context.BlockingInterruptCheck();
    int64_t count = 0;
    if (use_arrow) {
        GraphArLibraryScope timer(GraphArPoint::ReadCountFile);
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
                arrow_fs = fs.value();
            }
            filesystem = arrow_fs.get();
        }
        auto bytes = filesystem->ReadFileToValue<std::string>(arrow_prefix + relative.value());
        if (bytes.has_error()) throw IOException(bytes.status().message());
        if (bytes.value().size() != sizeof(count)) throw IOException("Invalid GraphAr count file length");
        std::memcpy(&count, bytes.value().data(), sizeof(count));
    } else {
        // DuckDB's own file system reads the count: not a call into the library.
        GraphArTimingScope timer(GraphArPoint::ReadCountFile);
        auto& filesystem = FileSystem::GetFileSystem(context);
        auto handle = filesystem.OpenFile(counts.prefix + relative.value(), FileFlags::FILE_FLAGS_READ);
        if (handle->GetFileSize() != sizeof(count)) throw IOException("Invalid GraphAr count file length");
        handle->Read(&count, sizeof(count), 0);
    }
    context.BlockingInterruptCheck();
    if (count < 0) throw IOException("Negative GraphAr count");
    return count;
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

std::optional<int64_t> GraphArCounts::EdgeTotal(ClientContext& context) {
    if (auto count = KnownTotal()) return count;
    Reader reader(context, *this);
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    // Do not enumerate partition counts merely to estimate a multi-partition relation.
    for (auto adjacency : all_adj_list_types) {
        if (!edge->HasAdjacentListType(adjacency)) continue;
        reader.VertexCount(adjacency);
        {
            std::lock_guard<std::mutex> guard(lock);
            if (total || layouts.at(adjacency).partitions != 1) return total;
        }
        reader.EdgeCount(adjacency, 0);
        return KnownTotal();
    }
    throw IOException("GraphAr edge has no adjacency layout");
}

}  // namespace duckdb
