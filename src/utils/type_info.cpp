#include "utils/type_info.hpp"

#include "utils/benchmark.hpp"
#include "utils/func.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/client_context.hpp>

#include <graphar/filesystem.h>

#include <boost/json/parse.hpp>

#include <algorithm>
#include <cmath>
#include <limits>
#include <random>
#include <utility>

namespace duckdb {

namespace {

int EndpointAxis(graphar::AdjListType adjacency) {
    return adjacency == graphar::AdjListType::ordered_by_source ||
                   adjacency == graphar::AdjListType::unordered_by_source
               ? 0
               : 1;
}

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
        auto result = arrow_fs->ReadFileToValue<graphar::IdType>(path);
        if (result.has_error()) throw IOException(result.status().message());
        count = result.value();
    } else {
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
        std::lock_guard<std::mutex> guard(filesystem_lock);
        filesystem = arrow_fs.get();
    }
    if (!filesystem) {
        // Filesystem creation may perform network I/O. Resolve it outside the lock,
        // then publish the filesystem and prefix together. Both are immutable thereafter.
        std::string resolved_prefix;
        auto fs = graphar::FileSystemFromUriOrPath(counts.prefix, &resolved_prefix);
        if (fs.has_error()) throw IOException(fs.status().message());
        context.BlockingInterruptCheck();
        std::lock_guard<std::mutex> guard(filesystem_lock);
        if (!arrow_fs) {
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
    auto fs = graphar::FileSystemFromUriOrPath(prefix, &resolved_prefix);
    if (fs.has_error()) throw IOException(fs.status().message());
    return ReadCountFile(context, resolved_prefix + relative.value(), fs.value().get());
}

int64_t GraphArCounts::VertexCount(ClientContext& context) { return Reader(context, *this).VertexCount(); }

int64_t GraphArCounts::Reader::VertexCount() {
    context.BlockingInterruptCheck();
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        if (counts.vertices[0]) return *counts.vertices[0];
    }
    const auto& vertex = std::get<std::shared_ptr<graphar::VertexInfo>>(counts.info);
    const auto count = ReadCount(vertex->GetVerticesNumFilePath());
    std::lock_guard<std::mutex> guard(counts.lock);
    if (!counts.vertices[0]) {
        counts.vertices[0] = count;
        counts.total = count;
        counts.total_verified = true;
    }
    return *counts.vertices[0];
}

GraphArCounts::LayoutCounts& GraphArCounts::Reader::GetLayout(graphar::AdjListType adjacency) {
    context.BlockingInterruptCheck();
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
    LayoutCounts* layout;
    std::optional<int64_t> count;
    const auto axis = EndpointAxis(adjacency);
    const auto vertex_slot = edge->GetSrcType() == edge->GetDstType() ? 0 : axis;
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        layout = &counts.layouts.try_emplace(adjacency, &counts.memory).first->second;
        if (layout->vertices) return *layout;
        count = counts.vertices[vertex_slot];
    }
    // Do not wait on a different operation's count-file read. Concurrent cold
    // readers may read the same immutable count; only the first result is published.
    if (!count) count = ReadCount(edge->GetVerticesNumFilePath(adjacency));
    const auto size = axis == 0 ? edge->GetSrcChunkSize() : edge->GetDstChunkSize();
    std::lock_guard<std::mutex> guard(counts.lock);
    if (!layout->vertices) {
        if (!counts.vertices[vertex_slot]) counts.vertices[vertex_slot] = *count;
        count = counts.vertices[vertex_slot];
        layout->width = size;
        layout->partitions = *count / size + (*count % size != 0);
        if (!counts.total && layout->partitions > sample_budget) {
            int64_t end = 0;
            for (int64_t i = 0; i < sample_budget; ++i) {
                end += layout->partitions / sample_budget + (i < layout->partitions % sample_budget);
                layout->strata[i].end = end;
            }
        }
        if (!layout->partitions) {
            counts.total = 0;
            counts.total_verified = true;
        }
        // The layout geometry is immutable after publication under counts.lock.
        layout->vertices = *count;
    }
    return *layout;
}

int64_t GraphArCounts::Reader::VertexCount(graphar::AdjListType adjacency) { return *GetLayout(adjacency).vertices; }

int64_t GraphArCounts::Reader::EdgeCount(graphar::AdjListType adjacency, int64_t chunk) {
    auto& layout = GetLayout(adjacency);
    {
        std::lock_guard<std::mutex> guard(counts.lock);
        const auto it = layout.edges.find(chunk);
        if (it != layout.edges.end()) return it->second;
    }
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(counts.info);
    const auto count = ReadCount(edge->GetEdgesNumFilePath(chunk, adjacency));
    std::lock_guard<std::mutex> guard(counts.lock);
    // An overlapping cold read may already have published this partition.
    // Only successful insertion changes the accumulated cardinality.
    const auto existing = layout.edges.find(chunk);
    if (existing != layout.edges.end()) return existing->second;
    if (count > std::numeric_limits<int64_t>::max() - layout.rows)
        throw IOException("GraphAr edge count exceeds BIGINT");
    layout.edges.emplace(chunk, count);
    layout.rows += count;
    // Fixed-size planning summaries, updated only when a new physical count
    // is published and a sampled estimate can still be needed.
    if (!counts.total && layout.partitions > sample_budget) {
        for (auto& stratum : layout.strata) {
            if (chunk >= stratum.end) continue;
            stratum.loaded_vertices += std::min(layout.width, *layout.vertices - chunk * layout.width);
            break;
        }
    }
    if (++layout.loaded == layout.partitions) {
        counts.total = layout.rows;
        counts.total_verified = true;
    }
    return count;
}

std::optional<int64_t> GraphArCounts::VertexCount(ClientContext& context, const graphar::GraphInfo& graph,
                                                  bool source) {
    context.BlockingInterruptCheck();
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    const auto same_type = edge->GetSrcType() == edge->GetDstType();
    const auto axis = source ? 0 : 1;
    const auto slot = same_type ? 0 : axis;
    {
        std::lock_guard<std::mutex> guard(lock);
        if (vertices[slot]) return vertices[slot];
    }
    // Reuse count files that also establish scan geometry when this endpoint
    // has an adjacency layout (or both endpoints have the same vertex type).
    for (auto adjacency : all_adj_list_types) {
        if ((same_type || EndpointAxis(adjacency) == axis) && edge->HasAdjacentListType(adjacency))
            return Reader(context, *this).VertexCount(adjacency);
    }
    // A single-layout heterogeneous edge may have no count file for the
    // opposite endpoint. Its vertex table still defines the VID domain.
    const auto vertex = graph.GetVertexInfo(source ? edge->GetSrcType() : edge->GetDstType());
    if (!vertex) return std::nullopt;
    const auto count = ReadVertexCount(context, vertex, prefix);
    std::lock_guard<std::mutex> guard(lock);
    if (!vertices[slot]) vertices[slot] = count;
    return vertices[slot];
}

std::optional<int64_t> GraphArCounts::KnownTotal(bool verified_only) {
    std::lock_guard<std::mutex> guard(lock);
    return verified_only && !total_verified ? std::nullopt : total;
}

std::pair<std::optional<int64_t>, bool> GraphArCounts::EdgeTotal(ClientContext& context) {
    {
        std::lock_guard<std::mutex> guard(lock);
        if (total) return {total, total_verified};
    }
    Reader reader(context, *this);
    const auto& edge = std::get<std::shared_ptr<graphar::EdgeInfo>>(info);
    const auto same_type = edge->GetSrcType() == edge->GetDstType();
    const int64_t chunk_sizes[] = {edge->GetSrcChunkSize(), edge->GetDstChunkSize()};
    std::optional<graphar::AdjListType> choices[2];
    for (auto adjacency : all_adj_list_types) {
        if (edge->HasAdjacentListType(adjacency) && !choices[EndpointAxis(adjacency)])
            choices[EndpointAxis(adjacency)] = adjacency;
    }
    if (!choices[0] && !choices[1]) throw IOException("GraphAr edge has no adjacency layout");
    // Prefer already available counts within each endpoint's identical partition
    // geometry. Never add counts from different layouts of the same relation.
    {
        std::lock_guard<std::mutex> guard(lock);
        for (const auto& [adjacency, layout] : layouts) {
            if (!layout.vertices) continue;
            auto& choice = choices[EndpointAxis(adjacency)];
            const auto current = layouts.find(*choice);
            if (current == layouts.end() || !current->second.vertices || layout.loaded > current->second.loaded)
                choice = adjacency;
        }
    }
    // Four edge-count reads at most; small layouts can be counted exactly.
    // For homogeneous edges, the largest chunk covers the common VID domain
    // with the fewest partitions, without reading a second vertex count.
    int preferred = !choices[0] || (choices[1] && same_type && chunk_sizes[1] > chunk_sizes[0]) ? 1 : 0;
    // If a heterogeneous endpoint's geometry is already available, start
    // there rather than forcing a count-file read for a cold alternative.
    if (!same_type && choices[0] && choices[1]) {
        std::lock_guard<std::mutex> guard(lock);
        if (!vertices[0] && vertices[1]) preferred = 1;
    }
    auto adjacency = *choices[preferred];
    auto vertex_count = reader.VertexCount(adjacency);
    auto partitions = vertex_count / chunk_sizes[preferred] + (vertex_count % chunk_sizes[preferred] != 0);
    const int other = 1 - preferred;
    if (choices[other] && partitions > 1) {
        std::optional<int64_t> other_vertices;
        int64_t loaded = 0, other_loaded = 0;
        {
            std::lock_guard<std::mutex> guard(lock);
            if (total) return {total, total_verified};
            loaded = layouts.at(adjacency).loaded;
            other_vertices = vertices[same_type ? 0 : other];
            const auto found = layouts.find(*choices[other]);
            if (found != layouts.end()) other_loaded = found->second.loaded;
        }
        if (same_type) other_vertices = vertex_count;
        // A cold heterogeneous alternative costs a vertex-count read. Only
        // inspect it when a cheaper exact total could repay that cost.
        const auto missing = partitions - loaded;
        const auto work = std::min(missing, sample_budget);
        if (!other_vertices && work > 2) other_vertices = reader.VertexCount(*choices[other]);
        if (other_vertices) {
            const auto size = chunk_sizes[other];
            const auto alternative = *other_vertices / size + (*other_vertices % size != 0);
            const auto alternative_missing = alternative - other_loaded;
            const bool exact = missing <= sample_budget;
            const bool alternative_exact = alternative_missing <= sample_budget;
            if ((alternative_exact && (!exact || alternative_missing < work)) ||
                (!exact && !alternative_exact && alternative < partitions)) {
                preferred = other;
                adjacency = *choices[preferred];
                // Publish the chosen layout's geometry even if its vertex
                // count came from another layout of the same endpoint.
                vertex_count = reader.VertexCount(adjacency);
                partitions = alternative;
            }
        }
    }
    // Complete any layout whose remaining count reads fit the same budget,
    // including a large layout populated by previous selective scans. Discover
    // missing partitions from the existing map, without reading cached counts.
    int64_t missing_chunks[sample_budget];
    int64_t missing_count = 0;
    bool complete = false;
    {
        std::lock_guard<std::mutex> guard(lock);
        if (total) return {total, total_verified};
        const auto found = layouts.find(adjacency);
        const auto loaded = found == layouts.end() ? 0 : found->second.loaded;
        complete = partitions - loaded <= sample_budget;
    }
    const auto width = chunk_sizes[preferred];
    if (complete) {
        // Reuse the stratum coverage to skip fully known regions. Within
        // incomplete strata, bound the lock hold and check cancellation.
        int64_t stratum_index = 0;
        for (int64_t begin = 0; begin < partitions;) {
            context.BlockingInterruptCheck();
            auto end = begin + std::min<int64_t>(4096, partitions - begin);
            std::lock_guard<std::mutex> guard(lock);
            if (total) return {total, total_verified};
            const auto& layout = layouts.at(adjacency);
            if (partitions > sample_budget) {
                const auto& stratum = layout.strata[stratum_index];
                const auto first_vid = stratum_index == 0 ? 0 : layout.strata[stratum_index - 1].end * width;
                const auto last_vid = stratum.end == partitions ? vertex_count : stratum.end * width;
                if (stratum.loaded_vertices == last_vid - first_vid) {
                    begin = stratum.end;
                    ++stratum_index;
                    continue;
                }
                end = std::min(end, stratum.end);
                if (end == stratum.end) ++stratum_index;
            }
            for (auto chunk = begin; chunk < end; ++chunk) {
                if (!layout.edges.contains(chunk)) missing_chunks[missing_count++] = chunk;
            }
            begin = end;
        }
        for (int64_t i = 0; i < missing_count; ++i) reader.EdgeCount(adjacency, missing_chunks[i]);
        std::lock_guard<std::mutex> guard(lock);
        return {total, total_verified};
    }
    // Keep one sample selected from the then-unread vertex coverage of each
    // stratum. Arbitrarily cached partitions are not a representative sample.
    // Reuse the selected sample on later calls rather than progressively
    // reading an entire large layout during repeated planning.
    auto seed = boost::hash<std::string>{}(prefix);
    boost::hash_combine(seed, edge->GetSrcType());
    boost::hash_combine(seed, edge->GetEdgeType());
    boost::hash_combine(seed, edge->GetDstType());
    boost::hash_combine(seed, static_cast<int>(adjacency));
    std::minstd_rand rng(seed);
    constexpr int64_t probe_budget = 16;
    int64_t samples[sample_budget];
    int64_t sample_count = 0;
    {
        std::lock_guard<std::mutex> guard(lock);
        if (total) return {total, total_verified};
        auto& layout = layouts.at(adjacency);
        int64_t begin = 0;
        for (auto& stratum : layout.strata) {
            const auto first_vid = begin * width;
            const auto last_vid = stratum.end == partitions ? vertex_count : stratum.end * width;
            const auto remaining = last_vid - first_vid - stratum.loaded_vertices;
            if (remaining && stratum.sample < 0) {
                if (stratum.end - begin <= probe_budget) {
                    // Exact weighted draw from the missing part of a small stratum.
                    auto rank = std::uniform_int_distribution<int64_t>(0, remaining - 1)(rng);
                    for (auto chunk = begin; chunk < stratum.end; ++chunk) {
                        if (layout.edges.contains(chunk)) continue;
                        const auto coverage = std::min(width, vertex_count - chunk * width);
                        if (rank < coverage) {
                            stratum.sample = chunk;
                            break;
                        }
                        rank -= coverage;
                    }
                } else {
                    if (stratum.next_probe < 0) {
                        // Rejection sampling is uniform by unread VID coverage
                        // conditional on success. Do not repeat a failed draw
                        // sequence on a later planning call.
                        std::uniform_int_distribution<int64_t> draw(first_vid, last_vid - 1);
                        for (int64_t i = 0; i < probe_budget; ++i) {
                            const auto chunk = draw(rng) / width;
                            if (!layout.edges.contains(chunk)) {
                                stratum.sample = chunk;
                                break;
                            }
                        }
                        if (stratum.sample < 0) stratum.next_probe = begin;
                    }
                    if (stratum.sample < 0) {
                        // The count cache only grows. Resume a bounded walk
                        // over unexamined partitions; every skipped index stays
                        // known. This fallback is not a uniform random sample.
                        for (int64_t i = 0; i < probe_budget && stratum.next_probe < stratum.end; ++i) {
                            const auto chunk = stratum.next_probe++;
                            if (!layout.edges.contains(chunk)) {
                                stratum.sample = chunk;
                                break;
                            }
                        }
                    }
                }
            }
            if (remaining && stratum.sample >= 0 && !layout.edges.contains(stratum.sample))
                samples[sample_count++] = stratum.sample;
            begin = stratum.end;
        }
    }
    for (int64_t i = 0; i < sample_count; ++i) reader.EdgeCount(adjacency, samples[i]);
    std::lock_guard<std::mutex> guard(lock);
    if (total) return {total, total_verified};
    const auto& layout = layouts.at(adjacency);
    // Every published count contributes exactly once. Only unread coverage
    // receives a per-stratum degree estimate; fully known strata contribute
    // no extrapolation. A reused sample may no longer represent the remaining
    // coverage after a selective scan, so this is strictly a planning heuristic.
    long double estimate = layout.rows;
    int64_t first_vid = 0;
    for (const auto& stratum : layout.strata) {
        const auto last_vid = stratum.end == partitions ? vertex_count : stratum.end * width;
        const auto remaining = last_vid - first_vid - stratum.loaded_vertices;
        if (remaining && stratum.sample >= 0) {
            const auto sample = layout.edges.find(stratum.sample);
            // Another planner may have selected a sample that has not yet
            // been published. It supplies no degree information until then.
            if (sample != layout.edges.end()) {
                const auto coverage = std::min(width, vertex_count - stratum.sample * width);
                estimate += static_cast<long double>(sample->second) * remaining / coverage;
            }
        }
        first_vid = last_vid;
    }
    int64_t lower_bound = layout.rows;
    for (const auto& [_, published] : layouts) lower_bound = std::max(lower_bound, published.rows);
    // Sampling is not a cardinality proof. In particular, zero sampled edges
    // cannot establish an empty relation. Do not publish it as a physical total.
    if (!lower_bound && estimate == 0) return {std::nullopt, false};
    constexpr auto max_count = std::numeric_limits<int64_t>::max();
    const auto rounded =
        estimate >= static_cast<long double>(max_count) ? max_count : static_cast<int64_t>(std::ceil(estimate));
    return {std::max(lower_bound, rounded), false};
}

}  // namespace duckdb
