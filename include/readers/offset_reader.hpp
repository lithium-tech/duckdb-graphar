#pragma once

#include "readers/native_parquet_scan.hpp"
#include "utils/benchmark.hpp"
#include "utils/profile_metrics.hpp"

#include <arrow/api.h>
#include <arrow/chunk_resolver.h>

#include <duckdb/common/exception.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/parallel/thread_context.hpp>

#include <graphar/filesystem.h>
#include <graphar/graph_info.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <variant>

namespace duckdb {

class CsrOffsetChunk {
public:
    explicit CsrOffsetChunk(std::shared_ptr<arrow::ChunkedArray> column)
        : offsets(std::move(column)), resolver(offsets->chunks()) {
        if (offsets->type()->id() != arrow::Type::INT64) {
            throw IOException("GraphAr offsets must be INT64 values");
        }
    }

    std::pair<graphar::IdType, graphar::IdType> GetRange(int64_t start, int64_t count) const {
        const auto location = resolver.Resolve(start);
        const auto& array = ArrayAt(location.chunk_index);
        const auto index = location.index_in_chunk;
        const auto begin = array.Value(index);
        const auto end = count < array.length() - index ? array.Value(index + count) : ValueAt(start + count);
        return {begin, end};
    }

    void ReadDegrees(int64_t start, int64_t count, int64_t* output) const {
        while (count > 0) {
            const auto location = resolver.Resolve(start);
            const auto& array = ArrayAt(location.chunk_index);
            const auto available = array.length() - location.index_in_chunk;
            const auto size = std::min(count, available);
            const auto* values = array.raw_values() + location.index_in_chunk;
            // The final difference may span two physical Arrow arrays.
            const auto contiguous = std::min(size, available - 1);
            ReadContiguousDegrees(values, contiguous, output);
            if (contiguous < size) output[contiguous] = ValueAt(start + size) - values[contiguous];
            start += size;
            output += size;
            count -= size;
        }
    }

    static void ReadContiguousDegrees(const int64_t* values, int64_t count, int64_t* output) {
        for (int64_t i = 0; i < count; ++i) {
            output[i] = values[i + 1] - values[i];
        }
    }

private:
    std::shared_ptr<arrow::ChunkedArray> offsets;
    arrow::ChunkResolver resolver;

    const arrow::Int64Array& ArrayAt(int64_t chunk) const {
        return static_cast<const arrow::Int64Array&>(*offsets->chunk(chunk));
    }

    int64_t ValueAt(int64_t index) const {
        const auto location = resolver.Resolve(index);
        return ArrayAt(location.chunk_index).Value(location.index_in_chunk);
    }
};

// A producer can resume on another worker, so it owns its native reader execution context.
class NativeCsrOffsetChunk {
public:
    NativeCsrOffsetChunk(ClientContext& context, const shared_ptr<const TableFunction>& definition,
                         const std::string& path, bool sequential, std::pmr::memory_resource* memory)
        : thread(context),
          execution(context, thread, nullptr),
          file(OpenFile(context, definition, path, sequential, memory)) {}

    std::pair<int64_t, int64_t> GetRange(int64_t start, int64_t count, OperatorMetrics& metrics,
                                         std::span<const graphar_scan::RowRange> upcoming = {}) {
        // GraphAr offsets are relative to the vertex partition; offset[0] is always zero.
        const auto begin = start == 0 ? 0 : ValueAt(start, metrics, upcoming);
        const auto end = ValueAt(start + count, metrics, upcoming);
        return {begin, end};
    }

    bool NeedsLookahead(int64_t end) const {
        return cursor && !file->row_groups.empty() && active_group.second < file->row_groups.back().second &&
               end >= active_group.second;
    }

    void ReadDegrees(int64_t start, int64_t count, int64_t* output, OperatorMetrics& metrics) {
        while (count > 0) {
            EnsureRow(start, metrics);
            const auto local = start - first_row;
            const auto available = static_cast<int64_t>(batch.size()) - local;
            const auto size = std::min(count, available);
            const auto contiguous = std::min(size, available - 1);
            const auto* values = FlatVector::GetData<int64_t>(batch.data[0]) + local;
            CsrOffsetChunk::ReadContiguousDegrees(values, contiguous, output);
            if (contiguous < size) {
                // Copy the last value before fetching the next batch; a fetch invalidates its address.
                const auto begin = values[contiguous];
                output[contiguous] = ValueAt(start + size, metrics) - begin;
            }
            start += size;
            output += size;
            count -= size;
        }
    }

private:
    // The metadata of the offset file: bind and, for selective reads, row groups.
    static std::shared_ptr<graphar_scan::NativeParquetFile> OpenFile(ClientContext& context,
                                                                     const shared_ptr<const TableFunction>& definition,
                                                                     const std::string& path, bool sequential,
                                                                     std::pmr::memory_resource* memory) {
        GraphArTimingScope timer(GraphArPoint::OpenOffsets);
        return std::make_shared<graphar_scan::NativeParquetFile>(
            context, definition, path, std::vector<std::string>{},
            sequential ? graphar_scan::NativeParquetFile::Purpose::CSR_SEQUENTIAL
                       : graphar_scan::NativeParquetFile::Purpose::CSR_SELECTIVE,
            memory);
    }

    int64_t ValueAt(int64_t row, OperatorMetrics& metrics, std::span<const graphar_scan::RowRange> upcoming = {}) {
        EnsureRow(row, metrics, upcoming);
        return FlatVector::GetData<int64_t>(batch.data[0])[row - first_row];
    }

    void EnsureRow(int64_t row, OperatorMetrics& metrics, std::span<const graphar_scan::RowRange> upcoming = {}) {
        if (cursor && row >= first_row && row - first_row < static_cast<int64_t>(batch.size())) return;
        GraphArTimingScope timer(GraphArPoint::FetchOffsets);
        auto& context = execution.client;
        context.BlockingInterruptCheck();
        // The planning producer maps disjoint VID runs monotonically. A cursor can
        // cover several selected offset groups, with gaps omitted by native pruning.
        // Requests through its last selected group are from the same lookahead batch
        // (or later endpoints in that final group), never from an omitted group.
        if (!cursor || row < first_row || (!file->row_groups.empty() && row >= active_group.second)) {
            const auto group = std::upper_bound(
                file->row_groups.begin(), file->row_groups.end(), row,
                [](int64_t value, const graphar_scan::RowRange& range) { return value < range.second; });
            if (!file->row_groups.empty() && (group == file->row_groups.end() || row < group->first)) {
                throw IOException("GraphAr physical offset row is missing");
            }
            if (cursor) batch.Reset();
            cursor.reset();
            if (!file->row_groups.empty()) active_group = *group;
            // Select complete offset row groups so the next planning batch can
            // reuse the final group. No offsets are decoded ahead of requests here.
            graphar_scan::RowRanges groups(file->row_groups.get_allocator().resource());
            if (!file->row_groups.empty() && !upcoming.empty() && upcoming.back().second >= active_group.second) {
                auto current_group = group;
                auto append = [&](int64_t endpoint) {
                    if (endpoint < active_group.second) return;
                    const auto next = std::upper_bound(
                        current_group + 1, file->row_groups.end(), endpoint,
                        [](int64_t value, const graphar_scan::RowRange& range) { return value < range.second; });
                    if (next == file->row_groups.end() || endpoint < next->first) {
                        throw IOException("GraphAr physical offset row is missing");
                    }
                    if (groups.empty()) groups.push_back(active_group);
                    if (groups.back().second == next->first)
                        groups.back().second = next->second;
                    else
                        groups.push_back(*next);
                    active_group.second = next->second;
                    current_group = next;
                };
                for (const auto& range : upcoming) {
                    append(range.first);
                    append(range.second);
                }
            }
            // With no exact group geometry, stream from the requested row to native EOF.
            std::span<const graphar_scan::RowRange> ranges;
            if (!file->row_groups.empty()) {
                ranges = groups.empty() ? std::span<const graphar_scan::RowRange>(&active_group, 1)
                                        : std::span<const graphar_scan::RowRange>(groups);
            }
            cursor = std::make_unique<graphar_scan::NativeParquetCursor>(execution, file, ranges, row);
            // Within one file only the optional row-group-number column can change the projection.
            if (batch.ColumnCount() != cursor->types.size()) {
                batch.Destroy();
                batch.Initialize(BufferAllocator::Get(context), cursor->types);
            }
        }
        while (true) {
            first_row = cursor->Fetch(context, batch);
            cursor->GetMetrics(context, metrics);
            context.BlockingInterruptCheck();
            if (!batch.size()) throw IOException("GraphAr physical offset row is missing");
            if (first_row > row || (!file->row_groups.empty() &&
                                    (first_row < active_group.first || first_row >= active_group.second ||
                                     batch.size() > static_cast<uint64_t>(active_group.second - first_row)))) {
                throw IOException("Invalid GraphAr physical offset batch");
            }
            batch.Flatten();
            if (row - first_row < static_cast<int64_t>(batch.size())) return;
        }
    }

    ThreadContext thread;
    ExecutionContext execution;
    const std::shared_ptr<graphar_scan::NativeParquetFile> file;
    graphar_scan::RowRange active_group{0, 0};
    int64_t first_row = 0;
    std::unique_ptr<graphar_scan::NativeParquetCursor> cursor;
    DataChunk batch;
};

// Select the backend before opening the file.
class PlanningCsrOffsetChunk {
public:
    explicit PlanningCsrOffsetChunk(CsrOffsetChunk offsets) : data(std::move(offsets)) {}
    explicit PlanningCsrOffsetChunk(std::unique_ptr<NativeCsrOffsetChunk> offsets) : data(std::move(offsets)) {}

    std::pair<int64_t, int64_t> GetRange(int64_t start, int64_t count, OperatorMetrics& metrics,
                                         std::span<const graphar_scan::RowRange> upcoming = {}) {
        if (auto* arrow = std::get_if<CsrOffsetChunk>(&data)) return arrow->GetRange(start, count);
        return std::get<std::unique_ptr<NativeCsrOffsetChunk>>(data)->GetRange(start, count, metrics, upcoming);
    }

    bool NeedsLookahead(int64_t end) const {
        const auto* native = std::get_if<std::unique_ptr<NativeCsrOffsetChunk>>(&data);
        return native && (*native)->NeedsLookahead(end);
    }

    void ReadDegrees(int64_t start, int64_t count, int64_t* output, OperatorMetrics& metrics) {
        if (auto* arrow = std::get_if<CsrOffsetChunk>(&data))
            arrow->ReadDegrees(start, count, output);
        else
            std::get<std::unique_ptr<NativeCsrOffsetChunk>>(data)->ReadDegrees(start, count, output, metrics);
    }

private:
    std::variant<CsrOffsetChunk, std::unique_ptr<NativeCsrOffsetChunk>> data;
};

class OffsetReader {
public:
    OffsetReader(const std::shared_ptr<graphar::EdgeInfo>& edge_info, const std::string& prefix,
                 graphar::AdjListType adj_list_type, shared_ptr<const TableFunction> parquet_function,
                 std::pmr::memory_resource* memory)
        : edge_info(edge_info),
          adj_list_type(adj_list_type),
          prefix(prefix),
          memory(memory),
          parquet_function(std::move(parquet_function)),
          current_offset_chunk_index(-1) {
        if (adj_list_type == graphar::AdjListType::ordered_by_source) {
            vertex_chunk_size = edge_info->GetSrcChunkSize();
        } else if (adj_list_type == graphar::AdjListType::ordered_by_dest) {
            vertex_chunk_size = edge_info->GetDstChunkSize();
        } else {
            throw InternalException("The adj list type has to be ordered_by_source or ordered_by_dest, but got " +
                                    std::string(graphar::AdjListTypeToString(adj_list_type)));
        }

        auto adjacent_list = edge_info->GetAdjacentList(adj_list_type);
        if (adjacent_list == nullptr) {
            throw InternalException("The adjacent list is not set for adj list type " +
                                    std::string(graphar::AdjListTypeToString(adj_list_type)));
        }

        file_type = adjacent_list->GetFileType();
        if (!this->prefix.empty() && this->prefix.back() != '/') this->prefix += '/';
    }

    // Resolve the backend before workers start. A native function may be shared with data readers.
    static shared_ptr<const TableFunction> ResolveNativeFunction(
        ClientContext& context, graphar::FileType file_type,
        const shared_ptr<const TableFunction>& existing = nullptr) {
        if (file_type != graphar::FileType::PARQUET || !GraphArSettings::use_duck_reader(context, true)) {
            return nullptr;
        }
        return existing ? existing : graphar_scan::ParquetFunction(context);
    }

    template <class Selective>
    void OpenTable(ClientContext& context, graphar::IdType vid, Selective selective) {
        const auto offset_chunk_index = vid / vertex_chunk_size;
        if (offset_chunk_index == current_offset_chunk_index) return;

        current_offsets.reset();
        current_offset_chunk_index = -1;
        // Arrow materializes the file regardless of the native cursor mode.
        current_offsets.emplace(ReadPlanningChunk(context, vid, !parquet_function || !selective()));
        current_offset_chunk_index = offset_chunk_index;
    }

    // A planning producer owns its decoded chunk independently of the worker that read it.
    // Degree keeps the sequential OpenTable interface and its one-chunk cache.
    PlanningCsrOffsetChunk ReadPlanningChunk(ClientContext& context, graphar::IdType vid, bool sequential = false) {
        if (!parquet_function) return PlanningCsrOffsetChunk(ReadChunk(vid));
        return PlanningCsrOffsetChunk(std::make_unique<NativeCsrOffsetChunk>(
            context, parquet_function, prefix + RelativePath(vid), sequential, memory));
    }

    void ReadDegreesInCurrentTable(int64_t start, int64_t count, int64_t* output, OperatorMetrics& metrics) {
        current_offsets->ReadDegrees(start, count, output, metrics);
    }

    graphar::IdType vertex_chunk_size;

private:
    CsrOffsetChunk ReadChunk(graphar::IdType vid) {
        GraphArLibraryScope timer(GraphArPoint::ReadOffsets);
        if (!fs) {
            auto filesystem = GraphArLibraryCall(GraphArPoint::OpenFileSystem,
                                                 [&] { return graphar::FileSystemFromUriOrPath(prefix, &out_prefix); });
            if (filesystem.has_error()) throw IOException(filesystem.status().message());
            fs = std::move(filesystem).value();
        }
        std::string path = out_prefix + RelativePath(vid);
        auto maybe_table = fs->ReadFileToTable(path, file_type);
        if (maybe_table.has_error()) {
            throw IOException("Error reading GraphAr offsets: " + maybe_table.error().message());
        }
        auto table = std::move(maybe_table).value();
        if (table->num_columns() != 1) {
            throw IOException("GraphAr offset file must contain one column");
        }
        return CsrOffsetChunk(table->column(0));
    }

    const std::shared_ptr<graphar::EdgeInfo> edge_info;
    const graphar::AdjListType adj_list_type;
    std::string RelativePath(graphar::IdType vid) const {
        auto path = edge_info->GetAdjListOffsetFilePath(vid / vertex_chunk_size, adj_list_type);
        if (path.has_error()) throw IOException(path.status().message());
        return path.value();
    }

    std::string prefix;
    std::pmr::memory_resource* memory;
    std::optional<PlanningCsrOffsetChunk> current_offsets;
    const shared_ptr<const TableFunction> parquet_function;

    std::shared_ptr<graphar::FileSystem> fs;
    std::string out_prefix;
    graphar::IdType current_offset_chunk_index;
    graphar::FileType file_type;
};
}  // namespace duckdb
