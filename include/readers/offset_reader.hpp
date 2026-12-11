#pragma once

#include "utils/global_log_manager.hpp"

#include <arrow/api.h>
#include <arrow/chunk_resolver.h>

#include <duckdb/common/exception.hpp>

#include <graphar/filesystem.h>
#include <graphar/graph_info.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <utility>

namespace duckdb {

class CsrOffsetChunk {
public:
    explicit CsrOffsetChunk(std::shared_ptr<arrow::ChunkedArray> column)
        : offsets(std::move(column)), resolver(offsets->chunks()) {
        // Int64Array::Value is unchecked; validate the physical representation once.
        if (offsets->type()->id() != arrow::Type::INT64 || offsets->null_count() != 0) {
            throw IOException("GraphAr offsets must be non-NULL INT64 values");
        }
    }

    std::pair<graphar::IdType, graphar::IdType> GetOffset(graphar::IdType start) const {
        CheckRange(start, 1);
        const auto location = resolver.Resolve(start);
        const auto& array = ArrayAt(location.chunk_index);
        const auto index = location.index_in_chunk;
        return {array.Value(index), index + 1 < array.length() ? array.Value(index + 1) : ValueAt(start + 1)};
    }

    void ReadDegrees(int64_t start, int64_t count, int64_t* output) const {
        CheckRange(start, count);
        while (count > 0) {
            const auto location = resolver.Resolve(start);
            const auto& array = ArrayAt(location.chunk_index);
            const auto available = array.length() - location.index_in_chunk;
            const auto size = std::min(count, available);
            const auto* values = array.raw_values() + location.index_in_chunk;
            // The final difference may span two physical Arrow arrays.
            const auto contiguous = std::min(size, available - 1);
            for (int64_t i = 0; i < contiguous; ++i) output[i] = values[i + 1] - values[i];
            if (contiguous < size) output[contiguous] = ValueAt(start + size) - values[contiguous];
            start += size;
            output += size;
            count -= size;
        }
    }

private:
    std::shared_ptr<arrow::ChunkedArray> offsets;
    arrow::ChunkResolver resolver;

    void CheckRange(int64_t start, int64_t count) const {
        if (start < 0 || start >= offsets->length() || count >= offsets->length() - start) {
            throw IOException("GraphAr vertex index outside offset chunk");
        }
    }

    const arrow::Int64Array& ArrayAt(int64_t chunk) const {
        return static_cast<const arrow::Int64Array&>(*offsets->chunk(chunk));
    }

    int64_t ValueAt(int64_t index) const {
        const auto location = resolver.Resolve(index);
        return ArrayAt(location.chunk_index).Value(location.index_in_chunk);
    }
};

class OffsetReader {
public:
    OffsetReader(const std::shared_ptr<graphar::EdgeInfo> edge_info, const std::string& prefix,
                 graphar::AdjListType adj_list_type)
        : edge_info(edge_info), adj_list_type(adj_list_type), current_offset_chunk_index(-1) {
        DUCKDB_GRAPHAR_LOG_TRACE("OffsetReader::Constructor");

        if (adj_list_type == graphar::AdjListType::ordered_by_source) {
            vertex_chunk_size = edge_info->GetSrcChunkSize();
        } else if (adj_list_type == graphar::AdjListType::ordered_by_dest) {
            vertex_chunk_size = edge_info->GetDstChunkSize();
        } else {
            throw InternalException("The adj list type has to be ordered_by_source or ordered_by_dest, but got " +
                                    std::string(graphar::AdjListTypeToString(adj_list_type)));
        }

        fs = graphar::FileSystemFromUriOrPath(prefix, &out_prefix).value();
        auto adjacent_list = edge_info->GetAdjacentList(adj_list_type);
        if (adjacent_list == nullptr) {
            throw InternalException("The adjacent list is not set for adj list type " +
                                    std::string(graphar::AdjListTypeToString(adj_list_type)));
        }

        file_type = adjacent_list->GetFileType();
    }

    void OpenTable(graphar::IdType vid) {
        const auto offset_chunk_index = vid / vertex_chunk_size;
        if (offset_chunk_index == current_offset_chunk_index) return;

        auto offset_file_path = edge_info->GetAdjListOffsetFilePath(offset_chunk_index, adj_list_type).value();
        std::string path = out_prefix + offset_file_path;
        DUCKDB_GRAPHAR_LOG_DEBUG("Opening offset file: " + path);

        auto maybe_table = fs->ReadFileToTable(path, file_type);
        if (maybe_table.has_error()) {
            throw IOException("Error reading GraphAr offsets: " + maybe_table.error().message());
        }

        auto table = maybe_table.value();
        if (table->num_columns() != 1) {
            throw IOException("GraphAr offset file must contain one column");
        }
        current_offsets = CsrOffsetChunk(table->column(0));
        current_offset_chunk_index = offset_chunk_index;
        DUCKDB_GRAPHAR_LOG_DEBUG("Offset table opened, chunk index: " + std::to_string(current_offset_chunk_index));
    }

    std::pair<graphar::IdType, graphar::IdType> GetOffsetInCurrentTable(graphar::IdType start) const {
        return current_offsets->GetOffset(start);
    }

    void ReadDegreesInCurrentTable(int64_t start, int64_t count, int64_t* output) const {
        current_offsets->ReadDegrees(start, count, output);
    }

    graphar::IdType vertex_chunk_size;

private:
    const std::shared_ptr<graphar::EdgeInfo> edge_info;
    const graphar::AdjListType adj_list_type;
    std::optional<CsrOffsetChunk> current_offsets;

    std::shared_ptr<graphar::FileSystem> fs;
    std::string out_prefix;
    graphar::IdType current_offset_chunk_index;
    graphar::FileType file_type;
};
}  // namespace duckdb
