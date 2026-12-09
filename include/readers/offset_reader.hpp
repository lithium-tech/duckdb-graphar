#pragma once

#include "utils/global_log_manager.hpp"

#include <arrow/api.h>
#include <arrow/array/concatenate.h>

#include <duckdb/common/exception.hpp>

#include <graphar/api/info.h>
#include <graphar/filesystem.h>

namespace duckdb {

class OffsetReader {
public:
    OffsetReader(const std::shared_ptr<graphar::EdgeInfo> edge_info, const std::string& prefix,
                 graphar::AdjListType adj_list_type)
        : edge_info(edge_info), prefix(prefix), adj_list_type(adj_list_type), current_offset_chunk_index(-1) {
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
        DUCKDB_GRAPHAR_LOG_TRACE("OffsetReader::OpenTable " + std::to_string(vid) + " / " +
                                 std::to_string(vertex_chunk_size));
        graphar::IdType offset_chunk_index = vid / vertex_chunk_size;

        if (offset_chunk_index != current_offset_chunk_index) {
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
            auto column = table->column(0);
            // Int64Array::Value is unchecked; validate the physical representation once.
            if (column->type()->id() != arrow::Type::INT64 || column->null_count() != 0) {
                throw IOException("GraphAr offsets must be non-NULL INT64 values");
            }
            // Adjacent CSR offsets may straddle Arrow batches.
            std::shared_ptr<arrow::Array> array;
            if (column->num_chunks() == 1) {
                array = column->chunk(0);
            } else {
                auto combined = arrow::Concatenate(column->chunks());
                if (!combined.ok()) {
                    throw IOException(combined.status().ToString());
                }
                array = combined.ValueUnsafe();
            }
            current_offsets = std::static_pointer_cast<arrow::Int64Array>(array);
            current_offset_chunk_index = offset_chunk_index;
            DUCKDB_GRAPHAR_LOG_DEBUG("Offset table opened, chunk index: " + std::to_string(current_offset_chunk_index));
        } else {
            DUCKDB_GRAPHAR_LOG_DEBUG("equal offset chunk index " + std::to_string(offset_chunk_index));
        }
    }

    std::pair<graphar::IdType, graphar::IdType> GetOffsetInCurrentTable(graphar::IdType offset_in_file) const {
        if (offset_in_file < 0 || offset_in_file >= current_offsets->length() - 1) {
            throw IOException("GraphAr vertex index outside offset chunk");
        }
        return {current_offsets->Value(offset_in_file), current_offsets->Value(offset_in_file + 1)};
    }

public:
    graphar::IdType vertex_chunk_size;
    const std::shared_ptr<graphar::EdgeInfo> edge_info;
    const std::string prefix;
    const graphar::AdjListType adj_list_type;
    std::shared_ptr<arrow::Int64Array> current_offsets;
    std::shared_ptr<graphar::FileSystem> fs;
    std::string out_prefix;
    graphar::IdType current_offset_chunk_index;
    graphar::FileType file_type;
};
}  // namespace duckdb