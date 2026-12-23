#include "utils/func.hpp"

#include "utils/profile_metrics.hpp"

#include <arrow/api.h>
#include <arrow/c/bridge.h>

#include <duckdb/common/exception.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table/arrow/arrow_type_info.hpp>
#include <duckdb/function/table/arrow/enum/arrow_type_info_type.hpp>

#include <graphar/graph_info.h>

#include <algorithm>

namespace duckdb {

LogicalType GraphArFunctions::graphArT2duckT(const std::string& name) {
    // Nested list types: list<child>
    if (name.rfind("list<", 0) == 0 && name.back() == '>') {
        auto child_name = name.substr(5, name.size() - 6);
        return LogicalType::LIST(graphArT2duckT(child_name));
    }
    if (name == "bool") return LogicalType(LogicalTypeId::BOOLEAN);
    if (name == "int16") return LogicalType(LogicalTypeId::SMALLINT);
    if (name == "int32") return LogicalType(LogicalTypeId::INTEGER);
    if (name == "int64") return LogicalType(LogicalTypeId::BIGINT);
    if (name == "float") return LogicalType(LogicalTypeId::FLOAT);
    if (name == "double") return LogicalType(LogicalTypeId::DOUBLE);
    if (name == "string") return LogicalType(LogicalTypeId::VARCHAR);
    if (name == "date") return LogicalType(LogicalTypeId::DATE);
    if (name == "timestamp") return LogicalType(LogicalTypeId::TIMESTAMP);
    if (name == "timestamp_tz") return LogicalType(LogicalTypeId::TIMESTAMP_TZ);

    throw NotImplementedException("Unsupported type for conversion to duck: " + name);
}

std::shared_ptr<graphar::EdgeInfo> GetExactEdgeInfo(const graphar::GraphInfo& graph, const std::string& src,
                                                    const std::string& type, const std::string& dst) {
    auto edge = graph.GetEdgeInfo(src, type, dst);
    if (!edge || edge->GetSrcType() != src || edge->GetEdgeType() != type || edge->GetDstType() != dst) return nullptr;
    return edge;
}

std::string GetEdgeTableName(const graphar::EdgeInfo& edge) {
    const auto& src = edge.GetSrcType();
    const auto& type = edge.GetEdgeType();
    const auto& dst = edge.GetDstType();
    std::string name;
    name.reserve(src.size() + type.size() + dst.size() + 2);
    name.append(src).append("_").append(type).append("_").append(dst);
    return name;
}

void InitializeArrowTableSchema(const arrow::Table& table, ArrowTableSchema& schema, ClientContext& context) {
    ArrowSchemaWrapper c_schema;
    if (auto status = arrow::ExportSchema(*table.schema(), &c_schema.arrow_schema); !status.ok()) {
        throw IOException("Failed to export Arrow schema: " + status.ToString());
    }
    ArrowTableFunction::PopulateArrowTableSchema(context, schema, c_schema.arrow_schema);
}

std::shared_ptr<graphar::GraphInfo> LoadGraphInfo(const std::string& path, ClientContext& context) {
    GraphArLibraryScope timer(GraphArPoint::LoadGraphInfo);
    auto maybe_graph_info = graphar::GraphInfo::Load(path);
    if (maybe_graph_info.has_error()) {
        throw IOException("Failed to load graph info from path: %s", path);
    }
    return maybe_graph_info.value();
}

void ConvertArrowTableToDataChunk(const arrow::Table& table, DataChunk& output, idx_t column_count,
                                  ClientContext& context, const ArrowTableSchema& schema) {
    GraphArTimingScope timer(GraphArPoint::ArrowToDuck);
    if (output.ColumnCount() == 0) {
        vector<LogicalType> types;
        types.reserve(column_count);
        for (idx_t col = 0; col < column_count; ++col) {
            types.emplace_back(schema.GetColumns().at(col)->GetDuckType(true));
        }
        output.Initialize(BufferAllocator::Get(context), types,
                          std::max<idx_t>(STANDARD_VECTOR_SIZE, table.num_rows()));
    }

    const auto num_rows = table.num_rows();
    output.SetChildCardinality(num_rows);
    if (num_rows == 0) return;
    for (idx_t col_idx = 0; col_idx < column_count; ++col_idx) {
        const auto& arrow_type = *schema.GetColumns().at(col_idx);
        const auto& column = table.column(col_idx);

        std::shared_ptr<arrow::Array> array;
        if (column->num_chunks() == 1) {
            array = column->chunk(0);
        } else {
            auto flattened = arrow::Concatenate(column->chunks());
            if (!flattened.ok()) {
                throw IOException("Failed to flatten Arrow column: " + flattened.status().ToString());
            }
            array = flattened.ValueUnsafe();
        }

        ArrowArrayScanState state(context);
        state.owned_data = make_shared_ptr<ArrowArrayWrapper>();
        auto& exported = state.owned_data->arrow_array;
        if (auto status = arrow::ExportArray(*array, &exported); !status.ok()) {
            throw IOException("Failed to export Arrow array: " + status.ToString());
        }
        auto& vector = output.data[col_idx];

        switch (arrow_type.GetPhysicalType()) {
            case ArrowArrayPhysicalType::DICTIONARY_ENCODED:
                ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(vector, exported, 0, state, num_rows,
                                                                       arrow_type);
                break;
            case ArrowArrayPhysicalType::RUN_END_ENCODED:
                ArrowToDuckDBConversion::ColumnArrowToDuckDBRunEndEncoded(vector, exported, 0, state, num_rows,
                                                                          arrow_type);
                break;
            case ArrowArrayPhysicalType::DEFAULT:
                ArrowToDuckDBConversion::SetValidityMask(vector, exported, 0, num_rows, 0, -1);
                ArrowToDuckDBConversion::ColumnArrowToDuckDB(vector, exported, 0, state, num_rows, arrow_type);
                break;
        }
    }
}

}  // namespace duckdb
