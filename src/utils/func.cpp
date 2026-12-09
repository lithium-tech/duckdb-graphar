#include "utils/func.hpp"

#include "utils/global_log_manager.hpp"
#include "utils/type_info.hpp"

#include <arrow/c/bridge.h>

#include <duckdb/common/types.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/function/table/arrow.hpp>
#include <duckdb/function/table_function.hpp>

#include <graphar/expression.h>
#include <graphar/filesystem.h>
#include <graphar/graph_info.h>
#include <graphar/types.h>

#include <algorithm>
#include <duckdb.hpp>
#include <iostream>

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

std::shared_ptr<arrow::DataType> GraphArFunctions::graphArT2arrowT(const std::string& name) {
    // Nested list types: list<child>. GraphAr uses large_list for lists.
    if (name.rfind("list<", 0) == 0 && name.back() == '>') {
        auto child_name = name.substr(5, name.size() - 6);
        return arrow::large_list(graphArT2arrowT(child_name));
    }
    if (name == "bool") return arrow::boolean();
    if (name == "int16") return arrow::int16();
    if (name == "int32") return arrow::int32();
    if (name == "int64") return arrow::int64();
    if (name == "float") return arrow::float32();
    if (name == "double") return arrow::float64();
    if (name == "string") return arrow::utf8();
    if (name == "date") return arrow::date64();
    if (name == "timestamp") return arrow::timestamp(arrow::TimeUnit::MILLI);

    throw NotImplementedException("Unsupported type for conversion to arrow: " + name);
}

unique_ptr<ArrowTypeInfo> GraphArFunctions::graphArT2ArrowTypeInfo(const std::string& name) {
    if (name == "string") {
        return make_uniq<ArrowTypeInfo>(ArrowTypeInfoType::STRING);
    } else {
        return nullptr;
    }
}

template <typename Info>
std::string GraphArFunctions::GetNameFromInfo(const Info& info) {
    throw InternalException("Unsupported info");
}

template <>
std::string GraphArFunctions::GetNameFromInfo(const std::shared_ptr<graphar::VertexInfo>& info) {
    return info->GetType();
}

template <>
std::string GraphArFunctions::GetNameFromInfo(const std::shared_ptr<graphar::EdgeInfo>& info) {
    return info->GetSrcType() + "_" + info->GetEdgeType() + "_" + info->GetDstType();
}

graphar::Result<std::shared_ptr<arrow::Schema>> GraphArFunctions::NamesAndTypesToArrowSchema(
    const vector<std::string>& names, const vector<std::string>& types) {
    DUCKDB_GRAPHAR_LOG_TRACE("NamesAndTypesToArrowSchema");
    std::vector<std::shared_ptr<arrow::Field>> fields;
    for (idx_t i = 0; i < names.size(); ++i) {
        fields.push_back(std::make_shared<arrow::Field>(names[i], graphArT2arrowT(types[i])));
    }
    DUCKDB_GRAPHAR_LOG_TRACE("NamesAndTypesToArrowSchema: returning...");
    return arrow::schema(fields);
}

std::shared_ptr<arrow::Table> GraphArFunctions::EmptyTableFromNamesAndTypes(const vector<std::string>& names,
                                                                            const vector<std::string>& types) {
    auto maybe_schema = NamesAndTypesToArrowSchema(names, types);
    if (maybe_schema.has_error()) {
        throw InternalException(maybe_schema.error().message());
    }
    auto maybe_table = arrow::Table::MakeEmpty(maybe_schema.value());
    if (!maybe_table.ok()) {
        throw InternalException(maybe_table.status().message());
    }
    return maybe_table.ValueUnsafe();
}

std::shared_ptr<graphar::Expression> GraphArFunctions::GetFilter(const std::string& filter_type,
                                                                 const std::string& filter_value,
                                                                 const std::string& filter_column) {
    if (filter_type == "bool") {
        if (filter_value != "true" && filter_value != "false") {
            throw InvalidInputException("Invalid boolean filter value: %s", filter_value);
        }
        return graphar::_Equal(graphar::_Property(filter_column), graphar::_Literal(filter_value == "true"));
    }
    // Note: graphar::_Literal has no int16 overload, so we promote to int32.
    if (filter_type == "int16") {
        return graphar::_Equal(graphar::_Property(filter_column), graphar::_Literal(std::stoi(filter_value)));
    }
    if (filter_type == "int32") {
        return graphar::_Equal(graphar::_Property(filter_column), graphar::_Literal(std::stoi(filter_value)));
    }
    if (filter_type == "int64") {
        // Bug: stoll -> long long int, need only int64_t == long long
        return graphar::_Equal(graphar::_Property(filter_column),
                               graphar::_Literal((int64_t)(std::stoll(filter_value))));
    }
    if (filter_type == "string") {
        return graphar::_Equal(graphar::_Property(filter_column),
                               graphar::_Literal(filter_value.substr(1, filter_value.size() - 2)));
    }
    if (filter_type == "float") {
        return graphar::_Equal(graphar::_Property(filter_column), graphar::_Literal(std::stof(filter_value)));
    }
    if (filter_type == "double") {
        return graphar::_Equal(graphar::_Property(filter_column), graphar::_Literal(std::stod(filter_value)));
    }

    throw NotImplementedException("Unsupported filter type: " + filter_type);
}

std::string GetYamlContent(const std::string& path) {
    std::string no_url_path;
    auto fs_result = graphar::FileSystemFromUriOrPath(path, &no_url_path);
    if (fs_result.has_error()) {
        throw IOException("Failed to open file system for path %s: %s", path, fs_result.error().message());
    }
    auto fs = fs_result.value();
    auto content_result = fs->ReadFileToValue<std::string>(no_url_path);
    if (content_result.has_error()) {
        throw IOException("Failed to read yaml file %s: %s", path, content_result.error().message());
    }
    return content_result.value();
}

void InitializeArrowTableSchema(const arrow::Table& table, ArrowTableSchema& schema, ClientContext& context) {
    ArrowSchemaWrapper c_schema;
    if (auto status = arrow::ExportSchema(*table.schema(), &c_schema.arrow_schema); !status.ok()) {
        throw IOException("Failed to export Arrow schema: " + status.ToString());
    }
    ArrowTableFunction::PopulateArrowTableSchema(context, schema, c_schema.arrow_schema);
}

void ConvertArrowTableToDataChunk(const arrow::Table& table, DataChunk& output, const std::vector<column_t>& column_ids,
                                  ClientContext& context) {
    ArrowTableSchema schema;
    InitializeArrowTableSchema(table, schema, context);

    if (output.ColumnCount() != 0) {
        bool reusable =
            output.ColumnCount() == column_ids.size() && output.GetCapacity() >= static_cast<idx_t>(table.num_rows());
        for (idx_t i = 0; reusable && i < column_ids.size(); ++i) {
            reusable = output.data[i].GetType() == schema.GetColumns().at(column_ids[i])->GetDuckType(true);
        }
        if (reusable)
            output.Reset();
        else
            output.Destroy();
    }
    ConvertArrowTableToDataChunk(table, output, column_ids, context, schema);
}

void ConvertArrowTableToDataChunk(const arrow::Table& table, DataChunk& output, const std::vector<column_t>& column_ids,
                                  ClientContext& context, const ArrowTableSchema& schema) {
    if (output.ColumnCount() == 0) {
        vector<LogicalType> types;
        types.reserve(column_ids.size());
        for (auto col : column_ids) {
            types.emplace_back(schema.GetColumns().at(col)->GetDuckType(true));
        }
        output.Initialize(context, types, std::max<idx_t>(STANDARD_VECTOR_SIZE, table.num_rows()));
    }

    const auto num_rows = table.num_rows();
    output.SetChildCardinality(num_rows);
    if (num_rows == 0) return;
    for (idx_t col_idx = 0; col_idx < column_ids.size(); ++col_idx) {
        const auto& arrow_type = *schema.GetColumns().at(column_ids[col_idx]);
        const auto& column = table.column(column_ids[col_idx]);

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
