#include "storage/graphar_table_entry.hpp"

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "utils/profile_metrics.hpp"

#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/storage/table_storage_info.hpp>

namespace duckdb {

GraphArTableEntry::GraphArTableEntry(Catalog& catalog, SchemaCatalogEntry& schema, CreateTableInfo& info,
                                     unique_ptr<ReadBindData> bind_data)
    : TableCatalogEntry(catalog, schema, info),
      columns(std::move(info.columns)),
      read_bind_data(std::move(bind_data)) {}

GraphArTableEntry::~GraphArTableEntry() = default;

const ColumnList& GraphArTableEntry::GetColumns() const { return columns; }

unique_ptr<BaseStatistics> GraphArTableEntry::GetStatistics(ClientContext&, column_t column_id) {
    return read_bind_data->GetStatistics(column_id);
}

TableFunction GraphArTableEntry::GetScanFunction(ClientContext& context, unique_ptr<FunctionData>& bind_data) {
    bind_data = make_uniq<ReadBindData>(*read_bind_data, context);
    if (std::holds_alternative<std::shared_ptr<graphar::VertexInfo>>(read_bind_data->GetTypeInfo())) {
        return ReadVertices::GetScanFunction();
    }
    return ReadEdges::GetScanFunction();
}

TableStorageInfo GraphArTableEntry::GetStorageInfo(ClientContext& context) {
    GraphArQueryTimer timer(context, GraphArMetrics::CATALOG_METRIC);
    TableStorageInfo result;
    auto& counts = read_bind_data->GetCounts();
    if (std::holds_alternative<std::shared_ptr<graphar::VertexInfo>>(read_bind_data->GetTypeInfo())) {
        result.cardinality = counts.VertexCount(context);
    } else if (auto count = counts.KnownTotal()) {
        // Catalog introspection must not complete a cold edge relation.
        result.cardinality = *count;
    }
    return result;
}

void GraphArTableEntry::BindUpdateConstraints(Binder&, LogicalGet&, LogicalProjection&, LogicalUpdate&,
                                              ClientContext&) {
    throw NotImplementedException("GraphArTableEntry::BindUpdateConstraints");
}

}  // namespace duckdb
