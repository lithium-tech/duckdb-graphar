#pragma once

#include <duckdb/catalog/catalog_entry/table_catalog_entry.hpp>

namespace duckdb {

class ReadBindData;

class GraphArTableEntry : public TableCatalogEntry {
public:
    GraphArTableEntry(Catalog& catalog, SchemaCatalogEntry& schema, CreateTableInfo& info,
                      unique_ptr<ReadBindData> bind_data);
    ~GraphArTableEntry() override;

public:
    const ColumnList& GetColumns() const override;

    unique_ptr<BaseStatistics> GetStatistics(ClientContext& context, column_t column_id) override;

    TableFunction GetScanFunction(ClientContext& context, unique_ptr<FunctionData>& bind_data) override;

    TableStorageInfo GetStorageInfo(ClientContext& context) override;

    void BindUpdateConstraints(Binder& binder, LogicalGet& get, LogicalProjection& proj, LogicalUpdate& update,
                               ClientContext& context) override;

    const ReadBindData& GetReadBindData() const { return *read_bind_data; }

private:
    ColumnList columns;
    unique_ptr<ReadBindData> read_bind_data;
};

}  // namespace duckdb
