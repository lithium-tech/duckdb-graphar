#pragma once

#include "storage/graphar_table_entry.hpp"

#include <duckdb/catalog/catalog_entry/view_catalog_entry.hpp>
#include <duckdb/common/case_insensitive_map.hpp>

#include <graphar/graph_info.h>

#include <mutex>

namespace duckdb {

class GraphArCatalog;
class GraphArSchemaEntry;

class GraphArTableSet {
public:
    explicit GraphArTableSet(GraphArSchemaEntry& schema);

    optional_ptr<CatalogEntry> GetEntry(ClientContext& context, const EntryLookupInfo& lookup);
    void Scan(ClientContext& context, const std::function<void(CatalogEntry&)>& callback);
    optional_ptr<CatalogEntry> CreateNewEntry(CreateViewInfo& info);

private:
    using TableEntries = case_insensitive_map_t<unique_ptr<GraphArTableEntry>>;

    void LoadEntries();
    template <typename InfoVector>
    void CreateTables(GraphArCatalog& catalog, const InfoVector& infos, TableEntries& entries);

    GraphArSchemaEntry& schema;
    std::mutex entry_lock;
    bool loaded = false;
    TableEntries table_entries;
    case_insensitive_map_t<shared_ptr<ViewCatalogEntry>> view_entries;
};

}  // namespace duckdb
